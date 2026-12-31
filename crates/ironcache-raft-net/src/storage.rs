// SPDX-License-Identifier: MIT OR Apache-2.0
//! A durable, fsync-backed [`RaftStorage`] for the production adapter (HA-4b).
//!
//! [`MemStorage`](ironcache_raft::MemStorage) (HA-4a) holds the persistent Raft state
//! (`currentTerm`, `votedFor`, `log[]`) in RAM, so a crashed-and-restarted node forgets
//! everything. That is a SAFETY hole, not just an availability one: Raft's Figure 2
//! lists those three as "Persistent state on all servers (Updated on stable storage
//! before responding to RPCs)" precisely because a node that forgets its term and vote
//! can vote a SECOND time in a term it already voted in, which breaks Election Safety
//! (at most one leader per term) and admits split brain. [`FileStorage`] closes that
//! hole: every mutation is appended to an fsync'd on-disk record log BEFORE the method
//! returns, and on restart the log is REPLAYED to rebuild the exact pre-crash state.
//!
//! ## Shape: append-only record log + an in-memory mirror
//!
//! The on-disk file is the SOURCE OF TRUTH across restarts; an in-memory mirror (the
//! same `(term, vote, Vec<LogEntry>)` shape as [`MemStorage`]) serves every READ so the
//! hot path never touches the disk. Each persistent mutation appends exactly one record
//! and is mirrored in memory. Each kind of record comes from one method:
//!
//! - [`SetTerm`](Record::SetTerm) from [`set_current_term`](RaftStorage::set_current_term)
//! - [`SetVote`](Record::SetVote) from [`set_voted_for`](RaftStorage::set_voted_for)
//! - [`Append`](Record::Append) from [`append`](RaftStorage::append) and from
//!   [`append_entries`](RaftStorage::append_entries) (one record for all of them)
//! - [`Truncate`](Record::Truncate) from [`truncate_from`](RaftStorage::truncate_from)
//! - [`SetCluster`](Record::SetCluster) from [`set_cluster`](RaftStorage::set_cluster)
//! - [`SetPartial`](Record::SetPartial) from [`set_partial`](RaftStorage::set_partial)
//! - [`SetOwner`](Record::SetOwner) from [`set_owner`](FileStorage::set_owner), which is not one of the engine's
//!
//! A log is never rewritten in place: a `truncate_from` is itself an APPENDED record
//! (it shrinks the mirror's `Vec`, but the file only grows), so the file is strictly
//! append-only and a crash can only ever lose a trailing suffix, never corrupt a record
//! already fsync'd.
//!
//! ## Framing + checksum (torn-write detection)
//!
//! Each record is length-delimited and checksummed so a partially-written trailing
//! record (a "torn write": the process or machine died mid-append, after the length
//! went down but before the body was fully flushed) is DETECTED and dropped on replay
//! rather than mis-decoded into a fabricated state. Every write is one record, and the next one only
//! begins when it is on the disk. So only the last one can be torn, and if anything comes after a
//! broken record, that one is damaged. Damage is an error, like anything else that is wrong with the
//! files, since a node must not go on without what it has confirmed. The frame is:
//!
//! ```text
//!   [ u32 body_len ][ u32 crc32(body) ][ body_len bytes of body ]
//! ```
//!
//! all little-endian, where `body` is `[ u8 kind ][ kind-specific payload ]`. An entry has the
//! SAME bytes there as in a message of the wire
//! [`codec`](crate::codec) (no serde); the only addition over the wire format is this
//! outer length+CRC framing, which the wire codec does not need (RESP frames the wire
//! message) but the on-disk log does (so replay can find record boundaries and reject a
//! torn tail). The checksum is a standard CRC-32 (IEEE 802.3 / zlib polynomial), small
//! and inline; it catches both a truncated body and bit-rot in a fully-written one.
//!
//! ## Persist-before-respond
//!
//! Every mutating method appends its record(s) and `fsync`s (`File::sync_all`) the file
//! BEFORE returning and BEFORE the mirror read paths can observe the change as durable,
//! exactly the Figure 2 ordering. `append_entries` has a SINGLE fsync for all its entries
//! (one stable-storage barrier for the whole AppendEntries RPC). This blocks the
//! caller until the data is on stable storage; that caller is the single Raft
//! control-plane task (`ironcache-raft-net`'s run loop), NOT a data-path request, so the
//! latency is acceptable and is the price of correctness.
//!
//! ## If the disk is full
//!
//! A node that can't write down what it is about to say must not say it. But it does not have to end: what its shards have
//! in memory would be lost then, and nobody can save that either while the disk is full. So some room is kept for the log in a
//! file beside it ([`FileStorage::keep_room`]). When that is used up, too, the node waits until there is room again. For the
//! others it is the same as if it could not be reached.

use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::iter::repeat_with;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ironcache_env::{Clock, Monotonic, Rng, SplitMix64, SystemEnv};
use ironcache_raft::{LogEntry, Members, NodeId, RaftStorage, SnapshotMeta};

use crate::entry::{
    Cursor, get_entry, get_members_at_end, put_blob, put_entry, put_members_at_end, put_u64,
};

// Record-kind discriminants (the first body byte). Distinct value space from the wire
// codec's message discriminants; these tag a PERSISTED MUTATION, not a wire message.
const REC_SET_TERM: u8 = 1;
const REC_SET_VOTE: u8 = 2;
const REC_APPEND: u8 = 3;
const REC_TRUNCATE: u8 = 4;
const REC_SET_CLUSTER: u8 = 5;
const REC_SET_PARTIAL: u8 = 6;
const REC_SET_OWNER: u8 = 7;

// The fixed frame header: a u32 body length followed by a u32 CRC of the body.
const FRAME_HEADER_LEN: usize = 8;

/// Of a write that did not come to its end, a disk has some of these, and others not.
const SECTOR: usize = 512;

/// So much room is kept for a log. Its entries are replaced by a snapshot every now and then, and both are small, so this is
/// enough for a long time.
const RESERVE: usize = 1024 * 1024;

/// When that room has been used, nobody tries more often than this to keep some again.
const TRY_AGAIN: Duration = Duration::from_secs(60);

/// If there is no room at all, a node waits for so long until it tries again.
const PAUSE: Duration = Duration::from_secs(1);

/// After so many pauses it says once more what it is waiting for.
const SAY_AGAIN: u32 = 60;

// ---------------------------------------------------------------------------
// CRC-32 (IEEE 802.3 / zlib polynomial), small and inline.
// ---------------------------------------------------------------------------

/// The reflected IEEE 802.3 CRC-32 polynomial (`0xEDB88320`), the same one zlib /
/// gzip / PNG use. We compute the table on the fly per call: a record body is tiny and
/// this storage is the control plane, not the data path, so a 256-entry table build per
/// record is irrelevant and it keeps the helper a pure, allocation-light function with
/// no `static`/`OnceLock` (which the determinism lint would have to reason about).
const CRC32_POLY: u32 = 0xEDB8_8320;

/// Standard CRC-32 of `data` (initial `0xFFFF_FFFF`, final XOR `0xFFFF_FFFF`).
///
/// Deterministic and pure: the same bytes always yield the same checksum, so a record
/// written on one run verifies on the next. Used only to detect a torn / corrupt
/// trailing record on replay, never for security.
pub(crate) fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (CRC32_POLY & mask);
        }
    }
    !crc
}

// ---------------------------------------------------------------------------
// Records.
// ---------------------------------------------------------------------------

/// One persisted mutation, the unit the log appends and replay applies.
///
/// Each variant corresponds to exactly one mutating method; replaying
/// the records in file order rebuilds the mirror's `(term, vote, log)` from empty.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Record {
    /// `set_current_term(term)`: the new persisted current term.
    SetTerm(u64),
    /// `set_voted_for(v)`: the new persisted vote for the current term (`None` clears).
    SetVote(Option<NodeId>),
    /// `append(entry)` / `append_entries(entries)`: append these entries to the log. Older versions
    /// have written each of them on its own.
    Append(Vec<LogEntry>),
    /// `truncate_from(index)`: drop every log entry with `entry.index >= index`.
    Truncate(u64),
    /// `set_cluster(cluster)`: the node is certain now that it belongs to this cluster.
    SetCluster(u64),
    /// `set_partial(is_partial)`: whether something may be missing here that the node has confirmed.
    SetPartial(bool),
    /// `set_owner(node)`: this is the log of `node`.
    SetOwner(NodeId),
}

/// Encode a record's BODY (the bytes the frame's length + CRC cover): a kind byte then
/// the kind-specific payload, in the wire codec's compact little-endian style.
fn encode_body(record: &Record) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    match record {
        Record::SetTerm(term) => {
            out.push(REC_SET_TERM);
            put_u64(&mut out, *term);
        }
        Record::SetVote(vote) => {
            out.push(REC_SET_VOTE);
            // An Option<NodeId> as a presence byte (0 = None, 1 = Some) then the id.
            match vote {
                None => out.push(0),
                Some(id) => {
                    out.push(1);
                    put_u64(&mut out, id.0);
                }
            }
        }
        Record::Append(entries) => {
            out.push(REC_APPEND);
            for entry in entries {
                put_entry(&mut out, entry);
            }
        }
        Record::Truncate(index) => {
            out.push(REC_TRUNCATE);
            put_u64(&mut out, *index);
        }
        Record::SetCluster(cluster) => {
            out.push(REC_SET_CLUSTER);
            put_u64(&mut out, *cluster);
        }
        Record::SetPartial(is_partial) => {
            out.push(REC_SET_PARTIAL);
            out.push(u8::from(*is_partial));
        }
        Record::SetOwner(node) => {
            out.push(REC_SET_OWNER);
            put_u64(&mut out, node.0);
        }
    }
    out
}

/// Frame a record for the log: `[u32 body_len][u32 crc32(body)][body]`, all
/// little-endian. The header lets replay find the next record boundary; the CRC lets it
/// reject a torn or corrupt body.
fn encode_frame(record: &Record) -> Vec<u8> {
    frame(&encode_body(record))
}

/// Everything that is written to a file is in such a frame.
fn frame(body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + body.len());
    // body_len as u32: a single Raft record is tiny (an entry payload is bounded by the
    // command size), and so is a snapshot, so u32 is ample and keeps the header fixed-width.
    let body_len = u32::try_from(body.len()).expect("the body of a frame fits in u32");
    frame.extend_from_slice(&body_len.to_le_bytes());
    frame.extend_from_slice(&crc32(body).to_le_bytes());
    frame.extend_from_slice(body);
    frame
}

// ---------------------------------------------------------------------------
// Decoding a record body.
// ---------------------------------------------------------------------------

/// Decode a record from its body bytes (the CRC-verified frame payload). Returns `None`
/// for an unknown kind, a truncated body, or trailing bytes after a complete record.
fn decode_body(body: &[u8]) -> Option<Record> {
    let mut cur = Cursor::new(body);
    let record = match cur.u8()? {
        REC_SET_TERM => Record::SetTerm(cur.u64()?),
        REC_SET_VOTE => {
            let present = cur.u8()?;
            let vote = match present {
                0 => None,
                1 => Some(NodeId(cur.u64()?)),
                _ => return None,
            };
            Record::SetVote(vote)
        }
        REC_APPEND => {
            let mut entries = vec![get_entry(&mut cur)?];
            while !cur.at_end() {
                entries.push(get_entry(&mut cur)?);
            }
            Record::Append(entries)
        }
        REC_TRUNCATE => Record::Truncate(cur.u64()?),
        REC_SET_CLUSTER => Record::SetCluster(cur.u64()?),
        REC_SET_PARTIAL => Record::SetPartial(cur.bool()?),
        REC_SET_OWNER => Record::SetOwner(NodeId(cur.u64()?)),
        _ => return None,
    };
    if cur.at_end() { Some(record) } else { None }
}

// ---------------------------------------------------------------------------
// The in-memory mirror (same shape as MemStorage).
// ---------------------------------------------------------------------------

/// The in-memory mirror of the persisted state: the SAME `(term, vote, Vec<LogEntry>)`
/// shape as [`MemStorage`](ironcache_raft::MemStorage), serving every read so the hot
/// path never hits the disk. Replay applies records into one of these; each mutation
/// updates it in lockstep with the appended record.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Mirror {
    current_term: u64,
    voted_for: Option<NodeId>,
    /// The cluster that this node is certain to belong to, unless the snapshot says it.
    cluster: Option<u64>,
    /// Whether something may be missing.
    is_partial: bool,
    /// The node whose log this is, if it says so.
    owner: Option<NodeId>,
    log: Vec<LogEntry>,
    /// The 1-based index of `log[0]` once a compaction has dropped a prefix (Raft
    /// section 7), mirroring [`MemStorage`](ironcache_raft::MemStorage)'s `log_start`.
    /// `0` means "no compaction" (the log is whole, starting at index 1). Recovered on
    /// reopen from the persisted snapshot's `last_included_index + 1`.
    log_start: u64,
    /// The most recent snapshot's metadata, if any. Its `last_included_term` is what
    /// `term_at(last_included_index)` answers once the underlying entry is compacted.
    snap_meta: Option<SnapshotMeta>,
    /// The most recent snapshot's serialized state-machine bytes, if any.
    snap_data: Vec<u8>,
    /// Who the members were as of the most recent snapshot (HA-3d). The engine seeds its
    /// configuration from this on restart and replays the surviving log's `ConfigChange` entries on
    /// top, so a membership history that was compacted away is not lost across a restart.
    snap_members: Option<Members>,
}

impl Mirror {
    /// The 1-based index of `log[0]` (Raft section 7 compaction). With no compaction
    /// (`log_start == 0`) the log starts at index 1.
    #[inline]
    fn start(&self) -> u64 {
        if self.log_start == 0 {
            1
        } else {
            self.log_start
        }
    }

    /// The vec position of 1-based `index`, or `None` if below the compacted start or
    /// past the end.
    #[inline]
    fn pos_of(&self, index: u64) -> Option<usize> {
        let start = self.start();
        if index < start {
            return None;
        }
        usize::try_from(index - start)
            .ok()
            .filter(|&p| p < self.log.len())
    }

    /// Apply one record to the mirror, exactly as the corresponding mutating method
    /// does. This is the single place replay and the live mutators agree, so the
    /// rebuilt-from-disk mirror is byte-identical to the live one.
    fn apply(&mut self, record: Record) {
        match record {
            Record::SetTerm(term) => self.current_term = term,
            Record::SetVote(vote) => self.voted_for = vote,
            Record::SetCluster(cluster) => self.cluster = Some(cluster),
            Record::SetPartial(is_partial) => self.is_partial = is_partial,
            Record::SetOwner(node) => self.owner = Some(node),
            // FIX 1 (snapshot-aware replay): DROP an entry that is BELOW the compacted
            // start. After `save_snapshot` writes the `.snap` sidecar at index K but BEFORE
            // `compact_log_to` physically rewrites the log, a crash leaves the sidecar PLUS
            // the full pre-compaction log on disk. On reopen, `open` seeds `log_start = K+1`
            // from the sidecar (BEFORE replay), so this guard skips the now-compacted prefix
            // (entries 1..=K) and only pushes entries at-or-above `start()`. Without it, the
            // prefix would land at `log[0]` while `log_start == K+1`, so `pos_of(K+1) == 0`
            // would return the WRONG entry (index 1) and `apply_committed` would apply the
            // wrong entry -- silent committed-state corruption. A live append (the only other
            // `apply` caller) is always at-or-above `start()`, so the guard is inert there
            // and the threshold-0 / no-sidecar path stays byte-identical (start() == 1, so
            // nothing is ever dropped).
            Record::Append(entries) => {
                let start = self.start();
                self.log
                    .extend(entries.into_iter().filter(|entry| entry.index >= start));
            }
            Record::Truncate(index) => {
                // Drop entries with entry.index >= index. index at/below the compacted
                // start clears the whole surviving log; an index past the end truncates
                // nothing. Same rule as MemStorage::truncate_from over a compacted log.
                let start = self.start();
                let keep = if index <= start {
                    0
                } else {
                    usize::try_from(index - start).unwrap_or(usize::MAX)
                };
                if keep < self.log.len() {
                    self.log.truncate(keep);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// FileStorage.
// ---------------------------------------------------------------------------

/// A durable, fsync-backed [`RaftStorage`]: an append-only record log on disk (the
/// source of truth across restarts) plus an in-memory [`Mirror`] that serves every
/// read.
///
/// Open it with [`FileStorage::open`], which replays the on-disk log to rebuild the
/// mirror (stopping at and truncating away any torn trailing record). Thereafter every
/// mutating [`RaftStorage`] method appends its record(s), `fsync`s, and updates the
/// mirror before returning; every read is served from the mirror.
#[derive(Debug)]
pub struct FileStorage {
    /// The append-only log file, kept open for appends.
    file: File,
    /// Up to here it has records. After that there can only be a part of one, if there was no room for the rest.
    end: u64,
    /// The path, retained for diagnostics (and so the type is self-describing).
    path: PathBuf,
    /// The in-memory mirror that serves all reads.
    mirror: Mirror,
    /// `None`: no room is kept for this log.
    reserve: Option<Reserve>,
}

/// The room that is kept for a log ([`FileStorage::keep_room`]).
#[derive(Debug)]
struct Reserve {
    /// Whether it is there. If not, it has been used, or there was not enough room for it.
    is_there: bool,
    clock: SystemEnv,
    /// When this node has tried the last time to keep it.
    tried: Option<Monotonic>,
}

/// The filesystem suffix for a node's snapshot sidecar file (Raft section 7). The
/// snapshot lives BESIDE the record log (`<log>.snap`), so it can be written + fsync'd
/// independently and the log can then be physically rewritten to drop the compacted
/// prefix without losing the snapshot.
///
/// DATA_DIR CO-LOCATION (FIX 4): the sidecar path is derived purely from the record-log
/// path (`<log>.snap`), and the log path is `raft_log_path(data_dir, port)` -- so when a
/// `data_dir` is configured the sidecar lands at
/// `<data_dir>/ironcache-raft-<port>.log.snap` (durable across a `/tmp`-clearing reboot,
/// right next to its log), and when `data_dir` is unset it stays beside the temp-dir log
/// (the byte-unchanged default). There is no separate temp-dir fallback for the sidecar.
///
/// STALE-SIDECAR CAVEAT (FIX 4): the "threshold-0 == byte-identical" property holds only
/// when NO `.snap` sidecar pre-exists. A node that ran with compaction ON (a non-zero
/// `snapshot_threshold`) leaves a sidecar on disk; if it then restarts at threshold 0, the
/// sidecar is STILL loaded, so `load_snapshot()` is `Some` and the leader's
/// `send_append_entries_to` can still take the InstallSnapshot branch for a far-behind
/// peer. That is correct (the snapshot is a valid committed prefix), just not the
/// pristine no-snapshot path. Removing the sidecar is what truly resets to the pre-3c
/// shape.
const SNAPSHOT_SUFFIX: &str = ".snap";

/// In 0.1.0 a snapshot did not say who the members are. That was in a file of its own beside it
/// (`<log>.cfg`), which is still read for such a snapshot, and goes with the next one.
const OLD_MEMBERS_SUFFIX: &str = ".cfg";

/// The file that keeps room for the log (`<log>.reserve`).
const RESERVE_SUFFIX: &str = ".reserve";

impl FileStorage {
    /// Open (creating if absent) the record log at `path` and REPLAY it to recover the
    /// persisted Raft state.
    ///
    /// Replay reads frames in order, verifying each frame's length and CRC, and applies the
    /// records to the mirror. If the file ends with a write that did not come to its end
    /// ([`is_unfinished`]), it TRUNCATES the file to the offset
    /// just past the last good record, so the next append starts from a clean boundary
    /// and the torn tail can never be replayed again. A brand-new or empty file
    /// recovers to the initial state (term 0, no vote, empty log).
    ///
    /// # Errors
    ///
    /// If a file cannot be read or is damaged, or if the log and its snapshot do not belong
    /// together. The node has told others what was in there, for example its vote. If it went on
    /// with less, the cluster could decide the same thing twice.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        // Open read+write, creating if absent. We read the whole file to replay, then
        // keep the handle for appends.
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;

        // RECOVER THE SNAPSHOT FIRST (Raft section 7): if the sidecar holds a valid
        // snapshot, seed the mirror's snapshot + `log_start` from it BEFORE replaying the
        // log, so the surviving log tail (the records still in the file after the last
        // compaction) is positioned just above `last_included_index`. An absent
        // sidecar yields no snapshot (the whole-log path, byte-identical to pre-3c).
        let snapshot = load_snapshot_file(&beside(&path, SNAPSHOT_SUFFIX))?;
        let mut seed = Mirror::default();
        if let Some(snapshot) = snapshot {
            seed.log_start = snapshot.meta.last_included_index + 1;
            seed.snap_meta = Some(snapshot.meta);
            seed.snap_members = match snapshot.members {
                Some(members) => Some(members),
                None => load_old_members(&beside(&path, OLD_MEMBERS_SUFFIX))?,
            };
            seed.snap_data = snapshot.data;
        }

        let (mirror, good_len) = replay_into(seed, &bytes)?;
        let snapshot_term = mirror.snap_meta.map_or(0, |meta| meta.last_included_term);
        if mirror.current_term < snapshot_term {
            return Err(damaged("it is older than the snapshot beside it"));
        }

        // If a torn / partial tail was found, physically truncate the file to the last
        // good offset so future appends are clean and a re-open sees no torn record.
        if good_len < bytes.len() {
            tracing::warn!(
                path = %path.display(),
                at = good_len,
                bytes = bytes.len() - good_len,
                "the last write to the cluster's log did not come to its end, so it does not count"
            );
            file.set_len(good_len as u64)?;
            file.sync_all()?;
        }
        Ok(FileStorage {
            file,
            end: good_len as u64,
            path,
            mirror,
            reserve: None,
        })
    }

    /// From now on, keep some room for this log ([`RESERVE`]), so that this node can still take part in the cluster when the
    /// disk is full.
    pub fn keep_room(&mut self) {
        self.reserve = Some(Reserve {
            is_there: false,
            clock: SystemEnv::new(),
            tried: None,
        });
        self.look_after_reserve();
    }

    /// If the room that is kept for this log is not there, try to get it, but not all the time.
    fn look_after_reserve(&mut self) {
        let Some(reserve) = self.reserve.as_mut().filter(|it| !it.is_there) else {
            return;
        };
        let now = reserve.clock.now();
        let is_late = |tried| now.saturating_duration_since(tried) >= TRY_AGAIN;
        if !reserve.tried.is_none_or(is_late) {
            return;
        }
        reserve.tried = Some(now);
        let path = beside(&self.path, RESERVE_SUFFIX);
        if path.exists() {
            reserve.is_there = true;
            return;
        }
        // For zeros, a file system that compresses its files would not keep any room.
        let mut random = SplitMix64::new(1);
        let numbers = repeat_with(|| random.next_u64().to_le_bytes());
        let bytes: Vec<u8> = numbers.take(RESERVE / 8).flatten().collect();
        match replace(&path, &bytes) {
            Ok(()) => {
                reserve.is_there = true;
                tracing::info!(
                    path = %path.display(),
                    "raft: this file keeps 1 MB free for the cluster's log, for the time when the disk is full"
                );
            }
            Err(why) => tracing::warn!(
                path = %path.display(),
                %why,
                "raft: no room can be kept for the cluster's log, so this node can't take part in the cluster any more when \
                 the disk is full"
            ),
        }
    }

    /// Give away the room that is kept for this log, so that it can be used. `false`: there is none.
    fn use_reserve(&mut self) -> bool {
        let Some(reserve) = self.reserve.as_mut().filter(|it| it.is_there) else {
            return false;
        };
        reserve.is_there = false;
        reserve.tried = Some(reserve.clock.now());
        let _ = std::fs::remove_file(beside(&self.path, RESERVE_SUFFIX));
        tracing::warn!(
            path = %self.path.display(),
            "raft: the disk with the cluster's log is full. The log uses the 1 MB now that was kept for it. When that is full as \
             well, this node can't take part in the cluster any more"
        );
        true
    }

    /// Do `write`, and only come back when that is done, because this node must not say anything that it has not written down.
    /// If there was no room, `write` is called again, and has to begin anew. So this can take until somebody makes room.
    ///
    /// # Panics
    ///
    /// If it does not work for another reason. Then nobody knows what is on the disk.
    fn surely(&mut self, write: impl Fn(&mut Self) -> io::Result<()>) {
        let mut pauses = 0_u32;
        while let Err(why) = write(self) {
            let is_full = matches!(
                why.kind(),
                ErrorKind::StorageFull | ErrorKind::QuotaExceeded
            );
            let path = self.path.display();
            assert!(is_full, "can't write the cluster's log '{path}': {why}");
            if self.use_reserve() {
                continue;
            }
            // Some file systems need a moment until they give away what is free. And if this server is just trying to save what
            // it has, and there is not enough room for that, it will be free again soon.
            if pauses % SAY_AGAIN == 1 {
                tracing::error!(
                    path = %self.path.display(),
                    "raft: the disk with the cluster's log is full, so this node can't take part in the cluster until there is \
                     room again"
                );
            }
            pauses = pauses.wrapping_add(1);
            std::thread::sleep(PAUSE);
        }
        if pauses > 1 {
            tracing::info!(
                path = %self.path.display(),
                "raft: there is room for the cluster's log again"
            );
        }
        self.look_after_reserve();
    }

    /// Give the log at `from` another name, together with the files that belong to it. If the machine goes down in between, doing
    /// the same again does the rest.
    ///
    /// # Errors
    ///
    /// If one of them can't be renamed.
    pub fn rename(from: &Path, to: &Path) -> io::Result<()> {
        // The log comes last. So whoever finds it under its new name has everything.
        for suffix in [RESERVE_SUFFIX, OLD_MEMBERS_SUFFIX, SNAPSHOT_SUFFIX, ""] {
            match std::fs::rename(beside(from, suffix), beside(to, suffix)) {
                Ok(()) => fsync_dir(to),
                // Not every log has them, or the last time it has come as far as this.
                Err(e) if e.kind() == io::ErrorKind::NotFound && !suffix.is_empty() => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// The node whose log this is. `None`: an older version has written it, or nobody has said so yet.
    #[must_use]
    pub fn owner(&self) -> Option<NodeId> {
        self.mirror.owner
    }

    /// The [`Self::owner`] of the log at `path`. The files that belong to it need not be there.
    ///
    /// # Errors
    ///
    /// If it can't be read.
    pub fn owner_of(path: &Path) -> io::Result<Option<NodeId>> {
        let bytes = std::fs::read(path)?;
        let (mut at, mut owner) = (0, None);
        while let Some(body) = body_at(&bytes, at) {
            if let Some(Record::SetOwner(node)) = decode_body(body) {
                owner = Some(node);
            }
            at += FRAME_HEADER_LEN + body.len();
        }
        Ok(owner)
    }

    /// This is the log of `node`, and no other node must go on with it.
    ///
    /// # Errors
    ///
    /// If that can't be written down.
    pub fn set_owner(&mut self, node: NodeId) -> io::Result<()> {
        let record = Record::SetOwner(node);
        self.append_frame(&encode_frame(&record))?;
        self.mirror.apply(record);
        Ok(())
    }

    /// The path of the underlying record log (for diagnostics / tests).
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Persist a snapshot (Raft section 7): write it to a sidecar `.snap` file
    /// ATOMICALLY (write a `.snap.tmp`, fsync it, rename over the real path) and update
    /// the mirror's in-memory snapshot. The atomic rename means a crash mid-write leaves
    /// either the old snapshot or the new one, never a torn one, so a reopen always loads
    /// a consistent snapshot, with the members that belong to it. The log file is UNTOUCHED
    /// here; compaction
    /// ([`compact_log_to`](FileStorage::compact_log_to)) drops the redundant log prefix
    /// in a separate, idempotent step, so a crash between the two is safe (the worst case
    /// is a snapshot plus a log that still holds the snapshotted prefix, which replay
    /// reconciles).
    fn persist_snapshot(&mut self, meta: SnapshotMeta, members: &Members, data: &[u8]) {
        let frame = encode_snapshot_frame(meta, members, data);
        self.surely(|log| replace(&beside(&log.path, SNAPSHOT_SUFFIX), &frame));
        // What an older version may have left there does not count any more.
        let _ = std::fs::remove_file(beside(&self.path, OLD_MEMBERS_SUFFIX));
        // Mirror the snapshot in memory (reads serve from the mirror).
        self.mirror.snap_meta = Some(meta);
        self.mirror.snap_members = Some(members.clone());
        self.mirror.snap_data = data.to_vec();
    }

    /// Compact the log to `index` (Raft section 7): drop every entry with index `<=
    /// index` from the mirror, then PHYSICALLY REWRITE the on-disk log so it holds only
    /// the surviving suffix (plus everything else that the mirror knows, re-stated as records so a fresh
    /// reopen recovers it). The rewrite goes through a `.tmp` + atomic rename, so a crash
    /// leaves either the pre-compaction log or the compacted one. On reopen the snapshot
    /// sidecar supplies `log_start`, so the rewritten suffix lines up just above
    /// `last_included_index`. An `index` below the current start (a stale / duplicate
    /// compaction) is a no-op. The caller persists the snapshot FIRST, so the dropped
    /// prefix is always recoverable from it.
    fn compact_log_to(&mut self, index: u64) {
        let start = self.mirror.start();
        if index < start || index == 0 {
            return;
        }
        // Drop the prefix from the mirror (entries with index in [start, index]).
        let drop = usize::try_from(index - start + 1).unwrap_or(usize::MAX);
        let drop = drop.min(self.mirror.log.len());
        self.mirror.log.drain(..drop);
        self.mirror.log_start = index + 1;

        self.surely(Self::rewrite);
    }

    /// Write the log anew: everything that the mirror knows but the entries, then the entries. This is the ONE place where the
    /// append-only file is rewritten. That is safe because the snapshot already has what is not in the mirror any more, and
    /// the rewrite is atomic (tmp + rename).
    fn rewrite(&mut self) -> io::Result<()> {
        let mut records = vec![
            Record::SetTerm(self.mirror.current_term),
            Record::SetVote(self.mirror.voted_for),
        ];
        records.extend(self.mirror.cluster.map(Record::SetCluster));
        if self.mirror.is_partial {
            records.push(Record::SetPartial(true));
        }
        records.extend(self.mirror.owner.map(Record::SetOwner));
        if !self.mirror.log.is_empty() {
            records.push(Record::Append(self.mirror.log.clone()));
        }
        let mut buf = Vec::new();
        for record in &records {
            buf.extend_from_slice(&encode_frame(record));
        }
        replace(&self.path, &buf)?;
        // The file that was open until now is gone.
        self.file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        self.end = buf.len() as u64;
        Ok(())
    }

    /// Append one framed record to the file, fsync, then apply it to the mirror.
    ///
    /// The fsync is the persist-before-respond barrier: the record is on stable storage
    /// before this returns, so a crash right after the call cannot lose it. The mirror
    /// is updated AFTER the durable write, so the in-memory view never reflects a
    /// mutation that is not yet durable.
    fn append_record(&mut self, record: Record) {
        let frame = encode_frame(&record);
        self.surely(|log| log.append_frame(&frame));
        self.mirror.apply(record);
    }

    /// Write a frame behind the records. After an error, a part of it may be there. That does not count, and the next one takes
    /// its place.
    fn append_frame(&mut self, frame: &[u8]) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(self.end))?;
        put(&mut self.file, frame)?;
        self.end += frame.len() as u64;
        Ok(())
    }
}

/// Write `bytes` into the file, and only come back when they are on the disk.
fn put(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    #[cfg(test)]
    tests::disk::has_room(file, bytes)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// Put `bytes` into the file at `path` instead of what is there. If the machine goes down meanwhile, it has the one or the other.
fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let new = beside(path, ".tmp");
    if let Err(why) = File::create(&new).and_then(|mut file| put(&mut file, bytes)) {
        // If there was no room, a part of it would only take away the last of that.
        let _ = std::fs::remove_file(&new);
        return Err(why);
    }
    std::fs::rename(&new, path)?;
    // Otherwise the new name can get lost on some file systems if the machine goes down now.
    fsync_dir(path);
    Ok(())
}

/// Replay raw log-file bytes into `mirror` (pre-seeded with the recovered
/// snapshot + `log_start`), returning the rebuilt mirror and the byte length of the
/// VALID prefix (the offset just past the last good record).
///
/// The returned length is where the file should be truncated, as anything after that comes from a
/// write that did not come to its end. Seeding (rather than starting from `Mirror::default`) is how
/// a compacted log's surviving suffix lines up just above the snapshot's
/// `last_included_index` (Raft section 7).
fn replay_into(mut mirror: Mirror, bytes: &[u8]) -> io::Result<(Mirror, usize)> {
    let mut at = 0;
    while let Some(body) = body_at(bytes, at) {
        let Some(record) = decode_body(body) else {
            let why = format!("it has a record of a later version at byte {at}");
            return Err(damaged(why));
        };
        if let Record::Append(entries) = &record {
            let mut next = mirror.start() + mirror.log.len() as u64;
            for entry in entries {
                if entry.index >= mirror.start() {
                    if entry.index != next {
                        let why =
                            format!("entry {next} is neither in it nor in the snapshot beside it");
                        return Err(damaged(why));
                    }
                    next += 1;
                }
            }
        }
        mirror.apply(record);
        at += FRAME_HEADER_LEN + body.len();
    }
    if at < bytes.len() && !is_unfinished(bytes, at) {
        return Err(damaged(format!("it is damaged at byte {at}")));
    }
    Ok((mirror, at))
}

/// Whether what begins at `at`, where there is no record, can come from a write that did not come
/// to its end, because the machine went down. This does not count: nobody has heard of it, since the
/// node says nothing before all of it is written.
///
/// A part of it is missing then: the end of the file, or a sector, which has nothing but zeros. And
/// nothing comes after it. Only damage to the very last record can look the same.
fn is_unfinished(bytes: &[u8], at: usize) -> bool {
    let is_missing = |sector: usize| {
        let from = at.max(sector * SECTOR);
        let to = bytes.len().min((sector + 1) * SECTOR);
        bytes[from..to].iter().all(|&byte| byte == 0)
    };
    let Some((body, _)) = header_at(bytes, at) else {
        return true;
    };
    // It says itself where it ends, unless the sectors with its length are missing.
    let has_length = !is_missing(at / SECTOR) && !is_missing((at + 3) / SECTOR);
    let goes_on = has_length && body.end < bytes.len();
    let is_a_record = |at| {
        let (body, crc) = header_at(bytes, at)?;
        let body = bytes.get(body)?;
        decode_body(body).filter(|_| crc32(body) == crc)
    };
    if goes_on || (at + 1..bytes.len()).any(|at| is_a_record(at).is_some()) {
        return false;
    }
    body.end > bytes.len() || (at / SECTOR..bytes.len().div_ceil(SECTOR)).any(is_missing)
}

/// Where the body of the frame is that begins at `at`, and its checksum. `None` if the file ends
/// before.
fn header_at(bytes: &[u8], at: usize) -> Option<(Range<usize>, u32)> {
    let (length, rest) = bytes.get(at..)?.split_first_chunk()?;
    let (crc, _) = rest.split_first_chunk()?;
    let from = at + FRAME_HEADER_LEN;
    let to = from.saturating_add(u32::from_le_bytes(*length) as usize);
    Some((from..to, u32::from_le_bytes(*crc)))
}

/// The body of the frame that begins at `at`. `None` if there is none, or if it is damaged.
fn body_at(bytes: &[u8], at: usize) -> Option<&[u8]> {
    let (body, crc) = header_at(bytes, at)?;
    let body = bytes.get(body)?;
    // Zeros would be a frame without anything in it.
    (!body.is_empty() && crc32(body) == crc).then_some(body)
}

/// Why a node cannot go on with what it has written before.
fn damaged(why: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.into())
}

// ---------------------------------------------------------------------------
// Snapshot sidecar file (Raft section 7).
// ---------------------------------------------------------------------------

/// The path of a file beside the log at `log_path`.
fn beside(log_path: &Path, suffix: &str) -> PathBuf {
    let mut p = log_path.to_path_buf().into_os_string();
    p.push(suffix);
    PathBuf::from(p)
}

/// Frame a snapshot for the sidecar file: the SAME `[u32 body_len][u32 crc32(body)][body]`
/// framing as a log record, where `body` is `[u64 last_included_index][u64
/// last_included_term][blob data]`, then who the members are
/// ([`put_members_at_end`]). The CRC lets a reopen reject a damaged one.
fn encode_snapshot_frame(meta: SnapshotMeta, members: &Members, data: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + data.len());
    put_u64(&mut body, meta.last_included_index);
    put_u64(&mut body, meta.last_included_term);
    put_blob(&mut body, data);
    put_members_at_end(&mut body, members);
    frame(&body)
}

/// What `read` finds in the frame in the file at `path`, which is beside the log. `None` if there
/// is no such file.
fn read_beside<T>(
    path: &Path,
    read: impl FnOnce(&mut Cursor<'_>) -> Option<T>,
) -> io::Result<Option<T>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            let why = format!("'{}' beside it: {e}", path.display());
            return Err(io::Error::new(e.kind(), why));
        }
    };
    let content = body_at(&bytes, 0).and_then(|body| {
        let mut cur = Cursor::new(body);
        read(&mut cur).filter(|_| cur.at_end())
    });
    let is_damaged = || damaged(format!("'{}' beside it is damaged", path.display()));
    content.map(Some).ok_or_else(is_damaged)
}

/// What is in the snapshot sidecar.
struct Snapshot {
    meta: SnapshotMeta,
    /// `None` in one that was written by 0.1.0.
    members: Option<Members>,
    data: Vec<u8>,
}

/// Load the snapshot sidecar at `path`, or `None` if there is none.
fn load_snapshot_file(path: &Path) -> io::Result<Option<Snapshot>> {
    read_beside(path, |cur| {
        let meta = SnapshotMeta {
            last_included_index: cur.u64()?,
            last_included_term: cur.u64()?,
        };
        let data = cur.blob()?;
        let members = if cur.at_end() {
            None
        } else {
            Some(get_members_at_end(cur)?)
        };
        Some(Snapshot {
            meta,
            members,
            data,
        })
    })
}

/// Best-effort fsync of `path`'s PARENT directory so a rename's directory-entry update is durable
/// (production durability fix). The atomic `tmp -> fsync -> rename` writes here already fsync the
/// FILE contents, but the rename itself only durably commits once the PARENT DIRECTORY is fsync'd:
/// on some filesystems a crash right after a rename can otherwise lose the directory-entry update
/// even though the file bytes are on disk, reverting to the old name (or losing the entry). Mirrors
/// the snapshot-persist crate's `fsync_dir` helper (this crate is a leaf and does not depend on the
/// snapshot crate, so the small helper is mirrored rather than imported). A failure here is
/// NON-FATAL (some platforms refuse to open a directory for sync): the file contents are already
/// durable and the rename is atomic, so the worst case is a slightly-less-durable directory entry,
/// never corruption -- silently ignored.
fn fsync_dir(path: &Path) {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Ok(dir) = File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
}

/// Who the members are as of the snapshot of an older version, see [`OLD_MEMBERS_SUFFIX`]. If there
/// is no such file, the engine goes by the configuration.
fn load_old_members(path: &Path) -> io::Result<Option<Members>> {
    read_beside(path, get_members_at_end)
}

impl RaftStorage for FileStorage {
    fn current_term(&self) -> u64 {
        self.mirror.current_term
    }

    fn set_current_term(&mut self, term: u64) {
        self.append_record(Record::SetTerm(term));
    }

    fn voted_for(&self) -> Option<NodeId> {
        self.mirror.voted_for
    }

    fn set_voted_for(&mut self, v: Option<NodeId>) {
        self.append_record(Record::SetVote(v));
    }

    fn last_log_index(&self) -> u64 {
        self.mirror.log.last().map_or_else(
            || self.mirror.snap_meta.map_or(0, |m| m.last_included_index),
            |e| e.index,
        )
    }

    fn last_log_term(&self) -> u64 {
        self.mirror.log.last().map_or_else(
            || self.mirror.snap_meta.map_or(0, |m| m.last_included_term),
            |e| e.term,
        )
    }

    fn append(&mut self, entry: LogEntry) {
        self.append_record(Record::Append(vec![entry]));
    }

    fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            // The empty-log sentinel always "matches" prev_log_index 0 (Figure 2
            // AppendEntries rule 2), same as MemStorage.
            return 0;
        }
        // A snapshot answers the term at its last_included_index even after the entry
        // was compacted away (Raft section 7).
        if let Some(meta) = self.mirror.snap_meta {
            if index == meta.last_included_index {
                return meta.last_included_term;
            }
        }
        self.mirror
            .pos_of(index)
            .map_or(0, |pos| self.mirror.log[pos].term)
    }

    fn entries_from(&self, index: u64) -> Vec<LogEntry> {
        let start = self.mirror.start();
        let from = index.max(start);
        let Ok(pos) = usize::try_from(from - start) else {
            return Vec::new();
        };
        self.mirror
            .log
            .get(pos..)
            .map_or_else(Vec::new, <[LogEntry]>::to_vec)
    }

    fn truncate_from(&mut self, index: u64) {
        self.append_record(Record::Truncate(index));
    }

    fn append_entries(&mut self, entries: &[LogEntry]) {
        // One record, one fsync (the AppendEntries RPC's single stable-storage barrier).
        if !entries.is_empty() {
            self.append_record(Record::Append(entries.to_vec()));
        }
    }

    fn entry_at(&self, index: u64) -> Option<LogEntry> {
        if index == 0 {
            return None;
        }
        self.mirror
            .pos_of(index)
            .map(|pos| self.mirror.log[pos].clone())
    }

    fn save_snapshot(&mut self, meta: SnapshotMeta, members: &Members, data: &[u8]) {
        self.persist_snapshot(meta, members, data);
    }

    fn load_snapshot(&self) -> Option<(SnapshotMeta, &[u8])> {
        self.mirror
            .snap_meta
            .map(|meta| (meta, &self.mirror.snap_data[..]))
    }

    fn snapshot_members(&self) -> Option<Members> {
        self.mirror.snap_members.clone()
    }

    fn cluster(&self) -> Option<u64> {
        let in_snapshot = self.mirror.snap_members.as_ref();
        in_snapshot
            .and_then(Members::cluster_number)
            .or(self.mirror.cluster)
    }

    fn set_cluster(&mut self, cluster: u64) {
        self.append_record(Record::SetCluster(cluster));
    }

    fn is_partial(&self) -> bool {
        self.mirror.is_partial
    }

    fn set_partial(&mut self, is_partial: bool) {
        self.append_record(Record::SetPartial(is_partial));
    }

    fn compact_to(&mut self, index: u64) {
        self.compact_log_to(index);
    }

    fn log_start_index(&self) -> u64 {
        self.mirror.start()
    }
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_raft::{ConfigCmd, EntryPayload, MemStorage};
    use std::collections::BTreeSet;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// In a test, a folder can be a disk of its own, which is full after so many bytes.
    pub(super) mod disk {
        use super::*;
        use std::cell::RefCell;

        thread_local! {
            /// The one on which this thread writes.
            static DISK: RefCell<Option<Disk>> = const { RefCell::new(None) };
        }

        #[derive(Clone)]
        pub(super) struct Disk {
            pub folder: PathBuf,
            size: Arc<AtomicU64>,
            /// How often something did not fit.
            refusals: Arc<AtomicU64>,
        }

        impl Disk {
            /// An empty one without a limit.
            pub fn new(name: &str) -> Disk {
                let folder = temp_path(name).with_extension("disk");
                let _ = std::fs::remove_dir_all(&folder);
                std::fs::create_dir(&folder).unwrap();
                Disk {
                    folder,
                    size: Arc::new(AtomicU64::new(u64::MAX)),
                    refusals: Arc::default(),
                }
            }

            /// From now on, this thread writes on it.
            pub fn is_mine(&self) {
                DISK.set(Some(self.clone()));
            }

            pub fn open(&self) -> FileStorage {
                FileStorage::open(self.folder.join("log")).unwrap()
            }

            pub fn files(&self) -> Vec<String> {
                let files = self.folder.read_dir().unwrap();
                let names = files.map(|file| file.unwrap().file_name().into_string().unwrap());
                let mut names: Vec<_> = names.collect();
                names.sort();
                names
            }

            pub fn has_reserve(&self) -> bool {
                self.files().contains(&"log.reserve".to_owned())
            }

            /// Another one with the same files.
            pub fn copy(&self, name: &str) -> Disk {
                let copy = Disk::new(name);
                for file in self.files() {
                    std::fs::copy(self.folder.join(&file), copy.folder.join(file)).unwrap();
                }
                copy
            }

            fn used(&self) -> u64 {
                let files = self.folder.read_dir().unwrap();
                files
                    .map(|file| file.unwrap().metadata().unwrap().len())
                    .sum()
            }

            /// There is room for so many more bytes on it.
            pub fn has_room_for(&self, bytes: usize) {
                self.size
                    .store(self.used() + bytes as u64, Ordering::Relaxed);
            }

            /// How often something did not fit since the last question.
            pub fn refusals(&self) -> u64 {
                self.refusals.swap(0, Ordering::Relaxed)
            }
        }

        /// Whether `bytes` have enough room at the current place in `file`. If not, those are written that have.
        pub(in super::super) fn has_room(file: &mut File, bytes: &[u8]) -> io::Result<()> {
            let Some(disk) = DISK.with_borrow(Clone::clone) else {
                return Ok(());
            };
            let size = disk.size.load(Ordering::Relaxed);
            // What it has behind this place is written over.
            let behind = file.metadata()?.len() - file.stream_position()?;
            let room = size.saturating_sub(disk.used()).saturating_add(behind);
            let room = usize::try_from(room).unwrap();
            if bytes.len() <= room {
                return Ok(());
            }
            disk.refusals.fetch_add(1, Ordering::Relaxed);
            file.write_all(&bytes[..room])?;
            Err(ErrorKind::StorageFull.into())
        }
    }

    /// A deterministic temp-file path for a test, derived from the TEST NAME plus this
    /// process's id. NO clock and NO RNG (ADR-0003 / the determinism lint forbid both,
    /// in tests too): the test name makes the path unique ACROSS tests, and the pid
    /// makes it unique across concurrent `cargo test` runs / processes, so two tests
    /// never collide on one file. The caller removes any stale file at the start, so a
    /// previous run's leftover never contaminates a fresh open.
    fn temp_path(test_name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "ironcache-raft-net-filestorage-{}-{}.log",
            test_name,
            std::process::id()
        ));
        p
    }

    /// A fresh, removed path for `test_name`: derive the deterministic path and delete
    /// any leftover so the test starts from a guaranteed-absent file.
    fn fresh_path(test_name: &str) -> PathBuf {
        let p = temp_path(test_name);
        cleanup(&p);
        p
    }

    /// Remove the test's files (best-effort cleanup at the end of a test).
    fn cleanup(path: &Path) {
        for suffix in ["", SNAPSHOT_SUFFIX, OLD_MEMBERS_SUFFIX, RESERVE_SUFFIX] {
            let _ = std::fs::remove_file(beside(path, suffix));
        }
    }

    fn members(voters: &[u64], learners: &[u64]) -> Members {
        let nodes = |ids: &[u64]| ids.iter().copied().map(NodeId).collect();
        Members {
            cluster: 0,
            voters: nodes(voters),
            learners: nodes(learners),
        }
    }

    /// A small set of entries spanning every payload kind, for the log-recovery tests.
    fn sample_entries() -> Vec<LogEntry> {
        vec![
            LogEntry {
                term: 1,
                index: 1,
                payload: EntryPayload::Noop,
            },
            LogEntry {
                term: 2,
                index: 2,
                payload: EntryPayload::Bytes(b"hello-durable-world".to_vec()),
            },
            LogEntry {
                term: 3,
                index: 3,
                payload: EntryPayload::Config(ConfigCmd::AddNode {
                    id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                    host: "10.0.0.5".to_owned(),
                    port: 6379,
                }),
            },
        ]
    }

    #[test]
    fn crc32_matches_known_check_value() {
        // The canonical CRC-32 (IEEE / zlib) check value for the ASCII "123456789" is
        // 0xCBF43926; pinning it proves our inline implementation is the standard one.
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        // Empty input is the post-final-XOR of the all-ones initial state: 0.
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn frame_round_trips_every_record_kind() {
        // Each record kind must frame -> replay back to itself. Build a buffer of one
        // frame per kind (including every payload / config shape via an Append)
        // and replay it; the mirror must reflect the applied sequence and the valid
        // prefix must be the whole buffer (nothing torn).
        let records = vec![
            Record::SetTerm(42),
            Record::SetVote(Some(NodeId(7))),
            Record::SetVote(None),
            Record::Append(vec![
                LogEntry {
                    term: 1,
                    index: 1,
                    payload: EntryPayload::Noop,
                },
                LogEntry {
                    term: 2,
                    index: 2,
                    payload: EntryPayload::Config(ConfigCmd::AssignSlots {
                        node: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                        slots: vec![0, 1, 16_383],
                    }),
                },
            ]),
            Record::Truncate(2),
            Record::SetCluster(99),
            Record::SetPartial(false),
            Record::SetPartial(true),
            Record::SetOwner(NodeId(5)),
        ];
        let mut buf = Vec::new();
        for r in &records {
            buf.extend_from_slice(&encode_frame(r));
        }
        let (mirror, good_len) = replay_into(Mirror::default(), &buf).unwrap();
        assert_eq!(good_len, buf.len(), "every frame must be valid");
        // After SetTerm(42), SetVote(7), SetVote(None), append 2 entries, Truncate(2):
        // term 42, no vote, log holds only the index-1 entry.
        assert_eq!(mirror.current_term, 42);
        assert_eq!(mirror.voted_for, None);
        assert_eq!(mirror.cluster, Some(99));
        assert!(mirror.is_partial);
        assert_eq!(mirror.owner, Some(NodeId(5)));
        assert_eq!(mirror.log.len(), 1);
        assert_eq!(mirror.log[0].index, 1);
    }

    #[test]
    fn recovers_term_vote_and_log_after_reopen() {
        let path = fresh_path("recovers_term_vote_and_log_after_reopen");

        let entries = sample_entries();
        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            s.set_current_term(7);
            s.set_voted_for(Some(NodeId(3)));
            for e in &entries {
                s.append(e.clone());
            }
            // s dropped here (its File closes); the on-disk log is the source of truth.
        }

        let s = FileStorage::open(&path).expect("reopen recovers");
        assert_eq!(s.current_term(), 7, "current_term must survive a reopen");
        assert_eq!(
            s.voted_for(),
            Some(NodeId(3)),
            "voted_for must survive a reopen"
        );
        assert_eq!(s.last_log_index(), 3);
        assert_eq!(s.last_log_term(), 3);
        // The whole log must match, both via entry_at and entries_from.
        for e in &entries {
            assert_eq!(s.entry_at(e.index).as_ref(), Some(e));
        }
        assert_eq!(s.entries_from(1), entries);
        assert_eq!(s.entries_from(2), entries[1..].to_vec());

        cleanup(&path);
    }

    #[test]
    fn every_kind_of_entry_survives_a_restart() {
        let path = fresh_path("every_kind_of_entry_survives_a_restart");
        let entries = (1..).zip(crate::entry::tests::every_kind_of_entry());
        let entries: Vec<LogEntry> = entries
            .map(|(index, entry)| LogEntry { index, ..entry })
            .collect();
        let mut s = FileStorage::open(&path).expect("open fresh");
        for entry in &entries {
            s.append(entry.clone());
        }
        drop(s);
        let s = FileStorage::open(&path).expect("reopen recovers");
        assert_eq!(s.entries_from(1), entries);
        cleanup(&path);
    }

    #[test]
    fn truncate_then_recover() {
        let path = fresh_path("truncate_then_recover");

        let new_at_3 = LogEntry {
            term: 9,
            index: 3,
            payload: EntryPayload::Bytes(b"post-truncate-entry-3".to_vec()),
        };
        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            // Append entries 1..=5.
            for i in 1..=5u64 {
                s.append(LogEntry {
                    term: 1,
                    index: i,
                    payload: EntryPayload::Bytes(format!("orig-{i}").into_bytes()),
                });
            }
            assert_eq!(s.last_log_index(), 5);
            // Truncate from index 3 (drops 3, 4, 5), then append a NEW entry at 3.
            s.truncate_from(3);
            assert_eq!(s.last_log_index(), 2);
            s.append(new_at_3.clone());
            assert_eq!(s.last_log_index(), 3);
        }

        let s = FileStorage::open(&path).expect("reopen recovers post-truncate state");
        // The recovered log is [1, 2, 3'] (post-truncate), NOT the pre-truncate tail.
        assert_eq!(s.last_log_index(), 3);
        assert_eq!(
            s.entry_at(1).unwrap().payload,
            EntryPayload::Bytes(b"orig-1".to_vec())
        );
        assert_eq!(
            s.entry_at(2).unwrap().payload,
            EntryPayload::Bytes(b"orig-2".to_vec())
        );
        // Index 3 is the post-truncate entry, term 9, not the original term-1 "orig-3".
        assert_eq!(s.entry_at(3).as_ref(), Some(&new_at_3));
        // There is no index 4 or 5 anymore.
        assert_eq!(s.entry_at(4), None);
        assert_eq!(s.entry_at(5), None);

        cleanup(&path);
    }

    #[test]
    fn torn_trailing_record_is_ignored_on_replay() {
        let path = fresh_path("torn_trailing_record_is_ignored_on_replay");

        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            s.set_current_term(4);
            s.set_voted_for(Some(NodeId(2)));
            s.append(LogEntry {
                term: 4,
                index: 1,
                payload: EntryPayload::Bytes(b"committed".to_vec()),
            });
        }

        // Append GARBAGE directly to the file: a plausible-looking but corrupt trailing
        // record (a header claiming a body plus a too-short / wrong-CRC body). This
        // simulates a write that died mid-append.
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            // body_len says 16, crc is bogus, and we write only 4 body bytes: the body
            // runs past EOF AND the CRC is wrong, both of which replay must reject.
            f.write_all(&16u32.to_le_bytes()).unwrap();
            f.write_all(&0xDEAD_BEEFu32.to_le_bytes()).unwrap();
            f.write_all(&[0xAA, 0xBB, 0xCC, 0xDD]).unwrap();
            f.sync_all().unwrap();
        }

        // Reopen: the torn record is dropped, recovery yields the last consistent state,
        // and the file is truncated to the last good offset.
        let len_before_reopen = std::fs::metadata(&path).unwrap().len();
        {
            let s = FileStorage::open(&path).expect("reopen ignores torn tail");
            assert_eq!(s.current_term(), 4);
            assert_eq!(s.voted_for(), Some(NodeId(2)));
            assert_eq!(s.last_log_index(), 1);
            assert_eq!(
                s.entry_at(1).unwrap().payload,
                EntryPayload::Bytes(b"committed".to_vec())
            );
        }
        let len_after_reopen = std::fs::metadata(&path).unwrap().len();
        assert!(
            len_after_reopen < len_before_reopen,
            "the torn tail must be truncated away ({len_after_reopen} < {len_before_reopen})"
        );

        // A subsequent append + reopen round-trips cleanly (the file is a clean
        // boundary again, so the new record is the new valid tail).
        {
            let mut s = FileStorage::open(&path).expect("reopen clean");
            s.append(LogEntry {
                term: 5,
                index: 2,
                payload: EntryPayload::Bytes(b"after-recovery".to_vec()),
            });
        }
        let s = FileStorage::open(&path).expect("final reopen");
        assert_eq!(s.last_log_index(), 2);
        assert_eq!(
            s.entry_at(2).unwrap().payload,
            EntryPayload::Bytes(b"after-recovery".to_vec())
        );

        cleanup(&path);
    }

    /// A node cannot go on with these files. Why not?
    fn why_not(path: &Path) -> String {
        let before = std::fs::read(path).unwrap();
        let why = FileStorage::open(path).unwrap_err().to_string();
        assert!(
            before == std::fs::read(path).unwrap(),
            "it has changed: {why}"
        );
        why
    }

    #[test]
    fn a_damaged_log_is_not_taken_for_a_shorter_one() {
        let path = fresh_path("a_damaged_log_is_not_taken_for_a_shorter_one");
        let mut storage = FileStorage::open(&path).unwrap();
        storage.set_current_term(3);
        storage.append_entries(&sample_entries());
        let last = usize::try_from(std::fs::metadata(&path).unwrap().len()).unwrap();
        storage.set_voted_for(Some(NodeId(2)));
        let right = std::fs::read(&path).unwrap();
        for at in 0..last {
            for bit in 0..8 {
                let mut content = right.clone();
                content[at] ^= 1 << bit;
                std::fs::write(&path, content).unwrap();
                let why = why_not(&path);
                assert!(why.starts_with("it is damaged at byte "), "{at}: {why}");
            }
        }
        // If the length of the last record is too large now, this looks like a write that has no
        // end.
        for at in last + 4..right.len() {
            let mut content = right.clone();
            content[at] ^= 1;
            std::fs::write(&path, content).unwrap();
            assert_eq!(why_not(&path), format!("it is damaged at byte {last}"));
        }

        // Some of these begin in one sector, and have only zeros in the next one.
        let many = encode_frame(&Record::SetTerm(3)).repeat(200);
        for at in (0..many.len()).step_by(many.len() / 200) {
            let mut content = many.clone();
            content[at + FRAME_HEADER_LEN + 1] ^= 1;
            std::fs::write(&path, content).unwrap();
            assert_eq!(why_not(&path), format!("it is damaged at byte {at}"));
        }

        let mut content = right.clone();
        content.extend(frame(&[REC_SET_PARTIAL + 1, 0]));
        std::fs::write(&path, content).unwrap();
        let expected = format!("it has a record of a later version at byte {}", right.len());
        assert_eq!(why_not(&path), expected);
        cleanup(&path);
    }

    #[test]
    fn a_write_that_did_not_come_to_its_end_does_not_count() {
        let path = fresh_path("a_write_that_did_not_come_to_its_end_does_not_count");
        let mut storage = FileStorage::open(&path).unwrap();
        storage.set_current_term(3);
        storage.set_voted_for(Some(NodeId(2)));
        let before = std::fs::read(&path).unwrap();
        storage.append_entries(&sample_entries());
        let right = std::fs::read(&path).unwrap();
        for length in before.len()..right.len() {
            std::fs::write(&path, &right[..length]).unwrap();
            let storage = FileStorage::open(&path).unwrap();
            let state = (storage.current_term(), storage.voted_for());
            assert_eq!(state, (3, Some(NodeId(2))));
            assert_eq!(storage.last_log_index(), 0, "{length}");
            assert_eq!(std::fs::read(&path).unwrap(), before, "{length}");
        }
        cleanup(&path);
    }

    /// The file of a node that has made some writes, with where each of them ends, and what it knows
    /// after each.
    fn some_writes(random: &mut SplitMix64) -> (Vec<u8>, Vec<(usize, Mirror)>) {
        let mut knows = Mirror::default();
        let mut file = Vec::new();
        let mut writes = vec![(0, knows.clone())];
        for _ in 0..20 {
            let next = knows.log.len() as u64 + 1;
            let record = match random.gen_below(9) {
                0 => Record::SetTerm(knows.current_term + 1),
                1 => Record::SetVote(Some(NodeId(random.next_u64()))),
                2 => Record::Truncate(1 + random.gen_below(next)),
                3 => Record::SetCluster(random.next_u64()),
                4 => Record::SetPartial(!knows.is_partial),
                5 => Record::SetOwner(NodeId(random.next_u64())),
                kind => {
                    let count = 1 + random.gen_below([1, 1, 12][kind as usize - 6]);
                    let mut one = |index| {
                        let mut some = vec![0; random.gen_below(2000) as usize];
                        let payload = match random.gen_below(5) {
                            0 => EntryPayload::Bytes(some),
                            1 => {
                                some.fill_with(|| random.next_u64() as u8);
                                EntryPayload::Bytes(some)
                            }
                            // These only look like other records.
                            2 => {
                                let mut other = encode_frame(&Record::SetTerm(index));
                                other[4] ^= 1;
                                EntryPayload::Bytes(other.repeat(50))
                            }
                            _ => EntryPayload::Config(ConfigCmd::SetConfigEpoch(index)),
                        };
                        let term = knows.current_term;
                        LogEntry {
                            term,
                            index,
                            payload,
                        }
                    };
                    Record::Append((next..next + count).map(&mut one).collect())
                }
            };
            file.extend(encode_frame(&record));
            knows.apply(record);
            writes.push((file.len(), knows.clone()));
        }
        (file, writes)
    }

    #[test]
    fn of_the_last_write_there_is_all_or_nothing() {
        let mut random = SplitMix64::new(1);
        let mut complete = 0;
        for _ in 0..400 {
            let (file, writes) = some_writes(&mut random);
            let [.., before, after] = &writes[..] else {
                unreachable!()
            };
            for _ in 0..10 {
                // The disk writes its sectors in any order, and the length of the file at any time.
                let mut content = file.clone();
                let most = random.gen_below(4);
                for sector in before.0 / SECTOR..file.len().div_ceil(SECTOR) {
                    if random.gen_below(4) < most {
                        let to = file.len().min((sector + 1) * SECTOR);
                        content[before.0.max(sector * SECTOR)..to].fill(0);
                    }
                }
                if random.gen_below(2) == 0 {
                    let written = (file.len() - before.0) as u64;
                    content.truncate(before.0 + random.gen_below(written) as usize);
                }
                let (knows, length) = replay_into(Mirror::default(), &content).unwrap();
                let is_complete = content == file;
                complete += u32::from(is_complete);
                let expected = if is_complete { after } else { before };
                assert!((length, knows) == *expected, "{} bytes", content.len());
            }
        }
        assert!((400..3600).contains(&complete), "{complete}");
    }

    #[test]
    fn a_hole_in_the_log_is_damage() {
        let mut random = SplitMix64::new(2);
        let mut found = [0; 2];
        for _ in 0..400 {
            let (file, writes) = some_writes(&mut random);
            for _ in 0..10 {
                // One sector, or a block of a file system.
                let size = [SECTOR, 4096][random.gen_below(2) as usize];
                let from = random.gen_below(file.len().div_ceil(size) as u64) as usize * size;
                let to = file.len().min(from + size);
                let mut content = file.clone();
                content[from..to].fill(0);
                let Some(first) = (from..to).find(|&at| content[at] != file[at]) else {
                    continue;
                };
                // The first record that is not right any more.
                let broken = writes.iter().filter(|(end, _)| *end <= first).count() - 1;
                let (begin, knows) = &writes[broken];
                let result = replay_into(Mirror::default(), &content);
                let is_last = broken + 2 == writes.len();
                let has_length = from >= begin + 4;
                let comes_more = writes[..writes.len() - 1].iter().any(|(end, _)| *end >= to);
                if !is_last && (has_length || comes_more) {
                    let expected = format!("it is damaged at byte {begin}");
                    assert_eq!(result.unwrap_err().to_string(), expected);
                    found[usize::from(comes_more)] += 1;
                } else {
                    // Nobody can tell this from a write that did not come to its end.
                    assert!(result.unwrap() == (knows.clone(), *begin));
                }
            }
        }
        assert!(found.iter().all(|&count| count > 100), "{found:?}");
    }

    #[test]
    fn a_damaged_snapshot_is_not_taken_for_none() {
        let path = fresh_path("a_damaged_snapshot_is_not_taken_for_none");
        let snapshot = beside(&path, SNAPSHOT_SUFFIX);
        let mut storage = FileStorage::open(&path).unwrap();
        storage.set_current_term(2);
        let meta = SnapshotMeta {
            last_included_index: 3,
            last_included_term: 2,
        };
        storage.save_snapshot(meta, &members(&[1, 2], &[3]), b"state");
        let right = std::fs::read(&snapshot).unwrap();
        let expected = format!("'{}' beside it is damaged", snapshot.display());
        for at in 0..right.len() {
            let mut damaged = right.clone();
            damaged[at] ^= 1;
            for content in [&damaged, &right[..at]] {
                std::fs::write(&snapshot, content).unwrap();
                assert_eq!(why_not(&path), expected, "{at}");
            }
        }
        std::fs::write(&snapshot, &right).unwrap();
        let storage = FileStorage::open(&path).unwrap();
        assert_eq!(storage.load_snapshot(), Some((meta, &b"state"[..])));
        cleanup(&path);
    }

    #[test]
    fn a_log_goes_only_with_its_own_snapshot() {
        let path = fresh_path("a_log_goes_only_with_its_own_snapshot");
        let snapshot = beside(&path, SNAPSHOT_SUFFIX);
        let mut storage = FileStorage::open(&path).unwrap();
        storage.set_current_term(2);
        for index in 1..=6 {
            let payload = EntryPayload::Noop;
            storage.append(LogEntry {
                term: 2,
                index,
                payload,
            });
        }
        let mut snapshots = Vec::new();
        for last_included_index in [3, 5] {
            let meta = SnapshotMeta {
                last_included_index,
                last_included_term: 2,
            };
            storage.save_snapshot(meta, &members(&[1], &[]), b"state");
            storage.compact_to(last_included_index);
            snapshots.push(std::fs::read(&snapshot).unwrap());
        }
        std::fs::write(&snapshot, &snapshots[0]).unwrap();
        let expected = "entry 4 is neither in it nor in the snapshot beside it";
        assert_eq!(why_not(&path), expected);
        std::fs::remove_file(&snapshot).unwrap();
        let expected = "entry 1 is neither in it nor in the snapshot beside it";
        assert_eq!(why_not(&path), expected);
        std::fs::write(&snapshot, &snapshots[1]).unwrap();
        let log = std::fs::read(&path).unwrap();
        std::fs::write(&path, b"").unwrap();
        assert_eq!(why_not(&path), "it is older than the snapshot beside it");
        std::fs::write(&path, log).unwrap();
        assert_eq!(FileStorage::open(&path).unwrap().entries_from(1).len(), 1);
        cleanup(&path);
    }

    #[test]
    fn a_log_gets_another_name_with_all_that_belongs_to_it() {
        let [from, to] =
            ["from", "to"].map(|name| fresh_path(&format!("a_log_gets_another_name_{name}")));
        for has_come_to in 0..=4 {
            let mut storage = FileStorage::open(&from).unwrap();
            storage.keep_room();
            storage.set_current_term(2);
            for index in 1..=6 {
                storage.append(LogEntry {
                    term: 2,
                    index,
                    payload: EntryPayload::Noop,
                });
            }
            let meta = SnapshotMeta {
                last_included_index: 4,
                last_included_term: 2,
            };
            storage.save_snapshot(meta, &members(&[1], &[]), b"state");
            storage.compact_to(4);
            drop(storage);
            std::fs::write(beside(&from, OLD_MEMBERS_SUFFIX), b"of an older version").unwrap();
            // The machine went down after so many of its files.
            let suffixes = [RESERVE_SUFFIX, OLD_MEMBERS_SUFFIX, SNAPSHOT_SUFFIX, ""];
            for suffix in &suffixes[..has_come_to] {
                std::fs::rename(beside(&from, suffix), beside(&to, suffix)).unwrap();
            }
            if !to.exists() {
                FileStorage::rename(&from, &to).unwrap();
            }
            for suffix in suffixes {
                assert!(!beside(&from, suffix).exists(), "{suffix:?}");
                assert!(beside(&to, suffix).exists(), "{suffix:?}");
            }
            let storage = FileStorage::open(&to).unwrap();
            assert_eq!(storage.load_snapshot().unwrap().1, b"state");
            assert_eq!(storage.entries_from(1).len(), 2);
            cleanup(&to);
        }
        // A log may be alone, but there has to be one.
        drop(FileStorage::open(&from).unwrap());
        FileStorage::rename(&from, &to).unwrap();
        assert!(to.exists());
        assert!(FileStorage::rename(&from, &to).is_err());
        // If something else fails, it can be found under its old name once more.
        FileStorage::rename(&to, &from).unwrap();
        std::fs::write(beside(&from, SNAPSHOT_SUFFIX), "").unwrap();
        std::fs::create_dir(beside(&to, SNAPSHOT_SUFFIX)).unwrap();
        assert!(FileStorage::rename(&from, &to).is_err());
        assert!(from.exists() && !to.exists());
        std::fs::remove_dir(beside(&to, SNAPSHOT_SUFFIX)).unwrap();
        cleanup(&from);
    }

    /// Let it write down everything that a node ever does.
    fn write_all_kinds(log: &mut FileStorage) {
        log.set_current_term(3);
        log.set_voted_for(Some(NodeId(2)));
        log.set_cluster(77);
        log.set_partial(true);
        log.append_entries(&sample_entries());
        log.append(LogEntry {
            term: 3,
            index: 4,
            payload: EntryPayload::Noop,
        });
        log.truncate_from(4);
        let meta = SnapshotMeta {
            last_included_index: 2,
            last_included_term: 2,
        };
        log.save_snapshot(meta, &members(&[1, 2], &[3]), b"state");
        log.compact_to(2);
    }

    /// Whether `log` has what [`write_all_kinds`] has written.
    fn has_all_kinds(log: &FileStorage) {
        assert_eq!((log.current_term(), log.voted_for()), (3, Some(NodeId(2))));
        assert_eq!((log.cluster(), log.is_partial()), (Some(77), true));
        assert_eq!(log.entries_from(1), sample_entries()[2..]);
        assert_eq!(log.load_snapshot().unwrap().1, b"state");
    }

    #[test]
    fn a_log_still_has_room_when_the_disk_is_full() {
        let disk = disk::Disk::new("a_log_still_has_room");
        disk.is_mine();
        let mut log = disk.open();
        log.keep_room();
        assert!(disk.has_reserve());
        // A part of the first record would fit.
        disk.has_room_for(5);
        write_all_kinds(&mut log);
        assert!(!disk.has_reserve());
        has_all_kinds(&log);
        has_all_kinds(&disk.open());

        // There is room again. But this node has just used what it had, so it does not look for that yet.
        disk.has_room_for(2 * RESERVE);
        log.set_partial(false);
        assert!(!disk.has_reserve());
        log.reserve.as_mut().unwrap().tried = None;
        log.set_partial(true);
        assert!(disk.has_reserve());
        // And it can be used once more. The node does not try to get it back at once: there can't be enough room for that.
        disk.has_room_for(0);
        disk.refusals();
        log.set_voted_for(Some(NodeId(2)));
        assert_eq!(disk.refusals(), 1);
        assert!(!disk.has_reserve());
        has_all_kinds(&disk.open());
        std::fs::remove_dir_all(&disk.folder).unwrap();
    }

    #[test]
    fn a_node_without_any_room_waits_until_there_is_some() {
        let disk = disk::Disk::new("a_node_waits");
        disk.is_mine();
        let mut log = disk.open();
        log.set_current_term(3);
        // There is not enough room to keep it, and nothing is left of the try.
        disk.has_room_for(RESERVE - 1);
        log.keep_room();
        assert_eq!(disk.files(), ["log"]);

        let writes: [fn(&mut FileStorage); 3] = [
            |log| log.append_entries(&sample_entries()),
            |log| {
                let meta = SnapshotMeta {
                    last_included_index: 2,
                    last_included_term: 2,
                };
                log.save_snapshot(meta, &members(&[1], &[]), b"state");
            },
            |log| log.compact_to(2),
        ];
        let state = |disk: &disk::Disk| {
            let log = disk.open();
            let snapshot = log
                .load_snapshot()
                .map(|(meta, data)| (meta, data.to_vec()));
            format!("{:?} {snapshot:?}", log.entries_from(1))
        };
        for write in writes {
            let before = (disk.files(), state(&disk));
            // For a part of it.
            disk.has_room_for(5);
            let its_disk = disk.clone();
            let writes = std::thread::spawn(move || {
                its_disk.is_mine();
                write(&mut log);
                log
            });
            std::thread::sleep(PAUSE / 2);
            assert!(!writes.is_finished());
            // It has not taken the last room for something that is of no use.
            assert_eq!(disk.files(), before.0);
            // And if it ended now, that would be as if it had never begun to write this.
            let copy = disk.copy("a_node_waits_copy");
            assert_eq!(state(&copy), before.1);
            std::fs::remove_dir_all(&copy.folder).unwrap();

            disk.has_room_for(1000);
            log = writes.join().unwrap();
        }
        let is_there = disk.open();
        assert_eq!(is_there.entries_from(1), sample_entries()[2..]);
        assert_eq!(is_there.entries_from(1), log.entries_from(1));
        assert_eq!(is_there.load_snapshot(), log.load_snapshot());
        assert_eq!(disk.files(), ["log", "log.snap"]);
        std::fs::remove_dir_all(&disk.folder).unwrap();
    }

    /// If it is not about room, nobody knows what is on the disk now.
    #[test]
    fn a_node_ends_if_the_disk_does_not_work() {
        let disk = disk::Disk::new("a_node_ends");
        let mut log = disk.open();
        log.keep_room();
        std::fs::remove_dir_all(&disk.folder).unwrap();
        let ends = catch_unwind(AssertUnwindSafe(|| write_all_kinds(&mut log)));
        assert!(ends.is_err());
    }

    #[test]
    fn snapshot_save_load_and_compaction_survive_reopen() {
        // HA-3c: a FileStorage saves a snapshot, compacts the log below it, and on reopen
        // recovers the snapshot + the surviving log tail with term_at(last_included_index)
        // answered from the snapshot meta. It also says who the members are.
        let path = fresh_path("snapshot_save_load_and_compaction_survive_reopen");

        let meta = SnapshotMeta {
            last_included_index: 3,
            last_included_term: 2,
        };
        let data = b"committed-config-snapshot-bytes".to_vec();
        let members = members(&[1, 2], &[3]);
        let tail = vec![
            LogEntry {
                term: 2,
                index: 4,
                payload: EntryPayload::Bytes(b"tail-4".to_vec()),
            },
            LogEntry {
                term: 3,
                index: 5,
                payload: EntryPayload::Bytes(b"tail-5".to_vec()),
            },
        ];
        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            s.set_current_term(3);
            s.set_voted_for(Some(NodeId(2)));
            // Append entries 1..=5, then snapshot at 3 and compact to 3. Entries 1..=3 are
            // term 2 (subsumed by the snapshot), the tail (4,5) is what `tail` declares.
            for i in 1..=3u64 {
                s.append(LogEntry {
                    term: 2,
                    index: i,
                    payload: EntryPayload::Noop,
                });
            }
            for entry in &tail {
                s.append(entry.clone());
            }
            assert_eq!(s.snapshot_members(), None);
            s.save_snapshot(meta, &members, &data);
            s.compact_to(3);
            // Post-compaction in-memory checks: the prefix is gone, the tail survives, and
            // term_at(3) is answered by the snapshot meta even though entry 3 is compacted.
            assert_eq!(s.log_start_index(), 4);
            assert_eq!(s.entry_at(3), None, "compacted entry is gone");
            assert_eq!(
                s.term_at(3),
                2,
                "snapshot answers term at last_included_index"
            );
            assert_eq!(s.entries_from(4), tail);
            assert_eq!(s.last_log_index(), 5);
        }

        // Reopen: the snapshot + the surviving tail recover; the compacted prefix stays gone.
        let s = FileStorage::open(&path).expect("reopen recovers");
        assert_eq!(s.current_term(), 3);
        assert_eq!(s.voted_for(), Some(NodeId(2)));
        let (loaded_meta, loaded_data) = s.load_snapshot().expect("snapshot recovered");
        assert_eq!(loaded_meta, meta);
        assert_eq!(loaded_data, data);
        assert_eq!(s.snapshot_members(), Some(members));
        assert_eq!(
            s.log_start_index(),
            4,
            "log starts above the snapshot after reopen"
        );
        assert_eq!(
            s.entry_at(3),
            None,
            "the compacted prefix stays gone after reopen"
        );
        assert_eq!(
            s.term_at(3),
            2,
            "term_at(last_included_index) survives reopen"
        );
        assert_eq!(s.entries_from(4), tail, "the surviving tail recovers");
        assert_eq!(s.last_log_index(), 5);

        cleanup(&path);
    }

    /// Whatever comes into the log, and goes out of it, does not change anything about that.
    #[test]
    fn a_node_still_knows_after_a_restart_whether_something_is_missing() {
        let path = fresh_path("a_node_still_knows_after_a_restart_whether_something_is_missing");
        let mut storage = FileStorage::open(&path).unwrap();
        assert!(!storage.is_partial());
        let mut entries = sample_entries().into_iter();
        for is_partial in [true, false] {
            storage.set_partial(is_partial);
            for _ in 0..2 {
                storage = FileStorage::open(&path).unwrap();
                assert_eq!(storage.is_partial(), is_partial);
                let Some(entry) = entries.next() else {
                    continue;
                };
                storage.set_current_term(entry.term);
                let meta = SnapshotMeta {
                    last_included_index: entry.index,
                    last_included_term: entry.term,
                };
                storage.append(entry);
                storage.save_snapshot(meta, &members(&[1, 2], &[]), b"state");
                storage.compact_to(meta.last_included_index);
                assert_eq!(storage.is_partial(), is_partial);
            }
        }
        assert_eq!(storage.log_start_index(), 4);
        cleanup(&path);
    }

    #[test]
    fn a_log_still_says_whose_it_is_after_a_restart() {
        let path = fresh_path("a_log_still_says_whose_it_is_after_a_restart");
        let mut storage = FileStorage::open(&path).unwrap();
        assert_eq!(storage.owner(), None);
        storage.set_owner(NodeId(7)).unwrap();
        storage.set_current_term(1);
        storage.append(sample_entries().remove(0));
        let meta = SnapshotMeta {
            last_included_index: 1,
            last_included_term: 1,
        };
        for _ in 0..2 {
            assert_eq!(storage.owner(), Some(NodeId(7)));
            storage = FileStorage::open(&path).unwrap();
            assert_eq!(storage.owner(), Some(NodeId(7)));
            // The file is written once more.
            storage.save_snapshot(meta, &members(&[1, 2], &[]), b"state");
            storage.compact_to(1);
        }
        let next = LogEntry {
            term: 1,
            index: 2,
            payload: EntryPayload::Noop,
        };
        storage.append(next);
        // Without the snapshot, the log is not complete, but it still says that.
        std::fs::remove_file(beside(&path, SNAPSHOT_SUFFIX)).unwrap();
        assert!(FileStorage::open(&path).is_err());
        assert_eq!(FileStorage::owner_of(&path).unwrap(), Some(NodeId(7)));
        cleanup(&path);
    }

    /// It is certain of that for good, whatever happens to its log.
    #[test]
    fn a_node_still_knows_its_cluster_after_a_restart() {
        let path = fresh_path("a_node_still_knows_its_cluster_after_a_restart");
        let begin = || {
            let mut storage = FileStorage::open(&path).unwrap();
            storage.set_current_term(1);
            storage.append(sample_entries().remove(0));
            storage
        };
        let snapshot = |storage: &mut FileStorage, cluster| {
            let meta = SnapshotMeta {
                last_included_index: 1,
                last_included_term: 1,
            };
            let members = Members {
                cluster,
                ..members(&[1, 2], &[])
            };
            storage.save_snapshot(meta, &members, b"state");
            storage.compact_to(1);
        };
        let check = |storage: &FileStorage, expected| {
            assert_eq!(storage.cluster(), expected);
            assert_eq!(FileStorage::open(&path).unwrap().cluster(), expected);
        };

        let mut storage = begin();
        check(&storage, None);
        storage.set_cluster(7);
        check(&storage, Some(7));
        snapshot(&mut storage, 0);
        check(&storage, Some(7));
        // It has gone on alone, as the first node of another one.
        snapshot(&mut storage, 8);
        check(&storage, Some(8));
        cleanup(&path);

        // If the snapshot has the number, that is enough.
        for (cluster, expected) in [(0, None), (8, Some(8))] {
            let mut storage = begin();
            snapshot(&mut storage, cluster);
            check(&storage, expected);
            cleanup(&path);
        }
    }

    #[test]
    fn a_snapshot_of_an_older_version_has_the_members_beside_it() {
        let path = fresh_path("a_snapshot_of_an_older_version_has_the_members_beside_it");
        let [snapshot, beside_it] = [SNAPSHOT_SUFFIX, OLD_MEMBERS_SUFFIX].map(|s| beside(&path, s));
        let at = |index| SnapshotMeta {
            last_included_index: index,
            last_included_term: 2,
        };
        let has = |state: &[u8], index, members: Option<&Members>| {
            let storage = FileStorage::open(&path).unwrap();
            assert_eq!(storage.load_snapshot(), Some((at(index), state)));
            assert_eq!(storage.snapshot_members().as_ref(), members);
            storage
        };
        let mut written = Vec::new();
        put_u64(&mut written, 3);
        put_u64(&mut written, 2);
        put_blob(&mut written, b"state");
        FileStorage::open(&path).unwrap().set_current_term(2);
        std::fs::write(&snapshot, frame(&written)).unwrap();
        has(b"state", 3, None);
        std::fs::write(&beside_it, b"damaged").unwrap();
        let expected = format!("'{}' beside it is damaged", beside_it.display());
        assert_eq!(why_not(&path), expected);
        let old = members(&[1, 2], &[3]);
        let mut written = Vec::new();
        put_members_at_end(&mut written, &old);
        std::fs::write(&beside_it, frame(&written)).unwrap();
        let mut storage = has(b"state", 3, Some(&old));

        // The next snapshot says it itself. Then the old file does not count any more, and it goes.
        let new = Members {
            cluster: 7,
            ..members(&[1, 2, 3], &[])
        };
        storage.save_snapshot(at(5), &new, b"later");
        assert!(!beside_it.exists());
        std::fs::write(&beside_it, frame(&written)).unwrap();
        has(b"later", 5, Some(&new));
        cleanup(&path);
    }

    /// Production durability fix #3: the snapshot / compaction renames each fsync the PARENT
    /// DIRECTORY, so a crash right after a rename cannot lose the directory-entry update. We
    /// exercise both rename paths (`persist_snapshot`, `compact_log_to`), then REOPEN the store and
    /// assert it is FULLY CONSISTENT -- the snapshot, the members, and the surviving tail all
    /// recover. `fsync_dir` is best-effort (silent on a platform that refuses to open a dir for
    /// sync), so the load-bearing assertion is the post-rename consistency the dir-fsync protects,
    /// which holds on every platform.
    #[test]
    fn snapshot_and_compaction_renames_leave_a_consistent_reopen() {
        let path = fresh_path("snapshot_and_compaction_renames_consistent_reopen");

        let members = members(&[1, 2, 3], &[4]);
        let meta = SnapshotMeta {
            last_included_index: 4,
            last_included_term: 3,
        };
        let tail = vec![LogEntry {
            term: 3,
            index: 5,
            payload: EntryPayload::Noop,
        }];
        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            s.set_current_term(3);
            for i in 1..=5u64 {
                s.append(LogEntry {
                    term: 3,
                    index: i,
                    payload: EntryPayload::Noop,
                });
            }
            // Drive both dir-fsync'd rename paths: snapshot, compaction.
            s.save_snapshot(meta, &members, b"sm-bytes"); // persist_snapshot rename
            s.compact_to(4); // compact_log_to rename (drops [1..=4])
            // The parent dir of the log must be openable + syncable on this platform (the dir-fsync
            // is a no-op otherwise, but here we assert the path the fix uses actually resolves).
            assert!(
                path.parent().is_some_and(|p| File::open(p).is_ok()),
                "the storage parent directory is fsync-able"
            );
        }

        // REOPEN: every renamed artifact recovers consistently (the property the dir-fsync
        // protects).
        let s = FileStorage::open(&path).expect("reopen recovers");
        assert!(s.load_snapshot().is_some(), "the snapshot recovers");
        assert_eq!(
            s.snapshot_members(),
            Some(members),
            "the members recover across the renames"
        );
        assert_eq!(
            s.entries_from(5),
            tail,
            "the surviving tail recovers after the compaction rename"
        );
        assert_eq!(s.last_log_index(), 5);

        cleanup(&path);
    }

    #[test]
    fn membership_config_reconstructs_via_snapshot_after_filestorage_restart() {
        // FIX2 end-to-end (HA-3d): a node drives the REAL engine on a FileStorage with
        // compaction ON; an AddLearner(2) commits then is compacted away; after a restart
        // the recovered config must STILL be `baseline + surviving-tail deltas`, i.e. the
        // exact pre-restart voter/learner set -- proving the durable baseline closes the
        // "membership history silently lost on restart" hole. Without FIX2 the restart
        // would seed the config from the constructor voter set (no learners) and the
        // compacted-away learner would VANISH.
        use ironcache_env::Monotonic;
        use ironcache_raft::{Effects, MembershipChange, RaftConfig, RaftNode, RaftRng};

        struct ZeroRng;
        impl RaftRng for ZeroRng {
            fn gen_below(&mut self, _bound: u64) -> u64 {
                0
            }
        }

        let path =
            fresh_path("membership_config_reconstructs_via_snapshot_after_filestorage_restart");

        let config = RaftConfig {
            snapshot_threshold: 2,
            ..RaftConfig::default()
        };
        let voters: BTreeSet<NodeId> = [NodeId(1)].into_iter().collect();
        {
            let storage = FileStorage::open(&path).expect("open fresh");
            let mut node = RaftNode::new(NodeId(1), voters.clone(), storage, config);
            let mut rng = ZeroRng;
            let now = Monotonic::ZERO;
            node.start(now, &mut rng, &mut Effects::new());
            node.on_timer(
                now,
                &mut rng,
                ironcache_raft::ELECTION_TIMEOUT,
                &mut Effects::new(),
            );
            // AddLearner(2) commits at once (single-voter majority), adopting {learner 2}.
            node.propose_membership_change(
                MembershipChange::AddLearner(NodeId(2)),
                now,
                &mut rng,
                &mut Effects::new(),
            )
            .expect("AddLearner accepted");
            // Pile on plain entries to cross the snapshot threshold and compact past the
            // AddLearner index.
            for tag in 0..6u8 {
                node.propose(
                    EntryPayload::Bytes(vec![tag]),
                    now,
                    &mut rng,
                    &mut Effects::new(),
                );
            }
            assert!(
                node.storage().log_start_index() > 1,
                "the log compacted past the AddLearner entry"
            );
            assert!(
                node.storage().snapshot_members().is_some(),
                "the snapshot says who the members are"
            );
            assert_eq!(node.learners(), &[NodeId(2)].into_iter().collect());
        }

        // RESTART on the SAME FileStorage file: the recovered config restores the learner
        // from the durable baseline (its ConfigChange entry is compacted out of the log).
        let storage = FileStorage::open(&path).expect("reopen recovers");
        let restored = RaftNode::new(NodeId(1), voters, storage, config);
        assert_eq!(
            restored.learners(),
            &[NodeId(2)].into_iter().collect(),
            "the learner is reconstructed from the durable baseline after restart"
        );
        assert_eq!(
            restored.voters(),
            &[NodeId(1)].into_iter().collect(),
            "the voter set is reconstructed correctly after restart"
        );

        cleanup(&path);
    }

    #[test]
    fn crash_in_save_compact_window_replays_without_log_start_desync() {
        // FIX 1: `maybe_compact` does `save_snapshot` (writes the `.snap` sidecar) THEN
        // `compact_to` (rewrites the log). A crash BETWEEN them leaves the sidecar at index
        // K PLUS the FULL, un-rewritten pre-compaction log (entries 1..N) on disk. On reopen
        // `open` seeds `log_start = K+1` from the sidecar, but a NON-snapshot-aware replay
        // would push ALL of 1..N so `log[0].index == 1` while `log_start == K+1`, making
        // `pos_of(K+1) == 0` return the WRONG entry (index 1) and corrupting the next apply.
        //
        // We reproduce the exact on-disk shape: a full log 1..=6 (NEVER compacted), then a
        // hand-written `.snap` sidecar at K=3, then reopen and assert the surviving tail
        // lines up correctly (no double-apply, no wrong entry at the boundary).
        let path = fresh_path("crash_in_save_compact_window_replays_without_log_start_desync");

        // Distinct payloads per index so a wrong-entry read is unambiguous.
        let entry = |i: u64| LogEntry {
            term: 2,
            index: i,
            payload: EntryPayload::Bytes(format!("entry-{i}").into_bytes()),
        };
        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            s.set_current_term(2);
            s.set_voted_for(Some(NodeId(1)));
            for i in 1..=6u64 {
                s.append(entry(i));
            }
            // CRUCIALLY: do NOT call compact_to. The log on disk holds the FULL 1..=6.
        }

        // Write the `.snap` sidecar at K=3 directly (the save_snapshot half that survived a
        // crash before the compact_to rewrite). Its bytes are irrelevant to the log desync.
        {
            let meta = SnapshotMeta {
                last_included_index: 3,
                last_included_term: 2,
            };
            let members = Members::default();
            let frame = encode_snapshot_frame(meta, &members, b"committed-prefix-snapshot");
            let snap = beside(&path, SNAPSHOT_SUFFIX);
            std::fs::write(snap, frame).expect("write the surviving sidecar");
        }

        // Reopen: the sidecar seeds log_start = 4 BEFORE replay; the FIX 1 guard drops the
        // now-compacted prefix (entries 1..=3) and keeps only the tail 4..=6.
        let s = FileStorage::open(&path).expect("reopen reconciles the crash-window state");
        assert_eq!(
            s.log_start_index(),
            4,
            "log_start comes from the sidecar (K+1)"
        );
        // The boundary read is the CORRECT entry, not index 1 (the desync bug's symptom).
        assert_eq!(
            s.entry_at(4),
            Some(entry(4)),
            "entry_at(K+1=4) must return the RIGHT entry, not the compacted index-1 entry"
        );
        assert_eq!(s.entry_at(5), Some(entry(5)));
        assert_eq!(s.entry_at(6), Some(entry(6)));
        // The compacted prefix is gone; term_at(3) is answered from the snapshot meta.
        assert_eq!(
            s.entry_at(3),
            None,
            "the compacted prefix is dropped on replay"
        );
        assert_eq!(
            s.term_at(3),
            2,
            "snapshot answers term at last_included_index"
        );
        assert_eq!(s.last_log_index(), 6);
        // The surviving tail, fetched as a range, is exactly 4..=6 in order (log[0].index == 4).
        assert_eq!(s.entries_from(4), vec![entry(4), entry(5), entry(6)]);
        // The term + vote still recover from the surviving log records.
        assert_eq!(s.current_term(), 2);
        assert_eq!(s.voted_for(), Some(NodeId(1)));

        // A SUBSEQUENT apply uses the right entry: simulate the apply pipeline reading the
        // boundary index. entry_at(4) feeding StateMachine::apply would get "entry-4", not
        // the corrupt "entry-1" the desync would have produced.
        assert_eq!(
            s.entry_at(4).map(|e| e.payload),
            Some(EntryPayload::Bytes(b"entry-4".to_vec())),
            "the apply pipeline reads the correct payload at the boundary (no corruption)"
        );

        cleanup(&path);
    }

    #[test]
    fn fully_compacted_log_recovers_from_snapshot_alone() {
        // HA-3c edge: a snapshot whose last_included_index equals the last log index leaves an
        // EMPTY surviving log. A reopen must still report last_log_index / last_log_term from the
        // snapshot meta (a fully-compacted log ends at the snapshot), so the leader's prev-log
        // bookkeeping is correct.
        let path = fresh_path("fully_compacted_log_recovers_from_snapshot_alone");

        let meta = SnapshotMeta {
            last_included_index: 4,
            last_included_term: 3,
        };
        {
            let mut s = FileStorage::open(&path).expect("open fresh");
            s.set_current_term(3);
            for i in 1..=4u64 {
                s.append(LogEntry {
                    term: 3,
                    index: i,
                    payload: EntryPayload::Noop,
                });
            }
            s.save_snapshot(meta, &Members::default(), b"snap-state");
            s.compact_to(4);
            assert_eq!(
                s.last_log_index(),
                4,
                "fully-compacted log ends at the snapshot"
            );
            assert_eq!(s.last_log_term(), 3);
            assert!(s.entries_from(5).is_empty());
        }
        let s = FileStorage::open(&path).expect("reopen recovers");
        assert_eq!(
            s.last_log_index(),
            4,
            "snapshot meta drives last_log_index after reopen"
        );
        assert_eq!(s.last_log_term(), 3);
        assert_eq!(s.term_at(4), 3);
        assert_eq!(s.log_start_index(), 5);
        let (m, _) = s.load_snapshot().expect("snapshot recovered");
        assert_eq!(m, meta);

        cleanup(&path);
    }

    #[test]
    fn empty_file_recovers_to_initial_state() {
        let path = fresh_path("empty_file_recovers_to_initial_state");

        // A brand-new path: open must create it and recover the initial state.
        let s = FileStorage::open(&path).expect("open brand-new path");
        assert_eq!(s.current_term(), 0, "fresh storage starts at term 0");
        assert_eq!(s.voted_for(), None, "fresh storage has no vote");
        assert_eq!(s.last_log_index(), 0, "fresh storage has an empty log");
        assert_eq!(s.last_log_term(), 0);
        assert_eq!(s.entries_from(1), Vec::<LogEntry>::new());
        assert_eq!(s.entry_at(1), None);
        // term_at(0) is the sentinel match; past-end is 0.
        assert_eq!(s.term_at(0), 0);
        assert_eq!(s.term_at(1), 0);

        cleanup(&path);
    }

    /// A parity test: a FileStorage and a MemStorage, driven through the IDENTICAL
    /// sequence of mutations, must answer every read the same way. This pins
    /// FileStorage as a drop-in for the in-memory store the engine is verified against,
    /// and a reopen of the FileStorage in the middle proves durability does not perturb
    /// that parity.
    #[test]
    fn parity_with_memstorage_across_a_mutation_sequence() {
        let path = fresh_path("parity_with_memstorage_across_a_mutation_sequence");

        let mut mem = MemStorage::new();
        let mut file = FileStorage::open(&path).expect("open fresh");

        // Apply a representative mutation sequence to BOTH, asserting parity throughout.
        // A closure cannot borrow both stores as &mut dyn easily, so apply inline.
        macro_rules! both {
            ($call:expr) => {{
                let _ = $call(&mut mem as &mut dyn RaftStorage);
                let _ = $call(&mut file as &mut dyn RaftStorage);
            }};
        }
        macro_rules! assert_parity {
            () => {{
                assert_eq!(
                    mem.current_term(),
                    file.current_term(),
                    "current_term parity"
                );
                assert_eq!(mem.voted_for(), file.voted_for(), "voted_for parity");
                assert_eq!(
                    mem.last_log_index(),
                    file.last_log_index(),
                    "last_log_index parity"
                );
                assert_eq!(
                    mem.last_log_term(),
                    file.last_log_term(),
                    "last_log_term parity"
                );
                for i in 0..=mem.last_log_index() + 2 {
                    assert_eq!(mem.term_at(i), file.term_at(i), "term_at({i}) parity");
                    assert_eq!(mem.entry_at(i), file.entry_at(i), "entry_at({i}) parity");
                    assert_eq!(
                        mem.entries_from(i),
                        file.entries_from(i),
                        "entries_from({i}) parity"
                    );
                }
            }};
        }

        both!(|s: &mut dyn RaftStorage| s.set_current_term(3));
        both!(|s: &mut dyn RaftStorage| s.set_voted_for(Some(NodeId(1))));
        assert_parity!();

        for e in sample_entries() {
            both!(|s: &mut dyn RaftStorage| s.append(e.clone()));
        }
        assert_parity!();

        // A bulk append (the append_entries path), then a truncate, then a fresh append.
        let bulk = vec![
            LogEntry {
                term: 3,
                index: 4,
                payload: EntryPayload::Noop,
            },
            LogEntry {
                term: 3,
                index: 5,
                payload: EntryPayload::Bytes(b"bulk-5".to_vec()),
            },
        ];
        both!(|s: &mut dyn RaftStorage| s.append_entries(&bulk));
        assert_parity!();

        both!(|s: &mut dyn RaftStorage| s.truncate_from(4));
        both!(|s: &mut dyn RaftStorage| s.set_current_term(4));
        both!(|s: &mut dyn RaftStorage| s.set_voted_for(None));
        both!(|s: &mut dyn RaftStorage| s.append(LogEntry {
            term: 4,
            index: 4,
            payload: EntryPayload::Bytes(b"new-4".to_vec()),
        }));
        assert_parity!();

        // Reopen the FileStorage from disk: durability must not perturb parity.
        drop(file);
        let file = FileStorage::open(&path).expect("reopen mid-sequence");
        assert_eq!(mem.current_term(), file.current_term());
        assert_eq!(mem.voted_for(), file.voted_for());
        assert_eq!(mem.last_log_index(), file.last_log_index());
        for i in 0..=mem.last_log_index() + 2 {
            assert_eq!(
                mem.entry_at(i),
                file.entry_at(i),
                "post-reopen entry_at({i})"
            );
            assert_eq!(
                mem.entries_from(i),
                file.entries_from(i),
                "post-reopen entries_from({i})"
            );
        }

        cleanup(&path);
    }

    /// A FileStorage drives the real engine and SURVIVES a restart with its persisted
    /// term + vote: open a store, run a node through an election (so it persists a term
    /// and a self-vote), drop the node, REOPEN the SAME FileStorage file into a fresh
    /// node, and assert the recovered node sees its prior term and vote (so it will not
    /// re-vote in that term). This is the safety property HA-4b exists for, exercised
    /// against the engine without needing the full TCP loopback harness.
    #[test]
    fn engine_recovers_persisted_term_and_vote_from_filestorage() {
        use ironcache_env::Monotonic;
        use ironcache_raft::{Effects, RaftConfig, RaftNode, RaftRng, Role};

        // A deterministic, env-free RNG for the test (no real RNG: ADR-0003). Election
        // jitter does not affect the property under test; a fixed-zero draw is fine.
        // Declared before any statement so the items-after-statements lint is happy.
        struct ZeroRng;
        impl RaftRng for ZeroRng {
            fn gen_below(&mut self, _bound: u64) -> u64 {
                0
            }
        }

        let path = fresh_path("engine_recovers_persisted_term_and_vote_from_filestorage");

        // A single-voter cluster: an election timeout makes the node leader at once and,
        // crucially, PERSISTS term 1 and a self-vote through the FileStorage.
        let voters: BTreeSet<NodeId> = [NodeId(1)].into_iter().collect();
        {
            let storage = FileStorage::open(&path).expect("open fresh");
            let mut node = RaftNode::new(NodeId(1), voters.clone(), storage, RaftConfig::default());
            let mut rng = ZeroRng;
            let mut out = Effects::new();
            // A fixed virtual time; the engine reads time only via this argument.
            let now = Monotonic::ZERO;
            node.start(now, &mut rng, &mut out);
            let mut out = Effects::new();
            // Fire the election timeout: increments term to 1, self-votes (both
            // persisted through FileStorage), and (single voter) wins leadership.
            node.on_timer(now, &mut rng, ironcache_raft::ELECTION_TIMEOUT, &mut out);
            assert_eq!(node.current_term(), 1);
            assert_eq!(node.role(), Role::Leader);
            assert_eq!(node.storage().voted_for(), Some(NodeId(1)));
            // node (and its FileStorage) dropped here, flushing nothing new (already
            // fsync'd); the on-disk log holds term 1 + the self-vote.
        }

        // Reopen the SAME file into a fresh engine: the recovered persistent state must
        // carry term 1 and the self-vote, so the node cannot grant a SECOND vote in
        // term 1 to some other candidate (the double-vote / split-brain hazard).
        let storage = FileStorage::open(&path).expect("reopen recovers");
        assert_eq!(
            storage.current_term(),
            1,
            "the recovered node must remember term 1"
        );
        assert_eq!(
            storage.voted_for(),
            Some(NodeId(1)),
            "the recovered node must remember it already voted in term 1"
        );

        // Prove it refuses a competing same-term vote. Rebuild a node on the recovered
        // storage and feed a RequestVote from a DIFFERENT candidate at term 1.
        let mut node = RaftNode::new(NodeId(1), voters, storage, RaftConfig::default());
        let mut rng = ZeroRng;
        let mut out = Effects::new();
        let now = Monotonic::ZERO;
        node.start(now, &mut rng, &mut out);
        let mut out = Effects::new();
        node.on_message(
            now,
            &mut rng,
            NodeId(2),
            ironcache_raft::RaftMsg::RequestVote {
                term: 1,
                candidate: NodeId(2),
                last_log_index: 0,
                last_log_term: 0,
            },
            &mut out,
        );
        // The reply must DENY the vote: we already voted for NodeId(1) in term 1.
        let granted = out.sends.iter().any(|(_, m)| {
            matches!(
                m,
                ironcache_raft::RaftMsg::RequestVoteResp {
                    vote_granted: true,
                    ..
                }
            )
        });
        assert!(
            !granted,
            "a recovered node must NOT grant a second vote in a term it already voted in"
        );

        cleanup(&path);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The ON-DISK SNAPSHOT FORMAT (#58 persistence umbrella, #62 warm-restart): the names of its files,
//! the small commit MANIFEST (`dump.manifest`), the CRC that detects a torn file, and the ATOMIC,
//! CRASH-SAFE way to write a file (tmp -> fsync -> rename, the manifest LAST). What is in the files
//! with the data is in [`crate::data`].
//!
//! ## Why two layers (per-shard files + one manifest)
//!
//! The store is shared-nothing thread-per-core (ADR-0002): each shard owns a PARTITION
//! of the keyspace on its own thread. So each shard has a file of its own, which needs no
//! cross-shard lock. The MANIFEST is the single COMMIT POINT that ties a set of per-shard files into
//! ONE loadable snapshot: it records the format version, the shard count, and per-shard
//! `(file, key count, CRC)`, plus a monotone save id / timestamp the caller passes through the env
//! seam (the store reads no clock, ADR-0003).
//!
//! The snapshot is PER-SHARD-CONSISTENT but CROSS-SHARD FUZZY: each shard's file is a
//! consistent point-in-time view of THAT shard, but shards dump at slightly different
//! instants (no global lock / no fork-COW), so there is NO single global point-in-time.
//! This is acceptable for a cache; it is NOT a fork-COW point-in-time snapshot (Redis RDB).
//!
//! ## Crash-safety (the atomic manifest commit)
//!
//! A save writes only files that are not there yet, because their names carry the id of the save. It
//! writes each as `<file>.tmp`, fsyncs it and renames it. The manifest comes last, and it alone says
//! which files are the snapshot. So a save that fails, or that a crash interrupts, changes nothing
//! about the snapshot before it. The files of that one are deleted once the new manifest is safely on
//! disk ([`crate::SnapshotDir`]).
//!
//! A file whose CRC is not the one in the manifest is damaged. Load skips it and never reads corrupt
//! data from it. What a start does then is in [`crate::check`].
//!
//! ## Determinism (ADR-0003)
//!
//! This module reads NO clock and NO RNG: the save id / save-unix-time is passed in by the
//! caller (sourced from the `ironcache-env` Clock seam at the serve layer). The CRC and the
//! byte layout are pure functions of the input.

use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use ironcache_repl::status::Point;
use ironcache_repl::wire::Past;

use crate::data::DataFile;

/// The magic at the head of the manifest and of every file of a full save: the ASCII `ICSS` (IronCache
/// Snapshot) tag, so a stray / foreign / truncated-to-zero file is rejected before any decode.
pub const MAGIC: [u8; 4] = *b"ICSS";

/// The MANIFEST layout version written for a BASE-ONLY snapshot (no delta chain): byte-identical to
/// every pre-delta manifest (#676 Phase 1b), so an OLDER binary loads it unchanged. [`Manifest::read`]
/// tells a version that it does not know from a damaged file, so a mismatch fails LOUDLY instead of
/// silently starting empty (#530).
pub const MANIFEST_VERSION_BASE: u32 = 1;

/// The MANIFEST layout version written when the snapshot carries a per-shard DELTA CHAIN (#676).
/// An older binary that does not understand deltas reports this as [`ManifestError::TooNew`] (#530)
/// rather than loading the bases ALONE and silently serving STALE data (it cannot apply the deltas).
/// This binary reads ALL versions; a base-only save still writes [`MANIFEST_VERSION_BASE`] so nothing
/// regresses until a delta is actually produced.
pub const MANIFEST_VERSION_DELTA: u32 = 2;

/// The MANIFEST layout version written when the snapshot also says what its data is ([`Origin`]). Only primaries
/// with replicas and those replicas write it. All others can still go back to an older version.
pub const MANIFEST_VERSION_ORIGIN: u32 = 3;

/// Why a manifest cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestError {
    /// It is cut off or changed, or it is not a manifest.
    Damaged,
    /// It is whole, but in a format that this version does not know. Almost always a newer version has
    /// written it: a downgrade, or an upgrade that was rolled back (#530).
    TooNew {
        /// Its format.
        found: u32,
        /// The newest format that this version reads ([`MANIFEST_VERSION_ORIGIN`]).
        supported: u32,
    },
}

/// The manifest file name within the data directory (the single COMMIT POINT, written LAST).
pub const MANIFEST_NAME: &str = "dump.manifest";

/// The manifest while it is being written ([`write_file_atomic`]).
pub const MANIFEST_TMP_NAME: &str = "dump.manifest.tmp";

/// The file in which the full save `save_id` puts shard `shard`. No other save uses that name, so none
/// can damage what an earlier one has written.
///
/// Older versions called it `dump-shard-<n>.icss`, in every save. Load takes the names from the manifest,
/// so it reads both, and an older version reads the new names.
#[must_use]
pub fn shard_file_name(shard: u32, save_id: u64) -> String {
    format!("dump-shard-{shard}-{save_id}.icss")
}

/// The file in which delta `delta_epoch` on top of the full save `base_epoch` puts shard `shard` (#676).
/// Its name is as unique as that of a full save. Older versions left the `base_epoch` out.
#[must_use]
pub fn delta_file_name(shard: u32, base_epoch: u64, delta_epoch: u64) -> String {
    format!("dump-shard-{shard}-{base_epoch}-delta-{delta_epoch}.icsd")
}

/// If `name` is one that a save gives to a file with data, or to its unfinished `.tmp`: the id of that
/// save, or 0 if there is none in the name because an older version has written it. `None` for every
/// other file: no save deletes those.
#[must_use]
pub fn save_id_in_name(name: &str) -> Option<u64> {
    fn number(digits: &str) -> Option<u64> {
        if digits.bytes().all(|b| b.is_ascii_digit()) {
            digits.parse().ok()
        } else {
            None
        }
    }
    let name = name.strip_suffix(".tmp").unwrap_or(name);
    let rest = name.strip_prefix("dump-shard-")?;
    let ids = if let Some(ids) = rest.strip_suffix(".icss") {
        ids
    } else {
        let (ids, delta_epoch) = rest.strip_suffix(".icsd")?.split_once("-delta-")?;
        number(delta_epoch)?;
        ids
    };
    let (shard, save_id) = ids.split_once('-').unwrap_or((ids, "0"));
    number(shard)?;
    number(save_id)
}

/// The full path to the manifest within `dir`.
#[must_use]
pub fn manifest_path(dir: &Path) -> PathBuf {
    dir.join(MANIFEST_NAME)
}

/// The CRC-32 of IEEE 802.3 and zlib (polynomial `0xEDB88320`, reflected), of data that comes piece by
/// piece. It finds out whether a file is cut off or has changed. It is no protection against somebody
/// who changes it on purpose.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Crc32(u32);

impl Crc32 {
    /// The CRC before the first piece.
    pub(crate) const fn new() -> Self {
        Crc32(u32::MAX)
    }

    /// Add the next piece.
    ///
    /// It takes 8 bytes at a time ("slicing-by-8"), since a start computes it for all files. It is written
    /// without iterators because those are 20 times as slow in a debug build.
    pub(crate) fn update(&mut self, mut data: &[u8]) {
        static TABLES: [[u32; 256]; 8] = build_crc_tables();
        let mut crc = self.0;
        while let &[b0, b1, b2, b3, b4, b5, b6, b7, ref rest @ ..] = data {
            let [c0, c1, c2, c3] = crc.to_le_bytes();
            crc = TABLES[7][(b0 ^ c0) as usize]
                ^ TABLES[6][(b1 ^ c1) as usize]
                ^ TABLES[5][(b2 ^ c2) as usize]
                ^ TABLES[4][(b3 ^ c3) as usize]
                ^ TABLES[3][b4 as usize]
                ^ TABLES[2][b5 as usize]
                ^ TABLES[1][b6 as usize]
                ^ TABLES[0][b7 as usize];
            data = rest;
        }
        for byte in data {
            crc = (crc >> 8) ^ TABLES[0][(byte ^ crc.to_le_bytes()[0]) as usize];
        }
        self.0 = crc;
    }

    /// The CRC of all pieces so far.
    pub(crate) const fn value(self) -> u32 {
        !self.0
    }
}

/// The [`Crc32`] of `data`.
#[must_use]
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = Crc32::new();
    crc.update(data);
    crc.value()
}

/// The lookup tables, built at compile time. `[k][b]` is what the byte `b` does to the CRC if `k` more
/// bytes follow it.
const fn build_crc_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut b = 0;
    while b < 256 {
        let mut crc = b as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
            bit += 1;
        }
        tables[0][b] = crc;
        b += 1;
    }
    let mut k = 1;
    while k < 8 {
        let mut b = 0;
        while b < 256 {
            let shorter = tables[k - 1][b];
            tables[k][b] = (shorter >> 8) ^ tables[0][(shorter & 0xFF) as usize];
            b += 1;
        }
        k += 1;
    }
    tables
}

/// One shard's entry in the manifest: which file holds the shard, how many live keys it
/// recorded, and the CRC of the file's RECORD BODY (everything after the file header), so load
/// can validate the file against the committed manifest before decoding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardManifestEntry {
    /// The shard index (0-based), which is also in the header of the file.
    pub shard: u32,
    /// The file name (relative to the data directory).
    pub file: String,
    /// The number of live keys the shard dumped (across all its databases).
    pub keys: u64,
    /// The CRC-32 of the shard file's RECORD BODY (the bytes after the file header), recomputed
    /// on load and compared to this to detect a torn file.
    pub crc: u32,
}

/// One DELTA file's entry in a v2 manifest CHAIN (#676 Phase 1b): which file holds the delta, its
/// record counts, its body CRC (recomputed on load to catch a torn delta), and the two epochs that
/// BIND it -- `base_epoch` (the base snapshot it applies onto; must match the base's epoch) and
/// `delta_epoch` (its position in the shard's chain; the loader asserts these are strictly
/// increasing so a HOLE in the chain is detected).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaManifestEntry {
    /// The shard this delta belongs to (0-based).
    pub shard: u32,
    /// The delta file name (relative to the data directory).
    pub file: String,
    /// The number of PUT records in the delta.
    pub puts: u64,
    /// The number of TOMBSTONE records in the delta.
    pub tombstones: u64,
    /// The CRC-32 of the delta file's RECORD BODY (after its header), recomputed on load.
    pub crc: u32,
    /// The base snapshot epoch this delta applies ONTO: equals the manifest [`Manifest::save_id`] of
    /// the base generation (rejected on load if it does not match the loaded base's `save_id`).
    pub base_epoch: u64,
    /// This delta's own epoch, strictly increasing within a shard's chain (the loader's hole check).
    pub delta_epoch: u64,
}

/// The committed MANIFEST: the single point that ties a set of per-shard files into ONE
/// consistent, loadable snapshot. Written + fsync'd LAST in a save, so a crash mid-save leaves
/// the prior good manifest (and the prior good files) intact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// The on-disk manifest layout version: the oldest one that has room for what is in here. It is
    /// [`MANIFEST_VERSION_ORIGIN`] if there is anything in [`Self::origin`], [`MANIFEST_VERSION_DELTA`] if there are
    /// `deltas`, and [`MANIFEST_VERSION_BASE`] otherwise (a `debug_assert` in [`Self::encode`] guards that).
    /// So a base-only manifest encodes byte-identically to a pre-delta manifest, and an older binary loads
    /// it unchanged.
    pub version: u32,
    /// The number of shards that this snapshot was taken from. The server that loads it may have another
    /// number of them ([`crate::load_shard`]).
    pub shards: u32,
    /// The id of the full save that this snapshot starts from. Every full save takes one that is higher
    /// than all before it in the same directory ([`crate::SnapshotDir`]). A delta keeps the id of the
    /// full save it builds on, and load rejects one whose [`DeltaManifestEntry::base_epoch`] is another
    /// (#676).
    pub save_id: u64,
    /// The unix-time (SECONDS) of this save, sourced from the env Clock seam by the caller
    /// (ADR-0003: this module reads no clock). Reported by `LASTSAVE`.
    pub save_unix_secs: u64,
    /// The per-shard entries (file + key count + CRC), in shard order.
    pub entries: Vec<ShardManifestEntry>,
    /// The per-shard DELTA CHAIN (#676 Phase 1b): the deltas that apply onto the base `entries`,
    /// in chain (apply) order. EMPTY for a base-only snapshot (the overwhelming default while the
    /// save-path delta build ships dark), in which case the manifest encodes byte-identically to a
    /// pre-delta (v1) manifest. Non-empty only once a save actually produces deltas, which flips the
    /// wire version to [`MANIFEST_VERSION_DELTA`]. The save-path MUST emit these in a DETERMINISTIC
    /// order (e.g. sorted by `(shard, delta_epoch)`, mirroring how `entries` is sorted by shard),
    /// since the manifest list-order is the authoritative chain-apply order (ADR-0003).
    pub deltas: Vec<DeltaManifestEntry>,
    /// What the data is, if other nodes have copies of the same.
    pub origin: Origin,
}

/// What the data of a snapshot is. Other nodes may have copies of the same, and this is how the server that loads it finds
/// out what is different there. So nobody has to begin from scratch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Origin {
    /// How far the node was, if it is a primary with replicas. A replica may have got more from it by the time
    /// it is started again, and this is how it finds out. The snapshot has at least everything up to here.
    pub point: Option<Point>,
    /// For each shard: it has exactly what some shards of a node had at these changes. That may be this node itself. `None`:
    /// nobody knows that, or nobody needs to.
    pub shards: Vec<Option<Past>>,
}

impl Origin {
    /// Whether this says anything.
    fn is_known(&self) -> bool {
        self.point.is_some() || self.shards.iter().any(Option::is_some)
    }

    fn put(&self, out: &mut Vec<u8>) {
        out.push(u8::from(self.point.is_some()));
        if let Some(Point { run, position }) = self.point {
            out.extend_from_slice(&run.to_le_bytes());
            out.extend_from_slice(&position.to_le_bytes());
        }
        out.extend_from_slice(&(self.shards.len() as u32).to_le_bytes());
        for past in &self.shards {
            out.push(u8::from(past.is_some()));
            if let Some(past) = past {
                past.put(out);
            }
        }
    }

    fn read(r: &mut Reader<'_>) -> Option<Self> {
        let mut origin = Origin::default();
        if r.take(1)? != [0] {
            let (run, position) = (r.u64()?, r.u64()?);
            origin.point = Some(Point { run, position });
        }
        for _ in 0..r.u32()? {
            let is_known = r.take(1)? != [0];
            let past = if is_known { Some(r.past()?) } else { None };
            origin.shards.push(past);
        }
        Some(origin)
    }
}

impl Manifest {
    /// The total live key count across every shard entry (introspection / tests).
    #[must_use]
    pub fn total_keys(&self) -> u64 {
        self.entries.iter().map(|e| e.keys).sum()
    }

    /// The manifest of a snapshot. Both lists get sorted, base entries by shard and deltas by
    /// `(shard, delta_epoch)`, so that its bytes do not depend on the order in which the shards were done,
    /// and so that the deltas are in the order in which load applies them.
    #[must_use]
    pub fn new(
        save_id: u64,
        save_unix_secs: u64,
        mut entries: Vec<ShardManifestEntry>,
        mut deltas: Vec<DeltaManifestEntry>,
    ) -> Self {
        entries.sort_by_key(|e| e.shard);
        deltas.sort_by_key(|d| (d.shard, d.delta_epoch));
        Manifest {
            version: if deltas.is_empty() {
                MANIFEST_VERSION_BASE
            } else {
                MANIFEST_VERSION_DELTA
            },
            shards: u32::try_from(entries.len()).unwrap_or(u32::MAX),
            save_id,
            save_unix_secs,
            entries,
            deltas,
            origin: Origin::default(),
        }
    }

    /// The same with this [`Self::origin`].
    #[must_use]
    pub fn with_origin(self, origin: Origin) -> Self {
        if !origin.is_known() {
            return self;
        }
        Manifest {
            version: MANIFEST_VERSION_ORIGIN,
            origin,
            ..self
        }
    }

    /// All files that make up the snapshot, apart from the manifest itself, in the order in which they have
    /// to be loaded.
    pub fn files(&self) -> impl Iterator<Item = DataFile<'_>> {
        let full = self.entries.iter().map(DataFile::Shard);
        full.chain(self.deltas.iter().map(DataFile::Delta))
    }

    /// Serialize the manifest to its on-disk bytes: a fixed header (`MAGIC`, version, shards,
    /// save id, save time, entry count) then each entry (`shard`, `keys`, `crc`, name-len + name
    /// bytes), and a trailing CRC over everything before it (so a torn manifest is itself
    /// detected and treated as no-snapshot). All integers little-endian, matching the kvcodec.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        // The guard catches a writer that set the version and the rest inconsistently (a hypothetical
        // future version is exempt, since its layout is not ours to constrain).
        let version = self.version;
        let (has_deltas, has_origin) = (!self.deltas.is_empty(), self.origin.is_known());
        debug_assert!(
            match version {
                MANIFEST_VERSION_BASE => !has_deltas && !has_origin,
                MANIFEST_VERSION_DELTA => has_deltas && !has_origin,
                MANIFEST_VERSION_ORIGIN => has_origin,
                _ => version > MANIFEST_VERSION_ORIGIN,
            },
            "manifest version must match its contents"
        );
        let mut out = Vec::with_capacity(64 + self.entries.len() * 48 + self.deltas.len() * 56);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&version.to_le_bytes());
        out.extend_from_slice(&self.shards.to_le_bytes());
        out.extend_from_slice(&self.save_id.to_le_bytes());
        out.extend_from_slice(&self.save_unix_secs.to_le_bytes());
        #[allow(clippy::cast_possible_truncation)]
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for e in &self.entries {
            out.extend_from_slice(&e.shard.to_le_bytes());
            out.extend_from_slice(&e.keys.to_le_bytes());
            out.extend_from_slice(&e.crc.to_le_bytes());
            let name = e.file.as_bytes();
            #[allow(clippy::cast_possible_truncation)]
            out.extend_from_slice(&(name.len() as u32).to_le_bytes());
            out.extend_from_slice(name);
        }
        // DELTA SECTION: only from v2 on, so a base-only manifest carries no extra bytes. Count-prefixed,
        // then each entry; the trailing CRC below covers it as well.
        if version >= MANIFEST_VERSION_DELTA {
            #[allow(clippy::cast_possible_truncation)]
            out.extend_from_slice(&(self.deltas.len() as u32).to_le_bytes());
            for d in &self.deltas {
                out.extend_from_slice(&d.shard.to_le_bytes());
                out.extend_from_slice(&d.puts.to_le_bytes());
                out.extend_from_slice(&d.tombstones.to_le_bytes());
                out.extend_from_slice(&d.crc.to_le_bytes());
                out.extend_from_slice(&d.base_epoch.to_le_bytes());
                out.extend_from_slice(&d.delta_epoch.to_le_bytes());
                let name = d.file.as_bytes();
                #[allow(clippy::cast_possible_truncation)]
                out.extend_from_slice(&(name.len() as u32).to_le_bytes());
                out.extend_from_slice(name);
            }
        }
        if version >= MANIFEST_VERSION_ORIGIN {
            self.origin.put(&mut out);
        }
        let crc = crc32(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// [`Self::read`] for callers that do not need to know why a manifest cannot be used.
    #[must_use]
    pub fn decode(buf: &[u8]) -> Option<Manifest> {
        Self::read(buf).ok()
    }

    /// Decode a manifest from the bytes that [`Self::encode`] has produced. TOTAL: never panics.
    ///
    /// # Errors
    ///
    /// The CRC is looked at first, so [`ManifestError::TooNew`] means that the version is really in there.
    pub fn read(buf: &[u8]) -> Result<Manifest, ManifestError> {
        let (body, crc) = buf.split_last_chunk().ok_or(ManifestError::Damaged)?;
        if crc32(body) != u32::from_le_bytes(*crc) {
            return Err(ManifestError::Damaged);
        }
        let mut r = Reader::new(body);
        if r.take(4) != Some(&MAGIC) {
            return Err(ManifestError::Damaged);
        }
        match r.u32().ok_or(ManifestError::Damaged)? {
            version @ MANIFEST_VERSION_BASE..=MANIFEST_VERSION_ORIGIN => {
                Self::read_layout(version, r).ok_or(ManifestError::Damaged)
            }
            // Do not guess at its layout.
            found => Err(ManifestError::TooNew {
                found,
                supported: MANIFEST_VERSION_ORIGIN,
            }),
        }
    }

    /// Read everything after the version.
    fn read_layout(version: u32, mut r: Reader<'_>) -> Option<Manifest> {
        let shards = r.u32()?;
        let save_id = r.u64()?;
        let save_unix_secs = r.u64()?;
        let entry_count = r.u32()? as usize;
        let mut entries = Vec::with_capacity(entry_count.min(4096));
        for _ in 0..entry_count {
            let shard = r.u32()?;
            let keys = r.u64()?;
            let crc = r.u32()?;
            let name_len = r.u32()? as usize;
            let name_bytes = r.take(name_len)?;
            let file = String::from_utf8(name_bytes.to_vec()).ok()?;
            entries.push(ShardManifestEntry {
                shard,
                file,
                keys,
                crc,
            });
        }
        // DELTA SECTION: present from MANIFEST_VERSION_DELTA on; a v1 manifest ends after the
        // base entries (its `deltas` is empty), preserving exact v1 decode.
        let deltas = if version >= MANIFEST_VERSION_DELTA {
            let delta_count = r.u32()? as usize;
            let mut ds = Vec::with_capacity(delta_count.min(4096));
            for _ in 0..delta_count {
                let shard = r.u32()?;
                let puts = r.u64()?;
                let tombstones = r.u64()?;
                let crc = r.u32()?;
                let base_epoch = r.u64()?;
                let delta_epoch = r.u64()?;
                let name_len = r.u32()? as usize;
                let name_bytes = r.take(name_len)?;
                let file = String::from_utf8(name_bytes.to_vec()).ok()?;
                ds.push(DeltaManifestEntry {
                    shard,
                    file,
                    puts,
                    tombstones,
                    crc,
                    base_epoch,
                    delta_epoch,
                });
            }
            ds
        } else {
            Vec::new()
        };
        let origin = match version {
            MANIFEST_VERSION_ORIGIN => Origin::read(&mut r)?,
            _ => Origin::default(),
        };
        if !r.is_done() {
            return None; // trailing slop in the body is malformed
        }
        Some(Manifest {
            version,
            shards,
            save_id,
            save_unix_secs,
            entries,
            deltas,
            origin,
        })
    }
}

/// A file that gets its name when it is complete. Until then it is `<path>.tmp`, and whatever was at
/// `path` stays there. If it does not get that far, it is deleted.
#[derive(Debug)]
pub(crate) struct AtomicFile {
    pub(crate) file: File,
    path: PathBuf,
    is_complete: bool,
}

impl AtomicFile {
    /// Begin a file that is going to be at `path`.
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        Ok(AtomicFile {
            file: File::create(tmp_path(path))?,
            path: path.to_owned(),
            is_complete: false,
        })
    }

    /// Give the file its name. A crash can change nothing about it after that, for the contents, and then the
    /// name, have to be on the disk first.
    ///
    /// Only if the last step has failed is there a new file in spite of the error, and a crash may still
    /// take it back.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        self.file.sync_all()?;
        std::fs::rename(tmp_path(&self.path), &self.path)?;
        self.is_complete = true;
        fsync_dir_of(&self.path)
    }
}

impl Drop for AtomicFile {
    fn drop(&mut self) {
        if !self.is_complete {
            // The disk may be full, and the next save needs the space.
            let _ = std::fs::remove_file(tmp_path(&self.path));
        }
    }
}

/// Write `bytes` to `path` ATOMICALLY and CRASH-SAFELY: at any time there is either the old file or the
/// complete new one, even after a crash.
///
/// # Errors
///
/// Returns any underlying [`io::Error`] (create / write / fsync / rename / dir-fsync). The
/// caller treats a save error as a failed save (the prior snapshot stays the committed one). Only if
/// the last step has failed is there a new file at `path`, and a crash may still take it back.
pub fn write_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = AtomicFile::create(path)?;
    file.file.write_all(bytes)?;
    file.finish()
}

/// The `<path>.tmp` sibling used as the atomic-write staging file.
fn tmp_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

/// Fsync the directory that holds `path`, so that a crash cannot undo the rename. A platform or file
/// system that cannot do that for a directory is no error: there is nothing better to be had. Any other
/// failure is one, because the snapshot before this one is deleted on the strength of it.
pub(crate) fn fsync_dir_of(path: &Path) -> io::Result<()> {
    const EBADF: i32 = 9;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let Ok(dir) = std::fs::File::open(dir) else {
        return Ok(());
    };
    match dir.sync_all() {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported
            ) || e.raw_os_error() == Some(EBADF) =>
        {
            Ok(())
        }
        synced => synced,
    }
}

/// A forward-only bounds-checked byte reader for the manifest decode (mirrors the kvcodec's
/// `Reader`: every read is bounds-checked and a short read returns `None`, never a panic).
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn past(&mut self) -> Option<Past> {
        let mut rest = self.buf.get(self.pos..)?;
        let past = Past::take(&mut rest)?;
        self.pos = self.buf.len() - rest.len();
        Some(past)
    }

    fn is_done(&self) -> bool {
        self.pos == self.buf.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_known_vector() {
        // The canonical CRC-32 of ASCII "123456789" is 0xCBF43926 (the standard check value).
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        // The empty input is 0.
        assert_eq!(crc32(b""), 0);
        // A single bit flip changes the CRC (torn-file detection).
        assert_ne!(crc32(b"hello"), crc32(b"hellp"));
        // The same as bit by bit, for every length.
        let data: Vec<u8> = (0..100u8).map(|i| i.wrapping_mul(151) ^ 0x5A).collect();
        for length in 0..data.len() {
            let mut slow = u32::MAX;
            for byte in &data[..length] {
                slow ^= u32::from(*byte);
                for _ in 0..8 {
                    slow = (slow >> 1) ^ (0xEDB8_8320 * (slow & 1));
                }
            }
            assert_eq!(crc32(&data[..length]), !slow, "{length}");
            // And in whatever pieces it comes.
            let mut pieces = Crc32::new();
            for piece in data[..length].chunks(length % 11 + 1) {
                pieces.update(piece);
            }
            assert_eq!(pieces.value(), !slow, "{length}");
        }
    }

    #[test]
    fn manifest_round_trips() {
        let m = Manifest {
            version: MANIFEST_VERSION_BASE,
            shards: 3,
            save_id: 42,
            save_unix_secs: 1_700_000_000,
            entries: vec![
                ShardManifestEntry {
                    shard: 0,
                    file: shard_file_name(0, 42),
                    keys: 10,
                    crc: 0x1234_5678,
                },
                ShardManifestEntry {
                    shard: 1,
                    file: shard_file_name(1, 42),
                    keys: 0,
                    crc: 0,
                },
                ShardManifestEntry {
                    shard: 2,
                    file: shard_file_name(2, 42),
                    keys: 7,
                    crc: 0xDEAD_BEEF,
                },
            ],
            deltas: Vec::new(),
            origin: Origin::default(),
        };
        let bytes = m.encode();
        let decoded = Manifest::decode(&bytes).expect("a well-formed manifest decodes");
        assert_eq!(decoded, m);
        assert_eq!(decoded.total_keys(), 17);
    }

    #[test]
    fn manifest_decode_rejects_torn_and_foreign() {
        let m = Manifest {
            version: MANIFEST_VERSION_BASE,
            shards: 1,
            save_id: 1,
            save_unix_secs: 1,
            entries: vec![ShardManifestEntry {
                shard: 0,
                file: shard_file_name(0, 42),
                keys: 1,
                crc: 9,
            }],
            deltas: Vec::new(),
            origin: Origin::default(),
        };
        let good = m.encode();

        // A flipped byte in the body breaks the trailing CRC -> None (torn manifest).
        let mut torn = good.clone();
        torn[10] ^= 0xFF;
        assert!(Manifest::decode(&torn).is_none());

        // A truncated manifest -> None.
        assert!(Manifest::decode(&good[..good.len() / 2]).is_none());

        // Empty -> None.
        assert!(Manifest::decode(b"").is_none());

        // Wrong magic (recompute a valid CRC so we exercise the magic check, not the CRC check).
        let mut foreign = good.clone();
        foreign[0] = b'X';
        let body_len = foreign.len() - 4;
        let new_crc = crc32(&foreign[..body_len]);
        foreign[body_len..].copy_from_slice(&new_crc.to_le_bytes());
        assert!(Manifest::decode(&foreign).is_none());
    }

    #[test]
    fn a_manifest_that_is_too_new_is_not_a_damaged_one() {
        let newer = Manifest {
            version: MANIFEST_VERSION_ORIGIN + 1,
            shards: 1,
            save_id: 7,
            save_unix_secs: 1,
            entries: vec![ShardManifestEntry {
                shard: 0,
                file: shard_file_name(0, 42),
                keys: 3,
                crc: 0xABCD,
            }],
            deltas: Vec::new(),
            origin: Origin::default(),
        };
        let too_new = ManifestError::TooNew {
            found: MANIFEST_VERSION_ORIGIN + 1,
            supported: MANIFEST_VERSION_ORIGIN,
        };
        assert_eq!(Manifest::read(&newer.encode()), Err(too_new));

        // If anything in it has changed, the version may be wrong, too.
        let mut torn = newer.encode();
        torn[10] ^= 0xFF;
        for not_a_manifest in [&torn[..], b"", b"IC"] {
            assert_eq!(Manifest::read(not_a_manifest), Err(ManifestError::Damaged));
        }
    }

    #[test]
    fn manifest_v2_delta_chain_round_trips() {
        let m = Manifest {
            version: MANIFEST_VERSION_DELTA,
            shards: 2,
            save_id: 9,
            save_unix_secs: 1_700_000_100,
            entries: vec![ShardManifestEntry {
                shard: 0,
                file: shard_file_name(0, 42),
                keys: 3,
                crc: 0x11,
            }],
            deltas: vec![
                DeltaManifestEntry {
                    shard: 0,
                    file: "dump-shard-0-delta-1.icsd".to_string(),
                    puts: 5,
                    tombstones: 2,
                    crc: 0xAABB,
                    base_epoch: 9,
                    delta_epoch: 10,
                },
                DeltaManifestEntry {
                    shard: 1,
                    file: "dump-shard-1-delta-1.icsd".to_string(),
                    puts: 0,
                    tombstones: 4,
                    crc: 0xCCDD,
                    base_epoch: 9,
                    delta_epoch: 11,
                },
            ],
            origin: Origin::default(),
        };
        let bytes = m.encode();
        // The wire version is the delta version.
        assert_eq!(
            u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            MANIFEST_VERSION_DELTA
        );
        let decoded = Manifest::decode(&bytes).expect("a v2 delta manifest decodes");
        assert_eq!(decoded, m);
        assert_eq!(decoded.deltas.len(), 2);
    }

    #[test]
    fn base_only_manifest_stays_v1_and_omits_the_delta_section() {
        // A base-only manifest encodes at MANIFEST_VERSION_BASE with NO delta bytes, so an older
        // binary loads it unchanged (byte-compatible with a pre-delta manifest).
        let base = Manifest {
            version: MANIFEST_VERSION_BASE,
            shards: 1,
            save_id: 1,
            save_unix_secs: 1,
            entries: vec![ShardManifestEntry {
                shard: 0,
                file: shard_file_name(0, 42),
                keys: 4,
                crc: 7,
            }],
            deltas: Vec::new(),
            origin: Origin::default(),
        };
        let bytes = base.encode();
        assert_eq!(
            u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            MANIFEST_VERSION_BASE
        );
        let decoded = Manifest::decode(&bytes).expect("base-only decodes");
        assert!(decoded.deltas.is_empty());
        assert_eq!(decoded, base);
        // The same manifest promoted to carry a delta is STRICTLY LONGER: the section exists only
        // when deltas do.
        let mut with_delta = base.clone();
        with_delta.version = MANIFEST_VERSION_DELTA;
        with_delta.deltas.push(DeltaManifestEntry {
            shard: 0,
            file: "d.icsd".to_string(),
            puts: 1,
            tombstones: 0,
            crc: 1,
            base_epoch: 1,
            delta_epoch: 2,
        });
        assert!(
            with_delta.encode().len() > bytes.len(),
            "the delta section adds bytes only when present"
        );
    }

    #[test]
    fn a_manifest_that_says_what_the_data_is_has_a_version_of_its_own() {
        let entry = ShardManifestEntry {
            shard: 0,
            file: shard_file_name(0, 42),
            keys: 4,
            crc: 7,
        };
        let delta = DeltaManifestEntry {
            shard: 0,
            file: "d.icsd".to_string(),
            puts: 1,
            tombstones: 0,
            crc: 1,
            base_epoch: 42,
            delta_epoch: 1,
        };
        let point = Some(Point {
            run: u64::MAX - 3,
            position: 1 << 33,
        });
        let past = Past::new(u64::MAX - 4, vec![(0, 1 << 34), (3, 5)]);
        let origins = [
            (point, vec![None, Some(past.clone())]),
            (point, Vec::new()),
            (None, vec![Some(past), None]),
        ];
        for (deltas, version) in [
            (Vec::new(), MANIFEST_VERSION_BASE),
            (vec![delta], MANIFEST_VERSION_DELTA),
        ] {
            let plain = Manifest::new(42, 100, vec![entry.clone()], deltas);
            assert_eq!(plain.version, version);
            let nothing = Origin {
                point: None,
                shards: vec![None, None],
            };
            assert_eq!(plain.clone().with_origin(nothing), plain);

            for (point, shards) in origins.clone() {
                let origin = Origin { point, shards };
                let more = plain.clone().with_origin(origin.clone());
                assert_eq!(more.version, MANIFEST_VERSION_ORIGIN);
                let bytes = more.encode();
                let read = Manifest::read(&bytes).unwrap();
                assert_eq!((&read.origin, &read.deltas), (&origin, &plain.deltas));
                assert_eq!(read, more);
                // Nobody takes it for whole if the end is not there, even if the rest has the right CRC.
                let body = &bytes[..bytes.len() - 4];
                let end_of_plain = plain.encode().len() - 4;
                for length in end_of_plain..body.len() {
                    let shorter = &body[..length];
                    let shorter = [shorter, &crc32(shorter).to_le_bytes()].concat();
                    assert_eq!(Manifest::read(&shorter), Err(ManifestError::Damaged));
                }
                let longer = [body, &[0]].concat();
                let longer = [&longer[..], &crc32(&longer).to_le_bytes()].concat();
                assert_eq!(Manifest::read(&longer), Err(ManifestError::Damaged));
            }
        }
    }

    #[test]
    fn v2_manifest_decode_rejects_torn_delta_section() {
        let m = Manifest {
            version: MANIFEST_VERSION_DELTA,
            shards: 1,
            save_id: 1,
            save_unix_secs: 1,
            entries: vec![ShardManifestEntry {
                shard: 0,
                file: shard_file_name(0, 42),
                keys: 1,
                crc: 3,
            }],
            deltas: vec![DeltaManifestEntry {
                shard: 0,
                file: "d.icsd".to_string(),
                puts: 1,
                tombstones: 0,
                crc: 5,
                base_epoch: 1,
                delta_epoch: 2,
            }],
            origin: Origin::default(),
        };
        let good = m.encode();
        assert!(Manifest::decode(&good).is_some());
        // Truncating into the delta section -> None (no panic).
        assert!(Manifest::decode(&good[..good.len() - 8]).is_none());
        // A flipped byte anywhere in the body breaks the trailing CRC -> None.
        let mut torn = good.clone();
        let mid = torn.len() / 2;
        torn[mid] ^= 0xFF;
        assert!(Manifest::decode(&torn).is_none());
    }

    #[test]
    fn write_file_atomic_then_read_back() {
        let dir = std::env::temp_dir().join(format!("icpersist-fmt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("atomic.bin");
        let payload = b"durable bytes".to_vec();
        write_file_atomic(&path, &payload).expect("atomic write succeeds");
        assert_eq!(std::fs::read(&path).unwrap(), payload);
        // No stray .tmp remains after a successful rename.
        assert!(!tmp_path(&path).exists());
        // Nor after a failure, which may be due to a full disk.
        let in_the_way = dir.join("a-directory");
        std::fs::create_dir_all(in_the_way.join("not-empty")).unwrap();
        write_file_atomic(&in_the_way, &payload).expect_err("cannot replace it");
        assert!(!tmp_path(&in_the_way).exists());
        std::fs::remove_dir_all(&dir).ok();
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The binary's PERSISTENCE serve wiring (#58 durable on-disk snapshot): load-on-boot, the
//! cross-shard `SAVE` / `BGSAVE` fan-out (each shard saves its OWN partition), the manifest commit,
//! `LASTSAVE`, and the periodic save policy.
//!
//! This lives in the BINARY (not `ironcache-server`) because persistence needs the CONCRETE
//! per-shard [`crate::serve::ShardStoreImpl`] (to freeze its tables and to load keys into it), the
//! `data_dir` (the snapshot location), and the env Clock (the save timestamp / `LASTSAVE`
//! value) -- none of which the generic, store-waist-only dispatch layer has. The serve router
//! INTERCEPTS `SAVE` / `BGSAVE` / `LASTSAVE` BEFORE the generic dispatch (exactly like the raft
//! `CLUSTER` mutator + the `WholeKeyspace` fan-out); the `ironcache-server` dispatch arms for these
//! commands are the persistence-disabled fallback (no data_dir / a path that reaches dispatch
//! directly).
//!
//! ## Each shard saves to its own file (no cross-shard lock)
//!
//! A node runs `shards` per-core stores (ADR-0002, shared-nothing). A save FANS OUT an internal
//! `__ICSAVE` verb to every shard via the coordinator ([`coordinator::fan_out_save`]). Each shard
//!
//! 1. FREEZES its store in O(slots) `Arc` refcount bumps (`ShardStore::freeze`, #576). It copies no
//!    keys.
//! 2. hands the frozen slot tables to a DEDICATED OS thread (`ic-persist-<n>`), which writes
//!    `<data_dir>/dump-shard-<n>-<save id>.icss` ATOMICALLY (tmp -> fsync -> rename), entry by entry
//!    through a small buffer ([`ironcache_persist::save_frozen_shard`]).
//! 3. keeps serving in the meantime. Reads share the frozen `Arc`s, and a write COW-copies its slot (a
//!    one-time deep clone) before mutating, so the frozen view the persist thread reads is never touched
//!    (`FrozenSlot`, the `unsafe impl Send` soundness argument). That thread touches ONLY the frozen `Arc`s
//!    and the filesystem, never a live shard cell, so the shared-nothing DATAPATH (ADR-0002) is unaffected.
//! 4. returns the entry of its file for the manifest, as soon as the thread is done (a cross-thread wake on
//!    a `tokio::sync::oneshot`, not a blocking join).
//!
//! The home core then COMMITS the snapshot by writing the manifest LAST (atomic + fsync'd). No other save
//! uses these file names, so one that fails or is interrupted leaves the prior snapshot complete
//! ([`ironcache_persist::SnapshotDir`]).
//!
//! So a save needs no memory for the data. Only slots that are written to while it runs are there twice, until
//! the old version is in the file.
//!
//! The file of a shard is a POINT-IN-TIME as of its freeze. But each shard freezes at its OWN instant, so
//! the snapshot is CROSS-SHARD FUZZY (no global point-in-time); acceptable for a cache, NOT a fork-COW RDB.
//!
//! ## `SAVE` vs `BGSAVE`
//!
//! - `SAVE` BLOCKS the issuing connection until every shard has written + the manifest is committed
//!   (Redis parity), then replies `+OK`. Unlike in Redis, the other clients are served all the time.
//! - `BGSAVE` kicks the SAME save off the ISSUING request path (spawned on the home shard's
//!   executor) and replies `+Background saving started` immediately, so the ISSUING connection is
//!   not blocked.
//!
//! ## A start
//!
//! The first shard that needs it has the whole snapshot checked ([`BootSnapshot::choose`]). Then every shard
//! loads the keys that the router looks for on it ([`ironcache_persist::load_shard`]), from whichever files
//! they are in.
//!
//! ## Default-off (#58)
//!
//! [`PersistState::from_config`] returns `None` when no `data_dir` is configured. The serve router
//! only intercepts the persistence commands when `Some`; with `None` they fall through to the
//! generic persistence-disabled dispatch fallback (`SAVE` and `BGSAVE` get an error), no files are ever
//! written, and the hot path + boot path are byte-unchanged.
//!
//! ## Determinism (ADR-0003)
//!
//! The save TIMESTAMP (`save_unix_secs`, what `LASTSAVE` reports) and the dump's lazy-expiry `now`
//! are read from the shard's `ironcache-env` Clock seam, never `std::time`.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use ironcache_config::Config;
use ironcache_persist::{Fingerprint, Origin, Problem, SaveMode, SnapshotDir};
use ironcache_repl::status::Point;
use ironcache_repl::wire::Past;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{Layout, Request, Value};
use ironcache_storage::UnixMillis;

use crate::boot_snapshot::{BootSnapshot, LEFT_BY_OLDER_BUILDS, left_for_this_start};
use crate::coordinator::{self, Inbox};
use crate::locks::LockSet;
use crate::replication;
use crate::serve::ShardStoreImpl;
use crate::shards::{Here, Shards};

/// The INTERNAL cross-shard SAVE verb (mirrors `__ICEXISTS` / `__ICPUBLISH`): the home core
/// sends an `__ICSAVE` to every shard via the coordinator inbox; each shard
/// saves ITS OWN partition to its file and returns its manifest entry. NOT a client command (the
/// serve router gates it like the other internal verbs); it is dispatched DIRECTLY by the
/// coordinator, so it is DELIBERATELY ABSENT from the `spec_of` registry (like `__ICEXISTS`).
pub const ICSAVE: &[u8] = b"__ICSAVE";

/// The poll cadence the exit-path latch wait uses while it waits for a busy save to free the latch
/// (#139, H1). On a single-threaded shard executor each timer await YIELDS to the in-flight save
/// task so it can run to completion + drop its `SaveGuard`; this short tick keeps the wait responsive
/// without busy-spinning. Driven through the Runtime timer seam (ADR-0003).
const SHUTDOWN_SAVE_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// The NODE-LEVEL persistence state: the on-disk snapshot location, the save policy, and the
/// runtime atomics (the last-save timestamp `LASTSAVE` reports, the dirty write counter the periodic
/// policy reads, and a save-in-progress latch that serializes concurrent saves). ONE per node, shared
/// by `Arc` into the serve + drain + periodic-save paths.
///
/// `Some` ONLY when a `data_dir` is configured ([`Self::from_config`]); the default static path
/// carries `None` and never even allocates this, so the default posture is byte-unchanged.
#[derive(Debug)]
pub struct PersistState {
    /// The data directory: the snapshot location (`<dir>/dump.manifest` and the files it names).
    pub dir: PathBuf,
    /// What the saves know about [`Self::dir`]. Only for a save that holds the latch.
    snapshots: Arc<Mutex<SnapshotDir>>,
    /// The snapshot that this start loads, as soon as one is chosen ([`Self::boot_snapshot`]).
    boot: OnceLock<BootSnapshot>,
    /// [`BootSnapshot::delete_after_save`], until there is a save here that has all of it. If the server ends before that,
    /// the next one needs it again.
    left: Mutex<Option<PathBuf>>,
    /// Countdown of shards that have NOT yet finished load-on-boot, initialized to the shard count.
    /// Each shard decrements it after its load ([`Self::note_shard_loaded`]).
    pub shards_pending_load: AtomicUsize,
    /// The LIVE node-level persistence stats (last-save time + dirty counter), shared by `Arc` with
    /// `ServerContext` (the INFO `# Persistence` path) and the `/metrics` gauges so all three read
    /// the SAME atomics. The last-save time is SEEDED ON BOOT from the loaded snapshot's
    /// `dump.manifest` ([`seed_last_save_from_manifest`]) and stamped on every
    /// committed save; the dirty counter is bumped per write while persistence is enabled, and a
    /// committed save takes off what was dirty when it began. Lives in `ironcache-observe` (below this
    /// binary) so the server crate's `ServerContext` can hold it without an upward dependency.
    pub stats: Arc<ironcache_observe::PersistRuntime>,
    /// SERIALIZE concurrent saves: a save sets this `true` (compare-exchange) for its duration so a
    /// second concurrent SAVE/BGSAVE/periodic-tick does not race on the same files + manifest. A
    /// would-be concurrent save observes `true` and does nothing: SAVE and BGSAVE reply with an error,
    /// and the periodic save has its next turn. Node-level cold state.
    pub saving: std::sync::atomic::AtomicBool,
    /// Force the NEXT save to be a BASE, not a delta (#676). Set TRUE at boot -- the shards
    /// do not note what changes until the FIRST save, so writes between boot/load and
    /// that first save are UNTRACKED and MUST be captured by a full base -- and set TRUE again by
    /// every save, because it takes what the shards have noted: if it fails, a delta after it would
    /// skip these writes. Cleared once a save is committed. Irrelevant (never read) when
    /// `snapshot_deltas` is off. Relaxed; node-level cold state.
    pub needs_base: std::sync::atomic::AtomicBool,
    /// The last save that was committed. `None`: this process has not saved yet.
    last: Mutex<Option<LastSave>>,
    /// How the save before the end of the process is going.
    pub final_save: crate::final_save::FinalSave,
}

/// What a save was like, to find out later whether another one would write the same again.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LastSave {
    shards: Vec<Frozen>,
    /// What the snapshot says how far it is ([`replication::point_of_a_save`]).
    point: Option<Point>,
    /// The files.
    fingerprint: Fingerprint,
}

/// What a shard was like when it was frozen for a save.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Frozen {
    /// So many changes it had had ([`ironcache_store::ShardStore::changes`]).
    pub changes: u64,
    /// What the snapshot says about its data ([`replication::what_a_shard_has`]).
    pub past: Option<Past>,
}

impl Frozen {
    /// That of the shard with this `index`. It is the one that runs this, and this is its `store`.
    pub(crate) fn of(ctx: &ServerContext, index: usize, store: &ShardStoreImpl) -> Self {
        Frozen {
            changes: store.changes().load(Ordering::Relaxed),
            past: replication::what_a_shard_has(ctx, index, store),
        }
    }
}

impl PersistState {
    /// Build the node-level persistence state from the resolved config, or `None` when persistence
    /// is OFF (no `data_dir`). `Some` is the single enable switch for the whole persistence path.
    #[must_use]
    pub fn from_config(config: &Config) -> Option<Arc<PersistState>> {
        let dir = config.data_dir.clone()?;
        let state = PersistState {
            shards_pending_load: AtomicUsize::new(config.shards.max(1)),
            final_save: crate::final_save::FinalSave::new(config),
            ..PersistState::in_dir(dir)
        };
        state.count_set_aside(&lock(&state.snapshots));
        Some(Arc::new(state))
    }

    /// The state of a server with one shard that saves to `dir`, and with defaults for the rest.
    pub(crate) fn in_dir(dir: PathBuf) -> PersistState {
        PersistState {
            snapshots: Arc::new(Mutex::new(SnapshotDir::open(&dir))),
            boot: OnceLock::new(),
            left: Mutex::new(None),
            dir,
            shards_pending_load: AtomicUsize::new(1),
            stats: Arc::new(ironcache_observe::PersistRuntime::new()),
            saving: std::sync::atomic::AtomicBool::new(false),
            // A base is OWED at boot: the shards note what changes only from the first save on, so
            // that one must be a full base to capture the writes before it (#676).
            needs_base: std::sync::atomic::AtomicBool::new(true),
            last: Mutex::new(None),
            final_save: crate::final_save::FinalSave::default(),
        }
    }

    /// The snapshot that this start loads. The first shard that asks finds out what can be loaded
    /// ([`BootSnapshot::choose`]). The others wait for it, so that all of them load the same one. That is
    /// not done before the shards start, because it can take a while, and `/livez` has to answer meanwhile.
    ///
    /// If the server must not start with this snapshot, the process ends here.
    pub fn boot_snapshot(&self, config: &Config, layout: Layout, now: UnixMillis) -> &BootSnapshot {
        self.boot.get_or_init(|| {
            let staging = left_for_this_start(Path::new(LEFT_BY_OLDER_BUILDS), now);
            let mut snapshots = lock(&self.snapshots);
            let boot = BootSnapshot::choose(config, layout, &mut snapshots, staging);
            let boot = boot.unwrap_or_else(|refusal| {
                tracing::error!("ironcache: {refusal}");
                std::process::exit(1)
            });
            if !boot.problems.is_empty() {
                self.stats.set_load_incomplete();
            }
            self.count_set_aside(&snapshots);
            lock(&self.left).clone_from(&boot.delete_after_save);
            boot.log();
            boot
        })
    }

    /// How far the snapshot is with which this process has started, if it says so, and if all of it could be
    /// loaded. That may still turn out to be wrong until every shard has loaded its part.
    pub(crate) fn loaded_point(&self) -> Option<Point> {
        let manifest = self.boot.get()?.snapshot.manifest.as_ref()?;
        let point = manifest.origin.point;
        point.filter(|_| !self.stats.load_incomplete())
    }

    /// Whether a shard does not have all of its data yet, because this process has just started.
    pub(crate) fn is_loading(&self) -> bool {
        self.shards_pending_load.load(Ordering::Acquire) > 0
    }

    /// What the saves know about the data dir. Only for whoever holds the latch ([`Self::try_begin_save`]).
    pub(crate) fn snapshots(&self) -> MutexGuard<'_, SnapshotDir> {
        lock(&self.snapshots)
    }

    /// Show in INFO and `/metrics` how many damaged snapshots are kept in the data dir.
    pub(crate) fn count_set_aside(&self, snapshots: &SnapshotDir) {
        let folders = snapshots.set_aside().len();
        self.stats.set_snapshots_set_aside(folders as u64);
    }

    /// The shared persistence-stats cell (last-save + dirty), for handing into `ServerContext` and
    /// the `/metrics` gauges so they read the SAME live atomics this state writes.
    #[must_use]
    pub fn stats(&self) -> Arc<ironcache_observe::PersistRuntime> {
        Arc::clone(&self.stats)
    }

    /// The unix-seconds of the last successful save (the `LASTSAVE` reply), relaxed read.
    #[must_use]
    pub fn last_save(&self) -> u64 {
        self.stats.last_save_unix_secs()
    }

    /// The dirty (changes-since-last-save) counter, relaxed read.
    #[must_use]
    pub fn dirty(&self) -> u64 {
        self.stats.dirty()
    }

    /// SEED the last-save time from a loaded snapshot's `dump.manifest` save timestamp on boot:
    /// after the start restores a snapshot, `LASTSAVE` /
    /// INFO `rdb_last_save_time` must report the snapshot's save time, not `0` -- otherwise external
    /// "snapshot stale" monitoring misfires the instant the node boots. Reads the committed manifest
    /// in `self.dir`; a missing / torn manifest (nothing was loaded) leaves the seed at `0`.
    /// Idempotent + cheap (one manifest read); called ONCE at boot before serving.
    /// Does NOT overwrite a value a real save already set (it only seeds when still `0`), so it
    /// cannot clobber a fresher in-process save.
    pub fn seed_last_save_from_manifest(&self) {
        if self.stats.last_save_unix_secs() != 0 {
            return;
        }
        // The manifest of the snapshot that this start has loaded, wherever it is.
        let dir = self.boot.get().map_or(&self.dir, |boot| &boot.dir);
        if let Some(manifest) = ironcache_persist::read_manifest(dir) {
            self.stats.set_last_save_unix_secs(manifest.save_unix_secs);
        }
    }

    /// Bump the dirty write counter (relaxed). Called by the serve loop after a successful write
    /// command when persistence is enabled. The single allowed hot-adjacent atomic increment.
    pub fn note_write(&self) {
        self.stats.note_write();
    }

    /// So many changes that no client has made here: a replica has applied those of its primary, or keys have gone because
    /// their slots have.
    pub fn note_writes(&self, writes: u64) {
        self.stats.note_writes(writes);
    }

    /// Try to ACQUIRE the save latch, returning a [`SaveGuard`] RAII handle if this caller won it
    /// (the guard CLEARS the latch on drop -- normal completion, panic-unwind, OR task cancellation),
    /// or `None` if a save is already in progress.
    ///
    /// H3: the guard is the ONLY release path. The previous bare `release_save()` after the
    /// `.await` was NOT panic/cancel-safe: if `do_save_all` panicked, or a spawned BGSAVE task was
    /// cancelled at shutdown before the release ran, the `saving` flag stayed `true` FOREVER and
    /// every later save became a silent no-op (so a later restart lost everything since the stuck
    /// save). Releasing in `Drop` fixes all three (completion, unwind, cancel).
    pub fn try_begin_save(self: &Arc<Self>) -> Option<SaveGuard> {
        if self
            .saving
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.stats.set_save_in_progress(true);
            Some(SaveGuard {
                persist: Arc::clone(self),
            })
        } else {
            None
        }
    }

    /// Release the save latch (the low-level primitive [`SaveGuard`] calls on drop). Prefer
    /// [`Self::try_begin_save`]'s guard; this is exposed only for the guard's `Drop`.
    pub fn release_save(&self) {
        self.stats.set_save_in_progress(false);
        self.saving.store(false, Ordering::Release);
    }

    /// Record a COMMITTED durable save, full or delta: stamp the last-save time, take the `writes` that
    /// were dirty before it began off the dirty counter, and mark the last-save outcome OK (relaxed).
    /// Called on the home core after the manifest is written. The OK stamp clears any prior `err` so INFO
    /// `rdb_last_bgsave_status` recovers to `ok` on the next successful save (#549).
    pub fn record_committed(&self, save_unix_secs: u64, writes: u64) {
        self.stats.set_last_save_unix_secs(save_unix_secs);
        self.stats.note_saved(writes);
        self.stats.set_last_bgsave_ok(true);
    }

    /// Whether the next save must be a full BASE (see [`Self::needs_base`]). Relaxed read.
    #[must_use]
    pub fn needs_base(&self) -> bool {
        self.needs_base.load(Ordering::Relaxed)
    }

    /// Clear the base-owed flag: a save is committed, so it is now the "since" point
    /// and the next ones MAY be deltas (#676). Relaxed.
    pub fn clear_needs_base(&self) {
        self.needs_base.store(false, Ordering::Relaxed);
    }

    /// Force the next save to be a full BASE (#676): called when a save has taken what the shards had
    /// noted, and until it is committed. So no write is skipped by a delta whose "since" point moved
    /// past it. Relaxed.
    pub fn force_needs_base(&self) {
        self.needs_base.store(true, Ordering::Relaxed);
    }

    /// Record a FAILED save (#549): log it, and mark the last-save outcome as `err` so INFO
    /// `rdb_last_bgsave_status` reports the failure (the canonical "last save failed" alert). The
    /// last-save TIME + dirty counter are left untouched (the prior committed snapshot stays valid).
    /// Called by the save fan-out on any failure arm.
    pub fn record_save_failed(&self, error: &str) {
        self.stats.set_last_bgsave_ok(false);
        tracing::error!(
            error,
            "ironcache: A SAVE HAS FAILED. The snapshot before it is still there; what was written since \
             then is only in memory"
        );
    }

    /// A shard could not load a part of the snapshot `boot`. If the check has not found that, log it, and
    /// have the next save set the snapshot aside first.
    pub fn note_load_problem(&self, boot: &BootSnapshot, shard: usize, problem: Problem) {
        if boot.problems.contains(&problem) {
            return;
        }
        self.stats.set_load_incomplete();
        tracing::error!(
            shard,
            dir = %boot.dir.display(),
            %problem,
            "ironcache: a part of the snapshot could be read a moment ago, but not any more; does another \
             server use the same directory?"
        );
        if boot.dir == self.dir {
            lock(&self.snapshots).add_problem(problem);
        }
    }

    /// One more shard has its part of the snapshot. Returns whether this was the last one. If an older build has left
    /// something for this start, there is a save soon, because it is only in the memory of the machine.
    pub fn note_shard_loaded(&self) -> bool {
        // fetch_sub returns the PRE-decrement value; `== 1` means this call took it to 0 (last shard).
        let is_last = self.shards_pending_load.fetch_sub(1, Ordering::AcqRel) == 1;
        if is_last && lock(&self.left).is_some() {
            self.stats.schedule_save(true);
        }
        is_last
    }

    /// A save has everything. So nobody needs what an older build has left for this start any more.
    fn delete_what_was_left(&self) {
        let Some(folder) = lock(&self.left).take() else {
            return;
        };
        if let Err(error) = std::fs::remove_dir_all(&folder) {
            tracing::warn!(
                folder = %folder.display(),
                %error,
                "ironcache: the snapshot that an older version has left here is saved, but it cannot be \
                 deleted; it takes up memory"
            );
        }
    }
}

/// A panic while it was locked has not left anything half done that matters here.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An RAII guard for the save latch (H3): held for the duration of one save, it CLEARS the `saving`
/// flag on [`Drop`] -- on normal completion, on a panic unwinding through the save, AND on a spawned
/// save task being CANCELLED (e.g. at shutdown). This guarantees ONE failed/cancelled save can never
/// permanently wedge the latch (which would silently disable every later SAVE/BGSAVE and the
/// periodic save). Obtain it from [`PersistState::try_begin_save`]; do NOT call `release_save`
/// manually while a guard is live (the guard owns the release).
#[derive(Debug)]
pub struct SaveGuard {
    persist: Arc<PersistState>,
}

impl Drop for SaveGuard {
    fn drop(&mut self) {
        self.persist.release_save();
    }
}

/// One shard's `__ICSAVE` reply, decoded (#676): either a BASE file (all keys of this shard) or
/// a DELTA file (only the keys mutated since the base). The home core collects these into the
/// committed manifest -- base entries into `entries`, delta entries into the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveReply {
    /// A base file.
    Base(ironcache_persist::ShardManifestEntry),
    /// A delta file appended to the shard's chain.
    Delta(ironcache_persist::DeltaManifestEntry),
    /// No file. It was to be a delta, but this shard has more to say than which keys have changed: a
    /// database was emptied, for example (`ironcache_store::ShardStore::changed_keys`).
    NeedsBase,
}

/// Encode one shard's save result into the `__ICSAVE` reply Value, TAGGED so the home core knows
/// whether the shard wrote a base or a delta (#676). Base: `*7 [:0 $file :shard :keys :crc :changes $past]`. Delta:
/// `*10 [:1 $file :shard :puts :tombstones :crc :base_epoch :delta_epoch :changes $past]`. If it needs a base:
/// `*1 [:2]`. The last two are what the shard was like when it was `frozen`. Every number is a u32/u64 widened to an
/// i64 RESP integer (lossless for realistic key counts / epochs). A shard that FAILED to write its file replies
/// an `Error` instead, which the home core surfaces as a failed SAVE.
#[must_use]
#[allow(clippy::cast_possible_wrap)]
pub fn encode_save_reply(reply: &SaveReply, frozen: &Frozen) -> Value {
    let mut items = match reply {
        SaveReply::Base(e) => vec![
            Value::Integer(0), // tag: base
            Value::bulk_str(&e.file),
            Value::Integer(i64::from(e.shard)),
            Value::Integer(e.keys as i64),
            Value::Integer(i64::from(e.crc)),
        ],
        SaveReply::Delta(d) => vec![
            Value::Integer(1), // tag: delta
            Value::bulk_str(&d.file),
            Value::Integer(i64::from(d.shard)),
            Value::Integer(d.puts as i64),
            Value::Integer(d.tombstones as i64),
            Value::Integer(i64::from(d.crc)),
            Value::Integer(d.base_epoch as i64),
            Value::Integer(d.delta_epoch as i64),
        ],
        SaveReply::NeedsBase => return Value::Array(Some(vec![Value::Integer(2)])),
    };
    let past = frozen.past.as_ref().map(|past| {
        let mut bytes = Vec::new();
        past.put(&mut bytes);
        bytes.into()
    });
    items.push(Value::Integer(frozen.changes as i64));
    items.push(Value::BulkString(past));
    Value::Array(Some(items))
}

/// Decode one shard's `__ICSAVE` reply Value back into a [`SaveReply`] and what the shard was like (the
/// inverse of [`encode_save_reply`]), or `None` if the reply is not a recognized tagged shape (a shard error /
/// shard-unavailable / malformed reply).
#[must_use]
pub fn decode_save_reply(value: &Value) -> Option<(SaveReply, Frozen)> {
    let Value::Array(Some(items)) = value else {
        return None;
    };
    if matches!(items.as_slice(), [Value::Integer(2)]) {
        return Some((SaveReply::NeedsBase, Frozen::default()));
    }
    let [
        Value::Integer(tag),
        Value::BulkString(Some(file)),
        rest @ ..,
        Value::Integer(changes),
        Value::BulkString(past),
    ] = items.as_slice()
    else {
        return None;
    };
    let file = std::str::from_utf8(file).ok()?.to_owned();
    let reply = match (tag, rest) {
        (
            0,
            [
                Value::Integer(shard),
                Value::Integer(keys),
                Value::Integer(crc),
            ],
        ) => SaveReply::Base(ironcache_persist::ShardManifestEntry {
            shard: u32::try_from(*shard).ok()?,
            file,
            keys: u64::try_from(*keys).ok()?,
            crc: u32::try_from(*crc).ok()?,
        }),
        (
            1,
            [
                Value::Integer(shard),
                Value::Integer(puts),
                Value::Integer(tombstones),
                Value::Integer(crc),
                Value::Integer(base_epoch),
                Value::Integer(delta_epoch),
            ],
        ) => SaveReply::Delta(ironcache_persist::DeltaManifestEntry {
            shard: u32::try_from(*shard).ok()?,
            file,
            puts: u64::try_from(*puts).ok()?,
            tombstones: u64::try_from(*tombstones).ok()?,
            crc: u32::try_from(*crc).ok()?,
            base_epoch: u64::try_from(*base_epoch).ok()?,
            delta_epoch: u64::try_from(*delta_epoch).ok()?,
        }),
        _ => return None,
    };
    let frozen = Frozen {
        changes: u64::try_from(*changes).ok()?,
        past: match past {
            Some(bytes) => Some(Past::take(&mut &bytes[..])?),
            None => None,
        },
    };
    Some((reply, frozen))
}

/// Build the `__ICSAVE <save_unix_secs> <shard_index> <dir> <save_id> [delta_epoch]` request for one
/// shard (#676). For a DELTA save `save_id` is that of the base it applies onto, and the PRESENCE of
/// `delta_epoch` is how [`crate::coordinator::save_shard_local`] recognizes it.
fn icsave_request(save_unix_secs: u64, shard: usize, dir: &Path, mode: SaveMode) -> Request {
    let number = |n: u64| bytes::Bytes::from(n.to_string());
    let mut args = vec![
        bytes::Bytes::from_static(ICSAVE),
        number(save_unix_secs),
        number(shard as u64),
        bytes::Bytes::copy_from_slice(dir.to_string_lossy().as_bytes()),
    ];
    match mode {
        SaveMode::Base { save_id } => args.push(number(save_id)),
        SaveMode::Delta {
            base_epoch,
            delta_epoch,
        } => args.extend([number(base_epoch), number(delta_epoch)]),
    }
    Request { args }
}

/// PERFORM a full cross-shard SAVE (#58): fan an `__ICSAVE` out to EVERY shard (each saves its OWN
/// partition to its file), collect the per-shard manifest entries, and COMMIT the snapshot by writing the
/// manifest LAST (atomic + fsync'd). On success records the committed save (stamps `LASTSAVE`, updates the
/// dirty counter) and returns `Ok(())`; on any shard error or the manifest write failing returns an
/// `Err(message)` the caller surfaces, and the snapshot is still the one from before.
///
/// SERIALIZED: the caller must hold the save latch ([`PersistState::try_begin_save`]'s [`SaveGuard`])
/// so two saves never race on the same files + manifest. The guard releases the latch on drop
/// (completion, panic, or cancellation), so this fn never needs to release it itself.
///
/// The fan-out uses [`coordinator::fan_out_save`] (a DIFFERENT sub-request per shard -- each carries
/// its own shard index for its file name). No `RefCell` borrow is held across any await.
///
/// `save_unix_secs` is the home core's wall-clock time (read from the env Clock seam by the caller,
/// ADR-0003); it is recorded in the manifest and reported by `LASTSAVE`.
pub async fn do_save_all(
    persist: &Arc<PersistState>,
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
    db: u32,
    save_unix_secs: u64,
) -> Result<(), String> {
    // Record the save OUTCOME so INFO `rdb_last_bgsave_status` is honest (#549): the success path
    // stamps OK inside `record_committed`; every FAILURE arm funnels through this ONE place, so a
    // failed save flips the status to `err` regardless of which arm failed (dir create, a shard
    // error, or the manifest write).
    let outcome = save_all_attempt(persist, inbox, ctx, home, db, save_unix_secs).await;
    if let Err(error) = &outcome {
        persist.record_save_failed(error);
    }
    outcome
}

/// Assemble the committed manifest contents for the decided [`ironcache_persist::SaveMode`] (#676):
/// the base-generation `save_id`, the final base entries, and the final delta chain. PURE (no I/O),
/// so the base/delta bookkeeping + the fail-loud chain-integrity guard are unit-testable.
///
/// - BASE: `save_id` is a FRESH generation; the manifest is the shards' base entries with an empty
///   chain. A stray delta reply under a base mode is a bug (`Err`).
/// - DELTA: `save_id` STAYS the base generation (`base_epoch`); CARRY FORWARD the prior base entries
///   (their files are untouched on disk) + the prior delta chain, then append THIS round's deltas. A
///   stray base reply, a missing prior manifest, or ANY delta whose `base_epoch` != the base
///   generation is a fail-loud `Err` -- the last would make the loader's `base_epoch == save_id`
///   check silently DROP the whole chain (data loss), so we refuse to commit it and leave the prior
///   snapshot current.
fn assemble_commit(
    mode: SaveMode,
    prior: Option<&ironcache_persist::Manifest>,
    base_entries: Vec<ironcache_persist::ShardManifestEntry>,
    delta_entries: Vec<ironcache_persist::DeltaManifestEntry>,
) -> Result<
    (
        u64,
        Vec<ironcache_persist::ShardManifestEntry>,
        Vec<ironcache_persist::DeltaManifestEntry>,
    ),
    String,
> {
    match mode {
        SaveMode::Base { save_id } => {
            if !delta_entries.is_empty() {
                return Err(format!(
                    "base save received {} unexpected delta replies",
                    delta_entries.len()
                ));
            }
            Ok((save_id, base_entries, Vec::new()))
        }
        SaveMode::Delta { base_epoch, .. } => {
            if !base_entries.is_empty() {
                return Err(format!(
                    "delta save received {} unexpected base replies",
                    base_entries.len()
                ));
            }
            let Some(prior) = prior else {
                return Err("delta save decided with no prior manifest".to_owned());
            };
            let mut all_deltas = prior.deltas.clone();
            all_deltas.extend(delta_entries);
            if let Some(bad) = all_deltas.iter().find(|d| d.base_epoch != base_epoch) {
                return Err(format!(
                    "delta base_epoch {} != base generation {base_epoch}; refusing a manifest that \
                     would silently truncate the delta chain on load",
                    bad.base_epoch
                ));
            }
            Ok((base_epoch, prior.entries.clone(), all_deltas))
        }
    }
}

/// Use a snapshot directory on a thread of its own: writing to a disk and deleting large files can take
/// long, and the shard goes on serving meanwhile.
async fn with_snapshots<T: Send + 'static>(
    ctx: &ServerContext,
    snapshots: &Arc<Mutex<SnapshotDir>>,
    work: impl FnOnce(&mut SnapshotDir) -> io::Result<T> + Send + 'static,
) -> Result<T, String> {
    let snapshots = Arc::clone(snapshots);
    let persist_cpu = ctx.boot.persist_cpu.clone();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("ic-persist-dir".to_owned())
        .spawn(move || {
            crate::affinity::apply_persist_pin(&persist_cpu);
            let _ = done_tx.send(work(&mut lock(&snapshots)));
        })
        .map_err(|e| format!("cannot start a thread: {e}"))?;
    match done_rx.await {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err("the thread for it has panicked".to_owned()),
    }
}

/// [`do_save_all`], but without recording that it has failed: fan an `__ICSAVE` out to EVERY shard (each
/// saves its OWN partition to a new file), collect the manifest entries, and COMMIT by writing
/// `dump.manifest` LAST (atomic + fsync'd). A committed save is recorded ([`PersistState::record_committed`]).
async fn save_all_attempt(
    persist: &Arc<PersistState>,
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
    db: u32,
    save_unix_secs: u64,
) -> Result<(), String> {
    let snapshots = &persist.snapshots;
    // #676: decide whether THIS whole-snapshot save is a BASE or a DELTA, purely from the PRIOR
    // committed manifest. Deltas are written ONLY when `snapshot_deltas` is configured, and NEVER when a
    // base is owed (`needs_base`: after a start or a failed save). `decide_snapshot_mode` additionally
    // forces a base on the first save (no prior) and on compaction (the chain reached the cap). And a
    // shard can find out that a delta is not enough (`SaveReply::NeedsBase`).
    let mut deltas = ctx.boot.snapshot_deltas && !persist.needs_base();
    // As long as a replica has only a part of what its primary has, the snapshot from before is worth more. The number
    // comes first, so that a copy that begins at this moment is noticed in any case.
    let begun = replication::copies_begun(ctx);
    if replication::is_incomplete(ctx) {
        return Err("this replica does not have everything from its primary yet".to_owned());
    }
    // A write is counted just before it is made. These have the time of the next step for it, so they are
    // in the snapshot. Later ones may not be, and stay unsaved for the save policy.
    let writes = persist.dirty();
    let dir = lock(snapshots).path().to_path_buf();
    let saved = loop {
        // Before the shards begin, so that the snapshot has at least this much.
        let point = replication::point_of_a_save(ctx, persist.loaded_point());
        let stats = Arc::clone(&persist.stats);
        let plan = with_snapshots(ctx, snapshots, move |snapshots| {
            let plan = snapshots.begin(deltas);
            stats.set_snapshots_set_aside(snapshots.set_aside().len() as u64);
            plan
        })
        .await
        .map_err(|e| format!("cannot use the snapshot dir {}: {e}", dir.display()))?;
        let saved: Result<bool, String> = async {
            let written = save_shards(
                persist,
                inbox,
                ctx,
                home,
                db,
                save_unix_secs,
                &dir,
                plan.mode,
            );
            let Some(Written { bases, deltas, shards }) = written.await? else {
                return Ok(false);
            };
            // Assemble the committed manifest contents (base-generation id + final base entries + final
            // delta chain) for the decided mode, with the fail-loud chain-integrity guard (pure).
            let (save_id, entries, deltas) =
                assemble_commit(plan.mode, plan.prior.as_ref(), bases, deltas)?;
            if replication::copies_begun(ctx) != begun {
                let why = "this node has begun to copy its primary meanwhile, so something may be missing";
                return Err(why.to_owned());
            }
            // COMMIT: write the manifest LAST (the atomic commit point).
            let this = Arc::clone(persist);
            let pasts = shards.iter().map(|shard| shard.past.clone()).collect();
            let origin = Origin { point, shards: pasts };
            let fingerprint = with_snapshots(ctx, snapshots, move |snapshots| {
                snapshots.commit(save_id, save_unix_secs, origin, entries, deltas)?;
                this.delete_what_was_left();
                Ok(snapshots.fingerprint().ok())
            })
            .await
            .map_err(|e| format!("cannot commit the snapshot: {e}"))?;
            *lock(&persist.last) = fingerprint.map(|fingerprint| LastSave {
                shards,
                point,
                fingerprint,
            });
            Ok(true)
        }
        .await;
        if saved != Ok(false) {
            break saved;
        }
        // So this writes everything. What the shards have written just now goes first.
        deltas = false;
    };
    if saved.is_err() {
        // What it has written would only take up space.
        let _ = with_snapshots(ctx, snapshots, |snapshots| {
            snapshots.remove_leftovers();
            Ok(())
        })
        .await;
    } else {
        persist.record_committed(save_unix_secs, writes);
        // A committed save (base OR delta) durably persists everything up to the drain, so it
        // becomes the valid "since" point -> clear the base-owed flag (deltas may resume).
        persist.clear_needs_base();
    }
    saved.map(|_| ())
}

/// Whether the last save has everything that there is, so that another one would only write the same again. Nobody may
/// write any more: what comes after the question would not be in the answer.
///
/// Keys whose time was up since then do not count. They are in the snapshot, but no start loads them.
pub(crate) async fn is_everything_saved(
    persist: &PersistState,
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
) -> bool {
    let Some(last) = lock(&persist.last).clone() else {
        return false;
    };
    // The question stands in the same line as what other shards have passed on to a shard. So all of that has happened.
    let look_at = |shard| {
        let ctx = ctx.clone();
        let look = move |here: &mut Here<'_>| Frozen::of(&ctx, shard, here.store);
        (shard, LockSet::default(), look)
    };
    let work = (0..inbox.len()).map(look_at);
    let db = 0;
    let shards = Shards {
        ctx,
        home,
        inbox,
        db,
    };
    let Ok(shards) = shards.on_each(work).await else {
        return false;
    };
    let point = replication::point_of_a_save(ctx, persist.loaded_point());
    // Somebody may have deleted or changed the files.
    let files = with_snapshots(ctx, &persist.snapshots, |snapshots| snapshots.fingerprint());
    let Ok(fingerprint) = files.await else {
        return false;
    };
    let now = LastSave {
        shards,
        point,
        fingerprint,
    };
    now == last
}

/// What the shards have written for a save.
#[derive(Default)]
struct Written {
    bases: Vec<ironcache_persist::ShardManifestEntry>,
    deltas: Vec<ironcache_persist::DeltaManifestEntry>,
    shards: Vec<Frozen>,
}

/// Let every shard write its file for a save, and collect their manifest entries. Under a BASE mode every
/// shard replies Base; under a DELTA mode every shard replies Delta, or this returns `None` because one of them
/// needs a base.
#[allow(clippy::too_many_arguments)]
async fn save_shards(
    persist: &Arc<PersistState>,
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
    db: u32,
    save_unix_secs: u64,
    dir: &Path,
    mode: SaveMode,
) -> Result<Option<Written>, String> {
    // One `__ICSAVE` sub-request per shard, each carrying its own shard index + the whole-save mode
    // (a delta appends delta_epoch so every shard appends the SAME chain position).
    let subreqs: Vec<(usize, Request)> = (0..inbox.len())
        .map(|shard| (shard, icsave_request(save_unix_secs, shard, dir, mode)))
        .collect();
    let replies = coordinator::fan_out_save(ctx, inbox, home, db, subreqs).await;

    // The epoch cut in EVERY shard's `__ICSAVE` TOOK what the shard has noted about changed keys
    // (unconditionally when `snapshot_deltas` is on), advancing the delta "since" point PAST these writes.
    // A base is now OWED until THIS save commits: if it fails or tears mid-fan-out, they live in NO
    // snapshot, so the next save MUST re-base to recapture them (else a later delta silently drops them
    // and a warm-start resurrects stale state). Set the flag FAIL-SAFE here (the shards have forgotten
    // them already); ONLY a committed save clears it. This covers every error return and a partial
    // fan-out failure.
    if ctx.boot.snapshot_deltas {
        persist.force_needs_base();
    }

    let mut written = Written {
        shards: vec![Frozen::default(); inbox.len()],
        ..Written::default()
    };
    let mut needs_base = false;
    for (shard, reply) in replies {
        let decoded = decode_save_reply(&reply.value).map(|(reply, frozen)| {
            written.shards[shard] = frozen;
            reply
        });
        match decoded {
            Some(SaveReply::Base(e)) => written.bases.push(e),
            Some(SaveReply::Delta(d)) => written.deltas.push(d),
            Some(SaveReply::NeedsBase) if matches!(mode, SaveMode::Delta { .. }) => {
                needs_base = true;
            }
            Some(SaveReply::NeedsBase) | None => {
                let detail = match &reply.value {
                    Value::Error(e) => e.message().to_owned(),
                    _ => "unexpected reply".to_owned(),
                };
                return Err(format!("shard {shard} save failed: {detail}"));
            }
        }
    }
    Ok((!needs_base).then_some(written))
}

/// WAIT (BOUNDED) to acquire the save latch on an EXIT path (#139, H1: never exit OVER an in-flight
/// save). Polls [`PersistState::try_begin_save`] through the Runtime timer SEAM (ADR-0003, NOT
/// wall-clock) until it WINS the latch (returns `Some(guard)`) OR the `deadline` elapses (returns
/// `None`). On a single-threaded shard executor each `rt.timer(..)` await YIELDS to the in-flight
/// save task so it can finish its `do_save_all` (commit its manifest) and DROP its `SaveGuard`,
/// freeing the latch for this waiter on a later poll.
///
/// THE DATA-LOSS FIX: the old exit paths did `try_begin_save() else { exit(0) }` -- a busy latch made
/// them exit IMMEDIATELY over a concurrent save that had written some `.icss` files but NOT yet its
/// `write_manifest` (the atomic commit point), so the committed manifest still pointed at the PRIOR
/// snapshot and every write since was lost. Waiting for the latch to free guarantees that in-flight
/// save commits (or that we then run a fresh one) before exit.
///
/// A `None` return means that the other save took too long, or is stuck: nothing is saved.
///
/// Holds NO borrow across the await (it only touches the `saving` atomic + the timer), so it cannot
/// deadlock the in-flight save it is waiting on.
pub async fn wait_to_begin_save(
    persist: &Arc<PersistState>,
    deadline: std::time::Duration,
) -> Option<SaveGuard> {
    use ironcache_runtime::Runtime;
    // Fast path: the latch is free right now (no in-flight save), so win it without a single tick.
    if let Some(guard) = persist.try_begin_save() {
        return Some(guard);
    }
    let rt = ironcache_runtime::TokioRuntime::new();
    let mut waited = std::time::Duration::ZERO;
    while waited < deadline {
        // Yield to the in-flight save task (single-threaded executor) so it can commit + drop its
        // guard; then retry. The poll never exceeds the remaining budget (`waited < deadline` here,
        // so the saturating_sub is non-zero; it just keeps the arithmetic panic-free).
        let tick = SHUTDOWN_SAVE_POLL.min(deadline.saturating_sub(waited));
        rt.timer(tick).await;
        waited += tick;
        if let Some(guard) = persist.try_begin_save() {
            return Some(guard);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::rc::Rc;

    #[test]
    fn save_reply_base_and_delta_round_trip() {
        // A base reply encodes + decodes back to the same ShardManifestEntry.
        let base = SaveReply::Base(ironcache_persist::ShardManifestEntry {
            shard: 2,
            file: ironcache_persist::shard_file_name(2, 9),
            keys: 100,
            crc: 0xDEAD,
        });
        let plain = Frozen::default();
        let encoded = encode_save_reply(&base, &plain);
        assert_eq!(decode_save_reply(&encoded), Some((base, plain.clone())));
        // A delta reply encodes + decodes back to the same DeltaManifestEntry.
        let delta = SaveReply::Delta(ironcache_persist::DeltaManifestEntry {
            shard: 2,
            file: ironcache_persist::delta_file_name(2, 9, 3),
            puts: 5,
            tombstones: 2,
            crc: 0xBEEF,
            base_epoch: 9,
            delta_epoch: 3,
        });
        let copied = Frozen {
            changes: 7,
            past: Some(Past::new(u64::MAX, vec![(2, 7)])),
        };
        let encoded = encode_save_reply(&delta, &copied);
        assert_eq!(decode_save_reply(&encoded), Some((delta, copied.clone())));

        let encoded = encode_save_reply(&SaveReply::NeedsBase, &copied);
        let decoded = decode_save_reply(&encoded);
        assert_eq!(decoded, Some((SaveReply::NeedsBase, plain)));
        // A shard error / an untagged / a wrong-arity reply -> None (a failed save).
        assert!(decode_save_reply(&Value::Integer(1)).is_none());
        assert!(
            decode_save_reply(&Value::Array(Some(vec![
                Value::Integer(9),
                Value::Integer(0)
            ])))
            .is_none(),
            "an unknown tag decodes to None"
        );
    }

    /// The keys, how far the snapshot says that it is, and the files: all that has to be the same.
    #[test]
    fn a_save_is_only_left_out_if_it_would_write_the_same_again() {
        use crate::test_shard::{on_a_shard, run};
        use crate::test_support::{PRIMARY, REPLICA, one_of_two_with_raft};
        let dir = std::env::temp_dir().join(format!("ic-same-again-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let (ctx, _raft) = one_of_two_with_raft(PRIMARY);
        on_a_shard(ctx, move |ctx| async move {
            let persist = Arc::new(PersistState::in_dir(dir.clone()));
            let inbox = coordinator::build_inboxes(1).0;
            let home = ShardId { index: 0, total: 1 };
            let changes = coordinator::this_shards_store(&ctx).borrow().changes();
            ctx.replication.as_ref().unwrap().set_head(0, changes);
            let save = || do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
            let is_saved = || is_everything_saved(&persist, &inbox, &ctx, home);

            assert!(!is_saved().await, "this process has not saved yet");
            save().await.unwrap();
            assert!(is_saved().await);
            assert_eq!(run(&ctx, 0, "SET a 1"), Some(true));
            assert!(!is_saved().await);
            save().await.unwrap();
            assert_eq!(run(&ctx, 0, "GET a"), Some(true));
            assert!(is_saved().await);

            // A save that fails changes nothing about the one before it.
            let in_the_way = dir.join("dump.manifest.tmp");
            std::fs::create_dir_all(in_the_way.join("x")).unwrap();
            save().await.unwrap_err();
            assert!(is_saved().await);
            assert_eq!(run(&ctx, 0, "SET a 1"), Some(true));
            save().await.unwrap_err();
            assert!(!is_saved().await);
            std::fs::remove_dir_all(&in_the_way).unwrap();
            save().await.unwrap();
            assert!(is_saved().await);

            // Somebody has taken a file away, or has written to it.
            let manifest = ironcache_persist::read_manifest(&dir).unwrap();
            let file = dir.join(&manifest.entries[0].file);
            std::fs::rename(&file, dir.join("away")).unwrap();
            assert!(!is_saved().await);
            std::fs::rename(dir.join("away"), &file).unwrap();
            assert!(is_saved().await);
            std::fs::write(&file, "x").unwrap();
            assert!(!is_saved().await);
            save().await.unwrap();
            assert!(is_saved().await);

            // This node is a primary with a replica, so the snapshot says how far it is. Then they change their roles.
            assert_eq!(manifest.origin.point.unwrap().position, 2);
            let map = ctx.cluster.as_ref().unwrap();
            map.fail_over(PRIMARY, REPLICA, None).unwrap();
            assert!(!is_saved().await);
            std::fs::remove_dir_all(&dir).ok();
        });
    }

    /// The only shard has this key now. Clients cannot write to a replica.
    fn put(ctx: &ServerContext, key: &str) {
        let object = ironcache_store::KvObj::from_bytes(key.as_bytes(), b"1", None);
        let store = coordinator::this_shards_store(ctx);
        store.borrow_mut().insert_object(0, object);
    }

    /// What a replica has is something that its primary had at a certain moment. The snapshot says which one that was.
    #[test]
    fn a_replica_that_is_started_again_knows_what_it_has() {
        use crate::replication::{has_loaded, what_a_shard_has};
        use crate::test_shard::on_a_shard;
        use crate::test_support::{REPLICA, one_of_two_with_raft};
        let dir = std::env::temp_dir().join(format!("ic-knows-what-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let has = |position| Past::new(5, vec![(0, position)]);
        let (ctx, _raft) = one_of_two_with_raft(REPLICA);
        let saved = dir.clone();
        on_a_shard(ctx, move |ctx| async move {
            let persist = Arc::new(PersistState::in_dir(saved.clone()));
            let inbox = coordinator::build_inboxes(1).0;
            let home = ShardId { index: 0, total: 1 };
            let save = || do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
            let is_saved = || is_everything_saved(&persist, &inbox, &ctx, home);
            let gets = |position| {
                let store = coordinator::this_shards_store(&ctx);
                has_loaded(&ctx, &mut store.borrow_mut(), &has(position));
            };
            let says = || {
                ironcache_persist::read_manifest(&saved)
                    .unwrap()
                    .origin
                    .shards
            };

            put(&ctx, "a");
            save().await.unwrap();
            assert_eq!(says(), [], "nobody has a copy of the same");
            // Here it is in the middle of something.
            gets(7);
            put(&ctx, "a");
            save().await.unwrap();
            assert_eq!(says(), []);
            gets(8);
            assert!(!is_saved().await);
            save().await.unwrap();
            assert_eq!(says(), [Some(has(8))]);
            assert!(is_saved().await);
            // There is something new, but nothing for this shard.
            gets(9);
            assert!(!is_saved().await);
            save().await.unwrap();
            assert_eq!(says(), [Some(has(9))]);
        });

        // Now it is started again.
        let loads = |shards, before: fn(&Path), then: fn(&Path)| {
            let (mut ctx, _raft) = one_of_two_with_raft(REPLICA);
            ctx.shards = shards;
            let from = dir.join("again");
            std::fs::remove_dir_all(&from).ok();
            std::fs::create_dir(&from).unwrap();
            for file in std::fs::read_dir(&dir).unwrap() {
                let file = file.unwrap();
                if file.file_type().unwrap().is_file() {
                    std::fs::copy(file.path(), from.join(file.file_name())).unwrap();
                }
            }
            before(&from);
            let (tells, told) = std::sync::mpsc::channel();
            on_a_shard(ctx, move |ctx| async move {
                let persist = Arc::new(PersistState::in_dir(from.clone()));
                // The first shard looks at the whole snapshot, and then each of them loads its part.
                persist.boot_snapshot(&ctx.boot, ctx.layout(), UnixMillis(1_700_000_000_000));
                then(&from);
                let keys = coordinator::load_shard_on_boot(&ctx, &persist, 0);
                let store = coordinator::this_shards_store(&ctx);
                let has = what_a_shard_has(&ctx, 0, &store.borrow());
                tells.send((keys, has)).unwrap();
            });
            told.recv().unwrap()
        };
        let nothing = |_: &Path| {};
        assert_eq!(loads(1, nothing, nothing), (1, Some(has(9))));
        // The shards have other keys now.
        assert_eq!(loads(2, nothing, nothing).1, None);
        let damages = |dir: &Path| {
            let manifest = ironcache_persist::read_manifest(dir).unwrap();
            std::fs::write(dir.join(&manifest.entries[0].file), "x").unwrap();
        };
        assert_eq!(loads(1, damages, nothing), (0, None));
        assert_eq!(loads(1, nothing, damages), (0, None));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A replica applies what is new in units, and its clients may have their turn in between.
    #[test]
    fn a_save_does_not_come_in_the_middle_of_a_unit() {
        use crate::locks::{Access, take};
        use crate::test_shard::on_a_shard;
        use crate::test_support::{PRIMARY, REPLICA, one_of_two_with_raft};
        for (node, keys) in [(REPLICA, 2), (PRIMARY, 1)] {
            let dir = std::env::temp_dir().join(format!("ic-no-half-{}", std::process::id()));
            std::fs::remove_dir_all(&dir).ok();
            let (ctx, _raft) = one_of_two_with_raft(node);
            on_a_shard(ctx, move |ctx| async move {
                let persist = Arc::new(PersistState::in_dir(dir.clone()));
                let inbox = coordinator::build_inboxes(1).0;
                let home = ShardId { index: 0, total: 1 };
                let turn = take(LockSet::whole(Access::Write)).await;
                put(&ctx, "a");
                let save = {
                    let (persist, ctx) = (Arc::clone(&persist), ctx.clone());
                    async move { do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000).await }
                };
                let saving = tokio::task::spawn_local(save);
                let store = coordinator::this_shards_store(&ctx);
                let has_begun = || store.borrow().is_lending() || saving.is_finished();
                if node == PRIMARY {
                    // It does not wait for this turn, and does not get what comes later.
                    while !has_begun() {
                        tokio::task::yield_now().await;
                    }
                } else {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    assert!(!has_begun());
                }
                put(&ctx, "b");
                drop(turn);
                saving.await.unwrap().unwrap();
                let manifest = ironcache_persist::read_manifest(&dir).unwrap();
                assert_eq!(manifest.entries[0].keys, keys);
                std::fs::remove_dir_all(&dir).ok();
            });
        }
    }

    /// The files do not have what comes while they are written. (There are no replicas here, or the position in the snapshot
    /// would show that, too.)
    #[test]
    fn what_comes_during_a_save_is_not_saved() {
        use crate::test_shard::{on_a_shard, run};
        let dir = std::env::temp_dir().join(format!("ic-during-save-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let ctx = crate::test_support::context_of(Config {
            shards: 1,
            ..Config::default()
        });
        on_a_shard(ctx, move |ctx| async move {
            let persist = Arc::new(PersistState::in_dir(dir.clone()));
            let inbox = coordinator::build_inboxes(1).0;
            let home = ShardId { index: 0, total: 1 };
            let save = || do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
            let is_saved = || is_everything_saved(&persist, &inbox, &ctx, home);
            assert_eq!(run(&ctx, 0, "SET a 1"), Some(true));

            let store = coordinator::this_shards_store(&ctx);
            let write = async {
                while !store.borrow().is_lending() {
                    tokio::task::yield_now().await;
                }
                assert_eq!(run(&ctx, 0, "SET a 2"), Some(true));
            };
            let (saved, ()) = tokio::join!(save(), write);
            saved.unwrap();
            assert!(!is_saved().await);
            save().await.unwrap();
            assert!(is_saved().await);
            std::fs::remove_dir_all(&dir).ok();
        });
    }

    fn base_entry(shard: u32) -> ironcache_persist::ShardManifestEntry {
        ironcache_persist::ShardManifestEntry {
            shard,
            file: ironcache_persist::shard_file_name(shard, 1),
            keys: 10,
            crc: 1,
        }
    }

    fn delta_entry(
        shard: u32,
        base_epoch: u64,
        delta_epoch: u64,
    ) -> ironcache_persist::DeltaManifestEntry {
        ironcache_persist::DeltaManifestEntry {
            shard,
            file: ironcache_persist::delta_file_name(shard, base_epoch, delta_epoch),
            puts: 1,
            tombstones: 0,
            crc: 1,
            base_epoch,
            delta_epoch,
        }
    }

    #[test]
    fn assemble_commit_base_uses_fresh_id_and_empty_chain() {
        let (save_id, base, deltas) = assemble_commit(
            SaveMode::Base { save_id: 7 },
            None,
            vec![base_entry(0), base_entry(1)],
            Vec::new(),
        )
        .expect("base commit");
        assert_eq!(save_id, 7, "a base takes a fresh generation id");
        assert_eq!(base.len(), 2);
        assert!(deltas.is_empty(), "a base has an empty chain");
    }

    #[test]
    fn assemble_commit_delta_carries_forward_prior_base_and_chain() {
        // A prior base generation 3 with one delta already on it.
        let prior = ironcache_persist::Manifest {
            version: ironcache_persist::MANIFEST_VERSION_DELTA,
            shards: 2,
            save_id: 3,
            save_unix_secs: 100,
            entries: vec![base_entry(0), base_entry(1)],
            deltas: vec![delta_entry(0, 3, 1), delta_entry(1, 3, 1)],
            origin: Origin::default(),
        };
        // This round appends delta_epoch 2 for each shard (the shards reply Delta -> no base entries).
        let (save_id, base, deltas) = assemble_commit(
            SaveMode::Delta {
                base_epoch: 3,
                delta_epoch: 2,
            },
            Some(&prior),
            Vec::new(),
            vec![delta_entry(0, 3, 2), delta_entry(1, 3, 2)],
        )
        .expect("delta commit");
        assert_eq!(save_id, 3, "a delta STAYS on its base generation");
        assert_eq!(base.len(), 2, "the prior base entries are carried forward");
        assert_eq!(deltas.len(), 4, "prior chain (2) + this round (2)");
    }

    #[test]
    fn assemble_commit_delta_guards_reject_corruption() {
        let prior = ironcache_persist::Manifest {
            version: ironcache_persist::MANIFEST_VERSION_BASE,
            shards: 1,
            save_id: 5,
            save_unix_secs: 100,
            entries: vec![base_entry(0)],
            deltas: Vec::new(),
            origin: Origin::default(),
        };
        // A delta reply carrying a base reply is a bug.
        assert!(
            assemble_commit(
                SaveMode::Delta {
                    base_epoch: 5,
                    delta_epoch: 1
                },
                Some(&prior),
                vec![base_entry(0)],
                Vec::new(),
            )
            .is_err(),
            "a base reply under a delta mode is rejected"
        );
        // A delta whose base_epoch != the base generation would be silently dropped by the loader.
        assert!(
            assemble_commit(
                SaveMode::Delta {
                    base_epoch: 5,
                    delta_epoch: 1
                },
                Some(&prior),
                Vec::new(),
                vec![delta_entry(0, 999, 1)],
            )
            .is_err(),
            "a mismatched base_epoch fails loud instead of truncating the chain"
        );
        // A delta with no prior manifest is impossible-by-decision, rejected defensively.
        assert!(
            assemble_commit(
                SaveMode::Delta {
                    base_epoch: 5,
                    delta_epoch: 1
                },
                None,
                Vec::new(),
                vec![delta_entry(0, 5, 1)],
            )
            .is_err(),
            "a delta with no prior manifest is rejected"
        );
        // A base mode that somehow got delta replies is a bug.
        assert!(
            assemble_commit(
                SaveMode::Base { save_id: 6 },
                None,
                Vec::new(),
                vec![delta_entry(0, 5, 1)],
            )
            .is_err(),
            "a delta reply under a base mode is rejected"
        );
    }

    /// A bare `PersistState` for latch tests (no real data dir / save fan-out needed).
    fn latch_state() -> Arc<PersistState> {
        Arc::new(PersistState::in_dir("/nonexistent-test-dir".into()))
    }

    /// `seed_last_save_from_manifest` seeds `LASTSAVE` from a loaded
    /// snapshot's manifest save timestamp, so external "snapshot stale" monitoring does not misfire
    /// the instant a node boots from a snapshot. A node with no manifest stays at `0`; after a
    /// manifest is written with a save time, the seed reflects it; and the seed never clobbers a
    /// fresher in-process save (it only seeds when still `0`).
    #[test]
    fn seed_last_save_from_manifest_seeds_lastsave_on_boot() {
        let dir = std::env::temp_dir().join(format!("ic-seed-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let p = Arc::new(PersistState::in_dir(dir.clone()));
        // No manifest yet -> the seed leaves LASTSAVE at 0 (the pre-snapshot posture).
        p.seed_last_save_from_manifest();
        assert_eq!(p.last_save(), 0, "no manifest -> LASTSAVE stays 0");
        // Write a manifest carrying a save time, then seed: LASTSAVE reflects it.
        ironcache_persist::write_manifest(&dir, 1, 1_700_000_000, Vec::new())
            .expect("write manifest");
        p.seed_last_save_from_manifest();
        assert_eq!(
            p.last_save(),
            1_700_000_000,
            "the seed reflects the loaded snapshot's manifest save time"
        );
        // A fresher in-process save value is NOT clobbered by a (re-)seed.
        p.record_committed(1_700_009_999, 0);
        p.seed_last_save_from_manifest();
        assert_eq!(
            p.last_save(),
            1_700_009_999,
            "the seed never overwrites a fresher in-process save"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn what_an_older_build_has_left_goes_when_it_is_saved() {
        use crate::test_shard::on_a_shard;
        let dir = std::env::temp_dir().join(format!("ic-left-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let left = dir.join("left");
        std::fs::create_dir_all(left.join("inside")).unwrap();
        let ctx = crate::test_support::context_of(Config {
            shards: 1,
            ..Config::default()
        });
        on_a_shard(ctx, move |ctx| async move {
            let persist = Arc::new(PersistState {
                shards_pending_load: AtomicUsize::new(2),
                left: Mutex::new(Some(left.clone())),
                ..PersistState::in_dir(dir.join("data"))
            });
            assert!(!persist.note_shard_loaded());
            assert!(persist.is_loading() && !persist.stats.save_scheduled());
            assert!(persist.note_shard_loaded());
            assert!(!persist.is_loading() && persist.stats.save_scheduled());

            let inbox = coordinator::build_inboxes(1).0;
            let home = ShardId { index: 0, total: 1 };
            let save = || do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
            // Only the very last step of the save does not work.
            lock(&persist.snapshots).begin(false).unwrap();
            let in_the_way = persist.dir.join("dump.manifest.tmp");
            std::fs::create_dir_all(in_the_way.join("x")).unwrap();
            let error = save().await.unwrap_err();
            assert!(error.contains("cannot commit"), "{error}");
            assert!(left.exists(), "there is no other copy");
            std::fs::remove_dir_all(&in_the_way).unwrap();
            save().await.unwrap();
            assert!(!left.exists());
            std::fs::remove_dir_all(&dir).ok();
        });
    }

    #[test]
    fn only_a_snapshot_of_which_everything_is_there_says_how_far_the_node_is() {
        let state = latch_state();
        assert_eq!(state.loaded_point(), None);
        let point = Point {
            run: 5,
            position: 7,
        };
        let manifest = ironcache_persist::Manifest::new(1, 1, Vec::new(), Vec::new());
        let mut boot = BootSnapshot::default();
        let origin = Origin {
            point: Some(point),
            shards: Vec::new(),
        };
        boot.snapshot.manifest = Some(manifest.with_origin(origin));
        assert!(state.boot.set(boot).is_ok());
        assert_eq!(state.loaded_point(), Some(point));
        state.stats.set_load_incomplete();
        assert_eq!(state.loaded_point(), None);
    }

    /// A start checks the files, but that does not mean that a shard can read them a moment later.
    #[test]
    fn a_snapshot_that_a_shard_could_not_load_is_not_replaced() {
        let dir = std::env::temp_dir().join(format!("ic-load-problem-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let missing = |file: &str| Problem::File {
            file: file.to_owned(),
            what: ironcache_persist::FileProblem::Missing,
            records: 1,
        };
        let set_aside = |state: &PersistState| {
            let mut snapshots = lock(&state.snapshots);
            snapshots.begin(false).unwrap();
            snapshots.set_aside().len()
        };
        std::fs::create_dir_all(&dir).unwrap();
        ironcache_persist::write_manifest(&dir, 1, 1, Vec::new()).unwrap();
        let state = PersistState::in_dir(dir.clone());
        let boot = BootSnapshot {
            dir: dir.clone(),
            problems: vec![missing("known")],
            ..BootSnapshot::default()
        };
        state.note_load_problem(&boot, 0, missing("known"));
        assert!(!state.stats.load_incomplete());
        assert_eq!(set_aside(&state), 0);
        state.note_load_problem(&boot, 0, missing("new"));
        assert!(state.stats.load_incomplete());
        assert_eq!(set_aside(&state), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The RAII guard serializes: while it is held a second `try_begin_save` is denied, and dropping
    /// it frees the latch so the next save proceeds.
    #[test]
    fn save_guard_serializes_and_releases_on_drop() {
        let p = latch_state();
        let g = p.try_begin_save().expect("first save wins the latch");
        assert!(
            p.saving.load(Ordering::Acquire),
            "latch held while guard live"
        );
        assert!(
            p.try_begin_save().is_none(),
            "a concurrent save is denied while the guard is held"
        );
        drop(g);
        assert!(
            !p.saving.load(Ordering::Acquire),
            "the latch releases when the guard drops"
        );
        // The next save now proceeds (the latch is free).
        let g2 = p
            .try_begin_save()
            .expect("the next save wins after release");
        drop(g2);
    }

    /// H3 REGRESSION: a save that PANICS (unwinds) through the held guard STILL releases the latch,
    /// so the next save is NOT permanently wedged. The old bare `release_save()` after the await was
    /// skipped on a panic / cancellation, leaving `saving == true` forever.
    #[test]
    fn panicking_save_still_releases_the_latch() {
        let p = latch_state();
        let p2 = Arc::clone(&p);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = p2.try_begin_save().expect("won the latch");
            assert!(p2.saving.load(Ordering::Acquire));
            panic!("simulate a save panicking mid-flight");
        }));
        assert!(res.is_err(), "the save panicked");
        assert!(
            !p.saving.load(Ordering::Acquire),
            "the latch is released on unwind (not wedged), so the next save can proceed"
        );
        // Prove the next save proceeds.
        let g = p
            .try_begin_save()
            .expect("the next save proceeds after a panicked save");
        drop(g);
    }

    /// Run an async body on a current-thread tokio runtime + `LocalSet` (the shard executor shape the
    /// Runtime timer seam + `spawn_local` need). The test uses SHORT real timers (the wait polls on a
    /// 20ms cadence) through the exact Runtime seam the production wait uses, so each test resolves in
    /// well under a second.
    fn block_on_shard<F: std::future::Future>(body: F) -> F::Output {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, body)
    }

    /// H1 (data loss) -- the EXIT-path wait does NOT acquire the latch WHILE an in-flight save holds
    /// it, and DOES acquire it once that save releases. We simulate the in-flight save by holding a
    /// `SaveGuard`, drive `wait_to_begin_save` as a spawned task on the SAME single-threaded executor,
    /// release the guard partway through, and confirm the waiter only then wins the latch -- never
    /// returning "acquired" while the latch was held. This is the property the data-loss fix needs:
    /// an exit never proceeds OVER an in-flight (uncommitted) save.
    #[test]
    fn wait_to_begin_save_blocks_while_held_then_acquires_on_release() {
        block_on_shard(async {
            use ironcache_runtime::Runtime;
            let p = latch_state();
            // The "in-flight save" holds the latch.
            let in_flight = p
                .try_begin_save()
                .expect("the in-flight save wins the latch");

            // A flag the waiter sets the instant it acquires, so we can assert it had NOT acquired
            // while the guard was still held.
            let acquired = Rc::new(std::cell::Cell::new(false));
            let acquired_in_task = Rc::clone(&acquired);
            let p_task = Arc::clone(&p);
            let rt = ironcache_runtime::TokioRuntime::new();
            rt.spawn_on_shard(async move {
                let guard = wait_to_begin_save(&p_task, std::time::Duration::from_secs(60)).await;
                assert!(guard.is_some(), "the waiter acquires after the latch frees");
                acquired_in_task.set(true);
                drop(guard); // release for tidiness.
            });

            // Let the waiter run a few polls WHILE we still hold the latch: it must NOT acquire.
            let rt2 = ironcache_runtime::TokioRuntime::new();
            for _ in 0..5 {
                rt2.timer(std::time::Duration::from_millis(20)).await;
            }
            assert!(
                !acquired.get(),
                "the waiter must NOT acquire while the in-flight save holds the latch (H1)"
            );
            assert!(p.saving.load(Ordering::Acquire), "latch still held");

            // Release the in-flight save's guard; the waiter should win the latch on its next poll.
            drop(in_flight);
            for _ in 0..5 {
                rt2.timer(std::time::Duration::from_millis(20)).await;
                if acquired.get() {
                    break;
                }
            }
            assert!(
                acquired.get(),
                "the waiter acquires once the in-flight save releases the latch (H1)"
            );
        });
    }

    /// L1 / the bounded-wait timeout -- when the latch stays held PAST the deadline (a genuinely
    /// wedged save), `wait_to_begin_save` returns `None` CLEANLY (no hang) so the exit path can
    /// proceed best-effort. We hold a `SaveGuard` for the whole test and assert the wait, given a
    /// short deadline, gives up with `None` (and never falsely returns a guard while the latch is
    /// held).
    #[test]
    fn wait_to_begin_save_times_out_cleanly_when_latch_stays_held() {
        block_on_shard(async {
            let p = latch_state();
            // Hold the latch for the entire wait (simulate a wedged in-flight save).
            let _held = p.try_begin_save().expect("hold the latch");
            let outcome = wait_to_begin_save(&p, std::time::Duration::from_millis(200)).await;
            assert!(
                outcome.is_none(),
                "a latch held past the deadline times out to None (no hang, no false acquire)"
            );
            assert!(
                p.saving.load(Ordering::Acquire),
                "the latch is STILL held by the simulated in-flight save (the waiter never took it)"
            );
        });
    }

    /// The fast path: with the latch FREE, `wait_to_begin_save` acquires immediately (returns a real
    /// guard) and that guard serializes a concurrent attempt, exactly like `try_begin_save`.
    #[test]
    fn wait_to_begin_save_acquires_immediately_when_free() {
        block_on_shard(async {
            let p = latch_state();
            let guard = wait_to_begin_save(&p, std::time::Duration::from_secs(5))
                .await
                .expect("a free latch is won at once");
            assert!(
                p.saving.load(Ordering::Acquire),
                "the waiter holds the latch"
            );
            assert!(
                p.try_begin_save().is_none(),
                "a concurrent save is denied while the waiter's guard is held"
            );
            drop(guard);
            assert!(
                !p.saving.load(Ordering::Acquire),
                "the latch frees when the waiter's guard drops"
            );
        });
    }
}

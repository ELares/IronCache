// SPDX-License-Identifier: MIT OR Apache-2.0
//! Durable ON-DISK SNAPSHOT PERSISTENCE for IronCache (#58 persistence umbrella, #62
//! warm-restart, #63 durable log).
//!
//! IronCache is an in-memory cache: by default it loses all data on restart (the ephemeral
//! durability stance, ROADMAP #59). This crate adds OPT-IN durable persistence: an on-disk SNAPSHOT of
//! the whole keyspace, atomic + crash-safe, loaded on boot. It is the engine half of `SAVE` / `BGSAVE` /
//! `LASTSAVE`; the serve layer wires the commands and the periodic save policy on top.
//!
//! ## How a save goes
//!
//! Every shard freezes its tables ([`ironcache_store::ShardStore::begin_save`], #576) and goes on serving.
//! A thread of its own writes what was in them at that moment to a file ([`save_frozen_shard`]). Then the
//! manifest makes the files of all shards the snapshot ([`SnapshotDir::commit`]).
//!
//! With `snapshot_deltas`, a save usually writes only what has changed since the one before
//! ([`save_frozen_delta`], #676). Such deltas add to a full save, until there are [`MAX_DELTAS_PER_BASE`] of
//! them.
//!
//! ## How a start goes
//!
//! First it reads the whole snapshot, to find out whether all of it can be loaded ([`check_snapshot`]). Then
//! every shard loads the keys that belong to it ([`load_shard`]). These can be in the files of other shards
//! than its own, because the server may have another number of shards than the one that has saved.
//!
//! ## Memory
//!
//! Files are written and read piece by piece ([`data`]). A save or a start needs memory for a copy of the
//! data at no time, not even for that of one large hash. Only what the shards change while a save runs is
//! there twice, until the save has written the old version.
//!
//! ## Crash-safety (see [`format`])
//!
//! Every save writes files of its own (tmp -> fsync -> rename), and the COMMIT MANIFEST, which names
//! them, is written + fsync'd LAST. Only then are the files of the snapshot before deleted. So a save
//! that fails or is interrupted leaves the PRIOR snapshot complete. A torn file is caught by its CRC
//! and never loaded. A start reports it and keeps the whole snapshot aside (see [`check`]).
//!
//! ## Consistency
//!
//! The file of a shard has its keys as they were at ONE moment. But the shards do not stop each other, so it
//! is not the same moment for all of them: a snapshot may have a write to one shard and lack an earlier one
//! to another. That is good enough for a cache to start from (#571).
//!
//! ## Default-off (the hot path + boot path are byte-unchanged)
//!
//! Persistence is engaged ONLY when the serve layer calls these functions, which it does ONLY
//! when a `data_dir` is configured. With no `data_dir` the serve layer never calls in here, no
//! files are written, and boot starts empty.
//!
//! ## Determinism (ADR-0003)
//!
//! This crate reads NO clock and NO RNG: `now`, by which a save and a start leave out expired keys, and
//! `save_unix_secs` (the manifest timestamp `LASTSAVE` reports) are passed in by the caller, sourced
//! from the `ironcache-env` Clock seam at the serve layer.

// No unsafe anywhere: this crate is pure file I/O + the reused safe codec/store APIs.
#![forbid(unsafe_code)]

pub mod check;
pub mod data;
pub mod dir;
pub mod format;
pub mod load;
pub mod save;

pub use check::{Checked, FileProblem, Problem, check_snapshot, set_aside};
pub use dir::{SavePlan, SnapshotDir};
pub use format::{
    DeltaManifestEntry, MANIFEST_VERSION_BASE, MANIFEST_VERSION_DELTA, Manifest, ManifestError,
    ShardManifestEntry, crc32, delta_file_name, manifest_path, shard_file_name,
};
pub use load::{Loaded, load_shard, load_shard_from_dir};
pub use save::{save_frozen_delta, save_frozen_shard, save_shard_to_dir};

use std::io;
use std::path::Path;

/// COMMIT a save: write the manifest ATOMICALLY (tmp -> fsync -> rename) as the LAST step, after
/// every shard file is durably on disk. The manifest is the single point that makes the new
/// per-shard files the committed snapshot; a crash before this leaves the prior manifest (and
/// prior files), a crash after leaves the new one. `entries` is the per-shard
/// [`ShardManifestEntry`] set the shards returned (in any order; sorted by shard here).
///
/// # Errors
///
/// Returns any underlying [`io::Error`] from the atomic manifest write.
pub fn write_manifest(
    dir: &Path,
    save_id: u64,
    save_unix_secs: u64,
    entries: Vec<ShardManifestEntry>,
) -> io::Result<Manifest> {
    // A base-only save: no delta chain, so the manifest encodes byte-identically to a pre-delta v1
    // manifest (an older binary loads it unchanged).
    write_manifest_v2(dir, save_id, save_unix_secs, entries, Vec::new())
}

/// WRITE a v2-capable manifest that ties per-shard BASE files AND a per-shard DELTA CHAIN into one
/// committed snapshot (#676). `deltas` empty -> a byte-identical v1 base-only manifest (this is the
/// [`write_manifest`] path). `deltas` non-empty -> a v2 manifest; `save_id` MUST be the base
/// generation the deltas apply onto (each [`DeltaManifestEntry::base_epoch`] equals it). Both lists
/// are sorted ([`Manifest::new`]). Written atomically (tmp -> fsync -> rename), the LAST write of
/// a save (the single commit point).
///
/// # Errors
///
/// Returns any underlying [`io::Error`] from the atomic manifest write.
pub fn write_manifest_v2(
    dir: &Path,
    save_id: u64,
    save_unix_secs: u64,
    base_entries: Vec<ShardManifestEntry>,
    deltas: Vec<format::DeltaManifestEntry>,
) -> io::Result<Manifest> {
    let manifest = Manifest::new(save_id, save_unix_secs, base_entries, deltas);
    let path = format::manifest_path(dir);
    format::write_file_atomic(&path, &manifest.encode())?;
    Ok(manifest)
}

/// The maximum number of DELTA rounds chained onto one base before a save COMPACTS to a fresh base
/// (#676 whole-snapshot). Bounds what a start has to read, and the number of files. A "round" appends one
/// delta per shard, so this counts rounds (the max `delta_epoch`), not files.
pub const MAX_DELTAS_PER_BASE: u32 = 8;

/// The mode of the NEXT whole-snapshot save (#676): every shard does the SAME thing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveMode {
    /// A full BASE save: every shard writes a fresh base file, `save_id` is a NEW base generation, the
    /// delta chain resets to empty. Forced on the first save, when deltas are disabled, or on
    /// compaction (the chain reached the cap).
    Base {
        /// The id of this save, which no file in the directory has in its name yet.
        save_id: u64,
    },
    /// A DELTA save onto the current base generation: every shard appends one delta, the manifest
    /// carries forward the base + prior deltas, and its `save_id` STAYS `base_epoch` (the base
    /// generation) so a delta's `base_epoch` equals the manifest `save_id`.
    Delta {
        /// The base generation this delta round applies onto (== the prior manifest's `save_id`).
        base_epoch: u64,
        /// This round's position in the chain (prior max `delta_epoch` + 1).
        delta_epoch: u64,
    },
}

/// Decide whether the NEXT whole-snapshot save is a BASE or a DELTA (#676), purely from the PRIOR
/// committed manifest. A BASE is forced when deltas are disabled, there is no prior snapshot (nothing
/// to delta onto), or the chain has reached `max_deltas` (compaction). It then gets the id `next_id`.
/// Otherwise a DELTA onto the prior base generation (`prior.save_id`) at the next `delta_epoch` (prior
/// max + 1).
#[must_use]
pub fn decide_snapshot_mode(
    prior: Option<&Manifest>,
    deltas_enabled: bool,
    max_deltas: u32,
    next_id: u64,
) -> SaveMode {
    let base = SaveMode::Base { save_id: next_id };
    let Some(prior) = prior.filter(|prior| deltas_enabled && !prior.entries.is_empty()) else {
        return base; // no base generation to delta onto yet.
    };
    // The chain depth = the highest delta_epoch across the prior manifest's deltas (0 = base-only).
    let depth = prior
        .deltas
        .iter()
        .map(|d| d.delta_epoch)
        .max()
        .unwrap_or(0);
    if depth >= u64::from(max_deltas) {
        return base; // compaction: the chain is full -> fold it back into a fresh base.
    }
    SaveMode::Delta {
        base_epoch: prior.save_id,
        delta_epoch: depth + 1,
    }
}

/// Read + validate the committed manifest in `dir`, or `None` if there is no loadable snapshot
/// (no manifest, an unreadable manifest, a wrong-magic / unknown-version / torn manifest). A
/// `None` means "start empty" (today's no-persistence behavior), the safe degradation; it is
/// NEVER an error the caller must handle.
#[must_use]
pub fn read_manifest(dir: &Path) -> Option<Manifest> {
    check::open_manifest(dir).ok().flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_storage::{
        CountingAccounting, EncodingThresholds, NewValueOwned, NullEviction, Store, UnixMillis,
    };
    use ironcache_store::{KvObj, ShardStore};

    type TestStore = ShardStore<NullEviction, CountingAccounting>;

    /// The number of databases of every store here.
    const DBS: u32 = 4;

    /// Which shard has a key. The server does that in another way (`ironcache_server::Layout`), but here any
    /// will do: this is FNV-1a.
    fn test_owner_shard(key: &[u8], n_shards: usize) -> usize {
        const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
        const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
        let mix = |hash: u64, byte: &u8| (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME);
        let hash = key.iter().fold(FNV_OFFSET_BASIS, mix);
        usize::try_from(hash % n_shards as u64).expect("modulo fits usize")
    }

    /// Load the snapshot in `dir` with so many shards. All of it has to be fine.
    fn load_all(dir: &Path, shards: usize, now: UnixMillis) -> Vec<TestStore> {
        let shard_of = |key: &[u8]| test_owner_shard(key, shards);
        let snapshot = check_snapshot(dir, DBS, shard_of);
        assert_eq!(snapshot.problems, []);
        let load = |shard| {
            let mut store = ShardStore::new(DBS);
            let loaded = load_shard(&mut store, dir, &snapshot, shard, now, shard_of);
            assert_eq!(loaded.problems, []);
            assert_eq!(loaded.keys, store.len() as u64);
            store
        };
        (0..shards).map(load).collect()
    }

    /// Everything in `stores`: database, key and record, sorted. No key is in there twice, and each is on the
    /// shard where it belongs.
    fn contents(stores: &[TestStore]) -> Vec<(u32, Vec<u8>, Vec<u8>)> {
        let mut all = Vec::new();
        for (shard, store) in stores.iter().enumerate() {
            assert_eq!(store.used_memory(), store.recounted_memory());
            for (db, entry) in store.entries() {
                assert_eq!(test_owner_shard(entry.key(), stores.len()), shard);
                let record = ironcache_repl::encode_kvobj(&entry.to_kvobj());
                all.push((db, entry.key().to_vec(), record));
            }
        }
        all.sort_unstable();
        assert!(all.is_sorted_by(|a, b| (a.0, &a.1) < (b.0, &b.1)));
        all
    }

    /// A throwaway temp directory unique to the test + process (so concurrent test runs do not
    /// collide). Created fresh; the caller removes it at the end.
    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "icpersist-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// The keys that have changed since the last call.
    fn changed_keys(store: &mut TestStore) -> Vec<(u32, Box<[u8]>)> {
        let changed = store.take_dirty_keys().expect("they are being tracked");
        changed.into_iter().collect()
    }

    /// Every type of value, with a deadline and without, in several databases, and on whichever of two shards
    /// it belongs.
    #[test]
    fn everything_is_loaded_as_it_was_saved() {
        let now = UnixMillis(1_000);
        let dir = temp_dir("everything");
        let limits = &EncodingThresholds::defaults();
        let words = |count: usize| (0..count).map(|i| format!("word-{i}").into_bytes());
        let pairs = |count: usize| words(count).map(|word| (word.clone(), word));
        let values = [
            NewValueOwned::Bytes(b"12345".to_vec().into()),
            NewValueOwned::Bytes(b"short".to_vec().into()),
            NewValueOwned::Bytes(vec![b'x'; 600_000].into()),
            NewValueOwned::list(words(3).collect()),
            NewValueOwned::list(words(20_000).collect()),
            NewValueOwned::hash(pairs(3).collect()),
            NewValueOwned::hash(pairs(20_000).collect()),
            NewValueOwned::hash_ex(
                pairs(3).collect(),
                vec![(b"word-1".to_vec(), UnixMillis(5_000))],
            ),
            NewValueOwned::set(words(3).collect()),
            NewValueOwned::set(words(20_000).collect()),
            NewValueOwned::set(vec![b"1".to_vec(), b"2".to_vec()]),
            NewValueOwned::zset(words(3).zip([1.5, -2.0, 0.0]).collect()),
            NewValueOwned::zset(words(20_000).zip((0..).map(f64::from)).collect()),
        ];
        let mut stores = vec![TestStore::new(DBS), TestStore::new(DBS)];
        for (i, value) in values.into_iter().enumerate() {
            for db in 0..DBS {
                let key = format!("key-{i}");
                let deadline = (db == 1).then_some(UnixMillis(2_000));
                let object = KvObj::from_new_owned(key.as_bytes(), value.clone(), deadline, limits);
                stores[test_owner_shard(key.as_bytes(), 2)].insert_object(db, object);
            }
        }
        let entries = [1, 0].map(|shard: u32| {
            let entry = save_shard_to_dir(&stores[shard as usize], shard, 1, &dir, now).unwrap();
            assert_eq!(entry.keys, stores[shard as usize].len() as u64);
            entry
        });
        let manifest = write_manifest(&dir, 1, 1_700_000_000, entries.to_vec()).unwrap();
        assert_eq!(manifest.total_keys(), 13 * 4);
        assert_eq!(manifest.save_unix_secs, 1_700_000_000);
        // The manifest is sorted by shard regardless of the order entries were passed.
        assert_eq!(
            [manifest.entries[0].shard, manifest.entries[1].shard],
            [0, 1]
        );

        assert!(contents(&load_all(&dir, 2, now)) == contents(&stores));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A server with another number of shards, or with the same number and other keys on them, finds them all.
    #[test]
    fn a_snapshot_loads_into_any_number_of_shards() {
        let now = UnixMillis(1_000);
        let dir = temp_dir("reshard");
        let mut saved: Vec<TestStore> = (0..4).map(|_| ShardStore::new(DBS)).collect();
        for i in 0..200 {
            let key = format!("key:{i}");
            let value = format!("v{i}");
            let object = KvObj::from_bytes(key.as_bytes(), value.as_bytes(), None);
            saved[test_owner_shard(key.as_bytes(), 4)].insert_object(i % DBS, object);
        }
        let save = |(store, shard)| save_shard_to_dir(store, shard, 1, &dir, now).unwrap();
        let entries: Vec<_> = saved.iter().zip(0..).map(save).collect();
        write_manifest(&dir, 1, 0, entries).unwrap();
        for shards in [1, 2, 4, 5, 8, 300] {
            let loaded = contents(&load_all(&dir, shards, now));
            assert_eq!(loaded, contents(&saved), "{shards}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// If every shard has the keys that it has saved, it has to read only its own file.
    #[test]
    fn a_shard_reads_only_files_with_keys_for_it() {
        let now = UnixMillis(0);
        let dir = temp_dir("only-files");
        let mut entries = Vec::new();
        for shard in 0..3u32 {
            let mut store = TestStore::new(DBS);
            for i in 0..100 {
                let key = format!("key:{i}");
                if test_owner_shard(key.as_bytes(), 3) == shard as usize {
                    store.insert_object(0, KvObj::from_bytes(key.as_bytes(), b"v", None));
                }
            }
            entries.push(save_shard_to_dir(&store, shard, 1, &dir, now).unwrap());
        }
        write_manifest(&dir, 1, 0, entries).unwrap();
        let names = |shards: usize, shard: usize| {
            let snapshot = check_snapshot(&dir, DBS, |key| test_owner_shard(key, shards));
            let files = snapshot.files_for(shard).into_iter();
            files.map(|file| file.name().to_owned()).collect::<Vec<_>>()
        };
        for shard in 0..3 {
            assert_eq!(names(3, shard), [shard_file_name(shard as u32, 1)]);
        }
        assert_eq!(names(1, 0).len(), 3);
        assert!(names(1, 1).is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn expired_keys_are_neither_saved_nor_loaded() {
        let dir = temp_dir("expired");
        let mut store = TestStore::new(DBS);
        for (key, deadline) in [("soon", 6_000), ("later", 7_000)] {
            let deadline = Some(UnixMillis(deadline));
            store.insert_object(0, KvObj::from_bytes(key.as_bytes(), b"v", deadline));
        }
        store.insert_object(0, KvObj::from_bytes(b"never", b"v", None));
        for (saved_at, loaded_at, saved, loaded) in [
            // A key is expired as soon as its deadline is over, and not before.
            (6_000, 6_000, 3, 3),
            (6_000, 7_000, 3, 2),
            (6_001, 7_000, 2, 2),
            (6_001, 7_001, 2, 1),
        ] {
            let entry = save_shard_to_dir(&store, 0, 1, &dir, UnixMillis(saved_at)).unwrap();
            assert_eq!(entry.keys, saved, "{saved_at}");
            write_manifest(&dir, 1, 0, vec![entry.clone()]).unwrap();
            let stores = load_all(&dir, 1, UnixMillis(loaded_at));
            assert_eq!(stores[0].len(), loaded, "{saved_at} {loaded_at}");
            let mut store = TestStore::new(DBS);
            let keys = load_shard_from_dir(&mut store, &dir, &entry, UnixMillis(loaded_at));
            assert_eq!(keys, loaded as u64);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// #576: the shard goes on while a thread writes its tables. The file has what was in them when they were
    /// frozen, and the shard has what came after that.
    #[test]
    fn a_save_has_everything_as_it_was_at_its_beginning() {
        let now = UnixMillis(1_000);
        let dir = temp_dir("frozen");
        let mut stores = vec![TestStore::new(DBS)];
        let key = |i: usize| format!("k{i}").into_bytes();
        for i in 0..400 {
            let value = format!("v{i}");
            stores[0].insert_object(1, KvObj::from_bytes(&key(i), value.as_bytes(), None));
        }
        let at_the_beginning = contents(&stores);
        let frozen = stores[0].begin_save();
        let mut at_the_end = at_the_beginning.clone();
        for i in 0..400 {
            let object = KvObj::from_bytes(&key(i), b"new", None);
            if i % 2 == 0 {
                let changed = at_the_end.iter_mut().find(|(_, name, _)| *name == key(i));
                changed.unwrap().2 = ironcache_repl::encode_kvobj(&object);
                stores[0].insert_object(1, object);
            } else if i % 4 == 3 {
                at_the_end.retain(|(_, name, _)| *name != key(i));
                assert!(stores[0].delete(1, &key(i), now));
            }
        }
        let entry = std::thread::scope(|scope| {
            let save = scope.spawn(|| save_frozen_shard(frozen, 0, 1, &dir, now));
            save.join().unwrap().unwrap()
        });
        stores[0].end_save();
        assert_eq!(entry.keys, 400);
        write_manifest(&dir, 1, 0, vec![entry]).unwrap();
        assert_eq!(contents(&load_all(&dir, 1, now)), at_the_beginning);
        assert_eq!(contents(&stores), at_the_end);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_delta_has_what_has_changed() {
        let now = UnixMillis(10);
        let dir = temp_dir("delta");
        let mut store = TestStore::new(DBS);
        for key in ["same", "changed", "deleted", "expired"] {
            store.insert_object(0, KvObj::from_bytes(key.as_bytes(), b"before", None));
        }
        store.enable_dirty_tracking();
        store.insert_object(0, KvObj::from_bytes(b"changed", b"after", None));
        store.insert_object(0, KvObj::from_bytes(b"new", b"value", None));
        store.insert_object(0, KvObj::from_bytes(b"expired", b"v", Some(UnixMillis(5))));
        store.insert_object(2, KvObj::from_bytes(b"new", b"value", None));
        assert!(store.delete(0, b"deleted", now));
        let changed = changed_keys(&mut store);
        let frozen = store.begin_save();
        let delta = save_frozen_delta(&frozen, &changed, 3, (5, 2), &dir, now).unwrap();
        assert_eq!(delta.file, "dump-shard-3-5-delta-2.icsd");
        assert_eq!((delta.puts, delta.tombstones), (3, 2));
        let mut found = Vec::new();
        data::read(&dir, data::DataFile::Delta(&delta), |db, change| {
            let (key, is_there) = match change {
                data::Change::Put(mut record) => {
                    let head = ironcache_repl::RecordHead::read(&mut record).unwrap();
                    (head.key, true)
                }
                data::Change::Gone(key) => (key.into(), false),
            };
            found.push((db, String::from_utf8(key.into()).unwrap(), is_there));
        })
        .unwrap();
        let expected = [
            (0, "changed", true),
            (0, "deleted", false),
            (0, "expired", false),
            (0, "new", true),
            (2, "new", true),
        ];
        assert_eq!(
            found,
            expected.map(|(db, key, is_there)| (db, key.to_owned(), is_there))
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// However a key has changed since the full save, a start finds it as it was at the last delta. That goes
    /// for another number of shards, too.
    #[test]
    fn a_full_save_and_its_deltas_are_as_good_as_a_newer_full_save() {
        let dir = temp_dir("deltas");
        let mut stores = vec![TestStore::new(DBS), TestStore::new(DBS)];
        let mut random = 1u64;
        let mut next = |below: u64| {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (random >> 33) % below
        };
        let (mut entries, mut deltas) = (Vec::new(), Vec::new());
        let mut now = UnixMillis(0);
        for epoch in 0..=u64::from(MAX_DELTAS_PER_BASE) {
            for step in 0..200 {
                let key = format!("key-{}", next(150));
                let store = &mut stores[test_owner_shard(key.as_bytes(), 2)];
                let db = next(DBS.into()) as u32;
                if next(3) == 0 {
                    store.delete(db, key.as_bytes(), now);
                } else {
                    // Some are gone before the next save, some before the start, and some stay.
                    let deadline = (next(3) == 0).then(|| UnixMillis(now.0 + next(400)));
                    let value = format!("value-{epoch}-{step}");
                    let object = KvObj::from_bytes(key.as_bytes(), value.as_bytes(), deadline);
                    store.insert_object(db, object);
                }
                now.0 += 1;
            }
            for (store, shard) in stores.iter_mut().zip(0..) {
                if epoch == 0 {
                    entries.push(save_shard_to_dir(store, shard, 7, &dir, now).unwrap());
                    store.enable_dirty_tracking();
                    continue;
                }
                let changed = changed_keys(store);
                let frozen = store.begin_save();
                let id = (7, epoch);
                deltas.push(save_frozen_delta(&frozen, &changed, shard, id, &dir, now).unwrap());
                drop(frozen);
                store.end_save();
            }
            write_manifest_v2(&dir, 7, 0, entries.clone(), deltas.clone()).unwrap();
            now.0 += 50;
            let mut expected = contents(&stores);
            expected.retain(|(_, _, record)| {
                let object = ironcache_repl::decode_kvobj(record).unwrap();
                object.expire_at.is_none_or(|deadline| now <= deadline)
            });
            assert!(expected.len() > 50);
            for shards in [1, 2, 3] {
                let loaded = contents(&load_all(&dir, shards, now));
                assert_eq!(loaded, expected, "{epoch} {shards}");
            }
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The files were fine when the start has checked them, but that does not mean that they still are when a
    /// shard loads them. Then it has nothing from such a file.
    #[test]
    fn a_file_that_is_damaged_after_the_check_is_left_out() {
        let now = UnixMillis(0);
        let dir = temp_dir("after-the-check");
        let mut store = TestStore::new(DBS);
        let set = |store: &mut TestStore, key: &str, value: &str| {
            store.insert_object(0, KvObj::from_bytes(key.as_bytes(), value.as_bytes(), None));
        };
        set(&mut store, "a", "full");
        set(&mut store, "b", "full");
        let mut entries = vec![save_shard_to_dir(&store, 0, 1, &dir, now).unwrap()];
        let mut other = TestStore::new(DBS);
        set(&mut other, "c", "full");
        entries.push(save_shard_to_dir(&other, 1, 1, &dir, now).unwrap());
        store.enable_dirty_tracking();
        let mut deltas = Vec::new();
        for epoch in 1..=3 {
            let value = epoch.to_string();
            set(&mut store, "a", &value);
            set(&mut store, &format!("new-{epoch}"), &value);
            let changed = changed_keys(&mut store);
            let frozen = store.begin_save();
            let delta = save_frozen_delta(&frozen, &changed, 0, (1, epoch), &dir, now);
            deltas.push(delta.unwrap());
            drop(frozen);
            store.end_save();
        }
        write_manifest_v2(&dir, 1, 0, entries, deltas).unwrap();
        let snapshot = check_snapshot(&dir, DBS, |_| 0);
        assert_eq!(
            (snapshot.usable, snapshot.problems.as_slice()),
            (9, &[][..])
        );

        let expect = |damaged: &[&str], keys: &[(&str, &str)], problems: &[&str]| {
            for name in damaged {
                let mut bytes = std::fs::read(dir.join(name)).unwrap();
                *bytes.last_mut().unwrap() ^= 1;
                std::fs::write(dir.join(name), bytes).unwrap();
            }
            let mut store = TestStore::new(DBS);
            let loaded = load_shard(&mut store, &dir, &snapshot, 0, now, |_| 0);
            let mut found: Vec<_> = store
                .entries()
                .map(|(_, entry)| {
                    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
                    (text(entry.key()), text(entry.str_value_bytes()))
                })
                .collect();
            found.sort_unstable();
            let expected: Vec<_> = keys
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect();
            assert_eq!(found, expected, "{damaged:?}");
            assert_eq!(loaded.keys, keys.len() as u64);
            let texts: Vec<_> = loaded.problems.iter().map(ToString::to_string).collect();
            assert_eq!(texts, problems, "{damaged:?}");
            assert_eq!(store.used_memory(), store.recounted_memory());
        };
        let new = [("new-1", "1"), ("new-2", "2"), ("new-3", "3")];
        let all = [&[("a", "3"), ("b", "full"), ("c", "full")][..], &new].concat();
        expect(&[], &all, &[]);
        let second = "dump-shard-0-1-delta-2.icsd";
        expect(
            &[second],
            &[("a", "1"), ("b", "full"), ("c", "full"), ("new-1", "1")],
            &[
                "dump-shard-0-1-delta-2.icsd is damaged (keys: 2)",
                "dump-shard-0-1-delta-3.icsd cannot be used without the file before it (keys: 2)",
            ],
        );
        // This makes it whole again.
        expect(
            &[second, "dump-shard-0-1.icss"],
            &[&[("a", "3"), ("c", "full")][..], &new].concat(),
            &["dump-shard-0-1.icss is damaged (keys: 2)"],
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_single_file_is_loaded_as_a_whole_or_not_at_all() {
        let now = UnixMillis(1_000);
        let dir = temp_dir("single");
        let mut store = TestStore::new(DBS);
        for i in 0..100 {
            let key = format!("key-{i}");
            store.insert_object(i % DBS, KvObj::from_bytes(key.as_bytes(), b"value", None));
        }
        let entry = save_shard_to_dir(&store, 5, 1, &dir, now).unwrap();
        let mut loaded = TestStore::new(DBS);
        assert_eq!(load_shard_from_dir(&mut loaded, &dir, &entry, now), 100);

        let path = dir.join(&entry.file);
        let whole = std::fs::read(&path).unwrap();
        std::fs::write(&path, &whole[..whole.len() - 1]).unwrap();
        let mut loaded = TestStore::new(DBS);
        assert_eq!(load_shard_from_dir(&mut loaded, &dir, &entry, now), 0);
        assert!(loaded.is_empty());
        std::fs::remove_file(&path).unwrap();
        assert_eq!(load_shard_from_dir(&mut loaded, &dir, &entry, now), 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    fn base_manifest(save_id: u64, delta_depth: u64) -> Manifest {
        Manifest {
            version: if delta_depth == 0 {
                format::MANIFEST_VERSION_BASE
            } else {
                format::MANIFEST_VERSION_DELTA
            },
            shards: 1,
            save_id,
            save_unix_secs: 1,
            entries: vec![ShardManifestEntry {
                shard: 0,
                file: shard_file_name(0, 1),
                keys: 1,
                crc: 0,
            }],
            deltas: (1..=delta_depth)
                .map(|e| format::DeltaManifestEntry {
                    shard: 0,
                    file: format!("d{e}.icsd"),
                    puts: 1,
                    tombstones: 0,
                    crc: 0,
                    base_epoch: save_id,
                    delta_epoch: e,
                })
                .collect(),
        }
    }

    #[test]
    fn decide_snapshot_mode_base_delta_and_compaction() {
        // Disabled -> always base.
        let base = SaveMode::Base { save_id: 77 };
        assert_eq!(decide_snapshot_mode(None, false, 8, 77), base);
        assert_eq!(
            decide_snapshot_mode(Some(&base_manifest(5, 0)), false, 8, 77),
            base
        );
        // Enabled but no prior snapshot -> base (nothing to delta onto).
        assert_eq!(decide_snapshot_mode(None, true, 8, 77), base);
        let empty = Manifest::new(5, 100, Vec::new(), Vec::new());
        assert_eq!(decide_snapshot_mode(Some(&empty), true, 8, 77), base);
        // Enabled + a prior BASE (no deltas) -> a delta onto that generation, epoch 1.
        assert_eq!(
            decide_snapshot_mode(Some(&base_manifest(5, 0)), true, 8, 77),
            SaveMode::Delta {
                base_epoch: 5,
                delta_epoch: 1
            }
        );
        // A chain at depth 3 (< cap) -> the next delta is epoch 4, same base generation.
        assert_eq!(
            decide_snapshot_mode(Some(&base_manifest(9, 3)), true, 8, 77),
            SaveMode::Delta {
                base_epoch: 9,
                delta_epoch: 4
            }
        );
        // A chain at the cap -> compaction (a fresh base).
        assert_eq!(
            decide_snapshot_mode(Some(&base_manifest(9, 8)), true, 8, 77),
            base
        );
    }

    #[test]
    fn write_manifest_v2_is_v1_base_only_and_v2_with_deltas() {
        let dir = temp_dir("wm-v2");
        let base = vec![ShardManifestEntry {
            shard: 0,
            file: shard_file_name(0, 1),
            keys: 3,
            crc: 7,
        }];
        // No deltas -> a v1 base-only manifest (write_manifest delegates here, so byte-compatible).
        let m1 = write_manifest_v2(&dir, 4, 100, base.clone(), vec![]).unwrap();
        assert_eq!(m1.version, format::MANIFEST_VERSION_BASE);
        assert!(m1.deltas.is_empty());
        assert_eq!(read_manifest(&dir).unwrap(), m1);
        // With a delta -> a v2 manifest that round-trips + carries the delta.
        let deltas = vec![format::DeltaManifestEntry {
            shard: 0,
            file: "d1.icsd".to_string(),
            puts: 2,
            tombstones: 1,
            crc: 0xABCD,
            base_epoch: 4,
            delta_epoch: 1,
        }];
        let m2 = write_manifest_v2(&dir, 4, 100, base, deltas).unwrap();
        assert_eq!(m2.version, format::MANIFEST_VERSION_DELTA);
        assert_eq!(read_manifest(&dir).expect("v2 reads back"), m2);
        assert_eq!(m2.deltas.len(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn only_names_that_a_save_gives_have_a_save_id() {
        let id = format::save_id_in_name;
        assert_eq!(id(&shard_file_name(0, 7)), Some(7));
        assert_eq!(id(&delta_file_name(37, 9, 900)), Some(9));
        // From older versions.
        for name in ["dump-shard-0.icss", "dump-shard-12-delta-3.icsd"] {
            assert_eq!(id(name), Some(0), "{name}");
            assert_eq!(id(&format!("{name}.tmp")), Some(0), "{name}.tmp");
        }
        for name in [
            "dump.manifest",
            "dump-shard-.icss",
            "dump-shard-x-1.icss",
            "dump-shard-+1.icss",
            "dump-shard-0-1-2.icss",
            "dump-shard-0-1.icss.bak",
            "dump-shard-0-1.icsd",
            "dump-shard-0-delta-y.icsd",
            "delta-shard-4.icd",
            "ironcache-raft-17000.log",
            "repl-backlog-shard-0",
            "unrelated.txt",
        ] {
            assert_eq!(id(name), None, "{name}");
        }
    }

    #[test]
    fn no_manifest_loads_nothing() {
        let dir = temp_dir("empty");
        assert!(read_manifest(&dir).is_none());
        assert!(
            load_all(&dir, 2, UnixMillis(1))
                .iter()
                .all(TestStore::is_empty)
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A crash can stop a save after any of its steps. What loads then is always one complete snapshot:
    /// the old one until the new manifest is there, and the new one from then on.
    #[test]
    fn crash_mid_save_keeps_prior_snapshot() {
        const KEYS: usize = 300;
        const SHARDS: usize = 3;
        let now = UnixMillis(1_000);
        let path = temp_dir("crash");
        let key = |i: usize| format!("key:{i}").into_bytes();
        let save_shard = |value: &[u8], shard: usize, id: u64| {
            let mut store: TestStore = ShardStore::new(1);
            for key in (0..KEYS).map(key) {
                if test_owner_shard(&key, SHARDS) == shard {
                    store.insert_object(0, KvObj::from_bytes(&key, value, None));
                }
            }
            save_shard_to_dir(&store, shard as u32, id, &path, now).unwrap()
        };
        // Loads with another number of shards, and checks that all keys are from the same save.
        let expect = |value: &[u8], after: &str| {
            let mut stores = load_all(&path, 2, now);
            let loaded: usize = stores.iter().map(TestStore::len).sum();
            assert_eq!(loaded, KEYS, "keys after {after}");
            for key in (0..KEYS).map(key) {
                let store = &mut stores[test_owner_shard(&key, 2)];
                let found = store.read(0, &key, now).expect("loaded");
                assert_eq!(found.as_bytes(), value, "{key:?} after {after}");
            }
        };
        // Every save is one of a new process, as it is after a crash.
        let begin = || {
            let mut dir = SnapshotDir::open(&path);
            match dir.begin(false).unwrap().unwrap().mode {
                SaveMode::Base { save_id } => (dir, save_id),
                delta @ SaveMode::Delta { .. } => panic!("{delta:?}"),
            }
        };

        let (mut dir, id) = begin();
        let first = (0..SHARDS).map(|shard| save_shard(b"old", shard, id));
        dir.commit(id, 100, first.collect(), Vec::new()).unwrap();
        expect(b"old", "the first save");

        let (_, id) = begin();
        for shard in 0..SHARDS {
            let unfinished = path.join(shard_file_name(shard as u32, id) + ".tmp");
            std::fs::write(unfinished, b"ICSS").unwrap();
            expect(b"old", "a part of a file");
            save_shard(b"new", shard, id);
            expect(b"old", "a whole file");
        }
        std::fs::write(path.join(format::MANIFEST_TMP_NAME), b"ICSS").unwrap();
        expect(b"old", "a part of the manifest");

        let (_, id) = begin();
        expect(b"old", "the start of the next save");
        let new = (0..SHARDS).map(|shard| save_shard(b"new", shard, id));
        write_manifest(&path, id, 200, new.collect()).unwrap();
        expect(b"new", "the manifest");
        // While it deletes the old files.
        std::fs::remove_file(path.join(shard_file_name(1, 1))).unwrap();
        expect(b"new", "a deleted file");

        let (_, id) = begin();
        expect(b"new", "the start of the save after that");
        assert_eq!(id, 3);
        let files = std::fs::read_dir(&path).unwrap().count();
        assert_eq!(files, SHARDS + 1, "nothing of the old one is left");
        std::fs::remove_dir_all(&path).ok();
    }
}

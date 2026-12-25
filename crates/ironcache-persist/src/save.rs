// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a save writes for one shard. Its files become the snapshot when the manifest names them
//! ([`crate::SnapshotDir::commit`]), so until then nothing here changes the one before.

use std::io;
use std::path::Path;

use ironcache_storage::{AccountingHook, EvictionHook, UnixMillis};
use ironcache_store::{Entry, FrozenSlot, ShardStore};

use crate::data::{DataFile, Writer};
use crate::format::{DeltaManifestEntry, ShardManifestEntry, delta_file_name, shard_file_name};

/// The file of one shard while a full save writes it.
struct ShardFile {
    out: Writer,
    entry: ShardManifestEntry,
    now: UnixMillis,
}

impl ShardFile {
    fn create(shard: u32, save_id: u64, dir: &Path, now: UnixMillis) -> io::Result<Self> {
        let entry = ShardManifestEntry {
            shard,
            file: shard_file_name(shard, save_id),
            keys: 0,
            crc: 0,
        };
        let out = Writer::create(dir, DataFile::Shard(&entry))?;
        Ok(ShardFile { out, entry, now })
    }

    /// Add a key, if it has not expired.
    fn put(&mut self, db: u32, entry: &Entry) -> io::Result<()> {
        if !entry.is_expired(self.now) {
            self.out.put(db, entry)?;
            self.entry.keys += 1;
        }
        Ok(())
    }

    fn finish(mut self) -> io::Result<ShardManifestEntry> {
        self.entry.crc = self.out.finish()?;
        Ok(self.entry)
    }
}

/// Write everything in `store` to the file of `shard` for the full save `save_id`. Keys that have expired by
/// `now` are left out. Returns what the manifest has to say about the file.
///
/// # Errors
///
/// Those of the disk. There is no such file then.
pub fn save_shard_to_dir<E: EvictionHook, A: AccountingHook>(
    store: &ShardStore<E, A>,
    shard: u32,
    save_id: u64,
    dir: &Path,
    now: UnixMillis,
) -> io::Result<ShardManifestEntry> {
    save_entries(store.entries(), shard, save_id, dir, now)
}

/// The same as [`save_shard_to_dir`], but the caller goes through the store ([`ShardStore::entries`]), so it can
/// see how far this is.
///
/// # Errors
///
/// Those of the disk. There is no such file then.
pub fn save_entries<'a>(
    entries: impl IntoIterator<Item = (u32, &'a Entry)>,
    shard: u32,
    save_id: u64,
    dir: &Path,
    now: UnixMillis,
) -> io::Result<ShardManifestEntry> {
    let mut file = ShardFile::create(shard, save_id, dir, now)?;
    for (db, entry) in entries {
        file.put(db, entry)?;
    }
    file.finish()
}

/// The same as [`save_shard_to_dir`], for the thread that saves a shard while the shard goes on (#576). The
/// file has what was in the store when it was `frozen` ([`ShardStore::begin_save`]).
///
/// # Errors
///
/// Those of the disk. There is no such file then.
pub fn save_frozen_shard(
    frozen: Vec<FrozenSlot>,
    shard: u32,
    save_id: u64,
    dir: &Path,
    now: UnixMillis,
) -> io::Result<ShardManifestEntry> {
    let mut file = ShardFile::create(shard, save_id, dir, now)?;
    for table in frozen {
        for entry in table.entries() {
            file.put(table.db(), entry)?;
        }
        // From here on, the shard can change this table without a copy.
        drop(table);
    }
    file.finish()
}

/// Write what has `changed` in `shard` since the save before (#676), as the delta `delta_epoch` on top of the
/// full save `base_epoch`. `changed` has the database and the name of each such key, and `frozen` has what was
/// in the store when these were taken. A key that is not there, or that has expired by `now`, is one that a
/// start has to delete. Returns what the manifest has to say about the file.
///
/// # Errors
///
/// Those of the disk. There is no such file then.
pub fn save_frozen_delta(
    frozen: &[FrozenSlot],
    changed: &[(u32, Box<[u8]>)],
    shard: u32,
    (base_epoch, delta_epoch): (u64, u64),
    dir: &Path,
    now: UnixMillis,
) -> io::Result<DeltaManifestEntry> {
    let mut delta = DeltaManifestEntry {
        shard,
        file: delta_file_name(shard, base_epoch, delta_epoch),
        puts: 0,
        tombstones: 0,
        crc: 0,
        base_epoch,
        delta_epoch,
    };
    let mut out = Writer::create(dir, DataFile::Delta(&delta))?;
    // They come from a hash set. In order, the same changes always give the same file (ADR-0003).
    let mut changed: Vec<_> = changed.iter().collect();
    changed.sort_unstable();
    for (db, key) in changed {
        match FrozenSlot::find(frozen, *db, key) {
            Some(entry) if !entry.is_expired(now) => {
                out.put_change(*db, entry)?;
                delta.puts += 1;
            }
            _ => {
                out.put_gone(*db, key)?;
                delta.tombstones += 1;
            }
        }
    }
    delta.crc = out.finish()?;
    Ok(delta)
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a start loads. [`crate::check_snapshot`] has to look at the snapshot first.

use std::path::Path;

use ironcache_repl::RecordHead;
use ironcache_storage::{AccountingHook, EvictionHook, Keyspace as _, Store as _, UnixMillis};
use ironcache_store::ShardStore;

use crate::check::{Checked, FileProblem, Problem};
use crate::data::{self, Change, DataFile};
use crate::format::ShardManifestEntry;

/// What [`load_shard`] has done.
#[derive(Debug, Default)]
pub struct Loaded {
    /// How many keys the shard has now.
    pub keys: u64,
    /// The files that turned out to be of no use, although `snapshot` said otherwise.
    pub problems: Vec<Problem>,
}

/// Load the part of a `snapshot` that belongs to `shard` into its empty `store`: the keys for which `shard_of`
/// gives this number. That has to be what the router says, or nobody finds them. `dir` is where the files are.
/// Keys that have expired by `now` are left out.
///
/// A key can be in the file of any shard, for the snapshot may come from a server with another number of
/// shards, or with other keys on them. So a shard reads every file that has a key for it. If nothing has
/// changed, that is only the one that it has written itself.
///
/// Files with problems were left out by the check. It was only a moment ago, but if another one is damaged or
/// gone now, it is left out too: either all of a file gets loaded or nothing.
pub fn load_shard<E: EvictionHook, A: AccountingHook>(
    store: &mut ShardStore<E, A>,
    dir: &Path,
    snapshot: &Checked,
    shard: usize,
    now: UnixMillis,
    shard_of: impl Fn(&[u8]) -> usize,
) -> Loaded {
    let is_here = |key: &[u8]| shard_of(key) == shard;
    let mut files = snapshot.files_for(shard);
    let mut problems = Vec::new();
    while let Err((at, what)) = load_files(store, dir, &files, now, is_here) {
        store.flush_all();
        let bad = files.remove(at);
        problems.push(bad.problem(what));
        if let DataFile::Delta(bad) = bad {
            // The later ones for the same shard are only good on top of it.
            files.retain(|file| {
                let is_good = !matches!(file, DataFile::Delta(delta)
                    if delta.shard == bad.shard && delta.delta_epoch > bad.delta_epoch);
                if !is_good {
                    problems.push(file.problem(FileProblem::OutOfOrder));
                }
                is_good
            });
        }
    }
    Loaded {
        keys: store.len() as u64,
        problems,
    }
}

/// Load a single file of a full save into an empty `store`, with all its keys. Returns how many there are now,
/// or 0 if the file is damaged or missing.
pub fn load_shard_from_dir<E: EvictionHook, A: AccountingHook>(
    store: &mut ShardStore<E, A>,
    dir: &Path,
    entry: &ShardManifestEntry,
    now: UnixMillis,
) -> u64 {
    if load_files(store, dir, &[DataFile::Shard(entry)], now, |_| true).is_err() {
        store.flush_all();
    }
    store.len() as u64
}

/// Load `files` one after the other. If there is a problem with one of them, returns which one it is. Then it
/// is not known what is in the store.
fn load_files<E: EvictionHook, A: AccountingHook>(
    store: &mut ShardStore<E, A>,
    dir: &Path,
    files: &[DataFile<'_>],
    now: UnixMillis,
    is_here: impl Fn(&[u8]) -> bool,
) -> Result<(), (usize, FileProblem)> {
    let databases = store.databases();
    for (at, file) in files.iter().enumerate() {
        let is_delta = matches!(file, DataFile::Delta(_));
        let read = data::read(dir, *file, |db, change| {
            if db as usize >= databases {
                return;
            }
            match change {
                Change::Put(mut record) => {
                    let Some(head) = RecordHead::read(&mut record) else {
                        return;
                    };
                    if !is_here(&head.key) {
                        return;
                    }
                    if is_delta {
                        // What the key had before may be large, so it goes first.
                        store.delete(db, &head.key, now);
                    }
                    if head.expire_at.is_some_and(|deadline| now > deadline) {
                        return;
                    }
                    if let Some(object) = head.read_value(&mut record) {
                        store.insert_object(db, object);
                    }
                }
                Change::Gone(key) => {
                    if is_here(key) {
                        store.delete(db, key, now);
                    }
                }
            }
        });
        read.map_err(|what| (at, what))?;
    }
    Ok(())
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the new process saves while it gets the data. The old one does not end before all of it is in files, so
//! nothing is lost if the new one crashes a moment later.
//!
//! A shard writes everything into a first file as soon as it has it, while clients still use the old process. What
//! changes after that goes into small files of its own, like the ones that `snapshot-deltas` is about. So there is
//! hardly anything left to write when nobody can write to the server any more. Only if a whole database is emptied
//! or swapped meanwhile, the first file is written again.

use std::io;
use std::mem::take;
use std::sync::{Arc, Mutex};

use ironcache_persist::{
    DeltaManifestEntry, Origin, SaveMode, ShardManifestEntry, save_entries, save_frozen_delta,
};
use ironcache_storage::UnixMillis;
use ironcache_store::{BeginsWith, FollowerId};

use crate::persist::{PersistState, SaveGuard, lock};
use crate::serve::ShardStoreImpl;

/// So many keys have to be different from what is in the files before another file is worth it. The last file
/// has fewer.
const WORTH_A_FILE: usize = 1_000;

/// The first save of the new process.
#[derive(Debug)]
pub struct TakeoverSave {
    persist: Arc<PersistState>,
    save_id: u64,
    written: Mutex<Written>,
}

/// What the shards have written for it so far.
#[derive(Debug, Default)]
struct Written {
    full: Vec<ShardManifestEntry>,
    changes: Vec<DeltaManifestEntry>,
    /// As long as this is here, no other save can run.
    latch: Option<SaveGuard>,
}

impl TakeoverSave {
    /// Begin it. The snapshot in the data dir stays what it is until [`Self::commit`].
    ///
    /// # Errors
    ///
    /// The data dir cannot be used.
    pub fn begin(persist: &Arc<PersistState>) -> Result<Self, String> {
        let latch = persist.try_begin_save();
        if latch.is_none() {
            return Err("another save is running".to_owned());
        }
        let mut snapshots = persist.snapshots();
        let plan = snapshots
            .begin(false)
            .map_err(|e| format!("cannot save to {}: {e}", persist.dir.display()))?;
        persist.count_set_aside(&snapshots);
        let SaveMode::Base { save_id } = plan.mode else {
            return Err("a full save was expected".to_owned());
        };
        Ok(TakeoverSave {
            persist: Arc::clone(persist),
            save_id,
            written: Mutex::new(Written {
                latch,
                ..Written::default()
            }),
        })
    }

    /// The part of it that `shard` has to write.
    #[must_use]
    pub fn of_shard(&self, shard: u32) -> ShardSave<'_> {
        ShardSave {
            save: self,
            shard,
            follower: None,
            files: 0,
        }
    }

    /// Everything is in the files: make them the snapshot. `now` is the time that they are from.
    ///
    /// A failure is logged, and counts as a failed save. It is no reason to give up: the old process does not
    /// take writes any more, and there is another save soon.
    pub fn commit(&self, now: UnixMillis) {
        let (full, changes) = {
            let mut written = lock(&self.written);
            let written = &mut *written;
            (take(&mut written.full), take(&mut written.changes))
        };
        let persist = &self.persist;
        let save_unix_secs = now.0 / 1_000;
        // A node that has replicas cannot be upgraded like this.
        let origin = Origin::default();
        let replaced =
            (persist.snapshots()).replace(self.save_id, save_unix_secs, origin, full, changes);
        if let Err(e) = replaced {
            persist.record_save_failed(&format!(
                "cannot save what the old process has handed over: {e}"
            ));
            // So there is something to save, and the next save does not wait for its usual turn.
            persist.note_write();
            persist.stats.schedule_save(true);
        } else {
            // Nobody could write anything yet.
            persist.record_committed(save_unix_secs, persist.dirty());
        }
    }

    /// Delete the files that no snapshot needs any more, and then let other saves run. Only after
    /// [`Self::commit`]. It can take a while, so it has to wait until clients are served again.
    pub fn end(&self) {
        let latch = lock(&self.written).latch.take();
        self.persist.snapshots().remove_leftovers();
        drop(latch);
    }
}

/// The files that one shard writes for a [`TakeoverSave`].
#[derive(Debug)]
pub struct ShardSave<'a> {
    save: &'a TakeoverSave,
    shard: u32,
    /// This knows what is not in the files yet, as soon as there is a file with everything.
    follower: Option<FollowerId>,
    /// How many were written.
    files: u64,
}

impl ShardSave<'_> {
    /// Save what is in `store` and in none of the files yet. If that is only a little, it waits until this is
    /// called for the last time (`is_last`). Everything in it goes by `still_at_it` when all of it is written.
    ///
    /// # Errors
    ///
    /// The disk is the problem.
    pub fn save(
        &mut self,
        store: &mut ShardStoreImpl,
        is_last: bool,
        now: UnixMillis,
        mut still_at_it: impl FnMut(),
    ) -> Result<(), String> {
        let TakeoverSave {
            persist,
            save_id,
            written,
        } = self.save;
        let dir = &persist.dir;
        let failed = |e: io::Error| format!("cannot save to {}: {e}", dir.display());
        let changed = self
            .follower
            .and_then(|id| Some((id, store.changed_keys(id)?)));
        if let Some((id, count)) = changed {
            if count < if is_last { 1 } else { WORTH_A_FILE } {
                return Ok(());
            }
            let news = store.take_news(id);
            let changed = news.map(|news| news.changed).unwrap_or_default();
            let epochs = (*save_id, self.files);
            let frozen = store.freeze();
            let file = save_frozen_delta(&frozen, &changed, self.shard, epochs, dir, now);
            drop(frozen);
            store.settle();
            lock(written).changes.push(file.map_err(failed)?);
        } else {
            // It takes the place of the one before, if there is one.
            let entries = store.entries().inspect(|_| still_at_it());
            let file = save_entries(entries, self.shard, *save_id, dir, now).map_err(failed)?;
            let mut written = lock(written);
            written.full.retain(|file| file.shard != self.shard);
            written.changes.retain(|file| file.shard != self.shard);
            written.full.push(file);
            if let Some(id) = self.follower.take() {
                store.unfollow(id);
            }
            self.follower = Some(store.follow(BeginsWith::Everything));
        }
        self.files += 1;
        Ok(())
    }

    /// This was all that `store` had to save.
    pub fn end(self, store: &mut ShardStoreImpl) {
        if let Some(id) = self.follower {
            store.unfollow(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::fresh_shard_store;
    use ironcache_persist::{check_snapshot, load_shard, read_manifest, write_manifest};
    use ironcache_storage::{ExpireWrite, Keyspace as _, NewValue, Store as _};
    use std::path::{Path, PathBuf};

    const NOW: UnixMillis = UnixMillis(5_000);

    /// A data dir with the snapshot 6 of the old process, which has no keys.
    fn data_dir(name: &str) -> PathBuf {
        let name = format!("ic-takeover-save-{name}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        write_manifest(&dir, 6, 1, Vec::new()).unwrap();
        dir
    }

    fn store() -> ShardStoreImpl {
        fresh_shard_store(2, "noeviction")
    }

    fn set(store: &mut ShardStoreImpl, key: &str, value: &str) {
        let value = NewValue::Bytes(value.as_bytes());
        store.upsert(1, key.as_bytes(), value, ExpireWrite::Clear, NOW);
    }

    /// What a start finds in `dir`, where the keys of shard 1 begin with a `1`.
    fn loaded(dir: &Path, shard: usize) -> Vec<(String, String)> {
        let shard_of = |key: &[u8]| usize::from(key[0] == b'1');
        let checked = check_snapshot(dir, 2, shard_of);
        assert_eq!(checked.problems, []);
        let mut store = store();
        let loaded = load_shard(&mut store, dir, &checked, shard, NOW, shard_of);
        assert_eq!(loaded.problems, []);
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        let mut keys: Vec<_> = store
            .entries()
            .map(|(db, entry)| {
                assert_eq!(db, 1);
                (text(entry.key()), text(entry.str_value_bytes()))
            })
            .collect();
        keys.sort();
        keys
    }

    #[test]
    fn a_start_finds_everything_from_all_the_files() {
        let dir = data_dir("all");
        let persist = Arc::new(PersistState::in_dir(dir.clone()));
        let save = TakeoverSave::begin(&persist).unwrap();
        assert!(persist.try_begin_save().is_none(), "no other save now");
        let files = || std::fs::read_dir(&dir).unwrap().count() - 1;

        let (mut zero, mut one) = (store(), store());
        let (mut of_zero, mut of_one) = (save.of_shard(0), save.of_shard(1));
        set(&mut zero, "0-same", "a");
        set(&mut zero, "0-changed", "a");
        set(&mut zero, "0-gone", "a");
        let mut seen = 0;
        of_zero.save(&mut zero, false, NOW, || seen += 1).unwrap();
        assert_eq!((seen, files()), (3, 1));
        of_one.save(&mut one, false, NOW, || ()).unwrap();
        assert_eq!(files(), 2, "there may be more later");

        set(&mut zero, "0-changed", "b");
        zero.delete(1, b"0-gone", NOW);
        of_zero.save(&mut zero, false, NOW, || ()).unwrap();
        assert_eq!(files(), 2, "not worth a file");
        for i in 0..WORTH_A_FILE {
            set(&mut one, &format!("1-{i}"), "a");
        }
        of_one.save(&mut one, false, NOW, || ()).unwrap();
        assert_eq!(files(), 3);
        set(&mut one, "1-7", "b");
        assert_eq!(read_manifest(&dir).unwrap().save_id, 6);

        of_zero.save(&mut zero, true, NOW, || ()).unwrap();
        of_one.save(&mut one, true, NOW, || ()).unwrap();
        assert_eq!(files(), 5);
        save.commit(NOW);
        assert_eq!(read_manifest(&dir).unwrap().save_id, 7);
        assert_eq!((persist.last_save(), persist.dirty()), (5, 0));
        assert!(persist.try_begin_save().is_none(), "it still cleans up");
        save.end();
        assert!(persist.try_begin_save().is_some(), "this one is over");
        assert_eq!(files(), 5, "all of them are needed");

        let pair = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        let expected = [pair("0-changed", "b"), pair("0-same", "a")];
        assert_eq!(loaded(&dir, 0), expected);
        let keys = loaded(&dir, 1);
        assert_eq!(keys.len(), WORTH_A_FILE);
        assert!(keys.contains(&pair("1-7", "b")) && keys.contains(&pair("1-8", "a")));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn after_a_flush_everything_is_written_again() {
        let dir = data_dir("flush");
        let persist = Arc::new(PersistState::in_dir(dir.clone()));
        let save = TakeoverSave::begin(&persist).unwrap();
        let mut files = save.of_shard(0);
        let mut store = store();
        set(&mut store, "0-before", "a");
        files.save(&mut store, false, NOW, || ()).unwrap();
        set(&mut store, "0-before", "b");
        files.save(&mut store, true, NOW, || ()).unwrap();
        let written = || {
            let written = lock(&save.written);
            (written.full.len(), written.changes.len())
        };
        assert_eq!(written(), (1, 1));

        store.flush_db(1);
        set(&mut store, "0-after", "a");
        files.save(&mut store, false, NOW, || ()).unwrap();
        assert_eq!(written(), (1, 0));
        set(&mut store, "0-last", "a");
        files.save(&mut store, true, NOW, || ()).unwrap();
        assert_eq!(written(), (1, 1));
        files.end(&mut store);
        assert_eq!(store.followers(), 0);

        save.commit(NOW);
        save.end();
        let pair = |key: &str| (key.to_owned(), "a".to_owned());
        assert_eq!(loaded(&dir, 0), [pair("0-after"), pair("0-last")]);
        let manifest_and_files = std::fs::read_dir(&dir).unwrap().count();
        assert_eq!(manifest_and_files, 3, "the first delta is gone");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn without_all_the_files_the_snapshot_stays_what_it_was() {
        let dir = data_dir("gone");
        let persist = Arc::new(PersistState::in_dir(dir.clone()));
        let save = TakeoverSave::begin(&persist).unwrap();
        let mut full = store();
        set(&mut full, "0-key", "a");
        save.of_shard(0).save(&mut full, true, NOW, || ()).unwrap();
        save.of_shard(1).save(&mut full, true, NOW, || ()).unwrap();
        std::fs::remove_file(dir.join("dump-shard-1-7.icss")).unwrap();
        save.commit(NOW);
        assert_eq!(read_manifest(&dir).unwrap().save_id, 6);
        assert!(!persist.stats.last_bgsave_ok());
        assert!(persist.dirty() > 0 && persist.stats.save_scheduled());
        save.end();
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1, "cleaned up");
        assert!(persist.try_begin_save().is_some(), "the next one can run");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_disk_that_does_not_work_is_an_error() {
        let dir = data_dir("broken");
        let persist = Arc::new(PersistState::in_dir(dir.clone()));
        let save = TakeoverSave::begin(&persist).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        let error = save.of_shard(0).save(&mut store(), false, NOW, || ());
        assert!(error.unwrap_err().contains("cannot save to"));

        // A file where the folder should be.
        std::fs::write(&dir, b"x").unwrap();
        let persist = Arc::new(PersistState::in_dir(dir.clone()));
        let error = TakeoverSave::begin(&persist).unwrap_err();
        assert!(error.contains("cannot save to"));
        assert!(
            persist.try_begin_save().is_some(),
            "the latch is free again"
        );
        std::fs::remove_file(&dir).ok();
    }
}

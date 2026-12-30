// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which snapshot a start loads, and what happens if not all of it can be loaded.
//!
//! Before any shard loads its keys, the server reads every file of the snapshot
//! ([`ironcache_persist::check_snapshot`]). If something in it is damaged, missing or too new, the server
//! logs that, shows it in INFO and in the metrics, keeps the snapshot in a folder that no save touches, and
//! starts with the rest.
//!
//! `/readyz` does not fail for it. A server that gets no traffic does not get its data back either, and it
//! would turn the loss of a part into the loss of all of it.

use std::path::{Path, PathBuf};

use ironcache_config::Config;
use ironcache_persist::{Checked, Problem, SnapshotDir};
use ironcache_runtime::folder_lock::is_our_folder;
use ironcache_server::Layout;
use ironcache_storage::UnixMillis;

/// Where the builds from 2026.0709.4 to 2026.0921.1 leave the data for the next server when their own `ironcache
/// upgrade` replaces them. This version only reads it. The name is the same for all servers on a machine, so one could
/// load the data of another.
pub(crate) const LEFT_BY_OLDER_BUILDS: &str = "/dev/shm/ironcache-handoff";

/// How many seconds such an upgrade takes at most, from that snapshot to the start of the next server.
const LONGEST_UPGRADE: u64 = 600;

/// `folder`, if there is a snapshot in it that the server before this one has just left for this start.
pub(crate) fn left_for_this_start(folder: &Path, now: UnixMillis) -> Option<PathBuf> {
    folder.symlink_metadata().ok()?;
    // Everybody can put something there, so nobody looks into it before that is clear.
    let why = if is_our_folder(folder) {
        let saved_at = ironcache_persist::read_manifest(folder)?.save_unix_secs;
        if saved_at.abs_diff(now.0 / 1000) <= LONGEST_UPGRADE {
            return Some(folder.to_path_buf());
        }
        "it is too old to be sure that it is that of this server"
    } else {
        "it is not a folder of the user of this server"
    };
    tracing::warn!(
        folder = %folder.display(),
        "ironcache: an older version has left a snapshot here for an upgrade. It is not loaded: {why}. It takes up \
         memory, so delete it if nobody needs it"
    );
    None
}

/// The snapshot that a start loads.
#[derive(Debug, Default)]
pub struct BootSnapshot {
    /// Where it is.
    pub dir: PathBuf,
    /// What is in there.
    pub snapshot: Checked,
    /// What an older build has left for this start ([`left_for_this_start`]), if it is not needed any more once this
    /// process has saved.
    pub delete_after_save: Option<PathBuf>,
    /// What cannot be loaded, here or in the snapshot that was not chosen.
    pub problems: Vec<Problem>,
}

impl BootSnapshot {
    /// Choose between the snapshot in the data dir and the one in `staging`, if there is one
    /// ([`left_for_this_start`]). The newer one wins, unless it is damaged and the other one is whole or has
    /// more keys. What is damaged is set aside. The keys go to the shards where `layout` has them.
    ///
    /// # Errors
    ///
    /// There is a snapshot, but nothing of it can be loaded, and `refuse_empty_start_on_version_mismatch`
    /// is set. Nothing has happened to the files.
    pub fn choose(
        config: &Config,
        layout: Layout,
        snapshots: &mut SnapshotDir,
        staging: Option<PathBuf>,
    ) -> anyhow::Result<Self> {
        let shard_of = |key: &[u8]| layout.shard_of(key);
        let data_dir = snapshots.path().to_path_buf();
        for folder in snapshots.set_aside() {
            tracing::warn!(
                folder = %folder.display(),
                "ironcache: a damaged snapshot from an earlier start is still kept here; delete the \
                 folder when you do not need it any more"
            );
        }

        let staging = staging.filter(|staging| is_newer(staging, &data_dir));
        let mut staged = Checked::default();
        if let Some(staging) = &staging {
            staged = ironcache_persist::check_snapshot(staging, config.databases, shard_of);
            staged.log(staging);
            if staged.problems.is_empty() {
                return Ok(BootSnapshot {
                    dir: staging.clone(),
                    snapshot: staged,
                    delete_after_save: Some(staging.clone()),
                    problems: Vec::new(),
                });
            }
        }
        let durable = snapshots.check(config.databases, shard_of);
        let problem = durable.problems.first().or(staged.problems.first());
        if let (0, Some(problem)) = (durable.usable + staged.usable, problem) {
            anyhow::ensure!(
                !config.refuse_empty_start_on_version_mismatch,
                "refusing to boot: nothing of the snapshot in {} can be loaded ({problem}), and \
                 refuse_empty_start_on_version_mismatch is set (fail closed rather than start with an \
                 empty keyspace)",
                data_dir.display()
            );
        }

        if let Err(error) = snapshots.set_aside_if_damaged() {
            tracing::error!(%error, "ironcache: until that works, no save replaces the snapshot");
        }
        let durable_is_better =
            durable.usable > staged.usable || (durable.usable > 0 && durable.problems.is_empty());
        let mut problems = staged.problems.clone();
        let is_kept = |staging: &PathBuf| keep_damaged_handoff(staging, &data_dir, &problems);
        let delete_after_save = staging.clone().filter(is_kept);
        problems.extend(durable.problems.iter().cloned());
        let (dir, snapshot) = match staging {
            Some(staging) if !durable_is_better => (staging, staged),
            _ => (data_dir, durable),
        };
        Ok(BootSnapshot {
            dir,
            snapshot,
            delete_after_save,
            problems,
        })
    }

    /// Tell the operator what the server begins with. If its volume is not mounted, it looks like one that is new.
    pub(crate) fn log(&self) {
        let dir = self.dir.display();
        if self.snapshot.manifest.is_some() {
            tracing::info!(
                %dir,
                keys = self.snapshot.usable,
                "ironcache: loading the snapshot; whoever connects waits until that is done"
            );
        } else if self.problems.is_empty() {
            tracing::info!(%dir, "ironcache: there is no snapshot here, so this server starts empty");
        }
    }
}

/// Whether the snapshot in `staging` is at least as new as the one in the data dir. An older one is left over
/// from an upgrade that was given up.
fn is_newer(staging: &Path, data_dir: &Path) -> bool {
    let saved_at = |dir: &Path| ironcache_persist::read_manifest(dir).map(|m| m.save_unix_secs);
    match (saved_at(staging), saved_at(data_dir)) {
        (Some(staged), Some(durable)) => staged >= durable,
        (staged, _) => staged.is_some(),
    }
}

/// Keep a damaged handoff in the data dir, for the staging dir is in memory. Returns whether it is safe.
fn keep_damaged_handoff(staging: &Path, data_dir: &Path, problems: &[Problem]) -> bool {
    match ironcache_persist::set_aside(staging, data_dir, problems) {
        Ok(folder) => {
            tracing::error!(
                folder = %folder.display(),
                "ironcache: the damaged handoff snapshot is kept here, where no save touches it"
            );
            true
        }
        Err(error) => {
            tracing::error!(
                %error,
                staging = %staging.display(),
                "ironcache: cannot keep the damaged handoff snapshot in the data dir; it stays where it is"
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_storage::{CountingAccounting, NullEviction, UnixMillis};
    use ironcache_store::{KvObj, ShardStore};

    /// When a snapshot was saved, and what has happened to it since.
    #[derive(Debug, Clone, Copy)]
    enum State {
        Whole(u64),
        /// One of its two keys is lost.
        Damaged(u64),
        /// Both are.
        Useless(u64),
        BadManifest,
    }
    use State::{BadManifest, Damaged, Useless, Whole};

    /// Two empty directories, for the data and for a handoff.
    fn dirs(test: &str) -> (PathBuf, PathBuf) {
        let base = std::env::temp_dir().join(format!("ic-boot-{test}-{}", std::process::id()));
        std::fs::remove_dir_all(&base).ok();
        let dirs = (base.join("data"), base.join("staging"));
        std::fs::create_dir_all(&dirs.0).unwrap();
        std::fs::create_dir_all(&dirs.1).unwrap();
        dirs
    }

    /// Write a snapshot of two shards with one key each.
    fn write(dir: &Path, state: State) {
        let (saved_at, damaged) = match state {
            Whole(at) => (at, 0),
            Damaged(at) => (at, 1),
            Useless(at) => (at, 2),
            BadManifest => {
                std::fs::write(dir.join("dump.manifest"), b"not a manifest").unwrap();
                return;
            }
        };
        let mut entries = Vec::new();
        for shard in 0..2 {
            let mut store: ShardStore<NullEviction, CountingAccounting> = ShardStore::new(1);
            store.insert_object(0, KvObj::from_bytes(b"key", b"value", None));
            let entry =
                ironcache_persist::save_shard_to_dir(&store, shard, 1, dir, UnixMillis(0)).unwrap();
            if shard < damaged {
                std::fs::write(dir.join(&entry.file), b"").unwrap();
            }
            entries.push(entry);
        }
        ironcache_persist::write_manifest(dir, 1, saved_at, entries).unwrap();
    }

    fn choose(config: &Config, data: &Path, staging: &Path) -> anyhow::Result<BootSnapshot> {
        BootSnapshot::choose(
            config,
            Layout::ranges(1),
            &mut SnapshotDir::open(data),
            Some(staging.to_path_buf()),
        )
    }

    #[test]
    fn the_log_says_what_the_server_begins_with() {
        for (state, says) in [
            (
                None,
                "there is no snapshot here, so this server starts empty",
            ),
            (
                Some(Whole(5)),
                "loading the snapshot; whoever connects waits until that is done",
            ),
            (
                Some(Damaged(5)),
                "loading the snapshot; whoever connects waits until that is done",
            ),
        ] {
            let (data, staging) = dirs("log");
            if let Some(state) = state {
                write(&data, state);
            }
            let boot = choose(&Config::default(), &data, &staging).unwrap();
            let ((), log) = crate::test_log::log_of(|| boot.log());
            assert!(log.contains(says), "{state:?}: {log}");
            assert!(
                log.contains(&format!("dir={}", data.display())),
                "{state:?}: {log}"
            );
            let keys = state.map(|state| if matches!(state, Damaged(_)) { 1 } else { 2 });
            assert_eq!(log.contains("keys="), keys.is_some(), "{state:?}: {log}");
            if let Some(keys) = keys {
                assert!(log.contains(&format!("keys={keys}")), "{state:?}: {log}");
            }
        }
        // This is no new server. The log has said already what is wrong.
        let (data, staging) = dirs("log");
        write(&data, BadManifest);
        let boot = choose(&Config::default(), &data, &staging).unwrap();
        let ((), log) = crate::test_log::log_of(|| boot.log());
        assert_eq!(log, "");
    }

    #[test]
    fn the_newer_snapshot_is_loaded_unless_it_is_worse() {
        // What is in the data dir and in the staging dir. Then whether the handoff is loaded, whether it is
        // deleted in the end, how many problems there are, and how many snapshots are set aside.
        let cases = [
            (None, None, false, false, 0, 0),
            (Some(Whole(5)), None, false, false, 0, 0),
            (Some(Damaged(5)), None, false, false, 1, 1),
            (Some(BadManifest), None, false, false, 1, 1),
            (None, Some(Whole(5)), true, true, 0, 0),
            (Some(Whole(5)), Some(Whole(5)), true, true, 0, 0),
            (Some(Damaged(5)), Some(Whole(5)), true, true, 0, 0),
            (None, Some(Damaged(5)), true, true, 1, 1),
            (Some(Whole(5)), Some(Damaged(5)), false, true, 1, 1),
            (Some(Damaged(5)), Some(Damaged(5)), true, true, 2, 2),
            (Some(Damaged(5)), Some(Useless(5)), false, true, 3, 2),
            (Some(BadManifest), Some(Damaged(5)), true, true, 2, 2),
            // The handoff is from an upgrade that was given up.
            (Some(Whole(6)), Some(Whole(5)), false, false, 0, 0),
            (Some(Whole(6)), Some(Damaged(5)), false, false, 0, 0),
            (Some(Whole(6)), Some(BadManifest), false, false, 0, 0),
        ];
        for (durable, handoff, is_loaded, is_deleted, problems, set_aside) in cases {
            let case = format!("{durable:?}, {handoff:?}");
            let (data, staging) = dirs("choose");
            for (dir, state) in [(&data, durable), (&staging, handoff)] {
                if let Some(state) = state {
                    write(dir, state);
                }
            }
            let boot = choose(&Config::default(), &data, &staging).unwrap();
            assert_eq!(
                boot.dir,
                if is_loaded { &staging } else { &data }.clone(),
                "{case}"
            );
            assert_eq!(
                boot.delete_after_save,
                is_deleted.then_some(staging),
                "{case}"
            );
            assert_eq!(boot.problems.len(), problems, "{case}");
            let folders = SnapshotDir::open(&data).set_aside();
            assert_eq!(folders.len(), set_aside, "{case}");
            // It is what a shard gets from there.
            let mut store: ShardStore<NullEviction, CountingAccounting> = ShardStore::new(1);
            let (dir, snapshot) = (&boot.dir, &boot.snapshot);
            let loaded =
                ironcache_persist::load_shard(&mut store, dir, snapshot, 0, UnixMillis(0), |_| 0);
            assert_eq!(loaded.problems, [], "{case}");
            let is_there = [durable, handoff][usize::from(is_loaded)];
            let has_key = matches!(is_there, Some(Whole(_) | Damaged(_)));
            assert_eq!(loaded.keys, u64::from(has_key), "{case}");
        }
    }

    #[test]
    fn a_handoff_is_only_for_the_start_right_after_it() {
        let (_, staging) = dirs("for-us");
        let is_for = |second: u64| {
            let now = UnixMillis(second * 1000);
            left_for_this_start(&staging, now).is_some()
        };
        assert!(!is_for(1000), "there is nothing in it");
        write(&staging, Whole(1000));
        let seconds = [399, 400, 1000, 1600, 1601];
        assert_eq!(seconds.map(is_for), [false, true, true, true, false]);
        // Somebody else may have put this one there.
        let link = staging.with_file_name("link");
        std::os::unix::fs::symlink(&staging, &link).unwrap();
        assert_eq!(left_for_this_start(&link, UnixMillis(1_000_000)), None);
        let nothing = staging.with_file_name("nothing");
        assert_eq!(left_for_this_start(&nothing, UnixMillis(1_000_000)), None);
    }

    #[test]
    fn a_handoff_that_cannot_be_kept_is_not_deleted() {
        let (data, staging) = dirs("no-room");
        write(&staging, Damaged(5));
        // The data dir is not a directory.
        std::fs::remove_dir(&data).unwrap();
        std::fs::write(&data, b"").unwrap();
        let boot = choose(&Config::default(), &data, &staging).unwrap();
        assert_eq!((boot.dir, boot.delete_after_save), (staging, None));
    }

    #[test]
    fn a_server_can_refuse_to_start_empty() {
        let config = Config {
            refuse_empty_start_on_version_mismatch: true,
            ..Config::default()
        };
        let cases = [
            (None, None, true),
            (Some(Whole(5)), None, true),
            (Some(Damaged(5)), None, true),
            (Some(Useless(5)), None, false),
            (Some(BadManifest), None, false),
            (Some(BadManifest), Some(Whole(5)), true),
            (Some(BadManifest), Some(Damaged(5)), true),
            (Some(BadManifest), Some(Useless(5)), false),
            (None, Some(Useless(5)), false),
        ];
        for (durable, handoff, starts) in cases {
            let (data, staging) = dirs("refuse");
            for (dir, state) in [(&data, durable), (&staging, handoff)] {
                if let Some(state) = state {
                    write(dir, state);
                }
            }
            let boot = choose(&config, &data, &staging);
            assert_eq!(boot.is_ok(), starts, "{durable:?}, {handoff:?}");
            if let Err(error) = boot {
                assert!(
                    error.to_string().starts_with("refusing to boot: "),
                    "{error}"
                );
                assert!(SnapshotDir::open(&data).set_aside().is_empty());
            }
        }
    }
}

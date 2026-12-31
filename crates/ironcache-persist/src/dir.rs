// SPDX-License-Identifier: MIT OR Apache-2.0
//! The directory with the snapshot of a server, and what a save does there besides writing the data of
//! the shards: it finds file names that are free, makes the new files the snapshot, and deletes those
//! that they replace. A snapshot that cannot be loaded as a whole is set aside first ([`crate::check`]).

use std::collections::HashSet;
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

use crate::check::{self, Checked, Problem};
use crate::data::DataFile;
use crate::format::{self, DeltaManifestEntry, Manifest, Origin, ShardManifestEntry};
use crate::{MAX_DELTAS_PER_BASE, SaveMode, decide_snapshot_mode};

/// A directory with a snapshot, as the server knows it that saves there.
///
/// A save calls [`Self::begin`], lets every shard write its file, and then calls [`Self::commit`]. If it
/// fails, [`Self::remove_leftovers`] deletes what it has written. Only one save may run at a time.
#[derive(Debug)]
pub struct SnapshotDir {
    path: PathBuf,
    /// The manifest as we last read or wrote it. `None` if there was none.
    manifest: Option<Vec<u8>>,
    /// The id of the last full save that we have begun.
    last_id: u64,
    /// Why the snapshot has to be set aside before it may be replaced.
    problems: Vec<Problem>,
}

/// What [`SnapshotDir::begin`] has decided.
#[derive(Debug)]
pub struct SavePlan {
    /// What every shard has to write.
    pub mode: SaveMode,
    /// The snapshot that a delta adds to.
    pub prior: Option<Manifest>,
}

/// What a snapshot looks like from the outside. Nobody has to read all of its files to find out that it is still the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fingerprint {
    manifest: Vec<u8>,
    files: Vec<FileMark>,
}

/// A file changes at least one of these if somebody writes to it, or puts another one in its place.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileMark {
    inode: u64,
    length: u64,
    /// When it was written last: seconds, and nanoseconds.
    written: (i64, i64),
}

impl SnapshotDir {
    /// The snapshot directory `path`, which does not have to exist yet.
    #[must_use]
    pub fn open(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        SnapshotDir {
            manifest: read_manifest_bytes(&path).unwrap_or(None),
            path,
            last_id: 0,
            problems: Vec::new(),
        }
    }

    /// Read every file of the snapshot ([`check::check_snapshot`]), and log what cannot be loaded.
    pub fn check(&mut self, databases: u32, shard_of: impl Fn(&[u8]) -> usize + Sync) -> Checked {
        let checked = check::check_snapshot(&self.path, databases, shard_of);
        checked.log(&self.path);
        self.problems.clone_from(&checked.problems);
        checked
    }

    /// The snapshot has a problem that [`Self::check`] did not find.
    pub fn add_problem(&mut self, problem: Problem) {
        if !self.problems.contains(&problem) {
            self.problems.push(problem);
        }
    }

    /// If there is a problem with the snapshot, keep the files in a folder of their own
    /// ([`check::set_aside`]). Every save does this first if it has not been done before.
    ///
    /// # Errors
    ///
    /// The files are not safe there. Nothing has happened to them.
    pub fn set_aside_if_damaged(&mut self) -> io::Result<()> {
        if self.problems.is_empty() {
            return Ok(());
        }
        let folder = check::set_aside(&self.path, &self.path, &self.problems).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("cannot set the damaged snapshot aside: {e}"),
            )
        })?;
        tracing::error!(
            folder = %folder.display(),
            "ironcache: the damaged snapshot is kept here, where no save touches it"
        );
        self.problems.clear();
        Ok(())
    }

    /// The folders with damaged snapshots that are kept in this directory.
    #[must_use]
    pub fn set_aside(&self) -> Vec<PathBuf> {
        check::snapshots_set_aside(&self.path)
    }

    /// Where it is.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Another process has saved our data here, or has tried to, and is gone now. Go on with the snapshot that
    /// there is, and delete what it has left behind.
    ///
    /// # Errors
    ///
    /// The manifest cannot be read. The next save takes the snapshot for that of another server.
    pub fn take_back(&mut self) -> io::Result<()> {
        self.manifest = read_manifest_bytes(&self.path)?;
        self.remove_leftovers();
        Ok(())
    }

    /// Prepare the next save. It adds a delta if `deltas` allows that and there is something to add to.
    ///
    /// # Errors
    ///
    /// The directory cannot be used, or it has a damaged snapshot that cannot be set aside.
    pub fn begin(&mut self, deltas: bool) -> io::Result<SavePlan> {
        std::fs::create_dir_all(&self.path)?;
        let start_over = match check::open_manifest(&self.path) {
            Ok(manifest) => manifest.is_none(),
            // It may still be a good one, and there may be another time when it can be read.
            Err(problem @ Problem::UnreadableManifest(_)) => return Err(io::Error::other(problem)),
            Err(problem) => {
                if self.problems.is_empty() {
                    self.problems.push(problem);
                }
                true
            }
        };
        self.set_aside_if_damaged()?;
        if start_over {
            // This way, files without a manifest always mean that it was lost, and never that the very
            // first save was interrupted.
            self.write_manifest(&Manifest::new(0, 0, Vec::new(), Vec::new()))?;
        }
        let ours = read_manifest_bytes(&self.path)? == self.manifest;
        let mut prior = None;
        if ours {
            // A full disk may be the reason why the last save has not come to its end.
            self.remove_leftovers();
            prior = self.manifest.as_deref().and_then(Manifest::decode);
        }
        let mode =
            decide_snapshot_mode(prior.as_ref(), deltas, MAX_DELTAS_PER_BASE, self.next_id());
        if let SaveMode::Base { save_id } = mode {
            self.last_id = save_id;
        }
        Ok(SavePlan { mode, prior })
    }

    /// The id for a full save: higher than all that are or were in use here, so that no file is there yet
    /// under a name with that id.
    fn next_id(&self) -> u64 {
        let in_manifest = self.manifest.as_deref().and_then(Manifest::decode);
        let in_names = std::fs::read_dir(&self.path)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|entry| format::save_id_in_name(entry.file_name().to_str()?));
        in_names
            .chain(in_manifest.map(|manifest| manifest.save_id))
            .fold(self.last_id, u64::max)
            .saturating_add(1)
    }

    /// Make the files in `entries` and `deltas` the snapshot, and then delete those that it replaces. `origin`:
    /// what the data in there is.
    ///
    /// # Errors
    ///
    /// Those of [`Self::replace`].
    pub fn commit(
        &mut self,
        save_id: u64,
        save_unix_secs: u64,
        origin: Origin,
        entries: Vec<ShardManifestEntry>,
        deltas: Vec<DeltaManifestEntry>,
    ) -> io::Result<()> {
        self.replace(save_id, save_unix_secs, origin, entries, deltas)?;
        self.remove_leftovers();
        Ok(())
    }

    /// Make the files in `entries` and `deltas` the snapshot. To delete those that it replaces can take a
    /// while, so whoever is in a hurry calls [`Self::remove_leftovers`] later.
    ///
    /// # Errors
    ///
    /// The snapshot is still the one from before. Only if the disk failed in the very last step, it may
    /// be either of the two after a crash, and the files of both stay.
    pub fn replace(
        &mut self,
        save_id: u64,
        save_unix_secs: u64,
        origin: Origin,
        entries: Vec<ShardManifestEntry>,
        deltas: Vec<DeltaManifestEntry>,
    ) -> io::Result<()> {
        let manifest = Manifest::new(save_id, save_unix_secs, entries, deltas).with_origin(origin);
        let mut names = manifest.files().map(DataFile::name);
        if let Some(file) = names.find(|name| !self.path.join(name).exists()) {
            return Err(io::Error::other(format!(
                "{file} is gone, does another server use the same directory?"
            )));
        }
        let found = read_manifest_bytes(&self.path)?;
        if found.is_some() && found != self.manifest {
            tracing::warn!(
                dir = %self.path.display(),
                "ironcache: another server has saved to this directory; its snapshot is replaced by ours"
            );
        }
        self.write_manifest(&manifest)
    }

    fn write_manifest(&mut self, manifest: &Manifest) -> io::Result<()> {
        let bytes = manifest.encode();
        let written = format::write_file_atomic(&format::manifest_path(&self.path), &bytes);
        // It can be there although it has failed, if the disk has not confirmed the new name.
        if written.is_ok()
            || read_manifest_bytes(&self.path).is_ok_and(|m| m.as_ref() == Some(&bytes))
        {
            self.manifest = Some(bytes);
        }
        written
    }

    /// What the snapshot looks like that is here now.
    ///
    /// # Errors
    ///
    /// There is none, or one of its files is missing.
    pub fn fingerprint(&self) -> io::Result<Fingerprint> {
        let manifest = read_manifest_bytes(&self.path)?.unwrap_or_default();
        let named = Manifest::decode(&manifest).ok_or(io::ErrorKind::InvalidData)?;
        let files = named.files().map(|file| {
            let file = std::fs::metadata(self.path.join(file.name()))?;
            Ok(FileMark {
                inode: file.ino(),
                length: file.size(),
                written: (file.mtime(), file.mtime_nsec()),
            })
        });
        let files = files.collect::<io::Result<_>>()?;
        Ok(Fingerprint { manifest, files })
    }

    /// Delete every file that a save has written and that the manifest does not name: those of the
    /// snapshot before, and what a save has left behind that has failed or was interrupted. Other files
    /// stay ([`format::save_id_in_name`]).
    ///
    /// A failure is only logged. It does no harm to the snapshot, and the next save tries again.
    pub fn remove_leftovers(&self) {
        match self.try_remove_leftovers() {
            Ok(0) => {}
            Ok(removed) => tracing::debug!(
                dir = %self.path.display(),
                removed,
                "ironcache: deleted the files of older snapshots"
            ),
            Err(e) => tracing::warn!(
                dir = %self.path.display(),
                error = %e,
                "ironcache: cannot delete the files of older snapshots; they take up space until a \
                 later save can"
            ),
        }
    }

    fn try_remove_leftovers(&self) -> io::Result<usize> {
        // After a crash there must not be a manifest again whose files we delete now.
        format::fsync_dir_of(&format::manifest_path(&self.path))?;
        let found = read_manifest_bytes(&self.path)?;
        let Some(manifest) = found.as_deref().and_then(Manifest::decode) else {
            return Ok(0);
        };
        let named: HashSet<&str> = manifest.files().map(DataFile::name).collect();
        let (mut removed, mut failed) = (0, None);
        for entry in std::fs::read_dir(&self.path)?.collect::<io::Result<Vec<_>>>()? {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let ours = format::save_id_in_name(name).is_some() || name == format::MANIFEST_TMP_NAME;
            if !ours || named.contains(name) {
                continue;
            }
            match std::fs::remove_file(entry.path()) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => failed = Some(e),
            }
        }
        failed.map_or(Ok(removed), Err)
    }
}

/// The manifest in `dir`, `None` if there is none.
fn read_manifest_bytes(dir: &Path) -> io::Result<Option<Vec<u8>>> {
    match std::fs::read(format::manifest_path(dir)) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{delta_file_name, read_manifest, shard_file_name, write_manifest};

    /// An empty directory for one test.
    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("icpersist-dir-{tag}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// The files in `dir`, sorted.
    fn names_in(dir: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(dir).unwrap();
        let mut names: Vec<String> = entries
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    /// Write what shard 0 would for a full save.
    fn write_full(dir: &Path, save_id: u64) -> ShardManifestEntry {
        let file = shard_file_name(0, save_id);
        std::fs::write(dir.join(&file), b"x").unwrap();
        ShardManifestEntry {
            shard: 0,
            file,
            keys: 1,
            crc: 0,
        }
    }

    fn write_delta(dir: &Path, base_epoch: u64, delta_epoch: u64) -> DeltaManifestEntry {
        let file = delta_file_name(0, base_epoch, delta_epoch);
        std::fs::write(dir.join(&file), b"x").unwrap();
        DeltaManifestEntry {
            shard: 0,
            file,
            puts: 1,
            tombstones: 0,
            crc: 0,
            base_epoch,
            delta_epoch,
        }
    }

    /// Begin a save that has to be a full one, and return its id.
    fn begin_full(dir: &mut SnapshotDir) -> u64 {
        match dir.begin(false).unwrap().mode {
            SaveMode::Base { save_id } => save_id,
            delta @ SaveMode::Delta { .. } => panic!("{delta:?}"),
        }
    }

    /// A whole save with one shard. Returns its id.
    fn save(dir: &mut SnapshotDir) -> u64 {
        let id = begin_full(dir);
        let entry = write_full(dir.path(), id);
        dir.commit(id, 100, Origin::default(), vec![entry], Vec::new())
            .unwrap();
        id
    }

    #[test]
    fn a_save_gets_an_id_that_no_file_has() {
        let path = temp_dir("ids").join("not-there-yet");
        let mut dir = SnapshotDir::open(&path);
        assert_eq!(save(&mut dir), 1);
        assert_eq!(names_in(&path), ["dump-shard-0-1.icss", "dump.manifest"]);
        assert_eq!(save(&mut dir), 2);
        assert_eq!(begin_full(&mut dir), 3);
        assert_eq!(begin_full(&mut dir), 4, "the third was not finished");

        // Another process does not know which ids were used, but it sees the names.
        assert_eq!(begin_full(&mut SnapshotDir::open(&path)), 3);
        write_manifest(&path, 7, 100, Vec::new()).unwrap();
        assert_eq!(begin_full(&mut SnapshotDir::open(&path)), 8);
        // From a server with another manifest, whose files we therefore do not delete.
        std::fs::write(path.join("dump-shard-5-12.icss.tmp"), b"x").unwrap();
        assert_eq!(begin_full(&mut dir), 13);
        std::fs::remove_dir_all(path.parent().unwrap()).ok();
    }

    #[test]
    fn a_save_deletes_what_older_ones_have_left_and_nothing_else() {
        let path = temp_dir("leftovers");
        write_manifest(&path, 0, 0, Vec::new()).unwrap();
        let other = [
            "delta-shard-0.icd",
            "dump-shard-0-3.icss.bak",
            "ironcache-raft-1.log",
        ];
        for name in other {
            std::fs::write(path.join(name), b"x").unwrap();
        }
        std::fs::create_dir(path.join("repl-backlog-shard-0")).unwrap();
        let write_old = || {
            for name in [
                "dump-shard-0.icss",
                "dump-shard-0-delta-1.icsd",
                "dump-shard-1-3.icss",
                "dump-shard-0-3-delta-1.icsd",
                "dump-shard-0-5.icss.tmp",
                "dump.manifest.tmp",
            ] {
                std::fs::write(path.join(name), b"x").unwrap();
            }
        };
        let expect = |ours: &[&str], when: &str| {
            let mut names: Vec<&str> = ours.to_vec();
            names.extend(other);
            names.extend(["dump.manifest", "repl-backlog-shard-0"]);
            names.sort_unstable();
            assert_eq!(names_in(&path), names, "{when}");
        };

        write_old();
        let mut dir = SnapshotDir::open(&path);
        let id = begin_full(&mut dir);
        expect(&[], "at the start, as the save needs the space");
        write_old();
        let entry = write_full(&path, id);
        dir.commit(id, 100, Origin::default(), vec![entry], Vec::new())
            .unwrap();
        expect(&[&shard_file_name(0, id)], "at the end");
        std::fs::remove_dir_all(&path).ok();
    }

    #[test]
    fn a_failed_save_leaves_the_snapshot_and_none_of_its_own_files() {
        let path = temp_dir("failed");
        let mut dir = SnapshotDir::open(&path);
        begin_full(&mut dir);
        write_full(&path, 1);
        dir.remove_leftovers();
        assert_eq!(names_in(&path), ["dump.manifest"], "not even the first one");

        save(&mut dir);
        let before = names_in(&path);
        let id = begin_full(&mut dir);
        write_full(&path, id);
        dir.remove_leftovers();
        assert_eq!(names_in(&path), before);
        std::fs::remove_dir_all(&path).ok();
    }

    #[test]
    fn deltas_stay_as_long_as_the_full_save_they_build_on() {
        let path = temp_dir("deltas");
        let mut dir = SnapshotDir::open(&path);
        save(&mut dir);
        for epoch in 1..=u64::from(MAX_DELTAS_PER_BASE) {
            let plan = dir.begin(true).unwrap();
            let expected = SaveMode::Delta {
                base_epoch: 1,
                delta_epoch: epoch,
            };
            assert_eq!(plan.mode, expected);
            let prior = plan.prior.unwrap();
            let mut deltas = prior.deltas;
            deltas.push(write_delta(&path, 1, epoch));
            dir.commit(1, 100, Origin::default(), prior.entries, deltas)
                .unwrap();
            assert_eq!(names_in(&path).len() as u64, 2 + epoch);
        }
        let plan = dir.begin(true).unwrap();
        assert_eq!(plan.mode, SaveMode::Base { save_id: 2 }, "enough deltas");
        let entry = write_full(&path, 2);
        dir.commit(2, 100, Origin::default(), vec![entry], Vec::new())
            .unwrap();
        assert_eq!(names_in(&path), ["dump-shard-0-2.icss", "dump.manifest"]);

        // Not to a snapshot that another server has written: we do not know what is in it.
        write_manifest(&path, 5, 100, vec![write_full(&path, 5)]).unwrap();
        let plan = dir.begin(true).unwrap();
        assert_eq!(plan.mode, SaveMode::Base { save_id: 6 });
        std::fs::remove_dir_all(&path).ok();
    }

    #[test]
    fn files_that_are_gone_do_not_become_the_snapshot() {
        let path = temp_dir("gone");
        let mut dir = SnapshotDir::open(&path);
        save(&mut dir);
        let id = begin_full(&mut dir);
        let entry = write_full(&path, id);
        // Two servers with one directory: the other one has just cleaned up.
        std::fs::remove_file(path.join(&entry.file)).unwrap();
        let commit = dir.commit(id, 200, Origin::default(), vec![entry], Vec::new());
        let error = commit.unwrap_err();
        assert!(error.to_string().contains("dump-shard-0-2.icss is gone"));
        assert_eq!(read_manifest(&path).unwrap().save_id, 1);
        std::fs::remove_dir_all(&path).ok();
    }

    #[test]
    fn whoever_touches_a_snapshot_leaves_a_mark() {
        let path = temp_dir("fingerprint");
        let mut dir = SnapshotDir::open(&path);
        assert!(dir.fingerprint().is_err(), "there is nothing yet");
        let id = save(&mut dir);
        let file = path.join(shard_file_name(0, id));
        let plan = dir.begin(true).unwrap();
        let (delta, prior) = (write_delta(&path, id, 1), plan.prior.unwrap());
        let changes = delta.file.clone();
        dir.commit(id, 100, Origin::default(), prior.entries, vec![delta])
            .unwrap();
        let ours = dir.fingerprint().unwrap();
        assert_eq!(dir.fingerprint().unwrap(), ours);

        // Files that do not belong to it do not matter.
        std::fs::write(path.join("notes.txt"), b"x").unwrap();
        assert_eq!(dir.fingerprint().unwrap(), ours);

        // Another file with the same name, the same length and the same age.
        let written = std::fs::metadata(&file).unwrap().modified().unwrap();
        for file in [&file, &path.join(changes)] {
            let (copy, original) = (path.join("copy"), path.join("original"));
            std::fs::copy(file, &copy).unwrap();
            let age = std::fs::metadata(file).unwrap().modified().unwrap();
            let opened = std::fs::File::options().append(true).open(&copy).unwrap();
            opened.set_modified(age).unwrap();
            std::fs::rename(file, &original).unwrap();
            assert!(dir.fingerprint().is_err(), "a file is missing");
            std::fs::rename(&copy, file).unwrap();
            assert_ne!(dir.fingerprint().unwrap(), ours);
            std::fs::rename(&original, file).unwrap();
            assert_eq!(dir.fingerprint().unwrap(), ours);
        }

        // It becomes longer, or it was only written later.
        let opened = std::fs::File::options().append(true).open(&file).unwrap();
        opened.set_len(2).unwrap();
        opened.set_modified(written).unwrap();
        assert_ne!(dir.fingerprint().unwrap(), ours);
        opened.set_len(1).unwrap();
        let later = written + std::time::Duration::from_nanos(1_000);
        opened.set_modified(later).unwrap();
        assert_ne!(dir.fingerprint().unwrap(), ours);
        opened.set_modified(written).unwrap();
        assert_eq!(dir.fingerprint().unwrap(), ours);

        // Another server says that these files are its snapshot.
        let named = read_manifest(&path).unwrap();
        let mut other = SnapshotDir::open(&path);
        other
            .commit(id, 101, Origin::default(), named.entries, named.deltas)
            .unwrap();
        let theirs = dir.fingerprint().unwrap();
        assert_eq!(theirs.files, ours.files);
        assert_ne!(theirs, ours);
        std::fs::remove_dir_all(&path).ok();
    }

    /// A live upgrade that is called off: the new process may have saved, and it may not have finished.
    #[test]
    fn a_server_can_go_on_with_the_snapshot_of_another_process() {
        let path = temp_dir("take-back");
        let mut old = SnapshotDir::open(&path);
        save(&mut old);

        let mut new = SnapshotDir::open(&path);
        assert_eq!(begin_full(&mut new), 2);
        write_full(&path, 2);
        old.take_back().unwrap();
        assert_eq!(names_in(&path), ["dump-shard-0-1.icss", "dump.manifest"]);

        assert_eq!(save(&mut SnapshotDir::open(&path)), 2);
        old.take_back().unwrap();
        assert_eq!(names_in(&path), ["dump-shard-0-2.icss", "dump.manifest"]);
        let plan = old.begin(true).unwrap();
        let expected = SaveMode::Delta {
            base_epoch: 2,
            delta_epoch: 1,
        };
        assert_eq!(plan.mode, expected, "it is ours now");
        assert_eq!(save(&mut old), 3);
        std::fs::remove_dir_all(&path).ok();
    }
}

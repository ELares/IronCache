// SPDX-License-Identifier: MIT OR Apache-2.0
//! Can the whole snapshot be loaded? A start finds out before it loads anything. If a file is damaged or
//! missing, the keys in it are not there, and the next save would replace what is left of the snapshot.
//! So the snapshot is set aside then, in a folder that no save touches.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::delta::{self, DeltaRecord, DeltaRecordReader};
use crate::format::{
    self, DeltaManifestEntry, Manifest, ManifestError, RecordReader, ShardManifestEntry,
};

/// Something that keeps a snapshot, or a part of it, from being loaded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Problem {
    /// Without a manifest nothing says which files belong together.
    #[error("dump.manifest is missing, but there are files of a snapshot")]
    NoManifest,
    /// The disk or the permissions do not allow it.
    #[error("dump.manifest cannot be read: {0}")]
    UnreadableManifest(String),
    /// It is cut off or changed, or not a manifest at all.
    #[error("dump.manifest is damaged")]
    DamagedManifest,
    /// Most likely somebody has gone back to an older version.
    #[error(
        "a newer version of IronCache has written it: this version reads formats up to {supported}, \
         and it has format {found}"
    )]
    TooNew {
        /// The format of the manifest.
        found: u32,
        /// The newest format that this version reads.
        supported: u32,
    },
    /// A file is of no use.
    #[error("{file} {what} (keys: {records})")]
    File {
        /// Its name.
        file: String,
        /// What is wrong with it.
        what: FileProblem,
        /// How many keys it has. In a delta, those that are deleted count, too.
        records: u64,
    },
    /// Somebody has lowered `databases`.
    #[error("{file} has keys in databases that this server does not have (keys: {keys})")]
    NoSuchDatabase {
        /// The file that they are in.
        file: String,
        /// How many there are.
        keys: u64,
    },
    /// The file is as it was written, but it has values that this version does not know.
    #[error("{file} has keys that this version cannot read (keys: {keys})")]
    UnknownRecords {
        /// The file that they are in.
        file: String,
        /// How many there are.
        keys: u64,
    },
}

/// What is wrong with one file of a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FileProblem {
    /// The manifest names it, but it is not there.
    #[error("is missing")]
    Missing,
    /// The disk or the permissions do not allow it.
    #[error("cannot be read: {0}")]
    Unreadable(String),
    /// Its contents are not what the save has written.
    #[error("is damaged")]
    Damaged,
    /// A delta says what has changed since the one before it, so it is of no use without that one.
    #[error("cannot be used without the file before it")]
    OutOfOrder,
}

impl Problem {
    pub(crate) fn shard_file(entry: &ShardManifestEntry, what: FileProblem) -> Self {
        Problem::File {
            file: entry.file.clone(),
            what,
            records: entry.keys,
        }
    }
}

/// What [`check_snapshot`] has found.
#[derive(Debug, Clone, Default)]
pub struct Checked {
    /// The manifest, if there is one that can be read.
    pub manifest: Option<Manifest>,
    /// What cannot be loaded. If there is nothing in here, the whole snapshot can, or there is none.
    pub problems: Vec<Problem>,
    /// How many keys can be loaded. One that is in several files counts more than once.
    pub usable: u64,
}

impl Checked {
    /// Log every problem as an error. `dir` is where the snapshot is.
    pub fn log(&self, dir: &Path) {
        const AT_MOST: usize = 20;
        let dir = dir.display();
        for problem in self.problems.iter().take(AT_MOST) {
            tracing::error!(%dir, %problem, "ironcache: THE SNAPSHOT CANNOT BE LOADED AS A WHOLE");
        }
        if self.problems.len() > AT_MOST {
            let more = self.problems.len() - AT_MOST;
            tracing::error!(%dir, more, "ironcache: the snapshot has more problems of this kind");
        }
    }
}

/// Read every file of the snapshot in `dir`, for a server with `databases` databases.
#[must_use]
pub fn check_snapshot(dir: &Path, databases: u32) -> Checked {
    let manifest = || std::fs::read(format::manifest_path(dir)).ok();
    let mut seen = manifest();
    let mut checked = check_once(dir, databases);
    // If another process saves to this directory, it may just have deleted the files that were missing.
    for _ in 0..5 {
        let now = manifest();
        if checked.problems.is_empty() || now == seen {
            break;
        }
        seen = now;
        checked = check_once(dir, databases);
    }
    checked
}

fn check_once(dir: &Path, databases: u32) -> Checked {
    let manifest = match open_manifest(dir) {
        Ok(Some(manifest)) => manifest,
        Ok(None) => return Checked::default(),
        Err(problem) => {
            return Checked {
                problems: vec![problem],
                ..Checked::default()
            };
        }
    };
    let mut checked = Checked::default();
    for (usable, problems) in check_shard_files(dir, &manifest.entries, databases) {
        checked.usable += usable;
        checked.problems.extend(problems);
    }
    let (deltas, unusable) = read_deltas(dir, &manifest);
    checked.problems.extend(unusable);
    for (file, body) in &deltas {
        let mut records = DeltaRecordReader::new(body);
        let puts = std::iter::from_fn(|| records.next_record()).filter_map(|record| match record {
            DeltaRecord::Put { db, value, .. } => Some((db, value)),
            DeltaRecord::Tombstone { .. } => None,
        });
        let (usable, problems) = check_records(file, puts, databases);
        checked.usable += usable;
        checked.problems.extend(problems);
    }
    checked.manifest = Some(manifest);
    checked
}

/// The manifest in `dir`, or why it cannot be used. `None` if there is no snapshot.
///
/// # Errors
///
/// There is a snapshot, but none of it can be loaded.
pub fn open_manifest(dir: &Path) -> Result<Option<Manifest>, Problem> {
    let unreadable = |e: io::Error| Problem::UnreadableManifest(e.to_string());
    match std::fs::read(format::manifest_path(dir)) {
        Ok(bytes) => match Manifest::read(&bytes) {
            Ok(manifest) => Ok(Some(manifest)),
            Err(ManifestError::Damaged) => Err(Problem::DamagedManifest),
            Err(ManifestError::TooNew { found, supported }) => {
                Err(Problem::TooNew { found, supported })
            }
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => match snapshot_files(dir) {
            Ok(files) if files.is_empty() => Ok(None),
            Ok(_) => Err(Problem::NoManifest),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(unreadable(e)),
        },
        Err(e) => Err(unreadable(e)),
    }
}

/// How many keys in one file can be loaded, and what is wrong with it.
type Findings = (u64, Vec<Problem>);

/// Every shard has a file, and all of them together can be large, so several threads share the work.
fn check_shard_files(dir: &Path, entries: &[ShardManifestEntry], databases: u32) -> Vec<Findings> {
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let next = AtomicUsize::new(0);
    let work = || {
        let mut found = Vec::new();
        loop {
            let index = next.fetch_add(1, Ordering::Relaxed);
            let Some(entry) = entries.get(index) else {
                return found;
            };
            found.push((index, check_shard_file(dir, entry, databases)));
        }
    };
    let mut found: Vec<(usize, Findings)> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..threads.min(entries.len()))
            .map(|_| scope.spawn(work))
            .collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().expect("nothing in there panics"))
            .collect()
    });
    found.sort_by_key(|(index, _)| *index);
    found.into_iter().map(|(_, findings)| findings).collect()
}

fn check_shard_file(dir: &Path, entry: &ShardManifestEntry, databases: u32) -> Findings {
    match read_shard_file(dir, entry) {
        Ok(body) => {
            let mut records = RecordReader::new(&body);
            let records = std::iter::from_fn(|| records.next_record());
            check_records(&entry.file, records, databases)
        }
        Err(what) => (0, vec![Problem::shard_file(entry, what)]),
    }
}

/// Look at the records of a file, each with its database, as load would.
fn check_records<'a>(
    file: &str,
    records: impl Iterator<Item = (u32, &'a [u8])>,
    databases: u32,
) -> Findings {
    let (mut usable, mut elsewhere, mut unknown) = (0, 0, 0);
    for (db, record) in records {
        if db >= databases {
            elsewhere += 1;
        } else if ironcache_repl::decode_kvobj(record).is_none() {
            unknown += 1;
        } else {
            usable += 1;
        }
    }
    let mut problems = Vec::new();
    if elsewhere > 0 {
        problems.push(Problem::NoSuchDatabase {
            file: file.to_owned(),
            keys: elsewhere,
        });
    }
    if unknown > 0 {
        problems.push(Problem::UnknownRecords {
            file: file.to_owned(),
            keys: unknown,
        });
    }
    (usable, problems)
}

/// The records of one shard file, if they are what the save has written.
pub(crate) fn read_shard_file(
    dir: &Path,
    entry: &ShardManifestEntry,
) -> Result<Vec<u8>, FileProblem> {
    let mut bytes = read_file(&dir.join(&entry.file))?;
    match format::split_shard_header(&bytes, entry.shard) {
        Some(body) if format::crc32(body) == entry.crc => {}
        _ => return Err(FileProblem::Damaged),
    }
    bytes.drain(..format::SHARD_HEADER_LEN);
    Ok(bytes)
}

/// The deltas of a snapshot that can be applied, in order, as name and records of each file, and what is
/// wrong with the others. A delta builds on the one before it for the same shard, so the first one that
/// cannot be used is the end of them for that shard.
pub(crate) fn read_deltas(
    dir: &Path,
    manifest: &Manifest,
) -> (Vec<(String, Vec<u8>)>, Vec<Problem>) {
    let (mut usable, mut problems) = (Vec::new(), Vec::new());
    let mut ended: HashSet<u32> = HashSet::new();
    let mut last_epoch: HashMap<u32, u64> = HashMap::new();
    for delta in &manifest.deltas {
        let last = last_epoch.get(&delta.shard);
        let fits = !ended.contains(&delta.shard)
            && delta.base_epoch == manifest.save_id
            && last.is_none_or(|&last| delta.delta_epoch > last);
        let body = if fits {
            read_delta_file(dir, delta)
        } else {
            Err(FileProblem::OutOfOrder)
        };
        match body {
            Ok(body) => {
                last_epoch.insert(delta.shard, delta.delta_epoch);
                usable.push((delta.file.clone(), body));
            }
            Err(what) => {
                ended.insert(delta.shard);
                problems.push(Problem::File {
                    file: delta.file.clone(),
                    what,
                    records: delta.puts + delta.tombstones,
                });
            }
        }
    }
    (usable, problems)
}

fn read_delta_file(dir: &Path, entry: &DeltaManifestEntry) -> Result<Vec<u8>, FileProblem> {
    let mut bytes = read_file(&dir.join(&entry.file))?;
    match delta::split_delta_header(&bytes, entry.shard) {
        Some((_, _, body)) if format::crc32(body) == entry.crc => {}
        _ => return Err(FileProblem::Damaged),
    }
    bytes.drain(..delta::DELTA_HEADER_LEN);
    Ok(bytes)
}

fn read_file(path: &Path) -> Result<Vec<u8>, FileProblem> {
    std::fs::read(path).map_err(|e| match e.kind() {
        io::ErrorKind::NotFound => FileProblem::Missing,
        _ => FileProblem::Unreadable(e.to_string()),
    })
}

/// The names of the files with data that saves have written to `dir`. A newer version may give them other
/// names than this one, so only the beginning counts.
fn snapshot_files(dir: &Path) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if let Ok(name) = entry.file_name().into_string() {
            let finished = name.starts_with("dump-shard-") && name.strip_suffix(".tmp").is_none();
            if finished && entry.file_type()?.is_file() {
                names.push(name);
            }
        }
    }
    names.sort_unstable();
    Ok(names)
}

/// How the names of the folders begin that [`set_aside`] makes.
const SET_ASIDE: &str = "snapshot-set-aside-";

/// Keep all files of the snapshot in `dir` in a folder in `into`, which no save touches, along with a text
/// about its `problems`. Returns the folder.
///
/// The files also stay where they are. The folder has them as hard links, which take no space, or as
/// copies where the file system has no links. For the same files it is always the same folder, so another
/// start only adds what is missing there.
///
/// # Errors
///
/// Not everything is in the folder.
pub fn set_aside(dir: &Path, into: &Path, problems: &[Problem]) -> io::Result<PathBuf> {
    set_aside_with(dir, into, problems, |from, to| std::fs::hard_link(from, to))
}

fn set_aside_with(
    dir: &Path,
    into: &Path,
    problems: &[Problem],
    link: impl Fn(&Path, &Path) -> io::Result<()>,
) -> io::Result<PathBuf> {
    let mut names = snapshot_files(dir)?;
    if format::manifest_path(dir).exists() {
        names.push(format::MANIFEST_NAME.to_owned());
    }
    let mut identity = String::new();
    for name in &names {
        let file = std::fs::metadata(dir.join(name))?;
        let changed = file.modified().ok();
        let changed = changed.and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
        let _ = writeln!(identity, "{name} {} {changed:?}", file.len());
    }
    let id = format::crc32(identity.as_bytes());
    let folder = into.join(format!("{SET_ASIDE}{id:08x}"));
    std::fs::create_dir_all(&folder)?;
    for name in &names {
        let (from, to) = (dir.join(name), folder.join(name));
        if !to.exists() && link(&from, &to).is_err() {
            // Only a finished copy gets the name.
            let unfinished = folder.join(format!("{name}.tmp"));
            std::fs::copy(&from, &unfinished)?;
            std::fs::File::open(&unfinished)?.sync_all()?;
            std::fs::rename(&unfinished, &to)?;
        }
    }
    let mut text = String::from(
        "IronCache could not load all of this snapshot, so it keeps the files here as they were:\n\n",
    );
    for problem in problems {
        let _ = writeln!(text, "- {problem}");
    }
    text.push_str(
        "\nNo save touches this folder. docs/RUNBOOK.md says what you can do with it. Delete it when you \
         do not need it any more.\n",
    );
    format::write_file_atomic(&folder.join("README.txt"), text.as_bytes())?;
    format::fsync_dir_of(&folder)?;
    Ok(folder)
}

/// The folders in `dir` with snapshots that were set aside.
pub(crate) fn snapshots_set_aside(dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let mut folders: Vec<PathBuf> = entries
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(SET_ASIDE))
        .map(|entry| entry.path())
        .collect();
    folders.sort_unstable();
    folders
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SaveMode, SnapshotDir};
    use ironcache_storage::{CountingAccounting, NullEviction, UnixMillis};
    use ironcache_store::{KvObj, ShardStore};
    use std::slice;

    const NOW: UnixMillis = UnixMillis(1_000);
    const DATABASES: u32 = 4;

    /// A `tracing_subscriber::fmt` WRITER that appends every formatted event to a shared buffer, so a
    /// test can assert an expected log event actually FIRED (in-process, no global logger installed).
    #[derive(Clone)]
    struct CaptureWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CaptureWriter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("capture buffer lock")
                .extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureWriter {
        type Writer = CaptureWriter;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// An empty directory for one test.
    fn temp_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("icpersist-check-{tag}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Write a snapshot of two shards, with one key in each of the first three databases, and two deltas
    /// for shard 1 with a new key each.
    fn write_snapshot(dir: &Path) {
        let (mut entries, mut deltas) = (Vec::new(), Vec::new());
        for shard in 0..2 {
            let mut store: ShardStore<NullEviction, CountingAccounting> =
                ShardStore::new(DATABASES);
            for db in 0..3 {
                store.insert_object(db, KvObj::from_bytes(b"key", b"value", None));
            }
            entries.push(crate::save_shard_to_dir(&store, shard, 1, dir, NOW).unwrap());
        }
        for epoch in 1..=2 {
            let mut store: ShardStore<NullEviction, CountingAccounting> =
                ShardStore::new(DATABASES);
            store.enable_dirty_tracking();
            let key = format!("later-{epoch}");
            store.insert_object(0, KvObj::from_bytes(key.as_bytes(), b"value", None));
            let changed: Vec<_> = store.take_dirty_keys().unwrap().into_iter().collect();
            let frozen = store.begin_save();
            let dump = crate::build_delta_from_frozen(&frozen, &changed, 1, 1, epoch, NOW);
            store.end_save();
            deltas.push(crate::write_delta_file(&dump, 1, 1, epoch, dir).unwrap());
        }
        crate::write_manifest_v2(dir, 1, 1, entries, deltas).unwrap();
    }

    /// Change one byte of a file.
    fn flip(path: &Path, at: usize) {
        let mut bytes = std::fs::read(path).unwrap();
        bytes[at] ^= 0xFF;
        std::fs::write(path, bytes).unwrap();
    }

    /// Name and contents of every file in `dir`.
    fn contents(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                let name = entry.file_name().into_string().unwrap();
                files.push((name, std::fs::read(entry.path()).unwrap()));
            }
        }
        files.sort();
        files
    }

    #[test]
    fn everything_that_cannot_be_loaded_is_found() {
        let dir = temp_dir("problems");
        let shard_0 = dir.join("dump-shard-0-1.icss");
        let manifest = format::manifest_path(&dir);
        let expect = |databases: u32, usable: u64, problems: &[&str]| {
            let checked = check_snapshot(&dir, databases);
            let found: Vec<String> = checked.problems.iter().map(ToString::to_string).collect();
            assert_eq!(found, problems);
            assert_eq!(checked.usable, usable, "{problems:?}");
            // Load leaves out the same files. It does not count keys that it cannot use.
            let mut store: ShardStore<NullEviction, CountingAccounting> =
                ShardStore::new(DATABASES);
            let loaded = crate::load_shard_resharded(&mut store, &dir, 0, 1, NOW, |_, _| 0);
            let mut unusable = checked.problems;
            unusable.retain(|p| {
                !matches!(
                    p,
                    Problem::NoSuchDatabase { .. } | Problem::UnknownRecords { .. }
                )
            });
            assert_eq!(loaded.problems, unusable);
        };
        assert!(check_snapshot(&dir, DATABASES).manifest.is_none());
        expect(DATABASES, 0, &[]);
        write_snapshot(&dir);
        expect(DATABASES, 8, &[]);
        assert!(check_snapshot(&dir, DATABASES).manifest.is_some());

        for at in [2, 5, 9, format::SHARD_HEADER_LEN + 3] {
            flip(&shard_0, at);
            expect(DATABASES, 5, &["dump-shard-0-1.icss is damaged (keys: 3)"]);
            flip(&shard_0, at);
        }
        let whole = std::fs::read(&shard_0).unwrap();
        for length in [0, 7, whole.len() / 2, whole.len() - 1] {
            std::fs::write(&shard_0, &whole[..length]).unwrap();
            expect(DATABASES, 5, &["dump-shard-0-1.icss is damaged (keys: 3)"]);
        }
        std::fs::remove_file(&shard_0).unwrap();
        expect(DATABASES, 5, &["dump-shard-0-1.icss is missing (keys: 3)"]);
        std::fs::create_dir(&shard_0).unwrap();
        expect(
            DATABASES,
            5,
            &["dump-shard-0-1.icss cannot be read: Is a directory (os error 21) (keys: 3)"],
        );
        std::fs::remove_dir(&shard_0).unwrap();
        std::fs::write(&shard_0, &whole).unwrap();

        std::fs::remove_file(dir.join("dump-shard-1-1-delta-1.icsd")).unwrap();
        expect(
            DATABASES,
            6,
            &[
                "dump-shard-1-1-delta-1.icsd is missing (keys: 1)",
                "dump-shard-1-1-delta-2.icsd cannot be used without the file before it (keys: 1)",
            ],
        );
        write_snapshot(&dir);
        let in_databases = "has keys in databases that this server does not have";
        expect(
            2,
            6,
            &[
                &format!("dump-shard-0-1.icss {in_databases} (keys: 1)"),
                &format!("dump-shard-1-1.icss {in_databases} (keys: 1)"),
            ],
        );

        // A value of a kind that this version does not know.
        let mut file = std::fs::read(&shard_0).unwrap();
        format::put_record(&mut file, 0, b"\xEE\xEE");
        std::fs::write(&shard_0, &file).unwrap();
        let mut changed = crate::read_manifest(&dir).unwrap();
        changed.entries[0].crc = format::crc32(&file[format::SHARD_HEADER_LEN..]);
        std::fs::write(&manifest, changed.encode()).unwrap();
        expect(
            DATABASES,
            8,
            &["dump-shard-0-1.icss has keys that this version cannot read (keys: 1)"],
        );

        flip(&manifest, 20);
        expect(DATABASES, 0, &["dump.manifest is damaged"]);
        changed.version = format::MANIFEST_VERSION_DELTA + 1;
        changed.deltas.clear();
        std::fs::write(&manifest, changed.encode()).unwrap();
        expect(
            DATABASES,
            0,
            &[
                "a newer version of IronCache has written it: this version reads formats up to 2, \
                 and it has format 3",
            ],
        );
        std::fs::remove_file(&manifest).unwrap();
        expect(
            DATABASES,
            0,
            &["dump.manifest is missing, but there are files of a snapshot"],
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The case with the most to lose is a newer snapshot after a downgrade (#530).
    #[test]
    fn a_problem_is_logged_as_an_error() {
        let dir = temp_dir("log");
        write_snapshot(&dir);
        let mut manifest = crate::read_manifest(&dir).unwrap();
        manifest.version = format::MANIFEST_VERSION_DELTA + 1;
        manifest.deltas.clear();
        std::fs::write(format::manifest_path(&dir), manifest.encode()).unwrap();

        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_ansi(false)
            .with_writer(CaptureWriter(std::sync::Arc::clone(&buf)))
            .finish();
        let mut snapshots = SnapshotDir::open(&dir);
        let folder = tracing::subscriber::with_default(subscriber, || {
            assert!(snapshots.check(DATABASES).manifest.is_none());
            snapshots.set_aside_if_damaged().unwrap();
            snapshots.set_aside().pop().unwrap()
        });
        let log = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(lines.iter().all(|line| line.contains("ERROR")), "{log}");
        assert!(lines[0].contains("a newer version of IronCache"), "{log}");
        assert!(lines[1].contains(folder.to_str().unwrap()), "{log}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_snapshot_that_is_set_aside_stays_as_it_was() {
        let dir = temp_dir("aside");
        write_snapshot(&dir);
        flip(&dir.join("dump-shard-0-1.icss"), 20);
        std::fs::write(dir.join("dump-shard-0-2.icss.tmp"), b"unfinished").unwrap();
        std::fs::write(dir.join("ironcache-raft-1.log"), b"not a snapshot").unwrap();
        let problems = check_snapshot(&dir, DATABASES).problems;
        let mut expected = contents(&dir);
        expected.retain(|(name, _)| name.starts_with("dump") && name != "dump-shard-0-2.icss.tmp");

        let linked = set_aside(&dir, &dir, &problems).unwrap();
        // Where there are no hard links. An earlier attempt has not come to its end.
        let elsewhere = temp_dir("aside-copied");
        let no_links = |_: &Path, _: &Path| Err(io::ErrorKind::Unsupported.into());
        let copied = elsewhere.join(linked.file_name().unwrap());
        std::fs::create_dir_all(&copied).unwrap();
        std::fs::write(copied.join("dump-shard-1-1.icss.tmp"), b"a part").unwrap();
        assert_eq!(
            set_aside_with(&dir, &elsewhere, &problems, no_links).unwrap(),
            copied
        );

        // Another start finds the same, and does not need another folder for it.
        assert_eq!(set_aside(&dir, &dir, &problems).unwrap(), linked);
        assert_eq!(snapshots_set_aside(&dir), slice::from_ref(&linked));
        // It does if there is something else now, even with the same names and sizes.
        write_snapshot(&dir);
        flip(&dir.join("dump-shard-0-1.icss"), 20);
        assert_ne!(set_aside(&dir, &dir, &problems).unwrap(), linked);

        for (name, _) in contents(&dir) {
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        for folder in [linked, copied] {
            let mut files = contents(&folder);
            let (name, text) = files.remove(0);
            assert_eq!(name, "README.txt");
            let text = String::from_utf8(text).unwrap();
            assert!(
                text.contains("- dump-shard-0-1.icss is damaged (keys: 3)\n"),
                "{text}"
            );
            assert_eq!(files, expected);
        }
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&elsewhere).ok();
    }

    /// Save an empty shard.
    fn save(snapshots: &mut SnapshotDir) -> io::Result<()> {
        let store: ShardStore<NullEviction, CountingAccounting> = ShardStore::new(DATABASES);
        let plan = snapshots.begin(false)?.unwrap();
        let SaveMode::Base { save_id } = plan.mode else {
            panic!("{plan:?}")
        };
        let entry = crate::save_shard_to_dir(&store, 0, save_id, snapshots.path(), NOW)?;
        snapshots.commit(save_id, 2, vec![entry], Vec::new())
    }

    /// It may be a good snapshot, and the server has started without it.
    #[test]
    fn a_manifest_that_cannot_be_read_is_not_replaced() {
        let dir = temp_dir("unreadable");
        write_snapshot(&dir);
        let before = contents(&dir);
        let manifest = format::manifest_path(&dir);
        std::fs::remove_file(&manifest).unwrap();
        std::fs::create_dir(&manifest).unwrap();
        let mut snapshots = SnapshotDir::open(&dir);
        assert_eq!(snapshots.check(DATABASES).problems.len(), 1);
        for _ in 0..2 {
            let error = save(&mut snapshots).unwrap_err().to_string();
            assert!(
                error.starts_with("dump.manifest cannot be read: "),
                "{error}"
            );
        }

        std::fs::remove_dir(&manifest).unwrap();
        let (_, bytes) = before
            .iter()
            .find(|(name, _)| name == "dump.manifest")
            .unwrap();
        std::fs::write(&manifest, bytes).unwrap();
        save(&mut snapshots).unwrap();
        let mut kept = contents(&snapshots.set_aside()[0]);
        kept.retain(|(name, _)| name != "README.txt");
        assert_eq!(kept, before);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn no_save_replaces_a_damaged_snapshot_before_it_is_set_aside() {
        type Damage = fn(&Path);
        let damages: [(&str, Damage); 4] = [
            ("shard", |dir| flip(&dir.join("dump-shard-0-1.icss"), 20)),
            ("manifest", |dir| flip(&format::manifest_path(dir), 20)),
            ("no-manifest", |dir| {
                std::fs::remove_file(format::manifest_path(dir)).unwrap();
            }),
            ("too-new", |dir| {
                let mut manifest = crate::read_manifest(dir).unwrap();
                manifest.version = format::MANIFEST_VERSION_DELTA + 1;
                std::fs::write(format::manifest_path(dir), manifest.encode()).unwrap();
            }),
        ];
        for (name, damage) in damages {
            let dir = temp_dir(name);
            write_snapshot(&dir);
            damage(&dir);
            let before = contents(&dir);
            let mut snapshots = SnapshotDir::open(&dir);
            if name == "shard" {
                assert_eq!(snapshots.check(DATABASES).problems.len(), 1);
            } // A save sees the others on its own, even if they have happened since the start.

            // A file is in the way of the folder.
            let folder = set_aside(&dir, &dir, &[]).unwrap();
            std::fs::remove_dir_all(&folder).unwrap();
            std::fs::write(&folder, b"").unwrap();
            for _ in 0..2 {
                let error = save(&mut snapshots).unwrap_err().to_string();
                assert!(
                    error.starts_with("cannot set the damaged snapshot aside: "),
                    "{error}"
                );
            }
            std::fs::remove_file(&folder).unwrap();
            assert_eq!(contents(&dir), before, "{name}: nothing has happened to it");

            for _ in 0..3 {
                save(&mut snapshots).unwrap();
                assert_eq!(contents(&dir).len(), 2, "{name}: only the new snapshot");
                assert_eq!(snapshots.set_aside(), slice::from_ref(&folder), "{name}");
            }
            let mut kept = contents(&folder);
            kept.retain(|(name, _)| name != "README.txt");
            assert_eq!(kept, before, "{name}");
            assert!(SnapshotDir::open(&dir).check(DATABASES).problems.is_empty());
            std::fs::remove_dir_all(&dir).ok();
        }
    }
}

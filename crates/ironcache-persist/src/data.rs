// SPDX-License-Identifier: MIT OR Apache-2.0
//! The files with the data of a snapshot. A full save writes one for every shard, and so does each delta on
//! top of it, with what has changed since the save before (#676).
//!
//! They are written and read piece by piece, so that neither a save nor a start needs memory for a second
//! copy of the data.
//!
//! ## The layout
//!
//! A file begins with a header:
//!
//! - in a full save: `ICSS`, the version, and the shard,
//! - in a delta: `ICSD`, the version, the shard, the id of the full save, and the number of the delta.
//!
//! After that comes one record after the other:
//!
//! - in a full save: `[database u32][length u32][key and value]`,
//! - in a delta, for a key that was written: `[0 u8][database u32][key][length u32][key and value]`,
//! - in a delta, for a key that is gone: `[1 u8][database u32][key]`.
//!
//! All numbers are little-endian, and those in the header are u32, except for the last two of a delta, which
//! are u64. A key is its length as a u32 and then its bytes. [`ironcache_repl::kvcodec`] describes
//! `[key and value]`. The CRC of everything after the header is in the manifest.
//!
//! ## Records of 4 GiB and more
//!
//! A u32 cannot say how long they are. It is [`LONG`] then, and the length follows as a u64. A file with such
//! a record has version 2. All others have version 1, so that older versions of IronCache can load them.

use std::fs::File;
use std::io::{self, BufWriter, Read as _, Seek as _, SeekFrom, Write};
use std::path::Path;

use ironcache_repl::{RecordSource, record_len, write_entry};
use ironcache_store::Entry;

use crate::check::{FileProblem, Problem};
use crate::format::{self, AtomicFile, Crc32, DeltaManifestEntry, ShardManifestEntry};

/// The magic at the head of every delta: ASCII `ICSD` (IronCache Snapshot Delta), so that nobody takes one
/// for the file of a full save ([`format::MAGIC`]).
pub const DELTA_MAGIC: [u8; 4] = *b"ICSD";

/// The version of a file whose records are all shorter than 4 GiB.
const VERSION: u32 = 1;
/// The version of a file with a longer one.
const VERSION_WITH_LONG_RECORDS: u32 = 2;
/// Where the version is in the header.
const VERSION_AT: u64 = 4;

/// Instead of the length of a record that is too long for a u32.
const LONG: u32 = u32::MAX;

/// The tag of a key that was written.
const PUT: u8 = 0;
/// The tag of a key that is gone: deleted, expired or evicted.
const GONE: u8 = 1;

/// How much of a file is in memory while it is written or read. Only a string that is longer than that needs
/// more.
const BUFFER: usize = 256 * 1024;

/// A file with data, as the manifest describes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataFile<'a> {
    /// All the data of one shard, from a full save.
    Shard(&'a ShardManifestEntry),
    /// What has changed in one shard since the save before.
    Delta(&'a DeltaManifestEntry),
}

impl<'a> DataFile<'a> {
    /// Its name in the directory of the snapshot.
    #[must_use]
    pub fn name(self) -> &'a str {
        match self {
            DataFile::Shard(entry) => &entry.file,
            DataFile::Delta(entry) => &entry.file,
        }
    }

    /// What it means for the snapshot that the file is of no use.
    pub(crate) fn problem(self, what: FileProblem) -> Problem {
        Problem::File {
            file: self.name().to_owned(),
            what,
            records: match self {
                DataFile::Shard(entry) => entry.keys,
                DataFile::Delta(entry) => entry.puts + entry.tombstones,
            },
        }
    }

    fn crc(self) -> u32 {
        match self {
            DataFile::Shard(entry) => entry.crc,
            DataFile::Delta(entry) => entry.crc,
        }
    }

    fn header(self, version: u32) -> Vec<u8> {
        let version = version.to_le_bytes();
        match self {
            DataFile::Shard(entry) => [format::MAGIC, version, entry.shard.to_le_bytes()].concat(),
            DataFile::Delta(entry) => {
                let mut header = [DELTA_MAGIC, version, entry.shard.to_le_bytes()].concat();
                header.extend_from_slice(&entry.base_epoch.to_le_bytes());
                header.extend_from_slice(&entry.delta_epoch.to_le_bytes());
                header
            }
        }
    }
}

/// Writes a file. If it does not get to [`Self::finish`], there is no file.
pub(crate) struct Writer {
    out: BufWriter<Body>,
    /// The length from which on a record is a long one. Only a test does not wait for 4 GiB.
    long_from: u64,
    has_long_records: bool,
}

/// What comes after the header.
struct Body {
    file: AtomicFile,
    crc: Crc32,
}

impl Write for Body {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // A long string comes in one piece. This way it is still in the cache of the CPU for the CRC.
        let bytes = &bytes[..bytes.len().min(BUFFER)];
        let written = self.file.file.write(bytes)?;
        self.crc.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.file.flush()
    }
}

impl Writer {
    /// Begin `file` in `dir`.
    pub(crate) fn create(dir: &Path, file: DataFile<'_>) -> io::Result<Self> {
        let mut new = AtomicFile::create(&dir.join(file.name()))?;
        new.file.write_all(&file.header(VERSION))?;
        let body = Body {
            file: new,
            crc: Crc32::new(),
        };
        Ok(Writer {
            out: BufWriter::with_capacity(BUFFER, body),
            long_from: LONG.into(),
            has_long_records: false,
        })
    }

    /// Add a key to the file of a full save.
    pub(crate) fn put(&mut self, db: u32, entry: &Entry) -> io::Result<()> {
        self.out.write_all(&db.to_le_bytes())?;
        self.put_record(entry)
    }

    /// Add a key to a delta that was written.
    pub(crate) fn put_change(&mut self, db: u32, entry: &Entry) -> io::Result<()> {
        self.put_tag(PUT, db, entry.key())?;
        self.put_record(entry)
    }

    /// Add a key to a delta that is gone.
    pub(crate) fn put_gone(&mut self, db: u32, key: &[u8]) -> io::Result<()> {
        self.put_tag(GONE, db, key)
    }

    fn put_tag(&mut self, tag: u8, db: u32, key: &[u8]) -> io::Result<()> {
        let key_len = u32::try_from(key.len()).map_err(io::Error::other)?;
        self.out.write_all(&[tag])?;
        self.out.write_all(&db.to_le_bytes())?;
        self.out.write_all(&key_len.to_le_bytes())?;
        self.out.write_all(key)
    }

    fn put_record(&mut self, entry: &Entry) -> io::Result<()> {
        let len = record_len(entry)?;
        match u32::try_from(len) {
            Ok(short) if len < self.long_from => self.out.write_all(&short.to_le_bytes())?,
            _ => {
                self.has_long_records = true;
                self.out.write_all(&LONG.to_le_bytes())?;
                self.out.write_all(&len.to_le_bytes())?;
            }
        }
        write_entry(&mut self.out, entry)
    }

    /// Make sure that the file is safe on the disk, and give it its name. Returns the CRC for the manifest.
    pub(crate) fn finish(self) -> io::Result<u32> {
        let body = self
            .out
            .into_inner()
            .map_err(io::IntoInnerError::into_error);
        let Body { mut file, crc } = body?;
        if self.has_long_records {
            file.file.seek(SeekFrom::Start(VERSION_AT))?;
            let version = VERSION_WITH_LONG_RECORDS.to_le_bytes();
            file.file.write_all(&version)?;
        }
        file.finish()?;
        Ok(crc.value())
    }
}

/// What a file says about a key.
pub(crate) enum Change<'a> {
    /// The key has a value. The record about both can be read from here.
    Put(RecordInFile<'a>),
    /// The key is gone since the save before.
    Gone(&'a [u8]),
}

/// Read `file` in `dir`, and tell `visit` about each key in it and in which database it is.
///
/// Whether the file is still what the save has written is only known at the end. So if there is a problem
/// with it, what `visit` has seen may be wrong. It is never more than what is in the file, though.
pub(crate) fn read(
    dir: &Path,
    file: DataFile<'_>,
    mut visit: impl FnMut(u32, Change<'_>),
) -> Result<(), FileProblem> {
    let mut reader = Reader::open(dir, file).map_err(|error| problem(&error))?;
    let mut is_complete = true;
    while is_complete && reader.unread() > 0 {
        is_complete = reader.read_one(file, &mut visit).is_some();
    }
    match reader.error {
        Some(error) => Err(problem(&error)),
        None if is_complete && reader.crc.value() == file.crc() => Ok(()),
        None => Err(FileProblem::Damaged),
    }
}

fn problem(error: &io::Error) -> FileProblem {
    match error.kind() {
        io::ErrorKind::NotFound => FileProblem::Missing,
        // It is not what the save has written.
        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData => FileProblem::Damaged,
        _ => FileProblem::Unreadable(error.to_string()),
    }
}

/// Reads a file from the beginning to the end.
struct Reader {
    file: File,
    has_long_records: bool,
    /// A part of the file. Only what is from `at` to `end` was not taken yet.
    buffer: Vec<u8>,
    at: usize,
    end: usize,
    /// How much of the file comes after that part.
    left: u64,
    /// The CRC up to there.
    crc: Crc32,
    /// Why nothing more can be read.
    error: Option<io::Error>,
}

impl Reader {
    /// Open `file` in `dir`, and check that it has the right header.
    fn open(dir: &Path, file: DataFile<'_>) -> io::Result<Self> {
        let mut opened = File::open(dir.join(file.name()))?;
        let mut header = file.header(VERSION);
        opened.read_exact(&mut header)?;
        let has_long_records = header == file.header(VERSION_WITH_LONG_RECORDS);
        if !has_long_records && header != file.header(VERSION) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let size = opened.metadata()?.len();
        Ok(Reader {
            file: opened,
            has_long_records,
            buffer: Vec::new(),
            at: 0,
            end: 0,
            left: size.saturating_sub(header.len() as u64),
            crc: Crc32::new(),
            error: None,
        })
    }

    /// How much of the file was not taken yet.
    fn unread(&self) -> u64 {
        self.left + (self.end - self.at) as u64
    }

    /// Read the next record and show it to `visit`. `None` if the file is not what it should be.
    fn read_one(
        &mut self,
        file: DataFile<'_>,
        visit: &mut impl FnMut(u32, Change<'_>),
    ) -> Option<()> {
        let is_delta = matches!(file, DataFile::Delta(_));
        let tag = if is_delta { self.take_u8()? } else { PUT };
        let db = self.take_u32()?;
        match tag {
            PUT => {
                if is_delta {
                    // The record has the key, too.
                    self.skip_string()?;
                }
                let len = match self.take_u32()? {
                    LONG if self.has_long_records => self.take_u64()?,
                    len => len.into(),
                };
                let after = self.unread().checked_sub(len)?;
                let record = RecordInFile {
                    reader: self,
                    after,
                };
                visit(db, Change::Put(record));
                self.skip_bytes(self.unread() - after)
            }
            GONE => {
                visit(db, Change::Gone(self.take_string()?));
                Some(())
            }
            _ => None,
        }
    }

    /// Read more of the file, until there are `count` bytes in the buffer that were not taken yet.
    #[cold]
    fn fill(&mut self, count: usize) -> Option<()> {
        if count as u64 > self.unread() || self.error.is_some() {
            return None;
        }
        self.buffer.copy_within(self.at..self.end, 0);
        (self.at, self.end) = (0, self.end - self.at);
        // It gets larger for a long string, and then smaller again.
        let size = count.max(BUFFER);
        if self.buffer.len() != size {
            self.buffer.resize(size, 0);
            self.buffer.shrink_to_fit();
        }
        let mut room = &mut self.buffer[self.end..];
        if room.len() as u64 > self.left {
            room = &mut room[..self.left as usize];
        }
        if let Err(error) = self.file.read_exact(room) {
            self.error = Some(error);
            return None;
        }
        self.crc.update(room);
        self.left -= room.len() as u64;
        self.end += room.len();
        Some(())
    }
}

impl RecordSource for Reader {
    fn take_bytes(&mut self, count: usize) -> Option<&[u8]> {
        if self.end - self.at < count {
            self.fill(count)?;
        }
        let from = self.at;
        self.at += count;
        Some(&self.buffer[from..self.at])
    }

    fn skip_bytes(&mut self, mut count: u64) -> Option<()> {
        while count > 0 {
            if self.at == self.end {
                self.fill(1)?;
            }
            let there = (self.end - self.at) as u64;
            let skipped = count.min(there);
            self.at += skipped as usize;
            count -= skipped;
        }
        Some(())
    }

    fn is_at_end(&self) -> bool {
        self.unread() == 0
    }
}

/// The rest of a record in a file.
pub(crate) struct RecordInFile<'a> {
    reader: &'a mut Reader,
    /// How much of the file comes after the record.
    after: u64,
}

impl RecordInFile<'_> {
    fn left(&self) -> u64 {
        self.reader.unread() - self.after
    }
}

impl RecordSource for RecordInFile<'_> {
    fn take_bytes(&mut self, count: usize) -> Option<&[u8]> {
        if count as u64 > self.left() {
            return None;
        }
        self.reader.take_bytes(count)
    }

    fn skip_bytes(&mut self, count: u64) -> Option<()> {
        if count > self.left() {
            return None;
        }
        self.reader.skip_bytes(count)
    }

    fn is_at_end(&self) -> bool {
        self.left() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_repl::RecordHead;
    use ironcache_store::KvObj;
    use std::path::PathBuf;

    /// What is expected in a file: the database, the key, and the value if there is one.
    type Expected = Vec<(u32, Vec<u8>, Option<Vec<u8>>)>;

    /// An empty directory for one test.
    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("icpersist-data-{tag}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn names_in(dir: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(dir).unwrap();
        let mut names: Vec<_> = entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort_unstable();
        names
    }

    fn shard_file() -> ShardManifestEntry {
        ShardManifestEntry {
            shard: 3,
            file: "full".to_owned(),
            keys: 0,
            crc: 0,
        }
    }

    fn delta_file() -> DeltaManifestEntry {
        DeltaManifestEntry {
            shard: 3,
            file: "delta".to_owned(),
            puts: 0,
            tombstones: 0,
            crc: 0,
            base_epoch: 7,
            delta_epoch: 2,
        }
    }

    /// Write `contents` to both kinds of files. A record that is as long as `long_from` is a long one.
    fn write(
        dir: &Path,
        contents: &Expected,
        long_from: u64,
    ) -> (ShardManifestEntry, DeltaManifestEntry) {
        let (mut full, mut delta) = (shard_file(), delta_file());
        let mut full_out = Writer::create(dir, DataFile::Shard(&full)).unwrap();
        let mut delta_out = Writer::create(dir, DataFile::Delta(&delta)).unwrap();
        full_out.long_from = long_from;
        delta_out.long_from = long_from;
        for (db, key, value) in contents {
            if let Some(value) = value {
                let entry = Entry::from_kvobj(KvObj::from_bytes(key, value, None));
                full_out.put(*db, &entry).unwrap();
                delta_out.put_change(*db, &entry).unwrap();
            } else {
                delta_out.put_gone(*db, key).unwrap();
            }
        }
        full.crc = full_out.finish().unwrap();
        delta.crc = delta_out.finish().unwrap();
        (full, delta)
    }

    /// Read `file`, but only the values that `wants` asks for by their place in it.
    fn contents_of(
        dir: &Path,
        file: DataFile<'_>,
        wants: impl Fn(usize) -> bool,
    ) -> Result<Expected, FileProblem> {
        let mut found = Vec::new();
        read(dir, file, |db, change| {
            let (key, value) = match change {
                Change::Gone(key) => (key.to_vec(), None),
                Change::Put(_) if !wants(found.len()) => (b"skipped".to_vec(), None),
                Change::Put(mut record) => {
                    let Some(head) = RecordHead::read(&mut record) else {
                        return;
                    };
                    let value = head.read_value(&mut record);
                    let value =
                        value.map(|value| Entry::from_kvobj(value).str_value_bytes().to_vec());
                    (head.key.to_vec(), value)
                }
            };
            found.push((db, key, value));
        })?;
        Ok(found)
    }

    #[test]
    fn a_file_is_read_as_it_was_written() {
        let dir = temp_dir("round-trip");
        let lengths = [
            0,
            1,
            100,
            BUFFER - 50,
            BUFFER,
            3 * BUFFER + 1,
            5,
            BUFFER - 1,
            7,
        ];
        let mut expected: Expected = Vec::new();
        for (i, length) in lengths.into_iter().enumerate() {
            for j in 0..10 {
                // Every record begins somewhere else in the buffer.
                let key = format!("{i}-{}", "k".repeat(j * 11)).into_bytes();
                let value = (j != 4).then(|| vec![b'a' + i as u8; if j == 5 { length } else { j }]);
                expected.push((j as u32, key, value));
            }
        }
        let (full, delta) = write(&dir, &expected, LONG.into());
        assert_eq!(names_in(&dir), ["delta", "full"]);
        for wanted in [1, 2, 7, usize::MAX] {
            let wants = |i: usize| (i + 1) % wanted == 0;
            let as_wanted = |expected: &Expected| {
                let mut expected = expected.clone();
                for (i, (_, key, value)) in expected.iter_mut().enumerate() {
                    if value.is_some() && !wants(i) {
                        (*key, *value) = (b"skipped".to_vec(), None);
                    }
                }
                expected
            };
            let found = contents_of(&dir, DataFile::Delta(&delta), wants).unwrap();
            assert!(found == as_wanted(&expected), "{wanted}");
            let mut expected = expected.clone();
            expected.retain(|(_, _, value)| value.is_some());
            let found = contents_of(&dir, DataFile::Shard(&full), wants).unwrap();
            assert!(found == as_wanted(&expected), "{wanted}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Nobody waits for a record of 4 GiB here. So records count as long ones when they have 100 bytes.
    #[test]
    fn the_length_of_a_long_record_is_a_long_number() {
        let dir = temp_dir("long-records");
        let version_of = |name: &str| std::fs::read(dir.join(name)).unwrap()[4];
        let mut expected: Expected = (0..200usize)
            .map(|i| (0, format!("key-{i}").into_bytes(), Some(vec![b'x'; i])))
            .collect();
        let (full, delta) = write(&dir, &expected, 100);
        for file in [DataFile::Shard(&full), DataFile::Delta(&delta)] {
            assert_eq!(version_of(file.name()), 2, "older versions cannot read it");
            assert!(contents_of(&dir, file, |_| true) == Ok(expected.clone()));
            assert_eq!(contents_of(&dir, file, |_| false).unwrap().len(), 200);
            // And they do not even try.
            let path = dir.join(file.name());
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[4] = 1;
            std::fs::write(&path, bytes).unwrap();
            assert_eq!(contents_of(&dir, file, |_| true), Err(FileProblem::Damaged));
        }
        expected.truncate(50);
        let (full, delta) = write(&dir, &expected, 100);
        for file in [DataFile::Shard(&full), DataFile::Delta(&delta)] {
            assert_eq!(version_of(file.name()), 1, "they can read this one");
            assert!(contents_of(&dir, file, |_| true) == Ok(expected.clone()));
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_file_that_has_changed_is_damaged() {
        let dir = temp_dir("damaged");
        let contents: Expected = vec![
            (0, b"key".to_vec(), Some(b"value".to_vec())),
            (1, b"gone".to_vec(), None),
            (2, b"number".to_vec(), Some(b"123".to_vec())),
        ];
        let (full, delta) = write(&dir, &contents, LONG.into());
        for file in [DataFile::Shard(&full), DataFile::Delta(&delta)] {
            let path = dir.join(file.name());
            let whole = std::fs::read(&path).unwrap();
            let expect_damaged = |bytes: &[u8], what: &str| {
                std::fs::write(&path, bytes).unwrap();
                let found = contents_of(&dir, file, |_| true);
                assert_eq!(found, Err(FileProblem::Damaged), "{what}");
            };
            for at in 0..whole.len() {
                expect_damaged(&whole[..at], &format!("cut off at {at}"));
                for change in [1, 0x40, 0xFF] {
                    let mut changed = whole.clone();
                    changed[at] ^= change;
                    expect_damaged(&changed, &format!("changed at {at}: {change}"));
                }
            }
            expect_damaged(&[&whole[..], b"\0"].concat(), "one byte more");
            std::fs::write(&path, &whole).unwrap();
            assert!(contents_of(&dir, file, |_| true).is_ok());
            std::fs::remove_file(&path).unwrap();
            let found = contents_of(&dir, file, |_| true);
            assert_eq!(found, Err(FileProblem::Missing));
        }
        // It is the file of another shard, or of another delta.
        let (mut full, mut delta) = write(&dir, &contents, LONG.into());
        full.shard = 4;
        delta.delta_epoch = 3;
        for file in [DataFile::Shard(&full), DataFile::Delta(&delta)] {
            let found = contents_of(&dir, file, |_| true);
            assert_eq!(found, Err(FileProblem::Damaged));
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_save_that_is_given_up_leaves_no_file() {
        let dir = temp_dir("given-up");
        let full = shard_file();
        let mut out = Writer::create(&dir, DataFile::Shard(&full)).unwrap();
        let entry = Entry::from_kvobj(KvObj::from_bytes(b"key", &[0; 1_000], None));
        for _ in 0..1_000 {
            out.put(0, &entry).unwrap();
        }
        assert_eq!(names_in(&dir), ["full.tmp"]);
        drop(out);
        assert_eq!(names_in(&dir), [""; 0]);
        std::fs::remove_dir_all(&dir).ok();
    }
}

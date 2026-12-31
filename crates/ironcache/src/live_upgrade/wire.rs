// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the two processes of a live upgrade say to each other over the unix socket.
//!
//! Every shard has a connection of its own. The new process opens it, and says which shard it is for. Then the
//! old one sends the data of that shard, and now and then a question, whose answer it waits for.
//!
//! | from | what |
//! |---|---|
//! | new | `ICHO` `[shard u32]` |
//! | old | `ICHO` `[version u16]` `[count u8]`, and so many settings: `[name]` `[value]` |
//! | old | `[1]` `[db u32]` `[record]`: a key with its value |
//! | old | `[2]` `[db u32]` `[key]`: a key that is gone |
//! | old | `[3]`, `[4]` or `[5]`: [`Question::Stage`], [`Question::Cutover`] or [`Question::Commit`] |
//! | old | `[6]` `[db u32]`: all keys of this database are gone |
//! | new | `[1]`: done |
//! | new | `[2]`: not done yet |
//! | new | `[3]` `[text]`: why it gives up |
//!
//! Numbers are little-endian. A name, a text or a key is its length as a u32 and then its bytes. A record is
//! what a snapshot has for a key, too ([`ironcache_repl::kvcodec`]).
//!
//! The first two of these must stay as they are, because that is how two versions find out that they do not
//! understand each other. If anything else changes, there has to be another [`VERSION`].
//!
//! There are no checksums: all of this stays in the memory of one machine.

use std::io::{self, Read, Write};

use ironcache_repl::{RecordHead, RecordSource, write_entry};
use ironcache_store::{Entry, KvObj};

/// What both sides begin with.
const GREETING: [u8; 4] = *b"ICHO";

/// The version of everything that comes after the greetings. Version 1 had a socket for each shard, and version 2
/// had no [`EMPTIED`].
const VERSION: u16 = 3;

// What the old process sends.
const PUT: u8 = 1;
const GONE: u8 = 2;
const STAGE: u8 = 3;
const CUTOVER: u8 = 4;
const COMMIT: u8 = 5;
const EMPTIED: u8 = 6;

// What the new one answers.
const DONE: u8 = 1;
const BUSY: u8 = 2;
const FAILED: u8 = 3;

/// How much the new process reads at a time.
const BUFFER: usize = 256 * 1024;

/// The name of a setting, and its value.
pub type Setting = (String, String);

/// How the new process begins the connection for `shard`.
#[must_use]
pub fn introduction(shard: u32) -> [u8; 8] {
    let mut bytes = [0; 8];
    let (greeting, number) = bytes.split_at_mut(GREETING.len());
    greeting.copy_from_slice(&GREETING);
    number.copy_from_slice(&shard.to_le_bytes());
    bytes
}

/// The shard that an [`introduction`] is for. `None`: it is not one.
#[must_use]
pub fn introduced([a, b, c, d, shard @ ..]: [u8; 8]) -> Option<u32> {
    ([a, b, c, d] == GREETING).then(|| u32::from_le_bytes(shard))
}

/// What the old process asks. The new one says that it is done, or why it gives up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Question {
    /// Do you understand me, and do you have these settings, too? That is always the first one.
    Hello(Vec<Setting>),
    /// Get safe what you have so far. There is more to come.
    Stage,
    /// Get the rest safe. That was everything, and I do not take writes any more.
    Cutover,
    /// Take over.
    Commit,
}

impl Question {
    /// Write it to `out`.
    ///
    /// # Errors
    ///
    /// Those of `out`.
    pub fn write(&self, out: &mut impl Write) -> io::Result<()> {
        let tag = match self {
            Question::Hello(settings) => {
                out.write_all(&GREETING)?;
                out.write_all(&VERSION.to_le_bytes())?;
                out.write_all(&[settings.len() as u8])?;
                return settings.iter().try_for_each(|(name, value)| {
                    write_string(out, name.as_bytes())?;
                    write_string(out, value.as_bytes())
                });
            }
            Question::Stage => STAGE,
            Question::Cutover => CUTOVER,
            Question::Commit => COMMIT,
        };
        out.write_all(&[tag])
    }
}

/// Write to `out` what is at a key of the database `db`.
///
/// # Errors
///
/// Those of `out` and of [`write_entry`].
pub fn put(out: &mut impl Write, db: u32, entry: &Entry) -> io::Result<()> {
    out.write_all(&[PUT])?;
    out.write_all(&db.to_le_bytes())?;
    write_entry(out, entry)
}

/// Write to `out` that there is nothing at `key` in the database `db`.
///
/// # Errors
///
/// Those of `out`.
pub fn gone(out: &mut impl Write, db: u32, key: &[u8]) -> io::Result<()> {
    out.write_all(&[GONE])?;
    out.write_all(&db.to_le_bytes())?;
    write_string(out, key)
}

/// Write to `out` that there is nothing in the database `db`.
///
/// # Errors
///
/// Those of `out`.
pub fn emptied(out: &mut impl Write, db: u32) -> io::Result<()> {
    out.write_all(&[EMPTIED])?;
    out.write_all(&db.to_le_bytes())
}

fn write_string(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| io::ErrorKind::InvalidData)?;
    out.write_all(&len.to_le_bytes())?;
    out.write_all(bytes)
}

/// Why the new process does not answer, if it has gone without a word.
pub const CLOSED: &str = "the new process has closed the connection";

/// Wait until the new process is done with a question.
///
/// # Errors
///
/// Why it gives up, or that it is gone.
pub fn wait_for_answer(source: &mut impl Read) -> Result<(), String> {
    loop {
        let mut tag = [0];
        if let Err(e) = source.read_exact(&mut tag) {
            return Err(if is_closed(&e) {
                CLOSED.into()
            } else {
                format!("cannot read from the new process: {e}")
            });
        }
        match tag {
            [DONE] => return Ok(()),
            [BUSY] => {}
            [FAILED] => return Err(format!("the new process says: {}", read_text(source))),
            _ => return Err("the new process has given an answer that nobody knows".into()),
        }
    }
}

/// Whether this error only says that the other side has closed the connection. It is another one if that side had
/// not read everything yet, or if this one wanted to write.
#[must_use]
pub fn is_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
    )
}

/// As much of a text as there is.
fn read_text(source: &mut impl Read) -> String {
    let mut len = [0; 4];
    let mut text = Vec::new();
    if source.read_exact(&mut len).is_ok() {
        let len = u32::from_le_bytes(len).min(10_000);
        let _ = source.take(len.into()).read_to_end(&mut text);
    }
    String::from_utf8_lossy(&text).into_owned()
}

/// What the new process answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer<'a> {
    /// It has done what it was asked to do.
    Done,
    /// It is still at it.
    Busy,
    /// It gives up, for this reason.
    Failed(&'a str),
}

impl Answer<'_> {
    /// Write it to `out`.
    ///
    /// # Errors
    ///
    /// Those of `out`.
    pub fn write(self, out: &mut impl Write) -> io::Result<()> {
        match self {
            Answer::Done => out.write_all(&[DONE]),
            Answer::Busy => out.write_all(&[BUSY]),
            Answer::Failed(why) => {
                out.write_all(&[FAILED])?;
                write_string(out, why.as_bytes())
            }
        }
    }
}

/// What the new process gets, after the greeting.
#[derive(Debug)]
pub enum Message {
    /// What is at a key of this database now.
    Put(u32, KvObj),
    /// There is nothing at this key of this database now.
    Gone(u32, Box<[u8]>),
    /// There is nothing in this database now.
    Emptied(u32),
    /// [`Question::Stage`]
    Stage,
    /// [`Question::Cutover`]
    Cutover,
    /// [`Question::Commit`]
    Commit,
}

/// Reads what the old process sends.
#[derive(Debug)]
pub struct Reader<R> {
    source: R,
    /// What has come. Only what is from `at` to `end` was not taken yet.
    buffer: Vec<u8>,
    at: usize,
    end: usize,
    /// Why nothing more comes.
    error: Option<io::Error>,
}

impl<R: Read> Reader<R> {
    /// Read from `source`.
    pub fn new(source: R) -> Self {
        Reader {
            source,
            buffer: Vec::new(),
            at: 0,
            end: 0,
            error: None,
        }
    }

    /// The settings of the old process, which is what it begins with.
    ///
    /// # Errors
    ///
    /// Why this process cannot go on.
    pub fn greeting(&mut self) -> Result<Vec<Setting>, String> {
        let version = self.read_version().ok_or_else(|| self.problem())?;
        if version != VERSION {
            return Err(format!(
                "the old process speaks version {version} of the protocol, and this one version {VERSION}"
            ));
        }
        self.read_settings().ok_or_else(|| self.problem())
    }

    fn read_version(&mut self) -> Option<u16> {
        let is_greeting = self.take_bytes(GREETING.len())? == GREETING;
        let version = self.take_bytes(2)?.try_into().ok()?;
        is_greeting.then(|| u16::from_le_bytes(version))
    }

    fn read_settings(&mut self) -> Option<Vec<Setting>> {
        let count = self.take_u8()?;
        (0..count)
            .map(|_| Some((self.read_name()?, self.read_name()?)))
            .collect()
    }

    fn read_name(&mut self) -> Option<String> {
        self.take_string()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    }

    /// The next message.
    ///
    /// # Errors
    ///
    /// Why this process cannot go on.
    pub fn message(&mut self) -> Result<Message, String> {
        self.read_message().ok_or_else(|| self.problem())
    }

    fn read_message(&mut self) -> Option<Message> {
        Some(match self.take_u8()? {
            PUT => {
                let db = self.take_u32()?;
                let head = RecordHead::read(self)?;
                Message::Put(db, head.read_value(self)?)
            }
            GONE => Message::Gone(self.take_u32()?, self.take_string()?.into()),
            EMPTIED => Message::Emptied(self.take_u32()?),
            STAGE => Message::Stage,
            CUTOVER => Message::Cutover,
            COMMIT => Message::Commit,
            _ => return None,
        })
    }

    /// Why the last thing could not be read.
    fn problem(&self) -> String {
        match &self.error {
            None => "the old process has sent something that this version does not know".into(),
            Some(e) if is_closed(e) => "the old process has closed the connection".into(),
            Some(e) => format!("cannot read from the old process: {e}"),
        }
    }

    /// Wait until there are `count` bytes that were not taken yet. It may be more, but nobody waits for that.
    #[cold]
    fn fill(&mut self, count: usize) -> Option<()> {
        self.buffer.copy_within(self.at..self.end, 0);
        (self.at, self.end) = (0, self.end - self.at);
        // It gets larger for a long string, and then smaller again.
        let size = count.max(BUFFER);
        if self.buffer.len() > size {
            self.buffer.truncate(size);
            self.buffer.shrink_to_fit();
        }
        self.buffer.reserve_exact(size - self.buffer.len());
        while self.end < count && self.error.is_none() {
            if self.end == self.buffer.len() {
                // The system only gives the memory when something is written there. So this takes no more than what has
                // come, and the old process can see in time whether there is enough for it.
                let len = size.min(self.end + BUFFER);
                self.buffer.resize(len, 0);
            }
            match self.source.read(&mut self.buffer[self.end..]) {
                Ok(0) => self.error = Some(io::ErrorKind::UnexpectedEof.into()),
                Ok(more) => self.end += more,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => self.error = Some(e),
            }
        }
        (self.end >= count).then_some(())
    }
}

impl<R: Read> RecordSource for Reader<R> {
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

    /// What comes after a record is the next message.
    fn is_at_end(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_repl::encode_kvobj;
    use ironcache_storage::{EncodingThresholds, NewValueOwned, UnixMillis};

    /// Gives what it has in pieces of these sizes, one after the other and then again.
    struct InPieces<'a> {
        bytes: &'a [u8],
        sizes: Vec<usize>,
        at: usize,
    }

    impl<'a> InPieces<'a> {
        fn new(bytes: &'a [u8], sizes: &[usize]) -> Self {
            InPieces {
                bytes,
                sizes: sizes.to_vec(),
                at: 0,
            }
        }
    }

    impl Read for InPieces<'_> {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            let size = self.sizes[self.at % self.sizes.len()].min(out.len());
            self.at += 1;
            self.bytes.read(&mut out[..size])
        }
    }

    fn settings() -> Vec<Setting> {
        vec![
            ("shards".to_owned(), "4".to_owned()),
            ("bind".to_owned(), String::new()),
        ]
    }

    /// One object of each type, and one whose value does not fit into the buffer.
    fn objects() -> Vec<KvObj> {
        let text = |text: &str| text.as_bytes().to_vec();
        let values = [
            NewValueOwned::Int(-7),
            NewValueOwned::Bytes(vec![b'x'; BUFFER + 1000].into()),
            NewValueOwned::list(vec![text("a"), text(""), text("a")]),
            NewValueOwned::hash(vec![(text("field"), text("value"))]),
            NewValueOwned::set(vec![text("one"), text("two")]),
            NewValueOwned::zset(vec![(text("low"), -1.5), (text("high"), 2.0)]),
        ];
        let thresholds = EncodingThresholds::defaults();
        let object = |(i, value): (usize, NewValueOwned)| {
            let expire_at = (i % 2 == 0).then_some(UnixMillis(1_000 + i as u64));
            let key = format!("key-{i}");
            KvObj::from_new_owned(key.as_bytes(), value, expire_at, &thresholds)
        };
        values.into_iter().enumerate().map(object).collect()
    }

    /// Everything that the old process can send.
    fn conversation() -> Vec<u8> {
        let mut out = Vec::new();
        Question::Hello(settings()).write(&mut out).unwrap();
        for (db, object) in objects().into_iter().enumerate() {
            put(&mut out, db as u32, &Entry::from_kvobj(object)).unwrap();
        }
        Question::Stage.write(&mut out).unwrap();
        gone(&mut out, 7, b"no more").unwrap();
        emptied(&mut out, 3).unwrap();
        Question::Cutover.write(&mut out).unwrap();
        Question::Commit.write(&mut out).unwrap();
        out
    }

    /// The same message in words, so that two of them can be compared.
    fn words(message: &Message) -> String {
        match message {
            Message::Put(db, object) => format!("put {db} {:?}", encode_kvobj(object)),
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn the_new_process_gets_what_the_old_one_sends() {
        let mut expected: Vec<String> = objects()
            .into_iter()
            .enumerate()
            .map(|(db, object)| words(&Message::Put(db as u32, object)))
            .collect();
        let after = [
            Message::Stage,
            Message::Gone(7, b"no more".as_slice().into()),
            Message::Emptied(3),
            Message::Cutover,
            Message::Commit,
        ];
        expected.extend(after.iter().map(words));

        let sent = conversation();
        for sizes in [&[1][..], &[1, 2, 3, 100_000], &[usize::MAX]] {
            let mut reader = Reader::new(InPieces::new(&sent, sizes));
            assert_eq!(reader.greeting(), Ok(settings()));
            for expected in &expected {
                assert_eq!(&words(&reader.message().unwrap()), expected);
            }
            assert_eq!(reader.buffer.len(), BUFFER, "it has become smaller again");
            let error = reader.message().unwrap_err();
            assert_eq!(error, "the old process has closed the connection");
        }
    }

    /// Whatever has not come completely is not a message.
    #[test]
    fn what_is_cut_off_is_an_error() {
        let sent = conversation();
        let messages = |sent: &[u8]| -> usize {
            let mut reader = Reader::new(sent);
            if reader.greeting().is_err() {
                return 0;
            }
            let mut messages = 1;
            let error = loop {
                match reader.message() {
                    Ok(_) => messages += 1,
                    Err(error) => break error,
                }
            };
            assert_eq!(error, "the old process has closed the connection");
            messages
        };
        // Every place near the beginning and the end, and some of those within the long value.
        let is_near = |at: usize| at < 500 || sent.len() - at < 500;
        let places = (0..sent.len()).filter(|&at| is_near(at) || at % 997 == 0);
        let found: Vec<usize> = places.map(|at| messages(&sent[..at])).collect();
        assert!(found.is_sorted());
        assert_eq!((found[0], found.last()), (0, Some(&11)));
        assert_eq!(messages(&sent), 12);
    }

    #[test]
    fn a_long_value_takes_no_memory_before_it_is_there() {
        let sent = vec![1; 3 * BUFFER];
        let mut reader = Reader::new(&sent[..]);
        assert_eq!(reader.take_bytes(100 * BUFFER), None);
        assert_eq!(reader.buffer.len(), 4 * BUFFER);
        // It does not have to move while it gets larger.
        assert!(reader.buffer.capacity() >= 100 * BUFFER);
    }

    #[test]
    fn a_long_value_does_not_keep_its_memory() {
        let sent = vec![1; 12 * BUFFER];
        let mut reader = Reader::new(&sent[..]);
        assert_eq!(reader.take_bytes(10 * BUFFER).unwrap().len(), 10 * BUFFER);
        assert!(reader.buffer.capacity() >= 10 * BUFFER);
        assert_eq!(reader.take_bytes(BUFFER).unwrap().len(), BUFFER);
        assert!(reader.buffer.capacity() < 2 * BUFFER);
    }

    #[test]
    fn another_version_is_noticed() {
        let mut sent = conversation();
        sent[4] = 9;
        let error = Reader::new(&sent[..]).greeting().unwrap_err();
        assert!(error.contains("version 9") && error.contains("version 3"));

        for not_ours in [
            &b"HELO\x03\x00\x00"[..],
            b"ICHO\x03\x00\x01\x01\x00\x00\x00a\x63",
        ] {
            assert!(Reader::new(not_ours).greeting().is_err());
        }
        let error = Reader::new(&[77u8][..]).message().unwrap_err();
        assert!(error.contains("does not know"), "{error}");
    }

    #[test]
    fn a_shard_introduces_itself() {
        assert_eq!(introduced(introduction(0x0102_0304)), Some(0x0102_0304));
        assert_eq!(introduced(*b"ICHO\x03\0\0\0"), Some(3));
        assert_eq!(introduced(*b"ECHO\x03\0\0\0"), None);
    }

    #[test]
    fn the_old_process_waits_for_the_answer() {
        let answers = |answers: &[Answer<'_>]| {
            let mut out = Vec::new();
            for answer in answers {
                answer.write(&mut out).unwrap();
            }
            out
        };
        let mut said = &answers(&[Answer::Busy, Answer::Busy, Answer::Done, Answer::Done])[..];
        assert_eq!(wait_for_answer(&mut said), Ok(()));
        assert_eq!(wait_for_answer(&mut said), Ok(()));
        let error = wait_for_answer(&mut said).unwrap_err();
        assert_eq!(error, "the new process has closed the connection");

        let mut said = &answers(&[Answer::Busy, Answer::Failed("no room on the disk")])[..];
        let error = wait_for_answer(&mut said).unwrap_err();
        assert_eq!(error, "the new process says: no room on the disk");

        // It may have ended before it could say everything.
        let mut said = &answers(&[Answer::Failed("no room on the disk")])[..12];
        let error = wait_for_answer(&mut said).unwrap_err();
        assert_eq!(error, "the new process says: no room");
        assert!(wait_for_answer(&mut &[9u8][..]).is_err());
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a shard of the old process does in a live upgrade, while it goes on serving its clients.
//!
//! A [`Task`] on the thread of the shard finds out what has to be sent, and a thread of its own does everything
//! with the connection. So the shard never waits for the new process.

use std::io::{self, BufWriter, Read, Write};
use std::mem::take;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ironcache_env::{Clock as _, SystemEnv};
use ironcache_server::dispatch::ServerContext;
use ironcache_storage::UnixMillis;
use ironcache_store::{BeginsWith, FollowerId, FrozenSlot, News};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::yield_now;

use super::wire::{self, Question};
use crate::coordinator::this_shards_store;
use crate::locks::{self, Access, LockSet};
use crate::serve::set_shard_loading;

/// What has changed is sent in pieces of about this size.
const PIECE: usize = 64 * 1024;

/// So many of them can wait for the thread of the connection, or so many tables.
const PIECES: usize = 4;

/// How far an upgrade is. The main thread decides that ([`super::old`]), and every shard does its part of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Send everything.
    Copy,
    /// Send what has changed since the last time.
    Round,
    /// Take no more writes, and send the rest.
    LastRound,
    /// Have the new process take over.
    Commit,
    /// Go on as before, there is no upgrade.
    CalledOff,
}

/// The part of an upgrade that one shard does.
#[derive(Debug)]
pub struct Task {
    shard: usize,
    line: mpsc::Sender<Job>,
    phases: watch::Receiver<Phase>,
    /// This says when the shard is done with a phase, or why there can't be an upgrade. After that the shard only
    /// waits for the end of it, and when it is as it was before, this is dropped.
    reports: mpsc::UnboundedSender<Result<(), String>>,
}

impl Task {
    /// The part of `shard`, whose connection is served by the thread behind `line` ([`open_line`]).
    #[must_use]
    pub fn new(
        shard: usize,
        line: mpsc::Sender<Job>,
        phases: watch::Receiver<Phase>,
        reports: mpsc::UnboundedSender<Result<(), String>>,
    ) -> Self {
        Task {
            shard,
            line,
            phases,
            reports,
        }
    }

    /// Do it. This has to run on the shard. It comes to an end if the upgrade is called off: otherwise the process
    /// ends.
    pub async fn run(mut self, ctx: ServerContext) {
        let store = this_shards_store(&ctx);
        let follower = store.borrow_mut().follow(BeginsWith::Nothing);
        let handed_over = self.hand_over(&ctx, follower).await;
        store.borrow_mut().unfollow(follower);
        if let Err(why) = handed_over {
            let _ = self
                .reports
                .send(Err(format!("shard {}: {why}", self.shard)));
        }
        // An error means that nobody runs the upgrade any more.
        let _ = self
            .phases
            .wait_for(|phase| *phase == Phase::CalledOff)
            .await;
        set_shard_loading(false);
    }

    /// Do one phase after the other, until the upgrade is called off or something goes wrong.
    async fn hand_over(&mut self, ctx: &ServerContext, follower: FollowerId) -> Result<(), String> {
        self.ask(Question::Hello(super::settings(ctx))).await?;
        loop {
            let phase = *self.phases.borrow_and_update();
            match phase {
                Phase::Copy | Phase::Round => {
                    self.send_news(ctx, follower).await?;
                    self.ask(Question::Stage).await?;
                }
                Phase::LastRound => {
                    // What has already begun, such as a transaction, comes to its end first.
                    let turn = locks::take(LockSet::whole(Access::Read)).await;
                    set_shard_loading(true);
                    drop(turn);
                    self.send_news(ctx, follower).await?;
                    self.ask(Question::Cutover).await?;
                }
                Phase::Commit => self.ask(Question::Commit).await?,
                Phase::CalledOff => return Ok(()),
            }
            let _ = self.reports.send(Ok(()));
            if self.phases.changed().await.is_err() {
                return Ok(());
            }
        }
    }

    /// Send everything that the new process does not have yet. The clients of this shard are served in between.
    async fn send_news(&self, ctx: &ServerContext, follower: FollowerId) -> Result<(), String> {
        let store = this_shards_store(ctx);
        let mut piece = Vec::new();
        loop {
            let news = store.borrow_mut().take_news(follower);
            let Some(News {
                emptied,
                table,
                changed,
            }) = news
            else {
                return Err("its data was replaced".to_owned());
            };
            let now = now();
            for db in emptied {
                wire::emptied(&mut piece, db).map_err(|e| cannot_send(&e))?;
            }
            let is_last = table.is_none();
            if let Some(table) = table {
                // As for a snapshot: what is in it stays the same, whatever the clients do.
                self.do_later(Job::Send(take(&mut piece))).await;
                self.do_later(Job::Table(table, now)).await;
                yield_now().await;
            }
            for (db, key) in changed.iter() {
                let written = match store.borrow().peek(db, key) {
                    Some(entry) if !entry.is_expired(now) => wire::put(&mut piece, db, entry),
                    _ => wire::gone(&mut piece, db, key),
                };
                written.map_err(|e| cannot_send(&e))?;
                if piece.len() >= PIECE {
                    self.do_later(Job::Send(take(&mut piece))).await;
                    yield_now().await;
                }
            }
            if is_last {
                self.do_later(Job::Send(piece)).await;
                return Ok(());
            }
        }
    }

    /// Ask the new process, and wait until it is done with that.
    async fn ask(&self, question: Question) -> Result<(), String> {
        let (tell, answer) = oneshot::channel();
        self.do_later(Job::Ask(question, tell)).await;
        let gone = |_| Err("the thread of the connection is gone".to_owned());
        answer.await.unwrap_or_else(gone)
    }

    /// Give the thread of the connection something to do. If it is gone, the next question has no answer.
    async fn do_later(&self, job: Job) {
        if !matches!(&job, Job::Send(bytes) if bytes.is_empty()) {
            let _ = self.line.send(job).await;
        }
    }
}

fn now() -> UnixMillis {
    UnixMillis(SystemEnv::new().now_unix_millis())
}

fn cannot_send(error: &io::Error) -> String {
    format!("cannot send to the new process: {error}")
}

/// What the thread of a connection has to do.
pub enum Job {
    /// Send what is in this table, except for what has expired by then, and let go of it.
    Table(FrozenSlot, UnixMillis),
    /// Send this.
    Send(Vec<u8>),
    /// Ask this, and pass on the answer.
    Ask(Question, oneshot::Sender<Result<(), String>>),
}

/// Start the thread that does everything with the `connection` for the data of `shard`. It ends when nobody can give
/// it anything to do any more. `moved` counts the bytes in both directions, and `cpus` is what the thread may use
/// ([`crate::affinity`]).
///
/// # Errors
///
/// There can't be another thread.
pub fn open_line(
    shard: usize,
    connection: UnixStream,
    moved: Arc<AtomicU64>,
    cpus: &str,
) -> io::Result<mpsc::Sender<Job>> {
    let (line, jobs) = mpsc::channel(PIECES);
    let cpus = cpus.to_owned();
    let connection = Counted { connection, moved };
    std::thread::Builder::new()
        .name(format!("ic-upgrade-{shard}"))
        .spawn(move || {
            crate::affinity::apply_persist_pin(&cpus);
            let out = BufWriter::with_capacity(PIECE, connection);
            Line { out, failed: None }.run(jobs);
        })?;
    Ok(line)
}

/// A connection to the new process.
struct Line {
    out: BufWriter<Counted>,
    /// Why it cannot be used any more.
    failed: Option<String>,
}

impl Line {
    fn run(mut self, mut jobs: mpsc::Receiver<Job>) {
        while let Some(job) = jobs.blocking_recv() {
            match job {
                Job::Table(table, now) => self.write(|out| send_table(out, &table, now)),
                Job::Send(bytes) => self.write(|out| out.write_all(&bytes)),
                Job::Ask(question, tell) => {
                    let _ = tell.send(self.ask(&question));
                }
            }
        }
    }

    /// Write something, if it still makes sense.
    fn write(&mut self, write: impl FnOnce(&mut BufWriter<Counted>) -> io::Result<()>) {
        if self.failed.is_some() {
            return;
        }
        let Err(e) = write(&mut self.out) else { return };
        // If the new process has given up, it has said why.
        let told = wire::is_closed(&e).then(|| wire::wait_for_answer(self.out.get_mut()));
        let why = match told {
            Some(Err(why)) => why,
            _ => cannot_send(&e),
        };
        self.failed = Some(why);
    }

    fn ask(&mut self, question: &Question) -> Result<(), String> {
        self.write(|out| {
            question.write(out)?;
            out.flush()
        });
        match &self.failed {
            Some(why) => Err(why.clone()),
            None => wire::wait_for_answer(self.out.get_mut()),
        }
    }
}

fn send_table(out: &mut impl Write, table: &FrozenSlot, now: UnixMillis) -> io::Result<()> {
    let mut entries = table.entries().filter(|entry| !entry.is_expired(now));
    entries.try_for_each(|entry| wire::put(out, table.db(), entry))
}

/// A connection that counts what goes through.
struct Counted {
    connection: UnixStream,
    moved: Arc<AtomicU64>,
}

impl Counted {
    fn count(&self, bytes: usize) -> usize {
        self.moved.fetch_add(bytes as u64, Ordering::Relaxed);
        bytes
    }
}

impl Read for Counted {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.connection.read(bytes)?;
        Ok(self.count(count))
    }
}

impl Write for Counted {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = self.connection.write(bytes)?;
        Ok(self.count(count))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.connection.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::run_transaction;
    use crate::live_upgrade::new::receive;
    use crate::live_upgrade::save::TakeoverSave;
    use crate::live_upgrade::settings;
    use crate::live_upgrade::wire::{Answer, Message, Reader};
    use crate::persist::PersistState;
    use crate::serve::{ShardStoreImpl, fresh_shard_store, is_shard_closed};
    use crate::test_support::context_of;
    use ironcache_config::Config;
    use ironcache_persist::{check_snapshot, load_shard};
    use ironcache_protocol::{Request, Value};
    use ironcache_repl::encode_kvobj;
    use ironcache_storage::{ExpireWrite, Keyspace as _, NewValue, Store as _};
    use ironcache_store::Entry;
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::PathBuf;
    use std::thread::JoinHandle;
    use tokio::sync::mpsc::error::TryRecvError;
    use tokio::task::{LocalSet, spawn_local};

    /// Run `test` on a thread of its own. That is the only shard of a server with two databases, and has no
    /// data yet.
    fn on_a_shard<F: Future<Output = ()>>(test: impl FnOnce(ServerContext) -> F + Send + 'static) {
        let shard = move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let ctx = context_of(Config {
                shards: 1,
                databases: 2,
                ..Config::default()
            });
            LocalSet::new().block_on(&runtime, test(ctx));
        };
        std::thread::spawn(shard).join().unwrap();
    }

    /// What is in a store: every key with its deadline, and all that a snapshot has of it.
    type Contents = BTreeMap<(u32, Vec<u8>), (Option<UnixMillis>, Vec<u8>)>;

    fn contents(store: &ShardStoreImpl) -> Contents {
        let item = |(db, entry): (u32, &Entry)| {
            let record = encode_kvobj(&entry.to_kvobj());
            ((db, entry.key().to_vec()), (entry.expire_at(), record))
        };
        store.entries().map(item).collect()
    }

    /// The keys that are not the same in both. It does not matter whether one that has expired is still there.
    fn differences(a: &Contents, b: &Contents) -> BTreeSet<String> {
        let now = now();
        let get = |contents: &Contents, key: &(u32, Vec<u8>)| {
            let found = contents.get(key).cloned();
            found.filter(|(deadline, _)| deadline.is_none_or(|deadline| deadline >= now))
        };
        a.keys()
            .chain(b.keys())
            .filter(|key| get(a, key) != get(b, key))
            .map(|(db, key)| format!("{db} {}", String::from_utf8_lossy(key)))
            .collect()
    }

    /// The upgrade of the shard that this runs on.
    struct Transfer<T> {
        phases: watch::Sender<Phase>,
        reports: mpsc::UnboundedReceiver<Result<(), String>>,
        /// The thread that plays the new process.
        new: JoinHandle<T>,
    }

    impl<T: Send + 'static> Transfer<T> {
        /// Begin it. This is what the new process does.
        fn begin(ctx: &ServerContext, new: impl FnOnce(UnixStream) -> T + Send + 'static) -> Self {
            let (ours, theirs) = UnixStream::pair().unwrap();
            let line = open_line(0, ours, Arc::default(), "").unwrap();
            let phases = watch::Sender::new(Phase::Copy);
            let (report, reports) = mpsc::unbounded_channel();
            let task = Task::new(0, line, phases.subscribe(), report);
            spawn_local(task.run(ctx.clone()));
            Transfer {
                phases,
                reports,
                new: std::thread::spawn(move || new(theirs)),
            }
        }

        fn next(&self, phase: Phase) {
            self.phases.send_replace(phase);
        }

        /// Wait until the shard says that it is done, or why it can't be. Until then, clients do something
        /// (`write`) again and again. `None`: the shard is out of the upgrade.
        async fn report(&mut self, mut write: impl FnMut()) -> Option<Result<(), String>> {
            loop {
                match self.reports.try_recv() {
                    Ok(report) => return Some(report),
                    Err(TryRecvError::Disconnected) => return None,
                    Err(TryRecvError::Empty) => write(),
                }
                yield_now().await;
            }
        }

        async fn call_off(mut self) -> T {
            self.next(Phase::CalledOff);
            while self.report(|| ()).await.is_some() {}
            self.new.join().unwrap()
        }
    }

    /// A new process that takes everything, and then says what it has.
    fn takes_all(ctx: ServerContext) -> impl FnOnce(UnixStream) -> Result<Contents, String> {
        move |link| {
            let mut store = fresh_shard_store(ctx.databases, "noeviction", 0);
            let received = receive(&link, &mut store, &settings(&ctx), None);
            let answer = match &received {
                Ok(()) => Answer::Done,
                Err(why) => Answer::Failed(why),
            };
            // Nobody may be there any more.
            let _ = answer.write(&mut &link);
            received.map(|()| contents(&store))
        }
    }

    /// A new process that takes everything and saves it to `dir`. In the end it says what it has, and what a start
    /// would find in the files.
    fn takes_and_saves(
        ctx: ServerContext,
        dir: PathBuf,
    ) -> impl FnOnce(UnixStream) -> [Contents; 2] {
        move |link| {
            std::fs::create_dir_all(&dir).unwrap();
            let persist = Arc::new(PersistState::in_dir(dir.clone()));
            let save = TakeoverSave::begin(&persist).unwrap();
            let empty = || fresh_shard_store(ctx.databases, "noeviction", 0);
            let (mut store, mut loaded) = (empty(), empty());
            let of_shard = Some(save.of_shard(0));
            receive(&link, &mut store, &settings(&ctx), of_shard).unwrap();
            assert_eq!(store.followers(), 0);
            save.commit(now());
            Answer::Done.write(&mut &link).unwrap();
            save.end();
            let checked = check_snapshot(&dir, ctx.databases, |_| 0);
            assert_eq!(checked.problems, []);
            let found = load_shard(&mut loaded, &dir, &checked, 0, now(), |_| 0);
            assert_eq!(found.problems, []);
            std::fs::remove_dir_all(&dir).ok();
            [contents(&store), contents(&loaded)]
        }
    }

    /// Run a command. Returns `None` if the shard refuses it, and otherwise whether it is not an error.
    fn run(ctx: &ServerContext, db: u32, command: &str) -> Option<bool> {
        let words = command.split(' ');
        let words = words.map(|word| bytes::Bytes::copy_from_slice(word.as_bytes()));
        let request = Request {
            args: words.collect(),
        };
        let replies = run_transaction(ctx, &[], db, &[request], false).ok()?;
        Some(!matches!(replies[0], Value::Error(_)))
    }

    /// What clients do. For each `#` they take one of a few numbers, so it is about the same keys all the time.
    const COMMANDS: [&str; 24] = [
        "SET string:# #",
        "SET string:# # EX 1000",
        "SET string:# # PX 1",
        "APPEND string:# x",
        "PERSIST string:#",
        "RENAME string:# string:#",
        "RPUSH list:# # #",
        "RPUSH list:# # # # word",
        "LPOP list:#",
        "PEXPIRE list:# 1",
        "SADD set:# # #",
        "SADD set:# word-#",
        "SREM set:# #",
        "MOVE set:# 1",
        "HSET hash:# field-# #",
        "HEXPIRE hash:# 1000 FIELDS 1 field-0",
        "HDEL hash:# field-#",
        "COPY hash:# hash:# REPLACE",
        "ZADD zset:# 1.5 member-#",
        "ZREM zset:# member-#",
        "EXPIRE zset:# 1000",
        "DEL string:# list:# set:# hash:# zset:#",
        "FLUSHDB",
        "SWAPDB",
    ];

    /// Clients that do anything. With the same seed they do the same.
    struct Clients {
        ctx: ServerContext,
        random: u64,
        may_flush: bool,
        /// The commands that have worked at least once.
        worked: BTreeSet<&'static str>,
        refused: usize,
    }

    impl Clients {
        fn below(&mut self, limit: usize) -> usize {
            // SplitMix64.
            self.random = self.random.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = self.random;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (mixed ^ (mixed >> 31)) as usize % limit
        }

        fn write(&mut self) {
            let mut form = COMMANDS[self.below(COMMANDS.len())];
            // After one of these, everything has to be sent again.
            let is_rare = matches!(form, "FLUSHDB" | "SWAPDB") && self.below(20) > 0;
            if is_rare || (form == "FLUSHDB" && !self.may_flush) {
                form = COMMANDS[0];
            }
            self.send(form);
        }

        fn send(&mut self, form: &'static str) {
            let mut command = String::new();
            for (i, part) in form.split('#').enumerate() {
                if i > 0 {
                    command.push_str(&self.below(6).to_string());
                }
                command.push_str(part);
            }
            let db = self.below(2) as u32;
            let done = match form {
                "FLUSHDB" | "SWAPDB" if is_shard_closed() => None,
                "FLUSHDB" => {
                    this_shards_store(&self.ctx).borrow_mut().flush_db(db);
                    Some(true)
                }
                "SWAPDB" => {
                    this_shards_store(&self.ctx).borrow_mut().swap_db(0, 1);
                    Some(true)
                }
                _ => run(&self.ctx, db, &command),
            };
            match done {
                Some(true) => {
                    self.worked.insert(form);
                }
                Some(false) => {}
                None => self.refused += 1,
            }
        }
    }

    #[test]
    fn whatever_clients_do_meanwhile_the_new_process_has_the_same_in_the_end() {
        for seed in 1..=8 {
            on_a_shard(move |ctx| async move {
                let mut clients = Clients {
                    ctx: ctx.clone(),
                    random: seed,
                    may_flush: seed % 4 == 0,
                    worked: BTreeSet::new(),
                    refused: 0,
                };
                for _ in 0..2_000 {
                    clients.write();
                }
                // Nobody changes these.
                for n in 0..2_000 {
                    assert_eq!(run(&ctx, n % 2, &format!("SET {n} {n}")), Some(true));
                }

                let dir = format!("ic-upgrade-send-{seed}-{}", std::process::id());
                let dir = std::env::temp_dir().join(dir);
                let mut transfer = Transfer::begin(&ctx, takes_and_saves(ctx.clone(), dir));
                let copied = transfer.report(|| clients.write()).await;
                assert_eq!(copied, Some(Ok(())));
                for round in 0..3 {
                    if round == seed % 3 {
                        clients.send("SWAPDB");
                    } else if clients.may_flush {
                        clients.send("FLUSHDB");
                    }
                    transfer.next(Phase::Round);
                    let sent = transfer.report(|| clients.write()).await;
                    assert_eq!(sent, Some(Ok(())));
                }
                for _ in 0..200 {
                    clients.write();
                }
                assert_eq!(clients.refused, 0);
                let all = COMMANDS.len() - usize::from(!clients.may_flush);
                assert_eq!(clients.worked.len(), all, "{:?}", clients.worked);

                transfer.next(Phase::LastRound);
                let sent = transfer.report(|| clients.write()).await;
                assert_eq!(sent, Some(Ok(())));
                let refused = clients.refused;
                clients.write();
                assert_eq!(clients.refused, refused + 1);
                assert!(run(&ctx, 0, "GET 0").is_some(), "one can still read");
                let ours = contents(&this_shards_store(&ctx).borrow());
                transfer.next(Phase::Commit);
                let has_taken_over = transfer.report(|| clients.write()).await;
                assert_eq!(has_taken_over, Some(Ok(())));

                for theirs in transfer.new.join().unwrap() {
                    let differences = differences(&ours, &theirs);
                    assert!(differences.is_empty(), "seed {seed}: {differences:?}");
                    assert!(clients.may_flush || theirs.len() >= 2_000);
                }
            });
        }
    }

    /// Here they change so much that everything is sent again, and one value is larger than a piece.
    #[test]
    fn clients_can_change_as_much_as_they_like_meanwhile() {
        on_a_shard(|ctx| async move {
            let (store, time) = (this_shards_store(&ctx), now());
            let set = |key: usize, value: &[u8]| {
                let (key, value) = (key.to_string(), NewValue::Bytes(value));
                let mut store = store.borrow_mut();
                store.upsert(0, key.as_bytes(), value, ExpireWrite::Clear, time);
            };
            for n in 0..20_000 {
                set(n, b"before");
            }
            let mut transfer = Transfer::begin(&ctx, takes_all(ctx.clone()));
            assert_eq!(transfer.report(|| ()).await, Some(Ok(())));
            store.borrow_mut().settle();
            assert!(!store.borrow().is_lending(), "no table is shared any more");
            for n in 10_000..100_000 {
                set(n, b"after");
            }
            for n in 0..5_000 {
                store.borrow_mut().delete(0, n.to_string().as_bytes(), time);
            }
            set(0, &vec![b'x'; 3_000_000]);
            for phase in [Phase::Round, Phase::LastRound, Phase::Commit] {
                transfer.next(phase);
                assert_eq!(transfer.report(|| ()).await, Some(Ok(())));
            }
            let theirs = transfer.new.join().unwrap().unwrap();
            assert_eq!(theirs.len(), 95_001);
            let differences = differences(&contents(&store.borrow()), &theirs);
            assert!(differences.is_empty(), "{} keys", differences.len());
        });
    }

    #[test]
    fn a_shard_is_as_it_was_when_the_upgrade_is_called_off() {
        for last in [Phase::Copy, Phase::Round, Phase::LastRound] {
            on_a_shard(move |ctx| async move {
                let store = this_shards_store(&ctx);
                let snapshot = store.borrow_mut().follow(BeginsWith::Everything);
                let mut transfer = Transfer::begin(&ctx, takes_all(ctx.clone()));
                assert_eq!(transfer.report(|| ()).await, Some(Ok(())));
                if last != Phase::Copy {
                    transfer.next(last);
                    assert_eq!(transfer.report(|| ()).await, Some(Ok(())));
                }
                let is_refused = run(&ctx, 0, "SET key 1").is_none();
                assert_eq!(is_refused, last == Phase::LastRound);

                let theirs = transfer.call_off().await;
                let error = theirs.unwrap_err();
                assert_eq!(error, "the old process has closed the connection");
                assert_eq!(run(&ctx, 0, "SET key 2"), Some(true));
                let store = store.borrow();
                assert_eq!(store.followers(), 1, "that is the snapshot");
                assert_eq!(store.changed_keys(snapshot), Some(1));
            });
        }
    }

    #[test]
    fn a_shard_passes_on_why_the_new_process_gives_up() {
        on_a_shard(|ctx| async move {
            // More than the connection can hold.
            for n in 0..50 {
                let set = format!("SET {n} {}", "x".repeat(100_000));
                assert_eq!(run(&ctx, 0, &set), Some(true));
            }
            let mut other = ctx.clone();
            other.databases = 3;
            let mut transfer = Transfer::begin(&ctx, takes_all(other));
            let why = transfer.report(|| ()).await.unwrap().unwrap_err();
            assert!(
                why.starts_with("shard 0: the new process says: \"databases\" is 2 in the old"),
                "{why}"
            );
            assert!(transfer.call_off().await.is_err());

            // It does not read everything before it says so.
            let mut transfer = Transfer::begin(&ctx, |link| {
                let mut reader = Reader::new(&link);
                reader.greeting().unwrap();
                Answer::Done.write(&mut &link).unwrap();
                assert!(matches!(reader.message(), Ok(Message::Put(0, _))));
                Answer::Failed("no room").write(&mut &link).unwrap();
            });
            let why = transfer.report(|| ()).await.unwrap().unwrap_err();
            assert_eq!(why, "shard 0: the new process says: no room");
            transfer.call_off().await;

            // It crashes.
            let mut transfer = Transfer::begin(&ctx, drop);
            let why = transfer.report(|| ()).await.unwrap().unwrap_err();
            assert_eq!(why, "shard 0: the new process has closed the connection");
            transfer.call_off().await;
        });
    }
}

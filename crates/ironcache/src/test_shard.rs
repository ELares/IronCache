// SPDX-License-Identifier: MIT OR Apache-2.0
//! For tests of what passes on the data of a shard: a thread that is one, clients that do anything with its data, and
//! what there is in the end.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use ironcache_config::Config;
use ironcache_env::{Clock as _, SystemEnv};
use ironcache_protocol::{ErrorReply, ProtoVersion, Request, Value};
use ironcache_repl::{decode_kvobj, encode_kvobj};
use ironcache_runtime::Shutdown;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_runtime::tls::ClientStream;
use ironcache_server::dispatch::ServerContext;
use ironcache_storage::{HashValue as _, Keyspace as _, UnixMillis};
use ironcache_store::kvobj::ValueRepr;
use ironcache_store::{Entry, KvObj};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet, LocalSet, spawn_local, yield_now};
use tokio::time::{sleep, timeout};

use crate::coordinator::{
    Inbox, ShardReply, ShardWork, build_inboxes, process_shard_work, run_transaction,
    this_shards_store,
};
use crate::locks::{self, Access, LockSet};
use crate::serve::{ShardStoreImpl, is_shard_closed, serve_connection};
use crate::shards::Shards;
use crate::test_support::context_of;

/// Run `test` on a thread of its own. That is the only shard of the server `ctx`, and has no data yet.
pub(crate) fn on_a_shard<F: Future<Output = ()>>(
    ctx: ServerContext,
    test: impl FnOnce(ServerContext) -> F + Send + 'static,
) {
    let shard = move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&runtime, test(ctx));
    };
    std::thread::spawn(shard).join().unwrap();
}

/// A hundred clients that always have something to do, and how many turns they have had. A turn of them all takes at least
/// 20 ms. This goes on until the second one is dropped.
pub(crate) fn busy_clients() -> (Rc<Cell<usize>>, JoinSet<()>) {
    let turns = Rc::new(Cell::new(0));
    let mut clients = JoinSet::new();
    for n in 0..100 {
        let turns = Rc::clone(&turns);
        clients.spawn_local(async move {
            loop {
                std::thread::sleep(Duration::from_micros(200));
                turns.set(turns.get() + usize::from(n == 0));
                yield_now().await;
            }
        });
    }
    (turns, clients)
}

/// Nothing that a test waits for takes so long.
pub(crate) const LONG: Duration = Duration::from_secs(60);

/// Wait until this is so.
pub(crate) async fn until(mut is_so: impl FnMut() -> bool) {
    let looking = async {
        while !is_so() {
            sleep(Duration::from_millis(1)).await;
        }
    };
    let in_time = timeout(LONG, looking).await;
    in_time.expect("it does not get any further");
}

/// A lock on this key, as somebody has it who is about to change it.
pub(crate) async fn is_writing(key: &'static str) -> locks::Held {
    let key = Bytes::from_static(key.as_bytes());
    locks::take(LockSet::of_keys([&key], Access::Write)).await
}

/// What is in a store: every key with its deadline, and all that a snapshot has of it.
pub(crate) type Contents = BTreeMap<(u32, Vec<u8>), (Option<UnixMillis>, Vec<u8>)>;

pub(crate) fn contents(store: &ShardStoreImpl) -> Contents {
    contents_at(store, UnixMillis(0))
}

/// The same, but without the keys and the fields whose time is up at this moment.
pub(crate) fn contents_at(store: &ShardStoreImpl, now: UnixMillis) -> Contents {
    let of_entry = |(db, entry): (u32, &Entry)| {
        let object = alive(entry.to_kvobj(), now)?;
        Some(((db, object.key.to_vec()), item(&object)))
    };
    store.entries().filter_map(of_entry).collect()
}

/// What is left of this object at this moment.
fn alive(mut object: KvObj, now: UnixMillis) -> Option<KvObj> {
    if object.expire_at.is_some_and(|deadline| deadline < now) {
        return None;
    }
    let ValueRepr::Hash(hash) = &mut object.value else {
        return Some(object);
    };
    if hash.reap_expired_fields(now, usize::MAX) == 0 {
        return Some(object);
    }
    // Without them, it may have another form.
    let hash = (!hash.is_empty()).then(|| (**hash).clone())?;
    Some(KvObj::from_hash(&object.key, hash, object.expire_at))
}

/// What [`Contents`] have for this object.
fn item(object: &KvObj) -> (Option<UnixMillis>, Vec<u8>) {
    (object.expire_at, encode_kvobj(object))
}

/// The keys that are not the same in both. It does not matter whether one that has expired is still there, or a field.
pub(crate) fn differences(a: &Contents, b: &Contents) -> BTreeSet<String> {
    let now = UnixMillis(SystemEnv::new().now_unix_millis());
    let get = |contents: &Contents, key: &(u32, Vec<u8>)| {
        let (_, record) = contents.get(key)?;
        alive(decode_kvobj(record).unwrap(), now).map(|object| item(&object))
    };
    a.keys()
        .chain(b.keys())
        .filter(|key| get(a, key) != get(b, key))
        .map(|(db, key)| format!("{db} {}", String::from_utf8_lossy(key)))
        .collect()
}

/// A command as it comes from a client.
pub(crate) fn request(command: &str) -> Request {
    let words = command.split(' ');
    let words = words.map(|word| bytes::Bytes::copy_from_slice(word.as_bytes()));
    Request {
        args: words.collect(),
    }
}

/// Run a command. Returns `None` if the shard refuses it, and otherwise whether it is not an error.
pub(crate) fn run(ctx: &ServerContext, db: u32, command: &str) -> Option<bool> {
    let done = run_transaction(ctx, &[], db, vec![request(command)], None, false).ok()?;
    Some(!matches!(done.replies[0], Value::Error(_)))
}

/// A command that somebody has sent to the only shard from another one, as if there was one.
pub(crate) struct Sent(oneshot::Receiver<ShardReply>);

impl Sent {
    /// It arrives now. It runs at once, unless it has to wait for a lock.
    pub(crate) fn arrives(ctx: &ServerContext, inbox: &Inbox, command: &str) -> Self {
        let (reply, replied) = oneshot::channel();
        let work = ShardWork::Single {
            request: request(command),
            db: 0,
            reply,
        };
        process_shard_work(ctx, inbox, 0, work);
        Sent(replied)
    }

    /// Whether it still has to wait.
    pub(crate) fn waits(&mut self) -> bool {
        self.0.try_recv().is_err()
    }

    /// Wait for what comes of it. Returns the error if it is one.
    pub(crate) async fn reply(self) -> Result<Value, String> {
        let reply = timeout(LONG, self.0).await;
        match reply.expect("it still waits").unwrap().value {
            Value::Error(error) => Err(error.line()),
            value => Ok(value),
        }
    }
}

/// A server with two shards, for [`on_two_shards`].
pub(crate) fn two_shards() -> ServerContext {
    context_of(Config {
        shards: 2,
        ..Config::default()
    })
}

/// The reply to a command if all its keys are on the shard of the client.
pub(crate) fn on_one_shard(ctx: &ServerContext, command: &str) -> Value {
    let done = run_transaction(ctx, &[], 0, vec![request(command)], None, false);
    done.unwrap().replies.pop().unwrap()
}

/// What `run` answers to a command if the client is on the first shard. All keys are on the second one, except for `b`.
/// (In truth both shards are this thread, and have the same data.) With the reply comes what the second shard was asked:
/// for each message, the keys that it was about.
///
/// Before it gets message number `at` (they count from 0), somebody sends it the command `change`.
pub(crate) async fn on_two_shards(
    ctx: &ServerContext,
    command: &str,
    (at, change): (usize, &str),
    run: impl AsyncFnOnce(Shards<'_>, &Request) -> Result<Value, ErrorReply>,
) -> (Result<Value, ErrorReply>, Vec<String>) {
    let (inbox, mut inboxes) = build_inboxes(2);
    let asked = Rc::new(RefCell::new(Vec::new()));
    let second_shard = {
        let (ctx, inbox, asked) = (ctx.clone(), inbox.clone(), Rc::clone(&asked));
        let (mut messages, change) = (inboxes.remove(1), change.to_owned());
        spawn_local(async move {
            while let Some(work) = messages.recv().await {
                if asked.borrow().len() == at {
                    let reply = on_one_shard(&ctx, &change);
                    assert!(!matches!(reply, Value::Error(_)), "{change}: {reply:?}");
                }
                let text = |key: &[u8]| String::from_utf8_lossy(key).into_owned();
                let keys: Vec<String> = match &work {
                    ShardWork::Step(step) => step.touches.keys().map(text).collect(),
                    ShardWork::Single { request, .. } => {
                        let keys = locks::keys_of(&request.args[0], request);
                        keys.map(|(key, _)| text(key)).collect()
                    }
                    _ => panic!("{work:?}"),
                };
                asked.borrow_mut().push(keys.join(" "));
                process_shard_work(&ctx, &inbox, 1, work);
            }
        })
    };
    let shards = Shards {
        ctx,
        home: ShardId { index: 0, total: 2 },
        inbox: &inbox,
        db: 0,
    };
    let reply = run(shards, &request(command)).await;
    second_shard.abort();
    (reply, asked.take())
}

/// For [`on_two_shards`]: nobody changes anything.
pub(crate) const NO_CHANGE: (usize, &str) = (usize::MAX, "");

/// A client of the shard `home`, and the task that serves it.
pub(crate) async fn connect_to(
    ctx: &ServerContext,
    inbox: &Inbox,
    home: ShardId,
) -> (TcpStream, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).await;
    let client = client.unwrap();
    client.set_nodelay(true).unwrap();
    let stream = ClientStream::plain(listener.accept().await.unwrap().0);
    let (proto, stop) = (ProtoVersion::Resp2, Shutdown::default());
    let serving = serve_connection(stream, home, ctx.clone(), proto, inbox.clone(), None, stop);
    (client, spawn_local(serving))
}

/// A client of a server with one shard. All its commands have a reply of one line.
pub(crate) struct Client(TcpStream);

impl Client {
    pub(crate) async fn connect(ctx: &ServerContext, inbox: &Inbox) -> Self {
        let home = ShardId { index: 0, total: 1 };
        Client(connect_to(ctx, inbox, home).await.0)
    }

    /// A client that keeps copies of what it has read.
    pub(crate) async fn with_copies(ctx: &ServerContext, inbox: &Inbox) -> Self {
        let mut client = Client::connect(ctx, inbox).await;
        client.send("HELLO 3").await;
        // This is the end of the answer.
        while client.reply().await != "*0" {}
        assert_eq!(client.ask("CLIENT TRACKING on").await, "+OK");
        client
    }

    /// Which of its copies it has to forget, or `*` if all of them. This waits until it hears of that.
    pub(crate) async fn has_to_forget(&mut self) -> String {
        for expected in [">2", "$10", "invalidate"] {
            assert_eq!(self.reply().await, expected);
        }
        match self.reply().await.as_str() {
            "_" => "*".to_owned(),
            "*1" => {
                self.reply().await;
                self.reply().await
            }
            other => panic!("{other}"),
        }
    }

    pub(crate) async fn send(&mut self, command: &str) {
        let line = format!("{command}\r\n");
        self.0.write_all(line.as_bytes()).await.unwrap();
    }

    pub(crate) async fn reply(&mut self) -> String {
        let mut line = Vec::new();
        while !line.ends_with(b"\r\n") {
            let next = timeout(LONG, self.0.read_u8()).await;
            line.push(next.expect("nothing has come").unwrap());
        }
        String::from_utf8_lossy(&line).trim_end().to_owned()
    }

    pub(crate) async fn ask(&mut self, command: &str) -> String {
        self.send(command).await;
        self.reply().await
    }

    /// The next `count` words of a reply with several lines, or of messages. The lengths in between are left out.
    pub(crate) async fn words(&mut self, count: usize) -> String {
        let mut words = Vec::new();
        while words.len() < count {
            let line = self.reply().await;
            if !line.starts_with(['*', '>', '$']) {
                words.push(line);
            }
        }
        words.join(" ")
    }

    /// Whether the server closes the connection, and does not send anything before that.
    pub(crate) async fn is_closed(&mut self) -> bool {
        let next = timeout(LONG, self.0.read_u8()).await;
        next.expect("the connection stays open").is_err()
    }

    /// Whether nothing comes for a while.
    pub(crate) async fn has_to_wait(&self) -> bool {
        let while_ = Duration::from_millis(50);
        timeout(while_, self.0.peek(&mut [0])).await.is_err()
    }
}

/// What clients do. For each `#` they take one of a few numbers, so it is about the same keys all the time.
pub(crate) const COMMANDS: [&str; 38] = [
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
    // These collections get so large that only what has changed of them is passed on.
    "HSET large-hash #-#-of-the-fields some-#-text #-#-of-the-fields some-#-text #-#-of-the-fields some-#-text",
    "HSET large-hash #-#-of-the-fields some-#-text",
    "HDEL large-hash #-#-of-the-fields #-#-of-the-fields",
    "HPEXPIRE large-hash 1#0000 FIELDS 1 #-#-of-the-fields",
    "HPEXPIRE large-hash 1 FIELDS 1 #-#-of-the-fields",
    "HPERSIST large-hash FIELDS 1 #-#-of-the-fields",
    "EXPIRE large-hash 1#00",
    "COPY large-hash large-hash:# REPLACE",
    "SADD large-set #-#-of-the-members #-#-of-the-members #-#-of-the-members",
    "SREM large-set #-#-of-the-members",
    "SPOP large-set 1",
    "ZADD large-zset #.# #-#-of-the-members #.5 #-#-of-the-members #.5 #-#-of-the-members",
    "ZREMRANGEBYSCORE large-zset #.1 #.1",
    "ZPOPMIN large-zset",
    "FLUSHDB",
    "SWAPDB",
];

/// Clients that do anything, in two databases. With the same seed they do the same.
pub(crate) struct Clients {
    ctx: ServerContext,
    random: u64,
    pub(crate) may_flush: bool,
    /// The commands that have worked at least once.
    pub(crate) worked: BTreeSet<&'static str>,
    pub(crate) refused: usize,
}

impl Clients {
    pub(crate) fn new(ctx: &ServerContext, seed: u64, may_flush: bool) -> Self {
        Clients {
            ctx: ctx.clone(),
            random: seed,
            may_flush,
            worked: BTreeSet::new(),
            refused: 0,
        }
    }

    pub(crate) fn below(&mut self, limit: usize) -> usize {
        // SplitMix64.
        self.random = self.random.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.random;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (mixed ^ (mixed >> 31)) as usize % limit
    }

    pub(crate) fn write(&mut self) {
        let mut form = COMMANDS[self.below(COMMANDS.len())];
        // After one of these, everything has to be sent again.
        let is_rare = matches!(form, "FLUSHDB" | "SWAPDB") && self.below(20) > 0;
        if is_rare || (form == "FLUSHDB" && !self.may_flush) {
            form = COMMANDS[0];
        }
        self.send(form);
    }

    pub(crate) fn send(&mut self, form: &'static str) {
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

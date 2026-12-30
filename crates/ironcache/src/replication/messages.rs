// SPDX-License-Identifier: MIT OR Apache-2.0
//! What clients publish is for everybody in the cluster who listens (`PUBLISH`), whatever node they are connected to.
//!
//! This is not about copies of data, but the nodes have what it takes: a port for each other, and a way to say who they are.
//! Each node has a connection to each other one for what its own clients publish ([`Question::Messages`]), from the first
//! time that somebody publishes something.
//!
//! A shard on which a client publishes something leaves it in the [`Outbox`] before anybody hears of it, and the first shard
//! sends it from there ([`run`]). So the others get everything in the same order, and what somebody publishes here because of
//! an earlier message comes after that one. The node that gets a message leaves it for its own clients ([`receive`]), and
//! does not pass it on.
//!
//! **Nobody waits for that.** As in Redis, a message can get lost on its way to another node: when that can't be reached,
//! when the connection breaks, or when more than `pubsub-output-buffer-limit` is waiting for it. The log says so. But if this
//! node has just been unable to connect, that is no reason to give up what is published after that: it tries again first.
//!
//! Events of the keyspace stay where they are, and a sharded channel is only at the node with its slot.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::io;
use std::mem::take;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use ironcache_cluster::{NodeEntry, SlotMap};
use ironcache_env::Monotonic;
use ironcache_repl::wire::{self, Preamble, Published, Question};
use ironcache_runtime::SecureStream;
use ironcache_server::ServerContext;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufWriter};
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinSet, yield_now};
use tokio::time::{sleep, timeout};

use super::source::say;
use super::{LOOK, PATIENCE, SIGN_OF_LIFE, Shard, closed, dial, in_time, read_block};
use crate::coordinator::{Inbox, ShardWork};
use crate::keyspace_events;
use crate::persist::lock;
use crate::serve::shard_pubsub;

/// Small messages are sent together, but not more than so many bytes.
const BLOCK: usize = 64 * 1024;

/// So many messages of another node a shard leaves for its clients at once. Then others have their turn.
const AT_ONCE: usize = 64;

/// If one side has not said anything for so long, it is not there any more. It should do so every second.
const SILENT: Duration = Duration::from_secs(10);

/// How long to wait before trying to connect again: this at first, and every time twice as long.
const SHORTEST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// The log does not say more often than this that a node does not get everything.
const SAY_AGAIN: Duration = Duration::from_secs(60);

/// What clients of this node have published, and the other nodes have not been sent yet.
#[derive(Debug, Default)]
pub(crate) struct Outbox {
    /// Whether this node knows any others. If not, there is no hurry.
    has_others: AtomicBool,
    waiting: Mutex<Waiting>,
    news: Notify,
}

#[derive(Debug, Default)]
struct Waiting {
    blocks: Vec<Block>,
    bytes: usize,
    /// There was no room for so many messages.
    lost: u64,
}

/// Messages that are sent together.
#[derive(Debug)]
struct Block {
    bytes: Vec<u8>,
    count: u64,
}

/// Whether so many `bytes` are all that may wait. As with a client that does not read, this is about what waits already. A
/// `limit` of 0 is none.
fn is_full(bytes: usize, limit: u64) -> bool {
    limit > 0 && bytes as u64 >= limit
}

impl Outbox {
    /// No more than `limit` bytes may wait.
    fn add(&self, channel: &[u8], message: &[u8], limit: u64) {
        let bytes = Published::Message { channel, message }.to_bytes();
        let mut waiting = lock(&self.waiting);
        if is_full(waiting.bytes, limit) {
            waiting.lost += 1;
            return;
        }
        waiting.bytes += bytes.len();
        match waiting.blocks.last_mut() {
            Some(last) if last.bytes.len() + bytes.len() <= BLOCK => {
                last.bytes.extend_from_slice(&bytes);
                last.count += 1;
            }
            _ => waiting.blocks.push(Block { bytes, count: 1 }),
        }
        drop(waiting);
        if self.has_others.load(Ordering::Relaxed) {
            self.news.notify_one();
        }
    }
}

/// A client of this node publishes `message` in `channel`, and nobody has heard it yet. It is for the other nodes as well.
pub(crate) fn pass_on(ctx: &ServerContext, inbox: &Inbox, channel: &[u8], message: &[u8]) {
    // Without Raft, the nodes of a cluster have no connection to each other.
    if ctx.replication.is_some() {
        let limit = ctx.runtime.pubsub_output_buffer_limit();
        inbox.outbox().add(channel, message, limit);
    }
}

/// What another node has not been sent yet.
#[derive(Default)]
struct Queue {
    /// The other nodes get the same ones.
    blocks: RefCell<VecDeque<Rc<Block>>>,
    bytes: Cell<usize>,
    news: Notify,
    /// So many messages are being sent. If the connection breaks now, nobody knows how many of them have arrived.
    on_their_way: Cell<u64>,
    /// So many it did not get, as far as this node knows, and why. The log has not said that yet.
    lost: Cell<u64>,
    why: RefCell<String>,
    /// When the log has said the last time that some were lost. `None`: since then, it has said that all is well.
    said: Cell<Option<Monotonic>>,
}

impl Queue {
    fn add(&self, block: &Rc<Block>, limit: u64) {
        if is_full(self.bytes.get(), limit) {
            self.lose(block.count, "it does not take them fast enough");
            return;
        }
        self.bytes.set(self.bytes.get() + block.bytes.len());
        self.blocks.borrow_mut().push_back(Rc::clone(block));
        self.news.notify_one();
    }

    fn take(&self) -> Option<Rc<Block>> {
        let block = self.blocks.borrow_mut().pop_front()?;
        self.bytes.set(self.bytes.get() - block.bytes.len());
        Some(block)
    }

    fn len(&self) -> usize {
        self.blocks.borrow().len()
    }

    /// Wait until there is something in it.
    async fn has_some(&self) {
        while self.len() == 0 {
            self.news.notified().await;
        }
    }

    fn lose(&self, count: u64, why: &str) {
        if count > 0 {
            self.lost.set(self.lost.get() + count);
            why.clone_into(&mut self.why.borrow_mut());
        }
    }

    /// If messages for `node` were lost, the log says so, but not all the time.
    fn say_what_is_lost(&self, node: &str, now: Monotonic) {
        let is_soon = |said| now.saturating_duration_since(said) < SAY_AGAIN;
        if self.lost.get() == 0 || self.said.get().is_some_and(is_soon) {
            return;
        }
        self.said.set(Some(now));
        let (lost, why) = (self.lost.take(), self.why.take());
        tracing::warn!(
            node,
            lost,
            why,
            "ironcache: clients of another node do not hear what is published here"
        );
    }

    /// There is a connection to `node` now.
    fn say_that_all_is_well(&self, node: &str) {
        if self.said.take().is_some() {
            let lost = self.lost.take();
            tracing::info!(
                node,
                lost,
                "ironcache: clients of another node hear again what is published here"
            );
        }
    }
}

/// Another node, and what sends the messages there.
struct Other {
    node: NodeEntry,
    queue: Rc<Queue>,
    /// It ends with this.
    _sending: JoinSet<()>,
}

impl Other {
    fn new(shard: &Rc<Shard>, node: NodeEntry, queue: Rc<Queue>) -> Self {
        let mut sending = JoinSet::new();
        let sends = keep_sending(Rc::clone(shard), node.clone(), Rc::clone(&queue));
        sending.spawn_local(sends);
        Other {
            node,
            queue,
            _sending: sending,
        }
    }
}

/// Send the other nodes what clients of this one publish, as long as the server runs.
pub(super) async fn run(shard: Rc<Shard>) {
    let outbox = shard.inbox.outbox();
    let (mut others, mut looked) = (Vec::new(), None);
    loop {
        let _ = timeout(LOOK, outbox.news.notified()).await;
        let waiting = take(&mut *lock(&outbox.waiting));
        // Only now: if one has just joined, whoever has seen that may already publish something for its clients.
        let (now, count) = (shard.replication.now(), shard.map.known_nodes());
        let is_the_same = |(then, before): (Monotonic, usize)| {
            count == before && now.saturating_duration_since(then) < LOOK
        };
        if !looked.is_some_and(is_the_same) {
            looked = Some((now, count));
            others = still_there(&shard, others);
            let has_others = !others.is_empty();
            outbox.has_others.store(has_others, Ordering::Relaxed);
        }
        let limit = shard.ctx.runtime.pubsub_output_buffer_limit();
        for block in waiting.blocks.into_iter().map(Rc::new) {
            for other in &others {
                other.queue.add(&block, limit);
            }
        }
        for Other { node, queue, .. } in &others {
            queue.lose(waiting.lost, "this node does not send them fast enough");
            queue.say_what_is_lost(&node.id, now);
        }
    }
}

/// The other nodes that there are now, if there were `others` before.
fn still_there(shard: &Rc<Shard>, mut others: Vec<Other>) -> Vec<Other> {
    let nodes = shard.map.others().into_iter();
    let now = nodes.map(|node| {
        let before = others.iter().position(|other| other.node.id == node.id);
        match before.map(|place| others.swap_remove(place)) {
            Some(other) if other.node == node => other,
            // It has moved. What waits for it goes there.
            Some(other) => Other::new(shard, node, other.queue),
            None => Other::new(shard, node, Rc::default()),
        }
    });
    now.collect()
}

/// Send what is in `queue` to `node`, again and again.
async fn keep_sending(shard: Rc<Shard>, node: NodeEntry, queue: Rc<Queue>) {
    // It was somewhere else before.
    queue.lose(queue.on_their_way.take(), "it has another address now");
    let mut pause = SHORTEST_PAUSE;
    loop {
        queue.has_some().await;
        let waiting = queue.len();
        match connect(&shard, &node).await {
            Ok(stream) => {
                pause = SHORTEST_PAUSE;
                queue.say_that_all_is_well(&node.id);
                let (reader, writer) = tokio::io::split(stream);
                let Err(why) = tokio::select! {
                    why = hear(reader, SILENT) => why,
                    why = send(writer, &queue) => why,
                };
                queue.lose(queue.on_their_way.take(), &why.to_string());
            }
            Err(why) => {
                // What has come since then has another chance.
                let gone = (0..waiting).map_while(|_| queue.take());
                queue.lose(gone.map(|block| block.count).sum(), &why.to_string());
            }
        }
        sleep(pause).await;
        pause = LONGEST_PAUSE.min(2 * pause);
    }
}

/// Connect to `node` for what clients of this one publish.
async fn connect(shard: &Shard, node: &NodeEntry) -> io::Result<SecureStream> {
    let question = Question::Messages {
        asked: node.id.to_string(),
        from: shard.map.me().id.into(),
    };
    let mut stream = dial(node, Preamble::QUESTION, shard.security.as_ref()).await?;
    say(&mut stream, &question.to_bytes()).await?;
    let answer = in_time(PATIENCE, read_block(&mut stream)).await?;
    if answer.is_empty() {
        let why = "the node at its address is another one, or does not know this one";
        return Err(io::Error::other(why));
    }
    Ok(stream)
}

/// Wait until the other node is not there any more. It says something every second, whatever that is, so if there was nothing
/// for a time of `limit`, the connection is of no use.
async fn hear(mut reader: impl AsyncRead + Unpin, limit: Duration) -> io::Result<Infallible> {
    let mut bytes = [0; 64];
    while in_time(limit, reader.read(&mut bytes)).await? > 0 {}
    Err(closed())
}

/// Send what is in `queue`, and what comes later.
async fn send(writer: impl AsyncWrite + Unpin, queue: &Queue) -> io::Result<Infallible> {
    // If there are several small blocks, they go out together.
    let mut writer = BufWriter::with_capacity(BLOCK, writer);
    loop {
        if timeout(SIGN_OF_LIFE, queue.has_some()).await.is_err() {
            writer.write_all(&Published::Nothing.to_bytes()).await?;
        }
        for _ in 0..queue.len() {
            let Some(block) = queue.take() else { break };
            let count = queue.on_their_way.get() + block.count;
            queue.on_their_way.set(count);
            writer.write_all(&block.bytes).await?;
        }
        writer.flush().await?;
        queue.on_their_way.set(0);
    }
}

thread_local! {
    /// The nodes that send this one what their clients publish. A connection ends when this end of it is gone.
    static SENDERS: RefCell<BTreeMap<String, oneshot::Sender<()>>> = const { RefCell::new(BTreeMap::new()) };
}

/// Somebody says that it is the node `from`, and wants to send the node `asked` what its clients publish. If that is this one,
/// leave it for those who listen here, until the connection is over. This runs on the shard `home`.
pub(super) async fn receive(
    map: &SlotMap,
    inbox: &Inbox,
    home: usize,
    (asked, from): (&str, String),
    mut stream: SecureStream,
) -> io::Result<()> {
    let is_known = || map.nodes().iter().any(|node| *node.id == *from);
    if !(map.is_self(asked) && is_known()) {
        return in_time(PATIENCE, say(&mut stream, &wire::NOT_ME)).await;
    }
    let (connection, stopped) = oneshot::channel();
    SENDERS.with_borrow_mut(|senders| {
        senders.retain(|_, connection| !connection.is_closed());
        // It has given up the one that it had before. What is still to come there is older than all that comes here.
        senders.insert(from.clone(), connection);
    });
    in_time(PATIENCE, say(&mut stream, &wire::GO_ON)).await?;
    let (reader, mut writer) = tokio::io::split(stream);
    let say_that_this_is_here = async {
        while is_known() {
            writer.write_all(&wire::STILL_HERE).await?;
            writer.flush().await?;
            sleep(SIGN_OF_LIFE).await;
        }
        Err(io::Error::other("it is not in this cluster any more"))
    };
    let ended: io::Result<Infallible> = tokio::select! {
        biased;
        _ = stopped => return Ok(()),
        why = take_in(reader, inbox, home) => why,
        why = say_that_this_is_here => why,
    };
    let why = ended.err().map(|why| why.to_string());
    tracing::debug!(node = %from, why, "ironcache: another node does not send any more what its clients publish");
    Ok(())
}

/// Leave everything that comes for the clients of this node.
async fn take_in(
    mut reader: impl AsyncRead + Unpin,
    inbox: &Inbox,
    home: usize,
) -> io::Result<Infallible> {
    let mut bytes = BytesMut::new();
    loop {
        bytes.reserve(BLOCK);
        if in_time(SILENT, reader.read_buf(&mut bytes)).await? == 0 {
            return Err(closed());
        }
        loop {
            let messages = next_ones(&mut bytes)?;
            if messages.is_empty() {
                break;
            }
            leave(messages, inbox, home).await;
        }
    }
}

/// A message, with the name of its channel in front of it.
type Message = (Bytes, Bytes);

/// Take the first messages out of `bytes`, but not too many at once.
fn next_ones(bytes: &mut BytesMut) -> io::Result<Vec<Message>> {
    let place = |word: &[u8]| {
        let begin = word.as_ptr().addr() - bytes.as_ptr().addr();
        begin..begin + word.len()
    };
    let mut rest = &bytes[..];
    let mut places = Vec::new();
    while places.len() < AT_ONCE {
        match Published::take(&mut rest)? {
            Some(Published::Message { channel, message }) => {
                places.push((place(channel), place(message)));
            }
            Some(Published::Nothing) => {}
            None => break,
        }
    }
    let used = bytes.len() - rest.len();
    let used = bytes.split_to(used).freeze();
    if used.len() > 16 * BLOCK {
        // There was a large one among them. The room that it has taken is not for what comes later.
        *bytes = BytesMut::from(&bytes[..]);
    }
    let messages = places.into_iter();
    let messages = messages.map(|(channel, message)| (used.slice(channel), used.slice(message)));
    Ok(messages.collect())
}

/// Leave `messages` for all clients of this node that want them. This is the shard `home`.
async fn leave(messages: Vec<Message>, inbox: &Inbox, home: usize) {
    let messages: Arc<[Message]> = messages.into();
    let mut asked = Vec::new();
    for (shard, feed) in inbox.feeds().iter().enumerate() {
        if shard == home || !feed.may_want(false) {
            continue;
        }
        let (done, is_done) = oneshot::channel();
        let messages = Arc::clone(&messages);
        let work = ForListeners { messages, done };
        if inbox[shard].send(ShardWork::Published(work)).await.is_ok() {
            asked.push(is_done);
        }
    }
    // What has happened here before comes first.
    keyspace_events::take_in(inbox, home);
    leave_here(&messages);
    // The next ones have to wait until then, or a node that publishes very much could keep the other shards from doing
    // anything else.
    for is_done in asked {
        let _ = is_done.await;
    }
    yield_now().await;
}

/// Leave `messages` for the clients of this shard that want them.
fn leave_here(messages: &[Message]) {
    let table = shard_pubsub();
    let table = table.borrow();
    for (channel, message) in messages {
        table.publish(channel, message);
    }
}

/// The messages of another node, for a shard on which somebody listens.
#[derive(Debug)]
pub struct ForListeners {
    messages: Arc<[Message]>,
    /// Where to say that it is done.
    done: oneshot::Sender<()>,
}

impl ForListeners {
    /// Leave them for the clients of this shard.
    pub(crate) fn leave_here(self) {
        leave_here(&self.messages);
        let _ = self.done.send(());
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::pin::pin;
    use std::task::Poll;

    use ironcache_runtime::bootstrap::ShardId;
    use tokio::io::duplex;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::spawn_local;

    use super::super::made_up::{OtherNode, listener, shard_of};
    use super::super::source::tests::open;
    use super::*;
    use crate::coordinator::{build_inboxes, process_shard_work};
    use crate::test_log::{begin_log, log_of};
    use crate::test_shard::{Client, LONG, connect_to, on_a_shard, until};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two, one_of_two_at};

    /// Another node. In all of these tests [`PRIMARY`] is this one.
    const THIRD: &str = "3333333333333333333333333333333333333333";

    /// Run `test` on the only shard of a node, which sends the other one what its clients publish.
    fn with_another<F: Future<Output = ()>>(
        test: impl FnOnce(Rc<Shard>, OtherNode) -> F + Send + 'static,
    ) {
        let (listener, port) = listener();
        let ctx = one_of_two_at("127.0.0.1", port, PRIMARY);
        on_a_shard(ctx, move |ctx| async move {
            let shard = Rc::new(shard_of(ctx));
            spawn_local(run(Rc::clone(&shard)));
            until(|| has_others(&shard)).await;
            test(shard, OtherNode::new(listener)).await;
        });
    }

    fn has_others(shard: &Shard) -> bool {
        shard.inbox.outbox().has_others.load(Ordering::Relaxed)
    }

    async fn client_of(shard: &Shard) -> Client {
        Client::connect(&shard.ctx, &shard.inbox).await
    }

    /// The other end of a connection that this node has made.
    struct There {
        stream: SecureStream,
        bytes: BytesMut,
    }

    impl There {
        /// The next connection. The other node says that the messages may come.
        async fn begin(other: &OtherNode) -> Self {
            let (mut stream, question) = other.hears().await;
            let [asked, from] = [REPLICA, PRIMARY].map(str::to_owned);
            assert_eq!(question, Question::Messages { asked, from });
            say(&mut stream, &wire::GO_ON).await.unwrap();
            let bytes = BytesMut::new();
            There { stream, bytes }
        }

        /// The next message, after the name of its channel. This waits until there is one.
        async fn next(&mut self) -> String {
            loop {
                let mut rest = &self.bytes[..];
                let next = Published::take(&mut rest).unwrap();
                let used = self.bytes.len() - rest.len();
                let message = match next {
                    Some(Published::Message { channel, message }) => {
                        Some([channel, message].map(String::from_utf8_lossy).join(" "))
                    }
                    Some(Published::Nothing) => None,
                    None => {
                        let read = timeout(LONG, self.stream.read_buf(&mut self.bytes)).await;
                        let read = read.expect("nothing has come").unwrap();
                        assert!(read > 0, "the connection is closed");
                        continue;
                    }
                };
                drop(self.bytes.split_to(used));
                if let Some(message) = message {
                    return message;
                }
            }
        }
    }

    #[test]
    fn what_clients_publish_goes_to_the_other_node() {
        with_another(|shard, other| async move {
            let mut client = client_of(&shard).await;
            // Nobody listens here.
            assert_eq!(client.ask("PUBLISH news one").await, ":0");
            let mut there = There::begin(&other).await;
            assert_eq!(there.next().await, "news one");

            // All this stays here.
            let events = "CONFIG SET notify-keyspace-events KEA";
            for (command, reply) in [(events, "+OK"), ("SET a 1", "+OK"), ("SPUBLISH a b", ":0")] {
                assert_eq!(client.ask(command).await, reply);
            }

            for command in ["PUBLISH news two", "PUBLISH weather rain"] {
                assert_eq!(client.ask("MULTI").await, "+OK");
                assert_eq!(client.ask(command).await, "+QUEUED");
                assert_eq!(client.ask("EXEC").await, "*1");
                assert_eq!(client.reply().await, ":0");
            }
            assert_eq!(there.next().await, "news two");
            assert_eq!(there.next().await, "weather rain");
        });
    }

    /// Whoever sees that a node is there may publish something for its clients at once.
    #[test]
    fn a_node_that_has_just_joined_does_not_miss_anything() {
        with_another(|shard, other| async move {
            let mut client = client_of(&shard).await;
            let map = &shard.map;
            let known = map.nodes();
            map.forget(REPLICA).unwrap();
            until(|| !has_others(&shard)).await;
            // It is the first one, and then there is another one.
            let (listener, port) = listener();
            let third = NodeEntry {
                id: THIRD.into(),
                host: "127.0.0.1".into(),
                port,
            };
            let second = known.iter().find(|node| *node.id == *REPLICA).unwrap();
            for (node, other) in [(second, &other), (&third, &OtherNode::new(listener))] {
                map.meet(node.clone());
                client.ask("PUBLISH news hello").await;
                let (mut stream, _) = timeout(LONG, other.hears()).await.expect("nothing comes");
                say(&mut stream, &wire::GO_ON).await.unwrap();
                let bytes = BytesMut::new();
                assert_eq!(There { stream, bytes }.next().await, "news hello");
            }
        });
    }

    /// When a node can't be reached, it does not get what has been published until then. What comes later may be luckier.
    #[test]
    fn what_comes_during_an_attempt_is_not_lost_with_it() {
        with_another(|shard, other| async move {
            let (_guard, log) = begin_log();
            let mut client = client_of(&shard).await;
            client.ask("PUBLISH news one").await;
            let attempt = other.hears().await;
            client.ask("PUBLISH news two").await;
            drop(attempt);

            // This one knows nothing of a node with that id.
            let (mut stream, _) = other.hears().await;
            client.ask("PUBLISH news three").await;
            say(&mut stream, &wire::NOT_ME).await.unwrap();

            let mut there = There::begin(&other).await;
            assert_eq!(there.next().await, "news three");
            until(|| log.text().contains(" hear again ")).await;
            let text = log.text();
            let expected = [
                " do not hear what is published here node=",
                "lost=1 why=\"the connection is closed\"",
                // The log has said once that this node has a problem, and says the rest at the end.
                " hear again what is published here node=",
                "lost=1\n",
            ];
            let mut rest = &*text;
            for part in expected {
                let place = rest.find(part).unwrap_or_else(|| panic!("{part}: {text}"));
                rest = &rest[place + part.len()..];
            }
            assert_eq!(text.lines().count(), 2, "{text}");
        });
    }

    /// Nobody waits for a node that is too slow. It gets what there is room for, and then some messages are missing.
    #[test]
    fn a_node_that_does_not_read_misses_messages() {
        with_another(|shard, other| async move {
            let (_guard, log) = begin_log();
            let runtime = &shard.ctx.runtime;
            runtime.set_pubsub_output_buffer_limit(1_000_000);
            let mut client = client_of(&shard).await;
            client.ask("PUBLISH news begin").await;
            let mut there = There::begin(&other).await;
            assert_eq!(there.next().await, "news begin");

            let padding = "x".repeat(50_000);
            let mut published = 0;
            while !log.text().contains("it does not take them fast enough") {
                client
                    .ask(&format!("PUBLISH news {published}-{padding}"))
                    .await;
                published += 1;
            }
            let mut arrived = 0;
            loop {
                client.ask("PUBLISH news end").await;
                let next = there.next().await;
                if next == "news end" {
                    break;
                }
                assert!(next.starts_with(&format!("news {arrived}-")));
                arrived += 1;
            }
            assert!((1..published).contains(&arrived));
        });
    }

    #[test]
    fn it_is_in_the_log_if_this_node_is_too_slow() {
        with_another(|shard, other| async move {
            let (_guard, log) = begin_log();
            // Nothing is sent between these two.
            for message in [&b"one"[..], b"two"] {
                shard.inbox.outbox().add(b"news", message, 1);
            }
            let mut there = There::begin(&other).await;
            assert_eq!(there.next().await, "news one");
            let expected = "lost=1 why=\"this node does not send them fast enough\"";
            until(|| log.text().contains(expected)).await;
        });
    }

    #[test]
    fn what_waits_for_a_node_goes_where_it_is_now() {
        with_another(|shard, other| async move {
            let mut client = client_of(&shard).await;
            client.ask("PUBLISH news one").await;
            // Somebody is there, but says nothing.
            let _silent = other.hears().await;
            let (listener, port) = listener();
            let map = &shard.map;
            map.set_address(REPLICA, "127.0.0.1", port).unwrap();
            let mut there = There::begin(&OtherNode::new(listener)).await;
            assert_eq!(there.next().await, "news one");

            // Without others, nothing waits for long.
            map.forget(REPLICA).unwrap();
            until(|| !has_others(&shard)).await;
            client.ask("PUBLISH news two").await;
            until(|| lock(&shard.inbox.outbox().waiting).blocks.is_empty()).await;
        });
    }

    #[test]
    fn small_messages_are_sent_together_and_only_so_many_wait() {
        let outbox = Outbox::default();
        let add = |count, limit| {
            for _ in 0..count {
                // This has 1000 bytes with its lengths.
                outbox.add(b"news", &[b'x'; 987], limit);
            }
            take(&mut *lock(&outbox.waiting))
        };
        let waiting = add(200, 0);
        let counts = |blocks: &[Block]| blocks.iter().map(|block| block.count).collect::<Vec<_>>();
        assert_eq!(counts(&waiting.blocks), [65, 65, 65, 5]);
        assert_eq!((waiting.bytes, waiting.lost), (200_000, 0));
        let waiting = add(200, 100_000);
        assert_eq!((waiting.bytes, waiting.lost), (100_000, 100));

        let queue = Queue::default();
        let block = |count| {
            let bytes = vec![0; 60_000];
            Rc::new(Block { bytes, count })
        };
        for count in 1..=4 {
            queue.add(&block(count), 100_000);
        }
        let taken = || queue.take().map(|block| block.count);
        assert_eq!((taken(), taken()), (Some(1), Some(2)));
        assert_eq!((queue.lost.take(), queue.bytes.get()), (3 + 4, 0));
        queue.add(&block(5), 100_000);
        assert_eq!((taken(), taken()), (Some(5), None));
    }

    /// Without Raft, there is nobody who would take it from there.
    #[test]
    fn nothing_waits_at_a_node_without_connections_to_the_others() {
        for is_in_a_raft_cluster in [false, true] {
            on_a_shard(one_of_two(PRIMARY), move |mut ctx| async move {
                ctx.replication.take_if(|_| !is_in_a_raft_cluster);
                let inbox = build_inboxes(1).0;
                let mut client = Client::connect(&ctx, &inbox).await;
                assert_eq!(client.ask("PUBLISH news one").await, ":0");
                let waits = !lock(&inbox.outbox().waiting).blocks.is_empty();
                assert_eq!(waits, is_in_a_raft_cluster);
            });
        }
    }

    /// If the connection breaks, nobody knows how much of this has arrived. So all of it counts as lost.
    #[test]
    fn what_is_being_sent_is_on_its_way() {
        on_a_shard(one_of_two(PRIMARY), |_| async {
            let queue = Rc::new(Queue::default());
            let add = |blocks: usize, count| {
                for _ in 0..blocks {
                    let bytes = vec![0; 10];
                    queue.add(&Rc::new(Block { bytes, count }), 0);
                }
            };
            add(3, 7);
            let (mut there, here) = duplex(100);
            let sends = Rc::clone(&queue);
            let sending = spawn_local(async move { send(here, &sends).await });
            let read = timeout(LONG, there.read_exact(&mut [0; 30])).await;
            read.expect("it does not come").unwrap();
            until(|| queue.on_their_way.get() == 0).await;

            // There is not enough room for all of this.
            add(20, 5);
            until(|| queue.len() == 0).await;
            assert_eq!(queue.on_their_way.get(), 100);
            drop(there);
            let ended = timeout(LONG, sending).await.expect("it goes on");
            assert!(ended.unwrap().is_err());
            assert_eq!(queue.on_their_way.get(), 100);
        });
    }

    #[test]
    fn the_log_says_what_is_lost_but_not_all_the_time() {
        let queue = Queue::default();
        let says = |seconds| {
            let now = Monotonic::from_since_origin(Duration::from_secs(seconds));
            log_of(|| queue.say_what_is_lost("b", now)).1
        };
        let is_well = || log_of(|| queue.say_that_all_is_well("b")).1;
        assert_eq!(says(0) + &is_well(), "");
        queue.lose(2, "it is gone");
        queue.lose(0, "nothing");
        assert!(says(1).contains("node=\"b\" lost=2 why=\"it is gone\""));
        queue.lose(3, "it is still gone");
        assert_eq!(says(60), "");
        assert!(says(61).contains("lost=3 why=\"it is still gone\""));
        assert_eq!(says(200), "");

        queue.lose(4, "it is gone");
        assert!(is_well().contains("node=\"b\" lost=4"));
        assert_eq!(is_well(), "");
        // This is something new.
        queue.lose(1, "it is gone again");
        assert!(says(201).contains("lost=1"));
    }

    #[test]
    fn both_sides_say_that_they_are_there() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            // Whoever sends the messages.
            let (mut there, here) = duplex(100);
            let queue = Rc::new(Queue::default());
            let sends = Rc::clone(&queue);
            spawn_local(async move { send(here, &sends).await });
            for _ in 0..2 {
                let next = timeout(LONG, there.read_u8()).await;
                assert_eq!([next.unwrap().unwrap()], *Published::Nothing.to_bytes());
            }

            // Whoever gets them.
            let mut there = begin(&ctx, &build_inboxes(1).0, REPLICA).await;
            for _ in 0..3 {
                let next = timeout(LONG, there.read_u8()).await;
                assert_eq!([next.unwrap().unwrap()], wire::STILL_HERE);
            }
        });
    }

    #[test]
    fn a_connection_ends_when_nothing_comes_any_more() {
        on_a_shard(one_of_two(PRIMARY), |_| async {
            let limit = Duration::from_millis(500);
            let (mut there, here) = duplex(100);
            let speaks = async move {
                // All this takes longer than that.
                for _ in 0..15 {
                    there.write_all(&wire::STILL_HERE).await.unwrap();
                    sleep(limit / 10).await;
                }
            };
            let (why, ()) = tokio::join!(hear(here, limit), speaks);
            assert_eq!(why.unwrap_err().to_string(), "the connection is closed");

            // This one stays open.
            let (_there, here) = duplex(100);
            let why = hear(here, limit).await.unwrap_err().to_string();
            assert_eq!(why, "the other side has said nothing for 500ms");
        });
    }

    /// The two ends of a connection.
    async fn pair() -> [SecureStream; 2] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connects = TcpStream::connect(listener.local_addr().unwrap());
        let (one, other) = tokio::join!(connects, listener.accept());
        [one.unwrap(), other.unwrap().0].map(SecureStream::plain)
    }

    /// The node `from` has connected to this one, and may send its messages now.
    async fn begin(ctx: &ServerContext, inbox: &Inbox, from: &str) -> SecureStream {
        let [mut there, here] = pair().await;
        let map = ctx.cluster.clone().unwrap();
        let (inbox, from) = (inbox.clone(), from.to_owned());
        spawn_local(async move { receive(&map, &inbox, 0, (PRIMARY, from), here).await });
        let answer = timeout(LONG, read_block(&mut there)).await;
        assert_eq!(answer.unwrap().unwrap(), wire::GO_ON[4..]);
        there
    }

    fn message(channel: &str, message: &str) -> Vec<u8> {
        let [channel, message] = [channel, message].map(str::as_bytes);
        Published::Message { channel, message }.to_bytes()
    }

    /// Wait until this node has closed the connection, but not so long that it does so because nothing comes any more.
    async fn until_closed(stream: &mut SecureStream) {
        let reads = async { while stream.read_u8().await.is_ok() {} };
        timeout(SILENT / 2, reads).await.expect("it stays open");
    }

    async fn listen(client: &mut Client, command: &str) {
        client.send(command).await;
        assert!(client.words(3).await.ends_with(" :1"));
    }

    #[test]
    fn what_comes_from_another_node_is_for_all_who_listen_here() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let inbox = build_inboxes(1).0;
            let mut one = Client::connect(&ctx, &inbox).await;
            listen(&mut one, "SUBSCRIBE news").await;
            let mut other = Client::connect(&ctx, &inbox).await;
            listen(&mut other, "PSUBSCRIBE n*").await;
            let mut sharded = Client::connect(&ctx, &inbox).await;
            listen(&mut sharded, "SSUBSCRIBE news").await;

            let mut there = begin(&ctx, &inbox, REPLICA).await;
            let mut bytes = message("weather", "rain");
            for number in 0..200 {
                bytes.extend(message("news", &number.to_string()));
                if number % 7 == 0 {
                    bytes.extend(Published::Nothing.to_bytes());
                }
            }
            // They come in small pieces, and then all at once. After that nothing comes any more.
            for size in [11, bytes.len()] {
                for piece in bytes.chunks(size) {
                    there.write_all(piece).await.unwrap();
                    there.flush().await.unwrap();
                    yield_now().await;
                }
                for number in 0..200 {
                    assert_eq!(one.words(3).await, format!("message news {number}"));
                    assert_eq!(other.words(4).await, format!("pmessage n* news {number}"));
                }
            }
            assert!(sharded.has_to_wait().await);
            // It is not passed on.
            assert!(lock(&inbox.outbox().waiting).blocks.is_empty());
        });
    }

    #[test]
    fn only_a_node_of_this_cluster_may_send_something() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            for (asked, from, is_right) in [
                (PRIMARY, THIRD, false),
                (REPLICA, REPLICA, false),
                (PRIMARY, REPLICA, true),
            ] {
                let [asked, from] = [asked, from].map(str::to_owned);
                let question = Question::Messages { asked, from }.to_bytes();
                let mut there = open(&ctx, Preamble::QUESTION, &question).await;
                let answer = timeout(LONG, read_block(&mut there)).await;
                let answer = answer.unwrap().unwrap();
                assert_eq!(!answer.is_empty(), is_right);
                if is_right {
                    // Later it does not belong to the cluster any more.
                    ctx.cluster.as_ref().unwrap().forget(REPLICA).unwrap();
                }
                until_closed(&mut there).await;
            }
        });
    }

    /// If a node connects again, it has given up its first connection. What is still to come there is older.
    #[test]
    fn a_node_has_only_one_connection() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let inbox = build_inboxes(1).0;
            ctx.cluster.as_ref().unwrap().meet(NodeEntry {
                id: THIRD.into(),
                host: "10.0.0.3".into(),
                port: 7003,
            });
            let mut client = Client::connect(&ctx, &inbox).await;
            listen(&mut client, "SUBSCRIBE news").await;

            let mut first = begin(&ctx, &inbox, REPLICA).await;
            first.write_all(&message("news", "one")).await.unwrap();
            assert_eq!(client.words(3).await, "message news one");
            let mut third = begin(&ctx, &inbox, THIRD).await;
            let mut second = begin(&ctx, &inbox, REPLICA).await;
            // The connection may be closed already.
            let _ = first.write_all(&message("news", "two")).await;
            until_closed(&mut first).await;
            for (stream, text) in [(&mut second, "three"), (&mut third, "four")] {
                stream.write_all(&message("news", text)).await.unwrap();
                let expected = format!("message news {text}");
                assert_eq!(client.words(3).await, expected);
            }
        });
    }

    /// Somebody listens on the second shard. (In truth it is this thread, too.)
    async fn listen_there(ctx: &ServerContext, inbox: &Inbox) -> TcpStream {
        let total = inbox.feeds().len();
        let (mut client, _) = connect_to(ctx, inbox, ShardId { index: 1, total }).await;
        client.write_all(b"SUBSCRIBE news\r\n").await.unwrap();
        until(|| inbox.feeds()[1].may_want(false)).await;
        client
    }

    /// So nobody can answer a message with another one that comes before it.
    #[test]
    fn a_message_is_on_its_way_to_the_others_before_anybody_here_hears_it() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let (inbox, mut queues) = build_inboxes(2);
            let _listener = listen_there(&ctx, &inbox).await;
            let first = ShardId { index: 0, total: 2 };
            let (mut client, _) = connect_to(&ctx, &inbox, first).await;
            client.write_all(b"PUBLISH news one\r\n").await.unwrap();
            let asked = timeout(LONG, queues[1].recv()).await;
            assert!(asked.expect("the second shard is not asked").is_some());
            assert_eq!(lock(&inbox.outbox().waiting).blocks.len(), 1);
        });
    }

    #[test]
    fn a_shard_gets_the_next_messages_when_it_is_done_with_the_last() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let (inbox, mut queues) = build_inboxes(3);
            let mut client = listen_there(&ctx, &inbox).await;
            let messages = vec![(Bytes::from("news"), Bytes::from("the message"))];
            let mut leaves = pin!(leave(messages, &inbox, 0));
            // It goes on until it has to wait.
            let mut is_done = async || {
                let goes_on = poll_fn(|cx| Poll::Ready(leaves.as_mut().poll(cx)));
                goes_on.await.is_ready()
            };
            assert!(!is_done().await);
            let work = queues[1].try_recv().unwrap();
            assert!(matches!(work, ShardWork::Published(_)));
            for queue in &mut queues {
                assert!(queue.try_recv().is_err());
            }
            assert!(!is_done().await);
            process_shard_work(&ctx, &inbox, 1, work);
            // Afterwards, others have their turn.
            assert!(!is_done().await);
            assert!(is_done().await);

            // It has got it from this one, too, because they are the same.
            let mut text = Vec::new();
            let is_there =
                |text: &[u8]| String::from_utf8_lossy(text).matches("the message").count();
            while is_there(&text) < 2 {
                let read = timeout(LONG, client.read_buf(&mut text)).await;
                assert!(read.expect("nothing has come").unwrap() > 0);
            }
        });
    }

    #[test]
    fn messages_are_taken_out_a_few_at_a_time() {
        let mut bytes = BytesMut::new();
        for number in 0..100 {
            bytes.extend(message("news", &number.to_string()));
        }
        let mut number = 0;
        for count in [AT_ONCE, 100 - AT_ONCE, 0] {
            let messages = next_ones(&mut bytes).unwrap();
            assert_eq!(messages.len(), count);
            for (channel, message) in messages {
                assert_eq!(
                    (channel, message),
                    ("news".into(), number.to_string().into())
                );
                number += 1;
            }
        }
        assert!(bytes.is_empty());
        bytes.extend([7]);
        assert!(next_ones(&mut bytes).is_err());
    }

    #[test]
    fn a_large_message_does_not_keep_its_room() {
        let mut bytes = BytesMut::new();
        bytes.extend(message("news", &"x".repeat(2_000_000)));
        let small = message("news", "small");
        bytes.extend(&small[..5]);
        let messages = next_ones(&mut bytes).unwrap();
        assert_eq!(messages[0].1.len(), 2_000_000);
        assert!(bytes.capacity() < BLOCK);
        bytes.extend(&small[5..]);
        let expected = ("news".into(), "small".into());
        assert_eq!(next_ones(&mut bytes).unwrap(), [expected]);
    }
}

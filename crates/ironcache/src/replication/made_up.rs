// SPDX-License-Identifier: MIT OR Apache-2.0
//! For tests: a node with one shard that copies from another one, and that other one, which the test plays.

use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use ironcache_env::Monotonic;
use ironcache_repl::wire::{
    self, Ack, Answer, Change, Decoder, Has, Hello, Message, Past, Preamble, Question, Refusal,
    Sends, Session, VERSION, Welcome,
};
use ironcache_runtime::SecureStream;
use ironcache_runtime::tokio_rt::bind_exclusive_std;
use ironcache_server::dispatch::ServerContext;
use ironcache_storage::{
    EncodingThresholds, ExpireWrite, NewValue, NewValueOwned, Store as _, UnixMillis,
};
use ironcache_store::{Entry, Kept, KvObj, ShardStore};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use super::listener::port_for;
use super::source::say;
use super::{Shard, read_block, unix_now};
use crate::coordinator::build_inboxes;
use crate::test_shard::{LONG, on_a_shard};
use crate::test_support::{REPLICA, one_of_two_at};

/// The only shard of the node that `ctx` is about.
pub(super) fn shard_of(ctx: ServerContext) -> Shard {
    Shard {
        inbox: build_inboxes(1).0,
        index: 0,
        persist: None,
        map: ctx.cluster.clone().unwrap(),
        replication: ctx.replication.clone().unwrap(),
        security: None,
        ctx,
    }
}

/// Run `test` on the only shard of a replica. Its primary is on this machine, too.
pub(super) fn with_a_primary<F: Future<Output = ()>>(
    test: impl FnOnce(Rc<Shard>, OtherNode) -> F + Send + 'static,
) {
    let (listener, port) = listener();
    let ctx = one_of_two_at("127.0.0.1", port, REPLICA);
    on_a_shard(ctx, move |ctx| async move {
        test(Rc::new(shard_of(ctx)), OtherNode::new(listener)).await;
    });
}

/// What the shard has. Of the values this is only the beginning.
pub(super) fn held(shard: &Shard) -> Vec<String> {
    let store = shard.store();
    let store = store.borrow();
    let entries = store.entries().map(|(_, entry)| {
        let value = entry.str_value_bytes();
        let [key, value] = [entry.key(), &value[..value.len().min(5)]].map(String::from_utf8_lossy);
        format!("{key}={value}")
    });
    let mut held: Vec<String> = entries.collect();
    held.sort_unstable();
    held
}

/// A client writes `key` here.
pub(super) fn write(shard: &Shard, key: &str) {
    let value = NewValue::Bytes(b"0");
    let (store, now) = (shard.store(), unix_now());
    let mut store = store.borrow_mut();
    store.upsert(0, key.as_bytes(), value, ExpireWrite::Clear, now);
}

/// Where the other node listens, and the port that it has for clients.
pub(super) fn listener() -> (std::net::TcpListener, u16) {
    let listener = bind_exclusive_std(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let port = listener.local_addr().unwrap().port();
    // The system gives out large numbers.
    let port_for_clients = port - 20_000;
    assert_eq!(port_for(port_for_clients), port);
    (listener, port_for_clients)
}

/// The other node.
pub(super) struct OtherNode {
    listener: TcpListener,
}

impl OtherNode {
    pub(super) fn new(listener: std::net::TcpListener) -> Self {
        let listener = TcpListener::from_std(listener).unwrap();
        OtherNode { listener }
    }

    /// The next connection.
    pub(super) async fn accept(&self) -> Source {
        loop {
            // The shard may have found out in the meantime that it does not need this one.
            if let Ok(source) = Source::take_up(self.next().await).await {
                return source;
            }
        }
    }

    /// The next connection, if it is for a question.
    pub(super) async fn hears(&self) -> (SecureStream, Question) {
        let (preamble, words, stream) = beginning(self.next().await).await.unwrap();
        assert_eq!(preamble, Preamble::QUESTION);
        (stream, Question::from_bytes(&words).unwrap())
    }

    /// This is what it says whenever somebody asks it something, from now on. `None`: it takes the question, and says nothing.
    pub(super) async fn answers(self, says: impl Fn(Question) -> Option<Has>) {
        let mut unanswered = Vec::new();
        loop {
            let (mut stream, question) = self.hears().await;
            if let Some(has) = says(question) {
                // Whoever has asked may not want to know it any more.
                let _ = say(&mut stream, &has.to_bytes()).await;
            } else {
                unanswered.push(stream);
            }
        }
    }

    async fn next(&self) -> TcpStream {
        let accepted = timeout(LONG, self.listener.accept()).await;
        accepted.expect("nobody connects").unwrap().0
    }
}

/// What the other one begins a connection with.
async fn beginning(mut tcp: TcpStream) -> io::Result<(Preamble, Vec<u8>, SecureStream)> {
    let mut preamble = [0; Preamble::LEN];
    tcp.read_exact(&mut preamble).await?;
    let mut stream = SecureStream::plain(tcp);
    let words = read_block(&mut stream).await?;
    Ok((Preamble::from_bytes(preamble).unwrap(), words, stream))
}

/// A shard of the other node, with its connection.
pub(super) struct Source {
    stream: SecureStream,
    /// What the shard that copies has said.
    pub(super) hello: Hello,
    /// How many slots its node still waits for, as it has said last.
    pub(super) left: u32,
    /// Whether that one has contact with the majority of the cluster, as it has said last.
    pub(super) is_in_contact: bool,
}

impl Source {
    async fn take_up(tcp: TcpStream) -> io::Result<Self> {
        let (preamble, hello, stream) = beginning(tcp).await?;
        let hello = Hello::from_bytes(&hello).unwrap();
        assert_eq!(preamble, hello.preamble);
        Ok(Source {
            stream,
            hello,
            left: 0,
            is_in_contact: false,
        })
    }

    /// It gets what it wants. The other node has so many shards, and this is the number of the session.
    pub(super) async fn welcome(&mut self, sources: u32, number: u64, goes_on: bool) {
        let sends = if goes_on {
            Sends::Rest
        } else {
            Sends::Everything
        };
        let welcome = Welcome {
            session: session(number),
            sends,
        };
        self.answer(sources, Ok(welcome)).await;
    }

    /// The other node is another one, but it had so much of the same primary. It has so many shards. The answer is what the
    /// shard has to say about itself then, or `None` if it closes the connection.
    pub(super) async fn has_had(
        &mut self,
        sources: u32,
        past: Past,
        session: Session,
    ) -> Option<Vec<String>> {
        let sends = Sends::Difference(past);
        self.answer(sources, Ok(Welcome { session, sends })).await;
        let mut len = [0; 8];
        let read = timeout(LONG, self.stream.read_exact(&mut len)).await;
        read.expect("nothing has come").ok()?;
        let mut names = vec![0; u64::from_le_bytes(len) as usize];
        self.stream.read_exact(&mut names).await.unwrap();
        let mut decoder = Decoder::default();
        decoder.room().extend_from_slice(&names);
        let mut keys = Vec::new();
        while let Some(message) = decoder.message().unwrap() {
            let Message::Change(Change::Gone(db, key)) = message else {
                panic!("{message:?}");
            };
            keys.push(format!("{db} {}", String::from_utf8_lossy(&key)));
        }
        assert_eq!(decoder.taken(), names.len() as u64);
        keys.sort_unstable();
        Some(keys)
    }

    /// It gets nothing.
    pub(super) async fn refuse(&mut self, sources: u32, why: &str) {
        let (why, is_up) = (why.to_owned(), true);
        self.answer(sources, Err(Refusal { why, is_up })).await;
    }

    /// It gets nothing, because the other node has only just been started.
    pub(super) async fn is_not_up_yet(&mut self, sources: u32) {
        let (why, is_up) = ("wait".to_owned(), false);
        self.answer(sources, Err(Refusal { why, is_up })).await;
    }

    async fn answer(&mut self, sources: u32, outcome: Result<Welcome, Refusal>) {
        let answer = Answer {
            version: VERSION,
            sources,
            outcome,
        };
        self.send(&[answer.to_bytes()]).await;
    }

    pub(super) async fn send(&mut self, messages: &[Vec<u8>]) {
        // If the connection is closed, the test finds that out in another way.
        let _ = self.stream.write_all(&messages.concat()).await;
    }

    /// Wait until the shard says that it has everything up to the change `position`. The answer is what time it says that
    /// it is.
    pub(super) async fn arrives(&mut self, position: u64) -> Monotonic {
        loop {
            let ack = self.hears().await.expect("the connection is closed");
            if ack.position == position {
                return ack.time;
            }
        }
    }

    /// Wait until the shard has closed the connection. The answer is where it was then, if it has said that.
    pub(super) async fn until_closed(&mut self) -> Option<u64> {
        let mut last = None;
        while let Some(ack) = self.hears().await {
            last = Some(ack.position);
        }
        last
    }

    /// What the shard says next. `None`: the connection is closed.
    async fn hears(&mut self) -> Option<Ack> {
        let mut bytes = [0; Ack::LEN];
        let read = tokio::io::AsyncReadExt::read_exact(&mut self.stream, &mut bytes);
        let read = timeout(LONG, read).await.expect("nothing has come");
        read.ok()?;
        let ack = Ack::from_bytes(bytes).unwrap();
        self.left = ack.left;
        self.is_in_contact = ack.is_in_contact;
        Some(ack)
    }
}

/// In which run the primary is.
pub(super) const RUN: u64 = 1000;

/// The session with this number.
pub(super) fn session(number: u64) -> Session {
    Session { run: RUN, number }
}

/// This is at a key now.
pub(super) fn put(key: &str, value: &str) -> Vec<u8> {
    put_until(key, value, None)
}

/// This is at a key now, up to this time.
pub(super) fn put_until(key: &str, value: &str, deadline: Option<UnixMillis>) -> Vec<u8> {
    let value = NewValueOwned::Bytes(value.to_owned().into());
    about(key, value, deadline, |out, entry| wire::put(out, 0, entry))
}

/// This hash is at a key now.
pub(super) fn hash(key: &str, fields: &[(&str, &str)]) -> Vec<u8> {
    about(key, hash_of(fields), None, |out, entry| {
        wire::put(out, 0, entry)
    })
}

/// The same, but for somebody who has all of its fields already, except for the ones with these `names`.
pub(super) fn part(key: &str, fields: &[(&str, &str)], names: &[&str]) -> Vec<u8> {
    about(key, hash_of(fields), None, |out, entry| {
        wire::part(
            out,
            0,
            entry,
            names.iter().map(|name| name.as_bytes()),
            UnixMillis(0),
        )
    })
}

/// This list is at a key now.
pub(super) fn list(key: &str, elements: &[&str]) -> Vec<u8> {
    about(key, list_of(elements), None, |out, entry| {
        wire::put(out, 0, entry)
    })
}

/// The same, but for somebody who has it as it was before, and some of it is `kept`.
pub(super) fn part_of_list(key: &str, elements: &[&str], kept: Kept) -> Vec<u8> {
    about(key, list_of(elements), None, |out, entry| {
        wire::part_of_list(out, 0, entry, kept)
    })
}

fn list_of(elements: &[&str]) -> NewValueOwned {
    let elements = elements.iter().map(|element| (*element).into());
    NewValueOwned::list(elements.collect())
}

fn hash_of(fields: &[(&str, &str)]) -> NewValueOwned {
    let fields = fields
        .iter()
        .map(|(name, value)| ((*name).into(), (*value).into()));
    NewValueOwned::hash(fields.collect())
}

/// What `says` adds when this is at a key.
fn about(
    key: &str,
    value: NewValueOwned,
    deadline: Option<UnixMillis>,
    says: impl FnOnce(&mut Vec<u8>, &Entry) -> io::Result<()>,
) -> Vec<u8> {
    let limits = EncodingThresholds::defaults();
    let object = KvObj::from_new_owned(key.as_bytes(), value, deadline, &limits);
    let mut store = ShardStore::new(1);
    store.insert_object(0, object);
    let mut out = Vec::new();
    says(&mut out, store.peek(0, key.as_bytes()).unwrap()).unwrap();
    out
}

/// There is nothing at a key now.
pub(super) fn gone(key: &str) -> Vec<u8> {
    let mut out = Vec::new();
    wire::gone(&mut out, 0, key.as_bytes());
    out
}

/// There is nothing in a database now.
pub(super) fn emptied(db: u32) -> Vec<u8> {
    let mut out = Vec::new();
    wire::emptied(&mut out, db);
    out
}

/// The unit is over. The shard has not said yet what time it is.
pub(super) fn complete(position: u64) -> Vec<u8> {
    complete_after(position, Monotonic::ZERO)
}

/// The unit is over. The shard has said last that it is `time`.
pub(super) fn complete_after(position: u64, time: Monotonic) -> Vec<u8> {
    let mut out = Vec::new();
    wire::complete(&mut out, position, time, None);
    out
}

/// The unit is over, and there is no key with an earlier deadline than `gone_before`.
pub(super) fn complete_without(position: u64, gone_before: UnixMillis) -> Vec<u8> {
    let mut out = Vec::new();
    wire::complete(&mut out, position, Monotonic::ZERO, Some(gone_before));
    out
}

/// The unit is not over yet.
pub(super) fn ping(position: u64) -> Vec<u8> {
    let mut out = Vec::new();
    wire::ping(&mut out, position);
    out
}

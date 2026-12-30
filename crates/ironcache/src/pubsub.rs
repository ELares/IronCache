// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who listens to what on a shard ([`ShardPubSub`]), and what there is for each of these clients ([`Listener`]).
//! See docs/design/SERVER_PUSH.md.
//!
//! A shard only knows the clients whose connections it has. A `PUBLISH` goes to all shards where somebody listens
//! ([`crate::coordinator::fan_out_publish`]), and so do the events of the keyspace ([`crate::keyspace_events`]). So
//! everything here belongs to one thread, and nothing is locked.
//!
//! Nobody who publishes waits for those who listen. What a client has not been sent yet stays here, and its connection
//! fetches it once the client has taken what came before. If more is left there than `pubsub-output-buffer-limit`
//! allows, the connection is closed. A client notices that. It would not notice that messages are missing.

use crate::serve::cut_off;
use bytes::Bytes;
use ironcache_config::RuntimeConfig;
use ironcache_observe::clients::Messages;
use ironcache_observe::{ClientHandle, ShardCounters};
use ironcache_protocol::{ProtoVersion, Value, encode, encode_push_ref, key_slot, push_marker};
use ironcache_server::ConnState;
use ironcache_server::glob::glob_match;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use std::sync::Arc;

/// Something for clients that listen. Everybody whom it is for shares it.
#[derive(Debug, Clone)]
struct Message(Rc<Content>);

#[derive(Debug)]
enum Content {
    /// What somebody has published, in the form in which a client without RESP3 gets it.
    Published(Vec<u8>),
    /// The client does not listen to this sharded channel any more ([`ShardPubSub::let_go`]).
    Gone(Box<[u8]>),
}

impl Message {
    fn new(words: &[&[u8]]) -> Self {
        let digits = |n: usize| n.checked_ilog10().map_or(1, |more| 1 + more as usize);
        let of_word = |word: &&[u8]| b"$\r\n\r\n".len() + digits(word.len()) + word.len();
        let of_words: usize = words.iter().map(of_word).sum();
        let mut bytes = Vec::with_capacity(b"*\r\n".len() + digits(words.len()) + of_words);
        encode_push_ref(&mut bytes, words, ProtoVersion::Resp2);
        Message(Rc::new(Content::Published(bytes)))
    }

    /// How much memory it takes, also in a queue.
    fn size(&self) -> usize {
        const COUNTS_OF_RC: usize = 2 * size_of::<usize>();
        let bytes = match &*self.0 {
            Content::Published(bytes) => bytes.capacity(),
            Content::Gone(name) => name.len(),
        };
        size_of::<Self>() + COUNTS_OF_RC + size_of::<Content>() + bytes
    }

    /// Put it behind what is in `out`, which is for the client of `conn`.
    fn add_to(&self, out: &mut Vec<u8>, conn: &mut ConnState) {
        match &*self.0 {
            Content::Published(bytes) => {
                let begin = out.len();
                out.extend_from_slice(bytes);
                // Nothing else about it is different.
                out[begin] = push_marker(conn.proto);
            }
            Content::Gone(name) => {
                conn.sub_shard_channels.remove(&name[..]);
                let left = conn.sub_shard_channels.len();
                let words = vec![
                    Value::bulk_str("sunsubscribe"),
                    Value::bulk(Bytes::copy_from_slice(name)),
                    Value::Integer(left as i64),
                ];
                encode(out, &Value::Push(words), conn.proto);
            }
        }
    }
}

/// What there is for a client, because it listens to something. Its connection has this, and so has each of its entries
/// in [`ShardPubSub`].
#[derive(Debug, Clone)]
pub(crate) struct Listener(Rc<Inner>);

#[derive(Debug)]
struct Inner {
    client: Arc<ClientHandle>,
    runtime: Arc<RuntimeConfig>,
    counters: ShardCounters,
    waiting: RefCell<Waiting>,
}

#[derive(Debug, Default)]
struct Waiting {
    messages: VecDeque<Message>,
    /// How much memory they take.
    bytes: usize,
    /// How much of what the connection sends next are messages.
    on_the_way: usize,
}

impl Waiting {
    fn publish(&self, client: &ClientHandle) {
        client.publish_messages(Messages {
            count: self.messages.len() as u64,
            bytes: self.bytes as u64,
        });
    }
}

impl Listener {
    pub(crate) fn new(
        client: Arc<ClientHandle>,
        runtime: Arc<RuntimeConfig>,
        counters: ShardCounters,
    ) -> Self {
        Listener(Rc::new(Inner {
            client,
            runtime,
            counters,
            waiting: RefCell::default(),
        }))
    }

    /// How many messages wait for the client.
    pub(crate) fn count(&self) -> usize {
        self.0.waiting.borrow().messages.len()
    }

    /// Put the next messages behind what is in `out`: the first `due` of them, but no more once there are `enough`
    /// bytes in `out`. Returns how many of those are left. `conn` is the connection of this client.
    pub(crate) fn pass_on(
        &self,
        due: usize,
        out: &mut Vec<u8>,
        enough: usize,
        conn: &mut ConnState,
    ) -> usize {
        /// A queue with room for more than this is given back when it is empty.
        const FEW: usize = 64;

        let mut waiting = self.0.waiting.borrow_mut();
        let before = out.len();
        let mut due = due.min(waiting.messages.len());
        while due > 0 && out.len() < enough {
            let Some(message) = waiting.messages.pop_front() else {
                break;
            };
            waiting.bytes -= message.size();
            message.add_to(out, conn);
            due -= 1;
        }
        waiting.on_the_way += out.len() - before;
        if waiting.messages.is_empty() && waiting.messages.capacity() > FEW {
            waiting.messages = VecDeque::new();
        }
        waiting.publish(&self.0.client);
        due
    }

    /// How many bytes of what the connection sends next are messages. They are no replies, so another limit is about
    /// them.
    pub(crate) fn on_the_way(&self) -> usize {
        self.0.waiting.borrow().on_the_way
    }

    /// The connection is sending what it has.
    pub(crate) fn are_sent(&self) {
        self.0.waiting.borrow_mut().on_the_way = 0;
    }

    /// Leave `message` for the client. `false` if it does not get that, because its connection is about to be closed.
    fn leave(&self, message: &Message) -> bool {
        let client = &self.0.client;
        if client.is_killed() {
            return false;
        }
        let mut waiting = self.0.waiting.borrow_mut();
        let limit = self.0.runtime.pubsub_output_buffer_limit();
        // This is about what waits already. So nobody who keeps up is cut off because of a large message.
        if limit > 0 && waiting.bytes as u64 >= limit {
            self.cut_off(waiting.bytes, limit);
            return false;
        }
        waiting.bytes += message.size();
        waiting.messages.push_back(message.clone());
        waiting.publish(client);
        if waiting.messages.len() == 1 {
            // Before the connection waits for anything, it looks here. So the others need not wake it, too.
            client.nudge();
        }
        true
    }

    /// Close the connection, because there are `bytes` for the client, and no more than `limit` is allowed.
    fn cut_off(&self, bytes: usize, limit: u64) {
        let Inner {
            client, counters, ..
        } = &*self.0;
        if !client.is_killed() {
            cut_off(client, counters, "pubsub-output-buffer-limit", bytes, limit);
        }
    }
}

/// Leave a message of these words for all `listeners`. Returns how many get it.
fn leave(listeners: &HashMap<u64, Listener>, words: &[&[u8]]) -> i64 {
    let message = Message::new(words);
    let gets_it = |listener: &Listener| i64::from(listener.leave(&message));
    listeners.values().map(gets_it).sum()
}

/// Channels or patterns, and which clients listen to them. What nobody listens to is not here.
#[derive(Debug, Default)]
pub(crate) struct Listeners(HashMap<Bytes, HashMap<u64, Listener>>);

impl Listeners {
    pub(crate) fn add(&mut self, name: Bytes, listener: Listener) {
        let client = listener.0.client.id;
        self.0.entry(name).or_default().insert(client, listener);
    }

    /// The client with this number does not listen to `name` any more.
    pub(crate) fn remove(&mut self, name: &[u8], client: u64) {
        if let Some(listeners) = self.0.get_mut(name) {
            listeners.remove(&client);
            if listeners.is_empty() {
                self.0.remove(name);
            }
        }
    }

    /// The names that fit `pattern`, or all of them.
    pub(crate) fn names(&self, pattern: Option<&[u8]>) -> Vec<Bytes> {
        let fits = |name: &&Bytes| pattern.is_none_or(|pattern| glob_match(pattern, name));
        self.0.keys().filter(fits).cloned().collect()
    }

    /// How many clients listen to `name`.
    pub(crate) fn count(&self, name: &[u8]) -> i64 {
        self.0.get(name).map_or(0, HashMap::len) as i64
    }
}

/// Who listens to what on this shard.
#[derive(Debug, Default)]
pub(crate) struct ShardPubSub {
    /// `SUBSCRIBE`.
    pub(crate) channels: Listeners,
    /// `PSUBSCRIBE`.
    pub(crate) patterns: Listeners,
    /// `SSUBSCRIBE`. These channels have nothing to do with the others.
    pub(crate) shard_channels: Listeners,
}

impl ShardPubSub {
    /// `PUBLISH`: a message for all who listen to `channel`, and then one for all who listen to a pattern that it fits.
    /// Returns how many get one. As in Redis, a client can be among them more than once, and gets as many.
    pub(crate) fn publish(&self, channel: &[u8], payload: &[u8]) -> i64 {
        let mut count = match self.channels.0.get(channel) {
            Some(listeners) => leave(listeners, &[b"message", channel, payload]),
            None => 0,
        };
        for (pattern, listeners) in &self.patterns.0 {
            if glob_match(pattern, channel) {
                count += leave(listeners, &[b"pmessage", pattern, channel, payload]);
            }
        }
        count
    }

    /// Whether anybody listens to a channel or a pattern. Events of the keyspace are only for them.
    pub(crate) fn has_listeners(&self) -> bool {
        !(self.channels.0.is_empty() && self.patterns.0.is_empty())
    }

    /// Whether anybody listens to a sharded channel.
    pub(crate) fn has_shard_listeners(&self) -> bool {
        !self.shard_channels.0.is_empty()
    }

    /// Close the connections of all who listen to events of the keyspace. There were `bytes` of events for this shard,
    /// and no more than `limit` is allowed.
    pub(crate) fn cut_off_from_events(&self, bytes: usize, limit: u64) {
        const BEGIN: [&[u8]; 2] = [b"__keyspace@", b"__keyevent@"];

        let is_one = |channel: &[u8]| BEGIN.iter().any(|begin| channel.starts_with(begin));
        let may_fit_one = |pattern: &[u8]| {
            let special = |byte: &u8| b"*?[\\".contains(byte);
            let Some(end) = pattern.iter().position(special) else {
                return is_one(pattern);
            };
            let before = &pattern[..end];
            is_one(before) || BEGIN.iter().any(|begin| begin.starts_with(before))
        };
        let channels = self.channels.0.iter().filter(|(name, _)| is_one(name));
        let patterns = self.patterns.0.iter().filter(|(name, _)| may_fit_one(name));
        for (_, listeners) in channels.chain(patterns) {
            for listener in listeners.values() {
                listener.cut_off(bytes, limit);
            }
        }
    }

    /// Another node, or none, has the slots now of which `is_here` does not say that they are here. So nobody publishes
    /// anything here any more for the sharded channels in these slots. Whoever has listened to one does not any more, and
    /// hears of that as in Redis, after everything that has been published before.
    pub(crate) fn let_go(&mut self, is_here: impl Fn(u16) -> bool) {
        self.shard_channels.0.retain(|name, listeners| {
            let stays = is_here(key_slot(name));
            if !stays {
                let message = Message(Rc::new(Content::Gone(name[..].into())));
                for listener in listeners.values() {
                    listener.leave(&message);
                }
            }
            stays
        });
    }

    /// `SPUBLISH`: a message for all who listen to the sharded channel `channel`. Returns how many get it.
    pub(crate) fn publish_sharded(&self, channel: &[u8], payload: &[u8]) -> i64 {
        match self.shard_channels.0.get(channel) {
            Some(listeners) => leave(listeners, &[b"smessage", channel, payload]),
            None => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_log::log_of;
    use ironcache_config::Config;
    use ironcache_observe::clients::Nudges;
    use ironcache_protocol::{Value, encode_to_vec};
    use std::pin::pin;
    use std::task::{Context, Waker};

    const MEGABYTE: u64 = 1024 * 1024;

    fn runtime(limit: u64) -> Arc<RuntimeConfig> {
        RuntimeConfig::from_config(&Config {
            pubsub_output_buffer_limit: limit,
            ..Config::default()
        })
    }

    /// The client with the number `id`.
    fn listener(id: u64, runtime: &Arc<RuntimeConfig>) -> Listener {
        let addr = format!("1.1.1.1:{id}");
        let client = Arc::new(ClientHandle::new(id, addr, String::new(), 7, 0));
        Listener::new(client, Arc::clone(runtime), ShardCounters::default())
    }

    /// A connection that does not know of anything that its client listens to.
    fn conn(proto: ProtoVersion) -> ConnState {
        ConnState::new(1, proto, false, String::new(), String::new())
    }

    /// What the client is sent next.
    fn all(listener: &Listener) -> String {
        all_on(&mut conn(ProtoVersion::Resp2), listener)
    }

    fn all_on(conn: &mut ConnState, listener: &Listener) -> String {
        let mut out = Vec::new();
        let left = listener.pass_on(usize::MAX, &mut out, usize::MAX, conn);
        assert_eq!(left, 0);
        listener.are_sent();
        String::from_utf8(out).unwrap()
    }

    fn message(words: &[&str]) -> String {
        let words = words.iter().map(|word| Value::bulk_str(word)).collect();
        let bytes = encode_to_vec(&Value::Push(words), ProtoVersion::Resp2);
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn a_message_looks_as_the_encoder_makes_it() {
        for payload in ["", "x", "123456789", "1234567890", &"x".repeat(99_999)] {
            for proto in [ProtoVersion::Resp2, ProtoVersion::Resp3] {
                let words = ["pmessage", "n*", "news", payload];
                let message = Message::new(&words.map(str::as_bytes));
                let Content::Published(bytes) = &*message.0 else {
                    unreachable!()
                };
                assert_eq!(bytes.len(), bytes.capacity());
                let mut out = b"+OK\r\n".to_vec();
                message.add_to(&mut out, &mut conn(proto));
                let expected = Value::Push(words.map(Value::bulk_str).to_vec());
                assert_eq!(out[5..], encode_to_vec(&expected, proto));
                assert!(out.starts_with(b"+OK\r\n"));
            }
        }
    }

    #[test]
    fn everybody_gets_what_they_listen_to() {
        let runtime = runtime(MEGABYTE);
        let [a, b, c] = [1, 2, 3].map(|id| listener(id, &runtime));
        let mut table = ShardPubSub::default();
        for client in [&a, &b] {
            table.channels.add("news".into(), client.clone());
        }
        table.channels.add("weather".into(), a.clone());
        // Twice is once.
        table.channels.add("weather".into(), a.clone());
        for pattern in ["n*", "*s", "w*"] {
            table.patterns.add(pattern.into(), b.clone());
        }
        table.shard_channels.add("news".into(), c.clone());

        assert_eq!(table.publish(b"news", b"one"), 4);
        assert_eq!(table.publish(b"weather", b"rain"), 2);
        assert_eq!(table.publish(b"nobody", b"x"), 1);
        assert_eq!(table.publish(b"else", b"x"), 0);
        assert_eq!(table.publish_sharded(b"news", b"two"), 1);
        assert_eq!(table.publish_sharded(b"weather", b"x"), 0);

        let news = message(&["message", "news", "one"]);
        assert_eq!(
            all(&a),
            news.clone() + &message(&["message", "weather", "rain"])
        );
        // The patterns come in any order.
        let of_b = all(&b);
        assert!(of_b.starts_with(&news), "{of_b}");
        for words in [
            ["pmessage", "n*", "news", "one"],
            ["pmessage", "*s", "news", "one"],
            ["pmessage", "w*", "weather", "rain"],
            ["pmessage", "n*", "nobody", "x"],
        ] {
            assert!(of_b.contains(&message(&words)), "{words:?} in {of_b}");
        }
        assert_eq!(of_b.matches("message\r\n").count(), 5);
        assert_eq!(all(&c), message(&["smessage", "news", "two"]));
    }

    /// Another node has its slot. The client hears of that after everything that was published before.
    #[test]
    fn a_client_hears_that_a_sharded_channel_is_gone() {
        for proto in [ProtoVersion::Resp2, ProtoVersion::Resp3] {
            let push = |word: &str, name: &str, last: Value| {
                let words = vec![Value::bulk_str(word), Value::bulk_str(name), last];
                String::from_utf8(encode_to_vec(&Value::Push(words), proto)).unwrap()
            };
            let message = |name: &str, text| push("smessage", name, Value::bulk_str(text));
            let gone = |name: &str, left| push("sunsubscribe", name, Value::Integer(left));

            let runtime = runtime(MEGABYTE);
            let [a, b] = [1, 2].map(|id| listener(id, &runtime));
            let [mut conn_a, mut conn_b] = [conn(proto), conn(proto)];
            let mut table = ShardPubSub::default();
            for name in ["a", "{a}2", "b"] {
                table.shard_channels.add(name.into(), a.clone());
                conn_a.sub_shard_channels.insert(name.into());
            }
            // This is another channel, although it has the same name.
            table.channels.add("a".into(), a.clone());
            conn_a.sub_channels.insert("a".into());
            table.shard_channels.add("b".into(), b.clone());
            conn_b.sub_shard_channels.insert("b".into());

            assert_eq!(table.publish_sharded(b"a", b"one"), 1);
            table.let_go(|slot| slot != key_slot(b"a"));
            assert_eq!(table.publish_sharded(b"a", b"two"), 0);
            assert_eq!(table.publish_sharded(b"b", b"three"), 2);
            let heard = all_on(&mut conn_a, &a);
            // They go in any order.
            let gone_first = |[first, second]: [&str; 2]| gone(first, 2) + &gone(second, 1);
            let expected = [["a", "{a}2"], ["{a}2", "a"]]
                .map(|names| message("a", "one") + &gone_first(names) + &message("b", "three"));
            assert!(expected.contains(&heard), "{heard}");
            assert_eq!(conn_a.sub_shard_channels.len(), 1);

            table.let_go(|_| true);
            assert!(table.has_shard_listeners());
            table.let_go(|_| false);
            assert!(!table.has_shard_listeners());
            assert_eq!(all_on(&mut conn_a, &a), gone("b", 0));
            assert!(conn_b.is_subscriber());
            assert_eq!(
                all_on(&mut conn_b, &b),
                message("b", "three") + &gone("b", 0)
            );
            assert!(!conn_b.is_subscriber());

            assert_eq!(table.publish(b"a", b"four"), 1);
            assert!(conn_a.is_subscriber());
            let words = ["message", "a", "four"].map(Value::bulk_str).to_vec();
            let expected = encode_to_vec(&Value::Push(words), proto);
            assert_eq!(all_on(&mut conn_a, &a).as_bytes(), expected);
        }
    }

    #[test]
    fn it_is_known_who_may_hear_of_events() {
        for (name, as_channel, as_pattern) in [
            ("__keyspace@0__:a", true, true),
            ("__keyevent@7__:set", true, true),
            ("news", false, false),
            ("", false, false),
            ("__key", false, false),
            ("*", false, true),
            ("_*", false, true),
            ("__key*", false, true),
            ("__keyspace@*", true, true),
            ("__keyspace@0__:a*", true, true),
            ("?_keyspace@0__:a", false, true),
            ("[_]*", false, true),
            ("\\__keyspace@0__:a", false, true),
            ("news*", false, false),
            ("__keys*", false, true),
            ("__keyword*", false, false),
            ("__keyspaces@*", false, false),
        ] {
            for (is_pattern, expected) in [(false, as_channel), (true, as_pattern)] {
                let listener = listener(1, &runtime(0));
                let mut table = ShardPubSub::default();
                assert!(!table.has_listeners());
                // This one stays in any case.
                let other = self::listener(2, &runtime(0));
                table.shard_channels.add(name.into(), other.clone());
                assert!(!table.has_listeners());
                let names = if is_pattern {
                    &mut table.patterns
                } else {
                    &mut table.channels
                };
                names.add(name.into(), listener.clone());
                assert!(table.has_listeners());
                table.cut_off_from_events(3, 2);
                let is_cut_off = listener.0.client.is_killed();
                assert_eq!(is_cut_off, expected, "{name:?}, a pattern: {is_pattern}");
                assert!(!other.0.client.is_killed());
            }
        }
    }

    #[test]
    fn a_queue_that_was_long_gives_its_room_back() {
        let runtime = runtime(0);
        let a = listener(1, &runtime);
        let mut table = ShardPubSub::default();
        table.channels.add("news".into(), a.clone());
        for _ in 0..1_000 {
            table.publish(b"news", b"x");
        }
        let room = || a.0.waiting.borrow().messages.capacity();
        assert!(room() >= 1_000);
        let mut conn = conn(ProtoVersion::Resp2);
        let left = a.pass_on(999, &mut Vec::new(), usize::MAX, &mut conn);
        assert_eq!(left, 0);
        assert!(room() >= 1_000);
        all(&a);
        assert_eq!(room(), 0);
    }

    #[test]
    fn what_nobody_listens_to_is_not_there() {
        let runtime = runtime(0);
        let [a, b] = [1, 2].map(|id| listener(id, &runtime));
        let mut names = Listeners::default();
        for (name, client) in [("news", &a), ("news", &b), ("weather", &a)] {
            names.add(name.into(), client.clone());
        }
        let list = |names: &Listeners, pattern: Option<&str>| {
            let mut list = names.names(pattern.map(str::as_bytes));
            list.sort();
            list
        };
        assert_eq!(list(&names, None), ["news", "weather"]);
        assert_eq!(list(&names, Some("n?ws")), ["news"]);
        assert_eq!(
            [&b"news"[..], b"weather", b"n?ws"].map(|name| names.count(name)),
            [2, 1, 0]
        );
        names.remove(b"news", 1);
        names.remove(b"news", 3);
        names.remove(b"weather", 1);
        names.remove(b"weather", 1);
        assert_eq!(list(&names, None), ["news"]);
        assert_eq!(names.count(b"news"), 1);
    }

    /// The figures are those of `CLIENT LIST`.
    #[test]
    fn a_connection_takes_as_much_as_it_can_send_at_once() {
        let client = listener(1, &runtime(MEGABYTE));
        let mut table = ShardPubSub::default();
        table.channels.add("c".into(), client.clone());
        let one = message(&["message", "c", "0"]);
        let size = one.len() + 48;
        for payload in ["0", "1", "2", "3"] {
            assert_eq!(table.publish(b"c", payload.as_bytes()), 1);
        }
        let figures = || {
            let Messages { count, bytes } = client.0.client.messages();
            (count as usize, bytes as usize, client.on_the_way())
        };
        assert_eq!(figures(), (4, 4 * size, 0));

        let mut out = b"+OK\r\n".to_vec();
        let mut conn = conn(ProtoVersion::Resp2);
        let mut take = |due, enough| client.pass_on(due, &mut out, enough, &mut conn);
        // There is enough already.
        assert_eq!(take(3, 5), 3);
        assert_eq!(figures(), (4, 4 * size, 0));
        assert_eq!(take(3, 5 + one.len() + 1), 1);
        assert_eq!(figures(), (2, 2 * size, 2 * one.len()));
        assert_eq!(take(1, usize::MAX), 0);
        assert_eq!(take(0, usize::MAX), 0);
        assert_eq!(figures(), (1, size, 3 * one.len()));
        client.are_sent();
        assert_eq!(take(usize::MAX, usize::MAX), 0);
        assert_eq!(figures(), (0, 0, one.len()));
        let all = ["0", "1", "2", "3"].map(|payload| message(&["message", "c", payload]));
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "+OK\r\n".to_owned() + &all.concat()
        );
    }

    #[test]
    fn a_client_that_does_not_read_is_cut_off() {
        let runtime = runtime(MEGABYTE);
        let [slow, quick] = [1, 2].map(|id| listener(id, &runtime));
        let mut table = ShardPubSub::default();
        for client in [&slow, &quick] {
            table.channels.add("c".into(), client.clone());
        }
        let payload = vec![b'x'; 300 * 1024];
        // The fourth one is beyond the limit, but that is not known before it is there.
        for _ in 0..4 {
            assert_eq!(table.publish(b"c", &payload), 2);
            assert!(!all(&quick).is_empty());
        }
        let cut_off = |client: &Listener| {
            let count = client.0.counters.snapshot().clients_cut_off;
            (client.0.client.is_killed(), count)
        };
        assert_eq!([&slow, &quick].map(cut_off), [(false, 0); 2]);
        let (count, log) = log_of(|| [(); 3].map(|()| table.publish(b"c", b"x")));
        assert_eq!(count, [1; 3]);
        assert_eq!([&slow, &quick].map(cut_off), [(true, 1), (false, 0)]);
        assert_eq!(slow.count(), 4);
        assert_eq!(quick.count(), 3);
        // Once, and with what somebody needs who looks for the reason.
        assert_eq!(log.lines().count(), 1, "{log}");
        for part in [
            "1.1.1.1:1",
            "limit=1048576",
            "setting=\"pubsub-output-buffer-limit\"",
        ] {
            assert!(log.contains(part), "{part} in {log}");
        }
    }

    #[test]
    fn nobody_is_cut_off_for_a_large_message_or_without_a_limit() {
        let runtime = runtime(MEGABYTE);
        let client = listener(1, &runtime);
        let mut table = ShardPubSub::default();
        table.channels.add("c".into(), client.clone());
        let payload = vec![b'x'; 5 * 1024 * 1024];
        for _ in 0..3 {
            assert_eq!(table.publish(b"c", &payload), 1);
            assert!(all(&client).len() > payload.len());
        }
        runtime.set_pubsub_output_buffer_limit(0);
        for _ in 0..3 {
            assert_eq!(table.publish(b"c", &payload), 1);
        }
        assert_eq!(client.count(), 3);
        assert!(!client.0.client.is_killed());
    }

    /// Or somebody who reads slowly would keep the shard busy with every message.
    #[test]
    fn only_the_first_message_wakes_the_connection() {
        let client = listener(1, &runtime(MEGABYTE));
        let mut table = ShardPubSub::default();
        table.channels.add("c".into(), client.clone());
        let mut nudges = Nudges::of(&client.0.client);
        let mut is_woken = || {
            let context = &mut Context::from_waker(Waker::noop());
            pin!(nudges.wait()).poll(context).is_ready()
        };
        for _ in 0..2 {
            assert!(!is_woken());
            table.publish(b"c", b"x");
            assert!(is_woken());
            table.publish(b"c", b"y");
            assert!(!is_woken());
            all(&client);
        }
    }
}

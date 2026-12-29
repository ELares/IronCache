// SPDX-License-Identifier: MIT OR Apache-2.0
//! How those who listen to the keyspace hear of what has happened there (SERVER_PUSH.md, "Keyspace notifications").
//!
//! A command notes its events on the shard that it runs on ([`notify`]). Those who listen have their connections on any
//! shard. So each shard has a [`Feed`], where the others leave all events of a command at once. Nobody ever waits for
//! another shard here: two that waited for each other would do so for ever (#543).
//!
//! A client gets the events in the order in which they happened, as far as one of them came before the other. It takes
//! two rules for that:
//!
//! - Events are in all feeds before the locks of their command are given back, and before anybody gets a reply
//!   ([`publish`]). So whatever follows from it is behind them in every feed. (Only a client that has waited in a
//!   blocking command gets its reply first, or it could hear of its own `lpop` before it has the element.)
//! - Before a shard leaves a message for its own clients, or changes who listens to what, it takes in what is in its
//!   feed ([`take_in`]).

use crate::coordinator::{Inbox, ShardWork};
use crate::persist::lock;
use crate::pubsub::ShardPubSub;
use crate::serve::shard_pubsub;
use ironcache_config::notify::{self, KeyspaceEvent};
use ironcache_server::dispatch::ServerContext;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// All events of a command, or of a part of a transaction. The feeds share them.
#[derive(Debug)]
struct Events {
    list: Vec<KeyspaceEvent>,
    /// How much memory they take.
    bytes: usize,
}

impl Events {
    fn new(list: Vec<KeyspaceEvent>) -> Self {
        let size = |event: &KeyspaceEvent| size_of::<KeyspaceEvent>() + event.key.capacity();
        let bytes = list.iter().map(size).sum();
        Events { list, bytes }
    }
}

/// What the other shards have to tell those who listen on this one.
///
/// Two things about it can be asked without the lock. Whoever has to know of a change there has heard from the thread
/// that made it that something is done, so `Relaxed` is enough.
#[derive(Debug)]
pub(crate) struct Feed {
    /// Leads to this shard.
    queue: mpsc::Sender<ShardWork>,
    /// Whether anybody here listens to a channel or a pattern. If not, nobody has to know what happens elsewhere.
    has_listeners: AtomicBool,
    /// Whether anybody here listens to a sharded channel. These have no events.
    has_shard_listeners: AtomicBool,
    /// Whether there is anything new.
    has_news: AtomicBool,
    news: Mutex<News>,
}

#[derive(Debug, Default)]
struct News {
    events: Vec<Arc<Events>>,
    /// How much memory they take, or took before they were `lost`.
    bytes: usize,
    /// There was more than the limit allows, which was this. Then `events` are not all that has happened.
    lost: Option<u64>,
    /// Whether a [`ShardWork::Events`] is in the queue.
    is_called: bool,
}

impl Feed {
    pub(crate) fn new(queue: mpsc::Sender<ShardWork>) -> Self {
        Feed {
            queue,
            has_listeners: AtomicBool::new(false),
            has_shard_listeners: AtomicBool::new(false),
            has_news: AtomicBool::new(false),
            news: Mutex::default(),
        }
    }

    /// Whether somebody here may want to hear what a client publishes. `is_sharded`: with `SPUBLISH`.
    pub(crate) fn may_want(&self, is_sharded: bool) -> bool {
        let has_any = if is_sharded {
            &self.has_shard_listeners
        } else {
            &self.has_listeners
        };
        has_any.load(Ordering::Relaxed)
    }

    /// Leave `events` here. A `limit` of 0 is none.
    fn leave(&self, events: &Arc<Events>, limit: u64) {
        if !self.may_want(false) {
            return;
        }
        let mut news = lock(&self.news);
        // As with a client that does not read, this is about what waits already.
        if limit > 0 && news.bytes as u64 >= limit {
            news.events = Vec::new();
            news.lost = Some(limit);
        } else {
            news.bytes += events.bytes;
            news.events.push(Arc::clone(events));
        }
        self.has_news.store(true, Ordering::Relaxed);
        let mut place = None;
        if !news.is_called {
            // If the queue is full, the shard has work to do, and it looks here before each piece of that.
            place = self.queue.try_reserve().ok();
            news.is_called = place.is_some();
        }
        // It wakes up at once, and then it wants the lock.
        drop(news);
        if let Some(place) = place {
            place.send(ShardWork::Events);
        }
    }

    /// Take everything that is here.
    fn take(&self) -> News {
        let mut news = lock(&self.news);
        self.has_news.store(false, Ordering::Relaxed);
        let left = News {
            is_called: news.is_called,
            ..News::default()
        };
        std::mem::replace(&mut news, left)
    }
}

/// Tell all who listen what has happened on this shard, `home`, since this was done the last time.
///
/// This is part of what follows from everything that changes data ([`crate::coordinator::follow_up`]). A transaction
/// calls it after each of its parts as well. If nothing has happened, or nobody is to know, it is a look at a
/// thread-local.
pub(crate) fn publish(ctx: &ServerContext, inbox: &Inbox, home: usize) {
    if !notify::has_pending() {
        return;
    }
    let events = Arc::new(Events::new(notify::drain()));
    let limit = ctx.runtime.pubsub_output_buffer_limit();
    for (shard, feed) in inbox.feeds().iter().enumerate() {
        if shard != home {
            feed.leave(&events, limit);
        }
    }
    take_in(inbox, home);
    tell(&shard_pubsub().borrow(), &events.list);
}

/// Tell those who listen on this shard, `home`, what others have left in its feed. Mostly there is nothing, and this is
/// a relaxed load.
pub(crate) fn take_in(inbox: &Inbox, home: usize) {
    let feed = &inbox.feeds()[home];
    if !feed.has_news.load(Ordering::Relaxed) {
        return;
    }
    let news = feed.take();
    let table = shard_pubsub();
    let table = table.borrow();
    if let Some(limit) = news.lost {
        // They notice that. They would not notice that some events are missing.
        table.cut_off_from_events(news.bytes, limit);
    }
    for events in &news.events {
        tell(&table, &events.list);
    }
}

/// This shard, `home`, has got its [`ShardWork::Events`].
pub(crate) fn is_called(inbox: &Inbox, home: usize) {
    // This comes first. Whoever leaves something after it calls again.
    lock(&inbox.feeds()[home].news).is_called = false;
    take_in(inbox, home);
}

/// Change who listens to what on this shard, `home`. What has happened before is for those who have listened until now.
pub(crate) fn change_listeners<T>(
    inbox: &Inbox,
    home: usize,
    change: impl FnOnce(&mut ShardPubSub) -> T,
) -> T {
    take_in(inbox, home);
    let table = shard_pubsub();
    let mut table = table.borrow_mut();
    let done = change(&mut table);
    let feed = &inbox.feeds()[home];
    let [any, sharded] = [table.has_listeners(), table.has_shard_listeners()];
    feed.has_listeners.store(any, Ordering::Relaxed);
    feed.has_shard_listeners.store(sharded, Ordering::Relaxed);
    done
}

fn tell(table: &ShardPubSub, events: &[KeyspaceEvent]) {
    if !table.has_listeners() {
        return;
    }
    for event in events {
        if event.keyspace {
            table.publish(&event.keyspace_channel(), event.event.as_bytes());
        }
        if event.keyevent {
            table.publish(&event.keyevent_channel(), &event.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blocking::{Wait, Waiting};
    use crate::coordinator::{build_inboxes, fan_out_publish, process_shard_work, run_shard_work};
    use crate::locks::LockSet;
    use crate::shards::{Here, Shards};
    use crate::test_log::begin_log;
    use crate::test_shard::{Client, on_a_shard, run};
    use crate::test_support::context_of;
    use bytes::Bytes;
    use ironcache_config::Config;
    use ironcache_protocol::{ProtoVersion, Request};
    use ironcache_runtime::bootstrap::ShardId;
    use ironcache_server::cmd_keyspace::record_rename;
    use ironcache_server::{ConnState, ICPUBLISH, ICSPUBLISH, parse_block};
    use std::pin::{Pin, pin};
    use std::task::{Context, Wake, Waker};
    use std::time::Duration;
    use tokio::sync::oneshot;

    const MEGABYTE: usize = 1024 * 1024;

    /// A server with one shard that tells of everything.
    fn context() -> ServerContext {
        context_of(Config {
            shards: 1,
            notify_keyspace_events: "KEA".to_owned(),
            pubsub_output_buffer_limit: MEGABYTE as u64,
            ..Config::default()
        })
    }

    /// There has been a `SET` of these keys.
    fn events(keys: &[&str]) -> Arc<Events> {
        let event = |key: &&str| KeyspaceEvent {
            db: 0,
            event: "set",
            key: key.as_bytes().to_vec(),
            keyspace: true,
            keyevent: true,
        };
        Arc::new(Events::new(keys.iter().map(event).collect()))
    }

    /// Another shard has something to tell shard 0.
    fn elsewhere(inbox: &Inbox, key: &str) {
        inbox.feeds()[0].leave(&events(&[key]), MEGABYTE as u64);
    }

    /// What is in the feed of a shard.
    fn left_for(inbox: &Inbox, shard: usize) -> Vec<String> {
        let name = |event: &KeyspaceEvent| {
            let key = String::from_utf8_lossy(&event.key);
            format!("{} {key}", event.event)
        };
        let bundle = |events: &Arc<Events>| {
            let names: Vec<String> = events.list.iter().map(name).collect();
            names.join(", ")
        };
        let news = lock(&inbox.feeds()[shard].news);
        news.events.iter().map(bundle).collect()
    }

    /// The next lines that a client gets, without the lengths of the words.
    async fn next(client: &mut Client, words: usize) -> String {
        let mut got = Vec::new();
        while got.len() < words {
            let line = client.reply().await;
            if !line.starts_with(['*', '$']) {
                got.push(line);
            }
        }
        got.join(" ")
    }

    async fn listen(client: &mut Client, command: &str) {
        client.send(command).await;
        assert!(next(client, 3).await.ends_with(" :1"));
    }

    #[test]
    fn a_shard_is_told_if_somebody_listens_there() {
        on_a_shard(context(), |ctx| async move {
            let (inbox, mut queues) = build_inboxes(3);
            inbox.feeds()[1]
                .has_listeners
                .store(true, Ordering::Relaxed);
            for command in ["MSET a 1 b 2", "GET a", "SET c 3"] {
                assert_eq!(run(&ctx, 0, command), Some(true));
                publish(&ctx, &inbox, 0);
            }
            assert_eq!(left_for(&inbox, 1), ["set a, set b", "set c"]);
            assert_eq!(left_for(&inbox, 2), [""; 0]);

            // Until it comes, one call is enough.
            assert!(matches!(queues[1].try_recv(), Ok(ShardWork::Events)));
            for queue in &mut queues {
                assert!(queue.try_recv().is_err());
            }
            is_called(&inbox, 1);
            assert_eq!(left_for(&inbox, 1), [""; 0]);
            run(&ctx, 0, "DEL a");
            publish(&ctx, &inbox, 0);
            assert!(matches!(queues[1].try_recv(), Ok(ShardWork::Events)));
        });
    }

    /// Each shard that is asked has to wake up and answer.
    #[test]
    fn a_message_only_goes_where_somebody_listens() {
        on_a_shard(context(), |ctx| async move {
            let (inbox, mut queues) = build_inboxes(3);
            let mut asked = |verb| {
                let mut publishes = pin!(fan_out_publish(&inbox, verb, b"news", b"x", 0));
                let mut context = Context::from_waker(Waker::noop());
                let is_done = publishes.as_mut().poll(&mut context).is_ready();
                let work = queues.iter_mut().map(|queue| queue.try_recv().ok());
                let shards: Vec<usize> = work
                    .enumerate()
                    .filter_map(|(shard, work)| work.map(|_| shard))
                    .collect();
                assert_eq!(is_done, shards.is_empty());
                shards
            };
            assert_eq!([ICPUBLISH, ICSPUBLISH].map(&mut asked), [[0; 0], []]);
            // There are clients on shard 0, but that is where the message comes from.
            let mut client = Client::connect(&ctx, &inbox).await;
            listen(&mut client, "SUBSCRIBE news").await;
            client.send("SSUBSCRIBE news").await;
            assert_eq!(next(&mut client, 3).await, "ssubscribe news :1");
            assert_eq!([ICPUBLISH, ICSPUBLISH].map(&mut asked), [[0; 0], []]);

            inbox.feeds()[1]
                .has_listeners
                .store(true, Ordering::Relaxed);
            inbox.feeds()[2]
                .has_shard_listeners
                .store(true, Ordering::Relaxed);
            assert_eq!([ICPUBLISH, ICSPUBLISH].map(&mut asked), [[1], [2]]);
        });
    }

    #[test]
    fn it_is_noted_who_listens() {
        on_a_shard(context(), |ctx| async move {
            let inbox = build_inboxes(1).0;
            let mut client = Client::connect(&ctx, &inbox).await;
            let feed = &inbox.feeds()[0];
            let noted = || [false, true].map(|is_sharded| feed.may_want(is_sharded));
            assert_eq!(noted(), [false, false]);
            client.ask("HELLO 3").await;
            for (command, expected) in [
                ("SUBSCRIBE a", [true, false]),
                ("SSUBSCRIBE a", [true, true]),
                ("PSUBSCRIBE a", [true, true]),
                ("UNSUBSCRIBE", [true, true]),
                ("PUNSUBSCRIBE", [false, true]),
                ("SUNSUBSCRIBE", [false, false]),
                ("SSUBSCRIBE a", [false, true]),
                ("PSUBSCRIBE a", [true, true]),
                ("RESET", [false, false]),
            ] {
                client.send(command).await;
                client.send("ECHO done").await;
                while client.reply().await != "done" {}
                assert_eq!(noted(), expected, "{command}");
            }
        });
    }

    #[test]
    fn those_who_listen_get_what_has_happened_meanwhile() {
        on_a_shard(context(), |ctx| async move {
            let (inbox, _queue) = build_inboxes(1);
            let [mut old, mut new] = [
                Client::connect(&ctx, &inbox).await,
                Client::connect(&ctx, &inbox).await,
            ];
            // Nobody listens.
            elsewhere(&inbox, "a");
            assert_eq!(left_for(&inbox, 0), [""; 0]);
            listen(&mut old, "SUBSCRIBE __keyevent@0__:set").await;

            elsewhere(&inbox, "b");
            listen(&mut new, "SUBSCRIBE __keyevent@0__:set").await;
            assert_eq!(next(&mut old, 3).await, "message __keyevent@0__:set b");

            // The next command of the client is not too early either.
            elsewhere(&inbox, "c");
            new.send("PING").await;
            assert_eq!(next(&mut new, 3).await, "message __keyevent@0__:set c");
            assert_eq!(next(&mut new, 2).await, "pong ");
            assert_eq!(next(&mut old, 3).await, "message __keyevent@0__:set c");

            elsewhere(&inbox, "d");
            old.send("UNSUBSCRIBE").await;
            assert_eq!(next(&mut old, 3).await, "message __keyevent@0__:set d");
            let end = "unsubscribe __keyevent@0__:set :0";
            assert_eq!(next(&mut old, 3).await, end);
            assert_eq!(next(&mut new, 3).await, "message __keyevent@0__:set d");

            elsewhere(&inbox, "e");
            new.send("RESET").await;
            assert_eq!(next(&mut new, 3).await, "message __keyevent@0__:set e");
            assert_eq!(new.reply().await, "+RESET");

            // Nobody listens any more.
            elsewhere(&inbox, "f");
            assert_eq!(left_for(&inbox, 0), [""; 0]);
            assert_eq!(old.ask("PING").await, "+PONG");
            assert_eq!(new.ask("PING").await, "+PONG");
        });
    }

    #[test]
    fn what_has_happened_before_comes_first() {
        on_a_shard(context(), |ctx| async move {
            let (inbox, _queue) = build_inboxes(1);
            let mut listener = Client::connect(&ctx, &inbox).await;
            listen(&mut listener, "SUBSCRIBE __keyevent@0__:set").await;
            listener.send("SUBSCRIBE news").await;
            assert_eq!(next(&mut listener, 3).await, "subscribe news :2");
            listener.send("SSUBSCRIBE news").await;
            assert_eq!(next(&mut listener, 3).await, "ssubscribe news :1");
            let mut other = Client::connect(&ctx, &inbox).await;
            for (command, reply, message) in [
                ("PUBLISH news x", ":1", "message news x"),
                ("SPUBLISH news y", ":1", "smessage news y"),
                ("SET b 1", "+OK", "message __keyevent@0__:set b"),
            ] {
                elsewhere(&inbox, "a");
                assert_eq!(other.ask(command).await, reply);
                let first = next(&mut listener, 3).await;
                assert_eq!(first, "message __keyevent@0__:set a", "{command}");
                assert_eq!(next(&mut listener, 3).await, message);
            }
        });
    }

    #[test]
    fn a_shard_with_a_full_queue_notices_as_well() {
        on_a_shard(context(), |ctx| async move {
            let (inbox, mut queues) = build_inboxes(1);
            let queue = &mut queues[0];
            let mut listener = Client::connect(&ctx, &inbox).await;
            listen(&mut listener, "SUBSCRIBE __keyevent@0__:set").await;
            while inbox[0].try_send(ShardWork::StopWaiting(7)).is_ok() {}
            elsewhere(&inbox, "a");
            let work = queue.try_recv().unwrap();
            process_shard_work(&ctx, &inbox, 0, work);
            assert_eq!(next(&mut listener, 3).await, "message __keyevent@0__:set a");

            // Now there is room for a call.
            elsewhere(&inbox, "b");
            let mut last = None;
            while let Ok(work) = queue.try_recv() {
                last = Some(work);
            }
            assert!(matches!(last, Some(ShardWork::Events)));
        });
    }

    #[test]
    fn without_a_limit_there_is_never_too_much() {
        let inbox = build_inboxes(1).0;
        let feed = &inbox.feeds()[0];
        feed.has_listeners.store(true, Ordering::Relaxed);
        for key in ["a", "b"] {
            feed.leave(&events(&[key]), 0);
        }
        assert_eq!(left_for(&inbox, 0), ["set a", "set b"]);
    }

    #[test]
    fn if_there_is_too_much_those_who_listen_notice() {
        on_a_shard(context(), |ctx| async move {
            let (_guard, log) = begin_log();
            let (inbox, _queue) = build_inboxes(1);
            let mut listener = Client::connect(&ctx, &inbox).await;
            listen(&mut listener, "PSUBSCRIBE __key*").await;
            let mut other = Client::connect(&ctx, &inbox).await;
            listen(&mut other, "SUBSCRIBE news").await;

            // It is not about how much comes at once.
            let large = "k".repeat(2 * MEGABYTE);
            elsewhere(&inbox, &large);
            assert_eq!(left_for(&inbox, 0).len(), 1);
            for key in ["a", "b"] {
                elsewhere(&inbox, key);
                assert_eq!(left_for(&inbox, 0), [""; 0]);
            }
            assert_eq!(log.text(), "");
            take_in(&inbox, 0);
            let log = log.text();
            assert_eq!(log.matches("closed a connection").count(), 1, "{log}");
            assert!(log.contains("limit=1048576"), "{log}");
            assert!(log.contains("pubsub-output-buffer-limit"), "{log}");
            assert!(listener.is_closed().await);

            // The others go on, and so does the shard.
            let mut listener = Client::connect(&ctx, &inbox).await;
            listen(&mut listener, "SUBSCRIBE __keyevent@0__:set").await;
            elsewhere(&inbox, "c");
            let mut third = Client::connect(&ctx, &inbox).await;
            assert_eq!(third.ask("PUBLISH news x").await, ":1");
            assert_eq!(next(&mut other, 3).await, "message news x");
            let event = next(&mut listener, 3).await;
            assert_eq!(event, "message __keyevent@0__:set c");
        });
    }

    /// Notices what there is for shard 1 at the moment when a reply comes.
    struct Asker {
        inbox: Inbox,
        found: Mutex<Vec<String>>,
    }

    impl Wake for Asker {
        fn wake(self: Arc<Self>) {
            *lock(&self.found) = left_for(&self.inbox, 1);
        }
    }

    async fn ask<T>(inbox: &Inbox, work: ShardWork, reply: oneshot::Receiver<T>) {
        assert!(inbox.send(0, work).await);
        assert!(reply.await.is_ok());
    }

    fn request(command: &str) -> Request {
        let words = command.split(' ');
        let args = words.map(|word| Bytes::copy_from_slice(word.as_bytes()));
        Request {
            args: args.collect(),
        }
    }

    /// Whoever gets a reply may do something on another shard at once.
    #[test]
    fn the_events_are_there_before_the_reply() {
        on_a_shard(context(), |ctx| async move {
            let (inbox, mut queues) = build_inboxes(2);
            let feed = &inbox.feeds()[1];
            for command in ["RPUSH list a b", "SET old 1 PX 1"] {
                assert_eq!(run(&ctx, 0, command), Some(true));
            }
            publish(&ctx, &inbox, 0);
            std::thread::sleep(Duration::from_millis(5));
            feed.has_listeners.store(true, Ordering::Relaxed);

            // Whoever `asks` has sent something to shard 0 once this has been polled, and then waits for the reply.
            let mut check = |expected: &str, mut asks: Pin<&mut dyn Future<Output = ()>>| {
                let asker = Arc::new(Asker {
                    inbox: inbox.clone(),
                    found: Mutex::default(),
                });
                let waker = Waker::from(Arc::clone(&asker));
                let mut context = Context::from_waker(&waker);
                assert!(asks.as_mut().poll(&mut context).is_pending());
                let work = queues[0].try_recv().unwrap();
                run_shard_work(&ctx, &inbox, 0, work, None, true);
                assert_eq!(*lock(&asker.found), [expected]);
                assert!(asks.as_mut().poll(&mut context).is_ready());
                feed.take();
            };

            // This one comes first, because any other command may find the key whose time is up, too.
            let (reply, replied) = oneshot::channel();
            let watch = ShardWork::Watch {
                db: 0,
                keys: vec!["old".into()],
                reply,
            };
            check("expired old", pin!(ask(&inbox, watch, replied)));

            let (reply, replied) = oneshot::channel();
            let single = ShardWork::Single {
                request: request("SET a 1"),
                db: 0,
                reply,
            };
            check("set a", pin!(ask(&inbox, single, replied)));

            let (reply, replied) = oneshot::channel();
            let batch = ShardWork::Batch {
                requests: vec![request("SET b 1")],
                db: 0,
                proto: ProtoVersion::Resp2,
                reply,
            };
            check("set b", pin!(ask(&inbox, batch, replied)));

            let (reply, replied) = oneshot::channel();
            let transaction = ShardWork::Transaction {
                watched: Vec::new(),
                db: 0,
                commands: vec![request("SET c 1"), request("DEL a")],
                kept: None,
                reply,
            };
            check("set c, del a", pin!(ask(&inbox, transaction, replied)));

            let conn = ConnState::new(1, ProtoVersion::Resp2, true, String::new(), String::new());
            let pop = request("BLPOP list 1");
            let (_waiting, client) = Waiting::new(&conn, &pop, None);
            let (reply, replied) = oneshot::channel();
            let wait = ShardWork::Wait(Box::new(Wait {
                db: 0,
                spec: parse_block(b"BLPOP", &pop).unwrap(),
                client,
                reply,
            }));
            check("lpop list", pin!(ask(&inbox, wait, replied)));

            let shards = Shards {
                ctx: &ctx,
                home: ShardId { index: 1, total: 2 },
                inbox: &inbox,
                db: 0,
            };
            let rename = |here: &mut Here<'_>| record_rename(b"a", b"b", here.db);
            let step = async {
                let done = shards.on_each([(0, LockSet::default(), rename)]).await;
                assert!(done.is_ok());
            };
            check("rename_from a, rename_to b", pin!(step));
        });
    }
}

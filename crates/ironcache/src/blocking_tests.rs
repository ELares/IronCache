// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use crate::test_shard::{connect_to, on_a_shard, request, run, two_shards, until};
use crate::test_support::{PRIMARY, REPLICA, one_of_two, one_of_two_with_raft};
use ironcache_cluster::SlotMap;
use ironcache_repl::status::Replication;
use ironcache_server::ProtoVersion;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::task::spawn_local;
use tokio::time::timeout;

/// The only shard.
const HERE: usize = 0;
const LAYOUT: Layout = Layout::ranges(1);

/// A client that has sent `request`.
fn who_sends(request: &Request) -> (Waiting, Arc<Client>) {
    let conn = ConnState::new(1, ProtoVersion::Resp2, false, String::new(), String::new());
    Waiting::new(&conn, request, None)
}

/// A client that has sent `command`.
fn a_client(command: &str) -> (Waiting, Arc<Client>) {
    who_sends(&request(command))
}

/// Have the client wait here, in the database `db`. Returns its place.
fn wait_here(client: Arc<Client>, db: u32) -> u64 {
    line_up(LAYOUT, HERE, db, client).expect("a blocking command")
}

/// The same for a client that has sent `command`.
fn wait_for(command: &str, db: u32) -> u64 {
    wait_here(a_client(command).1, db)
}

/// Who has this place.
fn at(place: u64) -> Rc<Waiter> {
    LINES.with_borrow(|lines| Rc::clone(&lines.waiting[&place]))
}

fn name(db: u32, data_type: DataType, key: &'static str) -> Name {
    (db, data_type, Bytes::from_static(key.as_bytes()))
}

fn list(key: &'static str) -> Name {
    name(0, DataType::List, key)
}

/// A key has been created.
fn create(name: &Name) {
    appeared(Created::Key(name.0, &name.2, name.1));
}

fn next() -> Option<Name> {
    LINES.with_borrow_mut(Lines::next)
}

fn first(name: &Name) -> Option<u64> {
    LINES.with_borrow(|lines| lines.first(name).map(|(place, _)| place))
}

fn assert_nobody_waits() {
    LINES.with_borrow(|lines| {
        assert!(lines.waiting.is_empty());
        assert!(lines.by_name.is_empty());
    });
    assert_eq!(next(), None);
    assert!(!READY.get());
}

#[test]
fn who_comes_first_is_the_first_in_line() {
    let a = wait_for("BLPOP k 0", 0);
    let b = wait_for("BRPOP j k 0", 0);
    let c = wait_for("BLMOVE k other LEFT LEFT 0", 0);
    assert!(!READY.get());
    assert_eq!((first(&list("k")), first(&list("j"))), (Some(a), Some(b)));
    assert_eq!(first(&list("other")), None, "it is only the destination");

    leave(a);
    assert_eq!(first(&list("k")), Some(b));
    leave(b);
    assert_eq!((first(&list("k")), first(&list("j"))), (Some(c), None));
    leave(b);
    assert_eq!(first(&list("k")), Some(c), "it has left already");
    leave(c);
    assert_nobody_waits();
}

/// However often a client names a key, it is served once, and does not need more memory.
#[test]
fn a_key_named_twice_is_one_place() {
    for command in ["BLPOP k j k k 0", "BLMPOP 0 4 k j k k LEFT"] {
        let place = wait_for(command, 0);
        assert_eq!(first(&list("k")), Some(place));
        assert_eq!(first(&list("j")), Some(place));
        let waiter = at(place);
        assert_eq!(waiter.spec.keys, ["k", "j"]);
        assert_eq!(waiter.touches.keys().count(), 2);
        leave(place);
        assert_nobody_waits();
    }
}

/// A client may wait for ever. Until then it keeps what it needs, and not whatever came with its command.
#[test]
fn a_client_that_waits_keeps_nothing_but_its_command() {
    for command in ["BLPOP k j 0", "BLMOVE k j LEFT LEFT 0"] {
        let input = Bytes::from([command.as_bytes(), &[b' '; 100]].concat());
        let words = command.split(' ');
        let args = words.map(|word| input.slice_ref(word_in(&input, word)));
        let request = Request {
            args: args.collect(),
        };
        let (waiting, client) = who_sends(&request);
        let first = wait_here(Arc::clone(&client), 0);
        drop(request);
        assert!(input.is_unique(), "{command}");

        // Another one comes to the same lines. When the first one has left, nothing of its command is needed.
        let second = wait_for(command, 0);
        let key = client.request.args[1].clone();
        assert!(!key.is_unique());
        leave(first);
        drop((waiting, client));
        assert!(key.is_unique(), "{command}");
        leave(second);
        assert_nobody_waits();
    }
}

/// The place in `input` where `word` is.
fn word_in<'a>(input: &'a [u8], word: &str) -> &'a [u8] {
    let mut places = input.windows(word.len());
    places.find(|part| *part == word.as_bytes()).unwrap()
}

#[test]
fn what_appears_is_noted_once_and_only_if_somebody_waits_for_it() {
    let places = [
        wait_for("BLPOP k 0", 0),
        wait_for("BLPOP j k 0", 0),
        wait_for("BZPOPMIN z 0", 3),
    ];
    let set = name(3, DataType::ZSet, "z");
    for nobody in [
        list("other"),
        name(0, DataType::ZSet, "k"),
        name(1, DataType::List, "k"),
        name(0, DataType::ZSet, "z"),
    ] {
        create(&nobody);
        assert!(!READY.get(), "{nobody:?}");
    }

    for name in [&set, &list("k"), &set, &list("j"), &list("k")] {
        create(name);
        assert!(READY.get());
    }
    assert_eq!(next(), Some(set));
    // It may appear again while the first time is looked into.
    assert_eq!(next(), Some(list("k")));
    create(&list("k"));
    assert_eq!(next(), Some(list("j")));
    assert_eq!(next(), Some(list("k")));
    assert_eq!(next(), None);
    assert!(!READY.get());

    // Everybody has left before it is looked into.
    create(&list("k"));
    places.into_iter().for_each(leave);
    assert_nobody_waits();
}

#[test]
fn any_key_of_two_databases_may_appear_when_they_change_places() {
    let places = [
        wait_for("BLPOP late 0", 2),
        wait_for("BLPOP a 0", 1),
        wait_for("BLPOP b 0", 0),
        wait_for("BZPOPMAX a 0", 1),
    ];
    leave(places[0]);
    let late = wait_for("BLPOP late 0", 1);
    let elsewhere = wait_for("BLPOP a 0", 2);
    appeared(Created::Databases(0, 1));
    let in_order = [
        name(1, DataType::List, "a"),
        list("b"),
        name(1, DataType::ZSet, "a"),
        name(1, DataType::List, "late"),
    ];
    assert_eq!(in_order.map(Some), [next(), next(), next(), next()]);
    assert_eq!(next(), None);

    places.into_iter().for_each(leave);
    leave(late);
    leave(elsewhere);
    assert_nobody_waits();
}

/// The other shards have the rest of the keys. A move stays as it is: its destination matters too.
#[test]
fn a_client_waits_at_a_shard_for_the_keys_of_that_shard() {
    let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
    let layout = Layout::ranges(2);
    let of_shard = |shard| {
        let mine = |key: &&String| layout.shard_of(key.as_bytes()) == shard;
        keys.iter().filter(mine).collect::<Vec<_>>()
    };
    let [zero, one] = [0, 1].map(of_shard);
    assert!(zero.len() >= 2 && one.len() >= 2);
    let here = 1;
    let touches = |waiter: &Waiter, keys: &[&String]| {
        let keys: Vec<Bytes> = keys.iter().map(|&key| key.clone().into()).collect();
        assert_eq!(waiter.touches, LockSet::of_keys(&keys, Access::Write));
    };

    let command = format!("BLPOP {} {} {} {} 0", zero[0], one[1], zero[1], one[0]);
    let place = line_up(layout, here, 0, a_client(&command).1).unwrap();
    let pops = at(place);
    let mine = [one[1], one[0]];
    assert_eq!(pops.spec.keys, mine.map(String::as_str));
    assert_eq!(pops.spec.keys.capacity(), 2, "it keeps room for the others");
    let names = pops.names().map(|(_, _, key)| key);
    assert_eq!(names.collect::<Vec<_>>(), pops.spec.keys);
    touches(&pops, &mine);
    assert!(!pops.moves_away_from(here, layout));
    leave(place);

    for (to, away) in [(zero[0], true), (one[0], false), (one[1], false)] {
        let command = format!("BRPOPLPUSH {} {to} 0", one[1]);
        let place = line_up(layout, here, 0, a_client(&command).1).unwrap();
        let moves = at(place);
        assert_eq!(moves.spec.keys, [one[1].as_str()]);
        assert_eq!(moves.moves_away_from(here, layout), away);
        touches(&moves, &[one[1], to][..if away { 1 } else { 2 }]);
        leave(place);
    }
    assert_nobody_waits();
}

#[test]
fn only_one_can_have_a_client() {
    let status = Status::default();
    assert_eq!(status.take(), Ok(()));
    assert_eq!(status.take(), Err(Status::TAKEN));
    assert!(status.give_back(), "it goes on waiting");

    // Its time is up while a shard has it. So it needs an answer.
    assert_eq!(status.take(), Ok(()));
    assert!(!status.leave());
    assert_eq!(status.take(), Err(Status::LAST));
    assert!(!status.give_back());
    status.end();
    assert_eq!(status.take(), Err(Status::OVER));
    assert!(!status.leave(), "there is an answer");

    let status = Status::default();
    assert!(status.leave());
    assert_eq!(status.take(), Err(Status::OVER));
}

/// What the nodes have agreed on, and how far the copies of this one are.
fn parts(ctx: &ServerContext) -> (&SlotMap, &Replication) {
    let (map, replication) = (&ctx.cluster, &ctx.replication);
    (map.as_ref().unwrap(), replication.as_ref().unwrap())
}

/// Look whether something is over by now.
fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Option<F::Output> {
    match future.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

/// Whatever a client waits for, only the primary gets it. So nobody can wait at a node that is a replica now.
#[test]
fn a_replica_sends_those_away_who_wait() {
    let ctx = one_of_two(PRIMARY);
    let (mut waiting, client) = a_client("BLPOP a 0");
    wait_here(Arc::clone(&client), 0);
    send_away(&ctx);
    assert_eq!(poll(pin!(waiting.answer())), None);

    let (map, replication) = parts(&ctx);
    replication.hand_over(map.role_number(), REPLICA);
    send_away(&ctx);
    assert_eq!(poll(pin!(waiting.answer())), None, "nobody has agreed yet");
    map.fail_over(PRIMARY, REPLICA, None).unwrap();
    // Another shard may have something for it at this moment.
    client.status.take().unwrap();
    send_away(&ctx);
    assert_eq!(poll(pin!(waiting.answer())), None);
    assert!(client.status.give_back());
    send_away(&ctx);
    let moved = ErrorReply::moved(15495, "10.0.0.5:7005");
    let expected = Outcome::Reply(Value::error(moved));
    assert_eq!(poll(pin!(waiting.answer())), Some(expected));
    assert_nobody_waits();
}

/// A slot has moved to another node, and this one still has the others.
#[test]
fn whoever_waits_for_a_key_is_sent_after_its_slot() {
    let ctx = one_of_two(PRIMARY);
    let mut waiting = ["BLPOP a 0", "BLPOP b 0"].map(|command| {
        let (waiting, client) = a_client(command);
        (waiting, wait_here(client, 0))
    });
    let [(a, _), (b, place)] = &mut waiting;
    let (map, replication) = parts(&ctx);
    replication.unsettle([15495].into_iter().collect());
    send_away(&ctx);
    assert_eq!(poll(pin!(a.answer())), None, "nobody has agreed yet");
    map.give_slots(&[15495], REPLICA).unwrap();
    send_away(&ctx);
    let moved = ErrorReply::moved(15495, "10.0.0.5:7005");
    let expected = Outcome::Reply(Value::error(moved));
    assert_eq!(poll(pin!(a.answer())), Some(expected));
    assert_eq!(poll(pin!(b.answer())), None);
    leave(*place);
    assert_nobody_waits();
}

/// It may have been replaced without its knowledge.
#[test]
fn a_primary_that_is_cut_off_sends_those_away_who_wait() {
    let (ctx, raft) = one_of_two_with_raft(PRIMARY);
    let (mut waiting, client) = a_client("BLPOP a 0");
    wait_here(client, 0);
    send_away(&ctx);
    assert_eq!(poll(pin!(waiting.answer())), None);
    raft.cut_off_for_test(true);
    send_away(&ctx);
    assert_eq!(poll(pin!(waiting.answer())), None, "it may be over soon");
    give_up(&ctx);
    let down = ErrorReply::clusterdown("The cluster is down");
    let expected = Outcome::Reply(Value::error(down));
    assert_eq!(poll(pin!(waiting.answer())), Some(expected));
    assert_nobody_waits();
}

#[test]
fn a_client_that_gives_up_still_gets_what_a_shard_has_for_it() {
    let (inbox, mut queues) = coordinator::build_inboxes(2);
    let home = ShardId { index: 0, total: 2 };
    let start = || {
        let (mut waiting, client) = a_client("BLPOP k 0");
        let place = wait_here(Arc::clone(&client), 0);
        waiting.is_in_line(0, place);
        waiting.is_in_line(1, 7);
        (waiting, client)
    };
    let mut told_to_leave = || match queues[1].try_recv() {
        Ok(ShardWork::StopWaiting(place)) => Some(place),
        Ok(other) => panic!("{other:?}"),
        Err(_) => None,
    };
    let reply = || Outcome::Reply(Value::Integer(1));

    let (waiting, client) = start();
    assert_eq!(poll(pin!(waiting.stop(home, &inbox))), Some(None));
    assert_eq!(client.status.take(), Err(Status::OVER));
    assert_eq!(told_to_leave(), Some(7));
    assert_nobody_waits();

    let (waiting, client) = start();
    assert_eq!(client.status.take(), Ok(()));
    let mut stops = pin!(waiting.stop(home, &inbox));
    assert_eq!(poll(stops.as_mut()), None, "a shard has it");
    assert_eq!(told_to_leave(), None);
    client.answer(reply());
    assert_eq!(poll(stops.as_mut()), Some(Some(reply())));
    assert_eq!(told_to_leave(), Some(7));
    assert_nobody_waits();

    // The answer was there before, but nobody had looked.
    let (waiting, client) = start();
    assert_eq!(client.status.take(), Ok(()));
    client.answer(reply());
    assert_eq!(poll(pin!(waiting.stop(home, &inbox))), Some(Some(reply())));
    assert_eq!(told_to_leave(), Some(7));

    let (mut waiting, client) = start();
    assert_eq!(poll(pin!(waiting.answer())), None);
    assert_eq!(client.status.take(), Ok(()));
    client.answer(reply());
    assert_eq!(poll(pin!(waiting.answer())), Some(reply()));
    assert_eq!(poll(pin!(waiting.leave_others(home, &inbox))), Some(()));
    assert_eq!(told_to_leave(), Some(7));
    assert_nobody_waits();
}

/// Otherwise the lines get longer and longer. The connection is on one of two shards, which has the key `b`, and the other
/// one has `a`. (In truth both are this thread, with the same lines.)
#[test]
fn a_client_leaves_every_line_when_its_wait_is_over() {
    on_a_shard(two_shards(), |ctx| async move {
        let (inbox, queues) = coordinator::build_inboxes(2);
        for (shard, mut queue) in queues.into_iter().enumerate() {
            let (ctx, inbox) = (ctx.clone(), inbox.clone());
            spawn_local(async move {
                while let Some(work) = queue.recv().await {
                    coordinator::process_shard_work(&ctx, &inbox, shard, work);
                }
            });
        }
        let home = ShardId { index: 0, total: 2 };
        let (mut client, _) = connect_to(&ctx, &inbox, home).await;
        let in_line = || LINES.with_borrow(|lines| lines.waiting.len());
        for (command, keys) in [
            ("BLPOP a", vec!["a"]),
            ("BLPOP b", vec!["b"]),
            ("BLPOP a b", vec!["a", "b"]),
            ("BRPOP b a b", vec!["b", "a"]),
            ("BLMOVE a b LEFT LEFT", vec!["a"]),
            ("BLMOVE b a LEFT LEFT", vec!["b"]),
        ] {
            // Its time is up.
            send(&mut client, &format!("{command} 0.02")).await;
            hears(&mut client, "*-1\r\n").await;
            until(|| in_line() == 0).await;
            assert_nobody_waits();

            // One of the keys gets an element.
            for &key in &keys {
                send(&mut client, &format!("{command} 0")).await;
                until(|| in_line() == keys.len()).await;
                assert_eq!(run(&ctx, 0, &format!("RPUSH {key} 1")), Some(true));
                let shard = ctx.layout().shard_of(key.as_bytes());
                coordinator::follow_up(&ctx, &inbox, shard, None);
                if command.starts_with("BLMOVE") {
                    hears(&mut client, "$1\r\n1\r\n").await;
                } else {
                    let popped = format!("*2\r\n$1\r\n{key}\r\n$1\r\n1\r\n");
                    hears(&mut client, &popped).await;
                }
                until(|| in_line() == 0).await;
                assert_nobody_waits();
                assert_eq!(run(&ctx, 0, "DEL a b"), Some(true));
            }
        }
    });
}

async fn send(client: &mut TcpStream, command: &str) {
    let line = format!("{command}\r\n");
    client.write_all(line.as_bytes()).await.unwrap();
}

async fn hears(client: &mut TcpStream, reply: &str) {
    let mut sent = Vec::new();
    while sent.len() < reply.len() {
        let more = timeout(Duration::from_secs(10), client.read_buf(&mut sent)).await;
        let more = more.unwrap_or_else(|_| panic!("{reply:?} does not come after {sent:?}"));
        assert_ne!(more.unwrap(), 0, "the connection is closed");
    }
    assert_eq!(String::from_utf8_lossy(&sent), reply);
}

#[test]
fn a_client_whose_shards_are_gone_is_disconnected() {
    let (mut waiting, client) = a_client("BLPOP k 0");
    drop(client);
    assert_eq!(poll(pin!(waiting.answer())), Some(Outcome::Disconnect));
}

/// The connection may end without a word, for example while it sends earlier replies.
#[test]
fn nobody_takes_an_element_for_a_connection_that_is_gone() {
    let (waiting, client) = a_client("BLPOP k 0");
    drop(waiting);
    assert_eq!(client.status.take(), Err(Status::OVER));

    // It ends just when a shard has the client. The answer goes nowhere, and the shard goes on.
    let (waiting, client) = a_client("BLPOP k 0");
    assert_eq!(client.status.take(), Ok(()));
    drop(waiting);
    client.answer(Outcome::nothing());
}

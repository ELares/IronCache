// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use crate::test_support::{PRIMARY, REPLICA, one_of_two, one_of_two_with_raft};
use ironcache_cluster::SlotMap;
use ironcache_repl::status::Replication;
use ironcache_server::{ProtoVersion, parse_block};
use std::pin::pin;
use std::task::Poll;

/// The only shard.
const HERE: usize = 0;
const LAYOUT: Layout = Layout::ranges(1);

/// A client that has sent `command`, and what it waits for.
fn a_client(command: &str) -> (Waiting, Arc<Client>, BlockSpec) {
    let conn = ConnState::new(1, ProtoVersion::Resp2, false, String::new(), String::new());
    let request = Request {
        args: command
            .split(' ')
            .map(|arg| Bytes::copy_from_slice(arg.as_bytes()))
            .collect(),
    };
    let spec = parse_block(request.command(), &request).expect("a blocking command");
    let (waiting, client) = Waiting::new(&conn, &request, None);
    (waiting, client, spec)
}

/// Have a client wait here that has sent `command` in the database `db`. Returns its place.
fn wait_for(command: &str, db: u32) -> u64 {
    let (_, client, spec) = a_client(command);
    line_up(LAYOUT, HERE, db, &spec, client)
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

#[test]
fn a_key_named_twice_is_one_place() {
    let place = wait_for("BLPOP k k 0", 0);
    assert_eq!(first(&list("k")), Some(place));
    leave(place);
    assert_nobody_waits();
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
    let waiter = |place| LINES.with_borrow(|lines| Rc::clone(&lines.waiting[&place]));

    let command = format!("BLPOP {} {} {} {} 0", zero[0], one[1], zero[1], one[0]);
    let (_, client, spec) = a_client(&command);
    let place = line_up(layout, here, 0, &spec, client);
    let pops = waiter(place);
    let mine = [one[1], one[0]].map(|key| key.clone().into_bytes());
    assert_eq!(pops.spec.keys, mine);
    let names = pops.names.iter().map(|(_, _, key)| key.to_vec());
    assert_eq!(names.collect::<Vec<_>>(), mine);
    let touched = LockSet::of_keys(&mine.map(Bytes::from), locks::Access::Write);
    assert_eq!(pops.touches, touched);
    leave(place);

    for (to, away) in [(&zero[0], true), (&one[0], false)] {
        let (_, client, spec) = a_client(&format!("BRPOPLPUSH {} {to} 0", one[1]));
        let place = line_up(layout, here, 0, &spec, client);
        let moves = waiter(place);
        assert_eq!(moves.spec.keys, spec.keys);
        assert_eq!(moves.moves_away_from(here, layout), away);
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
    let (mut waiting, client, spec) = a_client("BLPOP a 0");
    line_up(LAYOUT, HERE, 0, &spec, Arc::clone(&client));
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
        let (waiting, client, spec) = a_client(command);
        (waiting, line_up(LAYOUT, HERE, 0, &spec, client))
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
    let (mut waiting, client, spec) = a_client("BLPOP a 0");
    line_up(LAYOUT, HERE, 0, &spec, client);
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
        let (mut waiting, client, spec) = a_client("BLPOP k 0");
        let place = line_up(LAYOUT, HERE, 0, &spec, Arc::clone(&client));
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

#[test]
fn a_client_whose_shards_are_gone_is_disconnected() {
    let (mut waiting, client, _) = a_client("BLPOP k 0");
    drop(client);
    assert_eq!(poll(pin!(waiting.answer())), Some(Outcome::Disconnect));
}

/// The connection may end without a word, for example while it sends earlier replies.
#[test]
fn nobody_takes_an_element_for_a_connection_that_is_gone() {
    let (waiting, client, _) = a_client("BLPOP k 0");
    drop(waiting);
    assert_eq!(client.status.take(), Err(Status::OVER));
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clients that wait in a blocking command, on a server where they and the keys are on several shards
//! (BLOCKING_COMMANDS.md).
//!
//! A client cannot tell which shard has a key, nor which one it is connected to itself. So who is served
//! and with what must not depend on that. What a single connection sees is tested in `blocking.rs`.

mod common;

use common::made_up::Like;
use common::made_up_waits::compare;
use common::{Client, boot, keys_of_each_shard, run};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;
use tokio::task::JoinSet;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    who_has_waited_longest_is_served_first,
    nobody_overtakes_a_client_that_waits,
    a_waiting_client_is_served_by_whatever_brings_an_element,
    an_element_passes_from_one_waiting_client_to_the_next,
    a_key_of_another_type_is_not_what_a_client_waits_for,
    a_waiting_client_gets_what_a_transaction_leaves,
    who_has_a_reply_does_not_wait_any_more,
    a_waiting_client_can_be_sent_away,
    waiting_clients_do_not_hold_up_the_stop,
    a_right_can_be_taken_from_a_client_that_waits,
    over_the_memory_limit_a_waiting_client_cannot_move_anything,
    every_element_is_taken_once,
);

const SHARDS: usize = 4;

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value";

/// Connections go to the shards in turn, so each shard gets as many of these as the others.
async fn connect(port: u16, count: usize) -> Vec<Client> {
    let mut clients = Vec::new();
    for _ in 0..count {
        clients.push(Client::connect(port).await);
    }
    clients
}

/// Two keys on different shards, the same the other way round, and two keys on one shard.
fn pairs(keys: &[String]) -> [(&str, &str); 3] {
    assert_eq!(keys.len(), 2 * SHARDS);
    [(0, 5), (5, 0), (2, 3)].map(|(a, b)| (keys[a].as_str(), keys[b].as_str()))
}

#[test]
fn it_makes_no_difference_where_clients_wait() {
    run(async {
        let (alone, alone_port) = boot(1);
        for (shards, seed) in [(2, 1), (3, 2), (4, 3), (8, 4)] {
            let (server, port) = boot(shards);
            compare(Like::OneShard, alone_port, port, 3 * shards, seed, 1_500).await;
            server.shutdown_and_join().unwrap();
        }
        alone.shutdown_and_join().unwrap();
    });
}

#[test]
fn who_has_waited_longest_is_served_first() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut clients = connect(port, 2 * SHARDS).await;
        let mut other = Client::connect(port).await;
        for key in keys_of_each_shard(SHARDS, 1) {
            // How to wait, how to bring the elements, and the reply. `#` is the number of the element.
            for (wait, bring, each, reply) in [
                ("BLPOP KEY 0", "RPUSH KEY", " #", "[$KEY $#]"),
                ("BRPOP KEY 0", "LPUSH KEY", " #", "[$KEY $#]"),
                ("BLMPOP 0 1 KEY LEFT", "RPUSH KEY", " #", "[$KEY [$#]]"),
                ("BZPOPMIN KEY 0", "ZADD KEY", " # #", "[$KEY $# $#]"),
                ("BZMPOP 0 1 KEY MIN", "ZADD KEY", " # #", "[$KEY [[$# $#]]]"),
            ] {
                let [wait, bring, reply] = [wait, bring, reply].map(|t| t.replace("KEY", &key));
                let number = |text: &str, n: usize| text.replace('#', &n.to_string());
                for all_at_once in [true, false] {
                    for (n, client) in clients.iter_mut().enumerate() {
                        client.send([&wait]).await;
                        other.until_waiting(n + 1).await;
                    }
                    if all_at_once {
                        let all: String = (0..clients.len()).map(|n| number(each, n)).collect();
                        other.ask_well(format!("{bring}{all}")).await;
                    }
                    for (n, client) in clients.iter_mut().enumerate() {
                        if !all_at_once {
                            let one = number(each, n);
                            other.ask_well(format!("{bring}{one}")).await;
                        }
                        assert_eq!(client.reply().await, number(&reply, n), "{wait}");
                    }
                }
                assert_eq!(other.ask(format!("EXISTS {key}")).await, ":0", "{wait}");
            }
        }
        drop((clients, other));
        server.shutdown_and_join().unwrap();
    });
}

/// Not even who has brought the element can take it back with the next command, be it in the same pipeline.
#[test]
fn nobody_overtakes_a_client_that_waits() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut bringing = connect(port, SHARDS).await;
        let mut waiting = Client::connect(port).await;
        let mut other = Client::connect(port).await;
        for key in keys_of_each_shard(SHARDS, 1) {
            let wait = format!("BLPOP {key} 0");
            for client in &mut bringing {
                waiting.send([&wait]).await;
                other.until_waiting(1).await;
                let bring_and_take = ["RPUSH KEY 1", "LPOP KEY", "LLEN KEY"];
                client
                    .send(bring_and_take.map(|command| command.replace("KEY", &key)))
                    .await;
                for reply in [":1", "$-1", ":0"] {
                    assert_eq!(client.reply().await, reply);
                }
                assert_eq!(waiting.reply().await, format!("[${key} $1]"));

                // The commands of a transaction belong together. What is left after them counts.
                waiting.send([&wait]).await;
                other.until_waiting(1).await;
                let bring_two = [format!("RPUSH {key} 1 2"), format!("LPOP {key}")];
                assert_eq!(client.transaction(&bring_two).await, "[:2 $1]");
                assert_eq!(waiting.reply().await, format!("[${key} $2]"));
            }
        }
        drop((bringing, waiting, other));
        server.shutdown_and_join().unwrap();
    });
}

/// What brings a list with one element to the key `to` of database 0.
const BRINGS_A_LIST: &[&[&str]] = &[
    &["RPUSH to 1"],
    &["LPUSH to 1"],
    &["RPUSH from 1", "RENAME from to"],
    &["RPUSH from 1", "RENAMENX from to"],
    &["RPUSH from 1", "COPY from to"],
    &["RPUSH from 1", "RPOPLPUSH from to"],
    &["RPUSH from 1", "LMOVE from to LEFT RIGHT"],
    &["RPUSH from 1", "BRPOPLPUSH from to 0"],
    &["RPUSH from 1", "BLMOVE from to LEFT RIGHT 0"],
    &["RPUSH from 1", "SORT from STORE to"],
    &["SET to x", "RPUSH from 1", "RENAME from to"],
    &["SET to x", "RPUSH from 1", "COPY from to REPLACE"],
    &["SELECT 1", "RPUSH to 1", "MOVE to 0", "SELECT 0"],
    &["SELECT 1", "RPUSH from 1", "COPY from to DB 0", "SELECT 0"],
    &["SELECT 1", "RPUSH to 1", "SELECT 0", "SWAPDB 0 1"],
    &["MULTI", "RPUSH to 1", "EXEC"],
    &["MULTI", "RPUSH from 1", "RENAME from to", "EXEC"],
];

/// The same with a sorted set.
const BRINGS_A_SORTED_SET: &[&[&str]] = &[
    &["ZADD to 1 1"],
    &["ZINCRBY to 1 1"],
    &["ZADD from 1 1", "RENAME from to"],
    &["ZADD from 1 1", "COPY from to"],
    &["ZADD from 1 1", "ZUNIONSTORE to 1 from"],
    &["ZADD from 1 1", "ZINTERSTORE to 1 from"],
    &["ZADD from 1 1", "ZDIFFSTORE to 1 from"],
    &["ZADD from 1 1", "ZRANGESTORE to from 0 -1"],
    &["SELECT 1", "ZADD to 1 1", "MOVE to 0", "SELECT 0"],
    &["SELECT 1", "ZADD to 1 1", "SELECT 0", "SWAPDB 0 1"],
    &["MULTI", "ZADD from 1 1", "ZUNIONSTORE to 1 from", "EXEC"],
];

#[test]
fn a_waiting_client_is_served_by_whatever_brings_an_element() {
    run(async {
        let (server, port) = boot(SHARDS);
        // On different shards.
        let mut first = Client::connect(port).await;
        let mut second = Client::connect(port).await;
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 2);
        for (from, to) in pairs(&keys) {
            for (all, wait, one_more, score) in [
                (BRINGS_A_LIST, "BLPOP", "RPUSH to 2", false),
                (BRINGS_A_SORTED_SET, "BZPOPMIN", "ZADD to 2 2", true),
            ] {
                let reply = |n: usize| {
                    let score = if score {
                        format!(" ${n}")
                    } else {
                        String::new()
                    };
                    format!("[${to} ${n}{score}]")
                };
                for commands in all {
                    let wait = format!("{wait} {to} 0");
                    first.send([&wait]).await;
                    other.until_waiting(1).await;
                    second.send([&wait]).await;
                    other.until_waiting(2).await;

                    let real = |command: &str| command.replace("from", from).replace("to", to);
                    for command in *commands {
                        other.ask_well(real(command)).await;
                    }
                    assert_eq!(first.reply().await, reply(1), "{commands:?}");
                    // There was only one. The other client goes on waiting.
                    other.ask_well(real(one_more)).await;
                    assert_eq!(second.reply().await, reply(2), "{commands:?}");
                    let exists = other.ask(format!("EXISTS {to}")).await;
                    assert_eq!(exists, ":0", "{commands:?}");
                    other.ask_well("FLUSHALL").await;
                }
            }
        }
        drop((first, second, other));
        server.shutdown_and_join().unwrap();
    });
}

/// Every client on the way hands the element to the next one, and none of them has to do anything for it.
#[test]
fn an_element_passes_from_one_waiting_client_to_the_next() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        // The way goes round all the shards, twice.
        let keys = keys_of_each_shard(SHARDS, 2);
        let of_shard = |n: usize| (0..SHARDS).map(move |shard| 2 * shard + n);
        let way: Vec<&String> = of_shard(0).chain(of_shard(1)).map(|n| &keys[n]).collect();
        let mut clients = connect(port, way.len()).await;
        for round in 0..40 {
            let mut order: Vec<usize> = (0..way.len()).collect();
            if round % 2 == 1 {
                order.reverse();
            }
            for (waiting, &at) in order.iter().enumerate() {
                let from = way[at];
                let command = match way.get(at + 1) {
                    Some(to) if at % 2 == 0 => format!("BLMOVE {from} {to} LEFT RIGHT 0"),
                    Some(to) => format!("BRPOPLPUSH {from} {to} 0"),
                    None => format!("BLPOP {from} 0"),
                };
                clients[at].send([command]).await;
                other.until_waiting(waiting + 1).await;
            }
            other.ask_well(format!("RPUSH {} {round}", way[0])).await;
            for (at, client) in clients.iter_mut().enumerate() {
                let expected = if at + 1 < way.len() {
                    format!("${round}")
                } else {
                    format!("[${} ${round}]", way[at])
                };
                assert_eq!(client.reply().await, expected, "round {round}, {at}");
            }
            let left = other.ask(format!("EXISTS {}", keys.join(" "))).await;
            assert_eq!(left, ":0", "round {round}");
        }

        // From one end to the other.
        clients[0]
            .send([format!("BLMOVE {0} {0} LEFT RIGHT 0", way[0])])
            .await;
        other.until_waiting(1).await;
        other.ask_well(format!("RPUSH {} 1 2", way[0])).await;
        assert_eq!(clients[0].reply().await, "$1");
        let left = other.ask(format!("LRANGE {} 0 -1", way[0])).await;
        assert_eq!(left, "[$2 $1]");
        drop((clients, other));
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_key_of_another_type_is_not_what_a_client_waits_for() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut for_a_list = Client::connect(port).await;
        let mut for_a_sorted_set = Client::connect(port).await;
        let mut other = Client::connect(port).await;
        for key in keys_of_each_shard(SHARDS, 1) {
            for_a_list.send([format!("BLPOP {key} 0")]).await;
            other.until_waiting(1).await;
            for_a_sorted_set.send([format!("BZPOPMIN {key} 0")]).await;
            other.until_waiting(2).await;
            for command in ["SET KEY x", "DEL KEY", "SADD KEY x", "DEL KEY"] {
                other.ask_well(command.replace("KEY", &key)).await;
            }
            other.ask_well(format!("ZADD {key} 1 a 2 b")).await;
            assert_eq!(for_a_sorted_set.reply().await, format!("[${key} $a $1]"));
            assert_eq!(other.ask(format!("ZCARD {key}")).await, ":1");
            other.ask_well(format!("DEL {key}")).await;
            other.ask_well(format!("RPUSH {key} v")).await;
            assert_eq!(for_a_list.reply().await, format!("[${key} $v]"));

            // If it is there from the start, the client does not wait at all.
            other.ask_well(format!("SET {key} x")).await;
            assert_eq!(for_a_list.ask(format!("BLPOP {key} 0")).await, WRONG_TYPE);
            other.ask_well(format!("DEL {key}")).await;
        }

        // The place where an element goes is only looked at when there is one.
        let keys = keys_of_each_shard(SHARDS, 2);
        for (from, to) in pairs(&keys) {
            other.ask_well(format!("SET {to} x")).await;
            for_a_list
                .send([format!("BLMOVE {from} {to} LEFT LEFT 0")])
                .await;
            other.until_waiting(1).await;
            other.ask_well(format!("RPUSH {from} v")).await;
            assert_eq!(for_a_list.reply().await, WRONG_TYPE);
            assert_eq!(other.ask(format!("LPOP {from}")).await, "$v");
            other.ask_well(format!("DEL {to}")).await;
        }
        drop((for_a_list, for_a_sorted_set, other));
        server.shutdown_and_join().unwrap();
    });
}

/// Nobody gets anything from a transaction before it is over, wherever its keys are.
#[test]
fn a_waiting_client_gets_what_a_transaction_leaves() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut first = Client::connect(port).await;
        let mut second = Client::connect(port).await;
        let mut clients = connect(port, SHARDS).await;
        let keys = keys_of_each_shard(SHARDS, 2);
        for (a, b) in pairs(&keys) {
            for client in &mut clients {
                first.send([format!("BLPOP {a} 0")]).await;
                client.until_waiting(1).await;
                second.send([format!("BLPOP {b} 0")]).await;
                client.until_waiting(2).await;
                let commands = ["RPUSH A 1", "RPUSH B 2", "DEL A"];
                let commands = commands.map(|c| c.replace('A', a).replace('B', b));
                assert_eq!(client.transaction(&commands).await, "[:1 :1 :1]");
                assert_eq!(second.reply().await, format!("[${b} $2]"));
                let commands = [format!("RPUSH {a} 3"), format!("LPOP {a}")];
                assert_eq!(client.transaction(&commands).await, "[:1 $3]");
                let commands = [
                    format!("SET {b} x"),
                    format!("RPUSH {a} 4 5"),
                    format!("LPOP {a}"),
                    format!("DEL {b}"),
                ];
                assert_eq!(client.transaction(&commands).await, "[+OK :2 $4 :1]");
                assert_eq!(first.reply().await, format!("[${a} $5]"));
            }
        }
        drop((first, second, clients));
        server.shutdown_and_join().unwrap();
    });
}

/// The client gives up its places before it gets the reply, so after that nobody takes an element for it.
#[test]
fn who_has_a_reply_does_not_wait_any_more() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut clients = connect(port, SHARDS).await;
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        let all = keys.join(" ");
        let (a, b) = (&keys[0], &keys[1]);
        for client in &mut clients {
            // The time is up.
            for command in [
                format!("BLPOP {a} 0.01"),
                format!("BLPOP {b} 0.01"),
                format!("BRPOP {all} 0.01"),
                format!("BLMPOP 0.01 {SHARDS} {all} LEFT"),
                format!("BLMOVE {a} {b} LEFT LEFT 0.01"),
                format!("BRPOPLPUSH {b} {a} 0.01"),
                format!("BRPOPLPUSH {b} {b} 0.01"),
            ] {
                assert_eq!(client.ask(&command).await, "*-1", "{command}");
                assert_nothing_is_taken(&mut other, &keys).await;
            }
            // There was something in one of the keys.
            for key in &keys {
                client.send([format!("BLPOP {all} 0")]).await;
                other.until_waiting(1).await;
                other.ask_well(format!("RPUSH {key} 1")).await;
                assert_eq!(client.reply().await, format!("[${key} $1]"));
                assert_nothing_is_taken(&mut other, &keys).await;
            }
        }
        drop((clients, other));
        server.shutdown_and_join().unwrap();
    });
}

/// Bring something to each of these keys, and see that it stays there.
async fn assert_nothing_is_taken(client: &mut Client, keys: &[String]) {
    client
        .send(keys.iter().map(|key| format!("RPUSH {key} x")))
        .await;
    for key in keys {
        assert_eq!(client.reply().await, ":1", "{key}");
    }
    let left = client.ask(format!("DEL {}", keys.join(" "))).await;
    assert_eq!(left, format!(":{}", keys.len()));
}

/// It is closed while it waits, and what comes then stays where it is.
#[test]
fn a_waiting_client_can_be_sent_away() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        let all = keys.join(" ");
        let wait = format!("BLPOP {all} 0");

        // By its id. No two clients have the same one, whichever shard they are on.
        let mut clients = connect(port, 3 * SHARDS).await;
        let mut ids = Vec::new();
        for (waiting, client) in clients.iter_mut().enumerate() {
            ids.push(client.ask("CLIENT ID").await.replace(':', ""));
            client.send([&wait]).await;
            other.until_waiting(waiting + 1).await;
        }
        assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), ids.len());
        for (killed, id) in ids.iter().enumerate() {
            assert_eq!(other.ask(format!("CLIENT KILL ID {id}")).await, ":1");
            assert!(clients[killed].is_closed().await, "{id}");
            assert_eq!(other.waiting().await, ids.len() - killed - 1);
        }
        assert_nothing_is_taken(&mut other, &keys).await;

        // Its user is gone.
        other
            .ask_well("ACL SETUSER worker on >secret ~* +@all")
            .await;
        let mut clients = connect(port, SHARDS).await;
        for client in &mut clients {
            client.ask_well("AUTH worker secret").await;
            client.send([&wait]).await;
        }
        other.until_waiting(SHARDS).await;
        assert_eq!(other.ask("ACL DELUSER worker").await, ":1");
        for client in &mut clients {
            assert!(client.is_closed().await);
        }
        assert_nothing_is_taken(&mut other, &keys).await;

        // It goes by itself.
        let mut clients = connect(port, SHARDS).await;
        for client in &mut clients {
            client.send([&wait]).await;
        }
        other.until_waiting(SHARDS).await;
        drop(clients);
        other.until_waiting(0).await;
        assert_nothing_is_taken(&mut other, &keys).await;
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Otherwise the server would wait for them until its patience is over, five seconds later.
#[test]
fn waiting_clients_do_not_hold_up_the_stop() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut clients = connect(port, 2 * SHARDS).await;
        for (n, client) in clients.iter_mut().enumerate() {
            let wait = if n % 2 == 0 { "BLPOP q 0" } else { "WAIT 1 0" };
            client.send([wait]).await;
        }
        other.until_waiting(2 * SHARDS).await;
        drop(other);
        let (stopped, is_stopped) = std::sync::mpsc::channel();
        let stopping = std::thread::spawn(move || {
            server.shutdown_and_join().unwrap();
            stopped.send(()).unwrap();
        });
        let in_time = is_stopped.recv_timeout(Duration::from_secs(4));
        assert!(in_time.is_ok(), "it takes too long");
        stopping.join().unwrap();
        for client in &mut clients {
            assert!(client.is_closed().await);
        }
    });
}

/// It is looked at again when there is something for the client.
#[test]
fn a_right_can_be_taken_from_a_client_that_waits() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut clients = connect(port, SHARDS).await;
        for client in &mut clients {
            for key in keys_of_each_shard(SHARDS, 1) {
                for (taken_away, refused) in [
                    (
                        "-blpop".to_owned(),
                        "-NOPERM User worker has no permissions to run the 'blpop' command",
                    ),
                    (
                        "resetkeys ~other".to_owned(),
                        "-NOPERM No permissions to access a key",
                    ),
                ] {
                    other
                        .ask_well("ACL SETUSER worker reset on >secret ~* +@all")
                        .await;
                    client.ask_well("AUTH worker secret").await;
                    client.send([format!("BLPOP {key} 0")]).await;
                    other.until_waiting(1).await;
                    other
                        .ask_well(format!("ACL SETUSER worker {taken_away}"))
                        .await;
                    // This does not concern it.
                    other.ask_well("ACL SETUSER somebody on").await;
                    assert_eq!(other.ask(format!("RPUSH {key} v")).await, ":1");
                    assert_eq!(client.reply().await, refused);
                    assert_eq!(other.ask(format!("LPOP {key}")).await, "$v");
                }
            }
        }
        drop((clients, other));
        server.shutdown_and_join().unwrap();
    });
}

/// To move an element needs memory, to take one away does not.
#[test]
fn over_the_memory_limit_a_waiting_client_cannot_move_anything() {
    const OOM: &str = "-OOM command not allowed when used memory > 'maxmemory'.";
    run(async {
        let (server, port) = boot(SHARDS);
        let mut moving = Client::connect(port).await;
        let mut taking = Client::connect(port).await;
        let mut other = Client::connect(port).await;
        other
            .ask_well("CONFIG SET maxmemory-policy noeviction")
            .await;
        let keys = keys_of_each_shard(SHARDS, 2);
        let prepared = &keys[7];
        for (from, to) in pairs(&keys) {
            other.ask_well(format!("RPUSH {prepared} 1 2 3")).await;
            moving
                .send([format!("BLMOVE {from} {to} LEFT LEFT 0")])
                .await;
            other.until_waiting(1).await;
            taking.send([format!("BLPOP {from} 0")]).await;
            other.until_waiting(2).await;
            other.ask_well("CONFIG SET maxmemory 1").await;
            // A new name needs no more memory.
            other.ask_well(format!("RENAME {prepared} {from}")).await;
            assert_eq!(moving.reply().await, OOM);
            assert_eq!(taking.reply().await, format!("[${from} $1]"));

            // The same if nobody has to wait.
            for command in [
                format!("BLMOVE {from} {to} LEFT LEFT 0"),
                format!("BRPOPLPUSH {from} {to} 0"),
            ] {
                assert_eq!(moving.ask(&command).await, OOM, "{command}");
            }
            let popped = moving.ask(format!("BLPOP {to} {from} 0")).await;
            assert_eq!(popped, format!("[${from} $2]"));
            assert_eq!(other.ask(format!("LRANGE {from} 0 -1")).await, "[$3]");
            other.ask_well("CONFIG SET maxmemory 0").await;
            other.ask_well("FLUSHALL").await;
        }
        drop((moving, taking, other));
        server.shutdown_and_join().unwrap();
    });
}

/// Take elements from `keys` in many ways until `all_are_there`, and then whatever is left. Returns them.
async fn take(
    port: u16,
    number: usize,
    keys: &[String],
    all_are_there: &Cell<bool>,
) -> Vec<String> {
    let mut client = Client::connect(port).await;
    let own = format!("taken:{number}");
    let mut taken = Vec::new();
    for turn in number.. {
        let is_last_turn = all_are_there.get();
        let [a, b, c] = [0, 3, 5].map(|n| &keys[(turn + n) % keys.len()]);
        let command = match turn % 5 {
            0 => format!("BLPOP {a} 0.02"),
            1 => format!("BRPOP {a} {b} {c} 0.02"),
            2 => format!("BLMPOP 0.02 3 {b} {c} {a} RIGHT COUNT 3"),
            3 => format!("BLMOVE {a} {own} LEFT LEFT 0.02"),
            // It stays among those to be taken.
            _ => format!("BRPOPLPUSH {a} {b} 0.02"),
        };
        let reply = client.ask_well(&command).await;
        match turn % 5 {
            0..3 => {
                let words = reply.split(['[', ']', ' ']);
                let elements = words.filter(|word| word.starts_with("$element:"));
                taken.extend(elements.map(str::to_owned));
            }
            3 if reply != "*-1" => {
                assert_eq!(client.ask(format!("LPOP {own}")).await, reply);
                taken.push(reply);
            }
            _ => {}
        }
        if is_last_turn {
            break;
        }
    }
    for key in keys {
        loop {
            let element = client.ask(format!("LPOP {key}")).await;
            if element == "$-1" {
                break;
            }
            taken.push(element);
        }
    }
    taken
}

/// Bring `count` elements to `keys`, in many ways.
async fn bring(port: u16, number: usize, keys: &[String], count: usize) {
    let mut client = Client::connect(port).await;
    let own = format!("brought:{number}");
    for n in 0..count {
        let element = format!("element:{number}:{n}");
        let [key, look_at] = [0, 1].map(|m| &keys[(number + n + m) % keys.len()]);
        let commands = match n % 4 {
            0 => vec![format!("RPUSH {key} {element}")],
            1 => vec![
                format!("RPUSH {own} {element}"),
                format!("LMOVE {own} {key} LEFT RIGHT"),
            ],
            2 => vec![
                "MULTI".to_owned(),
                format!("LPUSH {key} {element}"),
                format!("LLEN {look_at}"),
                "EXEC".to_owned(),
            ],
            _ => vec![
                format!("RPUSH {own} {element}"),
                format!("BRPOPLPUSH {own} {key} 0"),
            ],
        };
        client.send(&commands).await;
        for command in &commands {
            let reply = client.reply().await;
            assert!(!reply.starts_with('-'), "{command}: {reply}");
        }
        if n % 8 == 0 {
            // Some of the lists run empty, so that somebody has to wait.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Clients and lists are on all the shards.
#[test]
fn every_element_is_taken_once() {
    const EACH: usize = 600;
    run(async {
        let (server, port) = boot(SHARDS);
        let keys = Rc::new(keys_of_each_shard(SHARDS, 2));
        let all_are_there = Rc::new(Cell::new(false));
        let mut taking = JoinSet::new();
        for number in 0..4 * SHARDS {
            let (keys, all_are_there) = (keys.clone(), all_are_there.clone());
            taking.spawn_local(async move { take(port, number, &keys, &all_are_there).await });
        }
        let mut bringing = JoinSet::new();
        for number in 0..2 * SHARDS {
            let keys = keys.clone();
            bringing.spawn_local(async move { bring(port, number, &keys, EACH).await });
        }
        bringing.join_all().await;
        all_are_there.set(true);
        let mut times = BTreeMap::new();
        for element in taking.join_all().await.into_iter().flatten() {
            *times.entry(element).or_insert(0) += 1;
        }
        let again: Vec<_> = times.iter().filter(|(_, times)| **times != 1).collect();
        assert!(again.is_empty(), "{again:?}");
        assert_eq!(times.len(), 2 * SHARDS * EACH);
        server.shutdown_and_join().unwrap();
    });
}

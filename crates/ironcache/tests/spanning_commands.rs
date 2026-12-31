// SPDX-License-Identifier: MIT OR Apache-2.0
//! Commands with several keys, on a server where these are on several shards (COORDINATOR.md).
//!
//! A client cannot tell which shard has a key, so where the keys are must not make a difference. With one
//! shard they are always together, and a command runs in one piece. That is what the others are held
//! against here: made-up commands go to both, and have to do the same. (`differential.rs` does that with a
//! real Redis.)

mod common;

use common::made_up::{Like, compare};
use common::{Client, Reply, boot, keys_of_each_shard, run};
use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use tokio::task::JoinSet;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[test]
fn it_makes_no_difference_where_the_keys_are() {
    run(async {
        let (alone, alone_port) = boot(1);
        for (shards, seed) in [(2, 1), (3, 2), (4, 3), (8, 4)] {
            let (server, port) = boot(shards);
            let connections = 2 * shards;
            compare(Like::OneShard, alone_port, port, connections, seed, 3_000).await;
            server.shutdown_and_join().unwrap();
        }
        alone.shutdown_and_join().unwrap();
    });
}

const SHARDS: usize = 4;

/// Sets of all sizes, for the tests below. How many members each of them has: they are the multiples of
/// the second number. A shard only sends all members of a set if there are at most 512, and otherwise says
/// which of a few it has. The made-up commands above only have small sets.
const SETS: [(usize, usize); 8] = [
    (100, 3),
    (512, 1),
    (513, 1),
    (3_000, 2),
    (3_000, 3),
    (0, 1),
    (5_000, 1),
    (10, 5),
];

/// The reply to `command`: a set of numbers.
async fn numbers(client: &mut Client, command: &str) -> BTreeSet<usize> {
    client.send([command]).await;
    let Reply::Array(items) = client.value().await else {
        panic!("{command} has no set as its reply");
    };
    let numbers = items.iter().map(|item| item.to_string()[1..].parse());
    let numbers: BTreeSet<usize> = numbers.collect::<Result<_, _>>().expect(command);
    assert_eq!(numbers.len(), items.len(), "{command} has a member twice");
    numbers
}

/// The keyspace hits and misses so far.
async fn lookups(client: &mut Client) -> [usize; 2] {
    let names = ["keyspace_hits", "keyspace_misses"];
    client.figures("stats", names).await
}

/// All pairs of these sets, and some more.
#[test]
fn sets_of_any_size_are_combined() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut client = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, SETS.len() / SHARDS);
        let sets = SETS.map(|(count, step)| (0..count).map(|n| n * step).collect::<BTreeSet<_>>());
        for (key, set) in keys.iter().zip(&sets) {
            let members: Vec<String> = set.iter().map(usize::to_string).collect();
            for some in members.chunks(1_000) {
                let command = format!("SADD {key} {}", some.join(" "));
                assert_eq!(client.ask(command).await, format!(":{}", some.len()));
            }
        }

        let (mut hits, mut misses) = (0, 0);
        let mut choices: Vec<Vec<usize>> = Vec::new();
        for a in 0..SETS.len() {
            choices.extend((0..SETS.len()).map(|b| vec![a, b]));
            choices.push(vec![a, (a + 3) % 8, (a + 6) % 8, 6]);
            choices.push(vec![3, 6, a]);
            // The same key more than once.
            choices.push(vec![a, (a + 1) % 8, a]);
            choices.push(vec![6, a, 2, a, 3]);
        }
        for choice in choices {
            let names: Vec<&str> = choice.iter().map(|&n| keys[n].as_str()).collect();
            let names = names.join(" ");
            let first = &sets[choice[0]];
            let others = || choice[1..].iter().map(|&n| &sets[n]);
            let both = others().fold(first.clone(), |all, set| &all & set);
            let count = both.len();
            for limit in [0, 7] {
                let command = format!("SINTERCARD {} {names} LIMIT {limit}", choice.len());
                let count = if limit == 0 { count } else { count.min(limit) };
                assert_eq!(client.ask(&command).await, format!(":{count}"), "{command}");
            }
            for (command, expected) in [
                ("SINTER", both),
                (
                    "SUNION",
                    others().fold(first.clone(), |all, set| &all | set),
                ),
                ("SDIFF", others().fold(first.clone(), |all, set| &all - set)),
            ] {
                let read = format!("{command} {names}");
                assert_eq!(numbers(&mut client, &read).await, expected, "{read}");
                let store = format!("{command}STORE to {names}");
                let count = format!(":{}", expected.len());
                assert_eq!(client.ask(&store).await, count, "{store}");
                let found = numbers(&mut client, "SMEMBERS to").await;
                assert_eq!(found, expected, "{store}");
                hits += usize::from(!found.is_empty());
                misses += usize::from(found.is_empty());
            }
            // These were eight commands about the same sets. However often a shard has to look at a set for
            // one of them, it counts as often as it is named.
            let are_there = choice.iter().filter(|&&n| !sets[n].is_empty()).count();
            hits += 8 * are_there;
            misses += 8 * (choice.len() - are_there);
            assert_eq!(lookups(&mut client).await, [hits, misses], "{names}");
        }

        // All of them have to be sets, also if the result is known without them.
        assert_eq!(client.ask("SET to text").await, "+OK");
        let (none, large) = (&keys[5], &keys[6]);
        for command in [
            "SINTER",
            "SDIFF",
            "SUNION",
            "SINTERSTORE to",
            "SDIFFSTORE to",
        ] {
            for command in [
                format!("{command} {none} {large} to"),
                format!("{command} {large} {none} to"),
            ] {
                let reply = client.ask(&command).await;
                assert!(reply.starts_with("-WRONGTYPE"), "{command}: {reply}");
            }
        }
        assert_eq!(client.ask("GET to").await, "$text");
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// What both servers answer to `command`.
async fn same_answer(clients: &mut [Client; 2], command: &str) -> String {
    let [one, other] = clients;
    let (reply, other) = (one.ask(command).await, other.ask(command).await);
    if reply != other {
        let first = reply.split(' ').zip(other.split(' ')).find(|(a, b)| a != b);
        panic!("{command}: the first difference is {first:?}");
    }
    reply
}

/// The same with sorted sets, and one plain set among them. What a server with one shard answers is right
/// (`cmd_zset_combine.rs`, `differential.rs`).
#[test]
fn sorted_sets_of_any_size_are_combined() {
    const PLAIN: usize = 4;
    const RESULT: &str = "ZRANGE to 0 -1 WITHSCORES";
    run(async {
        let (alone, alone_port) = boot(1);
        let (server, port) = boot(SHARDS);
        let mut clients = [
            Client::connect(alone_port).await,
            Client::connect(port).await,
        ];
        let keys = keys_of_each_shard(SHARDS, SETS.len() / SHARDS);
        for (place, (key, (count, step))) in keys.iter().zip(SETS).enumerate() {
            let command = if place == PLAIN { "SADD" } else { "ZADD" };
            let numbers: Vec<usize> = (0..count).map(|n| n * step).collect();
            for some in numbers.chunks(1_000) {
                let mut words = vec![command.to_owned(), key.clone()];
                for n in some {
                    if place != PLAIN {
                        // It makes a difference in which order such scores are added.
                        words.push(format!("{}.{place}", n % 90));
                    }
                    words.push(n.to_string());
                }
                let reply = same_answer(&mut clients, &words.join(" ")).await;
                assert_eq!(reply, format!(":{}", some.len()));
            }
        }

        let mut choices: Vec<Vec<usize>> = Vec::new();
        for a in 0..SETS.len() {
            choices.extend((0..SETS.len()).map(|b| vec![a, b]));
            choices.push(vec![a, (a + 3) % 8, (a + 6) % 8, 6]);
            // The same key more than once.
            choices.push(vec![a, (a + 1) % 8, a]);
            choices.push(vec![6, a, 2, a]);
        }
        for (number, choice) in choices.iter().enumerate() {
            let names: Vec<&str> = choice.iter().map(|&n| keys[n].as_str()).collect();
            let sources = format!("{} {}", names.len(), names.join(" "));
            let weights = ["-1", "0.1", "inf", "3"][..names.len()].join(" ");
            let options = match number % 4 {
                0 => String::new(),
                1 => " AGGREGATE MIN".to_owned(),
                2 => format!(" WEIGHTS {weights}"),
                _ => format!(" WEIGHTS {weights} AGGREGATE MAX"),
            };
            for command in [
                &format!("ZINTERCARD {sources}"),
                &format!("ZINTERCARD {sources} LIMIT 7"),
                &format!("ZINTER {sources}{options} WITHSCORES"),
                &format!("ZUNION {sources}{options}"),
                &format!("ZDIFF {sources} WITHSCORES"),
                &format!("ZINTERSTORE to {sources}{options}"),
                RESULT,
                &format!("ZUNIONSTORE to {sources}{options}"),
                RESULT,
                &format!("ZDIFFSTORE to {sources}"),
                RESULT,
            ] {
                same_answer(&mut clients, command).await;
            }
            let [alone, several] = &mut clients;
            assert_eq!(lookups(several).await, lookups(alone).await, "{sources}");
        }
        for key in &keys {
            if *key != keys[PLAIN] {
                for range in ["0 -1", "20 700 REV", "(80 7 BYSCORE REV LIMIT 3 600"] {
                    same_answer(&mut clients, &format!("ZRANGESTORE to {key} {range}")).await;
                    same_answer(&mut clients, RESULT).await;
                }
            }
        }

        // All of them have to be sets or sorted sets, also if the result is known without them. That
        // comes before a wrong option.
        same_answer(&mut clients, "SET to text").await;
        let (none, large) = (&keys[5], &keys[6]);
        for command in [
            "ZINTER",
            "ZUNION",
            "ZDIFF",
            "ZINTERCARD",
            "ZINTERSTORE to",
            "ZUNIONSTORE to",
            "ZDIFFSTORE to",
        ] {
            for sources in [format!("{none} {large} to"), format!("{large} {none} to")] {
                for options in ["", " LIMIT x", " WEIGHTS 1 2 x"] {
                    let command = format!("{command} 3 {sources}{options}");
                    let reply = same_answer(&mut clients, &command).await;
                    assert!(reply.starts_with("-WRONGTYPE"), "{command}: {reply}");
                }
            }
            let command = format!("{command} 2 {none} {large} LIMIT x");
            let reply = same_answer(&mut clients, &command).await;
            assert!(reply.starts_with("-ERR"), "{command}: {reply}");
        }
        assert_eq!(same_answer(&mut clients, "GET to").await, "$text");
        drop(clients);
        for server in [alone, server] {
            server.shutdown_and_join().unwrap();
        }
    });
}

/// A shard does not send much without having been asked for it, however few members that is. These sets
/// have only a few, but some of the names are very long.
#[test]
fn sets_with_long_names_are_combined() {
    run(async {
        let (alone, alone_port) = boot(1);
        let (server, port) = boot(SHARDS);
        let mut clients = [
            Client::connect(alone_port).await,
            Client::connect(port).await,
        ];
        let [one, few, some, many] = &keys_of_each_shard(SHARDS, 1)[..] else {
            panic!("there is a key for each shard");
        };
        let long = |numbers: &[usize]| {
            let names = numbers.iter().map(|n| n.to_string().repeat(30_000));
            names.collect::<Vec<_>>()
        };
        let numbers: Vec<String> = (0..600).map(|n| n.to_string()).collect();
        for (kind, has_scores) in [("S", false), ("Z", true)] {
            for (key, names) in [
                (one, long(&[3])),
                (few, long(&[1, 2, 3])),
                (some, [long(&[2, 3, 4]), vec!["7".to_owned()]].concat()),
                (many, [long(&[2, 3]), numbers.clone()].concat()),
            ] {
                let mut words = vec![format!("{kind}ADD"), key.clone()];
                for (n, name) in names.iter().enumerate() {
                    words.extend(has_scores.then(|| n.to_string()));
                    words.push(name.clone());
                }
                let reply = same_answer(&mut clients, &words.join(" ")).await;
                assert_eq!(reply, format!(":{}", names.len()));
            }
            for sources in [
                format!("{few} {some}"),
                format!("{some} {many} {few}"),
                format!("{many} {some} {many}"),
                format!("{many} {some} {one} {some}"),
                format!("{one} {few} {some} {many}"),
            ] {
                let count = sources.split(' ').count();
                let mut commands = vec![format!("{kind}INTERCARD {count} {sources}")];
                for combine in ["INTER", "UNION", "DIFF"] {
                    if has_scores {
                        commands.push(format!("Z{combine} {count} {sources} WITHSCORES"));
                    } else {
                        commands.push(format!("S{combine}STORE to {sources}"));
                        commands.push("SORT to ALPHA".to_owned());
                    }
                }
                for command in &commands {
                    same_answer(&mut clients, command).await;
                }
            }
            same_answer(&mut clients, "FLUSHALL").await;
        }
        drop(clients);
        for server in [alone, server] {
            server.shutdown_and_join().unwrap();
        }
    });
}

/// Have a number of clients send one command each, all at the same moment. Returns the replies.
async fn all_at_once(clients: &mut Vec<Client>, commands: Vec<String>) -> Vec<String> {
    let mut sending = JoinSet::new();
    for (number, command) in commands.into_iter().enumerate() {
        let mut client = clients.remove(0);
        sending.spawn_local(async move {
            let reply = client.ask(command).await;
            (number, client, reply)
        });
    }
    let mut done = sending.join_all().await;
    done.sort_unstable_by_key(|(number, ..)| *number);
    let mut replies = Vec::new();
    for (_, client, reply) in done {
        clients.push(client);
        replies.push(reply);
    }
    replies
}

fn count(replies: &[String], reply: &str) -> usize {
    replies.iter().filter(|other| *other == reply).count()
}

/// These look at one shard to know what to do on another. Of several clients that want the same thing,
/// only one must find it there.
#[test]
fn only_one_client_gets_it() {
    const CLIENTS: usize = 8;
    run(async {
        let (server, port) = boot(SHARDS);
        let mut clients = Vec::new();
        for _ in 0..CLIENTS {
            clients.push(Client::connect(port).await);
        }
        let mut client = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 2 + CLIENTS);
        let of_shard = |shard: usize| &keys[shard * (2 + CLIENTS)..][..2 + CLIENTS];
        let (from, to) = (of_shard(1), of_shard(2));
        let (a, b) = (&from[0], &to[0]);
        for round in 0..100 {
            client.ask("FLUSHALL").await;
            // They want the same two keys. Each names them in another order.
            let set = |n: usize| match n % 2 {
                0 => format!("MSETNX {a} {n} {b} {n}"),
                _ => format!("MSETNX {b} {n} {a} {n}"),
            };
            let replies = all_at_once(&mut clients, (0..CLIENTS).map(set).collect()).await;
            assert_eq!(count(&replies, ":1"), 1, "round {round}: {replies:?}");
            let winner = replies.iter().position(|reply| reply == ":1").unwrap();
            assert_eq!(
                client.ask(format!("MGET {a} {b}")).await,
                format!("[${winner} ${winner}]"),
                "round {round}"
            );

            client
                .send([format!("DEL {a} {b}"), format!("SADD {a} member")])
                .await;
            assert_eq!([client.reply().await, client.reply().await], [":2", ":1"]);
            let replies =
                all_at_once(&mut clients, vec![format!("SMOVE {a} {b} member"); CLIENTS]).await;
            assert_eq!(count(&replies, ":1"), 1, "round {round}: {replies:?}");
            assert_eq!(
                count(&replies, ":0"),
                CLIENTS - 1,
                "round {round}: {replies:?}"
            );
            assert_eq!(client.ask(format!("SMEMBERS {b}")).await, "[$member]");

            // Each has a key of its own, and they all want the same new name for it.
            client.ask(format!("DEL {b}")).await;
            let sources = &from[2..];
            for (n, source) in sources.iter().enumerate() {
                client.ask(format!("SET {source} {n}")).await;
            }
            let renames = sources
                .iter()
                .map(|source| format!("RENAMENX {source} {b}"));
            let replies = all_at_once(&mut clients, renames.collect()).await;
            assert_eq!(count(&replies, ":1"), 1, "round {round}: {replies:?}");
            for (n, source) in sources.iter().enumerate() {
                let at = if replies[n] == ":1" { b } else { source };
                assert_eq!(client.ask(format!("GET {at}")).await, format!("${n}"));
            }
            assert_eq!(
                client.ask(format!("EXISTS {}", sources.join(" "))).await,
                format!(":{}", CLIENTS - 1)
            );

            // The first list has too few elements for all of them, and even with the second one some get
            // nothing.
            client.ask("FLUSHALL").await;
            client.ask(format!("RPUSH {a} 0 1 2")).await;
            client.ask(format!("RPUSH {b} 3 4")).await;
            let replies =
                all_at_once(&mut clients, vec![format!("LMPOP 2 {a} {b} LEFT"); CLIENTS]).await;
            let mut got = replies.clone();
            got.sort_unstable();
            let mut expected: Vec<String> = (0..5)
                .map(|n| format!("[${} [${n}]]", if n < 3 { a } else { b }))
                .collect();
            expected.resize(CLIENTS, "*-1".to_owned());
            expected.sort_unstable();
            assert_eq!(got, expected, "round {round}");
        }
        drop((clients, client));
        server.shutdown_and_join().unwrap();
    });
}

/// While some clients send such commands one after the other, another one looks at the keys. It must never
/// find something that is neither how it was before a command nor how it is afterwards.
#[test]
fn nobody_sees_a_command_half_done() {
    run(async {
        let (server, port) = boot(SHARDS);
        let keys = keys_of_each_shard(SHARDS, 4);
        // Of each kind there is a key on every shard.
        let [name, list, set, marker] = [0, 1, 2, 3].map(|n| {
            let keys = keys.iter().skip(n).step_by(4);
            keys.cloned().collect::<Vec<String>>()
        });
        let mut client = Client::connect(port).await;
        client.ask(format!("SET {} value", name[0])).await;
        client.ask(format!("RPUSH {} 1 2 3 4 5 6", list[1])).await;
        client.ask(format!("SADD {} 1 2 3 4 5 6", set[2])).await;
        for db in ["2", "3"] {
            client.ask(format!("SELECT {db}")).await;
            for marker in &marker {
                client.ask(format!("SET {marker} {db}")).await;
            }
        }
        client.ask("SELECT 0").await;

        let renames = (0..SHARDS).map(|n| (&name[n], &name[(n + 1) % SHARDS]));
        let there_and_back = (1..7).flat_map(|n| [(2, 0, n), (0, 2, 7 - n)]);
        let busy: [Vec<String>; 4] = [
            renames.map(|(a, b)| format!("RENAME {a} {b}")).collect(),
            vec![
                format!("LMOVE {} {} LEFT RIGHT", list[1], list[3]),
                format!("RPOPLPUSH {} {}", list[3], list[1]),
                format!("LMOVE {} {} RIGHT LEFT", list[1], list[3]),
            ],
            there_and_back
                .map(|(from, to, member)| format!("SMOVE {} {} {member}", set[from], set[to]))
                .collect(),
            vec!["SWAPDB 2 3".to_owned()],
        ];
        let over = Rc::new(Cell::new(false));
        let mut at_work = JoinSet::new();
        for commands in busy {
            let over = over.clone();
            let mut client = Client::connect(port).await;
            at_work.spawn_local(async move {
                while !over.get() {
                    client.send(&commands).await;
                    for command in &commands {
                        let reply = client.reply().await;
                        assert!(!reply.starts_with('-'), "{command}: {reply}");
                    }
                }
            });
        }

        let get_all = marker.iter().map(|marker| format!("GET {marker}"));
        let look: Vec<String> = [
            format!("EXISTS {}", name.join(" ")),
            format!("LLEN {}", list[1]),
            format!("LLEN {}", list[3]),
            format!("SCARD {}", set[0]),
            format!("SCARD {}", set[2]),
            "SELECT 2".to_owned(),
        ]
        .into_iter()
        .chain(get_all)
        .chain(["SELECT 0".to_owned()])
        .collect();
        for _ in 0..1_500 {
            let seen = client.transaction(&look).await;
            let seen: Vec<&str> = seen.trim_matches(['[', ']']).split(' ').collect();
            let number = |at: usize| seen[at][1..].parse::<u32>().unwrap();
            assert_eq!(number(0), 1, "RENAME: {seen:?}");
            assert_eq!(number(1) + number(2), 6, "LMOVE: {seen:?}");
            assert_eq!(number(3) + number(4), 6, "SMOVE: {seen:?}");
            let markers = &seen[6..][..SHARDS];
            assert!(
                markers.iter().all(|one| one == &markers[0]),
                "SWAPDB: {seen:?}"
            );
            // This one reads two shards, and then writes to a third.
            let union = format!("SUNIONSTORE union:{{{}}} {} {}", marker[1], set[0], set[2]);
            assert_eq!(client.ask(union).await, ":6");
        }
        over.set(true);
        at_work.join_all().await;
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// A key can expire while a command is at work on several shards. The answer says what the command has done,
/// and not what was left of the key when it was over.
#[test]
fn a_key_may_expire_on_the_way() {
    run(async {
        let (server, port) = boot(SHARDS);
        let keys = keys_of_each_shard(SHARDS, 1);
        let mut at_work = JoinSet::new();
        for number in 0..2 * SHARDS {
            let (one, other) = (keys[1].clone(), keys[2].clone());
            let mut client = Client::connect(port).await;
            at_work.spawn_local(async move {
                // The command that fills the first key, the one to try, and how to count what the second key
                // has afterwards. Then the reply if the element was moved or popped, and if it was gone.
                let tries: Vec<[String; 5]> = (0..60)
                    .map(|n| {
                        let from = format!("from:{number}:{n}:{{{one}}}");
                        let to = format!("to:{number}:{n}:{{{other}}}");
                        match n % 3 {
                            0 => [
                                format!("SADD {from} x"),
                                format!("SMOVE {from} {to} x"),
                                format!("SCARD {to}"),
                                ":1".to_owned(),
                                ":0".to_owned(),
                            ],
                            1 => [
                                format!("RPUSH {from} x"),
                                format!("LMOVE {from} {to} LEFT LEFT"),
                                format!("LLEN {to}"),
                                "$x".to_owned(),
                                "$-1".to_owned(),
                            ],
                            _ => [
                                format!("RPUSH {from} x"),
                                format!("LMPOP 2 {from} {to} LEFT"),
                                format!("LLEN {to}"),
                                format!("[${from} [$x]]"),
                                format!("[${to} [$y]]"),
                            ],
                        }
                    })
                    .collect();
                let key_of = |command: &str| command.split(' ').nth(1).unwrap().to_owned();
                for round in 0..25 {
                    // However fast the machine is, the time of some keys is up at the right moment.
                    let ttl = 2 << (round % 5);
                    let mut prepare = Vec::new();
                    for (n, [fill, _, count, ..]) in tries.iter().enumerate() {
                        let to = key_of(count);
                        prepare.push(format!("DEL {to}"));
                        if n % 3 == 2 {
                            prepare.push(format!("RPUSH {to} y"));
                        }
                        prepare.push(fill.clone());
                        prepare.push(format!("PEXPIRE {} {ttl}", key_of(fill)));
                    }
                    client.send(&prepare).await;
                    for command in &prepare {
                        let reply = client.reply().await;
                        assert!(!reply.starts_with('-'), "{command}: {reply}");
                    }
                    let commands = tries
                        .iter()
                        .flat_map(|[_, try_it, count, ..]| [try_it, count]);
                    client.send(commands).await;
                    for [_, command, _, moved, gone] in &tries {
                        let (reply, left) = (client.reply().await, client.reply().await);
                        assert!(
                            (&reply, left.as_str()) == (moved, ":1")
                                || (&reply, left.as_str()) == (gone, ":0"),
                            "{command}: {reply}, and then {left}"
                        );
                    }
                }
            });
        }
        at_work.join_all().await;
        server.shutdown_and_join().unwrap();
    });
}

/// Over the memory limit, everything that adds data is refused, and has changed nothing. What needs no more
/// memory still works, above all what frees some.
#[test]
fn over_the_memory_limit_nothing_adds_data() {
    const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";
    run(async {
        for shards in [1, SHARDS] {
            let (server, port) = boot(shards);
            // On each shard there is one of these, and names that are free.
            let keys = keys_of_each_shard(SHARDS, 4);
            let [string, list, set, scored] = [0, 5, 10, 15].map(|n| keys[n].as_str());
            let [free, also_free] = [1, 7].map(|n| keys[n].as_str());
            let mut client = Client::connect(port).await;
            for prepare in [
                format!("SET {string} value"),
                format!("RPUSH {list} 1 2 3"),
                format!("SADD {set} 1 2 3"),
                format!("ZADD {scored} 1 1"),
                "CONFIG SET maxmemory-policy noeviction".to_owned(),
                "CONFIG SET maxmemory 1".to_owned(),
            ] {
                let reply = client.ask(&prepare).await;
                assert!(!reply.starts_with('-'), "{prepare}: {reply}");
            }
            let refused = [
                format!("SET {free} value"),
                format!("MSET {free} 1 {also_free} 2"),
                format!("MSETNX {free} 1 {also_free} 2"),
                format!("MSETEX 2 {free} 1 {also_free} 2"),
                format!("COPY {string} {also_free}"),
                format!("LMOVE {list} {free} LEFT LEFT"),
                format!("RPOPLPUSH {list} {free}"),
                format!("SORT {list} STORE {free}"),
                format!("SUNIONSTORE {free} {set} {also_free}"),
                format!("SINTERSTORE {free} {set} {set}"),
                format!("SDIFFSTORE {free} {set} {also_free}"),
                format!("ZUNIONSTORE {free} 2 {set} {scored}"),
                format!("ZRANGESTORE {free} {scored} 0 -1"),
                format!("BITOP NOT {also_free} {string}"),
                format!("PFMERGE {free} {also_free}"),
            ];
            for command in &refused {
                assert_eq!(client.ask(command).await, format!("-{OOM}"), "{command}");
            }
            // Clients come to the shards in turn. So for each of them the transaction is at home, on one
            // other shard, or on several.
            for _ in 0..shards {
                let mut client = Client::connect(port).await;
                for command in &refused {
                    let transaction = [&format!("DEL {string}"), command];
                    assert_eq!(
                        client.transaction(&transaction).await,
                        format!("-EXECABORT Transaction discarded because of: {OOM}"),
                        "{command}"
                    );
                }
                let on_one_shard = [format!("GET {string}"), format!("APPEND {string} 1")];
                let reply = client.transaction(&on_one_shard).await;
                assert!(reply.contains(OOM), "{reply}");
            }
            assert_eq!(client.ask("DBSIZE").await, ":4");
            assert_eq!(client.ask(format!("GET {string}")).await, "$value");
            let all = client.ask(format!("LRANGE {list} 0 -1")).await;
            assert_eq!(all, "[$1 $2 $3]");

            for (command, reply) in [
                (format!("RENAME {string} {also_free}"), "+OK"),
                (format!("SMOVE {set} {free} 1"), ":1"),
                (
                    format!("LMPOP 2 {string} {list} LEFT"),
                    &format!("[${list} [$1]]"),
                ),
                (format!("MGET {string} {also_free}"), "[$-1 $value]"),
                (format!("DEL {list} {scored}"), ":2"),
            ] {
                assert_eq!(client.ask(&command).await, reply, "{command}");
            }
            let frees = [format!("GET {also_free}"), format!("DEL {set} {free}")];
            assert_eq!(client.transaction(&frees).await, "[$value :2]");
            client.ask("CONFIG SET maxmemory 0").await;
            let copies = client.ask(format!("COPY {also_free} {string}")).await;
            assert_eq!(copies, ":1");
            drop(client);
            server.shutdown_and_join().unwrap();
        }
    });
}

/// Three thousand elements and two thousand `GET`s are six million results, and a long pattern is as long in the name
/// of each key.
#[test]
fn a_sort_does_not_take_all_the_memory() {
    run(async {
        let gets = ["GET #", "GET v_*", "GET v_*->f", "GET x"];
        let mut options = gets.map(|get| vec![get; 2_000].join(" ")).to_vec();
        options.push(format!("BY {}*", "v".repeat(200_000)));
        for shards in [1, SHARDS] {
            let (server, port) = boot(shards);
            let mut client = Client::connect(port).await;
            let numbers: Vec<String> = (0..3_000).map(|n| n.to_string()).collect();
            let push = format!("RPUSH l {}", numbers.join(" "));
            assert_eq!(client.ask(push).await, ":3000");
            for options in &options {
                for sort in ["SORT_RO l", "SORT l STORE d"] {
                    let reply = client.ask(format!("{sort} {options}")).await;
                    let expected =
                        "-ERR What the BY or the GETs of this SORT find takes more than 512 MB";
                    assert_eq!(reply, expected, "{sort} {}", &options[..10]);
                }
            }
            assert_eq!(client.ask("SORT l GET # LIMIT 7 1").await, "[$7]");
            drop(client);
            server.shutdown_and_join().unwrap();
        }
    });
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions on a server with several shards (TRANSACTIONS.md), over real sockets.
//!
//! A client cannot tell which shard its connection is on, nor which one has a key, so nothing may depend
//! on it. The tests use a key of every shard, and enough connections to be on all of them.

use ironcache::test_support::run_server_for_test;
use ironcache_runtime::bootstrap::ShardSet;
use ironcache_server::route::owner_shard;
use std::fmt::Write as _;
use std::future::Future;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::{JoinSet, LocalSet};

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// How long a reply may take. A transaction that waits for a lock it never gets would hang the test.
const DEADLINE: Duration = Duration::from_secs(20);

const EXECABORT: &str = "-EXECABORT Transaction discarded because of previous errors.";

fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&runtime, test);
}

fn boot(shards: usize) -> (ShardSet, u16) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    (run_server_for_test(port, shards), port)
}

/// `count` keys on each shard, those of shard 0 first.
fn keys_of_each_shard(shards: usize, count: usize) -> Vec<String> {
    let of_shard = |shard| {
        let names = (0..u32::MAX).map(|n| format!("key:{n}"));
        names.filter(move |key| owner_shard(key.as_bytes(), shards) == shard)
    };
    (0..shards)
        .flat_map(|shard| of_shard(shard).take(count))
        .collect()
}

struct Client {
    stream: TcpStream,
    unread: Vec<u8>,
}

impl Client {
    async fn connect(port: u16) -> Self {
        for _ in 0..50 {
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)).await {
                stream.set_nodelay(true).unwrap();
                let unread = Vec::new();
                return Client { stream, unread };
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the server never came up on port {port}");
    }

    /// Send commands all at once, each written like `SET key value`.
    async fn send(&mut self, commands: impl IntoIterator<Item = impl AsRef<str>>) {
        let mut bytes = String::new();
        for command in commands {
            let args: Vec<&str> = command.as_ref().split(' ').collect();
            write!(bytes, "*{}\r\n", args.len()).unwrap();
            for arg in args {
                write!(bytes, "${}\r\n{arg}\r\n", arg.len()).unwrap();
            }
        }
        self.stream.write_all(bytes.as_bytes()).await.unwrap();
    }

    /// The next reply, in the form that [`parse`] describes.
    async fn reply(&mut self) -> String {
        loop {
            if let Some((reply, length)) = parse(&self.unread) {
                self.unread.drain(..length);
                return reply;
            }
            let read = self.stream.read_buf(&mut self.unread);
            let read = tokio::time::timeout(DEADLINE, read).await;
            assert_ne!(read.expect("no reply").unwrap(), 0, "connection closed");
        }
    }

    async fn ask(&mut self, command: impl AsRef<str>) -> String {
        self.send([command]).await;
        self.reply().await
    }

    /// Run `commands` in a `MULTI`, and return the reply to the `EXEC`.
    async fn transaction(&mut self, commands: &[impl AsRef<str>]) -> String {
        let commands = commands.iter().map(AsRef::as_ref);
        let sent = commands.len();
        self.send(std::iter::once("MULTI").chain(commands).chain(["EXEC"]))
            .await;
        assert_eq!(self.reply().await, "+OK");
        for _ in 0..sent {
            assert_eq!(self.reply().await, "+QUEUED");
        }
        self.reply().await
    }
}

/// Read one reply from the start of `bytes`. Returns it with its length, or `None` if it is not all there
/// yet. It is written like the protocol does, `+OK`, `:1`, `$value`, `$-1`, but an array like `[+OK :1]`.
fn parse(bytes: &[u8]) -> Option<(String, usize)> {
    let line_end = bytes.windows(2).position(|pair| pair == b"\r\n")?;
    let line = std::str::from_utf8(&bytes[..line_end]).unwrap();
    let mut length = line_end + 2;
    let reply = match line.split_at(1) {
        ("+" | "-" | ":" | "_", _) | (_, "-1") => line.to_owned(),
        ("$", size) => {
            let from = length;
            length = from + size.parse::<usize>().unwrap() + 2;
            let value = bytes.get(from..length)?;
            format!("${}", std::str::from_utf8(value).unwrap().trim_end())
        }
        (kind @ ("*" | "%"), size) => {
            let mut items = Vec::new();
            for _ in 0..size.parse::<usize>().unwrap() * if kind == "%" { 2 } else { 1 } {
                let (item, item_length) = parse(&bytes[length..])?;
                items.push(item);
                length += item_length;
            }
            format!("[{}]", items.join(" "))
        }
        _ => panic!("what is {line:?}?"),
    };
    Some((reply, length))
}

/// The items of an array of simple replies.
fn items(array: &str) -> Vec<&str> {
    array.trim_matches(['[', ']']).split(' ').collect()
}

fn all_the_same(array: &str) -> bool {
    items(array).windows(2).all(|pair| pair[0] == pair[1])
}

#[test]
fn a_transaction_may_use_keys_of_any_shard() {
    run(async {
        for shards in [1, 2, 5] {
            let (server, port) = boot(shards);
            let keys = keys_of_each_shard(shards, 1);
            for n in 0..2 * shards {
                let mut client = Client::connect(port).await;
                // All of it on one shard, the client's own or another.
                for key in &keys {
                    let commands = [
                        format!("SET {key} 1"),
                        format!("INCR {key}"),
                        format!("GET {key}"),
                    ];
                    assert_eq!(client.transaction(&commands).await, "[+OK :2 $2]");
                }
                // A bit of it on each.
                let sets = keys.iter().map(|key| format!("SET {key} {n}"));
                let gets = keys.iter().map(|key| format!("GET {key}"));
                let commands: Vec<String> = sets.chain(gets).collect();
                let replies = client.transaction(&commands).await;
                let (sets, gets) = (vec!["+OK"; shards], vec![format!("${n}"); shards]);
                assert_eq!(replies, format!("[{} {}]", sets.join(" "), gets.join(" ")));
            }
            server.shutdown_and_join().unwrap();
        }
    });
}

#[test]
fn nothing_runs_before_exec() {
    run(async {
        let (server, port) = boot(4);
        let keys = keys_of_each_shard(4, 1);
        let mut client = Client::connect(port).await;
        let mut other = Client::connect(port).await;
        for (last, value) in [("DISCARD", "$-1"), ("EXEC", "$v")] {
            assert_eq!(client.ask("MULTI").await, "+OK");
            for key in &keys {
                assert_eq!(client.ask(format!("SET {key} v")).await, "+QUEUED");
            }
            for key in &keys {
                assert_eq!(other.ask(format!("GET {key}")).await, "$-1");
            }
            client.ask(last).await;
            for key in &keys {
                assert_eq!(other.ask(format!("GET {key}")).await, value);
            }
        }
        drop((client, other));
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn the_replies_come_in_the_order_of_the_commands() {
    run(async {
        let (server, port) = boot(3);
        let keys = keys_of_each_shard(3, 1);
        let [a, b, c] = keys.as_slice() else {
            unreachable!()
        };
        for _ in 0..6 {
            let mut client = Client::connect(port).await;
            client.ask("FLUSHALL").await;
            // Some are about one shard, some about several, and some about none. One fails, and the others
            // run all the same.
            let commands = [
                format!("SET {a} 1"),
                "PING".to_owned(),
                format!("RPUSH {b} x"),
                format!("INCR {b}"),
                format!("MGET {a} {b} {c}"),
                format!("SET {c} 3"),
                "DBSIZE".to_owned(),
                format!("DEL {a} {c}"),
                format!("EXISTS {a} {b} {c}"),
                "ECHO done".to_owned(),
            ];
            assert_eq!(
                client.transaction(&commands).await,
                "[+OK +PONG :1 -WRONGTYPE Operation against a key holding the wrong kind of value \
                 [$1 $-1 $-1] +OK :3 :2 :1 $done]"
            );
            // The database and the protocol can change on the way.
            let commands = [
                format!("SET {a} 0"),
                "SELECT 1".to_owned(),
                format!("SET {a} 1"),
                format!("GET {a}"),
                "SELECT 0".to_owned(),
                format!("GET {a}"),
                format!("GET {c}"),
                "HELLO 3".to_owned(),
                format!("GET {c}"),
            ];
            let replies = client.transaction(&commands).await;
            assert!(
                replies.starts_with("[+OK +OK +OK $1 +OK $0 $-1 [$server $ironcache "),
                "{replies}"
            );
            assert!(replies.ends_with("] _]"), "{replies}");
        }
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn watch_notices_a_change_on_any_shard() {
    run(async {
        for shards in [1, 4] {
            let (server, port) = boot(shards);
            let keys = keys_of_each_shard(shards, 1);
            let all = keys.join(" ");
            let mut other = Client::connect(port).await;
            for _ in 0..2 * shards {
                let mut client = Client::connect(port).await;
                let sets: Vec<String> = keys.iter().map(|key| format!("SET {key} mine")).collect();
                let done = format!("[{}]", vec!["+OK"; shards].join(" "));
                for key in &keys {
                    // Nobody touches anything.
                    assert_eq!(client.ask(format!("WATCH {all}")).await, "+OK");
                    assert_eq!(client.transaction(&sets).await, done);

                    // Somebody changes one of the keys. Then nothing at all may run.
                    client.ask(format!("WATCH {all}")).await;
                    other.ask(format!("SET {key} theirs")).await;
                    assert_eq!(client.transaction(&sets).await, "*-1");
                    assert_eq!(client.ask(format!("GET {key}")).await, "$theirs");

                    // The same if it is only about this one key, on whichever shard that is.
                    let set = [format!("SET {key} mine")];
                    for (touch, reply) in [(true, "*-1"), (false, "[+OK]")] {
                        client.ask(format!("WATCH {key}")).await;
                        if touch {
                            other.ask(format!("SET {key} theirs")).await;
                        }
                        assert_eq!(client.transaction(&set).await, reply);
                    }

                    // That ended the watch, and so do these.
                    for end in ["UNWATCH", "DISCARD"] {
                        client.ask(format!("WATCH {all}")).await;
                        if end == "DISCARD" {
                            client.ask("MULTI").await;
                        }
                        other.ask(format!("SET {key} theirs")).await;
                        assert_eq!(client.ask(end).await, "+OK");
                        assert_eq!(client.transaction(&sets).await, done);
                    }
                }
            }
            drop(other);
            server.shutdown_and_join().unwrap();
        }
    });
}

/// Every transaction adds one to a counter on each shard. If nobody gets in between, it always finds the
/// same number in all of them.
#[test]
fn nobody_sees_half_of_a_transaction() {
    const CLIENTS: usize = 8;
    const ROUNDS: usize = 150;
    run(async {
        let shards = 4;
        let (server, port) = boot(shards);
        let counters = keys_of_each_shard(shards, 1);
        let mut tasks = JoinSet::new();
        for n in 0..CLIENTS {
            let mut counters = counters.clone();
            tasks.spawn_local(async move {
                let mut client = Client::connect(port).await;
                for round in 0..ROUNDS {
                    // In an order of its own, and now and then on some of the shards only.
                    counters.rotate_left((n + round) % shards);
                    counters.swap(0, 1 + round % (shards - 1));
                    let mut commands: Vec<String> =
                        counters.iter().map(|key| format!("INCR {key}")).collect();
                    let replies = client.transaction(&commands).await;
                    assert!(all_the_same(&replies), "{replies}");

                    // To look at them is no different, all in one command or one by one.
                    commands = if round % 2 == 0 {
                        vec![format!("MGET {}", counters.join(" "))]
                    } else {
                        counters.iter().map(|key| format!("GET {key}")).collect()
                    };
                    let replies = client.transaction(&commands).await;
                    assert!(all_the_same(&replies), "{replies}");

                    // `MSET` writes the shards one by one, but not in a transaction.
                    let pairs: Vec<String> = counters
                        .iter()
                        .map(|key| format!("copy:{{{key}}} {n}-{round}"))
                        .collect();
                    client
                        .transaction(&[format!("MSET {}", pairs.join(" "))])
                        .await;
                    let copies: Vec<String> = counters
                        .iter()
                        .map(|key| format!("GET copy:{{{key}}}"))
                        .collect();
                    let replies = client.transaction(&copies).await;
                    assert!(all_the_same(&replies), "{replies}");
                }
            });
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        let mut client = Client::connect(port).await;
        for key in &counters {
            let total = client.ask(format!("GET {key}")).await;
            assert_eq!(total, format!("${}", CLIENTS * ROUNDS));
        }
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// The same for clients that do not use transactions themselves.
#[test]
fn a_single_command_sees_nothing_of_a_transaction_before_its_end() {
    run(async {
        let shards = 4;
        let (server, port) = boot(shards);
        let keys = keys_of_each_shard(shards, 1);
        for key in &keys {
            Client::connect(port)
                .await
                .ask(format!("SET {key} 0"))
                .await;
        }
        let mut tasks = JoinSet::new();
        for n in 0..4 {
            let keys = keys.clone();
            tasks.spawn_local(async move {
                let mut client = Client::connect(port).await;
                for round in 0..200 {
                    // The command in the middle goes to all the shards, so there is time in between.
                    let key = &keys[(n + round) % shards];
                    let add = format!("INCR {key}");
                    let look = format!("EXISTS {}", keys.join(" "));
                    let replies = client.transaction(&[&add, &look, &add]).await;
                    assert!(replies.contains(" :4 "), "{replies}");
                }
            });
            let keys = keys_of_each_shard(shards, 1);
            tasks.spawn_local(async move {
                let mut client = Client::connect(port).await;
                for _ in 0..200 {
                    let gets = keys.iter().map(|key| format!("GET {key}"));
                    client.send(gets).await;
                    let mut replies = Vec::new();
                    for _ in 0..shards {
                        replies.push(client.reply().await);
                    }
                    // A transaction on a single shard is no different.
                    for key in &keys {
                        replies.push(client.transaction(&[format!("GET {key}")]).await);
                    }
                    for reply in replies {
                        let value = reply.trim_matches(['[', '$', ']']);
                        let value: u32 = value.parse().unwrap();
                        assert_eq!(value % 2, 0, "half of a transaction");
                    }
                }
            });
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_waiting_client_gets_nothing_that_a_transaction_takes_back() {
    run(async {
        let shards = 4;
        let (server, port) = boot(shards);
        let keys = keys_of_each_shard(shards, 1);
        let mut tasks = JoinSet::new();
        for n in 0..8 {
            let keys = keys.clone();
            tasks.spawn_local(async move {
                let mut client = Client::connect(port).await;
                let all = keys.join(" ");
                for round in 0..30 {
                    if n % 2 == 0 {
                        // Starts to wait at any moment, and is woken by every push.
                        let reply = client.ask(format!("BLPOP {all} 0.02")).await;
                        assert_eq!(reply, "*-1");
                        continue;
                    }
                    for _ in 0..10 {
                        let key = &keys[(n / 2 + round) % shards];
                        let commands = [
                            format!("RPUSH {key} job"),
                            format!("EXISTS {all}"),
                            format!("LPOP {key}"),
                        ];
                        let replies = client.transaction(&commands).await;
                        assert_eq!(items(&replies)[2], "$job");
                    }
                }
            });
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        server.shutdown_and_join().unwrap();
    });
}

/// Two counters on different shards are read and written back, one higher. `WATCH` has to notice every
/// time that somebody else did the same in the meantime.
#[test]
fn increments_guarded_by_watch_are_never_lost() {
    const CLIENTS: usize = 4;
    const ROUNDS: usize = 60;
    run(async {
        let (server, port) = boot(4);
        let keys = keys_of_each_shard(4, 1);
        let mut client = Client::connect(port).await;
        for key in &keys {
            client.ask(format!("SET {key} 0")).await;
        }
        let mut tasks = JoinSet::new();
        for n in 0..CLIENTS {
            let keys = keys.clone();
            tasks.spawn_local(async move {
                let mut client = Client::connect(port).await;
                let mut done = 0;
                while done < ROUNDS {
                    // All four of them, but by twos: the pairs (0, 1) and (2, 3) do not get in each
                    // other's way.
                    let (a, b) = (&keys[n % 2 * 2], &keys[n % 2 * 2 + 1]);
                    client.ask(format!("WATCH {a} {b}")).await;
                    let mut sets = Vec::new();
                    for key in [a, b] {
                        let value = client.ask(format!("GET {key}")).await;
                        let value: usize = value.trim_start_matches('$').parse().unwrap();
                        sets.push(format!("SET {key} {}", value + 1));
                    }
                    match client.transaction(&sets).await.as_str() {
                        "[+OK +OK]" => done += 1,
                        reply => assert_eq!(reply, "*-1"),
                    }
                }
            });
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        for key in &keys {
            let total = client.ask(format!("GET {key}")).await;
            assert_eq!(total, format!("${}", CLIENTS / 2 * ROUNDS));
        }
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn commands_about_all_keys_work_in_a_transaction() {
    run(async {
        for shards in [1, 4] {
            let (server, port) = boot(shards);
            let keys = keys_of_each_shard(shards, 1);
            for _ in 0..2 * shards {
                let mut client = Client::connect(port).await;
                let mut commands: Vec<String> =
                    keys.iter().map(|key| format!("SET {key} v")).collect();
                commands.extend(["DBSIZE", "KEYS nothing*", "FLUSHALL", "DBSIZE"].map(Into::into));
                let sets = vec!["+OK"; shards].join(" ");
                assert_eq!(
                    client.transaction(&commands).await,
                    format!("[{sets} :{shards} [] +OK :0]")
                );
            }
            server.shutdown_and_join().unwrap();
        }
    });
}

#[test]
fn a_blocking_command_does_not_wait_in_a_transaction() {
    run(async {
        for shards in [1, 3] {
            let (server, port) = boot(shards);
            let keys = keys_of_each_shard(shards, 3);
            let (a, b, z) = (&keys[0], &keys[keys.len() - 1], &keys[1]);
            for _ in 0..2 * shards {
                let mut client = Client::connect(port).await;
                client.ask("FLUSHALL").await;
                // There is nothing, so each says so at once.
                let commands = [
                    format!("BLPOP {a} {b} 0"),
                    format!("BLMPOP 0 2 {a} {b} LEFT"),
                    format!("BLMOVE {a} {b} LEFT RIGHT 0"),
                    format!("BRPOPLPUSH {a} {b} 0"),
                    format!("BZPOPMIN {z} {b} 0"),
                ];
                assert_eq!(client.transaction(&commands).await, "[*-1 *-1 $-1 $-1 *-1]");
                // Each takes the first there is.
                let commands = [
                    format!("RPUSH {b} 1 2 3 4"),
                    format!("BLPOP {a} {b} 0"),
                    format!("BLMPOP 0 2 {a} {b} RIGHT"),
                    format!("BLMOVE {b} {a} LEFT RIGHT 0"),
                    format!("BRPOPLPUSH {b} {a} 0"),
                    format!("LRANGE {a} 0 -1"),
                    format!("EXISTS {b}"),
                    format!("ZADD {z} 5 m"),
                    format!("BZPOPMAX {z} 0"),
                ];
                assert_eq!(
                    client.transaction(&commands).await,
                    format!("[:4 [${b} $1] [${b} [$4]] $2 $3 [$3 $2] :0 :1 [${z} $m $5]]")
                );
            }
            server.shutdown_and_join().unwrap();
        }
    });
}

#[test]
fn a_message_published_in_a_transaction_goes_out_with_it() {
    run(async {
        for shards in [1, 4] {
            let (server, port) = boot(shards);
            let mut subscriber = Client::connect(port).await;
            subscriber.ask("SUBSCRIBE news").await;
            for _ in 0..2 * shards {
                let mut client = Client::connect(port).await;
                client
                    .send(["MULTI", "PUBLISH news never", "DISCARD"])
                    .await;
                for reply in ["+OK", "+QUEUED", "+OK"] {
                    assert_eq!(client.reply().await, reply);
                }
                let commands = ["PUBLISH news now", "SPUBLISH news x", "PUBSUB NUMSUB news"];
                assert_eq!(client.transaction(&commands).await, "[:1 :0 [$news :1]]");
                assert_eq!(subscriber.reply().await, "[$message $news $now]");
            }
            drop(subscriber);
            server.shutdown_and_join().unwrap();
        }
    });
}

#[test]
fn a_transaction_makes_the_same_events_as_its_commands() {
    run(async {
        for shards in [1, 4] {
            let (server, port) = boot(shards);
            let keys = keys_of_each_shard(shards, 1);
            let mut subscriber = Client::connect(port).await;
            subscriber
                .ask("CONFIG SET notify-keyspace-events E$g")
                .await;
            subscriber.ask("PSUBSCRIBE __keyevent@0__:*").await;
            for _ in 0..2 * shards {
                let mut client = Client::connect(port).await;
                // On all the shards, and then on each of them alone.
                let ones = keys.iter().map(std::slice::from_ref);
                for keys in std::iter::once(&keys[..]).chain(ones) {
                    let sets = keys.iter().map(|key| format!("SET {key} v"));
                    let mut commands: Vec<String> = sets.collect();
                    commands.push(format!("DEL {}", keys.join(" ")));
                    client.transaction(&commands).await;
                    let mut events = Vec::new();
                    for _ in 0..2 * keys.len() {
                        events.push(subscriber.reply().await);
                    }
                    for key in keys {
                        let about_key: Vec<&str> = events
                            .iter()
                            .filter(|event| event.ends_with(&format!(" ${key}]")))
                            .map(|event| items(event)[2])
                            .collect();
                        assert_eq!(about_key, ["$__keyevent@0__:set", "$__keyevent@0__:del"]);
                    }
                }
            }
            drop(subscriber);
            server.shutdown_and_join().unwrap();
        }
    });
}

#[test]
fn a_push_in_a_transaction_serves_a_waiting_client() {
    run(async {
        for shards in [1, 4] {
            let (server, port) = boot(shards);
            let keys = keys_of_each_shard(shards, 1);
            for _ in 0..2 * shards {
                // It waits for a key of every shard, and gets the one that is on its own.
                let mut waiting = Client::connect(port).await;
                waiting.send([format!("BLPOP {} 0", keys.join(" "))]).await;
                let mut client = Client::connect(port).await;
                while !client
                    .ask("INFO clients")
                    .await
                    .contains("blocked_clients:1")
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let pushes: Vec<String> =
                    keys.iter().map(|key| format!("RPUSH {key} job")).collect();
                let replies = client.transaction(&pushes).await;
                assert_eq!(replies, format!("[{}]", vec![":1"; shards].join(" ")));
                let popped = waiting.reply().await;
                assert!(popped.ends_with(" $job]"), "{popped}");
                assert_eq!(client.ask("DBSIZE").await, format!(":{}", shards - 1));
                client.ask("FLUSHALL").await;
            }
            server.shutdown_and_join().unwrap();
        }
    });
}

#[test]
fn a_refused_command_dooms_the_transaction() {
    run(async {
        let (server, port) = boot(2);
        let keys = keys_of_each_shard(2, 1);
        let mut client = Client::connect(port).await;
        for (refused, error) in [
            ("SAVE", "-ERR Command not allowed inside a transaction"),
            (
                "SHUTDOWN NOSAVE",
                "-ERR Command not allowed inside a transaction",
            ),
            (
                "SUBSCRIBE news",
                "-ERR SUBSCRIBE is not allowed in transactions",
            ),
            ("GET", "-ERR wrong number of arguments for 'get' command"),
            ("__ICSTORESET a 0", "-ERR unknown command"),
        ] {
            client.ask("MULTI").await;
            assert_eq!(client.ask(format!("SET {} 1", keys[0])).await, "+QUEUED");
            let reply = client.ask(refused).await;
            assert!(reply.starts_with(error), "{refused}: {reply}");
            assert_eq!(client.ask(format!("SET {} 1", keys[1])).await, "+QUEUED");
            assert_eq!(client.ask("EXEC").await, EXECABORT);
            assert_eq!(client.ask("DBSIZE").await, ":0");
        }
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// After `CLIENT PAUSE` nothing may change, or a snapshot would miss a write that was answered. A write
/// that waits for a transaction has begun, so the reply has to wait for it.
#[test]
fn a_pause_lets_everything_finish_that_has_begun() {
    run(async {
        let shards = 4;
        let (server, port) = boot(shards);
        let keys = keys_of_each_shard(shards, 1);
        for n in 0..2 * shards {
            let (one, other) = (&keys[n % shards], &keys[(n + 1) % shards]);
            let mut slow = Client::connect(port).await;
            let mut waiting = Client::connect(port).await;
            let mut operator = Client::connect(port).await;
            let (add_one, add_other) = (format!("INCR {one}"), format!("INCR {other}"));
            slow.send(["MULTI", &add_one, &add_other, "DEBUG SLEEP 0.3", "EXEC"])
                .await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            waiting.send([add_one]).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(operator.ask("CLIENT PAUSE 60000 WRITE").await, "+OK");
            let wait = tokio::time::timeout(Duration::from_millis(100), waiting.reply()).await;
            operator.ask("CLIENT UNPAUSE").await;
            assert!(wait.is_ok(), "it was still waiting");
        }
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_transaction_cannot_take_any_amount_of_memory() {
    run(async {
        let (server, port) = boot(2);
        let mut client = Client::connect(port).await;
        client.ask("CONFIG SET query-buffer-limit 5000").await;
        let set = format!("SET key {}", "x".repeat(400));
        client.ask("MULTI").await;
        let mut queued = 0;
        let refusal = loop {
            match client.ask(&set).await {
                reply if reply == "+QUEUED" && queued < 100 => queued += 1,
                reply => break reply,
            }
        };
        assert_eq!(
            refusal,
            "-ERR the queued commands take more than the 'query-buffer-limit'"
        );
        assert!((8..=12).contains(&queued), "{queued}");
        assert_eq!(client.ask("EXEC").await, EXECABORT);
        assert_eq!(client.ask("EXISTS key").await, ":0");
        // The next one starts from nothing.
        assert_eq!(client.transaction(&[&set]).await, "[+OK]");
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

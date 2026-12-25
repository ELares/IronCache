// SPDX-License-Identifier: MIT OR Apache-2.0
//! What clients see of each other and do to each other with `CLIENT`, on a server where they are on several
//! shards (ADMIN_COMMANDS.md). The answers themselves are tested in `ironcache-server`, and against a real
//! Redis in `differential.rs`.

mod common;

use common::{Client, DEADLINE, boot, keys_of_each_shard, run};
use std::collections::BTreeSet;
use std::time::Duration;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    everybody_sees_the_same_clients,
    others_see_at_once_what_a_client_does,
    a_killed_client_is_gone_at_once,
    a_client_that_reads_nothing_can_be_killed,
    the_right_clients_are_killed_on_all_shards,
    a_pause_holds_up_nothing_but_the_command_and_what_comes_after_it,
    a_command_does_not_run_after_a_pause_if_its_client_has_gone,
    a_client_gets_messages_while_it_waits,
    a_client_that_waits_can_be_unblocked,
    an_element_that_comes_while_a_client_is_unblocked_is_not_lost,
    a_client_only_gets_the_replies_that_it_wants,
    only_a_client_that_could_do_something_is_idle,
    a_pause_does_not_hold_up_the_stop,
);

const SHARDS: usize = 4;

/// Connections go to the shards in turn, so each shard gets one of these. The server has begun to serve
/// them when this returns, so from then on they count.
async fn one_on_each_shard(port: u16) -> Vec<Client> {
    let mut clients = Vec::new();
    for _ in 0..SHARDS {
        let mut client = Client::connect(port).await;
        assert_eq!(client.ask("PING").await, "+PONG");
        clients.push(client);
    }
    clients
}

async fn id_of(client: &mut Client) -> String {
    client.ask("CLIENT ID").await.replace(':', "")
}

/// What `asking` can see of the client with this id. Nothing if there is no such client.
async fn look(asking: &mut Client, id: &str) -> String {
    let list = asking.ask(format!("CLIENT LIST ID {id}")).await;
    lines(&list).concat()
}

/// The lines of a list that is the reply to a command.
fn lines(list: &str) -> Vec<&str> {
    let list = list.strip_prefix('$').expect("it is text");
    let mut lines: Vec<&str> = list.split("\\n").collect();
    assert_eq!(lines.pop(), Some(""), "each one ends with a line break");
    lines
}

/// The value of a field in a line of `CLIENT LIST`.
fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let mut fields = line.split(' ').filter_map(|field| field.split_once('='));
    let field = fields.find(|(its_name, _)| *its_name == name);
    field.unwrap_or_else(|| panic!("no {name} in {line:?}")).1
}

/// Return once `asking` sees that `is_right` is true for a field of that client.
async fn until(asking: &mut Client, id: &str, name: &str, is_right: impl Fn(&str) -> bool) {
    let mut line = String::new();
    let looking = async {
        loop {
            line = look(asking, id).await;
            if is_right(field(&line, name)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let in_time = tokio::time::timeout(DEADLINE, looking).await.is_ok();
    assert!(in_time, "{name} is still wrong: {line}");
}

/// Return once that client has to wait, in a blocking command or because of a pause.
async fn until_it_waits(asking: &mut Client, id: &str) {
    until(asking, id, "flags", |flags| flags.contains('b')).await;
}

/// Return once the server has no more than `count` connections. The list leaves out those that are about to
/// be closed, but here they count.
async fn until_connected(asking: &mut Client, count: usize) {
    let mut found = 0;
    let looking = async {
        loop {
            found = asking.about_clients("connected_clients").await;
            if found == count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let in_time = tokio::time::timeout(DEADLINE, looking).await.is_ok();
    assert!(in_time, "{found} clients are connected, not {count}");
}

#[test]
fn everybody_sees_the_same_clients() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut clients = one_on_each_shard(port).await;
        clients.extend(one_on_each_shard(port).await);
        let mut expected = BTreeSet::new();
        for (n, client) in clients.iter_mut().enumerate() {
            client.ask_well(format!("CLIENT SETNAME worker-{n}")).await;
            client.ask_well(format!("SELECT {n}")).await;
            let id = id_of(client).await;
            expected.insert([id, client.addr(), format!("worker-{n}"), n.to_string()]);
        }
        assert_eq!(expected.len(), 2 * SHARDS);
        let local = format!("127.0.0.1:{port}");
        for client in &mut clients {
            let list = client.ask("CLIENT LIST").await;
            let found = lines(&list).into_iter().map(|line| {
                assert_eq!(field(line, "laddr"), local);
                ["id", "addr", "name", "db"].map(|name| field(line, name).to_owned())
            });
            assert_eq!(found.collect::<BTreeSet<_>>(), expected);
        }
        drop(clients);
        server.shutdown_and_join().unwrap();
    });
}

/// Who has got the reply to a command can rely on that.
#[test]
fn others_see_at_once_what_a_client_does() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let rules = "on >secret ~* &* +@all";
        other.ask_well(format!("ACL SETUSER bob {rules}")).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        for client in &mut one_on_each_shard(port).await {
            let id = id_of(client).await;
            for key in &keys {
                assert_eq!(client.ask(format!("GET {key}")).await, "$-1");
                assert_eq!(field(&look(&mut other, &id).await, "cmd"), "get");
                assert_eq!(client.ask(format!("LLEN {key}")).await, ":0");
                assert_eq!(field(&look(&mut other, &id).await, "cmd"), "llen");
            }
            for (command, name, value) in [
                ("CONFIG GET port", "cmd", "config|get"),
                ("SELECT 3", "db", "3"),
                ("CLIENT SETNAME somebody", "name", "somebody"),
                ("CLIENT SETINFO LIB-NAME mine", "lib-name", "mine"),
                ("AUTH bob secret", "user", "bob"),
                ("WATCH a b c", "watch", "3"),
                ("MULTI", "multi", "0"),
                ("GET a", "multi", "1"),
                ("GET a", "flags", "x"),
                ("DISCARD", "multi", "-1"),
                ("PING", "watch", "0"),
                ("READONLY", "flags", "r"),
                ("CLIENT NO-EVICT on", "flags", "re"),
                ("CLIENT NO-TOUCH on", "flags", "reT"),
                ("HELLO 3", "resp", "3"),
                ("SUBSCRIBE a", "sub", "1"),
                ("PSUBSCRIBE a*", "psub", "1"),
                ("SSUBSCRIBE a", "ssub", "1"),
                ("PING", "flags", "PreT"),
                ("RESET", "flags", "N"),
                ("PING", "resp", "2"),
                ("PING", "name", ""),
                ("PING", "db", "0"),
                ("PING", "user", "default"),
                ("PING", "lib-name", "mine"),
            ] {
                client.ask_well(command).await;
                let line = look(&mut other, &id).await;
                assert_eq!(field(&line, name), value, "{command}: {line}");
            }

            // Half a command.
            client.send_bytes(b"*2\r\n$4\r\nPING\r\n").await;
            until(&mut other, &id, "qbuf", |bytes| bytes == "14").await;
            client.send_bytes(b"$2\r\nhi\r\n").await;
            assert_eq!(client.reply().await, "$hi");
            assert_eq!(field(&look(&mut other, &id).await, "qbuf"), "0");
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Nothing holds it, whatever it is doing, and nobody finds it any more.
#[test]
fn a_killed_client_is_gone_at_once() {
    // What it has done, and how many replies it has got to that.
    const CLIENTS: &[(&[&str], usize)] = &[
        (&[], 0),
        (&["PING"], 1),
        (&["SUBSCRIBE channel"], 1),
        (&["HELLO 3", "PSUBSCRIBE a*", "SSUBSCRIBE b"], 3),
        (&["HELLO 3", "CLIENT TRACKING ON"], 2),
        (&["WATCH a", "MULTI", "SET a 1"], 3),
        (&["BLPOP a b c d 0"], 0),
        (&["BLMOVE a b LEFT LEFT 0"], 0),
        (&["WAIT 1 0"], 0),
    ];
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        for &(commands, replies) in CLIENTS {
            for client in &mut one_on_each_shard(port).await {
                let id = id_of(client).await;
                client.send(commands).await;
                for _ in 0..replies {
                    let reply = client.reply().await;
                    assert!(!reply.starts_with('-'), "{commands:?}: {reply}");
                }
                if replies == 0 && !commands.is_empty() {
                    until_it_waits(&mut other, &id).await;
                }
                let kill = format!("CLIENT KILL ID {id}");
                assert_eq!(other.ask(&kill).await, ":1", "{commands:?}");
                assert_eq!(look(&mut other, &id).await, "", "{commands:?}");
                assert_eq!(other.ask(&kill).await, ":0", "{commands:?}");
                assert!(client.is_closed().await, "{commands:?}");
            }
            until_connected(&mut other, 1).await;
        }

        // The one that asks can be among them. It gets the reply, but what comes after that does not run.
        for kill_all in [false, true] {
            let mut client = Client::connect(port).await;
            let (kill, reply) = if kill_all {
                ("CLIENT KILL SKIPME no".to_owned(), ":2")
            } else {
                (format!("CLIENT KILL {}", client.addr()), "+OK")
            };
            client.send([kill.as_str(), "SET a 1"]).await;
            assert_eq!(client.reply().await, reply, "{kill}");
            assert!(client.is_closed().await, "{kill}");
        }
        assert!(other.is_closed().await);
        let mut other = Client::connect(port).await;
        assert_eq!(other.ask("EXISTS a").await, ":0");
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// The server cannot send its replies, but it does not have to wait for that.
#[test]
fn a_client_that_reads_nothing_can_be_killed() {
    const MEGABYTE: usize = 1 << 20;
    const REPLIES: usize = 32;
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let value = "x".repeat(MEGABYTE);
        other.ask_well(format!("SET big {value}")).await;
        for mut client in one_on_each_shard(port).await {
            let id = id_of(&mut client).await;
            let connected = other.about_clients("connected_clients").await;
            client.send(["GET big"; REPLIES]).await;
            until(&mut other, &id, "obl", |bytes| bytes != "0").await;
            assert_eq!(field(&look(&mut other, &id).await, "events"), "rw");
            assert_eq!(other.ask(format!("CLIENT KILL ID {id}")).await, ":1");
            until_connected(&mut other, connected - 1).await;
            let bytes = client.bytes_to_the_end().await;
            assert!(bytes < REPLIES * MEGABYTE, "it has got everything");
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Also right after they have become what they are killed for.
#[test]
fn the_right_clients_are_killed_on_all_shards() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let rules = "on >secret ~* &* +@all";
        other.ask_well(format!("ACL SETUSER bob {rules}")).await;
        let mut bystanders = one_on_each_shard(port).await;
        for _ in 0..25 {
            for (command, options) in [
                ("SUBSCRIBE channel", "TYPE pubsub"),
                ("PSUBSCRIBE channel", "TYPE PUBSUB SKIPME no"),
                ("SSUBSCRIBE channel", "TYPE pubsub USER default"),
                ("AUTH bob secret", "USER bob"),
                ("AUTH bob secret", "USER bob TYPE normal"),
            ] {
                let mut clients = one_on_each_shard(port).await;
                for client in &mut clients {
                    client.ask_well(command).await;
                }
                let count = other.ask(format!("CLIENT KILL {options}")).await;
                assert_eq!(count, format!(":{SHARDS}"), "{command}, {options}");
                for client in &mut clients {
                    assert!(client.is_closed().await, "{command}, {options}");
                }
            }
        }
        // Nobody is one of these.
        for options in ["TYPE pubsub", "TYPE replica", "USER bob", "MAXAGE 1000"] {
            let count = other.ask(format!("CLIENT KILL {options}")).await;
            assert_eq!(count, ":0", "{options}");
        }
        for client in &mut bystanders {
            assert_eq!(client.ask("PING").await, "+PONG");
        }
        let count = other.ask("CLIENT KILL TYPE normal").await;
        assert_eq!(count, format!(":{SHARDS}"));
        assert_eq!(other.ask("PING").await, "+PONG");
        for client in &mut bystanders {
            assert!(client.is_closed().await);
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_pause_holds_up_nothing_but_the_command_and_what_comes_after_it() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        for key in &keys {
            for write in [
                &["SET KEY new"][..],
                &["MULTI", "SET KEY new", "EXEC"],
                &["BLMPOP 0 1 list LEFT", "SET KEY new"],
            ] {
                let mut clients = one_on_each_shard(port).await;
                for key in &keys {
                    other.ask_well(format!("SET {key} old")).await;
                }
                other.ask_well("CLIENT PAUSE 60000 WRITE").await;
                for client in &mut clients {
                    let id = id_of(client).await;
                    let reads = keys.iter().map(|key| format!("GET {key}"));
                    let writes = write.iter().map(|command| command.replace("KEY", key));
                    let last = std::iter::once(format!("GET {key}"));
                    client.send(reads.clone().chain(writes).chain(last)).await;
                    for _ in reads {
                        assert_eq!(client.reply().await, "$old");
                    }
                    if write[0] == "MULTI" {
                        assert_eq!(client.reply().await, "+OK");
                        assert_eq!(client.reply().await, "+QUEUED");
                    }
                    until_it_waits(&mut other, &id).await;
                    // It does not count as blocked, and cannot be unblocked.
                    assert_eq!(other.waiting().await, 0);
                    assert_eq!(other.ask(format!("CLIENT UNBLOCK {id}")).await, ":0");
                }
                assert_eq!(other.ask(format!("GET {key}")).await, "$old");

                // A shorter pause does not end this one.
                other.ask_well("CLIENT PAUSE 1 WRITE").await;
                tokio::time::sleep(Duration::from_millis(5)).await;
                assert_eq!(other.ask(format!("GET {key}")).await, "$old");

                other.ask_well("CLIENT UNPAUSE").await;
                if write[0].starts_with("BLMPOP") {
                    other.until_waiting(SHARDS).await;
                    let elements = ["e"; SHARDS].join(" ");
                    other.ask_well(format!("RPUSH list {elements}")).await;
                }
                for client in &mut clients {
                    let expected = match write[0] {
                        "MULTI" => &["[+OK]"][..],
                        "SET KEY new" => &["+OK"],
                        _ => &["[$list [$e]]", "+OK"],
                    };
                    for reply in expected {
                        assert_eq!(client.reply().await, *reply, "{write:?}");
                    }
                    assert_eq!(client.reply().await, "$new", "{write:?}");
                }
            }
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Nobody would know whether it has run.
#[test]
fn a_command_does_not_run_after_a_pause_if_its_client_has_gone() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        for key in &keys_of_each_shard(SHARDS, 1) {
            for is_killed in [false, true] {
                for commands in [&["SET KEY 1"][..], &["MULTI", "SET KEY 1", "EXEC"]] {
                    let mut clients = one_on_each_shard(port).await;
                    other.ask_well("CLIENT PAUSE 60000 WRITE").await;
                    let mut ids = Vec::new();
                    for client in &mut clients {
                        let id = id_of(client).await;
                        let commands = commands.iter().map(|command| command.replace("KEY", key));
                        client.send(commands).await;
                        until_it_waits(&mut other, &id).await;
                        ids.push(id);
                    }
                    if is_killed {
                        for id in &ids {
                            assert_eq!(other.ask(format!("CLIENT KILL ID {id}")).await, ":1");
                        }
                    } else {
                        clients.clear();
                    }
                    until_connected(&mut other, 1).await;
                    other.ask_well("CLIENT UNPAUSE").await;
                    assert_eq!(other.ask(format!("EXISTS {key}")).await, ":0");
                }
            }
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Neither a pause nor a blocking command keeps back what others have for a client.
#[test]
fn a_client_gets_messages_while_it_waits() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        other.ask_well("CONFIG SET notify-keyspace-events Ex").await;
        let expired = "__keyevent@0__:expired";
        for client in &mut one_on_each_shard(port).await {
            client.ask_well("HELLO 3").await;
            let id = id_of(client).await;
            for channel in ["channel", expired] {
                let confirmed = client.ask(format!("SUBSCRIBE {channel}")).await;
                assert!(confirmed.starts_with("[> $subscribe "), "{confirmed}");
            }

            client.send(["BLPOP list 0", "PING"]).await;
            other.until_waiting(1).await;
            for text in ["one", "two"] {
                let receivers = other.ask(format!("PUBLISH channel {text}")).await;
                assert_eq!(receivers, ":1");
                let message = format!("[> $message $channel ${text}]");
                assert_eq!(client.reply().await, message);
            }
            other.ask_well("RPUSH list 1").await;
            assert_eq!(client.reply().await, "[$list $1]");
            assert_eq!(client.reply().await, "+PONG");

            // Nobody can publish anything during a pause, but the time goes on.
            other.ask_well("SET key 1 PX 200").await;
            other.ask_well("CLIENT PAUSE 60000 WRITE").await;
            client.send(["SET key 2"]).await;
            until_it_waits(&mut other, &id).await;
            let message = format!("[> $message ${expired} $key]");
            assert_eq!(client.reply().await, message);
            other.ask_well("CLIENT UNPAUSE").await;
            assert_eq!(client.reply().await, "+OK");
            client.ask_well("RESET").await;
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_client_that_waits_can_be_unblocked() {
    const UNBLOCKED: &str = "-UNBLOCKED client unblocked via CLIENT UNBLOCK";
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        let all = keys.join(" ");
        for client in &mut one_on_each_shard(port).await {
            let id = id_of(client).await;
            assert_eq!(other.ask(format!("CLIENT UNBLOCK {id}")).await, ":0");
            for (wait, nothing) in [
                (format!("BLPOP {} 0", keys[1]), "*-1"),
                (format!("BZPOPMIN {all} 0"), "*-1"),
                (format!("BLMOVE {} {} LEFT LEFT 0", keys[2], keys[3]), "*-1"),
                ("WAIT 1 0".to_owned(), ":0"),
            ] {
                for (how, reply) in [("", nothing), (" TIMEOUT", nothing), (" ERROR", UNBLOCKED)] {
                    client.send([wait.as_str(), "PING"]).await;
                    other.until_waiting(1).await;
                    let unblock = format!("CLIENT UNBLOCK {id}{how}");
                    assert_eq!(other.ask(&unblock).await, ":1", "{wait}");
                    assert_eq!(client.reply().await, reply, "{wait}{how}");
                    assert_eq!(client.reply().await, "+PONG", "{wait}{how}");
                    assert_eq!(other.waiting().await, 0);
                    // It has given up its place, so what comes now stays there.
                    for key in &keys {
                        assert_eq!(other.ask(format!("RPUSH {key} 1")).await, ":1");
                    }
                    let left = other.ask(format!("DEL {all}")).await;
                    assert_eq!(left, format!(":{SHARDS}"), "{wait}{how}");
                }
            }
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// It either has the element or not, and nobody else can have it, too.
#[test]
fn an_element_that_comes_while_a_client_is_unblocked_is_not_lost() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut clients = one_on_each_shard(port).await;
        let mut bringing = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        for round in 0..100 {
            let key = &keys[round % SHARDS];
            for client in &mut clients {
                let id = id_of(client).await;
                client.send([format!("BLPOP {key} 0")]).await;
                other.until_waiting(1).await;
                let (unblock, bring) = (
                    format!("CLIENT UNBLOCK {id} ERROR"),
                    format!("RPUSH {key} 1"),
                );
                if round % 2 == 0 {
                    other.send([unblock]).await;
                    bringing.send([bring]).await;
                } else {
                    bringing.send([bring]).await;
                    other.send([unblock]).await;
                }
                assert_eq!(bringing.reply().await, ":1");
                other.reply().await;
                let left = if client.reply().await == format!("[${key} $1]") {
                    ":0"
                } else {
                    ":1"
                };
                assert_eq!(other.ask(format!("DEL {key}")).await, left);
            }
        }
        drop((other, clients, bringing));
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_client_only_gets_the_replies_that_it_wants() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        for client in &mut one_on_each_shard(port).await {
            // Some of these run on this shard and some on others.
            let mut commands = vec!["CLIENT REPLY OFF".to_owned(), "BOGUS".to_owned()];
            for key in &keys {
                commands.push(format!("SET {key} 1"));
                commands.push(format!("INCR {key}"));
                commands.push(format!("LPUSH {key} 1"));
            }
            commands.push("CLIENT REPLY ON".to_owned());
            client.send(commands).await;
            assert_eq!(client.reply().await, "+OK");
            for key in &keys {
                assert_eq!(client.ask(format!("GET {key}")).await, "$2");
            }

            for key in &keys {
                let (incr, get) = (format!("INCR {key}"), format!("GET {key}"));
                client
                    .send(["CLIENT REPLY SKIP", &incr, &get, &incr, "PING"])
                    .await;
                for reply in ["$3", ":4", "+PONG"] {
                    assert_eq!(client.reply().await, reply, "{key}");
                }
            }

            client
                .send(["CLIENT REPLY SKIP", "BLPOP list 0", "PING"])
                .await;
            other.until_waiting(1).await;
            other.ask_well("RPUSH list 1").await;
            assert_eq!(client.reply().await, "+PONG");

            // Messages are no replies.
            client
                .send(["CLIENT REPLY OFF", "SUBSCRIBE", "SUBSCRIBE channel", "PING"])
                .await;
            assert_eq!(client.reply().await, "[$subscribe $channel :1]");
            assert_eq!(other.ask("PUBLISH channel hi").await, ":1");
            assert_eq!(client.reply().await, "[$message $channel $hi]");
            client.send(["UNSUBSCRIBE", "PING", "RESET", "PING"]).await;
            assert_eq!(client.reply().await, "[$unsubscribe $channel :0]");
            assert_eq!(client.reply().await, "+RESET");
            assert_eq!(client.reply().await, "+PONG");

            // This is no command, so the server cannot go on.
            client.send(["CLIENT REPLY OFF"]).await;
            client.send_bytes(b"*x\r\n").await;
            assert!(client.is_closed().await);
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Who waits for something does not have to send anything meanwhile.
#[test]
fn only_a_client_that_could_do_something_is_idle() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut idle = one_on_each_shard(port).await;
        assert_eq!(idle[0].ask("GET key").await, "$-1");

        let mut listening = Client::connect(port).await;
        let subscribed = listening.ask("SUBSCRIBE channel").await;
        assert_eq!(subscribed, "[$subscribe $channel :1]");
        let mut popping = Client::connect(port).await;
        popping.send(["BLPOP list 0"]).await;
        let mut waiting = Client::connect(port).await;
        waiting.send(["WAIT 1 0"]).await;
        other.until_waiting(2).await;
        let mut held_up = Client::connect(port).await;
        let id = id_of(&mut held_up).await;
        other.ask_well("CLIENT PAUSE 60000 WRITE").await;
        held_up.send(["SET key 1"]).await;
        until_it_waits(&mut other, &id).await;

        // The time that they have done nothing before this counts, too.
        other.ask_well("CONFIG SET timeout 1").await;
        until_connected(&mut other, 5).await;
        for client in &mut idle {
            assert!(client.is_closed().await);
        }

        // The rest have waited for as long, give or take a little.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(other.about_clients("connected_clients").await, 5);
        assert_eq!(other.waiting().await, 2);
        other.ask_well("CLIENT UNPAUSE").await;
        assert_eq!(held_up.reply().await, "+OK");
        assert_eq!(other.ask("PUBLISH channel hi").await, ":1");
        assert_eq!(listening.reply().await, "[$message $channel $hi]");
        other.ask_well("RPUSH list 1").await;
        assert_eq!(popping.reply().await, "[$list $1]");
        drop((other, idle, listening, popping, waiting, held_up));
        server.shutdown_and_join().unwrap();
    });
}

/// Otherwise the server would wait for them until its patience is over, five seconds later.
#[test]
fn a_pause_does_not_hold_up_the_stop() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut clients = one_on_each_shard(port).await;
        other.ask_well("CLIENT PAUSE 60000 WRITE").await;
        for client in &mut clients {
            let id = id_of(client).await;
            client.send(["SET key 1"]).await;
            until_it_waits(&mut other, &id).await;
        }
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

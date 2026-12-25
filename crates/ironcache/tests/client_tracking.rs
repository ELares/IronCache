// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLIENT TRACKING` from the outside (CLIENT_TRACKING.md): clients keep copies of what they have read, and
//! hear of it when a copy may be out of date, wherever they and the keys are.
//!
//! What they have to hear in the first place is written down in `common/tracking.rs`, and `differential.rs`
//! checks that it is the same in a real Redis. The rest here is about what cannot be compared like that.

mod common;

use common::tracking::{changed_keys, check, check_redirection, told, told_until_replied, tracked};
use common::{Client, DEADLINE, boot, keys_of_each_shard, run};
use ironcache_server::Layout;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    it_makes_no_difference_where_the_clients_and_the_keys_are,
    nobody_keeps_an_old_value,
    a_client_hears_of_its_own_change_after_the_reply,
    a_client_that_has_waited_hears_what_others_would_hear,
    clients_hear_when_the_time_of_a_key_is_up,
    clients_hear_when_a_key_has_to_make_room,
    clients_hear_when_two_databases_change_places,
    clients_hear_what_the_server_forgets,
    nothing_is_left_of_a_client_that_is_gone,
    a_client_that_does_not_listen_is_no_burden,
);

const SHARDS: usize = 4;

/// Each of them is on another shard.
const KEYS: [&str; SHARDS] = ["a", "b", "c", "d"];

/// A client of each shard that has its keys tracked, with these options.
async fn tracked_on_each_shard(port: u16, options: &str) -> Vec<Client> {
    let mut clients = Vec::new();
    // Connections go to the shards in turn.
    for _ in 0..SHARDS {
        clients.push(tracked(port, options).await);
    }
    clients
}

/// Have `client` run `commands` again and again until it has been told of `count` keys. Returns them.
async fn until_told(client: &mut Client, commands: &str, count: usize) -> Vec<String> {
    let mut heard = BTreeSet::new();
    let listening = async {
        while heard.len() < count {
            let news = told(client, commands).await;
            heard.extend(news.split_whitespace().map(str::to_owned));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let in_time = tokio::time::timeout(DEADLINE, listening).await.is_ok();
    assert!(in_time, "it has only been told of {heard:?}");
    heard.into_iter().collect()
}

#[test]
fn it_makes_no_difference_where_the_clients_and_the_keys_are() {
    let mut shards = KEYS.map(|key| Layout::ranges(SHARDS).shard_of(key.as_bytes()));
    shards.sort_unstable();
    assert_eq!(shards, [0, 1, 2, 3]);
    run(async {
        for shards in [1, SHARDS] {
            let (server, port) = boot(shards);
            check(port, shards).await;
            check_redirection(port, shards).await;
            server.shutdown_and_join().unwrap();
        }
    });
}

/// The clients do what this is made for: they keep what they have read until they hear that it has changed.
#[test]
fn nobody_keeps_an_old_value() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut writer = Client::connect(port).await;
        let mut readers = Vec::new();
        for _ in 0..2 {
            for client in tracked_on_each_shard(port, "").await {
                readers.push((client, BTreeMap::new()));
            }
        }
        let gets = KEYS.map(|key| format!("GET {key}"));
        for round in 0..500 {
            // Some of them read right before the keys change, and some while they do.
            let (early, late) = readers.split_at_mut(SHARDS);
            for (reader, _) in early {
                reader.send(&gets).await;
            }
            writer
                .send(KEYS.map(|key| format!("SET {key} {round}")))
                .await;
            for (reader, _) in late {
                reader.send(&gets).await;
            }
            for _ in KEYS {
                assert_eq!(writer.reply().await, "+OK");
            }
            let latest = format!("${round}");
            for (reader, copies) in &mut readers {
                reader.send(["PING"]).await;
                let mut keys = KEYS.into_iter();
                loop {
                    let reply = reader.value().await;
                    if let Some(changed) = changed_keys(&reply) {
                        for key in changed {
                            copies.remove(&key);
                        }
                    } else if let Some(key) = keys.next() {
                        copies.insert(key.to_owned(), reply.to_string());
                    } else {
                        break; // That was the reply to PING.
                    }
                }
                let is_latest = copies.values().all(|copy| *copy == latest);
                assert!(is_latest, "round {round}: {copies:?}");
            }
        }
        drop((writer, readers));
        server.shutdown_and_join().unwrap();
    });
}

/// Otherwise it would drop the copy, and then make one of the old value that comes with the reply.
#[test]
fn a_client_hears_of_its_own_change_after_the_reply() {
    run(async {
        let (server, port) = boot(SHARDS);
        for client in &mut tracked_on_each_shard(port, "").await {
            for key in KEYS {
                let (get, set) = (format!("GET {key}"), format!("SET {key} 1"));
                let news = format!("[> $invalidate [${key}]]");
                client.send([get.as_str(), &set, "PING"]).await;
                client.reply().await;
                for expected in ["+OK", &news, "+PONG"] {
                    assert_eq!(client.reply().await, expected);
                }
                client.send(["MULTI", &get, &set, "EXEC", "PING"]).await;
                let expected = ["+OK", "+QUEUED", "+QUEUED", "[$1 +OK]", &news, "+PONG"];
                for expected in expected {
                    assert_eq!(client.reply().await, expected);
                }
            }
        }
        server.shutdown_and_join().unwrap();
    });
}

/// What a client moves is its own change, even if it has had to wait for it. That somebody has brought it is
/// not.
#[test]
fn a_client_that_has_waited_hears_what_others_would_hear() {
    const OPTIONS: &[(&str, bool)] = &[
        ("", true),
        (" BCAST", true),
        (" NOLOOP", false),
        (" BCAST NOLOOP", false),
    ];
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        for &(options, hears_itself) in OPTIONS {
            for client in &mut tracked_on_each_shard(port, options).await {
                for (from, to) in [("a", "b"), ("{t}1", "{t}2")] {
                    told(&mut other, "FLUSHALL").await;
                    told(client, &format!("EXISTS {from} {to}")).await;
                    let wait = format!("BLMOVE {from} {to} LEFT LEFT 0");
                    let commands = [wait.as_str(), "PING"];
                    client.send(commands).await;
                    other.until_waiting(1).await;
                    told(&mut other, &format!("RPUSH {from} x")).await;
                    let expected = if hears_itself {
                        format!("{from} {to}")
                    } else {
                        from.to_owned()
                    };
                    let heard = told_until_replied(client, &commands).await;
                    assert_eq!(heard, expected, "{options:?}");
                }
            }
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Nobody has changed the key then, so this is news even to a client that does not want to hear of its own
/// changes, and is the first one to look. (Redis does not tell that one.)
#[test]
fn clients_hear_when_the_time_of_a_key_is_up() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        for options in ["", " NOLOOP", " BCAST", " BCAST NOLOOP"] {
            let mut clients = tracked_on_each_shard(port, options).await;
            let set = KEYS.map(|key| format!("SET {key} 1 PX 500"));
            told(&mut other, &set.join("; ")).await;
            let is_told = options.contains("BCAST");
            for client in &mut clients {
                let heard = told(client, "EXISTS a b c d").await;
                assert_eq!(heard, if is_told { "a b c d" } else { "" });
            }
            for client in &mut clients {
                let heard = until_told(client, "EXISTS a b c d", SHARDS).await;
                assert_eq!(heard, KEYS, "{options:?}");
            }
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn clients_hear_when_a_key_has_to_make_room() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let setup = "CONFIG SET maxmemory-policy allkeys-lru; MSET a 1 b 1 c 1 d 1";
        told(&mut other, setup).await;
        let mut clients = tracked_on_each_shard(port, "").await;
        clients.extend(tracked_on_each_shard(port, " BCAST").await);
        for client in &mut clients {
            assert_eq!(told(client, "EXISTS a b c d").await, "");
        }
        other.ask_well("CONFIG SET maxmemory 1").await;
        for client in &mut clients {
            assert_eq!(until_told(client, "", SHARDS).await, KEYS);
        }
        drop((other, clients));
        server.shutdown_and_join().unwrap();
    });
}

/// (Redis does not tell anybody, so they would take what is in one database for what was in the other.)
#[test]
fn clients_hear_when_two_databases_change_places() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        for options in ["", " NOLOOP", " BCAST PREFIX x"] {
            for client in &mut tracked_on_each_shard(port, options).await {
                told(client, "EXISTS a b c d").await;
                told(&mut other, "SWAPDB 0 1").await;
                assert_eq!(told(client, "").await, "*", "{options:?}");
                told(&mut other, "SWAPDB 1 1; MSET a 1 b 1").await;
                assert_eq!(told(client, "").await, "", "{options:?}");
            }
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// There is a limit to what a server remembers. It says so if it has to forget who has read a key.
#[test]
fn clients_hear_what_the_server_forgets() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut keys = keys_of_each_shard(SHARDS, 3);
        let read = format!("EXISTS {}", keys.join(" "));
        let write = format!("MSET {} 1", keys.join(" 1 "));
        keys.sort_unstable();

        // That is two keys for each shard.
        other.ask_well("CONFIG SET tracking-table-max-keys 8").await;
        let mut clients = tracked_on_each_shard(port, "").await;
        for client in &mut clients {
            let forgotten = until_told(client, &read, SHARDS).await;
            told(&mut other, &write).await;
            let mut heard = until_told(client, "", 2 * SHARDS).await;
            heard.extend(forgotten);
            heard.sort_unstable();
            assert_eq!(heard, keys);
        }

        // If the limit gets lower later, it takes a moment.
        other.ask_well("CONFIG SET tracking-table-max-keys 0").await;
        let client = &mut clients[0];
        assert_eq!(told(client, &read).await, "");
        other.ask_well("CONFIG SET tracking-table-max-keys 4").await;
        let forgotten = until_told(client, "", 2 * SHARDS).await;
        assert_eq!(forgotten.len(), 2 * SHARDS);
        told(&mut other, &write).await;
        assert_eq!(until_told(client, "", SHARDS).await.len(), SHARDS);
        drop((other, clients));
        server.shutdown_and_join().unwrap();
    });
}

/// `INFO` shows it, too.
#[test]
fn nothing_is_left_of_a_client_that_is_gone() {
    /// Return once the server remembers this many clients, prefixes, keys, and readers of these keys.
    async fn until_it_remembers(client: &mut Client, expected: [usize; 4]) {
        let mut found = [0; 4];
        let looking = async {
            loop {
                found = [
                    client.figure("clients", "tracking_clients").await,
                    client.figure("stats", "tracking_total_prefixes").await,
                    client.figure("stats", "tracking_total_keys").await,
                    client.figure("stats", "tracking_total_items").await,
                ];
                if found == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let in_time = tokio::time::timeout(DEADLINE, looking).await.is_ok();
        assert!(in_time, "it remembers {found:?}, not {expected:?}");
    }
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        until_it_remembers(&mut other, [0, 0, 0, 0]).await;
        let mut clients = tracked_on_each_shard(port, "").await;
        clients.extend(tracked_on_each_shard(port, " BCAST PREFIX x PREFIX y").await);
        for client in &mut clients {
            told(client, "EXISTS a b c").await;
        }
        until_it_remembers(&mut other, [8, 2, 3, 12]).await;
        told(&mut clients[0], "RESET").await;
        told(&mut clients[1], "CLIENT TRACKING off").await;
        until_it_remembers(&mut other, [6, 2, 3, 12]).await;
        told(&mut other, "SET a 1").await;
        until_it_remembers(&mut other, [6, 2, 2, 8]).await;
        clients.truncate(SHARDS);
        until_it_remembers(&mut other, [2, 0, 2, 8]).await;
        drop(clients);
        until_it_remembers(&mut other, [0, 0, 0, 0]).await;
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// What there is to tell a client that does not read it must not pile up, and nobody has to wait for that
/// client. In the end it hears that it has to forget everything.
#[test]
fn a_client_that_does_not_listen_is_no_burden() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut other = Client::connect(port).await;
        let mut client = tracked(port, " BCAST").await;
        // Together these names are far longer than what fits into the mailbox and on the way to the client.
        let name = "x".repeat(4_000);
        for batch in 0..100 {
            let sets = (0..100).map(|n| format!("SET {batch}:{n}:{name} 1"));
            told(&mut other, &sets.collect::<Vec<_>>().join("; ")).await;
        }
        let heard = told(&mut client, "").await;
        assert!(heard.starts_with("* "), "only {} bytes", heard.len());
        told(&mut other, "SET a 1").await;
        assert_eq!(told(&mut client, "").await, "a");
        drop((other, client));
        server.shutdown_and_join().unwrap();
    });
}

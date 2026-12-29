// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clients that send a lot at once, or take their time to read: what they get, what the others on their shard
//! notice of it, and what the server keeps for them. `tls.rs` has the first of these with TLS.

mod common;

use common::others::{id_of, until, until_connected, until_it_waits};
use common::{Client, DEADLINE, boot, keys_of_each_shard, run};
use std::fmt::Write as _;
use std::time::Duration;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    a_client_may_send_everything_before_it_reads,
    a_client_that_does_not_read_costs_little_memory,
    a_long_reply_to_a_transaction_comes_in_portions,
    a_transaction_that_ends_its_connection_is_answered_first,
    a_command_may_come_in_pieces,
    what_has_piled_up_does_not_hold_up_the_others,
    what_piles_up_behind_a_large_reply_can_be_seen,
    nothing_runs_in_a_pause_when_a_client_reads_at_last,
    a_client_that_waits_keeps_no_large_buffers,
    a_client_that_takes_nothing_for_too_long_is_closed,
    a_client_that_has_waited_for_long_gets_its_reply,
    a_subscriber_that_takes_nothing_is_closed_when_too_much_is_waiting,
    a_client_can_do_little_before_it_logs_in,
);

const SHARDS: usize = 4;

const MEGABYTE: usize = 1 << 20;

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

/// `redis-py` does that with a pipeline, however long it is.
#[test]
fn a_client_may_send_everything_before_it_reads() {
    // More than the sockets hold, in both directions.
    const COMMANDS: usize = 3000;
    const LENGTH: usize = 10_000;
    run(async {
        let (server, port) = boot(SHARDS);
        let mut client = Client::connect(port).await;
        let keys = keys_of_each_shard(SHARDS, 1);
        let value = |n: usize| format!("{n:0>LENGTH$}");
        let commands = (0..COMMANDS).map(|n| format!("SET {} {} GET", keys[n % SHARDS], value(n)));
        client.send(commands).await;
        // Each one gets what was there before.
        let mut expected = "$-1\r\n".repeat(SHARDS);
        for n in 0..COMMANDS - SHARDS {
            write!(expected, "${LENGTH}\r\n{}\r\n", value(n)).unwrap();
        }
        let replies = client.bytes(expected.len()).await;
        assert!(replies == expected.as_bytes(), "not what was there before");
        assert_eq!(client.ask("PING").await, "+PONG");
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// How much the server uses, and with it this program. That is looked at every 100 ms.
async fn memory(client: &mut Client) -> usize {
    let mut most = 0;
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        most = most.max(client.figure("memory", "used_memory").await);
    }
    most
}

/// Until it reads, the server does not put together what it has asked for, wherever the keys are. That can take far more
/// memory than everything that is stored.
#[test]
fn a_client_that_does_not_read_costs_little_memory() {
    const TIMES: usize = 100;
    run(async {
        let (server, port) = boot(2);
        let mut other = Client::connect(port).await;
        let value = "x".repeat(MEGABYTE / 2);
        // One of them is on another shard than the client.
        for key in keys_of_each_shard(2, 1) {
            other.ask_well(format!("SET {key} {value}")).await;
            let mut client = Client::connect_with_little_room(port).await;
            let id = id_of(&mut client).await;
            let before = memory(&mut other).await;
            client.send(vec![format!("GET {key}"); TIMES]).await;
            until(&mut other, &id, "obl", |bytes| bytes != "0").await;
            let more = memory(&mut other).await.saturating_sub(before);
            assert!(more < 5 * MEGABYTE, "{key}: {more} bytes");

            let expected = format!("${}\r\n{value}\r\n", value.len()).repeat(TIMES);
            let replies = client.bytes(expected.len()).await;
            assert!(replies == expected.as_bytes(), "not what was asked for");
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// The client gets nothing before all commands of its transaction have run. After that, what it has got takes no memory any
/// more. And nothing comes in between, because all of it is one reply.
#[test]
fn a_long_reply_to_a_transaction_comes_in_portions() {
    const TIMES: usize = 40;
    run(async {
        let (server, port) = boot(2);
        let mut other = Client::connect(port).await;
        let value = "x".repeat(MEGABYTE / 2);
        let keys = keys_of_each_shard(2, 1);
        for key in &keys {
            other.ask_well(format!("SET {key} {value}")).await;
        }
        let mut expected = format!("+OK\r\n{}*{TIMES}\r\n", "+QUEUED\r\n".repeat(TIMES));
        let one = format!("${}\r\n{value}\r\n", value.len());
        expected.push_str(&one.repeat(TIMES));
        let (first, rest) = expected.as_bytes().split_at(expected.len() / 4 * 3);
        // Whichever shard the client is on: everything is there, everything is on the other one, or there is something on
        // each.
        for places in [[0, 0], [1, 1], [0, 1]] {
            let mut client = Client::connect_with_little_room(port).await;
            let id = id_of(&mut client).await;
            client.ask_well("HELLO 3").await;
            client.ask_well("SUBSCRIBE news").await;
            let before = memory(&mut other).await;
            let gets = places.into_iter().cycle().take(TIMES);
            let gets = gets.map(|place| format!("GET {}", keys[place]));
            let commands = std::iter::once("MULTI".to_owned()).chain(gets);
            client.send(commands.chain(["EXEC".to_owned()])).await;

            // Whoever looks for the client that takes up the memory sees all of it, and it is there only once.
            let is_most = |bytes: &str| bytes.parse::<usize>().unwrap() > 10 * MEGABYTE;
            until(&mut other, &id, "obl", is_most).await;
            let more = memory(&mut other).await.saturating_sub(before);
            assert!(more < (TIMES / 2 + 3) * MEGABYTE, "{places:?}: {more}");
            assert_eq!(other.ask("PUBLISH news hello").await, ":1");

            let sent = client.bytes(first.len()).await;
            assert!(sent == first, "{places:?}: not what was asked for");
            drop(sent);
            let is_let_go =
                async { while memory(&mut other).await > before + (TIMES / 8 + 3) * MEGABYTE {} };
            let in_time = tokio::time::timeout(DEADLINE, is_let_go).await.is_ok();
            assert!(
                in_time,
                "{places:?}: what the client has got is still there"
            );

            let sent = client.bytes(rest.len()).await;
            assert!(sent == rest, "{places:?}: not what was asked for");
            assert_eq!(client.reply().await, "[> $message $news $hello]");
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// It may do that with a command. The others run all the same.
#[test]
fn a_transaction_that_ends_its_connection_is_answered_first() {
    run(async {
        let (server, port) = boot(2);
        let mut other = Client::connect(port).await;
        let value = "x".repeat(MEGABYTE);
        // One of them is on another shard than the client.
        for key in keys_of_each_shard(2, 1) {
            other.ask_well(format!("SET {key} {value}")).await;
            let mut client = Client::connect(port).await;
            let id = id_of(&mut client).await;
            let get = format!("GET {key}");
            let end = format!("CLIENT KILL ID {id} SKIPME no");
            client.send(["MULTI", &get, &end, &get, "EXEC"]).await;
            let one = format!("${}\r\n{value}\r\n", value.len());
            let queued = "+QUEUED\r\n".repeat(3);
            let expected = format!("+OK\r\n{queued}*3\r\n{one}:1\r\n{one}");
            let sent = client.all_bytes().await;
            assert!(sent == expected.as_bytes(), "{key}: {} bytes", sent.len());
        }
        until_connected(&mut other, 1).await;
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_command_may_come_in_pieces() {
    run(async {
        let (server, port) = boot(SHARDS);
        let mut client = Client::connect(port).await;
        for key in keys_of_each_shard(SHARDS, 1) {
            let long = "x".repeat(300_000);
            for (value, size) in [("v", 1), (long.as_str(), 10_000)] {
                let set = format!("*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n", key.len());
                let value_and_more = format!("${}\r\n{value}\r\n\r\nGET {key}\n", value.len());
                for piece in (set + &value_and_more).as_bytes().chunks(size) {
                    client.send_bytes(piece).await;
                    tokio::task::yield_now().await;
                }
                assert_eq!(client.reply().await, "+OK");
                assert!(client.reply().await == format!("${value}"), "{key}");
            }
        }
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// A client may send commands while it waits. They all run once it goes on, but not in one go.
#[test]
fn what_has_piled_up_does_not_hold_up_the_others() {
    const TIMES: usize = 2000;
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        let mut client = Client::connect(port).await;
        let id = id_of(&mut client).await;
        // It takes a moment to count these.
        other.ask_well(format!("SETRANGE bits {MEGABYTE} x")).await;
        let work = ["BITCOUNT bits", "INCR done"].into_iter().cycle();
        client
            .send(["BLPOP list 0"].into_iter().chain(work.take(2 * TIMES)))
            .await;
        let length = TIMES * (28 + 24);
        until(&mut other, &id, "qbuf", |bytes| bytes == length.to_string()).await;

        assert_eq!(other.ask("LPUSH list x").await, ":1");
        for _ in 0..10 {
            let done = other.ask("GET done").await;
            assert_ne!(done, format!("${TIMES}"), "it had to wait for all of them");
        }
        // Nor does it have to wait to get rid of it.
        assert_eq!(other.ask(format!("CLIENT KILL ID {id}")).await, ":1");
        until_connected(&mut other, 1).await;
        assert_ne!(other.ask("GET done").await, format!("${TIMES}"));
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// Whoever looks for the client that takes up the memory has to find it.
#[test]
fn what_piles_up_behind_a_large_reply_can_be_seen() {
    const PINGS: usize = 50_000;
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        // It does not fit into the sockets.
        let value = "x".repeat(20 * MEGABYTE);
        other.ask_well(format!("SET big {value}")).await;
        let mut client = Client::connect(port).await;
        let id = id_of(&mut client).await;
        client.send(["GET big"]).await;
        until(&mut other, &id, "obl", |bytes| bytes != "0").await;
        client.send_bytes(&PING.repeat(PINGS)).await;
        let length = PINGS * PING.len();
        until(&mut other, &id, "qbuf", |bytes| bytes == length.to_string()).await;

        // It runs when there is room for the replies.
        let mut expected = format!("${}\r\n{value}\r\n", value.len());
        expected.push_str(&"+PONG\r\n".repeat(PINGS));
        let replies = client.bytes(expected.len()).await;
        assert!(replies == expected.as_bytes(), "not what was asked for");
        until(&mut other, &id, "qbuf", |bytes| bytes == "0").await;
        drop((client, other));
        server.shutdown_and_join().unwrap();
    });
}

/// A live upgrade counts on it that nothing changes any more once `CLIENT PAUSE` has its reply.
#[test]
fn nothing_runs_in_a_pause_when_a_client_reads_at_last() {
    const CLIENTS: usize = 8;
    const REPLIES: usize = 40;
    run(async {
        let (server, port) = boot(2);
        let mut other = Client::connect(port).await;
        let keys = keys_of_each_shard(2, 2);
        let [texts, counts] = [[&keys[0], &keys[2]], [&keys[1], &keys[3]]];
        for text in texts {
            let set = format!("SET {text} {}", "x".repeat(200_000));
            other.ask_well(set).await;
        }
        // Whichever shard a client is on: behind some of the large replies there are commands for the other,
        // and collecting them takes longer than one turn.
        let mut commands = Vec::new();
        for n in 0..REPLIES {
            commands.push(format!("GET {}", texts[n % 2]));
            commands.extend(vec![format!("INCR {}", counts[(n + 1) % 2]); 600]);
        }
        let (mut ids, mut clients) = (Vec::new(), Vec::new());
        for _ in 0..CLIENTS {
            let mut client = Client::connect_with_little_room(port).await;
            ids.push(id_of(&mut client).await);
            client.send(&commands).await;
            clients.push(client);
        }
        // Until none of them gets any further.
        let look = format!("MGET {} {}", counts[0], counts[1]);
        let mut done = String::new();
        loop {
            let now = other.ask(&look).await;
            if now == done {
                break;
            }
            done = now;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        other.ask_well("CLIENT PAUSE 60000 WRITE").await;
        let done = other.ask(&look).await;
        let read = |client: Client| tokio::task::spawn_local(client.all_bytes());
        let reading: Vec<_> = clients.into_iter().map(read).collect();
        for id in &ids {
            until_it_waits(&mut other, id).await;
        }
        assert_eq!(other.ask(&look).await, done);
        for client in reading {
            client.abort();
            assert!(client.await.unwrap_err().is_cancelled(), "it was closed");
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// There can be very many of them.
#[test]
fn a_client_that_waits_keeps_no_large_buffers() {
    const SMALL: usize = 16 * 1024;
    let is_small = |bytes: &str| bytes.parse::<usize>().unwrap() <= SMALL;
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        let word = "x".repeat(4 * MEGABYTE);
        let echo = format!("ECHO {word}");
        let reply = format!("${}\r\n{word}\r\n", word.len());
        // The last command, what shows that it has run, and what is kept of the bytes that come afterwards.
        for (last, name, value, kept) in [
            ("PING", "cmd", "ping", 10),
            ("SUBSCRIBE channel", "sub", "1", 10),
            ("BLPOP list 0", "flags", "b", 600_010),
        ] {
            let mut client = Client::connect(port).await;
            let id = id_of(&mut client).await;
            client.send([echo.as_str(), last]).await;
            let echoed = client.bytes(reply.len()).await;
            assert!(echoed == reply.as_bytes(), "not what was sent");
            until(&mut other, &id, name, |now| now == value).await;
            until(&mut other, &id, "rbs", is_small).await;
            until(&mut other, &id, "qbuf-free", is_small).await;

            // What says nothing is dropped as soon as anybody looks at it.
            client.send_bytes(&b"\r\n*0\r\n".repeat(100_000)).await;
            client.send_bytes(b"*1\r\n$4\r\nPI").await;
            until(&mut other, &id, "qbuf", |bytes| bytes == kept.to_string()).await;
        }
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// But not one that is only slow.
#[test]
fn a_client_that_takes_nothing_for_too_long_is_closed() {
    const REPLIES: usize = 25;
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        let set = format!("SET big {}", "x".repeat(MEGABYTE));
        other.ask_well(set).await;
        let mut slow = Client::connect(port).await;
        let mut stuck = Client::connect_with_little_room(port).await;
        assert_eq!(slow.ask("PING").await, "+PONG");
        let id = id_of(&mut stuck).await;
        until_connected(&mut other, 3).await;
        other.ask_well("CONFIG SET timeout 1").await;
        for client in [&mut slow, &mut stuck] {
            client.send(["GET big"; REPLIES]).await;
        }
        until(&mut other, &id, "obl", |bytes| bytes != "0").await;
        let reading = async {
            // That takes much longer than a second.
            for _ in 0..REPLIES {
                tokio::time::sleep(Duration::from_millis(100)).await;
                slow.bytes(MEGABYTE).await;
            }
        };
        tokio::join!(reading, until_connected(&mut other, 2));
        let bytes = stuck.bytes_to_the_end().await;
        assert!(bytes < REPLIES * MEGABYTE, "it has got everything");
        drop((slow, other));
        server.shutdown_and_join().unwrap();
    });
}

/// The time that it has waited does not count.
#[test]
fn a_client_that_has_waited_for_long_gets_its_reply() {
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        let mut client = Client::connect(port).await;
        let id = id_of(&mut client).await;
        client.send(["BLPOP list 0"]).await;
        until_it_waits(&mut other, &id).await;
        other.ask_well("CONFIG SET timeout 1").await;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(other.ask("PING").await, "+PONG");
        }
        // It does not fit into the sockets.
        let element = "x".repeat(20 * MEGABYTE);
        assert_eq!(other.ask(format!("LPUSH list {element}")).await, ":1");
        let reply = format!("*2\r\n$4\r\nlist\r\n${}\r\n{element}\r\n", element.len());
        let bytes = client.bytes(reply.len()).await;
        assert!(bytes == reply.as_bytes(), "not what was pushed");
        assert_eq!(client.ask("PING").await, "+PONG");
        drop((client, other));
        server.shutdown_and_join().unwrap();
    });
}

/// The server is just trying to send it something, and does not wait for that.
#[test]
fn a_subscriber_that_takes_nothing_is_closed_when_too_much_is_waiting() {
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        let mut lazy = Client::connect_with_little_room(port).await;
        lazy.ask_well("SUBSCRIBE channel").await;
        let publish = format!("PUBLISH channel {}", "x".repeat(10_000));
        let mut sent = 0;
        while other.ask(&publish).await == ":1" {
            sent += 1;
            assert!(sent < 10_000, "there is no end to it");
        }
        until_connected(&mut other, 1).await;
        drop((lazy, other));
        server.shutdown_and_join().unwrap();
    });
}

/// `differential.rs` compares the errors with those of Redis.
#[test]
fn a_client_can_do_little_before_it_logs_in() {
    run(async {
        let (server, port) = boot(1);
        let mut other = Client::connect(port).await;
        other.ask_well("CONFIG SET requirepass secret").await;

        // More than a megabyte that has not run yet.
        let mut stranger = Client::connect_with_little_room(port).await;
        let noauth = stranger.ask("PING").await;
        assert!(noauth.starts_with("-NOAUTH"), "{noauth}");
        until_connected(&mut other, 2).await;
        let mut sent = 0;
        while stranger.try_send_bytes(&PING.repeat(1000)).await {
            sent += 1000 * PING.len();
            assert!(sent < 50 * MEGABYTE, "there is no end to it");
        }
        until_connected(&mut other, 1).await;

        // Whoever has logged in may send that, and a long word right behind the password.
        let mut client = Client::connect(port).await;
        let word = "x".repeat(20_000);
        client
            .send(["AUTH secret".to_owned(), format!("ECHO {word}")])
            .await;
        assert_eq!(client.reply().await, "+OK");
        assert_eq!(client.reply().await, format!("${word}"));
        let id = id_of(&mut client).await;
        client.send(["BLPOP list 0"]).await;
        until_it_waits(&mut other, &id).await;
        client.send_bytes(&PING.repeat(100_000)).await;
        let length = 100_000 * PING.len();
        until(&mut other, &id, "qbuf", |bytes| bytes == length.to_string()).await;
        drop((client, other));
        server.shutdown_and_join().unwrap();
    });
}

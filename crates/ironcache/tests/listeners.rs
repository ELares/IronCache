// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clients that listen while others publish more than they can take at once (SERVER_PUSH.md). What the commands of
//! Pub/Sub do is tested in `pubsub.rs`.

mod common;

use common::{Client, boot, run};
use std::time::Duration;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    everybody_gets_all_of_many_messages,
    a_client_can_listen_in_many_ways,
    what_waits_for_a_client_can_be_seen,
    a_client_that_does_not_read_has_to_go,
    nothing_comes_after_the_end_of_a_subscription,
    a_flood_of_messages_does_not_keep_a_command_from_running,
    a_client_hears_of_a_change_before_the_message_about_it,
    messages_do_not_count_as_replies,
    nothing_is_left_of_a_client_that_is_gone,
);

/// Messages that fill whatever the system keeps for a client that does not read.
const LONG: usize = 100_000;

/// The figure `name` of the client with this address in a `CLIENT LIST`. `None` if it is gone.
async fn figure_of(admin: &mut Client, addr: &str, name: &str) -> Option<usize> {
    let list = admin.ask("CLIENT LIST").await;
    let line = list.split("\\n").find(|line| line.contains(addr))?;
    let start = format!("{name}=");
    let word = line.split(' ').find_map(|word| word.strip_prefix(&start));
    Some(word.expect(name).parse().unwrap())
}

/// Publish message after message, `n` in all, until `count` of them wait for the client with this address.
async fn publish_until(admin: &mut Client, addr: &str, count: usize) -> usize {
    let payload = "x".repeat(LONG);
    for n in 0..1_000 {
        if figure_of(admin, addr, "oll").await.unwrap() >= count {
            return n;
        }
        let reply = admin.ask(format!("PUBLISH news {n}:{payload}")).await;
        assert_eq!(reply, ":1", "message {n}");
    }
    panic!("the client takes them all");
}

/// The number of a message from [`publish_until`], or whatever else has come.
async fn next_number(client: &mut Client) -> Result<usize, String> {
    let reply = client.reply().await;
    match reply.strip_prefix("[$message $news $") {
        Some(message) => Ok(message.split(':').next().unwrap().parse().unwrap()),
        None => Err(reply),
    }
}

/// They are published all at once, before the connection of anybody who listens gets its turn.
#[test]
fn everybody_gets_all_of_many_messages() {
    const MANY: usize = 5_000;
    run(async {
        let (_server, port) = boot(1);
        let mut by_name = Client::connect(port).await;
        by_name.ask("SUBSCRIBE news").await;
        let mut by_pattern = Client::connect(port).await;
        by_pattern.ask("HELLO 3").await;
        by_pattern.ask("PSUBSCRIBE n*").await;
        let mut sharded = Client::connect(port).await;
        sharded.ask("SSUBSCRIBE news").await;

        let mut publisher = Client::connect(port).await;
        let messages =
            (0..MANY).flat_map(|n| [format!("PUBLISH news {n}"), format!("SPUBLISH news {n}")]);
        let messages: Vec<String> = messages.collect();
        let counts = publisher.transaction(&messages).await;
        let all = format!("[{}]", vec![":2 :1"; MANY].join(" "));
        assert!(counts == all, "somebody has missed some of them");

        for n in 0..MANY {
            assert_eq!(by_name.reply().await, format!("[$message $news ${n}]"));
            let of_pattern = by_pattern.reply().await;
            assert_eq!(of_pattern, format!("[> $pmessage $n* $news ${n}]"));
            assert_eq!(sharded.reply().await, format!("[$smessage $news ${n}]"));
        }
        assert_eq!(by_name.ask("PING").await, "[$pong $]");
    });
}

/// As in Redis, a message comes once for each pattern that it fits.
#[test]
fn a_client_can_listen_in_many_ways() {
    const PATTERNS: usize = 3_000;
    run(async {
        let (_server, port) = boot(2);
        let mut client = Client::connect(port).await;
        let patterns: Vec<String> = (0..PATTERNS)
            .map(|n| format!("news{}", "*".repeat(n % 50 + 1)) + &format!("[{n}-z]"))
            .collect();
        client
            .send([format!("PSUBSCRIBE {}", patterns.join(" "))])
            .await;
        for _ in &patterns {
            client.reply().await;
        }
        let mut publisher = Client::connect(port).await;
        let count = publisher.ask("PUBLISH news:z hello").await;
        assert_eq!(count, format!(":{PATTERNS}"));
        let mut left: std::collections::BTreeSet<String> = patterns.into_iter().collect();
        while !left.is_empty() {
            let message = client.reply().await;
            let words: Vec<&str> = message.split(" $").collect();
            assert!(left.remove(words[1]), "{message}");
            assert_eq!(words[2..], ["news:z", "hello]"]);
        }
        assert_eq!(client.ask("PING").await, "[$pong $]");
    });
}

/// It is part of what the client takes up, and it is gone when the client has read it.
#[test]
fn what_waits_for_a_client_can_be_seen() {
    run(async {
        let (_server, port) = boot(1);
        let mut client = Client::connect_with_little_room(port).await;
        client.ask("SUBSCRIBE news").await;
        let addr = client.addr();
        let mut admin = Client::connect(port).await;
        let published = publish_until(&mut admin, &addr, 20).await;
        let memory = figure_of(&mut admin, &addr, "omem").await.unwrap();
        assert!((20 * LONG..21 * LONG).contains(&memory), "{memory}");
        let in_all = figure_of(&mut admin, &addr, "tot-mem").await.unwrap();
        assert!(in_all >= memory, "{in_all}");

        for n in 0..published {
            assert_eq!(next_number(&mut client).await, Ok(n));
        }
        for name in ["oll", "omem"] {
            assert_eq!(figure_of(&mut admin, &addr, name).await, Some(0));
        }
    });
}

/// Whoever publishes does not wait for it, and nor does anybody else who listens.
#[test]
fn a_client_that_does_not_read_has_to_go() {
    const NAME: &str = "pubsub-output-buffer-limit";
    run(async {
        let (_server, port) = boot(2);
        let mut admin = Client::connect(port).await;
        assert_eq!(admin.ask(format!("CONFIG SET {NAME} 1mb")).await, "+OK");
        let mut slow = Client::connect_with_little_room(port).await;
        slow.ask("SUBSCRIBE news").await;
        let addr = slow.addr();
        let mut quick = Client::connect(port).await;
        quick.ask("SUBSCRIBE news").await;

        let payload = "x".repeat(LONG);
        let mut most = 0;
        let mut n = 0;
        while let Some(memory) = figure_of(&mut admin, &addr, "omem").await {
            assert!(n < 1_000, "{memory} bytes wait for a client");
            most = most.max(memory);
            admin.ask(format!("PUBLISH news {n}:{payload}")).await;
            assert_eq!(next_number(&mut quick).await, Ok(n));
            n += 1;
        }
        assert!((1 << 20..(1 << 20) + 2 * LONG).contains(&most), "{most}");
        assert_eq!(admin.ask("PUBLISH news 7:x").await, ":1");
        assert_eq!(next_number(&mut quick).await, Ok(7));
        let count = admin
            .figure("stats", "client_output_buffer_limit_disconnections")
            .await;
        assert_eq!(count, 1);
        assert!(slow.bytes_to_the_end().await < n * (LONG + 100));
    });
}

/// Without RESP3 a client could not tell a message from a reply then.
#[test]
fn nothing_comes_after_the_end_of_a_subscription() {
    run(async {
        let (_server, port) = boot(1);
        let mut admin = Client::connect(port).await;
        for (end, reply) in [
            ("UNSUBSCRIBE", "[$unsubscribe $news :0]"),
            ("RESET", "+RESET"),
        ] {
            let mut client = Client::connect_with_little_room(port).await;
            client.ask("SUBSCRIBE news").await;
            // They come in several portions before the command runs. Meanwhile there is another one.
            let published = publish_until(&mut admin, &client.addr(), 30).await;
            client.send([end]).await;
            for n in 0..published {
                if n == published - 25 {
                    assert_eq!(admin.ask("PUBLISH news 1000000:").await, ":1", "{end}");
                }
                assert_eq!(next_number(&mut client).await, Ok(n));
            }
            assert_eq!(next_number(&mut client).await, Ok(1_000_000));
            assert_eq!(client.reply().await, reply);
            assert_eq!(admin.ask("PUBLISH news x").await, ":0");
            assert_eq!(client.ask("PING").await, "+PONG");
        }
    });
}

/// What comes before the reply is what was there when it was the turn of the command.
#[test]
fn a_flood_of_messages_does_not_keep_a_command_from_running() {
    run(async {
        let (_server, port) = boot(1);
        let mut client = Client::connect_with_little_room(port).await;
        client.ask("SUBSCRIBE news").await;
        let mut admin = Client::connect(port).await;
        let published = publish_until(&mut admin, &client.addr(), 20).await;
        client.send(["PING"]).await;
        let payload = "x".repeat(LONG);
        let mut n = 0;
        // For each message that it reads, there is another one.
        while next_number(&mut client).await.is_ok() {
            n += 1;
            assert!(n < 3 * published + 100, "no reply after {n} messages");
            admin.ask(format!("PUBLISH news 0:{payload}")).await;
        }
        assert!(n >= published, "{n}");
    });
}

/// It has a cache of its own. When it gets the message, it may look there.
#[test]
fn a_client_hears_of_a_change_before_the_message_about_it() {
    run(async {
        let (_server, port) = boot(1);
        let mut client = Client::connect(port).await;
        for command in ["HELLO 3", "CLIENT TRACKING ON", "SUBSCRIBE news", "GET a"] {
            client.ask(command).await;
        }
        let mut writer = Client::connect(port).await;
        writer.transaction(&["SET a 1", "PUBLISH news a"]).await;
        assert_eq!(client.reply().await, "[> $invalidate [$a]]");
        assert_eq!(client.reply().await, "[> $message $news $a]");
    });
}

/// There is another limit for these.
#[test]
fn messages_do_not_count_as_replies() {
    const LARGE: usize = 1_500_000;
    run(async {
        let (_server, port) = boot(1);
        let mut client = Client::connect(port).await;
        for command in [
            "HELLO 3",
            "CONFIG SET output-buffer-limit 1mb",
            "SUBSCRIBE news",
        ] {
            client.ask(command).await;
        }
        // It gets each of them together with the reply to its next command.
        let publish = format!("PUBLISH news {}", "x".repeat(LARGE));
        client.send([&publish, "PING", &publish, "PING"]).await;
        for _ in 0..2 {
            assert_eq!(client.reply().await, ":1");
            assert_eq!(
                client.reply().await.len(),
                "[> $message $news $]".len() + LARGE
            );
            assert_eq!(client.reply().await, "+PONG");
        }
        client.ask(format!("SETRANGE a {LARGE} x")).await;
        client.send(["GET a"]).await;
        assert!(client.is_closed().await);
        let mut admin = Client::connect(port).await;
        let name = "client_output_buffer_limit_disconnections";
        assert_eq!(admin.figure("stats", name).await, 1);
    });
}

/// However it has listened.
#[test]
fn nothing_is_left_of_a_client_that_is_gone() {
    run(async {
        let (_server, port) = boot(2);
        let mut admin = Client::connect(port).await;
        let mut client = Client::connect(port).await;
        for command in [
            "SUBSCRIBE a",
            "SUBSCRIBE b",
            "PSUBSCRIBE a*",
            "SSUBSCRIBE c",
        ] {
            client.ask(command).await;
        }
        assert_eq!(admin.ask("PUBLISH a x").await, ":2");
        assert_eq!(admin.ask("SPUBLISH c x").await, ":1");
        drop(client);
        while admin.about_clients("connected_clients").await > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for (command, reply) in [
            ("PUBLISH a x", ":0"),
            ("SPUBLISH c x", ":0"),
            ("PUBSUB CHANNELS", "[]"),
            ("PUBSUB NUMPAT", ":0"),
            ("PUBSUB SHARDCHANNELS", "[]"),
        ] {
            assert_eq!(admin.ask(command).await, reply, "{command}");
        }
    });
}

/// It does not keep everything that the client has sent together with it.
#[test]
fn a_subscription_takes_little_memory() {
    const CLIENTS: usize = 40;
    run(async {
        let (_server, port) = boot(1);
        let mut admin = Client::connect(port).await;
        let before = admin.figure("memory", "used_memory").await;
        let mut clients = Vec::new();
        for n in 0..CLIENTS {
            let mut client = Client::connect(port).await;
            let long = "x".repeat(1 << 20);
            let commands = [
                format!("SETRANGE a 0 {long}"),
                format!("SUBSCRIBE a{n}"),
                format!("PSUBSCRIBE b{n}"),
                format!("SSUBSCRIBE c{n}"),
            ];
            client.send(commands).await;
            for _ in 0..4 {
                client.reply().await;
            }
            clients.push(client);
        }
        let mut more = usize::MAX;
        for _ in 0..50 {
            more = admin
                .figure("memory", "used_memory")
                .await
                .saturating_sub(before);
            if more < CLIENTS << 18 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{more} bytes for {CLIENTS} clients");
    });
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keyspace-notification acceptance tests (PROD-8, SERVER_PUSH.md "keyspace notifications off by
//! default", the pinned claim [keyspace-notifications-off-by-default]).
//!
//! These boot the REAL multi-shard `run_server` on an ephemeral port and drive it over real
//! sockets, so they exercise the WHOLE path: `CONFIG SET notify-keyspace-events` -> the runtime
//! overlay -> the per-command flag snapshot -> the per-shard pending buffer the command handlers /
//! expiry / eviction record into -> the serve/coordinator drain + the EXISTING Pub/Sub fan-out ->
//! the `__keyspace@<db>__:<key>` / `__keyevent@<db>__:<event>` channels delivered to SUBSCRIBE /
//! PSUBSCRIBE subscribers. With shards=4 the mutating connection and the subscriber land on
//! (likely) different cores, so the cross-shard fan-out of the notification is genuinely exercised.
//!
//! The default-OFF byte-identical posture is covered by the existing pub/sub + data tests (which
//! never see a notification because `notify-keyspace-events` is empty); here a `default_off_*` test
//! pins it explicitly: a mutation with notifications disabled delivers NOTHING to a `__keyspace@`
//! PSUBSCRIBE.

mod common;

use common::{Client, keys_of_each_shard, run};
use ironcache::test_support::run_server_for_test;
use ironcache_runtime::test_ports::free_port;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Connect with a few short retries (the shards bind asynchronously after `run_server`).
async fn connect_retry(port: u16) -> TcpStream {
    for _ in 0..50 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
            let _ = s.set_nodelay(true);
            return s;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server never came up on port {port}");
}

fn boot(shards: usize) -> (ironcache_runtime::bootstrap::ShardSet, u16) {
    let port = free_port();
    let set = run_server_for_test(port, shards);
    (set, port)
}

// -- A minimal RESP2/RESP3 reader (mirrors tests/pubsub.rs). --

#[derive(Debug, Clone, PartialEq, Eq)]
enum Resp {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Agg { is_push: bool, items: Vec<Resp> },
    Null,
}

async fn read_line(client: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
    loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            let line = buf[..pos].to_vec();
            buf.drain(..pos + 2);
            return line;
        }
        let mut chunk = [0u8; 1024];
        let n = client.read(&mut chunk).await.unwrap();
        assert!(n > 0, "connection closed mid-reply");
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn read_bulk_body(client: &mut TcpStream, buf: &mut Vec<u8>, n: usize) -> Vec<u8> {
    while buf.len() < n + 2 {
        let mut chunk = [0u8; 1024];
        let got = client.read(&mut chunk).await.unwrap();
        assert!(got > 0, "connection closed mid-bulk");
        buf.extend_from_slice(&chunk[..got]);
    }
    let body = buf[..n].to_vec();
    buf.drain(..n + 2);
    body
}

async fn read_agg(client: &mut TcpStream, buf: &mut Vec<u8>, rest: &[u8], is_push: bool) -> Resp {
    let len: i64 = std::str::from_utf8(rest).unwrap().parse().unwrap();
    if len < 0 {
        return Resp::Null;
    }
    let mut items = Vec::with_capacity(len as usize);
    for _ in 0..len {
        items.push(Box::pin(read_reply(client, buf)).await);
    }
    Resp::Agg { is_push, items }
}

async fn read_reply(client: &mut TcpStream, buf: &mut Vec<u8>) -> Resp {
    let line = read_line(client, buf).await;
    let (tag, rest) = line.split_first().unwrap();
    match tag {
        b'+' => Resp::Simple(rest.to_vec()),
        b'-' => Resp::Error(rest.to_vec()),
        b':' => Resp::Integer(std::str::from_utf8(rest).unwrap().parse().unwrap()),
        b'_' => Resp::Null,
        b'$' => {
            let len: i64 = std::str::from_utf8(rest).unwrap().parse().unwrap();
            if len < 0 {
                Resp::Bulk(None)
            } else {
                Resp::Bulk(Some(read_bulk_body(client, buf, len as usize).await))
            }
        }
        b'*' => read_agg(client, buf, rest, false).await,
        b'>' => read_agg(client, buf, rest, true).await,
        other => panic!("unexpected RESP tag {:?}", *other as char),
    }
}

async fn send_cmd(client: &mut TcpStream, parts: &[&[u8]]) {
    let mut frame = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        frame.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        frame.extend_from_slice(p);
        frame.extend_from_slice(b"\r\n");
    }
    client.write_all(&frame).await.unwrap();
}

async fn send_and_read(client: &mut TcpStream, buf: &mut Vec<u8>, parts: &[&[u8]]) -> Resp {
    send_cmd(client, parts).await;
    read_reply(client, buf).await
}

async fn read_with_timeout(client: &mut TcpStream, buf: &mut Vec<u8>, ms: u64) -> Option<Resp> {
    tokio::time::timeout(Duration::from_millis(ms), read_reply(client, buf))
        .await
        .ok()
}

/// Assert a `["message", channel, payload]` delivery (a SUBSCRIBE delivery).
fn assert_message(reply: &Resp, channel: &[u8], payload: &[u8]) {
    let Resp::Agg { items, .. } = reply else {
        panic!("delivery must be an aggregate, got {reply:?}");
    };
    assert_eq!(items.len(), 3, "message has 3 elements: {items:?}");
    assert_eq!(items[0], Resp::Bulk(Some(b"message".to_vec())));
    assert_eq!(items[1], Resp::Bulk(Some(channel.to_vec())));
    assert_eq!(items[2], Resp::Bulk(Some(payload.to_vec())));
}

/// Assert a `["pmessage", pattern, channel, payload]` delivery (a PSUBSCRIBE delivery).
fn assert_pmessage(reply: &Resp, pattern: &[u8], channel: &[u8], payload: &[u8]) {
    let Resp::Agg { items, .. } = reply else {
        panic!("pattern delivery must be an aggregate, got {reply:?}");
    };
    assert_eq!(items.len(), 4, "pmessage has 4 elements: {items:?}");
    assert_eq!(items[0], Resp::Bulk(Some(b"pmessage".to_vec())));
    assert_eq!(items[1], Resp::Bulk(Some(pattern.to_vec())));
    assert_eq!(items[2], Resp::Bulk(Some(channel.to_vec())));
    assert_eq!(items[3], Resp::Bulk(Some(payload.to_vec())));
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Issue `CONFIG SET notify-keyspace-events <flags>` on `client` and assert +OK.
async fn set_notify(client: &mut TcpStream, buf: &mut Vec<u8>, flags: &[u8]) {
    let r = send_and_read(
        client,
        buf,
        &[b"CONFIG", b"SET", b"notify-keyspace-events", flags],
    )
    .await;
    assert_eq!(
        r,
        Resp::Simple(b"OK".to_vec()),
        "CONFIG SET notify-keyspace-events {} must be +OK",
        String::from_utf8_lossy(flags)
    );
}

#[test]
fn config_set_get_round_trips_canonical_flag_string() {
    // CONFIG SET notify-keyspace-events KEA; CONFIG GET reports the canonical re-emit `AKE`
    // (A-alias collapse + channels last), the Redis canonical form. An invalid flag is rejected.
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let (server, port) = boot(2);
        let mut c = connect_retry(port).await;
        let mut cb = Vec::new();

        // Default: empty (disabled).
        let g = send_and_read(&mut c, &mut cb, &[b"CONFIG", b"GET", b"notify-keyspace-events"]).await;
        // CONFIG GET is a Map rendered as a flat array in RESP2: [name, value].
        let Resp::Agg { items, .. } = &g else {
            panic!("CONFIG GET must be an aggregate, got {g:?}");
        };
        assert_eq!(items[0], Resp::Bulk(Some(b"notify-keyspace-events".to_vec())));
        assert_eq!(items[1], Resp::Bulk(Some(b"".to_vec())), "default is empty/disabled");

        // SET KEA, GET reports the canonical `AKE`.
        set_notify(&mut c, &mut cb, b"KEA").await;
        let g = send_and_read(&mut c, &mut cb, &[b"CONFIG", b"GET", b"notify-keyspace-events"]).await;
        let Resp::Agg { items, .. } = &g else {
            panic!("CONFIG GET must be an aggregate, got {g:?}");
        };
        assert_eq!(items[1], Resp::Bulk(Some(b"AKE".to_vec())), "KEA renders canonically as AKE");

        // An invalid flag char is rejected (a CONFIG SET failed error), not silently accepted.
        let bad = send_and_read(
            &mut c,
            &mut cb,
            &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEQ"],
        )
        .await;
        assert!(
            matches!(&bad, Resp::Error(e) if String::from_utf8_lossy(e).contains("CONFIG SET failed")),
            "an invalid flag must be a CONFIG SET failed error, got {bad:?}"
        );

        // SET "" disables again, GET reports empty.
        set_notify(&mut c, &mut cb, b"").await;
        let g = send_and_read(&mut c, &mut cb, &[b"CONFIG", b"GET", b"notify-keyspace-events"]).await;
        let Resp::Agg { items, .. } = &g else {
            panic!("CONFIG GET must be an aggregate, got {g:?}");
        };
        assert_eq!(items[1], Resp::Bulk(Some(b"".to_vec())), "SET \"\" disables");

        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn keyevent_and_keyspace_for_set_del_expire_lpush() {
    // With KEA enabled: SUBSCRIBE __keyevent@0__:set then SET k v -> ["message", ch, "k"];
    // PSUBSCRIBE __keyspace@0__:* then SET k v -> a pmessage payload "set"; DEL -> "del";
    // EXPIRE -> "expire"; LPUSH -> "lpush".
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let (server, port) = boot(4);
        // The mutating connection enables notifications (runtime overlay is process-wide).
        let mut m = connect_retry(port).await;
        let mut mb = Vec::new();
        set_notify(&mut m, &mut mb, b"KEA").await;

        // A keyevent subscriber to `set`, and a keyspace pattern subscriber to every key.
        let mut ev = connect_retry(port).await;
        let mut evb = Vec::new();
        let _ = send_and_read(&mut ev, &mut evb, &[b"SUBSCRIBE", b"__keyevent@0__:set"]).await;

        let mut ks = connect_retry(port).await;
        let mut ksb = Vec::new();
        let _ = send_and_read(&mut ks, &mut ksb, &[b"PSUBSCRIBE", b"__keyspace@0__:*"]).await;

        // Let both subscriptions register on their home shards before the mutations fan out.
        tokio::time::sleep(Duration::from_millis(80)).await;

        // SET k v -> the keyevent subscriber gets the KEY as payload; the keyspace pattern
        // subscriber gets the EVENT NAME `set` as payload.
        let r = send_and_read(&mut m, &mut mb, &[b"SET", b"k", b"v"]).await;
        assert_eq!(r, Resp::Simple(b"OK".to_vec()));

        let ev_msg = read_with_timeout(&mut ev, &mut evb, 1000)
            .await
            .expect("keyevent subscriber must receive the set event");
        assert_message(&ev_msg, b"__keyevent@0__:set", b"k");

        let ks_msg = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("keyspace subscriber must receive the set event");
        assert_pmessage(&ks_msg, b"__keyspace@0__:*", b"__keyspace@0__:k", b"set");

        // DEL k -> keyspace pattern subscriber gets `del`.
        let r = send_and_read(&mut m, &mut mb, &[b"DEL", b"k"]).await;
        assert_eq!(r, Resp::Integer(1));
        let ks_msg = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("keyspace subscriber must receive the del event");
        assert_pmessage(&ks_msg, b"__keyspace@0__:*", b"__keyspace@0__:k", b"del");

        // SET e v then EXPIRE e 100 -> keyspace gets `set` then `expire`.
        let _ = send_and_read(&mut m, &mut mb, &[b"SET", b"e", b"v"]).await;
        let _ = read_with_timeout(&mut ks, &mut ksb, 1000).await; // drain the `set`
        let r = send_and_read(&mut m, &mut mb, &[b"EXPIRE", b"e", b"100"]).await;
        assert_eq!(r, Resp::Integer(1));
        let ks_msg = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("keyspace subscriber must receive the expire event");
        assert_pmessage(&ks_msg, b"__keyspace@0__:*", b"__keyspace@0__:e", b"expire");

        // LPUSH mylist a -> keyspace gets `lpush`.
        let r = send_and_read(&mut m, &mut mb, &[b"LPUSH", b"mylist", b"a"]).await;
        assert_eq!(r, Resp::Integer(1));
        let ks_msg = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("keyspace subscriber must receive the lpush event");
        assert_pmessage(
            &ks_msg,
            b"__keyspace@0__:*",
            b"__keyspace@0__:mylist",
            b"lpush",
        );

        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn ttl_expiry_fires_expired_event() {
    // A short PX TTL, then a lazy access after it passes, fires the `expired` event (class x).
    // We PSUBSCRIBE the keyspace pattern and observe the `set` then `expired` payloads.
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let (server, port) = boot(4);
        let mut m = connect_retry(port).await;
        let mut mb = Vec::new();
        set_notify(&mut m, &mut mb, b"KEA").await;

        let mut ks = connect_retry(port).await;
        let mut ksb = Vec::new();
        let _ = send_and_read(&mut ks, &mut ksb, &[b"PSUBSCRIBE", b"__keyspace@0__:*"]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        // SET with a 30ms TTL.
        let _ = send_and_read(&mut m, &mut mb, &[b"SET", b"t", b"v", b"PX", b"30"]).await;
        // Drain the `set` event.
        let set_ev = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("keyspace subscriber must receive the set event");
        assert_pmessage(&set_ev, b"__keyspace@0__:*", b"__keyspace@0__:t", b"set");

        // SET ... PX also fires the secondary `expire` event (the key was given a TTL), matching
        // Redis which fires both `set` and `expire` for a SET with an expiration option.
        let set_expire = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("SET PX must also fire the secondary expire event");
        assert_pmessage(
            &set_expire,
            b"__keyspace@0__:*",
            b"__keyspace@0__:t",
            b"expire",
        );

        // Let the TTL pass, then trigger a lazy access (a GET on the now-expired key reaps it).
        tokio::time::sleep(Duration::from_millis(60)).await;
        let g = send_and_read(&mut m, &mut mb, &[b"GET", b"t"]).await;
        assert_eq!(g, Resp::Bulk(None), "the key has expired (GET returns nil)");

        // The lazy reap fired the `expired` event.
        let exp = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("keyspace subscriber must receive the expired event");
        assert_pmessage(&exp, b"__keyspace@0__:*", b"__keyspace@0__:t", b"expired");

        server.shutdown_and_join().unwrap();
    });
}

/// Clients that listen to everything. With several shards, each of these has some of them.
async fn listeners(port: u16, shards: usize) -> Vec<Client> {
    let mut listeners = Vec::new();
    for _ in 0..2 * shards {
        let mut listener = Client::connect(port).await;
        listener.ask("PSUBSCRIBE __key*").await;
        listeners.push(listener);
    }
    listeners
}

/// Which key the next event is about. It comes to both channels.
async fn next_key(listener: &mut Client, event: &str) -> String {
    let of_event = "[$pmessage $__key* $__keyspace@0__:";
    let next = listener.reply().await;
    let key = next.strip_prefix(of_event);
    let key = key.and_then(|key| key.strip_suffix(&format!(" ${event}]")));
    let key = key.unwrap_or_else(|| panic!("{next}")).to_owned();
    let second = format!("[$pmessage $__key* $__keyevent@0__:{event} ${key}]");
    assert_eq!(listener.reply().await, second);
    key
}

/// It may have more to tell than anybody takes at once, and to clients of other shards than that of the keys.
#[test]
fn a_command_tells_of_all_its_keys() {
    for shards in [1, 2, 4] {
        run(async {
            let (_server, port) = boot(shards);
            let mut writer = Client::connect(port).await;
            writer.ask("CONFIG SET notify-keyspace-events KEA").await;
            let mut listeners = listeners(port, shards).await;

            let keys: Vec<String> = (0..3_000).map(|n| format!("k{n:04}")).collect();
            let set = format!("MSET {}", keys.join(" v ") + " v");
            let del = format!("DEL {}", keys.join(" "));
            writer.ask_well(&set).await;
            writer.ask_well(&del).await;
            writer.transaction(&[&set, &del]).await;
            for listener in &mut listeners {
                for event in ["set", "del", "set", "del"] {
                    let mut told = Vec::new();
                    for _ in &keys {
                        told.push(next_key(listener, event).await);
                    }
                    if shards > 1 {
                        // They do their parts at the same time.
                        told.sort();
                    }
                    assert!(told == keys, "{shards} shards, {event}: {told:?}");
                }
            }
        });
    }
}

/// If something has happened before something else, everybody hears it in this order, wherever it was.
#[test]
fn events_and_messages_come_in_order() {
    run(async {
        let (_server, port) = boot(4);
        let keys = keys_of_each_shard(4, 1);
        let mut clients = Vec::new();
        for _ in 0..8 {
            clients.push(Client::connect(port).await);
        }
        let on = "CONFIG SET notify-keyspace-events KEA";
        clients[0].ask_well(on).await;
        let mut listeners = Vec::new();
        for _ in 0..8 {
            let mut listener = Client::connect(port).await;
            listener.ask("SUBSCRIBE __keyevent@0__:set").await;
            listener.ask("SUBSCRIBE __keyevent@0__:rename_from").await;
            listener.ask("SUBSCRIBE __keyevent@0__:rename_to").await;
            listener.ask("SUBSCRIBE news").await;
            listeners.push(listener);
        }
        // Each command is sent when the one before has its reply, and by another client.
        for round in 0..200 {
            let (from, to) = (&keys[round % 4], &keys[(round / 4 + 1 + round) % 4]);
            let commands = [
                format!("SET {from} {round}"),
                format!("PUBLISH news {round}"),
                format!("RENAME {from} {to}"),
                format!("SET {from} 1"),
            ];
            for (n, command) in commands.iter().enumerate() {
                clients[(round + 3 * n) % 8].ask_well(command).await;
            }
            let renamed = from != to;
            for listener in &mut listeners {
                let mut expected = vec![
                    format!("[$message $__keyevent@0__:set ${from}]"),
                    format!("[$message $news ${round}]"),
                ];
                if renamed {
                    expected.push(format!("[$message $__keyevent@0__:rename_from ${from}]"));
                    expected.push(format!("[$message $__keyevent@0__:rename_to ${to}]"));
                }
                expected.push(format!("[$message $__keyevent@0__:set ${from}]"));
                for message in expected {
                    assert_eq!(listener.reply().await, message, "{commands:?}");
                }
            }
        }
    });
}

/// The same for a command that keeps all shards busy, and a message right behind it.
#[test]
fn a_message_comes_after_all_that_was_done_before_it() {
    run(async {
        let (_server, port) = boot(4);
        let mut writer = Client::connect(port).await;
        writer.ask("CONFIG SET notify-keyspace-events KEA").await;
        let mut listeners = Vec::new();
        for _ in 0..8 {
            let mut listener = Client::connect(port).await;
            listener.ask("SUBSCRIBE __keyevent@0__:set").await;
            listener.ask("SUBSCRIBE news").await;
            listeners.push(listener);
        }

        let keys: Vec<String> = (0..400).map(|n| format!("k{n:03}")).collect();
        let set = format!("MSET {}", keys.join(" v ") + " v");
        for round in 0..50 {
            writer.send([&set, &format!("PUBLISH news {round}")]).await;
            assert_eq!(writer.reply().await, "+OK");
            assert_eq!(writer.reply().await, ":8");
            for listener in &mut listeners {
                for n in 0..keys.len() {
                    let next = listener.reply().await;
                    assert!(next.contains("event@0__:set"), "{round}, {n}: {next}");
                }
                let news = format!("[$message $news ${round}]");
                assert_eq!(listener.reply().await, news);
            }
        }
    });
}

/// As in Redis: first the reply, then what the command has done, then the reply to the next one. It does not matter which
/// shard has the key.
#[test]
fn a_client_hears_of_its_own_commands_between_the_replies() {
    run(async {
        let (_server, port) = boot(4);
        let keys = keys_of_each_shard(4, 1);
        for _ in 0..4 {
            let mut client = Client::connect(port).await;
            client.ask("CONFIG SET notify-keyspace-events KEA").await;
            client.ask("HELLO 3").await;
            client.ask("SUBSCRIBE __keyevent@0__:set").await;
            for key in &keys {
                let set = format!("SET {key} 1");
                client.send([set.as_str(), "PING", "GET none", &set]).await;
                let event = format!("[> $message $__keyevent@0__:set ${key}]");
                for expected in ["+OK", &event, "+PONG", "_", "+OK", &event] {
                    assert_eq!(client.reply().await, expected);
                }
            }
        }
    });
}

/// Shards that tell each other of thousands of things at the same time do not wait for each other, and nothing is lost.
#[test]
fn everybody_tells_everybody_at_the_same_time() {
    run(async {
        let (_server, port) = boot(4);
        let mut writers = Vec::new();
        for _ in 0..8 {
            writers.push(Client::connect(port).await);
        }
        let on = "CONFIG SET notify-keyspace-events KEA";
        writers[0].ask_well(on).await;
        let mut listeners = listeners(port, 4).await;
        for (n, writer) in writers.iter_mut().enumerate() {
            let keys: Vec<String> = (0..500).map(|key| format!("{n}:{key}")).collect();
            let set = format!("MSET {}", keys.join(" v ") + " v");
            let del = format!("DEL {}", keys.join(" "));
            writer.send([&set, &del, &set]).await;
        }
        for writer in &mut writers {
            for reply in ["+OK", ":500", "+OK"] {
                assert_eq!(writer.reply().await, reply);
            }
        }
        for listener in &mut listeners {
            let mut events: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for _ in 0..8 * 500 * 3 * 2 {
                let next = listener.reply().await;
                let words: Vec<&str> = next.trim_end_matches(']').split(" $").collect();
                if let Some(key) = words[2].strip_prefix("__keyspace@0__:") {
                    let event = words[3].to_owned();
                    events.entry(key.to_owned()).or_default().push(event);
                }
            }
            assert_eq!(events.len(), 8 * 500);
            for (key, events) in events {
                assert_eq!(events, ["set", "del", "set"], "{key}");
            }
        }
    });
}

#[test]
fn an_idle_server_tells_which_keys_have_expired() {
    // Nobody asks for these keys, and no other command comes after them either. The events are only
    // switched on when all the keys are there, so no shard has heard of that from a command.
    for shards in [1, 4] {
        let runtime = rt();
        let local = tokio::task::LocalSet::new();
        local.block_on(&runtime, async {
            let (server, port) = boot(shards);
            let mut m = connect_retry(port).await;
            let mut mb = Vec::new();
            let mut ev = connect_retry(port).await;
            let mut evb = Vec::new();
            let channel = b"__keyevent@0__:expired";
            let _ = send_and_read(&mut ev, &mut evb, &[b"SUBSCRIBE", channel]).await;

            let mut waiting: Vec<Vec<u8>> = (0..20).map(|i| format!("k{i}").into()).collect();
            for key in &waiting {
                let set: [&[u8]; 5] = [b"SET", key, b"v", b"PX", b"1500"];
                let ok = send_and_read(&mut m, &mut mb, &set).await;
                assert_eq!(ok, Resp::Simple(b"OK".to_vec()));
            }
            set_notify(&mut m, &mut mb, b"Ex").await;
            while !waiting.is_empty() {
                let event = read_with_timeout(&mut ev, &mut evb, 10_000).await;
                let event = event.unwrap_or_else(|| panic!("nothing about {waiting:?}"));
                let Resp::Agg { items, .. } = &event else {
                    panic!("{event:?}");
                };
                let is_it = |key: &Vec<u8>| items.last() == Some(&Resp::Bulk(Some(key.clone())));
                let at = waiting.iter().position(is_it).expect("each key once");
                assert_message(&event, channel, &waiting.swap_remove(at));
            }
            // The server waits for its clients before it stops.
            drop((m, ev));
            server.shutdown_and_join().unwrap();
        });
    }
}

#[test]
fn class_filtering_keyspace_string_only() {
    // With only `K$` (keyspace channel + STRING class): a SET fires a keyspace event but a LIST
    // op (LPUSH) fires NOTHING (the list class `l` is not selected). is_enabled() requires K + a
    // class, so K$ is active for strings only.
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let (server, port) = boot(4);
        let mut m = connect_retry(port).await;
        let mut mb = Vec::new();
        set_notify(&mut m, &mut mb, b"K$").await;

        let mut ks = connect_retry(port).await;
        let mut ksb = Vec::new();
        let _ = send_and_read(&mut ks, &mut ksb, &[b"PSUBSCRIBE", b"__keyspace@0__:*"]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        // A string SET fires a keyspace event.
        let _ = send_and_read(&mut m, &mut mb, &[b"SET", b"s", b"v"]).await;
        let ev = read_with_timeout(&mut ks, &mut ksb, 1000)
            .await
            .expect("a string SET must fire a keyspace event under K$");
        assert_pmessage(&ev, b"__keyspace@0__:*", b"__keyspace@0__:s", b"set");

        // A LIST LPUSH fires NOTHING (the list class is not selected). No frame within the window.
        let _ = send_and_read(&mut m, &mut mb, &[b"LPUSH", b"l", b"a"]).await;
        let none = read_with_timeout(&mut ks, &mut ksb, 300).await;
        assert!(
            none.is_none(),
            "a list op must NOT fire a keyspace event under K$ (string class only), got {none:?}"
        );

        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn class_filtering_keyevent_list_only() {
    // With `Elg` (keyevent channel + list + generic, NO keyspace `K`): a LIST op fires a KEYEVENT
    // (the `E` channel) but NO keyspace (`K`) channel message. We subscribe the keyevent channel
    // for `lpush` and a keyspace pattern, and assert only the keyevent arrives.
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let (server, port) = boot(4);
        let mut m = connect_retry(port).await;
        let mut mb = Vec::new();
        set_notify(&mut m, &mut mb, b"Elg").await;

        let mut ev = connect_retry(port).await;
        let mut evb = Vec::new();
        let _ = send_and_read(&mut ev, &mut evb, &[b"SUBSCRIBE", b"__keyevent@0__:lpush"]).await;

        let mut ks = connect_retry(port).await;
        let mut ksb = Vec::new();
        let _ = send_and_read(&mut ks, &mut ksb, &[b"PSUBSCRIBE", b"__keyspace@0__:*"]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        // LPUSH fires the keyevent (list class selected).
        let _ = send_and_read(&mut m, &mut mb, &[b"LPUSH", b"l", b"a"]).await;
        let ev_msg = read_with_timeout(&mut ev, &mut evb, 1000)
            .await
            .expect("a list op must fire a keyevent under Elg");
        assert_message(&ev_msg, b"__keyevent@0__:lpush", b"l");

        // The keyspace pattern subscriber gets NOTHING (no `K` channel selected under Elg).
        let none = read_with_timeout(&mut ks, &mut ksb, 300).await;
        assert!(
            none.is_none(),
            "no keyspace (K) message must arrive under Elg (E channel only), got {none:?}"
        );

        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn default_off_fires_nothing() {
    // The DEFAULT (notify-keyspace-events empty): a SET / DEL / LPUSH delivers NOTHING to a
    // __keyspace@ PSUBSCRIBE, pinning the byte-identical-when-disabled posture.
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let (server, port) = boot(4);
        // NOTE: no CONFIG SET notify-keyspace-events -> it stays empty (disabled).
        let mut m = connect_retry(port).await;
        let mut mb = Vec::new();

        let mut ks = connect_retry(port).await;
        let mut ksb = Vec::new();
        let _ = send_and_read(&mut ks, &mut ksb, &[b"PSUBSCRIBE", b"__keyspace@0__:*"]).await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        // A flurry of mutations: NONE fires a notification (disabled default).
        let _ = send_and_read(&mut m, &mut mb, &[b"SET", b"k", b"v"]).await;
        let _ = send_and_read(&mut m, &mut mb, &[b"LPUSH", b"l", b"a"]).await;
        let _ = send_and_read(&mut m, &mut mb, &[b"DEL", b"k"]).await;
        let none = read_with_timeout(&mut ks, &mut ksb, 400).await;
        assert!(
            none.is_none(),
            "with notifications DISABLED (default), no keyspace event may arrive, got {none:?}"
        );

        server.shutdown_and_join().unwrap();
    });
}

#[test]
fn a_blocking_pop_tells_what_it_has_taken() {
    common::run(async {
        for shards in [1, 4] {
            let (server, port) = common::boot(shards);
            let keys = keys_of_each_shard(shards, 1);
            let push = keys.iter().map(|key| format!("RPUSH {key} job"));
            let push: Vec<String> = push.collect();
            let pop = format!("BLPOP {} 0", keys.join(" "));
            let mut other = Client::connect(port).await;
            let mut subscriber = Client::connect(port).await;
            subscriber.ask("SUBSCRIBE __keyevent@0__:lpop").await;
            for round in 0..4 * shards {
                let mut client = Client::connect(port).await;
                if round % 2 == 0 {
                    // The jobs are there already. The shard of this client has not run any other command
                    // since the events were switched on.
                    other.transaction(&push).await;
                    other.ask("CONFIG SET notify-keyspace-events El").await;
                    client.send([&pop]).await;
                } else {
                    // They come later.
                    other.ask("CONFIG SET notify-keyspace-events El").await;
                    client.send([&pop]).await;
                    while !other
                        .ask("INFO clients")
                        .await
                        .contains("blocked_clients:1")
                    {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    other.transaction(&push).await;
                }
                let popped = client.reply().await;
                let key = keys.iter().find(|key| popped == format!("[${key} $job]"));
                let key = key.unwrap_or_else(|| panic!("{popped}"));
                assert_eq!(
                    subscriber.reply().await,
                    format!("[$message $__keyevent@0__:lpop ${key}]"),
                    "round {round}, {shards} shards"
                );
                // Off.
                other.ask("CONFIG SET notify-keyspace-events ").await;
                other.ask("FLUSHALL").await;
            }
            drop((other, subscriber));
            server.shutdown_and_join().unwrap();
        }
    });
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! BLOCKING command acceptance tests (PROD-9): BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BLMPOP/BZPOPMIN/
//! BZPOPMAX/BZMPOP/WAIT over REAL sockets against the REAL `run_server` (the actual SO_REUSEPORT
//! thread-per-core topology + cross-shard coordinator).
//!
//! These exercise the whole PROD-9 path end to end: the serve-layer blocking interception, the
//! non-blocking FAST path (data present), the PARK on an empty key, who is served by a push (whoever
//! has waited longest), the runtime-timer-seam timeout (nil-array reply), the in-MULTI no-block
//! behavior, a parked connection that closes, and WAIT on a single node.
//!
//! They run with `shards == 1`. `waiting_clients.rs` has clients and keys on several shards.

use ironcache::test_support::{run_server_for_test, run_server_with_query_buffer_limit_for_test};
use std::io::{Read, Write};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    blpop_on_a_non_empty_list_returns_immediately,
    blpop_parks_then_wakes_on_a_push_from_another_connection,
    blpop_timeout_returns_nil_array,
    fifo_fairness_first_blocker_wins_the_single_push,
    every_element_of_one_push_goes_to_a_waiting_client,
    a_client_that_keeps_talking_does_not_jump_the_queue,
    a_list_that_a_move_or_a_rename_fills_wakes_its_waiting_client,
    a_client_that_does_not_read_its_element_holds_nobody_up,
    a_waiting_client_that_sends_without_pause_is_served,
    a_client_that_waits_for_two_lists_does_not_jump_the_queue_of_either,
    blmove_parks_then_moves_on_a_push,
    bzpopmin_parks_then_wakes_on_a_zadd,
    bzpopmin_timeout_returns_nil_array,
    wait_zero_returns_immediately,
    wait_for_replicas_times_out_to_the_current_count,
    a_command_that_waited_is_answered_exactly_once,
    commands_that_arrive_during_a_wait_run_after_it,
    a_waiting_client_cannot_make_the_server_buffer_without_limit,
    blpop_inside_multi_does_not_block,
    a_closed_parked_connection_deregisters_cleanly,
    pipelined_set_then_blpop_does_not_hang_under_concurrent_push,
    multi_key_blpop_serves_the_named_non_empty_key,
    multi_key_blpop_parks_then_wakes_on_the_second_key,
    client_kill_unblocks_a_forever_parked_blocker,
    blocking_parse_errors_are_immediate,
);

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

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

// ---------------------------------------------------------------------------
// A minimal RESP2 reader (the blocking replies are all RESP2 arrays/bulks/integers/nil).
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Resp {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Resp>>),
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
        b'*' => {
            let len: i64 = std::str::from_utf8(rest).unwrap().parse().unwrap();
            if len < 0 {
                return Resp::Array(None);
            }
            let mut items = Vec::with_capacity(len as usize);
            for _ in 0..len {
                items.push(Box::pin(read_reply(client, buf)).await);
            }
            Resp::Array(Some(items))
        }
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

/// Read with a timeout, returning None on timeout (used to assert "still parked, no reply yet").
async fn read_with_timeout(client: &mut TcpStream, buf: &mut Vec<u8>, ms: u64) -> Option<Resp> {
    tokio::time::timeout(Duration::from_millis(ms), read_reply(client, buf))
        .await
        .ok()
}

fn bulk(s: &[u8]) -> Resp {
    Resp::Bulk(Some(s.to_vec()))
}

/// A current-thread tokio runtime (the test client runs here; the server runs on its OWN
/// thread-per-core OS threads spawned by `run_server_for_test`, so a single-threaded client
/// runtime + a `LocalSet` is sufficient -- the same harness pattern the pub/sub tests use).
fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Run an async test body on a current-thread runtime + LocalSet (the pub/sub harness pattern).
fn run<F: std::future::Future<Output = ()>>(body: impl FnOnce() -> F) {
    let runtime = rt();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, body());
}

// ===========================================================================
// FAST PATH: a blocking pop on a NON-empty key returns immediately (no park).
// ===========================================================================

#[test]
fn blpop_on_a_non_empty_list_returns_immediately() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        assert_eq!(
            send_and_read(&mut c, &mut buf, &[b"RPUSH", b"k", b"a", b"b"]).await,
            Resp::Integer(2)
        );
        // BLPOP with a non-empty list: immediate [key, element].
        let r = send_and_read(&mut c, &mut buf, &[b"BLPOP", b"k", b"0"]).await;
        assert_eq!(r, Resp::Array(Some(vec![bulk(b"k"), bulk(b"a")])));
    });
}

// ===========================================================================
// PARK + WAKE: a blocking pop on an EMPTY key PARKS, then returns when ANOTHER
// connection pushes (two connections, over real sockets).
// ===========================================================================

#[test]
fn blpop_parks_then_wakes_on_a_push_from_another_connection() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut blocker = connect_retry(port).await;
        let mut bbuf = Vec::new();
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        // The blocker issues BLPOP on an empty key: it PARKS (no reply within a short window).
        send_cmd(&mut blocker, &[b"BLPOP", b"q", b"0"]).await;
        assert!(
            read_with_timeout(&mut blocker, &mut bbuf, 200)
                .await
                .is_none(),
            "BLPOP on an empty key must PARK (no immediate reply)"
        );

        // The pusher LPUSHes: the parked BLPOP wakes and returns [key, element].
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"q", b"hello"]).await,
            Resp::Integer(1)
        );
        let r = read_with_timeout(&mut blocker, &mut bbuf, 2000)
            .await
            .expect("the parked BLPOP must wake after the push");
        assert_eq!(r, Resp::Array(Some(vec![bulk(b"q"), bulk(b"hello")])));
    });
}

// ===========================================================================
// TIMEOUT: a blocking pop on an empty key returns the NIL-ARRAY after ~the timeout.
// ===========================================================================

#[test]
fn blpop_timeout_returns_nil_array() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        // BLPOP with a 0.3s timeout on an empty key. First prove it PARKS: a read with a SHORT
        // (100ms) deadline finds no reply yet (the command is blocking, not immediate).
        send_cmd(&mut c, &[b"BLPOP", b"none", b"0.3"]).await;
        assert!(
            read_with_timeout(&mut c, &mut buf, 100).await.is_none(),
            "the reply must come only after ~the timeout, not immediately"
        );
        // Then the nil-array arrives once the timeout elapses (a generous read deadline).
        let r = read_with_timeout(&mut c, &mut buf, 2000)
            .await
            .expect("the nil-array must arrive after the timeout");
        assert_eq!(r, Resp::Array(None), "timeout -> the nil array");
    });
}

// ===========================================================================
// FIFO FAIRNESS: two blockers on one key, one push -> the FIRST blocker wins.
// ===========================================================================

#[test]
fn fifo_fairness_first_blocker_wins_the_single_push() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut b1 = connect_retry(port).await;
        let mut b1buf = Vec::new();
        let mut b2 = connect_retry(port).await;
        let mut b2buf = Vec::new();
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        // b1 parks first.
        send_cmd(&mut b1, &[b"BLPOP", b"fair", b"0"]).await;
        assert!(read_with_timeout(&mut b1, &mut b1buf, 100).await.is_none());
        // b2 parks second (a short gap so the arrival order is deterministic).
        tokio::time::sleep(Duration::from_millis(50)).await;
        send_cmd(&mut b2, &[b"BLPOP", b"fair", b"0"]).await;
        assert!(read_with_timeout(&mut b2, &mut b2buf, 100).await.is_none());

        // ONE push: the LONGEST-waiting blocker (b1) wins; b2 stays parked.
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"fair", b"x"]).await,
            Resp::Integer(1)
        );
        let r1 = read_with_timeout(&mut b1, &mut b1buf, 2000)
            .await
            .expect("b1 (longest-waiting) must win the single push");
        assert_eq!(r1, Resp::Array(Some(vec![bulk(b"fair"), bulk(b"x")])));
        // b2 is still parked (only one element was pushed).
        assert!(
            read_with_timeout(&mut b2, &mut b2buf, 200).await.is_none(),
            "b2 must stay parked: only one element was pushed and b1 took it"
        );
    });
}

// ===========================================================================
// SEVERAL WAITING CLIENTS: every element finds one, in the order they came.
// ===========================================================================

/// Return once `count` clients are waiting in a blocking command.
async fn until_waiting(client: &mut TcpStream, buf: &mut Vec<u8>, count: usize) {
    let wanted = format!("blocked_clients:{count}\r\n");
    for _ in 0..1000 {
        let info = send_and_read(client, buf, &[b"INFO", b"clients"]).await;
        let Resp::Bulk(Some(info)) = info else {
            panic!("INFO said {info:?}");
        };
        if String::from_utf8_lossy(&info).contains(&wanted) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("never saw {count} waiting clients");
}

#[test]
fn every_element_of_one_push_goes_to_a_waiting_client() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();
        let mut workers = Vec::new();
        for waiting in 1..=3 {
            let mut worker = connect_retry(port).await;
            send_cmd(&mut worker, &[b"BLPOP", b"jobs", b"0"]).await;
            until_waiting(&mut pusher, &mut pbuf, waiting).await;
            workers.push(worker);
        }
        send_and_read(
            &mut pusher,
            &mut pbuf,
            &[b"RPUSH", b"jobs", b"1", b"2", b"3"],
        )
        .await;
        for (worker, job) in workers.iter_mut().zip([b"1", b"2", b"3"]) {
            assert_eq!(
                read_with_timeout(worker, &mut Vec::new(), 2000).await,
                Some(Resp::Array(Some(vec![bulk(b"jobs"), bulk(job)])))
            );
        }
    });
}

#[test]
fn a_client_that_keeps_talking_does_not_jump_the_queue() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();
        for round in 0..20 {
            let mut first = connect_retry(port).await;
            send_cmd(&mut first, &[b"BLPOP", b"q", b"0"]).await;
            until_waiting(&mut pusher, &mut pbuf, 1).await;
            let mut second = connect_retry(port).await;
            send_cmd(&mut second, &[b"BLPOP", b"q", b"0"]).await;
            until_waiting(&mut pusher, &mut pbuf, 2).await;

            // The second client sends something just after the element arrives, before the server has
            // got round to the first one.
            tokio::join!(
                send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"q", b"v"]),
                send_cmd(&mut second, &[b"PING"])
            );
            assert_eq!(
                read_with_timeout(&mut first, &mut Vec::new(), 2000).await,
                Some(Resp::Array(Some(vec![bulk(b"q"), bulk(b"v")]))),
                "round {round}: the client that waited longer must get the element"
            );
            drop((first, second));
            until_waiting(&mut pusher, &mut pbuf, 0).await;
        }
    });
}

#[test]
fn a_list_that_a_move_or_a_rename_fills_wakes_its_waiting_client() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        // A client waits for `b`, which another one fills from `a` as soon as there is something in it.
        let mut last = connect_retry(port).await;
        send_cmd(&mut last, &[b"BLPOP", b"b", b"0"]).await;
        let mut mover = connect_retry(port).await;
        send_cmd(&mut mover, &[b"BLMOVE", b"a", b"b", b"LEFT", b"LEFT", b"0"]).await;
        until_waiting(&mut pusher, &mut pbuf, 2).await;
        send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"a", b"v"]).await;
        assert_eq!(
            read_with_timeout(&mut mover, &mut Vec::new(), 2000).await,
            Some(bulk(b"v"))
        );
        let popped = Some(Resp::Array(Some(vec![bulk(b"b"), bulk(b"v")])));
        let mut buf = Vec::new();
        assert_eq!(read_with_timeout(&mut last, &mut buf, 2000).await, popped);

        // The same when the element is already there, so that nobody but the last client has to wait.
        for command in [
            &[b"RENAME".as_slice(), b"a", b"b"][..],
            &[b"RENAMENX", b"a", b"b"],
            &[b"BLMOVE", b"a", b"b", b"LEFT", b"LEFT", b"0"],
            &[b"BRPOPLPUSH", b"a", b"b", b"0"],
        ] {
            send_cmd(&mut last, &[b"BLPOP", b"b", b"0"]).await;
            until_waiting(&mut pusher, &mut pbuf, 1).await;
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"a", b"v"]).await;
            send_and_read(&mut pusher, &mut pbuf, command).await;
            assert_eq!(
                read_with_timeout(&mut last, &mut buf, 2000).await,
                popped,
                "after {}",
                String::from_utf8_lossy(command[0])
            );
        }
    });
}

#[test]
fn a_client_that_does_not_read_its_element_holds_nobody_up() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();
        // The first client gets more than the sockets take, and never reads any of it.
        let mut first = connect_retry(port).await;
        let sixteen = &[
            b"BLMPOP".as_slice(),
            b"0",
            b"1",
            b"q",
            b"LEFT",
            b"COUNT",
            b"16",
        ];
        send_cmd(&mut first, sixteen).await;
        until_waiting(&mut pusher, &mut pbuf, 1).await;
        let mut second = connect_retry(port).await;
        send_cmd(&mut second, &[b"BLPOP", b"q", b"0"]).await;
        until_waiting(&mut pusher, &mut pbuf, 2).await;

        let megabyte = vec![b'x'; 1 << 20];
        for _ in 0..16 {
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"ready", &megabyte]).await;
        }
        send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"ready", b"v"]).await;
        send_and_read(&mut pusher, &mut pbuf, &[b"RENAME", b"ready", b"q"]).await;
        assert_eq!(
            read_with_timeout(&mut second, &mut Vec::new(), 2000).await,
            Some(Resp::Array(Some(vec![bulk(b"q"), bulk(b"v")])))
        );
    });
}

#[test]
fn a_waiting_client_that_sends_without_pause_is_served() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();
        let mut client = connect_retry(port).await;
        send_cmd(&mut client, &[b"BLPOP", b"q", b"0"]).await;
        until_waiting(&mut pusher, &mut pbuf, 1).await;

        // From a thread of its own, so that the server always finds something to read.
        let mut client = client.into_std().unwrap();
        client.set_nonblocking(false).unwrap();
        let mut sender = client.try_clone().unwrap();
        let sending = std::thread::spawn(move || {
            let value = "x".repeat(60_000);
            let commands = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$60000\r\n{value}\r\n").repeat(4);
            while sender.write_all(commands.as_bytes()).is_ok() {}
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"q", b"v"]).await;

        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let expected = b"*2\r\n$1\r\nq\r\n$1\r\nv\r\n";
        let mut reply = [0; 18];
        client
            .read_exact(&mut reply)
            .expect("served while it is still sending");
        assert_eq!(&reply, expected);
        client.shutdown(std::net::Shutdown::Both).unwrap();
        sending.join().unwrap();
    });
}

#[test]
fn a_client_that_waits_for_two_lists_does_not_jump_the_queue_of_either() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();
        let mut clients = Vec::new();
        for (waiting, command) in [
            &[b"BLPOP".as_slice(), b"other", b"q", b"0"][..],
            &[b"BLPOP", b"q", b"0"],
            &[b"BLPOP", b"other", b"q", b"0"],
        ]
        .into_iter()
        .enumerate()
        {
            let mut client = connect_retry(port).await;
            send_cmd(&mut client, command).await;
            until_waiting(&mut pusher, &mut pbuf, waiting + 1).await;
            clients.push(client);
        }
        // The first client is served and makes room in both lines. The third one is now first for
        // `other`, but `2` belongs to the second one, which has waited for `q` longer.
        send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"q", b"1", b"2"]).await;
        for (client, element) in clients.iter_mut().zip([b"1", b"2"]) {
            assert_eq!(
                read_with_timeout(client, &mut Vec::new(), 2000).await,
                Some(Resp::Array(Some(vec![bulk(b"q"), bulk(element)])))
            );
        }
        // And the third one is next in both.
        send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"q", b"3"]).await;
        assert_eq!(
            read_with_timeout(&mut clients[2], &mut Vec::new(), 2000).await,
            Some(Resp::Array(Some(vec![bulk(b"q"), bulk(b"3")])))
        );
    });
}

// ===========================================================================
// BLMOVE blocking: parks on an empty src, wakes on a push, moves the element.
// ===========================================================================

#[test]
fn blmove_parks_then_moves_on_a_push() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut blocker = connect_retry(port).await;
        let mut bbuf = Vec::new();
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        send_cmd(
            &mut blocker,
            &[b"BLMOVE", b"src", b"dst", b"LEFT", b"RIGHT", b"0"],
        )
        .await;
        assert!(
            read_with_timeout(&mut blocker, &mut bbuf, 200)
                .await
                .is_none()
        );

        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"src", b"v"]).await,
            Resp::Integer(1)
        );
        let r = read_with_timeout(&mut blocker, &mut bbuf, 2000)
            .await
            .expect("BLMOVE must wake and move the element");
        assert_eq!(r, bulk(b"v"));
        // dst now holds the moved element.
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"LRANGE", b"dst", b"0", b"-1"]).await,
            Resp::Array(Some(vec![bulk(b"v")]))
        );
    });
}

// ===========================================================================
// BZPOPMIN blocking + timeout.
// ===========================================================================

#[test]
fn bzpopmin_parks_then_wakes_on_a_zadd() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut blocker = connect_retry(port).await;
        let mut bbuf = Vec::new();
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        send_cmd(&mut blocker, &[b"BZPOPMIN", b"z", b"0"]).await;
        assert!(
            read_with_timeout(&mut blocker, &mut bbuf, 200)
                .await
                .is_none()
        );

        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"ZADD", b"z", b"5", b"m"]).await,
            Resp::Integer(1)
        );
        let r = read_with_timeout(&mut blocker, &mut bbuf, 2000)
            .await
            .expect("BZPOPMIN must wake on the ZADD");
        // [key, member, score]; the score is a RESP2 bulk "5".
        assert_eq!(
            r,
            Resp::Array(Some(vec![bulk(b"z"), bulk(b"m"), bulk(b"5")]))
        );
    });
}

#[test]
fn bzpopmin_timeout_returns_nil_array() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        let r = send_and_read(&mut c, &mut buf, &[b"BZPOPMIN", b"empty", b"0.2"]).await;
        assert_eq!(r, Resp::Array(None));
    });
}

// ===========================================================================
// WAIT 0 0 returns immediately with the current replica count (0 on a single node).
// ===========================================================================

#[test]
fn wait_zero_returns_immediately() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        send_cmd(&mut c, &[b"WAIT", b"0", b"0"]).await;
        // WAIT 0 must NOT block: the reply arrives within a short window (a block would time out).
        let r = read_with_timeout(&mut c, &mut buf, 500)
            .await
            .expect("WAIT 0 0 must return immediately, not block");
        assert_eq!(r, Resp::Integer(0), "WAIT 0 0 -> 0 replicas");
    });
}

#[test]
fn wait_for_replicas_times_out_to_the_current_count() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        // No replicas exist, so WAIT 1 BLOCKS until the timeout. First prove it parks (a short read
        // finds no reply), then the count (0) arrives after the 300ms timeout.
        send_cmd(&mut c, &[b"WAIT", b"1", b"300"]).await;
        assert!(
            read_with_timeout(&mut c, &mut buf, 100).await.is_none(),
            "WAIT N>0 with no replicas must block until the timeout"
        );
        let r = read_with_timeout(&mut c, &mut buf, 2000)
            .await
            .expect("WAIT must return the count after the timeout");
        assert_eq!(r, Resp::Integer(0));
    });
}

// ===========================================================================
// AFTER THE REPLY: a command that had to wait is answered exactly once, and the
// connection goes on as usual. One extra reply would shift every later answer by
// one, so the client would take each reply for the wrong command.
// ===========================================================================

/// Assert that the next thing `client` gets is the answer to a `PING` sent now.
async fn assert_next_reply_is_pong(client: &mut TcpStream, buf: &mut Vec<u8>, after: &str) {
    send_cmd(client, &[b"PING", b"still in step"]).await;
    assert_eq!(
        read_with_timeout(client, buf, 2000).await,
        Some(bulk(b"still in step")),
        "the reply after {after} must belong to the next command"
    );
}

#[test]
fn a_command_that_waited_is_answered_exactly_once() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();

        // Every kind of blocking command, waiting until its time is up.
        let timing_out: &[(&[&[u8]], Resp)] = &[
            (&[b"BLPOP", b"none", b"0.05"], Resp::Array(None)),
            (&[b"BRPOP", b"none", b"0.05"], Resp::Array(None)),
            (
                &[b"BLMOVE", b"none", b"dst", b"LEFT", b"LEFT", b"0.05"],
                Resp::Array(None),
            ),
            (
                &[b"BLMPOP", b"0.05", b"1", b"none", b"LEFT"],
                Resp::Array(None),
            ),
            (&[b"BZPOPMIN", b"none", b"0.05"], Resp::Array(None)),
            (
                &[b"BZMPOP", b"0.05", b"1", b"none", b"MIN"],
                Resp::Array(None),
            ),
            (&[b"WAIT", b"1", b"50"], Resp::Integer(0)),
        ];
        for (command, expected) in timing_out {
            let name = String::from_utf8_lossy(command[0]).into_owned();
            send_cmd(&mut c, command).await;
            assert_eq!(
                read_with_timeout(&mut c, &mut buf, 2000).await.as_ref(),
                Some(expected),
                "{name} that ran out of time"
            );
            assert_next_reply_is_pong(&mut c, &mut buf, &name).await;
        }

        // And one that waited and then got its element.
        send_cmd(&mut c, &[b"BLPOP", b"q", b"0"]).await;
        assert!(read_with_timeout(&mut c, &mut buf, 100).await.is_none());
        let mut pusher = connect_retry(port).await;
        send_and_read(&mut pusher, &mut Vec::new(), &[b"RPUSH", b"q", b"v"]).await;
        assert_eq!(
            read_with_timeout(&mut c, &mut buf, 2000).await,
            Some(Resp::Array(Some(vec![bulk(b"q"), bulk(b"v")])))
        );
        assert_next_reply_is_pong(&mut c, &mut buf, "BLPOP that got its element").await;
    });
}

#[test]
fn commands_that_arrive_during_a_wait_run_after_it() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        for (command, expected) in [
            (&[b"WAIT".as_slice(), b"1", b"300"][..], Resp::Integer(0)),
            (
                &[b"BLPOP".as_slice(), b"none", b"0.3"][..],
                Resp::Array(None),
            ),
        ] {
            let name = String::from_utf8_lossy(command[0]).into_owned();
            send_cmd(&mut c, command).await;
            // Wait until the command is parked, so the next ones arrive during the wait.
            assert!(read_with_timeout(&mut c, &mut buf, 100).await.is_none());
            send_cmd(&mut c, &[b"SET", b"k", name.as_bytes()]).await;
            send_cmd(&mut c, &[b"GET", b"k"]).await;
            for reply in [
                expected,
                Resp::Simple(b"OK".to_vec()),
                bulk(name.as_bytes()),
            ] {
                assert_eq!(
                    read_with_timeout(&mut c, &mut buf, 2000).await,
                    Some(reply),
                    "replies to {name}, SET, GET in the order they were sent"
                );
            }
        }
    });
}

#[test]
fn a_waiting_client_cannot_make_the_server_buffer_without_limit() {
    run(|| async {
        const LIMIT: usize = 16 * 1024;
        for command in [
            &[b"BLPOP".as_slice(), b"none", b"0"][..],
            &[b"WAIT".as_slice(), b"1", b"0"][..],
        ] {
            let port = free_port();
            let _set = run_server_with_query_buffer_limit_for_test(port, 1, LIMIT as u64);
            let mut c = connect_retry(port).await;
            send_cmd(&mut c, command).await;
            assert!(
                read_with_timeout(&mut c, &mut Vec::new(), 100)
                    .await
                    .is_none()
            );

            // Four times the limit. The server may close halfway through, so a failed write is fine.
            let _ = c.write_all(&vec![b'x'; 4 * LIMIT]).await;
            let closed = tokio::time::timeout(Duration::from_secs(2), c.read(&mut [0u8; 64])).await;
            assert!(
                matches!(closed, Ok(Ok(0) | Err(_))),
                "{} over the query buffer limit must be disconnected, got {closed:?}",
                String::from_utf8_lossy(command[0])
            );
        }
    });
}

// ===========================================================================
// IN-MULTI: a blocking command inside MULTI/EXEC does NOT block (returns nil at once).
// ===========================================================================

#[test]
fn blpop_inside_multi_does_not_block() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        assert_eq!(
            send_and_read(&mut c, &mut buf, &[b"MULTI"]).await,
            Resp::Simple(b"OK".to_vec())
        );
        // The blocking command is QUEUED (+QUEUED), not run live.
        assert_eq!(
            send_and_read(&mut c, &mut buf, &[b"BLPOP", b"none", b"0"]).await,
            Resp::Simple(b"QUEUED".to_vec())
        );
        // EXEC runs the queued BLPOP NON-BLOCKING: the key is empty -> nil array, IMMEDIATELY
        // (a `0` "block forever" timeout must NOT hang inside EXEC). A short read deadline proves
        // it did not block: if EXEC had parked, this read would time out and the expect() panics.
        send_cmd(&mut c, &[b"EXEC"]).await;
        let r = read_with_timeout(&mut c, &mut buf, 500)
            .await
            .expect("BLPOP inside EXEC must not block");
        // EXEC returns an array with one element: the BLPOP's nil-array result.
        assert_eq!(r, Resp::Array(Some(vec![Resp::Array(None)])));
    });
}

// ===========================================================================
// A parked connection that CLOSES gives up its place; a later push
// does not panic / hang and a fresh blocker still works.
// ===========================================================================

#[test]
fn a_closed_parked_connection_deregisters_cleanly() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        // A blocker parks on `k`, then DROPS its socket while parked (a hard close).
        {
            let mut blocker = connect_retry(port).await;
            let mut bbuf = Vec::new();
            send_cmd(&mut blocker, &[b"BLPOP", b"k", b"0"]).await;
            assert!(
                read_with_timeout(&mut blocker, &mut bbuf, 200)
                    .await
                    .is_none()
            );
            // Drop the blocker socket: the serve loop observes the peer close while parked.
            drop(blocker);
        }
        // Give the server a moment to observe the close.
        tokio::time::sleep(Duration::from_millis(150)).await;

        // A push to the same key must NOT panic / hang (the dead waiter is gone). The element stays
        // in the list (no one is waiting), so a fresh LRANGE sees it.
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"k", b"v1"]).await,
            Resp::Integer(1)
        );
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"LRANGE", b"k", b"0", b"-1"]).await,
            Resp::Array(Some(vec![bulk(b"v1")])),
            "the pushed element stays (it is not taken for the closed connection)"
        );

        // A FRESH blocker on a NEW key still parks + wakes correctly.
        let mut blocker2 = connect_retry(port).await;
        let mut b2buf = Vec::new();
        send_cmd(&mut blocker2, &[b"BLPOP", b"k2", b"0"]).await;
        assert!(
            read_with_timeout(&mut blocker2, &mut b2buf, 200)
                .await
                .is_none()
        );
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"k2", b"again"]).await,
            Resp::Integer(1)
        );
        let r = read_with_timeout(&mut blocker2, &mut b2buf, 2000)
            .await
            .expect("a fresh blocker must still wake after a prior connection closed mid-park");
        assert_eq!(r, Resp::Array(Some(vec![bulk(b"k2"), bulk(b"again")])));
    });
}

// ===========================================================================
// PIPELINED BLOCKING (lost wakeup): one connection sends `SET x 1`
// IMMEDIATELY followed by `BLPOP k 0` (k empty) in the SAME write; another
// connection pushes to k. The BLPOP must return [k, v] (it must NOT hang).
//
// Before it waits, the serve loop FLUSHES the SET's +OK (an `await`). The client
// once got in line only after that, and nobody told it of a push in between, so
// it hung until its timeout (FOREVER for timeout 0). Now the shard of the key
// puts it in line in one go with finding the list empty.
// ===========================================================================

#[test]
fn pipelined_set_then_blpop_does_not_hang_under_concurrent_push() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut blocker = connect_retry(port).await;
        let mut bbuf = Vec::new();
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        // ONE write carrying BOTH a reply-producing command (SET x 1 -> +OK) and a blocking command
        // (BLPOP k 0, k empty). The serve loop flushes +OK before it waits.
        let mut frame = Vec::new();
        for parts in [
            &[b"SET".as_slice(), b"x", b"1"][..],
            &[b"BLPOP".as_slice(), b"k", b"0"][..],
        ] {
            frame.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
            for p in parts {
                frame.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
                frame.extend_from_slice(p);
                frame.extend_from_slice(b"\r\n");
            }
        }
        blocker.write_all(&frame).await.unwrap();

        // The SET's +OK comes back first (FIFO: the pipelined reply precedes the block).
        assert_eq!(
            read_reply(&mut blocker, &mut bbuf).await,
            Resp::Simple(b"OK".to_vec()),
            "the pipelined SET reply must arrive before the BLPOP parks (FIFO)"
        );

        // The other connection pushes to k, maybe during that flush. The BLPOP must return [k, v].
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"k", b"v"]).await,
            Resp::Integer(1)
        );
        let r = read_with_timeout(&mut blocker, &mut bbuf, 2000)
            .await
            .expect("the pipelined BLPOP must return the pushed element, not hang (lost-wakeup)");
        assert_eq!(r, Resp::Array(Some(vec![bulk(b"k"), bulk(b"v")])));
    });
}

// ===========================================================================
// MULTI-KEY BLPOP (PROD-9): BLPOP k1 k2 0.
//   * with k2 non-empty, returns [k2, ...] immediately (left-to-right, the RIGHT
//     key is named in the reply).
//   * with both empty then a push to k2, returns [k2, v].
// ===========================================================================

#[test]
fn multi_key_blpop_serves_the_named_non_empty_key() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        // k1 empty, k2 non-empty: BLPOP k1 k2 returns [k2, element] immediately.
        assert_eq!(
            send_and_read(&mut c, &mut buf, &[b"RPUSH", b"k2", b"hit"]).await,
            Resp::Integer(1)
        );
        let r = send_and_read(&mut c, &mut buf, &[b"BLPOP", b"k1", b"k2", b"0"]).await;
        assert_eq!(
            r,
            Resp::Array(Some(vec![bulk(b"k2"), bulk(b"hit")])),
            "multi-key BLPOP serves the first non-empty key (k2) and names it"
        );
    });
}

#[test]
fn multi_key_blpop_parks_then_wakes_on_the_second_key() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut blocker = connect_retry(port).await;
        let mut bbuf = Vec::new();
        let mut pusher = connect_retry(port).await;
        let mut pbuf = Vec::new();

        // Both keys empty: BLPOP k1 k2 parks.
        send_cmd(&mut blocker, &[b"BLPOP", b"k1", b"k2", b"0"]).await;
        assert!(
            read_with_timeout(&mut blocker, &mut bbuf, 200)
                .await
                .is_none(),
            "BLPOP on two empty keys must park"
        );
        // A push to the SECOND key wakes the waiter; the reply names k2.
        assert_eq!(
            send_and_read(&mut pusher, &mut pbuf, &[b"RPUSH", b"k2", b"v"]).await,
            Resp::Integer(1)
        );
        let r = read_with_timeout(&mut blocker, &mut bbuf, 2000)
            .await
            .expect("a push to the second key must wake the multi-key BLPOP");
        assert_eq!(r, Resp::Array(Some(vec![bulk(b"k2"), bulk(b"v")])));
    });
}

// ===========================================================================
// CLIENT KILL of a FOREVER-parked blocker: connection A parks on
// BLPOP k 0 (no timeout, idle key); connection B issues CLIENT KILL ID <A>;
// A must be torn down (its socket EOFs) at once -- not hung
// until a push / pipelined bytes / peer close.
// ===========================================================================

#[test]
fn client_kill_unblocks_a_forever_parked_blocker() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut a = connect_retry(port).await;
        let mut abuf = Vec::new();
        let mut b = connect_retry(port).await;
        let mut bbuf = Vec::new();

        // A learns its own client id (so B can target it by ID).
        let id_reply = send_and_read(&mut a, &mut abuf, &[b"CLIENT", b"ID"]).await;
        let a_id = match id_reply {
            Resp::Integer(n) => n,
            other => panic!("CLIENT ID must return an integer, got {other:?}"),
        };

        // A parks FOREVER on an idle key (timeout 0 -> no timer arm).
        send_cmd(&mut a, &[b"BLPOP", b"idle", b"0"]).await;
        assert!(
            read_with_timeout(&mut a, &mut abuf, 200).await.is_none(),
            "BLPOP idle 0 must park (no immediate reply)"
        );

        // B kills A by id. The new filter form returns the integer count killed (1).
        let killed = send_and_read(
            &mut b,
            &mut bbuf,
            &[b"CLIENT", b"KILL", b"ID", a_id.to_string().as_bytes()],
        )
        .await;
        assert_eq!(killed, Resp::Integer(1), "CLIENT KILL ID <A> must kill 1");

        // A must be torn down promptly: the parked read returns EOF (read() == 0) within a bounded
        // window, NOT hang forever. We read raw bytes with a generous-but-finite deadline; an EOF is
        // a 0-length read. (No push, no pipelined bytes, no peer-initiated close: only the kill.)
        let eofed = tokio::time::timeout(Duration::from_millis(1500), async {
            let mut chunk = [0u8; 256];
            loop {
                match a.read(&mut chunk).await {
                    // EOF (a clean server-side close) or an error/reset: both are a teardown.
                    Ok(0) | Err(_) => return true,
                    Ok(_) => {} // any stray bytes: keep reading until EOF
                }
            }
        })
        .await;
        assert_eq!(
            eofed,
            Ok(true),
            "a forever-parked BLPOP must be torn down after CLIENT KILL, not hang"
        );
    });
}

// ===========================================================================
// Arity / parse errors come back immediately (no park).
// ===========================================================================

#[test]
fn blocking_parse_errors_are_immediate() {
    run(|| async {
        let (_set, port) = boot(1);
        let mut c = connect_retry(port).await;
        let mut buf = Vec::new();
        // Missing timeout (arity).
        match send_and_read(&mut c, &mut buf, &[b"BLPOP", b"k"]).await {
            Resp::Error(_) => {}
            other => panic!("BLPOP with no timeout must be an arity error, got {other:?}"),
        }
        // Negative timeout.
        match send_and_read(&mut c, &mut buf, &[b"BLPOP", b"k", b"-1"]).await {
            Resp::Error(e) => assert!(
                String::from_utf8_lossy(&e).contains("negative"),
                "negative timeout error, got {:?}",
                String::from_utf8_lossy(&e)
            ),
            other => panic!("negative timeout must error, got {other:?}"),
        }
    });
}

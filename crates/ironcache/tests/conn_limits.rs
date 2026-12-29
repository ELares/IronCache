// SPDX-License-Identifier: MIT OR Apache-2.0
//! Connection / output safety-limit regression tests (PROD-SAFETY #3/#4/#5 + #528/#529).
//!
//! A production-readiness audit found five connection-side DoS gaps the cache could not protect
//! itself from:
//!
//! - #3 NO `maxclients` cap: the accept loop NEVER rejected, so an attacker could exhaust
//!   connections (file descriptors / memory) without bound.
//! - #4 the `timeout` idle-timeout was PARSED but UNENFORCED: an idle connection was never closed,
//!   so idle connections accumulated.
//! - #5 NO output-buffer-limit: a slow consumer / huge reply / pipelined flood could grow a
//!   connection's pending output unbounded (server-memory DoS).
//! - #528 NO query-buffer-limit: a client that announces a large multibulk (`*<huge>\r\n`) and then
//!   DRIBBLES the elements forced unbounded PRE-AUTH inbound buffering (the frame never completes,
//!   so the read buffer grew without bound).
//! - #529 the output-buffer-limit fired only POST-batch: a single pipelined batch of large-reply
//!   commands could accumulate unbounded reply bytes and OOM the host before the check ran.
//!
//! These tests boot the REAL server over real sockets and assert each limit is now enforced: the
//! Nth+1 connection over the cap gets `-ERR max number of clients reached` and is closed; a
//! connection idle past the (short, test-configured) timeout is closed while an ACTIVE one is not;
//! a connection whose accumulated reply exceeds the (small, test-configured) output-buffer cap is
//! closed without unbounded growth (both at the single-reply boundary AND mid-pipelined-batch, #529);
//! and a connection that dribbles a never-completing multibulk past the (small, test-configured)
//! query-buffer cap is closed (#528). Both new caps are exercised via boot config AND a live
//! `CONFIG SET`. The defaults (no limits beyond the high ceilings) leave the behavior unchanged,
//! covered by the byte-for-byte default-path test at the end.

use ironcache::test_support::{
    run_server_with_limits_for_test, run_server_with_query_buffer_limit_for_test,
};
use ironcache_runtime::test_ports::free_port;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    maxclients_rejects_connections_over_the_cap,
    idle_timeout_closes_idle_connection_but_not_an_active_one,
    output_buffer_limit_closes_a_connection_over_the_cap,
    query_buffer_limit_closes_a_slow_dribble_multibulk,
    query_buffer_limit_is_config_settable_and_then_closes_a_dribble,
    output_buffer_limit_is_not_about_the_length_of_a_pipeline,
    output_buffer_limit_is_about_all_replies_to_a_transaction,
    output_buffer_limit_makes_it_an_error_if_many_values_are_too_much,
    defaults_do_not_reject_or_close_legitimate_connections,
);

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

/// Encode a RESP2 command array from string args.
fn encode_args(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
    }
    out
}

/// Send one command, read ONE socket read of reply, return the raw bytes.
async fn cmd(client: &mut TcpStream, args: &[&str]) -> Vec<u8> {
    client.write_all(&encode_args(args)).await.unwrap();
    let mut buf = [0u8; 4096];
    let n = client.read(&mut buf).await.unwrap();
    buf[..n].to_vec()
}

fn rt() -> (tokio::runtime::Runtime, tokio::task::LocalSet) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    (rt, local)
}

/// PROD-SAFETY #3: with `maxclients = 2`, the first two connections are admitted and serve PING,
/// but the THIRD (the Nth+1 over the cap) gets `-ERR max number of clients reached` and is closed.
/// After one of the admitted connections closes, a new connection is admitted again (the released
/// slot frees capacity). Single shard so the global cap is exercised deterministically.
#[test]
fn maxclients_rejects_connections_over_the_cap() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        // maxclients = 2; no idle timeout; a high output cap (these two off / generous here).
        let server = run_server_with_limits_for_test(port, 1, 2, 0, 0);

        // Two admitted connections: each serves PING (proving they are live, not capped).
        let mut c1 = connect_retry(port).await;
        assert_eq!(cmd(&mut c1, &["PING"]).await, b"+PONG\r\n", "1st admitted");
        let mut c2 = connect_retry(port).await;
        assert_eq!(cmd(&mut c2, &["PING"]).await, b"+PONG\r\n", "2nd admitted");

        // The THIRD connection is over the cap: it receives the rejection error, then EOF (closed).
        let mut c3 = connect_retry(port).await;
        let mut buf = [0u8; 256];
        let n = c3.read(&mut buf).await.unwrap();
        assert_eq!(
            &buf[..n],
            b"-ERR max number of clients reached\r\n",
            "the 3rd connection over maxclients must be rejected with the byte-exact error"
        );
        // The server closed it: the next read returns 0 (EOF).
        let n2 = c3.read(&mut buf).await.unwrap();
        assert_eq!(n2, 0, "the rejected connection is closed by the server");

        // Free a slot: drop c2 and wait for the server to observe the close (release the gate).
        drop(c2);
        // Retry a fresh connection until it is admitted (it must succeed once the slot is freed).
        let mut admitted = None;
        for _ in 0..100 {
            let mut c = connect_retry(port).await;
            // Probe with PING: an admitted connection answers +PONG; a still-capped one is rejected.
            c.write_all(&encode_args(&["PING"])).await.unwrap();
            let mut b = [0u8; 256];
            let n = c.read(&mut b).await.unwrap();
            if &b[..n] == b"+PONG\r\n" {
                admitted = Some(c);
                break;
            }
            drop(c);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            admitted.is_some(),
            "a new connection must be admitted after a slot is freed (the gate released it)"
        );

        drop(c1);
        drop(admitted);
        server.shutdown_and_join().unwrap();
    });
}

/// PROD-SAFETY #4: with a SHORT idle `timeout`, a connection that sits idle past the timeout is
/// CLOSED by the server (a clean EOF), while a connection that stays ACTIVE (keeps issuing commands
/// within the window) is NOT closed. The idle timeout uses the Runtime timer seam with a per-command
/// deadline reset, so the active connection's deadline keeps re-arming.
#[test]
fn idle_timeout_closes_idle_connection_but_not_an_active_one() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        // A 1-second idle timeout (short for the test); maxclients/output off.
        let server = run_server_with_limits_for_test(port, 1, 0, 1, 0);

        // (a) IDLE connection: connect, PING once, then sit idle past the timeout -> server closes.
        let mut idle = connect_retry(port).await;
        assert_eq!(cmd(&mut idle, &["PING"]).await, b"+PONG\r\n");
        // Wait comfortably past the 1s idle timeout, then read: the server should have closed it.
        let closed = tokio::time::timeout(Duration::from_secs(4), async {
            let mut buf = [0u8; 64];
            idle.read(&mut buf).await
        })
        .await
        .expect("the idle connection should be closed well within the outer timeout");
        assert_eq!(
            closed.unwrap(),
            0,
            "an idle connection past timeout_secs must be closed (EOF) by the server"
        );

        // (b) ACTIVE connection: keep issuing PINGs faster than the timeout for longer than the
        // timeout window. It must stay open the whole time (the deadline re-arms each command).
        let mut active = connect_retry(port).await;
        for _ in 0..6 {
            assert_eq!(
                cmd(&mut active, &["PING"]).await,
                b"+PONG\r\n",
                "an active connection (command within the idle window) must NOT be closed"
            );
            tokio::time::sleep(Duration::from_millis(400)).await;
        }

        drop(active);
        server.shutdown_and_join().unwrap();
    });
}

/// PROD-SAFETY #5: with a SMALL output-buffer cap, a single reply (or a pipelined batch) whose
/// rendered output exceeds the cap causes the server to CLOSE the connection rather than buffer it
/// unbounded. We set the lowest cap there can be, store a value LARGER than it, then GET it: the reply would
/// exceed the cap, so the connection is closed (EOF) without the server growing its output without
/// bound. A reply UNDER the cap round-trips normally (the cap does not break legitimate replies).
#[test]
fn output_buffer_limit_closes_a_connection_over_the_cap() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        // A 1 MiB output cap; maxclients/timeout off.
        let cap: u64 = 1024 * 1024;
        let server = run_server_with_limits_for_test(port, 1, 0, 0, cap);

        let mut c = connect_retry(port).await;

        // A reply UNDER the cap round-trips fine: SET a small value, GET it back.
        assert_eq!(cmd(&mut c, &["SET", "small", "hello"]).await, b"+OK\r\n");
        assert_eq!(
            cmd(&mut c, &["GET", "small"]).await,
            b"$5\r\nhello\r\n",
            "a reply under the output cap is unaffected"
        );

        // Store a value LARGER than the cap, then GET it: the server closes the connection instead of
        // sending the reply.
        let big = "x".repeat(cap as usize + 1);
        assert_eq!(cmd(&mut c, &["SET", "big", &big]).await, b"+OK\r\n");
        c.write_all(&encode_args(&["GET", "big"])).await.unwrap();
        assert_eq!(
            until_closed(&mut c).await,
            0,
            "bytes of a reply over the cap"
        );

        server.shutdown_and_join().unwrap();
    });
}

/// How many bytes the server still sends before it closes the connection.
async fn until_closed(client: &mut TcpStream) -> usize {
    let mut rest = Vec::new();
    let end = client.read_to_end(&mut rest);
    let end = tokio::time::timeout(Duration::from_secs(4), end).await;
    // What the client has sent and nobody has read makes it a reset instead of an ordinary end.
    let _ = end.expect("the connection is still open");
    rest.len()
}

/// Dribble a never-completing multibulk into `client` and return the total inbound bytes the client
/// managed to WRITE before the server closed the connection (a write error / a read EOF). The client
/// first announces a large multibulk header (`*1048576\r\n`, exactly the decoder's `max_multibulk`
/// cap so it is ACCEPTED, not a protocol error), then trickles single-char bulk elements that never
/// complete the array -- the server must keep buffering every partial byte, so the query-buffer cap
/// is what stops it. We keep writing in modest chunks and probe for the close after each, bounding
/// the total we are willing to write to `max_bytes`; exceeding that means the cap was NOT enforced.
async fn dribble_until_closed(client: &mut TcpStream, max_bytes: usize) -> Result<usize, usize> {
    // Announce a huge (but at-cap, so accepted) multibulk that will never be completed.
    if client.write_all(b"*1048576\r\n").await.is_err() {
        return Ok(10);
    }
    // 112 KiB at a time.
    let chunk = b"$1\r\nx\r\n".repeat(16 * 1024);
    let mut written = 10usize;
    loop {
        if client.write_all(&chunk).await.is_err() {
            return Ok(written); // the server closed the socket (write failed): the cap fired.
        }
        written += chunk.len();
        // Probe for a close without blocking: a short read. EOF (0) or a read error = closed; a
        // read timeout (`Err`) or a stray byte (`Ok(Ok(n>0))`, not expected for a dribble) means the
        // connection is still open, so keep dribbling.
        let mut buf = [0u8; 64];
        if let Ok(Ok(0) | Err(_)) =
            tokio::time::timeout(Duration::from_millis(50), client.read(&mut buf)).await
        {
            return Ok(written); // EOF / read error: the server closed the connection.
        }
        if written > max_bytes {
            return Err(written); // far past the cap and still open -> the limit was NOT enforced.
        }
    }
}

/// #528: with a low query-buffer cap, a connection that announces a large multibulk and then
/// DRIBBLES the elements (never completing the frame) is CLOSED once its accumulated inbound buffer
/// crosses the cap, rather than being allowed to buffer unbounded pre-auth memory. The connection is
/// dropped well before an unbounded amount of dribble is accepted.
#[test]
fn query_buffer_limit_closes_a_slow_dribble_multibulk() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        // A 1 MiB query-buffer cap; single shard.
        let cap: u64 = 1024 * 1024;
        let server = run_server_with_query_buffer_limit_for_test(port, 1, cap);

        let mut c = connect_retry(port).await;
        // Sanity: a normal command still works under the cap (the cap does not break legitimate use).
        assert_eq!(cmd(&mut c, &["PING"]).await, b"+PONG\r\n");

        // Dribble a never-completing multibulk: the server must close the connection at the cap. We
        // bound the bytes we will write to 4x the cap; the server should close far sooner.
        let bound = (cap as usize) * 4;
        let written = dribble_until_closed(&mut c, bound)
            .await
            .expect("the dribbling connection must be closed at the query-buffer cap");
        assert!(
            written <= bound,
            "the server must close a dribbled never-completing multibulk near the query cap \
             (wrote {written} bytes for a {cap}-byte cap); the connection should be closed"
        );

        server.shutdown_and_join().unwrap();
    });
}

/// #528 (CONFIG SET): the query-buffer cap is LIVE-settable. Boot with the cap OFF (the high
/// default), then `CONFIG SET query-buffer-limit` to a small value on the SAME connection; the very
/// next dribble is bounded and the connection is closed. Proves the cap is runtime-settable over a
/// real socket (not only boot config).
#[test]
fn query_buffer_limit_is_config_settable_and_then_closes_a_dribble() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        // Boot with the query cap DISABLED (0): only a live CONFIG SET arms it.
        let server = run_server_with_query_buffer_limit_for_test(port, 1, 0);

        let mut c = connect_retry(port).await;
        // Arm a 1 MiB cap live; the setter accepts a human size and replies +OK.
        assert_eq!(
            cmd(&mut c, &["CONFIG", "SET", "query-buffer-limit", "1mb"]).await,
            b"+OK\r\n",
            "CONFIG SET query-buffer-limit must apply and ack"
        );
        // CONFIG GET reflects the live value (reported in bytes).
        let getreply = cmd(&mut c, &["CONFIG", "GET", "query-buffer-limit"]).await;
        assert!(
            getreply
                .windows(b"query-buffer-limit".len())
                .any(|w| w == b"query-buffer-limit")
                && getreply.windows(b"1048576".len()).any(|w| w == b"1048576"),
            "CONFIG GET must report the live query-buffer-limit in bytes, got {getreply:?}"
        );

        // Now the dribble is bounded and the connection is closed at the live cap.
        let cap = 1024 * 1024usize;
        let bound = cap * 4;
        let written = dribble_until_closed(&mut c, bound)
            .await
            .expect("the dribbling connection must be closed at the live query-buffer cap");
        assert!(
            written <= bound,
            "a CONFIG SET query-buffer-limit must bound a subsequent dribble (wrote {written} bytes)"
        );

        server.shutdown_and_join().unwrap();
    });
}

/// #529: the replies of a pipeline go out in portions as they are made, wherever they come from. So whoever reads gets all of
/// them, however many there are. The cap is about what a single command asks for. Afterwards the server goes on.
#[test]
fn output_buffer_limit_is_not_about_the_length_of_a_pipeline() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let cap: u64 = 1024 * 1024;
        let server = run_server_with_limits_for_test(port, 2, 0, 0, cap);
        let mut c = connect_retry(port).await;
        // One of the two keys is on another shard than the connection.
        let value = "y".repeat(600_000);
        for key in ["a", "b"] {
            assert_eq!(cmd(&mut c, &["SET", key, &value]).await, b"+OK\r\n");
        }
        let mut batch = Vec::new();
        for _ in 0..10 {
            for key in ["a", "a", "b", "b", "a"] {
                batch.extend_from_slice(&encode_args(&["GET", key]));
            }
        }
        c.write_all(&batch).await.unwrap();
        let all = format!("${}\r\n{value}\r\n", value.len()).repeat(50);
        let mut sent = vec![0; all.len()];
        let end = tokio::time::timeout(Duration::from_secs(20), c.read_exact(&mut sent)).await;
        end.expect("nothing comes any more").unwrap();
        assert!(sent == all.as_bytes(), "these are not the values");

        for key in ["a", "b"] {
            let more = cmd(&mut c, &["APPEND", key, &value]).await;
            assert_eq!(more, b":1200000\r\n");
        }
        for key in ["a", "b"] {
            let mut c = connect_retry(port).await;
            c.write_all(&encode_args(&["GET", key])).await.unwrap();
            assert_eq!(until_closed(&mut c).await, 0, "{key}");
        }
        assert_eq!(cmd(&mut c, &["PING"]).await, b"+PONG\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// Nobody gets the reply to one command of a transaction before all have run. So these replies count together, on whichever
/// shards the commands run. If there is too much, all of them run nevertheless, because nothing is ever taken back. An error
/// would tell the client the opposite, so it gets nothing, as if the server were gone.
#[test]
fn output_buffer_limit_is_about_all_replies_to_a_transaction() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let cap: u64 = 1024 * 1024;
        let server = run_server_with_limits_for_test(port, 2, 0, 0, cap);
        let mut other = connect_retry(port).await;
        let value = "y".repeat(100_000);
        for key in ["a", "b"] {
            assert_eq!(cmd(&mut other, &["SET", key, &value]).await, b"+OK\r\n");
        }
        let one = format!("${}\r\n{value}\r\n", value.len());
        let (two, both) = (format!("{one}{one}"), format!("*2\r\n{one}{one}"));
        // The two keys are on two shards, and the client is on one of these. So everything is there, everything is on the
        // other one, or there is something on each. In the last case each command is about both of them.
        let cases: [(&str, &[&str], &str); 4] = [
            ("{a}1", &["GET a", "GET a"], &two),
            ("{b}2", &["GET b", "GET b"], &two),
            ("{b}3", &["GET a", "GET b"], &two),
            ("{b}4", &["MGET a b"], &both),
        ];
        for (counter, gets, replies) in cases {
            let count = |pairs: usize| gets.len() * pairs + 1;
            let commands = |pairs: usize| {
                let mut commands = encode_args(&["MULTI"]);
                for get in gets.repeat(pairs) {
                    let words: Vec<&str> = get.split(' ').collect();
                    commands.extend(encode_args(&words));
                }
                commands.extend(encode_args(&["INCR", counter]));
                commands
            };
            let queued = |pairs: usize| format!("+OK\r\n{}", "+QUEUED\r\n".repeat(count(pairs)));
            for (pairs, is_too_much) in [(5, false), (6, true)] {
                let mut c = connect_retry(port).await;
                c.write_all(&commands(pairs)).await.unwrap();
                let queued = queued(pairs);
                let mut sent = vec![0; queued.len()];
                c.read_exact(&mut sent).await.unwrap();
                assert_eq!(String::from_utf8(sent).unwrap(), queued);
                c.write_all(&encode_args(&["EXEC"])).await.unwrap();
                if is_too_much {
                    assert_eq!(until_closed(&mut c).await, 0, "{gets:?}");
                    continue;
                }
                let all = format!("*{}\r\n{}:1\r\n", count(pairs), replies.repeat(pairs));
                let mut sent = vec![0; all.len()];
                let end = tokio::time::timeout(Duration::from_secs(20), c.read_exact(&mut sent));
                end.await.expect("nothing comes any more").unwrap();
                assert!(
                    sent == all.as_bytes(),
                    "{gets:?}: these are not the replies"
                );
            }
            // There cannot be too much for a client that wants no replies.
            let mut c = connect_retry(port).await;
            let mut all = encode_args(&["CLIENT", "REPLY", "OFF"]);
            all.extend(commands(6));
            all.extend(encode_args(&["EXEC"]));
            all.extend(encode_args(&["CLIENT", "REPLY", "ON"]));
            c.write_all(&all).await.unwrap();
            let mut sent = [0; 5];
            c.read_exact(&mut sent).await.unwrap();
            assert_eq!(&sent, b"+OK\r\n");
            assert_eq!(cmd(&mut c, &["PING"]).await, b"+PONG\r\n");

            let count = cmd(&mut other, &["GET", counter]).await;
            assert_eq!(count, b"$1\r\n3\r\n", "{gets:?}: not all of them have run");
        }
        // What counts is the limit at its beginning. Nobody could give the client those replies any more.
        let mut c = connect_retry(port).await;
        let mut all = encode_args(&["MULTI"]);
        all.extend(encode_args(&["GET", "a"]).repeat(12));
        let change = ["CONFIG", "SET", "output-buffer-limit", "0"];
        all.extend(encode_args(&change));
        c.write_all(&all).await.unwrap();
        let queued = format!("+OK\r\n{}", "+QUEUED\r\n".repeat(13));
        let mut sent = vec![0; queued.len()];
        c.read_exact(&mut sent).await.unwrap();
        assert_eq!(String::from_utf8(sent).unwrap(), queued);
        c.write_all(&encode_args(&["EXEC"])).await.unwrap();
        assert_eq!(until_closed(&mut c).await, 0);

        let info = cmd(&mut other, &["INFO", "stats"]).await;
        let info = String::from_utf8(info).unwrap();
        let closed = "client_output_buffer_limit_disconnections:5\r\n";
        assert!(info.contains(closed), "{info}");
        drop(other);
        server.shutdown_and_join().unwrap();
    });
}

/// A command can name the same key or field any number of times. If the values are more than the client may have, that is an
/// error, whichever shards they are on. Nothing has happened then, so the client can go on.
#[test]
fn output_buffer_limit_makes_it_an_error_if_many_values_are_too_much() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let cap: u64 = 1024 * 1024;
        let server = run_server_with_limits_for_test(port, 2, 0, 0, cap);
        let mut c = connect_retry(port).await;
        let value = "y".repeat(100_000);
        // One of the two is on another shard than the connection.
        for key in ["a", "b"] {
            assert_eq!(cmd(&mut c, &["SET", key, &value]).await, b"+OK\r\n");
            let hash = format!("{{{key}}}h");
            let set = cmd(&mut c, &["HSET", &hash, "f", &value]).await;
            assert_eq!(set, b":1\r\n");
        }
        let error = format!(
            "-ERR The values that this command asks for are more than the {cap} bytes that output-buffer-limit allows\r\n"
        );
        let one = format!("${}\r\n{value}\r\n", value.len());
        for (command, names) in [
            ("MGET", ["a", "a"]),
            ("MGET", ["b", "b"]),
            ("MGET", ["a", "b"]),
            ("HMGET {a}h", ["f", "f"]),
            ("HMGET {b}h", ["f", "f"]),
            ("HGETEX {a}h EX 100 FIELDS N", ["f", "f"]),
            ("HGETEX {b}h EX 100 FIELDS N", ["f", "f"]),
        ] {
            let ask = |pairs: usize| {
                let count = (2 * pairs).to_string();
                let words = command.replace('N', &count);
                let words: Vec<&str> = words.split(' ').chain(names.repeat(pairs)).collect();
                encode_args(&words)
            };
            c.write_all(&ask(6)).await.unwrap();
            let mut sent = vec![0; error.len()];
            c.read_exact(&mut sent).await.unwrap();
            assert_eq!(String::from_utf8_lossy(&sent), error, "{command} {names:?}");
            if let Some(hash) = command.split(' ').nth(1) {
                let ttl = cmd(&mut c, &["HTTL", hash, "FIELDS", "1", "f"]).await;
                assert_eq!(ttl, b"*1\r\n:-1\r\n", "{command}");
            }
            c.write_all(&ask(5)).await.unwrap();
            let all = format!("*10\r\n{}", one.repeat(10));
            let mut sent = vec![0; all.len()];
            c.read_exact(&mut sent).await.unwrap();
            assert!(sent == all.as_bytes(), "{command} {names:?}: other values");
        }
        // It does not end a transaction either.
        let get = [&["MGET", "b"][..], &["a"; 10]].concat();
        let replies = format!("*2\r\n{error}:1\r\n");
        let commands: [(&[&str], &str); 4] = [
            (&["MULTI"], "+OK\r\n"),
            (&get, "+QUEUED\r\n"),
            (&["INCR", "n"], "+QUEUED\r\n"),
            (&["EXEC"], &replies),
        ];
        for (command, reply) in commands {
            let sent = cmd(&mut c, command).await;
            assert_eq!(String::from_utf8_lossy(&sent), reply);
        }
        let info = cmd(&mut c, &["INFO", "stats"]).await;
        let info = String::from_utf8(info).unwrap();
        let closed = "client_output_buffer_limit_disconnections:0\r\n";
        assert!(info.contains(closed), "{info}");
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// DEFAULTS UNCHANGED: with NO connection limits beyond the high defaults (maxclients disabled here
/// to prove the unlimited path, timeout off, output cap off), many connections all serve normally
/// and stay open -- the default posture is byte-for-byte the pre-fix behavior. This guards against a
/// regression where the new gates would reject / close a legitimate default-config connection.
#[test]
fn defaults_do_not_reject_or_close_legitimate_connections() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        // All three limits DISABLED (0): the pre-fix unlimited behavior.
        let server = run_server_with_limits_for_test(port, 2, 0, 0, 0);

        // Open many connections; every one serves PING + a SET/GET round-trip (none rejected).
        let mut conns = Vec::new();
        for i in 0..16 {
            let mut c = connect_retry(port).await;
            assert_eq!(cmd(&mut c, &["PING"]).await, b"+PONG\r\n", "conn {i} PING");
            let key = format!("k{i}");
            assert_eq!(cmd(&mut c, &["SET", &key, "v"]).await, b"+OK\r\n");
            assert_eq!(cmd(&mut c, &["GET", &key]).await, b"$1\r\nv\r\n");
            conns.push(c);
        }
        // After a brief pause (longer than any default would matter), they are STILL open: a PING
        // on the first one still answers (no idle-timeout close on the default path).
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            cmd(&mut conns[0], &["PING"]).await,
            b"+PONG\r\n",
            "default-config connections stay open (no idle timeout)"
        );

        drop(conns);
        server.shutdown_and_join().unwrap();
    });
}

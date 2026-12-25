// SPDX-License-Identifier: MIT OR Apache-2.0
//! Cross-shard hop OVERLAP correctness (#8): a pipeline of remote single-key commands is now
//! DEFERRED (enqueued, not awaited inline) and its replies are assembled at the next barrier / end
//! of batch. These tests boot the REAL multi-shard `run_server` and drive PIPELINED RESP over one
//! socket, asserting the replies come back in EXACT command order (FIFO on the wire) with the right
//! values -- the cardinal property the overlap must preserve. `shards == 1` (no hops) is exercised as
//! the byte-identical control. The order must not depend on how the server reads and writes its sockets,
//! so all of them run with io_uring, too.

use ironcache::test_support::run_server_for_test;
use std::net::TcpListener;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    pipelined_cross_shard_set_then_get_preserves_order_3_shards,
    pipelined_set_then_get_single_shard_control,
    pipelined_same_key_rmw_preserves_owner_order,
    a_long_pipeline_sent_during_a_wait_is_answered_in_order,
    pipelined_barrier_between_hops_keeps_fifo,
    pipelined_wait_between_hops_keeps_fifo,
    pipelined_100_keys_no_reply_crosstalk,
    pipelined_error_reply_lands_in_order,
    pipelined_select_barrier_takes_effect_before_next_command,
    pipelined_parked_write_is_applied_before_the_command_after_it,
    pipelined_refused_hop_keeps_its_place,
    deferred_hop_reply_survives_a_trailing_protocol_error,
);

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn connect_retry(port: u16) -> TcpStream {
    for _ in 0..50 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
            s.set_nodelay(true).unwrap();
            return s;
        }
        tokio::task::yield_now().await;
    }
    panic!("could not connect to test server on {port}");
}

fn boot(shards: usize) -> (ironcache_runtime::bootstrap::ShardSet, u16) {
    let port = free_port();
    let set = run_server_for_test(port, shards);
    (set, port)
}

/// A RESP2 array command frame (each arg a bulk string).
fn cmd(args: &[&str]) -> String {
    use std::fmt::Write as _;
    let mut f = format!("*{}\r\n", args.len());
    for a in args {
        write!(f, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    f
}

fn bulk(val: &str) -> Vec<u8> {
    format!("${}\r\n{}\r\n", val.len(), val).into_bytes()
}

/// Write `frame` in ONE write (a pipelined batch), then read EXACTLY `expected` bytes and assert
/// they match -- so both the reply CONTENT and the reply ORDER (FIFO) are verified in one shot.
async fn pipeline_expect(client: &mut TcpStream, frame: &str, expected: &[u8]) {
    client.write_all(frame.as_bytes()).await.unwrap();
    expect_exact(client, expected).await;
}

/// TEST 1 + 5 (parametrised): a pipeline of 20 SETs then 20 GETs over distinct keys, in ONE batch.
/// With `shards > 1` the keys spread across owners, so most GET/SETs take the DEFERRED hop; the
/// exact-byte assertion proves every reply lands in command order with its own value. `shards == 1`
/// is the no-hop control (byte-identical path).
async fn pipelined_set_then_get_distinct_keys(shards: usize) {
    let (_set, port) = boot(shards);
    let mut c = connect_retry(port).await;

    let n = 20;
    let mut frame = String::new();
    let mut expected: Vec<u8> = Vec::new();
    for i in 0..n {
        frame.push_str(&cmd(&["SET", &format!("k{i}"), &format!("v{i}")]));
        expected.extend_from_slice(b"+OK\r\n");
    }
    for i in 0..n {
        frame.push_str(&cmd(&["GET", &format!("k{i}")]));
        expected.extend_from_slice(&bulk(&format!("v{i}")));
    }
    pipeline_expect(&mut c, &frame, &expected).await;
}

#[tokio::test(flavor = "current_thread")]
async fn pipelined_cross_shard_set_then_get_preserves_order_3_shards() {
    pipelined_set_then_get_distinct_keys(3).await;
}

#[tokio::test(flavor = "current_thread")]
async fn pipelined_set_then_get_single_shard_control() {
    pipelined_set_then_get_distinct_keys(1).await;
}

/// TEST 2: same-key read-modify-write pipelined onto ONE remote owner -- `SET counter 0; INCR; INCR;
/// GET` in one batch. The owner is a single FIFO consumer, so the increments must apply in order and
/// the final GET must see both. Proves same-owner ordering is preserved through the overlap.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_same_key_rmw_preserves_owner_order() {
    let (_set, port) = boot(3);
    let mut c = connect_retry(port).await;
    let frame = [
        cmd(&["SET", "counter", "0"]),
        cmd(&["INCR", "counter"]),
        cmd(&["INCR", "counter"]),
        cmd(&["GET", "counter"]),
    ]
    .concat();
    let mut expected = b"+OK\r\n:1\r\n:2\r\n".to_vec();
    expected.extend_from_slice(&bulk("2"));
    pipeline_expect(&mut c, &frame, &expected).await;
}

/// What a client sends while it waits is run in one go afterwards, however much it is. More hops than
/// are parked at a time have to be sent in several rounds, and still answered in order.
#[tokio::test(flavor = "current_thread")]
async fn a_long_pipeline_sent_during_a_wait_is_answered_in_order() {
    let (_set, port) = boot(3);
    let mut c = connect_retry(port).await;
    let mut frame = cmd(&["WAIT", "1", "200"]);
    let mut expected = b":0\r\n".to_vec();
    for i in 0..3000 {
        frame.push_str(&cmd(&["SET", &format!("k{i}"), &format!("v{i}")]));
        frame.push_str(&cmd(&["GET", &format!("k{i}")]));
        expected.extend_from_slice(b"+OK\r\n");
        expected.extend_from_slice(&bulk(&format!("v{i}")));
    }
    pipeline_expect(&mut c, &frame, &expected).await;
}

/// TEST 3: BARRIER commands (PING = AlwaysHome, synchronous) interleaved with remote hops. Each PING
/// forces the pending hop-run to DRAIN before the PING's own reply is appended, so the splice
/// (drain-before-barrier) must keep strict FIFO: reply order = command order.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_barrier_between_hops_keeps_fifo() {
    let (_set, port) = boot(3);
    let mut c = connect_retry(port).await;
    let frame = [
        cmd(&["SET", "a", "1"]),
        cmd(&["PING"]),
        cmd(&["GET", "a"]),
        cmd(&["PING"]),
        cmd(&["SET", "b", "2"]),
        cmd(&["GET", "b"]),
    ]
    .concat();
    let mut expected = b"+OK\r\n+PONG\r\n".to_vec();
    expected.extend_from_slice(&bulk("1"));
    expected.extend_from_slice(b"+PONG\r\n+OK\r\n");
    expected.extend_from_slice(&bulk("2"));
    pipeline_expect(&mut c, &frame, &expected).await;
}

/// A command that WAITS between remote hops. What was asked before it is answered before it waits, not
/// after, and what comes after it runs when it is done.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_wait_between_hops_keeps_fifo() {
    const SHARDS: usize = 3;
    let (_set, port) = boot(SHARDS);
    let mut c = connect_retry(port).await;
    let mut other = connect_retry(port).await;
    for shard in 0..SHARDS {
        let queue = key_on("queue", shard, SHARDS);
        let frame = [
            cmd(&["SET", "a", "1"]),
            cmd(&["SET", "b", "2"]),
            cmd(&["GET", "a"]),
            cmd(&["BLPOP", &queue, "0.01"]),
            cmd(&["GET", "b"]),
            cmd(&["BLPOP", &queue, "0"]),
            cmd(&["GET", "a"]),
        ]
        .concat();
        let before = [&b"+OK\r\n+OK\r\n"[..], &bulk("1"), b"*-1\r\n", &bulk("2")].concat();
        pipeline_expect(&mut c, &frame, &before).await;

        pipeline_expect(&mut other, &cmd(&["RPUSH", &queue, "x"]), b":1\r\n").await;
        let after = [&b"*2\r\n"[..], &bulk(&queue), &bulk("x"), &bulk("1")].concat();
        expect_exact(&mut c, &after).await;
    }
}

/// TEST 4: a large pipeline (100 distinct keys) SET then GET, proving NO reply cross-talk -- each of
/// the 100 GETs returns its OWN value in order. A reply-misassignment bug (the worst-case overlap
/// defect) would surface here as a value landing at the wrong index.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_100_keys_no_reply_crosstalk() {
    let (_set, port) = boot(4);
    let mut c = connect_retry(port).await;
    let n = 100;
    let mut frame = String::new();
    let mut expected: Vec<u8> = Vec::new();
    for i in 0..n {
        frame.push_str(&cmd(&["SET", &format!("key:{i}"), &format!("val-{i}")]));
        expected.extend_from_slice(b"+OK\r\n");
    }
    for i in 0..n {
        frame.push_str(&cmd(&["GET", &format!("key:{i}")]));
        expected.extend_from_slice(&bulk(&format!("val-{i}")));
    }
    pipeline_expect(&mut c, &frame, &expected).await;
}

/// TEST 6: an ERROR reply mid-pipeline on a remote owner (`INCR` on a non-integer value) must land
/// in its exact command position, with the surrounding replies intact -- so the error is assembled
/// in order and `record_command_stats` reads the right (leading-`-`) slice.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_error_reply_lands_in_order() {
    let (_set, port) = boot(3);
    let mut c = connect_retry(port).await;
    // SET s hello; INCR s (errors: not an integer); GET s -> still "hello".
    let frame = [
        cmd(&["SET", "s", "hello"]),
        cmd(&["INCR", "s"]),
        cmd(&["GET", "s"]),
    ]
    .concat();
    client_write(&mut c, &frame).await;

    // reply 1: +OK\r\n
    expect_exact(&mut c, b"+OK\r\n").await;
    // reply 2: an error line "-...\r\n" -- read until the CRLF, assert it starts with '-'.
    let err = read_line(&mut c).await;
    assert!(
        err.starts_with(b"-"),
        "expected an error reply in position 2, got {:?}",
        String::from_utf8_lossy(&err)
    );
    // reply 3: the unchanged bulk "hello".
    expect_exact(&mut c, &bulk("hello")).await;
}

/// TEST (design #4): a SELECT (a state-mutating AlwaysHome BARRIER) between remote hops must take
/// effect BEFORE the following command routes -- the overlap must never let a later command run
/// against the wrong `db`. `SET k1 aaa` (db0); `SELECT 1`; `GET k1` (db1 -> nil); `SELECT 0`;
/// `GET k1` (db0 -> aaa). If SELECT were overlapped past, the db-1 GET would wrongly see `aaa`.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_select_barrier_takes_effect_before_next_command() {
    let (_set, port) = boot(3);
    let mut c = connect_retry(port).await;
    let frame = [
        cmd(&["SET", "k1", "aaa"]),
        cmd(&["SELECT", "1"]),
        cmd(&["GET", "k1"]),
        cmd(&["SELECT", "0"]),
        cmd(&["GET", "k1"]),
    ]
    .concat();
    let mut expected = b"+OK\r\n+OK\r\n$-1\r\n+OK\r\n".to_vec();
    expected.extend_from_slice(&bulk("aaa"));
    pipeline_expect(&mut c, &frame, &expected).await;
}

/// The first of `{tag}0`, `{tag}1`, ... that shard `shard` of `shards` owns.
fn key_on(tag: &str, shard: usize, shards: usize) -> String {
    (0..u32::MAX)
        .map(|i| format!("{tag}{i}"))
        .find(|k| ironcache_server::Layout::ranges(shards).shard_of(k.as_bytes()) == shard)
        .unwrap()
}

/// A write parked as a hop must take effect BEFORE a later command in the same pipeline that does
/// not join the run: one that spans shards, covers the whole keyspace, or runs on the connection's
/// own shard. Each case pipelines a SET per shard (at most one of them is home-owned, so most are
/// parked) followed directly by the command under test, and repeats it on fresh keys because the
/// broken order used to win only most of the time.
async fn a_parked_write_is_applied_first(port: u16, shards: usize) {
    let mut c = connect_retry(port).await;
    for round in 0..25 {
        let keys: Vec<String> = (0..shards)
            .map(|s| key_on(&format!("r{round}s{s}:"), s, shards))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let sets: String = keys.iter().map(|k| cmd(&["SET", k, "new"])).collect();
        let oks = b"+OK\r\n".repeat(shards);

        // MGET over every shard sees the four writes.
        let frame = sets.clone() + &cmd(&[&["MGET"], &keys[..]].concat());
        let mut want = oks.clone();
        want.extend_from_slice(format!("*{shards}\r\n").as_bytes());
        want.extend_from_slice(&bulk("new").repeat(shards));
        pipeline_expect(&mut c, &frame, &want).await;

        // DBSIZE counts them, and FLUSHALL removes them: nothing is written after it.
        let frame =
            sets.clone() + &cmd(&["DBSIZE"]) + &sets + &cmd(&["FLUSHALL"]) + &cmd(&["DBSIZE"]);
        let count = format!(":{shards}\r\n").into_bytes();
        let mut want = [oks.clone(), count.clone(), oks.clone()].concat();
        want.extend_from_slice(b"+OK\r\n:0\r\n");
        pipeline_expect(&mut c, &frame, &want).await;

        // DEL over every shard finds and removes them.
        let frame = sets.clone() + &cmd(&[&["DEL"], &keys[..]].concat()) + &cmd(&["DBSIZE"]);
        let mut want = [oks.clone(), count].concat();
        want.extend_from_slice(b":0\r\n");
        pipeline_expect(&mut c, &frame, &want).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn pipelined_parked_write_is_applied_before_the_command_after_it() {
    let (_set, port) = boot(4);
    a_parked_write_is_applied_first(port, 4).await;
}

/// A hop that is REFUSED before it is sent (here by an ACL key pattern) answers at once, while the
/// hops ahead of it are still parked. Its error must still land in its own place.
#[tokio::test(flavor = "current_thread")]
async fn pipelined_refused_hop_keeps_its_place() {
    const SHARDS: usize = 4;
    let (_set, port) = boot(SHARDS);
    let mut c = connect_retry(port).await;
    let user = ["ACL", "SETUSER", "u", "on", ">p", "~ok*", "+@all"];
    pipeline_expect(
        &mut c,
        &(cmd(&user) + &cmd(&["AUTH", "u", "p"])),
        b"+OK\r\n+OK\r\n",
    )
    .await;
    for shard in 0..SHARDS {
        let (ok, no) = (key_on("ok", shard, SHARDS), key_on("no", shard, SHARDS));
        let frame = cmd(&["SET", &ok, "v"]) + &cmd(&["SET", &no, "v"]) + &cmd(&["GET", &ok]);
        client_write(&mut c, &frame).await;
        expect_exact(&mut c, b"+OK\r\n").await;
        let refusal = String::from_utf8(read_line(&mut c).await).unwrap();
        assert!(refusal.starts_with("-NOPERM"), "shard {shard}: {refusal:?}");
        expect_exact(&mut c, &bulk("v")).await;
    }
}

/// TEST (review #1 regression): a valid deferred remote hop followed by a MALFORMED frame in the
/// same batch. The protocol-error close path must FIRST drain the pending hop so the valid command's
/// reply still goes out (in order) before the error + close -- the overlap must not silently drop it.
#[tokio::test(flavor = "current_thread")]
async fn deferred_hop_reply_survives_a_trailing_protocol_error() {
    let (_set, port) = boot(3);
    let mut c = connect_retry(port).await;
    // Seed a value (its own batch), then pipeline: GET a (a deferred remote hop) + a malformed
    // array-count frame (`*x\r\n`) which decodes to a protocol Error and closes the connection.
    client_write(&mut c, &cmd(&["SET", "a", "hello"])).await;
    expect_exact(&mut c, b"+OK\r\n").await;

    let mut frame = cmd(&["GET", "a"]);
    frame.push_str("*x\r\n"); // malformed: non-numeric array count -> DecodeOutcome::Error
    client_write(&mut c, &frame).await;

    // The deferred GET's reply must arrive FIRST (drained before the error), in order.
    expect_exact(&mut c, &bulk("hello")).await;
    // Then the protocol error line.
    let err = read_line(&mut c).await;
    assert!(
        err.starts_with(b"-"),
        "expected the protocol error after the drained hop reply, got {:?}",
        String::from_utf8_lossy(&err)
    );
}

async fn client_write(client: &mut TcpStream, frame: &str) {
    client.write_all(frame.as_bytes()).await.unwrap();
}

/// Read EXACTLY `expected.len()` bytes and compare them. A reply that is too short is reported after
/// a few seconds, with what did arrive, instead of hanging the suite.
async fn expect_exact(client: &mut TcpStream, expected: &[u8]) {
    let mut got = Vec::with_capacity(expected.len());
    let read = async {
        while got.len() < expected.len() {
            let want = (expected.len() - got.len()) as u64;
            if client.take(want).read_buf(&mut got).await.unwrap() == 0 {
                break;
            }
        }
    };
    let timed_out = tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .is_err();
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(expected),
        "timed out: {timed_out}"
    );
}

/// Read one CRLF-terminated line (the leading type byte through `\r\n`), returning it WITH the CRLF.
async fn read_line(client: &mut TcpStream) -> Vec<u8> {
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    loop {
        client.read_exact(&mut b).await.unwrap();
        line.push(b[0]);
        if line.len() >= 2 && line[line.len() - 2] == b'\r' && line[line.len() - 1] == b'\n' {
            return line;
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A DIFFERENTIAL wire-compatibility test. It boots the REAL IronCache server (the
//! `run_server_for_test` thread-per-core topology) on one ephemeral port, spawns a
//! REAL `redis-server` on another, and replays a CURATED, DETERMINISTIC command corpus against
//! BOTH, comparing the replies, once in RESP2 and once in RESP3. A divergence the corpus does not
//! explicitly allow is a test FAILURE; so this file is a mergeable gate that says "IronCache answers like
//! Redis for this surface".
//!
//! WHY a real redis (not a golden file): a golden file rots against the Redis version it was
//! captured on and cannot catch a regression that BOTH the captured bytes and the new code happen
//! to share. Running the live server is the oracle, so the corpus author does not have to know the
//! exact bytes Redis returns -- only WHETHER IronCache must match them.
//!
//! WHY a curated corpus (not a fuzzer): determinism. Every input is a fixed literal (no clock, no
//! RNG), so a divergence is reproducible and points at one command. A fuzzer would find the same
//! classes of difference non-deterministically and could not be a stable CI gate.
//!
//! The commands with several keys are also tried in many made-up combinations
//! (`common/made_up.rs`), since there are too many ways to combine them for a list, and so are the
//! blocking commands (`common/made_up_waits.rs`). With the same seed they are the same every time, so that
//! is reproducible too.
//!
//! Both run against a server with one shard, and against one with several.
//!
//! NORMALIZATION / ALLOWLIST: some differences are correct-by-design, not bugs. Each is encoded as
//! the step's [`Cmp`] policy (see the variants) and DOCUMENTED at the call site. The classes:
//!   * server-identity replies (INFO/CLIENT/version/run_id/pid/port) -- never compared by value.
//!   * SCAN/HSCAN/... cursors -- the cursor is an opaque server-internal token; we compare the
//!     RESP SHAPE (a 2-element array whose 2nd element is an array), not the cursor value.
//!   * error replies -- we compare the error PREFIX/code (`WRONGTYPE`, `ERR`, ...), not the full
//!     human text, which Redis and IronCache word differently by design.
//!   * documented IronCache gaps + not-yet-implemented commands -- the step is simply not in the
//!     corpus, or (where we still want to assert the SHARED happy path) carries an explicit policy.
//!
//! SKIP-WITHOUT-REDIS: if `redis-server` is not on PATH the whole test SKIPs (prints a notice and
//! returns) rather than failing, so a developer without Redis is not blocked. The CI job installs
//! Redis, so there the test always RUNS.

#![allow(clippy::print_stderr)] // The report is meant for the terminal.

mod common;

use common::made_up::{Like, compare as compare_made_up};
use common::made_up_waits::compare as compare_waits;
use ironcache::test_support::run_server_for_test;
use ironcache_runtime::test_ports::free_port;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

// jemalloc as this test binary's global allocator, mirroring the server binary (and every other
// integration test in this crate), so the allocator under test is the production one.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// ===========================================================================
// A minimal, SYNCHRONOUS RESP client. The two servers run on their own OS
// threads (IronCache's thread-per-core accept loops; redis-server is a separate
// process), so the comparing client can be a plain blocking socket -- no tokio
// runtime needed here. A blocking client also makes the corpus read top-to-bottom
// as a straight-line script, which is exactly what a deterministic corpus wants.
// ===========================================================================

/// A decoded reply. Without a `HELLO 3` both servers reply in RESP2, which has only the first five. There,
/// nil is `Bulk(None)` or `Array(None)`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Resp {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Resp>>),
    // From here on they are only in RESP3.
    Null,
    /// A number, as it was sent.
    Double(Vec<u8>),
    Boolean(bool),
    /// A text, with the three letters that say what it is and the colon behind them.
    Verbatim(Vec<u8>),
    Set(Vec<Resp>),
    /// Each key, with its value behind it.
    Map(Vec<Resp>),
}

/// A blocking RESP client over one socket, with its own read buffer.
struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    /// Connect with a few short retries (IronCache's shards bind asynchronously after
    /// `run_server`; redis-server takes a moment to open its port).
    fn connect(port: u16) -> Self {
        for _ in 0..100 {
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
                stream.set_nodelay(true).ok();
                stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
                return Self {
                    stream,
                    buf: Vec::new(),
                };
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("server never came up on port {port}");
    }

    /// Send one RESP2 command array of byte-string args.
    fn send(&mut self, args: &[&[u8]]) {
        let mut frame = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            frame.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            frame.extend_from_slice(a);
            frame.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&frame).expect("write command");
    }

    /// Read exactly one CRLF-terminated line (without the CRLF) from the buffered stream.
    fn read_line(&mut self) -> Vec<u8> {
        loop {
            if let Some(pos) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let line = self.buf[..pos].to_vec();
                self.buf.drain(..pos + 2);
                return line;
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk).expect("read line");
            assert!(n > 0, "connection closed mid-reply");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// Read exactly `n` body bytes plus the trailing CRLF (for a bulk string).
    fn read_body(&mut self, n: usize) -> Vec<u8> {
        while self.buf.len() < n + 2 {
            let mut chunk = [0u8; 4096];
            let got = self.stream.read(&mut chunk).expect("read bulk body");
            assert!(got > 0, "connection closed mid-bulk");
            self.buf.extend_from_slice(&chunk[..got]);
        }
        let body = self.buf[..n].to_vec();
        self.buf.drain(..n + 2);
        body
    }

    /// Decode so many replies.
    fn read_replies(&mut self, count: i64) -> Vec<Resp> {
        (0..count).map(|_| self.read_reply()).collect()
    }

    /// Decode exactly one reply.
    fn read_reply(&mut self) -> Resp {
        let line = self.read_line();
        let (tag, rest) = line.split_first().expect("empty reply line");
        match tag {
            b'+' => Resp::Simple(rest.to_vec()),
            b'-' => Resp::Error(rest.to_vec()),
            b':' => Resp::Integer(parse_i64(rest)),
            b'_' => Resp::Null,
            b'$' => {
                let len = parse_i64(rest);
                if len < 0 {
                    Resp::Bulk(None)
                } else {
                    Resp::Bulk(Some(self.read_body(len as usize)))
                }
            }
            b'*' => {
                let len = parse_i64(rest);
                if len < 0 {
                    return Resp::Array(None);
                }
                Resp::Array(Some(self.read_replies(len)))
            }
            b',' => Resp::Double(rest.to_vec()),
            b'#' => Resp::Boolean(rest == b"t"),
            b'=' => Resp::Verbatim(self.read_body(parse_i64(rest) as usize)),
            b'~' => Resp::Set(self.read_replies(parse_i64(rest))),
            b'%' => Resp::Map(self.read_replies(2 * parse_i64(rest))),
            other => panic!("unexpected RESP tag {:?}", *other as char),
        }
    }

    /// Send and decode one reply.
    fn cmd(&mut self, args: &[&[u8]]) -> Resp {
        self.send(args);
        self.read_reply()
    }
}

fn parse_i64(bytes: &[u8]) -> i64 {
    std::str::from_utf8(bytes)
        .expect("non-utf8 RESP integer header")
        .parse()
        .expect("bad RESP integer header")
}

// ===========================================================================
// redis-server lifecycle: spawn on an ephemeral port, reap on Drop (so a panicking
// assertion still kills the child; no orphan redis-server is left behind).
// ===========================================================================

/// A spawned `redis-server`, killed + reaped when this guard drops.
struct RedisServer {
    child: Child,
    port: u16,
}

impl RedisServer {
    /// Spawn `redis-server` on `port` with persistence OFF (no RDB save rules, no AOF) and bound to
    /// loopback only. Returns `None` if `redis-server` is not on PATH (the caller SKIPs).
    fn spawn(port: u16) -> Option<Self> {
        let child = Command::new("redis-server")
            .args([
                "--port",
                &port.to_string(),
                "--bind",
                "127.0.0.1",
                "--save",
                "",
                "--appendonly",
                "no",
                // Keep the child quiet and detached from our stdio so its logs do not interleave
                // with the test output; warnings are not relevant to a wire-compat comparison.
                "--loglevel",
                "warning",
                "--daemonize",
                "no",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .stdin(Stdio::null())
            .spawn()
            .ok()?;
        Some(Self { child, port })
    }
}

impl Drop for RedisServer {
    fn drop(&mut self) {
        // Best-effort: kill the child and reap it so no zombie/orphan survives the test, even on a
        // panic-unwind through an assertion.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Is `redis-server` available on PATH? Used for the skip-without-redis guard.
fn redis_available() -> bool {
    Command::new("redis-server")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

// ===========================================================================
// The comparison policy per corpus step (the NORMALIZER / ALLOWLIST). Each
// variant documents WHY a class of difference is acceptable; `Exact` is the
// default and the strongest assertion.
// ===========================================================================

/// The comparison policy applied to a step's two replies.
///
/// EMPIRICAL CALIBRATION (recorded so this allowlist is not "guessed"): a side-by-side dump of the
/// allowlisted commands against redis 8.x was run while authoring this corpus. It showed that
/// IronCache actually AGREES with Redis on most of the allowlisted classes -- `HGETALL` /
/// `SMEMBERS` / `SINTER` / `SUNION` / `SDIFF` come back in the same order, `TTL` matches to the
/// second -- so the looser policies are CONSERVATIVE, not papering over a divergence. The only
/// classes that genuinely differ are the ones the spec lets differ: `SPOP` picks a different random
/// element, and `SCAN` returns the SAME elements in a different iteration order (the cursor token
/// itself is server-internal). Those are exactly what `SameKind` / `ScanShape` exist to allow.
#[derive(Clone, Copy, Debug)]
enum Cmp {
    /// The replies must be byte-for-byte EQUAL. The strongest assertion; the bulk of the corpus.
    Exact,
    /// Both replies must be ERRORS with the same leading ERROR CODE (the first whitespace-delimited
    /// token, e.g. `WRONGTYPE`, `ERR`). The human text after the code is wording IronCache and
    /// Redis are each free to phrase differently, so we compare only the code. A non-error on
    /// either side is still a failure (the COMMAND must error on both).
    ErrorPrefix,
    /// SCAN-family reply: a 2-element array `[cursor, elements]`. The CURSOR is an opaque,
    /// server-internal token (the two servers iterate their keyspaces differently), so we compare
    /// only the SHAPE: a 2-element array whose 2nd element is itself an array. The elements
    /// themselves are asserted separately by the deterministic full-keyspace probes (KEYS / direct
    /// reads), not here.
    ScanShape,
    /// The reply is a non-error of a given RESP KIND but its concrete value is non-deterministic by
    /// the command's own spec (e.g. `RANDOMKEY`, `SRANDMEMBER key` with no seed agreement). We
    /// assert only that BOTH replied with the same RESP kind and neither errored.
    SameKind,
}

/// The RESP "kind" tag, for [`Cmp::SameKind`] and shape checks (ignores the contained value).
fn kind(r: &Resp) -> &'static str {
    match r {
        Resp::Simple(_) => "simple",
        Resp::Error(_) => "error",
        Resp::Integer(_) => "integer",
        Resp::Bulk(None) | Resp::Null => "nil",
        Resp::Bulk(Some(_)) => "bulk",
        Resp::Array(None) => "nil-array",
        Resp::Array(Some(_)) => "array",
        Resp::Double(_) => "double",
        Resp::Boolean(_) => "boolean",
        Resp::Verbatim(_) => "verbatim",
        Resp::Set(_) => "set",
        Resp::Map(_) => "map",
    }
}

/// The leading error code of an error reply (the first whitespace-delimited token), or `None` if it
/// is not an error.
fn error_code(r: &Resp) -> Option<String> {
    match r {
        Resp::Error(bytes) => {
            let s = String::from_utf8_lossy(bytes);
            Some(s.split_whitespace().next().unwrap_or("").to_owned())
        }
        _ => None,
    }
}

/// A recorded divergence: the command, the two replies, and a human note about how the comparison
/// classified it. Collected for the end-of-run report regardless of pass/fail.
struct Divergence {
    cmd: String,
    iron: Resp,
    redis: Resp,
    note: String,
}

/// Render a command's args for a divergence label (lossy utf8, truncated long values).
fn label(args: &[&[u8]]) -> String {
    args.iter()
        .map(|a| {
            let s = String::from_utf8_lossy(a);
            match s.char_indices().nth(40) {
                Some((end, _)) => format!("{}...", &s[..end]),
                None => s.into_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Apply a step's comparison policy. On a policy-violating mismatch, push a Divergence and return
/// `false` (a FAILURE); on an allowlisted/acceptable difference, return `true` (the test stays
/// green) -- but still record nothing, because acceptable differences are EXPECTED.
fn compare(args: &[&[u8]], iron: &Resp, redis: &Resp, cmp: Cmp, out: &mut Vec<Divergence>) -> bool {
    let cmd = label(args);
    match cmp {
        Cmp::Exact => {
            if iron == redis {
                true
            } else {
                out.push(Divergence {
                    cmd,
                    iron: iron.clone(),
                    redis: redis.clone(),
                    note: "EXACT mismatch (suspected real divergence)".to_owned(),
                });
                false
            }
        }
        Cmp::ErrorPrefix => match (error_code(iron), error_code(redis)) {
            (Some(a), Some(b)) if a == b => true,
            (a, b) => {
                out.push(Divergence {
                    cmd,
                    iron: iron.clone(),
                    redis: redis.clone(),
                    note: format!(
                        "ERROR-PREFIX mismatch: ironcache={a:?} redis={b:?} (both must error with the same code)"
                    ),
                });
                false
            }
        },
        Cmp::ScanShape => {
            let shape_ok = |r: &Resp| {
                matches!(r, Resp::Array(Some(items))
                    if items.len() == 2 && matches!(items[1], Resp::Array(Some(_))))
            };
            if shape_ok(iron) && shape_ok(redis) {
                true
            } else {
                out.push(Divergence {
                    cmd,
                    iron: iron.clone(),
                    redis: redis.clone(),
                    note: "SCAN shape mismatch: expected [cursor, [elements]] on both".to_owned(),
                });
                false
            }
        }
        Cmp::SameKind => {
            if kind(iron) == kind(redis) {
                true
            } else {
                out.push(Divergence {
                    cmd,
                    iron: iron.clone(),
                    redis: redis.clone(),
                    note: format!(
                        "SAME-KIND mismatch: ironcache={} redis={}",
                        kind(iron),
                        kind(redis)
                    ),
                });
                false
            }
        }
    }
}

// ===========================================================================
// The corpus. A flat list of (args, policy) steps applied IN ORDER to both
// servers from a clean keyspace. Order matters: later steps read what earlier
// steps wrote, so the corpus is a deterministic script, not an unordered set.
// ===========================================================================

/// One corpus step: the command args and how to compare the two replies.
struct Step {
    args: Vec<Vec<u8>>,
    cmp: Cmp,
}

/// Build a step from string args (the corpus is ASCII for readability; binary-safety is exercised
/// by the dedicated binary-key/value steps via `bstep`).
fn s(args: &[&str], cmp: Cmp) -> Step {
    Step {
        args: args.iter().map(|a| a.as_bytes().to_vec()).collect(),
        cmp,
    }
}

/// Build a step whose LAST arg is raw bytes (for binary-safe key/value coverage).
fn bstep(head: &[&str], tail: &[u8], cmp: Cmp) -> Step {
    let mut args: Vec<Vec<u8>> = head.iter().map(|a| a.as_bytes().to_vec()).collect();
    args.push(tail.to_vec());
    Step { args, cmp }
}

/// The curated corpus. Grouped by data type + concern; every group starts from keys it creates so
/// the script is self-contained and reproducible.
// The push-per-line form is deliberate: each line is one command + its policy + an inline comment,
// which reads as a script. A `vec![..]` literal would bury those per-step comments.
#[allow(clippy::too_many_lines, clippy::vec_init_then_push)]
fn corpus() -> Vec<Step> {
    use Cmp::{ErrorPrefix, Exact, SameKind, ScanShape};
    let mut v = Vec::new();

    // ----- STRINGS -----
    v.push(s(&["SET", "s:1", "hello"], Exact));
    v.push(s(&["GET", "s:1"], Exact));
    v.push(s(&["GET", "s:missing"], Exact)); // nil bulk on both
    v.push(s(&["STRLEN", "s:1"], Exact));
    v.push(s(&["STRLEN", "s:missing"], Exact)); // 0
    v.push(s(&["APPEND", "s:1", " world"], Exact));
    v.push(s(&["GET", "s:1"], Exact));
    v.push(s(&["GETRANGE", "s:1", "0", "4"], Exact));
    v.push(s(&["GETRANGE", "s:1", "-5", "-1"], Exact)); // negative indices
    v.push(s(&["GETRANGE", "s:1", "100", "200"], Exact)); // out of range -> empty bulk
    v.push(s(&["SETRANGE", "s:1", "6", "WORLD"], Exact));
    v.push(s(&["GET", "s:1"], Exact));
    v.push(s(&["SETRANGE", "s:pad", "5", "x"], Exact)); // zero-pad a missing key
    v.push(s(&["GET", "s:pad"], Exact));
    v.push(s(&["SET", "n:1", "100"], Exact));
    v.push(s(&["INCR", "n:1"], Exact));
    v.push(s(&["INCRBY", "n:1", "10"], Exact));
    v.push(s(&["DECR", "n:1"], Exact));
    v.push(s(&["DECRBY", "n:1", "5"], Exact));
    v.push(s(&["INCRBYFLOAT", "n:1", "1.5"], Exact));
    v.push(s(&["SET", "n:bad", "notanint"], Exact));
    v.push(s(&["INCR", "n:bad"], ErrorPrefix)); // ERR not an integer (wording differs)
    v.push(s(&["SETEX", "s:ex", "100", "v"], Exact));
    v.push(s(&["TTL", "s:ex"], SameKind)); // both ~100; clock skew -> kind only
    v.push(s(&["SETNX", "s:nx", "a"], Exact)); // 1
    v.push(s(&["SETNX", "s:nx", "b"], Exact)); // 0 (exists)
    v.push(s(&["GET", "s:nx"], Exact)); // still "a"
    v.push(s(&["GETSET", "s:nx", "c"], Exact)); // old "a"
    v.push(s(&["GETDEL", "s:nx"], Exact)); // "c"
    v.push(s(&["EXISTS", "s:nx"], Exact)); // 0
    v.push(s(&["MSET", "m:1", "a", "m:2", "b", "m:3", "c"], Exact));
    v.push(s(&["MGET", "m:1", "m:2", "m:3", "m:missing"], Exact)); // last is nil
    v.push(s(&["MSETNX", "m:4", "d", "m:5", "e"], Exact)); // 1 (all new, same shard region)
    v.push(s(&["MSETNX", "m:4", "z", "m:6", "f"], Exact)); // 0 (m:4 exists)
    v.push(s(&["GET", "m:6"], Exact)); // nil (MSETNX was all-or-nothing)
    v.push(s(&["SET", "big", &"A".repeat(50_000)], Exact)); // large value
    v.push(s(&["STRLEN", "big"], Exact));

    // ----- LISTS -----
    v.push(s(&["RPUSH", "l:1", "a", "b", "c", "d"], Exact));
    v.push(s(&["LPUSH", "l:1", "z"], Exact));
    v.push(s(&["LLEN", "l:1"], Exact));
    v.push(s(&["LRANGE", "l:1", "0", "-1"], Exact));
    v.push(s(&["LRANGE", "l:1", "1", "2"], Exact));
    v.push(s(&["LRANGE", "l:1", "-2", "-1"], Exact)); // negative
    v.push(s(&["LRANGE", "l:1", "5", "10"], Exact)); // out of range -> empty array
    v.push(s(&["LINDEX", "l:1", "0"], Exact));
    v.push(s(&["LINDEX", "l:1", "-1"], Exact));
    v.push(s(&["LINDEX", "l:1", "99"], Exact)); // nil
    v.push(s(&["LSET", "l:1", "0", "Z"], Exact));
    v.push(s(&["LSET", "l:1", "99", "x"], ErrorPrefix)); // ERR index out of range
    v.push(s(&["LINSERT", "l:1", "BEFORE", "a", "AA"], Exact));
    v.push(s(&["LINSERT", "l:1", "AFTER", "nope", "x"], Exact)); // -1 (pivot missing)
    v.push(s(&["LRANGE", "l:1", "0", "-1"], Exact));
    v.push(s(&["LREM", "l:1", "1", "AA"], Exact));
    v.push(s(&["RPUSH", "l:src", "1", "2", "3"], Exact));
    v.push(s(&["LMOVE", "l:src", "l:dst", "LEFT", "RIGHT"], Exact));
    v.push(s(&["LRANGE", "l:dst", "0", "-1"], Exact));
    v.push(s(&["LPOP", "l:1"], Exact));
    v.push(s(&["RPOP", "l:1"], Exact));
    v.push(s(&["LPOP", "l:1", "2"], Exact)); // count form
    v.push(s(&["LPOP", "l:missing"], Exact)); // nil
    v.push(s(&["LMPOP", "2", "l:nope", "l:dst", "LEFT"], Exact));
    v.push(s(&["LPUSH"], ErrorPrefix)); // arity

    // ----- HASHES -----
    v.push(s(
        &["HSET", "h:1", "f1", "v1", "f2", "v2", "f3", "v3"],
        Exact,
    ));
    v.push(s(&["HGET", "h:1", "f1"], Exact));
    v.push(s(&["HGET", "h:1", "missing"], Exact)); // nil
    v.push(s(&["HMGET", "h:1", "f1", "missing", "f2"], Exact));
    v.push(s(&["HLEN", "h:1"], Exact));
    v.push(s(&["HEXISTS", "h:1", "f1"], Exact));
    v.push(s(&["HEXISTS", "h:1", "nope"], Exact));
    v.push(s(&["HSTRLEN", "h:1", "f1"], Exact));
    v.push(s(&["HDEL", "h:1", "f3"], Exact));
    v.push(s(&["HSET", "h:n", "ctr", "10"], Exact));
    v.push(s(&["HINCRBY", "h:n", "ctr", "5"], Exact));
    v.push(s(&["HINCRBYFLOAT", "h:n", "ctr", "0.5"], Exact));
    v.push(s(&["HRANDFIELD", "h:1", "1"], SameKind)); // unseeded order -> kind only
    v.push(s(&["HGETALL", "h:1"], SameKind)); // field order not guaranteed equal -> kind only

    // ----- SETS -----
    v.push(s(&["SADD", "set:a", "1", "2", "3", "4"], Exact));
    v.push(s(&["SADD", "set:a", "2"], Exact)); // 0 (dup)
    v.push(s(&["SCARD", "set:a"], Exact));
    v.push(s(&["SISMEMBER", "set:a", "3"], Exact));
    v.push(s(&["SISMEMBER", "set:a", "99"], Exact));
    v.push(s(&["SADD", "set:b", "3", "4", "5", "6"], Exact));
    v.push(s(&["SREM", "set:a", "1"], Exact));
    v.push(s(&["SMEMBERS", "set:a"], SameKind)); // unordered -> kind only
    v.push(s(&["SINTER", "set:a", "set:b"], SameKind)); // unordered
    v.push(s(&["SUNION", "set:a", "set:b"], SameKind));
    v.push(s(&["SDIFF", "set:a", "set:b"], SameKind));
    v.push(s(&["SPOP", "set:a"], SameKind)); // random element -> kind only

    // ----- ZSETS -----
    v.push(s(&["ZADD", "z:1", "1", "a", "2", "b", "3", "c"], Exact));
    v.push(s(&["ZADD", "z:1", "5", "a"], Exact)); // 0 (update, not add)
    v.push(s(&["ZSCORE", "z:1", "b"], Exact));
    v.push(s(&["ZSCORE", "z:1", "missing"], Exact)); // nil
    v.push(s(&["ZRANK", "z:1", "b"], Exact));
    v.push(s(&["ZRANK", "z:1", "missing"], Exact)); // nil
    v.push(s(&["ZCARD", "z:1"], Exact));
    v.push(s(&["ZCOUNT", "z:1", "1", "3"], Exact));
    v.push(s(&["ZRANGE", "z:1", "0", "-1"], Exact)); // sorted -> deterministic order
    v.push(s(&["ZRANGE", "z:1", "0", "-1", "WITHSCORES"], Exact));
    v.push(s(&["ZRANGEBYSCORE", "z:1", "2", "5"], Exact));
    v.push(s(&["ZRANGEBYSCORE", "z:1", "-inf", "+inf"], Exact));
    v.push(s(&["ZINCRBY", "z:1", "1.5", "c"], Exact));
    v.push(s(&["ZPOPMIN", "z:1"], Exact)); // deterministic: the single min
    v.push(s(&["ZPOPMAX", "z:1"], Exact));
    v.push(s(&["ZADD", "z:2", "1", "x", "2", "y"], Exact));
    v.push(s(&["ZMPOP", "1", "z:2", "MIN"], Exact));

    // ----- NUMBERS -----
    // How a score is written depends on what number it is, and not every text is one.
    for score in [
        "100000000",
        "-100000000",
        "1735300000000",
        "1e16",
        "4e18",
        "5e18",
        "-1.25e20",
        "1e100",
        "1e-7",
        "0.00001",
        "123456789.125",
        "inf",
        "1e400",
        "1e-400",
        "1e",
        "nan",
    ] {
        v.push(s(&["ZADD", "num:z", score, score], Exact));
        v.push(s(&["ZSCORE", "num:z", score], Exact));
    }
    v.push(s(&["ZSCAN", "num:z", "0"], Exact)); // a small one comes as a whole and in order
    v.push(s(&["SET", "num:s", "text"], Exact));
    v.push(s(&["RPUSH", "num:l", "a", "b"], Exact));
    for number in [
        "010",
        "+5",
        "-0",
        " 5",
        "1.5",
        "x",
        "",
        "9223372036854775808",
    ] {
        for command in [
            &["EXPIRE", "num:s", number][..],
            &["SET", "num:s", "v", "EX", number],
            &["GETEX", "num:s", "PX", number],
            &["SETBIT", "num:s", number, "1"],
            &["LPOP", "num:l", number],
            &["LREM", "num:l", number, "a"],
            &["SPOP", "num:none", number],
            &["SORT", "num:l", "LIMIT", number, "1", "ALPHA"],
            &["COPY", "num:s", "num:t", "DB", number],
            &["HEXPIRE", "num:none", number, "FIELDS", "1", "f"],
            &["HINCRBY", "num:none", "f", number],
            &["SELECT", number],
            &["SWAPDB", "0", number],
            &["HELLO", number],
        ] {
            v.push(s(command, Exact));
        }
    }
    v.push(s(&["HINCRBYFLOAT", "num:none", "f", "inf"], Exact));
    // On a Mac, the largest floats that Redis can have are no better than an f64.
    if !cfg!(target_os = "macos") {
        for (number, more) in [
            ("0.1", "0.2"),
            ("-1.1", "2.2"),
            ("9223372036854775807", "0"),
            ("1e18", "1"),
            ("0.12345678901234567", "1e-17"),
            ("3.14159265358979323846", "0"),
            ("1e-18", "2e-18"),
        ] {
            v.push(s(&["SET", "num:f", number], Exact));
            v.push(s(&["INCRBYFLOAT", "num:f", more], Exact));
            v.push(s(&["GET", "num:f"], Exact));
            v.push(s(&["HSET", "num:h", "f", number], Exact));
            v.push(s(&["HINCRBYFLOAT", "num:h", "f", more], Exact));
        }
    }
    // What does not fit is no score and no weight, but it can be the bound of a range.
    v.push(s(&["ZINCRBY", "num:z", "1e400", "1e16"], Exact));
    v.push(s(&["ZUNION", "1", "num:z", "WEIGHTS", "1e400"], Exact));
    v.push(s(&["ZCOUNT", "num:z", "(-1e400", "1e400"], Exact));
    v.push(s(&["ZCOUNT", "num:z", "-1e400", "(1e400"], Exact));
    v.push(s(&["RPUSH", "num:large", "1", "1e400"], Exact));
    v.push(s(&["SORT", "num:large"], Exact));

    // ----- SORTED SETS TOGETHER -----
    // Which of the products is no number, and the order in which the others are added up, decide about the
    // score. There are three sources with 4, 6 and 8 members, and a plain set.
    let mut ask = |command: &str| {
        let words: Vec<&str> = command.split(' ').collect();
        v.push(s(&words, Exact));
    };
    ask("ZADD sum:few 1 a 2 b 0.1 c inf m");
    ask("ZADD sum:more 3 a -inf m 0.2 c 5 d 0 e 1e16 g");
    ask("ZADD sum:most 1e16 a 1 b 0.3 c 4 m 7 f -inf x -1e16 g 1 h");
    ask("SADD sum:set a m x");
    for command in ["ZUNION", "ZINTER", "ZDIFF"] {
        for sources in [
            "2 sum:few sum:more",
            "2 sum:most sum:few",
            "3 sum:most sum:more sum:few",
            "3 sum:set sum:none sum:most",
            "3 sum:few sum:set sum:most",
            "3 sum:few sum:more sum:few",
            "3 sum:more sum:few sum:few",
        ] {
            ask(&format!("{command} {sources} WITHSCORES"));
            ask(&format!("{command}STORE sum:to {sources}"));
            ask("ZRANGE sum:to 0 -1 WITHSCORES");
            if command == "ZDIFF" {
                continue;
            }
            let weights = [["0", "1", "1"], ["1", "0", "-1"], ["inf", "-1", "0.1"]];
            for weights in weights.map(|weights| weights[..sources[..1].parse().unwrap()].join(" "))
            {
                for aggregate in ["SUM", "MIN", "MAX"] {
                    ask(&format!(
                        "{command} {sources} WEIGHTS {weights} AGGREGATE {aggregate} WITHSCORES"
                    ));
                }
            }
        }
    }
    ask("ZINTERCARD 3 sum:few sum:set sum:most");
    ask("ZINTERCARD 3 sum:few sum:set sum:most LIMIT 1");
    ask("ZINTERCARD 3 sum:few sum:most sum:few");
    // The types of the keys come before the options.
    ask("SET sum:text v");
    for wrong in [
        "ZUNION 2 sum:few sum:text WEIGHTS x",
        "ZINTER 2 sum:none sum:text",
        "ZDIFF 2 sum:none sum:text AGGREGATE",
        "ZINTERCARD 2 sum:few sum:text LIMIT -1",
        "ZUNIONSTORE sum:to 2 sum:few sum:text WITHSCORES",
        "ZUNION 2 sum:few sum:more WEIGHTS 1",
        "ZUNION 2 sum:few sum:more WEIGHTS 1 x",
        "ZDIFF 2 sum:few sum:more WEIGHTS 1 1",
        "ZINTERSTORE sum:to 2 sum:few sum:more WITHSCORES",
        "ZINTERCARD 2 sum:few sum:more LIMIT x",
        "ZUNION 3 sum:few sum:more",
        "ZUNION 0 sum:few",
        "ZUNION x sum:few",
    ] {
        ask(wrong);
    }

    // ----- TIMES TO LIVE -----
    // Options that make sense, and others. After each command both servers say what is there, and whether it
    // has a time to live. (There is no `PX 9223372036854775807`: Redis adds that up without a look whether it
    // fits.)
    let mut ask = |command: &str| {
        let words: Vec<&str> = command.split_whitespace().collect();
        v.push(s(&words, Exact));
    };
    for options in [
        "",
        "EX 100",
        "EX 0",
        "EX -1",
        "PX -1",
        "EXAT 1",
        "EXAT 0",
        "PXAT 99999999999999",
        "EX x",
        "PX 1e3",
        "EX",
        "EX 9223372036854776",
        "EX 100 EX 200",
        "EX x EX 100",
        "EX 100 EX x",
        "EX 100 PX 100",
        "EX 0 NO",
        "KEEPTTL",
        "KEEPTTL KEEPTTL",
        "KEEPTTL EX 100",
        "EX 100 KEEPTTL",
        "PERSIST",
        "PERSIST PERSIST",
        "PERSIST EX x",
        "NX",
        "NX NX",
        "XX EX 100 XX",
        "NX XX",
        "GET GET",
        "XX GET EX 0",
    ] {
        for key in ["ttl:s", "ttl:l", "ttl:none"] {
            for start in [format!("GETEX {key}"), format!("SET {key} new")] {
                ask("DEL ttl:s ttl:l ttl:none");
                ask("SET ttl:s text EX 1000");
                ask("RPUSH ttl:l a");
                ask(&format!("{start} {options}"));
                ask(&format!("TYPE {key}"));
                ask(&format!("PERSIST {key}"));
            }
        }
    }
    ask("HSET ttl:h f 1");
    for key in ["ttl:s", "ttl:h", "ttl:none"] {
        for command in ["EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"] {
            for arguments in [
                "x",
                "x NO",
                "x NX XX",
                "x GT LT",
                "x NX",
                "9223372036854775807 NO",
                "99999999999 GT GT",
                "99999999999 NX NX",
            ] {
                ask(&format!("{command} {key} {arguments}"));
                ask(&format!("PERSIST {key}"));
            }
        }
        for (command, arguments) in [
            ("HEXPIRE", "x FIELDS 1 f"),
            ("HPEXPIRE", "-1 FIELDS 1 f"),
            ("HEXPIREAT", "99999999999 FIELDS 1 f"),
            ("HPEXPIREAT", "100 FIELDS 0 f"),
            ("HPEXPIREAT", "100 NO 1 f"),
            ("HTTL", "FIELDS 0 f"),
            ("HPTTL", "FIELDS 2 f"),
            ("HEXPIRETIME", "NO 1 f"),
            ("HPEXPIRETIME", "FIELDS x f"),
            ("HPERSIST", "FIELDS 2 f"),
            ("HPERSIST", "NO 1 f"),
        ] {
            ask(&format!("{command} {key} {arguments}"));
        }
    }

    // ----- PARTS OF STRINGS -----
    // From the beginning, from the end, and from beyond both.
    let mut ask = |command: &str| {
        let words: Vec<&str> = command.split(' ').collect();
        v.push(s(&words, Exact));
    };
    ask("SET part:some hello");
    ask("SET part:one a");
    ask("SET part:number 1234567");
    ask("SET part:none ");
    ask("RPUSH part:list a");
    let places = [
        -100, -41, -40, -9, -8, -6, -5, -4, -1, 0, 1, 4, 5, 39, 40, 100,
    ];
    for key in [
        "part:some",
        "part:one",
        "part:number",
        "part:none",
        "part:no",
    ] {
        for start in places {
            for bit in ["0", "1"] {
                ask(&format!("BITPOS {key} {bit} {start}"));
            }
            for end in places {
                ask(&format!("GETRANGE {key} {start} {end}"));
                for unit in ["", " BYTE", " BIT"] {
                    ask(&format!("BITCOUNT {key} {start} {end}{unit}"));
                    ask(&format!("BITPOS {key} 0 {start} {end}{unit}"));
                    ask(&format!("BITPOS {key} 1 {start} {end}{unit}"));
                }
            }
        }
        ask(&format!("BITCOUNT {key}"));
        ask(&format!("BITPOS {key} 0"));
        ask(&format!("BITPOS {key} 1"));
    }
    for key in ["part:some", "part:list", "part:no"] {
        for wrong in [
            "BITCOUNT KEY 0",
            "BITCOUNT KEY x 0",
            "BITCOUNT KEY 0 x",
            "BITCOUNT KEY 0 x NO",
            "BITCOUNT KEY 0 1 NO",
            "BITCOUNT KEY 0 1 BIT 1",
            "BITPOS KEY 2",
            "BITPOS KEY x 1 2 BIT 3",
            "BITPOS KEY 2 1 2 BIT 3",
            "BITPOS KEY 1 1 2 BIT 3",
            "BITPOS KEY 1 x x NO",
            "BITPOS KEY 1 0 x NO",
            "BITPOS KEY 1 0 x BIT",
            "BITPOS KEY 1 x",
            "GETRANGE KEY x 1",
            "GETRANGE KEY 1 x",
            "GETRANGE KEY 1 2",
        ] {
            ask(&wrong.replace("KEY", key));
        }
    }

    // ----- BITMAPS -----
    v.push(s(&["SETBIT", "bit:1", "7", "1"], Exact));
    v.push(s(&["GETBIT", "bit:1", "7"], Exact));
    v.push(s(&["GETBIT", "bit:1", "100"], Exact)); // beyond -> 0
    v.push(s(&["SETBIT", "bit:1", "0", "1"], Exact));
    v.push(s(&["BITCOUNT", "bit:1"], Exact));
    v.push(s(&["BITCOUNT", "bit:1", "0", "0"], Exact));
    v.push(s(&["SET", "bit:a", "abc"], Exact));
    v.push(s(&["SET", "bit:b", "abd"], Exact));
    v.push(s(&["BITOP", "AND", "bit:and", "bit:a", "bit:b"], Exact));
    v.push(s(&["GET", "bit:and"], Exact));
    v.push(s(&["BITOP", "XOR", "bit:xor", "bit:a", "bit:b"], Exact));
    v.push(s(&["GET", "bit:xor"], Exact));
    let twice = ["BITOP", "XOR", "bit:xor", "bit:a", "bit:b", "bit:a"];
    v.push(s(&twice, Exact));
    v.push(s(&["GET", "bit:xor"], Exact));

    // ----- HYPERLOGLOG -----
    v.push(s(&["PFADD", "hll:1", "a", "b", "c", "d", "e"], Exact));
    v.push(s(&["PFADD", "hll:1", "a"], Exact)); // 0 (no cardinality change)
    v.push(s(&["PFCOUNT", "hll:1"], Exact)); // small-card exactness -> deterministic estimate
    v.push(s(&["PFADD", "hll:2", "c", "d", "e", "f", "g"], Exact));
    v.push(s(&["PFMERGE", "hll:m", "hll:1", "hll:2"], Exact));
    v.push(s(&["PFCOUNT", "hll:m"], Exact));
    v.push(s(&["PFCOUNT", "hll:1", "hll:2", "hll:1"], Exact));

    // ----- GENERIC / KEYSPACE -----
    v.push(s(&["SET", "g:1", "v"], Exact));
    v.push(s(&["TYPE", "g:1"], Exact));
    v.push(s(&["TYPE", "l:src"], Exact));
    v.push(s(&["TYPE", "missing"], Exact)); // +none
    v.push(s(&["EXISTS", "g:1", "g:1", "missing"], Exact)); // counts dups -> 2
    v.push(s(&["EXPIRE", "g:1", "1000"], Exact));
    v.push(s(&["TTL", "g:1"], SameKind)); // ~1000; clock-skew -> kind only
    v.push(s(&["PERSIST", "g:1"], Exact)); // 1
    v.push(s(&["TTL", "g:1"], Exact)); // -1 now (no expiry); deterministic
    v.push(s(&["TTL", "missing"], Exact)); // -2 (no key)
    v.push(s(&["SET", "g:rn", "v"], Exact));
    v.push(s(&["RENAME", "g:rn", "g:rn2"], Exact));
    v.push(s(&["EXISTS", "g:rn"], Exact)); // 0
    v.push(s(&["GET", "g:rn2"], Exact));
    v.push(s(&["RENAME", "missing", "x"], ErrorPrefix)); // ERR no such key
    v.push(s(&["SET", "g:cp", "src"], Exact));
    v.push(s(&["COPY", "g:cp", "g:cp2"], Exact)); // 1
    v.push(s(&["GET", "g:cp2"], Exact));
    v.push(s(&["DEL", "g:cp", "g:cp2"], Exact)); // 2
    // Some of these strings were changed where they are, and are `raw` although they are short.
    for key in ["s:1", "s:pad", "n:1", "bit:1", "bit:a", "bit:and", "hll:1"] {
        v.push(s(&["OBJECT", "ENCODING", key], Exact));
    }
    for key in ["l:src", "h:1", "set:a", "z:1"] {
        v.push(s(&["OBJECT", "ENCODING", key], Exact));
    }
    v.push(s(&["SCAN", "0"], ScanShape)); // cursor + element order are server-internal
    v.push(s(&["SCAN", "0", "MATCH", "s:*"], ScanShape));
    v.push(s(&["SCAN", "0", "COUNT", "100"], ScanShape));
    v.push(s(&["HSCAN", "h:1", "0"], ScanShape));
    v.push(s(&["SSCAN", "set:a", "0"], ScanShape));
    v.push(s(&["ZSCAN", "z:2", "0"], ScanShape));

    // ----- WRONGTYPE matrix (operate on the wrong kind of value) -----
    v.push(s(&["SET", "wt:str", "x"], Exact));
    v.push(s(&["RPUSH", "wt:list", "a"], Exact));
    v.push(s(&["LPUSH", "wt:str", "x"], ErrorPrefix)); // list op on string
    v.push(s(&["GET", "wt:list"], ErrorPrefix)); // string op on list
    v.push(s(&["HSET", "wt:str", "f", "v"], ErrorPrefix)); // hash op on string
    v.push(s(&["SADD", "wt:str", "x"], ErrorPrefix)); // set op on string
    v.push(s(&["ZADD", "wt:str", "1", "a"], ErrorPrefix)); // zset op on string
    v.push(s(&["INCR", "wt:list"], ErrorPrefix)); // numeric op on list

    // ----- ARITY / unknown-arg errors -----
    v.push(s(&["SET", "onlykey"], ErrorPrefix)); // missing value
    v.push(s(&["GET"], ErrorPrefix)); // missing key
    v.push(s(&["EXPIRE", "g:1"], ErrorPrefix)); // missing seconds
    v.push(s(&["HSET", "h:x", "f"], ErrorPrefix)); // odd field/value count

    // ----- nil-vs-empty distinctions -----
    v.push(s(&["LRANGE", "no:list", "0", "-1"], Exact)); // EMPTY array (not nil)
    v.push(s(&["SMEMBERS", "no:set"], Exact)); // EMPTY array
    v.push(s(&["HGETALL", "no:hash"], Exact)); // EMPTY array (map)
    v.push(s(&["GET", "no:str"], Exact)); // nil BULK
    v.push(s(&["LPOP", "no:list"], Exact)); // nil

    // ----- SORT (numeric + ALPHA + LIMIT; documented gaps BY/GET are excluded) -----
    v.push(s(&["RPUSH", "sort:n", "3", "1", "2"], Exact));
    v.push(s(&["SORT", "sort:n"], Exact));
    v.push(s(&["SORT", "sort:n", "DESC"], Exact));
    v.push(s(&["SORT", "sort:n", "LIMIT", "0", "2"], Exact));
    v.push(s(&["RPUSH", "sort:a", "banana", "apple", "cherry"], Exact));
    v.push(s(&["SORT", "sort:a", "ALPHA"], Exact));
    v.push(s(
        &["SORT", "sort:a", "ALPHA", "DESC", "LIMIT", "0", "2"],
        Exact,
    ));

    // ----- TRANSACTIONS (MULTI/EXEC + WATCH) -----
    v.push(s(&["MULTI"], Exact));
    v.push(s(&["SET", "tx:1", "v1"], Exact)); // +QUEUED
    v.push(s(&["INCR", "tx:ctr"], Exact)); // +QUEUED
    v.push(s(&["LPUSH", "tx:1", "x"], Exact)); // +QUEUED (the WRONGTYPE surfaces at EXEC)
    v.push(s(&["EXEC"], SameKind)); // array of per-cmd replies incl an in-array error
    v.push(s(&["GET", "tx:1"], Exact)); // "v1" (the SET ran)
    v.push(s(&["GET", "tx:ctr"], Exact)); // "1"
    v.push(s(&["MULTI"], Exact));
    v.push(s(&["SET", "tx:2", "v2"], Exact)); // +QUEUED
    v.push(s(&["DISCARD"], Exact)); // +OK
    v.push(s(&["EXISTS", "tx:2"], Exact)); // 0 (discarded)
    v.push(s(&["EXEC"], ErrorPrefix)); // ERR EXEC without MULTI
    v.push(s(&["WATCH", "w:1"], Exact)); // +OK
    v.push(s(&["UNWATCH"], Exact)); // +OK

    // ----- What a Redis before 7.0 DUMPs -----
    // Its lists, small hashes and small sorted sets are ziplists.
    let list = b"\x0a\x30\x30\0\0\0\x25\0\0\0\x08\0\0\xc0\x01\0\x04\xc0\x02\0\x04\xc0\x03\0\x04\x01a\x03\x01b\x03\x01c\
        \x03\xd0\xa0\x86\x01\0\x06\xe0\0\xbc\xa0\x65\x01\0\0\0\xff\x09\0\xb2\x72\x24\x4e\xe4\x04\xc2\xec";
    v.push(bstep(&["RESTORE", "old:list", "0"], list, Exact));
    v.push(s(&["LRANGE", "old:list", "0", "-1"], Exact));
    let quicklist =
        b"\x0e\x01\x2e\x2e\0\0\0\x26\0\0\0\x05\0\0\x05xxxxx\x07\x05xxxxx\x07\x05xxxxx\x07\x05xxxxx\
        \x07\x05xxxxx\xff\x09\0\x76\x33\x9f\xaf\xdd\x76\x48\xa7";
    v.push(bstep(&["RESTORE", "old:quicklist", "0"], quicklist, Exact));
    v.push(s(&["LRANGE", "old:quicklist", "0", "-1"], Exact));
    let hash = b"\x0d\x20\x20\0\0\0\x1b\0\0\0\x06\0\0\x01a\x03\xc0\x01\0\x04\x01b\x03\xc0\x02\0\x04\x01c\x03\xc0\
        \x03\0\xff\x09\0\xd8\xd4\x37\x72\x83\x8b\x02\x36";
    v.push(bstep(&["RESTORE", "old:hash", "0"], hash, Exact));
    v.push(s(&["HGETALL", "old:hash"], Exact));
    let sorted_set =
        b"\x0c\x20\x20\0\0\0\x1b\0\0\0\x06\0\0\x01a\x03\xc0\x01\0\x04\x01b\x03\xc0\x02\0\x04\x01c\
        \x03\xc0\x03\0\xff\x09\0\x12\xa0\x5e\xf6\x73\x78\xfd\x4c";
    v.push(bstep(&["RESTORE", "old:zset", "0"], sorted_set, Exact));
    v.push(s(&["ZRANGE", "old:zset", "0", "-1", "WITHSCORES"], Exact));

    // ----- BINARY-SAFE keys / values -----
    // A binary VALUE under an ASCII key (NUL + high bytes must round-trip intact).
    v.push(bstep(&["SET", "bin:val"], &[0u8, 1, 2, 255, b'a'], Exact));
    v.push(s(&["GET", "bin:val"], Exact));
    v.push(s(&["STRLEN", "bin:val"], Exact));
    // A non-utf8 KEY (bytes that are not valid utf8) -- keys are byte strings, not text.
    v.push(Step {
        args: vec![b"SET".to_vec(), vec![0u8, 159, 146, 150], b"v".to_vec()],
        cmp: Exact,
    });
    v.push(Step {
        args: vec![b"GET".to_vec(), vec![0u8, 159, 146, 150]],
        cmp: Exact,
    });
    v.push(Step {
        args: vec![b"STRLEN".to_vec(), vec![0u8, 159, 146, 150]],
        cmp: Exact,
    });

    // ----- REPLY TYPES -----
    // An array in RESP2 can be a set, a map, or an array of pairs in RESP3, and a bulk string a number or a
    // text. Which one it is can depend on the options.
    v.push(s(&["SADD", "t:s", "a", "b", "c"], Exact));
    v.push(s(&["SPOP", "t:s", "0"], Exact)); // a set, also if it is empty
    v.push(s(&["SPOP", "no:set", "2"], Exact));
    v.push(s(&["SPOP", "t:s", "2"], SameKind));
    v.push(s(&["SRANDMEMBER", "t:s", "1"], SameKind)); // no set: a negative count repeats members
    v.push(s(&["SRANDMEMBER", "no:set", "1"], Exact));
    v.push(s(&["SUNION", "no:set", "no:set2"], Exact));
    v.push(s(&["SMISMEMBER", "set:b", "3", "99"], Exact));
    v.push(s(&["HSET", "t:h", "f", "1"], Exact));
    v.push(s(&["HGETALL", "t:h"], Exact)); // a map
    v.push(s(&["HRANDFIELD", "t:h", "1", "WITHVALUES"], Exact)); // pairs
    v.push(s(&["HRANDFIELD", "t:h", "1"], Exact));
    v.push(s(&["HRANDFIELD", "no:hash"], Exact)); // nil
    v.push(s(
        &["ZADD", "t:z", "1", "a", "2.5", "b", "3", "c", "4", "d"],
        Exact,
    ));
    v.push(s(&["ZADD", "t:z", "INCR", "0.5", "c"], Exact)); // a double
    v.push(s(&["ZADD", "t:z", "XX", "INCR", "1", "none"], Exact)); // nil
    v.push(s(&["ZMSCORE", "t:z", "c", "none"], Exact));
    v.push(s(&["ZRANK", "t:z", "c", "WITHSCORE"], Exact));
    v.push(s(&["ZRANK", "t:z", "none", "WITHSCORE"], Exact)); // a nil array
    v.push(s(&["ZREVRANGE", "t:z", "0", "1", "WITHSCORES"], Exact)); // pairs
    v.push(s(&["ZUNION", "2", "t:z", "no:z", "WITHSCORES"], Exact));
    v.push(s(&["ZDIFF", "1", "t:z"], Exact));
    v.push(s(&["ZRANDMEMBER", "t:z", "1", "WITHSCORES"], SameKind));
    v.push(s(&["ZSCAN", "t:z", "0"], Exact)); // the scores are strings here
    v.push(s(&["ZPOPMIN", "t:z", "1"], Exact)); // pairs with a count, else a member and its score
    v.push(s(&["ZPOPMIN", "t:z"], Exact));
    v.push(s(&["ZPOPMAX", "t:z"], Exact));
    v.push(s(&["ZPOPMIN", "no:z"], Exact));
    v.push(s(&["ZPOPMAX", "no:z", "1"], Exact));
    v.push(s(&["BZPOPMIN", "t:z", "1"], Exact)); // the last one, with its key
    v.push(s(&["CONFIG", "GET", "maxmemory-samples"], SameKind)); // a map
    v.push(s(&["CONFIG", "GET", "no-such-setting"], Exact));
    v.push(s(&["CLIENT", "TRACKINGINFO"], Exact));
    v.push(s(&["ACL", "GETUSER", "default"], SameKind));
    v.push(s(&["ACL", "GETUSER", "nobody"], Exact)); // nil
    v.push(s(&["COMMAND", "DOCS", "get"], SameKind));
    v.push(s(&["MEMORY", "STATS"], SameKind));
    v.push(s(&["PUBSUB", "NUMSUB", "channel"], Exact));
    // These are texts for people.
    v.push(s(&["INFO"], SameKind));
    v.push(s(&["INFO", "server"], SameKind));
    v.push(s(&["CLIENT", "LIST"], SameKind));
    v.push(s(&["CLIENT", "INFO"], SameKind));
    v.push(s(&["MEMORY", "DOCTOR"], SameKind));
    v.push(s(&["LATENCY", "DOCTOR"], SameKind));
    v.push(s(&["LOLWUT"], SameKind));

    // ----- PING / ECHO (simple-string + bulk identity, no server-identity fields) -----
    v.push(s(&["PING"], Exact)); // +PONG
    v.push(s(&["PING", "hello"], Exact)); // bulk echo
    v.push(s(&["ECHO", "roundtrip"], Exact));

    v
}

// ===========================================================================
// DUMP / RESTORE cross-server interop (#129; #242 part 2 for the HLL case).
// ===========================================================================

/// Extract the bytes of a bulk-string reply, or `None` (a nil/error/other reply).
fn bulk_bytes(r: &Resp) -> Option<Vec<u8>> {
    match r {
        Resp::Bulk(Some(b)) => Some(b.clone()),
        _ => None,
    }
}

/// Extract the members of a `SMEMBERS` reply as a SORTED list of byte-vectors (order-independent
/// membership comparison), or `None` if the reply is not an array of bulk strings.
fn sorted_members(r: &Resp) -> Option<Vec<Vec<u8>>> {
    match r {
        Resp::Array(Some(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                match it {
                    Resp::Bulk(Some(b)) => out.push(b.clone()),
                    _ => return None,
                }
            }
            out.sort();
            Some(out)
        }
        _ => None,
    }
}

/// Extract an `HGETALL` reply (a FLAT field/value array in RESP2) as a SORTED list of `(field, value)`
/// byte-pairs (order-independent comparison), or `None` if the reply is not an even-length array of
/// bulk strings.
fn sorted_pairs(r: &Resp) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    match r {
        Resp::Array(Some(items)) if items.len() % 2 == 0 => {
            let mut flat = Vec::with_capacity(items.len());
            for it in items {
                match it {
                    Resp::Bulk(Some(b)) => flat.push(b.clone()),
                    _ => return None,
                }
            }
            let mut out: Vec<(Vec<u8>, Vec<u8>)> = flat
                .chunks_exact(2)
                .map(|c| (c[0].clone(), c[1].clone()))
                .collect();
            out.sort();
            Some(out)
        }
        _ => None,
    }
}

/// Prove the DUMP serialization blob interoperates in BOTH directions: `SET`/`PFADD` a value on the
/// SOURCE server, `DUMP` it, `RESTORE` the blob on the DESTINATION server, and read it back -- it must
/// equal the source value. Runs for plain / integer-looking (redis int-encodes) / binary / long
/// (redis LZF-compresses) strings, and for a HyperLogLog (a string type: this closes #242 part 2 --
/// an HLL DUMPed on one server RESTOREs + PFCOUNTs identically on the other). Returns the number of
/// comparisons made; a mismatch is pushed onto `div` (failing the test via the shared assertion).
fn dump_restore_interop(iron: &mut Client, rds: &mut Client, div: &mut Vec<Divergence>) -> usize {
    let mut compared = 0usize;

    // ---- STRING values (GET must round-trip both directions). ----
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("plain", b"a short readable value".to_vec()),
        ("int", b"12345".to_vec()), // redis int-encodes this on DUMP; IronCache must decode it
        ("bin", vec![0u8, 159, 146, 150, 0, 7, 255]), // non-utf8 bytes
        ("long", vec![b'a'; 400]),  // > 20 bytes + compressible: redis LZF-encodes; must decompress
    ];
    // (label, source client, dest client)
    for (tag, val) in &cases {
        for dir in ["r2i", "i2r"] {
            let (src, dst): (&mut Client, &mut Client) = if dir == "r2i" {
                (rds, iron)
            } else {
                (iron, rds)
            };
            let src_key = format!("dr:{tag}:{dir}:src").into_bytes();
            let dst_key = format!("dr:{tag}:{dir}:dst").into_bytes();
            src.cmd(&[b"SET", &src_key, val]);
            let Some(blob) = bulk_bytes(&src.cmd(&[b"DUMP", &src_key])) else {
                div.push(Divergence {
                    cmd: format!("DUMP dr:{tag} ({dir})"),
                    iron: Resp::Null,
                    redis: Resp::Null,
                    note: "DUMP did not return a bulk blob".to_owned(),
                });
                continue;
            };
            let restore = dst.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
            let got = dst.cmd(&[b"GET", &dst_key]);
            compared += 1;
            let want = Resp::Bulk(Some(val.clone()));
            if got != want {
                div.push(Divergence {
                    cmd: format!(
                        "DUMP/RESTORE round-trip dr:{tag} ({dir}); RESTORE said {restore:?}"
                    ),
                    iron: got,
                    redis: want,
                    note:
                        "a blob one server emitted did not RESTORE to the same value on the other"
                            .to_owned(),
                });
            }
        }
    }

    // ---- HyperLogLog (#242 part 2): a HLL is a string type, so DUMP/RESTORE moves its bytes; the
    // restored HLL must PFCOUNT identically to the source's. Both servers use the same MurmurHash64A
    // + estimator, so for a fixed element set the counts are exactly equal. We cover BOTH internal
    // encodings: a SPARSE HLL (5 elements, well under the ~3000-byte sparse cap) and a DENSE HLL (a
    // large element set that forces promotion), because the dense 6-bit-packed register layout is a
    // different code path than sparse and must ALSO be byte-compatible with redis. ----
    // The dense element set (one PFADD, many distinct elements) exceeds hll-sparse-max-bytes so both
    // servers promote to the dense encoding before the DUMP.
    let dense_elems: Vec<Vec<u8>> = (0..1500)
        .map(|i| format!("elem-{i}").into_bytes())
        .collect();
    for (enc, elems) in [
        ("sparse", (b'a'..=b'e').map(|byte| vec![byte]).collect()),
        ("dense", dense_elems),
    ] {
        for dir in ["r2i", "i2r"] {
            let (src, dst): (&mut Client, &mut Client) = if dir == "r2i" {
                (rds, iron)
            } else {
                (iron, rds)
            };
            let src_key = format!("dr:hll:{enc}:{dir}:src").into_bytes();
            let dst_key = format!("dr:hll:{enc}:{dir}:dst").into_bytes();
            let mut pfadd: Vec<&[u8]> = vec![b"PFADD", &src_key];
            pfadd.extend(elems.iter().map(std::vec::Vec::as_slice));
            src.cmd(&pfadd);
            let src_count = src.cmd(&[b"PFCOUNT", &src_key]);
            let Some(blob) = bulk_bytes(&src.cmd(&[b"DUMP", &src_key])) else {
                div.push(Divergence {
                    cmd: format!("DUMP hll {enc} ({dir})"),
                    iron: Resp::Null,
                    redis: Resp::Null,
                    note: "HLL DUMP did not return a bulk blob".to_owned(),
                });
                continue;
            };
            dst.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
            let dst_count = dst.cmd(&[b"PFCOUNT", &dst_key]);
            compared += 1;
            if dst_count != src_count {
                div.push(Divergence {
                    cmd: format!("HLL {enc} DUMP/RESTORE + PFCOUNT ({dir})"),
                    iron: dst_count,
                    redis: src_count,
                    note: format!("a {enc} HLL DUMPed on one server did not PFCOUNT identically after RESTORE on the other (#242 part 2)"),
                });
            }
        }
    }

    // SET, HASH, ZSET, and LIST values are SEPARATE helpers (below): they do not fit the simple
    // SET/GET bidirectional loop above (each needs its own build + read-back commands). All four
    // aggregate DUMP encoders are now implemented on IronCache, so each check runs BOTH directions
    // (redis DUMP -> IronCache RESTORE and IronCache DUMP -> redis RESTORE).
    compared += set_dump_restore_interop(iron, rds, div);
    compared += hash_dump_restore_interop(iron, rds, div);
    compared += hash_field_ttl_dump_restore_interop(iron, rds, div);
    compared += our_field_ttls_in_redis(iron, rds, div);
    compared += zset_dump_restore_interop(iron, rds, div);
    compared += list_dump_restore_interop(iron, rds, div);

    compared
}

/// The SET half of the DUMP/RESTORE parity check (#612 SET). BIDIRECTIONAL now that DUMP(set) is
/// implemented. r2i (real-Redis DUMP -> IronCache RESTORE) forces each of redis's three set encodings
/// and asserts the RESTOREd members match -- the migration path that matters. i2r (IronCache DUMP ->
/// redis RESTORE) proves a REAL redis loads a blob WE emit: we build each case on IronCache (its own
/// internal encoding is irrelevant, since DUMP always emits the plain `RDB_TYPE_SET`), DUMP it here,
/// RESTORE into redis, and assert redis's `SMEMBERS` matches. Returns the number of comparisons made;
/// a mismatch is pushed onto `div`.
fn set_dump_restore_interop(
    iron: &mut Client,
    rds: &mut Client,
    div: &mut Vec<Divergence>,
) -> usize {
    let mut compared = 0usize;
    let set_cases: Vec<(&str, Vec<Vec<u8>>)> = vec![
        // All-integer, small -> redis `intset` encoding; RESTORE must render decimal-string members.
        (
            "intset",
            vec![
                b"1".to_vec(),
                b"2".to_vec(),
                b"3".to_vec(),
                b"-5".to_vec(),
                b"300".to_vec(),
            ],
        ),
        // Mixed string + int, small -> redis `listpack` encoding.
        (
            "listpack",
            vec![
                b"a".to_vec(),
                b"b".to_vec(),
                b"7".to_vec(),
                b"hello".to_vec(),
            ],
        ),
        // A member longer than `set-max-listpack-value` (64) forces the hashtable encoding, which
        // DUMPs as the plain `RDB_TYPE_SET`.
        (
            "plainht",
            vec![
                vec![b'x'; 100],
                b"y".to_vec(),
                b"12345".to_vec(),
                b"z".to_vec(),
            ],
        ),
    ];
    for (enc, members) in &set_cases {
        let src_key = format!("dr:set:{enc}:src").into_bytes();
        let dst_key = format!("dr:set:{enc}:dst").into_bytes();
        let mut sadd: Vec<&[u8]> = vec![b"SADD", &src_key];
        sadd.extend(members.iter().map(std::vec::Vec::as_slice));
        rds.cmd(&sadd);
        let Some(blob) = bulk_bytes(&rds.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP set {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "redis DUMP of a set did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = iron.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let iron_reply = iron.cmd(&[b"SMEMBERS", &dst_key]);
        let redis_reply = rds.cmd(&[b"SMEMBERS", &src_key]);
        compared += 1;
        if sorted_members(&iron_reply).is_none()
            || sorted_members(&iron_reply) != sorted_members(&redis_reply)
        {
            div.push(Divergence {
                cmd: format!("SET DUMP(redis)->RESTORE(iron) {enc}; RESTORE said {restore:?}"),
                iron: iron_reply,
                redis: redis_reply,
                note: "a set DUMPed by redis did not RESTORE to the same members on IronCache (#612 SET)".to_owned(),
            });
        }
    }
    // i2r: IronCache DUMP -> redis RESTORE. Build on IronCache, DUMP here, RESTORE into redis, compare.
    for (enc, members) in &set_cases {
        let src_key = format!("dr:set:{enc}:i2r:src").into_bytes();
        let dst_key = format!("dr:set:{enc}:i2r:dst").into_bytes();
        let mut sadd: Vec<&[u8]> = vec![b"SADD", &src_key];
        sadd.extend(members.iter().map(std::vec::Vec::as_slice));
        iron.cmd(&sadd);
        let Some(blob) = bulk_bytes(&iron.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP(iron) set {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "IronCache DUMP of a set did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = rds.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let redis_reply = rds.cmd(&[b"SMEMBERS", &dst_key]);
        let iron_reply = iron.cmd(&[b"SMEMBERS", &src_key]);
        compared += 1;
        if sorted_members(&redis_reply).is_none()
            || sorted_members(&redis_reply) != sorted_members(&iron_reply)
        {
            div.push(Divergence {
                cmd: format!("SET DUMP(iron)->RESTORE(redis) {enc}; RESTORE said {restore:?}"),
                iron: iron_reply,
                redis: redis_reply,
                note: "a set DUMPed by IronCache did not RESTORE to the same members on redis (#612 SET DUMP)".to_owned(),
            });
        }
    }
    compared
}

/// The HASH half of the DUMP/RESTORE parity check (#612 HASH). BIDIRECTIONAL now that DUMP(hash) is
/// implemented. r2i (real-Redis DUMP -> IronCache RESTORE) forces BOTH of redis's non-field-TTL hash
/// encodings -- `listpack` for a small hash and the plain `RDB_TYPE_HASH` (hashtable) for one with a
/// long value -- and asserts the RESTOREd field/value pairs AND `HLEN` match. i2r (IronCache DUMP ->
/// redis RESTORE) builds each case on IronCache (its internal encoding is irrelevant, since DUMP always
/// emits the plain `RDB_TYPE_HASH` with no field TTLs), DUMPs it here, RESTOREs into redis, and asserts
/// redis's `HGETALL` + `HLEN` match. The field-TTL hash encodings are a later #612 phase. Returns the
/// number of comparisons made; a mismatch is pushed onto `div`.
fn hash_dump_restore_interop(
    iron: &mut Client,
    rds: &mut Client,
    div: &mut Vec<Divergence>,
) -> usize {
    let mut compared = 0usize;
    // Type left to inference: the fully-written nested type trips clippy's `type_complexity` lint.
    let hash_cases = vec![
        // Small, mixed string + int fields/values -> redis `listpack` encoding.
        (
            "listpack",
            vec![
                (b"name".to_vec(), b"bob".to_vec()),
                (b"age".to_vec(), b"42".to_vec()),
                (b"7".to_vec(), b"lucky".to_vec()),
            ],
        ),
        // A value longer than `hash-max-listpack-value` (64) forces the hashtable encoding, which DUMPs
        // as the plain `RDB_TYPE_HASH`.
        (
            "plainht",
            vec![
                (b"blob".to_vec(), vec![b'x'; 100]),
                (b"n".to_vec(), b"12345".to_vec()),
                (b"z".to_vec(), b"end".to_vec()),
            ],
        ),
    ];
    for (enc, pairs) in &hash_cases {
        let src_key = format!("dr:hash:{enc}:src").into_bytes();
        let dst_key = format!("dr:hash:{enc}:dst").into_bytes();
        let mut hset: Vec<&[u8]> = vec![b"HSET", &src_key];
        for (f, v) in pairs {
            hset.push(f.as_slice());
            hset.push(v.as_slice());
        }
        rds.cmd(&hset);
        let Some(blob) = bulk_bytes(&rds.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP hash {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "redis DUMP of a hash did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = iron.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let iron_reply = iron.cmd(&[b"HGETALL", &dst_key]);
        let redis_reply = rds.cmd(&[b"HGETALL", &src_key]);
        let iron_len = iron.cmd(&[b"HLEN", &dst_key]);
        let redis_len = rds.cmd(&[b"HLEN", &src_key]);
        compared += 1;
        if sorted_pairs(&iron_reply).is_none()
            || sorted_pairs(&iron_reply) != sorted_pairs(&redis_reply)
            || iron_len != redis_len
        {
            div.push(Divergence {
                cmd: format!("HASH DUMP(redis)->RESTORE(iron) {enc}; RESTORE said {restore:?}"),
                iron: iron_reply,
                redis: redis_reply,
                note: "a hash DUMPed by redis did not RESTORE to the same fields on IronCache (#612 HASH)".to_owned(),
            });
        }
    }
    // i2r: IronCache DUMP -> redis RESTORE. Build on IronCache, DUMP here, RESTORE into redis, compare.
    for (enc, pairs) in &hash_cases {
        let src_key = format!("dr:hash:{enc}:i2r:src").into_bytes();
        let dst_key = format!("dr:hash:{enc}:i2r:dst").into_bytes();
        let mut hset: Vec<&[u8]> = vec![b"HSET", &src_key];
        for (f, v) in pairs {
            hset.push(f.as_slice());
            hset.push(v.as_slice());
        }
        iron.cmd(&hset);
        let Some(blob) = bulk_bytes(&iron.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP(iron) hash {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "IronCache DUMP of a hash did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = rds.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let redis_reply = rds.cmd(&[b"HGETALL", &dst_key]);
        let iron_reply = iron.cmd(&[b"HGETALL", &src_key]);
        let redis_len = rds.cmd(&[b"HLEN", &dst_key]);
        let iron_len = iron.cmd(&[b"HLEN", &src_key]);
        compared += 1;
        if sorted_pairs(&redis_reply).is_none()
            || sorted_pairs(&redis_reply) != sorted_pairs(&iron_reply)
            || redis_len != iron_len
        {
            div.push(Divergence {
                cmd: format!("HASH DUMP(iron)->RESTORE(redis) {enc}; RESTORE said {restore:?}"),
                iron: iron_reply,
                redis: redis_reply,
                note: "a hash DUMPed by IronCache did not RESTORE to the same fields on redis (#612 HASH DUMP)".to_owned(),
            });
        }
    }
    compared
}

/// Does the connected redis support hash-field TTLs (`HEXPIRE`, Redis >= 7.4)? Probe once so the
/// field-TTL DUMP/RESTORE sections run ONLY against an oracle new enough for the `listpack_ex` /
/// `metadata` encodings, like the one in CI. With an older redis they are a NO-OP.
fn redis_supports_field_ttl(rds: &mut Client) -> bool {
    rds.cmd(&[b"DEL", b"dr:hx:probe"]);
    rds.cmd(&[b"HSET", b"dr:hx:probe", b"f", b"v"]);
    // On >= 7.4 HEXPIRE replies an ARRAY of per-field codes; on an older redis it is an unknown-command
    // ERROR. The array/error split cleanly detects support without parsing a version string.
    let supported = matches!(
        rds.cmd(&[b"HEXPIRE", b"dr:hx:probe", b"100000", b"FIELDS", b"1", b"f"]),
        Resp::Array(_)
    );
    rds.cmd(&[b"DEL", b"dr:hx:probe"]);
    supported
}

/// The HASH FIELD-TTL half of the DUMP/RESTORE parity check (#612 final): a hash carrying per-field
/// TTLs, which Redis 7.4+ DUMPs as `RDB_TYPE_HASH_LISTPACK_EX` (25, the compact default) or
/// `RDB_TYPE_HASH_METADATA` (24, the hashtable form, forced by dropping `hash-max-listpack-entries` to
/// 0). This is the direction r2i (real-Redis DUMP -> IronCache RESTORE); [`our_field_ttls_in_redis`] is
/// the other one. For each encoding we `HSET` six fields, `HEXPIRE` a SUBSET with a far-future TTL (leaving
/// the rest with none), DUMP on redis, RESTORE on IronCache, and assert: (a) the leading DUMP type byte IS the
/// expected encoding (proving both branches run), (b) `HGETALL` + `HLEN` match, and (c) `HPEXPIRETIME`
/// matches for EVERY field -- the ABSOLUTE ms deadline for the TTL'd fields and the -1 "no expiry"
/// sentinel for the rest. `HTTL` is deliberately NOT asserted: it is remaining-seconds and racy across
/// two engines, whereas the absolute expire time is deterministic. Runs only when the oracle supports
/// `HEXPIRE` (>= 7.4); a no-op otherwise. Returns the number of comparisons made.
fn hash_field_ttl_dump_restore_interop(
    iron: &mut Client,
    rds: &mut Client,
    div: &mut Vec<Divergence>,
) -> usize {
    if !redis_supports_field_ttl(rds) {
        return 0;
    }
    let mut compared = 0usize;
    // Six fields; the subset at indices 0, 2, 4 carries a far-future TTL, the rest none.
    let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..6)
        .map(|i| (format!("f{i}").into_bytes(), format!("v{i}").into_bytes()))
        .collect();
    let ttl_idx = [0usize, 2, 4];
    // (tag, hash-max-listpack-entries, expected leading DUMP type byte). 25 = RDB_TYPE_HASH_LISTPACK_EX,
    // 24 = RDB_TYPE_HASH_METADATA (literals: the test crate cannot see ironcache-server's pub(crate) rdb
    // constants, and these RDB type bytes are a stable on-disk contract).
    let cases: [(&str, &[u8], u8); 2] = [("listpack_ex", b"128", 25), ("metadata", b"0", 24)];
    for (tag, max_entries, want_type) in cases {
        // Force the target encoding on the redis side BEFORE building the hash.
        rds.cmd(&[b"CONFIG", b"SET", b"hash-max-listpack-entries", max_entries]);
        let src_key = format!("dr:hx:{tag}:src").into_bytes();
        let dst_key = format!("dr:hx:{tag}:dst").into_bytes();
        rds.cmd(&[b"DEL", &src_key]);
        let mut hset: Vec<&[u8]> = vec![b"HSET", &src_key];
        for (f, v) in &pairs {
            hset.push(f.as_slice());
            hset.push(v.as_slice());
        }
        rds.cmd(&hset);
        // HEXPIRE the subset with a big future TTL (100000 s), so the absolute deadline is well beyond
        // any test runtime and deterministic across both engines.
        let mut hexpire: Vec<&[u8]> = vec![b"HEXPIRE", &src_key, b"100000", b"FIELDS", b"3"];
        for &i in &ttl_idx {
            hexpire.push(pairs[i].0.as_slice());
        }
        rds.cmd(&hexpire);
        let Some(blob) = bulk_bytes(&rds.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP hash-field-ttl {tag}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "redis DUMP of a field-TTL hash did not return a bulk blob".to_owned(),
            });
            continue;
        };
        // (a) Prove we actually exercised the intended wire encoding (the leading RDB type byte).
        compared += 1;
        if blob.first().copied() != Some(want_type) {
            div.push(Divergence {
                cmd: format!("hash-field-ttl {tag} DUMP type byte"),
                iron: Resp::Integer(i64::from(blob.first().copied().unwrap_or(0))),
                redis: Resp::Integer(i64::from(want_type)),
                note: "redis DUMP did not use the expected field-TTL hash encoding (tune hash-max-listpack-entries)".to_owned(),
            });
            continue;
        }
        let restore = iron.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        // (b) HGETALL + HLEN parity.
        let iron_get = iron.cmd(&[b"HGETALL", &dst_key]);
        let redis_get = rds.cmd(&[b"HGETALL", &src_key]);
        let iron_len = iron.cmd(&[b"HLEN", &dst_key]);
        let redis_len = rds.cmd(&[b"HLEN", &src_key]);
        compared += 1;
        if sorted_pairs(&iron_get).is_none()
            || sorted_pairs(&iron_get) != sorted_pairs(&redis_get)
            || iron_len != redis_len
        {
            div.push(Divergence {
                cmd: format!("hash-field-ttl {tag} HGETALL/HLEN; RESTORE said {restore:?}"),
                iron: iron_get,
                redis: redis_get,
                note: "a field-TTL hash DUMPed by redis did not RESTORE to the same fields on IronCache (#612 field-TTL)".to_owned(),
            });
        }
        // (c) HPEXPIRETIME parity for EVERY field: the absolute ms deadline for the TTL'd fields, -1 for
        // the rest. Query both with the SAME FIELDS order so the reply arrays line up for exact compare.
        let mut hpe_r: Vec<&[u8]> = vec![b"HPEXPIRETIME", &src_key, b"FIELDS", b"6"];
        let mut hpe_i: Vec<&[u8]> = vec![b"HPEXPIRETIME", &dst_key, b"FIELDS", b"6"];
        for (f, _) in &pairs {
            hpe_r.push(f.as_slice());
            hpe_i.push(f.as_slice());
        }
        let redis_hpe = rds.cmd(&hpe_r);
        let iron_hpe = iron.cmd(&hpe_i);
        compared += 1;
        if iron_hpe != redis_hpe {
            div.push(Divergence {
                cmd: format!("hash-field-ttl {tag} HPEXPIRETIME"),
                iron: iron_hpe,
                redis: redis_hpe,
                note: "a field-TTL hash RESTOREd on IronCache did not preserve the per-field absolute deadlines (#612 field-TTL)".to_owned(),
            });
        }
    }
    // Restore the redis default so this section's config change does not leak into later steps.
    rds.cmd(&[b"CONFIG", b"SET", b"hash-max-listpack-entries", b"512"]);
    compared
}

/// The other direction, i2r: some fields of a hash get deadlines here, and Redis reads them from our DUMP. With short values
/// it keeps such a hash as a `listpackex`, and with long ones as a `hashtable`. It has to have the same fields, values and
/// deadlines each time. Returns the number of comparisons.
fn our_field_ttls_in_redis(
    iron: &mut Client,
    rds: &mut Client,
    div: &mut Vec<Divergence>,
) -> usize {
    if !redis_supports_field_ttl(rds) {
        return 0;
    }
    let mut compared = 0;
    let fields: [&[u8]; 4] = [b"none", b"soon", b"none either", b"later"];
    for (length, encoding) in [(5, "listpackex"), (100, "hashtable")] {
        let (here, there) = (b"dr:hx:here".as_slice(), b"dr:hx:there".as_slice());
        iron.cmd(&[b"DEL", here]);
        for field in fields {
            iron.cmd(&[b"HSET", here, field, &vec![b'x'; length]]);
        }
        iron.cmd(&[b"HEXPIRE", here, b"100000", b"FIELDS", b"1", b"soon"]);
        iron.cmd(&[b"HEXPIRE", here, b"200000", b"FIELDS", b"1", b"later"]);

        let payload = bulk_bytes(&iron.cmd(&[b"DUMP", here])).unwrap_or_default();
        let restored = rds.cmd(&[b"RESTORE", there, b"0", &payload, b"REPLACE"]);
        let mut same = |what: &str, iron: Resp, redis: Resp, is_same: bool| {
            compared += 1;
            if !is_same {
                div.push(Divergence {
                    cmd: format!("{what} of a hash with field TTLs, {encoding}"),
                    iron,
                    redis,
                    note: format!("DUMP(iron)->RESTORE(redis); RESTORE said {restored:?}"),
                });
            }
        };
        let (ours, theirs) = (iron.cmd(&[b"HGETALL", here]), rds.cmd(&[b"HGETALL", there]));
        let pairs = sorted_pairs(&ours);
        let is_same = pairs.is_some() && pairs == sorted_pairs(&theirs);
        same("HGETALL", ours, theirs, is_same);

        let ends = |key: &'static [u8]| {
            let question: [&[u8]; 4] = [b"HPEXPIRETIME", key, b"FIELDS", b"4"];
            [question, fields].concat()
        };
        let (ours, theirs) = (iron.cmd(&ends(here)), rds.cmd(&ends(there)));
        let is_same = ours == theirs;
        same("HPEXPIRETIME", ours, theirs, is_same);

        let expected = Resp::Bulk(Some(encoding.into()));
        let kept_as = rds.cmd(&[b"OBJECT", b"ENCODING", there]);
        let is_same = expected == kept_as;
        same("OBJECT ENCODING", expected, kept_as, is_same);
    }
    compared
}

/// The ZSET half of the DUMP/RESTORE parity check (#612 ZSET). BIDIRECTIONAL now that DUMP(zset) is
/// implemented. r2i (real-Redis DUMP -> IronCache RESTORE) forces BOTH of redis's sorted-set encodings
/// -- `listpack` for a small zset and the `skiplist` (which DUMPs as `RDB_TYPE_ZSET_2`, 8-byte
/// binary-double scores) for a large one -- with a FRACTIONAL score, a LARGE score, a NEGATIVE score,
/// and +inf/-inf, and asserts `ZRANGE 0 -1 WITHSCORES` (deterministic (score, member) order, all scores
/// distinct) AND `ZCARD` match. i2r (IronCache DUMP -> redis RESTORE) builds each case on IronCache
/// (its internal encoding is irrelevant, since DUMP always emits `RDB_TYPE_ZSET_2` binary-double
/// scores, and +inf/-inf round-trip through the raw bytes), DUMPs it here, RESTOREs into redis, and
/// asserts redis's `ZRANGE ... WITHSCORES` + `ZCARD` match. Returns the number of comparisons made; a
/// mismatch is pushed onto `div`.
fn zset_dump_restore_interop(
    iron: &mut Client,
    rds: &mut Client,
    div: &mut Vec<Divergence>,
) -> usize {
    let mut compared = 0usize;
    // The large case: > `zset-max-listpack-entries` (128) members forces redis's skiplist encoding,
    // which DUMPs as RDB_TYPE_ZSET_2 (binary-double scores). Distinct fractional scores plus a large /
    // negative / +inf / -inf score exercise the binary-double decode path end to end.
    let mut skiplist: Vec<(Vec<u8>, Vec<u8>)> = (0..200)
        .map(|i| {
            (
                format!("m{i:03}").into_bytes(),
                format!("{}", f64::from(i) + 0.5).into_bytes(),
            )
        })
        .collect();
    skiplist.push((b"big".to_vec(), b"1000000".to_vec()));
    skiplist.push((b"neg".to_vec(), b"-42.25".to_vec()));
    skiplist.push((b"pinf".to_vec(), b"+inf".to_vec()));
    skiplist.push((b"ninf".to_vec(), b"-inf".to_vec()));

    // Type left to inference: the fully-written nested type trips clippy's `type_complexity` lint.
    let zset_cases = vec![
        // Small -> redis `listpack` encoding: an integer score (int-encoded listpack element), a
        // FRACTIONAL score (string element), an integer MEMBER, and +inf/-inf (string elements the
        // decoder parses back to non-finite scores).
        (
            "listpack",
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2.5".to_vec()),
                (b"7".to_vec(), b"-3".to_vec()),
                (b"hi".to_vec(), b"+inf".to_vec()),
                (b"lo".to_vec(), b"-inf".to_vec()),
            ],
        ),
        ("skiplist", skiplist),
    ];
    for (enc, pairs) in &zset_cases {
        let src_key = format!("dr:zset:{enc}:src").into_bytes();
        let dst_key = format!("dr:zset:{enc}:dst").into_bytes();
        let mut zadd: Vec<&[u8]> = vec![b"ZADD", &src_key];
        for (m, sc) in pairs {
            // ZADD takes score BEFORE member.
            zadd.push(sc.as_slice());
            zadd.push(m.as_slice());
        }
        rds.cmd(&zadd);
        let Some(blob) = bulk_bytes(&rds.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP zset {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "redis DUMP of a zset did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = iron.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let iron_reply = iron.cmd(&[b"ZRANGE", &dst_key, b"0", b"-1", b"WITHSCORES"]);
        let redis_reply = rds.cmd(&[b"ZRANGE", &src_key, b"0", b"-1", b"WITHSCORES"]);
        let iron_card = iron.cmd(&[b"ZCARD", &dst_key]);
        let redis_card = rds.cmd(&[b"ZCARD", &src_key]);
        compared += 1;
        if iron_reply != redis_reply || iron_card != redis_card {
            div.push(Divergence {
                cmd: format!("ZSET DUMP(redis)->RESTORE(iron) {enc}; RESTORE said {restore:?}"),
                iron: iron_reply,
                redis: redis_reply,
                note: "a zset DUMPed by redis did not RESTORE to the same members/scores on IronCache (#612 ZSET)".to_owned(),
            });
        }
    }
    // i2r: IronCache DUMP -> redis RESTORE. Build on IronCache, DUMP here, RESTORE into redis, compare.
    for (enc, pairs) in &zset_cases {
        let src_key = format!("dr:zset:{enc}:i2r:src").into_bytes();
        let dst_key = format!("dr:zset:{enc}:i2r:dst").into_bytes();
        let mut zadd: Vec<&[u8]> = vec![b"ZADD", &src_key];
        for (m, sc) in pairs {
            // ZADD takes score BEFORE member.
            zadd.push(sc.as_slice());
            zadd.push(m.as_slice());
        }
        iron.cmd(&zadd);
        let Some(blob) = bulk_bytes(&iron.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP(iron) zset {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "IronCache DUMP of a zset did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = rds.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let redis_reply = rds.cmd(&[b"ZRANGE", &dst_key, b"0", b"-1", b"WITHSCORES"]);
        let iron_reply = iron.cmd(&[b"ZRANGE", &src_key, b"0", b"-1", b"WITHSCORES"]);
        let redis_card = rds.cmd(&[b"ZCARD", &dst_key]);
        let iron_card = iron.cmd(&[b"ZCARD", &src_key]);
        compared += 1;
        if redis_reply != iron_reply || redis_card != iron_card {
            div.push(Divergence {
                cmd: format!("ZSET DUMP(iron)->RESTORE(redis) {enc}; RESTORE said {restore:?}"),
                iron: iron_reply,
                redis: redis_reply,
                note: "a zset DUMPed by IronCache did not RESTORE to the same members/scores on redis (#612 ZSET DUMP)".to_owned(),
            });
        }
    }
    compared
}

/// The LIST half of the DUMP/RESTORE parity check (#612 LIST). BIDIRECTIONAL now that DUMP(list) is
/// implemented. r2i (real-Redis DUMP -> IronCache RESTORE) forces BOTH a SMALL list (a single
/// quicklist-2 PACKED node) AND a LARGE list (> `list-max-listpack-size` = 128 elements, which forces
/// redis's quicklist encoding with MULTIPLE listpack nodes, plus one oversized element redis stores as
/// a PLAIN node), covering short strings, a long (> 64 byte) string, pure integers, and an EMPTY-string
/// element -- exactly the migration path that matters. i2r (IronCache DUMP -> redis RESTORE) builds each
/// case on IronCache (its internal encoding is irrelevant, since DUMP always emits the plain
/// `RDB_TYPE_LIST`), DUMPs it here, RESTOREs into redis, and asserts redis reads back the same list --
/// proving a REAL redis loads a blob WE emit. A list preserves INSERTION ORDER, so the comparison is
/// EXACT (unlike the unordered set/hash checks): both directions assert `LLEN`, the full ordered
/// `LRANGE 0 -1`, and head/tail/middle `LINDEX` probes all match. Returns the number of comparisons
/// made; a mismatch is pushed onto `div`.
fn list_dump_restore_interop(
    iron: &mut Client,
    rds: &mut Client,
    div: &mut Vec<Divergence>,
) -> usize {
    let mut compared = 0usize;
    // The large case: > list-max-listpack-size (128) elements forces redis's quicklist encoding with
    // MULTIPLE listpack nodes; one element larger than the 8 KiB node safety limit is stored as a
    // PLAIN node, so the decode exercises BOTH the packed multi-node path and the plain-node path.
    let mut large: Vec<Vec<u8>> = (0..300).map(|i| format!("e{i:04}").into_bytes()).collect();
    large.push(vec![b'P'; 9000]); // > 8 KiB -> a PLAIN quicklist node
    large.push(b"12345".to_vec()); // a pure integer (an int-encoded listpack element)

    // Type left to inference: the fully-written nested type trips clippy's `type_complexity` lint.
    let list_cases = vec![
        // Small -> a single quicklist-2 PACKED node: short strings, a pure integer, a long (> 64 byte)
        // string, and an EMPTY-string element (a legal list value redis packs as a zero-length entry).
        (
            "packed",
            vec![
                b"head".to_vec(),
                b"7".to_vec(),
                vec![b'x'; 100],
                b"".to_vec(),
                b"tail".to_vec(),
            ],
        ),
        ("quicklist", large),
    ];
    for (enc, elems) in &list_cases {
        let src_key = format!("dr:list:{enc}:src").into_bytes();
        let dst_key = format!("dr:list:{enc}:dst").into_bytes();
        let mut rpush: Vec<&[u8]> = vec![b"RPUSH", &src_key];
        rpush.extend(elems.iter().map(std::vec::Vec::as_slice));
        rds.cmd(&rpush);
        let Some(blob) = bulk_bytes(&rds.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP list {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "redis DUMP of a list did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = iron.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let iron_range = iron.cmd(&[b"LRANGE", &dst_key, b"0", b"-1"]);
        let redis_range = rds.cmd(&[b"LRANGE", &src_key, b"0", b"-1"]);
        let iron_len = iron.cmd(&[b"LLEN", &dst_key]);
        let redis_len = rds.cmd(&[b"LLEN", &src_key]);
        // LINDEX probes: head, tail, and a middle index that lands in a later node for the large case
        // (so cross-node ordering is checked end to end); an out-of-range middle index on the small
        // case is nil on both, which still compares equal.
        let iron_head = iron.cmd(&[b"LINDEX", &dst_key, b"0"]);
        let redis_head = rds.cmd(&[b"LINDEX", &src_key, b"0"]);
        let iron_tail = iron.cmd(&[b"LINDEX", &dst_key, b"-1"]);
        let redis_tail = rds.cmd(&[b"LINDEX", &src_key, b"-1"]);
        let iron_mid = iron.cmd(&[b"LINDEX", &dst_key, b"200"]);
        let redis_mid = rds.cmd(&[b"LINDEX", &src_key, b"200"]);
        compared += 1;
        if iron_range != redis_range
            || iron_len != redis_len
            || iron_head != redis_head
            || iron_tail != redis_tail
            || iron_mid != redis_mid
        {
            div.push(Divergence {
                cmd: format!("LIST DUMP(redis)->RESTORE(iron) {enc}; RESTORE said {restore:?}"),
                iron: iron_range,
                redis: redis_range,
                note: "a list DUMPed by redis did not RESTORE to the same ordered elements on IronCache (#612 LIST)".to_owned(),
            });
        }
    }
    // i2r: IronCache DUMP -> redis RESTORE. Build on IronCache, DUMP here, RESTORE into redis, compare
    // the ordered LRANGE + LLEN + head/tail/middle LINDEX (a list is ordered, so the compare is EXACT).
    for (enc, elems) in &list_cases {
        let src_key = format!("dr:list:{enc}:i2r:src").into_bytes();
        let dst_key = format!("dr:list:{enc}:i2r:dst").into_bytes();
        let mut rpush: Vec<&[u8]> = vec![b"RPUSH", &src_key];
        rpush.extend(elems.iter().map(std::vec::Vec::as_slice));
        iron.cmd(&rpush);
        let Some(blob) = bulk_bytes(&iron.cmd(&[b"DUMP", &src_key])) else {
            div.push(Divergence {
                cmd: format!("DUMP(iron) list {enc}"),
                iron: Resp::Null,
                redis: Resp::Null,
                note: "IronCache DUMP of a list did not return a bulk blob".to_owned(),
            });
            continue;
        };
        let restore = rds.cmd(&[b"RESTORE", &dst_key, b"0", &blob, b"REPLACE"]);
        let redis_range = rds.cmd(&[b"LRANGE", &dst_key, b"0", b"-1"]);
        let iron_range = iron.cmd(&[b"LRANGE", &src_key, b"0", b"-1"]);
        let redis_len = rds.cmd(&[b"LLEN", &dst_key]);
        let iron_len = iron.cmd(&[b"LLEN", &src_key]);
        let redis_head = rds.cmd(&[b"LINDEX", &dst_key, b"0"]);
        let iron_head = iron.cmd(&[b"LINDEX", &src_key, b"0"]);
        let redis_tail = rds.cmd(&[b"LINDEX", &dst_key, b"-1"]);
        let iron_tail = iron.cmd(&[b"LINDEX", &src_key, b"-1"]);
        let redis_mid = rds.cmd(&[b"LINDEX", &dst_key, b"200"]);
        let iron_mid = iron.cmd(&[b"LINDEX", &src_key, b"200"]);
        compared += 1;
        if redis_range != iron_range
            || redis_len != iron_len
            || redis_head != iron_head
            || redis_tail != iron_tail
            || redis_mid != iron_mid
        {
            div.push(Divergence {
                cmd: format!("LIST DUMP(iron)->RESTORE(redis) {enc}; RESTORE said {restore:?}"),
                iron: iron_range,
                redis: redis_range,
                note: "a list DUMPed by IronCache did not RESTORE to the same ordered elements on redis (#612 LIST DUMP)".to_owned(),
            });
        }
    }
    compared
}

// ===========================================================================
// The differential tests. Each boots both servers and compares every reply.
// ===========================================================================

/// A `redis-server`, or `None` (with a notice) if there is none on PATH.
fn redis_or_skip(test: &str) -> Option<RedisServer> {
    if !redis_available() {
        eprintln!(
            "SKIP {test}: `redis-server` not on PATH. Install redis (e.g. `brew install redis` / \
             `apt-get install redis-server`) to run this wire-compatibility gate. CI installs it, so \
             it runs there."
        );
        return None;
    }
    let redis = RedisServer::spawn(free_port());
    Some(redis.expect("redis-server is on PATH (checked above) but failed to spawn"))
}

/// Replays the corpus, prints the divergence report, and asserts zero policy-violating divergences (so
/// the allowlist is what keeps it green).
#[test]
fn differential_corpus_against_real_redis() {
    let Some(redis) = redis_or_skip("differential_corpus_against_real_redis") else {
        return;
    };
    // With one shard every key is on the shard of the connection. With several most are not.
    for shards in [1, 4] {
        for protocol in [2, 3] {
            compare_corpus(&redis, shards, protocol);
        }
    }
}

fn compare_corpus(redis: &RedisServer, shards: usize, protocol: u8) {
    let iron_port = free_port();
    let iron_set = run_server_for_test(iron_port, shards);

    let mut iron = Client::connect(iron_port);
    let mut rds = Client::connect(redis.port);

    // Sanity: both answer PING before the corpus runs.
    assert_eq!(iron.cmd(&[b"PING"]), Resp::Simple(b"PONG".to_vec()));
    assert_eq!(rds.cmd(&[b"PING"]), Resp::Simple(b"PONG".to_vec()));

    // Start from a clean keyspace on both.
    iron.cmd(&[b"FLUSHALL"]);
    rds.cmd(&[b"FLUSHALL"]);
    if protocol == 3 {
        for client in [&mut iron, &mut rds] {
            assert!(matches!(client.cmd(&[b"HELLO", b"3"]), Resp::Map(_)));
        }
    }

    let steps = corpus();
    let mut divergences: Vec<Divergence> = Vec::new();
    let mut compared = 0usize;

    for step in &steps {
        let args: Vec<&[u8]> = step.args.iter().map(std::vec::Vec::as_slice).collect();
        let iron_reply = iron.cmd(&args);
        let redis_reply = rds.cmd(&args);
        compared += 1;
        compare(&args, &iron_reply, &redis_reply, step.cmp, &mut divergences);
    }

    // DUMP/RESTORE cross-server INTEROP (#129, #242 part 2): the corpus loop can only send the SAME
    // command to both, but the serialization blob's whole point is that a blob one server emits, the
    // OTHER accepts. So we do explicit cross-server round trips here, feeding any divergence into the
    // same report. The blobs are the same whatever the protocol is.
    if protocol == 2 {
        compared += dump_restore_interop(&mut iron, &mut rds, &mut divergences);
    }

    // Always print the run summary, so a developer sees the coverage + any divergences.
    eprintln!(
        "differential: compared {compared} commands against redis-server on port {}, {shards} shard(s), RESP{protocol}",
        redis.port
    );
    if divergences.is_empty() {
        eprintln!(
            "differential: NO policy-violating divergences -- IronCache matched Redis (with the documented allowlist)."
        );
    } else {
        eprintln!(
            "differential: {} POLICY-VIOLATING DIVERGENCE(S) (suspected real bugs, triage these):",
            divergences.len()
        );
        for d in &divergences {
            eprintln!(
                "  CMD: {}\n    ironcache: {:?}\n    redis:     {:?}\n    note: {}",
                d.cmd, d.iron, d.redis, d.note
            );
        }
    }

    // Clean shutdown of IronCache (redis is reaped by the RedisServer Drop guard). It would wait for
    // the client.
    drop(iron);
    iron_set.shutdown_and_join().expect("ironcache shutdown");

    assert!(
        divergences.is_empty(),
        "{} differential divergence(s) with {shards} shard(s) in RESP{protocol} violated the comparison policy; see the report above",
        divergences.len()
    );
}

/// The commands with several keys, in many combinations.
#[test]
fn made_up_commands_do_what_they_do_in_redis() {
    let Some(redis) = redis_or_skip("made_up_commands_do_what_they_do_in_redis") else {
        return;
    };
    common::run(async {
        for (shards, seed) in [(1, 101), (4, 102)] {
            let (iron, port) = common::boot(shards);
            let connections = 2 * shards;
            compare_made_up(Like::Redis, redis.port, port, connections, seed, 10_000).await;
            iron.shutdown_and_join().expect("ironcache shutdown");
        }
    });
}

/// What is wrong with a command, and which mistake is named if there are several.
#[test]
fn odd_arguments_are_refused_as_in_redis() {
    let Some(redis) = redis_or_skip("odd_arguments_are_refused_as_in_redis") else {
        return;
    };
    common::run(async {
        for (shards, seed) in [(1, 301), (4, 302)] {
            let (iron, port) = common::boot(shards);
            common::odd_arguments::compare(redis.port, port, seed, 20_000).await;
            iron.shutdown_and_join().expect("ironcache shutdown");
        }
    });
}

/// Clients that wait in blocking commands: who is served, and with what.
#[test]
fn waiting_clients_get_what_they_get_in_redis() {
    let Some(redis) = redis_or_skip("waiting_clients_get_what_they_get_in_redis") else {
        return;
    };
    common::run(async {
        for (shards, seed) in [(1, 201), (4, 202)] {
            let (iron, port) = common::boot(shards);
            compare_waits(Like::Redis, redis.port, port, 10, seed, 3_000).await;
            iron.shutdown_and_join().expect("ironcache shutdown");
        }
    });
}

/// Clients that have their keys tracked. What they have to hear is written down in `common/tracking.rs`, and
/// `client_tracking.rs` checks that ours do. This checks that it is what Redis does.
#[test]
fn clients_that_keep_copies_hear_in_redis_what_they_have_to_hear_in_ours() {
    let Some(redis) =
        redis_or_skip("clients_that_keep_copies_hear_in_redis_what_they_have_to_hear_in_ours")
    else {
        return;
    };
    common::run(async {
        common::tracking::check(redis.port, 1).await;
        common::tracking::check_redirection(redis.port, 1).await;
    });
}

/// What a server says about itself and its keys. It is written down in `common/figures.rs`, and
/// `info_node_wide.rs` checks ours. This checks that it is what Redis says.
#[test]
fn redis_describes_itself_the_way_ours_has_to() {
    let Some(redis) = redis_or_skip("redis_describes_itself_the_way_ours_has_to") else {
        return;
    };
    common::run(common::figures::check(redis.port, 1));
}

/// Two clients of one server.
struct TwoClients {
    asking: common::Client,
    other: common::Client,
    id: String,
}

impl TwoClients {
    async fn connect(port: u16) -> Self {
        let asking = common::Client::connect(port).await;
        let mut other = common::Client::connect(port).await;
        let id = other.ask("CLIENT ID").await.replace(':', "");
        TwoClients { asking, other, id }
    }

    /// The line about the other client.
    async fn look(&mut self) -> String {
        let list = format!("CLIENT LIST ID {}", self.id);
        facts(&self.asking.ask(list).await)
    }

    /// The same, as soon as the other client has to wait.
    async fn look_when_it_waits(&mut self) -> String {
        loop {
            let line = self.look().await;
            let mut flags = line.split(' ').filter_map(|f| f.strip_prefix("flags="));
            if flags.next().is_some_and(|flags| flags.contains('b')) {
                return line;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// A reply without the values that every server has its own of, if it is a line about a client: numbers of
/// clients, addresses, times and sizes. What is left are the names of all fields and the other values.
fn facts(reply: &str) -> String {
    const OWN: &str = " id addr laddr fd age idle qbuf qbuf-free argv-mem multi-mem rbs rbp obl oll omem \
                       tot-mem events ";
    let fields = reply.split(' ').map(|field| match field.split_once('=') {
        Some((name, _)) if OWN.contains(&format!(" {} ", name.trim_start_matches('$'))) => name,
        _ => field,
    });
    fields.collect::<Vec<_>>().join(" ")
}

/// `what` has to come to the same with both servers.
async fn same(
    sides: &mut [TwoClients; 2],
    name: &str,
    what: impl AsyncFn(&mut TwoClients) -> String,
) {
    let [ours, theirs] = sides;
    assert_eq!(what(ours).await, what(theirs).await, "{name}");
}

/// Commands whose answers are the same, word for word.
const ABOUT_CLIENTS: &[&str] = &[
    "CLIENT",
    "CLIENT GETNAME",
    "CLIENT GETNAME x",
    "CLIENT ID x",
    "CLIENT INFO",
    "CLIENT INFO x",
    "CLIENT SETNAME",
    "CLIENT SETNAME a b",
    "CLIENT SETNAME a\nb",
    "CLIENT SETNAME \u{7f}",
    "CLIENT SETNAME app",
    "CLIENT GETNAME",
    "CLIENT SETNAME ",
    "CLIENT GETNAME",
    "CLIENT SETINFO LIB-NAME",
    "CLIENT SETINFO LIB-NAME redis-py",
    "CLIENT SETINFO lib-ver 5.0.1",
    "CLIENT SETINFO Lib-Ver a\nb",
    "CLIENT SETINFO bogus 1",
    "CLIENT LIST TYPE pubsub",
    "CLIENT LIST TYPE master",
    "CLIENT LIST TYPE Replica",
    "CLIENT LIST TYPE bogus",
    "CLIENT LIST TYPE",
    "CLIENT LIST ID",
    "CLIENT LIST ID x",
    "CLIENT LIST ID 0 99999 -5",
    "CLIENT LIST BOGUS",
    "CLIENT LIST TYPE normal ID 1",
    "CLIENT KILL",
    "CLIENT KILL 1.2.3.4:5",
    "CLIENT KILL ID",
    "CLIENT KILL ID 0",
    "CLIENT KILL ID x",
    "CLIENT KILL ID 99999",
    "CLIENT KILL ID 99999 ADDR",
    "CLIENT KILL BOGUS 1",
    "CLIENT KILL MAXAGE x",
    "CLIENT KILL MAXAGE 0",
    "CLIENT KILL MAXAGE 5000",
    "CLIENT KILL TYPE bogus",
    "CLIENT KILL TYPE pubsub",
    "CLIENT KILL USER bogus",
    "CLIENT KILL SKIPME maybe",
    "CLIENT PAUSE",
    "CLIENT PAUSE x",
    "CLIENT PAUSE -1",
    "CLIENT PAUSE 9223372036854775807",
    "CLIENT PAUSE 1 BOGUS",
    "CLIENT PAUSE x BOGUS",
    "CLIENT PAUSE 1 WRITE x",
    "CLIENT PAUSE 0",
    "CLIENT PAUSE 0 write",
    "CLIENT UNPAUSE x",
    "CLIENT UNPAUSE",
    "CLIENT UNBLOCK",
    "CLIENT UNBLOCK x",
    "CLIENT UNBLOCK 99999",
    "CLIENT UNBLOCK 1 BOGUS",
    "CLIENT UNBLOCK x BOGUS",
    "CLIENT UNBLOCK 99999 ERROR",
    "CLIENT UNBLOCK 99999 TIMEOUT x",
    "CLIENT NO-EVICT",
    "CLIENT NO-EVICT maybe",
    "CLIENT NO-EVICT on",
    "CLIENT NO-TOUCH",
    "CLIENT NO-TOUCH maybe",
    "CLIENT NO-TOUCH on",
    "CLIENT INFO",
    "CLIENT REPLY",
    "CLIENT REPLY maybe",
    "CLIENT REPLY on",
    "CLIENT GETREDIR",
    "CLIENT GETREDIR x",
    "CLIENT TRACKINGINFO",
    "CLIENT TRACKING",
    "CLIENT TRACKING maybe",
    "CLIENT TRACKING on BOGUS",
    "CLIENT TRACKING off BOGUS",
    "CLIENT TRACKING on REDIRECT",
    "CLIENT TRACKING on REDIRECT x",
    "CLIENT TRACKING on REDIRECT 99999",
    "CLIENT TRACKING on PREFIX",
    "CLIENT TRACKING on PREFIX a",
    "CLIENT TRACKING on OPTIN OPTOUT",
    "CLIENT TRACKING on BCAST OPTIN",
    "CLIENT TRACKING on BCAST PREFIX a PREFIX ab",
    "CLIENT CACHING",
    "CLIENT CACHING maybe",
    "CLIENT CACHING yes",
    "CLIENT TRACKING on",
    "CLIENT INFO",
    "CLIENT TRACKINGINFO",
    "CLIENT GETREDIR",
    "CLIENT CACHING yes",
    "CLIENT CACHING no",
    "CLIENT CACHING maybe",
    "CLIENT TRACKING on NOLOOP OPTIN",
    "CLIENT CACHING no",
    "CLIENT CACHING yes",
    "CLIENT TRACKINGINFO",
    "CLIENT TRACKING on OPTOUT",
    "CLIENT TRACKING on BCAST",
    "CLIENT TRACKINGINFO",
    "CLIENT TRACKING off",
    "CLIENT TRACKING on OPTOUT",
    "CLIENT TRACKINGINFO",
    "CLIENT CACHING no",
    "CLIENT TRACKINGINFO",
    "CLIENT TRACKING off",
    "CLIENT TRACKING on BCAST PREFIX b PREFIX a PREFIX c",
    "CLIENT TRACKING on BCAST PREFIX ab",
    "CLIENT TRACKING on BCAST PREFIX d",
    "CLIENT TRACKING on",
    "CLIENT TRACKINGINFO",
    "CLIENT INFO",
    "CLIENT TRACKING off",
    "CLIENT TRACKING off",
    "CLIENT TRACKINGINFO",
    "CLIENT GETREDIR",
    "CLIENT HELP x",
    "RESET",
    "CLIENT INFO",
];

/// What the other client does, one step after the other, while the first one looks.
const IN_PLAIN_SIGHT: &[&[&str]] = &[
    &["PING"],
    &[
        "SELECT 3",
        "CLIENT SETNAME somebody",
        "CLIENT SETINFO LIB-NAME mine",
        "GET a",
    ],
    &["WATCH a b"],
    &["MULTI", "SET a 1", "GET a"],
    &["EXEC"],
    &["CONFIG GET port"],
    &["CLIENT NO-EVICT on", "CLIENT NO-TOUCH on", "CLIENT ID"],
    &["HELLO 3"],
    &["SUBSCRIBE a"],
    &["PSUBSCRIBE a*", "SSUBSCRIBE a", "SLOWLOG LEN"],
    &["RESET"],
];

/// Commands that have to wait.
const WAITS: &[&str] = &[
    "BLPOP a b 0",
    "BLMPOP 0 1 a LEFT",
    "BZPOPMAX a 0",
    "BZMPOP 0 1 a MIN",
    "BLMOVE a b LEFT LEFT 0",
    "BRPOPLPUSH a b 0",
    "WAIT 1 0",
];

/// Commands of which only some get a reply.
const SOME_REPLIES: &[&[&str]] = &[
    &["CLIENT REPLY SKIP", "PING", "ECHO 1"],
    &[
        "CLIENT REPLY OFF",
        "PING",
        "CLIENT REPLY SKIP",
        "PING",
        "CLIENT REPLY ON",
        "ECHO 1",
    ],
    &["CLIENT REPLY SKIP", "CLIENT REPLY SKIP", "PING", "ECHO 1"],
    &["CLIENT REPLY SKIP", "CLIENT REPLY ON", "ECHO 1"],
    &[
        "CLIENT REPLY OFF",
        "SUBSCRIBE a",
        "SUBSCRIBE",
        "PING",
        "UNSUBSCRIBE",
        "CLIENT REPLY ON",
    ],
    &["CLIENT REPLY OFF", "BOGUS", "RESET"],
];

/// What `CLIENT` says about clients and does with them.
#[test]
fn clients_are_told_and_shown_the_same_as_in_redis() {
    let Some(redis) = redis_or_skip("clients_are_told_and_shown_the_same_as_in_redis") else {
        return;
    };
    common::run(async {
        let (iron, port) = common::boot(4);
        let mut sides = [
            TwoClients::connect(port).await,
            TwoClients::connect(redis.port).await,
        ];
        for command in ABOUT_CLIENTS {
            let what = async |side: &mut TwoClients| facts(&side.asking.ask(command).await);
            same(&mut sides, command, what).await;
        }
        for commands in IN_PLAIN_SIGHT {
            let what = async |side: &mut TwoClients| {
                for command in *commands {
                    side.other.ask_well(command).await;
                }
                side.look().await
            };
            same(&mut sides, &commands.join(", "), what).await;
        }
        for wait in WAITS {
            for how in ["", " TIMEOUT", " ERROR"] {
                let what = async |side: &mut TwoClients| {
                    side.other.send([wait]).await;
                    let line = side.look_when_it_waits().await;
                    let unblock = format!("CLIENT UNBLOCK {}{how}", side.id);
                    let count = side.asking.ask(unblock).await;
                    format!("{line}, {count}, {}", side.other.reply().await)
                };
                same(&mut sides, &format!("{wait}{how}"), what).await;
            }
        }
        let what = async |side: &mut TwoClients| {
            side.asking.ask_well("CLIENT PAUSE 60000 WRITE").await;
            side.other.send(["SET a 1"]).await;
            let line = side.look_when_it_waits().await;
            let unblock = format!("CLIENT UNBLOCK {}", side.id);
            let count = side.asking.ask(unblock).await;
            side.asking.ask_well("CLIENT UNPAUSE").await;
            format!("{line}, {count}, {}", side.other.reply().await)
        };
        same(&mut sides, "a pause", what).await;
        for commands in SOME_REPLIES {
            let what = async |side: &mut TwoClients| {
                side.other.send(*commands).await;
                side.other.send(["PING the-end"]).await;
                let mut replies = Vec::new();
                while replies.last().is_none_or(|reply| reply != "$the-end") {
                    replies.push(side.other.reply().await);
                }
                replies.join(", ")
            };
            same(&mut sides, &commands.join(", "), what).await;
        }
        drop(sides);
        iron.shutdown_and_join().expect("ironcache shutdown");
    });
}

/// Requests that are refused, or that the command itself can do nothing with.
///
/// No `ACL SETUSER` with a password that is wrong is among them: Redis repeats it, and ours do not.
const CANNOT_BE_DONE: &[&str] = &[
    "NOSUCH",
    "NoSuch a b",
    "config|get port",
    "GET",
    "GET a b",
    "SET a",
    "MULTI 1",
    "DISCARD",
    "DISCARD 1",
    "WATCH",
    "UNWATCH 1",
    "EXEC",
    "EXEC 1",
    "SAVE 1",
    "SHUTDOWN 1",
    "CONFIG",
    "CONFIG NOSUCH",
    "Config noSUCH a b",
    "CONFIG GET",
    "cOnFig gEt",
    "CONFIG SET a",
    "CONFIG SET maxmemory 1 b",
    "CONFIG RESETSTAT x",
    "CONFIG HELP x",
    "MEMORY",
    "MEMORY NOSUCH",
    "MEMORY USAGE",
    "MEMORY USAGE nokey",
    "MEMORY USAGE nokey SAMPLES",
    "MEMORY DOCTOR x",
    "OBJECT",
    "OBJECT NOSUCH a",
    "OBJECT ENCODING",
    "OBJECT ENCODING a b",
    "OBJECT ENCODING nokey",
    "OBJECT HELP x",
    "PFDEBUG",
    "PFDEBUG ENCODING",
    "PFDEBUG ENCODING nokey",
    "LATENCY",
    "LATENCY NOSUCH",
    "LATENCY HISTORY",
    "LATENCY HISTORY nosuch",
    "LATENCY GRAPH",
    "LATENCY LATEST x",
    "LATENCY RESET nosuch",
    "SLOWLOG",
    "SLOWLOG NOSUCH",
    "SLOWLOG GET 1 2",
    "SLOWLOG GET x",
    "SLOWLOG GET -2",
    "SLOWLOG LEN x",
    "PUBSUB",
    "PUBSUB NOSUCH",
    "PUBSUB CHANNELS a b",
    "PUBSUB SHARDCHANNELS a b",
    "PUBSUB NUMPAT x",
    "PUBSUB NUMSUB",
    "ACL",
    "ACL NOSUCH",
    "ACL WHOAMI x",
    "ACL SETUSER",
    "ACL SETUSER a nosuch",
    "ACL SETUSER a +nosuch",
    "ACL SETUSER a +config|nosuch",
    "ACL SETUSER a +@nosuch",
    "ACL SETUSER a ~* ~b",
    "ACL SETUSER a &* &b",
    "ACL DELUSER",
    "ACL DELUSER default",
    "ACL DELUSER nosuch",
    "ACL GETUSER",
    "ACL GETUSER nosuch",
    "ACL CAT a b",
    "ACL CAT nosuch",
    "ACL GENPASS a b",
    "ACL GENPASS x",
    "ACL GENPASS 0",
    "ACL GENPASS 4097",
    "ACL LOAD",
    "ACL SAVE",
    "COMMAND NOSUCH",
    "COMMAND COUNT x",
    "COMMAND INFO nosuch config|nosuch get|x",
    "COMMAND DOCS nosuch",
    "COMMAND LIST x",
    "COMMAND LIST FILTERBY x",
    "COMMAND LIST FILTERBY nosuch x",
    "COMMAND LIST FILTERBY MODULE nosuch",
    "COMMAND LIST FILTERBY ACLCAT nosuch",
    "COMMAND LIST FILTERBY PATTERN nosuch",
    "COMMAND GETKEYS",
    "COMMAND GETKEYS nosuch a",
    "COMMAND GETKEYS object nosuch a",
    "COMMAND GETKEYS object encoding a",
    "COMMAND GETKEYS object encoding",
    "COMMAND GETKEYS object",
    "COMMAND GETKEYS memory usage a samples 5",
    "COMMAND GETKEYS config get a",
    "COMMAND GETKEYS debug object a",
    "COMMAND GETKEYS ping a b c",
    "COMMAND GETKEYS spublish a b",
    "COMMAND GETKEYS get",
    "COMMAND GETKEYS get a b",
    "COMMAND GETKEYS get a",
    "COMMAND GETKEYS mset a 1 b 2",
    "COMMAND GETKEYS zunion x a",
    "COMMAND GETKEYS zunionstore a 2 b c weights 1 2",
    "COMMAND GETKEYS sort a by b get c store d",
    "COMMAND GETKEYS blmpop 0 2 a b left",
    "CLUSTER",
    "CLUSTER NOSUCH",
    "CLUSTER KEYSLOT",
    "CLUSTER KEYSLOT a",
    "CLUSTER INFO x",
    "CLUSTER INFO",
    "CLIENT NOSUCH",
    "CLIENT ID x",
];

/// Who asks for something that is not allowed, and for what. The first commands make somebody of the client.
const NOT_FOR_YOU: &[(&[&str], &[&str])] = &[
    // Only these may be used while there is a subscription.
    (
        &["SUBSCRIBE news"],
        &[
            "GET a",
            "GET",
            "NOSUCH",
            "CONFIG GET maxmemory",
            "CONFIG NOSUCH",
            "ACL WHOAMI",
            "SAVE",
            "SHUTDOWN NOSAVE",
            "PUBLISH a b",
            "HELLO 3",
            "MULTI",
            "EXEC",
            "EXEC 1",
            "PING",
            "PING a",
            "PSUBSCRIBE a*",
            "UNSUBSCRIBE",
            "UNSUBSCRIBE",
            "GET a",
            "PUNSUBSCRIBE",
            "GET a",
        ],
    ),
    (
        &["AUTH reader x"],
        &[
            "GET a",
            "GET b",
            "GET",
            "SET a 1",
            "SET",
            "NOSUCH",
            "CONFIG",
            "CONFIG NOSUCH",
            "CONFIG GET maxmemory",
            "CONFIG SET maxmemory 1",
            "CONFIG SET",
            "CLIENT ID x",
            "CLIENT GETNAME",
            "CLIENT KILL ID 1",
            "MEMORY USAGE a",
            "ACL WHOAMI",
            "PUBLISH a b",
            "PUBLISH news b",
            "EXEC",
        ],
    ),
    (
        &["AUTH nobody x"],
        &["GET a", "PING", "ACL WHOAMI", "MULTI", "EXEC", "RESET"],
    ),
];

/// Each command that will not run gets the words of Redis, and dooms a transaction where it does so there.
#[test]
fn what_will_not_run_is_refused_as_in_redis() {
    let Some(redis) = redis_or_skip("what_will_not_run_is_refused_as_in_redis") else {
        return;
    };
    // The replies to `commands` of a client that is new, but has done this `before`.
    let replies = async |port: u16, before: &[&str], commands: &[&str]| {
        let mut client = common::Client::connect(port).await;
        for command in before {
            client.ask_well(command).await;
        }
        let mut replies = Vec::new();
        for command in commands {
            replies.push(client.ask(command).await);
        }
        replies
    };
    common::run(async {
        for shards in [1, 4] {
            let (iron, port) = common::boot(shards);
            let mut different = Vec::new();
            let mut compare = async |before: &[&str], commands: &[&str]| {
                let ours = replies(port, before, commands).await;
                let theirs = replies(redis.port, before, commands).await;
                for ((command, ours), theirs) in commands.iter().zip(ours).zip(theirs) {
                    if ours != theirs {
                        let before = before.join(", ");
                        different.push(format!("{before} {command}: {ours} instead of {theirs}"));
                    }
                }
            };
            for &command in CANNOT_BE_DONE {
                compare(&[], &[command]).await;
                compare(&["MULTI"], &[command, "GET a", "EXEC"]).await;
            }
            let rights = [
                "ACL SETUSER reader reset on nopass ~a &news* +get +memory|usage +publish +config|get \
                 +client -client|kill",
                "ACL SETUSER nobody reset on nopass",
            ];
            compare(&[], &rights).await;
            for &(before, commands) in NOT_FOR_YOU {
                compare(before, commands).await;
            }
            // Until the client logs in.
            compare(&[], &["CONFIG SET requirepass secret"]).await;
            let commands = [
                "GET a",
                "CONFIG GET maxmemory",
                "SUBSCRIBE a",
                "MULTI",
                "EXEC",
                "AUTH x",
                "RESET",
            ];
            compare(&[], &commands).await;
            let commands = ["CONFIG SET requirepass ", "ACL DELUSER reader nobody"];
            compare(&["AUTH secret"], &commands).await;
            assert!(
                different.is_empty(),
                "{shards} shards:\n{}",
                different.join("\n")
            );
            iron.shutdown_and_join().expect("ironcache shutdown");
        }
    });
}

/// What comes behind `SCAN`, or behind another scan and its key, and whether `SCAN` refuses it as well.
const SCAN_WORDS: &[(&str, bool)] = &[
    ("0", false),
    ("0 COUNT 1", false),
    ("0 match * count 2", false),
    ("0 MATCH [a1]*", false),
    ("0 MATCH nobody COUNT 3 MATCH *", false),
    ("0 NOVALUES", true),
    ("0 COUNT 1 novalues MATCH *", true),
    ("0 TYPE string", false),
    ("0 TYPE", true),
    ("0 MATCH", true),
    ("0 COUNT", true),
    ("0 COUNT 0", true),
    ("0 COUNT -1", true),
    ("0 COUNT 1.5", true),
    ("0 COUNT 99999999999999999999", true),
    ("0 COUNT x BAD", true),
    ("0 BAD COUNT x", true),
    ("0 BAD", true),
    ("BAD", true),
    ("-1", true),
    ("x COUNT 0", true),
    ("18446744073709551616", true),
];

/// What a scan finds from its first step to the last, in order. Each element is with its value or score, if
/// it has one.
async fn scan(client: &mut common::Client, of: &str, options: &str) -> Vec<String> {
    let is_alone = of.starts_with("SSCAN") || options.contains("NOVALUES");
    let (mut cursor, mut found) = ("0".to_owned(), Vec::new());
    loop {
        let command = format!("{of} {cursor} {options}");
        client.send([command.trim_end()]).await;
        let common::Reply::Array(parts) = client.value().await else {
            panic!("{command}");
        };
        let [next, common::Reply::Array(elements)] = &parts[..] else {
            panic!("{parts:?}");
        };
        let elements = elements.chunks(if is_alone { 1 } else { 2 });
        found.extend(elements.map(|element| format!("{element:?}")));
        cursor = next.to_string().replace('$', "");
        if cursor == "0" {
            found.sort_unstable();
            return found;
        }
    }
}

/// `HSCAN`, `SSCAN` and `ZSCAN`: a small collection comes as a whole, whatever the cursor is, the options are
/// only looked at if there is something to scan, and a scan of a large one finds what it finds in Redis.
#[test]
fn a_collection_is_scanned_as_in_redis() {
    let Some(redis) = redis_or_skip("a_collection_is_scanned_as_in_redis") else {
        return;
    };
    common::run(async {
        let (iron, port) = common::boot(4);
        let mut ours = common::Client::connect(port).await;
        let mut theirs = common::Client::connect(redis.port).await;
        let numbers = |count, of: &str| -> String {
            (0..count)
                .map(|number| of.replace('#', &format!("{number}")))
                .collect()
        };
        let made = [
            "SET string 1".to_owned(),
            "HSET h b 1 a 2 1 3".to_owned(),
            "HSET hx b 1 a 2 1 3".to_owned(),
            // Redis has the fields of a small hash in the order of their deadlines.
            "HEXPIRE hx 1000 FIELDS 1 b".to_owned(),
            "SADD s b a 1 0".to_owned(),
            "SADD sn 30 1 100 20".to_owned(),
            "ZADD z 2 b 1 a 1.5 1".to_owned(),
            format!("HSET hh{}", numbers(3_000, " f# v#")),
            format!("SADD ss{}", numbers(3_000, " m#")),
            format!("SADD ssn{}", numbers(3_000, " #")),
            format!("ZADD zz{}", numbers(3_000, " # m#")),
        ];
        for command in &made {
            assert_eq!(ours.ask(command).await, theirs.ask(command).await);
        }
        let mut different = Vec::new();
        let scans = "HSCAN h/HSCAN hx/SSCAN s/SSCAN sn/ZSCAN z/HSCAN no/SSCAN no/ZSCAN no/HSCAN string/\
                     SSCAN string/ZSCAN string/HSCAN s/SSCAN z/ZSCAN h/SCAN";
        for scan in scans.split('/') {
            for &(words, is_wrong) in SCAN_WORDS {
                if scan == "SCAN" && !is_wrong {
                    continue;
                }
                let mut commands = vec![format!("{scan} {words}")];
                if let Some(options) = words.strip_prefix("0 ") {
                    // Any other cursor.
                    commands.push(format!("{scan} 12345678901 {options}"));
                }
                for command in commands {
                    let (ours, theirs) = (ours.ask(&command).await, theirs.ask(&command).await);
                    if ours != theirs {
                        different.push(format!("{command}: {ours} instead of {theirs}"));
                    }
                }
            }
        }
        assert!(different.is_empty(), "{}", different.join("\n"));
        for of in ["HSCAN hh", "SSCAN ss", "SSCAN ssn", "ZSCAN zz"] {
            for options in [
                "",
                "COUNT 100",
                "MATCH *9*",
                "MATCH nobody",
                "MATCH ?1* COUNT 1",
            ] {
                let theirs = scan(&mut theirs, of, options).await;
                let ours = scan(&mut ours, of, options).await;
                assert!(
                    ours == theirs,
                    "{of} {options}: {ours:?} instead of {theirs:?}"
                );
            }
        }
        let options = "COUNT 7 NOVALUES";
        let theirs = scan(&mut theirs, "HSCAN hh", options).await;
        assert_eq!(scan(&mut ours, "HSCAN hh", options).await, theirs);
        assert_eq!(theirs.len(), 3_000);
        drop(ours);
        iron.shutdown_and_join().expect("ironcache shutdown");
    });
}

/// Commands with which collections grow over each limit, and lose members again. The second word is the key.
fn grow_and_shrink() -> Vec<String> {
    let many = |from: usize, to: usize, of: &str| -> String {
        (from..to)
            .map(|n| of.replace('#', &format!("{n}")))
            .collect()
    };
    let long = |len: usize| "x".repeat(len);
    let element = format!(" #{}", long(97));
    let elements = |from: usize, to: usize| many(100 + from, 100 + to, &element);
    vec![
        // Hashes.
        format!("HSET h{}", many(0, 512, " f# v")),
        "HSET h f1 w".to_owned(),
        "HSET h more v".to_owned(),
        format!("HDEL h{}", many(0, 511, " f#")),
        format!("HSET h2 f {}", long(64)),
        format!("HSET h2 {} v", long(64)),
        format!("HSET h2 f {}", long(65)),
        "HSET h2 f v".to_owned(),
        format!("HSETNX h3 {} v", long(65)),
        format!("HSET h4{}", many(0, 513, " f# v")),
        "HSET h5 f 1 g 2".to_owned(),
        "HPEXPIRE h5 1000000 FIELDS 1 f".to_owned(),
        format!("HSET h5{}", many(0, 511, " f# v")),
        // Sets.
        format!("SADD s{}", many(0, 512, " #")),
        "SADD s 5".to_owned(),
        "SADD s 512".to_owned(),
        format!("SREM s{}", many(1, 513, " #")),
        format!("SADD s2{}", many(0, 127, " #")),
        "SADD s2 a".to_owned(),
        "SADD s2 b".to_owned(),
        format!("SREM s2{} a", many(0, 127, " #")),
        "SADD s3 007".to_owned(),
        "SREM s3 007".to_owned(),
        "SADD s3 7".to_owned(),
        "SADD s3 a".to_owned(),
        "SREM s3 a".to_owned(),
        format!("SADD s3 {}", long(64)),
        format!("SADD s3 {}", long(65)),
        format!("SADD s4{}", many(0, 128, " m#")),
        "SADD s4 more".to_owned(),
        format!("SADD s5{} a", many(0, 128, " #")),
        "SUNIONSTORE s6 s3 s4".to_owned(),
        "SINTERSTORE s7 s5 s5".to_owned(),
        "SDIFFSTORE s8 s5 s3".to_owned(),
        // Sorted sets.
        format!("ZADD z{}", many(0, 128, " 1 m#")),
        "ZADD z 2 m1".to_owned(),
        "ZADD z 1 more".to_owned(),
        format!("ZREM z{}", many(0, 128, " m#")),
        format!("ZADD z2 1 {}", long(64)),
        format!("ZADD z2 1 {}", long(65)),
        format!("ZADD z3{}", many(0, 129, " 1 m#")),
        "ZRANGESTORE z4 z3 0 127".to_owned(),
        "ZUNIONSTORE z5 1 z3".to_owned(),
        // Lists of elements with 100 bytes: 75 have less than 8 KB in both, 90 have more.
        format!("RPUSH l{}", elements(0, 75)),
        format!("RPUSH l{}", elements(75, 90)),
        format!("RPUSH l{}", elements(90, 200)),
        // Half of the 8 KB are 40.
        "LPOP l 155".to_owned(),
        "LPOP l 10".to_owned(),
        format!("LPUSH l0{}", elements(0, 200)),
        "RPOP l0 155".to_owned(),
        "RPOP l0 10".to_owned(),
        format!("RPUSH l{}", elements(0, 200)),
        "LTRIM l -45 -1".to_owned(),
        "LTRIM l -35 -1".to_owned(),
        format!("RPUSH l{}", elements(0, 200)),
        format!("LSET l 0 {}", long(9_000)),
        "LPOP l 190".to_owned(),
        "LPOP l 10".to_owned(),
        format!("RPUSH l2 a b {}", long(9_000)),
        "LINSERT l2 BEFORE b c".to_owned(),
        format!("LREM l2 0 {}", long(9_000)),
        format!("RPUSH l3{}", " a".repeat(5_000)),
        "LREM l3 -4900 a".to_owned(),
        "CONFIG SET list-max-listpack-size 10".to_owned(),
        "RPUSH l4 0 1 2 3 4 5 6 7 8 9".to_owned(),
        "RPUSH l4 10".to_owned(),
        "LTRIM l4 0 5".to_owned(),
        "LTRIM l4 0 4".to_owned(),
        "CONFIG SET list-max-listpack-size -2".to_owned(),
    ]
}

/// Near the limits of a list ours says something else than Redis, which counts a few bytes more for each element,
/// and is a `quicklist` as long as what is left is in more than one node. So the lists here are not near them.
#[test]
fn a_collection_has_the_encoding_that_it_has_in_redis() {
    let Some(redis) = redis_or_skip("a_collection_has_the_encoding_that_it_has_in_redis") else {
        return;
    };
    common::run(async {
        let (iron, port) = common::boot(1);
        let mut ours = common::Client::connect(port).await;
        let mut theirs = common::Client::connect(redis.port).await;
        let (mut different, mut seen) = (Vec::new(), BTreeMap::new());
        for step in grow_and_shrink() {
            assert_eq!(ours.ask(&step).await, theirs.ask(&step).await, "{step:.80}");
            let key = step.split(' ').nth(1).expect("it names a key");
            let command = format!("OBJECT ENCODING {key}");
            let (ours, theirs) = (ours.ask(&command).await, theirs.ask(&command).await);
            if ours != theirs {
                different.push(format!("{step:.80}: {ours} instead of {theirs}"));
            }
            *seen.entry(theirs).or_insert(0) += 1;
        }
        assert!(different.is_empty(), "{}", different.join("\n"));
        for name in "intset listpack listpackex hashtable skiplist quicklist".split(' ') {
            assert!(seen.contains_key(&format!("${name}")), "{name}: {seen:?}");
        }
        drop(ours);
        iron.shutdown_and_join().expect("ironcache shutdown");
    });
}

/// What a client may send, byte for byte: whether it is written well or not.
const SENT_AS_IT_IS: &[&str] = &[
    // Lines.
    "SET a 1\r\nGET a\nget \t a\r\n",
    "\r\n\n \r\n\t\nPING\r\n",
    "ECHO \"b c\"\r\nECHO 'b \" c'\r\nECHO b\"c d\"\r\nECHO b'c d'\r\nECHO \"\"\r\nECHO ''\r\n",
    "ECHO \"\\x41\\x7e\\xZZ\\x4\\n\\r\\t\\b\\a\\\\\\\"\\q\"\r\n",
    "ECHO 'it\\'s \\n \\x41 \\\\'\r\nECHO a\\nb\r\n",
    "\x0b\x0cECHO\t\x0ba\x0bb\r\nECHO 'a'\x0b\r\n",
    "ECHO \"a\"b\r\nPING\r\n",
    "ECHO 'a'b\r\nPING\r\n",
    "ECHO \"a\r\nPING\r\n",
    "ECHO 'a\\'\r\nPING\r\n",
    "\"ECHO\" a\r\n\"\"\r\n",
    "POST / HTTP/1.1\r\nHost: here\r\n\r\nPING\r\n",
    // Arrays.
    "*0\r\n*-1\r\n*-7\r\n*1\r\n$4\r\nPING\r\n",
    "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n*2\r\n$4\r\nECHO\r\n$2\r\n\r\n\r\n",
    "*2\r\n$4\r\nPING\r\n",
    "*x\r\nPING\r\n",
    "*\r\nPING\r\n",
    "* 1\r\nPING\r\n",
    "*+1\r\n$4\r\nPING\r\n",
    "*01\r\n$4\r\nPING\r\n",
    "*-0\r\nPING\r\n",
    "*1\r\n$04\r\nPING\r\n",
    "*99999999999999999999\r\nPING\r\n",
    "*1\r\nPING\r\n",
    "*1\r\n+PING\r\n",
    "*1\r\n$x\r\nPING\r\n",
    "*1\r\n$-1\r\nPING\r\n",
    "*1\r\n$536870913\r\nPING\r\n",
];

/// Whatever a client sends means the same, or is wrong in the same words. Before it has logged in it may not
/// send much.
#[test]
fn what_a_client_sends_is_read_as_in_redis() {
    const QUIT: &str = "*1\r\n$4\r\nQUIT\r\n";
    let Some(redis) = redis_or_skip("what_a_client_sends_is_read_as_in_redis") else {
        return;
    };
    // The bytes that come back until the server closes the connection.
    let answer = async |port: u16, sent: &str| {
        let mut client = common::Client::connect(port).await;
        client.try_send_bytes(sent.as_bytes()).await;
        client.all_bytes().await.escape_ascii().to_string()
    };
    let long = "1".repeat(70_000);
    let too_long = [
        long.clone(),
        format!("*{long}"),
        format!("*1\r\n${long}"),
        format!("PING\r\n*2\r\n${long}"),
    ];
    let word = "x".repeat(16 * 1024);
    let before_login = [
        "PING\r\nGET a\r\n*0\r\n".to_owned(),
        "*10\r\n$6\r\nEXISTS\r\n".to_owned() + &"$1\r\nx\r\n".repeat(9),
        "*11\r\n$4\r\nPING\r\n".to_owned(),
        "PING\r\n*11\r\n".to_owned(),
        format!("*2\r\n$4\r\nECHO\r\n$16384\r\n{word}\r\n"),
        "*2\r\n$4\r\nECHO\r\n$16385\r\n".to_owned(),
        "AUTH x\r\n*2\r\n$4\r\nECHO\r\n$16385\r\n".to_owned(),
        format!("AUTH secret\r\n*2\r\n$4\r\nECHO\r\n$16385\r\nx{word}\r\n"),
        "AUTH secret\r\n*11\r\n$6\r\nEXISTS\r\n".to_owned() + &"$1\r\nx\r\n".repeat(10),
        "AUTH secret\r\nRESET\r\n*11\r\n".to_owned(),
    ];
    common::run(async {
        for shards in [1, 4] {
            let (iron, port) = common::boot(shards);
            let mut different = Vec::new();
            let mut compare = async |sent: &str| {
                let [ours, theirs] = [answer(port, sent).await, answer(redis.port, sent).await];
                if ours != theirs {
                    let sent: String = sent.escape_default().take(200).collect();
                    different.push(format!("{sent}: {ours} instead of {theirs}"));
                }
            };
            for sent in SENT_AS_IT_IS {
                compare(&format!("{sent}{QUIT}")).await;
            }
            for sent in &too_long {
                compare(sent).await;
            }
            compare(&format!("CONFIG SET requirepass secret\r\n{QUIT}")).await;
            for sent in &before_login {
                compare(&format!("{sent}{QUIT}")).await;
            }
            let no_password = "AUTH secret\r\nCONFIG SET requirepass \"\"\r\n";
            compare(&format!("{no_password}{QUIT}")).await;
            assert!(
                different.is_empty(),
                "{shards} shards:\n{}",
                different.join("\n")
            );
            iron.shutdown_and_join().expect("ironcache shutdown");
        }
    });
}

/// The commands that Redis does not have.
const ONLY_OURS: &[&str] = &[
    "cluster|cancelslotmigrations",
    "cluster|migrateslots",
    "cluster|rebalance",
    "cluster|recover",
    "delifeq",
    "hgetdel",
    "hgetex",
    "hotkeys",
    "hotkeys|get",
    "hotkeys|help",
    "hotkeys|reset",
    "hotkeys|start",
    "hotkeys|stop",
    "hsetex",
    "msetex",
];

/// What Redis says about a command and is not so here: its name, their word, and ours.
const DESCRIBED_OTHERWISE: &[(&str, &str, &str)] = &[
    // Slots may come after the node.
    ("cluster|replicate", ":3", ":-3"),
    // It has one key, and that is always in the same place.
    ("sort_ro", "+movablekeys", ""),
    // A client that only wants to listen may do so when the memory is full.
    ("subscribe", "+denyoom", ""),
    ("psubscribe", "+denyoom", ""),
    ("ssubscribe", "+denyoom", ""),
];

/// What our help says and that of Redis does not, because something is different here.
const OWN_HELP: &[&str] = &[
    "CLIENT +    * ADDR <ip:port>",
    "CLIENT +    * LADDR <ip:port>",
    "CLIENT +    * ID <client-id> [<client-id> ...]",
    "CLIENT +      Return the clients with these ids.",
    "CLIENT +    Protect current client connection from eviction. No connection is ever evicted here.",
    "CLIENT +    Accepted and shown in CLIENT LIST, but without an effect so far.",
    "LATENCY +    Accepted, but nothing is drawn so far.",
    "MEMORY +    Return memory in bytes used by <key> and its value. Nothing is sampled, so <count>",
    "MEMORY +    has no effect.",
];

/// Put what `COMMAND` says about one command, and about its subcommands, into `all`. Flags are left out that
/// ours never has: they are about scripts, and about a server that is still reading its snapshot.
fn collect_descriptions(entry: &common::Reply, all: &mut BTreeMap<String, Vec<String>>) {
    const NOT_HERE: &[&str] = &[
        "+allow_busy",
        "+asking",
        "+loading",
        "+no_async_loading",
        "+no_mandatory_keys",
        "+noscript",
        "+skip_monitor",
        "+skip_slowlog",
        "+stale",
    ];
    let common::Reply::Array(parts) = entry else {
        panic!("{entry} is no list");
    };
    let [
        name,
        _arity,
        _flags,
        _first,
        _last,
        _step,
        _categories,
        _tips,
        _keys,
        subcommands,
    ] = &parts[..]
    else {
        panic!("{entry}");
    };
    // The tips and the detailed places of the keys are empty in ours.
    let words = parts[1..7].iter().flat_map(|part| match part {
        common::Reply::One(word) => vec![word.clone()],
        common::Reply::Array(words) => words.iter().map(ToString::to_string).collect(),
    });
    let words = words.filter(|word| !NOT_HERE.contains(&word.as_str()));
    all.insert(name.to_string().replace('$', ""), words.collect());
    // Without any this is an empty set, which is shown as `[~]`.
    if let common::Reply::Array(subcommands) = subcommands {
        for sub in subcommands.iter().filter(|sub| sub.to_string() != "~") {
            collect_descriptions(sub, all);
        }
    }
}

/// A cluster client reads this to find the node for a command, and rules like `+@read` go by the categories.
#[test]
fn commands_are_described_as_in_redis() {
    let Some(redis) = redis_or_skip("commands_are_described_as_in_redis") else {
        return;
    };
    common::run(async {
        let (iron, port) = common::boot(2);
        let mut both = Vec::new();
        for port in [port, redis.port] {
            let mut client = common::Client::connect(port).await;
            // Here a set can be told apart from a list.
            client.ask_well("HELLO 3").await;
            client.send(["COMMAND"]).await;
            let common::Reply::Array(entries) = client.value().await else {
                panic!("no list");
            };
            let mut all = BTreeMap::new();
            for entry in &entries {
                collect_descriptions(entry, &mut all);
            }
            both.push(all);
        }
        let [ours, theirs] = &mut both[..] else {
            unreachable!("there are two");
        };
        let only_ours: Vec<_> = ours
            .keys()
            .filter(|name| !theirs.contains_key(*name))
            .collect();
        assert_eq!(only_ours, ONLY_OURS);
        for (name, word, instead) in DESCRIBED_OTHERWISE {
            let words = theirs.get_mut(*name).expect("Redis has it");
            let place = words
                .iter()
                .position(|w| w == word)
                .expect("it still says so");
            words[place] = (*instead).to_owned();
            words.retain(|word| !word.is_empty());
        }
        let different: Vec<_> = ours
            .iter()
            .filter_map(|(name, ours)| Some((name, ours, theirs.get(name)?)))
            .filter(|(_, ours, theirs)| ours != theirs)
            .map(|(name, ours, theirs)| {
                format!("{name}: {} instead of {}", ours.join(" "), theirs.join(" "))
            })
            .collect();
        assert!(different.is_empty(), "{}", different.join("\n"));

        // The help is that of Redis as well, without what is missing.
        let mut sides = [
            common::Client::connect(port).await,
            common::Client::connect(redis.port).await,
        ];
        let mut only_ours = Vec::new();
        for command in [
            "ACL", "CLIENT", "CLUSTER", "COMMAND", "CONFIG", "LATENCY", "MEMORY", "OBJECT",
            "PUBSUB", "SLOWLOG",
        ] {
            let mut lines = Vec::new();
            for side in &mut sides {
                side.send([format!("{command} HELP")]).await;
                lines.push(match side.value().await {
                    common::Reply::Array(lines) => lines,
                    error @ common::Reply::One(_) => vec![error],
                });
            }
            let theirs = lines.pop().expect("the lines of Redis");
            let ours = lines.pop().expect("our lines");
            let ours = ours.iter().filter(|line| !theirs.contains(line));
            only_ours.extend(ours.map(|line| format!("{command} {line}")));
        }
        assert_eq!(only_ours, OWN_HELP);
        drop(sides);
        iron.shutdown_and_join().expect("ironcache shutdown");
    });
}

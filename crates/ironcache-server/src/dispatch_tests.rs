// SPDX-License-Identifier: MIT OR Apache-2.0

use super::*;
use crate::command_stats::{Outcome, Ran, command_name};
use crate::replies::Allowance;
use bytes::Bytes;
use ironcache_env::{Clock, Monotonic, TestEnv};
use ironcache_eviction::{Policy, map_policy_name};
use ironcache_protocol::{ErrorCode, encode_to_vec};
use ironcache_storage::{CountingAccounting, HashValue, Lookups};
use ironcache_store::ShardStore;
use ironcache_store::kvobj::CollVal;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[path = "client_command_tests.rs"]
mod client_command;
#[path = "expire_time_tests.rs"]
mod expire_times;
#[path = "extreme_arguments_tests.rs"]
mod extreme_arguments;
#[path = "hash_deadline_tests.rs"]
mod hash_deadlines;
#[path = "keyspace_event_tests.rs"]
mod keyspace_events;
#[path = "tracked_reads_tests.rs"]
mod tracked_reads;

/// The store type the dispatch tests drive: the concrete per-shard store wired
/// with a real eviction policy (so it satisfies the `Admit` bound dispatch now
/// requires). Defaults to the cache-mode policy.
type TestStore = ShardStore<Policy, CountingAccounting>;

/// A test store with `databases` DBs and the given policy.
fn store_with(databases: u32, policy: Policy) -> TestStore {
    ShardStore::with_hooks(databases, policy, CountingAccounting::new())
}

/// The default test store (cache mode, ceiling off).
fn test_store(databases: u32) -> TestStore {
    store_with(databases, Policy::cache_default())
}

fn ctx(pass: Option<&str>) -> ServerContext {
    ctx_full(pass, 0, "allkeys-lru")
}

/// A test context with an explicit requirepass, maxmemory ceiling, and policy name
/// seeded into the runtime overlay (so the generation-gated swap + ceiling tests
/// can drive the shared cell directly).
fn ctx_full(pass: Option<&str>, maxmemory: u64, policy: &str) -> ServerContext {
    let boot = ironcache_config::Config {
        maxmemory,
        maxmemory_policy: policy.to_owned(),
        // `Config::requirepass` holds the SHA-256 HEX at rest (#65), so the test
        // harness hashes the test PLAINTEXT just as a real boot would (resolve()
        // hashes it). AUTH with the plaintext then verifies by hashing the guess and
        // matching this digest.
        requirepass: pass.map(|p| ironcache_config::sha256_hex(p.as_bytes())),
        databases: 16,
        shards: 1,
        ..ironcache_config::Config::default()
    };
    let runtime = RuntimeConfig::from_config(&boot);
    let acl = crate::acl::AclState::from_requirepass(boot.requirepass.as_deref());
    ServerContext {
        runtime,
        acl,
        databases: 16,
        shards: 1,
        info: ServerInfo {
            tcp_port: 6379,
            shards: 1,
            pid: 1,
            started_at: Monotonic::ZERO,
            maxmemory,
            maxmemory_policy: "allkeys-lru",
            mem_allocator: "jemalloc",
            cluster_node_id: "0000000000000000000000000000000000000000",
            run_id: "0000000000000000000000000000000000000000",
            cluster_enabled: false,
            replication_protocol: 1,
            live_upgrade_enabled: false,
        },
        cluster: None,
        raft: None,
        replication: None,
        metrics_registry: None,
        persist_stats: None,
        process_memory: std::sync::Arc::new(ironcache_observe::ProcessMemoryGauge::new()),
        conn_gate: std::sync::Arc::new(ironcache_observe::ConnectionGate::new()),
        slowlog: std::sync::Arc::new(ironcache_observe::SlowLog::new()),
        latency: std::sync::Arc::new(ironcache_observe::LatencyMonitor::new()),
        cpu_time: ironcache_observe::CpuTime::default,
        clients: std::sync::Arc::new(ironcache_observe::ClientRegistry::new()),
        hotkeys: std::sync::Arc::new(ironcache_observe::Hotkeys::new()),
        boot,
    }
}

fn state(ctx: &ServerContext) -> ConnState {
    ConnState::new(
        7,
        ProtoVersion::Resp2,
        ctx.requires_auth(),
        "127.0.0.1:1".to_owned(),
        "127.0.0.1:6379".to_owned(),
    )
}

fn req(parts: &[&[u8]]) -> Request {
    Request {
        args: parts.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
    }
}

fn run(ctx: &ServerContext, st: &mut ConnState, parts: &[&[u8]]) -> Value {
    let mut env = TestEnv::new(1);
    let mut store = test_store(ctx.databases);
    let zero = || CounterSnapshot::default();
    let mut deltas = CounterDeltas::default();
    let mut shard_gen = ctx.runtime.generation();
    dispatch(
        ctx,
        st,
        &mut env,
        &mut store,
        UnixMillis(0),
        &mut shard_gen,
        &zero,
        &|| None,
        &MemoryInfo::default,
        &mut deltas,
        &req(parts),
    )
}

/// Like [`run`] but threads a caller-owned store and `now`, for the data-command
/// tests that need state to persist across calls (SET then GET) and a clock to
/// advance (EX/lazy expiry).
fn run_on(
    ctx: &ServerContext,
    st: &mut ConnState,
    store: &mut TestStore,
    now: UnixMillis,
    parts: &[&[u8]],
) -> Value {
    let (reply, _deltas) = run_on_deltas(ctx, st, store, now, parts);
    reply
}

/// Like [`run_on`] but also returns the [`CounterDeltas`] dispatch produced
/// (the active-drain expiry count and keyspace hit/miss), for the counter tests.
fn run_on_deltas(
    ctx: &ServerContext,
    st: &mut ConnState,
    store: &mut TestStore,
    now: UnixMillis,
    parts: &[&[u8]],
) -> (Value, CounterDeltas) {
    let mut env = TestEnv::new(1);
    let zero = || CounterSnapshot::default();
    let mut deltas = CounterDeltas::default();
    let mut shard_gen = ctx.runtime.generation();
    let reply = dispatch(
        ctx,
        st,
        &mut env,
        store,
        now,
        &mut shard_gen,
        &zero,
        &|| None,
        &MemoryInfo::default,
        &mut deltas,
        &req(parts),
    );
    // The server takes what the store has counted after each command, too.
    let Lookups { hits, misses } = std::mem::take(store.lookups());
    deltas.keyspace_hits += hits;
    deltas.keyspace_misses += misses;
    (reply, deltas)
}

/// A reply as text.
fn text(value: &Value) -> String {
    let list = |items: &[Value]| {
        let items: Vec<String> = items.iter().map(text).collect();
        format!("[{}]", items.join(" "))
    };
    match value {
        Value::SimpleString(line) => line.clone(),
        Value::Error(error) => error.line(),
        Value::Integer(number) => number.to_string(),
        Value::BulkString(Some(bytes)) | Value::VerbatimString { data: bytes, .. } => {
            String::from_utf8_lossy(bytes).into_owned()
        }
        Value::Null | Value::BulkString(None) | Value::Array(None) => "nil".to_owned(),
        Value::Array(Some(items)) | Value::Set(items) => list(items),
        Value::Map(pairs) => {
            let items = pairs.iter().flat_map(|(field, value)| [field, value]);
            list(&items.cloned().collect::<Vec<_>>())
        }
        other => format!("{other:?}"),
    }
}

#[test]
fn ping_variants() {
    let c = ctx(None);
    let mut s = state(&c);
    assert_eq!(run(&c, &mut s, &[b"PING"]), Value::simple("PONG"));
    assert_eq!(
        run(&c, &mut s, &[b"ping", b"hi"]),
        Value::BulkString(Some(Bytes::from_static(b"hi")))
    );
    assert_eq!(run(&c, &mut s, &[b"PinG"]), Value::simple("PONG")); // case-insensitive
}

#[test]
fn lolwut_returns_version_banner() {
    let c = ctx(None);
    let mut s = state(&c);
    // A text naming the server, and no error (health probes rely on this): in the bare form, for a VERSION
    // with an integer (the name of the command may have small letters), and, as Redis is lenient, with any
    // other words.
    for command in [
        &[&b"LOLWUT"[..]][..],
        &[b"lolwut", b"version", b"5"],
        &[b"LOLWUT", b"NOPE"],
    ] {
        let reply = run(&c, &mut s, command);
        assert!(matches!(reply, Value::VerbatimString { .. }), "{reply:?}");
        assert!(text(&reply).starts_with("IronCache ver. "), "{reply:?}");
    }
    // The ONE error path, byte-faithful to Redis: VERSION with a non-integer value.
    match run(&c, &mut s, &[b"LOLWUT", b"VERSION", b"notanint"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR value is not an integer or out of range"),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn unknown_command_is_byte_exact() {
    let c = ctx(None);
    let mut s = state(&c);
    let v = run(&c, &mut s, &[b"FROBNICATE", b"a", b"b"]);
    match v {
        Value::Error(e) => assert_eq!(
            e.line(),
            "-ERR unknown command 'FROBNICATE', with args beginning with: 'a' 'b' "
        ),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn hello_no_version_keeps_proto_and_returns_map() {
    let c = ctx(None);
    let mut s = state(&c);
    let v = run(&c, &mut s, &[b"HELLO"]);
    assert!(matches!(v, Value::Map(_)));
    assert_eq!(s.proto, ProtoVersion::Resp2);
}

#[test]
fn hello_3_upgrades_proto() {
    let c = ctx(None);
    let mut s = state(&c);
    let v = run(&c, &mut s, &[b"HELLO", b"3"]);
    assert!(matches!(v, Value::Map(_)));
    assert_eq!(s.proto, ProtoVersion::Resp3);
}

#[test]
fn hello_bad_version_is_noproto_and_does_not_switch() {
    let c = ctx(None);
    let mut s = state(&c);
    let v = run(&c, &mut s, &[b"HELLO", b"4"]);
    match v {
        Value::Error(e) => assert_eq!(e.line(), "-NOPROTO unsupported protocol version"),
        other => panic!("expected NOPROTO, got {other:?}"),
    }
    assert_eq!(s.proto, ProtoVersion::Resp2);
    for version in [&b"three"[..], b"03", b"+3", b""] {
        let reply = text(&run(&c, &mut s, &[b"HELLO", version]));
        assert_eq!(
            reply,
            "-ERR Protocol version is not an integer or out of range"
        );
        assert_eq!(s.proto, ProtoVersion::Resp2);
    }
}

#[test]
fn hello_with_setname() {
    let c = ctx(None);
    let mut s = state(&c);
    let _ = run(&c, &mut s, &[b"HELLO", b"3", b"SETNAME", b"app1"]);
    assert_eq!(s.client.names().name, "app1");
    assert_eq!(s.proto, ProtoVersion::Resp3);

    // A name that no client can have changes nothing.
    let v = run(&c, &mut s, &[b"HELLO", b"2", b"SETNAME", b"a b"]);
    assert_eq!(
        text(&v),
        "-ERR Client names cannot contain spaces, newlines or special characters."
    );
    assert_eq!(s.client.names().name, "app1");
    assert_eq!(s.proto, ProtoVersion::Resp3);
}

#[test]
fn hello_auth_success_and_failure() {
    let c = ctx(Some("s3cr3t"));
    let mut s = state(&c);
    // Wrong pass -> wrongpass, proto unchanged, not authenticated.
    let v = run(&c, &mut s, &[b"HELLO", b"3", b"AUTH", b"default", b"nope"]);
    assert!(matches!(v, Value::Error(_)));
    assert!(!s.authenticated);
    // Correct pass -> map, authenticated, proto upgraded.
    let v = run(
        &c,
        &mut s,
        &[b"HELLO", b"3", b"AUTH", b"default", b"s3cr3t"],
    );
    assert!(matches!(v, Value::Map(_)));
    assert!(s.authenticated);
    assert_eq!(s.proto, ProtoVersion::Resp3);
}

#[test]
fn auth_no_password_configured() {
    let c = ctx(None);
    let mut s = state(&c);
    let v = run(&c, &mut s, &[b"AUTH", b"whatever"]);
    match v {
        Value::Error(e) => assert!(e.line().starts_with(
            "-ERR AUTH <password> called without any password configured for the default user"
        )),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn noauth_gate_blocks_until_authenticated() {
    let c = ctx(Some("pw"));
    let mut s = state(&c);
    // PING before auth is refused.
    let v = run(&c, &mut s, &[b"PING"]);
    match v {
        Value::Error(e) => assert_eq!(e.line(), "-NOAUTH Authentication required."),
        other => panic!("expected NOAUTH, got {other:?}"),
    }
    // AUTH then PING works.
    assert_eq!(run(&c, &mut s, &[b"AUTH", b"pw"]), Value::ok());
    assert_eq!(run(&c, &mut s, &[b"PING"]), Value::simple("PONG"));
}

#[test]
fn auth_correct_password_succeeds_wrong_password_is_wrongpass() {
    // The constant-time compare must still be CORRECT: the exact password
    // authenticates, and any mismatch (wrong content, or a prefix/suffix of the
    // secret) is WRONGPASS. We cannot test timing here, only that the constant-time
    // path returns the right answer.
    let c = ctx(Some("s3cr3t"));
    // Correct password authenticates.
    let mut ok = state(&c);
    assert_eq!(run(&c, &mut ok, &[b"AUTH", b"s3cr3t"]), Value::ok());
    // A same-length wrong password is WRONGPASS.
    let mut bad = state(&c);
    match run(&c, &mut bad, &[b"AUTH", b"s3cr3T"]) {
        Value::Error(e) => assert_eq!(
            e.line(),
            "-WRONGPASS invalid username-password pair or user is disabled."
        ),
        other => panic!("expected WRONGPASS, got {other:?}"),
    }
    // A shorter password sharing the secret's prefix is WRONGPASS (length differs).
    let mut shortp = state(&c);
    match run(&c, &mut shortp, &[b"AUTH", b"s3cr3"]) {
        Value::Error(e) => assert!(e.line().starts_with("-WRONGPASS")),
        other => panic!("expected WRONGPASS, got {other:?}"),
    }
    // A longer password with the secret as a prefix is WRONGPASS.
    let mut longp = state(&c);
    match run(&c, &mut longp, &[b"AUTH", b"s3cr3t!"]) {
        Value::Error(e) => assert!(e.line().starts_with("-WRONGPASS")),
        other => panic!("expected WRONGPASS, got {other:?}"),
    }
}

#[test]
fn requirepass_stored_as_hash_not_plaintext() {
    // SECURITY (#65): the runtime overlay the auth path reads holds ONLY the SHA-256
    // hex digest of the password, never the plaintext.
    let c = ctx(Some("s3cr3t"));
    let stored = c.runtime.requirepass().expect("requirepass should be set");
    assert_eq!(stored, ironcache_config::sha256_hex(b"s3cr3t"));
    assert_eq!(stored.len(), 64);
    assert_ne!(stored, "s3cr3t");
    // The boot config likewise holds the digest, not the plaintext.
    assert_eq!(
        c.boot.requirepass.as_deref(),
        Some(ironcache_config::sha256_hex(b"s3cr3t").as_str())
    );
    assert_ne!(c.boot.requirepass.as_deref(), Some("s3cr3t"));
}

#[test]
fn config_set_requirepass_then_auth_with_plaintext_succeeds() {
    // SECURITY (#65): hash-on-set (CONFIG SET) and hash-on-verify (AUTH) converge.
    // A CONFIG SET requirepass <plaintext> stores the digest; AUTH with that SAME
    // plaintext then authenticates (the guess is hashed and matches the stored
    // digest), while a wrong plaintext is WRONGPASS.
    let c = ctx(None);
    let mut admin = state(&c);
    // No password yet: AUTH reports no-password-configured.
    match run(&c, &mut admin, &[b"AUTH", b"newpass"]) {
        Value::Error(e) => assert!(e.line().starts_with(
            "-ERR AUTH <password> called without any password configured for the default user"
        )),
        other => panic!("expected auth_no_password_set, got {other:?}"),
    }
    // CONFIG SET requirepass with a plaintext password.
    assert_eq!(
        run(
            &c,
            &mut admin,
            &[b"CONFIG", b"SET", b"requirepass", b"newpass"]
        ),
        Value::ok()
    );
    // The overlay now holds the DIGEST, not the plaintext.
    assert_eq!(
        c.runtime.requirepass().as_deref(),
        Some(ironcache_config::sha256_hex(b"newpass").as_str())
    );
    // A fresh connection (built once a password is configured) starts unauthenticated.
    let mut fresh = state(&c);
    assert!(!fresh.authenticated);
    assert_eq!(run(&c, &mut fresh, &[b"AUTH", b"newpass"]), Value::ok());
    assert!(fresh.authenticated);
    // A wrong plaintext is a digest mismatch -> WRONGPASS.
    let mut wrong = state(&c);
    match run(&c, &mut wrong, &[b"AUTH", b"nope"]) {
        Value::Error(e) => assert!(e.line().starts_with("-WRONGPASS")),
        other => panic!("expected WRONGPASS, got {other:?}"),
    }
}

/// A password may be any bytes at all, not only text.
#[test]
fn a_password_need_not_be_text() {
    let c = ctx(None);
    let mut admin = state(&c);
    let password: &[u8] = b"\xffp\x00w\xfe";
    let set: &[&[u8]] = &[b"CONFIG", b"SET", b"requirepass", password];
    assert_eq!(run(&c, &mut admin, set), Value::ok());
    let mut fresh = state(&c);
    assert!(!fresh.authenticated);
    assert_eq!(run(&c, &mut fresh, &[b"AUTH", password]), Value::ok());
}

/// `CONFIG SET` changes all it is given or nothing. Whoever gets an error must not find the password
/// changed all the same.
#[test]
fn config_set_with_an_error_in_it_changes_nothing() {
    let c = ctx(None);
    let mut admin = state(&c);
    let bad_ends: [[&[u8]; 2]; 3] = [
        [b"nosuch", b"1"],
        [b"maxmemory-policy", b"allkeys-lfru"],
        [b"databases", b"8"],
    ];
    for [name, value] in bad_ends {
        let set: &[&[u8]] = &[
            b"CONFIG",
            b"SET",
            b"maxmemory",
            b"100mb",
            b"requirepass",
            b"pw",
            name,
            value,
        ];
        match run(&c, &mut admin, set) {
            Value::Error(e) => {
                let name = String::from_utf8_lossy(name);
                assert!(e.line().contains(&*name), "{name}: {}", e.line());
            }
            other => panic!("expected an error, got {other:?}"),
        }
        assert_eq!(c.runtime.maxmemory(), c.boot.maxmemory);
        assert!(!c.requires_auth());
    }
    let set: &[&[u8]] = &[
        b"CONFIG",
        b"SET",
        b"maxmemory",
        b"100mb",
        b"requirepass",
        b"pw",
    ];
    assert_eq!(run(&c, &mut admin, set), Value::ok());
    assert_eq!(c.runtime.maxmemory(), 100 << 20);
    assert!(c.requires_auth());
}

#[test]
fn select_range_validation() {
    let c = ctx(None);
    let mut s = state(&c);
    assert_eq!(run(&c, &mut s, &[b"SELECT", b"3"]), Value::ok());
    assert_eq!(s.db, 3);
    match run(&c, &mut s, &[b"SELECT", b"16"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR DB index is out of range"),
        other => panic!("expected range error, got {other:?}"),
    }
    match run(&c, &mut s, &[b"SELECT", b"-1"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR DB index is out of range"),
        other => panic!("expected range error, got {other:?}"),
    }
    match run(&c, &mut s, &[b"SELECT", b"abc"]) {
        Value::Error(e) => assert!(e.line().contains("not an integer")),
        other => panic!("expected int error, got {other:?}"),
    }
}

#[test]
fn quit_sets_close_and_replies_ok() {
    let c = ctx(None);
    let mut s = state(&c);
    assert_eq!(run(&c, &mut s, &[b"QUIT"]), Value::ok());
    assert!(s.should_close);
}

#[test]
fn reset_clears_state() {
    let c = ctx(None);
    let mut s = state(&c);
    let _ = run(&c, &mut s, &[b"HELLO", b"3", b"SETNAME", b"x"]);
    let _ = run(&c, &mut s, &[b"SELECT", b"5"]);
    let v = run(&c, &mut s, &[b"RESET"]);
    assert_eq!(v, Value::SimpleString("RESET".to_owned()));
    assert_eq!(s.proto, ProtoVersion::Resp2);
    assert_eq!(s.db, 0);
    assert_eq!(s.client.names().name, "");
}

#[test]
fn info_delegates_and_includes_port() {
    let c = ctx(None);
    let mut s = state(&c);
    assert!(info_text(&c, &mut s, &[]).contains("tcp_port:6379"));
}

/// What INFO says.
fn info_text(c: &ServerContext, s: &mut ConnState, section: &[&[u8]]) -> String {
    let mut args: Vec<&[u8]> = vec![b"INFO"];
    args.extend_from_slice(section);
    let reply = run(c, s, &args);
    assert!(matches!(reply, Value::VerbatimString { .. }), "{reply:?}");
    text(&reply)
}

#[test]
fn info_and_wait_know_the_replicas() {
    let mut c = ctx(None);
    let mut s = state(&c);
    let body = info_text(&c, &mut s, &[b"replication"]);
    assert!(
        body.contains("role:master\r\nconnected_slaves:0\r\n"),
        "{body}"
    );
    let wait: &[&[u8]] = &[b"WAIT", b"1", b"0"];
    assert_eq!(run(&c, &mut s, wait), Value::Integer(0));

    let [me, other] = ["1", "2"].map(|digit| digit.repeat(40));
    let nodes = [(&me, 7004), (&other, 7005)].map(|(id, port)| {
        let (id, host) = (id.as_str().into(), "10.0.0.5".into());
        ironcache_cluster::NodeEntry { id, host, port }
    });
    let [mine, others] = nodes;
    let nodes = vec![(mine, vec![[0, 16383]]), (others, vec![])];
    let map = ironcache_cluster::SlotMap::build(nodes, &me).unwrap();
    let replication = ironcache_repl::status::Replication::new(1, 1);
    let replication = std::sync::Arc::new(replication);
    let pairing = ironcache_repl::pairing::Pairing::new(1, 1).unwrap();
    let changes = std::sync::atomic::AtomicU64::new(190);
    replication.set_head(0, std::sync::Arc::new(changes));
    let link = replication.link_to_replica(&other, pairing, (0, 0));
    link.complete(190, replication.now());
    c.cluster = Some(std::sync::Arc::new(map));
    c.replication = Some(replication);
    let body = info_text(&c, &mut s, &[b"replication"]);
    assert!(
        body.contains("slave0:ip=10.0.0.5,port=7005,state=online,offset=190,lag="),
        "{body}"
    );
    assert_eq!(run(&c, &mut s, wait), Value::Integer(1));
}

// -- Data commands through dispatch over a real ShardStore. --

fn bulk(b: &[u8]) -> Value {
    Value::BulkString(Some(Bytes::copy_from_slice(b)))
}

#[test]
fn set_then_get_round_trips() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"foo", b"bar"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"foo"]),
        bulk(b"bar")
    );
    // Missing key -> null.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"nope"]),
        Value::Null
    );
}

#[test]
fn set_nx_only_when_absent() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v1", b"NX"]),
        Value::ok()
    );
    // Second NX on a present key -> nil, value unchanged.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v2", b"NX"]),
        Value::Null
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"v1"));
}

#[test]
fn set_xx_only_when_present() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // XX on absent key -> nil, nothing written.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v", b"XX"]),
        Value::Null
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
    // Create, then XX overwrite works.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v2", b"XX"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"v2"));
}

#[test]
fn set_get_returns_old_value() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"old"]);
    // SET k new XX GET -> returns old, writes new.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", b"k", b"new", b"XX", b"GET"]
        ),
        bulk(b"old")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]),
        bulk(b"new")
    );
    // SET GET on an absent key returns null and writes the new value.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"fresh", b"v", b"GET"]),
        Value::Null
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"fresh"]),
        bulk(b"v")
    );
}

#[test]
fn set_keepttl_preserves_deadline() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    // Set with a 100-second TTL at t=0 (deadline 100000ms).
    run_on(
        &c,
        &mut s,
        &mut st,
        UnixMillis(0),
        &[b"SET", b"k", b"a", b"EX", b"100"],
    );
    // KEEPTTL overwrite at t=1000: value changes, deadline preserved.
    run_on(
        &c,
        &mut s,
        &mut st,
        UnixMillis(1_000),
        &[b"SET", b"k", b"b", b"KEEPTTL"],
    );
    // Alive AT the original deadline (Valkey boundary is `now > deadline`).
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(100_000), &[b"GET", b"k"]),
        bulk(b"b")
    );
    // Expired one ms past the original deadline (KEEPTTL kept it, did not extend).
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(100_001), &[b"GET", b"k"]),
        Value::Null
    );
}

#[test]
fn set_ex_stores_deadline_and_lazy_expires() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    // EX 10 at t=0 -> deadline 10000ms.
    run_on(
        &c,
        &mut s,
        &mut st,
        UnixMillis(0),
        &[b"SET", b"k", b"v", b"EX", b"10"],
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(9_999), &[b"GET", b"k"]),
        bulk(b"v")
    );
    // Alive AT the deadline (Valkey boundary is `now > deadline`).
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(10_000), &[b"GET", b"k"]),
        bulk(b"v")
    );
    // Expired one ms past the deadline.
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(10_001), &[b"GET", b"k"]),
        Value::Null
    );
}

#[test]
fn set_conflicting_options_is_syntax_error() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for opts in [
        vec![b"SET".as_slice(), b"k", b"v", b"NX", b"XX"],
        vec![b"SET", b"k", b"v", b"EX", b"1", b"PX", b"1"],
        vec![b"SET", b"k", b"v", b"EX", b"1", b"KEEPTTL"],
        vec![b"SET", b"k", b"v", b"BOGUS"],
    ] {
        match run_on(&c, &mut s, &mut st, t, &opts) {
            Value::Error(e) => assert_eq!(e.line(), "-ERR syntax error", "{opts:?}"),
            other => panic!("expected syntax error for {opts:?}, got {other:?}"),
        }
    }
}

#[test]
fn set_non_positive_or_overflowing_expire_is_invalid_expire_time() {
    // Redis emits `-ERR invalid expire time in 'set' command` (a class DISTINCT
    // from syntax error) for an EX/PX/EXAT/PXAT value <= 0 or one that overflows
    // the millisecond computation. Nothing is written.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for opts in [
        vec![b"SET".as_slice(), b"k", b"v", b"EX", b"0"],
        vec![b"SET", b"k", b"v", b"EX", b"-1"],
        vec![b"SET", b"k", b"v", b"PX", b"0"],
        vec![b"SET", b"k", b"v", b"EXAT", b"0"],
        vec![b"SET", b"k", b"v", b"PXAT", b"0"],
        // EX * 1000 overflows i64 -> invalid expire (an integer, but out of ms range).
        vec![b"SET", b"k", b"v", b"EX", b"9223372036854775807"],
    ] {
        match run_on(&c, &mut s, &mut st, t, &opts) {
            Value::Error(e) => assert_eq!(
                e.line(),
                "-ERR invalid expire time in 'set' command",
                "{opts:?}"
            ),
            other => panic!("expected invalid expire time for {opts:?}, got {other:?}"),
        }
    }
    // No key was ever written.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
}

#[test]
fn set_non_integer_expire_is_not_an_integer_error() {
    // A NON-integer expire argument is the shared not-an-integer error, thrown
    // BEFORE the <= 0 check (a distinct class from invalid expire time). A
    // leading '+' is also rejected (Redis string2ll rejects '+').
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for opts in [
        vec![b"SET".as_slice(), b"k", b"v", b"EX", b"abc"],
        vec![b"SET", b"k", b"v", b"PX", b"1.5"],
        vec![b"SET", b"k", b"v", b"EX", b"+5"],
    ] {
        match run_on(&c, &mut s, &mut st, t, &opts) {
            Value::Error(e) => assert_eq!(
                e.line(),
                "-ERR value is not an integer or out of range",
                "{opts:?}"
            ),
            other => panic!("expected not-an-integer for {opts:?}, got {other:?}"),
        }
    }
}

#[test]
fn setnx_and_getset() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SETNX", b"k", b"v1"]),
        Value::Integer(1)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SETNX", b"k", b"v2"]),
        Value::Integer(0)
    );
    // GETSET returns old and writes new.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETSET", b"k", b"v3"]),
        bulk(b"v1")
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"v3"));
    // GETSET on absent key returns null.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETSET", b"new", b"x"]),
        Value::Null
    );
}

#[test]
fn del_and_exists_variadic_counts() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"2"]);
    // EXISTS counts repeats (Redis semantics).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXISTS", b"a", b"a", b"b", b"missing"]
        ),
        Value::Integer(3)
    );
    // DEL removes live keys, returns count removed.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DEL", b"a", b"b", b"missing"]),
        Value::Integer(2)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"a", b"b"]),
        Value::Integer(0)
    );
}

#[test]
fn type_and_strlen() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"TYPE", b"k"]),
        Value::simple("none")
    );
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"hello"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"TYPE", b"k"]),
        Value::simple("string")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"STRLEN", b"k"]),
        Value::Integer(5)
    );
    // STRLEN of an int value is the decimal length.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"n", b"-12345"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"STRLEN", b"n"]),
        Value::Integer(6)
    );
    // STRLEN of an absent key is 0.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"STRLEN", b"gone"]),
        Value::Integer(0)
    );
}

#[test]
fn wrongtype_on_get_against_non_string() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);

    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"x"]);

    // GET / STRLEN / GETSET against the non-string -> WRONGTYPE.
    match run_on(&c, &mut s, &mut st, t, &[b"GET", b"lst"]) {
        Value::Error(e) => assert_eq!(
            e.line(),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        ),
        other => panic!("expected WRONGTYPE, got {other:?}"),
    }
    assert!(matches!(
        run_on(&c, &mut s, &mut st, t, &[b"STRLEN", b"lst"]),
        Value::Error(_)
    ));
    assert!(matches!(
        run_on(&c, &mut s, &mut st, t, &[b"GETSET", b"lst", b"v"]),
        Value::Error(_)
    ));
    // TYPE never returns WRONGTYPE; it reports the type name.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"TYPE", b"lst"]),
        Value::simple("list")
    );
}

#[test]
fn mget_returns_null_for_missing_and_non_string_never_wrongtype() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);

    // A real string, a missing key, and a non-string (list) value.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"str", b"hi"]),
        Value::ok()
    );
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"x"]);

    // MGET str missing lst -> [bulk("hi"), Null, Null]. The non-string yields Null,
    // NOT a WRONGTYPE error (MGET never errors on a wrong-type element, matching Redis).
    let reply = run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"MGET", b"str", b"missing", b"lst"],
    );
    assert_eq!(
        reply,
        Value::Array(Some(vec![
            Value::BulkString(Some(bytes::Bytes::from_static(b"hi"))),
            Value::Null,
            Value::Null,
        ])),
        "MGET: present string -> bulk, missing -> Null, non-string -> Null (no WRONGTYPE)"
    );

    // MGET arity: bare MGET (no key) is the wrong-arity error.
    match run_on(&c, &mut s, &mut st, t, &[b"MGET"]) {
        Value::Error(e) => {
            assert_eq!(
                e.line(),
                "-ERR wrong number of arguments for 'mget' command"
            );
        }
        other => panic!("bare MGET must be wrong-arity, got {other:?}"),
    }
}

#[test]
fn mset_sets_pairs_clears_ttl_and_rejects_odd_args() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);

    // A pre-existing key WITH a TTL, to prove MSET clears it (default SET semantics).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", b"k1", b"old", b"EX", b"100"]
        ),
        Value::ok()
    );
    assert!(
        matches!(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k1"]), Value::Integer(n) if n > 0),
        "k1 has a TTL before MSET"
    );

    // MSET k1 v1 k2 v2 -> +OK; overwrites k1 (clearing its TTL) and creates k2.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"MSET", b"k1", b"v1", b"k2", b"v2"]
        ),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"k1"]),
        Value::BulkString(Some(bytes::Bytes::from_static(b"v1")))
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"k2"]),
        Value::BulkString(Some(bytes::Bytes::from_static(b"v2")))
    );
    // TTL cleared by MSET (-1 = no expire).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k1"]),
        Value::Integer(-1),
        "MSET must CLEAR the existing TTL (default SET semantics)"
    );

    // Odd arg count (argc-1 odd) -> wrong-arity error.
    match run_on(&c, &mut s, &mut st, t, &[b"MSET", b"a", b"1", b"b"]) {
        Value::Error(e) => {
            assert_eq!(
                e.line(),
                "-ERR wrong number of arguments for 'mset' command"
            );
        }
        other => panic!("odd-arg MSET must be wrong-arity, got {other:?}"),
    }
    // Bare MSET (no pair) -> wrong-arity too.
    assert!(matches!(
        run_on(&c, &mut s, &mut st, t, &[b"MSET"]),
        Value::Error(_)
    ));
}

#[test]
fn arity_errors_on_data_commands() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for cmd in [
        vec![b"GET".as_slice()],
        vec![b"SET", b"k"],
        vec![b"DEL"],
        vec![b"EXISTS"],
        vec![b"TYPE"],
        vec![b"STRLEN"],
        vec![b"SETNX", b"k"],
        vec![b"GETSET", b"k"],
        // numeric/append arity.
        vec![b"INCR"],
        vec![b"DECR", b"a", b"b"],
        vec![b"INCRBY", b"k"],
        vec![b"DECRBY", b"k"],
        vec![b"INCRBYFLOAT", b"k"],
        vec![b"APPEND", b"k"],
    ] {
        assert!(
            matches!(run_on(&c, &mut s, &mut st, t, &cmd), Value::Error(_)),
            "expected arity error for {cmd:?}"
        );
    }
}

// -- Numeric RMW + APPEND. --

/// The store-level encoding of `key` in db 0 (for int-encoding assertions). The
/// command layer only ever sees bytes; the test reaches the store directly to
/// confirm the result is stored int-encoded, which is the ENCODINGS.md contract.
fn encoding_of(st: &mut TestStore, key: &[u8]) -> Option<ironcache_storage::Encoding> {
    st.read(0, key, UnixMillis(0)).map(|v| v.encoding())
}

fn err_line(v: Value) -> String {
    match v {
        Value::Error(e) => e.line(),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn incr_decr_from_absent_and_existing() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Absent key starts at 0: INCR -> 1.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCR", b"n"]),
        Value::Integer(1)
    );
    // The result is int-encoded.
    assert_eq!(
        encoding_of(&mut st, b"n"),
        Some(ironcache_storage::Encoding::Int)
    );
    // STRLEN reflects the decimal length of the result.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"STRLEN", b"n"]),
        Value::Integer(1)
    );
    // INCRBY and DECR/DECRBY.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBY", b"n", b"5"]),
        Value::Integer(6)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DECR", b"n"]),
        Value::Integer(5)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DECRBY", b"n", b"10"]),
        Value::Integer(-5)
    );
    // After several ops the decimal length is 2 ("-5").
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"STRLEN", b"n"]),
        Value::Integer(2)
    );
    // A negative increment via INCRBY works.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBY", b"n", b"-5"]),
        Value::Integer(-10)
    );
}

#[test]
fn incr_on_existing_string_set_value() {
    // SET n 10 (stored int-encoded), then INCR/INCRBY/DECR through dispatch.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"n", b"10"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCR", b"n"]),
        Value::Integer(11)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBY", b"n", b"5"]),
        Value::Integer(16)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DECR", b"n"]),
        Value::Integer(15)
    );
}

#[test]
fn incr_non_integer_value_and_arg_are_not_an_integer() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Non-integer EXISTING value (an embstr) -> not-an-integer.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"s", b"hello"]);
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"INCR", b"s"])),
        "-ERR value is not an integer or out of range"
    );
    // A leading-zero / non-canonical existing string is also rejected (string2ll).
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"z", b"007"]);
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"INCR", b"z"])),
        "-ERR value is not an integer or out of range"
    );
    // Non-integer INCREMENT argument -> not-an-integer.
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"INCRBY", b"n", b"1.5"])),
        "-ERR value is not an integer or out of range"
    );
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"INCRBY", b"n", b"abc"])),
        "-ERR value is not an integer or out of range"
    );
}

#[test]
fn incr_overflow_and_decr_underflow_and_decrby_min_edge() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // INCR of i64::MAX overflows.
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"SET", b"max", b"9223372036854775807"],
    );
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"INCR", b"max"])),
        "-ERR increment or decrement would overflow"
    );
    // DECR of i64::MIN underflows.
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"SET", b"min", b"-9223372036854775808"],
    );
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"DECR", b"min"])),
        "-ERR increment or decrement would overflow"
    );
    // DECRBY key i64::MIN: the decrement cannot be negated, which has an error of its own.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"x", b"0"]);
    assert_eq!(
        err_line(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"DECRBY", b"x", b"-9223372036854775808"]
        )),
        "-ERR decrement would overflow"
    );
    // The value was not modified by any of the failed ops.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"x"]), bulk(b"0"));
}

#[test]
fn incr_wrongtype_against_non_string() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"x"]);
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"INCR", b"lst"])),
        "-WRONGTYPE Operation against a key holding the wrong kind of value"
    );
    assert_eq!(
        err_line(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"INCRBYFLOAT", b"lst", b"1"]
        )),
        "-WRONGTYPE Operation against a key holding the wrong kind of value"
    );
    assert_eq!(
        err_line(run_on(&c, &mut s, &mut st, t, &[b"APPEND", b"lst", b"x"])),
        "-WRONGTYPE Operation against a key holding the wrong kind of value"
    );
}

#[test]
fn incrbyfloat_wrongtype_beats_invalid_increment() {
    // Redis `incrbyfloatCommand` checks the TYPE before parsing the increment
    // argument, so `INCRBYFLOAT <list-key> abc` is WRONGTYPE, NOT
    // "value is not a valid float" (the malformed increment is irrelevant once
    // the key is the wrong type).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"x"]);
    assert_eq!(
        err_line(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"INCRBYFLOAT", b"lst", b"abc"]
        )),
        "-WRONGTYPE Operation against a key holding the wrong kind of value"
    );
}

#[test]
fn incrbyfloat_absent_format_and_storage() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Absent -> 0 + 10.5 = "10.5" (bulk string).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBYFLOAT", b"f", b"10.5"]),
        bulk(b"10.5")
    );
    // Stored as a STRING (its decimal); GET returns the same bytes.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"f"]),
        bulk(b"10.5")
    );
    // Add 0.1 -> "10.6" (no trailing zeros).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBYFLOAT", b"f", b"0.1"]),
        bulk(b"10.6")
    );
    // Whoever adds nothing changes nothing, also if an f64 does not have that number.
    let large = b"9223372036854775806.7";
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"f", large]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBYFLOAT", b"f", b"0"]),
        bulk(large)
    );
}

#[test]
fn incrbyfloat_integer_valued_result_round_trips_to_incr() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // 5.0e3 -> "5000" (integer-valued result, no dot). It is stored as a text, but a
    // later INCR goes by its digits (matching Redis INCRBYFLOAT -> INCR round-trip for
    // integer results).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCRBYFLOAT", b"v", b"5.0e3"]),
        bulk(b"5000")
    );
    assert_eq!(
        encoding_of(&mut st, b"v"),
        Some(ironcache_storage::Encoding::EmbStr)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCR", b"v"]),
        Value::Integer(5001)
    );
    assert_eq!(
        encoding_of(&mut st, b"v"),
        Some(ironcache_storage::Encoding::Int)
    );
}

#[test]
fn incrbyfloat_invalid_float_and_nan_inf() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Non-float existing value -> not-a-valid-float.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"s", b"hello"]);
    assert_eq!(
        err_line(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"INCRBYFLOAT", b"s", b"1.0"]
        )),
        "-ERR value is not a valid float"
    );
    // Non-float increment argument -> not-a-valid-float.
    assert_eq!(
        err_line(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"INCRBYFLOAT", b"f", b"abc"]
        )),
        "-ERR value is not a valid float"
    );
    // An infinite increment produces an infinite result -> NaN/Inf error.
    assert_eq!(
        err_line(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"INCRBYFLOAT", b"f", b"inf"]
        )),
        "-ERR increment would produce NaN or Infinity"
    );
    // None of the failed ops created the key.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"f"]), Value::Null);
}

#[test]
fn append_absent_existing_and_binary_safe() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Absent: APPEND creates and returns len(value).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"APPEND", b"s", b"abc"]),
        Value::Integer(3)
    );
    // Existing string: appends, returns new len.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"APPEND", b"s", b"de"]),
        Value::Integer(5)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"s"]),
        bulk(b"abcde")
    );
    // Binary-safe append (NUL bytes preserved).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"APPEND", b"b", b"\x00\x01"]),
        Value::Integer(2)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"APPEND", b"b", b"\x02"]),
        Value::Integer(3)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"b"]),
        bulk(b"\x00\x01\x02")
    );
}

// -- maxmemory admission (ADMISSION.md #128, ADR-0007). --

/// Run a command against a caller-owned store with the ceiling ON, returning the
/// reply and the number of keys the admission gate evicted.
fn run_admit(
    ctx: &ServerContext,
    st: &mut ConnState,
    store: &mut TestStore,
    now: UnixMillis,
    parts: &[&[u8]],
) -> (Value, u64) {
    let mut env = TestEnv::new(1);
    let zero = || CounterSnapshot::default();
    let mut deltas = CounterDeltas::default();
    let mut shard_gen = ctx.runtime.generation();
    let reply = dispatch(
        ctx,
        st,
        &mut env,
        store,
        now,
        &mut shard_gen,
        &zero,
        &|| None,
        &MemoryInfo::default,
        &mut deltas,
        &req(parts),
    );
    (reply, deltas.evicted)
}

/// A context with `maxmemory` set to `maxmemory` bytes, for one shard. It is seeded into the
/// runtime overlay (the highest-precedence layer), where the admission gate reads it.
fn ctx_with_budget(maxmemory: u64) -> ServerContext {
    ctx_full(None, maxmemory, "allkeys-lru")
}

/// A limit that 10,000 keys of [`fill_admitted`] do not fit in. They cost 128 bytes each. How many
/// do fit depends on what their tables take, and so on the index that the store was built with.
const LIMIT: u64 = 1_000_000;

/// Write `n` keys with a value of 100 bytes through the admission gate. Returns how many were
/// evicted.
fn fill_admitted(c: &ServerContext, s: &mut ConnState, st: &mut TestStore, n: u32) -> u64 {
    let mut evicted = 0;
    for i in 0..n {
        let key = format!("k{i}").into_bytes();
        evicted += run_admit(c, s, st, UnixMillis(0), &[b"SET", &key, &[b'v'; 100]]).1;
    }
    evicted
}

fn err_of(v: Value) -> String {
    match v {
        Value::Error(e) => e.line(),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn the_memory_limit_follows_the_configuration_and_the_allocator() {
    let c = ctx_with_budget(1000);
    let limit = c.memory_limit().expect("there is a limit");
    assert_eq!(limit.excess(1000), 0, "used == maxmemory is within it");
    assert_eq!(limit.excess(1001), 1);
    assert_eq!(limit.share(), 1000);

    // The process needs 300 bytes for other things. They are not there for data.
    c.process_memory.publish(300, 512);
    let limit = c.memory_limit().expect("there is a limit");
    assert_eq!((limit.excess(700), limit.excess(701)), (0, 1));
    assert_eq!(limit.share(), 700);

    // CONFIG SET maxmemory takes effect at once, and 0 switches the limit off.
    c.runtime.set_maxmemory(500);
    assert_eq!(c.memory_limit().expect("a new limit").excess(700), 500);
    c.runtime.set_maxmemory(0);
    assert_eq!(c.memory_limit(), None);
}

/// What the shard does not count (buffers, for example) is under the limit too.
/// The allocator's figure shows it, and a write is refused although the data alone would fit.
#[test]
fn admission_gate_counts_what_only_the_allocator_sees() {
    // Strict (noeviction) mode so the trigger surfaces as a clean -OOM (no eviction noise).
    let c = ctx_full(None, 10_000, "noeviction");
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::NoEviction);
    let t = UnixMillis(0);
    let (r0, _) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    assert_eq!(r0, Value::ok());
    assert!(st.used_memory() < 5_000, "the data fits");
    c.process_memory.publish(50_000, 80_000);
    let (r1, _) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k2", b"v2"]);
    assert_eq!(
        err_of(r1),
        "-OOM command not allowed when used memory > 'maxmemory'."
    );
    // It is over when the figure has been low for a while (a shard publishes every 100 ms).
    for _ in 0..10 {
        c.process_memory.publish(100, 512);
    }
    let (r2, _) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k3", b"v3"]);
    assert_eq!(r2, Value::ok());
}

/// The process needed a lot a moment ago. That refuses no write, because the allocator is asked again before.
#[test]
fn no_write_is_refused_because_of_an_old_figure() {
    static USED: AtomicU64 = AtomicU64::new(50_000);
    let gauge = ironcache_observe::ProcessMemoryGauge::new();
    let gauge = gauge.asking(|| (USED.load(Ordering::Relaxed), 0), 0);
    gauge.read(0, 1_000, 0);
    let mut c = ctx_full(None, 10_000, "noeviction");
    c.process_memory = Arc::new(gauge);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::NoEviction);
    let mut is_let_in = |millis| {
        let words: [&[u8]; 3] = [b"SET", b"k", b"v"];
        run_admit(&c, &mut s, &mut st, UnixMillis(millis), &words).0 == Value::ok()
    };
    assert!(!is_let_in(1_000));
    USED.store(100, Ordering::Relaxed);
    assert!(!is_let_in(1_004), "nobody asks that often");
    assert!(is_let_in(1_005));
}

#[test]
fn noeviction_over_budget_rejects_denyoom_write_with_byte_exact_oom() {
    // Strict datastore mode: a denyoom write over the budget gets the exact
    // -OOM string, and nothing is written.
    let c = ctx_with_budget(50);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::NoEviction);
    let t = UnixMillis(0);
    let big = vec![b'v'; 100];
    // The first SET: used_memory starts at 0 (< 50), so the gate lets it through;
    // the store is now over budget.
    let (r, ev) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", &big]);
    assert_eq!(r, Value::ok());
    assert_eq!(ev, 0);
    assert!(st.used_memory() >= 50);
    // A SECOND denyoom write is rejected -OOM (byte-exact), nothing evicted.
    let (r2, ev2) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k2", &big]);
    assert_eq!(
        err_of(r2),
        "-OOM command not allowed when used memory > 'maxmemory'."
    );
    assert_eq!(ev2, 0, "noeviction evicts nothing");
    // k2 was not written.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"k2"]),
        Value::Null
    );
}

#[test]
fn denyoom_write_at_exactly_used_equals_budget_is_served() {
    // Strict-over semantics (Redis getMaxmemoryState: under-limit at
    // `used <= maxmemory`). With used == budget EXACTLY, a denyoom write is served
    // (the gate's `used > budget` is false), NOT OOM'd, even under `noeviction`.
    let mut probe = store_with(16, Policy::NoEviction);
    let t = UnixMillis(0);
    let big = vec![b'v'; 100];
    // Plant one key with no ceiling, then read the resulting footprint and set the
    // budget to EXACTLY that, so used == budget on the next gated write.
    probe.upsert(
        0,
        b"k",
        ironcache_storage::NewValue::Bytes(&big),
        ironcache_storage::ExpireWrite::Clear,
        t,
    );
    let exact = probe.used_memory();
    assert!(exact > 0);

    let c = ctx_with_budget(exact);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::NoEviction);
    // Replay the same plant against the gated store so used == budget exactly.
    let (r0, ev0) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", &big]);
    assert_eq!(r0, Value::ok());
    assert_eq!(ev0, 0);
    assert_eq!(
        st.used_memory(),
        exact,
        "used must equal the budget exactly"
    );

    // A denyoom write that does NOT grow memory (overwrite same key, same size) at
    // used == budget is SERVED: the gate is strict `>`, so used==budget passes.
    let (r1, ev1) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", &big]);
    assert_eq!(r1, Value::ok(), "at used==budget the write must be served");
    assert_eq!(ev1, 0);

    // Now push STRICTLY over the budget (a second, larger key with no ceiling
    // would not be gated; instead grow via the gated path: the first overwrite was
    // served and left used==budget, so a NEW key now tips strictly over and the
    // NEXT denyoom write is OOM'd under noeviction).
    let (r2, _ev2) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k2", &big]);
    // The k2 write happened at used==budget (served), pushing used strictly over.
    assert_eq!(r2, Value::ok());
    assert!(st.used_memory() > exact, "used is now strictly over budget");
    // The FOLLOWING denyoom write is rejected -OOM (strictly over, noeviction).
    let (r3, ev3) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k3", &big]);
    assert_eq!(
        err_of(r3),
        "-OOM command not allowed when used memory > 'maxmemory'."
    );
    assert_eq!(ev3, 0);
}

#[test]
fn cache_mode_at_exactly_budget_serves_without_evicting() {
    // Cache mode mirror of the strict-over boundary: at used == budget the gate is
    // not entered, so evict_to_fit does NOT run and nothing is evicted.
    let mut probe = store_with(16, Policy::cache_default());
    let t = UnixMillis(0);
    let big = vec![b'v'; 100];
    probe.upsert(
        0,
        b"k",
        ironcache_storage::NewValue::Bytes(&big),
        ironcache_storage::ExpireWrite::Clear,
        t,
    );
    let exact = probe.used_memory();

    let c = ctx_with_budget(exact);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::cache_default());
    run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", &big]);
    assert_eq!(st.used_memory(), exact);
    // Overwrite at used==budget: served, and the eviction gate did not fire.
    let (r, ev) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", &big]);
    assert_eq!(r, Value::ok());
    assert_eq!(ev, 0, "at used==budget cache mode must not evict");
}

#[test]
fn reads_and_del_are_served_over_budget() {
    // Non-denyoom commands are ALWAYS served even over budget (a client must be
    // able to read and free under memory pressure).
    let c = ctx_with_budget(50);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::NoEviction);
    let t = UnixMillis(0);
    let big = vec![b'v'; 100];
    run_admit(&c, &mut s, &mut st, t, &[b"SET", b"k", &big]);
    assert!(st.used_memory() >= 50);
    // GET still works over budget.
    let (got_get, _) = run_admit(&c, &mut s, &mut st, t, &[b"GET", b"k"]);
    assert_eq!(
        got_get,
        Value::BulkString(Some(Bytes::copy_from_slice(&big)))
    );
    // DEL (memory-releasing) still works over budget and frees space.
    let (got_del, _) = run_admit(&c, &mut s, &mut st, t, &[b"DEL", b"k"]);
    assert_eq!(got_del, Value::Integer(1));
    assert!(st.used_memory() < 50, "DEL freed space");
}

#[test]
fn cache_mode_over_budget_evicts_then_the_write_succeeds() {
    // Cache mode: a denyoom write over the limit evicts what is too much, no more, and
    // then proceeds. The evicted count is reported.
    let c = ctx_with_budget(LIMIT);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::cache_default());
    let t = UnixMillis(0);
    let val = vec![b'v'; 100];
    let evicted = fill_admitted(&c, &mut s, &mut st, 5_000);
    assert_eq!(evicted + st.len() as u64, 5_000);
    assert!(st.len() > 2_000, "{} keys", st.len());
    // One write is accepted at the limit, so what is stored can be over it by one key.
    let mut more = 0;
    while st.used_memory() <= LIMIT {
        more += 1;
        let key = format!("more{more}").into_bytes();
        run_admit(&c, &mut s, &mut st, t, &[b"SET", &key, &val]);
    }
    let before = st.len();
    let (r, ev) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"new", &val]);
    assert_eq!(r, Value::ok(), "the write should succeed after eviction");
    assert!((1..=5).contains(&ev), "evicted {ev} of {before} keys");
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"new"]),
        Value::BulkString(Some(Bytes::copy_from_slice(&val)))
    );
}

#[test]
fn cache_mode_eviction_clears_oom_even_with_a_stale_high_global_gauge() {
    // M1 REGRESSION GUARD: in cache/evicting mode, a denyoom write must not be refused because
    // of the allocator's figure as long as the shard has something to give. The figure is up to
    // 100 ms old, and it does not go down within the command. Here it says that something else in
    // the process takes 50 times the limit. Every write is served, and in the course of a few of
    // them the shard goes down to the quarter that it may always keep.
    let c = ctx_with_budget(LIMIT);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::cache_default());
    let t = UnixMillis(0);
    let val = vec![b'v'; 100];
    fill_admitted(&c, &mut s, &mut st, 5_000);
    c.process_memory.publish(50 * LIMIT, 0);
    for i in 0..20u32 {
        let before = st.used_memory();
        let key = format!("new{i}").into_bytes();
        let (r, ev) = run_admit(&c, &mut s, &mut st, t, &[b"SET", &key, &val]);
        assert_eq!(r, Value::ok(), "write {i} with {before} bytes in use");
        assert!(ev < 1_000, "one write evicted {ev} keys");
        assert_eq!(
            run_on(&c, &mut s, &mut st, t, &[b"GET", &key]),
            Value::BulkString(Some(Bytes::copy_from_slice(&val)))
        );
    }
    assert!(st.used_memory() < LIMIT / 4 + 3_000);
    assert!(st.len() > 50, "a part of the data stays");
}

#[test]
fn cache_mode_oom_when_eviction_cannot_free_enough_logical_room() {
    // M1 companion: cache mode STILL -OOMs when there is nothing to evict. Under `volatile-lru`
    // ONLY TTL-bearing keys are evictable; with the store full of NON-TTL keys a denyoom write
    // over budget evicts nothing, and is correctly -OOM'd (Redis `volatile-*` with no expirable
    // key).
    let c = ctx_full(None, 300, "volatile-lru");
    let mut s = state(&c);
    let mut st = store_with(
        c.databases,
        map_policy_name("volatile-lru", 1).expect("volatile-lru maps"),
    );
    assert!(
        st.policy_evicts(),
        "volatile-lru is an evicting (cache) policy"
    );
    let t = UnixMillis(0);
    let val = vec![b'v'; 100];
    // Fill past the 300-byte budget with NON-TTL keys (no EX), so none are evictable.
    for i in 0u32..5 {
        run_admit(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", format!("k{i}").as_bytes(), &val],
        );
    }
    assert!(st.used_memory() >= 300, "over budget with non-TTL keys");
    // A denyoom write triggers eviction, but nothing is evictable (no TTL keys), so the shard
    // stays over budget and the write is -OOM'd.
    let (r, ev) = run_admit(&c, &mut s, &mut st, t, &[b"SET", b"new", &val]);
    assert_eq!(ev, 0, "no TTL-bearing key is evictable under volatile-lru");
    assert_eq!(
        err_of(r),
        "-OOM command not allowed when used memory > 'maxmemory'.",
        "cache mode -OOMs when eviction cannot bring the shard under budget"
    );
}

#[test]
fn lfu_eviction_preserves_a_hot_key_under_the_ceiling() {
    // End-to-end LFU through the real evict_to_fit flow: a key that has been written often
    // survives a stream of keys that are written once. An overwrite is a use, like a read.
    let c = ctx_with_budget(LIMIT);
    let mut s = state(&c);
    let mut st = store_with(
        c.databases,
        map_policy_name("allkeys-lfu", 1).expect("allkeys-lfu maps"),
    );
    assert_eq!(st.policy_name(), "allkeys-lfu");
    let t = UnixMillis(0);
    let val = vec![b'v'; 100];

    // These early SETs are under the budget, so no eviction yet.
    for _ in 0..20 {
        run_admit(&c, &mut s, &mut st, t, &[b"SET", b"hot", &val]);
    }
    // Now stream many cold keys, each written once.
    let total_evicted = fill_admitted(&c, &mut s, &mut st, 10_000);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"hot"]),
        Value::BulkString(Some(Bytes::copy_from_slice(&val))),
        "the hot key survives"
    );
    assert!(total_evicted > 0, "the cold keys must have been evicted");
    assert_eq!(total_evicted + st.len() as u64, 10_001);
    // The limit holds, but for the last key that was let in, and maybe a table for it.
    let used = st.used_memory();
    assert!(used < LIMIT + 3_000, "{used} bytes used");
}

#[test]
fn ceiling_off_serves_every_write() {
    // maxmemory == 0 (unlimited): the gate is off; writes always succeed.
    let c = ctx(None);
    assert_eq!(c.memory_limit(), None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let big = vec![b'v'; 10_000];
    for i in 0u32..5 {
        let (r, ev) = run_admit(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", format!("k{i}").as_bytes(), &big],
        );
        assert_eq!(r, Value::ok());
        assert_eq!(ev, 0);
    }
}

// -- TTL / EXPIRE family. --

fn int(v: Value) -> i64 {
    match v {
        Value::Integer(n) => n,
        other => panic!("expected integer, got {other:?}"),
    }
}

#[test]
fn expire_sets_ttl_and_ttl_pttl_reflect_it_then_lazy_expires() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    // SET then EXPIRE 10 at t=0 -> deadline 10000ms.
    run_on(&c, &mut s, &mut st, UnixMillis(0), &[b"SET", b"k", b"v"]);
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            UnixMillis(0),
            &[b"EXPIRE", b"k", b"10"]
        )),
        1
    );
    // TTL ~10s, PTTL ~10000ms.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, UnixMillis(0), &[b"TTL", b"k"])),
        10
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, UnixMillis(0), &[b"PTTL", b"k"])),
        10_000
    );
    // Alive AT the deadline (Valkey boundary now > deadline).
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(10_000), &[b"GET", b"k"]),
        bulk(b"v")
    );
    // Expired one ms past the deadline.
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(10_001), &[b"GET", b"k"]),
        Value::Null
    );
}

#[test]
fn pexpire_expireat_pexpireat_set_ttl() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"v"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"v"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"d", b"v"]);
    // PEXPIRE a 5000 -> 5000ms.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PEXPIRE", b"a", b"5000"])),
        1
    );
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"PTTL", b"a"])), 5_000);
    // EXPIREAT b 100 (absolute seconds) -> 100000ms.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIREAT", b"b", b"100"])),
        1
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PEXPIRETIME", b"b"])),
        100_000
    );
    // PEXPIREAT d 250000 (absolute ms).
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"PEXPIREAT", b"d", b"250000"]
        )),
        1
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PEXPIRETIME", b"d"])),
        250_000
    );
}

#[test]
fn expire_on_missing_key_replies_zero() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIRE", b"nope", b"10"])),
        0
    );
}

#[test]
fn expire_past_deadline_deletes_the_key_and_replies_one() {
    // A resolved deadline strictly in the PAST deletes the key and replies 1.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    // now = 100000ms.
    let t = UnixMillis(100_000);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    // EXPIREAT in the past (unix second 1 -> 1000ms, well before now): reply 1,
    // key deleted.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIREAT", b"k", b"1"])),
        1
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
}

#[test]
fn expire_nx_xx_gt_lt_accept_and_reject() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);

    // NX on a key with NO TTL: applies (reply 1). Sets deadline 10000.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"10", b"NX"]
        )),
        1
    );
    // NX again now that a TTL exists: rejected (reply 0).
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"20", b"NX"]
        )),
        0
    );
    // XX with a TTL present: applies (reply 1). Set to 20000.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"20", b"XX"]
        )),
        1
    );
    // GT with a GREATER new expiry (30 > 20): applies.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"30", b"GT"]
        )),
        1
    );
    // GT with a LESSER new expiry (5 < 30): rejected.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"5", b"GT"]
        )),
        0
    );
    // LT with a LESSER new expiry (5 < 30): applies.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"5", b"LT"]
        )),
        1
    );
    // LT with a GREATER new expiry (100 > 5): rejected.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"100", b"LT"]
        )),
        0
    );
}

#[test]
fn expire_gt_lt_treat_no_ttl_as_infinite() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // A key with NO TTL is treated as +infinity.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"g", b"v"]);
    // GT against a no-TTL key NEVER applies (nothing is greater than infinity).
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"g", b"10", b"GT"]
        )),
        0
    );
    // Still no TTL.
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"g"])), -1);
    // LT against a no-TTL key ALWAYS applies (anything is less than infinity).
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"l", b"v"]);
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"l", b"10", b"LT"]
        )),
        1
    );
}

#[test]
fn expire_conflicting_options_are_specific_errors() {
    // The three EXPIRE-option conflicts / the unknown token each map to their
    // SPECIFIC Redis message (src/expire.c parseExtendedExpireArgumentsOrReply),
    // NOT the generic syntax error (the #7 fix).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    let cases: &[(&[&[u8]], &str)] = &[
        (
            &[b"EXPIRE", b"k", b"10", b"NX", b"XX"],
            "-ERR NX and XX, GT or LT options at the same time are not compatible",
        ),
        (
            &[b"EXPIRE", b"k", b"10", b"NX", b"GT"],
            "-ERR NX and XX, GT or LT options at the same time are not compatible",
        ),
        (
            &[b"EXPIRE", b"k", b"10", b"NX", b"LT"],
            "-ERR NX and XX, GT or LT options at the same time are not compatible",
        ),
        (
            &[b"EXPIRE", b"k", b"10", b"GT", b"LT"],
            "-ERR GT and LT options at the same time are not compatible",
        ),
        // The unknown-option token is echoed verbatim.
        (
            &[b"EXPIRE", b"k", b"10", b"BOGUS"],
            "-ERR Unsupported option BOGUS",
        ),
    ];
    for (opts, want) in cases {
        match run_on(&c, &mut s, &mut st, t, opts) {
            Value::Error(e) => assert_eq!(&e.line(), want, "{opts:?}"),
            other => panic!("expected {want} for {opts:?}, got {other:?}"),
        }
    }
    // GT+XX and LT+XX are LEGAL (no error). With a TTL present XX is satisfied.
    run_on(&c, &mut s, &mut st, t, &[b"EXPIRE", b"k", b"10"]);
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"20", b"GT", b"XX"]
        )),
        1
    );
}

#[test]
fn expire_lt_xx_independent_gates_drop_xx_on_no_ttl() {
    // The #1 fix: EXPIRE evaluates the existence gate (NX/XX) and the ordering gate
    // (GT/LT) INDEPENDENTLY, and BOTH must pass. `LT XX` on a key with NO current
    // TTL: XX fails (no TTL), so the timeout is NOT set and the reply is 0 even
    // though LT alone (no-TTL = +infinity) would have applied. The old collapsed
    // enum dropped the XX gate and (wrongly) set the TTL.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    // LT XX on a no-TTL key -> reply 0, nothing set.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"10", b"LT", b"XX"]
        )),
        0,
        "LT XX must fail the XX gate on a key with no TTL"
    );
    // TTL is still -1 (no TTL was set).
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])),
        -1,
        "no TTL was set"
    );
    // Now give it a TTL, then LT XX with a SMALLER deadline applies (both gates
    // pass: XX has a TTL, LT is strictly less).
    run_on(&c, &mut s, &mut st, t, &[b"EXPIRE", b"k", b"100"]);
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"EXPIRE", b"k", b"50", b"LT", b"XX"]
        )),
        1,
        "LT XX applies when a TTL exists and the new deadline is smaller"
    );
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), 50);
}

#[test]
fn ttl_pttl_minus_two_minus_one_conventions() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Missing key -> -2.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"missing"])),
        -2
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PTTL", b"missing"])),
        -2
    );
    // Present, no TTL -> -1.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), -1);
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"PTTL", b"k"])), -1);
    // EXPIRETIME/PEXPIRETIME conventions too.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIRETIME", b"missing"])),
        -2
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIRETIME", b"k"])),
        -1
    );
}

#[test]
fn expiretime_pexpiretime_are_absolute() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    // PEXPIREAT to an absolute ms; EXPIRETIME is that / 1000, PEXPIRETIME is it.
    run_on(&c, &mut s, &mut st, t, &[b"PEXPIREAT", b"k", b"123456"]);
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PEXPIRETIME", b"k"])),
        123_456
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIRETIME", b"k"])),
        123 // (123456 + 500) / 1000 = 123 (ms component < 500 rounds down)
    );
}

#[test]
fn expiretime_rounds_to_nearest_second() {
    // EXPIRETIME rounds the absolute ms deadline to the NEAREST second
    // (`(ms + 500) / 1000`, Redis ttlGenericCommand output_abs), so an ms component
    // >= 500 rounds UP. PEXPIRETIME stays exact ms (the #5 fix).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    // 123556ms: ms component 556 >= 500 -> EXPIRETIME rounds up to 124.
    run_on(&c, &mut s, &mut st, t, &[b"PEXPIREAT", b"k", b"123556"]);
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"EXPIRETIME", b"k"])),
        124,
        "(123556 + 500) / 1000 = 124"
    );
    // PEXPIRETIME is the exact ms, unrounded.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PEXPIRETIME", b"k"])),
        123_556
    );
}

#[test]
fn expire_deadline_equal_to_now_deletes_immediately() {
    // The #6 command-time boundary: a resolved deadline EQUAL to now is treated as
    // already past (Redis checkAlreadyExpired, `when <= now`), so PEXPIREAT k <now>
    // replies 1 and the key is gone the same tick. This is DISTINCT from the store's
    // lazy-read backstop (`now > deadline`, alive at now==deadline), which governs a
    // SET deadline reached later.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let now = UnixMillis(100_000);
    run_on(&c, &mut s, &mut st, now, &[b"SET", b"k", b"v"]);
    // PEXPIREAT to exactly `now` -> reply 1, key deleted immediately.
    assert_eq!(
        int(run_on(
            &c,
            &mut s,
            &mut st,
            now,
            &[b"PEXPIREAT", b"k", b"100000"]
        )),
        1,
        "deadline == now deletes and replies 1 (checkAlreadyExpired <= now)"
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, now, &[b"EXISTS", b"k"])),
        0,
        "key is gone same-tick"
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, now, &[b"GET", b"k"]),
        Value::Null
    );
}

#[test]
fn getex_exat_in_the_past_returns_value_then_deletes() {
    // The #6 boundary for GETEX: an ABSOLUTE EXAT/PXAT deadline at or before now
    // returns the value AND deletes the key (Redis checkAlreadyExpired). A past
    // RELATIVE EX/PX is still the invalid-expire error, not this path.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let now = UnixMillis(100_000);
    run_on(&c, &mut s, &mut st, now, &[b"SET", b"k", b"v"]);
    // PXAT exactly at now (100000ms): value returned, key deleted.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            now,
            &[b"GETEX", b"k", b"PXAT", b"100000"]
        ),
        bulk(b"v"),
        "GETEX returns the value even when the absolute deadline is past"
    );
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, now, &[b"EXISTS", b"k"])),
        0,
        "the key is deleted after the read (past absolute deadline)"
    );
}

#[test]
fn persist_removes_ttl_and_stops_expiring() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v", b"EX", b"10"]);
    // PERSIST removes the TTL -> reply 1.
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"PERSIST", b"k"])), 1);
    // TTL now -1 (no TTL).
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), -1);
    // PERSIST again (no TTL) -> reply 0.
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"PERSIST", b"k"])), 0);
    // PERSIST on a missing key -> 0.
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PERSIST", b"gone"])),
        0
    );
    // The key no longer expires at the old deadline.
    assert_eq!(
        run_on(&c, &mut s, &mut st, UnixMillis(20_000), &[b"GET", b"k"]),
        bulk(b"v")
    );
}

#[test]
fn getex_matrix() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v", b"EX", b"100"]);
    // Bare GETEX returns the value and does NOT change the TTL.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"k"]),
        bulk(b"v")
    );
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), 100);
    // GETEX EX 5 sets a new TTL.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"k", b"EX", b"5"]),
        bulk(b"v")
    );
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), 5);
    // GETEX PERSIST clears the TTL.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"k", b"PERSIST"]),
        bulk(b"v")
    );
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), -1);
    // GETEX on an absent key -> nil.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"absent"]),
        Value::Null
    );
    // GETEX PXAT (absolute ms).
    run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"k", b"PXAT", b"50000"]);
    assert_eq!(
        int(run_on(&c, &mut s, &mut st, t, &[b"PEXPIRETIME", b"k"])),
        50_000
    );
}

#[test]
fn getex_wrongtype_and_invalid_expire() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // GETEX against a non-string -> WRONGTYPE.
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"x"]);
    match run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"lst"]) {
        Value::Error(e) => assert_eq!(
            e.line(),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        ),
        other => panic!("expected WRONGTYPE, got {other:?}"),
    }
    // GETEX with an invalid (<= 0) expire -> invalid expire time in 'getex'.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    match run_on(&c, &mut s, &mut st, t, &[b"GETEX", b"k", b"EX", b"0"]) {
        Value::Error(e) => {
            assert_eq!(e.line(), "-ERR invalid expire time in 'getex' command");
        }
        other => panic!("expected invalid expire time, got {other:?}"),
    }
    // GETEX with conflicting options -> syntax error.
    match run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"GETEX", b"k", b"EX", b"5", b"PERSIST"],
    ) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR syntax error"),
        other => panic!("expected syntax error, got {other:?}"),
    }
}

#[test]
fn setex_psetex_set_value_and_ttl() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // SETEX k 10 v -> +OK, value set, TTL 10s.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SETEX", b"k", b"10", b"v"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"v"));
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"TTL", b"k"])), 10);
    // PSETEX p 5000 v -> TTL 5000ms.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"PSETEX", b"p", b"5000", b"v"]),
        Value::ok()
    );
    assert_eq!(int(run_on(&c, &mut s, &mut st, t, &[b"PTTL", b"p"])), 5_000);
}

#[test]
fn setex_psetex_non_positive_is_invalid_expire_and_writes_nothing() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    match run_on(&c, &mut s, &mut st, t, &[b"SETEX", b"k", b"0", b"v"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR invalid expire time in 'setex' command"),
        other => panic!("expected invalid expire time, got {other:?}"),
    }
    match run_on(&c, &mut s, &mut st, t, &[b"PSETEX", b"k", b"-1", b"v"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR invalid expire time in 'psetex' command"),
        other => panic!("expected invalid expire time, got {other:?}"),
    }
    // Nothing was written.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
}

#[test]
fn expire_family_arity_errors() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for cmd in [
        vec![b"EXPIRE".as_slice(), b"k"],
        vec![b"PEXPIRE", b"k"],
        vec![b"TTL"],
        vec![b"PTTL", b"a", b"b"],
        vec![b"PERSIST"],
        vec![b"EXPIRETIME"],
        vec![b"GETEX"],
        vec![b"SETEX", b"k", b"10"],
        vec![b"PSETEX", b"k", b"10"],
    ] {
        assert!(
            matches!(run_on(&c, &mut s, &mut st, t, &cmd), Value::Error(_)),
            "expected arity error for {cmd:?}"
        );
    }
}

// -- Active drain + counters. --

#[test]
fn a_command_first_removes_a_few_keys_that_have_expired() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    for i in 0..50 {
        let key = format!("k{i}").into_bytes();
        let set: [&[u8]; 5] = [b"SET", &key, b"v", b"EX", b"1"];
        run_on(&c, &mut s, &mut st, UnixMillis(0), &set);
    }
    assert_eq!(st.len(), 50);
    // Nobody asks for these keys any more. The commands take turns with them, so that none of them
    // has to wait for all of it.
    let mut turns = Vec::new();
    for _ in 0..4 {
        let (_, deltas) = run_on_deltas(&c, &mut s, &mut st, UnixMillis(5_000), &[b"PING"]);
        turns.push(deltas.expired);
    }
    assert_eq!(turns, [20, 20, 10, 0]);
    assert_eq!(st.len(), 0);
}

#[test]
fn a_key_whose_ttl_was_extended_stays() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v", b"EX", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"EXPIRE", b"k", b"100"]);
    // Past the first deadline, for which there is still a timer, but not past the second one.
    let later = UnixMillis(2_000);
    let (_, deltas) = run_on_deltas(&c, &mut s, &mut st, later, &[b"PING"]);
    assert_eq!(deltas.expired, 0);
    let get = run_on(&c, &mut s, &mut st, later, &[b"GET", b"k"]);
    assert_eq!(get, bulk(b"v"));
}

/// A store that is driven through dispatch at a time that moves on.
struct TtlShard {
    c: ServerContext,
    s: ConnState,
    st: TestStore,
    now: u64,
}

impl TtlShard {
    fn new() -> Self {
        let c = ctx(None);
        TtlShard {
            s: state(&c),
            st: test_store(c.databases).starting_at(UnixMillis(1_000_000)),
            c,
            now: 1_000_000,
        }
    }

    fn run(&mut self, parts: &[&[u8]]) -> Value {
        let now = UnixMillis(self.now);
        run_on(&self.c, &mut self.s, &mut self.st, now, parts)
    }

    /// How many keys have a deadline, in all databases.
    fn keys_with_deadline(&self) -> usize {
        let databases = 0..self.c.databases;
        databases.map(|db| self.st.db_deadlines(db).0).sum()
    }

    /// Let time go by until `now`, and then run commands that ask for no key until the shard has
    /// removed all that is due.
    fn pass(&mut self, now: u64) {
        self.now = now;
        while self.st.has_overdue(UnixMillis(now)) {
            self.run(&[b"PING"]);
        }
    }
}

/// A clock that goes on by a millisecond whenever somebody looks at it.
struct Ticking {
    env: TestEnv,
    looks: Cell<u64>,
}

impl Clock for Ticking {
    fn now(&self) -> Monotonic {
        self.looks.set(self.looks.get() + 1);
        Monotonic::from_since_origin(Duration::from_millis(self.looks.get()))
    }

    fn now_unix_millis(&self) -> u64 {
        0
    }
}

impl Env for Ticking {
    type Rng = <TestEnv as Env>::Rng;

    fn rng(&mut self) -> &mut Self::Rng {
        self.env.rng()
    }

    fn fill_secret(&mut self, out: &mut [u8]) -> std::io::Result<()> {
        self.env.fill_secret(out)
    }
}

/// Whoever counts the commands of a transaction needs to know of each how long it took and what has come of it. The clock is
/// only asked once for each. A command itself, which can be long, is only kept for the slow log.
#[test]
fn an_exec_leaves_behind_what_there_is_to_count() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut store = test_store(1);
    let mut env = Ticking {
        env: TestEnv::new(1),
        looks: Cell::new(0),
    };
    let mut run = |s: &mut ConnState, words: &[&[u8]]| {
        dispatch(
            &c,
            s,
            &mut env,
            &mut store,
            UnixMillis(0),
            &mut 0,
            &CounterSnapshot::default,
            &|| None,
            &MemoryInfo::default,
            &mut CounterDeltas::default(),
            &req(words),
        )
    };
    for (discarded, limit) in [(true, 1_000), (false, 1_000), (false, 1_001), (false, -1)] {
        c.slowlog.set_log_slower_than_micros(limit);
        run(&mut s, &[b"MULTI"]);
        for words in [&[&b"SET"[..], b"a", b"1"][..], &[b"LPUSH", b"a", b"x"]] {
            assert_eq!(run(&mut s, words), Value::simple("QUEUED"));
        }
        // Nothing has run yet.
        assert!(s.ran.is_empty());
        if discarded {
            run(&mut s, &[b"DISCARD"]);
        } else {
            run(&mut s, &[b"EXEC"]);
        }
        let ran: Vec<Ran> = s.ran.drain(..).collect();
        let outcomes = ran
            .iter()
            .map(|ran| (command_name(ran.number), ran.outcome));
        let expected = [
            ("set", Outcome::Worked),
            ("lpush", Outcome::Failed(ErrorCode::WrongType)),
        ];
        let expected = if discarded { &[][..] } else { &expected };
        assert_eq!(outcomes.collect::<Vec<_>>(), expected);
        for ran in ran {
            assert_eq!((ran.elapsed_us, ran.slow_threshold), (1_000, limit));
            let kept = ran.request.map(|request| request.args.len());
            assert_eq!(kept, (limit == 1_000).then_some(3));
        }
    }
}

/// A key can be locked for longer than its command is there.
#[test]
fn whoever_keeps_the_key_of_a_queued_command_does_not_keep_its_value() {
    let long = vec![b'x'; 5_000];
    let input = Bytes::from([b"SET", b"key", b"XX1", &long[..]].concat());
    let args = [input.slice(..3), input.slice(3..6), input.slice(9..)];
    let request = Request {
        args: args.into_iter().chain([input.slice(6..8)]).collect(),
    };
    let copy = crate::with_its_own_memory(&request);
    assert_eq!(copy, request);
    assert_eq!(copy, req(&[b"SET", b"key", &long, b"XX"]));
    drop(request);
    assert!(input.is_unique(), "the input is not kept either");
    let key = copy.args[1].clone();
    assert!(copy.args[2].is_unique() && !key.is_unique());
}

/// What there is to count of a command does not depend on who has written its reply, nor on whether the client can still
/// have it.
#[test]
fn a_command_of_a_transaction_counts_with_the_reply_that_it_had() {
    let c = ctx(None);
    let proto = ProtoVersion::Resp2;
    let encoded = |reply: &Value| Value::Encoded(encode_to_vec(reply, proto).into());
    let wrong_type = Value::error(ErrorReply::wrong_type());
    let no_permission = Value::error(ErrorReply::noperm_command("ann", "get"));
    let looks_like_one = Value::bulk_str("-ERR x");
    let list = Value::Array(Some(vec![looks_like_one.clone(), Value::Integer(1)]));
    for active in [false, true] {
        if active {
            let start: &[&[u8]] = &[b"HOTKEYS", b"START", b"METRICS", b"1", b"NET"];
            assert_eq!(run(&c, &mut state(&c), start), Value::ok());
        }
        for (reply, outcome) in [
            (Value::ok(), Outcome::Worked),
            (Value::Null, Outcome::Worked),
            (looks_like_one.clone(), Outcome::Worked),
            (list.clone(), Outcome::Worked),
            (wrong_type.clone(), Outcome::Failed(ErrorCode::WrongType)),
            (no_permission.clone(), Outcome::Refused(ErrorCode::NoPerm)),
        ] {
            for reply in [encoded(&reply), reply] {
                let request = req(&[b"GET", b"a"]);
                let took = Duration::from_micros(7);
                for room in [1_000, 1] {
                    let allowance = Allowance::new(room);
                    let (command, value) = (request.clone(), reply.clone());
                    let (kept, ran) = Ran::new(&c, command, value, took, &allowance, proto);
                    assert_eq!((ran.outcome, ran.elapsed_us), (outcome, 7), "{reply:?}");
                    assert_eq!(kept, Allowance::new(room).keep(reply.clone(), proto));
                    // Nobody asks for the length otherwise, or for the keys.
                    let sent = encode_to_vec(&kept, proto).len() as u64;
                    assert_eq!(ran.reply_bytes, if active { sent } else { 0 }, "{reply:?}");
                    assert_eq!(ran.request.as_ref(), active.then_some(&request));
                }
            }
        }
    }
}

#[test]
fn keys_whose_ttl_is_renewed_all_the_time_do_not_fill_the_memory() {
    const KEYS: usize = 500;
    for (active_expiry, shorter) in [(true, 0), (false, 0), (true, 20), (false, 20)] {
        let mut shard = TtlShard::new();
        shard.c.runtime.set_active_expire(active_expiry);
        for round in 0..40 {
            // Each deadline is later than the one before, or earlier. Then the key needs another timer, and the
            // old one runs on for an hour.
            let ttl = (3_600 - round * shorter).to_string().into_bytes();
            for i in 0..KEYS {
                shard.now += 1;
                let key = format!("session:{i}").into_bytes();
                match (round + i) % 4 {
                    0 => shard.run(&[b"SET", &key, b"value", b"EX", &ttl]),
                    1 => shard.run(&[b"EXPIRE", &key, &ttl]),
                    2 => shard.run(&[b"GETEX", &key, b"EX", &ttl]),
                    _ => shard.run(&[b"SETEX", &key, &ttl, b"value"]),
                };
            }
        }
        assert_eq!(shard.keys_with_deadline(), KEYS);
        let most = if shorter == 0 { KEYS } else { KEYS * 2 };
        let timers = shard.st.timers();
        assert!((KEYS..=most).contains(&timers), "{timers}, {shorter} s");
        assert!(shard.st.all_deadlines_have_timers());
        // Without a key that has a deadline there is nothing to keep.
        shard.run(&[b"FLUSHALL"]);
        assert_eq!((shard.st.timers(), shard.st.used_memory()), (0, 0));
    }
}

#[test]
fn keys_that_get_the_same_deadline_all_the_time_do_not_fill_the_memory() {
    // They are written anew and end at midnight each time. All the timers of a key are for the right
    // moment then.
    let midnight = 80_000_000u64;
    let at = midnight.to_string().into_bytes();
    for way in 0..3 {
        let mut shard = TtlShard::new();
        for _ in 0..100 {
            for i in 0..100 {
                let key = format!("daily:{i}").into_bytes();
                match way {
                    0 => shard.run(&[b"SET", &key, b"value"]),
                    1 => {
                        shard.run(&[b"DEL", &key]);
                        shard.run(&[b"HSET", &key, b"field", b"value"])
                    }
                    _ => {
                        shard.run(&[b"RENAME", &key, b"yesterday"]);
                        shard.run(&[b"RPUSH", &key, b"value"])
                    }
                };
                assert_eq!(shard.run(&[b"PEXPIREAT", &key, &at]), iv(1));
            }
        }
        let timers = shard.st.timers();
        assert!((100..=230).contains(&timers), "way {way}: {timers}");
        // Those that are left are the right ones.
        assert!(shard.st.all_deadlines_have_timers());
        shard.pass(midnight + 200);
        assert_eq!(shard.st.len(), 0, "way {way}");
    }
}

#[test]
fn a_key_expires_whatever_has_happened_to_it() {
    let mut rng = TestEnv::new(9);
    let mut below = |n: u64| (rng.rng().next_u64() >> 16) % n;
    let mut shard = TtlShard::new();
    let (mut db, mut expired) = (0, 0);
    for round in 0..40 {
        // Few keys and few moments, so that a key often gets a deadline that it or another key at
        // its place had before.
        let start = shard.now;
        for _ in 0..500 {
            shard.now += below(20);
            let key = format!("k{}", below(12)).into_bytes();
            let other = format!("k{}", below(12)).into_bytes();
            let number = below(50).to_string().into_bytes();
            let at = (start + 20_000 + 7_000 * below(4)).to_string().into_bytes();
            let (key, other): (&[u8], &[u8]) = (&key, &other);
            let _ = match below(26) {
                0 => shard.run(&[b"SET", key, &number]),
                1 => shard.run(&[b"SET", key, &number, b"KEEPTTL"]),
                2 => shard.run(&[b"SET", key, &number, b"PXAT", &at]),
                3 => shard.run(&[b"SET", key, &number, b"XX", b"GET", b"PXAT", &at]),
                4 => shard.run(&[b"PSETEX", key, b"15000", &number]),
                5 => shard.run(&[b"MSETEX", b"2", key, b"a", other, b"b", b"PXAT", &at]),
                6 => shard.run(&[b"GETEX", key, b"PXAT", &at]),
                7..=9 => shard.run(&[b"PEXPIREAT", key, &at]),
                10 => shard.run(&[b"PERSIST", key]),
                11 => shard.run(&[b"INCR", key]),
                12 => shard.run(&[b"APPEND", key, &number]),
                13 => shard.run(&[b"RPUSH", key, &number]),
                14 => shard.run(&[b"LPOP", key]),
                15 => shard.run(&[b"HSET", key, b"f", &number]),
                16 => shard.run(&[b"DEL", key]),
                17 => shard.run(&[b"RENAME", key, other]),
                18 => shard.run(&[b"COPY", key, other, b"REPLACE"]),
                19 => shard.run(&[b"MOVE", key, if db == 0 { b"1" } else { b"0" }]),
                20 => shard.run(&[b"COPY", key, other, b"DB", b"2", b"REPLACE"]),
                21 => shard.run(&[b"SWAPDB", b"0", if below(2) == 0 { b"1" } else { b"2" }]),
                22 if below(20) == 0 => shard.run(&[b"FLUSHDB"]),
                23 | 24 => match shard.run(&[b"DUMP", other]) {
                    Value::BulkString(Some(dump)) => {
                        shard.run(&[b"RESTORE", key, &at, &dump, b"REPLACE", b"ABSTTL"])
                    }
                    none => none,
                },
                _ => {
                    db = below(3);
                    shard.run(&[b"SELECT", db.to_string().as_bytes()])
                }
            };
            assert!(shard.st.all_deadlines_have_timers(), "round {round}");
        }
        // Now nobody asks for the keys any more.
        let (keys, waiting) = (shard.st.len(), shard.keys_with_deadline());
        shard.pass(shard.now + 60_000);
        assert_eq!(shard.keys_with_deadline(), 0, "round {round}");
        assert_eq!(shard.st.len(), keys - waiting, "round {round}");
        expired += waiting;
    }
    assert!(expired > 300, "{expired}");
}

/// The keys of all databases, and the fields of those that are hashes.
type KeysAndFields = BTreeMap<(u32, Vec<u8>), Vec<Vec<u8>>>;

/// What will still be there when all deadlines are over, and how many fields have a deadline.
fn what_stays(store: &TestStore) -> (KeysAndFields, usize) {
    let (mut stays, mut with_deadline) = (BTreeMap::new(), 0);
    for (db, entry) in store.entries() {
        let mut fields = Vec::new();
        if let Some(CollVal::Hash(hash)) = entry.as_coll_val() {
            fields = hash.fields();
            fields.retain(|field| hash.field_ttl(field).is_none());
            with_deadline += hash.len() - fields.len();
            if fields.is_empty() {
                continue;
            }
        }
        if entry.expire_at().is_none() {
            stays.insert((db, entry.key().to_vec()), fields);
        }
    }
    (stays, with_deadline)
}

#[test]
fn a_field_goes_whatever_has_happened_to_its_hash() {
    let mut rng = TestEnv::new(10);
    let mut below = |n: u64| (rng.rng().next_u64() >> 16) % n;
    let mut shard = TtlShard::new();
    let (mut db, mut expired) = (0, 0);
    for round in 0..40 {
        // As above, but most of these are about a field.
        let start = shard.now;
        for _ in 0..500 {
            shard.now += below(20);
            let key = format!("k{}", below(6)).into_bytes();
            let other = format!("k{}", below(6)).into_bytes();
            let [one, two] = [(); 2].map(|()| format!("f{}", below(8)).into_bytes());
            let number = below(50).to_string().into_bytes();
            let at = (start + 20_000 + 7_000 * below(4)).to_string().into_bytes();
            let (key, other, one, two): (&[u8], &[u8], &[u8], &[u8]) = (&key, &other, &one, &two);
            let _ = match below(30) {
                0..=3 => shard.run(&[b"HSET", key, one, &number, two, &number]),
                4..=9 => shard.run(&[b"HPEXPIREAT", key, &at, b"FIELDS", b"2", one, two]),
                10 => shard.run(&[b"HPEXPIRE", key, b"900", b"LT", b"FIELDS", b"1", one]),
                11 => shard.run(&[b"HPERSIST", key, b"FIELDS", b"1", one]),
                12 => shard.run(&[b"HGETEX", key, b"PXAT", &at, b"FIELDS", b"1", one]),
                13 => shard.run(&[b"HGETEX", key, b"PERSIST", b"FIELDS", b"1", one]),
                14 => shard.run(&[b"HGETDEL", key, b"FIELDS", b"1", one]),
                15 => shard.run(&[b"HDEL", key, one, two]),
                16 => shard.run(&[b"HINCRBY", key, one, &number]),
                17 => shard.run(&[b"HGETALL", key]),
                18 | 19 => shard.run(&[b"PEXPIREAT", key, &at]),
                20 => shard.run(&[b"PERSIST", key]),
                21 => shard.run(&[if below(3) == 0 { b"DEL" } else { b"TTL" }, key]),
                22 => shard.run(&[b"RENAME", key, other]),
                23 => shard.run(&[b"COPY", key, other, b"REPLACE"]),
                24 => shard.run(&[b"MOVE", key, if db == 0 { b"1" } else { b"0" }]),
                25 => shard.run(&[b"SWAPDB", b"0", if below(2) == 0 { b"1" } else { b"2" }]),
                26 if below(20) == 0 => shard.run(&[b"FLUSHDB"]),
                27 => match shard.run(&[b"DUMP", other]) {
                    Value::BulkString(Some(dump)) => {
                        shard.run(&[b"RESTORE", key, b"0", &dump, b"REPLACE"])
                    }
                    none => none,
                },
                _ => {
                    db = below(3);
                    shard.run(&[b"SELECT", db.to_string().as_bytes()])
                }
            };
            assert!(shard.st.all_deadlines_have_timers(), "round {round}");
        }
        // Now nobody asks for them any more.
        let (stays, with_deadline) = what_stays(&shard.st);
        shard.pass(shard.now + 60_000);
        assert_eq!(what_stays(&shard.st), (stays, 0), "round {round}");
        assert_eq!((shard.keys_with_deadline(), shard.st.timers()), (0, 0));
        expired += with_deadline;
    }
    assert!(expired > 300, "{expired}");
}

/// A hash in which there is always a field whose time will be up soon. It has one timer, whatever happens to the others.
#[test]
fn a_hash_with_many_deadlines_has_few_timers() {
    let mut shard = TtlShard::new();
    for n in 0..1_000_u32 {
        let field = format!("f{}", n % 100).into_bytes();
        let life = (1_000 + n % 7 * 500).to_string().into_bytes();
        shard.run(&[b"HSET", b"h", &field, b"value"]);
        shard.run(&[b"HPEXPIRE", b"h", &life, b"FIELDS", b"1", &field]);
        // That is later than the first field in any case.
        let of_the_key = if n % 2 == 0 { b"100" } else { b"200" };
        shard.run(&[b"EXPIRE", b"h", of_the_key]);
        shard.pass(shard.now + 10);
        assert!(shard.st.timers() <= 3, "{}", shard.st.timers());
        assert!(shard.st.all_deadlines_have_timers());
    }
    shard.pass(shard.now + 10_000);
    assert_eq!((shard.st.len(), shard.st.timers()), (0, 0));
    // A deadline that moves on does not need another one.
    shard.run(&[b"HSET", b"h", b"f", b"value"]);
    for seconds in 100..200_u32 {
        let life = seconds.to_string().into_bytes();
        shard.run(&[b"HEXPIRE", b"h", &life, b"FIELDS", b"1", b"f"]);
        assert_eq!(shard.st.timers(), 1);
    }
    // Without a hash that has any there is nothing to keep.
    shard.run(&[b"FLUSHALL"]);
    assert_eq!((shard.st.timers(), shard.st.used_memory()), (0, 0));
}

/// What a session is: a key that ends when nobody has asked for it for a while.
#[test]
fn a_key_whose_deadline_moves_on_ends_at_the_last_one() {
    let mut shard = TtlShard::new();
    for (key, ttl) in [(b"a", b"1000"), (b"b", b"2000"), (b"c", b"3000")] {
        shard.run(&[b"SET", key, b"value", b"PX", ttl]);
    }
    for _ in 0..50 {
        // The timers of the first two come out in between.
        shard.pass(shard.now + 900);
        for (key, ttl) in [(b"a", b"1000"), (b"b", b"2000"), (b"c", b"3000")] {
            assert_eq!(shard.run(&[b"PEXPIRE", key, ttl]), iv(1));
        }
        assert_eq!((shard.st.len(), shard.st.timers()), (3, 3));
    }
    let now = shard.now;
    for (ms, left) in [
        (800, 3),
        (1_200, 2),
        (1_800, 2),
        (2_200, 1),
        (2_800, 1),
        (3_200, 0),
    ] {
        shard.pass(now + ms);
        assert_eq!((shard.st.len(), shard.st.timers()), (left, left), "{ms}");
    }
}

#[test]
fn the_same_deadline_again_does_not_need_another_timer() {
    let mut shard = TtlShard::new();
    let at = b"80000000";
    for _ in 0..200 {
        shard.now += 10;
        for key in [b"hits:a", b"hits:b", b"hits:c"] {
            shard.run(&[b"INCR", key]);
            shard.run(&[b"PEXPIREAT", key, at]);
        }
        shard.run(&[b"SET", b"page", b"x", b"PXAT", at]);
        shard.run(&[b"MSETEX", b"1", b"part", b"x", b"PXAT", at]);
    }
    assert_eq!(shard.st.timers(), 5, "one for each key");
}

/// How many keyspace hits and misses a command counts, and the commands. (`no` is a key that is never there.)
const LOOKUPS: &[(&str, &[&str])] = &[
    (
        "1 hit, 0 misses",
        &[
            // A key counts whatever it holds, and whatever the command finds in it.
            "GET s",
            "GET l",
            "STRLEN s",
            "GETRANGE s 9 9",
            "BITFIELD s GET u8 0",
            "HGET h none",
            "SISMEMBER t none",
            "ZSCORE z none",
            "LINDEX l 99",
            // These only look at what is known of the key.
            "TYPE s",
            "TTL s",
            "PEXPIRETIME s",
            "OBJECT ENCODING s",
            "OBJECT IDLETIME s",
            "OBJECT FREQ s",
            "DUMP s",
            // The key changes, but the client also gets to know what was there.
            "SET s v GET",
            "SET s v XX GET",
            "SET l v GET",
            "GETSET s v",
            "GETEX s EX 100",
            "GETEX s EX x",
            "GETEX l",
            "GETDEL s",
            "GETDEL l",
            "COPY s to",
            "COPY s l",
            // The place that the result goes to does not count.
            "SUNIONSTORE t t",
            "ZRANGESTORE z z 0 1",
            "BITOP NOT s s",
            "SORT t ALPHA STORE l",
            // Another look at the same key is not counted again.
            "HGETALL h",
            "HTTL h FIELDS 1 f",
            "HTTL h FIELDS x f",
        ],
    ),
    (
        "0 hits, 1 miss",
        &[
            "GET no",
            "STRLEN no",
            "BITFIELD no GET u8 0",
            "HGET no f",
            "HTTL no FIELDS x f",
            "LRANGE no 0 -1",
            "TYPE no",
            "TTL no",
            "OBJECT ENCODING no",
            "OBJECT FREQ no",
            "DUMP no",
            "SET no v GET",
            "SET no v XX GET",
            "GETSET no v",
            "GETEX no",
            "GETDEL no",
            "COPY no s",
            "ZRANGESTORE z no 0 1",
            "PFCOUNT no",
        ],
    ),
    (
        "2 hits, 1 miss",
        &[
            // As often as the client has named it.
            "MGET s no s",
            "EXISTS s no l",
            "TOUCH s no s",
            "SINTER t no t",
            "SINTERCARD 3 t no t",
            "SDIFFSTORE l t t no",
            "ZUNION 3 z z no",
            "ZINTERSTORE s 3 z no z",
            "BITOP AND l s s no",
            "PFCOUNT p p no",
            "PFMERGE no p p",
            "SORT one BY no* GET *",
        ],
    ),
    (
        "0 hits, 0 misses",
        &[
            // Nobody asks what is there: it is about to change.
            "SET s v",
            "SET no v XX",
            "MSETNX s 1 no 2",
            "APPEND s v",
            "DEL s no",
            "EXPIRE s 100",
            "PERSIST no",
            "RENAME s no",
            "MOVE s 1",
            "SMOVE t other a",
            "SMOVE no t a",
            "SMOVE t l a",
            "LMOVE l l LEFT RIGHT",
            "LPOP no",
            "SPOP t",
            "HSET h f 1",
            "HEXPIRE h 100 FIELDS 1 f",
            "HEXPIRE h 100 FIELDS x f",
            "HPERSIST no FIELDS x f",
            "HGETDEL h FIELDS x f",
            "HGETEX h FIELDS x f",
            "BITFIELD s SET u8 0 1",
            "PFADD p a",
            // For those who look after the server.
            "MEMORY USAGE s",
            "MEMORY USAGE no",
            "DEBUG OBJECT s",
            "DEBUG OBJECT no",
            "PFDEBUG ENCODING p",
            "KEYS *",
            // (In Redis, each key whose type it looks at.)
            "SCAN 0 TYPE string",
            "RANDOMKEY",
            "DBSIZE",
            "WATCH s no",
            // The command is refused before it looks at anything.
            "GET",
            "SET s v EX x GET",
            "GETEX s x",
            "GETRANGE s x 1",
        ],
    ),
];

/// Whoever wants to know how well the cache does its work looks at this. It is the same in Redis.
#[test]
fn each_look_at_a_key_for_a_reader_is_a_hit_or_a_miss() {
    let c = ctx_full(None, 0, "allkeys-lfu");
    for (expected, commands) in LOOKUPS {
        for command in *commands {
            let mut s = state(&c);
            let mut st = lfu_store(c.databases);
            let mut run = |command: &str| {
                let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
                run_on_deltas(&c, &mut s, &mut st, UnixMillis(0), &words)
            };
            for setup in [
                "SET s v",
                "RPUSH l a b",
                "SADD t a b",
                "HSET h f 1 g 2",
                "ZADD z 1 a 2 b",
                "PFADD p a b",
                "RPUSH one s",
            ] {
                run(setup);
            }
            let (reply, d) = run(command);
            let noun =
                |count, one, many| format!("{count} {}", if count == 1 { one } else { many });
            let found = [
                noun(d.keyspace_hits, "hit", "hits"),
                noun(d.keyspace_misses, "miss", "misses"),
            ];
            assert_eq!(found.join(", "), *expected, "{command}: {}", text(&reply));
        }
    }
}

/// The fields whose time is up have to go before the hash is read. That is still one look at it.
#[test]
fn a_hash_counts_once_also_if_a_field_has_to_go_first() {
    let c = ctx(None);
    let (mut s, mut st) = (state(&c), test_store(c.databases));
    let mut run = |now, command: &str| {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        run_on_deltas(&c, &mut s, &mut st, UnixMillis(now), &words)
    };
    run(0, "HSET h f 1 g 2");
    run(0, "HPEXPIRE h 5 FIELDS 1 f");
    let (reply, d) = run(10, "HGETALL h");
    assert_eq!(text(&reply), "[g 2]");
    assert_eq!((d.keyspace_hits, d.keyspace_misses), (1, 0));
}

#[test]
fn determinism_replay_drives_identical_expiry_sets() {
    // The same command + now sequence replays the identical expiry outcome (the
    // determinism contract, ADR-0003: the store reads time only via `now`).
    let run = || -> (usize, u64) {
        let c = ctx(None);
        let mut s = state(&c);
        let mut st = test_store(c.databases);
        let _ = run_on_deltas(&c, &mut s, &mut st, UnixMillis(0), &[b"PING"]);
        for i in 0..10u32 {
            run_on(
                &c,
                &mut s,
                &mut st,
                UnixMillis(0),
                &[b"SET", format!("k{i}").as_bytes(), b"v", b"PX", b"500"],
            );
        }
        let mut total_expired = 0u64;
        for step in [200u64, 600, 1_000, 5_000] {
            let (_r, d) = run_on_deltas(&c, &mut s, &mut st, UnixMillis(step), &[b"PING"]);
            total_expired += d.expired;
        }
        (st.len(), total_expired)
    };
    let a = run();
    let b = run();
    assert_eq!(a, b, "identical now sequence => identical expiry outcome");
    // All ten keys expired (deadline 500ms, drained by step 600+).
    assert_eq!(a.0, 0);
    assert_eq!(a.1, 10);
}

// -- Generic keyspace + introspection commands through dispatch. --

/// A test store wired with an LFU policy (for OBJECT FREQ/IDLETIME gating tests).
fn lfu_store(databases: u32) -> TestStore {
    let policy = map_policy_name("allkeys-lfu", 1).expect("allkeys-lfu maps");
    ShardStore::with_hooks(databases, policy, CountingAccounting::new())
}

/// Extract a Bulk string's bytes (panics on any other reply shape).
fn bulk_bytes(v: &Value) -> Vec<u8> {
    match v {
        Value::BulkString(Some(b)) => b.to_vec(),
        other => panic!("expected bulk string, got {other:?}"),
    }
}

#[test]
fn keys_matches_glob_and_equals_full_scan() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for k in [b"user:1".as_slice(), b"user:2", b"post:1", b"misc"] {
        run_on(&c, &mut s, &mut st, t, &[b"SET", k, b"v"]);
    }
    // KEYS user:* -> the two user keys (order-independent compare).
    let v = run_on(&c, &mut s, &mut st, t, &[b"KEYS", b"user:*"]);
    let mut got: Vec<Vec<u8>> = match v {
        Value::Array(Some(items)) => items.iter().map(bulk_bytes).collect(),
        other => panic!("expected array, got {other:?}"),
    };
    got.sort();
    assert_eq!(got, vec![b"user:1".to_vec(), b"user:2".to_vec()]);
    // KEYS * -> all four.
    let all = run_on(&c, &mut s, &mut st, t, &[b"KEYS", b"*"]);
    match all {
        Value::Array(Some(items)) => assert_eq!(items.len(), 4),
        other => panic!("expected array, got {other:?}"),
    }
}

#[test]
fn scan_to_completion_collects_all_keys() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for i in 0..40 {
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", format!("k{i}").as_bytes(), b"v"],
        );
    }
    // Loop SCAN with a small COUNT to completion, collecting every key.
    let mut collected: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut cursor = b"0".to_vec();
    loop {
        let v = run_on(&c, &mut s, &mut st, t, &[b"SCAN", &cursor, b"COUNT", b"3"]);
        let items = match v {
            Value::Array(Some(items)) => items,
            other => panic!("SCAN reply must be a 2-array, got {other:?}"),
        };
        assert_eq!(items.len(), 2, "[next_cursor, [keys]]");
        let next = bulk_bytes(&items[0]);
        if let Value::Array(Some(keys)) = &items[1] {
            for k in keys {
                collected.insert(bulk_bytes(k));
            }
        } else {
            panic!("SCAN keys element must be an array");
        }
        if next == b"0" {
            break;
        }
        cursor = next;
    }
    assert_eq!(
        collected.len(),
        40,
        "SCAN to completion collected every key"
    );
}

#[test]
fn scan_match_and_type_filters() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for i in 0..10 {
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", format!("s{i}").as_bytes(), b"v"],
        );
    }
    // SCAN 0 MATCH s1* -> just s1 (s1 only; s10..s19 do not exist).
    let v = run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"SCAN", b"0", b"MATCH", b"s1", b"COUNT", b"100"],
    );
    if let Value::Array(Some(items)) = v {
        if let Value::Array(Some(keys)) = &items[1] {
            assert_eq!(keys.len(), 1);
            assert_eq!(bulk_bytes(&keys[0]), b"s1");
        }
    }
    // SCAN 0 TYPE list -> nothing (all are strings).
    let v = run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"SCAN", b"0", b"TYPE", b"list", b"COUNT", b"100"],
    );
    if let Value::Array(Some(items)) = v {
        if let Value::Array(Some(keys)) = &items[1] {
            assert!(keys.is_empty(), "no list-typed keys");
        }
    }
}

#[test]
fn scan_invalid_cursor_errors() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    match run_on(
        &c,
        &mut s,
        &mut st,
        UnixMillis(0),
        &[b"SCAN", b"notanumber"],
    ) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR invalid cursor"),
        other => panic!("expected invalid cursor, got {other:?}"),
    }
}

#[test]
fn dbsize_counts_keys() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DBSIZE"]),
        Value::Integer(0)
    );
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"2"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DBSIZE"]),
        Value::Integer(2)
    );
}

// The short test-fixture names (c/s/st/t plus the a/b reply bindings) are the
// established convention across this test module; the lint trips only because this
// case names a couple of reply temporaries too.
#[allow(clippy::many_single_char_names)]
#[test]
fn randomkey_member_nil_and_deterministic_under_seeded_env() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Empty DB -> nil.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"RANDOMKEY"]), Value::Null);
    for i in 0..10 {
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SET", format!("k{i}").as_bytes(), b"v"],
        );
    }
    // The reply is a live member.
    let v = run_on(&c, &mut s, &mut st, t, &[b"RANDOMKEY"]);
    let key = bulk_bytes(&v);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", &key]),
        Value::Integer(1),
        "RANDOMKEY returned a live member"
    );
    // Deterministic under the seeded TestEnv: `run_on` builds a fresh TestEnv(seed=1)
    // each call, so the first RNG draw (the pick) is identical, yielding the same key.
    let a = run_on(&c, &mut s, &mut st, t, &[b"RANDOMKEY"]);
    let b = run_on(&c, &mut s, &mut st, t, &[b"RANDOMKEY"]);
    assert_eq!(a, b, "RANDOMKEY deterministic under a seeded env");
}

#[test]
fn set_spop_srandmember_sscan_are_deterministic_through_the_env_seam() {
    // ADR-0003: SPOP/SRANDMEMBER draw their seed from the Env RNG via dispatch (the
    // caller-draws seam); SSCAN reads no RNG. `run_on` builds a fresh TestEnv(seed=1)
    // each call, so the first RNG draw (the SPOP/SRANDMEMBER seed) is identical across
    // calls, yielding the same selection. This pins that the randomness enters through
    // the seam (the store/handler read no RNG) and is deterministic for a fixed seed.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"SADD", b"k", b"a", b"b", b"c", b"d", b"e"],
    );
    // SRANDMEMBER (no removal): two calls with the same fresh-seed env match.
    let rand_a = run_on(&c, &mut s, &mut st, t, &[b"SRANDMEMBER", b"k", b"3"]);
    let rand_b = run_on(&c, &mut s, &mut st, t, &[b"SRANDMEMBER", b"k", b"3"]);
    assert_eq!(
        rand_a, rand_b,
        "SRANDMEMBER deterministic under the seeded env"
    );

    // SSCAN reads no RNG: identical across calls (cursor 0, small set -> all at once).
    let scan_a = run_on(&c, &mut s, &mut st, t, &[b"SSCAN", b"k", b"0"]);
    let scan_b = run_on(&c, &mut s, &mut st, t, &[b"SSCAN", b"k", b"0"]);
    assert_eq!(scan_a, scan_b, "SSCAN deterministic (reads no RNG)");

    // SPOP on two FRESH identical stores with the same seeded env pops the SAME member.
    let mut st1 = test_store(c.databases);
    let mut st2 = test_store(c.databases);
    for store in [&mut st1, &mut st2] {
        run_on(
            &c,
            &mut s,
            store,
            t,
            &[b"SADD", b"k", b"a", b"b", b"c", b"d"],
        );
    }
    let p1 = run_on(&c, &mut s, &mut st1, t, &[b"SPOP", b"k"]);
    let p2 = run_on(&c, &mut s, &mut st2, t, &[b"SPOP", b"k"]);
    assert_eq!(p1, p2, "SPOP deterministic under the seeded env");
}

/// The source of such a move used to be emptied and filled again. If it had only the one element, it lost
/// its deadline.
#[test]
fn a_move_that_is_refused_leaves_the_source_alone() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"list", b"only"]);
    run_on(&c, &mut s, &mut st, t, &[b"PEXPIRE", b"list", b"5000"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"string", b"x"]);
    for request in [
        &[b"RPOPLPUSH".as_slice(), b"list", b"string"][..],
        &[b"LMOVE", b"list", b"string", b"LEFT", b"LEFT"],
        &[b"BLMOVE", b"list", b"string", b"LEFT", b"LEFT", b"0"],
    ] {
        match run_on(&c, &mut s, &mut st, t, request) {
            Value::Error(e) => assert!(e.line().starts_with("-WRONGTYPE"), "{}", e.line()),
            other => panic!("expected an error, got {other:?}"),
        }
        assert_eq!(
            run_on(&c, &mut s, &mut st, t, &[b"PTTL", b"list"]),
            Value::Integer(5000)
        );
    }
}

#[test]
fn rename_preserves_value_and_renamenx_copy_semantics() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"src", b"hello"]);
    // RENAME -> +OK, src gone, dst holds the value.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RENAME", b"src", b"dst"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"dst"]),
        bulk(b"hello")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"src"]),
        Value::Null
    );
    // RENAME of a missing key -> no such key.
    match run_on(&c, &mut s, &mut st, t, &[b"RENAME", b"gone", b"x"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR no such key"),
        other => panic!("expected no such key, got {other:?}"),
    }
    // RENAMENX: dst exists -> 0; dst free -> 1.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"2"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RENAMENX", b"a", b"b"]),
        Value::Integer(0)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RENAMENX", b"a", b"c"]),
        Value::Integer(1)
    );
    // A key is in its own way, but not in that of RENAME.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RENAMENX", b"c", b"c"]),
        Value::Integer(0)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RENAME", b"c", b"c"]),
        Value::ok()
    );
    // COPY with REPLACE overwrites; without REPLACE onto an existing dst -> 0.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"from", b"X"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"to", b"Y"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"COPY", b"from", b"to"]),
        Value::Integer(0),
        "COPY declines without REPLACE when dst exists"
    );
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"COPY", b"from", b"to", b"REPLACE"]
        ),
        Value::Integer(1)
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"to"]), bulk(b"X"));
}

#[test]
fn move_across_dbs_and_noop_when_dest_occupied() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // The connection is on db 0 (default).
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    // MOVE k 1 -> 1; gone from db 0.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"MOVE", b"k", b"1"]),
        Value::Integer(1)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"k"]),
        Value::Integer(0)
    );
    // A fresh k in db 0; MOVE to db 1 where k already exists -> 0 (no-op).
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v2"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"MOVE", b"k", b"1"]),
        Value::Integer(0)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"k"]),
        Value::Integer(1)
    );
    // MOVE to the same db is an error.
    assert!(matches!(
        run_on(&c, &mut s, &mut st, t, &[b"MOVE", b"k", b"0"]),
        Value::Error(_)
    ));
}

#[test]
fn swapdb_swaps_contents() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Put a in db 0, b in db 1 (via MOVE), then SWAPDB 0 1.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"in0"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"in0too"]);
    run_on(&c, &mut s, &mut st, t, &[b"MOVE", b"b", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SWAPDB", b"0", b"1"]),
        Value::ok()
    );
    // After swap, db 0 holds what was db 1 (b), and a is now in db 1.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"a"]),
        Value::Integer(0)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"b"]),
        Value::Integer(1)
    );
}

#[test]
fn touch_and_unlink_counts() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"2"]);
    // TOUCH counts live keys (repeats counted, like EXISTS).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"TOUCH", b"a", b"a", b"b", b"missing"]
        ),
        Value::Integer(3)
    );
    // UNLINK removes live keys, returns the count (== DEL today).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"UNLINK", b"a", b"b", b"missing"]),
        Value::Integer(2)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"a", b"b"]),
        Value::Integer(0)
    );
}

#[test]
fn flushdb_and_flushall_empty_scope() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"2"]);
    run_on(&c, &mut s, &mut st, t, &[b"MOVE", b"b", b"1"]);
    // FLUSHDB (with the SYNC option accepted) empties only db 0.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"FLUSHDB", b"SYNC"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"DBSIZE"]),
        Value::Integer(0)
    );
    // FLUSHALL ASYNC empties everything.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"FLUSHALL", b"ASYNC"]),
        Value::ok()
    );
    // An unknown flush option is a syntax error.
    assert!(matches!(
        run_on(&c, &mut s, &mut st, t, &[b"FLUSHDB", b"BOGUS"]),
        Value::Error(_)
    ));
}

#[test]
fn object_encoding_int_embstr_raw() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // int
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"n", b"12345"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"n"]),
        bulk(b"int")
    );
    // embstr (short string)
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"e", b"hello"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"e"]),
        bulk(b"embstr")
    );
    // raw (long string > 44 bytes)
    let big = vec![b'z'; 100];
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"r", &big]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"r"]),
        bulk(b"raw")
    );
    // Missing key -> null (Redis replies the null bulk, not an error).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"nope"]),
        Value::Null
    );
}

/// What `OBJECT ENCODING k` says after these commands.
const ENCODINGS_OF_STRINGS: &[(&str, &[&str])] = &[
    (
        "int",
        &[
            "SET k 12",
            // There was nothing yet, so this is like SET.
            "APPEND k 12",
            // Nothing is written.
            "SET k 12; SETRANGE k 0 ''",
            "SET k 12; BITFIELD k GET u8 0",
            // A string of digits counts as a number again as soon as it is set as a whole.
            "SETRANGE k 0 12; INCR k",
            "SETRANGE k 0 12; GETSET k 12",
        ],
    ),
    (
        "embstr",
        &[
            "SET k ab",
            "APPEND k ab",
            // The result of this is never a number.
            "INCRBYFLOAT k 3",
            "SET k 12; INCRBYFLOAT k 1",
            "SET k 12; APPEND k 3; INCRBYFLOAT k 1",
        ],
    ),
    (
        // Also if it is short.
        "raw",
        &[
            "SET k 12; APPEND k 3",
            "SET k ab; APPEND k ''",
            "SETRANGE k 0 12",
            "SETRANGE k 3 ab",
            "SET k 12; SETRANGE k 1 3",
            "SETBIT k 7 1",
            "SET k 12; SETBIT k 7 0",
            // The bit is what it should be, so nobody hears of a change.
            "SET k 12; SETBIT k 7 1",
            "BITFIELD k SET u8 0 49",
            "SET k 12; BITFIELD k INCRBY u8 0 1",
            "SET k 12; BITFIELD k SET u8 0 49",
            "SET a x; BITOP NOT k a",
            "PFADD k a",
            "PFADD k a; PFADD k b",
            "PFADD a a; PFMERGE k a",
            "PFADD k a; PFDEBUG TODENSE k",
            "PFADD k a; PFDEBUG TODENSE k; PFADD k b",
            // It stays so, whatever happens to the key.
            "SETRANGE k 0 12; EXPIRE k 100",
            "SETRANGE k 0 12; EXPIRE k 100; PERSIST k",
            "SETRANGE k 0 12; GETEX k EX 100",
            "SETRANGE a 0 12; RENAME a k",
            "SETRANGE a 0 12; COPY a k",
        ],
    ),
];

/// Whoever changes a string where it is makes it `raw`, however short it is. It is the same in Redis.
#[test]
fn a_string_is_called_what_it_is_called_in_redis() {
    let c = ctx(None);
    for (expected, scripts) in ENCODINGS_OF_STRINGS {
        for script in *scripts {
            let (mut s, mut st) = (state(&c), test_store(c.databases));
            let mut run = |command: &str| {
                let words = command.split(' ').map(|word| match word {
                    "''" => &b""[..],
                    word => word.as_bytes(),
                });
                let words: Vec<&[u8]> = words.collect();
                let reply = run_on(&c, &mut s, &mut st, UnixMillis(0), &words);
                assert!(!matches!(reply, Value::Error(_)), "{command}: {reply:?}");
                reply
            };
            for command in script.split("; ") {
                run(command);
            }
            assert_eq!(
                run("OBJECT ENCODING k"),
                bulk(expected.as_bytes()),
                "{script}"
            );
            // Only a number can be one of those that Redis keeps for everybody.
            let is_shared = run("OBJECT REFCOUNT k") != Value::Integer(1);
            assert_eq!(is_shared, *expected == "int", "{script}");
        }
    }
}

/// What is at `k` first, commands that leave its deadline as it is, and commands after which it has none.
const DEADLINES: &[(&str, &[&str], &[&str])] = &[
    (
        "SET k 5",
        &[
            "APPEND k 1",
            "SETRANGE k 0 7",
            "SETBIT k 1 0",
            "BITFIELD k SET u8 0 1",
            "INCR k",
            "INCRBYFLOAT k 0.5",
            "GETEX k",
            "SETNX k 6",
            "SET k 6 KEEPTTL",
        ],
        &[
            "SET k 6",
            "SET k 6 GET",
            "GETSET k 6",
            "MSET k 6",
            "BITOP NOT k k",
            "GETEX k PERSIST",
            "PERSIST k",
        ],
    ),
    (
        "RPUSH k a b c",
        &[
            "LPUSH k x",
            "RPUSHX k x",
            "LPOP k",
            "RPOP k 2",
            "LSET k 0 x",
            "LTRIM k 0 1",
            "LREM k 0 a",
            "LINSERT k BEFORE b x",
            "LMOVE k k LEFT RIGHT",
            "LMPOP 1 k LEFT",
        ],
        &["SORT k ALPHA STORE k", "SET k 5"],
    ),
    (
        "SADD k a b c",
        &["SADD k x", "SREM k a", "SPOP k", "SMOVE k o a"],
        &["SINTERSTORE k k", "SUNIONSTORE k k", "SDIFFSTORE k k o"],
    ),
    (
        "HSET k f 1 g 2",
        &[
            "HSET k f 2",
            "HSETNX k n 1",
            "HDEL k f",
            "HINCRBY k f 1",
            "HINCRBYFLOAT k f 0.5",
            "HEXPIRE k 100 FIELDS 1 f",
        ],
        &["GETSET o 5; COPY o k REPLACE"],
    ),
    (
        "ZADD k 1 a 2 b 3 c",
        &[
            "ZADD k 9 a",
            "ZINCRBY k 1 a",
            "ZREM k a",
            "ZPOPMIN k",
            "ZREMRANGEBYRANK k 0 0",
            "ZMPOP 1 k MIN",
        ],
        &[
            "ZUNIONSTORE k 1 k",
            "ZINTERSTORE k 1 k",
            "ZDIFFSTORE k 1 k",
            "ZRANGESTORE k k 0 1",
        ],
    ),
    (
        "PFADD k a b c",
        &["PFADD k x", "PFADD k a", "PFMERGE k o"],
        &["SET o 5; RENAME o k"],
    ),
    (
        "PFADD k a b c; PFDEBUG TODENSE k",
        &["PFADD k x", "PFADD k a", "PFMERGE k o"],
        &[],
    ),
];

/// What is changed keeps its deadline. What takes the place of something else does not get the one of the
/// other. It is the same in Redis.
#[test]
fn what_is_changed_keeps_its_deadline() {
    let c = ctx(None);
    for (setup, keeping, losing) in DEADLINES {
        let keeping = keeping.iter().map(|script| (script, 4_000_000_000_000));
        let losing = losing.iter().map(|script| (script, -1));
        for (script, expected) in keeping.chain(losing) {
            let (mut s, mut st) = (state(&c), test_store(c.databases));
            let mut run = |script: &str| {
                let mut reply = Value::Null;
                for command in script.split("; ") {
                    let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
                    reply = run_on(&c, &mut s, &mut st, UnixMillis(0), &words);
                    assert!(!matches!(reply, Value::Error(_)), "{command}: {reply:?}");
                }
                reply
            };
            run(setup);
            run("PEXPIREAT k 4000000000000");
            run(script);
            let deadline = run("PEXPIRETIME k");
            assert_eq!(deadline, Value::Integer(expected), "{setup}; {script}");
        }
    }
}

/// The limit may have been higher when a string was made. What is there can still be changed, but nothing
/// goes beyond the limit any more. Redis does the same.
#[test]
fn a_string_that_is_too_long_by_now_can_still_be_changed() {
    let c = ctx(None);
    let (mut s, mut st) = (state(&c), test_store(c.databases));
    let mut run = |command: &str| {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        text(&run_on(&c, &mut s, &mut st, UnixMillis(0), &words))
    };
    assert_eq!(run("SETRANGE k 2097151 x"), "2097152");
    assert_eq!(run("CONFIG SET proto-max-bulk-len 1048576"), "OK");

    assert_eq!(run("SETRANGE k 0 ab"), "2097152");
    assert_eq!(run("SETRANGE k 1048574 ab"), "2097152");
    assert_eq!(run("SETBIT k 8388607 1"), "0");
    let too_long = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";
    assert!(run("SETRANGE k 1048575 ab").ends_with(too_long));
    assert!(run("APPEND k x").ends_with(too_long));
    let out_of_range = "ERR bit offset is not an integer or out of range";
    assert!(run("SETBIT k 8388608 1").ends_with(out_of_range));

    assert_eq!(run("STRLEN k"), "2097152");
    assert_eq!(run("GETRANGE k 1048573 1048577"), "\0ac\0\0");
    assert_eq!(run("BITCOUNT k"), "17");
}

#[test]
fn object_refcount_shared_int_vs_one() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // A shared small int (0..=9999) reports OBJ_SHARED_REFCOUNT = 2147483647.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"small", b"100"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"REFCOUNT", b"small"]),
        Value::Integer(2_147_483_647)
    );
    // A large int (>= 10000) is not shared -> 1.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"big", b"100000"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"REFCOUNT", b"big"]),
        Value::Integer(1)
    );
    // A non-int string -> 1.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"str", b"hello"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"REFCOUNT", b"str"]),
        Value::Integer(1)
    );
}

#[test]
fn object_freq_counts_the_commands_that_use_a_key() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = lfu_store(c.databases);
    let t = UnixMillis(0);
    let mut run = |parts: &[&[u8]]| run_on(&c, &mut s, &mut st, t, parts);
    run(&[b"SET", b"n", b"1"]);
    run(&[b"RPUSH", b"l", b"a"]);
    let uses: [&[&[u8]]; 6] = [
        &[b"GET", b"n"],
        &[b"INCR", b"n"],
        &[b"SET", b"n", b"5"],
        &[b"TOUCH", b"n", b"l"],
        &[b"RPUSH", b"l", b"b"],
        &[b"LLEN", b"l"],
    ];
    for command in uses {
        run(command);
    }
    let looks: [&[&[u8]]; 3] = [
        &[b"EXISTS", b"n", b"l"],
        &[b"TYPE", b"n"],
        &[b"OBJECT", b"FREQ", b"n"],
    ];
    for command in looks {
        run(command);
    }
    assert_eq!(run(&[b"OBJECT", b"FREQ", b"n"]), Value::Integer(4));
    assert_eq!(run(&[b"OBJECT", b"FREQ", b"l"]), Value::Integer(3));
}

#[test]
fn object_idletime_zero_under_non_lfu_and_errors_under_lfu() {
    let c = ctx(None);
    let mut s = state(&c);
    // Non-LFU (default cache policy): IDLETIME is 0.
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"IDLETIME", b"k"]),
        Value::Integer(0)
    );
    // LFU policy: IDLETIME errors (idle time not tracked under LFU).
    let mut lfu = lfu_store(c.databases);
    run_on(&c, &mut s, &mut lfu, t, &[b"SET", b"k", b"v"]);
    match run_on(&c, &mut s, &mut lfu, t, &[b"OBJECT", b"IDLETIME", b"k"]) {
        Value::Error(e) => assert_eq!(
            e.line(),
            "-ERR An LFU maxmemory policy is selected, idle time not tracked. \
                 Please note that when switching between policies at runtime LRU and \
                 LFU data will take some time to adjust."
        ),
        other => panic!("expected LFU idletime error, got {other:?}"),
    }
}

#[test]
fn object_freq_under_lfu_and_errors_under_non_lfu() {
    let c = ctx(None);
    let mut s = state(&c);
    let t = UnixMillis(0);
    // Non-LFU: FREQ errors (requires an LFU policy).
    let mut st = test_store(c.databases);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    match run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"FREQ", b"k"]) {
        Value::Error(e) => assert_eq!(
            e.line(),
            "-ERR An LFU maxmemory policy is not selected, access frequency not \
                 tracked. Please note that when switching between policies at runtime \
                 LRU and LFU data will take some time to adjust."
        ),
        other => panic!("expected LFU freq error, got {other:?}"),
    }
    // LFU: FREQ returns the counter.
    let mut lfu = lfu_store(c.databases);
    run_on(&c, &mut s, &mut lfu, t, &[b"SET", b"k", b"v"]);
    for _ in 0..5 {
        run_on(&c, &mut s, &mut lfu, t, &[b"GET", b"k"]);
    }
    match run_on(&c, &mut s, &mut lfu, t, &[b"OBJECT", b"FREQ", b"k"]) {
        Value::Integer(n) => assert_eq!(n, 5, "one per read"),
        other => panic!("expected integer freq, got {other:?}"),
    }
    // FREQ of a missing key (under LFU) -> null.
    assert_eq!(
        run_on(&c, &mut s, &mut lfu, t, &[b"OBJECT", b"FREQ", b"absent"]),
        Value::Null
    );
}

#[test]
fn object_help_and_unknown_subcommand() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // HELP -> some lines of text.
    match run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"HELP"]) {
        Value::Array(Some(items)) => assert!(!items.is_empty()),
        other => panic!("expected help array, got {other:?}"),
    }
    // An unknown subcommand errors.
    assert!(matches!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"BOGUS", b"k"]),
        Value::Error(_)
    ));
}

#[test]
fn keyspace_command_arity_errors() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for cmd in [
        vec![b"KEYS".as_slice()],
        vec![b"SCAN"],
        vec![b"RENAME", b"a"],
        vec![b"RENAMENX", b"a"],
        vec![b"MOVE", b"a"],
        vec![b"SWAPDB", b"0"],
        vec![b"TOUCH"],
        vec![b"UNLINK"],
        vec![b"OBJECT"],
    ] {
        assert!(
            matches!(run_on(&c, &mut s, &mut st, t, &cmd), Value::Error(_)),
            "expected arity error for {cmd:?}"
        );
    }
}

// -- CONFIG maxmemory-policy hot-swap through dispatch. --

/// Drive ONE command through dispatch against a caller-owned store + per-shard
/// generation, with a seeded [`TestEnv`] (so the swap seed is deterministic), and
/// return the reply.
fn run_swap(
    ctx: &ServerContext,
    st: &mut ConnState,
    store: &mut TestStore,
    shard_gen: &mut u64,
    seed: u64,
    parts: &[&[u8]],
) -> Value {
    let mut env = TestEnv::new(seed);
    let zero = || CounterSnapshot::default();
    let mut deltas = CounterDeltas::default();
    dispatch(
        ctx,
        st,
        &mut env,
        store,
        UnixMillis(0),
        shard_gen,
        &zero,
        &|| None,
        &MemoryInfo::default,
        &mut deltas,
        &req(parts),
    )
}

#[test]
fn dispatch_hot_swaps_policy_on_generation_change() {
    // A CONFIG SET maxmemory-policy bumps the shared generation; the NEXT command on
    // a shard whose last-seen generation is behind changes that shard's policy to
    // the new name (the per-command atomic load + compare at the top of dispatch).
    let c = ctx_full(None, 0, "allkeys-lru");
    let mut s = state(&c);
    let mut st = store_with(c.databases, map_policy_name("allkeys-lru", 1).unwrap());
    let mut shard_gen = c.runtime.generation();

    // A no-op command does not swap (generation unchanged).
    let _ = run_swap(&c, &mut s, &mut st, &mut shard_gen, 1, &[b"PING"]);
    assert_eq!(st.policy_name(), "allkeys-lru");

    // CONFIG SET maxmemory-policy allkeys-lfu (bumps the shared generation).
    let _ = run_swap(
        &c,
        &mut s,
        &mut st,
        &mut shard_gen,
        1,
        &[b"CONFIG", b"SET", b"maxmemory-policy", b"allkeys-lfu"],
    );
    // The swap happens at the TOP of the NEXT dispatch (the CONFIG SET command that
    // bumped the generation observed the OLD generation at its own top). Issue
    // another command: now the store has swapped.
    let _ = run_swap(&c, &mut s, &mut st, &mut shard_gen, 1, &[b"PING"]);
    assert_eq!(
        st.policy_name(),
        "allkeys-lfu",
        "store swapped to the new policy"
    );
    assert_eq!(
        shard_gen,
        c.runtime.generation(),
        "shard caught up to the gen"
    );
}

#[test]
fn dispatch_swap_seed_is_deterministic() {
    // Two identical seeded runs that swap to a *-random policy through dispatch
    // produce the same victim ordering (ADR-0003: the swap seeds the RNG through the
    // Env seam, so a fixed seed is reproducible; the shared atomic reads add no
    // nondeterminism for a fixed command sequence).
    fn build_and_swap(seed: u64) -> TestStore {
        let c = ctx_full(None, 0, "allkeys-lru");
        let mut s = state(&c);
        let mut st = store_with(c.databases, map_policy_name("allkeys-lru", 1).unwrap());
        let mut shard_gen = c.runtime.generation();
        // Plant keys.
        for i in 0..8u8 {
            let key = [b'k', i];
            let _ = run_swap(
                &c,
                &mut s,
                &mut st,
                &mut shard_gen,
                seed,
                &[b"SET", &key, b"v"],
            );
        }
        // Swap to allkeys-random; the swap draws its seed from the seeded TestEnv on
        // the FIRST command after the generation bump.
        let _ = run_swap(
            &c,
            &mut s,
            &mut st,
            &mut shard_gen,
            seed,
            &[b"CONFIG", b"SET", b"maxmemory-policy", b"allkeys-random"],
        );
        // The next command triggers the swap.
        for i in 0..8u8 {
            let key = [b'k', i];
            let _ = run_swap(&c, &mut s, &mut st, &mut shard_gen, seed, &[b"GET", &key]);
        }
        assert_eq!(st.policy_name(), "allkeys-random");
        st
    }
    // The swap-seed determinism is anchored by the FIRST command after the gen bump:
    // both runs draw the SAME seed value from a TestEnv seeded the same way, because
    // that command's env is `TestEnv::new(seed)` and the RNG draw for the swap is the
    // first draw on that fresh env. So both stores swap to a Random policy seeded
    // identically; their used_memory and policy name match deterministically.
    let a = build_and_swap(99);
    let b = build_and_swap(99);
    assert_eq!(a.policy_name(), b.policy_name());
    assert_eq!(a.used_memory(), b.used_memory());
    assert_eq!(a.len(), b.len());
}

// -- List commands through dispatch over a real ShardStore. --

/// An integer reply value (named `iv` to avoid colliding with the existing `int`
/// helper, which EXTRACTS an i64 from a Value).
fn iv(n: i64) -> Value {
    Value::Integer(n)
}

/// A bulk-string array reply from byte slices.
fn arr(items: &[&[u8]]) -> Value {
    Value::Array(Some(items.iter().map(|b| bulk(b)).collect()))
}

#[test]
fn lpush_rpush_order_and_return_len() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // RPUSH appends: k = [a, b, c]; returns the running length.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"a"]),
        iv(1)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"b", b"c"]),
        iv(3)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"a", b"b", b"c"])
    );
    // LPUSH prepends each in turn: LPUSH k x y -> y then x at the head, so the
    // list becomes [y, x, a, b, c].
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPUSH", b"k", b"x", b"y"]),
        iv(5)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"y", b"x", b"a", b"b", b"c"])
    );
    // TYPE is list; OBJECT ENCODING is listpack while small.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"TYPE", b"k"]),
        Value::simple("list")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"k"]),
        bulk(b"listpack")
    );
}

#[test]
fn pushx_only_when_exists() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // LPUSHX/RPUSHX on a missing key -> 0, no create.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPUSHX", b"k", b"a"]),
        iv(0)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RPUSHX", b"k", b"a"]),
        iv(0)
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"LLEN", b"k"]), iv(0));
    // Create with RPUSH, then PUSHX appends.
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"a"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RPUSHX", b"k", b"b"]),
        iv(2)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPUSHX", b"k", b"z"]),
        iv(3)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"z", b"a", b"b"])
    );
}

#[test]
fn lpop_rpop_single_count_and_nil() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"k", b"a", b"b", b"c", b"d"],
    );
    // Single LPOP -> bulk "a".
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"LPOP", b"k"]), bulk(b"a"));
    // RPOP -> bulk "d".
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"RPOP", b"k"]), bulk(b"d"));
    // LPOP with count -> array.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPOP", b"k", b"2"]),
        arr(&[b"b", b"c"])
    );
    // The list is now empty -> key deleted; LPOP -> nil (no count), nil array (count).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPOP", b"k"]),
        Value::Null
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPOP", b"k", b"3"]),
        Value::Array(None)
    );
    // A negative count is the must-be-positive error.
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"x"]);
    match run_on(&c, &mut s, &mut st, t, &[b"LPOP", b"k", b"-1"]) {
        Value::Error(e) => {
            assert_eq!(e.line(), "-ERR value is out of range, must be positive");
        }
        other => panic!("expected must-be-positive error, got {other:?}"),
    }
}

#[test]
fn lrange_inclusive_and_negative_indices() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"k", b"a", b"b", b"c", b"d", b"e"],
    );
    // Inclusive range.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"1", b"3"]),
        arr(&[b"b", b"c", b"d"])
    );
    // Negative indices from the tail.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"-2", b"-1"]),
        arr(&[b"d", b"e"])
    );
    // Out-of-range / inverted -> empty array.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"5", b"10"]),
        Value::Array(Some(vec![]))
    );
    // Absent key -> empty array.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"nope", b"0", b"-1"]),
        Value::Array(Some(vec![]))
    );
}

#[test]
fn lindex_nil_out_of_range() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"a", b"b", b"c"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LINDEX", b"k", b"0"]),
        bulk(b"a")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LINDEX", b"k", b"-1"]),
        bulk(b"c")
    );
    // Out of range -> nil.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LINDEX", b"k", b"5"]),
        Value::Null
    );
}

#[test]
fn lset_no_such_key_index_out_of_range_and_success() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // LSET on a missing key -> -ERR no such key.
    match run_on(&c, &mut s, &mut st, t, &[b"LSET", b"k", b"0", b"v"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR no such key"),
        other => panic!("expected no such key, got {other:?}"),
    }
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"a", b"b", b"c"]);
    // Out-of-range index -> -ERR index out of range.
    match run_on(&c, &mut s, &mut st, t, &[b"LSET", b"k", b"9", b"v"]) {
        Value::Error(e) => assert_eq!(e.line(), "-ERR index out of range"),
        other => panic!("expected index out of range, got {other:?}"),
    }
    // Success.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LSET", b"k", b"1", b"B"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"a", b"B", b"c"])
    );
}

#[test]
fn linsert_before_after_pivot_not_found_and_key_absent() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Absent key -> 0.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LINSERT", b"k", b"BEFORE", b"x", b"y"]
        ),
        iv(0)
    );
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"a", b"c"]);
    // BEFORE c -> insert b: [a, b, c]; returns new len 3.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LINSERT", b"k", b"BEFORE", b"c", b"b"]
        ),
        iv(3)
    );
    // AFTER a -> insert A: [a, A, b, c]; returns 4.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LINSERT", b"k", b"AFTER", b"a", b"A"]
        ),
        iv(4)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"a", b"A", b"b", b"c"])
    );
    // Pivot not found -> -1, no change.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LINSERT", b"k", b"BEFORE", b"zzz", b"q"]
        ),
        iv(-1)
    );
}

#[test]
fn lrem_positive_negative_zero() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let seed = |st: &mut TestStore, s: &mut ConnState| {
        run_on(&c, s, st, t, &[b"DEL", b"k"]);
        run_on(
            &c,
            s,
            st,
            t,
            &[b"RPUSH", b"k", b"a", b"b", b"a", b"c", b"a"],
        );
    };
    // count > 0: remove first 2 'a' head->tail: [b, c, a].
    seed(&mut st, &mut s);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LREM", b"k", b"2", b"a"]),
        iv(2)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"b", b"c", b"a"])
    );
    // count < 0: remove first 1 'a' tail->head: [a, b, a, c].
    seed(&mut st, &mut s);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LREM", b"k", b"-1", b"a"]),
        iv(1)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"a", b"b", b"a", b"c"])
    );
    // count == 0: remove ALL 'a': [b, c].
    seed(&mut st, &mut s);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LREM", b"k", b"0", b"a"]),
        iv(3)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"b", b"c"])
    );
}

#[test]
fn ltrim_inclusive_and_empty_deletes_key() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"k", b"a", b"b", b"c", b"d", b"e"],
    );
    // Keep [1, 3] -> [b, c, d].
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LTRIM", b"k", b"1", b"3"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"k", b"0", b"-1"]),
        arr(&[b"b", b"c", b"d"])
    );
    // An out-of-range trim empties the list -> key deleted.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LTRIM", b"k", b"5", b"10"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"TYPE", b"k"]),
        Value::simple("none")
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"k"]), iv(0));
}

#[test]
fn lmove_and_rpoplpush_including_src_eq_dst_rotate() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"src", b"a", b"b", b"c"],
    );
    // LMOVE src dst LEFT RIGHT: pop 'a' from src head, push to dst tail.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMOVE", b"src", b"dst", b"LEFT", b"RIGHT"]
        ),
        bulk(b"a")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"src", b"0", b"-1"]),
        arr(&[b"b", b"c"])
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"dst", b"0", b"-1"]),
        arr(&[b"a"])
    );
    // RPOPLPUSH src dst: pop 'c' from src tail, push to dst head.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RPOPLPUSH", b"src", b"dst"]),
        bulk(b"c")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"dst", b"0", b"-1"]),
        arr(&[b"c", b"a"])
    );
    // src == dst rotate: RPOPLPUSH dst dst moves the tail to the head.
    // dst = [c, a] -> rotate -> [a, c].
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RPOPLPUSH", b"dst", b"dst"]),
        bulk(b"a")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"dst", b"0", b"-1"]),
        arr(&[b"a", b"c"])
    );
    // LMOVE from an absent src -> nil.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMOVE", b"nope", b"dst", b"LEFT", b"LEFT"]
        ),
        Value::Null
    );
}

#[test]
fn lpos_rank_count_maxlen() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // [a, b, c, a, b, c, a]
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"k", b"a", b"b", b"c", b"a", b"b", b"c", b"a"],
    );
    // First 'a' -> index 0.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPOS", b"k", b"a"]),
        iv(0)
    );
    // RANK 2 -> the SECOND 'a' -> index 3.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LPOS", b"k", b"a", b"RANK", b"2"]
        ),
        iv(3)
    );
    // RANK -1 -> the last 'a' -> index 6.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LPOS", b"k", b"a", b"RANK", b"-1"]
        ),
        iv(6)
    );
    // COUNT 0 -> all 'a' positions [0, 3, 6].
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LPOS", b"k", b"a", b"COUNT", b"0"]
        ),
        Value::Array(Some(vec![iv(0), iv(3), iv(6)]))
    );
    // MAXLEN 2 with COUNT 0 -> only the first 2 elements are scanned -> [0].
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LPOS", b"k", b"a", b"COUNT", b"0", b"MAXLEN", b"2"]
        ),
        Value::Array(Some(vec![iv(0)]))
    );
    // No match -> nil (no COUNT), empty array (with COUNT).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LPOS", b"k", b"zzz"]),
        Value::Null
    );
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LPOS", b"k", b"zzz", b"COUNT", b"0"]
        ),
        Value::Array(Some(vec![]))
    );
}

#[test]
fn wrongtype_on_a_string_key() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"str", b"hello"]);
    for cmd in [
        vec![b"LPUSH".as_slice(), b"str", b"x"],
        vec![b"RPUSH", b"str", b"x"],
        vec![b"LPOP", b"str"],
        vec![b"LLEN", b"str"],
        vec![b"LRANGE", b"str", b"0", b"-1"],
        vec![b"LINDEX", b"str", b"0"],
        vec![b"LSET", b"str", b"0", b"v"],
        vec![b"LINSERT", b"str", b"BEFORE", b"a", b"b"],
        vec![b"LREM", b"str", b"0", b"a"],
        vec![b"LTRIM", b"str", b"0", b"-1"],
        vec![b"LPOS", b"str", b"a"],
    ] {
        match run_on(&c, &mut s, &mut st, t, &cmd) {
            Value::Error(e) => assert_eq!(
                e.line(),
                "-WRONGTYPE Operation against a key holding the wrong kind of value",
                "{cmd:?}"
            ),
            other => panic!("expected WRONGTYPE for {cmd:?}, got {other:?}"),
        }
    }
    // The string value is untouched.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"str"]),
        bulk(b"hello")
    );
}

#[test]
fn object_encoding_listpack_then_quicklist() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", b"a"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"k"]),
        bulk(b"listpack")
    );
    // Push a value over the 8 KB byte budget -> quicklist.
    let big = vec![b'q'; 9000];
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"k", &big]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"OBJECT", b"ENCODING", b"k"]),
        bulk(b"quicklist")
    );
}

#[test]
fn list_command_arity_errors() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    for bad in [
        vec![b"LPUSH".as_slice(), b"k"],         // needs >= 1 element
        vec![b"LPOP", b"k", b"1", b"extra"],     // at most key + count
        vec![b"LRANGE", b"k", b"0"],             // needs start AND stop
        vec![b"LSET", b"k", b"0"],               // needs index AND element
        vec![b"LINSERT", b"k", b"BEFORE", b"p"], // needs pivot AND element
        vec![b"LLEN"],                           // needs a key
    ] {
        match run_on(&c, &mut s, &mut st, t, &bad) {
            Value::Error(e) => assert!(
                e.line().contains("wrong number of arguments"),
                "{bad:?} -> {}",
                e.line()
            ),
            other => panic!("expected arity error for {bad:?}, got {other:?}"),
        }
    }
}

#[test]
fn hash_commands_through_dispatch() {
    // Drive the HASH commands through the full dispatcher (so the HRANDFIELD RNG draw
    // off the Env seam, the denyoom gate, and the command-table wiring are exercised).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // HSET two new fields -> :2.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"HSET", b"h", b"a", b"1", b"b", b"2"]
        ),
        Value::Integer(2)
    );
    // HGET -> bulk.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"HGET", b"h", b"a"]),
        bulk(b"1")
    );
    // HRANDFIELD with no count -> one of the fields (the RNG seed comes off the Env
    // seam inside dispatch; we just assert it is a member).
    match run_on(&c, &mut s, &mut st, t, &[b"HRANDFIELD", b"h"]) {
        Value::BulkString(Some(f)) => {
            assert!(f.as_ref() == b"a" || f.as_ref() == b"b", "got {f:?}");
        }
        other => panic!("HRANDFIELD -> {other:?}"),
    }
    // HGETALL -> a map value (the encoder degrades it per proto).
    match run_on(&c, &mut s, &mut st, t, &[b"HGETALL", b"h"]) {
        Value::Map(pairs) => assert_eq!(pairs.len(), 2),
        other => panic!("HGETALL -> {other:?}"),
    }
    // HDEL both fields -> :2, then the key is gone (empty-deletes-key).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"HDEL", b"h", b"a", b"b"]),
        Value::Integer(2)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"h"]),
        Value::Integer(0)
    );
}

// -- Transactions: MULTI/EXEC/DISCARD queueing (TRANSACTIONS.md). These use
// the persistent-store `run_on` helper so the per-connection MULTI state (in_multi /
// queued / dirty_exec on `s`) and the store both persist across calls. --

#[test]
fn multi_opens_a_transaction_and_queues_commands() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // MULTI -> +OK and the connection is in a transaction.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert!(s.in_multi);
    // Each subsequent command is QUEUED (a SimpleString "QUEUED"), NOT executed.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]),
        Value::simple("QUEUED")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]),
        Value::simple("QUEUED")
    );
    // The queue grew; nothing applied yet (k still absent in the store).
    assert_eq!(s.queued.len(), 2);
    // Even a read like GET is QUEUED inside MULTI (it does not execute now), so it
    // replies +QUEUED rather than the value, and the queue grows to 3.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]),
        Value::simple("QUEUED")
    );
    assert_eq!(s.queued.len(), 3);
}

#[test]
fn exec_runs_queued_commands_in_order_returning_an_array() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]);
    // EXEC -> Array([+OK, :2]) in order.
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => {
            assert_eq!(items.len(), 2);
            assert_eq!(items[0], Value::ok());
            assert_eq!(items[1], Value::Integer(2));
        }
        other => panic!("EXEC -> {other:?}"),
    }
    // The transaction is over and the batch applied: k == 2.
    assert!(!s.in_multi);
    assert!(s.queued.is_empty());
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"2"));
}

#[test]
fn empty_multi_exec_is_an_empty_array() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXEC"]),
        Value::Array(Some(vec![]))
    );
    assert!(!s.in_multi);
}

/// Nothing of a transaction is taken back. So all of it runs, although the client will not hear of it.
#[test]
fn a_transaction_runs_to_its_end_however_long_the_replies_are() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let value = [b'x'; 60];
    let set = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", &value]);
    assert_eq!(set, Value::ok());
    c.runtime.set_output_buffer_limit(120);
    let all = vec![bulk(&value), bulk(&value), Value::Integer(1)];
    for (gets, expected) in [
        (2, Value::Array(Some(all))),
        (3, Value::Encoded(Bytes::new())),
    ] {
        assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
        for _ in 0..gets {
            let _ = run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]);
        }
        let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"n"]);
        let reply = run_on(&c, &mut s, &mut st, t, &[b"EXEC"]);
        assert_eq!(reply, expected);
        assert_eq!(s.rest.is_too_much(), gets == 3);
    }
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"n"]), bulk(b"2"));
}

/// The client can name the same key or field any number of times. So the values count before they are copied, and a command
/// that changes something does not do it if the client can't have them.
#[test]
fn a_command_fails_if_its_values_are_too_much() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let mut run = |command: &str| {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        run_on(&c, &mut s, &mut st, UnixMillis(1_000), &words)
    };
    let value = "x".repeat(95);
    assert_eq!(run(&format!("SET k {value}")), Value::ok());
    let set = run(&format!("HSET h f {value}"));
    assert_eq!(set, Value::Integer(1));

    // `$95`, the value, and the ends of both lines; and `$-1` with its end.
    let limit = 3 * 102 + 5;
    c.runtime.set_output_buffer_limit(limit);
    let too_much = Value::error(ErrorReply::reply_too_long(limit));
    let some = || bulk(value.as_bytes());
    let all = Value::Array(Some(vec![some(), Value::Null, some(), some()]));
    let ttl = |seconds| Value::Array(Some(vec![Value::Integer(seconds)]));
    assert_eq!(run("MGET k none k k"), all);
    assert_eq!(run("MGET k none k k none"), too_much);
    assert_eq!(run("HMGET h f none f f"), all);
    assert_eq!(run("HMGET h f none f f none"), too_much);
    let expire = run("HGETEX h EX 10 FIELDS 5 f none f f none");
    assert_eq!(expire, too_much);
    assert_eq!(run("HTTL h FIELDS 1 f"), ttl(-1));
    assert_eq!(run("HGETEX h EX 10 FIELDS 4 f none f f"), all);
    assert_eq!(run("HTTL h FIELDS 1 f"), ttl(10));

    // In a transaction that is an error like any other.
    for command in ["MULTI", "MGET k k k k", "INCR n", "GET k"] {
        let _ = run(command);
    }
    let replies = Value::Array(Some(vec![too_much, Value::Integer(1), some()]));
    assert_eq!(run("EXEC"), replies);

    c.runtime.set_output_buffer_limit(0);
    let all = Value::Array(Some(vec![some(); 9]));
    assert_eq!(run("MGET k k k k k k k k k"), all);
}

/// A short command can ask for a long reply: for the same element any number of times, or for what there is to say about a
/// command. The parts count here as well, and what counts is what the client gets. One byte less, and there is no reply.
#[test]
fn a_command_fails_if_it_asks_for_too_much() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let mut run = |command: &str, limit: usize| {
        c.runtime.set_output_buffer_limit(limit as u64);
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        run_on(&c, &mut s, &mut st, UnixMillis(1_000), &words)
    };
    let value = "x".repeat(95);
    for command in ["SADD s", "HSET h f", "ZADD z 1.25"] {
        let added = run(&format!("{command} {value}"), 0);
        assert_eq!(added, Value::Integer(1));
    }
    for command in [
        "SRANDMEMBER s -3",
        "HRANDFIELD h -3",
        "HRANDFIELD h -3 WITHVALUES",
        "ZRANDMEMBER z -3",
        "ZRANDMEMBER z -3 WITHSCORES",
        "COMMAND INFO get config|get get",
        "MGET none none none",
        "HMGET h f none f",
    ] {
        let all = run(command, 0);
        // The parts, without `*3` (or `*6`) and the end of its line.
        let length = encode_to_vec(&all, ProtoVersion::Resp2).len() - 4;
        assert_eq!(run(command, length), all, "{command}");
        let too_long = Value::error(ErrorReply::reply_too_long(length as u64 - 1));
        assert_eq!(run(command, length - 1), too_long, "{command}");
    }
    // This gets everything that there is at most.
    let one = Value::Array(Some(vec![bulk(value.as_bytes())]));
    assert_eq!(run("SRANDMEMBER s 1000", 1), one);
}

#[test]
fn a_command_is_described_in_the_protocol_of_the_client() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    for (proto, flags) in [
        (ProtoVersion::Resp2, "*2\r\n+readonly\r\n+fast\r\n"),
        (ProtoVersion::Resp3, "~2\r\n+readonly\r\n+fast\r\n"),
    ] {
        s.proto = proto;
        let command: [&[u8]; 3] = [b"COMMAND", b"INFO", b"get"];
        let reply = run_on(&c, &mut s, &mut st, UnixMillis(0), &command);
        let reply = String::from_utf8(encode_to_vec(&reply, proto)).unwrap();
        assert!(reply.contains(flags), "{reply}");
    }
}

#[test]
fn discard_drops_the_queue_and_exits_multi() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]),
        Value::simple("QUEUED")
    );
    // DISCARD -> +OK, queue dropped, not in MULTI, nothing applied.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"DISCARD"]), Value::ok());
    assert!(!s.in_multi);
    assert!(s.queued.is_empty());
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
}

#[test]
fn exec_and_discard_without_multi_are_errors() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-ERR EXEC without MULTI"
    );
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"DISCARD"])),
        "-ERR DISCARD without MULTI"
    );
}

#[test]
fn nested_multi_is_an_error_and_leaves_the_queue_intact() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(s.queued.len(), 1);
    // A nested MULTI errors and does NOT touch the queue or the transaction state.
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"MULTI"])),
        "-ERR MULTI calls can not be nested"
    );
    assert!(s.in_multi);
    assert_eq!(
        s.queued.len(),
        1,
        "the queue is intact after a nested MULTI"
    );
}

#[test]
fn queue_time_arity_error_dirties_and_exec_aborts() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    // A valid queued write first.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]),
        Value::simple("QUEUED")
    );
    // GET with no key: a queue-time ARITY error reported NOW, and the txn dirtied.
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"GET"])),
        "-ERR wrong number of arguments for 'get' command"
    );
    assert!(s.dirty_exec);
    // EXEC -> EXECABORT, nothing applied (k absent), transaction cleared.
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-EXECABORT Transaction discarded because of previous errors."
    );
    assert!(!s.in_multi);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
}

#[test]
fn queue_time_unknown_command_dirties_and_exec_aborts() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    // An unknown command inside MULTI: the unknown-command error NOW + dirty.
    match run_on(&c, &mut s, &mut st, t, &[b"FROBNICATE", b"a"]) {
        Value::Error(e) => assert!(
            e.line().starts_with("-ERR unknown command 'FROBNICATE'"),
            "{}",
            e.line()
        ),
        other => panic!("expected unknown-command error, got {other:?}"),
    }
    assert!(s.dirty_exec);
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-EXECABORT Transaction discarded because of previous errors."
    );
    assert!(!s.in_multi);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
}

#[test]
fn an_exec_with_arguments_ends_the_transaction() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]);
    run_on(&c, &mut s, &mut st, t, &[b"MULTI"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    let wrong = "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' \
                 command";
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC", b"x"])),
        wrong
    );
    assert!(!s.in_multi && s.queued.is_empty() && s.watch.is_empty());
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), Value::Null);
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-ERR EXEC without MULTI"
    );
}

#[test]
fn a_queued_command_does_not_keep_the_rest_of_the_input_alive() {
    let input = bytes::Bytes::from(vec![b'x'; 1 << 20]);
    let mut s = state(&ctx(None));
    s.enter_multi();
    let command = Request {
        args: vec![input.slice(..3), input.slice(5..5), input.slice(10..20)],
    };
    s.queue(&command, 0).unwrap();
    assert_eq!(s.queued, [command]);
    assert!(input.is_unique());
}

#[test]
fn wrong_arity_multi_inside_multi_dirties_and_next_exec_aborts() {
    // Same as the EXEC case but with a wrong-arity MULTI: it dirties the open txn (a
    // bad-arity control verb is rejected before the nested-MULTI check), so the later
    // clean EXEC aborts. (MULTI; MULTI x; EXEC -> +OK, arity error, EXECABORT.)
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"MULTI", b"x"])),
        "-ERR wrong number of arguments for 'multi' command"
    );
    assert!(s.in_multi, "the wrong-arity MULTI does NOT exit the txn");
    assert!(s.dirty_exec, "the wrong-arity MULTI dirties the txn");
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-EXECABORT Transaction discarded because of previous errors."
    );
    assert!(!s.in_multi);
}

#[test]
fn wrong_arity_discard_inside_multi_dirties_and_next_exec_aborts() {
    // Same with a wrong-arity DISCARD: it dirties the open txn (the arity failure is
    // before the queue block) and does NOT discard it; the later clean EXEC aborts.
    // (MULTI; DISCARD x; EXEC -> +OK, arity error, EXECABORT.)
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"DISCARD", b"x"])),
        "-ERR wrong number of arguments for 'discard' command"
    );
    assert!(s.in_multi, "the wrong-arity DISCARD does NOT exit the txn");
    assert!(s.dirty_exec, "the wrong-arity DISCARD dirties the txn");
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-EXECABORT Transaction discarded because of previous errors."
    );
    assert!(!s.in_multi);
}

#[test]
fn wrong_arity_control_verb_outside_multi_is_a_plain_error() {
    // When NOT in a transaction, a wrong-arity control verb is just its arity error
    // (nothing to dirty): a later clean EXEC is EXEC-without-MULTI (NOT EXECABORT),
    // confirming nothing was left dirty.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"DISCARD", b"x"])),
        "-ERR wrong number of arguments for 'discard' command"
    );
    assert!(!s.dirty_exec);
    // A clean EXEC now: EXEC-without-MULTI, not EXECABORT.
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-ERR EXEC without MULTI"
    );
}

#[test]
fn exec_does_not_roll_back_on_a_runtime_error() {
    // No rollback (TRANSACTIONS.md): a per-command runtime error at EXEC time becomes
    // an Error ELEMENT in the array; the batch continues and later writes apply.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // A string value that INCR cannot parse.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"sv", b"hello"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"sv"]); // will fail at run time
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"s2", b"ok"]); // must still apply
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => {
            assert_eq!(items.len(), 2);
            match &items[0] {
                Value::Error(e) => {
                    assert_eq!(e.line(), "-ERR value is not an integer or out of range");
                }
                other => panic!("element 0 should be the INCR error, got {other:?}"),
            }
            assert_eq!(items[1], Value::ok());
        }
        other => panic!("EXEC -> {other:?}"),
    }
    // No rollback: s2 was set despite the earlier error element.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"s2"]),
        bulk(b"ok")
    );
}

#[test]
fn reset_mid_multi_clears_the_transaction() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    // RESET inside MULTI clears the transaction (it is in the queue-gate exclusion
    // set, so it runs immediately and resets the connection).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RESET"]),
        Value::SimpleString("RESET".to_owned())
    );
    assert!(!s.in_multi);
    assert!(s.queued.is_empty());
    // A subsequent EXEC is now "without MULTI".
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"EXEC"])),
        "-ERR EXEC without MULTI"
    );
}

#[test]
fn exec_asks_for_memory_once_for_the_whole_transaction() {
    // As in Redis: whether the node is over its limit matters when EXEC arrives, and then for the
    // whole transaction. None of it runs, or all of it does.
    let c = ctx_with_budget(50);
    let mut s = state(&c);
    let mut st = store_with(c.databases, Policy::NoEviction);
    let t = UnixMillis(0);
    let big = vec![b'v'; 100];
    let mut exec = |commands: &[&[&[u8]]]| {
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"watched"]);
        assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
        for command in commands {
            let queued = run_on(&c, &mut s, &mut st, t, command);
            assert_eq!(queued, Value::simple("QUEUED"));
        }
        let reply = run_on(&c, &mut s, &mut st, t, &[b"EXEC"]);
        assert!(!s.in_multi && s.queued.is_empty() && s.watch.is_empty());
        reply
    };
    // There is nothing yet, so this is let in, and the first write alone goes over the limit.
    let both = exec(&[&[b"SET", b"k1", &big], &[b"SET", b"k2", &big]]);
    assert_eq!(both, Value::Array(Some(vec![Value::ok(), Value::ok()])));
    let refused = exec(&[&[b"DEL", b"k1"], &[b"SET", b"k3", &big]]);
    assert_eq!(
        err_of(refused),
        "-EXECABORT Transaction discarded because of: OOM command not allowed when used memory > 'maxmemory'."
    );
    // Without a command that adds data, it is not refused. The DEL of the last one did not run.
    let frees = exec(&[&[b"EXISTS", b"k3"], &[b"DEL", b"k1"]]);
    let replies = vec![Value::Integer(0), Value::Integer(1)];
    assert_eq!(frees, Value::Array(Some(replies)));
}

#[test]
fn control_commands_are_not_queued_inside_multi() {
    // MULTI/EXEC/DISCARD/RESET/QUIT are NOT staged: they act on the connection even
    // while in a transaction. Here QUIT inside MULTI closes (and is not queued).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(s.queued.len(), 1);
    // QUIT runs immediately (sets should_close), not queued.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"QUIT"]), Value::ok());
    assert!(s.should_close);
    assert_eq!(s.queued.len(), 1, "QUIT was not queued");
}

// -- WATCH/UNWATCH optimistic-lock dirty-CAS (TRANSACTIONS.md). These drive
// dispatch over a PERSISTENT store via run_on; the cross-connection tests drive two
// ConnStates against the SAME store (the per-key version slots are shared on the one
// accept shard, single-shard-per-connection). --

#[test]
fn cas_abort_same_connection_modifies_then_exec_is_null() {
    // WATCH k; SET k v (same connection, before MULTI); MULTI; INCR k; EXEC -> Null;
    // nothing applied (the optimistic lock saw k change between WATCH and EXEC).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    // Modify the watched key (a plain SET runs now, it is not in MULTI).
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"2"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]),
        Value::simple("QUEUED")
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXEC"]),
        Value::Array(None),
        "a dirtied watch makes EXEC return the null array"
    );
    assert!(!s.in_multi);
    assert!(s.watch.is_empty(), "EXEC cleared the watch set");
    // The INCR did NOT apply: k is still "2" (from the modification), not 3.
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"2"));
}

#[test]
fn cas_pass_unmodified_then_exec_runs() {
    // WATCH k; (no modification); MULTI; INCR k; EXEC -> runs; k incremented.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]);
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0], Value::Integer(2));
        }
        other => panic!("EXEC -> {other:?}"),
    }
    assert!(s.watch.is_empty(), "EXEC cleared the watch set");
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"2"));
}

#[test]
fn cas_abort_cross_connection() {
    // conn1 WATCH k; conn2 SET k v (on the SAME store); conn1 MULTI; INCR k; EXEC ->
    // Null. Two connections, one shared accept shard (single-shard-per-connection).
    let c = ctx(None);
    let mut s1 = state(&c);
    let mut s2 = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s1, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s1, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    // conn2 modifies the watched key.
    let _ = run_on(&c, &mut s2, &mut st, t, &[b"SET", b"k", b"99"]);
    assert_eq!(run_on(&c, &mut s1, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s1, &mut st, t, &[b"INCR", b"k"]);
    assert_eq!(
        run_on(&c, &mut s1, &mut st, t, &[b"EXEC"]),
        Value::Array(None),
        "another connection's write on the same shard aborts the watcher's EXEC"
    );
    assert_eq!(
        run_on(&c, &mut s1, &mut st, t, &[b"GET", b"k"]),
        bulk(b"99")
    );
}

#[test]
fn unwatch_cancels_the_watch() {
    // WATCH k; UNWATCH; modify k; MULTI; INCR k; EXEC -> runs (the watch was canceled
    // so the later modification does not abort).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"UNWATCH"]), Value::ok());
    assert!(s.watch.is_empty(), "UNWATCH cleared the watch set");
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"5"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]);
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => assert_eq!(items[0], Value::Integer(6)),
        other => panic!("EXEC -> {other:?}"),
    }
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"6"));
}

#[test]
fn watch_inside_multi_errors_without_dirtying() {
    // MULTI; WATCH k -> the error, txn stays OPEN + CLEAN; a following SET queues; EXEC
    // runs (NOT EXECABORT: WATCH-inside-MULTI does not dirty the batch).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"])),
        "-ERR WATCH inside MULTI is not allowed"
    );
    // The txn is intact: still in MULTI, NOT dirty, watch set empty (WATCH did not run).
    assert!(s.in_multi);
    assert!(!s.dirty_exec, "WATCH inside MULTI does not dirty the batch");
    assert!(s.watch.is_empty());
    // A following command still queues, and EXEC runs cleanly.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"7"]),
        Value::simple("QUEUED")
    );
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0], Value::ok());
        }
        other => panic!("EXEC after WATCH-inside-MULTI -> {other:?}"),
    }
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]), bulk(b"7"));
}

#[test]
fn unwatch_inside_multi_queues_and_runs_at_exec() {
    // UNWATCH inside MULTI is a NORMAL command: it QUEUES (+QUEUED) and runs at EXEC
    // (as a +OK element). It is NOT control-flow (unlike WATCH).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"UNWATCH"]),
        Value::simple("QUEUED"),
        "UNWATCH queues inside MULTI"
    );
    assert_eq!(s.queued.len(), 1);
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0], Value::ok(), "the queued UNWATCH ran as +OK");
        }
        other => panic!("EXEC -> {other:?}"),
    }
}

#[test]
fn a_write_of_the_same_value_dirties_the_watch_through_dispatch() {
    // HSET h f v; WATCH h; HSET h f v (the value it has); MULTI; INCR x; EXEC -> Null. But
    // SADD of a member that is there already writes nothing, so EXEC runs. (What each command
    // does is in `keyspace_event_tests.rs`.)
    let c = ctx(None);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let written: [(&[&[u8]], Value); 2] = [
        (&[b"HSET", b"h", b"f", b"v"], Value::Array(None)),
        (
            &[b"SADD", b"s", b"a"],
            Value::Array(Some(vec![Value::Integer(1)])),
        ),
    ];
    for (write, answer) in written {
        let mut s = state(&c);
        let _ = run_on(&c, &mut s, &mut st, t, write);
        assert_eq!(
            run_on(&c, &mut s, &mut st, t, &[b"WATCH", write[1]]),
            Value::ok()
        );
        assert_eq!(run_on(&c, &mut s, &mut st, t, write), Value::Integer(0));
        assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
        let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"x"]);
        assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"EXEC"]), answer);
    }
}

#[test]
fn watched_key_expiry_dirties_through_dispatch() {
    // SET k v EX (a short TTL via PEXPIRE); WATCH k; advance `now` past the deadline so
    // the lazy reap fires inside the EXEC CAS check; MULTI; INCR k; EXEC -> Null.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t0 = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t0, &[b"SET", b"k", b"1"]);
    // Set a deadline at t=10 (PEXPIRE 10 against now=0).
    let _ = run_on(&c, &mut s, &mut st, t0, &[b"PEXPIRE", b"k", b"10"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t0, &[b"WATCH", b"k"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t0, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t0, &[b"INCR", b"k"]);
    // EXEC at t=100 (past the deadline): the watched key has expired -> Null.
    let t_late = UnixMillis(100);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t_late, &[b"EXEC"]),
        Value::Array(None),
        "an expiry of the watched key aborts EXEC"
    );
}

#[test]
fn already_absent_watch_stays_clean_through_dispatch() {
    // WATCH missing; (stays missing); MULTI; SET other v; EXEC -> runs.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"missing"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"other", b"v"]);
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => assert_eq!(items[0], Value::ok()),
        other => panic!("EXEC -> {other:?}"),
    }
}

#[test]
fn watched_absent_then_created_aborts_through_dispatch() {
    // WATCH missing; SET missing v; MULTI; INCR x; EXEC -> Null.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"missing"]),
        Value::ok()
    );
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"missing", b"v"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"x"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXEC"]),
        Value::Array(None)
    );
}

#[test]
fn flushdb_dirties_a_watch_through_dispatch() {
    // SET k v; WATCH k; FLUSHDB; MULTI; SET k 2; EXEC -> Null.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    let _ = run_on(&c, &mut s, &mut st, t, &[b"FLUSHDB"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"2"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXEC"]),
        Value::Array(None)
    );
}

#[test]
fn discard_clears_the_watch_set() {
    // WATCH k; MULTI; DISCARD -> the watch set is cleared (a later modification +
    // MULTI/EXEC runs, the watch was dropped by DISCARD).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"DISCARD"]), Value::ok());
    assert!(s.watch.is_empty(), "DISCARD cleared the watch set");
    // The watch is gone: a modification then MULTI/EXEC runs.
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"9"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]);
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => assert_eq!(items[0], Value::Integer(10)),
        other => panic!("EXEC -> {other:?}"),
    }
}

#[test]
fn reset_clears_the_watch_set() {
    // WATCH k; RESET -> the watch set is cleared (and the store deregistered, so a
    // later modification + MULTI/EXEC runs).
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"k"]),
        Value::ok()
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"RESET"]),
        Value::SimpleString("RESET".to_owned())
    );
    assert!(s.watch.is_empty(), "RESET cleared the watch set");
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"4"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"k"]);
    match run_on(&c, &mut s, &mut st, t, &[b"EXEC"]) {
        Value::Array(Some(items)) => assert_eq!(items[0], Value::Integer(5)),
        other => panic!("EXEC -> {other:?}"),
    }
}

#[test]
fn watch_arity_and_multi_key() {
    // WATCH with no key -> arity error; WATCH of several keys, any one dirtied aborts.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"WATCH"])),
        "-ERR wrong number of arguments for 'watch' command"
    );
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"a", b"1"]);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"1"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"WATCH", b"a", b"b"]),
        Value::ok()
    );
    assert_eq!(s.watch.len(), 2, "both keys snapshotted");
    // Modify the SECOND watched key only -> EXEC still aborts.
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"b", b"2"]);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"MULTI"]), Value::ok());
    let _ = run_on(&c, &mut s, &mut st, t, &[b"INCR", b"a"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXEC"]),
        Value::Array(None)
    );
}

/// As in Redis, it makes no difference how often a client names a key: its first look at it counts.
#[test]
fn a_key_is_watched_once() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let mut ask = |command: &str| {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let reply = run_on(&c, &mut s, &mut st, UnixMillis(0), &words);
        assert_eq!(s.watch.len(), st.watched_count(), "{command}");
        (reply, s.watch.len())
    };
    for (command, watched) in [
        ("WATCH a", 1),
        ("WATCH a", 1),
        ("WATCH b a b", 2),
        ("WATCH 1 2 3 4 5 a 6 7 8 9 9", 11),
        // This is another key of the same name.
        ("SELECT 1", 11),
        ("WATCH a a", 12),
        ("SELECT 0", 12),
        ("WATCH a", 12),
        ("UNWATCH", 0),
        ("WATCH a", 1),
        ("SET a 1", 1),
        ("WATCH a", 1),
        ("MULTI", 1),
    ] {
        assert_eq!(ask(command), (Value::ok(), watched), "{command}");
    }
    assert_eq!(ask("EXEC"), (Value::Array(None), 0));
}

// -- SHUTDOWN [NOSAVE|SAVE] [NOW] grammar (#139, SHUTDOWN.md). The serve layer drives the actual stop;
// these cover the SHARED modifier parser + the never-intercepted dispatch fallback. --

#[test]
fn shutdown_says_whether_to_save_and_whether_to_wait_for_a_replica() {
    use ShutdownMode::{Default, NoSave, Save};
    let parse = |line: &str| {
        let words: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
        parse_shutdown(&req(&words)).map_err(|error| error.line())
    };
    for (line, mode, is_now) in [
        // Whether there is a `data_dir` decides.
        ("SHUTDOWN", Default, false),
        ("SHUTDOWN SAVE", Save, false),
        ("SHUTDOWN save", Save, false),
        ("SHUTDOWN NoSave", NoSave, false),
        ("SHUTDOWN NOW", Default, true),
        ("SHUTDOWN NOSAVE now", NoSave, true),
        ("SHUTDOWN now SAVE", Save, true),
        ("SHUTDOWN SAVE SAVE", Save, false),
    ] {
        assert_eq!(parse(line), Ok(Shutdown { mode, is_now }), "{line}");
    }
    for line in [
        "SHUTDOWN FORCE",
        "SHUTDOWN ABORT",
        "SHUTDOWN SAVE NOSAVE",
        "SHUTDOWN NOSAVE NOW SAVE",
        "SHUTDOWN ",
    ] {
        assert_eq!(parse(line), Err("-ERR syntax error".to_owned()), "{line}");
    }
}

#[test]
fn shutdown_fallback_validates_grammar_without_exiting() {
    // The never-intercepted fallback (e.g. a SHUTDOWN reaching dispatch directly) does NOT exit
    // the process (the serve layer owns the exit); it replies +OK on a valid form and a syntax
    // error on a bad modifier. The dispatch arm routes here, so run the real dispatch.
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"SHUTDOWN"]), Value::ok());
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SHUTDOWN", b"NOSAVE"]),
        Value::ok()
    );
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"SHUTDOWN", b"BOGUS"])),
        "-ERR syntax error"
    );
}

// ===================================================================================
// Drop-in compatibility commands: GETRANGE/SUBSTR/SETRANGE/GETDEL/MSETNX, LMPOP/ZMPOP,
// SORT/SORT_RO. Each exercises happy path + the edge cases (negative indices, empty/
// missing key, WRONGTYPE, arity, COUNT, all-or-nothing, numeric vs ALPHA, STORE).
// ===================================================================================

#[test]
fn getrange_signed_range_and_edges() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"Hello World"]);
    // A basic in-bounds range.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETRANGE", b"k", b"0", b"4"]),
        bulk(b"Hello")
    );
    // Negative indices count from the end.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETRANGE", b"k", b"-5", b"-1"]),
        bulk(b"World")
    );
    // The whole string.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETRANGE", b"k", b"0", b"-1"]),
        bulk(b"Hello World")
    );
    // An out-of-range end is clamped.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETRANGE", b"k", b"0", b"1000"]),
        bulk(b"Hello World")
    );
    // start > end -> the empty bulk.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETRANGE", b"k", b"5", b"2"]),
        bulk(b"")
    );
    // A MISSING key -> the empty bulk (NOT nil).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"GETRANGE", b"missing", b"0", b"-1"]
        ),
        bulk(b"")
    );
    // SUBSTR is byte-identical.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SUBSTR", b"k", b"0", b"4"]),
        bulk(b"Hello")
    );
    // Arity + non-integer + WRONGTYPE.
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"GETRANGE", b"k", b"0"])),
        "-ERR wrong number of arguments for 'getrange' command"
    );
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"GETRANGE", b"k", b"x", b"1"]
        ))
        .contains("not an integer")
    );
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"a"]);
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"GETRANGE", b"lst", b"0", b"1"]
        ))
        .contains("WRONGTYPE")
    );
}

#[test]
fn setrange_overwrite_zero_pad_and_edges() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // Overwrite in place: "Hello World" with "Redis" at offset 6 -> "Hello Redis", len 11.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"Hello World"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SETRANGE", b"k", b"6", b"Redis"]),
        iv(11)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"k"]),
        bulk(b"Hello Redis")
    );
    // Zero-pad-extend on a missing key: offset 5, "x" -> 5 NUL bytes + "x", len 6.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SETRANGE", b"pad", b"5", b"x"]),
        iv(6)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GET", b"pad"]),
        bulk(b"\x00\x00\x00\x00\x00x")
    );
    // An EMPTY value is a no-op returning the current length; it does NOT create a key.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SETRANGE", b"empty", b"0", b""]),
        iv(0)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"empty"]),
        iv(0)
    );
    // A negative offset is the out-of-range error.
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SETRANGE", b"k", b"-1", b"x"]
        ))
        .contains("offset is out of range")
    );
    // WRONGTYPE.
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"a"]);
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SETRANGE", b"lst", b"0", b"x"]
        ))
        .contains("WRONGTYPE")
    );
}

#[test]
fn getdel_gets_then_deletes() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"k", b"v"]);
    // GETDEL returns the value AND removes the key.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETDEL", b"k"]),
        bulk(b"v")
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"k"]), iv(0));
    // A second GETDEL on the now-missing key -> nil.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"GETDEL", b"k"]),
        Value::Null
    );
    // WRONGTYPE leaves the key intact (no delete).
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"lst", b"a"]);
    assert!(err_of(run_on(&c, &mut s, &mut st, t, &[b"GETDEL", b"lst"])).contains("WRONGTYPE"));
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"lst"]), iv(1));
}

#[test]
fn msetnx_all_or_nothing() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // All absent -> set them all, reply 1.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"MSETNX", b"a", b"1", b"b", b"2"]),
        iv(1)
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"a"]), bulk(b"1"));
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"b"]), bulk(b"2"));
    // ONE already exists (a) -> NOTHING is written, reply 0 (c stays absent).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"MSETNX", b"c", b"3", b"a", b"X"]),
        iv(0)
    );
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"EXISTS", b"c"]), iv(0));
    assert_eq!(run_on(&c, &mut s, &mut st, t, &[b"GET", b"a"]), bulk(b"1"));
    // An odd arg count is the wrong-arity error.
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"MSETNX", b"x", b"1", b"y"]
        ))
        .contains("wrong number of arguments")
    );
}

#[test]
fn lmpop_first_non_empty_and_count() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // l2 = [a, b, c]; l1 missing. LMPOP picks the FIRST non-empty (l2), LEFT pops 'a'.
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"l2", b"a", b"b", b"c"]);
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMPOP", b"2", b"l1", b"l2", b"LEFT"]
        ),
        Value::Array(Some(vec![bulk(b"l2"), arr(&[b"a"])]))
    );
    // COUNT pops several from the chosen end (RIGHT here: c then b).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMPOP", b"2", b"l1", b"l2", b"RIGHT", b"COUNT", b"2"]
        ),
        Value::Array(Some(vec![bulk(b"l2"), arr(&[b"c", b"b"])]))
    );
    // All keys missing/empty -> the null ARRAY (Redis addReplyNullArray).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMPOP", b"2", b"l1", b"l2", b"LEFT"]
        ),
        Value::Array(None)
    );
    // WRONGTYPE if the first EXISTING key is the wrong type.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"str", b"x"]);
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMPOP", b"1", b"str", b"LEFT"]
        ))
        .contains("WRONGTYPE")
    );
    // numkeys must be positive; a missing direction is a syntax error; arity.
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMPOP", b"0", b"k", b"LEFT"]
        ))
        .contains("numkeys")
    );
    assert_eq!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"LMPOP", b"1", b"k", b"SIDE"]
        )),
        "-ERR syntax error"
    );
    assert!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"LMPOP", b"1"]))
            .contains("wrong number of arguments")
    );
}

#[test]
fn zmpop_min_max_and_count() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // z2 = {a:1, b:2, c:3}. ZMPOP MIN pops the lowest (a, 1).
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"ZADD", b"z2", b"1", b"a", b"2", b"b", b"3", b"c"],
    );
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"ZMPOP", b"2", b"z1", b"z2", b"MIN"]
        ),
        Value::Array(Some(vec![
            bulk(b"z2"),
            Value::Array(Some(vec![Value::Array(Some(vec![
                bulk(b"a"),
                Value::Double(1.0)
            ]))])),
        ]))
    );
    // MAX with COUNT 2 pops the two highest (c,3 then b,2).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"ZMPOP", b"2", b"z1", b"z2", b"MAX", b"COUNT", b"2"]
        ),
        Value::Array(Some(vec![
            bulk(b"z2"),
            Value::Array(Some(vec![
                Value::Array(Some(vec![bulk(b"c"), Value::Double(3.0)])),
                Value::Array(Some(vec![bulk(b"b"), Value::Double(2.0)])),
            ])),
        ]))
    );
    // All empty -> the null ARRAY (Redis addReplyNullArray).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"ZMPOP", b"2", b"z1", b"z2", b"MIN"]
        ),
        Value::Array(None)
    );
    // WRONGTYPE on the first existing non-zset key.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"str", b"x"]);
    assert!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"ZMPOP", b"1", b"str", b"MIN"]
        ))
        .contains("WRONGTYPE")
    );
}

#[test]
fn sort_numeric_alpha_limit_desc() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // A numeric list sorts ascending by default.
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"nums", b"3", b"1", b"2", b"10"],
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"nums"]),
        arr(&[b"1", b"2", b"3", b"10"])
    );
    // DESC reverses.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"nums", b"DESC"]),
        arr(&[b"10", b"3", b"2", b"1"])
    );
    // LIMIT offset count (after sort).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SORT", b"nums", b"LIMIT", b"1", b"2"]
        ),
        arr(&[b"2", b"3"])
    );
    // ALPHA sorts lexicographically (so "10" < "2").
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"nums", b"ALPHA"]),
        arr(&[b"1", b"10", b"2", b"3"])
    );
    // An element that is not a number is an error without ALPHA.
    run_on(&c, &mut s, &mut st, t, &[b"RPUSH", b"words", b"b", b"a"]);
    assert_eq!(
        err_of(run_on(&c, &mut s, &mut st, t, &[b"SORT", b"words"])),
        "-ERR One or more scores can't be converted into double"
    );
    // ALPHA on those words works.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"words", b"ALPHA"]),
        arr(&[b"a", b"b"])
    );
    // SORT of a missing key is an empty array.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"missing"]),
        Value::Array(Some(vec![]))
    );
    // SORT of a string is WRONGTYPE.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"str", b"x"]);
    assert!(err_of(run_on(&c, &mut s, &mut st, t, &[b"SORT", b"str"])).contains("WRONGTYPE"));
}

#[test]
fn sort_sorts_sets_and_zsets() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    // A SET sorts by member value (numeric).
    run_on(&c, &mut s, &mut st, t, &[b"SADD", b"set", b"3", b"1", b"2"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"set"]),
        arr(&[b"1", b"2", b"3"])
    );
    // A ZSET sorts by MEMBER value (the zset's own scores are ignored without BY).
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"ZADD", b"z", b"100", b"3", b"200", b"1", b"300", b"2"],
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"z"]),
        arr(&[b"1", b"2", b"3"])
    );
}

/// What a `SORT` stores does not depend on the order in which a set has its members, even if it is not to sort
/// them.
#[test]
fn the_members_of_a_set_are_stored_in_order() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    for (command, expected) in [
        ("SADD set b c a", "3"),
        ("SORT set BY nosort", "[b c a]"),
        ("SORT set BY nosort STORE list", "3"),
        ("LRANGE list 0 -1", "[a b c]"),
    ] {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let reply = run_on(&c, &mut s, &mut st, UnixMillis(1_000), &words);
        assert_eq!(text(&reply), expected, "{command}");
    }
}

#[test]
fn sort_by_get_and_store() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    run_on(
        &c,
        &mut s,
        &mut st,
        t,
        &[b"RPUSH", b"ids", b"1", b"2", b"3"],
    );
    // BY weight_* with external string keys: weight_1=30, weight_2=10, weight_3=20.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"weight_1", b"30"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"weight_2", b"10"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"weight_3", b"20"]);
    // Sorted by external weight: 2(10), 3(20), 1(30).
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SORT", b"ids", b"BY", b"weight_*"]
        ),
        arr(&[b"2", b"3", b"1"])
    );
    // GET # returns the element; GET data_* dereferences a string key.
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"data_1", b"one"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"data_2", b"two"]);
    run_on(&c, &mut s, &mut st, t, &[b"SET", b"data_3", b"three"]);
    // Sorted by weight (2,3,1), projecting # then data_*: [2, two, 3, three, 1, one].
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[
                b"SORT",
                b"ids",
                b"BY",
                b"weight_*",
                b"GET",
                b"#",
                b"GET",
                b"data_*"
            ]
        ),
        Value::Array(Some(vec![
            bulk(b"2"),
            bulk(b"two"),
            bulk(b"3"),
            bulk(b"three"),
            bulk(b"1"),
            bulk(b"one"),
        ]))
    );
    // BY a hash field: h_1->w etc.
    run_on(&c, &mut s, &mut st, t, &[b"HSET", b"h_1", b"w", b"3"]);
    run_on(&c, &mut s, &mut st, t, &[b"HSET", b"h_2", b"w", b"1"]);
    run_on(&c, &mut s, &mut st, t, &[b"HSET", b"h_3", b"w", b"2"]);
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"ids", b"BY", b"h_*->w"]),
        arr(&[b"2", b"3", b"1"])
    );
    // BY a pattern with NO `*` is the nosort shortcut (preserve source order 1,2,3).
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"SORT", b"ids", b"BY", b"nosort"]),
        arr(&[b"1", b"2", b"3"])
    );
    // STORE writes the result as a LIST and returns the count; SORT_RO has no STORE.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SORT", b"ids", b"BY", b"weight_*", b"STORE", b"dest"]
        ),
        iv(3)
    );
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"LRANGE", b"dest", b"0", b"-1"]),
        arr(&[b"2", b"3", b"1"])
    );
    // SORT_RO rejects STORE as a syntax error.
    assert_eq!(
        err_of(run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SORT_RO", b"ids", b"STORE", b"dest"]
        )),
        "-ERR syntax error"
    );
    // SORT_RO without STORE works like SORT.
    assert_eq!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"SORT_RO", b"ids", b"BY", b"weight_*"]
        ),
        arr(&[b"2", b"3", b"1"])
    );
}

// -- HOTKEYS (#428): the faithful Redis 8.6 hot-key tracking container ----------------------

/// Pull a field's value out of a HOTKEYS GET map reply by name.
fn hk_field<'a>(reply: &'a Value, name: &str) -> &'a Value {
    let Value::Map(pairs) = reply else {
        panic!("HOTKEYS GET must be a Map, got {reply:?}");
    };
    for (k, v) in pairs {
        if *k == Value::bulk_str(name) {
            return v;
        }
    }
    panic!("HOTKEYS GET missing field {name}");
}

#[test]
fn hotkeys_lifecycle_and_get_shape() {
    let c = ctx(None);
    let mut s = state(&c);
    // No session yet: GET is null.
    assert_eq!(run(&c, &mut s, &[b"HOTKEYS", b"GET"]), Value::Null);
    // START with both metrics.
    assert_eq!(
        run(
            &c,
            &mut s,
            &[b"HOTKEYS", b"START", b"METRICS", b"2", b"CPU", b"NET"]
        ),
        Value::ok()
    );
    // Seed the sketch directly (the per-command recording hook lives in the serve layer; here we
    // exercise the COMMAND surface that reads it), mirroring the SLOWLOG test.
    c.hotkeys.record(&[b"hot"], 100, 40, 0);
    c.hotkeys.record(&[b"hot"], 100, 40, 0);
    c.hotkeys.record(&[b"cold"], 1, 1, 0);
    let g = run(&c, &mut s, &[b"HOTKEYS", b"GET"]);
    assert_eq!(*hk_field(&g, "tracking-active"), Value::Integer(1));
    assert_eq!(*hk_field(&g, "sample-ratio"), Value::Integer(1));
    assert_eq!(
        *hk_field(&g, "all-commands-all-slots-us"),
        Value::Integer(201)
    );
    // by-cpu-time-us is a flat [key, val, ...] array with `hot` ranked first (200).
    match hk_field(&g, "by-cpu-time-us") {
        Value::Array(Some(items)) => {
            assert_eq!(items[0], Value::bulk(bytes::Bytes::from_static(b"hot")));
            assert_eq!(items[1], Value::Integer(200));
        }
        other => panic!("by-cpu-time-us must be an array, got {other:?}"),
    }
    // Double START errors.
    assert!(matches!(
        run(
            &c,
            &mut s,
            &[b"HOTKEYS", b"START", b"METRICS", b"1", b"CPU"]
        ),
        Value::Error(_)
    ));
    // RESET while active errors.
    assert!(matches!(
        run(&c, &mut s, &[b"HOTKEYS", b"RESET"]),
        Value::Error(_)
    ));
    // STOP preserves data; GET now reports inactive but keeps the totals.
    assert_eq!(run(&c, &mut s, &[b"HOTKEYS", b"STOP"]), Value::ok());
    let g2 = run(&c, &mut s, &[b"HOTKEYS", b"GET"]);
    assert_eq!(*hk_field(&g2, "tracking-active"), Value::Integer(0));
    assert_eq!(
        *hk_field(&g2, "all-commands-all-slots-us"),
        Value::Integer(201)
    );
    // RESET when stopped -> GET null again.
    assert_eq!(run(&c, &mut s, &[b"HOTKEYS", b"RESET"]), Value::ok());
    assert_eq!(run(&c, &mut s, &[b"HOTKEYS", b"GET"]), Value::Null);
}

#[test]
fn hotkeys_only_selected_metric_appears() {
    let c = ctx(None);
    let mut s = state(&c);
    run(
        &c,
        &mut s,
        &[b"HOTKEYS", b"START", b"METRICS", b"1", b"CPU"],
    );
    let g = run(&c, &mut s, &[b"HOTKEYS", b"GET"]);
    // CPU selected -> its fields present; NET not selected -> its fields absent.
    let present = matches!(g, Value::Map(ref p) if p.iter().any(|(k, _)| *k == Value::bulk_str("by-cpu-time-us")));
    let net_absent = matches!(g, Value::Map(ref p) if !p.iter().any(|(k, _)| *k == Value::bulk_str("by-net-bytes")));
    assert!(present, "by-cpu-time-us present");
    assert!(net_absent, "by-net-bytes absent when NET not selected");
}

#[test]
fn hotkeys_start_validation() {
    let c = ctx(None);
    let mut s = state(&c);
    // Missing METRICS.
    assert!(matches!(
        run(&c, &mut s, &[b"HOTKEYS", b"START"]),
        Value::Error(_)
    ));
    // METRICS count mismatch / no real metric.
    assert!(matches!(
        run(
            &c,
            &mut s,
            &[b"HOTKEYS", b"START", b"METRICS", b"1", b"BOGUS"]
        ),
        Value::Error(_)
    ));
    // SAMPLE 0 is invalid (ratio must be >= 1).
    assert!(matches!(
        run(
            &c,
            &mut s,
            &[
                b"HOTKEYS", b"START", b"METRICS", b"1", b"CPU", b"SAMPLE", b"0"
            ]
        ),
        Value::Error(_)
    ));
    // STOP with no active session errors.
    assert!(matches!(
        run(&c, &mut s, &[b"HOTKEYS", b"STOP"]),
        Value::Error(_)
    ));
    // Unknown subcommand errors.
    assert!(matches!(
        run(&c, &mut s, &[b"HOTKEYS", b"BOGUS"]),
        Value::Error(_)
    ));
}

// -- Operability: SLOWLOG / MEMORY / LATENCY / CLIENT extensions ---------------------

#[test]
fn slowlog_get_len_reset() {
    let c = ctx(None);
    let mut s = state(&c);
    // Seed the ring directly (the per-command timing hook lives in the serve layer; here we
    // exercise the COMMAND surface that reads/resets it).
    c.slowlog.record(
        100,
        50_000,
        &[b"GET".to_vec(), b"k".to_vec()],
        "1.1.1.1:1".into(),
        "app".into(),
    );
    c.slowlog.record(
        200,
        90_000,
        &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()],
        "1.1.1.1:2".into(),
        String::new(),
    );
    // SLOWLOG LEN.
    assert_eq!(run(&c, &mut s, &[b"SLOWLOG", b"LEN"]), Value::Integer(2));
    // SLOWLOG GET: newest first, the 6-element entry shape.
    match run(&c, &mut s, &[b"SLOWLOG", b"GET"]) {
        Value::Array(Some(entries)) => {
            assert_eq!(entries.len(), 2);
            match &entries[0] {
                Value::Array(Some(fields)) => {
                    assert_eq!(fields.len(), 6);
                    assert_eq!(fields[0], Value::Integer(1)); // id (newest)
                    assert_eq!(fields[1], Value::Integer(200)); // unix ts
                    assert_eq!(fields[2], Value::Integer(90_000)); // micros
                    // args = [SET, k, v]
                    match &fields[3] {
                        Value::Array(Some(args)) => assert_eq!(args.len(), 3),
                        other => panic!("expected args array, got {other:?}"),
                    }
                    assert_eq!(fields[4], Value::bulk_str("1.1.1.1:2")); // client addr
                    assert_eq!(fields[5], Value::bulk_str("")); // client name
                }
                other => panic!("expected entry array, got {other:?}"),
            }
        }
        other => panic!("expected SLOWLOG GET array, got {other:?}"),
    }
    // SLOWLOG GET 1 returns only the newest.
    match run(&c, &mut s, &[b"SLOWLOG", b"GET", b"1"]) {
        Value::Array(Some(e)) => assert_eq!(e.len(), 1),
        other => panic!("expected one entry, got {other:?}"),
    }
    // SLOWLOG RESET empties the ring.
    assert_eq!(run(&c, &mut s, &[b"SLOWLOG", b"RESET"]), Value::ok());
    assert_eq!(run(&c, &mut s, &[b"SLOWLOG", b"LEN"]), Value::Integer(0));
    // SLOWLOG HELP is an array.
    assert!(matches!(
        run(&c, &mut s, &[b"SLOWLOG", b"HELP"]),
        Value::Array(Some(_))
    ));
    // Unknown subcommand errors.
    assert!(matches!(
        run(&c, &mut s, &[b"SLOWLOG", b"BOGUS"]),
        Value::Error(_)
    ));
}

#[test]
fn slowlog_threshold_gate_in_the_record_path() {
    // The threshold decision is the SlowLog's: a command at/over the threshold is recorded; a
    // fast one is not; -1 disables. (The per-command HOOK that applies this lives in the serve
    // layer; here we assert the underlying gate the hook relies on.)
    let sl = ironcache_observe::SlowLog::with_config(10_000, 128); // 10ms threshold
    assert!(sl.enabled());
    // A slow command (>= 10ms) appears; a fast one (1ms) does not -- the hook only calls
    // `record` when micros >= threshold, which we mimic here.
    sl.record(1, 20_000, &[b"SLOW".to_vec()], "a".into(), String::new());
    assert_eq!(sl.len(), 1);
    // Disabled threshold: the hook never reads the clock nor calls record.
    let off = ironcache_observe::SlowLog::with_config(-1, 128);
    assert!(!off.enabled());
}

#[test]
fn memory_usage_doctor_stats_help() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let _ = run_on(&c, &mut s, &mut st, t, &[b"SET", b"mykey", b"value123"]);
    // Header, key and value are one allocation of 24 bytes, and the allocator makes that 32.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"MEMORY", b"USAGE", b"mykey"]),
        Value::Integer(32)
    );
    // MEMORY USAGE of a missing key is nil.
    assert_eq!(
        run_on(&c, &mut s, &mut st, t, &[b"MEMORY", b"USAGE", b"nope"]),
        Value::Null
    );
    // SAMPLES option is accepted.
    assert!(matches!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"MEMORY", b"USAGE", b"mykey", b"SAMPLES", b"5"]
        ),
        Value::Integer(_)
    ));
    // A bad option is a syntax error.
    assert!(matches!(
        run_on(
            &c,
            &mut s,
            &mut st,
            t,
            &[b"MEMORY", b"USAGE", b"mykey", b"BOGUS", b"5"]
        ),
        Value::Error(_)
    ));
    // MEMORY DOCTOR is a text for people.
    assert!(matches!(
        run(&c, &mut s, &[b"MEMORY", b"DOCTOR"]),
        Value::VerbatimString { .. }
    ));
    // MEMORY HELP is an array.
    assert!(matches!(
        run(&c, &mut s, &[b"MEMORY", b"HELP"]),
        Value::Array(Some(_))
    ));
}

/// Each figure of `MEMORY STATS` is a number, and what its name says in Redis.
#[test]
fn memory_stats_has_true_figures_only() {
    let stats = |used_memory, used_memory_rss| {
        let memory = || MemoryInfo {
            used_memory,
            used_memory_rss,
        };
        cmd_memory(&memory, &req(&[b"MEMORY", b"STATS"]))
    };
    let of_1000 = stats(1_000, 1_500);
    assert!(matches!(of_1000, Value::Map(_)), "{of_1000:?}");
    assert_eq!(
        text(&of_1000),
        "[total.allocated 1000 allocator.allocated 1000 allocator.resident 1500 \
         fragmentation Double(1.5) fragmentation.bytes 500]"
    );
    // Before the allocator has been asked for the first time, and with less in memory than given out.
    assert!(text(&stats(0, 0)).ends_with("fragmentation Double(0.0) fragmentation.bytes 0]"));
    assert!(text(&stats(4, 2)).ends_with("fragmentation Double(0.5) fragmentation.bytes -2]"));
}

/// What the process takes in memory is read for the commands that show it, also in a transaction. The
/// others do not ask, since that is a call into the allocator.
#[test]
fn only_the_commands_that_show_the_memory_of_the_process_ask_for_it() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let mut env = TestEnv::new(1);
    let mut shard_gen = c.runtime.generation();
    let asked = std::cell::Cell::new(0);
    let memory = || {
        asked.set(asked.get() + 1);
        MemoryInfo {
            used_memory: 123_456,
            used_memory_rss: 234_567,
        }
    };
    for (command, times) in [
        ("SET a 1", 0),
        ("MEMORY USAGE a", 0),
        ("MEMORY HELP", 0),
        ("MEMORY STATS", 1),
        ("MEMORY DOCTOR", 1),
        ("INFO memory", 1),
        ("MULTI", 0),
        ("INFO memory", 0),
        ("GET a", 0),
        ("MEMORY STATS", 0),
        ("EXEC", 2),
    ] {
        asked.set(0);
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let reply = dispatch(
            &c,
            &mut s,
            &mut env,
            &mut st,
            UnixMillis(0),
            &mut shard_gen,
            &CounterSnapshot::default,
            &|| None,
            &memory,
            &mut CounterDeltas::default(),
            &req(&words),
        );
        assert_eq!(asked.get(), times, "{command}");
        let shown = text(&reply).contains("123456");
        assert_eq!(shown, times > 0, "{command}: {reply:?}");
    }
}

/// The shard counts what a collection costs. It must not go through the whole collection for that
/// whenever one element is looked at or changed.
#[test]
fn one_element_takes_as_long_in_a_large_collection_as_in_a_small_one() {
    use ironcache_env::Clock as _;
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let clock = ironcache_env::SystemEnv::new();
    for (key, n) in [(&b"small"[..], 1_000), (b"large", 100_000)] {
        for i in (0..n).step_by(1_000) {
            let members: Vec<Vec<u8>> =
                (i..i + 1_000).map(|m| m.to_string().into_bytes()).collect();
            for (command, pairs) in [(&b"HSET"[..], true), (b"SADD", false), (b"ZADD", true)] {
                let key = [&command[..1], key].concat();
                let mut args: Vec<&[u8]> = vec![command, &key];
                for member in &members {
                    args.push(member);
                    if pairs {
                        args.push(member);
                    }
                }
                run_on(&c, &mut s, &mut st, t, &args);
            }
        }
    }
    for args in [
        &[&b"HGET"[..], b"500"][..],
        &[b"HSET", b"500", b"another value"],
        &[b"SISMEMBER", b"500"],
        &[b"SADD", b"500"],
        &[b"ZSCORE", b"500"],
        &[b"ZADD", b"0.5", b"500"],
    ] {
        // The fastest of some rounds, so that it does not matter what else the machine does.
        let mut fastest = |size: &[u8]| {
            let key = [&args[0][..1], size].concat();
            let args = [&[args[0], &key], &args[1..]].concat();
            let round = |_| {
                let start = clock.now();
                for _ in 0..50 {
                    let reply = run_on(&c, &mut s, &mut st, t, &args);
                    assert!(!matches!(reply, Value::Error(_)), "{reply:?}");
                }
                clock.now().saturating_duration_since(start)
            };
            (0..10).map(round).min().unwrap()
        };
        let (small, large) = (fastest(b"small"), fastest(b"large"));
        assert!(
            large < small * 10,
            "{}: {small:?} with 1,000 elements, {large:?} with 100,000",
            String::from_utf8_lossy(args[0])
        );
    }
}

/// `MEMORY USAGE` returns what the key adds to the count that `maxmemory` limits, whatever its type.
#[test]
fn memory_usage_is_what_the_shard_counts() {
    let c = ctx(None);
    let mut s = state(&c);
    let mut st = test_store(c.databases);
    let t = UnixMillis(0);
    let members: Vec<Vec<u8>> = (0..1_000)
        .map(|i| format!("{i:016}").into_bytes())
        .collect();
    for (command, words) in [
        (&b"SET"[..], 0),
        (b"RPUSH", 1_000),
        (b"SADD", 1_000),
        (b"HSET", 2_000),
        (b"ZADD", 2_000),
    ] {
        let mut args: Vec<&[u8]> = vec![command, b"key"];
        let value = vec![b'v'; 40_000];
        if words == 0 {
            args.push(&value);
        }
        // Pairs of a number and a member, or of a field and a value, where a command takes pairs.
        for i in 0..words {
            args.push(&members[if words == 2_000 { i / 2 } else { i }]);
        }
        let before = st.used_memory();
        run_on(&c, &mut s, &mut st, t, &args);
        let added = st.used_memory() - before;
        let Value::Integer(usage) = run_on(&c, &mut s, &mut st, t, &[b"MEMORY", b"USAGE", b"key"])
        else {
            panic!("no integer");
        };
        let name = String::from_utf8_lossy(command);
        // The table that the key is in belongs to all keys. This one is new.
        assert!(
            (usage as u64..usage as u64 + 3_000).contains(&added),
            "{name}: {usage} bytes, and the count went up by {added}"
        );
        assert!(usage > 16_000, "{name}: {usage} bytes for 16,000 of data");
        run_on(&c, &mut s, &mut st, t, &[b"DEL", b"key"]);
        assert_eq!(st.used_memory(), before, "{name}");
    }
}

#[test]
fn latency_reset_latest_history_doctor() {
    let c = ctx(None);
    let mut s = state(&c);
    // Seed the monitor directly (the per-command sample lives in the serve layer).
    c.latency.record("command", 100, 5);
    c.latency.record("command", 200, 42);
    // LATENCY LATEST: one 4-element [name, ts, latest-ms, max-ms] array.
    match run(&c, &mut s, &[b"LATENCY", b"LATEST"]) {
        Value::Array(Some(events)) => {
            assert_eq!(events.len(), 1);
            match &events[0] {
                Value::Array(Some(f)) => {
                    assert_eq!(f.len(), 4);
                    assert_eq!(f[0], Value::bulk_str("command"));
                    assert_eq!(f[2], Value::Integer(42)); // worst/latest ms
                }
                other => panic!("expected event array, got {other:?}"),
            }
        }
        other => panic!("expected LATEST array, got {other:?}"),
    }
    // LATENCY HISTORY command: 2-element [ts, ms] samples.
    match run(&c, &mut s, &[b"LATENCY", b"HISTORY", b"command"]) {
        Value::Array(Some(samples)) => assert_eq!(samples.len(), 2),
        other => panic!("expected HISTORY array, got {other:?}"),
    }
    // LATENCY DOCTOR and GRAPH are texts for people.
    for command in [
        &[&b"LATENCY"[..], b"DOCTOR"][..],
        &[b"LATENCY", b"GRAPH", b"command"],
    ] {
        let reply = run(&c, &mut s, command);
        assert!(matches!(reply, Value::VerbatimString { .. }), "{reply:?}");
    }
    // LATENCY RESET command returns the count reset (1).
    assert_eq!(
        run(&c, &mut s, &[b"LATENCY", b"RESET", b"command"]),
        Value::Integer(1)
    );
    // After reset LATEST is empty.
    assert_eq!(
        run(&c, &mut s, &[b"LATENCY", b"LATEST"]),
        Value::Array(Some(vec![]))
    );
    // HELP is an array; unknown sub errors.
    assert!(matches!(
        run(&c, &mut s, &[b"LATENCY", b"HELP"]),
        Value::Array(Some(_))
    ));
    assert!(matches!(
        run(&c, &mut s, &[b"LATENCY", b"BOGUS"]),
        Value::Error(_)
    ));
}

#[test]
fn info_completeness_has_new_fields_and_sections() {
    let mut c = ctx_full(None, 1024, "allkeys-lru");
    c.cpu_time = || ironcache_observe::CpuTime {
        user: std::time::Duration::from_micros(3_000_450),
        system: std::time::Duration::from_micros(12),
    };
    let mut s = state(&c);
    let body = info_text(&c, &mut s, &[]);
    for field in [
        // In the section on clients.
        "maxclients:",
        "blocked_clients:",
        // The statistics.
        "instantaneous_ops_per_sec:",
        "rejected_connections:",
        "total_commands_processed:",
        // The memory.
        "maxmemory:",
        "mem_fragmentation_ratio:",
        // The processor.
        "# CPU\r\nused_cpu_sys:0.000012\r\nused_cpu_user:3.000450\r\n",
    ] {
        assert!(body.contains(field), "{field}");
    }
}

/// #549: under driven load INFO reports a NONZERO `instantaneous_ops_per_sec` that tracks the
/// rate. With the always-present metrics registry (the binary path), the ops/sec sampler is fed
/// the node-wide command total against the Env WALL clock on each INFO read; two reads a second
/// apart across 1000 driven commands report ~1000 ops/sec (0 before the second sample lands).
#[test]
fn info_instantaneous_ops_per_sec_tracks_driven_load() {
    let mut c = ctx(None);
    let reg = ironcache_observe::MetricsRegistry::new(1);
    c.metrics_registry = Some(reg.clone());
    let store = test_store(c.databases);
    let mut env = TestEnv::new(1);
    let rollup = || reg.aggregate();
    let rollup_fn: RollupFn<'_> = &rollup;
    let keyspace = || None;
    let keyspace_fn: KeyspaceFn<'_> = &keyspace;
    let info_req = req(&[b"INFO", b"stats"]);
    let body_of = |reply: Value| text(&reply);
    // First read at t=0 with 0 commands: seeds the sampler, so the rate is still 0.
    let first = body_of(cmd_info(
        &c,
        &env,
        &store,
        rollup_fn,
        keyspace_fn,
        &MemoryInfo::default,
        &info_req,
    ));
    assert!(
        first.contains("instantaneous_ops_per_sec:0\r\n"),
        "the seeding read reports 0: {first}"
    );
    // Drive 1000 commands into the node-wide total and advance the Env wall clock by 1s.
    let sc = ironcache_observe::ShardCounters::with_cell(reg.shard_cell(0));
    for _ in 0..1000 {
        sc.on_command();
    }
    env.advance(core::time::Duration::from_millis(1000));
    // Second read: 1000 commands over 1s -> a NONZERO ops/sec tracking the driven rate.
    let second = body_of(cmd_info(
        &c,
        &env,
        &store,
        rollup_fn,
        keyspace_fn,
        &MemoryInfo::default,
        &info_req,
    ));
    assert!(
        second.contains("instantaneous_ops_per_sec:1000\r\n"),
        "1000 commands / 1s -> 1000 ops/sec: {second}"
    );
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Durable on-disk persistence acceptance tests (#58): boot the REAL multi-shard `run_server`
//! with a `data_dir`, drive `SAVE` / `BGSAVE` / `LASTSAVE` over real sockets, RESTART on the same
//! `data_dir`, and assert the keyspace (values + TTLs) is reconstructed from disk.
//!
//! These exercise the WHOLE persistence path end to end: the serve-router interception ->
//! cross-shard `__ICSAVE` fan-out (each shard dumps its own partition via the forkless
//! `snapshot_chunk`) -> the atomic manifest commit -> load-on-boot in each shard's drain loop.

use ironcache::client::Server;
use ironcache::metrics_http::ReadyState;
use ironcache::serve::{run_server, run_server_observed};
use ironcache::test_support::{
    run_persist_server_for_test, run_persist_server_with_auth_for_test,
    run_persist_server_with_deltas_for_test, run_server_for_test,
};
use ironcache::upgrade::save::{LoopbackSaver, SaveError, SaveOutcome, SaveTarget, Saver};
use ironcache::upgrade::stop::Stop;
use ironcache_config::Config;
use ironcache_runtime::test_ports::free_port;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// A throwaway temp directory unique to the test + process for the snapshot files.
fn temp_data_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("ic-persist-it-{tag}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Connect with a few short retries (the shards bind asynchronously after `run_server`).
async fn connect_retry(port: u16) -> TcpStream {
    for _ in 0..100 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
            let _ = s.set_nodelay(true);
            return s;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server never came up on port {port}");
}

/// Read exactly `expect.len()` bytes and assert they match.
async fn expect_reply(client: &mut TcpStream, expect: &[u8]) {
    let mut buf = vec![0u8; expect.len()];
    client.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, expect, "got {:?}", String::from_utf8_lossy(&buf));
}

/// `SET key val` -> expect `+OK`.
async fn set(client: &mut TcpStream, key: &str, val: &str) {
    let frame = format!(
        "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
        key.len(),
        key,
        val.len(),
        val
    );
    client.write_all(frame.as_bytes()).await.unwrap();
    expect_reply(client, b"+OK\r\n").await;
}

/// `GET key` -> the raw reply bytes (small replies fit one read).
async fn get_raw(client: &mut TcpStream, key: &str) -> Vec<u8> {
    let frame = format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", key.len(), key);
    client.write_all(frame.as_bytes()).await.unwrap();
    read_one(client).await
}

/// Send a bare arity-1 command (SAVE / LASTSAVE / BGSAVE / DBSIZE) and return its raw reply.
async fn cmd1(client: &mut TcpStream, name: &str) -> Vec<u8> {
    let frame = format!("*1\r\n${}\r\n{}\r\n", name.len(), name);
    client.write_all(frame.as_bytes()).await.unwrap();
    read_one(client).await
}

/// Encode + send an arbitrary command (each arg a bulk string) and return its raw reply.
async fn cmd(client: &mut TcpStream, args: &[&str]) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    client.write_all(frame.as_bytes()).await.unwrap();
    read_one(client).await
}

/// Read one reply (one socket read; the replies here are small and arrive in one segment).
async fn read_one(client: &mut TcpStream) -> Vec<u8> {
    let mut buf = [0u8; 512];
    let n = client.read(&mut buf).await.unwrap();
    buf[..n].to_vec()
}

/// Send a command and read a COMPLETE single-line reply (`+...`/`-...`/`:...`), reading until the
/// terminating CRLF so a long error line that arrives across multiple TCP segments is fully read
/// (the fixed-size `read_one` could otherwise return a partial line and desync the stream).
async fn cmd_line(client: &mut TcpStream, args: &[&str]) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    client.write_all(frame.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    loop {
        let mut b = [0u8; 256];
        let n = client.read(&mut b).await.unwrap();
        if n == 0 {
            break;
        }
        out.extend_from_slice(&b[..n]);
        if out.ends_with(b"\r\n") {
            break;
        }
    }
    out
}

/// Send all `commands` in one go and return the replies.
async fn all_at_once(client: &mut TcpStream, commands: &[&[&str]]) -> String {
    use std::fmt::Write as _;
    let mut frames = String::new();
    // Long replies can come in several parts. That of PING is the end.
    for args in commands.iter().chain(&[&["PING"][..]]) {
        write!(frames, "*{}\r\n", args.len()).unwrap();
        for arg in *args {
            write!(frames, "${}\r\n{arg}\r\n", arg.len()).unwrap();
        }
    }
    client.write_all(frames.as_bytes()).await.unwrap();
    let mut replies = String::new();
    while !replies.ends_with("+PONG\r\n") {
        let part = read_one(client).await;
        assert!(!part.is_empty(), "closed after {replies}");
        replies.push_str(std::str::from_utf8(&part).unwrap());
    }
    replies
}

/// A field of `INFO persistence`.
async fn info_field(client: &mut TcpStream, name: &str) -> String {
    let info = all_at_once(client, &[&["INFO", "persistence"]]).await;
    let mut lines = info.lines();
    let value = lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(':'));
    value
        .unwrap_or_else(|| panic!("no {name} in {info}"))
        .to_owned()
}

/// Wait until the field `name` of `INFO persistence` is 0.
async fn until_zero(client: &mut TcpStream, name: &str) {
    for tries in 0.. {
        if info_field(client, name).await == "0" {
            return;
        }
        assert!(tries < 500, "{name} stays above 0");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The expected bulk-string reply for `val`.
fn bulk(val: &str) -> Vec<u8> {
    format!("${}\r\n{}\r\n", val.len(), val).into_bytes()
}

/// `SET key val EX secs` -> expect `+OK` (a key with a TTL).
async fn set_ex(client: &mut TcpStream, key: &str, val: &str, secs: u64) {
    let s = secs.to_string();
    let frame = format!(
        "*5\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n$2\r\nEX\r\n${}\r\n{}\r\n",
        key.len(),
        key,
        val.len(),
        val,
        s.len(),
        s
    );
    client.write_all(frame.as_bytes()).await.unwrap();
    expect_reply(client, b"+OK\r\n").await;
}

/// `TTL key` -> the integer reply (remaining seconds; `-1` no TTL, `-2` absent).
async fn ttl(client: &mut TcpStream, key: &str) -> i64 {
    let frame = format!("*2\r\n$3\r\nTTL\r\n${}\r\n{}\r\n", key.len(), key);
    client.write_all(frame.as_bytes()).await.unwrap();
    let raw = read_one(client).await;
    let s = String::from_utf8_lossy(&raw);
    s.trim_start_matches(':').trim_end().parse().unwrap_or(-99)
}

/// SET keys, SAVE, RESTART on the same data_dir, and assert GET returns the values (the core
/// warm-restart round-trip, #62). Multi-shard so each shard's file round-trips and load
/// reconstructs the full keyspace.
#[tokio::test(flavor = "current_thread")]
async fn save_restart_reloads_keyspace() {
    let dir = temp_data_dir("restart");
    let port = free_port();

    // -- Boot 1: populate + SAVE. --
    {
        let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for i in 0..50 {
            set(&mut c, &format!("key-{i}"), &format!("value-{i}")).await;
        }
        // A key with a long TTL (to assert the TTL round-trips through the snapshot).
        set_ex(&mut c, "ttl-key", "ttl-val", 10_000).await;
        // LASTSAVE is 0 before any save.
        assert_eq!(cmd1(&mut c, "LASTSAVE").await, b":0\r\n");
        // SAVE blocks until committed, replies +OK.
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        // LASTSAVE now advanced to a non-zero unix time.
        let ls = cmd1(&mut c, "LASTSAVE").await;
        assert!(
            ls.starts_with(b":") && ls != b":0\r\n",
            "LASTSAVE advanced: {ls:?}"
        );
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // The snapshot files + manifest exist on disk.
    assert!(dir.join("dump.manifest").exists(), "manifest committed");

    // -- Boot 2: a FRESH server on the SAME data_dir must load the keyspace. --
    {
        let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        // Durability footgun fix #2: LASTSAVE is SEEDED on boot from the loaded snapshot's manifest,
        // so it is NON-ZERO immediately (before any in-process save) -- external "snapshot stale"
        // monitoring does not misfire against a 0. The INFO `# Persistence` section reports the same
        // seeded `rdb_last_save_time` (fix #5).
        let ls = cmd1(&mut c, "LASTSAVE").await;
        assert!(
            ls.starts_with(b":") && ls != b":0\r\n",
            "LASTSAVE seeded from the loaded manifest on boot (fix #2): {ls:?}"
        );
        let info_s =
            String::from_utf8_lossy(&cmd(&mut c, &["INFO", "persistence"]).await).into_owned();
        assert!(
            info_s.contains("# Persistence\r\n"),
            "INFO has a # Persistence section: {info_s}"
        );
        assert!(
            !info_s.contains("rdb_last_save_time:0\r\n"),
            "INFO rdb_last_save_time is seeded non-zero on boot (fix #2/#5): {info_s}"
        );
        for i in 0..50 {
            assert_eq!(
                get_raw(&mut c, &format!("key-{i}")).await,
                bulk(&format!("value-{i}")),
                "key-{i} reloaded from disk after restart"
            );
        }
        // The TTL'd key reloaded WITH its value AND a still-positive TTL (the deadline round-trips).
        assert_eq!(get_raw(&mut c, "ttl-key").await, bulk("ttl-val"));
        let remaining = ttl(&mut c, "ttl-key").await;
        assert!(
            remaining > 0 && remaining <= 10_000,
            "the TTL round-trips through the snapshot (remaining={remaining})"
        );
        // DBSIZE across all shards equals the loaded key count (50 plain + 1 TTL'd = 51).
        assert_eq!(cmd1(&mut c, "DBSIZE").await, b":51\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// Whoever gets an answer before that sees only a part of the data. And what they write could be lost if the server is
/// stopped then, because a save needs all shards.
#[tokio::test(flavor = "current_thread")]
async fn nobody_gets_an_answer_before_all_data_is_there() {
    let dir = temp_data_dir("gate");
    let config = Config {
        port: free_port(),
        shards: 2,
        data_dir: Some(dir.clone()),
        ..Config::default()
    };
    let server = run_server(&config).unwrap();
    let mut client = connect_retry(config.port).await;
    // One shard needs a while to load this. The other one has nothing to do.
    let long = cmd_line(&mut client, &["SETRANGE", "long", "100000000", "x"]).await;
    assert_eq!(long, b":100000001\r\n");
    assert_eq!(cmd1(&mut client, "SAVE").await, b"+OK\r\n");
    drop(client);
    server.shutdown_and_join().unwrap();

    let ready = Arc::new(ReadyState::with_shards(config.shards));
    let server = run_server_observed(&config, None, Some(Arc::clone(&ready))).unwrap();
    // What a shard needs while it loads must not make the other one evict anything.
    let memory = Arc::clone(&server.ctx.process_memory);
    assert!(memory.is_loading(), "the limit applies too early");
    // Each shard gets one of them.
    let mut one = connect_retry(config.port).await;
    let mut other = connect_retry(config.port).await;
    for client in [&mut one, &mut other] {
        client.write_all(b"PING\r\n").await.unwrap();
    }
    tokio::select! {
        () = expect_reply(&mut one, b"+PONG\r\n") => {}
        () = expect_reply(&mut other, b"+PONG\r\n") => {}
    }
    assert!(ready.load_done(), "a shard is still loading");
    assert!(!memory.is_loading(), "nobody looks at the limit");
    drop((one, other));
    server.set.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A key that comes from a snapshot goes when its deadline passes, although nobody asks for it.
#[tokio::test(flavor = "current_thread")]
async fn keys_from_a_snapshot_expire_without_being_asked_for() {
    let dir = temp_data_dir("expire");
    // The keys have to outlive the restart. On a slow machine it takes a second attempt.
    for ttl in ["2000", "10000", "40000"] {
        let port = free_port();
        let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        assert_eq!(cmd1(&mut c, "FLUSHALL").await, b"+OK\r\n");
        for i in 0..50 {
            let key = format!("key-{i}");
            if i < 10 {
                set(&mut c, &key, "stays").await;
            } else {
                assert_eq!(
                    cmd(&mut c, &["SET", &key, "v", "PX", ttl]).await,
                    b"+OK\r\n"
                );
            }
        }
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();

        let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        let loaded = cmd1(&mut c, "DBSIZE").await;
        if loaded == b":50\r\n" {
            let mut left = loaded;
            for _ in 0..1_200 {
                left = cmd1(&mut c, "DBSIZE").await;
                if left == b":10\r\n" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(left, b":10\r\n");
            drop(c);
            server.shutdown_and_join().unwrap();
            std::fs::remove_dir_all(&dir).ok();
            return;
        }
        drop(c);
        server.shutdown_and_join().unwrap();
    }
    panic!("the keys never outlived the restart");
}

/// BGSAVE replies `+Background saving started` immediately and eventually persists (a restart
/// reloads the data). LASTSAVE advances after the background save commits.
#[tokio::test(flavor = "current_thread")]
async fn bgsave_persists_and_restart_reloads() {
    let dir = temp_data_dir("bgsave");
    let port = free_port();

    {
        let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        set(&mut c, "bgk", "bgv").await;
        // BGSAVE replies the Redis-faithful acknowledgement immediately.
        assert_eq!(
            cmd1(&mut c, "BGSAVE").await,
            b"+Background saving started\r\n"
        );
        // The background save commits shortly after; poll LASTSAVE until it advances (the manifest
        // commit + LASTSAVE stamp happen on the background task).
        let mut advanced = false;
        for _ in 0..100 {
            let ls = cmd1(&mut c, "LASTSAVE").await;
            if ls != b":0\r\n" {
                advanced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(advanced, "BGSAVE eventually committed (LASTSAVE advanced)");
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // Restart reloads the BGSAVE'd data.
    {
        let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        assert_eq!(get_raw(&mut c, "bgk").await, bulk("bgv"));
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// #571 YIELDING SAVE: a BGSAVE over a populated shard YIELDS between snapshot chunks, so concurrent
/// writes are SERVICED DURING the dump (not blocked until it ends) AND the dump still completes + is
/// loadable + captures every pre-existing key. Populate a shard, kick a BGSAVE, then fire a batch of
/// LIVE writes with a per-op timeout while the background dump runs (each must succeed promptly --
/// proof the shard is not monopolized by the dump), wait for the save to commit, then RESTART and
/// assert every pre-existing key (present for the whole dump) reloaded from the snapshot.
#[tokio::test(flavor = "current_thread")]
async fn bgsave_yields_so_concurrent_writes_are_serviced_and_snapshot_loads() {
    let dir = temp_data_dir("yield");
    let port = free_port();

    // One shard so the whole keyspace + the dump live on shard 0 and the concurrent writes below are
    // homed there too (they must interleave with the SAME shard's dump -- the yield is what lets them).
    let preload = 4000usize;
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;

        // Populate a keyspace large enough that the dump spans MANY snapshot chunks (>> DUMP_CHUNK).
        for i in 0..preload {
            set(&mut c, &format!("pre-{i}"), &format!("v-{i}")).await;
        }

        // Kick the background save; it dumps on shard 0's executor and yields between chunks.
        assert_eq!(
            cmd1(&mut c, "BGSAVE").await,
            b"+Background saving started\r\n"
        );

        // While the dump runs, fire LIVE writes on the SAME connection. Each must be SERVICED
        // promptly (a generous timeout that a full-keyspace block would blow only under a huge
        // keyspace, but the real proof is that they all complete + are readable -- the shard is not
        // monopolized). If the save did NOT yield, these would queue behind the whole dump.
        let live = 200usize;
        for i in 0..live {
            let (key, val) = (format!("live-{i}"), format!("lv-{i}"));
            tokio::time::timeout(Duration::from_secs(10), set(&mut c, &key, &val))
                .await
                .expect("a concurrent write was serviced during BGSAVE (the shard yielded)");
        }
        // A live key written during the save window is served in-memory immediately.
        assert_eq!(get_raw(&mut c, "live-0").await, bulk("lv-0"));

        // The background save commits shortly after; poll LASTSAVE until it advances (dump done +
        // manifest committed).
        let mut advanced = false;
        for _ in 0..200 {
            if cmd1(&mut c, "LASTSAVE").await != b":0\r\n" {
                advanced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            advanced,
            "the yielding BGSAVE still committed (LASTSAVE advanced)"
        );

        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // The committed manifest exists, and a fresh server on the same data_dir reloads EVERY
    // pre-existing key (each was present for the whole dump -> captured at least once, SCAN-stable).
    assert!(dir.join("dump.manifest").exists(), "manifest committed");
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for i in 0..preload {
            assert_eq!(
                get_raw(&mut c, &format!("pre-{i}")).await,
                bulk(&format!("v-{i}")),
                "pre-{i} (present for the whole dump) reloaded from the yielding snapshot"
            );
        }
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// #577 SAVE-BACKPRESSURE knob: `CONFIG SET save-backpressure-percent` is LIVE-settable + VALIDATED,
/// and a BGSAVE with the knob set still commits (manifest-last crash-safety unchanged), still services
/// concurrent writes DURING the dump, and reloads every pre-existing key on restart. NOTE (#576): the
/// freeze-based off-thread save does NO serving-side copy loop for the knob to throttle, so the knob is
/// now INERT for pacing (it stays settable for compatibility); this asserts the knob is still wired end
/// to end (GET/SET/validation) and that a save with it set preserves correctness.
#[tokio::test(flavor = "current_thread")]
async fn bgsave_backpressure_percent_is_live_settable_validated_and_still_commits() {
    let dir = temp_data_dir("throttle");
    let port = free_port();

    let preload = 4000usize;
    {
        // One shard so the whole keyspace + the dump live on shard 0 and the concurrent writes below
        // are homed there too (they must interleave with the SAME shard's throttled dump).
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;

        // The knob DEFAULTS to 100 (no throttle -- byte-identical saves).
        let got = cmd(&mut c, &["CONFIG", "GET", "save-backpressure-percent"]).await;
        assert!(
            got.windows(3).any(|w| w == b"100"),
            "default is 100 (no throttle), got {:?}",
            String::from_utf8_lossy(&got)
        );

        // Invalid values are REJECTED (never a silent clamp): 0 (would sleep forever) and 101.
        for bad in ["0", "101"] {
            let r = cmd(&mut c, &["CONFIG", "SET", "save-backpressure-percent", bad]).await;
            assert_eq!(
                r.first(),
                Some(&b'-'),
                "CONFIG SET save-backpressure-percent {bad} should error, got {:?}",
                String::from_utf8_lossy(&r)
            );
        }

        // Turn the throttle ON (10% of the core) LIVE -- +OK, and GET reflects it.
        assert_eq!(
            cmd(
                &mut c,
                &["CONFIG", "SET", "save-backpressure-percent", "10"]
            )
            .await,
            b"+OK\r\n"
        );
        let got = cmd(&mut c, &["CONFIG", "GET", "save-backpressure-percent"]).await;
        assert!(
            got.windows(2).any(|w| w == b"10"),
            "GET reflects the live throttle, got {:?}",
            String::from_utf8_lossy(&got)
        );

        // Populate a keyspace large enough that the throttled dump spans MANY chunks (>> DUMP_CHUNK).
        for i in 0..preload {
            set(&mut c, &format!("pre-{i}"), &format!("v-{i}")).await;
        }

        // Kick the THROTTLED background save; it sleeps proportionally between chunks on shard 0.
        assert_eq!(
            cmd1(&mut c, "BGSAVE").await,
            b"+Background saving started\r\n"
        );

        // Concurrent writes are STILL serviced during the throttled dump (the proportional sleep lets
        // the shard drain queued writes -- the whole point of the backpressure).
        let live = 100usize;
        for i in 0..live {
            let (key, val) = (format!("live-{i}"), format!("lv-{i}"));
            tokio::time::timeout(Duration::from_secs(20), set(&mut c, &key, &val))
                .await
                .expect("a concurrent write was serviced during the THROTTLED BGSAVE");
        }

        // The throttled save still COMMITS (manifest-last): poll LASTSAVE until it advances.
        let mut advanced = false;
        for _ in 0..600 {
            if cmd1(&mut c, "LASTSAVE").await != b":0\r\n" {
                advanced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            advanced,
            "the THROTTLED BGSAVE still committed (LASTSAVE advanced)"
        );

        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // The committed manifest exists, and a restart reloads EVERY pre-existing key (present for the
    // whole throttled dump -> captured at least once, SCAN-stable) -- the throttle changed timing, not
    // correctness or crash-safety.
    assert!(dir.join("dump.manifest").exists(), "manifest committed");
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for i in 0..preload {
            assert_eq!(
                get_raw(&mut c, &format!("pre-{i}")).await,
                bulk(&format!("v-{i}")),
                "pre-{i} reloaded from the throttled snapshot"
            );
        }
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// #576 PR-B OFF-THREAD PERSIST: a BGSAVE encodes + fsyncs its keyspace on a DEDICATED persist thread
/// (`ic-persist-<n>`), so the serving shard stays UNCONTENDED during the dump. #571 (yield) and #578
/// (throttle) only REDUCED the contention because the encode was still on the serving core; #576
/// measured a 3.6s p99.9 STALL on c7g from that on-core encode+fsync. This drives LIVE writes on the
/// SAME shard DURING an UNTHROTTLED (pct==100, the p99.9-relevant config) BGSAVE over a populated
/// keyspace and asserts they are serviced with LOW latency THROUGHOUT -- NOT merely "eventually" like
/// the #571 test: every op completes well UNDER the multi-second stall the on-core encode produced (a
/// TIGHT per-op timeout, 10x tighter than the #571 test's), AND the whole batch of writes fired during
/// the dump completes PROMPTLY (a full-keyspace on-core encode would monopolize the shard for its whole
/// duration). The dump still commits (manifest-last crash-safety) and every pre-existing key
/// round-trips on restart (the copy is SCAN-stable, so a key present the whole dump is captured).
///
/// Latency is asserted via `tokio::time::timeout` (the determinism seam forbids ad-hoc `Instant` on
/// any path, ADR-0003; a socket-level test has no access to the shard Env clock the bench harness times
/// through). This is a unit-scale PROXY: a small keyspace on one box cannot reproduce the c7g
/// multi-second stall, so the ABSOLUTE p99.9 win is re-measured on c7g via scripts/bench/tail.sh. The
/// unit assertion guards against a gross regression and pins the off-thread path (the sole save path)
/// end to end, with GENEROUS bounds so single-box scheduling noise does not flake it.
#[tokio::test(flavor = "current_thread")]
async fn bgsave_off_thread_keeps_datapath_low_latency_during_dump() {
    let dir = temp_data_dir("offthread");
    let port = free_port();

    // One shard so the whole keyspace + the dump live on shard 0 and the ops below are homed there too
    // (they must contend with the SAME shard's dump -- the off-thread persist is what keeps them fast).
    // A keyspace large enough that the dump spans MANY chunks and stays in-flight while the ops run.
    let preload = 15000usize;
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for i in 0..preload {
            set(&mut c, &format!("pre-{i}"), &format!("v-{i}")).await;
        }

        // Kick the UNTHROTTLED background save; it FREEZES shard 0 (per-slot Arc-COW, #576) and
        // encodes+fsyncs the frozen slots on the persist thread OFF the serving core. The dump is now
        // in-flight for the ops below.
        assert_eq!(
            cmd1(&mut c, "BGSAVE").await,
            b"+Background saving started\r\n"
        );

        // While the dump runs, fire LIVE writes on the SAME shard. Two nested bounds assert the datapath
        // stays uncontended: (a) each op completes within a TIGHT per-op timeout (no multi-second stall
        // -- #576 measured 3.6s; a full-keyspace on-core encode+fsync would blow this), and (b) the
        // WHOLE batch completes within an aggregate timeout (the shard is not monopolized for the dump's
        // duration). We fire immediately after BGSAVE so the ops overlap the in-flight dump.
        let live = 300usize;
        tokio::time::timeout(Duration::from_secs(10), async {
            for i in 0..live {
                let key = format!("live-{i}");
                tokio::time::timeout(Duration::from_secs(1), set(&mut c, &key, "x"))
                    .await
                    .expect(
                        "a concurrent write was serviced with NO multi-second stall during BGSAVE \
                         (the encode + fsync run off the serving core)",
                    );
            }
        })
        .await
        .expect(
            "the whole batch of writes DURING the dump completed promptly -- the shard was not \
             monopolized by the encode + fsync (they run on the persist thread)",
        );

        // A live key written during the save window is served in-memory immediately.
        assert_eq!(get_raw(&mut c, "live-0").await, bulk("x"));

        // The off-thread save still COMMITS (manifest-last): poll LASTSAVE until it advances.
        let mut advanced = false;
        for _ in 0..600 {
            if cmd1(&mut c, "LASTSAVE").await != b":0\r\n" {
                advanced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            advanced,
            "the off-thread BGSAVE still committed (LASTSAVE advanced)"
        );

        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // The committed manifest exists, and a restart reloads EVERY pre-existing key (present for the
    // whole dump -> captured at least once, SCAN-stable) -- the off-thread copy changed WHERE the
    // encode runs, not the file's correctness or crash-safety.
    assert!(dir.join("dump.manifest").exists(), "manifest committed");
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for i in 0..preload {
            assert_eq!(
                get_raw(&mut c, &format!("pre-{i}")).await,
                bulk(&format!("v-{i}")),
                "pre-{i} reloaded from the off-thread snapshot"
            );
        }
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// #576 PER-SLOT ARC-COW during a BGSAVE, through the REAL command path: APPEND / INCR / DEL / SET
/// on keys being dumped are serviced with LOW latency (the datapath is uncontended -- a write COWs
/// a still-frozen slot then mutates the fresh copy; the O(N) encode is off the serving core), AND
/// the reloaded snapshot is self-consistent (a key present at freeze reloads with a VALID, non-torn
/// value -- either its pre-freeze value or, if the write landed pre-freeze, its post-write value,
/// never garbage), AND the live in-place writes are in the live store afterward. This exercises the
/// in-place mutation (APPEND/INCR) + free (DEL/overwrite) COW hazards end to end. Latency is bounded
/// via `tokio::time::timeout` (the determinism seam forbids ad-hoc `Instant`, ADR-0003); GENEROUS
/// bounds absorb single-box noise, and the absolute p99.9 win is re-measured on c7g.
#[tokio::test(flavor = "current_thread")]
async fn bgsave_cow_serves_inplace_writes_and_reloads_consistently() {
    let dir = temp_data_dir("cow");
    let port = free_port();

    // One shard so the whole keyspace + the dump + the concurrent in-place writes are homed on
    // shard 0 (they must contend with the SAME shard's dump). Large enough that the dump stays
    // in-flight while the writes run.
    let preload = 20000usize;
    let ints = 2000usize;
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for i in 0..preload {
            set(&mut c, &format!("s-{i}"), &format!("v-{i}")).await;
        }
        for i in 0..ints {
            set(&mut c, &format!("n-{i}"), "1000").await;
        }

        // Kick the UNTHROTTLED background save; it FREEZES shard 0 and encodes+fsyncs the frozen
        // slots off the serving core, so the in-place writes below overlap the in-flight dump.
        assert_eq!(
            cmd1(&mut c, "BGSAVE").await,
            b"+Background saving started\r\n"
        );

        // Fire in-place + free + create writes DURING the dump; each must complete PROMPTLY (a
        // frozen-slot COW is a bounded one-time deep-clone, never a multi-second stall).
        let live = 600usize;
        tokio::time::timeout(Duration::from_secs(20), async {
            for i in 0..live {
                // APPEND to a pre-existing string (in-place mutation of a possibly-frozen pointee).
                tokio::time::timeout(
                    Duration::from_secs(1),
                    cmd(&mut c, &["APPEND", &format!("s-{i}"), "-x"]),
                )
                .await
                .expect("APPEND serviced promptly during BGSAVE (COW, no stall)");
                // INCR a pre-existing int (in-place mutation of a possibly-frozen pointee).
                tokio::time::timeout(
                    Duration::from_secs(1),
                    cmd(&mut c, &["INCR", &format!("n-{}", i % ints)]),
                )
                .await
                .expect("INCR serviced promptly during BGSAVE");
                // DELETE a pre-existing string (frees the pointee -- must not touch the frozen one).
                tokio::time::timeout(
                    Duration::from_secs(1),
                    cmd(&mut c, &["DEL", &format!("s-{}", preload - 1 - i)]),
                )
                .await
                .expect("DEL serviced promptly during BGSAVE");
                // A brand-new key created mid-save.
                tokio::time::timeout(
                    Duration::from_secs(1),
                    set(&mut c, &format!("fresh-{i}"), "new"),
                )
                .await
                .expect("SET serviced promptly during BGSAVE");
            }
        })
        .await
        .expect("the whole batch of in-place writes during the dump completed promptly");

        // The live store reflects the in-place writes (mutations landed on the fresh COW copies).
        assert_eq!(
            get_raw(&mut c, "s-0").await,
            bulk("v-0-x"),
            "APPEND applied to the live store"
        );
        assert_eq!(
            get_raw(&mut c, "n-0").await,
            bulk("1001"),
            "INCR applied to the live store"
        );
        assert_eq!(get_raw(&mut c, "fresh-0").await, bulk("new"));

        // The save commits (manifest-last).
        let mut advanced = false;
        for _ in 0..600 {
            if cmd1(&mut c, "LASTSAVE").await != b":0\r\n" {
                advanced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(advanced, "the COW BGSAVE committed (LASTSAVE advanced)");
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // Restart: the reloaded snapshot is self-consistent.
    assert!(dir.join("dump.manifest").exists(), "manifest committed");
    {
        let server = run_persist_server_for_test(port, 1, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        // A string never touched during the save reloads EXACTLY (present the whole dump).
        let untouched = preload / 2; // 10000: outside the appended (0..600) + deleted (19400..) ranges.
        assert_eq!(
            get_raw(&mut c, &format!("s-{untouched}")).await,
            bulk(&format!("v-{untouched}")),
            "an untouched key reloads exactly"
        );
        // An APPENDed key reloads to a VALID value: its pre-freeze "v-0" (the COW isolated the
        // dump from a post-freeze APPEND) OR "v-0-x" (the APPEND landed pre-freeze) -- never a
        // torn/garbage value.
        let got = get_raw(&mut c, "s-0").await;
        assert!(
            got == bulk("v-0") || got == bulk("v-0-x"),
            "s-0 reloads self-consistent (pre- or post-freeze value, never torn), got {:?}",
            String::from_utf8_lossy(&got)
        );
        // An INCRed key reloads to a VALID value: "1000" (pre-freeze) or "1001" (INCR pre-freeze).
        let got_n = get_raw(&mut c, "n-0").await;
        assert!(
            got_n == bulk("1000") || got_n == bulk("1001"),
            "n-0 reloads self-consistent, got {:?}",
            String::from_utf8_lossy(&got_n)
        );
        drop(c);
        server.shutdown_and_join().unwrap();
    }
    std::fs::remove_dir_all(&dir).ok();
}

/// Without a data_dir nothing can be saved, and SAVE and BGSAVE say so. LASTSAVE is 0.
#[tokio::test(flavor = "current_thread")]
async fn without_a_data_dir_a_save_is_an_error() {
    use ironcache::test_support::run_server_for_test;
    let port = free_port();
    let server = run_server_for_test(port, 2);
    let mut c = connect_retry(port).await;
    set(&mut c, "k", "v").await;
    let refused = b"-ERR nothing was saved: this server has no data_dir, so persistence is off\r\n";
    for save in ["SAVE", "BGSAVE"] {
        assert_eq!(cmd1(&mut c, save).await, refused, "{save}");
    }
    assert_eq!(cmd1(&mut c, "LASTSAVE").await, b":0\r\n");
    // The data is still served (in-memory).
    assert_eq!(get_raw(&mut c, "k").await, bulk("v"));
    drop(c);
    server.shutdown_and_join().unwrap();
}

/// SAVE and BGSAVE while another save runs are an error, because the running one may have begun before the
/// client's last writes. INFO shows that a save runs.
#[tokio::test(flavor = "current_thread")]
async fn a_save_during_another_one_is_an_error() {
    let dir = temp_data_dir("busy");
    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    set(&mut c, "k", "v").await;
    for second in [&["SAVE"][..], &["BGSAVE"], &["BGSAVE", "SCHEDULE"]] {
        // All in one go, so that they come while the first save is still busy with its files.
        let answers = all_at_once(&mut c, &[&["BGSAVE"], second, &["INFO", "persistence"]]).await;
        let first_two =
            "+Background saving started\r\n-ERR Background save already in progress\r\n";
        assert!(answers.starts_with(first_two), "{second:?}: {answers}");
        assert!(
            answers.contains("rdb_bgsave_in_progress:1\r\n"),
            "{answers}"
        );
        for tries in 0.. {
            if info_field(&mut c, "rdb_bgsave_in_progress").await == "0" {
                break;
            }
            assert!(tries < 500, "the save does not end");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(info_field(&mut c, "rdb_last_bgsave_status").await, "ok");
    }
    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
    for wrong in [&["BGSAVE", "NOW"][..], &["BGSAVE", "SCHEDULE", "NOW"]] {
        assert_eq!(cmd(&mut c, wrong).await, b"-ERR syntax error\r\n");
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// SAVE cannot be in a transaction. For a BGSAVE, the save begins when the transaction is over. LASTSAVE is
/// like any other command.
#[tokio::test(flavor = "current_thread")]
async fn a_save_in_a_transaction_does_what_it_says() {
    let dir = temp_data_dir("multi");
    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    assert_eq!(cmd1(&mut c, "MULTI").await, b"+OK\r\n");
    let refused = b"-ERR Command not allowed inside a transaction\r\n";
    assert_eq!(cmd1(&mut c, "SAVE").await, refused);
    assert!(cmd1(&mut c, "EXEC").await.starts_with(b"-EXECABORT "));

    assert_eq!(cmd1(&mut c, "MULTI").await, b"+OK\r\n");
    assert_eq!(cmd1(&mut c, "BGSAVE").await, b"+QUEUED\r\n");
    assert_eq!(cmd(&mut c, &["BGSAVE", "NOW"]).await, b"+QUEUED\r\n");
    assert!(!dir.join("dump.manifest").exists());
    assert_eq!(
        cmd1(&mut c, "EXEC").await,
        b"*2\r\n+Background saving scheduled\r\n-ERR syntax error\r\n"
    );
    for tries in 0.. {
        if cmd1(&mut c, "LASTSAVE").await != b":0\r\n" {
            break;
        }
        assert!(tries < 500, "it has not saved");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(dir.join("dump.manifest").exists());
    let last_save = cmd1(&mut c, "LASTSAVE").await;
    assert_ne!(last_save, b":0\r\n");
    assert_eq!(cmd1(&mut c, "MULTI").await, b"+OK\r\n");
    assert_eq!(cmd1(&mut c, "LASTSAVE").await, b"+QUEUED\r\n");
    assert_eq!(
        cmd1(&mut c, "EXEC").await,
        [b"*1\r\n", &last_save[..]].concat()
    );

    // The two keys are on different shards. The save comes after both writes.
    until_zero(&mut c, "rdb_bgsave_in_progress").await;
    let transaction: [&[&str]; 5] = [
        &["MULTI"],
        &["SET", "a", "1"],
        &["BGSAVE"],
        &["SET", "b", "2"],
        &["EXEC"],
    ];
    let replies = all_at_once(&mut c, &transaction).await;
    let results = "*3\r\n+OK\r\n+Background saving scheduled\r\n+OK\r\n+PONG\r\n";
    assert!(replies.ends_with(results), "{replies}");
    until_zero(&mut c, "rdb_changes_since_last_save").await;
    let saved = ironcache_persist::read_manifest(&dir).unwrap().entries;
    assert_eq!(saved.iter().map(|shard| shard.keys).sum::<u64>(), 2);
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// H2 REGRESSION: with `requirepass` set, the persistence-command interception is AUTH-GATED. An
/// UNAUTHENTICATED client gets `-NOAUTH` for SAVE / BGSAVE / LASTSAVE and NO snapshot is written;
/// after AUTH the same commands work and a snapshot is committed. (Before the fix the interception
/// returned before dispatch's auth gate, so an unauthenticated client could DoS via SAVE/BGSAVE and
/// read LASTSAVE.)
#[tokio::test(flavor = "current_thread")]
async fn persistence_commands_are_auth_gated() {
    let dir = temp_data_dir("auth");
    let port = free_port();
    let server = run_persist_server_with_auth_for_test(port, 2, dir.clone(), "s3cr3t");
    let mut c = connect_retry(port).await;

    // UNAUTHENTICATED: every persistence command is rejected with NOAUTH (and performs no save).
    let noauth = b"-NOAUTH Authentication required.\r\n";
    assert_eq!(cmd1(&mut c, "SAVE").await, noauth, "unauth SAVE is NOAUTH");
    assert_eq!(
        cmd1(&mut c, "BGSAVE").await,
        noauth,
        "unauth BGSAVE is NOAUTH"
    );
    assert_eq!(
        cmd1(&mut c, "LASTSAVE").await,
        noauth,
        "unauth LASTSAVE is NOAUTH"
    );
    // Give any (wrongly-spawned) background save a moment, then assert NOTHING was written.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !dir.join("dump.manifest").exists(),
        "no snapshot committed by an unauthenticated client"
    );

    // AUTH, then the same commands succeed.
    assert_eq!(cmd(&mut c, &["AUTH", "s3cr3t"]).await, b"+OK\r\n");
    assert_eq!(
        cmd1(&mut c, "LASTSAVE").await,
        b":0\r\n",
        "auth LASTSAVE ok"
    );
    set(&mut c, "k", "v").await;
    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n", "auth SAVE persists");
    assert!(
        dir.join("dump.manifest").exists(),
        "an authenticated SAVE commits the snapshot"
    );
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// Broadened round-trip (the task's test-gap fix): a key of EVERY core type -- string, list, hash,
/// set, zset, plus a bitmap (string-backed) and an HLL -- SAVE, restart, and assert each round-trips
/// intact through the snapshot codec.
#[tokio::test(flavor = "current_thread")]
async fn all_types_round_trip_through_save_restart() {
    let dir = temp_data_dir("alltypes");
    let port = free_port();

    // -- Boot 1: write one key of each type, SAVE. --
    {
        let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        set(&mut c, "str", "hello").await;
        assert_eq!(
            cmd(&mut c, &["RPUSH", "lst", "a", "b", "c"]).await,
            b":3\r\n"
        );
        assert_eq!(
            cmd(&mut c, &["HSET", "hsh", "f1", "v1", "f2", "v2"]).await,
            b":2\r\n"
        );
        assert_eq!(
            cmd(&mut c, &["SADD", "set", "x", "y", "z"]).await,
            b":3\r\n"
        );
        assert_eq!(
            cmd(&mut c, &["ZADD", "zst", "1", "one", "2", "two"]).await,
            b":2\r\n"
        );
        // A bitmap (string-backed): SETBIT returns the prior bit (0).
        assert_eq!(cmd(&mut c, &["SETBIT", "bmp", "7", "1"]).await, b":0\r\n");
        // An HLL: PFADD of new elements returns 1 (the registers changed).
        assert_eq!(
            cmd(&mut c, &["PFADD", "hll", "e1", "e2", "e3"]).await,
            b":1\r\n"
        );
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // -- Boot 2: a fresh server reloads each type intact. --
    {
        let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        assert_eq!(get_raw(&mut c, "str").await, bulk("hello"), "string");
        // List: LRANGE 0 -1 -> [a b c].
        assert_eq!(
            cmd(&mut c, &["LRANGE", "lst", "0", "-1"]).await,
            b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
            "list order + members"
        );
        // Hash: HGET each field.
        assert_eq!(
            cmd(&mut c, &["HGET", "hsh", "f1"]).await,
            bulk("v1"),
            "hash f1"
        );
        assert_eq!(
            cmd(&mut c, &["HGET", "hsh", "f2"]).await,
            bulk("v2"),
            "hash f2"
        );
        // Set: SCARD == 3, and a member is present.
        assert_eq!(cmd(&mut c, &["SCARD", "set"]).await, b":3\r\n", "set card");
        assert_eq!(
            cmd(&mut c, &["SISMEMBER", "set", "y"]).await,
            b":1\r\n",
            "set member"
        );
        // Zset: ZSCORE round-trips the score.
        assert_eq!(
            cmd(&mut c, &["ZSCORE", "zst", "two"]).await,
            bulk("2"),
            "zset score"
        );
        // Bitmap: the set bit survives.
        assert_eq!(
            cmd(&mut c, &["GETBIT", "bmp", "7"]).await,
            b":1\r\n",
            "bitmap bit"
        );
        // HLL: the cardinality estimate is 3 for our 3 distinct elements.
        assert_eq!(
            cmd(&mut c, &["PFCOUNT", "hll"]).await,
            b":3\r\n",
            "hll count"
        );
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// Durability footgun fixes #1 + #5 over the wire: `CONFIG SET save` ACTUALLY updates the runtime
/// save policy (and `CONFIG GET save` reports the real policy), `CONFIG SET appendonly yes` is
/// REFUSED with an error (no AOF), and the INFO `# Persistence` / `# Keyspace` sections render with
/// the live policy + per-db key counts. A booted-with-policy-OFF node is used to prove the policy is
/// no longer frozen at boot.
#[tokio::test(flavor = "current_thread")]
async fn config_save_appendonly_and_info_sections_over_the_wire() {
    let dir = temp_data_dir("config-save-info");
    let port = free_port();
    // Boot with the periodic save policy OFF (0/0).
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;

    // CONFIG GET save reports the REAL policy: empty when off (no longer a fixed empty stub lie).
    let g = cmd(&mut c, &["CONFIG", "GET", "save"]).await;
    let gs = String::from_utf8_lossy(&g);
    assert!(
        gs.contains("save"),
        "CONFIG GET save returns the param: {gs}"
    );

    // CONFIG SET save "900 1" ACTUALLY updates the policy; CONFIG GET save reports it back.
    assert_eq!(
        cmd(&mut c, &["CONFIG", "SET", "save", "900 1"]).await,
        b"+OK\r\n"
    );
    let g2 = cmd(&mut c, &["CONFIG", "GET", "save"]).await;
    assert!(
        String::from_utf8_lossy(&g2).contains("900 1"),
        "CONFIG GET save reports the configured policy (fix #1): {:?}",
        String::from_utf8_lossy(&g2)
    );

    // CONFIG SET appendonly yes is REFUSED with an explicit error (no AOF in this build, fix #1).
    // The error line is ~140 bytes and can arrive across more than one TCP segment, so read the
    // COMPLETE single-line reply (up to its terminating CRLF) rather than one socket read.
    let ao = cmd_line(&mut c, &["CONFIG", "SET", "appendonly", "yes"]).await;
    let aos = String::from_utf8_lossy(&ao);
    assert!(
        aos.starts_with("-ERR") && aos.contains("appendonly"),
        "CONFIG SET appendonly yes is refused (fix #1): {aos}"
    );
    // CONFIG GET appendonly is always `no`.
    assert!(
        String::from_utf8_lossy(&cmd(&mut c, &["CONFIG", "GET", "appendonly"]).await)
            .contains("no"),
        "CONFIG GET appendonly is no"
    );

    // Populate some keys, then the FILTERED INFO sections reflect the live policy + changes-since-
    // save (fix #5) and the per-db key counts. A filtered section reply is small (well under one
    // socket read), so the simple `read_one`-based `cmd` reads it whole.
    for i in 0..7 {
        set(&mut c, &format!("k{i}"), "v").await;
    }
    let persistence_section =
        String::from_utf8_lossy(&cmd(&mut c, &["INFO", "persistence"]).await).into_owned();
    assert!(
        persistence_section.contains("# Persistence\r\n"),
        "{persistence_section}"
    );
    assert!(
        persistence_section.contains("save:900 1\r\n"),
        "INFO save policy reflects the live CONFIG SET save (fix #1/#5): {persistence_section}"
    );
    assert!(
        persistence_section.contains("rdb_changes_since_last_save:7\r\n"),
        "INFO changes-since-save: {persistence_section}"
    );
    // The writes of a transaction count once it runs.
    for (last, changes) in [("DISCARD", 7), ("EXEC", 9)] {
        cmd(&mut c, &["MULTI"]).await;
        for key in ["k7", "k8"] {
            let queued = cmd(&mut c, &["SET", key, "v"]).await;
            assert_eq!(queued, b"+QUEUED\r\n");
        }
        cmd(&mut c, &[last]).await;
        let section = cmd(&mut c, &["INFO", "persistence"]).await;
        let section = String::from_utf8_lossy(&section).into_owned();
        assert!(
            section.contains(&format!("rdb_changes_since_last_save:{changes}\r\n")),
            "after {last}: {section}"
        );
    }
    let keyspace_section =
        String::from_utf8_lossy(&cmd(&mut c, &["INFO", "keyspace"]).await).into_owned();
    assert!(
        keyspace_section.contains("# Keyspace\r\n"),
        "INFO keyspace section (fix #5): {keyspace_section}"
    );
    assert!(
        keyspace_section.contains("db0:keys="),
        "INFO keyspace db0 line: {keyspace_section}"
    );

    // `CONFIG SET save ""` disables the runtime policy again.
    assert_eq!(
        cmd(&mut c, &["CONFIG", "SET", "save", ""]).await,
        b"+OK\r\n"
    );

    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A shard may be sent a command more than once, because it did not get to it the first time. That makes no difference.
#[tokio::test(flavor = "current_thread")]
async fn each_write_of_a_long_pipeline_counts_once() {
    const COMMANDS: usize = 10_000;
    let dir = temp_data_dir("long-pipeline");
    let port = free_port();
    let server = run_persist_server_for_test(port, 4, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    let sets: Vec<String> = (0..COMMANDS).map(|n| format!("SET {n} {n}\r\n")).collect();
    c.write_all(sets.concat().as_bytes()).await.unwrap();
    expect_reply(&mut c, &b"+OK\r\n".repeat(COMMANDS)).await;
    for (section, figure) in [
        ("persistence", "rdb_changes_since_last_save:10000\r\n"),
        ("commandstats", "cmdstat_set:calls=10000,"),
        ("keyspace", "db0:keys=10000,"),
    ] {
        let info = cmd(&mut c, &["INFO", section]).await;
        let info = String::from_utf8_lossy(&info).into_owned();
        assert!(info.contains(figure), "{info}");
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// What `ironcache upgrade` does to the old server before it swaps the binary: one confirmed save,
/// then none on its own. If the upgrade is called off, the save policy is back.
#[tokio::test(flavor = "current_thread")]
async fn the_upgrade_saves_once_and_then_holds_the_save_policy() {
    /// The saver is blocking and brings its own runtime, so it runs on another thread.
    async fn ask<T: Send + 'static>(
        port: u16,
        f: impl FnOnce(&SaveTarget) -> Result<T, SaveError> + Send + 'static,
    ) -> Result<T, SaveError> {
        let target = SaveTarget {
            server: Server::at(&format!("127.0.0.1:{port}")),
            save_timeout: Duration::from_secs(20),
            stop: Stop::default(),
        };
        tokio::task::spawn_blocking(move || f(&target))
            .await
            .unwrap()
    }

    let dir = temp_data_dir("upgrade-save");
    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 900, 1);
    let mut c = connect_retry(port).await;
    set(&mut c, "k", "v").await;

    // The manifest cannot be written while there is a folder in the place of its temporary file.
    std::fs::create_dir(dir.join("dump.manifest.tmp")).unwrap();
    let failed = ask(port, |t| LoopbackSaver.save_first(t)).await;
    assert!(matches!(failed, Err(SaveError::Failed(_))), "{failed:?}");
    std::fs::remove_dir(dir.join("dump.manifest.tmp")).unwrap();

    let saved = ask(port, |t| LoopbackSaver.save_first(t)).await;
    assert!(
        matches!(saved, Ok(SaveOutcome::Confirmed { .. })),
        "{saved:?}"
    );
    assert!(dir.join("dump.manifest").exists(), "it is in the data_dir");

    let get = ["CONFIG", "GET", "save"];
    let policy = ask(port, |t| LoopbackSaver.stop_saves(t)).await.unwrap();
    assert_eq!(policy.as_deref(), Some("900 1"));
    assert_eq!(cmd(&mut c, &get).await, b"*2\r\n$4\r\nsave\r\n$0\r\n\r\n");
    ask(port, |t| LoopbackSaver.resume_saves(t, "900 1"))
        .await
        .unwrap();
    assert_eq!(
        cmd(&mut c, &get).await,
        b"*2\r\n$4\r\nsave\r\n$5\r\n900 1\r\n"
    );
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();

    // Without a data_dir there is nothing to save to, which is not the same as a save that failed.
    let port = free_port();
    let server = run_server_for_test(port, 2);
    drop(connect_retry(port).await);
    let nothing = ask(port, |t| LoopbackSaver.save_first(t)).await;
    assert!(
        matches!(nothing, Ok(SaveOutcome::NoPersistence { .. })),
        "{nothing:?}"
    );
    server.shutdown_and_join().unwrap();
}

/// Stopping the shards saves, too, and waits until that is done.
#[tokio::test(flavor = "current_thread")]
async fn stopping_the_shards_saves_without_a_save_command() {
    let dir = temp_data_dir("stop-saves");
    let port = free_port();
    let server = run_persist_server_for_test(port, 3, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    for i in 0..30 {
        set(&mut c, &format!("k{i}"), "v").await;
    }
    drop(c);
    server.shutdown_and_join().unwrap();

    let port = free_port();
    let server = run_persist_server_for_test(port, 3, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    assert_eq!(cmd1(&mut c, "DBSIZE").await, b":30\r\n");
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// What the disk has already is not saved again when the server stops. Everything else is, whatever has changed. (Every save
/// has files of its own.)
#[tokio::test(flavor = "current_thread")]
async fn a_stop_only_saves_what_is_not_saved_yet() {
    // `a` and `b` are on different shards.
    const DATA: [&str; 9] = [
        "SET a old",
        "SET b old",
        "SET volatile v EX 1000",
        "RPUSH list 1 2 3",
        "SADD set 1 2 3",
        "ZADD zset 1 one",
        "HSET hash field old",
        "PFADD hll 1 2 3",
        "SETRANGE long 100000 x",
    ];
    // What a client does after a save, whether the stop has to save that, and a question about it after the next start.
    let cases = [
        ("PING", false, "GET a", "$3\r\nold\r\n"),
        ("GET a", false, "GET a", "$3\r\nold\r\n"),
        ("HGETALL hash", false, "GET b", "$3\r\nold\r\n"),
        ("DEL nothing", false, "DBSIZE", ":9\r\n"),
        ("EXPIRE nothing 10", false, "DBSIZE", ":9\r\n"),
        ("SET a new", true, "GET a", "$3\r\nnew\r\n"),
        ("SET b new", true, "GET b", "$3\r\nnew\r\n"),
        ("SET new v", true, "DBSIZE", ":10\r\n"),
        ("DEL a", true, "EXISTS a", ":0\r\n"),
        ("GETDEL b", true, "EXISTS b", ":0\r\n"),
        ("APPEND a er", true, "GET a", "$5\r\nolder\r\n"),
        (
            "SETRANGE long 100000 y",
            true,
            "GETRANGE long 100000 -1",
            "$1\r\ny\r\n",
        ),
        ("SETBIT long 0 1", true, "GETBIT long 0", ":1\r\n"),
        ("PFADD hll 4", true, "PFCOUNT hll", ":4\r\n"),
        ("PERSIST volatile", true, "TTL volatile", ":-1\r\n"),
        (
            "EXPIREAT a 9999999999",
            true,
            "EXPIRETIME a",
            ":9999999999\r\n",
        ),
        (
            "GETEX a EXAT 9999999999",
            true,
            "EXPIRETIME a",
            ":9999999999\r\n",
        ),
        ("LPOP list", true, "LLEN list", ":2\r\n"),
        ("LSET list 0 x", true, "LINDEX list 0", "$1\r\nx\r\n"),
        ("SREM set 1", true, "SCARD set", ":2\r\n"),
        ("ZINCRBY zset 1 one", true, "ZSCORE zset one", "$1\r\n2\r\n"),
        (
            "HSET hash field new",
            true,
            "HGET hash field",
            "$3\r\nnew\r\n",
        ),
        ("HINCRBY hash number 1", true, "HLEN hash", ":2\r\n"),
        ("RENAME a b", true, "DBSIZE", ":8\r\n"),
        ("COPY a copy", true, "GET copy", "$3\r\nold\r\n"),
        ("MOVE a 1", true, "DBSIZE", ":8\r\n"),
        ("SWAPDB 0 1", true, "DBSIZE", ":0\r\n"),
        ("FLUSHDB", true, "DBSIZE", ":0\r\n"),
        ("FLUSHALL", true, "DBSIZE", ":0\r\n"),
    ];
    for (command, has_to_save, question, answer) in cases {
        let words = |command: &'static str| command.split(' ').collect::<Vec<_>>();
        let dir = temp_data_dir("stop-again");
        let port = free_port();
        let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        for write in DATA {
            let reply = cmd(&mut c, &words(write)).await;
            assert!(!reply.starts_with(b"-"), "{write}: {reply:?}");
        }
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        let saved = files_in(&dir);
        let reply = cmd(&mut c, &words(command)).await;
        assert!(!reply.starts_with(b"-"), "{command}: {reply:?}");
        drop(c);
        server.shutdown_and_join().unwrap();
        assert_eq!(files_in(&dir) != saved, has_to_save, "{command}");

        let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
        let mut c = connect_retry(port).await;
        let reply = cmd(&mut c, &words(question)).await;
        assert_eq!(String::from_utf8(reply).unwrap(), answer, "{command}");
        drop(c);
        server.shutdown_and_join().unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// A key whose time is up is in the last snapshot. But no start loads it, so this is no reason for another one.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_does_not_save_because_keys_have_expired() {
    let dir = temp_data_dir("stop-expired");
    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    set(&mut c, "stays", "v").await;
    for i in 0..20 {
        let reply = cmd(&mut c, &["SET", &format!("goes:{i}"), "v", "PX", "300"]).await;
        assert_eq!(reply, b"+OK\r\n");
    }
    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
    let saved = files_in(&dir);
    while cmd1(&mut c, "DBSIZE").await != b":1\r\n" {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    assert_eq!(files_in(&dir), saved);

    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    assert_eq!(cmd1(&mut c, "DBSIZE").await, b":1\r\n");
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A save has what was there when it began. What clients write while it goes on is left for the stop.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_saves_what_was_written_during_the_last_save() {
    let dir = temp_data_dir("stop-during");
    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    // Something for both shards to write, so that it takes a while.
    for key in ["long:a", "long:b", "long:c", "long:d"] {
        let reply = cmd_line(&mut c, &["SETRANGE", key, "50000000", "x"]).await;
        assert_eq!(reply, b":50000001\r\n");
    }
    assert!(cmd1(&mut c, "BGSAVE").await.starts_with(b"+"));
    let mut written = 0;
    while info_field(&mut c, "rdb_bgsave_in_progress").await == "1" {
        written += 1;
        for counter in ["a", "b"] {
            let reply = cmd(&mut c, &["INCR", counter]).await;
            assert_eq!(reply, format!(":{written}\r\n").into_bytes());
        }
    }
    assert!(written > 1, "the save was too quick");
    let saved = files_in(&dir);
    drop(c);
    server.shutdown_and_join().unwrap();
    assert_ne!(files_in(&dir), saved);

    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    for counter in ["a", "b"] {
        assert_eq!(get_raw(&mut c, counter).await, bulk(&written.to_string()));
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// The names of the files in `dir`, sorted.
fn files_in(dir: &std::path::Path) -> Vec<String> {
    let entries = std::fs::read_dir(dir).unwrap();
    let mut names: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Start a server on `dir` and check that all `keys` have `value`. `dir` is deleted at the end.
async fn assert_loads(dir: std::path::PathBuf, shards: usize, keys: usize, value: &str) {
    let port = free_port();
    let server = run_persist_server_for_test(port, shards, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    let size = cmd1(&mut c, "DBSIZE").await;
    assert_eq!(size, format!(":{keys}\r\n").into_bytes());
    for i in 0..keys {
        assert_eq!(get_raw(&mut c, &format!("k{i}")).await, bulk(value), "k{i}");
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A save that fails leaves the snapshot before it complete, even if only its very last step has failed.
/// It leaves no files behind either.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_save_leaves_the_snapshot_before_it() {
    const KEYS: usize = 60;
    let dir = temp_data_dir("failed-save");
    let port = free_port();
    let server = run_persist_server_for_test(port, 3, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    for i in 0..KEYS {
        set(&mut c, &format!("k{i}"), "old").await;
    }
    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
    let saved = files_in(&dir);
    assert_eq!(
        saved.len(),
        4,
        "one file per shard, and the manifest: {saved:?}"
    );

    for i in 0..KEYS {
        set(&mut c, &format!("k{i}"), "new").await;
    }
    // The manifest cannot be written.
    let in_the_way = dir.join("dump.manifest.tmp");
    std::fs::create_dir_all(in_the_way.join("x")).unwrap();
    let reply = cmd1(&mut c, "SAVE").await;
    assert!(reply.starts_with(b"-ERR"), "{reply:?}");
    std::fs::remove_dir_all(&in_the_way).unwrap();
    assert_eq!(files_in(&dir), saved);

    // As if the server had crashed now.
    let copy = temp_data_dir("failed-save-copy");
    std::fs::create_dir_all(&copy).unwrap();
    for name in files_in(&dir) {
        std::fs::copy(dir.join(&name), copy.join(&name)).unwrap();
    }
    assert_loads(copy, 2, KEYS, "old").await;

    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
    assert_eq!(files_in(&dir).len(), 4, "only those of the last save");
    drop(c);
    server.shutdown_and_join().unwrap();
    assert_loads(dir, 3, KEYS, "new").await;
}

/// Older versions used the same file names for every save. Such a snapshot loads, with another number of
/// shards, too, and the first save replaces it.
#[tokio::test(flavor = "current_thread")]
async fn a_snapshot_of_an_older_version_loads_and_is_replaced() {
    const KEYS: usize = 60;
    let dir = temp_data_dir("older-version");
    let port = free_port();
    let server = run_persist_server_for_test(port, 3, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    for i in 0..KEYS {
        set(&mut c, &format!("k{i}"), "v").await;
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    let mut manifest = ironcache_persist::read_manifest(&dir).unwrap();
    for entry in &mut manifest.entries {
        let old_name = format!("dump-shard-{}.icss", entry.shard);
        std::fs::rename(dir.join(&entry.file), dir.join(&old_name)).unwrap();
        entry.file = old_name;
    }
    std::fs::write(dir.join("dump.manifest"), manifest.encode()).unwrap();

    // It saves when it stops.
    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    set(&mut c, "k0", "v").await;
    drop(c);
    server.shutdown_and_join().unwrap();
    let names = files_in(&dir);
    assert_eq!(names.len(), 3, "{names:?}");
    assert!(
        !names.contains(&"dump-shard-0.icss".to_owned()),
        "{names:?}"
    );
    assert_loads(dir, 3, KEYS, "v").await;
}

/// What INFO says about loading: `snapshot_load_status` and `snapshots_set_aside`.
async fn load_status(client: &mut TcpStream) -> (String, String) {
    (
        info_field(client, "snapshot_load_status").await,
        info_field(client, "snapshots_set_aside").await,
    )
}

fn status(load: &str, set_aside: &str) -> (String, String) {
    (load.to_owned(), set_aside.to_owned())
}

/// The server starts with what is left of a damaged snapshot, and says so. Its saves do not touch the files
/// of the damaged one. With the good file, everything in it is back.
#[tokio::test(flavor = "current_thread")]
async fn a_damaged_snapshot_is_reported_and_kept() {
    const KEYS: usize = 60;
    let dir = temp_data_dir("damaged");
    let port = free_port();
    let server = run_persist_server_for_test(port, 3, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    for i in 0..KEYS {
        set(&mut c, &format!("k{i}"), "v").await;
    }
    assert_eq!(load_status(&mut c).await, status("ok", "0"));
    drop(c);
    server.shutdown_and_join().unwrap();
    let damaged = ironcache_persist::read_manifest(&dir).unwrap().entries[1].clone();
    let good = std::fs::read(dir.join(&damaged.file)).unwrap();
    let mut bad = good.clone();
    *bad.last_mut().unwrap() ^= 0xFF;
    std::fs::write(dir.join(&damaged.file), &bad).unwrap();
    let mut files = files_in(&dir);

    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    let left = format!(":{}\r\n", KEYS as u64 - damaged.keys);
    assert_eq!(cmd1(&mut c, "DBSIZE").await, left.into_bytes());
    assert_eq!(load_status(&mut c).await, status("incomplete", "1"));
    set(&mut c, "new", "v").await;
    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
    assert_eq!(load_status(&mut c).await, status("incomplete", "1"));
    drop(c);
    server.shutdown_and_join().unwrap();

    let port = free_port();
    let server = run_persist_server_for_test(port, 2, dir.clone(), 0, 0);
    let mut c = connect_retry(port).await;
    assert_eq!(get_raw(&mut c, "new").await, bulk("v"));
    assert_eq!(load_status(&mut c).await, status("ok", "1"));
    let kept = files_in(&dir).pop().unwrap();
    let kept = dir.join(kept);
    files.insert(0, "README.txt".to_owned());
    assert_eq!(files_in(&kept), files);
    assert_eq!(std::fs::read(kept.join(&damaged.file)).unwrap(), bad);

    let repaired = temp_data_dir("repaired");
    std::fs::remove_dir(&repaired).unwrap();
    std::fs::rename(&kept, &repaired).unwrap();
    std::fs::write(repaired.join(&damaged.file), good).unwrap();
    assert_loads(repaired, 2, KEYS, "v").await;
    assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
    assert_eq!(load_status(&mut c).await, status("ok", "0"));
    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A delta only says which keys have changed. After something that concerns a whole database, the next save
/// writes everything, unless that database is small.
#[tokio::test(flavor = "current_thread")]
async fn a_flush_or_a_swap_is_in_the_next_snapshot() {
    // What happens, how many files with changes the next save writes, and how many keys there are in both
    // databases in the end.
    let cases = [
        ("FLUSHALL", 0, [2, 0]),
        ("FLUSHDB", 0, [2, 3]),
        ("SWAPDB 0 1", 0, [5, 200]),
        ("SELECT 1,FLUSHDB,SELECT 0", 3, [202, 0]),
    ];
    for (commands, files, keys) in cases {
        let dir = temp_data_dir("delta-flush");
        let port = free_port();
        let server = run_persist_server_with_deltas_for_test(port, 3, dir.clone());
        let mut c = connect_retry(port).await;
        for i in 0..200 {
            set(&mut c, &format!("large:{i}"), "v").await;
        }
        assert_eq!(cmd(&mut c, &["SELECT", "1"]).await, b"+OK\r\n");
        for i in 0..3 {
            set(&mut c, &format!("small:{i}"), "v").await;
        }
        assert_eq!(cmd(&mut c, &["SELECT", "0"]).await, b"+OK\r\n");
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        assert_eq!(count_delta_files(&dir), 0);

        for command in commands.split(',') {
            let words: Vec<&str> = command.split(' ').collect();
            assert_eq!(cmd(&mut c, &words).await, b"+OK\r\n");
        }
        set(&mut c, "next", "v").await;
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        assert_eq!(count_delta_files(&dir), files, "{commands}");
        // After that it goes on with deltas in any case.
        set(&mut c, "last", "v").await;
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        assert_eq!(count_delta_files(&dir), files + 3, "{commands}");
        drop(c);
        server.shutdown_and_join().unwrap();

        let server = run_persist_server_with_deltas_for_test(port, 3, dir.clone());
        let mut c = connect_retry(port).await;
        for (db, keys) in ["0", "1"].into_iter().zip(keys) {
            assert_eq!(cmd(&mut c, &["SELECT", db]).await, b"+OK\r\n");
            let size = String::from_utf8(cmd1(&mut c, "DBSIZE").await).unwrap();
            assert_eq!(size, format!(":{keys}\r\n"), "{commands}, database {db}");
        }
        drop(c);
        server.shutdown_and_join().unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// A save takes the list of what has changed since the one before. If it fails, nobody has that list any more, so the
/// next one writes everything.
#[tokio::test(flavor = "current_thread")]
async fn what_a_failed_save_had_to_save_is_in_the_next_one() {
    let dir = temp_data_dir("delta-failed");
    let port = free_port();
    let server = run_persist_server_with_deltas_for_test(port, 3, dir.clone());
    let mut c = connect_retry(port).await;
    // Each save comes after one more key. Whether it works, and how many files with changes there are after it.
    let saves = [(true, 0), (true, 3), (false, 3), (true, 0), (true, 3)];
    for (i, (works, files)) in saves.into_iter().enumerate() {
        set(&mut c, &format!("k{i}"), "v").await;
        let in_the_way = dir.join("dump.manifest.tmp");
        if !works {
            std::fs::create_dir_all(in_the_way.join("x")).unwrap();
        }
        let reply = cmd1(&mut c, "SAVE").await;
        assert_eq!(reply == b"+OK\r\n", works, "save {i}: {reply:?}");
        assert_eq!(count_delta_files(&dir), files, "save {i}");
        std::fs::remove_dir_all(&in_the_way).ok();
    }
    drop(c);
    server.shutdown_and_join().unwrap();
    assert_loads(dir, 2, 5, "v").await;
}

/// Count the committed delta files (`dump-shard-<n>-<base>-delta-<epoch>.icsd`) present in `dir`.
fn count_delta_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().ends_with(".icsd"))
        .count()
}

/// #676 INCREMENTAL DELTA SNAPSHOTS end to end: with `snapshot_deltas` on, the first save is a full
/// BASE and subsequent saves write DELTAS of only the mutated keys; a restart reconstructs the
/// keyspace by folding the delta chain onto the base (later PUTs win, TOMBSTONEs remove, untouched
/// base keys survive). Also proves the post-boot RE-BASE (a fresh process owes a base before it may
/// delta again, so no write since load is skipped) and a delta appended onto that re-based generation.
#[tokio::test(flavor = "current_thread")]
async fn delta_snapshots_base_then_delta_reload_merges_chain() {
    let dir = temp_data_dir("delta-chain");
    let port = free_port();

    // -- Boot 1: base save, then two delta saves. --
    {
        let server = run_persist_server_with_deltas_for_test(port, 3, dir.clone());
        let mut c = connect_retry(port).await;
        // Ten keys at generation 0, then a BASE save (the first save is always a base).
        for i in 0..10 {
            set(&mut c, &format!("k{i}"), &format!("v{i}-g0")).await;
        }
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        assert!(
            dir.join("dump.manifest").exists(),
            "base manifest committed"
        );
        assert_eq!(
            count_delta_files(&dir),
            0,
            "the first save is a base -> no delta files yet"
        );
        let ls_base = cmd1(&mut c, "LASTSAVE").await;

        // Round A: overwrite k0, DELETE k1 (a tombstone), add a brand-new k10. SAVE -> delta 1.
        set(&mut c, "k0", "v0-g1").await;
        assert_eq!(cmd(&mut c, &["DEL", "k1"]).await, b":1\r\n");
        set(&mut c, "k10", "v10-new").await;
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        assert!(
            count_delta_files(&dir) >= 1,
            "a delta save wrote at least one .icsd delta file: found {}",
            count_delta_files(&dir)
        );
        let ls_delta = cmd1(&mut c, "LASTSAVE").await;
        assert!(
            ls_delta.starts_with(b":") && ls_delta != b":0\r\n",
            "LASTSAVE stamped on the delta save too: {ls_delta:?} (base was {ls_base:?})"
        );

        // Round B: overwrite k2 and k0 again (k0's latest value must win on reload). SAVE -> delta 2.
        set(&mut c, "k2", "v2-g2").await;
        set(&mut c, "k0", "v0-g2").await;
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // -- Boot 2: reload folds base + delta 1 + delta 2 into the merged keyspace. --
    {
        let server = run_persist_server_with_deltas_for_test(port, 3, dir.clone());
        let mut c = connect_retry(port).await;
        // k0: last write (v0-g2) wins across the chain.
        assert_eq!(get_raw(&mut c, "k0").await, bulk("v0-g2"), "k0 latest wins");
        // k1: tombstoned in delta 1 -> gone.
        assert_eq!(get_raw(&mut c, "k1").await, b"$-1\r\n", "k1 tombstoned");
        // k2: overwritten in delta 2.
        assert_eq!(get_raw(&mut c, "k2").await, bulk("v2-g2"), "k2 delta value");
        // k3..k9: untouched -> survive from the base.
        for i in 3..10 {
            assert_eq!(
                get_raw(&mut c, &format!("k{i}")).await,
                bulk(&format!("v{i}-g0")),
                "k{i} survives from the base"
            );
        }
        // k10: created only in delta 1.
        assert_eq!(
            get_raw(&mut c, "k10").await,
            bulk("v10-new"),
            "k10 from delta"
        );
        // 10 base keys - k1 deleted + k10 added = 10.
        assert_eq!(cmd1(&mut c, "DBSIZE").await, b":10\r\n", "merged key count");

        // The FIRST save after a fresh boot must RE-BASE (dirty tracking was not armed for writes
        // since load), so add a key and SAVE: this is a base, re-establishing the generation.
        set(&mut c, "k11", "v11-new").await;
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        // Round C: a delta ON the re-based generation (overwrite k3). SAVE -> delta.
        set(&mut c, "k3", "v3-g3").await;
        assert_eq!(cmd1(&mut c, "SAVE").await, b"+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    // -- Boot 3: the re-based base + its delta reload correctly. --
    {
        let server = run_persist_server_with_deltas_for_test(port, 3, dir.clone());
        let mut c = connect_retry(port).await;
        assert_eq!(
            get_raw(&mut c, "k0").await,
            bulk("v0-g2"),
            "k0 survives re-base"
        );
        assert_eq!(get_raw(&mut c, "k1").await, b"$-1\r\n", "k1 stays deleted");
        assert_eq!(
            get_raw(&mut c, "k3").await,
            bulk("v3-g3"),
            "k3 round-C delta"
        );
        assert_eq!(
            get_raw(&mut c, "k11").await,
            bulk("v11-new"),
            "k11 in re-base"
        );
        assert_eq!(
            cmd1(&mut c, "DBSIZE").await,
            b":11\r\n",
            "count after re-base + delta"
        );
        drop(c);
        server.shutdown_and_join().unwrap();
    }

    std::fs::remove_dir_all(&dir).ok();
}

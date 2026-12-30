// SPDX-License-Identifier: MIT OR Apache-2.0
//! Graceful-shutdown acceptance tests (#139, SHUTDOWN.md): the `SHUTDOWN [NOSAVE|SAVE]` command and
//! the SIGTERM/SIGINT save-on-exit drain.
//!
//! SHUTDOWN exits the process, so the EXIT paths (SHUTDOWN NOSAVE / SHUTDOWN SAVE / signal save-on-
//! exit) are driven against the REAL compiled binary as a SUBPROCESS (so the test process survives):
//! we boot `ironcache`, drive RESP over a socket, trigger the stop, and assert the process exits 0
//! and the snapshot is (or is not) written, then RESTART on the same data_dir to prove a SAVE-on-
//! exit reloads. The NON-exiting refusal paths (the auth gate, a bad modifier, a forced SAVE with no
//! data_dir) are driven IN-PROCESS against `run_server` (the server must stay up), mirroring the
//! persistence integration tests.

use ironcache::test_support::{
    run_persist_server_with_auth_for_test, run_server_for_test, runtime,
};
use ironcache_runtime::test_ports::free_port;
use std::io::{Read as _, Write as _};
use std::net::TcpStream as StdTcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    shutdown_is_bounded_with_active_subscribers,
    writes_that_were_acknowledged_during_a_stop_are_saved,
);

/// A throwaway temp directory unique to the test + process for the snapshot files.
fn temp_data_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("ic-shutdown-it-{tag}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// ---------------------------------------------------------------------------
// IN-PROCESS refusal-path helpers (the server must STAY UP, so no exit here).
// ---------------------------------------------------------------------------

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

/// Encode + send an arbitrary command (each arg a bulk string) and return its raw reply.
async fn cmd(client: &mut TcpStream, args: &[&str]) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    client.write_all(frame.as_bytes()).await.unwrap();
    let mut buf = [0u8; 512];
    let n = client.read(&mut buf).await.unwrap();
    buf[..n].to_vec()
}

/// SHUTDOWN is AUTH-GATED exactly like SAVE (#139 mirrors the persistence H2 gate): an
/// UNAUTHENTICATED client with `requirepass` set gets `-NOAUTH` and the server DOES NOT shut down --
/// it keeps serving (a following command still works), and no snapshot is written.
#[tokio::test(flavor = "current_thread")]
async fn shutdown_is_auth_gated_and_server_stays_up() {
    let dir = temp_data_dir("authgate");
    let port = free_port();
    let server = run_persist_server_with_auth_for_test(port, 2, dir.clone(), "s3cr3t");
    let mut c = connect_retry(port).await;

    // UNAUTHENTICATED SHUTDOWN (every form) -> NOAUTH; the process is still alive.
    let noauth = b"-NOAUTH Authentication required.\r\n".to_vec();
    assert_eq!(
        cmd(&mut c, &["SHUTDOWN"]).await,
        noauth,
        "bare SHUTDOWN NOAUTH"
    );
    assert_eq!(
        cmd(&mut c, &["SHUTDOWN", "NOSAVE"]).await,
        noauth,
        "SHUTDOWN NOSAVE NOAUTH"
    );
    assert_eq!(
        cmd(&mut c, &["SHUTDOWN", "SAVE"]).await,
        noauth,
        "SHUTDOWN SAVE NOAUTH"
    );
    // The server is still up: AUTH then PING succeeds (it did not shut down).
    assert_eq!(cmd(&mut c, &["AUTH", "s3cr3t"]).await, b"+OK\r\n");
    assert_eq!(
        cmd(&mut c, &["PING"]).await,
        b"+PONG\r\n",
        "server still serving"
    );
    // And no snapshot was written by the rejected SHUTDOWNs.
    assert!(
        !dir.join("dump.manifest").exists(),
        "an unauthenticated SHUTDOWN writes no snapshot"
    );

    drop(c);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A bad SHUTDOWN modifier is `-ERR syntax error` and does NOT shut the server down; a forced
/// `SHUTDOWN SAVE` with NO data_dir (persistence off) is an error (it cannot honor the save) and
/// ALSO does not shut down. The server keeps serving in both cases.
#[tokio::test(flavor = "current_thread")]
async fn shutdown_refusals_keep_the_server_up() {
    let port = free_port();
    let server = run_server_for_test(port, 2); // no data_dir -> persistence OFF.
    let mut c = connect_retry(port).await;

    // A bad modifier -> syntax error, server stays up.
    assert_eq!(
        cmd(&mut c, &["SHUTDOWN", "BOGUS"]).await,
        b"-ERR syntax error\r\n"
    );
    // A forced SAVE with no data_dir cannot be honored -> error (Redis errors rather than exit over
    // unwritten data), server stays up.
    let reply = cmd(&mut c, &["SHUTDOWN", "SAVE"]).await;
    assert!(
        reply.starts_with(b"-ERR Errors trying to SHUTDOWN"),
        "SHUTDOWN SAVE with no data_dir errors: {:?}",
        String::from_utf8_lossy(&reply)
    );
    // The server is still serving after both refusals.
    assert_eq!(cmd(&mut c, &["PING"]).await, b"+PONG\r\n");

    drop(c);
    server.shutdown_and_join().unwrap();
}

/// #543 REGRESSION: graceful shutdown must be BOUNDED even with active pub/sub subscribers. Each
/// SUBSCRIBE / PSUBSCRIBE connection leaves its per-connection serve loop PARKED on the subscribe-
/// mode idle wait -- the exact state that, before the fix, had no `select!` arm a graceful stop
/// woke, so `shutdown_and_join` blocked on the parked shard-thread join until the drain grace (an
/// ops hang on a real SIGTERM). Now the first shard wakes all connections when the server is about to
/// stop, and a parked subscriber closes at once. We drive the join on a SEPARATE thread
/// behind a HARD `recv_timeout` so a regression FAILS FAST here instead of hanging the whole suite.
#[tokio::test(flavor = "current_thread")]
async fn shutdown_is_bounded_with_active_subscribers() {
    let port = free_port();
    let server = run_server_for_test(port, 4); // multi-shard: subscribers spread across cores.

    // A dozen subscriber connections (plain SUBSCRIBE + pattern PSUBSCRIBE), round-robined across
    // the 4 shards, each parked in the subscribe-mode idle wait. Held open for the whole test so
    // the point is proven: shutdown must NOT wait on them.
    let mut subs = Vec::new();
    for i in 0..6 {
        let mut c = connect_retry(port).await;
        let reply = cmd(&mut c, &["SUBSCRIBE", &format!("chan-{i}")]).await;
        assert!(
            reply.starts_with(b"*") || reply.starts_with(b">"),
            "SUBSCRIBE confirmation: {:?}",
            String::from_utf8_lossy(&reply)
        );
        subs.push(c);
    }
    for i in 0..6 {
        let mut c = connect_retry(port).await;
        let reply = cmd(&mut c, &["PSUBSCRIBE", &format!("pat-{i}-*")]).await;
        assert!(
            reply.starts_with(b"*") || reply.starts_with(b">"),
            "PSUBSCRIBE confirmation: {:?}",
            String::from_utf8_lossy(&reply)
        );
        subs.push(c);
    }
    // Let the subscriptions register on their home shards and the serve loops settle into the wait.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Join on a dedicated thread (`ShardSet` is `Send`) so a hang trips a bounded `recv_timeout`
    // rather than wedging the suite. The `recv_timeout` returning `Ok` IS the assertion that
    // `shutdown_and_join` completed within the 2s bound (no wall-clock read is needed here, keeping
    // this test off the determinism seam / ADR-0003); a timeout means it hung on a parked subscriber.
    let (tx, rx) = std::sync::mpsc::channel();
    let joiner = std::thread::spawn(move || {
        server.shutdown_and_join().unwrap();
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(2)).expect(
        "#543: shutdown_and_join must return within 2s with active subscribers, not hang on a \
         parked subscriber serve loop",
    );
    joiner.join().unwrap();

    // The subscriber sockets stayed open across the whole shutdown (dropped only now): the fix
    // closed them from the server side promptly instead of the join waiting on them.
    drop(subs);
}

// ---------------------------------------------------------------------------
// SUBPROCESS exit-path helpers (the binary EXITS, so the test process survives).
// ---------------------------------------------------------------------------

/// Spawn the REAL compiled `ironcache` binary on `127.0.0.1:port`, optionally with persistence
/// (`data_dir`) and a save policy (`interval_secs`). Returns the child handle.
fn spawn_binary(port: u16, data_dir: Option<&std::path::Path>, interval_secs: u64) -> Child {
    binary(port, data_dir, interval_secs)
        .spawn()
        .expect("failed to spawn ironcache binary")
}

/// The command that [`spawn_binary`] runs, for tests that want to change it first.
fn binary(port: u16, data_dir: Option<&std::path::Path>, interval_secs: u64) -> Command {
    binary_with_shards(port, data_dir, interval_secs, "2")
}

/// [`binary`] with this number of shards.
fn binary_with_shards(
    port: u16,
    data_dir: Option<&std::path::Path>,
    interval_secs: u64,
    shards: &str,
) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ironcache"));
    cmd.arg("server")
        .arg("--bind")
        .arg("127.0.0.1")
        .arg("--port")
        .arg(port.to_string())
        .arg("--shards")
        .arg(shards)
        // Metrics endpoint is default-on (127.0.0.1:9091) since #555; this test does not exercise
        // it and several subprocesses run in parallel, so disable it explicitly to avoid a shared
        // ops-port bind conflict (a bind failure is a hard boot error).
        .arg("--metrics-addr")
        .arg("off")
        .env("IRONCACHE_RUNTIME", runtime().name())
        // Do not read the conventional /etc config path in CI.
        .env_remove("IRONCACHE_DATA_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(dir) = data_dir {
        cmd.env("IRONCACHE_DATA_DIR", dir);
        cmd.env("IRONCACHE_SAVE_INTERVAL_SECS", interval_secs.to_string());
        // Save on every tick / exit regardless of dirty count, so the policy is unambiguous.
        cmd.env("IRONCACHE_SAVE_MIN_CHANGES", "0");
    }
    cmd
}

/// Connect to the subprocess with retries (it binds asynchronously after spawn).
fn connect_blocking(port: u16) -> StdTcpStream {
    for _ in 0..200 {
        if let Ok(s) = StdTcpStream::connect(("127.0.0.1", port)) {
            let _ = s.set_nodelay(true);
            // Only for a server that never answers. A busy machine can take a few seconds.
            let _ = s.set_read_timeout(Some(Duration::from_secs(30)));
            return s;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("subprocess never came up on port {port}");
}

/// Send one command (bulk-string args) and read one reply.
fn send_cmd(s: &mut StdTcpStream, args: &[&str]) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    s.write_all(frame.as_bytes()).unwrap();
    let mut buf = [0u8; 512];
    let n = s.read(&mut buf).unwrap_or(0);
    buf[..n].to_vec()
}

/// Send a command that triggers a clean process exit (SHUTDOWN); the connection drops on exit, so we
/// ignore any read result. Then wait (bounded) for the child to exit and return its status.
fn shutdown_and_wait(
    mut child: Child,
    s: &mut StdTcpStream,
    args: &[&str],
) -> std::process::ExitStatus {
    // Best-effort: send the frame. The server exits and closes the socket, so the write may error.
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    let _ = s.write_all(frame.as_bytes());
    let _ = s.flush();
    // Poll for exit up to a generous bound (well inside the drain grace window).
    for _ in 0..200 {
        if let Ok(Some(status)) = child.try_wait() {
            return status;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let _ = child.kill();
    panic!("child did not exit after SHUTDOWN {args:?}");
}

/// `SHUTDOWN NOSAVE` exits the process CLEANLY (status 0) and, with persistence OFF, writes no file.
#[test]
fn shutdown_nosave_exits_clean_no_save() {
    let port = free_port();
    let child = spawn_binary(port, None, 0);
    let mut s = connect_blocking(port);
    // Sanity: it serves before the stop.
    assert_eq!(send_cmd(&mut s, &["PING"]), b"+PONG\r\n");
    let status = shutdown_and_wait(child, &mut s, &["SHUTDOWN", "NOSAVE"]);
    assert!(status.success(), "SHUTDOWN NOSAVE exits 0, got {status:?}");
}

/// `SHUTDOWN NOSAVE` exits clean EVEN with a save policy configured -- and writes NO snapshot
/// (NOSAVE suppresses the save even when one is configured).
#[test]
fn shutdown_nosave_suppresses_save_even_with_policy() {
    let dir = temp_data_dir("nosave-policy");
    let port = free_port();
    let child = spawn_binary(port, Some(&dir), 3600); // a save policy IS configured.
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["SET", "k", "v"]), b"+OK\r\n");
    let status = shutdown_and_wait(child, &mut s, &["SHUTDOWN", "NOSAVE"]);
    assert!(status.success(), "exits 0, got {status:?}");
    assert!(
        !dir.join("dump.manifest").exists(),
        "SHUTDOWN NOSAVE wrote no snapshot despite a save policy"
    );
    std::fs::remove_dir_all(&dir).ok();
}

/// `SHUTDOWN SAVE` (persistence ON) writes a snapshot then exits 0; a RESTART on the same data_dir
/// reloads the saved keyspace (the durability round-trip the persistence story needs on exit).
#[test]
fn shutdown_save_writes_snapshot_then_restart_reloads() {
    let dir = temp_data_dir("save");
    let port = free_port();

    // Boot 1: populate, SHUTDOWN SAVE (no periodic policy -> SAVE forces the save anyway).
    let child = spawn_binary(port, Some(&dir), 0);
    let mut s = connect_blocking(port);
    for i in 0..20 {
        assert_eq!(
            send_cmd(&mut s, &["SET", &format!("k{i}"), &format!("v{i}")]),
            b"+OK\r\n"
        );
    }
    let status = shutdown_and_wait(child, &mut s, &["SHUTDOWN", "SAVE"]);
    assert!(status.success(), "SHUTDOWN SAVE exits 0, got {status:?}");
    assert!(
        dir.join("dump.manifest").exists(),
        "SHUTDOWN SAVE committed a snapshot"
    );

    // Boot 2: a fresh process on the same data_dir reloads the keyspace.
    let port2 = free_port();
    let child2 = spawn_binary(port2, Some(&dir), 0);
    let mut s2 = connect_blocking(port2);
    for i in 0..20 {
        let v = format!("v{i}");
        assert_eq!(
            send_cmd(&mut s2, &["GET", &format!("k{i}")]),
            format!("${}\r\n{v}\r\n", v.len()).into_bytes(),
            "k{i} reloaded after SHUTDOWN SAVE + restart"
        );
    }
    let status2 = shutdown_and_wait(child2, &mut s2, &["SHUTDOWN", "NOSAVE"]);
    assert!(status2.success());
    std::fs::remove_dir_all(&dir).ok();
}

/// Bare `SHUTDOWN` with a SAVE POLICY configured saves on exit (a save point is configured); a
/// restart reloads. This is the same default a SIGTERM-driven stop resolves.
#[test]
fn bare_shutdown_with_policy_saves_on_exit() {
    let dir = temp_data_dir("bare-policy");
    let port = free_port();

    let child = spawn_binary(port, Some(&dir), 3600); // a save policy IS configured.
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["SET", "kept", "yes"]), b"+OK\r\n");
    let status = shutdown_and_wait(child, &mut s, &["SHUTDOWN"]);
    assert!(status.success(), "bare SHUTDOWN exits 0, got {status:?}");
    assert!(
        dir.join("dump.manifest").exists(),
        "bare SHUTDOWN with a save policy saved on exit"
    );

    let port2 = free_port();
    let child2 = spawn_binary(port2, Some(&dir), 3600);
    let mut s2 = connect_blocking(port2);
    assert_eq!(send_cmd(&mut s2, &["GET", "kept"]), b"$3\r\nyes\r\n");
    let status2 = shutdown_and_wait(child2, &mut s2, &["SHUTDOWN", "NOSAVE"]);
    assert!(status2.success());
    std::fs::remove_dir_all(&dir).ok();
}

/// SIGTERM drives the GRACEFUL stop: a configured save policy -> save-on-exit fires, the process
/// exits 0, and a restart reloads. (The signal handler turns SIGTERM into a controlled shutdown +
/// save, not an abrupt in-handler exit.)
#[cfg(unix)]
#[test]
fn sigterm_graceful_save_on_exit_then_restart_reloads() {
    let dir = temp_data_dir("sigterm");
    let port = free_port();

    let mut child = spawn_binary(port, Some(&dir), 3600); // a save policy IS configured.
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["SET", "sig", "term"]), b"+OK\r\n");
    drop(s);

    // Send SIGTERM and wait (bounded) for the graceful stop to save + exit 0.
    let pid = child.id() as i32;
    // SAFETY: kill(2) with a valid pid + SIGTERM; the child is our own spawned process.
    unsafe {
        libc::kill(pid, libc::SIGTERM);
    }
    let mut exited = None;
    for _ in 0..400 {
        if let Ok(Some(status)) = child.try_wait() {
            exited = Some(status);
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let status = exited.unwrap_or_else(|| {
        let _ = child.kill();
        panic!("child did not exit after SIGTERM");
    });
    assert!(
        status.success(),
        "SIGTERM graceful stop exits 0, got {status:?}"
    );
    assert!(
        dir.join("dump.manifest").exists(),
        "SIGTERM with a save policy saved on exit"
    );

    // Restart reloads the SIGTERM-saved data.
    let port2 = free_port();
    let child2 = spawn_binary(port2, Some(&dir), 3600);
    let mut s2 = connect_blocking(port2);
    assert_eq!(send_cmd(&mut s2, &["GET", "sig"]), b"$4\r\nterm\r\n");
    let status2 = shutdown_and_wait(child2, &mut s2, &["SHUTDOWN", "NOSAVE"]);
    assert!(status2.success());
    std::fs::remove_dir_all(&dir).ok();
}

/// #676 HOL-BLOCK-FIX REGRESSION GUARD: SIGTERM save-on-exit must NOT drop a REMOTE (sibling) shard's
/// partition. The fix runs `__ICSAVE` OFF the drain loop in STEADY STATE (so the loop keeps serving
/// cross-shard hops during a save), but INLINE on the graceful-shutdown window -- a detached spawn
/// there would be cancelled when the shutdown window returns at its ~120ms idle gap, silently failing
/// the final save for any per-shard dump over ~120ms and losing writes since the last snapshot. The
/// pre-fix single-key sigterm test can't see this (a 1-key dump is microseconds). This populates BOTH
/// of the (`--shards 2`) shards with a real ~10MB keyspace so shard 1's dump is non-trivial, SIGTERMs,
/// and asserts the restart reloads the FULL keyspace -- a dropped remote partition shows as DBSIZE < n.
#[test]
fn sigterm_save_on_exit_preserves_remote_shard_partition() {
    let dir = temp_data_dir("sigterm-multishard");
    let port = free_port();
    let mut child = spawn_binary(port, Some(&dir), 3600); // --shards 2 + save policy on.
    let n = 10_000usize;
    let val = "x".repeat(1024); // ~10MB total -> ~5MB per shard, a non-trivial sibling dump.
    {
        let mut s = connect_blocking(port);
        for k in 0..n {
            let key = format!("k:{k}");
            assert_eq!(
                send_cmd(&mut s, &["SET", &key, &val]),
                b"+OK\r\n",
                "populate SET {key}"
            );
        }
        assert_eq!(
            send_cmd(&mut s, &["DBSIZE"]),
            format!(":{n}\r\n").into_bytes(),
            "all {n} keys populated across both shards"
        );
        drop(s);
    }

    // SIGTERM -> graceful save-on-exit (fans `__ICSAVE` to the sibling shard) -> exit 0.
    let pid = child.id() as i32;
    // SAFETY: kill(2) with our own spawned child's pid + SIGTERM.
    unsafe {
        libc::kill(pid, libc::SIGTERM);
    }
    let mut exited = None;
    for _ in 0..800 {
        if let Ok(Some(status)) = child.try_wait() {
            exited = Some(status);
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let status = exited.unwrap_or_else(|| {
        let _ = child.kill();
        panic!("child did not exit after SIGTERM");
    });
    assert!(
        status.success(),
        "SIGTERM graceful stop exits 0, got {status:?}"
    );
    assert!(
        dir.join("dump.manifest").exists(),
        "save-on-exit committed a manifest"
    );

    // Restart: the FULL keyspace must reload -- BOTH shards, not just the home shard. A remote
    // partition dropped by a cancelled save-on-exit (the regression) shows as DBSIZE < n here.
    let port2 = free_port();
    let child2 = spawn_binary(port2, Some(&dir), 3600);
    let mut s2 = connect_blocking(port2);
    assert_eq!(
        send_cmd(&mut s2, &["DBSIZE"]),
        format!(":{n}\r\n").into_bytes(),
        "restart reloaded the FULL keyspace (no remote-shard partition dropped on save-on-exit)"
    );
    // Spot-check keys spread across the keyspace (both shards) are present (EXISTS -> small reply).
    for k in (0..n).step_by(997) {
        let key = format!("k:{k}");
        assert_eq!(
            send_cmd(&mut s2, &["EXISTS", &key]),
            b":1\r\n",
            "sample key {key} reloaded"
        );
    }
    let status2 = shutdown_and_wait(child2, &mut s2, &["SHUTDOWN", "NOSAVE"]);
    assert!(status2.success());
    std::fs::remove_dir_all(&dir).ok();
}

// ---------------------------------------------------------------------------
// The save before the end: nothing that was acknowledged is lost, or the exit code says so.
// ---------------------------------------------------------------------------

/// Send `signal` to our own child.
#[cfg(unix)]
fn send_signal(child: &Child, signal: i32) {
    // SAFETY: kill(2) on a process that this test has started and not waited for yet.
    unsafe {
        libc::kill(child.id() as i32, signal);
    }
}

/// Wait until the child has ended by itself, for a minute at the most.
#[cfg(unix)]
fn wait_for_exit(child: &mut Child) -> std::process::ExitStatus {
    for _ in 0..2400 {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let _ = child.kill();
    panic!("the server did not end");
}

/// Start the server again on `dir`, ask for `args`, and end it without saving.
#[cfg(unix)]
fn ask_after_restart(dir: &std::path::Path, args: &[&str]) -> String {
    let port = free_port();
    let child = spawn_binary(port, Some(dir), 0);
    let mut s = connect_blocking(port);
    let reply = send_cmd(&mut s, args);
    shutdown_and_wait(child, &mut s, &["SHUTDOWN", "NOSAVE"]);
    String::from_utf8(reply).unwrap()
}

/// Send a command and do not wait for the reply.
#[cfg(unix)]
fn send_only(s: &mut StdTcpStream, line: &str) {
    s.write_all(line.as_bytes()).unwrap();
    s.write_all(b"\r\n").unwrap();
}

/// Whether the last save has worked, as INFO says it.
#[cfg(unix)]
fn last_save_status(s: &mut StdTcpStream) -> String {
    send_only(s, "INFO persistence");
    let mut info = Vec::new();
    while !info.ends_with(b"\r\n\r\n") {
        let mut buf = [0u8; 4096];
        let n = s.read(&mut buf).unwrap();
        assert!(n > 0, "the server is gone");
        info.extend_from_slice(&buf[..n]);
    }
    let info = String::from_utf8(info).unwrap();
    let status = info
        .lines()
        .find_map(|l| l.strip_prefix("rdb_last_bgsave_status:"));
    status.expect("INFO has this field").to_owned()
}

/// Shard 0 makes the save when the server stops, and it may be busy at that moment. The other shard has
/// to wait for it.
#[cfg(unix)]
#[test]
fn a_slow_command_on_shard_0_does_not_lose_the_save_at_sigterm() {
    let dir = temp_data_dir("busy-host");
    let port = free_port();
    let mut child = spawn_binary(port, Some(&dir), 3600);
    // Connections go to the shards in turn, so the first one is on shard 0.
    let mut on_shard_0 = connect_blocking(port);
    for i in 0..100 {
        let key = format!("k{i}");
        assert_eq!(send_cmd(&mut on_shard_0, &["SET", &key, "v"]), b"+OK\r\n");
    }
    send_only(&mut on_shard_0, "DEBUG SLEEP 1");
    std::thread::sleep(Duration::from_millis(100));
    send_signal(&child, libc::SIGTERM);
    let status = wait_for_exit(&mut child);
    assert!(status.success(), "{status:?}");
    assert_eq!(ask_after_restart(&dir, &["DBSIZE"]), ":100\r\n");
    std::fs::remove_dir_all(&dir).ok();
}

/// A transaction that has begun when the server stops ends up in the snapshot as a whole, also if it still
/// has to wait for another one. After that, none begins.
#[cfg(unix)]
#[test]
fn a_stop_in_the_middle_of_a_transaction_saves_all_of_it_or_nothing() {
    let key = |shard: usize, prefix: &str| {
        (0..u32::MAX)
            .map(|i| format!("{prefix}{i}"))
            .find(|key| ironcache_server::Layout::ranges(2).shard_of(key.as_bytes()) == shard)
            .unwrap()
    };
    // The first two transactions both set the first of these, so the second one has to wait.
    let (of_both, of_first, of_second) = (key(1, "both"), key(0, "first"), key(0, "second"));
    let of_late = [key(1, "late"), key(0, "late")];
    for by_command in [false, true] {
        let dir = temp_data_dir("mid-transaction");
        let port = free_port();
        let mut child = spawn_binary(port, Some(&dir), 0);
        // Connections go to the shards in turn. Shard 0 makes the save, so it must not be the one that
        // sleeps.
        let mut stopping = connect_blocking(port);
        let mut running = connect_blocking(port);
        let mut waiting = connect_blocking(port);
        let _on_shard_1 = connect_blocking(port);
        let mut late = connect_blocking(port);
        // It has written on shard 1 when the stop begins, and not yet on shard 0.
        for line in [
            "MULTI",
            &format!("SET {of_both} 1"),
            "DEBUG SLEEP 0.8",
            &format!("SET {of_first} 1"),
            "EXEC",
        ] {
            send_only(&mut running, line);
        }
        std::thread::sleep(Duration::from_millis(200));
        // This one has to wait for it, and gets its turn after the stop has begun.
        for line in [
            "MULTI",
            &format!("SET {of_both} 2"),
            &format!("SET {of_second} 2"),
            "EXEC",
        ] {
            send_only(&mut waiting, line);
        }
        std::thread::sleep(Duration::from_millis(200));
        if by_command {
            send_only(&mut stopping, "SHUTDOWN");
        } else {
            send_signal(&child, libc::SIGTERM);
        }
        std::thread::sleep(Duration::from_millis(200));
        // And this one comes too late. (Should the server be gone already, that is as good.)
        let [one, other] = &of_late;
        let lines = format!("MULTI\r\nSET {one} 3\r\nSET {other} 3\r\nEXEC\r\n");
        let _ = late.write_all(lines.as_bytes());
        assert!(wait_for_exit(&mut child).success(), "{by_command}");
        assert_eq!(
            ask_after_restart(&dir, &["MGET", &of_both, &of_first, &of_second, one, other]),
            "*5\r\n$1\r\n2\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n$-1\r\n",
            "with SHUTDOWN: {by_command}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A data_dir is all it takes for the save before the end, for a signal as well as for `SHUTDOWN`.
#[cfg(unix)]
#[test]
fn a_data_dir_without_a_save_interval_is_saved_at_the_end() {
    for sigterm in [true, false] {
        let dir = temp_data_dir(&format!("no-interval-{sigterm}"));
        let port = free_port();
        let mut child = spawn_binary(port, Some(&dir), 0);
        let mut s = connect_blocking(port);
        assert_eq!(send_cmd(&mut s, &["SET", "kept", "yes"]), b"+OK\r\n");
        let status = if sigterm {
            send_signal(&child, libc::SIGTERM);
            wait_for_exit(&mut child)
        } else {
            shutdown_and_wait(child, &mut s, &["SHUTDOWN"])
        };
        assert!(status.success(), "sigterm {sigterm}: {status:?}");
        assert_eq!(
            ask_after_restart(&dir, &["GET", "kept"]),
            "$3\r\nyes\r\n",
            "sigterm {sigterm}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// With this setting the server does not start if nothing of its snapshot can be loaded. The files stay as
/// they are.
#[cfg(unix)]
#[test]
fn a_server_that_must_not_start_empty_ends_with_an_error() {
    let dir = temp_data_dir("not-empty");
    let manifest = dir.join("dump.manifest");
    std::fs::write(&manifest, b"damaged").unwrap();
    let mut child = binary(free_port(), Some(&dir), 0)
        .env("IRONCACHE_REFUSE_EMPTY_START_ON_VERSION_MISMATCH", "1")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let status = wait_for_exit(&mut child);
    let mut log = String::new();
    child.stderr.unwrap().read_to_string(&mut log).unwrap();
    assert_eq!(status.code(), Some(1), "{log}");
    assert!(log.contains("refusing to boot: "), "{log}");
    assert_eq!(std::fs::read(&manifest).unwrap(), b"damaged");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_dir_all(&dir).ok();
}

/// If the save fails, a signal still ends the server, but with an error in the log and in the exit code.
/// `SHUTDOWN` answers with the error, and the server goes on as before.
#[cfg(unix)]
#[test]
fn a_failed_save_at_the_end_is_not_a_clean_exit() {
    let dir = temp_data_dir("fails");
    // The manifest cannot be written while there is a folder in the place of its temporary file.
    std::fs::create_dir_all(dir.join("dump.manifest.tmp")).unwrap();
    let port = free_port();
    let child = binary(port, Some(&dir), 3600)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["SET", "k", "1"]), b"+OK\r\n");

    let reply = String::from_utf8(send_cmd(&mut s, &["SHUTDOWN"])).unwrap();
    assert!(
        reply.starts_with("-ERR Errors trying to SHUTDOWN"),
        "{reply:?}"
    );
    assert_eq!(send_cmd(&mut s, &["SET", "k", "2"]), b"+OK\r\n");

    send_signal(&child, libc::SIGTERM);
    let output = child.wait_with_output().unwrap();
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{log}");
    assert!(log.contains("STOPPED WITHOUT SAVING"), "{log}");
    std::fs::remove_dir_all(&dir).ok();
}

/// Running out of time is a failure, too, whether another shard is stuck or shard 0 itself.
#[cfg(unix)]
#[test]
fn a_save_at_the_end_that_takes_too_long_is_not_a_clean_exit() {
    for stuck in [0, 1] {
        let dir = temp_data_dir(&format!("too-long-{stuck}"));
        let port = free_port();
        let mut child = binary(port, Some(&dir), 3600)
            .env("IRONCACHE_SHUTDOWN_SAVE_TIMEOUT_SECS", "1")
            .spawn()
            .unwrap();
        // One connection on each of the two shards.
        let mut conns = [connect_blocking(port), connect_blocking(port)];
        assert_eq!(send_cmd(&mut conns[0], &["SET", "k", "v"]), b"+OK\r\n");
        assert_eq!(send_cmd(&mut conns[1], &["PING"]), b"+PONG\r\n");
        send_only(&mut conns[stuck], "DEBUG SLEEP 20");
        std::thread::sleep(Duration::from_millis(100));
        send_signal(&child, libc::SIGTERM);
        let status = wait_for_exit(&mut child);
        assert_eq!(status.code(), Some(1), "shard {stuck} is stuck");
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// If the disk has everything already, a stop does not write it once more. That is no reason for concern.
#[cfg(unix)]
#[test]
fn a_stop_right_after_a_save_has_nothing_to_save() {
    let dir = temp_data_dir("saved-already");
    let port = free_port();
    let mut child = binary(port, Some(&dir), 3600)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = std::io::BufReader::new(child.stderr.take().unwrap());
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["SET", "k", "v"]), b"+OK\r\n");
    assert_eq!(send_cmd(&mut s, &["SAVE"]), b"+OK\r\n");
    let manifest = std::fs::read(dir.join("dump.manifest")).unwrap();
    send_signal(&child, libc::SIGTERM);
    read_log_until(&mut log, "nothing has changed since the last save");
    read_log_until(&mut log, "ironcache: everything is saved");
    let status = wait_for_exit(&mut child);
    assert!(status.success(), "{status:?}");
    assert_eq!(std::fs::read(dir.join("dump.manifest")).unwrap(), manifest);
    assert_eq!(ask_after_restart(&dir, &["GET", "k"]), "$1\r\nv\r\n");
    std::fs::remove_dir_all(&dir).ok();
}

/// If a `SHUTDOWN` runs out of time, the server stays up and takes writes again. The save goes on like
/// any other in the background, or it turns out that there is nothing to save.
#[cfg(unix)]
#[test]
fn after_a_shutdown_that_takes_too_long_the_server_goes_on() {
    for is_saved in [false, true] {
        let dir = temp_data_dir(&format!("stays-up-{is_saved}"));
        let port = free_port();
        let child = binary(port, Some(&dir), 0)
            .env("IRONCACHE_SHUTDOWN_SAVE_TIMEOUT_SECS", "1")
            .spawn()
            .unwrap();
        let mut on_shard_0 = connect_blocking(port);
        let mut on_shard_1 = connect_blocking(port);
        assert_eq!(send_cmd(&mut on_shard_0, &["SET", "k", "v"]), b"+OK\r\n");
        assert_eq!(send_cmd(&mut on_shard_1, &["PING"]), b"+PONG\r\n");
        if is_saved {
            assert_eq!(send_cmd(&mut on_shard_0, &["SAVE"]), b"+OK\r\n");
        }
        let mut in_multi = connect_blocking(port);
        assert_eq!(send_cmd(&mut in_multi, &["MULTI"]), b"+OK\r\n");
        let queued = send_cmd(&mut in_multi, &["SET", "k", "v2"]);
        assert_eq!(queued, b"+QUEUED\r\n");
        send_only(&mut on_shard_1, "DEBUG SLEEP 2");
        std::thread::sleep(Duration::from_millis(100));

        send_only(&mut on_shard_0, "SHUTDOWN");
        std::thread::sleep(Duration::from_millis(300));
        // Writes are refused. For its client a transaction is over after that, so it has to be over here.
        let refused = send_cmd(&mut in_multi, &["EXEC"]);
        assert!(refused.starts_with(b"-EXECABORT"), "{refused:?}");
        assert_eq!(send_cmd(&mut in_multi, &["PING"]), b"+PONG\r\n");
        let mut reply = [0; 512];
        let len = on_shard_0.read(&mut reply).unwrap();
        let reply = String::from_utf8_lossy(&reply[..len]);
        assert!(
            reply.starts_with("-ERR Errors trying to SHUTDOWN"),
            "{reply:?}"
        );
        // It counts as failed until it is finished after all.
        assert_eq!(last_save_status(&mut on_shard_0), "err");
        if !is_saved {
            assert_eq!(send_cmd(&mut on_shard_0, &["SET", "k2", "v"]), b"+OK\r\n");
        }
        while last_save_status(&mut on_shard_0) == "err" {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_ne!(send_cmd(&mut on_shard_0, &["LASTSAVE"]), b":0\r\n");
        shutdown_and_wait(child, &mut on_shard_0, &["SHUTDOWN", "NOSAVE"]);
        assert_eq!(ask_after_restart(&dir, &["GET", "k"]), "$1\r\nv\r\n");
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// A server that has something to save, but can't begin with that for some seconds, because a shard is busy. It has got a
/// SIGTERM. Also returns its log.
#[cfg(unix)]
fn stopping(dir: &std::path::Path, seconds: u32) -> (Child, impl std::io::BufRead) {
    let port = free_port();
    let mut child = binary(port, Some(dir), 3600)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = std::io::BufReader::new(child.stderr.take().unwrap());
    let mut on_shard_0 = connect_blocking(port);
    let mut on_shard_1 = connect_blocking(port);
    assert_eq!(send_cmd(&mut on_shard_0, &["SET", "k", "v"]), b"+OK\r\n");
    assert_eq!(send_cmd(&mut on_shard_1, &["PING"]), b"+PONG\r\n");
    send_only(&mut on_shard_1, &format!("DEBUG SLEEP {seconds}"));
    std::thread::sleep(Duration::from_millis(100));
    send_signal(&child, libc::SIGTERM);
    read_log_until(&mut log, "ironcache: shutting down");
    // It takes a moment until it waits for the next signal.
    std::thread::sleep(Duration::from_millis(500));
    (child, log)
}

/// Somebody else stops the server as well, or a wrapper passes on a signal that the server has got already.
#[cfg(unix)]
#[test]
fn more_than_one_sigterm_does_not_cut_off_the_save() {
    let dir = temp_data_dir("sigterms");
    let (mut child, mut log) = stopping(&dir, 2);
    for _ in 0..2 {
        send_signal(&child, libc::SIGTERM);
        read_log_until(&mut log, "SIGTERM while the server is stopping already");
    }
    read_log_until(&mut log, "ironcache: everything is saved");
    let status = wait_for_exit(&mut child);
    assert!(status.success(), "{status:?}");
    assert_eq!(ask_after_restart(&dir, &["GET", "k"]), "$1\r\nv\r\n");
    std::fs::remove_dir_all(&dir).ok();
}

/// Whoever presses Ctrl-C while the server is stopping does not want to wait. But then it is no clean exit.
#[cfg(unix)]
#[test]
fn an_interrupt_during_the_save_is_not_a_clean_exit() {
    let dir = temp_data_dir("interrupt");
    let (mut child, mut log) = stopping(&dir, 20);
    send_signal(&child, libc::SIGINT);
    read_log_until(&mut log, "SIGINT while the server is stopping");
    let status = wait_for_exit(&mut child);
    assert_eq!(status.code(), Some(1));
    std::fs::remove_dir_all(&dir).ok();
}

/// Write keys `<writer>:0`, `<writer>:1` and so on in pipelines until the server refuses or goes away.
/// Returns how many were acknowledged.
#[cfg(unix)]
fn write_until_refused(port: u16, writer: usize, started: &std::sync::Barrier) -> usize {
    use std::fmt::Write as _;
    const PIPELINE: usize = 16;
    let mut s = connect_blocking(port);
    let mut acknowledged = 0;
    let mut round = 0;
    loop {
        let mut commands = String::new();
        for i in 0..PIPELINE {
            write!(commands, "SET {writer}:{} v\r\n", round * PIPELINE + i).unwrap();
        }
        if s.write_all(commands.as_bytes()).is_err() {
            return acknowledged;
        }
        let mut replies = Vec::new();
        let mut buf = [0u8; 4096];
        while replies.split(|b| *b == b'\n').count() <= PIPELINE {
            match s.read(&mut buf) {
                Ok(n) if n > 0 => replies.extend_from_slice(&buf[..n]),
                _ => break,
            }
        }
        let ok = String::from_utf8(replies)
            .unwrap()
            .split_inclusive("\r\n")
            .take_while(|reply| *reply == "+OK\r\n")
            .count();
        acknowledged += ok;
        if ok < PIPELINE {
            return acknowledged;
        }
        round += 1;
        if round == 20 {
            started.wait();
        }
    }
}

/// Clients write while the server stops. Whatever they got an `OK` for is there after the restart, and
/// steady traffic does not keep the server from stopping.
#[cfg(unix)]
#[test]
fn writes_that_were_acknowledged_during_a_stop_are_saved() {
    const WRITERS: usize = 6;
    for sigterm in [true, false] {
        let dir = temp_data_dir(&format!("traffic-{sigterm}"));
        let port = free_port();
        let mut child = spawn_binary(port, Some(&dir), 3600);
        let mut admin = connect_blocking(port);
        let started = std::sync::Barrier::new(WRITERS + 1);
        let acknowledged: Vec<usize> = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|writer| {
                    let started = &started;
                    scope.spawn(move || write_until_refused(port, writer, started))
                })
                .collect();
            started.wait();
            if sigterm {
                send_signal(&child, libc::SIGTERM);
            } else {
                send_only(&mut admin, "SHUTDOWN");
            }
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let status = wait_for_exit(&mut child);
        assert!(status.success(), "sigterm {sigterm}: {status:?}");

        let port = free_port();
        let child = spawn_binary(port, Some(&dir), 0);
        let mut s = connect_blocking(port);
        let mut lost = 0;
        for (writer, count) in acknowledged.iter().enumerate() {
            let keys: Vec<String> = (0..*count).map(|i| format!("{writer}:{i}")).collect();
            for keys in keys.chunks(500) {
                let mut args = vec!["EXISTS"];
                args.extend(keys.iter().map(String::as_str));
                let reply = String::from_utf8(send_cmd(&mut s, &args)).unwrap();
                let found: usize = reply[1..].trim().parse().unwrap();
                lost += keys.len() - found;
            }
        }
        assert_eq!(lost, 0, "sigterm {sigterm}, acknowledged: {acknowledged:?}");
        shutdown_and_wait(child, &mut s, &["SHUTDOWN", "NOSAVE"]);
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// Clients move elements between lists while `SHUTDOWN` fails again and again. With four shards the two
/// lists of a client are never on the same one, so a move takes several steps. None in the middle is
/// refused, or the element would be lost.
#[cfg(unix)]
#[test]
fn an_element_on_its_way_to_another_shard_is_not_lost() {
    const MOVERS: usize = 12;
    let dir = temp_data_dir("moves");
    // The manifest cannot be written while there is a folder in the place of its temporary file.
    std::fs::create_dir_all(dir.join("dump.manifest.tmp")).unwrap();
    let port = free_port();
    let child = binary_with_shards(port, Some(&dir), 0, "4")
        .spawn()
        .unwrap();
    let mut admin = connect_blocking(port);
    for mover in 0..MOVERS {
        let added = send_cmd(&mut admin, &["RPUSH", &format!("todo:{mover}"), "x", "y"]);
        assert_eq!(added, b":2\r\n");
    }
    let over = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        for mover in 0..MOVERS {
            let over = &over;
            scope.spawn(move || {
                let mut s = connect_blocking(port);
                let (mut from, mut to) = (format!("todo:{mover}"), format!("doing:{mover}"));
                while !over.load(std::sync::atomic::Ordering::Relaxed) {
                    if send_cmd(&mut s, &["LMOVE", &from, &to, "LEFT", "RIGHT"]) == b"$-1\r\n" {
                        std::mem::swap(&mut from, &mut to);
                    }
                }
            });
        }
        for _ in 0..40 {
            let reply = send_cmd(&mut admin, &["SHUTDOWN"]);
            assert!(reply.starts_with(b"-ERR Errors trying to SHUTDOWN"));
            std::thread::sleep(Duration::from_millis(10));
        }
        over.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    let mut left = 0;
    for mover in 0..MOVERS {
        for list in [format!("todo:{mover}"), format!("doing:{mover}")] {
            let reply = String::from_utf8(send_cmd(&mut admin, &["LLEN", &list])).unwrap();
            left += reply[1..].trim().parse::<usize>().unwrap();
        }
    }
    assert_eq!(left, 2 * MOVERS);
    shutdown_and_wait(child, &mut admin, &["SHUTDOWN", "NOSAVE"]);
    std::fs::remove_dir_all(&dir).ok();
}

/// Read the log of a server up to the line that has `text` in it.
#[cfg(unix)]
fn read_log_until(log: &mut impl std::io::BufRead, text: &str) {
    let mut line = String::new();
    while !line.contains(text) {
        line.clear();
        let length = log.read_line(&mut line).unwrap();
        assert_ne!(length, 0, "the server ended without {text:?} in the log");
    }
}

/// `systemctl reload` sends a hangup, and so does a terminal when it is closed. Without TLS there is
/// nothing to read again, and the server just goes on.
#[cfg(unix)]
#[test]
fn a_hangup_does_not_end_a_server_without_tls() {
    let port = free_port();
    let mut child = binary(port, None, 0)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = std::io::BufReader::new(child.stderr.take().unwrap());
    read_log_until(&mut log, "ironcache: ready");
    for _ in 0..2 {
        send_signal(&child, libc::SIGHUP);
        read_log_until(&mut log, "SIGHUP received");
    }
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["PING"]), b"+PONG\r\n");
    let status = shutdown_and_wait(child, &mut s, &["SHUTDOWN", "NOSAVE"]);
    assert!(status.success(), "{status:?}");
}

/// The log can go away while the server runs: a terminal is closed, a disk is full. Then its lines are
/// lost, but the server goes on, and it saves before it ends.
#[cfg(unix)]
#[test]
fn a_log_that_cannot_be_written_does_not_end_the_server() {
    let dir = temp_data_dir("no-log");
    let port = free_port();
    let mut child = binary(port, Some(&dir), 0)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = std::io::BufReader::new(child.stderr.take().unwrap());
    read_log_until(&mut log, "so this server starts empty");
    read_log_until(&mut log, "ironcache: ready");
    drop(log);

    // Both signals make the server write to its log.
    send_signal(&child, libc::SIGHUP);
    let mut s = connect_blocking(port);
    assert_eq!(send_cmd(&mut s, &["SET", "k", "v"]), b"+OK\r\n");
    send_signal(&child, libc::SIGTERM);
    let status = wait_for_exit(&mut child);
    assert!(status.success(), "{status:?}");
    assert_eq!(ask_after_restart(&dir, &["GET", "k"]), "$1\r\nv\r\n");
    std::fs::remove_dir_all(&dir).ok();
}

/// The main thread does not wait for signals while it runs a live upgrade. A stop that comes then is not
/// forgotten.
#[cfg(unix)]
#[test]
fn a_signal_is_not_lost_while_nobody_waits_for_it() {
    use ironcache::serve::{SignalOutcome, Signals, wait_for_signal};
    let mut signals = Signals::new().unwrap();
    for _ in 0..2 {
        // SAFETY: raise(2) in our own process, which catches this signal now.
        unsafe {
            libc::raise(libc::SIGUSR1);
        }
        let outcome = wait_for_signal(Some(&mut signals), None);
        assert_eq!(outcome, SignalOutcome::LiveUpgrade);
    }
}

/// While a live upgrade is going on, a stop calls it off, and then the server stops. Another SIGUSR1 has no
/// effect.
#[cfg(unix)]
#[test]
fn a_stop_ends_what_the_main_thread_is_doing() {
    use ironcache::serve::{SignalOutcome, Signals, wait_for_signal};
    let mut signals = Signals::new().unwrap();
    let told = signals.run_unless_stopped(|mut stopped| async move {
        // SAFETY: raise(2) in our own process, which catches both signals now.
        unsafe {
            libc::raise(libc::SIGUSR1);
            libc::raise(libc::SIGTERM);
        }
        stopped.wait_for(|stopped| *stopped).await.is_ok()
    });
    assert!(told);
    let outcome = wait_for_signal(Some(&mut signals), None);
    assert_eq!(outcome, SignalOutcome::Shutdown);
}

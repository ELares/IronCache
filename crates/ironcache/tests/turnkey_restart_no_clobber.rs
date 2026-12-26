// SPDX-License-Identifier: MIT OR Apache-2.0
//! A cluster that is started again keeps everything that was changed since its beginning.
//!
//! A new cluster begins with the slots of its configuration (`src/turnkey_bootstrap.rs`). A node that has just been
//! started again has its log, but does not know yet what of it is decided, so for a moment the cluster looks new to it.
//! If it leads the cluster in this moment, it proposes that beginning once more. This must have no effect. Otherwise
//! every slot that was moved since then would go back to the node that had it at first.
//!
//! It takes real processes to test that: all nodes have to forget everything that is not in their logs. So three of
//! them form a cluster, slot 0 moves from the node that the configuration gives it to (node 0) to node 2, and then all
//! of them are killed and started again, several times.

mod common;

use common::port_for_node;
use std::fs::OpenOptions;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const ID0: &str = "0000000000000000000000000000000000000000";
const ID1: &str = "1111111111111111111111111111111111111111";
const ID2: &str = "2222222222222222222222222222222222222222";

/// How often all of them are killed. Whether the next leader looks at the wrong moment is a matter of luck. (That it
/// does no harm then is also tested with certainty, in `config_sm.rs`.)
const COLD_RESTART_CYCLES: usize = 4;

/// A throwaway per-node data dir (durable Raft log lives here, so a restart recovers it).
fn node_data_dir(tag: &str, idx: usize) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ic-turnkey-restart-{tag}-{}-n{idx}",
        std::process::id()
    ));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Write a per-node TOML config with the FULL shipped 3-node topology (declared slots), this node's
/// announce id + data_dir. The keyspace save policy is left off (we write no keys), and the default
/// `raft_snapshot_threshold` (1024) is kept, so the few committed entries never become a snapshot:
/// the nodes would know them at once then.
fn write_node_config(dir: &Path, self_id: &str, ports: [u16; 3]) -> PathBuf {
    let cfg = format!(
        r#"# SPDX-License-Identifier: MIT OR Apache-2.0
bind = "127.0.0.1"
port = {self_port}
shards = 1
cluster_enabled = true
cluster_mode = "raft"
cluster_announce_id = "{self_id}"
data_dir = "{data_dir}"
min_replicas_to_write = 0

[[cluster_topology.nodes]]
id = "{ID0}"
host = "127.0.0.1"
port = {p0}
slots = [[0, 5460]]

[[cluster_topology.nodes]]
id = "{ID1}"
host = "127.0.0.1"
port = {p1}
slots = [[5461, 10922]]

[[cluster_topology.nodes]]
id = "{ID2}"
host = "127.0.0.1"
port = {p2}
slots = [[10923, 16383]]
"#,
        self_port = port_for_id(self_id, ports),
        self_id = self_id,
        data_dir = dir.display(),
        ID0 = ID0,
        ID1 = ID1,
        ID2 = ID2,
        p0 = ports[0],
        p1 = ports[1],
        p2 = ports[2],
    );
    let path = dir.join("ironcache.toml");
    std::fs::write(&path, cfg).unwrap();
    path
}

/// The client port for a node's announce id (index 0/1/2 -> ports[0/1/2]).
fn port_for_id(id: &str, ports: [u16; 3]) -> u16 {
    match id {
        ID0 => ports[0],
        ID1 => ports[1],
        ID2 => ports[2],
        other => panic!("unknown id {other}"),
    }
}

/// Spawn the REAL compiled `ironcache` binary with the given TOML config. The config carries the
/// bind/port/topology, so only `--config` is passed. `IRONCACHE_*` env is cleared so a stray env
/// (or the conventional /etc path) cannot leak in. What it logs is added to the file next to its config.
fn spawn_node(config_path: &Path) -> Child {
    let log = config_path.with_extension("log");
    let log = OpenOptions::new().create(true).append(true).open(log);
    let log = log.unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ironcache"));
    cmd.arg("server")
        .arg("--config")
        .arg(config_path)
        // Metrics endpoint is default-on (127.0.0.1:9091) since #555; several nodes run at once and
        // this test does not exercise it, so disable it to avoid a shared ops-port bind conflict.
        .arg("--metrics-addr")
        .arg("off")
        .env_remove("IRONCACHE_DATA_DIR")
        .env_remove("IRONCACHE_CLUSTER_MODE")
        .env_remove("IRONCACHE_CLUSTER_ENABLED")
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    cmd.spawn().expect("failed to spawn ironcache binary")
}

/// Connect to a subprocess with retries (it binds asynchronously after spawn).
fn connect_blocking(port: u16) -> TcpStream {
    for _ in 0..400 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)) {
            let _ = s.set_nodelay(true);
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            return s;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("subprocess never came up on port {port}");
}

/// Send one command (bulk-string args) and read one reply as a string.
fn send_cmd(s: &mut TcpStream, args: &[&str]) -> String {
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    s.write_all(frame.as_bytes()).unwrap();
    let mut buf = [0u8; 4096];
    let n = s.read(&mut buf).unwrap_or(0);
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

/// The polling cadence between attempts (a coarse fixed sleep; `Duration`/`thread::sleep` are not
/// clock reads, so this stays inside the determinism invariant -- the test bounds waits by an
/// ATTEMPT COUNT, not by reading a wall clock, mirroring `shutdown.rs`).
const POLL_SLEEP: Duration = Duration::from_millis(100);
/// Max attempts for a convergence poll (~40s at `POLL_SLEEP`): generous for real process spawn +
/// election + bootstrap proposals across three TCP nodes.
const CONVERGE_ATTEMPTS: usize = 400;
/// Max attempts for a routing poll (~30s at `POLL_SLEEP`).
const ROUTE_ATTEMPTS: usize = 300;

/// Poll every node's `CLUSTER INFO` until all three report ok + 16384 slots + 3 known nodes, or the
/// attempt budget is exhausted. Then the error is what the first node says that does not. Reconnects per
/// poll so a node still coming up does not wedge the loop. Bounds the wait by an ATTEMPT COUNT (not a
/// wall-clock deadline) per the determinism invariant (ADR-0003).
fn wait_for_turnkey_convergence(ports: [u16; 3]) -> Result<(), String> {
    let mut last = String::new();
    for _ in 0..CONVERGE_ATTEMPTS {
        let mut all_ok = true;
        for (node, p) in ports.into_iter().enumerate() {
            let info = match TcpStream::connect(("127.0.0.1", p)) {
                Ok(mut s) => {
                    let _ = s.set_nodelay(true);
                    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                    send_cmd(&mut s, &["CLUSTER", "INFO"])
                }
                Err(why) => why.to_string(),
            };
            if !(info.contains("cluster_state:ok")
                && info.contains("cluster_slots_assigned:16384")
                && info.contains("cluster_known_nodes:3"))
            {
                last = format!("node {node}: {info}");
                all_ok = false;
                break;
            }
        }
        if all_ok {
            return Ok(());
        }
        std::thread::sleep(POLL_SLEEP);
    }
    Err(last)
}

/// Poll `GET key` on `s` until the reply starts with `expect`, or the attempt budget is exhausted.
/// Returns whether the expected reply was observed. Bounds by ATTEMPT COUNT (determinism invariant).
fn poll_get_until(s: &mut TcpStream, key: &str, expect: &str, attempts: usize) -> bool {
    for _ in 0..attempts {
        if send_cmd(s, &["GET", key]).starts_with(expect) {
            return true;
        }
        std::thread::sleep(POLL_SLEEP);
    }
    false
}

/// Kill a child with SIGKILL and reap it (no graceful drain -- a hard crash, the worst case for the
/// no-snapshot recovery path).
fn kill_hard(mut child: Child) {
    let _ = child.kill();
    let _ = child.wait();
}

/// Clean the three node data dirs.
fn clean_dirs(dirs: &[PathBuf]) {
    for d in dirs {
        std::fs::remove_dir_all(d).ok();
    }
}

// `too_many_lines` allowed: ONE end-to-end flow (form -> migrate -> kill -> restart -> assert
// survival), read in sequence over real subprocesses + sockets.
#[test]
#[allow(clippy::too_many_lines)]
fn runtime_slot_migration_survives_a_no_snapshot_restart_no_turnkey_clobber() {
    let ports = [port_for_node(), port_for_node(), port_for_node()];
    let dirs = [
        node_data_dir("dirs", 0),
        node_data_dir("dirs", 1),
        node_data_dir("dirs", 2),
    ];
    let ids = [ID0, ID1, ID2];
    let configs: Vec<PathBuf> = (0..3)
        .map(|i| write_node_config(&dirs[i], ids[i], ports))
        .collect();

    // Boot all three turnkey nodes. NOTHING is issued manually after this.
    let mut children: Vec<Option<Child>> = configs.iter().map(|c| Some(spawn_node(c))).collect();

    // Run the body in a closure so we ALWAYS tear down the children + dirs, even on a panic.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // ---- (1) TURNKEY CONVERGENCE.
        wait_for_turnkey_convergence(ports).expect(
            "TURNKEY: a fresh cluster from the shipped static topology must reach cluster_state:ok + \
             16384 slots + 3 known nodes with NO manual MEET/ADDSLOTS",
        );

        // ---- (2) RUNTIME MIGRATION. Move slot 0 (in node0's DECLARED block [0,5460]) to node2,
        // a NON-declared owner, via a committed runtime SETSLOT issued to any node (forwarded to the
        // leader). It must commit (+OK) and then ROUTE to node2 from a node that does not own it.
        let mut c1 = connect_blocking(ports[1]); // drive from node1 (not the moved-from/-to owner)
        let mut setslot_ok = false;
        for _ in 0..ROUTE_ATTEMPTS {
            if send_cmd(&mut c1, &["CLUSTER", "SETSLOT", "0", "NODE", ID2]).starts_with("+OK") {
                setslot_ok = true;
                break;
            }
            std::thread::sleep(POLL_SLEEP);
        }
        assert!(
            setslot_ok,
            "a runtime CLUSTER SETSLOT 0 NODE <node2> must commit through the log post-turnkey"
        );

        // A key in slot 0, requested on node1, must MOVED to NODE2 (the migrated owner), not node0
        // (the declared owner). We just need ANY key in slot 0; brute-force it.
        let key0 = key_in_slot(0);
        let expect_node2 = format!("-MOVED 0 127.0.0.1:{}", ports[2]);
        assert!(
            poll_get_until(&mut c1, &key0, &expect_node2, ROUTE_ATTEMPTS),
            "after the runtime migration, slot 0 must route to node2 (expected {expect_node2:?})"
        );
        drop(c1);

        // ---- (3) + (4) ALL OF THEM ARE KILLED AND STARTED AGAIN, SEVERAL TIMES.
        for cycle in 0..COLD_RESTART_CYCLES {
            for child in &mut children {
                if let Some(c) = child.take() {
                    kill_hard(c);
                }
            }
            // A few beats so the OS releases the listener + bus sockets before the restarts rebind.
            std::thread::sleep(Duration::from_millis(700));
            for (i, child) in children.iter_mut().enumerate() {
                *child = Some(spawn_node(&configs[i]));
            }

            // The cold-restarted cluster must converge again to ok/16384/3.
            if let Err(last) = wait_for_turnkey_convergence(ports) {
                panic!(
                    "cycle {cycle}: the cold-restarted cluster must re-converge to ok + 16384 slots + 3 \
                     known nodes, but {last}"
                );
            }

            // NO-CLOBBER: the runtime migration of slot 0 to node2 must SURVIVE the cold restart,
            // observed from node0 (slot 0's DECLARED owner) AND node1. A node knows of it a moment
            // after its start, so poll for the expected route.

            // (a) From node0 (slot 0's DECLARED owner): GET of a slot-0 key must MOVED to node2, NOT
            // serve locally (a local serve = node0 re-claimed slot 0 = clobbered back to static).
            let mut c0 = connect_blocking(ports[0]);
            assert!(
                poll_get_until(&mut c0, &key0, &expect_node2, ROUTE_ATTEMPTS),
                "NO-CLOBBER (cycle {cycle}): from node0 (slot 0's declared owner), slot 0 must STILL \
                 route to node2 (the runtime migration), expected {expect_node2:?}; a revert to the \
                 declared owner (node0) is the re-bootstrap data-loss regression"
            );

            // (b) From node1: same -- confirming the cluster view (not just node0's) was not clobbered.
            let mut c1 = connect_blocking(ports[1]);
            assert!(
                poll_get_until(&mut c1, &key0, &expect_node2, ROUTE_ATTEMPTS),
                "NO-CLOBBER (cycle {cycle}): from node1, slot 0 must STILL route to node2 after the \
                 restart, expected {expect_node2:?}"
            );

            // (c) STABILITY: re-check after a short quiet window (a few poll sleeps), so that nothing
            // that comes later in this cycle has changed it either.
            for _ in 0..10 {
                std::thread::sleep(POLL_SLEEP);
            }
            let still = send_cmd(&mut c0, &["GET", &key0]);
            assert!(
                still.starts_with(&expect_node2),
                "NO-CLOBBER (cycle {cycle}, stability): slot 0 must remain at node2 after a quiet \
                 window, got {still:?}"
            );
        }
    }));

    // Tear down every surviving child + the data dirs, then resurface a panic.
    for child in children.into_iter().flatten() {
        kill_hard(child);
    }
    if result.is_err() {
        for config in &configs {
            let log = std::fs::read_to_string(config.with_extension("log"));
            println!("{}:\n{}", config.display(), log.unwrap());
        }
    }
    clean_dirs(&dirs);

    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

/// Brute-force a short key whose CRC16-derived slot equals `target`. Mirrors the cluster key-slot
/// hashing the server uses, computed here so the test stays free of the protocol crate's exact API
/// surface (it only needs SOME key that lands in the target slot).
fn key_in_slot(target: u16) -> String {
    for i in 0..1_000_000u32 {
        let k = format!("k{i}");
        if ironcache_protocol::key_slot(k.as_bytes()) == target {
            return k;
        }
    }
    panic!("no key found whose slot is {target}");
}

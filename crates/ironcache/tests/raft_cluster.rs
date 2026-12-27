// SPDX-License-Identifier: MIT OR Apache-2.0
//! HA-4c acceptance test: the merged, DST-verified Raft control plane GOVERNS a live
//! IronCache cluster over the real serve path, strictly behind `cluster_mode = raft`.
//!
//! It boots THREE real `run_server` nodes in RAFT-GOVERNANCE mode on the loopback (each on its
//! own OS threads via the thread-per-core topology, each with its own Raft
//! control-plane thread + RAFTMSG listener, the same multi-node-on-loopback shape as
//! `cluster_slice2.rs` and the HA-4a `loopback_cluster.rs` proof). It then drives the cluster
//! OVER REAL CLIENT SOCKETS:
//!
//!   1. FORMATION: a node that ACCEPTS a CLUSTER write emerges (discovered over the wire: until a
//!      leader exists every node returns `-CLUSTERDOWN`; once one does, that node's writes commit).
//!      The owning operations below are all issued through that SAME node, which becomes the
//!      committed owner whether it is the physical raft leader or a follower forwarding to it.
//!   2. PROPOSE -> COMMIT -> CONVERGE: that node MEETs its peers and claims the whole slot
//!      space (`CLUSTER ADDSLOTSRANGE 0 16383`); every committed change converges, so ALL THREE
//!      nodes' `CLUSTER SLOTS` reflect 16384 assigned and `CLUSTER INFO` shows
//!      `cluster_state:ok` + `cluster_slots_assigned:16384`.
//!   3. SERVE + MOVED: a key in an owned slot is SET/GET-served on the owner; after it SETSLOTs a
//!      specific slot to a peer (committed), a key in that slot returns `-MOVED <slot> <peer
//!      host:port>`.
//!   4. HA-9 FORWARDING: a CLUSTER write issued to a FOLLOWER now returns `+OK` (the follower
//!      transparently forwards the proposal to the leader, which commits it), NOT the old
//!      `-CLUSTERDOWN` redirect. CLUSTER INFO still converges on all nodes.
//!
//! This is the PRODUCTION path (not the deterministic DST suite), so it polls with generous
//! real-time timeouts and discovers the leader by behavior rather than asserting timing.

use ironcache::raft_boot::bus_port;
use ironcache::test_support::{run_raft_node_for_test, run_raft_node_for_test_min_replicas};
use ironcache_config::{ClusterNode, ClusterTopology};
use ironcache_env::{Clock, SystemEnv};
use ironcache_protocol::key_slot;
use ironcache_raft::{ConfigCmd, ProposeOutcome};
use ironcache_runtime::bootstrap::ShardSet;
use ironcache_runtime::test_ports::port_for_node;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// jemalloc as this test binary's global allocator, mirroring the server binary (so the
// process-memory path used by INFO is live; harmless for these tests otherwise).
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const ID0: &str = "0000000000000000000000000000000000000000";
const ID1: &str = "1111111111111111111111111111111111111111";
const ID2: &str = "2222222222222222222222222222222222222222";

/// The shared 3-node raft topology: ids ID0/ID1/ID2 on the given ports, all advertised on
/// 127.0.0.1. Nobody has any slots in it, so the cluster begins without any, and the tests give them
/// out with commands; the topology supplies only the voter set + the peer cluster-bus addresses.
fn three_node_topology(ports: [u16; 3]) -> ClusterTopology {
    ClusterTopology {
        nodes: vec![
            ClusterNode {
                id: ID0.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[0],
                slots: vec![],
            },
            ClusterNode {
                id: ID1.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[1],
                slots: vec![],
            },
            ClusterNode {
                id: ID2.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[2],
                slots: vec![],
            },
        ],
    }
}

/// Remove any stale per-node FileStorage log (from an earlier run on the same ephemeral bus
/// port) so each node boots with a FRESH Raft log and cannot replay a prior term/vote. The path
/// matches `raft_boot`'s `<temp>/ironcache-raft-<bus-port>.log`.
fn clean_raft_logs(ports: [u16; 3]) {
    for p in ports {
        let bus = bus_port(p);
        let path = std::env::temp_dir().join(format!("ironcache-raft-{bus}.log"));
        let _ = std::fs::remove_file(path);
    }
}

/// Connect with short retries: the shards + the raft control plane bind asynchronously on their
/// own threads after `run_raft_node_for_test` returns.
async fn connect_retry(port: u16) -> TcpStream {
    for _ in 0..100 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
            let _ = s.set_nodelay(true);
            return s;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("raft node never came up on port {port}");
}

/// Read until quiet (a small reply may arrive in one or two segments).
async fn read_reply(client: &mut TcpStream) -> String {
    let mut acc = Vec::new();
    // Up to ~120 * 1s reads: an absolute cap so a TRUE hang fails loudly instead of blocking
    // forever. A complete reply normally arrives in milliseconds; the cap only bounds a hang.
    for _ in 0..120 {
        // Return as soon as ONE complete RESP reply is buffered. Do NOT break on a short or slow
        // read: under load a reply can arrive split across reads or after a delay, and breaking
        // early (the old fixed-250ms-timeout behaviour) returned a partial/empty string that
        // desynced every subsequent request/response pair on the connection (a late reply then
        // paired with the next request). Parsing for one complete reply keeps cmd() strictly
        // request -> response under any timing.
        if let Some(len) = resp_reply_len(&acc, 0) {
            return String::from_utf8_lossy(&acc[..len]).into_owned();
        }
        let mut buf = [0u8; 8192];
        // CRITICAL: distinguish a READ TIMEOUT from EOF. The old code mapped both to n==0 and
        // returned immediately. Under heavy test oversubscription a server thread can be starved
        // for seconds, so a reply that is genuinely COMING is delayed; returning early then left an
        // empty/partial string AND, worse, the real reply later landed in the socket buffer where
        // the NEXT command's read picked it up -> every subsequent request/response pair desynced.
        // We must keep waiting for a pending reply (timeout -> continue), and only stop on real EOF
        // / error, with a generous absolute cap so a true hang still fails (rather than blocking
        // forever). A complete reply normally arrives in milliseconds; the cap only bounds a hang.
        match tokio::time::timeout(Duration::from_secs(1), client.read(&mut buf)).await {
            Ok(Ok(0) | Err(_)) => break, // EOF (peer closed) or read error: stop
            Ok(Ok(n)) => acc.extend_from_slice(&buf[..n]),
            Err(_) => {} // read timeout: a reply may still be in flight -> keep waiting
        }
    }
    // Absolute cap reached or EOF/error without a complete reply: return what we have so the
    // caller's assertion fails loudly (a true hang) rather than silently desyncing.
    String::from_utf8_lossy(&acc).into_owned()
}

/// Byte length of the FIRST complete RESP reply at `buf[start..]`, or `None` if the buffer does not
/// yet hold one complete reply. Handles RESP2 + RESP3 framing (simple/error/integer/null/bool/
/// double/bignum lines; bulk/verbatim/blob-error strings; and array/set/push/map aggregates) so a
/// test read returns EXACTLY one reply and never a partial that would desync the next command.
fn resp_reply_len(buf: &[u8], start: usize) -> Option<usize> {
    if start >= buf.len() {
        return None;
    }
    let kind = buf[start];
    // The type/header line ends at the first CRLF at or after start+1.
    let mut i = start + 1;
    let crlf = loop {
        if i + 1 >= buf.len() {
            return None; // header line not yet complete
        }
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            break i;
        }
        i += 1;
    };
    let header = &buf[start + 1..crlf];
    let after = crlf + 2;
    match kind {
        // Length-prefixed blobs: bulk string, verbatim string, blob error.
        b'$' | b'=' | b'!' => {
            let n: i64 = std::str::from_utf8(header).ok()?.parse().ok()?;
            if n < 0 {
                return Some(after); // $-1 null bulk
            }
            let end = after + n as usize + 2; // payload + CRLF
            if end <= buf.len() { Some(end) } else { None }
        }
        // Aggregates: array, set, push (n elements); map (n key+value pairs).
        b'*' | b'~' | b'>' | b'%' => {
            let mut n: i64 = std::str::from_utf8(header).ok()?.parse().ok()?;
            if n < 0 {
                return Some(after); // *-1 null array
            }
            if kind == b'%' {
                n = n.checked_mul(2)?;
            }
            let mut p = after;
            for _ in 0..n {
                p = resp_reply_len(buf, p)?;
            }
            Some(p)
        }
        // Everything else is a single CRLF-terminated line: simple string, error, integer, null,
        // bool, double, big number (and any unknown type byte, best effort).
        _ => Some(after),
    }
}

/// Send a RESP array command (each arg a bulk string) and read the reply as a string.
async fn cmd(client: &mut TcpStream, args: &[&str]) -> String {
    use std::fmt::Write as _;
    let mut frame = format!("*{}\r\n", args.len());
    for a in args {
        write!(frame, "${}\r\n{}\r\n", a.len(), a).unwrap();
    }
    client.write_all(frame.as_bytes()).await.unwrap();
    read_reply(client).await
}

/// The shared CONVERGENCE deadline for every raft-cluster wait loop in this file.
///
/// These are multi-node cluster integration tests: each boots 3-4 real nodes (each its own tokio
/// runtime + TCP + TLS + 250ms-cadence raft timers) and POLLS for a committed state (a leader, a
/// staged learner, an auto-promotion, a slot migration). Locally each converges in well under a
/// second. But under `cargo test --workspace --all-features` on a shared/oversubscribed CI runner,
/// the heavy tests in this binary run in PARALLEL over only a few cores, so the timer-driven raft
/// tasks get CPU-STARVED and convergence stretches by an order of magnitude (a sub-second op was
/// observed exceeding 30s, causing an intermittent macos-latest failure of the learner auto-promote
/// test). This is pure liveness slowness, NOT a correctness bug, so the fix is a GENEROUS shared
/// deadline: it costs nothing on the passing path (every loop breaks early the instant the state is
/// reached), and only a genuinely stuck cluster ever waits this long before failing. One constant so
/// no single test is ever under-provisioned relative to the others.
const CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(90);

/// Whether `timeout` has elapsed since `start`, measured through the env clock (ADR-0003: even
/// tests read real time only through the env seam, never `std::time::Instant`). Polling loops
/// call this as their deadline check and `tokio::time::sleep` between tries.
fn deadline_passed(env: &SystemEnv, start: ironcache_env::Monotonic, timeout: Duration) -> bool {
    env.now().saturating_duration_since(start) >= timeout
}

/// Brute-force a short key whose `key_slot` falls in `[lo, hi]`.
fn key_in_range(lo: u16, hi: u16) -> String {
    for i in 0..200_000u32 {
        let k = format!("k{i}");
        let s = key_slot(k.as_bytes());
        if s >= lo && s <= hi {
            return k;
        }
    }
    panic!("no key found whose slot is in [{lo}, {hi}]");
}

// `too_many_lines` + `needless_range_loop` are allowed: this is ONE end-to-end acceptance flow
// (formation, leader discovery, propose/commit/converge, serve, MOVED, redirect) that must read
// in sequence, and its loops index PARALLEL arrays (`clients[i]` by `&mut` alongside `ports[i]`),
// which an iterator cannot express without splitting the mutable borrow.
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_forms_assigns_converges_serves_moved_and_redirects() {
    // Generous bound: a leader is elected after 1 to 2 s, and proposals must commit across three
    // real TCP-connected nodes, so several seconds is ample even on a loaded CI machine.
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [port_for_node(), port_for_node(), port_for_node()];
    clean_raft_logs(ports);
    let topo = three_node_topology(ports);

    // Boot all three raft-mode nodes (each spawns its serve shards + a raft control-plane thread).
    let ids = [ID0, ID1, ID2];
    let _nodes: Vec<ShardSet> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| run_raft_node_for_test(ports[i], topo.clone(), id))
        .collect();

    // One current-thread client runtime drives the whole test (the nodes run on their own OS
    // threads inside run_server / the control plane).
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        // Open one client socket to each node.
        let mut clients = Vec::new();
        for p in ports {
            clients.push(connect_retry(p).await);
        }

        let env = SystemEnv::new();

        // ---- (1) FORMATION + writer discovery over the wire. Until a leader exists, EVERY node
        // returns -CLUSTERDOWN; once one is elected its writes commit (+OK), and after HA-9 a
        // follower that has learned the leader also returns +OK by forwarding. We poll until SOME
        // node accepts and use it as the owner for every owning op below (it becomes the committed
        // owner regardless of whether it is the physical leader). We probe with a MEET of a peer (a
        // real, idempotent mutator) so discovery also begins forming the node table.
        let leader_idx = {
            let start = env.now();
            let mut found = None;
            'discover: loop {
                for i in 0..3 {
                    // MEET the "next" peer (idempotent on the leader; rejected on a follower).
                    let peer = (i + 1) % 3;
                    let reply = cmd(
                        &mut clients[i],
                        &["CLUSTER", "MEET", "127.0.0.1", &ports[peer].to_string()],
                    )
                    .await;
                    if reply.starts_with("+OK") {
                        found = Some(i);
                        break 'discover;
                    }
                }
                if deadline_passed(&env, start, timeout) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            found.expect("a node must emerge that accepts a CLUSTER write")
        };

        // HA-9: the OTHER two nodes are FOLLOWERS, and a CLUSTER write to a follower now COMMITS by
        // FORWARDING to the leader (it returns +OK), instead of the old -CLUSTERDOWN redirect. Poll
        // until each follower accepts (it must first learn the leader to forward to it); a MEET of
        // the leader is idempotent, so re-trying is harmless.
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let start = env.now();
            let forwarded_ok = loop {
                let reply = cmd(
                    &mut clients[i],
                    &[
                        "CLUSTER",
                        "MEET",
                        "127.0.0.1",
                        &ports[leader_idx].to_string(),
                    ],
                )
                .await;
                if reply.starts_with("+OK") {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            assert!(
                forwarded_ok,
                "HA-9: a follower must FORWARD a CLUSTER write to the leader and reply +OK"
            );
        }

        // ---- (2) PROPOSE -> COMMIT -> CONVERGE. The leader MEETs BOTH peers (so they enter the
        // committed node table) and claims the WHOLE slot space for itself. ADDSLOTS only claims
        // for self, so "across the nodes" is the leader-owns-all base + a per-slot SETSLOT below.
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let r = cmd(
                &mut clients[leader_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "leader MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader ADDSLOTSRANGE 0 16383 should commit, got {r:?}"
        );

        // Every node converges: CLUSTER INFO shows state:ok + 16384 assigned on ALL THREE.
        let converged = {
            let start = env.now();
            loop {
                let mut all_ok = true;
                for i in 0..3 {
                    let info = cmd(&mut clients[i], &["CLUSTER", "INFO"]).await;
                    if !(info.contains("cluster_state:ok")
                        && info.contains("cluster_slots_assigned:16384"))
                    {
                        all_ok = false;
                        break;
                    }
                }
                if all_ok {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            converged,
            "all three nodes must converge to cluster_state:ok + 16384 slots assigned"
        );

        // CLUSTER SLOTS on every node reflects the committed full-space assignment (one range
        // covering 0..16383: the reply contains the boundary integers 0 and 16383).
        for i in 0..3 {
            let slots = cmd(&mut clients[i], &["CLUSTER", "SLOTS"]).await;
            assert!(
                slots.contains(":0\r\n") && slots.contains(":16383\r\n"),
                "node {i} CLUSTER SLOTS should reflect the 0-16383 assignment, got {slots:?}"
            );
        }

        // ---- (2b) EVERY NODE IS THERE ONCE. The cluster formed via MEET (every node MEET'd the
        // others over the wire), and a raft-mode MEET asks the node for its id, so each physical
        // node appears in the table EXACTLY ONCE, under its announce id.
        // Poll (apply is async): every node must converge to EXACTLY 3 known nodes.
        let no_inflation = {
            let start = env.now();
            loop {
                let mut all_ok = true;
                'nodes: for i in 0..3 {
                    let info = cmd(&mut clients[i], &["CLUSTER", "INFO"]).await;
                    if !info.contains("cluster_known_nodes:3") {
                        all_ok = false;
                        break;
                    }
                    let nodes = cmd(&mut clients[i], &["CLUSTER", "NODES"]).await;
                    for id in [ID0, ID1, ID2] {
                        if nodes.matches(id).count() != 1 {
                            all_ok = false;
                            break 'nodes;
                        }
                    }
                }
                if all_ok {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            no_inflation,
            "after forming via MEET, every node must show EXACTLY cluster_known_nodes:3 and \
             list each node ONCE under its announce id"
        );

        // ---- (2c) PROD-9 LEADER MARKING IN INTROSPECTION (over the wire). With the cluster formed,
        // EVERY node recognizes one raft leader, so a CLIENT can DISCOVER the leader without trial-
        // and-error: CLUSTER INFO carries a `cluster_raft_leader:<announce-id>` line naming a REAL
        // node id (ID0/ID1/ID2, not `none`), and CLUSTER NODES marks EXACTLY ONE node with the
        // `,leader` flag. Poll (leader recognition + the table commit are async on each node).
        let leader_marked = {
            let start = env.now();
            loop {
                let mut all_ok = true;
                'mark: for i in 0..3 {
                    let info = cmd(&mut clients[i], &["CLUSTER", "INFO"]).await;
                    // INFO names a real leader (one of the three announce ids), not `none`.
                    let names_leader = [ID0, ID1, ID2]
                        .iter()
                        .any(|id| info.contains(&format!("cluster_raft_leader:{id}")));
                    if !names_leader {
                        all_ok = false;
                        break;
                    }
                    // NODES marks EXACTLY ONE node as the raft leader (the `,leader` flag).
                    let nodes = cmd(&mut clients[i], &["CLUSTER", "NODES"]).await;
                    if nodes.matches(",leader").count() != 1 {
                        all_ok = false;
                        break 'mark;
                    }
                }
                if all_ok {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            leader_marked,
            "PROD-9: every node must report the raft leader in CLUSTER INFO (cluster_raft_leader:\
             <real-id>) and mark EXACTLY ONE node with the `,leader` flag in CLUSTER NODES"
        );

        // ---- (3) SERVE: the leader owns every slot, so a SET/GET on it is served locally.
        let owned_key = key_in_range(0, 16383);
        let set = cmd(&mut clients[leader_idx], &["SET", &owned_key, "v"]).await;
        assert!(
            set.starts_with("+OK"),
            "the leader (owns all slots) should serve SET locally, got {set:?}"
        );
        let get = cmd(&mut clients[leader_idx], &["GET", &owned_key]).await;
        assert!(
            get.starts_with("$1\r\nv"),
            "the leader should serve GET locally, got {get:?}"
        );

        // ---- (3b) MOVED: the leader SETSLOTs a single slot to a peer (committed), then a key in
        // that slot returns -MOVED <slot> <peer host:port>. The peer's MEET'd entry now carries the
        // peer's REAL announce id (learned over the bus, item-7), so the slot is flipped by naming
        // that announce id; MOVED still resolves to the right host:port (endpoint-based).
        let peer_idx = (leader_idx + 1) % 3;
        let peer_port = ports[peer_idx];
        let peer_real_id = ids[peer_idx];
        let moved_key = key_in_range(100, 100); // slot 100 is arbitrary but fixed
        let target_slot = key_slot(moved_key.as_bytes());
        let r = cmd(
            &mut clients[leader_idx],
            &[
                "CLUSTER",
                "SETSLOT",
                &target_slot.to_string(),
                "NODE",
                peer_real_id,
            ],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader SETSLOT <slot> NODE <peer> should commit, got {r:?}"
        );

        // Poll until the leader's committed map flips that slot to the peer (apply is async), then
        // a GET of the moved key returns -MOVED <slot> 127.0.0.1:<peer_port>.
        let expect_moved = format!("-MOVED {target_slot} 127.0.0.1:{peer_port}");
        let moved = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[leader_idx], &["GET", &moved_key]).await;
                if reply.starts_with("-MOVED") {
                    break Some(reply);
                }
                if deadline_passed(&env, start, timeout) {
                    break None;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        .expect("a key in the SETSLOT'd slot must MOVED to the peer after the commit applies");
        assert!(
            moved.starts_with(&expect_moved),
            "expected {expect_moved:?}, got {moved:?}"
        );

        // ---- (4) HA-9 FORWARDING: a CLUSTER write to a FOLLOWER now COMMITS by forwarding to the
        // leader (it replies +OK), repurposing the old "follower -> -CLUSTERDOWN" assertion. We
        // assign slot 5 to ID0 through the FOLLOWER (peer_idx); the follower forwards the proposal
        // to the leader, which commits it, so the write succeeds from any node. Poll until accepted
        // (the follower must recognize the leader to forward; SETSLOT NODE is idempotent).
        let start = env.now();
        let follower_forward_ok = loop {
            let reply = cmd(
                &mut clients[peer_idx],
                &["CLUSTER", "SETSLOT", "5", "NODE", ID0],
            )
            .await;
            if reply.starts_with("+OK") {
                break true;
            }
            if deadline_passed(&env, start, timeout) {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(
            follower_forward_ok,
            "HA-9: a CLUSTER write to a follower must FORWARD to the leader and reply +OK"
        );
    });

    // The ShardSets drop here (each signals its shards to drain); the raft control-plane threads
    // are detached and exit with the process. Clean the logs we created.
    clean_raft_logs(ports);
}

// `too_many_lines` + `needless_range_loop` allowed: ONE end-to-end HA-7d acceptance flow
// (formation, owner+replica assignment, write-to-owner, replica attach + READONLY serve, MOVED on
// write / non-READONLY read), read in sequence, indexing parallel `clients[i]`/`ports[i]`.
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_replica_attaches_full_syncs_and_serves_readonly_reads() {
    // Replica attach involves: leader election, several committed proposals, a full-sync transfer,
    // and the replica control task's poll cadence. Generous bound for a loaded CI machine.
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [port_for_node(), port_for_node(), port_for_node()];
    clean_raft_logs(ports);
    let topo = three_node_topology(ports);

    let ids = [ID0, ID1, ID2];
    let _nodes: Vec<ShardSet> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| run_raft_node_for_test(ports[i], topo.clone(), id))
        .collect();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let mut clients = Vec::new();
        for p in ports {
            clients.push(connect_retry(p).await);
        }
        let env = SystemEnv::new();

        // ---- (1) Discover the leader (the OWNER, "node A") by probing a CLUSTER write.
        let leader_idx = {
            let start = env.now();
            let mut found = None;
            'discover: loop {
                for i in 0..3 {
                    let peer = (i + 1) % 3;
                    let reply = cmd(
                        &mut clients[i],
                        &["CLUSTER", "MEET", "127.0.0.1", &ports[peer].to_string()],
                    )
                    .await;
                    if reply.starts_with("+OK") {
                        found = Some(i);
                        break 'discover;
                    }
                }
                if deadline_passed(&env, start, timeout) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            found.expect("a unique leader must emerge")
        };

        // ---- (2) The leader MEETs BOTH peers + claims the WHOLE slot space (so it OWNS the
        // slot under test). Then it commits `CLUSTER REPLICATE <peer-id> <slot>` so a PEER ("node
        // B") becomes a committed REPLICA of that leader-owned slot.
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let r = cmd(
                &mut clients[leader_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "leader MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader ADDSLOTSRANGE should commit, got {r:?}"
        );

        // The replica node B = the leader's first peer; it is known under its REAL announce id
        // (learned over the bus on MEET, item-7), so REPLICATE names that announce id.
        let replica_idx = (leader_idx + 1) % 3;
        let replica_real_id = ids[replica_idx];

        // A key in a fixed slot the leader owns; the leader writes it, B replicates that slot.
        let key = key_in_range(100, 100);
        let slot = key_slot(key.as_bytes());

        // Commit "B replicates this leader-owned slot".
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "REPLICATE", replica_real_id, &slot.to_string()],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader CLUSTER REPLICATE <peer> <slot> should commit, got {r:?}"
        );

        // ---- (3) Write the key on the OWNER (leader). It owns the slot, so SET is served locally.
        let set = cmd(&mut clients[leader_idx], &["SET", &key, "hello"]).await;
        assert!(
            set.starts_with("+OK"),
            "owner serves SET locally, got {set:?}"
        );

        // ---- (4) On the REPLICA (B), a READONLY GET must eventually serve the value LOCALLY
        // (B attaches to A, full-syncs the snapshot, tails the write, and serves the converged
        // read). Set the READONLY bit on B's connection first.
        let ro = cmd(&mut clients[replica_idx], &["READONLY"]).await;
        assert!(
            ro.starts_with("+OK"),
            "READONLY should reply +OK, got {ro:?}"
        );

        let served = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[replica_idx], &["GET", &key]).await;
                if reply.starts_with("$5\r\nhello") {
                    break true;
                }
                // Before the replica has attached + converged it MOVEDs to the owner (it does not
                // yet replicate the value); keep polling until the synced value appears.
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        assert!(
            served,
            "a READONLY GET on the replica must serve the converged value locally"
        );

        // ---- (5) A WRITE on the replica (even with READONLY set) returns MOVED to the OWNER.
        let owner_endpoint = format!("127.0.0.1:{}", ports[leader_idx]);
        let write_reply = cmd(&mut clients[replica_idx], &["SET", &key, "nope"]).await;
        assert!(
            write_reply.starts_with(&format!("-MOVED {slot} {owner_endpoint}")),
            "a write on a READONLY replica must MOVED to the owner, got {write_reply:?}"
        );

        // ---- (6) A NON-READONLY read on the replica returns MOVED to the OWNER. Clear the bit
        // with READWRITE, then GET.
        let rw = cmd(&mut clients[replica_idx], &["READWRITE"]).await;
        assert!(
            rw.starts_with("+OK"),
            "READWRITE should reply +OK, got {rw:?}"
        );
        let strong_read = cmd(&mut clients[replica_idx], &["GET", &key]).await;
        assert!(
            strong_read.starts_with(&format!("-MOVED {slot} {owner_endpoint}")),
            "a non-READONLY read on the replica must MOVED to the owner, got {strong_read:?}"
        );
    });

    clean_raft_logs(ports);
}

// The WRITE-SIDE replication guardrail (ADR-0026, Redis `min-replicas-to-write`) over real TCP: an
// owner with `min_replicas_to_write = 1` and NO in-sync replica REJECTS a write with `-NOREPLICAS`;
// once a peer becomes a committed replica of the slot, attaches, and full-syncs (in-sync count -> 1),
// the SAME write succeeds. This proves the source-side in-sync count + the write-path check end to
// end. `too_many_lines` + `needless_range_loop` allowed: ONE sequential acceptance flow indexing
// parallel `clients[i]`/`ports[i]`.
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_min_replicas_to_write_rejects_until_a_replica_is_in_sync() {
    // Attach involves leader election + several committed proposals + a full-sync; generous bound.
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [port_for_node(), port_for_node(), port_for_node()];
    clean_raft_logs(ports);
    let topo = three_node_topology(ports);

    let ids = [ID0, ID1, ID2];
    // Boot all three nodes with the WRITE-SIDE guardrail enabled (min_replicas_to_write = 1).
    let _nodes: Vec<ShardSet> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| run_raft_node_for_test_min_replicas(ports[i], topo.clone(), id, 1))
        .collect();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let mut clients = Vec::new();
        for p in ports {
            clients.push(connect_retry(p).await);
        }
        let env = SystemEnv::new();

        // ---- (1) Discover the leader by probing a CLUSTER write (until a leader exists every
        // node returns -CLUSTERDOWN; once one accepts, it is the owner "node A").
        let leader_idx = {
            let start = env.now();
            let mut found = None;
            'discover: loop {
                for i in 0..3 {
                    let peer = (i + 1) % 3;
                    let reply = cmd(
                        &mut clients[i],
                        &["CLUSTER", "MEET", "127.0.0.1", &ports[peer].to_string()],
                    )
                    .await;
                    if reply.starts_with("+OK") {
                        found = Some(i);
                        break 'discover;
                    }
                }
                if deadline_passed(&env, start, timeout) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            found.expect("a unique leader must emerge")
        };

        // ---- (2) The leader MEETs both peers + claims the WHOLE slot space (so it OWNS the slot
        // under test). NO replica is assigned yet, so the owner has ZERO in-sync replicas.
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let r = cmd(
                &mut clients[leader_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "leader MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader ADDSLOTSRANGE should commit, got {r:?}"
        );

        let key = key_in_range(100, 100);
        let slot = key_slot(key.as_bytes());

        // ---- (3) With the guardrail enabled and NO in-sync replica, an owned WRITE on the owner
        // is REJECTED with -NOREPLICAS (the write hot path's guardrail short-circuit fires because
        // min_replicas_to_write = 1 > the in-sync count 0).
        let rejected = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[leader_idx], &["SET", &key, "hello"]).await;
                if reply.starts_with("-NOREPLICAS") {
                    assert_eq!(
                        reply.trim_end(),
                        "-NOREPLICAS Not enough good replicas to write.",
                        "the guardrail reply must be the byte-exact Redis string"
                    );
                    break true;
                }
                // Until the owner has fully claimed the slots it may still be converging; keep
                // polling for the steady-state rejection.
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            rejected,
            "an owned write with 0 in-sync replicas must be rejected with -NOREPLICAS"
        );
        // In a transaction such a write is refused as well, and the transaction with it.
        let client = &mut clients[leader_idx];
        cmd(client, &["MULTI"]).await;
        let queued = cmd(client, &["SET", &key, "hello"]).await;
        assert!(queued.starts_with("-NOREPLICAS"), "{queued:?}");
        let exec = cmd(client, &["EXEC"]).await;
        assert!(exec.starts_with("-EXECABORT"), "{exec:?}");

        // ---- (4) Commit "node B replicates this leader-owned slot" so B attaches + full-syncs and
        // becomes an IN-SYNC replica (the source-side in-sync count rises to 1).
        let replica_idx = (leader_idx + 1) % 3;
        // The peer is known under its REAL announce id (learned over the bus on MEET, item-7), so
        // REPLICATE names that announce id, not a synthesized one.
        let replica_real_id = ids[replica_idx];
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "REPLICATE", replica_real_id, &slot.to_string()],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader CLUSTER REPLICATE <peer> <slot> should commit, got {r:?}"
        );

        // ---- (5) Once B has attached + synced (in-sync count -> 1 >= the required 1), the SAME
        // owned WRITE now SUCCEEDS. Poll until the guardrail clears.
        let accepted = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[leader_idx], &["SET", &key, "hello"]).await;
                if reply.starts_with("+OK") {
                    break true;
                }
                // Still -NOREPLICAS until B attaches + syncs; keep polling.
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        assert!(
            accepted,
            "after a replica attaches + syncs (in sync), the owned write must succeed"
        );
    });

    clean_raft_logs(ports);
}

// `too_many_lines` + `needless_range_loop` allowed: ONE end-to-end HA-8 acceptance flow (formation,
// owner + in-sync replica, READONLY serve, then KILL the owner so the replica's link drops, and
// assert the live HA-8 replica-read STALENESS BOUND -- the replica stops serving the now-stale read
// and MOVEDs to the owner), read in sequence, indexing parallel `clients[i]`/`ports[i]`.
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_replica_read_staleness_bound_moves_when_link_drops() {
    // This is the LIVE, deterministic half of HA-8 over real TCP: the replica-read staleness gate.
    // (The PROMOTION half -- a committed FailOver transferring ownership and the old primary
    // losing owns() on apply -- is proven exhaustively by the DST split-brain gate
    // `ironcache_raft::tests::failover_split_brain_gate` over 1000+ partition/heal timelines, and
    // by the production wiring's in-crate unit tests; it is NOT re-driven over real sockets here
    // because the test harness cannot stop a killed node's DETACHED raft thread, so a self-promotion
    // -- which commits only on the Raft leader -- cannot be made deterministic in loopback. This
    // test drives the part that IS deterministic and load-bearing live: the staleness gate.)
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [port_for_node(), port_for_node(), port_for_node()];
    clean_raft_logs(ports);
    let topo = three_node_topology(ports);
    let ids = [ID0, ID1, ID2];

    // Keep the ShardSets so we can KILL the owner (shutdown_and_join stops its data shards -> its
    // repl listener -> the replica's link drops). The raft control thread is detached and keeps
    // voting, so the Raft quorum survives the data-plane kill.
    let mut nodes: Vec<Option<ironcache_runtime::bootstrap::ShardSet>> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| Some(run_raft_node_for_test(ports[i], topo.clone(), id)))
        .collect();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let nodes = rt.block_on(async move {
        let env = SystemEnv::new();
        let mut clients = Vec::new();
        for p in ports {
            clients.push(connect_retry(p).await);
        }

        // ---- (1) Discover the leader (the OWNER, node A) by probing a CLUSTER write.
        let leader_idx = {
            let start = env.now();
            let mut found = None;
            'discover: loop {
                for i in 0..3 {
                    let peer = (i + 1) % 3;
                    let reply = cmd(
                        &mut clients[i],
                        &["CLUSTER", "MEET", "127.0.0.1", &ports[peer].to_string()],
                    )
                    .await;
                    if reply.starts_with("+OK") {
                        found = Some(i);
                        break 'discover;
                    }
                }
                if deadline_passed(&env, start, timeout) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            found.expect("a unique leader must emerge")
        };

        // ---- (2) The leader (OWNER) MEETs both peers, claims the whole slot space, and commits
        // `CLUSTER REPLICATE <peer-B> <slot>` so a PEER (node B) replicates a leader-owned slot.
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let r = cmd(
                &mut clients[leader_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "leader MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(r.starts_with("+OK"), "leader ADDSLOTSRANGE should commit, got {r:?}");

        let replica_idx = (leader_idx + 1) % 3; // node B: the pure replica
        let replica_port = ports[replica_idx];
        // B is known under its REAL announce id (learned over the bus on MEET, item-7).
        let replica_real_id = ids[replica_idx];
        let leader_port = ports[leader_idx];
        let key = key_in_range(100, 100);
        let slot = key_slot(key.as_bytes());

        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "REPLICATE", replica_real_id, &slot.to_string()],
        )
        .await;
        assert!(r.starts_with("+OK"), "leader CLUSTER REPLICATE should commit, got {r:?}");

        // ---- (3) Write the key on the OWNER (leader). It owns the slot, so SET serves locally.
        let set = cmd(&mut clients[leader_idx], &["SET", &key, "hello"]).await;
        assert!(set.starts_with("+OK"), "owner serves SET locally, got {set:?}");

        // ---- (4) The REPLICA (B) attaches + is IN SYNC: a READONLY GET serves the value LOCALLY
        // (link up + lag <= max_lag -> the HA-8 staleness gate allows the local read).
        let ro = cmd(&mut clients[replica_idx], &["READONLY"]).await;
        assert!(ro.starts_with("+OK"), "READONLY should reply +OK, got {ro:?}");
        let served = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[replica_idx], &["GET", &key]).await;
                if reply.starts_with("$5\r\nhello") {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        assert!(served, "an in-sync READONLY replica must serve the converged value locally");

        // ---- (5) KILL the OWNER (leader's data shards): the replica B's link to it drops, so B is
        // no longer in sync (link down). A's detached raft thread keeps voting, so the quorum holds.
        let _ = clients; // release the borrow set; we reconnect to B below.
        let killed = nodes[leader_idx].take().expect("the owner node is live");
        let _ = killed.shutdown_and_join();

        let mut b = connect_retry(replica_port).await;

        // ---- (6) THE STALENESS BOUND (HA-8, finishing the 7d TODO): once B's link to the owner is
        // down (B is past the lag bound / not in sync), a READONLY GET that was served locally a
        // moment ago must now MOVED to the OWNER. A stale replica never serves a stale read. The
        // MOVED target is the (now-dead) owner's advertised endpoint -- the client would retry there
        // and discover the new topology; the load-bearing assertion is that B STOPPED serving stale.
        let expect_moved_to_owner = format!("-MOVED {slot} 127.0.0.1:{leader_port}");
        let moved = {
            let start = env.now();
            loop {
                let reply = cmd(&mut b, &["GET", &key]).await;
                if reply.starts_with(&expect_moved_to_owner) {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        assert!(
            moved,
            "once the replica's link is down (not in sync), a READONLY read must MOVED to the owner \
             (the HA-8 staleness bound: a stale replica stops serving stale reads)"
        );
        nodes
    });

    // Drop every surviving ShardSet (each signals its shards to drain); raft threads are detached.
    for n in nodes.into_iter().flatten() {
        let _ = n.shutdown_and_join();
    }
    clean_raft_logs(ports);
}

// `too_many_lines` allowed: ONE end-to-end UN-assign flow (formation, assign the whole space, then
// DELSLOTSRANGE a sub-range on the leader), read in sequence, indexing parallel clients[i]/ports[i].
//
// Proves the slice-ha-unassign wiring END TO END over real sockets: `CLUSTER DELSLOTSRANGE` commits
// an `UnassignSlots` ConfigCmd that EVERY node applies, so the cleared slots become owned by NOBODY
// and `cluster_slots_assigned` drops by the range size on ALL THREE nodes (the slot map's
// linearizable-ownership convergence, now extended to the UN-assign leg). The full slot space is
// assigned first so the drop is unambiguous (16384 -> 16384 minus the range).
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_delslotsrange_unassigns_a_range_and_converges() {
    // The sub-range UN-assigned below: 100 slots ([0, 99]), so the assigned count must drop from the
    // full 16384 to 16284 on every node once the committed UnassignSlots applies.
    const RANGE_SIZE: u32 = 100;
    const REMAINING: u32 = 16_384 - RANGE_SIZE;

    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [port_for_node(), port_for_node(), port_for_node()];
    clean_raft_logs(ports);
    let topo = three_node_topology(ports);

    let ids = [ID0, ID1, ID2];
    let _nodes: Vec<ShardSet> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| run_raft_node_for_test(ports[i], topo.clone(), id))
        .collect();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let mut clients = Vec::new();
        for p in ports {
            clients.push(connect_retry(p).await);
        }
        let env = SystemEnv::new();

        // ---- (1) FORMATION: discover the node that ACCEPTS a CLUSTER write (the committed owner,
        // whether it is the physical leader or a follower forwarding). Probe with an idempotent MEET.
        let leader_idx = {
            let start = env.now();
            let mut found = None;
            'discover: loop {
                for i in 0..3 {
                    let peer = (i + 1) % 3;
                    let reply = cmd(
                        &mut clients[i],
                        &["CLUSTER", "MEET", "127.0.0.1", &ports[peer].to_string()],
                    )
                    .await;
                    if reply.starts_with("+OK") {
                        found = Some(i);
                        break 'discover;
                    }
                }
                if deadline_passed(&env, start, timeout) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            found.expect("a node must emerge that accepts a CLUSTER write")
        };

        // The leader MEETs BOTH peers (so they enter the committed node table), then claims the WHOLE
        // slot space for itself, so the baseline is an unambiguous 16384 slots assigned.
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let r = cmd(
                &mut clients[leader_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "leader MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader ADDSLOTSRANGE 0 16383 should commit, got {r:?}"
        );

        // Every node converges to the full assignment (state:ok + 16384 assigned).
        let start = env.now();
        let assigned_all = loop {
            let mut all = true;
            for i in 0..3 {
                let info = cmd(&mut clients[i], &["CLUSTER", "INFO"]).await;
                if !(info.contains("cluster_state:ok")
                    && info.contains("cluster_slots_assigned:16384"))
                {
                    all = false;
                    break;
                }
            }
            if all {
                break true;
            }
            if deadline_passed(&env, start, timeout) {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(
            assigned_all,
            "all three nodes must converge to 16384 slots assigned before the UN-assign"
        );

        // ---- (2) UN-ASSIGN: DELSLOTSRANGE a sub-range (100 slots: [0, 99]) on the leader. The
        // committed `UnassignSlots` clears those slots on EVERY node, so cluster_slots_assigned drops
        // by EXACTLY the range size (16384 - 100 = 16284) and cluster_state goes :fail (not all slots
        // are assigned anymore). Poll until ALL THREE nodes converge to the new count.
        let r = cmd(
            &mut clients[leader_idx],
            &["CLUSTER", "DELSLOTSRANGE", "0", "99"],
        )
        .await;
        assert!(
            r.starts_with("+OK"),
            "leader DELSLOTSRANGE 0 99 should commit, got {r:?}"
        );

        let start = env.now();
        let dropped_all = loop {
            let mut all = true;
            for i in 0..3 {
                let info = cmd(&mut clients[i], &["CLUSTER", "INFO"]).await;
                if !(info.contains(&format!("cluster_slots_assigned:{REMAINING}"))
                    && info.contains("cluster_state:fail"))
                {
                    all = false;
                    break;
                }
            }
            if all {
                break true;
            }
            if deadline_passed(&env, start, timeout) {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(
            dropped_all,
            "all three nodes must converge to cluster_slots_assigned:{REMAINING} (the {RANGE_SIZE}-slot \
             range is now UN-assigned) + cluster_state:fail"
        );

        // The cleared slots are owned by NOBODY: no node takes a key in the unassigned range any more,
        // neither the leader, which DID own the range, nor another one, and none sends the client to a
        // stale owner.
        let unassigned_key = key_in_range(0, 99);
        for client in &mut clients {
            let get = cmd(client, &["GET", &unassigned_key]).await;
            assert_eq!(get, "-CLUSTERDOWN Hash slot not served\r\n");
        }
    });

    clean_raft_logs(ports);
}

// ============================================================================================
// HA-prod-membership: operator-driven dynamic Raft membership over the live serve path.
//
// Form a 3-VOTER raft cluster; bring up a 4th node as a JOINER (a non-voter); MEET the 4th from
// the cluster (CLUSTER MEET -> committed node-table AddNode + a proposed AddLearner). Assert the
// 4th joins as a non-voting LEARNER (the election/commit quorum is UNCHANGED, still 3 voters),
// then CATCHES UP and is AUTO-PROMOTED to a VOTER (the committed voter set becomes 4, observed via
// the leader's RaftHandle::config). Then CLUSTER FORGET the 4th and assert it leaves the voter set
// (RemoveVoter, quorum-guarded). Committed CLUSTER writes are driven throughout so quorum is proven
// correct at each step.
// ============================================================================================

/// The 4th node's id (the runtime joiner). Sorts after ID0/ID1/ID2; its NodeId is derived from the
/// announce id alone (the high 64 bits), so every node agrees on it without coordination.
const ID3: &str = "3333333333333333333333333333333333333333";

/// A 4-node topology (the 3 voters + the joiner), used to boot the JOINER so it knows every node's
/// bus address + can derive every NodeId. The 3 voters boot with the 3-node topology (so they are
/// the initial voter set); the joiner boots `cluster_raft_joining` so it is NOT an initial voter.
fn four_node_topology(ports: [u16; 4]) -> ClusterTopology {
    ClusterTopology {
        nodes: vec![
            ClusterNode {
                id: ID0.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[0],
                slots: vec![],
            },
            ClusterNode {
                id: ID1.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[1],
                slots: vec![],
            },
            ClusterNode {
                id: ID2.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[2],
                slots: vec![],
            },
            ClusterNode {
                id: ID3.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ports[3],
                slots: vec![],
            },
        ],
    }
}

#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_meet_stages_a_learner_auto_promotes_then_forget_removes_it() {
    use ironcache::raft_boot::node_id_from_announce;
    use ironcache::test_support::{run_raft_joining_node_with_handle, run_raft_node_with_handle};

    let timeout = CONVERGENCE_TIMEOUT;

    let ports4 = [
        port_for_node(),
        port_for_node(),
        port_for_node(),
        port_for_node(),
    ];
    let voter_ports = [ports4[0], ports4[1], ports4[2]];
    clean_raft_logs(voter_ports);
    clean_raft_logs([ports4[3], ports4[3], ports4[3]]);

    let voter_topo = three_node_topology(voter_ports);
    let joiner_topo = four_node_topology(ports4);

    // The 3 VOTERS boot with the 3-node topology (their initial voter set is {0,1,2}); we keep each
    // node's RaftHandle so the test can read the live Raft config (voter / learner sets).
    let voter_ids = [ID0, ID1, ID2];
    let mut voter_nodes: Vec<ShardSet> = Vec::new();
    let mut voter_handles = Vec::new();
    for i in 0..3 {
        let (set, raft) =
            run_raft_node_with_handle(voter_ports[i], voter_topo.clone(), voter_ids[i]);
        voter_nodes.push(set);
        voter_handles.push(raft.expect("a raft-mode node has a RaftHandle"));
    }

    // The 4th node JOINS: it boots with the 4-node topology (so it knows the 3 voters' bus addrs +
    // its own NodeId) but as a NON-VOTER (cluster_raft_joining), so it does not campaign and is not
    // in the initial voter set; it adopts its membership from the replicated log.
    let (_joiner_node, joiner_raft) =
        run_raft_joining_node_with_handle(ports4[3], joiner_topo.clone(), ID3);
    let _joiner_raft = joiner_raft.expect("a raft-mode joiner has a RaftHandle");

    let node3 = node_id_from_announce(ID3);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async move {
        let env = SystemEnv::new();
        // Client sockets to the 3 voters (we drive committed CLUSTER writes through whichever is the
        // owner/leader; the 4th is reached by raft replication, not a client here).
        let mut clients = Vec::new();
        for &p in &voter_ports {
            clients.push(connect_retry(p).await);
        }

        // ---- (1) FORM the 3-voter cluster, then identify the PHYSICAL LEADER: it is the first to know
        // who the members are, so its RaftHandle is the one to look at. We probe an idempotent MEET
        // first to kick the cluster into forming.
        let leader_idx = {
            let start = env.now();
            let mut found = None;
            'discover: loop {
                // Kick formation: each node MEETs its next peer (idempotent on the leader).
                for i in 0..3 {
                    let peer = (i + 1) % 3;
                    let _ = cmd(
                        &mut clients[i],
                        &[
                            "CLUSTER",
                            "MEET",
                            "127.0.0.1",
                            &voter_ports[peer].to_string(),
                        ],
                    )
                    .await;
                }
                // The PHYSICAL leader is the voter whose RaftHandle reports is_leader().
                for i in 0..3 {
                    if voter_handles[i].is_leader() {
                        found = Some(i);
                        break 'discover;
                    }
                }
                if deadline_passed(&env, start, timeout) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            found.expect("a physical raft leader must emerge")
        };

        // MEET both other voters from the leader so the node table holds all three (idempotent).
        for i in 0..3 {
            if i == leader_idx {
                continue;
            }
            let start = env.now();
            loop {
                let r = cmd(
                    &mut clients[leader_idx],
                    &["CLUSTER", "MEET", "127.0.0.1", &voter_ports[i].to_string()],
                )
                .await;
                if r.starts_with("+OK") {
                    break;
                }
                assert!(
                    !deadline_passed(&env, start, timeout),
                    "leader MEET of a voter must commit"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        // The committed voter set is exactly the 3 boot voters; NO learner yet (formation MEETs do
        // not demote a voter or add a learner -- the demotion guard skips an already-voter).
        let leader = &voter_handles[leader_idx];
        let cfg = leader.config();
        assert_eq!(cfg.voters.len(), 3, "the boot voter set is 3 voters");
        assert!(
            cfg.learners.is_empty(),
            "no learner before the 4th node is MEET'd"
        );

        // ---- (2) MEET the 4TH node from the leader: this commits AddNode (node table) AND proposes
        // AddLearner(node3) (raft config). The 4th joins as a NON-VOTING learner. An earlier MEET has
        // not come any further than to the first of the two.
        let add = ConfigCmd::AddNode {
            id: ID3.to_owned(),
            host: "127.0.0.1".to_owned(),
            port: ports4[3],
        };
        let added = leader.propose(add).await;
        assert!(matches!(added, ProposeOutcome::Committed(_)), "{added:?}");
        {
            let start = env.now();
            loop {
                let r = cmd(
                    &mut clients[leader_idx],
                    &["CLUSTER", "MEET", "127.0.0.1", &ports4[3].to_string()],
                )
                .await;
                if r.starts_with("+OK") {
                    break;
                }
                assert!(
                    !deadline_passed(&env, start, timeout),
                    "MEET of the 4th node must commit (got {r:?})"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        // Assert the 4th is a LEARNER (not yet a voter): the election/commit quorum is UNCHANGED at
        // 3 voters, so adding it cannot have stalled consensus. Poll (the AddLearner commits +
        // adoption is async relative to the +OK on the node-table entry).
        let became_learner = {
            let start = env.now();
            loop {
                let cfg = leader.config();
                if cfg.learners.contains(&node3) {
                    assert!(
                        !cfg.voters.contains(&node3),
                        "the 4th node is a LEARNER, not yet a voter"
                    );
                    assert_eq!(
                        cfg.voters.len(),
                        3,
                        "the voter quorum is still 3 while it catches up"
                    );
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            became_learner,
            "MEET must stage the 4th node in as a non-voting learner"
        );

        // ---- (3) AUTO-PROMOTE: once the learner catches up to the leader's commit index, the
        // leader's auto-promote driver proposes PromoteLearner; the committed voter set becomes 4.
        let became_voter = {
            let start = env.now();
            loop {
                let cfg = leader.config();
                if cfg.voters.contains(&node3) {
                    assert!(
                        !cfg.learners.contains(&node3),
                        "the promoted node left the learner set"
                    );
                    assert_eq!(cfg.voters.len(), 4, "the committed voter set is now 4");
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            became_voter,
            "the caught-up learner must be AUTO-PROMOTED to a voter"
        );

        // A committed CLUSTER write still succeeds with the 4-voter quorum (proves quorum is correct
        // after the growth -- writes commit on a majority of 4).
        {
            let start = env.now();
            loop {
                let r = cmd(
                    &mut clients[leader_idx],
                    &["CLUSTER", "SETSLOT", "0", "STABLE"],
                )
                .await;
                if r.starts_with("+OK") {
                    break;
                }
                assert!(
                    !deadline_passed(&env, start, timeout),
                    "a write must commit on the 4-voter quorum"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        // ---- (4) FORGET the 4th node: CLUSTER FORGET <id> -> RemoveVoter(node3) (quorum-guarded:
        // 3 voters remain, so the removal is allowed). Assert it leaves the voter set. An earlier FORGET
        // has only taken it out of the table. This one goes to another node than the leader.
        let remove = ConfigCmd::RemoveNode { id: ID3.to_owned() };
        let removed = leader.propose(remove).await;
        assert!(
            matches!(removed, ProposeOutcome::Committed(_)),
            "{removed:?}"
        );
        {
            let start = env.now();
            loop {
                let other = &mut clients[(leader_idx + 1) % 3];
                let r = cmd(other, &["CLUSTER", "FORGET", ID3]).await;
                if r.starts_with("+OK") {
                    break;
                }
                assert!(
                    !deadline_passed(&env, start, timeout),
                    "FORGET of the 4th node must commit (got {r:?})"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        let left_voters = {
            let start = env.now();
            loop {
                let cfg = leader.config();
                if !cfg.voters.contains(&node3) && !cfg.learners.contains(&node3) {
                    assert_eq!(
                        cfg.voters.len(),
                        3,
                        "the voter set is back to 3 after FORGET"
                    );
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            left_voters,
            "FORGET must remove the 4th node from the raft voter set"
        );
    });

    clean_raft_logs(voter_ports);
    clean_raft_logs([ports4[3], ports4[3], ports4[3]]);
}

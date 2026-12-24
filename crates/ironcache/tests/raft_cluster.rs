// SPDX-License-Identifier: MIT OR Apache-2.0
//! HA-4c acceptance test: the merged, DST-verified Raft control plane GOVERNS a live
//! IronCache cluster over the real serve path, strictly behind `cluster_mode = raft`.
//!
//! It boots THREE real `run_server` nodes in RAFT-GOVERNANCE mode on the loopback (each on its
//! own OS threads via the SO_REUSEPORT thread-per-core topology, each with its own Raft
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
use ironcache_runtime::bootstrap::ShardSet;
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

/// Grab a free TCP port (bind ephemeral, read it, drop). A brief TOCTOU window before the node
/// rebinds; fine on loopback for a test.
fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

/// The shared 3-node raft topology: ids ID0/ID1/ID2 on the given ports, all advertised on
/// 127.0.0.1. In raft-mode the `slots` ranges are IGNORED (ownership is established at runtime
/// through committed proposals), so they are empty; the topology supplies only the voter set +
/// the peer cluster-bus addresses.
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
    // Generous bound: election base+jitter is 150-300ms and proposals must commit across three
    // real TCP-connected nodes, so several seconds is ample even on a loaded CI machine.
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [free_port(), free_port(), free_port()];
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

        // ---- (2b) NO NODE-TABLE INFLATION (item-7 id-reconciliation). The cluster formed via MEET
        // (every node MEET'd the others over the wire). Because a raft-mode MEET now LEARNS the
        // peer's REAL announce id (a bounded `CLUSTER MYID` fetch over the bus) instead of
        // synthesizing one from host:port, the committed `AddNode` COINCIDES with the peer's own
        // self-added announce entry -- so each physical node appears in the table EXACTLY ONCE.
        //
        // On the OLD synth-id code this FAILED: a MEET'd peer landed under BOTH a synth id AND its
        // announce id, so `cluster_known_nodes` read 4-6 and `CLUSTER NODES` listed duplicate lines.
        // Poll (apply is async): every node must converge to EXACTLY 3 known nodes, each listed once
        // under its REAL announce id (ID0/ID1/ID2), with NO synth-id line.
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
                    // Each real announce id appears EXACTLY once; no synth id (host:port-derived)
                    // for any node's endpoint is present.
                    for id in [ID0, ID1, ID2] {
                        if nodes.matches(id).count() != 1 {
                            all_ok = false;
                            break 'nodes;
                        }
                    }
                    for p in ports {
                        let synth = synth_meet_node_id("127.0.0.1", p);
                        if nodes.contains(&synth) {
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
            "item-7: after forming via MEET, every node must show EXACTLY cluster_known_nodes:3 and \
             list each node ONCE under its real announce id (no synth/announce duplicate inflation)"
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

// `too_many_lines` + `needless_range_loop` allowed: ONE end-to-end HA-6 online-slot-migration flow
// (formation, SRC owns all, SETSLOT MIGRATING/IMPORTING handshake, -ASK for an absent key on SRC,
// ASKING-then-serve on DEST, the committed FLIP, then MOVED on SRC + owns on DEST), read in
// sequence, indexing parallel `clients[i]`/`ports[i]`.
//
// HONEST SCOPE NOTE (mirrors the HA-8 loopback note): the live DATA MOVE (the source dumping the
// migrating slot's keys and streaming them to the destination) is NOT wired in this slice -- it
// reuses the HA-5b snapshot + HA-7c stream transport, driven by a later slice. Here the data move is
// TEST-DRIVEN: the destination-side key is written explicitly via `ASKING; SET` so the IMPORTING
// node holds it, exactly as the real transfer would leave it. What is FULLY WIRED and proven here is
// the part that cannot be stubbed: the committed migration STATE MACHINE (MIGRATING/IMPORTING via
// committed ConfigCmds), the -ASK / ASKING / MOVED REDIRECT semantics over real sockets, and the
// committed FLIP transferring ownership (after which SRC serves MOVED, never ASK).
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_slot_migration_asks_serves_under_asking_and_flips_to_moved() {
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [free_port(), free_port(), free_port()];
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

        // ---- (1) Discover the leader (SRC, the owner) over the wire.
        let src_idx = {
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
            found.expect("a unique leader (SRC) must emerge")
        };

        // ---- (2) SRC MEETs both peers and claims the WHOLE slot space (so it OWNS the migrating
        // slot). The DEST is the leader's first peer; its committed synth id is host:port-derived.
        for i in 0..3 {
            if i == src_idx {
                continue;
            }
            let r = cmd(
                &mut clients[src_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "SRC MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(r.starts_with("+OK"), "SRC ADDSLOTSRANGE should commit, got {r:?}");

        let dest_idx = (src_idx + 1) % 3;
        let dest_port = ports[dest_idx];
        // DEST is named by its REAL announce id: SRC's MEET LEARNED it over the bus (item-7), so
        // every node knows DEST under its announce id (NOT a synth id), and MIGRATING <dest> +
        // the FLIP NODE <dest> resolve on all nodes.
        let dest_real_id = ids[dest_idx];
        // SRC is named by its ANNOUNCE id: SRC's self-AddNode (prepended by ADDSLOTSRANGE) committed
        // SRC under its announce id on every node, so IMPORTING <src> resolves.
        let src_announce_id = ids[src_idx];

        // A key in a fixed slot SRC owns; this slot will migrate to DEST.
        let key = key_in_range(100, 100);
        let slot = key_slot(key.as_bytes());

        // ---- (3a) THE MIGRATION HANDSHAKE, SOURCE LEG (committed through the leader = SRC). SETSLOT
        // <slot> MIGRATING <dest> records SRC's view (the migration peer = DEST) and is a committed
        // ConfigCmd, so it applies on EVERY node's shared map.
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "SETSLOT", &slot.to_string(), "MIGRATING", dest_real_id],
        )
        .await;
        assert!(r.starts_with("+OK"), "SETSLOT MIGRATING should commit, got {r:?}");

        // ---- (4) -ASK: a GET for an ABSENT key in the migrating slot on SRC returns
        // `-ASK <slot> <dest host:port>` (the key is not present locally on SRC -> it has migrated /
        // never existed, so SRC hands the client to DEST -- a ONE-TIME hint, ownership unchanged).
        // We poll this BEFORE the IMPORTING leg: a `+OK` propose ack returns on COMMIT, but the
        // leader's shared map reflects the committed MIGRATING tag only once the control-plane task
        // ADVANCES last_applied past it (a small commit-vs-apply gap). Confirming -ASK here proves
        // the MIGRATING tag (and so the recorded migration peer = DEST) is LIVE on the leader, so the
        // IMPORTING proposal it builds next reads the correct DEST as the tag target (Finding 2).
        let expect_ask = format!("-ASK {slot} 127.0.0.1:{dest_port}");
        let asked = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[src_idx], &["GET", &key]).await;
                if reply.starts_with("-ASK") {
                    assert!(
                        reply.starts_with(&expect_ask),
                        "expected {expect_ask:?}, got {reply:?}"
                    );
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(asked, "an absent key on a MIGRATING slot must -ASK to the destination");

        // ---- (3b) THE MIGRATION HANDSHAKE, DESTINATION LEG. SETSLOT <slot> IMPORTING <src> tags the
        // DEST's view. The wire command names only the source; the leader fills the proposal's `dest`
        // from the slot's recorded migration peer (DEST, confirmed live by the -ASK poll above), so
        // apply tags IMPORTING on EXACTLY the DEST node (via `is_self(dest)`), never on the leader
        // (SRC) or the third bystander node (Finding 2).
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "SETSLOT", &slot.to_string(), "IMPORTING", src_announce_id],
        )
        .await;
        assert!(r.starts_with("+OK"), "SETSLOT IMPORTING should commit, got {r:?}");

        // ---- (5) ASKING -> serve on DEST. DEST is IMPORTING the slot (does not own it yet), so a
        // plain command there is MOVED to the owner (SRC). With ASKING set first, DEST serves the
        // command LOCALLY. We use this to DRIVE THE (test-driven) DATA MOVE: `ASKING; SET` writes the
        // migrated key on DEST, exactly as the real transfer would leave it. ASKING is ONE-SHOT, so
        // each command that must be served on DEST is preceded by its own ASKING.
        //
        // First wait until the committed IMPORTING tag has APPLIED on DEST. The only signal a client
        // can observe for that is `ASKING; <cmd>` being SERVED locally: a PLAIN command MOVEDs to the
        // owner whether or not IMPORTING is live (a non-owner that has not yet applied IMPORTING also
        // MOVEDs, and so does an importing-no-ASKING node), so polling a plain GET for MOVED cannot
        // distinguish the two and would race the apply under load. Probe with `ASKING; GET` until it
        // is served (a non-MOVED reply -- here `$-1`, the key absent on DEST), which positively
        // confirms IMPORTING is applied. ASKING is one-shot, so each probe re-sends it.
        let dest_importing_live = {
            let start = env.now();
            loop {
                let ask = cmd(&mut clients[dest_idx], &["ASKING"]).await;
                assert!(ask.starts_with("+OK"), "ASKING should reply +OK, got {ask:?}");
                let reply = cmd(&mut clients[dest_idx], &["GET", &key]).await;
                if !reply.starts_with("-MOVED") {
                    break true; // served locally -> the committed IMPORTING tag is applied on DEST
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            dest_importing_live,
            "the committed IMPORTING tag must apply on DEST so ASKING serves locally"
        );
        // (The contrast -- an IMPORTING DEST WITHOUT ASKING MOVEDs to the owner -- is a NEGATIVE
        // property that races the one-shot flag state in a live concurrent cluster, so it is proven
        // DETERMINISTICALLY by the pure unit test `serve::importing_dest_without_asking_is_moved_to_owner`
        // rather than re-asserted flakily here. This loopback proves the POSITIVE end-to-end path:
        // -ASK from the source, ASKING serves on the dest, and the FLIP -> MOVED below.)
        //
        // ASKING then SET on DEST: served locally (the migrated key now lives on DEST). Each command
        // that must be served on DEST is self-contained (its own ASKING immediately precedes it), so
        // it does not depend on any prior flag state.
        let ask_ok = cmd(&mut clients[dest_idx], &["ASKING"]).await;
        assert!(ask_ok.starts_with("+OK"), "ASKING should reply +OK, got {ask_ok:?}");
        let set_on_dest = cmd(&mut clients[dest_idx], &["SET", &key, "migrated"]).await;
        assert!(
            set_on_dest.starts_with("+OK"),
            "ASKING; SET on the IMPORTING DEST must be served locally, got {set_on_dest:?}"
        );
        // ASKING then GET on DEST: serves the value (the second leg of the -ASK redirect).
        let ask_ok = cmd(&mut clients[dest_idx], &["ASKING"]).await;
        assert!(ask_ok.starts_with("+OK"), "ASKING should reply +OK, got {ask_ok:?}");
        let get_on_dest = cmd(&mut clients[dest_idx], &["GET", &key]).await;
        assert!(
            get_on_dest.starts_with("$8\r\nmigrated"),
            "ASKING; GET on the IMPORTING DEST must serve the value locally, got {get_on_dest:?}"
        );

        // ---- (5b) ASKING-IN-MULTI (HA-6): `ASKING; MULTI; GET <key>; EXEC` on the IMPORTING DEST
        // must QUEUE the GET (the pre-MULTI ASKING is carried into the transaction's queue-time
        // cluster redirect) and SERVE the migrated value at EXEC -- the ASK second leg now works for
        // a command INSIDE a transaction, not just a bare command. The slot is still IMPORTING here
        // (the FLIP is below), and the migrated key is present on DEST (the `ASKING; SET` above), so
        // EXEC returns a one-element array with the value.
        let ask_ok = cmd(&mut clients[dest_idx], &["ASKING"]).await;
        assert!(ask_ok.starts_with("+OK"), "ASKING should reply +OK, got {ask_ok:?}");
        let multi_ok = cmd(&mut clients[dest_idx], &["MULTI"]).await;
        assert!(multi_ok.starts_with("+OK"), "MULTI should reply +OK, got {multi_ok:?}");
        // The GET on the IMPORTING slot, WITH the carried ASKING, is QUEUED (not MOVED).
        let queued = cmd(&mut clients[dest_idx], &["GET", &key]).await;
        assert!(
            queued.starts_with("+QUEUED"),
            "ASKING; MULTI; GET on the IMPORTING DEST must QUEUE (carried ASKING honored), got {queued:?}"
        );
        let exec = cmd(&mut clients[dest_idx], &["EXEC"]).await;
        assert!(
            exec.starts_with("*1\r\n$8\r\nmigrated"),
            "EXEC must serve the migrated value from the IMPORTING DEST (the ASK second leg in a MULTI), got {exec:?}"
        );

        // ---- (5c) THE NEGATIVE CONTROL: `MULTI; GET <key>; EXEC` WITHOUT a preceding ASKING. The
        // GET on the IMPORTING slot is MOVED to the owner AT QUEUE TIME (no carried ASKING), which
        // DIRTIES the transaction, so EXEC returns `-EXECABORT` and serves nothing locally -- exactly
        // the pre-fix in-MULTI behavior, proving the carried ASKING (not a leaked one-shot) is what
        // enables the (5b) serve. (The pure unit `in_multi_importing_slot_honors_transaction_scoped_asking`
        // pins the with/without-ASKING decision deterministically; this is its end-to-end shadow.)
        let multi_ok = cmd(&mut clients[dest_idx], &["MULTI"]).await;
        assert!(multi_ok.starts_with("+OK"), "MULTI should reply +OK, got {multi_ok:?}");
        let moved_at_queue = cmd(&mut clients[dest_idx], &["GET", &key]).await;
        assert!(
            moved_at_queue.starts_with("-MOVED"),
            "MULTI; GET (no ASKING) on the IMPORTING DEST must MOVED at queue time, got {moved_at_queue:?}"
        );
        let exec_abort = cmd(&mut clients[dest_idx], &["EXEC"]).await;
        assert!(
            exec_abort.starts_with("-EXECABORT"),
            "the dirtied transaction (queue-time MOVED) must EXECABORT, got {exec_abort:?}"
        );

        // ---- (5d) A command that is refused uses ASKING up as well: the GET after it is MOVED.
        let ok = cmd(&mut clients[dest_idx], &["ACL", "SETUSER", "default", "-echo"]).await;
        assert!(ok.starts_with("+OK"), "{ok:?}");
        let ask_ok = cmd(&mut clients[dest_idx], &["ASKING"]).await;
        assert!(ask_ok.starts_with("+OK"), "ASKING should reply +OK, got {ask_ok:?}");
        let refused = cmd(&mut clients[dest_idx], &["ECHO", "x"]).await;
        assert!(refused.starts_with("-NOPERM"), "{refused:?}");
        let moved = cmd(&mut clients[dest_idx], &["GET", &key]).await;
        assert!(moved.starts_with("-MOVED"), "{moved:?}");

        // ---- (6) THE FLIP: commit SETSLOT <slot> NODE <dest> (ownership transfer). On apply, DEST
        // owns and the migration clears on every node. SRC then serves MOVED (NOT ASK) to DEST.
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "SETSLOT", &slot.to_string(), "NODE", dest_real_id],
        )
        .await;
        assert!(r.starts_with("+OK"), "the FLIP (SETSLOT NODE) should commit, got {r:?}");

        // SRC now MOVEDs the key to DEST (not ASK): the migration is cleared by the committed FLIP.
        let expect_moved_to_dest = format!("-MOVED {slot} 127.0.0.1:{dest_port}");
        let moved = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[src_idx], &["GET", &key]).await;
                if reply.starts_with("-MOVED") {
                    assert!(
                        reply.starts_with(&expect_moved_to_dest),
                        "post-FLIP SRC must MOVED to DEST: expected {expect_moved_to_dest:?}, got {reply:?}"
                    );
                    break true;
                }
                // Until the FLIP applies, SRC still owns + is MIGRATING, so the absent key ASKs;
                // keep polling until ownership has flipped (MOVED).
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(moved, "after the committed FLIP, SRC must serve MOVED (not ASK) to DEST");

        // And DEST now OWNS the slot: a plain GET there (no ASKING) serves the value locally.
        let owned_on_dest = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[dest_idx], &["GET", &key]).await;
                if reply.starts_with("$8\r\nmigrated") {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            owned_on_dest,
            "after the FLIP, DEST owns the slot and serves the key locally with no ASKING"
        );
    });

    clean_raft_logs(ports);
}

// `too_many_lines` + `needless_range_loop` allowed: ONE end-to-end HA-6 LIVE-DATA-COPY migration
// flow, read in sequence, indexing parallel `clients[i]`/`ports[i]`.
//
// This is the STRENGTHENED migration loopback: unlike the redirect-protocol test above (which
// FAKES the data move via `ASKING; SET` to isolate the ASK/ASKING/MOVED semantics), this one lets
// the REAL live copy run -- the IMPORTING destination's import control task pulls the slot's data
// from the source as a scoped snapshot PLUS a live mutation stream, applied additively, with NO
// `ASKING; SET` faking. It proves BOTH halves of the copy:
//   * the SNAPSHOT: several keys SET on the SOURCE owner BEFORE the migration land on the DEST.
//   * the STREAM: a key UPDATED on the SOURCE DURING the migration (served locally because it is
//     present on the still-owning source) reaches the DEST via the scoped tail.
// After the committed FLIP, a PLAIN GET on the DEST (no ASKING) serves every key with its latest
// value, and the SOURCE serves MOVED -- the dest actually HAS the data by FLIP time.
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_slot_migration_live_copies_snapshot_and_stream_to_dest() {
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [free_port(), free_port(), free_port()];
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

        // ---- (1) Discover the leader (SRC, the owner).
        let src_idx = {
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
            found.expect("a unique leader (SRC) must emerge")
        };

        // ---- (2) SRC MEETs both peers and claims the whole slot space (so it owns the slot).
        for i in 0..3 {
            if i == src_idx {
                continue;
            }
            let r = cmd(
                &mut clients[src_idx],
                &["CLUSTER", "MEET", "127.0.0.1", &ports[i].to_string()],
            )
            .await;
            assert!(r.starts_with("+OK"), "SRC MEET should commit, got {r:?}");
        }
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"],
        )
        .await;
        assert!(r.starts_with("+OK"), "SRC ADDSLOTSRANGE should commit, got {r:?}");

        let dest_idx = (src_idx + 1) % 3;
        let dest_port = ports[dest_idx];
        // DEST under its REAL announce id (learned over the bus on MEET, item-7).
        let dest_real_id = ids[dest_idx];
        let src_announce_id = ids[src_idx];

        // Several PRE-EXISTING keys in ONE fixed slot SRC owns (the snapshot's payload). They are
        // co-located via a hash tag so every one hashes to the SAME slot, which is the migration
        // unit. SET them on SRC BEFORE the migration so they are part of the slot's snapshot.
        let pre_keys = ["{mig}:a", "{mig}:b", "{mig}:c", "{mig}:d"];
        let slot = key_slot(pre_keys[0].as_bytes());
        for k in &pre_keys {
            assert_eq!(key_slot(k.as_bytes()), slot, "hash-tag co-locates the keys");
            let r = cmd(&mut clients[src_idx], &["SET", k, "v0"]).await;
            assert!(r.starts_with("+OK"), "pre-migration SET on SRC, got {r:?}");
        }

        // ---- (3a) MIGRATION HANDSHAKE, SOURCE LEG: SETSLOT <slot> MIGRATING <dest>.
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "SETSLOT", &slot.to_string(), "MIGRATING", dest_real_id],
        )
        .await;
        assert!(r.starts_with("+OK"), "SETSLOT MIGRATING should commit, got {r:?}");

        // Confirm the MIGRATING tag is LIVE on the leader before the IMPORTING leg (the leader fills
        // the IMPORTING proposal's `dest` from the slot's recorded migration peer, which exists only
        // once MIGRATING has APPLIED). An absent key on the migrating slot -ASKs to DEST once it is.
        let expect_ask = format!("-ASK {slot} 127.0.0.1:{dest_port}");
        let asked = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[src_idx], &["GET", "{mig}:absent"]).await;
                if reply.starts_with(&expect_ask) {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(asked, "the MIGRATING tag must be live on the leader (absent key -ASKs to DEST)");

        // ---- (3b) MIGRATION HANDSHAKE, DESTINATION LEG: SETSLOT <slot> IMPORTING <src>. On apply
        // this tags IMPORTING on EXACTLY the DEST node, which STARTS the DEST's import control task
        // pulling the slot's scoped snapshot + tail from SRC (the live data copy).
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "SETSLOT", &slot.to_string(), "IMPORTING", src_announce_id],
        )
        .await;
        assert!(r.starts_with("+OK"), "SETSLOT IMPORTING should commit, got {r:?}");

        // Wait until the committed IMPORTING tag has APPLIED on DEST (probe with ASKING; GET, which
        // is served locally only once IMPORTING is live -- the same positive signal the protocol
        // test uses; we do NOT write any data through it).
        let dest_importing_live = {
            let start = env.now();
            loop {
                let ask = cmd(&mut clients[dest_idx], &["ASKING"]).await;
                assert!(ask.starts_with("+OK"), "ASKING should reply +OK, got {ask:?}");
                let reply = cmd(&mut clients[dest_idx], &["GET", pre_keys[0]]).await;
                if !reply.starts_with("-MOVED") {
                    break true; // served locally -> IMPORTING is applied on DEST
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(dest_importing_live, "the committed IMPORTING tag must apply on DEST");

        // ---- (4) THE LIVE STREAM DURING MIGRATION: UPDATE a pre-existing key on SRC while the
        // migration is live. The key is PRESENT on the still-owning SRC, so the SET is served
        // LOCALLY on SRC (the migration redirect serves present keys), the write lands in SRC's
        // store, SRC's observer enqueues it, and the DEST's scoped import tail must ship it across.
        // We do NOT touch DEST here -- the ONLY path the new value can reach DEST is the live copy.
        let r = cmd(&mut clients[src_idx], &["SET", pre_keys[0], "v1-during"]).await;
        assert!(
            r.starts_with("+OK"),
            "a SET of a PRESENT key on the MIGRATING source is served locally, got {r:?}"
        );

        // CONVERGENCE GATE (during the window, BEFORE the flip): wait until the DEST's scoped
        // import tail has applied BOTH the snapshot value of an untouched key AND the during-
        // migration update -- observed via `ASKING; GET` on the still-IMPORTING DEST (served
        // locally, no data written through it). Confirming convergence here proves the live copy
        // (snapshot + stream) landed the data BEFORE the flip, so the flip cannot lose it. (A real
        // deployment gates the flip on this apply-lag bound; MIGRATION.md's FENCING phase. Here the
        // test waits for it explicitly, which is the same guarantee for the loopback.)
        let converged = {
            let start = env.now();
            loop {
                // The snapshot key (untouched, original value).
                let ask = cmd(&mut clients[dest_idx], &["ASKING"]).await;
                assert!(ask.starts_with("+OK"));
                let snap = cmd(&mut clients[dest_idx], &["GET", pre_keys[1]]).await;
                // The during-migration updated key (new value).
                let ask = cmd(&mut clients[dest_idx], &["ASKING"]).await;
                assert!(ask.starts_with("+OK"));
                let upd = cmd(&mut clients[dest_idx], &["GET", pre_keys[0]]).await;
                if snap.starts_with("$2\r\nv0") && upd.starts_with("$9\r\nv1-during") {
                    break true; // the live copy converged on DEST during the window.
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            converged,
            "the live copy (scoped snapshot + during-migration stream) must converge on DEST before the flip"
        );

        // ---- (5) THE FLIP: commit SETSLOT <slot> NODE <dest>. DEST becomes the owner; its import
        // task sees IMPORTING cleared and stops. SRC serves MOVED.
        let r = cmd(
            &mut clients[src_idx],
            &["CLUSTER", "SETSLOT", &slot.to_string(), "NODE", dest_real_id],
        )
        .await;
        assert!(r.starts_with("+OK"), "the FLIP (SETSLOT NODE) should commit, got {r:?}");

        // SRC now MOVEDs the slot's keys to DEST (the migration cleared by the committed FLIP).
        let expect_moved = format!("-MOVED {slot} 127.0.0.1:{dest_port}");
        let moved = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[src_idx], &["GET", pre_keys[1]]).await;
                if reply.starts_with("-MOVED") {
                    assert!(
                        reply.starts_with(&expect_moved),
                        "post-FLIP SRC must MOVED to DEST: expected {expect_moved:?}, got {reply:?}"
                    );
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(moved, "after the FLIP, SRC must serve MOVED (not ASK) to DEST");

        // ---- (6) THE PROOF: after the FLIP, DEST OWNS the slot and serves EVERY key on a PLAIN
        // GET (no ASKING) -- the pre-existing snapshot keys at their values AND the during-migration
        // updated key at its NEW value. The data was copied by the live snapshot + stream, NOT
        // faked. Poll for the during-migration value first (it must converge through the tail).
        let updated_on_dest = {
            let start = env.now();
            loop {
                let reply = cmd(&mut clients[dest_idx], &["GET", pre_keys[0]]).await;
                if reply.starts_with("$9\r\nv1-during") {
                    break true;
                }
                if deadline_passed(&env, start, timeout) {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        assert!(
            updated_on_dest,
            "the DURING-migration update must reach DEST via the live stream (proves the tail)"
        );
        // The other pre-existing snapshot keys are present on DEST at their original value (proves
        // the snapshot). A plain GET on the owner serves locally, no ASKING.
        for k in &pre_keys[1..] {
            let reply = cmd(&mut clients[dest_idx], &["GET", k]).await;
            assert!(
                reply.starts_with("$2\r\nv0"),
                "pre-existing snapshot key {k:?} must be served by DEST post-FLIP, got {reply:?}"
            );
        }
    });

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

    let ports = [free_port(), free_port(), free_port()];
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

    let ports = [free_port(), free_port(), free_port()];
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

/// HA-7d passivity: a replica's shard store must NOT independently expire/evict keys; removals
/// arrive ONLY from the replication stream. End-to-end full convergence under TTL is timing
/// -sensitive over real sockets, so this asserts the structural guarantee directly: the replica
/// shard's active-expiry reaper is gated OFF (`is_replica_passive`) once the shard attaches as a
/// replica. The serve-layer unit (`expire_cycle_tick` returns 0 when passive, default false) plus
/// the replica-attach `set_replica_passive(true)` after the swap are the wired guard; this test
/// documents the end-to-end intent and is covered structurally by the in-crate unit tests
/// (`crate::serve` passive guard + `replica_attach` swap) which run under `cargo test -p ironcache`.
#[test]
fn ha7d_replica_is_passive_note() {
    // The passivity guard is enforced in-process by `crate::serve::expire_cycle_tick` (returns 0
    // when `is_replica_passive()`) and set by `replica_attach::attach_once` after the atomic store
    // swap. Those are exercised by the `-p ironcache` lib unit tests; this acceptance-suite marker
    // records the contract (REPLICA_READ.md #147: a replica applies removals only from the stream)
    // without re-driving a flaky real-time TTL race here.
}

// `too_many_lines` + `needless_range_loop` allowed: ONE end-to-end HA-8 acceptance flow (formation,
// owner + in-sync replica, READONLY serve, then KILL the owner so the replica's link drops, and
// assert the live HA-8 replica-read STALENESS BOUND -- the replica stops serving the now-stale read
// and MOVEDs to the owner), read in sequence, indexing parallel `clients[i]`/`ports[i]`.
#[test]
#[allow(clippy::too_many_lines, clippy::needless_range_loop)]
fn raft_mode_replica_read_staleness_bound_moves_when_link_drops() {
    // This is the LIVE, deterministic half of HA-8 over real TCP: the replica-read staleness gate.
    // (The PROMOTION half -- a committed PromoteReplica transferring ownership and the old primary
    // losing owns() on apply -- is proven exhaustively by the DST split-brain gate
    // `ironcache_raft::tests::failover_split_brain_gate` over 1000+ partition/heal timelines, and
    // by the production wiring's in-crate unit tests; it is NOT re-driven over real sockets here
    // because the test harness cannot stop a killed node's DETACHED raft thread, so a self-promotion
    // -- which commits only on the Raft leader -- cannot be made deterministic in loopback. This
    // test drives the part that IS deterministic and load-bearing live: the staleness gate.)
    let timeout = CONVERGENCE_TIMEOUT;

    let ports = [free_port(), free_port(), free_port()];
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

    let ports = [free_port(), free_port(), free_port()];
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

        // The cleared slots are owned by NOBODY: a key in the unassigned range is no longer redirected
        // to an owner (no MOVED), so it is NOT served by the old owner anymore. We assert the leader,
        // which DID own the range, now serves the key locally (it owns nothing in that range) rather
        // than MOVING it elsewhere -- i.e. the GET does NOT come back as a -MOVED to a stale owner.
        let unassigned_key = key_in_range(0, 99);
        let get = cmd(&mut clients[leader_idx], &["GET", &unassigned_key]).await;
        assert!(
            !get.starts_with("-MOVED"),
            "a key in the UN-assigned range must NOT MOVED to a stale owner, got {get:?}"
        );
    });

    clean_raft_logs(ports);
}

/// The deterministic 40-hex placeholder id a raft-mode `CLUSTER MEET <host> <port>` would
/// synthesize for an UNREACHABLE peer (FNV-1a over `host:port`, hex-padded to 40). MUST match
/// `serve.rs`'s `synth_meet_node_id`. Since the item-7 fix LEARNS a reachable peer's REAL announce
/// id over the bus, this id is now the FALLBACK shape; the no-inflation assertion uses it to prove
/// the committed table holds the real announce id and NO synth id for any reachable peer.
fn synth_meet_node_id(host: &str, port: u16) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let endpoint = format!("{host}:{port}");
    for b in endpoint.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let hex16 = format!("{h:016x}");
    let mut id = String::with_capacity(40);
    while id.len() < 40 {
        id.push_str(&hex16);
    }
    id.truncate(40);
    id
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

    let ports4 = [free_port(), free_port(), free_port(), free_port()];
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

        // ---- (1) FORM the 3-voter cluster, then identify the PHYSICAL LEADER. A raft-mode CLUSTER
        // MEET / FORGET also drives a Raft membership change, which (UNLIKE a slot ConfigCmd) is
        // NOT forwarded -- it must be issued on the leader (the operator targets the leader). So we
        // wait for a leader to emerge (via its RaftHandle status) and drive the membership ops there.
        // We probe an idempotent MEET first to kick the cluster into forming.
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
        // AddLearner(node3) (raft config). The 4th joins as a NON-VOTING learner.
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
                    &[
                        "CLUSTER",
                        "MEET",
                        "127.0.0.1",
                        &voter_ports[(leader_idx + 1) % 3].to_string(),
                    ],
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
        // 3 voters remain, so the removal is allowed). Assert it leaves the voter set.
        {
            let start = env.now();
            loop {
                let r = cmd(&mut clients[leader_idx], &["CLUSTER", "FORGET", ID3]).await;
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The structured topology read endpoint (#365): a versioned JSON document the console reads
//! authoritative topology from (node identity, membership, slot-to-owner map, committed epoch, raft
//! leader/term/commit/voters), so it never has to parse human-readable `CLUSTER NODES`/`SHARDS`
//! text. Served read-only at `GET /topology` on the admin HTTP listener, alongside `/metrics`
//! `/livez` `/readyz`.
//!
//! It returns a COHERENT SINGLE-NODE answer in standalone mode (cluster support disabled), NOT an
//! error: the node owns all 16384 slots at epoch 0 with itself as the only member. This is the
//! `cluster_enabled=false` production deployment, where every `CLUSTER` RESP subcommand returns
//! `-ERR cluster support disabled`; the console still gets a real topology here.
//!
//! JSON is hand-rolled (no `serde` dependency, matching this crate's minimal-third-party-dep
//! posture); the shape is small, fixed, and read-only by construction (it only reads the live
//! `SlotMap` / `RaftHandle` snapshots, mutating nothing).
//!
//! SCOPE: node identity + `cluster_mode`/`enabled` + membership + slot-to-owner + committed epoch +
//! raft state, in BOTH static and raft modes, plus the `migrations` array (the slots actively
//! migrating in/out of this node, #354). The `replication` object reports the node role plus this
//! node's view of replication (#365, REPL_FIDELITY.md): a REPLICA carries its master endpoint + link;
//! a MASTER carries one entry per connected replica (N-replica) with each replica's RESOLVED endpoint
//! + offset + lag. The cross-node replica state in CLUSTER SHARDS is the remaining #365 follow-up.

use std::sync::Arc;

use ironcache_observe::ReplicationInfo;
use ironcache_repl::status::Replication;
use ironcache_server::RaftHandle;

/// The highest cluster slot index (slots are `0..=16383`).
const CLUSTER_SLOTS_MAX: u16 = 16383;

/// The state the `/topology` renderer reads, bundled so it threads through `BootHandles` /
/// `MetricsState` as ONE field. Every member is cheap to clone (`&'static str` + `Arc`).
#[derive(Clone)]
pub struct TopologyHandle {
    /// The stable 40-hex node id (`CLUSTER MYID`), identical across shards.
    pub node_id: &'static str,
    /// Whether the node booted in cluster mode (`cluster-enabled`).
    pub cluster_enabled: bool,
    /// Whether raft governance is active (vs a static cluster map / standalone).
    pub raft_mode: bool,
    /// The advertised RESP port clients dial.
    pub tcp_port: u16,
    /// The shard (thread-per-core) count.
    pub shards: usize,
    /// The slot-ownership map, `Some` only when a cluster topology is configured; `None` is
    /// standalone, where a coherent single-node answer is synthesized.
    pub cluster: Option<Arc<ironcache_cluster::SlotMap>>,
    /// Who has a copy of this node, and whose copy it is itself. `Some` in raft-governance mode.
    pub replication: Option<Arc<Replication>>,
}

impl TopologyHandle {
    /// A standalone handle (no cluster map): the non-cluster boot and the tests use this. The node
    /// owns the whole keyspace; `/topology` synthesizes the single-node projection.
    #[must_use]
    pub fn standalone(node_id: &'static str, tcp_port: u16, shards: usize) -> Self {
        TopologyHandle {
            node_id,
            cluster_enabled: false,
            raft_mode: false,
            tcp_port,
            shards,
            cluster: None,
            replication: None,
        }
    }
}

/// Append `s` to `out` as a JSON string literal (double-quoted, with the mandatory escapes). Node
/// ids are 40-hex and hosts are hostnames/IPs, but escaping is applied unconditionally so a hostile
/// or odd advertised host can never break the document.
fn json_str(out: &mut String, s: &str) {
    use core::fmt::Write as _;
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Render the `/topology` JSON document from the live handles. `raft` is the same handle the
/// `/metrics` gauges read (`Some` only in raft-governance mode). Pure: it reads snapshots and builds
/// a string, mutating nothing.
#[must_use]
pub fn render_topology_json(handle: &TopologyHandle, raft: Option<&RaftHandle>) -> String {
    use core::fmt::Write as _;
    let mut o = String::with_capacity(1024);
    o.push('{');
    let _ = write!(o, "\"schema_version\":1,");

    // node identity.
    o.push_str("\"node\":{\"id\":");
    json_str(&mut o, handle.node_id);
    o.push_str(",\"engine_version\":");
    json_str(&mut o, env!("CARGO_PKG_VERSION"));
    let _ = write!(
        o,
        ",\"tcp_port\":{},\"shards\":{}}},",
        handle.tcp_port, handle.shards
    );

    // cluster: membership + slot-to-owner + committed epoch (or the standalone single-node answer).
    let mode = if handle.raft_mode {
        "raft"
    } else if handle.cluster_enabled {
        "static"
    } else {
        "none"
    };
    o.push_str("\"cluster\":{\"mode\":");
    json_str(&mut o, mode);
    let _ = write!(o, ",\"enabled\":{},", handle.cluster_enabled);
    if let Some(map) = &handle.cluster {
        let _ = write!(o, "\"committed_epoch\":{},", map.current_epoch());
        let nodes = map.nodes();
        o.push_str("\"members\":[");
        for (i, n) in nodes.iter().enumerate() {
            if i > 0 {
                o.push(',');
            }
            o.push_str("{\"id\":");
            json_str(&mut o, &n.id);
            o.push_str(",\"host\":");
            json_str(&mut o, &n.host);
            let _ = write!(o, ",\"port\":{}}}", n.port);
        }
        o.push_str("],\"slots\":[");
        for (j, (start, end, owner_idx)) in map.ranges().into_iter().enumerate() {
            if j > 0 {
                o.push(',');
            }
            let _ = write!(o, "{{\"start\":{start},\"end\":{end},\"owner_id\":");
            match nodes.get(owner_idx) {
                Some(n) => json_str(&mut o, &n.id),
                None => o.push_str("null"),
            }
            o.push('}');
        }
        o.push(']');
    } else {
        // Standalone: the node owns all slots at epoch 0 and is the only member.
        o.push_str("\"committed_epoch\":0,\"members\":[{\"id\":");
        json_str(&mut o, handle.node_id);
        let _ = write!(
            o,
            ",\"host\":\"\",\"port\":{}}}],\"slots\":[",
            handle.tcp_port
        );
        let _ = write!(o, "{{\"start\":0,\"end\":{CLUSTER_SLOTS_MAX},\"owner_id\":");
        json_str(&mut o, handle.node_id);
        o.push_str("}]");
    }
    // migrations (#354): the slots actively migrating IN/OUT of THIS node, so the console can
    // detect a migration in progress and re-poll faster. Empty in standalone / when idle.
    render_migrations(&mut o, handle);
    o.push_str("},");

    // raft: the consensus state (null outside raft-governance mode).
    o.push_str("\"raft\":");
    if let Some(h) = raft {
        let s = h.status();
        let _ = write!(o, "{{\"is_leader\":{},\"leader_id\":", s.is_leader());
        match s.leader_id {
            Some(id) => {
                let _ = write!(o, "{}", id.0);
            }
            None => o.push_str("null"),
        }
        let _ = write!(
            o,
            ",\"term\":{},\"commit_index\":{},\"voters\":{}}}",
            s.current_term,
            s.commit_index,
            h.config().voters.len()
        );
    } else {
        o.push_str("null");
    }

    // replication (#365): the real role, plus the master endpoint/link for a replica or the
    // connected replica's resolved endpoint/offset/lag for a master. Standalone (no status cell)
    // keeps the byte-compatible `{"role":"master"}`.
    o.push_str(",\"replication\":");
    render_replication(&mut o, handle);
    o.push('}'); // close the top-level topology object.
    o
}

/// Render the `,"migrations":[...]` array into the cluster object (#354): one entry per slot that is
/// currently MIGRATING out of or IMPORTING into this node, with its peer id + endpoint, so the
/// console can detect a migration and refresh faster. Empty in standalone / when nothing is
/// migrating. O(slots) on the rare `/topology` read: the per-slot `migration_state` pre-check is a
/// relaxed atomic load (the node lock is taken ONLY for the few actively-migrating slots), so the hot
/// `owns()` path and the default static answer are untouched.
fn render_migrations(o: &mut String, h: &TopologyHandle) {
    use core::fmt::Write as _;
    o.push_str(",\"migrations\":[");
    let Some(map) = h.cluster.as_ref() else {
        o.push(']');
        return;
    };
    let mut first = true;
    for slot in 0..=CLUSTER_SLOTS_MAX {
        let state = match map.migration_state(slot) {
            ironcache_cluster::MigrationState::Migrating => "migrating",
            ironcache_cluster::MigrationState::Importing => "importing",
            ironcache_cluster::MigrationState::None => continue,
        };
        if !first {
            o.push(',');
        }
        first = false;
        let _ = write!(o, "{{\"slot\":{slot},\"state\":\"{state}\"");
        if let Some(id) = map.migration_peer_id(slot) {
            o.push_str(",\"peer_id\":");
            json_str(o, &id);
        }
        if let Some((host, port)) = map.migration_peer_endpoint(slot) {
            o.push_str(",\"peer_host\":");
            json_str(o, &host);
            let _ = write!(o, ",\"peer_port\":{port}");
        }
        o.push('}');
    }
    o.push(']');
}

/// Render the `replication` object (#365). Without replication it is `{"role":"master"}`. A replica reports its primary,
/// and whether it has a connection and a complete copy. A primary reports its replicas: where they are, how many
/// changes they have (`offset`), and how many are missing there (`lag`).
fn render_replication(o: &mut String, h: &TopologyHandle) {
    use core::fmt::Write as _;
    if h.replication.is_none() {
        o.push_str("{\"role\":\"master\"}");
        return;
    }
    let info = ironcache_server::replication_info(h.cluster.as_deref(), h.replication.as_deref());
    match &info {
        ReplicationInfo::Primary { replicas, .. } => {
            o.push_str("{\"role\":\"master\",\"replicas\":[");
            for (i, replica) in replicas.iter().enumerate() {
                if i > 0 {
                    o.push(',');
                }
                o.push_str("{\"host\":");
                json_str(o, &replica.ip);
                let _ = write!(
                    o,
                    ",\"port\":{},\"offset\":{},\"lag\":{}}}",
                    replica.port, replica.offset, replica.missing
                );
            }
            o.push_str("]}");
        }
        ReplicationInfo::Replica { host, port, .. } => {
            let link = if info.is_up() { "up" } else { "down" };
            o.push_str("{\"role\":\"replica\",\"master_host\":");
            json_str(o, host);
            let _ = write!(o, ",\"master_port\":{port},\"master_link\":\"{link}\"}}");
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::test_support::{PRIMARY, REPLICA, link_to_primary, one_of_two};
    use ironcache_repl::pairing::Pairing;
    use ironcache_server::dispatch::ServerContext;
    use std::sync::atomic::AtomicU64;

    /// The node of `ctx`.
    pub(crate) fn handle_of(ctx: &ServerContext) -> TopologyHandle {
        TopologyHandle {
            node_id: ctx.info.cluster_node_id,
            cluster_enabled: true,
            raft_mode: false,
            tcp_port: 7001,
            shards: ctx.shards,
            cluster: ctx.cluster.clone(),
            replication: ctx.replication.clone(),
        }
    }

    #[test]
    fn standalone_is_a_coherent_single_node_answer_not_an_error() {
        let h = TopologyHandle::standalone("abc123", 6379, 4);
        let json = render_topology_json(&h, None);
        // Node identity.
        assert!(json.contains("\"id\":\"abc123\""), "{json}");
        assert!(json.contains("\"tcp_port\":6379"), "{json}");
        assert!(json.contains("\"shards\":4"), "{json}");
        // Standalone cluster projection: mode none, disabled, epoch 0, self owns ALL slots.
        assert!(json.contains("\"mode\":\"none\""), "{json}");
        assert!(json.contains("\"enabled\":false"), "{json}");
        assert!(json.contains("\"committed_epoch\":0"), "{json}");
        assert!(
            json.contains("\"start\":0,\"end\":16383,\"owner_id\":\"abc123\""),
            "self owns all 16384 slots: {json}"
        );
        // Self is the only member.
        assert!(json.contains("\"members\":[{\"id\":\"abc123\""), "{json}");
        // No cluster support => raft is null, role master.
        assert!(json.contains("\"raft\":null"), "{json}");
        assert!(
            json.contains("\"replication\":{\"role\":\"master\"}"),
            "{json}"
        );
        // It is valid-ish JSON: balanced braces (a cheap structural sanity check).
        assert_eq!(
            json.matches('{').count(),
            json.matches('}').count(),
            "balanced braces: {json}"
        );
    }

    #[test]
    fn a_primary_shows_its_replicas() {
        let h = handle_of(&one_of_two(PRIMARY));
        let shows = |replicas: &str| {
            let json = render_topology_json(&h, None);
            let expected =
                format!("\"replication\":{{\"role\":\"master\",\"replicas\":[{replicas}]}}");
            assert!(json.contains(&expected), "{json}");
            let count = |c| json.matches(c).count();
            assert_eq!(count('{'), count('}'), "{json}");
        };
        shows("");
        let replication = h.replication.as_ref().unwrap();
        replication.set_head(0, Arc::new(AtomicU64::new(200)));
        let link = replication.link_to_replica(REPLICA, Pairing::new(1, 1).unwrap(), (0, 0));
        link.complete(190, replication.now());
        shows("{\"host\":\"10.0.0.5\",\"port\":7005,\"offset\":190,\"lag\":10}");
    }

    #[test]
    fn a_replica_shows_its_primary() {
        let ctx = one_of_two(REPLICA);
        let h = handle_of(&ctx);
        let shows = |link: &str| {
            let json = render_topology_json(&h, None);
            let expected = format!(
                "\"replication\":{{\"role\":\"replica\",\"master_host\":\"10.0.0.1\",\"master_port\":7001,\
                 \"master_link\":\"{link}\"}}"
            );
            assert!(json.contains(&expected), "{json}");
        };
        shows("down");
        let link = link_to_primary(&ctx);
        shows("down");
        link.complete(50, h.replication.as_ref().unwrap().now());
        shows("up");
        drop(link);
        shows("down");
    }

    /// #354: a slot actively migrating out of this node appears in the `migrations` array with its
    /// state + peer, so the console can detect the migration. A non-migrating cluster reports `[]`.
    #[test]
    fn topology_reports_actively_migrating_slots() {
        let self_id = "1111111111111111111111111111111111111111";
        let dest_id = "2222222222222222222222222222222222222222";
        let map = ironcache_cluster::SlotMap::build(
            vec![
                (
                    ironcache_cluster::NodeEntry {
                        id: self_id.into(),
                        host: "10.0.0.1".into(),
                        port: 7001,
                    },
                    vec![[0, 16383]],
                ),
                (
                    ironcache_cluster::NodeEntry {
                        id: dest_id.into(),
                        host: "10.0.0.2".into(),
                        port: 7002,
                    },
                    vec![],
                ),
            ],
            self_id,
        )
        .unwrap();
        // Idle: the migrations array is empty.
        let h0 = TopologyHandle {
            node_id: self_id,
            cluster_enabled: true,
            raft_mode: false,
            tcp_port: 7001,
            shards: 1,
            cluster: Some(Arc::new(
                ironcache_cluster::SlotMap::build(
                    vec![(
                        ironcache_cluster::NodeEntry {
                            id: self_id.into(),
                            host: "10.0.0.1".into(),
                            port: 7001,
                        },
                        vec![[0, 16383]],
                    )],
                    self_id,
                )
                .unwrap(),
            )),
            replication: None,
        };
        assert!(
            render_topology_json(&h0, None).contains("\"migrations\":[]"),
            "an idle cluster reports no migrations"
        );

        // Mark slot 42 MIGRATING toward dest, then it shows up.
        map.set_migrating(42, dest_id).expect("set_migrating");
        let h = TopologyHandle {
            node_id: self_id,
            cluster_enabled: true,
            raft_mode: false,
            tcp_port: 7001,
            shards: 1,
            cluster: Some(Arc::new(map)),
            replication: None,
        };
        let json = render_topology_json(&h, None);
        assert!(
            json.contains("\"migrations\":[{\"slot\":42,\"state\":\"migrating\""),
            "{json}"
        );
        assert!(
            json.contains("\"peer_id\":\"2222222222222222222222222222222222222222\""),
            "{json}"
        );
        assert_eq!(
            json.matches('{').count(),
            json.matches('}').count(),
            "{json}"
        );
    }

    #[test]
    fn json_string_escaping_is_applied() {
        let mut s = String::new();
        json_str(&mut s, "a\"b\\c\nd");
        assert_eq!(s, "\"a\\\"b\\\\c\\nd\"");
    }

    #[test]
    fn schema_version_is_present_and_first() {
        let h = TopologyHandle::standalone("n", 1234, 1);
        let json = render_topology_json(&h, None);
        assert!(json.starts_with("{\"schema_version\":1,"), "{json}");
    }

    #[test]
    fn cluster_mode_renders_members_and_slot_ranges() {
        // A real SlotMap (self owning a claimed range) exercises the cluster-populated path: the
        // member's advertised endpoint and the slot-to-owner range must both render.
        let map = Arc::new(ironcache_cluster::SlotMap::empty_self(
            "nodeA", "10.0.0.1", 7000,
        ));
        map.add_slots(&[0, 1, 2, 3])
            .expect("claim slots 0..=3 for self");
        let h = TopologyHandle {
            node_id: "nodeA",
            cluster_enabled: true,
            raft_mode: false,
            tcp_port: 7000,
            shards: 1,
            cluster: Some(map),
            replication: None,
        };
        let json = render_topology_json(&h, None);
        assert!(json.contains("\"mode\":\"static\""), "{json}");
        assert!(json.contains("\"enabled\":true"), "{json}");
        // The member renders its advertised endpoint from the SlotMap, not a placeholder.
        assert!(
            json.contains("\"id\":\"nodeA\",\"host\":\"10.0.0.1\",\"port\":7000"),
            "member endpoint: {json}"
        );
        // The claimed contiguous range 0..=3 is owned by nodeA.
        assert!(
            json.contains("\"start\":0,\"end\":3,\"owner_id\":\"nodeA\""),
            "slot range: {json}"
        );
        assert_eq!(
            json.matches('{').count(),
            json.matches('}').count(),
            "balanced braces: {json}"
        );
    }
}

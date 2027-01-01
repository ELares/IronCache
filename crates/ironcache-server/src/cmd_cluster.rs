// SPDX-License-Identifier: MIT OR Apache-2.0
//! The `CLUSTER` command family (CLUSTER_CONTRACT.md #70, slice 1).
//!
//! This is the client-contract FOUNDATION: it gives IronCache the `CLUSTER` command surface
//! a real Redis presents, byte-for-byte, plus the pure CRC16/XMODEM `CLUSTER KEYSLOT`
//! projection. It performs NO routing change, NO MOVED/ASK redirection, NO slot map
//! mutation, and NO gossip/Raft (those are later slices). The Compatible tenet governs:
//! every reply here matches a real Redis exactly, with one documented divergence (the
//! single-node auto-slots simplification, below).
//!
//! Two modes, gated on `ctx.info.cluster_enabled` exactly like Redis's `clusterCommand`:
//!
//! * cluster-DISABLED (`cluster-enabled no`, slice-1 default): a real Redis rejects EVERY
//!   `CLUSTER` subcommand at the top of `clusterCommand` with
//!   `-ERR This instance has cluster support disabled` (src/cluster.c, the
//!   `server.cluster_enabled == 0` gate). There is NO per-subcommand carve-out; even
//!   KEYSLOT/INFO/SLOTS are rejected. We do the same: a disabled instance returns that
//!   error for ALL subcommands that there are.
//!
//! * cluster-ENABLED (`cluster-enabled yes`): the introspection subcommands (KEYSLOT /
//!   MYID / INFO / SLOTS / SHARDS / NODES / COUNTKEYSINSLOT / GETKEYSINSLOT / HELP) reply,
//!   and the topology-mutation subcommands (MEET / ADDSLOTS / SETSLOT / ...) return the
//!   single-node "not supported" error (runtime topology mutation is a later slice).
//!
//! ## Slice 2: map-driven multi-node projection
//!
//! When a STATIC topology is configured (`ctx.cluster.is_some()`), the introspection
//! subcommands project the REAL multi-node map: SLOTS / SHARDS / NODES render every node's
//! coalesced slot ranges (from `SlotMap::ranges()`), and INFO reports the map's
//! `cluster_known_nodes` / `cluster_size` / `cluster_slots_assigned`. When NO topology is
//! configured (`ctx.cluster.is_none()`, even if cluster mode is enabled), the slice-1
//! single-node-owns-all bodies (the `*_singlenode` helpers) render exactly as before. A
//! topology is opt-in, so every slice-1 test stays green via the fallback.
//!
//! The node id and the cluster-enabled flag come from [`ServerContext::info`] (the
//! boot-stable [`ironcache_observe::ServerInfo`]).
//!
//! ## Slice-1 single-node divergence (documented)
//!
//! A cluster-ENABLED IronCache node is treated as a single-node cluster that AUTO-OWNS all
//! 16384 slots, so CLUSTER INFO reports `cluster_slots_assigned:16384` / `cluster_size:1`
//! and SLOTS/SHARDS/NODES render one `0-16383` range owned by self. A fresh real-Redis
//! cluster-enabled node owns NO slots until `CLUSTER ADDSLOTS`; multi-node slot assignment,
//! `CLUSTER ADDSLOTS`, MOVED/ASK redirection, and CROSSSLOT enforcement arrive in slice 2.
//! This is the ONE deliberate divergence from Redis; everything else matches.

use crate::cmd_util::{ascii_upper, parse_i64};
use crate::dispatch::ServerContext;
use crate::replication::replication_info;
use crate::subcommands::{help, no_such, split, syntax_error};
use bytes::Bytes;
use ironcache_cluster::{BumpEpoch, Member, NodeEntry, OwnMove, SlotMutError};
use ironcache_observe::ReplicationInfo;
use ironcache_protocol::{CLUSTER_SLOTS, ErrorReply, Request, Value, key_slot};
use std::collections::BTreeSet;
use std::fmt::Write as _;

/// `CLUSTER <subcommand> [args]` (CLUSTER_CONTRACT.md #70, slice 1). Matches on the
/// UPPERCASED subcommand.
///
/// `CLUSTER` is never key-routed (`AlwaysHome`): it runs on the home shard and reads only
/// the immutable server facts in `ctx.info` (the node id, the listen addr, the
/// cluster-enabled flag), so it takes neither the store nor any connection state.
///
/// The dispatch order matches Redis's `clusterCommand`:
///   1. cluster DISABLED -> `-ERR This instance has cluster support disabled` for EVERY
///      subcommand (the `server.cluster_enabled == 0` gate, NO per-subcommand carve-out);
///   2. cluster ENABLED -> the introspection subcommands reply with single-node values and
///      the topology-mutation subcommands return the single-node "not supported" error.
///
/// Slice-1 single-node simplification (documented in the module header and
/// CLUSTER_CONTRACT.md): an enabled node auto-owns all 16384 slots, whereas a fresh real
/// cluster-enabled Redis owns none until `CLUSTER ADDSLOTS`.
#[must_use]
pub fn cmd_cluster(ctx: &ServerContext, req: &Request) -> Value {
    // 1. Cluster-disabled gate (Redis parity). A real Redis with `cluster-enabled no`
    // rejects EVERY CLUSTER subcommand at the top of clusterCommand with
    // `-ERR This instance has cluster support disabled` (src/cluster.c, the
    // `server.cluster_enabled == 0` gate). There is NO introspection carve-out, so KEYSLOT,
    // INFO, SLOTS, MYID, etc. are all rejected too. This must run BEFORE the subcommand
    // match.
    if !ctx.info.cluster_enabled {
        return Value::error(ErrorReply::cluster_disabled());
    }

    // 2. Cluster-ENABLED: the introspection subcommands reply with single-node values.
    let (sub, args) = split(req);
    match (sub.as_slice(), args) {
        // -- These only look, so everybody may use them (`crate::subcommands`).
        // A pure projection, CLUSTER_CONTRACT.md #70.
        (b"KEYSLOT", [key]) => Value::Integer(i64::from(key_slot(key))),
        (b"MYID", []) => cluster_myid(ctx),
        (b"INFO", []) => cluster_info(ctx),
        (b"SLOTS", []) => cluster_slots(ctx),
        (b"SHARDS", []) => cluster_shards(ctx),
        (b"NODES", []) => cluster_nodes(ctx),
        (b"COUNTKEYSINSLOT", [slot]) => cluster_countkeysinslot(slot),
        (b"GETKEYSINSLOT", [slot, count]) => cluster_getkeysinslot(slot, count),
        (b"HELP", []) => cluster_help(),
        // -- These change the cluster, so they are for admins.
        // Slice-3 topology-mutation subcommands: each drives a `SlotMap` mutator (the real
        // local self-formation surface). Inter-node SYNC of these is slice 3b; here a node
        // mutates only its OWN view. Cluster mode is enabled (the gate above), so `ctx.cluster`
        // is `Some` per the slice-3 boot wiring; the `None` arm is a defensive fallback.
        (b"ADDSLOTS", slots) => cluster_addslots(ctx, slots),
        (b"DELSLOTS", slots) => cluster_delslots(ctx, slots),
        (b"ADDSLOTSRANGE", ranges) => cluster_addslotsrange(ctx, ranges),
        (b"DELSLOTSRANGE", ranges) => cluster_delslotsrange(ctx, ranges),
        (b"SETSLOT", [slot, action, node @ ..]) => cluster_setslot(ctx, slot, action, node),
        (b"FLUSHSLOTS", []) => cluster_flushslots(ctx),
        (b"MEET", [host, port]) => cluster_meet(ctx, host, port, None),
        (b"MEET", [host, port, bus_port]) => cluster_meet(ctx, host, port, Some(bus_port)),
        (b"FORGET", [node_id]) => cluster_forget(ctx, node_id),
        (b"BUMPEPOCH", []) => cluster_bumpepoch(ctx),
        (b"SET-CONFIG-EPOCH", [epoch]) => cluster_set_config_epoch(ctx, epoch),
        // This only shows the plan. With Raft, `REBALANCE APPLY` has been dealt with before this.
        (b"REBALANCE", []) => cluster_rebalance(ctx, None),
        (b"REBALANCE", [mode]) => cluster_rebalance(ctx, Some(mode)),
        // With Raft, these have been dealt with before this, too.
        (
            b"REPLICATE" | b"FAILOVER" | b"RECOVER" | b"MIGRATESLOTS" | b"CANCELSLOTMIGRATIONS",
            _,
        ) => Value::error(needs_raft(&String::from_utf8_lossy(&sub))),
        (b"RESET", _) => Value::error(ErrorReply::err("CLUSTER RESET is not supported")),
        (b"MEET" | b"REBALANCE", _) => Value::error(syntax_error(req)),
        _ => Value::error(no_such(req)),
    }
}

/// The reply to a command that is about something the nodes have to agree on, if there is no Raft.
fn needs_raft(what: &str) -> ErrorReply {
    ErrorReply::err(format!(
        "CLUSTER {what} needs a cluster whose nodes decide together (cluster_mode = \"raft\")"
    ))
}

/// The resolved leadership picture for a raft-LEADER-only operation issued on this node
/// (PROD-9 leader-hint). The serve-layer CLUSTER mutator (a raft propose) renders this into a
/// NOTLEADER error so an operator who hit a FOLLOWER knows WHERE to retry; the CLUSTER
/// introspection projections use the resolved leader to mark the leader / role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaderHint {
    /// THIS node is the recognized leader, so a leader-only op proceeds here (no redirect). The
    /// single-node / no-raft case also resolves here: there is exactly one node, its own leader.
    SelfIsLeader,
    /// A PEER is the leader and its advertised CLIENT `host:port` resolved from the committed slot
    /// map (the SAME advertised endpoint `CLUSTER SHARDS` / `CLUSTER SLOTS` report). The operator
    /// reissues the leader-only op there.
    Client(String),
    /// A peer is the leader but its advertised client endpoint is NOT resolvable from the slot map
    /// (a leader known to raft but not yet present in this node's committed node table). Degrade to
    /// the first 16 digits of the leader's id, which is all that raft has of it. No other node begins with them.
    NodeId(String),
    /// NO leader is currently recognized (a forming cluster / an in-progress election). The operator
    /// retries after one is elected.
    NoLeader,
}

/// Resolve which node is the raft LEADER for a leader-only op issued here (PROD-9). Reads the
/// leader the raft handle recognizes (the watched `leader_id`, a cheap non-blocking status read --
/// no new cross-shard race, the determinism seam is respected: the pure engine stays pure and this
/// resolution lives in the adapter layer) and maps it to the leader's ADVERTISED CLIENT endpoint
/// via the committed slot map (`ctx.cluster`), the SAME announce-id -> client host:port mapping
/// `CLUSTER SHARDS` projects.
///
/// * NO raft handle (single-node / non-raft mode) -> [`LeaderHint::SelfIsLeader`]: there is exactly
///   one node, its own leader, so a leader-only op just succeeds (byte-identical default).
/// * the handle recognizes SELF as leader -> [`LeaderHint::SelfIsLeader`].
/// * a PEER is leader and its announce id is in the committed node table -> [`LeaderHint::Client`]
///   with that node's advertised `host:port`.
/// * a peer is leader but NOT in the committed table -> [`LeaderHint::NodeId`] (degrade to the
///   beginning of the leader's announce id).
/// * no leader recognized -> [`LeaderHint::NoLeader`].
#[must_use]
pub fn resolve_leader_hint(ctx: &ServerContext) -> LeaderHint {
    // No raft control plane (single-node / static mode): this node is its own leader.
    let Some(raft) = ctx.raft.as_ref() else {
        return LeaderHint::SelfIsLeader;
    };
    // The leader the engine recognizes; `None` is a forming cluster / in-progress election.
    let Some(leader) = raft.leader_id() else {
        return LeaderHint::NoLeader;
    };
    // This node IS the leader -> the leader-only op proceeds here.
    if leader == raft.node_id() {
        return LeaderHint::SelfIsLeader;
    }
    // A PEER is the leader: resolve its ADVERTISED CLIENT endpoint from the committed slot map,
    // matching the leader's announce id back to its `NodeId` with the SAME derivation the boot
    // wiring used (`ironcache_raft_net::node_id_from_announce`), so the leader_id always maps to the
    // node whose first 16 hex announce digits equal it. This is the exact host:port `CLUSTER SHARDS`
    // would report for that node.
    if let Some(map) = ctx.cluster.as_deref() {
        for n in map.nodes() {
            if ironcache_raft_net::node_id_from_announce(&n.id) == leader {
                return LeaderHint::Client(format!("{}:{}", n.host, n.port));
            }
        }
    }
    // The leader is known to raft but its client endpoint is not resolvable (it is not yet in this
    // node's committed table): degrade to naming the beginning of the leader's announce node-id.
    LeaderHint::NodeId(format!("{:016x}", leader.0))
}

/// The 40-hex announce id of the node THIS node recognizes as the raft leader, resolved from the
/// committed slot map (PROD-9), or `None` when there is no raft handle / no leader recognized / the
/// leader is not in the committed node table. Used by the CLUSTER introspection projections to mark
/// which table entry is the raft leader WITHOUT a trial-and-error redirect. Self-as-leader resolves
/// to self's announce id (the introspection then flags self as the leader).
#[must_use]
fn leader_announce_id(ctx: &ServerContext) -> Option<String> {
    let raft = ctx.raft.as_ref()?;
    let leader = raft.leader_id()?;
    let map = ctx.cluster.as_deref()?;
    map.nodes()
        .into_iter()
        .find(|n| ironcache_raft_net::node_id_from_announce(&n.id) == leader)
        .map(|n| n.id.to_string())
}

/// The `Some(map)` slot map for a mutator subcommand, or the documented not-supported error
/// when there is no map (a defensive fallback; the slice-3 boot wiring always supplies a map
/// for a cluster-enabled node).
fn cluster_map<'a>(
    ctx: &'a ServerContext,
    sub: &str,
) -> Result<&'a std::sync::Arc<ironcache_cluster::SlotMap>, Value> {
    ctx.cluster.as_ref().ok_or_else(|| {
        Value::error(ErrorReply::err(format!(
            "{sub} is not supported on a single-node cluster"
        )))
    })
}

/// Wrap a [`SlotMutError`] into the `-ERR <message>` reply.
/// `SlotMutError::Display` is byte-exact to Redis's `clusterCommand` message (cluster_legacy.c),
/// so the reply matches Redis on the parity cases (busy / unassigned / unknown-node / forget-self
/// / the epoch errors).
fn mut_err(e: &SlotMutError) -> Value {
    Value::error(ErrorReply::err(e.to_string()))
}

/// `CLUSTER ADDSLOTS <slot> [<slot> ...]` -> claim each slot for self.
fn cluster_addslots(ctx: &ServerContext, slots: &[Bytes]) -> Value {
    let slots = match parse_slot_list(slots) {
        Ok(s) => s,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "ADDSLOTS") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match map.add_slots(&slots) {
        Ok(()) => Value::ok(),
        Err(e) => mut_err(&e),
    }
}

/// `CLUSTER DELSLOTS <slot> [<slot> ...]` -> release each slot.
fn cluster_delslots(ctx: &ServerContext, slots: &[Bytes]) -> Value {
    let slots = match parse_slot_list(slots) {
        Ok(s) => s,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "DELSLOTS") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match map.del_slots(&slots) {
        Ok(()) => Value::ok(),
        Err(e) => mut_err(&e),
    }
}

/// `CLUSTER ADDSLOTSRANGE <start> <end> [<start> <end> ...]` -> claim each inclusive range for
/// self. The args after the subcommand must come in pairs. Each `start`/`end`
/// is a valid slot and `start <= end`; the full expanded slot set is added all-or-nothing.
fn cluster_addslotsrange(ctx: &ServerContext, ranges: &[Bytes]) -> Value {
    let slots = match parse_slot_ranges(ranges, "cluster|addslotsrange") {
        Ok(s) => s,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "ADDSLOTSRANGE") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match map.add_slots(&slots) {
        Ok(()) => Value::ok(),
        Err(e) => mut_err(&e),
    }
}

/// `CLUSTER DELSLOTSRANGE <start> <end> [<start> <end> ...]` -> release each inclusive range.
fn cluster_delslotsrange(ctx: &ServerContext, ranges: &[Bytes]) -> Value {
    let slots = match parse_slot_ranges(ranges, "cluster|delslotsrange") {
        Ok(s) => s,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "DELSLOTSRANGE") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match map.del_slots(&slots) {
        Ok(()) => Value::ok(),
        Err(e) => mut_err(&e),
    }
}

/// `CLUSTER SETSLOT <slot> <NODE|MIGRATING|IMPORTING> <node-id>` / `<slot> STABLE` -> flip the
/// slot's owner (NODE) or note that an operator moves its keys by hand (MIGRATING / IMPORTING /
/// STABLE) on the LOCAL static slot map. NODE/MIGRATING/IMPORTING take a node id; STABLE
/// takes none. In RAFT mode these become committed proposals (handled in the serve
/// router, not here); this static-path arm mutates the node-local view directly (slice 3 semantics),
/// now extended with the migration verbs since the `SlotMap` carries the (additive, owns()-inert)
/// migration state.
fn cluster_setslot(ctx: &ServerContext, slot: &[u8], action: &[u8], node: &[Bytes]) -> Value {
    let slot = match parse_slot_strict(slot) {
        Ok(s) => s,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "SETSLOT") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match (ascii_upper(action).as_slice(), node) {
        (b"NODE", [node_id]) => {
            // The committed FLIP (also clears any in-flight migration on the slot, in the SlotMap).
            let node_id = String::from_utf8_lossy(node_id);
            match map.set_slot_node(slot, &node_id) {
                Ok(()) => Value::ok(),
                Err(e) => mut_err(&e),
            }
        }
        (b"MIGRATING", [dest]) => {
            // HA-6 source-side: tag the slot MIGRATING toward the named dest (additive state, never
            // touches owns()). The dest must be a known node.
            let dest = String::from_utf8_lossy(dest);
            match map.set_migrating(slot, &dest) {
                Ok(()) => Value::ok(),
                Err(e) => mut_err(&e),
            }
        }
        (b"IMPORTING", [src]) => {
            // HA-6 destination-side: tag the slot IMPORTING from the named src. The src must be
            // known.
            let src = String::from_utf8_lossy(src);
            match map.set_importing(slot, &src) {
                Ok(()) => Value::ok(),
                Err(e) => mut_err(&e),
            }
        }
        (b"STABLE", []) => {
            // HA-6: clear the slot's migration state (the abort path; always succeeds, idempotent).
            map.clear_migration(slot);
            Value::ok()
        }
        _ => Value::error(setslot_error()),
    }
}

/// The reply to an unknown action of `CLUSTER SETSLOT` as well as to a known one with a word too many or
/// too few: both have the same text in Redis.
#[must_use]
pub fn setslot_error() -> ErrorReply {
    ErrorReply::err("Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP")
}

/// `CLUSTER FLUSHSLOTS`, without Raft: this node gives up all slots that it has.
///
/// In Redis, the node must be empty. Here it may have keys: they stay there, but clients can't reach them any more.
fn cluster_flushslots(ctx: &ServerContext) -> Value {
    let map = match cluster_map(ctx, "FLUSHSLOTS") {
        Ok(m) => m,
        Err(v) => return v,
    };
    map.flush_slots();
    Value::ok()
}

/// `CLUSTER MEET <ip> <port> [<bus-port>]` -> add the named node to this node's table. Slice 3
/// records the node locally (no handshake / gossip yet, slice 3b). The optional
/// cluster-bus port is accepted but unused. The new node's id is unknown until gossip, so a
/// deterministic placeholder id is synthesized from the endpoint so the entry is addressable by
/// `SETSLOT` / `FORGET` in this slice (documented divergence).
fn cluster_meet(ctx: &ServerContext, host: &[u8], port: &[u8], bus_port: Option<&Bytes>) -> Value {
    let (host, port) = match parse_address(host, port, bus_port) {
        Ok(address) => address,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "MEET") {
        Ok(m) => m,
        Err(v) => return v,
    };
    let id = ironcache_cluster::made_up_id(&host, port);
    map.meet(NodeEntry {
        id: id.into_boxed_str(),
        host: host.into_boxed_str(),
        port,
    });
    Value::ok()
}

/// The host and the port that `CLUSTER MEET` names. The optional cluster-bus port has to be a number. Which one it is
/// only matters in raft mode, since the port follows from the one for clients.
pub fn parse_address(
    host: &[u8],
    port: &[u8],
    bus_port: Option<&Bytes>,
) -> Result<(String, u16), ErrorReply> {
    let invalid = |what: &str| Err(ErrorReply::err(format!("Invalid {what}")));
    let host = String::from_utf8_lossy(host).into_owned();
    let as_sent = String::from_utf8_lossy(port);
    // The three texts are Redis's.
    let Some(number) = parse_i64(port) else {
        return invalid(&format!("base port specified: {as_sent}"));
    };
    if let Some(bus_port) = bus_port.filter(|port| parse_i64(port).is_none()) {
        let as_sent = String::from_utf8_lossy(bus_port);
        return invalid(&format!("bus port specified: {as_sent}"));
    }
    match u16::try_from(number) {
        Ok(port) if port != 0 => Ok((host, port)),
        _ => invalid(&format!("node address specified: {host}:{as_sent}")),
    }
}

/// `CLUSTER FORGET <node-id>` -> remove the node from this node's table (reindexing ownership).
fn cluster_forget(ctx: &ServerContext, node_id: &[u8]) -> Value {
    let node_id = String::from_utf8_lossy(node_id);
    let map = match cluster_map(ctx, "FORGET") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match map.forget(&node_id) {
        Ok(()) => Value::ok(),
        Err(e) => mut_err(&e),
    }
}

/// `CLUSTER BUMPEPOCH` -> conditionally advance the config epoch (Redis's
/// `clusterBumpConfigEpochWithoutConsensus`): `+BUMPED <epoch>` on a real bump, `+STILL <epoch>`
/// when the epoch was already the cluster max.
///
/// If the nodes decide together, the epoch is the number of their last decision, so nobody can raise it. If one node counted
/// further than the others, it would take the next decision for one that it knows already.
fn cluster_bumpepoch(ctx: &ServerContext) -> Value {
    let map = match cluster_map(ctx, "BUMPEPOCH") {
        Ok(m) => m,
        Err(v) => return v,
    };
    let outcome = if ctx.raft.is_some() {
        BumpEpoch::Still(map.current_epoch())
    } else {
        map.bump_epoch()
    };
    // Redis replies the status `+BUMPED <epoch>` on a real bump and `+STILL <epoch>` otherwise.
    match outcome {
        BumpEpoch::Bumped(epoch) => Value::simple(&format!("BUMPED {epoch}")),
        BumpEpoch::Still(epoch) => Value::simple(&format!("STILL {epoch}")),
    }
}

/// `CLUSTER SET-CONFIG-EPOCH <epoch>` -> set this node's config epoch (only when fresh and
/// alone). A negative epoch is the Redis `Invalid config epoch specified:` error.
fn cluster_set_config_epoch(ctx: &ServerContext, epoch: &[u8]) -> Value {
    let epoch = match parse_config_epoch(epoch) {
        Ok(epoch) => epoch,
        Err(e) => return Value::error(e),
    };
    let map = match cluster_map(ctx, "SET-CONFIG-EPOCH") {
        Ok(m) => m,
        Err(v) => return v,
    };
    match map.set_config_epoch(epoch) {
        Ok(()) => Value::ok(),
        Err(e) => mut_err(&e),
    }
}

/// The epoch of `CLUSTER SET-CONFIG-EPOCH`.
pub fn parse_config_epoch(epoch: &[u8]) -> Result<u64, ErrorReply> {
    let epoch = parse_i64(epoch).ok_or_else(ErrorReply::not_an_integer)?;
    // Redis: `addReplyErrorFormat(c,"Invalid config epoch specified: %lld",epoch)`.
    u64::try_from(epoch)
        .map_err(|_| ErrorReply::err(format!("Invalid config epoch specified: {epoch}")))
}

/// `slot`, unless the command has named it before. That is an error in Redis, too. So a command never names more slots than
/// there are, however long it is.
fn once(slot: u16, named: &mut BTreeSet<u16>) -> Result<u16, ErrorReply> {
    if named.insert(slot) {
        return Ok(slot);
    }
    let why = SlotMutError::SlotDuplicate(slot).to_string();
    Err(ErrorReply::err(why))
}

/// Parse a list of slot arguments for the MUTATOR paths (ADDSLOTS / DELSLOTS), each
/// `parse_slot_strict`-validated (the single `Invalid or out of range slot` message Redis's
/// `getSlotOrReply` emits for both a non-integer and an out-of-range value). Returns the first
/// error encountered, matching Redis's left-to-right validation.
pub fn parse_slot_list(args: &[Bytes]) -> Result<Vec<u16>, ErrorReply> {
    let mut named = BTreeSet::new();
    args.iter()
        .map(|slot| once(parse_slot_strict(slot)?, &mut named))
        .collect()
}

/// The slots of the `<start> <end> [<start> <end> ...]` of ADDSLOTSRANGE / DELSLOTSRANGE. An odd number of words is a wrong
/// number of arguments for `cmd` (e.g. `cluster|addslotsrange`), as in Redis.
pub fn parse_slot_ranges(pairs: &[Bytes], cmd: &str) -> Result<Vec<u16>, ErrorReply> {
    if pairs.len() % 2 != 0 {
        return Err(ErrorReply::wrong_arity(cmd));
    }
    slots_of(pairs, &mut BTreeSet::new())
}

/// The slots of these pairs of a `<start>` and an `<end>`, both included.
fn slots_of(pairs: &[Bytes], named: &mut BTreeSet<u16>) -> Result<Vec<u16>, ErrorReply> {
    let mut slots = Vec::new();
    for pair in pairs.chunks_exact(2) {
        let start = parse_slot_strict(&pair[0])?;
        let end = parse_slot_strict(&pair[1])?;
        if start > end {
            // Redis: `start slot number %d is greater than end slot number %d`.
            return Err(ErrorReply::err(format!(
                "start slot number {start} is greater than end slot number {end}"
            )));
        }
        for slot in start..=end {
            slots.push(once(slot, named)?);
        }
    }
    Ok(slots)
}

/// The words after `CLUSTER MIGRATESLOTS`: `SLOTSRANGE <first> <last> [<first> <last> ...] NODE <id>`, once or several times.
/// For each of them the slots, and the id of the node that gets them.
///
/// This is a command of Valkey 9. Its `AUTH <user> <password>` after a node does not exist here: the nodes know each other by
/// the secret of the cluster.
pub fn parse_slot_moves(words: &[Bytes]) -> Result<Vec<(Vec<u16>, String)>, ErrorReply> {
    let is = |word: &Bytes, name: &[u8]| ascii_upper(word).as_slice() == name;
    let mut named = BTreeSet::new();
    let mut moves = Vec::new();
    let mut words = words;
    while let [first, rest @ ..] = words {
        let ranges = rest.iter().take_while(|word| !is(word, b"NODE")).count();
        let (ranges, rest) = rest.split_at(ranges);
        let [_, node, rest @ ..] = rest else {
            return Err(ErrorReply::syntax_error());
        };
        if !is(first, b"SLOTSRANGE") {
            return Err(ErrorReply::syntax_error());
        }
        if ranges.is_empty() {
            return Err(ErrorReply::err("No slot ranges specified"));
        }
        if ranges.len() % 2 != 0 {
            return Err(ErrorReply::err("No end slot for final slot range"));
        }
        let slots = slots_of(ranges, &mut named)?;
        moves.push((slots, String::from_utf8_lossy(node).into_owned()));
        words = rest;
    }
    Ok(moves)
}

/// `CLUSTER MYID` -> the 40-hex node id (a bulk string).
///
/// In cluster-map mode the id comes from the map (`map.me().id`), which equals
/// `ctx.info.cluster_node_id` after the boot-time node-id reconciliation (the announce id);
/// without a map it is `ctx.info.cluster_node_id` (the slice-1 random/boot id). Both agree, so
/// this is belt-and-suspenders.
fn cluster_myid(ctx: &ServerContext) -> Value {
    match &ctx.cluster {
        Some(map) => Value::bulk(map.me().id.as_bytes().to_vec()),
        None => Value::bulk_str(ctx.info.cluster_node_id),
    }
}

// NOTE (slice 3): `CLUSTER MYID` and the SLOTS/SHARDS/NODES projection now read OWNED snapshots
// (`map.me()` clones the self entry, `map.nodes()` clones the table) because slice 3 made the node
// table mutable behind a lock; each projection takes ONE `nodes()` snapshot and pairs it with ONE
// `ranges()` read so the two stay self-consistent.

/// `CLUSTER INFO` -> the cluster status as a RESP3 verbatim string (txt) with the exact
/// `field:value` lines a real Redis emits (each `\r\n`-terminated).
///
/// Reachable only when cluster mode is ENABLED (the disabled gate in [`cmd_cluster`] runs first).
/// The counts/epochs/state come from the live map (slice 3: always present when cluster mode is on):
/// `cluster_slots_assigned` / `cluster_known_nodes` / `cluster_size` from the map, `cluster_state`
/// is `ok` iff every slot is owned (a fresh / mid-formation node is `fail`) and, in raft mode, this
/// node has contact with the majority of the cluster, and the epochs from
/// `current_epoch()` / `my_epoch()`. Message counters are zero (no gossip yet). Redis replies
/// CLUSTER INFO via `addReplyVerbatim(..., "txt")`, so this is a `VerbatimString` (it degrades to a
/// bulk string under RESP2 automatically).
///
/// PROD-9: in RAFT mode an EXTRA `cluster_raft_leader:<announce-id>` line is appended naming the node
/// THIS node recognizes as the raft leader (or `cluster_raft_leader:none` while an election is in
/// progress), so a client can DISCOVER the leader from INFO. After it comes `cluster_raft_id:<number>`,
/// the number of the cluster that this node belongs to (`none` until it knows). All nodes of a cluster say
/// the same, and those of two clusters don't, even if they have the same names. The lines are added ONLY
/// when a raft handle is present; the single-node / static paths keep the byte-identical Redis-parity body.
fn cluster_info(ctx: &ServerContext) -> Value {
    // Map-driven counts/epochs/state when a map is present (slice 3: always present when cluster
    // mode is enabled); else the slice-1 single-node-owns-all picture with `None` epochs.
    let raft = ctx.raft.as_ref();
    let is_cut_off = raft.is_some_and(ironcache_raft_net::RaftHandle::is_cut_off);
    let info = match &ctx.cluster {
        Some(map) => ClusterInfoFields {
            slots_assigned: map.slots_assigned(),
            known_nodes: map.known_nodes(),
            cluster_size: map.cluster_size(),
            // A node with every slot owned is `ok`; a fresh / mid-formation node is `fail`
            // (matches real Redis, which is `fail` until all 16384 slots are assigned, and also
            // on the side of a partition that has no majority).
            state_ok: map.is_fully_assigned() && !is_cut_off,
            current_epoch: map.current_epoch(),
            my_epoch: map.my_epoch(),
        },
        None => ClusterInfoFields {
            slots_assigned: u32::from(CLUSTER_SLOTS),
            known_nodes: 1,
            cluster_size: 1,
            state_ok: true,
            current_epoch: 0,
            my_epoch: 0,
        },
    };
    let mut body = cluster_info_body(&info);
    // PROD-9 raft-leader indicator: only in raft mode (a raft handle is present). The leader's
    // announce id is resolved from the committed slot map; when the leader is recognized by raft but
    // not yet in the table (or no leader is elected) the value degrades to `none`.
    if let Some(raft) = raft {
        use std::fmt::Write as _;
        let leader = leader_announce_id(ctx);
        let leader_field = leader.as_deref().unwrap_or("none");
        // `write!` to a String is infallible; ignore the Result (clippy: avoid the extra alloc a
        // `push_str(&format!(..))` makes).
        let _ = write!(body, "cluster_raft_leader:{leader_field}\r\n");
        let _ = match raft.status().cluster {
            Some(number) => write!(body, "cluster_raft_id:{number:016x}\r\n"),
            None => write!(body, "cluster_raft_id:none\r\n"),
        };
    }
    Value::text(body)
}

/// The `CLUSTER INFO` fields that vary between the map-driven and single-node paths.
struct ClusterInfoFields {
    slots_assigned: u32,
    known_nodes: usize,
    cluster_size: usize,
    state_ok: bool,
    current_epoch: u64,
    my_epoch: u64,
}

/// Build the `CLUSTER INFO` `field:value` body (each line `\r\n`-terminated) from the resolved
/// fields, shared by the map-driven and single-node paths. The message counters are zero (no
/// gossip yet); `cluster_state` is `ok` iff `state_ok`. The lines that only raft mode has
/// (`cluster_raft_leader`, `cluster_raft_id`) are appended by the caller AFTER this Redis-parity
/// body, so this function stays byte-exact to Redis.
fn cluster_info_body(f: &ClusterInfoFields) -> String {
    let state = if f.state_ok { "ok" } else { "fail" };
    let slots_assigned = f.slots_assigned;
    let known_nodes = f.known_nodes;
    let cluster_size = f.cluster_size;
    let current_epoch = f.current_epoch;
    let my_epoch = f.my_epoch;
    format!(
        "cluster_enabled:1\r\n\
         cluster_state:{state}\r\n\
         cluster_slots_assigned:{slots_assigned}\r\n\
         cluster_slots_ok:{slots_assigned}\r\n\
         cluster_slots_pfail:0\r\n\
         cluster_slots_fail:0\r\n\
         cluster_known_nodes:{known_nodes}\r\n\
         cluster_size:{cluster_size}\r\n\
         cluster_current_epoch:{current_epoch}\r\n\
         cluster_my_epoch:{my_epoch}\r\n\
         cluster_stats_messages_sent:0\r\n\
         cluster_stats_messages_received:0\r\n\
         total_cluster_links_buffer_limit_exceeded:0\r\n"
    )
}

/// `CLUSTER REBALANCE [DRYRUN]` (#371): how many slots each node has, how many it should have so that they are divided evenly
/// ([`SlotMap::rebalance_plan`](ironcache_cluster::SlotMap::rebalance_plan)), and the difference: less than zero if it gives some
/// away. This changes nothing. Slots only move with Raft, and there `APPLY` does not come here.
///
/// Output is an array of one map per node: `{node, current_slots, target_slots, slots_to_move}`.
/// A single-node cluster (cluster enabled, the cluster-disabled gate runs upstream, but no
/// multi-node `SlotMap` installed) auto-owns the whole space and is trivially balanced (one entry,
/// zero moves), matching the other single-node CLUSTER projections.
fn cluster_rebalance(ctx: &ServerContext, mode: Option<&Bytes>) -> Value {
    match mode.map(|mode| ascii_upper(mode)) {
        None => {}
        Some(mode) if mode.as_slice() == b"DRYRUN" => {}
        Some(mode) if mode.as_slice() == b"APPLY" => {
            return Value::error(needs_raft("REBALANCE APPLY"));
        }
        Some(_) => {
            return Value::error(ErrorReply::syntax_error());
        }
    }
    if let Some(map) = &ctx.cluster {
        let plan = map
            .rebalance_plan()
            .into_iter()
            .map(|t| rebalance_target_map(&t.node_id, t.current_slots, t.target_slots))
            .collect();
        Value::Array(Some(plan))
    } else {
        // Single-node cluster: auto-owns every slot and has nowhere to move them (trivially
        // balanced). Reachable only with cluster ENABLED (the disabled gate ran upstream).
        let me = rebalance_target_map(
            ctx.info.cluster_node_id,
            u32::from(CLUSTER_SLOTS),
            u32::from(CLUSTER_SLOTS),
        );
        Value::Array(Some(vec![me]))
    }
}

/// One `CLUSTER REBALANCE` per-node entry: `{node, current_slots, target_slots, slots_to_move}`,
/// where `slots_to_move = target - current` (signed: negative sheds, positive receives, zero
/// settled). Counts fit `u32` (<= 16384 slots), so the `i64` delta cannot overflow.
fn rebalance_target_map(node_id: &str, current: u32, target: u32) -> Value {
    let to_move = i64::from(target) - i64::from(current);
    Value::Map(vec![
        (
            Value::bulk_str("node"),
            Value::bulk(node_id.as_bytes().to_vec()),
        ),
        (
            Value::bulk_str("current_slots"),
            Value::Integer(i64::from(current)),
        ),
        (
            Value::bulk_str("target_slots"),
            Value::Integer(i64::from(target)),
        ),
        (Value::bulk_str("slots_to_move"), Value::Integer(to_move)),
    ])
}

/// `CLUSTER SLOTS` -> for each run of slots `[start, end, [host, port, node_id], ...]` as in Redis: the
/// node that owns them comes first, then its replicas. Without a topology this node owns all slots.
fn cluster_slots(ctx: &ServerContext) -> Value {
    match &ctx.cluster {
        Some(map) => {
            let members = map.members();
            let mut runs: Vec<((u16, u16), &Member)> = members
                .iter()
                .flat_map(|member| member.slots.iter().map(move |&run| (run, member)))
                .collect();
            runs.sort_unstable_by_key(|&(run, _)| run);
            let served = |member: &Member| {
                served_by_triple(&member.node.host, member.node.port, &member.node.id)
            };
            let ranges = runs.into_iter().map(|((first, last), primary)| {
                let mut range = vec![
                    Value::Integer(i64::from(first)),
                    Value::Integer(i64::from(last)),
                    served(primary),
                ];
                range.extend(replicas_of(&members, primary).map(served));
                Value::Array(Some(range))
            });
            Value::Array(Some(ranges.collect()))
        }
        None => cluster_slots_singlenode(ctx),
    }
}

/// The replicas of `primary`.
fn replicas_of<'a>(members: &'a [Member], primary: &'a Member) -> impl Iterator<Item = &'a Member> {
    let its_id = Some(&primary.node.id);
    members
        .iter()
        .filter(move |member| member.primary.as_ref() == its_id)
}

/// The slice-1 single-node `CLUSTER SLOTS`: one `[0, 16383, [bind, port, node_id]]` range.
fn cluster_slots_singlenode(ctx: &ServerContext) -> Value {
    let served = served_by_triple_str(
        &ctx.boot.bind.to_string(),
        ctx.info.tcp_port,
        ctx.info.cluster_node_id,
    );
    let range = Value::Array(Some(vec![
        Value::Integer(0),
        Value::Integer(i64::from(CLUSTER_SLOTS) - 1),
        served,
    ]));
    Value::Array(Some(vec![range]))
}

/// A `CLUSTER SLOTS` served-by triple `[host, port, id]` from owned-byte node fields.
fn served_by_triple(host: &str, port: u16, id: &str) -> Value {
    Value::Array(Some(vec![
        Value::bulk(host.as_bytes().to_vec()),
        Value::Integer(i64::from(port)),
        Value::bulk(id.as_bytes().to_vec()),
    ]))
}

/// A `CLUSTER SLOTS` served-by triple `[host, port, id]` from `&str` fields (the single-node
/// path, whose id is a `'static str`).
fn served_by_triple_str(host: &str, port: u16, id: &str) -> Value {
    Value::Array(Some(vec![
        Value::bulk_str(host),
        Value::Integer(i64::from(port)),
        Value::bulk_str(id),
    ]))
}

/// `CLUSTER SHARDS` -> for each node that is no replica a map
/// `{slots => [start, end, ...], nodes => [<node-map>, ...]}` with the fields that Redis populates in
/// `clusterReplyShards`: the node as `master`, then its replicas. As in Redis, it may have no slots. Without a
/// topology this node owns all slots.
fn cluster_shards(ctx: &ServerContext) -> Value {
    match &ctx.cluster {
        Some(map) => {
            let members = map.members();
            let info = replication_info(ctx.cluster.as_deref(), ctx.replication.as_deref());
            let my_id = map.me().id;
            let entry = |member: &Member, role| {
                shard_node_entry(&member.node, role, state_of(member, &my_id, &info))
            };
            let primaries = members.iter().filter(|member| member.primary.is_none());
            let shards = primaries.map(|primary| {
                let ends = primary
                    .slots
                    .iter()
                    .flat_map(|&(first, last)| [first, last]);
                let slots = ends.map(|slot| Value::Integer(i64::from(slot))).collect();
                let mut nodes = vec![entry(primary, "master")];
                nodes.extend(replicas_of(&members, primary).map(|r| entry(r, "replica")));
                Value::Map(vec![
                    (Value::bulk_str("slots"), Value::Array(Some(slots))),
                    (Value::bulk_str("nodes"), Value::Array(Some(nodes))),
                ])
            });
            Value::Array(Some(shards.collect()))
        }
        None => cluster_shards_singlenode(ctx),
    }
}

/// What `CLUSTER SHARDS` says about how a node is.
#[derive(Clone, Copy)]
struct NodeState {
    /// How many changes the node has made, or has got from its primary.
    offset: u64,
    /// Whether it has a complete copy of the data, and a connection for the changes. A node that has the data itself
    /// has all that.
    is_up: bool,
}

/// How `member` is, as far as the node `my_id` knows that: it knows itself and its own replicas (`info`). The others are
/// taken to be fine.
fn state_of(member: &Member, my_id: &str, info: &ReplicationInfo) -> NodeState {
    let node = &member.node;
    let is_me = *node.id == *my_id;
    let is_my_replica = member.primary.as_deref() == Some(my_id);
    let (offset, is_up) = match info {
        ReplicationInfo::Primary { offset, .. } | ReplicationInfo::Replica { offset, .. }
            if is_me =>
        {
            (*offset, info.is_up())
        }
        ReplicationInfo::Primary { replicas, .. } if is_my_replica => {
            let line = replicas
                .iter()
                .find(|line| *line.ip == *node.host && line.port == node.port);
            // One without a connection does not get the changes.
            line.map_or((0, false), |line| (line.offset, line.is_complete))
        }
        _ => (0, true),
    };
    NodeState { offset, is_up }
}

/// The slice-1 single-node `CLUSTER SHARDS`: one shard owning `[0, 16383]` served by self.
fn cluster_shards_singlenode(ctx: &ServerContext) -> Value {
    let node = shard_node_map(
        &ctx.boot.bind.to_string(),
        ctx.info.tcp_port,
        ctx.info.cluster_node_id,
    );
    let shard = Value::Map(vec![
        (
            Value::bulk_str("slots"),
            Value::Array(Some(vec![
                Value::Integer(0),
                Value::Integer(i64::from(CLUSTER_SLOTS) - 1),
            ])),
        ),
        (Value::bulk_str("nodes"), Value::Array(Some(vec![node]))),
    ]);
    Value::Array(Some(vec![shard]))
}

/// What `CLUSTER SHARDS` shows of a node, with the fields of Redis (`addNodeDetailsToShardReply`) in their order. There is
/// no other port for TLS, and the node is reached under the host that it announces.
fn shard_node_entry(node: &NodeEntry, role: &str, state: NodeState) -> Value {
    Value::Map(vec![
        (
            Value::bulk_str("id"),
            Value::bulk(node.id.as_bytes().to_vec()),
        ),
        (
            Value::bulk_str("port"),
            Value::Integer(i64::from(node.port)),
        ),
        (Value::bulk_str("tls-port"), Value::Integer(0)),
        (
            Value::bulk_str("ip"),
            Value::bulk(node.host.as_bytes().to_vec()),
        ),
        (
            Value::bulk_str("endpoint"),
            Value::bulk(node.host.as_bytes().to_vec()),
        ),
        (Value::bulk_str("role"), Value::bulk_str(role)),
        (
            Value::bulk_str("replication-offset"),
            Value::Integer(i64::try_from(state.offset).unwrap_or(i64::MAX)),
        ),
        (
            Value::bulk_str("health"),
            Value::bulk_str(if state.is_up { "online" } else { "loading" }),
        ),
    ])
}

/// The same for a server without a topology, which has no replicas.
fn shard_node_map(host: &str, port: u16, id: &str) -> Value {
    let node = NodeEntry {
        id: id.into(),
        host: host.into(),
        port,
    };
    let state = NodeState {
        offset: 0,
        is_up: true,
    };
    shard_node_entry(&node, "master", state)
}

/// `CLUSTER NODES` -> a RESP3 verbatim string (txt) with one line for each node, in the Redis gossip text
/// format, such as
/// `<id> <ip>:<port>@<cport> myself,master - 0 0 0 connected 0-5460 6000\n` or
/// `<id> <ip>:<port>@<cport> slave <id of its primary> 0 0 0 connected\n`, where `cport = port + 10000`.
///
/// The line of this node itself also says which slots are about to leave it, `[<slot>->-<id of the other node>]`, and
/// which ones are about to come, `[<slot>-<-<id>]`.
///
/// Redis replies CLUSTER NODES via `addReplyVerbatim(..., "txt")`, so this is a `VerbatimString` (it
/// degrades to a bulk string under RESP2 automatically).
///
/// PROD-9: in RAFT mode, the node THIS node recognizes as the raft LEADER gets an extra `,leader`
/// flag (e.g. `myself,master,leader` / `slave,leader`) so a client can DISCOVER the leader from the
/// introspection without trial-and-error. The flag is ADDED only when a raft leader is recognized
/// and resolves to a table node; the single-node / static / no-leader paths are byte-identical.
fn cluster_nodes(ctx: &ServerContext) -> Value {
    let Some(map) = &ctx.cluster else {
        return cluster_nodes_singlenode(ctx);
    };
    let my_id = map.me().id;
    let leader_id = leader_announce_id(ctx);
    let mut text = String::new();
    for member in map.members() {
        let mut flags = Vec::new();
        let mut moves = Vec::new();
        if member.node.id == my_id {
            flags.push("myself");
            moves = map.own_moves();
        }
        flags.push(if member.primary.is_some() {
            "slave"
        } else {
            "master"
        });
        if leader_id.as_deref() == Some(&*member.node.id) {
            flags.push("leader");
        }
        text.push_str(&node_line(&member, &flags.join(","), &moves));
    }
    Value::text(text)
}

/// The slice-1 single-node `CLUSTER NODES` line: self owns the whole `0-16383` space, flagged
/// `myself,master`, `connected`. Used when no static topology is configured.
fn cluster_nodes_singlenode(ctx: &ServerContext) -> Value {
    let myself = Member {
        node: NodeEntry {
            id: ctx.info.cluster_node_id.into(),
            host: ctx.boot.bind.to_string().into(),
            port: ctx.info.tcp_port,
        },
        primary: None,
        slots: vec![(0, CLUSTER_SLOTS - 1)],
    };
    Value::text(node_line(&myself, "myself,master", &[]))
}

/// One line of `CLUSTER NODES`, as in Redis:
/// `<id> <host>:<port>@<cport> <flags> <primary or -> 0 0 0 connected[ <slots>...][ <moves>...]\n`.
///
/// The cluster bus port is the listen port + 10000 (Redis's fixed offset). The trailing `\n` (NOT `\r\n`)
/// terminates each line in the Redis NODES text format.
fn node_line(member: &Member, flags: &str, moves: &[OwnMove]) -> String {
    let NodeEntry { id, host, port } = &member.node;
    let cport = u32::from(*port) + 10_000;
    let primary = member.primary.as_deref().unwrap_or("-");
    let mut line = format!("{id} {host}:{port}@{cport} {flags} {primary} 0 0 0 connected");
    for (first, last) in &member.slots {
        if first == last {
            let _ = write!(line, " {first}");
        } else {
            let _ = write!(line, " {first}-{last}");
        }
    }
    for OwnMove {
        slot,
        is_arriving,
        other,
    } in moves
    {
        let way = if *is_arriving { "-<-" } else { "->-" };
        let _ = write!(line, " [{slot}{way}{}]", other.id);
    }
    line.push('\n');
    line
}

/// `CLUSTER COUNTKEYSINSLOT <slot>` if there is something wrong with it. A well-formed one goes to the
/// shard that has the slot instead ([`parse_slot_scan`]).
///
/// The slot arg is parsed as an integer FIRST (a non-integer is Redis's default
/// `-ERR value is not an integer or out of range`), THEN range-checked to `[0, 16384)`
/// (out of range is `-ERR Invalid slot`, matching `getSlotOrReply`).
fn cluster_countkeysinslot(slot: &[u8]) -> Value {
    if let Err(e) = parse_slot(slot) {
        return Value::error(e);
    }
    Value::Integer(0)
}

/// `CLUSTER GETKEYSINSLOT <slot> <count>` if there is something wrong with it. A well-formed one goes to
/// the shard that has the slot instead ([`parse_slot_scan`]).
///
/// Both args are parsed as integers FIRST (a non-integer is Redis's default
/// `-ERR value is not an integer or out of range`). Then a bad slot OR a negative count is
/// the SINGLE Redis error `-ERR Invalid slot or number of keys` (src/cluster.c
/// `clusterCommand` GETKEYSINSLOT path validates both with one message; there is no separate
/// "Invalid number of keys" string in Redis).
fn cluster_getkeysinslot(slot: &[u8], count: &[u8]) -> Value {
    // Parse both as integers first (non-integer -> the default not-an-integer error).
    let Some(slot) = parse_i64(slot) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    let Some(count) = parse_i64(count) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    // A bad slot OR a negative count is the one Redis error (no separate count string).
    if !(0..i64::from(CLUSTER_SLOTS)).contains(&slot) || count < 0 {
        return Value::error(ErrorReply::err("Invalid slot or number of keys"));
    }
    Value::Array(Some(Vec::new()))
}

/// `CLUSTER HELP`.
fn cluster_help() -> Value {
    let lines = [
        "INFO",
        "    Return information about the cluster.",
        "MYID",
        "    Return the node id.",
        "KEYSLOT <key>",
        "    Return the hash slot for <key>.",
        "SLOTS",
        "    Return information about slots range mappings.",
        "SHARDS",
        "    Return information about slot range mappings and the nodes serving them.",
        "NODES",
        "    Return cluster configuration seen by node. Output format:",
        "    <id> <ip:port@cport> <flags> <master> <pings> <pongs> <epoch> <link> <slot> ...",
        "COUNTKEYSINSLOT <slot>",
        "    Return the number of keys in <slot>.",
        "GETKEYSINSLOT <slot> <count>",
        "    Return key names stored by current node in a slot.",
        "REBALANCE [DRYRUN]",
        "    Show how many slots each node has, and how many it should have so that they are divided evenly.",
        "The following change the cluster, some of them only in raft mode:",
        "MEET <ip> <port> [<bus-port>]",
        "    Introduce another node into this node's cluster.",
        "FORGET <node-id>",
        "    Remove a node without slots from the cluster.",
        "RECOVER",
        "    Go on with this node alone, because most of the others are gone for good (raft mode).",
        "REPLICATE <node-id>",
        "    Make this node, which must be empty, a replica of <node-id>.",
        "REPLICATE <node-id> <slot> [<slot> ...]",
        "    Make <node-id> a replica of the node that owns these slots.",
        "FAILOVER [FORCE]",
        "    Let this replica take the place of its primary, which hands over everything. FORCE: without asking it (raft mode).",
        "ADDSLOTS <slot> [<slot> ...]",
        "    Assign the named slots to this node.",
        "ADDSLOTSRANGE <start> <end> [<start> <end> ...]",
        "    Assign the named slot ranges to this node.",
        "DELSLOTS <slot> [<slot> ...]",
        "    Unassign the named slots from this node.",
        "DELSLOTSRANGE <start> <end> [<start> <end> ...]",
        "    Unassign the named slot ranges from this node.",
        "SETSLOT <slot> NODE <id> | MIGRATING <id> | IMPORTING <id> | STABLE",
        "    Set the owner of a slot, or mark it migrating/importing/stable for resharding.",
        "FLUSHSLOTS",
        "    Remove all slot assignments from this node.",
        "MIGRATESLOTS SLOTSRANGE <first> <last> [<first> <last> ...] NODE <node-id> [SLOTSRANGE ...]",
        "    Move these slots with their keys to <node-id>, while they are being served (raft mode).",
        "CANCELSLOTMIGRATIONS",
        "    Let all slots stay that are about to move from this node to others (raft mode).",
        "REBALANCE APPLY",
        "    Move slots until all nodes have the same number of them (raft mode).",
        "BUMPEPOCH",
        "    Advance this node's config epoch.",
        "SET-CONFIG-EPOCH <epoch>",
        "    Set this node's config epoch.",
    ];
    help("CLUSTER", &lines)
}

/// Parse and bounds-check a slot argument the way Redis's `getSlotOrReply` does: parse the
/// integer FIRST, then range-check `[0, 16384)`.
///
/// * a NON-integer arg -> `Err(not_an_integer())` (Redis's default
///   `-ERR value is not an integer or out of range`, emitted before any range check);
/// * an out-of-range integer (negative or `>= 16384`) -> `Err(-ERR Invalid slot)`;
/// * otherwise `Ok(slot)` (the cast is exact, 0..16383 fits a u16).
fn parse_slot(arg: &[u8]) -> Result<u16, ErrorReply> {
    let n = parse_i64(arg).ok_or_else(ErrorReply::not_an_integer)?;
    if (0..i64::from(CLUSTER_SLOTS)).contains(&n) {
        // In range, so the cast is exact (0..16383 fits a u16).
        Ok(n as u16)
    } else {
        Err(ErrorReply::err("Invalid slot"))
    }
}

/// A FULLY-VALID slot-scan `CLUSTER` subcommand, which is for the shard that has the slot (#371): the
/// slot, plus `GETKEYSINSLOT`'s `<count>` bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotScan {
    /// `CLUSTER COUNTKEYSINSLOT <slot>`.
    Count { slot: u16 },
    /// `CLUSTER GETKEYSINSLOT <slot> <count>`.
    Get { slot: u16, count: usize },
}

/// Classify `req` as a fully-valid `CLUSTER COUNTKEYSINSLOT`/`GETKEYSINSLOT`, or `None`.
///
/// `None` covers anything that is NOT one of those two well-formed (correct arity, valid slot, and
/// for GET a non-negative count) -- including the wrong subcommand. The serve loop uses this to
/// decide whether to ask the shard that has the slot (Some, in cluster mode) or leave it on the
/// normal `CLUSTER` home path (None), which returns the EXACT Redis error for a malformed one. The
/// valid set is identical to what [`cluster_countkeysinslot`] / [`cluster_getkeysinslot`] accept.
#[must_use]
pub fn parse_slot_scan(req: &Request) -> Option<SlotScan> {
    let (sub, args) = split(req);
    match (sub.as_slice(), args) {
        (b"COUNTKEYSINSLOT", [slot]) => Some(SlotScan::Count {
            slot: parse_slot(slot).ok()?,
        }),
        (b"GETKEYSINSLOT", [slot, count]) => {
            let slot = parse_slot(slot).ok()?;
            let count = parse_i64(count)?;
            let count = usize::try_from(count).ok()?; // rejects a negative count.
            Some(SlotScan::Get { slot, count })
        }
        _ => None,
    }
}

/// Parse and bounds-check a slot the way Redis's `getSlotOrReply` does for the MUTATOR paths
/// (ADDSLOTS / DELSLOTS / SETSLOT / ADDSLOTSRANGE / DELSLOTSRANGE). Unlike [`parse_slot`] (the
/// COUNTKEYSINSLOT / GETKEYSINSLOT path), Redis's `getSlotOrReply` returns the SINGLE message
/// `Invalid or out of range slot` for BOTH a non-integer arg AND an out-of-range value (it does
/// `getLongLongFromObject ... || slot < 0 || slot >= CLUSTER_SLOTS` and replies once).
pub fn parse_slot_strict(arg: &[u8]) -> Result<u16, ErrorReply> {
    match parse_i64(arg) {
        Some(n) if (0..i64::from(CLUSTER_SLOTS)).contains(&n) => Ok(n as u16),
        // Non-integer OR out of range -> the one getSlotOrReply error.
        _ => Err(ErrorReply::err("Invalid or out of range slot")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_config::{Config, RuntimeConfig};
    use ironcache_env::Monotonic;
    use ironcache_observe::ServerInfo;
    use ironcache_repl::pairing::Pairing;
    use ironcache_repl::status::Replication;

    const TEST_NODE_ID: &str = "abcdef0123456789abcdef0123456789abcdef01";

    fn ctx_with(boot: Config) -> ServerContext {
        let runtime = RuntimeConfig::from_config(&boot);
        ServerContext {
            runtime,
            acl: crate::acl::AclState::from_requirepass(boot.requirepass.as_deref()),
            databases: boot.databases,
            shards: boot.shards,
            info: ServerInfo {
                tcp_port: boot.port,
                shards: boot.shards,
                pid: 1,
                started_at: Monotonic::ZERO,
                maxmemory: boot.maxmemory,
                maxmemory_policy: "allkeys-lru",
                mem_allocator: "jemalloc",
                cluster_node_id: TEST_NODE_ID,
                run_id: TEST_NODE_ID,
                cluster_enabled: boot.cluster_enabled,
                replication_protocol: 1,
                live_upgrade_enabled: false,
            },
            // No slot map: the single-node-owns-all fallback (slice-1 behavior). The
            // projection tests below use `ctx_with_map` to supply a real multi-node map.
            cluster: None,
            // No raft handle: the cmd_cluster unit tests exercise the STATIC path only (the
            // raft-mode proposal interception lives in serve.rs, tested over real sockets).
            raft: None,
            replication: None,
            metrics_registry: None,
            persist_stats: None,
            process_memory: std::sync::Arc::new(ironcache_observe::ProcessMemoryGauge::new()),
            conn_gate: std::sync::Arc::new(ironcache_observe::ConnectionGate::new()),
            slowlog: std::sync::Arc::new(ironcache_observe::SlowLog::new()),
            latency: std::sync::Arc::new(ironcache_observe::LatencyMonitor::new()),
            clients: std::sync::Arc::new(ironcache_observe::ClientRegistry::new()),
            hotkeys: std::sync::Arc::new(ironcache_observe::Hotkeys::new()),
            boot,
        }
    }

    fn req(parts: &[&[u8]]) -> Request {
        Request {
            args: parts.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
        }
    }

    fn run(ctx: &ServerContext, parts: &[&[u8]]) -> Value {
        cmd_cluster(ctx, &req(parts))
    }

    /// A cluster-DISABLED ctx (the slice-1 default boot).
    fn disabled() -> ServerContext {
        ctx_with(Config::default())
    }

    /// A cluster-ENABLED ctx on a given port (single-node cluster owning all slots).
    fn enabled(port: u16) -> ServerContext {
        ctx_with(Config {
            port,
            cluster_enabled: true,
            ..Config::default()
        })
    }

    const MAP_ID0: &str = "0000000000000000000000000000000000000000";
    const MAP_ID1: &str = "1111111111111111111111111111111111111111";
    const MAP_ID2: &str = "2222222222222222222222222222222222222222";

    /// A cluster-ENABLED ctx carrying a real 3-node slot map (ID0=0-5460, ID1=5461-10922,
    /// ID2=10923-16383), with `self` = ID1. Used by the multi-node projection tests.
    fn ctx_with_map() -> ServerContext {
        let map = ironcache_cluster::SlotMap::build(
            vec![
                (
                    ironcache_cluster::NodeEntry {
                        id: MAP_ID0.into(),
                        host: "10.0.0.10".into(),
                        port: 7000,
                    },
                    vec![[0, 5460]],
                ),
                (
                    ironcache_cluster::NodeEntry {
                        id: MAP_ID1.into(),
                        host: "10.0.0.11".into(),
                        port: 7001,
                    },
                    vec![[5461, 10922]],
                ),
                (
                    ironcache_cluster::NodeEntry {
                        id: MAP_ID2.into(),
                        host: "10.0.0.12".into(),
                        port: 7002,
                    },
                    vec![[10923, 16383]],
                ),
            ],
            MAP_ID1,
        )
        .expect("a full 3-way split is valid");
        let mut ctx = ctx_with(Config {
            cluster_enabled: true,
            ..Config::default()
        });
        ctx.cluster = Some(std::sync::Arc::new(map));
        ctx
    }

    /// The textual payload of a CLUSTER INFO / NODES reply. These are RESP3 verbatim
    /// strings (Redis `addReplyVerbatim(..., "txt")`); the test reads the `txt`-format
    /// body. (Bulk is accepted too, in case a future change degrades it.)
    fn text_body(v: &Value) -> String {
        match v {
            Value::VerbatimString { format, data } => {
                assert_eq!(format, b"txt", "expected a txt verbatim string");
                String::from_utf8_lossy(data).into_owned()
            }
            Value::BulkString(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("expected a verbatim/bulk text reply, got {other:?}"),
        }
    }

    fn bulk_string(v: &Value) -> String {
        match v {
            Value::BulkString(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("expected bulk string, got {other:?}"),
        }
    }

    // ----- DISABLED mode (Redis `cluster-enabled no` parity) -----

    /// With cluster mode DISABLED, a real Redis rejects EVERY CLUSTER subcommand at the top
    /// of clusterCommand (the `server.cluster_enabled == 0` gate) with the same error. There
    /// is NO introspection carve-out, so KEYSLOT/INFO/SLOTS/MYID all return
    /// `-ERR This instance has cluster support disabled`.
    #[test]
    fn disabled_rejects_every_subcommand() {
        let c = disabled();
        for sub in crate::subcommands::subcommands_of(b"CLUSTER") {
            let sub = sub.name;
            // Include a key/arg so a would-be introspection reply is well-formed; the gate
            // must fire regardless of args.
            match cmd_cluster(&c, &req(&[b"CLUSTER", sub, b"foo"])) {
                Value::Error(e) => assert_eq!(
                    e.line(),
                    "-ERR This instance has cluster support disabled",
                    "subcommand {:?}",
                    String::from_utf8_lossy(sub)
                ),
                other => panic!("expected cluster-disabled for {sub:?}, got {other:?}"),
            }
        }
    }

    // ----- ENABLED mode (single-node cluster owning all 16384 slots) -----

    #[test]
    fn enabled_keyslot_matches_crc16_and_co_locates_hash_tags() {
        let c = enabled(6390);
        // The reference vectors (verified against a real Redis Cluster).
        assert_eq!(
            run(&c, &[b"CLUSTER", b"KEYSLOT", b"foo"]),
            Value::Integer(12182)
        );
        assert_eq!(
            run(&c, &[b"CLUSTER", b"KEYSLOT", b"bar"]),
            Value::Integer(5061)
        );
        // Hash-tag co-location: `{user1000}.following` and `.followers` share a slot.
        let a = run(&c, &[b"CLUSTER", b"KEYSLOT", b"{user1000}.following"]);
        let b = run(&c, &[b"CLUSTER", b"KEYSLOT", b"{user1000}.followers"]);
        assert_eq!(a, b);
        assert_eq!(a, Value::Integer(3443));
        // Wrong arity (no key, or extra arg).
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"KEYSLOT"]),
            Value::Error(_)
        ));
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"KEYSLOT", b"a", b"b"]),
            Value::Error(_)
        ));
    }

    #[test]
    fn enabled_myid_is_the_40_hex_node_id() {
        let c = enabled(6390);
        let v = run(&c, &[b"CLUSTER", b"MYID"]);
        let id = bulk_string(&v);
        assert_eq!(id, TEST_NODE_ID);
        assert_eq!(id.len(), 40);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
        // Arity: MYID takes no args.
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"MYID", b"x"]),
            Value::Error(_)
        ));
    }

    #[test]
    fn enabled_info_reports_single_node_owning_all_slots() {
        let c = enabled(6390);
        let body = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        for line in [
            "cluster_enabled:1\r\n",
            "cluster_state:ok\r\n",
            "cluster_slots_assigned:16384\r\n",
            "cluster_slots_ok:16384\r\n",
            "cluster_slots_pfail:0\r\n",
            "cluster_slots_fail:0\r\n",
            "cluster_known_nodes:1\r\n",
            "cluster_size:1\r\n",
            "cluster_current_epoch:0\r\n",
            "cluster_my_epoch:0\r\n",
            "cluster_stats_messages_sent:0\r\n",
            "cluster_stats_messages_received:0\r\n",
            "total_cluster_links_buffer_limit_exceeded:0\r\n",
        ] {
            assert!(body.contains(line), "INFO missing {line:?} in {body:?}");
        }
        // The first line is cluster_enabled, exactly as Redis orders it.
        assert!(body.starts_with("cluster_enabled:1\r\n"));
    }

    #[test]
    fn enabled_info_and_nodes_are_verbatim_txt() {
        let c = enabled(6390);
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"INFO"]),
            Value::VerbatimString { format, .. } if &format == b"txt"
        ));
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"NODES"]),
            Value::VerbatimString { format, .. } if &format == b"txt"
        ));
    }

    #[test]
    fn enabled_slots_has_one_full_range() {
        let c = enabled(6390);
        let v = run(&c, &[b"CLUSTER", b"SLOTS"]);
        // [ [0, 16383, [ip, port, node_id]] ]
        let Value::Array(Some(ranges)) = v else {
            panic!("expected an array, got {v:?}");
        };
        assert_eq!(ranges.len(), 1, "single-node cluster has one slot range");
        let Value::Array(Some(range)) = &ranges[0] else {
            panic!("expected a range array, got {:?}", ranges[0]);
        };
        assert_eq!(range[0], Value::Integer(0));
        assert_eq!(range[1], Value::Integer(16383));
        let Value::Array(Some(node)) = &range[2] else {
            panic!("expected a served-by triple, got {:?}", range[2]);
        };
        assert_eq!(node[0], Value::bulk_str("127.0.0.1"));
        assert_eq!(node[1], Value::Integer(6390));
        assert_eq!(node[2], Value::bulk_str(TEST_NODE_ID));
    }

    #[test]
    fn enabled_shards_has_one_shard() {
        let c = enabled(6390);
        let v = run(&c, &[b"CLUSTER", b"SHARDS"]);
        let Value::Array(Some(shards)) = v else {
            panic!("expected an array, got {v:?}");
        };
        assert_eq!(shards.len(), 1, "single-node cluster has one shard");
        let Value::Map(shard) = &shards[0] else {
            panic!("expected a shard map, got {:?}", shards[0]);
        };
        // slots => [0, 16383]
        let slots = &shard
            .iter()
            .find(|(k, _)| *k == Value::bulk_str("slots"))
            .expect("shard has slots")
            .1;
        assert_eq!(
            *slots,
            Value::Array(Some(vec![Value::Integer(0), Value::Integer(16383)]))
        );
        // nodes => [ { role => master, health => online, ... } ]
        let nodes = &shard
            .iter()
            .find(|(k, _)| *k == Value::bulk_str("nodes"))
            .expect("shard has nodes")
            .1;
        let Value::Array(Some(node_list)) = nodes else {
            panic!("expected a nodes array, got {nodes:?}");
        };
        assert_eq!(node_list.len(), 1);
        let Value::Map(node) = &node_list[0] else {
            panic!("expected a node map, got {:?}", node_list[0]);
        };
        let field = |name: &str| {
            node.iter()
                .find(|(k, _)| *k == Value::bulk_str(name))
                .map(|(_, val)| val.clone())
        };
        assert_eq!(field("id"), Some(Value::bulk_str(TEST_NODE_ID)));
        assert_eq!(field("port"), Some(Value::Integer(6390)));
        // tls-port: 0 (TLS off), emitted right after port (Redis field order/fidelity).
        assert_eq!(field("tls-port"), Some(Value::Integer(0)));
        assert_eq!(field("role"), Some(Value::bulk_str("master")));
        assert_eq!(field("health"), Some(Value::bulk_str("online")));
        // Field set AND order match Redis `addNodeDetailsToShardReply`.
        let field_names: Vec<Vec<u8>> = node
            .iter()
            .map(|(k, _)| match k {
                Value::BulkString(Some(b)) => b.to_vec(),
                other => panic!("non-bulk field key: {other:?}"),
            })
            .collect();
        assert_eq!(
            field_names,
            vec![
                b"id".to_vec(),
                b"port".to_vec(),
                b"tls-port".to_vec(),
                b"ip".to_vec(),
                b"endpoint".to_vec(),
                b"role".to_vec(),
                b"replication-offset".to_vec(),
                b"health".to_vec(),
            ]
        );
    }

    #[test]
    fn enabled_nodes_renders_self_owning_all_slots() {
        let c = enabled(6390);
        let line = text_body(&run(&c, &[b"CLUSTER", b"NODES"]));
        // <id> <ip>:<port>@<cport> myself,master - 0 0 0 connected 0-16383\n
        assert!(line.starts_with(TEST_NODE_ID), "got {line:?}");
        // cport = port + 10000 = 16390; the default bind is loopback.
        assert!(line.contains("127.0.0.1:6390@16390"), "got {line:?}");
        assert!(line.contains("myself,master"), "got {line:?}");
        // The served slot range owns the whole space.
        assert!(line.contains("connected 0-16383"), "got {line:?}");
        assert!(line.ends_with("0-16383\n"), "got {line:?}");
    }

    #[test]
    fn enabled_countkeysinslot_validates_bounds_and_returns_zero() {
        let c = enabled(6390);
        // In-range slots never get here in a server.
        assert_eq!(
            run(&c, &[b"CLUSTER", b"COUNTKEYSINSLOT", b"0"]),
            Value::Integer(0)
        );
        assert_eq!(
            run(&c, &[b"CLUSTER", b"COUNTKEYSINSLOT", b"16383"]),
            Value::Integer(0)
        );
        // Out of range (>= 16384) and negative are -ERR Invalid slot.
        for bad in [b"16384".as_slice(), b"99999", b"-1"] {
            match run(&c, &[b"CLUSTER", b"COUNTKEYSINSLOT", bad]) {
                Value::Error(e) => assert_eq!(e.line(), "-ERR Invalid slot", "slot {bad:?}"),
                other => panic!("expected Invalid slot for {bad:?}, got {other:?}"),
            }
        }
        // A non-integer slot is the default not-an-integer error (parsed before range check).
        match run(&c, &[b"CLUSTER", b"COUNTKEYSINSLOT", b"abc"]) {
            Value::Error(e) => {
                assert_eq!(e.line(), "-ERR value is not an integer or out of range");
            }
            other => panic!("expected not-an-integer, got {other:?}"),
        }
    }

    #[test]
    fn enabled_getkeysinslot_validates_and_returns_empty() {
        let c = enabled(6390);
        assert_eq!(
            run(&c, &[b"CLUSTER", b"GETKEYSINSLOT", b"0", b"10"]),
            Value::Array(Some(Vec::new()))
        );
        // Bad slot -> the single Redis error `Invalid slot or number of keys`.
        match run(&c, &[b"CLUSTER", b"GETKEYSINSLOT", b"16384", b"10"]) {
            Value::Error(e) => assert_eq!(e.line(), "-ERR Invalid slot or number of keys"),
            other => panic!("expected Invalid slot or number of keys, got {other:?}"),
        }
        // Negative count -> the SAME single error (not a separate "Invalid number of keys").
        match run(&c, &[b"CLUSTER", b"GETKEYSINSLOT", b"0", b"-1"]) {
            Value::Error(e) => assert_eq!(e.line(), "-ERR Invalid slot or number of keys"),
            other => panic!("expected Invalid slot or number of keys, got {other:?}"),
        }
        // A non-integer slot or count is the default not-an-integer error (parsed first).
        for args in [[b"abc".as_slice(), b"10"], [b"0".as_slice(), b"xyz"]] {
            match run(&c, &[b"CLUSTER", b"GETKEYSINSLOT", args[0], args[1]]) {
                Value::Error(e) => {
                    assert_eq!(e.line(), "-ERR value is not an integer or out of range");
                }
                other => panic!("expected not-an-integer for {args:?}, got {other:?}"),
            }
        }
    }

    #[test]
    fn without_raft_nobody_decides_what_the_nodes_have_to_agree_on() {
        let c = enabled(6390);
        let line = |command: &str| {
            let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            match run(&c, &words) {
                Value::Error(e) => e.line(),
                other => panic!("{command}: {other:?}"),
            }
        };
        for what in [
            "REPLICATE",
            "FAILOVER",
            "RECOVER",
            "MIGRATESLOTS",
            "CANCELSLOTMIGRATIONS",
            "REBALANCE APPLY",
        ] {
            let expected = format!(
                "-ERR CLUSTER {what} needs a cluster whose nodes decide together (cluster_mode = \"raft\")"
            );
            assert_eq!(line(&format!("CLUSTER {what}")), expected);
        }
        let more = "CLUSTER MIGRATESLOTS SLOTSRANGE 0 5 NODE x";
        assert!(line(more).starts_with("-ERR CLUSTER MIGRATESLOTS needs"));
        let reset = "-ERR CLUSTER RESET is not supported";
        assert_eq!(line("CLUSTER RESET HARD"), reset);
    }

    #[test]
    fn enabled_help_is_an_array_and_unknown_sub_errors() {
        let c = enabled(6390);
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"HELP"]),
            Value::Array(Some(_))
        ));
        match run(&c, &[b"CLUSTER", b"BOGUS"]) {
            Value::Error(e) => assert!(e.line().contains("unknown subcommand"), "got {}", e.line()),
            other => panic!("expected unknown subcommand, got {other:?}"),
        }
    }

    // ----- MAP-DRIVEN multi-node projection (slice 2) -----

    #[test]
    fn map_slots_reflects_three_ranges() {
        let c = ctx_with_map();
        let Value::Array(Some(ranges)) = run(&c, &[b"CLUSTER", b"SLOTS"]) else {
            panic!("expected an array");
        };
        assert_eq!(ranges.len(), 3, "three nodes -> three slot ranges");
        // Each range is [start, end, [host, port, id]]. Check the boundaries and served-by.
        let expect = [
            (0i64, 5460i64, "10.0.0.10", 7000i64, MAP_ID0),
            (5461, 10922, "10.0.0.11", 7001, MAP_ID1),
            (10923, 16383, "10.0.0.12", 7002, MAP_ID2),
        ];
        for (range, (start, end, host, port, id)) in ranges.iter().zip(expect) {
            let Value::Array(Some(r)) = range else {
                panic!("expected a range array");
            };
            assert_eq!(r[0], Value::Integer(start));
            assert_eq!(r[1], Value::Integer(end));
            let Value::Array(Some(served)) = &r[2] else {
                panic!("expected a served-by triple");
            };
            assert_eq!(served[0], Value::bulk_str(host));
            assert_eq!(served[1], Value::Integer(port));
            assert_eq!(served[2], Value::bulk_str(id));
        }
    }

    #[test]
    fn map_shards_reflects_three_nodes() {
        let c = ctx_with_map();
        let Value::Array(Some(shards)) = run(&c, &[b"CLUSTER", b"SHARDS"]) else {
            panic!("expected an array");
        };
        assert_eq!(shards.len(), 3, "three nodes -> three shards");
        // The middle shard (ID1) owns [5461, 10922] and is a master, online.
        let Value::Map(shard) = &shards[1] else {
            panic!("expected a shard map");
        };
        let slots = &shard
            .iter()
            .find(|(k, _)| *k == Value::bulk_str("slots"))
            .expect("shard has slots")
            .1;
        assert_eq!(
            *slots,
            Value::Array(Some(vec![Value::Integer(5461), Value::Integer(10922)]))
        );
        let Value::Array(Some(nodes)) = &shard
            .iter()
            .find(|(k, _)| *k == Value::bulk_str("nodes"))
            .expect("shard has nodes")
            .1
        else {
            panic!("expected a nodes array");
        };
        assert_eq!(nodes.len(), 1, "no replicas in slice 2");
        let Value::Map(node) = &nodes[0] else {
            panic!("expected a node map");
        };
        let field = |name: &str| {
            node.iter()
                .find(|(k, _)| *k == Value::bulk_str(name))
                .map(|(_, v)| v.clone())
        };
        assert_eq!(field("id"), Some(Value::bulk_str(MAP_ID1)));
        assert_eq!(field("port"), Some(Value::Integer(7001)));
        assert_eq!(field("tls-port"), Some(Value::Integer(0)));
        assert_eq!(field("ip"), Some(Value::bulk_str("10.0.0.11")));
        assert_eq!(field("role"), Some(Value::bulk_str("master")));
        assert_eq!(field("health"), Some(Value::bulk_str("online")));
    }

    /// A small helper to read a node map's field by name.
    fn node_field(node: &Value, name: &str) -> Option<Value> {
        let Value::Map(fields) = node else {
            panic!("expected a node map, got {node:?}");
        };
        fields
            .iter()
            .find(|(k, _)| *k == Value::bulk_str(name))
            .map(|(_, v)| v.clone())
    }

    /// #371: CLUSTER REBALANCE (default / explicit DRYRUN) on a balanced 3-way split proposes no
    /// real moves: each node's `slots_to_move` is within one slot of zero, the targets sum to the
    /// whole slot space, and every entry carries the four documented fields.
    #[test]
    fn rebalance_dryrun_of_a_balanced_map_proposes_no_real_moves() {
        let c = ctx_with_map();
        let check = |plan_val: Value| {
            let Value::Array(Some(plan)) = plan_val else {
                panic!("expected an array plan");
            };
            assert_eq!(plan.len(), 3, "one entry per known node");
            let mut total_current = 0i64;
            let mut total_target = 0i64;
            for entry in &plan {
                let Some(Value::Integer(cur)) = node_field(entry, "current_slots") else {
                    panic!("missing current_slots");
                };
                let Some(Value::Integer(tgt)) = node_field(entry, "target_slots") else {
                    panic!("missing target_slots");
                };
                let Some(Value::Integer(mv)) = node_field(entry, "slots_to_move") else {
                    panic!("missing slots_to_move");
                };
                assert!(node_field(entry, "node").is_some(), "missing node id");
                assert_eq!(mv, tgt - cur, "slots_to_move is the signed delta");
                assert!(mv.abs() <= 1, "a balanced node barely moves: {mv}");
                total_current += cur;
                total_target += tgt;
            }
            assert_eq!(
                total_current,
                i64::from(CLUSTER_SLOTS),
                "counts cover the space"
            );
            assert_eq!(
                total_target,
                i64::from(CLUSTER_SLOTS),
                "targets conserve the space"
            );
        };
        // The default (no mode) and the explicit DRYRUN render the same plan.
        check(run(&c, &[b"CLUSTER", b"REBALANCE"]));
        check(run(&c, &[b"CLUSTER", b"REBALANCE", b"DRYRUN"]));
    }

    /// #371: a single-node / non-cluster node owns every slot and has nowhere to move them, so its
    /// plan is one trivially balanced entry with zero moves.
    #[test]
    fn rebalance_on_a_single_node_is_trivially_balanced() {
        let c = enabled(7000);
        let Value::Array(Some(plan)) = run(&c, &[b"CLUSTER", b"REBALANCE"]) else {
            panic!("expected an array plan");
        };
        assert_eq!(plan.len(), 1, "a single node is the whole cluster");
        assert_eq!(
            node_field(&plan[0], "current_slots"),
            Some(Value::Integer(i64::from(CLUSTER_SLOTS)))
        );
        assert_eq!(
            node_field(&plan[0], "target_slots"),
            Some(Value::Integer(i64::from(CLUSTER_SLOTS)))
        );
        assert_eq!(
            node_field(&plan[0], "slots_to_move"),
            Some(Value::Integer(0))
        );
    }

    /// #371: an unrecognized mode is the canonical syntax error (not a silent dry-run).
    #[test]
    fn rebalance_rejects_an_unknown_mode() {
        let c = ctx_with_map();
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"REBALANCE", b"SIDEWAYS"]),
            Value::Error(_)
        ));
        // So are too many arguments.
        assert!(matches!(
            run(&c, &[b"CLUSTER", b"REBALANCE", b"DRYRUN", b"EXTRA"]),
            Value::Error(_)
        ));
    }

    /// All nodes in `CLUSTER SHARDS`: the first digit of the id, the role, the offset and the health of each.
    fn nodes_in_shards(ctx: &ServerContext) -> Vec<String> {
        let Value::Array(Some(shards)) = run(ctx, &[b"CLUSTER", b"SHARDS"]) else {
            panic!("a list of shards");
        };
        let nodes = shards.iter().flat_map(|shard| {
            let Some(Value::Array(Some(nodes))) = node_field(shard, "nodes") else {
                panic!("a shard has nodes");
            };
            nodes
        });
        let shown = nodes.map(|node| {
            let field = |name| match node_field(&node, name) {
                Some(Value::BulkString(Some(text))) => String::from_utf8(text.to_vec()).unwrap(),
                Some(Value::Integer(number)) => number.to_string(),
                other => panic!("{name}: {other:?}"),
            };
            let (id, role) = (field("id"), field("role"));
            let (offset, health) = (field("replication-offset"), field("health"));
            format!("{} {role} {offset} {health}", &id[..1])
        });
        shown.collect()
    }

    /// For a node with one shard, which has had so many changes.
    fn replication_at(head: u64) -> std::sync::Arc<Replication> {
        let replication = Replication::new(1, 1);
        replication.set_head(0, std::sync::Arc::new(head.into()));
        std::sync::Arc::new(replication)
    }

    #[test]
    fn shards_also_names_a_primary_without_slots() {
        let c = ctx_with_map();
        let map = c.cluster.as_ref().unwrap();
        let slots: Vec<u16> = (0..CLUSTER_SLOTS).collect();
        map.give_slots(&slots, MAP_ID2).unwrap();
        map.set_primary(MAP_ID0, MAP_ID1).unwrap();
        let Value::Array(Some(shards)) = run(&c, &[b"CLUSTER", b"SHARDS"]) else {
            panic!("a list of shards");
        };
        let slots = shards.iter().map(|shard| node_field(shard, "slots"));
        let none = Some(Value::Array(Some(vec![])));
        let all = Some(Value::Array(Some(vec![
            Value::Integer(0),
            Value::Integer(16383),
        ])));
        assert_eq!(slots.collect::<Vec<_>>(), [none, all]);
        // The replica of the one without slots is there, too.
        assert_eq!(
            nodes_in_shards(&c),
            [
                "1 master 0 online",
                "0 replica 0 loading",
                "2 master 0 online"
            ]
        );
    }

    #[test]
    fn shards_shows_how_far_the_replicas_of_this_node_are() {
        let mut c = ctx_with_map();
        let map = c.cluster.as_ref().unwrap();
        let slots: Vec<u16> = (10923..CLUSTER_SLOTS).collect();
        map.give_slots(&slots, MAP_ID1).unwrap();
        map.set_primary(MAP_ID2, MAP_ID1).unwrap();
        let replication = replication_at(4242);
        c.replication = Some(replication.clone());
        let nodes = |replica: &str| {
            let of_others = "0 master 0 online".to_owned();
            vec![
                of_others,
                "1 master 4242 online".to_owned(),
                replica.to_owned(),
            ]
        };
        assert_eq!(nodes_in_shards(&c), nodes("2 replica 0 loading"));
        let pairing = Pairing::new(1, 1).unwrap();
        let link = replication.link_to_replica(MAP_ID2, pairing, (0, 0));
        assert_eq!(nodes_in_shards(&c), nodes("2 replica 0 loading"));
        link.complete(4200, replication.now());
        assert_eq!(nodes_in_shards(&c), nodes("2 replica 4200 online"));
        drop(link);
        assert_eq!(nodes_in_shards(&c), nodes("2 replica 0 loading"));
    }

    #[test]
    fn shards_shows_how_far_this_node_is_as_a_replica() {
        let mut c = ctx_as_a_replica();
        let role = c.cluster.as_ref().unwrap().role_number();
        let replication = replication_at(5);
        c.replication = Some(replication.clone());
        let nodes = |me: &str| {
            let others = ["0 master 0 online", "2 master 0 online"];
            vec![others[0].to_owned(), others[1].to_owned(), me.to_owned()]
        };
        assert_eq!(nodes_in_shards(&c), nodes("1 replica 0 loading"));
        let pairing = Pairing::new(1, 1).unwrap();
        let link = replication.link_to_primary(role, MAP_ID2, pairing, (0, 0));
        let link = link.unwrap();
        assert_eq!(nodes_in_shards(&c), nodes("1 replica 0 loading"));
        link.complete(77, replication.now());
        assert_eq!(nodes_in_shards(&c), nodes("1 replica 77 online"));
        drop(link);
        assert_eq!(nodes_in_shards(&c), nodes("1 replica 77 loading"));
    }

    /// The map of `ctx_with_map`, but ID2 has the slots of ID1 as well, and ID1 copies it.
    fn ctx_as_a_replica() -> ServerContext {
        let c = ctx_with_map();
        let map = c.cluster.as_ref().unwrap();
        let slots: Vec<u16> = (0..CLUSTER_SLOTS).filter(|&s| map.owns(s)).collect();
        map.give_slots(&slots, MAP_ID2).unwrap();
        map.set_primary(MAP_ID1, MAP_ID2).unwrap();
        c
    }

    #[test]
    fn nodes_shows_whom_a_replica_copies() {
        let body = text_body(&run(&ctx_as_a_replica(), &[b"CLUSTER", b"NODES"]));
        assert_eq!(
            body,
            format!(
                "{MAP_ID0} 10.0.0.10:7000@17000 master - 0 0 0 connected 0-5460\n\
                 {MAP_ID1} 10.0.0.11:7001@17001 myself,slave {MAP_ID2} 0 0 0 connected\n\
                 {MAP_ID2} 10.0.0.12:7002@17002 master - 0 0 0 connected 5461-16383\n"
            )
        );
    }

    #[test]
    fn nodes_shows_single_slots_and_runs() {
        let c = ctx_with_map();
        let map = c.cluster.as_ref().unwrap();
        map.flush_slots();
        map.add_slots(&[6000, 6002, 6003]).unwrap();
        let body = text_body(&run(&c, &[b"CLUSTER", b"NODES"]));
        assert!(body.contains(" connected 6000 6002-6003\n"), "{body}");
    }

    #[test]
    fn nodes_shows_which_slots_are_about_to_move() {
        let c = ctx_with_map();
        let map = c.cluster.as_ref().unwrap();
        map.flush_slots();
        map.add_slots(&[6000, 6002]).unwrap();
        // Without Raft, these are notes of this node.
        map.set_migrating(6002, MAP_ID2).unwrap();
        map.set_importing(5, MAP_ID0).unwrap();
        let expected = |line: &str| {
            let body = text_body(&run(&c, &[b"CLUSTER", b"NODES"]));
            assert!(body.contains(&format!(" connected {line}\n")), "{body}");
        };
        expected(&format!("6000 6002 [5-<-{MAP_ID0}] [6002->-{MAP_ID2}]"));
        map.clear_migration(5);
        map.clear_migration(6002);
        map.move_slots(&[(&[5], None, MAP_ID1)]).unwrap();
        map.move_slots(&[(&[6002], None, MAP_ID2)]).unwrap();
        expected(&format!("6000 6002 [5-<-{MAP_ID0}] [6002->-{MAP_ID2}]"));
        // The other nodes do not tell that of themselves here.
        let body = text_body(&run(&c, &[b"CLUSTER", b"NODES"]));
        assert_eq!(body.matches('[').count(), 2, "{body}");
    }

    #[test]
    fn slots_shows_the_replicas_after_the_owner() {
        let Value::Array(Some(ranges)) = run(&ctx_as_a_replica(), &[b"CLUSTER", b"SLOTS"]) else {
            panic!("expected an array");
        };
        let node = |host: &str, port: i64, id: &str| {
            Value::Array(Some(vec![
                Value::bulk_str(host),
                Value::Integer(port),
                Value::bulk_str(id),
            ]))
        };
        assert_eq!(
            ranges,
            [
                Value::Array(Some(vec![
                    Value::Integer(0),
                    Value::Integer(5460),
                    node("10.0.0.10", 7000, MAP_ID0),
                ])),
                Value::Array(Some(vec![
                    Value::Integer(5461),
                    Value::Integer(16383),
                    node("10.0.0.12", 7002, MAP_ID2),
                    node("10.0.0.11", 7001, MAP_ID1),
                ])),
            ]
        );
    }

    #[test]
    fn map_nodes_renders_one_line_per_node_with_self_flagged() {
        let c = ctx_with_map();
        let body = text_body(&run(&c, &[b"CLUSTER", b"NODES"]));
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 3, "one gossip line per node");
        // Self (ID1) is `myself,master` with its bus port = 7001 + 10000; owns 5461-10922.
        let self_line = lines
            .iter()
            .find(|l| l.starts_with(MAP_ID1))
            .expect("a self line");
        assert!(
            self_line.contains("10.0.0.11:7001@17001"),
            "got {self_line}"
        );
        assert!(self_line.contains("myself,master"), "got {self_line}");
        assert!(
            self_line.ends_with("connected 5461-10922"),
            "got {self_line}"
        );
        // The other two are plain `master` (not myself), with their own ranges.
        let other = lines
            .iter()
            .find(|l| l.starts_with(MAP_ID0))
            .expect("the ID0 line");
        assert!(other.contains(" master - "), "got {other}");
        assert!(!other.contains("myself"), "got {other}");
        assert!(other.ends_with("connected 0-5460"), "got {other}");
    }

    #[test]
    fn map_info_counts_from_map() {
        let c = ctx_with_map();
        let body = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(body.contains("cluster_known_nodes:3\r\n"), "got {body:?}");
        assert!(body.contains("cluster_size:3\r\n"), "got {body:?}");
        assert!(
            body.contains("cluster_slots_assigned:16384\r\n"),
            "got {body:?}"
        );
        assert!(body.contains("cluster_state:ok\r\n"), "got {body:?}");
    }

    #[test]
    fn map_myid_is_the_self_node_id() {
        let c = ctx_with_map();
        // In map mode MYID is the map's self id (the announce id), NOT the ServerInfo id.
        assert_eq!(bulk_string(&run(&c, &[b"CLUSTER", b"MYID"])), MAP_ID1);
    }

    // ----- SLICE 3: runtime self-formation (empty-self map + mutator dispatch) -----

    /// A cluster-ENABLED ctx carrying a fresh EMPTY-SELF map (self owns ZERO slots), the slice-3
    /// boot state of a cluster-enabled node with no static topology. Returns the ctx AND the
    /// shared `Arc<SlotMap>` so a test can build a SECOND ctx clone over the SAME map (the
    /// cross-shard-visibility test).
    fn ctx_empty_self() -> (ServerContext, std::sync::Arc<ironcache_cluster::SlotMap>) {
        let map = std::sync::Arc::new(ironcache_cluster::SlotMap::empty_self(
            TEST_NODE_ID,
            "127.0.0.1",
            6390,
        ));
        let mut ctx = ctx_with(Config {
            cluster_enabled: true,
            ..Config::default()
        });
        ctx.cluster = Some(map.clone());
        (ctx, map)
    }

    /// Assert a `Value` is `+OK`.
    fn assert_ok(v: &Value, ctx: &str) {
        assert_eq!(*v, Value::ok(), "{ctx}: expected +OK, got {v:?}");
    }

    /// The `-ERR <message>` line of an error reply, or panic.
    fn err_line(v: &Value) -> String {
        match v {
            Value::Error(e) => e.line(),
            other => panic!("expected an error, got {other:?}"),
        }
    }

    /// Drive the documented single-node create sequence on ONE empty-self node: MEET peers, claim
    /// the slot space in two ADDSLOTSRANGE halves, then assert SLOTS / INFO converge.
    #[test]
    fn empty_self_create_sequence_converges_to_full_ownership() {
        let (c, _map) = ctx_empty_self();

        // Fresh node: owns zero slots, state:fail, my_epoch:0.
        let info0 = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info0.contains("cluster_slots_assigned:0\r\n"),
            "fresh node owns zero slots: {info0:?}"
        );
        assert!(
            info0.contains("cluster_state:fail\r\n"),
            "fresh node state is fail: {info0:?}"
        );
        assert!(info0.contains("cluster_known_nodes:1\r\n"), "{info0:?}");

        // MEET two peers (the node set grows; ids are synthesized from the endpoints).
        assert_ok(
            &run(&c, &[b"CLUSTER", b"MEET", b"10.0.0.2", b"7002"]),
            "MEET peer 2",
        );
        assert_ok(
            &run(&c, &[b"CLUSTER", b"MEET", b"10.0.0.3", b"7003"]),
            "MEET peer 3",
        );
        let info_after_meet = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info_after_meet.contains("cluster_known_nodes:3\r\n"),
            "two MEETs grow the node set to 3: {info_after_meet:?}"
        );

        // ADDSLOTSRANGE the first half -> +OK; INFO shows 5461 assigned, still fail.
        assert_ok(
            &run(&c, &[b"CLUSTER", b"ADDSLOTSRANGE", b"0", b"5460"]),
            "ADDSLOTSRANGE 0 5460",
        );
        let info1 = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info1.contains("cluster_slots_assigned:5461\r\n"),
            "first half assigned: {info1:?}"
        );
        assert!(
            info1.contains("cluster_state:fail\r\n"),
            "partial map is fail: {info1:?}"
        );

        // CLUSTER SLOTS shows the single [0, 5460, self] range.
        let Value::Array(Some(ranges)) = run(&c, &[b"CLUSTER", b"SLOTS"]) else {
            panic!("expected a SLOTS array");
        };
        assert_eq!(ranges.len(), 1, "one owned range so far");
        let Value::Array(Some(r)) = &ranges[0] else {
            panic!("expected a range array");
        };
        assert_eq!(r[0], Value::Integer(0));
        assert_eq!(r[1], Value::Integer(5460));
        let Value::Array(Some(served)) = &r[2] else {
            panic!("expected a served-by triple");
        };
        assert_eq!(served[2], Value::bulk_str(TEST_NODE_ID), "self serves it");

        // ADDSLOTSRANGE the rest -> all 16384 assigned, state:ok.
        assert_ok(
            &run(&c, &[b"CLUSTER", b"ADDSLOTSRANGE", b"5461", b"16383"]),
            "ADDSLOTSRANGE 5461 16383",
        );
        let info2 = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info2.contains("cluster_slots_assigned:16384\r\n"),
            "fully assigned: {info2:?}"
        );
        assert!(
            info2.contains("cluster_state:ok\r\n"),
            "full map is ok: {info2:?}"
        );

        // SET-CONFIG-EPOCH would now be rejected (knows other nodes), so test it on a fresh node;
        // here just exercise BUMPEPOCH, which works regardless of node count.
        let bumped = run(&c, &[b"CLUSTER", b"BUMPEPOCH"]);
        assert_eq!(
            bumped,
            Value::simple("BUMPED 1"),
            "BUMPEPOCH replies +BUMPED <epoch>"
        );
        let info3 = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info3.contains("cluster_current_epoch:1\r\n"),
            "BUMPEPOCH advanced current_epoch: {info3:?}"
        );
        assert!(info3.contains("cluster_my_epoch:1\r\n"), "{info3:?}");
    }

    /// SET-CONFIG-EPOCH on a fresh, alone node sets my_epoch; an immediate BUMPEPOCH is then STILL
    /// (my_epoch already == the cluster max, Redis's clusterBumpConfigEpochWithoutConsensus).
    #[test]
    fn empty_self_set_config_epoch_then_bumpepoch() {
        let (c, _map) = ctx_empty_self();
        assert_ok(
            &run(&c, &[b"CLUSTER", b"SET-CONFIG-EPOCH", b"5"]),
            "SET-CONFIG-EPOCH 5",
        );
        let info = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(info.contains("cluster_my_epoch:5\r\n"), "{info:?}");
        assert!(info.contains("cluster_current_epoch:5\r\n"), "{info:?}");
        // my_epoch (5) is already the cluster max, so BUMPEPOCH replies STILL 5 (no change).
        assert_eq!(
            run(&c, &[b"CLUSTER", b"BUMPEPOCH"]),
            Value::simple("STILL 5")
        );
        let info2 = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info2.contains("cluster_my_epoch:5\r\n"),
            "STILL leaves my_epoch at 5: {info2:?}"
        );
        assert!(
            info2.contains("cluster_current_epoch:5\r\n"),
            "STILL leaves current_epoch at 5: {info2:?}"
        );
    }

    /// Byte-exact Redis error parity for the mutator rejections.
    #[test]
    fn mutator_errors_are_byte_exact_to_redis() {
        let (c, _map) = ctx_empty_self();
        // ADDSLOTS then re-ADD the same slot -> `Slot N is already busy`.
        assert_ok(&run(&c, &[b"CLUSTER", b"ADDSLOTS", b"100"]), "ADDSLOTS 100");
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"ADDSLOTS", b"100"])),
            "-ERR Slot 100 is already busy"
        );
        // DELSLOTS an unassigned slot -> `Slot N is already unassigned`.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"DELSLOTS", b"200"])),
            "-ERR Slot 200 is already unassigned"
        );
        // FORGET self -> the exact "can't forget myself" line.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"FORGET", TEST_NODE_ID.as_bytes()])),
            "-ERR I tried hard but I can't forget myself..."
        );
        // FORGET unknown node -> `Unknown node <id>`.
        let unknown = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"FORGET", unknown.as_bytes()])),
            format!("-ERR Unknown node {unknown}")
        );
        // SETSLOT <slot> NODE <unknown> -> `Unknown node <id>`.
        assert_eq!(
            err_line(&run(
                &c,
                &[b"CLUSTER", b"SETSLOT", b"0", b"NODE", unknown.as_bytes()]
            )),
            format!("-ERR Unknown node {unknown}")
        );
        // Out-of-range slot in a MUTATOR (ADDSLOTS) -> the single getSlotOrReply message
        // `Invalid or out of range slot` (NOT the COUNTKEYSINSLOT "Invalid slot").
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"ADDSLOTS", b"99999"])),
            "-ERR Invalid or out of range slot"
        );
        // A NON-integer slot in a mutator gets the SAME single message (getSlotOrReply: one error
        // for both a non-integer and an out-of-range value).
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"ADDSLOTS", b"abc"])),
            "-ERR Invalid or out of range slot"
        );
        // The same single message on a DELSLOTS mutator (non-integer) and SETSLOT (out of range).
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"DELSLOTS", b"xyz"])),
            "-ERR Invalid or out of range slot"
        );
        assert_eq!(
            err_line(&run(
                &c,
                &[
                    b"CLUSTER",
                    b"SETSLOT",
                    b"99999",
                    b"NODE",
                    TEST_NODE_ID.as_bytes()
                ]
            )),
            "-ERR Invalid or out of range slot"
        );
        // A slot named TWICE in one ADD/DEL batch -> `Slot N specified multiple times`.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"ADDSLOTS", b"5", b"5"])),
            "-ERR Slot 5 specified multiple times"
        );
        // ADDSLOTSRANGE with start > end -> the Redis range error.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"ADDSLOTSRANGE", b"50", b"10"])),
            "-ERR start slot number 50 is greater than end slot number 10"
        );
    }

    #[test]
    fn slots_and_ranges_of_slots_are_read_in_order() {
        let words = |line: &str| req(&line.split(' ').map(str::as_bytes).collect::<Vec<_>>()).args;
        let slots = parse_slot_list(&words("16383 0 100"));
        assert_eq!(slots, Ok(vec![16_383, 0, 100]));
        let slots = parse_slot_ranges(&words("0 2 10 11 7 7"), "cluster|delslotsrange");
        assert_eq!(slots, Ok(vec![0, 1, 2, 10, 11, 7]));
        let odd = parse_slot_ranges(&words("0 2 10"), "cluster|delslotsrange");
        assert_eq!(odd, Err(ErrorReply::wrong_arity("cluster|delslotsrange")));

        let twice = |slot: u16| Err(SlotMutError::SlotDuplicate(slot).to_string());
        let why = |slots: Result<_, ErrorReply>| slots.map_err(|why| why.message().to_owned());
        assert_eq!(why(parse_slot_list(&words("7 3 7 x"))), twice(7));
        let slots = parse_slot_ranges(&words("5 9 0 6 x x"), "cluster|addslotsrange");
        assert_eq!(why(slots), twice(5));
    }

    #[test]
    fn slots_may_go_to_several_nodes_with_one_command() {
        let parse = |text: &str| {
            let words: Vec<Bytes> = (text.split(' '))
                .map(|word| Bytes::copy_from_slice(word.as_bytes()))
                .collect();
            parse_slot_moves(&words)
        };
        let moves = parse("SLOTSRANGE 0 2 10 11 NODE a slotsrange 7 7 node B");
        let expected = [(vec![0, 1, 2, 10, 11], "a"), (vec![7], "B")];
        let expected = expected.map(|(slots, node)| (slots, node.to_owned()));
        assert_eq!(moves, Ok(expected.to_vec()));

        let no_slot = "Invalid or out of range slot";
        for (text, expected) in [
            ("SLOTSRANGE 0 2", "syntax error"),
            ("SLOTSRANGE 0 2 NODE", "syntax error"),
            ("RANGE 0 2 NODE a", "syntax error"),
            ("SLOTSRANGE 0 2 NODE a AUTH b c", "syntax error"),
            ("SLOTSRANGE NODE a", "No slot ranges specified"),
            (
                "SLOTSRANGE 0 2 5 NODE a",
                "No end slot for final slot range",
            ),
            ("SLOTSRANGE 0 x NODE a", no_slot),
            ("SLOTSRANGE 0 16384 NODE a", no_slot),
            (
                "SLOTSRANGE 2 0 NODE a",
                "start slot number 2 is greater than end slot number 0",
            ),
            (
                "SLOTSRANGE 0 2 2 3 NODE a",
                "Slot 2 specified multiple times",
            ),
            (
                "SLOTSRANGE 0 2 NODE a SLOTSRANGE 1 1 NODE b",
                "Slot 1 specified multiple times",
            ),
        ] {
            let why = parse(text).unwrap_err().line();
            assert_eq!(why, format!("-ERR {expected}"), "{text}");
        }
    }

    #[test]
    fn whoever_moves_many_slots_has_to_say_which_ones_and_where_to() {
        for (text, name) in [
            ("MIGRATESLOTS", "cluster|migrateslots"),
            ("migrateslots SLOTSRANGE", "cluster|migrateslots"),
            ("CANCELSLOTMIGRATIONS 7", "cluster|cancelslotmigrations"),
        ] {
            let words = std::iter::once("CLUSTER").chain(text.split(' '));
            let request = req(&words.map(str::as_bytes).collect::<Vec<_>>());
            let answer = crate::command_spec::check(b"CLUSTER", &request);
            assert_eq!(answer.err(), Some(ErrorReply::wrong_arity(name)), "{text}");
        }
    }

    /// ADDSLOTSRANGE / DELSLOTSRANGE with enough args but an ODD count is a wrong-arity
    /// (Redis addReplyErrorArity).
    #[test]
    fn odd_range_args_are_real_wrong_arity() {
        let (c, _map) = ctx_empty_self();
        for sub in [b"ADDSLOTSRANGE".as_slice(), b"DELSLOTSRANGE"] {
            // Three range args (one pair + a dangling one): odd while >= 4 total.
            let line = err_line(&run(&c, &[b"CLUSTER", sub, b"0", b"5", b"7"]));
            assert!(
                line.contains("wrong number of arguments") && !line.contains("unknown subcommand"),
                "{:?} odd args should be wrong-arity, got {line:?}",
                String::from_utf8_lossy(sub)
            );
        }
    }

    /// FINDING 4: CLUSTER MEET port / address error strings (Redis 7.4 exact).
    #[test]
    fn meet_port_and_address_errors_are_byte_exact() {
        let (c, _map) = ctx_empty_self();
        // Non-integer base port -> `Invalid base port specified: <arg>`.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"MEET", b"127.0.0.1", b"notaport"])),
            "-ERR Invalid base port specified: notaport"
        );
        // Non-integer bus port -> `Invalid bus port specified: <arg>`.
        assert_eq!(
            err_line(&run(
                &c,
                &[b"CLUSTER", b"MEET", b"127.0.0.1", b"7000", b"busbad"]
            )),
            "-ERR Invalid bus port specified: busbad"
        );
        // Out-of-range base port -> `Invalid node address specified: <ip>:<port>`.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"MEET", b"10.0.0.9", b"99999"])),
            "-ERR Invalid node address specified: 10.0.0.9:99999"
        );
        // A valid MEET still succeeds.
        assert_ok(
            &run(&c, &[b"CLUSTER", b"MEET", b"10.0.0.9", b"7000"]),
            "valid MEET",
        );
    }

    /// FINDING 5: SETSLOT bad-action / wrong-argc inner error is the SINGLE Redis message.
    #[test]
    fn setslot_bad_action_or_wrong_argc_is_one_message() {
        const SETSLOT_ERR: &str =
            "-ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP";
        let (c, _map) = ctx_empty_self();
        // Unrecognized action.
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"SETSLOT", b"0", b"BOGUS"])),
            SETSLOT_ERR
        );
        // NODE form at the wrong argc (missing the node id) -> the SAME message (was wrong-arity).
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"SETSLOT", b"0", b"NODE"])),
            SETSLOT_ERR
        );
        // STABLE at the wrong argc (an extra arg) -> the SAME message (STABLE is argc==4).
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"SETSLOT", b"0", b"STABLE", b"x"])),
            SETSLOT_ERR
        );
        // MIGRATING at the wrong argc (missing node id) -> the SAME message (MIGRATING is argc==5).
        assert_eq!(
            err_line(&run(&c, &[b"CLUSTER", b"SETSLOT", b"0", b"MIGRATING"])),
            SETSLOT_ERR
        );
    }

    /// HA-6: SETSLOT MIGRATING / IMPORTING / STABLE drive the (additive, owns()-inert) migration
    /// state on the static slot map. MIGRATING/IMPORTING to a KNOWN node succeed; an UNKNOWN node is
    /// the standard cluster mutation error; STABLE always succeeds. The node MIGRATING/IMPORTING is
    /// named here as TEST_NODE_ID (self -- always a known node), proving the verb wires through.
    #[test]
    fn setslot_migrating_importing_stable_drive_migration_state() {
        let (c, map) = ctx_empty_self();
        // MIGRATING to a KNOWN node (self) -> +OK; the slot's migration state is now set.
        assert_ok(
            &run(
                &c,
                &[
                    b"CLUSTER",
                    b"SETSLOT",
                    b"0",
                    b"MIGRATING",
                    TEST_NODE_ID.as_bytes(),
                ],
            ),
            "SETSLOT 0 MIGRATING <self>",
        );
        assert_eq!(
            map.migration_state(0),
            ironcache_cluster::MigrationState::Migrating
        );
        // STABLE clears it (always succeeds).
        assert_ok(
            &run(&c, &[b"CLUSTER", b"SETSLOT", b"0", b"STABLE"]),
            "SETSLOT 0 STABLE",
        );
        assert_eq!(
            map.migration_state(0),
            ironcache_cluster::MigrationState::None
        );
        // IMPORTING to a KNOWN node -> +OK; the slot's migration state is now IMPORTING.
        assert_ok(
            &run(
                &c,
                &[
                    b"CLUSTER",
                    b"SETSLOT",
                    b"1",
                    b"IMPORTING",
                    TEST_NODE_ID.as_bytes(),
                ],
            ),
            "SETSLOT 1 IMPORTING <self>",
        );
        assert_eq!(
            map.migration_state(1),
            ironcache_cluster::MigrationState::Importing
        );
        // MIGRATING / IMPORTING to an UNKNOWN node -> the standard `Unknown node` mutation error.
        let unknown = "0000000000000000000000000000000000000000";
        assert_eq!(
            err_line(&run(
                &c,
                &[
                    b"CLUSTER",
                    b"SETSLOT",
                    b"2",
                    b"MIGRATING",
                    unknown.as_bytes()
                ]
            )),
            format!("-ERR Unknown node {unknown}")
        );
    }

    /// FLUSHSLOTS releases every self-owned slot.
    #[test]
    fn flushslots_releases_all_self_slots() {
        let (c, _map) = ctx_empty_self();
        assert_ok(
            &run(&c, &[b"CLUSTER", b"ADDSLOTSRANGE", b"0", b"99"]),
            "claim 0-99",
        );
        assert_ok(&run(&c, &[b"CLUSTER", b"FLUSHSLOTS"]), "FLUSHSLOTS");
        let info = text_body(&run(&c, &[b"CLUSTER", b"INFO"]));
        assert!(
            info.contains("cluster_slots_assigned:0\r\n"),
            "FLUSHSLOTS cleared all slots: {info:?}"
        );
    }

    /// Cross-shard visibility: two ServerContext clones share ONE `Arc<SlotMap>`. A mutation via
    /// one ctx is visible through the other (the Arc is the cross-shard mutable state).
    #[test]
    fn mutation_via_one_ctx_is_visible_via_a_clone_sharing_the_arc() {
        let (c1, map) = ctx_empty_self();
        // c2 shares the SAME Arc<SlotMap> (as every shard's ctx clone does at runtime).
        let mut c2 = ctx_with(Config {
            cluster_enabled: true,
            ..Config::default()
        });
        c2.cluster = Some(map.clone());

        // Claim a range via c1; assert it is visible via c2's projection AND owns().
        assert_ok(
            &run(&c1, &[b"CLUSTER", b"ADDSLOTSRANGE", b"0", b"10"]),
            "claim via c1",
        );
        assert!(
            map.owns(0),
            "shared map owns slot 0 after c1's ADDSLOTSRANGE"
        );
        let info2 = text_body(&run(&c2, &[b"CLUSTER", b"INFO"]));
        assert!(
            info2.contains("cluster_slots_assigned:11\r\n"),
            "c2 sees c1's mutation through the shared Arc: {info2:?}"
        );
    }

    /// SLICE-3 3a-GAP NEGATIVE test: a node mutates only its OWN local view; with no inter-node
    /// sync (slice 3b), node1 does NOT learn node2's slot assignments. We model two INDEPENDENT
    /// empty-self nodes (separate Arcs), drive each to claim a half, and assert each node's local
    /// view is correct AND that node1 does NOT see node2's range.
    #[test]
    fn three_a_gap_node_does_not_see_a_peers_local_assignments() {
        // Two independent nodes (their own maps), NOT sharing an Arc (the 3a reality: no sync).
        let map1 = std::sync::Arc::new(ironcache_cluster::SlotMap::empty_self(
            MAP_ID0, "10.0.0.1", 7001,
        ));
        let map2 = std::sync::Arc::new(ironcache_cluster::SlotMap::empty_self(
            MAP_ID1, "10.0.0.2", 7002,
        ));
        let mut c1 = ctx_with(Config {
            cluster_enabled: true,
            ..Config::default()
        });
        c1.cluster = Some(map1.clone());
        let mut c2 = ctx_with(Config {
            cluster_enabled: true,
            ..Config::default()
        });
        c2.cluster = Some(map2.clone());

        // Each node claims its OWN half locally.
        assert_ok(
            &run(&c1, &[b"CLUSTER", b"ADDSLOTSRANGE", b"0", b"8191"]),
            "node1 claims low half",
        );
        assert_ok(
            &run(&c2, &[b"CLUSTER", b"ADDSLOTSRANGE", b"8192", b"16383"]),
            "node2 claims high half",
        );

        // Each node's LOCAL view is correct.
        assert!(map1.owns(0) && !map1.owns(8192), "node1 owns only its half");
        assert!(map2.owns(8192) && !map2.owns(0), "node2 owns only its half");

        // 3a GAP: node1 does NOT see node2's range. Its INFO shows only its own 8192 slots
        // (NOT 16384) and state:fail, and its SLOTS has exactly one range (its own).
        let info1 = text_body(&run(&c1, &[b"CLUSTER", b"INFO"]));
        assert!(
            info1.contains("cluster_slots_assigned:8192\r\n"),
            "node1 sees only its own half, NOT node2's: {info1:?}"
        );
        assert!(
            info1.contains("cluster_state:fail\r\n"),
            "node1's map is incomplete without node2's range: {info1:?}"
        );
        let Value::Array(Some(ranges1)) = run(&c1, &[b"CLUSTER", b"SLOTS"]) else {
            panic!("expected a SLOTS array");
        };
        assert_eq!(
            ranges1.len(),
            1,
            "node1 sees ONLY its own range, not node2's (no sync in slice 3a)"
        );
        // SLICE 3b will flip this to a positive assertion (both ranges visible on each node).
    }

    // ----- PROD-9: leader-hint resolution + CLUSTER introspection leader marking -----

    use ironcache_raft_net::{NodeId, RaftHandle};

    /// The derived raft `NodeId` for each test announce id (the top 16 hex digits as a u64).
    const NODE_ID0: NodeId = NodeId(0x0000_0000_0000_0000);
    const NODE_ID1: NodeId = NodeId(0x1111_1111_1111_1111);
    const NODE_ID2: NodeId = NodeId(0x2222_2222_2222_2222);

    /// The 3-node map ctx (self = ID1) WITH a raft handle whose self id is ID1 and whose recognized
    /// leader is `leader`. Used to exercise the leader-hint resolution + the introspection marking.
    fn ctx_map_with_raft(leader: Option<NodeId>) -> ServerContext {
        let mut ctx = ctx_with_map();
        ctx.raft = Some(RaftHandle::for_test(NODE_ID1, leader));
        ctx
    }

    /// Otherwise this node would not notice the next thing that the others agree on.
    #[test]
    fn bumpepoch_changes_nothing_if_the_nodes_decide_together() {
        let ctx = ctx_map_with_raft(Some(NODE_ID1));
        let map = ctx.cluster.as_ref().unwrap();
        for decided in [0, 7] {
            map.set_committed_epoch(decided);
            assert_eq!(
                run(&ctx, &[b"CLUSTER", b"BUMPEPOCH"]),
                Value::simple(&format!("STILL {decided}"))
            );
            assert_eq!((map.current_epoch(), map.my_epoch()), (decided, 0));
        }
    }

    #[test]
    fn leader_hint_resolves_a_peer_leaders_client_endpoint() {
        // Self is ID1; the leader is the PEER ID2 -> the hint NAMES ID2's advertised CLIENT
        // endpoint (10.0.0.12:7002), the SAME host:port CLUSTER SHARDS/SLOTS report -- NOT the
        // cluster-bus port.
        let ctx = ctx_map_with_raft(Some(NODE_ID2));
        assert_eq!(
            resolve_leader_hint(&ctx),
            LeaderHint::Client("10.0.0.12:7002".to_owned())
        );
    }

    #[test]
    fn leader_hint_self_is_leader_when_this_node_leads() {
        // Self (ID1) is the recognized leader -> the leader-only op proceeds here (no redirect).
        let ctx = ctx_map_with_raft(Some(NODE_ID1));
        assert_eq!(resolve_leader_hint(&ctx), LeaderHint::SelfIsLeader);
    }

    #[test]
    fn leader_hint_no_leader_when_none_recognized() {
        // No leader recognized (an in-progress election) -> the distinct no-leader case.
        let ctx = ctx_map_with_raft(None);
        assert_eq!(resolve_leader_hint(&ctx), LeaderHint::NoLeader);
    }

    #[test]
    fn leader_hint_degrades_to_node_id_when_client_endpoint_unresolvable() {
        // The leader is a raft node NOT present in this node's committed slot map (e.g. a runtime
        // joiner whose table entry has not yet committed here) -> degrade to the beginning of the
        // leader's id rather than inventing an address.
        let unknown =
            ironcache_raft_net::node_id_from_announce("0a99999999999999999999999999999999999999");
        let ctx = ctx_map_with_raft(Some(unknown));
        assert_eq!(
            resolve_leader_hint(&ctx),
            LeaderHint::NodeId("0a99999999999999".to_owned())
        );
    }

    #[test]
    fn leader_hint_single_node_no_raft_is_self_leader() {
        // No raft handle (single-node / static mode): this node is its own leader, so a leader-only
        // op just succeeds (no hint). Byte-identical default path.
        let ctx = enabled(7000);
        assert_eq!(resolve_leader_hint(&ctx), LeaderHint::SelfIsLeader);
    }

    #[test]
    fn nodes_marks_the_raft_leader_with_the_leader_flag() {
        // The PEER ID0 is the leader -> its NODES line carries `master,leader`; self (ID1) stays
        // `myself,master` (it is not the leader); ID2 stays plain `master`.
        let ctx = ctx_map_with_raft(Some(NODE_ID0));
        let body = text_body(&run(&ctx, &[b"CLUSTER", b"NODES"]));
        let line0 = body
            .lines()
            .find(|l| l.starts_with(MAP_ID0))
            .expect("the ID0 line");
        assert!(line0.contains(" master,leader "), "got {line0}");
        let self_line = body
            .lines()
            .find(|l| l.starts_with(MAP_ID1))
            .expect("the self line");
        assert!(self_line.contains("myself,master"), "got {self_line}");
        assert!(
            !self_line.contains("leader"),
            "self is not leader: {self_line}"
        );
        let line2 = body
            .lines()
            .find(|l| l.starts_with(MAP_ID2))
            .expect("the ID2 line");
        assert!(line2.contains(" master - "), "got {line2}");
        assert!(!line2.contains("leader"), "ID2 is not leader: {line2}");
    }

    #[test]
    fn nodes_marks_self_as_leader_when_this_node_leads() {
        // Self (ID1) is the leader -> its line is `myself,master,leader`.
        let ctx = ctx_map_with_raft(Some(NODE_ID1));
        let body = text_body(&run(&ctx, &[b"CLUSTER", b"NODES"]));
        let self_line = body
            .lines()
            .find(|l| l.starts_with(MAP_ID1))
            .expect("the self line");
        assert!(
            self_line.contains("myself,master,leader"),
            "got {self_line}"
        );
    }

    #[test]
    fn nodes_is_byte_identical_without_a_raft_handle() {
        // No raft handle: the `,leader` flag is NEVER added (byte-identical to the pre-PROD-9 map
        // projection); no line carries `leader`.
        let ctx = ctx_with_map();
        let body = text_body(&run(&ctx, &[b"CLUSTER", b"NODES"]));
        assert!(
            !body.contains("leader"),
            "no leader flag without raft: {body:?}"
        );
    }

    #[test]
    fn info_says_fail_as_long_as_this_node_has_no_contact_with_the_majority() {
        let ctx = ctx_map_with_raft(Some(NODE_ID2));
        let raft = ctx.raft.as_ref().unwrap();
        for (is_cut_off, state) in [(false, "ok"), (true, "fail"), (false, "ok")] {
            raft.cut_off_for_test(is_cut_off);
            let body = text_body(&run(&ctx, &[b"CLUSTER", b"INFO"]));
            let line = format!("cluster_state:{state}\r\n");
            assert!(body.contains(&line), "{state}: {body}");
        }
    }

    #[test]
    fn info_reports_the_raft_leader_in_raft_mode() {
        // In raft mode CLUSTER INFO appends `cluster_raft_leader:<announce-id>` naming the leader
        // (ID2 here), so a client can DISCOVER the leader from INFO.
        let ctx = ctx_map_with_raft(Some(NODE_ID2));
        let body = text_body(&run(&ctx, &[b"CLUSTER", b"INFO"]));
        assert!(
            body.contains(&format!("cluster_raft_leader:{MAP_ID2}\r\n")),
            "got {body:?}"
        );
    }

    #[test]
    fn info_reports_none_when_no_leader_elected_in_raft_mode() {
        // Raft mode, no leader recognized -> `cluster_raft_leader:none`.
        let ctx = ctx_map_with_raft(None);
        let body = text_body(&run(&ctx, &[b"CLUSTER", b"INFO"]));
        assert!(
            body.ends_with("cluster_raft_leader:none\r\ncluster_raft_id:none\r\n"),
            "got {body:?}"
        );
    }

    #[test]
    fn info_is_byte_identical_without_a_raft_handle() {
        // No raft handle: the lines about it are NEVER added (byte-identical Redis-parity body).
        let ctx = ctx_with_map();
        let body = text_body(&run(&ctx, &[b"CLUSTER", b"INFO"]));
        assert!(
            !body.contains("cluster_raft_"),
            "no line about raft without raft: {body:?}"
        );
    }
}

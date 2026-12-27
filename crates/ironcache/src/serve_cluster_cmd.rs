// SPDX-License-Identifier: MIT OR Apache-2.0
//! Raft-mode CLUSTER command handling split out of `serve.rs` (#625, CONTROL_PLANE.md): the
//! `CLUSTER` mutator -> `ConfigCmd` proposal path (ADDSLOTS/DELSLOTS/SETSLOT/SET-CONFIG-EPOCH/
//! FAILOVER/REPLICATE/FLUSHSLOTS). MEET, FORGET and RECOVER are in `serve_members.rs`. The words are read by the
//! same functions as without Raft (`cmd_cluster`).

use super::serve_members::{forget, meet, recover};
use super::{ShardState, ascii_upper, encode_into};
use crate::coordinator::Inbox;
use crate::whole_keyspace::gather_node_keyspace;
use bytes::Bytes;
use ironcache_cluster::{SlotMap, SlotMutError};
use ironcache_protocol::ErrorReply;
use ironcache_raft::ConfigCmd;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::cmd_cluster::{
    parse_config_epoch, parse_slot_list, parse_slot_ranges, parse_slot_strict, setslot_error,
};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::subcommands::split;
use ironcache_server::{ConnState, LeaderHint, ProposeOutcome, RaftHandle, Request, Value};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

/// Handle a raft-mode `CLUSTER` MUTATOR by proposing the matching [`ConfigCmd`]
/// through the control plane (HA-4c). Returns `Some(close)` (always `Some(false)`) when the
/// subcommand WAS a mutator (a reply has been written to `out`), or `None` for a non-mutator
/// subcommand (the caller falls through to the unchanged home dispatch, which reads the committed
/// `ctx.cluster` map for the introspection projections).
///
/// The caller has already established `cluster_mode == Raft` and `ctx.raft.is_some()`. The
/// mutator -> ConfigCmd mapping (CONTROL_PLANE.md / the HA-3e `ConfigCmd` taxonomy):
///   * `ADDSLOTS` / `ADDSLOTSRANGE`  -> `AddSlots { node: self_id, slots }`
///   * `SETSLOT <slot> NODE <id>`    -> `SetSlotOwner { slot, node: id }`
///   * `MEET <ip> <port> [bus]`      -> `AddNode { id, host, port }`, and the node becomes a member
///   * `FORGET <id>`                 -> `RemoveNode { id }`, and the node is no member any more
///   * `RECOVER`                     -> no `ConfigCmd`: this node is the only member from now on
///   * `SET-CONFIG-EPOCH <epoch>`    -> `SetConfigEpoch(epoch)`
///   * `DELSLOTS` / `DELSLOTSRANGE`  -> `UnassignSlots { slots }` (the parsed / range-expanded list)
///   * `FLUSHSLOTS`                  -> `UnassignSlots { slots }` (every slot THIS node owns in the
///     committed map; Redis FLUSHSLOTS clears the node's own slots)
///   * `REPLICATE`                   -> `SetPrimary { node, primary }`
///   * `FAILOVER [FORCE]`            -> `FailOver { from: the primary, to: self_id }`
///
/// Once this node has applied it -> `+OK`; when no leader can be reached -> `-CLUSTERDOWN ...` (the client
/// tries again). The slot/argument validation mirrors the Redis error shapes the static
/// `cmd_cluster` mutators use for the common cases. `commands_processed` is bumped exactly once
/// (matching every other route), regardless of outcome.
pub(crate) async fn try_raft_cluster_mutator(
    ctx: &ServerContext,
    conn: &ConnState,
    inbox: &Inbox,
    home: ShardId,
    state_rc: &Rc<RefCell<ShardState>>,
    request: &Request,
    out: &mut Vec<u8>,
) -> Option<bool> {
    let raft = ctx
        .raft
        .as_ref()
        .expect("caller checked ctx.raft.is_some() before dispatching a raft mutator");
    let (sub, args) = split(request);
    let done = match (sub.as_slice(), args) {
        (b"MEET", [host, port]) => meet(ctx, raft, host, port, None).await,
        (b"MEET", [host, port, bus_port]) => meet(ctx, raft, host, port, Some(bus_port)).await,
        (b"FORGET", [id]) => forget(ctx, raft, id).await,
        (b"RECOVER", []) => recover(raft).await,
        (sub, args) => match build(ctx, inbox, home, sub, args).await? {
            Ok(cmds) => commit(ctx, raft, introducing_this_node(ctx, cmds)).await,
            // A validation error (bad slot / node id): nothing is proposed.
            Err(why) => Err(why),
        },
    };
    // Count the command once (matching the home / remote / fan-out paths).
    state_rc.borrow_mut().counters.on_command();
    let reply = done.map_or_else(Value::error, |()| Value::ok());
    encode_into(out, &reply, conn.proto);
    // The connection stays open in every case (mirrors the static CLUSTER path).
    Some(false)
}

/// The sequence of commands to commit for a subcommand that changes something, or why it can't be done. `None`: it does
/// not change anything.
async fn build(
    ctx: &ServerContext,
    inbox: &Inbox,
    home: ShardId,
    sub: &[u8],
    args: &[Bytes],
) -> Option<Result<Vec<ConfigCmd>, ErrorReply>> {
    Some(match (sub, args) {
        (b"ADDSLOTS", slots) => parse_slot_list(slots).map(|slots| build_self_assign(ctx, slots)),
        (b"ADDSLOTSRANGE", ranges) => parse_slot_ranges(ranges, "cluster|addslotsrange")
            .map(|slots| build_self_assign(ctx, slots)),
        (b"SETSLOT", [slot, action, node @ ..]) => {
            build_setslot(ctx, slot, action, node).map(|c| vec![c])
        }
        (b"SET-CONFIG-EPOCH", [epoch]) => {
            parse_config_epoch(epoch).map(|epoch| vec![ConfigCmd::SetConfigEpoch(epoch)])
        }
        (b"REPLICATE", [primary]) => build_replicate(ctx, inbox, home, primary).await,
        (b"REPLICATE", [node, slots @ ..]) => build_replicate_for(ctx, node, slots),
        (b"FAILOVER", how) => build_failover(ctx, how).await,
        // DELSLOTS / DELSLOTSRANGE UN-assign the parsed / range-expanded slots (the inverse of
        // ADDSLOTS / ADDSLOTSRANGE; the SAME slot-parse helpers). FLUSHSLOTS UN-assigns every slot
        // THIS node owns in the committed map. Each commits an `UnassignSlots` ConfigCmd, so the
        // slots become owned by nobody on every node (cluster_slots_assigned drops by that many).
        (b"DELSLOTS", slots) => parse_slot_list(slots).map(build_unassign),
        (b"DELSLOTSRANGE", ranges) => {
            parse_slot_ranges(ranges, "cluster|delslotsrange").map(build_unassign)
        }
        (b"FLUSHSLOTS", []) => Ok(build_flushslots(ctx)),
        // #371: `CLUSTER REBALANCE APPLY` ARMS the planned slot migrations (a committed
        // MIGRATING + IMPORTING per move, driving HA-6's auto-copy); the DRYRUN / default form is a
        // read-only plan handled by the home dispatch.
        (b"REBALANCE", [mode]) if ascii_upper(mode) == b"APPLY" => build_rebalance_apply(ctx),
        // Any other subcommand (the introspection set, BUMPEPOCH, HELP, ...) is NOT a
        // mutator: fall through to the unchanged home dispatch.
        _ => return None,
    })
}

/// Commits these commands one after the other, and waits until this node has applied the last one.
///
/// The FIRST that can not be committed ends it with `-CLUSTERDOWN`. The ones before it stay, and do no harm: the client
/// sends the whole command again, and they have no effect twice.
pub(super) async fn commit(
    ctx: &ServerContext,
    raft: &RaftHandle,
    cmds: Vec<ConfigCmd>,
) -> Result<(), ErrorReply> {
    let mut last = None;
    for cmd in cmds {
        let index = index_of(ctx, raft.propose(cmd.clone()).await)?;
        last = Some((index, cmd));
    }
    match last {
        Some((index, cmd)) => applied_here(ctx, raft, index, &cmd).await,
        None => Ok(()),
    }
}

/// The index of the entry with a change that somebody has proposed, or the reply if it has not been made.
pub(super) fn index_of(ctx: &ServerContext, outcome: ProposeOutcome) -> Result<u64, ErrorReply> {
    match outcome {
        ProposeOutcome::Committed(index) => Ok(index),
        ProposeOutcome::TooFew => Err(ErrorReply::err(
            "Can't forget this node: without it, too few of the nodes with a vote are up to decide anything",
        )),
        // Commands do not propose anything for which it can be too early, except the changes of the members, and there
        // it has been tried again.
        ProposeOutcome::NotLeader | ProposeOutcome::TooEarly(_) => Err(no_leader(ctx)),
    }
}

/// The reply when a change could not be committed: no leader is recognized, or a forward to it timed out (with
/// HA-9 forwarding a follower normally COMMITS transparently).
///
/// PROD-9: it names the leader's ADVERTISED CLIENT endpoint (the SAME host:port `CLUSTER SHARDS` reports,
/// dial-able by an operator), not the cluster-bus port, which is not a client target.
fn no_leader(ctx: &ServerContext) -> ErrorReply {
    ErrorReply::clusterdown(match ironcache_server::resolve_leader_hint(ctx) {
        // SelfIsLeader is unreachable here (a self-leader commits rather than redirecting), but fold it
        // into the no-leader retry text rather than panicking on an impossible state.
        LeaderHint::SelfIsLeader | LeaderHint::NoLeader => {
            "NOTLEADER no leader is currently elected; retry the CLUSTER write once a leader is elected"
                .to_owned()
        }
        LeaderHint::Client(addr) => {
            format!("NOTLEADER the current raft leader is {addr}; reissue the CLUSTER write there")
        }
        LeaderHint::NodeId(id) => format!(
            "NOTLEADER this node is not the raft leader; the leader is raft node {id} (its client address is not yet known here); retry the CLUSTER write against the leader"
        ),
    })
}

/// How long the reply to a change waits for this node's own copy of the map.
const OWN_COPY: Duration = Duration::from_secs(2);

/// Waits until this node has applied the entry `index`, so that whoever asks it after the reply finds the change. Returns
/// whether it has: if that takes too long, the change has been made all the same.
pub(super) async fn has_own_copy(raft: &RaftHandle, index: u64) -> bool {
    tokio::time::timeout(OWN_COPY, raft.applied(index)).await == Ok(true)
}

/// Waits until this node has applied the entry `index`, `cmd`, and looks whether that had an effect. If not, the map says
/// why, or somebody else has changed the cluster at the same time.
async fn applied_here(
    ctx: &ServerContext,
    raft: &RaftHandle,
    index: u64,
    cmd: &ConfigCmd,
) -> Result<(), ErrorReply> {
    let is_applied = has_own_copy(raft, index).await;
    let map = slot_map(ctx)?;
    let has_worked = match cmd {
        ConfigCmd::SetPrimary { node, primary } => {
            map.primary_of(node).as_deref() == Some(primary.as_str())
        }
        ConfigCmd::FailOver { to, .. } => map.primary_of(to).is_none(),
        // Only for this node ([`build_self_assign`]).
        ConfigCmd::AddSlots { slots, .. } => slots.iter().all(|&slot| map.owns(slot)),
        ConfigCmd::SetSlotOwner { slot, node } => {
            map.owner_id(*slot).as_deref() == Some(node.as_str())
        }
        _ => true,
    };
    if has_worked {
        return Ok(());
    }
    if !is_applied {
        return Err(ErrorReply::clusterdown(
            "The nodes have agreed on this command, but this one has not heard yet what has come of it. Look at CLUSTER NODES",
        ));
    }
    let why = match cmd {
        ConfigCmd::AddSlots { node, slots } => map.may_add_slots_to(node, slots).err(),
        _ => None,
    };
    Err(why.map_or_else(just_changed, |why| refused(&why)))
}

/// The reply when somebody else was faster.
pub(crate) fn just_changed() -> ErrorReply {
    ErrorReply::err(
        "Nothing was done, because the cluster has just changed. Look at CLUSTER NODES and try again",
    )
}

/// The map of the cluster. A node in raft mode always has it.
pub(super) fn slot_map(ctx: &ServerContext) -> Result<&SlotMap, ErrorReply> {
    ctx.cluster
        .as_deref()
        .ok_or_else(ErrorReply::cluster_disabled)
}

/// `-ERR` with the text that Redis has for it.
pub(super) fn refused(why: &SlotMutError) -> ErrorReply {
    ErrorReply::err(why.to_string())
}

/// `cmds`, and before them `AddNode` for this node, if one of them names it: a node starts with a map that
/// has nobody but itself, and unless somebody has introduced it, it is the only one that knows it. The others
/// would do nothing for a command with an id that they do not know. Nothing happens if they know it.
fn introducing_this_node(ctx: &ServerContext, mut cmds: Vec<ConfigCmd>) -> Vec<ConfigCmd> {
    let (id, host, port) = self_node_endpoint(ctx);
    let names_it = |cmd: &ConfigCmd| match cmd {
        ConfigCmd::AddSlots { node, .. } | ConfigCmd::SetSlotOwner { node, .. } => *node == id,
        ConfigCmd::SetSlotMigrating { dest, .. } => *dest == id,
        ConfigCmd::SetSlotImporting { src, dest, .. } => *src == id || *dest == id,
        ConfigCmd::SetPrimary { node, primary } => *node == id || *primary == id,
        _ => false,
    };
    if cmds.iter().any(names_it) {
        cmds.insert(0, ConfigCmd::AddNode { id, host, port });
    }
    cmds
}

/// `CLUSTER ADDSLOTS` / `ADDSLOTSRANGE`: the slots belong to this node from now on, if nobody has them. Those that it
/// has already do no harm, unlike in Redis: the client may have sent the command twice, because the answer to the first
/// one was uncertain.
///
/// Whether nobody has them is only certain when the nodes apply the command ([`applied_here`]): somebody may have given them
/// away at another node a moment ago, and this one has not heard of that yet.
fn build_self_assign(ctx: &ServerContext, slots: Vec<u16>) -> Vec<ConfigCmd> {
    let node = self_node_endpoint(ctx).0;
    vec![ConfigCmd::AddSlots { node, slots }]
}

/// `CLUSTER REPLICATE <primary>`, as in Redis: THIS node becomes a replica of `primary`. It has to be empty,
/// unless it is a replica already: then it only changes its primary, and what it has of the old one goes.
async fn build_replicate(
    ctx: &ServerContext,
    inbox: &Inbox,
    home: ShardId,
    primary: &[u8],
) -> Result<Vec<ConfigCmd>, ErrorReply> {
    let map = slot_map(ctx)?;
    let primary = String::from_utf8_lossy(primary).into_owned();
    let node = self_node_endpoint(ctx).0;
    map.may_replicate(&node, &primary)
        .map_err(|why| refused(&why))?;
    match map.primary_of(&node) {
        Some(already) if *already == *primary => return Ok(Vec::new()),
        Some(_) => {}
        None => {
            let databases = ctx.databases;
            let keyspace = gather_node_keyspace(inbox, ctx, databases, 0, home.index).await;
            if keyspace.iter().any(|db| db.keys > 0) {
                return Err(refused(&SlotMutError::ReplicaNotEmpty));
            }
        }
    }
    Ok(vec![ConfigCmd::SetPrimary { node, primary }])
}

/// `CLUSTER REPLICATE <node> <slot> [<slot> ...]`, which Redis does not have: `node` becomes a replica of the
/// node that owns these slots, and any node may be asked. It is no more than another way to name the primary: a
/// replica has a copy of everything that its primary has, and nothing else.
fn build_replicate_for(
    ctx: &ServerContext,
    node: &[u8],
    slots: &[Bytes],
) -> Result<Vec<ConfigCmd>, ErrorReply> {
    let slots = parse_slot_list(slots)?;
    let map = slot_map(ctx)?;
    let node = String::from_utf8_lossy(node).into_owned();
    let mut owners = slots.iter().map(|&slot| map.owner_id(slot));
    let Some(primary) = owners.next().flatten() else {
        return Err(ErrorReply::err("These slots belong to no node"));
    };
    if owners.any(|owner| owner.as_ref() != Some(&primary)) {
        return Err(ErrorReply::err(
            "These slots do not belong to one node, and a replica copies all that one node has",
        ));
    }
    map.may_replicate(&node, &primary)
        .map_err(|why| refused(&why))?;
    let primary = String::from(primary);
    Ok(vec![ConfigCmd::SetPrimary { node, primary }])
}

/// `CLUSTER FAILOVER [FORCE]` (#371): THIS node, a replica, takes the place of its primary, if the nodes agree on that.
///
/// The primary itself sees to it that nothing is lost ([`crate::replication::take_over`]). When this is over, it has
/// happened, and there is nothing left to commit. That only works if this node has everything up to a moment ago
/// (ADR-0026). If the primary is gone, somebody else has to decide whether what the replica has is good enough. So the
/// error says how much that is, and with `FORCE` the replica goes on with it, without the primary.
///
/// In Redis, `TAKEOVER` does not even ask the others. Here nothing happens without a majority of them.
pub(crate) async fn build_failover(
    ctx: &ServerContext,
    how: &[Bytes],
) -> Result<Vec<ConfigCmd>, ErrorReply> {
    let (by_force, without_the_others) = match how {
        [] => (false, false),
        [word] => match ascii_upper(word).as_slice() {
            b"FORCE" => (true, false),
            b"TAKEOVER" => (true, true),
            _ => return Err(ErrorReply::syntax_error()),
        },
        _ => return Err(ErrorReply::syntax_error()),
    };
    let map = slot_map(ctx)?;
    let role = map.role();
    let Some(primary) = &role.primary else {
        return Err(ErrorReply::err(
            "You should send CLUSTER FAILOVER to a replica",
        ));
    };
    if without_the_others {
        return Err(ErrorReply::err(
            "CLUSTER FAILOVER TAKEOVER is not supported, because most of the nodes with a vote have to agree. FORCE \
             only does without the primary. If too few of the nodes are left, CLUSTER RECOVER has to come first",
        ));
    }
    let run = map.run_of(&primary.id);
    if !crate::replication::is_current(ctx, role.number) {
        let has = crate::replication::what_it_has(ctx, role.number);
        if !by_force {
            return Err(ErrorReply::err(format!(
                "CLUSTER FAILOVER refused: this replica is not in sync: {has}. If the primary is gone for good, \
                 CLUSTER FAILOVER FORCE goes on with that, and everything else is lost"
            )));
        }
        tracing::warn!(
            primary = %primary.id,
            has,
            "ironcache: somebody wants this replica to take the place of its primary, whatever it lacks (CLUSTER \
             FAILOVER FORCE)"
        );
    }
    if !by_force {
        crate::replication::take_over(ctx, &role).await?;
        return Ok(Vec::new());
    }
    Ok(vec![ConfigCmd::FailOver {
        from: primary.id.clone().into(),
        to: self_node_endpoint(ctx).0,
        run,
        on_its_own: None,
    }])
}

/// Build the `UnassignSlots { slots }` ConfigCmd for raft-mode `CLUSTER DELSLOTS` / `DELSLOTSRANGE`
/// (the inverse of [`build_self_assign`]). UN-assign needs no
/// `AddNode` prefix (it references no node) and clears the slots on EVERY node (the committed map is
/// shared), so a single `UnassignSlots` entry is the whole proposal.
fn build_unassign(slots: Vec<u16>) -> Vec<ConfigCmd> {
    vec![ConfigCmd::UnassignSlots { slots }]
}

/// Build the `UnassignSlots { slots }` ConfigCmd for raft-mode `CLUSTER FLUSHSLOTS` (Redis clears
/// the node's OWN slots). The slot set is every slot THIS
/// node currently owns in the committed map (read via `owns()`), so the proposal UN-assigns exactly
/// the running node's slots; an empty set (the node owns nothing) is a valid, degenerate batch.
///
/// DOCUMENTED DIVERGENCE (same as the static `cluster_flushslots`): Redis errors `DB must be empty
/// to perform CLUSTER FLUSHSLOTS.` when the keyspace is non-empty; this one proposes
/// unconditionally.
pub(crate) fn build_flushslots(ctx: &ServerContext) -> Vec<ConfigCmd> {
    // The committed map is always installed as ctx.cluster in raft-mode (the caller established
    // cluster_mode == Raft); collect the slots this node owns. If, defensively, no map is present,
    // there are no owned slots to clear, so the batch is empty (a harmless no-op proposal).
    build_unassign(match ctx.cluster.as_deref() {
        Some(map) => (0..ironcache_protocol::CLUSTER_SLOTS)
            .filter(|&s| map.owns(s))
            .collect(),
        None => Vec::new(),
    })
}

/// Build the SETSLOT ConfigCmd for raft-mode `CLUSTER SETSLOT` (HA-4c + HA-6). Four forms:
/// - `<slot> NODE <id>`      -> [`ConfigCmd::SetSlotOwner`]   (the committed FLIP, HA-4c).
/// - `<slot> MIGRATING <id>` -> [`ConfigCmd::SetSlotMigrating`] (source-side handshake, HA-6).
/// - `<slot> IMPORTING <id>` -> [`ConfigCmd::SetSlotImporting`] (destination-side handshake, HA-6).
/// - `<slot> STABLE`         -> [`ConfigCmd::SetSlotStable`]    (clear/abort, HA-6).
///
/// NODE/MIGRATING/IMPORTING take the id of a known node, which must not be a replica; STABLE takes none.
///
/// HA-6 (Finding 2): the `IMPORTING <src>` proposal carries an explicit `dest` so apply tags
/// IMPORTING on EXACTLY the destination node (via `SlotMap::is_self`), never on a bystander
/// non-owner. The wire command stays `SETSLOT <slot> IMPORTING <src>`, as in Redis, where it is sent
/// to the destination. Here the SOURCE may get it too: it knows the destination from the MIGRATING
/// step (`migration_peer_id`). Any other node takes itself for the destination.
fn build_setslot(
    ctx: &ServerContext,
    slot: &[u8],
    action: &[u8],
    node: &[Bytes],
) -> Result<ConfigCmd, ErrorReply> {
    let slot = parse_slot_strict(slot)?;
    let master = |node: &Bytes| {
        let map = slot_map(ctx)?;
        let node = String::from_utf8_lossy(node).into_owned();
        if map.find_node(|known| known == node).is_none() {
            return Err(refused(&SlotMutError::UnknownNode(node)));
        }
        match map.primary_of(&node) {
            None => Ok(node),
            Some(_) => Err(ErrorReply::err("Target node is not a master")),
        }
    };
    match (ascii_upper(action).as_slice(), node) {
        (b"NODE", [node]) => Ok(ConfigCmd::SetSlotOwner {
            slot,
            node: master(node)?,
        }),
        (b"MIGRATING", [dest]) => Ok(ConfigCmd::SetSlotMigrating {
            slot,
            dest: master(dest)?,
        }),
        (b"IMPORTING", [src]) => {
            // The node that this slot is MIGRATING toward, which only its source knows, else this one.
            let dest = ctx
                .cluster
                .as_deref()
                .and_then(|m| m.migration_peer_id(slot))
                .unwrap_or_else(|| self_node_endpoint(ctx).0);
            Ok(ConfigCmd::SetSlotImporting {
                slot,
                src: master(src)?,
                dest,
            })
        }
        (b"STABLE", []) => Ok(ConfigCmd::SetSlotStable { slot }),
        _ => Err(setslot_error()),
    }
}

/// The MAX slot moves one `CLUSTER REBALANCE APPLY` ARMS per call. The command proposes + awaits each
/// `ConfigCmd` synchronously, so this bounds the command's latency; a large rebalance is armed over
/// several calls (re-running arms the next batch of not-yet-migrating moves). `* 2` because each move
/// is a MIGRATING + an IMPORTING proposal.
const MAX_REBALANCE_APPLY_MOVES: usize = 128;

/// Build the committed `ConfigCmd` batch for `CLUSTER REBALANCE APPLY` (#371, REBALANCE_APPLY.md).
///
/// For each planned move ([`SlotMap::rebalance_moves`]) whose slot is NOT already migrating (up to the
/// per-call cap), it tags the SOURCE `MIGRATING <dest>` and the DESTINATION `IMPORTING <src>` -- which
/// ARMS HA-6's `run_import_control` to auto-copy the slot's keys + tail to the destination. It does
/// NOT propose the ownership FLIP (`SETSLOT NODE`): the operator finalizes each slot with
/// `CLUSTER SETSLOT <slot> NODE <dest>` once `CLUSTER COUNTKEYSINSLOT` shows the destination caught up
/// (a background auto-flip controller is a tracked follow-up). Leaving the flip out is the SAFE choice
/// -- APPLY never races a last-moment source write against the flip.
///
/// Idempotent + resumable: every `SetSlot*` apply is idempotent, and re-running APPLY skips slots
/// already migrating and arms the NEXT batch, so a big rebalance is driven over repeated calls (the
/// operator flips caught-up slots in between, which lets `rebalance_moves` recompute). An empty batch
/// (already balanced, or every move already in flight) commits nothing and replies `+OK`.
fn build_rebalance_apply(ctx: &ServerContext) -> Result<Vec<ConfigCmd>, ErrorReply> {
    Ok(rebalance_apply_cmds(
        slot_map(ctx)?,
        MAX_REBALANCE_APPLY_MOVES,
    ))
}

/// The PURE core of [`build_rebalance_apply`] (#371): the `MIGRATING` + `IMPORTING` `ConfigCmd`s for
/// up to `max_moves` of `map`'s planned moves whose slot is not already migrating. Pure over the slot
/// map, so the batch is unit-tested without a raft quorum. Deterministic (it walks
/// [`SlotMap::rebalance_moves`]'s deterministic order).
pub(crate) fn rebalance_apply_cmds(
    map: &ironcache_cluster::SlotMap,
    max_moves: usize,
) -> Vec<ConfigCmd> {
    let mut cmds = Vec::new();
    for mv in map.rebalance_moves() {
        if cmds.len() >= max_moves * 2 {
            break;
        }
        // Skip slots already migrating (armed by a prior APPLY): re-running arms the NEXT batch.
        if map.migration_state(mv.slot) != ironcache_cluster::MigrationState::None {
            continue;
        }
        cmds.push(ConfigCmd::SetSlotMigrating {
            slot: mv.slot,
            dest: mv.dst_node_id.clone(),
        });
        cmds.push(ConfigCmd::SetSlotImporting {
            slot: mv.slot,
            src: mv.src_node_id,
            dest: mv.dst_node_id,
        });
    }
    cmds
}

/// THIS node's committed identity `(id, host, port)` for a self-`AddNode` / `AddSlots`,
/// read from the shared map's self entry (the advertised endpoint a MOVED redirect points at).
/// Falls back to the boot node id + bind/port if the map is somehow absent (unreachable in
/// raft-mode, which always installs the shared map as `ctx.cluster`).
fn self_node_endpoint(ctx: &ServerContext) -> (String, String, u16) {
    match ctx.cluster.as_deref() {
        Some(m) => {
            let me = m.me();
            (me.id.to_string(), me.host.to_string(), me.port)
        }
        None => (
            ctx.info.cluster_node_id.to_owned(),
            ctx.boot.bind.to_string(),
            ctx.info.tcp_port,
        ),
    }
}

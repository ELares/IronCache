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
use ironcache_raft::{ConfigCmd, SlotMove};
use ironcache_raft_net::Outcome;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::cmd_cluster::{
    parse_config_epoch, parse_slot_list, parse_slot_moves, parse_slot_ranges, parse_slot_strict,
    setslot_error,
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
///   * `SETSLOT <slot> NODE <id>`    -> `AddSlots { node: id, slots }` if nobody has the slot. Otherwise
///     `MoveSlots` to that node, and the reply comes when it has arrived
///   * `SETSLOT <slot> MIGRATING <id>` / `IMPORTING <id>` -> `MoveSlots`
///   * `SETSLOT <slot> STABLE`       -> `KeepSlots { slots }`. If the slot has arrived a moment before that, the reply says so
///   * `MIGRATESLOTS`                -> one `MoveSlots` for all of them, whichever nodes get some
///   * `CANCELSLOTMIGRATIONS`        -> the same for all that are about to leave this node
///   * `REBALANCE APPLY`             -> one `MoveSlots` for all that have to move
///   * `MEET <ip> <port> [bus]`      -> `AddNode { id, host, port }`, and the node becomes a member. If the cluster
///     knows it at another address, `SetAddress`
///   * `FORGET <id>`                 -> `RemoveNode { id }`, and the node is no member any more
///   * `RECOVER`                     -> no `ConfigCmd`: this node is the only member from now on
///   * `SET-CONFIG-EPOCH <epoch>`    -> `SetConfigEpoch(epoch)`
///   * `DELSLOTS` / `DELSLOTSRANGE`  -> `UnassignSlots { slots }` (the parsed / range-expanded list)
///   * `FLUSHSLOTS`                  -> `ReleaseSlots { node: self_id, slots }` with every slot that this node has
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
    if !is_cluster_change(request) {
        return None;
    }
    let (sub, args) = split(request);
    let done = match (sub.as_slice(), args) {
        (b"MEET", [host, port]) => meet(ctx, raft, host, port, None).await,
        (b"MEET", [host, port, bus_port]) => meet(ctx, raft, host, port, Some(bus_port)).await,
        (b"FORGET", [id]) => forget(ctx, raft, id).await,
        (b"RECOVER", []) => recover(raft).await,
        (b"SETSLOT", [slot, action, node]) if ascii_upper(action) == b"NODE" => {
            bring_slot(ctx, raft, slot, node).await
        }
        (b"SETSLOT", [slot, action]) if ascii_upper(action) == b"STABLE" => {
            keep_slot(ctx, raft, slot).await
        }
        (b"CANCELSLOTMIGRATIONS", []) => keep_all(ctx, raft).await,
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

/// Whether this `CLUSTER` command changes the cluster, if its nodes decide together. Then it waits until they have, and some of
/// them wait for longer.
pub(crate) fn is_cluster_change(request: &Request) -> bool {
    let (sub, args) = split(request);
    match sub.as_slice() {
        b"MEET"
        | b"FORGET"
        | b"RECOVER"
        | b"ADDSLOTS"
        | b"ADDSLOTSRANGE"
        | b"DELSLOTS"
        | b"DELSLOTSRANGE"
        | b"FLUSHSLOTS"
        | b"SETSLOT"
        | b"SET-CONFIG-EPOCH"
        | b"MIGRATESLOTS"
        | b"CANCELSLOTMIGRATIONS"
        | b"REPLICATE"
        | b"FAILOVER" => true,
        // Otherwise it only shows what it would do.
        b"REBALANCE" => args
            .first()
            .is_some_and(|mode| ascii_upper(mode) == b"APPLY"),
        _ => false,
    }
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
        // Whoever has them.
        (b"DELSLOTS", slots) => parse_slot_list(slots).map(build_unassign),
        (b"DELSLOTSRANGE", ranges) => {
            parse_slot_ranges(ranges, "cluster|delslotsrange").map(build_unassign)
        }
        // Only those of this node.
        (b"FLUSHSLOTS", []) => build_flushslots(ctx),
        (b"MIGRATESLOTS", moves) => parse_slot_moves(moves).map(build_migrate),
        // The DRYRUN / default form only shows the plan, which the home dispatch does.
        (b"REBALANCE", [mode]) if ascii_upper(mode) == b"APPLY" => build_rebalance_apply(ctx),
        // Any other subcommand (the introspection set, BUMPEPOCH, HELP, ...) is NOT a
        // mutator: fall through to the unchanged home dispatch.
        _ => return None,
    })
}

/// Commits these commands one after the other, and says what has come of them.
///
/// The first one that can not be committed, or has no effect, ends it. The ones before it stay, and do no harm: the client
/// sends the whole command again, and they have no effect twice.
pub(super) async fn commit(
    ctx: &ServerContext,
    raft: &RaftHandle,
    cmds: Vec<ConfigCmd>,
) -> Result<(), ErrorReply> {
    for cmd in cmds {
        let outcome = decide(ctx, raft, cmd).await?;
        outcome.map_err(|why| refused(&why))?;
    }
    Ok(())
}

/// Commits `cmd`, and returns what has come of it, once this node has applied it. So whoever asks this node after the reply
/// finds the change.
///
/// If it was not possible (any more), nothing has happened, on no node. What this one knew when it was asked does not matter: that
/// may have been a moment old.
pub(super) async fn decide(
    ctx: &ServerContext,
    raft: &RaftHandle,
    cmd: ConfigCmd,
) -> Result<Outcome, ErrorReply> {
    let index = index_of(ctx, raft.propose(cmd).await)?;
    let outcome = tokio::time::timeout(OWN_COPY, raft.outcome_of(index)).await;
    outcome.ok().flatten().ok_or_else(|| {
        ErrorReply::clusterdown(
            "The nodes have agreed on this command, but this one has not heard yet what has come of it. Look at CLUSTER NODES",
        )
    })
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

/// Whether the node `node` has `slot`.
fn has_slot(map: &SlotMap, node: &str, slot: u16) -> bool {
    let owner = map.owner_id(slot);
    owner.is_some_and(|owner| map.names_of(node).contains(&owner))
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
        ConfigCmd::AddSlots { node, .. } => *node == id,
        ConfigCmd::MoveSlots { moves } => moves.iter().any(|its| its.to == id),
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
/// Whether nobody has them is only certain when the nodes apply the command ([`decide`]): somebody may have given them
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
    match map.primary_of(&node) {
        Some(already) if *already == *primary => return Ok(Vec::new()),
        Some(_) => {}
        None => {
            let databases = ctx.databases;
            let keyspace = gather_node_keyspace(inbox, ctx, databases, 0, home.index).await;
            if keyspace.iter().any(|db| db.keys > 0) {
                // In Redis, this is the last thing that it looks at.
                let other = map.may_replicate(&node, &primary).err();
                return Err(refused(&other.unwrap_or(SlotMutError::ReplicaNotEmpty)));
            }
        }
    }
    // Everything else is only certain when the nodes apply it.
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

/// `CLUSTER DELSLOTS` / `DELSLOTSRANGE`: nobody has these slots any more, whichever node had them.
fn build_unassign(slots: Vec<u16>) -> Vec<ConfigCmd> {
    vec![ConfigCmd::UnassignSlots { slots }]
}

/// `CLUSTER FLUSHSLOTS`: this node gives up all slots that it has. If one of them has gone to another node by the time the nodes
/// apply this, it stays there.
///
/// In Redis, the node must be empty. Here it may have keys: they stay there, but clients can't reach them any more.
pub(crate) fn build_flushslots(ctx: &ServerContext) -> Result<Vec<ConfigCmd>, ErrorReply> {
    let map = slot_map(ctx)?;
    let slots = (0..ironcache_protocol::CLUSTER_SLOTS).filter(|&slot| map.owns(slot));
    Ok(vec![ConfigCmd::ReleaseSlots {
        node: self_node_endpoint(ctx).0,
        slots: slots.collect(),
    }])
}

/// `CLUSTER SETSLOT <slot> ...`:
/// - `MIGRATING <dest>`: the slot is about to move to that node, from the one that has it.
/// - `IMPORTING <src>`: it is about to move from that node to this one. If it is known already where it goes, it goes on
///   doing that.
/// - `STABLE`: see [`keep_slot`].
/// - `NODE <id>`: see [`bring_slot`].
///
/// In Redis, the first two are notes of one node each, and somebody has to tell both nodes. Here all nodes hear of
/// everything. So one of the two is enough, and the other one does no harm. Whether a slot can move is only certain when
/// the nodes apply the command ([`decide`]): what this one knows may be a moment old.
fn build_setslot(
    ctx: &ServerContext,
    slot: &[u8],
    action: &[u8],
    node: &[Bytes],
) -> Result<ConfigCmd, ErrorReply> {
    let slot = parse_slot_strict(slot)?;
    let id = |node: &Bytes| String::from_utf8_lossy(node).into_owned();
    let map = slot_map(ctx)?;
    match (ascii_upper(action).as_slice(), node) {
        (b"MIGRATING", [dest]) => Ok(move_slot(slot, None, id(dest))),
        (b"IMPORTING", [src]) => {
            let to = match map.destination_of(slot) {
                Some(to) => to.into(),
                None if map.owns(slot) => {
                    let why = format!("I'm already the owner of hash slot {slot}");
                    return Err(ErrorReply::err(why));
                }
                None => self_node_endpoint(ctx).0,
            };
            Ok(move_slot(slot, Some(id(src)), to))
        }
        _ => Err(setslot_error()),
    }
}

/// The order that a single slot is about to move.
fn move_slot(slot: u16, from: Option<String>, to: String) -> ConfigCmd {
    let slots = vec![slot];
    ConfigCmd::MoveSlots {
        moves: vec![SlotMove { slots, from, to }],
    }
}

/// The reply to `CLUSTER SETSLOT <slot> NODE <id>` waits for so long until the slot has arrived.
const ARRIVAL: Duration = Duration::from_secs(10);

/// `CLUSTER SETSLOT <slot> NODE <id>`: the slot belongs to that node when this is over.
///
/// In Redis, that is an order to change a note, and whoever gives it has moved the keys before. Here the keys move with the
/// slot. So if another node has it, it moves from there as after `MIGRATING`, and this only waits for it. If it takes too
/// long, it goes on all the same. Nothing happens if that node has the slot already.
async fn bring_slot(
    ctx: &ServerContext,
    raft: &RaftHandle,
    slot: &[u8],
    node: &[u8],
) -> Result<(), ErrorReply> {
    let slot = parse_slot_strict(slot)?;
    let node = String::from_utf8_lossy(node).into_owned();
    let map = slot_map(ctx)?;
    let command = if map.owner_id(slot).is_none() {
        let (node, slots) = (node.clone(), vec![slot]);
        ConfigCmd::AddSlots { node, slots }
    } else {
        move_slot(slot, None, node.clone())
    };
    commit(ctx, raft, introducing_this_node(ctx, vec![command])).await?;
    let has_arrived = async {
        while !has_slot(map, &node, slot) {
            if !map.are_going_to(&node, &[slot]) {
                // Somebody has called it off, or wants it to go somewhere else, or that node has been replaced.
                return Err(ErrorReply::clusterdown(format!(
                    "Hash slot {slot} is not on its way to node {node} any more, because the cluster has just changed. Look \
                     at CLUSTER NODES"
                )));
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    };
    tokio::time::timeout(ARRIVAL, has_arrived).await.unwrap_or_else(|_| {
        Err(ErrorReply::clusterdown(format!(
            "Hash slot {slot} is still on its way to node {node}, and this goes on without the command. Look at CLUSTER \
             NODES, and at the logs of both nodes"
        )))
    })
}

/// `CLUSTER MIGRATESLOTS`: these slots are about to move to these nodes, each of them as after `SETSLOT <slot> MIGRATING`. Those
/// that are there already stay there. In Valkey 9, only the node that has the slots can do that. Here any node can, and they
/// may belong to several ones.
fn build_migrate(moves: Vec<(Vec<u16>, String)>) -> Vec<ConfigCmd> {
    let moves = moves.into_iter();
    let moves = moves.map(|(slots, to)| SlotMove {
        slots,
        from: None,
        to,
    });
    vec![ConfigCmd::MoveSlots {
        moves: moves.collect(),
    }]
}

/// `CLUSTER SETSLOT <slot> STABLE`: the slot stays where it is, if it was about to move.
async fn keep_slot(ctx: &ServerContext, raft: &RaftHandle, slot: &[u8]) -> Result<(), ErrorReply> {
    let slot = parse_slot_strict(slot)?;
    let to = slot_map(ctx)?.destination_of(slot);
    keep(ctx, raft, vec![(slot, to)]).await
}

/// `CLUSTER CANCELSLOTMIGRATIONS`, as in Valkey 9: all slots that are about to leave this node stay here after all.
async fn keep_all(ctx: &ServerContext, raft: &RaftHandle) -> Result<(), ErrorReply> {
    let mut moves = Vec::new();
    for (to, slots) in slot_map(ctx)?.departures() {
        moves.extend(slots.into_keys().map(|slot| (slot, Some(to.clone()))));
    }
    if moves.is_empty() {
        return Err(ErrorReply::err("No migrations ongoing"));
    }
    moves.sort_unstable();
    keep(ctx, raft, moves).await
}

/// These slots stay where they are, as soon as the nodes have agreed on that. Each comes with the id of the node that it is
/// about to move to, as far as this one knows. If it has arrived there a moment before, it is too late, and the reply says so.
async fn keep(
    ctx: &ServerContext,
    raft: &RaftHandle,
    moves: Vec<(u16, Option<Box<str>>)>,
) -> Result<(), ErrorReply> {
    let slots = moves.iter().map(|&(slot, _)| slot).collect();
    commit(ctx, raft, vec![ConfigCmd::KeepSlots { slots }]).await?;
    let map = slot_map(ctx)?;
    let all = moves.len();
    let has_arrived = |&(slot, ref to): &(u16, Option<Box<str>>)| {
        let to = to.as_deref();
        to.is_some_and(|to| has_slot(map, to, slot)).then_some(slot)
    };
    let have_arrived: Vec<u16> = moves.iter().filter_map(has_arrived).collect();
    if have_arrived.is_empty() {
        return Ok(());
    }
    let mut why = format!(
        "Too late for slots that have just moved: {}",
        as_ranges(&have_arrived)
    );
    if have_arrived.len() < all {
        why.push_str(". The others stay where they are");
    }
    Err(ErrorReply::err(why))
}

/// These slots, which are in order, as `CLUSTER NODES` writes them: `0-9 11`.
fn as_ranges(slots: &[u16]) -> String {
    let runs = slots.chunk_by(|slot, next| slot + 1 == *next);
    let runs = runs.map(|run| match run {
        [first, .., last] => format!("{first}-{last}"),
        one => one.iter().map(u16::to_string).collect(),
    });
    runs.collect::<Vec<_>>().join(" ")
}

/// `CLUSTER REBALANCE APPLY` (#371): all slots that have to move so that they are divided evenly are about to do so from now on
/// ([`SlotMap::rebalance_moves`]).
fn build_rebalance_apply(ctx: &ServerContext) -> Result<Vec<ConfigCmd>, ErrorReply> {
    let moves = slot_map(ctx)?.rebalance_moves().into_iter();
    let moves = moves.map(|((from, to), slots)| SlotMove {
        slots,
        from: Some(from.into()),
        to: to.into(),
    });
    let moves: Vec<SlotMove> = moves.collect();
    if moves.is_empty() {
        return Ok(Vec::new());
    }
    Ok(vec![ConfigCmd::MoveSlots { moves }])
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

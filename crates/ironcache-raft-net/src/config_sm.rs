// SPDX-License-Identifier: MIT OR Apache-2.0
//! The PRODUCTION config state machine: replay committed [`ConfigCmd`]s onto a
//! `SlotMap` shared with the live serve path.
//!
//! [`ConfigSm`] is a [`StateMachine`] that makes the committed changes in an
//! [`ironcache_cluster::SlotMap`], so every node gets to one identical ownership view. It
//! holds an `Arc<SlotMap>` that is ALSO `ctx.cluster` on every shard. The single Raft control-plane
//! task is the sole WRITER (via [`StateMachine::apply`] off the committed log); the shards
//! READ the same map concurrently for routing (`owns` / `moved_target`) and the CLUSTER
//! projection. `SlotMap` already has the interior mutability (atomics + a cold-path node
//! lock) for exactly this single-writer / many-reader shape.
//!
//! ## Convergence (the whole point)
//!
//! Every node applies the SAME committed `ConfigCmd` sequence in the SAME order into ITS
//! `Arc<SlotMap>`. Because [`StateMachine::apply`] is deterministic and the committed log is
//! byte-identical on every node (Raft's Log Matching + State Machine Safety), the slot ->
//! owner projection and the node table converge to one identical GLOBAL view. That is the
//! linearizable slot-ownership property: no two nodes ever claim the same slot at the same
//! committed config epoch.
//!
//! ## After a start
//!
//! A node does not know at first which entries of its log are committed. When it learns that, it applies all of them
//! again, and so it goes through every role that it has ever had. Nobody may act on those: as the primary that it was
//! last week it would confirm writes that are lost, and as the replica that it was before that it would throw away its
//! data. So [`ConfigSm::held_back`] keeps them to itself until the node has caught up
//! ([`StateMachine::caught_up`]). Until then the shared map says what it said before: this node has no slots, and knows
//! nobody else. A node that is cut off from the others when it starts stays like that, and serves no keys.
//!
//! For a primary that is not enough. If it has crashed, it has lost whatever it had not saved, but its replicas may have
//! that. If it just went on, they would throw it away and copy what the primary has. So the log also says with which run
//! of its process a primary serves ([`ConfigCmd::Serves`]). As long as that is another one than this
//! ([`SlotMap::is_unknown_as`]), the node still keeps everything to itself, and asks its replicas
//! (`crates/ironcache/src/replication/comeback.rs`). It ends with another entry of the log: either the node serves with
//! this run now, or the replica that has more takes its place.
//!
//! ## What has come of a change
//!
//! Others may have changed something before it, so that it is not possible any more. Then it has no effect, on no node. The
//! machine writes down for each one whether it had one ([`ConfigSm::outcomes`]), and whoever has proposed it says that to
//! the client.
//!
//! ## The epoch
//!
//! A MONOTONIC, LOG-DRIVEN epoch is bumped `+1` per applied config entry, so it is a
//! deterministic function of the applied prefix (two nodes at the same epoch have applied the
//! identical config prefix and therefore agree on every slot's owner). It is published into
//! the `SlotMap` via [`SlotMap::set_committed_epoch`](ironcache_cluster::SlotMap::set_committed_epoch)
//! so `CLUSTER INFO cluster_current_epoch` reflects it. We deliberately do NOT use
//! `SlotMap::bump_epoch` / `set_config_epoch`, whose Redis admin-command semantics (STILL once
//! at the max; rejected once peers are known) are wrong for a log-driven counter and would let
//! distinct ownership states share an epoch.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use ironcache_cluster::{CLUSTER_SLOTS, NodeEntry, SHORTEST_PATIENCE, SlotMap, SlotMutError};
use ironcache_raft::{
    ConfigCmd, EntryPayload, FoundingNode, LogEntry, NodeId, SlotMove, StateMachine,
};

use crate::{Outcome, Outcomes, node_id_from_announce};

/// The production config state machine: drives the SHARED `Arc<SlotMap>` (which is also
/// `ctx.cluster` on every shard) from the committed log. See the module docs.
#[derive(Debug)]
pub struct ConfigSm {
    /// The slot map shared with the live serve path. This machine is the SOLE writer (off the
    /// committed log, on the single control-plane task); shards read it concurrently for
    /// routing + projection. `SlotMap`'s interior mutability makes that safe.
    ///
    /// As long as there is another one in `held`, only this machine writes to it, and hardly anybody knows it.
    map: Arc<SlotMap>,
    /// Why the others do not see yet what is applied, if they do not ([`ConfigSm::held_back`]).
    held: Option<Held>,
    /// The number of this run of the node, if anybody has named it.
    run: Option<u64>,
    /// The monotonic, LOG-DRIVEN config epoch: `+1` per applied config entry (a deterministic
    /// function of the applied prefix). Published into the map via `set_committed_epoch`. NOT
    /// the `SlotMap`'s Redis-client epoch primitives (whose admin semantics are wrong here).
    epoch: u64,
    /// What has come of the last changes.
    outcomes: Outcomes,
}

/// The others do not see what is applied.
#[derive(Debug)]
struct Held {
    /// The map that they look at.
    shared: Arc<SlotMap>,
    /// This node has caught up, so what is applied is not from some earlier time any more.
    is_current: bool,
}

impl ConfigSm {
    /// Wrap a SHARED `Arc<SlotMap>` (typically the same `Arc` the serve path holds as
    /// `ctx.cluster`). The machine seeds its log-driven epoch at `0`; the caller is expected
    /// to seed the map as `empty_self(self_id, host, port)` (a fresh cluster-enabled node
    /// owning zero slots), exactly like a fresh real-Redis node before `CLUSTER ADDSLOTS`.
    #[must_use]
    pub fn new(map: Arc<SlotMap>) -> Self {
        ConfigSm {
            map,
            held: None,
            run: None,
            epoch: 0,
            outcomes: Outcomes::default(),
        }
    }

    /// Like [`ConfigSm::new`], but `shared` stays as it is for now: until this node has caught up, and until nobody
    /// has to be asked before it may act on its role (see the module docs). Then it shows at once what has been applied.
    ///
    /// `applied` is another map of the same node, which is still empty, too. It is up to date until then, and whoever
    /// has to know more than the others can look at it. `run` is the number of this run of the node.
    #[must_use]
    pub fn held_back(shared: Arc<SlotMap>, applied: Arc<SlotMap>, run: u64) -> Self {
        ConfigSm {
            map: applied,
            held: Some(Held {
                shared,
                is_current: false,
            }),
            run: Some(run),
            epoch: 0,
            outcomes: Outcomes::default(),
        }
    }

    /// Let the others see the map, if there is no reason any more to keep it back.
    fn show(&mut self) {
        let has_to_ask = || self.run.is_some_and(|run| self.map.is_unknown_as(run));
        if (self.held.as_ref()).is_some_and(|held| !held.is_current || has_to_ask()) {
            return;
        }
        if let Some(Held { shared, .. }) = self.held.take() {
            // Both belong to the same node, so what a slot that is on its way means for this one is right, too.
            shared.restore_committed(&self.map.serialize_committed());
            self.map = shared;
        }
    }

    /// Borrow the slot map to which the entries are applied (test inspection / wiring).
    #[must_use]
    pub fn map(&self) -> &Arc<SlotMap> {
        &self.map
    }

    /// The monotonic, log-driven config epoch (count of applied config entries).
    #[must_use]
    pub fn config_epoch(&self) -> u64 {
        self.epoch
    }

    /// What has come of the last changes that this machine has applied. It goes on writing there.
    #[must_use]
    pub fn outcomes(&self) -> Outcomes {
        self.outcomes.clone()
    }

    /// A new cluster begins with these nodes, each with its slots, or as a replica of another one.
    fn form(&self, nodes: &[FoundingNode]) {
        for node in nodes {
            self.map.meet(NodeEntry {
                id: node.id.as_str().into(),
                host: node.host.as_str().into(),
                port: node.port,
            });
            let slots = node.slots.iter().flat_map(|&[first, last]| first..=last);
            let _ = self.map.give_slots(&slots.collect::<Vec<u16>>(), &node.id);
        }
        // Now all of them are known.
        for node in nodes {
            if let Some(primary) = &node.replica_of {
                let _ = self.map.set_primary(&node.id, primary);
            }
        }
    }

    /// Change the map as `cmd` says.
    ///
    /// Whether that is possible is the same on every node, for all have the same map at this point of the log. Only a node
    /// that is to be forgotten itself still knows itself after that.
    fn carry_out(&self, cmd: &ConfigCmd) -> Outcome {
        // In its own map, a node is always there, also if it has not been let in yet, or was forgotten. But the others do not
        // know it then. So what is decided about it must have no effect here, either.
        let is_unknown = |id: &&str| self.map.address_of(id).is_none();
        if let Some(id) = nodes_in(cmd).into_iter().find(is_unknown) {
            return Err(SlotMutError::UnknownNode(id.to_owned()));
        }
        match cmd {
            ConfigCmd::Form { nodes } => {
                // Whatever else has been decided was decided about a cluster that exists already.
                if self.epoch == 1 {
                    self.form(nodes);
                }
                Ok(())
            }
            ConfigCmd::AddNode { id, host, port } => {
                // Without effect if the node is known already. Its own id is one that a node has always known. For that,
                // this says where the others find it.
                self.map.meet(NodeEntry {
                    id: id.as_str().into(),
                    host: host.as_str().into(),
                    port: *port,
                });
                Ok(())
            }
            ConfigCmd::SetAddress { id, host, port } => self.map.set_address(id, host, *port),
            ConfigCmd::RemoveNode { id } => self.map.forget(id),
            ConfigCmd::SetSlotOwner { slot, node } => self.map.set_slot_node(*slot, node),
            // Without effect if somebody else was faster.
            ConfigCmd::AddSlots { node, slots } => self.map.add_slots_to(node, slots),
            ConfigCmd::AssignSlots { node, slots } => self.map.give_slots(slots, node),
            ConfigCmd::UnassignSlots { slots } => {
                self.map.clear_slot_owners(slots);
                Ok(())
            }
            // Without effect for slots that somebody else has by now.
            ConfigCmd::ReleaseSlots { node, slots } => self.map.release_slots(node, slots),
            ConfigCmd::SetPrimary { node, primary } => self.map.set_primary(node, primary),
            ConfigCmd::FailOver { from, to, run, .. } => {
                // The fence against two owners is exactly this apply: slots change hands in a failover ONLY
                // through the committed log. A node that has not applied it yet is behind, at an older epoch;
                // once it has, it owns nothing any more. Of two replicas that want to take over, the second one
                // finds that it is no replica of `from` any more, and nothing happens. The same is true if `from`
                // was started again and serves by now, which the replica had not heard.
                self.map.fail_over(from, to, *run)
            }
            ConfigCmd::Serves {
                node,
                run,
                patience,
            } => {
                // Without effect if a replica was faster.
                self.map.serves(node, *run, *patience)
            }
            ConfigCmd::AssignReplica { node, slots } => {
                // From the log of an older version: a replica of single slots. It copies their owner now.
                let owner = slots.iter().find_map(|&slot| self.map.owner_id(slot));
                owner.map_or(Ok(()), |owner| self.map.set_primary(node, &owner))
            }
            ConfigCmd::PromoteReplica { slots, new_primary } => {
                // From the log of an older version: a failover of single slots. Whoever had them becomes the
                // replica of the new owner, unless it has other slots left (that is refused).
                let owners: BTreeSet<Box<str>> = slots
                    .iter()
                    .filter_map(|&slot| self.map.owner_id(slot))
                    .collect();
                let done = self.map.give_slots(slots, new_primary);
                for owner in owners {
                    let _ = self.map.set_primary(&owner, new_primary);
                }
                done
            }
            ConfigCmd::MoveSlots { moves } => {
                let moves: Vec<_> = moves.iter().map(SlotMove::parts).collect();
                self.map.move_slots(&moves)
            }
            ConfigCmd::KeepSlots { slots } => {
                self.map.keep_slots(slots);
                Ok(())
            }
            ConfigCmd::HandOverSlots {
                slots,
                from,
                to,
                run,
                as_of,
            } => (self.map).hand_over_slots(slots, from, to, *run, *as_of),
            // What the nodes of an older version have noted, each for itself, does not count any more. And the
            // Raft-driven config epoch is the log-driven counter above; the SlotMap's
            // own (Redis-client) epoch is not used for the linearizable-ownership property.
            ConfigCmd::SetSlotMigrating { .. }
            | ConfigCmd::SetSlotImporting { .. }
            | ConfigCmd::SetSlotStable { .. }
            | ConfigCmd::SetConfigEpoch(_) => Ok(()),
        }
    }
}

impl StateMachine for ConfigSm {
    fn apply(&mut self, entry: &LogEntry) {
        // Only Config payloads touch the slot map; Noop (the leader's election no-op) and
        // Bytes (opaque) are no-ops for the config machine, exactly as the engine commits
        // them without interpretation.
        let EntryPayload::Config(cmd) = &entry.payload else {
            return;
        };
        // Every committed config entry advances the monotonic, log-driven config epoch
        // (CONTROL_PLANE.md). The +1-per-applied-entry counter makes the epoch a deterministic
        // function of the applied prefix, so two nodes at the same epoch have applied the
        // identical config prefix and agree on every slot's owner (the linearizable-ownership
        // property). Surface it through the unchecked `set_committed_epoch` setter, NOT
        // `bump_epoch` / `set_config_epoch` (whose Redis admin semantics would let distinct
        // ownership states share an epoch).
        self.epoch = self.epoch.saturating_add(1);
        // While a change is carried out, the map writes down for some slots since which one that is so. But a new cluster
        // only gets its number when it is complete: whoever waits for it can use it at once.
        let is_new = matches!(cmd, ConfigCmd::Form { .. });
        if !is_new {
            self.map.set_committed_epoch(self.epoch);
        }
        // A command about slots that do not exist has no effect. No node of this version proposes one.
        if has_real_slots(cmd) {
            self.outcomes.note(entry.index, self.carry_out(cmd));
        }
        if is_new {
            self.map.set_committed_epoch(self.epoch);
        }
        self.show();
    }

    fn snapshot(&self) -> Vec<u8> {
        // Serialize the applied config state (Raft section 7) -- the SHARED SlotMap's
        // committed view (node table, owners, moves, primaries, epoch) plus this
        // machine's log-driven epoch counter -- so a follower restored from it converges to the
        // SAME committed view. The layout is [u64 epoch][SlotMap committed-config bytes]: the
        // epoch counter leads, then the node-independent `serialize_committed` form. Both are a
        // deterministic function of the applied prefix, so two nodes at the same prefix emit
        // byte-identical snapshots.
        let mut out = Vec::with_capacity(256);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.map.serialize_committed());
        out
    }

    fn restore(&mut self, data: &[u8]) {
        // The inverse of `snapshot`. Restore the log-driven epoch counter (the leading 8
        // little-endian bytes), then rebuild the SHARED SlotMap's committed view from the
        // remaining bytes IN PLACE (the serve path holds the same Arc<SlotMap>, so restore must
        // mutate it, not replace it). A short / malformed buffer (never produced by `snapshot`)
        // restores the epoch to 0 and leaves the map at the cleared baseline, keeping restore
        // total. After this the machine is byte-identical to one that applied the same committed
        // prefix entry-by-entry (forward-only: the engine only restores a committed prefix).
        let (epoch_bytes, map_bytes) = data.split_at(data.len().min(8));
        self.epoch = epoch_bytes
            .get(..8)
            .and_then(|b| <[u8; 8]>::try_from(b).ok())
            .map_or(0, u64::from_le_bytes);
        self.map.restore_committed(map_bytes);
        // Publish the restored log-driven epoch into the map's current_epoch (the same setter
        // `apply` uses), so `CLUSTER INFO cluster_current_epoch` reflects the snapshot. (Restore
        // also sets the committed epoch from its OWN serialized value; this re-asserts the
        // ConfigSm counter as the source of truth, matching `apply`.)
        self.map.set_committed_epoch(self.epoch);
        self.show();
    }

    fn caught_up(&mut self) {
        if let Some(held) = &mut self.held {
            held.is_current = true;
        }
        self.show();
    }

    fn is_shown(&self) -> bool {
        self.held.is_none()
    }

    fn has_replicas(&self) -> bool {
        self.map.has_replicas()
    }

    fn replaces_me(&self, entry: &LogEntry) -> bool {
        // It may have no effect, but nobody knows that before it is applied.
        match &entry.payload {
            EntryPayload::Config(ConfigCmd::FailOver { from, .. }) => self.map.is_self(from),
            _ => false,
        }
    }

    fn patience_of(&self, node: &str) -> Duration {
        self.map.patience_of(node)
    }

    fn my_patience(&self) -> Duration {
        let own = self.run.map(|run| self.map.my_patience(run));
        own.unwrap_or(SHORTEST_PATIENCE)
    }

    fn address_of(&self, node: NodeId) -> Option<(String, u16)> {
        let node = self.map.find_node(|id| node_id_from_announce(id) == node)?;
        Some((node.host.into(), node.port))
    }
}

/// The nodes that have to be a part of the cluster already, or nothing comes of `cmd`. They are in the order in which the map
/// looks for them.
fn nodes_in(cmd: &ConfigCmd) -> Vec<&str> {
    match cmd {
        ConfigCmd::SetAddress { id, .. } | ConfigCmd::RemoveNode { id } => vec![id],
        ConfigCmd::SetSlotOwner { node, .. }
        | ConfigCmd::AddSlots { node, .. }
        | ConfigCmd::AssignSlots { node, .. }
        | ConfigCmd::ReleaseSlots { node, .. }
        | ConfigCmd::Serves { node, .. }
        | ConfigCmd::AssignReplica { node, .. }
        | ConfigCmd::PromoteReplica {
            new_primary: node, ..
        } => vec![node],
        ConfigCmd::SetPrimary { node, primary } => vec![primary, node],
        ConfigCmd::FailOver { from, to, .. } | ConfigCmd::HandOverSlots { from, to, .. } => {
            vec![from, to]
        }
        ConfigCmd::MoveSlots { moves } => {
            let nodes = moves
                .iter()
                .flat_map(|its| [Some(&its.to), its.from.as_ref()]);
            nodes.flatten().map(String::as_str).collect()
        }
        ConfigCmd::Form { .. }
        | ConfigCmd::AddNode { .. }
        | ConfigCmd::UnassignSlots { .. }
        | ConfigCmd::KeepSlots { .. }
        | ConfigCmd::SetSlotMigrating { .. }
        | ConfigCmd::SetSlotImporting { .. }
        | ConfigCmd::SetSlotStable { .. }
        | ConfigCmd::SetConfigEpoch(_) => Vec::new(),
    }
}

/// Whether all these slots exist. Where a command gives slots to a node, the map itself leaves out the ones that do not.
fn has_real_slots(cmd: &ConfigCmd) -> bool {
    let is_real = |slot: &u16| *slot < CLUSTER_SLOTS;
    match cmd {
        ConfigCmd::AddSlots { slots, .. }
        | ConfigCmd::UnassignSlots { slots }
        | ConfigCmd::ReleaseSlots { slots, .. }
        | ConfigCmd::KeepSlots { slots }
        | ConfigCmd::HandOverSlots { slots, .. }
        | ConfigCmd::AssignReplica { slots, .. }
        | ConfigCmd::PromoteReplica { slots, .. } => slots.iter().all(is_real),
        ConfigCmd::MoveSlots { moves } => moves.iter().all(|its| its.slots.iter().all(is_real)),
        ConfigCmd::Form { nodes } => can_form(nodes),
        _ => true,
    }
}

/// Whether a cluster can begin with these nodes: no slot is given away twice, so there are not more of them than exist.
fn can_form(nodes: &[FoundingNode]) -> bool {
    let mut left = u32::from(CLUSTER_SLOTS);
    let mut ranges = nodes.iter().flat_map(|node| &node.slots);
    let has_room = ranges.all(|&[first, last]| {
        let count = (u32::from(last) + 1).saturating_sub(first.into());
        let is_left = last < CLUSTER_SLOTS && count <= left;
        left = left.saturating_sub(count);
        is_left
    });
    has_room && nodes.len() <= CLUSTER_SLOTS.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use ironcache_cluster::MigrationState;

    const ID0: &str = "0000000000000000000000000000000000000000";
    const ID1: &str = "1111111111111111111111111111111111111111";
    const ID2: &str = "2222222222222222222222222222222222222222";

    fn config_entry(index: u64, cmd: ConfigCmd) -> LogEntry {
        LogEntry {
            term: 1,
            index,
            payload: EntryPayload::Config(cmd),
        }
    }

    /// Applying committed ConfigCmds drives the SHARED Arc<SlotMap>: AddNode grows the table,
    /// AssignSlots claims slots for self, SetSlotOwner flips ownership, and the log-driven
    /// epoch is published into the map's current_epoch. A non-Config entry is a no-op (no
    /// epoch bump).
    #[test]
    fn apply_drives_the_shared_map_and_bumps_the_log_driven_epoch() {
        let map = Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000));
        let mut sm = ConfigSm::new(Arc::clone(&map));
        assert_eq!(sm.config_epoch(), 0);
        assert_eq!(map.current_epoch(), 0);

        // A Noop entry is a no-op for the config machine (no epoch bump, no map change).
        sm.apply(&LogEntry {
            term: 1,
            index: 1,
            payload: EntryPayload::Noop,
        });
        assert_eq!(sm.config_epoch(), 0);
        assert_eq!(map.slots_assigned(), 0);

        // Add both nodes, then self claims [0, 2], then flip slot 1 to the peer.
        apply_all(&mut sm, 2, &[add(ID0, 7000), add(ID1, 7001)]);
        sm.apply(&config_entry(
            4,
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0, 1, 2],
            },
        ));
        sm.apply(&config_entry(
            5,
            ConfigCmd::SetSlotOwner {
                slot: 1,
                node: ID1.to_owned(),
            },
        ));

        // The shared map (== ctx.cluster) reflects every committed change.
        assert_eq!(map.known_nodes(), 2);
        assert!(map.owns(0));
        assert!(!map.owns(1), "slot 1 was flipped to the peer");
        assert!(map.owns(2));
        // Four Config entries applied -> log-driven epoch 4, published into the map.
        assert_eq!(sm.config_epoch(), 4);
        assert_eq!(map.current_epoch(), 4);
    }

    /// Two independent ConfigSms over their OWN empty_self maps, fed the IDENTICAL committed
    /// sequence, converge to the same ownership projection (the linearizable-ownership
    /// property the production wiring rests on).
    ///
    /// The committed sequence AddNodes EVERY node BEFORE referencing it (the ordering Raft's
    /// committed log guarantees): each node self-seeds its own id via `empty_self`, but a
    /// cross-reference (assigning a slot to a peer) needs that peer in the local table first,
    /// so both ids are AddNode'd up front. Convergence is asserted by the owner-ID projection
    /// per slot, NOT `ranges()` (whose node-INDEX is table-order, which differs per node since
    /// each lists itself first).
    #[test]
    fn identical_committed_sequence_converges_two_nodes() {
        let seq = [
            ConfigCmd::AddNode {
                id: ID0.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7000,
            },
            ConfigCmd::AddNode {
                id: ID1.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7001,
            },
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0, 5, 100],
            },
            ConfigCmd::AssignSlots {
                node: ID1.to_owned(),
                slots: vec![1, 2, 3],
            },
        ];
        // Node 0's view (self == ID0) and node 1's view (self == ID1).
        let map0 = Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000));
        let map1 = Arc::new(SlotMap::empty_self(ID1, "127.0.0.1", 7001));
        let mut sm0 = ConfigSm::new(Arc::clone(&map0));
        let mut sm1 = ConfigSm::new(Arc::clone(&map1));
        for (i, cmd) in seq.iter().enumerate() {
            let idx = i as u64 + 1;
            sm0.apply(&config_entry(idx, cmd.clone()));
            sm1.apply(&config_entry(idx, cmd.clone()));
        }
        // Same log-driven epoch on both nodes.
        assert_eq!(map0.current_epoch(), map1.current_epoch());
        // Identical owner projection per assigned slot (the index-independent witness of
        // convergence): both nodes agree slot s resolves to the same advertised owner
        // endpoint. `moved_target` returns the owner's `(host, port)`, and the two ids have
        // distinct ports (7000 / 7001), so the endpoint uniquely identifies the owner.
        for slot in [0u16, 1, 2, 3, 5, 100] {
            assert_eq!(
                map0.moved_target(slot),
                map1.moved_target(slot),
                "nodes disagree on the owner of slot {slot}"
            );
        }
        // And node-relative ownership is correct: ID0 owns 0/5/100, ID1 owns 1/2/3.
        assert!(map0.owns(0) && map0.owns(5) && map0.owns(100));
        assert!(map1.owns(1) && map1.owns(2) && map1.owns(3));
        assert!(!map0.owns(1) && !map1.owns(0));
    }

    #[test]
    fn a_slot_that_does_not_exist_does_no_harm() {
        let map = Arc::new(SlotMap::empty_self(ID0, "node-0", 7000));
        let mut sm = ConfigSm::new(Arc::clone(&map));
        let log = [add(ID0, 7000), assign(ID0, &[16_383, 16_384, 20_000])];
        apply_all(&mut sm, 1, &log);
        assert!(map.owns(16_383));
        assert_eq!(map.slots_assigned(), 1);
    }

    #[test]
    fn a_new_cluster_is_formed_once_and_only_if_nobody_was_faster() {
        let form = |nodes: &[(&str, &[[u16; 2]])]| ConfigCmd::Form {
            nodes: nodes
                .iter()
                .map(|&(id, slots)| FoundingNode {
                    id: id.to_owned(),
                    host: format!("node-{}", &id[..1]),
                    port: 7000,
                    slots: slots.to_vec(),
                    replica_of: None,
                })
                .collect(),
        };
        let first = form(&[
            (ID0, &[[0, 9_999]]),
            (ID1, &[[10_000, 16_000], [16_002, 16_383]]),
            (ID2, &[]),
        ]);
        let second = form(&[(ID0, &[]), (ID1, &[]), (ID2, &[[0, 16_383]])]);
        // How many nodes ID1 knows after this log, and who has these slots.
        let after = |log: &[&ConfigCmd]| {
            let map = Arc::new(SlotMap::empty_self(ID1, "node-1", 7000));
            let mut sm = ConfigSm::new(Arc::clone(&map));
            for (index, &cmd) in (1..).zip(log) {
                sm.apply(&config_entry(index, cmd.clone()));
                // Each entry counts, also one without effect.
                assert_eq!(map.current_epoch(), index);
            }
            let owners = [0, 9_999, 10_000, 16_001, 16_383]
                .map(|slot| map.owner_id(slot).map_or("-".to_owned(), String::from));
            (map.known_nodes(), owners.map(|id| id[..1].to_owned()))
        };
        let words = |owners: [&str; 5]| owners.map(str::to_owned);

        let formed = (3, words(["0", "0", "1", "-", "1"]));
        assert_eq!(after(&[&first]), formed);
        // The leader before had proposed the same, or something else.
        assert_eq!(after(&[&first, &second]), formed);
        // Nothing is taken back by it.
        let moved = assign(ID2, &[0]);
        let changed = (3, words(["2", "0", "1", "-", "1"]));
        assert_eq!(after(&[&first, &moved, &first]), changed);
        // Somebody has begun to form it by hand.
        let met = ConfigCmd::AddNode {
            id: ID2.to_owned(),
            host: "node-2".to_owned(),
            port: 7000,
        };
        assert_eq!(after(&[&met, &first]), (2, words(["-"; 5])));
    }

    #[test]
    fn a_new_cluster_has_its_replicas_from_the_beginning() {
        let node = |id: &str, slots: &[[u16; 2]], primary: Option<&str>| FoundingNode {
            id: id.to_owned(),
            host: format!("node-{}", &id[..1]),
            port: 7000,
            slots: slots.to_vec(),
            replica_of: primary.map(str::to_owned),
        };
        // The replica of a node may come before it. But a node with slots is no replica, and nobody copies itself.
        let form = ConfigCmd::Form {
            nodes: vec![
                node(ID0, &[], Some(ID1)),
                node(ID1, &[[0, 16_383]], Some(ID2)),
                node(ID2, &[], Some(ID2)),
            ],
        };
        let views = [ID0, ID1, ID2].map(|me| {
            let map = Arc::new(SlotMap::empty_self(me, "node", 7000));
            let mut sm = ConfigSm::new(Arc::clone(&map));
            apply_all(&mut sm, 1, std::slice::from_ref(&form));
            map
        });
        for map in &views {
            let primaries = [ID0, ID1, ID2].map(|id| map.primary_of(id));
            assert_eq!(primaries, [Some(ID1.into()), None, None]);
            assert_eq!(map.owner_id(77).as_deref(), Some(ID1));
        }
        let [of_0, of_1, of_2] = &views;
        assert!(of_0.is_replica() && of_0.copies(77) && !of_0.owns(77));
        assert!(!of_1.is_replica() && of_1.owns(77) && of_1.is_copied());
        assert!(!of_2.is_replica() && !of_2.copies(77));
    }

    /// What ID0, ID1 and ID2 have after the same log, in which each of them is added first.
    fn three_views(log: &[ConfigCmd]) -> [Arc<SlotMap>; 3] {
        let nodes = [(ID0, 7000), (ID1, 7001), (ID2, 7002)];
        let added = nodes.map(|(id, port)| ConfigCmd::AddNode {
            id: id.to_owned(),
            host: "127.0.0.1".to_owned(),
            port,
        });
        let views = nodes.map(|(id, port)| {
            let map = Arc::new(SlotMap::empty_self(id, "127.0.0.1", port));
            let mut sm = ConfigSm::new(Arc::clone(&map));
            for (before, cmd) in added.iter().chain(log).enumerate() {
                sm.apply(&config_entry(before as u64 + 1, cmd.clone()));
                // Each entry counts, also one without effect.
                assert_eq!(map.current_epoch(), before as u64 + 1);
            }
            map
        });
        // The same cluster in the eyes of all three.
        let first = views[0].serialize_committed();
        assert_eq!(views[1].serialize_committed(), first);
        assert_eq!(views[2].serialize_committed(), first);
        views
    }

    /// The primaries of ID0, ID1 and ID2.
    fn primaries(map: &SlotMap) -> [String; 3] {
        [ID0, ID1, ID2].map(|id| map.primary_of(id).map_or("-".to_owned(), String::from))
    }

    fn assign(node: &str, slots: &[u16]) -> ConfigCmd {
        ConfigCmd::AssignSlots {
            node: node.to_owned(),
            slots: slots.to_vec(),
        }
    }

    fn set_primary(node: &str, primary: &str) -> ConfigCmd {
        ConfigCmd::SetPrimary {
            node: node.to_owned(),
            primary: primary.to_owned(),
        }
    }

    fn fail_over(from: &str, to: &str) -> ConfigCmd {
        fail_over_in(from, None, to)
    }

    fn fail_over_in(from: &str, run: Option<u64>, to: &str) -> ConfigCmd {
        ConfigCmd::FailOver {
            from: from.to_owned(),
            to: to.to_owned(),
            run,
            on_its_own: None,
        }
    }

    fn serves(node: &str, run: u64) -> ConfigCmd {
        ConfigCmd::Serves {
            node: node.to_owned(),
            run,
            patience: 5000,
        }
    }

    /// The map of ID0 as it is at the start.
    fn empty() -> Arc<SlotMap> {
        Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000))
    }

    /// ID0 has just been started, and this is its run number `run`. The shared map is the second one.
    fn started_as(run: u64) -> (ConfigSm, Arc<SlotMap>) {
        let shared = empty();
        let sm = ConfigSm::held_back(Arc::clone(&shared), empty(), run);
        (sm, shared)
    }

    fn apply_all(sm: &mut ConfigSm, first: u64, log: &[ConfigCmd]) {
        for (index, cmd) in (first..).zip(log) {
            sm.apply(&config_entry(index, cmd.clone()));
        }
    }

    #[test]
    fn a_failover_in_the_log_says_whose_place_it_takes() {
        let (mut sm, _) = started_as(1);
        let nodes = [(ID0, 7000), (ID1, 7001), (ID2, 7002)];
        apply_all(&mut sm, 1, &nodes.map(|(id, port)| add(id, port)));
        apply_all(&mut sm, 4, &[assign(ID0, &[0])]);
        assert!(!sm.has_replicas());
        apply_all(&mut sm, 5, &[set_primary(ID1, ID0)]);
        assert!(sm.has_replicas());

        for (cmd, is_mine) in [
            (fail_over(ID0, ID1), true),
            (fail_over(ID2, ID1), false),
            (set_primary(ID0, ID1), false),
        ] {
            assert_eq!(sm.replaces_me(&config_entry(6, cmd)), is_mine);
        }
    }

    #[test]
    fn a_failover_turns_the_roles_round_on_every_node() {
        let mut log = vec![
            assign(ID0, &[0, 1, 16_383]),
            set_primary(ID1, ID0),
            set_primary(ID2, ID0),
        ];
        let [map0, map1, map2] = three_views(&log);
        assert_eq!(primaries(&map0), ["-", ID0, ID0]);
        for slot in [0, 1, 16_383] {
            assert!(map0.owns(slot) && !map1.owns(slot) && !map2.owns(slot));
            assert!(!map0.copies(slot) && map1.copies(slot) && map2.copies(slot));
        }

        // The first replica takes over. The second one wants to as well, but comes too late; the first one
        // asks once more.
        log.push(fail_over(ID0, ID1));
        for late in [None, Some(fail_over(ID0, ID2)), Some(fail_over(ID0, ID1))] {
            log.extend(late);
            let [map0, map1, map2] = three_views(&log);
            assert_eq!(primaries(&map0), [ID1, "-", ID1]);
            for slot in [0, 1, 16_383] {
                assert!(!map0.owns(slot) && map1.owns(slot) && !map2.owns(slot));
                assert!(map0.copies(slot) && !map1.copies(slot) && map2.copies(slot));
                // The old primary sends its clients to the new one.
                let there = Some(("127.0.0.1".to_owned(), 7001));
                assert_eq!(map0.moved_target(slot), there);
                assert_eq!(map2.moved_target(slot), there);
            }
        }
    }

    #[test]
    fn only_the_first_node_gets_free_slots() {
        let add_slots = |node: &str, slots: &[u16]| ConfigCmd::AddSlots {
            node: node.to_owned(),
            slots: slots.to_vec(),
        };
        let mut log = vec![add_slots(ID1, &[1, 2]), add_slots(ID2, &[2, 3])];
        let owners = |log: &[ConfigCmd]| {
            let slots_of = |map: Arc<SlotMap>| -> Vec<u16> {
                (0..CLUSTER_SLOTS).filter(|&slot| map.owns(slot)).collect()
            };
            three_views(log).map(slots_of)
        };
        assert_eq!(owners(&log), [vec![], vec![1, 2], vec![]]);
        // Neither one that does not exist, nor what a replica wants.
        log.extend([
            add_slots(ID2, &[3, CLUSTER_SLOTS]),
            set_primary(ID0, ID1),
            add_slots(ID0, &[3]),
        ]);
        assert_eq!(owners(&log), [vec![], vec![1, 2], vec![]]);
        // In the log of an older version the last one gets them.
        log.push(assign(ID2, &[2, 3]));
        assert_eq!(owners(&log), [vec![], vec![1], vec![2, 3]]);
    }

    #[test]
    fn a_replica_with_slots_of_its_own_is_none() {
        // Refused by the command, but the log may say it.
        let log = [
            assign(ID0, &[0]),
            assign(ID1, &[1]),
            set_primary(ID1, ID0),
            set_primary(ID2, ID0),
            assign(ID2, &[2]),
        ];
        let [map0, map1, map2] = three_views(&log);
        assert_eq!(primaries(&map0), ["-", "-", "-"]);
        assert!(map0.owns(0) && map1.owns(1) && map2.owns(2));
    }

    fn set_address(id: &str, port: u16) -> ConfigCmd {
        ConfigCmd::SetAddress {
            id: id.to_owned(),
            host: "127.0.0.1".to_owned(),
            port,
        }
    }

    fn add(id: &str, port: u16) -> ConfigCmd {
        ConfigCmd::AddNode {
            id: id.to_owned(),
            host: "127.0.0.1".to_owned(),
            port,
        }
    }

    #[test]
    fn nobody_sees_the_roles_of_long_ago() {
        // ID0 was a primary, then the replica of ID1, and a primary again. Now it is the replica of ID1.
        let log = [
            add(ID0, 7000),
            add(ID1, 7001),
            assign(ID0, &[0, 1]),
            set_primary(ID1, ID0),
            fail_over(ID0, ID1),
            fail_over(ID1, ID0),
            fail_over(ID0, ID1),
        ];
        let (mut sm, shared) = started_as(1);
        let nothing = shared.serialize_committed();
        for (before, cmd) in log.iter().enumerate() {
            sm.apply(&config_entry(before as u64 + 1, cmd.clone()));
            assert_eq!(shared.serialize_committed(), nothing);
            assert_eq!((shared.role_number(), shared.current_epoch()), (0, 0));
        }

        // Now it shows what is true. Whoever counts the roles of this node has only seen one change.
        assert!(!sm.is_shown());
        sm.caught_up();
        assert!(sm.is_shown());
        let once = empty();
        once.meet(NodeEntry {
            id: ID1.into(),
            host: "127.0.0.1".into(),
            port: 7001,
        });
        once.set_primary(ID0, ID1).unwrap();
        assert!(shared.copies(0) && shared.copies(1) && !shared.owns(0));
        assert_eq!(primaries(&shared), [ID1, "-", "-"]);
        assert_eq!(shared.role_number(), once.role_number());
        assert_eq!(shared.current_epoch(), 7);

        // From now on it shows everything at once.
        sm.apply(&config_entry(8, fail_over(ID1, ID0)));
        assert!(shared.owns(0) && !shared.copies(0));
        assert_eq!(primaries(&shared), ["-", ID0, "-"]);
        assert_eq!(shared.current_epoch(), 8);
        assert!(Arc::ptr_eq(sm.map(), &shared));
    }

    /// In the end there is no difference between a map that was held back and one that was not, also if the first part
    /// of the log is only there as a snapshot.
    #[test]
    fn a_map_that_was_held_back_is_the_same_in_the_end() {
        let log = [
            add(ID0, 7000),
            add(ID1, 7001),
            add(ID2, 7002),
            assign(ID0, &[0, 1, 2]),
            assign(ID1, &[3, 4, 5]),
            set_primary(ID2, ID1),
            move_slots(&[4], Some(ID1), ID0),
            move_slots(&[1, 2], None, ID1),
            ConfigCmd::ReleaseSlots {
                node: ID0.to_owned(),
                slots: vec![2, 3],
            },
            // Another node copies one of its slots, so it has to say this first.
            serves(ID0, 1),
        ];
        let entries = |range: std::ops::Range<usize>| {
            let numbered = log.iter().enumerate().skip(range.start).take(range.len());
            numbered.map(|(before, cmd)| config_entry(before as u64 + 1, cmd.clone()))
        };
        let direct = empty();
        let mut sm = ConfigSm::new(Arc::clone(&direct));
        for entry in entries(0..log.len()) {
            sm.apply(&entry);
        }

        for compacted in 0..=log.len() {
            let mut before = ConfigSm::new(empty());
            for entry in entries(0..compacted) {
                before.apply(&entry);
            }
            let (mut sm, shared) = started_as(1);
            sm.restore(&before.snapshot());
            for entry in entries(compacted..log.len()) {
                sm.apply(&entry);
            }
            assert_eq!(shared.known_nodes(), 1);
            sm.caught_up();
            assert_eq!(shared.serialize_committed(), direct.serialize_committed());
            assert_eq!(shared.current_epoch(), log.len() as u64);
            assert!(shared.owns(0) && shared.owns(1) && !shared.owns(2) && !shared.owns(4));
            assert_eq!(shared.departures_to(ID1), BTreeMap::from([(1, 8)]));
            assert_eq!(shared.arrivals()[ID1], BTreeMap::from([(4, 7)]));
            assert_eq!(shared.moved_target(2), None);
        }
    }

    #[test]
    fn nothing_happens_to_slots_that_do_not_exist() {
        let map = empty();
        let mut sm = ConfigSm::new(Arc::clone(&map));
        apply_all(&mut sm, 1, &[add(ID1, 7001), assign(ID0, &[0, 16_383])]);
        let before = map.serialize_committed();
        let slot = 16_384;
        let commands = [
            move_slots(&[0, slot], None, ID1),
            move_slots(&[u16::MAX], Some(ID0), ID1),
            ConfigCmd::MoveSlots {
                moves: [0, slot]
                    .map(|slot| SlotMove {
                        slots: vec![slot],
                        from: None,
                        to: ID1.to_owned(),
                    })
                    .to_vec(),
            },
            ConfigCmd::KeepSlots { slots: vec![slot] },
            ConfigCmd::UnassignSlots {
                slots: vec![slot, u16::MAX],
            },
            ConfigCmd::ReleaseSlots {
                node: ID0.to_owned(),
                slots: vec![0, slot],
            },
            assign(ID1, &[slot]),
            ConfigCmd::SetSlotOwner {
                slot,
                node: ID1.to_owned(),
            },
            ConfigCmd::AssignReplica {
                node: ID1.to_owned(),
                slots: vec![slot],
            },
            ConfigCmd::PromoteReplica {
                slots: vec![slot],
                new_primary: ID1.to_owned(),
            },
        ];
        apply_all(&mut sm, 3, &commands);
        // They only count, like every entry.
        assert_eq!(map.current_epoch(), 12);
        assert!(map.serialize_committed()[8..] == before[8..]);
    }

    #[test]
    fn no_cluster_begins_with_more_slots_than_exist() {
        let form = |slots: &[&[[u16; 2]]]| {
            let nodes = [(ID0, 7000), (ID1, 7001)].into_iter().zip(slots);
            let nodes = nodes.map(|((id, port), slots)| FoundingNode {
                id: id.to_owned(),
                host: "10.0.0.1".to_owned(),
                port,
                slots: slots.to_vec(),
                replica_of: None,
            });
            let nodes = nodes.collect();
            let map = empty();
            let mut sm = ConfigSm::new(Arc::clone(&map));
            apply_all(&mut sm, 1, &[ConfigCmd::Form { nodes }]);
            assert_eq!(map.current_epoch(), 1);
            (map.known_nodes(), map.slots_assigned())
        };
        assert_eq!(form(&[&[[0, 16_383]], &[]]), (2, 16_384));
        assert_eq!(form(&[&[[0, 9], [20, 29]], &[[10, 19]]]), (2, 30));
        let nothing = (1, 0);
        assert_eq!(form(&[&[[16_384, 16_384]], &[]]), nothing);
        assert_eq!(form(&[&[[0, 16_383]], &[[7, 7]]]), nothing);
        assert_eq!(form(&[&[[0, 9000], [0, 9000]], &[]]), nothing);
    }

    /// Nobody has decided so many things. But if somebody says so, this node has to go on all the same.
    #[test]
    fn the_epoch_of_a_snapshot_can_be_any_number() {
        let map = empty();
        let mut sm = ConfigSm::new(Arc::clone(&map));
        let mut snapshot = sm.snapshot();
        snapshot[..8].fill(0xff);
        sm.restore(&snapshot);
        apply_all(&mut sm, 1, &[add(ID1, 7001), assign(ID1, &[5])]);
        assert_eq!((map.current_epoch(), map.slots_assigned()), (u64::MAX, 1));
    }

    /// In its last run ID0 was the primary of ID1. This is its run number 2, and it has caught up.
    fn a_primary_that_is_back() -> (ConfigSm, Arc<SlotMap>) {
        let log = [
            add(ID0, 7000),
            add(ID1, 7001),
            assign(ID0, &[0, 1]),
            set_primary(ID1, ID0),
            serves(ID0, 1),
        ];
        let (mut sm, shared) = started_as(2);
        apply_all(&mut sm, 1, &log);
        sm.caught_up();
        assert!(!sm.is_shown() && sm.map().owns(0));
        assert_eq!((shared.current_epoch(), shared.known_nodes()), (0, 1));
        assert!(!shared.owns(0));
        (sm, shared)
    }

    #[test]
    fn a_primary_that_was_started_again_has_no_slots_before_it_is_clear_who_has_the_newest_data() {
        // It may go on.
        let (mut sm, shared) = a_primary_that_is_back();
        let others = [add(ID2, 7002), serves(ID1, 3), serves(ID0, 1)];
        apply_all(&mut sm, 6, &others);
        assert!(!sm.is_shown(), "this says nothing about it");
        // A replica that has not heard yet that it is back.
        let late = fail_over_in(ID0, Some(1), ID1);
        apply_all(&mut sm, 9, &[serves(ID0, 2), late]);
        assert!(sm.is_shown() && shared.owns(0) && shared.owns(1));
        assert_eq!((shared.run_of(ID0), shared.current_epoch()), (Some(2), 10));
        // Whatever comes now is shown at once, also if somebody says that this node serves with another run.
        apply_all(&mut sm, 11, &[serves(ID0, 1)]);
        assert!(sm.is_shown() && shared.is_unknown_as(2) && shared.owns(0));

        // The replica has more, or has not waited any longer.
        let (mut sm, shared) = a_primary_that_is_back();
        let newer = fail_over_in(ID0, Some(1), ID1);
        apply_all(&mut sm, 6, &[newer, serves(ID0, 2)]);
        assert!(sm.is_shown() && shared.copies(0) && !shared.owns(0));
        assert_eq!(primaries(&shared), [ID1, "-", "-"]);

        // There is no replica any more.
        let (mut sm, shared) = a_primary_that_is_back();
        apply_all(&mut sm, 6, &[ConfigCmd::RemoveNode { id: ID1.to_owned() }]);
        assert!(sm.is_shown() && shared.owns(0));

        // All of it can also come as a snapshot of another node.
        let other = Arc::new(SlotMap::empty_self(ID1, "127.0.0.1", 7001));
        let mut its = ConfigSm::new(other);
        let log = [
            add(ID0, 7000),
            add(ID1, 7001),
            assign(ID0, &[5]),
            set_primary(ID1, ID0),
            serves(ID0, 1),
        ];
        apply_all(&mut its, 1, &log);
        let (mut sm, shared) = a_primary_that_is_back();
        sm.restore(&its.snapshot());
        assert!(!sm.is_shown() && sm.map().owns(5));
        apply_all(&mut its, 6, &[serves(ID0, 2)]);
        sm.restore(&its.snapshot());
        assert!(sm.is_shown() && shared.owns(5) && !shared.owns(0));
    }

    #[test]
    fn a_node_without_replicas_serves_as_soon_as_it_has_caught_up() {
        let (mut sm, shared) = started_as(1);
        let log = [add(ID0, 7000), add(ID1, 7001), assign(ID0, &[0])];
        apply_all(&mut sm, 1, &log);
        sm.caught_up();
        assert!(sm.is_shown() && shared.owns(0));
        // When it gets its first replica, it goes on like that.
        apply_all(&mut sm, 4, &[set_primary(ID1, ID0)]);
        assert!(shared.is_unknown_as(1) && shared.owns(0));

        // A new cluster has nothing yet.
        let (mut sm, _) = started_as(1);
        sm.caught_up();
        assert!(sm.is_shown());
    }

    /// Versions before ADR-0036 had replicas and failovers of single slots.
    #[test]
    fn the_log_of_an_older_version_is_understood() {
        let replica = |node: &str, slots: &[u16]| ConfigCmd::AssignReplica {
            node: node.to_owned(),
            slots: slots.to_vec(),
        };
        let promoted = |slots: &[u16], node: &str| ConfigCmd::PromoteReplica {
            slots: slots.to_vec(),
            new_primary: node.to_owned(),
        };
        // ID2 is named for a slot that nobody has (without effect) and for some of the slots of ID0. ID0 is
        // named for a slot of ID1: that was possible, and cost it its own data.
        let mut log = vec![
            assign(ID0, &[0, 1, 2]),
            assign(ID1, &[5]),
            replica(ID2, &[9]),
            replica(ID2, &[8, 1, 2]),
            replica(ID0, &[5]),
        ];
        let [map0, _, map2] = three_views(&log);
        assert_eq!(primaries(&map0), ["-", "-", ID0]);
        assert!(map2.copies(0) && map2.copies(1) && !map2.copies(5));

        // Some slots change hands: both have slots now.
        log.push(promoted(&[1, 2], ID2));
        let [map0, _, map2] = three_views(&log);
        assert_eq!(primaries(&map0), ["-", "-", "-"]);
        assert!(map0.owns(0) && map2.owns(1) && map2.owns(2));

        // The last one too: the old owner has nothing left, and copies the new one.
        log.push(promoted(&[0], ID2));
        log.push(promoted(&[0, 1, 2], ID2));
        let [map0, _, map2] = three_views(&log);
        assert_eq!(primaries(&map0), [ID2, "-", "-"]);
        assert!(map0.copies(0) && map0.copies(2) && !map0.copies(5));
        assert!(map2.owns(0) && map2.owns(1) && map2.owns(2));
    }

    fn move_slots(slots: &[u16], from: Option<&str>, to: &str) -> ConfigCmd {
        let its = SlotMove {
            slots: slots.to_vec(),
            from: from.map(str::to_owned),
            to: to.to_owned(),
        };
        ConfigCmd::MoveSlots { moves: vec![its] }
    }

    #[test]
    fn a_slot_belongs_to_its_old_node_until_it_is_at_the_new_one() {
        let owners = |maps: &[Arc<SlotMap>; 3], slot| maps.each_ref().map(|map| map.owns(slot));
        let mut log = vec![assign(ID0, &[7, 8]), move_slots(&[7, 8], Some(ID0), ID1)];
        let maps = three_views(&log);
        assert_eq!(owners(&maps, 7), [true, false, false]);
        let since = maps[0].current_epoch();
        let on_their_way = BTreeMap::from([(7, since), (8, since)]);
        assert_eq!(maps[0].departures_to(ID1), on_their_way);
        assert_eq!(maps[1].arrivals()[ID0], on_their_way);
        assert!(maps[2].own_moves().is_empty());

        // One arrives, and the other one stays.
        let hand_over = |run, as_of| ConfigCmd::HandOverSlots {
            slots: vec![7],
            from: ID0.to_owned(),
            to: ID1.to_owned(),
            run,
            as_of,
        };
        log.push(hand_over(9, since));
        log.push(serves(ID0, 9));
        log.push(hand_over(8, since));
        log.push(hand_over(9, since - 1));
        let maps = three_views(&log);
        assert_eq!(owners(&maps, 7), [true, false, false]);
        log.push(hand_over(9, since));
        log.push(ConfigCmd::KeepSlots { slots: vec![7, 8] });
        // This comes too late. Whoever has ordered it did not know that the slot was somewhere else by then.
        log.push(move_slots(&[7], Some(ID0), ID2));
        let maps = three_views(&log);
        assert_eq!(owners(&maps, 7), [false, true, false]);
        assert_eq!(owners(&maps, 8), [true, false, false]);
        assert!(maps.iter().all(|map| map.own_moves().is_empty()));
    }

    #[test]
    fn all_slots_of_one_entry_begin_to_move_or_none_of_them() {
        let moves = |moves: [(u16, &str); 2]| {
            let moves = moves.map(|(slot, to)| SlotMove {
                slots: vec![slot],
                from: None,
                to: to.to_owned(),
            });
            ConfigCmd::MoveSlots {
                moves: moves.to_vec(),
            }
        };
        let mut log = vec![assign(ID0, &[7]), assign(ID1, &[8])];
        // Nobody has the slot 9.
        log.push(moves([(7, ID2), (9, ID2)]));
        let maps = three_views(&log);
        assert!(maps.iter().all(|map| map.own_moves().is_empty()));

        log.push(moves([(7, ID2), (8, ID0)]));
        let maps = three_views(&log);
        let since = maps[0].current_epoch();
        assert_eq!(maps[0].departures_to(ID2), BTreeMap::from([(7, since)]));
        assert_eq!(maps[1].departures_to(ID0), BTreeMap::from([(8, since)]));
        assert_eq!(maps[0].arriving_since(8), Some(since));
        assert_eq!(maps[2].arriving_since(7), Some(since));
    }

    #[test]
    fn all_nodes_know_what_has_come_of_a_change() {
        use ironcache_cluster::SlotMutError as Why;
        let id = str::to_owned;
        let add_slots = |node, slots: &[u16]| ConfigCmd::AddSlots {
            node: id(node),
            slots: slots.to_vec(),
        };
        let set_owner = |slot, node| ConfigCmd::SetSlotOwner {
            slot,
            node: id(node),
        };
        let release = |node| ConfigCmd::ReleaseSlots {
            node: id(node),
            slots: vec![9],
        };
        let hand_over = |run| ConfigCmd::HandOverSlots {
            slots: vec![7],
            from: id(ID0),
            to: id(ID1),
            run,
            as_of: 0,
        };
        let [remove, keep, unassign] = [
            ConfigCmd::RemoveNode { id: id(ID1) },
            ConfigCmd::KeepSlots {
                slots: vec![7, 8, 9],
            },
            ConfigCmd::UnassignSlots { slots: vec![9, 10] },
        ];
        let changes = [
            (assign(ID0, &[7, 8]), Ok(())),
            (assign("x", &[9]), Err(Why::UnknownNode(id("x")))),
            (add_slots(ID1, &[9, 7]), Err(Why::SlotBusy(7))),
            (add_slots(ID1, &[9]), Ok(())),
            (set_owner(9, "x"), Err(Why::UnknownNode(id("x")))),
            (set_owner(9, ID1), Ok(())),
            (move_slots(&[10], None, ID1), Err(Why::NobodysSlot(10))),
            (move_slots(&[7], None, ID1), Ok(())),
            (keep, Ok(())),
            (set_primary(ID1, ID0), Err(Why::ReplicaNotEmpty)),
            (set_primary(ID2, ID0), Ok(())),
            (move_slots(&[7], None, ID2), Err(Why::MoveToReplica)),
            (serves(ID1, 1), Err(Why::NobodyCopies(id(ID1)))),
            (serves(ID0, 5), Ok(())),
            (hand_over(4), Err(Why::ServesAgain(id(ID0)))),
            (hand_over(5), Ok(())),
            (fail_over(ID0, ID2), Err(Why::ServesAgain(id(ID0)))),
            (
                fail_over(ID1, ID2),
                Err(Why::NotItsReplica(id(ID2), id(ID1))),
            ),
            (fail_over_in(ID0, Some(5), ID2), Ok(())),
            // Somebody else has done the same a moment before.
            (fail_over_in(ID0, Some(5), ID2), Ok(())),
            (unassign, Ok(())),
            (release(ID1), Ok(())),
            (release("x"), Err(Why::UnknownNode(id("x")))),
            (set_address(ID1, 8001), Ok(())),
            (set_address("x", 8001), Err(Why::UnknownNode(id("x")))),
            // From the logs of older versions.
            (
                ConfigCmd::AssignReplica {
                    node: id(ID2),
                    slots: vec![7],
                },
                Err(Why::ReplicateSelf),
            ),
            (
                ConfigCmd::PromoteReplica {
                    slots: vec![7],
                    new_primary: id("x"),
                },
                Err(Why::UnknownNode(id("x"))),
            ),
            (ConfigCmd::SetSlotStable { slot: 7 }, Ok(())),
        ];
        let nodes = [(ID0, 7000), (ID1, 7001), (ID2, 7002)];
        for (me, port) in nodes {
            let mut sm = ConfigSm::new(Arc::new(SlotMap::empty_self(me, "127.0.0.1", port)));
            let outcomes = sm.outcomes();
            apply_all(&mut sm, 1, &nodes.map(|(id, port)| add(id, port)));
            assert_eq!(
                [1, 3, 4].map(|index| outcomes.of(index).is_some()),
                [true, true, false]
            );
            let mut index = 3;
            for (cmd, expected) in &changes {
                index += 1;
                sm.apply(&config_entry(index, cmd.clone()));
                assert_eq!(outcomes.of(index).as_ref(), Some(expected), "{cmd:?}");
            }

            // Only a node that has to go says something else than the others: it does not forget itself.
            sm.apply(&config_entry(index + 1, remove.clone()));
            let gone = (me != ID1).then_some(()).ok_or(Why::ForgetSelf);
            assert_eq!(outcomes.of(index + 1), Some(gone));
            // A command that no node of this version proposes, and an entry that is not about the slots.
            sm.apply(&config_entry(index + 2, add_slots(ID0, &[CLUSTER_SLOTS])));
            sm.apply(&LogEntry {
                term: 1,
                index: index + 3,
                payload: EntryPayload::Noop,
            });
            assert_eq!([2, 3].map(|n| outcomes.of(index + n)), [None, None]);
        }
    }

    /// A node is always in its own map. But as long as the others do not know it, nothing that is decided about it has an
    /// effect there, or it would have another idea of the cluster than all others.
    #[test]
    fn nothing_can_be_decided_about_a_node_that_is_no_member() {
        let id = str::to_owned;
        let slots = || vec![7];
        let hand_over = |from, to| ConfigCmd::HandOverSlots {
            slots: vec![5],
            from: id(from),
            to: id(to),
            run: 1,
            as_of: 9,
        };
        let remove = ConfigCmd::RemoveNode { id: id(ID0) };
        #[rustfmt::skip]
        let about_it = [
            remove.clone(),
            set_address(ID0, 8000),
            ConfigCmd::SetSlotOwner { slot: 7, node: id(ID0) },
            ConfigCmd::AddSlots { node: id(ID0), slots: slots() },
            ConfigCmd::ReleaseSlots { node: id(ID0), slots: slots() },
            assign(ID0, &[7]),
            move_slots(&[5], None, ID0),
            move_slots(&[5], Some(ID0), ID1),
            hand_over(ID0, ID1),
            hand_over(ID1, ID0),
            serves(ID0, 1),
            set_primary(ID0, ID1),
            set_primary(ID1, ID0),
            fail_over(ID0, ID1),
            fail_over(ID1, ID0),
            ConfigCmd::AssignReplica { node: id(ID0), slots: vec![5] },
            ConfigCmd::PromoteReplica { new_primary: id(ID0), slots: vec![5] },
        ];
        for was_member in [false, true] {
            let map = empty();
            let mut sm = ConfigSm::new(Arc::clone(&map));
            let outcomes = sm.outcomes();
            apply_all(&mut sm, 1, &[add(ID1, 7001), assign(ID1, &[5])]);
            if was_member {
                apply_all(&mut sm, 3, &[add(ID0, 7000), remove.clone()]);
            }
            let state = || (map.serialize_committed().split_off(8), map.role_number());
            let before = state();
            for (index, cmd) in (10..).zip(&about_it) {
                sm.apply(&config_entry(index, cmd.clone()));
                let unknown = Err(ironcache_cluster::SlotMutError::UnknownNode(id(ID0)));
                assert_eq!(outcomes.of(index), Some(unknown), "{cmd:?}");
                assert_eq!(state(), before, "{cmd:?}");
            }
            // As soon as it is let in, or back, it is one like all others.
            apply_all(&mut sm, 30, &[add(ID0, 7000), assign(ID0, &[7])]);
            assert!(map.owns(7) && !map.owns(5));
        }
    }

    #[test]
    fn what_each_node_once_noted_for_itself_does_not_count() {
        let log = [assign(ID0, &[7])];
        let (slot, src, dest) = (7, ID0.to_owned(), ID1.to_owned());
        let old = [
            ConfigCmd::SetSlotMigrating {
                slot,
                dest: dest.clone(),
            },
            ConfigCmd::SetSlotImporting { slot, src, dest },
            ConfigCmd::SetSlotStable { slot },
        ];
        let without = three_views(&log);
        for count in 1..=old.len() {
            let with = three_views(&[&log, &old[..count]].concat());
            for (with, without) in with.iter().zip(&without) {
                assert_eq!(with.current_epoch(), without.current_epoch() + count as u64);
                assert_eq!(with.migration_state(7), MigrationState::None);
                let state = [with, without].map(|map| map.serialize_committed().split_off(8));
                assert_eq!(state[0], state[1]);
            }
        }
    }

    /// A committed `UnassignSlots` clears the owner of each named slot (the inverse of AssignSlots;
    /// the committed analog of CLUSTER DELSLOTS / DELSLOTSRANGE / FLUSHSLOTS): a node that OWNED a
    /// slot loses it (`owns()` -> false, the slot becomes unassigned and drops from
    /// `slots_assigned`), it bumps the log-driven epoch once like every config entry, and it is
    /// IDEMPOTENT (re-applying clears an already-clear slot = a no-op, same map + same epoch delta).
    #[test]
    fn unassign_slots_clears_owner_bumps_epoch_and_is_idempotent() {
        let map = Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000));
        let mut sm = ConfigSm::new(Arc::clone(&map));
        apply_all(&mut sm, 1, &[add(ID0, 7000)]);

        // Self claims [0, 1, 2, 16383] (the boundary slot included).
        sm.apply(&config_entry(
            2,
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0, 1, 2, 16_383],
            },
        ));
        assert_eq!(map.slots_assigned(), 4);
        for slot in [0u16, 1, 2, 16_383] {
            assert!(map.owns(slot), "ID0 owns {slot} after AssignSlots");
        }
        assert_eq!(sm.config_epoch(), 2);

        // UN-assign a SUBSET (slots 1 and 16383): each loses its owner (owns() -> false, the slot
        // is unassigned), the untouched slots (0, 2) stay owned, and the epoch bumps once.
        sm.apply(&config_entry(
            3,
            ConfigCmd::UnassignSlots {
                slots: vec![1, 16_383],
            },
        ));
        assert!(!map.owns(1), "slot 1 is unassigned after UnassignSlots");
        assert!(
            !map.owns(16_383),
            "slot 16383 is unassigned after UnassignSlots"
        );
        assert!(map.owns(0), "slot 0 (not named) stays owned");
        assert!(map.owns(2), "slot 2 (not named) stays owned");
        assert_eq!(map.slots_assigned(), 2, "two slots remain assigned");
        assert_eq!(sm.config_epoch(), 3, "UnassignSlots bumps the epoch once");

        // IDEMPOTENT: re-applying the SAME UnassignSlots (clearing already-clear slots) leaves the
        // map identical; only the per-entry epoch advances (every committed entry does).
        sm.apply(&config_entry(
            4,
            ConfigCmd::UnassignSlots {
                slots: vec![1, 16_383],
            },
        ));
        assert!(
            !map.owns(1) && !map.owns(16_383),
            "still unassigned (no-op)"
        );
        assert!(
            map.owns(0) && map.owns(2),
            "0 and 2 still owned (untouched)"
        );
        assert_eq!(
            map.slots_assigned(),
            2,
            "idempotent re-apply: still 2 assigned"
        );
        assert_eq!(sm.config_epoch(), 4);
    }

    /// Two independent ConfigSms fed the IDENTICAL committed sequence (an AssignSlots then an
    /// UnassignSlots) converge to the same ownership projection: the node that owned the
    /// unassigned slot loses it, and BOTH nodes agree the slot is owned by NOBODY -- the
    /// linearizable-ownership property extended to the UN-assign leg.
    #[test]
    fn unassign_slots_converges_two_nodes() {
        let seq = [
            ConfigCmd::AddNode {
                id: ID0.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7000,
            },
            ConfigCmd::AddNode {
                id: ID1.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7001,
            },
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0, 5, 100],
            },
            ConfigCmd::AssignSlots {
                node: ID1.to_owned(),
                slots: vec![1, 2, 3],
            },
            // UN-assign one of ID0's slots and one of ID1's: each owner loses its slot.
            ConfigCmd::UnassignSlots { slots: vec![5, 2] },
        ];
        let map0 = Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000));
        let map1 = Arc::new(SlotMap::empty_self(ID1, "127.0.0.1", 7001));
        let mut sm0 = ConfigSm::new(Arc::clone(&map0));
        let mut sm1 = ConfigSm::new(Arc::clone(&map1));
        for (i, cmd) in seq.iter().enumerate() {
            let idx = i as u64 + 1;
            sm0.apply(&config_entry(idx, cmd.clone()));
            sm1.apply(&config_entry(idx, cmd.clone()));
        }
        assert_eq!(map0.current_epoch(), map1.current_epoch());
        // The unassigned slots (5, 2) are owned by NOBODY on BOTH nodes: the prior owner lost it
        // and no node claims it.
        assert!(
            !map0.owns(5),
            "node0: slot 5 (ID0's, unassigned) no longer owned"
        );
        assert!(!map1.owns(5), "node1: slot 5 unassigned");
        assert!(
            !map1.owns(2),
            "node1: slot 2 (ID1's, unassigned) no longer owned"
        );
        assert!(!map0.owns(2), "node0: slot 2 unassigned");
        // The untouched slots stay owned by their original owner on both views.
        assert!(
            map0.owns(0) && map0.owns(100),
            "node0 still owns its untouched slots"
        );
        assert!(
            map1.owns(1) && map1.owns(3),
            "node1 still owns its untouched slots"
        );
        // Both converge to the same assigned count (4 of the original 6 remain).
        assert_eq!(map0.slots_assigned(), map1.slots_assigned());
        assert_eq!(map0.slots_assigned(), 4);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The PRODUCTION config state machine (HA-4c): replay committed [`ConfigCmd`]s onto a
//! `SlotMap` shared with the live serve path.
//!
//! HA-3e proved the config state machine in the raft engine's own tests (`tests::ConfigSm`):
//! a [`StateMachine`] that drives an [`ironcache_cluster::SlotMap`] from the committed log so
//! every node converges to one identical ownership view. [`ConfigSm`] is that machine made
//! PRODUCTION-real and SHARED: instead of owning its `SlotMap` privately, it holds an
//! `Arc<SlotMap>` that is ALSO `ctx.cluster` on every shard. The single Raft control-plane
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
//! ## Epoch policy (mirrors HA-3e)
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

use ironcache_cluster::{CLUSTER_SLOTS, NodeEntry, SHORTEST_PATIENCE, SlotMap};
use ironcache_raft::{ConfigCmd, EntryPayload, FoundingNode, LogEntry, NodeId, StateMachine};

use crate::node_id_from_announce;

/// The production config state machine: drives the SHARED `Arc<SlotMap>` (which is also
/// `ctx.cluster` on every shard) from the committed log (HA-4c). See the module docs.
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

    /// A new cluster begins with these nodes, each with its slots.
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
        self.map.set_committed_epoch(self.epoch);
        // Mutation errors from the SlotMap are DETERMINISTIC across nodes (same map state +
        // same command), so swallowing them keeps every node's apply identical. The proposal
        // path validates a command's preconditions on the leader before proposing, so the
        // committed order never produces a spurious error (AddNode precedes any reference to
        // the node; ownership is moved away before a RemoveNode).
        match cmd {
            _ if !has_real_slots(cmd) => {}
            ConfigCmd::Form { nodes } => {
                // Whatever else has been decided was decided about a cluster that exists already.
                if self.epoch == 1 {
                    self.form(nodes);
                }
            }
            ConfigCmd::AddNode { id, host, port } => {
                // Idempotent: a node applying AddNode for its OWN id (already in its empty_self
                // table) is a no-op in the cluster crate.
                self.map.meet(NodeEntry {
                    id: id.as_str().into(),
                    host: host.as_str().into(),
                    port: *port,
                });
            }
            ConfigCmd::RemoveNode { id } => {
                let _ = self.map.forget(id);
            }
            ConfigCmd::SetSlotOwner { slot, node } => {
                let _ = self.map.set_slot_node(*slot, node);
            }
            ConfigCmd::AddSlots { node, slots } => {
                // Without effect if somebody else was faster.
                let _ = self.map.add_slots_to(node, slots);
            }
            ConfigCmd::AssignSlots { node, slots } => {
                let _ = self.map.give_slots(slots, node);
            }
            ConfigCmd::UnassignSlots { slots } => {
                // The inverse of AddSlots (the committed analog of CLUSTER DELSLOTS /
                // DELSLOTSRANGE / FLUSHSLOTS): clear each slot's owner so it is owned by NOBODY.
                // `clear_slot_owner` sets owner[slot]=UNASSIGNED and mine[slot]=false in LOCKSTEP
                // (the same invariant set_slot_node keeps), so a node that owned the slot loses it
                // (owns() -> false) and a node that did not is unaffected. NODE-RELATIVE is
                // automatic: every node clears the SAME slots from the shared committed map, so no
                // node id is carried. IDEMPOTENT: clearing an already-unassigned slot is a no-op,
                // so re-applying a committed entry yields the identical map.
                for &slot in slots {
                    self.map.clear_slot_owner(slot);
                }
            }
            ConfigCmd::SetPrimary { node, primary } => {
                let _ = self.map.set_primary(node, primary);
            }
            ConfigCmd::FailOver { from, to, run, .. } => {
                // The fence against two owners is exactly this apply: slots change hands in a failover ONLY
                // through the committed log. A node that has not applied it yet is behind, at an older epoch;
                // once it has, it owns nothing any more. Of two replicas that want to take over, the second one
                // finds that it is no replica of `from` any more, and nothing happens. The same is true if `from`
                // was started again and serves by now, which the replica had not heard.
                let _ = self.map.fail_over(from, to, *run);
            }
            ConfigCmd::Serves {
                node,
                run,
                patience,
            } => {
                // Without effect if a replica was faster.
                let _ = self.map.serves(node, *run, *patience);
            }
            ConfigCmd::AssignReplica { node, slots } => {
                // From the log of an older version: a replica of single slots. It copies their owner now.
                let owner = slots.iter().find_map(|&slot| self.map.owner_id(slot));
                if let Some(owner) = owner {
                    let _ = self.map.set_primary(node, &owner);
                }
            }
            ConfigCmd::PromoteReplica { slots, new_primary } => {
                // From the log of an older version: a failover of single slots. Whoever had them becomes the
                // replica of the new owner, unless it has other slots left (that is refused).
                let owners: BTreeSet<Box<str>> = slots
                    .iter()
                    .filter_map(|&slot| self.map.owner_id(slot))
                    .collect();
                let _ = self.map.give_slots(slots, new_primary);
                for owner in owners {
                    let _ = self.map.set_primary(&owner, new_primary);
                }
            }
            ConfigCmd::SetSlotMigrating { slot, dest } => {
                // HA-6 SOURCE-side: tag the slot MIGRATING toward `dest`. Because committed
                // ConfigCmds apply on EVERY node, the tag must be NODE-RELATIVE: ONLY the slot's
                // current OWNER (the SOURCE) carries a MIGRATING tag (a non-owner is not the source
                // and must not show MIGRATING -- otherwise a later SetSlotImporting on the same node
                // would clobber it, or a non-source would wrongly ASK). `owns()` is the node-relative
                // discriminator. Writes the parallel migration arrays only, NOT the owner bitmap, so
                // owns() is unchanged. Deterministic + idempotent; the unknown-node error is swallowed
                // (the leader proposes AddNode{dest} first, so the committed order never errors).
                if self.map.owns(*slot) {
                    let _ = self.map.set_migrating(*slot, dest);
                }
            }
            ConfigCmd::SetSlotImporting { slot, src, dest } => {
                // HA-6 DESTINATION-side: tag the slot IMPORTING from `src` on EXACTLY the `dest`
                // node. NODE-RELATIVE: a committed ConfigCmd applies on EVERY node, so the tag must
                // be set only where THIS node IS the destination. The discriminator is
                // `is_self(dest)` (an endpoint compare against `me()`, mirroring `set_slot_node`
                // so the dual announce-id / synth-id identity is handled), NOT
                // `!owns()`: in an N>=3 cluster a BYSTANDER (a third node that is neither `src` nor
                // `dest`) is ALSO a non-owner, so the old `!owns()` form tagged IT importing too --
                // which, combined with a leaked one-shot ASKING, would serve a key on a wrong-owner
                // node. Gating on the dest tags EXACTLY the one importer. Writes the parallel arrays
                // only; owns() unchanged -- ownership stays with `src` until the committed FLIP.
                // Deterministic + idempotent; the unknown-node error is swallowed (the leader
                // proposes AddNode{src} first, so the committed order never errors). MIGRATING stays
                // gated on owns() (uniquely the source), so it needs no dest.
                if self.map.is_self(dest) {
                    let _ = self.map.set_importing(*slot, src);
                }
            }
            ConfigCmd::SetSlotStable { slot } => {
                // HA-6: clear the slot's migration state (the abort path; a committed FLIP clears
                // it on its own via set_slot_node). Idempotent; node-relative clears are harmless.
                self.map.clear_migration(*slot);
            }
            ConfigCmd::SetConfigEpoch(_epoch) => {
                // The Raft-driven config epoch is the log-driven counter above; the SlotMap's
                // own (Redis-client) epoch is not used for the linearizable-ownership property.
            }
        }
        self.show();
    }

    fn snapshot(&self) -> Vec<u8> {
        // HA-3c (Raft section 7): serialize the applied config state -- the SHARED SlotMap's
        // committed view (node table, owner / migration per slot, primaries, epoch) plus this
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
        // HA-3c: the inverse of `snapshot`. Restore the log-driven epoch counter (the leading 8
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

/// Whether all these slots exist. Where a command gives slots to a node, the map itself leaves out the ones that do not.
fn has_real_slots(cmd: &ConfigCmd) -> bool {
    let is_real = |slot: &u16| *slot < CLUSTER_SLOTS;
    match cmd {
        ConfigCmd::SetSlotMigrating { slot, .. }
        | ConfigCmd::SetSlotImporting { slot, .. }
        | ConfigCmd::SetSlotStable { slot } => is_real(slot),
        ConfigCmd::AddSlots { slots, .. }
        | ConfigCmd::UnassignSlots { slots }
        | ConfigCmd::AssignReplica { slots, .. }
        | ConfigCmd::PromoteReplica { slots, .. } => slots.iter().all(is_real),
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
    use ironcache_raft::LogEntry;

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

        // AddNode a peer, then self claims [0, 2], then flip slot 1 to the peer.
        sm.apply(&config_entry(
            2,
            ConfigCmd::AddNode {
                id: ID1.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7001,
            },
        ));
        sm.apply(&config_entry(
            3,
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0, 1, 2],
            },
        ));
        sm.apply(&config_entry(
            4,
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
        // Three Config entries applied -> log-driven epoch 3, published into the map.
        assert_eq!(sm.config_epoch(), 3);
        assert_eq!(map.current_epoch(), 3);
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
        sm.apply(&config_entry(1, assign(ID0, &[16_383, 16_384, 20_000])));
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
        let nodes = [add(ID1, 7001), add(ID2, 7002), assign(ID0, &[0])];
        apply_all(&mut sm, 1, &nodes);
        assert!(!sm.has_replicas());
        apply_all(&mut sm, 4, &[set_primary(ID1, ID0)]);
        assert!(sm.has_replicas());

        for (cmd, is_mine) in [
            (fail_over(ID0, ID1), true),
            (fail_over(ID2, ID1), false),
            (set_primary(ID0, ID1), false),
        ] {
            assert_eq!(sm.replaces_me(&config_entry(5, cmd)), is_mine);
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
        assert_eq!(shared.current_epoch(), 6);

        // From now on it shows everything at once.
        sm.apply(&config_entry(7, fail_over(ID1, ID0)));
        assert!(shared.owns(0) && !shared.copies(0));
        assert_eq!(primaries(&shared), ["-", ID0, "-"]);
        assert_eq!(shared.current_epoch(), 7);
        assert!(Arc::ptr_eq(sm.map(), &shared));
    }

    /// In the end there is no difference between a map that was held back and one that was not, also if the first part
    /// of the log is only there as a snapshot.
    #[test]
    fn a_map_that_was_held_back_is_the_same_in_the_end() {
        use ironcache_cluster::MigrationState;
        let log = [
            add(ID1, 7001),
            add(ID2, 7002),
            assign(ID0, &[0, 1, 2]),
            assign(ID1, &[3, 4, 5]),
            set_primary(ID2, ID1),
            ConfigCmd::SetSlotImporting {
                slot: 4,
                src: ID1.to_owned(),
                dest: ID0.to_owned(),
            },
            ConfigCmd::SetSlotMigrating {
                slot: 1,
                dest: ID1.to_owned(),
            },
            ConfigCmd::UnassignSlots { slots: vec![2] },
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
            assert_eq!(shared.migration_state(1), MigrationState::Migrating);
            assert_eq!(shared.migration_state(4), MigrationState::Importing);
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
        let (src, dest) = (ID1.to_owned(), ID0.to_owned());
        let commands = [
            ConfigCmd::SetSlotMigrating {
                slot,
                dest: src.clone(),
            },
            ConfigCmd::SetSlotImporting { slot, src, dest },
            ConfigCmd::SetSlotStable { slot },
            ConfigCmd::UnassignSlots {
                slots: vec![slot, u16::MAX],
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
        assert_eq!(map.current_epoch(), 10);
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
        apply_all(&mut sm, 5, &others);
        assert!(!sm.is_shown(), "this says nothing about it");
        // A replica that has not heard yet that it is back.
        let late = fail_over_in(ID0, Some(1), ID1);
        apply_all(&mut sm, 8, &[serves(ID0, 2), late]);
        assert!(sm.is_shown() && shared.owns(0) && shared.owns(1));
        assert_eq!((shared.run_of(ID0), shared.current_epoch()), (Some(2), 9));
        // Whatever comes now is shown at once, also if somebody says that this node serves with another run.
        apply_all(&mut sm, 10, &[serves(ID0, 1)]);
        assert!(sm.is_shown() && shared.is_unknown_as(2) && shared.owns(0));

        // The replica has more, or has not waited any longer.
        let (mut sm, shared) = a_primary_that_is_back();
        let newer = fail_over_in(ID0, Some(1), ID1);
        apply_all(&mut sm, 5, &[newer, serves(ID0, 2)]);
        assert!(sm.is_shown() && shared.copies(0) && !shared.owns(0));
        assert_eq!(primaries(&shared), [ID1, "-", "-"]);

        // There is no replica any more.
        let (mut sm, shared) = a_primary_that_is_back();
        apply_all(&mut sm, 5, &[ConfigCmd::RemoveNode { id: ID1.to_owned() }]);
        assert!(sm.is_shown() && shared.owns(0));

        // All of it can also come as a snapshot of another node.
        let other = Arc::new(SlotMap::empty_self(ID1, "127.0.0.1", 7001));
        let mut its = ConfigSm::new(other);
        let log = [
            add(ID0, 7000),
            assign(ID0, &[5]),
            set_primary(ID1, ID0),
            serves(ID0, 1),
        ];
        apply_all(&mut its, 1, &log);
        let (mut sm, shared) = a_primary_that_is_back();
        sm.restore(&its.snapshot());
        assert!(!sm.is_shown() && sm.map().owns(5));
        apply_all(&mut its, 5, &[serves(ID0, 2)]);
        sm.restore(&its.snapshot());
        assert!(sm.is_shown() && shared.owns(5) && !shared.owns(0));
    }

    #[test]
    fn a_node_without_replicas_serves_as_soon_as_it_has_caught_up() {
        let (mut sm, shared) = started_as(1);
        apply_all(&mut sm, 1, &[add(ID1, 7001), assign(ID0, &[0])]);
        sm.caught_up();
        assert!(sm.is_shown() && shared.owns(0));
        // When it gets its first replica, it goes on like that.
        apply_all(&mut sm, 3, &[set_primary(ID1, ID0)]);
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

    /// HA-6: SetSlotMigrating / SetSlotImporting / SetSlotStable drive the parallel migration
    /// arrays (NOT owns()), each bumps the log-driven epoch once, and SetSlotStable / the FLIP clear
    /// the state. The SOURCE owns the slot throughout MIGRATING; the committed FLIP (SetSlotOwner)
    /// transfers ownership AND clears the migration in one apply.
    #[test]
    fn migration_setslot_drives_state_without_touching_owns_and_flip_clears_it() {
        use ironcache_cluster::MigrationState;
        // Node ID0's view (self == ID0): ID0 OWNS [0]; ID1 is the migration DEST.
        let map = Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000));
        let mut sm = ConfigSm::new(Arc::clone(&map));
        sm.apply(&config_entry(
            1,
            ConfigCmd::AddNode {
                id: ID1.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7001,
            },
        ));
        sm.apply(&config_entry(
            2,
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0],
            },
        ));
        assert!(map.owns(0));
        assert_eq!(map.migration_state(0), MigrationState::None);
        let epoch_before = sm.config_epoch();

        // MIGRATING 0 -> ID1: tagged MIGRATING, but ID0 STILL OWNS (owns() unchanged); epoch +1.
        sm.apply(&config_entry(
            3,
            ConfigCmd::SetSlotMigrating {
                slot: 0,
                dest: ID1.to_owned(),
            },
        ));
        assert_eq!(map.migration_state(0), MigrationState::Migrating);
        assert!(map.owns(0), "MIGRATING must not change owns()");
        assert_eq!(
            map.migration_peer_endpoint(0),
            Some(("127.0.0.1".to_owned(), 7001))
        );
        assert_eq!(sm.config_epoch(), epoch_before + 1);

        // THE FLIP (SetSlotOwner 0 -> ID1): ownership transfers AND migration clears in one apply.
        sm.apply(&config_entry(
            4,
            ConfigCmd::SetSlotOwner {
                slot: 0,
                node: ID1.to_owned(),
            },
        ));
        assert!(
            !map.owns(0),
            "the FLIP transfers ownership away from the source"
        );
        assert_eq!(
            map.migration_state(0),
            MigrationState::None,
            "the committed FLIP clears the migration state (no stale ASK)"
        );
        assert_eq!(sm.config_epoch(), epoch_before + 2);

        // SetSlotStable on a fresh slot (the abort path): IMPORTING then STABLE clears. This sm's
        // self is ID0, so dest = ID0 makes THIS node the importer (Finding 2: only the dest tags).
        sm.apply(&config_entry(
            5,
            ConfigCmd::SetSlotImporting {
                slot: 5,
                src: ID1.to_owned(),
                dest: ID0.to_owned(),
            },
        ));
        assert_eq!(map.migration_state(5), MigrationState::Importing);
        sm.apply(&config_entry(6, ConfigCmd::SetSlotStable { slot: 5 }));
        assert_eq!(map.migration_state(5), MigrationState::None);
        assert_eq!(sm.config_epoch(), epoch_before + 4);
    }

    /// HA-6: two independent ConfigSms (the SOURCE's view and the DEST's view) fed the IDENTICAL
    /// committed migration+FLIP sequence converge so EXACTLY ONE node owns the slot and NEITHER has
    /// a lingering migration tag -- the linearizable-ownership property across a slot migration.
    #[test]
    fn migration_then_flip_converges_to_one_owner_across_nodes() {
        use ironcache_cluster::MigrationState;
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
                slots: vec![42],
            },
            // SOURCE (ID0) MIGRATING 42 -> DEST (ID1).
            ConfigCmd::SetSlotMigrating {
                slot: 42,
                dest: ID1.to_owned(),
            },
            // DEST (ID1) IMPORTING 42 from SOURCE (ID0): dest = ID1, so ONLY map1 (self == ID1)
            // tags IMPORTING; map0 (the source) does not (Finding 2: only the dest is tagged).
            ConfigCmd::SetSlotImporting {
                slot: 42,
                src: ID0.to_owned(),
                dest: ID1.to_owned(),
            },
            // THE FLIP: ownership transfers to ID1 (clears migration on both nodes' apply).
            ConfigCmd::SetSlotOwner {
                slot: 42,
                node: ID1.to_owned(),
            },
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
        // EXACTLY ONE owner (the new owner ID1); the old owner ID0 lost it.
        assert!(!map0.owns(42), "old owner ID0 lost the slot after the FLIP");
        assert!(map1.owns(42), "new owner ID1 owns the slot after the FLIP");
        // No lingering migration tag on EITHER node (the FLIP cleared it on both).
        assert_eq!(map0.migration_state(42), MigrationState::None);
        assert_eq!(map1.migration_state(42), MigrationState::None);
        // Both nodes resolve MOVED to the SAME endpoint (ID1, port 7001) for a stale client.
        assert_eq!(map0.moved_target(42), map1.moved_target(42));
        assert_eq!(map0.moved_target(42), Some(("127.0.0.1".to_owned(), 7001)));
    }

    /// HA-6 Finding 2: in an N>=3 cluster, `SetSlotImporting { src, dest }` tags IMPORTING on EXACTLY
    /// the `dest` node and on NO bystander. SOURCE = ID0 (owner), DEST = ID1, BYSTANDER = ID2 (a third
    /// node that owns nothing here and is NOT the dest). All three apply the SAME committed sequence.
    /// Only the DEST records IMPORTING; the bystander (also a non-owner, which the old `!owns()` gate
    /// wrongly tagged) records NONE. The source keeps its MIGRATING tag.
    #[test]
    fn set_slot_importing_tags_only_the_dest_not_a_bystander() {
        use ironcache_cluster::MigrationState;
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
            ConfigCmd::AddNode {
                id: ID2.to_owned(),
                host: "127.0.0.1".to_owned(),
                port: 7002,
            },
            // SOURCE (ID0) owns the slot.
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![7],
            },
            // SOURCE MIGRATING toward DEST (ID1).
            ConfigCmd::SetSlotMigrating {
                slot: 7,
                dest: ID1.to_owned(),
            },
            // DEST IMPORTING from SOURCE: dest == ID1. ONLY ID1 must tag IMPORTING; ID2 (a bystander
            // non-owner) must NOT, even though `!owns(7)` is true for it.
            ConfigCmd::SetSlotImporting {
                slot: 7,
                src: ID0.to_owned(),
                dest: ID1.to_owned(),
            },
        ];
        // One ConfigSm per node, each with its OWN self identity, all fed the identical committed log.
        let map_src = Arc::new(SlotMap::empty_self(ID0, "127.0.0.1", 7000));
        let map_dest = Arc::new(SlotMap::empty_self(ID1, "127.0.0.1", 7001));
        let map_bystander = Arc::new(SlotMap::empty_self(ID2, "127.0.0.1", 7002));
        let mut sm_src = ConfigSm::new(Arc::clone(&map_src));
        let mut sm_dest = ConfigSm::new(Arc::clone(&map_dest));
        let mut sm_bystander = ConfigSm::new(Arc::clone(&map_bystander));
        for (i, cmd) in seq.iter().enumerate() {
            let idx = i as u64 + 1;
            sm_src.apply(&config_entry(idx, cmd.clone()));
            sm_dest.apply(&config_entry(idx, cmd.clone()));
            sm_bystander.apply(&config_entry(idx, cmd.clone()));
        }
        // SOURCE: still owns + tagged MIGRATING (it is the source, gated on owns()).
        assert!(
            map_src.owns(7),
            "SOURCE still owns the slot during migration"
        );
        assert_eq!(
            map_src.migration_state(7),
            MigrationState::Migrating,
            "SOURCE is tagged MIGRATING"
        );
        // DEST: the ONE importer.
        assert!(!map_dest.owns(7), "DEST does not own the slot yet");
        assert_eq!(
            map_dest.migration_state(7),
            MigrationState::Importing,
            "DEST is tagged IMPORTING (it is the named dest)"
        );
        // BYSTANDER: a non-owner that is NOT the dest -> NO migration tag (the Finding 2 fix).
        assert!(!map_bystander.owns(7), "the bystander owns nothing here");
        assert_eq!(
            map_bystander.migration_state(7),
            MigrationState::None,
            "the bystander (a non-owner non-dest) must NOT be tagged IMPORTING"
        );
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

        // Self claims [0, 1, 2, 16383] (the boundary slot included).
        sm.apply(&config_entry(
            1,
            ConfigCmd::AssignSlots {
                node: ID0.to_owned(),
                slots: vec![0, 1, 2, 16_383],
            },
        ));
        assert_eq!(map.slots_assigned(), 4);
        for slot in [0u16, 1, 2, 16_383] {
            assert!(map.owns(slot), "ID0 owns {slot} after AssignSlots");
        }
        assert_eq!(sm.config_epoch(), 1);

        // UN-assign a SUBSET (slots 1 and 16383): each loses its owner (owns() -> false, the slot
        // is unassigned), the untouched slots (0, 2) stay owned, and the epoch bumps once.
        sm.apply(&config_entry(
            2,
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
        assert_eq!(sm.config_epoch(), 2, "UnassignSlots bumps the epoch once");

        // IDEMPOTENT: re-applying the SAME UnassignSlots (clearing already-clear slots) leaves the
        // map identical; only the per-entry epoch advances (every committed entry does).
        sm.apply(&config_entry(
            3,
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
        assert_eq!(sm.config_epoch(), 3);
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keys that a node still has although their slots are at another one.
//!
//! When a slot has moved, the old node still has all of its keys. When a move is called off, the new node has a part of them.
//! Nobody is served with those, but they need room, and they must not come back when the slot does.
//!
//! So all nodes note for each of them which slots that is about. It follows from the log, so it is the same on all, and a node
//! still knows it after a start, when it may have loaded an old snapshot of its data. The node itself then removes the keys as
//! soon as it has time ([`SlotMap::leftovers`]).
//!
//! This is only about keys that another node has as well. If somebody takes a slot away from a node (`CLUSTER DELSLOTS`), and
//! gives it to another one, that one has none of its keys. So nothing is noted then, and they stay where they are.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use ironcache_protocol::CLUSTER_SLOTS;

use crate::{NodeTable, SlotMap};

/// In place of the number of a change, if there was none.
pub(crate) const NEVER: u64 = u64::MAX;

impl NodeTable {
    /// These slots belong to the node at `node` now. So the keys that it has of them count.
    pub(crate) fn forget_leftovers(&mut self, node: usize, slots: &[u16]) {
        for name in self.own_names_of(node) {
            if let Some(its) = self.leftovers.get_mut(&name) {
                for slot in slots {
                    its.remove(slot);
                }
                if its.is_empty() {
                    self.leftovers.remove(&name);
                }
            }
        }
    }

    /// What was left over at the node at `node`. Nothing is any more.
    pub(crate) fn take_leftovers(&mut self, node: usize) -> BTreeSet<u16> {
        let names = self.own_names_of(node).into_iter();
        let its = names.filter_map(|name| self.leftovers.remove(&name));
        its.flatten().collect()
    }

    /// All ids of the server of the entry `node`.
    fn own_names_of(&self, node: usize) -> Vec<Box<str>> {
        self.names_of(node).into_iter().map(Box::from).collect()
    }

    /// Whatever the node at `node` still has of these slots is somewhere else as well.
    pub(crate) fn add_leftovers(&mut self, node: usize, slots: BTreeSet<u16>) {
        if !slots.is_empty() {
            let id = self.nodes[node].id.clone();
            self.leftovers.entry(id).or_default().extend(slots);
        }
    }
}

impl SlotMap {
    /// Whether another node has everything that this one still has of `slot`. One lock-free load.
    ///
    /// That is over before the slot belongs to this node again, or is about to move here. So whoever has seen one of those can
    /// write a key, and this does not say later that it can go.
    #[must_use]
    pub fn is_left_over(&self, slot: u16) -> bool {
        self.left_over[slot as usize].load(Ordering::Acquire) != NEVER
    }

    /// Those of these slots that are left over, and since which change. A replica has none: when a node becomes one, whatever it
    /// has goes, and then it does what its primary does.
    pub fn leftovers(&self, slots: impl Iterator<Item = u16>) -> Vec<(u16, u64)> {
        let since = |slot: u16| self.left_over[slot as usize].load(Ordering::Acquire);
        let all = slots.map(|slot| (slot, since(slot)));
        all.filter(|&(_, since)| since != NEVER).collect()
    }

    /// This node has no keys any more that were left over of `slot` since the change `since`. If it has got new ones since then,
    /// and has given them away again, it still has to remove those.
    pub fn note_removed(&self, slot: u16, since: u64) {
        let slot = &self.left_over[slot as usize];
        // If there is another number by now, it stays.
        let _ = slot.compare_exchange(since, NEVER, Ordering::AcqRel, Ordering::Acquire);
    }

    /// Whatever the node at `node` still has of `slot` is somewhere else as well. For whoever holds the lock, after the slot has
    /// changed ([`Self::is_left_over`]).
    pub(crate) fn note_leftover(&self, table: &mut NodeTable, node: usize, slot: u16) {
        table.add_leftovers(node, BTreeSet::from([slot]));
        let me = self.self_idx.load(Ordering::Acquire) as usize;
        if table.is_same(node, me) && self.is_not_expected(slot) {
            let since = self.current_epoch.load(Ordering::Acquire);
            self.left_over[slot as usize].store(since, Ordering::Release);
        }
    }

    /// Works out for each slot whether it is left over here, when this node has got another role, or a whole new state. For
    /// whoever holds the lock.
    pub(crate) fn note_leftovers(&self, table: &NodeTable) {
        let names = table.names_of(self.self_idx.load(Ordering::Acquire) as usize);
        let its = names.iter().filter_map(|name| table.leftovers.get(*name));
        let its: BTreeSet<u16> = its.flatten().copied().collect();
        let since = self.current_epoch.load(Ordering::Acquire);
        for slot in 0..CLUSTER_SLOTS {
            let is_left_over = its.contains(&slot) && self.is_not_expected(slot);
            let since = if is_left_over { since } else { NEVER };
            self.left_over[slot as usize].store(since, Ordering::Release);
        }
    }

    /// Whether `slot` neither belongs to this node nor is about to move here.
    fn is_not_expected(&self, slot: u16) -> bool {
        self.arriving_since(slot).is_none() && !self.owns(slot)
    }
}

/// The slots as runs of neighbours: the first and the last one of each.
pub(crate) fn runs_of(slots: &BTreeSet<u16>) -> Vec<(u16, u16)> {
    let mut runs: Vec<(u16, u16)> = Vec::new();
    for &slot in slots {
        match runs.last_mut() {
            Some((_, last)) if *last + 1 == slot => *last = slot,
            _ => runs.push((slot, slot)),
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::made_up_id;
    use crate::moves::tests::{Cluster, one_of_four};
    use crate::tests::{ID0, ID1, ID2, ID3, node};

    const NONE: [Vec<u16>; 4] = [const { Vec::new() }; 4];

    /// What each node has to remove.
    fn left(cluster: &Cluster) -> [Vec<u16>; 4] {
        cluster.0.each_ref().map(slots_left)
    }

    /// What it would be if the nodes were started again, each with an old snapshot of its data.
    fn left_after_a_start(cluster: &Cluster) -> [Vec<u16>; 4] {
        cluster.0.each_ref().map(|map| {
            let me = map.me();
            let restored = SlotMap::empty_self(&me.id, &me.host, me.port);
            restored.restore_committed(&map.serialize_committed());
            slots_left(&restored)
        })
    }

    fn slots_left(map: &SlotMap) -> Vec<u16> {
        let left = map.leftovers(0..CLUSTER_SLOTS).into_iter();
        let left: Vec<u16> = left.map(|(slot, _)| slot).collect();
        let is_left = (0..CLUSTER_SLOTS).filter(|&slot| map.is_left_over(slot));
        assert_eq!(is_left.collect::<Vec<u16>>(), left);
        left
    }

    /// These slots move from one node to another, with the changes from `epoch` to `epoch + 2`.
    fn hand_over(cluster: &Cluster, epoch: u64, slots: &[u16], (from, to): (&str, &str)) {
        cluster.change(epoch, |map| map.move_slots(&[(slots, None, to)]).unwrap());
        cluster.change(epoch + 1, |map| map.serves(from, epoch, 5000).unwrap());
        cluster.change(epoch + 2, |map| {
            map.hand_over_slots(slots, from, to, epoch, epoch).unwrap();
        });
    }

    #[test]
    fn the_old_node_has_to_remove_what_has_moved() {
        let cluster = Cluster::new();
        hand_over(&cluster, 1, &[5, 6, 9], (ID0, ID1));
        assert_eq!(left(&cluster), [vec![5, 6, 9], vec![], vec![], vec![]]);
        let zero = &cluster.0[0];
        assert_eq!(zero.leftovers(4..7), [(5, 3), (6, 3)]);

        // One comes back. The copy of it begins with removing what is there.
        cluster.change(4, |map| map.move_slots(&[(&[5], None, ID0)]).unwrap());
        assert_eq!(left(&cluster), [vec![6, 9], vec![], vec![], vec![]]);
        // Not after all. Now there may be a part of it.
        cluster.change(5, |map| map.keep_slots(&[5]));
        assert_eq!(zero.leftovers(4..7), [(5, 5), (6, 3)]);
        hand_over(&cluster, 6, &[5], (ID1, ID0));
        assert_eq!(left(&cluster), [vec![6, 9], vec![5], vec![], vec![]]);

        // If it is called off by somebody who has not heard that it has arrived, it is not left over.
        cluster.change(9, |map| map.keep_slots(&[5]));
        assert_eq!(left(&cluster), [vec![6, 9], vec![5], vec![], vec![]]);
        assert!(zero.owns(5));

        // When nothing is left over at a node any more, the state says nothing about it.
        cluster.change(10, |map| map.give_slots(&[6, 9], ID0).unwrap());
        assert_eq!(left(&cluster), [vec![], vec![5], vec![], vec![]]);
        let table = zero.table.lock().unwrap();
        assert!(table.leftovers.keys().map(|id| &**id).eq([ID1]));
    }

    #[test]
    fn a_node_has_to_remove_it_only_once() {
        let cluster = Cluster::new();
        hand_over(&cluster, 1, &[5, 6], (ID0, ID1));
        let zero = &cluster.0[0];
        zero.note_removed(5, 3);
        assert_eq!(slots_left(zero), [6]);
        // Not even if there is something new about another one, or another node gets another role.
        hand_over(&cluster, 4, &[7], (ID0, ID1));
        cluster.change(7, |map| map.set_primary(ID3, ID1).unwrap());
        assert_eq!(zero.leftovers(5..8), [(6, 3), (7, 6)]);

        // While it did that, one of them came, and was called off. It does not know whether it has removed all of that.
        cluster.change(8, |map| map.move_slots(&[(&[6], None, ID0)]).unwrap());
        cluster.change(9, |map| map.keep_slots(&[6]));
        zero.note_removed(6, 3);
        assert_eq!(zero.leftovers(5..8), [(6, 9), (7, 6)]);
        zero.note_removed(6, 9);
        zero.note_removed(7, 6);
        assert_eq!(left(&cluster), NONE);

        // And not if another node goes, or comes.
        cluster.change(10, |map| {
            let _ = map.forget(ID3);
        });
        cluster.change(11, |map| map.meet(node(ID3, "h3", 7003)));
        assert_eq!(left(&cluster), NONE);
    }

    #[test]
    fn the_new_node_has_to_remove_what_does_not_come_after_all() {
        type Change = fn(&SlotMap);
        let ways: [(Change, bool); 6] = [
            (|map| map.keep_slots(&[5]), true),
            (|map| map.move_slots(&[(&[5], None, ID0)]).unwrap(), true),
            (|map| map.move_slots(&[(&[5], None, ID2)]).unwrap(), true),
            (|map| map.give_slots(&[5], ID2).unwrap(), true),
            (|map| map.clear_slot_owners(&[5]), true),
            // This way it does not get everything, but it belongs to that node.
            (|map| map.give_slots(&[5], ID1).unwrap(), false),
        ];
        for (i, (change, is_left_over)) in ways.into_iter().enumerate() {
            let cluster = Cluster::new();
            cluster.change(1, |map| map.move_slots(&[(&[5, 6], None, ID1)]).unwrap());
            assert_eq!(left(&cluster), NONE);
            cluster.change(2, change);
            let its = if is_left_over { vec![5] } else { vec![] };
            assert_eq!(left(&cluster), [vec![], its, vec![], vec![]], "{i}");
        }
    }

    /// An operator may do such a thing when a node is gone for good.
    #[test]
    fn a_node_keeps_what_nobody_else_has() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.clear_slot_owners(&[5]));
        cluster.change(2, |map| map.add_slots_to(ID1, &[5]).unwrap());
        cluster.change(3, |map| map.give_slots(&[6], ID1).unwrap());
        assert_eq!(left(&cluster), NONE);

        // It has given one away and got it back in this way. From now on it is its own slot, whatever is in there.
        hand_over(&cluster, 4, &[7, 8, 9], (ID0, ID1));
        cluster.change(7, |map| map.clear_slot_owners(&[7, 8]));
        cluster.change(8, |map| map.add_slots_to(ID0, &[7]).unwrap());
        cluster.change(9, |map| map.give_slots(&[9], ID0).unwrap());
        assert_eq!(left(&cluster), [vec![8], vec![], vec![], vec![]]);
        // It is the same with one that has moved, there and back, or only there.
        hand_over(&cluster, 10, &[10, 11], (ID0, ID1));
        hand_over(&cluster, 13, &[10], (ID1, ID0));
        // So if nobody has them any more, each of them stays where it was last.
        cluster.change(16, |map| map.clear_slot_owners(&[7, 9, 10, 11]));
        let its = [vec![8, 11], vec![10], vec![], vec![]];
        assert_eq!(left(&cluster), its);
        assert_eq!(left_after_a_start(&cluster), its);

        // It gives one to an id that was made up for an address. Then it moves there itself, so it has this slot again.
        let made_up = &*made_up_id("h9", 7009);
        cluster.change(17, |map| map.meet(node(made_up, "h9", 7009)));
        hand_over(&cluster, 18, &[12], (ID0, made_up));
        assert!(cluster.0[0].is_left_over(12));
        cluster.change(21, |map| map.set_address(ID0, "h9", 7009).unwrap());
        assert!(cluster.0[0].owns(12));
        cluster.change(22, |map| map.clear_slot_owners(&[12]));
        assert_eq!(left(&cluster), its);
        assert_eq!(left_after_a_start(&cluster), its);
    }

    #[test]
    fn whoever_takes_the_place_of_a_node_removes_it_too() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.set_primary(ID3, ID0).unwrap());
        hand_over(&cluster, 2, &[5, 6], (ID0, ID1));
        assert_eq!(left(&cluster), [vec![5, 6], vec![], vec![], vec![]]);
        // The old one has removed everything before, but nobody knows that.
        for (slot, since) in cluster.0[0].leftovers(5..7) {
            cluster.0[0].note_removed(slot, since);
        }
        cluster.change(5, |map| map.serves(ID0, 11, 5000).unwrap());
        cluster.change(6, |map| map.fail_over(ID0, ID3, Some(11)).unwrap());
        assert_eq!(left(&cluster), [vec![], vec![], vec![], vec![5, 6]]);
        cluster.0[3].note_removed(5, 6);
        // Now the first one has a copy of what the other one has, so it is the same the other way round.
        hand_over(&cluster, 7, &[7], (ID3, ID1));
        cluster.change(10, |map| map.fail_over(ID3, ID0, Some(7)).unwrap());
        assert_eq!(left(&cluster), [vec![5, 6, 7], vec![], vec![], vec![]]);
    }

    /// It gets a copy of what its primary has, and all other keys go.
    #[test]
    fn a_node_that_becomes_a_replica_has_nothing_of_its_own() {
        let cluster = Cluster::new();
        hand_over(&cluster, 1, &[5, 6], (ID0, ID3));
        hand_over(&cluster, 4, &[5, 6], (ID3, ID1));
        assert_eq!(left(&cluster), [vec![5, 6], vec![], vec![], vec![5, 6]]);
        cluster.change(7, |map| map.set_primary(ID3, ID2).unwrap());
        assert_eq!(left(&cluster), [vec![5, 6], vec![], vec![], vec![]]);
        cluster.change(8, |map| map.fail_over(ID2, ID3, None).unwrap());
        assert_eq!(left(&cluster), [vec![5, 6], vec![], vec![], vec![]]);
    }

    #[test]
    fn a_node_that_was_started_again_still_knows_it() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.set_primary(ID3, ID0).unwrap());
        hand_over(&cluster, 2, &[5, 6, 7, 9, 5460], (ID0, ID1));
        cluster.change(5, |map| map.move_slots(&[(&[6, 8], None, ID2)]).unwrap());
        cluster.change(6, |map| map.move_slots(&[(&[9], None, ID0)]).unwrap());
        cluster.change(7, |map| map.keep_slots(&[8]));
        let snapshot = cluster.0[1].serialize_committed();
        for (id, map) in [ID0, ID1, ID2, ID3].iter().zip(&cluster.0) {
            let me = map.me();
            let restored = SlotMap::empty_self(id, &me.host, me.port);
            restored.restore_committed(&snapshot);
            assert_eq!(slots_left(&restored), slots_left(map));
            assert_eq!(restored.serialize_committed(), snapshot);
            // Whatever it has removed by then may be there again.
            for (slot, since) in map.leftovers(0..CLUSTER_SLOTS) {
                map.note_removed(slot, since);
            }
            map.restore_committed(&snapshot);
            assert_eq!(slots_left(&restored), slots_left(map));
        }
        assert_eq!(slots_left(&cluster.0[0]), [5, 6, 7, 5460]);
        assert_eq!(slots_left(&cluster.0[2]), [8]);

        // The last node is forgotten, and so is what the first one has left there.
        cluster.change(8, |map| map.fail_over(ID0, ID3, Some(2)).unwrap());
        cluster.change(9, |map| {
            let all: Vec<u16> = (0..5461).collect();
            map.give_slots(&all, ID2).unwrap();
        });
        let (one, last) = (&cluster.0[1], &cluster.0[3]);
        assert_eq!(slots_left(last), [5, 6, 7, 9, 5460]);
        one.forget(ID3).unwrap();
        one.meet(last.me());
        last.restore_committed(&one.serialize_committed());
        assert!(slots_left(last).is_empty());
    }

    #[test]
    fn a_snapshot_that_makes_no_sense_changes_nothing() {
        let map = one_of_four(ID0);
        let without = map.serialize_committed();
        let mut table = map.table.lock().unwrap();
        table.add_leftovers(0, BTreeSet::from([5, 6, 7, 9]));
        table.add_leftovers(1, BTreeSet::from([16383]));
        drop(table);
        let all = map.serialize_committed();
        let restored = one_of_four(ID0);
        for length in without.len()..all.len() {
            restored.restore_committed(&all[..length]);
            assert_eq!(restored.serialize_committed(), without, "{length}");
        }
        // The first run of the first node: what stands before it is its length, the id, and the number of runs.
        let run = without.len() + 8 + 40 + 8;
        assert_eq!(all[run..run + 8], [5, 0, 7, 0, 9, 0, 9, 0]);
        let backwards = (run, [7, 0, 5, 0]);
        let into_the_next = (run, [5, 0, 9, 0]);
        let too_far = (run + 4, [9, 0, 0, 64]);
        for (at, wrong) in [backwards, into_the_next, too_far] {
            let mut odd = all.clone();
            odd[at..at + 4].copy_from_slice(&wrong);
            restored.restore_committed(&odd);
            assert_eq!(restored.serialize_committed(), without, "{wrong:?}");
        }
        restored.restore_committed(&all);
        assert_eq!(slots_left(&restored), Vec::<u16>::new(), "they are its own");
        assert_eq!(restored.serialize_committed(), all);
    }

    #[test]
    fn neighbours_are_one_run() {
        let runs = |slots: &[u16]| runs_of(&slots.iter().copied().collect());
        assert_eq!(runs(&[]), []);
        assert_eq!(runs(&[0]), [(0, 0)]);
        assert_eq!(
            runs(&[3, 1, 2, 5, 16383, 16382]),
            [(1, 3), (5, 5), (16382, 16383)]
        );
    }
}

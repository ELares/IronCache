// SPDX-License-Identifier: MIT OR Apache-2.0
//! Slots that are about to move from one node to another, in a cluster whose nodes decide together.
//!
//! All of them know the same about it: which slots, and to which node. The node that has such a slot goes on serving
//! it, alone, until the nodes agree that it belongs to the other one. Meanwhile that one copies its keys.
//!
//! Without Raft, nobody knows what the others do. There, each node has a note of its own for a slot
//! ([`SlotMap::migration_state`]), as in Redis.
//!
//! **Which move it is.** Somebody may call a move off, and begin again a moment later. In between, the node that copies
//! the slot has missed something, but if it only looked at the slot now and then, it would not know. So each move has a
//! number: that of the change of the cluster ([`SlotMap::current_epoch`]) since which the slot is about to move from this
//! owner to that node. A later move has a greater one.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use crate::leftovers::NEVER;
use crate::{CLUSTER_SLOTS, NodeEntry, NodeTable, SlotMap, SlotMutError, UNASSIGNED};

/// A slot is about to move. It always has an owner, and that is another node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Move {
    /// The id of the node that gets the slot.
    pub(crate) to: Box<str>,
    /// The number of the change since which that is so.
    pub(crate) since: u64,
}

/// Slots that are to move, the id of the node that has them, and that of the node that gets them ([`SlotMap::move_slots`]).
pub type SlotsTo<'a> = (&'a [u16], Option<&'a str>, &'a str);

/// A slot that is about to come to this node, or to leave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnMove {
    /// The slot.
    pub slot: u16,
    /// Whether it comes to this node. Otherwise this node has it, and is about to lose it.
    pub is_arriving: bool,
    /// The other node.
    pub other: NodeEntry,
}

impl SlotMap {
    /// Since which change `slot` is about to move to this node. `None`: it is not, or it is here already. This takes no
    /// lock.
    #[must_use]
    pub fn arriving_since(&self, slot: u16) -> Option<u64> {
        let since = self.arriving[slot as usize].load(Ordering::Acquire);
        // When it arrives, it first belongs to this node, and after that it is not about to come any more.
        (since != NEVER && !self.owns(slot)).then_some(since)
    }

    /// All slots that are about to move to this node. This takes no lock.
    #[must_use]
    pub fn arriving_slots(&self) -> BTreeSet<u16> {
        let is_arriving = |slot: &u16| self.arriving_since(*slot).is_some();
        (0..CLUSTER_SLOTS).filter(is_arriving).collect()
    }

    /// The slots that are about to move to this node: for the id of each node that has some of them now these slots,
    /// and since which change that is so.
    #[must_use]
    pub fn arrivals(&self) -> BTreeMap<Box<str>, BTreeMap<u16, u64>> {
        let mut arrivals: BTreeMap<Box<str>, BTreeMap<u16, u64>> = BTreeMap::new();
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let my_names = table.names_of(self.self_idx.load(Ordering::Acquire) as usize);
        let its = table.moves.iter();
        for (&slot, its) in its.filter(|(_, its)| my_names.contains(&&*its.to)) {
            let owner = self.owner[slot as usize].load(Ordering::Acquire);
            if let Some(from) = table.nodes.get(owner as usize) {
                let slots = arrivals.entry(from.id.clone()).or_default();
                slots.insert(slot, its.since);
            }
        }
        arrivals
    }

    /// The slots of this node that are about to move to other ones: for the id of each of those these slots, and since
    /// which change that is so.
    #[must_use]
    pub fn departures(&self) -> BTreeMap<Box<str>, BTreeMap<u16, u64>> {
        let mut departures: BTreeMap<Box<str>, BTreeMap<u16, u64>> = BTreeMap::new();
        let table = self.table.lock().expect("slot-map node lock poisoned");
        for (&slot, its) in table.moves.iter().filter(|&(&slot, _)| self.owns(slot)) {
            let slots = departures.entry(its.to.clone()).or_default();
            slots.insert(slot, its.since);
        }
        departures
    }

    /// Those of them that are about to move to the node `to`.
    #[must_use]
    pub fn departures_to(&self, to: &str) -> BTreeMap<u16, u64> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let Some(to) = table.position(to) else {
            return BTreeMap::new();
        };
        let its_names = table.names_of(to);
        let moves = table.moves.iter();
        let its = moves.filter(|&(&slot, its)| self.owns(slot) && its_names.contains(&&*its.to));
        its.map(|(&slot, its)| (slot, its.since)).collect()
    }

    /// All ids of the node with this one. That can be two if it has got one from somebody who did not know its own
    /// (a `CLUSTER MEET` without Raft, or in version 0.1.0). It is none if nobody knows this one.
    #[must_use]
    pub fn names_of(&self, id: &str) -> Vec<Box<str>> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let names = table.position(id).map(|node| table.names_of(node));
        names.into_iter().flatten().map(Box::from).collect()
    }

    /// The id of the node that `slot` is about to move to.
    #[must_use]
    pub fn destination_of(&self, slot: u16) -> Option<Box<str>> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        table.moves.get(&slot).map(|its| its.to.clone())
    }

    /// For each slot that is about to move the id of the node that gets it.
    pub(crate) fn destinations(&self) -> BTreeMap<u16, Box<str>> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let moves = table.moves.iter();
        moves.map(|(&slot, its)| (slot, its.to.clone())).collect()
    }

    /// All slots that are about to come to this node or to leave it, in order. Without Raft, these are the ones that this
    /// node has a note of ([`Self::migration_state`]).
    #[must_use]
    pub fn own_moves(&self) -> Vec<OwnMove> {
        let mut own = Vec::new();
        let mut add = |slot: u16, is_arriving: bool, other: Option<&NodeEntry>| {
            own.extend(other.cloned().map(|other| OwnMove {
                slot,
                is_arriving,
                other,
            }));
        };
        let table = self.table.lock().expect("slot-map node lock poisoned");
        for slot in 0..CLUSTER_SLOTS {
            if let Some((is_arriving, other)) = self.note_of(slot) {
                add(slot, is_arriving, table.nodes.get(other as usize));
            }
        }
        let my_names = table.names_of(self.self_idx.load(Ordering::Acquire) as usize);
        for (&slot, its) in &table.moves {
            if my_names.contains(&&*its.to) {
                let owner = self.owner[slot as usize].load(Ordering::Acquire);
                add(slot, true, table.nodes.get(owner as usize));
            } else if self.owns(slot) {
                let to = table.position(&its.to);
                add(slot, false, to.map(|to| &table.nodes[to]));
            }
        }
        own
    }

    /// Whether each of these slots is at the node `to` in the end: it is about to move there, or it is there and stays.
    #[must_use]
    pub fn are_going_to(&self, to: &str, slots: &[u16]) -> bool {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let Some(to) = table.position(to) else {
            return false;
        };
        let its_names = table.names_of(to);
        slots.iter().all(|slot| {
            if let Some(its) = table.moves.get(slot) {
                return its_names.contains(&&*its.to);
            }
            self.is_at(&table, *slot, to)
        })
    }

    /// From now on these slots are about to move. Those that are there already just stay, and a move that goes on already goes
    /// on. If the node that has them is named, they only move if that is right.
    ///
    /// # Errors
    ///
    /// Then nothing has changed, for none of them: [`SlotMutError::UnknownNode`], [`SlotMutError::MoveToReplica`],
    /// [`SlotMutError::NobodysSlot`], or [`SlotMutError::NotItsSlot`] if somebody else has a slot than was said.
    pub fn move_slots(&self, moves: &[SlotsTo<'_>]) -> Result<(), SlotMutError> {
        let mut table = self.table.lock().expect("slot-map node lock poisoned");
        let place_of = |&(slots, from, to): &SlotsTo<'_>| self.where_to(&table, slots, from, to);
        let places = moves.iter().map(place_of);
        let places: Vec<usize> = places.collect::<Result<_, _>>()?;
        let since = self.current_epoch.load(Ordering::Acquire);
        let mut are_over = Vec::new();
        for (&(slots, _, to), place) in moves.iter().zip(places) {
            for &slot in slots {
                let owner = self.owner[slot as usize].load(Ordering::Acquire);
                let before = if table.is_same(owner as usize, place) {
                    table.moves.remove(&slot)
                } else if (table.moves.get(&slot)).is_none_or(|its| *its.to != *to) {
                    let to = to.into();
                    table.moves.insert(slot, Move { to, since })
                } else {
                    None
                };
                are_over.extend(before.map(|its| (slot, its.to)));
            }
            self.note_moves(&table, slots.iter().copied());
        }
        for (slot, to) in are_over {
            self.has_not_arrived(&mut table, slot, &to);
        }
        self.forget_runs(&mut table);
        Ok(())
    }

    /// The place of the node `to` in the table, if these slots may move there.
    fn where_to(
        &self,
        table: &NodeTable,
        slots: &[u16],
        from: Option<&str>,
        to: &str,
    ) -> Result<usize, SlotMutError> {
        let to = table.find(to)?;
        if table.primary_of(to).is_some() {
            return Err(SlotMutError::MoveToReplica);
        }
        let from = from.map(|from| table.find(from)).transpose()?;
        for &slot in slots {
            let owner = self.owner[slot as usize].load(Ordering::Acquire);
            if owner == UNASSIGNED {
                return Err(SlotMutError::NobodysSlot(slot));
            }
            let is_of = |node: usize| table.is_same(owner as usize, node);
            if let Some(from) = from.filter(|&from| !is_of(from) && !is_of(to)) {
                let from = table.nodes[from].id.to_string();
                return Err(SlotMutError::NotItsSlot(slot, from));
            }
        }
        Ok(to)
    }

    /// These slots stay where they are, whatever somebody has said before. That is no error for those that were not about
    /// to move.
    pub fn keep_slots(&self, slots: &[u16]) {
        let mut table = self.table.lock().expect("slot-map node lock poisoned");
        self.end_moves(&mut table, slots);
    }

    /// The node `to` has everything that the node `from` has in these slots, and `from` does not serve them any more. So they
    /// belong to `to` from now on.
    ///
    /// `from` has said this itself, in its run `run`, about moves with numbers up to `as_of`. If somebody has called one of
    /// them off, or has begun it again, that slot stays where it is. And if `from` serves with another run by now, all of
    /// them do: it was started again, and has gone on with them.
    ///
    /// # Errors
    ///
    /// Then nothing has changed: [`SlotMutError::UnknownNode`], [`SlotMutError::ServesAgain`].
    pub fn hand_over_slots(
        &self,
        slots: &[u16],
        from: &str,
        to: &str,
        run: u64,
        as_of: u64,
    ) -> Result<(), SlotMutError> {
        let mut table = self.table.lock().expect("slot-map node lock poisoned");
        let (from, to) = (table.find(from)?, table.find(to)?);
        if table.run_of(from) != Some(run) {
            let from = table.nodes[from].id.to_string();
            return Err(SlotMutError::ServesAgain(from));
        }
        let its_names = table.names_of(to);
        let still_moves = |slot: &u16| {
            let its = table.moves.get(slot);
            self.is_at(&table, *slot, from)
                && its.is_some_and(|its| its_names.contains(&&*its.to) && its.since <= as_of)
        };
        let slots: Vec<u16> = slots.iter().copied().filter(still_moves).collect();
        let shares = self.shares(&table);
        for &slot in &slots {
            self.store_owner(slot as usize, to as u16, &shares);
        }
        table.forget_leftovers(to, &slots);
        self.end_moves(&mut table, &slots);
        for &slot in &slots {
            self.note_leftover(&mut table, from, slot);
        }
        Ok(())
    }

    /// These slots are not about to move any more. For whoever holds the lock; if they have arrived, that comes first
    /// ([`Self::arriving_since`]).
    pub(crate) fn end_moves(&self, table: &mut NodeTable, slots: &[u16]) {
        let mut is_any = false;
        for &slot in slots {
            if let Some(its) = table.moves.remove(&slot) {
                self.arriving[slot as usize].store(NEVER, Ordering::Release);
                self.has_not_arrived(table, slot, &its.to);
                is_any = true;
            }
        }
        if is_any {
            self.forget_runs(table);
        }
    }

    /// `slot` is not about to move to the node `to` any more. Unless it is there now, that one has got a part of it at most.
    fn has_not_arrived(&self, table: &mut NodeTable, slot: u16, to: &str) {
        if let Some(to) = table.position(to) {
            if !self.is_at(table, slot, to) {
                self.note_leftover(table, to, slot);
            }
        }
    }

    /// The node at `to` has taken the place of the one at `from`, and has all of its slots now. So it is the one that
    /// they leave if they were about to move, and the one that gets those that were about to come. The copies begin again:
    /// they were made of the old one, or by it. For whoever holds the lock.
    ///
    /// If one made-up id stands for two nodes at its address, both ends of a move may be the new one now: it has taken the
    /// place of both nodes, or the slot was about to move to its own second id. Then it is there.
    pub(crate) fn move_on(&self, table: &mut NodeTable, from: usize, to: usize) {
        let since = self.current_epoch.load(Ordering::Acquire);
        let mut moves = std::mem::take(&mut table.moves);
        let (old_names, names) = (table.names_of(from), table.names_of(to));
        moves.retain(|&slot, its| {
            let owner = self.owner[slot as usize].load(Ordering::Acquire);
            let leaves_it = table.is_same(owner as usize, to);
            let comes_to_it = old_names.contains(&&*its.to);
            if comes_to_it {
                its.to = table.nodes[to].id.clone();
            }
            if leaves_it || comes_to_it {
                its.since = since;
            }
            !(leaves_it && names.contains(&&*its.to))
        });
        table.moves = moves;
        self.note_moves(table, 0..CLUSTER_SLOTS);
    }

    /// Stores for each of these slots whether it is about to move to this node, after a change of its move, or of the
    /// nodes. For whoever holds the lock.
    pub(crate) fn note_moves(&self, table: &NodeTable, slots: impl Iterator<Item = u16>) {
        let my_names = table.names_of(self.self_idx.load(Ordering::Acquire) as usize);
        for slot in slots {
            let its = table.moves.get(&slot);
            let its = its.filter(|its| my_names.contains(&&*its.to));
            let since = its.map_or(NEVER, |its| its.since);
            if since != NEVER {
                // This comes first ([`Self::is_left_over`]).
                self.left_over[slot as usize].store(NEVER, Ordering::Release);
            }
            self.arriving[slot as usize].store(since, Ordering::Release);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::made_up_id;
    use crate::tests::{ID0, ID1, ID2, ID3, four_nodes, node};
    use std::cell::Cell;

    /// The moves of a node, such as `5 to 1` and `7 from 0`.
    fn moves(map: &SlotMap) -> Vec<String> {
        let ids = [ID0, ID1, ID2, ID3];
        let name = |id: &str| ids.iter().position(|its| *its == id).unwrap();
        let moves = map.own_moves().into_iter();
        moves
            .map(|its| {
                let way = if its.is_arriving { "from" } else { "to" };
                format!("{} {way} {}", its.slot, name(&its.other.id))
            })
            .collect()
    }

    /// Four nodes that have heard the same. The slots are divided evenly among the first three.
    pub(crate) struct Cluster(pub(crate) [SlotMap; 4]);

    /// A node of such a cluster.
    pub(crate) fn one_of_four(id: &str) -> SlotMap {
        let map = four_nodes(id);
        for (id, slots) in [(ID0, 0..5461), (ID1, 5461..10922), (ID2, 10922..16384)] {
            map.give_slots(&slots.collect::<Vec<u16>>(), id).unwrap();
        }
        map
    }

    impl Cluster {
        pub(crate) fn new() -> Self {
            Cluster([ID0, ID1, ID2, ID3].map(one_of_four))
        }

        /// The change with the number `epoch`.
        pub(crate) fn change(&self, epoch: u64, change: impl Fn(&SlotMap)) {
            for map in &self.0 {
                map.set_committed_epoch(epoch);
                change(map);
            }
            let bytes = self.0.each_ref().map(SlotMap::serialize_committed);
            assert!(bytes.iter().all(|its| *its == bytes[0]), "they disagree");
        }

        fn moves(&self) -> [Vec<String>; 4] {
            self.0.each_ref().map(moves)
        }
    }

    const NONE: [&str; 0] = [];

    #[test]
    fn all_nodes_know_the_same_about_a_move() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.move_slots(&[(&[5, 7], None, ID1)]).unwrap());
        let [zero, one, two, _] = cluster.moves();
        assert_eq!(zero, ["5 to 1", "7 to 1"]);
        assert_eq!(one, ["5 from 0", "7 from 0"]);
        assert_eq!(two, NONE, "it has nothing to do with it");
        let map = &cluster.0;
        for map in map {
            assert!(map.are_going_to(ID1, &[5, 7]) && map.are_going_to(ID0, &[6]));
            for (to, slot) in [(ID0, 5), (ID1, 6), (ID2, 5), ("x", 5)] {
                assert!(!map.are_going_to(to, &[slot]), "{slot} does not go to {to}");
            }
        }
        assert_eq!(
            (map[2].arriving_since(5), map[1].arriving_since(5)),
            (None, Some(1))
        );
        assert_eq!(map[1].arriving_slots(), BTreeSet::from([5, 7]));
        assert!(map[0].arriving_slots().is_empty());
        assert_eq!(map[2].destination_of(5).as_deref(), Some(ID1));
        assert_eq!(map[2].destination_of(6), None);
        // Until it is there, nothing else is different.
        assert!(map[0].owns(5) && !map[1].owns(5));

        // One arrives, and one stays.
        cluster.change(2, |map| map.set_slot_node(5, ID1).unwrap());
        cluster.change(3, |map| map.keep_slots(&[7, 8]));
        assert!(cluster.moves().iter().all(Vec::is_empty));
        assert!(map[1].owns(5) && map[0].owns(7));
        assert!(
            [5, 7]
                .iter()
                .all(|&slot| map[1].arriving_since(slot).is_none())
        );
    }

    #[test]
    fn slots_of_several_nodes_go_to_several_ones_with_one_change() {
        let cluster = Cluster::new();
        let moves: [SlotsTo<'_>; 3] = [
            (&[5, 16000], None, ID3),
            (&[6000], Some(ID1), ID3),
            (&[6, 11000], None, ID2),
        ];
        cluster.change(3, |map| map.move_slots(&moves).unwrap());
        let [zero, one, two, three] = cluster.moves();
        assert_eq!(zero, ["5 to 3", "6 to 2"]);
        assert_eq!(one, ["6000 to 3"]);
        assert_eq!(two, ["6 from 0", "16000 to 3"], "it has one already");
        assert_eq!(three, ["5 from 0", "6000 from 1", "16000 from 2"]);
        let since = [(3, 5), (3, 6000), (3, 16000), (2, 6)];
        let since = since.map(|(node, slot): (usize, _)| cluster.0[node].arriving_since(slot));
        assert_eq!(since, [Some(3); 4]);
    }

    #[test]
    fn it_is_known_which_move_it_is() {
        let cluster = Cluster::new();
        let since = |slot| cluster.0[1].arriving_since(slot);
        let begin = |epoch, slots: &[u16]| {
            cluster.change(epoch, |map| map.move_slots(&[(slots, None, ID1)]).unwrap());
        };
        begin(1, &[5]);
        begin(2, &[5, 6]);
        assert_eq!((since(5), since(6)), (Some(1), Some(2)), "it went on");
        let arrivals = cluster.0[1].arrivals();
        assert_eq!(arrivals[ID0], BTreeMap::from([(5, 1), (6, 2)]));
        assert_eq!(cluster.0[0].departures_to(ID1), arrivals[ID0]);
        assert!(cluster.0[0].departures_to(ID2).is_empty());
        assert!(cluster.0[2].departures_to(ID1).is_empty(), "not its slots");

        cluster.change(3, |map| map.keep_slots(&[5]));
        begin(4, &[5, 6]);
        assert_eq!((since(5), since(6)), (Some(4), Some(2)), "one began again");
        cluster.change(5, |map| map.move_slots(&[(&[5], None, ID2)]).unwrap());
        begin(6, &[5]);
        assert_eq!(since(5), Some(6), "it was about to go somewhere else");
    }

    /// Whoever has a slot says that it can go, and that may arrive late.
    #[test]
    fn a_slot_goes_only_in_the_move_and_the_run_that_this_was_said_about() {
        let cluster = Cluster::new();
        let [zero, one, ..] = &cluster.0;
        let hand_over = |epoch, slots: &[u16], (from, to), run, as_of| {
            let said = Cell::new(Ok(()));
            cluster.change(epoch, |map| {
                said.set(map.hand_over_slots(slots, from, to, run, as_of));
            });
            said.into_inner().map_err(|why| why.to_string())
        };
        let its_way = (ID0, ID1);
        cluster.change(1, |map| {
            map.move_slots(&[(&[5, 6, 7, 8, 9], None, ID1)]).unwrap();
            map.move_slots(&[(&[16000], Some(ID2), ID1)]).unwrap();
        });
        assert!(zero.is_unknown_as(11), "from now on it matters");
        let again = format!("Node {ID0} has been started again and serves");
        assert_eq!(hand_over(2, &[5], its_way, 11, 1), Err(again.clone()));
        cluster.change(3, |map| map.serves(ID0, 11, 5000).unwrap());
        assert!(!zero.is_unknown_as(11) && zero.is_unknown_as(12));

        // One stays, one begins again, and one goes to another node.
        cluster.change(4, |map| map.keep_slots(&[5, 6]));
        cluster.change(5, |map| map.move_slots(&[(&[6], None, ID1)]).unwrap());
        cluster.change(6, |map| map.move_slots(&[(&[7], None, ID2)]).unwrap());
        for (epoch, run) in [(7, 10), (8, 12)] {
            assert_eq!(hand_over(epoch, &[8], its_way, run, 1), Err(again.clone()));
        }
        assert_eq!(moves(zero), ["6 to 1", "7 to 2", "8 to 1", "9 to 1"]);
        // This was about the first four, and about slots of somebody else, one of which is on its way to the same node.
        let all = [5, 6, 7, 8, 5461, 16000];
        assert_eq!(hand_over(9, &all, its_way, 11, 4), Ok(()));
        assert_eq!(moves(zero), ["6 to 1", "7 to 2", "9 to 1"]);
        assert_eq!(moves(one), ["6 from 0", "9 from 0", "16000 from 2"]);
        assert!(one.owns(8) && !zero.owns(8) && one.owns(5461) && !one.owns(16000));
        assert_eq!(zero.owner_id(8).as_deref(), Some(ID1));
        // The same once more does nothing.
        assert_eq!(hand_over(10, &all, its_way, 11, 4), Ok(()));
        assert_eq!(moves(zero), ["6 to 1", "7 to 2", "9 to 1"]);

        assert_eq!(hand_over(11, &[6, 9], its_way, 11, 5), Ok(()));
        assert_eq!(moves(zero), ["7 to 2"]);
        assert_eq!(zero.run_of(ID0), Some(11), "one is still to go");
        assert_eq!(hand_over(12, &[7], (ID0, ID2), 11, 6), Ok(()));
        assert!(moves(zero).is_empty());
        assert_eq!(zero.run_of(ID0), None, "nobody copies anything from it");
        assert!(!zero.is_unknown_as(12));

        let unknown = Err("Unknown node x".to_owned());
        assert_eq!(hand_over(13, &[1], ("x", ID1), 11, 9), unknown);
        assert_eq!(hand_over(14, &[1], (ID0, "x"), 11, 9), unknown);
    }

    #[test]
    fn a_replica_that_gets_the_place_of_a_node_does_not_let_its_slots_go() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.set_primary(ID3, ID0).unwrap());
        cluster.change(2, |map| map.move_slots(&[(&[5], None, ID1)]).unwrap());
        cluster.change(3, |map| map.serves(ID0, 11, 5000).unwrap());
        cluster.change(4, |map| map.fail_over(ID0, ID3, Some(11)).unwrap());
        // The old one has said this before it was gone.
        cluster.change(5, |map| {
            let _ = map.hand_over_slots(&[5], ID0, ID1, 11, 2);
        });
        assert!(cluster.0[3].owns(5));
        assert_eq!(cluster.moves()[3], ["5 to 1"]);
    }

    #[test]
    fn what_can_not_move() {
        let map = one_of_four(ID0);
        let refuses = |slots: &[u16], from: Option<&str>, to: &str| {
            let good: SlotsTo<'_> = (&[4], None, ID2);
            let bad = (slots, from, to);
            let mut whys = [&[bad][..], &[good, bad], &[bad, good]].map(|moves| {
                let why = map.move_slots(moves).unwrap_err();
                assert!(map.own_moves().is_empty(), "nothing has changed");
                why.to_string()
            });
            assert!(whys[1] == whys[0] && whys[2] == whys[0]);
            std::mem::take(&mut whys[0])
        };
        map.clear_slot_owners(&[9]);
        assert_eq!(
            refuses(&[5, 9], None, ID1),
            "Hash slot 9 belongs to no node"
        );
        let text = format!("Hash slot 5 does not belong to node {ID2}");
        assert_eq!(refuses(&[5], Some(ID2), ID1), text);
        assert_eq!(refuses(&[5], None, "x"), "Unknown node x");
        assert_eq!(refuses(&[5], Some("y"), ID1), "Unknown node y");
        map.set_primary(ID3, ID1).unwrap();
        assert_eq!(refuses(&[5], None, ID3), "Target node is not a master");

        // It is there already, whoever has had it before.
        for from in [None, Some(ID0), Some(ID2)] {
            map.move_slots(&[(&[5], from, ID0)]).unwrap();
        }
        assert!(map.own_moves().is_empty());
        // The owner keeps it after all.
        map.move_slots(&[(&[5], Some(ID0), ID1)]).unwrap();
        assert_eq!(moves(&map), ["5 to 1"]);
        map.move_slots(&[(&[5], None, ID0)]).unwrap();
        assert!(map.own_moves().is_empty());
    }

    #[test]
    fn a_move_ends_with_its_slot_and_with_its_node() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.move_slots(&[(&[5, 6, 7], None, ID3)]).unwrap());
        cluster.change(2, |map| map.clear_slot_owners(&[5]));
        assert_eq!(cluster.moves()[3], ["6 from 0", "7 from 0"]);
        // Somebody gives it to another node by hand.
        cluster.change(3, |map| map.give_slots(&[6], ID2).unwrap());
        assert_eq!(cluster.moves()[3], ["7 from 0"]);
        // Whoever gets slots is not empty enough for a replica.
        let empty = "To set a master the node must be empty and without assigned slots.";
        for map in &cluster.0 {
            let why = map.set_primary(ID3, ID1).unwrap_err();
            assert_eq!(why.to_string(), empty);
        }
        // The last one forgets nothing, because it is the one that is gone.
        for map in &cluster.0[..3] {
            map.forget(ID3).unwrap();
            assert!(map.own_moves().is_empty());
            assert!(map.are_going_to(ID0, &[7]));
            assert!(map.move_slots(&[(&[7], None, ID2)]).is_ok());
        }
        assert_eq!(moves(&cluster.0[2]), ["7 from 0"]);
    }

    #[test]
    fn a_node_only_gives_up_what_it_has() {
        let cluster = Cluster::new();
        cluster.change(1, |map| map.move_slots(&[(&[5, 6], None, ID3)]).unwrap());
        cluster.change(2, |map| map.give_slots(&[6], ID3).unwrap());
        cluster.change(3, |map| map.clear_slot_owners(&[7]));
        let owners = |map: &SlotMap| {
            let owner = |slot| map.owner_id(slot).map(String::from);
            [5, 6, 7, 8, 9, 6000].map(owner)
        };
        let [zero, one, three] = [ID0, ID1, ID3].map(|id| Some(id.to_owned()));
        let before = [&zero, &three, &None, &zero, &zero, &one].map(Clone::clone);
        cluster.change(4, |map| {
            let unknown = map.release_slots("x", &[5]).unwrap_err();
            assert_eq!(unknown, SlotMutError::UnknownNode("x".to_owned()));
        });
        assert!(cluster.0.iter().all(|map| owners(map) == before));

        // One of them has gone to another node a moment ago, one belongs to nobody, and one was never its own.
        let slots = [5, 6, 7, 8, 6000];
        cluster.change(5, |map| map.release_slots(ID0, &slots).unwrap());
        for map in &cluster.0 {
            let expected = [&None, &three, &None, &None, &zero, &one].map(Clone::clone);
            assert_eq!(owners(map), expected);
            assert!(map.own_moves().is_empty());
        }
    }

    /// The made-up id stands for two nodes at its address, and one of them is a replica. When it takes the place of its primary, it
    /// has what was about to move to this id. But what moves to the other node by its own id still does.
    #[test]
    fn a_move_to_the_second_id_of_a_replica_is_over_when_it_takes_over() {
        let made_up = &*made_up_id("h3", 7003);
        let cluster = Cluster::new();
        cluster.change(1, |map| map.set_primary(ID3, ID0).unwrap());
        cluster.change(2, |map| map.set_address(ID1, "h3", 7003).unwrap());
        cluster.change(3, |map| map.meet(node(made_up, "h3", 7003)));
        let moves: &[SlotsTo<'_>] = &[(&[5], None, made_up), (&[6], None, ID1)];
        cluster.change(4, |map| map.move_slots(moves).unwrap());
        cluster.change(5, |map| map.fail_over(ID0, ID3, None).unwrap());
        for map in &cluster.0 {
            for (slot, to) in [(5, None), (6, Some(ID1))] {
                assert_eq!(map.owner_id(slot).as_deref(), Some(ID3));
                assert_eq!(map.destination_of(slot).as_deref(), to);
            }
        }
        assert_eq!(cluster.0[3].arriving_since(5), None);
    }

    /// Nobody can tell two nodes at one address from each other if there is a made-up id for it, too. So whoever takes the
    /// place of that id has the slots of both.
    #[test]
    fn a_move_from_one_to_the_other_is_over_if_somebody_gets_both_places() {
        let made_up = &*made_up_id("h0", 7000);
        let cluster = Cluster::new();
        cluster.change(1, |map| map.set_address(ID1, "h0", 7000).unwrap());
        cluster.change(2, |map| map.meet(node(made_up, "h0", 7000)));
        let moves: &[SlotsTo<'_>] = &[(&[5, 6], None, ID1), (&[7], None, ID2)];
        cluster.change(3, |map| map.move_slots(moves).unwrap());
        cluster.change(4, |map| map.set_primary(ID3, made_up).unwrap());
        cluster.change(5, |map| map.fail_over(made_up, ID3, None).unwrap());
        for map in &cluster.0 {
            for (slot, to) in [(5, None), (6, None), (7, Some(ID2))] {
                assert_eq!(map.owner_id(slot).as_deref(), Some(ID3));
                assert_eq!(map.destination_of(slot).as_deref(), to);
            }
        }
        assert_eq!(cluster.0[3].arriving_since(5), None);
    }

    /// The same id stands for two nodes at its address again. One of them is a replica, and the other one is forgotten. That
    /// one was about to get a slot, and had a replica itself.
    #[test]
    fn nothing_goes_on_with_a_replica_when_its_other_id_is_forgotten() {
        let made_up = &*made_up_id("h3", 7003);
        let cluster = Cluster::new();
        let all: Vec<u16> = (0..CLUSTER_SLOTS).collect();
        cluster.change(1, |map| map.release_slots(ID1, &all).unwrap());
        cluster.change(2, |map| map.set_address(ID1, "h3", 7003).unwrap());
        cluster.change(3, |map| map.meet(node(made_up, "h3", 7003)));
        cluster.change(4, |map| map.set_primary(ID3, ID2).unwrap());
        cluster.change(5, |map| map.move_slots(&[(&[16000], None, ID1)]).unwrap());
        cluster.change(6, |map| map.release_slots(ID0, &all).unwrap());
        cluster.change(7, |map| map.set_primary(ID0, ID1).unwrap());
        for map in &cluster.0 {
            assert_eq!(map.destination_of(16000).as_deref(), Some(ID1));
            assert_eq!(map.primary_of(made_up).as_deref(), Some(ID2));
            assert_eq!(map.primary_of(ID0).as_deref(), Some(ID1));
        }
        for (id, map) in [ID0, ID1, ID2, ID3].iter().zip(&cluster.0) {
            map.set_committed_epoch(8);
            assert_eq!(map.forget(ID1).is_ok(), *id != ID1);
            assert_eq!(map.owner_id(16000).as_deref(), Some(ID2));
            assert_eq!(map.destination_of(16000), None);
            assert_eq!(map.primary_of(ID0), None);
        }
        // So nothing is about to come to it when it takes the place of its primary.
        cluster.change(9, |map| map.fail_over(ID2, ID3, None).unwrap());
        for map in &cluster.0 {
            assert_eq!(map.owner_id(16000).as_deref(), Some(ID3));
            assert_eq!(map.destination_of(16000), None);
        }
    }

    #[test]
    fn a_move_goes_on_after_a_failover() {
        let cluster = Cluster::new();
        // The last node is a replica of the first one, then of the second one.
        cluster.change(1, |map| map.set_primary(ID3, ID0).unwrap());
        cluster.change(2, |map| map.move_slots(&[(&[5, 6], None, ID1)]).unwrap());
        cluster.change(3, |map| map.move_slots(&[(&[16000], None, ID0)]).unwrap());
        cluster.change(4, |map| map.fail_over(ID0, ID3, None).unwrap());
        let [zero, one, two, three] = cluster.moves();
        assert_eq!(zero, NONE);
        assert_eq!(one, ["5 from 3", "6 from 3"]);
        assert_eq!(two, ["16000 to 3"]);
        assert_eq!(three, ["5 to 1", "6 to 1", "16000 from 2"]);
        // Nobody can go on with what has been copied from the old one, or by it.
        assert_eq!(
            cluster.0[1].arrivals()[ID3],
            BTreeMap::from([(5, 4), (6, 4)])
        );
        assert_eq!(cluster.0[3].arrivals()[ID2], BTreeMap::from([(16000, 4)]));
        assert!(cluster.0[0].arrivals().is_empty());
    }

    #[test]
    fn a_snapshot_has_the_moves_in_it() {
        let cluster = Cluster::new();
        cluster.change(7, |map| map.move_slots(&[(&[5, 6], None, ID1)]).unwrap());
        cluster.change(8, |map| map.move_slots(&[(&[16000], None, ID0)]).unwrap());
        let snapshot = cluster.0[2].serialize_committed();
        for (id, map) in [ID0, ID1, ID2, ID3].iter().zip(&cluster.0) {
            let NodeEntry { host, port, .. } = map.me();
            let restored = SlotMap::empty_self(id, &host, port);
            // What was about to happen before does not count any more.
            restored.meet(cluster.0[usize::from(*id == ID0)].me());
            let [one, other] = [0, 1].map(|n| restored.nodes()[n].id.clone());
            restored.give_slots(&[1, 2], &one).unwrap();
            restored.move_slots(&[(&[1, 2], None, &other)]).unwrap();
            restored.restore_committed(&snapshot);
            assert_eq!(moves(&restored), moves(map));
            assert_eq!(restored.arrivals(), map.arrivals());
            for slot in 0..CLUSTER_SLOTS {
                assert_eq!(restored.arriving_since(slot), map.arriving_since(slot));
            }
            assert_eq!(restored.serialize_committed(), snapshot);
        }
        // Only a move away from the owner is one.
        let odd = Cluster::new().0;
        let [stays, nobodys, goes] = [5, 6, 7];
        odd[0]
            .move_slots(&[(&[stays, nobodys, goes], None, ID1)])
            .unwrap();
        odd[0].owner[usize::from(stays)].store(1, Ordering::Release);
        odd[0].owner[usize::from(nobodys)].store(UNASSIGNED, Ordering::Release);
        let restored = SlotMap::empty_self(ID1, "10.0.0.9", 1);
        restored.restore_committed(&odd[0].serialize_committed());
        assert_eq!(moves(&restored), ["7 from 0"]);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which slots have to move so that all nodes have the same number of them (`CLUSTER REBALANCE`).
//!
//! This only works it out. The slots move as soon as the nodes have agreed on it ([`SlotMap::move_slots`]).

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::iter::repeat_n;

use crate::SlotMap;

/// How many slots a node has, and how many it should have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebalanceTarget {
    /// The id of the node.
    pub node_id: String,
    /// So many slots belong to it now.
    pub current_slots: u32,
    /// So many should belong to it.
    pub target_slots: u32,
}

/// A node that is no replica.
struct Position {
    id: Box<str>,
    /// How many slots it has.
    current: usize,
    /// Those of them that are not about to move.
    staying: Vec<u16>,
    /// So many it has in the end if no other ones move: those that stay, and those that are about to come.
    in_the_end: usize,
    /// So many it should have in the end.
    target: usize,
}

impl SlotMap {
    /// How many slots each node has, and how many it should have so that they are divided evenly. Replicas have none, and
    /// slots of nobody stay that way.
    #[must_use]
    pub fn rebalance_plan(&self) -> Vec<RebalanceTarget> {
        let positions = self.positions().into_iter();
        positions
            .map(|its| RebalanceTarget {
                node_id: its.id.into(),
                current_slots: its.current as u32,
                target_slots: its.target as u32,
            })
            .collect()
    }

    /// The moves that have to begin for that: for the ids of two nodes the slots that have to go from the first one to the
    /// second one.
    ///
    /// What is about to move already goes on doing that, and counts for the node that gets it. So whoever asks again a
    /// moment later does not begin anything new.
    #[must_use]
    pub fn rebalance_moves(&self) -> BTreeMap<(Box<str>, Box<str>), Vec<u16>> {
        let nodes = self.positions();
        let mut takers = nodes.iter().flat_map(|its| {
            let missing = its.target.saturating_sub(its.in_the_end);
            repeat_n(&its.id, missing)
        });
        let mut moves: BTreeMap<_, Vec<u16>> = BTreeMap::new();
        for its in &nodes {
            let too_many = its.in_the_end.saturating_sub(its.target);
            for (&slot, to) in its.staying.iter().take(too_many).zip(&mut takers) {
                let nodes = (its.id.clone(), to.clone());
                moves.entry(nodes).or_default().push(slot);
            }
        }
        moves
    }

    /// All nodes that are no replicas, in the order of the table.
    fn positions(&self) -> Vec<Position> {
        let moves = self.destinations();
        let members = self.members().into_iter();
        let mut nodes: Vec<Position> = members
            .filter(|member| member.primary.is_none())
            .map(|member| {
                let id = member.node.id;
                let runs = member.slots.into_iter();
                let slots: Vec<u16> = runs.flat_map(|(first, last)| first..=last).collect();
                let current = slots.len();
                let is_staying = |slot: &u16| !moves.contains_key(slot);
                let staying: Vec<u16> = slots.into_iter().filter(is_staying).collect();
                let coming = moves.values().filter(|&to| *to == id).count();
                Position {
                    in_the_end: staying.len() + coming,
                    id,
                    current,
                    staying,
                    target: 0,
                }
            })
            .collect();
        // If they can't be divided evenly, those that have most of them get one more. So no slot moves only for that, and it
        // does not matter which node somebody asks.
        let slots: usize = nodes.iter().map(|its| its.current).sum();
        let (each, rest) = (slots / nodes.len().max(1), slots % nodes.len().max(1));
        let mut by_size: Vec<&mut Position> = nodes.iter_mut().collect();
        by_size.sort_by(|a, b| (Reverse(a.in_the_end), &a.id).cmp(&(Reverse(b.in_the_end), &b.id)));
        for (place, its) in by_size.into_iter().enumerate() {
            its.target = each + usize::from(place < rest);
        }
        nodes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moves::tests::{Cluster, one_of_four};
    use crate::tests::{ID0, ID1, ID2, ID3};

    /// What `map` says of each node: how many slots it has, and how many it should have.
    fn plan(map: &SlotMap) -> Vec<(String, u32, u32)> {
        let targets = map.rebalance_plan().into_iter();
        let mut plan: Vec<_> = targets
            .map(|its| (its.node_id, its.current_slots, its.target_slots))
            .collect();
        plan.sort_unstable();
        plan
    }

    fn of_each<const N: usize>(nodes: [(&str, u32, u32); N]) -> Vec<(String, u32, u32)> {
        let nodes = nodes.into_iter();
        nodes
            .map(|(id, current, target)| (id.to_owned(), current, target))
            .collect()
    }

    /// The moves as words, such as `0-4 7 from 0 to 3`.
    fn moves(map: &SlotMap) -> Vec<String> {
        let ids = [ID0, ID1, ID2, ID3];
        let name = |id: &str| ids.iter().position(|its| *its == id).unwrap();
        let moves = map.rebalance_moves().into_iter();
        moves
            .map(|((from, to), slots)| {
                let runs = crate::leftovers::runs_of(&slots.into_iter().collect());
                let runs = runs.into_iter().map(|(first, last)| match last - first {
                    0 => format!("{first} "),
                    _ => format!("{first}-{last} "),
                });
                let runs: String = runs.collect();
                format!("{runs}from {} to {}", name(&from), name(&to))
            })
            .collect()
    }

    const NONE: [&str; 0] = [];

    #[test]
    fn a_new_node_gets_its_share_of_all_others() {
        let cluster = Cluster::new();
        let before = of_each([
            (ID0, 5461, 4096),
            (ID1, 5461, 4096),
            (ID2, 5462, 4096),
            (ID3, 0, 4096),
        ]);
        let to_do = [
            "0-1364 from 0 to 3",
            "5461-6825 from 1 to 3",
            "10922-12287 from 2 to 3",
        ];
        for map in &cluster.0 {
            assert_eq!(plan(map), before);
            assert_eq!(moves(map), to_do, "whichever node somebody asks");
        }

        // As soon as they are on their way, there is nothing left to begin. How much is left to do can still be seen.
        let planned = cluster.0[2].rebalance_moves();
        cluster.change(1, |map| {
            for ((from, to), slots) in &planned {
                map.move_slots(&[(slots, Some(from), to)]).unwrap();
            }
        });
        for map in &cluster.0 {
            assert_eq!(plan(map), before);
            assert_eq!(moves(map), NONE);
        }

        // Some arrive, and somebody calls the rest of one node off.
        let some: Vec<u16> = (0..1000).collect();
        let rest: Vec<u16> = (1000..1365).collect();
        cluster.change(2, |map| map.give_slots(&some, ID3).unwrap());
        cluster.change(3, |map| map.keep_slots(&rest));
        for map in &cluster.0 {
            assert_eq!(moves(map), ["1000-1364 from 0 to 3"]);
        }
        let now = plan(&cluster.0[1]);
        assert_eq!(now[0], (ID0.to_owned(), 4461, 4096));
        assert_eq!(now[3], (ID3.to_owned(), 1000, 4096));
    }

    #[test]
    fn slots_on_their_way_count_for_the_node_that_gets_them() {
        // Somebody drains a node by hand. The slots of the first one all go to the new one.
        let cluster = Cluster::new();
        let its: Vec<u16> = (0..5461).collect();
        cluster.change(1, |map| map.move_slots(&[(&its, None, ID3)]).unwrap());
        // So the first one will have none, and the other three give it some. But none of those on their way turns round.
        let to_do = ["5461-6825 from 1 to 0", "10922-12287 from 2 to 0"];
        for map in &cluster.0 {
            assert_eq!(moves(map), to_do);
        }
    }

    #[test]
    fn nothing_moves_if_it_can_not_get_better() {
        // 16384 slots can't be divided by three, and the third node has one more.
        for id in [ID0, ID1, ID2] {
            let map = one_of_four(id);
            map.forget(ID3).unwrap();
            let as_they_are = [(ID0, 5461, 5461), (ID1, 5461, 5461), (ID2, 5462, 5462)];
            assert_eq!(plan(&map), of_each(as_they_are));
            assert_eq!(moves(&map), NONE);
        }
        // Two have one more than they should, and only one of them can keep it: the same one, whichever node somebody asks.
        for id in [ID0, ID1, ID2] {
            let map = one_of_four(id);
            map.give_slots(&[5461], ID0).unwrap();
            map.forget(ID3).unwrap();
            let target = |id: &str| plan(&map).into_iter().find(|its| its.0 == id).unwrap().2;
            assert_eq!([ID0, ID1, ID2].map(target), [5462, 5461, 5461]);
            assert_eq!(moves(&map), ["10922 from 2 to 1"]);
        }
        // The slot that makes the difference is about to move. So it will be somebody else who has one more.
        let map = one_of_four(ID0);
        map.forget(ID3).unwrap();
        map.move_slots(&[(&[16383], None, ID1)]).unwrap();
        assert_eq!(moves(&map), NONE);

        let alone = SlotMap::empty_self(ID0, "h0", 1);
        assert_eq!(plan(&alone), of_each([(ID0, 0, 0)]));
        alone.add_slots(&[1, 2, 3]).unwrap();
        assert_eq!(plan(&alone), of_each([(ID0, 3, 3)]));
        assert_eq!(moves(&alone), NONE);
    }

    #[test]
    fn only_slots_that_belong_to_somebody_count_and_only_nodes_that_can_have_some() {
        let cluster = Cluster::new();
        let most: Vec<u16> = (10..16384).collect();
        cluster.change(1, |map| map.clear_slot_owners(&most));
        cluster.change(2, |map| map.set_primary(ID1, ID0).unwrap());
        cluster.change(3, |map| map.set_primary(ID3, ID2).unwrap());
        for map in &cluster.0 {
            assert_eq!(plan(map), of_each([(ID0, 10, 5), (ID2, 0, 5)]));
            assert_eq!(moves(map), ["0-4 from 0 to 2"]);
        }
    }
}

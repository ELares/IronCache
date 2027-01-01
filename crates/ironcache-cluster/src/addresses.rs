// SPDX-License-Identifier: MIT OR Apache-2.0
//! Where the nodes are.
//!
//! A node is known by its id. Its address can change, and then all nodes have to hear of the new one. With Raft they agree on
//! it, like on everything else in this map.
//!
//! So there may be two addresses for THIS node: the one that its own configuration names, and that it tells its clients, and
//! the one on which all have agreed ([`NodeTable::agreed`]). They are different if the node has moved and nobody has told the
//! others. Whatever has to be the same on all nodes goes by the second one.

use std::net::IpAddr;
use std::sync::atomic::Ordering;

use crate::{CLUSTER_SLOTS, NodeEntry, NodeTable, SlotMap, SlotMutError};

impl NodeEntry {
    /// Whether nobody can find a server there: this only says that it listens on all addresses of its machine.
    fn is_nowhere(&self) -> bool {
        let is_any = |address: IpAddr| address.is_unspecified();
        self.host.is_empty() || self.host.parse().is_ok_and(is_any)
    }
}

impl NodeTable {
    /// The entry `node` as it is on every node.
    pub(crate) fn as_agreed(&self, node: usize) -> &NodeEntry {
        let its = &self.nodes[node];
        let agreed = self.agreed.as_ref().filter(|agreed| agreed.id == its.id);
        agreed.unwrap_or(its)
    }
}

impl SlotMap {
    /// From now on this is the address of the node `node_id` for all others. For itself, a node goes on naming the one in its
    /// own configuration.
    ///
    /// If the cluster knows an id that was made up for this address ([`made_up_id`](crate::made_up_id)), that is this node from
    /// now on, whoever it was before. So the node gets the slots of this id, and stays what it is. But it must not become a
    /// replica of another one by this, because it may have data that nobody else has, or the primary of somebody who has a copy
    /// of something else.
    ///
    /// # Errors
    ///
    /// Then nothing has changed: [`SlotMutError::UnknownNode`] if the others do not know the node,
    /// [`SlotMutError::HasTwoIds`] if it has a second entry, which is only good for the address of today, or
    /// [`SlotMutError::SomebodyIsThere`] if an id for the new address is something else than this node.
    pub fn set_address(&self, node_id: &str, host: &str, port: u16) -> Result<(), SlotMutError> {
        let mut table = self.table.lock().expect("slot-map node lock poisoned");
        let node = table.find(node_id)?;
        if !table.is_known(node) {
            return Err(SlotMutError::UnknownNode(node_id.to_owned()));
        }
        if let Some(other) = table.other_entry(node) {
            let other = table.nodes[other].id.to_string();
            return Err(SlotMutError::HasTwoIds(node_id.to_owned(), other));
        }
        let entry = NodeEntry {
            id: node_id.into(),
            host: host.into(),
            port,
        };
        let second = self.second_at(&table, node, &entry)?;
        let me = self.self_idx.load(Ordering::Acquire) as usize;
        if node == me {
            table.agreed = Some(entry);
        } else {
            table.nodes[node] = entry;
        }
        if let Some(second) = second {
            table.note_second_id(node, second);
        }
        self.note_addresses(&mut table);
        if second.is_some() {
            self.take_slots_of_second_id(&mut table, node);
        }
        if table.is_same(node, me) {
            self.note_leftovers(&table);
        }
        Ok(())
    }

    /// With which other entry `node` is one server as soon as it is `then`, which has the new address, if there is one. For
    /// whoever holds the lock.
    ///
    /// # Errors
    ///
    /// [`SlotMutError::SomebodyIsThere`] if that entry is something that this server is not.
    fn second_at(
        &self,
        table: &NodeTable,
        node: usize,
        then: &NodeEntry,
    ) -> Result<Option<usize>, SlotMutError> {
        let is_it = |&other: &usize| {
            other != node && table.is_known(other) && table.as_agreed(other).is_same(then)
        };
        let mut there: Vec<usize> = (0..table.nodes.len()).filter(is_it).collect();
        // All nodes name the same one.
        there.sort_by_key(|&other| &table.nodes[other].id);
        let Some(&other) = there.first() else {
            return Ok(None);
        };
        let copies = |node: usize| table.primary_of(node).is_some();
        let is_somebody_else = there.len() > 1
            || table.other_entry(other).is_some()
            || copies(other)
            || table.is_copied(other)
            || (copies(node) && self.has_or_gets_slots(table, other));
        if is_somebody_else {
            let (id, other) = (then.id.to_string(), table.nodes[other].id.to_string());
            return Err(SlotMutError::SomebodyIsThere(id, other));
        }
        Ok(Some(other))
    }

    /// The server of the entry `node` has a second one from now on, and the slots of that one are its own. So what it has of
    /// them counts, and none of them has to move from one of the two to the other. For whoever holds the lock.
    fn take_slots_of_second_id(&self, table: &mut NodeTable, node: usize) {
        let is_its = |&slot: &u16| self.is_at(table, slot, node);
        let slots: Vec<u16> = (0..CLUSTER_SLOTS).filter(is_its).collect();
        let names = table.names_of(node);
        let stays = |slot: &u16| {
            let its = table.moves.get(slot);
            its.is_some_and(|its| names.contains(&&*its.to))
        };
        let stay: Vec<u16> = slots.iter().copied().filter(stays).collect();
        table.forget_leftovers(node, &slots);
        self.end_moves(table, &stay);
    }

    /// Where the others find the node `node_id`, if they know it. For THIS node that may be another address than the one
    /// that it names itself ([`Self::me`]).
    #[must_use]
    pub fn address_of(&self, node_id: &str) -> Option<(String, u16)> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let node = table.position(node_id)?;
        if !table.is_known(node) {
            return None;
        }
        let its = table.as_agreed(node);
        Some((its.host.to_string(), its.port))
    }

    /// This node by its own configuration, if the others look for it where nobody can find it.
    ///
    /// Up to version 0.1.0, a node with `bind = "0.0.0.0"` said that this was its address. That is still in the state which such a
    /// node has stored or sent to others.
    #[must_use]
    pub fn me_if_nobody_finds_it(&self) -> Option<NodeEntry> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let agreed = table.agreed.as_ref()?;
        let me = &table.nodes[self.self_idx.load(Ordering::Acquire) as usize];
        (agreed.is_nowhere() && !me.is_nowhere()).then(|| me.clone())
    }

    /// A node has come, has gone, or has another address. So maybe there are other entries now that are one server
    /// ([`NodeTable::is_same`]), and this node may have another role. For whoever holds the lock.
    pub(crate) fn note_addresses(&self, table: &mut NodeTable) {
        let has_new_role = self.note_role(table);
        self.share_out(table);
        self.note_moves(table, 0..CLUSTER_SLOTS);
        self.note_copies(table);
        if has_new_role {
            self.note_leftovers(table);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moves::tests::Cluster;
    use crate::tests::{ID0, ID1, ID2, ID3, four_nodes, node, replicas_of};
    use crate::{SHORTEST_PATIENCE, made_up_id};
    use std::time::Duration;

    /// Where `map` sends clients for this slot.
    fn target(map: &SlotMap, slot: u16) -> Option<String> {
        let (host, port) = map.moved_target(slot)?;
        Some(format!("{host}:{port}"))
    }

    fn address(map: &SlotMap, id: &str) -> Option<String> {
        let (host, port) = map.address_of(id)?;
        Some(format!("{host}:{port}"))
    }

    #[test]
    fn a_node_has_another_address() {
        // As the first node and the one that has moved see it. The third one copies that one.
        for me in [ID0, ID1] {
            let map = four_nodes(me);
            map.give_slots(&[5], ID1).unwrap();
            map.set_primary(ID2, ID1).unwrap();
            assert_eq!(address(&map, ID1).unwrap(), "h1:7001");

            map.set_address(ID1, "new", 8001).unwrap();
            assert_eq!(address(&map, ID1).unwrap(), "new:8001");
            // Nothing else has changed.
            assert_eq!(map.known_nodes(), 4);
            assert_eq!(map.owner_id(5).as_deref(), Some(ID1));
            assert_eq!((map.owns(5), map.is_self(ID1)), (me == ID1, me == ID1));
            assert_eq!(replicas_of(&map, ID1), [ID2]);
            assert_eq!(address(&map, ID0).unwrap(), "h0:7000");

            let shown = map.nodes().into_iter().find(|node| *node.id == *ID1);
            let shown = shown.unwrap();
            if me == ID1 {
                // It goes on naming the address in its own configuration.
                assert_eq!((&*shown.host, shown.port), ("h1", 7001));
                assert_eq!(map.me(), shown);
            } else {
                assert_eq!((&*shown.host, shown.port), ("new", 8001));
                assert_eq!(target(&map, 5).unwrap(), "new:8001");
            }
        }
        // For the one that copies it.
        let map = four_nodes(ID2);
        map.set_primary(ID2, ID1).unwrap();
        map.set_address(ID1, "new", 8001).unwrap();
        let primary = map.my_primary().unwrap();
        assert_eq!((&*primary.host, primary.port), ("new", 8001));
    }

    /// Two nodes come back with the address of each other, and the others hear of one after the other.
    #[test]
    fn two_nodes_trade_their_addresses() {
        for me in [ID0, ID1, ID2] {
            let map = four_nodes(me);
            map.give_slots(&[5], ID1).unwrap();
            map.give_slots(&[6], ID2).unwrap();
            map.set_address(ID1, "h2", 7002).unwrap();
            map.set_address(ID2, "h1", 7001).unwrap();
            assert_eq!(address(&map, ID1).unwrap(), "h2:7002");
            assert_eq!(address(&map, ID2).unwrap(), "h1:7001");
            assert_eq!([map.owns(5), map.owns(6)], [me == ID1, me == ID2]);
        }
    }

    #[test]
    fn only_a_node_that_is_known_has_an_address() {
        let map = SlotMap::empty_self(ID0, "", 7000);
        let unknown = |id: &str| Err(SlotMutError::UnknownNode(id.to_owned()));
        for id in [ID0, ID1] {
            // The node itself is one that the others do not know yet.
            assert_eq!(address(&map, id), None);
            assert_eq!(map.set_address(id, "h", 1), unknown(id));
        }
        assert_eq!((&*map.me().host, map.me().port), ("", 7000));

        map.meet(node(ID0, "h0", 7000));
        assert_eq!(address(&map, ID0).unwrap(), "h0:7000");
        // It proposes that again and again, with what its own configuration says.
        map.set_address(ID0, "new", 7000).unwrap();
        map.meet(node(ID0, "h0", 7000));
        assert_eq!(address(&map, ID0).unwrap(), "new:7000");
        assert_eq!((&*map.me().host, map.me().port), ("", 7000));

        // The others have forgotten it, and let it in again.
        assert_eq!(map.forget(ID0), Err(SlotMutError::ForgetSelf));
        assert_eq!(address(&map, ID0), None);
        assert_eq!(map.set_address(ID0, "h", 1), unknown(ID0));
        map.meet(node(ID0, "again", 7000));
        assert_eq!(address(&map, ID0).unwrap(), "again:7000");
        // As long as it has slots, they do not forget it.
        map.give_slots(&[5], ID0).unwrap();
        assert_eq!(map.forget(ID0), Err(SlotMutError::ForgetSelf));
        assert_eq!(address(&map, ID0).unwrap(), "again:7000");
    }

    #[test]
    fn a_node_knows_whether_nobody_finds_it() {
        let lost = |known_at: Option<&str>, own: &str| {
            let map = SlotMap::empty_self(ID0, own, 7000);
            if let Some(host) = known_at {
                map.meet(node(ID0, host, 7000));
            }
            map.me_if_nobody_finds_it()
        };
        for nowhere in ["0.0.0.0", "::", ""] {
            for own in ["10.0.0.1", "node-1.example", "fd00::1", "127.0.0.1"] {
                assert_eq!(lost(Some(nowhere), own), Some(node(ID0, own, 7000)));
                // Whoever has let it in may have had a reason for another address.
                assert_eq!(lost(Some("10.0.0.2"), own), None);
                assert_eq!(lost(None, own), None);
                assert_eq!(lost(Some(own), nowhere), None);
            }
            // It does not know anything better itself.
            assert_eq!(lost(Some(nowhere), nowhere), None);
        }
    }

    /// Whatever the nodes think of their own addresses, they have to agree on everything that a snapshot has.
    #[test]
    fn all_nodes_write_the_same_addresses_into_a_snapshot() {
        let entries = [(ID0, 7000), (ID1, 7001), (ID2, 7002)];
        let maps = [
            // This one names no host, and that one has another port by now.
            SlotMap::empty_self(ID0, "", 7000),
            SlotMap::empty_self(ID1, "h", 9001),
            SlotMap::empty_self(ID2, "h", 7002),
        ];
        let same = |maps: &[SlotMap]| {
            let first = maps[0].serialize_committed();
            assert!(maps.iter().all(|map| map.serialize_committed() == first));
            first
        };
        let nobody = same(&maps);
        for (id, port) in entries {
            for map in &maps {
                map.meet(node(id, "h", port));
            }
            same(&maps);
        }
        for map in &maps {
            map.give_slots(&[5], ID1).unwrap();
            map.set_address(ID1, "new", 9001).unwrap();
        }
        let snapshot = same(&maps);

        // The nodes that get it know all addresses, and go on showing their own ones.
        for (me, host, port) in [(ID0, "", 7000), (ID1, "h", 9001), (ID3, "h3", 7003)] {
            let map = SlotMap::empty_self(me, host, port);
            map.restore_committed(&snapshot);
            assert_eq!(address(&map, ID0).unwrap(), "h:7000");
            assert_eq!(address(&map, ID1).unwrap(), "new:9001");
            assert_eq!(address(&map, ID3), None);
            assert_eq!((&*map.me().host, map.me().port), (host, port));
            assert_eq!(map.serialize_committed(), snapshot);
            // What was agreed on before does not count any more.
            map.restore_committed(&nobody);
            assert_eq!(address(&map, me), None);
        }

        // One of them is forgotten, also by itself.
        for map in &maps {
            let _ = map.forget(ID2);
        }
        same(&maps);
        assert!(maps.iter().all(|map| address(map, ID2).is_none()));
    }

    /// The node `id` is forgotten, also by itself.
    fn forget(map: &SlotMap, id: &str) {
        let is_me = map.me().id.as_ref() == id;
        let expected = if is_me {
            Err(SlotMutError::ForgetSelf)
        } else {
            Ok(())
        };
        assert_eq!(map.forget(id), expected);
    }

    /// If a node is forgotten and comes back, it knows no more about itself than the others know about it. [`Cluster::change`]
    /// compares them after each change.
    #[test]
    fn a_node_that_comes_back_begins_anew() {
        let cluster = Cluster::new();
        let [_, one, two, three] = &cluster.0;
        // A replica does not copy anything any more, and is none when it is back.
        cluster.change(1, |map| map.set_primary(ID3, ID0).unwrap());
        assert!(three.copies(5));
        cluster.change(2, |map| forget(map, ID3));
        assert!(!three.copies(5) && three.my_primary().is_none());
        cluster.change(3, |map| map.meet(node(ID3, "h3", 7003)));
        assert!(!three.copies(5) && three.my_primary().is_none());

        // This one has a replica, one slot is about to move there, and it may still have keys of others.
        let all: Vec<u16> = (10922..CLUSTER_SLOTS).collect();
        cluster.change(4, |map| map.set_primary(ID3, ID2).unwrap());
        cluster.change(5, |map| map.move_slots(&[(&all, None, ID1)]).unwrap());
        cluster.change(6, |map| map.serves(ID2, 1, 5000).unwrap());
        cluster.change(7, |map| {
            map.hand_over_slots(&all, ID2, ID1, 1, 6).unwrap();
        });
        cluster.change(8, |map| map.move_slots(&[(&[5], None, ID2)]).unwrap());
        assert_eq!(two.arriving_since(5), Some(8));
        assert!(two.is_copied() && two.is_left_over(12_000) && three.my_primary().is_some());
        cluster.change(9, |map| forget(map, ID2));
        for map in &cluster.0 {
            assert_eq!(map.destination_of(5), None);
            assert_eq!(map.primary_of(ID3), None);
        }
        assert!(!two.is_copied() && two.arriving_since(5).is_none());
        assert!(!three.copies(12_000) && three.my_primary().is_none());
        cluster.change(10, |map| map.meet(node(ID2, "h2", 7002)));
        cluster.change(11, |map| map.set_primary(ID3, ID2).unwrap());
        cluster.change(12, |map| map.move_slots(&[(&[5], None, ID2)]).unwrap());
        assert!(one.owns(12_000) && two.arriving_since(5) == Some(12));
    }

    /// As long as the others only know a node by an id that was made up, it goes by that entry. If that one goes, nothing is
    /// left of it here, either.
    #[test]
    fn a_node_that_is_only_known_by_a_made_up_id() {
        let made_up = made_up_id("h3", 7003);
        let goes: [fn(&SlotMap, &str); 2] = [forget, |map, id| {
            map.set_address(id, "elsewhere", 7003).unwrap();
        }];
        for goes in goes {
            let cluster = Cluster::new();
            let three = &cluster.0[3];
            cluster.change(1, |map| forget(map, ID3));
            cluster.change(2, |map| map.meet(node(&made_up, "h3", 7003)));
            cluster.change(3, |map| map.set_primary(&made_up, ID0).unwrap());
            assert!(three.copies(5) && three.is_self(&made_up));
            cluster.change(4, |map| goes(map, &made_up));
            assert!(!three.copies(5) && three.my_primary().is_none() && !three.is_self(&made_up));
            cluster.change(5, |map| map.meet(node(ID3, "h3", 7003)));
            assert!(!three.copies(5) && three.my_primary().is_none());
        }

        // It has slots and a replica, and then the others get to know it by its own id as well.
        let cluster = Cluster::new();
        let three = &cluster.0[3];
        cluster.change(1, |map| forget(map, ID3));
        cluster.change(2, |map| map.meet(node(&made_up, "h3", 7003)));
        let all: Vec<u16> = (10922..CLUSTER_SLOTS).collect();
        cluster.change(3, |map| map.give_slots(&all, &made_up).unwrap());
        cluster.change(4, |map| map.set_primary(ID2, &made_up).unwrap());
        cluster.change(5, |map| map.serves(&made_up, 1, 5000).unwrap());
        cluster.change(6, |map| map.meet(node(ID3, "h3", 7003)));
        assert!(three.owns(12_000) && three.is_copied());
        for map in &cluster.0 {
            assert_eq!(map.run_of(ID3), Some(1));
            assert_eq!(replicas_of(map, ID3), [ID2]);
        }

        // Its configuration does not say where it is. So it only knows that this is itself when it is let in.
        let map = SlotMap::empty_self(ID3, "0.0.0.0", 7003);
        map.meet(node(ID0, "h0", 7000));
        map.meet(node(&made_up, "h3", 7003));
        map.give_slots(&[5], ID0).unwrap();
        map.set_primary(&made_up, ID0).unwrap();
        assert!(!map.copies(5) && map.my_primary().is_none());
        map.meet(node(ID3, "h3", 7003));
        assert!(map.copies(5) && map.my_primary().is_some());

        // All look for it elsewhere, so this is another one for them. When it is forgotten, its configuration counts.
        let cluster = Cluster::new();
        let three = &cluster.0[3];
        cluster.change(1, |map| map.set_address(ID3, "elsewhere", 1).unwrap());
        cluster.change(2, |map| map.meet(node(&made_up, "h3", 7003)));
        cluster.change(3, |map| map.give_slots(&[5], &made_up).unwrap());
        cluster.change(4, |map| map.move_slots(&[(&[5], None, ID0)]).unwrap());
        cluster.change(5, |map| map.serves(&made_up, 1, 5000).unwrap());
        cluster.change(6, |map| {
            map.hand_over_slots(&[5], &made_up, ID0, 1, 4).unwrap();
        });
        assert!(!three.is_self(&made_up) && !three.is_left_over(5));
        cluster.change(7, |map| forget(map, ID3));
        assert!(three.is_self(&made_up) && three.is_left_over(5));
    }

    /// It is still the same server, so everything that was under way goes on.
    #[test]
    fn a_node_that_loses_one_of_its_two_ids_goes_on() {
        let made_up = made_up_id("h3", 7003);
        for (goes, stays) in [(ID3, &*made_up), (&*made_up, ID3)] {
            let cluster = Cluster::new();
            cluster.change(1, |map| map.meet(node(&made_up, "h3", 7003)));
            // One slot has come and gone again, and another one is about to come. Somebody copies all that.
            cluster.change(2, |map| map.give_slots(&[5], goes).unwrap());
            cluster.change(3, |map| map.move_slots(&[(&[5], None, ID0)]).unwrap());
            cluster.change(4, |map| map.serves(goes, 1, 5000).unwrap());
            cluster.change(5, |map| {
                map.hand_over_slots(&[5], goes, ID0, 1, 4).unwrap();
            });
            let all: Vec<u16> = (10922..CLUSTER_SLOTS).collect();
            cluster.change(6, |map| map.give_slots(&all, ID1).unwrap());
            cluster.change(7, |map| map.move_slots(&[(&[6], None, goes)]).unwrap());
            cluster.change(8, |map| map.set_primary(ID2, goes).unwrap());

            cluster.change(9, |map| forget(map, goes));
            for map in &cluster.0 {
                assert_eq!(map.destination_of(6).as_deref(), Some(stays));
                assert_eq!(map.primary_of(ID2).as_deref(), Some(stays));
            }
            let started_again = SlotMap::empty_self(ID3, "h3", 7003);
            started_again.restore_committed(&cluster.0[0].serialize_committed());
            for three in [&cluster.0[3], &started_again] {
                assert_eq!(three.arriving_since(6), Some(7));
                assert!(three.is_left_over(5) && three.is_copied());
            }
        }
    }

    /// Only the first two have slots, so the other two can copy somebody.
    fn two_with_slots() -> Cluster {
        let cluster = Cluster::new();
        let all: Vec<u16> = (10922..CLUSTER_SLOTS).collect();
        cluster.change(1, |map| map.give_slots(&all, ID1).unwrap());
        cluster
    }

    /// The others get to know it by a second id. That has everything then, so the first one may go.
    #[test]
    fn a_node_that_gets_a_second_id_goes_on_with_it() {
        let made_up = made_up_id("h3", 7003);
        for (first, second) in [(ID3, &*made_up), (&*made_up, ID3)] {
            // As it was before, and then with the second id only.
            let changes_its_id = |role: &dyn Fn(&SlotMap)| {
                let cluster = two_with_slots();
                cluster.change(2, |map| forget(map, ID3));
                cluster.change(3, |map| map.meet(node(first, "h3", 7003)));
                cluster.change(4, role);
                cluster.change(5, |map| map.meet(node(second, "h3", 7003)));
                cluster.change(6, |map| forget(map, first));
                cluster
            };
            let cluster = changes_its_id(&|map| map.set_primary(first, ID0).unwrap());
            for map in &cluster.0 {
                assert_eq!(map.primary_of(second).as_deref(), Some(ID0));
            }
            assert!(cluster.0[3].copies(5));

            let cluster = changes_its_id(&|map| {
                map.set_primary(ID2, first).unwrap();
                map.serves(first, 1, 5000).unwrap();
            });
            let long = Duration::from_secs(5);
            for map in &cluster.0 {
                assert_eq!(map.primary_of(ID2).as_deref(), Some(second));
                assert_eq!(
                    (map.run_of(second), map.patience_of(second)),
                    (Some(1), long)
                );
            }
            // It was started again, and has said so. It knows that, whatever it was called before.
            cluster.change(7, |map| map.give_slots(&[5], second).unwrap());
            cluster.change(8, |map| map.serves(second, 2, 5000).unwrap());
            let three = &cluster.0[3];
            assert!(!three.is_unknown_as(2) && three.is_unknown_as(1));
            assert_eq!(
                (three.my_patience(2), three.my_patience(1)),
                (long, SHORTEST_PATIENCE)
            );
        }
    }

    /// Somebody else may have been there when an older version made up the id. From now on it stands for this node, so this one
    /// has the slots, and is still what it was.
    #[test]
    fn a_node_that_comes_to_the_address_of_a_made_up_id_gets_its_slots() {
        let made_up = &*made_up_id("h7", 7009);
        let cluster = two_with_slots();
        let three = &cluster.0[3];
        cluster.change(2, |map| map.meet(node(made_up, "h7", 7009)));
        cluster.change(3, |map| map.give_slots(&[5, 6], made_up).unwrap());
        cluster.change(4, |map| map.give_slots(&[7, 8], ID3).unwrap());
        cluster.change(5, |map| map.set_primary(ID2, ID3).unwrap());
        cluster.change(6, |map| map.serves(ID3, 2, 4000).unwrap());
        // Some slots are about to move between the two, and one from there to somebody else.
        let moves: [(&[u16], _, _); 3] =
            [(&[5], None, ID3), (&[6], None, ID0), (&[7], None, made_up)];
        cluster.change(7, |map| map.move_slots(&moves).unwrap());
        cluster.change(8, |map| map.serves(made_up, 9, 9000).unwrap());
        assert_eq!(three.arriving_since(5), Some(7));

        cluster.change(9, |map| map.set_address(ID3, "h7", 7009).unwrap());
        for map in &cluster.0 {
            let to = [5, 6, 7, 8].map(|slot| map.destination_of(slot));
            let to = to.each_ref().map(Option::as_deref);
            assert_eq!(to, [None, Some(ID0), None, None]);
            for id in [ID3, made_up] {
                assert_eq!(map.run_of(id), Some(2));
                assert_eq!(map.patience_of(id), Duration::from_secs(4));
                assert_eq!(replicas_of(map, id), [ID2]);
            }
        }
        let started_again = SlotMap::empty_self(ID3, "h7", 7009);
        started_again.restore_committed(&cluster.0[0].serialize_committed());
        for three in [three, &started_again] {
            assert!((5..9).all(|slot| three.owns(slot) && three.arriving_since(slot).is_none()));
            assert!(three.my_primary().is_none() && !three.is_unknown_as(2));
        }
    }

    /// It would become the replica of another one, or of itself, or the primary of somebody who copies something else. Or the id
    /// would stand for two nodes.
    #[test]
    fn a_node_does_not_come_to_an_address_where_it_would_be_somebody_else() {
        type Changes<'a> = &'a [&'a dyn Fn(&SlotMap)];
        let made_up = &*made_up_id("h7", 7009);
        let copies = |node, primary| move |map: &SlotMap| map.set_primary(node, primary).unwrap();
        let comes = |id| move |map: &SlotMap| map.set_address(id, "h7", 7009).unwrap();
        let has_slot = |map: &SlotMap| map.give_slots(&[5], made_up).unwrap();
        let gets_slot = |map: &SlotMap| map.move_slots(&[(&[5], None, made_up)]).unwrap();
        // Somebody may have given the id to a server.
        let goes = |map: &SlotMap| map.set_address(made_up, "h8", 7009).unwrap();
        // What has happened before, who comes to the address then, and whom it finds there.
        let cases: [(Changes, &str, Option<&str>); 11] = [
            (&[&copies(made_up, ID0)], ID3, Some(made_up)),
            (&[&copies(made_up, ID3)], ID3, Some(made_up)),
            (&[&copies(ID3, made_up)], ID3, Some(made_up)),
            (&[&copies(ID3, ID0)], ID3, None),
            (&[&copies(ID3, ID0), &has_slot], ID3, Some(made_up)),
            (&[&copies(ID3, ID0), &gets_slot], ID3, Some(made_up)),
            (&[&has_slot, &copies(ID2, made_up)], ID3, Some(made_up)),
            (&[&comes(ID2)], ID3, Some(made_up)),
            (&[&copies(made_up, ID0)], made_up, None),
            (&[&goes, &comes(ID3)], made_up, None),
            (&[&goes, &comes(ID3), &comes(ID2)], made_up, Some(ID2)),
        ];
        for (number, (before, id, there)) in cases.into_iter().enumerate() {
            let cluster = two_with_slots();
            cluster.change(2, |map| map.meet(node(made_up, "h7", 7009)));
            for (epoch, change) in (3..).zip(before) {
                cluster.change(epoch, |map| change(map));
            }
            let was = address(&cluster.0[0], id);
            cluster.change(9, |map| {
                let refused = |there: &str| SlotMutError::SomebodyIsThere(id.into(), there.into());
                let expected = there.map_or(Ok(()), |there| Err(refused(there)));
                assert_eq!(map.set_address(id, "h7", 7009), expected, "{number}");
                let is = address(map, id);
                if there.is_some() {
                    assert_eq!(is, was, "{number}");
                } else {
                    assert_eq!(is.as_deref(), Some("h7:7009"), "{number}");
                    assert_eq!(map.primary_of(id), map.primary_of(made_up), "{number}");
                }
            });
        }
    }

    /// A node was forgotten, and by its own configuration it still is where another one is now. It can't be that one. So what that
    /// one has to remove is not noted under the id that could be both.
    #[test]
    fn what_a_node_has_to_remove_stays_with_its_own_id() {
        let made_up = &*made_up_id("h3", 7003);
        let cluster = two_with_slots();
        cluster.change(2, |map| forget(map, ID3));
        cluster.change(3, |map| map.meet(node(made_up, "h3", 7003)));
        cluster.change(4, |map| map.set_address(ID2, "h3", 7003).unwrap());
        cluster.change(5, |map| map.move_slots(&[(&[5], None, ID2)]).unwrap());
        cluster.change(6, |map| map.keep_slots(&[5]));
        cluster.change(7, |map| map.give_slots(&[6], made_up).unwrap());
        let started_again = |id: &str| {
            let map = SlotMap::empty_self(id, "h3", 7003);
            map.restore_committed(&cluster.0[0].serialize_committed());
            map.leftovers(0..CLUSTER_SLOTS)
        };
        assert_eq!(started_again(ID2), [(5, 7)]);
        assert_eq!(started_again(ID3), []);

        // When that one is forgotten as well, all of it is noted under the made-up id. Now the first one may be meant by that.
        cluster.change(8, |map| forget(map, ID2));
        let goes_on = cluster.0[3].leftovers(0..CLUSTER_SLOTS);
        assert_eq!([goes_on, started_again(ID3)], [[(5, 8)], [(5, 8)]]);
    }

    /// Another node has the address of one that was forgotten. Then an older version makes up an id for it, and that could be
    /// either of them.
    #[test]
    fn a_forgotten_node_hears_of_an_id_for_its_address() {
        let cluster = two_with_slots();
        cluster.change(2, |map| forget(map, ID3));
        cluster.change(3, |map| map.set_address(ID2, "h3", 7003).unwrap());
        cluster.change(4, |map| map.set_primary(ID2, ID0).unwrap());
        assert!(cluster.0[3].my_primary().is_none());
        cluster.change(5, |map| {
            map.meet(node(&made_up_id("h3", 7003), "h3", 7003));
        });
        let started_again = SlotMap::empty_self(ID3, "h3", 7003);
        started_again.restore_committed(&cluster.0[0].serialize_committed());
        for three in [&cluster.0[3], &started_again] {
            assert_eq!(*three.my_primary().unwrap().id, *ID0);
            assert!(three.copies(5));
        }
    }

    /// A new node has the address of one that was known by two ids. Nobody knows which of the two the made-up one is, but each of
    /// them only is what was said about itself.
    #[test]
    fn a_new_node_at_the_address_of_one_with_two_ids() {
        let made_up = &*made_up_id("h2", 7002);
        let begin = || {
            let cluster = two_with_slots();
            cluster.change(2, |map| map.meet(node(made_up, "h2", 7002)));
            cluster.change(3, |map| forget(map, ID3));
            cluster.change(4, |map| map.meet(node(ID3, "h2", 7002)));
            cluster
        };
        let primaries = |map: &SlotMap| [ID2, ID3].map(|id| map.primary_of(id));
        let cluster = begin();
        cluster.change(5, |map| map.give_slots(&[5], ID2).unwrap());
        cluster.change(6, |map| map.set_primary(ID3, ID0).unwrap());
        for map in &cluster.0 {
            assert_eq!(primaries(map), [None, Some(ID0.into())]);
        }
        assert!(cluster.0[2].owns(5) && cluster.0[2].my_primary().is_none());

        // If one of them goes, the other one has the slot that was about to move there.
        let cluster = begin();
        cluster.change(5, |map| map.give_slots(&[5], ID3).unwrap());
        cluster.change(6, |map| map.move_slots(&[(&[5], None, ID2)]).unwrap());
        cluster.change(7, |map| forget(map, ID2));
        for map in &cluster.0 {
            assert_eq!(map.destination_of(5), None);
        }
        // If the made-up one goes, everything goes on with the first one.
        let cluster = begin();
        cluster.change(5, |map| map.move_slots(&[(&[5], None, made_up)]).unwrap());
        cluster.change(6, |map| forget(map, made_up));
        for map in &cluster.0 {
            assert_eq!(map.destination_of(5).as_deref(), Some(ID2));
        }
    }

    /// An older version has made up an id for a node that it could not ask. It stands for whoever is at that address.
    #[test]
    fn a_node_with_two_ids_keeps_its_address() {
        let made_up = made_up_id("h1", 7001);
        for me in [ID0, ID1] {
            let map = four_nodes(me);
            map.meet(node(&made_up, "h1", 7001));
            map.give_slots(&[5], &made_up).unwrap();
            let two_ids = SlotMutError::HasTwoIds(ID1.to_owned(), made_up.clone());
            assert_eq!(map.set_address(ID1, "new", 8001), Err(two_ids));
            assert_eq!(address(&map, ID1).unwrap(), "h1:7001");
            assert_eq!(map.owns(5), me == ID1);
            // Any other node can move, also to where one is known that has a made-up id. Then it is that one.
            map.set_address(ID2, "new", 8002).unwrap();
            assert_eq!(map.owns(5), me == ID1);
            let made_up = made_up_id("h9", 7009);
            map.meet(node(&made_up, "h9", 7009));
            map.give_slots(&[6], &made_up).unwrap();
            assert!(!map.owns(6));
            map.set_address(ID0, "h9", 7009).unwrap();
            assert_eq!([map.owns(5), map.owns(6)], [me == ID1, me == ID0]);
        }
        // The node has moved, but nobody has told the others. They still find the slots of the other id at the old address.
        let map = SlotMap::empty_self(ID1, "new", 8001);
        let before = four_nodes(ID0);
        before.meet(node(&made_up, "h1", 7001));
        before.give_slots(&[5], &made_up).unwrap();
        map.restore_committed(&before.serialize_committed());
        assert!(map.owns(5) && map.is_self(&made_up));
    }

    /// The made-up id stands for two servers at its address, and one of them copies the other one. When it takes the place of that
    /// one, somebody calls it by this id.
    #[test]
    fn a_replica_takes_over_from_an_id_that_stands_for_it_as_well() {
        let made_up = &*made_up_id("h0", 7000);
        let cluster = Cluster::new();
        let all: Vec<u16> = (0..crate::CLUSTER_SLOTS).collect();
        cluster.change(1, |map| map.release_slots(ID3, &all).unwrap());
        cluster.change(2, |map| map.set_primary(ID3, ID0).unwrap());
        cluster.change(3, |map| map.set_address(ID3, "h0", 7000).unwrap());
        cluster.change(4, |map| map.meet(node(made_up, "h0", 7000)));
        cluster.change(5, |map| map.fail_over(made_up, ID3, None).unwrap());
        for map in &cluster.0 {
            assert_eq!(map.primary_of(ID3), None);
            assert_eq!(map.primary_of(ID0).as_deref(), Some(ID3));
            assert_eq!(map.owner_id(0).as_deref(), Some(ID3));
        }
    }
}

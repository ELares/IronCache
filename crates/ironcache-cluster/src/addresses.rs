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
    /// # Errors
    ///
    /// Then nothing has changed: [`SlotMutError::UnknownNode`] if the others do not know the node, or
    /// [`SlotMutError::HasTwoIds`] if it has a second entry, which is only good for the address of today.
    pub fn set_address(&self, node_id: &str, host: &str, port: u16) -> Result<(), SlotMutError> {
        let mut table = self.table.lock().expect("slot-map node lock poisoned");
        let node = table.find(node_id)?;
        let is_me = node == self.self_idx.load(Ordering::Acquire) as usize;
        if is_me && table.agreed.is_none() {
            return Err(SlotMutError::UnknownNode(node_id.to_owned()));
        }
        let mut entries = table.entries_of(node).into_iter();
        if let Some(other) = entries.find(|&entry| entry != node) {
            let other = table.nodes[other].id.to_string();
            return Err(SlotMutError::HasTwoIds(node_id.to_owned(), other));
        }
        let entry = NodeEntry {
            id: node_id.into(),
            host: host.into(),
            port,
        };
        if is_me {
            table.agreed = Some(entry);
        } else {
            table.nodes[node] = entry;
        }
        self.note_addresses(&mut table);
        Ok(())
    }

    /// Where the others find the node `node_id`, if they know it. For THIS node that may be another address than the one
    /// that it names itself ([`Self::me`]).
    #[must_use]
    pub fn address_of(&self, node_id: &str) -> Option<(String, u16)> {
        let table = self.table.lock().expect("slot-map node lock poisoned");
        let node = table.position(node_id)?;
        let is_me = node == self.self_idx.load(Ordering::Acquire) as usize;
        if is_me && table.agreed.is_none() {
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

    /// A node has another address now, so maybe there are other entries now that are one server
    /// ([`NodeTable::is_same`]). For whoever holds the lock.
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
    use crate::made_up_id;
    use crate::tests::{ID0, ID1, ID2, ID3, four_nodes, node, replicas_of};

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
}

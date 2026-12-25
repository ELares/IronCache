// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node says about replication. `INFO`, `CLUSTER SHARDS`, the metrics page and the topology document all
//! show this, each in its own way.

use ironcache_cluster::SlotMap;
use ironcache_observe::{ReplicaLine, ReplicationInfo};
use ironcache_repl::status::{NodeCopy, Replication};

/// How this node is with its primary, or its replicas with it. Without replication, or outside of a cluster, it is a
/// primary that has no replicas.
#[must_use]
pub fn replication_info(
    map: Option<&SlotMap>,
    replication: Option<&Replication>,
) -> ReplicationInfo {
    let (Some(map), Some(replication)) = (map, replication) else {
        return ReplicationInfo::standalone();
    };
    let now = replication.now();
    let role = map.role();
    if let Some(primary) = role.primary {
        // `None` before the first connection.
        let copy = replication.own(role.number);
        let copy = copy.as_deref();
        return ReplicationInfo::Replica {
            host: primary.host.into(),
            port: primary.port,
            is_linked: copy.is_some_and(NodeCopy::is_linked),
            is_complete: copy.is_some_and(|copy| copy.age(now).is_some()),
            offset: copy.map_or(0, NodeCopy::position),
            missing: copy.map_or(0, NodeCopy::lag),
            silence: copy.map(|copy| copy.silence(now).as_secs()),
        };
    }
    let heads = replication.heads();
    let offset: u64 = heads.iter().sum();
    let nodes = map.nodes();
    let line = |copy: &NodeCopy| {
        let node = nodes.iter().find(|node| *node.id == *copy.node());
        let age = copy.age(now);
        let missing = copy.missing(&heads);
        ReplicaLine {
            // This node may not have heard of it yet.
            ip: node.map_or_else(String::new, |node| node.host.to_string()),
            port: node.map_or(0, |node| node.port),
            is_complete: age.is_some(),
            // Only a replica that lacks nothing has the offset of this node, even if some shards are ahead of `heads`.
            offset: offset - missing,
            missing,
            lag: age.unwrap_or_default().as_secs(),
        }
    };
    let replicas = replication.replicas();
    ReplicationInfo::Primary {
        offset,
        replicas: replicas.iter().map(|copy| line(copy)).collect(),
        good_replicas: replication.good_replicas(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_cluster::NodeEntry;
    use ironcache_env::Monotonic;
    use ironcache_repl::pairing::Pairing;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    /// `A` has all slots, and `B` is its replica. This is how the node `me` sees them.
    fn map_of(me: &str) -> SlotMap {
        let node = |id: &str, port| NodeEntry {
            id: id.into(),
            host: "10.0.0.1".into(),
            port,
        };
        let nodes = vec![(node(A, 7001), vec![[0, 16383]]), (node(B, 7002), vec![])];
        let map = SlotMap::build(nodes, me).unwrap();
        map.set_primary(B, A).unwrap();
        map
    }

    /// For a node with two shards, which have had 10 and 20 changes.
    fn replication() -> Arc<Replication> {
        let replication = Replication::new("a run", 2);
        for (shard, head) in [10, 20].into_iter().enumerate() {
            replication.set_head(shard, Arc::new(AtomicU64::new(head)));
        }
        Arc::new(replication)
    }

    /// So far ahead that no time has passed since then, however slow the test is.
    fn later(replication: &Replication) -> Monotonic {
        replication.now().saturating_add(Duration::from_secs(3600))
    }

    #[test]
    fn a_primary_knows_how_far_its_replicas_are() {
        let (map, replication) = (map_of(A), replication());
        let has = |replicas| ReplicationInfo::Primary {
            offset: 30,
            replicas,
            good_replicas: None,
        };
        let line = |port, is_complete, offset| ReplicaLine {
            ip: if port == 0 { "" } else { "10.0.0.1" }.to_owned(),
            port,
            is_complete,
            offset,
            missing: 30 - offset,
            lag: 0,
        };
        let info = || replication_info(Some(&map), Some(&replication));
        assert_eq!(info(), has(vec![]));

        let pairing = Pairing::new(2, 2).unwrap();
        let connect = |node, shard| replication.link_to_replica(node, pairing, (shard, shard));
        let links = [connect(B, 0), connect(B, 1)];
        links[0].complete(9, later(&replication));
        assert_eq!(info(), has(vec![line(7002, false, 9)]));
        links[1].complete(20, later(&replication));
        assert_eq!(info(), has(vec![line(7002, true, 29)]));
        // One shard is ahead of the figures of this node, and another one still lacks something.
        links[1].complete(25, later(&replication));
        assert_eq!(info(), has(vec![line(7002, true, 29)]));
        links[0].complete(10, later(&replication));
        assert_eq!(info(), has(vec![line(7002, true, 30)]));
        let _unknown = connect("c", 0);
        assert_eq!(info(), has(vec![line(7002, true, 30), line(0, false, 0)]));
    }

    #[test]
    fn a_replica_knows_how_far_it_is() {
        let (map, replication) = (map_of(B), replication());
        let role = map.role_number();
        let has = |is_linked, is_complete, offset, missing, silence| ReplicationInfo::Replica {
            host: "10.0.0.1".to_owned(),
            port: 7001,
            is_linked,
            is_complete,
            offset,
            missing,
            silence,
        };
        let info = || replication_info(Some(&map), Some(&replication));
        assert_eq!(info(), has(false, false, 0, 0, None));

        // The primary has only one shard.
        let pairing = Pairing::new(1, 2).unwrap();
        let [first, second] =
            [0, 1].map(|shard| replication.link_to_primary(role, A, pairing, (0, shard)));
        let (first, second) = (first.unwrap(), second.unwrap());
        first.heard(later(&replication));
        first.complete(50, later(&replication));
        second.set_head(50);
        assert_eq!(info(), has(true, false, 0, 50, Some(0)));
        second.complete(48, later(&replication));
        assert_eq!(info(), has(true, true, 48, 2, Some(0)));
        drop(first);
        assert_eq!(info(), has(false, true, 48, 2, Some(0)));

        // It is a primary itself now.
        map.fail_over(A, B).unwrap();
        assert!(matches!(info(), ReplicationInfo::Primary { .. }));
        assert_eq!(
            replication_info(Some(&map), None),
            ReplicationInfo::standalone()
        );
    }
}

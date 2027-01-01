// SPDX-License-Identifier: MIT OR Apache-2.0
//! What is odd about a configuration although a server can run with it: it does less then than somebody may expect, and that
//! might only come to light when a node is lost.

use ironcache_config::{ClusterMode, Config};
use std::env::temp_dir;

/// What the log says about this configuration when the server starts, and when `ironcache check` looks at it.
pub fn doubts(config: &Config) -> Vec<String> {
    let mut doubts = Vec::new();
    let is_raft = config.cluster_mode == ClusterMode::Raft;
    let nodes = config.cluster_topology.as_ref().map(|its| its.nodes.len());
    if !config.cluster_enabled {
        if is_raft || nodes.is_some() {
            let why = "cluster_enabled is not true, so this server does not belong to any cluster, whatever cluster_mode and \
                       cluster_topology say";
            doubts.push(why.to_owned());
        }
        return doubts;
    }
    if is_raft && config.data_dir.is_none() {
        doubts.push(format!(
            "there is no data_dir, so this node has the log of the cluster in '{}', where nothing may be left after a restart of \
             the machine. Then it has to hear everything from the others. If all nodes lose theirs, the cluster forgets all \
             changes, and begins anew as cluster_topology says",
            temp_dir().display()
        ));
    }
    if is_raft && nodes == Some(2) {
        let why = "cluster_topology only names two nodes. If the cluster has no others, it can't decide anything while one of \
                   them is down, so no replica takes the place of its primary then. That needs a third node, which may be one \
                   without slots";
        doubts.push(why.to_owned());
    }
    doubts
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_config::{ClusterNode, ClusterTopology};

    /// With so many nodes.
    fn with(cluster_enabled: bool, cluster_mode: ClusterMode, nodes: usize) -> Config {
        let node = |number: usize| ClusterNode {
            id: format!("{number:x}").repeat(40),
            host: "127.0.0.1".to_owned(),
            port: 7000,
            slots: Vec::new(),
            replica_of: None,
        };
        let nodes: Vec<_> = (0..nodes).map(node).collect();
        Config {
            cluster_enabled,
            cluster_mode,
            cluster_topology: (!nodes.is_empty()).then_some(ClusterTopology { nodes }),
            data_dir: Some("/data".into()),
            ..Config::default()
        }
    }

    /// The first words of each.
    fn begins(config: &Config) -> Vec<String> {
        let first = |doubt: String| doubt.split(' ').take(4).collect::<Vec<_>>().join(" ");
        doubts(config).into_iter().map(first).collect()
    }

    #[test]
    fn a_server_says_what_its_cluster_lacks() {
        use ClusterMode::{Raft, ShardOwners, Static};
        let alone = "cluster_enabled is not true,";
        let two = "cluster_topology only names two";
        for (config, expected) in [
            (Config::default(), vec![]),
            (with(true, Raft, 3), vec![]),
            (with(true, Raft, 1), vec![]),
            (with(true, Raft, 2), vec![two]),
            (with(true, Static, 2), vec![]),
            (with(true, Static, 0), vec![]),
            (with(true, ShardOwners, 0), vec![]),
            (with(false, Raft, 2), vec![alone]),
            (with(false, Raft, 0), vec![alone]),
            (with(false, Static, 3), vec![alone]),
            (with(false, Static, 0), vec![]),
        ] {
            assert_eq!(begins(&config), expected, "{config:?}");
        }
    }

    #[test]
    fn a_node_of_a_cluster_says_if_it_has_no_folder_for_its_log() {
        let without = |enabled, mode, nodes| Config {
            data_dir: None,
            ..with(enabled, mode, nodes)
        };
        let none = "there is no data_dir,";
        let two = "cluster_topology only names two";
        assert_eq!(begins(&without(true, ClusterMode::Raft, 3)), [none]);
        assert_eq!(begins(&without(true, ClusterMode::Raft, 2)), [none, two]);
        assert!(begins(&without(true, ClusterMode::Static, 3)).is_empty());
        assert!(begins(&without(false, ClusterMode::Static, 0)).is_empty());
        let said = doubts(&without(true, ClusterMode::Raft, 3)).concat();
        assert!(said.contains(&temp_dir().display().to_string()), "{said}");
    }
}

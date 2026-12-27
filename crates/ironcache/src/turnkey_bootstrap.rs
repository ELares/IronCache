// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a new cluster gets its nodes and slots.
//!
//! In raft mode, the nodes of `cluster_topology` in the configuration begin a cluster together as soon as all of them are
//! there (ADR-0041). From then on they vote with each other. But which nodes the cluster shows to its clients, and who has
//! which slots, is decided in the Raft log, like every change of it later on, so at first it has none. If the
//! configuration says who gets which slots, whoever leads the cluster proposes exactly that. Otherwise it is up to the
//! operator, with `CLUSTER MEET` and `CLUSTER ADDSLOTS`.
//!
//! It is a single entry ([`ConfigCmd::Form`]), so a cluster has all of it or nothing, whoever is lost in the middle.
//! And it has an effect only if it is the first decision about the cluster. The nodes see that when they carry it out,
//! all of them the same way, so nothing here has to be certain that the cluster is new. It does no harm if two leaders
//! propose it one after the other, and nothing that was changed since then is ever taken back by it.

use std::sync::Arc;
use std::time::Duration;

use ironcache_cluster::SlotMap;
use ironcache_config::ClusterTopology;
use ironcache_raft::{ConfigCmd, FoundingNode};
use ironcache_runtime::{Runtime, TokioRuntime};
use ironcache_server::{ProposeOutcome, RaftHandle, View};

/// How often to look whether there is something to do.
const LOOK: Duration = Duration::from_millis(200);

/// See to it that a new cluster gets the nodes and slots of `topology`, in the background. One shard of the node does
/// this for all of them.
pub fn spawn_on_shard(cluster: Arc<SlotMap>, raft: RaftHandle, topology: &ClusterTopology) {
    if topology.nodes.iter().all(|node| node.slots.is_empty()) {
        // The operator will do it.
        return;
    }
    TokioRuntime::new().spawn_on_shard(form(cluster, raft, founding_nodes(topology)));
}

fn founding_nodes(topology: &ClusterTopology) -> Vec<FoundingNode> {
    let nodes = topology.nodes.iter().map(|node| FoundingNode {
        id: node.id.clone(),
        host: node.host.clone(),
        port: node.port,
        slots: node.slots.clone(),
    });
    nodes.collect()
}

/// Until something is decided about the cluster, propose this whenever this node leads it.
async fn form(cluster: Arc<SlotMap>, raft: RaftHandle, nodes: Vec<FoundingNode>) {
    // The epoch counts the decisions.
    while cluster.current_epoch() == 0 {
        // A node that has been started again hears a moment later what is decided already.
        let status = raft.status();
        if status.is_leader() && status.view == View::Shown {
            let nodes = nodes.clone();
            let outcome = raft.propose(ConfigCmd::Form { nodes }).await;
            if matches!(outcome, ProposeOutcome::Committed(_)) && cluster.current_epoch() == 1 {
                tracing::info!(
                    "ironcache: the new cluster has the nodes and slots of the configuration now"
                );
            }
        }
        TokioRuntime::new().timer(LOOK).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_config::ClusterNode;
    use ironcache_raft::NodeId;

    #[test]
    fn a_cluster_begins_with_the_nodes_of_the_topology() {
        let node = |digit: &str, port, slots: &[[u16; 2]]| ClusterNode {
            id: digit.repeat(40),
            host: format!("node-{digit}.example"),
            port,
            slots: slots.to_vec(),
        };
        let topology = ClusterTopology {
            nodes: vec![
                node("a", 6379, &[[0, 100], [102, 16_383]]),
                node("b", 6380, &[]),
            ],
        };
        let founding = |digit: &str, port, slots: &[[u16; 2]]| FoundingNode {
            id: digit.repeat(40),
            host: format!("node-{digit}.example"),
            port,
            slots: slots.to_vec(),
        };
        let expected = [
            founding("a", 6379, &[[0, 100], [102, 16_383]]),
            founding("b", 6380, &[]),
        ];
        assert_eq!(founding_nodes(&topology), expected);
    }

    #[test]
    fn it_goes_on_until_something_is_decided() {
        // This node leads the cluster, but nothing that it proposes is ever decided.
        let raft = RaftHandle::for_test(NodeId(1), Some(NodeId(1)));
        let cluster = Arc::new(SlotMap::empty_self(&"a".repeat(40), "127.0.0.1", 7000));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut forming = std::pin::pin!(form(Arc::clone(&cluster), raft, Vec::new()));
            let early = tokio::time::timeout(3 * LOOK, forming.as_mut()).await;
            assert!(early.is_err(), "it has given up");
            cluster.set_committed_epoch(1);
            let end = tokio::time::timeout(Duration::from_secs(30), forming).await;
            assert!(end.is_ok(), "it does not end");
        });
    }
}

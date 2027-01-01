// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a new cluster gets its nodes, slots and replicas.
//!
//! In raft mode, the nodes of `cluster_topology` in the configuration begin a cluster together as soon as all of them are
//! there (ADR-0041). From then on they vote with each other. But which nodes the cluster shows to its clients, and who has
//! which slots, is decided in the Raft log, like every change of it later on, so at first it has none. If the
//! configuration says who gets which slots, or who is a replica, whoever leads the cluster proposes exactly that. (Before
//! they begin, all nodes have made sure that their configurations say the same: [`plan`].) Otherwise it is up to the
//! operator, with `CLUSTER MEET`, `CLUSTER ADDSLOTS` and `CLUSTER REPLICATE`.
//!
//! It is a single entry ([`ConfigCmd::Form`]), so a cluster has all of it or nothing, whoever is lost in the middle.
//! And it has an effect only if it is the first decision about the cluster. The nodes see that when they carry it out,
//! all of them the same way, so nothing here has to be certain that the cluster is new. It does no harm if two leaders
//! propose it one after the other, and nothing that was changed since then is ever taken back by it.

use std::sync::Arc;
use std::time::Duration;

use ironcache_cluster::SlotMap;
use ironcache_config::ClusterTopology;
use ironcache_config::sha256::sha256_hex;
use ironcache_raft::{ConfigCmd, FoundingNode};
use ironcache_runtime::{Runtime, TokioRuntime};
use ironcache_server::{ProposeOutcome, RaftHandle, View};

/// How often to look whether there is something to do.
const LOOK: Duration = Duration::from_millis(200);

/// See to it that a new cluster gets the nodes, slots and replicas of `topology`, in the background. One shard of the node
/// does this for all of them.
pub fn spawn_on_shard(cluster: Arc<SlotMap>, raft: RaftHandle, topology: &ClusterTopology) {
    if let Some(nodes) = founding_nodes(topology) {
        TokioRuntime::new().spawn_on_shard(form(cluster, raft, nodes));
    }
}

/// Whether a new cluster with this `topology` gives out its slots by itself.
pub(crate) fn gives_out_slots(topology: &ClusterTopology) -> bool {
    founding_nodes(topology).is_some()
}

/// `None`: it only says where the nodes are, so the operator will do the rest.
fn founding_nodes(topology: &ClusterTopology) -> Option<Vec<FoundingNode>> {
    let nodes = topology.nodes.iter().map(|node| FoundingNode {
        id: node.id.clone(),
        host: node.host.clone(),
        port: node.port,
        slots: node.slots.clone(),
        replica_of: node.replica_of.clone(),
    });
    let nodes: Vec<FoundingNode> = nodes.collect();
    let is_told = |node: &FoundingNode| !node.slots.is_empty() || node.replica_of.is_some();
    nodes.iter().any(is_told).then_some(nodes)
}

/// A number for what `topology` gives to the nodes of a new cluster: who has which slots, and who copies whom. Another
/// configuration has the same one if it says the same in other words. Where the nodes are does not matter, since each of them
/// tells the others itself.
pub(crate) fn plan(topology: &ClusterTopology) -> u64 {
    let nodes = topology.nodes.iter().map(|node| {
        let mut slots = node.slots.clone();
        slots.sort_unstable();
        // 0 to 5 and 6 to 9 are 0 to 9.
        let runs = slots.chunk_by(|one, next| u32::from(one[1]) + 1 == u32::from(next[0]));
        let runs = runs.map(|run| (run[0][0], run[run.len() - 1][1]));
        let runs: Vec<_> = runs.collect();
        format!("{} {runs:?} {:?}\n", node.id, node.replica_of)
    });
    let mut nodes: Vec<String> = nodes.collect();
    nodes.sort_unstable();
    let digits = sha256_hex(nodes.concat().as_bytes());
    u64::from_str_radix(&digits[..16], 16).unwrap_or_default()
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
                    "ironcache: the new cluster has the nodes, slots and replicas of the configuration now"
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

    fn node(digit: &str, slots: &[[u16; 2]], primary: Option<&str>) -> ClusterNode {
        ClusterNode {
            id: digit.repeat(40),
            host: format!("node-{digit}.example"),
            port: 6379,
            slots: slots.to_vec(),
            replica_of: primary.map(|digit| digit.repeat(40)),
        }
    }

    #[test]
    fn all_who_say_the_same_have_the_same_plan() {
        let plan_of = |nodes: &[ClusterNode]| {
            let nodes = nodes.to_vec();
            plan(&ClusterTopology { nodes })
        };
        let [a, c] = [node("a", &[[0, 9000]], None), node("c", &[], Some("a"))];
        let b = node("b", &[[9001, 16_383]], None);
        let ours = plan_of(&[a.clone(), b.clone(), c.clone()]);

        let in_parts = node("b", &[[12_000, 16_383], [9001, 9001], [9002, 11_999]], None);
        let elsewhere = ClusterNode {
            host: "10.0.0.1".to_owned(),
            port: 7000,
            ..a.clone()
        };
        assert_eq!(plan_of(&[c.clone(), in_parts, elsewhere]), ours);

        let [has_less, has_more] = [8999, 9001].map(|last| node("a", &[[0, last]], None));
        let copies_another = node("c", &[], Some("b"));
        let copies_nobody = node("c", &[], None);
        let has_a_hole = node("a", &[[0, 5], [7, 9000]], None);
        let others = [
            vec![a.clone(), b.clone()],
            vec![has_less, b.clone(), c.clone()],
            vec![has_more, b.clone(), c.clone()],
            vec![has_a_hole, b.clone(), c.clone()],
            vec![a.clone(), b.clone(), copies_another],
            vec![a.clone(), b.clone(), copies_nobody],
            vec![node("b", &a.slots, None), node("a", &b.slots, None), c],
        ];
        let mut plans: Vec<u64> = others.iter().map(|nodes| plan_of(nodes)).collect();
        plans.push(ours);
        plans.sort_unstable();
        plans.dedup();
        assert_eq!(plans.len(), others.len() + 1);
    }

    #[test]
    fn a_cluster_begins_with_the_nodes_of_the_topology() {
        let founding = |digit: &str, slots: &[[u16; 2]], primary: Option<&str>| FoundingNode {
            id: digit.repeat(40),
            host: format!("node-{digit}.example"),
            port: 6379,
            slots: slots.to_vec(),
            replica_of: primary.map(|digit| digit.repeat(40)),
        };
        let begin = |nodes: &[ClusterNode]| {
            let nodes = nodes.to_vec();
            founding_nodes(&ClusterTopology { nodes })
        };

        let ranges = [[0, 100], [102, 16_383]];
        assert_eq!(
            begin(&[node("a", &ranges, None), node("b", &[], None)]),
            Some(vec![founding("a", &ranges, None), founding("b", &[], None)])
        );
        // The operator gives the slots to somebody later, but it is clear who copies whom.
        assert_eq!(
            begin(&[node("a", &[], None), node("b", &[], Some("a"))]),
            Some(vec![
                founding("a", &[], None),
                founding("b", &[], Some("a"))
            ])
        );
        assert_eq!(begin(&[node("a", &[], None), node("b", &[], None)]), None);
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

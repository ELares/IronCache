// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLUSTER MEET` and `CLUSTER FORGET` in raft mode: who belongs to the cluster.
//!
//! Each of them changes two things, one after the other: the table of the nodes, where everybody finds the address of a
//! node and its slots, and the members of the Raft group, who hear of all changes and decide about them. The table always
//! comes first. The others can only reach a node that is let in if they know where it is. And whether a node can go is
//! decided with the table: as long as it has slots, it stays there, and then it has to stay a member, too, or it would
//! serve these slots without ever hearing that somebody else has got them.
//!
//! If only the first of the two comes about, no harm is done, and the same command does the rest when it is sent again.

use super::serve_cluster_cmd::{commit, just_changed, no_leader, refused, slot_map};
use crate::raft_boot::{build_cluster_security, node_id_from_announce};
use bytes::Bytes;
use ironcache_cluster::{CLUSTER_SLOTS, SlotMap, SlotMutError};
use ironcache_clusterbus::{PeerEndpoint, bus_port};
use ironcache_protocol::ErrorReply;
use ironcache_raft::{ConfigCmd, MembershipChange, NodeId};
use ironcache_raft_net::{Who, who_is};
use ironcache_runtime::TokioRuntime;
use ironcache_server::cmd_cluster::parse_address;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ClusterConfig, MembershipOutcome, RaftHandle, View};
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// So long a command waits for the answer of another node, and so long until the others agree to a change of the members.
/// Whoever has sent it may only wait for 5 seconds (our console, for example), and should hear what is wrong.
const PATIENCE: Duration = Duration::from_secs(4);

/// The pause before it tries again.
const PAUSE: Duration = Duration::from_millis(200);

/// `CLUSTER MEET <host> <port> [<bus-port>]`: the node there belongs to this cluster from now on.
///
/// It has no vote at first. The leader gives it one as soon as it has everything that has been decided so far.
///
/// Only the node itself knows its id, and whether it is free, so it is asked. If it doesn't answer, nothing is changed.
pub(super) async fn meet(
    ctx: &ServerContext,
    raft: &RaftHandle,
    host: &[u8],
    port: &[u8],
    named: Option<&Bytes>,
) -> Result<(), ErrorReply> {
    let (host, port) = parse_address(host, port, named)?;
    let place = PeerEndpoint::new(host.clone(), bus_port(port));
    if let Some(named) = named.filter(|named| **named != place.port.to_string()) {
        return Err(ErrorReply::err(format!(
            "Invalid bus port specified: {}. That of a node with the port {port} always is {}",
            String::from_utf8_lossy(named),
            place.port
        )));
    }
    let now = raft.until(|now| now.view == View::Shown && now.cluster.is_some());
    let now = now.await;
    let (View::Shown, Some(own)) = (now.view, now.cluster) else {
        return Err(knows_too_little());
    };
    let who = ask(ctx, &place).await?;
    let node = node_id_from_announce(&who.id);
    let is_member = has(&members(raft).await?, node);
    let map = slot_map(ctx)?;
    if let Some(why) = objection(&who, own, is_member, map) {
        return Err(ErrorReply::err(format!(
            "Nothing was changed. The node at {place} can not be let in: {why}"
        )));
    }

    if !is_member {
        must_lead(ctx, raft).await?;
    }
    if map.find_node(|id| id == who.id).is_none() {
        let id = who.id;
        commit(ctx, raft, vec![ConfigCmd::AddNode { id, host, port }]).await?;
    }
    if is_member {
        return Ok(());
    }
    change_members(ctx, raft, |members| {
        (!has(members, node)).then_some(MembershipChange::AddLearner(node))
    })
    .await
}

/// `CLUSTER FORGET <id>`: this node does not belong to the cluster any more.
pub(super) async fn forget(
    ctx: &ServerContext,
    raft: &RaftHandle,
    id: &[u8],
) -> Result<(), ErrorReply> {
    if raft.until(|now| now.view == View::Shown).await.view != View::Shown {
        return Err(knows_too_little());
    }
    let id = String::from_utf8_lossy(id).into_owned();
    let node = node_id_from_announce(&id);
    let members = members(raft).await?;
    let is_member = has(&members, node);
    let map = slot_map(ctx)?;
    let is_known = map
        .find_node(|id| node_id_from_announce(id) == node)
        .is_some();
    match map.may_forget(&id) {
        Ok(()) => {}
        // A command before this one has not come to its end.
        Err(SlotMutError::UnknownNode(_)) if is_member && !is_known => {}
        // A node can't leave its own table. But if it leads the others, nobody else can let it go.
        Err(SlotMutError::ForgetSelf) if is_member && members.voters.len() > 1 => {
            if (0..CLUSTER_SLOTS).any(|slot| map.owns(slot)) {
                return Err(refused(&SlotMutError::NodeOwnsSlots(id)));
            }
        }
        Err(why) => return Err(refused(&why)),
    }

    if is_member {
        must_lead(ctx, raft).await?;
    }
    if is_known {
        commit(ctx, raft, vec![ConfigCmd::RemoveNode { id: id.clone() }]).await?;
        // Somebody may have given it slots at the last moment.
        if node != raft.node_id() && map.find_node(|known| known == id).is_some() {
            return Err(just_changed());
        }
    }
    if !is_member {
        return Ok(());
    }
    change_members(ctx, raft, |members| removal(members, node)).await
}

/// The change after which `node` is no member any more, if it is one.
fn removal(members: &ClusterConfig, node: NodeId) -> Option<MembershipChange> {
    if members.voters.contains(&node) {
        Some(MembershipChange::RemoveVoter(node))
    } else {
        let is_learner = members.learners.contains(&node);
        is_learner.then_some(MembershipChange::RemoveLearner(node))
    }
}

/// Who belongs to the cluster. While a change is on its way that could still be undone, nobody can say that, so this
/// waits for its end.
async fn members(raft: &RaftHandle) -> Result<ClusterConfig, ErrorReply> {
    let members = timeout(PATIENCE, raft.members()).await;
    members.ok().flatten().ok_or_else(not_agreed)
}

fn has(members: &ClusterConfig, node: NodeId) -> bool {
    members.voters.contains(&node) || members.learners.contains(&node)
}

fn knows_too_little() -> ErrorReply {
    ErrorReply::clusterdown(
        "This node does not know yet who belongs to its cluster. Send the command to the leader, or again in a moment",
    )
}

fn not_agreed() -> ErrorReply {
    ErrorReply::clusterdown(
        "The others have not agreed to a change of the members yet. Send the command again",
    )
}

/// Only the leader can change the members. Whoever has asked another node has to know that before anything is changed.
async fn must_lead(ctx: &ServerContext, raft: &RaftHandle) -> Result<(), ErrorReply> {
    let now = raft.until(|now| now.leader_id.is_some()).await;
    if now.is_leader() {
        Ok(())
    } else {
        Err(no_leader(ctx))
    }
}

/// Asks the node that listens for the others at `place` who it is. It may only just be starting, so whatever goes
/// wrong is tried again.
async fn ask(ctx: &ServerContext, place: &PeerEndpoint) -> Result<Who, ErrorReply> {
    let security = build_cluster_security(&ctx.boot);
    let security = security.map_err(|why| ErrorReply::err(why.to_string()))?;
    let mut problem = None;
    let answer = async {
        loop {
            match who_is(&TokioRuntime::new(), place, security.as_ref()).await {
                Ok(who) => return who,
                Err(why) => problem = Some(why.to_string()),
            }
            sleep(PAUSE).await;
        }
    };
    let answer = timeout(PATIENCE, answer).await;
    answer.map_err(|_| {
        let why = problem.unwrap_or_else(|| "it does not answer".to_owned());
        ErrorReply::err(format!(
            "Nothing was changed. The node that should listen for the others at {place} can not be asked who it is: {why}"
        ))
    })
}

/// Why the cluster with the number `own` does not let in a node that says this of itself, if it doesn't.
fn objection(who: &Who, own: u64, is_member: bool, map: &SlotMap) -> Option<String> {
    let node = node_id_from_announce(&who.id);
    let namesake = map.find_node(|id| id != who.id && node_id_from_announce(id) == node);
    if let Some(other) = namesake {
        return Some(format!(
            "its id {} begins with the same 16 digits as that of the node {}, and the nodes tell each other apart by these",
            who.id, other.id
        ));
    }
    match who.cluster {
        Some(its) if its != own => Some(format!(
            "it belongs to the cluster {its:016x}, and this one is {own:016x} \
             (docs/RUNBOOK.md, \"A node of another cluster\")"
        )),
        // This node knows its cluster, so somebody else has answered.
        None if *who.id == *map.me().id => Some("it has the same id as this node".to_owned()),
        // Of the members, one or the other may only just have started. They do not wait to be let in either.
        None if !who.is_waiting && !is_member => Some(
            "it does not wait to be let in: it has a cluster already, or begins one of its own \
             (docs/RUNBOOK.md, \"A node of another cluster\")"
                .to_owned(),
        ),
        _ => None,
    }
}

/// Changes the members of the cluster until `next` has nothing to change any more. It is asked anew each time, because
/// somebody else may have changed them meanwhile. There is only one change at a time.
async fn change_members(
    ctx: &ServerContext,
    raft: &RaftHandle,
    next: impl Fn(&ClusterConfig) -> Option<MembershipChange>,
) -> Result<(), ErrorReply> {
    let work = async {
        loop {
            let Some(change) = next(&members(raft).await?) else {
                return Ok(());
            };
            match raft.propose_membership(change).await {
                MembershipOutcome::Committed(_) => return Ok(()),
                MembershipOutcome::NotLeader => return Err(no_leader(ctx)),
                MembershipOutcome::Refused(why) => return Err(ErrorReply::err(why)),
                MembershipOutcome::InFlight => sleep(PAUSE).await,
            }
        }
    };
    let done = timeout(PATIENCE, work).await;
    done.unwrap_or_else(|_| Err(not_agreed()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::context_of;
    use ironcache_cluster::NodeEntry;
    use ironcache_config::Config;
    use tokio::net::TcpListener;

    #[test]
    fn a_node_that_gives_no_answer_is_asked_again() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let place = PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port());
            let ctx = context_of(Config::default());
            let hangs_up = async {
                for _ in 0..3 {
                    drop(listener.accept().await.unwrap());
                }
            };
            tokio::select! {
                () = hangs_up => {}
                answer = ask(&ctx, &place) => panic!("{answer:?}"),
            }
        });
    }

    #[test]
    fn a_node_can_go_with_and_without_a_vote() {
        let members = ClusterConfig {
            voters: [NodeId(1)].into(),
            learners: [NodeId(2)].into(),
            is_decided: true,
        };
        let voter = Some(MembershipChange::RemoveVoter(NodeId(1)));
        let learner = Some(MembershipChange::RemoveLearner(NodeId(2)));
        assert_eq!(removal(&members, NodeId(1)), voter);
        assert_eq!(removal(&members, NodeId(2)), learner);
        assert_eq!(removal(&members, NodeId(3)), None);
    }

    #[test]
    fn a_cluster_only_lets_in_a_node_that_is_free() {
        let [me, a, b] = ["0", "a", "b"].map(|digit| digit.repeat(40));
        let map = SlotMap::empty_self(&me, "", 1);
        map.meet(NodeEntry {
            id: a.as_str().into(),
            host: "".into(),
            port: 2,
        });
        let says = |id: &String, cluster, is_waiting| Who {
            id: id.clone(),
            cluster,
            is_waiting,
        };
        let lets_in = |who: &Who, is_member| objection(who, 7, is_member, &map).is_none();
        for id in [&a, &b] {
            for is_member in [false, true] {
                // It waits, or it was here before.
                assert!(lets_in(&says(id, None, true), is_member));
                assert!(lets_in(&says(id, Some(7), false), is_member));
                // It belongs to another cluster.
                assert!(!lets_in(&says(id, Some(8), false), is_member));
            }
            // Those that begin a cluster do not wait for one.
            assert!(!lets_in(&says(id, None, false), false));
            assert!(lets_in(&says(id, None, false), true));
        }
        // To the others, it would be the node that they know already.
        let like_a = a[..16].to_owned() + &b[16..];
        let why = objection(&says(&like_a, None, true), 7, true, &map).unwrap();
        assert!(why.contains(&a), "{why}");

        // This node, and another one with its id.
        assert!(lets_in(&says(&me, Some(7), false), true));
        for is_waiting in [false, true] {
            assert!(!lets_in(&says(&me, None, is_waiting), true));
        }
    }
}

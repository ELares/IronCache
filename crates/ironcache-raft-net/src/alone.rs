// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node does before it goes on without the others (`CLUSTER RECOVER`).
//!
//! Whoever sends the command says that the others are gone for good. If that is a mistake, there are two clusters
//! afterwards, and both have the same slots. The node can't tell whether they are gone, or only can't be reached. But it can ask
//! all that it knows of ([`who_is`](crate::who_is())), and most mistakes show then ([`Others::objection`]):
//!
//! - Enough of them are there to elect a leader. They just have not done that yet.
//! - One of them knows more than this node. That would be lost.
//! - One of them belongs to another cluster now. Mostly that is because it was sent the same command before.
//!
//! Whoever says nothing for a few seconds is taken for gone.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use ironcache_clusterbus::PeerEndpoint;
use ironcache_raft::{NodeId, RaftStorage, StateMachine};
use ironcache_runtime::Runtime;
use tokio::sync::{mpsc, oneshot};

use crate::{RaftClusterBusNode, Who, node_id_from_announce, who_is};

/// So long the others may take for their answers. It is as long as this node waits for a leader before that.
const PATIENCE: Duration = Duration::from_secs(3);

/// The pause before a node is asked again that has not given an answer.
const PAUSE: Duration = Duration::from_millis(200);

/// Why a node does not go on without the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WhyNot {
    /// Somebody leads the cluster.
    HasLeader,
    /// The node has nothing in its log.
    KnowsNothing,
    /// So many of the nodes with a vote are there, of so many. That is enough to elect a leader.
    EnoughAreThere {
        /// The node itself is one of them.
        count: usize,
        /// Of how many.
        of: usize,
    },
    /// This one knows more.
    KnowsLess(Other),
    /// This one belongs to another cluster.
    OtherCluster {
        /// It has said so.
        who: Other,
        /// The number of its cluster.
        its: u64,
        /// The number of the cluster of this node.
        own: u64,
    },
}

/// One of the others that has given an answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Other {
    /// Its id.
    pub id: String,
    /// Where it listens for the other nodes.
    pub place: PeerEndpoint,
}

/// What a node knows itself, and what the others have said.
#[derive(Debug)]
pub struct Others {
    me: NodeId,
    own: Who,
    /// The number of the cluster in the log of this node, whether that entry is decided or not. 0: there is none.
    cluster: u64,
    /// The answers, and where they came from.
    said: BTreeMap<NodeId, (Who, PeerEndpoint)>,
}

impl Others {
    /// Why this node should not go on without them.
    pub(crate) fn objection(&self) -> Option<WhyNot> {
        if !self.own.has_log() {
            return Some(WhyNot::KnowsNothing);
        }
        let other = |who: &Who, place: &PeerEndpoint| Other {
            id: who.id.clone(),
            place: place.clone(),
        };
        for (who, place) in self.said.values() {
            let another = who.cluster.filter(|its| *its != self.cluster);
            if let Some(its) = another.filter(|_| self.cluster != 0) {
                return Some(WhyNot::OtherCluster {
                    who: other(who, place),
                    its,
                    own: self.cluster,
                });
            }
        }

        // Nobody knows better who has a vote than the one with the most in its log.
        let (mut most, mut knows_more) = (&self.own, None);
        for (who, place) in self.said.values() {
            if who.reached.log > most.reached.log {
                (most, knows_more) = (who, Some(place));
            }
        }
        // Whoever has lost its log gives nobody its vote before it has heard from all the others.
        let is_whole = |other: &&NodeId| {
            if **other == self.me {
                self.own.is_whole
            } else {
                let said = self.said.get(other);
                said.is_some_and(|(who, _)| who.is_whole)
            }
        };
        let there = |voters: &BTreeSet<NodeId>| voters.iter().filter(is_whole).count();
        let voters = most.voters();
        if voters.iter().all(|those| there(those) > those.len() / 2) {
            return Some(WhyNot::EnoughAreThere {
                count: there(&voters[0]),
                of: voters[0].len(),
            });
        }
        knows_more.map(|place| WhyNot::KnowsLess(other(most, place)))
    }
}

impl<R, S, M> RaftClusterBusNode<R, S, M>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
    S: RaftStorage,
    M: StateMachine,
{
    /// Asks all the others who they are, wherever they may be. `answer` gets what they say as soon as all have answered, or
    /// after [`PATIENCE`].
    pub(crate) fn ask_others(&self, answer: oneshot::Sender<Others>) {
        let me = self.raft.id();
        let mut others = Others {
            me,
            own: Who::new("", 0, &self.raft, None, None, |_| None),
            cluster: self.raft.members().cluster,
            said: BTreeMap::new(),
        };
        let mut silent: BTreeSet<_> = others.own.members.keys().copied().collect();
        silent.remove(&me);
        let (tell, mut heard) = mpsc::unbounded_channel();
        for &node in &silent {
            for place in self.all_places_of(node) {
                let (rt, security) = (self.rt.clone(), self.security.clone());
                let tell = tell.clone();
                self.rt.spawn_on_shard(async move {
                    let who = async {
                        loop {
                            match who_is(&rt, &place, security.as_ref(), None).await {
                                Ok(who) if node_id_from_announce(&who.id) == node => return who,
                                _ => rt.timer(PAUSE).await,
                            }
                        }
                    };
                    tokio::select! {
                        who = who => {
                            let _ = tell.send((node, (who, place.clone())));
                        }
                        () = tell.closed() => {}
                    }
                });
            }
        }
        drop(tell);
        let rt = self.rt.clone();
        self.rt.spawn_on_shard(async move {
            let all = async {
                while !silent.is_empty() {
                    let Some((node, answer)) = heard.recv().await else {
                        // Nobody says where the others are.
                        return;
                    };
                    silent.remove(&node);
                    others.said.insert(node, answer);
                }
            };
            tokio::select! {
                () = all => {}
                () = rt.timer(PATIENCE) => {}
            }
            let _ = answer.send(others);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::roll_call::tests::{address_of, blank, id, member, run, says, says_at};
    use ironcache_env::{Monotonic, SystemEnv};
    use ironcache_raft::{LogEntry, MemStorage, Members, RaftConfig, RaftNode};
    use ironcache_runtime::TokioRuntime;
    use ironcache_runtime::test_ports::free_port;
    use tokio::net::TcpListener;

    /// The cluster of the node 1.
    const OURS: u64 = 7;

    /// This node, as an answer names it.
    fn other(node: u64) -> Other {
        Other {
            id: node.to_string().repeat(40),
            place: PeerEndpoint::new(format!("n{node}"), 1),
        }
    }

    /// The node 1 says `own` itself, and the others say this.
    fn others(own: Who, said: impl IntoIterator<Item = (u64, Who)>) -> Others {
        let said = said.into_iter().map(|(node, who)| {
            let Other { id, place } = other(node);
            (NodeId(node), (Who { id, ..who }, place))
        });
        Others {
            me: NodeId(1),
            own,
            cluster: OURS,
            said: said.collect(),
        }
    }

    /// There were five nodes with a vote.
    #[test]
    fn a_node_only_goes_on_alone_if_nobody_else_can_go_on() {
        let ends_at = |place| member(place, 1..=5);
        let part = |place| Who {
            is_whole: false,
            ..ends_at(place)
        };
        let own = (5, 4);
        let knows_less = |node| Some(WhyNot::KnowsLess(other(node)));
        let enough = |count, of| Some(WhyNot::EnoughAreThere { count, of });
        for (said, expected) in [
            (vec![], None),
            (vec![(2, ends_at(own))], None),
            (vec![(2, ends_at(own)), (3, ends_at((4, 9)))], enough(3, 5)),
            // Those that have lost their logs, or a part, do not elect anybody.
            (vec![(2, ends_at(own)), (3, blank(1))], None),
            (vec![(2, ends_at(own)), (3, part(own))], None),
            // But they may know more than this one.
            (vec![(2, ends_at(own)), (3, part((5, 5)))], knows_less(3)),
            (vec![(2, ends_at((5, 5))), (3, blank(1))], knows_less(2)),
            (vec![(2, ends_at((6, 1)))], knows_less(2)),
            (vec![(2, part((5, 6))), (3, ends_at((5, 5)))], knows_less(2)),
            // One without a vote does not help to elect somebody.
            (vec![(2, ends_at(own)), (6, ends_at(own))], None),
            // Whoever knows more also knows who has a vote by now.
            (vec![(2, member((5, 5), 1..=3))], enough(2, 3)),
            (
                vec![(2, member((5, 5), 2..=8)), (3, member((5, 5), 2..=8))],
                knows_less(2),
            ),
            (
                vec![(2, member((5, 5), 2..=4)), (3, member((5, 5), 2..=4))],
                enough(2, 3),
            ),
        ] {
            let found = others(ends_at(own), said.clone()).objection();
            assert_eq!(found, expected, "{said:?}");
        }
        // This one has lost its log as well, or a part of it.
        let two = || [(2, ends_at(own)), (3, ends_at(own))];
        let objection = |own| others(own, two()).objection();
        assert_eq!(objection(blank(1)), Some(WhyNot::KnowsNothing));
        assert_eq!(objection(part(own)), None);
    }

    #[test]
    fn a_node_does_not_go_on_alone_if_another_one_has_done_that() {
        let of = |cluster, place| Who {
            cluster,
            ..member(place, 1..=5)
        };
        let own = || of(None, (5, 4));
        // They are only certain of their cluster once somebody has led them since they were started.
        for ours in [None, Some(OURS)] {
            let others = others(own(), [(2, of(ours, (5, 4)))]);
            assert_eq!(others.objection(), None);
        }
        let expected = WhyNot::OtherCluster {
            who: other(3),
            its: 8,
            own: OURS,
        };
        for place in [(5, 3), (6, 5)] {
            let said = [(2, of(None, (5, 5))), (3, of(Some(8), place))];
            let others = others(own(), said);
            assert_eq!(others.objection(), Some(expected.clone()));
        }
        // The log of this one comes from version 0.1.0, where clusters had no numbers.
        let others = Others {
            cluster: 0,
            ..others(own(), [(3, of(Some(8), (5, 3)))])
        };
        assert_eq!(others.objection(), None);
    }

    #[test]
    fn a_node_asks_all_others_wherever_they_may_be() {
        run(async {
            let mut storage = MemStorage::new();
            storage.set_current_term(5);
            let voters = [1, 2, 3].map(id).into();
            let members = Members {
                cluster: OURS,
                ..Members::of(voters)
            };
            storage.append(LogEntry {
                term: 5,
                index: 1,
                payload: ironcache_raft::EntryPayload::Members(members),
            });
            let raft = RaftNode::new(id(1), BTreeSet::new(), storage, RaftConfig::default());
            let second = says(2, member((5, 1), [])).await;
            let third = says(3, blank(3)).await;
            let peers = [(id(2), second.clone()), (id(3), third.clone())].into();
            let (mut node, _handle) =
                RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), peers);
            // The last thing that it has heard of this one is not true any more: another one is there.
            node.note_address(id(2), address_of(&third), Monotonic::ZERO);
            let ask = async |node: &RaftClusterBusNode<_, _, _>| {
                let (answer, others) = oneshot::channel();
                node.ask_others(answer);
                others.await.unwrap()
            };
            let answers = tokio::time::timeout(PATIENCE / 2, ask(&node)).await;
            let others = answers.expect("all of them have answered");
            assert_eq!((others.me, others.cluster), (id(1), OURS));
            assert!(others.own.has_log() && others.own.is_whole);
            let said = others.said.iter();
            let lives = said.map(|(node, (who, place))| (*node, who.life, place));
            let expected = [(id(2), 1, &second), (id(3), 3, &third)];
            assert_eq!(lives.collect::<Vec<_>>(), expected);

            // One of them stands still, and another one is only just starting.
            let here = |port: u16| ("127.0.0.1".to_owned(), port - 10_000);
            let hangs = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = hangs.local_addr().unwrap().port();
            node.note_address(id(2), here(port), Monotonic::ZERO);
            let port = free_port();
            node.note_address(id(3), here(port), Monotonic::ZERO);
            node.peers.clear();
            let (others, _) = tokio::join!(ask(&node), async {
                tokio::time::sleep(2 * PAUSE).await;
                says_at(port, 3, blank(4)).await
            });
            let lives = others.said.into_values().map(|(who, _)| who.life);
            assert_eq!(lives.collect::<Vec<_>>(), [4]);
        });
    }
}

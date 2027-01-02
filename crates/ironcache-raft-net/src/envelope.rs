// SPDX-License-Identifier: MIT OR Apache-2.0
//! What goes with a message from one node to another, like the words on an envelope.
//!
//! - **Who it is for.** The sender may have a wrong address: somebody has mixed up two nodes in its configuration, or the
//!   address belongs to another node by now. Whoever gets a message for somebody else does not take it, and says so. Then
//!   the sender looks for the right one at the other addresses that it knows, and its log says what is wrong.
//! - **Where its sender can be reached.** A node that was away for a while does not know the ones that have joined
//!   meanwhile, but it may take its vote for one of them to lead the cluster. And that leader only sends what the node
//!   has missed, the addresses among it, if it gets an answer.
//! - **Which cluster it is about.** Two clusters can have nodes of the same names, and get to each other's addresses:
//!   somebody has given a node a new configuration without taking its old log away, or has begun a second cluster beside
//!   the first one. Their logs look the same to Raft, which only compares terms and places in the log. So a node that
//!   belongs to a cluster takes nothing that is about another one ([`Envelope::is_about_another`]), and says so.
//! - **The time** ([`Times`]), who has not said anything for a while, and who is down (the module `contact`).
//! - **Which process of its sender** has written it: there must never be two at once (the module `twin`).
//!
//! Version 0.1.0 has no envelopes. It says nothing of all this, and does not take messages that do.

use core::time::Duration;
use std::collections::BTreeSet;
use std::net::IpAddr;

use ironcache_raft::{NodeId, RaftMsg, RaftNode, RaftStorage, StateMachine};

use crate::Times;
use crate::contact::{Silent, nanos};
use crate::entry::{Cursor, put_node, put_str, put_u16, put_u64};

/// Where clients find a node: its host, and its port. It listens for the other nodes at the same host, at the port that goes
/// with this one ([`bus_port`](ironcache_clusterbus::bus_port)).
pub type Address = (String, u16);

/// See the module docs. The sender says what it knows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Envelope {
    /// Who the message is for.
    pub to: Option<NodeId>,
    /// Where its sender can be reached, by its own configuration.
    pub address: Option<Address>,
    /// What its sender says about the time.
    pub times: Option<Times>,
    /// The number of the cluster that the message is about ([`cluster_of`]). 0: whoever asks has nothing in its log yet
    /// that says where it belongs.
    pub cluster: Option<u64>,
    /// If this is the log of the leader, or the answer to that: the members of the cluster that have not said for a while
    /// that they are well.
    pub silent: Option<Silent>,
    /// If this is the log of the leader, or a part of its snapshot: the members of the cluster that have not answered it for so
    /// long that they are down.
    pub down: BTreeSet<NodeId>,
    /// The number of the process that has sent it ([`Who::life`](crate::Who::life)).
    pub life: Option<u64>,
    /// Where it has come from. Its sender does not write that down: whoever gets it sees where the connection comes from.
    pub postmark: Option<IpAddr>,
}

/// Whether `msg` asks for something for the log of its sender: for a vote, or that somebody takes what is in it.
fn is_question(msg: &RaftMsg) -> bool {
    matches!(
        msg,
        RaftMsg::RequestVote { .. }
            | RaftMsg::PreVote { .. }
            | RaftMsg::AppendEntries { .. }
            | RaftMsg::InstallSnapshot { .. }
    )
}

/// Whether `msg` is the answer to such a question.
pub(crate) fn is_answer(msg: &RaftMsg) -> bool {
    matches!(
        msg,
        RaftMsg::RequestVoteResp { .. }
            | RaftMsg::PreVoteResp { .. }
            | RaftMsg::AppendEntriesResp { .. }
            | RaftMsg::InstallSnapshotResp { .. }
    )
}

/// Which cluster `msg` is about, which the node of `raft` is about to send. If it is an answer, `asked` is what the
/// question was about.
///
/// A question is about the log of whoever asks. Everything else is about the cluster to which the node belongs, if it is
/// certain of that.
pub(crate) fn cluster_of<S: RaftStorage, M: StateMachine>(
    raft: &RaftNode<S, M>,
    msg: &RaftMsg,
    asked: Option<u64>,
) -> Option<u64> {
    if is_question(msg) {
        Some(raft.members().cluster)
    } else if is_answer(msg) {
        asked
    } else {
        raft.cluster()
    }
}

impl Envelope {
    const HAS_TO: u8 = 1;
    const HAS_ADDRESS: u8 = 2;
    const HAS_TIMES: u8 = 4;
    const HAS_CLUSTER: u8 = 8;
    const HAS_SILENT: u8 = 16;
    const HAS_LIFE: u8 = 32;
    const HAS_DOWN: u8 = 64;

    /// Whether the node of `raft` does not take `msg`, which goes with this, because of the cluster that it is about.
    ///
    /// An answer has to be about the log of the node, or it is not the answer to its question. Everything else is only
    /// refused if the node is certain of its own cluster. Until something of its log is committed, it can't be: if two nodes
    /// have led a new cluster one after the other, each of them may have written down its beginning, and what the first one
    /// has written is replaced.
    pub(crate) fn is_about_another<S: RaftStorage, M: StateMachine>(
        &self,
        raft: &RaftNode<S, M>,
        msg: &RaftMsg,
    ) -> bool {
        if is_answer(msg) {
            let own = raft.members().cluster;
            return self.cluster.is_some_and(|cluster| cluster != own);
        }
        self.other_cluster(raft.cluster()).is_some()
    }

    /// The cluster that this is about, if it is another one than `own`, to which the node that gets it is certain to
    /// belong.
    pub(crate) fn other_cluster(&self, own: Option<u64>) -> Option<u64> {
        let own = own?;
        self.cluster.filter(|cluster| ![0, own].contains(cluster))
    }

    /// A byte that says what there is, and then all of it.
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let mut out = vec![0];
        if let Some(to) = self.to {
            out[0] |= Self::HAS_TO;
            put_node(&mut out, to);
        }
        if let Some((host, port)) = &self.address {
            out[0] |= Self::HAS_ADDRESS;
            put_str(&mut out, host);
            put_u16(&mut out, *port);
        }
        if let Some(times) = &self.times {
            out[0] |= Self::HAS_TIMES;
            times.put(&mut out);
        }
        if let Some(cluster) = self.cluster {
            out[0] |= Self::HAS_CLUSTER;
            put_u64(&mut out, cluster);
        }
        if let Some(silent) = &self.silent {
            out[0] |= Self::HAS_SILENT;
            put_u64(&mut out, silent.len() as u64);
            for (&node, &silence) in silent {
                put_node(&mut out, node);
                put_u64(&mut out, nanos(silence));
            }
        }
        if let Some(life) = self.life {
            out[0] |= Self::HAS_LIFE;
            put_u64(&mut out, life);
        }
        if !self.down.is_empty() {
            out[0] |= Self::HAS_DOWN;
            put_u64(&mut out, self.down.len() as u64);
            for &node in &self.down {
                put_node(&mut out, node);
            }
        }
        out
    }

    /// `None`: a part is missing. If there is more, a later version has more to say.
    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut cur = Cursor::new(bytes);
        let flags = cur.u8()?;
        let mut envelope = Envelope::default();
        if flags & Self::HAS_TO != 0 {
            envelope.to = Some(cur.node()?);
        }
        if flags & Self::HAS_ADDRESS != 0 {
            envelope.address = Some((cur.string()?, cur.u16()?));
        }
        if flags & Self::HAS_TIMES != 0 {
            envelope.times = Some(Times::get(&mut cur)?);
        }
        if flags & Self::HAS_CLUSTER != 0 {
            envelope.cluster = Some(cur.u64()?);
        }
        if flags & Self::HAS_SILENT != 0 {
            let mut silent = Silent::new();
            for _ in 0..cur.u64()? {
                silent.insert(cur.node()?, Duration::from_nanos(cur.u64()?));
            }
            envelope.silent = Some(silent);
        }
        if flags & Self::HAS_LIFE != 0 {
            envelope.life = Some(cur.u64()?);
        }
        if flags & Self::HAS_DOWN != 0 {
            for _ in 0..cur.u64()? {
                envelope.down.insert(cur.node()?);
            }
        }
        Some(envelope)
    }
}

#[cfg(test)]
mod tests {
    use ironcache_raft::{EntryPayload, LogEntry, MemStorage, Members, ProposeOutcome, RaftConfig};

    use super::*;

    /// One of each kind: questions, answers, and what goes to the leader and back.
    fn messages() -> [Vec<RaftMsg>; 3] {
        let (term, node, index) = (3, NodeId(2), 1);
        let questions = vec![
            RaftMsg::RequestVote {
                term,
                candidate: node,
                last_log_index: index,
                last_log_term: term,
            },
            RaftMsg::PreVote {
                term,
                candidate: node,
                last_log_index: index,
                last_log_term: term,
            },
            RaftMsg::AppendEntries {
                term,
                leader: node,
                prev_log_index: index,
                prev_log_term: term,
                entries: vec![],
                leader_commit: index,
            },
            RaftMsg::InstallSnapshot {
                term,
                leader_id: node,
                last_included_index: index,
                last_included_term: term,
                offset: 0,
                data: vec![],
                done: true,
                members: Members::of(BTreeSet::from([node])),
            },
        ];
        let answers = vec![
            RaftMsg::RequestVoteResp {
                term,
                vote_granted: true,
            },
            RaftMsg::PreVoteResp {
                term,
                vote_granted: true,
            },
            RaftMsg::AppendEntriesResp {
                term,
                success: true,
                match_index: index,
            },
            RaftMsg::InstallSnapshotResp {
                term,
                last_included_index: index,
                installed: true,
                next_offset: 0,
            },
        ];
        let others = vec![
            RaftMsg::ForwardPropose {
                corr: 1,
                payload: EntryPayload::Noop,
            },
            RaftMsg::ForwardProposeResult {
                corr: 1,
                outcome: ProposeOutcome::NotLeader,
            },
        ];
        [questions, answers, others]
    }

    /// The first one is the cluster that its log is from, and the second one that of which it is certain.
    fn node(log: u64, certain: Option<u64>) -> RaftNode<MemStorage> {
        let mut storage = MemStorage::new();
        let members = Members {
            cluster: log,
            ..Members::of(BTreeSet::from([NodeId(1), NodeId(2)]))
        };
        storage.append(LogEntry {
            term: 1,
            index: 1,
            payload: EntryPayload::Members(members),
        });
        if let Some(certain) = certain {
            storage.set_cluster(certain);
        }
        RaftNode::new(NodeId(1), BTreeSet::new(), storage, RaftConfig::default())
    }

    #[test]
    fn a_message_says_which_cluster_it_is_about() {
        let [questions, answers, others] = messages();
        let is_about = |node: &RaftNode<MemStorage>, messages: &[RaftMsg]| {
            let mut about: Vec<_> = messages
                .iter()
                .map(|msg| cluster_of(node, msg, Some(5)))
                .collect();
            about.dedup();
            about
        };
        for certain in [None, Some(7)] {
            let node = node(7, certain);
            assert_eq!(is_about(&node, &questions), [Some(7)]);
            assert_eq!(is_about(&node, &answers), [Some(5)]);
            assert_eq!(is_about(&node, &others), [certain]);
        }
    }

    #[test]
    fn a_node_takes_nothing_that_is_about_another_cluster() {
        let [questions, answers, others] = messages();
        let is_taken = |node: &RaftNode<MemStorage>, messages: &[RaftMsg]| {
            let of_this = |cluster| {
                let envelope = Envelope {
                    cluster,
                    ..Envelope::default()
                };
                let is_taken = |msg| !envelope.is_about_another(node, msg);
                let taken = messages.iter().filter(|msg| is_taken(msg)).count();
                assert!([0, messages.len()].contains(&taken), "{cluster:?}");
                taken > 0
            };
            // Whoever says nothing about it may have an older version.
            [None, Some(0), Some(7), Some(8)].map(of_this)
        };
        let certain = node(7, Some(7));
        assert_eq!(is_taken(&certain, &questions), [true, true, true, false]);
        assert_eq!(is_taken(&certain, &answers), [true, false, true, false]);
        assert_eq!(is_taken(&certain, &others), [true, true, true, false]);

        // The other leader may be the right one.
        let uncertain = node(7, None);
        assert_eq!(is_taken(&uncertain, &questions), [true; 4]);
        assert_eq!(is_taken(&uncertain, &answers), [true, false, true, false]);
        assert_eq!(is_taken(&uncertain, &others), [true; 4]);

        let empty = node(0, None);
        assert_eq!(is_taken(&empty, &questions), [true; 4]);
        assert_eq!(is_taken(&empty, &answers), [true, true, false, false]);
        assert_eq!(is_taken(&empty, &others), [true; 4]);
    }

    #[test]
    fn an_envelope_arrives_as_it_was_written() {
        let to = [None, Some(NodeId(0)), Some(NodeId(u64::MAX))];
        let address = [None, Some(("cache-1.example".to_owned(), 6379))];
        let mut times = vec![None];
        for (sent, is_well, known, unled) in [
            (0, false, None, None),
            (1, true, None, Some(0)),
            (u64::MAX, false, Some(0), Some(u64::MAX)),
            (2, true, Some(1), None),
        ] {
            times.push(Some(Times {
                sent,
                is_well,
                known,
                unled: unled.map(Duration::from_nanos),
            }));
        }
        let silent = [
            None,
            Some(Silent::new()),
            Some(Silent::from([
                (NodeId(0), Duration::from_nanos(1)),
                (NodeId(u64::MAX), Duration::from_nanos(u64::MAX)),
            ])),
        ];
        let down = [
            BTreeSet::new(),
            BTreeSet::from([0, 7, u64::MAX].map(NodeId)),
        ];
        let mut envelopes = Vec::new();
        for to in to {
            for address in &address {
                for times in &times {
                    for silent in &silent {
                        let numbers = [None, Some(u64::MAX)];
                        envelopes.extend(numbers.iter().zip(&down).map(|(&number, down)| {
                            Envelope {
                                to,
                                address: address.clone(),
                                times: *times,
                                cluster: number,
                                silent: silent.clone(),
                                down: down.clone(),
                                life: number.map(|number| number - 1),
                                postmark: None,
                            }
                        }));
                    }
                }
            }
        }
        for envelope in envelopes {
            let mut bytes = envelope.to_bytes();
            for length in 0..bytes.len() {
                assert_eq!(Envelope::from_bytes(&bytes[..length]), None, "{length}");
            }
            assert_eq!(Envelope::from_bytes(&bytes).as_ref(), Some(&envelope));
            bytes.extend(b"and more");
            assert_eq!(Envelope::from_bytes(&bytes), Some(envelope));
        }
    }
}

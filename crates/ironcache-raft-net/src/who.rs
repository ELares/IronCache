// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node says about itself to somebody who only knows where it is.
//!
//! `CLUSTER MEET` names no more than an address. Before a cluster lets in the node that is there, somebody has to ask it
//! for its id, and whether it is free: if it belongs to another cluster, or is about to begin one, it takes nothing from
//! the leader of this one. And a node that has just been started with nothing in its log asks the others how far they have
//! got, and who belongs to the cluster ([`crate::roll_call`]). The question goes to the port where the nodes listen for each
//! other. There, both have the same certificates and the same secret, if they have any, and it takes no password.
//!
//! A node that has nothing in its log does not send anything else but this question at first, and it only gets on once somebody
//! writes to it. So with the question it says where it is ([`Caller`]): it may have another address than before.
//!
//! Version 0.1.0 does not know the question, and closes the connection.

use std::collections::{BTreeMap, BTreeSet};

use ironcache_cluster::is_valid_node_id;
use ironcache_clusterbus::{BusError, ClusterSecurity, PeerConn, PeerEndpoint, Reply};
use ironcache_raft::{LogEnd, NodeId, RaftNode, RaftStorage, Reached, StateMachine};
use ironcache_runtime::Runtime;

use crate::codec::is_place;
use crate::entry::{Cursor, put_str, put_u16, put_u64};
use crate::roll_call::RollCall;
use crate::{Address, Envelope, latest_term, parse_node};

/// The question. If the one who asks is a node that the others have to find, two more words say who that is ([`Caller`]).
pub(crate) const RAFTWHO: &[u8] = b"RAFTWHO";

/// Nobody names more nodes than this.
const MOST_MEMBERS: u64 = 1000;

/// The node that asks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    /// Its id.
    pub node: NodeId,
    /// Where it can be reached, by its own configuration.
    pub address: Address,
}

impl Caller {
    /// The same words with which every message of a node begins: its number, and then what is on the outside.
    fn to_words(&self) -> [Vec<u8>; 2] {
        let envelope = Envelope {
            address: Some(self.address.clone()),
            ..Envelope::default()
        };
        [self.node.0.to_string().into_bytes(), envelope.to_bytes()]
    }

    /// `None`: these are not such words.
    pub(crate) fn from_words(words: &[Vec<u8>]) -> Option<Self> {
        let [node, envelope] = words else {
            return None;
        };
        Some(Caller {
            node: parse_node(node)?,
            address: Envelope::from_bytes(envelope)?.address?,
        })
    }
}

/// The answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Who {
    /// The id of the node (`cluster_announce_id`).
    pub id: String,
    /// The number of the cluster that it belongs to, if it is certain of that ([`crate::Status::cluster`]).
    pub cluster: Option<u64>,
    /// Whether it waits for a cluster that lets it in: nobody has told it yet who belongs to one.
    pub is_waiting: bool,
    /// This number is another one after each start of the node.
    pub life: u64,
    /// How far it has got.
    pub reached: Reached,
    /// Whether it has everything that it has ever confirmed, as far as it knows ([`ironcache_raft::RaftNode::is_whole`]).
    pub is_whole: bool,
    /// Who belongs to the cluster. If nobody has told it that yet, the nodes that it would begin a cluster with.
    pub members: BTreeMap<NodeId, Member>,
    /// As long as it asks the others: which of them has the most in its log, if that is more than it has itself, and where
    /// that one is. So there is a cluster already.
    pub heard_from: Option<(NodeId, Option<PeerEndpoint>)>,
    /// If there was nothing in its log when it was started: what the nodes are to have in the cluster that it would begin, or
    /// has begun ([`crate::IfNew::Begin`]). Others that are about to begin it, too, may ask a moment later than that.
    pub plan: Option<u64>,
}

/// What a node knows about one of the members of its cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// Whether its vote counts. If not, it only hears of everything.
    pub votes: bool,
    /// Whether it has counted before the last change of the members, as long as nobody knows whether that change is decided.
    /// Otherwise there is no difference.
    pub voted: bool,
    /// Where the others find it.
    pub place: Option<PeerEndpoint>,
}

impl Member {
    const VOTES: u8 = 1;
    const VOTED: u8 = 2;
    const HAS_PLACE: u8 = 4;

    fn put(&self, node: NodeId, out: &mut Vec<u8>) {
        put_u64(out, node.0);
        let flags = [
            (self.votes, Self::VOTES),
            (self.voted, Self::VOTED),
            (self.place.is_some(), Self::HAS_PLACE),
        ];
        let set = flags.iter().filter(|(is_set, _)| *is_set);
        out.push(set.map(|(_, flag)| flag).sum());
        if let Some(PeerEndpoint { host, port }) = &self.place {
            put_str(out, host);
            put_u16(out, *port);
        }
    }

    fn get(cur: &mut Cursor<'_>) -> Option<(NodeId, Self)> {
        let node = NodeId(cur.u64()?);
        let flags = cur.u8()?;
        let place = if flags & Self::HAS_PLACE == 0 {
            None
        } else {
            Some(PeerEndpoint::new(cur.string()?, cur.u16()?))
        };
        let member = Member {
            votes: flags & Self::VOTES != 0,
            voted: flags & Self::VOTED != 0,
            place,
        };
        Some((node, member))
    }
}

impl Who {
    const HAS_CLUSTER: u8 = 1;
    const IS_WAITING: u8 = 2;
    const IS_WHOLE: u8 = 4;
    const HAS_HEARD: u8 = 8;
    const HAS_PLAN: u8 = 16;

    /// What the node with this `id` says in this `life`. The others find a node where `place_of` says.
    pub(crate) fn new<S, M>(
        id: &str,
        life: u64,
        raft: &RaftNode<S, M>,
        roll_call: Option<&RollCall>,
        plan: Option<u64>,
        place_of: impl Fn(NodeId) -> Option<PeerEndpoint>,
    ) -> Self
    where
        S: RaftStorage,
        M: StateMachine,
    {
        let all = raft.members();
        let mut members = BTreeMap::new();
        if all.are_known() {
            let before = raft.voters_before();
            let before = before.as_ref().unwrap_or(&all.voters);
            for node in all.all().chain(before.iter().copied()) {
                let member = Member {
                    votes: all.voters.contains(&node),
                    voted: before.contains(&node),
                    place: place_of(node),
                };
                members.insert(node, member);
            }
        } else if let Some(nodes) = roll_call.and_then(RollCall::begins_with) {
            for &node in nodes {
                let member = Member {
                    votes: true,
                    voted: true,
                    place: place_of(node),
                };
                members.insert(node, member);
            }
        }
        let reached = raft.reached();
        let heard_from = roll_call.and_then(|call| {
            let (node, who) = call.knows_most()?;
            let place = place_of(node).or_else(|| call.places_of(node).next().cloned());
            (who.reached.log > reached.log).then_some((node, place))
        });
        Who {
            id: id.to_owned(),
            cluster: raft.cluster(),
            is_waiting: !all.are_known() && roll_call.is_none_or(RollCall::has_to_be_let_in),
            life,
            reached,
            is_whole: raft.is_whole(),
            members,
            heard_from,
            plan,
        }
    }

    /// Whose votes count, and whose votes counted before the last change ([`Member::voted`]).
    pub(crate) fn voters(&self) -> [BTreeSet<NodeId>; 2] {
        let those = |counts: fn(&Member) -> bool| {
            let members = self.members.iter();
            let those = members.filter(move |(_, member)| counts(member));
            those.map(|(node, _)| *node).collect()
        };
        [those(|member| member.votes), those(|member| member.voted)]
    }

    /// Whether there is anything in its log.
    pub(crate) fn has_log(&self) -> bool {
        self.reached.log != LogEnd::default()
    }

    /// A byte that says what there is, and then all of it.
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let mut out = vec![0];
        put_str(&mut out, &self.id);
        if let Some(cluster) = self.cluster {
            out[0] |= Self::HAS_CLUSTER;
            put_u64(&mut out, cluster);
        }
        if self.is_waiting {
            out[0] |= Self::IS_WAITING;
        }
        if self.is_whole {
            out[0] |= Self::IS_WHOLE;
        }
        let Reached { term, log } = self.reached;
        let count = self.members.len() as u64;
        for number in [self.life, term, log.term, log.index, count] {
            put_u64(&mut out, number);
        }
        for (node, member) in &self.members {
            member.put(*node, &mut out);
        }
        if let Some((node, place)) = self.heard_from.clone() {
            out[0] |= Self::HAS_HEARD;
            let member = Member {
                votes: false,
                voted: false,
                place,
            };
            member.put(node, &mut out);
        }
        if let Some(plan) = self.plan {
            out[0] |= Self::HAS_PLAN;
            put_u64(&mut out, plan);
        }
        out
    }

    /// `None`: a part is missing, the id is none, or no node can have got there. If there is more, a later version has
    /// more to say.
    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut cur = Cursor::new(bytes);
        let flags = cur.u8()?;
        let id = cur.string().filter(|id| is_valid_node_id(id))?;
        let cluster = if flags & Self::HAS_CLUSTER == 0 {
            None
        } else {
            Some(cur.u64()?)
        };
        let life = cur.u64()?;
        let term = cur.u64().filter(|term| *term <= latest_term(0))?;
        let log = LogEnd {
            term: cur.u64().filter(|its| *its <= term)?,
            index: cur.u64()?,
        };
        if !is_place(log.index, log.term) {
            return None;
        }
        let count = cur.u64().filter(|count| *count <= MOST_MEMBERS)?;
        let members = (0..count).map(|_| Member::get(&mut cur));
        let members = members.collect::<Option<_>>()?;
        let heard_from = if flags & Self::HAS_HEARD == 0 {
            None
        } else {
            let (node, member) = Member::get(&mut cur)?;
            Some((node, member.place))
        };
        let plan = if flags & Self::HAS_PLAN == 0 {
            None
        } else {
            Some(cur.u64()?)
        };
        Some(Who {
            id,
            cluster,
            is_waiting: flags & Self::IS_WAITING != 0,
            life,
            reached: Reached { term, log },
            is_whole: flags & Self::IS_WHOLE != 0,
            members,
            heard_from,
            plan,
        })
    }
}

/// Asks the node that listens for the others at `place` who it is. If `caller` is given, that node hears where the one is who
/// asks.
///
/// It has no time limit of its own: a node that stands still takes the connection, and says nothing.
///
/// # Errors
///
/// The node can't be reached, or gives no answer to this question.
pub async fn who_is<R>(
    rt: &R,
    place: &PeerEndpoint,
    security: Option<&ClusterSecurity>,
    caller: Option<&Caller>,
) -> Result<Who, BusError<R::Error>>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
{
    let mut node = PeerConn::connect_endpoint_secure(rt, place, security).await?;
    let caller = caller.map(Caller::to_words);
    let caller = caller.iter().flatten().map(Vec::as_slice);
    let question: Vec<_> = core::iter::once(RAFTWHO).chain(caller).collect();
    let who = match node.request(rt, &question).await? {
        Reply::Bulk(Some(answer)) => Who::from_bytes(&answer),
        Reply::Error(why) => return Err(BusError::Remote(why)),
        _ => None,
    };
    who.ok_or(BusError::Protocol("it does not say who the node is"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_raft::{
        EntryPayload, LogEntry, MemStorage, Members, MembershipChange, RaftConfig,
    };

    const ID: &str = "0123456789abcdef0123456789abcdef01234567";

    /// The node with this id has got to `term`, and its log ends at the entry `index` of the term `last`.
    fn who(id: &str, term: u64, last: u64, index: u64) -> Who {
        Who {
            id: id.to_owned(),
            cluster: None,
            is_waiting: true,
            life: 7,
            reached: Reached {
                term,
                log: LogEnd { term: last, index },
            },
            is_whole: false,
            members: BTreeMap::new(),
            heard_from: None,
            plan: None,
        }
    }

    /// So many members, in all their variety.
    fn members(count: u64) -> BTreeMap<NodeId, Member> {
        let member = |number: u64| Member {
            votes: number & 1 == 0,
            voted: number & 2 == 0,
            place: (number & 4 == 0).then(|| PeerEndpoint::new(format!("n{number}"), 65535)),
        };
        (0..count).map(|nth| (NodeId(nth), member(nth))).collect()
    }

    #[test]
    fn a_node_that_asks_says_who_it_is() {
        let caller = Caller {
            node: NodeId(u64::MAX),
            address: ("cache-1.example".to_owned(), 6379),
        };
        let words = caller.to_words();
        assert_eq!(Caller::from_words(&words), Some(caller));
        let [node, envelope] = words;
        let without_address = Envelope::default().to_bytes();
        for wrong in [
            vec![node.clone()],
            vec![node.clone(), without_address],
            vec![node.clone(), envelope[..5].to_vec()],
            vec![b"x".to_vec(), envelope.clone()],
            vec![node.clone(), envelope, node],
        ] {
            assert_eq!(Caller::from_words(&wrong), None, "{wrong:?}");
        }
    }

    /// Nobody knows whether the last change is decided: this node has just been started again.
    #[test]
    fn a_node_names_all_who_belong_to_the_cluster() {
        let first = Members {
            cluster: 7,
            learners: [NodeId(4)].into(),
            ..Members::of([1, 2, 3].map(NodeId).into())
        };
        for (change, votes, voted) in [
            (MembershipChange::PromoteLearner(NodeId(4)), true, false),
            (MembershipChange::RemoveVoter(NodeId(3)), false, false),
        ] {
            let mut storage = MemStorage::new();
            storage.set_current_term(1);
            let entries = [EntryPayload::Members(first.clone()), change.into()];
            let entries = entries.into_iter().zip(1..);
            let entry = |(payload, index): (EntryPayload, u64)| LogEntry {
                term: 1,
                index,
                payload,
            };
            storage.append_entries(&entries.map(entry).collect::<Vec<_>>());
            let none = BTreeSet::new();
            let raft = RaftNode::new(NodeId(1), none, storage, RaftConfig::default());
            let place_of = |NodeId(node)| Some(PeerEndpoint::new("n", 7000 + node as u16));
            let who = Who::new(ID, 7, &raft, None, None, place_of);
            let third = !matches!(change, MembershipChange::RemoveVoter(_));
            for (node, expected) in [
                (1, (true, true)),
                (2, (true, true)),
                (3, (third, true)),
                (4, (votes, voted)),
            ] {
                let member = &who.members[&NodeId(node)];
                assert_eq!((member.votes, member.voted), expected, "{node}: {change:?}");
                assert_eq!(member.place, place_of(NodeId(node)));
            }
            assert_eq!(who.members.len(), 4);
        }
    }

    #[test]
    fn a_node_is_understood_by_whoever_has_asked() {
        let place = PeerEndpoint::new("n5", 5);
        for (cluster, heard_from) in [
            (None, Some((NodeId(4), None))),
            (Some(0), Some((NodeId(5), Some(place)))),
            (Some(u64::MAX), None),
        ] {
            for (is_waiting, count) in [(false, 9), (true, 1), (true, 0)] {
                let who = Who {
                    cluster,
                    is_waiting,
                    is_whole: !is_waiting,
                    members: members(count),
                    heard_from: heard_from.clone(),
                    plan: (count == 1).then_some(u64::MAX - 7),
                    ..who(ID, 5, 3, 9)
                };
                let mut bytes = who.to_bytes();
                for length in 0..bytes.len() {
                    assert_eq!(Who::from_bytes(&bytes[..length]), None, "{length}");
                }
                assert_eq!(Who::from_bytes(&bytes).as_ref(), Some(&who));
                bytes.extend(b"and more");
                assert_eq!(Who::from_bytes(&bytes), Some(who));
            }
        }
        for id in ["", "0123", &"A".repeat(40), &"é".repeat(20)] {
            let who = who(id, 0, 0, 0);
            assert_eq!(Who::from_bytes(&who.to_bytes()), None, "{id}");
        }
        // The term is too far ahead, or the log can't end there.
        for (term, last, index) in [
            (u64::MAX, 3, 9),
            (5, 6, 9),
            (5, 0, 9),
            (5, 3, 0),
            (5, 3, u64::MAX),
        ] {
            let who = who(ID, term, last, index);
            assert_eq!(Who::from_bytes(&who.to_bytes()), None, "{who:?}");
        }
        // Nobody has to look for more nodes than this.
        for (count, is_taken) in [(MOST_MEMBERS, true), (MOST_MEMBERS + 1, false)] {
            let who = Who {
                members: members(count),
                ..who(ID, 5, 3, 9)
            };
            assert_eq!(Who::from_bytes(&who.to_bytes()).is_some(), is_taken);
        }
    }
}

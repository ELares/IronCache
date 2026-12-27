// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node says about itself to somebody who only knows where it is.
//!
//! `CLUSTER MEET` names no more than an address. Before a cluster lets in the node that is there, somebody has to ask it
//! for its id, and whether it is free: if it belongs to another cluster, or is about to begin one, it takes nothing from
//! the leader of this one. And a node that has just been started with nothing in its log asks the others how far they have
//! got ([`crate::roll_call`]). The question goes to the port where the nodes listen for each other. There, both have the same
//! certificates and the same secret, if they have any, and it takes no password.
//!
//! Version 0.1.0 does not know the question, and closes the connection.

use std::collections::BTreeSet;

use ironcache_cluster::is_valid_node_id;
use ironcache_clusterbus::{BusError, ClusterSecurity, PeerConn, PeerEndpoint, Reply};
use ironcache_raft::{LogEnd, NodeId, Reached};
use ironcache_runtime::Runtime;

use crate::codec::is_place;
use crate::entry::{Cursor, put_str, put_u64};
use crate::{Status, fnv, latest_term};

/// The question. It has no other words than this one.
pub(crate) const RAFTWHO: &[u8] = b"RAFTWHO";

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
    /// The nodes whose votes count, if it is whole. If not, those that it would begin a cluster with ([`mark_of`]).
    pub voters: Option<u64>,
}

/// One number for all these nodes. Whoever has the same number means the same nodes.
pub(crate) fn mark_of(nodes: &BTreeSet<NodeId>) -> u64 {
    fnv(nodes.iter().flat_map(|node| node.0.to_be_bytes()))
}

impl Who {
    const HAS_CLUSTER: u8 = 1;
    const IS_WAITING: u8 = 2;
    const HAS_VOTERS: u8 = 4;
    const IS_WHOLE: u8 = 8;

    /// What the node with this id says in this life, with this status.
    pub(crate) fn new(id: &str, life: u64, status: &Status) -> Self {
        Who {
            id: id.to_owned(),
            cluster: status.cluster,
            is_waiting: status.is_waiting,
            life,
            reached: Reached {
                term: status.current_term,
                log: status.log_end,
            },
            is_whole: status.is_whole,
            voters: status.voters,
        }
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
        for number in [self.life, term, log.term, log.index] {
            put_u64(&mut out, number);
        }
        if let Some(voters) = self.voters {
            out[0] |= Self::HAS_VOTERS;
            put_u64(&mut out, voters);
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
        let voters = if flags & Self::HAS_VOTERS == 0 {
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
            voters,
        })
    }
}

/// Asks the node that listens for the others at `place` who it is.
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
) -> Result<Who, BusError<R::Error>>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
{
    let mut node = PeerConn::connect_endpoint_secure(rt, place, security).await?;
    let who = match node.request(rt, &[RAFTWHO]).await? {
        Reply::Bulk(Some(answer)) => Who::from_bytes(&answer),
        Reply::Error(why) => return Err(BusError::Remote(why)),
        _ => None,
    };
    who.ok_or(BusError::Protocol("it does not say who the node is"))
}

#[cfg(test)]
mod tests {
    use super::*;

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
            voters: None,
        }
    }

    #[test]
    fn a_node_is_understood_by_whoever_has_asked() {
        for number in [None, Some(0), Some(u64::MAX)] {
            for (is_waiting, voters) in [(false, number), (true, number), (true, None)] {
                let who = Who {
                    cluster: number,
                    is_waiting,
                    is_whole: !is_waiting,
                    voters,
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
    }
}

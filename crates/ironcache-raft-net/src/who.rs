// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node says about itself to somebody who only knows where it is.
//!
//! `CLUSTER MEET` names no more than an address. Before a cluster lets in the node that is there, somebody has to ask it
//! for its id, and whether it is free: if it belongs to another cluster, or is about to begin one, it takes nothing from
//! the leader of this one. The question goes to the port where the nodes listen for each other. There, both have the same
//! certificates and the same secret, if they have any, and it takes no password.
//!
//! Version 0.1.0 does not know the question, and closes the connection.

use ironcache_cluster::is_valid_node_id;
use ironcache_clusterbus::{BusError, ClusterSecurity, PeerConn, PeerEndpoint, Reply};
use ironcache_runtime::Runtime;

use crate::entry::{Cursor, put_str, put_u64};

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
}

impl Who {
    const HAS_CLUSTER: u8 = 1;
    const IS_WAITING: u8 = 2;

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
        out
    }

    /// `None`: a part is missing, or the id is none. If there is more, a later version has more to say.
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut cur = Cursor::new(bytes);
        let flags = cur.u8()?;
        let id = cur.string().filter(|id| is_valid_node_id(id))?;
        let cluster = if flags & Self::HAS_CLUSTER == 0 {
            None
        } else {
            Some(cur.u64()?)
        };
        Some(Who {
            id,
            cluster,
            is_waiting: flags & Self::IS_WAITING != 0,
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

    #[test]
    fn a_node_is_understood_by_whoever_has_asked() {
        for cluster in [None, Some(0), Some(u64::MAX)] {
            for is_waiting in [false, true] {
                let who = Who {
                    id: "0123456789abcdef0123456789abcdef01234567".to_owned(),
                    cluster,
                    is_waiting,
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
            let who = Who {
                id: id.to_owned(),
                cluster: None,
                is_waiting: true,
            };
            assert_eq!(Who::from_bytes(&who.to_bytes()), None, "{id}");
        }
    }
}

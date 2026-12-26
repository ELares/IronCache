// SPDX-License-Identifier: MIT OR Apache-2.0
//! What goes with a message from one node to another, like the words on an envelope.
//!
//! - **Who it is for.** The sender may have a wrong address: somebody has mixed up two nodes in its configuration, or the
//!   address belongs to another node by now. Whoever gets a message for somebody else does not take it, and says so. Then
//!   the sender looks for the right one at the other addresses that it knows, and its log says what is wrong.
//! - **Where its sender can be reached.** A node that was away for a while does not know the ones that have joined
//!   meanwhile, but it may take its vote for one of them to lead the cluster. And that leader only sends what the node
//!   has missed, the addresses among it, if it gets an answer.
//! - **The time** ([`Times`]).
//!
//! Version 0.1.0 has no envelopes. It says nothing of all this, and does not take messages that do.

use ironcache_clusterbus::PeerEndpoint;
use ironcache_raft::NodeId;

use crate::Times;
use crate::entry::{Cursor, put_node, put_str, put_u16};

/// See the module docs. The sender says what it knows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Envelope {
    /// Who the message is for.
    pub to: Option<NodeId>,
    /// Where its sender can be reached.
    pub address: Option<PeerEndpoint>,
    /// What its sender says about the time.
    pub times: Option<Times>,
}

impl Envelope {
    const HAS_TO: u8 = 1;
    const HAS_ADDRESS: u8 = 2;
    const HAS_TIMES: u8 = 4;

    /// A byte that says what there is, and then all of it.
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let mut out = vec![0];
        if let Some(to) = self.to {
            out[0] |= Self::HAS_TO;
            put_node(&mut out, to);
        }
        if let Some(address) = &self.address {
            out[0] |= Self::HAS_ADDRESS;
            put_str(&mut out, &address.host);
            put_u16(&mut out, address.port);
        }
        if let Some(times) = &self.times {
            out[0] |= Self::HAS_TIMES;
            times.put(&mut out);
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
            let host = cur.string()?;
            envelope.address = Some(PeerEndpoint::new(host, cur.u16()?));
        }
        if flags & Self::HAS_TIMES != 0 {
            envelope.times = Some(Times::get(&mut cur)?);
        }
        Some(envelope)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_envelope_arrives_as_it_was_written() {
        let to = [None, Some(NodeId(0)), Some(NodeId(u64::MAX))];
        let address = [None, Some(PeerEndpoint::new("cache-1.example", 16_379))];
        let mut times = vec![None];
        for (sent, is_well, known) in [
            (None, false, None),
            (Some(1), true, None),
            (Some(u64::MAX), false, Some(0)),
        ] {
            times.push(Some(Times {
                sent,
                is_well,
                known,
            }));
        }
        for to in to {
            for address in &address {
                for times in &times {
                    let (address, times) = (address.clone(), *times);
                    let envelope = Envelope { to, address, times };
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
    }
}

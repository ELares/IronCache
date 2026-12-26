// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who belongs to a cluster.

use std::collections::BTreeSet;

use crate::{MembershipChange, NodeId};

/// The members of a cluster. Nobody is both a voter and a learner.
///
/// All nodes have to go by the same list, or two groups of them could each take themselves for the majority. So the list is
/// in the log, from the first entry on ([`EntryPayload::Members`](crate::EntryPayload::Members)).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Members {
    /// A number that only this cluster has. Its first leader draws it. 0: it is not in the log yet who the members are.
    /// Until then each node goes by its own configuration.
    pub cluster: u64,
    /// The nodes whose votes count, both for electing a leader and for deciding something. None: this node does not know
    /// who the members are.
    pub voters: BTreeSet<NodeId>,
    /// The nodes that get the log, but have no vote yet.
    pub learners: BTreeSet<NodeId>,
}

impl Members {
    /// The members according to a node's own configuration.
    #[must_use]
    pub fn of(voters: BTreeSet<NodeId>) -> Self {
        Members {
            voters,
            ..Members::default()
        }
    }

    /// Whether this node knows who the members are.
    #[must_use]
    pub fn are_known(&self) -> bool {
        !self.voters.is_empty()
    }

    /// The number of the cluster, if the log says who the members are.
    #[must_use]
    pub fn cluster_number(&self) -> Option<u64> {
        (self.cluster != 0).then_some(self.cluster)
    }

    /// Everybody, first the voters.
    pub fn all(&self) -> impl Iterator<Item = NodeId> {
        self.voters.iter().chain(&self.learners).copied()
    }

    /// `change` is in the log.
    pub(crate) fn change(&mut self, change: MembershipChange) {
        // A node that knows nobody else would take itself for the only voter once it has become one.
        if !self.are_known() {
            return;
        }
        match change {
            MembershipChange::AddVoter(node) | MembershipChange::PromoteLearner(node) => {
                self.learners.remove(&node);
                self.voters.insert(node);
            }
            MembershipChange::RemoveVoter(node) => {
                self.voters.remove(&node);
            }
            // A voter stays one. Else fewer votes would be enough all of a sudden, and nobody has decided that.
            MembershipChange::AddLearner(node) if self.voters.contains(&node) => {}
            MembershipChange::AddLearner(node) => {
                self.learners.insert(node);
            }
            MembershipChange::RemoveLearner(node) => {
                self.learners.remove(&node);
            }
        }
    }
}

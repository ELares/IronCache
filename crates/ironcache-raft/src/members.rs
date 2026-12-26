// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who belongs to a cluster.

use std::collections::BTreeSet;

use crate::{MembershipChange, NodeId};

/// The members of a cluster. Nobody is both a voter and a learner.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Members {
    /// The nodes whose votes count, both for electing a leader and for deciding something.
    pub voters: BTreeSet<NodeId>,
    /// The nodes that get the log, but have no vote yet.
    pub learners: BTreeSet<NodeId>,
}

impl Members {
    /// These voters, and nobody else.
    #[must_use]
    pub fn of(voters: BTreeSet<NodeId>) -> Self {
        let learners = BTreeSet::new();
        Members { voters, learners }
    }

    /// Everybody, first the voters.
    pub fn all(&self) -> impl Iterator<Item = NodeId> {
        self.voters.iter().chain(&self.learners).copied()
    }

    /// `change` is in the log.
    pub(crate) fn change(&mut self, change: MembershipChange) {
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

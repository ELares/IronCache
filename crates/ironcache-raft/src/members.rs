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

    /// Whether `node` is one of them.
    #[must_use]
    pub fn has(&self, node: NodeId) -> bool {
        self.voters.contains(&node) || self.learners.contains(&node)
    }

    /// The change that is left to make for somebody who wants `change`, if there is one. Whoever wants a node to come or to
    /// go may not know whether it is here already, and whether it has a vote by now.
    #[must_use]
    pub fn still_to_do(&self, change: MembershipChange) -> Option<MembershipChange> {
        match change {
            MembershipChange::AddLearner(node) => (!self.has(node)).then_some(change),
            MembershipChange::RemoveVoter(node) | MembershipChange::RemoveLearner(node) => {
                if self.voters.contains(&node) {
                    Some(MembershipChange::RemoveVoter(node))
                } else {
                    let is_learner = self.learners.contains(&node);
                    is_learner.then_some(MembershipChange::RemoveLearner(node))
                }
            }
            MembershipChange::AddVoter(node) => (!self.voters.contains(&node)).then_some(change),
            MembershipChange::PromoteLearner(node) => {
                self.learners.contains(&node).then_some(change)
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_that_is_no_longer_needed_is_not_made() {
        let [voter, learner, stranger] = [1, 2, 3].map(NodeId);
        let members = Members {
            cluster: 7,
            voters: [voter].into(),
            learners: [learner].into(),
        };
        let left = |change: fn(NodeId) -> MembershipChange| {
            [voter, learner, stranger].map(|node| members.still_to_do(change(node)))
        };
        let [let_go, not_let_in] = [
            MembershipChange::RemoveVoter(voter),
            MembershipChange::RemoveLearner(learner),
        ]
        .map(Some);
        // It is the same whether somebody thinks that the node has a vote or not.
        assert_eq!(
            left(MembershipChange::RemoveVoter),
            [let_go, not_let_in, None]
        );
        assert_eq!(
            left(MembershipChange::RemoveLearner),
            [let_go, not_let_in, None]
        );
        let new = MembershipChange::AddLearner(stranger);
        assert_eq!(left(MembershipChange::AddLearner), [None, None, Some(new)]);
        let gets_a_vote = MembershipChange::PromoteLearner(learner);
        assert_eq!(
            left(MembershipChange::PromoteLearner),
            [None, Some(gets_a_vote), None]
        );

        // Whatever is left to do has an effect, and then nothing is left.
        for node in [voter, learner, stranger] {
            for change in [
                MembershipChange::AddVoter(node),
                MembershipChange::RemoveVoter(node),
                MembershipChange::AddLearner(node),
                MembershipChange::PromoteLearner(node),
                MembershipChange::RemoveLearner(node),
            ] {
                if let Some(left) = members.still_to_do(change) {
                    let mut changed = members.clone();
                    changed.change(left);
                    assert_ne!(changed, members, "{change:?}");
                    assert_eq!(changed.still_to_do(change), None, "{change:?}");
                }
            }
        }
    }
}

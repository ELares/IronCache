// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a cluster begins again, with one of its nodes.

use ironcache_env::Monotonic;

use crate::{Effects, Members, RaftNode, RaftRng, RaftStorage, SnapshotMeta, StateMachine};

impl<S: RaftStorage, M: StateMachine> RaftNode<S, M> {
    /// The others are gone for good, or so many of them that nobody can win an election any more. This node goes on
    /// with all that it knows, as the only member of a new cluster. Returns whether it does that: not while it hears from
    /// a leader, and not if it has nothing in its log.
    ///
    /// Nobody can tell any more whether the last entries of its log were committed. Somebody may have been told that they
    /// are, so from now on they are. But whatever the others have committed without this node is lost.
    ///
    /// The new cluster has a number of its own. So if one of the others comes back after all, neither of the two takes
    /// anything from the other one.
    pub fn go_on_alone(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) -> bool {
        let last = SnapshotMeta {
            last_included_index: self.storage.last_log_index(),
            last_included_term: self.storage.last_log_term(),
        };
        if last.last_included_index == 0 || self.leader_is_fresh(now) {
            return false;
        }
        self.commit_index = last.last_included_index;
        self.apply_committed();
        self.members = Members {
            cluster: 1 + rng.gen_below(u64::MAX),
            ..Members::of([self.id].into())
        };
        // The members change with this one write. If the node goes down before that, nothing has happened yet. And
        // whoever joins the new cluster gets the snapshot, not the entries in which the old one was still going on.
        let state = self.sm.snapshot();
        self.storage.save_snapshot(last, &self.members, &state);
        self.storage.compact_to(last.last_included_index);
        self.config_baseline = self.members.clone();
        self.start_real_election(now, rng, out);
        true
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a node takes part in a cluster if there was nothing on its disk when it was started, and how a cluster begins again
//! with one of its nodes.

use core::time::Duration;
use std::collections::BTreeSet;

use ironcache_env::Monotonic;

use crate::{Effects, Members, NodeId, RaftNode, RaftRng, RaftStorage, SnapshotMeta, StateMachine};

/// Where a log ends: at its last entry. Of two logs, the one that ends later in this order knows more. A node does not vote
/// for another one that knows less than itself (section 5.4.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogEnd {
    /// The term of the last entry. 0: there is nothing in the log.
    pub term: u64,
    /// Its index.
    pub index: u64,
}

/// How far a node has got.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reached {
    /// The term that it is in.
    pub term: u64,
    /// Where its log ends.
    pub log: LogEnd,
}

impl Reached {
    /// How far the one of the two has got that is further, in each of the two ways.
    #[must_use]
    pub fn max(self, other: Self) -> Self {
        Reached {
            term: self.term.max(other.term),
            log: self.log.max(other.log),
        }
    }
}

/// What a node goes by as long as it may have forgotten something: there was nothing in its log when it was started, and
/// nobody has told it everything yet, not even if it was started once more since then.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Blank {
    /// Whatever it has confirmed before that, somebody still has it in a log that goes on until here. If not, it is lost
    /// anyway.
    least: LogEnd,
    /// Whether this node votes, for those who have all that.
    has_vote: bool,
}

impl<S: RaftStorage, M: StateMachine> RaftNode<S, M> {
    /// Whether this node has everything in its log that it has ever confirmed.
    ///
    /// If there was nothing in it when the node was started, it can't tell: maybe it is new, or maybe it was there before.
    /// Then it has everything once somebody who leads the others has told it all that there is. A snapshot is not enough for
    /// that, because the rest of the log comes only after it.
    #[must_use]
    pub fn is_whole(&self) -> bool {
        self.blank.is_none()
    }

    /// The node is just starting. Its disk says whether something may be missing.
    ///
    /// If it does not even know who the members are, there is nothing in its log. Then it writes down that something may be
    /// missing, before anything else. It may be started again when it has got a part of the log, and nobody could tell by
    /// that part.
    pub(crate) fn note_what_is_there(&mut self) {
        let was_partial = self.storage.is_partial();
        // If there is nothing, but the members were given to this node, it is meant to begin a cluster with them.
        let is_partial =
            !self.members.are_known() || (was_partial && self.log_end() != LogEnd::default());
        if is_partial != was_partial {
            self.storage.set_partial(is_partial);
        }
        self.blank = is_partial.then(Blank::default);
    }

    /// From now on there is nothing missing any more.
    pub(crate) fn becomes_whole(&mut self) {
        if self.blank.take().is_some() {
            self.storage.set_partial(false);
        }
    }

    /// A leader has sent all that it has from some place on, and it goes well with what was here before that.
    pub(crate) fn note_everything(&mut self) {
        let end = self.log_end();
        if self.blank.is_some_and(|blank| end >= blank.least) {
            self.becomes_whole();
        }
    }

    /// Whether this node votes for somebody whose log ends there. (Section 5.4.1: that one has to know as much as this node,
    /// at least.) If this node may have forgotten something, the other one needs that, too, and if nobody knows how much that
    /// is, there is no vote at all.
    ///
    /// For itself it only votes by the same rule.
    pub(crate) fn may_vote_for(&self, end: LogEnd) -> bool {
        let Blank { least, has_vote } = self.blank.unwrap_or(Blank {
            has_vote: true,
            ..Blank::default()
        });
        // A node that does not know who the members are has no say yet.
        has_vote && self.members.are_known() && end >= self.log_end().max(least)
    }

    /// How far this node has got.
    #[must_use]
    pub fn reached(&self) -> Reached {
        Reached {
            term: self.storage.current_term(),
            log: self.log_end(),
        }
    }

    pub(crate) fn log_end(&self) -> LogEnd {
        LogEnd {
            term: self.storage.last_log_term(),
            index: self.storage.last_log_index(),
        }
    }

    /// One of the others has got so far.
    ///
    /// If this node may have forgotten something, it has to hear that before it listens to a leader. It may have voted in
    /// the term that the other one is in. Then it must not confirm anything any more for the leader of an older one, who may
    /// not have noticed yet that there is another.
    pub fn hears_of(&mut self, other: Reached, rng: &mut dyn RaftRng, out: &mut Effects) {
        self.observe_term(other.term, rng, out);
        if let Some(blank) = self.blank.as_mut().filter(|blank| !blank.has_vote) {
            blank.least = blank.least.max(other.log);
        }
    }

    /// If nobody leads the cluster, somebody wants to do that after this time, at the latest.
    #[must_use]
    pub fn longest_election_timeout(&self) -> Duration {
        self.config.election_timeout_base + self.config.election_timeout_jitter
    }

    /// This node may have forgotten something, but it has heard from all the others how far they have got. If it does not know
    /// yet who the members are, it is one of these `voters` from now on. Returns whether anything changes.
    ///
    /// If it was there before and has lost its disk, it may have voted and confirmed entries, and that still counts. But
    /// whoever has got its vote is in that term, and whoever has sent it an entry has that one, too. So it does not vote in
    /// a term that one of the others has reached already, and never for somebody who knows less than the one of them who
    /// knows the most. As long as it knows less itself, it does not want to lead the others either.
    ///
    /// If the one who knows the most is gone, too, all the others have to be asked again.
    pub fn begin_with(
        &mut self,
        voters: BTreeSet<NodeId>,
        others: Reached,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) -> bool {
        let is_useful = |blank: Blank| !blank.has_vote || others.log < blank.least;
        if !self.blank.is_some_and(is_useful) {
            return false;
        }
        self.observe_term(others.term, rng, out);
        // In term 0 nobody has voted yet.
        if self.storage.current_term() != 0 && self.storage.voted_for().is_none() {
            self.storage.set_voted_for(Some(self.id));
        }
        if !self.members.are_known() {
            self.members = Members::of(voters);
            self.config_baseline = self.members.clone();
        }
        self.blank = Some(Blank {
            least: others.log,
            has_vote: true,
        });
        // If the others have nothing, nobody knows any more than this node.
        if others.log == LogEnd::default() {
            self.becomes_whole();
        }
        true
    }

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
        self.apply_committed(now);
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What somebody proposes, and what has become of it.
//!
//! Only the leader can add something to the log. But nobody has to know which node that is: every other one passes a
//! proposal on to it, and the answer back. That goes for the commands that change the cluster ([`ConfigCmd`]), and for the
//! changes of its members ([`MembershipChange`]).
//!
//! The leader says that something is done when a majority has it in its log, and not before: an entry that nobody else has
//! can still be lost. Until then the proposal waits in a list, under the index of its entry.
//!
//! Nobody waits for ever. If nothing is heard of the leader in time, or if it loses its place, the outcome is
//! [`ProposeOutcome::NotLeader`]. The entry can be committed later nevertheless, and then somebody may have proposed the
//! same thing again. So whatever is proposed here must do no harm if it happens twice.
//!
//! If the leader has lost its place before that, so that there is no entry, this is certain: the outcome is
//! [`ProposeOutcome::TooEarly`]. Whoever proposes the same thing again in a moment reaches the next leader.

use core::time::Duration;
use std::collections::btree_map::Entry;

use ironcache_env::{Env, Monotonic};
use ironcache_raft::{
    ConfigCmd, Effects, EntryPayload, MembershipChange, NodeId, ProposeOutcome, RaftMsg, RaftRng,
    RaftStorage, StateMachine,
};
use ironcache_runtime::Runtime;
use tokio::sync::oneshot;

use crate::contact::SOON;
use crate::{Event, RaftClusterBusNode, node_id_from_announce};

/// So long a node waits for the answer to a proposal that it has passed on. A leader that is well needs a few
/// milliseconds.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

/// So long the leader waits until a majority has the entry of a proposal. A leader that hears nothing from a majority any
/// more steps down, and that ends it, too. This is for one that hears from them, and does not get any further all the same.
const PROPOSE_COMMIT_TIMEOUT: Duration = Duration::from_secs(5);

/// By then, whoever proposes something has heard what has come of it. Otherwise this node stands still, because its disk is
/// full ([`FileStorage`](crate::FileStorage)), and nobody waits for that.
pub(crate) const LONGEST: Duration = PROPOSE_COMMIT_TIMEOUT.saturating_add(Duration::from_secs(1));

/// A proposal of which this node, the leader, has an entry in its log. It is not certain yet whether that counts.
pub(crate) struct Pending {
    /// The term of the entry.
    term: u64,
    asker: Asker,
}

/// Who hears what has become of a proposal.
pub(crate) enum Asker {
    /// Somebody on this node.
    Here(oneshot::Sender<ProposeOutcome>),
    /// Somebody on another node, which has given it this number and passed it on.
    There { node: NodeId, corr: u64 },
}

impl Asker {
    fn hears(self, outcome: ProposeOutcome, effects: &mut Effects) {
        match self {
            // It does not matter if nobody listens any more.
            Asker::Here(ack) => drop(ack.send(outcome)),
            Asker::There { node, corr } => {
                let answer = RaftMsg::ForwardProposeResult { corr, outcome };
                effects.sends.push((node, answer));
            }
        }
    }
}

/// The change of the members that this is about, if it is about one.
fn change_of_members(payload: &EntryPayload) -> Option<MembershipChange> {
    match payload {
        EntryPayload::ConfigChange(change) => Some(*change),
        // `CLUSTER FORGET` takes a node out of the table first, and then its vote away.
        EntryPayload::Config(ConfigCmd::RemoveNode { id }) => {
            Some(MembershipChange::RemoveVoter(node_id_from_announce(id)))
        }
        _ => None,
    }
}

impl<R, S, M> RaftClusterBusNode<R, S, M>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
    S: RaftStorage,
    M: StateMachine,
{
    /// Somebody on this node proposes `payload`.
    pub(crate) fn on_propose(
        &mut self,
        payload: EntryPayload,
        ack: oneshot::Sender<ProposeOutcome>,
        now: Monotonic,
        effects: &mut Effects,
    ) {
        // This node has stood still for so long that nobody waits for it any more ([`LONGEST`]).
        if ack.is_closed() {
            return;
        }
        if self.raft.is_leader() {
            self.propose(payload, Asker::Here(ack), now, effects);
            return;
        }
        let leader = self.raft.leader_id();
        let Some(leader) = leader.filter(|&leader| self.can_reach(leader)) else {
            let _ = ack.send(ProposeOutcome::TooEarly(SOON));
            return;
        };
        let corr = self.next_corr;
        self.next_corr = corr.wrapping_add(1);
        self.passed_on.insert(corr, ack);
        self.later(FORWARD_TIMEOUT, Event::ForwardTimeout { corr });
        let msg = RaftMsg::ForwardPropose { corr, payload };
        effects.sends.push((leader, msg));
    }

    /// This is what has become of a proposal that was passed on.
    pub(crate) fn on_forward_result(&mut self, corr: u64, outcome: ProposeOutcome) {
        // If there is none with this number any more, the answer has come too late, or twice.
        if let Some(ack) = self.passed_on.remove(&corr) {
            let _ = ack.send(outcome);
        }
    }

    /// `asker` proposes `payload` to the leader. If that is another node by now, this one says so, and does not pass it on
    /// a second time: when `asker` tries again, it knows better.
    pub(crate) fn propose(
        &mut self,
        payload: EntryPayload,
        asker: Asker,
        now: Monotonic,
        effects: &mut Effects,
    ) {
        match self.append(payload, now, effects) {
            Ok(index) => {
                let term = self.raft.current_term();
                self.pending.insert(index, Pending { term, asker });
                let timeout = Event::ProposeCommitTimeout { index, term };
                self.later(PROPOSE_COMMIT_TIMEOUT, timeout);
            }
            Err(outcome) => asker.hears(outcome, effects),
        }
    }

    /// Adds `payload` to the log, if this node is the leader and nothing speaks against it, and returns the index of the
    /// entry. `Err`: there is no new entry, and this is the answer.
    fn append(
        &mut self,
        payload: EntryPayload,
        now: Monotonic,
        effects: &mut Effects,
    ) -> Result<u64, ProposeOutcome> {
        let raft = &self.raft;
        if !raft.is_leader() {
            return Err(ProposeOutcome::TooEarly(SOON));
        }
        if let Some(wait) = self.is_too_early(&payload, now) {
            return Err(ProposeOutcome::TooEarly(wait));
        }
        let payload = if let EntryPayload::ConfigChange(change) = payload {
            // The members change one at a time, and only a leader that knows the last change can make the next one.
            if raft.has_membership_change_in_flight() || !raft.knows_what_is_committed() {
                return Err(ProposeOutcome::TooEarly(SOON));
            }
            let Some(change) = raft.members().still_to_do(change) else {
                return Err(ProposeOutcome::Committed(raft.commit_index()));
            };
            EntryPayload::ConfigChange(change)
        } else {
            payload
        };
        if change_of_members(&payload).is_some_and(|change| !raft.can_decide_after(change, now)) {
            return Err(if self.heard.leads_since_just_now(now) {
                ProposeOutcome::TooEarly(SOON)
            } else {
                ProposeOutcome::TooFew
            });
        }
        let rng: &mut dyn RaftRng = self.env.rng();
        let index = self.raft.propose(payload, now, rng, effects);
        index.ok_or(ProposeOutcome::TooEarly(SOON))
    }

    /// Whoever waits for a proposal is told what has become of it, as soon as that is certain. This has to be asked after
    /// every step.
    pub(crate) fn settle(&mut self, effects: &mut Effects) {
        let raft = &self.raft;
        for (index, Pending { term, asker }) in std::mem::take(&mut self.pending) {
            // In its own term, nobody but this node writes to its log. Later, another leader may have put something else in
            // the place of the entry. If the entry is gone because the log has been compacted since, nobody can say that.
            let is_there = term == raft.current_term() || raft.storage().term_at(index) == term;
            if is_there && index <= raft.commit_index() {
                asker.hears(ProposeOutcome::Committed(index), effects);
            } else if is_there && raft.is_leader() {
                self.pending.insert(index, Pending { term, asker });
            } else {
                asker.hears(ProposeOutcome::NotLeader, effects);
            }
        }
    }

    /// The proposal with this entry has waited long enough.
    pub(crate) fn on_propose_commit_timeout(
        &mut self,
        index: u64,
        term: u64,
        effects: &mut Effects,
    ) {
        if let Entry::Occupied(pending) = self.pending.entry(index) {
            // Another one may wait in the same place by now.
            if pending.get().term == term {
                let asker = pending.remove().asker;
                asker.hears(ProposeOutcome::NotLeader, effects);
            }
        }
    }

    /// Every now and then: a node that has joined gets a vote once it has everything that the leader has. But not if it does
    /// not answer any more: then its vote would only be missing. There is only one change of the members at a time, so the
    /// next one has to wait for the next time.
    pub(crate) fn on_membership_tick(&mut self, now: Monotonic, effects: &mut Effects) {
        let raft = &self.raft;
        let is_ready = |node| raft.learner_caught_up(node) && raft.is_in_contact(node, now);
        let mut learners = raft.learners().iter().copied();
        if let Some(node) = learners.find(|&node| is_ready(node)) {
            let change = MembershipChange::PromoteLearner(node);
            // Nobody waits for it. If it does not work now, it will the next time.
            let _ = self.append(change.into(), now, effects);
        }
    }

    /// This node gets `event` after `time`.
    pub(crate) fn later(&self, time: Duration, event: Event) {
        let (rt, inbox) = (self.rt.clone(), self.inbox_tx.clone());
        self.rt.spawn_on_shard(async move {
            rt.timer(time).await;
            // If the node has stopped by then, nobody misses it.
            let _ = inbox.send(event);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contact::HEARS_FROM_ALL;
    use crate::{Envelope, RecordingSm};
    use ironcache_clusterbus::PeerEndpoint;
    use ironcache_env::SystemEnv;
    use ironcache_raft::{ELECTION_TIMEOUT, LogEntry, MemStorage, RaftConfig, RaftNode};
    use ironcache_runtime::TokioRuntime;
    use tokio::sync::oneshot::error::TryRecvError;

    type Node = RaftClusterBusNode<TokioRuntime, MemStorage, RecordingSm>;

    /// This node, another voter, and one that is let in.
    const ME: NodeId = NodeId(1);
    const OTHER: NodeId = NodeId(2);
    const NEW: NodeId = NodeId(3);

    const NOT_LEADER: ProposeOutcome = ProposeOutcome::NotLeader;
    const TOO_EARLY: ProposeOutcome = ProposeOutcome::TooEarly(SOON);
    const SOMETHING: EntryPayload = EntryPayload::Noop;

    /// The nodes start tasks for the time limits. In most of these tests, they never get to run.
    fn on_a_local_set(test: impl AsyncFnOnce()) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&runtime, test());
    }

    /// However slow the machine is, the others are not silent for that long in a test.
    const SILENT: Duration = Duration::from_secs(600);

    /// This node, in a cluster with so many voters. It compacts its log after so many entries.
    fn node(voters: u64, snapshot_threshold: u64) -> Node {
        let config = RaftConfig {
            snapshot_threshold,
            election_timeout_base: SILENT,
            ..RaftConfig::default()
        };
        let voters = (1..=voters).map(NodeId).collect();
        let log = MemStorage::new();
        let raft = RaftNode::with_state_machine(ME, voters, log, config, RecordingSm::new());
        let peers = [(OTHER, PeerEndpoint::new("other", 17_002))].into();
        RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), peers).0
    }

    /// The same, and it leads the others. They have confirmed nothing yet.
    fn leader(voters: u64, snapshot_threshold: u64) -> Node {
        leader_since(voters, snapshot_threshold).0
    }

    /// The same, and since when it leads them.
    fn leader_since(voters: u64, snapshot_threshold: u64) -> (Node, Monotonic) {
        let mut node = node(voters, snapshot_threshold);
        let now = node.contact.now();
        let mut give = |event| {
            let effects = node.take(event, now).expect("the node ignores it");
            (effects.sends, node.raft.is_leader())
        };
        let (token, generation) = (ELECTION_TIMEOUT, 0);
        let (mut sends, mut is_leader) = give(Event::Timer { token, generation });
        while !is_leader {
            let vote_granted = true;
            let answer = match sends.pop() {
                Some((_, RaftMsg::PreVote { term, .. })) => {
                    RaftMsg::PreVoteResp { term, vote_granted }
                }
                Some((_, RaftMsg::RequestVote { term, .. })) => {
                    RaftMsg::RequestVoteResp { term, vote_granted }
                }
                other => panic!("{other:?}"),
            };
            (sends, is_leader) = give(says(OTHER, answer));
        }
        (node, now)
    }

    /// Returns what the node sends.
    fn give(node: &mut Node, event: Event) -> Vec<(NodeId, RaftMsg)> {
        let effects = node.take(event, node.contact.now());
        effects.expect("the node ignores it").sends
    }

    fn hears(node: &mut Node, from: NodeId, msg: RaftMsg) -> Vec<(NodeId, RaftMsg)> {
        give(node, says(from, msg))
    }

    /// This comes from the node `from`.
    fn says(from: NodeId, msg: RaftMsg) -> Event {
        let envelope = Envelope::default();
        Event::Inbound {
            from,
            msg,
            envelope,
        }
    }

    /// The other node leads this one.
    fn heartbeat() -> RaftMsg {
        RaftMsg::AppendEntries {
            term: 1,
            leader: OTHER,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            leader_commit: 0,
        }
    }

    /// `from` has everything up to this entry. Returns what becomes of the proposals of other nodes.
    fn confirms(node: &mut Node, from: NodeId, match_index: u64) -> Vec<(u64, ProposeOutcome)> {
        let msg = RaftMsg::AppendEntriesResp {
            term: node.raft.current_term(),
            success: true,
            match_index,
        };
        answers(hears(node, from, msg))
    }

    /// Somebody on this node proposes it.
    fn asks_here(
        node: &mut Node,
        what: impl Into<EntryPayload>,
    ) -> oneshot::Receiver<ProposeOutcome> {
        let (ack, outcome) = oneshot::channel();
        let payload = what.into();
        give(node, Event::Propose { payload, ack });
        outcome
    }

    /// The other node passes this proposal on, and gives it this number.
    fn asks_there(
        node: &mut Node,
        corr: u64,
        what: impl Into<EntryPayload>,
    ) -> Vec<(u64, ProposeOutcome)> {
        let payload = what.into();
        answers(hears(
            node,
            OTHER,
            RaftMsg::ForwardPropose { corr, payload },
        ))
    }

    /// Those that the other node gets to its proposals.
    fn answers(sends: Vec<(NodeId, RaftMsg)>) -> Vec<(u64, ProposeOutcome)> {
        let answer = |(to, msg)| match msg {
            RaftMsg::ForwardProposeResult { corr, outcome } => {
                assert_eq!(to, OTHER);
                Some((corr, outcome))
            }
            _ => None,
        };
        sends.into_iter().filter_map(answer).collect()
    }

    fn last(node: &Node) -> u64 {
        node.raft.storage().last_log_index()
    }

    #[test]
    fn a_proposal_that_nobody_waits_for_any_more_is_not_made() {
        on_a_local_set(async || {
            let mut follower = node(2, 1000);
            hears(&mut follower, OTHER, heartbeat());
            for mut node in [leader(1, 1000), follower] {
                let before = last(&node);
                let (ack, outcome) = oneshot::channel();
                drop(outcome);
                let payload = SOMETHING;
                assert!(give(&mut node, Event::Propose { payload, ack }).is_empty());
                assert_eq!((last(&node), node.passed_on.len()), (before, 0));
            }
        });
    }

    #[test]
    fn a_proposal_is_answered_once_a_majority_has_it() {
        on_a_local_set(async || {
            // Alone, a node is the majority.
            let mut node = leader(1, 1000);
            let mut here = asks_here(&mut node, SOMETHING);
            assert_eq!(here.try_recv(), Ok(ProposeOutcome::Committed(last(&node))));
            let there = asks_there(&mut node, 7, SOMETHING);
            assert_eq!(there, [(7, ProposeOutcome::Committed(last(&node)))]);

            // The answer is the same if the log is compacted in the same moment.
            for snapshot_threshold in [1000, 1] {
                let mut node = leader(2, snapshot_threshold);
                let first = last(&node) + 1;
                let mut here = [(); 2].map(|()| asks_here(&mut node, SOMETHING));
                for corr in [7, 8] {
                    assert_eq!(asks_there(&mut node, corr, SOMETHING), []);
                }
                assert_eq!(last(&node), first + 3);
                for here in &mut here {
                    assert_eq!(here.try_recv(), Err(TryRecvError::Empty));
                }

                let there = confirms(&mut node, OTHER, first + 2);
                assert_eq!(there, [(7, ProposeOutcome::Committed(first + 2))]);
                let is_compacted = node.raft.storage().log_start_index() > first + 1;
                assert_eq!(is_compacted, snapshot_threshold == 1);
                for (index, here) in (first..).zip(&mut here) {
                    assert_eq!(here.try_recv(), Ok(ProposeOutcome::Committed(index)));
                }
                let there = confirms(&mut node, OTHER, first + 3);
                assert_eq!(there, [(8, ProposeOutcome::Committed(first + 3))]);
                assert!(node.pending.is_empty());
            }
        });
    }

    /// At this moment `from` answers that it has everything up to this entry. If that is 0, it lacks something.
    fn answers_at(node: &mut Node, from: NodeId, match_index: u64, now: Monotonic) {
        let msg = RaftMsg::AppendEntriesResp {
            term: node.raft.current_term(),
            success: match_index > 0,
            match_index,
        };
        node.take(says(from, msg), now)
            .expect("the node ignores it");
    }

    /// Two nodes have joined, and the first one is gone again.
    #[test]
    fn a_new_node_gets_a_vote_when_it_has_everything_and_answers() {
        on_a_local_set(async || {
            const NEXT: NodeId = NodeId(4);
            for voters in [1, 2] {
                let mut node = leader(voters, 1000);
                for new in [NEW, NEXT] {
                    // As long as there is something that the other voter may not have, no node can join.
                    let index = last(&node);
                    confirms(&mut node, OTHER, index);
                    asks_here(&mut node, MembershipChange::AddLearner(new));
                }
                let (everything, now) = (last(&node), node.contact.now());
                let later = now.saturating_add(SILENT);
                answers_at(&mut node, NEW, everything, now);
                answers_at(&mut node, OTHER, everything, later);
                answers_at(&mut node, NEXT, 0, later);
                assert!(node.raft.learner_caught_up(NEW));
                node.take(Event::MembershipTick, later);
                assert_eq!(node.raft.members().learners, [NEW, NEXT].into());

                answers_at(&mut node, NEXT, everything, later);
                node.take(Event::MembershipTick, later);
                let members = node.raft.members();
                assert!(members.voters.contains(&NEXT), "{members:?}");
                assert_eq!(members.learners, [NEW].into());
            }
        });
    }

    #[test]
    fn it_makes_no_difference_which_node_somebody_asks() {
        on_a_local_set(async || {
            let mut node = node(2, 1000);
            // Nobody leads them. So nothing is proposed, but it can be as soon as somebody does.
            assert_eq!(asks_here(&mut node, SOMETHING).try_recv(), Ok(TOO_EARLY));
            hears(&mut node, OTHER, heartbeat());

            let commands: [EntryPayload; 3] = [
                ConfigCmd::SetConfigEpoch(1).into(),
                MembershipChange::AddLearner(NEW).into(),
                SOMETHING,
            ];
            let mut asked = Vec::new();
            for command in commands {
                let (ack, outcome) = oneshot::channel();
                let payload = command.clone();
                let sends = give(&mut node, Event::Propose { payload, ack });
                let [(OTHER, RaftMsg::ForwardPropose { corr, payload })] = &sends[..] else {
                    panic!("{sends:?}");
                };
                assert_eq!(*payload, command);
                asked.push((*corr, outcome));
            }

            // Each answer is for one of them, whatever their order is.
            let outcomes = [
                ProposeOutcome::Committed(5),
                ProposeOutcome::TooFew,
                NOT_LEADER,
            ];
            for ((corr, _), outcome) in asked.iter().zip(outcomes).take(2).rev() {
                for _ in 0..2 {
                    let answer = RaftMsg::ForwardProposeResult {
                        corr: *corr,
                        outcome,
                    };
                    assert_eq!(hears(&mut node, OTHER, answer), []);
                }
            }
            // There is none for the last one.
            assert_eq!(asked[2].1.try_recv(), Err(TryRecvError::Empty));
            let corr = asked[2].0;
            give(&mut node, Event::ForwardTimeout { corr });
            for ((_, outcome), expected) in asked.iter_mut().zip(outcomes) {
                assert_eq!(outcome.try_recv(), Ok(expected));
            }

            // Nothing is passed on twice. The other one should ask again, and it knows then who leads them.
            assert_eq!(asks_there(&mut node, 7, SOMETHING), [(7, TOO_EARLY)]);
        });
    }

    #[test]
    fn a_leader_that_loses_its_place_leaves_nobody_waiting() {
        on_a_local_set(async || {
            let mut node = leader(2, 1000);
            let term = node.raft.current_term();
            let first = last(&node) + 1;
            let mut here = [(); 3].map(|()| asks_here(&mut node, SOMETHING));
            assert_eq!(asks_there(&mut node, 7, SOMETHING), []);

            // Before it was elected, the other one has got the first of them. It has something else in the place of the
            // second one, and all this is committed.
            let its_own = LogEntry {
                term: term + 1,
                index: first + 1,
                payload: SOMETHING,
            };
            let msg = RaftMsg::AppendEntries {
                term: term + 1,
                leader: OTHER,
                prev_log_index: first,
                prev_log_term: term,
                entries: vec![its_own],
                leader_commit: first + 1,
            };
            assert_eq!(answers(hears(&mut node, OTHER, msg)), [(7, NOT_LEADER)]);
            let expected = [ProposeOutcome::Committed(first), NOT_LEADER, NOT_LEADER];
            for (here, expected) in here.iter_mut().zip(expected) {
                assert_eq!(here.try_recv(), Ok(expected));
            }
            assert!(node.pending.is_empty());

            // Another one was elected, and has not said anything yet.
            let mut node = leader(2, 1000);
            let mut here = asks_here(&mut node, SOMETHING);
            let msg = RaftMsg::AppendEntriesResp {
                term: node.raft.current_term() + 1,
                success: false,
                match_index: 0,
            };
            hears(&mut node, OTHER, msg);
            assert_eq!(here.try_recv(), Ok(NOT_LEADER));

            // This one leaves the cluster, because the other one has asked for it.
            let mut node = leader(2, 1000);
            let at = last(&node);
            confirms(&mut node, OTHER, at);
            let goes = MembershipChange::RemoveVoter(ME);
            assert_eq!(asks_there(&mut node, 7, goes), []);
            let there = confirms(&mut node, OTHER, at + 1);
            assert_eq!(there, [(7, ProposeOutcome::Committed(at + 1))]);
            assert!(!node.raft.is_leader());
        });
    }

    #[test]
    fn nobody_waits_for_ever_for_the_others() {
        on_a_local_set(async || {
            let mut node = leader(2, 1000);
            let term = node.raft.current_term();
            let mut here = asks_here(&mut node, SOMETHING);
            let index = last(&node);
            assert_eq!(asks_there(&mut node, 7, SOMETHING), []);

            // That one was about an older entry in the same place.
            let of = |index, term| Event::ProposeCommitTimeout { index, term };
            assert_eq!(answers(give(&mut node, of(index, term - 1))), []);
            assert_eq!(here.try_recv(), Err(TryRecvError::Empty));
            assert_eq!(answers(give(&mut node, of(index, term))), []);
            assert_eq!(here.try_recv(), Ok(NOT_LEADER));
            let there = answers(give(&mut node, of(index + 1, term)));
            assert_eq!(there, [(7, NOT_LEADER)]);
            assert!(node.pending.is_empty());
        });
    }

    /// The time that passes here is real.
    #[test]
    fn the_time_for_an_answer_is_limited() {
        on_a_local_set(async || {
            let mut follower = node(2, 1000);
            hears(&mut follower, OTHER, heartbeat());
            let mut leader = leader(2, 1000);
            for node in [&mut follower, &mut leader] {
                let mut here = asks_here(node, SOMETHING);
                let event = node.inbox_rx.as_mut().unwrap().recv().await.unwrap();
                assert_eq!(here.try_recv(), Err(TryRecvError::Empty));
                give(node, event);
                assert_eq!(here.try_recv(), Ok(NOT_LEADER));
            }
        });
    }

    #[test]
    fn the_leader_changes_the_members_whoever_asks_for_it() {
        on_a_local_set(async || {
            let mut node = leader(2, 1000);
            let committed = |node: &Node| ProposeOutcome::Committed(node.raft.commit_index());
            let members = |node: &Node| node.raft.members().clone();

            // The leader before it may have begun another change.
            let comes = MembershipChange::AddLearner(NEW);
            assert_eq!(asks_there(&mut node, 1, comes), [(1, TOO_EARLY)]);
            let at = last(&node);
            confirms(&mut node, OTHER, at);

            // The others only hear that it is so when that is certain, and before that there is no other change.
            assert_eq!(asks_there(&mut node, 2, comes), []);
            node.publish_config();
            assert_eq!(node.config_tx.borrow().learners, [NEW].into());
            assert!(!node.config_tx.borrow().is_decided);
            for change in [comes, MembershipChange::RemoveVoter(OTHER)] {
                assert_eq!(asks_here(&mut node, change).try_recv(), Ok(TOO_EARLY));
            }
            let at = last(&node);
            assert_eq!(
                confirms(&mut node, OTHER, at),
                [(2, ProposeOutcome::Committed(at))]
            );
            node.publish_config();
            assert!(node.config_tx.borrow().is_decided);

            // Nothing happens to those that belong to the cluster already.
            for (corr, node_there) in [(3, NEW), (4, OTHER), (5, ME)] {
                let before = members(&node);
                let comes = MembershipChange::AddLearner(node_there);
                let there = asks_there(&mut node, corr, comes);
                assert_eq!(there, [(corr, committed(&node))]);
                assert_eq!((members(&node), last(&node)), (before, at));
            }

            // It has everything, so it gets a vote. Whoever wants it to go may not know that yet.
            confirms(&mut node, NEW, at);
            give(&mut node, Event::MembershipTick);
            assert_eq!(node.raft.voters(), &[ME, OTHER, NEW].into());
            for (corr, goes) in [(6, NEW), (7, OTHER)] {
                let at = last(&node);
                confirms(&mut node, OTHER, at);
                let goes = MembershipChange::RemoveLearner(goes);
                let at_once = asks_there(&mut node, corr, goes);
                let at = last(&node);
                let later = confirms(&mut node, OTHER, at);
                let there = [at_once, later].concat();
                assert_eq!(there, [(corr, ProposeOutcome::Committed(at))]);
            }
            assert_eq!(node.raft.voters(), &[ME].into());
            let there = asks_there(&mut node, 8, MembershipChange::RemoveVoter(NEW));
            assert_eq!(there, [(8, committed(&node))]);

            // The last one can't go.
            let late = node.contact.now().saturating_add(HEARS_FROM_ALL);
            assert_has_to_stay(&mut node, ME, late, ProposeOutcome::TooFew);
        });
    }

    /// Nobody can take away the vote of `who`, and it does not even leave the table. This is the answer at the moment `now`.
    fn assert_has_to_stay(node: &mut Node, who: NodeId, now: Monotonic, answer: ProposeOutcome) {
        let at = last(node);
        let id = format!("{:016x}{:024}", who.0, 0);
        let leaves_the_table = ConfigCmd::RemoveNode { id };
        let loses_its_vote = MembershipChange::RemoveVoter(who);
        for payload in [leaves_the_table.into(), loses_its_vote.into()] {
            let asks = says(OTHER, RaftMsg::ForwardPropose { corr: 1, payload });
            let effects = node.take(asks, now).expect("the node ignores it");
            assert_eq!(answers(effects.sends), [(1, answer)]);
        }
        assert_eq!(last(node), at);
    }

    #[test]
    fn a_node_can_not_go_if_too_many_of_the_others_are_down() {
        on_a_local_set(async || {
            // The third one does not answer.
            let (mut node, elected) = leader_since(3, 1000);
            let at = last(&node);
            confirms(&mut node, OTHER, at);
            // At first, it may just not have had the time for that.
            let late = elected.saturating_add(HEARS_FROM_ALL);
            let early = late.checked_sub(Duration::from_nanos(1)).unwrap();
            for needed in [ME, OTHER] {
                for now in [elected, early] {
                    assert_has_to_stay(&mut node, needed, now, TOO_EARLY);
                }
                assert_has_to_stay(&mut node, needed, late, ProposeOutcome::TooFew);
            }

            // That one can go, and after that, nobody needs the other one any more.
            asks_there(&mut node, 3, MembershipChange::RemoveVoter(NEW));
            confirms(&mut node, OTHER, at + 1);
            asks_there(&mut node, 4, MembershipChange::RemoveVoter(OTHER));
            assert_eq!(node.raft.voters(), &[ME].into());
        });
    }

    #[test]
    fn a_node_gets_its_vote_once_it_has_everything() {
        on_a_local_set(async || {
            let mut node = leader(1, 1000);
            for new in [OTHER, NEW] {
                let comes = MembershipChange::AddLearner(new);
                let committed = ProposeOutcome::Committed(last(&node) + 1);
                assert_eq!(asks_here(&mut node, comes).try_recv(), Ok(committed));
            }
            // Nobody has heard anything of the two so far.
            give(&mut node, Event::MembershipTick);
            assert_eq!(node.raft.voters(), &[ME].into());

            let at = last(&node);
            for new in [OTHER, NEW] {
                confirms(&mut node, new, at);
            }
            // One after the other: the first of them has to agree to the vote of the second one.
            for _ in 0..2 {
                give(&mut node, Event::MembershipTick);
                assert_eq!(node.raft.voters(), &[ME, OTHER].into());
            }
            confirms(&mut node, OTHER, at + 1);
            give(&mut node, Event::MembershipTick);
            assert_eq!(node.raft.voters(), &[ME, OTHER, NEW].into());
            assert!(node.raft.learners().is_empty());

            // This one had everything, but it is gone. If it had a vote, nothing could be decided any more.
            let mut node = leader(1, 1000);
            asks_here(&mut node, MembershipChange::AddLearner(NEW));
            let at = last(&node);
            confirms(&mut node, NEW, at);
            let later = node.contact.now().saturating_add(SILENT);
            node.take(Event::MembershipTick, later);
            assert_eq!(node.raft.voters(), &[ME].into());
        });
    }
}

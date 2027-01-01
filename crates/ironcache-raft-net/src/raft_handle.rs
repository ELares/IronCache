// SPDX-License-Identifier: MIT OR Apache-2.0
//! [`RaftHandle`]: what the rest of the server knows of the control plane, and how it changes something there.
//!
//! The engine belongs to one single task, and nobody else can touch it. The others leave it a message, or look at what it has
//! made public ([`NodeHandle`]). A [`RaftHandle`] can be cloned and used from every thread. It adds what the commands of a
//! cluster need on top of that: they wait for a leader, for the end of a change, or until this node has applied it.

use core::pin::pin;
use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;

use ironcache_cluster::SlotMap;
use ironcache_raft::{EntryPayload, LogEntry, NodeId, ProposeOutcome, StateMachine as _};
use tokio::sync::{mpsc, oneshot, watch};

use crate::contact::HEARS_FROM_ALL;
use crate::{
    Address, ClusterConfig, ConfigSm, Event, NodeHandle, Outcome, Outcomes, Presence, Status, View,
    WhyNot, node_id_from_announce,
};

/// So long whoever needs a leader waits for one if there is none. An election takes one to two seconds, and now and
/// then nobody wins the first one.
const ELECTION: Duration = Duration::from_secs(3);

/// So long the same thing is proposed again and again. The leader for it may be there as late as that, and then it does not
/// know yet who else is. Many clients only wait for 5 seconds.
const PATIENCE: Duration = ELECTION.saturating_add(HEARS_FROM_ALL);

/// A clonable, `Send` handle the serve path holds to propose cluster-config changes through
/// Raft. Wraps the lower-level [`NodeHandle`]; see the module docs.
#[derive(Clone)]
pub struct RaftHandle {
    inner: NodeHandle,
    outcomes: Outcomes,
}

impl std::fmt::Debug for RaftHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftHandle")
            .field("node_id", &self.inner.id().0)
            .field("is_leader", &self.is_leader())
            .finish_non_exhaustive()
    }
}

impl RaftHandle {
    /// Wrap a [`NodeHandle`] (the one the control-plane run loop handed out at boot). The state machine of that node writes
    /// down in `outcomes` what has come of the changes ([`ConfigSm::outcomes`]).
    #[must_use]
    pub fn new(inner: NodeHandle, outcomes: Outcomes) -> Self {
        RaftHandle { inner, outcomes }
    }

    /// Construct a handle with a FIXED node id + recognized leader, for TESTS only: it lets
    /// a caller unit-test the leader-hint resolution and the CLUSTER introspection leader marking
    /// without standing up a real raft cluster. Wraps [`NodeHandle::for_test`].
    #[doc(hidden)]
    #[must_use]
    pub fn for_test(id: NodeId, leader_id: Option<NodeId>) -> Self {
        RaftHandle::new(NodeHandle::for_test(id, leader_id), Outcomes::default())
    }

    /// For tests: the handle of a leader, and `decides` says what becomes of each proposal.
    #[doc(hidden)]
    #[must_use]
    pub fn that_decides(
        id: NodeId,
        mut decides: impl FnMut(EntryPayload) -> ProposeOutcome + Send + 'static,
    ) -> Self {
        let mut raft = Self::for_test(id, Some(id));
        let (inbox, mut events) = mpsc::unbounded_channel();
        raft.inner.inbox = inbox;
        std::thread::spawn(move || {
            while let Some(Event::Propose { payload, ack }) = events.blocking_recv() {
                let _ = ack.send(decides(payload));
            }
        });
        raft
    }

    /// For tests: the same, but there is a log, and what is in there is applied to `map` as in a real node. `decides` has to
    /// put it there ([`MadeUpLog::append`]), so something else can happen right before that, and right after.
    #[doc(hidden)]
    #[must_use]
    pub fn with_a_log(
        id: NodeId,
        map: Arc<SlotMap>,
        mut decides: impl FnMut(&mut MadeUpLog, EntryPayload) -> ProposeOutcome + Send + 'static,
    ) -> Self {
        let state = ConfigSm::new(map);
        let outcomes = state.outcomes();
        let (status, status_now) = watch::channel(Self::for_test(id, Some(id)).status());
        let mut log = MadeUpLog { state, status };
        let mut raft = Self::that_decides(id, move |what| decides(&mut log, what));
        raft.inner.status = status_now;
        raft.outcomes = outcomes;
        raft
    }

    /// For a test: nobody leads the cluster any more. Once the second part of the result is called, it is as it was before.
    #[doc(hidden)]
    pub fn without_a_leader(mut self) -> (Self, impl FnOnce()) {
        let before = self.status();
        let mut status = before;
        status.leader_id = None;
        let (now, seen) = watch::channel(status);
        self.inner.status = seen;
        (self, move || {
            now.send_replace(before);
        })
    }

    /// For a test: these nodes have a vote, and nobody is about to change that.
    #[doc(hidden)]
    #[must_use]
    pub fn with_voters(mut self, voters: BTreeSet<NodeId>) -> Self {
        let members = ClusterConfig {
            voters,
            is_decided: true,
            ..ClusterConfig::default()
        };
        self.inner.config = watch::channel(members).1;
        self
    }

    /// For a test: whenever somebody asks, the other nodes have said this about where they are.
    #[doc(hidden)]
    #[must_use]
    pub fn that_hears(
        mut self,
        mut addresses: impl FnMut() -> Vec<(NodeId, Address)> + Send + 'static,
    ) -> Self {
        let (inbox, mut events) = mpsc::unbounded_channel();
        let before = std::mem::replace(&mut self.inner.inbox, inbox);
        std::thread::spawn(move || {
            while let Some(event) = events.blocking_recv() {
                if let Event::Addresses { answer } = event {
                    let _ = answer.send(addresses());
                } else {
                    let _ = before.send(event);
                }
            }
        });
        self
    }

    /// Whether this node leads the cluster, as far as it knows. Nobody has to ask that before a proposal
    /// ([`Self::propose`]).
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.inner.status().is_leader()
    }

    /// The latest published [`Status`] snapshot (role / current term / commit index / leader),
    /// a cheap non-blocking `Copy` read of the control plane's status watch. The `/metrics`
    /// endpoint (OBSERVABILITY.md) reads this for the `ironcache_raft_*` gauges; the readiness
    /// probe reads `leader_id` to gate `/readyz` on a recognized leader.
    #[must_use]
    pub fn status(&self) -> Status {
        self.inner.status()
    }

    /// The [`NodeId`] this node currently recognizes as the Raft leader for its term, or `None`
    /// when no leader is recognized (a forming cluster / in-progress election), a cheap
    /// non-blocking read of the published status. `Some(self)` on a leader. The serve layer uses
    /// this to resolve the leader's ADVERTISED CLIENT endpoint (via the slot-map's announce ids) for
    /// a NOTLEADER hint and to mark the leader in the CLUSTER introspection projections.
    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.inner.status().leader_id
    }

    /// Proposes a change of the cluster, which is a [`ConfigCmd`](ironcache_raft::ConfigCmd) or a
    /// [`MembershipChange`](ironcache_raft::MembershipChange), and waits until it is certain what has become of it. It makes
    /// no difference whether this node leads the others.
    ///
    /// If nobody leads the cluster at the moment, this waits for a leader, for 3 seconds at most. If there is none by then, the
    /// outcome is [`ProposeOutcome::NotLeader`].
    ///
    /// [`ProposeOutcome::Committed`] says that a majority has it, so that it can't get lost any more. This node itself may
    /// hear of that a moment later ([`applied`](RaftHandle::applied)). After [`ProposeOutcome::NotLeader`] it may still
    /// happen: whoever wants to be certain proposes it again.
    pub async fn propose(&self, what: impl Into<EntryPayload>) -> ProposeOutcome {
        let payload = what.into();
        let has_leader = |now: &Status| now.leader_id.is_some();
        if !has_leader(&self.until(has_leader).await) {
            return ProposeOutcome::NotLeader;
        }
        self.inner.propose(payload).await
    }

    /// The same as [`propose`](RaftHandle::propose), but as long as it is too early for it ([`ProposeOutcome::TooEarly`]), it
    /// is proposed again, for 4 seconds at most. So whoever asks for a change does not notice that the leader is just changing.
    pub async fn keep_proposing(&self, what: impl Into<EntryPayload>) -> ProposeOutcome {
        let payload = what.into();
        let mut patience = pin!(tokio::time::sleep(PATIENCE));
        loop {
            let outcome = self.propose(payload.clone()).await;
            let ProposeOutcome::TooEarly(wait) = outcome else {
                return outcome;
            };
            if tokio::time::timeout(wait, &mut patience).await.is_ok() {
                return outcome;
            }
        }
    }

    /// The others are gone for good. This node goes on without them, as the only member of a new cluster, with all that it
    /// knows. But first it asks them, and waits for a leader, for 3 seconds at most.
    ///
    /// # Errors
    ///
    /// They are not gone, or this node does not know enough. Then nothing has changed.
    pub async fn go_on_alone(&self) -> Result<(), WhyNot> {
        let others = self.inner.ask_others();
        let has_leader = |now: &Status| now.leader_id.is_some();
        // Maybe the others are just electing somebody.
        if has_leader(&self.until(has_leader).await) {
            return Err(WhyNot::HasLeader);
        }
        let others = others.await.map_err(|_| WhyNot::KnowsNothing)?;
        if let Some(why) = others.objection() {
            return Err(why);
        }
        if !self.inner.go_on_alone().await {
            return Err(WhyNot::HasLeader);
        }
        self.until(Status::is_leader).await;
        Ok(())
    }

    /// The status of this node as soon as this is so. It does not wait for more than 3 seconds: then it is the status
    /// as it is.
    pub async fn until(&self, is_so: impl Fn(&Status) -> bool) -> Status {
        let mut status = self.inner.status.clone();
        let _ = tokio::time::timeout(ELECTION, status.wait_for(|now| is_so(now))).await;
        self.status()
    }

    /// Whether this node has been without contact with the majority of the cluster for so long that another node may
    /// have taken its place by now without its knowledge. It is so from the start until it hears from them, too.
    ///
    /// It is an answer for this very moment, also if the process has just stood still for a while. Whoever acts on it
    /// must not wait for anything in between.
    #[must_use]
    pub fn is_cut_off(&self) -> bool {
        self.inner.contact.is_lost()
    }

    /// Whether this node has been in contact with the majority of the cluster within the last second, so that it will most
    /// likely hear of what they decide on next, too. That is no before [`Self::is_cut_off`] is yes.
    #[must_use]
    pub fn is_in_contact(&self) -> bool {
        let contact = &self.inner.contact;
        contact.is_recent(contact.now())
    }

    /// For how long nobody in the cluster has heard from the node with this id that it is well. If that one is a primary with
    /// replicas, it was serving its clients until then. That is [`Duration::MAX`] if nobody who is there ever has. `None`:
    /// this node does not know at the moment what the others have heard, or there are no replicas in the cluster.
    ///
    /// It can be longer than it really was, by a few seconds at most, but not shorter.
    #[must_use]
    pub fn silence_of(&self, id: &str) -> Option<Duration> {
        self.inner.contact.silence_of(node_id_from_announce(id))
    }

    /// Whether the node is there that is known by these ids: whether it is a member of the cluster with one of them, and
    /// answers the leader. A moment later all nodes say the same.
    #[must_use]
    pub fn presence_of(&self, names: &[impl AsRef<str>]) -> Presence {
        let names = names
            .iter()
            .map(|name| node_id_from_announce(name.as_ref()));
        self.inner.contact.presence_of(&names.collect::<Vec<_>>())
    }

    /// For a test: of these members of the cluster, those with `false` are down.
    #[doc(hidden)]
    pub fn are_members_for_test(&self, members: &[(&str, bool)]) {
        let members = members
            .iter()
            .map(|&(id, is_there)| (node_id_from_announce(id), is_there));
        let down = members.clone().filter(|(_, is_there)| !is_there);
        let down = down.map(|(node, _)| node).collect();
        let members = members.map(|(node, _)| node).collect();
        self.inner.contact.set_down(down, members);
    }

    /// For a test: the node with this id is well now.
    #[doc(hidden)]
    pub fn is_well_for_test(&self, id: &str) {
        let contact = &self.inner.contact;
        let (node, now) = (node_id_from_announce(id), contact.now());
        contact.well().note(node, now, Duration::ZERO);
    }

    /// The node of a test loses contact, or has it again.
    #[doc(hidden)]
    pub fn cut_off_for_test(&self, is_cut_off: bool) {
        self.inner.contact.set_lost(is_cut_off);
    }

    /// Where the other nodes say that clients find them, all those from which this one has heard in the last few seconds. If it
    /// leads the cluster, these are all that are there, and otherwise mostly only the leader.
    pub async fn addresses(&self) -> Vec<(NodeId, Address)> {
        let (answer, addresses) = oneshot::channel();
        // If the control plane has stopped, nobody says anything any more.
        let _ = self.inner.inbox.send(Event::Addresses { answer });
        addresses.await.unwrap_or_default()
    }

    /// Waits until THIS node has applied the entry `index` to its own state machine, and shows it
    /// ([`View::Shown`]). That may be a little after [`propose`](RaftHandle::propose) has said that it is
    /// committed: a follower that has forwarded a proposal learns of the commit with the next message of the leader.
    ///
    /// It has no time limit of its own. `false`: the control plane has stopped before that.
    pub async fn applied(&self, index: u64) -> bool {
        let mut status = self.inner.status.clone();
        let applied = status.wait_for(|now| now.view == View::Shown && now.last_applied >= index);
        applied.await.is_ok()
    }

    /// What has come of the change in the entry `index`, as soon as this node has applied it and shows it
    /// ([`applied`](RaftHandle::applied)). That does not depend on what others change right after it.
    ///
    /// `None`: this node does not know that, and never will. If it is far behind the others, it gets the state of the cluster
    /// as a whole, and not every change.
    pub async fn outcome_of(&self, index: u64) -> Option<Outcome> {
        let is_applied = self.applied(index).await;
        is_applied.then(|| self.outcomes.of(index)).flatten()
    }

    /// This node's Raft [`NodeId`]. A command that changes the members has to know whether it is about this node.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.inner.id()
    }

    /// The live cluster CONFIGURATION (voter + learner sets) this node has adopted.
    /// A cheap, non-blocking read of the published config-watch snapshot. A change counts here as soon as it is
    /// in the log of this node, so see [`ClusterConfig::is_decided`].
    #[must_use]
    pub fn config(&self) -> ClusterConfig {
        self.inner.config()
    }

    /// Who belongs to the cluster, as soon as no change of that is on its way which could still be undone.
    ///
    /// It has no time limit of its own. `None`: the control plane has stopped before that.
    pub async fn members(&self) -> Option<ClusterConfig> {
        let mut config = self.inner.config.clone();
        let decided = config.wait_for(|config| config.is_decided).await;
        decided.ok().map(|config| config.clone())
    }
}

/// The log of [`RaftHandle::with_a_log`].
#[doc(hidden)]
#[derive(Debug)]
pub struct MadeUpLog {
    state: ConfigSm,
    status: watch::Sender<Status>,
}

impl MadeUpLog {
    /// Everybody agrees to `payload`, and the node applies it at once.
    pub fn append(&mut self, payload: EntryPayload) -> ProposeOutcome {
        let index = self.status.borrow().last_applied + 1;
        self.state.apply(&LogEntry {
            term: 1,
            index,
            payload,
        });
        self.status.send_modify(|now| now.last_applied = index);
        ProposeOutcome::Committed(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contact::SOON;
    use ironcache_cluster::SlotMutError;
    use ironcache_raft::{ConfigCmd, MembershipChange};
    use tokio::time::timeout;

    const MOMENT: Duration = Duration::from_millis(1);

    /// The handle of a leader that answers at once. It does so in a task of this thread: where the time stands still, it would
    /// jump ahead while everybody waits for another thread.
    fn that_answers(
        mut says: impl FnMut(EntryPayload) -> ProposeOutcome + Send + 'static,
    ) -> RaftHandle {
        let mut raft = RaftHandle::for_test(NodeId(1), Some(NodeId(1)));
        let (inbox, mut events) = mpsc::unbounded_channel();
        raft.inner.inbox = inbox;
        tokio::spawn(async move {
            while let Some(Event::Propose { payload, ack }) = events.recv().await {
                let _ = ack.send(says(payload));
            }
        });
        raft
    }

    #[test]
    fn whoever_proposes_a_change_hears_what_has_come_of_it() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let me = "0".repeat(40);
            let map = Arc::new(SlotMap::empty_self(&me, "", 1));
            map.meet(map.me());
            let its = Arc::clone(&map);
            let raft = RaftHandle::with_a_log(NodeId(1), map, move |log, what| {
                let done = log.append(what);
                // Whatever others do next has nothing to do with it.
                its.clear_slot_owners(&[7]);
                done
            });
            let add_slots = |node: &str| ConfigCmd::AddSlots {
                node: node.to_owned(),
                slots: vec![7],
            };
            assert_eq!(
                raft.propose(add_slots(&me)).await,
                ProposeOutcome::Committed(1)
            );
            assert_eq!(raft.outcome_of(1).await, Some(Ok(())));
            let nobody = SlotMutError::UnknownNode("x".to_owned());
            raft.propose(add_slots("x")).await;
            assert_eq!(raft.outcome_of(2).await, Some(Err(nobody)));

            // It waits until the node has applied the entry. Some of them are not about the slots.
            let moment = Duration::from_millis(50);
            assert!(timeout(moment, raft.outcome_of(3)).await.is_err());
            raft.propose(MembershipChange::AddLearner(NodeId(2))).await;
            assert_eq!(raft.outcome_of(3).await, None);
        });
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn what_comes_too_early_is_proposed_again() {
        let what = ConfigCmd::SetConfigEpoch(1);
        let soon = ProposeOutcome::TooEarly(SOON);
        for end in [
            ProposeOutcome::Committed(7),
            ProposeOutcome::NotLeader,
            ProposeOutcome::TooFew,
        ] {
            let (tell, asked) = std::sync::mpsc::channel();
            let mut says = [soon, soon, end].into_iter();
            let raft = that_answers(move |what| {
                tell.send(what).unwrap();
                says.next().expect("it has an answer")
            });
            assert_eq!(raft.keep_proposing(what.clone()).await, end);
            let expected = vec![EntryPayload::from(what.clone()); 3];
            assert_eq!(asked.try_iter().collect::<Vec<_>>(), expected);
        }

        // But not for ever, however long it is to wait.
        for (wait, attempts) in [(SOON, 40), (Duration::MAX, 1)] {
            let too_early = ProposeOutcome::TooEarly(wait);
            let (tell, asked) = std::sync::mpsc::channel();
            let raft = that_answers(move |what| {
                tell.send(what).unwrap();
                too_early
            });
            let work = raft.keep_proposing(what.clone());
            assert_eq!(timeout(PATIENCE + MOMENT, work).await, Ok(too_early));
            assert_eq!(asked.try_iter().count(), attempts);
            let work = raft.keep_proposing(what.clone());
            let is_over = timeout(PATIENCE.saturating_sub(MOMENT), work).await.is_ok();
            assert!(!is_over, "{too_early:?}");
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_proposal_waits_for_a_leader_but_not_for_ever() {
        let (inbox, mut events) = mpsc::unbounded_channel();
        let handle = NodeHandle::for_test(NodeId(1), None);
        let (status, status_now) = watch::channel(handle.status());
        let (config, config_now) = watch::channel(ClusterConfig::default());
        let node = NodeHandle {
            inbox,
            status: status_now,
            config: config_now,
            ..handle
        };
        let raft = RaftHandle::new(node, Outcomes::default());
        // What the node answers to the next proposal.
        let mut answer = async |outcome| {
            let Some(Event::Propose { payload, ack }) = events.recv().await else {
                panic!("this is no proposal");
            };
            assert_eq!(payload, ConfigCmd::SetConfigEpoch(1).into());
            ack.send(outcome).unwrap();
        };

        // There is no leader, so nothing is proposed. What the node is asked next is the next one.
        let nothing = raft.propose(ConfigCmd::SetConfigEpoch(0));
        let outcome = timeout(ELECTION + MOMENT, nothing).await;
        assert_eq!(outcome, Ok(ProposeOutcome::NotLeader));

        // One is elected in the meantime.
        let elected = async {
            tokio::time::sleep(ELECTION.saturating_sub(MOMENT)).await;
            status.send_modify(|status| status.leader_id = Some(NodeId(2)));
            answer(ProposeOutcome::Committed(7)).await;
        };
        let (outcome, ()) = tokio::join!(raft.propose(ConfigCmd::SetConfigEpoch(1)), elected);
        assert_eq!(outcome, ProposeOutcome::Committed(7));

        // The same, but this one does not know enough yet. It all has to end before the client gives up.
        status.send_modify(|status| status.leader_id = None);
        let too_early = ProposeOutcome::TooEarly(SOON);
        let elected = async {
            tokio::time::sleep(ELECTION.saturating_sub(MOMENT)).await;
            status.send_modify(|status| status.leader_id = Some(NodeId(2)));
            loop {
                answer(too_early).await;
            }
        };
        let what = raft.keep_proposing(ConfigCmd::SetConfigEpoch(1));
        tokio::select! {
            outcome = timeout(PATIENCE + MOMENT, what) => assert_eq!(outcome, Ok(too_early)),
            () = elected => {}
        }

        // It is the same with everything else that somebody waits for.
        let shows_it = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            status.send_modify(|status| status.view = View::Shown);
        };
        let (now, ()) = tokio::join!(raft.until(|now| now.view == View::Shown), shows_it);
        assert_eq!(now.view, View::Shown);
        let now = raft.until(|now| now.cluster.is_some()).await;
        assert_eq!((now.view, now.cluster), (View::Shown, None));

        // Who the members are is only said once that is certain.
        let changes = async {
            for is_decided in [false, true] {
                tokio::time::sleep(Duration::from_millis(50)).await;
                config.send_modify(|config| {
                    config.voters.insert(NodeId(1 + u64::from(is_decided)));
                    config.is_decided = is_decided;
                });
            }
        };
        let (members, ()) = tokio::join!(raft.members(), changes);
        assert_eq!(members.unwrap().voters, [NodeId(1), NodeId(2)].into());
        config.send_modify(|config| config.is_decided = false);
        drop(config);
        assert_eq!(raft.members().await, None);
    }
}

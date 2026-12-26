// SPDX-License-Identifier: MIT OR Apache-2.0
//! [`RaftHandle`]: the clonable, `Send` handle the live serve path holds to PROPOSE cluster
//! configuration changes through the Raft control plane (HA-4c).
//!
//! The serve path (`ironcache`'s `ServerContext`) must not touch the `!Send` engine that the
//! control-plane run loop owns; it interacts ONLY through the `Send` [`NodeHandle`] (the inbox
//! sender + the status watch). [`RaftHandle`] wraps that one level up for the CLUSTER command
//! path: it turns a [`ConfigCmd`] into a proposal, awaits the commit, and reports leadership so
//! the mutator handler can redirect when this node is not the leader.
//!
//! It is deliberately THIN: all the consensus + I/O lives behind the [`NodeHandle`] inbox.
//! `RaftHandle` adds (a) the `ConfigCmd -> EntryPayload::Config` wrapping, (b) a typed
//! [`ProposeOutcome`] the mutator maps to `+OK` / `-CLUSTERDOWN`, and (c) reads such as `is_leader()`.

use core::time::Duration;

use ironcache_raft::{ConfigCmd, EntryPayload, MembershipChange, NodeId, ProposeOutcome};

use crate::{ClusterConfig, MembershipOutcome, NodeHandle, Status, View};

/// So long whoever needs a leader waits for one if there is none. An election takes one to two seconds, and now and
/// then nobody wins the first one.
const ELECTION: Duration = Duration::from_secs(3);

/// A clonable, `Send` handle the serve path holds to propose cluster-config changes through
/// Raft (HA-4c). Wraps the lower-level [`NodeHandle`]; see the module docs.
#[derive(Clone)]
pub struct RaftHandle {
    inner: NodeHandle,
}

impl std::fmt::Debug for RaftHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftHandle")
            .field("node_id", &self.inner.id().0)
            .field("is_leader", &self.is_leader())
            .finish()
    }
}

impl RaftHandle {
    /// Wrap a [`NodeHandle`] (the one the control-plane run loop handed out at boot).
    #[must_use]
    pub fn new(inner: NodeHandle) -> Self {
        RaftHandle { inner }
    }

    /// Construct a handle with a FIXED node id + recognized leader, for TESTS only (PROD-9): it lets
    /// a caller unit-test the leader-hint resolution and the CLUSTER introspection leader marking
    /// without standing up a real raft cluster. Wraps [`NodeHandle::for_test`].
    #[doc(hidden)]
    #[must_use]
    pub fn for_test(id: NodeId, leader_id: Option<NodeId>) -> Self {
        RaftHandle::new(NodeHandle::for_test(id, leader_id))
    }

    /// Whether THIS node currently believes it is the Raft leader (a cheap, non-blocking read
    /// of the published status snapshot). A mutator proposes only when this is true; a follower
    /// redirects instead of proposing a doomed entry.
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

    /// Propose `cmd` through the Raft log (forwarding to the leader if this node is a follower,
    /// HA-9) and await TRUE COMMIT.
    ///
    /// If nobody leads the cluster at the moment, this waits for a leader, for 3 seconds at most.
    ///
    /// Returns [`ProposeOutcome::Committed`] with the leader-assigned log index once the entry is
    /// COMMITTED on a majority (HA-prod-commit-ack: the ack resolves on the commit-advance, not at
    /// append; see the variant docs), or [`ProposeOutcome::NotLeader`] when the entry could not be
    /// committed here -- no leader was reachable (no leader recognized, a forward timed out, or the
    /// control plane stopped), this node lost leadership before the entry committed, or a new leader
    /// overwrote the still-uncommitted entry. In every `NotLeader` case the idempotent `ConfigCmd`
    /// is safely re-proposed. The await does NOT block the shard executor: it parks on the
    /// proposal's one-shot ack channel, which the single control-plane task fulfills when the entry
    /// commits (directly on the leader, or via the leader's forwarded reply on a follower).
    pub async fn propose(&self, cmd: ConfigCmd) -> ProposeOutcome {
        // Without a leader it is up to the node to say no.
        self.until(|now| now.leader_id.is_some()).await;
        self.inner.propose(EntryPayload::Config(cmd)).await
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

    /// The node of a test loses contact, or has it again.
    #[doc(hidden)]
    pub fn cut_off_for_test(&self, is_cut_off: bool) {
        self.inner.contact.set_lost(is_cut_off);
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

    /// This node's Raft [`NodeId`]. A command that changes the members has to know whether it is about this node.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.inner.id()
    }

    /// The live cluster CONFIGURATION (voter + learner sets) this node has adopted (HA-prod-membership).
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

    /// Propose a single-server Raft [`MembershipChange`] and await its outcome (HA-prod-membership).
    ///
    /// This is the OPERATOR PATH that grows / shrinks the Raft VOTER / LEARNER set at runtime, the
    /// quorum-affecting complement to [`propose`](RaftHandle::propose) (which moves the slot / node
    /// TABLE). A node that joins has to be in that table before: this is how the others find it.
    ///
    /// Returns [`MembershipOutcome::Committed`] on true commit, [`MembershipOutcome::NotLeader`] when
    /// this node is not the leader (a membership change is NOT forwarded; it is issued on the leader),
    /// [`MembershipOutcome::InFlight`] when a previous change is still uncommitted (section-6
    /// one-change-in-flight -- retryable), or [`MembershipOutcome::Refused`] when the adapter's
    /// quorum-safety guard rejected a removal that would break majority.
    pub async fn propose_membership(&self, change: MembershipChange) -> MembershipOutcome {
        self.inner.propose_membership(change).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Contact, Event};
    use ironcache_raft::Role;
    use std::sync::Arc;
    use tokio::sync::{mpsc, watch};

    #[test]
    fn a_proposal_waits_for_a_leader_but_not_for_ever() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (inbox, mut events) = mpsc::unbounded_channel();
            let (status, status_now) = watch::channel(Status {
                role: Role::Follower,
                current_term: 1,
                commit_index: 0,
                last_applied: 0,
                applied_count: 0,
                view: View::Unknown,
                leader_id: None,
                cluster: None,
                contradicted_by: None,
            });
            let (config, config_now) = watch::channel(ClusterConfig::default());
            let raft = RaftHandle::new(NodeHandle {
                id: NodeId(1),
                name: None,
                inbox,
                status: status_now,
                config: config_now,
                contact: Arc::new(Contact::for_ever()),
            });
            // What the node answers to the next proposal.
            let mut answer = async |outcome| {
                let Some(Event::Propose { ack: Some(ack), .. }) = events.recv().await else {
                    panic!("this is no proposal");
                };
                ack.send(outcome).unwrap();
            };

            // There is no leader, so the node says no in the end.
            let no = answer(ProposeOutcome::NotLeader);
            let (outcome, ()) = tokio::join!(raft.propose(ConfigCmd::SetConfigEpoch(1)), no);
            assert_eq!(outcome, ProposeOutcome::NotLeader);

            // One is elected in the meantime.
            let elected = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                status.send_modify(|status| status.leader_id = Some(NodeId(2)));
                answer(ProposeOutcome::Committed(7)).await;
            };
            let (outcome, ()) = tokio::join!(raft.propose(ConfigCmd::SetConfigEpoch(1)), elected);
            assert_eq!(outcome, ProposeOutcome::Committed(7));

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
        });
    }
}

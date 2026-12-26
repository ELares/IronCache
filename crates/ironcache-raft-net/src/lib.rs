// SPDX-License-Identifier: MIT OR Apache-2.0
//! Production adapter (HA-4a): drive the pure [`ironcache_raft`] engine over real
//! TCP.
//!
//! The Raft engine ([`ironcache_raft::RaftNode`]) is a PURE step function: it owns
//! no clock, no RNG, no transport, and performs no I/O (ADR-0027). It is verified
//! deterministically in the `ironcache-sim` DST harness. This crate is the FIRST
//! sub-slice of the production cutover (HA-4a): it proves that same compiled engine
//! forms a cluster and commits over a REAL network, by wrapping it in a per-node
//! control-plane task that supplies the three things the engine asks of its caller
//! and nothing more:
//!
//! - TIME, read through the [`ironcache_env::SystemEnv`] monotonic clock and passed
//!   into each engine step as `now`. The engine never reads a clock.
//! - RANDOMNESS, the election-timeout jitter, drawn through the same `SystemEnv`'s
//!   RNG and passed in as `&mut dyn RaftRng`. The engine never reaches an RNG.
//! - TRANSPORT and TIMERS, both through the [`ironcache_runtime::Runtime`] seam: a
//!   listener built on `Runtime::accept` feeds inbound messages in, a task for each of
//!   the other nodes carries messages out (the private module `links`; the loop itself
//!   never waits for the network), and every timer the engine arms is realized as a
//!   `Runtime::timer` future.
//!
//! ## What stays pure
//!
//! The engine step ([`RaftNode::on_message`] / [`on_timer`] / [`propose`]) is SYNC
//! and does no I/O: the adapter reads `now` from the env, runs the step into a fresh
//! [`Effects`] set, lets the env borrow end, and only THEN performs the I/O the
//! effects describe (arm timers, send messages). So the engine remains exactly the
//! DST-verified pure function; this crate is the only thing that touches a real
//! clock, socket, or timer, and it touches them only through the sanctioned seams.
//!
//! [`on_timer`]: ironcache_raft::RaftNode::on_timer
//! [`propose`]: ironcache_raft::RaftNode::propose
//! [`Effects`]: ironcache_raft::Effects
//!
//! ## Scope (4a)
//!
//! - HA-4b adds a durable, fsync-backed [`RaftStorage`](ironcache_raft::RaftStorage),
//!   [`FileStorage`] (in [`storage`]): an append-only, CRC-framed record log that is
//!   `fsync`'d before every mutating method returns and REPLAYED on restart, so a
//!   crashed node recovers its `currentTerm` / `votedFor` / `log` and cannot
//!   double-vote in a term it already voted in. The loopback proof still boots fresh
//!   [`MemStorage`](ironcache_raft::MemStorage); `FileStorage` recovery is unit-tested
//!   directly in [`storage`].
//! - NO `serve.rs` / `cmd_cluster` / dispatch changes: this is a new crate plus
//!   tests, purely additive, so it cannot perturb the live cluster.
//! - The [`RecordingSm`] test state machine records the applied entry sequence so
//!   the loopback test can prove all nodes converge to the same committed log; the
//!   real `SlotMap`-projecting config state machine is wired in a later slice when
//!   `serve` consumes this adapter.

#![forbid(unsafe_code)]

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use ironcache_clusterbus::{PeerEndpoint, encode_command};
use ironcache_env::{Env, Monotonic, Rng, SystemEnv};
use ironcache_raft::{
    ELECTION_TIMEOUT, Effects, EntryPayload, LogEntry, MembershipChange, RaftMsg, RaftNode,
    RaftRng, RaftStorage, Role, StateMachine, TimerOp,
};
// `NodeId` and `ProposeOutcome` are part of this adapter's PUBLIC surface (`Status::leader_id`,
// `RaftHandle::node_id` / `leader_id` / `propose`, `node_id_from_announce`), so re-export them for
// downstream crates (the serve layer) that hold a `RaftHandle` but do not depend on `ironcache-raft`
// directly.
pub use ironcache_raft::{NodeId, ProposeOutcome};
use ironcache_runtime::Runtime;
use std::collections::BTreeSet;
use tokio::sync::{mpsc, oneshot, watch};

/// How long a follower waits for a [`RaftMsg::ForwardProposeResult`] before giving up and
/// resolving the proposal [`NotLeader`](ProposeOutcome::NotLeader) (HA-9
/// leader-forwarding). The await MUST be bounded: a lost forward, a leader change mid-flight, or a
/// partitioned leader would otherwise hang the caller forever. A leader that is well needs a few
/// milliseconds. On expiry the caller (a CLUSTER mutator, or the replica promotion task) simply
/// retries, by which point it has re-learned the current leader. Measured through the
/// [`Runtime::timer`] seam, never wall-clock (ADR-0003).
const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a parked propose (local or forwarded) waits for its entry to COMMIT before the run loop
/// resolves it `NotLeader` (HA-prod-commit-ack). A leader that no longer hears from the majority
/// steps down, and then nobody waits any more. This is for one that does hear from it and still
/// cannot get the entry committed. Generous relative to a healthy commit (one replication
/// round-trip) so it almost never fires on a live majority; on expiry the idempotent caller
/// retries. Measured through the [`Runtime::timer`] seam, never wall-clock (ADR-0003).
const PROPOSE_COMMIT_TIMEOUT: Duration = Duration::from_secs(5);

/// How often the LEADER's auto-promote driver wakes to check whether any LEARNER has caught up
/// (HA-prod-membership). On each tick a leader, with NO membership change in flight, finds the
/// first learner whose tracked `match_index` is within
/// [`LEARNER_CATCHUP_LAG`](ironcache_raft::LEARNER_CATCHUP_LAG) of the committed log
/// ([`RaftNode::learner_caught_up`]) and proposes [`MembershipChange::PromoteLearner`] for it -- ONE
/// at a time (the engine's one-change-in-flight rule plus the in-flight pre-check ensure only one
/// reconfiguration is ever outstanding). A short cadence keeps a freshly-joined learner's promotion
/// prompt; it is pure liveness, never safety (a missed tick only delays a promotion). Measured
/// through the [`Runtime::timer`] seam, never wall-clock (ADR-0003); on a non-leader the tick is a
/// cheap no-op so a follower pays almost nothing for it.
const MEMBERSHIP_TICK_INTERVAL: Duration = Duration::from_millis(250);

pub mod codec;
pub use codec::{decode_raft_msg, encode_raft_msg};

mod contact;
use contact::{Contact, Heard, Word};
pub use contact::{IsAtWork, Times};

mod links;
use links::Link;

pub mod storage;
pub use storage::FileStorage;

pub mod config_sm;
pub use config_sm::ConfigSm;

pub mod raft_handle;
pub use raft_handle::RaftHandle;

/// Derive a stable engine [`NodeId`] (`u64`) from a node's 40-hex announce id (the cluster's
/// string node identity). The engine keys nodes by `NodeId`; the cluster's identity is the 40-hex
/// announce id (the same id `CLUSTER MYID` / `CLUSTER NODES` report). This maps the latter to the
/// former by parsing the FIRST 16 hex digits (the high 64 bits) of the id as a `u64`.
///
/// This is the SINGLE source of truth for the mapping: the boot wiring derives every topology
/// node's id with it, and the leader-hint resolution (turning the watched `leader_id` back into a
/// node's advertised client endpoint via the slot-map's announce ids) re-derives it the same way,
/// so the two ALWAYS agree. The mapping is a PURE function of the id alone (no membership list, no
/// clock / entropy), which is exactly what a runtime join needs: the leader proposing
/// `AddLearner(id)` and the joining node stamping its own id both compute the SAME `NodeId`.
///
/// A non-hex / short id (defensive: `Config::validate` already rejects a malformed announce id)
/// falls back to a deterministic FNV-1a over the bytes so the result is still total and stable.
#[must_use]
pub fn node_id_from_announce(id: &str) -> NodeId {
    // The common, validated case: a 40-lowercase-hex id. Use the first 16 hex chars as the high
    // u64 (a stable PREFIX, trivially reproducible: the test ids "0000.."/"1111.." map to the
    // obvious 0x0000.. / 0x1111..).
    if id.len() >= 16 {
        if let Ok(v) = u64::from_str_radix(&id[..16], 16) {
            return NodeId(v);
        }
    }
    // Defensive fallback for a non-hex id: a deterministic FNV-1a over the bytes (no time / entropy,
    // so determinism is preserved). Unreachable for a validated announce id.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in id.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    NodeId(h)
}

/// The cluster-bus command verb that carries an encoded [`RaftMsg`].
///
/// The outbound request is the RESP array `["RAFTMSG", <self_node_id_decimal>,
/// <encoded-bytes>]`: the verb, the SENDER's node id as a decimal string (so the
/// receiver knows which peer the message is `from` without it being in the engine's
/// wire `RaftMsg`, mirroring how real Raft learns a reply's sender from the
/// transport), and the [`codec`]-encoded message bytes as the third bulk argument.
/// If any node of the cluster has replicas there is a fourth one, the [`Times`].
///
/// [`RaftMsg`]: ironcache_raft::RaftMsg
pub const RAFTMSG: &[u8] = b"RAFTMSG";

/// An event the per-node control-plane task processes, one at a time, off its inbox.
///
/// The run loop ([`RaftClusterBusNode::run`]) is a single task that owns the engine,
/// so every input that can change Raft state is funneled through this one mpsc queue
/// and applied serially. That serialization is what lets the engine stay a plain,
/// non-`Sync` value with no internal locking (ADR-0002): there is exactly one writer.
#[derive(Debug)]
pub enum Event {
    /// A decoded [`RaftMsg`] arrived from peer `from` over the listener.
    ///
    /// [`RaftMsg`]: ironcache_raft::RaftMsg
    Inbound {
        /// The sending peer's id (from the `RAFTMSG` command's second argument).
        from: NodeId,
        /// The decoded message.
        msg: ironcache_raft::RaftMsg,
        /// What its sender says about the time, if it does.
        times: Option<Times>,
    },
    /// An armed timer fired. `generation` is the arm-epoch this fire belongs to; the
    /// run loop ignores a fire whose generation is stale (a timer that was re-armed
    /// or cancelled after this fire was scheduled), so a superseded election timeout
    /// cannot spuriously start an election.
    Timer {
        /// The timer token ([`ELECTION_TIMEOUT`](ironcache_raft::ELECTION_TIMEOUT) /
        /// [`HEARTBEAT`](ironcache_raft::HEARTBEAT)).
        token: u64,
        /// The arm-epoch this fire was scheduled under.
        generation: u64,
    },
    /// A LOCAL client proposal: append `payload` to the log. The optional `ack` reports back what
    /// has become of it, so a caller can learn where (and whether) its entry landed.
    ///
    /// HA-9 LEADER-FORWARDING changed the non-leader case: the run loop no longer immediately
    /// answers `NotLeader` on a follower. If this node IS the leader it proposes locally as before; if
    /// it is a FOLLOWER that recognizes a leader, it FORWARDS the proposal to that leader over the
    /// cluster bus and `ack` is fulfilled when the leader replies (or `NotLeader` on a bounded timeout);
    /// only when NO leader is known does it answer `NotLeader` at once. So `Committed(index)` may be
    /// a commit that happened on the leader after a forward; the caller's contract is unchanged.
    Propose {
        /// The opaque payload to append (the engine never interprets it).
        payload: EntryPayload,
        /// An optional one-shot to receive the outcome.
        ack: Option<oneshot::Sender<ProposeOutcome>>,
    },
    /// A pending forward (HA-9) has exceeded [`FORWARD_TIMEOUT`]: if `corr` is still pending, resolve
    /// it `NotLeader` (the caller retries). Posted by the per-forward timeout task the run loop spawns so
    /// a lost `ForwardProposeResult` (a partitioned / changed leader) cannot hang the caller. A
    /// `corr` already completed by its result is simply absent and the fire is a no-op.
    ForwardTimeout {
        /// The correlation id of the forward whose deadline elapsed.
        corr: u64,
    },
    /// A parked propose (local or forwarded) has exceeded [`PROPOSE_COMMIT_TIMEOUT`] without its
    /// entry committing. This bounds the wait: if the entry at `index` is still parked under `term`,
    /// resolve it `NotLeader` (the idempotent caller retries). An entry that already committed /
    /// overwrote / re-armed under a different term is absent or term-mismatched, so the fire is a no-op.
    ProposeCommitTimeout {
        /// The log index of the parked entry whose deadline elapsed.
        index: u64,
        /// The term the entry was parked under (guards against a reused index resolving a fresh
        /// parked entry).
        term: u64,
    },
    /// An OPERATOR-driven single-server membership change (HA-prod-membership): grow or shrink the
    /// Raft voter / learner set at runtime. Funneled through the same single run loop so the
    /// quorum-affecting decision is serialized with every other engine step.
    ///
    /// On the LEADER the run loop (a) for an `AddLearner` / `AddVoter` carrying `addr`, REGISTERS
    /// the new node's cluster-bus address so the leader can replicate to it; (b) for a `RemoveVoter`
    /// applies the QUORUM-SAFETY guard (refusing a removal that would break majority); (c) proposes
    /// the change via [`RaftNode::propose_membership_change`] (which enforces one-change-in-flight),
    /// parking `ack` for resolution on TRUE COMMIT. A non-leader answers [`MembershipOutcome::NotLeader`]
    /// at once (a membership change is NOT forwarded; the operator targets the leader).
    Membership {
        /// The single-server change to apply.
        change: MembershipChange,
        /// For a node being ADDED (`AddLearner` / `AddVoter`), its cluster-bus [`PeerEndpoint`]
        /// (host + port) so the leader can open a connection and replicate the log to it (a
        /// runtime-joined node is not in the static topology peer map). Held as host + port (NOT a
        /// pre-resolved `SocketAddr`) so a hostname-addressed peer is RE-RESOLVED on each dial.
        /// `None` for a removal or when the address is already known.
        addr: Option<PeerEndpoint>,
        /// The one-shot the [`NodeHandle::propose_membership`] await parks on.
        ack: oneshot::Sender<MembershipOutcome>,
    },
    /// The AUTO-PROMOTE driver tick (HA-prod-membership): on the leader, find the first caught-up
    /// learner ([`RaftNode::learner_caught_up`]) and, if no membership change is in flight, propose
    /// [`MembershipChange::PromoteLearner`] for it (ONE at a time). A no-op on a follower / when no
    /// learner has caught up. Posted by the self-rearming driver task every
    /// [`MEMBERSHIP_TICK_INTERVAL`]; pure liveness, never safety.
    MembershipTick,
}

/// A point-in-time snapshot of the engine state, published to a [`watch`] channel
/// after every step so readers (tests, future observability) can poll role / term /
/// commit progress WITHOUT racing the single-writer run loop.
///
/// Reading the live engine from another task would need shared access to a non-`Sync`
/// value; instead the run loop is the sole reader/writer and publishes this cheap
/// `Copy` snapshot, which is the lock-free way to expose state from a shared-nothing
/// control task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    /// The node's current role.
    pub role: Role,
    /// The node's persisted current term.
    pub current_term: u64,
    /// The highest log index known to be committed.
    pub commit_index: u64,
    /// The highest log index applied to the state machine.
    pub last_applied: u64,
    /// How many entries the state machine has applied (the apply witness).
    pub applied_count: u64,
    /// What the rest of this node sees of what the cluster has decided.
    pub view: View,
    /// The leader this node currently recognizes for its term, if any (HA-9
    /// leader-forwarding). Mirrors the engine's passive [`RaftNode::leader_id`] record:
    /// `Some(self)` on a leader, the recognized peer on a follower, `None` on a
    /// candidate / just-stepped-down node. A follower forwards a proposal to this peer;
    /// [`NodeHandle::leader_hint`] resolves it to a `host:port` via the static peer map.
    pub leader_id: Option<NodeId>,
}

/// What the rest of a node sees of what the cluster has decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    /// Nothing, because the node does not know it itself. It was started a moment ago, and has not applied everything yet
    /// that was committed before ([`RaftNode::has_caught_up`]).
    Unknown,
    /// Nothing, although the node knows it by now. Its state machine has a reason for that
    /// ([`StateMachine::is_shown`]).
    Held,
    /// Everything. From now on that stays so.
    Shown,
}

impl View {
    fn of<S: RaftStorage, M: StateMachine>(raft: &RaftNode<S, M>) -> Self {
        if !raft.has_caught_up() {
            View::Unknown
        } else if raft.state_machine().is_shown() {
            View::Shown
        } else {
            View::Held
        }
    }
}

impl Status {
    /// Whether the node currently believes it is leader.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
}

/// The live Raft CONFIGURATION (voter set + learner set) this node has adopted from its log
/// (HA-prod-membership). Published on its own watch channel (NOT folded into the `Copy`
/// [`Status`], which must stay cheap) so an operator-facing reader -- `CLUSTER INFO`, a status
/// probe, the membership loopback test -- can observe the committed/adopted membership WITHOUT
/// racing the single-writer run loop. The sets are the engine's [`RaftNode::voters`] /
/// [`RaftNode::learners`] snapshotted after each step; on a leader they reflect APPEND-TIME
/// adoption (a just-appended `ConfigChange` is visible before it commits), which is exactly the
/// section-6 configuration the leader counts quora over.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterConfig {
    /// The current VOTER set (counted in every election + commit quorum).
    pub voters: BTreeSet<NodeId>,
    /// The current LEARNER set (non-voting catch-up members; never counted in a quorum).
    pub learners: BTreeSet<NodeId>,
}

/// The outcome of proposing a single-server [`MembershipChange`] through the control plane
/// (HA-prod-membership). Distinguishes the section-6 ONE-CHANGE-IN-FLIGHT refusal (retryable once
/// the in-flight change commits) and a QUORUM-SAFETY refusal (a removal that would break quorum --
/// terminal, never retried) from a plain not-leader, so the operator path can react correctly to
/// each WITHOUT ever proposing a doomed or unsafe entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipOutcome {
    /// The membership change COMMITTED on a majority at the carried 1-based log index (resolved on
    /// the true commit-advance, like every other proposal -- see [`ProposeOutcome::Committed`]).
    Committed(u64),
    /// This node is not the leader (or the control plane stopped); nothing was proposed. The caller
    /// retries against the leader. UNLIKE a `ConfigCmd`, a membership change is NOT forwarded: the
    /// operator path issues it on the leader (or retries), keeping the quorum-affecting decision on
    /// the one node that owns the configuration.
    NotLeader,
    /// A membership change is already IN FLIGHT (appended but not yet committed): the section-6
    /// one-change-in-flight rule forbids a second. RETRYABLE: the caller waits and retries once the
    /// in-flight change commits. Never a safety violation -- the engine refuses the second change
    /// regardless, this just reports WHY so the caller does not mistake it for not-leader.
    InFlight,
    /// The change was REFUSED by the adapter's quorum-safety guard (a `RemoveVoter` that would leave
    /// the voter set unable to form a majority). TERMINAL: re-proposing the same removal would be
    /// refused identically. The string is an operator-facing explanation.
    Refused(String),
}

/// A handle to a running [`RaftClusterBusNode`], held by whoever spawned it.
///
/// It carries the inbox sender (so the listener and local proposers can feed events
/// in) and the status-watch receiver (so readers can observe the node). It is
/// `Clone` so the listener task and the test can each hold one. Dropping every clone
/// closes the inbox, which ends the run loop.
#[derive(Clone)]
pub struct NodeHandle {
    id: NodeId,
    inbox: mpsc::UnboundedSender<Event>,
    status: watch::Receiver<Status>,
    /// The live cluster CONFIGURATION (voter + learner sets) the run loop publishes after every
    /// step (HA-prod-membership). On its own watch channel so the `Copy` [`Status`] stays cheap;
    /// readers observe membership lock-free without racing the single-writer run loop.
    config: watch::Receiver<ClusterConfig>,
    /// Every voter id (including self) to the [`PeerEndpoint`] (host + port) of its `RAFTMSG`
    /// cluster-bus listener (HA-9). Shared so [`NodeHandle::leader_hint`] can resolve the watched
    /// `leader_id` to a `host:port` for a redirect reply, without reaching into the run loop. Held
    /// as host + port (NOT a resolved `SocketAddr`) so the redirect advertises the operator-facing
    /// hostname verbatim. `Arc` because the handle is `Clone` (the listener task and the serve path
    /// each hold one) and the map is immutable after boot.
    addrs: Arc<BTreeMap<NodeId, PeerEndpoint>>,
    /// For how long the node may go on without a word from the others.
    contact: Arc<Contact>,
}

impl NodeHandle {
    /// This node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// The inbox sender, for feeding [`Event`]s (the listener forwards decoded
    /// inbound messages here; a local client sends [`Event::Propose`]).
    #[must_use]
    pub fn inbox(&self) -> &mpsc::UnboundedSender<Event> {
        &self.inbox
    }

    /// The latest published [`Status`] snapshot (a cheap `Copy` read of the watch
    /// channel's current value; never blocks).
    #[must_use]
    pub fn status(&self) -> Status {
        *self.status.borrow()
    }

    /// Construct a STANDALONE handle with a FIXED status, for TESTS only (PROD-9). It is wired to
    /// no running control plane: `id` and the published `leader_id` are fixed so a caller can unit-
    /// test the leader-hint resolution + the CLUSTER introspection leader marking WITHOUT spinning up
    /// a multi-node raft cluster. The inbox / config are inert (a `propose` here answers `NotLeader`);
    /// the status watch's sender is dropped after the initial send, but a `watch::Receiver` keeps
    /// returning the last sent value, so `status()` / `leader_id()` read the fixed snapshot.
    #[doc(hidden)]
    #[must_use]
    pub fn for_test(id: NodeId, leader_id: Option<NodeId>) -> Self {
        let (inbox, _inbox_rx) = mpsc::unbounded_channel();
        let status = Status {
            role: if leader_id == Some(id) {
                Role::Leader
            } else {
                Role::Follower
            },
            current_term: 1,
            commit_index: 0,
            last_applied: 0,
            applied_count: 0,
            view: if leader_id.is_some() {
                View::Shown
            } else {
                View::Unknown
            },
            leader_id,
        };
        let (status_tx, status_rx) = watch::channel(status);
        // Keep the published value readable: leak the sender so the receiver never observes a closed
        // channel (a dropped sender would still return the last value, but leaking is unambiguous).
        std::mem::forget(status_tx);
        let (config_tx, config_rx) = watch::channel(ClusterConfig::default());
        std::mem::forget(config_tx);
        NodeHandle {
            id,
            inbox,
            status: status_rx,
            config: config_rx,
            addrs: Arc::new(BTreeMap::new()),
            contact: Arc::new(Contact::for_ever()),
        }
    }

    /// The current leader's cluster-bus `host:port`, resolved from the watched
    /// `leader_id` via the static peer map, or `None` when no leader is recognized
    /// (HA-9). Used by the serve path's redirect reply when a forward could not land.
    /// The address is the leader's RAFTMSG (cluster-bus) endpoint, which is the only
    /// per-node address this adapter holds; it is informational in the redirect.
    #[must_use]
    pub fn leader_hint(&self) -> Option<String> {
        let leader = self.status().leader_id?;
        self.addrs
            .get(&leader)
            .map(|ep| format!("{}:{}", ep.host, ep.port))
    }

    /// Submit a local proposal and await what becomes of it.
    ///
    /// HA-9 LEADER-FORWARDING: on the LEADER this proposes locally as before; on a FOLLOWER that
    /// recognizes a leader the run loop FORWARDS the proposal to that leader and this await is
    /// fulfilled by the leader's reply (so `Committed(index)` may be a commit that happened on the
    /// leader after a forward), bounded by [`FORWARD_TIMEOUT`]; with NO known leader it returns
    /// `NotLeader` at once. It does so too if the run loop has stopped (the inbox is closed). The
    /// await does NOT block the shard executor: it parks on the proposal's one-shot ack channel.
    pub async fn propose(&self, payload: EntryPayload) -> ProposeOutcome {
        let (tx, rx) = oneshot::channel();
        if self
            .inbox
            .send(Event::Propose {
                payload,
                ack: Some(tx),
            })
            .is_err()
        {
            return ProposeOutcome::NotLeader;
        }
        rx.await.unwrap_or(ProposeOutcome::NotLeader)
    }

    /// The latest published cluster CONFIGURATION snapshot (voter + learner sets, HA-prod-membership):
    /// a cheap clone of the watch channel's current value; never blocks. Used by an operator-facing
    /// reader (`CLUSTER INFO` / the membership loopback test) to observe the adopted membership.
    #[must_use]
    pub fn config(&self) -> ClusterConfig {
        self.config.borrow().clone()
    }

    /// Propose a single-server [`MembershipChange`] through the control plane and await its outcome
    /// (HA-prod-membership). `addr` is the new node's cluster-bus [`PeerEndpoint`] (host + port) for
    /// an add (`AddLearner` / `AddVoter`) so the leader can replicate to a runtime-joined node not in
    /// the static peer map; the host is RE-RESOLVED per dial (k8s). Pass `None` for a removal or an
    /// already-known peer.
    ///
    /// Returns [`MembershipOutcome::Committed`] once the change commits on a majority (resolved on
    /// TRUE COMMIT), [`MembershipOutcome::NotLeader`] if this node is not the leader (a membership
    /// change is NOT forwarded), [`MembershipOutcome::InFlight`] if a previous change is still
    /// uncommitted (the section-6 one-change-in-flight rule -- retry after it commits), or
    /// [`MembershipOutcome::Refused`] if the adapter's quorum-safety guard rejected a removal that
    /// would break majority. The await parks on a one-shot the single run loop fulfills; it does not
    /// block the caller's executor.
    pub async fn propose_membership(
        &self,
        change: MembershipChange,
        addr: Option<PeerEndpoint>,
    ) -> MembershipOutcome {
        let (tx, rx) = oneshot::channel();
        if self
            .inbox
            .send(Event::Membership {
                change,
                addr,
                ack: tx,
            })
            .is_err()
        {
            return MembershipOutcome::NotLeader;
        }
        // A dropped sender (the run loop stopped) resolves to NotLeader, the safe retryable default.
        rx.await.unwrap_or(MembershipOutcome::NotLeader)
    }
}

/// A LOCAL proposal parked awaiting TRUE COMMIT (HA-prod-commit-ack).
///
/// When this leader appends a local [`Event::Propose`] the run loop does NOT ack at
/// append time; it parks this, keyed by the assigned log index, and resolves it on the
/// commit-advance. `term` is the term of the appended entry: if `term_at(index)` ever
/// reads a DIFFERENT term the entry was overwritten by a new leader before committing,
/// so the outcome is `NotLeader`. `ack` is the originating [`NodeHandle::propose`]
/// one-shot: `Committed` on commit, `NotLeader` on overwrite / step-down / shutdown.
struct PendingCommit {
    /// The term of the appended entry, to detect a new leader overwriting the index.
    term: u64,
    /// The originating local one-shot.
    ack: oneshot::Sender<ProposeOutcome>,
}

/// A FORWARDED proposal (HA-9) parked awaiting TRUE COMMIT (HA-prod-commit-ack).
///
/// The leader-side analog of [`PendingCommit`] for a [`RaftMsg::ForwardPropose`]: rather
/// than answering the origin with the index at append time, the leader parks this keyed by
/// the assigned index and ships a [`RaftMsg::ForwardProposeResult`] only when the entry
/// commits (`Committed`) or is overwritten / this node steps down (`NotLeader`), so a
/// follower's forwarded `+OK` also means COMMITTED.
struct PendingForwardResult {
    /// The term of the appended entry, to detect a new leader overwriting the index.
    term: u64,
    /// The origin peer to send the [`RaftMsg::ForwardProposeResult`] back to.
    origin: NodeId,
    /// The forward's correlation id, echoed in the result so the origin matches it.
    corr: u64,
}

/// The per-node production adapter: owns the pure [`RaftNode`] engine plus the
/// real-world seams it is driven through, and runs the single control-plane task
/// that feeds it events and performs the I/O its [`Effects`] describe.
///
/// Generic over the [`RaftStorage`] `S` and the [`StateMachine`] `M` exactly as the
/// engine is, so the same adapter drives the test [`RecordingSm`] today and the real
/// config state machine in a later slice. Generic over the [`Runtime`] `R` so it
/// runs on the production tokio backend and, in principle, any future backend behind
/// the same seam.
pub struct RaftClusterBusNode<R, S, M>
where
    R: Runtime,
    S: RaftStorage,
    M: StateMachine,
{
    /// The pure consensus engine. The adapter is the ONLY caller; every mutation
    /// happens on the single run-loop task, so the engine needs no internal locking.
    raft: RaftNode<S, M>,
    /// The determinism seam: the run loop draws election jitter from this RNG and passes it
    /// into each engine step. This is the adapter's sanctioned source of entropy (ADR-0003);
    /// the engine owns none. What time it is says the clock of `contact`.
    env: SystemEnv,
    /// For how long this node may go on without a word from the others. Its clock is the one that
    /// all events and all [`Times`] go by.
    contact: Arc<Contact>,
    /// What `contact` is worked out from.
    heard: Heard,
    /// After how long a silence a replica takes the place of its primary, if anybody keeps an eye on that here
    /// ([`RaftClusterBusNode::watch_contact`]).
    patience: Option<Duration>,
    /// Whether the shards of this node are at work.
    is_at_work: IsAtWork,
    /// The runtime seam: all socket I/O (outbound connect/send/recv) and every timer
    /// go through this, never raw tokio.
    rt: R,
    /// The static peer-address map: every OTHER voter's id to the [`PeerEndpoint`] (host + port) of
    /// its `RAFTMSG` listener. Held as host + port (NOT a pre-resolved `SocketAddr`) so a
    /// hostname-addressed peer is RE-RESOLVED on every (re)dial -- a restarted k8s pod that kept its
    /// stable DNS name but got a NEW IP is reached at its new address.
    peers: BTreeMap<NodeId, PeerEndpoint>,
    /// Pending follower-side forwards (HA-9): the correlation id of each in-flight
    /// [`RaftMsg::ForwardPropose`] to the one-shot that the originating
    /// [`NodeHandle::propose`] await parks on. Fulfilled (and removed) when the matching
    /// [`RaftMsg::ForwardProposeResult`] arrives or the forward's [`FORWARD_TIMEOUT`]
    /// elapses. Owned solely by the single run-loop task (no lock needed).
    pending_forwards: BTreeMap<u64, oneshot::Sender<ProposeOutcome>>,
    /// LOCAL proposals appended on THIS leader but not yet COMMITTED (HA-prod-commit-ack):
    /// the assigned log index to the [`PendingCommit`] (the parked ack + the entry's term).
    /// Instead of fulfilling the [`Event::Propose`] ack at APPEND time, the run loop parks
    /// it here and resolves it on the COMMIT-ADVANCE: when a step's
    /// [`Effects::committed_through`](ironcache_raft::Effects::committed_through) reaches the
    /// index it is answered `Committed(index)`, and if this node loses leadership or the
    /// still-uncommitted entry is overwritten by a new leader it is answered `NotLeader`
    /// (the idempotent caller retries). Owned solely by the run loop (no lock).
    pending_commits: BTreeMap<u64, PendingCommit>,
    /// FORWARDED proposals (HA-9) this leader accepted on a follower's behalf but has not
    /// yet COMMITTED (HA-prod-commit-ack): the assigned log index to the
    /// [`PendingForwardResult`] (the origin + correlation id to answer, plus the entry's
    /// term). Like [`pending_commits`](RaftClusterBusNode::pending_commits) but the resolved
    /// outcome is shipped back as a [`RaftMsg::ForwardProposeResult`] rather than a local
    /// one-shot, so a follower's forwarded `+OK` also means COMMITTED. Owned by the run loop.
    pending_forward_results: BTreeMap<u64, PendingForwardResult>,
    /// The next correlation id to assign a forward (HA-9). A monotonic run-loop counter,
    /// NEVER random (ADR-0003): it only needs to be unique among this node's in-flight
    /// forwards, and uniqueness from a counter is deterministic.
    next_corr: u64,
    /// The way to each of `peers`, from the first message for it on.
    links: BTreeMap<NodeId, Link>,
    /// Per-token timer arm-epoch. Incremented on every (re)arm or cancel of a token;
    /// a fired [`Event::Timer`] whose `generation` is older than the current epoch for
    /// its token is a superseded timer and is dropped, so re-arming "resets" a timer
    /// without a stale fire ever reaching the engine.
    timer_gen: BTreeMap<u64, u64>,
    /// The inbox sender, cloned into each spawned timer task so a fired timer can post
    /// itself back as an [`Event::Timer`].
    inbox_tx: mpsc::UnboundedSender<Event>,
    /// The inbox RECEIVER, taken by [`RaftClusterBusNode::run`] when the loop starts.
    /// It lives here (not on the handle) because the run loop is the single consumer
    /// of the inbox; an `Option` so `run` can `take` it and consume it by value.
    inbox_rx: Option<mpsc::UnboundedReceiver<Event>>,
    /// The status-snapshot publisher; the run loop sends a fresh [`Status`] after
    /// every step.
    status_tx: watch::Sender<Status>,
    /// The cluster-configuration publisher (HA-prod-membership): the run loop sends a fresh
    /// [`ClusterConfig`] (voter + learner sets) after every step, on its own channel so [`Status`]
    /// stays `Copy`.
    config_tx: watch::Sender<ClusterConfig>,
    /// OPERATOR membership changes appended on THIS leader but not yet COMMITTED
    /// (HA-prod-membership): the assigned log index to the parked [`MembershipOutcome`] one-shot +
    /// the entry's term. Resolved in the SAME post-step pass as `pending_commits` (true commit ->
    /// `Committed`; step-down / overwrite -> `NotLeader`). Kept separate from `pending_commits`
    /// because the resolved type differs (`MembershipOutcome`, not `ProposeOutcome`); owned solely by
    /// the run loop (no lock).
    pending_membership: BTreeMap<u64, PendingMembership>,
    /// The optional intra-cluster transport SECURITY (PROD-3): the TLS connector + the shared
    /// secret applied to every outbound `RAFTMSG` dial. `None` (the default) is the plaintext bus,
    /// byte-unchanged. Cheap to clone into each [`Link`] (the rustls config + secret are behind
    /// `Arc`s).
    security: Option<ironcache_clusterbus::ClusterSecurity>,
}

/// An OPERATOR membership change appended on this leader but not yet COMMITTED (HA-prod-membership).
/// The membership analog of [`PendingCommit`]: the run loop parks it keyed by the assigned log index
/// and resolves the one-shot on the commit-advance (`Committed(index)`) or on a step-down / overwrite
/// (`NotLeader`), so a membership `Committed` also means COMMITTED on a majority.
struct PendingMembership {
    /// The term of the appended entry, to detect a new leader overwriting the index before it commits.
    term: u64,
    /// The originating [`NodeHandle::propose_membership`] one-shot.
    ack: oneshot::Sender<MembershipOutcome>,
}

impl<R, S, M> RaftClusterBusNode<R, S, M>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    // The secure dial (PROD-3) TLS-wraps a concrete tokio `TcpStream`; the production `TokioRuntime`
    // satisfies this (its `Stream` IS `TcpStream`, reflexively `Into<TcpStream>`). The plaintext
    // path never invokes the conversion, so a non-tokio runtime that ran the bus would only need
    // this bound to be SATISFIABLE (it is, for `TcpStream`); the bus is only ever driven by tokio.
    R::Stream: Into<tokio::net::TcpStream>,
    // The log says why another node can't be reached.
    R::Error: std::fmt::Display,
    S: RaftStorage,
    M: StateMachine,
{
    /// Assemble a node: the pure `raft` engine, the `env` / `rt` seams, and the
    /// `peers` address map (every other voter's listener address). Returns the node
    /// (to be driven by [`RaftClusterBusNode::run`]) and a [`NodeHandle`] the caller
    /// keeps to feed events and read status.
    ///
    /// The handle's inbox is the ONLY way state reaches the engine; the listener and
    /// any local proposer push [`Event`]s through it.
    #[must_use]
    pub fn new(
        raft: RaftNode<S, M>,
        env: SystemEnv,
        rt: R,
        peers: BTreeMap<NodeId, PeerEndpoint>,
    ) -> (Self, NodeHandle) {
        Self::new_secure(raft, env, rt, peers, None)
    }

    /// Like [`Self::new`] but with the optional intra-cluster transport SECURITY (PROD-3): every
    /// outbound `RAFTMSG` dial is then TLS-wrapped (if a connector is configured) and the shared
    /// secret is presented + verified before any message is sent. `None` is the plaintext bus
    /// (byte-unchanged). The boot wiring builds the [`ironcache_clusterbus::ClusterSecurity`] from
    /// the configured cluster cert/key/CA + secret and passes the SAME handle to the listener.
    #[must_use]
    pub fn new_secure(
        raft: RaftNode<S, M>,
        mut env: SystemEnv,
        rt: R,
        peers: BTreeMap<NodeId, PeerEndpoint>,
        security: Option<ironcache_clusterbus::ClusterSecurity>,
    ) -> (Self, NodeHandle) {
        let id = raft.id();
        let (inbox_tx, inbox_rx) = mpsc::unbounded_channel();
        let contact = Arc::new(Contact::for_ever());
        let heard = Heard::new(id, env.rng().next_u64());

        let initial = Status {
            role: raft.role(),
            current_term: raft.current_term(),
            commit_index: raft.commit_index(),
            last_applied: raft.last_applied(),
            applied_count: raft.applied_count(),
            view: View::of(&raft),
            leader_id: raft.leader_id(),
        };
        let (status_tx, status_rx) = watch::channel(initial);

        // The initial cluster configuration (HA-prod-membership): the engine's boot voter / learner
        // sets. Published on its own watch channel so readers observe membership without racing the
        // run loop and without bloating the `Copy` Status.
        let initial_config = ClusterConfig {
            voters: raft.voters().clone(),
            learners: raft.learners().clone(),
        };
        let (config_tx, config_rx) = watch::channel(initial_config);

        // The peer-address map for leader_hint resolution (HA-9): the OTHER voters' bus endpoints.
        // SELF is deliberately absent (its bus address is not in `peers`): the serve path only
        // calls leader_hint on a NON-leader redirect, so the resolved leader is always a PEER; a
        // self-leader never redirects. Immutable after boot, shared by Arc with every handle clone.
        let addrs = Arc::new(peers.clone());

        let handle = NodeHandle {
            id,
            inbox: inbox_tx.clone(),
            status: status_rx,
            config: config_rx,
            addrs,
            contact: Arc::clone(&contact),
        };
        let node = RaftClusterBusNode {
            raft,
            env,
            contact,
            heard,
            patience: None,
            is_at_work: Box::new(|| true),
            rt,
            peers,
            pending_forwards: BTreeMap::new(),
            pending_commits: BTreeMap::new(),
            pending_forward_results: BTreeMap::new(),
            next_corr: 0,
            links: BTreeMap::new(),
            timer_gen: BTreeMap::new(),
            inbox_tx,
            inbox_rx: Some(inbox_rx),
            status_tx,
            config_tx,
            pending_membership: BTreeMap::new(),
            security,
        };
        (node, handle)
    }

    /// Run the control-plane loop until the inbox closes (every [`NodeHandle`]
    /// dropped).
    ///
    /// This is the single task that owns the engine. It first calls
    /// [`RaftNode::start`] to arm the initial election timer (draining the resulting
    /// effects), then loops: pull the next [`Event`] off the inbox, run the matching
    /// SYNC engine step into a fresh [`Effects`] set, then DRAIN those effects (arm
    /// timers, hand over messages) and publish a fresh [`Status`]. The engine is told the
    /// time and never observes a clock mid-step, so it stays the DST-verified pure function.
    ///
    /// The next event is all that this loop ever waits for. What takes time (the network)
    /// has tasks of its own, so that a node that hangs can't keep this one from hearing
    /// the others and talking to them.
    ///
    /// Spawn this with [`Runtime::spawn_on_shard`] (or a `LocalSet`'s `spawn_local`):
    /// it is `!Send` because the engine is shard-local, matching the shared-nothing model
    /// (ADR-0002).
    pub async fn run(mut self) {
        let mut inbox = self
            .inbox_rx
            .take()
            .expect("run() called once: the inbox receiver is present exactly once");

        let effects = self.start(self.contact.now());
        self.tell(effects);

        // Arm the auto-promote driver (HA-prod-membership): a self-rearming background task posts an
        // Event::MembershipTick every MEMBERSHIP_TICK_INTERVAL. It runs for the node's lifetime; a
        // closed inbox (the node going away) ends it via the send error. A follower's tick is a
        // cheap no-op, so this costs almost nothing until a learner exists to promote.
        {
            let tx = self.inbox_tx.clone();
            let rt = self.rt.clone();
            self.rt.spawn_on_shard(async move {
                loop {
                    rt.timer(MEMBERSHIP_TICK_INTERVAL).await;
                    if tx.send(Event::MembershipTick).is_err() {
                        break;
                    }
                }
            });
        }

        while let Some(event) = inbox.recv().await {
            // Not before the event is there: whatever it tells of has happened by then.
            let now = self.contact.now();
            if let Some(effects) = self.take(event, now) {
                self.tell(effects);
            }
        }

        // The inbox closed (every NodeHandle dropped): the node is going away. Drop every
        // still-parked propose ack so its caller does not hang -- the dropped one-shot
        // resolves the `NodeHandle::propose` await to `NotLeader`, and the dropped
        // forward-result map simply stops answering forwards (their origins time out and
        // retry). No leak: both maps are emptied as `self` is dropped.
        self.pending_commits.clear();
        self.pending_forward_results.clear();
        // HA-prod-membership: drop every still-parked membership ack so its caller does not hang;
        // the dropped one-shot resolves NodeHandle::propose_membership to NotLeader (retryable).
        self.pending_membership.clear();
    }

    /// Arm the initial election timer (RaftNode::start).
    fn start(&mut self, now: Monotonic) -> Effects {
        self.heard.begin((self.is_at_work)(), now);
        let mut effects = Effects::new();
        let rng: &mut dyn RaftRng = self.env.rng();
        self.raft.start(now, rng, &mut effects);
        // If there is no other voter, nobody else can lead the cluster, and there is no reason to wait and
        // see whether somebody does.
        let voters = self.raft.voters();
        if voters.len() == 1 && voters.contains(&self.raft.id()) {
            self.raft.on_timer(now, rng, ELECTION_TIMEOUT, &mut effects);
        }
        self.note_contact(None, &effects, now);
        effects
    }

    /// Take in one event, which has happened by `now`. Whoever calls this passes the effects on ([`Self::tell`]).
    /// `None`: there is nothing to it.
    fn take(&mut self, event: Event, now: Monotonic) -> Option<Effects> {
        self.heard.begin((self.is_at_work)(), now);
        let mut effects = Effects::new();
        let mut word = None;
        match event {
            Event::Inbound { from, msg, times } => {
                // Nothing is kept of strangers.
                if self.peers.contains_key(&from) {
                    if let Some(times) = &times {
                        self.heard.note(from, times, now);
                    }
                    word = Word::of(from, &msg, times.as_ref());
                }
                // HA-9: intercept the transport-level forwarding messages BEFORE the engine
                // (the pure engine treats them as inert no-ops; the forwarding logic lives
                // here in the adapter). Everything else is a real RPC for the engine.
                match msg {
                    RaftMsg::ForwardPropose { corr, payload } => {
                        self.on_forward_propose(from, corr, payload, now, &mut effects);
                    }
                    RaftMsg::ForwardProposeResult { corr, outcome } => {
                        self.on_forward_result(corr, outcome);
                    }
                    other => {
                        let rng: &mut dyn RaftRng = self.env.rng();
                        self.raft.on_message(now, rng, from, other, &mut effects);
                    }
                }
            }
            Event::Timer { token, generation } => {
                // Drop a superseded fire: if this token has been re-armed or
                // cancelled since `generation` was scheduled, the current epoch is
                // higher and this fire is stale. Equality means it is the live arm.
                if self.timer_gen.get(&token).copied().unwrap_or(0) != generation {
                    return None;
                }
                let rng: &mut dyn RaftRng = self.env.rng();
                self.raft.on_timer(now, rng, token, &mut effects);
            }
            Event::Propose { payload, ack } => {
                self.on_local_propose(payload, ack, now, &mut effects);
            }
            Event::ForwardTimeout { corr } => {
                // HA-9: a forward exceeded FORWARD_TIMEOUT. If still pending, resolve it
                // `NotLeader` so the caller stops waiting and retries; an already-answered corr is
                // absent and this is a no-op. No engine step, so no effects.
                if let Some(ack) = self.pending_forwards.remove(&corr) {
                    let _ = ack.send(ProposeOutcome::NotLeader);
                }
            }
            Event::ProposeCommitTimeout { index, term } => {
                // HA-prod-commit-ack: a parked propose exceeded PROPOSE_COMMIT_TIMEOUT without
                // committing. Resolve it NotLeader if still parked under the same term. No engine
                // step, so no effects.
                self.on_propose_commit_timeout(index, term);
            }
            Event::Membership { change, addr, ack } => {
                // HA-prod-membership: an operator-driven grow / shrink of the voter / learner
                // set. Registers a runtime peer's bus addr (for an add), applies the
                // quorum-safety guard (for a removal), then proposes via the engine (one change
                // in flight).
                self.on_membership(change, addr, ack, now, &mut effects);
            }
            Event::MembershipTick => {
                // HA-prod-membership: the auto-promote driver. On a leader with no change in
                // flight, promote the first caught-up learner.
                self.on_membership_tick(now, &mut effects);
            }
        }
        // Before anybody hears of this step. If it is the end for this node as a primary, its shards have
        // to know first.
        self.note_contact(word.as_ref(), &effects, now);
        Some(effects)
    }

    /// Pass on what a step has led to: to the other nodes, to whoever waits for a proposal, and to the readers.
    fn tell(&mut self, effects: Effects) {
        // HA-prod-commit-ack: capture the commit high-water this step reached BEFORE
        // the effects are drained (drain consumes them by value), then resolve any
        // parked propose acks the advance (or a leadership change) settles.
        let committed_through = effects.committed_through;
        self.drain_effects(effects);
        self.resolve_pending_commits(committed_through);
        self.publish_status();
        self.publish_config();
    }

    /// Handle a LOCAL [`Event::Propose`] (HA-9 leader-forwarding). Three cases:
    ///
    /// - THIS node IS the leader: propose locally exactly as before, ack the assigned index.
    /// - A FOLLOWER that recognizes a leader: FORWARD the proposal to that leader over the cluster
    ///   bus (a fresh correlation id, the ack parked in `pending_forwards`, a bounded timeout armed)
    ///   and DO NOT ack now; the ack is fulfilled by the leader's `ForwardProposeResult` or the
    ///   timeout. No engine step runs (the follower's engine would just reject it), so the forward
    ///   is all that `effects` gets here.
    /// - NO leader known (a candidate, or just after a step-down): ack `NotLeader` at once. The caller
    ///   retries, and by then a leader is usually known.
    fn on_local_propose(
        &mut self,
        payload: EntryPayload,
        ack: Option<oneshot::Sender<ProposeOutcome>>,
        now: Monotonic,
        effects: &mut Effects,
    ) {
        if self.raft.is_leader() {
            if let Some(wait) = self.is_too_early(&payload, now) {
                if let Some(ack) = ack {
                    let _ = ack.send(ProposeOutcome::TooEarly(wait));
                }
                return;
            }
            let rng: &mut dyn RaftRng = self.env.rng();
            let index = self.raft.propose(payload, now, rng, effects);
            // HA-prod-commit-ack: do NOT ack at append time. Park the ack keyed by the
            // assigned index; the post-drain resolve pass fulfils it on the commit-advance
            // or fails it (NotLeader) if this node loses leadership / the entry is
            // overwritten. A single-voter cluster commits within THIS step, so the very next
            // resolve pass (committed_through >= index) answers it promptly, unchanged.
            match (index, ack) {
                (Some(index), Some(ack)) => {
                    // Record the appended entry's term so an overwrite (a new leader putting
                    // a different term at this index) is detectable before it commits.
                    let term = self.raft.current_term();
                    self.pending_commits
                        .insert(index, PendingCommit { term, ack });
                    // Bound the wait: an isolated minority leader never commits this entry and
                    // never sees a higher term, so without a timeout the ack would hang forever.
                    self.arm_propose_commit_timeout(index, term);
                }
                // propose() returned None (not leader after all -- a race the is_leader()
                // guard makes unlikely, but handle it): nothing landed, so NotLeader now.
                (None, Some(ack)) => {
                    let _ = ack.send(ProposeOutcome::NotLeader);
                }
                // No ack channel: a fire-and-forget propose, nothing to resolve.
                (_, None) => {}
            }
            return;
        }

        // Not the leader: forward to the recognized leader if there is one. A leader that is THIS
        // node was handled above; leader_id() == Some(self) cannot occur on a non-leader.
        let leader = self.raft.leader_id();
        match (leader, ack) {
            (Some(leader), Some(ack)) if self.peers.contains_key(&leader) => {
                let corr = self.next_corr;
                self.next_corr = self.next_corr.wrapping_add(1);
                self.pending_forwards.insert(corr, ack);
                // Arm the bounded timeout so a lost result / changed leader cannot hang the caller.
                let tx = self.inbox_tx.clone();
                let rt = self.rt.clone();
                self.rt.spawn_on_shard(async move {
                    rt.timer(FORWARD_TIMEOUT).await;
                    let _ = tx.send(Event::ForwardTimeout { corr });
                });
                // Send the forward over the cluster bus (best-effort, like any send; on drop the
                // timeout resolves NotLeader and the caller retries).
                let msg = RaftMsg::ForwardPropose { corr, payload };
                effects.sends.push((leader, msg));
            }
            // A known leader that is not a configured peer (defensive), no leader at all, or no ack
            // channel: there is nothing to forward to / nobody to answer. Resolve NotLeader now.
            (_, ack) => {
                if let Some(ack) = ack {
                    let _ = ack.send(ProposeOutcome::NotLeader);
                }
            }
        }
    }

    /// Handle an OPERATOR membership change (HA-prod-membership): grow / shrink the Raft voter or
    /// learner set at runtime. SAFETY is paramount here (this is quorum-affecting), so the order is
    /// deliberate:
    ///
    /// 1. NOT the leader -> answer [`MembershipOutcome::NotLeader`] at once. A membership change is
    ///    NEVER forwarded (UNLIKE a `ConfigCmd`): the quorum-affecting decision stays on the one node
    ///    that owns the configuration, and the operator path retries against the leader. This also
    ///    means the engine's append-time adoption only ever happens on the proposing leader.
    /// 2. A node being ADDED carries its cluster-bus `addr`: REGISTER it in `peers` FIRST so the very
    ///    next replication broadcast (the propose below) can actually reach a runtime-joined node
    ///    that is not in the static topology peer map. Registering an address is harmless on its own
    ///    (it does not change consensus); it only enables replication.
    /// 3. A `RemoveVoter` is gated by [`would_break_quorum`](Self::would_break_quorum): a removal
    ///    that would leave the voter set unable to form a majority is REFUSED
    ///    ([`MembershipOutcome::Refused`]) WITHOUT proposing -- the engine would technically accept
    ///    it (a removal is a valid single-server change), but losing quorum would wedge the cluster,
    ///    so the adapter refuses it as an operator-safety guard.
    /// 4. Propose via [`RaftNode::propose_membership_change`], which enforces the section-6
    ///    one-change-in-flight rule. `Some(index)` -> park the ack for TRUE COMMIT resolution (like
    ///    every proposal). `None` while leader -> a change is already in flight -> answer
    ///    [`MembershipOutcome::InFlight`] (retryable). The engine is the authority on the in-flight
    ///    rule; the pre-check below only classifies the refusal for the caller.
    fn on_membership(
        &mut self,
        change: MembershipChange,
        addr: Option<PeerEndpoint>,
        ack: oneshot::Sender<MembershipOutcome>,
        now: Monotonic,
        effects: &mut Effects,
    ) {
        if !self.raft.is_leader() {
            let _ = ack.send(MembershipOutcome::NotLeader);
            return;
        }

        // (1b) DEMOTION GUARD (engine-authoritative). `AddLearner` of a node that is ALREADY a voter
        // would move it voters -> learners (apply_membership_delta), SHRINKING quorum -- a serious
        // safety bug if a MEET names an existing voter (the boot voters MEET each other during
        // formation). Reading the engine's LIVE config here (not a possibly-stale watch) is the
        // authoritative check: an AddLearner naming a current voter, or a node already a learner, is
        // a NO-OP success (the node table MEET still stands; the raft config is left correct). An
        // AddVoter of an existing voter is idempotent in the engine, so it is left to proceed.
        if let MembershipChange::AddLearner(node) = change {
            if self.raft.voters().contains(&node) || self.raft.learners().contains(&node) {
                // Still register the address (harmless) so the leader can reach it if needed.
                if let Some(addr) = addr {
                    if node != self.raft.id() {
                        self.peers.entry(node).or_insert(addr);
                    }
                }
                let _ = ack.send(MembershipOutcome::Committed(self.raft.commit_index()));
                return;
            }
        }

        // (2) Register a runtime-joined node's bus address so the leader can replicate to it. Only
        // for an ADD that names a node not already a configured peer; a removal / known peer is a
        // no-op. SELF is never registered (a leader does not dial itself).
        if let (Some(addr), Some(node)) = (addr, added_node(&change)) {
            if node != self.raft.id() {
                self.peers.entry(node).or_insert(addr);
            }
        }

        // (3) QUORUM-SAFETY GUARD: refuse a RemoveVoter that would break majority.
        if let MembershipChange::RemoveVoter(node) = change {
            if self.would_break_quorum(node) {
                let _ = ack.send(MembershipOutcome::Refused(format!(
                    "removing voter {} would leave the cluster without a viable quorum; refusing",
                    node.0
                )));
                return;
            }
        }

        // (4) Propose (the engine enforces one-change-in-flight). On a leader, a None return means a
        // change is already in flight; classify it as InFlight (retryable), NOT NotLeader.
        let rng: &mut dyn RaftRng = self.env.rng();
        match self
            .raft
            .propose_membership_change(change, now, rng, effects)
        {
            Some(index) => {
                let term = self.raft.current_term();
                self.pending_membership
                    .insert(index, PendingMembership { term, ack });
                // Bound the wait: a membership entry an isolated minority leader can never commit
                // would otherwise leave the ack parked for the whole partition.
                self.arm_propose_commit_timeout(index, term);
            }
            None => {
                let _ = ack.send(MembershipOutcome::InFlight);
            }
        }
    }

    /// The AUTO-PROMOTE driver tick (HA-prod-membership). On the LEADER, with NO membership change in
    /// flight, find the FIRST learner that has caught up ([`RaftNode::learner_caught_up`]: its tracked
    /// `match_index` is within [`LEARNER_CATCHUP_LAG`](ironcache_raft::LEARNER_CATCHUP_LAG) of the
    /// log) and propose [`MembershipChange::PromoteLearner`] for it. ONE at a time: the in-flight
    /// pre-check plus the engine's own one-change-in-flight rule guarantee at most one reconfiguration
    /// is outstanding, so a tick never proposes a second promotion while one is pending. Pure liveness
    /// -- a follower tick, a no-caught-up-learner tick, or an in-flight tick all do nothing.
    ///
    /// A promoted learner is NOT parked for an ack (no operator is awaiting it); the promotion's
    /// commit is observed through the published [`ClusterConfig`]. The propose's replication effects
    /// are drained by the run loop.
    fn on_membership_tick(&mut self, now: Monotonic, effects: &mut Effects) {
        if !self.raft.is_leader() || self.raft.has_membership_change_in_flight() {
            return;
        }
        // The learner set is small; the first caught-up one is promoted this tick, the next on a
        // later tick (one change in flight). Deterministic order (BTreeSet) so the choice is stable.
        let Some(&learner) = self
            .raft
            .learners()
            .iter()
            .find(|&&l| self.raft.learner_caught_up(l))
        else {
            return;
        };
        let rng: &mut dyn RaftRng = self.env.rng();
        // propose_membership_change re-checks one-change-in-flight + leader; a None here (a race) is
        // simply skipped and retried on the next tick. No ack to resolve (auto-driven).
        let _ = self.raft.propose_membership_change(
            MembershipChange::PromoteLearner(learner),
            now,
            rng,
            effects,
        );
    }

    /// Would removing voter `node` leave the cluster unable to form a majority (HA-prod-membership
    /// quorum-safety guard)? The post-removal voter set is the current voters minus `node`; a Raft
    /// cluster needs a strict majority `floor(n/2)+1` of its voters to elect / commit, and with the
    /// leader (which proposes the removal) stepping out of the set, the SURVIVORS must still be able
    /// to form that majority among themselves. We refuse if the post-removal set is EMPTY (removing
    /// the last voter wedges the cluster forever -- no node could ever be elected to re-add one) or
    /// has just ONE voter when the removed node was needed for the current quorum, i.e. we refuse any
    /// removal that drops the voter count below 1. Concretely: a removal is allowed only if at least
    /// one voter remains AFTER it. Removing `node` when it is not even a voter is a harmless no-op
    /// (the engine ignores it), so it is not refused.
    ///
    /// This is intentionally CONSERVATIVE and SAFE: it never refuses a removal that keeps a viable
    /// (non-empty) voter set, and it always refuses removing the final voter. It does NOT try to
    /// reason about transient unreachability (that is Raft's liveness concern, not a config-safety
    /// one); it guards only the STRUCTURAL invariant that a configuration must retain at least one
    /// voter to remain operable.
    fn would_break_quorum(&self, node: NodeId) -> bool {
        let voters = self.raft.voters();
        // Removing a non-voter (e.g. a learner, or an unknown id) does not shrink the voter set.
        if !voters.contains(&node) {
            return false;
        }
        // After removing `node`, how many voters remain? Refuse if NONE would remain (the last
        // voter): an empty voter set can never elect a leader, so the cluster could never recover.
        voters.len().saturating_sub(1) == 0
    }

    /// Handle an inbound [`RaftMsg::ForwardPropose`] (HA-9): a peer `from` asked us to propose
    /// `payload` on its behalf. If we are the leader, propose locally (the same engine machinery a
    /// local `Propose` uses) and PARK the result keyed by the assigned index (HA-prod-commit-ack):
    /// the [`RaftMsg::ForwardProposeResult`] is shipped only when the entry COMMITS or can no longer
    /// commit here (`NotLeader`), so the follower's forwarded `+OK` also means COMMITTED.
    /// If we are NOT the leader (or the propose did not land), say so AT ONCE WITHOUT chaining
    /// the forward onward (the ONE-HOP rule: the origin retries and by then knows the new leader, so
    /// a second hop would only add latency and risk a loop). The local propose's `effects` (the
    /// replication AppendEntries it triggers) are drained by the caller.
    fn on_forward_propose(
        &mut self,
        from: NodeId,
        corr: u64,
        payload: EntryPayload,
        now: Monotonic,
        effects: &mut Effects,
    ) {
        let outcome = if !self.raft.is_leader() {
            // One-hop only: we do not re-forward; the origin retries.
            ProposeOutcome::NotLeader
        } else if let Some(wait) = self.is_too_early(&payload, now) {
            ProposeOutcome::TooEarly(wait)
        } else {
            let rng: &mut dyn RaftRng = self.env.rng();
            // propose() appends + replicates and returns the assigned index (Some) on a leader.
            if let Some(index) = self.raft.propose(payload, now, rng, effects) {
                // HA-prod-commit-ack: do NOT answer the forward at append time. Park the
                // result keyed by the assigned index; the resolve pass ships a
                // ForwardProposeResult { Committed } on commit, or { NotLeader } if this node
                // steps down / the entry is overwritten, so the follower's forwarded +OK
                // also means COMMITTED. (A single-voter leader commits within this step, so
                // the very next resolve pass answers it at once.)
                let term = self.raft.current_term();
                self.pending_forward_results.insert(
                    index,
                    PendingForwardResult {
                        term,
                        origin: from,
                        corr,
                    },
                );
                // Bound the wait so a forwarded entry that never commits (minority leader) does
                // not leak the parked result indefinitely; on expiry the origin is told NotLeader
                // (it also has its own FORWARD_TIMEOUT, so it never hangs regardless).
                self.arm_propose_commit_timeout(index, term);
                return;
            }
            // propose() returned None despite being leader (e.g. a one-change-in-flight
            // membership refusal): nothing landed.
            ProposeOutcome::NotLeader
        };
        // Answer immediately, queued as an engine SEND so it ships through the same encode +
        // PeerConn path as any other effect.
        effects
            .sends
            .push((from, RaftMsg::ForwardProposeResult { corr, outcome }));
    }

    /// Handle an inbound [`RaftMsg::ForwardProposeResult`] (HA-9): the leader answered a forward we
    /// sent. Complete and remove the matching pending one-shot so the originating
    /// [`NodeHandle::propose`] await resolves with the outcome. A `corr` we no longer hold (already
    /// timed out, or a duplicate result) is simply ignored.
    fn on_forward_result(&mut self, corr: u64, outcome: ProposeOutcome) {
        if let Some(ack) = self.pending_forwards.remove(&corr) {
            let _ = ack.send(outcome);
        }
    }

    /// Resolve parked propose acks after a step (HA-prod-commit-ack). Called once per
    /// event, AFTER the step's effects are drained, with the commit high-water this step
    /// reached (`committed_through`, `None` if commit did not advance). Two passes:
    ///
    /// 1. COMMITTED: every parked entry whose index is `<= committed_through` is now on a
    ///    majority. Fulfil its local ack with `Committed(index)` or ship its forwarded
    ///    `ForwardProposeResult`, and remove it.
    /// 2. FAILED: a parked entry that did NOT commit but can no longer commit HERE is
    ///    resolved `NotLeader` (the idempotent caller retries). That is true when
    ///    this node is no longer the leader (a step-down: it can no longer drive the entry
    ///    to commit), or the entry was OVERWRITTEN before committing (a different term now
    ///    occupies the index, or the index was truncated below the log's end) -- exactly the
    ///    overwrite the commit-on-append behaviour used to hide.
    ///
    /// Monotone + leak-free: an entry is removed the first time either pass settles it, so
    /// each ack fires exactly once and the maps never retain a settled entry.
    fn resolve_pending_commits(&mut self, committed_through: Option<u64>) {
        // Pass 1: COMMIT everything at-or-below the new high-water -- but ONLY if OUR entry
        // (the one we parked, identified by its term) is the entry that actually committed at
        // that index. A partition-heal can, in a SINGLE AppendEntries step, truncate our
        // uncommitted term-T entry, append a DIFFERENT entry there in a higher term, AND
        // advance commit past the index (when leader_commit covers it) -- all before this node
        // steps down. Acking Committed blindly would then report a FALSE commit for a proposal
        // that was discarded. So gate each pass-1 ack on `entry_overwritten`: if the index now
        // holds a different term, OUR proposal lost the index -> fail it `NotLeader` (the idempotent
        // caller retries); only the genuinely-still-ours entry acks `Committed(index)`.
        if let Some(hi) = committed_through {
            // Local proposals: split off the committed prefix [..=hi] and settle each.
            let mut committed = self.pending_commits.split_off(&(hi + 1));
            core::mem::swap(&mut committed, &mut self.pending_commits);
            for (index, pending) in committed {
                let _ = pending.ack.send(self.outcome(index, pending.term));
            }
            // Forwarded proposals: same term-gated settlement, shipped to the origin.
            let mut committed_fwd = self.pending_forward_results.split_off(&(hi + 1));
            core::mem::swap(&mut committed_fwd, &mut self.pending_forward_results);
            for (index, pending) in committed_fwd {
                let msg = RaftMsg::ForwardProposeResult {
                    corr: pending.corr,
                    outcome: self.outcome(index, pending.term),
                };
                self.send_to_peer(pending.origin, &msg);
            }
            // OPERATOR membership changes (HA-prod-membership): same term-gated settlement, resolved
            // to a MembershipOutcome. A genuinely-still-ours committed entry -> Committed(index); an
            // overwritten index -> NotLeader (our change lost the index; the idempotent operator
            // retries).
            let mut committed_member = self.pending_membership.split_off(&(hi + 1));
            core::mem::swap(&mut committed_member, &mut self.pending_membership);
            for (index, pending) in committed_member {
                let outcome = if self.entry_overwritten(index, pending.term) {
                    MembershipOutcome::NotLeader
                } else {
                    MembershipOutcome::Committed(index)
                };
                let _ = pending.ack.send(outcome);
            }
        }

        // Pass 2: FAIL anything that can no longer commit here (step-down or overwrite).
        let stepped_down = !self.raft.is_leader();
        // Collect the indices to fail first (cannot mutate the maps while iterating).
        let fail_local: Vec<u64> = self
            .pending_commits
            .iter()
            .filter(|&(&index, p)| stepped_down || self.entry_overwritten(index, p.term))
            .map(|(&index, _)| index)
            .collect();
        for index in fail_local {
            if let Some(pending) = self.pending_commits.remove(&index) {
                let _ = pending.ack.send(ProposeOutcome::NotLeader);
            }
        }
        let fail_fwd: Vec<u64> = self
            .pending_forward_results
            .iter()
            .filter(|&(&index, p)| stepped_down || self.entry_overwritten(index, p.term))
            .map(|(&index, _)| index)
            .collect();
        for index in fail_fwd {
            if let Some(pending) = self.pending_forward_results.remove(&index) {
                let msg = RaftMsg::ForwardProposeResult {
                    corr: pending.corr,
                    outcome: ProposeOutcome::NotLeader,
                };
                self.send_to_peer(pending.origin, &msg);
            }
        }
        // OPERATOR membership changes: a step-down or an overwrite of the uncommitted entry means it
        // can no longer commit HERE -> resolve NotLeader (the idempotent operator re-proposes).
        let fail_member: Vec<u64> = self
            .pending_membership
            .iter()
            .filter(|&(&index, p)| stepped_down || self.entry_overwritten(index, p.term))
            .map(|(&index, _)| index)
            .collect();
        for index in fail_member {
            if let Some(pending) = self.pending_membership.remove(&index) {
                let _ = pending.ack.send(MembershipOutcome::NotLeader);
            }
        }
    }

    /// What has become of the entry that was parked at `index` with `parked_term`, now that the log is committed
    /// that far.
    fn outcome(&self, index: u64, parked_term: u64) -> ProposeOutcome {
        if self.entry_overwritten(index, parked_term) {
            ProposeOutcome::NotLeader
        } else {
            ProposeOutcome::Committed(index)
        }
    }

    /// Whether the parked entry at `index` (appended in term `parked_term`) has been
    /// OVERWRITTEN before committing (HA-prod-commit-ack). True when the log no longer
    /// holds `parked_term` at `index`: a NEW leader put a different term there (a
    /// conflict truncation + re-append), or the index was truncated away entirely (the
    /// engine's `term_at` returns 0 past the log end / for a compacted index). A
    /// still-present entry reads back its own term, so this is false on the common path.
    /// Only meaningful for an index strictly above `commit_index` (a committed entry is
    /// resolved by pass 1 and removed, so it is never re-examined here).
    fn entry_overwritten(&self, index: u64, parked_term: u64) -> bool {
        self.raft.storage().term_at(index) != parked_term
    }

    /// Arm the bounded [`PROPOSE_COMMIT_TIMEOUT`] for a freshly parked propose at `index` (appended
    /// under `term`). On expiry it posts [`Event::ProposeCommitTimeout`], which resolves the entry
    /// `NotLeader` if it is still parked under the same term (HA-prod-commit-ack). Mirrors the
    /// [`FORWARD_TIMEOUT`] arming; the closed-inbox / already-resolved cases make the fire a harmless
    /// no-op.
    fn arm_propose_commit_timeout(&self, index: u64, term: u64) {
        let tx = self.inbox_tx.clone();
        let rt = self.rt.clone();
        self.rt.spawn_on_shard(async move {
            rt.timer(PROPOSE_COMMIT_TIMEOUT).await;
            let _ = tx.send(Event::ProposeCommitTimeout { index, term });
        });
    }

    /// Resolve a parked propose whose [`PROPOSE_COMMIT_TIMEOUT`] elapsed (HA-prod-commit-ack). If the
    /// entry at `index` is still parked under `term` (it did not commit, overwrite, or re-arm under a
    /// new term in the meantime) resolve it `NotLeader`: locally by acking that, or for a forward by
    /// shipping a `ForwardProposeResult` to the origin. A term mismatch / absent entry (already
    /// settled) is a no-op.
    fn on_propose_commit_timeout(&mut self, index: u64, term: u64) {
        if self
            .pending_commits
            .get(&index)
            .is_some_and(|p| p.term == term)
        {
            if let Some(pending) = self.pending_commits.remove(&index) {
                let _ = pending.ack.send(ProposeOutcome::NotLeader);
            }
        }
        if self
            .pending_forward_results
            .get(&index)
            .is_some_and(|p| p.term == term)
        {
            if let Some(pending) = self.pending_forward_results.remove(&index) {
                let msg = RaftMsg::ForwardProposeResult {
                    corr: pending.corr,
                    outcome: ProposeOutcome::NotLeader,
                };
                self.send_to_peer(pending.origin, &msg);
            }
        }
        // HA-prod-membership: a parked operator membership change that never committed (an isolated
        // minority leader) resolves NotLeader on the same bounded timeout, so the operator does not
        // hang for the whole partition.
        if self
            .pending_membership
            .get(&index)
            .is_some_and(|p| p.term == term)
        {
            if let Some(pending) = self.pending_membership.remove(&index) {
                let _ = pending.ack.send(MembershipOutcome::NotLeader);
            }
        }
    }

    /// Drain one step's [`Effects`]: arm/cancel timers first, then send messages
    /// (the engine's documented drain order). Timer ops update the per-token epoch
    /// and spawn a [`Runtime::timer`] future per `Set`; sends go to the peer's [`Link`].
    fn drain_effects(&mut self, effects: Effects) {
        for op in effects.timer_ops {
            match op {
                TimerOp::Set { token, after } => {
                    // Bump the token's epoch so any in-flight earlier fire is now
                    // stale, then spawn a timer that posts THIS epoch back when it
                    // elapses. The engine re-checks role/term on fire, but the epoch
                    // tag also prevents a re-armed election timeout from firing twice.
                    let generation = self.bump_timer_gen(token);
                    let tx = self.inbox_tx.clone();
                    let rt = self.rt.clone();
                    self.rt.spawn_on_shard(async move {
                        rt.timer(after).await;
                        // A closed inbox (the node stopped) makes this a no-op.
                        let _ = tx.send(Event::Timer { token, generation });
                    });
                }
                TimerOp::Cancel { token } => {
                    // Bump the epoch so any pending fire for this token is dropped on
                    // arrival; there is no live arm to schedule.
                    let _ = self.bump_timer_gen(token);
                }
            }
        }
        for (to, msg) in effects.sends {
            self.send_to_peer(to, &msg);
        }
    }

    /// Increment and return the current arm-epoch for `token`. A fired timer carrying
    /// an epoch below the current one is superseded and dropped by the run loop.
    fn bump_timer_gen(&mut self, token: u64) -> u64 {
        let generation = self.timer_gen.entry(token).or_insert(0);
        *generation += 1;
        *generation
    }

    /// Send `msg` to `to`. It goes its way in the background, and nobody hears whether it arrives:
    /// Raft says again whatever still matters.
    fn send_to_peer(&mut self, to: NodeId, msg: &RaftMsg) {
        let times = self.times_for(to, msg, self.contact.now());
        let Some(endpoint) = self.peers.get(&to) else {
            // Not a configured peer (e.g. a stray id); nothing to do.
            return;
        };
        let link = self
            .links
            .entry(to)
            .or_insert_with(|| Link::new(&self.rt, endpoint.clone(), self.security.clone()));
        // The RAFTMSG command: verb, OUR id as decimal, the encoded message bytes, the times.
        let self_id = self.raft.id().0.to_string();
        let encoded = encode_raft_msg(msg);
        let times = times.map(Times::to_bytes);
        let mut words: Vec<&[u8]> = vec![RAFTMSG, self_id.as_bytes(), &encoded];
        words.extend(times.as_ref().map(<[u8; Times::LEN]>::as_slice));
        link.send(encode_command(&words));
    }

    /// Publish a fresh [`Status`] snapshot from the live engine to the watch channel.
    fn publish_status(&self) {
        let status = Status {
            role: self.raft.role(),
            current_term: self.raft.current_term(),
            commit_index: self.raft.commit_index(),
            last_applied: self.raft.last_applied(),
            applied_count: self.raft.applied_count(),
            view: View::of(&self.raft),
            leader_id: self.raft.leader_id(),
        };
        let leader_before = self.status_tx.borrow().leader_id;
        if status.leader_id != leader_before {
            let term = status.current_term;
            match status.leader_id {
                Some(leader) if leader == self.raft.id() => {
                    tracing::info!(term, "raft: this node leads the cluster now");
                }
                Some(NodeId(leader)) => {
                    // As CLUSTER NODES shows it: these are the first 16 digits of the node's id.
                    let leader = format!("{leader:016x}");
                    tracing::info!(leader, term, "raft: another node leads the cluster now");
                }
                None => tracing::info!(term, "raft: this node knows of no leader any more"),
            }
        }
        // A send error means every reader dropped; the node can still run, so ignore.
        let _ = self.status_tx.send(status);
    }

    /// Publish a fresh [`ClusterConfig`] (voter + learner sets) to its watch channel
    /// (HA-prod-membership). Only sends when the config actually CHANGED (the watch's `send_if_modified`
    /// semantics via an equality check) so a quiet cluster does not churn the channel; the sets are
    /// small and cloned only on a real change. A send error (all readers dropped) is ignored.
    fn publish_config(&self) {
        let voters = self.raft.voters();
        let learners = self.raft.learners();
        // Avoid cloning the sets on every step: only publish when they differ from the last value.
        let changed = {
            let cur = self.config_tx.borrow();
            cur.voters != *voters || cur.learners != *learners
        };
        if changed {
            let _ = self.config_tx.send(ClusterConfig {
                voters: voters.clone(),
                learners: learners.clone(),
            });
        }
    }
}

/// The [`NodeId`] a membership change ADDS (an `AddVoter` / `AddLearner`), if any; `None` for a
/// removal or a promotion (the node is already known). Used by the run loop to register a
/// runtime-joined node's bus address before replicating to it.
fn added_node(change: &MembershipChange) -> Option<NodeId> {
    match *change {
        MembershipChange::AddVoter(n) | MembershipChange::AddLearner(n) => Some(n),
        MembershipChange::RemoveVoter(_)
        | MembershipChange::PromoteLearner(_)
        | MembershipChange::RemoveLearner(_) => None,
    }
}

// ---------------------------------------------------------------------------
// The RAFTMSG listener.
// ---------------------------------------------------------------------------

/// Serve the inbound `RAFTMSG` stream of `listener` into `inbox` until the process ends.
///
/// One dedicated listener per node. It accepts connections (each peer keeps one open
/// for its outbound sends) and, per connection, recv-loops: it parses RESP command
/// frames, and for each [`RAFTMSG`] it [`decode`]s the message, forwards an
/// [`Event::Inbound`] to the run loop's inbox, and replies `+OK`. A malformed frame or a
/// decode failure closes that connection (the peer reconnects); the listener keeps
/// accepting.
///
/// [`decode`]: decode_raft_msg
pub async fn run_listener<R>(rt: R, listener: R::Listener, inbox: mpsc::UnboundedSender<Event>)
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    run_listener_secure::<R>(rt, listener, inbox, None).await;
}

/// Like [`run_listener`] but applies the optional intra-cluster transport SECURITY (PROD-3): when
/// `security` is `Some`, every accepted connection is TLS-terminated (a rustls SERVER handshake) and
/// the peer's shared secret is verified BEFORE any `RAFTMSG` is read; a plaintext dialer to a TLS
/// port or a peer without the secret fails the handshake and is dropped. When `None`, this is
/// byte-identical to the plaintext listener.
///
/// The secure path needs the accepted stream to be a tokio `TcpStream` (the production
/// `TokioRuntime::Stream`), expressed by the `Into<TcpStream>` bound; the deterministic-simulation
/// runtimes never carry security (they drive the pure engine, not this transport).
pub async fn run_listener_secure<R>(
    rt: R,
    listener: R::Listener,
    inbox: mpsc::UnboundedSender<Event>,
    security: Option<ironcache_clusterbus::ClusterSecurity>,
) where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    let mut trouble = links::Trouble::default();
    loop {
        let stream = match rt.accept(&listener).await {
            Ok((stream, _peer)) => stream,
            Err(why) => {
                // There are too many open files, for example. That can be better again in a moment, and
                // without this listener the node would be cut off from the others until its next start.
                let why = why.to_string();
                if trouble.note(&why) {
                    tracing::warn!(
                        why,
                        "raft cluster-bus: can't take the connection of another node"
                    );
                }
                rt.timer(links::PAUSE).await;
                continue;
            }
        };
        trouble.end();
        // Each connection is served on its own shard-local task so a slow or stuck
        // peer cannot block accepting the others.
        let rt2 = rt.clone();
        let inbox2 = inbox.clone();
        let security2 = security.clone();
        rt.spawn_on_shard(async move {
            // SECURITY (PROD-3): wrap the accepted stream. When configured, the rustls SERVER
            // handshake + the shared-secret verification run here, BEFORE serve_conn reads a single
            // RAFTMSG byte: a peer that cannot complete the secure handshake never reaches the
            // command path (it cannot forge consensus). The wrap is bounded (handshake timeout); a
            // failure drops the connection (the peer reconnects).
            let bus = match security2 {
                None => ironcache_clusterbus::BusStream::<R>::Runtime(stream),
                #[cfg(feature = "tls")]
                Some(sec) => match sec.accept(stream.into()).await {
                    Ok(secure) => ironcache_clusterbus::BusStream::<R>::Secure(secure),
                    Err(e) => {
                        // A failed TLS / secret handshake: drop the connection. Logged loudly so an
                        // operator sees a rejected (possibly hostile, or misconfigured) peer.
                        tracing::warn!(
                            "raft cluster-bus: rejected inbound peer (secure handshake): {e}"
                        );
                        return;
                    }
                },
                #[cfg(not(feature = "tls"))]
                Some(_) => ironcache_clusterbus::BusStream::<R>::Runtime(stream),
            };
            serve_conn::<R>(&rt2, bus, &inbox2).await;
        });
    }
}

/// Serve one accepted connection: decode `RAFTMSG` commands, feed [`Event::Inbound`]
/// to the inbox, reply `+OK`. Returns when the peer closes or sends a malformed /
/// undecodable frame. Reads / writes through [`ironcache_clusterbus::BusStream`] so the
/// plaintext and the secure (TLS / secret) transports share one serve loop.
async fn serve_conn<R>(
    rt: &R,
    mut stream: ironcache_clusterbus::BusStream<R>,
    inbox: &mpsc::UnboundedSender<Event>,
) where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
{
    let mut pending: Vec<u8> = Vec::new();
    loop {
        // Try to parse a complete command out of what we already have.
        match parse_raftmsg_command(&pending) {
            Ok(Some((from, msg, times, consumed))) => {
                pending.drain(..consumed);
                // Forward to the run loop; a closed inbox means the node stopped.
                if inbox.send(Event::Inbound { from, msg, times }).is_err() {
                    return;
                }
                // Acknowledge it: the sender waits for that before it sends more, and takes a
                // node that confirms nothing for one that is gone.
                let ok = b"+OK\r\n".to_vec();
                if stream.send(rt, ok).await.is_err() {
                    return;
                }
                // Loop to parse any further buffered commands before reading again.
                continue;
            }
            Ok(None) => {}     // need more bytes
            Err(()) => return, // malformed frame: drop the connection
        }

        // Need more bytes: read another chunk, appending to `pending`.
        let taken = core::mem::take(&mut pending);
        match stream.recv(rt, taken).await {
            Ok(res) => {
                if res.n == 0 {
                    return; // peer closed
                }
                pending = res.buf;
            }
            Err(_) => return,
        }
    }
}

/// A parsed `RAFTMSG` command: the sending peer id, the decoded message, what the peer
/// says about the time, and the number of bytes the command occupied in the buffer.
type ParsedRaftMsg = (NodeId, ironcache_raft::RaftMsg, Option<Times>, usize);

/// Try to parse one [`RAFTMSG`] command from `buf`.
///
/// Returns `Ok(Some((from, msg, times, consumed)))` when a full, well-formed RAFTMSG command
/// is present (with the byte length it occupied), `Ok(None)` when more bytes are
/// needed, and `Err(())` for a framing error or a command that is not a decodable
/// RAFTMSG (a non-array, a wrong verb / arity, a non-numeric sender id, or bytes that
/// do not [`decode`] to a `RaftMsg`).
///
/// [`decode`]: decode_raft_msg
fn parse_raftmsg_command(buf: &[u8]) -> Result<Option<ParsedRaftMsg>, ()> {
    let Some((args, consumed)) = parse_command_array(buf)? else {
        return Ok(None);
    };
    // The verb, the sender id, the encoded message, and perhaps the times.
    if !(3..=4).contains(&args.len()) || !args[0].eq_ignore_ascii_case(RAFTMSG) {
        return Err(());
    }
    let from_id: u64 = core::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(())?;
    let msg = decode_raft_msg(&args[2]).ok_or(())?;
    let times = args.get(3).and_then(|times| Times::from_bytes(times));
    Ok(Some((NodeId(from_id), msg, times, consumed)))
}

/// A parsed RESP command: its bulk-string args plus the number of bytes it occupied.
type ParsedCommand = (Vec<Vec<u8>>, usize);

/// Parse one RESP array-of-bulk-strings command (`*N\r\n$len\r\narg\r\n...`) from
/// `buf`, the request shape [`ironcache_clusterbus`] encodes.
///
/// Returns the decoded args plus the bytes consumed, or `Ok(None)` if the command is
/// not yet fully buffered, or `Err(())` on a malformed frame. This is the inbound
/// counterpart to the bus's outbound `encode_command`; the bus crate only ships a
/// REPLY decoder, so the request decoder lives here with its consumer.
fn parse_command_array(buf: &[u8]) -> Result<Option<ParsedCommand>, ()> {
    if buf.is_empty() {
        return Ok(None);
    }
    if buf[0] != b'*' {
        return Err(());
    }
    let mut pos = 0usize;
    let Some((count, next)) = read_int_line(buf, pos)? else {
        return Ok(None);
    };
    pos = next;
    let count = usize::try_from(count).map_err(|_| ())?;
    let mut args = Vec::with_capacity(count.min(16));
    for _ in 0..count {
        // Each arg is a bulk string: `$len\r\n<bytes>\r\n`.
        match buf.get(pos) {
            Some(b'$') => {}
            Some(_) => return Err(()),
            None => return Ok(None),
        }
        let Some((len, next)) = read_int_line(buf, pos)? else {
            return Ok(None);
        };
        let len = usize::try_from(len).map_err(|_| ())?;
        // FRAME BOUND (PROD-3, memory-DoS fix): reject a per-arg length over the cluster frame cap
        // BEFORE waiting for / allocating the body. The length is attacker-controlled (a forged
        // RAFTMSG frame), and without this an over-cap `$<huge>\r\n` header drives `pending` to grow
        // unboundedly as `serve_conn` keeps reading to satisfy the claimed body length, OOMing the
        // node. A real RAFTMSG (an AppendEntries batch of small log entries) is far under the cap.
        // Enforced on the (default) plaintext path too: it is a parser-correctness fix, not a TLS
        // feature, so a plaintext cluster is hardened against the DoS as well.
        if len > ironcache_runtime::MAX_CLUSTER_FRAME_LEN {
            return Err(());
        }
        let body_start = next;
        let body_end = body_start.checked_add(len).ok_or(())?;
        let crlf_end = body_end.checked_add(2).ok_or(())?;
        if buf.len() < crlf_end {
            return Ok(None);
        }
        if &buf[body_end..crlf_end] != b"\r\n" {
            return Err(());
        }
        args.push(buf[body_start..body_end].to_vec());
        pos = crlf_end;
    }
    Ok(Some((args, pos)))
}

/// Read a `<prefix-char><int>\r\n` header line starting at `start` (the prefix char
/// is already validated by the caller), returning the parsed integer and the index
/// just past the `\r\n`, or `Ok(None)` if the line is not yet complete.
fn read_int_line(buf: &[u8], start: usize) -> Result<Option<(i64, usize)>, ()> {
    // The prefix char is at `start`; the number runs to the next CRLF.
    let rest = &buf[start + 1..];
    let Some(rel) = rest.windows(2).position(|w| w == b"\r\n") else {
        return Ok(None);
    };
    let line = &rest[..rel];
    let n: i64 = core::str::from_utf8(line)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(())?;
    // Absolute index just past the CRLF: start + 1 (prefix) + rel + 2 (CRLF).
    Ok(Some((n, start + 1 + rel + 2)))
}

// ---------------------------------------------------------------------------
// A recording state machine, for the loopback convergence proof.
// ---------------------------------------------------------------------------

/// A [`StateMachine`] that RECORDS every applied entry, so the loopback integration
/// test can assert all nodes converged to the SAME committed sequence.
///
/// 4a proves the transport plus consensus over real TCP; the convergence witness is
/// "every node applied the identical `(index, payload)` list in order". This machine
/// keeps that list internally AND mirrors each applied entry down an optional
/// [`mpsc`] channel, so an OUTSIDE observer (the test) can watch a node's apply
/// stream WITHOUT reaching into the run loop that owns the engine. (The internal
/// `Vec` is unreachable once the engine is moved into the run loop; the channel is
/// how applied entries escape the single-writer task.) The real
/// `SlotMap`-projecting config state machine belongs to a later slice (when `serve`
/// consumes the adapter); here we only need a deterministic record of what committed.
#[derive(Debug, Default)]
pub struct RecordingSm {
    /// Every applied entry, in apply (ascending index) order (the in-task record).
    applied: Vec<LogEntry>,
    /// An optional mirror sink: each applied entry is also sent here so an external
    /// observer can collect the converged sequence. `None` means record-only.
    sink: Option<mpsc::UnboundedSender<LogEntry>>,
}

impl RecordingSm {
    /// A fresh recorder that keeps an internal record only (no external mirror).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A recorder that ALSO mirrors every applied entry down `sink`, so an external
    /// observer (a test) can collect the applied sequence as the run loop applies it.
    #[must_use]
    pub fn with_sink(sink: mpsc::UnboundedSender<LogEntry>) -> Self {
        RecordingSm {
            applied: Vec::new(),
            sink: Some(sink),
        }
    }

    /// The applied entries, in order (for in-process inspection).
    #[must_use]
    pub fn applied(&self) -> &[LogEntry] {
        &self.applied
    }
}

impl StateMachine for RecordingSm {
    fn apply(&mut self, entry: &LogEntry) {
        self.applied.push(entry.clone());
        if let Some(sink) = &self.sink {
            // Best-effort mirror: a closed sink (observer gone) just drops it.
            let _ = sink.send(entry.clone());
        }
    }

    fn snapshot(&self) -> Vec<u8> {
        // HA-3c: the loopback recorder's whole applied state is the COUNT of entries it has
        // applied (the convergence witness is the apply sequence, which the test collects via
        // the sink). Serialize that count little-endian so a node restored from a snapshot
        // resumes a consistent apply WATERMARK; the per-entry record is a test artifact that
        // does not survive compaction (compaction is opt-in via the config and this test SM is
        // only used by the loopback proof, which does not exercise it).
        (self.applied.len() as u64).to_le_bytes().to_vec()
    }

    fn restore(&mut self, _data: &[u8]) {
        // HA-3c: restore by clearing the recorded sequence (the snapshot subsumes it). The
        // count is implicit in the cleared-then-replayed tail; the recorder does not need to
        // reconstruct the pre-snapshot entries (it never serialized them), so this is a clear.
        self.applied.clear();
    }
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::BTreeSet;
    use std::net::SocketAddr;
    use std::rc::Rc;

    use ironcache_raft::{ConfigCmd, FoundingNode, MembershipChange, RaftMsg};

    /// A single round-trip assertion: encode then decode must reproduce the input
    /// byte-for-byte (PartialEq over the whole `RaftMsg`).
    fn assert_round_trips(msg: &RaftMsg) {
        let bytes = encode_raft_msg(msg);
        let decoded = decode_raft_msg(&bytes)
            .unwrap_or_else(|| panic!("decode failed for {msg:?} (encoded {bytes:?})"));
        assert_eq!(&decoded, msg, "round-trip mismatch for {msg:?}");
    }

    /// THE codec gate: every `RaftMsg` variant survives encode -> decode unchanged,
    /// including an `AppendEntries` carrying several `LogEntry` of each `EntryPayload`
    /// kind (Noop, Bytes, and every `ConfigCmd` shape inside a Config payload). The
    /// wire codec is the one place that can silently corrupt consensus, so this
    /// exercises the full surface, not just the scalar messages.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn codec_round_trips_every_raftmsg_variant() {
        // RequestVote.
        assert_round_trips(&RaftMsg::RequestVote {
            term: 7,
            candidate: NodeId(42),
            last_log_index: 99,
            last_log_term: 6,
        });
        // RequestVote at the zero-edges (empty-log sentinel, node 0).
        assert_round_trips(&RaftMsg::RequestVote {
            term: 0,
            candidate: NodeId(0),
            last_log_index: 0,
            last_log_term: 0,
        });

        // RequestVoteResp, both polarities.
        assert_round_trips(&RaftMsg::RequestVoteResp {
            term: 3,
            vote_granted: true,
        });
        assert_round_trips(&RaftMsg::RequestVoteResp {
            term: u64::MAX,
            vote_granted: false,
        });

        // PROD-9 Pre-Vote: PreVote (mirrors RequestVote) + PreVoteResp (both polarities).
        assert_round_trips(&RaftMsg::PreVote {
            term: 7,
            candidate: NodeId(2),
            last_log_index: 42,
            last_log_term: 6,
        });
        assert_round_trips(&RaftMsg::PreVote {
            term: u64::MAX,
            candidate: NodeId(u64::MAX),
            last_log_index: u64::MAX,
            last_log_term: u64::MAX,
        });
        assert_round_trips(&RaftMsg::PreVoteResp {
            term: 7,
            vote_granted: true,
        });
        assert_round_trips(&RaftMsg::PreVoteResp {
            term: u64::MAX,
            vote_granted: false,
        });

        // AppendEntriesResp, both polarities + a large match_index.
        assert_round_trips(&RaftMsg::AppendEntriesResp {
            term: 11,
            success: true,
            match_index: 12_345,
        });
        assert_round_trips(&RaftMsg::AppendEntriesResp {
            term: 11,
            success: false,
            match_index: u64::MAX,
        });

        // Propose with each payload kind.
        assert_round_trips(&RaftMsg::Propose {
            payload: EntryPayload::Noop,
        });
        assert_round_trips(&RaftMsg::Propose {
            payload: EntryPayload::Bytes(vec![]),
        });
        assert_round_trips(&RaftMsg::Propose {
            payload: EntryPayload::Bytes(vec![0, 1, 2, 255, 254, 13, 10]),
        });

        // AppendEntries: empty (a heartbeat).
        assert_round_trips(&RaftMsg::AppendEntries {
            term: 5,
            leader: NodeId(2),
            prev_log_index: 4,
            prev_log_term: 5,
            entries: vec![],
            leader_commit: 4,
        });

        // HA-9 ForwardPropose: a follower hands the leader a proposal. Cover each
        // payload kind + the zero/large corr edges.
        assert_round_trips(&RaftMsg::ForwardPropose {
            corr: 0,
            payload: EntryPayload::Noop,
        });
        assert_round_trips(&RaftMsg::ForwardPropose {
            corr: u64::MAX,
            payload: EntryPayload::Bytes(vec![0, 1, 2, 255, 13, 10]),
        });
        assert_round_trips(&RaftMsg::ForwardPropose {
            corr: 7,
            payload: EntryPayload::Config(ConfigCmd::FailOver {
                from: "abababababababababababababababababababab".to_owned(),
                to: "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd".to_owned(),
                run: None,
                on_its_own: true,
            }),
        });

        // HA-9 ForwardProposeResult: every outcome + the zero/large edges must
        // round-trip byte-for-byte.
        for (corr, outcome) in [
            (7, ProposeOutcome::Committed(42)),
            (u64::MAX, ProposeOutcome::Committed(0)),
            (0, ProposeOutcome::NotLeader),
            (1, ProposeOutcome::TooEarly(Duration::from_nanos(1))),
            (2, ProposeOutcome::TooEarly(Duration::from_secs(3600))),
        ] {
            assert_round_trips(&RaftMsg::ForwardProposeResult { corr, outcome });
        }

        // AppendEntries: a vector with a LogEntry of EVERY payload kind, including
        // every ConfigCmd shape inside a Config payload. This is the field most
        // likely to be mis-framed, so cover the whole payload taxonomy here.
        assert_round_trips(&RaftMsg::AppendEntries {
            term: 8,
            leader: NodeId(3),
            prev_log_index: 4,
            prev_log_term: 5,
            entries: every_payload_kind_entries(),
            leader_commit: 11,
        });

        // HA-3c / PROD-9 InstallSnapshot: empty data, a typical config-snapshot blob
        // (arbitrary bytes incl. zero / CRLF / 0xFF), and the zero/large index/term edges,
        // plus the PROD-9 chunk fields (offset, done at both true/false), all round-trip
        // byte-for-byte (the snapshot data is the field most likely to be mis-framed, so
        // cover the length-prefixed blob edges).
        assert_round_trips(&RaftMsg::InstallSnapshot {
            term: 0,
            leader_id: NodeId(0),
            last_included_index: 0,
            last_included_term: 0,
            offset: 0,
            data: vec![],
            // A zero-length snapshot installs in one empty `done` chunk.
            done: true,
            // HA-3d: empty config baseline (a static / pre-membership cluster).
            voters: BTreeSet::new(),
            learners: BTreeSet::new(),
        });
        assert_round_trips(&RaftMsg::InstallSnapshot {
            term: 12,
            leader_id: NodeId(4),
            last_included_index: 9_001,
            last_included_term: 11,
            // A NON-final chunk at a non-zero offset (done == false).
            offset: 256 * 1024,
            data: vec![0, 1, 2, 255, 254, 13, 10, 0, 42],
            done: false,
            // HA-3d: a populated config baseline (voters + a learner) round-trips too.
            voters: [NodeId(1), NodeId(4), NodeId(7)].into_iter().collect(),
            learners: [NodeId(9)].into_iter().collect(),
        });
        assert_round_trips(&RaftMsg::InstallSnapshot {
            term: u64::MAX,
            leader_id: NodeId(u64::MAX),
            last_included_index: u64::MAX,
            last_included_term: u64::MAX,
            offset: u64::MAX,
            data: vec![7; 128],
            done: true,
            voters: [NodeId(0), NodeId(u64::MAX)].into_iter().collect(),
            learners: BTreeSet::new(),
        });

        // HA-3c / PROD-9 InstallSnapshotResp: the term, the echoed last_included_index
        // (Figure 13), the `installed` flag, and the `next_offset`, at the zero and large
        // edges and both installed states.
        assert_round_trips(&RaftMsg::InstallSnapshotResp {
            term: 0,
            last_included_index: 0,
            installed: false,
            next_offset: 0,
        });
        assert_round_trips(&RaftMsg::InstallSnapshotResp {
            term: u64::MAX,
            last_included_index: u64::MAX,
            installed: true,
            next_offset: u64::MAX,
        });
        assert_round_trips(&RaftMsg::InstallSnapshotResp {
            term: 7,
            last_included_index: 9_001,
            installed: false,
            next_offset: 256 * 1024,
        });
    }

    /// A log-entry vector exercising every [`EntryPayload`] shape, including every
    /// [`ConfigCmd`] variant inside a `Config` payload. Factored out of the round-trip
    /// test so each stays under the line cap and the payload taxonomy is named once.
    // A flat builder enumerating one entry per payload/ConfigCmd shape; it is intentionally long
    // (it names the whole taxonomy in one place) and grows by one block per new variant.
    #[allow(clippy::too_many_lines)]
    fn every_payload_kind_entries() -> Vec<LogEntry> {
        let founding_node = |digit: &str, port, slots: &[[u16; 2]]| FoundingNode {
            id: digit.repeat(40),
            host: format!("node-{digit}.example"),
            port,
            slots: slots.to_vec(),
        };
        vec![
            LogEntry {
                term: 5,
                index: 5,
                payload: EntryPayload::Noop,
            },
            LogEntry {
                term: 5,
                index: 6,
                payload: EntryPayload::Bytes(b"opaque-client-command".to_vec()),
            },
            LogEntry {
                term: 5,
                index: 7,
                payload: EntryPayload::Config(ConfigCmd::AddNode {
                    id: "1111111111111111111111111111111111111111".to_owned(),
                    host: "10.0.0.7".to_owned(),
                    port: 6379,
                }),
            },
            LogEntry {
                term: 6,
                index: 8,
                payload: EntryPayload::Config(ConfigCmd::RemoveNode {
                    id: "2222222222222222222222222222222222222222".to_owned(),
                }),
            },
            LogEntry {
                term: 6,
                index: 9,
                payload: EntryPayload::Config(ConfigCmd::SetSlotOwner {
                    slot: 16_383,
                    node: "3333333333333333333333333333333333333333".to_owned(),
                }),
            },
            LogEntry {
                term: 7,
                index: 10,
                payload: EntryPayload::Config(ConfigCmd::AssignSlots {
                    node: "4444444444444444444444444444444444444444".to_owned(),
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                }),
            },
            LogEntry {
                term: 7,
                index: 11,
                payload: EntryPayload::Config(ConfigCmd::AssignSlots {
                    // An empty slot list is a valid (if degenerate) batch.
                    node: "5555555555555555555555555555555555555555".to_owned(),
                    slots: vec![],
                }),
            },
            LogEntry {
                term: 8,
                index: 12,
                payload: EntryPayload::Config(ConfigCmd::SetConfigEpoch(u64::MAX)),
            },
            LogEntry {
                term: 8,
                index: 13,
                payload: EntryPayload::Config(ConfigCmd::AssignReplica {
                    node: "6666666666666666666666666666666666666666".to_owned(),
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                }),
            },
            LogEntry {
                term: 8,
                index: 14,
                payload: EntryPayload::Config(ConfigCmd::AssignReplica {
                    // An empty replica slot list is a valid (if degenerate) batch.
                    node: "7777777777777777777777777777777777777777".to_owned(),
                    slots: vec![],
                }),
            },
            LogEntry {
                term: 9,
                index: 15,
                payload: EntryPayload::Config(ConfigCmd::PromoteReplica {
                    // The slots-then-node wire shape must round-trip byte-for-byte.
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                    new_primary: "8888888888888888888888888888888888888888".to_owned(),
                }),
            },
            LogEntry {
                term: 9,
                index: 16,
                payload: EntryPayload::Config(ConfigCmd::PromoteReplica {
                    // An empty promotion slot list is a valid (if degenerate) batch.
                    slots: vec![],
                    new_primary: "9999999999999999999999999999999999999999".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 17,
                payload: EntryPayload::Config(ConfigCmd::SetSlotMigrating {
                    // HA-6: slot-then-node wire shape must round-trip byte-for-byte (incl. the
                    // boundary slot 16383).
                    slot: 16_383,
                    dest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 18,
                payload: EntryPayload::Config(ConfigCmd::SetSlotImporting {
                    // HA-6: slot-then-src-then-dest wire shape must round-trip byte-for-byte; the
                    // distinct src/dest ids prove both string fields decode in order.
                    slot: 0,
                    src: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                    dest: "cccccccccccccccccccccccccccccccccccccccc".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 19,
                payload: EntryPayload::Config(ConfigCmd::SetSlotStable { slot: 8192 }),
            },
            LogEntry {
                term: 10,
                index: 20,
                payload: EntryPayload::Config(ConfigCmd::UnassignSlots {
                    // The inverse of AssignSlots: a length-prefixed slot list with NO node string
                    // must round-trip byte-for-byte (incl. the boundary slot 16383).
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                }),
            },
            LogEntry {
                term: 10,
                index: 21,
                payload: EntryPayload::Config(ConfigCmd::UnassignSlots {
                    // An empty UN-assign slot list is a valid (if degenerate) batch.
                    slots: vec![],
                }),
            },
            // Two ids each: different ones, so that a mix-up would show.
            LogEntry {
                term: 10,
                index: 22,
                payload: EntryPayload::Config(ConfigCmd::SetPrimary {
                    node: "dddddddddddddddddddddddddddddddddddddddd".to_owned(),
                    primary: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 23,
                payload: EntryPayload::Config(ConfigCmd::FailOver {
                    from: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
                    to: "dddddddddddddddddddddddddddddddddddddddd".to_owned(),
                    run: Some(u64::MAX - 7),
                    on_its_own: false,
                }),
            },
            LogEntry {
                term: 10,
                index: 24,
                payload: EntryPayload::Config(ConfigCmd::Serves {
                    node: "dddddddddddddddddddddddddddddddddddddddd".to_owned(),
                    run: 1 << 40,
                }),
            },
            LogEntry {
                term: 10,
                index: 25,
                payload: EntryPayload::Config(ConfigCmd::Form {
                    // Nodes with several ranges of slots, with one and with none.
                    nodes: vec![
                        founding_node("a", 6379, &[[0, 100], [102, 16_383]]),
                        founding_node("b", 6380, &[]),
                        founding_node("c", 65_535, &[[101, 101]]),
                    ],
                }),
            },
            LogEntry {
                term: 10,
                index: 26,
                payload: EntryPayload::Config(ConfigCmd::Form { nodes: vec![] }),
            },
            // HA-3d: a LogEntry of every MembershipChange shape inside a ConfigChange
            // payload, exercising the new wire discriminant + the one-NodeId tail.
            LogEntry {
                term: 11,
                index: 26,
                payload: EntryPayload::ConfigChange(MembershipChange::AddVoter(NodeId(5))),
            },
            LogEntry {
                term: 11,
                index: 27,
                payload: EntryPayload::ConfigChange(MembershipChange::RemoveVoter(NodeId(3))),
            },
            LogEntry {
                term: 12,
                index: 28,
                payload: EntryPayload::ConfigChange(MembershipChange::AddLearner(NodeId(8))),
            },
            LogEntry {
                term: 12,
                index: 29,
                payload: EntryPayload::ConfigChange(MembershipChange::PromoteLearner(NodeId(8))),
            },
            LogEntry {
                term: 12,
                index: 30,
                payload: EntryPayload::ConfigChange(MembershipChange::RemoveLearner(NodeId(8))),
            },
        ]
    }

    /// Decode rejects malformed input rather than panicking or fabricating a message:
    /// an unknown discriminant, a truncated frame, and trailing garbage after a
    /// complete message all yield `None`.
    #[test]
    fn decode_rejects_malformed_input() {
        // Empty buffer.
        assert!(decode_raft_msg(&[]).is_none());
        // Unknown message discriminant.
        assert!(decode_raft_msg(&[0xFF]).is_none());
        // A RequestVoteResp truncated mid-term (needs 8 term bytes + 1 flag).
        assert!(decode_raft_msg(&[2, 1, 2, 3]).is_none());
        // A valid message with one extra trailing byte must be rejected.
        let mut bytes = encode_raft_msg(&RaftMsg::RequestVoteResp {
            term: 1,
            vote_granted: true,
        });
        bytes.push(0);
        assert!(decode_raft_msg(&bytes).is_none());
    }

    /// The inbound RESP command parser round-trips the bus's outbound encoding: an
    /// encoded RAFTMSG command parses back to the same (from, msg), with the exact
    /// byte length consumed and the empty / partial buffers handled as "need more".
    #[test]
    fn raftmsg_command_parses_what_the_bus_encodes() {
        let msg = RaftMsg::AppendEntries {
            term: 9,
            leader: NodeId(2),
            prev_log_index: 3,
            prev_log_term: 9,
            entries: vec![LogEntry {
                term: 9,
                index: 4,
                payload: EntryPayload::Bytes(b"x".to_vec()),
            }],
            leader_commit: 3,
        };
        let encoded = encode_raft_msg(&msg);
        // Build the RESP array exactly as the bus's encode_command would for
        // ["RAFTMSG", "2", <encoded>].
        let from = b"2";
        let mut frame = Vec::new();
        frame.extend_from_slice(b"*3\r\n");
        frame.extend_from_slice(format!("${}\r\n", RAFTMSG.len()).as_bytes());
        frame.extend_from_slice(RAFTMSG);
        frame.extend_from_slice(b"\r\n");
        frame.extend_from_slice(format!("${}\r\n", from.len()).as_bytes());
        frame.extend_from_slice(from);
        frame.extend_from_slice(b"\r\n");
        frame.extend_from_slice(format!("${}\r\n", encoded.len()).as_bytes());
        frame.extend_from_slice(&encoded);
        frame.extend_from_slice(b"\r\n");

        // A partial frame needs more bytes.
        assert_eq!(parse_raftmsg_command(&frame[..frame.len() - 3]), Ok(None));

        let parsed = parse_raftmsg_command(&frame).expect("well-formed frame");
        assert_eq!(parsed, Some((NodeId(2), msg.clone(), None, frame.len())));

        // With the times. A later version may say more there, and what is too short says nothing.
        let times = Times {
            sent: Some(u64::MAX),
            is_well: true,
            known: None,
            patience: Duration::from_secs(5),
        };
        let exact = times.to_bytes();
        let more = [&exact[..], b"and more"].concat();
        let words: [(&[u8], Option<Times>); 3] =
            [(&exact, Some(times)), (&more, Some(times)), (b"less", None)];
        for (word, times) in words {
            let frame = encode_command(&[RAFTMSG, from, &encoded, word]);
            let parsed = parse_raftmsg_command(&frame).expect("well-formed frame");
            assert_eq!(parsed, Some((NodeId(2), msg.clone(), times, frame.len())));
        }
        let frame = encode_command(&[RAFTMSG, from, &encoded, &more, &more]);
        assert_eq!(parse_raftmsg_command(&frame), Err(()));
    }

    /// PROD-3 FRAME BOUND: a RAFTMSG frame whose per-arg length header claims MORE than
    /// `MAX_CLUSTER_FRAME_LEN` is REJECTED (`Err`) at parse time, BEFORE the body is awaited /
    /// allocated -- so a forged huge length cannot drive an unbounded buffer growth (memory DoS).
    /// A length AT the cap is still accepted (so the bound never rejects a legitimate frame).
    #[test]
    fn raftmsg_frame_over_the_length_cap_is_rejected() {
        let over = ironcache_runtime::MAX_CLUSTER_FRAME_LEN + 1;
        // A well-formed array header, then a bulk-string arg claiming an over-cap body length. Only
        // the HEADER bytes are present (no body): without the cap the parser would return Ok(None)
        // "need more bytes" and the serve loop would keep reading to satisfy the huge length. With
        // the cap it is rejected immediately as Err (the connection is dropped).
        let mut frame = Vec::new();
        frame.extend_from_slice(b"*3\r\n");
        frame.extend_from_slice(format!("${}\r\n", RAFTMSG.len()).as_bytes());
        frame.extend_from_slice(RAFTMSG);
        frame.extend_from_slice(b"\r\n");
        frame.extend_from_slice(b"$1\r\n2\r\n");
        frame.extend_from_slice(format!("${over}\r\n").as_bytes());
        assert_eq!(
            parse_raftmsg_command(&frame),
            Err(()),
            "an over-cap per-arg length must be rejected, not awaited (memory DoS)"
        );

        // A length AT the cap (the body not yet present) is NOT rejected by the cap -- it is a
        // legitimate (if large) frame, so the parser asks for more bytes rather than erroring.
        let at = ironcache_runtime::MAX_CLUSTER_FRAME_LEN;
        let mut ok_frame = Vec::new();
        ok_frame.extend_from_slice(b"*3\r\n");
        ok_frame.extend_from_slice(format!("${}\r\n", RAFTMSG.len()).as_bytes());
        ok_frame.extend_from_slice(RAFTMSG);
        ok_frame.extend_from_slice(b"\r\n");
        ok_frame.extend_from_slice(b"$1\r\n2\r\n");
        ok_frame.extend_from_slice(format!("${at}\r\n").as_bytes());
        assert_eq!(
            parse_raftmsg_command(&ok_frame),
            Ok(None),
            "a length AT the cap is legitimate; the parser must ask for more bytes, not reject"
        );
    }

    /// PROD-9: every chunked InstallSnapshot frame is WELL UNDER the cluster-bus max-frame
    /// length. The default chunk size is the snapshot-byte budget per frame; the encoded frame
    /// adds only fixed scalar/blob framing on top, so a worst-case full chunk frame is the chunk
    /// size plus a tiny constant -- many orders of magnitude below the bound. This is the whole
    /// point of chunking: a multi-hundred-MB snapshot ships as many small frames, never one giant
    /// one that approaches (or exceeds) the bound.
    #[test]
    fn chunked_install_snapshot_chunk_is_well_under_the_frame_bound() {
        use std::collections::BTreeSet;

        use ironcache_raft::{DEFAULT_SNAPSHOT_CHUNK_BYTES, NodeId, RaftMsg};

        // The default chunk size is comfortably below the bound (with vast headroom). A
        // compile-time check (both sides are consts): the chunk budget is well under the frame cap.
        const {
            assert!(
                DEFAULT_SNAPSHOT_CHUNK_BYTES < ironcache_runtime::MAX_CLUSTER_FRAME_LEN / 1024,
                "the default chunk size must leave huge headroom under the bus frame bound"
            );
        }

        // A worst-case full-size chunk frame: a max-size data payload plus the (tiny) fixed
        // framing. The encoded bytes must be a small constant over the chunk size, and far below
        // the frame bound.
        let chunk = vec![0xABu8; DEFAULT_SNAPSHOT_CHUNK_BYTES];
        let encoded = encode_raft_msg(&RaftMsg::InstallSnapshot {
            term: u64::MAX,
            leader_id: NodeId(u64::MAX),
            last_included_index: u64::MAX,
            last_included_term: u64::MAX,
            offset: u64::MAX,
            data: chunk,
            done: false,
            voters: [NodeId(1), NodeId(2), NodeId(3)].into_iter().collect(),
            learners: BTreeSet::new(),
        });
        assert!(
            encoded.len() < DEFAULT_SNAPSHOT_CHUNK_BYTES + 1024,
            "the encoded chunk frame is the chunk size plus only a small fixed framing overhead"
        );
        assert!(
            encoded.len() < ironcache_runtime::MAX_CLUSTER_FRAME_LEN,
            "every chunked InstallSnapshot frame is under the cluster-bus max-frame length"
        );
    }

    // -- HA-prod-commit-ack: the adapter pending_commits resolution -----------
    //
    // These drive the adapter's PARK-then-RESOLVE logic directly (no run loop / real
    // election needed), proving the propose ack resolves on TRUE COMMIT, fails NotLeader
    // on overwrite / step-down, and never leaks. They exercise the engine through the same
    // entry points the run loop uses (on_local_propose / resolve_pending_commits), on a
    // throwaway tokio runtime for the timers that they start.

    use ironcache_raft::{ELECTION_TIMEOUT, MemStorage, RaftConfig, RaftNode, Role};
    use ironcache_runtime::{RecvResult, TokioRuntime};

    /// Build an adapter node over a 1-voter cluster (so it can self-elect deterministically
    /// without peers), with a no-peer address map (no real I/O needed for the local-ack
    /// path). Returns the node and its handle.
    fn lone_voter_node() -> (
        RaftClusterBusNode<TokioRuntime, MemStorage, RecordingSm>,
        NodeHandle,
    ) {
        let voters: BTreeSet<NodeId> = [NodeId(1)].into_iter().collect();
        let raft = RaftNode::with_state_machine(
            NodeId(1),
            voters,
            MemStorage::new(),
            RaftConfig::default(),
            RecordingSm::new(),
        );
        RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), BTreeMap::new())
    }

    /// Drive the engine to LEADER (a lone voter self-elects on its election timeout).
    fn drive_to_leader(node: &mut RaftClusterBusNode<TokioRuntime, MemStorage, RecordingSm>) {
        let mut effects = Effects::new();
        let now = node.contact.now();
        let rng: &mut dyn RaftRng = node.env.rng();
        node.raft.on_timer(now, rng, ELECTION_TIMEOUT, &mut effects);
        assert!(node.raft.is_leader(), "the lone voter must self-elect");
    }

    /// SEAM / RE-RESOLVE-ON-RECONNECT (k8s StatefulSet support): the adapter stores each peer as a
    /// [`PeerEndpoint`] (HOST + PORT), NOT a pre-resolved `SocketAddr`. This is the structural
    /// guarantee behind reconnect re-resolution: because a [`Link`] looks up the stored host FRESH
    /// for each connection, a restarted
    /// pod that kept its DNS name but got a new IP is re-resolved on the next dial. A frozen
    /// `SocketAddr` would dial the dead first IP forever. Here we assert the stored thing is the
    /// HOSTNAME verbatim (so resolution provably happens at dial time, not once at boot).
    #[test]
    fn peer_endpoint_is_stored_as_hostname_for_per_dial_resolution() {
        let voters: BTreeSet<NodeId> = [NodeId(1), NodeId(2)].into_iter().collect();
        let raft = RaftNode::with_state_machine(
            NodeId(1),
            voters,
            MemStorage::new(),
            RaftConfig::default(),
            RecordingSm::new(),
        );
        // A peer addressed by a DNS hostname (a StatefulSet per-pod name), NOT an IP literal.
        let hostname = "ironcache-1.ironcache.default.svc.cluster.local";
        let mut peers = BTreeMap::new();
        peers.insert(NodeId(2), PeerEndpoint::new(hostname, 17_001));
        let (node, _handle) =
            RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), peers);

        // The stored endpoint is the HOSTNAME + port verbatim -- not resolved to a SocketAddr at
        // boot. So the dial path is what resolves it, and it re-resolves per dial.
        let stored = node
            .peers
            .get(&NodeId(2))
            .expect("the peer endpoint must be stored");
        assert_eq!(
            stored.host, hostname,
            "the HOST is stored verbatim (a DNS name)"
        );
        assert_eq!(stored.port, 17_001);
        // The same endpoint is what leader_hint advertises (host:port), proving no boot-time freeze.
        assert_eq!(
            node.peers[&NodeId(2)],
            PeerEndpoint::new(hostname, 17_001),
            "the dial map holds host + port, never a pre-resolved address"
        );
    }

    /// A propose on a 1-voter leader commits within the step, so the ack resolves
    /// `Committed` on the very next resolve pass -- the N=1 prompt path.
    #[test]
    fn local_propose_resolves_committed_on_commit_advance() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);

            // Propose locally with an ack parked. on_local_propose appends + (for N=1)
            // commits within this step, recording committed_through.
            let (tx, rx) = oneshot::channel();
            let mut effects = Effects::new();
            let now = node.contact.now();
            node.on_local_propose(EntryPayload::Noop, Some(tx), now, &mut effects);
            let committed_through = effects.committed_through;
            // The ack must be PARKED, not yet answered (resolution happens post-drain).
            assert!(
                !node.pending_commits.is_empty(),
                "the ack must be parked awaiting commit, not answered at append"
            );

            // Resolve: the entry is committed (N=1), so the parked ack fires with its index.
            node.resolve_pending_commits(committed_through);
            let index = node.raft.storage().last_log_index();
            assert_eq!(rx.await, Ok(ProposeOutcome::Committed(index)));
            assert!(index >= 1, "the committed index is 1-based");
            assert!(
                node.pending_commits.is_empty(),
                "a resolved ack must be removed (no leak)"
            );
        });
    }

    /// A parked ack whose entry is OVERWRITTEN before committing (a different term now
    /// occupies its index, or the index no longer exists) resolves `NotLeader`,
    /// even while this node is still leader. We park an ack at an index the log does NOT
    /// hold at the parked term, so `entry_overwritten` is true and pass 2 fails it.
    #[test]
    fn parked_ack_for_overwritten_index_resolves_not_leader() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);

            // Park an ack at index 999 with a term the log never held there: term_at(999)
            // reads 0 (past the log end) != 7, so the entry is "overwritten" (never landed
            // / truncated away). The node is STILL leader, so this isolates the overwrite
            // predicate from the step-down path.
            let (tx, rx) = oneshot::channel();
            node.pending_commits
                .insert(999, PendingCommit { term: 7, ack: tx });

            // No commit advanced (committed_through None); pass 2 must FAIL the overwritten
            // entry.
            node.resolve_pending_commits(None);
            let outcome = rx.await.expect("the parked ack must resolve");
            assert_eq!(
                outcome,
                ProposeOutcome::NotLeader,
                "an overwritten (term-mismatched) parked index resolves NotLeader"
            );
            assert!(
                node.pending_commits.is_empty(),
                "the failed ack must be removed (no leak)"
            );
        });
    }

    /// REGRESSION (review C1): pass 1 must NOT ack `Committed` for a parked index whose entry was
    /// OVERWRITTEN, even when commit advances PAST that index in the same step. A partition-heal can
    /// truncate this leader's uncommitted term-T entry, append + commit a DIFFERENT entry at the
    /// index, all before it steps down. We park an ack at an index the log does not hold at the
    /// parked term, then resolve with `committed_through` COVERING it (the pass-1 path): it must
    /// resolve `NotLeader` (our proposal was discarded), NOT a false `Committed`.
    #[test]
    fn pass1_commit_for_overwritten_index_resolves_not_leader() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);

            // Park at index 999 / term 7; term_at(999) reads 0 (past the log end) != 7, so the
            // entry is "overwritten". committed_through COVERS 999, so pass 1 (not pass 2) handles
            // it: before the fix pass 1 blindly acked 999 (the false commit); the term guard now
            // fails it.
            let (tx, rx) = oneshot::channel();
            node.pending_commits
                .insert(999, PendingCommit { term: 7, ack: tx });
            node.resolve_pending_commits(Some(999));
            let outcome = rx.await.expect("the parked ack must resolve");
            assert_eq!(
                outcome,
                ProposeOutcome::NotLeader,
                "a committed-past but OVERWRITTEN parked index must resolve NotLeader, not a false commit"
            );
            assert!(
                node.pending_commits.is_empty(),
                "the failed ack must be removed (no leak)"
            );
        });
    }

    /// REGRESSION (review HIGH): a parked propose that never commits (an isolated minority leader,
    /// which the engine never steps down via check-quorum) is bounded by `PROPOSE_COMMIT_TIMEOUT`.
    /// `on_propose_commit_timeout` resolves the still-parked entry `NotLeader`; a term-mismatched
    /// fire (the index was re-parked under a new term) is a no-op.
    #[test]
    fn parked_propose_times_out_to_not_leader() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);

            // Park an ack at index 5 / term 3 (an entry that does not commit in this test).
            let (tx, rx) = oneshot::channel();
            node.pending_commits
                .insert(5, PendingCommit { term: 3, ack: tx });

            // A term-MISMATCHED timeout fire is a no-op (the slot was re-parked under a new term).
            node.on_propose_commit_timeout(5, 99);
            assert!(
                node.pending_commits.contains_key(&5),
                "a term-mismatched timeout must not resolve the entry"
            );

            // The matching timeout resolves the parked ack NotLeader.
            node.on_propose_commit_timeout(5, 3);
            let outcome = rx.await.expect("the parked ack must resolve on timeout");
            assert_eq!(
                outcome,
                ProposeOutcome::NotLeader,
                "a parked propose that times out without committing resolves NotLeader"
            );
            assert!(
                node.pending_commits.is_empty(),
                "the timed-out ack must be removed (no leak)"
            );
        });
    }

    /// A parked ack on a node that has STEPPED DOWN (no longer leader) resolves
    /// `NotLeader`: a deposed leader can no longer drive its uncommitted entry to commit,
    /// so the idempotent caller must retry. We park an ack, force the engine to Follower,
    /// then resolve: pass 2's step-down branch fails every pending ack.
    #[test]
    fn parked_ack_on_step_down_resolves_not_leader() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);

            // Append a real entry so its index/term are genuine, parking its ack. For a
            // 1-voter leader it commits within the step; resolve + drain that first ack
            // (it resolves committed) so the maps are clean before we isolate step-down.
            let (tx, rx) = oneshot::channel();
            let mut effects = Effects::new();
            let now = node.contact.now();
            let payload = EntryPayload::Bytes(vec![1, 2, 3]);
            node.on_local_propose(payload, Some(tx), now, &mut effects);
            node.resolve_pending_commits(effects.committed_through);
            assert!(
                matches!(rx.await, Ok(ProposeOutcome::Committed(_))),
                "the 1-voter leader commits the first entry"
            );

            // Park a fresh ack at the REAL last log index with its REAL term, so the entry
            // is genuinely present (entry_overwritten is FALSE for it) -- this isolates the
            // STEP-DOWN branch as the sole reason the ack fails.
            let (tx2, rx2) = oneshot::channel();
            let idx = node.raft.storage().last_log_index();
            let term = node.raft.storage().term_at(idx);
            node.pending_commits
                .insert(idx, PendingCommit { term, ack: tx2 });
            // Force a step-down by observing a higher term via an AppendEntries from a peer.
            let mut effects = Effects::new();
            let now = node.contact.now();
            let rng: &mut dyn RaftRng = node.env.rng();
            node.raft.on_message(
                now,
                rng,
                NodeId(2),
                RaftMsg::AppendEntries {
                    term: node.raft.current_term() + 10,
                    leader: NodeId(2),
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![],
                    leader_commit: 0,
                },
                &mut effects,
            );
            assert_eq!(
                node.raft.role(),
                Role::Follower,
                "a higher term steps us down"
            );

            node.resolve_pending_commits(effects.committed_through);
            let outcome = rx2.await.expect("the parked ack must resolve");
            assert_eq!(
                outcome,
                ProposeOutcome::NotLeader,
                "a parked ack on a stepped-down node resolves NotLeader"
            );
            assert!(
                node.pending_commits.is_empty(),
                "every pending ack is failed on step-down (no leak)"
            );
        });
    }

    // -- HA-prod-membership: the operator membership path ----------------------------------------

    /// `on_membership(AddLearner)` on a leader parks the ack and resolves `Committed` on the
    /// commit-advance (a 1-voter leader commits the learner-add at once, since a learner never gates
    /// commit), and the learner enters the engine's learner set + the published config.
    #[test]
    fn membership_add_learner_commits_and_appears_in_config() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);

            let (tx, rx) = oneshot::channel();
            let mut effects = Effects::new();
            node.on_membership(
                MembershipChange::AddLearner(NodeId(2)),
                None,
                tx,
                node.contact.now(),
                &mut effects,
            );
            assert!(
                node.pending_membership
                    .contains_key(&node.raft.storage().last_log_index()),
                "the membership ack is parked awaiting commit"
            );
            node.resolve_pending_commits(effects.committed_through);
            assert_eq!(
                rx.await.expect("the membership ack resolves"),
                MembershipOutcome::Committed(node.raft.commit_index()),
                "AddLearner commits on a 1-voter leader (a learner never gates commit)"
            );
            assert!(
                node.raft.learners().contains(&NodeId(2)),
                "the node is now a learner in the engine config"
            );
            node.publish_config();
            assert!(
                node.config_tx.borrow().learners.contains(&NodeId(2)),
                "the learner is visible in the published ClusterConfig"
            );
            assert!(
                !node.raft.voters().contains(&NodeId(2)),
                "a learner is NOT a voter"
            );
        });
    }

    /// `on_membership` on a NON-leader resolves `NotLeader` at once WITHOUT proposing (a membership
    /// change is never forwarded).
    #[test]
    fn membership_on_follower_resolves_not_leader() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            // A fresh node has not elected itself (no timer fired): it is a Follower.
            let (mut node, _handle) = lone_voter_node();
            assert!(!node.raft.is_leader());
            let (tx, rx) = oneshot::channel();
            let mut effects = Effects::new();
            node.on_membership(
                MembershipChange::AddLearner(NodeId(2)),
                None,
                tx,
                node.contact.now(),
                &mut effects,
            );
            assert_eq!(
                rx.await.expect("resolves immediately"),
                MembershipOutcome::NotLeader,
                "a non-leader refuses a membership change without proposing"
            );
        });
    }

    /// A SECOND membership change while one is uncommitted resolves `InFlight` (the section-6
    /// one-change-in-flight rule), NOT `NotLeader`. We grow the cluster to 2 voters so the first
    /// change (AddVoter of an unreachable peer) cannot commit and stays in flight.
    #[test]
    fn second_membership_change_in_flight_resolves_inflight() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            // A lone-voter leader proposes AddVoter(2): the new 2-voter majority cannot form (peer 2
            // is unreachable), so the change stays IN FLIGHT, and a second change is refused InFlight.
            let (mut node, _h) = lone_voter_node();
            drive_to_leader(&mut node);
            let (tx1, _rx1) = oneshot::channel();
            let mut effects = Effects::new();
            let now = node.contact.now();
            node.on_membership(MembershipChange::AddVoter(NodeId(2)), None, tx1, now, &mut effects);
            assert!(
                node.raft.has_membership_change_in_flight(),
                "AddVoter(2) needs the new 2-voter majority (peer 2 unreachable), so it stays in flight"
            );
            let (tx2, rx2) = oneshot::channel();
            let mut effects2 = Effects::new();
            node.on_membership(MembershipChange::AddLearner(NodeId(3)), None, tx2, now, &mut effects2);
            assert_eq!(
                rx2.await.expect("resolves immediately"),
                MembershipOutcome::InFlight,
                "a second membership change while one is in flight resolves InFlight (retryable)"
            );
        });
    }

    /// The quorum-safety guard: removing the LAST voter is refused (`Refused`) WITHOUT proposing; a
    /// removal that leaves at least one voter is allowed; removing a non-voter is a no-op success.
    #[test]
    fn membership_remove_last_voter_is_refused() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);
            // The lone voter is the LAST voter: removing it would empty the voter set -> refuse.
            assert!(
                node.would_break_quorum(NodeId(1)),
                "removing the last voter breaks quorum"
            );
            let (tx, rx) = oneshot::channel();
            let mut effects = Effects::new();
            node.on_membership(
                MembershipChange::RemoveVoter(NodeId(1)),
                None,
                tx,
                node.contact.now(),
                &mut effects,
            );
            match rx.await.expect("resolves immediately") {
                MembershipOutcome::Refused(_) => {}
                other => panic!("expected Refused, got {other:?}"),
            }
            // The voter set is UNCHANGED (nothing was proposed).
            assert!(
                node.raft.voters().contains(&NodeId(1)),
                "the refused removal did not apply"
            );
            // Removing a NON-voter does not break quorum (a no-op).
            assert!(
                !node.would_break_quorum(NodeId(2)),
                "removing a non-voter does not break quorum"
            );
        });
    }

    /// The auto-promote tick promotes a CAUGHT-UP learner to a voter, one at a time. We add a
    /// learner, mark it caught up (set its match_index), tick, and assert it is promoted; a second
    /// tick with a change in flight does nothing.
    #[test]
    fn membership_tick_promotes_a_caught_up_learner() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let (mut node, _handle) = lone_voter_node();
            drive_to_leader(&mut node);
            // Add a learner (commits at once on a 1-voter leader).
            let (tx, rx) = oneshot::channel();
            let mut effects = Effects::new();
            node.on_membership(
                MembershipChange::AddLearner(NodeId(2)),
                None,
                tx,
                node.contact.now(),
                &mut effects,
            );
            node.resolve_pending_commits(effects.committed_through);
            assert_committed(&rx.await.expect("ack"));
            assert!(node.raft.learners().contains(&NodeId(2)));
            // On a quiet 1-voter leader the log is short and the freshly-seeded learner's
            // match_index (0) is within LEARNER_CATCHUP_LAG of the last index, so it is already
            // "caught up" by the engine's advisory gate -- which is exactly the signal the
            // auto-promote driver consults. (The DST gates exercise the lagging case under
            // replication; here we exercise the driver's promote action.)
            assert!(
                node.raft.learner_caught_up(NodeId(2)),
                "a fresh learner on a short-log leader is within the catch-up lag gate"
            );
            // Tick: the caught-up learner is promoted (PromoteLearner proposed + committed at once).
            let mut tick_effects = Effects::new();
            node.on_membership_tick(node.contact.now(), &mut tick_effects);
            node.resolve_pending_commits(tick_effects.committed_through);
            assert!(
                node.raft.voters().contains(&NodeId(2)),
                "the caught-up learner is auto-promoted to a voter"
            );
            assert!(
                !node.raft.learners().contains(&NodeId(2)),
                "the promoted learner left the learner set"
            );
        });
    }

    /// A runtime that can't accept a connection the first times.
    #[derive(Clone)]
    struct Stumbling(Rc<Cell<u32>>);

    impl Runtime for Stumbling {
        type Listener = tokio::net::TcpListener;
        type Stream = tokio::net::TcpStream;
        type Buf = Vec<u8>;
        type Error = std::io::Error;

        async fn accept(
            &self,
            listener: &Self::Listener,
        ) -> Result<(Self::Stream, SocketAddr), Self::Error> {
            if self.0.get() > 0 {
                self.0.set(self.0.get() - 1);
                return Err(std::io::Error::other("too many open files"));
            }
            TokioRuntime::new().accept(listener).await
        }

        async fn connect(&self, addr: SocketAddr) -> Result<Self::Stream, Self::Error> {
            TokioRuntime::new().connect(addr).await
        }

        async fn recv(
            &self,
            stream: &mut Self::Stream,
            buf: Self::Buf,
        ) -> Result<RecvResult<Self::Buf>, Self::Error> {
            TokioRuntime::new().recv(stream, buf).await
        }

        async fn send(
            &self,
            stream: &mut Self::Stream,
            buf: Self::Buf,
        ) -> Result<Self::Buf, Self::Error> {
            TokioRuntime::new().send(stream, buf).await
        }

        async fn timer(&self, dur: Duration) {
            TokioRuntime::new().timer(dur).await;
        }

        fn spawn_on_shard<F>(&self, task: F)
        where
            F: Future<Output = ()> + 'static,
        {
            TokioRuntime::new().spawn_on_shard(task);
        }
    }

    #[test]
    fn a_node_hears_the_others_again_after_it_could_not_take_their_connections() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&rt, async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let (inbox, mut events) = mpsc::unbounded_channel();
            let stumbling = Stumbling(Rc::new(Cell::new(2)));
            tokio::task::spawn_local(run_listener(stumbling, listener, inbox));

            let vote = RaftMsg::RequestVoteResp {
                term: 3,
                vote_granted: true,
            };
            let link = Link::new(
                &TokioRuntime::new(),
                PeerEndpoint::new("127.0.0.1", port),
                None,
            );
            link.send(encode_command(&[RAFTMSG, b"7", &encode_raft_msg(&vote)]));
            let event = tokio::time::timeout(Duration::from_secs(30), events.recv()).await;
            let Ok(Some(Event::Inbound { from, msg, times })) = event else {
                panic!("it does not hear the other node");
            };
            assert_eq!((from, msg, times), (NodeId(7), vote, None));
        });
    }

    /// Test helper: assert a [`MembershipOutcome`] is `Committed`, panicking otherwise.
    fn assert_committed(outcome: &MembershipOutcome) {
        assert!(
            matches!(outcome, MembershipOutcome::Committed(_)),
            "expected Committed, got {outcome:?}"
        );
    }
}

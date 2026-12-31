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
#[cfg(feature = "tls")]
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::IpAddr;
#[cfg(feature = "tls")]
use std::rc::Rc;
use std::sync::Arc;

use ironcache_clusterbus::PeerEndpoint;
use ironcache_env::{Clock as _, Env, Monotonic, Rng, SystemEnv};
use ironcache_raft::{
    ELECTION_TIMEOUT, Effects, EntryPayload, LogEntry, RaftMsg, RaftNode, RaftRng, RaftStorage,
    Role, StateMachine, TimerOp,
};
// `NodeId` and `ProposeOutcome` are part of this adapter's PUBLIC surface (`Status::leader_id`,
// `RaftHandle::node_id` / `leader_id` / `propose`, `node_id_from_announce`), so re-export them for
// downstream crates (the serve layer) that hold a `RaftHandle` but do not depend on `ironcache-raft`
// directly.
pub use ironcache_raft::{NodeId, ProposeOutcome};
use ironcache_runtime::Runtime;
use std::collections::BTreeSet;
use tokio::sync::{mpsc, oneshot, watch};

/// So often the leader looks whether a node that has joined has everything by now, and can get a vote.
const MEMBERSHIP_TICK_INTERVAL: Duration = Duration::from_millis(250);

/// No other node can be ahead by more terms than this. Each election takes about a second and begins one new term, so this
/// is enough for a hundred years.
const MOST_TERMS_AHEAD: u64 = 1 << 32;

/// The latest term that another node can be in, for one that is in the term `own`.
fn latest_term(own: u64) -> u64 {
    if own == 0 {
        // This node is new, and the cluster that it joins may have got anywhere by now.
        codec::MOST / 2
    } else {
        own.saturating_add(MOST_TERMS_AHEAD)
    }
}

pub mod codec;
pub use codec::{decode_raft_msg, encode_raft_msg};

mod entry;

mod alone;
use alone::Others;
pub use alone::{Other, WhyNot};

mod contact;
use contact::{Contact, Heard, Word};
pub use contact::{IsAtWork, Silent, Times};

mod envelope;
pub use envelope::{Address, Envelope};

mod links;
pub use links::Trouble;
use links::{Link, Told};

mod proposals;
use proposals::{Asker, Pending};

mod roll_call;
pub use roll_call::IfNew;
use roll_call::RollCall;

mod twin;
use twin::Lives;

mod who;
pub use who::{Caller, Member, Who, who_is};

pub mod storage;
pub use storage::FileStorage;

pub mod config_sm;
pub use config_sm::ConfigSm;

mod outcomes;
pub use outcomes::{Outcome, Outcomes};

pub mod raft_handle;
pub use raft_handle::{MadeUpLog, RaftHandle};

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
/// `Config::validate` rejects a malformed announce id, but nobody has checked the id that a command
/// names. A non-hex / short id falls back to a deterministic FNV-1a over the bytes, so the result
/// is still total and stable.
#[must_use]
pub fn node_id_from_announce(id: &str) -> NodeId {
    // The common, validated case: a 40-lowercase-hex id. Use the first 16 hex chars as the high
    // u64 (a stable PREFIX, trivially reproducible: the test ids "0000.."/"1111.." map to the
    // obvious 0x0000.. / 0x1111..). In any other text the 16th byte can be in the middle of a character.
    let first = id.get(..16).map(|first| u64::from_str_radix(first, 16));
    if let Some(Ok(v)) = first {
        return NodeId(v);
    }
    // The fallback for a non-hex id (no time / entropy, so determinism is preserved).
    NodeId(fnv(id.bytes()))
}

/// The FNV-1a hash of these bytes: the same on every node, and in every version.
fn fnv(bytes: impl Iterator<Item = u8>) -> u64 {
    bytes.fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// The cluster-bus command verb that carries an encoded [`RaftMsg`].
///
/// The outbound request is the RESP array `["RAFTMSG", <self_node_id_decimal>,
/// <encoded-bytes>, <envelope>]`: the verb, the SENDER's node id as a decimal string (so the
/// receiver knows which peer the message is `from` without it being in the engine's
/// wire `RaftMsg`, mirroring how real Raft learns a reply's sender from the
/// transport), the [`codec`]-encoded message bytes as the third bulk argument, and the
/// [`Envelope`]. Version 0.1.0 leaves the last one out.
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
        /// What its sender has written on the outside.
        envelope: Envelope,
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
    /// Somebody on this node proposes something. If another node leads the cluster, this one passes it on
    /// (`proposals.rs`).
    Propose {
        /// What is to be added to the log.
        payload: EntryPayload,
        /// Gets what has become of it.
        ack: oneshot::Sender<ProposeOutcome>,
    },
    /// The leader has had enough time to answer the proposal that was passed on under the number `corr`.
    ForwardTimeout {
        /// The number of the proposal.
        corr: u64,
    },
    /// The others have had enough time to confirm the entry of a proposal.
    ProposeCommitTimeout {
        /// The index of the entry.
        index: u64,
        /// The term of the entry: by now there can be another one in the same place.
        term: u64,
    },
    /// It is time to look whether a node that has joined can get a vote. This comes to every node four times a second,
    /// whatever else happens.
    MembershipTick,
    /// Somebody wants to know what the others say before this node goes on without them ([`RaftHandle::go_on_alone`]).
    AskOthers {
        /// Gets all of it after a few seconds, at the latest.
        answer: oneshot::Sender<Others>,
    },
    /// The others are gone for good. This node is to go on without them ([`RaftNode::go_on_alone`]).
    GoOnAlone {
        /// Gets whether it does.
        ack: oneshot::Sender<bool>,
    },
    /// Somebody wants to know who this node is.
    Who {
        /// The node that asks, if it is one, and it says so.
        caller: Option<Caller>,
        /// Gets what the node says about itself. Nothing, if it has no name ([`RaftClusterBusNode::set_name`]).
        answer: oneshot::Sender<Who>,
    },
    /// Somebody wants to know where the others say that they are ([`RaftHandle::addresses`]).
    Addresses {
        /// Gets what they have said lately.
        answer: oneshot::Sender<Vec<(NodeId, Address)>>,
    },
    /// This node may have forgotten something, and has asked another one how far that has got
    /// ([`RaftClusterBusNode::ask_first`]).
    Answer {
        /// Who was asked.
        from: NodeId,
        /// Its answer, or why there is none.
        answer: Result<Who, String>,
    },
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
    /// candidate / just-stepped-down node. A follower forwards a proposal to this peer.
    pub leader_id: Option<NodeId>,
    /// The number of the cluster that this node belongs to, once it is certain of it
    /// ([`RaftNode::cluster`]).
    pub cluster: Option<u64>,
    /// The leader that has decided something else than what this node knows to be decided, if there is one, and at which
    /// entry of the log ([`RaftNode::contradicted_by`]).
    pub contradicted_by: Option<(NodeId, u64)>,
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
    fn of<S: RaftStorage, M: StateMachine>(raft: &RaftNode<S, M>) -> Self {
        Status {
            role: raft.role(),
            current_term: raft.current_term(),
            commit_index: raft.commit_index(),
            last_applied: raft.last_applied(),
            applied_count: raft.applied_count(),
            view: View::of(raft),
            leader_id: raft.leader_id(),
            cluster: raft.cluster(),
            contradicted_by: raft.contradicted_by(),
        }
    }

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
    /// Whether that is settled. Otherwise the last change of these sets has not been committed yet, as far as this node
    /// knows, and the next leader may undo it.
    pub is_decided: bool,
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
    /// For how long the node may go on without a word from the others.
    contact: Arc<Contact>,
}

impl NodeHandle {
    /// This node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// What this node says about itself to `caller`. `None`: it has no name, or it has stopped.
    async fn who(&self, caller: Option<Caller>) -> Option<Who> {
        let (answer, who) = oneshot::channel();
        self.inbox.send(Event::Who { caller, answer }).ok()?;
        who.await.ok()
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
            cluster: None,
            contradicted_by: None,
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
            contact: Arc::new(Contact::for_ever()),
        }
    }

    /// Proposes `payload`, and waits until it is certain what has become of it, but not for ever: a few seconds at most.
    /// It makes no difference which node this is. If the leader is another one, it gets the proposal from this one.
    ///
    /// If the node has stopped, or stands still because its disk is full, the outcome is [`ProposeOutcome::NotLeader`].
    pub async fn propose(&self, payload: EntryPayload) -> ProposeOutcome {
        self.propose_within(proposals::LONGEST, payload).await
    }

    async fn propose_within(&self, limit: Duration, payload: EntryPayload) -> ProposeOutcome {
        let (ack, outcome) = oneshot::channel();
        let _ = self.inbox.send(Event::Propose { payload, ack });
        let outcome = tokio::time::timeout(limit, outcome).await;
        outcome.map_or(ProposeOutcome::NotLeader, |said| {
            said.unwrap_or(ProposeOutcome::NotLeader)
        })
    }

    /// Asks all the others who they are. Whoever waits for the answer gets it after a few seconds, at the latest.
    fn ask_others(&self) -> oneshot::Receiver<Others> {
        let (answer, others) = oneshot::channel();
        let _ = self.inbox.send(Event::AskOthers { answer });
        others
    }

    /// The others are gone for good. This node goes on without them, as the only member of a new cluster, unless it hears
    /// from a leader or knows nothing itself ([`RaftNode::go_on_alone`]). Returns whether it does.
    async fn go_on_alone(&self) -> bool {
        let (ack, goes_on) = oneshot::channel();
        let _ = self.inbox.send(Event::GoOnAlone { ack });
        goes_on.await.unwrap_or(false)
    }

    /// The latest published cluster CONFIGURATION snapshot (voter + learner sets, HA-prod-membership):
    /// a cheap clone of the watch channel's current value; never blocks. Used by an operator-facing
    /// reader (`CLUSTER INFO` / the membership loopback test) to observe the adopted membership.
    #[must_use]
    pub fn config(&self) -> ClusterConfig {
        self.config.borrow().clone()
    }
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
    /// Whether anybody keeps an eye on that ([`RaftClusterBusNode::watch_contact`]).
    is_watched: bool,
    /// Whether the shards of this node are at work.
    is_at_work: IsAtWork,
    /// The runtime seam: all socket I/O (outbound connect/send/recv) and every timer
    /// go through this, never raw tokio.
    rt: R,
    /// All 40 digits of its id, if anybody has said so ([`RaftClusterBusNode::set_name`]).
    name: Option<String>,
    /// See [`Who::life`].
    life: u64,
    /// Where this one can be reached, if anybody has said so ([`RaftClusterBusNode::set_address`]).
    address: Option<Address>,
    /// The nodes in the configuration of this one, and where they listen. That is not all there is to know
    /// ([`RaftClusterBusNode::places_of`]). Held as host + port (NOT a pre-resolved `SocketAddr`) so a
    /// hostname-addressed peer is RE-RESOLVED on every (re)dial -- a restarted k8s pod that kept its
    /// stable DNS name but got a NEW IP is reached at its new address.
    peers: BTreeMap<NodeId, PeerEndpoint>,
    /// Where other nodes can be reached, as they say themselves.
    told: BTreeMap<NodeId, Told>,
    /// Which processes of the other members have sent something.
    lives: BTreeMap<NodeId, Lives>,
    /// Nodes that have sent something about another cluster, and about which one.
    strangers: BTreeSet<(NodeId, u64)>,
    /// Which cluster the message is about that this node takes in right now ([`Envelope::cluster`]).
    asked: Option<u64>,
    /// As long as this node may have forgotten something ([`RaftClusterBusNode::ask_first`]).
    roll_call: Option<RollCall>,
    /// See [`Who::plan`].
    plan: Option<u64>,
    /// The proposals that this node, the leader, has added to its log, by the index of the entry. It is not certain yet
    /// whether they count.
    pending: BTreeMap<u64, Pending>,
    /// The proposals that this node has passed on to the leader, by the number that they have got here, and who waits for
    /// the answer.
    passed_on: BTreeMap<u64, oneshot::Sender<ProposeOutcome>>,
    /// The number of the next one.
    next_corr: u64,
    /// The way to each other node, from the first message for it on.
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
    /// The optional intra-cluster transport SECURITY (PROD-3): the TLS connector + the shared
    /// secret applied to every outbound `RAFTMSG` dial. `None` (the default) is the plaintext bus,
    /// byte-unchanged. Cheap to clone into each [`Link`] (the rustls config + secret are behind
    /// `Arc`s).
    security: Option<ironcache_clusterbus::ClusterSecurity>,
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
    /// `peers` address map (the other nodes in the configuration). Returns the node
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

        let (status_tx, status_rx) = watch::channel(Status::of(&raft));

        // The initial cluster configuration (HA-prod-membership): the engine's boot voter / learner
        // sets. Published on its own watch channel so readers observe membership without racing the
        // run loop and without bloating the `Copy` Status.
        let initial_config = ClusterConfig {
            voters: raft.voters().clone(),
            learners: raft.learners().clone(),
            is_decided: !raft.has_membership_change_in_flight(),
        };
        let (config_tx, config_rx) = watch::channel(initial_config);

        let handle = NodeHandle {
            id,
            inbox: inbox_tx.clone(),
            status: status_rx,
            config: config_rx,
            contact: Arc::clone(&contact),
        };
        let node = RaftClusterBusNode {
            raft,
            life: env.rng().next_u64(),
            env,
            contact,
            heard,
            is_watched: false,
            is_at_work: Box::new(|| true),
            rt,
            name: None,
            address: None,
            peers,
            told: BTreeMap::new(),
            lives: BTreeMap::new(),
            strangers: BTreeSet::new(),
            asked: None,
            roll_call: None,
            plan: None,
            pending: BTreeMap::new(),
            passed_on: BTreeMap::new(),
            next_corr: 0,
            links: BTreeMap::new(),
            timer_gen: BTreeMap::new(),
            inbox_tx,
            inbox_rx: Some(inbox_rx),
            status_tx,
            config_tx,
            security,
        };
        (node, handle)
    }

    /// The id of this node (`cluster_announce_id`) has these 40 digits. Whoever asks the node who it is gets them
    /// ([`who_is`]).
    pub fn set_name(&mut self, name: String) {
        self.name = Some(name);
    }

    /// This node can be reached here, by its own configuration. It tells the others with every message.
    pub fn set_address(&mut self, address: Address) {
        self.address = Some(address);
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

        let (rt, inbox_tx) = (self.rt.clone(), self.inbox_tx.clone());
        self.rt.spawn_on_shard(async move {
            loop {
                rt.timer(MEMBERSHIP_TICK_INTERVAL).await;
                if inbox_tx.send(Event::MembershipTick).is_err() {
                    break;
                }
            }
        });

        while let Some(event) = inbox.recv().await {
            // Not before the event is there: whatever it tells of has happened by then.
            let now = self.contact.now();
            if let Some(effects) = self.take(event, now) {
                self.tell(effects);
            }
        }
        // Nobody has to tell those that wait for a proposal: it is over for them as soon as this node is gone.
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
        self.call_the_roll(now);
        self.note_contact(None, &effects, now);
        effects
    }

    /// Take in one event, which has happened by `now`. Whoever calls this passes the effects on ([`Self::tell`]).
    /// `None`: there is nothing to it.
    fn take(&mut self, event: Event, now: Monotonic) -> Option<Effects> {
        self.heard.begin((self.is_at_work)(), now);
        let mut effects = Effects::new();
        let mut word = None;
        self.asked = None;
        match event {
            Event::Inbound {
                from,
                msg,
                envelope,
            } => {
                if envelope.is_about_another(&self.raft, &msg) {
                    self.note_stranger(from, &envelope);
                    return None;
                }
                self.asked = envelope.cluster;
                let latest = latest_term(self.raft.current_term());
                if codec::term_of(&msg).is_some_and(|term| term > latest) {
                    return None;
                }
                self.note_sender(from, &envelope, now);
                if let Some(call) = &mut self.roll_call {
                    if !call.listens_to(from, now) {
                        self.call_the_roll(now);
                        return None;
                    }
                }
                let times = envelope.times;
                // Of strangers, nothing else is kept.
                if self.is_member(from) {
                    if let Some(times) = &times {
                        if let Some(at) = self.heard.note(from, times, now) {
                            self.contact.well().note(from, at, Duration::ZERO);
                        }
                    }
                    word = Word::of(from, &msg, times.as_ref(), envelope.silent);
                }
                // Those about proposals are not for the engine.
                match msg {
                    RaftMsg::ForwardPropose { corr, payload } => {
                        let asker = Asker::There { node: from, corr };
                        self.propose(payload, asker, now, &mut effects);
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
            Event::Propose { payload, ack } => self.on_propose(payload, ack, now, &mut effects),
            Event::ForwardTimeout { corr } => {
                self.on_forward_result(corr, ProposeOutcome::NotLeader);
            }
            Event::ProposeCommitTimeout { index, term } => {
                self.on_propose_commit_timeout(index, term, &mut effects);
            }
            Event::MembershipTick => {
                self.on_membership_tick(now, &mut effects);
                self.call_the_roll(now);
            }
            Event::Who { caller, answer } => {
                self.on_question(caller, answer, now);
                return None;
            }
            Event::Addresses { answer } => {
                let _ = answer.send(self.addresses(now));
                return None;
            }
            Event::Answer { from, answer } => self.on_answer(from, answer, now, &mut effects),
            Event::AskOthers { answer } => {
                self.ask_others(answer);
                return None;
            }
            Event::GoOnAlone { ack } => {
                let rng: &mut dyn RaftRng = self.env.rng();
                let goes_on = self.raft.go_on_alone(now, rng, &mut effects);
                if goes_on {
                    tracing::warn!(
                        cluster = %format_args!("{:016x}", self.raft.members().cluster),
                        "raft: from now on this node is the only member of a new cluster, as somebody has told it to go on \
                         without the others"
                    );
                }
                let _ = ack.send(goes_on);
            }
        }
        // Before anybody hears of this step. If it is the end for this node as a primary, its shards have
        // to know first.
        self.note_contact(word.as_ref(), &effects, now);
        self.settle(&mut effects);
        Some(effects)
    }

    /// Pass on what a step has led to: to the other nodes, and to the readers.
    fn tell(&mut self, effects: Effects) {
        self.drain_effects(effects);
        // Whoever waits for a status finds the members that go with it.
        self.publish_config();
        self.publish_status();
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
                    self.later(after, Event::Timer { token, generation });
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

    /// Publish a fresh [`Status`] snapshot from the live engine to the watch channel.
    fn publish_status(&self) {
        let status = Status::of(&self.raft);
        let before = *self.status_tx.borrow();
        if status.leader_id != before.leader_id {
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
        let leader = |status: &Status| status.contradicted_by.map(|(leader, _)| leader);
        if leader(&status) != leader(&before) {
            if let Some((NodeId(leader), entry)) = status.contradicted_by {
                let leader = format!("{leader:016x}");
                tracing::error!(
                    leader,
                    entry,
                    "raft: the leader has decided something else than what this node knows to be decided, so this \
                     node does not follow it (docs/RUNBOOK.md, \"The leader contradicts a node\")"
                );
            } else {
                tracing::info!("raft: this node agrees with the leader of the cluster again");
            }
        }
        self.status_tx.send_replace(status);
    }

    /// Publish a fresh [`ClusterConfig`] (voter + learner sets) to its watch channel
    /// (HA-prod-membership). Only sends when the config actually CHANGED (the watch's `send_if_modified`
    /// semantics via an equality check) so a quiet cluster does not churn the channel; the sets are
    /// small and cloned only on a real change.
    fn publish_config(&self) {
        let voters = self.raft.voters();
        let learners = self.raft.learners();
        let is_decided = !self.raft.has_membership_change_in_flight();
        // Avoid cloning the sets on every step: only publish when they differ from the last value.
        let changed = {
            let cur = self.config_tx.borrow();
            cur.voters != *voters || cur.learners != *learners || cur.is_decided != is_decided
        };
        if changed {
            self.config_tx.send_replace(ClusterConfig {
                voters: voters.clone(),
                learners: learners.clone(),
                is_decided,
            });
        }
    }
}

// ---------------------------------------------------------------------------
// The RAFTMSG listener.
// ---------------------------------------------------------------------------

/// Serve the inbound `RAFTMSG` stream of `listener`, which belongs to `node`, until the process ends. It does not take
/// what is for another node, or about another cluster.
///
/// One dedicated listener per node. It accepts connections (each peer keeps one open
/// for its outbound sends) and, per connection, recv-loops: it parses RESP command
/// frames, and for each [`RAFTMSG`] it [`decode`]s the message, forwards an
/// [`Event::Inbound`] to the node's inbox, and replies `+OK`. A malformed frame or a
/// decode failure closes that connection (the peer reconnects); the listener keeps
/// accepting. Whoever does not know the node yet can ask it who it is ([`who_is`]).
///
/// [`decode`]: decode_raft_msg
pub async fn run_listener<R>(rt: R, listener: R::Listener, node: NodeHandle)
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    run_listener_secure::<R>(rt, listener, node, None).await;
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
    node: NodeHandle,
    security: Option<ironcache_clusterbus::ClusterSecurity>,
) where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    let clock = SystemEnv::new();
    let mut trouble = Trouble::default();
    #[cfg(feature = "tls")]
    let refused = Rc::new(RefCell::new(links::Refused::default()));
    loop {
        let (stream, from) = match rt.accept(&listener).await {
            Ok((stream, from)) => (stream, from.ip()),
            Err(why) => {
                // There are too many open files, for example. That can be better again in a moment, and
                // without this listener the node would be cut off from the others until its next start.
                let why = why.to_string();
                if trouble.note(&why, clock.now()) {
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
        let node2 = node.clone();
        let security2 = security.clone();
        #[cfg(feature = "tls")]
        let (refused, now) = (Rc::clone(&refused), clock.now());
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
                    Ok(secure) => {
                        refused.borrow_mut().end(from);
                        ironcache_clusterbus::BusStream::<R>::Secure(secure)
                    }
                    Err(why) => {
                        // It may be a stranger, or a node with other settings. That one tries it again
                        // all the time.
                        let why = why.to_string();
                        if refused.borrow_mut().note(from, &why, now) {
                            tracing::warn!(
                                %from,
                                why,
                                "raft cluster-bus: the handshake with another node has failed"
                            );
                        }
                        return;
                    }
                },
                #[cfg(not(feature = "tls"))]
                Some(_) => ironcache_clusterbus::BusStream::<R>::Runtime(stream),
            };
            serve_conn::<R>(&rt2, bus, &node2, from).await;
        });
    }
}

/// Serve one accepted connection, which comes `from` there: one [`answer`] after the other. Returns when the
/// peer closes or sends something that makes no sense. Reads / writes through
/// [`ironcache_clusterbus::BusStream`] so the plaintext and the secure (TLS / secret)
/// transports share one serve loop.
async fn serve_conn<R>(
    rt: &R,
    mut stream: ironcache_clusterbus::BusStream<R>,
    node: &NodeHandle,
    from: IpAddr,
) where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
{
    let mut pending: Vec<u8> = Vec::new();
    loop {
        // Try to parse a complete command out of what we already have.
        match parse_command_array(&pending) {
            Ok(Some((command, consumed))) => {
                pending.drain(..consumed);
                let Some(answer) = answer(node, &command, from).await else {
                    return;
                };
                if stream.send(rt, answer).await.is_err() {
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

/// What `node` answers to a command that comes `from` there: who it is, or to a [`RAFTMSG`] `+OK`, or why it does not take
/// that one ([`refusal`]). `None`: the command makes no sense, or the node has stopped.
async fn answer(node: &NodeHandle, command: &[Vec<u8>], from: IpAddr) -> Option<Vec<u8>> {
    if let Some((_, words)) = command
        .split_first()
        .filter(|(verb, _)| verb.eq_ignore_ascii_case(who::RAFTWHO))
    {
        let caller = match words {
            [] => None,
            words => Some(Caller::from_words(words)?),
        };
        let who = node.who(caller).await?.to_bytes();
        let length = format!("${}\r\n", who.len());
        return Some([length.as_bytes(), &who, b"\r\n"].concat());
    }
    let (sender, msg, mut envelope) = parse_raftmsg(command)?;
    envelope.postmark = Some(from);
    let answer = match refusal(node, &envelope) {
        Some(why) => format!("-ERR {why}\r\n"),
        // Acknowledge it: the sender waits for that before it sends more, and takes a
        // node that confirms nothing for one that is gone.
        None => "+OK\r\n".to_owned(),
    };
    // The node itself writes in its log that somebody from another cluster talks to it. But what is
    // for another node is none of its business.
    if envelope.to.is_none_or(|to| to == node.id()) {
        // A closed inbox means the node stopped.
        let event = Event::Inbound {
            from: sender,
            msg,
            envelope,
        };
        node.inbox().send(event).ok()?;
    }
    Some(answer.into_bytes())
}

/// Why `node` does not take the message in `envelope`, if it doesn't. Its sender has to hear that: it may know a better
/// address, and its log says what is wrong.
fn refusal(node: &NodeHandle, envelope: &Envelope) -> Option<String> {
    let me = node.id();
    if let Some(to) = envelope.to.filter(|to| *to != me) {
        return Some(format!("this is node {:016x}, not {:016x}", me.0, to.0));
    }
    let own = node.status().cluster;
    let (own, other) = own.zip(envelope.other_cluster(own))?;
    Some(format!(
        "this node belongs to the cluster {own:016x}, not to {other:016x}"
    ))
}

/// What a [`RAFTMSG`] says: the id of its sender, the decoded message, and what is on its outside. `None` if it is not one
/// that can be understood: it has another verb or another number of words, the sender's id is no number, or the bytes do not
/// [`decode`] to a `RaftMsg`.
///
/// [`decode`]: decode_raft_msg
fn parse_raftmsg(command: &[Vec<u8>]) -> Option<(NodeId, ironcache_raft::RaftMsg, Envelope)> {
    // The verb, the sender id, the encoded message, and the envelope, which version 0.1.0 leaves out.
    let (verb, from, msg, envelope) = match command {
        [verb, from, msg] => (verb, from, msg, Envelope::default()),
        [verb, from, msg, envelope] => (verb, from, msg, Envelope::from_bytes(envelope)?),
        _ => return None,
    };
    if !verb.eq_ignore_ascii_case(RAFTMSG) {
        return None;
    }
    Some((parse_node(from)?, decode_raft_msg(msg)?, envelope))
}

/// The node with this number, as a word of a command.
fn parse_node(word: &[u8]) -> Option<NodeId> {
    let number = core::str::from_utf8(word).ok()?.parse();
    number.ok().map(NodeId)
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
mod trouble_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::BTreeSet;
    use std::net::SocketAddr;
    use std::rc::Rc;

    use crate::codec::MOST;
    use ironcache_clusterbus::encode_command;
    use ironcache_raft::{Claim, ConfigCmd, MemStorage, Members, RaftConfig, RaftMsg, RaftNode};
    use ironcache_runtime::{RecvResult, TokioRuntime};

    /// The first command in `buf`, which has to be a [`RAFTMSG`], and its length.
    #[allow(clippy::type_complexity)]
    fn parse_raftmsg_command(buf: &[u8]) -> Result<Option<(NodeId, RaftMsg, Envelope, usize)>, ()> {
        let Some((command, length)) = parse_command_array(buf)? else {
            return Ok(None);
        };
        let (from, msg, envelope) = parse_raftmsg(&command).ok_or(())?;
        Ok(Some((from, msg, envelope, length)))
    }

    /// An id in a command can be any text.
    #[test]
    fn every_text_stands_for_a_node() {
        assert_eq!(node_id_from_announce("00000000000000ff, etc."), NodeId(255));
        let mut nodes = BTreeSet::new();
        for id in [
            "",
            "ff",
            "é",
            "ffffffffffffffg0",
            "fffffffffffffffé",
            "éééééééé",
        ] {
            let node = node_id_from_announce(id);
            assert!(nodes.insert(node), "{id}");
            assert_eq!(node_id_from_announce(id), node, "{id}");
        }
    }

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
            term: MOST,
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
            term: MOST,
            candidate: NodeId(u64::MAX),
            last_log_index: MOST,
            last_log_term: MOST,
        });
        assert_round_trips(&RaftMsg::PreVoteResp {
            term: 7,
            vote_granted: true,
        });
        assert_round_trips(&RaftMsg::PreVoteResp {
            term: MOST,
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
            match_index: MOST,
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
                on_its_own: Some(Claim {
                    others_first: false,
                }),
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
            (3, ProposeOutcome::TooFew),
        ] {
            assert_round_trips(&RaftMsg::ForwardProposeResult { corr, outcome });
        }

        // AppendEntries: a vector with a LogEntry of EVERY payload kind, including
        // every ConfigCmd shape inside a Config payload. This is the field most
        // likely to be mis-framed, so cover the whole payload taxonomy here.
        assert_round_trips(&RaftMsg::AppendEntries {
            term: 12,
            leader: NodeId(3),
            prev_log_index: 4,
            prev_log_term: 5,
            entries: crate::entry::tests::every_kind_of_entry(),
            leader_commit: 11,
        });

        // HA-3c / PROD-9 InstallSnapshot: empty data, a typical config-snapshot blob
        // (arbitrary bytes incl. zero / CRLF / 0xFF), and the zero/large index/term edges,
        // plus the PROD-9 chunk fields (offset, done at both true/false), all round-trip
        // byte-for-byte (the snapshot data is the field most likely to be mis-framed, so
        // cover the length-prefixed blob edges).
        assert_round_trips(&RaftMsg::InstallSnapshot {
            term: 1,
            leader_id: NodeId(0),
            last_included_index: 1,
            last_included_term: 1,
            offset: 0,
            data: vec![],
            // A zero-length snapshot installs in one empty `done` chunk.
            done: true,
            // A cluster of one node, and an older version that has not given it a number.
            members: Members::of(BTreeSet::from([NodeId(4)])),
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
            // HA-3d: members (voters + a learner) round-trip too.
            members: Members {
                cluster: 99,
                voters: [NodeId(1), NodeId(4), NodeId(7)].into_iter().collect(),
                learners: [NodeId(9)].into_iter().collect(),
            },
        });
        assert_round_trips(&RaftMsg::InstallSnapshot {
            term: MOST,
            leader_id: NodeId(u64::MAX),
            last_included_index: MOST,
            last_included_term: MOST,
            offset: u64::MAX,
            data: vec![7; 128],
            done: true,
            members: Members::of(BTreeSet::from([NodeId(0), NodeId(u64::MAX)])),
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
            term: MOST,
            last_included_index: MOST,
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
        let nothing = Envelope::default();
        assert_eq!(parsed, Some((NodeId(2), msg.clone(), nothing, frame.len())));

        let envelope = Envelope {
            to: Some(NodeId(3)),
            address: Some(("two".to_owned(), 7002)),
            ..Envelope::default()
        };
        let bytes = envelope.to_bytes();
        let frame = encode_command(&[RAFTMSG, from, &encoded, &bytes]);
        let parsed = parse_raftmsg_command(&frame).expect("well-formed frame");
        assert_eq!(parsed, Some((NodeId(2), msg, envelope, frame.len())));

        // A part of it is missing, or there is a word too many.
        let part = &bytes[..bytes.len() - 1];
        let frame = encode_command(&[RAFTMSG, from, &encoded, part]);
        assert_eq!(parse_raftmsg_command(&frame), Err(()));
        let frame = encode_command(&[RAFTMSG, from, &encoded, &bytes, &bytes]);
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
            parse_command_array(&frame),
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
            parse_command_array(&ok_frame),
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
            members: Members::of((1..=3).map(NodeId).collect()),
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

    /// The only voter of a cluster.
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

    /// The handle of the node `id`, which belongs to `cluster`, and what arrives at that node.
    fn a_node(id: u64, cluster: Option<u64>) -> (NodeHandle, mpsc::UnboundedReceiver<Event>) {
        let (inbox, events) = mpsc::unbounded_channel();
        let handle = NodeHandle::for_test(NodeId(id), None);
        let mut status = handle.status();
        status.cluster = cluster;
        let (_, status) = watch::channel(status);
        let node = NodeHandle {
            inbox,
            status,
            ..handle
        };
        (node, events)
    }

    #[test]
    fn nobody_waits_for_a_node_that_stands_still() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (node, mut events) = a_node(1, None);
            let limit = Duration::from_millis(20);
            let outcome = node.propose_within(limit, EntryPayload::Noop).await;
            assert_eq!(outcome, ProposeOutcome::NotLeader);
            // When it goes on, it can see that.
            let Some(Event::Propose { ack, .. }) = events.recv().await else {
                panic!("nothing has arrived");
            };
            assert!(ack.is_closed());
        });
    }

    #[test]
    fn a_node_says_who_it_is_to_whoever_asks() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&rt, async {
            let name = "0123456789abcdef0123456789abcdef01234567";
            let waits = {
                let (id, storage) = (NodeId(1), MemStorage::new());
                let (config, state) = (RaftConfig::default(), RecordingSm::new());
                let raft =
                    RaftNode::with_state_machine(id, BTreeSet::new(), storage, config, state);
                RaftClusterBusNode::new(
                    raft,
                    SystemEnv::new(),
                    TokioRuntime::new(),
                    BTreeMap::new(),
                )
            };
            // One waits until a cluster lets it in, and the other one is a cluster of its own.
            for ((mut node, handle), is_waiting) in [(waits, true), (lone_voter_node(), false)] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let place = PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port());
                tokio::task::spawn_local(run_listener(TokioRuntime::new(), listener, handle));
                node.set_name(name.to_owned());
                node.ask_first(BTreeSet::new(), IfNew::Wait);
                tokio::task::spawn_local(node.run());
                let who = who_is(&TokioRuntime::new(), &place, None, None)
                    .await
                    .unwrap();
                assert_eq!((who.id.as_str(), who.is_waiting), (name, is_waiting));
                assert_eq!(who.cluster.is_none(), is_waiting);
                let voters: Vec<_> = who.members.into_keys().collect();
                assert_eq!(voters.is_empty(), is_waiting);
            }

            // An older version closes the connection.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let place = PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port());
            tokio::task::spawn_local(async move { drop(listener.accept().await) });
            assert!(
                who_is(&TokioRuntime::new(), &place, None, None)
                    .await
                    .is_err()
            );
        });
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
            let (node, mut events) = a_node(1, None);
            let stumbling = Stumbling(Rc::new(Cell::new(2)));
            tokio::task::spawn_local(run_listener(stumbling, listener, node));

            let vote = RaftMsg::RequestVoteResp {
                term: 3,
                vote_granted: true,
            };
            // This is what version 0.1.0 sends.
            let link = Link::new(
                &TokioRuntime::new(),
                vec![PeerEndpoint::new("127.0.0.1", port)],
                None,
            );
            link.send(encode_command(&[RAFTMSG, b"7", &encode_raft_msg(&vote)]));
            let event = tokio::time::timeout(Duration::from_secs(30), events.recv()).await;
            let Ok(Some(Event::Inbound {
                from,
                msg,
                envelope,
            })) = event
            else {
                panic!("it does not hear the other node");
            };
            let postmark = Some(IpAddr::from([127, 0, 0, 1]));
            let expected = Envelope {
                postmark,
                ..Envelope::default()
            };
            assert_eq!((from, msg, envelope), (NodeId(7), vote, expected));
        });
    }

    #[test]
    fn a_node_refuses_what_is_for_somebody_else() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&rt, async {
            let vote = RaftMsg::RequestVoteResp {
                term: 3,
                vote_granted: true,
            };
            let message = |to| {
                let to = Some(NodeId(to));
                let envelope = Envelope {
                    to,
                    ..Envelope::default()
                };
                let envelope = envelope.to_bytes();
                encode_command(&[RAFTMSG, b"7", &encode_raft_msg(&vote), &envelope])
            };
            let (mut places, mut events) = (Vec::new(), Vec::new());
            for me in [1, 2] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener.local_addr().unwrap().port();
                places.push(PeerEndpoint::new("127.0.0.1", port));
                let (node, received) = a_node(me, None);
                events.push(received);
                let listening = run_listener(TokioRuntime::new(), listener, node);
                tokio::task::spawn_local(listening);
            }

            // It says so.
            let first = ("127.0.0.1", places[0].port);
            let mut stream = tokio::net::TcpStream::connect(first).await.unwrap();
            let messages = [message(0xabc), message(1), message(2)].concat();
            stream.write_all(&messages).await.unwrap();
            stream.shutdown().await.unwrap();
            let mut answers = String::new();
            stream.read_to_string(&mut answers).await.unwrap();
            let expected = "-ERR this is node 0000000000000001, not 0000000000000abc\r\n+OK\r\n\
                            -ERR this is node 0000000000000001, not 0000000000000002\r\n";
            assert_eq!(answers, expected);
            events[0].recv().await.unwrap();
            assert!(events[0].is_empty());

            // So whoever knows both of them finds the right one, even if it has a connection to the other.
            let link = Link::new(&TokioRuntime::new(), places, None);
            for to in [1, 2, 1] {
                link.send(message(to));
                let [first, second] = &mut events[..] else {
                    unreachable!();
                };
                let (is_first, limit) = (to == 1, Duration::from_secs(30));
                let arrives = async {
                    tokio::select! {
                        Some(_) = first.recv() => true,
                        Some(_) = second.recv() => false,
                    }
                };
                let which = tokio::time::timeout(limit, arrives).await;
                assert_eq!(which, Ok(is_first), "{to}");
            }
        });
    }

    #[test]
    fn a_node_says_that_it_belongs_to_another_cluster() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&rt, async {
            let vote = RaftMsg::PreVoteResp {
                term: 3,
                vote_granted: true,
            };
            let names = [None, Some(0), Some(7), Some(8)];
            let messages = names.map(|cluster| {
                let envelope = Envelope {
                    cluster,
                    ..Envelope::default()
                };
                let envelope = envelope.to_bytes();
                encode_command(&[RAFTMSG, b"2", &encode_raft_msg(&vote), &envelope])
            });
            let refusal = "-ERR this node belongs to the cluster 0000000000000007, \
                           not to 0000000000000008\r\n";
            for (own, last) in [(None, "+OK\r\n"), (Some(7), refusal)] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let place = listener.local_addr().unwrap();
                let (node, mut events) = a_node(1, own);
                tokio::task::spawn_local(run_listener(TokioRuntime::new(), listener, node));
                let mut stream = tokio::net::TcpStream::connect(place).await.unwrap();
                stream.write_all(&messages.concat()).await.unwrap();
                stream.shutdown().await.unwrap();
                let mut answers = String::new();
                stream.read_to_string(&mut answers).await.unwrap();
                assert_eq!(answers, ["+OK\r\n", "+OK\r\n", "+OK\r\n", last].concat());
                // It is the node that decides, and its log says it as well.
                for cluster in names {
                    let Some(Event::Inbound { envelope, .. }) = events.recv().await else {
                        panic!("the node does not get it");
                    };
                    assert_eq!(envelope.cluster, cluster);
                }
            }
        });
    }
}

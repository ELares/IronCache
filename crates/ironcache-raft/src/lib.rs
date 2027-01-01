// SPDX-License-Identifier: MIT OR Apache-2.0
//! Hand-rolled, Env-respecting Raft control plane (ADR-0027, CONTROL_PLANE.md #73).
//!
//! This crate is a PURE step engine for the Raft consensus algorithm (Ongaro &
//! Ousterhout, "In Search of an Understandable Consensus Algorithm", sections
//! 5.1 to 5.4). It performs no I/O, owns no clock, owns no RNG, and knows nothing
//! about transport. Every effect a step intends (outbound messages, timer arm /
//! cancel, persistence) is returned through the [`Effects`] set and the
//! [`RaftStorage`] seam; every read of virtual time arrives as a [`Monotonic`]
//! argument and every random draw goes through the narrow [`RaftRng`] seam. That
//! is what lets the SAME compiled engine be driven byte-identically in a
//! deterministic simulation (`ironcache-sim`), and run for real with the network, the
//! clock and the files of `ironcache-raft-net`; only the adapter differs (ADR-0027).
//!
//! ## What it does
//!
//! It elects a LEADER (sections 5.2 and 5.4.1), at most one per term. A bug there is
//! split-brain, so the tests run many elections with many seeds in the simulation.
//! Before a node begins a new term, it asks whether the others would vote for it, and
//! a leader that hears too few of them steps down.
//!
//! The leader REPLICATES THE LOG (section 5.3): it sends its entries to the followers
//! ([`RaftMsg::AppendEntries`]) with the `(prev_log_index, prev_log_term)`
//! consistency check (Figure 2, AppendEntries rules 1-5). They truncate
//! conflicts and append, and the leader advances its `commitIndex` under the
//! section-5.4.2 "commit-only-current-term" rule (THE Figure-8 safety rule:
//! entries from a prior term are never committed by counting replicas alone; they
//! commit transitively only once a current-term entry above them commits). Clients
//! propose entries through [`RaftNode::propose`]. Every node gives the committed
//! entries to its [`StateMachine`], in the same order.
//!
//! Who belongs to the cluster is in the log as well: the voters, and the LEARNERS, which get
//! the log, but have no vote yet. The first leader writes down all of them
//! ([`EntryPayload::Members`]). After that the list only changes by one node at a time
//! ([`EntryPayload::ConfigChange`], section 6; NOT joint consensus), so the old and new majorities
//! always overlap. That makes it safe that a node adopts a new list the moment it APPENDS such an
//! entry (not when it commits). See [`Members`] and [`MembershipChange`].
//!
//! The beginning of the log can be replaced by a snapshot of the state (section 7), which a follower
//! gets in pieces. Other than who the members are, the engine does not look at what an entry says.
//!
//! ## The step surface
//!
//! A node reacts to exactly two inputs, mirroring the [`ironcache_sim::SimNode`]
//! shape it is tested against:
//!
//! - [`RaftNode::on_message`] - an inbound [`RaftMsg`] from a peer.
//! - [`RaftNode::on_timer`] - an armed timer ([`ELECTION_TIMEOUT`] or
//!   [`HEARTBEAT`]) expiring.
//!
//! plus [`RaftNode::start`], called once when the node is first driven (the sim
//! adapter invokes it on the node's first callback) to arm the initial election
//! timer. Each entry point takes the current [`Monotonic`] time, a
//! [`RaftRng`], the input, and an `&mut Effects` to record sends and timer ops;
//! persistent state (current term, vote, log) is written through [`RaftStorage`]
//! DURING the step. The caller (the sim adapter, or production transport) drains
//! [`Effects`] after the call returns.
//!
//! ## Anchoring
//!
//! The term and vote rules are implemented verbatim from the paper's Figure 2
//! ("RequestVote RPC", "AppendEntries RPC", and "Rules for Servers") and section
//! 5.4.1 (the up-to-date-log comparison). The exact rules are restated at each
//! handler.

#![forbid(unsafe_code)]

use core::ops::RangeInclusive;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use ironcache_env::Monotonic;

// What others need of these is re-exported here.
mod beginning;
mod members;
mod raft_config;
mod raft_effects;
mod raft_sm;
mod raft_storage;
mod raft_types;
use beginning::Blank;
pub use beginning::{LogEnd, Reached};
pub use members::Members;
pub use raft_config::*;
pub use raft_effects::*;
pub use raft_sm::*;
pub use raft_storage::*;
pub use raft_types::*;

// ---------------------------------------------------------------------------
// The node.
// ---------------------------------------------------------------------------

/// The decoded fields of a [`RaftMsg::InstallSnapshot`], bundled so
/// [`RaftNode::on_install_snapshot`] stays under the argument cap (the message gained
/// config-baseline fields and the `offset` / `done` chunk fields).
/// Constructed in the `on_message` dispatch and moved in.
struct InstallSnapshotArgs {
    /// The leader's term.
    term: u64,
    /// The leader id (recorded / redirected to, mirrors AppendEntries).
    leader_id: NodeId,
    /// The snapshot's last included log index.
    last_included_index: u64,
    /// The term of the snapshot's last included entry.
    last_included_term: u64,
    /// The byte offset of this chunk (`0` is the first chunk; restarts the buffer).
    offset: u64,
    /// The snapshot bytes for THIS chunk (`[offset, offset + data.len())`).
    data: Vec<u8>,
    /// `true` on the last chunk (install on this chunk only).
    done: bool,
    /// Who the members were at `last_included_index`.
    members: Members,
}

/// Chunked-InstallSnapshot RECEIVE BUFFER: a follower's in-progress reassembly of a
/// leader's snapshot that is arriving in [`RaftMsg::InstallSnapshot`] chunks (Raft Figure
/// 13). Held only WHILE a chunked transfer is in flight (`None` otherwise), it accumulates
/// the chunk bytes contiguously from offset 0 and is consumed (validated + installed) only
/// when the FINAL (`done`) chunk arrives. A fresh first chunk (`offset == 0`) REPLACES any
/// prior buffer -- so a leader change, a restarted transfer, or a follower that fell out of
/// sync simply starts over -- which is why a partial transfer can never be installed: the
/// install runs exclusively on `done` after a contiguous `0..len` accumulation.
///
/// The buffer is keyed by the snapshot meta (`last_included_index` / `last_included_term`)
/// the first chunk carried; a later chunk whose meta disagrees is treated as a NEW transfer
/// and (because the offset will not match) is rejected, forcing the leader to restart from
/// offset 0. This keeps the follower from splicing two different snapshots' bytes together.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SnapshotRx {
    /// The transferring snapshot's last included index (from the first chunk).
    last_included_index: u64,
    /// The transferring snapshot's last included term (from the first chunk).
    last_included_term: u64,
    /// Who the members were then, as the first chunk says.
    members: Members,
    /// The contiguously accumulated snapshot bytes so far (`data.len()` is the next
    /// expected chunk offset).
    data: Vec<u8>,
}

/// What another node gets from its leader if the entries that it needs are not in the log any more: first the snapshot, one
/// piece after the other, and then what comes after it in the log. That can be a lot, and links can be slow, so there is only
/// one of these parts on its way at a time. This is the one that the node has not confirmed yet.
#[derive(Debug, Clone, Copy)]
struct Part {
    /// The last entry that the snapshot stands for.
    last_included_index: u64,
    what: What,
    /// When it was sent.
    sent: Monotonic,
}

/// What is in a [`Part`].
#[derive(Debug, Clone, Copy)]
enum What {
    /// The piece of the snapshot that begins here.
    Piece(u64),
    /// All entries after the snapshot, at least up to this one.
    Entries(u64),
}

/// While another node gets the last snapshot, or what comes after it, a leader puts off the next one, until its log is so many
/// times as long as usual.
const LONGEST_LOG: u64 = 16;

/// A single Raft node: the pure step engine.
///
/// Holds the node's identity, the CONFIGURATION (the voter set + the learner set,
/// DERIVED FROM THE LOG, section 6), the volatile role and the in-flight
/// vote tally, the timing config, and the persistent [`RaftStorage`]. It is driven by
/// [`RaftNode::start`] once, then [`RaftNode::on_message`] / [`RaftNode::on_timer`] per
/// event. It reads time only via the `now` argument and randomness only via the
/// [`RaftRng`] argument; it never blocks and performs no I/O.
#[derive(Debug)]
pub struct RaftNode<S: RaftStorage, M: StateMachine = CountingSm> {
    /// This node's id.
    id: NodeId,
    /// Who belongs to the cluster: the voters are counted in every majority (election and
    /// commit), and the learners get the log, too, but are NEVER counted. Seeded from the constructor's
    /// argument, then RECOMPUTED from the log whenever the log changes: a node ADOPTS a new
    /// configuration the moment it APPENDS an [`EntryPayload::Members`] or
    /// [`EntryPayload::ConfigChange`] entry (Raft section 6,
    /// the append-time rule that keeps single-server changes safe). The voters may or may not include
    /// `id` (a removed leader is no longer a voter), and there are no learners unless a membership
    /// change has introduced one.
    members: Members,
    /// Who the members were as of the last snapshot. The live [`members`](RaftNode::members)
    /// are these plus what the entries surviving in the log above the snapshot say. Kept so
    /// [`recompute_config_from_log`] can rebuild them after a truncation (which may remove
    /// such entries) without the compacted-away prefix. Without a snapshot these are the
    /// voters from the constructor.
    ///
    /// [`recompute_config_from_log`]: RaftNode::recompute_config_from_log
    config_baseline: Members,
    /// The current role (volatile; rebuilt from persistence + elections on boot).
    role: Role,
    /// Votes received in the current term while a `Candidate` (includes self).
    /// Empty unless `role == Candidate`.
    votes: BTreeSet<NodeId>,
    /// PRE-VOTE round state (Ongaro section 9.6). When a `Follower`'s election timer fires
    /// and [`RaftConfig::pre_vote`] is on, the node enters a pre-candidate state WITHOUT
    /// changing its `role` (it stays a `Follower` for every other purpose, so Election
    /// Safety reasoning and the public `Role` enum are untouched): it broadcasts
    /// [`RaftMsg::PreVote`] for the HYPOTHETICAL term `current_term + 1` and tallies grants
    /// here (its own id is inserted on entry, a quorum-of-1 single node converting at once).
    /// `Some(set)` means a pre-vote round is in flight at term `pre_vote_term`; `None` means
    /// no round is active. Cleared on conversion to a real candidate, on a real
    /// AppendEntries / step-down (a live leader aborts the round), and on a higher-term
    /// observation. Pre-vote NEVER persists term or vote on any node, so it perturbs no
    /// persistent state and the round is purely volatile.
    pre_votes: Option<BTreeSet<NodeId>>,
    /// The HYPOTHETICAL term the in-flight pre-vote round targets (the node's
    /// `current_term + 1` at the moment the round started). A [`RaftMsg::PreVoteResp`] is
    /// tallied only if its echoed `term` equals this, so a stale reply (from a prior round,
    /// or after the term advanced) is discarded. Meaningless when `pre_votes` is `None`.
    pre_vote_term: u64,
    /// The instant this node last heard from a VALID CURRENT-TERM LEADER (an accepted
    /// AppendEntries or InstallSnapshot), if any (LEADER-STICKINESS + the pre-vote-grant
    /// gate, Ongaro section 9.6). A follower REFUSES a (pre-)vote when this is within the
    /// MINIMUM election timeout of `now`: a fresh leader means no election is warranted, so
    /// a single disruptive / flapping server cannot force the cluster to elect. Set on every
    /// accepted current-term AppendEntries / InstallSnapshot; left as `None` until the node
    /// first hears from a leader (so a brand-new node never spuriously rejects, which would
    /// stall the very first election), and `None` again once the leader has left the cluster.
    /// Read-only outside the (pre-)vote grant path.
    last_leader_contact: Option<Monotonic>,
    /// When this leader has last had an answer from each voter (CHECK-QUORUM, Ongaro section 6.2 / 9.6). Every
    /// answer of its term counts, also one that says no: then the other node has another log, but it follows this
    /// leader. On each heartbeat the leader counts how many voters it has heard from within an election timeout,
    /// and if that is NOT a quorum it STEPS DOWN (it has lost the majority and must not keep acting as leader).
    /// Only populated while `role == Leader`; cleared on step-down and re-seeded on election.
    quorum_contact: BTreeMap<NodeId, Monotonic>,
    /// The leader THIS node currently recognizes for its term, if any. This is a PASSIVE RECORD
    /// of information the engine already observes - the AppendEntries sender it accepts, the higher-term
    /// step-down sender, or self on winning - and is NEVER read by any vote / commit / append
    /// decision or by any [`Effects`] computation. It exists so a follower can be told
    /// (through the production adapter's status watch) WHICH peer to forward a proposal
    /// to. Because it feeds no decision and changes no effect, every DST scenario
    /// replays byte-identically with it present. Set when a current-term AppendEntries
    /// is accepted, set to self on becoming leader, cleared as soon as the election timer
    /// runs out (nothing has come from the leader for that long, so with pre-vote also
    /// before there is an election), when the leader says that it has left the cluster, and on
    /// the higher-term step-down (the new leader is not yet known). So a node that is cut off
    /// from the others knows no leader.
    leader_id: Option<NodeId>,
    /// See [`contradicted_by`](RaftNode::contradicted_by).
    contradicted_by: Option<(NodeId, u64)>,
    /// `None`: this node has everything that it has ever confirmed ([`is_whole`](RaftNode::is_whole)).
    blank: Option<Blank>,
    /// Timing parameters.
    config: RaftConfig,
    /// Persistent state (term, vote, log).
    storage: S,
    /// Volatile state on ALL servers (Figure 2): the highest log index known to be
    /// committed. Monotonic; initialized to 0. A follower advances it from
    /// `leader_commit`; the leader advances it under the section-5.4.2 rule.
    commit_index: u64,
    /// Volatile state on ALL servers (Figure 2): the highest log index applied to
    /// the state machine. `last_applied <= commit_index` always; the apply pipeline
    /// advances it toward `commit_index`.
    last_applied: u64,
    /// Volatile LEADER state (Figure 2): per-peer index of the next log entry to
    /// send to that peer (initialized to `last_log_index + 1` on election). Only
    /// populated while `role == Leader`; cleared on step-down.
    next_index: BTreeMap<NodeId, u64>,
    /// Volatile LEADER state (Figure 2): per-peer highest log index known to be
    /// replicated on that peer (initialized to 0 on election). Only populated while
    /// `role == Leader`; cleared on step-down.
    match_index: BTreeMap<NodeId, u64>,
    /// How many entries this node has given to its [`StateMachine`]. The tests see by it that an entry was
    /// applied, and not only that `last_applied` has moved. Exposed via [`RaftNode::applied_count`].
    applied_count: u64,
    /// Whether the state machine has been told that it is up to date ([`StateMachine::caught_up`]).
    has_caught_up: bool,
    /// Which part of what they lack is on its way to whom. Only a leader has any. A new one begins with every node at the
    /// beginning: what it has saved for the same state need not be the same, byte for byte, as what the one before has.
    parts: BTreeMap<NodeId, Part>,
    /// Chunked InstallSnapshot, FOLLOWER state: the in-progress receive buffer for a
    /// snapshot arriving in chunks (Raft Figure 13). `None` when no chunked transfer is in
    /// flight; `Some` while one is being reassembled. Replaced by a fresh first chunk
    /// (`offset == 0`) and consumed (validated + installed) only on the final (`done`)
    /// chunk, so a partial transfer is NEVER installed. Volatile: a crash mid-transfer
    /// drops it (the leader restarts the transfer from offset 0). Empty unless a chunked
    /// install is in flight, so the non-snapshot path is byte-unchanged.
    snapshot_rx: Option<SnapshotRx>,
    /// The replicated state machine. Each committed entry is handed to
    /// [`StateMachine::apply`] exactly once, in index order, by
    /// [`RaftNode::apply_committed`]. The default `M = CountingSm` only counts them;
    /// the config state machine changes the cluster's `SlotMap`.
    sm: M,
}

impl<S: RaftStorage> RaftNode<S, CountingSm> {
    /// Construct a node `id` in a cluster of `voters`, backed by
    /// `storage` and timed by `config`, with the DEFAULT [`CountingSm`] state
    /// machine. The tests of elections and of the log use this; callers that need a real
    /// state machine use [`RaftNode::with_state_machine`].
    ///
    /// The node starts as a `Follower`; call [`RaftNode::start`] to arm its first
    /// election timer.
    #[must_use]
    pub fn new(id: NodeId, voters: BTreeSet<NodeId>, storage: S, config: RaftConfig) -> Self {
        Self::with_state_machine(id, voters, storage, config, CountingSm::new())
    }
}

impl<S: RaftStorage, M: StateMachine> RaftNode<S, M> {
    /// Construct a node with an EXPLICIT state machine `sm`. Identical to
    /// [`RaftNode::new`] except the caller supplies the `M: StateMachine` the apply
    /// pipeline drives (e.g. the config state machine over a
    /// `SlotMap`). The node starts as a `Follower`.
    ///
    /// The `voters` only count as long as neither the log nor the snapshot in `storage` says who the
    /// members are. Without any, the node waits until it hears that from a leader.
    #[must_use]
    pub fn with_state_machine(
        id: NodeId,
        voters: BTreeSet<NodeId>,
        mut storage: S,
        config: RaftConfig,
        mut sm: M,
    ) -> Self {
        // RECOVER FROM A PERSISTED SNAPSHOT (Raft section 7): if the storage holds a
        // snapshot, the state machine's state at `last_included_index` is in it, and the
        // surviving log is only the tail above it. Restore the machine and set the
        // commit / apply watermarks to the snapshot's index so the apply pipeline
        // replays ONLY the post-snapshot tail (never the compacted-away prefix). This is
        // the restart half of compaction: a node that compacted before crashing comes
        // back with its applied state intact without replaying the whole log. With no
        // snapshot (the default / pre-3c path) the watermarks start at 0, exactly as
        // before, so this is inert unless compaction was used.
        let (commit_index, last_applied) = match storage.load_snapshot() {
            Some((meta, data)) => {
                sm.restore(data);
                // This may be all that is left to do, if the node went down right after it had saved
                // the snapshot.
                storage.compact_to(meta.last_included_index);
                (meta.last_included_index, meta.last_included_index)
            }
            None => (0, 0),
        };
        // Configuration recovery: what the surviving log says about the members is replayed on
        // top of what the snapshot says. A node without one (a fresh node, or one whose whole
        // log is still there) begins with the constructor's voters.
        let config_baseline = storage
            .snapshot_members()
            .unwrap_or_else(|| Members::of(voters));
        let mut node = RaftNode {
            id,
            members: config_baseline.clone(),
            config_baseline,
            role: Role::Follower,
            votes: BTreeSet::new(),
            pre_votes: None,
            pre_vote_term: 0,
            last_leader_contact: None,
            quorum_contact: BTreeMap::new(),
            leader_id: None,
            contradicted_by: None,
            blank: None,
            config,
            storage,
            commit_index,
            last_applied,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            parts: BTreeMap::new(),
            snapshot_rx: None,
            // The apply witness counts entries applied THIS process; a restore from a
            // snapshot did not stream entries through `apply`, so it starts at 0 (it is
            // a per-run hook-ran witness, not a persisted count).
            applied_count: 0,
            has_caught_up: false,
            sm,
        };
        // Adopt the configuration the SURVIVING LOG implies: the baseline plus every
        // `ConfigChange` entry still present (Raft section 6, append-time adoption). With
        // no `ConfigChange` entries this is exactly `config_baseline`, so the default /
        // static-membership path keeps `voters` == the constructor argument byte-for-byte.
        node.recompute_config_from_log();
        node.note_what_is_there();
        node
    }

    /// Arm the initial election timer. Call exactly once, right after construction
    /// (the sim adapter does so immediately after `add_node`). Without this a fresh
    /// follower would never time out and the cluster would never elect a leader.
    pub fn start(&mut self, _now: Monotonic, rng: &mut dyn RaftRng, out: &mut Effects) {
        self.arm_election_timer(rng, out);
    }

    // -- read accessors -----------------------------------------------------

    /// This node's current role.
    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    /// This node's persisted current term.
    #[must_use]
    pub fn current_term(&self) -> u64 {
        self.storage.current_term()
    }

    /// Whether this node currently believes it is leader.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    /// The leader this node currently recognizes for its term, if any. A PASSIVE record (see the `leader_id` field): it never
    /// influences a decision, so reading it cannot perturb consensus. A leader returns
    /// `Some(self)`; a follower returns the current-term leader it last accepted an
    /// AppendEntries from; a candidate (or a node that has just stepped down to a
    /// higher term whose new leader is not yet known) returns `None`. The production
    /// adapter surfaces this through its status watch so a follower can forward a
    /// proposal to the right peer.
    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    /// The leader that has another entry in its log where this node knows that its own one is committed, and
    /// where that is. This node does not follow such a leader.
    ///
    /// What is committed never changes. So this only happens if nodes have lost something that they had
    /// confirmed: somebody has put an older log back, or none. Nobody can tell from here on which side that
    /// was. It is forgotten once this node agrees with a leader again.
    #[must_use]
    pub fn contradicted_by(&self) -> Option<(NodeId, u64)> {
        self.contradicted_by
    }

    /// This node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    #[must_use]
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// The storage, for what it keeps besides. Whatever this node has written there has to stay as it is.
    #[must_use]
    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }

    /// The highest log index known to be committed (volatile, monotonic; section
    /// 5.3 / Figure 2 `commitIndex`). A committed entry is durable: it is present
    /// on a majority and will never be overwritten (State Machine Safety).
    #[must_use]
    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    /// The highest log index applied to the state machine (volatile; Figure 2
    /// `lastApplied`). Always `<= commit_index`.
    #[must_use]
    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    /// How many entries this node has applied. Equals `last_applied` in steady
    /// state; exposed separately so a test can prove the apply hook actually ran
    /// (not just that the watermark moved).
    #[must_use]
    pub fn applied_count(&self) -> u64 {
        self.applied_count
    }

    /// Whether this node has applied everything that was committed before it started
    /// ([`StateMachine::caught_up`]).
    #[must_use]
    pub fn has_caught_up(&self) -> bool {
        self.has_caught_up
    }

    /// Whether this node leads and knows which entries are committed. A new leader does not, because it can't
    /// tell which of the older ones are, until it has committed one of its own term (section 5.4.2). That one is
    /// above them all.
    #[must_use]
    pub fn knows_what_is_committed(&self) -> bool {
        self.role == Role::Leader
            && self.storage.term_at(self.commit_index) == self.storage.current_term()
    }

    /// Borrow the state machine, for test inspection of the applied config
    /// (e.g. projecting the `SlotMap` the config state
    /// machine has converged to).
    #[must_use]
    pub fn state_machine(&self) -> &M {
        &self.sm
    }

    // -- step entry points --------------------------------------------------

    /// Handle an inbound message `from` a peer at virtual time `now`.
    ///
    /// Dispatches on the message variant after applying the GLOBAL term rule
    /// ("All Servers": any RPC whose term exceeds ours steps us down and adopts
    /// it; see [`RaftNode::observe_term`]). Records sends / timer ops on `out` and
    /// writes persistence through storage.
    // Takes `msg` BY VALUE deliberately: this is the engine's step entry point and
    // transport hands ownership of the decoded message in. The engine moves the
    // `entries` of a message into the log. Matching by value here, not by reference.
    #[allow(clippy::needless_pass_by_value, clippy::too_many_lines)]
    pub fn on_message(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        from: NodeId,
        msg: RaftMsg,
        out: &mut Effects,
    ) {
        match msg {
            RaftMsg::RequestVote {
                term,
                candidate,
                last_log_index,
                last_log_term,
            } => {
                self.on_request_vote(
                    now,
                    rng,
                    term,
                    candidate,
                    last_log_index,
                    last_log_term,
                    out,
                );
            }
            RaftMsg::RequestVoteResp { term, vote_granted } => {
                self.on_request_vote_resp(now, rng, from, term, vote_granted, out);
            }
            RaftMsg::PreVote {
                term,
                candidate,
                last_log_index,
                last_log_term,
            } => self.on_pre_vote(now, term, candidate, last_log_index, last_log_term, out),
            RaftMsg::PreVoteResp { term, vote_granted } => {
                self.on_pre_vote_resp(now, rng, from, term, vote_granted, out);
            }
            RaftMsg::AppendEntries {
                term,
                leader,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.on_append_entries(
                now,
                rng,
                term,
                leader,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                out,
            ),
            RaftMsg::AppendEntriesResp {
                term,
                success,
                match_index,
            } => {
                self.on_append_entries_resp(now, rng, from, term, success, match_index, out);
            }
            RaftMsg::Propose { payload } => {
                // A client proposal (not a peer RPC); forward to the real entry
                // point. The returned index is for a direct caller; here we ignore it.
                let _ = self.propose(payload, now, rng, out);
            }
            RaftMsg::ForwardPropose { .. } | RaftMsg::ForwardProposeResult { .. } => {
                // Transport-level forwarding (see the variant docs): the production
                // adapter intercepts these BEFORE the engine and never delivers them
                // here. If one ever reaches the pure engine it is an inert no-op - the
                // engine takes NO consensus action on it, so no decision or Effect can
                // depend on the forwarding path. This keeps the DST trace unchanged.
            }
            RaftMsg::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                offset,
                data,
                done,
                members,
            } => self.on_install_snapshot(
                now,
                rng,
                InstallSnapshotArgs {
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    offset,
                    data,
                    done,
                    members,
                },
                out,
            ),
            RaftMsg::InstallSnapshotResp {
                term,
                last_included_index,
                installed,
                next_offset,
            } => {
                self.on_install_snapshot_resp(
                    now,
                    rng,
                    from,
                    term,
                    last_included_index,
                    installed,
                    next_offset,
                    out,
                );
            }
        }
    }

    /// Handle a timer `token` ([`ELECTION_TIMEOUT`] or [`HEARTBEAT`]) firing at
    /// virtual time `now`.
    pub fn on_timer(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        token: u64,
        out: &mut Effects,
    ) {
        match token {
            ELECTION_TIMEOUT => self.on_election_timeout(now, rng, out),
            HEARTBEAT => self.on_heartbeat_timer(now, rng, out),
            _ => {}
        }
    }

    // -- handlers -----------------------------------------------------------

    /// ELECTION TIMEOUT (Figure 2, "Candidates": on conversion to candidate, start
    /// election). Fires on a `Follower` or `Candidate`. A `Leader` ignores it (it
    /// has no election timer armed; this guard is belt-and-suspenders against a
    /// stale event).
    ///
    /// With [`RaftConfig::pre_vote`] ON (the default, Ongaro section 9.6) the node first
    /// runs a PRE-VOTE round (`start_pre_vote`): it polls peers for a HYPOTHETICAL vote at
    /// `current_term + 1` WITHOUT incrementing any term, and only converts to a real
    /// candidate once a quorum grants the pre-vote. This stops a partitioned / rejoining
    /// node from disrupting a stable leader by inflating the term. With pre-vote OFF (or a
    /// trivial single-voter cluster, where the pre-vote quorum is self and passes at once)
    /// it starts a real election immediately (`start_real_election`): the pre-refinement
    /// behaviour. Either way the election timer is re-armed with fresh jitter.
    fn on_election_timeout(&mut self, now: Monotonic, rng: &mut dyn RaftRng, out: &mut Effects) {
        if self.role == Role::Leader {
            return;
        }
        // A node that is NOT a voter in its own (log-derived) configuration must not
        // start an election. A LEARNER is non-voting (it replicates but never campaigns,
        // Raft section 6), and neither does a node already REMOVED from the cluster (or not yet
        // added as a voter). We RE-ARM the timer so it keeps a timer live (a learner being promoted,
        // or a node about to be added, becomes a voter the moment its log gains the
        // AddVoter/PromoteLearner entry, after which a later timeout campaigns normally).
        //
        // But a node that is being removed goes on until that is committed. Its own vote does not
        // count any more.
        //
        // And a node that may have forgotten something would not be the right one either.
        if !self.is_still_needed() || !self.may_vote_for(self.log_end()) {
            self.arm_election_timer(rng, out);
            return;
        }

        // PRE-VOTE (Ongaro section 9.6): poll for a hypothetical vote BEFORE bumping the
        // term. A single-voter cluster's pre-vote quorum is self, which `start_pre_vote`
        // satisfies instantly and so converts straight to a real election (the trivial
        // self-elect is preserved). With pre-vote OFF we campaign immediately as before.
        if self.config.pre_vote {
            self.start_pre_vote(now, rng, out);
        } else {
            self.start_real_election(now, rng, out);
            self.arm_election_timer(rng, out);
        }
    }

    /// Begin a PRE-VOTE round (Ongaro dissertation section 9.6). The node stays a
    /// `Follower` for every other purpose (its `role`, `current_term`, and `votedFor` are
    /// UNCHANGED -- a pre-vote NEVER persists state on the pre-candidate), enters the
    /// volatile pre-candidate state ([`pre_votes`](RaftNode::pre_votes) seeded with self at
    /// `pre_vote_term = current_term + 1`), and broadcasts [`RaftMsg::PreVote`] to every
    /// OTHER voter carrying its last-log `(index, term)`. Self counts as one pre-vote grant,
    /// so a single-voter cluster (or a cluster where every other voter is unreachable but a
    /// majority is self) reaches the pre-vote quorum at once and converts straight to a real
    /// election via [`maybe_promote_pre_candidate`]. The election timer is re-armed so a
    /// pre-vote round that wins no quorum simply expires and retries (no term was burned).
    fn start_pre_vote(&mut self, now: Monotonic, rng: &mut dyn RaftRng, out: &mut Effects) {
        let pre_term = self.storage.current_term() + 1;
        self.pre_vote_term = pre_term;
        let mut tally = BTreeSet::new();
        tally.insert(self.id);
        self.pre_votes = Some(tally);
        // There may still be a leader, but not one that this node could forward anything to.
        // The next AppendEntries sets it again.
        self.leader_id = None;

        let last_log_index = self.storage.last_log_index();
        let last_log_term = self.storage.last_log_term();
        for &peer in &self.members.voters {
            if peer != self.id {
                out.send(
                    peer,
                    RaftMsg::PreVote {
                        term: pre_term,
                        candidate: self.id,
                        last_log_index,
                        last_log_term,
                    },
                );
            }
        }
        // Re-arm so a lost pre-vote round retries later (no term was incremented, so this
        // re-arm is the ONLY cost of a failed round -- the disruption-free property).
        self.arm_election_timer(rng, out);
        // A trivial (single-voter) cluster's self pre-vote is already a quorum: promote now.
        self.maybe_promote_pre_candidate(now, rng, out);
    }

    /// Convert a pre-candidate to a REAL candidate once its pre-vote tally is a quorum of
    /// the voter set (Ongaro section 9.6). Only meaningful while a pre-vote round is in
    /// flight ([`pre_votes`](RaftNode::pre_votes) is `Some`); a no-op otherwise. On reaching
    /// the quorum it clears the pre-vote state and runs the deferred real election
    /// (`start_real_election`), which is the FIRST point any term is incremented.
    fn maybe_promote_pre_candidate(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) {
        let Some(tally) = self.pre_votes.as_ref() else {
            return;
        };
        // Count only grants from CURRENT-CONFIG VOTERS (a learner that pre-grants is inert),
        // mirroring the real-election quorum in `maybe_become_leader`.
        let needed = self.members.voters.len() / 2 + 1;
        let grants = tally
            .iter()
            .filter(|v| self.members.voters.contains(v))
            .count();
        if grants < needed {
            return;
        }
        // Pre-vote succeeded: the round is over and the deferred real election begins. Note
        // the election timer was already (re-)armed when the round started, so the real
        // election relies on that arm; `start_real_election` does NOT re-arm (avoiding a
        // second arm in the same logical timeout). This is the FIRST term increment.
        self.pre_votes = None;
        self.start_real_election(now, rng, out);
    }

    /// Start a REAL election (the term-incrementing campaign, Figure 2 "Candidates"): bump
    /// and persist `currentTerm`; vote for self (persisted); become `Candidate`; reset the
    /// vote tally to `{self}`; broadcast [`RaftMsg::RequestVote`] to every OTHER voter; then
    /// (a single-voter cluster) win at once. Does NOT arm the election timer -- the caller
    /// owns timer arming (the timeout path re-arms; the pre-vote-success path relies on the
    /// arm the round already issued), so this never double-arms in one logical timeout.
    fn start_real_election(&mut self, now: Monotonic, rng: &mut dyn RaftRng, out: &mut Effects) {
        let new_term = self.storage.current_term() + 1;
        self.storage.set_current_term(new_term);
        self.storage.set_voted_for(Some(self.id));
        self.role = Role::Candidate;
        self.votes.clear();
        self.votes.insert(self.id);
        // A real campaign ends any pre-vote round bookkeeping (we are past it now).
        self.pre_votes = None;
        // Starting an election: we no longer recognize any leader (passive record).
        // Cleared here, set again to self on winning or to the sender on accepting a
        // current-term AppendEntries. This is a record only; it changes no decision.
        self.leader_id = None;

        let last_log_index = self.storage.last_log_index();
        let last_log_term = self.storage.last_log_term();
        for &peer in &self.members.voters {
            if peer != self.id {
                out.send(
                    peer,
                    RaftMsg::RequestVote {
                        term: new_term,
                        candidate: self.id,
                        last_log_index,
                        last_log_term,
                    },
                );
            }
        }

        // A single-voter cluster: self-vote is already a majority, win at once.
        self.maybe_become_leader(now, rng, out);
    }

    /// REQUESTVOTE receiver (Figure 2, "RequestVote RPC, Receiver implementation",
    /// plus section 5.4.1 for the up-to-date check, plus the Ongaro section-4.2.3
    /// LEADER-STICKINESS disruptive-server mitigation).
    ///
    /// Order of operations:
    /// 0. LEADER-STICKINESS (section 4.2.3, when [`RaftConfig::pre_vote`] is on): if we have
    ///    heard from a VALID CURRENT LEADER within the MINIMUM election timeout, or are that leader and
    ///    have heard from a majority, IGNORE this
    ///    RequestVote entirely -- do NOT adopt its term and do NOT grant. A fresh leader means
    ///    no election is warranted, so a single disruptive / flapping server cannot force the
    ///    cluster to elect by inflating the term. (Paired with pre-vote, a disruptor cannot
    ///    even reach a real RequestVote, so this is the belt-and-suspenders backstop. With
    ///    pre-vote off it is also off, restoring the byte-identical legacy term-adopt path.)
    /// 1. "All Servers": if `term > currentTerm`, step down and adopt the term
    ///    (clearing `votedFor`), so a fresh term's first vote is grant-eligible.
    /// 2. Reply false (no grant) if `term < currentTerm` (rule 1), or if this node does not know who the
    ///    members are. It may have voted before, or confirmed an entry that the candidate lacks, and have
    ///    lost its disk since then.
    /// 3. Otherwise grant IFF (`votedFor` is null or already the candidate) AND
    ///    the candidate's log is at least as up-to-date as ours (rule 2). On a
    ///    grant: persist `votedFor = candidate` and RESET the election timer
    ///    (granting a vote is "hearing from a valid leader-to-be").
    // The decoded fields of the message, as in `on_append_entries`.
    #[allow(clippy::too_many_arguments)]
    fn on_request_vote(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        term: u64,
        candidate: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        out: &mut Effects,
    ) {
        // Step 0: leader-stickiness. A RequestVote arriving while a current leader is fresh
        // is the disruptive-server signature; refuse it WITHOUT adopting its (possibly
        // inflated) term, so a flapping node cannot depose a healthy leader. Gated on
        // `pre_vote` so disabling the refinements is a clean revert to the legacy path.
        if self.config.pre_vote && self.leader_is_fresh(now) {
            out.send(
                candidate,
                RaftMsg::RequestVoteResp {
                    term: self.storage.current_term(),
                    vote_granted: false,
                },
            );
            return;
        }

        self.observe_term(term, rng, out);
        let current = self.storage.current_term();

        let grant = if term < current {
            // Rule 1: a stale candidate term. Never grant.
            false
        } else {
            // term == current here (observe_term raised us if it was greater).
            let already = self.storage.voted_for();
            let free = already.is_none() || already == Some(candidate);
            free && self.may_vote_for(LogEnd {
                term: last_log_term,
                index: last_log_index,
            })
        };

        if grant {
            self.storage.set_voted_for(Some(candidate));
            // Granting a vote counts as recognizing a valid contender; back off our
            // own election timer so we do not immediately challenge the candidate
            // we just voted for (section 5.2).
            self.arm_election_timer(rng, out);
        }

        out.send(
            candidate,
            RaftMsg::RequestVoteResp {
                term: self.storage.current_term(),
                vote_granted: grant,
            },
        );
    }

    /// PREVOTE receiver (Ongaro section 9.6). A NON-BINDING poll: grant IFF the
    /// pre-candidate's log is at least as up-to-date as ours (section 5.4.1) AND no valid
    /// current leader is fresh (leader-stickiness, the same condition step 0 of
    /// [`on_request_vote`] uses). A pre-vote writes NO persistent state on EITHER side: it
    /// neither adopts the hypothetical `term` nor records a `votedFor`, so a node may grant
    /// pre-votes to several pre-candidates and a refused pre-vote costs nothing. A grant
    /// echoes the hypothetical `term` so the pre-candidate tallies only its current round.
    ///
    /// A refusal has the term of THIS node instead. If the others are behind, they get nothing for
    /// their next term, and this node gets nothing from them if its log is shorter. So without a leader they
    /// have to learn it, or there will never be one again.
    fn on_pre_vote(
        &mut self,
        now: Monotonic,
        term: u64,
        candidate: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        out: &mut Effects,
    ) {
        // A pre-vote NEVER mutates persistent state: do not call `observe_term`, do not set
        // `votedFor`. Grant only if (a) the hypothetical term is not stale relative to ours
        // (a pre-vote at a term we already exceed cannot help), (b) the candidate's log is
        // up-to-date, and (c) no fresh leader makes an election pointless (stickiness).
        let its = LogEnd {
            term: last_log_term,
            index: last_log_index,
        };
        let grant = term > self.storage.current_term()
            && self.may_vote_for(its)
            && !self.leader_is_fresh(now);
        let term = if grant {
            term
        } else {
            self.storage.current_term()
        };
        out.send(
            candidate,
            RaftMsg::PreVoteResp {
                term,
                vote_granted: grant,
            },
        );
    }

    /// PREVOTE response handler (Ongaro section 9.6). Tally a granted pre-vote from `from`
    /// IFF a pre-vote round is in flight and this reply is for it (`term == pre_vote_term`),
    /// then promote to a real candidate once the tally is a quorum
    /// ([`maybe_promote_pre_candidate`]). A stale grant (wrong term, or no round in flight)
    /// is ignored: its term is a hypothetical one, which no node is in. The term of a refusal is that
    /// of the other node, so it is adopted if it is newer, and the next round asks for a later one.
    fn on_pre_vote_resp(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        from: NodeId,
        term: u64,
        vote_granted: bool,
        out: &mut Effects,
    ) {
        if !vote_granted {
            self.observe_term(term, rng, out);
            return;
        }
        if term != self.pre_vote_term {
            return;
        }
        if let Some(tally) = self.pre_votes.as_mut() {
            tally.insert(from);
        }
        self.maybe_promote_pre_candidate(now, rng, out);
    }

    /// REQUESTVOTE response handler (Figure 2, "Candidates": if votes from majority
    /// of servers, become leader).
    ///
    /// If the response's term exceeds ours, step down (the "All Servers" rule).
    /// Otherwise, only a `Candidate` in the SAME term cares: a granted vote from
    /// the responding voter `from` is tallied (by id, so a duplicate grant is
    /// idempotent), and if the tally reaches a strict majority of the voter set we
    /// become leader. A stale-term response and a non-granting response are
    /// ignored. The granter's id is taken from the delivery's `from`, since the
    /// wire `RequestVoteResp` does not carry it (matching real Raft, where the RPC
    /// reply's sender is known by the transport).
    fn on_request_vote_resp(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        from: NodeId,
        term: u64,
        vote_granted: bool,
        out: &mut Effects,
    ) {
        if self.observe_term(term, rng, out) {
            // We stepped down; a stale candidacy's tally is irrelevant now.
            return;
        }
        if vote_granted {
            self.record_vote(now, rng, from, term, out);
        }
    }

    /// APPENDENTRIES receiver (Figure 2, "AppendEntries RPC, Receiver
    /// implementation", rules 1-5; section 5.3). This is now the real
    /// log-replication RPC (an empty `entries` is a heartbeat, the degenerate case
    /// of the same path).
    ///
    /// Order of operations:
    /// 1. "All Servers": adopt a strictly greater term (step down, clear vote).
    /// 2. RULE 1: reply false if `term < currentTerm` (a stale leader); the reply
    ///    carries our higher term so the stale leader steps down. We do NOT reset
    ///    our election timer for a stale leader.
    /// 3. `term == currentTerm`: a legitimate leader for this term. A `Candidate`
    ///    concedes and becomes a `Follower` (Figure 2, "Candidates"); RESET the
    ///    election timer (we have heard from the current leader).
    /// 4. RULE 2 (log consistency check): reply false if our log does not contain
    ///    an entry at `prev_log_index` whose term == `prev_log_term`. `prev_log_index
    ///    == 0` (the sentinel) always matches. On failure `match_index` tells the leader
    ///    where the two logs may still be the same
    ///    ([`last_that_may_match`](RaftNode::last_that_may_match)).
    /// 5. RULE 3 (conflict truncation) + RULE 4 (append): walk the incoming entries
    ///    against our log; at the first index whose term differs (a conflict) we
    ///    TRUNCATE from there and append the remaining incoming entries. Entries we
    ///    already hold identically are left untouched (so a duplicated/retried
    ///    AppendEntries does not truncate committed suffix - the section-5.3
    ///    idempotence the paper's rule 3 "(same index but different terms)" wording
    ///    requires).
    ///
    ///    What is COMMITTED is the same for every leader. So nothing up to `commit_index` is
    ///    ever written again, also not if a message was on its way for so long that the entries in it
    ///    are compacted away by now. If one of them is another one there, or the leader does not have it,
    ///    then there is no answer ([`contradicted_by`](RaftNode::contradicted_by)).
    /// 6. RULE 5: set `commit_index = min(leader_commit, index of last new entry)`,
    ///    then drive the apply pipeline. "Index of last new entry" is the index of
    ///    the LAST entry this RPC reconciled into our log (`prev_log_index +
    ///    entries.len()`), not our overall last index, so a lagging follower does
    ///    not over-advance commit past what this leader vouched for.
    /// 7. If the leader says with this that it has left the cluster, there is none any more, and the
    ///    next election begins soon ([`elect_soon`](RaftNode::elect_soon)).
    // Takes `entries` by value to match `on_message`'s by-value step surface (the
    // transport hands ownership of the decoded message in); we only borrow/slice it
    // here, hence the needless_pass_by_value allow, same as `on_message`.
    #[allow(clippy::too_many_arguments, clippy::needless_pass_by_value)]
    fn on_append_entries(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        term: u64,
        leader: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
        out: &mut Effects,
    ) {
        self.observe_term(term, rng, out);
        let current = self.storage.current_term();

        if term < current {
            // Rule 1: stale leader. Do not reset our timer; reply with our higher
            // term so the stale leader steps down. The match_index hint is moot on a
            // term-rejected reply (the leader will step down on the higher term).
            out.send(
                leader,
                RaftMsg::AppendEntriesResp {
                    term: current,
                    success: false,
                    match_index: self.storage.last_log_index(),
                },
            );
            return;
        }

        // Before the consistency check: even a check-failing AppendEntries is proof of a live leader, so this node must
        // not time out and disrupt it.
        self.hear_from_leader(leader, now, rng, out);

        // A leader sends all that it has from some place on, and the last one of these entries is from its own term.
        // What was decided before that term is all below that one. So a log that ends among the older entries that
        // this node knows to be decided is not a whole one. (An empty message that fits any log is only a sign of life.)
        let last_new_index = prev_log_index + u64::try_from(entries.len()).unwrap_or(u64::MAX);
        let is_sign_of_life = last_new_index == 0;
        if !is_sign_of_life
            && last_new_index <= self.commit_index
            && self.storage.term_at(self.commit_index) < current
        {
            self.contradicted_by = Some((leader, last_new_index));
            return;
        }

        // Rule 2: log consistency check. The log must contain an entry at
        // prev_log_index whose term matches prev_log_term. prev_log_index 0 (the
        // empty-log sentinel) always matches (term_at returns 0 == prev_log_term 0).
        // Up to `commit_index`, 0 means that the entry is compacted away.
        let term_there = self.storage.term_at(prev_log_index);
        let is_committed = prev_log_index <= self.commit_index;
        if term_there != prev_log_term && !(is_committed && term_there == 0) {
            if is_committed {
                self.contradicted_by = Some((leader, prev_log_index));
            } else {
                out.send(
                    leader,
                    RaftMsg::AppendEntriesResp {
                        term: current,
                        success: false,
                        match_index: self.last_that_may_match(prev_log_index),
                    },
                );
            }
            return;
        }

        // Rules 3 + 4: reconcile `entries` into our log. Find the first incoming
        // entry that is NOT already present-and-identical; truncate any conflicting
        // suffix from there, then append the rest. Entries we already hold are left
        // in place so a retransmitted prefix does not truncate (and potentially lose)
        // an already-committed suffix.
        let mut append_from = 0usize; // index into `entries` of the first to append
        let mut truncated = false; // whether a conflict truncation dropped a suffix
        for (i, entry) in entries.iter().enumerate() {
            // The 1-based log index this incoming entry would occupy.
            let idx = prev_log_index + 1 + u64::try_from(i).unwrap_or(u64::MAX);
            let existing_term = self.storage.term_at(idx);
            // Of each term there is only one entry at the same place, unless a node has lost its log, and
            // has voted once more in that term.
            let is_there = existing_term == entry.term
                && self
                    .storage
                    .entry_at(idx)
                    .is_none_or(|there| there == *entry);
            if !is_there && idx > self.commit_index {
                if existing_term != 0 {
                    // Rule 3: conflict (same index, different term). Truncate from here
                    // and append from this incoming entry onward.
                    self.storage.truncate_from(idx);
                    truncated = true;
                }
                // Else there is no existing entry here (term_at returns 0 past the end): from
                // this point on everything is genuinely new.
                append_from = i;
                break;
            }
            if !is_there && existing_term != 0 {
                self.contradicted_by = Some((leader, idx));
                return;
            }
            // Already present, or compacted away; skip.
            append_from = i + 1;
        }
        let appended = append_from < entries.len();
        if appended {
            self.storage.append_entries(&entries[append_from..]);
        }
        // APPEND-TIME ADOPTION (Raft section 6): a follower adopts the configuration
        // its log implies the instant a `ConfigChange` entry lands (or a truncation drops
        // one). Recompute only when this RPC actually CHANGED the surviving log (a
        // truncation or an append), so an idempotent retransmit does no work. With no
        // `ConfigChange` entries anywhere this is a no-op over the baseline, keeping the
        // default path byte-identical (it only ever changes the sets when a membership
        // entry is present). A follower's vote eligibility then reflects its own log's
        // config, which is exactly the section-6 caveat: a joining node that already holds
        // the AddVoter entry can vote, and the cluster does not deadlock.
        if truncated || appended {
            self.recompute_config_from_log();
        }

        // Rule 5: advance commit_index toward leader_commit, capped at the index of
        // the last entry THIS RPC vouched for (prev_log_index + entries.len()).
        self.hear_what_is_decided(leader, leader_commit.min(last_new_index), now, rng, out);
        // A new leader does not know yet which of the older entries are committed. It does once it has committed one
        // of its own term, because they are all below that one (section 5.4.2). Then `leader_commit` tells what this
        // node needs.
        if !self.has_caught_up
            && self.commit_index >= leader_commit
            && self.storage.term_at(leader_commit) == current
        {
            self.note_caught_up();
        }
        // If this entry was there to compare it.
        if self.storage.term_at(last_new_index) != 0 {
            self.contradicted_by = None;
        }
        if !is_sign_of_life {
            self.note_everything();
        }

        out.send(
            leader,
            RaftMsg::AppendEntriesResp {
                term: current,
                success: true,
                // The highest index we now agree with the leader on: the last entry
                // this RPC reconciled. Using last_new_index (not our overall last
                // index) keeps match_index honest if our log had a longer stale tail.
                match_index: last_new_index,
            },
        );
    }

    /// The leader of the current term has sent something, so it is alive. A candidate concedes (Figure 2, "Candidates"), and
    /// the election timer begins anew. For a while nobody gets a vote from this node
    /// ([`leader_is_fresh`](RaftNode::leader_is_fresh), Ongaro section 9.6), and it does not ask for any either.
    fn hear_from_leader(
        &mut self,
        leader: NodeId,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) {
        if self.role != Role::Follower {
            self.step_down_to_follower(out);
        }
        self.arm_election_timer(rng, out);
        self.leader_id = Some(leader);
        self.last_leader_contact = Some(now);
        self.pre_votes = None;
    }

    /// The leader says that everything up to `decided` is decided. So it is applied now.
    fn hear_what_is_decided(
        &mut self,
        leader: NodeId,
        decided: u64,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) {
        if decided <= self.commit_index {
            return;
        }
        // Before they are applied: that may compact them away.
        let has_left = self.has_left(leader, self.commit_index + 1..=decided);
        self.commit_index = decided;
        self.apply_committed(now);
        if has_left {
            self.elect_soon(rng, out);
        }
    }

    /// Whether the leader of this term leaves the cluster with one of these entries. It steps down as soon as that is
    /// decided, right after it has told the others ([`maybe_advance_commit`](RaftNode::maybe_advance_commit)). An entry of an
    /// earlier term does not count: the node has come back since then, or it would not be the leader.
    fn has_left(&self, leader: NodeId, mut decided: RangeInclusive<u64>) -> bool {
        let leaves = EntryPayload::ConfigChange(MembershipChange::RemoveVoter(leader));
        let term = self.storage.current_term();
        decided.any(|index| {
            let entry = self.storage.entry_at(index);
            entry.is_some_and(|entry| entry.term == term && entry.payload == leaves)
        })
    }

    /// The leader is gone, and has said so itself. So nobody waits for a sign of life from it, as after a crash: until there is
    /// another one, nothing can be decided. All others hear of it at about the same time, and chance says which of them is
    /// the first one to ask for the votes. If two of them are too close to each other, they try again like after any other
    /// election.
    fn elect_soon(&mut self, rng: &mut dyn RaftRng, out: &mut Effects) {
        self.leader_id = None;
        self.last_leader_contact = None;
        let longest = self.min_election_timeout() / 4;
        let longest = u64::try_from(longest.as_millis()).unwrap_or(u64::MAX);
        let after = Duration::from_millis(rng.gen_below(longest));
        out.set_timer(ELECTION_TIMEOUT, after);
    }

    /// APPENDENTRIES response handler (Figure 2, "Leaders": on AppendEntries
    /// response, update `nextIndex`/`matchIndex` and advance `commitIndex`).
    ///
    /// 1. "All Servers": a response with a greater term steps the leader down. We
    ///    return immediately in that case (the stale-leader bookkeeping is moot).
    /// 2. Only a `Leader` in the SAME term as the response cares (a stale response
    ///    from an old term is ignored).
    /// 3. On success: set `match_index[from] = msg.match_index` and `next_index[from]
    ///    = match_index + 1` (taking the MAX so a reordered/duplicated older success
    ///    cannot rewind progress), then try to advance our `commit_index` under the
    ///    section-5.4.2 rule.
    /// 4. On failure (and we did not step down): `next_index[from]` goes back to where the other
    ///    log may still be the same, by at least one, and we immediately retry from there. One step for
    ///    each entry (the paper's "decrement nextIndex and retry") would take a round trip each: for a
    ///    node that has missed much, that is longer than any leader lasts without a majority.
    ///    If that is before `match_index[from]`, it does not have any more what it had confirmed.
    #[allow(clippy::too_many_arguments)]
    fn on_append_entries_resp(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        from: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
        out: &mut Effects,
    ) {
        if self.observe_term(term, rng, out) {
            // We stepped down on a higher term; we are no longer leader.
            return;
        }
        if self.role != Role::Leader || term != self.storage.current_term() {
            // Stale response (old term) or we are not leader: ignore.
            return;
        }

        // CHECK-QUORUM (Ongaro section 6.2 / 9.6): the peer has heard from this leader and follows it.
        self.quorum_contact.insert(from, now);
        if success {
            self.note_match(now, from, match_index, out);
            // It has answered what was sent long after this part, but not the part. So that is lost, or the answer to
            // it is.
            let is_late = |part: &Part| {
                now.saturating_duration_since(part.sent) >= self.config.election_timeout_base
            };
            if let Some(part) = self.part_on_its_way(from).filter(is_late) {
                self.send_part_to(from, part.what, now, out);
            }
        } else {
            // It has less than it had confirmed. So its log is gone, or an older one is in its place, and nothing of
            // that counts any more. (Or the answer is older than what is known by now. The next one puts that right.)
            let known = self.match_index.entry(from).or_insert(0);
            if match_index < *known {
                *known = 0;
            }
            let next = self.next_index.entry(from).or_insert(1);
            *next = (*next - 1).min(match_index + 1).max(1);
            self.send_append_entries_to(from, now, out);
        }
    }

    /// `peer` has all entries up to `index`, so maybe a majority has now.
    fn note_match(&mut self, now: Monotonic, peer: NodeId, index: u64, out: &mut Effects) {
        // Nobody has more of this log than its leader.
        let index = index.min(self.storage.last_log_index());
        let known = self.match_index.entry(peer).or_insert(0);
        // An answer that comes late does not take anything back.
        *known = (*known).max(index);
        self.next_index.insert(peer, *known + 1);
        self.maybe_advance_commit(now, out);
    }

    /// Where the log of this node may still be the same as that of its leader, if it is not at `prev_log_index`:
    /// at its end if it is shorter. Else the entry there has the wrong term, and then that may be so for all
    /// entries of this term, so before the first one of them. What is committed is the same in any case.
    fn last_that_may_match(&self, prev_log_index: u64) -> u64 {
        let last = self.storage.last_log_index();
        if last < prev_log_index {
            return last;
        }
        let term = self.storage.term_at(prev_log_index);
        let is_right = |&index: &u64| self.storage.term_at(index) != term;
        let mut before = (self.commit_index..prev_log_index).rev();
        before.find(is_right).unwrap_or(self.commit_index)
    }

    /// HEARTBEAT timer (Figure 2, "Leaders": send empty AppendEntries to each
    /// server, repeat during idle periods). Only a `Leader` acts; a stale timer on
    /// a stepped-down node is ignored (and was cancelled on step-down anyway).
    ///
    /// CHECK-QUORUM (Ongaro section 6.2 / 9.6, when [`RaftConfig::check_quorum`] is on): a
    /// leader that has NOT had an answer from a QUORUM of voters within an election
    /// timeout has lost the majority and STEPS DOWN -- it stops believing it is leader, so it
    /// can no longer serve stale leader-only operations while partitioned away. We evaluate
    /// this BEFORE broadcasting: a stepped-down node sends no heartbeat. With check-quorum
    /// off the leader never self-deposes (the legacy behaviour), so the path is unchanged.
    fn on_heartbeat_timer(&mut self, now: Monotonic, rng: &mut dyn RaftRng, out: &mut Effects) {
        if self.role != Role::Leader {
            return;
        }
        if self.config.check_quorum && !self.has_quorum_contact(now) {
            // Lost quorum-contact: step down to follower (cancels HEARTBEAT) and re-arm the
            // election timer so this node can participate in the next election as a follower.
            // We do NOT bump the term -- this is a voluntary step-down, not a term advance.
            self.step_down_to_follower(out);
            self.leader_id = None;
            self.arm_election_timer(rng, out);
            return;
        }
        self.broadcast_heartbeat(now, out);
        out.set_timer(HEARTBEAT, self.config.heartbeat_interval);
    }

    /// Whether this LEADER has had an answer from a QUORUM of the current-config
    /// voters within the minimum election timeout of `now` (CHECK-QUORUM, Ongaro section
    /// 6.2 / 9.6). The leader counts ITSELF (it is trivially in contact with itself) plus
    /// every OTHER voter whose last answer is fresher than one
    /// minimum election timeout. A quorum is `voters/2 + 1`. A single-voter cluster is its
    /// own quorum, so it never steps down. Only voters count (learners are non-voting), and
    /// only peers in the CURRENT config (a contact record for a removed peer is ignored).
    fn has_quorum_contact(&self, now: Monotonic) -> bool {
        let voters = &self.members.voters;
        // The leader counts itself if it is still a voter (a leader mid-self-removal is not).
        let is_there = |&&node: &&NodeId| node == self.id || self.is_in_contact(node, now);
        voters.iter().filter(is_there).count() > voters.len() / 2
    }

    /// Whether `node` has given this leader an answer within the minimum election timeout of `now`.
    #[must_use]
    pub fn is_in_contact(&self, node: NodeId, now: Monotonic) -> bool {
        let last = self.quorum_contact.get(&node);
        last.is_some_and(|&last| now.saturating_duration_since(last) < self.min_election_timeout())
    }

    // -- internal transitions ----------------------------------------------

    /// The "All Servers" term rule (Figure 2): if `term > currentTerm`, set
    /// `currentTerm = term`, clear `votedFor`, and convert to `Follower`,
    /// re-arming the election timer. Returns `true` iff a step-down happened, so a
    /// caller can short-circuit stale-candidacy logic.
    ///
    /// This is the single chokepoint for term adoption; every handler calls it
    /// first, so no message is ever processed against a lower term, which is the
    /// core of term safety.
    ///
    /// TERM-INFLATION HARDENING (Pre-Vote + leader-stickiness, Ongaro section 9.6, now
    /// implemented): a stale node that cannot win NO LONGER forces term inflation here in the
    /// common case. With pre-vote on, such a node never reaches a real higher-term
    /// `RequestVote` (its pre-vote fails the up-to-date check / a fresh leader), so this
    /// chokepoint is not reached by its traffic; and a `RequestVote` arriving while a current
    /// leader is fresh is refused by [`on_request_vote`]'s stickiness gate BEFORE
    /// `observe_term`, so the term is not adopted. `observe_term` itself is unchanged (it
    /// remains the single, honest "adopt a strictly greater term" chokepoint for the cases
    /// that DO reach it -- a real higher-term leader / candidate); the refinements simply
    /// keep a disruptor's traffic from reaching it. `disruptive_stale_node_churns_term_*`
    /// pins both behaviours (the legacy churn with pre-vote OFF, the no-churn with it ON).
    fn observe_term(&mut self, term: u64, rng: &mut dyn RaftRng, out: &mut Effects) -> bool {
        if term > self.storage.current_term() {
            self.storage.set_current_term(term);
            self.storage.set_voted_for(None);
            let was_leader = self.role == Role::Leader;
            self.role = Role::Follower;
            self.votes.clear();
            // A new term ends any in-flight pre-vote round (it was for a now-stale term) and
            // clears leader quorum-contact tracking (we are no longer leader). Both volatile.
            self.pre_votes = None;
            self.quorum_contact.clear();
            // A higher term invalidates the leader we recognized (passive record):
            // the new term's leader is not yet known and will be set when its first
            // AppendEntries is accepted. A record only; changes no decision/effect.
            self.leader_id = None;
            // Drop leader-only volatile state (reinitialized on the next election).
            self.next_index.clear();
            self.match_index.clear();
            self.parts.clear();
            if was_leader {
                out.cancel_timer(HEARTBEAT);
            }
            // Adopting a new term resets our election timer: we have just learned of
            // activity at a higher term and should give it time to complete.
            self.arm_election_timer(rng, out);
            true
        } else {
            false
        }
    }

    /// Become a `Follower` without a term change (a `Candidate` conceding to a
    /// same-term leader; Figure 2, "Candidates": convert to follower on receiving
    /// AppendEntries from a leader of the current term).
    ///
    /// A `Leader` must never reach this (two leaders in one term is the very
    /// thing Election Safety forbids, and `observe_term` handles strictly-greater
    /// terms). We nonetheless cancel the HEARTBEAT timer if we were somehow a
    /// Leader here: it is cheap defense-in-depth on the split-brain-critical path so
    /// a future change cannot silently leave a stale heartbeat armed on a
    /// stepped-down node (the canary is the election-safety assertion, which would
    /// fire first).
    fn step_down_to_follower(&mut self, out: &mut Effects) {
        if self.role == Role::Leader {
            out.cancel_timer(HEARTBEAT);
        }
        self.role = Role::Follower;
        self.votes.clear();
        // Leader-only volatile state is meaningless once we are not leader; clear it
        // so a future re-election reinitializes it cleanly (Figure 2 reinitializes
        // nextIndex/matchIndex on every election). The check-quorum contact map is also
        // leader-only; drop it so a later re-election re-seeds it fresh.
        self.next_index.clear();
        self.match_index.clear();
        self.parts.clear();
        self.quorum_contact.clear();
    }

    /// Become `Leader` if the current vote tally is a strict majority of voters
    /// (Figure 2, "Candidates"). On winning: cancel the election timer; INITIALIZE
    /// the per-peer replication state (`nextIndex = lastLogIndex + 1`, `matchIndex =
    /// 0`, Figure 2 "Leaders"); append a no-op to our own log (section 8: a
    /// current-term entry the new leader can commit, which is also what lets the
    /// commit-only-current-term rule carry forward prior-term entries; see
    /// [`RaftNode::maybe_advance_commit`]); then broadcast the initial replication
    /// AppendEntries and arm the heartbeat timer.
    ///
    /// The first leader of a cluster writes down who the members are ([`EntryPayload::Members`]) in place of the no-op.
    ///
    /// `now` is the election instant: it SEEDS the check-quorum contact window
    /// ([`quorum_contact`](RaftNode::quorum_contact)) for every current voter, because
    /// winning a majority of votes IS quorum contact at this instant -- without the seed a
    /// fresh leader would spuriously step down on its very first heartbeat (no follower has
    /// acked yet). Inert when check-quorum is off (the field is then never read).
    fn maybe_become_leader(&mut self, now: Monotonic, rng: &mut dyn RaftRng, out: &mut Effects) {
        if self.role != Role::Candidate {
            return;
        }
        // Win on a strict majority of the CURRENT-CONFIG VOTER SET, counting only
        // votes FROM voters (a learner that grants a vote is replicating, not voting, so it
        // must not count toward the election quorum). With a static voter set the granted
        // votes are all from voters and `self.votes.len()` already equals the voter count,
        // so this is byte-identical to the pre-3d `self.votes.len() >= needed` check.
        let needed = self.members.voters.len() / 2 + 1;
        let votes_from_voters = self
            .votes
            .iter()
            .filter(|v| self.members.voters.contains(v))
            .count();
        if votes_from_voters < needed {
            return;
        }
        self.role = Role::Leader;
        // The last vote may have taken so long that this node has begun to ask for the next term.
        self.pre_votes = None;
        // We are the leader for this term (passive record): a forwarded proposal
        // routed here proposes locally rather than chaining. A record only.
        self.leader_id = Some(self.id);
        self.contradicted_by = None;
        self.becomes_whole();
        out.cancel_timer(ELECTION_TIMEOUT);

        // Initialize leader replication state for every peer (Figure 2, "Leaders":
        // on election, nextIndex = last log index + 1, matchIndex = 0). Our own
        // match is implicit (we always have our whole log); the commit counter
        // counts the leader itself separately. Replicate to LEARNERS too (they
        // catch up the log) -- they get markers and AppendEntries but are never counted
        // toward a quorum; the chain over voters AND learners is what ships them the log.
        let next = self.storage.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        self.parts.clear();
        for peer in self.members.all() {
            if peer != self.id {
                self.next_index.insert(peer, next);
                self.match_index.insert(peer, 0);
            }
        }
        // CHECK-QUORUM seed (Ongaro section 6.2 / 9.6): winning a majority of votes is proof
        // of quorum contact AT THIS INSTANT, so stamp `now` for every current voter. This is
        // the freshness baseline the heartbeat tick measures against; without it a leader
        // would self-depose on its first heartbeat before any follower has had a chance to
        // ack. Voters only (learners are non-voting and never counted). Inert with
        // check-quorum off.
        self.quorum_contact.clear();
        for &peer in &self.members.voters {
            self.quorum_contact.insert(peer, now);
        }

        // Append the election no-op (section 8; a current-term entry the leader can
        // commit, which also makes prior-term entries committable transitively).
        let next_index = self.storage.last_log_index() + 1;
        let term = self.storage.current_term();
        let payload = if self.members.cluster == 0 {
            self.members.cluster = 1 + rng.gen_below(u64::MAX);
            EntryPayload::Members(self.members.clone())
        } else {
            EntryPayload::Noop
        };
        self.storage.append(LogEntry {
            term,
            index: next_index,
            payload,
        });

        // Replicate (the no-op plus any backlog) to every peer and start heartbeats.
        self.broadcast_heartbeat(now, out);
        out.set_timer(HEARTBEAT, self.config.heartbeat_interval);
        // Alone it is a majority already, and nobody is going to answer. Without this it would not know what is in
        // its own log until somebody proposes something.
        self.maybe_advance_commit(now, out);
    }

    /// Broadcast a replication `AppendEntries` to every other voter AND learner (Figure
    /// 2, "Leaders"). Each peer's RPC carries `prev` and `entries`
    /// derived from that peer's `nextIndex`, so this is heartbeat AND log shipping in one:
    /// a caught-up peer gets an empty `entries` (a pure heartbeat), a lagging peer gets
    /// the entries it is missing. LEARNERS are replicated to exactly like voters (so they
    /// catch up); they simply never count toward a quorum. With no learners (the default)
    /// the iterated set is exactly the voter set, so the default path is byte-identical.
    fn broadcast_heartbeat(&mut self, now: Monotonic, out: &mut Effects) {
        // Collect the peer set first so the loop can take `&mut self` per send (a piece of a
        // snapshot is noted). The set is the voters + learners minus self, in a deterministic
        // order.
        let peers: Vec<NodeId> = self.members.all().filter(|&peer| peer != self.id).collect();
        for peer in peers {
            self.send_append_entries_to(peer, now, out);
        }
    }

    /// Send a single replication `AppendEntries` to `peer` from its `nextIndex`
    /// (Figure 2, "Leaders": send AppendEntries with log entries starting at
    /// nextIndex). `prev_log_index = nextIndex - 1`, `prev_log_term =
    /// term_at(prev_log_index)`, `entries = entries_from(nextIndex)`, `leader_commit
    /// = commit_index`. Only meaningful while `role == Leader`.
    ///
    /// If the entries that `peer` needs are not in the log any more, it gets the snapshot instead, one [`Part`] after the
    /// other. While one is on its way, all it gets is an empty message that fits any log. So it knows that there is a
    /// leader, and the leader learns that it is there. (Any other message says where the log of the leader ends.)
    fn send_append_entries_to(&mut self, peer: NodeId, now: Monotonic, out: &mut Effects) {
        let next = self.next_index.get(&peer).copied().unwrap_or(1);
        if self.part_on_its_way(peer).is_some() {
            self.send_entries_to(peer, 1, vec![], out);
        } else if next > self.last_in_snapshot() {
            // The entry before `next` has to be known, too, and the snapshot still says that for its last one.
            self.parts.remove(&peer);
            self.send_entries_to(peer, next, self.storage.entries_from(next), out);
        } else {
            self.send_part_to(peer, What::Piece(0), now, out);
        }
    }

    /// Send `peer` these entries, the first of which is the one with the index `next`.
    fn send_entries_to(&self, peer: NodeId, next: u64, entries: Vec<LogEntry>, out: &mut Effects) {
        let prev_log_index = next.saturating_sub(1);
        out.send(
            peer,
            RaftMsg::AppendEntries {
                term: self.storage.current_term(),
                leader: self.id,
                prev_log_index,
                prev_log_term: self.storage.term_at(prev_log_index),
                entries,
                leader_commit: self.commit_index,
            },
        );
    }

    /// The last entry that the snapshot stands for. None of the entries up to there is in the log any more. 0: there is no
    /// snapshot.
    fn last_in_snapshot(&self) -> u64 {
        let snapshot = self.storage.load_snapshot();
        snapshot.map_or(0, |(meta, _)| meta.last_included_index)
    }

    /// The part of what `peer` lacks that is on its way to it. `None`: there is none, or it is of no use any more, since
    /// there is a newer snapshot or `peer` does not need it.
    fn part_on_its_way(&self, peer: NodeId) -> Option<Part> {
        let (next, gone) = (*self.next_index.get(&peer)?, self.last_in_snapshot());
        let part = *self.parts.get(&peer)?;
        let is_needed = match part.what {
            What::Piece(_) => next <= gone,
            What::Entries(until) => next > gone && next <= until,
        };
        (is_needed && part.last_included_index == gone).then_some(part)
    }

    /// Send `peer` the next part of what it lacks, or the same one again.
    fn send_part_to(&mut self, peer: NodeId, what: What, now: Monotonic, out: &mut Effects) {
        let part = Part {
            last_included_index: self.last_in_snapshot(),
            what,
            sent: now,
        };
        self.parts.insert(peer, part);
        match what {
            What::Piece(offset) => self.send_piece_to(peer, offset, out),
            What::Entries(_) => {
                let next = self.next_index.get(&peer).copied().unwrap_or(1);
                self.send_entries_to(peer, next, self.storage.entries_from(next), out);
            }
        }
    }

    /// Whether another node that is there gets the last snapshot from this leader, or what comes after it. With a newer
    /// one it would have to begin again, and if there are enough changes, it would never get to the end.
    fn somebody_catches_up(&self, now: Monotonic) -> bool {
        // On a slow link nothing else gets through meanwhile, so it can be silent for a while.
        let patience = 2 * self.longest_election_timeout();
        let is_there = |peer: &NodeId| {
            let last = self.quorum_contact.get(peer);
            last.is_some_and(|&last| now.saturating_duration_since(last) < patience)
        };
        let mut others = self.members.all().filter(is_there);
        others.any(|peer| self.part_on_its_way(peer).is_some())
    }

    /// Send `peer` ONE piece of the snapshot (Raft Figure 13), the one that begins at `offset`: at most
    /// `snapshot_chunk_bytes`, and `done` if it goes up to the end. The slicing is a pure function of the snapshot's
    /// bytes and the configured size, so it replays byte-identically.
    ///
    /// The other node says where it wants to go on, which is never past the end. If it were, it would get an empty last
    /// piece.
    fn send_piece_to(&self, peer: NodeId, offset: u64, out: &mut Effects) {
        let Some((meta, data)) = self.storage.load_snapshot() else {
            return;
        };
        let term = self.storage.current_term();
        // Who the members were then, so the installing follower can rebuild its
        // configuration (its log below the snapshot is gone). Repeated on every chunk; the
        // follower adopts it only on `done`.
        let members = self.config_baseline.clone();

        let total = data.len();
        // Clamp the offset into range (a follower can never legitimately ask past the end,
        // but stay total): an out-of-range start yields an empty, `done` chunk.
        let start = usize::try_from(offset).unwrap_or(usize::MAX).min(total);
        // A chunk is at most `snapshot_chunk_bytes`; treat 0 as "the whole remainder" so a
        // misconfigured 0 never loops on empty chunks. The remainder bound keeps the last
        // chunk short.
        let chunk_cap = if self.config.snapshot_chunk_bytes == 0 {
            total
        } else {
            self.config.snapshot_chunk_bytes
        };
        let end = start.saturating_add(chunk_cap).min(total);
        let chunk = data[start..end].to_vec();
        // `done` exactly when this chunk reaches the end of the snapshot (the empty
        // end-of-stream case `start == end == total` is `done` too, so a zero-length
        // snapshot installs in a single empty `done` chunk).
        let done = end >= total;

        out.send(
            peer,
            RaftMsg::InstallSnapshot {
                term,
                leader_id: self.id,
                last_included_index: meta.last_included_index,
                last_included_term: meta.last_included_term,
                offset: start as u64,
                data: chunk,
                done,
                members,
            },
        );
    }

    /// Advance the leader's `commit_index` under the section-5.4.2 rule (THE
    /// Figure-8 safety rule). Find the highest index `N > commit_index` such that:
    ///
    /// - a MAJORITY of voters (counting the leader itself, whose whole log is
    ///   trivially replicated) have `match_index >= N`, AND
    /// - `log[N].term == currentTerm`.
    ///
    /// The second clause is the crux of 5.4.2: a leader NEVER commits an entry from
    /// a PRIOR term by counting replicas, because a later leader could still
    /// overwrite a prior-term entry that is merely present on a majority (Figure 8).
    /// A prior-term entry becomes committed only TRANSITIVELY: once a current-term
    /// entry above it reaches a majority and commits, every entry below it is
    /// committed by the Log Matching Property. Advancing commit then drives apply.
    fn maybe_advance_commit(&mut self, now: Monotonic, out: &mut Effects) {
        if self.role != Role::Leader {
            return;
        }
        let current_term = self.storage.current_term();
        let last = self.storage.last_log_index();
        // The majority is over the CURRENT-CONFIG VOTER SET (the latest config in
        // this leader's log), counting NEITHER learners NOR a self that is no longer a
        // voter (a leader mid-self-removal). With a static voter set this is exactly
        // `voters.len()/2+1` as before, so the default path is byte-identical.
        let majority = self.members.voters.len() / 2 + 1;
        // Does the leader count itself? Only if it is still a voter in the current config
        // (a leader that appended `RemoveVoter(self)` is not, and must not count itself
        // toward the very entry that removes it). It always holds its whole log, so when
        // it IS a voter it replicates every N <= last.
        let self_is_voter = self.members.voters.contains(&self.id);

        // Scan from the highest index downward; the first N that satisfies both
        // clauses is the new commit index (commit is monotone, so a higher N
        // dominates). Stop at commit_index + 1 (no point re-confirming what is
        // already committed).
        let mut new_commit = self.commit_index;
        let mut n = last;
        while n > self.commit_index {
            // Clause 2 (5.4.2): only current-term entries are committable by count.
            if self.storage.term_at(n) == current_term {
                // Count CURRENT-CONFIG VOTERS with match_index >= n. The leader counts
                // itself iff it is a voter; each peer counts iff it is a voter (learners
                // are excluded) AND its tracked match_index >= n.
                let mut replicated = u64::from(self_is_voter);
                for (&peer, &mi) in &self.match_index {
                    if self.members.voters.contains(&peer) && mi >= n {
                        replicated += 1;
                    }
                }
                if usize::try_from(replicated).unwrap_or(usize::MAX) >= majority {
                    new_commit = n;
                    break;
                }
            }
            n -= 1;
        }

        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            // The others hear of it now, and not only with the next heartbeat. This has to come first: what one of them has
            // not confirmed yet may be in the snapshot afterwards, and not in the log any more.
            self.broadcast_heartbeat(now, out);
            self.apply_committed(now);
            // That was an entry of this term, so there is no older one above it.
            self.note_caught_up();
        }

        // LEADER SELF-REMOVAL STEP-DOWN (Raft section 6): a leader that has
        // committed a `RemoveVoter(self)` is no longer part of the cluster and must yield.
        // We check after advancing commit above, so the removal step-down fires exactly when its
        // entry commits -- never before (it could otherwise step down while still needed to commit
        // the very removal entry on the new-config majority).
        if !self.is_still_needed() {
            self.step_down_to_follower(out);
            self.leader_id = None;
            // Re-arm the election timer like any step-down: the node is now a plain
            // follower (out of the cluster, but a leftover follower until the adapter
            // tears it down), and must not sit with no timer armed.
            self.arm_election_timer_now(out);
        }
    }

    /// Who the members are AS OF a given log index: the
    /// [`config_baseline`](RaftNode::config_baseline) with every [`EntryPayload::Members`] and
    /// [`EntryPayload::ConfigChange`] entry whose index is `<= index` replayed in log order
    /// on top. Scans only the surviving log tail (what the compacted-away prefix has said is
    /// already in the baseline), so it never reads a compacted index. Indices
    /// above `last_log_index` simply replay the whole surviving log; indices at or below
    /// the snapshot boundary replay nothing and return the baseline unchanged.
    ///
    /// This is the single source of truth for "what config did index N produce": for the live
    /// config (the whole log), the COMMITTED one (`commit_index`), and the one that goes into a
    /// snapshot (`last_included_index`), so they can never disagree on the fold.
    fn members_at(&self, index: u64) -> Members {
        let mut members = self.config_baseline.clone();
        let last = self.storage.last_log_index().min(index);
        for at in self.storage.log_start_index()..=last {
            match self.storage.entry_at(at).map(|entry| entry.payload) {
                Some(EntryPayload::Members(all)) => members = all,
                Some(EntryPayload::ConfigChange(change)) => members.change(change),
                _ => {}
            }
        }
        members
    }

    /// Whether the cluster may still need this node: it is a voter, or it was one before a
    /// change that is not committed yet, as far as it knows. In the latter case the others may not
    /// even have heard of the change. Then nobody else can win an election: to them it is a voter,
    /// and it has the newest log.
    fn is_still_needed(&self) -> bool {
        let was_voter = || {
            let before = self.voters_before();
            before.is_some_and(|voters| voters.contains(&self.id))
        };
        self.members.voters.contains(&self.id) || was_voter()
    }

    /// Whose votes counted before the last change of the members, if that is not committed yet, as far as this node knows.
    /// Then the others may never hear of the change, and decide something without it.
    #[must_use]
    pub fn voters_before(&self) -> Option<BTreeSet<NodeId>> {
        let change = self.membership_change_in_flight()?;
        Some(self.members_at(change - 1).voters)
    }

    /// Arm the election timer with NO rng (step-down convenience). The leader
    /// self-removal step-down happens inside `maybe_advance_commit`, which (matching the
    /// other commit-path callers) has no `RaftRng` handle; arming WITHOUT jitter here is
    /// safe because this node has just left the cluster and its election timing no longer
    /// affects consensus (it is being torn down by the adapter). Uses the base timeout, no
    /// random draw, so it perturbs no RNG stream. The normal jittered arm
    /// ([`arm_election_timer`]) is used everywhere a real election can result.
    fn arm_election_timer_now(&self, out: &mut Effects) {
        out.set_timer(ELECTION_TIMEOUT, self.config.election_timeout_base);
    }

    /// The apply pipeline (Figure 2, "All Servers": if `commitIndex > lastApplied`,
    /// increment `lastApplied` and apply `log[lastApplied]` to the state machine).
    ///
    /// For each newly-committed index `last_applied+1..=commit_index`, fetch the full
    /// [`LogEntry`] from storage and hand it to [`StateMachine::apply`]. The `applied_count`
    /// witness is kept in lockstep so a test can prove the hook ran. Idempotent and monotone:
    /// `last_applied` never exceeds `commit_index` and never moves backward, so an
    /// entry is applied EXACTLY ONCE, which is what keeps the state machine a
    /// faithful image of the committed prefix.
    fn apply_committed(&mut self, now: Monotonic) {
        while self.last_applied < self.commit_index {
            let next = self.last_applied + 1;
            // Fetch the committed entry to apply. It MUST exist: `commit_index` never
            // exceeds the leader-vouched / majority-replicated last index, so every
            // index up to it is present in this node's log. A missing entry would be a
            // commit-bookkeeping bug; surface it loudly rather than silently skipping.
            let entry = self
                .storage
                .entry_at(next)
                .expect("a committed index must have a log entry to apply");
            self.last_applied = next;
            if let EntryPayload::Members(members) = &entry.payload {
                // Now nobody can replace it any more.
                if self.storage.cluster() != Some(members.cluster) {
                    self.storage.set_cluster(members.cluster);
                }
            }
            self.sm.apply(&entry);
            // Keep the apply witness in lockstep with the state machine.
            self.applied_count += 1;
        }
        // Raft section 7: once the applied prefix is large enough, snapshot + compact.
        self.maybe_compact(now);
    }

    /// Everything that was committed before this node started has been applied: the state machine gets to know that,
    /// once.
    fn note_caught_up(&mut self) {
        if !self.has_caught_up {
            self.has_caught_up = true;
            self.sm.caught_up();
        }
    }

    /// THE COMPACTION TRIGGER (Raft section 7). When the number of log entries ABOVE
    /// the last snapshot exceeds [`RaftConfig::snapshot_threshold`] AND there is newly
    /// applied state to snapshot (`last_applied` is above the snapshot's
    /// `last_included_index`), serialize the state machine at `last_applied`, persist
    /// the snapshot, and compact the log to `last_applied`.
    ///
    /// While another node gets the last snapshot from this one, or what comes after it
    /// ([`somebody_catches_up`](RaftNode::somebody_catches_up)), there is no newer one, until the log is
    /// [`LONGEST_LOG`] times as long as usual.
    ///
    /// DETERMINISM: this reads no clock and no RNG and emits no [`Effects`]; the decision is a
    /// pure function of the log length, the applied prefix, the constant threshold, and, at a
    /// leader, of what the others have answered until `now`. So two replays compact at the SAME
    /// points. With the default `snapshot_threshold == 0` it never fires.
    ///
    /// SAFETY: it snapshots only `last_applied`, which is `<= commit_index`, i.e. a
    /// COMMITTED, durable prefix; compacting at-or-below it can never drop an entry the
    /// node still needs to apply, and the snapshot it leaves is a faithful image of a
    /// committed prefix.
    fn maybe_compact(&mut self, now: Monotonic) {
        let threshold = self.config.snapshot_threshold;
        if threshold == 0 {
            // Compaction disabled (the default): the log grows unbounded as before.
            return;
        }
        let snap_index = self.last_in_snapshot();
        // Nothing new applied since the last snapshot: nothing to compact to.
        if self.last_applied <= snap_index {
            return;
        }
        // Entries currently above the last snapshot. The compaction point is the
        // APPLIED watermark, so we only ever compact committed-and-applied state.
        let above_snapshot = self.last_applied - snap_index;
        if above_snapshot <= threshold {
            return;
        }
        let is_too_long = above_snapshot > threshold.saturating_mul(LONGEST_LOG);
        if !is_too_long && self.somebody_catches_up(now) {
            return;
        }
        // Snapshot the state machine at `last_applied` and persist it with the matching
        // meta, then drop the now-redundant log prefix. `term_at(last_applied)` is read
        // BEFORE the compaction so the snapshot records the correct last_included_term
        // (after compaction the storage answers that term from the snapshot meta).
        let last_included_index = self.last_applied;
        let last_included_term = self.storage.term_at(last_included_index);
        let data = self.sm.snapshot();
        // The snapshot also says who the members are. The compacted-away prefix's
        // `ConfigChange` entries are only in there from now on, so a restart restores
        // the config as `snapshot + surviving-log ConfigChange entries`. These are the members
        // AS OF the compaction point, NOT the live `self.members`:
        // those are derived from the ENTIRE log including UNCOMMITTED `ConfigChange`
        // entries above `last_applied` (append-time adoption), and if such an uncommitted
        // entry is later TRUNCATED (it was on a deposed leader's log) a baseline that folded
        // it could never un-adopt it -- the baseline is the recompute floor. We therefore
        // capture `members_at(last_included_index)`; since `last_included_index ==
        // last_applied <= commit_index`, this is exactly the COMMITTED config at the
        // snapshot point. Update the in-memory baseline to match (future recomputes scan
        // only the surviving tail on top of it).
        self.config_baseline = self.members_at(last_included_index);
        self.storage.save_snapshot(
            SnapshotMeta {
                last_included_index,
                last_included_term,
            },
            &self.config_baseline,
            &data,
        );
        self.storage.compact_to(last_included_index);
    }

    /// INSTALLSNAPSHOT receiver (Raft section 7 / Figure 13), CHUNKED. A leader is
    /// shipping its snapshot in bounded chunks because the entries this follower needs were
    /// already compacted on the leader.
    ///
    /// Order of operations (mirrors the other receivers):
    /// 1. "All Servers": adopt a strictly greater term (step down, clear vote), via
    ///    [`observe_term`], exactly like AppendEntries / RequestVote.
    /// 2. Reply false-by-term if `term < currentTerm` (a stale leader): just reply our
    ///    higher term so the stale leader steps down; do NOT install or reset the timer.
    /// 3. `term == currentTerm`: a legitimate leader. Concede candidacy, reset the
    ///    election timer (we heard from the leader), record the leader.
    /// 4. If this node has already committed what the snapshot stands for (`last_included_index <=
    ///    commit_index`), say so right away, whichever piece this is. (Never move backward.)
    /// 5. CHUNK ASSEMBLY (Figure 13's `offset` / `done`): on `offset == 0` (re)start the
    ///    receive buffer with the chunk's snapshot meta; on a later chunk, accept it ONLY if
    ///    its `offset` equals our accumulated length AND its meta matches the buffer (else
    ///    reject and reply the offset we next expect, so the leader restarts / continues).
    ///    Append the chunk's bytes. If `done == false`, reply our accumulated length and
    ///    stop (no install yet). Only on `done` do we proceed to install the assembled
    ///    snapshot -- a PARTIAL transfer is NEVER installed.
    /// 6. INSTALL ([`install_assembled_snapshot`](RaftNode::install_assembled_snapshot)):
    ///    persist the snapshot, restore the state machine, discard the log up to
    ///    `last_included_index` (keeping a longer VALID suffix per the paper), adopt the
    ///    config baseline, set `commit_index`/`last_applied`, then reply `installed`.
    ///
    /// FORWARD-ONLY SAFETY: a leader snapshots only its applied = committed prefix, so
    /// `last_included_index` is COMMITTED. Installing it moves this follower FORWARD to a
    /// committed prefix and can never overwrite a different committed entry at the same
    /// index (State-Machine-Safety), because two leaders can never commit conflicting
    /// entries at one index. The install is ATOMIC and happens ONLY on `done` after a
    /// contiguous `0..len` accumulation, so a dropped / reordered / duplicated chunk cannot
    /// install a half-received snapshot (the offset check rejects it).
    #[allow(clippy::needless_pass_by_value, clippy::too_many_lines)]
    fn on_install_snapshot(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        args: InstallSnapshotArgs,
        out: &mut Effects,
    ) {
        let InstallSnapshotArgs {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            offset,
            data,
            done,
            members,
        } = args;
        self.observe_term(term, rng, out);
        let current = self.storage.current_term();

        if term < current {
            // Stale leader: reply our higher term so it steps down; do not install or buffer.
            // A non-installed reply (the stale leader steps down on our higher term first, so
            // the offset is inert); `next_offset == 0` since we kept no buffer for it.
            out.send(
                leader_id,
                RaftMsg::InstallSnapshotResp {
                    term: current,
                    last_included_index,
                    installed: false,
                    next_offset: 0,
                },
            );
            return;
        }

        self.hear_from_leader(leader_id, now, rng, out);

        // All that it stands for is here already, so there is no need for the other pieces.
        if last_included_index <= self.commit_index {
            if ![0, last_included_term].contains(&self.storage.term_at(last_included_index)) {
                self.contradicted_by = Some((leader_id, last_included_index));
                return;
            }
            out.send(
                leader_id,
                RaftMsg::InstallSnapshotResp {
                    term: current,
                    last_included_index,
                    installed: true,
                    next_offset: 0,
                },
            );
            return;
        }

        // CHUNK ASSEMBLY (Figure 13). The first chunk (`offset == 0`) (re)starts a
        // fresh buffer keyed by THIS snapshot's meta; a later chunk extends the buffer iff it
        // arrives contiguously (its `offset` equals our accumulated length) AND its meta
        // matches the buffer. A mismatch (a reordered / duplicated / stale-snapshot chunk) is
        // rejected: we keep our buffer untouched and reply the offset we next expect so the
        // leader retransmits from the right place. This is what makes a partial transfer
        // unobservable -- the install runs only on the FINAL chunk of a contiguous run.
        if offset == 0 {
            // A fresh first chunk supersedes any prior partial buffer (a leader change or a
            // restarted transfer). Seed the buffer from this chunk's meta + bytes.
            self.snapshot_rx = Some(SnapshotRx {
                last_included_index,
                last_included_term,
                members,
                data,
            });
        } else {
            // A continuation chunk. It must match an in-flight buffer for the SAME snapshot
            // and land exactly at the accumulated length; otherwise reject + steer the leader.
            let accepted = match self.snapshot_rx.as_mut() {
                Some(rx)
                    if rx.last_included_index == last_included_index
                        && rx.last_included_term == last_included_term
                        && offset == rx.data.len() as u64 =>
                {
                    rx.data.extend_from_slice(&data);
                    true
                }
                _ => false,
            };
            if !accepted {
                // Reject: reply the offset we actually expect (the buffer's length, or 0 when
                // we hold no buffer for this snapshot) so the leader restarts / continues
                // correctly. No marker advances on a non-installed reply.
                let expect = self
                    .snapshot_rx
                    .as_ref()
                    .filter(|rx| {
                        rx.last_included_index == last_included_index
                            && rx.last_included_term == last_included_term
                    })
                    .map_or(0, |rx| rx.data.len() as u64);
                out.send(
                    leader_id,
                    RaftMsg::InstallSnapshotResp {
                        term: current,
                        last_included_index,
                        installed: false,
                        next_offset: expect,
                    },
                );
                return;
            }
        }

        // The chunk was buffered. If this is NOT the final chunk, ack our accumulated length
        // so the leader sends the next chunk from there; do NOT install yet.
        if !done {
            let received = self
                .snapshot_rx
                .as_ref()
                .map_or(0, |rx| rx.data.len() as u64);
            out.send(
                leader_id,
                RaftMsg::InstallSnapshotResp {
                    term: current,
                    last_included_index,
                    installed: false,
                    next_offset: received,
                },
            );
            return;
        }

        // FINAL chunk: the whole snapshot is now assembled in the buffer. Take it out
        // (consuming the buffer) and install atomically.
        let rx = self
            .snapshot_rx
            .take()
            .expect("the buffer was just seeded / extended for this chunk");

        // INSTALL the fully-received snapshot atomically.
        self.install_assembled_snapshot(&rx);

        // ECHO the installed index (Figure 13): the leader advances our markers from exactly
        // what we installed, never from its own (possibly newer) snapshot meta.
        out.send(
            leader_id,
            RaftMsg::InstallSnapshotResp {
                term: current,
                last_included_index: rx.last_included_index,
                installed: true,
                next_offset: 0,
            },
        );
    }

    /// ATOMICALLY install a fully-received snapshot (the body the pre-chunking
    /// whole-snapshot path ran, now fed from a reassembled [`SnapshotRx`]). Called ONLY on
    /// the final chunk of a contiguous transfer whose `last_included_index > commit_index`,
    /// so it always moves the follower FORWARD. Persists the snapshot, restores the state
    /// machine, compacts the log (keeping a longer valid suffix per Figure 13 step 6), adopts
    /// the config baseline, and advances the committed / applied watermarks. Reassembling the
    /// SAME bytes and installing them here is byte-identical to installing the whole snapshot
    /// in one message, so chunk count never changes the installed state.
    fn install_assembled_snapshot(&mut self, rx: &SnapshotRx) {
        let SnapshotRx {
            last_included_index,
            last_included_term,
            members,
            data,
        } = rx;
        let last_included_index = *last_included_index;
        let last_included_term = *last_included_term;

        // KEEP A VALID LONGER SUFFIX (Raft Figure 13 step 6): if our log already holds
        // an entry AT last_included_index whose term matches last_included_term, the
        // snapshot is a prefix of our log - keep the tail above it. If there is another entry, it
        // conflicts with what was committed, so it goes, with everything after it (the leader
        // re-replicates what comes after the snapshot). What comes BEFORE it stays until the snapshot
        // is on the disk. If the node went down in between, it would else not even know any more who
        // the members are.
        let term_there = self.storage.term_at(last_included_index);
        if term_there != 0 && term_there != last_included_term {
            self.storage.truncate_from(last_included_index);
        }

        // Persist the snapshot, then COMPACT the log to its index. The compaction is what advances the
        // storage's log-start boundary to `last_included_index + 1`: it drops the
        // redundant prefix and keeps the tail, if there is one, so that the leader's next
        // AppendEntries appends at the right index
        // and the apply loop never reads a compacted index. After this the next
        // AppendEntries (prev = last_included_index) passes its consistency check, because the
        // storage answers term_at(last_included_index) from the snapshot meta.
        //
        // The snapshot also says who the members were. It subsumed the compacted prefix's
        // `ConfigChange` entries, so the follower's log can no longer rebuild the configuration
        // alone. The live config is the snapshot's plus the surviving tail's `ConfigChange` entries.
        self.storage.save_snapshot(
            SnapshotMeta {
                last_included_index,
                last_included_term,
            },
            members,
            data,
        );
        self.storage.compact_to(last_included_index);
        self.contradicted_by = None;
        self.sm.restore(data);
        self.config_baseline = members.clone();
        self.recompute_config_from_log();

        // Advance the committed / applied watermarks to the snapshot's index (it is a
        // committed prefix). Forward-only: the caller entered this path only because
        // last_included_index > commit_index.
        self.commit_index = last_included_index;
        self.last_applied = last_included_index;
    }

    /// INSTALLSNAPSHOT response handler (Raft section 7 / Figure 13), CHUNKED.
    /// Mirrors the AppendEntries response handler's leader bookkeeping, now also driving the
    /// per-follower chunk progress.
    ///
    /// 1. "All Servers": a higher-term reply steps the leader down (return then).
    /// 2. Only a `Leader` in the SAME term cares (a stale reply is ignored).
    /// 3. PROGRESS (`installed == false`): the follower has buffered a piece, or could not use it. It says where it
    ///    wants to go on (`next_offset`), and gets the piece from there, unless that is on its way already. No
    ///    replication marker advances (the follower has not installed anything yet).
    /// 4. INSTALL (`installed == true`): the follower holds everything up to the index it
    ///    ECHOED (`installed_index`): advance `match_index`/`next_index` past it (MAX-guarded
    ///    so a reordered older reply cannot rewind), try to advance commit, and resume
    ///    AppendEntries for the post-snapshot tail.
    ///
    /// FALSE-COMMIT SAFETY (Figure 13): on install the marker advance reads the follower's
    /// ECHOED `installed_index`, NOT this leader's CURRENT `load_snapshot()` meta. If the
    /// leader compacted AGAIN (to a higher `K'`) while this `InstallSnapshot(K)` was in
    /// flight, reading the current meta would set `match_index[from] = K' > K` -- claiming
    /// the follower holds entries it never installed -- and `maybe_advance_commit` could then
    /// commit an index that is NOT on a majority (a lost-committed-entry hazard on a later
    /// leader change). Echoing `K` keeps the marker honest. A non-`installed` chunk reply
    /// advances NO marker, so it can never over-commit.
    #[allow(clippy::too_many_arguments)]
    fn on_install_snapshot_resp(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        from: NodeId,
        term: u64,
        installed_index: u64,
        installed: bool,
        next_offset: u64,
        out: &mut Effects,
    ) {
        if self.observe_term(term, rng, out) {
            // We stepped down on a higher term; we are no longer leader.
            return;
        }
        if self.role != Role::Leader || term != self.storage.current_term() {
            // Stale reply (old term) or we are not leader: ignore.
            return;
        }
        // CHECK-QUORUM: as for the answers to AppendEntries. A large snapshot can take a while.
        self.quorum_contact.insert(from, now);
        if !installed {
            // It says where it wants to go on. If a piece from there is on its way already, this is the answer to another
            // copy of the one before.
            let is_new = |part: &Part| {
                part.last_included_index == installed_index
                    && matches!(part.what, What::Piece(offset) if offset != next_offset)
            };
            if self.part_on_its_way(from).filter(is_new).is_some() {
                self.send_part_to(from, What::Piece(next_offset), now, out);
            }
            return;
        }
        let was_last_piece = self.part_on_its_way(from).is_some_and(|part| {
            part.last_included_index == installed_index && matches!(part.what, What::Piece(_))
        });
        // It has everything up to the entry that it names, and only that, also if there is a newer snapshot by now.
        self.note_match(now, from, installed_index, out);
        // Go on with what comes after the snapshot at once.
        if was_last_piece {
            let until = self.storage.last_log_index();
            self.send_part_to(from, What::Entries(until), now, out);
        } else {
            self.send_append_entries_to(from, now, out);
        }
    }

    /// Accept a client proposal on a leader: append an opaque entry at the current
    /// term and replicate it (Figure 2, "Leaders": on a client command, append to
    /// the local log, then replicate). Returns the new entry's index on success, or
    /// `None` if this node is not the leader (the caller should redirect to the
    /// leader; the `None` IS the redirect signal).
    ///
    /// A single-voter cluster commits the entry immediately (the leader alone is a
    /// majority), which `maybe_advance_commit` handles.
    pub fn propose(
        &mut self,
        payload: EntryPayload,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) -> Option<u64> {
        let _ = rng;
        // Who all the members are only a new leader writes down, and once is enough.
        if self.role != Role::Leader || matches!(payload, EntryPayload::Members(_)) {
            return None;
        }
        let is_config_change = matches!(payload, EntryPayload::ConfigChange(_));
        // ONE-CHANGE-IN-FLIGHT (Raft section 6): a leader refuses a new membership
        // change while a previous one is still uncommitted, because two overlapping
        // configuration transitions could yield disjoint majorities. Enforced HERE so it
        // holds no matter which entry point proposed the change (the direct
        // `propose_membership_change`, or a `RaftMsg::Propose` carrying a `ConfigChange`).
        // The previous one may also be in the log of an older leader, which this one has not heard of.
        // Nobody can commit that any more once this one has committed an entry of its own.
        if is_config_change
            && (self.membership_change_in_flight().is_some() || !self.knows_what_is_committed())
        {
            return None;
        }
        let index = self.storage.last_log_index() + 1;
        let term = self.storage.current_term();
        self.storage.append(LogEntry {
            term,
            index,
            payload,
        });
        // APPEND-TIME ADOPTION (Raft section 6): if this is a membership change,
        // the leader adopts the new configuration NOW (on append, not on commit) and
        // counts subsequent quora over it. Recompute before initializing replication
        // state below so a freshly-added voter / learner is replicated to at once.
        if is_config_change {
            let before: BTreeSet<NodeId> = self.members.all().collect();
            self.recompute_config_from_log();
            // Seed the replication markers of a newly-introduced peer (voter or learner), so the
            // very next broadcast ships it the log from the start. It may have been here before,
            // but what it had then, or was on its way to it, does not count: maybe it comes back
            // with nothing.
            let next = self.storage.last_log_index() + 1;
            for peer in self.members.all().filter(|peer| !before.contains(peer)) {
                self.next_index.insert(peer, next);
                self.match_index.insert(peer, 0);
            }
        }
        // Replicate at once so a quiet cluster does not wait a heartbeat interval,
        // and so a single-voter leader's own append commits immediately.
        self.broadcast_heartbeat(now, out);
        self.maybe_advance_commit(now, out);
        Some(index)
    }

    /// Arm (reset) the election timer with a fresh randomized timeout in
    /// `[base, base + jitter)` (section 5.2). Drawing on every arm is what makes
    /// split votes self-resolve.
    fn arm_election_timer(&self, rng: &mut dyn RaftRng, out: &mut Effects) {
        let base = self.config.election_timeout_base;
        let jitter_ms =
            u64::try_from(self.config.election_timeout_jitter.as_millis()).unwrap_or(u64::MAX);
        let extra = rng.gen_below(jitter_ms);
        let after = base.saturating_add(Duration::from_millis(extra));
        out.set_timer(ELECTION_TIMEOUT, after);
    }

    /// The MINIMUM election timeout (the base, the floor before any jitter). This is the
    /// staleness window the leader-stickiness and check-quorum refinements measure against:
    /// "fresh" means "within one minimum election timeout". Using the BASE (not base +
    /// jitter) is the conservative choice -- a leader-contact older than the base could have
    /// let SOME follower (one drawing minimal jitter) time out, so the base is the right
    /// freshness bound for both directions of the disruptive-server fix.
    #[inline]
    fn min_election_timeout(&self) -> Duration {
        self.config.election_timeout_base
    }

    /// Whether this node has heard from a VALID CURRENT LEADER within the minimum election
    /// timeout of `now` (LEADER-STICKINESS, Ongaro section 4.2.3 / 9.6). Used to refuse a
    /// (pre-)vote when a leader is fresh: an election is pointless and a disruptive server
    /// must not force one. `None` last-contact (a node that has never heard from a leader,
    /// e.g. at first boot) is NOT fresh, so the very first election is never blocked.
    ///
    /// A leader itself is as good as its contact with the others: as long as most of them follow it, somebody
    /// who does not hear it, or does not belong to the cluster any more, must not make it step down.
    fn leader_is_fresh(&self, now: Monotonic) -> bool {
        if self.role == Role::Leader {
            return self.has_quorum_contact(now);
        }
        match self.last_leader_contact {
            Some(when) => now.saturating_duration_since(when) < self.min_election_timeout(),
            None => false,
        }
    }

    /// Record a granted vote from `voter` while a `Candidate` in `term`, then
    /// promote to leader if the tally is now a majority. Only same-term votes for a
    /// live candidacy count. Idempotent per voter (the tally is a `BTreeSet`), so a
    /// duplicated `RequestVoteResp` cannot inflate the count.
    fn record_vote(
        &mut self,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        voter: NodeId,
        term: u64,
        out: &mut Effects,
    ) {
        if self.role != Role::Candidate || term != self.storage.current_term() {
            return;
        }
        self.votes.insert(voter);
        self.maybe_become_leader(now, rng, out);
    }

    // -- Membership (Raft section 6) ----------------------------------

    /// RECOMPUTE who the members are from the log
    /// (Raft section 6 APPEND-TIME ADOPTION, see [`members_at`](RaftNode::members_at)). Called after
    /// EVERY log mutation that can add or remove an entry that says something about them (a leader's own
    /// append, a follower's append / conflict-truncation, a snapshot install), so a node
    /// adopts a new configuration the instant the entry lands in its log -- BEFORE it is
    /// committed. This is the section-6 rule that makes single-server changes safe: the
    /// leader counts votes and commit-quora over the LATEST config in its OWN log.
    ///
    /// With no such entries anywhere the result equals the baseline.
    fn recompute_config_from_log(&mut self) {
        self.members = self.members_at(self.storage.last_log_index());
    }

    /// The index of the membership change CURRENTLY IN FLIGHT (appended but not yet committed, as
    /// far as this node knows), if there is one. (the section-6 ONE-CHANGE-IN-FLIGHT rule.)
    /// A leader refuses to propose a new
    /// `ConfigChange` while one is uncommitted, because two overlapping configuration
    /// transitions could produce disjoint majorities (the very hazard single-server
    /// changes otherwise avoid). So this is the last `ConfigChange` entry in the
    /// surviving log, if it sits ABOVE the committed watermark, and all before it are committed.
    fn membership_change_in_flight(&self) -> Option<u64> {
        let first = self.storage.log_start_index().max(self.commit_index + 1);
        (first..=self.storage.last_log_index()).rev().find(|&at| {
            let entry = self.storage.entry_at(at);
            entry.is_some_and(|entry| matches!(entry.payload, EntryPayload::ConfigChange(_)))
        })
    }

    /// Whether `learner` has caught up enough to be promoted to a voter. Only meaningful on a leader, which tracks each peer's
    /// `match_index`. A learner is "caught up" when its `match_index` is within
    /// [`LEARNER_CATCHUP_LAG`] of the leader's last log index, and not before it has got
    /// anything: it has no vote as long as it does not know who the members are. Returns false if the node
    /// is not a known learner or this node is not the leader.
    ///
    /// ADVISORY ONLY. Whoever drives the engine asks this BEFORE proposing
    /// [`MembershipChange::PromoteLearner`]; the engine does NOT enforce it.
    /// `propose_membership_change(PromoteLearner(..))` succeeds at ANY lag, because a
    /// promotion is always SAFE (a new voter never breaks election safety) -- promoting a
    /// far-behind learner merely stalls commit briefly until the new voter catches up, since
    /// the now-larger quorum includes a lagging member. So this gate is a liveness hint, not
    /// a safety precondition, and skipping it cannot corrupt the cluster.
    #[must_use]
    pub fn learner_caught_up(&self, learner: NodeId) -> bool {
        if self.role != Role::Leader || !self.members.learners.contains(&learner) {
            return false;
        }
        let last = self.storage.last_log_index();
        let mi = self.match_index.get(&learner).copied().unwrap_or(0);
        mi > 0 && mi + LEARNER_CATCHUP_LAG >= last
    }

    /// Whether the cluster can still decide something after `change`. Most of those that have a vote then need to be there.
    /// Only a leader can tell.
    ///
    /// A change of the voters counts as soon as it is in the log. So they are the ones who have to agree to the change
    /// itself, and if too many of them are down, it can neither be decided nor taken back. Then nobody can be elected
    /// either until some of them are up again. The engine makes such a change nevertheless if it is proposed: nothing
    /// that was decided gets lost by it.
    #[must_use]
    pub fn can_decide_after(&self, change: MembershipChange, now: Monotonic) -> bool {
        let mut after = self.members.clone();
        after.change(change);
        // At first, a leader takes everybody for present. But then nobody has confirmed anything yet.
        let has_some = |node: NodeId| self.match_index.get(&node).is_some_and(|&index| index > 0);
        let is_there =
            |&&node: &&NodeId| node == self.id || self.is_in_contact(node, now) && has_some(node);
        after.voters == self.members.voters
            || after.voters.iter().filter(is_there).count() > after.voters.len() / 2
    }

    /// Who the members are, according to the log of this node.
    #[must_use]
    pub fn members(&self) -> &Members {
        &self.members
    }

    /// The number of the cluster that this node belongs to, once it is certain of it. That is for good.
    #[must_use]
    pub fn cluster(&self) -> Option<u64> {
        self.storage.cluster()
    }

    /// The current VOTER set. Derived from the log.
    #[must_use]
    pub fn voters(&self) -> &BTreeSet<NodeId> {
        &self.members.voters
    }

    /// The current LEARNER set (non-voting members).
    #[must_use]
    pub fn learners(&self) -> &BTreeSet<NodeId> {
        &self.members.learners
    }

    /// Whether a membership change is CURRENTLY IN FLIGHT (appended above the committed
    /// watermark but not yet committed): the section-6 ONE-CHANGE-IN-FLIGHT predicate, exposed
    /// READ-ONLY so the production driver can distinguish a one-change-in-flight refusal (retry
    /// after the in-flight change commits) from a genuine not-leader refusal WITHOUT proposing a
    /// doomed entry. Pure observation: it reads the log + commit watermark and changes NO state,
    /// so consulting it cannot perturb consensus and the determinism sweep is byte-identical.
    /// `propose_membership_change` enforces the rule itself regardless of whether the caller
    /// consults this first (the safety guard is in the engine, not the driver).
    #[must_use]
    pub fn has_membership_change_in_flight(&self) -> bool {
        self.membership_change_in_flight().is_some()
    }

    /// Propose a single-server membership change on a leader (Raft section 6).
    /// This is a thin wrapper over [`propose`](RaftNode::propose) that ALSO enforces the
    /// ONE-CHANGE-IN-FLIGHT rule: it refuses (returns `None`) if this node is not the
    /// leader OR if a previous membership change is still uncommitted. On success it
    /// appends an [`EntryPayload::ConfigChange`] entry, which (per append-time adoption)
    /// immediately updates THIS leader's voter / learner sets, and replicates it.
    ///
    /// Returns the new entry's 1-based log index, or `None` when the change was refused.
    pub fn propose_membership_change(
        &mut self,
        change: MembershipChange,
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) -> Option<u64> {
        // Delegates to `propose`, which enforces BOTH the leader-only and the section-6
        // one-change-in-flight guards for a `ConfigChange` payload (so the rule holds for
        // every entry point). This wrapper exists as the named, intention-revealing public
        // API for proposing membership and to keep the `ConfigChange`-construction here.
        self.propose(EntryPayload::ConfigChange(change), now, rng, out)
    }
}

// ---------------------------------------------------------------------------
// Sim adapter + DST scenarios (test/dev only).
// ---------------------------------------------------------------------------

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;

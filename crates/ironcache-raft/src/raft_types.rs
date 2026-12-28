// SPDX-License-Identifier: MIT OR Apache-2.0
//! Core Raft protocol TYPES split out of `lib.rs` (#625): the node identity + role, the log-entry
//! payloads + membership-change + `ConfigCmd` control taxonomy, the `LogEntry`, and the `RaftMsg`
//! wire message set. Pure data types (no engine logic). Behavior-preserving relocation: byte-
//! identical to their former in-`lib.rs` definitions; re-exported from the crate root so every
//! `ironcache_raft::X` path resolves unchanged.

use core::time::Duration;

use crate::Members;

// ---------------------------------------------------------------------------
// Identity, roles, messages, log.
// ---------------------------------------------------------------------------

/// A node's identity in the Raft cluster.
///
/// This is the raft engine's OWN id type, deliberately distinct from
/// [`ironcache_sim::NodeId`]: the engine is transport-agnostic, so the sim
/// adapter (and, later, the production clusterbus adapter) maps between this and
/// whatever id the transport uses. A thin `u64` newtype so ids are `Copy` and
/// totally ordered (the voter set is a `BTreeSet` for deterministic iteration).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u64);

/// A server's role in the current term (Raft section 5.1).
///
/// Every node is in exactly one of these states. The transitions are: a
/// `Follower` whose election timer expires becomes a `Candidate`; a `Candidate`
/// that wins a majority becomes `Leader`; any node that sees a higher term steps
/// down to `Follower`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Passive: responds to leaders and candidates, runs an election timer.
    Follower,
    /// Standing for election in the current term, collecting votes.
    Candidate,
    /// Won the current term; sends heartbeats to maintain authority.
    Leader,
}

/// The payload of a [`LogEntry`].
///
/// [`EntryPayload::Noop`] is the no-op a fresh leader appends to its log on
/// election (so it has a current-term entry it can commit; see the paper's section
/// 8 and the "commit-only-current-term" rule of 5.4.2). [`EntryPayload::Bytes`] is
/// a minimal OPAQUE payload: the engine never interprets these; the tests use them
/// solely to give proposed entries a distinguishable identity when asserting log
/// convergence and state-machine safety. [`EntryPayload::Config`] is the REAL 3e
/// payload: a committed [`ConfigCmd`] that the config [`StateMachine`] applies to
/// the cluster's `SlotMap`, which is what makes Raft
/// the single source of truth for slot ownership (ADR-0027, CONTROL_PLANE.md).
///
/// The engine itself is STILL payload-agnostic FOR `Config`: it commits a `Config`
/// entry by the exact same replication + Figure-8 commit path as any other entry and
/// never looks inside it. Interpretation happens only in [`apply_committed`], which
/// hands each committed entry to the [`StateMachine`] seam; a non-`Config` payload
/// (Noop/Bytes) is a no-op for the config state machine.
///
/// The payloads the engine DOES read are [`EntryPayload::Members`] and
/// [`EntryPayload::ConfigChange`] (HA-3d Raft
/// section 6 cluster-membership): the voter / learner sets the engine counts quora over
/// are DERIVED FROM THE LOG, adopted on APPEND (not commit). They still replicate and
/// commit by the identical path; the difference is only that appending one recomputes
/// [`RaftNode`]'s configuration. Both are a no-op for the
/// [`StateMachine`] (they govern the Raft voter set, not the slot map).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryPayload {
    /// A leader's election no-op. Carries no data; advances the log index/term.
    Noop,
    /// An opaque client-proposed payload. The engine never interprets the bytes;
    /// they exist so a proposed entry has a distinguishable identity in tests.
    Bytes(Vec<u8>),
    /// A committed CONFIG command (3e): a slot-map / membership / epoch mutation the
    /// config [`StateMachine`] replays onto its `SlotMap`
    /// when the entry is applied. The engine treats this as just another opaque
    /// payload on the replication and commit paths; only the state machine reads it.
    Config(ConfigCmd),
    /// A RAFT CLUSTER-MEMBERSHIP change (HA-3d, Raft section 6): a single-server
    /// addition or removal of a voter, or a learner add / promotion. UNLIKE every
    /// other payload, the engine itself READS this one: the cluster CONFIGURATION (the
    /// voter set the engine counts votes and commits over, plus the learner set it
    /// replicates to but never counts) is DERIVED FROM THE LOG, and a node adopts a new
    /// configuration AS SOON AS THIS ENTRY IS APPENDED TO ITS LOG -- NOT when it commits
    /// (the section-6 rule that makes single-server changes safe, since the old and new
    /// majorities always overlap when adding or removing exactly one server). The
    /// payload still replicates and commits by the identical Figure-8 path as any other
    /// entry; only the moment a node recomputes its [`voters`]/[`learners`] from the log
    /// differs (on append, not on commit). See [`MembershipChange`] and
    /// [`RaftNode::recompute_config_from_log`].
    ///
    /// [`voters`]: RaftNode
    /// [`learners`]: RaftNode
    ConfigChange(MembershipChange),
    /// From here on these are the members, whatever a node has believed before. The first leader of a cluster writes it
    /// down in place of its no-op. Up to then the nodes only have their own configurations, and nobody makes sure that
    /// these are the same, or stay the same. Like [`ConfigChange`](EntryPayload::ConfigChange) it counts as soon as it is
    /// in the log of a node.
    Members(Members),
}

impl From<ConfigCmd> for EntryPayload {
    fn from(command: ConfigCmd) -> Self {
        EntryPayload::Config(command)
    }
}

impl From<MembershipChange> for EntryPayload {
    fn from(change: MembershipChange) -> Self {
        EntryPayload::ConfigChange(change)
    }
}

/// A SINGLE-SERVER Raft cluster-membership change (HA-3d, Raft section 6).
///
/// Raft section 6 proves that adding or removing exactly ONE server at a time is safe
/// WITHOUT joint consensus: any majority of the OLD configuration and any majority of
/// the NEW configuration always overlap (they differ by one server), so two leaders
/// can never be elected in the same term across the change. This engine implements
/// THOSE single-server changes (never joint consensus): every variant adds or removes
/// at most one node from the voter or learner set.
///
/// LEARNERS (non-voting, section 6's catch-up phase): a brand-new server is first
/// added as a LEARNER ([`MembershipChange::AddLearner`]). A learner receives
/// AppendEntries / InstallSnapshot and replicates the full log, but is NOT counted in
/// ANY majority (neither an election quorum nor a commit quorum). Once a learner's
/// `match_index` is close enough to the leader (a lag gate, the round-based caught-up
/// check of section 6), the leader proposes [`MembershipChange::PromoteLearner`], which
/// moves it from the learner set INTO the voter set. This staged join avoids a fresh,
/// far-behind server stalling commit by being counted toward a quorum it cannot satisfy.
///
/// The engine NEVER interprets the node ids beyond set membership; the production
/// adapter maps these to real cluster nodes (a follow-up; HA-3d ships the engine + the
/// deterministic-simulation safety gate).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipChange {
    /// Add `0` to the VOTER set (a single-server addition). Counted in every majority
    /// from the moment the entry is appended. Typically a new node is added as a
    /// [`MembershipChange::AddLearner`] first and promoted via
    /// [`MembershipChange::PromoteLearner`]; a direct `AddVoter` is the degenerate
    /// "skip the catch-up phase" form (safe, but it can briefly stall commit if the new
    /// voter is far behind, which is exactly what learners avoid).
    AddVoter(NodeId),
    /// Remove `0` from the VOTER set (a single-server removal). Counted out of every
    /// majority from the moment the entry is appended. A LEADER that removes ITSELF
    /// steps down AFTER this entry commits (section 6: it must first replicate the entry
    /// that removes it to a majority of the NEW configuration, then it is no longer part
    /// of the cluster and yields).
    RemoveVoter(NodeId),
    /// Add `0` to the LEARNER set (a non-voting catch-up member). The leader begins
    /// replicating to it immediately, but it is excluded from every majority until a
    /// later [`MembershipChange::PromoteLearner`] turns it into a voter.
    AddLearner(NodeId),
    /// Promote `0` from the LEARNER set to the VOTER set (the catch-up phase is done).
    /// Equivalent to a `RemoveLearner` + `AddVoter` in one committed delta.
    ///
    /// CATCH-UP IS ADVISORY (HA-3d). The engine ACCEPTS this promotion at ANY lag: a
    /// promotion is always SAFE (a new voter never violates election safety), and promoting
    /// a far-behind learner only briefly stalls commit until it catches up (the larger
    /// quorum now includes a lagging voter). [`RaftNode::learner_caught_up`] is therefore an
    /// ADVISORY gate the engine does not enforce; consulting it before proposing
    /// `PromoteLearner` (so a far-behind learner is not promoted prematurely) is the
    /// (future) production driver's responsibility, not the engine's.
    PromoteLearner(NodeId),
    /// Remove `0` from the LEARNER set (the symmetric complement of [`MembershipChange::AddLearner`]).
    /// A learner is never counted in ANY majority (neither an election quorum nor a commit
    /// quorum), so dropping one is ALWAYS safe: it cannot shrink any quorum or create disjoint
    /// majorities. This is the membership change an operator's `CLUSTER FORGET <id>` proposes when
    /// the named node is still a non-voting learner (catching up but not yet promoted): without it,
    /// a learner could only be removed AFTER a `PromoteLearner` + `RemoveVoter` round-trip. Like
    /// every variant it is a single-server change subject to the same one-change-in-flight rule.
    RemoveLearner(NodeId),
}

/// One of the nodes that a new cluster begins with ([`ConfigCmd::Form`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundingNode {
    /// The node's stable 40-hex id (the `SlotMap` node identity).
    pub id: String,
    /// The advertised host clients dial.
    pub host: String,
    /// The advertised TCP port clients dial.
    pub port: u16,
    /// Its slots, as ranges with both ends included. There may be none.
    pub slots: Vec<[u16; 2]>,
}

/// Slots that are about to move to one node ([`ConfigCmd::MoveSlots`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotMove {
    /// The slots.
    pub slots: Vec<u16>,
    /// The id of the node that has them, as far as the one knew that has ordered this. `None`: whoever has them.
    pub from: Option<String>,
    /// The id of the node that gets them.
    pub to: String,
}

impl SlotMove {
    /// The same as `SlotMap::move_slots` takes it.
    pub fn parts(&self) -> (&[u16], Option<&str>, &str) {
        (&self.slots, self.from.as_deref(), &self.to)
    }
}

/// A committed cluster-configuration command (CONTROL_PLANE.md #73): the deltas
/// that, replayed in committed-log order on every node, converge each node's
/// `SlotMap` to one identical global ownership view.
///
/// These are the Raft analog of the over-the-wire `CLUSTER MEET / SETSLOT /
/// ADDSLOTS / FORGET / SET-CONFIG-EPOCH` verbs (`ironcache-cluster` slice 3), but
/// instead of mutating one node's local view directly they go THROUGH the log:
/// a leader [`proposes`](RaftNode::propose) the command, Raft commits it, and EVERY
/// node applies the SAME committed sequence in the SAME order. Because committed
/// entries are byte-identical on every node and [`StateMachine::apply`] is
/// deterministic, the resulting `SlotMap`s are identical, which is the linearizable
/// slot-ownership property: no two nodes ever claim the same slot at the same config
/// epoch.
///
/// Ids are owned `String`s (not the engine's `NodeId`) because the `SlotMap`'s node
/// identity is its 40-hex string id, NOT the raft transport id; the sim adapter
/// documents the fixed `NodeId(u64)` -> string mapping it uses (`tests::slot_id`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigCmd {
    /// The beginning of a new cluster: these are its nodes, and this is how they share the slots.
    ///
    /// Without effect unless it is the first config entry of the log. So it does no harm if two leaders have
    /// proposed it one after the other, or if somebody was faster with a `CLUSTER MEET`. And since it is a
    /// single entry, a cluster is never half formed, whatever happens to its leader in this moment.
    Form {
        /// All nodes.
        nodes: Vec<FoundingNode>,
    },
    /// Add a node to the cluster's node table (drives `SlotMap::meet`). Must be
    /// committed BEFORE any [`ConfigCmd::SetSlotOwner`] / [`ConfigCmd::AddSlots`]
    /// that names this node; the committed-log order guarantees that ordering.
    ///
    /// Without effect if the node is known already, whatever address this has: a node proposes it for itself again and
    /// again, and then it only has the address that its own configuration names. See [`ConfigCmd::SetAddress`].
    AddNode {
        /// The node's stable 40-hex id (the `SlotMap` node identity).
        id: String,
        /// The advertised host clients dial.
        host: String,
        /// The advertised TCP port clients dial.
        port: u16,
    },
    /// A node that is known has another address from now on (drives `SlotMap::set_address`). Somebody has found it there.
    /// Without effect if nobody knows it.
    SetAddress {
        /// The id of the node.
        id: String,
        /// The host at which clients and the other nodes reach it.
        host: String,
        /// The port for clients.
        port: u16,
    },
    /// Remove a node from the table (drives `SlotMap::forget`). The node must own no
    /// slots at apply time (the `SlotMap` guards this); ownership is moved away first
    /// by a prior committed [`ConfigCmd::SetSlotOwner`].
    RemoveNode {
        /// The id of the node to forget.
        id: String,
    },
    /// Flip a single slot's owner to `node` (drives `SlotMap::set_slot_node`). The
    /// node must already be known (a prior committed [`ConfigCmd::AddNode`]). This is
    /// the unit of slot-ownership transfer; it advances the config epoch on apply.
    SetSlotOwner {
        /// The slot to (re)assign.
        slot: u16,
        /// The id of the node that should own it.
        node: String,
    },
    /// `node` gets all of `slots`, which nobody has so far (drives `SlotMap::add_slots_to`). Without effect if one of
    /// them belongs to another node by then, or if `node` is a replica. If two nodes want the same slots at the same
    /// time, only the first one gets them.
    AddSlots {
        /// The id of the node that wants them.
        node: String,
        /// The slots. The node may have some of them already.
        slots: Vec<u16>,
    },
    /// From the logs of older versions, which used it for `CLUSTER ADDSLOTS`: `node` gets all of `slots`, whoever has
    /// them. Equivalent to a [`ConfigCmd::SetSlotOwner`] per slot, applied in `slots` order; it advances the config
    /// epoch ONCE on apply.
    AssignSlots {
        /// The id of the node that should own every slot in `slots`.
        node: String,
        /// The slots to assign to `node`, applied in order.
        slots: Vec<u16>,
    },
    /// UN-assign a batch of slots: clear each slot's owner so it is owned by NOBODY (drives
    /// `SlotMap::clear_slot_owner` per slot). This is the committed-log analog of Redis
    /// `CLUSTER DELSLOTS / DELSLOTSRANGE / FLUSHSLOTS`: once committed, EVERY node's config state
    /// machine sets each slot UNASSIGNED, so the slot disappears from `cluster_slots_assigned` and a
    /// key on it is served the unassigned (CLUSTERDOWN) behavior instead of being owned. The inverse
    /// of [`ConfigCmd::AddSlots`]: a single committed entry so a whole release is one atomic log
    /// record, applied in `slots` order, advancing the config epoch ONCE on apply.
    ///
    /// On apply (in committed-log order, on EVERY node) each slot's `owner` is set UNASSIGNED and its
    /// `mine[]` bitmap is cleared in LOCKSTEP (the same invariant every ownership mutator keeps), so
    /// a node that previously owned a slot loses it (`owns()` goes false) and a node that did not is
    /// unaffected. NODE-RELATIVE is automatic: every node clears the SAME slots from the shared
    /// committed map, so no node id is carried. IDEMPOTENT: clearing an already-unassigned slot is a
    /// no-op, so re-applying a committed entry yields the identical map.
    UnassignSlots {
        /// The slots to UN-assign (clear the owner of), applied in order.
        slots: Vec<u16>,
    },
    /// Seed THIS node's config epoch (drives `SlotMap::set_config_epoch`, valid only
    /// on a fresh, alone node). Used to pin a starting epoch; ordinary ownership
    /// changes advance the epoch via `SlotMap::bump_epoch` instead.
    SetConfigEpoch(u64),
    /// `node` is a replica of `primary` from now on (drives `SlotMap::set_primary`): it gets a copy of
    /// everything that `primary` has, whatever slots that are, and has no slots of its own (ADR-0036). Both
    /// must be known (a prior committed [`ConfigCmd::AddNode`]). Without effect if `primary` is a replica
    /// itself or `node` has slots. Advances the config epoch once on apply, like every config entry.
    SetPrimary {
        /// The id of the replica.
        node: String,
        /// The id of the node that it copies.
        primary: String,
    },
    /// A failover (drives `SlotMap::fail_over`): `to`, a replica of `from`, takes its place. It gets all slots
    /// that `from` has, and `from` and its other replicas are replicas of `to` from now on.
    ///
    /// This is the only way in which slots move without the consent of their owner, and it is one entry of
    /// the log. So no two nodes ever own a slot at the same committed epoch: once the old primary has applied
    /// the entry it owns nothing any more and redirects its clients (`MOVED`).
    ///
    /// Without effect if `to` is no replica of `from` by the time it is applied: of two replicas that want to
    /// take over at the same time the second one comes too late. The same goes for a primary that has begun to
    /// serve again in the meantime ([`ConfigCmd::Serves`]).
    FailOver {
        /// The id of the primary so far.
        from: String,
        /// The id of the replica that takes over.
        to: String,
        /// The run with which `from` serves, as far as the node knew that has proposed this.
        run: Option<u64>,
        /// `None`: somebody has asked for it. Otherwise `to` has not heard from `from` for too long. The leader only takes
        /// such a proposal if it has not heard from `from` either ([`ProposeOutcome::TooEarly`]). In the log it makes no
        /// difference.
        on_its_own: Option<Claim>,
    },
    /// The primary `node` serves its clients with what it has in its run `run` from now on (drives
    /// `SlotMap::serves`). A run lasts from a start of the server to its end, and every one has another number.
    ///
    /// A primary with replicas that was started again may have lost what it had, or have it only up to its last
    /// snapshot. So it asks them first, and one with newer data takes its place ([`ConfigCmd::FailOver`]).
    /// Otherwise it says this. Whichever is applied first decides: the other one has no effect any more.
    Serves {
        /// The id of the primary.
        node: String,
        /// The number of the run.
        run: u64,
        /// For how long the others wait before one of its replicas may take its place, if they hear nothing from it any
        /// more, in milliseconds. The primary itself stops a little before that. Because this is in the log, everybody
        /// goes by the same time.
        patience: u64,
    },
    /// A replica of single slots, as versions before ADR-0036 knew it. Nobody proposes it any more; it is
    /// read from the logs of those versions, and makes `node` a replica of the node that owns the first of
    /// these slots.
    AssignReplica {
        /// The id of the replica.
        node: String,
        /// The slots it was to copy.
        slots: Vec<u16>,
    },
    /// A failover of single slots, as versions before ADR-0036 knew it. Nobody proposes it any more; it is
    /// read from the logs of those versions. The slots go to `new_primary`, and a node that is left without
    /// slots by that becomes its replica.
    PromoteReplica {
        /// The slots that change hands.
        slots: Vec<u16>,
        /// The id of their new owner.
        new_primary: String,
    },
    /// These slots are about to move to other nodes (drives `SlotMap::move_slots`). Nothing else is different until they are
    /// there: the node that has one of them goes on serving it, and the one that gets it copies its keys. When that has all
    /// of them, the first one gives it the slot ([`ConfigCmd::HandOverSlots`]). A slot that is there already just stays.
    ///
    /// Without effect, for all of them, if one of the nodes that get some is unknown or a replica, if nobody has one of these
    /// slots, or if somebody else has it than whoever ordered this believed.
    MoveSlots {
        /// Which ones, and where they go.
        moves: Vec<SlotMove>,
    },
    /// These slots stay where they are, if they were about to move (drives `SlotMap::keep_slots`).
    KeepSlots {
        /// The slots.
        slots: Vec<u16>,
    },
    /// The node `to` has everything that `from` has in these slots, and `from` does not serve them any more, so they belong
    /// to `to` now (drives `SlotMap::hand_over_slots`). Only `from` itself can say so.
    ///
    /// It counts for those slots that are still about to move there, in moves with numbers up to `as_of`, and not at all if
    /// `from` serves with another run than `run` by now ([`ConfigCmd::Serves`]).
    HandOverSlots {
        /// The slots.
        slots: Vec<u16>,
        /// The id of the node that has them.
        from: String,
        /// The id of the node that gets them.
        to: String,
        /// The run in which `from` says this.
        run: u64,
        /// The number of the change of the cluster since which these moves are about to happen, or the greatest one if there
        /// are several.
        as_of: u64,
    },
    /// From the logs of older versions (`CLUSTER SETSLOT <slot> MIGRATING <dest>`), and without effect. The node that had
    /// the slot made a note of it. It never changed who has the slot, and an upgrade ends it: only what all nodes know
    /// counts now ([`ConfigCmd::MoveSlots`]).
    SetSlotMigrating {
        /// The slot.
        slot: u16,
        /// The id of the node that was to get it.
        dest: String,
    },
    /// The same for `CLUSTER SETSLOT <slot> IMPORTING <src>` and the node `dest`.
    SetSlotImporting {
        /// The slot.
        slot: u16,
        /// The id of the node that had it.
        src: String,
        /// The id of the node that was to get it.
        dest: String,
    },
    /// The same for `CLUSTER SETSLOT <slot> STABLE`: see [`ConfigCmd::KeepSlots`].
    SetSlotStable {
        /// The slot.
        slot: u16,
    },
}

/// One entry in a node's replicated log.
///
/// `term` is the leader's term when the entry was created and `index` is its
/// position (1-based; index 0 is the empty-log sentinel). Together `(term,
/// index)` are what the up-to-date comparison (section 5.4.1) and the log-matching
/// property (section 5.3) are stated over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    /// The term of the leader that created this entry.
    pub term: u64,
    /// The 1-based position of this entry in the log.
    pub index: u64,
    /// The entry's payload (only [`EntryPayload::Noop`] in 3a).
    pub payload: EntryPayload,
}

/// What a replica says if it wants to take the place of its primary on its own ([`ConfigCmd::FailOver`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    /// Another replica has a newer copy. So this one only gets the place if nobody else has taken it by then.
    pub others_first: bool,
}

impl Claim {
    /// For how much longer than usual the leader must not have heard from the primary. The usual time is `patience`.
    ///
    /// The replica with the newer copy may still have heard from the primary when the leader has not any more: a primary
    /// that is cut off closes its connections when `patience` is over. Only then does this replica begin to wait.
    #[must_use]
    pub fn extra_time(self, patience: Duration) -> Duration {
        if self.others_first {
            patience.saturating_add(Duration::from_secs(2))
        } else {
            Duration::ZERO
        }
    }
}

/// What has become of a proposal.
///
/// Except for [`Committed`](ProposeOutcome::Committed), whoever has made it can make it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposeOutcome {
    /// It is so now, for good. A majority has the entry with this index in its log, and every node applies it sooner or
    /// later. For a change of the members that was not needed any more, this is the last entry that was committed before.
    Committed(u64),
    /// There is no leader, or nothing has been heard of it in time, or it has lost its place before the entry was
    /// committed. The next leader may commit it nevertheless.
    NotLeader,
    /// Nothing was proposed, but it can be after this time, if there is still a reason for it then. Either a replica wants to
    /// take the place of its primary on its own ([`ConfigCmd::FailOver`]), but the leader has heard from the primary not long
    /// ago, or does not lead for long enough to know. Or somebody wants to change the members ([`MembershipChange`]), and it
    /// is not decided yet whether the last change of them counts.
    TooEarly(Duration),
    /// Nothing was proposed. After this change of the members, too few of the voters would be there to decide anything.
    TooFew,
}

/// A Raft RPC message (the wire surface, modeled as plain values).
///
/// The four messages are the request / response pairs of the two Raft RPCs
/// (Figure 2). In 3a `AppendEntries` is the leader's heartbeat, so its `entries`
/// vector is always empty; the field exists so the type is stable across
/// sub-slices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftMsg {
    /// A candidate solicits a vote (Figure 2, RequestVote RPC arguments).
    RequestVote {
        /// The candidate's term.
        term: u64,
        /// The candidate requesting the vote.
        candidate: NodeId,
        /// Index of the candidate's last log entry (section 5.4.1).
        last_log_index: u64,
        /// Term of the candidate's last log entry (section 5.4.1).
        last_log_term: u64,
    },
    /// A voter's reply to a [`RaftMsg::RequestVote`] (Figure 2, results).
    RequestVoteResp {
        /// The voter's current term, for the candidate to update itself.
        term: u64,
        /// `true` if the candidate received the vote.
        vote_granted: bool,
    },
    /// A PRE-VOTE solicitation (Ongaro dissertation section 9.6, the Pre-Vote
    /// extension). A follower whose election timer has fired asks every peer "WOULD
    /// you grant me a real vote at `term`?" WITHOUT first incrementing its own term
    /// or causing the peer to adopt one. The `term` carried here is the candidate's
    /// CURRENT term + 1 (the term it WOULD campaign at), but it is HYPOTHETICAL: a
    /// pre-vote NEVER mutates persistent term / vote state on EITHER side. Only if a
    /// quorum of peers reply [`RaftMsg::PreVoteResp`] with `vote_granted = true` does
    /// the pre-candidate actually bump its term and send real [`RaftMsg::RequestVote`]s.
    /// This stops a partitioned or rejoining node from disrupting a healthy cluster by
    /// repeatedly inflating the term (the disruptive-server hazard). Carries the same
    /// up-to-date fields as `RequestVote` so a peer can apply the section-5.4.1 log check.
    PreVote {
        /// The HYPOTHETICAL term the pre-candidate would campaign at (its current
        /// term + 1). Never adopted by the receiver; used only for the staleness check
        /// and to stamp the matching [`RaftMsg::PreVoteResp`].
        term: u64,
        /// The pre-candidate soliciting the pre-vote.
        candidate: NodeId,
        /// Index of the pre-candidate's last log entry (section 5.4.1 up-to-date check).
        last_log_index: u64,
        /// Term of the pre-candidate's last log entry (section 5.4.1 up-to-date check).
        last_log_term: u64,
    },
    /// A peer's reply to a [`RaftMsg::PreVote`] (Ongaro section 9.6). A peer grants the
    /// pre-vote IFF the pre-candidate's log is at least as up-to-date as the peer's
    /// (section 5.4.1) AND the peer has NOT heard from a valid current leader within the
    /// minimum election timeout (the leader-stickiness condition: a fresh leader means no
    /// election is warranted, so the cluster is not disrupted). A pre-vote grant writes NO
    /// persistent state on the granter: it is a non-binding "yes, I would" and a node may
    /// grant pre-votes to several pre-candidates.
    PreVoteResp {
        /// If it is granted, the HYPOTHETICAL term this reply is for (echoed from the
        /// [`RaftMsg::PreVote`]), so the pre-candidate tallies only replies for its current
        /// pre-vote round. Else the term of the peer: one that is behind adopts it, because it gets no vote
        /// for a term that is over.
        term: u64,
        /// `true` if the peer WOULD grant a real vote (log up-to-date AND no fresh leader).
        vote_granted: bool,
    },
    /// A leader's log-replication / heartbeat RPC (Figure 2, AppendEntries
    /// arguments). In 3a `entries` is always empty (pure heartbeat).
    AppendEntries {
        /// The leader's term.
        term: u64,
        /// The leader, so a follower can redirect clients.
        leader: NodeId,
        /// Index of the log entry immediately preceding `entries`.
        prev_log_index: u64,
        /// Term of the `prev_log_index` entry.
        prev_log_term: u64,
        /// Log entries to store (empty for a heartbeat; always empty in 3a).
        entries: Vec<LogEntry>,
        /// The leader's `commitIndex`.
        leader_commit: u64,
    },
    /// A follower's reply to a [`RaftMsg::AppendEntries`] (Figure 2, results).
    AppendEntriesResp {
        /// The follower's current term, for the leader to update itself.
        term: u64,
        /// `true` if the follower accepted the entries (or heartbeat).
        success: bool,
        /// The follower's last index after applying (its `lastLogIndex`).
        match_index: u64,
    },
    /// A CLIENT PROPOSAL, not a peer RPC. This is NOT part of the Raft wire
    /// protocol; it is the local "append this command" request a client makes to a
    /// leader, modeled as a message so the DST harness can inject it through the
    /// same deterministic transport (a node self-`tell`s it). The engine's real
    /// entry point is [`RaftNode::propose`]; the dispatch for this variant just
    /// forwards to it. A non-leader recipient rejects it (no effect).
    Propose {
        /// The opaque payload to append (the engine never interprets it).
        payload: EntryPayload,
    },
    /// A FOLLOWER-TO-LEADER proposal FORWARD (HA-9 leader-forwarding). This is NOT a
    /// consensus RPC and the pure engine never originates, consumes, or reacts to it:
    /// it is a TRANSPORT-LEVEL request carried on the same cluster bus so a follower
    /// can hand a proposal (a CLUSTER write, or a replica's
    /// self-promotion) to the node it recognizes as leader, instead of failing with a
    /// bare redirect. The production adapter (`ironcache-raft-net`) intercepts it
    /// BEFORE the engine, proposes locally on the leader, and replies
    /// [`RaftMsg::ForwardProposeResult`]. The variant lives on `RaftMsg` only because
    /// the wire codec and the cluster bus carry `RaftMsg` values; the engine's
    /// [`on_message`](RaftNode::on_message) treats it (and the result) as an inert
    /// no-op so no consensus decision or [`Effects`] ever depends on it.
    ForwardPropose {
        /// A correlation id, allocated by the forwarding follower (a monotonic run-loop
        /// counter, never random), echoed back in the result so the follower matches
        /// the reply to its pending await.
        corr: u64,
        /// The opaque payload to propose on the leader (the engine never interprets it).
        payload: EntryPayload,
    },
    /// The LEADER-TO-FOLLOWER reply to a [`RaftMsg::ForwardPropose`] (HA-9). Like its
    /// request, this is transport-level and inert to the pure engine. `outcome` is the
    /// same that a local `Propose` reports. A recipient that is NOT the leader says so
    /// (ONE-HOP rule: a non-leader that receives a `ForwardPropose` does not chain it
    /// onward; the origin retries, by then knowing the new leader).
    ForwardProposeResult {
        /// The correlation id from the originating [`RaftMsg::ForwardPropose`].
        corr: u64,
        /// What has become of the forwarded proposal.
        outcome: ProposeOutcome,
    },
    /// The INSTALLSNAPSHOT RPC (Raft section 7 / Figure 13): a leader ships its
    /// state-machine snapshot to a follower whose required log entries the leader has
    /// ALREADY COMPACTED away (the follower's `next_index` fell below the leader's
    /// `log_start_index`, so an AppendEntries can no longer carry the missing prefix).
    ///
    /// PROD-9 CHUNKED transfer (Figure 13's `offset` / `done`): the snapshot is sent in
    /// BOUNDED SEQUENTIAL chunks, each well under the cluster-bus max-frame length, rather
    /// than as one giant frame (which risks the frame bound and a memory spike on both
    /// ends). `data` is the chunk at byte `offset` of the snapshot; `offset == 0` is the
    /// FIRST chunk (which (re)starts the follower's receive buffer), and `done == true`
    /// marks the LAST chunk (the only chunk on which the follower validates + installs the
    /// fully-received snapshot). The leader sends chunks one at a time and advances on each
    /// ack (see [`InstallSnapshotResp`](RaftMsg::InstallSnapshotResp)); a SINGLE chunk
    /// (`offset == 0`, `done == true`) carrying the whole snapshot is byte-equivalent to
    /// the pre-PROD-9 whole-snapshot install. `last_included_index` /
    /// `last_included_term` / `members` are the snapshot's metadata, repeated
    /// on every chunk (they are tiny and let a fresh receive buffer be keyed by them); the
    /// follower adopts them only when it installs on `done`.
    ///
    /// SAFETY (State-Machine-Safety): a leader snapshots ONLY its applied = committed
    /// prefix, so `last_included_index` is committed; installing it on a follower moves
    /// that follower FORWARD to a committed prefix and can never overwrite a different
    /// committed entry. The follower runs the standard [`observe_term`] higher-term
    /// step-down FIRST, exactly like the other RPC handlers. A PARTIAL transfer (not all
    /// chunks received) is NEVER installed: only a contiguous `0..len` sequence ending in
    /// `done` installs, so a dropped / reordered / duplicated chunk cannot corrupt the
    /// install (the follower rejects an out-of-order chunk and replies the offset it next
    /// expects so the leader retries from there).
    InstallSnapshot {
        /// The leader's term.
        term: u64,
        /// The leader, so the follower records / redirects to it (mirrors AppendEntries).
        leader_id: NodeId,
        /// The snapshot's last included log index (its state subsumes every entry
        /// at-or-below this).
        last_included_index: u64,
        /// The term of the snapshot's last included entry (the prev-log-term the entry
        /// FOLLOWING the snapshot is checked against).
        last_included_term: u64,
        /// PROD-9: the byte OFFSET of this chunk within the full snapshot (Figure 13).
        /// `0` is the first chunk and (re)starts the follower's receive buffer; a later
        /// chunk must arrive at exactly the follower's accumulated length or it is rejected.
        offset: u64,
        /// The snapshot bytes for THIS chunk (Figure 13 `data`): the slice of the
        /// [`StateMachine`]-serialized state at `[offset, offset + data.len())`. Bounded
        /// by [`RaftConfig::snapshot_chunk_bytes`].
        data: Vec<u8>,
        /// PROD-9: `true` on the LAST chunk (Figure 13 `done`). The follower validates +
        /// installs the assembled snapshot ONLY on `done`; a non-`done` chunk is buffered
        /// and acked so the leader sends the next one.
        done: bool,
        /// HA-3d: who the members were at `last_included_index`. The
        /// snapshot subsumes the `ConfigChange` entries of the compacted prefix, so the
        /// follower cannot rebuild the configuration from its (now-truncated) log alone;
        /// it adopts these, then applies any surviving
        /// post-snapshot `ConfigChange` tail on top.
        members: Members,
    },
    /// A follower's reply to a [`RaftMsg::InstallSnapshot`] (Raft Figure 13 results).
    /// Carries the follower's `term` (so the leader can step down on a higher one), the
    /// `last_included_index` of the snapshot being transferred (ECHOED from the request),
    /// and the PROD-9 CHUNK PROGRESS: `installed` (the final chunk was applied) plus
    /// `next_offset` (the byte offset the follower next expects when the transfer is NOT
    /// yet complete).
    ///
    /// PROD-9 chunked acks (Figure 13):
    /// - On a buffered non-final chunk the follower replies `installed == false` and
    ///   `next_offset == ` its accumulated length, so the leader sends the next chunk from
    ///   there.
    /// - On the final chunk (`done`) the follower installs and replies `installed == true`, and
    ///   on any chunk if it has committed all that the snapshot stands for already;
    ///   the leader then advances this follower's `match_index`/`next_index` from the
    ///   echoed `last_included_index`.
    /// - On a REJECTED chunk (a stale-term retransmit, or one that did not arrive at the
    ///   expected offset) the follower replies `installed == false` and `next_offset == `
    ///   the offset it actually expects (`0` for a not-yet-started transfer), so the leader
    ///   restarts / continues from the right place rather than corrupting the buffer.
    ///
    /// SAFETY (no false-commit): on `installed` the leader advances the follower's
    /// `match_index`/`next_index` from the echoed `last_included_index`, NOT from the
    /// leader's OWN current `load_snapshot()` meta. The leader may compact AGAIN (to a
    /// higher index `K'`) between sending `InstallSnapshot(K)` and receiving this reply;
    /// reading the leader's current meta would set `match_index[from] = K' > K`, claiming
    /// the follower replicated past what it actually installed and risking a commit on a
    /// non-majority (Figure 13). Echoing `K` keeps `match_index` honest. A non-`installed`
    /// reply advances NO marker -- it only steers the next chunk's offset.
    InstallSnapshotResp {
        /// The follower's current term, for the leader to update itself.
        term: u64,
        /// The `last_included_index` of the snapshot being transferred, echoed from the
        /// [`RaftMsg::InstallSnapshot`] request. On an `installed` reply the leader advances
        /// this follower's markers from exactly that index (and never past it).
        last_included_index: u64,
        /// PROD-9: `true` if the follower has everything that the snapshot stands for: this was the
        /// FINAL (`done`) chunk, or it had all of that before. `false` for a
        /// buffered-but-incomplete chunk or a rejected one (the leader advances no replication
        /// marker then).
        installed: bool,
        /// PROD-9: the byte offset the follower NEXT expects for this snapshot transfer
        /// (its accumulated received length), so the leader sends the next chunk from
        /// there. Meaningful only when `installed == false`; ignored on an `installed`
        /// reply (the transfer is complete).
        next_offset: u64,
    },
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! For how long a node may go on without a word from the others.
//!
//! A primary that is cut off from the others does not hear that one of its replicas takes its place. What it
//! confirms to its clients from then on is lost once it does hear of it. So a primary with replicas only serves
//! its keys for a certain time after its last contact with the cluster ([`Contact::is_lost`]), and the leader
//! of the cluster lets no replica take a place on its own before that time is certainly over
//! ([`Heard::too_early`]). The time is the patience of the primary (`failover_timeout_secs`): it stops
//! [`STOPS_EARLIER`] before it ends, and the leader agrees [`AGREES_EARLIER`] before.
//!
//! A node has been **in contact** as of some moment if everything that the cluster had decided by then about
//! its place is in its own log.
//!
//! # Times in the messages
//!
//! When a message arrives says nothing about its age. If a machine stands still for a while, what the others
//! had sent before waits in its buffers, and seems to be new afterwards. So each node says with every message
//! when it has sent it, by its own clock, and the others send back the last time that they have got from it
//! ([`Times`]). Only its own times mean anything to a node, so the clocks need not agree about what time it is.
//! They only have to go at the same speed.
//!
//! - **The leader**: whoever answers it in its own term still followed it when it sent what is answered. If a
//!   majority did, nobody else can have been elected before that.
//! - **The others**: the leader sends their last time back with its log, less the time for which it is not
//!   certain itself. It only does so if the message brings them to the end of its log. For the receiver it only
//!   counts if it has taken the message, and if the last entry that was committed is from the term of this
//!   leader, and applied here.
//! - **One or two voters**: nothing can be decided without the consent of each of them, so they are always in
//!   contact. That is only so as long as nobody is about to join or to leave. Then only what the leader knows counts
//!   again at once, because that is from where it waits.
//! - **What comes late** does not count. When a connection has been given up, the system still tries to deliver what was sent
//!   on it, for many seconds. If the leader took that for a sign of life, it would begin to wait anew each time, although the
//!   node has stopped long ago. Nobody can tell how long a message was on its way, but it says what its sender had heard last
//!   from the leader. If that is older than [`LATE`], the leader does not wait because of it, and does not send its time back
//!   either. Only both together are safe, since a primary goes on with each time that comes back.
//!
//! Every message has such times, also if there are no replicas: when a node gets its first one, the leader has to know when
//! that node was well. Only a node of version 0.1.0 says nothing of this. Whoever hears from one is in contact as of when the
//! message comes. That is only so as long as there are no replicas, and nobody can take the place of anybody.
//!
//! # Why nobody goes on after its place is gone
//!
//! Say a primary goes on because it was in contact as of the moment `t`.
//!
//! 1. The leader that has told it so has heard from it at `t` or later, and waits from there. So nothing that
//!    this leader decides on after that comes too soon.
//! 2. What this leader had decided on before is in the log of the primary. If it is committed, it is applied.
//!    If not, the primary stops at once (see below).
//! 3. At `t`, a majority still followed that leader. Whoever is elected later has the votes of a majority as well, so at
//!    least one node belongs to both. Each node says with its vote for how long it has neither followed anybody nor led
//!    the others ([`Times::unled`]). So the next leader knows a moment that is certainly not before `t`, and waits from
//!    there, and not from its election, which can take a while. Whatever it has in its log from the time before is
//!    committed and applied before the primary can be in contact with it.
//!
//! The third point also holds if members have joined or left since `t`. Two majorities only need to have no node in common
//! if there was more than one such change. But each of them has to be committed before the next one begins, by a leader
//! that was elected after `t` itself, and with a majority that has followed that one.
//!
//! A new leader waits for a second at least. If there was none for a while, the first message of a primary says that it is
//! not well, because it does not know yet that somebody leads the cluster again.
//!
//! Both go by the same patience, because it is in the log: the primary says it when it begins to serve its replicas
//! ([`ConfigCmd::Serves`]). It only goes on for longer than [`SHORTEST_PATIENCE`](ironcache_cluster::SHORTEST_PATIENCE)
//! once it has applied that itself. So the entry is committed, and every leader has it in its log. A new one does not
//! know at first what of its log is committed, so it agrees to nothing before it has committed an entry of its own.
//!
//! **An entry that gives the place of this node to another one ends the contact at once**, before this node
//! confirms that it has it, and as long as it is neither applied nor gone. This is also what makes a failover
//! safe that somebody has asked for, if the primary is one of two voters.
//!
//! # Nodes that are not well
//!
//! The Raft task goes on if the shards of a node hang, but such a node has to be replaced. So has one that
//! nothing reaches any more, although its own messages still get through. So each node says with its messages
//! whether it is well: whether its shards are at work, and whether it has been in contact not long ago
//! ([`HEARS_NOBODY`]). If it is not, its messages are no sign of life, and for itself such times don't count
//! either.
//!
//! **Whoever asks for votes hears no leader**, so that is no sign of life either. A primary that the leader can't reach any
//! more asks the others for votes, and goes on with it after it has stopped. If they took that for more, they would want its
//! place later than the leader would agree.
//!
//! # When a node was last well
//!
//! A replica wants the place of its primary when nobody has heard for too long that the primary is well. What the replica
//! hears itself does not matter: a primary that is cut off from the leader may still have a connection with its replicas,
//! and if the network loses a part of everything, what the primary has sent before it stopped arrives one by one for a long
//! time. And if that connection is broken, the copy gets older while the primary goes on. The replica has to know for how
//! long, or it would take over with an old copy when the primary fails.
//!
//! So the leader says with its log which nodes have not told it for a while that they are well, and for how long
//! ([`Envelope::silent`](crate::Envelope::silent)). All members that it does not name were well just before. That way
//! every node still knows it if the leader fails, too. The others say the same with their answers, because the leader may
//! have been away itself, or have been started again. It hears that long before it lets a replica take over
//! ([`Heard::too_early`]).
//!
//! No node ever seems to be well at a time when it was not: as with the contact, what a message says was so when the last
//! message from here had arrived at the other end, however long the answer was on its way. A node that was away itself says
//! nothing about the others before the leader has told it more ([`Well::told`]).
//!
//! # Which nodes are down
//!
//! Whoever looks at the cluster wants to know that, with `CLUSTER NODES` for example. Nothing is decided by it: whether a
//! replica may take a place is another question, and that one leaves no room for doubt. Only the leader hears from all the
//! others, so it says with its log which members are down ([`Envelope::down`](crate::Envelope::down)). These are the ones that
//! have not answered it for [`HEARS_NOBODY`]. So all nodes say the same, also if there are no replicas. Whoever is not a member
//! can't answer: if a node has gone on without the others (`CLUSTER RECOVER`), it still knows them and their slots, and they
//! are down until they are let in again. A node that has not heard the leader for so long itself can't tell
//! ([`Presence::Unknown`]).
//!
//! # What this does not cover
//!
//! - A process that stands still exactly between its last look at its contact and the system call that sends the reply.
//!   A command looks before it runs. If it has written something, the connection looks once more before the client hears
//!   of it, and before each part of a long reply.
//! - A clock that stands still, for example because a virtual machine is suspended.
//! - Failovers that somebody asks for, if the primary can't be reached: it goes on until it hears of it, or
//!   until its time is over.
//! - `CLUSTER FORGET` of one of two voters that is alive, but can't be reached: it does not hear that it is not
//!   needed any more.

use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use ironcache_env::{Clock, Monotonic, SystemEnv};
use ironcache_raft::{
    ConfigCmd, Effects, EntryPayload, NodeId, RaftMsg, RaftStorage, StateMachine,
};
use ironcache_runtime::Runtime;

use crate::entry::{Cursor, put_u64};
use crate::{Envelope, RaftClusterBusNode, node_id_from_announce};

/// A primary stops serving its keys so long before its patience is over.
const STOPS_EARLIER: Duration = Duration::from_secs(1);

/// The leader lets a replica take over so long before the patience of the primary is over, and no replica wants to do that any
/// sooner. By then the primary has stopped half a second ago.
pub const AGREES_EARLIER: Duration = Duration::from_millis(500);

/// A leader that has only just been elected does not know enough yet, but it will after about this time.
pub(crate) const SOON: Duration = Duration::from_millis(100);

/// By then, a new leader has heard from everybody who is there. It asks them ten times a second.
pub(crate) const HEARS_FROM_ALL: Duration = Duration::from_secs(1);

/// A node that was not in contact for so long says that it is not well. That is longer than most elections
/// take, and it is not longer than any primary goes on.
const HEARS_NOBODY: Duration = Duration::from_secs(3);

/// If a message answers something that is older than this, it may have been on its way for long, so it is no sign of life. A
/// connection is given up after so long without a confirmation, too, and then Raft says again whatever still matters.
const LATE: Duration = Duration::from_secs(2);

/// The leader only names those nodes that have been silent for longer than this. The others know it from the leader, so for
/// them it is [`HEARS_NOBODY`]. And a node that was in contact not longer ago can get something from another one
/// ([`Contact::is_recent`]).
const NOT_LONG_AGO: Duration = Duration::from_secs(1);

/// Nobody watches the contact of this node, so it always is as if somebody had just told it everything.
const FOR_EVER: Monotonic = Monotonic::from_since_origin(Duration::MAX);

/// Says whether the shards of a node are at work.
pub type IsAtWork = Box<dyn Fn() -> bool + Send>;

/// `time` in nanoseconds. There is room for 584 years.
pub(crate) fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// Until when a node may go on, and when the others were well. The Raft task says it, and everybody else may ask.
#[derive(Debug)]
pub(crate) struct Contact {
    /// The clock of all times in this module. Its origin is that of this node alone.
    clock: SystemEnv,
    /// In nanoseconds since the origin of the clock.
    until: AtomicU64,
    /// As of when this node was last in contact, in the same way. 0: never.
    last: AtomicU64,
    well: Mutex<Well>,
    down: Mutex<Down>,
}

/// Whether a node of the cluster is there ([`RaftHandle::presence_of`](crate::RaftHandle::presence_of)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// It answers the leader. That does not mean that it serves anything yet.
    Here,
    /// The leader has had no answer from it for a few seconds, or it is not a member of the cluster.
    Down,
    /// Whoever was asked has not heard the leader for a few seconds itself.
    Unknown,
}

/// The members of the cluster that are down, as the leader has said it for the last time.
#[derive(Debug, Default)]
struct Down {
    nodes: BTreeSet<NodeId>,
    /// All members. `None`: nobody has said who they are, so each node counts as one. That is only so in tests.
    members: Option<BTreeSet<NodeId>>,
    /// When the leader has said it. `None`: it has not said anything yet.
    told: Option<Monotonic>,
}

impl Down {
    /// Whether the leader has said it not long ago.
    fn is_recent(&self, now: Monotonic) -> bool {
        let age = |told| now.saturating_duration_since(told);
        self.told.is_some_and(|told| age(told) < HEARS_NOBODY)
    }
}

/// When the others were well, as far as this node knows.
#[derive(Debug, Default)]
pub(crate) struct Well {
    /// As of when each of them was certainly well for the last time.
    last: BTreeMap<NodeId, Monotonic>,
    /// As of when this node knew as much about that as the leader, or was the leader.
    told: Option<Monotonic>,
}

impl Well {
    /// As of `at`, `node` had been silent for so long.
    pub(crate) fn note(&mut self, node: NodeId, at: Monotonic, silence: Duration) {
        if let Some(at) = at.checked_sub(silence) {
            let last = self.last.entry(node).or_insert(at);
            *last = at.max(*last);
        }
    }

    fn note_told(&mut self, at: Monotonic) {
        self.told = self.told.max(Some(at));
    }

    /// For how long nobody has heard from `node` that it is well. That is [`Duration::MAX`] if nobody ever has. `None`: this
    /// node does not know what the others have heard lately.
    fn silence_of(&self, node: NodeId, now: Monotonic) -> Option<Duration> {
        let since = |at| now.saturating_duration_since(at);
        let is_recent = |&at: &Monotonic| since(at) < HEARS_NOBODY;
        self.told.filter(is_recent)?;
        Some(self.last.get(&node).map_or(Duration::MAX, |&at| since(at)))
    }
}

impl Contact {
    /// Nobody keeps an eye on it, so it never ends.
    pub(crate) fn for_ever() -> Self {
        Contact {
            clock: SystemEnv::new(),
            until: AtomicU64::new(u64::MAX),
            last: AtomicU64::new(u64::MAX),
            well: Mutex::new(Well {
                last: BTreeMap::new(),
                told: Some(FOR_EVER),
            }),
            down: Mutex::new(Down {
                told: Some(FOR_EVER),
                ..Down::default()
            }),
        }
    }

    /// From now on somebody does, but nothing is known yet.
    fn begin(&self) {
        self.lasts_until(None);
        self.note_last(None);
        *self.well() = Well::default();
        *self.down() = Down::default();
    }

    pub(crate) fn now(&self) -> Monotonic {
        self.clock.now()
    }

    /// `None`: it is over.
    fn lasts_until(&self, until: Option<Monotonic>) {
        let until = until.map_or(0, |until| nanos(until.since_origin()));
        self.until.store(until, Ordering::Release);
    }

    /// Whether the time is over. Whoever reads slots or roles after this sees at least what was known when it
    /// was not.
    pub(crate) fn is_lost(&self) -> bool {
        // In this order: should the process stand still in between, it is later than it seems, not earlier.
        let until = self.until.load(Ordering::Acquire);
        nanos(self.now().since_origin()) >= until
    }

    fn note_last(&self, at: Option<Monotonic>) {
        let last = at.map_or(0, |at| nanos(at.since_origin()));
        self.last.store(last, Ordering::Release);
    }

    /// Whether this node was in contact not longer before `now` than [`NOT_LONG_AGO`].
    pub(crate) fn is_recent(&self, now: Monotonic) -> bool {
        let last = self.last.load(Ordering::Acquire);
        let silence = nanos(now.since_origin()).saturating_sub(last);
        last > 0 && silence < nanos(NOT_LONG_AGO)
    }

    pub(crate) fn well(&self) -> MutexGuard<'_, Well> {
        self.well.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The same as [`Well::silence_of`] at this moment.
    pub(crate) fn silence_of(&self, node: NodeId) -> Option<Duration> {
        self.well().silence_of(node, self.now())
    }

    fn down(&self) -> MutexGuard<'_, Down> {
        self.down.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The same as [`RaftHandle::presence_of`](crate::RaftHandle::presence_of) at the moment `now`.
    fn presence_at(&self, names: &[NodeId], now: Monotonic) -> Presence {
        let down = self.down();
        let is_there = |name: &NodeId| {
            let is_member = |members: &BTreeSet<NodeId>| members.contains(name);
            down.members.as_ref().is_none_or(is_member) && !down.nodes.contains(name)
        };
        if !down.is_recent(now) {
            Presence::Unknown
        } else if names.iter().any(is_there) {
            Presence::Here
        } else {
            Presence::Down
        }
    }

    pub(crate) fn presence_of(&self, names: &[NodeId]) -> Presence {
        self.presence_at(names, self.now())
    }

    /// Only for tests.
    pub(crate) fn set_down(&self, nodes: BTreeSet<NodeId>, members: BTreeSet<NodeId>) {
        let mut down = self.down();
        (down.nodes, down.members) = (nodes, Some(members));
    }

    /// Only for tests.
    pub(crate) fn set_lost(&self, is_lost: bool) {
        self.well().told = (!is_lost).then_some(FOR_EVER);
        self.down().told = (!is_lost).then_some(FOR_EVER);
        let time = if is_lost { 0 } else { u64::MAX };
        self.until.store(time, Ordering::Release);
        self.last.store(time, Ordering::Release);
    }
}

/// What a node says about the time with a message. See the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Times {
    /// When the sender has sent the message. It means nothing to anybody else.
    pub sent: u64,
    /// Whether the sender is well.
    pub is_well: bool,
    /// The last `sent` that the sender has had from the receiver. If this is the log of the leader: less the
    /// time for which the leader is not certain itself.
    pub known: Option<u64>,
    /// If this goes with a vote: for how long the sender has neither followed anybody nor led the others. A node that was
    /// started again does not know any more what was before, so then it is how long it runs.
    pub unled: Option<Duration>,
}

impl Times {
    const IS_WELL: u8 = 1;
    const HAS_KNOWN: u8 = 2;
    const HAS_UNLED: u8 = 4;

    /// Append a byte that says what there is, then `sent` and `known`, and then `unled` if it is there.
    pub(crate) fn put(&self, out: &mut Vec<u8>) {
        let mut flags = 0;
        for (is_so, flag) in [
            (self.is_well, Self::IS_WELL),
            (self.known.is_some(), Self::HAS_KNOWN),
            (self.unled.is_some(), Self::HAS_UNLED),
        ] {
            if is_so {
                flags |= flag;
            }
        }
        out.push(flags);
        put_u64(out, self.sent);
        put_u64(out, self.known.unwrap_or_default());
        if let Some(unled) = self.unled {
            put_u64(out, nanos(unled));
        }
    }

    /// `None`: that is too short.
    pub(crate) fn get(cur: &mut Cursor<'_>) -> Option<Self> {
        let flags = cur.u8()?;
        let (sent, known) = (cur.u64()?, cur.u64()?);
        let unled = if flags & Self::HAS_UNLED != 0 {
            Some(Duration::from_nanos(cur.u64()?))
        } else {
            None
        };
        Some(Times {
            sent,
            is_well: flags & Self::IS_WELL != 0,
            known: (flags & Self::HAS_KNOWN != 0).then_some(known),
            unled,
        })
    }
}

/// The members of a cluster that have not said for a while that they are well, and for how long.
pub type Silent = BTreeMap<NodeId, Duration>;

/// What a message says about the contact of its receiver, should the engine take it.
#[derive(Debug)]
pub(crate) enum Word {
    /// The leader of `term` has sent its log, which ends with the entry `last`. The first `committed` entries were
    /// committed.
    Log {
        term: u64,
        last: u64,
        committed: u64,
        times: Option<Times>,
        silent: Option<Silent>,
        /// Who is down.
        down: BTreeSet<NodeId>,
    },
    /// The leader of `term` has sent a part of its snapshot.
    Snapshot {
        term: u64,
        /// Who is down.
        down: BTreeSet<NodeId>,
    },
    /// `from` follows the leader of `term`.
    Answer {
        from: NodeId,
        term: u64,
        times: Option<Times>,
        silent: Silent,
    },
}

impl Word {
    /// What `msg` says, which has come from `from` with this envelope.
    pub(crate) fn of(from: NodeId, msg: &RaftMsg, envelope: Envelope) -> Option<Self> {
        let Envelope {
            times,
            silent,
            down,
            ..
        } = envelope;
        match msg {
            RaftMsg::AppendEntries {
                term,
                prev_log_index,
                entries,
                leader_commit,
                ..
            } => Some(Word::Log {
                term: *term,
                last: prev_log_index + entries.len() as u64,
                committed: *leader_commit,
                times,
                silent,
                down,
            }),
            &RaftMsg::InstallSnapshot { term, .. } => Some(Word::Snapshot { term, down }),
            &(RaftMsg::AppendEntriesResp { term, .. }
            | RaftMsg::InstallSnapshotResp { term, .. }) => {
                let silent = silent.unwrap_or_default();
                Some(Word::Answer {
                    from,
                    term,
                    times,
                    silent,
                })
            }
            _ => None,
        }
    }
}

/// This node leads the cluster.
#[derive(Debug, Clone, Copy)]
struct Lead {
    term: u64,
    /// When it was elected.
    since: Monotonic,
    /// After this moment nobody was in contact any more through a leader before this one.
    from: Monotonic,
}

/// What this node has heard from the others, and when.
#[derive(Debug)]
pub(crate) struct Heard {
    me: NodeId,
    /// Is added to each time that this node sends, so that one from an earlier run of it can't seem to be one
    /// of this run.
    offset: u64,
    /// The last [`Times::sent`] of each other node.
    sent: BTreeMap<NodeId, u64>,
    /// The same, but only from messages that have not come late ([`LATE`]). If this node leads the others, it sends these back.
    in_time: BTreeMap<NodeId, u64>,
    /// When each node, this one included, has last said that it is well, and not late.
    well: BTreeMap<NodeId, Monotonic>,
    leads: Option<Lead>,
    /// When this node has last followed somebody, or led the others. At first: when it was started. `None`: it does not run
    /// yet.
    led: Option<Monotonic>,
    /// For this term, these others have given their votes to this node. Each of them has not followed anybody since then, nor
    /// led the others. `None`: it has not said that.
    votes: (u64, BTreeMap<NodeId, Option<Monotonic>>),
    /// As of when each other node still followed this one, in that term.
    followed: BTreeMap<NodeId, Monotonic>,
    /// Since when this one waits for the answers of each of them: since it has been elected, or since that one is a member.
    /// `None`: that one was down then already.
    awaited: BTreeMap<NodeId, Option<Monotonic>>,
    /// As of when this node was last in contact.
    in_contact: Option<Monotonic>,
    /// Whether its shards are at work.
    is_at_work: bool,
    /// Since when it has been well without a break. `None`: it is not.
    well_since: Option<Monotonic>,
    /// As of when it was last in contact while it was well. A leader waits at least from there.
    served: Option<Monotonic>,
    /// When it was last well while the others could not decide anything without it. `None`: they can.
    was_needed: Option<Monotonic>,
}

impl Heard {
    /// `offset` should be another number for every run of the node.
    pub(crate) fn new(me: NodeId, offset: u64) -> Self {
        Heard {
            me,
            offset,
            sent: BTreeMap::new(),
            in_time: BTreeMap::new(),
            well: BTreeMap::new(),
            leads: None,
            led: None,
            votes: (0, BTreeMap::new()),
            followed: BTreeMap::new(),
            awaited: BTreeMap::new(),
            in_contact: None,
            is_at_work: false,
            well_since: None,
            served: None,
            was_needed: None,
        }
    }

    /// The moment `at` as this node says it to the others.
    fn to_stamp(&self, at: Monotonic) -> u64 {
        nanos(at.since_origin()).wrapping_add(self.offset)
    }

    /// The moment that this node has once said as `stamp`. `None`: it was in an earlier run.
    fn to_moment(&self, stamp: u64, now: Monotonic) -> Option<Monotonic> {
        let age = self.to_stamp(now).wrapping_sub(stamp);
        now.checked_sub(Duration::from_nanos(age))
    }

    /// Something has happened by `now`. Before this node looks at it, it notes whether its own shards are at
    /// work.
    pub(crate) fn begin(&mut self, is_at_work: bool, now: Monotonic) {
        self.led.get_or_insert(now);
        self.is_at_work = is_at_work;
        self.note_health(now);
    }

    fn note_health(&mut self, now: Monotonic) {
        let is_recent = |at| now.saturating_duration_since(at) < HEARS_NOBODY;
        if self.is_at_work && self.in_contact.is_some_and(is_recent) {
            self.well_since.get_or_insert(now);
            self.well.insert(self.me, now);
        } else {
            self.well_since = None;
        }
    }

    /// Whether this node leads the cluster for so short a time that somebody may be there from whom it has not heard yet.
    pub(crate) fn leads_since_just_now(&self, now: Monotonic) -> bool {
        let is_new = |lead: Lead| now.saturating_duration_since(lead.since) < HEARS_FROM_ALL;
        self.leads.is_some_and(is_new)
    }

    /// The node `from` has sent `msg` with these times. Returns as of when it was well, if that is certain.
    pub(crate) fn note(
        &mut self,
        from: NodeId,
        msg: &RaftMsg,
        times: &Times,
        now: Monotonic,
    ) -> Option<Monotonic> {
        let sent = times.sent;
        self.sent.insert(from, sent);
        if matches!(msg, RaftMsg::PreVote { .. } | RaftMsg::RequestVote { .. }) {
            return None;
        }
        // It has sent this after it had heard `known` from this node.
        let after = self.to_moment(times.known?, now)?;
        if now.saturating_duration_since(after) <= LATE {
            self.in_time.insert(from, sent);
            if times.is_well {
                self.well.insert(from, now);
            }
        }
        times.is_well.then_some(after)
    }

    /// This node has just told a leader that it follows it.
    pub(crate) fn note_led(&mut self, now: Monotonic) {
        self.led = Some(now);
    }

    /// `from` has sent this to this node. If that is a vote for it, the next leader may need to know what it says.
    pub(crate) fn note_vote(
        &mut self,
        from: NodeId,
        msg: &RaftMsg,
        times: Option<&Times>,
        now: Monotonic,
    ) {
        let &RaftMsg::RequestVoteResp {
            term,
            vote_granted: true,
        } = msg
        else {
            return;
        };
        if self.votes.0 != term {
            self.votes = (term, BTreeMap::new());
        }
        // However long that was on its way: it was no later than this.
        let unled = times.and_then(|times| times.unled);
        let led = unled.map(|unled| now.checked_sub(unled).unwrap_or(Monotonic::ZERO));
        self.votes.1.insert(from, led);
    }

    /// This node leads the cluster in this term since this step, or it does not.
    fn note_role(&mut self, term: Option<u64>, now: Monotonic) {
        if self.leads.is_some() {
            self.led = Some(now);
        }
        if self.leads.map(|lead| lead.term) != term {
            self.leads = term.map(|term| Lead {
                term,
                since: now,
                from: self.nobody_led_since(term).unwrap_or(now),
            });
            self.followed.clear();
            self.awaited.clear();
        }
    }

    /// This node has got the votes of a majority for this `term`. Since when has nobody been in contact through a leader
    /// before it? See the module docs. `None`: one of them has not said anything about that.
    fn nobody_led_since(&self, term: u64) -> Option<Monotonic> {
        let (of, votes) = &self.votes;
        if *of != term {
            return None;
        }
        let mut all = votes.values().copied();
        all.try_fold(self.led?, |last, led| Some(last.max(led?)))
    }

    /// As of `at` the node `from` still followed this one.
    fn note_follower(&mut self, from: NodeId, at: Monotonic) {
        let last = self.followed.entry(from).or_insert(at);
        *last = at.max(*last);
    }

    /// Which ones of the `others` are down. This node leads them, so they have to answer it. If one of them `was_down` before
    /// that, it does not get any time for its first answer.
    fn who_is_down(
        &mut self,
        mut others: BTreeSet<NodeId>,
        was_down: impl Fn(NodeId) -> bool,
        now: Monotonic,
    ) -> BTreeSet<NodeId> {
        self.awaited.retain(|node, _| others.contains(node));
        others.retain(|&node| {
            let awaited = self.awaited.entry(node);
            let since = *awaited.or_insert_with(|| (!was_down(node)).then_some(now));
            let last = self.followed.get(&node).copied().max(since);
            last.is_none_or(|last| now.saturating_duration_since(last) >= HEARS_NOBODY)
        });
        others
    }

    /// As of when at least `needed` of these nodes still followed this one.
    fn followed_by(
        &self,
        nodes: impl Iterator<Item = NodeId>,
        needed: usize,
        now: Monotonic,
    ) -> Option<Monotonic> {
        let Some(others) = needed.checked_sub(1) else {
            return Some(now);
        };
        let mut moments: Vec<_> = nodes
            .filter_map(|node| self.followed.get(&node).copied())
            .collect();
        moments.sort_unstable();
        moments.into_iter().nth_back(others)
    }

    /// This node was in contact as of `at`.
    fn note_contact(&mut self, at: Option<Monotonic>, now: Monotonic) {
        self.in_contact = self.in_contact.max(at);
        self.note_health(now);
        let at = at.filter(|&at| self.well_since.is_some_and(|since| since <= at));
        self.served = self.served.max(at);
    }

    /// Whether the others can't decide anything without this node now. If so, it is in contact.
    fn note_needed(&mut self, is_needed: bool, now: Monotonic) {
        if !is_needed {
            self.was_needed = None;
            return;
        }
        self.in_contact = Some(now);
        self.note_health(now);
        if self.well_since.is_some() {
            self.was_needed = Some(now);
        }
    }

    /// For how long a replica still has to wait before it may take the place of `primary` on its own. `None`:
    /// not at all.
    fn too_early(&self, primary: NodeId, patience: Duration, now: Monotonic) -> Option<Duration> {
        let from = self.leads.map(|lead| lead.from);
        let heard = self.well.get(&primary).copied();
        let end = from
            .max(heard)?
            .saturating_add(patience.saturating_sub(AGREES_EARLIER));
        // If the primary is there, it has told a new leader so by then.
        let knows = self
            .leads
            .map(|lead| lead.since.saturating_add(HEARS_FROM_ALL));
        let end = Some(end).max(knows)?;
        let left = end.saturating_duration_since(now);
        (!left.is_zero()).then_some(left)
    }
}

impl<R, S, M> RaftClusterBusNode<R, S, M>
where
    R: Runtime,
    S: RaftStorage,
    M: StateMachine,
{
    /// Keep an eye on how long this node has been without contact with the others, so that it does not go on as
    /// a primary after a replica has taken its place
    /// ([`RaftHandle::is_cut_off`](crate::RaftHandle::is_cut_off)).
    ///
    /// `is_at_work` says whether the shards of this node are at work. It is asked at every event, so it has to be
    /// quick.
    pub fn watch_contact(&mut self, is_at_work: IsAtWork) {
        self.is_watched = true;
        self.is_at_work = is_at_work;
        self.contact.begin();
    }

    /// After every step of the engine, and before anybody hears what it has led to: until when may this node go
    /// on now? `word` is what the message has said, if it was one.
    pub(crate) fn note_contact(&mut self, word: Option<&Word>, effects: &Effects, now: Monotonic) {
        let (raft, heard) = (&self.raft, &mut self.heard);
        let (term, log) = (raft.current_term(), raft.storage());
        heard.note_role(raft.is_leader().then_some(term), now);

        let has_replicas = raft.state_machine().has_replicas();
        let moment = |heard: &Heard, times: Option<Times>| match times {
            Some(times) => heard.to_moment(times.known?, now),
            // That is from version 0.1.0. All that can be said is when the message has come.
            None => (!has_replicas).then_some(now),
        };
        match word {
            Some(&Word::Log {
                term: of,
                last,
                committed,
                times,
                ref silent,
                ..
            }) if of == term => {
                let is_taken = effects.sends.iter().any(|(_, msg)| {
                    matches!(msg, RaftMsg::AppendEntriesResp { success: true, .. })
                });
                if is_taken && raft.commit_index() >= committed && log.term_at(committed) == term {
                    let at = moment(heard, times);
                    heard.note_contact(at, now);
                    // With the same log, both know the same members.
                    let is_whole = log.last_log_index() == last;
                    if let Some((at, silent)) = at.zip(silent.as_ref()).filter(|_| is_whole) {
                        let mut well = self.contact.well();
                        for node in raft.members().all() {
                            let silence = silent.get(&node).copied().unwrap_or(NOT_LONG_AGO);
                            well.note(node, at, silence);
                        }
                        well.note_told(at);
                    }
                }
            }
            Some(&Word::Answer {
                from,
                term: of,
                times,
                ref silent,
            }) if of == term && raft.is_leader() => {
                if let Some(at) = moment(heard, times) {
                    heard.note_follower(from, at);
                    let mut well = self.contact.well();
                    for (&node, &silence) in silent {
                        well.note(node, at, silence);
                    }
                }
            }
            _ => {}
        }
        if raft.is_leader() {
            self.contact.well().note_told(now);
        }

        let me = raft.id();
        let voters = raft.voters();
        let others = voters.iter().copied().filter(|&voter| voter != me);
        let is_voter = voters.contains(&me);
        let majority = voters.len() / 2 + 1;
        if raft.knows_what_is_committed() {
            let needed = majority - usize::from(is_voter);
            let at = heard.followed_by(others, needed, now);
            heard.note_contact(at, now);
        }
        let is_needed = is_voter && voters.len() == majority;
        let is_settled = || raft.learners().is_empty() && !raft.has_membership_change_in_flight();
        heard.note_needed(is_needed && raft.has_caught_up() && is_settled(), now);

        if self.is_watched {
            let patience = raft.state_machine().my_patience();
            let left = patience.saturating_sub(STOPS_EARLIER);
            let served = self.heard.served.max(self.heard.was_needed);
            let served = served.filter(|_| !self.is_being_replaced());
            self.contact
                .lasts_until(served.map(|at| at.saturating_add(left)));
            self.contact.note_last(self.heard.in_contact);
            self.note_down(word, now);
        }
    }

    /// Everybody who looks at the cluster may know now which nodes are down, if this one leads the others, or if `word` is what
    /// the leader has said.
    fn note_down(&mut self, word: Option<&Word>, now: Monotonic) {
        let raft = &self.raft;
        let mut last = self.contact.down();
        last.nodes = match word {
            _ if raft.is_leader() => {
                let others = raft.members().all().filter(|&node| node != raft.id());
                let was_down = |node| last.is_recent(now) && last.nodes.contains(&node);
                self.heard.who_is_down(others.collect(), was_down, now)
            }
            Some(Word::Log { term, down, .. } | Word::Snapshot { term, down })
                if *term == raft.current_term() =>
            {
                down.clone()
            }
            _ => return,
        };
        last.members = Some(raft.members().all().collect());
        last.told = Some(now);
    }

    /// Whether the log has an entry that would give the place of this node to another one, and nobody knows
    /// here yet whether it is committed.
    fn is_being_replaced(&self) -> bool {
        let (log, next) = (self.raft.storage(), self.raft.commit_index() + 1);
        let is_it = |entry| self.raft.state_machine().replaces_me(entry);
        log.last_log_index() >= next && log.entries_from(next).iter().any(is_it)
    }

    /// The times that go with `msg` to the node `to`.
    pub(crate) fn times_for(&self, to: NodeId, msg: &RaftMsg, now: Monotonic) -> Times {
        let heard = &self.heard;
        let known = if let RaftMsg::AppendEntries {
            prev_log_index,
            entries,
            ..
        } = msg
        {
            // The receiver takes this for the moment as of which it knows everything.
            let last = heard.in_time.get(&to);
            let is_all =
                prev_log_index + entries.len() as u64 == self.raft.storage().last_log_index();
            let in_contact = heard.in_contact.filter(|_| is_all);
            let silence = in_contact.map(|at| now.saturating_duration_since(at));
            last.zip(silence)
                .map(|(last, silence)| last.wrapping_sub(nanos(silence)))
        } else {
            heard.sent.get(&to).copied()
        };
        let is_vote = matches!(
            msg,
            RaftMsg::RequestVoteResp {
                vote_granted: true,
                ..
            }
        );
        let led = heard.led.filter(|_| is_vote);
        Times {
            sent: heard.to_stamp(now),
            is_well: heard.well_since.is_some(),
            known,
            unled: led.map(|led| now.saturating_duration_since(led)),
        }
    }

    /// The members of the cluster that have not said for a while that they are well, and this node: of itself, it says that
    /// with every message ([`Times::is_well`]). This goes with `msg` if it is the log of the leader, or the answer to that,
    /// and its receiver learns from `times` as of when it is so.
    pub(crate) fn silent_with(
        &self,
        msg: &RaftMsg,
        times: &Times,
        now: Monotonic,
    ) -> Option<Silent> {
        let not_named = match msg {
            RaftMsg::AppendEntries { .. } => NOT_LONG_AGO,
            RaftMsg::AppendEntriesResp { .. } => HEARS_NOBODY,
            _ => return None,
        };
        times.known?;
        let (raft, well) = (&self.raft, self.contact.well());
        let silent = raft.members().all().filter_map(|node| {
            let since = |&at| now.saturating_duration_since(at);
            let silence = well.last.get(&node).map_or(Duration::MAX, since);
            (silence > not_named).then_some((node, silence))
        });
        Some(silent.collect())
    }

    /// The members of the cluster that are down. This goes with `msg` if it is the log of the leader, or a part of its
    /// snapshot.
    pub(crate) fn down_with(&self, msg: &RaftMsg) -> BTreeSet<NodeId> {
        match msg {
            RaftMsg::AppendEntries { .. } | RaftMsg::InstallSnapshot { .. } => {
                self.contact.down().nodes.clone()
            }
            _ => BTreeSet::new(),
        }
    }

    /// Whether this is a replica that wants to take the place of its primary on its own, although it is too
    /// early for that. This is for the leader to say.
    pub(crate) fn is_too_early(&self, payload: &EntryPayload, now: Monotonic) -> Option<Duration> {
        let EntryPayload::Config(ConfigCmd::FailOver {
            from,
            on_its_own: Some(claim),
            ..
        }) = payload
        else {
            return None;
        };
        if !self.is_watched {
            return None;
        }
        let raft = &self.raft;
        if !raft.knows_what_is_committed() {
            // What the leaders before this one have decided may not be applied here yet.
            return Some(SOON);
        }
        let patience = raft.state_machine().patience_of(from);
        let patience = patience.saturating_add(claim.extra_time());
        let primary = node_id_from_announce(from);
        self.heard.too_early(primary, patience, now)
    }
}

#[cfg(test)]
#[path = "contact_tests.rs"]
mod tests;

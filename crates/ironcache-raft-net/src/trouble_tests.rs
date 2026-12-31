// SPDX-License-Identifier: MIT OR Apache-2.0
//! Made-up clusters in which everything goes wrong that can. Messages are lost, come twice, or come so late that they are
//! from another time. Nodes are cut off for a while, or stand still, or go down, also in the middle of something, and start
//! again, and then their configurations may name other nodes than before. Or they have lost their disks. Whoever has nothing
//! in its log asks the others first. Meanwhile the leader goes on deciding things, also who belongs to the cluster, and that
//! may not be itself. Before all that, somebody may have made a mistake in one of the configurations with which the cluster
//! is to begin.
//!
//! All nodes have to agree on what was decided, and once nothing goes wrong any more, everybody has to get on.
//!
//! There can also be two clusters whose nodes have the same names, and all that the nodes of one of them say gets to those
//! of the other one as well. And all nodes but one can lose their disks.

use core::time::Duration;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::rc::Rc;

use ironcache_env::{Monotonic, Rng, SplitMix64};
use ironcache_raft::{
    ConfigCmd, ELECTION_TIMEOUT, Effects, EntryPayload, HEARTBEAT, LogEnd, LogEntry, MemStorage,
    Members, MembershipChange, NodeId, RaftConfig, RaftNode, RaftStorage, SnapshotMeta,
    StateMachine, TimerOp,
};

use crate::codec::{decode_raft_msg, encode_raft_msg};
use crate::envelope::{cluster_of, is_answer};
use crate::roll_call::{IfNew, RollCall};
use crate::{Envelope, MEMBERSHIP_TICK_INTERVAL, Who};

/// So many clusters are made up.
const CLUSTERS: u64 = 200;

/// So many pairs of clusters.
const PAIRS: u64 = 60;

/// And so many clusters of which only one node is left.
const LOST: u64 = 60;

/// The nodes are 1 to 6. The first ones are the voters at the beginning. The others join later, if they are asked to.
const NODES: u64 = 6;

/// What the nodes are to have in a new cluster ([`IfNew::Begin`]). Everything else is a mistake.
const RIGHT: u64 = 100;

/// A snapshot is a number, so many times. So one can see whether all its pieces are from the same one.
const COPIES: usize = 50;

/// The entries that somebody has applied: their terms, and the state after each of them, by whoever was the first.
type All = Rc<RefCell<BTreeMap<u64, (u64, u64)>>>;

/// The state of a node is one number for everything that it has applied.
#[derive(Default)]
struct Applied {
    state: u64,
    all: All,
}

impl StateMachine for Applied {
    fn apply(&mut self, entry: &LogEntry) {
        // Who the members are is written down once, before anything else.
        let is_list = matches!(entry.payload, EntryPayload::Members(_));
        assert_eq!(is_list, entry.index == 1, "{entry:?}");

        let mut hasher = DefaultHasher::new();
        (self.state, format!("{entry:?}")).hash(&mut hasher);
        self.state = hasher.finish();
        let mut all = self.all.borrow_mut();
        let own = (entry.term, self.state);
        let first = all.entry(entry.index).or_insert(own);
        assert_eq!(
            *first, own,
            "somebody has applied something else than {entry:?}"
        );
    }

    fn snapshot(&self) -> Vec<u8> {
        self.state.to_le_bytes().repeat(COPIES)
    }

    fn restore(&mut self, data: &[u8]) {
        let state = *data.first_chunk().unwrap();
        self.state = u64::from_le_bytes(state);
        assert_eq!(data, self.snapshot(), "a mixture of snapshots");
    }
}

/// The disk of a node. The node can go down right after something was written to it.
#[derive(Default)]
struct Disk {
    has: MemStorage,
    /// After so many writes it goes down. 0: it does not.
    writes: Cell<u64>,
}

struct WentDown;

impl Disk {
    fn write(&mut self, write: impl FnOnce(&mut MemStorage)) {
        write(&mut self.has);
        let writes = self.writes.get();
        self.writes.set(writes.saturating_sub(1));
        if writes == 1 {
            resume_unwind(Box::new(WentDown));
        }
    }
}

impl RaftStorage for Disk {
    fn current_term(&self) -> u64 {
        self.has.current_term()
    }
    fn set_current_term(&mut self, term: u64) {
        self.write(|disk| disk.set_current_term(term));
    }
    fn voted_for(&self) -> Option<NodeId> {
        self.has.voted_for()
    }
    fn set_voted_for(&mut self, vote: Option<NodeId>) {
        self.write(|disk| disk.set_voted_for(vote));
    }
    fn last_log_index(&self) -> u64 {
        self.has.last_log_index()
    }
    fn last_log_term(&self) -> u64 {
        self.has.last_log_term()
    }
    fn append(&mut self, entry: LogEntry) {
        self.write(|disk| disk.append(entry));
    }
    fn term_at(&self, index: u64) -> u64 {
        self.has.term_at(index)
    }
    fn entries_from(&self, index: u64) -> Vec<LogEntry> {
        self.has.entries_from(index)
    }
    fn truncate_from(&mut self, index: u64) {
        self.write(|disk| disk.truncate_from(index));
    }
    fn append_entries(&mut self, entries: &[LogEntry]) {
        self.write(|disk| disk.append_entries(entries));
    }
    fn entry_at(&self, index: u64) -> Option<LogEntry> {
        self.has.entry_at(index)
    }
    fn save_snapshot(&mut self, meta: SnapshotMeta, members: &Members, data: &[u8]) {
        self.write(|disk| disk.save_snapshot(meta, members, data));
    }
    fn load_snapshot(&self) -> Option<(SnapshotMeta, &[u8])> {
        self.has.load_snapshot()
    }
    fn snapshot_members(&self) -> Option<Members> {
        self.has.snapshot_members()
    }
    fn cluster(&self) -> Option<u64> {
        self.has.cluster()
    }
    fn set_cluster(&mut self, cluster: u64) {
        self.write(|disk| disk.set_cluster(cluster));
    }
    fn is_partial(&self) -> bool {
        self.has.is_partial()
    }
    fn set_partial(&mut self, is_partial: bool) {
        self.write(|disk| disk.set_partial(is_partial));
    }
    fn compact_to(&mut self, index: u64) {
        self.write(|disk| disk.compact_to(index));
    }
    fn log_start_index(&self) -> u64 {
        self.has.log_start_index()
    }
}

type Node = RaftNode<Disk, Applied>;

#[derive(Clone)]
struct Message {
    from: NodeId,
    to: NodeId,
    bytes: Vec<u8>,
    /// Which cluster it is about ([`Envelope::cluster`]).
    cluster: Option<u64>,
}

/// A node that may have forgotten something wants to know how far another one has got.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Question {
    from: NodeId,
    /// If `from` was started again since then, nobody waits for the answer.
    life: u64,
    to: NodeId,
    asked_at: Duration,
}

enum What {
    Arrives(Message),
    /// This one is from a node of the other cluster.
    GoesAstray(Message),
    /// A timer that was set the `nth` time. If it was set again since then, nothing happens.
    GoesOff {
        node: NodeId,
        timer: u64,
        nth: u64,
    },
    /// It is time to look whether this node, if it still is in this life, has to ask the others.
    Tick(NodeId, u64),
    Asks(Question),
    /// What it hears, or that it has waited for too long.
    Answers(Question, Option<Vec<u8>>),
    Work,
    Trouble,
}

impl What {
    /// The node that this happens to.
    fn node(&self) -> Option<NodeId> {
        match self {
            What::Arrives(Message { to: node, .. })
            | What::GoesAstray(Message { to: node, .. })
            | What::GoesOff { node, .. }
            | What::Tick(node, _)
            | What::Asks(Question { to: node, .. })
            | What::Answers(Question { from: node, .. }, _) => Some(*node),
            What::Work | What::Trouble => None,
        }
    }
}

struct Made {
    random: SplitMix64,
    config: RaftConfig,
    /// So many nodes begin the cluster, as long as they have nothing on their disks. 0: there is one already.
    first: u64,
    /// Nobody makes it smaller than that.
    least: u64,
    /// Whether these always are the members.
    is_fixed: bool,
    /// One of so many messages is lost. 0: none.
    lost: u64,
    now: Duration,
    /// What happens when. The number is another one each time.
    agenda: BTreeMap<(Duration, u64), What>,
    count: u64,
    nodes: BTreeMap<NodeId, Node>,
    timers: BTreeMap<(NodeId, u64), u64>,
    /// How often each node was started.
    lives: BTreeMap<NodeId, u64>,
    /// These nodes have lost their disks, and still lack something that somebody knew then: the log goes on until here.
    blank: BTreeMap<NodeId, LogEnd>,
    /// What the nodes that may have forgotten something know about the others.
    calls: BTreeMap<NodeId, RollCall>,
    /// What the nodes have in the cluster that this one has begun, or would begin.
    plans: BTreeMap<NodeId, u64>,
    /// So many times somebody still writes something wrong about that into a configuration.
    slips: u64,
    /// What they are waiting for.
    questions: BTreeSet<Question>,
    /// So many disks were lost.
    wiped: u64,
    /// How often one of these nodes took part because nobody led the others.
    helped: u64,
    /// Until when these nodes are cut off from the others.
    away: BTreeMap<NodeId, Duration>,
    /// Until when these nodes stand still. What happens to them meanwhile, they notice then.
    still: BTreeMap<NodeId, Duration>,
    all: All,
    /// Which cluster the message is about that a node takes in right now.
    asked: Option<u64>,
    /// What the nodes of the other cluster still have to get, if there is one.
    astray: Option<Vec<Message>>,
    /// So many messages from there nobody has taken.
    refused: u64,
    /// Whether anything goes wrong.
    has_trouble: bool,
    is_at_work: bool,
}

impl Made {
    fn new(seed: u64) -> Self {
        let mut random = SplitMix64::new(seed);
        let mut one_of = |values: [u64; 3]| values[random.gen_below(3) as usize];
        // As in most simulations, or as in a server (`raft_boot.rs`).
        let is_quick = one_of([0, 0, 1]) == 0;
        let (heartbeat, patience) = if is_quick { (50, 150) } else { (100, 1000) };
        let config = RaftConfig {
            heartbeat_interval: Duration::from_millis(heartbeat),
            election_timeout_base: Duration::from_millis(patience),
            election_timeout_jitter: Duration::from_millis(patience),
            snapshot_threshold: one_of([0, 3, 25]),
            snapshot_chunk_bytes: one_of([16, 100, 4096]) as usize,
            ..RaftConfig::default()
        };
        let lost = one_of([0, 8, 50]);
        let first = 1 + random.gen_below(5);
        let mut made = Made {
            lost,
            first,
            least: 1 + random.gen_below(first.min(3)),
            is_fixed: random.gen_below(3) == 0,
            config,
            now: Duration::ZERO,
            agenda: BTreeMap::new(),
            count: 0,
            nodes: BTreeMap::new(),
            timers: BTreeMap::new(),
            lives: BTreeMap::new(),
            blank: BTreeMap::new(),
            calls: BTreeMap::new(),
            plans: BTreeMap::new(),
            slips: random.gen_below(4),
            questions: BTreeSet::new(),
            wiped: 0,
            helped: 0,
            away: BTreeMap::new(),
            still: BTreeMap::new(),
            all: Rc::default(),
            asked: None,
            astray: None,
            refused: 0,
            has_trouble: true,
            is_at_work: true,
            random,
        };
        for node in 1..=NODES {
            made.start(NodeId(node), MemStorage::new());
        }
        made.later(Duration::from_secs(1), What::Work);
        made.later(Duration::from_secs(2), What::Trouble);
        made
    }

    fn one_in(&mut self, many: u64) -> bool {
        self.random.gen_below(many) == 0
    }

    fn at_most(&mut self, millis: u64) -> Duration {
        Duration::from_millis(1 + self.random.gen_below(millis))
    }

    fn pick(&mut self) -> NodeId {
        NodeId(1 + self.random.gen_below(NODES))
    }

    fn later(&mut self, after: Duration, what: What) {
        self.count += 1;
        self.agenda.insert((self.now + after, self.count), what);
    }

    /// The nodes that the configuration of this one names, and whether it may begin a cluster with them, if there is nothing in
    /// its log.
    fn configuration(&mut self, id: NodeId, has: &MemStorage) -> (BTreeSet<NodeId>, bool) {
        let all = (1..=NODES).map(NodeId);
        let some = all.filter(|_| self.random.gen_below(2) == 0).collect();
        if has.last_log_index() != 0 {
            return (some, false);
        }
        let first: BTreeSet<_> = (1..=self.first).map(NodeId).collect();
        let is_first = !self.has_begun() || !self.blank.contains_key(&id) || self.is_fixed;
        if is_first && first.contains(&id) {
            return (first, true);
        }
        // Who knows what somebody has written into it since then.
        let nodes = match self.random.gen_below(3) {
            0 => first,
            1 if self.has_begun() => self.nodes[&self.newest()].voters().clone(),
            _ => some,
        };
        let is_known =
            self.has_begun() && nodes.contains(&id) && self.names_somebody(&nodes, [id, id]);
        (nodes, is_known && self.one_in(2))
    }

    /// All that a node still has from before is what is on its disk.
    fn start(&mut self, id: NodeId, has: MemStorage) {
        let writes = Cell::default();
        let (configuration, may_begin) = self.configuration(id, &has);
        // As in a server (`raft_boot.rs`).
        let is_lone = may_begin && configuration.len() == 1;
        let voters = if has.last_log_index() == 0 && !is_lone {
            BTreeSet::new()
        } else {
            configuration.clone()
        };
        let storage = Disk { has, writes };
        let applied = Applied {
            all: Rc::clone(&self.all),
            ..Applied::default()
        };
        let node = RaftNode::with_state_machine(id, voters, storage, self.config, applied);
        self.calls.remove(&id);
        self.plans.remove(&id);
        if !node.is_whole() {
            let if_new = if may_begin {
                let is_wrong = self.slips > 0 && self.one_in(3);
                self.slips -= u64::from(is_wrong);
                let plan = if is_wrong { self.slips } else { RIGHT };
                self.plans.insert(id, plan);
                IfNew::Begin(plan)
            } else {
                IfNew::Wait
            };
            let call = RollCall::new(&node, configuration, if_new);
            self.calls.insert(id, call);
        }
        self.nodes.insert(id, node);
        self.still.remove(&id);
        for timer in [ELECTION_TIMEOUT, HEARTBEAT] {
            *self.timers.entry((id, timer)).or_default() += 1;
        }
        let life = self.lives.entry(id).or_default();
        *life += 1;
        let life = *life;
        self.step(id, |node, now, random, out| node.start(now, random, out));
        self.later(Duration::ZERO, What::Tick(id, life));
    }

    /// The process of this node ends, and there is another one with the same disk.
    fn starts_again(&mut self, id: NodeId) {
        let has = self.nodes[&id].storage().has.clone();
        self.start(id, has);
    }

    /// Whether there is anything in the log of a node.
    fn has_begun(&self) -> bool {
        let mut ends = self.nodes.values().map(|node| node.reached().log);
        ends.any(|end| end != LogEnd::default())
    }

    /// Whether this node has on its disk what it has ever confirmed, and knows that. If there is a cluster already, it has to
    /// have something.
    fn is_whole(&self, id: NodeId) -> bool {
        let node = &self.nodes[&id];
        let has_all = node.is_whole() && node.reached().log != LogEnd::default();
        !self.blank.contains_key(&id) && (has_all || !self.has_begun())
    }

    /// Whether one of these nodes is whole, apart from two of them. If not, a node whose configuration names them, but has
    /// nothing in its log, would begin another cluster with them.
    fn names_somebody(&self, nodes: &BTreeSet<NodeId>, besides: [NodeId; 2]) -> bool {
        let mut others = nodes.iter().filter(|node| !besides.contains(node));
        others.any(|node| self.is_whole(*node))
    }

    /// Whether most of these nodes are whole, also without the one that is `gone`.
    fn has_majority(&self, voters: &BTreeSet<NodeId>, gone: Option<NodeId>) -> bool {
        let whole = |node: &&NodeId| Some(**node) != gone && self.is_whole(**node);
        voters.is_empty() || voters.iter().filter(whole).count() > voters.len() / 2
    }

    /// Whether the others can do without the disk of this node. Nothing that was decided may be lost with it. And if they
    /// change who belongs to the cluster, there still has to be a majority of them with everything on their disks, whoever
    /// one asks.
    fn can_do_without(&self, id: NodeId) -> bool {
        let all = self.all.borrow();
        let has_everything = |node: &Node| {
            all.last_key_value().is_none_or(|(index, (term, _))| {
                let log = node.storage();
                log.term_at(*index) == *term || log.log_start_index() > *index
            })
        };
        let mut others = self.nodes.values().filter(|node| node.id() != id);
        let can_vote = |node: &Node| self.has_majority(node.voters(), Some(id));
        let mut calls = self.calls.iter().filter(|(node, _)| **node != id);
        let knows_somebody = |(node, call): (&NodeId, &RollCall)| {
            let nodes = call.begins_with();
            nodes.is_none_or(|nodes| self.names_somebody(nodes, [*node, id]))
        };
        others.any(|node| self.is_whole(node.id()) && has_everything(node))
            && (self.is_fixed || self.nodes.values().all(can_vote))
            && calls.all(knows_somebody)
    }

    fn loses_its_disk(&mut self, id: NodeId) {
        let others = self.nodes.values().filter(|node| node.id() != id);
        let has = others.map(|node| node.reached().log).max().unwrap();
        self.blank.insert(id, has);
        self.wiped += 1;
        self.start(id, MemStorage::new());
    }

    /// If this node may have forgotten something, it asks the others.
    fn asks(&mut self, from: NodeId) {
        if self.nodes[&from].is_whole() {
            self.calls.remove(&from);
        }
        let now = Monotonic::from_since_origin(self.now);
        let others = self.calls.get_mut(&from).map(|call| call.asks(now));
        let life = self.lives[&from];
        for to in others.into_iter().flatten() {
            let question = Question {
                from,
                life,
                to,
                asked_at: self.now,
            };
            self.questions.insert(question);
            let time = self.travel_time();
            self.later(time, What::Asks(question));
            self.later(Duration::from_secs(2), What::Answers(question, None));
        }
    }

    /// What this node says about itself.
    fn who(&self, node: NodeId) -> Vec<u8> {
        let id = format!("{:016x}{:024}", node.0, 0);
        let (raft, call) = (&self.nodes[&node], self.calls.get(&node));
        let plan = self.plans.get(&node).copied();
        Who::new(&id, self.lives[&node], raft, call, plan, |_| None).to_bytes()
    }

    /// Somebody has looked at these configurations.
    fn corrects(&mut self) {
        let wrong = self.plans.iter().filter(|(_, plan)| **plan != RIGHT);
        for node in wrong.map(|(node, _)| *node).collect::<Vec<_>>() {
            self.starts_again(node);
        }
    }

    /// Whoever leads a new cluster first may be any of those that have begun it.
    fn have_begun_the_same(&self) -> bool {
        let is_new = |node: &&Node| node.is_whole() && node.reached().log == LogEnd::default();
        let new = self.nodes.values().filter(is_new);
        let plans: BTreeSet<_> = new.filter_map(|node| self.plans.get(&node.id())).collect();
        plans.len() < 2
    }

    fn hears(&mut self, question: Question, answer: Option<Vec<u8>>) {
        let Question { from, life, to, .. } = question;
        if !self.questions.remove(&question) || self.lives[&from] != life {
            return;
        }
        let Some(mut call) = self.calls.remove(&from) else {
            return;
        };
        let answer = answer.map(|bytes| Who::from_bytes(&bytes).unwrap());
        let answer = answer.ok_or_else(|| "it does not answer".to_owned());
        let mut takes_part = None;
        self.step(from, |node, now, random, out| {
            takes_part = call.hears(node, (to, answer), now, random, out);
        });
        if self.lives[&from] != life {
            return;
        }
        self.calls.insert(from, call);
        self.helped += u64::from(takes_part.is_some() && !self.nodes[&from].is_whole());
        self.asks(from);
    }

    /// Something happens at a node.
    fn step(
        &mut self,
        id: NodeId,
        event: impl FnOnce(&mut Node, Monotonic, &mut SplitMix64, &mut Effects),
    ) {
        let (now, mut out) = (Monotonic::from_since_origin(self.now), Effects::new());
        let node = self.nodes.get_mut(&id).unwrap();
        let end = catch_unwind(AssertUnwindSafe(|| {
            event(node, now, &mut self.random, &mut out);
        }));
        if let Err(why) = end {
            if !why.is::<WentDown>() {
                resume_unwind(why);
            }
            // What it was about to do does not happen any more.
            return self.starts_again(id);
        }
        assert_eq!(node.contradicted_by(), None, "nobody forgets anything");
        let (has, is_whole) = (node.reached().log, node.is_whole());
        if self.blank.get(&id).is_some_and(|all| has >= *all) {
            self.blank.remove(&id);
        }
        // It has got back a part of its log. If it took that for everything after a restart, it could help somebody to lead the
        // others who lacks the rest.
        let is_partial = !is_whole && has != LogEnd::default();
        if is_partial && self.has_trouble && self.one_in(8) {
            for leader in self.leaders() {
                let until = self.now + self.at_most(5000);
                self.still.insert(leader, until);
            }
            return self.starts_again(id);
        }
        for op in out.timer_ops {
            let (timer, after) = match op {
                TimerOp::Set { token, after } => (token, Some(after)),
                TimerOp::Cancel { token } => (token, None),
            };
            let nth = self.timers.get_mut(&(id, timer)).unwrap();
            *nth += 1;
            let (node, nth) = (id, *nth);
            if let Some(after) = after {
                self.later(after, What::GoesOff { node, timer, nth });
            }
        }
        for (to, msg) in out.sends {
            let bytes = encode_raft_msg(&msg);
            assert_eq!(
                decode_raft_msg(&bytes).as_ref(),
                Some(&msg),
                "nobody would take it"
            );
            let cluster = cluster_of(&self.nodes[&id], &msg, self.asked);
            let from = id;
            self.send(&Message {
                from,
                to,
                bytes,
                cluster,
            });
        }
    }

    fn send(&mut self, message: &Message) {
        if let Some(astray) = &mut self.astray {
            astray.push(message.clone());
        }
        let mut copies = 1;
        if self.has_trouble {
            copies += u64::from(self.one_in(40));
            copies *= u64::from(self.lost == 0 || !self.one_in(self.lost));
        }
        for _ in 0..copies {
            let time = self.travel_time();
            self.later(time, What::Arrives(message.clone()));
        }
    }

    fn travel_time(&mut self) -> Duration {
        let is_late = self.has_trouble && self.one_in(60);
        self.at_most(if is_late { 4000 } else { 25 })
    }

    /// Returns whether the node has taken it.
    fn arrives(&mut self, message: Message) -> bool {
        let Message {
            from,
            to,
            bytes,
            cluster,
        } = message;
        let msg = decode_raft_msg(&bytes).unwrap();
        let envelope = Envelope {
            cluster,
            ..Envelope::default()
        };
        if envelope.is_about_another(&self.nodes[&to], &msg) {
            return false;
        }
        if let Some(call) = self.calls.get_mut(&to) {
            let now = Monotonic::from_since_origin(self.now);
            if !call.listens_to(from, now) {
                self.asks(to);
                return false;
            }
        }
        self.asked = cluster;
        self.step(to, |node, now, random, out| {
            node.on_message(now, random, from, msg, out);
        });
        self.asked = None;
        true
    }

    /// Whether a node can tell that this is from another cluster. As long as it is not certain where it belongs, it may still
    /// follow any leader. But it knows what it has asked for.
    fn can_tell(&self, message: &Message) -> bool {
        let is_certain = self.nodes[&message.to].cluster().is_some();
        let msg = decode_raft_msg(&message.bytes).unwrap();
        is_certain || (is_answer(&msg) && message.cluster != Some(0))
    }

    fn is_away(&self, node: NodeId) -> bool {
        self.has_trouble && self.away.get(&node).is_some_and(|until| *until > self.now)
    }

    /// For how long this node still does nothing.
    fn stands_still_for(&self, node: NodeId) -> Duration {
        let until = self.still.get(&node).copied().unwrap_or_default();
        until.saturating_sub(self.now)
    }

    fn go_on_for(&mut self, time: Duration) {
        let end = self.now + time;
        while let Some(next) = self.agenda.first_entry().filter(|next| next.key().0 <= end) {
            let ((at, _), what) = next.remove_entry();
            self.now = at;
            let wait = what.node().map(|node| self.stands_still_for(node));
            if let Some(wait) = wait.filter(|wait| !wait.is_zero()) {
                self.later(wait, what);
                continue;
            }
            match what {
                What::Arrives(message) => {
                    if !self.is_away(message.from) && !self.is_away(message.to) {
                        self.arrives(message);
                    }
                }
                What::GoesAstray(message) => {
                    if self.can_tell(&message) && !self.arrives(message) {
                        self.refused += 1;
                    }
                }
                What::GoesOff { node, timer, nth } => {
                    if self.timers[&(node, timer)] == nth {
                        self.step(node, |node, now, random, out| {
                            node.on_timer(now, random, timer, out);
                        });
                    }
                }
                What::Tick(node, life) => {
                    if self.lives[&node] == life {
                        self.asks(node);
                        self.later(MEMBERSHIP_TICK_INTERVAL, What::Tick(node, life));
                    }
                }
                What::Asks(question) => {
                    if !self.is_away(question.from) && !self.is_away(question.to) {
                        let who = self.who(question.to);
                        let time = self.travel_time();
                        self.later(time, What::Answers(question, Some(who)));
                    }
                }
                What::Answers(question, answer) => {
                    let is_lost = self.is_away(question.from) || self.is_away(question.to);
                    if answer.is_none() || !is_lost {
                        self.hears(question, answer);
                    }
                }
                What::Work if self.is_at_work => {
                    for leader in self.leaders() {
                        if self.stands_still_for(leader).is_zero() {
                            self.work(leader);
                        }
                    }
                    let pause = self.at_most(400);
                    self.later(pause, What::Work);
                }
                What::Trouble if self.has_trouble => {
                    self.trouble();
                    let pause = self.at_most(2500);
                    self.later(pause, What::Trouble);
                }
                What::Work | What::Trouble => {}
            }
            assert!(self.have_begun_the_same(), "{:?}", self.plans);
        }
        self.now = end;
    }

    /// Whoever leads the cluster, or still believes that.
    fn leaders(&self) -> Vec<NodeId> {
        let leaders = self.nodes.values().filter(|node| node.is_leader());
        leaders.map(RaftNode::id).collect()
    }

    /// This leader wants something to be decided.
    fn work(&mut self, leader: NodeId) {
        for _ in 0..=self.random.gen_below(2) {
            let payload = EntryPayload::Config(ConfigCmd::SetConfigEpoch(self.count));
            self.step(leader, |node, now, random, out| {
                node.propose(payload, now, random, out);
            });
        }
        let (other, is_time) = (self.pick(), self.one_in(4));
        let node = &self.nodes[&leader];
        let mut voters = node.voters().clone();
        let change = if node.learners().contains(&other) {
            voters.insert(other);
            let is_ready = node.learner_caught_up(other);
            is_ready.then_some(MembershipChange::PromoteLearner(other))
        } else if voters.remove(&other) {
            let is_spare = voters.len() as u64 >= self.least;
            is_spare.then_some(MembershipChange::RemoveVoter(other))
        } else {
            Some(MembershipChange::AddLearner(other))
        };
        // Otherwise it could stop the whole cluster. (`proposals.rs` looks at who is there. It can't know about their disks.)
        let is_time = is_time && !self.is_fixed && self.has_majority(&voters, None);
        if let Some(change) = change.filter(|_| is_time) {
            self.step(leader, |node, now, random, out| {
                node.propose_membership_change(change, now, random, out);
            });
        }
    }

    /// Whoever leads the cluster knows how much was decided, and who its members are.
    fn as_of_now(&self) -> (u64, BTreeSet<NodeId>) {
        let leaders = self.leaders();
        let leader = leaders.first().map(|leader| &self.nodes[leader]);
        leader.map_or_else(Default::default, |leader| {
            (leader.last_applied(), leader.members().all().collect())
        })
    }

    /// Nothing has gone wrong for a while, but the cluster always has something to do. Whoever was a member some time ago, and
    /// still is one, has to know what was `decided` by then.
    fn has_brought_up_to_date(&self, (decided, members): &(u64, BTreeSet<NodeId>)) {
        let (_, now) = self.as_of_now();
        for member in members.intersection(&now) {
            let has = self.nodes[member].last_applied();
            assert!(has >= *decided, "{member:?} has {has} of {decided}");
        }
    }

    /// Nothing goes wrong any more, and there is nothing to do. Everybody has to know everything by now. Returns how much
    /// was decided.
    fn has_come_to_rest(&self) -> u64 {
        let leaders = self.leaders();
        assert_eq!(leaders.len(), 1, "who leads the cluster? {leaders:?}");
        let leader = &self.nodes[&leaders[0]];
        for member in leader.voters().iter().chain(leader.learners()) {
            let member = &self.nodes[member];
            let knows = |node: &Node| (node.last_applied(), node.members().clone());
            assert_eq!(knows(member), knows(leader), "{:?}", member.id());
        }
        leader.last_applied()
    }

    /// All nodes but one lose their disks, and the one that is left has all that was decided. It helps the others up again. But
    /// if they are gone for good, it has to go on alone, and lets in others later. Returns whether it has come to that.
    fn all_but_one_begin_again(&mut self) -> bool {
        // From now on nobody begins a cluster any more, so somebody has to have done that.
        while self.nodes[&self.newest()].storage().last_log_index() == 0 {
            self.go_on_for(Duration::from_secs(1));
        }
        (self.first, self.is_fixed) = (0, false);
        let last = self.newest();
        let are_gone = self.one_in(2);
        self.others_lose_everything(last);

        // One can only tell what will become of them if nothing goes wrong meanwhile, and no leader has to go.
        (self.has_trouble, self.is_at_work) = (false, false);
        let time = Duration::from_secs(20);
        if are_gone {
            let until = self.now + time;
            let others = (1..=NODES).map(NodeId).filter(|node| *node != last);
            self.still.extend(others.map(|node| (node, until)));
        }
        self.go_on_for(time);
        (self.has_trouble, self.is_at_work) = (true, true);
        for what in [What::Work, What::Trouble] {
            self.later(Duration::from_secs(1), what);
        }
        if !self.leaders().is_empty() {
            return false;
        }
        let voters = self.nodes[&last].voters();
        assert!(are_gone || !voters.contains(&last), "they only need votes");
        let cluster = self.nodes[&last].members().cluster;
        let has_begun = |node: &Node| node.members().cluster != cluster && node.is_whole();
        while !has_begun(&self.nodes[&last]) {
            // It may go down in the middle of it.
            let writes = self.random.gen_below(12);
            self.nodes[&last].storage().writes.set(writes);
            self.step(last, |node, now, random, out| {
                assert!(node.go_on_alone(now, random, out));
            });
        }
        self.others_lose_everything(last);
        true
    }

    /// The node that knows the most.
    fn newest(&self) -> NodeId {
        let has = |node: &Node| {
            let has = node.storage();
            (has.last_log_term(), has.last_log_index())
        };
        let newest = self.nodes.values().max_by_key(|node| has(node));
        newest.unwrap().id()
    }

    /// All processes but this one end, and so do their connections. Then they start again with nothing.
    fn others_lose_everything(&mut self, last: NodeId) {
        self.agenda
            .retain(|_, what| !matches!(what, What::Arrives(message) if message.to != last));
        for node in (1..=NODES).map(NodeId).filter(|node| *node != last) {
            self.start(node, MemStorage::new());
        }
    }

    fn trouble(&mut self) {
        if self.one_in(2) {
            self.corrects();
        }
        let node = self.pick();
        match self.random.gen_below(8) {
            0 => self.starts_again(node),
            1 => {
                let writes = 1 + self.random.gen_below(6);
                self.nodes[&node].storage().writes.set(writes);
            }
            2 => {
                let until = self.now + self.at_most(12_000);
                self.away.insert(node, until);
            }
            3 | 4 => {
                let leaders = self.leaders();
                let node = leaders
                    .first()
                    .copied()
                    .filter(|_| self.one_in(2))
                    .unwrap_or(node);
                let until = self.now + self.at_most(5000);
                self.still.insert(node, until);
            }
            5 => {
                if self.can_do_without(node) {
                    self.loses_its_disk(node);
                }
            }
            _ => {
                for leader in self.leaders() {
                    let until = self.now + self.at_most(6000);
                    self.away.insert(leader, until);
                }
            }
        }
    }
}

/// Time goes by for these clusters. What the nodes of one of them say gets to the others a moment later.
fn go_on(clusters: &mut [Made], seconds: u64) {
    let moment = Duration::from_millis(100);
    for _ in 0..seconds * 10 {
        for number in 0..clusters.len() {
            clusters[number].go_on_for(moment);
            let astray = clusters[number].astray.as_mut().map(core::mem::take);
            let others = clusters.iter_mut().enumerate();
            for (_, other) in others.filter(|(other, _)| *other != number) {
                for message in astray.iter().flatten() {
                    let time = other.at_most(100);
                    other.later(time, What::GoesAstray(message.clone()));
                }
            }
        }
    }
}

/// A lot goes wrong, and then nothing any more. Returns how much they have decided.
fn live_through(clusters: &mut [Made]) -> u64 {
    go_on(clusters, 40);
    for made in &mut *clusters {
        made.has_trouble = false;
        made.slips = 0;
        made.corrects();
    }
    go_on(clusters, 15);
    let before: Vec<_> = clusters.iter().map(Made::as_of_now).collect();
    go_on(clusters, 5);
    for (made, before) in clusters.iter().zip(&before) {
        made.has_brought_up_to_date(before);
    }
    for made in &mut *clusters {
        made.is_at_work = false;
    }
    // The last thing that was decided may have been that the leader goes.
    go_on(clusters, 10);
    clusters.iter().map(Made::has_come_to_rest).sum()
}

#[test]
fn everybody_agrees_and_gets_on_whatever_goes_wrong() {
    let (mut decided, mut wiped, mut helped) = (0, 0, 0);
    for seed in 0..CLUSTERS {
        println!("cluster {seed}");
        let mut clusters = [Made::new(seed)];
        decided += live_through(&mut clusters);
        wiped += clusters[0].wiped;
        helped += clusters[0].helped;
    }
    // Enough has happened.
    assert!(decided > 100 * CLUSTERS, "{decided}");
    assert!(wiped > CLUSTERS && helped > 20, "{wiped} {helped}");
}

/// Everybody has to agree with what was decided before that as well.
#[test]
fn a_cluster_begins_again_with_the_last_node_that_is_left() {
    let (mut decided, mut alone) = (0, 0);
    for seed in 0..LOST {
        println!("cluster {seed}");
        let mut clusters = [Made::new(seed)];
        go_on(&mut clusters, 5 + seed % 20);
        alone += u64::from(clusters[0].all_but_one_begin_again());
        decided += live_through(&mut clusters);
    }
    assert!(decided > 100 * LOST, "{decided}");
    assert!(alone > LOST / 3, "{alone}");
}

/// Somebody has begun a second one with nodes of the same names, and nobody can reach the right ones only.
#[test]
fn two_clusters_do_not_get_mixed() {
    let (mut decided, mut refused) = (0, 0);
    for seed in 0..PAIRS {
        println!("clusters {seed}");
        let begin = |seed| Made {
            astray: Some(vec![]),
            ..Made::new(seed)
        };
        let mut clusters = vec![begin(2 * seed)];
        go_on(&mut clusters, seed % 10);
        clusters.push(begin(2 * seed + 1));
        decided += live_through(&mut clusters);
        refused += clusters.iter().map(|made| made.refused).sum::<u64>();
    }
    assert!(decided > 200 * PAIRS, "{decided}");
    assert!(refused > 1000 * PAIRS, "{refused}");
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Made-up clusters, in which nobody may go on after its place is gone. Time, network and shards are made up,
//! the rest is what a server has, too.
//!
//! All that matters is one slot. At first node 0 has it, and the others are its replicas. They want to take its
//! place all the time, so it is up to the leader to say no. After everything that happens, whoever serves the
//! slot has to be the one that has it by the newest decision that anybody knows of. And nobody may think that another
//! node was well at a time when it was not any more.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ironcache_cluster::SlotMap;
use ironcache_env::{Rng, SplitMix64};
use ironcache_raft::{
    Claim, ELECTION_TIMEOUT, FoundingNode, MemStorage, Members, MembershipChange, ProposeOutcome,
    RaftConfig, RaftNode, TimerOp,
};
use ironcache_runtime::TokioRuntime;
use tokio::sync::oneshot;

use super::*;
use crate::{ConfigSm, Envelope, Event};

const SLOT: u16 = 0;

const SECOND: Duration = Duration::from_secs(1);

/// So often a node looks whether there is something to do.
const LOOK: Duration = Duration::from_millis(100);

/// Nothing that has to happen takes longer.
const LIMIT: Duration = Duration::from_secs(60);

fn name(node: usize) -> String {
    (node + 1).to_string().repeat(40)
}

fn number(name: &str) -> usize {
    name[..1].parse::<usize>().unwrap() - 1
}

fn id(node: usize) -> NodeId {
    node_id_from_announce(&name(node))
}

fn port(node: usize) -> u16 {
    7000 + node as u16
}

struct Node {
    raft: RaftClusterBusNode<TokioRuntime, MemStorage, ConfigSm>,
    /// The map that its shards look at.
    map: Arc<SlotMap>,
    /// The number of this run of it, and since when its clock goes.
    run: u64,
    since: Duration,
    /// Which timer goes off when.
    timers: BTreeMap<u64, Duration>,
    is_at_work: Arc<AtomicBool>,
    /// What has arrived since it stands still, if it does.
    waiting: Option<Vec<Event>>,
    /// Of which other node it has a complete copy.
    copy_of: Option<usize>,
}

impl Node {
    /// The first `voters` nodes are voters.
    fn new(
        me: usize,
        voters: usize,
        run: u64,
        storage: MemStorage,
        since: Duration,
        random: &mut SplitMix64,
    ) -> Self {
        let empty = || Arc::new(SlotMap::empty_self(&name(me), "node", port(me)));
        let map = empty();
        let config = RaftConfig {
            heartbeat_interval: Duration::from_millis(100),
            election_timeout_base: SECOND,
            election_timeout_jitter: SECOND,
            ..RaftConfig::default()
        };
        let sm = ConfigSm::held_back(Arc::clone(&map), empty(), run);
        let voters = (0..voters).map(id).collect();
        let raft = RaftNode::with_state_machine(id(me), voters, storage, config, sm);
        // As far as they need to know where the others are, the log says it.
        let env = SystemEnv::with_seed(random.next_u64());
        let (rt, peers) = (TokioRuntime::new(), BTreeMap::new());
        let (mut raft, _) = RaftClusterBusNode::new(raft, env, rt, peers);
        let is_at_work = Arc::new(AtomicBool::new(true));
        let shards = Arc::clone(&is_at_work);
        raft.watch_contact(Box::new(move || shards.load(Ordering::Relaxed)));
        Node {
            raft,
            map,
            run,
            since,
            timers: BTreeMap::new(),
            is_at_work,
            waiting: None,
            copy_of: None,
        }
    }

    /// The map with everything that is applied. Nobody else looks at it as long as the node has not caught up.
    fn applied(&self) -> &SlotMap {
        self.raft.raft.state_machine().map()
    }
}

/// What is wrong with a connection.
enum Fault {
    /// What is sent there is lost.
    Loses,
    /// It waits until the connection works again.
    Holds(Vec<Event>),
    /// It arrives much later, or never, and something newer may be there before it.
    IsSlow,
}

struct Made {
    now: Duration,
    next_look: Duration,
    nodes: Vec<Node>,
    /// So many of them are voters from the start.
    voters: usize,
    /// Whether the others may join.
    may_join: bool,
    /// Whether anybody is a replica.
    has_replicas: bool,
    /// Whether the messages say what time it is. Those of version 0.1.0 do not.
    says_time: bool,
    /// The setting of each node, in seconds.
    patience: Vec<u64>,
    /// Whether it thinks that another replica has a newer copy.
    has_less: Vec<bool>,
    random: SplitMix64,
    /// What arrives when, and where. The number is another one for each message.
    on_their_way: BTreeMap<(Duration, u64), (usize, Event)>,
    sent: u64,
    /// The connections (from, to) that do not work as they should.
    broken: BTreeMap<(usize, usize), Fault>,
    /// Who has the slot by the newest decision that anybody has applied, and how many there were up to that
    /// one.
    owner: Option<usize>,
    decisions: u64,
    /// When each node was well for the last time, as it knows itself.
    was_well: Vec<Duration>,
    /// So often the slot has gone from one node to another one.
    failovers: u32,
    history: Vec<String>,
}

impl Made {
    /// `leader` will lead the cluster. `patience` is that of each node, in seconds.
    fn new(seed: u64, leader: usize, voters: usize, patience: &[u64]) -> Self {
        let now = Duration::from_secs(1000);
        let mut random = SplitMix64::new(seed);
        // The clock of each node has begun at another time.
        let nodes = (0..patience.len()).map(|node| {
            let since = SECOND * 200 * node as u32;
            Node::new(node, voters, 1, MemStorage::new(), since, &mut random)
        });
        let nodes = nodes.collect();
        let mut made = Made {
            now,
            next_look: now,
            nodes,
            voters,
            may_join: false,
            has_replicas: true,
            says_time: true,
            random,
            on_their_way: BTreeMap::new(),
            sent: 0,
            broken: BTreeMap::new(),
            owner: None,
            decisions: 0,
            was_well: vec![Duration::ZERO; patience.len()],
            failovers: 0,
            history: vec![format!("seed {seed}, patience {patience:?}")],
            patience: patience.to_vec(),
            has_less: vec![false; patience.len()],
        };
        for node in 0..made.nodes.len() {
            made.start(node);
        }
        // The others wait for at least a second.
        let timers = &mut made.nodes[leader].timers;
        timers.insert(ELECTION_TIMEOUT, now + SECOND / 2);
        made
    }

    fn start(&mut self, node: usize) {
        let now = self.time_of(node);
        let effects = self.nodes[node].raft.start(now);
        self.pass_on(node, effects);
    }

    /// What its own clock tells a node.
    fn time_of(&self, node: usize) -> Monotonic {
        let since = self.nodes[node].since;
        Monotonic::from_since_origin(self.now.saturating_sub(since))
    }

    fn leads(&self, node: usize) -> bool {
        self.nodes[node].raft.raft.is_leader()
    }

    /// Whether the shards of a node would take a write. They ask the same questions in a server.
    fn serves(&self, node: usize) -> bool {
        let now = nanos(self.time_of(node).since_origin());
        let Node { raft, map, .. } = &self.nodes[node];
        let is_over = now >= raft.contact.until.load(Ordering::Acquire);
        let is_cut_off = is_over && (map.is_replica() || map.is_copied());
        map.owns(SLOT) && !is_cut_off
    }

    /// Whether somebody serves the slot, and all others are complete replicas.
    fn is_well(&self) -> bool {
        let has_joined = |&node: &usize| self.may_join || node < self.voters;
        let is_replica = |node: usize| self.nodes[node].copy_of == self.owner;
        self.owner.is_some_and(|owner| self.serves(owner))
            && (0..self.nodes.len())
                .filter(has_joined)
                .all(|node| Some(node) == self.owner || is_replica(node))
    }

    /// Whether every node knows that all others are well.
    fn all_know_it(&self) -> bool {
        let nodes = 0..self.nodes.len();
        nodes.clone().all(|node| {
            let knows = |other| {
                let since = self.is_silent_since(node, other);
                since.is_some_and(|since| since + SECOND * 3 >= self.now)
            };
            nodes.clone().all(|other| other == node || knows(other))
        })
    }

    fn note(&mut self, what: &str) {
        let line = format!("{:9.3} s: {what}", self.now.as_secs_f64());
        self.history.push(line);
    }

    fn fail(&self, why: &str) -> ! {
        let history = self.history.join("\n");
        panic!("{history}\n{:9.3} s: {why}", self.now.as_secs_f64());
    }

    /// When `other` was well for the last time, as far as `node` knows.
    fn was_well(&self, node: usize, other: usize) -> Option<Duration> {
        let Node { raft, since, .. } = &self.nodes[node];
        let at = raft.contact.well().last.get(&id(other)).copied()?;
        Some(*since + at.since_origin())
    }

    /// Since when `other` has not been well any more, if `node` can say that now.
    fn is_silent_since(&self, node: usize, other: usize) -> Option<Duration> {
        let well = self.nodes[node].raft.contact.well();
        let silence = well.silence_of(id(other), self.time_of(node))?;
        Some(self.now.saturating_sub(silence))
    }

    /// What `node` says about `other` now.
    fn presence(&self, node: usize, other: usize) -> Presence {
        let contact = &self.nodes[node].raft.contact;
        contact.presence_at(&[id(other)], self.time_of(node))
    }

    /// Whether all of these `nodes` say `expected` about `other`.
    fn all_say(&self, nodes: &[usize], other: usize, expected: Presence) -> bool {
        let others = nodes.iter().filter(|&&node| node != other);
        others
            .copied()
            .all(|node| self.presence(node, other) == expected)
    }

    /// Go on for this `time`. None of these `nodes` may ever say that another one of them is down.
    fn nobody_is_down_for(&mut self, time: Duration, nodes: &[usize]) {
        let end = self.now + time;
        while self.now < end {
            self.step();
            for &node in nodes {
                let others = nodes.iter().copied().filter(|&other| other != node);
                for other in others {
                    if self.presence(node, other) == Presence::Down {
                        self.fail(&format!("node {node} says that node {other} is down"));
                    }
                }
            }
        }
    }

    /// Nobody may serve the slot but the one that has it, and nobody may know more of another node than that one does.
    fn check(&mut self) {
        for node in 0..self.nodes.len() {
            let applied = self.nodes[node].applied();
            let decisions = applied.current_epoch();
            if decisions > self.decisions {
                let owner = applied.owner_id(SLOT).map(|owner| number(&owner));
                self.decisions = decisions;
                if owner != self.owner {
                    self.failovers += u32::from(self.owner.is_some());
                    self.owner = owner;
                    self.note(&format!("node {node} knows that {owner:?} has the slot"));
                }
            }
        }
        for node in 0..self.nodes.len() {
            if self.owner != Some(node) && self.serves(node) {
                self.fail(&format!("node {node} still serves the slot"));
            }
            let Node { raft, since, .. } = &self.nodes[node];
            if let Some(at) = raft.heard.well.get(&id(node)) {
                let last = self.was_well[node].max(*since + at.since_origin());
                self.was_well[node] = last;
            }
        }
        for node in 0..self.nodes.len() {
            for (other, &last) in self.was_well.iter().enumerate() {
                let known = self.was_well(node, other);
                if other != node && known > Some(last) {
                    self.fail(&format!(
                        "node {node} takes node {other} for well at {known:?}, but that was only so until {last:?}"
                    ));
                }
            }
        }
    }

    /// The next thing happens.
    fn step(&mut self) {
        let awake = (self.nodes.iter().enumerate()).filter(|(_, node)| node.waiting.is_none());
        let timer = awake
            .flat_map(|(node, it)| it.timers.iter().map(move |(&token, &at)| (at, node, token)))
            .min();
        let timer_at = timer.map_or(Duration::MAX, |(at, _, _)| at);
        let arrives_at = (self.on_their_way.keys().next()).map_or(Duration::MAX, |&(at, _)| at);
        let next = arrives_at.min(timer_at).min(self.next_look);
        self.now = self.now.max(next);
        if next == arrives_at {
            let (_, (to, event)) = self.on_their_way.pop_first().unwrap();
            match &mut self.nodes[to].waiting {
                Some(waiting) => waiting.push(event),
                None => self.give(to, event),
            }
        } else if let Some((_, node, token)) = timer.filter(|_| next == timer_at) {
            self.fire(node, token);
        } else {
            self.next_look = self.now + LOOK;
            self.look();
        }
        self.check();
    }

    fn go_on_for(&mut self, time: Duration) {
        let end = self.now + time;
        while self.now < end {
            self.step();
        }
    }

    /// Go on until it is so. Returns how long that has taken.
    fn until(&mut self, what: &str, is_so: impl Fn(&Made) -> bool) -> Duration {
        let begin = self.now;
        while !is_so(self) {
            self.step();
            if self.now > begin + LIMIT {
                self.fail(&format!("in vain: {what}"));
            }
        }
        self.now.saturating_sub(begin)
    }

    /// Something happens at a node that is awake.
    fn give(&mut self, node: usize, event: Event) {
        let before = (self.leads(node), self.serves(node));
        let now = self.time_of(node);
        if let Some(effects) = self.nodes[node].raft.take(event, now) {
            self.pass_on(node, effects);
        }
        let (leads, serves) = (self.leads(node), self.serves(node));
        if before != (leads, serves) {
            self.note(&format!("node {node}: leads {leads}, serves {serves}"));
        }
        self.check();
    }

    fn fire(&mut self, node: usize, token: u64) {
        if self.nodes[node].timers.remove(&token).is_some() {
            let generation = 0;
            self.give(node, Event::Timer { token, generation });
        }
    }

    fn pass_on(&mut self, node: usize, effects: Effects) {
        for op in effects.timer_ops {
            match op {
                TimerOp::Set { token, mut after } => {
                    if token == ELECTION_TIMEOUT {
                        // The same every time that the test runs.
                        after = Duration::from_millis(1000 + self.random.gen_below(1000));
                    }
                    self.nodes[node].timers.insert(token, self.now + after);
                }
                TimerOp::Cancel { token } => {
                    self.nodes[node].timers.remove(&token);
                }
            }
        }
        let now = self.time_of(node);
        for (to, msg) in effects.sends {
            let envelope = self.nodes[node].raft.envelope_for(to, &msg, now);
            let mut envelope = Envelope::from_bytes(&envelope.to_bytes()).unwrap();
            if !self.says_time {
                (envelope.times, envelope.silent) = (None, None);
            }
            let from = id(node);
            let to = (0..self.nodes.len()).find(|&other| id(other) == to);
            let event = Event::Inbound {
                from,
                msg,
                envelope,
            };
            self.send(node, to.unwrap(), event);
        }
    }

    fn send(&mut self, from: usize, to: usize, event: Event) {
        let mut longest = 20;
        match self.broken.get_mut(&(from, to)) {
            Some(Fault::Loses) => return,
            Some(Fault::Holds(held)) => return held.push(event),
            Some(Fault::IsSlow) => match self.random.gen_below(4) {
                0 => return,
                1 => {}
                _ => longest = 10_000,
            },
            None => {}
        }
        let arrives = self.now + Duration::from_millis(1 + self.random.gen_below(longest));
        self.sent += 1;
        self.on_their_way.insert((arrives, self.sent), (to, event));
    }

    /// Every node does what has to be done now and then.
    fn look(&mut self) {
        for node in 0..self.nodes.len() {
            if self.nodes[node].waiting.is_some() {
                continue;
            }
            self.copy(node);
            self.give(node, Event::MembershipTick);
            self.join(node);
            for command in self.wishes(node) {
                drop(self.propose(node, command));
            }
        }
    }

    /// A replica gets everything from its primary, if they know each other and nothing is between them.
    fn copy(&mut self, node: usize) {
        let primary = self.nodes[node].map.my_primary();
        let primary = primary.map(|primary| number(&primary.id));
        if self.nodes[node].copy_of != primary {
            self.nodes[node].copy_of = None;
        }
        let is_open = |from: usize, to: usize| !self.broken.contains_key(&(from, to));
        if let Some(from) = primary.filter(|&from| is_open(from, node) && is_open(node, from)) {
            let source = &self.nodes[from];
            let its_primary = source.map.primary_of(&name(node));
            if source.waiting.is_none() && its_primary.is_some_and(|its| number(&its) == from) {
                self.nodes[node].copy_of = primary;
            }
        }
    }

    /// Whoever sees that a node is missing asks the leader to let it in.
    fn join(&mut self, node: usize) {
        let members = self.nodes[node].raft.raft.members();
        let missing = (0..self.nodes.len()).map(id);
        let missing = missing.filter(|_| self.may_join);
        if let Some(other) = { missing }.find(|&other| !members.has(other)) {
            drop(self.propose(node, MembershipChange::AddLearner(other)));
        }
    }

    /// What a node wants to be decided.
    fn wishes(&self, node: usize) -> Vec<ConfigCmd> {
        let Node { raft, run, .. } = &self.nodes[node];
        let applied = self.nodes[node].applied();
        let mut wishes = Vec::new();
        if !raft.raft.has_caught_up() {
            return wishes;
        }
        if self.leads(node) && applied.current_epoch() == 0 {
            let founding = |node: usize| FoundingNode {
                id: name(node),
                host: "node".to_owned(),
                port: port(node),
                slots: (node == 0).then_some([SLOT, SLOT]).into_iter().collect(),
                replica_of: None,
            };
            let nodes = (0..self.nodes.len()).map(founding).collect();
            wishes.push(ConfigCmd::Form { nodes });
        }
        if let Some(owner) = applied.owner_id(SLOT).filter(|_| self.leads(node)) {
            let has_role = |node: &str| *node == *owner || applied.primary_of(node).is_some();
            let others = (0..self.nodes.len()).map(name);
            let new = others.filter(|other| self.has_replicas && !has_role(other));
            wishes.extend(new.map(|node| ConfigCmd::SetPrimary {
                node,
                primary: owner.clone().into(),
            }));
        }
        if applied.is_unknown_as(*run) {
            wishes.push(ConfigCmd::Serves {
                node: name(node),
                run: *run,
                patience: self.patience[node] * 1000,
            });
        }
        wishes.extend(self.takeover(node, true));
        wishes
    }

    /// What a replica with a complete copy proposes to take the place of its primary.
    fn takeover(&self, node: usize, on_its_own: bool) -> Option<ConfigCmd> {
        let Node { map, copy_of, .. } = &self.nodes[node];
        let primary = map.my_primary().filter(|_| copy_of.is_some())?;
        let others_first = self.has_less[node];
        Some(ConfigCmd::FailOver {
            run: map.run_of(&primary.id),
            from: primary.id.into(),
            to: name(node),
            on_its_own: on_its_own.then_some(Claim { others_first }),
        })
    }

    fn propose(
        &mut self,
        node: usize,
        what: impl Into<EntryPayload>,
    ) -> oneshot::Receiver<ProposeOutcome> {
        let (ack, outcome) = oneshot::channel();
        let payload = what.into();
        self.give(node, Event::Propose { payload, ack });
        outcome
    }

    /// From now on, what `from` sends does not arrive at `to`: it is lost, or it waits until the connection
    /// works again.
    fn cut(&mut self, from: usize, to: usize, is_lost: bool) {
        if from != to {
            self.note(&format!("cut {from} -> {to}, lost: {is_lost}"));
            let fault = if is_lost {
                Fault::Loses
            } else {
                Fault::Holds(Vec::new())
            };
            self.broken.entry((from, to)).or_insert(fault);
        }
    }

    /// The network between `node` and all others is so bad that hardly anything arrives in time.
    fn slow_down(&mut self, node: usize) {
        self.note(&format!("the connections of node {node} are slow"));
        for other in (0..self.nodes.len()).filter(|&other| other != node) {
            for way in [(node, other), (other, node)] {
                self.broken.entry(way).or_insert(Fault::IsSlow);
            }
        }
    }

    fn cut_off(&mut self, node: usize, is_lost: bool) {
        for other in 0..self.nodes.len() {
            self.cut(node, other, is_lost);
            self.cut(other, node, is_lost);
        }
    }

    fn repair(&mut self) {
        self.note("all connections work again");
        for ((from, to), fault) in std::mem::take(&mut self.broken) {
            if let Fault::Holds(held) = fault {
                for event in held {
                    self.send(from, to, event);
                }
            }
        }
    }

    /// What `from` has sent and is still on its way arrives now. Nothing that it sends from now on does.
    fn deliver(&mut self, from: usize) {
        self.note(&format!("what node {from} has sent arrives late"));
        for to in 0..self.nodes.len() {
            if let Some(Fault::Holds(held)) = self.broken.remove(&(from, to)) {
                for event in held {
                    self.send(from, to, event);
                }
            }
            self.cut(from, to, true);
        }
    }

    fn freeze(&mut self, node: usize) {
        self.note(&format!("node {node} stands still"));
        self.nodes[node].waiting.get_or_insert_default();
    }

    fn thaw(&mut self, node: usize) {
        let Some(waiting) = self.nodes[node].waiting.take() else {
            return;
        };
        self.note(&format!("node {node} is awake again"));
        // Its shards may be the first to be awake.
        self.check();
        // Its timers may be faster than what has arrived.
        if self.random.gen_below(2) == 0 {
            let mut due = self.nodes[node].timers.clone();
            due.retain(|_, at| *at <= self.now);
            for token in due.into_keys() {
                self.fire(node, token);
            }
        }
        for event in waiting {
            self.give(node, event);
        }
    }

    fn restart(&mut self, node: usize) {
        self.note(&format!("node {node} is started again"));
        let Node { raft, run, .. } = &self.nodes[node];
        let (storage, run) = (raft.raft.storage().clone(), run + 1);
        let (voters, random) = (self.voters, &mut self.random);
        let new = Node::new(node, voters, run, storage, self.now, random);
        self.nodes[node] = new;
        // What the old process had not read yet is lost.
        self.on_their_way.retain(|_, (to, _)| *to != node);
        for (&(_, to), fault) in &mut self.broken {
            match fault {
                Fault::Holds(held) if to == node => held.clear(),
                _ => {}
            }
        }
        self.start(node);
    }

    fn work(&mut self, node: usize, is_at_work: bool) {
        self.note(&format!("shards of node {node} at work: {is_at_work}"));
        let shards = &self.nodes[node].is_at_work;
        shards.store(is_at_work, Ordering::Relaxed);
    }

    fn recover(&mut self) {
        self.repair();
        for node in 0..self.nodes.len() {
            self.work(node, true);
            self.thaw(node);
        }
    }

    fn pick(&mut self) -> usize {
        self.random.gen_below(self.nodes.len() as u64) as usize
    }

    /// Something bad happens, or it is over.
    fn trouble(&mut self) {
        let other = self.pick();
        let is_lost = self.random.gen_below(2) == 0;
        let node = match self.owner {
            Some(owner) if self.random.gen_below(2) == 0 => owner,
            _ => self.pick(),
        };
        match self.random.gen_below(14) {
            0 => self.cut(node, other, is_lost),
            1 => self.cut(other, node, is_lost),
            2..=4 => self.cut_off(node, is_lost),
            5 => self.freeze(node),
            6 => self.thaw(node),
            7 => {
                self.patience[node] = a_patience(&mut self.random);
                self.restart(node);
            }
            8 => self.work(node, false),
            9 => self.work(node, true),
            10 => self.repair(),
            11 => self.has_less[node] = !self.has_less[node],
            12 => self.slow_down(node),
            _ => self.recover(),
        }
    }
}

/// Some setting, in seconds.
fn a_patience(random: &mut SplitMix64) -> u64 {
    [4, 5, 5, 7, 12][random.gen_below(5) as usize]
}

/// The nodes start tasks for some time limits, which never get to run here.
fn on_a_local_set(test: impl FnOnce()) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, async { test() });
}

/// In a cluster that works.
fn made_up(
    seed: u64,
    leader: usize,
    voters: usize,
    patience: &[u64],
    test: impl FnOnce(&mut Made),
) {
    on_a_local_set(|| {
        let mut made = Made::new(seed, leader, voters, patience);
        made.until("the cluster begins", Made::is_well);
        assert_eq!((made.owner, made.leads(leader)), (Some(0), true));
        test(&mut made);
    });
}

fn has_lost_its_place(made: &Made) -> bool {
    made.owner != Some(0)
}

#[test]
fn a_primary_that_is_cut_off_stops_before_a_replica_takes_its_place() {
    for leader in 0..3 {
        made_up(1, leader, 3, &[5, 5, 5], |made| {
            made.go_on_for(SECOND * 10);
            made.cut_off(0, true);
            let stopped = made.until("it stops", |made| !made.serves(0));
            assert!(
                stopped > SECOND * 3 && stopped < SECOND * 9 / 2,
                "{stopped:?}"
            );
            let lost = stopped + made.until("it is replaced", has_lost_its_place);
            assert!(lost > SECOND * 4 && lost < SECOND * 12, "{lost:?}");

            // The new one gets the others as its replicas, and the old one is one of them in the end.
            made.recover();
            made.until("everybody is well again", Made::is_well);
        });
    }
}

/// If a connection is given up, the system still tries to deliver what was sent on it, for many seconds.
#[test]
fn nobody_waits_because_of_what_a_primary_has_sent_long_ago() {
    // It arrives after so many tenths of a second. The primary stops before 4 seconds are over.
    for (leader, tenths) in (0..3).flat_map(|leader| [22, 30, 38, 45].map(|time| (leader, time))) {
        made_up(12, leader, 3, &[5, 5, 5], |made| {
            made.go_on_for(SECOND * 10);
            for other in 1..3 {
                made.cut(0, other, false);
            }
            made.go_on_for(SECOND / 5);
            for other in 1..3 {
                made.cut(other, 0, true);
            }
            let end = made.now;
            made.go_on_for(SECOND * tenths / 10);
            made.deliver(0);
            made.until("it is replaced", has_lost_its_place);
            assert!(made.now < end + SECOND * 5, "{}", made.history.join("\n"));
        });
    }
}

/// Whoever asks for votes hears no leader. So the others want its place as soon as the leader agrees.
#[test]
fn nobody_waits_because_a_primary_asks_for_votes() {
    for (seed, is_heard) in (0..20).flat_map(|seed| [true, false].map(|is_heard| (seed, is_heard)))
    {
        made_up(seed, 1, 3, &[5, 5, 5], |made| {
            made.go_on_for(SECOND * 5);
            let end = made.now;
            made.cut(1, 0, true);
            if !is_heard {
                // The leader does not hear from it either. Only the other replica does.
                made.cut(0, 1, true);
            }
            made.until("it stops", |made| !made.serves(0));
            for node in [1, 2] {
                let since = made.is_silent_since(node, 0);
                assert!(
                    since.is_some_and(|since| since < end + SECOND / 10),
                    "{node}: {since:?}"
                );
            }
            let took = made.until("it is replaced", has_lost_its_place);
            assert!(took < SECOND, "{took:?}");
        });
    }
}

/// Nothing of it comes back to the one that asks, either: it would go on because of that.
#[test]
fn a_request_for_a_vote_is_no_sign_of_life() {
    let now = Monotonic::from_since_origin(SECOND * 9);
    let mut heard = Heard::new(id(0), 7);
    let times = Times {
        sent: 5,
        is_well: true,
        known: Some(heard.to_stamp(now)),
        unled: None,
    };
    let (term, candidate) = (3, id(1));
    let (last_log_index, last_log_term) = (1, 1);
    let pre_vote = RaftMsg::PreVote {
        term,
        candidate,
        last_log_index,
        last_log_term,
    };
    let vote = RaftMsg::RequestVote {
        term,
        candidate,
        last_log_index,
        last_log_term,
    };
    for msg in [pre_vote, vote] {
        assert_eq!(heard.note(id(1), &msg, &times, now), None);
        assert!(heard.well.is_empty() && heard.in_time.is_empty());
        assert_eq!(heard.sent[&id(1)], 5, "the answer says that it has come");
    }
    let vote_granted = true;
    let answer = RaftMsg::PreVoteResp { term, vote_granted };
    assert_eq!(heard.note(id(1), &answer, &times, now), Some(now));
    assert_eq!((heard.well[&id(1)], heard.in_time[&id(1)]), (now, 5));
}

/// The leader can't tell whether a message was on its way for long, or whether its sender has not heard from it for long. In
/// both cases it does not wait because of it, so the sender must not go on because of it either.
#[test]
fn a_primary_does_not_go_on_if_the_leader_does_not_wait() {
    for (seed, hundredths) in (0..20).flat_map(|seed| [60, 65, 70, 75, 80].map(|time| (seed, time)))
    {
        made_up(seed, 1, 3, &[5, 5, 5], |made| {
            made.go_on_for(SECOND * 5);
            // What the primary answers is held up. After a moment it does not hear anything to answer any more.
            made.cut(0, 1, false);
            made.go_on_for(SECOND * hundredths / 100);
            made.cut(1, 0, true);
            made.go_on_for(SECOND * 2);
            // By now everything that it has sent is late. It arrives, and the primary hears the leader for a last time.
            made.go_on_for(SECOND / 20);
            made.deliver(0);
            made.broken.remove(&(1, 0));
            made.go_on_for(SECOND / 5);
            made.cut_off(0, true);
            // Whether the primary has stopped by then is checked all the time.
            made.until("it is replaced", has_lost_its_place);
        });
    }
}

#[test]
fn a_replica_that_does_not_hear_its_primary_is_not_enough() {
    for leader in 0..3 {
        made_up(2, leader, 3, &[5, 5, 5], |made| {
            let replica = if leader == 1 { 2 } else { 1 };
            made.cut(0, replica, true);
            made.cut(replica, 0, true);
            let end = made.now + LIMIT;
            while made.now < end {
                made.step();
                assert!(made.serves(0), "{}", made.history.join("\n"));
            }
            if leader > 0 {
                let takeover = made.takeover(replica, true).unwrap();
                let mut outcome = made.propose(replica, takeover);
                made.go_on_for(SECOND);
                let Ok(ProposeOutcome::TooEarly(wait)) = outcome.try_recv() else {
                    panic!("the leader has not refused it");
                };
                assert!(wait > SECOND * 4 && wait <= SECOND * 9 / 2, "{wait:?}");
            }
        });
    }
}

#[test]
fn a_replica_with_less_gets_the_place_if_nobody_else_takes_it() {
    for leader in 0..3 {
        // Both of them want the place all the time.
        made_up(9, leader, 3, &[5, 5, 5], |made| {
            made.has_less[1] = true;
            made.cut_off(0, true);
            made.until("it is replaced", has_lost_its_place);
            assert_eq!(made.owner, Some(2));
        });
        // The leader waits for 4.5 seconds, and then for 3 more, in which the other replica has its turn.
        made_up(10, leader, 3, &[5, 5, 5], |made| {
            made.has_less = vec![true; 3];
            made.go_on_for(SECOND * 20);
            assert!(made.serves(0), "{}", made.history.join("\n"));
            made.cut_off(0, true);
            let took = made.until("it is replaced", has_lost_its_place);
            assert!(took > SECOND * 7 && took < SECOND * 11, "{took:?}");
        });
    }
}

/// The others say with their votes when they have last heard from the leader before. It does not matter how long the election
/// takes, if it is over in time.
#[test]
fn a_new_leader_does_not_begin_to_wait_anew() {
    for (seed, voters) in (0..30).flat_map(|seed| [(seed, 3), (seed, 5)]) {
        made_up(seed, 0, voters, &[5; 5][..voters], |made| {
            made.go_on_for(SECOND * 5);
            made.cut_off(0, seed % 2 == 0);
            let elected = made.until("there is another leader", |made| {
                (1..voters).any(|node| made.leads(node))
            });
            let lost = elected + made.until("it is replaced", has_lost_its_place);
            let due = (SECOND * 9 / 2).max(elected + SECOND);
            assert!(
                lost + SECOND / 2 > due && lost < due + SECOND / 2,
                "{elected:?}, {lost:?}"
            );
        });
    }
}

/// The first messages of a primary that is there say that it is not well if nobody led the cluster for long.
#[test]
fn a_new_leader_gives_the_primary_a_moment_to_say_that_it_is_there() {
    for seed in 0..30 {
        made_up(seed, 1, 3, &[5; 3], |made| {
            made.go_on_for(SECOND * 5);
            for node in 0..3 {
                made.cut_off(node, true);
            }
            made.go_on_for(SECOND * 8);
            assert!(!made.serves(0), "its time is over");
            made.repair();
            made.until("it goes on", |made| made.serves(0));
            made.go_on_for(SECOND * 5);
            assert_eq!(made.owner, Some(0), "{}", made.history.join("\n"));
        });
    }
}

#[test]
fn a_leader_knows_when_nobody_has_followed_the_last_one_any_more() {
    let at = |tenths: u32| Monotonic::from_since_origin(SECOND * tenths / 10);
    let vote = |term, vote_granted| RaftMsg::RequestVoteResp { term, vote_granted };
    let says = |unled: Option<u32>| Times {
        sent: 0,
        is_well: false,
        known: None,
        unled: unled.map(|tenths| SECOND * tenths / 10),
    };
    let heard = || {
        let mut heard = Heard::new(id(0), 0);
        heard.begin(true, at(100));
        heard.note_led(at(150));
        heard
    };
    let from = |heard: &mut Heard, term, now| {
        heard.note_role(Some(term), at(now));
        heard.leads.unwrap().from
    };
    for (votes, expected) in [
        // The last one of them.
        (&[(1, Some(12)), (2, Some(14))][..], 168),
        (&[(1, Some(30)), (2, Some(14))], 166),
        // This node itself.
        (&[(1, Some(50)), (2, Some(40))], 150),
        // That was before this node has begun. Or one of them has not said it.
        (&[(1, Some(999))], 150),
        (&[(1, Some(30)), (2, None)], 180),
        (&[], 180),
    ] {
        let mut heard = heard();
        for &(node, unled) in votes {
            heard.note_vote(id(node), &vote(7, true), Some(&says(unled)), at(180));
        }
        assert_eq!(from(&mut heard, 7, 180), at(expected), "{votes:?}");
    }

    // Nobody else has voted in this term.
    let mut it = heard();
    it.note_vote(id(1), &vote(6, true), Some(&says(Some(1))), at(160));
    assert_eq!(from(&mut it, 7, 180), at(180));
    // Only votes for this term count, and only real ones.
    let mut it = heard();
    it.note_vote(id(1), &vote(6, true), Some(&says(Some(1))), at(160));
    it.note_vote(id(1), &vote(7, false), Some(&says(Some(1))), at(170));
    it.note_vote(id(2), &vote(7, true), Some(&says(Some(25))), at(180));
    assert_eq!(from(&mut it, 7, 180), at(155));
    // It has led the others itself until now.
    it.note_vote(id(2), &vote(9, true), Some(&says(Some(50))), at(230));
    it.note_role(None, at(200));
    assert_eq!(from(&mut it, 9, 230), at(200));
    // A node that was started again does not know whom it has followed before.
    let mut it = Heard::new(id(0), 0);
    it.begin(true, at(100));
    it.begin(true, at(110));
    it.note_vote(id(1), &vote(7, true), Some(&says(Some(50))), at(120));
    assert_eq!(from(&mut it, 7, 120), at(100));
}

#[test]
fn a_vote_says_for_how_long_its_sender_has_followed_nobody() {
    let log = |term, leader| RaftMsg::AppendEntries {
        term,
        leader: id(leader),
        prev_log_index: 0,
        prev_log_term: 0,
        entries: Vec::new(),
        leader_commit: 0,
    };
    let snapshot = |term, leader| RaftMsg::InstallSnapshot {
        term,
        leader_id: id(leader),
        last_included_index: 9,
        last_included_term: 1,
        offset: 0,
        data: vec![0],
        done: false,
        members: Members::default(),
    };
    let asks = |term, candidate| RaftMsg::RequestVote {
        term,
        candidate: id(candidate),
        last_log_index: 0,
        last_log_term: 0,
    };
    on_a_local_set(|| {
        let at = |tenths: u32| Monotonic::from_since_origin(SECOND * tenths / 10);
        let (log_of_it, random) = (MemStorage::new(), &mut SplitMix64::new(1));
        let mut node = Node::new(0, 3, 1, log_of_it, Duration::ZERO, random).raft;
        node.start(at(100));
        // What it hears when, and what its answer says.
        for (from, msg, tenths, expected) in [
            // It was started then.
            (1, asks(2, 1), 130, Some(30)),
            (2, asks(2, 2), 131, None),
            (1, log(2, 1), 150, None),
            // It has another leader by now.
            (2, log(1, 2), 170, None),
            (2, asks(3, 2), 200, Some(50)),
            (2, snapshot(3, 2), 220, None),
            (1, asks(4, 1), 290, Some(70)),
            // It does not know yet that this one is a member.
            (7, log(5, 7), 300, None),
            (1, asks(6, 1), 340, Some(40)),
        ] {
            let what = format!("{msg:?}");
            let event = Event::Inbound {
                from: id(from),
                msg,
                envelope: Envelope::default(),
            };
            let sends = node.take(event, at(tenths)).unwrap().sends;
            assert_eq!(sends.len(), 1, "{what}");
            let times = node.envelope_for(sends[0].0, &sends[0].1, at(tenths)).times;
            let expected = expected.map(|tenths: u32| SECOND * tenths / 10);
            assert_eq!(times.unwrap().unled, expected, "{what}");
        }

        // Of strangers, it keeps no votes.
        for from in [2, 7, 8] {
            let (term, vote_granted) = (6, true);
            let event = Event::Inbound {
                from: id(from),
                msg: RaftMsg::RequestVoteResp { term, vote_granted },
                envelope: Envelope::default(),
            };
            node.take(event, at(350)).unwrap();
        }
        assert_eq!(node.heard.votes, (6, [(id(2), None)].into()));
    });
}

/// Then a replica that has lost its connection with the primary knows for how long that one went on without it.
#[test]
fn everybody_knows_when_the_primary_was_last_well() {
    for leader in 0..3 {
        // Nobody takes the place of anybody.
        made_up(11, leader, 5, &[60; 5], |made| {
            made.freeze(4);
            made.go_on_for(SECOND * 20);
            made.cut_off(0, true);
            let end = made.now;
            let is_right = |made: &Made, node| {
                let since = made.is_silent_since(node, 0);
                since.is_some_and(|since| since <= end && since + SECOND * 2 > end)
            };
            made.go_on_for(SECOND * 5);
            let first = (1..4).find(|&node| made.leads(node)).unwrap();
            for node in 1..4 {
                assert!(is_right(made, node), "{node}: {}", made.history.join("\n"));
            }
            // The one that was with the primary for the last time is gone as well, and somebody who has not heard
            // anything for a long time is back.
            assert!(!is_right(made, 4));
            made.freeze(first);
            made.thaw(4);
            made.go_on_for(SECOND * 5);
            let next = (1..5).find(|&node| node != first && made.leads(node));
            assert!(next.is_some());
            for node in (1..5).filter(|&node| node != first) {
                assert!(is_right(made, node), "{node}: {}", made.history.join("\n"));
            }
        });
    }
}

/// If a replica was cut off from everybody, it may be back before it hears for how long the primary has gone on.
#[test]
fn a_node_that_was_away_says_nothing_about_the_others_at_first() {
    for leader in 0..3 {
        made_up(12, leader, 5, &[60; 5], |made| {
            made.cut_off(4, true);
            made.go_on_for(SECOND * 20);
            assert_eq!(made.is_silent_since(4, 0), None, "it does not know it");
            made.freeze(0);
            let end = made.now;
            made.go_on_for(SECOND * 5);
            made.repair();
            let time = made.until("it knows more", |made| made.is_silent_since(4, 0).is_some());
            let since = made.is_silent_since(4, 0).unwrap();
            assert!(
                since <= end && since + SECOND * 2 > end,
                "{since:?} {end:?}"
            );
            assert!(time < SECOND * 5, "{time:?}");
        });
    }
}

#[test]
fn a_primary_that_stood_still_does_not_go_on_where_it_was() {
    for leader in 0..3 {
        made_up(3, leader, 3, &[5, 5, 5], |made| {
            // Not for long: nobody else has its place.
            made.freeze(0);
            made.go_on_for(SECOND * 2);
            made.thaw(0);
            made.go_on_for(SECOND * 3);
            assert!(made.serves(0));

            // Everything that the others had said before it was replaced is still waiting for it when it wakes
            // up.
            made.freeze(0);
            made.until("it is replaced", has_lost_its_place);
            made.go_on_for(SECOND * 3);
            assert!(!made.serves(0) && made.nodes[0].map.owns(SLOT));
            made.thaw(0);
            made.until("everybody is well again", Made::is_well);
        });
    }
}

/// A new leader does not know how much of its log is decided, so it does not know what the primary has said either.
#[test]
fn a_leader_agrees_to_nothing_before_something_of_its_own_is_decided() {
    for seed in 0..10 {
        made_up(seed, 0, 3, &[5, 5, 5], |made| {
            let takeover = EntryPayload::Config(made.takeover(1, true).unwrap());
            made.freeze(0);
            made.until("there is another leader", |made| {
                made.leads(1) || made.leads(2)
            });
            let leader = if made.leads(1) { 1 } else { 2 };
            let its_answer = |made: &Made| {
                // It would be time by then.
                let later = made.time_of(leader).saturating_add(LIMIT);
                made.nodes[leader].raft.is_too_early(&takeover, later)
            };
            assert_eq!(its_answer(made), Some(SOON));
            made.until("it has decided something", |made| {
                let raft = &made.nodes[leader].raft.raft;
                raft.storage().term_at(raft.commit_index()) == raft.current_term()
            });
            assert_eq!(its_answer(made), None);
        });
    }
}

#[test]
fn a_node_is_replaced_if_its_shards_hang_or_if_nothing_reaches_it() {
    // If there are only two voters, the others can't decide anything without it. It stops all the same.
    for (leader, voters) in [(0, 2), (1, 2), (0, 3), (1, 3), (2, 3)] {
        made_up(4, leader, voters, &[5, 5, 5], |made| {
            made.work(0, false);
            let stopped = made.until("it stops", |made| !made.serves(0));
            assert!(stopped < SECOND * 42 / 10, "{stopped:?}");
            let took = stopped + made.until("it is replaced", has_lost_its_place);
            assert!(took > SECOND * 4 && took < SECOND * 6, "{took:?}");
        });
    }
    for leader in 0..3 {
        made_up(5, leader, 3, &[5, 5, 5], |made| {
            made.cut(1, 0, true);
            made.cut(2, 0, true);
            let took = made.until("it is replaced", has_lost_its_place);
            assert!(took > SECOND * 4 && took < SECOND * 14, "{took:?}");
        });
    }
}

#[test]
fn the_primary_says_how_long_the_others_wait_for_it() {
    for leader in 0..3 {
        for (patience, seconds) in [([60, 5, 30], 60), ([5, 60, 30], 5)] {
            made_up(6, leader, 3, &patience, |made| {
                made.go_on_for(SECOND);
                made.cut_off(0, true);
                let stopped = made.until("it stops", |made| !made.serves(0));
                let limits = [seconds * 10 - 20, seconds * 10 - 5].map(|it| SECOND * it / 10);
                assert!(limits[0] < stopped && stopped < limits[1], "{stopped:?}");
                let lost = stopped + made.until("it is replaced", has_lost_its_place);
                assert!(lost < SECOND * (seconds + 7), "{lost:?}");
            });
        }
    }
    // As long as nobody knows its setting, it is the shortest one.
    made_up(6, 1, 3, &[60, 60, 60], |made| {
        made.cut_off(0, true);
        let stopped = made.until("it stops", |made| !made.serves(0));
        assert!(stopped < SECOND * 7 / 2, "{stopped:?}");
    });
}

#[test]
fn one_of_two_voters_can_go_on_alone_but_not_after_it_has_heard_of_its_end() {
    for leader in 0..2 {
        made_up(7, leader, 2, &[5, 5], |made| {
            made.freeze(1);
            let end = made.now + LIMIT;
            while made.now < end {
                made.step();
                assert!(made.serves(0), "{}", made.history.join("\n"));
            }
            made.thaw(1);
            // If it was the leader it gives that up first, so there may be an election.
            made.go_on_for(SECOND * 5);
            made.until("the leader is back", |made| made.leads(0) || made.leads(1));
            made.go_on_for(SECOND);

            // Somebody wants it to be replaced. Nothing is decided yet, because what it says does not reach the
            // other one.
            made.cut(0, 1, false);
            let leader = usize::from(made.leads(1));
            let failover = made.takeover(1, false).unwrap();
            drop(made.propose(leader, failover));
            made.go_on_for(SECOND / 2);
            let is_cut_short = !made.serves(0) && made.owner == Some(0);
            assert!(is_cut_short, "{}", made.history.join("\n"));
            made.repair();
            made.until("it is replaced", has_lost_its_place);
            made.until("everybody is well again", Made::is_well);
        });
    }
}

/// During an upgrade, the node that leads the others may still have version 0.1.0.
#[test]
fn without_replicas_everybody_knows_whether_the_cluster_works() {
    for says_time in [true, false] {
        on_a_local_set(|| {
            let mut made = Made::new(8, 1, 3, &[5, 5, 5]);
            (made.has_replicas, made.says_time) = (false, says_time);
            made.until("the cluster begins", |made| made.serves(0));
            made.go_on_for(SECOND);
            let is_over = |made: &Made, node: usize| {
                let now = nanos(made.time_of(node).since_origin());
                now >= made.nodes[node].raft.contact.until.load(Ordering::Acquire)
            };
            assert!((0..3).all(|node| !is_over(&made, node)));
            made.cut_off(0, true);
            made.go_on_for(SECOND * 5);
            assert!(is_over(&made, 0) && !is_over(&made, 1) && !is_over(&made, 2));
            assert!(made.serves(0), "nobody else can have its slots");
        });
    }
}

#[test]
fn with_replicas_a_message_has_to_say_when_it_was_sent() {
    for says_time in [true, false] {
        on_a_local_set(|| {
            let mut made = Made::new(8, 1, 3, &[5, 5, 5]);
            made.says_time = says_time;
            made.until("it has replicas", |made| {
                made.nodes[0].applied().is_copied()
            });
            let last = |made: &Made| made.nodes[0].raft.heard.in_contact;
            let before = last(&made);
            made.go_on_for(SECOND * 2);
            assert_eq!(last(&made) > before, says_time);
        });
    }
}

/// The leader says it with its log, whether there are replicas or not.
#[test]
fn everybody_knows_which_nodes_are_down() {
    for (has_replicas, leader) in [(true, 0), (true, 1), (false, 0), (false, 1)] {
        on_a_local_set(|| {
            let mut made = Made::new(14, leader, 5, &[60; 5]);
            made.has_replicas = has_replicas;
            let all = [0, 1, 2, 3, 4];
            assert!(
                all.iter()
                    .all(|&node| made.all_say(&all, node, Presence::Unknown))
            );
            made.until("the cluster begins", |made| made.serves(0));
            made.nobody_is_down_for(SECOND * 10, &all);
            assert!(
                all.iter()
                    .all(|&node| made.all_say(&all, node, Presence::Here))
            );

            // Nothing gets to one of them any more, or nothing comes from it.
            for (is_cut, nodes) in [(4, [0, 1, 2, 3]), (3, [0, 1, 2, 4])] {
                let others = nodes.iter().copied();
                let cuts = others.map(|other| if is_cut == 4 { (other, 4) } else { (3, other) });
                cuts.for_each(|(from, to)| made.cut(from, to, true));
                let time = made.until("the others notice", |made| {
                    made.all_say(&nodes, is_cut, Presence::Down)
                });
                assert!(time > SECOND * 5 / 2 && time < SECOND * 4, "{time:?}");
                made.nobody_is_down_for(SECOND * 5, &nodes);
                assert!(made.all_say(&nodes, is_cut, Presence::Down));
                if is_cut == 4 {
                    // It knows nothing of the others then.
                    assert!(
                        nodes
                            .iter()
                            .all(|&node| made.all_say(&[4], node, Presence::Unknown))
                    );
                }
                made.repair();
                made.until("everybody is there again", |made| {
                    all.iter()
                        .all(|&node| made.all_say(&all, node, Presence::Here))
                });
            }

            // The next leader has to wait for the answers as well. So it does not say at once that somebody is down, not
            // even of the one before it.
            made.cut_off(leader, true);
            let others: Vec<_> = all.iter().copied().filter(|&node| node != leader).collect();
            made.until("another one leads them", |made| {
                others.iter().any(|&node| made.leads(node))
            });
            made.nobody_is_down_for(SECOND * 5 / 2, &all);
            made.nobody_is_down_for(SECOND, &others);
            assert!(made.all_say(&others, leader, Presence::Down));
            assert!(
                others
                    .iter()
                    .all(|&node| made.all_say(&[leader], node, Presence::Unknown))
            );
        });
    }
}

/// The next leader goes on with what the one before it has said.
#[test]
fn a_node_that_is_down_stays_so_when_another_one_leads() {
    made_up(17, 0, 5, &[60; 5], |made| {
        made.go_on_for(SECOND * 5);
        made.cut_off(4, true);
        made.until("the others notice", |made| {
            made.all_say(&[0, 1, 2, 3], 4, Presence::Down)
        });
        made.cut_off(0, true);
        let others = [1, 2, 3];
        let end = made.now + SECOND * 10;
        while made.now < end {
            made.step();
            let is_there = |&node: &usize| made.presence(node, 4) == Presence::Here;
            assert!(
                !others.iter().any(is_there),
                "node 4 is there after {:?}",
                made.now
            );
        }
        assert!(others.iter().any(|&node| made.leads(node)));
        assert!(made.all_say(&others, 4, Presence::Down));

        made.repair();
        let time = made.until("it is there again", |made| {
            made.all_say(&others, 4, Presence::Here)
        });
        assert!(time < SECOND * 2, "{time:?}");
    });
}

/// The one that was down may be back by then.
#[test]
fn nobody_goes_on_with_what_a_leader_has_said_long_ago() {
    for seed in 0..10 {
        made_up(seed, 0, 3, &[60; 3], |made| {
            made.go_on_for(SECOND * 5);
            made.cut_off(2, true);
            made.until("the others notice", |made| {
                made.all_say(&[0, 1], 2, Presence::Down)
            });
            made.cut_off(0, true);
            made.go_on_for(SECOND * 10);
            assert!(made.all_say(&[0, 1], 2, Presence::Unknown));
            made.repair();
            made.nobody_is_down_for(SECOND * 5, &[0, 1, 2]);
            assert!([0, 1, 2].iter().any(|&node| made.leads(node)));
        });
    }
}

/// What an earlier one has sent may arrive late.
#[test]
fn only_the_present_leader_says_which_nodes_are_down() {
    made_up(19, 0, 3, &[60; 3], |made| {
        made.go_on_for(SECOND * 5);
        made.cut_off(2, true);
        made.until("the others notice", |made| {
            made.all_say(&[0, 1], 2, Presence::Down)
        });
        made.cut(0, 1, false);
        made.cut(1, 0, true);
        made.go_on_for(SECOND / 2);

        for way in [(1, 2), (2, 1)] {
            made.broken.remove(&way);
        }
        for (node, wait) in [(1, 20), (2, 2)] {
            let timers = &mut made.nodes[node].timers;
            timers.insert(ELECTION_TIMEOUT, made.now + SECOND * wait);
        }
        made.until("node 2 leads", |made| made.leads(2));
        made.until("node 1 follows it", |made| {
            made.presence(1, 2) == Presence::Here
        });
        made.repair();
        made.nobody_is_down_for(SECOND * 2, &[1, 2]);
        assert!(made.leads(2));
    });
}

#[test]
fn a_leader_waits_for_the_first_answer_of_each_node() {
    let at = |seconds: u32| Monotonic::from_since_origin(SECOND * (100 + seconds));
    let mut heard = Heard::new(id(0), 0);
    heard.note_role(Some(1), at(0));
    let check = |heard: &mut Heard, others: &[usize], now: u32, down: &[usize]| {
        let set = |nodes: &[usize]| nodes.iter().copied().map(id).collect::<BTreeSet<_>>();
        // Number 2 was down before.
        let found = heard.who_is_down(set(others), |node| node == id(2), at(now));
        assert_eq!(found, set(down), "after {now} seconds");
    };
    check(&mut heard, &[1, 2], 0, &[2]);
    check(&mut heard, &[1, 2], 2, &[2]);
    // Number 3 has just joined.
    check(&mut heard, &[1, 2, 3], 3, &[1, 2]);
    heard.note_follower(id(2), at(3));
    check(&mut heard, &[1, 2, 3], 5, &[1]);
    check(&mut heard, &[1, 2, 3], 6, &[1, 2, 3]);
    // It leaves, and joins again.
    heard.note_follower(id(3), at(6));
    check(&mut heard, &[1, 2], 9, &[1, 2]);
    check(&mut heard, &[1, 2, 3], 10, &[1, 2]);
    check(&mut heard, &[1, 2, 3], 12, &[1, 2]);
    check(&mut heard, &[1, 2, 3], 13, &[1, 2, 3]);
    // This node loses the lead, and gets it back.
    heard.note_role(None, at(13));
    heard.note_role(Some(3), at(14));
    check(&mut heard, &[1, 2, 3], 14, &[2]);
    check(&mut heard, &[1, 2, 3], 17, &[1, 2, 3]);
}

/// None of the two can lead the other one then.
#[test]
fn one_of_two_voters_can_not_say_whether_the_other_one_is_down() {
    for leader in 0..2 {
        made_up(15, leader, 2, &[60; 2], |made| {
            made.go_on_for(SECOND * 5);
            assert_eq!(made.presence(0, 1), Presence::Here);
            made.freeze(1);
            made.nobody_is_down_for(SECOND * 10, &[0, 1]);
            assert_eq!(made.presence(0, 1), Presence::Unknown);
            made.thaw(1);
            made.until("it is there again", |made| {
                made.presence(0, 1) == Presence::Here
            });
        });
    }
}

#[test]
fn a_node_that_joins_is_only_down_if_it_does_not_answer() {
    for is_there in [true, false] {
        made_up(16, 0, 2, &[60; 3], |made| {
            made.go_on_for(SECOND * 5);
            assert!(
                made.all_say(&[0, 1], 2, Presence::Down),
                "it is not a member"
            );
            assert!(made.all_say(&[2], 0, Presence::Unknown));
            if !is_there {
                made.freeze(2);
            }
            made.may_join = true;
            let is_member = |made: &Made| {
                let mut members = [0, 1].map(|node| made.nodes[node].raft.raft.members().all());
                members
                    .iter_mut()
                    .all(|members| members.any(|node| node == id(2)))
            };
            made.until("it joins", is_member);
            made.nobody_is_down_for(SECOND * 5 / 2, &[0, 1, 2]);
            made.go_on_for(SECOND);
            let expected = if is_there {
                Presence::Here
            } else {
                Presence::Down
            };
            assert!(made.all_say(&[0, 1], 2, expected));
        });
    }
}

/// On a slow link that takes a while, and the leader sends nothing else meanwhile.
#[test]
fn a_node_that_gets_a_snapshot_knows_which_nodes_are_down() {
    made_up(18, 0, 3, &[60; 3], |made| {
        made.go_on_for(SECOND * 5);
        made.cut_off(2, true);
        made.cut(0, 1, true);
        for _ in 0..50 {
            made.go_on_for(SECOND / 5);
            assert!(made.leads(0));
            let msg = RaftMsg::InstallSnapshot {
                term: made.nodes[0].raft.raft.current_term(),
                leader_id: id(0),
                last_included_index: 1,
                last_included_term: 1,
                offset: 0,
                data: Vec::new(),
                done: false,
                members: made.nodes[0].raft.raft.members().clone(),
            };
            let now = made.time_of(0);
            let envelope = made.nodes[0].raft.envelope_for(id(1), &msg, now);
            let from = id(0);
            made.give(
                1,
                Event::Inbound {
                    from,
                    msg,
                    envelope,
                },
            );
            assert_eq!(made.presence(1, 0), Presence::Here);
        }
        assert!(made.all_say(&[0, 1], 2, Presence::Down));
    });
}

#[test]
fn a_node_that_has_just_begun_is_not_in_contact() {
    let contact = Contact::for_ever();
    let is_there = || {
        let presence = contact.presence_of(&[id(1)]) == Presence::Here;
        [
            contact.is_recent(contact.now()),
            !contact.is_lost(),
            presence,
        ]
    };
    assert_eq!(is_there(), [true; 3]);
    contact.begin();
    assert_eq!(is_there(), [false; 3]);
}

/// Others leave nothing to it then.
#[test]
fn a_node_knows_within_a_second_that_it_does_not_hear_the_leader() {
    for has_replicas in [true, false] {
        on_a_local_set(|| {
            let mut made = Made::new(13, 1, 3, &[5, 5, 5]);
            made.has_replicas = has_replicas;
            made.until("the cluster begins", |made| made.serves(0));
            made.go_on_for(SECOND);
            let hears = |made: &Made, node: usize| {
                let now = made.time_of(node);
                made.nodes[node].raft.contact.is_recent(now)
            };
            let all_but_2_do = |made: &mut Made, time: Duration, does_2: bool| {
                let end = made.now + time;
                while made.now < end {
                    made.step();
                    let hear = [0, 1, 2].map(|node| hears(made, node));
                    assert_eq!(hear, [true, true, does_2], "{}", made.history.join("\n"));
                }
            };
            all_but_2_do(&mut made, SECOND * 10, true);
            // Only the link between these two is broken, and the leader still has a majority.
            made.cut(1, 2, true);
            made.cut(2, 1, true);
            let took = made.until("it knows that", |made| !hears(made, 2));
            assert!(took > SECOND / 2 && took < SECOND + LOOK, "{took:?}");
            all_but_2_do(&mut made, SECOND * 10, false);
            made.repair();
            let took = made.until("it hears the leader again", |made| hears(made, 2));
            assert!(took <= SECOND, "{took:?}");

            // Its clock begins again.
            made.cut(1, 2, true);
            made.restart(2);
            all_but_2_do(&mut made, SECOND * 2, false);
        });
    }
}

/// As long as there are only two voters, nothing can be decided without one of them. But the leader does not know for how long
/// that one goes on because of it, and a third one can join.
#[test]
fn whoever_was_needed_only_goes_on_for_as_long_as_the_leader_knows() {
    for (seed, tenths) in (0..20).flat_map(|seed| [3, 6, 9].map(|tenths| (seed, tenths))) {
        made_up(seed, 1, 2, &[7, 5, 5], |made| {
            made.go_on_for(SECOND * 5);
            // What it says is lost for a moment. And when it can be heard again, it is not well any more.
            made.cut(0, 1, true);
            made.go_on_for(SECOND * tenths / 10);
            made.work(0, false);
            made.repair();
            made.may_join = true;
            made.until("it is replaced", has_lost_its_place);
            made.recover();
            made.until("everybody is well again", Made::is_well);
        });
    }
}

#[test]
fn a_primary_goes_on_while_a_node_joins() {
    for (seed, leader) in (0..20).flat_map(|seed| [0, 1].map(|leader| (seed, leader))) {
        made_up(seed, leader, 2, &[5, 5, 5], |made| {
            made.go_on_for(SECOND * 10);
            made.may_join = true;
            let end = made.now + SECOND * 5;
            while made.now < end {
                made.step();
                assert!(made.serves(0), "{}", made.history.join("\n"));
            }
            assert_eq!(made.nodes[0].raft.raft.voters().len(), 3);
        });
    }
}

/// A node only stops if it has replicas. So nobody has to know that it is well before it gets the first one. But from then
/// on the leader has to wait.
#[test]
fn the_first_replica_does_not_come_too_soon_either() {
    for (seed, hundredths) in
        (0..20).flat_map(|seed| [0, 5, 10, 15, 20, 30].map(|time| (seed, time)))
    {
        on_a_local_set(|| {
            let made = &mut Made::new(seed, 1, 3, &[5, 5, 5]);
            made.has_replicas = false;
            made.until("the cluster begins", |made| made.serves(0));
            made.go_on_for(SECOND * 20);
            made.has_replicas = true;
            made.go_on_for(SECOND * hundredths / 100);
            made.cut(0, 1, true);
            made.go_on_for(SECOND * 20);
            made.recover();
            made.until("everybody is well again", Made::is_well);
        });
    }
}

#[test]
fn a_node_that_joins_can_make_the_others_a_majority() {
    for leader in 0..2 {
        for wait in [0, 50, 100, 150, 200, 250, 300, 400, 500, 3000] {
            made_up(wait, leader, 2, &[5, 5, 5], |made| {
                made.may_join = true;
                made.go_on_for(Duration::from_millis(wait));
                made.cut_off(0, true);
                made.go_on_for(SECOND * 20);
                assert!(wait < 3000 || has_lost_its_place(made));
                made.recover();
                made.until("everybody is well again", Made::is_well);
            });
        }
    }
}

/// Nobody goes on after its place is gone, whatever happens, and somebody serves the slot in the end.
fn in_all_kinds_of_trouble(voters: usize, count: usize) {
    let mut failovers = 0;
    for seed in 0..40 {
        let leader = seed as usize % voters;
        let mut random = SplitMix64::new(seed);
        let patience: Vec<_> = (0..count).map(|_| a_patience(&mut random)).collect();
        on_a_local_set(|| {
            let made = &mut Made::new(seed, leader, voters, &patience);
            // In some of them, nobody has a replica at first.
            made.has_replicas = random.gen_below(3) > 0;
            made.until("the cluster begins", |made| {
                made.serves(0) && (made.is_well() || !made.has_replicas)
            });
            for _ in 0..12 {
                made.trouble();
                let time = made.random.gen_below(8000);
                made.go_on_for(Duration::from_millis(time));
                made.may_join = true;
                made.has_replicas = true;
                // Nothing can be decided without the consent of one of two voters, so it may also be asked to
                // go.
                let node = made.pick();
                let is_awake = made.nodes[node].waiting.is_none();
                if count == 2 && is_awake && made.random.gen_below(4) == 0 {
                    if let Some(failover) = made.takeover(node, false) {
                        made.note(&format!("somebody asks node {node} to take over"));
                        drop(made.propose(node, failover));
                    }
                }
            }
            made.recover();
            made.until("everybody is well again", Made::is_well);
            failovers += made.failovers;
            made.go_on_for(SECOND * 3);
            // What is still on its way may hold up the next election for a while.
            made.until("everybody knows that", Made::all_know_it);
        });
    }
    assert!(failovers >= 10, "only {failovers} failovers");
}

#[test]
fn nobody_goes_on_after_its_place_is_gone() {
    in_all_kinds_of_trouble(3, 3);
}

#[test]
fn nobody_goes_on_after_its_place_is_gone_in_a_larger_cluster() {
    in_all_kinds_of_trouble(5, 5);
}

#[test]
fn nobody_goes_on_after_its_place_is_gone_with_two_voters() {
    in_all_kinds_of_trouble(2, 2);
}

#[test]
fn nobody_goes_on_after_its_place_is_gone_while_a_node_joins() {
    in_all_kinds_of_trouble(2, 3);
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! How far the copies of a node are: those that its replicas have, and the one that it has of its primary.
//!
//! The tasks that do the copying write it. `INFO`, `WAIT`, `min-replicas-to-write`, the reads on a replica
//! and the failover look at it, from every thread.
//!
//! **Positions.** Every shard counts its changes ([`Replication::set_head`]). A copy of a shard is at the
//! position `n` if it has everything that had changed when the count was `n`. The count begins with the
//! process, so a position says nothing without the run that it belongs to ([`Point`]).
//!
//! **Time.** A copy is as old as the last moment at which nothing was missing. All times are those of one
//! clock ([`Replication::now`]).

use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use ironcache_env::{Clock as _, Monotonic, SystemEnv};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

use crate::pairing::{Pairing, Pairs};

/// Everything that a node had at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Point {
    /// In which run of the node that was ([`new_run`]).
    pub run: u64,
    /// How many changes all its shards had had by then in this run.
    pub position: u64,
}

impl Point {
    /// Of two copies of the same node, the one with the greater newness is newer. What the last run with which the node has
    /// served has left behind is newer than everything from the runs before, because each of them began with the best that
    /// there was.
    #[must_use]
    pub fn newness(self, last_run: Option<u64>) -> (bool, u64, u64) {
        (Some(self.run) == last_run, self.run, self.position)
    }
}

/// The number of a run of a node that begins `millis` milliseconds after the beginning of 1970. That of a later run is
/// greater, and `random` sees to it that no other one has the same, whatever somebody does to the clock.
#[must_use]
pub fn new_run(millis: u64, random: u64) -> u64 {
    (millis << 20) | (random >> 44)
}

/// How far one shard is with its copy of another one. Only the task that makes the copy writes this.
#[derive(Debug, Default)]
pub struct PairCopy {
    /// How many connections there are for it. There can be two for a moment, if one takes the place of another.
    links: AtomicU32,
    /// The run of the source in which this copy has begun.
    run: AtomicU64,
    /// The copy has all changes up to this one.
    position: AtomicU64,
    /// When that was all there was ([`to_time`]). 0: never.
    complete_at: AtomicU64,
    /// The source has said that it is at this change. (On the source itself see [`Replication::heads`].)
    head: AtomicU64,
    /// Some of the keys are newer than others.
    is_mixed: AtomicBool,
}

/// In milliseconds, and one more, so that 0 is no time.
fn to_time(at: Monotonic) -> u64 {
    at.as_millis().saturating_add(1)
}

fn time_since(time: &AtomicU64, now: Monotonic) -> Option<Duration> {
    let then = time.load(Ordering::Acquire);
    (then > 0).then(|| Duration::from_millis(to_time(now).saturating_sub(then)))
}

impl PairCopy {
    /// The copy begins from scratch. Whatever the target has is worth nothing.
    pub fn begin(&self) {
        self.complete_at.store(0, Ordering::Release);
        self.position.store(0, Ordering::Release);
        self.head.store(0, Ordering::Release);
        self.is_mixed.store(false, Ordering::Release);
    }

    /// The copy that has just begun ([`Self::begin`]) is one of what the source has in its run `run`.
    pub fn set_run(&self, run: u64) {
        self.run.store(run, Ordering::Release);
    }

    /// The target has everything that had changed up to `position`, which was the last change at the time `at`, or later.
    pub fn complete(&self, position: u64, at: Monotonic) {
        self.position.store(position, Ordering::Release);
        self.complete_at.store(to_time(at), Ordering::Release);
        self.is_mixed.store(false, Ordering::Release);
        self.set_head(position);
    }

    /// From now on until the copy is complete again, some of the keys are newer than others.
    pub fn is_getting_mixed(&self) {
        self.is_mixed.store(true, Ordering::Release);
    }

    /// The source is at the change `position`.
    pub fn set_head(&self, position: u64) {
        self.head.fetch_max(position, Ordering::AcqRel);
    }

    /// The copy has all changes up to this one.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.position.load(Ordering::Acquire)
    }

    /// How long ago the copy had everything. `None`: it is not complete yet.
    #[must_use]
    pub fn age(&self, now: Monotonic) -> Option<Duration> {
        time_since(&self.complete_at, now)
    }

    /// How many changes the copy does not have, as far as the source has said that.
    #[must_use]
    pub fn lag(&self) -> u64 {
        let position = self.position();
        self.head.load(Ordering::Acquire).saturating_sub(position)
    }

    /// Whether there is a connection.
    #[must_use]
    pub fn is_linked(&self) -> bool {
        self.links.load(Ordering::Acquire) > 0
    }

    /// Whether clients that read from a replica may read this: it is what the shard of the primary had at one
    /// moment, and that is not longer ago than `most`.
    #[must_use]
    pub fn is_current(&self, now: Monotonic, most: Duration) -> bool {
        let is_mixed = self.is_mixed.load(Ordering::Acquire);
        !is_mixed && self.age(now).is_some_and(|age| age <= most)
    }

    /// Whether it has everything up to the change `head`.
    fn has(&self, head: u64) -> bool {
        self.is_complete() && self.position() >= head
    }

    /// Whether it has had everything at some time since it has begun.
    fn is_complete(&self) -> bool {
        self.complete_at.load(Ordering::Acquire) > 0
    }
}

/// The copy that one node has of another one.
#[derive(Debug)]
pub struct NodeCopy {
    node: Box<str>,
    pairs: Pairs<PairCopy>,
    /// When something has come from the other node for the last time ([`to_time`]).
    heard_at: AtomicU64,
}

impl NodeCopy {
    fn new(node: &str, pairing: Pairing) -> Arc<Self> {
        Arc::new(NodeCopy {
            node: node.into(),
            pairs: Pairs::new(pairing),
            heard_at: AtomicU64::new(0),
        })
    }

    fn is(&self, node: &str, pairing: Pairing) -> bool {
        *self.node == *node && self.pairs.pairing() == pairing
    }

    /// The id of the other node: the replica that has this copy, or the primary that it is a copy of.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.node
    }

    /// How many shards both nodes have.
    #[must_use]
    pub fn pairing(&self) -> Pairing {
        self.pairs.pairing()
    }

    /// The part of the copy that the shard `target` makes of the shard `source`. They must have keys in common.
    #[must_use]
    pub fn pair(&self, source: u32, target: u32) -> &PairCopy {
        self.pairs.of(source, target)
    }

    /// The position of the whole copy: the sum of those of all shards of the source.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.pairs
            .by_source()
            .filter_map(|targets| targets.iter().map(PairCopy::position).min())
            .sum()
    }

    /// What the copy has of the other node. `None`: some part of it is not complete, or not from the same run of that
    /// node as the others.
    #[must_use]
    pub fn point(&self) -> Option<Point> {
        let run_of = |pair: &PairCopy| pair.run.load(Ordering::Acquire);
        let run = self.pairs.iter().next().map(run_of)?;
        let mut pairs = self.pairs.iter();
        let is_whole = pairs.all(|pair| pair.is_complete() && run_of(pair) == run);
        is_whole.then(|| Point {
            run,
            position: self.position(),
        })
    }

    /// How many changes the whole copy does not have, as far as the source has said that.
    #[must_use]
    pub fn lag(&self) -> u64 {
        self.pairs
            .by_source()
            .filter_map(|targets| targets.iter().map(PairCopy::lag).max())
            .sum()
    }

    /// How many of the changes up to these, one for each shard of the source, the copy does not have.
    #[must_use]
    pub fn missing(&self, heads: &[u64]) -> u64 {
        let shards = self.pairs.by_source().zip(heads);
        shards
            .filter_map(|(targets, head)| {
                let position = targets.iter().map(PairCopy::position).min()?;
                Some(head.saturating_sub(position))
            })
            .sum()
    }

    /// Whether the copy has everything up to these changes, one for each shard of the source.
    #[must_use]
    pub fn has(&self, heads: &[u64]) -> bool {
        let mut shards = self.pairs.by_source().zip(heads);
        shards.all(|(targets, &head)| targets.iter().all(|pair| pair.has(head)))
    }

    /// How long ago the copy had everything. `None`: some part of it is not complete yet.
    #[must_use]
    pub fn age(&self, now: Monotonic) -> Option<Duration> {
        let mut ages = self.pairs.iter().map(|pair| pair.age(now));
        ages.try_fold(Duration::ZERO, |oldest, age| Some(oldest.max(age?)))
    }

    /// Something has come from the other node.
    pub fn heard(&self, now: Monotonic) {
        self.heard_at.store(to_time(now), Ordering::Release);
    }

    /// How long nothing has come from the other node on any connection.
    #[must_use]
    pub fn silence(&self, now: Monotonic) -> Duration {
        // It is there because there was a connection, so something has come.
        time_since(&self.heard_at, now).unwrap_or_default()
    }

    /// Whether every part of it has a connection.
    #[must_use]
    pub fn is_linked(&self) -> bool {
        self.pairs.iter().all(PairCopy::is_linked)
    }
}

/// There is a connection for one part of a copy as long as this is there.
#[derive(Debug)]
pub struct Link {
    replication: Arc<Replication>,
    copy: Arc<NodeCopy>,
    /// This node makes the copy itself. Otherwise it is the one that has the data.
    is_own: bool,
    /// The two shards.
    source: u32,
    target: u32,
}

impl Link {
    /// See [`PairCopy::begin`]. The target has to say this before it removes anything.
    pub fn begin(&self) {
        self.copy.pair(self.source, self.target).begin();
        if self.is_own {
            // This comes last, so whoever sees the new number also sees that the copy is not complete.
            self.replication.begun.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Something has come from the other node.
    pub fn heard(&self, now: Monotonic) {
        self.copy.heard(now);
    }
}

impl Deref for Link {
    type Target = PairCopy;

    fn deref(&self) -> &PairCopy {
        self.copy.pair(self.source, self.target)
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        // Whoever makes a link has this lock, too.
        let mut replicas = lock(&self.replication.replicas);
        self.links.fetch_sub(1, Ordering::AcqRel);
        if !self.copy.pairs.iter().any(PairCopy::is_linked) {
            replicas.retain(|copy| !Arc::ptr_eq(copy, &self.copy));
        }
    }
}

/// The copy that a node has of its primary.
#[derive(Debug)]
struct Own {
    /// The number of the role in which that is so (`SlotMap::role`).
    role: u64,
    copy: Arc<NodeCopy>,
}

/// A node is at work as long as one of its shards has said so not longer ago than this. They do that ten times a second,
/// but with many busy clients it can take a while until it is their turn.
const AT_WORK: Duration = Duration::from_secs(1);

/// Nobody has counted the good replicas yet.
const NOT_COUNTED: usize = usize::MAX;

/// What [`Replication::hand_over`] is about.
#[derive(Debug)]
struct HandedOver {
    role: u64,
    to: Arc<str>,
}

/// What a node knows about its copies.
#[derive(Debug)]
pub struct Replication {
    run: u64,
    clock: SystemEnv,
    /// How many changes each shard has had.
    heads: Box<[OnceLock<Arc<AtomicU64>>]>,
    /// When a shard has last said that it is at work ([`to_time`]). 0: never.
    beat: AtomicU64,
    /// The copies of the replicas that have a connection. Whoever makes a [`Link`] of any kind has this lock.
    replicas: Mutex<Vec<Arc<NodeCopy>>>,
    /// The copy that this node has, or had in an earlier role. Every read on a replica looks at it.
    own: ArcSwapOption<Own>,
    /// See [`Self::begun`].
    begun: AtomicU64,
    /// See [`Self::good_replicas`]. [`NOT_COUNTED`] in the beginning.
    good_replicas: AtomicUsize,
    /// See [`Self::hand_over`].
    handed_over: ArcSwapOption<HandedOver>,
    /// How many there are who want this node to stop ([`Self::leave`]).
    leaving: AtomicUsize,
    /// How many clients wait in [`Self::wait_for_acks`].
    waiting: AtomicUsize,
    /// They wait for all changes up to this one, or an earlier one, for each shard.
    waited_for: Box<[AtomicU64]>,
    /// Another client waits.
    hurry: Notify,
    /// A replica has got something.
    acked: Notify,
}

impl Replication {
    /// For a node with so many shards. `run` is the number of this run of it ([`new_run`]).
    #[must_use]
    pub fn new(run: u64, shards: usize) -> Self {
        Replication {
            run,
            clock: SystemEnv::new(),
            heads: (0..shards).map(|_| OnceLock::new()).collect(),
            beat: AtomicU64::new(0),
            replicas: Mutex::default(),
            own: ArcSwapOption::empty(),
            begun: AtomicU64::new(0),
            good_replicas: AtomicUsize::new(NOT_COUNTED),
            handed_over: ArcSwapOption::empty(),
            leaving: AtomicUsize::new(0),
            waiting: AtomicUsize::new(0),
            waited_for: (0..shards).map(|_| AtomicU64::new(0)).collect(),
            hurry: Notify::new(),
            acked: Notify::new(),
        }
    }

    /// The number of this run of the node.
    #[must_use]
    pub fn run(&self) -> u64 {
        self.run
    }

    /// Everything that this node has now.
    #[must_use]
    pub fn point(&self) -> Point {
        Point {
            run: self.run,
            position: self.heads().iter().sum(),
        }
    }

    /// Whether all shards count their changes. They begin with that when they have loaded their data.
    #[must_use]
    pub fn has_all_heads(&self) -> bool {
        self.heads.iter().all(|head| head.get().is_some())
    }

    /// A shard says that it is at work `now`.
    pub fn beat(&self, now: Monotonic) {
        self.beat.store(to_time(now), Ordering::Release);
    }

    /// Whether this node is at work: all its shards have loaded their data, and one of them has said not long ago that
    /// it is at work. One is enough, because the replicas hear from a node, too, as long as one of its shards says
    /// something.
    #[must_use]
    pub fn is_at_work(&self, now: Monotonic) -> bool {
        let is_recent = time_since(&self.beat, now).is_some_and(|since| since <= AT_WORK);
        is_recent && self.has_all_heads()
    }

    /// The time, by the clock of everything in here.
    #[must_use]
    pub fn now(&self) -> Monotonic {
        self.clock.now()
    }

    /// This is where `shard` counts its changes (`ShardStore::changes`).
    pub fn set_head(&self, shard: usize, changes: Arc<AtomicU64>) {
        let _ = self.heads[shard].set(changes);
    }

    /// How many changes each shard has had.
    #[must_use]
    pub fn heads(&self) -> Vec<u64> {
        let heads = self.heads.iter().map(OnceLock::get);
        heads
            .map(|head| head.map_or(0, |head| head.load(Ordering::Acquire)))
            .collect()
    }

    /// The shard `target` of the replica `node` has connected with the shard `source` of this node.
    #[must_use]
    pub fn link_to_replica(
        self: &Arc<Self>,
        node: &str,
        pairing: Pairing,
        (source, target): (u32, u32),
    ) -> Link {
        let mut replicas = lock(&self.replicas);
        let known = replicas.iter().find(|copy| copy.is(node, pairing));
        let copy = known.cloned().unwrap_or_else(|| {
            // It has another number of shards now, so it was started again.
            replicas.retain(|copy| *copy.node != *node);
            let copy = NodeCopy::new(node, pairing);
            replicas.push(Arc::clone(&copy));
            copy
        });
        self.link(copy, false, (source, target))
    }

    /// The shard `target` of this node has connected with the shard `source` of its primary, the node `node`.
    ///
    /// `role` is the number that the slot map has for the time in which this node is a replica of that one
    /// (`SlotMap::role`). What it had of the same node in an earlier role is worth nothing: it may have been a
    /// primary itself since. `None` if that is over, because there was a connection in a later role.
    #[must_use]
    pub fn link_to_primary(
        self: &Arc<Self>,
        role: u64,
        node: &str,
        pairing: Pairing,
        (source, target): (u32, u32),
    ) -> Option<Link> {
        let _one_at_a_time = lock(&self.replicas);
        let own = self.own.load_full();
        let copy = match own.as_deref() {
            Some(own) if own.role > role => return None,
            Some(own) if own.role == role && own.copy.is(node, pairing) => Arc::clone(&own.copy),
            _ => {
                let copy = NodeCopy::new(node, pairing);
                self.own.store(Some(Arc::new(Own {
                    role,
                    copy: Arc::clone(&copy),
                })));
                copy
            }
        };
        Some(self.link(copy, true, (source, target)))
    }

    fn link(
        self: &Arc<Self>,
        copy: Arc<NodeCopy>,
        is_own: bool,
        (source, target): (u32, u32),
    ) -> Link {
        let pair = copy.pair(source, target);
        pair.links.fetch_add(1, Ordering::AcqRel);
        copy.heard(self.now());
        Link {
            replication: Arc::clone(self),
            copy,
            is_own,
            source,
            target,
        }
    }

    /// The copies of all replicas that have a connection.
    #[must_use]
    pub fn replicas(&self) -> Vec<Arc<NodeCopy>> {
        lock(&self.replicas).clone()
    }

    /// The same. The one that lacks the least comes first.
    #[must_use]
    pub fn nearest_replicas(&self) -> Vec<Arc<NodeCopy>> {
        let (heads, mut replicas) = (self.heads(), self.replicas());
        replicas.sort_by_cached_key(|copy| copy.missing(&heads));
        replicas
    }

    /// The copy that this node has of its primary in this role. `None`: it has not been connected with it yet.
    #[must_use]
    pub fn own(&self, role: u64) -> Option<Arc<NodeCopy>> {
        let own = self.own.load_full()?;
        (own.role == role).then(|| Arc::clone(&own.copy))
    }

    /// Whether clients may read the keys of `slot` from the copy that this node has of its primary in this role:
    /// it is not older than `most_age` ([`PairCopy::is_current`]), and as far as the primary has said, it does not
    /// lack more than `most_lag` changes. (0: that does not matter.)
    #[must_use]
    pub fn may_read(&self, role: u64, slot: u16, most_age: Duration, most_lag: u64) -> bool {
        let own = self.own.load();
        let Some(own) = own.as_deref().filter(|own| own.role == role) else {
            return false;
        };
        let (source, target) = own.copy.pairing().of_slot(slot);
        let pair = own.copy.pair(source, target);
        pair.is_current(self.now(), most_age) && (most_lag == 0 || pair.lag() <= most_lag)
    }

    /// Whether the copy that this node has begun to make of a primary, in this role or an earlier one, is not
    /// complete. As long as this node is a replica, what it has is worth nothing then.
    #[must_use]
    pub fn is_incomplete(&self) -> bool {
        let own = self.own.load();
        own.as_deref()
            .is_some_and(|own| own.copy.age(self.now()).is_none())
    }

    /// How many times a part of a copy of a primary has begun from scratch.
    ///
    /// This is for those who look at the data of all shards, one after the other. They ask for it first, then
    /// whether the copy is complete ([`Self::is_incomplete`]), and at the end for this once more. If the number is
    /// not the same, some of the data may have been missing when they looked.
    #[must_use]
    pub fn begun(&self) -> u64 {
        self.begun.load(Ordering::Acquire)
    }

    /// Count the replicas whose copy is not older than `most`. This has to be done once in a while.
    pub fn count_good_replicas(&self, now: Monotonic, most: Duration) {
        let replicas = lock(&self.replicas);
        let good = replicas
            .iter()
            .filter(|copy| copy.age(now).is_some_and(|age| age <= most));
        self.good_replicas.store(good.count(), Ordering::Release);
    }

    /// How many replicas there were the last time that they were counted ([`Self::count_good_replicas`]). `None` if
    /// nobody does that.
    #[must_use]
    pub fn good_replicas(&self) -> Option<usize> {
        let count = self.good_replicas.load(Ordering::Acquire);
        (count != NOT_COUNTED).then_some(count)
    }

    /// The replica `to` has everything that this node has written in the role with this number (`SlotMap::role_number`), and
    /// may have its place from now on. So this node must not do anything any more in this role.
    pub fn hand_over(&self, role: u64, to: &str) {
        let to = to.into();
        self.handed_over
            .store(Some(Arc::new(HandedOver { role, to })));
    }

    /// The replica has not got the place, and is not going to. So this node goes on in its role.
    pub fn keep_role(&self) {
        self.handed_over.store(None);
    }

    /// The replica to which this node has handed over what it had in the role with this number ([`Self::hand_over`]).
    #[must_use]
    pub fn successor(&self, role: u64) -> Option<Arc<str>> {
        let handed_over = self.handed_over.load();
        let its = handed_over.as_ref().filter(|its| its.role == role)?;
        Some(Arc::clone(&its.to))
    }

    /// This node is about to stop, until the answer is dropped.
    ///
    /// Its last snapshot may be there already. So from now on it says nothing any more about how far its copy is: others
    /// would count on that, also when this node is back. And it does not take the place of its primary on its own,
    /// which may have been stopped, too, but later, and with more in its last snapshot.
    #[must_use]
    pub fn leave(&self) -> Leaving<'_> {
        self.leaving.fetch_add(1, Ordering::SeqCst);
        Leaving(self)
    }

    /// Whether this node is about to stop ([`Self::leave`]).
    #[must_use]
    pub fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::SeqCst) > 0
    }

    /// How many replicas have everything that has changed by now.
    #[must_use]
    pub fn count_up_to_date(&self) -> usize {
        self.count_with(&self.heads())
    }

    /// How many replicas have everything up to these changes, one for each shard.
    fn count_with(&self, heads: &[u64]) -> usize {
        let replicas = lock(&self.replicas);
        replicas.iter().filter(|copy| copy.has(heads)).count()
    }

    /// Wait until some replicas have everything that has changed by now.
    #[must_use]
    pub fn wait_for_acks(&self) -> Waiter<'_> {
        let heads = self.heads();
        // Whoever is told to hurry must find the client that waits, and what for.
        for (waited_for, &head) in self.waited_for.iter().zip(&heads) {
            waited_for.fetch_max(head, Ordering::AcqRel);
        }
        self.waiting.fetch_add(1, Ordering::AcqRel);
        self.hurry.notify_waiters();
        Waiter {
            replication: self,
            heads,
        }
    }

    /// Whether a client may wait for a change of `shard` that is not among those up to `position`. Then a replica that
    /// has no more than those should get the rest at once.
    #[must_use]
    pub fn is_waited_for(&self, shard: usize, position: u64) -> bool {
        self.waiting.load(Ordering::Acquire) > 0
            && self.waited_for[shard].load(Ordering::Acquire) > position
    }

    /// Is over as soon as another client waits for replicas.
    pub fn hurry(&self) -> Notified<'_> {
        self.hurry.notified()
    }

    /// A replica has got something, or this node has another role now. Whoever waits for replicas looks again.
    pub fn tell_waiting(&self) {
        self.acked.notify_waiters();
    }
}

/// As long as this is there, the node is about to stop ([`Replication::leave`]).
#[derive(Debug)]
pub struct Leaving<'a>(&'a Replication);

impl Drop for Leaving<'_> {
    fn drop(&mut self) {
        self.0.leaving.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Somebody waits until replicas have everything that had changed when this was made.
#[derive(Debug)]
pub struct Waiter<'a> {
    replication: &'a Replication,
    heads: Vec<u64>,
}

impl Waiter<'_> {
    /// How many replicas have it.
    #[must_use]
    pub fn count(&self) -> usize {
        self.replication.count_with(&self.heads)
    }

    /// Whether the replica with this id has it.
    #[must_use]
    pub fn has_come_to(&self, node: &str) -> bool {
        let replicas = lock(&self.replication.replicas);
        let mut copies = replicas.iter().filter(|copy| copy.node() == node);
        copies.any(|copy| copy.has(&self.heads))
    }

    /// Is over as soon as somebody has said after this call that there is something to look at
    /// ([`Replication::tell_waiting`]). So this comes first, and then the look.
    pub fn news(&self) -> Notified<'_> {
        self.replication.acked.notified()
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.replication.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing in here can panic halfway.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Waker};

    const RUN: u64 = 7;

    fn at(millis: u64) -> Monotonic {
        Monotonic::from_since_origin(Duration::from_millis(millis))
    }

    fn pairing(sources: u32, targets: u32) -> Pairing {
        Pairing::new(sources, targets).unwrap()
    }

    /// A node with so many shards, which are at these changes.
    fn at_changes<const N: usize>(heads: [u64; N]) -> (Arc<Replication>, [Arc<AtomicU64>; N]) {
        let replication = Arc::new(Replication::new(RUN, N));
        let heads = heads.map(|head| Arc::new(AtomicU64::new(head)));
        for (shard, head) in heads.iter().enumerate() {
            replication.set_head(shard, Arc::clone(head));
        }
        (replication, heads)
    }

    fn is_over(wait: Notified<'_>) -> bool {
        let mut context = Context::from_waker(Waker::noop());
        pin!(wait).poll(&mut context).is_ready()
    }

    #[test]
    fn a_copy_is_as_good_as_its_worst_part() {
        // Shard 0 has keys for the shards 0 and 2, and shard 1 for the shards 1 and 3.
        let copy = NodeCopy::new("a", pairing(2, 4));
        let parts = [(0, 0), (0, 2), (1, 1), (1, 3)];
        for (i, (source, target)) in (0_u64..).zip(parts) {
            assert_eq!(copy.age(at(1000)), None);
            assert!(!copy.has(&[0, 0]));
            copy.pair(source, target).complete(100 + i, at(500 + i));
        }
        assert_eq!(copy.position(), 100 + 102);
        assert_eq!(copy.age(at(1000)), Some(Duration::from_millis(500)));
        assert_eq!(copy.lag(), 0);
        for (heads, missing) in [([100, 102], 0), ([101, 102], 1), ([0, 105], 3)] {
            assert_eq!(copy.has(&heads), missing == 0, "{heads:?}");
            assert_eq!(copy.missing(&heads), missing, "{heads:?}");
        }

        // The source has gone on.
        copy.pair(0, 0).set_head(130);
        copy.pair(0, 2).set_head(130);
        copy.pair(1, 3).set_head(104);
        assert_eq!(copy.lag(), 30 + 1);
        assert_eq!(copy.pair(0, 2).lag(), 29);

        // One part has to be copied again.
        copy.pair(1, 1).begin();
        assert_eq!((copy.age(at(1000)), copy.position()), (None, 100));
        assert!(!copy.has(&[0, 0]));
        assert_eq!(copy.missing(&[100, 102]), 102);
    }

    #[test]
    fn a_node_is_at_work_as_long_as_one_of_its_shards_says_so() {
        let node = Replication::new(RUN, 2);
        node.beat(at(0));
        node.set_head(0, Arc::default());
        assert!(!node.is_at_work(at(0)), "a shard still loads its data");
        node.set_head(1, Arc::default());
        for (time, is_at_work) in [(0, true), (1000, true), (1001, false)] {
            assert_eq!(node.is_at_work(at(time)), is_at_work, "{time}");
        }
        node.beat(at(5000));
        assert!(node.is_at_work(at(5001)));
        assert!(
            !at_changes([7]).0.is_at_work(at(0)),
            "no shard has said anything"
        );
    }

    #[test]
    fn a_later_run_has_a_greater_number() {
        let runs = [
            new_run(1_700_000_000_000, 0),
            new_run(1_700_000_000_000, u64::MAX),
            new_run(1_700_000_000_001, 0),
        ];
        assert!(runs.is_sorted_by(|a, b| a < b));
    }

    #[test]
    fn a_copy_is_one_of_a_single_run_of_the_other_node() {
        let copy = NodeCopy::new("a", pairing(1, 2));
        let [first, second] = [0, 1].map(|target| copy.pair(0, target));
        for (pair, position) in [(first, 5), (second, 4)] {
            assert_eq!(copy.point(), None);
            pair.set_run(RUN);
            pair.complete(position, at(0));
        }
        let point = |run, position| Some(Point { run, position });
        assert_eq!(copy.point(), point(RUN, 4));
        // What comes next does not take away what is there.
        first.set_head(9);
        first.is_getting_mixed();
        assert_eq!(copy.point(), point(RUN, 4));

        // The other node was started again, and this one copies it from scratch.
        first.begin();
        first.set_run(RUN + 1);
        assert_eq!(copy.point(), None);
        first.complete(3, at(1));
        assert_eq!(copy.point(), None);
        second.begin();
        second.set_run(RUN + 1);
        second.complete(2, at(1));
        assert_eq!(copy.point(), point(RUN + 1, 2));
    }

    #[test]
    fn a_node_has_what_all_its_shards_have() {
        let replication = Replication::new(RUN, 2);
        let heads = [3, 4].map(|head| Arc::new(AtomicU64::new(head)));
        for (shard, head) in heads.iter().enumerate() {
            assert!(!replication.has_all_heads());
            replication.set_head(shard, Arc::clone(head));
        }
        assert!(replication.has_all_heads());
        heads[1].fetch_add(1, Ordering::Release);
        let (run, position) = (RUN, 8);
        assert_eq!(replication.point(), Point { run, position });
    }

    #[test]
    fn clients_only_read_what_was_there_at_one_moment() {
        let pair = PairCopy::default();
        let most = Duration::from_secs(1);
        assert!(!pair.is_current(at(0), most), "there is no copy yet");
        pair.complete(5, at(0));
        assert!(pair.is_current(at(1000), most));
        assert!(!pair.is_current(at(1001), most), "that was too long ago");
        pair.is_getting_mixed();
        assert!(!pair.is_current(at(0), most));
        pair.complete(6, at(10));
        assert!(pair.is_current(at(10), most));
        pair.begin();
        assert!(!pair.is_current(at(10), most));
        assert_eq!((pair.position(), pair.lag()), (0, 0));
    }

    #[test]
    fn a_replica_is_there_as_long_as_it_has_a_connection() {
        let (replication, _) = at_changes([0, 0]);
        let nodes = || -> Vec<(String, u32)> {
            let replicas = replication.replicas();
            let node = |copy: &Arc<NodeCopy>| (copy.node().to_owned(), copy.pairing().targets());
            replicas.iter().map(node).collect()
        };
        let a0 = replication.link_to_replica("a", pairing(2, 2), (0, 0));
        assert!(!replication.replicas()[0].is_linked());
        let a1 = replication.link_to_replica("a", pairing(2, 2), (1, 1));
        let b0 = replication.link_to_replica("b", pairing(2, 1), (0, 0));
        assert_eq!(nodes(), [("a".to_owned(), 2), ("b".to_owned(), 1)]);
        assert!(replication.replicas()[0].is_linked());

        // Another connection takes the place of the first one before that is gone.
        a0.complete(7, at(0));
        let again = replication.link_to_replica("a", pairing(2, 2), (0, 0));
        drop(a0);
        assert!(again.is_linked());
        assert_eq!(again.position(), 7);
        drop(again);
        assert_eq!(nodes().len(), 2, "its other shard is still there");
        drop(a1);
        assert_eq!(nodes(), [("b".to_owned(), 1)]);

        // It was started again, with more shards. The first connection is not yet known to be broken.
        let b_later = replication.link_to_replica("b", pairing(2, 4), (0, 2));
        assert_eq!(nodes(), [("b".to_owned(), 4)]);
        drop(b0);
        assert_eq!(nodes(), [("b".to_owned(), 4)]);
        drop(b_later);
        assert!(nodes().is_empty());
    }

    #[test]
    fn what_a_replica_had_counts_only_in_the_same_role() {
        let (replication, _) = at_changes([0]);
        let link = |role, node, sources| {
            replication.link_to_primary(role, node, pairing(sources, 1), (0, 0))
        };
        assert!(replication.own(1).is_none());
        let first = link(1, "a", 1).unwrap();
        first.complete(9, at(0));
        drop(first);
        // The connection has broken. The copy is still there.
        let copy = replication.own(1).unwrap();
        assert_eq!((copy.node(), copy.position()), ("a", 9));
        assert!(!copy.is_linked());
        assert_eq!(link(1, "a", 1).unwrap().position(), 9);
        assert!(replication.own(2).is_none());

        // The primary has another number of shards now.
        let link_again = link(1, "a", 2).unwrap();
        assert_eq!(link_again.position(), 0);
        // This node was something else for a while.
        let later = link(3, "a", 2).unwrap();
        later.complete(4, at(0));
        assert!(replication.own(1).is_none());
        assert_eq!(replication.own(3).unwrap().pair(0, 0).position(), 4);
        // And whoever still thinks that it is not is too late.
        assert!(link(1, "a", 2).is_none());
        assert!(replication.own(3).is_some());
    }

    #[test]
    fn a_node_is_silent_if_nothing_comes_on_any_connection() {
        let copy = NodeCopy::new("a", pairing(2, 2));
        copy.heard(at(100));
        assert_eq!(copy.silence(at(400)), Duration::from_millis(300));
        copy.heard(at(350));
        assert_eq!(copy.silence(at(400)), Duration::from_millis(50));
        assert_eq!(copy.silence(at(300)), Duration::ZERO);
    }

    #[test]
    fn clients_read_a_key_if_its_part_of_the_copy_is_current() {
        let (replication, _) = at_changes([0]);
        let may_read = |role, slot, most_lag| {
            replication.may_read(role, slot, Duration::from_secs(1000), most_lag)
        };
        assert!(!may_read(1, 0, 0) && !replication.is_incomplete());
        // The primary has two shards: one with the even slots, and one with the odd ones.
        let links = [0, 1].map(|source| {
            let link = replication.link_to_primary(1, "a", pairing(2, 1), (source, 0));
            link.unwrap()
        });
        assert!(replication.is_incomplete());
        links[1].complete(7, replication.now());
        assert!(may_read(1, 5, 0) && !may_read(1, 4, 0));
        assert!(!may_read(2, 5, 0), "that is another role");
        assert!(replication.is_incomplete());
        links[0].complete(9, replication.now());
        assert!(may_read(1, 4, 0) && !replication.is_incomplete());

        links[0].set_head(12);
        assert!(may_read(1, 4, 0) && may_read(1, 4, 3) && !may_read(1, 4, 2));

        let begun = replication.begun();
        links[0].begin();
        assert_eq!(replication.begun(), begun + 1);
        assert!(replication.is_incomplete() && !may_read(1, 4, 0) && may_read(1, 5, 0));
    }

    #[test]
    fn only_replicas_with_a_fresh_copy_are_good() {
        let (replication, _) = at_changes([0, 0]);
        let most = Duration::from_secs(10);
        let count = |now| {
            replication.count_good_replicas(at(now), most);
            replication.good_replicas().unwrap()
        };
        assert_eq!(replication.good_replicas(), None);
        assert_eq!(count(0), 0);
        let a0 = replication.link_to_replica("a", pairing(2, 2), (0, 0));
        let a1 = replication.link_to_replica("a", pairing(2, 2), (1, 1));
        let b0 = replication.link_to_replica("b", pairing(2, 1), (0, 0));
        let b1 = replication.link_to_replica("b", pairing(2, 1), (1, 0));
        a0.complete(1, at(5000));
        assert_eq!(count(5000), 0, "only half of it");
        a1.complete(1, at(6000));
        assert_eq!(count(6000), 1);
        b0.complete(1, at(9000));
        b1.complete(1, at(9000));
        assert_eq!(count(15_000), 2);
        assert_eq!(count(15_001), 1);
        drop((b0, b1));
        assert_eq!(count(15_000), 1);
    }

    #[test]
    fn the_replica_that_lacks_the_least_comes_first() {
        let (replication, _heads) = at_changes([10, 20]);
        let links = [("a", [9, 18]), ("b", [10, 19]), ("c", [0, 20])];
        let links = links.map(|(node, positions)| {
            [0, 1].map(|shard| {
                let link = replication.link_to_replica(node, pairing(2, 2), (shard, shard));
                link.complete(positions[shard as usize], at(0));
                link
            })
        });
        let order = || {
            let nearest = replication.nearest_replicas();
            let nodes = nearest.iter().map(|copy| copy.node().to_owned());
            nodes.collect::<Vec<_>>()
        };
        assert_eq!(order(), ["b", "a", "c"]);
        links[2][0].complete(10, at(1));
        assert_eq!(order(), ["c", "b", "a"]);
    }

    #[test]
    fn whoever_waits_knows_how_many_have_what_there_was() {
        let (replication, heads) = at_changes([10, 20]);
        let links = ["a", "b"].map(|node| {
            [0, 1].map(|shard| replication.link_to_replica(node, pairing(2, 2), (shard, shard)))
        });
        for [first, second] in &links {
            first.complete(10, at(0));
            second.complete(19, at(0));
        }
        assert!(!replication.is_waited_for(1, 19));
        let hurry = replication.hurry();
        let waiter = replication.wait_for_acks();
        assert!(replication.is_waited_for(1, 19));
        assert!(!replication.is_waited_for(1, 20) && !replication.is_waited_for(0, 10));
        assert!(is_over(hurry), "those who send are told");
        assert_eq!(waiter.count(), 0);

        // What changes later does not matter.
        heads[0].store(11, Ordering::Release);
        let news = waiter.news();
        assert!(!is_over(waiter.news()));
        links[0][1].complete(20, at(0));
        replication.tell_waiting();
        assert!(is_over(news));
        assert_eq!(waiter.count(), 1);
        let has_it = ["a", "b", "c"].map(|node| waiter.has_come_to(node));
        assert_eq!(has_it, [true, false, false]);
        links[1][1].complete(21, at(0));
        assert_eq!(waiter.count(), 2);
        assert_eq!(replication.wait_for_acks().count(), 0);
        assert_eq!(replication.count_up_to_date(), 0);
        links[1][0].complete(11, at(0));
        assert_eq!(replication.count_up_to_date(), 1);
        assert!(replication.is_waited_for(1, 19));
        drop(waiter);
        assert!(!replication.is_waited_for(1, 19));
    }

    #[test]
    fn a_node_hands_over_one_role_and_not_the_next_one() {
        let (replication, _) = at_changes([0]);
        let successors = || [0, 2, 4].map(|role| replication.successor(role));
        assert_eq!(successors(), [None, None, None]);
        replication.hand_over(2, "a");
        assert_eq!(successors(), [None, Some("a".into()), None]);
        replication.keep_role();
        assert_eq!(successors(), [None, None, None]);
    }

    #[test]
    fn nobody_has_what_a_node_without_replicas_waits_for() {
        let (replication, _) = at_changes([0]);
        let waiter = replication.wait_for_acks();
        assert_eq!(waiter.count(), 0);
        // A replica that has not got anything yet has not even nothing.
        let link = replication.link_to_replica("a", pairing(1, 1), (0, 0));
        assert_eq!(waiter.count(), 0);
        link.complete(0, at(0));
        assert_eq!(waiter.count(), 1);
    }
}

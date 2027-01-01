// SPDX-License-Identifier: MIT OR Apache-2.0
//! What has changed in a shard since it had a little less of its primary.
//!
//! When a primary is gone, one of its replicas takes its place, and the others are replicas of that one from then on. All of
//! them have almost the same data already. So nobody begins from scratch: the two shards find out in which keys they can
//! differ, and the one that wants the copy only gets those ([`ironcache_repl::wire::Sends::Difference`]).
//!
//! **What a shard notes.** From the moment on that its copy is complete, it follows its own store
//! ([`ironcache_store::News`]). So it has the names of all keys that change here, whoever changes them: its primary, the next
//! one, or clients, if its node is a primary itself by now. Once in a while a new round of names begins, with a note of what
//! the shard has of its primary at this moment ([`Past`]).
//!
//! **What can be different.** Take two shards that were copies of the same one. Each of them looks for its last round that
//! began with no more than what the other shard had in the end ([`Past::is_within`]). The names in the rounds from there on,
//! those of both shards, are the answer. This is enough: look at the last change that both have got. Both rounds began no
//! later than that. Since then, both shards have got everything up to this change, and noted the keys. So if neither of them
//! has noted a key, both still have there what the primary had at the time of this change.
//!
//! For that, a shard has to note whatever its primary says about a key, even if this changes nothing here: a key may have
//! come and gone before this shard got anything of it, but the other one may have it ([`History::apply`]).
//!
//! **Phases.** A shard that goes on with another primary does not hear any more what happens at the one before. If it comes
//! back to that one later, it has a gap. So its rounds belong to phases, and what it says about itself, and what it looks
//! for, is always about one phase.
//!
//! **The old primary** is a replica now, if it still runs. The others have copies of it, so it is like one of them that has
//! everything up to its own last change. A new phase begins with that ([`History::was_primary`]). The other shard may lack
//! something of it. Then this one still knows which keys that are, because it has kept their names for its replicas until
//! then ([`super::source::changed_since`]).

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use ironcache_env::Monotonic;
use ironcache_repl::wire::{Change, Past};
use ironcache_storage::{Keyspace as _, Store as _, UnixMillis};
use ironcache_store::{BeginsWith, ChangedKeys, FollowerId, News};

use crate::serve::ShardStoreImpl;

/// A new round begins so long after the one before, if there is anything new.
const ROUND: Duration = Duration::from_millis(250);

/// So much memory a round takes, or a bit less, without any names and without what the shard has.
const ROOM: usize = 512;

/// Normally there are at least so many rounds: the last one has just begun, and another replica may be a moment behind.
const LEAST: usize = 3;

/// Whether so many rounds may take so many `bytes` of memory. The data of the shard takes `used` bytes.
fn is_too_much(rounds: usize, bytes: usize, used: u64) -> bool {
    let most = (used / 64).clamp(256 * 1024, 8 * 1024 * 1024) as usize;
    match rounds {
        0 | 1 => false,
        // There are very many names in a round if the primary could not be reached for a while.
        2..=LEAST => bytes > 4 * most,
        _ => bytes > most,
    }
}

thread_local! {
    /// That of this shard.
    static HISTORY: RefCell<History> = const { RefCell::new(History(None)) };
}

/// Do something with the history of this shard.
pub(super) fn with<T>(work: impl FnOnce(&mut History) -> T) -> T {
    HISTORY.with_borrow_mut(work)
}

/// What was new at a time: databases that were emptied, and then keys that have changed.
pub(super) type Changed = (Vec<u32>, Rc<ChangedKeys>);

/// What this shard has of the shards of its primary at the moment, for each of its streams.
#[derive(Clone)]
pub(super) struct Marks(Rc<[Cell<Option<Mark>>]>);

/// This shard has exactly what a shard of its primary had at some change.
#[derive(Clone, Copy)]
pub(super) struct Mark {
    /// The run of the primary.
    pub(super) run: u64,
    /// The number of its shard.
    pub(super) source: u32,
    pub(super) position: u64,
    /// There was no key with an earlier deadline. `None`: nobody knows that.
    pub(super) gone_before: Option<UnixMillis>,
}

impl Marks {
    /// So many shards of the primary have keys for this one.
    pub(super) fn new(streams: u32) -> Self {
        Marks((0..streams).map(|_| Cell::new(None)).collect())
    }

    /// `None`: what this shard has got with the stream `k` is not from one moment, or nobody knows from which.
    pub(super) fn set(&self, k: u32, mark: Option<Mark>) {
        if let Some(own) = self.0.get(k as usize) {
            own.set(mark);
        }
    }

    /// The primary has no key for this shard with an earlier deadline. `None`: nobody knows that at the moment.
    pub(super) fn gone_before(&self) -> Option<UnixMillis> {
        let all = self.0.iter().map(|mark| mark.get()?.gone_before);
        // `None` is less than any time.
        all.min().flatten()
    }

    /// What this shard has of its primary, if it has exactly that.
    pub(super) fn all(&self) -> Option<Past> {
        let all: Option<Vec<Mark>> = self.0.iter().map(Cell::get).collect();
        let all = all?;
        let run = all.first()?.run;
        // If the primary was started again, not all of them may be from the same one.
        let is_one = all.iter().all(|mark| mark.run == run);
        let shards = all.iter().map(|mark| (mark.source, mark.position));
        is_one.then(|| Past::new(run, shards.collect()))
    }
}

fn changes_of(store: &ShardStoreImpl) -> u64 {
    store.changes().load(Ordering::Relaxed)
}

/// What a shard has noted. There is nothing if it has not had a complete copy of anybody.
#[derive(Default)]
pub(super) struct History(Option<Noted>);

struct Noted {
    /// It hears of all changes in the store of this shard.
    follower: FollowerId,
    /// The number of the current phase.
    phase: u64,
    /// There is always one.
    rounds: VecDeque<Round>,
    /// About how much memory they take.
    bytes: usize,
    /// So many changes there had been in the store when the shard was complete for the last time. As long as there is no
    /// further one, it has exactly what the last round says.
    exact_at: u64,
}

struct Round {
    phase: u64,
    began: Monotonic,
    /// This is what the shard had of its primary when the round began, and nothing newer.
    had: Past,
    /// The shard has got at least this since.
    has: Past,
    changed: Vec<Changed>,
}

impl Round {
    fn new(phase: u64, began: Monotonic, had: &Past) -> Self {
        Round {
            phase,
            began,
            had: had.clone(),
            has: had.clone(),
            changed: Vec::new(),
        }
    }

    fn bytes(&self) -> usize {
        let names = self.changed.iter().map(|(_, changed)| changed.bytes());
        ROOM + self.had.bytes() + self.has.bytes() + names.sum::<usize>()
    }
}

impl History {
    /// The shard has got something from its primary. Now it has exactly what that one had at these changes.
    pub(super) fn complete(&mut self, store: &mut ShardStoreImpl, now: Monotonic, has: &Past) {
        let goes_on = |noted: &mut Noted| noted.complete(store, now, has);
        if self.0.as_mut().is_some_and(goes_on) {
            return;
        }
        // It begins only now, or there were too many names.
        self.forget(store);
        let first = Round::new(0, now, has);
        self.0 = Some(Noted {
            follower: store.follow(BeginsWith::Everything),
            phase: 0,
            bytes: first.bytes(),
            rounds: VecDeque::from([first]),
            exact_at: changes_of(store),
        });
    }

    /// The shard has got something from one shard of its primary, and is in the middle of something from another one. So this
    /// is no moment for a new round, but it can say that it has this.
    pub(super) fn reach(&mut self, mark: Mark) {
        let last = self.0.as_mut().and_then(|noted| noted.rounds.back_mut());
        if let Some(last) = last {
            last.has.reach(mark.run, mark.source, mark.position);
        }
    }

    /// This shard was one of a primary until now, and others have copies of it. It has exactly so much of itself.
    pub(super) fn was_primary(&mut self, store: &mut ShardStoreImpl, now: Monotonic, has: &Past) {
        self.end_phase();
        self.complete(store, now, has);
    }

    /// What this shard gets from now on is from somebody else.
    fn end_phase(&mut self) {
        if let Some(noted) = &mut self.0 {
            noted.phase += 1;
        }
    }

    /// Nobody needs it any more, or it is worth nothing: this shard begins from scratch.
    pub(super) fn forget(&mut self, store: &mut ShardStoreImpl) {
        if let Some(noted) = self.0.take() {
            store.unfollow(noted.follower);
        }
    }

    /// Do in `store` what has happened at the primary. `its` is true for the keys that this shard gets from the one that has
    /// said so. `is_alone`: that are all of them. The answer is `false` if this is about a few elements of a collection that is
    /// not the same here as there. Then this shard still has to get all of it, so it notes that it is different.
    pub(super) fn apply(
        &mut self,
        store: &mut ShardStoreImpl,
        change: Change,
        now: UnixMillis,
        its: impl Fn(&[u8]) -> bool,
        is_alone: bool,
    ) -> bool {
        match change {
            Change::Put(db, object) => {
                if its(&object.key) {
                    store.insert_object(db, object);
                }
            }
            Change::Gone(db, key) => {
                let is_new = its(&key) && !store.delete(db, &key, now);
                if let Some(noted) = self.0.as_ref().filter(|_| is_new) {
                    store.note_for(noted.follower, db, &key);
                }
            }
            Change::Emptied(db) if is_alone => {
                store.flush_db(db);
                // If there were only a few keys, the store has given their names. But others may have been here meanwhile.
                if let Some(noted) = &self.0 {
                    store.put_back(noted.follower, &[db], &ChangedKeys::default());
                }
            }
            Change::Emptied(db) => {
                store.remove_where(db, its);
                // There is no way to say that this goes for a part of the database only.
                self.forget(store);
            }
            Change::Part(db, part) => {
                let is_same = !its(part.key()) || part.apply(store, db);
                if let Some(noted) = self.0.as_ref().filter(|_| !is_same) {
                    store.note_for(noted.follower, db, part.key());
                }
                return is_same;
            }
        }
        true
    }

    /// So much this shard has got of its primary at least, or of the one before if it has not got everything from this one yet.
    pub(super) fn has(&self) -> Option<Past> {
        let last = self.0.as_ref()?.rounds.back()?;
        Some(last.has.clone())
    }

    /// The same if it is exactly what this shard has at the moment.
    pub(super) fn has_exactly(&self, store: &ShardStoreImpl) -> Option<Past> {
        let noted = self.0.as_ref()?;
        self.has().filter(|_| noted.exact_at == changes_of(store))
    }

    /// Another shard has so much of the same primary, and wants to go on with this one. The answer is what may be different
    /// there because it has changed here, and how much this shard has had of that primary. `None`: nobody knows that any more.
    pub(super) fn since(
        &mut self,
        store: &mut ShardStoreImpl,
        other: &Past,
    ) -> Option<(Vec<Changed>, Past)> {
        self.look_back(store, |round, _| round.had.is_within(other))
    }

    /// From now on this shard gets everything from another one, which has had so much of the same primary. The answer is the
    /// keys that may be different there because they have changed here. If these notes do not say it, somebody else may know
    /// it (`known`). `None`: nobody does. `is_same`: the other one is this primary itself, so this shard goes on with whom it
    /// was with, and misses nothing of what happens there.
    pub(super) fn go_on(
        &mut self,
        store: &mut ShardStoreImpl,
        other: &Past,
        is_same: bool,
        known: impl FnOnce(&mut ShardStoreImpl) -> Option<Vec<Changed>>,
    ) -> Option<Vec<Rc<ChangedKeys>>> {
        // What this shard has said about itself is from the last phase.
        let is_it = |round: &Round, last: u64| round.phase == last && round.had.is_within(other);
        let own = self.look_back(store, is_it);
        let changed = own.map(|(changed, _)| changed).or_else(|| known(store))?;
        // If a database was emptied here, nobody has a list of what the other shard may still have there.
        let keys = |(emptied, keys): Changed| emptied.is_empty().then_some(keys);
        let changed = changed.into_iter().map(keys).collect::<Option<_>>()?;
        if !is_same {
            self.end_phase();
        }
        Some(changed)
    }

    /// What has changed since the beginning of the last round that `is_it`, given the number of the phase of the very last one.
    /// And what the shard had at the end of the phase of that round.
    fn look_back(
        &mut self,
        store: &mut ShardStoreImpl,
        is_it: impl Fn(&Round, u64) -> bool,
    ) -> Option<(Vec<Changed>, Past)> {
        if !self.0.as_mut()?.take_news(store) {
            self.forget(store);
        }
        let rounds = &self.0.as_ref()?.rounds;
        let last = rounds.back()?.phase;
        let first = rounds.iter().rposition(|round| is_it(round, last))?;
        let from_there = || rounds.iter().skip(first);
        let its_phase = from_there().take_while(|round| round.phase == rounds[first].phase);
        let has = its_phase.last()?.has.clone();
        let changed = from_there().flat_map(|round| round.changed.iter().cloned());
        Some((changed.collect(), has))
    }
}

impl Noted {
    /// See [`History::complete`]. Whether this knows about everything that has changed.
    fn complete(&mut self, store: &mut ShardStoreImpl, now: Monotonic, has: &Past) -> bool {
        self.exact_at = changes_of(store);
        let phase = self.phase;
        if let Some(last) = self.rounds.back_mut().filter(|last| last.phase == phase) {
            last.has.clone_from(has);
            let is_new = now.saturating_duration_since(last.began) < ROUND;
            if is_new || last.had == *has {
                return true;
            }
        }
        if !self.take_news(store) {
            return false;
        }
        let next = Round::new(phase, now, has);
        self.bytes += next.bytes();
        self.rounds.push_back(next);
        let used = store.used_memory();
        while is_too_much(self.rounds.len(), self.bytes, used) {
            let first = self.rounds.pop_front();
            self.bytes -= first.map_or(0, |first| first.bytes());
        }
        true
    }

    /// What is new belongs to the last round. `false`: there were too many names to remember them.
    fn take_news(&mut self, store: &mut ShardStoreImpl) -> bool {
        let Some(News {
            emptied,
            table: None,
            changed,
        }) = store.take_news(self.follower)
        else {
            return false;
        };
        let is_any = !emptied.is_empty() || !changed.is_empty();
        if let Some(last) = self.rounds.back_mut().filter(|_| is_any) {
            self.bytes += changed.bytes();
            last.changed.push((emptied, Rc::new(changed)));
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::super::Own;
    use super::*;
    use crate::serve::fresh_shard_store;
    use crate::test_shard::{Contents, contents_at};
    use ironcache_env::{Rng as _, SplitMix64};
    use ironcache_protocol::key_slot;
    use ironcache_repl::pairing::Pairing;
    use ironcache_repl::wire::{self, Decoder, Message};
    use ironcache_storage::{
        EncodingThresholds, ExpireWrite, NewValueOwned, RmwAction, RmwEntry, RmwStep,
    };
    use ironcache_store::{ChangedKey, Elements, KvObj, Wanted};
    use std::mem::{replace, take};

    const NOW: UnixMillis = UnixMillis(0);
    const DATABASES: u32 = 2;

    /// A made-up node, and one of its shards.
    struct Node {
        run: u64,
        shards: Vec<Shard>,
        /// What they have saved for the last time.
        saved: Vec<Saved>,
    }

    struct Shard {
        store: ShardStoreImpl,
        history: History,
        marks: Marks,
        /// If the node is a replica: one for each shard of the primary that has keys for this one.
        streams: Vec<Stream>,
        /// If it was a primary until now: these were the streams of the others.
        known: Vec<Known>,
    }

    /// The data, and what it is ([`super::super::what_a_shard_has`]).
    struct Saved {
        store: ShardStoreImpl,
        past: Option<Past>,
    }

    fn copy_of(store: &ShardStoreImpl) -> ShardStoreImpl {
        let mut copy = fresh_shard_store(DATABASES, "noeviction");
        for (db, entry) in store.entries() {
            copy.insert_object(db, entry.to_kvobj());
        }
        copy
    }

    #[derive(Default)]
    struct Stream {
        /// What the primary knows about this one, as long as it does.
        follower: Option<FollowerId>,
        /// This was on its way when the connection broke, or it has arrived, but the primary has not heard of that.
        on_its_way: Vec<Changed>,
        /// Something has arrived as a whole. The primary knows that this one has everything up to this change.
        done: Option<u64>,
        is_connected: bool,
        /// The node was started again since then, so it knows nothing of all this.
        is_forgotten: bool,
    }

    /// See [`super::super::source::changed_since`].
    struct Known {
        node: usize,
        shard: u32,
        stream: Stream,
    }

    impl Node {
        fn new(run: u64, shards: u64) -> Self {
            let shard = |_| Shard {
                store: fresh_shard_store(DATABASES, "noeviction"),
                history: History::default(),
                marks: Marks::new(0),
                streams: Vec::new(),
                known: Vec::new(),
            };
            let shards: Vec<Shard> = (0..shards).map(shard).collect();
            let nothing = |shard: &Shard| Saved {
                store: copy_of(&shard.store),
                past: None,
            };
            Node {
                run,
                saved: shards.iter().map(nothing).collect(),
                shards,
            }
        }

        fn count(&self) -> u32 {
            self.shards.len() as u32
        }

        /// The shard that has this key.
        fn shard_of(&mut self, key: &[u8]) -> &mut Shard {
            let shard = u32::from(key_slot(key)) % self.count();
            &mut self.shards[shard as usize]
        }

        /// From now on it is a replica of a node with so many shards. See also [`super::super::control::run`].
        fn copies(&mut self, sources: u32, now: Monotonic) {
            let pairing = Pairing::new(sources, self.count()).unwrap();
            for (index, shard) in (0..).zip(&mut self.shards) {
                if !shard.known.is_empty() {
                    let own = Own {
                        run: self.run,
                        index,
                    };
                    let has = own.now(&shard.store);
                    shard.history.was_primary(&mut shard.store, now, &has);
                }
                shard.marks = Marks::new(pairing.sources_of_each());
                shard.streams.clear();
                let streams = 0..pairing.sources_of_each();
                shard.streams.extend(streams.map(|_| Stream::default()));
            }
        }

        /// Whether it has everything, so that it can take the place of its primary.
        fn is_complete(&self) -> bool {
            let mut streams = self.shards.iter().flat_map(|shard| &shard.streams);
            streams.all(|stream| stream.done.is_some() && !stream.is_forgotten)
        }
    }

    /// The stream `k` of the shard `target`, and at its other end the shard `source`.
    #[derive(Clone, Copy)]
    struct Place {
        pairing: Pairing,
        source: u32,
        target: u32,
        k: u32,
    }

    impl Place {
        fn is_alone(self) -> bool {
            self.pairing.sources_of_each() == 1
        }

        /// Whether both shards have this key.
        fn has(self, key: &[u8]) -> bool {
            self.pairing.of_slot(key_slot(key)) == (self.source, self.target)
        }

        /// What a shard has of the keys that both have, without the fields whose time is up.
        fn of(self, store: &ShardStoreImpl, now: UnixMillis) -> Contents {
            let mut contents = contents_at(store, now);
            contents.retain(|(_, key), _| self.has(key));
            contents
        }
    }

    struct Cluster {
        nodes: Vec<Node>,
        primary: usize,
        /// These have no contact with the others, and may still think that they are the primary.
        away: Vec<usize>,
        now: Monotonic,
        random: SplitMix64,
        next: u64,
        /// Whether clients empty databases.
        may_flush: bool,
        /// Whether nodes are started again.
        may_restart: bool,
        /// How often a shard has gone on with what it had, and how often it began from scratch although it had something.
        kept: usize,
        begun: usize,
        /// How often it has got only a few elements of a hash, and of a list.
        parts: [usize; 2],
    }

    impl Cluster {
        fn new(seed: u64, may_flush: bool) -> Self {
            let mut random = SplitMix64::new(seed);
            let shards = [(); 4].map(|()| 1 + random.gen_below(3));
            Cluster {
                random,
                may_flush,
                ..Cluster::of(shards)
            }
        }

        /// The nodes have so many shards. The first one is the primary.
        fn of(shards: [u64; 4]) -> Self {
            let nodes = (1..).zip(shards);
            let mut nodes: Vec<Node> = nodes.map(|(run, shards)| Node::new(run, shards)).collect();
            let sources = nodes[0].count();
            for node in &mut nodes[1..] {
                node.copies(sources, Monotonic::ZERO);
            }
            Cluster {
                nodes,
                primary: 0,
                away: Vec::new(),
                now: Monotonic::ZERO,
                random: SplitMix64::new(0),
                next: 10,
                may_flush: false,
                may_restart: false,
                kept: 0,
                begun: 0,
                parts: [0; 2],
            }
        }

        fn below(&mut self, limit: usize) -> usize {
            self.random.gen_below(limit as u64) as usize
        }

        fn number(&mut self) -> u64 {
            self.next += 1;
            self.next
        }

        /// A client of this node does something.
        fn write(&mut self, node: usize) {
            match self.below(12) {
                0..4 => return self.write_field(node),
                4..6 => return self.write_to_list(node),
                _ => {}
            }
            let key = self.below(30).to_string();
            let key = key.as_bytes();
            let kinds = if self.may_flush { 100 } else { 98 };
            let (db, what) = (self.below(4) as u32 / 3, self.below(kinds));
            let value = self.number().to_string();
            let node = &mut self.nodes[node];
            let store = &mut node.shard_of(key).store;
            let object = KvObj::from_bytes(key, value.as_bytes(), None);
            match what {
                0..60 => store.insert_object(db, object),
                60..80 => drop(store.delete(db, key, NOW)),
                80..98 => {
                    store.insert_object(db, object);
                    store.delete(db, key, NOW);
                }
                _ => {
                    for shard in &mut node.shards {
                        shard.store.flush_db(db);
                    }
                }
            }
        }

        /// A client of this node does something to a field of a large hash, or only reads it.
        fn write_field(&mut self, node: usize) {
            let [key, field] = [6, 20].map(|limit| self.below(limit).to_string().into_bytes());
            let (what, life, most) = (self.below(8), self.below(5_000), self.below(3));
            // With twenty of these, it is large.
            let value = format!("{:060}", self.number());
            let now = time(self.now);
            let store = &mut self.nodes[node].shard_of(&key).store;
            store.rmw_mut(0, &key, NOW, |entry| {
                let action = if let RmwEntry::OccupiedMut(mut entry) = entry {
                    entry.as_hash_mut().map_or(RmwAction::Delete, |hash| {
                        let mut expired = hash.reap_expired_fields(now, most);
                        if hash.field_ttl(&field).is_some_and(|at| at <= now) {
                            hash.del(&field);
                            expired += 1;
                        }
                        let has_changed = match what {
                            0..2 => hash.del(&field),
                            2..4 => false,
                            _ => {
                                hash.set(&field, value.as_bytes(), &EncodingThresholds::defaults());
                                if what > 5 {
                                    hash.set_field_ttl(&field, UnixMillis(now.0 + life as u64));
                                }
                                true
                            }
                        };
                        match (has_changed, expired) {
                            (true, _) => RmwAction::Mutated,
                            (false, 0) => RmwAction::Keep,
                            (false, _) => RmwAction::Tidied,
                        }
                    })
                } else {
                    let fields = (0..20).map(|field: u32| field.to_string().into_bytes());
                    let fields = fields.map(|field| (field, value.clone().into_bytes()));
                    RmwAction::Insert(NewValueOwned::hash(fields.collect()))
                };
                RmwStep {
                    action,
                    expire: ExpireWrite::Unchanged,
                    reply: (),
                }
            });
        }

        /// A client of this node does something to a large list.
        fn write_to_list(&mut self, node: usize) {
            let key = format!("list:{}", self.below(4)).into_bytes();
            let (what, count) = (self.below(8), self.below(4) as i64);
            let element = format!("{:060}", self.number()).into_bytes();
            let store = &mut self.nodes[node].shard_of(&key).store;
            let limits = &EncodingThresholds::defaults();
            store.rmw_mut(0, &key, NOW, |entry| {
                let action = if let RmwEntry::OccupiedMut(mut entry) = entry {
                    entry.as_list_mut().map_or(RmwAction::Delete, |list| {
                        match what {
                            0..3 => list.push_front(&element, limits),
                            3..6 => list.push_back(&element, limits),
                            6 => drop(list.set(count, &element, limits)),
                            _ => list.trim(count, -2, limits),
                        }
                        RmwAction::Mutated
                    })
                } else {
                    RmwAction::Insert(NewValueOwned::list(vec![element; 20]))
                };
                RmwStep {
                    action,
                    expire: ExpireWrite::Unchanged,
                    reply: (),
                }
            });
        }

        fn replicas(&self) -> Vec<usize> {
            let is_one = |node: &usize| *node != self.primary && !self.away.contains(node);
            (0..self.nodes.len()).filter(is_one).collect()
        }

        /// All streams of this replica.
        fn places(&self, node: usize) -> Vec<Place> {
            let (targets, sources) = (self.nodes[node].count(), self.nodes[self.primary].count());
            let pairing = Pairing::new(sources, targets).unwrap();
            let of_shard = |target| {
                (0..pairing.sources_of_each()).map(move |k| Place {
                    pairing,
                    source: pairing.source(target, k).unwrap(),
                    target,
                    k,
                })
            };
            (0..targets).flat_map(of_shard).collect()
        }

        /// This stream of the replica gets what is new. `is_whole`: or only a part of it, and then the connection breaks.
        fn unit(&mut self, node: usize, place: Place, is_whole: bool) {
            let Place {
                source, target, k, ..
            } = place;
            // Both at once.
            let mut to = replace(&mut self.nodes[node], Node::new(0, 0));
            let primary = &mut self.nodes[self.primary];
            let from = &mut primary.shards[source as usize];
            let shard = &mut to.shards[target as usize];
            if !shard.streams[k as usize].is_connected {
                match connect((self.primary, primary.run, from), (to.run, shard), place) {
                    Some(true) => self.kept += 1,
                    Some(false) => self.begun += 1,
                    None => {}
                }
            }
            let changes = shard.streams[k as usize].news(from, time(self.now));
            let count = changes.len();
            let part = if is_whole {
                count
            } else {
                self.random.gen_below(count as u64 + 1) as usize
            };
            if part > 0 {
                shard.marks.set(k, None);
            }
            for change in changes.into_iter().take(part) {
                if let Change::Part(_, part) = &change {
                    self.parts[usize::from(part.key().starts_with(b"list"))] += 1;
                }
                let (store, its) = (&mut shard.store, |key: &[u8]| place.has(key));
                let history = &mut shard.history;
                assert!(history.apply(store, change, NOW, its, place.is_alone()));
            }
            let stream = &mut shard.streams[k as usize];
            if is_whole {
                let (run, position) = (primary.run, from.store.changes());
                let position = position.load(Ordering::Relaxed);
                // Then the connection breaks before the primary has heard of it.
                stream.is_connected = stream.done.is_none() || self.random.gen_below(8) > 0;
                if stream.is_connected {
                    stream.done = Some(position);
                    stream.on_its_way.clear();
                }
                let mark = Mark {
                    run,
                    source,
                    position,
                    gone_before: None,
                };
                shard.marks.set(k, Some(mark));
                if let Some(has) = shard.marks.all() {
                    shard.history.complete(&mut shard.store, self.now, &has);
                    shard.known.clear();
                } else {
                    shard.history.reach(mark);
                }
                let time = time(self.now);
                assert_eq!(place.of(&shard.store, time), place.of(&from.store, time));
            } else {
                stream.is_connected = false;
            }
            self.nodes[node] = to;
        }

        /// This replica gets everything that is new. That is enough for a new round.
        fn copy(&mut self, node: usize) {
            self.now = self.now.saturating_add(ROUND);
            for place in self.places(node) {
                self.unit(node, place, true);
            }
        }

        /// The primary is gone, and this replica takes its place.
        fn fail_over(&mut self, node: usize) {
            let before = replace(&mut self.primary, node);
            self.away.push(before);
            // It is not a copy any more, and the others are strangers to it. The one before still knows them.
            let sources = self.nodes[node].count();
            for replica in 0..self.nodes.len() {
                let count = self.nodes[replica].count();
                let pairing = Pairing::new(self.nodes[before].count(), count).unwrap();
                for shard in 0..count {
                    let streams = take(&mut self.nodes[replica].shards[shard as usize].streams);
                    for (k, stream) in (0..).zip(streams) {
                        if stream.follower.is_none() {
                            continue;
                        }
                        let source = pairing.source(shard, k).unwrap();
                        let known = &mut self.nodes[before].shards[source as usize].known;
                        known.push(Known {
                            node: replica,
                            shard,
                            stream,
                        });
                    }
                }
                if replica != node && !self.away.contains(&replica) {
                    self.nodes[replica].copies(sources, self.now);
                }
            }
        }

        /// The node saves what it has ([`super::super::what_a_shard_has`]).
        fn save(&mut self, node: usize) {
            // Whether others have copies of its shards, or want them.
            let mut is_copied = vec![false; self.nodes[node].shards.len()];
            for replica in self.replicas().into_iter().filter(|_| node == self.primary) {
                for place in self.places(replica) {
                    let shard = &self.nodes[replica].shards[place.target as usize];
                    let is_one = shard.streams[place.k as usize].follower.is_some();
                    is_copied[place.source as usize] |= is_one;
                }
            }
            let Node { run, shards, saved } = &mut self.nodes[node];
            for (index, shard) in shards.iter().enumerate() {
                let own = Own {
                    run: *run,
                    index: index as u32,
                };
                let has_copies = is_copied[index] || !shard.known.is_empty();
                saved[index] = Saved {
                    store: copy_of(&shard.store),
                    past: if has_copies {
                        Some(own.now(&shard.store))
                    } else {
                        shard.history.has_exactly(&shard.store)
                    },
                };
            }
        }

        /// The node ends, and is started again with what it has saved.
        fn restart(&mut self, node: usize) {
            // Then nobody knows any more how far its replicas are.
            for replica in self.replicas().into_iter().filter(|_| node == self.primary) {
                for shard in &mut self.nodes[replica].shards {
                    shard.streams.fill_with(Stream::default);
                }
            }
            let run = self.number();
            let node = &mut self.nodes[node];
            node.run = run;
            for (shard, saved) in node.shards.iter_mut().zip(&node.saved) {
                shard.store = copy_of(&saved.store);
                shard.history = History::default();
                if let Some(past) = &saved.past {
                    let (store, history) = (&mut shard.store, &mut shard.history);
                    history.complete(store, self.now, past);
                }
                shard.marks = Marks::new(shard.streams.len() as u32);
                shard.known.clear();
                for stream in &mut shard.streams {
                    (stream.is_connected, stream.is_forgotten) = (false, true);
                }
            }
        }

        /// The node comes back, with what it had, or without anything.
        fn comes_back(&mut self, node: usize, has_all: bool) {
            self.away.retain(|&away| away != node);
            if !has_all {
                let (run, count) = (self.number(), self.nodes[node].count());
                self.nodes[node] = Node::new(run, count.into());
            }
            let sources = self.nodes[self.primary].count();
            self.nodes[node].copies(sources, self.now);
        }

        /// Anything happens.
        fn step(&mut self) {
            let pause = Duration::from_millis(self.random.gen_below(200));
            self.now = self.now.saturating_add(pause);
            if self.may_restart && self.below(20) == 0 {
                let node = self.below(self.nodes.len());
                let what = self.below(3);
                if what > 0 {
                    self.save(node);
                }
                if what < 2 {
                    self.restart(node);
                }
                return;
            }
            let what = self.below(100);
            if what < 40 {
                self.write(self.primary);
                return;
            }
            if let Some(&away) = self.away.first() {
                match what {
                    40..45 => return self.write(away),
                    45..48 => {
                        let has_all = self.below(3) > 0;
                        return self.comes_back(away, has_all);
                    }
                    _ => {}
                }
            }
            let replicas = self.replicas();
            if replicas.is_empty() {
                return;
            }
            let any = self.below(replicas.len());
            let replica = replicas[any];
            if what < 98 {
                let (places, is_whole) = (self.places(replica), self.below(4) > 0);
                let place = places[self.below(places.len())];
                self.unit(replica, place, is_whole);
            } else if self.nodes[replica].is_complete() || self.below(8) == 0 {
                // Somebody may give it the place although it lacks something.
                self.fail_over(replica);
            }
        }

        /// Clients write, and the replicas get that. In the end, any of them may lack something.
        fn go_on(&mut self) {
            // So whatever one of them has at the beginning of its notes, all others have it before the next failover.
            for _ in 0..2 {
                for replica in self.replicas() {
                    for place in self.places(replica) {
                        self.write(self.primary);
                        self.unit(replica, place, true);
                    }
                }
            }
            let replicas = self.replicas();
            for _ in 0..self.below(100) {
                let pause = Duration::from_millis(self.random.gen_below(200));
                self.now = self.now.saturating_add(pause);
                self.write(self.primary);
                let replica = replicas[self.below(replicas.len())];
                let places = self.places(replica);
                let (place, is_whole) = (places[self.below(places.len())], self.below(4) > 0);
                self.unit(replica, place, is_whole);
            }
        }
    }

    /// What the clock of a client says at this moment.
    fn time(now: Monotonic) -> UnixMillis {
        let since = now.saturating_duration_since(Monotonic::ZERO);
        UnixMillis(since.as_millis() as u64)
    }

    /// What [`super::super::source`] and [`super::super::target`] do when there is a connection from a shard of the node with
    /// the number `node` to one of a node with this `run`. Whether that one goes on with what it has. `None`: that was
    /// clear, because the two know each other, or because it had nothing.
    fn connect(
        (node, from_run, from): (usize, u64, &mut Shard),
        (run, shard): (u64, &mut Shard),
        place: Place,
    ) -> Option<bool> {
        let Shard {
            store,
            history,
            marks,
            streams,
            known,
        } = shard;
        let stream = &mut streams[place.k as usize];
        let can_go_on = stream.done.is_some() && !stream.is_forgotten;
        if let Some(follower) = stream.follower.filter(|_| can_go_on) {
            for (emptied, changed) in stream.on_its_way.drain(..) {
                from.store.put_back(follower, &emptied, &changed);
            }
            stream.is_connected = true;
            return None;
        }
        let connected = Stream {
            is_connected: true,
            ..Stream::default()
        };
        let mut earlier = replace(stream, connected);
        let wanted = || Wanted::new(move |key| place.has(key));
        let past = history.has();
        let since = past.as_ref().and_then(|past| {
            let own = Own {
                run: from_run,
                index: place.source,
            };
            let done = earlier.done.filter(|&done| own.at(done).is_within(past));
            let known = done.and_then(|_| earlier.changed(&mut from.store));
            let known = known.map(|changed| (changed, own.now(&from.store)));
            known.or_else(|| from.history.since(&mut from.store, past))
        });
        if let Some(follower) = earlier.follower {
            from.store.unfollow(follower);
        }
        if let Some((changed, has)) = since {
            let is_same = has.run() == from_run;
            let is_it = |known: &&mut Known| {
                let its = |done| Past::new(run, vec![(place.target, done)]);
                let its = known.stream.done.map(its);
                (known.node, known.shard) == (node, place.source)
                    && its.is_some_and(|its| its.is_within(&has))
            };
            let known = |store: &mut _| known.iter_mut().find(is_it)?.stream.changed(store);
            if let Some(names) = history.go_on(store, &has, is_same, known) {
                marks.set(place.k, None);
                let begins_with = BeginsWith::Everything;
                let follower = from.store.follow_some(begins_with, wanted());
                for (emptied, changed) in changed {
                    from.store.put_back(follower, &emptied, &changed);
                }
                for (db, key) in names.iter().flat_map(|keys| keys.iter()) {
                    from.store.note_for(follower, db, key);
                }
                from.store.follow_elements(follower);
                stream.follower = Some(follower);
                return Some(true);
            }
        }
        marks.set(place.k, None);
        history.forget(store);
        known.clear();
        for db in 0..DATABASES {
            if place.is_alone() {
                store.flush_db(db);
            } else {
                store.remove_where(db, |key| place.has(key));
            }
        }
        let follower = from.store.follow_some(BeginsWith::Nothing, wanted());
        from.store.follow_elements(follower);
        stream.follower = Some(follower);
        past.map(|_| false)
    }

    impl Stream {
        /// Everything that is new.
        fn news(&mut self, from: &mut Shard, now: UnixMillis) -> Vec<Change> {
            let mut decoder = Decoder::default();
            let out = decoder.room();
            loop {
                let news = from.store.take_news(self.follower.unwrap()).unwrap();
                news.emptied.iter().for_each(|&db| wire::emptied(out, db));
                let is_all = news.table.is_none();
                if let Some(table) = news.table {
                    for entry in table.entries() {
                        wire::put(out, table.db(), entry).unwrap();
                    }
                }
                for ChangedKey { db, key, elements } in news.changed.with_elements() {
                    match (from.store.peek(db, key), elements) {
                        (Some(entry), Some(Elements::Named(of))) => {
                            wire::part(out, db, entry, of.names(), now).unwrap();
                        }
                        (Some(entry), Some(Elements::List(kept))) => {
                            wire::part_of_list(out, db, entry, kept).unwrap();
                        }
                        (Some(entry), None) => wire::put(out, db, entry).unwrap(),
                        (None, _) => wire::gone(out, db, key),
                    }
                }
                self.on_its_way.push((news.emptied, Rc::new(news.changed)));
                if is_all {
                    break;
                }
            }
            let next = || match decoder.message().unwrap()? {
                Message::Change(change) => Some(change),
                other => panic!("{other:?}"),
            };
            std::iter::from_fn(next).collect()
        }

        /// What has changed since the primary has heard from this one.
        fn changed(&mut self, from: &mut ShardStoreImpl) -> Option<Vec<Changed>> {
            let news = from.take_news(self.follower?)?;
            assert!(news.table.is_none());
            self.on_its_way.push((news.emptied, Rc::new(news.changed)));
            Some(self.on_its_way.clone())
        }
    }

    #[test]
    fn a_key_is_only_gone_when_it_is_gone_at_all_shards_of_the_primary() {
        let marks = Marks::new(2);
        let says = |source, before: Option<u64>| {
            let mark = Mark {
                run: 1,
                source,
                position: 1,
                gone_before: before.map(UnixMillis),
            };
            marks.set(source, Some(mark));
            marks.gone_before().map(|UnixMillis(before)| before)
        };
        assert_eq!(says(1, Some(50)), None, "the other one has said nothing");
        assert_eq!(says(0, Some(30)), Some(30));
        assert_eq!(says(0, Some(70)), Some(50));
        assert_eq!(says(1, None), None);
        // The clock of the primary was set back.
        assert_eq!(says(1, Some(20)), Some(20));
        // Something new has come from there, but not all of it.
        marks.set(0, None);
        assert_eq!(marks.gone_before(), None);
    }

    #[test]
    fn what_a_shard_has_is_from_one_run_of_its_primary() {
        let marks = Marks::new(2);
        let position = 5;
        let mark = |run, source| {
            Some(Mark {
                run,
                source,
                position,
                gone_before: None,
            })
        };
        marks.set(0, mark(1, 0));
        assert_eq!(marks.all(), None);
        marks.set(1, mark(2, 1));
        assert_eq!(marks.all(), None);
        marks.set(0, mark(2, 0));
        let both = Past::new(2, vec![(0, position), (1, position)]);
        assert_eq!(marks.all(), Some(both));
        marks.set(1, None);
        assert_eq!(marks.all(), None);
    }

    /// A shard whose primary has nothing but keys that are gone at once.
    struct Names {
        store: ShardStoreImpl,
        history: History,
        now: Monotonic,
        /// The number of units, and of keys that are gone.
        units: u64,
        gone: usize,
    }

    impl Names {
        /// So many keys are gone.
        fn lose(&mut self, count: usize) {
            for _ in 0..count {
                self.gone += 1;
                let name = format!("{:0100}", self.gone);
                let gone = Change::Gone(0, name.into_bytes().into());
                let (store, history) = (&mut self.store, &mut self.history);
                history.apply(store, gone, NOW, |_| true, true);
            }
        }

        /// A tenth of a second later, a unit with so many names has come.
        fn unit(&mut self, count: usize) {
            self.lose(count);
            self.now = self.now.saturating_add(Duration::from_millis(100));
            self.units += 1;
            let has = Past::new(1, vec![(0, self.units)]);
            self.history.complete(&mut self.store, self.now, &has);
            let noted = self.history.0.as_ref().unwrap();
            let bytes = noted.rounds.iter().map(Round::bytes);
            assert_eq!(noted.bytes, bytes.sum::<usize>());
        }

        /// How many names another shard gets that lacks so many units.
        fn since(&mut self, units: u64) -> Option<usize> {
            let has = Past::new(1, vec![(0, self.units - units)]);
            let (changed, _) = self.history.since(&mut self.store, &has)?;
            Some(changed.iter().map(|(_, keys)| keys.len()).sum())
        }
    }

    #[test]
    fn a_shard_remembers_the_names_of_the_last_changes() {
        let mut shard = Names {
            store: fresh_shard_store(1, "noeviction"),
            history: History::default(),
            now: Monotonic::ZERO,
            units: 0,
            gone: 0,
        };
        // Every third unit begins a round, the last one the 100th.
        for _ in 0..101 {
            shard.unit(100);
        }
        assert_eq!(shard.since(0), Some(100));
        assert_eq!(shard.since(1), Some(100));
        assert_eq!(shard.since(2), Some(400));
        // A name takes about 130 bytes, and there is room for 256 KB.
        assert_eq!(shard.since(13), Some(1_300));
        assert_eq!(shard.since(40), None);

        // Two rounds are more than that, but these are the last ones.
        for _ in 0..12 {
            shard.unit(1_000);
        }
        assert_eq!(shard.units, 113);
        assert_eq!(shard.since(1), Some(1_000));
        assert_eq!(shard.since(7), Some(7_000));
        assert_eq!(shard.since(8), None);

        // Even for that there is a limit.
        for _ in 0..12 {
            shard.unit(2_200);
        }
        assert_eq!(shard.since(1), Some(2_200));
        assert_eq!(shard.since(4), Some(8_800));
        assert_eq!(shard.since(5), None);

        // If nothing is new, there is no new round either.
        let rounds = |shard: &Names| shard.history.0.as_ref().unwrap().rounds.len();
        let before = rounds(&shard);
        let has = Past::new(1, vec![(0, shard.units)]);
        for _ in 0..10 {
            shard.now = shard.now.saturating_add(ROUND);
            shard.history.complete(&mut shard.store, shard.now, &has);
        }
        assert!(rounds(&shard) <= before + 1);

        // So many that the store does not remember all of them, and would rather give out the whole database.
        shard
            .store
            .insert_object(0, KvObj::from_bytes(b"a", b"1", None));
        shard.unit(20_000);
        assert_eq!(shard.since(1), None);
        shard.unit(100);
        assert_eq!(shard.since(1), Some(100));
        assert_eq!(shard.since(2), None);
        shard.lose(20_000);
        assert_eq!(shard.since(0), None);
        assert!(shard.history.has().is_none());
    }

    #[test]
    fn a_note_of_what_a_shard_has_of_many_others_takes_memory_as_well() {
        let (mut store, mut history) = (fresh_shard_store(1, "noeviction"), History::default());
        for round in 0..100 {
            let now = Monotonic::from_since_origin(ROUND * round);
            let has = (0..256).map(|shard| (shard, u64::from(round)));
            history.complete(&mut store, now, &Past::new(1, has.collect()));
        }
        let noted = history.0.unwrap();
        assert_eq!(noted.rounds.len(), 256 * 1024 / (ROOM + 2 * 256 * 16));
    }

    /// This one was a replica, then a primary, and now it is a replica again.
    #[test]
    fn an_old_primary_still_knows_what_it_had_before() {
        let (mut store, mut history) = (fresh_shard_store(1, "noeviction"), History::default());
        let pasts = [(1, 5), (2, 9)].map(|(run, position)| Past::new(run, vec![(0, position)]));
        let [before, own] = &pasts;
        history.complete(&mut store, Monotonic::ZERO, before);
        history.was_primary(&mut store, Monotonic::ZERO, own);
        assert_eq!(history.has().as_ref(), Some(own));
        for past in &pasts {
            let (_, has) = history.since(&mut store, past).unwrap();
            assert_eq!(has, *past);
        }
    }

    /// It was started again, and goes on with the same primary. So it still has all that has happened there, and can say that
    /// to others. If somebody else has the place now, there may be changes that this one has never got.
    #[test]
    fn whoever_goes_on_with_the_same_primary_has_missed_nothing() {
        for (is_same, position) in [(true, 9), (false, 5)] {
            let (mut store, mut history) = (fresh_shard_store(1, "noeviction"), History::default());
            let has = |position| Past::new(1, vec![(0, position)]);
            history.complete(&mut store, Monotonic::ZERO, &has(5));
            let names = history.go_on(&mut store, &has(9), is_same, |_| None);
            assert!(names.is_some());
            history.complete(&mut store, Monotonic::ZERO, &has(9));
            let (_, its) = history.since(&mut store, &has(5)).unwrap();
            assert_eq!(its, has(position));
        }
    }

    #[test]
    fn a_shard_says_only_what_it_has_exactly() {
        let (mut store, mut history) = (fresh_shard_store(1, "noeviction"), History::default());
        assert_eq!(history.has_exactly(&store), None);
        let has = |position| Past::new(1, vec![(0, position), (2, 7)]);
        history.complete(&mut store, Monotonic::ZERO, &has(5));
        assert_eq!(history.has_exactly(&store), Some(has(5)));
        let key = |value| KvObj::from_bytes(b"key", value, None);
        store.insert_object(0, key(b"1"));
        assert_eq!(history.has_exactly(&store), None);
        assert_eq!(history.has(), Some(has(5)));
        // This is not enough for a new round.
        history.complete(&mut store, Monotonic::ZERO, &has(6));
        assert_eq!(history.has_exactly(&store), Some(has(6)));
        // There was more, but nothing for this shard.
        history.reach(Mark {
            run: 1,
            source: 0,
            position: 8,
            gone_before: None,
        });
        assert_eq!(history.has_exactly(&store), Some(has(8)));
        // Now it was a primary for a while.
        store.insert_object(0, key(b"2"));
        let own = Past::new(2, vec![(0, 2)]);
        history.was_primary(&mut store, Monotonic::ZERO, &own);
        assert_eq!(history.has_exactly(&store), Some(own));
        history.forget(&mut store);
        assert_eq!(history.has_exactly(&store), None);
    }

    #[test]
    fn whoever_goes_on_with_another_primary_has_the_same_as_that_one() {
        for may_restart in [false, true] {
            let (mut kept, mut begun, mut parts) = (0, 0, [0; 2]);
            for seed in 0..300 {
                let mut cluster = Cluster::new(seed, true);
                cluster.may_restart = may_restart;
                for _ in 0..600 {
                    cluster.step();
                }
                kept += cluster.kept;
                begun += cluster.begun;
                parts = [0, 1].map(|kind| parts[kind] + cluster.parts[kind]);
            }
            assert!(parts.iter().all(|&parts| parts > 1_500), "{parts:?}");
            // The next failover often comes before all have got everything from the primary. And a node that had no time to save
            // is too far behind when it is back.
            let many = if may_restart { begun / 2 } else { begun };
            assert!(kept > many, "{kept} went on, {begun} began from scratch");
        }
    }

    /// Two shards may have been copies of the same node at different times. They only know that from their notes.
    #[test]
    fn a_node_can_be_the_primary_twice() {
        for next in [1, 2] {
            let mut cluster = Cluster::of([1; 4]);
            for replica in [1, 2, 3] {
                cluster.copy(replica);
            }
            // Only one of them ever gets this key. After that, it hears nothing more of what happens.
            let key = KvObj::from_bytes(b"key", b"1", None);
            cluster.nodes[0].shards[0].store.insert_object(0, key);
            cluster.copy(2);
            cluster.fail_over(3);
            cluster.copy(1);
            assert!(cluster.nodes[0].shards[0].store.delete(0, b"key", NOW));
            cluster.comes_back(0, true);
            cluster.copy(0);
            cluster.copy(1);
            cluster.fail_over(0);
            cluster.copy(1);

            cluster.fail_over(next);
            cluster.copy(3 - next);
        }
    }

    #[test]
    fn nobody_begins_from_scratch_if_there_is_a_little_time_between_two_failovers() {
        for seed in 0..100 {
            let mut cluster = Cluster::new(seed, false);
            for round in 1..=5 {
                cluster.go_on();
                assert_eq!(cluster.begun, 0, "seed {seed}, after {round} rounds");
                let (before, replicas) = (cluster.primary, cluster.replicas());
                let next = cluster.below(replicas.len());
                cluster.fail_over(replicas[next]);
                // It may not know at once that it is not the primary any more.
                for _ in 0..cluster.below(10) {
                    cluster.write(before);
                }
                cluster.comes_back(before, true);
            }
            assert!(cluster.kept >= 12, "three replicas each time");
        }
    }

    /// One node after the other is stopped, and started again a moment later.
    #[test]
    fn nobody_begins_from_scratch_because_it_was_started_again() {
        for seed in 0..100 {
            let mut cluster = Cluster::new(seed, false);
            for round in 1..=6 {
                cluster.go_on();
                assert_eq!(cluster.begun, 0, "seed {seed}, after {round} rounds");
                let node = cluster.below(4);
                let is_primary = node == cluster.primary;
                // A replica does not stop in the middle of a unit, and a primary only when all have everything.
                let replicas = cluster.replicas();
                for &replica in replicas
                    .iter()
                    .filter(|&&other| is_primary || other == node)
                {
                    cluster.copy(replica);
                }
                if is_primary && cluster.below(3) > 0 {
                    let next = cluster.below(replicas.len());
                    cluster.fail_over(replicas[next]);
                }
                cluster.save(node);
                let saved = &cluster.nodes[node].saved;
                assert!(saved.iter().all(|saved| saved.past.is_some()));
                if cluster.primary != node {
                    for _ in 0..cluster.below(20) {
                        cluster.write(cluster.primary);
                    }
                }
                cluster.restart(node);
                if cluster.away.contains(&node) {
                    cluster.comes_back(node, true);
                }
            }
            assert!(cluster.kept >= 5, "one each time");
        }
    }
}

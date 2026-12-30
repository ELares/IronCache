// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keeping a copy of a shard up to date somewhere else, such as in a snapshot, on a replica, or in the
//! process that takes over in a live upgrade.
//!
//! Whoever does that *follows* the shard ([`ShardStore::follow`]). From then on the store knows how far
//! this follower is, and [`ShardStore::take_news`] has what is new since the last time. That is not what
//! the commands were, but where to look: databases that were emptied, then a whole table, then the
//! names of the keys that have changed. The follower looks up what is at a key when it comes to it
//! ([`ShardStore::peek`]). So a key that is written to a thousand times meanwhile is passed on once, with
//! its latest value, and a follower that is slow or far away costs no more than a list of names.
//!
//! **A copy from scratch.** A follower that has nothing yet gets the tables one after the other. While it
//! is at it, nothing has to be remembered about a key in a table that it has not got yet: when its turn
//! comes, the table has the key as it is then. The names of changed keys mostly wait for the last table,
//! because a key that is written to all the time would be passed on with every table otherwise.
//!
//! **Many changes at once.** `FLUSHDB` and `FLUSHALL` are one mark for each database, not a name for each
//! key, unless there are only [a few](A_FEW). After a `SWAPDB`, the two databases are passed on from
//! scratch. The same happens to a database if so many of its keys have changed that their names would take
//! too much memory ([`most_names`]).
//!
//! **Order.** The news of one call has to be passed on in the order above, and after the news of the call
//! before. If a key changes between the call and the moment when the follower looks it up, it is in the
//! news again the next time, so nothing is lost by that.
//!
//! **How far a copy is.** The store counts its changes ([`ShardStore::changes`]). Whoever has passed on
//! all news when the count was `n` has everything up to the change `n`. A key that goes because its time is
//! up is news, but not counted: a copy knows the deadline, too. So nothing is counted any more as soon as
//! nobody may write, although clients that read still come across such keys.

use crate::freeze::FrozenSlot;
use crate::key_set::KeySet;
use crate::{ShardStore, slot_index};
use ironcache_storage::{AccountingHook, EvictionHook};
use std::collections::BTreeSet;
use std::fmt;
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

/// Somebody who follows a store. It is a stranger to every other store, also to one that takes the place
/// of the one it follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FollowerId(u64);

/// What a follower has when it begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeginsWith {
    /// It has to get all tables.
    Nothing,
    /// It has got everything that is there at the moment, in some other way.
    Everything,
}

/// The keys that a follower wants, if those are not all ([`ShardStore::follow_some`]).
#[derive(Clone)]
pub struct Wanted(Arc<IsWanted>);

type IsWanted = dyn Fn(&[u8]) -> bool + Send + Sync;

impl Wanted {
    /// All keys that `is_wanted` is true for.
    pub fn new(is_wanted: impl Fn(&[u8]) -> bool + Send + Sync + 'static) -> Self {
        Wanted(Arc::new(is_wanted))
    }

    /// Whether `key` is one of them.
    #[must_use]
    pub fn has(&self, key: &[u8]) -> bool {
        (self.0)(key)
    }
}

impl fmt::Debug for Wanted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Wanted")
    }
}

/// What a follower does not have yet ([`ShardStore::take_news`]).
pub struct News {
    /// First, it has to remove all keys of these databases.
    pub emptied: Vec<u32>,
    /// Then it has to add those in this table, as far as it wants them. If there is no table here, it has got
    /// them all.
    pub table: Option<FrozenSlot>,
    /// Then it has to look up what is at these keys now. None of them is in `table`. As long as there are
    /// tables, they are only here if they get too many.
    pub changed: ChangedKeys,
}

/// Keys that have changed, or are gone. Each of them is there once.
#[derive(Debug, Default)]
pub struct ChangedKeys {
    of_db: Vec<(u32, KeySet)>,
}

impl ChangedKeys {
    /// The number of keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.of_db.iter().map(|(_, keys)| keys.len()).sum()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.of_db.is_empty()
    }

    /// About how much memory they take.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.of_db.iter().map(|(_, keys)| keys.bytes()).sum()
    }

    /// The keys with their databases. Those of one database are in the order in which they have changed
    /// for the first time.
    pub fn iter(&self) -> impl Iterator<Item = (u32, &[u8])> + Clone + '_ {
        let of_db = self.of_db.iter();
        of_db.flat_map(|(db, keys)| keys.iter().map(move |key| (*db, key)))
    }
}

/// How far a follower is with all databases of a store.
#[derive(Debug)]
pub(crate) struct Follower {
    id: FollowerId,
    /// `None`: it wants all keys.
    wanted: Option<Wanted>,
    of_db: Vec<Progress>,
    /// How much memory all [`Progress::changed`] take ([`KeySet::bytes`]).
    names: usize,
    /// It waits for news ([`ShardStore::poll_news`]).
    waiting: Option<Waker>,
}

/// How far a follower is with one database.
#[derive(Debug, Default)]
struct Progress {
    /// What it has of this database is worth nothing any more.
    emptied: bool,
    /// It has got the tables before this one. All others are still to come.
    next: usize,
    /// The keys in those tables that have changed since.
    changed: KeySet,
}

impl Follower {
    fn new(id: FollowerId, wanted: Option<Wanted>, databases: usize, next: usize) -> Self {
        let progress = |_| Progress {
            next,
            ..Progress::default()
        };
        Follower {
            id,
            wanted,
            of_db: (0..databases).map(progress).collect(),
            names: 0,
            waiting: None,
        }
    }

    /// Something has happened to `key` in the table `slot` of `db_idx`. The names of all changed keys may
    /// take up `most` bytes.
    fn note(&mut self, (db_idx, slot): (usize, usize), key: &[u8], most: usize) {
        let progress = &mut self.of_db[db_idx];
        if slot >= progress.next || self.wanted.as_ref().is_some_and(|wanted| !wanted.has(key)) {
            return;
        }
        let before = progress.changed.bytes();
        progress.changed.insert(key);
        self.names += progress.changed.bytes() - before;
        if self.names > most {
            let of_db = 0..self.of_db.len();
            if let Some(largest) = of_db.max_by_key(|&db_idx| self.of_db[db_idx].changed.bytes()) {
                self.start_over(largest);
            }
        }
        self.wake();
    }

    /// There is something new.
    fn wake(&mut self) {
        if let Some(waiting) = self.waiting.take() {
            waiting.wake();
        }
    }

    /// Pass on the database `db_idx` from scratch.
    pub(crate) fn start_over(&mut self, db_idx: usize) {
        let progress = &mut self.of_db[db_idx];
        progress.emptied |= progress.next > 0;
        progress.next = 0;
        self.names -= take(&mut progress.changed).bytes();
        self.wake();
    }

    /// The database `db_idx` has no keys any more, in none of its `tables`.
    fn note_flush(&mut self, db_idx: usize, tables: usize) {
        self.start_over(db_idx);
        // There is nothing to pass on.
        self.of_db[db_idx].next = tables;
    }

    /// How many keys have changed, if that is all.
    fn changed_keys(&self, tables: usize) -> Option<usize> {
        let of_db = self.of_db.iter();
        of_db
            .map(|progress| {
                let is_all = !progress.emptied && progress.next == tables;
                is_all.then_some(progress.changed.len())
            })
            .sum()
    }
}

/// If a database has less than this part of all keys of the shard, one more or less that is emptied does not
/// matter, and the followers get the names of its keys. Otherwise a small database that is emptied all the
/// time would make every snapshot a full one: a mark is more than a delta can say.
const A_FEW: usize = 8;

/// With more changed keys than this there is hardly a table without one of them.
const MANY: usize = 4096;

/// So many bytes of names of changed keys are worth it for a shard whose data takes `used` bytes. If there
/// are more, it is better to pass on everything than to remember them all.
fn most_names(used: u64) -> usize {
    const MIB: u64 = 1024 * 1024;
    // The upper limit is enough for about a million keys. The shard would notice how a much larger set
    // grows.
    (used / 8).clamp(MIB, 64 * MIB) as usize
}

impl<E: EvictionHook, A: AccountingHook> ShardStore<E, A> {
    /// Remember from now on what is new for somebody who keeps a copy of this shard, until
    /// [`Self::unfollow`].
    pub fn follow(&mut self, begins_with: BeginsWith) -> FollowerId {
        self.add_follower(begins_with, None)
    }

    /// The same for somebody who only wants these keys.
    pub fn follow_some(&mut self, begins_with: BeginsWith, wanted: Wanted) -> FollowerId {
        self.add_follower(begins_with, Some(wanted))
    }

    fn add_follower(&mut self, begins_with: BeginsWith, wanted: Option<Wanted>) -> FollowerId {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let next = match begins_with {
            BeginsWith::Nothing => 0,
            BeginsWith::Everything => self.slots,
        };
        let id = FollowerId(NEXT.fetch_add(1, Ordering::Relaxed));
        let follower = Follower::new(id, wanted, self.dbs.len(), next);
        self.followers.push(follower);
        id
    }

    /// Nobody will ask for the news of this follower any more.
    pub fn unfollow(&mut self, id: FollowerId) {
        self.followers.retain(|follower| follower.id != id);
    }

    /// What is new for this follower since the last call ([`News`]), or `None` if it does not follow this
    /// store.
    ///
    /// If a table is among it, there may be more of them: the follower has everything as soon as it is done
    /// with news without a table, and nothing has changed since.
    pub fn take_news(&mut self, id: FollowerId) -> Option<News> {
        let at = self.position(id)?;
        let table = self.next_table(at);
        let follower = &mut self.followers[at];
        let with_names = table.is_none() || follower.names > most_names(self.used) / 2;
        let mut emptied = Vec::new();
        let mut changed = ChangedKeys::default();
        for (db, progress) in (0..).zip(&mut follower.of_db) {
            if take(&mut progress.emptied) {
                emptied.push(db);
            }
            if with_names && !progress.changed.is_empty() {
                changed.of_db.push((db, take(&mut progress.changed)));
            }
        }
        if with_names {
            follower.names = 0;
        }
        Some(News {
            emptied,
            table: table.map(|(db_idx, slot)| self.lend(db_idx, slot)),
            changed,
        })
    }

    /// Lend out the tables of these `keys`, for somebody who takes a while to look them up there
    /// ([`FrozenSlot::find`]), but wants to know what is at all of them at this moment.
    #[must_use]
    pub fn freeze_for<'a>(
        &mut self,
        mut keys: impl Iterator<Item = (u32, &'a [u8])>,
    ) -> Vec<FrozenSlot> {
        let place_of = |(db, key): (u32, &[u8])| (db as usize, slot_index(key, self.slots));
        let some = keys.by_ref().take(MANY).map(place_of);
        let some: BTreeSet<(usize, usize)> = some.collect();
        if keys.next().is_some() {
            return self.freeze();
        }
        let mut frozen = Vec::new();
        for (db_idx, slot) in some {
            let table = self.dbs.get(db_idx).and_then(|tables| tables.get(slot));
            // As in `freeze`: if a table is empty or was never needed, there is nothing at these keys.
            if table.is_some_and(|table| !table.is_empty()) {
                frozen.push(self.lend(db_idx, slot));
            }
        }
        frozen
    }

    /// This follower did not get news that it has taken, so they are new for it again: these databases were
    /// emptied, and then these keys have changed. (A table can't be put back.)
    pub fn put_back(&mut self, id: FollowerId, emptied: &[u32], changed: &ChangedKeys) {
        let (slots, most) = (self.slots, most_names(self.used));
        let Some(at) = self.position(id) else { return };
        let follower = &mut self.followers[at];
        for &db in emptied {
            follower.of_db[db as usize].emptied = true;
        }
        for (db, key) in changed.iter() {
            follower.note((db as usize, slot_index(key, slots)), key, most);
        }
    }

    /// What is at `key` in the database `db` is new for this follower, although nothing has happened to it here.
    pub fn note_for(&mut self, id: FollowerId, db: u32, key: &[u8]) {
        let (slot, most) = (slot_index(key, self.slots), most_names(self.used));
        if let Some(at) = self.position(id) {
            self.followers[at].note((db as usize, slot), key, most);
        }
    }

    /// Wait until there is something new for this follower. That is also over if it does not follow this
    /// store. Only the last one who asks is woken.
    pub fn poll_news(&mut self, id: FollowerId, context: &Context<'_>) -> Poll<()> {
        if self.changed_keys(id) == Some(0) {
            if let Some(at) = self.position(id) {
                self.followers[at].waiting = Some(context.waker().clone());
                return Poll::Pending;
            }
        }
        Poll::Ready(())
    }

    /// The number of changes so far. It goes on as long as the store lives, whether somebody follows it or
    /// not, and other threads may look at it at any time. Every key that changes or goes counts as one, unless
    /// it goes because its time is up, and so does a database that is emptied.
    #[must_use]
    pub fn changes(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.changes)
    }

    #[inline]
    fn count_change(&self) {
        // Only this thread writes it.
        let count = self.changes.load(Ordering::Relaxed);
        self.changes.store(count + 1, Ordering::Relaxed);
    }

    /// How many keys have changed since this follower has taken the last news. `None` if there is more to
    /// it than that, a database that was emptied or a table that it has to get, or if it does not follow
    /// this store.
    #[must_use]
    pub fn changed_keys(&self, id: FollowerId) -> Option<usize> {
        self.followers[self.position(id)?].changed_keys(self.slots)
    }

    /// How many followers there are. For tests.
    #[doc(hidden)]
    #[must_use]
    pub fn followers(&self) -> usize {
        self.followers.len()
    }

    fn position(&self, id: FollowerId) -> Option<usize> {
        let mut followers = self.followers.iter();
        followers.position(|follower| follower.id == id)
    }

    /// The next table for the follower `at`. Empty ones are left out: if a key gets there later, it is one
    /// that has changed.
    fn next_table(&mut self, at: usize) -> Option<(usize, usize)> {
        let of_db = self.followers[at].of_db.iter_mut().zip(&self.dbs);
        for (db_idx, (progress, tables)) in of_db.enumerate() {
            let left = tables.get(progress.next..).unwrap_or_default();
            if let Some(empty) = left.iter().position(|table| !table.is_empty()) {
                let slot = progress.next + empty;
                progress.next = slot + 1;
                return Some((db_idx, slot));
            }
            progress.next = self.slots;
        }
        None
    }

    /// Something has happened to `key` in `db_idx`, or it is gone.
    #[inline]
    pub(crate) fn tell_followers(&mut self, db_idx: usize, key: &[u8]) {
        self.count_change();
        self.tell_followers_of_expiry(db_idx, key);
    }

    /// `key` in `db_idx` is gone, because its time was up.
    #[inline]
    pub(crate) fn tell_followers_of_expiry(&mut self, db_idx: usize, key: &[u8]) {
        // Most stores have none, and then this is all.
        if !self.followers.is_empty() {
            self.note_change(db_idx, key);
        }
    }

    #[inline(never)]
    fn note_change(&mut self, db_idx: usize, key: &[u8]) {
        let place = (db_idx, slot_index(key, self.slots));
        let most = most_names(self.used);
        for follower in &mut self.followers {
            follower.note(place, key, most);
        }
    }

    /// All keys of `db_idx` are about to go at once.
    pub(crate) fn tell_followers_of_flush(&mut self, db_idx: usize) {
        self.count_change();
        if self.followers.is_empty() {
            return;
        }
        let tables = &self.dbs[db_idx];
        let keys: usize = tables.iter().map(|table| table.len()).sum();
        if keys > self.len() / A_FEW {
            for follower in &mut self.followers {
                follower.note_flush(db_idx, self.slots);
            }
            return;
        }
        let most = most_names(self.used);
        for (slot, table) in tables.iter().enumerate() {
            for entry in table.iter() {
                for follower in &mut self.followers {
                    follower.note((db_idx, slot), entry.key(), most);
                }
            }
        }
    }

    /// These two databases have changed places.
    pub(crate) fn tell_followers_of_swap(&mut self, databases: [usize; 2]) {
        self.count_change();
        for follower in &mut self.followers {
            for db_idx in databases {
                follower.start_over(db_idx);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_eviction::Policy;
    use ironcache_storage::{
        ActiveExpiry, Admit, CountingAccounting, ExpireWrite, Keyspace, MoveMode, NewValue,
        NewValueOwned, RmwAction, RmwEntry, RmwStep, Store, UnixMillis,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    const NOW: UnixMillis = UnixMillis(0);

    type TestStore = ShardStore<Policy>;

    fn test_store(databases: u32, slots: usize) -> TestStore {
        let (policy, count) = (Policy::cache_default(), CountingAccounting::new());
        ShardStore::with_hooks(databases, policy, count).with_slots_per_db(slots)
    }

    fn put(store: &mut TestStore, db: u32, key: &str) {
        let value = NewValue::Bytes(b"v");
        store.upsert(db, key.as_bytes(), value, ExpireWrite::Clear, NOW);
    }

    /// The databases that were emptied, whether there is a table, and the keys that have changed.
    fn summary(news: &News) -> (Vec<u32>, bool, Vec<(u32, String)>) {
        let text = |key: &[u8]| String::from_utf8(key.to_vec()).unwrap();
        let changed = news.changed.iter().map(|(db, key)| (db, text(key)));
        (
            news.emptied.clone(),
            news.table.is_some(),
            changed.collect(),
        )
    }

    /// Everything a store has of what somebody wants, and also what should not be there any more.
    fn contents(store: &TestStore, wanted: Option<&Wanted>) -> BTreeMap<(u32, Vec<u8>), String> {
        let is_wanted = |key: &[u8]| wanted.is_none_or(|wanted| wanted.has(key));
        let entries = store.entries().filter(|(_, entry)| is_wanted(entry.key()));
        let entries = entries.map(|(db, entry)| {
            let object = entry.to_kvobj();
            let value = format!("{:?} until {:?}", object.value, object.expire_at);
            ((db, object.key.into_vec()), value)
        });
        entries.collect()
    }

    /// Somebody who keeps a copy of a store.
    struct Mirror {
        id: FollowerId,
        /// The keys that it wants, if not all.
        wanted: Option<Wanted>,
        copy: TestStore,
        /// What it has asked for, but not passed on yet.
        news: Option<News>,
        /// How long it takes for that.
        slowness: u64,
    }

    impl Mirror {
        fn of(store: &mut TestStore, slowness: u64, wanted: Option<Wanted>) -> Self {
            Mirror {
                id: match &wanted {
                    None => store.follow(BeginsWith::Nothing),
                    Some(wanted) => store.follow_some(BeginsWith::Nothing, wanted.clone()),
                },
                wanted,
                copy: test_store(store.databases() as u32, 4),
                news: None,
                slowness,
            }
        }

        fn ask(&mut self, store: &mut TestStore) {
            self.news = store.take_news(self.id);
        }

        /// Pass on what it has asked for. Returns whether it has got all tables with that.
        fn pass_on(&mut self, store: &TestStore) -> bool {
            let news = self.news.take().unwrap();
            for db in news.emptied {
                self.copy.flush_db(db);
            }
            let is_last = news.table.is_none();
            let is_wanted = |key: &[u8]| self.wanted.as_ref().is_none_or(|wanted| wanted.has(key));
            if let Some(table) = news.table {
                for entry in table.entries().filter(|entry| is_wanted(entry.key())) {
                    self.copy.insert_object(table.db(), entry.to_kvobj());
                }
            }
            for (db, key) in news.changed.iter() {
                assert!(is_wanted(key));
                match store.peek(db, key) {
                    Some(entry) => self.copy.insert_object(db, entry.to_kvobj()),
                    None => drop(self.copy.delete(db, key, NOW)),
                }
            }
            is_last
        }

        /// It cannot pass on what it has asked for, so it has to ask again. Tables are not among it.
        fn put_back(&mut self, store: &mut TestStore) {
            let news = self.news.take().unwrap();
            assert!(news.table.is_none());
            store.put_back(self.id, &news.emptied, &news.changed);
        }

        /// Pass on everything, and see whether the copy is right.
        fn catch_up(&mut self, store: &mut TestStore) {
            loop {
                if self.news.is_none() {
                    self.ask(store);
                }
                if self.pass_on(store) && store.changed_keys(self.id) == Some(0) {
                    break;
                }
            }
            let expected = contents(store, self.wanted.as_ref());
            assert_eq!(contents(&self.copy, None), expected);
        }
    }

    /// About half of all keys.
    fn some() -> Wanted {
        Wanted::new(|key| key.iter().map(|&byte| usize::from(byte)).sum::<usize>() % 2 == 0)
    }

    #[test]
    fn what_was_at_some_keys_can_be_looked_up_later() {
        for count in [100, 2 * MANY] {
            let mut store = test_store(2, 256);
            let id = store.follow(BeginsWith::Everything);
            let names: Vec<String> = (0..count).map(|n| format!("key:{n}")).collect();
            let (gone, there) = names.split_at(count / 10);
            for db in [0, 1] {
                for name in &names {
                    put(&mut store, db, name);
                }
                for name in gone {
                    store.delete(db, name.as_bytes(), NOW);
                }
            }
            let changed = store.take_news(id).unwrap().changed;
            assert_eq!(changed.len(), 2 * count);
            let frozen = store.freeze_for(changed.iter());
            // Whatever happens now, it is as if it had not.
            for name in gone {
                put(&mut store, 0, name);
            }
            for name in there {
                store.delete(0, name.as_bytes(), NOW);
            }
            store.flush_db(1);
            let gone: BTreeSet<&[u8]> = gone.iter().map(String::as_bytes).collect();
            for (db, key) in changed.iter() {
                let is_there = FrozenSlot::find(&frozen, db, key).is_some();
                assert_eq!(is_there, !gone.contains(key), "{db} {key:?}");
            }
        }
    }

    #[test]
    fn only_the_tables_of_these_keys_are_lent_out() {
        let mut store = test_store(2, 256);
        for n in 0..1000 {
            put(&mut store, 0, &format!("key:{n}"));
        }
        let keys: [(u32, &[u8]); 5] = [
            (0, b"key:1"),
            (0, b"key:2"),
            (0, b"key:1"),
            (0, b"nothing"),
            (1, b"key:1"),
        ];
        let tables: BTreeSet<usize> = keys.iter().map(|(_, key)| slot_index(key, 256)).collect();
        assert_eq!(tables.len(), 3);
        // Nobody needs a table without keys.
        assert_eq!(store.freeze_for(keys.into_iter()).len(), 3);
        assert_eq!(store.freeze_for(keys.into_iter().skip(4)).len(), 0);
    }

    #[test]
    fn a_key_that_changes_is_in_the_news_once() {
        let mut store = test_store(2, 256);
        for key in ["a", "b", "c"] {
            put(&mut store, 0, key);
        }
        let id = store.follow(BeginsWith::Everything);
        assert_eq!(store.changed_keys(id), Some(0));
        for (db, key) in [(0, "new"), (0, "a"), (1, "a"), (0, "a"), (0, "new")] {
            put(&mut store, db, key);
        }
        assert!(store.delete(0, b"b", NOW));
        assert_eq!(store.remove_where(0, |key| key == b"c"), 1);
        store.read(0, b"a", NOW);
        assert_eq!(store.changed_keys(id), Some(5));
        let changed = [(0, "new"), (0, "a"), (0, "b"), (0, "c"), (1, "a")];
        let changed = changed.map(|(db, key)| (db, key.to_owned())).to_vec();
        let news = store.take_news(id).unwrap();
        assert_eq!(news.changed.len(), 5);
        assert_eq!(summary(&news), (vec![], false, changed));

        assert_eq!(store.changed_keys(id), Some(0));
        let news = store.take_news(id).unwrap();
        assert!(news.changed.is_empty());
        assert_eq!(summary(&news), (vec![], false, vec![]));
    }

    #[test]
    fn an_edit_in_place_is_news_if_it_changes_something() {
        enum Edit {
            Add(&'static str),
            Remove(&'static str),
        }
        use Edit::{Add, Remove};

        let mut store = test_store(1, 256);
        let id = store.follow(BeginsWith::Everything);
        let until = |at| ExpireWrite::Set(UnixMillis(at));
        let same = ExpireWrite::Unchanged;
        for (number, edit, expire, is_news) in [
            (1, Add("one"), same, true),
            (2, Add("two"), same, true),
            // These two change nothing.
            (3, Add("two"), same, false),
            (4, Remove("three"), same, false),
            // Only the deadline.
            (5, Add("two"), until(9), true),
            (6, Add("two"), until(9), false),
            (7, Add("two"), ExpireWrite::Clear, true),
            // The set goes with its last member.
            (8, Remove("one"), same, true),
            (9, Remove("two"), same, true),
        ] {
            store.rmw_mut(0, b"set", NOW, |entry| {
                let action = match (entry, edit) {
                    (RmwEntry::OccupiedMut(mut entry), edit) => {
                        let thresholds = entry.thresholds();
                        let set = entry.as_set_mut().unwrap();
                        let has_changed = match edit {
                            Add(member) => set.add(member.as_bytes(), &thresholds),
                            Remove(member) => set.remove(member.as_bytes()),
                        };
                        if has_changed {
                            RmwAction::Mutated
                        } else {
                            RmwAction::Keep
                        }
                    }
                    (_, Add(member)) => {
                        RmwAction::Insert(NewValueOwned::set(vec![member.as_bytes().to_vec()]))
                    }
                    (_, Remove(_)) => unreachable!("the set is there"),
                };
                RmwStep {
                    action,
                    expire,
                    reply: (),
                }
            });
            let news = store.take_news(id).unwrap();
            let expected = if is_news {
                vec![(0, "set".to_owned())]
            } else {
                Vec::new()
            };
            assert_eq!(summary(&news), (vec![], false, expected), "edit {number}");
        }
        assert!(store.peek(0, b"set").is_none());

        // A read removes a key whose time is up.
        store.upsert(0, b"key", NewValue::Int(1), until(9), NOW);
        assert_eq!(store.take_news(id).unwrap().changed.len(), 1);
        assert!(store.read(0, b"key", UnixMillis(10)).is_none());
        assert_eq!(store.take_news(id).unwrap().changed.len(), 1);
        assert!(store.peek(0, b"key").is_none());
    }

    #[test]
    fn a_flush_is_one_mark() {
        let mut store = test_store(3, 256);
        for i in 0..1_000 {
            put(&mut store, i % 2, &i.to_string());
        }
        let id = store.follow(BeginsWith::Everything);
        put(&mut store, 1, "changed");
        store.flush_all();
        put(&mut store, 1, "new");
        assert_eq!(store.changed_keys(id), None);
        let news = store.take_news(id).unwrap();
        assert_eq!(
            summary(&news),
            (vec![0, 1], false, vec![(1, "new".to_owned())])
        );

        // There was nothing in it, so nothing has changed.
        store.flush_db(0);
        assert_eq!(store.changed_keys(id), Some(0));
        // Here the follower still has a key.
        assert!(store.delete(1, b"new", NOW));
        store.flush_db(1);
        let news = store.take_news(id).unwrap();
        let changed = vec![(1, "new".to_owned())];
        assert_eq!(summary(&news), (vec![], false, changed));
    }

    #[test]
    fn a_small_database_that_is_emptied_is_a_few_changed_keys() {
        let mut store = test_store(2, 256);
        for i in 0..70 {
            put(&mut store, 0, &i.to_string());
        }
        let id = store.follow(BeginsWith::Everything);
        for i in 0..10 {
            put(&mut store, 1, &i.to_string());
        }
        store.take_news(id).unwrap();
        assert_eq!(store.flush_db(1), 10);
        assert_eq!(store.changed_keys(id), Some(10));
        let news = store.take_news(id).unwrap();
        assert!(news.changed.iter().all(|(db, _)| db == 1));

        // One more, and it is not that small any more.
        for i in 0..11 {
            put(&mut store, 1, &i.to_string());
        }
        assert_eq!(store.flush_db(1), 11);
        assert_eq!(store.changed_keys(id), None);
    }

    #[test]
    fn after_a_swap_the_two_databases_are_passed_on_again() {
        let mut store = test_store(3, 1);
        for db in 0..3 {
            put(&mut store, db, "key");
        }
        let id = store.follow(BeginsWith::Everything);
        for db in 0..3 {
            put(&mut store, db, "changed");
        }
        store.swap_db(0, 2);
        assert_eq!(store.changed_keys(id), None);
        let mut news = Vec::new();
        for _ in 0..3 {
            news.push(summary(&store.take_news(id).unwrap()));
        }
        let changed = vec![(1, "changed".to_owned())];
        let expected = [
            (vec![0, 2], true, vec![]),
            (vec![], true, vec![]),
            (vec![], false, changed),
        ];
        assert_eq!(news, expected);
    }

    #[test]
    fn a_table_that_is_still_to_come_has_no_changed_keys() {
        let mut store = test_store(1, 8);
        let id = store.follow(BeginsWith::Nothing);
        for _ in 0..8 {
            for i in 0..100 {
                put(&mut store, 0, &i.to_string());
            }
            let news = store.take_news(id).unwrap();
            assert!(news.table.is_some() && news.changed.is_empty());
        }
        // Those in the last table have not changed since.
        let is_last = |i: &i32| slot_index(i.to_string().as_bytes(), 8) == 7;
        let changed = 100 - (0..100).filter(is_last).count();
        assert_eq!(store.changed_keys(id), Some(changed));
        let news = store.take_news(id).unwrap();
        assert!(news.table.is_none());
        assert_eq!(news.changed.len(), changed);
    }

    #[test]
    fn a_follower_may_want_only_some_keys() {
        let mut store = test_store(2, 1);
        for i in 0..10 {
            put(&mut store, 0, &i.to_string());
        }
        let id = store.follow_some(BeginsWith::Nothing, some());
        // All of them are in the table.
        let news = store.take_news(id).unwrap();
        assert_eq!(news.table.unwrap().entries().count(), 10);
        assert!(store.take_news(id).unwrap().table.is_none());
        for i in 0..10 {
            put(&mut store, 1, &i.to_string());
        }
        store.flush_db(1);
        put(&mut store, 1, "3");
        put(&mut store, 1, "4");
        assert_eq!(store.changed_keys(id), None);
        let news = store.take_news(id).unwrap();
        let changed = vec![(1, "4".to_owned())];
        assert_eq!(summary(&news), (vec![1], false, changed));
    }

    #[test]
    fn what_a_follower_did_not_get_is_new_again() {
        let mut store = test_store(3, 1);
        for db in [0, 1] {
            put(&mut store, db, "before");
        }
        let id = store.follow(BeginsWith::Everything);
        store.flush_db(1);
        for (db, key) in [(0, "a"), (0, "b"), (1, "new")] {
            put(&mut store, db, key);
        }
        let news = store.take_news(id).unwrap();
        assert_eq!(store.changed_keys(id), Some(0));
        for (db, key) in [(0, "b"), (0, "c")] {
            put(&mut store, db, key);
        }
        store.put_back(id, &news.emptied, &news.changed);
        let changed = [(0, "b"), (0, "c"), (0, "a"), (1, "new")];
        let changed = changed.map(|(db, key)| (db, key.to_owned())).to_vec();
        let news = store.take_news(id).unwrap();
        assert_eq!(summary(&news), (vec![1], false, changed));

        // Nobody has to look for a key any more if its table comes again.
        store.swap_db(0, 2);
        store.put_back(id, &news.emptied, &news.changed);
        let news = [(); 2].map(|()| summary(&store.take_news(id).unwrap()));
        let changed = vec![(1, "new".to_owned())];
        assert_eq!(news[0], (vec![0, 1, 2], true, vec![]));
        assert_eq!(news[1], (vec![], false, changed));

        // This one does not follow the store any more.
        store.unfollow(id);
        store.put_back(id, &[0], &ChangedKeys::default());
        store.note_for(id, 0, b"a");
        assert!(store.take_news(id).is_none());
    }

    #[test]
    fn a_key_can_be_new_although_nothing_has_happened_to_it() {
        let mut store = test_store(2, 256);
        for i in 0..4 {
            put(&mut store, 1, &i.to_string());
        }
        // This one wants half of them, and has them already.
        let id = store.follow_some(BeginsWith::Everything, some());
        assert_eq!(store.changed_keys(id), Some(0));
        let count = store.changes().load(Ordering::Relaxed);
        for key in ["0", "1", "8", "9", "0"] {
            store.note_for(id, 1, key.as_bytes());
        }
        assert_eq!(store.changes().load(Ordering::Relaxed), count);
        put(&mut store, 1, "2");
        let news = store.take_news(id).unwrap();
        let changed = ["0", "8", "2"].map(|key| (1, key.to_owned())).to_vec();
        assert_eq!(summary(&news), (vec![], false, changed));
    }

    /// Counts how often somebody was woken.
    #[derive(Default)]
    struct Alarm(AtomicUsize);

    impl Wake for Alarm {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn whoever_waits_for_news_is_woken() {
        let mut store = test_store(2, 256);
        put(&mut store, 0, "0");
        let id = store.follow_some(BeginsWith::Nothing, some());
        let alarm = Arc::new(Alarm::default());
        let waker = Waker::from(Arc::clone(&alarm));
        let context = Context::from_waker(&waker);
        let rings = || alarm.0.load(Ordering::Relaxed);

        // There is a table, and then nobody knows yet that it was the last one.
        for _ in 0..2 {
            assert!(store.poll_news(id, &context).is_ready());
            store.take_news(id).unwrap();
        }
        assert!(store.poll_news(id, &context).is_pending());
        // It does not want this one.
        put(&mut store, 0, "1");
        store.read(0, b"0", NOW);
        assert_eq!(rings(), 0);
        put(&mut store, 0, "2");
        put(&mut store, 0, "4");
        assert_eq!(rings(), 1);

        let changes: [fn(&mut TestStore); 4] = [
            |store| {
                store.delete(0, b"0", NOW);
            },
            |store| {
                store.flush_all();
            },
            |store| store.swap_db(0, 1),
            |store| {
                store.remove_where(0, |key| key == b"0");
            },
        ];
        for (i, change) in changes.into_iter().enumerate() {
            put(&mut store, 0, "0");
            while store.changed_keys(id) != Some(0) {
                store.take_news(id).unwrap();
            }
            assert!(store.poll_news(id, &context).is_pending());
            change(&mut store);
            assert_eq!(rings(), i + 2);
            assert!(store.poll_news(id, &context).is_ready());
        }
        store.unfollow(id);
        assert!(store.poll_news(id, &context).is_ready());
    }

    #[test]
    fn every_change_is_counted() {
        let mut store = test_store(2, 256);
        let changes = store.changes();
        let count = || changes.load(Ordering::Relaxed);
        for key in ["a", "a", "b"] {
            put(&mut store, 0, key);
        }
        assert_eq!(count(), 3);
        store.read(0, b"a", NOW);
        assert!(!store.delete(0, b"nothing", NOW));
        assert_eq!(count(), 3);
        assert!(store.delete(0, b"a", NOW));
        assert_eq!(count(), 4);
        store.swap_db(0, 1);
        assert_eq!(count(), 5);
        store.flush_db(1);
        assert_eq!(count(), 6);

        // A key whose time is up is not counted, whoever comes across it.
        let id = store.follow(BeginsWith::Everything);
        let until = ExpireWrite::Set(UnixMillis(9));
        for key in [&b"soon"[..], b"now"] {
            store.upsert(0, key, NewValue::Int(1), until, NOW);
        }
        assert_eq!(store.take_news(id).unwrap().changed.len(), 2);
        assert_eq!(count(), 8);
        let later = UnixMillis(1_000);
        assert!(store.read(0, b"now", later).is_none());
        assert_eq!(store.expire_due(later, 10), 1);
        assert_eq!(store.take_news(id).unwrap().changed.len(), 2);
        assert_eq!(count(), 8);
    }

    #[test]
    fn a_follower_of_another_store_is_a_stranger() {
        let mut store = test_store(1, 256);
        let mut other = test_store(1, 256);
        let (id, stranger) = (
            store.follow(BeginsWith::Everything),
            other.follow(BeginsWith::Everything),
        );
        store.unfollow(stranger);
        assert_eq!(store.changed_keys(stranger), None);
        assert!(store.take_news(stranger).is_none());
        assert_eq!(store.changed_keys(id), Some(0));

        store.unfollow(id);
        put(&mut store, 0, "key");
        assert_eq!(store.changed_keys(id), None);
        assert!(store.take_news(id).is_none());
    }

    #[test]
    fn the_names_of_changed_keys_may_take_an_eighth_of_the_memory() {
        const MIB: u64 = 1024 * 1024;
        for (used, most) in [(0, 1), (8, 1), (80, 10), (512, 64), (u64::MAX / MIB, 64)] {
            assert_eq!(most_names(used * MIB) as u64, most * MIB);
        }
    }

    #[test]
    fn a_database_with_too_many_changed_keys_is_passed_on_again() {
        let mut store = test_store(2, 256);
        put(&mut store, 1, "before");
        let mut mirror = Mirror::of(&mut store, 1, None);
        mirror.catch_up(&mut store);
        put(&mut store, 1, "after");
        let mut most = 0;
        for i in 0..60_000 {
            put(&mut store, 0, &i.to_string());
            most = most.max(store.followers[0].names);
        }
        assert!((500_000..=1024 * 1024).contains(&most), "{most}");
        assert_eq!(store.changed_keys(mirror.id), None);
        mirror.ask(&mut store);
        // The other database is not concerned.
        assert_eq!(mirror.news.as_ref().unwrap().emptied, [0]);
        mirror.catch_up(&mut store);
    }

    /// Otherwise a store with many writes would begin again and again, and never get to the last table.
    #[test]
    fn many_changed_keys_do_not_wait_for_the_last_table() {
        let mut store = test_store(1, 64);
        for i in 0..200_000 {
            put(&mut store, 0, &i.to_string());
        }
        let id = store.follow(BeginsWith::Nothing);
        let (mut tables, mut names) = (0, 0);
        loop {
            let news = store.take_news(id).unwrap();
            assert!(news.emptied.is_empty());
            names += news.changed.len();
            if news.table.is_none() {
                break;
            }
            tables += 1;
            for i in 0..5_000 {
                put(&mut store, 0, &(tables * 5_000 % 200_000 + i).to_string());
            }
        }
        assert_eq!(tables, 64);
        assert!(names > 100_000, "{names}");
    }

    /// How many databases some follower has to pass on again.
    fn emptied(store: &TestStore) -> usize {
        let progress = store.followers.iter().flat_map(|follower| &follower.of_db);
        progress.filter(|progress| progress.emptied).count()
    }

    #[test]
    fn whoever_has_all_news_has_the_same_as_the_store() {
        let mut too_many = 0;
        for seed in 1..=4 {
            // splitmix64
            let mut state: u64 = seed;
            let mut below = |n: u64| {
                state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                (z ^ (z >> 31)) % n
            };
            let mut store = test_store(3, 16);
            let mut mirrors: Vec<Mirror> = Vec::new();
            let mut now = UnixMillis(1);
            for i in 0..3_000 {
                let db = below(3) as u32;
                // The names are long, so that a slow mirror gets too many of them now and then.
                let [key, other] = [(); 2].map(|()| {
                    let i = below(100) as usize;
                    format!("key:{i}:{}", "x".repeat(i * 400)).into_bytes()
                });
                match below(100) {
                    0..=44 => {
                        let expire = match below(4) {
                            0 => ExpireWrite::Set(UnixMillis(now.0 + below(100))),
                            _ => ExpireWrite::Clear,
                        };
                        let before = emptied(&store);
                        store.upsert(db, &key, NewValue::Int(i), expire, now);
                        too_many += emptied(&store) - before;
                    }
                    45..=54 => drop(store.delete(db, &key, now)),
                    55..=59 => {
                        let (to, mode) = (below(3) as u32, MoveMode::Rename);
                        store.move_object(db, &key, to, &other, mode, true, now);
                    }
                    60 => drop(store.evict_to_fit(store.used_memory() / 10 * 9, now)),
                    61 => drop(store.remove_where(db, |key| key.len() % 7 == 0)),
                    62 if below(6) == 0 => drop(store.flush_db(db)),
                    63 if below(20) == 0 => drop(store.flush_all()),
                    64 if below(6) == 0 => store.swap_db(db, below(3) as u32),
                    65..=69 => {
                        now.0 += below(20);
                        store.expire_due(now, 10);
                    }
                    70 => store.settle(),
                    71 if mirrors.len() < 4 => {
                        let slowness = [1, 5, 1_000][below(3) as usize];
                        let wanted = (below(2) == 0).then(some);
                        mirrors.push(Mirror::of(&mut store, slowness, wanted));
                    }
                    72 if below(5) == 0 && !mirrors.is_empty() => {
                        let gone = mirrors.remove(below(mirrors.len() as u64) as usize);
                        store.unfollow(gone.id);
                    }
                    73 if !mirrors.is_empty() => {
                        let one = below(mirrors.len() as u64) as usize;
                        mirrors[one].catch_up(&mut store);
                    }
                    _ => {
                        for mirror in &mut mirrors {
                            if below(mirror.slowness) > 0 {
                                continue;
                            }
                            match &mirror.news {
                                None => mirror.ask(&mut store),
                                Some(news) if news.table.is_none() && below(4) == 0 => {
                                    mirror.put_back(&mut store);
                                }
                                Some(_) => drop(mirror.pass_on(&store)),
                            }
                        }
                    }
                }
                for follower in &store.followers {
                    let sets = follower.of_db.iter().map(|progress| &progress.changed);
                    assert_eq!(follower.names, sets.map(KeySet::bytes).sum::<usize>());
                    assert!(follower.names <= most_names(store.used));
                }
            }
            for mut mirror in mirrors {
                mirror.catch_up(&mut store);
            }
        }
        assert!(too_many > 0);
    }
}

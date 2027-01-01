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
//! **Large collections.** If a command changes a few elements of a [`LARGE`] collection, a follower may
//! only want to know which ones those are ([`ShardStore::follow_elements`]). It has to have the rest of
//! the collection already, and exactly as it is here. For everything else that happens to a key, it still
//! has to look up all of it.
//!
//! **Many changes at once.** `FLUSHDB` and `FLUSHALL` are one mark for each database, not a name for each
//! key, unless there are only [a few](A_FEW). After a `SWAPDB`, the two databases are passed on from
//! scratch. The same happens to a database if so many of its keys have changed that their names would take
//! too much memory ([`most_names`]). The names of elements are forgotten first, and their keys count as a
//! whole then.
//!
//! **Order.** The news of one call has to be passed on in the order above, and after the news of the call
//! before. If a key changes between the call and the moment when the follower looks it up, it is in the
//! news again the next time. So it can wait until then ([`ShardStore::is_new_again`]), and everything
//! that is passed on is as it was at the moment of the call.
//!
//! **How far a copy is.** The store counts its changes ([`ShardStore::changes`]). Whoever has passed on
//! all news when the count was `n` has everything up to the change `n`. A key that goes because its time is
//! up is news, but not counted: a copy knows the deadline, too. So nothing is counted any more as soon as
//! nobody may write, although clients that read still come across such keys.

use crate::freeze::FrozenSlot;
use crate::kept::Kept;
use crate::key_set::{Elements, KeySet};
use crate::kvobj::Entry;
use crate::touched::most_elements;
use crate::{Place, ShardStore, slot_index};
use ironcache_storage::{AccountingHook, DataType, EvictionHook};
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
        self.with_elements()
            .map(|changed| (changed.db, changed.key))
    }

    /// The same, but with the elements that have changed, for those who asked for that
    /// ([`ShardStore::follow_elements`]).
    pub fn with_elements(&self) -> impl Iterator<Item = ChangedKey<'_>> + Clone + '_ {
        self.of_db.iter().flat_map(|(db, keys)| {
            keys.iter().map(|(key, elements)| ChangedKey {
                db: *db,
                key,
                elements,
            })
        })
    }
}

/// A key that has changed, or is gone.
#[derive(Debug, Clone, Copy)]
pub struct ChangedKey<'a> {
    pub db: u32,
    pub key: &'a [u8],
    /// Only these elements of a collection have changed, and maybe its deadline. `None`: it can be anything.
    pub elements: Option<Elements<'a>>,
}

/// How far a follower is with all databases of a store.
#[derive(Debug)]
pub(crate) struct Follower {
    id: FollowerId,
    /// `None`: it wants all keys.
    wanted: Option<Wanted>,
    /// Whether it wants to know which elements of a large collection have changed.
    wants_elements: bool,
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
            wants_elements: false,
            of_db: (0..databases).map(progress).collect(),
            names: 0,
            waiting: None,
        }
    }

    /// Something has happened to `key`, which is `at` this database and table. The names of all changed
    /// keys and elements may take up `most` bytes.
    fn note(&mut self, at: (usize, usize), key: &[u8], most: usize) {
        self.note_in(at, key, most, |changed| changed.insert(key));
    }

    /// The same, but only this has changed.
    fn note_edit<'n>(
        &mut self,
        at: (usize, usize),
        key: &[u8],
        edit: Edit<impl Iterator<Item = &'n [u8]>>,
        most: usize,
    ) {
        if !self.wants_elements {
            return self.note(at, key, most);
        }
        self.note_in(at, key, most, |changed| match edit {
            Edit::Named { kind, names, few } => changed.insert_elements(key, kind, names, few),
            Edit::List(kept) => changed.insert_list(key, kept, false),
        });
    }

    /// This follower did not get what these news say about a key, or nobody knows whether it did.
    fn note_again(&mut self, at: (usize, usize), changed: &ChangedKey<'_>, most: usize) {
        let Some(Elements::Named(elements)) = changed.elements else {
            // What is left of a list is of no use without the list as it was before.
            return self.note(at, changed.key, most);
        };
        let edit = Edit::Named {
            kind: elements.kind(),
            names: elements.names(),
            few: usize::MAX,
        };
        self.note_edit(at, changed.key, edit, most);
    }

    fn note_in(
        &mut self,
        (db_idx, slot): (usize, usize),
        key: &[u8],
        most: usize,
        note: impl FnOnce(&mut KeySet),
    ) {
        let progress = &mut self.of_db[db_idx];
        if slot >= progress.next || self.wanted.as_ref().is_some_and(|wanted| !wanted.has(key)) {
            return;
        }
        let before = progress.changed.bytes();
        note(&mut progress.changed);
        self.names += progress.changed.bytes() - before;
        if self.names > most {
            self.shorten(most);
        }
        self.wake();
    }

    /// The names take up more than `most` bytes.
    fn shorten(&mut self, most: usize) {
        let mut names = 0;
        for progress in &mut self.of_db {
            if !progress.changed.is_empty() {
                progress.changed.forget_elements();
                names += progress.changed.bytes();
            }
        }
        self.names = names;
        if names > most {
            let of_db = 0..self.of_db.len();
            if let Some(largest) = of_db.max_by_key(|&db_idx| self.of_db[db_idx].changed.bytes()) {
                self.start_over(largest);
            }
        }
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

/// What a command has done to a collection that is still the same one.
enum Edit<N> {
    /// It has changed the elements with these names in a collection of this kind. If there are more than a few of them, it
    /// is better to pass on everything.
    Named {
        kind: DataType,
        names: N,
        few: usize,
    },
    /// It has left this of a list.
    List(Kept),
}

/// A collection that takes less memory than this is always passed on as a whole. The shard would have
/// nothing to gain: it has to write down the names of the elements as well (measured, ADR-0037).
const LARGE: usize = 1024;

/// The kind of a collection whose elements can be passed on alone, and how many it has.
pub(crate) fn passed_on_in_parts(entry: &Entry) -> Option<(DataType, usize)> {
    let len = entry.collection_len()?;
    (entry.accounted_bytes() >= LARGE).then_some((entry.data_type(), len))
}

/// If a database has less than this part of all keys of the shard, one more or less that is emptied does not
/// matter, and the followers get the names of its keys. Otherwise a small database that is emptied all the
/// time would make every snapshot a full one: a mark is more than a delta can say.
const A_FEW: usize = 8;

/// With more changed keys than this there is hardly a table without one of them.
const MANY: usize = 4096;

/// So many bytes of names of changed keys are worth it for a shard whose data takes `used` bytes. If there
/// are more, it is better to pass on everything than to remember them all.
pub(crate) fn most_names(used: u64) -> usize {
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

    /// From now on, this follower also hears which elements of a large collection have changed
    /// ([`ChangedKeys::with_elements`]). They are of use only for somebody who has got the collection as it was before.
    /// Whoever finds out that this is not so has to ask for all of it ([`Self::note_for`]).
    pub fn follow_elements(&mut self, id: FollowerId) {
        if let Some(at) = self.position(id) {
            self.followers[at].wants_elements = true;
            self.elements_are_wanted = true;
        }
    }

    /// Nobody will ask for the news of this follower any more.
    pub fn unfollow(&mut self, id: FollowerId) {
        self.followers.retain(|follower| follower.id != id);
        let mut followers = self.followers.iter();
        self.elements_are_wanted = followers.any(|follower| follower.wants_elements);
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

    /// This follower did not get news that it has taken, or nobody knows whether it did. So they are new for it
    /// again: these databases were emptied, and then these keys have changed. (A table can't be put back.)
    pub fn put_back(&mut self, id: FollowerId, emptied: &[u32], changed: &ChangedKeys) {
        let (slots, most) = (self.slots, most_names(self.used));
        let Some(at) = self.position(id) else { return };
        let follower = &mut self.followers[at];
        for &db in emptied {
            follower.of_db[db as usize].emptied = true;
        }
        for key in changed.with_elements() {
            follower.note_again((key.db as usize, slot_index(key.key, slots)), &key, most);
        }
    }

    /// Whether something has happened to this key since the follower has taken the news that it is from. Then it does
    /// not have to be passed on now: it is in the next news as well, and those say about it what these do, too.
    pub fn is_new_again(&mut self, id: FollowerId, changed: &ChangedKey<'_>) -> bool {
        let (db, slot) = (changed.db as usize, slot_index(changed.key, self.slots));
        let most = most_names(self.used);
        let Some(at) = self.position(id) else {
            return false;
        };
        let follower = &mut self.followers[at];
        let progress = &follower.of_db[db];
        if slot >= progress.next {
            // It is passed on with its table now, whatever has happened to it.
            return true;
        }
        let is_it = progress.changed.has(changed.key);
        match changed.elements {
            _ if !is_it => {}
            Some(Elements::List(kept)) => {
                follower.note_in((db, slot), changed.key, most, |news| {
                    news.insert_list(changed.key, kept, true);
                });
            }
            _ => follower.note_again((db, slot), changed, most),
        }
        is_it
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

    /// Something has happened to `key`, or it is gone.
    #[inline]
    pub(crate) fn tell_followers(&mut self, place: Place, key: &[u8]) {
        self.count_change();
        self.tell_followers_of_expiry(place, key);
    }

    /// `key` is gone, because its time was up.
    #[inline]
    pub(crate) fn tell_followers_of_expiry(&mut self, place: Place, key: &[u8]) {
        // Most stores have none, and then this is all.
        if !self.followers.is_empty() {
            self.note_change(place, key);
        }
    }

    #[inline(never)]
    fn note_change(&mut self, place: Place, key: &[u8]) {
        let most = most_names(self.used);
        for follower in &mut self.followers {
            follower.note((place.db, place.table), key, most);
        }
    }

    /// The deadline of `key` is another one now, and nothing else about it.
    pub(crate) fn tell_followers_of_deadline(&mut self, place: Place, key: &[u8]) {
        if !self.elements_are_wanted {
            return self.tell_followers(place, key);
        }
        let entry = self.dbs[place.db][place.table].find(place.hash, |entry| entry.key() == key);
        let edited = entry.and_then(passed_on_in_parts);
        self.touched.begin(edited.map_or(0, |(_, len)| len), 0);
        self.tell_followers_of_edit(place, key, edited);
    }

    /// A command has changed the collection at `key` where it is, and maybe its deadline. The elements are those in
    /// [`Self::touched`], if it can be `edited` like that ([`passed_on_in_parts`]).
    #[inline(never)]
    pub(crate) fn tell_followers_of_edit(
        &mut self,
        place: Place,
        key: &[u8],
        edited: Option<(DataType, usize)>,
    ) {
        self.count_change();
        let (at, most) = ((place.db, place.table), most_names(self.used));
        let touched = &self.touched;
        let edit = || match edited? {
            (DataType::List, len) => {
                let kept = touched.kept;
                debug_assert!(kept.count == 0 || kept.after() == len, "{kept:?} of {len}");
                Some(Edit::List(kept))
            }
            (kind, len) => Some(Edit::Named {
                kind,
                names: touched.names()?,
                few: most_elements(len),
            }),
        };
        for follower in &mut self.followers {
            match edit() {
                Some(edit) => follower.note_edit(at, key, edit, most),
                None => follower.note(at, key, most),
            }
        }
        self.touched.clear();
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
    use crate::kvobj::{CollVal, ValueRepr};
    use ironcache_eviction::Policy;
    use ironcache_storage::{
        ActiveExpiry, Admit, CountingAccounting, EncodingThresholds, ExpireWrite, HashValue,
        Keyspace, LexBound, ListValue, MoveMode, NewValue, NewValueOwned, OccupiedEntryMut,
        RmwAction, RmwEntry, RmwStep, ScoreBound, SetValue, Store, UnixMillis, ZAddFlags,
        ZSetValue,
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

    /// What a value looks like `now`, without the fields whose time is up. The elements of a large collection are in no
    /// particular order, and those of a small one can be in another one in a copy.
    fn shown(value: &ValueRepr, now: UnixMillis) -> String {
        match value {
            ValueRepr::Hash(hash) => {
                let is_there =
                    |field: &[u8]| hash.field_ttl(field).is_none_or(|deadline| deadline > now);
                let mut fields = hash.pairs();
                fields.retain(|(field, _)| is_there(field));
                fields.sort_unstable();
                let fields = fields.iter().map(|(field, value)| {
                    let (field_name, value) = (field.escape_ascii(), value.escape_ascii());
                    format!("{field_name}={value} {:?}", hash.field_ttl(field))
                });
                let is_large = hash.encoding() == ironcache_storage::Encoding::HashTable;
                format!("hash, {is_large}, {:?}", fields.collect::<Vec<_>>())
            }
            ValueRepr::Set(set) => {
                let mut members = set.members();
                members.sort_unstable();
                format!("{:?} {members:?}", set.encoding())
            }
            ValueRepr::ZSet(zset) => {
                format!("{:?} {:?}", zset.encoding(), zset.members_with_scores())
            }
            other => format!("{other:?}"),
        }
    }

    /// Everything a store has of what somebody wants, and also keys that should not be there any more, but no fields whose
    /// time is up `now`.
    fn contents(
        store: &TestStore,
        wanted: Option<&Wanted>,
        now: UnixMillis,
    ) -> BTreeMap<(u32, Vec<u8>), String> {
        let is_wanted = |key: &[u8]| wanted.is_none_or(|wanted| wanted.has(key));
        let entries = store.entries().filter(|(_, entry)| is_wanted(entry.key()));
        let entries = entries.map(|(db, entry)| {
            let object = entry.to_kvobj();
            let value = shown(&object.value, now);
            let value = format!("{value} until {:?}", object.expire_at);
            ((db, object.key.into_vec()), value)
        });
        entries.collect()
    }

    /// Somebody who keeps a copy of a store.
    struct Mirror {
        id: FollowerId,
        /// The keys that it wants, if not all.
        wanted: Option<Wanted>,
        /// Whether it wants to know which elements have changed.
        wants_elements: bool,
        copy: TestStore,
        /// What it has asked for, but not passed on yet.
        news: Option<News>,
        /// How long it takes for that.
        slowness: u64,
        /// How many parts of collections it has passed on, and how many keys it did not because they were new again.
        passed_on: [usize; 2],
    }

    impl Mirror {
        fn of(store: &mut TestStore, slowness: u64, wanted: Option<Wanted>) -> Self {
            Mirror {
                id: match &wanted {
                    None => store.follow(BeginsWith::Nothing),
                    Some(wanted) => store.follow_some(BeginsWith::Nothing, wanted.clone()),
                },
                wanted,
                wants_elements: false,
                copy: test_store(store.databases() as u32, 4),
                news: None,
                slowness,
                passed_on: [0; 2],
            }
        }

        fn ask_for_elements(&mut self, store: &mut TestStore) {
            store.follow_elements(self.id);
            self.wants_elements = true;
        }

        fn ask(&mut self, store: &mut TestStore) {
            self.news = store.take_news(self.id);
        }

        /// Pass on what these elements of the collection at `key` are `now`.
        fn pass_on_elements(
            &mut self,
            entry: &Entry,
            db: u32,
            elements: Elements,
            now: UnixMillis,
        ) {
            self.passed_on[0] += 1;
            let limits = &EncodingThresholds::unlimited();
            let deadline = entry.expire_at();
            let names = match elements {
                Elements::Named(named) => named.names(),
                Elements::List(kept) => return self.pass_on_ends(entry, db, kept),
            };
            let is_same = self.copy.change_object(db, entry.key(), deadline, |copy| {
                match (copy, entry.as_coll_val()) {
                    (CollVal::Hash(copy), Some(CollVal::Hash(hash))) => {
                        for name in names {
                            let Some(value) = hash.get(name) else {
                                copy.del(name);
                                continue;
                            };
                            copy.set(name, value, limits);
                            copy.persist_field(name);
                            if let Some(deadline) = hash.field_ttl(name) {
                                copy.set_field_ttl(name, deadline);
                            }
                        }
                        if hash.encoding() == ironcache_storage::Encoding::HashTable {
                            copy.force_large_encoding();
                        }
                        // Nobody has said whether fields whose time is up are still there.
                        copy.len() - copy.count_expired(now) == hash.len() - hash.count_expired(now)
                    }
                    (CollVal::Set(copy), Some(CollVal::Set(set))) => {
                        for name in names {
                            if set.contains(name) {
                                copy.add(name, limits);
                            } else {
                                copy.remove(name);
                            }
                        }
                        match set.encoding() {
                            ironcache_storage::Encoding::HashTable => copy.force_large_encoding(),
                            ironcache_storage::Encoding::ListPack => copy.force_listpack(),
                            _ => {}
                        }
                        copy.len() == set.len()
                    }
                    (CollVal::ZSet(copy), Some(CollVal::ZSet(zset))) => {
                        for name in names {
                            match zset.score(name) {
                                Some(score) => drop(copy.put(name, score, limits)),
                                None => drop(copy.remove(name)),
                            }
                        }
                        if zset.encoding() == ironcache_storage::Encoding::SkipList {
                            copy.force_large_encoding();
                        }
                        copy.len() == zset.len()
                    }
                    _ => unreachable!("the copy is of another kind"),
                }
            });
            assert!(is_same, "{:?}", entry.key().escape_ascii().to_string());
        }

        /// Pass on what has gone and come at the ends of this list.
        fn pass_on_ends(&mut self, entry: &Entry, db: u32, kept: Kept) {
            let limits = &EncodingThresholds::unlimited();
            let Some(CollVal::List(list)) = entry.as_coll_val() else {
                panic!("{:?} is no list", entry.data_type());
            };
            let deadline = entry.expire_at();
            let is_same = self.copy.change_object(db, entry.key(), deadline, |copy| {
                let CollVal::List(copy) = copy else {
                    return false;
                };
                let ([front, back], [new_front, new_back]) = (kept.gone, kept.new);
                assert_eq!(copy.len(), kept.before());
                (0..front).for_each(|_| drop(copy.pop_front(limits)));
                (0..back).for_each(|_| drop(copy.pop_back(limits)));
                for element in list.elements(0..new_front).rev() {
                    copy.push_front(element, limits);
                }
                for element in list.elements(list.len() - new_back..list.len()) {
                    copy.push_back(element, limits);
                }
                copy.set_quicklist(entry.encoding() == ironcache_storage::Encoding::QuickList);
                true
            });
            assert!(is_same, "{:?}", entry.key().escape_ascii().to_string());
        }

        /// Pass on what it has asked for, except for what is new again. Returns whether it has got all tables with that.
        fn pass_on(&mut self, store: &mut TestStore, now: UnixMillis) -> bool {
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
            self.pass_on_keys(store, &news.changed, usize::MAX, now);
            is_last
        }

        /// Pass on so many of these keys.
        fn pass_on_keys(
            &mut self,
            store: &mut TestStore,
            changed: &ChangedKeys,
            most: usize,
            now: UnixMillis,
        ) {
            for changed in changed.with_elements().take(most) {
                let ChangedKey { db, key, elements } = changed;
                if store.is_new_again(self.id, &changed) {
                    self.passed_on[1] += 1;
                    continue;
                }
                assert!(self.wanted.as_ref().is_none_or(|wanted| wanted.has(key)));
                assert!(self.wants_elements || elements.is_none());
                match (store.peek(db, key), elements) {
                    (Some(entry), Some(elements)) => {
                        assert!(elements.are_of(entry));
                        self.pass_on_elements(entry, db, elements, now);
                    }
                    (Some(entry), _) => self.copy.insert_object(db, entry.to_kvobj()),
                    (None, _) => drop(self.copy.delete(db, key, NOW)),
                }
                // It is the same now.
                let [there, here] = [&*store, &self.copy].map(|store| {
                    let entry = store.peek(db, key);
                    entry.map(|entry| shown(&entry.to_kvobj().value, now))
                });
                assert_eq!(there, here, "{}", key.escape_ascii());
            }
        }

        /// It does not know how much of what it has asked for it could pass on, so it has to ask again. Tables are not among
        /// it. So many keys have arrived.
        fn put_back(&mut self, store: &mut TestStore, arrived: usize, now: UnixMillis) {
            let news = self.news.take().unwrap();
            assert!(news.table.is_none());
            if arrived > 0 {
                for &db in &news.emptied {
                    self.copy.flush_db(db);
                }
                self.pass_on_keys(store, &news.changed, arrived, now);
            }
            store.put_back(self.id, &news.emptied, &news.changed);
        }

        /// Pass on everything, and see whether the copy is right.
        fn catch_up(&mut self, store: &mut TestStore, now: UnixMillis) {
            let mut is_done = false;
            // For each table, and once more for the keys.
            for _ in 0..1_000 {
                if self.news.is_none() {
                    self.ask(store);
                }
                is_done = self.pass_on(store, now) && store.changed_keys(self.id) == Some(0);
                if is_done {
                    break;
                }
            }
            assert!(is_done, "there is no end");
            let expected = contents(store, self.wanted.as_ref(), now);
            assert_eq!(contents(&self.copy, None, now), expected);
            // It removes keys and fields whose time is up when the store does not have them any more, and only then.
            self.copy.set_passive(true);
            self.copy.set_gone_there(store.gone_before());
            while self.copy.has_overdue(now) {
                assert_eq!(self.copy.expire_due(now, 2), 0);
            }
            self.copy.set_gone_there(None);
            assert!(self.copy.all_deadlines_have_timers());
            assert_eq!(contents(&self.copy, None, now), expected);
            let end = store.gone_before().unwrap_or(NOW);
            let first = self.copy.entries().filter_map(|(_, entry)| {
                let deadlines = [entry.expire_at(), entry.first_field_deadline()];
                deadlines.into_iter().flatten().min()
            });
            assert!(first.min().is_none_or(|first| first >= end), "{end:?}");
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

    /// Give a hash these fields.
    fn set_fields(store: &mut TestStore, key: &str, fields: impl Iterator<Item = String>) {
        store.rmw_mut(0, key.as_bytes(), NOW, |entry| {
            let fields = fields.map(|field| (field.into_bytes(), b"value".to_vec()));
            let action = match entry {
                RmwEntry::OccupiedMut(mut entry) => {
                    let hash = entry.as_hash_mut().unwrap();
                    for (field, value) in fields {
                        hash.set(&field, &value, &EncodingThresholds::defaults());
                    }
                    RmwAction::Mutated
                }
                _ => RmwAction::Insert(NewValueOwned::hash(fields.collect())),
            };
            RmwStep {
                action,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
    }

    /// The keys that have changed, and how many of their elements if it does not go for everything about them.
    fn changed(store: &mut TestStore, id: FollowerId) -> Vec<(String, Option<usize>)> {
        let changed = store.take_news(id).unwrap().changed;
        let changed = changed.with_elements().map(|changed| {
            let elements = changed.elements.map(|elements| match elements {
                Elements::Named(named) => named.names().count(),
                Elements::List(kept) => kept.new.iter().sum(),
            });
            (String::from_utf8_lossy(changed.key).into_owned(), elements)
        });
        changed.collect()
    }

    /// Do something to the fields of a hash.
    fn edit_fields(
        store: &mut TestStore,
        key: &str,
        edit: impl FnOnce(&mut dyn HashValue) -> RmwAction,
    ) {
        store.rmw_mut(0, key.as_bytes(), NOW, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                panic!("the hash is there");
            };
            RmwStep {
                action: edit(entry.as_hash_mut().unwrap()),
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
    }

    /// Do something to a list.
    fn edit_it(store: &mut TestStore, key: &str, edit: impl FnOnce(&mut dyn ListValue)) {
        store.rmw_mut(0, key.as_bytes(), NOW, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                panic!("the list is there");
            };
            edit(entry.as_list_mut().unwrap());
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
    }

    #[test]
    fn of_a_large_list_only_what_is_new_is_passed_on() {
        let mut store = test_store(1, 16);
        let limits = &EncodingThresholds::defaults();
        for (key, len) in [("small", 5), ("large", 1_000)] {
            let elements = (0..len).map(|i| format!("element {i}").into_bytes());
            let list = NewValueOwned::list(elements.collect());
            store.rmw(0, key.as_bytes(), NOW, |_| RmwStep {
                action: RmwAction::Insert(list),
                expire: ExpireWrite::Unchanged,
                reply: (),
            });
        }
        let [id, other] = [(); 2].map(|()| store.follow(BeginsWith::Everything));
        store.follow_elements(id);
        let news = |elements| [("small".to_owned(), None), ("large".to_owned(), elements)];
        for key in ["small", "large"] {
            edit_it(&mut store, key, |list| list.push_back(b"new", limits));
            edit_it(&mut store, key, |list| {
                list.push_front(b"new", limits);
                assert!(list.pop_back(limits).is_some());
                assert!(list.pop_back(limits).is_some());
            });
        }
        assert_eq!(changed(&mut store, id), news(Some(1)));
        assert_eq!(changed(&mut store, other), news(None));
        // Only the deadline.
        for key in ["small", "large"] {
            store.rmw(0, key.as_bytes(), NOW, |_| RmwStep {
                action: RmwAction::Keep,
                expire: ExpireWrite::Set(UnixMillis(100)),
                reply: (),
            });
        }
        assert_eq!(changed(&mut store, id), news(Some(0)));
        // It does not matter how many are new, as long as something is left.
        edit_it(&mut store, "large", |list| {
            (0..5_000).for_each(|_| list.push_back(b"new", limits));
            list.trim(999, -1, limits);
        });
        assert_eq!(changed(&mut store, id), news(Some(5_000))[1..]);
        edit_it(&mut store, "large", |list| list.trim(1, -1, limits));
        edit_it(&mut store, "large", |list| {
            list.trim(4_999, -1, limits);
            (0..100).for_each(|_| list.push_back(b"new", limits));
            assert!(list.pop_front(limits).is_some());
        });
        assert_eq!(changed(&mut store, id), news(None)[1..]);
        // With this it is small, and then large again.
        for (len, is_part) in [(3, false), (1_000, false), (1_001, true)] {
            edit_it(&mut store, "large", |list| {
                list.trim(0, 2.max(len - 3), limits);
                while (list.len() as i64) < len {
                    list.push_back(b"new", limits);
                }
            });
            let elements = is_part.then_some(2);
            assert_eq!(changed(&mut store, id), news(elements)[1..], "{len}");
        }
        // It changes again before it is its turn. So it waits for the next news, and those are about both changes.
        edit_it(&mut store, "large", |list| list.push_front(b"1", limits));
        let earlier = store.take_news(id).unwrap().changed;
        let large = earlier.with_elements().next().unwrap();
        assert!(!store.is_new_again(id, &large));
        assert_eq!(changed(&mut store, id), []);
        edit_it(&mut store, "large", |list| list.push_back(b"2", limits));
        assert!(store.is_new_again(id, &large));
        assert_eq!(changed(&mut store, id), news(Some(2))[1..]);
    }

    #[test]
    fn only_large_collections_are_passed_on_in_parts() {
        let mut store = test_store(1, 16);
        let fields = |range: std::ops::Range<u32>| range.map(|i| format!("field {i}"));
        set_fields(&mut store, "small", fields(0..3));
        set_fields(&mut store, "large", fields(0..1_000));
        let [id, other] = [(); 2].map(|()| store.follow(BeginsWith::Everything));
        store.follow_elements(id);
        let count = store.changes().load(Ordering::Relaxed);

        let parts = |parts: &[(&str, Option<usize>)]| -> Vec<_> {
            let parts = parts.iter().map(|&(key, parts)| (key.to_owned(), parts));
            parts.collect()
        };
        for key in ["small", "large"] {
            set_fields(&mut store, key, fields(1..2));
            set_fields(&mut store, key, fields(1..3));
        }
        let expected = parts(&[("small", None), ("large", Some(2))]);
        assert_eq!(changed(&mut store, id), expected);
        assert_eq!(
            changed(&mut store, other),
            parts(&[("small", None), ("large", None)])
        );
        assert_eq!(store.changes().load(Ordering::Relaxed), count + 4);

        // Only the deadline.
        for key in ["small", "large"] {
            store.rmw(0, key.as_bytes(), NOW, |_| RmwStep {
                action: RmwAction::Keep,
                expire: ExpireWrite::Set(UnixMillis(100)),
                reply: (),
            });
        }
        assert_eq!(
            changed(&mut store, id),
            parts(&[("small", None), ("large", Some(0))])
        );

        // A quarter of them, at once or one after the other, and then one more.
        for (first, last, expected) in [(0, 250, Some(250)), (0, 251, None)] {
            set_fields(&mut store, "large", fields(first..last));
            assert_eq!(changed(&mut store, id), parts(&[("large", expected)]));
            for i in first..last {
                set_fields(&mut store, "large", fields(i..i + 1));
            }
            assert_eq!(changed(&mut store, id), parts(&[("large", expected)]));
        }
        // It has become large with this, or it is something new.
        set_fields(&mut store, "small", fields(0..1_000));
        assert_eq!(changed(&mut store, id), parts(&[("small", None)]));
        store.delete(0, b"large", NOW);
        set_fields(&mut store, "large", fields(0..1_000));
        set_fields(&mut store, "large", fields(0..1));
        assert_eq!(changed(&mut store, id), parts(&[("large", None)]));
        // One of two fields is more than a quarter, but this is still less than both.
        let long = |range: std::ops::Range<u32>| range.map(|i| i.to_string() + &"x".repeat(1_000));
        set_fields(&mut store, "few", long(0..2));
        changed(&mut store, id);
        set_fields(&mut store, "few", long(0..1));
        assert_eq!(changed(&mut store, id), parts(&[("few", Some(1))]));

        // Once nobody wants to know about elements any more, the store does not look for them.
        store.unfollow(other);
        assert!(store.elements_are_wanted);
        store.unfollow(id);
        assert!(!store.elements_are_wanted);
    }

    /// Whoever has a copy of a hash knows when the time of each field is up.
    #[test]
    fn nobody_hears_of_what_nobody_could_see_any_more() {
        let mut store = test_store(1, 16);
        set_fields(&mut store, "large", (0..1_000).map(|i| i.to_string()));
        set_fields(&mut store, "small", ["1".to_owned()].into_iter());
        for (key, field, deadline) in [
            ("large", "5", 100),
            ("large", "6", 200),
            ("small", "1", 200),
        ] {
            edit_fields(&mut store, key, |hash| {
                hash.set_field_ttl(field.as_bytes(), UnixMillis(deadline));
                RmwAction::Mutated
            });
        }
        let [id, other] = [(); 2].map(|()| store.follow(BeginsWith::Everything));
        store.follow_elements(id);
        let count = store.changes();
        let before = count.load(Ordering::Relaxed);
        // A command comes across the first of them, and the store finds the others.
        edit_fields(&mut store, "large", |hash| {
            assert_eq!(hash.reap_expired_fields(UnixMillis(100), usize::MAX), 1);
            RmwAction::Tidied
        });
        for id in [id, other] {
            assert_eq!(changed(&mut store, id), []);
        }
        assert_eq!(store.expire_due(UnixMillis(1_000), 10), 0);
        assert!(store.peek(0, b"small").is_none());
        // Only the key that has gone with them is news, as any other whose time is up.
        for id in [id, other] {
            assert_eq!(changed(&mut store, id), [("small".to_owned(), None)]);
        }
        assert_eq!(count.load(Ordering::Relaxed), before);

        // If a command does something else, too, only that is news.
        edit_fields(&mut store, "large", |hash| {
            hash.set_field_ttl(b"7", NOW);
            assert_eq!(hash.reap_expired_fields(NOW, usize::MAX), 1);
            hash.set(b"8", b"new", &EncodingThresholds::defaults());
            RmwAction::Mutated
        });
        assert_eq!(count.load(Ordering::Relaxed), before + 1);
        // To give it a deadline was a change.
        assert_eq!(changed(&mut store, id), [("large".to_owned(), Some(2))]);
        assert_eq!(changed(&mut store, other), [("large".to_owned(), None)]);
    }

    #[test]
    fn with_too_many_names_the_elements_are_forgotten_first() {
        let mut store = test_store(2, 16);
        let long = |i: usize| format!("{i}:{}", "x".repeat(1_000));
        set_fields(&mut store, "large", (0..5_000).map(long));
        set_fields(&mut store, "other", (0..1_000).map(long));
        let id = store.follow(BeginsWith::Everything);
        store.follow_elements(id);
        let most = most_names(store.used);
        assert_eq!(most, 1024 * 1024);
        set_fields(&mut store, "other", (0..1).map(long));
        set_fields(&mut store, "large", (0..1_000).map(long));
        assert!(store.followers[0].names > most / 10 * 9);
        set_fields(&mut store, "large", (1_000..1_100).map(long));
        // Nothing has to begin from scratch for that.
        assert!(store.followers[0].names < 1_000);
        assert_eq!(store.changed_keys(id), Some(2));
        set_fields(&mut store, "other", (1..2).map(long));
        let whole = ["other", "large"].map(|key| (key.to_owned(), None));
        assert_eq!(changed(&mut store, id), whole);
        // The next time, it is as before.
        set_fields(&mut store, "other", (0..1).map(long));
        assert_eq!(changed(&mut store, id), [("other".to_owned(), Some(1))]);
        // This one alone would be too much.
        set_fields(&mut store, "large", (0..1_100).map(long));
        assert_eq!(changed(&mut store, id), [("large".to_owned(), None)]);
        assert!(store.touched.names().unwrap().next().is_none());
    }

    #[test]
    fn a_database_with_too_many_changed_keys_is_passed_on_again() {
        let mut store = test_store(2, 256);
        put(&mut store, 1, "before");
        let mut mirror = Mirror::of(&mut store, 1, None);
        mirror.catch_up(&mut store, NOW);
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
        mirror.catch_up(&mut store, NOW);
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

    /// Do something to a hash. Returns whether anything has changed.
    fn edit_hash(hash: &mut dyn HashValue, now: UnixMillis, below: &mut Below<'_>) -> RmwAction {
        let limits = &EncodingThresholds::defaults();
        let mut has_changed = false;
        match below(12) {
            0..=4 => {
                for _ in 0..=below(3) {
                    let (field, value) = (name(below(60)), name(below(5)));
                    hash.set(&field, &value, limits);
                    hash.persist_field(&field);
                    has_changed = true;
                }
            }
            5 => has_changed = hash.set_nx(&name(below(60)), b"new", limits),
            6 | 7 => {
                for _ in 0..=below(12) {
                    has_changed |= hash.del(&name(below(60)));
                }
            }
            8 | 9 => {
                // Now and then, the time of many is up at once.
                let (count, at) = (
                    [1, 1, 40][below(3) as usize],
                    UnixMillis(now.0 + below(100)),
                );
                for _ in 0..count {
                    let field = name(below(60));
                    has_changed |= hash.contains(&field);
                    hash.set_field_ttl(&field, at);
                }
            }
            10 => {
                let with_deadline = |field: &Vec<u8>| hash.field_ttl(field).is_some();
                if let Some(field) = hash.fields().into_iter().find(with_deadline) {
                    has_changed = hash.persist_field(&field);
                }
            }
            _ => {
                let most = below(9) as usize;
                let removed = hash.reap_expired_fields(now, most);
                assert!(removed <= most);
                if removed > 0 {
                    return RmwAction::Tidied;
                }
            }
        }
        if has_changed {
            RmwAction::Mutated
        } else {
            RmwAction::Keep
        }
    }

    /// The same with a set.
    fn edit_set(set: &mut dyn SetValue, below: &mut Below<'_>) -> bool {
        let limits = &EncodingThresholds::defaults();
        let mut has_changed = false;
        match below(8) {
            0..=3 => {
                for _ in 0..=below(3) {
                    has_changed |= set.add(&name(below(60)), limits);
                }
            }
            4..=6 => {
                for _ in 0..=below(12) {
                    has_changed |= set.remove(&name(below(60)));
                }
            }
            _ => {
                let count = below(set.len() as u64 / 2 + 1) as usize;
                let first = below((set.len() - count) as u64) as usize;
                set.remove_at((first..first + count).rev().collect());
                has_changed = count > 0;
            }
        }
        has_changed
    }

    /// The same with a sorted set.
    fn edit_zset(zset: &mut dyn ZSetValue, below: &mut Below<'_>) -> bool {
        let limits = &EncodingThresholds::defaults();
        let flags = ZAddFlags::default();
        let mut has_changed = false;
        let len = zset.len() as u64;
        let bound = |score: u64| ScoreBound::inclusive(score as f64);
        match below(16) {
            0..=5 => {
                for _ in 0..=below(3) {
                    let (member, score) = (name(below(60)), below(30) as f64);
                    has_changed |= zset.add(&member, score, flags, limits).changed;
                }
            }
            6 | 7 => {
                let (member, delta) = (name(below(60)), below(3) as f64);
                let is_there = zset.score(&member).is_some();
                zset.incr(&member, delta, flags, limits);
                has_changed = !is_there || delta > 0.0;
            }
            8..=10 => {
                for _ in 0..=below(12) {
                    has_changed |= zset.remove(&name(below(60)));
                }
            }
            11 => has_changed = !zset.pop_min(below(3) as usize).is_empty(),
            12 => has_changed = !zset.pop_max(below(3) as usize).is_empty(),
            13 => {
                let (start, stop) = (below(len) as i64, below(len) as i64);
                has_changed = zset.remove_range_by_rank(start - 5, stop - 5) > 0;
            }
            14 => {
                let min = below(30);
                has_changed = zset.remove_range_by_score(bound(min), bound(min + 1)) > 0;
            }
            _ => {
                let min = LexBound::Inclusive(name(below(60)));
                let max = LexBound::Exclusive(name(below(60)));
                has_changed = zset.remove_range_by_lex(&min, &max) > 0;
            }
        }
        has_changed
    }

    /// The same with a list.
    fn edit_list(list: &mut dyn ListValue, below: &mut Below<'_>) -> bool {
        let limits = &EncodingThresholds::defaults();
        let len = list.len();
        let [one, other] = [(); 2].map(|()| name(below(60)));
        match below(16) {
            0..=3 => (0..=below(3)).for_each(|_| list.push_front(&name(below(60)), limits)),
            4..=7 => (0..=below(3)).for_each(|_| list.push_back(&name(below(60)), limits)),
            8 | 9 => (0..=below(4)).for_each(|_| drop(list.pop_front(limits))),
            10 | 11 => (0..=below(4)).for_each(|_| drop(list.pop_back(limits))),
            12 => return list.set(below(80) as i64 - 40, &one, limits),
            13 => drop(list.insert_before(&one, &other, limits)),
            14 => drop(list.insert_after(&one, &other, limits)),
            15 if below(2) == 0 => {
                list.remove_matching(below(5) as i64 - 2, &one, limits);
            }
            _ => list.trim(below(4) as i64, -1 - below(4) as i64, limits),
        }
        // Nothing of this leaves as many as before.
        list.len() != len
    }

    type Below<'a> = dyn FnMut(u64) -> u64 + 'a;

    /// The name of an element. Some of them are numbers.
    fn name(number: u64) -> Vec<u8> {
        match number % 4 {
            0 => number.to_string().into_bytes(),
            _ => format!("{number}:{}", "x".repeat(number as usize)).into_bytes(),
        }
    }

    /// Do something to a collection, or put a new one there.
    fn edit(store: &mut TestStore, db: u32, now: UnixMillis, below: &mut Below<'_>) {
        // There are only a few of them, so that much happens to each.
        let [key, other] = [(); 2].map(|()| format!("collection:{}", below(6)).into_bytes());
        let mode = match below(100) {
            0..=2 => Some(MoveMode::Rename),
            3..=5 => Some(MoveMode::Copy),
            _ => None,
        };
        if let Some(mode) = mode {
            store.move_object(db, &key, below(3) as u32, &other, mode, true, now);
            return;
        }
        let expire = match below(12) {
            0 => ExpireWrite::Set(UnixMillis(now.0 + below(100))),
            1 => ExpireWrite::Clear,
            _ => ExpireWrite::Unchanged,
        };
        let edit = |entry: &mut OccupiedEntryMut<'_>, below: &mut Below<'_>| {
            let has_changed = match entry.data_type() {
                DataType::Hash => return Some(edit_hash(entry.as_hash_mut()?, now, below)),
                DataType::Set => edit_set(entry.as_set_mut()?, below),
                DataType::ZSet => edit_zset(entry.as_zset_mut()?, below),
                DataType::List => edit_list(entry.as_list_mut()?, below),
                DataType::String | DataType::Stream => return None,
            };
            Some(if has_changed {
                RmwAction::Mutated
            } else {
                RmwAction::Keep
            })
        };
        store.rmw_mut(db, &key, now, |entry| {
            let action = match entry {
                RmwEntry::OccupiedMut(mut entry) if below(100) > 0 => edit(&mut entry, below),
                _ => None,
            };
            let action = action.unwrap_or_else(|| {
                let names = (0..=below(60)).map(name);
                let new = match below(4) {
                    0 => NewValueOwned::hash(names.map(|name| (name.clone(), name)).collect()),
                    1 => NewValueOwned::set(names.collect()),
                    2 => NewValueOwned::list(names.collect()),
                    _ => NewValueOwned::zset(names.zip((0..20).map(f64::from).cycle()).collect()),
                };
                RmwAction::Replace(new)
            });
            RmwStep {
                action,
                expire,
                reply: (),
            }
        });
    }

    /// How many databases some follower has to pass on again.
    fn emptied(store: &TestStore) -> usize {
        let progress = store.followers.iter().flat_map(|follower| &follower.of_db);
        progress.filter(|progress| progress.emptied).count()
    }

    #[test]
    fn whoever_has_all_news_has_the_same_as_the_store() {
        let (mut too_many, mut passed_on) = (0, [0; 2]);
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
                if below(2) == 0 {
                    edit(&mut store, db, now, &mut below);
                }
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
                        let mut mirror = Mirror::of(&mut store, slowness, wanted);
                        if below(3) > 0 {
                            mirror.ask_for_elements(&mut store);
                        }
                        mirrors.push(mirror);
                    }
                    72 if below(5) == 0 && !mirrors.is_empty() => {
                        let gone = mirrors.remove(below(mirrors.len() as u64) as usize);
                        store.unfollow(gone.id);
                        passed_on = [0, 1].map(|i| passed_on[i] + gone.passed_on[i]);
                    }
                    73 if !mirrors.is_empty() => {
                        let one = below(mirrors.len() as u64) as usize;
                        mirrors[one].catch_up(&mut store, now);
                    }
                    _ => {
                        for mirror in &mut mirrors {
                            if below(mirror.slowness) > 0 {
                                continue;
                            }
                            match &mirror.news {
                                None => mirror.ask(&mut store),
                                Some(news) if news.table.is_none() && below(4) == 0 => {
                                    let arrived = below(news.changed.len() as u64 + 1);
                                    mirror.put_back(&mut store, arrived as usize, now);
                                }
                                Some(_) => drop(mirror.pass_on(&mut store, now)),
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
                mirror.catch_up(&mut store, now);
                passed_on = [0, 1].map(|i| passed_on[i] + mirror.passed_on[i]);
            }
        }
        assert!(too_many > 0);
        assert!(passed_on.iter().all(|&count| count > 100), "{passed_on:?}");
    }
}

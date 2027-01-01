// SPDX-License-Identifier: MIT OR Apache-2.0
//! Removing keys and fields of hashes whose deadline has passed (EXPIRATION.md).
//!
//! That no client sees such a key is up to [`ShardStore::find_alive`], which every access goes
//! through, and the commands on hashes leave such fields out. This module frees the memory of what
//! nobody asks for. It goes by a timing wheel.
//!
//! An object has one timer, for whatever of it is over first: the object itself, or a field
//! ([`Times::first`]). Whatever gives it a deadline (a command, a snapshot, a primary, another node),
//! it goes through one of three functions, and they start the timer: [`ShardStore::put_object`],
//! [`ShardStore::set_entry_expire`], and [`ShardStore::change_first_field`] after an edit of a hash
//! where it is. When the time of a field is up, the timer is started again for the next one.
//!
//! A timer names its key by the table that the key is in and by its hash, so it takes 16 bytes,
//! however long the key is. The wheel cannot look a timer up, so it stays when its key is deleted or
//! gets another deadline. An object therefore knows the number of its timer, one byte
//! ([`Entry::timer`]), and a timer with another number is an old one. Two timers of a key can have
//! the same number by chance. Then the older one may stay until the deadline, which does no harm.
//!
//! When the deadline of a key moves on, as that of a session does with each request, the key keeps
//! its timer ([`comes_in_time`]). That comes out too early, and is started again for the deadline that
//! the key has by then. So there is one timer for such a key, however often its deadline moves, and it
//! is looked at once in the time that the key has to live.
//!
//! A hash can have very many fields that are over at the same time. Then one call removes only some of
//! them, and the timer waits for its next turn ([`TimingWheel::set_aside`]).

use crate::hash::TableHash;
use crate::kvobj::{CollVal, Entry};
use crate::{Bucket, HashTable, Place, Removal, ShardStore};
use ironcache_config::{EventClass, notify};
use ironcache_expiry::{Timer, TimingWheel};
use ironcache_storage::changes::{self, Changed};
use ironcache_storage::{
    AccountingHook, ActiveExpiry, EvictionHook, HashValue, MAX_TABLES, UnixMillis,
};
use std::hash::BuildHasher;
use std::sync::Arc;

/// The number of timers that starting one looks at when there are too many.
const LOOKS: usize = 4;

/// The number of timers that a shard may have on top of one and a half for each object with a
/// deadline. Otherwise one with a single lock, which clients take and release all the time, would
/// clean up a few hundred bytes with every command.
const SLACK: usize = 64;

/// The bits of [`Timer::tag`] that are the number of the timer. The others are the table.
const NUMBER_BITS: u32 = 8;

const _: () = assert!(MAX_TABLES <= 1 << (u32::BITS - NUMBER_BITS));

/// The deadline of an object, and the first one of its fields if it is a hash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Times {
    pub(crate) key: Option<UnixMillis>,
    pub(crate) field: Option<UnixMillis>,
}

impl Times {
    #[inline]
    pub(crate) fn of(entry: &Entry) -> Self {
        Times {
            key: entry.expire_at(),
            field: entry.first_field_deadline(),
        }
    }

    /// The one that comes first. That is what the timer of the object is for.
    #[inline]
    pub(crate) fn first(self) -> Option<UnixMillis> {
        match (self.key, self.field) {
            (Some(key), Some(field)) => Some(key.min(field)),
            (key, field) => key.or(field),
        }
    }
}

/// What a shard has to remember about deadlines, apart from what is in the objects.
#[derive(Debug)]
pub(crate) struct Timers {
    wheel: TimingWheel,
    keyspaces: Keyspaces,
    /// Where the number of the next timer comes from.
    sequence: u64,
    /// What the shard counts for the wheel ([`ShardStore::used`]).
    counted: usize,
}

impl Timers {
    pub(crate) fn new(now: UnixMillis) -> Self {
        Timers {
            wheel: TimingWheel::new(now),
            keyspaces: Keyspaces::default(),
            sequence: 0,
            counted: 0,
        }
    }

    /// The number for a new timer, never 0. It must not follow the order of the keys: if they were
    /// counted, a client that goes round 255 keys would give each of them the same number every
    /// time.
    #[inline]
    pub(crate) fn next_number(&mut self) -> u8 {
        self.sequence = self
            .sequence
            .wrapping_mul(0x5851_F42D_4C95_7F2D)
            .wrapping_add(1);
        ((self.sequence >> 56) as u8).max(1)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.wheel.bytes()
    }

    pub(crate) fn swap_dbs(&mut self, a: usize, b: usize) {
        self.keyspaces.swap(a as u32, b as u32);
    }
}

/// How many keys have a deadline, and what the deadlines add up to.
#[derive(Debug)]
pub(crate) struct Deadlines {
    /// The keys with a deadline in all databases, and the hashes that have a field with one. One that
    /// is both counts twice.
    all: usize,
    of_db: Vec<DeadlinesOfDb>,
}

#[derive(Debug, Clone, Default)]
struct DeadlinesOfDb {
    /// The keys with a deadline, and the sum of the deadlines.
    keys: usize,
    sum: u128,
    /// The hashes that have a field with a deadline.
    hashes: usize,
}

impl Deadlines {
    pub(crate) fn new(databases: usize) -> Self {
        Deadlines {
            all: 0,
            of_db: vec![DeadlinesOfDb::default(); databases],
        }
    }

    /// The deadlines of an object in the database `db` were `old` and are `new` now.
    #[inline]
    pub(crate) fn change(&mut self, db: usize, old: Times, new: Times) {
        if let Some(UnixMillis(new)) = new.key {
            self.all += 1;
            let of_db = &mut self.of_db[db];
            of_db.keys += 1;
            of_db.sum += u128::from(new);
        }
        if let Some(UnixMillis(old)) = old.key {
            self.all -= 1;
            let of_db = &mut self.of_db[db];
            of_db.keys -= 1;
            of_db.sum -= u128::from(old);
        }
        match (old.field, new.field) {
            (None, Some(_)) => {
                self.all += 1;
                self.of_db[db].hashes += 1;
            }
            (Some(_), None) => {
                self.all -= 1;
                self.of_db[db].hashes -= 1;
            }
            _ => {}
        }
    }

    /// The database `db` has no keys any more.
    pub(crate) fn clear(&mut self, db: usize) {
        let of_db = std::mem::take(&mut self.of_db[db]);
        self.all -= of_db.keys + of_db.hashes;
    }

    pub(crate) fn swap_dbs(&mut self, a: usize, b: usize) {
        self.of_db.swap(a, b);
    }

    /// How many keys of the database `db` have a deadline, and the average of these deadlines.
    pub(crate) fn of_db(&self, db: usize) -> (usize, UnixMillis) {
        let of_db = &self.of_db[db];
        let average = of_db.sum / (of_db.keys as u128).max(1);
        (of_db.keys, UnixMillis(average as u64))
    }
}

/// Which keyspace each database shows. SWAPDB exchanges two of them, and the timers for their keys,
/// which may be millions, should not have to be changed for that. So a timer names the keyspace.
/// Until the first swap, each database shows the keyspace with its own number.
#[derive(Debug, Default)]
struct Keyspaces {
    /// `(of_db[db], db_of[keyspace])` at the same index. Empty until the first swap, and only as
    /// long as the highest database that took part in one.
    maps: Vec<(u32, u32)>,
}

impl Keyspaces {
    fn of_db(&self, db: u32) -> u32 {
        let map = self.maps.get(db as usize);
        map.map_or(db, |&(keyspace, _)| keyspace)
    }

    fn db_of(&self, keyspace: u32) -> u32 {
        let map = self.maps.get(keyspace as usize);
        map.map_or(keyspace, |&(_, db)| db)
    }

    fn swap(&mut self, a: u32, b: u32) {
        for new in self.maps.len() as u32..=a.max(b) {
            self.maps.push((new, new));
        }
        let (in_a, in_b) = (self.of_db(a), self.of_db(b));
        self.maps[a as usize].0 = in_b;
        self.maps[b as usize].0 = in_a;
        self.maps[in_a as usize].1 = b;
        self.maps[in_b as usize].1 = a;
    }
}

/// Whether the timer of an object does for its `new` first deadline, when that was `old` before: it may
/// come out too early, but not too late.
#[inline]
pub(crate) fn comes_in_time(old: Option<UnixMillis>, new: Option<UnixMillis>) -> bool {
    old.is_some() && old <= new
}

/// Where the key is that `timer` is for.
fn place(timer: Timer, keyspaces: &Keyspaces, slots: usize) -> Place {
    let table = (timer.tag >> NUMBER_BITS) as usize;
    Place {
        db: keyspaces.db_of((table / slots) as u32) as usize,
        table: table % slots,
        hash: timer.hash,
    }
}

/// Whether `entry` is the object that `timer` was started for, and has had no other one since.
fn is_for(timer: Timer, entry: &Entry, hasher: &TableHash) -> bool {
    u32::from(entry.timer()) == timer.tag % (1 << NUMBER_BITS)
        && hasher.hash_one(entry.key()) == timer.hash
}

/// The deadlines of the object that `timer` is for, or `None` if it is an old one. This is not a use of
/// the key.
fn times_of(
    timer: Timer,
    dbs: &[Vec<Arc<HashTable<Entry>>>],
    keyspaces: &Keyspaces,
    slots: usize,
    hasher: &TableHash,
) -> Option<Times> {
    let place = place(timer, keyspaces, slots);
    let table = dbs.get(place.db)?.get(place.table)?;
    let entry = table.find(place.hash, |entry| is_for(timer, entry, hasher))?;
    Some(Times::of(entry))
}

impl<E: EvictionHook, A: AccountingHook> ShardStore<E, A> {
    /// Tell the store what time it is, before it holds any keys. (A consuming builder.)
    ///
    /// A store that is not told finds out with the first [`ActiveExpiry::expire_due`]. It then has
    /// to go through all timers that were started until then.
    #[must_use]
    pub fn starting_at(mut self, now: UnixMillis) -> Self {
        debug_assert!(self.timers.wheel.is_empty());
        self.timers = Timers::new(now);
        self
    }

    /// There is no key with an earlier deadline than this, and no field of a hash. `None`: nobody knows that
    /// at the moment.
    #[must_use]
    pub fn gone_before(&self) -> Option<UnixMillis> {
        self.timers.wheel.done_before()
    }

    /// For the copy of another node's data ([`Self::set_passive`]): there, this is the answer of [`Self::gone_before`]. If there
    /// are still such keys and fields here, they go with the next calls of [`ActiveExpiry::expire_due`]. Before anything new
    /// comes from there, this has to be `None` again: if its clock was set back, that can be a key with an earlier deadline.
    pub fn set_gone_there(&mut self, before: Option<UnixMillis>) {
        self.gone_there = before;
    }

    /// Up to which time the deadlines count, if it is `now`. On a replica a key goes when it is gone at the primary.
    #[inline]
    fn due_at(&self, now: UnixMillis) -> Option<UnixMillis> {
        if self.passive {
            self.gone_there
        } else {
            Some(now)
        }
    }

    /// Start a timer for the new first deadline of the object at this place. It must have the `number`
    /// ([`Entry::set_timer`]) already.
    #[inline]
    pub(crate) fn start_timer(&mut self, place: Place, number: u8, deadline: UnixMillis) {
        let keyspace = self.timers.keyspaces.of_db(place.db as u32) as usize;
        let table = keyspace * self.slots + place.table;
        debug_assert!(table < MAX_TABLES);
        let hash = place.hash;
        let tag = (table as u32) << NUMBER_BITS | u32::from(number);
        self.timers.wheel.register(deadline, Timer { hash, tag });
        self.trim_timers(LOOKS);
    }

    /// The first deadline of a field is another one after an edit of the hash where it is, or there is none any more. The
    /// hash is `at` this place, and its deadlines were `old` before.
    #[inline(never)]
    pub(crate) fn change_first_field(&mut self, place: Place, at: Bucket, old: Times) {
        let number = self.timers.next_number();
        let table = self.slot_table_mut(place.db, place.table);
        let entry = table
            .get_bucket_mut(at)
            .expect("the table is still the same");
        let new = Times::of(entry);
        let keeps_timer = comes_in_time(old.first(), new.first());
        let first = new.first().filter(|_| !keeps_timer);
        if first.is_some() {
            entry.set_timer(number);
        }
        self.deadlines.change(place.db, old, new);
        if let Some(first) = first {
            self.start_timer(place, number, first);
        }
    }

    /// [`ActiveExpiry::expire_due`] when there is something to do.
    ///
    /// Up to `max` fields go as well. Hashes wait for one another, so that as many fields of each as possible go at once: that
    /// is less work, and clients hear of it less often. Keys do not wait for hashes.
    fn remove_due(&mut self, now: UnixMillis, max: usize) -> u64 {
        let (mut removed, mut fields) = (0, max);
        // Those that are waiting come first.
        for _ in 0..max {
            if fields == 0 {
                break;
            }
            let Some(timer) = self.timers.wheel.next_set_aside() else {
                break;
            };
            removed += self.take_turn(timer, now, &mut fields);
        }
        for timer in self.timers.wheel.advance(now, max) {
            removed += self.take_turn(timer, now, &mut fields);
        }
        self.count_timers();
        removed
    }

    /// Remove the key that `timer` is for, or those of its fields whose time is up. At most so many `fields` go, and if that
    /// is not enough, the hash has to wait. Returns how many keys have gone, if it is up to this store to count them.
    fn take_turn(&mut self, timer: Timer, now: UnixMillis, fields: &mut usize) -> u64 {
        let (keyspaces, slots) = (&self.timers.keyspaces, self.slots);
        let found = times_of(timer, &self.dbs, keyspaces, slots, &self.hasher);
        // Nothing to do for an old timer.
        let Some((of_key, first)) = found.and_then(|found| Some((found.key, found.first()?)))
        else {
            return 0;
        };
        if now <= first {
            // It has come out too early: the deadline has moved on, or the wheel did not know better.
            self.timers.wheel.register(first, timer);
            return 0;
        }
        let place = place(timer, keyspaces, slots);
        if of_key.is_none_or(|deadline| now <= deadline) {
            if *fields == 0 {
                self.timers.wheel.set_aside(timer);
            } else {
                let gone = self.remove_due_fields(place, timer, now, *fields);
                *fields = fields.saturating_sub(gone);
            }
            return 0;
        }
        let hasher = self.hasher.clone();
        let is_it = |entry: &Entry| is_for(timer, entry, &hasher);
        let Some(entry) = self.remove_entry(place, is_it, Removal::Due) else {
            return 0;
        };
        // The primary of a passive store has counted it, and told those who want to hear of it.
        if !self.passive {
            // Costs one flag test unless keyspace notifications are on (PROD-8).
            notify::record(EventClass::Expired, "expired", entry.key(), place.db as u32);
        }
        self.throw_away(entry, 0);
        u64::from(!self.passive)
    }

    /// Remove fields with a deadline before `now` from the hash that `timer` is for, at most so many, and the hash as well
    /// if nothing is left of it. Returns how many fields that were.
    ///
    /// Followers do not hear of fields: a copy of the hash has these deadlines, too.
    fn remove_due_fields(
        &mut self,
        place: Place,
        timer: Timer,
        now: UnixMillis,
        most: usize,
    ) -> usize {
        let hasher = self.hasher.clone();
        let is_it = |entry: &Entry| is_for(timer, entry, &hasher);
        let table = self.slot_table_mut(place.db, place.table);
        let Some(entry) = table.find_mut(place.hash, is_it) else {
            return 0;
        };
        let (old, was) = (Times::of(entry), entry.accounted_bytes());
        let Some(CollVal::Hash(hash)) = entry.as_coll_val_mut() else {
            return 0;
        };
        let gone = hash.remove_due(now, most);
        let is_empty = hash.is_empty();
        let (new, is) = (Times::of(entry), entry.accounted_bytes());
        let key: Box<[u8]> = entry.key().into();
        self.account_change(place.db, place.table, was, is);
        self.deadlines.change(place.db, old, new);
        let (db, is_primary) = (place.db as u32, !self.passive);
        if is_primary {
            notify::record(EventClass::Hash, "hexpired", &key, db);
        }
        if is_empty {
            self.remove_entry(place, is_it, Removal::Due);
            if is_primary {
                notify::record(EventClass::Generic, "del", &key, db);
            }
            return gone;
        }
        self.touch_watch(db, &key);
        changes::tell(Changed::Dropped(&key));
        match new.first() {
            Some(first) if first < now => self.timers.wheel.set_aside(timer),
            Some(first) => self.timers.wheel.register(first, timer),
            None => {}
        }
        gone
    }

    /// Keep the count of what this shard's data costs up to date after a change of the wheel.
    #[inline]
    fn count_timers(&mut self) {
        let (was, is) = (self.timers.counted, self.timers.wheel.bytes());
        if is != was {
            self.account_any_change(was, is);
            self.timers.counted = is;
        }
    }

    /// Whether each object has a timer that comes out in time for its first deadline, if it has any. For
    /// tests: this must always be so.
    #[doc(hidden)]
    #[must_use]
    pub fn all_deadlines_have_timers(&self) -> bool {
        let mut found: Vec<*const u8> = Vec::new();
        for (timer, at) in self.timers.wheel.iter() {
            let place = place(timer, &self.timers.keyspaces, self.slots);
            let table = self.dbs.get(place.db).and_then(|db| db.get(place.table));
            let is_it = |entry: &Entry| {
                is_for(timer, entry, &self.hasher) && Times::of(entry).first() >= Some(at)
            };
            found.extend(
                table
                    .and_then(|t| t.find(timer.hash, is_it))
                    .map(|e| e.key().as_ptr()),
            );
        }
        found.sort_unstable();
        let entries = self.dbs.iter().flatten().flat_map(|table| table.iter());
        entries
            .filter(|entry| Times::of(entry).first().is_some())
            .all(|entry| found.binary_search(&entry.key().as_ptr()).is_ok())
    }

    /// The number of timers, old ones included. For tests.
    #[doc(hidden)]
    #[must_use]
    pub fn timers(&self) -> usize {
        self.timers.wheel.len()
    }
}

impl<E: EvictionHook, A: AccountingHook> ActiveExpiry for ShardStore<E, A> {
    #[inline]
    fn expire_due(&mut self, now: UnixMillis, max: usize) -> u64 {
        match self.due_at(now) {
            Some(at) if self.timers.wheel.is_behind(at) => self.remove_due(at, max),
            _ => 0,
        }
    }

    #[inline]
    fn has_overdue(&self, now: UnixMillis) -> bool {
        let at = self.due_at(now);
        at.is_some_and(|at| self.timers.wheel.is_behind(at))
    }

    #[inline]
    fn trim_timers(&mut self, looks: usize) {
        let all = self.deadlines.all;
        if all == 0 {
            // All of them are old. After a FLUSHALL, for example.
            self.timers.wheel.clear();
        } else if self.timers.wheel.len() > all + all / 2 + SLACK {
            let Timers {
                wheel, keyspaces, ..
            } = &mut self.timers;
            let (dbs, slots, hasher) = (&self.dbs, self.slots, &self.hasher);
            wheel.sweep(looks, |timer| {
                times_of(timer, dbs, keyspaces, slots, hasher)?.first()
            });
        }
        self.count_timers();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_keyspace_is_where_the_swaps_have_brought_it() {
        let mut keyspaces = Keyspaces::default();
        let mut model: Vec<u32> = (0..20).collect();
        let mut state = 1u32;
        let mut number = || {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) % 20
        };
        for _ in 0..1_000 {
            let (a, b) = (number(), number());
            keyspaces.swap(a, b);
            model.swap(a as usize, b as usize);
            for (db, &keyspace) in (0..).zip(&model) {
                assert_eq!(keyspaces.of_db(db), keyspace);
                assert_eq!(keyspaces.db_of(keyspace), db);
            }
        }
        assert_eq!((keyspaces.of_db(20), keyspaces.db_of(20)), (20, 20));
    }

    #[test]
    fn the_numbers_of_timers_do_not_repeat_in_a_pattern() {
        let mut timers = Timers::new(UnixMillis(0));
        // Whatever the number of keys that get their timers in turn, a new timer rarely has the
        // number of the one before it.
        for keys in 1..=1_024 {
            let mut last = vec![0; keys];
            let mut same = 0;
            for turn in 0..20 * keys {
                let number = timers.next_number();
                assert!(number > 0);
                same += u32::from(last[turn % keys] == number);
                last[turn % keys] = number;
            }
            assert!(same as usize <= 2 + keys / 2, "{same} for {keys} keys");
        }
    }
}

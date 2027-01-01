// SPDX-License-Identifier: MIT OR Apache-2.0
//! Removing keys whose deadline has passed (EXPIRATION.md).
//!
//! That no client sees such a key is up to [`ShardStore::find_alive`], which every access goes
//! through. This module frees the memory of the keys that nobody asks for. It goes by a timing
//! wheel. Whatever gives a key a deadline (a command, a snapshot, a primary, another node), it goes
//! through one of two functions, [`ShardStore::put_object`] and [`ShardStore::set_entry_expire`],
//! and they start a timer for it.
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

use crate::hash::TableHash;
use crate::kvobj::Entry;
use crate::{HashTable, Place, Removal, ShardStore};
use ironcache_config::{EventClass, notify};
use ironcache_expiry::{Timer, TimingWheel};
use ironcache_storage::{AccountingHook, ActiveExpiry, EvictionHook, MAX_TABLES, UnixMillis};
use std::hash::BuildHasher;
use std::sync::Arc;

/// The number of timers that starting one looks at when there are too many.
const LOOKS: usize = 4;

/// The number of timers that a shard may have on top of one and a half for each key with a
/// deadline. Otherwise one with a single lock, which clients take and release all the time, would
/// clean up a few hundred bytes with every command.
const SLACK: usize = 64;

/// The bits of [`Timer::tag`] that are the number of the timer. The others are the table.
const NUMBER_BITS: u32 = 8;

const _: () = assert!(MAX_TABLES <= 1 << (u32::BITS - NUMBER_BITS));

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
    /// The keys with a deadline in all databases.
    keys: usize,
    /// For each database its keys with a deadline, and the sum of the deadlines.
    of_db: Vec<(usize, u128)>,
}

impl Deadlines {
    pub(crate) fn new(databases: usize) -> Self {
        Deadlines {
            keys: 0,
            of_db: vec![(0, 0); databases],
        }
    }

    /// The deadline of a key in the database `db` was `old` and is `new` now.
    #[inline]
    pub(crate) fn change(&mut self, db: usize, old: Option<UnixMillis>, new: Option<UnixMillis>) {
        if let Some(UnixMillis(new)) = new {
            self.keys += 1;
            let (keys, sum) = &mut self.of_db[db];
            *keys += 1;
            *sum += u128::from(new);
        }
        if let Some(UnixMillis(old)) = old {
            self.keys -= 1;
            let (keys, sum) = &mut self.of_db[db];
            *keys -= 1;
            *sum -= u128::from(old);
        }
    }

    /// The database `db` has no keys any more.
    pub(crate) fn clear(&mut self, db: usize) {
        let (keys, _) = std::mem::take(&mut self.of_db[db]);
        self.keys -= keys;
    }

    pub(crate) fn swap_dbs(&mut self, a: usize, b: usize) {
        self.of_db.swap(a, b);
    }

    /// How many keys of the database `db` have a deadline, and the average of these deadlines.
    pub(crate) fn of_db(&self, db: usize) -> (usize, UnixMillis) {
        let (keys, sum) = self.of_db[db];
        let average = sum / (keys as u128).max(1);
        (keys, UnixMillis(average as u64))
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

/// Whether the timer of a key does for its `new` deadline, when that was `old` before: it may come out
/// too early, but not too late.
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

/// The deadline that `timer` is for, or `None` if it is an old one. This is not a use of the key.
fn deadline_of(
    timer: Timer,
    dbs: &[Vec<Arc<HashTable<Entry>>>],
    keyspaces: &Keyspaces,
    slots: usize,
    hasher: &TableHash,
) -> Option<UnixMillis> {
    let place = place(timer, keyspaces, slots);
    let table = dbs.get(place.db)?.get(place.table)?;
    let entry = table.find(place.hash, |entry| is_for(timer, entry, hasher))?;
    entry.expire_at()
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

    /// There is no key with an earlier deadline than this. `None`: nobody knows that at the moment.
    #[must_use]
    pub fn gone_before(&self) -> Option<UnixMillis> {
        self.timers.wheel.done_before()
    }

    /// For the copy of another node's data ([`Self::set_passive`]): there, this is the answer of [`Self::gone_before`]. If there
    /// are still such keys here, they go with the next calls of [`ActiveExpiry::expire_due`]. Before anything new comes from
    /// there, this has to be `None` again: if its clock was set back, that can be a key with an earlier deadline.
    pub fn set_gone_there(&mut self, before: Option<UnixMillis>) {
        self.gone_there = before;
    }

    /// Up to which time the deadlines of the keys count, if it is `now`. On a replica a key goes when it is gone at the primary.
    #[inline]
    fn due_at(&self, now: UnixMillis) -> Option<UnixMillis> {
        if self.passive {
            self.gone_there
        } else {
            Some(now)
        }
    }

    /// Start a timer for the new deadline of the key at this place. The object must have its `number`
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

    /// [`ActiveExpiry::expire_due`] when there is something to do.
    fn remove_due(&mut self, now: UnixMillis, max: usize) -> u64 {
        let mut removed = 0;
        for timer in self.timers.wheel.advance(now, max) {
            let (keyspaces, slots) = (&self.timers.keyspaces, self.slots);
            let deadline = deadline_of(timer, &self.dbs, keyspaces, slots, &self.hasher);
            // Nothing to do for an old timer.
            let Some(deadline) = deadline else { continue };
            if now <= deadline {
                // It has come out too early: the deadline has moved on, or the wheel did not know better.
                self.timers.wheel.register(deadline, timer);
                continue;
            }
            let place = place(timer, keyspaces, slots);
            let hasher = self.hasher.clone();
            let is_it = |entry: &Entry| is_for(timer, entry, &hasher);
            if let Some(entry) = self.remove_entry(place, is_it, Removal::Due) {
                // Its primary has counted it, and told those who want to hear of it.
                if self.passive {
                    continue;
                }
                removed += 1;
                // Costs one flag test unless keyspace notifications are on (PROD-8).
                notify::record(EventClass::Expired, "expired", entry.key(), place.db as u32);
            }
        }
        self.count_timers();
        removed
    }

    /// Keep the count of what this shard's data costs up to date after a change of the wheel.
    #[inline]
    fn count_timers(&mut self) {
        let (was, is) = (self.timers.counted, self.timers.wheel.bytes());
        if is != was {
            self.account_change(was, is);
            self.timers.counted = is;
        }
    }

    /// Whether each key with a deadline has a timer that comes out in time. For tests: it must always
    /// have one.
    #[doc(hidden)]
    #[must_use]
    pub fn all_deadlines_have_timers(&self) -> bool {
        let mut found: Vec<*const u8> = Vec::new();
        for (timer, at) in self.timers.wheel.iter() {
            let place = place(timer, &self.timers.keyspaces, self.slots);
            let table = self.dbs.get(place.db).and_then(|db| db.get(place.table));
            let is_it =
                |entry: &Entry| is_for(timer, entry, &self.hasher) && entry.expire_at() >= Some(at);
            found.extend(
                table
                    .and_then(|t| t.find(timer.hash, is_it))
                    .map(|e| e.key().as_ptr()),
            );
        }
        found.sort_unstable();
        let entries = self.dbs.iter().flatten().flat_map(|table| table.iter());
        entries
            .filter(|entry| entry.expire_at().is_some())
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
        let keys = self.deadlines.keys;
        if keys == 0 {
            // All of them are old. After a FLUSHALL, for example.
            self.timers.wheel.clear();
        } else if self.timers.wheel.len() > keys + keys / 2 + SLACK {
            let Timers {
                wheel, keyspaces, ..
            } = &mut self.timers;
            let (dbs, slots, hasher) = (&self.dbs, self.slots, &self.hasher);
            wheel.sweep(looks, |timer| {
                deadline_of(timer, dbs, keyspaces, slots, hasher)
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

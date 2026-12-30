// SPDX-License-Identifier: MIT OR Apache-2.0
//! Going through the keys of a database: the steps of a `SCAN`, and a random key.
//!
//! The server remembers nothing between two steps of a `SCAN`. All that the second one gets is the
//! cursor, so this has to name a place that is still the right one when keys have come and gone and
//! tables have grown and shrunk in the meantime. A key that is there from the first step to the last
//! must not be missed.
//!
//! The order is: one table of the database after the other, and in each of them by what the hashes
//! of the keys begin with. Neither ever changes for a key. A segment of the index holds all keys of
//! its table whose hashes begin with the same bits, so a step takes whole segments, and it finds the
//! next one without looking at any other key. What it costs depends on `COUNT`, not on how many keys
//! there are. A segment that was split or merged since the last step has less or more of the same
//! order. What comes before the place in the cursor is left out then, so no key comes twice.
//!
//! | Bits of a cursor | |
//! |---|---|
//! | 0 to 11 | a mark of the hash function |
//! | 12 to 31 | the place in the table: what the hashes there begin with |
//! | 32 to 39 | the shard, which only the coordinator knows ([`ScanCursor::on_shard`]) |
//! | 40 to 63 | the number of the table |
//!
//! With the usual 256 tables a cursor is less than 2^48. Some clients read it as a floating-point
//! number, and get this one right.
//!
//! Every process has a hash function of its own ([`TableHash`]), so the places in the cursors of another
//! one mean nothing here. That happens after a restart, or when the calls of a client go to several
//! replicas in turn. But a key is in the same table everywhere. So the step returns all keys of that
//! table, whatever `COUNT` says, and the next one begins with the table after it. In this way each
//! step gets further, wherever it runs, and the client has seen everything in the end. For this there
//! have to be as many shards and tables there as here.

use crate::hash::TableHash;
use crate::{Entry, HashTable};
use ironcache_dashtable::index::PLACE_BITS;
use ironcache_storage::{MAX_TABLES, ScanCursor};
use std::cell::Cell;
use std::hash::BuildHasher;
use std::sync::Arc;

const MARK_BITS: u32 = 12;
const TABLE_SHIFT: u32 = ScanCursor::SHARD_SHIFT + ScanCursor::SHARD_BITS;
const _: () = assert!(MARK_BITS + PLACE_BITS == ScanCursor::SHARD_SHIFT);
const _: () = assert!((MAX_TABLES - 1) as u64 <= u64::MAX >> TABLE_SHIFT);

/// A step does not go through more tables than this. By default a database has only 256, but there may
/// be thousands of times as many, and nearly all of them empty.
const MOST_TABLES: usize = 4096;

/// Where a step begins: at the first key of `table` whose hash begins with `place` or something greater.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Position {
    table: usize,
    place: u32,
}

impl Position {
    fn of(cursor: ScanCursor) -> Self {
        Position {
            table: (cursor.0 >> TABLE_SHIFT) as usize,
            place: (cursor.0 >> MARK_BITS) as u32 % (1 << PLACE_BITS),
        }
    }

    fn table(table: usize) -> Self {
        Position { table, place: 0 }
    }

    /// This is never [`ScanCursor::START`], because every step gets further than the beginning.
    fn cursor(self, mark: u64) -> ScanCursor {
        let place = u64::from(self.place) << MARK_BITS;
        ScanCursor((self.table as u64) << TABLE_SHIFT | place | mark)
    }
}

/// By this a cursor shows which hash function its place is for. One time in 4,096 two of them have the
/// same.
fn mark_of(hasher: &TableHash) -> u64 {
    hasher.hash_one(b"mark") >> (64 - MARK_BITS)
}

/// Visit about `count` entries of a database from `cursor` on. Returns where the next step begins, or
/// [`ScanCursor::START`] if nothing is left.
pub(crate) fn step(
    tables: &[Arc<HashTable<Entry>>],
    hasher: &TableHash,
    cursor: ScanCursor,
    count: usize,
    mut visit: impl FnMut(&Entry),
) -> ScanCursor {
    let mark = mark_of(hasher);
    let mut position = Position::of(cursor);
    let last = position.table.saturating_add(MOST_TABLES);
    let visited = Cell::new(0);
    let mut visit = |entry: &Entry| {
        visited.set(visited.get() + 1);
        visit(entry);
    };
    // The beginning of a table is the same place for everyone.
    if position.place > 0 && cursor.0 % (1 << MARK_BITS) != mark {
        if let Some(table) = tables.get(position.table) {
            table.iter().for_each(&mut visit);
        }
        position = Position::table(position.table + 1);
    }
    while let Some(table) = tables.get(position.table) {
        // Empty tables do not count, so that nobody has to come back only because of them.
        let is_enough = visited.get() >= count.max(1) && !table.is_empty();
        if is_enough || position.table == last {
            return position.cursor(mark);
        }
        position = match visit_from(table, hasher, position.place, &mut visit) {
            Some(place) => Position { place, ..position },
            None => Position::table(position.table + 1),
        };
    }
    ScanCursor::START
}

/// Visit all entries of `table` whose hashes begin like `place` or a little later. Returns the place where
/// the rest begins, if there is one.
#[cfg(not(feature = "hashbrown-index"))]
fn visit_from(
    table: &HashTable<Entry>,
    hasher: &TableHash,
    place: u32,
    visit: impl FnMut(&Entry),
) -> Option<u32> {
    table.visit_from(place, |entry| hasher.hash_one(entry.key()), visit)
}

/// The same for a table without segments. It has to look at all of its entries each time.
#[cfg(feature = "hashbrown-index")]
fn visit_from(
    table: &HashTable<Entry>,
    hasher: &TableHash,
    place: u32,
    visit: impl FnMut(&Entry),
) -> Option<u32> {
    // Parts of about 32 to 64 entries.
    let depth = (table.len() / 32).max(1).ilog2().min(PLACE_BITS);
    let part = place >> (PLACE_BITS - depth);
    let next = (part + 1) << (PLACE_BITS - depth);
    let place_of = |entry: &Entry| (hasher.hash_one(entry.key()) >> (64 - PLACE_BITS)) as u32;
    let is_its_turn = |entry: &&Entry| (place..next).contains(&place_of(entry));
    table.iter().filter(is_its_turn).for_each(visit);
    (next < 1 << PLACE_BITS).then_some(next)
}

/// The entry at the place `pick` of a database (counted round and round), or the next one after it that
/// `is_wanted`.
pub(crate) fn pick(
    tables: &[Arc<HashTable<Entry>>],
    pick: u64,
    is_wanted: impl Fn(&Entry) -> bool,
) -> Option<&Entry> {
    let entries: usize = tables.iter().map(|table| table.len()).sum();
    let mut before = pick.checked_rem(entries as u64)? as usize;
    let mut first = 0;
    while before >= tables[first].len() {
        before -= tables[first].len();
        first += 1;
    }
    let (earlier, later) = tables.split_at(first);
    let from_there = later.iter().flat_map(|table| table.iter()).skip(before);
    let and_round = earlier.iter().chain(&later[..1]);
    from_there
        .chain(and_round.flat_map(|table| table.iter()))
        .find(|entry| is_wanted(entry))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ShardStore, seed_hashes};
    use ironcache_storage::{ExpireWrite, Keyspace, NewValue, Store, UnixMillis};
    use std::collections::BTreeSet;
    use std::ops::ControlFlow;

    const NOW: UnixMillis = UnixMillis(1_000);

    /// A store with `keys` keys in `tables` tables, whose hash function comes from `seed`.
    fn store(seed: u64, tables: usize, keys: u32) -> ShardStore {
        seed_hashes(seed);
        let mut store = ShardStore::new(1).with_slots_per_db(tables);
        for i in 0..keys {
            put(&mut store, i, ExpireWrite::Clear);
        }
        store
    }

    fn put(store: &mut ShardStore, i: u32, until: ExpireWrite) {
        store.upsert(0, &i.to_be_bytes(), NewValue::Int(1), until, UnixMillis(0));
    }

    fn number(key: &[u8]) -> u32 {
        u32::from_be_bytes(key.try_into().unwrap())
    }

    /// One step of a `SCAN` with `COUNT 10`: where it goes on, and what it has looked at.
    fn step(store: &mut ShardStore, cursor: ScanCursor) -> (ScanCursor, Vec<u32>) {
        let mut seen = Vec::new();
        let (next, keys) = store.scan_step(0, cursor, 10, NOW, |key, _| {
            seen.push(number(key));
            true
        });
        assert!(keys.iter().map(|key| number(key)).eq(seen.iter().copied()));
        (next, seen)
    }

    /// All steps from `cursor` on.
    fn steps(store: &mut ShardStore, mut cursor: ScanCursor) -> Vec<Vec<u32>> {
        let mut steps = Vec::new();
        loop {
            let (next, seen) = step(store, cursor);
            steps.push(seen);
            if next.is_start() {
                return steps;
            }
            assert!(next > cursor, "it goes on");
            cursor = next;
        }
    }

    #[test]
    fn a_step_costs_the_same_however_many_keys_there_are() {
        for keys in [0, 3, 10, 1_000, 100_000] {
            let mut store = store(1, 256, keys);
            let mut steps = steps(&mut store, ScanCursor::START);
            let last = steps.pop().unwrap();
            assert_eq!(last.is_empty(), keys == 0, "nobody came for nothing");
            assert_eq!(steps.is_empty(), keys <= 10);
            for seen in &steps {
                assert!((10..150).contains(&seen.len()), "{}", seen.len());
            }
            let mut seen = [steps.concat(), last].concat();
            seen.sort_unstable();
            assert!(seen.into_iter().eq(0..keys));
        }
        // Whoever reads the cursors as floating-point numbers gets every one of them right.
        let greatest = Position::table(255).cursor(u64::from(u32::MAX));
        assert!(greatest.0 < 1 << 48);
    }

    /// A key that is exactly where the last step has ended has not come yet.
    #[test]
    fn a_step_begins_exactly_at_its_place() {
        let mut store = store(1, 4, 1_000);
        for i in 0..1_000_u32 {
            let key = i.to_be_bytes();
            let there = Position {
                table: crate::slot_index(&key, 4),
                place: (store.hasher.hash_one(key) >> (64 - PLACE_BITS)) as u32,
            };
            let cursor = there.cursor(mark_of(&store.hasher));
            assert!(step(&mut store, cursor).1.contains(&i));
        }
    }

    /// Whoever counts keys in this way must not count one twice.
    #[test]
    fn a_key_that_stays_comes_once_while_others_come_and_go() {
        let stay = 500;
        let mut store = store(1, 4, stay);
        for come in [true, false, true, false] {
            let mut others = stay..stay * 20;
            let mut change = |store: &mut ShardStore, count| {
                for i in others.by_ref().take(count) {
                    if come {
                        put(store, i, ExpireWrite::Clear);
                    } else {
                        assert!(store.delete(0, &i.to_be_bytes(), NOW));
                    }
                }
            };
            let mut seen = Vec::new();
            let mut cursor = ScanCursor::START;
            loop {
                let (next, more) = step(&mut store, cursor);
                seen.extend(more);
                if next.is_start() {
                    break;
                }
                cursor = next;
                change(&mut store, 1_000);
            }
            change(&mut store, usize::MAX);
            seen.sort_unstable();
            assert!(seen.is_sorted_by(|a, b| a < b), "one has come twice");
            seen.retain(|&i| i < stay);
            assert!(seen.into_iter().eq(0..stay));
        }
    }

    #[test]
    fn a_scan_goes_on_after_a_restart() {
        let keys = 1_000;
        // Here all keys of a table are at another place than there.
        let (mut before, mut after) = (store(1, 4, keys), store(2, 4, keys));
        let all = steps(&mut before, ScanCursor::START).len();
        let mut cursor = ScanCursor::START;
        let mut seen = Vec::new();
        for _ in 1..all {
            let (next, more) = step(&mut before, cursor);
            seen.extend(more);
            cursor = next;
            let rest = steps(&mut after, cursor).concat();
            // Only the keys of one of the four tables may come again.
            assert!(seen.len() + rest.len() < keys as usize * 3 / 2);
            let both: BTreeSet<u32> = seen.iter().chain(&rest).copied().collect();
            assert!(both.into_iter().eq(0..keys));
        }
    }

    #[test]
    fn a_scan_that_goes_from_one_replica_to_the_other_comes_to_an_end() {
        let keys = 1_000;
        let mut replicas = [1, 2, 3].map(|seed| store(seed, 4, keys));
        let mut cursor = ScanCursor::START;
        let mut seen = BTreeSet::new();
        for turn in 0.. {
            let (next, more) = step(&mut replicas[turn % 3], cursor);
            seen.extend(more);
            if next.is_start() {
                break;
            }
            assert!(next > cursor, "it goes on");
            cursor = next;
        }
        assert!(seen.into_iter().eq(0..keys));
    }

    #[test]
    fn empty_tables_do_not_hold_up_the_shard() {
        let tables = 8 * MOST_TABLES;
        let mut store = store(1, tables, 3);
        let steps = steps(&mut store, ScanCursor::START);
        assert_eq!(steps.len(), 8);
        let mut seen = steps.concat();
        seen.sort_unstable();
        assert_eq!(seen, [0, 1, 2]);
    }

    #[test]
    fn any_number_is_a_cursor() {
        let mut store = store(1, 4, 1_000);
        for shift in 0..64 {
            for cursor in [1 << shift, u64::MAX >> shift, u64::MAX << shift] {
                // The coordinator has taken the shard out of it.
                let (_, mut cursor) = ScanCursor(cursor).split();
                for left in (0..200).rev() {
                    cursor = step(&mut store, cursor).0;
                    if cursor.is_start() {
                        break;
                    }
                    assert!(left > 0, "it does not come to an end");
                }
            }
        }
    }

    /// The server refuses such a `COUNT`. But whoever goes on until the end has to get there.
    #[test]
    fn a_step_gets_further_even_if_nobody_wants_a_key() {
        let mut store = store(1, 4, 1_000);
        let mut cursor = ScanCursor::START;
        loop {
            let (next, _) = store.scan_step(0, cursor, 0, NOW, |_, _| true);
            if next.is_start() {
                break;
            }
            assert!(next > cursor, "it goes on");
            cursor = next;
        }
    }

    #[test]
    fn each_key_comes_once_until_somebody_has_enough() {
        let mut store = store(1, 4, 1_000);
        for i in 100..200 {
            put(&mut store, i, ExpireWrite::Set(UnixMillis(NOW.0 - 1)));
        }
        let visit = |most| {
            let mut seen = Vec::new();
            store.visit_keys(0, NOW, |key| {
                seen.push(number(key));
                if seen.len() == most {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            });
            seen
        };
        assert_eq!(visit(5), visit(usize::MAX)[..5]);
        let mut seen = visit(usize::MAX);
        seen.sort_unstable();
        assert!(seen.into_iter().eq((0..100).chain(200..1_000)));
    }

    #[test]
    fn a_random_key_can_be_any_key() {
        let mut store = store(1, 4, 100);
        let pick = |store: &mut ShardStore, pick| {
            let key = store.random_key(0, pick, NOW)?;
            Some(number(&key))
        };
        let picked: BTreeSet<_> = (0..100).map(|i| pick(&mut store, i)).collect();
        assert!(picked.into_iter().eq((0..100).map(Some)));
        assert_eq!(pick(&mut store, 107), pick(&mut store, 7));
        // Now most of them have expired, and it takes the next one that has not.
        for i in 1..100 {
            put(&mut store, i, ExpireWrite::Set(UnixMillis(NOW.0 - 1)));
        }
        assert!((0..100).all(|i| pick(&mut store, i) == Some(0)));
        put(&mut store, 0, ExpireWrite::Set(UnixMillis(NOW.0 - 1)));
        assert_eq!(pick(&mut store, u64::MAX), None);
        store.flush_db(0);
        assert_eq!(pick(&mut store, 1), None);
    }
}

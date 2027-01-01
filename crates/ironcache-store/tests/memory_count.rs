// SPDX-License-Identifier: MIT OR Apache-2.0
//! `used_memory()` is what the store's data costs the allocator (ADR-0034).
//!
//! The store never adds it all up: each write adds what it changes, and each collection knows what
//! its elements cost. So these tests make random writes of every kind and hold the sum against a
//! full recount, and against what jemalloc has handed to this thread. jemalloc is the global
//! allocator of this test binary, as it is the server's.
//!
//! The same writes also show whether each key with a deadline has a timer that is for it, however it
//! came by the key and the deadline.

// There is no jemalloc for MSVC, and miri cannot run it.
#![cfg(not(any(target_env = "msvc", miri)))]

use ironcache_eviction::{Policy, map_policy_name};
use ironcache_storage::{
    AccountingHook, ActiveExpiry, Admit, EncodingThresholds, ExpireWrite, Keyspace, MoveMode,
    NewValue, NewValueOwned, OccupiedEntryMut, RmwAction, RmwEntry, RmwStep, ScanCursor, SetValue,
    Store, UnixMillis, ZAddFlags, allocated_size,
};
use ironcache_store::{FrozenSlot, ShardStore, seed_hashes};
use std::cell::Cell;
use std::rc::Rc;

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The bytes this thread has allocated and not freed yet, by the allocator's own count.
fn live() -> u64 {
    let allocated = tikv_jemalloc_ctl::thread::allocatedp::read().unwrap();
    let freed = tikv_jemalloc_ctl::thread::deallocatedp::read().unwrap();
    allocated.get() - freed.get()
}

/// What the store tells its accounting hook.
#[derive(Debug, Default, Clone)]
struct Told {
    total: Rc<Cell<u64>>,
    held: Rc<Cell<u64>>,
}

impl AccountingHook for Told {
    fn add(&mut self, bytes: usize) {
        self.total.set(self.total.get() + bytes as u64);
    }

    fn sub(&mut self, bytes: usize) {
        self.total.set(self.total.get() - bytes as u64);
    }

    fn set_held(&mut self, bytes: usize) {
        self.held.set(bytes as u64);
    }
}

type TestStore = ShardStore<Policy, Told>;

/// splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// Text of a random length, mostly short.
    fn text(&mut self) -> Vec<u8> {
        let len = match self.below(20) {
            0 => self.below(3_000),
            1..=4 => self.below(200),
            _ => self.below(24),
        };
        vec![b'a' + self.below(26) as u8; len as usize]
    }

    /// An element of a collection, from a small enough choice to come up again. Many are integers,
    /// for the sake of intsets.
    fn element(&mut self) -> Vec<u8> {
        let i = self.below(60);
        match self.below(8) {
            0 => format!("element-{i}").into_bytes(),
            1 => vec![b'e'; i as usize * 3],
            _ => i.to_string().into_bytes(),
        }
    }
}

/// A store under random writes, with everything needed to check what it counts.
struct Bench {
    store: TestStore,
    told: Told,
    /// [`live`] when the store had its tables and no key.
    empty: u64,
    /// The running save, if there is one.
    save: Vec<FrozenSlot>,
    now: UnixMillis,
    rng: Rng,
}

const DATABASES: u32 = 2;

impl Bench {
    fn new(policy: &str, seed: u64) -> Self {
        let policy = map_policy_name(policy, seed).unwrap();
        let told = Told::default();
        let mut now = UnixMillis(1_000);
        // Few enough tables that each has to grow and shrink.
        let mut store = ShardStore::with_hooks(DATABASES, policy, told.clone())
            .with_slots_per_db(4)
            .starting_at(now);
        for db in 0..DATABASES {
            store.reserve(db, 0);
        }
        // The first SWAPDB and the first timers that move down a level make room for that, once and
        // for all.
        store.swap_db(0, 1);
        store.swap_db(0, 1);
        for after in [10_000, 20_000] {
            let at = ExpireWrite::Set(UnixMillis(now.0 + after));
            store.upsert(0, b"first", NewValue::Int(1), at, now);
        }
        while store.has_overdue(UnixMillis(30_000)) {
            store.expire_due(UnixMillis(30_000), 1);
        }
        now.0 = 30_000;
        let mut bench = Bench {
            store,
            told,
            empty: 0,
            save: Vec::new(),
            now,
            rng: Rng(seed),
        };
        bench.remove_all();
        assert_eq!(bench.store.used_memory(), 0);
        bench.empty = live();
        bench
    }

    /// FLUSHALL, and free everything.
    fn remove_all(&mut self) {
        self.store.flush_all();
        self.free_all();
        for db in 0..DATABASES {
            self.make_tables(db);
        }
    }

    /// A flush takes the tables away, and the next write makes new ones. They are not in the count, so they always have to be
    /// there when something is compared with it.
    fn make_tables(&mut self, db: u32) {
        self.store.reserve(db, 0);
    }

    /// Free everything that the store has thrown away. Returns how many pieces that were.
    fn free_all(&mut self) -> usize {
        let pieces = std::iter::from_fn(|| self.store.free_some().then_some(1)).sum();
        assert!(!self.store.has_waste());
        pieces
    }

    /// What there is besides what the store counts.
    fn others(&self) -> u64 {
        live() - self.empty - self.store.used_memory()
    }

    /// A key out of 200, most of them short.
    fn key(&mut self) -> Vec<u8> {
        let i = self.rng.below(200);
        let mut key = format!("k{i}").into_bytes();
        key.resize(key.len() + i as usize % 40, b'-');
        key
    }

    fn deadline(&mut self) -> UnixMillis {
        UnixMillis(self.now.0 + 1 + self.rng.below(2_000))
    }

    fn expire(&mut self) -> ExpireWrite {
        match self.rng.below(4) {
            0 => ExpireWrite::Set(self.deadline()),
            1 => ExpireWrite::Clear,
            _ => ExpireWrite::Unchanged,
        }
    }

    /// Make one random write and return what it was.
    #[allow(clippy::too_many_lines)] // One arm for each kind of write.
    fn write(&mut self) -> &'static str {
        let (db, key) = (self.rng.below(u64::from(DATABASES)) as u32, self.key());
        let (key, now) = (key.as_slice(), self.now);
        match self.rng.below(100) {
            0..=9 => {
                let value = self.rng.text();
                let expire = self.expire();
                self.store
                    .upsert(db, key, NewValue::Bytes(&value), expire, now);
                "SET"
            }
            10..=12 => {
                let n = self.rng.next() as i64 >> self.rng.below(64);
                let expire = self.expire();
                self.store.upsert(db, key, NewValue::Int(n), expire, now);
                "SET to an integer"
            }
            13..=17 => {
                self.store.delete(db, key, now);
                "DEL"
            }
            18..=23 => {
                let expire = self.expire();
                self.store.rmw(db, key, now, |_| RmwStep {
                    action: RmwAction::Keep,
                    expire,
                    reply: (),
                });
                "EXPIRE or PERSIST"
            }
            24..=71 => self.edit_in_place(db, key),
            72..=77 => {
                let (dst_db, dst) = (self.rng.below(u64::from(DATABASES)) as u32, self.key());
                let mode = if self.rng.below(2) == 0 {
                    MoveMode::Rename
                } else {
                    MoveMode::Copy
                };
                self.store
                    .move_object(db, key, dst_db, &dst, mode, true, now);
                "RENAME, MOVE or COPY"
            }
            78..=82 => {
                // As from a snapshot, a primary, or RESTORE.
                let at = self.rng.below(200) as usize;
                let mut alive = self.store.entries().filter(|(_, e)| !e.is_expired(now));
                let some = alive.nth(at).map(|(_, entry)| entry.to_kvobj());
                drop(alive);
                if let Some(mut object) = some {
                    object.key = key.into();
                    self.store.insert_object(db, object);
                }
                "a loaded object"
            }
            83..=86 => {
                if self.store.policy_evicts() {
                    let used = self.store.used_memory();
                    self.store.evict_to_fit(used - (used / 50).min(500), now);
                }
                "eviction"
            }
            87..=89 => {
                self.now.0 += self.rng.below(400);
                "nothing but time"
            }
            90..=91 => {
                self.store.read(db, key, now);
                "GET"
            }
            92..=93 => self.put_together(db, key),
            94 => {
                let n = self.rng.below(300) as usize;
                self.store.reserve(db, n);
                "room for more keys"
            }
            95 => {
                self.store.swap_db(0, 1);
                "SWAPDB"
            }
            96 => {
                let last = b'0' + self.rng.below(10) as u8;
                self.store.remove_where(db, |key| key.contains(&last));
                "a purge"
            }
            97 => {
                if self.rng.below(4) == 0 {
                    self.store.flush_db(db);
                    self.make_tables(db);
                }
                "FLUSHDB"
            }
            98 => {
                let some = self.rng.below(30) as usize;
                self.store.expire_due(now, some);
                self.store.trim_timers(some);
                for _ in 0..some {
                    self.store.free_some();
                }
                "what a shard does without being asked"
            }
            _ => {
                // Low ones, so that small collections change their encoding too.
                let low = self.rng.below(12) as usize;
                self.store.set_encoding_thresholds(EncodingThresholds {
                    hash_max_listpack_entries: low,
                    set_max_intset_entries: 2 * low,
                    set_max_listpack_entries: low,
                    zset_max_listpack_entries: low,
                    list_max_listpack_size: 1 + low as i64,
                    ..EncodingThresholds::defaults()
                });
                "CONFIG SET of the encoding thresholds"
            }
        }
    }

    /// Edit what is at `key`, or put something there.
    fn edit_in_place(&mut self, db: u32, key: &[u8]) -> &'static str {
        // The kind goes by the key, so that a key mostly keeps its kind.
        let kind = key.iter().map(|&b| u64::from(b)).sum::<u64>() % 5;
        let (now, deadline, expire) = (self.now, self.deadline(), self.expire());
        let rng = &mut self.rng;
        self.store.rmw_mut(db, key, now, |entry| {
            let action = match entry {
                RmwEntry::OccupiedMut(mut entry) => {
                    match edit(&mut entry, kind, rng, now, deadline) {
                        Some(true) => RmwAction::Delete,
                        Some(false) => RmwAction::Mutated,
                        // It holds something else.
                        None => RmwAction::Replace(new_value(kind, rng, deadline)),
                    }
                }
                _ => RmwAction::Insert(new_value(kind, rng, deadline)),
            };
            RmwStep {
                action,
                expire,
                reply: (),
            }
        });
        ["list", "hash", "set", "sorted set", "string"][kind as usize]
    }

    /// Put a new collection at `key`, as the commands do that combine others.
    fn put_together(&mut self, db: u32, key: &[u8]) -> &'static str {
        let count = 1 + self.rng.below(60);
        let mut names: Vec<_> = (0..count).map(|_| self.rng.element()).collect();
        names.sort();
        names.dedup();
        if self.rng.below(2) == 0 {
            let mut set = TestStore::new_set();
            for name in &names {
                set.add(name, &self.store.encoding_thresholds());
            }
            self.store.put_set(db, key, set, self.now);
            return "SUNIONSTORE";
        }
        let members = names.iter().map(|name| (&name[..], 1.0));
        self.store.put_zset(db, key, members, self.now);
        "ZUNIONSTORE"
    }

    /// Let `edit` change the collection at `key`.
    fn edit(
        &mut self,
        key: &[u8],
        edit: impl FnOnce(&mut OccupiedEntryMut<'_>, &EncodingThresholds),
    ) {
        self.store.rmw_mut(0, key, self.now, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                unreachable!("there is a collection")
            };
            let th = entry.thresholds();
            edit(&mut entry, &th);
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
    }

    /// Put `value` there, where nothing is yet.
    fn insert(&mut self, key: &[u8], value: NewValueOwned) {
        self.store.rmw_mut(0, key, self.now, |_| RmwStep {
            action: RmwAction::Insert(value),
            expire: ExpireWrite::Clear,
            reply: (),
        });
    }

    /// Begin a save, or end the one that is on.
    fn toggle_save(&mut self) {
        if self.save.is_empty() {
            self.save = self.store.freeze();
        } else {
            self.save = Vec::new();
            self.store.settle();
        }
    }

    /// What the store counts must be what a full recount says, whatever `what` did.
    fn check(&self, what: &str) {
        let used = self.store.used_memory();
        assert_eq!(used, self.store.recounted_memory(), "after {what}");
        assert_eq!(used, self.told.total.get(), "after {what}");
    }

    /// What the store says about the deadlines must be right, too. Returns how many there are.
    fn check_deadlines(&mut self) -> usize {
        let mut found = 0;
        for db in 0..DATABASES {
            let of_db = self.store.entries().filter(|(of, _)| *of == db);
            let deadlines: Vec<u64> = of_db
                .filter_map(|(_, entry)| Some(entry.expire_at()?.0))
                .collect();
            let average = deadlines.iter().sum::<u64>() / (deadlines.len() as u64).max(1);
            let expected = (deadlines.len(), UnixMillis(average));
            assert_eq!(self.store.db_deadlines(db), expected, "database {db}");
            found += deadlines.len();
        }
        found
    }
}

/// So many different elements, some of them longer than others.
fn elements(count: usize) -> Vec<Vec<u8>> {
    let element = |i| format!("{i:0width$}", width = 1 + i % 50).into_bytes();
    (0..count).map(element).collect()
}

/// A new collection of 1 to 20 elements, seldom of some thousands, or a string.
fn new_value(kind: u64, rng: &mut Rng, deadline: UnixMillis) -> NewValueOwned {
    let elements: Vec<Vec<u8>> = if rng.below(50) == 0 {
        elements(rng.below(3_000) as usize)
    } else {
        (0..=rng.below(20)).map(|_| rng.element()).collect()
    };
    match kind {
        0 => NewValueOwned::List(elements),
        1 => {
            let ttls = elements.iter().step_by(3).map(|f| (f.clone(), deadline));
            let ttls = ttls.collect();
            NewValueOwned::HashEx(
                elements.into_iter().map(|f| (f, rng.text())).collect(),
                ttls,
            )
        }
        2 => NewValueOwned::Set(elements),
        3 => {
            let scored = elements.into_iter().map(|m| (m, rng.below(50) as f64));
            NewValueOwned::ZSet(scored.collect())
        }
        _ => match rng.below(3) {
            0 => NewValueOwned::Bytes(rng.text().into()),
            1 => NewValueOwned::Raw(rng.text().into()),
            _ => NewValueOwned::Text(rng.element().into()),
        },
    }
}

/// Make a few random edits to a value of `kind`. Returns whether it is an empty collection then, or
/// `None` if it is something else.
fn edit(
    entry: &mut OccupiedEntryMut<'_>,
    kind: u64,
    rng: &mut Rng,
    now: UnixMillis,
    deadline: UnixMillis,
) -> Option<bool> {
    let th = entry.thresholds();
    let edits = 1 + rng.below(6);
    match kind {
        0 => {
            let list = entry.as_list_mut()?;
            for _ in 0..edits {
                let (elem, at) = (rng.element(), rng.below(30) as i64 - 15);
                match rng.below(10) {
                    0..=2 => list.push_front(&elem, &th),
                    3..=4 => list.push_back(&elem, &th),
                    5 => drop(list.pop_front(&th)),
                    6 => drop(list.pop_back(&th)),
                    7 => drop(list.set(at, &elem, &th)),
                    8 => drop(list.remove_matching(at.signum(), &elem, &th)),
                    _ => match rng.below(3) {
                        0 => drop(list.insert_before(&rng.element(), &elem, &th)),
                        1 => drop(list.insert_after(&rng.element(), &elem, &th)),
                        _ => list.trim(rng.below(3) as i64, -1 - rng.below(3) as i64, &th),
                    },
                }
            }
            Some(list.is_empty())
        }
        1 => {
            let hash = entry.as_hash_mut()?;
            for _ in 0..edits {
                let field = rng.element();
                match rng.below(9) {
                    0..=2 => drop(hash.set(&field, &rng.text(), &th)),
                    3 => drop(hash.set_nx(&field, &rng.text(), &th)),
                    4 => drop(hash.del(&field)),
                    5..=6 if hash.contains(&field) => {
                        // Some of them again, with another deadline.
                        let later = UnixMillis(deadline.0 + rng.below(100));
                        hash.set_field_ttl(&field, later);
                    }
                    7 => drop(hash.persist_field(&field)),
                    _ => {
                        hash.reap_expired_fields(now, rng.below(6) as usize);
                    }
                }
            }
            Some(hash.is_empty())
        }
        2 => {
            let set = entry.as_set_mut()?;
            for _ in 0..edits {
                let member = rng.element();
                if rng.below(3) == 0 {
                    set.remove(&member);
                } else {
                    set.add(&member, &th);
                }
            }
            Some(set.is_empty())
        }
        3 => {
            let zset = entry.as_zset_mut()?;
            for _ in 0..edits {
                let (member, score) = (rng.element(), rng.below(50) as f64);
                match rng.below(8) {
                    0..=3 => drop(zset.add(&member, score, ZAddFlags::default(), &th)),
                    4 => drop(zset.incr(&member, 1.5, ZAddFlags::default(), &th)),
                    5 => drop(zset.remove(&member)),
                    6 => drop(zset.pop_min(1)),
                    _ => drop(zset.remove_range_by_rank(-2, -1)),
                }
            }
            Some(zset.is_empty())
        }
        _ => {
            let string = entry.as_string_mut()?;
            for _ in 0..edits {
                match rng.below(3) {
                    0 => string.append(&rng.text()),
                    1 => string.grow(rng.below(3_000) as usize),
                    _ => string.bytes_mut().fill(b'x'),
                }
            }
            Some(false)
        }
    }
}

/// jemalloc makes a block a good bit larger than asked for. So a string that gets one byte after the other
/// stays where it is nearly always, and an `APPEND` does not cost more the longer the string is.
#[test]
fn a_string_that_grows_in_small_steps_is_seldom_moved() {
    let (mut store, now) = (ShardStore::new(1), UnixMillis(0));
    store.upsert(0, b"log", NewValue::Bytes(b""), ExpireWrite::Clear, now);
    let (mut place, mut moves) = (std::ptr::null(), 0);
    let bytes = 1_000_000;
    for n in 0..bytes {
        store.rmw_mut(0, b"log", now, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                panic!("the string is gone");
            };
            let string = entry.as_string_mut().expect("a string");
            string.append(&[n as u8]);
            moves += usize::from(string.bytes().as_ptr() != place);
            place = string.bytes().as_ptr();
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
    }
    let value = store.read(0, b"log", now).unwrap();
    assert!(
        value
            .as_bytes()
            .iter()
            .copied()
            .eq((0..bytes).map(|n| n as u8))
    );
    // Four sizes of blocks for each power of two, from 16 bytes to a megabyte.
    assert!(moves <= 70, "{moves} moves");
}

#[test]
fn the_count_is_what_a_recount_says_after_every_kind_of_write() {
    for (seed, policy) in [
        (1, "allkeys-lru"),
        (2, "volatile-ttl"),
        (3, "allkeys-random"),
    ] {
        // Which keys are evicted depends on it.
        seed_hashes(seed);
        let mut bench = Bench::new(policy, seed);
        let mut with_deadline = 0;
        for i in 0..6_000 {
            let what = bench.write();
            bench.check(what);
            assert!(bench.store.all_deadlines_have_timers(), "after {what}");
            if i % 50 == 0 {
                with_deadline += bench.check_deadlines();
                bench.toggle_save();
                bench.check("the start or the end of a save");
            }
        }
        assert!(with_deadline > 900, "{with_deadline}");
        bench.remove_all();
        bench.check("FLUSHALL");
        assert_eq!(bench.check_deadlines(), 0);
    }
}

#[test]
fn the_same_seeds_lead_to_the_same_count_and_the_same_evictions() {
    // ADR-0003. The space that a table takes depends on its hash seed, and with that so does the
    // moment at which a key is evicted.
    let run = |seed| {
        seed_hashes(seed);
        let mut bench = Bench::new("allkeys-lru", 7);
        let mut history = Vec::new();
        for i in 0..30_000u64 {
            let key = (i * i % 50_021).to_be_bytes();
            let value = NewValue::Bytes(&[7; 16]);
            let (keep, now) = (ExpireWrite::Unchanged, bench.now);
            bench.store.evict_to_fit(500_000, now);
            bench.store.upsert(0, &key, value, keep, now);
            bench.write();
            history.push((bench.store.used_memory(), bench.store.len()));
        }
        let (_, keys) = bench
            .store
            .scan_step(0, ScanCursor::START, 50_000, bench.now, |_, _| true);
        (history, keys)
    };
    let first = run(1);
    assert!(first == run(1));
    assert!(first != run(2), "the test does not reach what it is for");
}

#[test]
fn the_count_is_what_the_allocator_has_handed_out() {
    // Under `noeviction`, because the store keeps a list of the keys to evict next.
    let mut bench = Bench::new("noeviction", 4);
    let mut seen = [0; 2];
    for i in 0..20_000 {
        bench.write();
        if i % 100 == 0 {
            bench.toggle_save();
        }
        // What is waiting to be freed is in a queue, and a few hundred bytes say how far it is.
        let (others, held) = (bench.others(), bench.told.held.get());
        let waste = if bench.store.has_waste() { 4_000 } else { 0 };
        seen[usize::from(bench.store.has_waste())] += 1;
        if bench.save.is_empty() {
            assert!(others <= held + waste, "after {i} writes: {others}, {held}");
            assert!(waste > 0 || held == 0, "after {i} writes: {held}");
        } else {
            // The save keeps the tables that were replaced, its list of tables, and for each of
            // these a header of the size class for two counters and a table. The store has a list of
            // the tables that were replaced, with at most twice the room it needs.
            let list = allocated_size(bench.save.capacity() * size_of::<FrozenSlot>()) as u64;
            let tables = bench.save.len() as u64;
            let save = list + 80 * tables + 32 * tables.max(2);
            assert!(
                others <= held + waste + save,
                "after {i} writes: {others}, {held}"
            );
        }
    }
    assert!(seen.iter().all(|&count| count > 2_000), "{seen:?}");
}

/// What the collection that `new` and `edit` make costs really, and what the store counts for it.
fn measure(
    new: impl FnOnce() -> NewValueOwned,
    edit: impl FnOnce(&mut OccupiedEntryMut<'_>, &EncodingThresholds),
) -> (u64, u64) {
    let mut bench = Bench::new("noeviction", 5);
    bench.insert(b"collection", new());
    bench.edit(b"collection", edit);
    bench.check("an edit");
    (live() - bench.empty, bench.store.used_memory())
}

#[test]
fn a_large_collection_is_counted_exactly() {
    for n in [1u64, 10, 40, 1_000, 10_000] {
        for thin in [false, true] {
            let kept = |i: u64| !thin || i % 5 == 0;
            let text = |i: u64| format!("element-{i:0width$}", width = 5 + i as usize % 30);

            let (real, used) = measure(
                || NewValueOwned::list(vec![b"first".to_vec()]),
                |e, th| {
                    let list = e.as_list_mut().unwrap();
                    for i in 0..n {
                        list.push_back(text(i).as_bytes(), th);
                    }
                    list.trim(if thin { n as i64 / 2 } else { 0 }, -1, th);
                },
            );
            assert_eq!(real, used, "a list of {n}, thinned out: {thin}");

            let first = || NewValueOwned::hash(vec![(b"first".to_vec(), b"value".to_vec())]);
            let (real, used) = measure(first, |e, th| {
                let hash = e.as_hash_mut().unwrap();
                for i in 0..n {
                    hash.set(text(i).as_bytes(), text(i + 7).as_bytes(), th);
                    if i % 3 == 0 {
                        hash.set_field_ttl(text(i).as_bytes(), UnixMillis(9_000 + i));
                    }
                }
                for i in (0..n).filter(|&i| !kept(i)) {
                    assert!(hash.del(text(i).as_bytes()));
                }
            });
            assert_eq!(real, used, "a hash of {n}, thinned out: {thin}");

            for integers in [false, true] {
                let member = |i: u64| if integers { i.to_string() } else { text(i) };
                let (real, used) = measure(
                    || NewValueOwned::set(vec![b"0".to_vec()]),
                    |e, th| {
                        let set = e.as_set_mut().unwrap();
                        for i in 0..n {
                            set.add(member(i).as_bytes(), th);
                        }
                        for i in (0..n).filter(|&i| !kept(i)) {
                            assert!(set.remove(member(i).as_bytes()));
                        }
                    },
                );
                assert_eq!(real, used, "a set of {n}, integers: {integers}, {thin}");
            }

            for scores in [1, 50, n] {
                let first = || NewValueOwned::zset(vec![(b"first".to_vec(), 0.0)]);
                let (real, used) = measure(first, |e, th| {
                    let zset = e.as_zset_mut().unwrap();
                    for i in 0..n {
                        let score = (i * 7_919 % scores) as f64;
                        zset.add(text(i).as_bytes(), score, ZAddFlags::default(), th);
                    }
                    for i in (0..n).filter(|&i| !kept(i)) {
                        assert!(zset.remove(text(i).as_bytes()));
                    }
                });
                assert_eq!(real, used, "a sorted set of {n}, scores: {scores}, {thin}");
            }
        }
    }
}

#[test]
fn a_set_with_very_many_members_is_counted_exactly_at_any_time() {
    const HALF: usize = 150;
    let mut bench = Bench::new("noeviction", 7);
    bench.insert(b"set", NewValueOwned::set(vec![b"first".to_vec()]));
    for step in 0..2 * HALF {
        // It grows by 1,000 members at a time, and then they go.
        let (is_new, some) = (step < HALF, step % HALF * 1_000);
        // Shortly before it is complete, and when a part of it is gone, a step changes a copy.
        let is_saved = [HALF - 2, HALF + 20].contains(&step);
        if is_saved {
            bench.toggle_save();
        }
        bench.edit(b"set", |entry, th| {
            let set = entry.as_set_mut().unwrap();
            for member in some..some + 1_000 {
                let member = format!("member-{member}");
                if is_new {
                    assert!(set.add(member.as_bytes(), th));
                } else {
                    assert!(set.remove(member.as_bytes()));
                }
            }
        });
        if is_saved {
            bench.toggle_save();
        }
        let real = live() - bench.empty;
        assert_eq!(bench.store.used_memory(), real, "after step {step}");
    }
    bench.check("the last step");
}

#[test]
fn many_keys_are_counted_exactly_as_the_tables_grow_and_shrink() {
    let mut bench = Bench::new("noeviction", 6);
    // In the end, no table has all of its segments in one array.
    let (n, now) = (120_000u64, bench.now);
    let check = |bench: &Bench, what: &str| {
        assert_eq!(bench.store.used_memory(), live() - bench.empty, "{what}");
    };
    for i in 0..n {
        let expire = if i % 2 == 0 {
            ExpireWrite::Clear
        } else {
            ExpireWrite::Set(UnixMillis(now.0 + 5_000))
        };
        let key = i.to_be_bytes();
        bench
            .store
            .upsert(0, &key, NewValue::Bytes(&[7; 16]), expire, now);
        if i % 1_000 == 0 {
            check(&bench, "filling");
        }
    }
    let full = bench.store.used_memory();
    for i in 0..n {
        if i % 10 != 0 {
            assert!(bench.store.delete(0, &i.to_be_bytes(), now));
        }
        if i % 1_000 == 0 {
            check(&bench, "emptying");
        }
    }
    // The timers of the keys that are gone.
    bench.store.trim_timers(n as usize);
    let left = bench.store.used_memory();
    assert!(left < full / 5, "{left} bytes for a tenth of {full}");
    bench.check("emptying");
    bench.remove_all();
    assert_eq!((bench.store.used_memory(), live()), (0, bench.empty));
}

/// What it is, and what makes the values of its keys.
type Large = (&'static str, fn() -> Vec<NewValueOwned>);

/// What takes long to free: one key with a large collection, or many keys.
const LARGE: [Large; 7] = [
    ("a list", || vec![NewValueOwned::list(elements(20_000))]),
    ("a hash", || vec![NewValueOwned::hash(fields(20_000))]),
    ("a hash with deadlines", || {
        let all = elements(20_000).into_iter();
        let deadlines = all.map(|field| (field, UnixMillis(1_000_000)));
        let deadlines = deadlines.collect();
        vec![NewValueOwned::hash_ex(fields(20_000), deadlines)]
    }),
    ("a set", || vec![NewValueOwned::set(elements(20_000))]),
    ("a sorted set", || {
        let all = elements(40_000).into_iter().enumerate();
        vec![NewValueOwned::zset(
            all.map(|(i, m)| (m, i as f64)).collect(),
        )]
    }),
    ("many keys", || {
        let values = elements(20_000).into_iter();
        values.map(|v| NewValueOwned::Bytes(v.into())).collect()
    }),
    ("many keys with large ones among them", || {
        let value = |i: usize| match i % 300 {
            7 => NewValueOwned::list(elements(5_000)),
            8 => NewValueOwned::hash(fields(5_000)),
            _ => NewValueOwned::set(elements(i % 9 + 1)),
        };
        (0..2_000).map(value).collect()
    }),
];

fn fields(count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    let all = elements(count).into_iter();
    all.map(|field| (field.clone(), field)).collect()
}

#[test]
fn what_is_removed_is_off_the_count_at_once_and_goes_piece_by_piece() {
    let ways = ["DEL", "SET", "EXPIRE", "FLUSHALL"];
    for (way, (what, values)) in ways.iter().flat_map(|way| LARGE.map(|what| (way, what))) {
        // First this, because it notes what is there without the values.
        let mut bench = Bench::new("noeviction", 8);
        let values = values();
        // Only a flush removes many keys with one command.
        let is_one_key = values.len() == 1;
        if !is_one_key && *way != "FLUSHALL" {
            continue;
        }
        for (i, value) in values.into_iter().enumerate() {
            bench.insert(format!("key {i}").as_bytes(), value);
        }
        let (now, before) = (bench.now, bench.store.used_memory());
        assert_eq!((bench.others(), bench.told.held.get()), (0, 0), "{what}");
        let keep = ExpireWrite::Unchanged;
        match *way {
            "DEL" => assert!(bench.store.delete(0, b"key 0", now)),
            "SET" => {
                bench.store.upsert(0, b"key 0", NewValue::Int(1), keep, now);
            }
            "FLUSHALL" => assert!(bench.store.flush_all() > 0),
            _ => {
                bench.store.rmw(0, b"key 0", now, |_| RmwStep {
                    action: RmwAction::Keep,
                    expire: ExpireWrite::Set(UnixMillis(now.0 + 50)),
                    reply: (),
                });
                let later = UnixMillis(now.0 + 1_000);
                assert_eq!(bench.store.expire_due(later, 10), 1);
            }
        }
        if *way == "FLUSHALL" {
            (0..DATABASES).for_each(|db| bench.make_tables(db));
        }
        bench.check(way);

        // Hardly anything is freed yet, and the hook knows.
        let (left, mut held) = (bench.store.used_memory(), bench.told.held.get());
        assert!(left < 2_000, "{way} {what}: {left}");
        assert!(held + 1_000 > before, "{way} {what}: {held} of {before}");
        let (mut others, mut pieces) = (bench.others(), 0);
        // What says where the segments of a large table are goes at once. That is one allocation of some KB.
        assert!(
            others + 40_000 > before,
            "{way} {what}: {others} of {before}"
        );
        while bench.store.free_some() {
            // The first step may only take a collection apart, and that needs a few bytes.
            let left = bench.others();
            let freed = others.saturating_sub(left);
            // The array of the list is one allocation, and so is the first part of a large table.
            let most = if what == "a list" { 530_000 } else { 350_000 };
            assert!(freed < most, "{way} {what}: {freed} bytes at once");
            (others, held) = (left, bench.told.held.get());
            // The array of a table goes when its last key has gone, and is only then off the count.
            assert!(
                others < held + 4_000,
                "{way} {what}: {others}, {held} are held"
            );
            assert!(
                held <= others + before / 4 + 5_000,
                "{way} {what}: {others}, {held} are held"
            );
            pieces += 1;
        }
        assert!(pieces > 30, "{way} {what}: {pieces} pieces");
        assert_eq!(
            (bench.others(), bench.told.held.get()),
            (0, 0),
            "{way} {what}"
        );
        assert!(!bench.store.has_waste());
    }
}

/// That so much is waiting already is no reason to free something at once: the shard has no more than before.
#[test]
fn many_large_things_can_go_one_after_the_other() {
    for way in ["DEL", "FLUSHALL"] {
        let mut bench = Bench::new("noeviction", 14);
        for key in 0..20 {
            bench.insert(&[key], NewValueOwned::set(elements(5_000)));
        }
        let before = bench.store.used_memory();
        if way == "DEL" {
            for key in 0..20 {
                assert!(bench.store.delete(0, &[key], bench.now));
            }
        } else {
            assert_eq!(bench.store.flush_all(), 20);
            (0..DATABASES).for_each(|db| bench.make_tables(db));
        }
        let (left, held) = (bench.store.used_memory(), bench.told.held.get());
        // The tables have got smaller, too.
        assert!(left < 2_000, "{way}: {left}");
        assert!(held + 5_000 > before, "{way}: {held} of {before}");
        bench.check(way);
        assert!(bench.free_all() > 20 * 10);
        assert_eq!((bench.others(), bench.told.held.get()), (0, 0));
    }
}

#[test]
fn what_is_small_is_freed_at_once() {
    for (count, is_small) in [(1_000, true), (1_001, false)] {
        for kind in 0..4 {
            let mut bench = Bench::new("noeviction", 9);
            match kind {
                0 => bench.insert(b"list", NewValueOwned::list(elements(count))),
                1 => bench.insert(b"set", NewValueOwned::set(elements(count))),
                2 => {
                    for key in elements(count) {
                        bench.insert(&key, NewValueOwned::Bytes(vec![1; 99].into()));
                    }
                }
                // None of these is large, but there are several.
                _ => {
                    for part in elements(count).chunks(200) {
                        bench.insert(&part[0], NewValueOwned::set(part.to_vec()));
                    }
                }
            }
            bench.store.flush_all();
            (0..DATABASES).for_each(|db| bench.make_tables(db));
            assert_eq!(bench.store.has_waste(), !is_small, "{count}, {kind}");
            assert_eq!(bench.others() == 0, is_small, "{count}, {kind}");
        }
    }
}

/// So much more than before may a shard take that had so many bytes.
fn may_be_more(before: u64) -> u64 {
    (before / 8).min(4 << 20)
}

#[test]
fn old_and_new_data_together_take_hardly_more_than_the_old_data_did() {
    let mut bench = Bench::new("noeviction", 10);
    // What was there once does not matter later.
    for (keys, more) in [
        (200_000, 4 << 20..(4 << 20) + 1),
        (20_000, 300_000..1 << 20),
    ] {
        let set = |bench: &mut Bench, i: u64| {
            let value = vec![7; 100 + i as usize % 100];
            let (value, keep) = (NewValue::Bytes(&value), ExpireWrite::Unchanged);
            let store = &mut bench.store;
            store.upsert(0, &i.to_be_bytes(), value, keep, bench.now);
        };
        (0..keys).for_each(|i| set(&mut bench, i));
        let before = bench.store.used_memory();
        let limit = before + may_be_more(before);
        assert!(more.contains(&(limit - before)), "{before}");

        // Nobody frees anything between these commands.
        bench.store.flush_all();
        (0..DATABASES).for_each(|db| bench.make_tables(db));
        let (mut most, mut freed, mut last) = (0, 0, live());
        let mut new = 0;
        while bench.told.held.get() > 0 {
            set(&mut bench, new);
            new += 1;
            most = most.max(live() - bench.empty);
            freed = freed.max(last.saturating_sub(live()));
            last = live();
            assert!(new < 2 * keys, "the old data does not go");
        }
        // All of the old data has gone when there is as much of the new data. No command had to free much.
        assert!((keys..keys * 3 / 2).contains(&new), "{new} of {keys}");
        assert!(
            (limit - 100_000..limit + 10_000).contains(&most),
            "{most}, {before}"
        );
        // The first part of a large table is one allocation of 320 KB. The other kind of table has only one.
        let array = if cfg!(feature = "hashbrown-index") {
            655_360
        } else {
            327_680
        };
        assert!(freed < array + 20_000, "{freed} bytes at once");
        bench.check("new data");
        assert_eq!(bench.free_all(), 0);
        assert_eq!(bench.others(), 0);
        bench.remove_all();
    }
}

#[test]
fn a_collection_that_is_made_anew_all_the_time_is_not_there_many_times() {
    let mut bench = Bench::new("noeviction", 12);
    let mut most = [0; 2];
    for round in 0..30 {
        let mut set = TestStore::new_set();
        for member in elements(50_000) {
            set.add(&member, &bench.store.encoding_thresholds());
        }
        // For a moment there are always two of them.
        let most = &mut most[usize::from(round > 1)];
        *most = (*most).max(live() - bench.empty);
        bench.store.put_set(0, b"set", set, bench.now);
        *most = (*most).max(live() - bench.empty);
    }
    let ([two, many], more) = (most, may_be_more(bench.store.used_memory()));
    assert!(more > 200_000, "{more}");
    assert!(
        many > two + more / 2 && many < two + more + 10_000,
        "{many}, {two}, {more}"
    );
    bench.free_all();
    assert_eq!((bench.others(), bench.told.held.get()), (0, 0));
}

/// It brings nothing new, so nothing has to go for it.
#[test]
fn a_key_that_gets_another_name_does_not_wait_for_what_was_there() {
    let mut bench = Bench::new("noeviction", 13);
    let members = (0..200_000u64).map(|i| i.to_be_bytes().to_vec());
    bench.insert(b"new", NewValueOwned::set(members.collect()));
    let now = bench.now;
    let store = &mut bench.store;
    for key in [b"a", b"b"] {
        store.move_object(0, b"new", 0, key, MoveMode::Copy, true, now);
    }
    let before = store.used_memory();
    store.move_object(0, b"a", 0, b"b", MoveMode::Rename, true, now);
    let (left, held) = (store.used_memory(), bench.told.held.get());
    assert!(held > 2 * may_be_more(before), "{held}, {before}");
    assert_eq!(left + held, before);
}

#[test]
fn what_is_lent_and_what_waits_to_be_freed_are_told_together() {
    let mut bench = Bench::new("noeviction", 11);
    for key in elements(5_000) {
        bench.insert(&key, NewValueOwned::list(vec![vec![1; 99]]));
    }
    bench.insert(b"large", NewValueOwned::set(elements(20_000)));
    let used = bench.store.used_memory();
    bench.toggle_save();
    // This gives the store a table of its own, which has the large set if it is the same one.
    bench.insert(b"new", NewValueOwned::list(vec![vec![1; 99]]));
    let is_held = bench.told.held.get();
    assert!(is_held > 0);
    let own = bench.store.used_memory();
    assert_eq!(bench.store.bytes_in_use() as u64, is_held + own);
    bench.store.flush_all();
    (0..DATABASES).for_each(|db| bench.make_tables(db));
    assert_eq!(bench.told.held.get(), is_held + own);
    assert_eq!(bench.store.bytes_in_use() as u64, is_held + own);
    bench.free_all();
    // Only what the save has is left: all that was there when it began.
    assert_eq!(bench.told.held.get(), used);
    bench.toggle_save();
    assert_eq!((bench.others(), bench.told.held.get()), (0, 0));
}

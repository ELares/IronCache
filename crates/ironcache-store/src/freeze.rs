// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lending tables to other threads (#576).
//!
//! A save, a live upgrade and a replica that gets a copy have to read everything a shard holds. That
//! takes a while, so another thread does it, and the shard goes on serving. It lends out whole tables
//! for that, which costs a reference count for each of them and copies nothing. What was lent stays as
//! it is ([`FrozenSlot`]): the first write to such a table gives the shard a copy of its own, unless the
//! table has come back by then ([`ShardStore::slot_table_mut`]).
//!
//! **Memory.** So only the tables that are written to while they are lent are there twice. The old ones
//! go when whoever has them is done, and not before. That is why they are not part of what the shard
//! counts ([`ShardStore::used`]): evicting keys to make up for them would only cause more copies. The
//! accounting hook hears of them all the same ([`AccountingHook::set_held`]).

use crate::hash::TableHash;
use crate::kvobj::{CollVal, Entry};
use crate::{HashTable, ShardStore, slot_index};
use ironcache_storage::{AccountingHook, EvictionHook};
use std::hash::BuildHasher;
use std::sync::atomic::{Ordering, fence};
use std::sync::{Arc, Weak};

/// [`ShardStore::settle`] looks at this many of the tables in [`Lent::held`]. By default a database has
/// only 256 tables, but there may be thousands of times as many.
const LOOKS: usize = 4096;

/// What a shard knows about the tables that it has lent.
#[derive(Debug, Default)]
pub(crate) struct Lent {
    /// Whether anything may be lent at the moment. It says so until [`ShardStore::settle`] notices that
    /// everything is back. That is no problem: whether a table is shared can be seen from its own
    /// reference count, and this only saves the look at it.
    pub(crate) any: bool,
    /// Every [`FrozenSlot`] has a clone of this.
    token: Arc<()>,
    /// The tables that were lent when the shard put others in their place, and what each of them
    /// costs.
    held: Vec<(Weak<HashTable<Entry>>, usize)>,
    /// Where [`ShardStore::settle`] goes on in `held`.
    hand: usize,
    /// What all of them cost.
    bytes: usize,
}

impl Lent {
    /// What the tables cost that only others still have.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

/// Whether the usage counters of the entries in `table` may be written now.
///
/// SOUNDNESS (#576): they are written through a SHARED `&Entry` ([`Entry::set_freq`]), and while
/// something is `lent` ([`Lent::any`]), another thread may be reading the very same entries through its
/// clone of `table`. Only a holder can make a clone. So once this shard is the only holder, as it is of a
/// table that was copied because it was written to, it stays the only one until it makes a clone itself.
/// The fence pairs with the drop of the last other clone, as in `Arc::get_mut`, which would need a `&mut`.
/// While nothing is lent there is only the flag to test, with no atomic on the read path.
#[inline]
pub(crate) fn may_count(table: &Arc<HashTable<Entry>>, lent: bool) -> bool {
    if !lent {
        return true;
    }
    let ours = Arc::strong_count(table) == 1;
    if ours {
        fence(Ordering::Acquire);
    }
    ours
}

/// One of the tables of a shard, as it was at the moment when the shard has lent it to another thread
/// ([`ShardStore::freeze`]). That thread reads [`Self::entries`], and the shard goes on meanwhile.
///
/// ## Why the `unsafe impl Send` is SOUND
///
/// `Arc<HashTable<Entry>>` is `!Send` (an [`Entry`] is a raw `NonNull` tagged pointer with
/// interior-mutable freq, so it is `!Send`/`!Sync`, which is CORRECT for the otherwise
/// shard-local, single-core store, ADR-0002/0005). NOTE `HashTable` here is the cfg'd
/// INDEX-BACKEND alias (#285): the proof below depends only on two properties BOTH
/// backends provide -- `Clone` is a DEEP clone (so [`ShardStore::fork_table`] re-homes every entry
/// the live side mutates), and the table's read paths never mutate through `&self` --
/// hashbrown by its documented semantics, `DashIndex` by construction (100% safe code, no
/// interior mutability; its oracle suite pins the deep-clone divergence). Sending a
/// `FrozenSlot` to another thread is nonetheless sound because, for the WHOLE lifetime
/// of the frozen clone, the table and every entry pointee it holds are DE-FACTO
/// IMMUTABLE from the datapath's side:
///
/// 1. Any datapath WRITE to this table goes through [`ShardStore::slot_table_mut`]: while the
///    frozen clone is outstanding the table's `strong_count > 1`, so [`ShardStore::fork_table`]
///    DEEP-CLONES the entries into a FRESH table and re-points the LIVE `Arc` at it, leaving
///    THIS frozen `Arc` sole-owning the ORIGINAL entries. A flush puts an empty table in its place
///    and only lets go of this one. So neither forms a `&mut` to, nor frees, a pointee this
///    `FrozenSlot` reads.
/// 2. The one datapath write that reaches a pointee through a SHARED `&Entry` -- the
///    usage counter ([`Entry::set_freq`]) -- does not happen on a table this `FrozenSlot`
///    shares: as long as there is any `FrozenSlot`, [`Lent::any`] is set, and then it is written only
///    when the live table has no other holder ([`may_count`]). So no counter is mutated under the
///    other thread's read.
/// 3. The shard goes on READING the table too: a command that only wants to know something borrows the
///    value from it, a collection as well ([`ironcache_storage::Store::read`]). Then both threads have a
///    `&` to the same thing, which is fine for bytes, and for a [`CollVal`] because it is `Sync` (the
///    compiler checks that, below).
///
/// Thus that thread has read-only access to immutable data: no `&mut` and
/// no free of those pointees occurs until it DROPS the `FrozenSlot`. The `Arc` refcounts themselves are
/// atomic, so the cross-thread clone/drop is data-race-free; and dropping a `FrozenSlot` only frees
/// pointees when its `strong_count` reached 1 (the shard has another table by then, so no datapath
/// reader remains) -- never a still-shared pointee. This mirrors exactly why the store is otherwise
/// `!Send` (mutable aliasing on the owning core), which does NOT apply to a frozen-immutable table.
pub struct FrozenSlot {
    /// The database that the table belongs to.
    db: u32,
    /// Its place among the `slots` tables of that database.
    slot: usize,
    /// How many tables each database has.
    slots: usize,
    /// A clone of the store's own `Arc`. It is only read, never written to, until it is dropped.
    table: Arc<HashTable<Entry>>,
    /// The hasher of the store, with the same seed, so [`Self::find`] looks for a key under the hash that
    /// it was stored with.
    hasher: TableHash,
    /// This says that there still is a `FrozenSlot`. It has to go after `table`, and fields are dropped in
    /// the order in which they are here.
    _token: Arc<()>,
}

// SAFETY: see the `FrozenSlot` type doc. The datapath never mutates a table that a `FrozenSlot` shares, or
// its entries' pointees (every write copies the table first, in `fork_table`, and the usage counter is not
// written on a table that is still shared), so handing the `Arc` to another thread grants
// de-facto-immutable READ access. No `&mut` and no free of those pointees races that thread's reads. The
// `Arc` refcounts are atomic, so the cross-thread move + drop is sound.
unsafe impl Send for FrozenSlot {}

/// Two threads may look at the same collection at the same time (the third point at [`FrozenSlot`]).
const _: () = {
    const fn by_two_threads<T: Sync>() {}
    by_two_threads::<CollVal>();
};

impl FrozenSlot {
    /// The database that the table belongs to.
    #[must_use]
    pub fn db(&self) -> u32 {
        self.db
    }

    /// What is in the table. Expired keys are among it ([`Entry::is_expired`]).
    pub fn entries(&self) -> impl Iterator<Item = &Entry> + '_ {
        self.table.iter()
    }

    /// Look up `key` of database `db` in `frozen`, which is what one [`ShardStore::freeze`] has
    /// returned (#676), or [`ShardStore::freeze_for`] for this key: a changed key that is there becomes a
    /// PUT of the delta, and one that is not a TOMBSTONE. This way a delta reads only the changed keys, and
    /// not everything there is. An expired key is found, too ([`Entry::is_expired`]).
    #[must_use]
    pub fn find<'a>(frozen: &'a [FrozenSlot], db: u32, key: &[u8]) -> Option<&'a Entry> {
        let slot = slot_index(key, frozen.first()?.slots);
        // They are in this order, but the empty ones are not among them.
        let table = frozen.binary_search_by_key(&(db, slot), |table| (table.db, table.slot));
        let table = &frozen[table.ok()?];
        let hash = table.hasher.hash_one(key);
        table.table.find(hash, |e| e.key() == key)
    }
}

impl<E: EvictionHook, A: AccountingHook> ShardStore<E, A> {
    /// Lend out everything there is, for a save by another thread. This is what the shard has at THIS
    /// moment, whatever is written while the other thread is at it: a key that changes meanwhile has its
    /// old value there, and one that is new is not there. Other shards do this at a moment of their own
    /// (see `ironcache_persist` for what that means for a snapshot).
    ///
    /// Empty tables are left out: a key that is written to one of them meanwhile is a new one.
    ///
    /// As soon as the other thread is done, [`Self::settle`] should be called.
    #[must_use]
    pub fn freeze(&mut self) -> Vec<FrozenSlot> {
        let mut frozen = Vec::new();
        for db_idx in 0..self.dbs.len() {
            for slot in 0..self.dbs[db_idx].len() {
                if !self.dbs[db_idx][slot].is_empty() {
                    frozen.push(self.lend(db_idx, slot));
                }
            }
        }
        frozen
    }

    /// Lend out the table `slot` of `db_idx`.
    pub(crate) fn lend(&mut self, db_idx: usize, slot: usize) -> FrozenSlot {
        self.lent.any = true;
        FrozenSlot {
            db: db_idx as u32,
            slot,
            slots: self.slots,
            // From here on, a write finds a second holder.
            table: Arc::clone(&self.dbs[db_idx][slot]),
            hasher: self.hasher.clone(),
            _token: Arc::clone(&self.lent.token),
        }
    }

    /// See whether something that was lent has come back. A shard does this now and then. If nobody ever
    /// does it, uses of keys are counted a little slower than they could be, and the accounting hook takes
    /// tables that are long gone for tables that somebody still reads.
    pub fn settle(&mut self) {
        let lent = &mut self.lent;
        if lent.any && Arc::strong_count(&lent.token) == 1 {
            // What the others have read comes before what this shard writes from now on, as in
            // `Arc::get_mut`. Only the shard can make another clone.
            fence(Ordering::Acquire);
            lent.any = false;
        }
        if lent.held.is_empty() {
            return;
        }
        if lent.held.len() <= LOOKS {
            // This way it comes to every one of them, although their order changes.
            lent.hand = 0;
        }
        let before = lent.bytes;
        for _ in 0..lent.held.len().min(LOOKS) {
            if lent.hand >= lent.held.len() {
                lent.hand = 0;
            }
            if lent.held[lent.hand].0.strong_count() > 0 {
                lent.hand += 1;
            } else {
                let (_, bytes) = lent.held.swap_remove(lent.hand);
                lent.bytes -= bytes;
            }
        }
        if lent.held.is_empty() {
            lent.held = Vec::new();
        }
        if lent.bytes != before {
            self.tell_what_is_held();
        }
    }

    /// The shard has no more use for these tables, each with what it has cost. They are off its count already.
    /// Those that are lent stay until whoever has them is done.
    pub(crate) fn let_go(
        &mut self,
        tables: impl IntoIterator<Item = (Arc<HashTable<Entry>>, usize)>,
    ) {
        let (mut own, mut own_bytes) = (Vec::new(), 0);
        for (table, bytes) in tables {
            match Arc::try_unwrap(table) {
                Ok(table) => {
                    own.push(table);
                    own_bytes += bytes;
                }
                Err(table) if self.lent.any => {
                    self.lent.held.push((Arc::downgrade(&table), bytes));
                    self.lent.bytes += bytes;
                }
                Err(_) => {}
            }
        }
        self.tell_what_is_held();
        self.throw_away_tables(own, own_bytes);
    }

    /// Whether something may be lent at the moment, as far as the shard has noticed ([`Self::settle`]). For
    /// tests.
    #[doc(hidden)]
    #[must_use]
    pub fn is_lending(&self) -> bool {
        self.lent.any
    }
}

#[cfg(test)]
mod tests {
    //! The part of the other thread is played by holding on to what was lent. So there is only one
    //! thread, and miri can run these tests.

    use super::*;
    use crate::kvobj::{KvObj, ValueRepr};
    use ironcache_eviction::Policy;
    use ironcache_storage::{
        Admit, CountingAccounting, EncodingThresholds, ExpireWrite, Keyspace, MoveMode, NewValue,
        NewValueOwned, SetValue, Store, UnixMillis,
    };
    use std::collections::BTreeSet;

    const NOW: UnixMillis = UnixMillis(0);

    fn put<E: EvictionHook, A: AccountingHook>(
        store: &mut ShardStore<E, A>,
        db: u32,
        key: &str,
        value: &str,
    ) {
        let value = NewValue::Bytes(value.as_bytes());
        store.upsert(db, key.as_bytes(), value, ExpireWrite::Clear, NOW);
    }

    /// How often the shard has counted a use of `key`.
    fn uses<E: EvictionHook, A: AccountingHook>(store: &ShardStore<E, A>, key: &str) -> u8 {
        store.peek(0, key.as_bytes()).unwrap().freq()
    }

    /// The string at `key` in what was lent, taken from there as a save does it.
    fn frozen_value(frozen: &[FrozenSlot], db: u32, key: &str) -> Option<String> {
        let slots = frozen.iter().filter(|slot| slot.db() == db);
        let mut entries = slots.flat_map(FrozenSlot::entries);
        let entry = entries.find(|entry| entry.key() == key.as_bytes())?;
        Some(match entry.to_kvobj().value {
            ValueRepr::Int(n) => n.to_string(),
            ValueRepr::Inline(b) | ValueRepr::Raw(b) => String::from_utf8(b.into_vec()).unwrap(),
            other => panic!("{other:?}"),
        })
    }

    fn count(frozen: &[FrozenSlot]) -> usize {
        frozen.iter().map(|slot| slot.entries().count()).sum()
    }

    /// The first write to a table that is lent has to copy it all the way down. If the two tables shared
    /// an entry, an overwrite or a delete would free it under the reader.
    #[test]
    fn what_is_lent_does_not_change_when_its_keys_are_overwritten_and_deleted() {
        let mut store = ShardStore::new(1);
        for i in 0..500 {
            put(&mut store, 0, &format!("k{i}"), &format!("old-{i}"));
        }
        let frozen = store.freeze();
        assert!(store.is_lending());
        assert_eq!(count(&frozen), 500);

        for i in 0..500 {
            let key = format!("k{i}");
            if i % 2 == 0 {
                put(&mut store, 0, &key, &format!("new-{i}"));
            } else {
                assert!(store.delete(0, key.as_bytes(), NOW));
            }
        }
        assert_eq!(count(&frozen), 500);
        for i in 0..500 {
            let key = format!("k{i}");
            assert_eq!(frozen_value(&frozen, 0, &key), Some(format!("old-{i}")));
            let now = store.read(0, key.as_bytes(), NOW);
            let now = now.map(|value| value.as_bytes().to_vec());
            let expected = (i % 2 == 0).then(|| format!("new-{i}").into_bytes());
            assert_eq!(now, expected);
        }

        drop(frozen);
        assert!(store.is_lending(), "nobody has looked yet");
        store.settle();
        assert!(!store.is_lending());
        put(&mut store, 0, "k0", "later");
        assert_eq!(store.read(0, b"k0", NOW).unwrap().as_bytes(), b"later");
        assert!(!store.delete(0, b"k1", NOW));
    }

    /// An edit in place relies on this: it finds out where the entry is before the table may have to be
    /// copied. `DashIndex` promises it, hashbrown only happens to do it.
    #[test]
    fn a_copy_of_a_table_has_every_entry_at_the_same_place() {
        let mut store = ShardStore::new(1).with_slots_per_db(1);
        let keys: Vec<String> = (0..1_000).map(|n| format!("k{n}")).collect();
        for key in &keys {
            put(&mut store, 0, key, "v");
        }
        // The table should have gaps.
        for key in keys.iter().step_by(3) {
            assert!(store.delete(0, key.as_bytes(), NOW));
        }
        let places = keys.iter().map(|key| {
            let place = store.place_of(0, key.as_bytes());
            (place, store.find_alive(place, key.as_bytes(), NOW))
        });
        let places: Vec<_> = places.collect();

        let frozen = store.freeze();
        store.fork_table(0, 0);
        assert!(!Arc::ptr_eq(&frozen[0].table, &store.dbs[0][0]));
        for (n, (key, (place, at))) in keys.iter().zip(places).enumerate() {
            let is_there = at.map(|at| store.entry_at(place, at).key());
            assert_eq!(is_there, (n % 3 != 0).then_some(key.as_bytes()));
        }
    }

    /// A key that gets another name takes its value along. The reader still finds it under the old one.
    #[test]
    fn what_is_lent_keeps_a_collection_that_is_renamed() {
        let mut store = ShardStore::new(1);
        let members = (0..1_000).map(|n: u32| n.to_string().into_bytes());
        let set = NewValueOwned::Set(members.collect());
        let set = KvObj::from_new_owned(b"old", set, None, &EncodingThresholds::defaults());
        store.insert_object(0, set);

        let frozen = store.freeze();
        store.move_object(0, b"old", 0, b"new", MoveMode::Rename, true, NOW);
        assert!(store.peek(0, b"old").is_none());
        for (entry, key) in [
            (store.peek(0, b"new"), b"new"),
            (FrozenSlot::find(&frozen, 0, b"old"), b"old"),
        ] {
            let entry = entry.unwrap();
            assert_eq!(entry.key(), key);
            let Some(CollVal::Set(set)) = entry.as_coll_val() else {
                panic!("{key:?}");
            };
            assert_eq!(set.members().len(), 1_000);
        }
        assert!(FrozenSlot::find(&frozen, 0, b"new").is_none());
    }

    /// Nothing may write the usage counters in a table that another thread reads. In a table that was
    /// copied they count again, and so they do everywhere as soon as nothing is lent.
    #[test]
    fn a_read_is_not_counted_in_a_table_that_is_lent() {
        let policy = Policy::cache_default();
        let mut store = ShardStore::with_hooks(1, policy, CountingAccounting::new());
        for key in ["kept", "redo"] {
            put(&mut store, 0, key, "v");
        }
        store.read(0, b"kept", NOW);
        assert_eq!(uses(&store, "kept"), 1);

        let frozen = store.freeze();
        put(&mut store, 0, "redo", "w");
        for key in [b"kept", b"redo"] {
            store.read(0, key, NOW);
        }
        assert_eq!(uses(&store, "kept"), 1, "still shared");
        assert_eq!(uses(&store, "redo"), 1, "a copy of our own");
        let entries = frozen.iter().flat_map(FrozenSlot::entries);
        assert_eq!(entries.map(Entry::freq).sum::<u8>(), 1);

        drop(frozen);
        store.read(0, b"kept", NOW);
        assert_eq!(uses(&store, "kept"), 2, "no longer shared");
        store.settle();
        store.read(0, b"kept", NOW);
        assert_eq!(uses(&store, "kept"), 3);
    }

    /// Eviction goes on meanwhile. The search for victims must leave the counters alone too, and evicting
    /// must not free what somebody still reads.
    #[test]
    fn evicting_leaves_what_is_lent_alone() {
        let policy = Policy::cache_default();
        let mut store = ShardStore::with_hooks(1, policy, CountingAccounting::new());
        for i in 0..100 {
            let key = i.to_string();
            put(&mut store, 0, &key, "v");
            store.read(0, key.as_bytes(), NOW);
            store.read(0, key.as_bytes(), NOW);
        }
        let frozen = store.freeze();
        for _ in 0..50 {
            assert_eq!(store.evict_to_fit(store.used_memory() - 1, NOW), 1);
        }
        assert_eq!(count(&frozen), 100);
        let entries = frozen.iter().flat_map(FrozenSlot::entries);
        let counters: BTreeSet<u8> = entries.map(Entry::freq).collect();
        assert_eq!(counters, BTreeSet::from([2]));
        drop(frozen);
        store.settle();
        assert_eq!(store.evict_to_fit(0, NOW), 50);
        assert!(store.is_empty());
    }

    #[test]
    fn what_is_lent_is_one_moment_of_the_shard_however_much_is_written() {
        const KEYS: usize = 200_000;
        let mut store = ShardStore::new(1);
        for i in 0..KEYS {
            put(&mut store, 0, &format!("key:{i}"), &i.to_string());
        }
        let frozen = store.freeze();
        for i in 0..KEYS {
            let key = format!("key:{i}");
            match i % 3 {
                0 => put(&mut store, 0, &key, "another one"),
                1 => assert!(store.delete(0, key.as_bytes(), NOW)),
                _ => {}
            }
        }
        assert_eq!(count(&frozen), KEYS);
        for i in (0..KEYS).step_by(9_973) {
            let value = frozen_value(&frozen, 0, &format!("key:{i}"));
            assert_eq!(value, Some(i.to_string()));
        }
        drop(frozen);
        store.settle();
        let deleted = (0..KEYS).filter(|i| i % 3 == 1).count();
        assert_eq!(store.len(), KEYS - deleted);
    }

    #[test]
    fn a_flush_does_not_copy_what_is_lent() {
        let mut store = ShardStore::new(2);
        for i in 0..600 {
            put(&mut store, i % 2, &format!("k{i}"), "v");
        }
        let used = store.used_memory();
        let mut frozen = store.freeze();
        assert_eq!(store.flush_all(), 600);
        assert_eq!((store.len(), store.used_memory()), (0, 0));
        assert_eq!(count(&frozen), 600);
        assert!(
            frozen
                .iter()
                .all(|slot| Arc::strong_count(&slot.table) == 1)
        );

        // The shard knows what they cost, until each of them is gone.
        assert_eq!(store.lent.bytes as u64, used);
        while !frozen.is_empty() {
            store.settle();
            assert_eq!(store.lent.held.len(), frozen.len());
            assert!(store.is_lending());
            frozen.pop();
        }
        store.settle();
        assert_eq!((store.lent.held.len(), store.lent.bytes), (0, 0));
        assert!(!store.is_lending());
    }

    #[test]
    fn a_table_may_be_lent_to_several_at_once() {
        let mut store = ShardStore::new(1).with_slots_per_db(1);
        put(&mut store, 0, "key", "1");
        let first = store.freeze();
        put(&mut store, 0, "key", "2");
        let (second, third) = (store.freeze(), store.freeze());
        put(&mut store, 0, "key", "3");
        assert_eq!(store.lent.held.len(), 2);
        for (frozen, value) in [(&first, "1"), (&second, "2"), (&third, "2")] {
            assert_eq!(frozen_value(frozen, 0, "key").as_deref(), Some(value));
        }

        // The second one stays as long as the third, which is the same table.
        for (frozen, left) in [(second, 2), (first, 1), (third, 0)] {
            assert!(store.is_lending());
            drop(frozen);
            store.settle();
            assert_eq!(store.lent.held.len(), left);
        }
        assert!(!store.is_lending());
    }

    #[test]
    fn a_shard_looks_at_a_part_of_many_tables_at_a_time() {
        let mut store = ShardStore::new(1).with_slots_per_db(4 * LOOKS);
        for i in 0..10 * LOOKS {
            put(&mut store, 0, &i.to_string(), "v");
        }
        let mut frozen = store.freeze();
        store.flush_all();
        let held = store.lent.held.len();
        assert!(held > 3 * LOOKS && held == frozen.len());

        let mut at = 0;
        frozen.retain(|_| {
            at += 1;
            at % 3 == 0
        });
        store.settle();
        assert!(store.lent.held.len() >= held - LOOKS);
        for _ in 0..held / LOOKS {
            store.settle();
        }
        assert_eq!(store.lent.held.len(), frozen.len());
        drop(frozen);
        for _ in 0..held / LOOKS {
            store.settle();
        }
        assert_eq!((store.lent.held.len(), store.lent.bytes), (0, 0));
    }

    #[test]
    fn every_key_is_found_in_what_was_lent_and_no_other() {
        assert!(FrozenSlot::find(&[], 0, b"key:0").is_none());
        for slots in [1, 8, 256] {
            let mut store = ShardStore::new(3).with_slots_per_db(slots);
            for i in 0..500 {
                put(&mut store, i % 3, &format!("key:{i}"), "v");
            }
            assert!(store.delete(0, b"key:0", NOW));
            let frozen = store.freeze();
            put(&mut store, 0, "later", "v");
            for i in 0..500u32 {
                let key = format!("key:{i}");
                for db in 0..4 {
                    let found = FrozenSlot::find(&frozen, db, key.as_bytes());
                    let expected = (i > 0 && db == i % 3).then_some(key.as_bytes());
                    assert_eq!(found.map(Entry::key), expected, "{slots} {db}");
                }
            }
            assert!(FrozenSlot::find(&frozen, 0, b"later").is_none());
        }
    }
}

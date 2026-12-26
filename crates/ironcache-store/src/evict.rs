// SPDX-License-Identifier: MIT OR Apache-2.0
//! Making room: which keys go when a shard is over its share of `maxmemory` (EVICTION.md,
//! ADR-0032).
//!
//! A shard keeps the keys of a database in a few hundred tables. One hand goes round all of them,
//! like the hand of a clock, and stays where it stopped. When room is needed and no victims are
//! left over from the last search, the hand moves on until it has found some. It looks at every
//! entry of each table it passes: the policy ranks the entry by the usage counter and the deadline
//! it carries ([`Policy::rank`]), and the hand leaves the counter a little lower
//! ([`Policy::age`]).
//!
//! **Cost.** For each victim it finds, a search looks at [`LOOK_SHARE`] entries at most, and
//! usually at fewer than 20, however many keys the shard holds. (Under a `volatile-*` policy it can
//! take more when hardly any key has a deadline.) A single search is less even than that, because
//! it always finishes the table it is in, which holds a 256th of a database by default. Copying a
//! table that is lent to a save, and growing one, already work in that unit.
//!
//! **Determinism.** Where in its table an entry sits differs from run to run, so nothing may
//! depend on it (ADR-0003). That is why tables are looked at whole, and why candidates of equal
//! rank go by the fixed-seed hash of their key.

use crate::freeze::may_count;
use crate::kvobj::Entry;
use crate::{Removal, ShardStore, scan_hash};
use ironcache_config::{EventClass, notify};
use ironcache_eviction::{Policy, map_policy_name};
use ironcache_storage::{
    AccountingHook, ActiveExpiry, Admit, EncodingThresholds, PolicySwap, UnixMillis,
};
use std::cmp::Reverse;

/// The hand stops at the end of a table once it has this many candidates.
const SAMPLE: usize = 64;

/// One in this many candidates goes, the lowest in rank.
const SHARE: usize = 16;

/// After looking at this many entries, the hand makes do with fewer candidates than [`SAMPLE`].
/// This matters under a `volatile-*` policy when few keys have a deadline.
const LOOK: usize = 1024;

/// At least one victim is taken for this many entries looked at, as long as there are candidates.
const LOOK_SHARE: usize = 256;

/// A key that goes when room is needed next.
#[derive(Debug)]
pub(crate) struct Victim {
    db: u32,
    key: Box<[u8]>,
    /// Its rank once the hand had passed. A higher one later on means that the key was used in the
    /// meantime (or, under `volatile-ttl`, that its deadline moved away), and then it stays.
    rank: u64,
}

/// An entry the hand has come across that may go.
struct Candidate<'a> {
    rank: u64,
    /// Settles the order of candidates of equal rank.
    lot: u64,
    entry: &'a Entry,
    db: u32,
}

impl<'a> Candidate<'a> {
    /// Candidates go in this order, lowest first.
    fn turn(&self) -> (u64, u64, &'a [u8], u32) {
        (self.rank, self.lot, self.entry.key(), self.db)
    }
}

impl<A: AccountingHook> Admit for ShardStore<Policy, A> {
    fn policy_evicts(&self) -> bool {
        self.eviction.evicts()
    }

    fn policy_volatile_only(&self) -> bool {
        self.eviction.volatile_only()
    }

    fn policy_name(&self) -> String {
        self.eviction.name().to_owned()
    }

    /// Evict keys until `used_memory()` is at most `budget_bytes`, and no more than that takes.
    /// Memory exactly at the limit is within it, as in Redis (evict.c, `getMaxmemoryState`).
    /// Returns how many keys were evicted. Keys that had expired are reaped on the way and do not
    /// count.
    ///
    /// The store is still over the budget afterwards only if no key may go: under `noeviction`, or
    /// under a `volatile-*` policy without a key that has a deadline. The caller then replies
    /// `-OOM`.
    fn evict_to_fit(&mut self, budget_bytes: u64, now: UnixMillis) -> u64 {
        let mut evicted = 0;
        while self.used > budget_bytes && self.eviction.evicts() {
            if let Some(victim) = self.victims.pop() {
                evicted += u64::from(self.evict(&victim, now));
            } else if !self.find_victims(now) {
                break;
            }
        }
        // The timers of those keys are old now. Four looks for each key find at least as many.
        self.trim_timers(4 * evicted as usize);
        evicted
    }

    fn node_memory(&self) -> u64 {
        self.accounting.node_total().unwrap_or(self.used)
    }

    fn access_freq(&self, db: u32, key: &[u8]) -> Option<u8> {
        if !self.eviction.counts_frequency() {
            return None;
        }
        let h = self.key_hash(key);
        self.slot_table(self.db_index(db), key)?
            .find(h, |e| e.key() == key)
            .map(Entry::freq)
    }
}

impl<A: AccountingHook> PolicySwap for ShardStore<Policy, A> {
    fn set_policy_by_name(&mut self, name: &str, rng_seed: u64) -> bool {
        let Some(policy) = map_policy_name(name, rng_seed) else {
            return false;
        };
        if policy.name() != self.eviction.name() {
            self.eviction = policy;
            // The old policy picked these, and ranked them in its own way.
            self.victims.clear();
        }
        true
    }

    fn apply_encoding_thresholds(&mut self, thresholds: EncodingThresholds) {
        // Existing keys keep their encoding (#40). This only changes when a later insert converts.
        self.set_encoding_thresholds(thresholds);
    }
}

impl<A: AccountingHook> ShardStore<Policy, A> {
    /// Evict `victim`. Returns false if it is gone, or has earned its place since it was picked.
    fn evict(&mut self, victim: &Victim, now: UnixMillis) -> bool {
        let (db, key) = (victim.db, &*victim.key);
        let db_idx = self.db_index(db);
        if !self.expire_if_due(db, db_idx, key, now) {
            return false;
        }
        let h = self.key_hash(key);
        let may_go = self
            .slot_table(db_idx, key)
            .and_then(|t| t.find(h, |e| e.key() == key))
            .is_some_and(|entry| {
                let deadline = entry.expire_at();
                self.eviction.rank(entry.freq(), deadline) <= victim.rank
                    && (deadline.is_some() || !self.eviction.volatile_only())
            });
        if !may_go || !self.remove_object(db, db_idx, key, Removal::Evicted) {
            return false;
        }
        // Costs one flag test unless keyspace notifications are on (PROD-8).
        notify::record(EventClass::Evicted, "evicted", key, db);
        true
    }

    /// Move the hand on until it has found something to free: new `victims`, or expired keys,
    /// which are reaped here. Returns false if there was nothing in a whole round.
    fn find_victims(&mut self, now: UnixMillis) -> bool {
        let Self {
            dbs,
            slots,
            eviction,
            hand,
            victims,
            may_expire,
            lent,
            passive,
            ..
        } = self;
        let volatile_only = eviction.volatile_only();
        let salt = eviction.salt();
        let mut candidates: Vec<Candidate<'_>> = Vec::new();
        // How many of them are of rank 0.
        let mut unused = 0;
        let mut expired: Vec<(u32, Box<[u8]>)> = Vec::new();
        let mut looked = 0;

        let round = dbs.len() * *slots;
        let mut passed = 0;
        while passed < round {
            let (db_idx, slot) = (*hand / *slots, *hand % *slots);
            let table = dbs[db_idx].get(slot);
            // A database that was never written to has no tables. Step over all of it.
            let step = if table.is_some() { 1 } else { *slots - slot };
            passed += step;
            *hand = (*hand + step) % round;
            let Some(table) = table else { continue };
            if volatile_only && !may_expire[db_idx][slot] {
                debug_assert!(table.iter().all(|e| e.expire_at().is_none()));
                continue;
            }

            let db = db_idx as u32;
            let may_age = may_count(table, lent.any);
            may_expire[db_idx][slot] = false;
            looked += table.len();
            let quota = looked.div_ceil(LOOK_SHARE);
            for entry in table.iter() {
                let deadline = entry.expire_at();
                may_expire[db_idx][slot] |= deadline.is_some();
                if entry.is_expired(now) {
                    // On a replica it goes when the primary says so.
                    if !*passive {
                        expired.push((db, entry.key().into()));
                    }
                    continue;
                }
                if volatile_only && deadline.is_none() {
                    continue;
                }
                let freq = entry.freq();
                let rank = eviction.rank(freq, deadline);
                let aged = eviction.age(freq);
                if aged != freq && may_age {
                    entry.set_freq(aged);
                }
                // Enough unused keys make the others superfluous.
                if rank == 0 || unused < quota {
                    unused += usize::from(rank == 0);
                    candidates.push(Candidate {
                        rank,
                        lot: scan_hash(entry.key()) ^ salt,
                        entry,
                        db,
                    });
                }
            }
            let nothing = candidates.is_empty() && expired.is_empty();
            if unused > 0 || candidates.len() >= SAMPLE || (looked >= LOOK && !nothing) {
                break;
            }
        }

        let share = if unused > 0 {
            unused
        } else {
            candidates.len() / SHARE
        };
        let share = share.max(looked.div_ceil(LOOK_SHARE));
        if share < candidates.len() {
            candidates.select_nth_unstable_by_key(share, Candidate::turn);
            candidates.truncate(share);
        }
        // The next to go is the last.
        candidates.sort_unstable_by_key(|c| Reverse(c.turn()));
        victims.extend(candidates.iter().map(|c| Victim {
            db: c.db,
            key: c.entry.key().into(),
            rank: eviction.rank(c.entry.freq(), c.entry.expire_at()),
        }));
        let found = !(victims.is_empty() && expired.is_empty());

        expired.sort_unstable();
        for (db, key) in expired {
            let db_idx = self.db_index(db);
            self.expire_if_due(db, db_idx, &key, now);
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_eviction::REDIS_POLICY_NAMES;
    use ironcache_storage::{CountingAccounting, ExpireWrite, Keyspace, NewValue, Store};

    type TestStore = ShardStore<Policy, CountingAccounting>;

    const NOW: UnixMillis = UnixMillis(0);

    fn store(policy: &str) -> TestStore {
        let policy = map_policy_name(policy, 1).expect("a Redis policy name");
        ShardStore::with_hooks(4, policy, CountingAccounting::new())
    }

    fn set(st: &mut TestStore, key: &str, expire: ExpireWrite) {
        st.upsert(0, key.as_bytes(), NewValue::Bytes(b"value"), expire, NOW);
    }

    /// Insert `n` new keys, evicting one for each, and return the number of entries the hand looked
    /// at for each of them.
    fn looked_per_insert(
        st: &mut TestStore,
        n: usize,
        expire: impl Fn(usize) -> ExpireWrite,
    ) -> f64 {
        let round = st.dbs.len() * st.slots;
        let mut looked = 0;
        for i in 0..n {
            let from = st.hand;
            let lens: Vec<usize> = if st.victims.is_empty() {
                st.dbs.iter().flatten().map(|t| t.len()).collect()
            } else {
                Vec::new()
            };
            assert_eq!(st.evict_to_fit(st.used_memory() - 1, NOW), 1);
            let mut at = from;
            while at != st.hand {
                looked += lens.get(at).copied().unwrap_or(0);
                at = (at + 1) % round;
            }
            set(st, &format!("new{i:06}"), expire(i));
        }
        looked as f64 / n as f64
    }

    #[test]
    fn the_number_of_entries_looked_at_for_an_eviction_is_bounded() {
        for policy in REDIS_POLICY_NAMES {
            if policy == "noeviction" {
                continue;
            }
            let ttl = |i: usize| ExpireWrite::Set(UnixMillis(1_000 + (i as u64 * 7_919) % 5_000));
            for (n, slots) in [(2_000, 256), (40_000, 256), (40_000, 16)] {
                let mut st = store(policy).with_slots_per_db(slots);
                for i in 0..n {
                    let key = format!("old{i:06}");
                    set(&mut st, &key, ttl(i));
                    // The worst case for the default policy: no key is unused.
                    for _ in 0..3 {
                        st.read(0, key.as_bytes(), NOW);
                    }
                }
                let looked = looked_per_insert(&mut st, 1_000, ttl);
                assert!(
                    looked <= LOOK_SHARE as f64,
                    "{policy}, {n} keys in {slots} tables: {looked}"
                );
            }
        }
    }

    #[test]
    fn a_few_unused_keys_in_a_large_table_do_not_go_alone() {
        // One table, and 3 of its 2,000 keys were never read. Who goes with those must not depend
        // on the order in which the table is walked, which differs in every store.
        let unused: [&[u8]; 3] = [b"k0000", b"k0700", b"k1400"];
        let victims = || {
            let mut st = store("allkeys-lru").with_slots_per_db(1);
            for i in 0..2_000 {
                let key = format!("k{i:04}");
                set(&mut st, &key, ExpireWrite::Clear);
                if i % 700 != 0 {
                    st.read(0, key.as_bytes(), NOW);
                }
            }
            assert!(st.find_victims(NOW));
            st.victims.into_iter().map(|v| v.key).collect::<Vec<_>>()
        };
        let first = victims();
        assert_eq!(first.len(), 2_000usize.div_ceil(LOOK_SHARE));
        // The next to go is the last.
        let (others, next) = first.split_at(first.len() - unused.len());
        assert!(next.iter().all(|key| unused.contains(&&**key)), "{next:?}");
        assert!(others.iter().all(|key| !unused.contains(&&**key)));
        for _ in 0..5 {
            assert_eq!(victims(), first);
        }
    }

    #[test]
    fn a_volatile_policy_does_not_search_tables_without_a_deadline() {
        let mut st = store("volatile-lru");
        for i in 0..20_000 {
            set(&mut st, &format!("keep{i:05}"), ExpireWrite::Clear);
        }
        // Every key had a deadline once, so at first nothing is known.
        for flags in &mut st.may_expire[0] {
            *flags = true;
        }
        assert_eq!(st.evict_to_fit(0, NOW), 0);
        assert!(!st.may_expire[0].contains(&true));

        set(&mut st, "session", ExpireWrite::Set(UnixMillis(1_000)));
        assert_eq!(st.may_expire[0].iter().filter(|&&f| f).count(), 1);
        // The flags belong to the tables, so they move with them.
        st.swap_db(0, 3);
        assert!(st.may_expire[0].is_empty());
        assert_eq!(st.evict_to_fit(0, NOW), 1);
        assert_eq!(st.len(), 20_000);
    }

    #[test]
    fn a_search_finds_the_only_victim_wherever_it_starts() {
        // Databases 1 and 3 have never been written to, so they have no tables to walk.
        for hand in (0..1_024).step_by(31) {
            for db in [0, 2] {
                let mut st = store("volatile-lru");
                for other in [0, 2] {
                    st.upsert(other, b"keep", NewValue::Int(1), ExpireWrite::Clear, NOW);
                }
                let deadline = ExpireWrite::Set(UnixMillis(1_000));
                st.upsert(db, b"session", NewValue::Int(1), deadline, NOW);
                st.hand = hand;
                assert_eq!(st.evict_to_fit(0, NOW), 1, "from table {hand}");
                assert_eq!(st.evict_to_fit(0, NOW), 0);
                assert_eq!(st.len(), 2);
            }
        }
    }

    #[test]
    fn a_change_of_policy_drops_the_victims_and_repeating_the_name_changes_nothing() {
        let mut st = store("allkeys-lru");
        for i in 0..20_000 {
            set(&mut st, &format!("k{i:05}"), ExpireWrite::Clear);
        }
        let room = st.used_memory() - 1;
        assert_eq!(st.evict_to_fit(room, NOW), 1);
        let (left, hand) = (st.victims.len(), st.hand);
        assert!(left > 10);
        assert!(st.set_policy_by_name("ALLKEYS-LRU", 9));
        assert_eq!((st.victims.len(), st.hand), (left, hand));
        assert!(!st.set_policy_by_name("allkeys-ttl", 9));
        assert_eq!(st.policy_name(), "allkeys-lru");
        assert_eq!(st.victims.len(), left);
        assert!(st.set_policy_by_name("allkeys-lfu", 9));
        assert_eq!(st.policy_name(), "allkeys-lfu");
        assert!(st.victims.is_empty());
    }
}

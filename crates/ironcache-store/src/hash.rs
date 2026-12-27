// SPDX-License-Identifier: MIT OR Apache-2.0
//! The hash behind the store's tables and its large collections.
//!
//! This is foldhash, the default of `hashbrown`, with one difference: its seeds can be set. They
//! have to be random, or a client could choose keys that all land in the same place. But they
//! decide how full a table gets before it grows, so they have a say in how much memory a shard
//! uses, and eviction goes by that (ADR-0034). A random number that a decision depends on comes
//! from `Env` (ADR-0003), which is what [`seed_hashes`] is for. With the same seed and the same
//! commands, a store evicts the same keys at the same moments.

use foldhash::SharedSeed;
use foldhash::fast::{FoldHasher, RandomState};
use std::cell::Cell;
use std::hash::BuildHasher;
use std::sync::OnceLock;

pub(crate) type HashMap<K, V> = hashbrown::HashMap<K, V, TableHash>;

/// The part of the seed that is the same for the whole process. A table has only 8 bytes to
/// spare for its own part ([`TableHash`]), and there are keys that collide whatever those are.
static SHARED: OnceLock<SharedSeed> = OnceLock::new();

thread_local! {
    /// The seed for the next table on this thread, if [`seed_hashes`] was called here.
    static NEXT: Cell<Option<u64>> = const { Cell::new(None) };
    /// The seed for all large collections on this thread.
    static OF_MEMBERS: Cell<u64> = Cell::new(RandomState::default().hash_one(0));
}

/// Derive the seeds of all tables that this thread makes from now on from `seed`. The first call in
/// the process also sets the part that all threads share. Without a call the seeds are random.
pub fn seed_hashes(seed: u64) {
    SHARED.get_or_init(|| SharedSeed::from_u64(seed));
    NEXT.set(Some(seed));
    OF_MEMBERS.set(seed);
}

/// The hash function of one table. Each has another seed, or filling a table from another one, in
/// the order that one is laid out in, would take quadratic time.
#[derive(Debug, Clone)]
pub(crate) struct TableHash(u64);

impl TableHash {
    /// The one for the members of a large collection. All collections of a shard have the same: the
    /// cursor of a scan is a place in the order of the hashes, and it has to stay the right one if a
    /// command puts another collection where the first one was (`SUNIONSTORE s s t`). A replica does
    /// that with each change.
    ///
    /// Their tables split when they are full ([`ironcache_dashtable`]), so filling one in the order of
    /// another one takes no longer.
    pub(crate) fn of_members() -> Self {
        TableHash(OF_MEMBERS.get())
    }
}

impl Default for TableHash {
    fn default() -> Self {
        TableHash(match NEXT.get() {
            // A step of splitmix64.
            Some(seed) => {
                NEXT.set(Some(seed.wrapping_add(0x9E37_79B9_7F4A_7C15)));
                let z = (seed ^ (seed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^ (z >> 31)
            }
            None => RandomState::default().hash_one(0),
        })
    }
}

impl BuildHasher for TableHash {
    type Hasher = FoldHasher<'static>;

    #[inline]
    fn build_hasher(&self) -> FoldHasher<'static> {
        let shared = SHARED.get_or_init(|| SharedSeed::global_random().clone());
        FoldHasher::with_seed(self.0, shared)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_fixes_the_hashes_of_all_tables_to_come() {
        let hashes = |seed| {
            seed_hashes(seed);
            [(); 3].map(|()| TableHash::default().hash_one(b"key"))
        };
        let first = hashes(1);
        assert_eq!(hashes(1), first);
        assert!(hashes(2).iter().all(|h| !first.contains(h)));
        assert!(first[0] != first[1] && first[1] != first[2]);
        // Large collections all have the same one, and it depends on the seed as well.
        let two = || [(); 2].map(|()| TableHash::of_members().hash_one(b"key"));
        let of_members = |seed| {
            seed_hashes(seed);
            two()
        };
        let [one, other] = of_members(1);
        assert!(one == other && of_members(1) == [one; 2] && of_members(2) != [one; 2]);
        assert!(!hashes(1).contains(&one));
        // Without a seed they have the same one, too.
        let [one, other] = std::thread::spawn(two).join().unwrap();
        assert_eq!(one, other);
        // A clone of a table has to find what the original stored.
        let hash = TableHash::default();
        assert_eq!(hash.clone().hash_one(b"key"), hash.hash_one(b"key"));
    }
}

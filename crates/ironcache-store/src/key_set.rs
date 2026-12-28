// SPDX-License-Identifier: MIT OR Apache-2.0
//! A set of keys that may get large, and then goes as a whole.

use crate::hash::TableHash;
use hashbrown::hash_table::{Entry, HashTable};
use std::hash::BuildHasher;

/// A chunk has at most this many bytes. Only a key that does not fit into one has a larger one for
/// itself.
const CHUNK: usize = 64 * 1024;

/// The size of the number before each key, which is its length. (A client can send at most 1 GiB,
/// `proto-max-bulk-len`.)
const LENGTH: usize = size_of::<u32>();

/// Keys, each of them once, in the order in which they were added.
///
/// A shard keeps the names of the keys here that have changed ([`crate::follow`]). That can be a
/// million of them, and the clients of the shard should notice neither how the set grows nor how it is
/// dropped. So the keys are not allocated one by one, and the table does not have to look at them again
/// when it grows.
#[derive(Debug, Default)]
pub(crate) struct KeySet {
    /// The keys one after the other, each behind its length.
    chunks: Vec<Vec<u8>>,
    /// The number of bytes in all chunks.
    written: usize,
    places: HashTable<Place>,
    hasher: TableHash,
}

/// Where a key is.
#[derive(Debug, Clone, Copy)]
struct Place {
    /// A part of the hash of the key.
    hash: u32,
    chunk: u32,
    at: u32,
}

/// The hash of a [`Place`] for the table, which wants 64 bits.
fn spread(hash: u32) -> u64 {
    u64::from(hash).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// The key at the beginning of `bytes`, and what comes after it.
fn split_first(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<LENGTH>()?;
    rest.split_at_checked(u32::from_le_bytes(*length) as usize)
}

impl KeySet {
    /// Add `key`, if it is not there yet.
    pub(crate) fn insert(&mut self, key: &[u8]) {
        let hash = self.hasher.hash_one(key) as u32;
        let chunks = &self.chunks;
        let is_it = |place: &Place| {
            place.hash == hash
                && split_first(&chunks[place.chunk as usize][place.at as usize..])
                    .is_some_and(|(found, _)| found == key)
        };
        let entry = self
            .places
            .entry(spread(hash), is_it, |place| spread(place.hash));
        let Entry::Vacant(entry) = entry else { return };

        let length = LENGTH + key.len();
        let last = self.chunks.last();
        if last.is_none_or(|chunk| chunk.len() + length > CHUNK) {
            // The first one grows with the set, because most sets stay small.
            let room = if last.is_none() { 0 } else { CHUNK };
            self.chunks.push(Vec::with_capacity(room.max(length)));
        }
        let number = self.chunks.len() - 1;
        let chunk = &mut self.chunks[number];
        entry.insert(Place {
            hash,
            chunk: number as u32,
            at: chunk.len() as u32,
        });
        chunk.extend_from_slice(&(key.len() as u32).to_le_bytes());
        chunk.extend_from_slice(key);
        self.written += length;
    }

    /// The number of keys.
    pub(crate) fn len(&self) -> usize {
        self.places.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.places.is_empty()
    }

    /// About how much memory it takes. This only gets more with an [`Self::insert`].
    pub(crate) fn bytes(&self) -> usize {
        self.written + self.places.allocation_size()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &[u8]> + Clone + '_ {
        self.chunks.iter().flat_map(|chunk| {
            let mut rest = chunk.as_slice();
            std::iter::from_fn(move || {
                let (key, after) = split_first(rest)?;
                rest = after;
                Some(key)
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seed_hashes;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn it_has_each_key_once_and_in_order() {
        // One of them has no length, and three do not fit into a chunk.
        let long = |byte, more| vec![byte; CHUNK + more];
        let mut keys = vec![long(b'a', 0), Vec::new(), long(b'b', 5), long(b'c', 0)];
        for i in 0..40_000u32 {
            keys.push(format!("key:{i}:{}", "x".repeat(i as usize % 7)).into_bytes());
        }
        let mut set = KeySet::default();
        assert!(set.is_empty());
        assert_eq!(set.bytes(), 0);
        for (i, key) in keys.iter().enumerate() {
            set.insert(key);
            set.insert(&keys[i / 2]);
            assert_eq!(set.len(), i + 1);
        }
        assert!(set.iter().eq(keys.iter().map(Vec::as_slice)));

        let names: usize = keys.iter().map(|key| LENGTH + key.len()).sum();
        assert!(set.bytes() > names + keys.len() * size_of::<Place>());
        assert!(set.bytes() < names + 40 * keys.len());
        for chunk in &set.chunks {
            let (_, others) = split_first(chunk).unwrap();
            assert!(chunk.len() <= CHUNK || others.is_empty());
            assert!(chunk.capacity() <= CHUNK || others.is_empty());
        }
    }

    #[test]
    fn a_small_set_takes_little_memory() {
        let mut set = KeySet::default();
        for i in 0..10u8 {
            set.insert(&[i; 20]);
        }
        assert_eq!(set.chunks.len(), 1);
        assert!(set.chunks[0].capacity() < 500);
        assert!(set.bytes() < 500);
    }

    #[test]
    fn two_keys_with_the_same_hash_are_both_there() {
        seed_hashes(1);
        let mut set = KeySet::default();
        let (mut found, mut expected) = (HashMap::new(), HashSet::new());
        for i in 0..400_000u32 {
            let key = i.to_le_bytes();
            let hash = set.hasher.hash_one(&key[..]) as u32;
            if let Some(other) = found.insert(hash, key) {
                for key in [other, key] {
                    set.insert(&key);
                    expected.insert(key);
                }
            }
        }
        // There should be about 19 such pairs.
        assert!(!expected.is_empty());
        assert_eq!(set.len(), expected.len());
    }
}

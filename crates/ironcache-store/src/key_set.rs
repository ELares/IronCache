// SPDX-License-Identifier: MIT OR Apache-2.0
//! A set of keys that may get large, and then goes as a whole.
//!
//! A shard keeps the names of the keys here that have changed ([`crate::follow`]). If a key is a large
//! collection, there can be the names of the elements that have changed in it, too, or how much is left of
//! a list.

use crate::hash::TableHash;
use crate::kept::Kept;
use crate::kvobj;
use hashbrown::hash_table::{Entry, HashTable};
use ironcache_storage::DataType;
use std::hash::{BuildHasher, Hasher};
use std::iter::from_fn;

/// A chunk has at most this many bytes. Only a name that does not fit into one has a larger one for
/// itself. So every name begins at a place that fits into [`PLACE_BITS`].
const CHUNK: usize = 1 << PLACE_BITS;
const PLACE_BITS: u32 = 16;

/// The size of each of the two numbers before a name.
const NUMBER: usize = size_of::<u32>();

/// The number of a key if everything about it counts.
const WHOLE: u32 = u32::MAX;

/// Instead of a place: there is none. No name begins there, because it would not fit in.
const NOWHERE: u32 = u32::MAX;

/// Names, each of them once, in the order in which they were added, and each with a number.
///
/// There can be a million of them, and the clients of the shard should notice neither how they get more
/// nor how they are dropped. So they are not allocated one by one, and the table does not have to look
/// at them again when it grows.
#[derive(Debug, Default)]
struct Names {
    /// One after the other, each behind its number and its length. (A client can send at most 1 GiB,
    /// `proto-max-bulk-len`.)
    chunks: Vec<Vec<u8>>,
    /// The number of bytes in all chunks.
    written: usize,
    places: HashTable<Place>,
}

/// Where a name is.
#[derive(Debug, Clone, Copy)]
struct Place {
    /// A part of the hash of the name.
    hash: u32,
    /// The number of the chunk and the place in it.
    at: u32,
}

/// The hash of a [`Place`] for the table, which wants 64 bits.
fn spread(hash: u32) -> u64 {
    u64::from(hash).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// The number and the name at the beginning of `bytes`, and what comes after them.
fn split_first(bytes: &[u8]) -> Option<(u32, &[u8], &[u8])> {
    let (number, rest) = bytes.split_first_chunk::<NUMBER>()?;
    let (length, rest) = rest.split_first_chunk::<NUMBER>()?;
    let (name, rest) = rest.split_at_checked(u32::from_le_bytes(*length) as usize)?;
    Some((u32::from_le_bytes(*number), name, rest))
}

/// The chunk and the place in it that `at` stands for.
fn split(at: u32) -> (usize, usize) {
    ((at >> PLACE_BITS) as usize, at as usize % CHUNK)
}

/// Whether the name that these two make up, with this `hash`, is at a place in `chunks`.
fn is_at<'a>(
    chunks: &'a [Vec<u8>],
    hash: u32,
    [first, second]: [&'a [u8]; 2],
) -> impl Fn(&Place) -> bool + 'a {
    let length = first.len() + second.len();
    move |place| {
        place.hash == hash
            && find(chunks, place.at).is_some_and(|(_, name)| {
                name.len() == length && name.starts_with(first) && name.ends_with(second)
            })
    }
}

impl Names {
    /// Whether the name that these two make up is there.
    fn has(&self, hash: u32, parts: [&[u8]; 2]) -> bool {
        let found = self
            .places
            .find(spread(hash), is_at(&self.chunks, hash, parts));
        found.is_some()
    }

    /// Add the name that these two make up, if it is not there yet, with this `number`. Returns where it
    /// is, and whether it is new.
    fn add(&mut self, hash: u32, parts: [&[u8]; 2], number: u32) -> (u32, bool) {
        let [first, second] = parts;
        let length = first.len() + second.len();
        let is_it = is_at(&self.chunks, hash, parts);
        let entry = self
            .places
            .entry(spread(hash), is_it, |place| spread(place.hash));
        let entry = match entry {
            Entry::Occupied(known) => return (known.get().at, false),
            Entry::Vacant(entry) => entry,
        };

        let size = 2 * NUMBER + length;
        let last = self.chunks.last();
        if last.is_none_or(|chunk| chunk.len() + size > CHUNK) {
            // The first one grows with the names, because mostly there are only a few.
            let room = if last.is_none() { 0 } else { CHUNK };
            self.chunks.push(Vec::with_capacity(room.max(size)));
        }
        // Two chunks in a row have more than one of them could hold. So this would be more than 2 GiB, and
        // nobody remembers so many names ([`crate::follow`]).
        let count = u16::try_from(self.chunks.len()).expect("there are less than 65,536 chunks");
        let last = usize::from(count) - 1;
        let chunk = &mut self.chunks[last];
        let at = (last as u32) << PLACE_BITS | chunk.len() as u32;
        entry.insert(Place { hash, at });
        chunk.extend_from_slice(&number.to_le_bytes());
        chunk.extend_from_slice(&(length as u32).to_le_bytes());
        chunk.extend_from_slice(first);
        chunk.extend_from_slice(second);
        self.written += size;
        (at, true)
    }

    fn set_number(&mut self, at: u32, number: u32) {
        let (chunk, at) = split(at);
        self.chunks[chunk][at..at + NUMBER].copy_from_slice(&number.to_le_bytes());
    }

    /// About how much memory they take.
    fn bytes(&self) -> usize {
        self.written + self.places.allocation_size()
    }

    /// All of them with their numbers.
    fn iter(&self) -> impl Iterator<Item = (u32, &[u8])> + Clone + '_ {
        self.chunks.iter().flat_map(|chunk| {
            let mut rest = chunk.as_slice();
            from_fn(move || {
                let (number, name, after) = split_first(rest)?;
                rest = after;
                Some((number, name))
            })
        })
    }
}

/// The name at this place, and its number.
fn find(chunks: &[Vec<u8>], at: u32) -> Option<(u32, &[u8])> {
    let (chunk, at) = split(at);
    let (number, name, _) = split_first(chunks.get(chunk)?.get(at..)?)?;
    Some((number, name))
}

/// Keys, each of them once, in the order in which they were added. If a key is a collection, it can be
/// that only some of its elements count.
#[derive(Debug, Default)]
pub(crate) struct KeySet {
    /// The number of a key says which of the `parts` is about it, unless it is [`WHOLE`].
    keys: Names,
    parts: Vec<Part>,
    /// The names of the elements in all parts, each behind the number of its part. Its own number is the
    /// place of the next one in the same part, or [`NOWHERE`].
    elements: Names,
    hasher: TableHash,
    /// Whether nobody wants to know about elements any more ([`Self::forget_elements`]).
    has_only_keys: bool,
}

/// The elements that count, if those are not all.
#[derive(Debug, Clone, Copy)]
enum Part {
    /// Some of a hash, a set or a sorted set.
    Named {
        kind: DataType,
        len: u32,
        /// The places of the first and the last of their names, or [`NOWHERE`].
        ends: [u32; 2],
    },
    /// All of a list but these.
    List(Kept),
}

impl KeySet {
    /// Add `key`, if it is not there yet. Everything about it counts.
    pub(crate) fn insert(&mut self, key: &[u8]) {
        let (at, is_new) = self.add(key, WHOLE);
        if !is_new && !self.parts.is_empty() {
            self.keys.set_number(at, WHOLE);
        }
    }

    fn add(&mut self, key: &[u8], number: u32) -> (u32, bool) {
        let hash = self.hasher.hash_one(key) as u32;
        self.keys.add(hash, [&[], key], number)
    }

    /// Whether `key` is there.
    pub(crate) fn has(&self, key: &[u8]) -> bool {
        // Mostly there are none.
        !self.is_empty() && self.keys.has(self.hasher.hash_one(key) as u32, [&[], key])
    }

    /// Add `key`, if it is not there yet. It is a collection of this `kind`, and only these elements of it
    /// count, and those that did already. If they get more than `most`, everything does. If everything did
    /// before, it stays like that.
    pub(crate) fn insert_elements<'n>(
        &mut self,
        key: &[u8],
        kind: DataType,
        names: impl Iterator<Item = &'n [u8]>,
        most: usize,
    ) {
        let ends = [NOWHERE; 2];
        let Some((at, number)) = self.add_part(key, Part::Named { kind, len: 0, ends }) else {
            return;
        };
        let Part::Named {
            kind: known,
            len,
            ends,
        } = &mut self.parts[number as usize]
        else {
            return self.keys.set_number(at, WHOLE);
        };
        for name in names {
            let mut hasher = self.hasher.build_hasher();
            hasher.write_u32(number);
            hasher.write(name);
            let (hash, name) = (hasher.finish() as u32, [&number.to_le_bytes(), name]);
            let (at, is_new) = self.elements.add(hash, name, NOWHERE);
            if is_new {
                match *ends {
                    [_, NOWHERE] => *ends = [at; 2],
                    [_, last] => {
                        self.elements.set_number(last, at);
                        ends[1] = at;
                    }
                }
                *len += 1;
            }
        }
        if *known != kind || *len as usize > most {
            self.keys.set_number(at, WHOLE);
        }
    }

    /// Add `key`, if it is not there yet. It is a list, and everything but this counts. If some of it did already, less is
    /// left now. `is_earlier`: that was after this.
    pub(crate) fn insert_list(&mut self, key: &[u8], kept: Kept, is_earlier: bool) {
        let nothing = Part::List(Kept::all(kept.before()));
        let Some((at, number)) = self.add_part(key, nothing) else {
            return;
        };
        let part = &mut self.parts[number as usize];
        let left = match *part {
            Part::List(known) if is_earlier => kept.then(known),
            Part::List(known) => known.then(kept),
            Part::Named { .. } => Kept::default(),
        };
        *part = Part::List(left);
        if left.count == 0 {
            self.keys.set_number(at, WHOLE);
        }
    }

    /// Add `key` with this `part`, if it is not there yet. Returns where the key is, and which of the parts is about it, or
    /// `None` if everything counts.
    fn add_part(&mut self, key: &[u8], part: Part) -> Option<(u32, u32)> {
        if self.has_only_keys {
            self.insert(key);
            return None;
        }
        let new = self.parts.len() as u32;
        let (at, is_new) = self.add(key, new);
        if is_new {
            self.parts.push(part);
            return Some((at, new));
        }
        let (number, _) = find(&self.keys.chunks, at)?;
        (number != WHOLE).then_some((at, number))
    }

    /// Everything counts about all keys, also about those that are still to come.
    pub(crate) fn forget_elements(&mut self) {
        self.has_only_keys = true;
        (self.parts, self.elements) = Default::default();
    }

    /// The number of keys.
    pub(crate) fn len(&self) -> usize {
        self.keys.places.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.keys.places.is_empty()
    }

    /// About how much memory it takes. This only gets more, except with [`Self::forget_elements`].
    pub(crate) fn bytes(&self) -> usize {
        let parts = self.parts.capacity() * size_of::<Part>();
        self.keys.bytes() + parts + self.elements.bytes()
    }

    /// The keys, and which elements of them count. `None`: everything does.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&[u8], Option<Elements<'_>>)> + Clone + '_ {
        self.keys.iter().map(|(number, key)| {
            let elements = self.parts.get(number as usize).map(|part| match *part {
                Part::Named { kind, ends, .. } => {
                    let [first, _] = ends;
                    Elements::Named(Named {
                        names: &self.elements,
                        kind,
                        first,
                    })
                }
                Part::List(kept) => Elements::List(kept),
            });
            (key, elements)
        })
    }
}

/// Those elements of a collection that have changed. Everything else about it is as it was before,
/// except maybe its deadline.
#[derive(Debug, Clone, Copy)]
pub enum Elements<'a> {
    /// Some of a hash, a set or a sorted set.
    Named(Named<'a>),
    /// All of a list but these.
    List(Kept),
}

impl Elements<'_> {
    /// Whether this is about what `entry` is now.
    #[must_use]
    pub fn are_of(&self, entry: &kvobj::Entry) -> bool {
        let (kind, len) = (entry.data_type(), entry.collection_len());
        match self {
            Elements::Named(named) => kind == named.kind,
            Elements::List(kept) => kind == DataType::List && len == Some(kept.after()),
        }
    }
}

/// The elements of a collection with these names.
#[derive(Debug, Clone, Copy)]
pub struct Named<'a> {
    names: &'a Names,
    kind: DataType,
    /// The place of the first name, or [`NOWHERE`].
    first: u32,
}

impl<'a> Named<'a> {
    /// What kind of collection it is.
    #[must_use]
    pub fn kind(&self) -> DataType {
        self.kind
    }

    /// The fields of a hash, or the members of a set or a sorted set. Each of them is there once, in the
    /// order in which they have changed for the first time.
    pub fn names(&self) -> impl Iterator<Item = &'a [u8]> + Clone + use<'a> {
        let (chunks, mut next) = (&self.names.chunks, self.first);
        from_fn(move || {
            // There is nothing at `NOWHERE`.
            let (after, name) = find(chunks, next)?;
            next = after;
            name.get(NUMBER..)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seed_hashes;
    use std::collections::{BTreeMap, HashMap, HashSet};

    fn keys(set: &KeySet) -> impl Iterator<Item = &[u8]> {
        set.iter().map(|(key, _)| key)
    }

    #[test]
    fn it_has_each_key_once_and_in_order() {
        // One of them has no length, and three do not fit into a chunk.
        let long = |byte, more| vec![byte; CHUNK + more];
        let mut names = vec![long(b'a', 0), Vec::new(), long(b'b', 5), long(b'c', 0)];
        for i in 0..40_000u32 {
            names.push(format!("key:{i}:{}", "x".repeat(i as usize % 7)).into_bytes());
        }
        let mut set = KeySet::default();
        assert!(set.is_empty());
        assert_eq!(set.bytes(), 0);
        for (i, key) in names.iter().enumerate() {
            assert!(!set.has(key));
            set.insert(key);
            set.insert(&names[i / 2]);
            assert!(set.has(key) && set.has(&names[i / 2]));
            assert_eq!(set.len(), i + 1);
        }
        assert!(keys(&set).eq(names.iter().map(Vec::as_slice)));
        assert!(set.iter().all(|(_, elements)| elements.is_none()));

        let bytes: usize = names.iter().map(|key| 2 * NUMBER + key.len()).sum();
        assert!(set.bytes() > bytes + names.len() * size_of::<Place>());
        assert!(set.bytes() < bytes + 21 * names.len());
        for chunk in &set.keys.chunks {
            let (_, _, others) = split_first(chunk).unwrap();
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
        assert_eq!(set.keys.chunks.len(), 1);
        assert!(set.keys.chunks[0].capacity() < 600);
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

    #[test]
    fn an_element_of_one_key_is_not_one_of_another_with_the_same_hash() {
        seed_hashes(1);
        let (mut set, mut known, mut same) = (KeySet::default(), HashSet::new(), 0);
        for i in 0..400_000_u32 {
            let mut hasher = set.hasher.build_hasher();
            hasher.write_u32(i);
            hasher.write(b"a");
            same += usize::from(!known.insert(hasher.finish() as u32));
            set.insert_elements(&i.to_le_bytes(), DataType::Set, [&b"a"[..]].into_iter(), 1);
        }
        // There should be about 19 of them.
        assert!(same > 0);
        assert!(set.iter().all(|(_, elements)| names(elements) == ["a"]));
    }

    /// The names of these elements.
    fn names(elements: Option<Elements<'_>>) -> Vec<String> {
        let Some(Elements::Named(of)) = elements else {
            return Vec::new();
        };
        let names = of.names().map(|name| name.escape_ascii().to_string());
        names.collect()
    }

    /// `key: element element`, or only the key if everything about it counts.
    fn shown(set: &KeySet) -> Vec<String> {
        let keys = set.iter().map(|(key, elements)| {
            let key = key.escape_ascii();
            match elements {
                None => key.to_string(),
                Some(Elements::Named(of)) => {
                    format!("{:?} {key}: {}", of.kind(), names(elements).join(" "))
                }
                Some(Elements::List(Kept { count, gone, new })) => {
                    format!("{key}: {count}, {gone:?} gone, {new:?} new")
                }
            }
        });
        keys.collect()
    }

    fn insert(set: &mut KeySet, key: &str, elements: &[&str], most: usize) {
        let names = elements.iter().map(|name| name.as_bytes());
        set.insert_elements(key.as_bytes(), DataType::Hash, names, most);
    }

    #[test]
    fn everything_about_a_key_is_more_than_some_elements() {
        let mut set = KeySet::default();
        insert(&mut set, "one", &["a", "b"], 3);
        insert(&mut set, "two", &["b"], 3);
        insert(&mut set, "deadline", &[], 3);
        set.insert(b"three");
        insert(&mut set, "one", &["b", "", "a"], 3);
        let known = ["Hash one: a b ", "Hash two: b", "Hash deadline: ", "three"];
        assert_eq!(shown(&set), known);
        // One of them is one too many, the next is everything, and with the third nothing can be added.
        insert(&mut set, "one", &["c"], 3);
        set.insert(b"two");
        insert(&mut set, "three", &["a"], 3);
        insert(&mut set, "one", &["d"], 100);
        assert_eq!(shown(&set), ["one", "two", "Hash deadline: ", "three"]);
        // If it is something else now, nobody knows what was there before.
        insert(&mut set, "four", &["a"], 3);
        set.insert_elements(b"four", DataType::Set, [&b"b"[..]].into_iter(), 3);
        assert_eq!(shown(&set)[4..], ["four"]);
        assert_eq!(set.len(), 5);
    }

    #[test]
    fn it_can_do_without_the_elements() {
        let mut set = KeySet::default();
        set.insert(b"zero");
        let only_keys = set.bytes();
        insert(&mut set, "one", &["a", "b"], 3);
        let with_elements = set.bytes();
        assert!(with_elements > only_keys);
        set.forget_elements();
        assert!((only_keys..with_elements).contains(&set.bytes()));
        insert(&mut set, "one", &["c"], 3);
        insert(&mut set, "two", &["a"], 3);
        assert_eq!(shown(&set), ["zero", "one", "two"]);
    }

    #[test]
    fn it_knows_what_is_left_of_a_list() {
        let kept = |count, gone, new| Kept { count, gone, new };
        let (first, second) = (kept(10, [1, 0], [0, 2]), kept(9, [3, 0], [1, 0]));
        let both = "7, [4, 0] gone, [1, 2] new";
        let mut set = KeySet::default();
        set.insert_list(b"a", first, false);
        assert_eq!(shown(&set), ["a: 10, [1, 0] gone, [0, 2] new"]);
        set.insert_list(b"a", second, false);
        // Whoever has to wait brings the first one back when the second one is there.
        set.insert_list(b"b", second, false);
        set.insert_list(b"b", first, true);
        assert_eq!(shown(&set), [format!("a: {both}"), format!("b: {both}")]);

        // Nothing is left any more, and that stays like that.
        set.insert_list(b"a", kept(2, [8, 0], [0, 0]), false);
        set.insert_list(b"a", Kept::all(2), false);
        assert_eq!(shown(&set)[0], "a");
        // Everything about a key is more than what is left of a list.
        set.insert(b"b");
        set.insert_list(b"b", first, true);
        assert_eq!(shown(&set)[1], "b");
        // It was something else before, or it is now.
        insert(&mut set, "c", &["d"], 3);
        set.insert_list(b"c", first, false);
        set.insert_list(b"d", first, false);
        insert(&mut set, "d", &["e"], 3);
        assert_eq!(shown(&set)[2..], ["c", "d"]);

        set.forget_elements();
        set.insert_list(b"e", first, false);
        assert_eq!(shown(&set), ["a", "b", "c", "d", "e"]);
    }

    /// What it has to be: a list of keys, and with each of them a list of elements, or none.
    type Simple = Vec<(Vec<u8>, Option<Vec<Vec<u8>>>)>;

    #[test]
    fn it_does_what_a_simple_list_does() {
        let mut state = 1_u32;
        let mut below = |end: usize| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 8) as usize % end
        };
        for (keys, elements, steps) in [(30, 20, 200), (400, 60, 4_000)] {
            let mut set = KeySet::default();
            let mut simple = Simple::new();
            let mut places: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
            for _ in 0..steps {
                let key = format!("key:{}", below(keys)).into_bytes();
                let place = *places.entry(key.clone()).or_insert_with(|| {
                    simple.push((key.clone(), Some(Vec::new())));
                    simple.len() - 1
                });
                let known = &mut simple[place].1;
                if below(200) == 0 {
                    set.insert(&key);
                    *known = None;
                    continue;
                }
                let name = |number: usize| match number % 9 {
                    0 => vec![b'x'; number * 300],
                    _ => number.to_string().into_bytes(),
                };
                let names: Vec<_> = (0..below(4)).map(|_| name(below(elements))).collect();
                let slices = names.iter().map(Vec::as_slice);
                set.insert_elements(&key, DataType::ZSet, slices, 15);
                if let Some(of_key) = known {
                    for name in names {
                        if !of_key.contains(&name) {
                            of_key.push(name);
                        }
                    }
                    if of_key.len() > 15 {
                        *known = None;
                    }
                }
            }
            let copy = |(key, elements): (&[u8], Option<Elements>)| {
                let names = elements.map(|elements| match elements {
                    Elements::Named(named) => named.names().map(<[u8]>::to_vec).collect(),
                    Elements::List(kept) => panic!("{kept:?}"),
                });
                (key.to_vec(), names)
            };
            let all: Simple = set.iter().map(copy).collect();
            assert_eq!(all, simple);
            let whole = simple.iter().filter(|(_, names)| names.is_none()).count();
            assert!(whole > 0 && whole < simple.len(), "{whole}");
        }
    }
}

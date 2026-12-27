// SPDX-License-Identifier: MIT OR Apache-2.0
//! The members of a large collection, which can be found by name.
//!
//! They are in an array, in no particular order and without gaps: when one of them goes, the last one
//! gets its place. A table says at which place a name is. So there is one copy of each name, and the
//! table takes only a few bytes per member.
//!
//! The array grows by adding a part to it and the table by splitting one of its segments. A
//! collection of any size does that without a pause.

use crate::hash::TableHash;
use crate::name::{Name, Sought};
use ironcache_dashtable::index::{DashIndex, Entry};
use ironcache_storage::allocated_size;
use std::hash::BuildHasher;
use std::mem;

/// The members in one part of the array. With members of 16, 24 or 32 bytes this is one of the sizes
/// that the allocator hands out.
const PART: usize = 512;

/// What the array of a `Vec` or `VecDeque` with room for `capacity` elements costs.
pub(crate) fn array_bytes<T>(capacity: usize) -> usize {
    allocated_size(capacity * size_of::<T>())
}

/// Make room for one more. The room doubles, and it begins with one: most of the small collections
/// are very small.
pub(crate) fn make_room<T>(all: &mut Vec<T>) {
    if all.len() == all.capacity() {
        all.reserve_exact(all.len().max(1));
    }
}

/// Once three quarters of the room are not used any more, keep only twice of what is used.
pub(crate) fn give_back<T>(all: &mut Vec<T>) {
    if all.capacity() > 8 && all.len() <= all.capacity() / 4 {
        all.shrink_to(2 * all.len());
    }
}

/// A member of a collection. No two members of one have the same name.
pub(crate) trait Named {
    fn name(&self) -> &Name;
}

impl<V> Named for (Name, V) {
    fn name(&self) -> &Name {
        &self.0
    }
}

/// See the module documentation.
#[derive(Debug, Clone)]
pub(crate) struct Members<T> {
    /// The parts of the array. All but the last one are full.
    parts: Vec<Vec<T>>,
    len: usize,
    /// The place of each member.
    places: DashIndex<u32>,
    hasher: TableHash,
}

impl<T: Named> Members<T> {
    pub(crate) fn new() -> Self {
        Members {
            parts: Vec::new(),
            len: 0,
            places: DashIndex::new(),
            hasher: TableHash::default(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// All members, in the order of their places.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        self.parts.iter().flatten()
    }

    /// The member at a place.
    pub(crate) fn get(&self, place: u32) -> &T {
        let place = place as usize;
        &self.parts[place / PART][place % PART]
    }

    pub(crate) fn get_mut(&mut self, place: u32) -> &mut T {
        let place = place as usize;
        &mut self.parts[place / PART][place % PART]
    }

    /// What finds a name in the table.
    pub(crate) fn hash(&self, name: &[u8]) -> u64 {
        self.hasher.hash_one(name)
    }

    /// The place of the member with this name, which has this hash.
    pub(crate) fn place_of(&self, hash: u64, name: &Sought<'_>) -> Option<u32> {
        let is_it = |&place: &u32| self.get(place).name() == name;
        self.places.find(hash, is_it).copied()
    }

    /// Add a member whose name, with this hash, is not there yet. This returns its place.
    pub(crate) fn add(&mut self, hash: u64, member: T) -> u32 {
        let place = u32::try_from(self.len).expect("4 billion members take more than 150 GB");
        if self.len % PART == 0 {
            // The first part grows with the collection.
            let room = if self.len == 0 { 0 } else { PART };
            self.parts.push(Vec::with_capacity(room));
        }
        if let Some(part) = self.parts.last_mut() {
            if part.len() == part.capacity() {
                part.reserve_exact(part.len().max(16).min(PART - part.len()));
            }
            part.push(member);
        }
        self.len += 1;
        // Not a method, because the table is being changed.
        let hash_at = |&place: &u32| {
            let place = place as usize;
            let member = &self.parts[place / PART][place % PART];
            self.hasher.hash_one(&member.name()[..])
        };
        if let Entry::Vacant(entry) = self.places.entry(hash, |_| false, hash_at) {
            entry.insert(place);
        }
        place
    }

    /// Take out the member at a place, whose name has this hash. If it is not the last one, the last
    /// one is there afterwards.
    pub(crate) fn remove(&mut self, hash: u64, place: u32) -> T {
        let last = (self.len - 1) as u32;
        if let Ok(entry) = self.places.find_entry(hash, |&other| other == place) {
            entry.remove();
        }
        if place != last {
            let hash = self.hash(self.get(last).name());
            if let Some(other) = self.places.find_mut(hash, |&other| other == last) {
                *other = place;
            }
        }
        let end = self.parts.last_mut().and_then(Vec::pop);
        let mut member = end.expect("there is a member at this place");
        if place != last {
            mem::swap(&mut member, self.get_mut(place));
        }
        self.len -= 1;
        if self.len % PART == 0 {
            self.parts.pop();
            give_back(&mut self.parts);
        }
        if let [only] = &mut self.parts[..] {
            give_back(only);
        }
        member
    }

    /// What the array and the table cost, without the members' own allocations. This takes the same
    /// time for a collection of any size.
    pub(crate) fn bytes(&self) -> usize {
        let full = self.parts.len().saturating_sub(1);
        let last = self.parts.last().map_or(0, Vec::capacity);
        let table = self.places.allocation_sizes().map(allocated_size);
        array_bytes::<Vec<T>>(self.parts.capacity())
            + full * array_bytes::<T>(PART)
            + array_bytes::<T>(last)
            + table.iter().sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_env::{Rng as _, SplitMix64};

    type Member = (Name, u32);

    /// Its name is a long one now and then.
    fn member(number: u32) -> Member {
        let name = match number % 4 {
            0 => format!("a rather long name for number {number}"),
            _ => format!("m{number}"),
        };
        (Sought::from(name.as_bytes()).to_name(), number)
    }

    fn add(members: &mut Members<Member>, member: Member) -> u32 {
        members.add(members.hash(&member.0), member)
    }

    fn remove(members: &mut Members<Member>, place: u32) -> Member {
        let hash = members.hash(&members.get(place).0);
        members.remove(hash, place)
    }

    fn place_of(members: &Members<Member>, name: &[u8]) -> Option<u32> {
        members.place_of(members.hash(name), &Sought::from(name))
    }

    fn members(count: u32) -> Members<Member> {
        let mut members = Members::new();
        for number in 0..count {
            assert_eq!(add(&mut members, member(number)), number);
        }
        members
    }

    /// `members` is what `expected` is, place by place.
    fn check(members: &Members<Member>, expected: &[Member]) {
        assert_eq!(members.len(), expected.len());
        assert!(members.iter().eq(expected));
        for (place, member) in expected.iter().enumerate() {
            assert_eq!(place_of(members, &member.0), Some(place as u32));
            assert_eq!(members.get(place as u32), member);
        }
        for number in [u32::MAX, u32::MAX - 1] {
            assert_eq!(place_of(members, &member(number).0), None);
        }
        assert_eq!(members.places.len(), expected.len());
        // All parts but the last are full.
        let parts = &members.parts;
        assert_eq!(parts.len(), expected.len().div_ceil(PART));
        let mut full = parts.iter().rev().skip(1);
        assert!(full.all(|part| (part.len(), part.capacity()) == (PART, PART)));
        assert!(parts.iter().all(|part| part.capacity() <= PART));
    }

    #[test]
    fn members_come_and_go() {
        let mut rng = SplitMix64::new(3);
        let (mut members, mut expected) = (Members::new(), Vec::new());
        let mut next = 0;
        for most in [30, 0, 20, 5, 1_200, 500, 520, 0] {
            let grows = expected.len() < most;
            while expected.len() != most {
                let len = expected.len();
                if len == 0 || rng.gen_below(4) < if grows { 3 } else { 1 } {
                    next += 1;
                    assert_eq!(add(&mut members, member(next)), len as u32);
                    expected.push(member(next));
                } else {
                    let place = rng.gen_below(len as u64) as u32;
                    let gone = remove(&mut members, place);
                    assert_eq!(gone, expected.swap_remove(place as usize));
                    assert_eq!(place_of(&members, &gone.0), None);
                }
                if len < 40 || len % PART < 2 || rng.gen_below(100) == 0 {
                    check(&members, &expected);
                }
            }
        }
        // There is only room for a few parts.
        assert!(members.bytes() <= 8 * 24, "{}", members.bytes());
    }

    #[test]
    fn a_member_can_be_changed_in_its_place() {
        let count = 2 * PART as u32;
        let mut members = members(count);
        for place in 0..count {
            members.get_mut(place).1 += 1;
        }
        assert!(members.iter().map(|member| member.1).eq(1..=count));
    }

    #[test]
    fn a_collection_gives_back_what_it_does_not_need() {
        let mut members = members(100_000);
        let full = members.bytes();
        // 32 bytes for each, and about 10 for the table.
        assert!(full < 100_000 * 44, "{full}");
        while members.len() > 1_000 {
            remove(&mut members, 0);
        }
        assert!(members.bytes() < full / 60, "{} of {full}", members.bytes());
        while members.len() > 5 {
            remove(&mut members, 0);
        }
        // Room for 16 of them and for a few parts, and a table with one segment.
        let most = 16 * 32 + 8 * 24 + 384 + 8;
        assert!(members.bytes() <= most, "{}", members.bytes());
    }

    #[test]
    fn a_copy_grows_like_the_original() {
        for len in [3, 17, 300, PART as u32, 1_300] {
            let mut expected: Vec<Member> = (0..len).map(member).collect();
            let members = members(len);
            let mut copy = members.clone();
            check(&copy, &expected);
            for number in len..len + 700 {
                add(&mut copy, member(number));
                expected.push(member(number));
            }
            check(&copy, &expected);
            check(&members, &expected[..len as usize]);
        }
    }
}

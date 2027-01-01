// SPDX-License-Identifier: MIT OR Apache-2.0
//! The members of a large collection, which can be found by name.
//!
//! They are in an array, in no particular order and without gaps: when one of them goes, the last one
//! gets its place. A table says at which place a name is. So there is one copy of each name, and the
//! table takes only a few bytes per member.
//!
//! The array grows by adding a part to it and the table by splitting one of its segments. A
//! collection of any size does that without a pause.
//!
//! ## The steps of a scan
//!
//! `SSCAN`, `HSCAN` and `ZSCAN` go through the members in the order of their hashes, as `SCAN` does
//! with the keys ([`crate::scan`]). Each step takes whole segments of the table, until it has seen
//! enough members. The hash of a name does not change while the server runs, so nobody is missed who
//! is there from the first step to the last, whatever else comes and goes, and even if there is
//! another collection with the same members instead of the first one.
//!
//! | Bits of a cursor | |
//! |---|---|
//! | 0 to 31 | a mark of the hash function |
//! | 32 | whether the scan has begun once more |
//! | 33 to 52 | the place: what the hashes there begin with |
//!
//! So a cursor is less than 2^53, for clients that read it as a floating-point number.
//!
//! After a restart, or on another replica, the hashes are others, and a place means nothing. The mark
//! shows that. Then the scan begins once more, still in small steps. If that happens to it again, the
//! step returns all members at once, or a client that asks two replicas in turn would never get to the
//! end.

use crate::hash::TableHash;
use crate::name::Name;
use ironcache_dashtable::index::{Allocations, DashIndex, Entry, Segment};
use ironcache_storage::{ScanCursor, allocated_size};
use std::hash::BuildHasher;
use std::mem;

/// The members in one part of the array. With members of 24, 32 or 48 bytes this is one of the sizes
/// that the allocator hands out.
const PART: usize = 512;

/// A large collection is a list of its members all the same if there are at most this many. Going through
/// them takes no longer than finding one in a table.
pub(crate) const FEW: usize = 32;

const MARK_BITS: u32 = 32;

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

/// Take out the elements at these places, which are in order, and call `gone` with each of them.
pub(crate) fn remove_places<T>(all: &mut Vec<T>, places: &[usize], mut gone: impl FnMut(&T)) {
    let mut places = places.iter().peekable();
    let mut place = 0;
    all.retain(|element| {
        let goes = places.next_if_eq(&&place).is_some();
        place += 1;
        if goes {
            gone(element);
        }
        !goes
    });
    give_back(all);
}

/// A member of a collection. No two members of one have the same name.
pub(crate) trait Named {
    fn name(&self) -> &Name;
}

impl Named for Name {
    fn name(&self) -> &Name {
        self
    }
}

impl<V> Named for (Name, V) {
    fn name(&self) -> &Name {
        &self.0
    }
}

/// See the module documentation.
#[derive(Debug)]
pub(crate) struct Members<T> {
    /// The parts of the array. All but the last one are full.
    parts: Vec<Vec<T>>,
    len: usize,
    /// The place of each member.
    places: DashIndex<u32>,
    hasher: TableHash,
    /// What the array and the table cost. The store asks for that twice with every command.
    bytes: usize,
}

impl<T: Clone> Clone for Members<T> {
    fn clone(&self) -> Self {
        let mut copy = Members {
            parts: self.parts.clone(),
            len: self.len,
            places: self.places.clone(),
            hasher: self.hasher.clone(),
            bytes: 0,
        };
        // It only has as much room as it needs.
        copy.count_bytes(Sizes::default());
        copy
    }
}

/// The sizes of all allocations: how many parts the array has, for how many there is room in the list of
/// them, for how many members in the last one, and the table.
type Sizes = ([usize; 3], Allocations);

impl<T> Members<T> {
    /// Most of the time they are the same after an edit.
    fn sizes(&self) -> Sizes {
        let last = self.parts.last().map_or(0, Vec::capacity);
        let array = [self.parts.len(), self.parts.capacity(), last];
        (array, self.places.allocations())
    }

    /// Put `bytes` right after an edit before which the sizes were these.
    fn count_bytes(&mut self, before: Sizes) {
        let sizes = self.sizes();
        if sizes != before {
            let ([parts, room, last], table) = sizes;
            self.bytes = array_bytes::<Vec<T>>(room)
                + parts.saturating_sub(1) * array_bytes::<T>(PART)
                + array_bytes::<T>(last)
                + DashIndex::<u32>::cost(table, allocated_size);
        }
    }
}

impl<T: Named> Members<T> {
    pub(crate) fn new() -> Self {
        Members {
            parts: Vec::new(),
            len: 0,
            places: DashIndex::new(),
            hasher: TableHash::of_members(),
            bytes: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// All members, in the order of their places.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        self.parts.iter().flatten()
    }

    /// The parts of the array, with all members in the order of their places.
    pub(crate) fn parts(&self) -> &[Vec<T>] {
        &self.parts
    }

    /// Take out all members, in the order of their places.
    pub(crate) fn take_all(&mut self) -> Vec<T> {
        let all = mem::replace(self, Members::new());
        all.parts.into_iter().flatten().collect()
    }

    /// Free all of it, piece by piece ([`crate::waste`]). `cost` is what a member has allocated for itself.
    pub(crate) fn into_pieces(self, cost: impl Fn(&T) -> usize) -> impl Iterator<Item = usize> {
        let members = self.parts.into_iter().map(move |part| {
            let members = part.iter().map(&cost).sum::<usize>();
            array_bytes::<T>(part.capacity()) + members
        });
        let places = self.places.into_segments();
        members.chain(places.map(|some| array_bytes::<Segment<u32>>(some.capacity())))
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
    pub(crate) fn place_of(&self, hash: u64, name: &[u8]) -> Option<u32> {
        let is_it = |&place: &u32| self.get(place).name()[..] == *name;
        self.places.find(hash, is_it).copied()
    }

    /// The member with this name.
    pub(crate) fn find(&self, name: &[u8]) -> Option<&T> {
        let place = self.place_of(self.hash(name), name)?;
        Some(self.get(place))
    }

    /// Add a member whose name, with this hash, is not there yet. This returns its place.
    pub(crate) fn add(&mut self, hash: u64, member: T) -> u32 {
        let place = u32::try_from(self.len).expect("4 billion members take more than 140 GB");
        let sizes = self.sizes();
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
        self.count_bytes(sizes);
        place
    }

    /// Take out the member at a place, whose name has this hash. If it is not the last one, the last
    /// one is there afterwards.
    pub(crate) fn remove(&mut self, hash: u64, place: u32) -> T {
        let last = (self.len - 1) as u32;
        let sizes = self.sizes();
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
        self.count_bytes(sizes);
        member
    }

    /// Visit about `count` members from `cursor` on, up to 63 more. This returns where the next step
    /// begins, or [`ScanCursor::START`] if nothing is left.
    pub(crate) fn scan(
        &self,
        cursor: ScanCursor,
        count: usize,
        mut visit: impl FnMut(&T),
    ) -> ScanCursor {
        let mark = self.hasher.hash_one(b"mark") >> (64 - MARK_BITS);
        let (its_mark, position) = (cursor.0 % (1 << MARK_BITS), cursor.0 >> MARK_BITS);
        let (mut place, mut again) = (position >> 1, position % 2);
        if cursor.is_start() {
            // It has no mark.
        } else if its_mark != mark {
            if again == 1 {
                self.iter().for_each(visit);
                return ScanCursor::START;
            }
            (place, again) = (0, 1);
        }
        let mut visited = 0;
        let hash_at = |&at: &u32| self.hash(self.get(at).name());
        loop {
            let next = self.places.visit_from(place as u32, hash_at, |&at| {
                visited += 1;
                visit(self.get(at));
            });
            match next {
                None => return ScanCursor::START,
                Some(next) => place = u64::from(next),
            }
            if visited >= count {
                return ScanCursor((place << 1 | again) << MARK_BITS | mark);
            }
        }
    }

    /// What the array and the table cost, without the members' own allocations.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

/// Go through all steps of a scan, for tests. `step` is one step from this cursor on. The next one has to
/// come behind it, and it has to be a number that a floating-point number can be.
#[cfg(test)]
pub(crate) fn go_through(mut cursor: ScanCursor, mut step: impl FnMut(ScanCursor) -> ScanCursor) {
    loop {
        let next = step(cursor);
        if next.is_start() {
            return;
        }
        assert!(next > cursor && next.0 < 1 << 53, "{cursor:?} {next:?}");
        cursor = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::seed_hashes;
    use ironcache_env::{Rng as _, SplitMix64};
    use std::collections::BTreeSet;

    type Member = (Name, u32);

    /// Its name is a long one now and then.
    fn member(number: u32) -> Member {
        let name = match number % 4 {
            0 => format!("a rather long name for number {number}"),
            _ => format!("m{number}"),
        };
        (Name::new(name.as_bytes()), number)
    }

    fn add(members: &mut Members<Member>, member: Member) -> u32 {
        members.add(members.hash(&member.0), member)
    }

    fn remove(members: &mut Members<Member>, place: u32) -> Member {
        let hash = members.hash(&members.get(place).0);
        members.remove(hash, place)
    }

    fn place_of(members: &Members<Member>, name: &[u8]) -> Option<u32> {
        members.place_of(members.hash(name), name)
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
        // It has noticed every change of what it costs.
        let costs = parts
            .iter()
            .map(|part| array_bytes::<Member>(part.capacity()));
        assert_eq!(
            members.bytes(),
            array_bytes::<Vec<Member>>(parts.capacity())
                + costs.sum::<usize>()
                + DashIndex::<u32>::cost(members.places.allocations(), allocated_size)
        );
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

    /// One step of a scan: where it goes on, and who has been visited.
    fn step(members: &Members<Member>, cursor: ScanCursor, count: usize) -> (ScanCursor, Vec<u32>) {
        let mut seen = Vec::new();
        let next = members.scan(cursor, count, |member| seen.push(member.1));
        (next, seen)
    }

    /// Who has been visited by each step of a scan.
    fn steps(members: &Members<Member>, count: usize) -> Vec<Vec<u32>> {
        let mut steps = Vec::new();
        go_through(ScanCursor::START, |cursor| {
            let (next, seen) = step(members, cursor, count);
            steps.push(seen);
            next
        });
        steps
    }

    #[test]
    fn a_step_costs_the_same_however_many_members_there_are() {
        for count in [1, 10, 1_000] {
            for len in [0, 1, 17, 100, 3_000, 100_000] {
                let steps = steps(&members(len), count);
                let (last, before) = steps.split_last().unwrap();
                // There may be one segment more than somebody wants.
                assert!(last.len() < count + 64);
                let may_be = count..count + 64;
                assert!(before.iter().all(|seen| may_be.contains(&seen.len())));
                let mut seen = steps.concat();
                seen.sort_unstable();
                assert!(seen.into_iter().eq(0..len));
            }
        }
    }

    #[test]
    fn a_scan_misses_nobody_who_is_there_all_the_time() {
        let mut rng = SplitMix64::new(7);
        for round in 0..60 {
            let len = 100 + rng.gen_below(4_000) as u32;
            // They have places anywhere. Those with an even number stay.
            let mut members = members(len);
            let mut others = len;
            let mut seen = BTreeSet::new();
            go_through(ScanCursor::START, |cursor| {
                let (next, more) = step(&members, cursor, 10);
                seen.extend(more);
                match round % 3 {
                    // Many come, so that the table splits, or go, so that it merges.
                    0 => {
                        for _ in 0..rng.gen_below(200) {
                            others += 1;
                            add(&mut members, member(others));
                        }
                    }
                    1 => {
                        for _ in 0..rng.gen_below(200) {
                            let place = rng.gen_below(members.len() as u64) as u32;
                            if members.get(place).1 % 2 == 1 {
                                remove(&mut members, place);
                            }
                        }
                    }
                    // Another collection comes in place of this one.
                    _ => {
                        let mut all: Vec<Member> = members.iter().cloned().collect();
                        all.reverse();
                        members = Members::new();
                        for member in all {
                            add(&mut members, member);
                        }
                    }
                }
                next
            });
            assert!((0..len).step_by(2).all(|number| seen.contains(&number)));
        }
    }

    #[test]
    fn a_scan_begins_once_more_after_a_restart() {
        let len = 1_000;
        let [before, after] = [1, 2].map(|seed| {
            seed_hashes(seed);
            members(len)
        });
        let (cursor, _) = step(&before, ScanCursor::START, 10);
        // The hashes are others there, but that does not mean one large step.
        let (first, mut seen) = step(&after, cursor, 10);
        assert!(!first.is_start() && seen.len() < 100);
        go_through(first, |cursor| {
            let (next, more) = step(&after, cursor, 10);
            assert!(more.len() < 100);
            seen.extend(more);
            next
        });
        seen.sort_unstable();
        assert!(seen.into_iter().eq(0..len));
        // The second time it does, or two replicas could go on like this for ever.
        let (cursor, seen) = step(&before, first, 10);
        assert!(cursor.is_start() && seen.into_iter().eq(0..len));
    }

    #[test]
    fn any_number_is_a_cursor() {
        let members = members(1_000);
        let mark = step(&members, ScanCursor::START, 0).0.0 % (1 << MARK_BITS);
        let mut numbers = Vec::new();
        for shift in 0..64 {
            numbers.extend([1 << shift, u64::MAX >> shift, u64::MAX << shift]);
        }
        for number in numbers {
            // Also with the right mark: then any place has to do.
            for number in [number, number >> MARK_BITS << MARK_BITS | mark] {
                let mut cursor = ScanCursor(number);
                for left in (0..200).rev() {
                    cursor = step(&members, cursor, 0).0;
                    if cursor.is_start() {
                        break;
                    }
                    assert!(left > 0, "it does not come to an end");
                }
            }
        }
    }
}

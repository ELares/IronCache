// SPDX-License-Identifier: MIT OR Apache-2.0
//! [`Parts`]: a list that grows and shrinks without a pause, however long it is.
//!
//! When a `Vec` is full, all of its elements move to a larger array. With the segments of a table that
//! has a million records, that took five milliseconds on Linux, and nobody else had a turn meanwhile. Here
//! only the first elements are in such an array. The others are in parts of a fixed size, so they stay
//! where they are.

use core::ops::{Index, IndexMut};
use core::{iter, mem};

/// So many elements are in one array, which grows and shrinks with the list. It has to be so small that
/// nobody notices when it moves: with the keys of a server, it takes 320 KB at most.
///
/// For tests: the array with 16 elements has to grow by less than an eighth.
const FIRST: usize = if cfg!(test) { 17 } else { 512 };

/// Each part with others has room for so many. So they do not leave more room unused than the array does
/// after it has grown.
const PART: usize = FIRST / 8;

/// A list with its first elements in one array, and the others in parts of their own.
#[derive(Debug)]
pub(crate) struct Parts<T> {
    first: Vec<T>,
    /// There are none until [`Self::first`] is full, and all of them but the last one are full, too. They
    /// are in a box because a shard has hundreds of tables, and hardly one of them needs this.
    #[allow(clippy::box_collection)]
    others: Option<Box<Vec<Vec<T>>>>,
}

/// What a table has allocated ([`DashIndex::allocations`](crate::index::DashIndex::allocations)). Whoever
/// wants to know whether an edit has changed that gets the answer with a few instructions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Allocations {
    /// How many entries the directory has.
    pub(crate) directory: usize,
    /// For how many segments there is room in the array with the first ones, and how many parts there
    /// are with others.
    pub(crate) first: usize,
    pub(crate) others: usize,
}

impl<T> Parts<T> {
    pub(crate) const fn new() -> Self {
        Parts {
            first: Vec::new(),
            others: None,
        }
    }

    pub(crate) fn len(&self) -> usize {
        let others = match self.others.as_deref().map(Vec::as_slice) {
            Some([full @ .., last]) => full.len() * PART + last.len(),
            _ => 0,
        };
        self.first.len() + others
    }

    #[inline]
    pub(crate) fn get(&self, number: usize) -> Option<&T> {
        if let Some(element) = self.first.get(number) {
            return Some(element);
        }
        let number = number.checked_sub(FIRST)?;
        let part = self.others.as_deref()?.get(number / PART)?;
        part.get(number % PART)
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, number: usize) -> Option<&mut T> {
        if number < self.first.len() {
            return self.first.get_mut(number);
        }
        let number = number.checked_sub(FIRST)?;
        let part = self.others.as_deref_mut()?.get_mut(number / PART)?;
        part.get_mut(number % PART)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        let mut others = self.others.as_deref().into_iter().flatten();
        let mut part = self.first.iter();
        // With `chain`, there would be two places that do something with an element, and then the compiler
        // does not inline what they do.
        iter::from_fn(move || {
            loop {
                if let Some(element) = part.next() {
                    return Some(element);
                }
                part = others.next()?.iter();
            }
        })
    }

    /// All elements, in the arrays that they are in: first the one that grows, and then the parts.
    pub(crate) fn into_arrays(self) -> impl Iterator<Item = Vec<T>> {
        let others = self.others.map_or_else(Vec::new, |others| *others);
        iter::once(self.first).chain(others)
    }

    /// Make room for so many elements in a list without any.
    pub(crate) fn reserve(&mut self, count: usize) {
        self.first.reserve_exact(count.min(FIRST));
    }

    pub(crate) fn push(&mut self, element: T) {
        let len = self.first.len();
        if len < FIRST {
            if len == self.first.capacity() {
                // A `Vec` would double. But half of that would be empty segments, and this table is
                // there to have no such gaps. With room for just one more, all segments would move
                // each time.
                let more = (len / 8).clamp(1, FIRST - len);
                self.first.reserve_exact(more);
            }
            self.first.push(element);
            return;
        }
        let others = self.others.get_or_insert_default();
        match others.last_mut() {
            Some(last) if last.len() < PART => last.push(element),
            _ => {
                let mut part = Vec::with_capacity(PART);
                part.push(element);
                others.reserve_exact(1);
                others.push(part);
            }
        }
    }

    /// Take out the one with this number. Then the last one has its place.
    pub(crate) fn swap_remove(&mut self, number: usize) -> T {
        assert!(number < self.len(), "there is no number {number}");
        let last = self.pop().expect("it is not empty");
        match self.get_mut(number) {
            Some(element) => mem::replace(element, last),
            None => last,
        }
    }

    fn pop(&mut self) -> Option<T> {
        if let Some(others) = &mut self.others {
            let element = others.last_mut().and_then(Vec::pop);
            if others.last().is_some_and(Vec::is_empty) {
                others.pop();
                others.shrink_to_fit();
            }
            if others.is_empty() {
                self.others = None;
            }
            return element;
        }
        let element = self.first.pop();
        // Growth leaves up to an eighth of the array unused. Do not shrink before it is twice that.
        let len = self.first.len();
        if self.first.capacity() > len + len / 4 + 1 {
            self.first.shrink_to(len + len / 8);
        }
        element
    }

    /// What this list has allocated, next to a directory with so many entries.
    #[inline]
    pub(crate) fn allocations(&self, directory: usize) -> Allocations {
        Allocations {
            directory,
            first: self.first.capacity(),
            others: self.others.as_deref().map_or(0, Vec::len),
        }
    }

    /// What these cost without the directory, if an allocation of `n` bytes costs `cost(n)`.
    pub(crate) fn cost(allocations: Allocations, cost: impl Fn(usize) -> usize) -> usize {
        let Allocations { first, others, .. } = allocations;
        let first = cost(first * size_of::<T>());
        if others == 0 {
            return first;
        }
        // The list of them has no room for more.
        let list = cost(others * size_of::<Vec<T>>()) + cost(size_of::<Vec<Vec<T>>>());
        first + others * cost(PART * size_of::<T>()) + list
    }
}

impl<T> Index<usize> for Parts<T> {
    type Output = T;

    #[inline]
    fn index(&self, number: usize) -> &T {
        self.get(number).expect("there is one with this number")
    }
}

impl<T> IndexMut<usize> for Parts<T> {
    #[inline]
    fn index_mut(&mut self, number: usize) -> &mut T {
        self.get_mut(number).expect("there is one with this number")
    }
}

impl<T: Clone> Clone for Parts<T> {
    fn clone(&self) -> Self {
        // A cloned `Vec` only has room for what is in it.
        let clone = |part: &Vec<T>| {
            let mut clone = Vec::with_capacity(PART);
            clone.extend(part.iter().cloned());
            clone
        };
        let clone_all = |others: &Vec<Vec<T>>| Box::new(others.iter().map(clone).collect());
        Parts {
            first: self.first.clone(),
            others: self.others.as_deref().map(clone_all),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FIRST, PART, Parts};
    use ironcache_env::{Rng, SplitMix64};
    use std::{mem, ptr};

    fn check(parts: &mut Parts<u64>, expected: &mut [u64]) {
        assert_eq!(parts.len(), expected.len());
        assert!(parts.iter().eq(expected.iter()));
        for number in 0..=expected.len() {
            assert_eq!(parts.get(number), expected.get(number));
            assert_eq!(parts.get_mut(number), expected.get_mut(number));
        }
        assert_eq!(parts.get(usize::MAX), None);
        assert_eq!(parts.get_mut(usize::MAX), None);
        // All have the room they need, and not much more.
        let (len, room) = (parts.first.len(), parts.first.capacity());
        assert_eq!(len, expected.len().min(FIRST));
        assert!(room <= (len + len / 4 + 1).min(FIRST), "{room} for {len}");
        let Some(others) = &parts.others else {
            assert_eq!(len, expected.len());
            return;
        };
        assert_eq!(others.len(), (expected.len() - FIRST).div_ceil(PART));
        assert_eq!(others.capacity(), others.len());
        assert!(others.iter().all(|part| part.capacity() == PART));
        // Each allocation costs 1,000 more than its size.
        let of_others = others.len() * (PART * 8 + 1_000) + others.len() * 24 + 1_000 + 24 + 1_000;
        let cost = Parts::<u64>::cost(parts.allocations(5), |size| size + 1_000);
        assert_eq!(cost, room * 8 + 1_000 + of_others);
    }

    #[test]
    fn all_of_them_can_be_taken_out_in_the_arrays_they_are_in() {
        for count in [0, 1, FIRST, FIRST + 1, FIRST + 3 * PART] {
            let mut parts = Parts::new();
            (0..count as u64).for_each(|number| parts.push(number));
            let arrays: Vec<Vec<u64>> = parts.into_arrays().collect();
            assert!(arrays.iter().flatten().copied().eq(0..count as u64));
            assert_eq!(arrays[0].len(), count.min(FIRST));
            assert!(arrays[1..].iter().all(|part| part.len() <= PART));
        }
    }

    #[test]
    fn it_is_like_a_vec() {
        let mut rng = SplitMix64::new(1);
        let (mut parts, mut expected) = (Parts::new(), Vec::new());
        let mut next = 0;
        for most in [3, 0, 16, 17, 0, 80, 8, 33, 0] {
            let grows = expected.len() < most;
            while expected.len() != most {
                let len = expected.len();
                if len == 0 || rng.gen_below(4) < if grows { 3 } else { 1 } {
                    next += 1;
                    parts.push(next);
                    expected.push(next);
                } else {
                    let number = rng.gen_below(len as u64) as usize;
                    assert_eq!(parts.swap_remove(number), expected.swap_remove(number));
                }
                check(&mut parts, &mut expected);
                check(&mut parts.clone(), &mut expected);
            }
        }
    }

    #[test]
    #[should_panic(expected = "there is no number 3")]
    fn only_what_is_there_can_be_taken_out() {
        let mut parts = Parts::new();
        (0..3).for_each(|n| parts.push(n));
        parts.swap_remove(3);
    }

    /// Each time, all that is in it may have to move.
    #[test]
    fn the_first_array_seldom_gets_another_size() {
        let mut parts = Parts::new();
        let (mut changes, mut room) = (0usize, 0);
        let mut look = |parts: &Parts<usize>| {
            let before = mem::replace(&mut room, parts.first.capacity());
            changes += usize::from(before != room);
        };
        for n in 0..FIRST {
            // At each size, it goes back and forth.
            for _ in 0..5 {
                parts.push(n);
                look(&parts);
                parts.swap_remove(0);
                look(&parts);
            }
            parts.push(n);
        }
        while parts.len() > 0 {
            parts.swap_remove(0);
            look(&parts);
        }
        assert!(changes < 3 * FIRST, "{changes} times");
    }

    #[test]
    fn what_is_not_among_the_first_never_moves() {
        let mut parts = Parts::new();
        for n in 0..=FIRST {
            parts.push(n);
        }
        let place = ptr::from_ref(&parts[FIRST]);
        for n in 0..100 * FIRST {
            parts.push(n);
            assert_eq!(ptr::from_ref(&parts[FIRST]), place);
        }
        while parts.len() > FIRST + 1 {
            parts.swap_remove(FIRST + 1);
            assert_eq!(ptr::from_ref(&parts[FIRST]), place);
        }
    }

    #[test]
    fn room_for_many_is_made_at_once() {
        for count in [1, FIRST, 3 * FIRST] {
            let mut parts = Parts::new();
            parts.reserve(count);
            let room = parts.first.capacity();
            for n in 0..count {
                parts.push(n);
            }
            assert_eq!((room, parts.first.capacity()), (count.min(FIRST), room));
        }
    }
}

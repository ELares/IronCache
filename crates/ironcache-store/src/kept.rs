// SPDX-License-Identifier: MIT OR Apache-2.0
//! What is left of a list.
//!
//! The elements of a list have no names, and a place in it is another one as soon as something comes or
//! goes in front of it. So nobody can say which elements of a large one have changed, as with a hash
//! ([`crate::touched`]). But mostly that happens at the ends: a queue gets longer at one of them and
//! shorter at the other. So whoever has a copy of the list only has to know how much of it is still there,
//! and what has gone and come in front of that and behind it.

use std::ops::Range;

/// The end of a list where its first element is.
pub(crate) const FRONT: usize = 0;
/// The other one.
pub(crate) const BACK: usize = 1;

/// Some elements of a list that are next to each other are still there, although something has happened to
/// the list. Whatever else is in it is new.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Kept {
    /// How many they are. If it is none, the other numbers say nothing.
    pub count: usize,
    /// So many have gone in front of them, and behind them.
    pub gone: [usize; 2],
    /// So many are new in front of them, and behind them.
    pub new: [usize; 2],
}

impl Kept {
    /// Nothing has happened to a list with `len` elements.
    pub(crate) fn all(len: usize) -> Self {
        Kept {
            count: len,
            ..Kept::default()
        }
    }

    /// How many elements the list had before.
    #[must_use]
    pub fn before(&self) -> usize {
        self.count + self.gone[FRONT] + self.gone[BACK]
    }

    /// How many it has now.
    #[must_use]
    pub fn after(&self) -> usize {
        self.count + self.new[FRONT] + self.new[BACK]
    }

    /// So many elements have come to this end.
    pub(crate) fn add(&mut self, end: usize, count: usize) {
        self.new[end] += count;
    }

    /// So many elements have gone from this end.
    pub(crate) fn take(&mut self, end: usize, count: usize) {
        // Those that are new are the outer ones.
        let new = count.min(self.new[end]);
        let others = count - new;
        self.new[end] -= new;
        self.gone[end] += others;
        self.count = self.count.saturating_sub(others);
    }

    /// The elements at these `places` have made way for `new` other ones, in a list that had `len` of them. What was in
    /// front of them can be kept, or what was behind them, but not both.
    pub(crate) fn replace(&mut self, places: Range<usize>, len: usize, new: usize) {
        let (front, back) = (places.start, len - places.end);
        let [mut in_front, mut behind] = [*self; 2];
        in_front.take(BACK, len - front);
        in_front.add(BACK, new + back);
        behind.take(FRONT, len - back);
        behind.add(FRONT, front + new);
        *self = if in_front.count > behind.count {
            in_front
        } else {
            behind
        };
    }

    /// What is left if the `later` things happen to the list as well. (If nothing was left of what the list was then, all
    /// of it has gone from one end or the other, so nothing is left here either.)
    pub(crate) fn then(mut self, later: Kept) -> Kept {
        for end in [FRONT, BACK] {
            self.take(end, later.gone[end]);
            self.add(end, later.new[end]);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// A list, what it was some time ago, and what is kept of that.
    struct List {
        was: Vec<u32>,
        is: VecDeque<u32>,
        kept: Kept,
        /// The next element. Each of them is another one.
        next: u32,
    }

    impl List {
        fn of(len: u32) -> Self {
            List {
                was: (0..len).collect(),
                is: (0..len).collect(),
                kept: Kept::all(len as usize),
                next: len,
            }
        }

        fn new_one(&mut self) -> u32 {
            self.next += 1;
            self.next
        }

        fn push(&mut self, end: usize) {
            let element = self.new_one();
            self.kept.add(end, 1);
            match end {
                FRONT => self.is.push_front(element),
                _ => self.is.push_back(element),
            }
        }

        fn take(&mut self, end: usize, count: usize) {
            self.kept.take(end, count);
            for _ in 0..count {
                match end {
                    FRONT => self.is.pop_front().unwrap(),
                    _ => self.is.pop_back().unwrap(),
                };
            }
        }

        fn replace(&mut self, places: Range<usize>, new: usize) {
            self.kept.replace(places.clone(), self.is.len(), new);
            self.is.drain(places.clone());
            for _ in 0..new {
                let element = self.new_one();
                self.is.insert(places.start, element);
            }
        }

        /// Whether what it says is true. Returns how many are kept.
        fn check(&self) -> usize {
            let Kept { count, gone, new } = self.kept;
            if count > 0 {
                assert_eq!(self.kept.before(), self.was.len());
                assert_eq!(self.kept.after(), self.is.len());
                let was = &self.was[gone[FRONT]..][..count];
                assert!(self.is.range(new[FRONT]..new[FRONT] + count).eq(was));
            }
            count
        }

        /// The list as it is now, as if nothing had happened to it.
        fn begin(&mut self) -> Kept {
            self.was = self.is.iter().copied().collect();
            std::mem::replace(&mut self.kept, Kept::all(self.is.len()))
        }
    }

    #[test]
    fn as_much_as_possible_is_kept() {
        let mut list = List::of(100);
        assert_eq!(list.check(), 100);
        // A queue: whatever comes does not matter.
        for _ in 0..30 {
            list.push(BACK);
        }
        list.take(FRONT, 40);
        assert_eq!(list.check(), 60);
        // What is new goes first.
        list.take(BACK, 30);
        assert_eq!(list.check(), 60);
        list.take(BACK, 1);
        assert_eq!(list.check(), 59);
        list.push(FRONT);
        list.take(FRONT, 1);
        assert_eq!(list.check(), 59);
        assert_eq!(list.kept.gone, [40, 1]);
        assert_eq!(list.kept.new, [0, 0]);

        // One of them is another one now, or there is one more, or one less.
        for (places, new, kept) in [
            (3..4, 1, 55),
            (55..55, 1, 51),
            (50..51, 0, 46),
            (0..1, 0, 46),
        ] {
            list.replace(places.clone(), new);
            assert_eq!(list.check(), kept, "{places:?}");
        }

        // The other side has more, but those are all new.
        let mut list = List::of(10);
        for _ in 0..90 {
            list.push(BACK);
        }
        list.replace(15..16, 1);
        assert_eq!(list.check(), 10);
        assert_eq!(list.kept.new, [0, 90]);

        // Nothing is left, and it stays like that.
        list.take(FRONT, 10);
        list.push(FRONT);
        list.push(BACK);
        list.take(BACK, 30);
        list.replace(0..0, 5);
        assert_eq!(list.check(), 0);
        let mut list = List::of(3);
        list.replace(0..3, 3);
        assert_eq!(list.check(), 0);
    }

    #[test]
    fn it_does_not_matter_how_often_somebody_asks() {
        let mut state = 1_u32;
        let mut below = |end: usize| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 8) as usize % end
        };
        let mut left = [0; 2];
        for _ in 0..3_000 {
            let mut list = List::of(1 + below(60) as u32);
            // All the time, and only since the last time.
            let (mut all, was) = (Kept::all(list.is.len()), list.was.clone());
            for _ in 0..below(8) {
                for _ in 0..below(8) {
                    let len = list.is.len();
                    match below(6) {
                        end @ (FRONT | BACK) => list.push(end),
                        2 => list.take(FRONT, below(len.min(4) + 1)),
                        3 => list.take(BACK, below(len.min(4) + 1)),
                        _ => {
                            let first = below(len + 1);
                            let count = below((len - first).min(4) + 1);
                            list.replace(first..first + count, below(3));
                        }
                    }
                    list.check();
                }
                all = all.then(list.begin());
                let whole = List {
                    was: was.clone(),
                    is: list.is.clone(),
                    kept: all,
                    next: 0,
                };
                left[usize::from(whole.check() > 0)] += 1;
            }
        }
        assert!(left.iter().all(|&count| count > 1_000), "{left:?}");
    }
}

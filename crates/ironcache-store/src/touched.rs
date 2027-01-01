// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which elements of a collection a command changes.
//!
//! A command edits a collection where it is, and only says that it has done so. Whoever keeps a copy of
//! a large one would have to get all of it for one field that is new ([`crate::follow`]). So the command
//! gets the collection as an [`Observed`] one, which writes down the names of the elements that it
//! touches, or what is left of a list. No command has to know about that, and none can forget it.

use crate::fields::HashVal;
use crate::kept::{BACK, FRONT, Kept};
use crate::kvobj::ListVal;
use crate::set::SetVal;
use crate::zset::ZSetVal;
use ironcache_storage::{
    EncodingThresholds, HashValue, IncrOutcome, LexBound, ListValue, ScanCursor, ScoreBound,
    SetValue, UnixMillis, ZAddFlags, ZAddOutcome, ZSetValue,
};
use std::borrow::Cow;
use std::iter::from_fn;
use std::ops::{ControlFlow, Range};

/// If the names have taken more room than this, it is given back.
const ROOM: usize = 64 * 1024;

/// If more than one in so many elements of a collection have changed, it is better to pass on all of it.
const ONE_IN: usize = 4;

/// How many elements of a collection with `len` of them may have changed, so that it is worth it to know
/// which ones they are. One always is.
pub(crate) fn most_elements(len: usize) -> usize {
    (len / ONE_IN).max(1)
}

/// The names of the elements that a command has touched, or what it has left of a list.
#[derive(Debug, Default)]
pub(crate) struct Touched {
    pub(crate) kept: Kept,
    /// One after the other, each behind its length. One of them can be there twice.
    names: Vec<u8>,
    count: usize,
    /// Where the last one begins.
    last: usize,
    /// There may be so many of them, and they may take so many bytes.
    most: (usize, usize),
    /// There were more than that.
    is_too_much: bool,
}

impl Touched {
    /// Begin anew, for a collection with `len` elements. All names may take `most` bytes.
    pub(crate) fn begin(&mut self, len: usize, most: usize) {
        self.clear();
        self.kept = Kept::all(len);
        self.most = (most_elements(len), most);
    }

    /// Forget all of them, and that there were too many.
    pub(crate) fn clear(&mut self) {
        self.names.clear();
        self.names.shrink_to(ROOM);
        self.count = 0;
        self.is_too_much = false;
    }

    /// All of them, or `None` if there were too many.
    pub(crate) fn names(&self) -> Option<impl Iterator<Item = &[u8]>> {
        let mut rest = self.names.as_slice();
        let names = from_fn(move || {
            let (len, after) = rest.split_first_chunk::<4>()?;
            let (name, after) = after.split_at_checked(u32::from_le_bytes(*len) as usize)?;
            rest = after;
            Some(name)
        });
        (!self.is_too_much).then_some(names)
    }

    fn add(&mut self, name: &[u8]) {
        // A command may do several things to a field, such as giving it a value and taking its deadline.
        if self.is_too_much || (self.count > 0 && self.names[self.last..] == *name) {
            return;
        }
        let (most, most_bytes) = self.most;
        self.count += 1;
        self.is_too_much = self.count > most || self.names.len() + name.len() > most_bytes;
        if !self.is_too_much {
            let length = (name.len() as u32).to_le_bytes();
            self.names.extend_from_slice(&length);
            self.last = self.names.len();
            self.names.extend_from_slice(name);
        }
    }

    /// Whether so many more are too many. Then nobody has to find out which ones they are.
    fn is_full_with(&mut self, count: usize) -> bool {
        self.is_too_much |= self.count + count > self.most.0;
        self.is_too_much
    }
}

/// A collection that a command may change, and what it has touched of it so far.
pub(crate) struct Observed<'a, C> {
    pub(crate) value: &'a mut C,
    pub(crate) touched: &'a mut Touched,
}

impl<C> Observed<'_, C> {
    /// These have just gone, or are about to. Returns the same.
    fn touch_all<T>(&mut self, elements: Vec<T>, name: impl Fn(&T) -> &[u8]) -> Vec<T> {
        if !self.touched.is_full_with(elements.len()) {
            for element in &elements {
                self.touched.add(name(element));
            }
        }
        elements
    }
}

/// What changes nothing is up to the collection itself.
macro_rules! passes_on {
    ($(fn $name:ident(&self $(, $argument:ident: $kind:ty)*) $(-> $answer:ty)?;)*) => {
        $(
            #[inline]
            fn $name(&self $(, $argument: $kind)*) $(-> $answer)? {
                self.value.$name($($argument),*)
            }
        )*
    };
}

impl ListValue for Observed<'_, ListVal> {
    fn push_front(&mut self, elem: &[u8], thresholds: &EncodingThresholds) {
        self.touched.kept.add(FRONT, 1);
        self.value.push_front(elem, thresholds);
    }

    fn push_back(&mut self, elem: &[u8], thresholds: &EncodingThresholds) {
        self.touched.kept.add(BACK, 1);
        self.value.push_back(elem, thresholds);
    }

    fn pop_front(&mut self, thresholds: &EncodingThresholds) -> Option<Vec<u8>> {
        self.touched.kept.take(FRONT, 1);
        self.value.pop_front(thresholds)
    }

    fn pop_back(&mut self, thresholds: &EncodingThresholds) -> Option<Vec<u8>> {
        self.touched.kept.take(BACK, 1);
        self.value.pop_back(thresholds)
    }

    fn set(&mut self, index: i64, elem: &[u8], thresholds: &EncodingThresholds) -> bool {
        if let Some(place) = self.value.resolve_index(index) {
            self.replaced(place..place + 1, 1);
        }
        self.value.set(index, elem, thresholds)
    }

    fn insert_before(
        &mut self,
        pivot: &[u8],
        elem: &[u8],
        thresholds: &EncodingThresholds,
    ) -> Option<usize> {
        let place = self.value.place_of(pivot)?;
        self.replaced(place..place, 1);
        Some(self.value.insert_at(place, elem, thresholds))
    }

    fn insert_after(
        &mut self,
        pivot: &[u8],
        elem: &[u8],
        thresholds: &EncodingThresholds,
    ) -> Option<usize> {
        let place = self.value.place_of(pivot)? + 1;
        self.replaced(place..place, 1);
        Some(self.value.insert_at(place, elem, thresholds))
    }

    fn remove_matching(
        &mut self,
        count: i64,
        elem: &[u8],
        thresholds: &EncodingThresholds,
    ) -> usize {
        let len = self.value.len();
        let (removed, places) = self.value.remove_equal(count, elem, thresholds);
        let others = places.len() - removed;
        self.touched.kept.replace(places, len, others);
        removed
    }

    fn trim(&mut self, start: i64, stop: i64, thresholds: &EncodingThresholds) {
        let places = self.value.resolve_range(start, stop);
        let behind = self.value.len() - places.end;
        self.touched.kept.take(BACK, behind);
        self.touched.kept.take(FRONT, places.start);
        self.value.trim(start, stop, thresholds);
    }

    passes_on! {
        fn len(&self) -> usize;
        fn is_empty(&self) -> bool;
        fn get(&self, index: i64) -> Option<Vec<u8>>;
        fn range(&self, start: i64, stop: i64) -> Vec<Vec<u8>>;
        fn pos(&self, elem: &[u8], rank: i64, count: Option<usize>, maxlen: usize) -> Vec<usize>;
    }
}

impl Observed<'_, ListVal> {
    /// The elements at these `places` are about to make way for `new` other ones.
    fn replaced(&mut self, places: Range<usize>, new: usize) {
        self.touched.kept.replace(places, self.value.len(), new);
    }
}

impl HashValue for Observed<'_, HashVal> {
    fn set(&mut self, field: &[u8], value: &[u8], thresholds: &EncodingThresholds) -> bool {
        self.touched.add(field);
        self.value.set(field, value, thresholds)
    }

    fn set_nx(&mut self, field: &[u8], value: &[u8], thresholds: &EncodingThresholds) -> bool {
        let is_new = self.value.set_nx(field, value, thresholds);
        if is_new {
            self.touched.add(field);
        }
        is_new
    }

    fn del(&mut self, field: &[u8]) -> bool {
        let was_there = self.value.del(field);
        if was_there {
            self.touched.add(field);
        }
        was_there
    }

    fn set_field_ttl(&mut self, field: &[u8], deadline: UnixMillis) {
        self.touched.add(field);
        self.value.set_field_ttl(field, deadline);
    }

    fn persist_field(&mut self, field: &[u8]) -> bool {
        let had_one = self.value.persist_field(field);
        if had_one {
            self.touched.add(field);
        }
        had_one
    }

    fn reap_expired_fields(&mut self, now: UnixMillis, most: usize) -> usize {
        // That is no news for anybody ([`ironcache_storage::RmwAction::Tidied`]).
        self.value.reap_expired_fields(now, most)
    }

    passes_on! {
        fn get(&self, field: &[u8]) -> Option<&[u8]>;
        fn contains(&self, field: &[u8]) -> bool;
        fn len(&self) -> usize;
        fn is_empty(&self) -> bool;
        fn strlen(&self, field: &[u8]) -> usize;
        fn fields(&self) -> Vec<Vec<u8>>;
        fn values(&self) -> Vec<Vec<u8>>;
        fn pairs(&self) -> Vec<(Vec<u8>, Vec<u8>)>;
        fn field_at(&self, place: usize) -> Option<(&[u8], &[u8])>;
        fn scan(
            &self,
            cursor: ScanCursor,
            count: usize,
            visit: &mut dyn FnMut(&[u8], &[u8])
        ) -> ScanCursor;
        fn field_ttl(&self, field: &[u8]) -> Option<UnixMillis>;
        fn may_have_expired(&self, now: UnixMillis) -> bool;
        fn count_expired(&self, now: UnixMillis) -> usize;
        fn has_field_ttls(&self) -> bool;
    }
}

impl SetValue for Observed<'_, SetVal> {
    fn add(&mut self, member: &[u8], thresholds: &EncodingThresholds) -> bool {
        let is_new = self.value.add(member, thresholds);
        if is_new {
            self.touched.add(member);
        }
        is_new
    }

    fn remove(&mut self, member: &[u8]) -> bool {
        let was_there = self.value.remove(member);
        if was_there {
            self.touched.add(member);
        }
        was_there
    }

    fn remove_at(&mut self, places: Vec<usize>) {
        if !self.touched.is_full_with(places.len()) {
            for member in places
                .iter()
                .filter_map(|&place| self.value.member_at(place))
            {
                self.touched.add(&member);
            }
        }
        self.value.remove_at(places);
    }

    passes_on! {
        fn contains(&self, member: &[u8]) -> bool;
        fn len(&self) -> usize;
        fn is_empty(&self) -> bool;
        fn each(&self, visit: &mut dyn FnMut(&[u8]) -> ControlFlow<()>) -> ControlFlow<()>;
        fn members(&self) -> Vec<Vec<u8>>;
        fn member_at(&self, place: usize) -> Option<Cow<'_, [u8]>>;
        fn scan(&self, cursor: ScanCursor, count: usize, visit: &mut dyn FnMut(&[u8])) -> ScanCursor;
    }
}

impl ZSetValue for Observed<'_, ZSetVal> {
    fn add(
        &mut self,
        member: &[u8],
        score: f64,
        flags: ZAddFlags,
        thresholds: &EncodingThresholds,
    ) -> ZAddOutcome {
        let outcome = self.value.add(member, score, flags, thresholds);
        if outcome.changed {
            self.touched.add(member);
        }
        outcome
    }

    fn incr(
        &mut self,
        member: &[u8],
        delta: f64,
        flags: ZAddFlags,
        thresholds: &EncodingThresholds,
    ) -> IncrOutcome {
        let outcome = self.value.incr(member, delta, flags, thresholds);
        if matches!(outcome, IncrOutcome::Updated(_)) {
            self.touched.add(member);
        }
        outcome
    }

    fn remove(&mut self, member: &[u8]) -> bool {
        let was_there = self.value.remove(member);
        if was_there {
            self.touched.add(member);
        }
        was_there
    }

    fn pop_min(&mut self, count: usize) -> Vec<(Vec<u8>, f64)> {
        let popped = self.value.pop_min(count);
        self.touch_all(popped, |(member, _)| member)
    }

    fn pop_max(&mut self, count: usize) -> Vec<(Vec<u8>, f64)> {
        let popped = self.value.pop_max(count);
        self.touch_all(popped, |(member, _)| member)
    }

    fn remove_range_by_rank(&mut self, start: i64, stop: i64) -> usize {
        let count = self.value.count_by_rank(start, stop);
        if !self.touched.is_full_with(count) {
            let members = self.value.range_by_rank(start, stop, false);
            self.touch_all(members, |(member, _)| member);
        }
        self.value.remove_range_by_rank(start, stop)
    }

    fn remove_range_by_score(&mut self, min: ScoreBound, max: ScoreBound) -> usize {
        let count = self.value.count_by_score(min, max);
        if !self.touched.is_full_with(count) {
            let members = self.value.range_by_score(min, max, false, None);
            self.touch_all(members, |(member, _)| member);
        }
        self.value.remove_range_by_score(min, max)
    }

    fn remove_range_by_lex(&mut self, min: &LexBound, max: &LexBound) -> usize {
        let count = self.value.count_by_lex(min, max);
        if !self.touched.is_full_with(count) {
            let members = self.value.range_by_lex(min, max, false, None);
            self.touch_all(members, |member| member);
        }
        self.value.remove_range_by_lex(min, max)
    }

    passes_on! {
        fn score(&self, member: &[u8]) -> Option<f64>;
        fn len(&self) -> usize;
        fn is_empty(&self) -> bool;
        fn rank(&self, member: &[u8], rev: bool) -> Option<usize>;
        fn range_by_rank(&self, start: i64, stop: i64, rev: bool) -> Vec<(Vec<u8>, f64)>;
        fn range_by_score(
            &self,
            min: ScoreBound,
            max: ScoreBound,
            rev: bool,
            limit: Option<(i64, i64)>
        ) -> Vec<(Vec<u8>, f64)>;
        fn range_by_lex(
            &self,
            min: &LexBound,
            max: &LexBound,
            rev: bool,
            limit: Option<(i64, i64)>
        ) -> Vec<Vec<u8>>;
        fn count_by_score(&self, min: ScoreBound, max: ScoreBound) -> usize;
        fn count_by_lex(&self, min: &LexBound, max: &LexBound) -> usize;
        fn members_with_scores(&self) -> Vec<(Vec<u8>, f64)>;
        fn member_at(&self, place: usize) -> Option<(&[u8], f64)>;
        fn scan(
            &self,
            cursor: ScanCursor,
            count: usize,
            visit: &mut dyn FnMut(&[u8], f64)
        ) -> ScanCursor;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What it knows when a command has touched these, in a collection with `len` elements.
    fn known<'a>(len: usize, most: usize, names: &[&'a str]) -> Option<Vec<&'a str>> {
        let mut touched = Touched::default();
        // It does not matter what was before.
        touched.begin(4, 0);
        for name in ["before", "that"] {
            touched.add(name.as_bytes());
        }
        assert!(touched.names().is_none());
        touched.begin(len, most);
        for name in names {
            touched.add(name.as_bytes());
        }
        let known: Vec<Vec<u8>> = touched.names()?.map(<[u8]>::to_vec).collect();
        let mut names = names.to_vec();
        names.dedup();
        assert_eq!(known.len(), names.len());
        assert!(names.iter().zip(&known).all(|(a, b)| a.as_bytes() == b));
        Some(names)
    }

    #[test]
    fn it_knows_a_quarter_of_the_elements_and_always_one() {
        let (a, b) = (Some(vec!["a"]), Some(vec!["a", "b"]));
        for len in [1, 2, 7] {
            assert_eq!(known(len, 100, &["a"]), a);
            assert_eq!(known(len, 100, &["a", "b"]), None);
        }
        assert_eq!(known(8, 100, &["a", "b"]), b);
        assert_eq!(known(8, 100, &["a", "b", "c"]), None);
        // A command that does two things to one field has not touched two.
        assert_eq!(known(8, 100, &["a", "a", "b", "b"]), b);
        assert_eq!(known(4, 100, &["", ""]), Some(vec![""]));
    }

    /// What is left of a list of numbers after this. That has to be true.
    fn left(
        numbers: &[u32],
        edit: impl FnOnce(&mut dyn ListValue, &EncodingThresholds),
    ) -> (usize, [usize; 2], [usize; 2]) {
        let limits = &EncodingThresholds::defaults();
        let (mut list, mut touched) = (ListVal::new(), Touched::default());
        for number in numbers {
            list.push_back(number.to_string().as_bytes(), limits);
        }
        let was = list.range(0, -1);
        touched.begin(was.len(), 0);
        let mut observed = Observed {
            value: &mut list,
            touched: &mut touched,
        };
        edit(&mut observed, limits);
        let Kept { count, gone, new } = touched.kept;
        if count > 0 {
            assert_eq!(touched.kept.before(), was.len());
            assert_eq!(touched.kept.after(), list.len());
            assert!(
                list.elements(new[0]..new[0] + count)
                    .eq(&was[gone[0]..][..count])
            );
        }
        (count, gone, new)
    }

    #[test]
    fn what_is_left_of_a_list_is_in_front_of_an_edit_or_behind_it() {
        let all: Vec<u32> = (0..100).collect();
        let none = [0; 2];
        let nothing_new = left(&all, |list, limits| {
            assert!(!list.set(100, b"x", limits) && !list.set(-101, b"x", limits));
            assert!(list.insert_before(b"x", b"y", limits).is_none());
            assert!(list.insert_after(b"x", b"y", limits).is_none());
            assert_eq!(list.remove_matching(0, b"x", limits), 0);
            list.trim(0, -1, limits);
            assert_eq!((list.len(), list.is_empty()), (100, false));
            assert_eq!(list.get(-1).unwrap(), b"99");
            assert_eq!(list.range(0, 1), [b"0", b"1"]);
            assert_eq!(list.pos(b"7", 1, None, 0), [7]);
        });
        assert_eq!(nothing_new, (100, none, none));

        let ends = left(&all, |list, limits| {
            (0..3).for_each(|_| list.push_front(b"x", limits));
            (0..2).for_each(|_| list.push_back(b"x", limits));
            assert_eq!(list.pop_front(limits).unwrap(), b"x");
        });
        assert_eq!(ends, (100, none, [2, 2]));
        let ends = left(&all, |list, limits| {
            assert_eq!(list.pop_front(limits).unwrap(), b"0");
            assert_eq!(list.pop_back(limits).unwrap(), b"99");
            assert_eq!(list.pop_back(limits).unwrap(), b"98");
        });
        assert_eq!(ends, (97, [1, 2], none));
        let range = left(&all, |list, limits| list.trim(5, -11, limits));
        assert_eq!(range, (85, [5, 10], none));
        let (nothing, ..) = left(&all, |list, limits| list.trim(5, 4, limits));
        assert_eq!(nothing, 0);

        let set = |index| {
            left(&all, |list, limits| {
                assert!(list.set(index, b"x", limits));
            })
        };
        assert_eq!(set(3), (96, [4, 0], [4, 0]));
        assert_eq!(set(-2), (98, [0, 2], [0, 2]));
        let front = left(&all, |list, limits| {
            assert_eq!(list.insert_before(b"5", b"x", limits), Some(101));
        });
        assert_eq!(front, (95, [5, 0], [6, 0]));
        let back = left(&all, |list, limits| {
            assert_eq!(list.insert_after(b"97", b"x", limits), Some(101));
        });
        assert_eq!(back, (98, [0, 2], [0, 3]));
    }

    #[test]
    fn what_is_left_of_a_list_is_not_between_two_that_are_removed() {
        // The number 1 is at the places 2, 5 and 90.
        let mut numbers: Vec<u32> = (100..200).collect();
        for place in [2, 5, 90] {
            numbers[place] = 1;
        }
        let remove = |count| {
            left(&numbers, |list, limits| {
                let removed = list.remove_matching(count, b"1", limits);
                let all = if count == 0 {
                    3
                } else {
                    count.unsigned_abs() as usize
                };
                assert_eq!(removed, all.min(3));
            })
        };
        assert_eq!(remove(1), (97, [3, 0], [2, 0]));
        assert_eq!(remove(2), (94, [6, 0], [4, 0]));
        assert_eq!(remove(-1), (90, [0, 10], [0, 9]));
        assert_eq!(remove(-2), (9, [91, 0], [89, 0]));
        for all in [0, 3, 5, -3, -5] {
            assert_eq!(remove(all), (9, [91, 0], [88, 0]));
        }
    }

    #[test]
    fn it_does_not_write_down_any_number_of_bytes() {
        let long = ["x".repeat(600), "y".repeat(600)];
        let names = [&*long[0], &*long[1]];
        assert_eq!(known(1_000, 1_300, &names), Some(names.to_vec()));
        assert_eq!(known(1_000, 1_000, &names), None);
        assert_eq!(known(1_000, 500, &names[..1]), None);
    }
}

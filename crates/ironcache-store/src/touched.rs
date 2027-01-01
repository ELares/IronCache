// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which elements of a collection a command changes.
//!
//! A command edits a collection where it is, and only says that it has done so. Whoever keeps a copy of
//! a large one would have to get all of it for one field that is new ([`crate::follow`]). So the command
//! gets the collection as an [`Observed`] one, which writes down the names of the elements that it
//! touches. No command has to know about that, and none can forget it.

use crate::fields::HashVal;
use crate::set::SetVal;
use crate::zset::ZSetVal;
use ironcache_storage::{
    EncodingThresholds, HashValue, IncrOutcome, LexBound, ScanCursor, ScoreBound, SetValue,
    UnixMillis, ZAddFlags, ZAddOutcome, ZSetValue,
};
use std::borrow::Cow;
use std::iter::from_fn;
use std::ops::ControlFlow;

/// If the names have taken more room than this, it is given back.
const ROOM: usize = 64 * 1024;

/// If more than one in so many elements of a collection have changed, it is better to pass on all of it.
const ONE_IN: usize = 4;

/// How many elements of a collection with `len` of them may have changed, so that it is worth it to know
/// which ones they are. One always is.
pub(crate) fn most_elements(len: usize) -> usize {
    (len / ONE_IN).max(1)
}

/// The names of the elements that a command has touched.
#[derive(Debug, Default)]
pub(crate) struct Touched {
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

    fn reap_expired_fields(&mut self, now: UnixMillis) -> Vec<Vec<u8>> {
        let expired = self.value.reap_expired_fields(now);
        self.touch_all(expired, |field| field)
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

    #[test]
    fn it_does_not_write_down_any_number_of_bytes() {
        let long = ["x".repeat(600), "y".repeat(600)];
        let names = [&*long[0], &*long[1]];
        assert_eq!(known(1_000, 1_300, &names), Some(names.to_vec()));
        assert_eq!(known(1_000, 1_000, &names), None);
        assert_eq!(known(1_000, 500, &names[..1]), None);
    }
}

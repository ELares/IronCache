// SPDX-License-Identifier: MIT OR Apache-2.0
//! A sorted set.
//!
//! One with few members is a list of them in order: by score, and those with the same score by name.
//! Whoever looks for a name goes through it. One with many is a table that finds a member by its
//! name and a tree that has the order ([`Ranked`]).
//!
//! Every question about a range is one about ranks: how many members come before it, and how many
//! before its end. Then only the members in it are looked at.
//!
//! `OBJECT ENCODING` calls the two what Redis calls them, `listpack` and `skiplist` (#40). A set is a
//! `listpack` until it has more than `zset-max-listpack-entries` members or gets one whose name is
//! longer than `zset-max-listpack-value`, and it never gets back to it. That is what it says of
//! itself. With no more than a few members it is a list, whatever it has been before.
//!
//! A score is never NaN: no command takes one, and a sum that would be one is not stored
//! ([`IncrOutcome::Nan`]). 0 and -0 are the same score.

use crate::members::{FEW, array_bytes, give_back, make_room};
use crate::name::{self, Name, Sought};
use crate::ranked::Ranked;
use crate::waste::{Pieces, in_pieces};
use ironcache_storage::{
    Encoding, EncodingThresholds, IncrOutcome, LexBound, ScanCursor, ScoreBound, ZAddFlags,
    ZAddOutcome, ZSetValue, allocated_size,
};
use std::cmp::Ordering;
use std::iter;
use std::ops::Range;

/// Which of two scores comes first.
fn compare(one: f64, other: f64) -> Ordering {
    one.partial_cmp(&other).unwrap_or(Ordering::Equal)
}

#[derive(Debug, Clone)]
enum Form {
    /// In order.
    List(Vec<(Name, f64)>),
    /// In a box of its own, or the largest of the four kinds of collections would make the entries of
    /// all of them larger.
    Ranked(Box<Ranked>),
}

/// See the module documentation.
#[derive(Debug, Clone)]
pub struct ZSetVal {
    form: Form,
    /// Whether it has stopped being a `listpack`.
    is_large: bool,
    /// What those names cost together that have an allocation of their own.
    names: usize,
}

impl Default for ZSetVal {
    fn default() -> Self {
        ZSetVal::new()
    }
}

/// Whether GT and LT let a member that is there have another score.
fn may_change(old: f64, new: f64, flags: ZAddFlags) -> bool {
    if flags.gt {
        new > old
    } else if flags.lt {
        new < old
    } else {
        true
    }
}

/// What a LIMIT leaves of these ranks: without the first `offset` of them (a negative number leaves
/// nothing, as in Redis), and then `count` at the most (a negative number: all of them). With `rev`
/// the first ones are the highest.
fn limited(ranks: Range<usize>, rev: bool, limit: Option<(i64, i64)>) -> Range<usize> {
    let Some((offset, count)) = limit else {
        return ranks;
    };
    let most = |number| usize::try_from(number).unwrap_or(usize::MAX);
    let offset = most(offset).min(ranks.len());
    let count = most(count).min(ranks.len() - offset);
    if rev {
        let end = ranks.end - offset;
        end - count..end
    } else {
        let start = ranks.start + offset;
        start..start + count
    }
}

impl ZSetVal {
    /// A set without members.
    #[must_use]
    pub fn new() -> Self {
        ZSetVal {
            form: Form::List(Vec::new()),
            is_large: false,
            names: 0,
        }
    }

    /// Free all of it, piece by piece ([`crate::waste`]).
    pub(crate) fn into_pieces(self) -> Pieces {
        match self.form {
            Form::List(list) => Box::new(in_pieces(list, |(name, _)| name.cost())),
            Form::Ranked(ranked) => Box::new(ranked.into_pieces()),
        }
    }

    /// A set with these members. If one is there twice, it has the last score.
    pub(crate) fn from_pairs(pairs: &[(Vec<u8>, f64)], t: &EncodingThresholds) -> Self {
        let mut set = ZSetVal::new();
        for (member, score) in pairs {
            set.put(member, *score, t);
        }
        set
    }

    /// A set with these members, which are in order, and none of them there twice.
    pub(crate) fn in_order<'m>(
        members: impl Iterator<Item = (&'m [u8], f64)>,
        t: &EncodingThresholds,
    ) -> Self {
        let mut set = ZSetVal::new();
        for (member, score) in members {
            match &mut set.form {
                Form::List(list) => {
                    make_room(list);
                    list.push((Name::new(member), score));
                }
                Form::Ranked(ranked) => ranked.push(Name::new(member), score),
            }
            set.note_new(member, t);
        }
        set
    }

    /// What it costs besides the value itself. This takes the same time for a set of any size.
    pub(crate) fn bytes(&self) -> usize {
        self.names
            + match &self.form {
                Form::List(list) => array_bytes::<(Name, f64)>(list.capacity()),
                Form::Ranked(ranked) => allocated_size(size_of::<Ranked>()) + ranked.bytes(),
            }
    }

    /// The same, but with all names counted again.
    pub(crate) fn recounted_bytes(&self) -> usize {
        let names = match &self.form {
            Form::List(list) => list.iter().map(|(name, _)| name.cost()).sum(),
            Form::Ranked(ranked) => ranked.cost_of_names(),
        };
        self.bytes() - self.names + names
    }

    /// The encoding that `OBJECT ENCODING` shows.
    #[must_use]
    pub fn encoding(&self) -> Encoding {
        if self.is_large {
            Encoding::SkipList
        } else {
            Encoding::ListPack
        }
    }

    /// Be no `listpack` any more, whatever the members are. A set that is made again from its members
    /// has to be what it was.
    pub fn force_large_encoding(&mut self) {
        self.is_large = true;
        self.fit();
    }

    /// Take the other form if it is time for that.
    fn fit(&mut self) {
        match &mut self.form {
            Form::List(list) if self.is_large && list.len() > FEW => {
                let mut ranked = Ranked::new();
                for (name, score) in list.drain(..) {
                    ranked.push(name, score);
                }
                self.form = Form::Ranked(Box::new(ranked));
            }
            // It does not go back and forth with every member.
            Form::Ranked(ranked) if ranked.len() <= FEW / 2 => {
                let mut list = Vec::with_capacity(ranked.len());
                list.extend(iter::from_fn(|| ranked.remove_rank(0)));
                self.form = Form::List(list);
            }
            _ => {}
        }
    }

    /// The lowest score there is.
    pub(crate) fn lowest(&self) -> Option<f64> {
        match &self.form {
            Form::List(list) => Some(list.first()?.1),
            Form::Ranked(ranked) => Some(ranked.range(0..1).next()?.1),
        }
    }

    /// Call `f` with every member and its score, in order, until it fails. Nothing is copied.
    pub fn try_each<E>(&self, mut f: impl FnMut(&[u8], f64) -> Result<(), E>) -> Result<(), E> {
        match &self.form {
            Form::List(list) => list.iter().try_for_each(|(name, score)| f(name, *score)),
            Form::Ranked(ranked) => {
                let mut members = ranked.range(0..ranked.len());
                members.try_for_each(|(name, score)| f(name, score))
            }
        }
    }

    /// Give a member this score, and add it if it is not there yet. This says whether it is new.
    pub fn put(&mut self, member: &[u8], score: f64, t: &EncodingThresholds) -> bool {
        self.change(member, t, |_| Some(score))
    }

    /// Give a member the score that `change` makes of the one it has (`None`: it is not there yet). If
    /// that is `None`, nothing changes. This says whether the member is new.
    fn change(
        &mut self,
        member: &[u8],
        t: &EncodingThresholds,
        change: impl FnOnce(Option<f64>) -> Option<f64>,
    ) -> bool {
        let is_new = match &mut self.form {
            Form::List(list) => {
                let name = Sought::from(member);
                let known = list.iter().position(|(other, _)| *other == name);
                let Some(score) = change(known.map(|at| list[at].1)) else {
                    return false;
                };
                if let Some(at) = known {
                    list.remove(at);
                }
                let at = list.partition_point(|(other, others)| {
                    compare(*others, score)
                        .then_with(|| other.compare(&name))
                        .is_lt()
                });
                make_room(list);
                list.insert(at, (name.to_name(), score));
                known.is_none()
            }
            Form::Ranked(ranked) => ranked.change(member, change),
        };
        if is_new {
            self.note_new(member, t);
        }
        is_new
    }

    /// This member has just been added.
    fn note_new(&mut self, member: &[u8], t: &EncodingThresholds) {
        self.names += name::cost(member);
        self.is_large |=
            self.len() > t.zset_max_listpack_entries || member.len() > t.zset_max_listpack_value;
        self.fit();
    }

    /// How many members have a score below this one, or up to this one (`too`).
    fn count_scores(&self, score: f64, too: bool) -> usize {
        match &self.form {
            Form::List(list) => {
                list.partition_point(
                    |(_, other)| {
                        if too { *other <= score } else { *other < score }
                    },
                )
            }
            Form::Ranked(ranked) => ranked.count_scores(score, too),
        }
    }

    /// How many members have a name before this one, or up to this one (`too`), if all have the same
    /// score.
    fn count_names(&self, name: &[u8], too: bool) -> usize {
        let name = Sought::from(name);
        match &self.form {
            Form::List(list) => {
                list.partition_point(
                    |(other, _)| {
                        if too { *other <= name } else { *other < name }
                    },
                )
            }
            Form::Ranked(ranked) => ranked.count_names(&name, too),
        }
    }

    /// The ranks of the members with a score from `min` to `max`.
    fn ranks_by_score(&self, min: ScoreBound, max: ScoreBound) -> Range<usize> {
        let start = self.count_scores(min.score, !min.inclusive);
        let end = self.count_scores(max.score, max.inclusive);
        start..end.max(start)
    }

    /// The ranks of the members with a name from `min` to `max`. If they do not all have the same
    /// score, it is not said which ones these are, as in Redis.
    fn ranks_by_name(&self, min: &LexBound, max: &LexBound) -> Range<usize> {
        let before = |bound: &LexBound, is_end: bool| match bound {
            LexBound::NegInf => 0,
            LexBound::PosInf => self.len(),
            LexBound::Inclusive(name) => self.count_names(name, is_end),
            LexBound::Exclusive(name) => self.count_names(name, !is_end),
        };
        let start = before(min, false);
        start..before(max, true).max(start)
    }

    /// The ranks from `start` to `stop`, where -1 is the last one. With `rev` they count from the
    /// highest one down.
    fn ranks(&self, start: i64, stop: i64, rev: bool) -> Range<usize> {
        let len = self.len();
        let from_start = |rank: i64| {
            if rank < 0 { rank + len as i64 } else { rank }
        };
        let start = usize::try_from(from_start(start)).unwrap_or(0).min(len);
        let end = usize::try_from(from_start(stop).saturating_add(1)).unwrap_or(0);
        let end = end.clamp(start, len);
        if rev {
            len - end..len - start
        } else {
            start..end
        }
    }

    /// How many members have a rank from `start` to `stop`.
    pub(crate) fn count_by_rank(&self, start: i64, stop: i64) -> usize {
        self.ranks(start, stop, false).len()
    }

    /// The members with these ranks and their scores, in order, or beginning with the last one.
    fn pairs(&self, ranks: Range<usize>, rev: bool) -> Vec<(Vec<u8>, f64)> {
        let copy = |(name, score): (&Name, f64)| (name.to_vec(), score);
        match &self.form {
            Form::List(list) => {
                let members = list[ranks].iter().map(|(name, score)| (name, *score));
                if rev {
                    members.rev().map(copy).collect()
                } else {
                    members.map(copy).collect()
                }
            }
            Form::Ranked(ranked) if rev => ranked.range_back(ranks).map(copy).collect(),
            Form::Ranked(ranked) => ranked.range(ranks).map(copy).collect(),
        }
    }

    /// Take out the members with these ranks, and say how many there were.
    fn remove_ranks(&mut self, ranks: Range<usize>) -> usize {
        let (first, count) = (ranks.start, ranks.len());
        match &mut self.form {
            Form::List(list) => {
                self.names -= list
                    .drain(ranks)
                    .map(|(name, _)| name.cost())
                    .sum::<usize>();
                give_back(list);
            }
            // Putting the others together anew takes less time.
            Form::Ranked(ranked) if count > ranked.len() / 2 => {
                **ranked = ranked.without(ranks);
                self.names = ranked.cost_of_names();
            }
            Form::Ranked(ranked) => {
                let gone = iter::from_fn(|| ranked.remove_rank(first)).take(count);
                self.names -= gone.map(|(name, _)| name.cost()).sum::<usize>();
            }
        }
        self.fit();
        count
    }
}

impl ZSetValue for ZSetVal {
    fn add(
        &mut self,
        member: &[u8],
        score: f64,
        flags: ZAddFlags,
        thresholds: &EncodingThresholds,
    ) -> ZAddOutcome {
        let mut outcome = ZAddOutcome {
            added: false,
            changed: false,
            new_score: None,
        };
        self.change(member, thresholds, |old| {
            // GT and LT say nothing about a member that is not there.
            let is_wanted = match old {
                Some(old) => !flags.nx && may_change(old, score, flags),
                None => !flags.xx,
            };
            outcome.added = is_wanted && old.is_none();
            outcome.changed = is_wanted && old != Some(score);
            outcome.new_score = if is_wanted { Some(score) } else { old };
            outcome.changed.then_some(score)
        });
        outcome
    }

    #[allow(clippy::float_cmp)] // Redis compares the scores like this too.
    fn incr(
        &mut self,
        member: &[u8],
        delta: f64,
        flags: ZAddFlags,
        thresholds: &EncodingThresholds,
    ) -> IncrOutcome {
        let mut outcome = IncrOutcome::Suppressed;
        self.change(member, thresholds, |old| {
            if (flags.nx && old.is_some()) || (flags.xx && old.is_none()) {
                return None;
            }
            // A member that is not there begins at 0.
            let new = old.map_or(delta, |old| old + delta);
            if new.is_nan() {
                outcome = IncrOutcome::Nan;
                return None;
            }
            match old {
                Some(old) if !may_change(old, new, flags) => None,
                Some(old) if old == new => {
                    outcome = IncrOutcome::Same(new);
                    None
                }
                _ => {
                    outcome = IncrOutcome::Updated(new);
                    Some(new)
                }
            }
        });
        outcome
    }

    fn score(&self, member: &[u8]) -> Option<f64> {
        match &self.form {
            Form::List(list) => {
                let name = Sought::from(member);
                list.iter().find(|(other, _)| *other == name).map(|m| m.1)
            }
            Form::Ranked(ranked) => ranked.score(member),
        }
    }

    fn remove(&mut self, member: &[u8]) -> bool {
        let is_removed = match &mut self.form {
            Form::List(list) => {
                let name = Sought::from(member);
                let place = list.iter().position(|(other, _)| *other == name);
                if let Some(at) = place {
                    list.remove(at);
                    give_back(list);
                }
                place.is_some()
            }
            Form::Ranked(ranked) => ranked.remove(member),
        };
        if is_removed {
            self.names -= name::cost(member);
            self.fit();
        }
        is_removed
    }

    fn len(&self) -> usize {
        match &self.form {
            Form::List(list) => list.len(),
            Form::Ranked(ranked) => ranked.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn rank(&self, member: &[u8], rev: bool) -> Option<usize> {
        let rank = match &self.form {
            Form::List(list) => {
                let name = Sought::from(member);
                list.iter().position(|(other, _)| *other == name)
            }
            Form::Ranked(ranked) => ranked.rank(member),
        }?;
        Some(if rev { self.len() - 1 - rank } else { rank })
    }

    fn range_by_rank(&self, start: i64, stop: i64, rev: bool) -> Vec<(Vec<u8>, f64)> {
        self.pairs(self.ranks(start, stop, rev), rev)
    }

    fn range_by_score(
        &self,
        min: ScoreBound,
        max: ScoreBound,
        rev: bool,
        limit: Option<(i64, i64)>,
    ) -> Vec<(Vec<u8>, f64)> {
        self.pairs(limited(self.ranks_by_score(min, max), rev, limit), rev)
    }

    fn range_by_lex(
        &self,
        min: &LexBound,
        max: &LexBound,
        rev: bool,
        limit: Option<(i64, i64)>,
    ) -> Vec<Vec<u8>> {
        let pairs = self.pairs(limited(self.ranks_by_name(min, max), rev, limit), rev);
        pairs.into_iter().map(|(member, _)| member).collect()
    }

    fn count_by_score(&self, min: ScoreBound, max: ScoreBound) -> usize {
        self.ranks_by_score(min, max).len()
    }

    fn count_by_lex(&self, min: &LexBound, max: &LexBound) -> usize {
        self.ranks_by_name(min, max).len()
    }

    fn pop_min(&mut self, count: usize) -> Vec<(Vec<u8>, f64)> {
        let ranks = 0..count.min(self.len());
        let popped = self.pairs(ranks.clone(), false);
        self.remove_ranks(ranks);
        popped
    }

    fn pop_max(&mut self, count: usize) -> Vec<(Vec<u8>, f64)> {
        let ranks = self.len().saturating_sub(count)..self.len();
        let popped = self.pairs(ranks.clone(), true);
        self.remove_ranks(ranks);
        popped
    }

    fn remove_range_by_rank(&mut self, start: i64, stop: i64) -> usize {
        self.remove_ranks(self.ranks(start, stop, false))
    }

    fn remove_range_by_score(&mut self, min: ScoreBound, max: ScoreBound) -> usize {
        self.remove_ranks(self.ranks_by_score(min, max))
    }

    fn remove_range_by_lex(&mut self, min: &LexBound, max: &LexBound) -> usize {
        self.remove_ranks(self.ranks_by_name(min, max))
    }

    fn members_with_scores(&self) -> Vec<(Vec<u8>, f64)> {
        self.pairs(0..self.len(), false)
    }

    fn member_at(&self, place: usize) -> Option<(&[u8], f64)> {
        let (name, score) = match &self.form {
            Form::List(list) => list.get(place)?,
            Form::Ranked(ranked) => ranked.member_at(place)?,
        };
        Some((name, *score))
    }

    fn scan(
        &self,
        cursor: ScanCursor,
        count: usize,
        visit: &mut dyn FnMut(&[u8], f64),
    ) -> ScanCursor {
        let visit = |(name, score): &(Name, f64)| visit(name, *score);
        match &self.form {
            Form::List(list) => {
                list.iter().for_each(visit);
                ScanCursor::START
            }
            Form::Ranked(ranked) => ranked.scan(cursor, count, visit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::members::go_through;
    use ironcache_env::{Rng as _, SplitMix64};

    const T: &EncodingThresholds = &EncodingThresholds::defaults();

    type Member = (Vec<u8>, f64);

    /// What a sorted set has to be: a list in which every answer is looked for from the start.
    #[derive(Default)]
    struct Simple(Vec<Member>);

    impl Simple {
        fn put(&mut self, member: &[u8], score: f64) {
            self.0.retain(|(other, _)| other != member);
            self.0.push((member.to_vec(), score));
            self.0.sort_by(|(name, score), (other, others)| {
                compare(*score, *others).then_with(|| name.cmp(other))
            });
        }

        fn those(&self, rev: bool, is_one: impl Fn(&Member) -> bool) -> Vec<Member> {
            let mut those: Vec<_> = self.0.iter().filter(|m| is_one(m)).cloned().collect();
            if rev {
                those.reverse();
            }
            those
        }

        fn with_ranks(&self, start: i64, stop: i64, rev: bool) -> Vec<Member> {
            let len = self.0.len() as i64;
            let from_start = |rank: i64| if rank < 0 { rank + len } else { rank };
            let is_one = |rank: &i64| *rank >= from_start(start) && *rank <= from_start(stop);
            let all = self.those(rev, |_| true);
            (0..len)
                .filter(is_one)
                .map(|rank| all[rank as usize].clone())
                .collect()
        }

        /// Take these out, and say how many there were.
        fn lose(&mut self, those: &[Member]) -> usize {
            self.0.retain(|member| !those.contains(member));
            those.len()
        }
    }

    fn some_of(all: &[Member], limit: Option<(i64, i64)>) -> Vec<Member> {
        let (offset, count) = limit.unwrap_or((0, -1));
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        all.iter().skip(offset).take(count).cloned().collect()
    }

    /// The random part of the comparison with a simple list.
    struct Dice {
        rng: SplitMix64,
        /// How many different scores there are.
        scores: u64,
    }

    impl Dice {
        fn below(&mut self, end: usize) -> usize {
            self.rng.gen_below(end as u64) as usize
        }

        fn is_one_in(&mut self, count: usize) -> bool {
            self.below(count) == 0
        }

        fn name(&mut self) -> Vec<u8> {
            let number = self.below(400);
            let name = match number % 7 {
                0 => format!("a name with more than 22 bytes: {number}"),
                _ => format!("{number}"),
            };
            name.into_bytes()
        }

        fn score(&mut self) -> f64 {
            match self.below(40) {
                0 if self.scores > 1 => f64::INFINITY,
                1 if self.scores > 1 => f64::NEG_INFINITY,
                2 => -0.0,
                _ => self.rng.gen_below(self.scores) as f64,
            }
        }

        fn flags(&mut self) -> ZAddFlags {
            let mut flags = ZAddFlags::default();
            match self.below(10) {
                0 => flags.nx = true,
                1 => flags.xx = true,
                2 => flags.gt = true,
                3 => flags.lt = true,
                4 => (flags.xx, flags.gt) = (true, true),
                _ => {}
            }
            flags
        }

        fn rank(&mut self, len: usize) -> i64 {
            match self.below(30) {
                0 => i64::MIN,
                1 => i64::MAX,
                _ => self.below(2 * len + 6) as i64 - len as i64 - 3,
            }
        }

        fn limit(&mut self, len: usize) -> Option<(i64, i64)> {
            (!self.is_one_in(3)).then(|| {
                let offset = self.below(len / 2 + 4) as i64 - 1;
                (offset, self.below(len / 2 + 4) as i64 - 1)
            })
        }

        fn score_bound(&mut self) -> ScoreBound {
            let score = self.score() + if self.is_one_in(3) { 0.5 } else { 0.0 };
            if self.is_one_in(2) {
                ScoreBound::inclusive(score)
            } else {
                ScoreBound::exclusive(score)
            }
        }

        fn name_bound(&mut self) -> LexBound {
            match self.below(6) {
                0 => LexBound::NegInf,
                1 => LexBound::PosInf,
                2 | 3 => LexBound::Inclusive(self.name()),
                _ => LexBound::Exclusive(self.name()),
            }
        }
    }

    /// Change both in the same way, and compare what they say about it.
    fn change(dice: &mut Dice, set: &mut ZSetVal, simple: &mut Simple, t: &EncodingThresholds) {
        let (name, score, flags) = (dice.name(), dice.score(), dice.flags());
        let len = simple.0.len();
        let old = simple
            .0
            .iter()
            .find(|(other, _)| *other == name)
            .map(|m| m.1);
        let may_be = |new: f64| match old {
            Some(old) => !flags.nx && (!flags.gt || new > old) && (!flags.lt || new < old),
            None => !flags.xx,
        };
        match dice.below(2_000) {
            0..=999 => {
                let outcome = set.add(&name, score, flags, t);
                let is_wanted = may_be(score);
                assert_eq!(outcome.added, is_wanted && old.is_none());
                assert_eq!(outcome.changed, is_wanted && old != Some(score));
                assert_eq!(outcome.new_score, if is_wanted { Some(score) } else { old });
                if outcome.changed {
                    simple.put(&name, score);
                }
            }
            1_000..=1_299 => {
                let new = old.unwrap_or(0.0) + score;
                // NX and XX come before the sum, GT and LT after it.
                let expected = if (flags.nx && old.is_some()) || (flags.xx && old.is_none()) {
                    IncrOutcome::Suppressed
                } else if new.is_nan() {
                    IncrOutcome::Nan
                } else if !may_be(new) {
                    IncrOutcome::Suppressed
                } else if old == Some(new) {
                    IncrOutcome::Same(new)
                } else {
                    IncrOutcome::Updated(new)
                };
                assert_eq!(set.incr(&name, score, flags, t), expected);
                if let IncrOutcome::Updated(new) = expected {
                    simple.put(&name, new);
                }
            }
            1_300..=1_979 => {
                assert_eq!(set.remove(&name), old.is_some());
                simple.0.retain(|(other, _)| *other != name);
            }
            1_980..=1_987 => {
                // Now and then, only a few are left.
                let count = if dice.is_one_in(2) {
                    len.saturating_sub(dice.below(40))
                } else {
                    dice.below(9)
                };
                let rev = dice.is_one_in(2);
                let popped = some_of(&simple.those(rev, |_| true), Some((0, count as i64)));
                let says = if rev {
                    set.pop_max(count)
                } else {
                    set.pop_min(count)
                };
                assert_eq!(says, popped);
                simple.lose(&popped);
            }
            1_988..=1_995 => {
                let (start, stop) = (dice.rank(len), dice.rank(len));
                let stop = if dice.is_one_in(9) {
                    stop
                } else {
                    start.saturating_add(3)
                };
                let gone = simple.lose(&simple.with_ranks(start, stop, false));
                assert_eq!(
                    set.remove_range_by_rank(start, stop),
                    gone,
                    "{start} {stop}"
                );
            }
            1_996..=1_997 => {
                let (min, max) = (dice.score_bound(), dice.score_bound());
                let gone = simple.those(false, |m| min.allows_min(m.1) && max.allows_max(m.1));
                assert_eq!(set.remove_range_by_score(min, max), simple.lose(&gone));
            }
            _ if dice.scores == 1 => {
                let (min, max) = (dice.name_bound(), dice.name_bound());
                let gone = simple.those(false, |m| min.allows_min(&m.0) && max.allows_max(&m.0));
                assert_eq!(set.remove_range_by_lex(&min, &max), simple.lose(&gone));
            }
            _ => {}
        }
    }

    /// Both say the same.
    fn compare_answers(dice: &mut Dice, set: &ZSetVal, simple: &Simple) {
        let len = simple.0.len();
        assert_eq!(set.members_with_scores(), simple.0);
        let mut each = Vec::new();
        let all = set.try_each(|member, score| {
            each.push((member.to_vec(), score));
            if each.len() == 50 { Err(()) } else { Ok(()) }
        });
        assert_eq!((each.len(), all.is_ok()), (len.min(50), len < 50));
        assert_eq!(each, simple.0[..each.len()]);
        assert_eq!((set.len(), set.is_empty()), (len, len == 0));
        // Each number stands for another member.
        let mut each: Vec<_> = (0..len).filter_map(|place| set.member_at(place)).collect();
        each.sort_by(|one, other| compare(one.1, other.1).then_with(|| one.0.cmp(other.0)));
        assert!(
            each.into_iter()
                .eq(simple.0.iter().map(|(name, score)| (&name[..], *score)))
        );
        assert!(set.member_at(len).is_none() && set.member_at(usize::MAX).is_none());
        assert_eq!(set.bytes(), set.recounted_bytes());

        let (name, rev) = (dice.name(), dice.is_one_in(2));
        let known = simple.0.iter().position(|(other, _)| *other == name);
        assert_eq!(set.score(&name), known.map(|at| simple.0[at].1));
        assert_eq!(set.rank(&name, false), known);
        assert_eq!(set.rank(&name, true), known.map(|at| len - 1 - at));

        let (start, stop, limit) = (dice.rank(len), dice.rank(len), dice.limit(len));
        let expected = simple.with_ranks(start, stop, rev);
        assert_eq!(
            set.range_by_rank(start, stop, rev),
            expected,
            "{start} {stop} {rev}"
        );

        let (min, max) = (dice.score_bound(), dice.score_bound());
        let expected = simple.those(rev, |m| min.allows_min(m.1) && max.allows_max(m.1));
        assert_eq!(set.count_by_score(min, max), expected.len());
        assert_eq!(
            set.range_by_score(min, max, rev, limit),
            some_of(&expected, limit)
        );

        let (min, max) = (dice.name_bound(), dice.name_bound());
        let in_range = simple.those(rev, |m| min.allows_min(&m.0) && max.allows_max(&m.0));
        let found = set.range_by_lex(&min, &max, rev, None);
        assert_eq!(set.count_by_lex(&min, &max), found.len());
        // Without the same score for all, it only has to end well.
        if dice.scores == 1 {
            assert!(found.iter().eq(in_range.iter().map(|(member, _)| member)));
            let some: Vec<_> = some_of(&in_range, limit).into_iter().map(|m| m.0).collect();
            assert_eq!(set.range_by_lex(&min, &max, rev, limit), some);
        }
    }

    /// The steps of a scan come to everyone once, and a small set is only one step.
    fn check_scan(set: &ZSetVal, is_large: bool) {
        let mut scanned = Vec::new();
        go_through(ScanCursor::START, |cursor| {
            set.scan(cursor, 10, &mut |member, score| {
                scanned.push((member.to_vec(), score));
            })
        });
        let members = set.members_with_scores();
        if !is_large {
            let mut count = 0;
            let next = set.scan(ScanCursor(1 << 40), 1, &mut |_, _| count += 1);
            assert_eq!((next, count), (ScanCursor::START, set.len()));
        }
        scanned.sort_by(|one, other| compare(one.1, other.1).then_with(|| one.0.cmp(&other.0)));
        assert_eq!(scanned, members);
    }

    #[test]
    fn it_does_what_a_simple_list_does() {
        let mut few = *T;
        (few.zset_max_listpack_entries, few.zset_max_listpack_value) = (10, 30);
        for (seed, scores, t) in [
            (5, 1, T),
            (6, 5, T),
            (7, 1_000, T),
            (8, 1, &few),
            (9, 30, &few),
        ] {
            let mut dice = Dice {
                rng: SplitMix64::new(seed),
                scores,
            };
            let (mut set, mut simple) = (ZSetVal::new(), Simple::default());
            let (mut is_large, mut lists, mut ranked) = (false, 0, 0);
            for step in 0..6_000 {
                change(&mut dice, &mut set, &mut simple, t);
                compare_answers(&mut dice, &set, &simple);

                is_large |= simple.0.len() > t.zset_max_listpack_entries
                    || simple
                        .0
                        .iter()
                        .any(|m| m.0.len() > t.zset_max_listpack_value);
                if step % 20 == 0 {
                    check_scan(&set, is_large);
                }
                let encoding = if is_large {
                    Encoding::SkipList
                } else {
                    Encoding::ListPack
                };
                assert_eq!(set.encoding(), encoding);
                match &set.form {
                    Form::List(list) => {
                        assert!(!is_large || list.len() <= FEW);
                        assert!(list.capacity() <= 8.max(4 * list.len()));
                        lists += u32::from(is_large);
                    }
                    Form::Ranked(members) => {
                        assert!(is_large && members.len() > FEW / 2);
                        ranked += 1;
                    }
                }
                if dice.is_one_in(400) {
                    // The members and the encoding are all there is to it.
                    let in_order = simple.0.iter().map(|(name, score)| (&name[..], *score));
                    let mut copy = if step % 2 == 0 {
                        ZSetVal::from_pairs(&simple.0, t)
                    } else {
                        ZSetVal::in_order(in_order, t)
                    };
                    if is_large {
                        copy.force_large_encoding();
                    }
                    assert_eq!(copy.members_with_scores(), simple.0);
                    assert_eq!(copy.encoding(), set.encoding());
                    set = copy;
                }
                if dice.is_one_in(1_500) {
                    (set, simple, is_large) = (ZSetVal::new(), Simple::default(), false);
                }
            }
            assert!(lists > 50 && ranked > 1_000, "{lists} {ranked}");
        }
    }

    fn set_of(members: &[(&str, f64)]) -> ZSetVal {
        let pair = |&(member, score): &(&str, f64)| (member.as_bytes().to_vec(), score);
        ZSetVal::from_pairs(&members.iter().map(pair).collect::<Vec<_>>(), T)
    }

    fn shown(set: &ZSetVal) -> String {
        let mut all = Vec::new();
        for (member, score) in set.members_with_scores() {
            all.push(format!("{}:{score}", member.escape_ascii()));
        }
        all.join(" ")
    }

    #[test]
    fn members_are_in_order_by_score_and_then_by_name() {
        let mut set = set_of(&[
            ("b", 2.0),
            ("last", f64::INFINITY),
            ("a", 1.0),
            ("c", 2.0),
            ("first", f64::NEG_INFINITY),
            ("bb", 2.0),
            ("d", 1.0),
            ("zero", -0.0),
            ("one more", 0.0),
        ]);
        let rest = "a:1 d:1 b:2 bb:2 c:2 last:inf";
        assert_eq!(shown(&set), format!("first:-inf one more:0 zero:-0 {rest}"));

        // Another score is another place, and it is the same member.
        let outcome = set.add(b"a", 2.0, ZAddFlags::default(), T);
        assert_eq!((outcome.added, outcome.changed), (false, true));
        assert_eq!(outcome.new_score, Some(2.0));
        let rest = "d:1 a:2 b:2 bb:2 c:2 last:inf";
        assert_eq!(shown(&set), format!("first:-inf one more:0 zero:-0 {rest}"));

        // The last score counts.
        assert_eq!(
            shown(&set_of(&[("a", 1.0), ("b", 2.0), ("a", 9.0)])),
            "b:2 a:9"
        );
    }

    #[test]
    fn a_set_that_was_large_stays_a_skiplist() {
        let most = T.zset_max_listpack_entries;
        let mut set = ZSetVal::new();
        for number in 0..=most {
            assert_eq!(set.encoding(), Encoding::ListPack, "{number} members");
            set.put(format!("{number}").as_bytes(), number as f64, T);
        }
        assert_eq!(set.encoding(), Encoding::SkipList);
        assert_eq!(set.remove_range_by_rank(0, -2), most);
        assert_eq!((set.len(), set.encoding()), (1, Encoding::SkipList));

        for (len, encoding) in [(0, Encoding::ListPack), (1, Encoding::SkipList)] {
            let member = vec![b'q'; T.zset_max_listpack_value + len];
            let mut set = set_of(&[("x", 1.0)]);
            set.put(&member, 2.0, T);
            assert_eq!(set.encoding(), encoding);
            // It stays what it is without that member, too.
            set.remove(&member);
            assert_eq!((shown(&set), set.encoding()), ("x:1".to_owned(), encoding));
        }
    }

    #[test]
    fn a_set_takes_another_form_only_after_many_changes() {
        let mut set = ZSetVal::new();
        set.force_large_encoding();
        let mut is_list = Vec::new();
        for number in 0..=FEW {
            assert!(set.put(format!("{number}").as_bytes(), 1.0, T));
            is_list.push(matches!(set.form, Form::List(_)));
        }
        for _ in 0..=FEW {
            assert_eq!(set.pop_min(1).len(), 1);
            is_list.push(matches!(set.form, Form::List(_)));
        }
        // With 33 members it gets a table, and with 16 it is a list again.
        let mut expected = [true; 2 * (FEW + 1)];
        expected[FEW..FEW + 1 + FEW / 2].fill(false);
        assert_eq!(is_list, expected);
    }

    #[test]
    fn a_small_set_takes_little_memory() {
        // 32 bytes for each member, and a name with more than 22 bytes has an allocation of its own.
        let set = set_of(&[("a", 1.0)]);
        assert_eq!(set.bytes(), 32);
        let set = set_of(&[("a", 1.0), ("a name with 22 bytes..", 2.0)]);
        assert_eq!(set.bytes(), 2 * 32);
        let set = set_of(&[("a", 1.0), ("a name with 23 bytes...", 2.0)]);
        assert_eq!(set.bytes(), 2 * 32 + 32);
        // With one member after the other, the room doubles.
        let mut set = ZSetVal::new();
        for (number, room) in [1, 2, 4, 4, 8].into_iter().enumerate() {
            set.put(format!("{number}").as_bytes(), 1.0, T);
            assert_eq!(set.bytes(), room * 32);
        }
        // It gives back what it does not need any more.
        for number in 5..100 {
            set.put(format!("{number}").as_bytes(), 1.0, T);
        }
        for number in 0..98 {
            assert!(set.remove(format!("{number}").as_bytes()));
        }
        assert_eq!(set.bytes(), 8 * 32);
    }

    #[test]
    fn flags_say_which_scores_change() {
        let none = ZAddFlags::default();
        let nx = ZAddFlags { nx: true, ..none };
        let xx = ZAddFlags { xx: true, ..none };
        let gt = ZAddFlags { gt: true, ..none };
        let lt = ZAddFlags { lt: true, ..none };
        // The member has the score 5, or it is not there: what is it then, and is it added or changed?
        for (flags, score, there, not_there) in [
            (none, 7.0, (Some(7.0), true), (Some(7.0), true)),
            (none, 5.0, (Some(5.0), false), (Some(5.0), true)),
            (nx, 7.0, (Some(5.0), false), (Some(7.0), true)),
            (xx, 7.0, (Some(7.0), true), (None, false)),
            (gt, 7.0, (Some(7.0), true), (Some(7.0), true)),
            (gt, 3.0, (Some(5.0), false), (Some(3.0), true)),
            (lt, 3.0, (Some(3.0), true), (Some(3.0), true)),
            (lt, 7.0, (Some(5.0), false), (Some(7.0), true)),
        ] {
            for (old, (new, is_change)) in [(Some(5.0), there), (None, not_there)] {
                let mut set = ZSetVal::new();
                if let Some(old) = old {
                    set.put(b"a", old, T);
                }
                let mut same = set.clone();
                let outcome = set.add(b"a", score, flags, T);
                assert_eq!((outcome.new_score, outcome.changed), (new, is_change));
                assert_eq!(outcome.added, is_change && old.is_none());
                assert_eq!(set.score(b"a"), new);

                // A step to the same score.
                let outcome = same.incr(b"a", score - old.unwrap_or(0.0), flags, T);
                let expected = match new {
                    Some(new) if is_change => IncrOutcome::Updated(new),
                    Some(new) if flags == none => IncrOutcome::Same(new),
                    _ => IncrOutcome::Suppressed,
                };
                assert_eq!(outcome, expected, "{flags:?} {score} {old:?}");
                assert_eq!(same.score(b"a"), new);
            }
        }
    }

    #[test]
    fn a_sum_that_is_no_number_is_not_stored() {
        for score in [f64::INFINITY, f64::NEG_INFINITY] {
            let mut set = ZSetVal::new();
            let flags = ZAddFlags::default();
            assert_eq!(set.incr(b"a", score, flags, T), IncrOutcome::Updated(score));
            assert_eq!(set.incr(b"a", -score, flags, T), IncrOutcome::Nan);
            assert_eq!(set.score(b"a"), Some(score));
        }
    }
}

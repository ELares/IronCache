// SPDX-License-Identifier: MIT OR Apache-2.0
//! The large form of a sorted set: the members in a table ([`crate::members`]), which finds one by its
//! name, and their order in a tree ([`crate::order`]), which finds them by rank and by score.
//!
//! Each knows where the other has a member. The table has the names and the scores. The tree has the
//! scores, too, and the places in the table.

use crate::members::Members;
use crate::name::{Name, Sought};
use crate::order::{Item, Order, Point, below, up_to};
use ironcache_storage::ScanCursor;
use std::ops::Range;

type Names = Members<(Name, f64)>;

/// The place of a member that is not in the table yet.
const NOWHERE: u32 = u32::MAX;

/// See the module documentation.
#[derive(Debug, Clone)]
pub(crate) struct Ranked {
    members: Names,
    order: Order,
}

/// The point right behind a member, or where it would be. 0 and -0 are the same score, and the order
/// has nothing that is not a number.
struct Behind<'a> {
    members: &'a Names,
    place: u32,
    name: &'a Name,
    score: f64,
}

impl<'a> Behind<'a> {
    fn member(members: &'a Names, place: u32) -> Self {
        let (name, score) = members.get(place);
        Behind {
            members,
            place,
            name,
            score: *score,
        }
    }
}

impl Point for Behind<'_> {
    fn count<const MOST: usize>(&self, scores: &[f64; MOST], places: &[u32]) -> usize {
        let end = up_to(scores, self.score);
        // Most of the time nobody else has this score.
        let is_alone = end
            .checked_sub(1)
            .is_none_or(|last| scores[last] < self.score || places[last] == self.place);
        if is_alone {
            return end;
        }
        let start = below(scores, self.score);
        let same = &places[start..end];
        start + same.partition_point(|&place| self.members.get(place).0 <= *self.name)
    }
}

/// The point behind all members with scores up to this one, or before those that have this one.
struct AtScore {
    score: f64,
    is_behind: bool,
}

impl Point for AtScore {
    fn count<const MOST: usize>(&self, scores: &[f64; MOST], _: &[u32]) -> usize {
        if self.is_behind {
            up_to(scores, self.score)
        } else {
            below(scores, self.score)
        }
    }
}

/// The point behind a name or before it, in a set whose members all have the same score.
struct AtName<'a> {
    members: &'a Names,
    name: &'a Sought<'a>,
    is_behind: bool,
}

impl Point for AtName<'_> {
    fn count<const MOST: usize>(&self, _: &[f64; MOST], places: &[u32]) -> usize {
        places.partition_point(|&place| {
            let name = &self.members.get(place).0;
            if self.is_behind {
                name <= self.name
            } else {
                name < self.name
            }
        })
    }
}

/// The point behind all members.
struct End;

impl Point for End {
    fn count<const MOST: usize>(&self, _: &[f64; MOST], places: &[u32]) -> usize {
        places.len()
    }
}

impl Ranked {
    pub(crate) fn new() -> Self {
        Ranked {
            members: Members::new(),
            order: Order::new(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.order.len()
    }

    pub(crate) fn score(&self, name: &[u8]) -> Option<f64> {
        Some(self.members.find(name)?.1)
    }

    /// How many members come before the one with this name.
    pub(crate) fn rank(&self, name: &[u8]) -> Option<usize> {
        let place = self.members.place_of(self.members.hash(name), name)?;
        self.order
            .count(&Behind::member(&self.members, place))
            .checked_sub(1)
    }

    /// How many members have a score below this one, or up to this one (`too`).
    pub(crate) fn count_scores(&self, score: f64, too: bool) -> usize {
        self.order.count(&AtScore {
            score,
            is_behind: too,
        })
    }

    /// How many members have a name before this one, or up to this one (`too`), if all have the same
    /// score.
    pub(crate) fn count_names(&self, name: &Sought<'_>, too: bool) -> usize {
        self.order.count(&AtName {
            members: &self.members,
            name,
            is_behind: too,
        })
    }

    /// The members with these ranks, in order.
    pub(crate) fn range(&self, ranks: Range<usize>) -> impl Iterator<Item = (&Name, f64)> {
        self.order.range(ranks).map(|item| self.member(item))
    }

    /// The members with these ranks, beginning with the last one.
    pub(crate) fn range_back(&self, ranks: Range<usize>) -> impl Iterator<Item = (&Name, f64)> {
        self.order.range_back(ranks).map(|item| self.member(item))
    }

    /// The member at a place in the table. The places are the numbers below [`Self::len`].
    pub(crate) fn member_at(&self, place: usize) -> Option<&(Name, f64)> {
        (place < self.len()).then(|| self.members.get(place as u32))
    }

    /// A step of a scan ([`Members::scan`]).
    pub(crate) fn scan(
        &self,
        cursor: ScanCursor,
        count: usize,
        visit: impl FnMut(&(Name, f64)),
    ) -> ScanCursor {
        self.members.scan(cursor, count, visit)
    }

    fn member(&self, item: Item) -> (&Name, f64) {
        (&self.members.get(item.place).0, item.score)
    }

    /// Give a member the score that `change` makes of the one it has (`None`: it is not there yet). If
    /// that is `None`, nothing changes. This says whether the member is new.
    pub(crate) fn change(
        &mut self,
        name: &[u8],
        change: impl FnOnce(Option<f64>) -> Option<f64>,
    ) -> bool {
        let hash = self.members.hash(name);
        let known = self.members.place_of(hash, name);
        let Some(score) = change(known.map(|place| self.members.get(place).1)) else {
            return false;
        };
        let Some(place) = known else {
            let (name, place) = (Name::new(name), self.members.len() as u32);
            let behind = Behind {
                members: &self.members,
                place: NOWHERE,
                name: &name,
                score,
            };
            self.order.insert(&behind, Item { score, place });
            self.members.add(hash, (name, score));
            return true;
        };
        let mut behind = Behind::member(&self.members, place);
        self.order.remove(&behind);
        behind.score = score;
        self.order.insert(&behind, Item { score, place });
        self.members.get_mut(place).1 = score;
        false
    }

    /// Add a member that comes after all others.
    pub(crate) fn push(&mut self, name: Name, score: f64) {
        let place = self.members.len() as u32;
        self.order.insert(&End, Item { score, place });
        self.members.add(self.members.hash(&name), (name, score));
    }

    pub(crate) fn remove(&mut self, name: &[u8]) -> bool {
        let hash = self.members.hash(name);
        let Some(place) = self.members.place_of(hash, name) else {
            return false;
        };
        self.order.remove(&Behind::member(&self.members, place));
        self.forget(hash, place);
        true
    }

    /// A set of all members but those with these ranks.
    pub(crate) fn without(&self, ranks: Range<usize>) -> Self {
        let mut others = Ranked::new();
        let rest = self.range(0..ranks.start);
        for (name, score) in rest.chain(self.range(ranks.end..self.len())) {
            others.push(name.clone(), score);
        }
        others
    }

    /// Take out the member that has a rank.
    pub(crate) fn remove_rank(&mut self, rank: usize) -> Option<(Name, f64)> {
        let place = self.order.remove_rank(rank)?.place;
        let hash = self.members.hash(&self.members.get(place).0);
        Some(self.forget(hash, place))
    }

    /// Take a member out of the table that is not in the order any more.
    fn forget(&mut self, hash: u64, place: u32) -> (Name, f64) {
        let last = (self.members.len() - 1) as u32;
        if place != last {
            // It gets the place of the one that goes.
            self.order
                .note_move(&Behind::member(&self.members, last), last, place);
        }
        self.members.remove(hash, place)
    }

    /// Free all of it, piece by piece ([`crate::waste`]).
    pub(crate) fn into_pieces(self) -> impl Iterator<Item = usize> {
        let members = self.members.into_pieces(|(name, _)| name.cost());
        members.chain(self.order.into_pieces())
    }

    /// What those names cost that have an allocation of their own.
    pub(crate) fn cost_of_names(&self) -> usize {
        self.members.iter().map(|(name, _)| name.cost()).sum()
    }

    /// What everything else costs. This takes the same time for a set of any size.
    pub(crate) fn bytes(&self) -> usize {
        self.members.bytes() + self.order.bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_env::{Rng as _, SplitMix64};

    fn sought(name: &str) -> Sought<'_> {
        Sought::from(name.as_bytes())
    }

    /// `ranked` has these members in this order, and every one of them can be found.
    fn check(ranked: &Ranked, expected: &[(String, f64)]) {
        let len = expected.len();
        assert_eq!((ranked.len(), ranked.members.len()), (len, len));
        let expected_pairs = || {
            expected
                .iter()
                .map(|(name, score)| (name.as_bytes(), *score))
        };
        assert!(
            ranked
                .range(0..len)
                .map(|(name, score)| (&name[..], score))
                .eq(expected_pairs())
        );
        assert!(
            ranked
                .range_back(0..len)
                .map(|(name, score)| (&name[..], score))
                .eq(expected_pairs().rev())
        );
        for (rank, (name, score)) in expected.iter().enumerate() {
            assert_eq!(ranked.score(name.as_bytes()), Some(*score));
            assert_eq!(ranked.rank(name.as_bytes()), Some(rank), "{name}");
        }
        let costs = ranked.range(0..len).map(|(name, _)| name.cost());
        assert_eq!(ranked.cost_of_names(), costs.sum());
    }

    /// Whether the first one comes first.
    fn is_before(one: (&str, f64), other: (&str, f64)) -> bool {
        one.1 < other.1 || (one.1 <= other.1 && one.0 < other.0)
    }

    #[test]
    fn the_table_and_the_order_know_the_same_members() {
        let mut rng = SplitMix64::new(4);
        // The fewer scores there are, the more members have the same one.
        for scores in [1, 3, 40, 1 << 40] {
            let (mut ranked, mut expected) = (Ranked::new(), Vec::<(String, f64)>::new());
            for (most, adds) in [(700, 6), (20, 2), (1_500, 7), (0, 0)] {
                let mut step = 0;
                while if adds > 4 {
                    expected.len() < most
                } else {
                    expected.len() > most
                } {
                    step += 1;
                    let number = rng.gen_below(3_000);
                    let name = match number % 5 {
                        0 => format!("a name with more than 22 bytes: {number}"),
                        _ => format!("{number}"),
                    };
                    let known = expected.iter().position(|(other, _)| *other == name);
                    if rng.gen_below(8) < adds {
                        // 0 and -0 are the same score.
                        let score = match rng.gen_below(scores) as f64 {
                            0.0 if rng.gen_below(2) == 0 => -0.0,
                            score => score,
                        };
                        let old = known.map(|at| expected[at].1);
                        let is_wanted = rng.gen_below(5) > 0;
                        let is_new = ranked.change(name.as_bytes(), |score_before| {
                            assert_eq!(score_before, old);
                            is_wanted.then_some(score)
                        });
                        assert_eq!(is_new, is_wanted && known.is_none());
                        if is_wanted {
                            if let Some(at) = known {
                                expected.remove(at);
                            }
                            let at = expected
                                .partition_point(|(n, s)| is_before((n, *s), (&name, score)));
                            expected.insert(at, (name, score));
                        }
                    } else if rng.gen_below(2) == 0 {
                        assert_eq!(ranked.remove(name.as_bytes()), known.is_some());
                        if let Some(at) = known {
                            expected.remove(at);
                        }
                    } else if !expected.is_empty() {
                        let rank = rng.gen_below(expected.len() as u64) as usize;
                        let (name, score) = expected.remove(rank);
                        let gone = ranked.remove_rank(rank).map(|(n, s)| (n.to_vec(), s));
                        assert_eq!(gone, Some((name.into_bytes(), score)));
                    }
                    if step % 64 == 0 {
                        check(&ranked, &expected);
                        let copy = ranked.clone();
                        let end = rng.gen_below(expected.len() as u64 + 1) as usize;
                        let start = rng.gen_below(end as u64 + 1) as usize;
                        let mut rest = expected.clone();
                        rest.drain(start..end);
                        check(&copy.without(start..end), &rest);
                        check(&copy, &expected);
                    }
                }
                check(&ranked, &expected);
            }
            assert_eq!(ranked.remove_rank(0), None);
            assert_eq!((ranked.score(b"1"), ranked.rank(b"1")), (None, None));
        }
    }

    #[test]
    fn a_score_or_a_name_can_be_between_two_members() {
        let mut ranked = Ranked::new();
        for number in 0..3_000 {
            // Every score three times, and all of them even.
            let name = format!("{number:05}");
            ranked.push(sought(&name).to_name(), f64::from(number / 3 * 2));
        }
        for score in 0..1_000 {
            let before = 3 * score as usize;
            let count = |score, too| ranked.count_scores(score, too);
            assert_eq!(count(f64::from(2 * score), false), before);
            assert_eq!(count(f64::from(2 * score), true), before + 3);
            for too in [false, true] {
                assert_eq!(count(f64::from(2 * score) + 0.5, too), before + 3);
            }
        }
        for (score, count) in [(f64::NEG_INFINITY, 0), (-1.0, 0), (f64::INFINITY, 3_000)] {
            assert_eq!(ranked.count_scores(score, false), count);
            assert_eq!(ranked.count_scores(score, true), count);
        }

        let mut same = Ranked::new();
        for number in 0..3_000 {
            same.push(sought(&format!("{:05}", 2 * number)).to_name(), 7.0);
        }
        for number in 0..3_000 {
            let (there, not_there) = (
                format!("{:05}", 2 * number),
                format!("{:05}", 2 * number + 1),
            );
            assert_eq!(same.count_names(&sought(&there), false), number);
            assert_eq!(same.count_names(&sought(&there), true), number + 1);
            for too in [false, true] {
                assert_eq!(same.count_names(&sought(&not_there), too), number + 1);
            }
        }
        assert_eq!(same.count_names(&sought(""), true), 0);
        assert_eq!(
            same.count_names(&sought("a name with more than 22 bytes"), true),
            3_000
        );
    }
}

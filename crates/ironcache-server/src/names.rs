// SPDX-License-Identifier: MIT OR Apache-2.0
//! Many names in one piece of memory, and the same with a score for each of them.
//!
//! This is how a command takes members out of a collection, for its reply or for another shard. There can
//! be millions of them. If each one had an allocation of its own, making and freeing those would take
//! longer than the rest of the command.

use bytes::Bytes;
use ironcache_protocol::Value;
use std::collections::HashMap;

/// See the module documentation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Names {
    bytes: Vec<u8>,
    /// Where each of them ends.
    ends: Vec<usize>,
}

impl Names {
    /// None yet, but with room for about `count` of them. A large `count` is only taken as a hint.
    #[must_use]
    pub fn with_room_for(count: usize) -> Self {
        let count = count.min(1_024);
        Names {
            bytes: Vec::with_capacity(16 * count),
            ends: Vec::with_capacity(count),
        }
    }

    pub fn push(&mut self, name: &[u8]) {
        self.bytes.extend_from_slice(name);
        self.ends.push(self.bytes.len());
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// How many bytes they have together.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes.len()
    }

    /// The name number `place`. They count from 0, in the order in which they were added.
    #[must_use]
    pub fn get(&self, place: usize) -> Option<&[u8]> {
        let end = *self.ends.get(place)?;
        let from = place.checked_sub(1).map_or(0, |before| self.ends[before]);
        Some(&self.bytes[from..end])
    }

    /// All of them, in the order in which they were added.
    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.ranges().map(|(from, to)| &self.bytes[from..to])
    }

    /// The same as the elements of a reply, which all share the memory.
    #[must_use]
    pub fn into_values(self) -> Vec<Value> {
        let Names { bytes, ends } = self;
        let bytes = Bytes::from(bytes);
        let mut from = 0;
        let mut value = |to: usize| {
            let name = bytes.slice(from..to);
            from = to;
            Value::bulk(name)
        };
        ends.into_iter().map(&mut value).collect()
    }

    /// Where each of them begins and ends.
    fn ranges(&self) -> impl Iterator<Item = (usize, usize)> {
        let begins = std::iter::once(0).chain(self.ends.iter().copied());
        begins.zip(self.ends.iter().copied())
    }
}

impl<'a> FromIterator<&'a [u8]> for Names {
    fn from_iter<I: IntoIterator<Item = &'a [u8]>>(names: I) -> Self {
        let mut all = Names::default();
        names.into_iter().for_each(|name| all.push(name));
        all
    }
}

/// Names with a score each, like the members of a sorted set.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Scored {
    names: Names,
    scores: Vec<f64>,
}

impl Scored {
    #[must_use]
    pub fn names(&self) -> &Names {
        &self.names
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.names.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// The name number `place` and its score.
    #[must_use]
    pub fn get(&self, place: usize) -> Option<(&[u8], f64)> {
        self.names.get(place).zip(self.scores.get(place).copied())
    }

    /// All of them, in the order in which they were added.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], f64)> {
        self.names.iter().zip(self.scores.iter().copied())
    }

    /// The score that each of `names` has here. `None`: it is not there.
    #[must_use]
    pub fn scores_of(&self, names: &Names) -> Vec<Option<f64>> {
        let scores: HashMap<&[u8], f64> = self.iter().collect();
        names.iter().map(|name| scores.get(name).copied()).collect()
    }

    /// A reply with the names, and with their scores too if the client wants to have them.
    #[must_use]
    pub fn into_reply(self, with_scores: bool) -> Value {
        let names = self.names.into_values();
        if !with_scores {
            return Value::Array(Some(names));
        }
        let scores = self.scores.into_iter().map(Value::Double);
        Value::Pairs(names.into_iter().zip(scores).collect())
    }
}

impl<N: AsRef<[u8]>> FromIterator<(N, f64)> for Scored {
    fn from_iter<I: IntoIterator<Item = (N, f64)>>(members: I) -> Self {
        let members = members.into_iter();
        let count = members.size_hint().0;
        let mut all = Scored {
            names: Names::with_room_for(count),
            scores: Vec::with_capacity(count.min(1_024)),
        };
        for (name, score) in members {
            all.names.push(name.as_ref());
            all.scores.push(score);
        }
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parts::Members;

    const SOME: [&[u8]; 6] = [b"a", b"", b"long name", b"\r\n\0\xff", b"", b"a"];

    #[test]
    fn it_gives_back_what_was_put_in() {
        let mut names = Names::default();
        assert!(names.is_empty() && names.iter().next().is_none());
        assert_eq!(names, Names::with_room_for(usize::MAX));
        assert_eq!(names.clone().into_values(), []);
        for (count, name) in SOME.into_iter().enumerate() {
            assert_eq!(names.len(), count);
            names.push(name);
            assert!(!names.is_empty());
        }
        assert_eq!(names.bytes(), SOME.concat().len());
        assert!(names.iter().eq(SOME));
        assert_eq!(names, SOME.into_iter().collect());
        assert_eq!(names.into_values(), SOME.map(Value::bulk));
    }

    #[test]
    fn each_name_has_a_place_and_a_score() {
        let scores = [1.5, -0.0, 2.0, f64::INFINITY, 0.0, 1.5];
        let all: Scored = SOME.into_iter().zip(scores).collect();
        assert_eq!((all.len(), all.is_empty()), (6, false));
        assert!(all.names().iter().eq(SOME));
        assert!(all.iter().eq(SOME.into_iter().zip(scores)));
        for (place, member) in all.iter().enumerate() {
            assert_eq!(all.get(place), Some(member));
            assert_eq!(all.names().get(place), Some(member.0));
        }
        assert_eq!((all.get(6), all.names().get(6)), (None, None));
        let asked = [b"long name", &b"none"[..], b"\r\n\0\xff", b"long name"];
        let found = all.scores_of(&asked.into_iter().collect());
        assert_eq!(found, [Some(2.0), None, Some(f64::INFINITY), Some(2.0)]);

        let names = SOME.map(Value::bulk);
        let reply = Value::Array(Some(names.to_vec()));
        assert_eq!(all.clone().into_reply(false), reply);
        let pairs = names.into_iter().zip(scores.map(Value::Double));
        assert_eq!(all.into_reply(true), Value::Pairs(pairs.collect()));

        let none = Scored::default();
        assert_eq!((none.len(), none.is_empty(), none.get(0)), (0, true, None));
        assert_eq!(none.into_reply(true), Value::Pairs(Vec::new()));
    }

    /// The same with and without scores: `first` gives those that are there at first.
    fn check_what_stays<M: Members>(first: impl Fn() -> M) {
        let mut members = first();
        let mut seen = Vec::new();
        members.retain(|name| {
            seen.push(name.to_vec());
            true
        });
        assert!(members.names().iter().eq(SOME) && seen == SOME);
        members.retain(|name| !name.is_empty());
        let left = [SOME[0], SOME[2], SOME[3], SOME[5]];
        assert!(members.names().iter().eq(left));
        members.retain(|_| false);
        assert!(members.names().is_empty());
    }

    #[test]
    fn it_keeps_what_stays() {
        check_what_stays(|| SOME.into_iter().collect::<Names>());
        let scores = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0];
        let all: Scored = SOME.into_iter().zip(scores).collect();
        check_what_stays(|| all.clone());
        let mut left = all;
        left.retain(|name| name == b"a");
        assert!(left.iter().eq([(SOME[0], 1.0), (SOME[5], 6.0)]));
    }
}

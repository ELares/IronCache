// SPDX-License-Identifier: MIT OR Apache-2.0
//! Many names in one piece of memory.
//!
//! This is how a command takes members out of a collection, for its reply or for another shard. There can
//! be millions of them. If each one had an allocation of its own, making and freeing those would take
//! longer than the rest of the command.

use bytes::Bytes;
use ironcache_protocol::Value;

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

    /// All of them, in the order in which they were added.
    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.ranges().map(|(from, to)| &self.bytes[from..to])
    }

    /// Keep only those that `stays` is true for. It is called with each of them, in order.
    pub fn retain(&mut self, mut stays: impl FnMut(&[u8]) -> bool) {
        let mut left = Names::default();
        for name in self.iter() {
            if stays(name) {
                left.push(name);
            }
        }
        if left.len() < self.len() {
            *self = left;
        }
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

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(names.iter().eq(SOME));
        assert_eq!(names, SOME.into_iter().collect());
        assert_eq!(names.into_values(), SOME.map(Value::bulk));
    }

    #[test]
    fn it_keeps_what_stays() {
        let mut names: Names = SOME.into_iter().collect();
        let mut seen = Vec::new();
        names.retain(|name| {
            seen.push(name.to_vec());
            true
        });
        assert!(names.iter().eq(SOME) && seen == SOME);
        names.retain(|name| !name.is_empty());
        assert!(names.iter().eq([SOME[0], SOME[2], SOME[3], SOME[5]]));
        names.retain(|_| false);
        assert!(names.is_empty());
    }
}

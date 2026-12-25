// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which shards of two nodes have keys in common.
//!
//! A node of a cluster gives the slots to its shards in turn: slot 0 to shard 0, slot 1 to shard 1, and so
//! on. If one node copies from another one that has another number of shards, then a shard of the one has
//! keys for several shards of the other. With `g` as the greatest common divisor of both numbers, shard `i`
//! of the source and shard `j` of the target have slots in common if `i` and `j` leave the same remainder
//! when they are divided by `g`. Two nodes with the same number of shards have one pair for each shard.

/// A number of shards on both sides: those of the node that has the data, and those of the node that copies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pairing {
    sources: u32,
    targets: u32,
    /// The greatest common divisor of both.
    common: u32,
}

impl Pairing {
    /// `sources` shards have the data, and `targets` shards copy it. `None` if one of them is zero.
    #[must_use]
    pub fn new(sources: u32, targets: u32) -> Option<Self> {
        let (mut common, mut rest) = (sources, targets);
        while rest > 0 {
            (common, rest) = (rest, common % rest);
        }
        (sources > 0 && targets > 0).then_some(Pairing {
            sources,
            targets,
            common,
        })
    }

    /// The number of shards that have the data.
    #[must_use]
    pub fn sources(self) -> u32 {
        self.sources
    }

    /// The number of shards that copy it.
    #[must_use]
    pub fn targets(self) -> u32 {
        self.targets
    }

    /// How many shards of the source have keys for one of the target.
    #[must_use]
    pub fn sources_of_each(self) -> u32 {
        self.sources / self.common
    }

    /// How many shards of the target one of the source has keys for.
    #[must_use]
    pub fn targets_of_each(self) -> u32 {
        self.targets / self.common
    }

    /// The shard of the source that has keys for `target` and is number `k` of those. `None` if there are not
    /// that many.
    #[must_use]
    pub fn source(self, target: u32, k: u32) -> Option<u32> {
        let is_there = target < self.targets && k < self.sources_of_each();
        is_there.then(|| target % self.common + k * self.common)
    }

    /// The shard of the source and that of the target which have the keys of `slot`.
    #[must_use]
    pub fn of_slot(self, slot: u16) -> (u32, u32) {
        let slot = u32::from(slot);
        (slot % self.sources, slot % self.targets)
    }

    /// Where the pair of `source` and `target` is in a list of all pairs, one source after the other. They must
    /// have keys in common.
    fn place(self, source: u32, target: u32) -> usize {
        debug_assert_eq!(source % self.common, target % self.common);
        (source * self.targets_of_each() + target / self.common) as usize
    }
}

/// Something for each pair of shards that have keys in common.
#[derive(Debug)]
pub struct Pairs<T> {
    pairing: Pairing,
    each: Box<[T]>,
}

impl<T: Default> Pairs<T> {
    /// The same for all of them.
    #[must_use]
    pub fn new(pairing: Pairing) -> Self {
        let count = pairing.sources * pairing.targets_of_each();
        Pairs {
            pairing,
            each: (0..count).map(|_| T::default()).collect(),
        }
    }
}

impl<T> Pairs<T> {
    /// The two numbers of shards.
    #[must_use]
    pub fn pairing(&self) -> Pairing {
        self.pairing
    }

    /// What there is for this pair.
    #[must_use]
    pub fn of(&self, source: u32, target: u32) -> &T {
        &self.each[self.pairing.place(source, target)]
    }

    /// All of it.
    pub fn iter(&self) -> impl Iterator<Item = &T> + '_ {
        self.each.iter()
    }

    /// The same, for each shard of the source.
    pub fn by_source(&self) -> impl Iterator<Item = &[T]> + '_ {
        self.each.chunks(self.pairing.targets_of_each() as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn two_shards_are_a_pair_if_they_have_a_slot_in_common() {
        for (sources, targets) in [
            (1, 1),
            (4, 4),
            (1, 4),
            (4, 1),
            (2, 6),
            (6, 4),
            (7, 3),
            (8, 12),
        ] {
            let pairing = Pairing::new(sources, targets).unwrap();
            assert_eq!((pairing.sources(), pairing.targets()), (sources, targets));
            let expected: BTreeSet<_> = (0..16_384)
                .map(|slot| (slot % sources, slot % targets))
                .collect();
            let mut found = BTreeSet::new();
            for target in 0..targets {
                for k in 0..pairing.sources_of_each() {
                    found.insert((pairing.source(target, k).unwrap(), target));
                }
                assert_eq!(pairing.source(target, pairing.sources_of_each()), None);
            }
            assert_eq!(found, expected, "{sources} {targets}");
            assert_eq!(pairing.source(targets, 0), None);

            // Each of them has a place of its own.
            let pairs: Pairs<BTreeSet<u32>> = Pairs::new(pairing);
            assert_eq!(pairs.iter().count(), expected.len());
            let places = expected.iter().map(|&(i, j)| pairing.place(i, j));
            assert_eq!(
                places.collect::<Vec<_>>(),
                (0..expected.len()).collect::<Vec<_>>()
            );
            assert_eq!(pairs.by_source().count(), sources as usize);
            for each in pairs.by_source() {
                assert_eq!(each.len(), pairing.targets_of_each() as usize);
            }
        }
        for (sources, targets) in [(0, 0), (0, 3), (3, 0)] {
            assert_eq!(Pairing::new(sources, targets), None);
        }
    }

    #[test]
    fn there_is_something_for_each_pair() {
        let pairs: Pairs<std::cell::Cell<u32>> = Pairs::new(Pairing::new(2, 6).unwrap());
        pairs.of(1, 3).set(7);
        let all: Vec<u32> = pairs.iter().map(std::cell::Cell::get).collect();
        assert_eq!(all, [0, 0, 0, 0, 7, 0]);
        let of_shard_1 = pairs.by_source().nth(1).unwrap();
        assert_eq!(of_shard_1[1].get(), 7);
        assert_eq!(pairs.pairing().targets(), 6);
    }
}

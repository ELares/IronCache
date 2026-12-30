// SPDX-License-Identifier: MIT OR Apache-2.0
//! The bits of whole strings: count them, find one, and combine several strings.
//!
//! Bit 0 is the highest one of the first byte. All of this goes many bytes at a time: the loops are written so
//! that the compiler can use the vector registers of the machine, for which none of their steps may be able to
//! fail.

/// How much of a result is worked on at once, for one source after the other: so little that it stays in the
/// nearest cache.
const BLOCK: usize = 4096;

/// How many bits are set.
pub(crate) fn count(data: &[u8]) -> u64 {
    let words = data.chunks_exact(8);
    let rest: u32 = words.remainder().iter().map(|byte| byte.count_ones()).sum();
    words.fold(u64::from(rest), |sum, word| {
        // In whatever order the machine has its bytes: it makes no difference here.
        let word = word
            .first_chunk()
            .map_or(0, |word| u64::from_ne_bytes(*word));
        sum.wrapping_add(u64::from(word.count_ones()))
    })
}

/// How many of the bits from `first` to `last` are set. `last` is not before `first`, and it is in `data`.
pub(crate) fn count_in(data: &[u8], first: usize, last: usize) -> u64 {
    let part = &data[first / 8..=last / 8];
    // What is in the outermost bytes, but not between the two.
    let before = part[0] & !(0xFF >> (first % 8));
    let after = part[part.len() - 1] & (0x7F >> (last % 8));
    count(part) - u64::from(before.count_ones()) - u64::from(after.count_ones())
}

/// The first bit from `first` to `last` that is set, or with `is_set` false the first one that is not. `last` is
/// not before `first`, and it is in `data`.
pub(crate) fn find(data: &[u8], is_set: bool, first: usize, last: usize) -> Option<usize> {
    // What a byte is if there is nothing to be found in it.
    let nothing = if is_set { 0 } else { 0xFF };
    let (from, to) = (first / 8, last / 8);
    let byte = (data[from] ^ nothing) & (0xFF >> (first % 8));
    let (at, byte) = if byte == 0 {
        let rest = &data[from + 1..=to];
        let at = other_than(rest, nothing)?;
        (from + 1 + at, rest[at] ^ nothing)
    } else {
        (from, byte)
    };
    let found = at * 8 + byte.leading_zeros() as usize;
    (found <= last).then_some(found)
}

/// Where the first byte is that is not `value`.
fn other_than(data: &[u8], value: u8) -> Option<usize> {
    const AT_ONCE: usize = 64;
    let is_all_the_same =
        |bytes: &&[u8]| bytes.iter().fold(0, |all, byte| all | (byte ^ value)) == 0;
    let same = data.chunks_exact(AT_ONCE).take_while(is_all_the_same);
    let same = same.count() * AT_ONCE;
    let at = data[same..].iter().position(|&byte| byte != value)?;
    Some(same + at)
}

/// What `BITOP` does with its sources. The last four came with Redis 8.2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    And,
    Or,
    Xor,
    /// Of its only source.
    Not,
    /// What is set in the first source, and in none of the others.
    Diff,
    /// What is set in one of the others, and not in the first source.
    Diff1,
    /// What is set in the first source, and in one of the others.
    AndOr,
    /// What is set in exactly one of them.
    One,
}

impl Operation {
    /// The one with this name, in upper case.
    pub fn named(name: &[u8]) -> Option<Self> {
        Some(match name {
            b"AND" => Self::And,
            b"OR" => Self::Or,
            b"XOR" => Self::Xor,
            b"NOT" => Self::Not,
            b"DIFF" => Self::Diff,
            b"DIFF1" => Self::Diff1,
            b"ANDOR" => Self::AndOr,
            b"ONE" => Self::One,
            _ => return None,
        })
    }
}

/// Combine `sources` into a string that is as long as the longest of them. The others have zeros at their end.
pub fn combine(operation: Operation, sources: &[&[u8]]) -> Vec<u8> {
    let length = sources.iter().map(|source| source.len()).max();
    let length = length.unwrap_or_default();
    let Some((first, others)) = sources.split_first() else {
        return Vec::new();
    };
    let mut result = Vec::with_capacity(length);
    // For `One`: the bits that are in more than one of the sources.
    let mut several = Vec::new();
    for start in (0..length).step_by(BLOCK) {
        let end = length.min(start + BLOCK);
        let first = part(first, start, end);
        let mut others = others.iter().map(|other| part(other, start, end));
        // For three of them the first source comes last.
        let begin = match operation {
            Operation::Diff | Operation::Diff1 | Operation::AndOr => {
                others.next().unwrap_or_default()
            }
            _ => first,
        };
        result.extend_from_slice(begin);
        result.resize(end, 0);
        let block = &mut result[start..];
        match operation {
            Operation::Not => block.iter_mut().for_each(|byte| *byte = !*byte),
            Operation::And => {
                for other in others {
                    with(block, other, |byte, other| byte & other);
                    block[other.len()..].fill(0);
                }
            }
            Operation::Xor => {
                for other in others {
                    with(block, other, |byte, other| byte ^ other);
                }
            }
            Operation::Or | Operation::Diff | Operation::Diff1 | Operation::AndOr => {
                for other in others {
                    with(block, other, |byte, other| byte | other);
                }
            }
            Operation::One => {
                several.clear();
                several.resize(block.len(), 0);
                for other in others {
                    for ((byte, several), &other) in block.iter_mut().zip(&mut several).zip(other) {
                        *several |= *byte & other;
                        *byte = (*byte ^ other) & !*several;
                    }
                }
            }
        }
        match operation {
            Operation::Diff => {
                with(block, first, |others, first| first & !others);
                block[first.len()..].fill(0);
            }
            Operation::Diff1 => with(block, first, |others, first| others & !first),
            Operation::AndOr => {
                with(block, first, |others, first| others & first);
                block[first.len()..].fill(0);
            }
            _ => {}
        }
    }
    result
}

/// What `source` has from `start` to `end`: less if it ends before that, or nothing.
fn part(source: &[u8], start: usize, end: usize) -> &[u8] {
    let end = end.min(source.len());
    source.get(start..end).unwrap_or_default()
}

/// Change each byte of `block` with the one of `other` at the same place, as far as there is one.
fn with(block: &mut [u8], other: &[u8], change: impl Fn(u8, u8) -> u8) {
    for (byte, &other) in block.iter_mut().zip(other) {
        *byte = change(*byte, other);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_env::{Rng as _, SplitMix64};

    /// The same bit by bit, as slow as it is simple.
    fn bit(data: &[u8], at: usize) -> bool {
        data.get(at / 8)
            .is_some_and(|byte| byte & (0x80 >> (at % 8)) != 0)
    }

    /// A string of some length around those that the loops above work with. Long parts of it are all zeros or all
    /// ones, so that there is something to skip.
    fn made_up(dice: &mut SplitMix64, longest: u64) -> Vec<u8> {
        let length = dice.gen_below(longest + 1) as usize;
        let mut data = Vec::with_capacity(length);
        while data.len() < length {
            let run = 1 + dice.gen_below(200) as usize;
            let run = run.min(length - data.len());
            match dice.gen_below(3) {
                0 => data.resize(data.len() + run, 0),
                1 => data.resize(data.len() + run, 0xFF),
                _ => data.extend((0..run).map(|_| dice.next_u64() as u8)),
            }
        }
        data
    }

    #[test]
    fn counting_and_finding_do_what_they_do_bit_by_bit() {
        let mut dice = SplitMix64::new(7);
        for _ in 0..3000 {
            let data = made_up(&mut dice, 300);
            let bits = data.len() * 8;
            let all = (0..bits).filter(|&at| bit(&data, at)).count() as u64;
            assert_eq!(count(&data), all);
            if bits == 0 {
                continue;
            }
            // Also ranges that begin and end in the same byte.
            let first = dice.gen_below(bits as u64) as usize;
            let most = if dice.gen_below(2) == 0 { 12 } else { bits };
            let last = (first + dice.gen_below(most as u64) as usize).min(bits - 1);
            let ones = (first..=last).filter(|&at| bit(&data, at)).count() as u64;
            assert_eq!(count_in(&data, first, last), ones, "{first} {last}");
            for is_set in [false, true] {
                let expected = (first..=last).find(|&at| bit(&data, at) == is_set);
                let found = find(&data, is_set, first, last);
                assert_eq!(found, expected, "{is_set} {first} {last}");
            }
        }
    }

    #[test]
    fn strings_are_combined_as_bit_by_bit() {
        use Operation::{And, AndOr, Diff, Diff1, Not, One, Or, Xor};
        let mut dice = SplitMix64::new(8);
        for round in 0..400 {
            // Some are longer than a block.
            let longest = if round % 20 == 0 { 9000 } else { 40 };
            for operation in [And, Or, Xor, Not, Diff, Diff1, AndOr, One] {
                let count = match operation {
                    Not => 1,
                    Diff | Diff1 | AndOr => 2 + dice.gen_below(3),
                    _ => 1 + dice.gen_below(4),
                };
                let sources: Vec<Vec<u8>> =
                    (0..count).map(|_| made_up(&mut dice, longest)).collect();
                let sources: Vec<&[u8]> = sources.iter().map(Vec::as_slice).collect();
                let lengths: Vec<usize> = sources.iter().map(|source| source.len()).collect();
                let result = combine(operation, &sources);
                assert_eq!(result.len(), *lengths.iter().max().unwrap());
                for at in 0..result.len() * 8 {
                    let first = bit(sources[0], at);
                    let others = sources[1..].iter().filter(|source| bit(source, at)).count();
                    let expected = match operation {
                        And => first && others == sources.len() - 1,
                        Or => first || others > 0,
                        Xor => (usize::from(first) + others) % 2 == 1,
                        Not => !first,
                        Diff => first && others == 0,
                        Diff1 => !first && others > 0,
                        AndOr => first && others > 0,
                        One => usize::from(first) + others == 1,
                    };
                    let is_so = bit(&result, at);
                    assert_eq!(is_so, expected, "{operation:?} of {lengths:?}, bit {at}");
                }
            }
        }
        assert_eq!(combine(Operation::Or, &[]), b"");
        assert_eq!(combine(Operation::Not, &[b""]), b"");
    }
}

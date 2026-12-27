// SPDX-License-Identifier: MIT OR Apache-2.0
//! The name of a member of a collection.

use ironcache_storage::allocated_size;
use std::cmp::Ordering;
use std::fmt;
use std::ops::Deref;

/// A name with at most this many bytes has no allocation of its own. With one more, all names would
/// take 32 bytes instead of 24.
const SHORT: usize = 22;

/// The name of a member of a collection. A short one is kept right here, so that a comparison with it
/// needs nothing else from memory.
#[derive(Clone)]
pub(crate) enum Name<L = Box<[u8]>> {
    /// The name, zeros up to 22 bytes, and how many of them are the name. Two of these compare as the
    /// names do, and that takes three comparisons of 8 bytes.
    Short([u8; SHORT + 1]),
    Long(L),
}

/// A name that somebody compares with many others.
pub(crate) type Sought<'a> = Name<&'a [u8]>;

/// What a name costs in the memory of a collection, besides the place where it is.
pub(crate) fn cost(name: &[u8]) -> usize {
    if name.len() <= SHORT {
        0
    } else {
        allocated_size(name.len())
    }
}

impl<'a> From<&'a [u8]> for Sought<'a> {
    fn from(name: &'a [u8]) -> Self {
        let mut short = [0; SHORT + 1];
        match short[..SHORT].get_mut(..name.len()) {
            Some(bytes) => {
                bytes.copy_from_slice(name);
                short[SHORT] = name.len() as u8;
                Name::Short(short)
            }
            None => Name::Long(name),
        }
    }
}

impl Name {
    pub(crate) fn new(name: &[u8]) -> Self {
        Sought::from(name).to_name()
    }
}

impl Sought<'_> {
    /// The name with its own memory.
    pub(crate) fn to_name(&self) -> Name {
        match self {
            Name::Short(short) => Name::Short(*short),
            Name::Long(name) => Name::Long((*name).into()),
        }
    }
}

impl<L: Deref<Target = [u8]>> Name<L> {
    /// What it costs ([`cost`]).
    pub(crate) fn cost(&self) -> usize {
        cost(self)
    }

    /// Which of the two comes first: the one with the lower byte where they differ, or the shorter one.
    pub(crate) fn compare<M: Deref<Target = [u8]>>(&self, other: &Name<M>) -> Ordering {
        match (self, other) {
            (Name::Short(one), Name::Short(other)) => one.cmp(other),
            _ => self[..].cmp(&other[..]),
        }
    }
}

impl<L: Deref<Target = [u8]>> Deref for Name<L> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Name::Short(short) => &short[..usize::from(short[SHORT])],
            Name::Long(name) => name,
        }
    }
}

impl<L, M> PartialEq<Name<M>> for Name<L>
where
    L: Deref<Target = [u8]>,
    M: Deref<Target = [u8]>,
{
    fn eq(&self, other: &Name<M>) -> bool {
        match (self, other) {
            (Name::Short(one), Name::Short(other)) => one == other,
            (Name::Long(one), Name::Long(other)) => **one == **other,
            _ => false,
        }
    }
}

impl<L, M> PartialOrd<Name<M>> for Name<L>
where
    L: Deref<Target = [u8]>,
    M: Deref<Target = [u8]>,
{
    fn partial_cmp(&self, other: &Name<M>) -> Option<Ordering> {
        Some(self.compare(other))
    }
}

impl<L: Deref<Target = [u8]>> fmt::Debug for Name<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.escape_ascii())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_what_it_was_made_from() {
        assert_eq!(size_of::<Name>(), 24);
        for len in 0..100 {
            let bytes: Vec<u8> = (0..len).map(|i| i ^ 0x80).collect();
            let sought = Sought::from(&bytes[..]);
            let name = sought.to_name();
            assert_eq!((&name[..], &sought[..]), (&bytes[..], &bytes[..]));
            assert_eq!(name.clone(), sought);
            assert_eq!(
                name.cost(),
                if len <= 22 {
                    0
                } else {
                    allocated_size(bytes.len())
                }
            );
        }
        assert_eq!(format!("{:?}", Sought::from(&b"a \x00"[..])), r#""a \x00""#);
    }

    #[test]
    fn names_compare_as_their_bytes_do() {
        // Where they differ, they do so at the beginning, at each 8 bytes, or only in how long they are.
        let mut all: Vec<Vec<u8>> = Vec::new();
        for len in [0, 1, 7, 8, 9, 15, 16, 17, 21, 22, 23, 24, 40] {
            for (at, byte) in [
                (0, 0),
                (0, 1),
                (0, 0xFF),
                (7, 1),
                (8, 1),
                (16, 1),
                (21, 1),
                (22, 1),
            ] {
                let mut name = vec![0; len];
                if let Some(at) = name.get_mut(at) {
                    *at = byte;
                }
                all.push(name);
            }
        }
        for one in &all {
            for other in &all {
                let (name, sought) = (Sought::from(&one[..]).to_name(), Sought::from(&other[..]));
                assert_eq!(name.compare(&sought), one.cmp(other), "{one:?}, {other:?}");
                assert_eq!(name == sought, one == other, "{one:?}, {other:?}");
                assert_eq!(name <= sought, one <= other, "{one:?}, {other:?}");
            }
        }
    }
}

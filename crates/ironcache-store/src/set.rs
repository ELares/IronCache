// SPDX-License-Identifier: MIT OR Apache-2.0
//! A set.
//!
//! `OBJECT ENCODING` calls it what Redis calls it (#40). A set of whole numbers is an `intset`: the
//! numbers in order, 8 bytes each. One with other members is a `listpack`. With more than
//! `set-max-intset-entries` numbers, with more than `set-max-listpack-entries` members of any kind, or
//! with one that is longer than `set-max-listpack-value`, it is a `hashtable`. It never gets back to what
//! it has been before.
//!
//! What it says of itself and what it is are two things. A `hashtable` with a few members is a list of
//! them, as a `listpack` is. Only with more it is a table ([`Rows`]).

use crate::encoding::parse_canonical_i64;
use crate::kvobj::format_i64;
use crate::members::{array_bytes, give_back, make_room, remove_places};
use crate::name::{self, Name};
use crate::rows::Rows;
use crate::waste::Pieces;
use ironcache_storage::{Encoding, EncodingThresholds, ScanCursor, SetValue};
use std::borrow::Cow;
use std::convert::Infallible;
use std::iter;
use std::ops::ControlFlow;

#[derive(Debug, Clone)]
enum Form {
    /// Whole numbers, in order.
    Numbers(Vec<i64>),
    Names(Rows<Name>),
}

/// See the module documentation.
#[derive(Debug, Clone)]
pub struct SetVal {
    form: Form,
    /// Whether it is a `hashtable`.
    is_large: bool,
    /// What those names cost together that have an allocation of their own.
    names: usize,
}

impl Default for SetVal {
    fn default() -> Self {
        SetVal::new()
    }
}

impl SetVal {
    /// A set without members.
    #[must_use]
    pub fn new() -> Self {
        SetVal {
            form: Form::Numbers(Vec::new()),
            is_large: false,
            names: 0,
        }
    }

    /// Free all of it, piece by piece ([`crate::waste`]).
    pub(crate) fn into_pieces(self) -> Pieces {
        match self.form {
            // They are all in one allocation.
            Form::Numbers(_) => Box::new(iter::empty()),
            Form::Names(rows) => rows.into_pieces(Name::cost),
        }
    }

    /// A set with these members. One of them can be there twice.
    pub(crate) fn from_members(members: &[Vec<u8>], t: &EncodingThresholds) -> Self {
        let mut set = SetVal::new();
        let room = |most: usize| members.len().min(most);
        // Most of the time all of them are of the same kind.
        set.form = match members.first() {
            Some(first) if parse_canonical_i64(first).is_none() => {
                Form::Names(Rows::with_room(room(t.set_max_listpack_entries)))
            }
            _ => Form::Numbers(Vec::with_capacity(room(t.set_max_intset_entries))),
        };
        for member in members {
            set.add(member, t);
        }
        set
    }

    /// What it costs besides the value itself. This takes the same time for a set of any size.
    pub(crate) fn bytes(&self) -> usize {
        match &self.form {
            Form::Numbers(numbers) => array_bytes::<i64>(numbers.capacity()),
            Form::Names(rows) => rows.bytes() + self.names,
        }
    }

    /// The same, but with all names counted again.
    pub(crate) fn recounted_bytes(&self) -> usize {
        let names = match &self.form {
            Form::Numbers(_) => 0,
            Form::Names(rows) => rows.iter().map(Name::cost).sum(),
        };
        self.bytes() - self.names + names
    }

    /// The encoding that `OBJECT ENCODING` shows.
    #[must_use]
    pub fn encoding(&self) -> Encoding {
        match &self.form {
            Form::Numbers(_) => Encoding::IntSet,
            Form::Names(_) if self.is_large => Encoding::HashTable,
            Form::Names(_) => Encoding::ListPack,
        }
    }

    /// Be a `hashtable`, whatever the members are. A set that is made again from its members has to be
    /// what it was.
    pub fn force_large_encoding(&mut self) {
        self.force_listpack();
        self.is_large = true;
        if let Form::Names(rows) = &mut self.form {
            rows.fit(true);
        }
    }

    /// Be no `intset` any more, even if all members are numbers.
    pub fn force_listpack(&mut self) {
        if let Form::Numbers(numbers) = &self.form {
            // Whoever asks for this has one more member.
            let mut names = Vec::with_capacity(numbers.len() + 1);
            let mut digits = [0; 20];
            let name = |&number: &i64| Name::new(format_i64(number, &mut digits));
            names.extend(numbers.iter().map(name));
            self.form = Form::Names(Rows::List(names));
        }
    }

    /// Call `f` with every member, until it fails. Nothing is copied. Numbers are in order, and so are the
    /// members of a `listpack`: as they were added.
    pub fn try_each<E>(&self, mut f: impl FnMut(&[u8]) -> Result<(), E>) -> Result<(), E> {
        match &self.form {
            Form::Numbers(numbers) => {
                let mut digits = [0; 20];
                let mut numbers = numbers.iter();
                numbers.try_for_each(|&number| f(format_i64(number, &mut digits)))
            }
            Form::Names(rows) => rows.iter().try_for_each(|name| f(name)),
        }
    }
}

impl SetValue for SetVal {
    fn add(&mut self, member: &[u8], thresholds: &EncodingThresholds) -> bool {
        match &mut self.form {
            Form::Numbers(numbers) => {
                let Some(number) = parse_canonical_i64(member) else {
                    self.force_listpack();
                    return self.add(member, thresholds);
                };
                let Err(at) = numbers.binary_search(&number) else {
                    return false;
                };
                make_room(numbers);
                numbers.insert(at, number);
                if numbers.len() > thresholds.set_max_intset_entries {
                    self.force_large_encoding();
                }
                true
            }
            Form::Names(rows) => {
                let is_new =
                    rows.change(member, |known| known.is_none().then(|| Name::new(member)));
                if is_new {
                    self.names += name::cost(member);
                    self.is_large |= rows.len() > thresholds.set_max_listpack_entries
                        || member.len() > thresholds.set_max_listpack_value;
                    rows.fit(self.is_large);
                }
                is_new
            }
        }
    }

    fn remove(&mut self, member: &[u8]) -> bool {
        match &mut self.form {
            Form::Numbers(numbers) => {
                let place =
                    parse_canonical_i64(member).map(|number| numbers.binary_search(&number));
                let Some(Ok(at)) = place else {
                    return false;
                };
                numbers.remove(at);
                give_back(numbers);
            }
            Form::Names(rows) => {
                if rows.remove(member).is_none() {
                    return false;
                }
                self.names -= name::cost(member);
                rows.fit(self.is_large);
            }
        }
        true
    }

    fn contains(&self, member: &[u8]) -> bool {
        match &self.form {
            Form::Numbers(numbers) => {
                parse_canonical_i64(member).is_some_and(|n| numbers.binary_search(&n).is_ok())
            }
            Form::Names(rows) => rows.find(member).is_some(),
        }
    }

    fn len(&self) -> usize {
        match &self.form {
            Form::Numbers(numbers) => numbers.len(),
            Form::Names(rows) => rows.len(),
        }
    }

    fn each(&self, visit: &mut dyn FnMut(&[u8]) -> ControlFlow<()>) -> ControlFlow<()> {
        let all = self.try_each(|member| match visit(member) {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(()) => Err(()),
        });
        all.map_or(ControlFlow::Break(()), ControlFlow::Continue)
    }

    fn member_at(&self, place: usize) -> Option<Cow<'_, [u8]>> {
        match &self.form {
            Form::Numbers(numbers) => {
                let mut digits = [0; 20];
                let digits = format_i64(*numbers.get(place)?, &mut digits);
                Some(digits.to_vec().into())
            }
            Form::Names(rows) => rows.get(place).map(|name| name[..].into()),
        }
    }

    fn remove_at(&mut self, mut places: Vec<usize>) {
        match &mut self.form {
            Form::Numbers(numbers) => {
                places.sort_unstable();
                remove_places(numbers, &places, |_| {});
            }
            Form::Names(rows) => {
                rows.remove_at(places, |name| self.names -= name.cost());
                rows.fit(self.is_large);
            }
        }
    }

    fn scan(&self, cursor: ScanCursor, count: usize, visit: &mut dyn FnMut(&[u8])) -> ScanCursor {
        match &self.form {
            Form::Numbers(_) => {
                let _: Result<(), Infallible> = self.try_each(|member| {
                    visit(member);
                    Ok(())
                });
                ScanCursor::START
            }
            Form::Names(rows) => rows.scan(cursor, count, |name| visit(name)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::members::{FEW, go_through};
    use ironcache_env::{Rng as _, SplitMix64};

    const T: &EncodingThresholds = &EncodingThresholds::defaults();

    fn set_of(members: &[&str]) -> SetVal {
        let members = members.iter().map(|member| member.as_bytes().to_vec());
        SetVal::from_members(&members.collect::<Vec<_>>(), T)
    }

    fn shown(set: &SetVal) -> String {
        let members = set.members();
        let members = members
            .iter()
            .map(|member| member.escape_ascii().to_string());
        members.collect::<Vec<_>>().join(" ")
    }

    /// What a set has to be: a list of its members.
    #[derive(Default)]
    struct Simple {
        members: Vec<Vec<u8>>,
        /// Whether it has had a member that is no number.
        has_names: bool,
        is_large: bool,
    }

    impl Simple {
        fn place(&self, member: &[u8]) -> Option<usize> {
            self.members.iter().position(|other| other == member)
        }

        fn add(&mut self, member: &[u8], t: &EncodingThresholds) {
            if self.place(member).is_none() {
                self.members.push(member.to_vec());
                self.has_names |= parse_canonical_i64(member).is_none();
                let most = if self.has_names {
                    t.set_max_listpack_entries
                } else {
                    t.set_max_intset_entries
                };
                self.is_large |= self.members.len() > most
                    || (self.has_names && member.len() > t.set_max_listpack_value);
                self.has_names |= self.is_large;
            }
        }

        fn encoding(&self) -> Encoding {
            if self.is_large {
                Encoding::HashTable
            } else if self.has_names {
                Encoding::ListPack
            } else {
                Encoding::IntSet
            }
        }
    }

    /// Both say the same.
    fn compare_answers(set: &SetVal, simple: &mut Simple) {
        let (len, encoding) = (simple.members.len(), simple.encoding());
        assert_eq!((set.len(), set.is_empty()), (len, len == 0));
        assert_eq!(set.encoding(), encoding);
        assert_eq!(set.bytes(), set.recounted_bytes());
        let mut members = set.members();
        // Each number stands for another member.
        let each = (0..len).map(|place| set.member_at(place).unwrap().into_owned());
        assert!(each.eq(members.iter().cloned()));
        assert!(set.member_at(len).is_none() && set.member_at(usize::MAX).is_none());
        match encoding {
            Encoding::HashTable => {
                members.sort_unstable();
                simple.members.sort_unstable();
            }
            Encoding::IntSet => simple
                .members
                .sort_by_key(|member| parse_canonical_i64(member)),
            _ => {}
        }
        assert_eq!(members, simple.members);
        let mut count = 0;
        let all = set.try_each(|_| {
            count += 1;
            if count == 9 { Err(()) } else { Ok(()) }
        });
        assert_eq!((count, all.is_ok()), (len.min(9), len < 9));
    }

    /// The steps of a scan come to everyone once, and a small set is only one step.
    fn check_scan(set: &SetVal, is_large: bool) {
        let mut scanned = Vec::new();
        go_through(ScanCursor::START, |cursor| {
            set.scan(cursor, 10, &mut |member| scanned.push(member.to_vec()))
        });
        let mut members = set.members();
        if !is_large {
            let mut count = 0;
            let next = set.scan(ScanCursor(1 << 40), 1, &mut |_| count += 1);
            assert_eq!((next, count), (ScanCursor::START, set.len()));
            assert_eq!(scanned, members);
        }
        scanned.sort_unstable();
        members.sort_unstable();
        assert_eq!(scanned, members);
    }

    #[test]
    fn it_does_what_a_simple_list_does() {
        let mut few = *T;
        few.set_max_intset_entries = 5;
        (few.set_max_listpack_entries, few.set_max_listpack_value) = (10, 30);
        for (seed, only_numbers, most, t) in [
            (1, true, 700, T),
            (2, false, 300, T),
            (3, true, 300, &few),
            (4, false, 60, &few),
        ] {
            let mut rng = SplitMix64::new(seed);
            let mut below = |end: usize| rng.gen_below(end as u64) as usize;
            let (mut set, mut simple) = (SetVal::new(), Simple::default());
            let (mut lists, mut tables, mut grows) = (0, 0, true);
            for step in 0..8_000 {
                let number = below(2 * most) as i64 - 50;
                let mut name = match below(50) {
                    0 if !only_numbers => format!("a name with more than 22 bytes: {number}"),
                    1..5 if !only_numbers => format!("0{number}"),
                    _ => format!("{number}"),
                }
                .into_bytes();
                let is_added = below(4) < if grows { 3 } else { 1 };
                let len = simple.members.len();
                if !is_added && len > 0 && below(8) > 0 {
                    // Most of the time, one that is there goes.
                    name.clone_from(&simple.members[below(len)]);
                }
                let known = simple.place(&name);
                assert_eq!(set.contains(&name), known.is_some());
                if is_added {
                    assert_eq!(set.add(&name, t), known.is_none());
                    simple.add(&name, t);
                } else {
                    assert_eq!(set.remove(&name), known.is_some());
                    if let Some(at) = known {
                        simple.members.remove(at);
                    }
                }
                if step % 200 == 0 {
                    // Some of them go at once.
                    let goes = |_: &usize| below(30) == 0;
                    let mut places: Vec<usize> = (0..set.len()).filter(goes).collect();
                    let gone = |place: &usize| set.member_at(*place).unwrap().into_owned();
                    let gone: Vec<_> = places.iter().map(gone).collect();
                    simple.members.retain(|member| !gone.contains(member));
                    places.reverse();
                    set.remove_at(places);
                }
                if step % 20 == 0 {
                    check_scan(&set, simple.is_large);
                }
                compare_answers(&set, &mut simple);
                let len = simple.members.len();
                grows = if grows { len < most } else { len == 0 };
                match &set.form {
                    Form::Numbers(numbers) => assert!(numbers.capacity() <= 8.max(4 * len)),
                    Form::Names(Rows::List(list)) => {
                        assert!(!simple.is_large || len <= FEW);
                        assert!(list.capacity() <= 8.max(4 * len));
                        lists += u32::from(simple.is_large);
                    }
                    Form::Names(Rows::Table(_)) => {
                        assert!(simple.is_large && len > FEW / 2);
                        tables += 1;
                    }
                }
                if below(1_000) == 0 {
                    // The members and the encoding are all there is to it.
                    set = SetVal::from_members(&simple.members, t);
                    match simple.encoding() {
                        Encoding::HashTable => set.force_large_encoding(),
                        Encoding::ListPack => set.force_listpack(),
                        _ => {}
                    }
                }
            }
            assert!(lists > 50 && tables > 1_000, "{lists} {tables}");
        }
    }

    #[test]
    fn a_large_set_is_a_list_again_if_nearly_all_go_at_once() {
        let names: Vec<_> = (0..200).map(|i| format!("m{i}").into_bytes()).collect();
        let mut set = SetVal::from_members(&names, T);
        for (goes, is_list) in [(183, false), (1, true)] {
            set.remove_at((0..goes).collect());
            assert_eq!(matches!(set.form, Form::Names(Rows::List(_))), is_list);
            assert_eq!(set.encoding(), Encoding::HashTable);
            assert_eq!(set.bytes(), set.recounted_bytes());
        }
        assert_eq!(set.len(), 16);
    }

    #[test]
    fn a_set_of_numbers_is_in_order_until_it_is_something_else() {
        let mut set = set_of(&["3", "-1", "20", "3", "9223372036854775807"]);
        assert_eq!(shown(&set), "-1 3 20 9223372036854775807");
        assert_eq!(set.encoding(), Encoding::IntSet);
        // 03 is no number. From now on, new members come last.
        assert!(set.add(b"03", T) && set.add(b"2", T) && !set.add(b"3", T));
        assert_eq!(shown(&set), "-1 3 20 9223372036854775807 03 2");
        assert_eq!(set.encoding(), Encoding::ListPack);
        assert!(set.remove(b"03") && set.remove(b"3") && !set.remove(b"3"));
        assert_eq!(shown(&set), "-1 20 9223372036854775807 2");
        assert_eq!(set.encoding(), Encoding::ListPack);
        for no_number in ["", "+7", "07", "-0", "7 ", "9223372036854775808"] {
            let set = set_of(&["7", no_number]);
            assert_eq!((set.len(), set.encoding()), (2, Encoding::ListPack));
        }
    }

    #[test]
    fn a_set_becomes_a_hashtable_at_the_limits_of_redis() {
        for (count, name, encoding) in [
            (512, "", Encoding::IntSet),
            (513, "", Encoding::HashTable),
            (128, "m", Encoding::ListPack),
            (129, "m", Encoding::HashTable),
        ] {
            let members: Vec<_> = (0..count)
                .map(|i| format!("{name}{i}").into_bytes())
                .collect();
            let set = SetVal::from_members(&members, T);
            assert_eq!((set.len(), set.encoding()), (count, encoding), "{name}");
        }
        // More numbers than an intset may have are a hashtable, even if a listpack could have as many.
        let few = EncodingThresholds {
            set_max_intset_entries: 2,
            ..*T
        };
        let members = ["1", "2", "3"].map(|member| member.as_bytes().to_vec());
        assert_eq!(
            SetVal::from_members(&members, &few).encoding(),
            Encoding::HashTable
        );

        let long = [b'q'; 65];
        for (len, encoding) in [(64, Encoding::ListPack), (65, Encoding::HashTable)] {
            let mut set = set_of(&["1"]);
            assert!(set.add(&long[..len], T));
            assert_eq!(set.encoding(), encoding);
            // It stays what it is without that member, too.
            assert!(set.remove(&long[..len]));
            assert_eq!((shown(&set), set.encoding()), ("1".to_owned(), encoding));
        }
    }

    #[test]
    fn a_small_set_takes_little_memory() {
        // 8 bytes for each number.
        assert_eq!(set_of(&["1", "2", "3"]).bytes(), 32);
        // 24 bytes for each name (the allocator hands out 48 and 80, not 72), and a name with more than 22
        // bytes has an allocation of its own.
        assert_eq!(set_of(&["a", "b"]).bytes(), 48);
        assert_eq!(set_of(&["a", "b", "a name with 22 bytes.."]).bytes(), 80);
        assert_eq!(
            set_of(&["a", "b", "a name with 23 bytes..."]).bytes(),
            80 + 32
        );
        // With one member after the other, the room doubles.
        for (name, bytes) in [("", [8, 16, 32, 32, 64]), ("m", [32, 48, 96, 96, 192])] {
            let mut set = SetVal::new();
            for (number, bytes) in bytes.into_iter().enumerate() {
                set.add(format!("{name}{number}").as_bytes(), T);
                assert_eq!(set.bytes(), bytes);
            }
        }
        // It gives back what it does not need any more.
        for (name, bytes) in [("", 8 * 8), ("m", 8 * 24)] {
            let mut set = SetVal::new();
            for number in 0..100 {
                set.add(format!("{name}{number}").as_bytes(), T);
            }
            for number in 0..98 {
                assert!(set.remove(format!("{name}{number}").as_bytes()));
            }
            assert_eq!(set.bytes(), bytes);
        }
        // One long member makes it a hashtable, but no larger.
        let long = "q".repeat(100);
        let set = set_of(&["a", &long]);
        assert_eq!(
            (set.bytes(), set.encoding()),
            (48 + 112, Encoding::HashTable)
        );
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A hash: fields with their values, and some of the fields may have a deadline.
//!
//! `OBJECT ENCODING` calls it what Redis calls it (#40): a `listpack`, or a `listpackex` if a field has a
//! deadline. With more than `hash-max-listpack-entries` fields, or with a field or a value that is longer
//! than `hash-max-listpack-value`, it is a `hashtable`, and it never gets back.
//!
//! What it says of itself and what it is are two things. A `hashtable` with a few fields is a list of them,
//! as a `listpack` is. Only with more it is a table ([`Rows`]). So a small hash with one long value does
//! not take more memory than one without.

use crate::hash::HashMap;
use crate::name::Name;
use crate::rows::Rows;
use ironcache_storage::{
    Encoding, EncodingThresholds, HashValue, ScanCursor, UnixMillis, allocated_size,
};
use std::convert::Infallible;

/// A value is kept as a name is: a short one has no allocation of its own.
type Value = Name;

/// The deadlines of the fields that have one.
#[derive(Debug, Clone)]
struct Deadlines {
    of: HashMap<Box<[u8]>, UnixMillis>,
    /// No deadline is earlier than this. Every command on the hash asks for expired fields first,
    /// and until this moment has come there are none, however many deadlines there are. It can be
    /// too early (the field it belonged to may be gone or have a later deadline by now), and is
    /// put right when the deadlines are looked through.
    earliest: UnixMillis,
}

/// See the module documentation.
#[derive(Debug, Clone)]
pub struct HashVal {
    rows: Rows<(Name, Value)>,
    /// Whether it is a `hashtable`.
    is_large: bool,
    /// `None` while no field has a deadline.
    deadlines: Option<Box<Deadlines>>,
    /// What those names and values cost together that have an allocation of their own, and the names in
    /// `deadlines`.
    boxes: usize,
}

impl Default for HashVal {
    fn default() -> Self {
        HashVal::new()
    }
}

impl HashVal {
    /// A hash without fields.
    #[must_use]
    pub fn new() -> Self {
        HashVal {
            rows: Rows::with_room(0),
            is_large: false,
            deadlines: None,
            boxes: 0,
        }
    }

    /// A hash with these fields. If one is there twice, it has the last value.
    pub(crate) fn from_pairs(pairs: &[(Vec<u8>, Vec<u8>)], t: &EncodingThresholds) -> Self {
        let mut hash = HashVal::new();
        hash.rows = Rows::with_room(pairs.len().min(t.hash_max_listpack_entries));
        for (field, value) in pairs {
            hash.set(field, value, t);
        }
        hash
    }

    /// What it costs besides the value itself. This takes the same time for a hash of any size.
    pub(crate) fn bytes(&self) -> usize {
        let deadlines = self.deadlines.as_ref().map_or(0, |deadlines| {
            allocated_size(size_of::<Deadlines>()) + allocated_size(deadlines.of.allocation_size())
        });
        self.rows.bytes() + deadlines + self.boxes
    }

    /// The same, but with all names and values counted again.
    pub(crate) fn recounted_bytes(&self) -> usize {
        let fields = self.rows.iter();
        let fields: usize = fields
            .map(|(field, value)| field.cost() + value.cost())
            .sum();
        let names = self
            .deadlines()
            .map(|(field, _)| allocated_size(field.len()));
        self.bytes() - self.boxes + fields + names.sum::<usize>()
    }

    /// The encoding that `OBJECT ENCODING` shows.
    #[must_use]
    pub fn encoding(&self) -> Encoding {
        match &self.deadlines {
            _ if self.is_large => Encoding::HashTable,
            Some(_) => Encoding::ListPackEx,
            None => Encoding::ListPack,
        }
    }

    /// Be a `hashtable`, whatever the fields are. A hash that is made again from its fields has to be
    /// what it was.
    pub fn force_large_encoding(&mut self) {
        self.is_large = true;
        self.rows.fit(true);
    }

    /// Call `f` with every field and its value, until it fails. Nothing is copied. The fields of a
    /// `listpack` are in the order in which they were added.
    pub fn try_each<E>(&self, mut f: impl FnMut(&[u8], &[u8]) -> Result<(), E>) -> Result<(), E> {
        self.rows
            .iter()
            .try_for_each(|(field, value)| f(field, value))
    }

    /// The fields that have a deadline, in no particular order.
    pub fn deadlines(&self) -> impl Iterator<Item = (&[u8], UnixMillis)> {
        let deadlines = self.deadlines.iter().flat_map(|deadlines| &deadlines.of);
        deadlines.map(|(field, deadline)| (&**field, *deadline))
    }

    /// Give a field this value, and add it if it is not there yet. If it is, and `replaces` is false,
    /// nothing changes. This says whether the field is new.
    fn put(&mut self, field: &[u8], value: &[u8], replaces: bool, t: &EncodingThresholds) -> bool {
        let boxes = &mut self.boxes;
        let is_new = self.rows.change(field, |known| {
            let Some((_, old)) = known else {
                let new = (Name::new(field), Name::new(value));
                *boxes += new.0.cost() + new.1.cost();
                return Some(new);
            };
            if replaces {
                let new = Name::new(value);
                *boxes = *boxes + new.cost() - old.cost();
                *old = new;
            }
            None
        });
        if is_new || replaces {
            self.is_large |= self.rows.len() > t.hash_max_listpack_entries
                || field.len().max(value.len()) > t.hash_max_listpack_value;
            self.rows.fit(self.is_large);
        }
        is_new
    }

    /// A copy of something of every field.
    fn copy<T>(&self, mut of: impl FnMut(&[u8], &[u8]) -> T) -> Vec<T> {
        let mut all = Vec::with_capacity(self.len());
        let _: Result<(), Infallible> = self.try_each(|field, value| {
            all.push(of(field, value));
            Ok(())
        });
        all
    }
}

impl HashValue for HashVal {
    fn set(&mut self, field: &[u8], value: &[u8], thresholds: &EncodingThresholds) -> bool {
        self.put(field, value, true, thresholds)
    }

    fn set_nx(&mut self, field: &[u8], value: &[u8], thresholds: &EncodingThresholds) -> bool {
        self.put(field, value, false, thresholds)
    }

    fn get(&self, field: &[u8]) -> Option<&[u8]> {
        let (_, value) = self.rows.find(field)?;
        Some(value)
    }

    fn del(&mut self, field: &[u8]) -> bool {
        let Some((name, value)) = self.rows.remove(field) else {
            return false;
        };
        self.boxes -= name.cost() + value.cost();
        self.rows.fit(self.is_large);
        self.persist_field(field);
        true
    }

    fn contains(&self, field: &[u8]) -> bool {
        self.rows.find(field).is_some()
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    fn fields(&self) -> Vec<Vec<u8>> {
        self.copy(|field, _| field.to_vec())
    }

    fn values(&self) -> Vec<Vec<u8>> {
        self.copy(|_, value| value.to_vec())
    }

    fn pairs(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.copy(|field, value| (field.to_vec(), value.to_vec()))
    }

    fn field_at(&self, place: usize) -> Option<(&[u8], &[u8])> {
        let (field, value) = self.rows.get(place)?;
        Some((field, value))
    }

    fn scan(
        &self,
        cursor: ScanCursor,
        count: usize,
        visit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> ScanCursor {
        self.rows
            .scan(cursor, count, |(field, value)| visit(field, value))
    }

    fn field_ttl(&self, field: &[u8]) -> Option<UnixMillis> {
        self.deadlines.as_ref()?.of.get(field).copied()
    }

    fn set_field_ttl(&mut self, field: &[u8], deadline: UnixMillis) {
        let deadlines = self.deadlines.get_or_insert_with(|| {
            Box::new(Deadlines {
                of: HashMap::default(),
                earliest: deadline,
            })
        });
        deadlines.earliest = deadlines.earliest.min(deadline);
        if deadlines.of.insert(field.into(), deadline).is_none() {
            self.boxes += allocated_size(field.len());
        }
    }

    fn persist_field(&mut self, field: &[u8]) -> bool {
        let Some(deadlines) = &mut self.deadlines else {
            return false;
        };
        let had_one = deadlines.of.remove(field).is_some();
        if had_one {
            self.boxes -= allocated_size(field.len());
        }
        if deadlines.of.is_empty() {
            self.deadlines = None;
        }
        had_one
    }

    fn may_have_expired(&self, now: UnixMillis) -> bool {
        let deadlines = self.deadlines.as_ref();
        deadlines.is_some_and(|deadlines| deadlines.earliest <= now)
    }

    fn has_field_ttls(&self) -> bool {
        self.deadlines.is_some()
    }

    fn field_ttl_pairs(&self) -> Vec<(Vec<u8>, UnixMillis)> {
        let pairs = self
            .deadlines()
            .map(|(field, deadline)| (field.to_vec(), deadline));
        let mut pairs: Vec<_> = pairs.collect();
        // The same hash always gives the same.
        pairs.sort_unstable();
        pairs
    }

    fn reap_expired_fields(&mut self, now: UnixMillis) -> Vec<Vec<u8>> {
        let deadlines = self.deadlines.as_mut();
        let Some(deadlines) = deadlines.filter(|deadlines| deadlines.earliest <= now) else {
            return Vec::new();
        };
        let mut expired: Vec<Vec<u8>> = Vec::new();
        deadlines.earliest = UnixMillis(u64::MAX);
        for (field, &deadline) in &deadlines.of {
            if deadline <= now {
                expired.push(field.to_vec());
            } else {
                deadlines.earliest = deadlines.earliest.min(deadline);
            }
        }
        for field in &expired {
            self.del(field);
        }
        expired
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::members::{FEW, go_through};
    use ironcache_env::{Rng as _, SplitMix64};

    const T: &EncodingThresholds = &EncodingThresholds::defaults();

    fn hash_of(pairs: &[(&str, &str)]) -> HashVal {
        let bytes = |text: &str| text.as_bytes().to_vec();
        let pairs = pairs
            .iter()
            .map(|(field, value)| (bytes(field), bytes(value)));
        HashVal::from_pairs(&pairs.collect::<Vec<_>>(), T)
    }

    fn shown(hash: &HashVal) -> String {
        let pair = |field: &[u8], value: &[u8]| {
            format!("{}={}", field.escape_ascii(), value.escape_ascii())
        };
        hash.copy(pair).join(" ")
    }

    /// What a hash has to be: a list of its fields, with the value and the deadline of each.
    #[derive(Default)]
    struct Simple {
        fields: Vec<(Vec<u8>, Vec<u8>, Option<UnixMillis>)>,
        is_large: bool,
    }

    impl Simple {
        fn place(&self, field: &[u8]) -> Option<usize> {
            self.fields.iter().position(|(other, ..)| other == field)
        }

        fn put(&mut self, field: &[u8], value: &[u8], replaces: bool, t: &EncodingThresholds) {
            match self.place(field) {
                Some(_) if !replaces => return,
                Some(at) => self.fields[at].1 = value.to_vec(),
                None => self.fields.push((field.to_vec(), value.to_vec(), None)),
            }
            self.is_large |= self.fields.len() > t.hash_max_listpack_entries
                || field.len().max(value.len()) > t.hash_max_listpack_value;
        }

        fn deadlines(&self) -> Vec<(Vec<u8>, UnixMillis)> {
            let fields = self.fields.iter();
            let all = fields.filter_map(|(field, _, deadline)| Some((field.clone(), (*deadline)?)));
            let mut all: Vec<_> = all.collect();
            all.sort_unstable();
            all
        }

        /// Take out the fields whose deadline is over.
        fn expire(&mut self, now: UnixMillis) -> Vec<Vec<u8>> {
            let is_over = |deadline: Option<UnixMillis>| deadline.is_some_and(|d| d <= now);
            let over = self.fields.iter().filter(|field| is_over(field.2));
            let mut over: Vec<_> = over.map(|(field, ..)| field.clone()).collect();
            over.sort_unstable();
            self.fields.retain(|field| !is_over(field.2));
            over
        }
    }

    /// Change both in the same way, and compare what they say about it.
    fn change(
        below: &mut impl FnMut(usize) -> usize,
        hash: &mut HashVal,
        simple: &mut Simple,
        (step, most, grows): (usize, usize, bool),
        t: &EncodingThresholds,
    ) {
        let number = below(2 * most);
        let mut field = match number % 7 {
            0 => format!("a name with more than 22 bytes: {number}"),
            _ => format!("{number}"),
        }
        .into_bytes();
        let (what, len) = (below(if grows { 16 } else { 8 }), simple.fields.len());
        if what < 6 && len > 0 && below(8) > 0 {
            // Most of the time, this is about a field that is there.
            field.clone_from(&simple.fields[below(len)].0);
        }
        let value = vec![b'v'; below(36)];
        let known = simple.place(&field);
        let old = known.map(|at| &simple.fields[at]);
        let (old_value, old_deadline) = (old.map(|old| &old.1[..]), old.and_then(|old| old.2));
        assert_eq!(hash.get(&field), old_value);
        assert_eq!(hash.contains(&field), old_value.is_some());
        assert_eq!(hash.strlen(&field), old_value.map_or(0, <[u8]>::len));
        assert_eq!(hash.field_ttl(&field), old_deadline);
        match what {
            0..=3 => {
                assert_eq!(hash.del(&field), known.is_some());
                if let Some(at) = known {
                    simple.fields.remove(at);
                }
            }
            4 => {
                let deadline = UnixMillis((step + below(3_000)) as u64);
                if let Some(at) = known {
                    hash.set_field_ttl(&field, deadline);
                    simple.fields[at].2 = Some(deadline);
                }
            }
            5 => {
                assert_eq!(hash.persist_field(&field), old_deadline.is_some());
                if let Some(at) = known {
                    simple.fields[at].2 = None;
                }
            }
            6 => {
                assert_eq!(hash.set_nx(&field, &value, t), known.is_none());
                simple.put(&field, &value, false, t);
            }
            _ => {
                assert_eq!(hash.set(&field, &value, t), known.is_none());
                simple.put(&field, &value, true, t);
            }
        }
        if below(3) == 0 {
            let now = UnixMillis(step as u64);
            let mut expired = hash.reap_expired_fields(now);
            expired.sort_unstable();
            assert_eq!(expired, simple.expire(now));
            assert!(!hash.may_have_expired(now));
        }
    }

    /// Both say the same.
    fn compare_answers(hash: &HashVal, simple: &Simple) {
        let (len, is_large) = (simple.fields.len(), simple.is_large);
        assert_eq!((hash.len(), hash.is_empty()), (len, len == 0));
        assert_eq!(hash.bytes(), hash.recounted_bytes());
        let deadlines = simple.deadlines();
        assert_eq!(hash.has_field_ttls(), !deadlines.is_empty());
        // It says so if a field's time is up.
        for (_, deadline) in &deadlines {
            assert!(hash.may_have_expired(*deadline));
        }
        assert_eq!(hash.field_ttl_pairs(), deadlines);
        let encoding = match deadlines.len() {
            _ if is_large => Encoding::HashTable,
            0 => Encoding::ListPack,
            _ => Encoding::ListPackEx,
        };
        assert_eq!(hash.encoding(), encoding);

        let mut pairs = hash.pairs();
        assert!(pairs.iter().map(|(field, _)| field).eq(&hash.fields()));
        assert!(pairs.iter().map(|(_, value)| value).eq(&hash.values()));
        // Each number stands for another field.
        let each = (0..len).map(|place| hash.field_at(place).unwrap());
        assert!(each.eq(pairs.iter().map(|(field, value)| (&field[..], &value[..]))));
        assert!(hash.field_at(len).is_none() && hash.field_at(usize::MAX).is_none());
        let mut expected: Vec<_> = simple
            .fields
            .iter()
            .map(|f| (f.0.clone(), f.1.clone()))
            .collect();
        if is_large {
            pairs.sort_unstable();
            expected.sort_unstable();
        }
        assert_eq!(pairs, expected);
        let mut count = 0;
        let all = hash.try_each(|_, _| {
            count += 1;
            if count == 9 { Err(()) } else { Ok(()) }
        });
        assert_eq!((count, all.is_ok()), (len.min(9), len < 9));
    }

    /// The steps of a scan come to every field once, and a small hash is only one step.
    fn check_scan(hash: &HashVal, is_large: bool) {
        let mut scanned = Vec::new();
        go_through(ScanCursor::START, |cursor| {
            hash.scan(cursor, 10, &mut |field, value| {
                scanned.push((field.to_vec(), value.to_vec()));
            })
        });
        let mut pairs = hash.pairs();
        if !is_large {
            let mut count = 0;
            let next = hash.scan(ScanCursor(1 << 40), 1, &mut |_, _| count += 1);
            assert_eq!((next, count), (ScanCursor::START, hash.len()));
            assert_eq!(scanned, pairs);
        }
        scanned.sort_unstable();
        pairs.sort_unstable();
        assert_eq!(scanned, pairs);
    }

    #[test]
    fn it_does_what_a_simple_list_does() {
        let mut few = *T;
        (few.hash_max_listpack_entries, few.hash_max_listpack_value) = (10, 30);
        for (seed, most, t) in [(1, 700, T), (2, 60, &few), (3, 300, &few)] {
            let mut rng = SplitMix64::new(seed);
            let mut below = |end: usize| rng.gen_below(end as u64) as usize;
            let (mut hash, mut simple) = (HashVal::new(), Simple::default());
            let (mut lists, mut tables, mut grows) = (0, 0, true);
            for step in 0..8_000 {
                change(&mut below, &mut hash, &mut simple, (step, most, grows), t);
                compare_answers(&hash, &simple);
                if step % 20 == 0 {
                    check_scan(&hash, simple.is_large);
                }
                let len = simple.fields.len();
                grows = if grows { len < most } else { len == 0 };
                match &hash.rows {
                    Rows::List(list) => {
                        assert!(!simple.is_large || len <= FEW);
                        assert!(list.capacity() <= 8.max(4 * len));
                        lists += u32::from(simple.is_large);
                    }
                    Rows::Table(_) => {
                        assert!(simple.is_large && len > FEW / 2);
                        tables += 1;
                    }
                }
                if below(1_000) == 0 {
                    // The fields, their deadlines and the encoding are all there is to it.
                    let mut copy = HashVal::from_pairs(&hash.pairs(), t);
                    if simple.is_large {
                        copy.force_large_encoding();
                    }
                    for (field, deadline) in hash.field_ttl_pairs() {
                        copy.set_field_ttl(&field, deadline);
                    }
                    hash = copy;
                }
            }
            assert!(lists > 100 && tables > 1_000, "{lists} {tables}");
        }
    }

    #[test]
    fn a_small_hash_is_in_the_order_in_which_it_was_filled() {
        let mut hash = hash_of(&[("b", "1"), ("a", "2"), ("c", ""), ("b", "3")]);
        assert_eq!(shown(&hash), "b=3 a=2 c=");
        assert!(!hash.set(b"a", b"4", T) && hash.set(b"d", b"5", T) && hash.del(b"b"));
        assert!(!hash.set_nx(b"a", b"6", T) && hash.set_nx(b"b", b"7", T));
        assert_eq!(shown(&hash), "a=4 c= d=5 b=7");
        assert_eq!((hash.get(b"c"), hash.get(b"e")), (Some(&b""[..]), None));
    }

    #[test]
    fn a_hash_becomes_a_hashtable_at_the_limits_of_redis() {
        let mut hash = HashVal::new();
        for number in 0..=512 {
            assert_eq!(hash.encoding(), Encoding::ListPack, "{number} fields");
            hash.set(format!("{number}").as_bytes(), b"", T);
            if number == 100 {
                // One with fewer fields can be told to be one.
                let mut told = hash.clone();
                told.force_large_encoding();
                assert_eq!(told.encoding(), Encoding::HashTable);
                assert!(matches!(
                    (&hash.rows, &told.rows),
                    (Rows::List(_), Rows::Table(_))
                ));
            }
        }
        assert_eq!(hash.encoding(), Encoding::HashTable);

        let long = "q".repeat(65);
        for (len, encoding) in [(64, Encoding::ListPack), (65, Encoding::HashTable)] {
            let long = &long[..len];
            let mut with_field = hash_of(&[("x", "1"), (long, "2")]);
            assert_eq!(with_field.encoding(), encoding);
            // It stays what it is without that field, too.
            assert!(with_field.del(long.as_bytes()));
            assert_eq!(
                (shown(&with_field), with_field.encoding()),
                ("x=1".to_owned(), encoding)
            );
            // Another value for a field that is there counts as well, but not one that is not taken.
            let mut with_value = hash_of(&[("x", "1")]);
            assert!(!with_value.set_nx(b"x", long.as_bytes(), T));
            assert_eq!(with_value.encoding(), Encoding::ListPack);
            assert!(!with_value.set(b"x", long.as_bytes(), T));
            assert_eq!(with_value.encoding(), encoding);
        }
    }

    #[test]
    fn a_deadline_goes_with_its_field() {
        let mut hash = hash_of(&[("a", "1"), ("b", "2"), ("c", "3")]);
        assert!(!hash.has_field_ttls() && !hash.may_have_expired(UnixMillis(u64::MAX)));
        assert!(!hash.persist_field(b"a"));
        hash.set_field_ttl(b"a", UnixMillis(100));
        hash.set_field_ttl(b"b", UnixMillis(50));
        assert_eq!(hash.encoding(), Encoding::ListPackEx);
        assert_eq!(hash.field_ttl(b"a"), Some(UnixMillis(100)));
        assert_eq!(hash.field_ttl(b"c"), None);
        assert!(!hash.may_have_expired(UnixMillis(49)) && hash.may_have_expired(UnixMillis(50)));

        // Without its deadline the field stays.
        assert!(hash.persist_field(b"a") && hash.contains(b"a"));
        assert_eq!((hash.field_ttl(b"a"), hash.has_field_ttls()), (None, true));

        // With its moment it goes, and the last deadline with it.
        assert!(hash.reap_expired_fields(UnixMillis(49)).is_empty());
        assert_eq!(hash.reap_expired_fields(UnixMillis(50)), [b"b"]);
        assert_eq!(
            (shown(&hash), hash.has_field_ttls()),
            ("a=1 c=3".to_owned(), false)
        );
        assert_eq!(
            (hash.field_ttl(b"b"), hash.encoding()),
            (None, Encoding::ListPack)
        );

        // A field that is removed takes its deadline with it.
        hash.set_field_ttl(b"a", UnixMillis(200));
        assert!(hash.del(b"a") && !hash.has_field_ttls());
    }

    #[test]
    fn a_small_hash_takes_little_memory() {
        // 48 bytes for each field with its value. A name or a value with more than 22 bytes has an
        // allocation of its own.
        assert_eq!(hash_of(&[("a", "1"), ("b", "2")]).bytes(), 96);
        let hash = hash_of(&[
            ("a", "a value with 22 bytes."),
            ("b", "a value with 23 bytes.."),
        ]);
        assert_eq!(hash.bytes(), 96 + 32);
        // One long value makes it a hashtable, but no larger.
        let hash = hash_of(&[("a", &"q".repeat(100)), ("b", "2")]);
        assert_eq!(
            (hash.bytes(), hash.encoding()),
            (96 + 112, Encoding::HashTable)
        );
        // With one field after the other, the room doubles.
        let mut hash = HashVal::new();
        for (number, room) in [1, 2, 4, 4, 8].into_iter().enumerate() {
            hash.set(format!("{number}").as_bytes(), b"", T);
            assert_eq!(hash.bytes(), room * 48);
        }
        // It gives back what it does not need any more.
        for number in 5..100 {
            hash.set(format!("{number}").as_bytes(), b"", T);
        }
        for number in 0..98 {
            hash.del(format!("{number}").as_bytes());
        }
        assert_eq!(hash.bytes(), 8 * 48);
    }
}

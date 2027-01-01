// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a few elements of a large collection are now. That is for somebody who has a copy of all the others already, so that
//! one new field of a hash does not cost as much as the whole hash.
//!
//! ## The layout
//!
//! A part begins like the record of the key ([`crate::kvcodec`]), up to the value. After that comes the number of elements that
//! the whole collection has, as a u32 (or [`NOT_SAID`]), and a time as a u64. The fields of a hash whose time was up by then do
//! not count: maybe only one side has removed them so far. The rest is one element after the other, up to the end:
//!
//! | element | what it says |
//! |---|---|
//! | `[name]` `[0]` | it is gone |
//! | `[name]` `[1]` `[value]` | a field of a hash |
//! | `[name]` `[2]` `[value]` `[deadline u64]` | a field with a deadline |
//! | `[name]` `[1]` | a member of a set |
//! | `[name]` `[1]` `[score f64]` | a member of a sorted set |
//!
//! ## A part that does not fit
//!
//! If the copy is not what the other side thinks it is, the part can't make it right. Mostly that shows: there is no such
//! collection, or it does not have that many elements afterwards. Then [`Part::apply`] says so, and somebody has to ask for all
//! of it. That should only happen if a key has been left out on one side because its time was up, but by the clock of the other
//! one it was not.

use std::io;

use ironcache_storage::{
    AccountingHook, DataType, Encoding, EncodingThresholds, EvictionHook, HashValue as _,
    SetValue as _, UnixMillis, ZSetValue as _,
};
use ironcache_store::kvobj::CollVal;
use ironcache_store::{Entry, ShardStore};

use crate::kvcodec::{RecordHead, RecordSource, put_bytes, take_score, write_head};

/// This part does not say how many elements there are, because the copy may still lack some that have changed meanwhile.
const NOT_SAID: u32 = u32::MAX;

// What an element is now.
const GONE: u8 = 0;
const THERE: u8 = 1;
const WITH_DEADLINE: u8 = 2;

/// Add to `out` what the elements with these `names` are now in the collection `entry`. If there is a time `now`, whoever gets
/// this has all other elements as they are now, too, so it can see whether it has as many of them.
///
/// # Errors
///
/// If this is no hash, no set and no sorted set, or if a string in it is longer than 4 GiB.
pub(crate) fn write<'n>(
    out: &mut Vec<u8>,
    entry: &Entry,
    names: impl Iterator<Item = &'n [u8]>,
    now: Option<UnixMillis>,
) -> io::Result<()> {
    let value = entry.as_coll_val().ok_or_else(no_parts)?;
    write_head(out, entry)?;
    let count = now.and_then(|now| u32::try_from(count(value, now)).ok());
    out.extend_from_slice(&count.unwrap_or(NOT_SAID).to_le_bytes());
    out.extend_from_slice(&now.map_or(0, |UnixMillis(now)| now).to_le_bytes());
    let (mut are_some_gone, mut are_some_there) = (false, false);
    for name in names {
        let is_there = write_element(out, value, name)?;
        are_some_gone |= !is_there;
        are_some_there |= is_there;
    }
    if are_some_gone && !are_some_there {
        // Maybe these are all that the copy has, and what is here now comes a moment later. A collection without elements does
        // not stay, so it gets one that it can keep.
        let one = match value {
            CollVal::Hash(hash) => hash.field_at(0).map(|(name, _)| name.into()),
            CollVal::Set(set) => set.member_at(0),
            CollVal::ZSet(zset) => zset.member_at(0).map(|(name, _)| name.into()),
            CollVal::List(_) => None,
        };
        if let Some(name) = one {
            write_element(out, value, &name)?;
        }
    }
    Ok(())
}

/// Add what this one is now. Returns whether it is there.
fn write_element(out: &mut Vec<u8>, value: &CollVal, name: &[u8]) -> io::Result<bool> {
    put_bytes(out, name)?;
    let is_there = match value {
        CollVal::Hash(hash) => match (hash.get(name), hash.field_ttl(name)) {
            (None, _) => false,
            (Some(value), None) => {
                out.push(THERE);
                put_bytes(out, value)?;
                true
            }
            (Some(value), Some(UnixMillis(deadline))) => {
                out.push(WITH_DEADLINE);
                put_bytes(out, value)?;
                out.extend_from_slice(&deadline.to_le_bytes());
                true
            }
        },
        CollVal::Set(set) => {
            let is_there = set.contains(name);
            if is_there {
                out.push(THERE);
            }
            is_there
        }
        CollVal::ZSet(zset) => {
            let score = zset.score(name);
            if let Some(score) = score {
                out.push(THERE);
                out.extend_from_slice(&score.to_le_bytes());
            }
            score.is_some()
        }
        CollVal::List(_) => return Err(no_parts()),
    };
    if !is_there {
        out.push(GONE);
    }
    Ok(is_there)
}

/// How many elements it has, without the fields whose time is up.
fn count(value: &CollVal, now: UnixMillis) -> usize {
    match value {
        CollVal::Hash(hash) => hash.len() - hash.count_expired(now),
        other => other.len(),
    }
}

fn no_parts() -> io::Error {
    let why = "only hashes, sets and sorted sets can be passed on in parts";
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

/// What a few elements of a collection are now.
#[derive(Debug)]
pub struct Part {
    head: RecordHead,
    kind: DataType,
    /// How many elements the collection has at this time ([`count`]), if this says so.
    count: Option<(u32, UnixMillis)>,
    /// One after the other. All of them can be read.
    elements: Box<[u8]>,
}

/// What an element is now, if it is still there.
enum Element<'a> {
    /// The value of a field, and its deadline.
    Field(&'a [u8], Option<UnixMillis>),
    Member,
    Score(f64),
}

impl Part {
    /// The part that `bytes` are. `None` if this version does not know such a part, or if it is cut off.
    pub(crate) fn read(mut bytes: &[u8]) -> Option<Self> {
        let head = RecordHead::read(&mut bytes)?;
        let kind = head.data_type()?;
        let (count, now) = (bytes.take_u32()?, UnixMillis(bytes.take_u64()?));
        let mut rest = bytes;
        while !rest.is_empty() {
            take_element(&mut rest, kind)?;
        }
        Some(Part {
            head,
            kind,
            count: (count != NOT_SAID).then_some((count, now)),
            elements: bytes.into(),
        })
    }

    /// The key of the collection.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.head.key
    }

    /// Do this to the copy of the collection in the database `db` of `store`. `false`: there is none, or it is not the same as the
    /// other one now.
    pub fn apply<E: EvictionHook, A: AccountingHook>(
        &self,
        store: &mut ShardStore<E, A>,
        db: u32,
    ) -> bool {
        store.change_object(db, self.key(), self.head.expire_at, |value| {
            value.data_type() == self.kind && {
                self.change(value);
                let has = |(all, now)| count(value, now) == all as usize;
                self.count.is_none_or(has)
            }
        })
    }

    fn change(&self, value: &mut CollVal) {
        // It gets the form that it has there ([`crate::kvcodec`]), whatever this server would choose.
        let limits = &EncodingThresholds::unlimited();
        match (&mut *value, self.head.encoding()) {
            (CollVal::Hash(hash), Encoding::HashTable) => hash.force_large_encoding(),
            (CollVal::Set(set), Encoding::HashTable) => set.force_large_encoding(),
            (CollVal::Set(set), Encoding::ListPack) => set.force_listpack(),
            (CollVal::ZSet(zset), Encoding::SkipList) => zset.force_large_encoding(),
            _ => {}
        }
        let mut rest = &*self.elements;
        while let Some((name, element)) = take_element(&mut rest, self.kind) {
            match (&mut *value, element) {
                (CollVal::Hash(hash), Some(Element::Field(value, deadline))) => {
                    hash.set(name, value, limits);
                    match deadline {
                        Some(deadline) => hash.set_field_ttl(name, deadline),
                        None => drop(hash.persist_field(name)),
                    }
                }
                (CollVal::Set(set), Some(Element::Member)) => drop(set.add(name, limits)),
                (CollVal::ZSet(zset), Some(Element::Score(score))) => {
                    zset.put(name, score, limits);
                }
                (CollVal::Hash(hash), _) => drop(hash.del(name)),
                (CollVal::Set(set), _) => drop(set.remove(name)),
                (CollVal::ZSet(zset), _) => drop(zset.remove(name)),
                (CollVal::List(_), _) => {}
            }
        }
    }
}

/// The name of the next element of a collection of this `kind`, and what it is now. `None`: it is gone.
fn take_element<'a>(
    rest: &mut &'a [u8],
    kind: DataType,
) -> Option<(&'a [u8], Option<Element<'a>>)> {
    let name = split_string(rest)?;
    let element = match (rest.take_u8()?, kind) {
        (GONE, _) => None,
        (what @ (THERE | WITH_DEADLINE), DataType::Hash) => {
            let value = split_string(rest)?;
            let deadline = match what {
                WITH_DEADLINE => Some(UnixMillis(rest.take_u64()?)),
                _ => None,
            };
            Some(Element::Field(value, deadline))
        }
        (THERE, DataType::Set) => Some(Element::Member),
        (THERE, DataType::ZSet) => Some(Element::Score(take_score(rest)?)),
        _ => return None,
    };
    Some((name, element))
}

/// The next byte string, which stays when the rest goes on.
fn split_string<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = rest.take_u32()?;
    let (string, after) = rest.split_at_checked(len as usize)?;
    *rest = after;
    Some(string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kvcodec::encode_kvobj;
    use ironcache_storage::{ExpireWrite, NewValueOwned, RmwAction, RmwStep, Store as _};

    const KEY: &[u8] = b"key";
    const NOW: UnixMillis = UnixMillis(0);

    /// A store that has this at [`KEY`].
    fn store_with(value: NewValueOwned) -> ShardStore {
        let mut store = ShardStore::new(2);
        store.rmw(0, KEY, NOW, |_| RmwStep {
            action: RmwAction::Replace(value),
            expire: ExpireWrite::Clear,
            reply: (),
        });
        store
    }

    /// Everything that is at [`KEY`], with its form and all deadlines.
    fn shown(store: &ShardStore) -> Vec<u8> {
        encode_kvobj(&store.peek(0, KEY).unwrap().to_kvobj())
    }

    fn names(range: std::ops::Range<usize>) -> impl Iterator<Item = Vec<u8>> {
        range.map(|i| format!("name {i}").into_bytes())
    }

    fn hash_of(fields: usize) -> NewValueOwned {
        NewValueOwned::hash(names(0..fields).map(|name| (name.clone(), name)).collect())
    }

    fn set_of(members: usize) -> NewValueOwned {
        NewValueOwned::set(names(0..members).collect())
    }

    fn zset_of(members: usize) -> NewValueOwned {
        NewValueOwned::zset(names(0..members).map(|name| (name, 1.0)).collect())
    }

    fn part_of(store: &ShardStore, elements: &[&str], now: Option<UnixMillis>) -> Vec<u8> {
        let (mut bytes, entry) = (Vec::new(), store.peek(0, KEY).unwrap());
        let elements = elements.iter().map(|name| name.as_bytes());
        write(&mut bytes, entry, elements, now).unwrap();
        bytes
    }

    /// Do `change` to the collection in one store, and pass it on to another one, which has the same as that one before.
    fn check(
        value: NewValueOwned,
        deadline: Option<UnixMillis>,
        elements: &[&str],
        change: impl FnOnce(&mut CollVal),
    ) {
        let [mut store, mut copy] = [value.clone(), value].map(store_with);
        store.change_object(0, KEY, deadline, |value| {
            change(value);
            true
        });
        assert_ne!(shown(&store), shown(&copy));

        let bytes = part_of(&store, elements, Some(NOW));
        // If something is missing at the end, those are whole elements, or this is no part.
        let lengths = (0..=bytes.len()).filter(|&len| Part::read(&bytes[..len]).is_some());
        assert_eq!(lengths.count(), elements.len() + 1);
        let part = Part::read(&bytes).unwrap();
        assert_eq!(part.key(), KEY);
        assert!(part.apply(&mut copy, 0));
        assert_eq!(shown(&store), shown(&copy));
        assert_eq!(copy.used_memory(), copy.recounted_memory());
        // It does not matter how often somebody gets it.
        assert!(part.apply(&mut copy, 0));
        assert_eq!(shown(&store), shown(&copy));
    }

    fn hash_in(value: &mut CollVal) -> &mut ironcache_store::kvobj::HashVal {
        match value {
            CollVal::Hash(hash) => hash,
            other => panic!("{other:?} is no hash"),
        }
    }

    fn set_in(value: &mut CollVal) -> &mut ironcache_store::kvobj::SetVal {
        match value {
            CollVal::Set(set) => set,
            other => panic!("{other:?} is no set"),
        }
    }

    fn zset_in(value: &mut CollVal) -> &mut ironcache_store::kvobj::ZSetVal {
        match value {
            CollVal::ZSet(zset) => zset,
            other => panic!("{other:?} is no sorted set"),
        }
    }

    #[test]
    fn a_copy_of_a_hash_gets_the_fields_that_have_changed() {
        let limits = &EncodingThresholds::defaults();
        let later = Some(UnixMillis(77));
        for fields in [5, 100, 5000] {
            check(hash_of(fields), None, &["name 1", "", "name 2"], |value| {
                let hash = hash_in(value);
                hash.set(b"name 1", b"another one", limits);
                hash.set(b"", b"a new one", limits);
                assert!(hash.del(b"name 2"));
            });
            check(hash_of(fields), later, &["name 3", "new"], |value| {
                let hash = hash_in(value);
                hash.set_field_ttl(b"name 3", UnixMillis(5));
                hash.set(b"new", b"", limits);
                hash.set_field_ttl(b"new", UnixMillis(6));
            });
            // Only the key has another deadline.
            check(hash_of(fields), later, &[], |_| {});
        }
        // With its last deadline, it takes another form again.
        let field = |name: &str| (name.as_bytes().to_vec(), b"value".to_vec());
        let fields = vec![field("one"), field("two"), field("three")];
        let deadlines = vec![(b"two".to_vec(), UnixMillis(5))];
        let value = NewValueOwned::hash_ex(fields, deadlines);
        check(value, None, &["two"], |value| {
            assert!(hash_in(value).persist_field(b"two"));
        });
        // One long value is enough for the large form.
        check(hash_of(5), None, &["name 1"], |value| {
            hash_in(value).set(b"name 1", &[b'x'; 1000], limits);
            assert_eq!(value.encoding(), Encoding::HashTable);
        });
    }

    #[test]
    fn a_copy_of_a_set_gets_the_members_that_have_changed() {
        let limits = &EncodingThresholds::defaults();
        for members in [5, 100, 5000] {
            check(set_of(members), None, &["7 dwarfs", "name 2"], |value| {
                let set = set_in(value);
                assert!(set.add(b"7 dwarfs", limits) && set.remove(b"name 2"));
            });
        }
        let numbers = || NewValueOwned::set((0..500).map(|i| i.to_string().into()).collect());
        check(numbers(), None, &["1000", "3"], |value| {
            let set = set_in(value);
            assert!(set.add(b"1000", limits) && set.remove(b"3"));
            assert_eq!(set.encoding(), Encoding::IntSet);
        });
        // It has not only numbers any more, and then it is large. It stays like that, whoever leaves it.
        check(numbers(), None, &["a name", "3", "5"], |value| {
            let set = set_in(value);
            assert!(set.add(b"a name", limits) && set.remove(b"3") && set.remove(b"a name"));
            assert_eq!(set.encoding(), Encoding::HashTable);
        });
        let few = NewValueOwned::set((0..50).map(|i| i.to_string().into()).collect());
        check(few, None, &["a name", "3"], |value| {
            let set = set_in(value);
            assert!(set.add(b"a name", limits) && set.remove(b"a name"));
            assert_eq!(set.encoding(), Encoding::ListPack);
        });
    }

    #[test]
    fn a_copy_of_a_sorted_set_gets_the_members_that_have_changed() {
        let limits = &EncodingThresholds::defaults();
        for members in [5, 100, 5000] {
            let changed = ["name 1", "name 2", "name 4", "new"];
            check(zset_of(members), None, &changed, |value| {
                let zset = zset_in(value);
                zset.put(b"name 1", f64::NEG_INFINITY, limits);
                zset.put(b"name 4", 0.1, limits);
                assert!(zset.put(b"new", 1.0, limits) && zset.remove(b"name 2"));
            });
        }
        check(zset_of(5), None, &["name 1"], |value| {
            let long = [b'x'; 1000];
            let zset = zset_in(value);
            assert!(zset.put(&long, 1.0, limits) && zset.remove(&long));
            zset.put(b"name 1", 2.0, limits);
            assert_eq!(value.encoding(), Encoding::SkipList);
        });
    }

    #[test]
    fn a_part_that_does_not_fit_says_so() {
        for value in [hash_of(50), set_of(50), zset_of(50)] {
            let store = store_with(value.clone());
            let changed = &["name 1", "no such name"][..];
            let [exact, inexact] = [Some(NOW), None].map(|now| {
                let bytes = part_of(&store, changed, now);
                Part::read(&bytes).unwrap()
            });
            // Nothing is there, or something else.
            assert!(!exact.apply(&mut ShardStore::new(1), 0));
            assert!(!exact.apply(&mut store_with(value.clone()), 1));
            let kinds = [
                NewValueOwned::bytes("a string"),
                NewValueOwned::list(vec![b"name 1".to_vec()]),
                hash_of(50),
                set_of(50),
                zset_of(50),
            ];
            let fits = kinds.map(|other| {
                let mut copy = store_with(other);
                let before = shown(&copy);
                let fits = exact.apply(&mut copy, 0);
                assert_eq!(fits, shown(&copy) == shown(&store));
                assert_eq!(before, shown(&copy));
                fits
            });
            assert_eq!(fits.iter().filter(|fits| **fits).count(), 1);
            // The copy has one more, or one less.
            for (name, is_there) in [("one more", true), ("name 9", false)] {
                let mut copy = store_with(value.clone());
                copy.change_object(0, KEY, None, |value| {
                    let (name, limits) = (name.as_bytes(), &EncodingThresholds::defaults());
                    match value {
                        CollVal::Hash(hash) if is_there => hash.set(name, b"", limits),
                        CollVal::Hash(hash) => hash.del(name),
                        CollVal::Set(set) if is_there => set.add(name, limits),
                        CollVal::Set(set) => set.remove(name),
                        CollVal::ZSet(zset) if is_there => zset.put(name, 1.0, limits),
                        CollVal::ZSet(zset) => zset.remove(name),
                        CollVal::List(_) => unreachable!(),
                    }
                });
                assert!(!exact.apply(&mut copy, 0), "{name}");
                assert!(inexact.apply(&mut copy, 0), "{name}");
            }
        }
    }

    #[test]
    fn it_does_not_matter_who_still_has_a_field_whose_time_is_up() {
        let edit = |store: &mut ShardStore, edit: fn(&mut ironcache_store::kvobj::HashVal)| {
            store.change_object(0, KEY, None, |value| {
                edit(hash_in(value));
                true
            });
        };
        let [mut full, mut reaped] = [hash_of(50), hash_of(50)].map(store_with);
        for store in [&mut full, &mut reaped] {
            edit(store, |hash| hash.set_field_ttl(b"name 1", UnixMillis(100)));
        }
        edit(&mut reaped, |hash| {
            assert_eq!(hash.reap_expired_fields(UnixMillis(100)).len(), 1);
        });
        for (from, to) in [(&full, &reaped), (&reaped, &full)] {
            for (now, fits) in [(99, false), (100, true)] {
                let part = part_of(from, &["name 2"], Some(UnixMillis(now)));
                let mut copy = ShardStore::new(1);
                copy.insert_object(0, to.peek(0, KEY).unwrap().to_kvobj());
                let is_same = Part::read(&part).unwrap().apply(&mut copy, 0);
                assert_eq!(is_same, fits, "at {now}");
            }
        }
    }

    #[test]
    fn something_is_left_of_it_until_the_rest_is_there() {
        for [before, now] in [
            [hash_of(2), hash_of(3)],
            [set_of(2), set_of(3)],
            [zset_of(2), zset_of(3)],
        ] {
            let (mut store, mut copy) = (store_with(now), store_with(before));
            for name in ["name 0", "name 1"] {
                store.change_object(0, KEY, None, |value| match value {
                    CollVal::Hash(hash) => hash.del(name.as_bytes()),
                    CollVal::Set(set) => set.remove(name.as_bytes()),
                    CollVal::ZSet(zset) => zset.remove(name.as_bytes()),
                    CollVal::List(_) => unreachable!(),
                });
            }
            let gone = part_of(&store, &["name 0", "name 1"], None);
            assert!(Part::read(&gone).unwrap().apply(&mut copy, 0));
            let len = |store: &ShardStore| store.peek(0, KEY).unwrap().collection_len();
            assert_eq!((len(&store), len(&copy)), (Some(1), Some(1)));
            let new = part_of(&store, &["name 2"], Some(NOW));
            assert!(Part::read(&new).unwrap().apply(&mut copy, 0));
            assert_eq!(shown(&store), shown(&copy));
        }
    }

    #[test]
    fn what_nobody_knows_is_no_part() {
        let part = |value, end: &[u8]| {
            let mut bytes = part_of(&store_with(value), &[], None);
            bytes.extend_from_slice(end);
            Part::read(&bytes)
        };
        let zset = |score: f64| {
            part(
                zset_of(1),
                &[&b"\0\0\0\0\x01"[..], &score.to_le_bytes()].concat(),
            )
        };
        assert!(zset(1.0).is_some());
        assert!(zset(f64::NAN).is_none());
        let gone = b"\0\0\0\0\0";
        for value in [hash_of(1), set_of(1), zset_of(1)] {
            assert!(part(value.clone(), gone).is_some());
            assert!(part(value, b"\0\0\0\0\x03").is_none());
        }
        assert!(part(set_of(1), b"\0\0\0\0\x01").is_some());
        assert!(part(set_of(1), b"\0\0\0\0\x02").is_none());

        // There are no parts of these.
        for value in [
            NewValueOwned::bytes("a string"),
            NewValueOwned::list(vec![b"one".to_vec()]),
        ] {
            let store = store_with(value);
            let (entry, mut bytes) = (store.peek(0, KEY).unwrap(), Vec::new());
            let names = || [&b"one"[..]].into_iter();
            assert!(write(&mut bytes, entry, names(), None).is_err());
            bytes.clear();
            write_head(&mut bytes, entry).unwrap();
            bytes.extend_from_slice(&NOT_SAID.to_le_bytes());
            bytes.extend_from_slice(&[0; 8]);
            bytes.extend_from_slice(gone);
            assert!(
                Part::read(&bytes).is_none_or(|part| !part.apply(&mut store_with(set_of(1)), 0))
            );
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a few elements of a large collection are now. That is for somebody who has a copy of all the others already, so that
//! one new field of a hash does not cost as much as the whole hash.
//!
//! ## The layout
//!
//! A part begins like the record of the key ([`crate::kvcodec`]), up to the value.
//!
//! **A hash, a set or a sorted set.** After that comes the number of elements that the whole collection has, and a time, both
//! as a u64. The fields of a hash whose time was up by then do not count: maybe only one side has removed them so far. The rest
//! is one element after the other, up to the end:
//!
//! | element | what it says |
//! |---|---|
//! | `[name]` `[0]` | it is gone |
//! | `[name]` `[1]` `[value]` | a field of a hash |
//! | `[name]` `[2]` `[value]` `[deadline u64]` | a field with a deadline |
//! | `[name]` `[1]` | a member of a set |
//! | `[name]` `[1]` `[score f64]` | a member of a sorted set |
//!
//! **A list.** Here come four numbers, each as a u64: how many elements the list had before, how many have gone from its front
//! and how many from its back, and how many are new at the front. The rest is one new element after the other, up to the end.
//! Those at the front come first, and each of them goes in front of the one before. All others go to the back.
//!
//! ## A part that does not fit
//!
//! If the copy is not what the other side thinks it is, the part can't make it right. Mostly that shows: there is no such
//! collection, or it does not have that many elements. Then [`Part::apply`] says so, and somebody has to ask for all of it.
//! That should only happen if a key has been left out on one side because its time was up, but by the clock of the other one it
//! was not.

use std::io;

use ironcache_storage::{
    AccountingHook, DataType, Encoding, EncodingThresholds, EvictionHook, HashValue as _,
    ListValue as _, SetValue as _, UnixMillis, ZSetValue as _,
};
use ironcache_store::kvobj::{CollVal, ListVal};
use ironcache_store::{Entry, Kept, ShardStore};

use crate::kvcodec::{RecordHead, RecordSource, put_bytes, take_score, write_head};

// What an element is now.
const GONE: u8 = 0;
const THERE: u8 = 1;
const WITH_DEADLINE: u8 = 2;

/// Add to `out` what the elements with these `names` are `now` in the collection `entry`. Whoever gets this has to have all
/// others as they are now.
///
/// # Errors
///
/// If this is no hash, no set and no sorted set, or if a string in it is longer than 4 GiB.
pub(crate) fn write<'n>(
    out: &mut Vec<u8>,
    entry: &Entry,
    names: impl Iterator<Item = &'n [u8]>,
    now: UnixMillis,
) -> io::Result<()> {
    let value = entry.as_coll_val().ok_or_else(no_parts)?;
    write_head(out, entry)?;
    out.extend_from_slice(&(count(value, now) as u64).to_le_bytes());
    out.extend_from_slice(&now.0.to_le_bytes());
    for name in names {
        write_element(out, value, name)?;
    }
    Ok(())
}

/// Add what this one is now.
fn write_element(out: &mut Vec<u8>, value: &CollVal, name: &[u8]) -> io::Result<()> {
    put_bytes(out, name)?;
    match value {
        CollVal::Hash(hash) => match (hash.get(name), hash.field_ttl(name)) {
            (None, _) => out.push(GONE),
            (Some(value), None) => {
                out.push(THERE);
                put_bytes(out, value)?;
            }
            (Some(value), Some(UnixMillis(deadline))) => {
                out.push(WITH_DEADLINE);
                put_bytes(out, value)?;
                out.extend_from_slice(&deadline.to_le_bytes());
            }
        },
        CollVal::Set(set) => out.push(if set.contains(name) { THERE } else { GONE }),
        CollVal::ZSet(zset) => match zset.score(name) {
            Some(score) => {
                out.push(THERE);
                out.extend_from_slice(&score.to_le_bytes());
            }
            None => out.push(GONE),
        },
        CollVal::List(_) => return Err(no_parts()),
    }
    Ok(())
}

/// Add to `out` what is new in the list `entry`, for somebody who has it as it was before, when it had these elements that are
/// `kept`, and others.
///
/// # Errors
///
/// If this is no list, or not the one that they are of, or if an element of it is longer than 4 GiB.
pub(crate) fn write_list(out: &mut Vec<u8>, entry: &Entry, kept: Kept) -> io::Result<()> {
    let list = match entry.as_coll_val() {
        Some(CollVal::List(list)) if list.len() == kept.after() => list,
        _ => return Err(no_parts()),
    };
    write_head(out, entry)?;
    let ([front, back], [new_front, new_back]) = (kept.gone, kept.new);
    for number in [kept.before(), front, back, new_front] {
        out.extend_from_slice(&(number as u64).to_le_bytes());
    }
    let mut at_front = list.elements(0..new_front).rev();
    at_front.try_for_each(|element| put_bytes(out, element))?;
    let mut at_back = list.elements(list.len() - new_back..list.len());
    at_back.try_for_each(|element| put_bytes(out, element))
}

/// How many elements it has, without the fields whose time is up.
fn count(value: &CollVal, now: UnixMillis) -> usize {
    match value {
        CollVal::Hash(hash) => hash.len() - hash.count_expired(now),
        other => other.len(),
    }
}

fn no_parts() -> io::Error {
    let why = "these are no elements of what is at the key";
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

/// What a few elements of a collection are now.
#[derive(Debug)]
pub struct Part {
    head: RecordHead,
    kind: DataType,
    about: About,
    /// One after the other. All of them can be read.
    elements: Box<[u8]>,
}

/// What a part says about the whole collection.
#[derive(Debug, Clone, Copy)]
enum About {
    /// It has so many elements at this time ([`count`]).
    Has(u64, UnixMillis),
    /// This list had so many elements. So many of them have gone from its front and its back, and so many of the new ones are
    /// at its front. Something is left of it.
    Had(u64, [u64; 2], u64),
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
        let number = bytes.take_u64()?;
        let about = if kind == DataType::List {
            let (front, back) = (bytes.take_u64()?, bytes.take_u64()?);
            let gone = front.checked_add(back)?;
            let new = bytes.take_u64()?;
            (gone < number).then_some(About::Had(number, [front, back], new))?
        } else {
            About::Has(number, UnixMillis(bytes.take_u64()?))
        };
        let (mut rest, mut elements) = (bytes, 0);
        while !rest.is_empty() {
            let is_one = match about {
                About::Had(..) => split_string(&mut rest).is_some(),
                About::Has(..) => take_element(&mut rest, kind).is_some(),
            };
            if !is_one {
                return None;
            }
            elements += 1;
        }
        let is_whole = match about {
            About::Had(_, _, at_front) => at_front <= elements,
            About::Has(..) => true,
        };
        is_whole.then(|| Part {
            head,
            kind,
            about,
            elements: bytes.into(),
        })
    }

    /// The key of the collection.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.head.key
    }

    /// Do this to the copy of the collection in the database `db` of `store`. `false`: there is none, or it is not the same as
    /// the other one now.
    pub fn apply<E: EvictionHook, A: AccountingHook>(
        &self,
        store: &mut ShardStore<E, A>,
        db: u32,
    ) -> bool {
        let deadline = self.head.expire_at;
        store.change_object(db, self.key(), deadline, |value| {
            match (self.about, value) {
                (About::Had(before, gone, at_front), CollVal::List(list)) => {
                    list.len() as u64 == before && {
                        self.change_list(list, gone, at_front);
                        true
                    }
                }
                (About::Has(all, now), value) if value.data_type() == self.kind => {
                    self.change(value);
                    count(value, now) as u64 == all
                }
                _ => false,
            }
        })
    }

    /// Take so many elements from both ends of a list, and add the new ones, so many of them at the front.
    fn change_list(&self, list: &mut ListVal, [front, back]: [u64; 2], at_front: u64) {
        let limits = &EncodingThresholds::unlimited();
        // Something is left between them, so these are places in the list.
        list.trim(front as i64, -1 - back as i64, limits);
        let (mut rest, mut count) = (&*self.elements, 0);
        while let Some(element) = split_string(&mut rest) {
            if count < at_front {
                list.push_front(element, limits);
            } else {
                list.push_back(element, limits);
            }
            count += 1;
        }
        list.set_quicklist(self.head.encoding() == Encoding::QuickList);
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

    fn part_of(store: &ShardStore, elements: &[&str], now: UnixMillis) -> Vec<u8> {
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

        let bytes = part_of(&store, elements, NOW);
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

    fn list_of(numbers: std::ops::Range<usize>) -> NewValueOwned {
        NewValueOwned::list(names(numbers).collect())
    }

    fn list_in(value: &mut CollVal) -> &mut ListVal {
        match value {
            CollVal::List(list) => list,
            other => panic!("{other:?} is no list"),
        }
    }

    fn part_of_list(store: &ShardStore, kept: Kept) -> Vec<u8> {
        let mut bytes = Vec::new();
        write_list(&mut bytes, store.peek(0, KEY).unwrap(), kept).unwrap();
        bytes
    }

    /// Do `change` to a list in one store, which leaves this of it, and pass it on to another one.
    fn check_list(
        elements: usize,
        deadline: Option<UnixMillis>,
        (gone, new): ([usize; 2], [usize; 2]),
        change: impl FnOnce(&mut ListVal, &EncodingThresholds),
    ) {
        let limits = &EncodingThresholds::defaults();
        let [mut store, mut copy] = [(); 2].map(|()| store_with(list_of(0..elements)));
        store.change_object(0, KEY, deadline, |value| {
            change(list_in(value), limits);
            true
        });
        let count = elements - gone[0] - gone[1];
        let bytes = part_of_list(&store, Kept { count, gone, new });
        // If something is missing at the end, those are whole elements that go to the back, or this is no part.
        let lengths = (0..=bytes.len()).filter(|&len| Part::read(&bytes[..len]).is_some());
        assert_eq!(lengths.count(), new[1] + 1);
        let part = Part::read(&bytes).unwrap();
        assert_eq!(part.key(), KEY);
        assert!(part.apply(&mut copy, 0));
        assert_eq!(shown(&store), shown(&copy));
        assert_eq!(copy.used_memory(), copy.recounted_memory());
    }

    #[test]
    fn a_copy_of_a_list_gets_what_is_new_at_its_ends() {
        for elements in [5, 100, 5000] {
            check_list(elements, None, ([2, 1], [2, 3]), |list, limits| {
                list.trim(2, -2, limits);
                for name in ["a", "b"] {
                    list.push_front(name.as_bytes(), limits);
                }
                for name in ["c", "", "d"] {
                    list.push_back(name.as_bytes(), limits);
                }
            });
            check_list(elements, None, ([0, 0], [0, 1]), |list, limits| {
                list.push_back(b"new", limits);
            });
            check_list(
                elements,
                None,
                ([elements - 1, 0], [0, 0]),
                |list, limits| {
                    list.trim(-1, -1, limits);
                },
            );
            // Only the key has another deadline.
            let later = Some(UnixMillis(77));
            check_list(elements, later, ([0, 0], [0, 0]), |_, _| {});
        }
    }

    /// Both can be another one than what this server would choose.
    #[test]
    fn a_copy_of_a_list_has_the_form_that_it_has_there() {
        let long = vec![b'x'; 10_000];
        let form = |list: &ListVal| list.encoding();
        check_list(5, None, ([0, 0], [0, 1]), |list, _| {
            list.push_back(&long, &EncodingThresholds::unlimited());
            assert_eq!(form(list), Encoding::ListPack);
        });
        check_list(5, None, ([0, 0], [1, 0]), |list, limits| {
            list.push_back(&long, limits);
            assert!(list.pop_back(&EncodingThresholds::unlimited()).is_some());
            list.set_quicklist(true);
            list.push_front(b"short", limits);
            assert_eq!(form(list), Encoding::QuickList);
        });
        check_list(5_000, None, ([0, 4_990], [0, 0]), |list, limits| {
            assert_eq!(form(list), Encoding::QuickList);
            list.trim(0, 9, limits);
            assert_eq!(form(list), Encoding::ListPack);
        });
    }

    #[test]
    fn a_part_of_another_list_says_so() {
        let store = store_with(list_of(0..50));
        let kept = Kept {
            count: 47,
            gone: [3, 2],
            new: [2, 1],
        };
        let part = Part::read(&part_of_list(&store, kept)).unwrap();
        // It had 52 elements.
        let others = [list_of(0..51), list_of(0..53), list_of(0..1), set_of(52)];
        for other in others {
            let mut copy = store_with(other);
            let before = shown(&copy);
            assert!(!part.apply(&mut copy, 0));
            assert_eq!(before, shown(&copy));
        }
        assert!(!part.apply(&mut ShardStore::new(1), 0));
        let mut copy = store_with(list_of(0..52));
        assert!(part.apply(&mut copy, 0));
        // Unlike the elements that have names, nobody may get these twice.
        assert!(!part.apply(&mut copy, 0));
        // And nobody can say what has become of a list that is another one now.
        let entry = store.peek(0, KEY).unwrap();
        let more = Kept { count: 48, ..kept };
        assert!(write_list(&mut Vec::new(), entry, more).is_err());
        let set = store_with(set_of(50));
        let entry = set.peek(0, KEY).unwrap();
        assert!(write_list(&mut Vec::new(), entry, kept).is_err());
    }

    #[test]
    fn a_part_that_does_not_fit_says_so() {
        for value in [hash_of(50), set_of(50), zset_of(50)] {
            let store = store_with(value.clone());
            let changed = &["name 1", "no such name"][..];
            let part = Part::read(&part_of(&store, changed, NOW)).unwrap();
            // Nothing is there, or something else.
            assert!(!part.apply(&mut ShardStore::new(1), 0));
            assert!(!part.apply(&mut store_with(value.clone()), 1));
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
                let fits = part.apply(&mut copy, 0);
                assert_eq!(fits, shown(&copy) == shown(&store));
                assert_eq!(before, shown(&copy));
                fits
            });
            assert_eq!(fits.iter().filter(|fits| **fits).count(), 1);
            // The copy has nothing else than what goes.
            let only = |name: &str| match value.clone() {
                NewValueOwned::Hash(_) => NewValueOwned::hash(vec![(name.into(), Vec::new())]),
                NewValueOwned::Set(_) => NewValueOwned::set(vec![name.into()]),
                _ => NewValueOwned::zset(vec![(name.into(), 1.0)]),
            };
            let mut copy = store_with(only("no such name"));
            let gone = Part::read(&part_of(&store, &changed[1..], NOW)).unwrap();
            assert!(!gone.apply(&mut copy, 0));
            assert!(copy.peek(0, KEY).is_none());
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
                assert!(!part.apply(&mut copy, 0), "{name}");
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
            assert_eq!(hash.reap_expired_fields(UnixMillis(100), usize::MAX), 1);
        });
        for (from, to) in [(&full, &reaped), (&reaped, &full)] {
            for (now, fits) in [(99, false), (100, true)] {
                let part = part_of(from, &["name 2"], UnixMillis(now));
                let mut copy = ShardStore::new(1);
                copy.insert_object(0, to.peek(0, KEY).unwrap().to_kvobj());
                let is_same = Part::read(&part).unwrap().apply(&mut copy, 0);
                assert_eq!(is_same, fits, "at {now}");
            }
        }
    }

    /// There, somebody has set other limits than here.
    #[test]
    fn the_copy_has_the_form_that_it_has_there() {
        let limits = &EncodingThresholds::unlimited();
        let long = "x".repeat(1_000);
        for value in [hash_of(5), set_of(5), zset_of(5)] {
            check(value, None, &[&long], |value| {
                assert!(match &mut *value {
                    CollVal::Hash(hash) => hash.set(long.as_bytes(), b"", limits),
                    CollVal::Set(set) => set.add(long.as_bytes(), limits),
                    CollVal::ZSet(zset) => zset.put(long.as_bytes(), 1.0, limits),
                    CollVal::List(_) => unreachable!(),
                });
                assert_eq!(value.encoding(), Encoding::ListPack);
            });
        }
    }

    #[test]
    fn all_elements_can_be_others_afterwards() {
        let limits = &EncodingThresholds::defaults();
        for value in [hash_of(2), set_of(2), zset_of(2)] {
            check(value, None, &["name 0", "name 1", "new"], |value| {
                for name in [&b"name 0"[..], b"name 1"] {
                    assert!(match &mut *value {
                        CollVal::Hash(hash) => hash.del(name),
                        CollVal::Set(set) => set.remove(name),
                        CollVal::ZSet(zset) => zset.remove(name),
                        CollVal::List(_) => unreachable!(),
                    });
                }
                assert!(match value {
                    CollVal::Hash(hash) => hash.set(b"new", b"value", limits),
                    CollVal::Set(set) => set.add(b"new", limits),
                    CollVal::ZSet(zset) => zset.put(b"new", 1.0, limits),
                    CollVal::List(_) => unreachable!(),
                });
            });
        }
    }

    #[test]
    fn what_nobody_knows_is_no_part() {
        let part = |value, end: &[u8]| {
            let mut bytes = part_of(&store_with(value), &[], NOW);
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

        // Something has to be left of a list, and it has as many new elements as it says.
        let list = |numbers: [u64; 4], new: &str| {
            let (store, mut bytes) = (store_with(list_of(0..1)), Vec::new());
            write_head(&mut bytes, store.peek(0, KEY).unwrap()).unwrap();
            for number in numbers {
                bytes.extend_from_slice(&number.to_le_bytes());
            }
            for element in new.split_whitespace() {
                put_bytes(&mut bytes, element.as_bytes()).unwrap();
            }
            Part::read(&bytes)
        };
        for (numbers, new, is_one) in [
            ([5, 2, 2, 0], "", true),
            ([5, 3, 2, 0], "", false),
            ([5, 6, 0, 0], "", false),
            ([0, 0, 0, 0], "", false),
            ([5, u64::MAX, 1, 0], "", false),
            ([5, 0, 0, 2], "a b", true),
            ([5, 0, 0, 2], "a b c", true),
            ([5, 0, 0, 2], "a", false),
            ([5, 0, 0, u64::MAX], "a", false),
        ] {
            assert_eq!(list(numbers, new).is_some(), is_one, "{numbers:?} {new}");
        }
        // This one could be there, but nobody has such a list.
        let long = list([u64::MAX, u64::MAX - 1, 0, 0], "").unwrap();
        assert!(!long.apply(&mut store_with(list_of(0..5)), 0));

        // There are no parts of a string, and the elements of a list have no names.
        for value in [
            NewValueOwned::bytes("a string"),
            NewValueOwned::list(vec![b"one".to_vec()]),
        ] {
            let store = store_with(value);
            let (entry, mut bytes) = (store.peek(0, KEY).unwrap(), Vec::new());
            let names = || [&b"one"[..]].into_iter();
            assert!(write(&mut bytes, entry, names(), NOW).is_err());
            bytes.clear();
            write_head(&mut bytes, entry).unwrap();
            bytes.extend_from_slice(&[0; 16]);
            bytes.extend_from_slice(gone);
            assert!(
                Part::read(&bytes).is_none_or(|part| !part.apply(&mut store_with(set_of(1)), 0))
            );
        }
    }
}

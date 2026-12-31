// SPDX-License-Identifier: MIT OR Apache-2.0
//! Strings that commands change where they are (`SETBIT`, `BITFIELD`, `SETRANGE`, `APPEND`, `PFADD`), through
//! [`Store::rmw_mut`] and [`StringValue`].

use ironcache_env::{Rng as _, SplitMix64};
use ironcache_storage::{
    Encoding, ExpireWrite, NewValue, NewValueOwned, OccupiedEntryMut, RmwAction, RmwEntry, RmwStep,
    Store, StringValue, UnixMillis, Watch,
};
use ironcache_store::{BeginsWith, FrozenSlot, ShardStore};
use std::collections::BTreeMap;

const NOW: UnixMillis = UnixMillis(1_000);

/// One command that works on what is at `key`, in place.
fn command<T>(
    store: &mut ShardStore,
    key: &str,
    work: impl FnOnce(&mut OccupiedEntryMut<'_>) -> (RmwAction, T),
) -> T {
    store.rmw_mut(0, key.as_bytes(), NOW, |entry| {
        let RmwEntry::OccupiedMut(mut entry) = entry else {
            panic!("nothing is there, or it can't be changed");
        };
        let (action, reply) = work(&mut entry);
        RmwStep {
            action,
            expire: ExpireWrite::Unchanged,
            reply,
        }
    })
}

/// Change the string at `key`.
fn change(store: &mut ShardStore, key: &str, change: impl FnOnce(&mut dyn StringValue)) {
    command(store, key, |entry| {
        change(entry.as_string_mut().expect("a string"));
        (RmwAction::Mutated, ())
    });
}

fn set(store: &mut ShardStore, key: &str, value: &[u8], expire: ExpireWrite) {
    store.upsert(0, key.as_bytes(), NewValue::Bytes(value), expire, NOW);
}

/// What there should be at a key: the value, its encoding and its deadline.
#[derive(Debug, Clone, PartialEq)]
struct Is {
    value: Vec<u8>,
    encoding: Encoding,
    deadline: Option<UnixMillis>,
}

/// All keys of these entries.
fn all<'a>(entries: impl Iterator<Item = &'a ironcache_store::Entry>) -> BTreeMap<String, Is> {
    let entries = entries.map(|entry| {
        let is = Is {
            value: entry.str_value_bytes().to_vec(),
            encoding: entry.encoding(),
            deadline: entry.expire_at(),
        };
        (String::from_utf8(entry.key().to_vec()).unwrap(), is)
    });
    entries.collect()
}

/// A new value: often short, sometimes a number, sometimes longer than what an `embstr` can hold.
fn some_value(rng: &mut SplitMix64) -> Vec<u8> {
    match rng.gen_below(4) {
        0 => rng.gen_below(100_000).to_string().into_bytes(),
        1 => vec![b'v'; rng.gen_below(2_000) as usize],
        _ => vec![b's'; rng.gen_below(50) as usize],
    }
}

/// Random changes of a few keys, some in place and some not, while saves come and go. After each of them the
/// store has what a simple map has, and a save has what there was when it began.
#[test]
fn what_is_changed_in_place_is_what_it_should_be() {
    let (mut saves, mut in_place) = (0, 0);
    for seed in 0..30 {
        let mut rng = SplitMix64::new(seed);
        let mut store = ShardStore::new(1).with_slots_per_db(2);
        let mut model: BTreeMap<String, Is> = BTreeMap::new();
        let mut save: Option<(Vec<FrozenSlot>, BTreeMap<String, Is>)> = None;
        for _ in 0..1_000 {
            // They have different lengths, so that the value begins at different places.
            let number = rng.gen_below(6) as usize;
            let key = format!("k{}", "-".repeat(number));
            match rng.gen_below(20) {
                0..=2 => {
                    let value = some_value(&mut rng);
                    let deadline = (rng.gen_below(2) == 0).then_some(UnixMillis(5_000));
                    let expire = deadline.map_or(ExpireWrite::Clear, ExpireWrite::Set);
                    set(&mut store, &key, &value, expire);
                    let encoding = match &value {
                        value if value.first().is_some_and(u8::is_ascii_digit) => Encoding::Int,
                        value if value.len() <= 44 => Encoding::EmbStr,
                        _ => Encoding::Raw,
                    };
                    let is = Is {
                        value,
                        encoding,
                        deadline,
                    };
                    model.insert(key, is);
                }
                3 => {
                    let was_there = store.delete(0, key.as_bytes(), NOW);
                    assert_eq!(was_there, model.remove(&key).is_some());
                }
                4 => match save.take() {
                    None => save = Some((store.freeze(), model.clone())),
                    Some((tables, before)) => {
                        assert_eq!(all(tables.iter().flat_map(FrozenSlot::entries)), before);
                        drop(tables);
                        store.settle();
                        saves += 1;
                    }
                },
                kind => {
                    let Some(is) = model.get_mut(&key) else {
                        continue;
                    };
                    let (more, len) = (some_value(&mut rng), rng.gen_below(3_000) as usize);
                    let at = rng.gen_below(is.value.len() as u64 + 1) as usize;
                    // A new string changes in the same way as one in the store.
                    let work = |string: &mut dyn StringValue| match kind {
                        5..=9 => string.append(&more),
                        10..=12 => string.grow(len),
                        13..=18 => string.bytes_mut()[at..].fill(b'!'),
                        _ => {
                            string.append(b"");
                            string.grow(0);
                        }
                    };
                    // This asks for no more than there is, so nobody writes anything.
                    let is_long_enough = matches!(kind, 10..=12) && len <= is.value.len();
                    if !is_long_enough {
                        is.encoding = Encoding::Raw;
                    }
                    work(&mut is.value);
                    change(&mut store, &key, work);
                    in_place += 1;
                }
            }
            assert_eq!(all(store.entries().map(|(_, entry)| entry)), model);
            assert_eq!(store.used_memory(), store.recounted_memory());
        }
    }
    assert!(saves > 100 && in_place > 10_000, "{saves}, {in_place}");
}

/// Who follows the store, or watches the key, hears of a change in place. If the command says that nothing
/// has changed, nobody does. As in Redis, the string is `raw` all the same, if the command only might have
/// written to it.
#[test]
fn a_change_in_place_is_news() {
    let mut store = ShardStore::new(1);
    set(&mut store, "a", b"12", ExpireWrite::Clear);
    let follower = store.follow(BeginsWith::Nothing);
    let news = move |store: &mut ShardStore| store.take_news(follower).unwrap().changed;
    let watched = store.watch_snapshot(0, b"a", NOW);
    let encoding = |store: &mut ShardStore| store.read(0, b"a", NOW).unwrap().encoding();

    let digits = command(&mut store, "a", |entry| {
        let string = entry.as_string_mut().unwrap();
        (RmwAction::Keep, string.bytes().to_vec())
    });
    assert_eq!(digits, b"12", "a number shows its digits");
    assert_eq!(encoding(&mut store), Encoding::Int, "nobody has written");
    command(&mut store, "a", |entry| {
        assert_eq!(entry.as_string_mut().unwrap().bytes_mut(), b"12");
        (RmwAction::Keep, ())
    });
    assert_eq!(encoding(&mut store), Encoding::Raw);
    assert!(news(&mut store).is_empty());
    assert!(!store.watch_is_dirty(&watched, NOW));

    change(&mut store, "a", |string| string.append(b"3"));
    assert_eq!(store.read(0, b"a", NOW).unwrap().as_bytes(), b"123");
    assert!(news(&mut store).iter().eq([(0, &b"a"[..])]));
    assert!(store.watch_is_dirty(&watched, NOW));
}

/// A string is not a list, and a list is not a string. Who asks for the wrong one gets nothing to change.
#[test]
fn only_a_string_can_be_changed_as_one() {
    let mut store = ShardStore::new(1);
    set(&mut store, "string", b"abc", ExpireWrite::Clear);
    command(&mut store, "string", |entry| {
        assert!(entry.as_list_mut().is_none() && entry.as_hash_mut().is_none());
        assert!(entry.as_set_mut().is_none() && entry.as_zset_mut().is_none());
        assert!(entry.as_string_mut().is_some());
        (RmwAction::Keep, ())
    });
    let elements = || vec![b"1".to_vec()];
    for value in [
        NewValueOwned::list(elements()),
        NewValueOwned::hash(vec![(b"1".to_vec(), b"2".to_vec())]),
        NewValueOwned::set(elements()),
        NewValueOwned::zset(vec![(b"1".to_vec(), 1.0)]),
    ] {
        store.rmw(0, b"other", NOW, |_| RmwStep {
            action: RmwAction::Replace(value),
            expire: ExpireWrite::Clear,
            reply: (),
        });
        command(&mut store, "other", |entry| {
            assert!(entry.as_string_mut().is_none());
            (RmwAction::Keep, ())
        });
    }
}

/// How a string is called that a command has made: as in Redis.
#[test]
fn a_command_may_say_what_kind_of_string_it_has_made() {
    let mut store = ShardStore::new(1);
    let long = "3".repeat(50);
    for (value, encoding) in [
        (NewValueOwned::bytes("12"), Encoding::Int),
        (NewValueOwned::Raw("12".into()), Encoding::Raw),
        (NewValueOwned::Raw("".into()), Encoding::Raw),
        (NewValueOwned::Text("12".into()), Encoding::EmbStr),
        (NewValueOwned::Text(long.into()), Encoding::Raw),
    ] {
        let expected = match &value {
            NewValueOwned::Bytes(b) | NewValueOwned::Raw(b) | NewValueOwned::Text(b) => b.clone(),
            other => panic!("{other:?}"),
        };
        store.rmw(0, b"a", NOW, |_| RmwStep {
            action: RmwAction::Replace(value),
            expire: ExpireWrite::Clear,
            reply: (),
        });
        let is = store.read(0, b"a", NOW).unwrap();
        assert_eq!((is.as_bytes(), is.encoding()), (&expected[..], encoding));
    }
}

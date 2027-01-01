// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the store tells about changed keys ([`ironcache_storage::changes`], CLIENT_TRACKING.md). Clients
//! that keep copies of values rely on it: after a change that they are not told about, they go on with the
//! old value.

use ironcache_eviction::Policy;
use ironcache_storage::changes::{Changed, listen};
use ironcache_storage::{
    ActiveExpiry, Admit, CountingAccounting, ExpireWrite, Keyspace, MoveMode, NewValue,
    NewValueOwned, RmwAction, RmwEntry, RmwStep, SetValue, Store, UnixMillis, Watch,
};
use ironcache_store::{BeginsWith, ShardStore};
use std::cell::RefCell;
use std::sync::atomic::Ordering;

const NOW: UnixMillis = UnixMillis(1_000);
const LATER: UnixMillis = UnixMillis(2_000);
const MUCH_LATER: UnixMillis = UnixMillis(3_000);

thread_local! {
    static HEARD: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

fn hear(changed: Changed<'_>) {
    let heard = match changed {
        Changed::Key(key) => key.escape_ascii().to_string(),
        Changed::Dropped(key) => format!("dropped {}", key.escape_ascii()),
        Changed::Everything => "everything".to_owned(),
    };
    HEARD.with_borrow_mut(|all| all.push(heard));
}

/// What has been heard since the last time.
fn heard() -> Vec<String> {
    HEARD.take()
}

/// A store with these keys in database 0. From now on, its changes are heard.
fn store_with(keys: &[&str]) -> ShardStore {
    listen(None);
    let mut store = ShardStore::new(4).starting_at(NOW);
    for key in keys {
        set(&mut store, key, ExpireWrite::Clear);
    }
    listen(Some(hear));
    heard();
    store
}

fn set(store: &mut ShardStore, key: &str, expire: ExpireWrite) {
    store.upsert(0, key.as_bytes(), NewValue::Bytes(b"v"), expire, NOW);
}

/// One step of a command on `key`.
fn step(store: &mut ShardStore, key: &str, action: RmwAction, expire: ExpireWrite) {
    store.rmw(0, key.as_bytes(), NOW, |_| RmwStep {
        action,
        expire,
        reply: (),
    });
}

#[test]
fn every_write_of_a_command_is_told() {
    let mut store = store_with(&[]);
    set(&mut store, "s", ExpireWrite::Clear);
    set(&mut store, "s", ExpireWrite::Clear);
    assert_eq!(heard(), ["s", "s"], "also if the value is the same");
    let list = || NewValueOwned::List(vec![b"1".to_vec()]);
    step(
        &mut store,
        "l",
        RmwAction::Insert(list()),
        ExpireWrite::Clear,
    );
    step(
        &mut store,
        "l",
        RmwAction::Replace(list()),
        ExpireWrite::Clear,
    );
    assert_eq!(heard(), ["l", "l"]);
    assert!(store.delete(0, b"s", NOW));
    step(&mut store, "l", RmwAction::Delete, ExpireWrite::Unchanged);
    assert_eq!(heard(), ["s", "l"]);

    listen(None);
    set(&mut store, "s", ExpireWrite::Clear);
    assert_eq!(heard(), [""; 0]);
}

#[test]
fn what_changes_nothing_is_not_told() {
    let mut store = store_with(&["a", "b"]);
    assert!(store.read(0, b"a", NOW).is_some());
    assert!(!store.delete(0, b"missing", NOW));
    step(&mut store, "a", RmwAction::Keep, ExpireWrite::Unchanged);
    step(&mut store, "a", RmwAction::Keep, ExpireWrite::Clear);
    step(
        &mut store,
        "missing",
        RmwAction::Delete,
        ExpireWrite::Unchanged,
    );
    store.move_object(0, b"a", 0, b"b", MoveMode::Rename, false, NOW);
    store.move_object(0, b"missing", 0, b"b", MoveMode::Copy, true, NOW);
    store.swap_db(1, 1);
    assert_eq!(heard(), [""; 0]);
}

#[test]
fn a_new_deadline_is_a_change() {
    let mut store = store_with(&["a"]);
    let deadline = ExpireWrite::Set(LATER);
    step(&mut store, "a", RmwAction::Keep, deadline);
    step(&mut store, "a", RmwAction::Keep, deadline);
    step(&mut store, "a", RmwAction::Keep, ExpireWrite::Clear);
    assert_eq!(heard(), ["a", "a", "a"]);
}

#[test]
fn an_edit_in_place_is_told_once() {
    let mut store = store_with(&[]);
    let list = NewValueOwned::List(vec![b"1".to_vec(), b"2".to_vec()]);
    step(&mut store, "l", RmwAction::Insert(list), ExpireWrite::Clear);
    heard();
    // The second one takes the last element, and then the key goes too.
    for _ in 0..2 {
        store.rmw_mut(0, b"l", NOW, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                panic!("the list is there")
            };
            let th = entry.thresholds();
            let list = entry.as_list_mut().expect("it is a list");
            assert!(list.pop_front(&th).is_some());
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
        assert_eq!(heard(), ["l"]);
    }
    assert!(!store.contains(0, b"l", NOW));
}

/// Whoever has read the hash can still have the fields whose time is up. But a copy of the store knows these times.
#[test]
fn what_nobody_could_see_any_more_is_only_news_for_clients() {
    let mut store = store_with(&[]);
    let follower = store.follow(BeginsWith::Everything);
    let fields = ["a", "b", "c"].map(|field| (field.into(), b"v".to_vec()));
    let hash = NewValueOwned::hash(fields.to_vec());
    step(&mut store, "h", RmwAction::Insert(hash), ExpireWrite::Clear);
    assert_eq!(store.take_news(follower).unwrap().changed.len(), 1);
    heard();
    let count = store.changes();
    for (field, expire, is_news) in [
        ("a", ExpireWrite::Unchanged, false),
        // The key has another deadline now.
        ("b", ExpireWrite::Set(MUCH_LATER), true),
        // That was the last one, so the key goes.
        ("c", ExpireWrite::Unchanged, true),
    ] {
        let watched = store.watch_snapshot(0, b"h", NOW);
        let before = count.load(Ordering::Relaxed);
        store.rmw_mut(0, b"h", NOW, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                panic!("the hash is there")
            };
            let hash = entry.as_hash_mut().expect("it is a hash");
            assert!(hash.del(field.as_bytes()));
            RmwStep {
                action: RmwAction::Tidied,
                expire,
                reply: (),
            }
        });
        assert_eq!(heard(), ["h"]);
        assert!(store.watch_is_dirty(&watched, NOW));
        let counted = count.load(Ordering::Relaxed) - before;
        let news = store.take_news(follower).unwrap().changed.len();
        let expected = usize::from(is_news);
        assert_eq!((counted as usize, news), (expected, expected), "{field}");
    }
    assert!(!store.contains(0, b"h", NOW));
}

#[test]
fn both_ends_of_a_move_are_told() {
    let mut store = store_with(&["a", "taken"]);
    let mut both = |from: &str, to: &str, mode| {
        store.move_object(0, from.as_bytes(), 0, to.as_bytes(), mode, true, NOW);
        let mut heard = heard();
        heard.sort_unstable();
        heard
    };
    assert_eq!(both("a", "b", MoveMode::Rename), ["a", "b"]);
    assert_eq!(both("b", "taken", MoveMode::Rename), ["b", "taken"]);
    assert_eq!(both("taken", "c", MoveMode::Copy), ["c"]);
}

#[test]
fn a_key_whose_time_is_up_is_told_when_it_goes() {
    let mut store = store_with(&[]);
    for key in ["asked for", "left alone"] {
        set(&mut store, key, ExpireWrite::Set(LATER));
    }
    heard();
    assert!(store.read(0, b"asked for", MUCH_LATER).is_none());
    assert_eq!(heard(), ["dropped asked for"]);
    while store.has_overdue(MUCH_LATER) {
        store.expire_due(MUCH_LATER, 10);
    }
    assert_eq!(heard(), ["dropped left alone"]);
    assert_eq!(store.len(), 0);
}

/// Whoever has read a hash has all its fields. One of them goes, and then the last one and the hash with it.
#[test]
fn a_field_whose_time_is_up_is_told_when_it_goes() {
    for is_passive in [false, true] {
        let mut store = store_with(&[]);
        let pairs = ["a", "b"].map(|field| (field.into(), b"v".to_vec()));
        let deadlines = [("a", LATER), ("b", MUCH_LATER)];
        let deadlines = deadlines.map(|(field, deadline)| (field.into(), deadline));
        let hash = NewValueOwned::HashEx(pairs.to_vec(), deadlines.to_vec());
        step(&mut store, "h", RmwAction::Insert(hash), ExpireWrite::Clear);
        store.set_passive(is_passive);
        for (now, is_left) in [(LATER.0 + 500, true), (MUCH_LATER.0 + 500, false)] {
            let watched = store.watch_snapshot(0, b"h", UnixMillis(now));
            heard();
            store.set_gone_there(Some(UnixMillis(now)));
            while store.has_overdue(UnixMillis(now)) {
                store.expire_due(UnixMillis(now), 10);
            }
            // No command has done this.
            assert_eq!(heard(), ["dropped h"]);
            assert!(store.watch_is_dirty(&watched, UnixMillis(now)));
            assert_eq!(store.peek(0, b"h").is_some(), is_left);
        }
    }
}

/// It does not count as overwritten, whatever takes its place.
#[test]
fn a_key_whose_time_is_up_goes_before_something_takes_its_place() {
    let mut store = store_with(&[]);
    let puts: [fn(&mut ShardStore, UnixMillis); 3] = [
        |store, now| {
            store.upsert(0, b"k", NewValue::Bytes(b"new"), ExpireWrite::Clear, now);
        },
        |store, now| {
            let mut members = <ShardStore>::new_set();
            members.add(b"member", &store.encoding_thresholds());
            store.put_set(0, b"k", members, now);
        },
        |store, now| store.put_zset(0, b"k", [(&b"member"[..], 1.0)].into_iter(), now),
    ];
    for put in puts {
        for (now, expected) in [(NOW, &["k"][..]), (MUCH_LATER, &["dropped k", "k"])] {
            set(&mut store, "k", ExpireWrite::Set(LATER));
            store.take_lazy_expired();
            heard();
            put(&mut store, now);
            assert_eq!(heard(), expected);
            assert_eq!(store.take_lazy_expired(), expected.len() as u64 - 1);
        }
    }
}

/// It only hides such a key, and its primary says when to remove it.
#[test]
fn a_replica_tells_of_an_expired_key_when_it_is_told_to_remove_it() {
    let mut store = store_with(&[]);
    set(&mut store, "k", ExpireWrite::Set(LATER));
    store.set_passive(true);
    heard();
    assert!(store.read(0, b"k", MUCH_LATER).is_none());
    assert_eq!(heard(), [""; 0]);
    assert!(store.delete(0, b"k", MUCH_LATER));
    assert_eq!(heard(), ["k"]);
}

#[test]
fn a_key_that_has_to_make_room_is_told() {
    let accounting = CountingAccounting::new();
    let mut store = ShardStore::with_hooks(1, Policy::cache_default(), accounting);
    store.upsert(0, b"k", NewValue::Bytes(b"v"), ExpireWrite::Clear, NOW);
    listen(Some(hear));
    heard();
    assert_eq!(store.evict_to_fit(0, NOW), 1);
    assert_eq!(heard(), ["dropped k"]);
}

#[test]
fn what_changes_all_keys_is_told_once() {
    let mut store = store_with(&["a", "b"]);
    assert_eq!(store.flush_db(0), 2);
    assert_eq!(heard(), ["everything"]);
    set(&mut store, "a", ExpireWrite::Clear);
    heard();
    assert_eq!(store.flush_all(), 1);
    assert_eq!(heard(), ["everything"]);
    store.swap_db(0, 1);
    assert_eq!(heard(), ["everything"]);
}

#[test]
fn keys_that_come_and_go_without_a_command_are_told() {
    let mut store = store_with(&["a"]);
    let mut copy = store.copy_object(0, b"a", NOW).expect("it is there");
    copy.key = b"b".as_slice().into();
    store.insert_object(1, copy);
    assert_eq!(heard(), ["b"]);
    assert_eq!(store.remove_where(0, |key| key == b"a"), 1);
    assert_eq!(heard(), ["dropped a"]);
}

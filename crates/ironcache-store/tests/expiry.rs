// SPDX-License-Identifier: MIT OR Apache-2.0
//! Removing expired keys and fields of hashes that nobody asks for (EXPIRATION.md): each of them goes
//! after its deadline and none before, however many there are.

use ironcache_config::notify::{self, NotifyFlags};
use ironcache_storage::{
    ActiveExpiry, ExpireWrite, Keyspace, NewValue, NewValueOwned, RmwAction, RmwStep, Store,
    UnixMillis,
};
use ironcache_store::ShardStore;
use std::collections::BTreeMap;

/// A moment in our days.
const TODAY: u64 = 1_797_000_000_000;

/// Write key number `i`, with a deadline.
fn set(store: &mut ShardStore, i: u64, deadline: u64) {
    let expire = ExpireWrite::Set(UnixMillis(deadline));
    store.upsert(
        0,
        &i.to_be_bytes(),
        NewValue::Int(1),
        expire,
        UnixMillis(TODAY),
    );
}

/// Put a hash with these fields there, whose deadlines may be 0: then they have none.
fn set_hash(store: &mut ShardStore, key: &str, fields: impl Iterator<Item = (String, u64)>) {
    let fields: Vec<(Vec<u8>, u64)> = fields.map(|(f, at)| (f.into_bytes(), at)).collect();
    let pairs = fields
        .iter()
        .map(|(field, _)| (field.clone(), b"value".to_vec()));
    let with_deadline = fields.iter().filter(|(_, deadline)| *deadline > 0);
    let deadlines = with_deadline.map(|(field, deadline)| (field.clone(), UnixMillis(*deadline)));
    let hash = NewValueOwned::HashEx(pairs.collect(), deadlines.collect());
    store.rmw(0, key.as_bytes(), UnixMillis(TODAY), |_| RmwStep {
        action: RmwAction::Insert(hash),
        expire: ExpireWrite::Clear,
        reply: (),
    });
}

/// How many fields the hash has. Nothing notices that somebody has looked.
fn len(store: &ShardStore, key: &str) -> Option<usize> {
    store.peek(0, key.as_bytes())?.collection_len()
}

/// Remove what is due at `now`, a few keys at a time. Returns how many there were.
fn expire(store: &mut ShardStore, now: u64) -> u64 {
    let mut removed = 0;
    for _ in 0..10_000 {
        if !store.has_overdue(UnixMillis(now)) {
            return removed;
        }
        removed += store.expire_due(UnixMillis(now), 100);
    }
    panic!("there is no end");
}

/// A timer names its key by a hash, and the table that it is looked up in goes by a few bits of it. With
/// so many keys, some are next to one that shares these bits and the number of the timer, but is not due
/// yet.
#[test]
fn none_of_many_keys_is_left_behind() {
    const SECONDS: u64 = 100;
    const KEYS_PER_SECOND: u64 = 1_000;
    let mut store = ShardStore::new(1).starting_at(UnixMillis(TODAY));
    for i in 0..SECONDS * KEYS_PER_SECOND {
        set(&mut store, i, TODAY + 1_000 * (1 + i % SECONDS));
    }
    assert_eq!(expire(&mut store, TODAY + 900), 0);
    for second in 1..=SECONDS {
        let removed = expire(&mut store, TODAY + 1_000 * second + 200);
        assert_eq!(removed, KEYS_PER_SECOND, "after {second} seconds");
    }
    assert_eq!((store.len(), store.timers()), (0, 0));
}

/// A hash has one timer for all its fields, and goes with the last of them.
#[test]
fn the_fields_of_many_hashes_go_one_after_the_other() {
    const HASHES: u64 = 500;
    const SECONDS: u64 = 20;
    let mut store = ShardStore::new(1).starting_at(UnixMillis(TODAY));
    let empty = store.used_memory();
    for hash in 0..HASHES {
        // Each begins with another one, and every second hash has a field that stays.
        let fields = (0..SECONDS).map(|n| {
            let deadline = TODAY + 1_000 * (1 + (n + hash) % SECONDS);
            (format!("field {n}"), deadline)
        });
        let stays = (hash % 2 == 0).then(|| ("stays".to_owned(), 0));
        set_hash(&mut store, &hash.to_string(), fields.chain(stays));
    }
    assert!(store.all_deadlines_have_timers());
    assert_eq!(store.timers() as u64, HASHES);
    for second in 1..=SECONDS {
        let (before, after) = (TODAY + 1_000 * second - 1, TODAY + 1_000 * second + 200);
        for (now, gone) in [(before, second - 1), (after, second)] {
            assert_eq!(expire(&mut store, now), 0, "these are no keys");
            for hash in 0..HASHES {
                let left = SECONDS - gone + (hash + 1) % 2;
                let expected = (left > 0).then_some(left as usize);
                assert_eq!(len(&store, &hash.to_string()), expected, "after {second} s");
            }
        }
        assert!(store.all_deadlines_have_timers());
    }
    assert_eq!((store.len() as u64, store.timers()), (HASHES / 2, 0));
    store.flush_all();
    assert_eq!(store.used_memory(), empty);
}

/// Many hashes at the same time go one after the other, and not a field of each at a time. Clients only hear of one more than
/// once if a step ends in the middle of it.
#[test]
fn a_hash_goes_at_once_if_there_is_room() {
    const HASHES: u64 = 1_000;
    let mut store = ShardStore::new(1).starting_at(UnixMillis(TODAY));
    for hash in 0..HASHES {
        let fields = (0..=hash % 30).map(|n| (n.to_string(), TODAY + 1_000));
        set_hash(&mut store, &hash.to_string(), fields);
    }
    notify::set_command_flags(NotifyFlags::parse("KEA").unwrap());
    let now = UnixMillis(TODAY + 1_200);
    let mut steps = 0;
    while store.has_overdue(now) {
        store.expire_due(now, 100);
        steps += 1;
        assert!(steps <= 200, "there is no end");
    }
    // Each of them removes as many fields as it may.
    assert_eq!(
        steps,
        (0..HASHES)
            .map(|hash| hash % 30 + 1)
            .sum::<u64>()
            .div_ceil(100)
    );
    let mut told = BTreeMap::new();
    for event in notify::drain() {
        *told.entry((event.event, event.key)).or_insert(0) += 1;
    }
    let of_hashes = told.iter().filter(|((event, _), _)| *event == "hexpired");
    let times: Vec<u64> = of_hashes.map(|(_, times)| *times).collect();
    assert_eq!(times.len() as u64, HASHES);
    assert!(times.iter().sum::<u64>() < HASHES + steps);
    assert_eq!(told.len() as u64, 2 * HASHES, "and once that it has gone");
    notify::set_command_flags(NotifyFlags::default());
}

/// As long as there is something left to do, the store says so. Nobody has to wait for all of it, neither a command nor the
/// keys whose time is up as well.
#[test]
fn a_hash_with_very_many_fields_goes_in_small_steps() {
    const FIELDS: usize = 100_000;
    let mut store = ShardStore::new(1).starting_at(UnixMillis(TODAY));
    let deadline = TODAY + 1_000;
    for (key, stays) in [("large", 1), ("gone", 0)] {
        let fields = (0..FIELDS).map(|n| (n.to_string(), deadline));
        let stays = (0..stays).map(|n| (format!("stays {n}"), 0));
        set_hash(&mut store, key, fields.chain(stays));
    }
    for i in 0..250 {
        set(&mut store, i, deadline);
    }
    let now = UnixMillis(deadline + 200);
    let all = |store: &ShardStore| ["large", "gone"].map(|key| len(store, key).unwrap_or(0));
    let (mut calls, mut keys) = (0, 0);
    while store.has_overdue(now) {
        let before: usize = all(&store).iter().sum();
        keys += store.expire_due(now, 100);
        calls += 1;
        let gone = before - all(&store).iter().sum::<usize>();
        assert_eq!(gone, 100, "with one call");
        assert!(store.all_deadlines_have_timers());
        assert_eq!(keys == 250, calls >= 3, "{keys} keys after {calls} calls");
        assert!(calls <= 2_000, "there is no end");
    }
    assert_eq!(calls, 2_000);
    assert_eq!((all(&store), store.len(), store.timers()), ([1, 0], 1, 0));
}

/// The timers of a store that does not know the time come out as soon as it hears it, because all the
/// deadlines are too far from 1970 to count.
#[test]
fn a_timer_that_comes_out_too_early_goes_back() {
    let mut store = ShardStore::new(1);
    let deadline = TODAY + 3_600_000;
    for i in 0..100 {
        set(&mut store, i, deadline);
    }
    for now in [TODAY, TODAY + 200, deadline - 200] {
        assert_eq!(expire(&mut store, now), 0);
        assert_eq!((store.len(), store.timers()), (100, 100));
        assert!(store.all_deadlines_have_timers());
    }
    assert_eq!(expire(&mut store, deadline + 200), 100);
}

#[test]
fn a_timer_that_has_come_out_is_not_counted_any_more() {
    let mut store = ShardStore::new(1).starting_at(UnixMillis(TODAY));
    set(&mut store, 0, TODAY + 3_600_000);
    let one_key = store.used_memory();
    for i in 1..=5_000 {
        set(&mut store, i, TODAY + 1_000);
    }
    assert_eq!(expire(&mut store, TODAY + 1_200), 5_000);
    let counted = store.used_memory();
    // This brings the count up to date, if it is not.
    store.trim_timers(0);
    assert_eq!(store.used_memory(), counted);
    // Less than two bytes for each of the others. (With hashbrown's index some of the tables that they
    // were in stay, which are up to 3 KB.)
    assert!(
        counted < one_key + 10_000,
        "{one_key} bytes, then {counted}"
    );
}

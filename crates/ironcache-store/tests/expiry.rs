// SPDX-License-Identifier: MIT OR Apache-2.0
//! Removing expired keys that nobody asks for (EXPIRATION.md): each key goes after its deadline and
//! none before, however many there are.

use ironcache_storage::{ActiveExpiry, ExpireWrite, NewValue, Store, UnixMillis};
use ironcache_store::ShardStore;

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

/// Remove what is due at `now`, a few keys at a time. Returns how many there were.
fn expire(store: &mut ShardStore, now: u64) -> u64 {
    let mut removed = 0;
    while store.has_overdue(UnixMillis(now)) {
        removed += store.expire_due(UnixMillis(now), 100);
    }
    removed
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

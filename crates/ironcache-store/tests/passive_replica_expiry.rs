// SPDX-License-Identifier: MIT OR Apache-2.0
//! A store that is the copy of another one does not show a key whose time is up, but the key stays until the other
//! store has removed it. So a read on a replica changes nothing, and `expired_keys` counts each key once.

use bytes::Bytes;
use ironcache_config::notify::{self, NotifyFlags};
use ironcache_storage::{ActiveExpiry, ExpireWrite, NewValue, Store, UnixMillis};
use ironcache_store::ShardStore;
use std::collections::BTreeMap;

#[test]
fn passive_replica_read_reports_due_key_absent_without_removing_it() {
    let mut s = ShardStore::new(16);
    // A key whose deadline is t=10.
    s.upsert(
        0,
        b"k",
        NewValue::Bytes(b"v"),
        ExpireWrite::Set(UnixMillis(10)),
        UnixMillis(0),
    );

    // Mark the shard a passive replica.
    s.set_passive(true);
    assert!(s.is_passive());

    // At t=100 the key is due. A passive read reports it ABSENT (logically expired)...
    assert!(
        s.read(0, b"k", UnixMillis(100)).is_none(),
        "a due key reads as absent on a passive replica"
    );
    // So it does for a command that reads several keys.
    let keys = [Bytes::from_static(b"none"), Bytes::from_static(b"k")];
    for (now, is_there) in [(10, true), (100, false)] {
        let found = s.read_all(0, &keys, UnixMillis(now));
        let found: Vec<bool> = found.iter().map(Option::is_some).collect();
        assert_eq!(found, [false, is_there], "at {now}");
    }
    // ...but it is NOT physically removed: no lazy-expiry reclamation is counted.
    assert_eq!(
        s.take_lazy_expired(),
        0,
        "a passive replica must NOT physically remove a key on read"
    );

    // Clear passive (the analog of a promotion). The SAME read at t=100 now physically reaps
    // the key (the active lazy-expiry path runs), proving the entry was still resident the
    // whole time under passive mode.
    s.set_passive(false);
    assert!(s.read(0, b"k", UnixMillis(100)).is_none());
    assert_eq!(
        s.take_lazy_expired(),
        1,
        "after clearing passive, the still-resident due key is reaped on read"
    );
}

/// The primary removes a key once its time is up, so its replicas hear of that after the deadline.
#[test]
fn passive_replica_removes_a_due_key_when_the_primary_has_removed_it() {
    let mut s = ShardStore::new(16);
    let empty = s.used_memory();
    let deadline = ExpireWrite::Set(UnixMillis(10));
    s.upsert(0, b"k", NewValue::Bytes(b"v"), deadline, UnixMillis(0));
    s.set_passive(true);

    assert!(s.delete(0, b"k", UnixMillis(100)));
    assert_eq!(s.len(), 0);
    s.trim_timers(0); // The background cycle does this, and the timer of the key goes, too.
    assert_eq!(s.used_memory(), empty);
    assert_eq!(s.take_lazy_expired(), 0, "the primary has counted it");
    assert!(!s.delete(0, b"k", UnixMillis(100)), "it is gone");
}

/// The primary may have been started again. Then it has left out some keys, and does not know which ones. But it does know up to
/// which deadline it has none any more.
#[test]
fn passive_replica_removes_what_is_gone_at_the_primary() {
    // By the clock of the replica, the time of all of them is up.
    let now = UnixMillis(1_000_000);
    let mut s = ShardStore::new(1);
    let deadlines = [("a", 1_000), ("b", 2_000), ("c", 2_050), ("d", 2_100)];
    for (key, deadline) in deadlines {
        let deadline = ExpireWrite::Set(UnixMillis(deadline));
        s.upsert(
            0,
            key.as_bytes(),
            NewValue::Bytes(b"v"),
            deadline,
            UnixMillis(0),
        );
    }
    let nothing = ExpireWrite::Clear;
    s.upsert(0, b"e", NewValue::Bytes(b"v"), nothing, UnixMillis(0));
    s.set_passive(true);
    notify::set_command_flags(NotifyFlags::parse("KEA").unwrap());

    let left = |s: &ShardStore| -> String {
        let is_there = |key: &char| s.peek(0, key.to_string().as_bytes()).is_some();
        "abcde".chars().filter(is_there).collect()
    };
    assert!(!s.has_overdue(now), "the primary has not said anything yet");
    assert_eq!((s.expire_due(now, 10), &*left(&s)), (0, "abcde"));
    let said = [
        (Some(1_000), "abcde"),
        (Some(2_000), "bcde"),
        (None, "bcde"),
        (Some(2_100), "de"),
    ];
    for (before, expected) in said {
        s.set_gone_there(before.map(UnixMillis));
        assert_eq!(s.expire_due(now, 10), 0, "the primary has counted them");
        assert_eq!(left(&s), expected, "nothing before {before:?}");
        assert!(!s.has_overdue(now));
    }
    assert_eq!(s.take_lazy_expired(), 0);
    assert!(
        notify::drain().is_empty(),
        "the primary has told its clients"
    );

    // It is another primary now, and that has not said anything.
    s.set_gone_there(Some(now));
    assert!(s.has_overdue(now));
    s.set_passive(true);
    assert!(!s.has_overdue(now));
    // The node is a primary itself, and it does not matter any more what another one has.
    s.set_passive(false);
    s.set_gone_there(Some(UnixMillis(u64::MAX)));
    assert_eq!((s.expire_due(UnixMillis(2_050), 10), &*left(&s)), (0, "de"));
    assert_eq!((s.expire_due(now, 10), &*left(&s)), (1, "e"));
    assert_eq!(notify::drain().len(), 1);
    notify::set_command_flags(NotifyFlags::default());
}

/// A store must not say too much about itself: its replicas remove whatever they still have of that.
#[test]
fn a_store_only_says_that_keys_are_gone_when_they_are() {
    let ms = UnixMillis;
    let mut s = ShardStore::new(1).starting_at(ms(10_020));
    let set = |s: &mut ShardStore, keys: &[u8], deadline, now| {
        for key in keys {
            let deadline = ExpireWrite::Set(ms(deadline));
            s.upsert(0, &[*key], NewValue::Bytes(b"v"), deadline, ms(now));
        }
    };
    set(&mut s, b"abc", 10_550, 10_020);
    assert_eq!(s.gone_before(), Some(ms(10_000)), "nobody has looked");
    // There is more to do than what may be done at once.
    assert_eq!(s.expire_due(ms(90_050), 2), 2);
    assert_eq!(s.gone_before(), Some(ms(10_500)));
    assert_eq!(s.expire_due(ms(90_050), 2), 1);
    assert_eq!(s.gone_before(), Some(ms(90_000)));
    // The clock was set back. The timers wait for it, but there can be new keys with earlier deadlines.
    assert_eq!(s.expire_due(ms(80_050), 2), 0);
    assert_eq!(s.gone_before(), Some(ms(90_000)));
    set(&mut s, b"d", 80_550, 80_050);
    let later = [
        (80_050, None, 1),
        (80_650, None, 1),
        (90_050, None, 1),
        (90_150, Some(90_100), 0),
    ];
    for (now, before, keys) in later {
        s.expire_due(ms(now), 2);
        let expected = (before.map(ms), keys);
        assert_eq!((s.gone_before(), s.len()), expected, "at {now}");
    }
}

/// Numbers that look random and are the same in every run.
fn numbers(mut state: u64) -> impl FnMut(u64) -> u64 {
    move |below| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % below
    }
}

/// The primary is started again now and then, without the keys whose time was up. Nobody tells its replica which ones these were.
#[test]
fn passive_replica_ends_up_with_the_same_keys_as_its_primary() {
    /// The clock of the replica is wrong by so much. That is not always worth it to begin anew with its timers.
    const AHEAD: [u64; 3] = [0, 5_000, 3_600_000];
    let deadlines = |store: &ShardStore| -> BTreeMap<Vec<u8>, Option<UnixMillis>> {
        let entries = store.entries();
        let deadlines = entries.map(|(_, entry)| (entry.key().to_vec(), entry.expire_at()));
        deadlines.collect()
    };
    for seed in 0..60 {
        let mut number = numbers(seed);
        let ahead = AHEAD[seed as usize % 3];
        let sets_the_clock_back = seed % 2 == 1;
        // The replica does not find the time for all of its work.
        let is_busy = seed % 4 > 1;
        let mut now = 1_797_000_000_050;
        let mut primary = ShardStore::new(1).starting_at(UnixMillis(now));
        let mut replica = ShardStore::new(1).starting_at(UnixMillis(now + ahead));
        replica.set_passive(true);
        for step in 0..500 {
            if sets_the_clock_back && number(50) == 0 {
                now -= number(120_000);
            }
            let key = format!("k{}", number(50));
            let expire = match number(4) {
                0 => ExpireWrite::Clear,
                _ => ExpireWrite::Set(UnixMillis(now + number(10_u64.pow(1 + step % 5)))),
            };
            replica.set_gone_there(None);
            for store in [&mut primary, &mut replica] {
                let value = NewValue::Bytes(b"v");
                store.upsert(0, key.as_bytes(), value, expire, UnixMillis(now));
            }
            now += number(1_000);
            if number(20) == 0 {
                let entries = primary.entries().map(|(_, entry)| entry.to_kvobj());
                let snapshot: Vec<_> = entries.collect();
                now += number(5_000);
                primary = ShardStore::new(1).starting_at(UnixMillis(now));
                for object in snapshot {
                    if object.expire_at.is_none_or(|at| at >= UnixMillis(now)) {
                        primary.insert_object(0, object);
                    }
                }
            }

            // Sometimes it does not get everything done either.
            let calls = if number(3) == 0 { 1 } else { usize::MAX };
            for _ in 0..calls {
                primary.expire_due(UnixMillis(now), 3);
                if !primary.has_overdue(UnixMillis(now)) {
                    break;
                }
            }
            let gone_before = primary.gone_before();
            replica.set_gone_there(gone_before);
            // Its own clock does not matter.
            let calls = if is_busy { 1 } else { usize::MAX };
            for _ in 0..calls {
                assert_eq!(replica.expire_due(UnixMillis(0), 1), 0);
                if !replica.has_overdue(UnixMillis(0)) {
                    break;
                }
            }
            let (its, own) = (deadlines(&replica), deadlines(&primary));
            let has = |(key, deadline)| its.get(key) == Some(deadline);
            assert!(own.iter().all(has), "seed {seed}, step {step}");
            if ahead == 0 && !sets_the_clock_back && !is_busy {
                let is_over = |at: &UnixMillis| Some(*at) < gone_before;
                assert!(
                    !its.values().flatten().any(is_over),
                    "seed {seed}, step {step}"
                );
            }
        }
        now += 86_400_000;
        while primary.has_overdue(UnixMillis(now)) {
            primary.expire_due(UnixMillis(now), 100);
        }
        replica.set_gone_there(primary.gone_before());
        while replica.has_overdue(UnixMillis(0)) {
            replica.expire_due(UnixMillis(0), 100);
        }
        assert!(!primary.is_empty());
        assert_eq!(deadlines(&replica), deadlines(&primary), "seed {seed}");
    }
}

#[test]
fn non_passive_store_reaps_due_key_on_read_as_before() {
    // The default (non-passive) lazy-on-read expiry is unchanged: a due key is physically
    // removed on the read that observes it.
    let mut s = ShardStore::new(16);
    s.upsert(
        0,
        b"k",
        NewValue::Bytes(b"v"),
        ExpireWrite::Set(UnixMillis(10)),
        UnixMillis(0),
    );
    assert!(s.read(0, b"k", UnixMillis(100)).is_none());
    assert_eq!(
        s.take_lazy_expired(),
        1,
        "the default path reaps a due key on read"
    );
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What each `maxmemory-policy` keeps, and what it drops, once a shard is full (EVICTION.md).
//!
//! `eviction.rs` covers freeing memory down to the budget; this file covers the CHOICE of key.
//! Every store here is driven the way the server drives it: make room first, then write.

use bytes::Bytes;
use ironcache_eviction::{Policy, REDIS_POLICY_NAMES, map_policy_name};
use ironcache_storage::{
    Admit, CountingAccounting, EncodingThresholds, ExpireWrite, Keyspace, MoveMode, NewValue,
    NewValueOwned, PolicySwap, RmwAction, RmwEntry, RmwStep, SetValue, Store, UnixMillis,
};
use ironcache_store::ShardStore;
use ironcache_store::kvobj::KvObj;

type TestStore = ShardStore<Policy, CountingAccounting>;

const NOW: UnixMillis = UnixMillis(0);
const VALUE: [u8; 100] = [b'v'; 100];

fn store(policy: &str) -> TestStore {
    let policy = map_policy_name(policy, 7).expect("a Redis policy name");
    ShardStore::with_hooks(2, policy, CountingAccounting::new())
}

fn set(st: &mut TestStore, key: &str) {
    st.upsert(
        0,
        key.as_bytes(),
        NewValue::Bytes(&VALUE),
        ExpireWrite::Clear,
        NOW,
    );
}

fn set_until(st: &mut TestStore, key: &str, deadline: u64) {
    st.upsert(
        0,
        key.as_bytes(),
        NewValue::Bytes(&VALUE),
        ExpireWrite::Set(UnixMillis(deadline)),
        NOW,
    );
}

/// `EXPIRE`: move the deadline of a live key and leave its value alone.
fn expire(st: &mut TestStore, key: &str, deadline: u64) {
    st.rmw(0, key.as_bytes(), NOW, |_| RmwStep {
        action: RmwAction::Keep,
        expire: ExpireWrite::Set(UnixMillis(deadline)),
        reply: (),
    });
}

fn get(st: &mut TestStore, key: &str) -> bool {
    st.read(0, key.as_bytes(), NOW).is_some()
}

/// Whether the key is stored, without counting as a use of it.
fn has(st: &mut TestStore, key: &str) -> bool {
    st.contains(0, key.as_bytes(), NOW)
}

/// A cache-aside client: read the key and, on a miss, make room and store it. True on a hit.
fn fetch(st: &mut TestStore, key: &str, room: u64) -> bool {
    if get(st, key) {
        return true;
    }
    st.evict_to_fit(room, NOW);
    set(st, key);
    false
}

/// Evict exactly `n` keys.
fn evict(st: &mut TestStore, n: u64) {
    for _ in 0..n {
        assert_eq!(st.evict_to_fit(st.used_memory() - 1, NOW), 1);
    }
}

fn freq(st: &TestStore, key: &str) -> u8 {
    st.access_freq(0, key.as_bytes())
        .expect("an LFU policy reports a frequency")
}

/// A full cache, everything in it used, and then the application moves on to keys that would fit
/// three times over. They have to replace the old ones.
fn new_keys_get_in(policy: &str, during_a_save: bool) {
    let mut st = store(policy);
    for i in 0..3_000 {
        set(&mut st, &format!("old{i:05}"));
    }
    for i in 0..3_000 {
        assert!(get(&mut st, &format!("old{i:05}")));
    }
    let room = st.used_memory();
    let _frozen = during_a_save.then(|| st.freeze());
    let mut hits = [0; 4];
    for pass in &mut hits {
        for i in 0..1_000 {
            *pass += usize::from(fetch(&mut st, &format!("new{i:05}"), room));
        }
    }
    assert!(
        hits[2] > 900 && hits[3] > 900,
        "{policy}: hits per 1,000 requests, pass by pass: {hits:?}"
    );
}

#[test]
fn new_keys_get_in_when_every_stored_key_was_read_once() {
    for policy in ["allkeys-lru", "allkeys-lfu", "allkeys-random"] {
        new_keys_get_in(policy, false);
    }
}

#[test]
fn new_keys_get_in_during_a_save_as_well() {
    for policy in ["allkeys-lru", "allkeys-lfu", "allkeys-random"] {
        new_keys_get_in(policy, true);
    }
}

#[test]
fn a_popular_key_stays_while_it_is_used_and_goes_once_it_is_not() {
    for policy in ["allkeys-lru", "allkeys-lfu"] {
        let mut st = store(policy);
        for i in 0..1_000 {
            set(&mut st, &format!("fill{i:05}"));
        }
        for key in ["was-popular", "still-popular"] {
            set(&mut st, key);
            for _ in 0..100 {
                assert!(get(&mut st, key));
            }
        }
        let room = st.used_memory();
        for i in 0..40_000 {
            if i % 10 == 0 {
                assert!(get(&mut st, "still-popular"), "{policy}: gone after {i}");
            }
            fetch(&mut st, &format!("one-off{i}"), room);
        }
        assert!(
            !has(&mut st, "was-popular"),
            "{policy}: unused for 40,000 inserts into a cache of 1,000 keys, and still there"
        );
    }
}

#[test]
fn lfu_keeps_the_key_used_more_often_for_longer() {
    let mut st = store("allkeys-lfu");
    for i in 0..1_000 {
        set(&mut st, &format!("fill{i:05}"));
    }
    for (key, reads) in [("often", 200), ("seldom", 3)] {
        set(&mut st, key);
        for _ in 0..reads {
            assert!(get(&mut st, key));
        }
    }
    let room = st.used_memory();
    let mut gone = [None; 2];
    for i in 0..60_000 {
        fetch(&mut st, &format!("one-off{i}"), room);
        for (at, key) in gone.iter_mut().zip(["seldom", "often"]) {
            if at.is_none() && !has(&mut st, key) {
                *at = Some(i);
            }
        }
    }
    let [Some(seldom), Some(often)] = gone else {
        panic!("an unused key was never dropped: {gone:?}");
    };
    assert!(
        often > 2 * seldom,
        "seldom left at {seldom}, often at {often}"
    );
}

/// A command like SUNIONSTORE reads several keys and writes one more. It has used all of them.
#[test]
fn a_command_uses_all_of_its_keys() {
    let mut st = store("allkeys-lfu");
    for key in ["a", "b", "to", "other"] {
        set(&mut st, key);
    }
    let fresh = freq(&st, "other");
    let keys = ["a", "none", "b", "a"].map(Bytes::from);
    let found = st.read_all(0, &keys, NOW);
    let found: Vec<bool> = found.iter().map(Option::is_some).collect();
    assert_eq!(found, [true, false, true, true]);
    st.put_zset(0, b"to", [(&b"member"[..], 1.0)].into_iter(), NOW);
    let mut members = TestStore::new_set();
    members.add(b"member", &st.encoding_thresholds());
    st.put_set(0, b"to", members, NOW);
    let used = ["a", "b", "to", "other"].map(|key| freq(&st, key) - fresh);
    assert_eq!(used, [2, 1, 2, 0]);
}

#[test]
fn lfu_frequency_counts_reads_and_overwrites_and_keeps_rising() {
    for policy in ["allkeys-lfu", "volatile-lfu"] {
        let mut st = store(policy);
        set_until(&mut st, "k", 1_000);
        let fresh = freq(&st, "k");
        for _ in 0..5 {
            assert!(get(&mut st, "k"));
        }
        assert_eq!(freq(&st, "k"), fresh + 5, "{policy}: a read counts once");
        for _ in 0..4 {
            set_until(&mut st, "k", 1_000);
        }
        assert_eq!(freq(&st, "k"), fresh + 9, "{policy}: so does an overwrite");
        // `EXISTS`, `TYPE` and `OBJECT FREQ` itself look at a key without using it.
        assert!(has(&mut st, "k"));
        st.type_of(0, b"k", NOW);
        assert_eq!(freq(&st, "k"), fresh + 9);

        // Still telling 100, 1,000, 10,000 and 100,000 uses apart.
        let mut last = freq(&st, "k");
        let mut reads = 0;
        for target in [100, 1_000, 10_000, 100_000] {
            while reads < target {
                assert!(get(&mut st, "k"));
                reads += 1;
            }
            assert!(
                freq(&st, "k") > last + 5,
                "{policy}: flat by {target} reads"
            );
            last = freq(&st, "k");
        }
    }
    for policy in REDIS_POLICY_NAMES {
        if !policy.ends_with("lfu") {
            let mut st = store(policy);
            set(&mut st, "k");
            assert_eq!(
                st.access_freq(0, b"k"),
                None,
                "{policy} is not an LFU policy"
            );
        }
    }
}

#[test]
fn volatile_ttl_drops_the_nearest_deadline_first() {
    let mut st = store("volatile-ttl");
    set(&mut st, "no-deadline");
    // Deadlines in an order the names say nothing about.
    for i in 0..50u64 {
        set_until(&mut st, &format!("k{:02}", i * 37 % 50), 1_000 + i);
    }
    evict(&mut st, 20);
    for i in 0..50u64 {
        assert_eq!(
            has(&mut st, &format!("k{:02}", i * 37 % 50)),
            i >= 20,
            "the key with the {i}th nearest deadline"
        );
    }
    assert!(has(&mut st, "no-deadline"));
}

#[test]
fn volatile_ttl_stays_close_to_that_order_in_a_large_store() {
    // Not exact here: the keys are sampled, not sorted. (Redis samples 5 at a time, and would get
    // some 800 of these 2,000 right.)
    let mut st = store("volatile-ttl");
    let name = |i: u64| format!("k{:05}", i * 7_919 % 20_000);
    for i in 0..20_000u64 {
        set_until(&mut st, &name(i), 1_000 + i);
    }
    evict(&mut st, 2_000);
    let gone: Vec<u64> = (0..20_000).filter(|&i| !has(&mut st, &name(i))).collect();
    let right = gone.iter().filter(|&&i| i < 2_000).count();
    assert!(
        right > 1_600,
        "{right} of 2,000 were among the nearest 2,000"
    );
    assert!(gone.iter().all(|&i| i < 8_000), "{:?}", gone.last());
}

#[test]
fn volatile_ttl_spares_a_key_whose_deadline_has_moved() {
    // A session that is refreshed on each visit. The store may already have picked it as one of
    // the next to go; the new deadline has to count.
    let mut st = store("volatile-ttl");
    for i in 0..50u64 {
        set_until(&mut st, &format!("k{i:02}"), 1_000 + i);
    }
    evict(&mut st, 1);
    for i in 1..49 {
        expire(&mut st, &format!("k{i:02}"), 9_000 + i);
    }
    evict(&mut st, 1);
    assert!(!has(&mut st, "k00") && !has(&mut st, "k49"));
    assert_eq!(st.len(), 48);
}

#[test]
fn volatile_policies_find_a_few_keys_with_a_deadline_among_many_without() {
    for policy in REDIS_POLICY_NAMES {
        if !policy.starts_with("volatile") {
            continue;
        }
        let mut st = store(policy);
        for i in 0..3_000 {
            set(&mut st, &format!("keep{i:05}"));
        }
        for i in 0..3 {
            set_until(&mut st, &format!("session{i}"), 1_000);
            assert!(get(&mut st, &format!("session{i}")));
        }
        assert_eq!(st.evict_to_fit(0, NOW), 3, "{policy}");
        assert_eq!(st.len(), 3_000, "{policy}");
        assert_eq!(
            st.evict_to_fit(0, NOW),
            0,
            "{policy}: nothing left to evict"
        );
    }
}

#[test]
fn a_deadline_makes_a_key_evictable_however_it_was_attached() {
    type Attach = fn(&mut TestStore);
    let at = UnixMillis(1_000);
    let ways: [(&str, Attach); 8] = [
        ("SET EX", |st| set_until(st, "k", 1_000)),
        ("SET, then EXPIRE", |st| {
            set(st, "k");
            expire(st, "k", 1_000);
        }),
        ("RPUSH, then EXPIRE", |st| {
            push(st, "k", ExpireWrite::Unchanged);
            expire(st, "k", 1_000);
        }),
        ("RPUSH and a deadline in one step", |st| {
            push(st, "k", ExpireWrite::Unchanged);
            push(st, "k", ExpireWrite::Set(UnixMillis(1_000)));
        }),
        ("RENAME", |st| {
            set_until(st, "from", 1_000);
            st.move_object(0, b"from", 0, b"k", MoveMode::Rename, false, NOW);
        }),
        ("MOVE to another database", |st| {
            set_until(st, "k", 1_000);
            st.move_object(0, b"k", 1, b"k", MoveMode::Rename, false, NOW);
        }),
        ("SWAPDB", |st| {
            set_until(st, "k", 1_000);
            st.swap_db(0, 1);
        }),
        ("loaded from a snapshot", |st| {
            st.insert_object(0, KvObj::from_bytes(b"k", b"v", Some(UnixMillis(1_000))));
        }),
    ];
    for (way, attach) in ways {
        let mut st = store("volatile-lru");
        set(&mut st, "keep");
        // Look for victims once before there is one, so the store has had the chance to conclude
        // that no key has a deadline.
        assert_eq!(st.evict_to_fit(0, NOW), 0);
        attach(&mut st);
        assert_eq!(st.len(), 2, "{way}");
        assert_eq!(st.evict_to_fit(0, at), 1, "{way}");
        assert_eq!(st.len(), 1, "{way}");
    }
}

/// `RPUSH key v`, with whatever it should do to the deadline.
fn push(st: &mut TestStore, key: &str, expire: ExpireWrite) {
    st.rmw_mut(0, key.as_bytes(), NOW, |entry| {
        let action = match entry {
            RmwEntry::OccupiedMut(mut e) => {
                let list = e.as_list_mut().expect("a list");
                list.push_back(b"v", &EncodingThresholds::defaults());
                RmwAction::Mutated
            }
            _ => RmwAction::Insert(NewValueOwned::List(vec![b"v".to_vec()])),
        };
        RmwStep {
            action,
            expire,
            reply: (),
        }
    });
}

#[test]
fn eviction_replays_identically() {
    // ADR-0003: the same commands must evict the same keys. Each store hashes its tables with a
    // different random seed, so a choice that leaned on where a key happens to sit would differ.
    for policy in REDIS_POLICY_NAMES {
        let run = || {
            let mut st = store(policy);
            for i in 0..600u32 {
                let key = format!("k{i}");
                if i % 3 == 0 {
                    set(&mut st, &key);
                } else {
                    set_until(&mut st, &key, u64::from(1_000 + i * 31 % 97));
                }
                st.upsert(1, key.as_bytes(), NewValue::Int(1), ExpireWrite::Clear, NOW);
            }
            for round in 0..40u32 {
                for i in 0..600 {
                    if (i * 7 + round) % 11 < 3 {
                        get(&mut st, &format!("k{i}"));
                    }
                }
                // How many bytes there are to evict depends a little on where the keys sit, because
                // the tables count as well, so this evicts by number. (800 keys have no deadline.)
                let left = 1_200 - 9 * round as usize;
                while policy != "noeviction" && st.len() > left {
                    evict(&mut st, 1);
                }
                set_until(&mut st, &format!("late{round}"), 2_000);
            }
            let mut left: Vec<String> = Vec::new();
            for db in 0..2 {
                for i in 0..600 {
                    let key = format!("k{i}");
                    if st.contains(db, key.as_bytes(), NOW) {
                        left.push(format!("{db}/{key}"));
                    }
                }
            }
            left
        };
        let first = run();
        for _ in 0..5 {
            assert_eq!(run(), first, "{policy}");
        }
    }
}

#[test]
fn switching_the_policy_takes_effect_at_once_and_keeps_what_was_learned() {
    // `CONFIG SET maxmemory-policy` on a full server. The keys in use must not be the first to go.
    let mut st = store("noeviction");
    for i in 0..500 {
        set(&mut st, &format!("used{i:03}"));
        set(&mut st, &format!("idle{i:03}"));
        for _ in 0..3 {
            assert!(get(&mut st, &format!("used{i:03}")));
        }
    }
    assert_eq!(st.evict_to_fit(0, NOW), 0);
    assert!(st.set_policy_by_name("allkeys-lru", 1));
    evict(&mut st, 400);
    for i in 0..500 {
        assert!(has(&mut st, &format!("used{i:03}")));
    }
    // From there to volatile-ttl, which has nothing to work with, and back.
    assert!(st.set_policy_by_name("volatile-ttl", 1));
    assert_eq!(st.evict_to_fit(0, NOW), 0);
    assert!(st.set_policy_by_name("allkeys-lfu", 1));
    evict(&mut st, 50);
    assert_eq!(st.len(), 550);
    for i in 0..500 {
        assert!(has(&mut st, &format!("used{i:03}")));
    }
}

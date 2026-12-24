// SPDX-License-Identifier: MIT OR Apache-2.0
//! Integration: the per-shard store driving a real eviction policy through
//! evict-to-fit + the memory ceiling (EVICTION.md, ADMISSION.md, ADR-0007/0032).
//!
//! These exercise the store's `evict_to_fit`, which picks its victims from what each entry
//! carries (a usage counter and a deadline):
//! - UNDER budget: `evict_to_fit` is a no-op (frees nothing, does not even look).
//! - OVER budget (cache mode): it frees keys to fit, and no more. A key in use survives over
//!   one that was never read.
//! - `noeviction`: frees nothing (the -OOM path).
//! - `volatile-*`: only frees TTL-bearing keys (a non-TTL key is never a candidate).
//!
//! Which keys each policy prefers is covered by `eviction_policies.rs`.
//!
//! The store is constructed with an explicit policy via `with_hooks` (the binary's
//! wiring path).

use ironcache_eviction::{Policy, map_policy_name};
use ironcache_storage::{
    Admit, ExpireWrite, NewValue, RmwAction, RmwEntry, RmwStep, Store, UnixMillis,
};
use ironcache_store::ShardStore;

type PolicyStore = ShardStore<Policy, ironcache_storage::CountingAccounting>;

fn store_with(policy: Policy) -> PolicyStore {
    ShardStore::with_hooks(16, policy, ironcache_storage::CountingAccounting::new())
}

fn store_with_name(name: &str) -> PolicyStore {
    store_with(map_policy_name(name, 42).expect("a Redis policy name"))
}

/// Blind-set a key with a 100-byte value and no TTL.
fn set(st: &mut PolicyStore, key: &[u8]) {
    let val = vec![b'v'; 100];
    st.upsert(
        0,
        key,
        NewValue::Bytes(&val),
        ExpireWrite::Clear,
        UnixMillis(0),
    );
}

/// Blind-set a key with a 100-byte value and a TTL deadline.
fn set_ttl(st: &mut PolicyStore, key: &[u8], deadline: u64) {
    let val = vec![b'v'; 100];
    st.upsert(
        0,
        key,
        NewValue::Bytes(&val),
        ExpireWrite::Set(UnixMillis(deadline)),
        UnixMillis(0),
    );
}

#[test]
fn cache_mode_evicts_to_fit_under_budget() {
    let mut st = store_with(Policy::cache_default());
    // Write well past a small budget.
    for i in 0u32..50 {
        set(&mut st, format!("key{i}").as_bytes());
    }
    let before = st.used_memory();
    assert!(before > 1_000, "expected the writes to exceed the budget");

    // Evict to a 1000-byte budget: used_memory must drop to at or below it (strict
    // `>` over-limit semantics: eviction frees down to `used <= budget`), and at least
    // one entry must have been evicted.
    let budget = 1_000u64;
    let evicted = st.evict_to_fit(budget, UnixMillis(0));
    assert!(evicted > 0, "cache mode must evict to fit the budget");
    assert!(
        st.used_memory() <= budget,
        "used_memory {} not within budget {budget}",
        st.used_memory()
    );
}

#[test]
fn noeviction_frees_nothing_over_budget() {
    let mut st = store_with(Policy::NoEviction);
    for i in 0u32..10 {
        set(&mut st, format!("k{i}").as_bytes());
    }
    let before = st.used_memory();
    assert!(before > 500);
    // noeviction never selects a victim: evict_to_fit frees nothing and used_memory
    // is unchanged (the dispatch layer will reply -OOM instead).
    let evicted = st.evict_to_fit(100, UnixMillis(0));
    assert_eq!(evicted, 0, "noeviction must evict nothing");
    assert_eq!(st.used_memory(), before, "used_memory must be unchanged");
    assert!(
        !st.policy_evicts(),
        "noeviction policy_evicts() must be false"
    );
}

#[test]
fn cache_mode_under_budget_is_a_noop() {
    let mut st = store_with(Policy::cache_default());
    set(&mut st, b"a");
    let before = st.used_memory();
    // Budget far above usage: no eviction.
    let evicted = st.evict_to_fit(1_000_000, UnixMillis(0));
    assert_eq!(evicted, 0);
    assert_eq!(st.used_memory(), before);
}

#[test]
fn cross_db_eviction_tie_break_is_deterministic() {
    // The same key bytes can be resident in two dbs at the same frequency, so the two
    // eviction candidates differ ONLY in `db`. Which one goes must not depend on anything
    // that varies from run to run, such as the per-table RANDOMIZED iteration order
    // (ADR-0003). We force exactly one eviction over many FRESH stores (each with a fresh
    // randomized hash state) and assert the LOWER db index is ALWAYS the victim; a
    // regression would flip some iterations.
    for _ in 0..64 {
        let mut st = store_with(Policy::cache_default());
        let v = vec![b'v'; 100];
        // Identical (freq 0, scan_hash, key) in db 0 and db 1; differ only in db.
        st.upsert(
            0,
            b"TIE",
            NewValue::Bytes(&v),
            ExpireWrite::Clear,
            UnixMillis(0),
        );
        st.upsert(
            1,
            b"TIE",
            NewValue::Bytes(&v),
            ExpireWrite::Clear,
            UnixMillis(0),
        );
        let two = st.used_memory();
        // Budget fits exactly one of the two equal-size copies: exactly one eviction.
        let evicted = st.evict_to_fit(two / 2, UnixMillis(0));
        assert_eq!(
            evicted, 1,
            "exactly one of the two tied copies must be evicted"
        );
        assert!(
            st.read(0, b"TIE", UnixMillis(0)).is_none(),
            "the lower-db (db 0) copy must be the deterministic victim"
        );
        assert!(
            st.read(1, b"TIE", UnixMillis(0)).is_some(),
            "the higher-db (db 1) copy must survive"
        );
    }
}

#[test]
fn pooled_eviction_is_deterministic_across_pool_carryover() {
    // A search for victims can find more than are needed, and the store CARRIES the rest over to
    // the next `evict_to_fit` call. Drive the SAME multi-call sequence (warm a subset, then
    // several partial evictions that leave victims for the next call) on many FRESH stores --
    // each with a fresh randomized table hash state -- and assert the final resident keyset is
    // IDENTICAL across all of them. A nondeterministic victim order (e.g. hashbrown's per-table
    // iteration order leaking through) would diverge run-to-run (ADR-0003).
    let mut reference: Option<Vec<bool>> = None;
    for _ in 0..16 {
        let mut st = store_with(Policy::cache_default());
        for i in 0u32..60 {
            set(&mut st, format!("k{i}").as_bytes());
        }
        // Warm the first 15 keys so that the victim order depends on the counters.
        for _ in 0..3 {
            for i in 0u32..15 {
                let _ = st.read(0, format!("k{i}").as_bytes(), UnixMillis(0));
            }
        }
        // Several evictions with a DECREASING budget, so that each call evicts a few.
        let full = st.used_memory();
        for step in 1..=5u64 {
            st.evict_to_fit(full.saturating_sub(full * step / 8), UnixMillis(0));
        }
        // Snapshot which of the 60 original keys survived (deterministic key order).
        let resident: Vec<bool> = (0u32..60)
            .map(|i| {
                st.read(0, format!("k{i}").as_bytes(), UnixMillis(0))
                    .is_some()
            })
            .collect();
        match &reference {
            None => reference = Some(resident),
            Some(r) => assert_eq!(
                *r, resident,
                "pooled eviction diverged across table-hash seeds (nondeterministic carryover)"
            ),
        }
    }
}

#[test]
fn volatile_only_evicts_ttl_keys_and_spares_non_ttl_keys() {
    // volatile-* restricts victims to TTL-bearing keys. Mix TTL and non-TTL keys,
    // force eviction, and confirm only the TTL keys can be freed.
    let mut st = store_with_name("volatile-lru");
    assert!(st.policy_volatile_only());
    // Two non-TTL keys and two TTL keys (deadline far in the future so they are live).
    set(&mut st, b"persist1");
    set(&mut st, b"persist2");
    set_ttl(&mut st, b"vol1", 1_000_000);
    set_ttl(&mut st, b"vol2", 1_000_000);

    // Budget that only the two non-TTL keys' worth of space would satisfy: the policy
    // can only free the two TTL keys, so used_memory cannot drop below the two
    // non-TTL keys' footprint. Drive eviction hard (budget 0 would try to free
    // everything, but only TTL keys are eligible).
    let _ = st.evict_to_fit(0, UnixMillis(0));

    // The TTL keys are gone; the non-TTL keys remain (volatile-* cannot evict them).
    assert!(
        st.read(0, b"vol1", UnixMillis(0)).is_none(),
        "vol1 (TTL) should be evicted"
    );
    assert!(
        st.read(0, b"vol2", UnixMillis(0)).is_none(),
        "vol2 (TTL) should be evicted"
    );
    assert!(
        st.read(0, b"persist1", UnixMillis(0)).is_some(),
        "persist1 (no TTL) must survive volatile-only eviction"
    );
    assert!(
        st.read(0, b"persist2", UnixMillis(0)).is_some(),
        "persist2 (no TTL) must survive volatile-only eviction"
    );
}

#[test]
fn a_read_then_replaced_hot_key_keeps_its_frequency_and_survives_eviction() {
    // The usage counter lives ON the entry, so a key that is READ (counter up) then REPLACED
    // via a blind SET must KEEP it (the put_object carry path): a written key is an accessed
    // key. It then survives over never-touched cold one-hit-wonders (counter 0).
    let mut st = store_with(Policy::cache_default());
    // Hot key: insert, read several times, then REPLACE it with a blind SET.
    set(&mut st, b"hot");
    for _ in 0..3 {
        assert!(st.read(0, b"hot", UnixMillis(0)).is_some());
    }
    set(&mut st, b"hot"); // replace; the carried freq must survive
    // Twenty never-touched cold one-hit-wonders (freq 0).
    for i in 0u32..20 {
        set(&mut st, format!("cold{i}").as_bytes());
    }
    let before = st.used_memory();
    // Evict hard, a key at a time. The cold keys (freq 0) are freed first.
    for _ in 0..20 {
        assert_eq!(st.evict_to_fit(st.used_memory() - 1, UnixMillis(0)), 1);
    }
    assert!(st.used_memory() < before, "eviction must free cold keys");
    assert!(
        st.read(0, b"cold0", UnixMillis(0)).is_none(),
        "a cold one-hit-wonder is evicted (lowest freq first)"
    );
    assert!(
        st.read(0, b"hot", UnixMillis(0)).is_some(),
        "a read-then-replaced hot key keeps its frequency and survives over cold keys"
    );
}

#[test]
fn volatile_only_with_no_ttl_keys_frees_nothing() {
    let mut st = store_with_name("volatile-lru");
    set(&mut st, b"a");
    set(&mut st, b"b");
    let before = st.used_memory();
    // No TTL-bearing keys exist, so a volatile-only policy frees nothing (the
    // dispatch layer then replies -OOM, matching Redis volatile-* with no expirable
    // keys).
    let evicted = st.evict_to_fit(0, UnixMillis(0));
    assert_eq!(evicted, 0);
    assert_eq!(st.used_memory(), before);
}

/// Attach a TTL to an EXISTING key the way the 3b EXPIRE command does: an `rmw`
/// with `RmwAction::Keep` (value untouched) + `ExpireWrite::Set` (the new deadline).
/// This is NOT a rewrite; it sets only the deadline, which is exactly the case #46
/// must handle.
fn expire_existing(st: &mut PolicyStore, key: &[u8], deadline: u64) {
    st.rmw(0, key, UnixMillis(0), |entry| {
        assert!(
            matches!(entry, RmwEntry::Occupied(_)),
            "expire_existing requires a live key"
        );
        RmwStep {
            action: RmwAction::Keep,
            expire: ExpireWrite::Set(UnixMillis(deadline)),
            reply: (),
        }
    });
}

#[test]
fn volatile_re_eligibility_after_expire_attaches_a_ttl() {
    // The #46 fix: a non-TTL key the volatile-* policy could not evict (because it
    // lacks a TTL) must become eligible once a later EXPIRE attaches a TTL. The PR-3a bug
    // dropped such a key for good the first time it was skipped.
    let mut st = store_with_name("volatile-lru");
    assert!(st.policy_volatile_only());

    // All keys start WITHOUT a TTL.
    set(&mut st, b"a");
    set(&mut st, b"b");
    set(&mut st, b"c");
    let before = st.used_memory();
    assert_eq!(st.len(), 3);
    assert!(before > 0);

    // Phase 1: with no TTL-bearing keys, a volatile-* policy frees NOTHING. This proves the
    // OOM-when-no-evictable-volatile-key behavior, and leaves the store knowing that there
    // is nothing to find.
    let freed = st.evict_to_fit(0, UnixMillis(0));
    assert_eq!(freed, 0, "no TTL keys: volatile-only frees nothing");
    assert_eq!(st.used_memory(), before, "nothing was evicted");
    assert_eq!(st.len(), 3, "all keys survive");

    // Phase 2: EXPIRE attaches a TTL to ONE previously-skipped key (the 3b EXPIRE
    // path: set the deadline without rewriting the value).
    expire_existing(&mut st, b"b", 1_000_000);

    // Now evict_to_fit CAN free that key (and only that key: a and c still lack a TTL).
    let freed2 = st.evict_to_fit(0, UnixMillis(0));
    assert!(
        freed2 >= 1,
        "after EXPIRE attaches a TTL, the key becomes evictable (the #46 fix)"
    );
    assert!(
        st.read(0, b"b", UnixMillis(0)).is_none(),
        "the EXPIRE'd key b must now be evictable"
    );
    // The still-non-TTL keys are spared.
    assert!(
        st.read(0, b"a", UnixMillis(0)).is_some(),
        "a (no TTL) must survive"
    );
    assert!(
        st.read(0, b"c", UnixMillis(0)).is_some(),
        "c (no TTL) must survive"
    );
}

#[test]
fn volatile_main_resident_ttl_victim_is_evicted_not_false_oom() {
    // A single TTL-bearing key, even one with a HIGH access frequency, surrounded by many
    // never-accessed non-TTL keys, must still be found and evicted (it is the ONLY eligible
    // victim) rather than the search giving up with a premature -OOM while an evictable
    // volatile key exists (#2).
    let mut st = store_with_name("volatile-lru");
    assert!(st.policy_volatile_only());

    // One TTL key, read several times so it carries a HIGH frequency (it is still the only
    // eligible victim under volatile-only, so frequency does not spare it here).
    set_ttl(&mut st, b"vol", 1_000_000);
    for _ in 0..5 {
        assert!(st.read(0, b"vol", UnixMillis(0)).is_some());
    }
    // Many never-accessed non-TTL keys (none is an eligible victim under volatile-only).
    for i in 0u32..30 {
        set(&mut st, format!("plain{i}").as_bytes());
    }
    let live_before = st.len();
    assert_eq!(live_before, 31, "1 TTL + 30 non-TTL keys");

    // A budget that requires freeing one key: only the single TTL key is
    // eligible (volatile-only spares the 30 non-TTL keys). The scan must reach and evict
    // it without spinning or replying -OOM.
    let budget = st.used_memory() - 50; // forces at least one eviction
    let evicted = st.evict_to_fit(budget, UnixMillis(0));
    assert!(
        evicted >= 1,
        "the TTL victim must be evicted (no false -OOM)"
    );
    assert!(
        st.read(0, b"vol", UnixMillis(0)).is_none(),
        "the TTL key was the eligible victim and is gone"
    );
    // The non-TTL keys all survive (volatile-only cannot evict them); termination is
    // bounded (the test returning at all proves no infinite loop).
    for i in 0u32..30 {
        assert!(
            st.read(0, format!("plain{i}").as_bytes(), UnixMillis(0))
                .is_some(),
            "non-TTL key plain{i} must survive volatile-only eviction"
        );
    }
}

#[test]
fn random_policy_evicts_to_fit() {
    // The Random policy (allkeys-random) also frees memory to fit the budget.
    let mut st = store_with_name("allkeys-random");
    for i in 0u32..30 {
        set(&mut st, format!("r{i}").as_bytes());
    }
    let budget = st.used_memory() / 2;
    let evicted = st.evict_to_fit(budget, UnixMillis(0));
    assert!(evicted > 0);
    assert!(st.used_memory() <= budget);
    assert!(!st.is_empty(), "and no more than that");
}

#[test]
fn evict_to_fit_is_deterministic_on_replay() {
    // A seeded Random policy + identical writes produce identical victims on replay
    // (the determinism contract, ADR-0003). We capture which keys survive.
    let run = || -> Vec<bool> {
        let mut st = store_with_name("allkeys-random");
        for i in 0u32..20 {
            set(&mut st, format!("d{i}").as_bytes());
        }
        st.evict_to_fit(st.used_memory() / 2, UnixMillis(0));
        (0u32..20)
            .map(|i| {
                st.read(0, format!("d{i}").as_bytes(), UnixMillis(0))
                    .is_some()
            })
            .collect()
    };
    let a = run();
    let b = run();
    assert_eq!(a, b, "seeded eviction must replay identically");
    // Sanity: some keys survived and some were evicted (not all-or-nothing).
    assert!(a.iter().any(|&x| x));
    assert!(a.iter().any(|&x| !x));
}

#[test]
fn policy_name_and_accessors_reflect_the_configured_policy() {
    assert_eq!(store_with(Policy::NoEviction).policy_name(), "noeviction");

    // The CONFIGURED name round-trips VERBATIM through the store's Admit::policy_name,
    // in the spelling Redis uses: a server configured `allkeys-lfu` reports exactly
    // `allkeys-lfu` (safe for INFO / CONFIG GET).
    assert_eq!(
        store_with(map_policy_name("allkeys-lfu", 1).unwrap()).policy_name(),
        "allkeys-lfu"
    );
    assert_eq!(
        store_with(map_policy_name("volatile-ttl", 1).unwrap()).policy_name(),
        "volatile-ttl"
    );
    // The family default still round-trips its own spelling.
    assert_eq!(
        store_with(Policy::cache_default()).policy_name(),
        "allkeys-lru"
    );

    let rnd = store_with(map_policy_name("allkeys-random", 1).unwrap());
    assert_eq!(rnd.policy_name(), "allkeys-random");
    assert!(rnd.policy_evicts());
    assert!(!rnd.policy_volatile_only());

    // A volatile policy reports its configured name and the volatile posture.
    let vol = store_with(map_policy_name("volatile-ttl", 1).unwrap());
    assert!(vol.policy_volatile_only());
}

#[test]
fn pool_eviction_frees_lowest_freq_to_fit_a_hot_key_survives_a_cold_one() {
    // The LOWEST-frequency keys go first: a hot key (read several times) survives over a
    // never-touched cold key.
    let mut st = store_with(Policy::cache_default());
    set(&mut st, b"hot");
    for _ in 0..3 {
        assert!(st.read(0, b"hot", UnixMillis(0)).is_some());
    }
    set(&mut st, b"cold");
    let before = st.used_memory();
    // Budget fits one of the two entries.
    let evicted = st.evict_to_fit(before / 2, UnixMillis(0));
    assert!(evicted >= 1, "the cold key must be evicted to fit");
    assert!(
        st.read(0, b"cold", UnixMillis(0)).is_none(),
        "the cold (freq 0) key is the victim"
    );
    assert!(
        st.read(0, b"hot", UnixMillis(0)).is_some(),
        "the hot (high freq) key survives"
    );
}

#[test]
fn sustained_pool_eviction_stays_under_budget_and_spares_a_hot_key() {
    // SUSTAINED eviction: a cache pinned at a low budget where insert after insert exceeds
    // it. After every insert the store must drive `used_memory()` back to at or under
    // budget, and a hot key must survive MANY cold inserts.
    let mut st = store_with(Policy::cache_default());
    // Establish a hot key.
    set(&mut st, b"hot");
    for _ in 0..8 {
        assert!(st.read(0, b"hot", UnixMillis(0)).is_some());
    }
    // A budget that holds only a handful of entries.
    let budget = 5 * st.used_memory();
    // Insert WELL past budget, repeatedly, re-touching the hot key each round so it stays
    // hot, and evict-to-fit after each round (the serve loop's post-write evict-to-fit).
    for round in 0u32..200 {
        set(&mut st, format!("cold{round}").as_bytes());
        assert!(st.read(0, b"hot", UnixMillis(0)).is_some());
        st.evict_to_fit(budget, UnixMillis(0));
        assert!(
            st.used_memory() <= budget,
            "round {round}: used {} exceeds budget {budget} after evict-to-fit",
            st.used_memory()
        );
    }
    // The hot key survived the whole sustained-eviction run.
    assert!(
        st.read(0, b"hot", UnixMillis(0)).is_some(),
        "the hot key must survive many rounds of cold inserts"
    );
}

#[test]
fn pooled_candidate_deleted_between_refill_and_eviction_is_handled() {
    // A victim that is carried over can go STALE: deleted between the search that found it and
    // the call that would evict it. Each one is checked again when its turn comes, so a missing
    // key is SKIPPED (no panic, no false eviction) and the call still makes progress. We evict a
    // little, delete some keys, then continue evicting and assert no panic and that we end at or
    // under budget.
    let mut st = store_with(Policy::cache_default());
    for i in 0u32..40 {
        set(&mut st, format!("k{i}").as_bytes());
    }
    let total = st.used_memory();
    // First evict down to a budget that frees only a few keys.
    let high_budget = total - 250;
    st.evict_to_fit(high_budget, UnixMillis(0));
    assert!(st.used_memory() <= high_budget);
    // Delete several still-resident keys directly.
    for i in 0u32..40 {
        st.delete(0, format!("k{i}").as_bytes(), UnixMillis(0));
        if i >= 5 {
            break;
        }
    }
    // Then drive hard.
    let evicted = st.evict_to_fit(300, UnixMillis(0));
    let _ = evicted; // progress is asserted via the budget check, not a fixed count
    assert!(
        st.used_memory() <= 300,
        "after stale-skip handling the store must still reach budget: used {}",
        st.used_memory()
    );
}

#[test]
fn volatile_only_pool_eviction_spares_non_ttl_keys() {
    // Live non-TTL keys are NEVER victims under a volatile-* policy. Only the TTL-bearing keys
    // can be freed.
    let mut st = store_with_name("volatile-lru");
    assert!(st.policy_volatile_only());
    set(&mut st, b"keep1");
    set(&mut st, b"keep2");
    set_ttl(&mut st, b"ttl1", 1_000_000);
    set_ttl(&mut st, b"ttl2", 1_000_000);
    // Budget 0 tries to free everything, but only the TTL keys are eligible.
    let _ = st.evict_to_fit(0, UnixMillis(0));
    assert!(
        st.read(0, b"ttl1", UnixMillis(0)).is_none(),
        "ttl1 (TTL) is a victim"
    );
    assert!(
        st.read(0, b"ttl2", UnixMillis(0)).is_none(),
        "ttl2 (TTL) is a victim"
    );
    assert!(
        st.read(0, b"keep1", UnixMillis(0)).is_some(),
        "keep1 (no TTL) must survive"
    );
    assert!(
        st.read(0, b"keep2", UnixMillis(0)).is_some(),
        "keep2 (no TTL) must survive"
    );
}

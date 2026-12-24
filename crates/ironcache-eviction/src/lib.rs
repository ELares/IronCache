// SPDX-License-Identifier: MIT OR Apache-2.0
//! The eviction policies behind Redis's `maxmemory-policy` names (EVICTION.md #48/#50, ADR-0032).
//!
//! A [`Policy`] is a few small functions of two things the store already keeps for every key: its
//! usage counter and its deadline. It holds nothing per key, so storing, reading and removing a key
//! cost the same under every policy, and so does changing the policy.
//!
//! The search for a key to evict is the store's (`ShardStore::evict_to_fit`): a hand goes round the
//! tables, like the hand of a clock, and asks the policy two questions about each key it passes.
//! What is its rank ([`Policy::rank`])? And what is its counter now that the hand has been by
//! ([`Policy::age`])? Reading or overwriting a key raises the counter ([`EvictionHook::on_access`])
//! and the hand lowers it, so a key that is no longer used runs out and goes.
//!
//! ## Determinism and shared-nothing (ADR-0002/0003/0005)
//!
//! No clock and no `rand` here: the policies that need random numbers draw them from
//! [`ironcache_env::SplitMix64`], seeded by the binary from its `Env`. A policy belongs to one
//! shard and is not synchronized.

#![forbid(unsafe_code)]

use ironcache_env::{Rng, SplitMix64};
use ironcache_storage::{EvictionHook, MAX_FREQ, UnixMillis};

/// How far the counter goes under every policy but the `*-lfu` ones. A key then outlives being
/// ignored for up to three rounds of the hand, however popular it once was.
const LRU_MAX: u8 = 3;

/// Under `*-lfu` the counter is the number of uses up to here. Beyond it, every [`LFU_STEP`]
/// further steps of the counter stand for twice as many uses, up to about 250,000 at [`MAX_FREQ`].
const LFU_EXACT: u8 = 16;

/// See [`LFU_EXACT`].
const LFU_STEP: u8 = 8;

/// An eviction policy. Each variant and flag is one Redis `maxmemory-policy` name.
#[derive(Debug, Clone)]
pub enum Policy {
    /// `noeviction`: a write that would go over the limit is refused instead (ADR-0007).
    NoEviction,
    /// `allkeys-lru`, `volatile-lru`: keys that have gone unused for a while.
    Lru {
        /// Evict only keys that have a deadline (the `volatile-*` names).
        volatile_only: bool,
    },
    /// `allkeys-lfu`, `volatile-lfu`: keys that are used less often, where older uses count less.
    Lfu {
        /// Evict only keys that have a deadline (the `volatile-*` names).
        volatile_only: bool,
        /// Decides which uses advance a counter that no longer counts every one.
        rng: SplitMix64,
    },
    /// `allkeys-random`, `volatile-random`: keys picked by chance.
    Random {
        /// Evict only keys that have a deadline (the `volatile-*` names).
        volatile_only: bool,
        /// Decides which keys.
        rng: SplitMix64,
    },
    /// `volatile-ttl`: the keys nearest to their deadline.
    Ttl,
}

impl Policy {
    /// The policy of a server whose configuration names none (ADR-0007): `allkeys-lru`.
    #[must_use]
    pub const fn cache_default() -> Self {
        Policy::Lru {
            volatile_only: false,
        }
    }

    /// The Redis name of this policy, as `CONFIG GET maxmemory-policy` and INFO report it.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match (self, self.volatile_only()) {
            (Policy::NoEviction, _) => "noeviction",
            (Policy::Lru { .. }, false) => "allkeys-lru",
            (Policy::Lru { .. }, true) => "volatile-lru",
            (Policy::Lfu { .. }, false) => "allkeys-lfu",
            (Policy::Lfu { .. }, true) => "volatile-lfu",
            (Policy::Random { .. }, false) => "allkeys-random",
            (Policy::Random { .. }, true) => "volatile-random",
            (Policy::Ttl, _) => "volatile-ttl",
        }
    }

    /// Whether keys are evicted at all, which is what `noeviction` says no to.
    #[must_use]
    pub const fn evicts(&self) -> bool {
        !matches!(self, Policy::NoEviction)
    }

    /// Whether only keys with a deadline may be evicted.
    #[must_use]
    pub const fn volatile_only(&self) -> bool {
        match self {
            Policy::NoEviction => false,
            Policy::Lru { volatile_only }
            | Policy::Lfu { volatile_only, .. }
            | Policy::Random { volatile_only, .. } => *volatile_only,
            Policy::Ttl => true,
        }
    }

    /// Whether the counter measures how often a key is used, so that `OBJECT FREQ` can report it.
    #[must_use]
    pub const fn counts_frequency(&self) -> bool {
        matches!(self, Policy::Lfu { .. })
    }

    /// How soon a key should go: the lower its rank, the sooner. A key of rank 0 goes as soon as
    /// the hand comes across it. Without one, the lowest ranks of a sample go.
    #[must_use]
    pub fn rank(&self, freq: u8, deadline: Option<UnixMillis>) -> u64 {
        match self {
            Policy::Lru { .. } => u64::from(freq.min(LRU_MAX)),
            Policy::Lfu { .. } => u64::from(freq),
            Policy::Ttl => deadline.map_or(u64::MAX, |at| at.0.max(1)),
            Policy::NoEviction | Policy::Random { .. } => 1,
        }
    }

    /// The counter to leave on a key that the hand has passed. This is what makes popularity fade.
    #[must_use]
    pub fn age(&self, freq: u8) -> u8 {
        match self {
            Policy::Lru { .. } => freq.min(LRU_MAX).saturating_sub(1),
            // Either way, half as many uses as before.
            Policy::Lfu { .. } if freq < LFU_EXACT => freq / 2,
            Policy::Lfu { .. } => freq - LFU_STEP,
            Policy::NoEviction | Policy::Random { .. } | Policy::Ttl => freq,
        }
    }

    /// What to combine with the hashes that settle the order of keys of equal rank. All keys rank
    /// equal under `*-random`, so there it is a new random number for each search.
    pub fn salt(&mut self) -> u64 {
        match self {
            Policy::Random { rng, .. } => rng.next_u64(),
            _ => 0,
        }
    }
}

impl EvictionHook for Policy {
    /// Every policy counts uses, even one that ignores the counter: a server switched to another
    /// policy while it runs then already knows which keys are in use.
    #[inline]
    fn on_access(&mut self, freq: u8) -> u8 {
        let counts = match self {
            Policy::Lfu { .. } if freq < LFU_EXACT => true,
            Policy::Lfu { rng, .. } => {
                freq < MAX_FREQ && rng.next_u64() % (1 << (freq / LFU_STEP - 1)) == 0
            }
            _ => freq < LRU_MAX,
        };
        freq + u8::from(counts)
    }
}

/// The Redis `maxmemory-policy` names IronCache accepts (CONFIG.md, EVICTION.md).
pub const REDIS_POLICY_NAMES: [&str; 8] = [
    "noeviction",
    "allkeys-lru",
    "allkeys-lfu",
    "allkeys-random",
    "volatile-lru",
    "volatile-lfu",
    "volatile-random",
    "volatile-ttl",
];

/// Whether `name` is one of [`REDIS_POLICY_NAMES`] in any case, which is how Redis compares them.
#[must_use]
pub fn is_valid_policy_name(name: &str) -> bool {
    REDIS_POLICY_NAMES
        .iter()
        .any(|known| known.eq_ignore_ascii_case(name))
}

/// The policy with the Redis name `name`, in any case, or `None` if there is none. `rng_seed`
/// seeds the policies that draw random numbers; the binary takes it from its `Env` (ADR-0003).
#[must_use]
pub fn map_policy_name(name: &str, rng_seed: u64) -> Option<Policy> {
    let rng = SplitMix64::new(rng_seed);
    let name = name.to_ascii_lowercase();
    let volatile_only = name.starts_with("volatile-");
    Some(match name.as_str() {
        "noeviction" => Policy::NoEviction,
        "allkeys-lru" | "volatile-lru" => Policy::Lru { volatile_only },
        "allkeys-lfu" | "volatile-lfu" => Policy::Lfu { volatile_only, rng },
        "allkeys-random" | "volatile-random" => Policy::Random { volatile_only, rng },
        "volatile-ttl" => Policy::Ttl,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(name: &str) -> Policy {
        map_policy_name(name, 1).unwrap_or_else(|| panic!("{name} should map"))
    }

    #[test]
    fn name_validation_accepts_the_eight_and_rejects_others() {
        for n in REDIS_POLICY_NAMES {
            assert!(is_valid_policy_name(n), "{n} should be valid");
            assert!(is_valid_policy_name(&n.to_uppercase()));
        }
        for bad in [
            "",
            "lru",
            "allkeys",
            "allkeys-ttl",
            "maxmemory-samples",
            "bogus",
        ] {
            assert!(!is_valid_policy_name(bad), "{bad} should be invalid");
            assert!(map_policy_name(bad, 1).is_none(), "{bad} should not map");
        }
    }

    #[test]
    fn mapping_covers_all_eight_with_correct_posture() {
        // name, evicts, volatile_only, counts_frequency
        let cases = [
            ("noeviction", false, false, false),
            ("allkeys-lru", true, false, false),
            ("allkeys-lfu", true, false, true),
            ("allkeys-random", true, false, false),
            ("volatile-lru", true, true, false),
            ("volatile-lfu", true, true, true),
            ("volatile-random", true, true, false),
            ("volatile-ttl", true, true, false),
        ];
        assert_eq!(cases.map(|c| c.0), REDIS_POLICY_NAMES);
        for (name, evicts, volatile_only, counts_frequency) in cases {
            for spelling in [name.to_owned(), name.to_uppercase()] {
                let p = policy(&spelling);
                assert_eq!(p.name(), name);
                assert_eq!(p.evicts(), evicts, "{name}");
                assert_eq!(p.volatile_only(), volatile_only, "{name}");
                assert_eq!(p.counts_frequency(), counts_frequency, "{name}");
            }
        }
        assert_eq!(Policy::cache_default().name(), "allkeys-lru");
    }

    #[test]
    fn a_policy_owns_no_memory() {
        // So it cannot keep anything per key, and replacing it cannot take long.
        assert!(!std::mem::needs_drop::<Policy>());
    }

    #[test]
    fn recency_policies_forget_a_key_after_three_rounds() {
        for name in REDIS_POLICY_NAMES {
            if !name.ends_with("lfu") {
                let mut p = policy(name);
                assert_eq!([0, 1, 2, 3].map(|f| p.on_access(f)), [1, 2, 3, 3], "{name}");
                assert_eq!(p.on_access(90), 90, "{name}: a count left by an LFU policy");
            }
        }
        for name in ["allkeys-lru", "volatile-lru"] {
            let p = policy(name);
            assert_eq!([0, 1, 2, 3, MAX_FREQ].map(|f| p.age(f)), [0, 0, 1, 2, 2]);
            assert_eq!([0, 1, 3, MAX_FREQ].map(|f| p.rank(f, None)), [0, 1, 3, 3]);
        }
    }

    #[test]
    fn the_lfu_counter_stands_for_a_number_of_uses_and_the_hand_halves_it() {
        let uses = |freq: u8| {
            if freq < LFU_EXACT {
                u32::from(freq)
            } else {
                u32::from(LFU_STEP + freq % LFU_STEP) << (freq / LFU_STEP - 1)
            }
        };
        assert_eq!(uses(MAX_FREQ), 245_760);

        let mut p = policy("allkeys-lfu");
        let mut freq = 0;
        for n in 1..=1_000_000u32 {
            let next = p.on_access(freq);
            assert!(next == freq || next == freq + 1);
            freq = next;
            if n < 16 {
                assert_eq!(u32::from(freq), n);
            } else if n.is_power_of_two() && n <= 200_000 {
                let estimate = uses(freq);
                assert!((n / 2..=n * 2).contains(&estimate), "{n} uses: {estimate}");
            }
        }
        assert_eq!(freq, MAX_FREQ);

        for freq in 0..=MAX_FREQ {
            assert_eq!(uses(p.age(freq)), uses(freq) / 2, "counter {freq}");
        }
    }

    #[test]
    fn ttl_ranks_by_deadline_and_random_does_not_rank() {
        let at = |ms| Some(UnixMillis(ms));
        let ttl = policy("volatile-ttl");
        assert!(ttl.rank(3, at(10)) < ttl.rank(0, at(11)));
        // Rank 0 would mean "do not look any further".
        assert!(ttl.rank(0, at(0)) > 0);

        let mut random = policy("allkeys-random");
        assert_eq!(random.rank(0, at(10)), random.rank(3, None));
        assert!(random.rank(0, None) > 0);
        let mut replay = random.clone();
        let salts = [random.salt(), random.salt()];
        assert_ne!(salts[0], salts[1]);
        assert_eq!(salts, [replay.salt(), replay.salt()]);
    }
}

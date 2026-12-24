// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a node keeps to `maxmemory` (ADR-0034, ADMISSION.md).
//!
//! The limit is on what the process has allocated, as in Redis. No shard sees that figure by
//! itself, so [`ProcessMemoryGauge`] puts it together: what all shards count, and the overhead,
//! which is everything else. As soon as the two are over the limit, [`make_room`] decides for one
//! shard how much of the excess is its to evict. It runs whenever data is about to be added
//! ([`admit`]), and in the background cycle of each shard, so that a shard without traffic gives
//! way too.

use crate::dispatch::{ServerContext, trim_wheel};
use ironcache_expiry::TimingWheel;
use ironcache_observe::{CounterDeltas, ProcessMemoryGauge};
use ironcache_protocol::ErrorReply;
use ironcache_storage::{AccountingHook, ActiveExpiry, Admit, Store, UnixMillis};
use std::sync::Arc;

/// A shard passes a change of its count on when it has come to this many bytes. That keeps the
/// shards from writing to the same cache line with every command, and leaves the sum wrong by no
/// more than this for each shard.
const REPORT_AT: i64 = 8 * 1024;

/// Evict in steps of this size, so that shards which are at it at the same time see what the others
/// have done before they go on.
const STEP: u64 = 16 * 1024;

/// About the number of keys that one call of [`make_room`] evicts at most, unless more room is
/// needed for what is coming in. It takes a shard half a millisecond, or less.
const KEYS_PER_CALL: u64 = 500;

/// The accounting hook of a shard in a node: it keeps the shared sum up to date.
#[derive(Debug)]
pub struct ShardAccounting {
    gauge: Arc<ProcessMemoryGauge>,
    /// This shard's part of the shared sum.
    reported: u64,
    /// By how much the shard's count differs from that part.
    unreported: i64,
    /// What a running save holds on to in the tables of this shard.
    held: u64,
}

impl ShardAccounting {
    /// The hook of a shard that counts nothing yet.
    #[must_use]
    pub fn new(gauge: Arc<ProcessMemoryGauge>) -> Self {
        ShardAccounting {
            gauge,
            reported: 0,
            unreported: 0,
            held: 0,
        }
    }

    fn change(&mut self, by: i64) {
        self.unreported += by;
        if self.unreported.abs() >= REPORT_AT {
            self.report();
        }
    }

    #[cold]
    fn report(&mut self) {
        let change = self.unreported.unsigned_abs();
        if self.unreported > 0 {
            self.gauge.count_more(change);
            self.reported += change;
        } else {
            self.gauge.count_less(change);
            self.reported -= change;
        }
        self.unreported = 0;
    }
}

impl AccountingHook for ShardAccounting {
    #[inline]
    fn add(&mut self, bytes: usize) {
        self.change(bytes as i64);
    }

    #[inline]
    fn sub(&mut self, bytes: usize) {
        self.change(-(bytes as i64));
    }

    fn set_held(&mut self, bytes: usize) {
        self.gauge.hold(self.held, bytes as u64);
        self.held = bytes as u64;
    }

    #[inline]
    fn node_total(&self) -> Option<u64> {
        Some(self.gauge.counted().saturating_add_signed(self.unreported))
    }
}

impl Drop for ShardAccounting {
    /// The store goes away, and its data with it.
    fn drop(&mut self) {
        self.gauge.count_less(self.reported);
        self.gauge.hold(self.held, 0);
    }
}

/// `maxmemory`, and what else has to be known to keep it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryLimit {
    max: u64,
    overhead: u64,
    shards: u64,
}

impl MemoryLimit {
    /// The limit of a node with `shards` shards that needs `overhead` bytes for other things than
    /// data. `None` if there is no limit.
    #[must_use]
    pub fn new(maxmemory: u64, overhead: u64, shards: u64) -> Option<Self> {
        (maxmemory > 0).then_some(MemoryLimit {
            max: maxmemory,
            overhead,
            shards: shards.max(1),
        })
    }

    /// How many bytes the node is over its limit when its shards count `counted` bytes. Exactly at
    /// the limit is within it, as in Redis.
    #[must_use]
    pub fn excess(&self, counted: u64) -> u64 {
        counted
            .saturating_add(self.overhead)
            .saturating_sub(self.max)
    }

    /// What each shard can hold when all hold the same.
    #[must_use]
    pub fn share(&self) -> u64 {
        (self.max.saturating_sub(self.overhead) / self.shards).max(self.floor())
    }

    /// What a shard may always hold: a quarter of its part of `maxmemory`. When buffers alone fill
    /// up the limit, eviction cannot help, and it would be wrong to lose all data in the attempt.
    fn floor(&self) -> u64 {
        self.max / self.shards / 4
    }

    /// The count down to which a shard evicts when the node is `excess` bytes over the limit.
    ///
    /// Normally that is its share. If the node is over the limit, some shard is above its share,
    /// and that is the one to give way. It does so at its next write, or within 100 ms if it has
    /// none. Should the excess still grow to more than a 64th of the limit, all of them give way
    /// until it is gone.
    fn give_way_to(&self, excess: u64) -> u64 {
        if excess > self.max / 64 {
            self.floor()
        } else {
            self.share()
        }
    }
}

/// What [`make_room`] has achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Room {
    /// The node is within its limit, or it is for other shards to give way.
    Made,
    /// The node is still over the limit, and this shard has more to evict. For now it has evicted
    /// what one call may take time for, and at least as much as is coming in.
    MoreToDo,
    /// The node is still over the limit, and the policy finds nothing to evict on this shard.
    NothingToEvict,
}

/// The check before something is added to a shard: by a command, or as a value that another shard
/// hands over. A node that is over `maxmemory` first evicts this shard's part of the excess, which
/// is counted in `deltas`. As in Redis, a node exactly at its limit is within it, and what is
/// about to be added does not matter for that.
///
/// `incoming` is about how many bytes that is. It only decides how much work this one call does
/// when there is a lot to evict.
///
/// # Errors
///
/// `-OOM` if the node is over its limit and the policy finds nothing to evict on this shard.
pub fn admit<S: Store + Admit + ActiveExpiry>(
    ctx: &ServerContext,
    store: &mut S,
    wheel: &mut TimingWheel,
    now: UnixMillis,
    incoming: u64,
    deltas: &mut CounterDeltas,
) -> Result<(), ErrorReply> {
    let Some(limit) = ctx.memory_limit() else {
        return Ok(());
    };
    if limit.excess(store.node_memory()) == 0 {
        return Ok(());
    }
    if !store.policy_evicts() {
        return Err(ErrorReply::oom());
    }
    let (evicted, room) = make_room(limit, store, wheel, now, incoming);
    deltas.evicted += evicted;
    match room {
        Room::Made | Room::MoreToDo => Ok(()),
        Room::NothingToEvict => Err(ErrorReply::oom()),
    }
}

/// Let one shard evict its part of what the node is over its limit. `incoming` is about how much
/// is going to be added. Returns the number of evicted keys and what has come of it.
pub fn make_room<S: Store + Admit + ActiveExpiry>(
    limit: MemoryLimit,
    store: &mut S,
    wheel: &mut TimingWheel,
    now: UnixMillis,
    incoming: u64,
) -> (u64, Room) {
    let before = store.used_memory();
    let mut evicted = 0;
    loop {
        let excess = limit.excess(store.node_memory());
        let own = store.used_memory();
        let least = limit.give_way_to(excess);
        if excess == 0 || own <= least {
            return (evicted, Room::Made);
        }
        if evicted >= KEYS_PER_CALL && before.saturating_sub(own) >= incoming {
            return (evicted, Room::MoreToDo);
        }
        let goal = own.saturating_sub(excess.min(STEP)).max(least);
        let keys = store.evict_to_fit(goal, now);
        if keys == 0 {
            return (evicted, Room::NothingToEvict);
        }
        evicted += keys;
        // The keys were in the wheel as well if they had a deadline, and what they took there is
        // part of the count. Four looks for each key find at least as many stale entries.
        trim_wheel(wheel, store, 4 * keys as usize);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_eviction::map_policy_name;
    use ironcache_storage::{ExpireWrite, Keyspace, NewValue};
    use ironcache_store::ShardStore;

    const NOW: UnixMillis = UnixMillis(1_000);
    const MIB: u64 = 1024 * 1024;

    type TestStore = ShardStore<ironcache_eviction::Policy, ShardAccounting>;

    fn shard(gauge: &Arc<ProcessMemoryGauge>, policy: &str) -> (TestStore, TimingWheel) {
        let policy = map_policy_name(policy, 1).unwrap();
        let store = ShardStore::with_hooks(1, policy, ShardAccounting::new(Arc::clone(gauge)));
        (store, TimingWheel::new())
    }

    /// Write `n` keys of 100 bytes. With a `ttl`, they are in the wheel too.
    fn fill(st: &mut TestStore, wheel: &mut TimingWheel, prefix: &str, n: usize, ttl: bool) {
        for i in 0..n {
            let key = format!("{prefix}{i}").into_bytes();
            let mut expire = ExpireWrite::Clear;
            if ttl {
                let at = UnixMillis(NOW.0 + 1_000_000 + i as u64);
                expire = ExpireWrite::Set(at);
                wheel.register(0, &key, at);
            }
            st.upsert(0, &key, NewValue::Bytes(&[b'x'; 100]), expire, NOW);
        }
        st.set_wheel_bytes(wheel.bytes());
    }

    fn room(limit: MemoryLimit, st: &mut TestStore, wheel: &mut TimingWheel) -> (u64, Room) {
        make_room(limit, st, wheel, NOW, 0)
    }

    #[test]
    fn the_shared_sum_is_what_the_shards_count() {
        let gauge = Arc::new(ProcessMemoryGauge::with_shards(2));
        let (mut a, mut wheel) = shard(&gauge, "allkeys-lru");
        let (mut b, mut b_wheel) = shard(&gauge, "allkeys-lru");
        fill(&mut a, &mut wheel, "a", 5_000, true);
        fill(&mut b, &mut b_wheel, "b", 3_000, false);
        let sum = a.used_memory() + b.used_memory();
        assert!(gauge.counted().abs_diff(sum) < 2 * REPORT_AT as u64);
        // Each knows its own part to the byte.
        assert!(a.node_memory().abs_diff(sum) < REPORT_AT as u64);
        a.flush_all();
        a.set_wheel_bytes(0);
        assert!(b.node_memory().abs_diff(b.used_memory()) < REPORT_AT as u64);
        // What a save holds on to is told, and it is not part of the sum.
        let saved = b.used_memory();
        let frozen = b.begin_save();
        fill(&mut b, &mut b_wheel, "b", 3_000, false);
        gauge.publish(saved + b.used_memory(), 0);
        assert!(gauge.overhead() < 2 * REPORT_AT as u64);
        drop(frozen);
        // A store that is replaced, as on a replica after a full sync, takes its part away.
        drop(a);
        drop(b);
        assert_eq!(gauge.counted(), 0);
    }

    #[test]
    fn the_shard_above_its_share_gives_way() {
        let gauge = Arc::new(ProcessMemoryGauge::with_shards(2));
        let (mut big, mut big_wheel) = shard(&gauge, "allkeys-lru");
        let (mut small, mut small_wheel) = shard(&gauge, "allkeys-lru");
        fill(&mut big, &mut big_wheel, "a", 12_000, false);
        fill(&mut small, &mut small_wheel, "b", 2_000, false);
        let sum = big.used_memory() + small.used_memory();

        // At the limit nothing has to go.
        let limit = MemoryLimit::new(sum + REPORT_AT as u64, 0, 2).unwrap();
        assert_eq!(room(limit, &mut big, &mut big_wheel), (0, Room::Made));

        // Just over it, the shard with more than its half evicts the difference.
        let limit = MemoryLimit::new(sum - 20_000, 0, 2).unwrap();
        assert_eq!(room(limit, &mut small, &mut small_wheel), (0, Room::Made));
        let before = big.used_memory();
        let (_, room_made) = room(limit, &mut big, &mut big_wheel);
        assert_eq!(room_made, Room::Made);
        assert_eq!(limit.excess(big.node_memory()), 0);
        // Give or take what the other shard has not reported yet, and a key.
        let freed = before - big.used_memory();
        assert!((11_000..32_000).contains(&freed), "{freed}");

        // The overhead counts too, and it leaves less for each share.
        let limit = MemoryLimit::new(sum - 20_000, 30_000, 2).unwrap();
        assert!(limit.excess(big.node_memory()) > 0);
        room(limit, &mut big, &mut big_wheel);
        assert_eq!(limit.excess(big.node_memory()), 0);
    }

    #[test]
    fn far_over_the_limit_every_shard_gives_way_but_keeps_a_part() {
        let gauge = Arc::new(ProcessMemoryGauge::with_shards(2));
        let (mut st, mut wheel) = shard(&gauge, "allkeys-lru");
        fill(&mut st, &mut wheel, "a", 5_000, true);
        let own = st.used_memory();
        // This shard holds less than its half. The other one, or some buffer, holds the rest.
        gauge.count_more(3 * own);
        let limit = MemoryLimit::new(3 * own, 0, 2).unwrap();
        assert!(own < limit.share());
        let mut calls = 0;
        loop {
            calls += 1;
            match room(limit, &mut st, &mut wheel) {
                (evicted, Room::MoreToDo) => {
                    assert!(
                        (500..1_000).contains(&evicted),
                        "{evicted} keys in one call"
                    );
                }
                (_, Room::Made) => break,
                (_, Room::NothingToEvict) => panic!("there are keys"),
            }
        }
        assert!(calls > 2, "in several calls");
        let left = st.used_memory();
        assert!(left <= limit.floor(), "{left}");
        assert!(left > limit.floor() * 9 / 10, "{left}");
        // The wheel has given way with the keys.
        assert!(wheel.len() <= st.len() * 3 / 2 + 100, "{}", wheel.len());

        // One command that needs much room gets it.
        gauge.count_less(3 * own);
        fill(&mut st, &mut wheel, "b", 5_000, false);
        let before = st.used_memory();
        let limit = MemoryLimit::new(before / 2, 0, 1).unwrap();
        let (evicted, _) = make_room(limit, &mut st, &mut wheel, NOW, before / 3);
        assert!(evicted > 1_000, "{evicted}");
        assert!(before - st.used_memory() >= before / 3);
    }

    #[test]
    fn a_policy_that_finds_nothing_says_so() {
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let (mut st, mut wheel) = shard(&gauge, "volatile-lru");
        fill(&mut st, &mut wheel, "a", 1_000, false);
        let limit = MemoryLimit::new(st.used_memory() - 1, 0, 1).unwrap();
        assert_eq!(room(limit, &mut st, &mut wheel), (0, Room::NothingToEvict));
        // One key with a deadline is enough for this byte.
        fill(&mut st, &mut wheel, "b", 1, true);
        let limit = MemoryLimit::new(st.used_memory() - 1, 0, 1).unwrap();
        assert_eq!(room(limit, &mut st, &mut wheel), (1, Room::Made));
    }

    #[test]
    fn the_parts_of_the_limit() {
        assert_eq!(MemoryLimit::new(0, 5, 1), None, "no limit");
        let limit = MemoryLimit::new(64 * MIB, 8 * MIB, 8).unwrap();
        assert_eq!(limit.excess(56 * MIB), 0);
        assert_eq!(limit.excess(56 * MIB + 1), 1);
        assert_eq!(limit.share(), 7 * MIB);
        assert_eq!(limit.give_way_to(MIB), 7 * MIB);
        assert_eq!(limit.give_way_to(MIB + 1), 2 * MIB);
        // Buffers fill up the limit.
        let limit = MemoryLimit::new(64 * MIB, 100 * MIB, 8).unwrap();
        assert_eq!(limit.share(), 2 * MIB);
    }
}

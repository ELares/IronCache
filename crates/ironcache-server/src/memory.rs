// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a node keeps to `maxmemory` (ADR-0034, ADMISSION.md).
//!
//! The limit is on what the process has allocated, as in Redis. No shard sees that figure by
//! itself, so [`ProcessMemoryGauge`] puts it together: what all shards count, and the overhead,
//! which is everything else. As soon as the two are over the limit, [`make_room`] decides for one
//! shard how much of the excess is its to evict. It runs whenever data is about to be added
//! ([`admit`]), and in the background cycle of each shard, so that a shard without traffic gives
//! way too.

use crate::Request;
use crate::admission::is_denyoom;
use crate::dispatch::{EXPIRE_CYCLE_INTERVAL, ServerContext};
use ironcache_observe::{CounterDeltas, ProcessMemoryGauge};
use ironcache_protocol::ErrorReply;
use ironcache_storage::{AccountingHook, Admit, Store, UnixMillis};
use std::sync::Arc;

/// A shard passes a change of its count on when it has come to this many bytes. That keeps the
/// shards from writing to the same cache line with every command, and leaves the sum wrong by no
/// more than this for each shard.
const REPORT_AT: i64 = 8 * 1024;

/// Evict in steps of this size, so that shards which are at it at the same time see what the others
/// have done before they go on.
const STEP: u64 = 16 * 1024;

/// About the number of keys that one call of [`make_room`] removes at most, unless more room is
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
    /// What this shard has removed and is still there ([`AccountingHook::set_held`]).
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

    /// Whether `excess` is so much that no shard may add to it any more.
    fn is_far(&self, excess: u64) -> bool {
        excess > self.max / 64
    }
}

/// What a shard remembers from one of its background cycles to the next since the node was far over its limit.
///
/// It is up to the shards with more than their share to give way, and all of them begin within a cycle. So the others wait
/// for that. But it may be that those can't: there is nothing that their policy may evict, or a long command keeps them
/// busy. Then the node does not get smaller, or only for other reasons, and the others have to do it. That goes on until it
/// is within its limit.
#[derive(Debug, Default)]
pub struct Patience {
    /// When the shard last looked, and how much the node was over its limit.
    last: Option<(UnixMillis, u64)>,
    is_over: bool,
}

impl Patience {
    /// The shards count `counted` bytes together. Returns whether it is up to all of them to give way.
    pub fn is_over(&mut self, limit: &MemoryLimit, counted: u64, now: UnixMillis) -> bool {
        let excess = limit.excess(counted);
        if excess == 0 {
            *self = Patience::default();
            return false;
        }
        let Some((at, before)) = self.last else {
            self.last = limit.is_far(excess).then_some((now, excess));
            return false;
        };
        if u128::from(now.0.abs_diff(at.0)) >= EXPIRE_CYCLE_INTERVAL.as_millis() {
            // At this pace it would take more than five seconds.
            self.is_over = before.saturating_sub(excess) < before / 50;
            self.last = Some((now, excess));
        }
        self.is_over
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

/// About how many bytes `request` is going to add to the data: what its arguments take once they
/// are stored, that is their bytes, and what goes with each element of a collection. It is 0 for a
/// command that is never refused for lack of memory.
#[must_use]
pub fn room_needed(cmd_upper: &[u8], request: &Request) -> u64 {
    if is_denyoom(cmd_upper) {
        request.args.iter().map(|arg| arg.len() as u64 + 64).sum()
    } else {
        0
    }
}

/// The check before something is added to a shard: by a command, by a whole transaction, or by the
/// part that this shard has in a command. A node that is over `maxmemory` first evicts this shard's
/// part of the excess, which is counted in `deltas`. As in Redis, a node exactly at its limit is
/// within it, and what is about to be added does not matter for that.
///
/// `incoming` is about how many bytes that is ([`room_needed`]). If it is 0 there is nothing to
/// check. Otherwise it only has a say in how much this call evicts.
///
/// # Errors
///
/// `-OOM` if the node is over its limit and the policy finds nothing to evict on this shard.
pub fn admit<S: Store + Admit>(
    ctx: &ServerContext,
    store: &mut S,
    now: UnixMillis,
    incoming: u64,
    deltas: &mut CounterDeltas,
) -> Result<(), ErrorReply> {
    if incoming == 0 {
        return Ok(());
    }
    let Some(limit) = ctx.exceeded_limit(store.node_memory(), now) else {
        return Ok(());
    };
    if !store.policy_evicts() {
        return Err(ErrorReply::oom());
    }
    let (evicted, room) = make_room(limit, store, now, incoming, false);
    deltas.evicted += evicted;
    match room {
        Room::Made | Room::MoreToDo => Ok(()),
        Room::NothingToEvict => Err(ErrorReply::oom()),
    }
}

/// Let one shard evict its part of what the node is over its limit. Returns the number of evicted keys and what has come of
/// it.
///
/// A shard goes down to its share. If it has less, there is another one that has more, and that is the one to give way. It
/// does so at its next write, or within a cycle if it has none. Meanwhile the excess must not grow much. So if the node is
/// far over its limit, a shard that has less than its share makes room for what it gets itself: `incoming` is about how much
/// that is going to be. If all shards have to give way (`is_up_to_all`, see [`Patience`]), none of them stops at its share,
/// but only at its floor.
pub fn make_room<S: Store + Admit>(
    limit: MemoryLimit,
    store: &mut S,
    now: UnixMillis,
    incoming: u64,
    is_up_to_all: bool,
) -> (u64, Room) {
    let (before, reaped) = (store.used_memory(), store.reaped());
    let least_if_far = limit
        .share()
        .min(before.saturating_sub(incoming))
        .max(limit.floor());
    // How many keys were evicted, and how many have gone in all: if the time of a key was up, nobody has evicted it.
    let (mut evicted, mut gone) = (0, 0);
    loop {
        let excess = limit.excess(store.node_memory());
        let own = store.used_memory();
        let least = if is_up_to_all {
            limit.floor()
        } else if limit.is_far(excess) {
            least_if_far
        } else {
            limit.share()
        };
        if excess == 0 || own <= least {
            return (evicted, Room::Made);
        }
        if gone >= KEYS_PER_CALL && before.saturating_sub(own) >= incoming {
            return (evicted, Room::MoreToDo);
        }
        let goal = own.saturating_sub(excess.min(STEP)).max(least);
        evicted += store.evict_to_fit(goal, now);
        let all = evicted + store.reaped().saturating_sub(reaped);
        if all == gone {
            return (evicted, Room::NothingToEvict);
        }
        gone = all;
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

    fn shard(gauge: &Arc<ProcessMemoryGauge>, policy: &str) -> TestStore {
        let policy = map_policy_name(policy, 1).unwrap();
        ShardStore::with_hooks(1, policy, ShardAccounting::new(Arc::clone(gauge)))
    }

    /// Write `n` keys of 100 bytes, with a deadline or without.
    fn fill(st: &mut TestStore, prefix: &str, n: usize, ttl: bool) {
        for i in 0..n {
            let key = format!("{prefix}{i}").into_bytes();
            let mut expire = ExpireWrite::Clear;
            if ttl {
                let at = UnixMillis(NOW.0 + 1_000_000 + i as u64);
                expire = ExpireWrite::Set(at);
            }
            st.upsert(0, &key, NewValue::Bytes(&[b'x'; 100]), expire, NOW);
        }
    }

    fn room(limit: MemoryLimit, st: &mut TestStore) -> (u64, Room) {
        make_room(limit, st, NOW, 0, false)
    }

    /// Call this until the shard has nothing more to do.
    fn until_it_is_made(mut call: impl FnMut() -> (u64, Room)) {
        for _ in 0..1_000 {
            if call().1 == Room::Made {
                return;
            }
        }
        panic!("it does not end");
    }

    #[test]
    fn the_shared_sum_is_what_the_shards_count() {
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let mut a = shard(&gauge, "allkeys-lru");
        let mut b = shard(&gauge, "allkeys-lru");
        fill(&mut a, "a", 5_000, true);
        fill(&mut b, "b", 3_000, false);
        let sum = a.used_memory() + b.used_memory();
        assert!(gauge.counted().abs_diff(sum) < 2 * REPORT_AT as u64);
        // Each knows its own part to the byte.
        assert!(a.node_memory().abs_diff(sum) < REPORT_AT as u64);
        a.flush_all();
        assert!(b.node_memory().abs_diff(b.used_memory()) < REPORT_AT as u64);
        // What a save holds on to is told, and it is not part of the sum.
        let saved = b.used_memory();
        let frozen = b.freeze();
        fill(&mut b, "b", 3_000, false);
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
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let mut big = shard(&gauge, "allkeys-lru");
        let mut small = shard(&gauge, "allkeys-lru");
        fill(&mut big, "a", 12_000, false);
        fill(&mut small, "b", 2_000, false);
        let sum = big.used_memory() + small.used_memory();

        // At the limit nothing has to go.
        let limit = MemoryLimit::new(sum + REPORT_AT as u64, 0, 2).unwrap();
        assert_eq!(room(limit, &mut big), (0, Room::Made));

        // Just over it, the shard with more than its half evicts the difference.
        let limit = MemoryLimit::new(sum - 20_000, 0, 2).unwrap();
        assert_eq!(room(limit, &mut small), (0, Room::Made));
        let before = big.used_memory();
        let (_, room_made) = room(limit, &mut big);
        assert_eq!(room_made, Room::Made);
        assert_eq!(limit.excess(big.node_memory()), 0);
        // Give or take what the other shard has not reported yet, and a key.
        let freed = before - big.used_memory();
        assert!((11_000..32_000).contains(&freed), "{freed}");

        // The overhead counts too, and it leaves less for each share.
        let limit = MemoryLimit::new(sum - 20_000, 30_000, 2).unwrap();
        assert!(limit.excess(big.node_memory()) > 0);
        room(limit, &mut big);
        assert_eq!(limit.excess(big.node_memory()), 0);
    }

    #[test]
    fn far_over_the_limit_each_shard_keeps_the_same() {
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let mut shards = [(); 4].map(|()| shard(&gauge, "allkeys-lru"));
        for (st, keys) in shards.iter_mut().zip([5_000, 9_000, 7_000, 500]) {
            fill(st, "a", keys, false);
        }
        let used: Vec<u64> = shards.iter().map(Store::used_memory).collect();
        let limit = MemoryLimit::new(used.iter().sum::<u64>() / 4, 0, 4).unwrap();
        assert!(used[3] < limit.share());
        // The first one does not wait until the others have begun as well. It does not give more than its part either.
        for (st, used) in shards.iter_mut().zip(used) {
            until_it_is_made(|| room(limit, st));
            let (left, least) = (st.used_memory(), used.min(limit.share()));
            assert!(left > least * 95 / 100, "{left} of {least}");
        }
        // Give or take what they have not reported yet.
        assert!(limit.excess(gauge.counted()) < 4 * REPORT_AT as u64);
    }

    #[test]
    fn far_over_the_limit_a_shard_makes_room_for_what_it_gets() {
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let mut st = shard(&gauge, "allkeys-lru");
        fill(&mut st, "a", 5_000, false);
        let own = st.used_memory();
        // This shard holds less than its share. The other one, or some buffer, holds the rest.
        gauge.count_more(3 * own);
        let limit = MemoryLimit::new(3 * own, 0, 2).unwrap();
        assert!(own < limit.share());
        assert_eq!(room(limit, &mut st), (0, Room::Made));
        for incoming in [1_000, 30_000, 300_000] {
            let before = st.used_memory();
            let (_, made) = make_room(limit, &mut st, NOW, incoming, false);
            assert_eq!(made, Room::Made);
            let gone = before - st.used_memory();
            assert!(
                (incoming..incoming + 1_000).contains(&gone),
                "{gone} for {incoming}"
            );
        }
        // It is not for a single write to take more than that away from everybody else.
        let (_, made) = make_room(limit, &mut st, NOW, 10 * own, false);
        assert_eq!(made, Room::Made);
        let left = st.used_memory();
        assert!(
            left <= limit.floor() && left > limit.floor() * 9 / 10,
            "{left}"
        );

        // If the node is only a little over its limit, the others are quick enough.
        gauge.count_less(own + left);
        fill(&mut st, "a", 5_000, false);
        let limit = MemoryLimit::new(gauge.counted() - 10_000, 0, 2).unwrap();
        assert!(st.used_memory() < limit.share());
        assert_eq!(
            make_room(limit, &mut st, NOW, 30_000, false),
            (0, Room::Made)
        );
    }

    #[test]
    fn a_shard_does_not_wait_for_ever_for_the_others() {
        let limit = MemoryLimit::new(64_000, 0, 2).unwrap();
        // Returns whether it gives up, after each of its cycles.
        let gives_up = |counted: &[u64]| -> Vec<bool> {
            let (mut patience, mut now) = (Patience::default(), NOW);
            let mut look = |counted: &u64| {
                now.0 += 100;
                let is_over = patience.is_over(&limit, *counted, now);
                // It may look more often than that.
                let again = patience.is_over(&limit, *counted, UnixMillis(now.0 + 99));
                assert_eq!(is_over, again);
                is_over
            };
            counted.iter().map(&mut look).collect()
        };
        // The first look says nothing. In the second it is the same as before.
        assert_eq!(gives_up(&[164_000; 4]), [false, true, true, true]);
        assert_eq!(gives_up(&[164_000, 162_100, 160_200]), [false, true, true]);
        assert_eq!(gives_up(&[164_000, 162_000, 160_000]), [false; 3]);
        assert_eq!(gives_up(&[164_000, 190_000]), [false, true]);
        // They have begun after all.
        assert_eq!(gives_up(&[164_000, 164_000, 100_000]), [false, true, false]);
        // So much is for the others alone, unless it was more before.
        assert_eq!(gives_up(&[65_000; 4]), [false; 4]);
        let slower = [164_000, 100_000, 65_000, 64_900, 64_900];
        assert_eq!(gives_up(&slower), [false, false, false, false, true]);
        // After that, it begins anew.
        let again = [164_000, 164_000, 64_000, 65_000, 164_000, 164_000];
        assert_eq!(gives_up(&again), [false, true, false, false, false, true]);
    }

    #[test]
    fn if_it_is_up_to_all_every_shard_gives_way_but_keeps_a_part() {
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let mut st = shard(&gauge, "allkeys-lru");
        fill(&mut st, "a", 5_000, true);
        let own = st.used_memory();
        // This shard holds less than its half. The other one, or some buffer, holds the rest.
        gauge.count_more(3 * own);
        let limit = MemoryLimit::new(3 * own, 0, 2).unwrap();
        assert!(own < limit.share());
        // It does not give more than it has to.
        let enough = MemoryLimit::new(own * 39 / 10, 0, 2).unwrap();
        until_it_is_made(|| make_room(enough, &mut st, NOW, 0, true));
        assert_eq!(enough.excess(st.node_memory()), 0);
        assert!(st.used_memory() > own * 89 / 100);
        let mut calls = 0;
        until_it_is_made(|| {
            calls += 1;
            let (evicted, made) = make_room(limit, &mut st, NOW, 0, true);
            if made == Room::MoreToDo {
                let as_many = (500..1_000).contains(&evicted);
                assert!(as_many, "{evicted} keys in one call");
            }
            (evicted, made)
        });
        assert!(calls > 2, "in several calls");
        let left = st.used_memory();
        assert!(left <= limit.floor(), "{left}");
        assert!(left > limit.floor() * 9 / 10, "{left}");
        // The timers have given way with the keys.
        assert!(st.timers() <= st.len() * 3 / 2 + 100, "{}", st.timers());

        // One command that needs much room gets it.
        gauge.count_less(3 * own);
        fill(&mut st, "b", 5_000, false);
        let before = st.used_memory();
        let limit = MemoryLimit::new(before / 2, 0, 1).unwrap();
        let (evicted, _) = make_room(limit, &mut st, NOW, before / 3, false);
        assert!(evicted > 1_000, "{evicted}");
        assert!(before - st.used_memory() >= before / 3);
    }

    #[test]
    fn a_policy_that_finds_nothing_says_so() {
        let gauge = Arc::new(ProcessMemoryGauge::new());
        let mut st = shard(&gauge, "volatile-lru");
        fill(&mut st, "a", 1_000, false);
        let limit = MemoryLimit::new(st.used_memory() - 1, 0, 1).unwrap();
        assert_eq!(room(limit, &mut st), (0, Room::NothingToEvict));
        // One key with a deadline is enough for this byte, and for all that it takes itself.
        fill(&mut st, "b", 1, true);
        let limit = MemoryLimit::new(st.used_memory() - 1, 0, 1).unwrap();
        assert_eq!(room(limit, &mut st), (1, Room::Made));
        let without = st.used_memory();
        fill(&mut st, "b", 1, true);
        let limit = MemoryLimit::new(without, 0, 1).unwrap();
        assert_eq!(room(limit, &mut st), (1, Room::Made));
        assert_eq!(st.used_memory(), without);
    }

    /// Nobody counts those as evicted, but they make room, too.
    #[test]
    fn keys_whose_time_is_up_make_room_as_well() {
        for (policy, evicts) in [
            ("allkeys-lru", true),
            ("volatile-ttl", true),
            ("volatile-lfu", false),
        ] {
            let gauge = Arc::new(ProcessMemoryGauge::new());
            let mut st = shard(&gauge, policy);
            fill(&mut st, "a", 50_000, true);
            // By then, it is up for all keys, or for four of five.
            let over = if evicts { 40_000 } else { 50_000 };
            let now = UnixMillis(NOW.0 + 1_000_000 + over);
            let limit = MemoryLimit::new(st.used_memory() / 20, 0, 1).unwrap();
            let (mut all, mut calls) = (0, 0);
            until_it_is_made(|| {
                calls += 1;
                let before = st.len() as u64;
                let (evicted, made) = make_room(limit, &mut st, now, 0, false);
                let gone = before - st.len() as u64;
                assert_ne!(
                    made,
                    Room::NothingToEvict,
                    "{policy}: {gone} keys have gone"
                );
                if made == Room::MoreToDo {
                    // When the store looks for something to evict, it goes through more than a thousand keys.
                    let as_many = (500..2_000).contains(&gone);
                    assert!(as_many, "{policy}: {gone} keys in one call");
                }
                all += evicted;
                (evicted, made)
            });
            assert!(calls > 20, "{policy}: in {calls} calls");
            assert_eq!(limit.excess(st.node_memory()), 0, "{policy}");
            assert_eq!(all > 0, evicts, "{policy}: {all} keys were evicted");
            assert_eq!(
                st.take_lazy_expired() + all + st.len() as u64,
                50_000,
                "{policy}"
            );
        }
    }

    /// The time of some keys is up before anybody has to evict them. Whatever makes the room, every write gets it.
    #[test]
    fn a_full_cache_refuses_no_write() {
        for policy in [
            "allkeys-lru",
            "allkeys-random",
            "volatile-lfu",
            "volatile-ttl",
        ] {
            let gauge = Arc::new(ProcessMemoryGauge::new());
            let mut st = shard(&gauge, policy);
            // That is as much as it gets in about 200 milliseconds.
            let limit = MemoryLimit::new(MIB, 0, 1).unwrap();
            let mut evicted = 0;
            for i in 0..40_000 {
                let now = UnixMillis(NOW.0 + i / 30);
                let (count, made) = make_room(limit, &mut st, now, 200, false);
                assert_ne!(made, Room::NothingToEvict, "{policy}: write {i}");
                evicted += count;
                let (key, life) = (format!("key {i}"), 50 + i * 7 % 400);
                let expire = ExpireWrite::Set(UnixMillis(now.0 + life));
                st.upsert(
                    0,
                    key.as_bytes(),
                    NewValue::Bytes(&[b'x'; 100]),
                    expire,
                    now,
                );
            }
            let (expired, left) = (st.take_lazy_expired(), st.len() as u64);
            assert_eq!(evicted + expired + left, 40_000, "{policy}");
            assert!(
                evicted > 1_000 && expired > 1_000,
                "{policy}: {evicted}, {expired}"
            );
        }
    }

    #[test]
    fn the_parts_of_the_limit() {
        assert_eq!(MemoryLimit::new(0, 5, 1), None, "no limit");
        let limit = MemoryLimit::new(64 * MIB, 8 * MIB, 8).unwrap();
        assert_eq!(limit.excess(56 * MIB), 0);
        assert_eq!(limit.excess(56 * MIB + 1), 1);
        assert_eq!(limit.share(), 7 * MIB);
        assert_eq!(limit.floor(), 2 * MIB);
        assert!(!limit.is_far(MIB) && limit.is_far(MIB + 1));
        // Buffers fill up the limit.
        let limit = MemoryLimit::new(64 * MIB, 100 * MIB, 8).unwrap();
        assert_eq!(limit.share(), 2 * MIB);
    }
}

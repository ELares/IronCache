// SPDX-License-Identifier: MIT OR Apache-2.0
//! The per-shard hierarchical timing wheel for active TTL reclamation
//! (EXPIRATION.md #51, ADR-0002/0003/0005).
//!
//! ## What this is (and is not)
//!
//! This wheel is the ACTIVE-EXPIRY OPTIMIZATION described in EXPIRATION.md: it lets
//! the owning core find the keys whose deadline has passed in `O(due keys)`, with no
//! random sampling and no scan of unrelated keys, so resident memory for
//! expired-but-not-yet-reclaimed keys stays bounded under traffic. It is NOT the
//! correctness guarantee: the lazy expiry-on-read backstop already in
//! `ironcache-store` (`now > expire_at` on every read/rmw/contains/type_of) is what
//! guarantees a client never OBSERVES an expired key. The wheel only bounds the
//! memory those reaped-on-read keys would otherwise hold while idle.
//!
//! ## Why a stale wheel entry is harmless (no kvobj back-pointer)
//!
//! Because the lazy backstop is the correctness guarantee, the wheel need NOT be
//! perfectly consistent with the store's real `expire_at`. A key that was re-TTL'd
//! (EXPIRE again), PERSISTed, or overwritten still has its OLD deadline registered
//! in the wheel, but the active drain RE-CHECKS the store's real `expire_at` before
//! deleting: a key whose stored deadline is not actually past `now` is skipped, and a
//! key that no longer exists is a no-op. So a stale registration costs at most one
//! wasted store probe; it never deletes a live key. This is precisely why the kvobj
//! carries NO wheel back-pointer (no slot index to keep in sync, OBJECT_LAYOUT.md):
//! registrations are append-only and self-correcting.
//!
//! ## What a stale entry costs, and how their number stays bounded
//!
//! Harmless is not free: an entry holds a copy of the key, and a stale one would keep it until
//! the old deadline is reached. A key that is rewritten once a second with a TTL of an hour would
//! have 3,600 of them. So the owner of the wheel compares [`TimingWheel::len`] with the number of
//! keys that have a deadline, and when the wheel holds many more it calls [`TimingWheel::sweep`],
//! which looks at a few entries at a time and drops those whose key has another deadline by now,
//! or none. [`TimingWheel::bytes`] says what the wheel takes, so that it can be counted against
//! `maxmemory` like everything else a shard holds.
//!
//! ## Structure: a hashed hierarchical wheel
//!
//! Four levels of [`WHEEL_SIZE`] slots each, with the bottom level at
//! [`TICK_MS`]-millisecond resolution (the slot resolution / level count is a
//! #8/EXPIRATION.md harness-tunable; the consts here are the documented defaults).
//! A deadline lands in the lowest level whose span still contains it; as the wheel
//! advances, entries CASCADE down from coarse levels into finer ones until they
//! reach level 0, where advancing a tick yields the keys due in that tick. This is
//! the classic hashed-hierarchical timing wheel (Varghese and Lauck): O(1)
//! registration and O(due) extraction without an O(keyspace) scan.
//!
//! ## Determinism and shared-nothing (ADR-0002/0003/0005)
//!
//! Time enters ONLY as the `now: UnixMillis` argument the owning core passes (from
//! the Env clock at the binary edge); this crate imports neither `std::time` nor
//! `rand`. The wheel is per-shard and unsynchronized: plain owned `Vec`/`Queue`
//! fields, no `std::sync` lock, no atomic, no interior mutability beyond `&mut self`
//! (the server owns it as `Rc<RefCell<TimingWheel>>`, exactly like the store/env).

#![forbid(unsafe_code)]

mod queue;

use ironcache_storage::{UnixMillis, allocated_size};
use queue::Queue;

/// The bottom-level slot resolution in milliseconds (EXPIRATION.md "wheel
/// granularity", a #8 harness-tunable). A deadline is bucketed at this resolution,
/// so the active drain may lag a key's true deadline by up to one tick; the lazy
/// backstop still prevents OBSERVING the key in that window, so this only affects
/// how promptly idle memory is reclaimed, never correctness. 100ms balances wheel
/// memory against reclamation latency.
pub const TICK_MS: u64 = 100;

/// Slots per wheel level. A power of two so the slot index is a cheap mask, and so
/// the four levels span `TICK_MS * WHEEL_SIZE^4` milliseconds before a deadline
/// overflows the top level (with `TICK_MS=100`, `WHEEL_SIZE=64`: ~1.6e9 seconds,
/// ~52 years), comfortably past any practical TTL.
pub const WHEEL_SIZE: usize = 64;

/// The number of hierarchical levels.
pub const LEVELS: usize = 4;

/// The maximum number of elapsed ticks a single [`TimingWheel::advance`] processes
/// (the tick-walk bound). [`crate::TimingWheel::advance`]'s `max` caps the POPPED keys,
/// but without this an idle gap would still cost O(gap) ticks of cascade/drain work on
/// the first command after the gap. With this cap the per-call work is bounded; the
/// wheel carries `current_tick` forward so subsequent commands (and the 3c background
/// timer) converge to `now`. An EMPTY wheel skips the walk entirely (O(1)
/// fast-forward), so this cap only ever binds a non-empty, sparsely-populated wheel
/// crossed by a large gap; the lazy-read backstop remains the correctness guarantee,
/// so a deferred tick only delays idle-memory reclamation, never observation.
pub const MAX_TICKS_PER_CALL: u64 = 4 * WHEEL_SIZE as u64;

/// A registered expiry: the `(db, key)` the active drain will offer for reclamation
/// once its tick is reached. The deadline is carried so cascading can re-bucket it
/// at a finer level without re-deriving it.
#[derive(Debug, Clone)]
struct Pending {
    db: u32,
    key: Box<[u8]>,
    /// The absolute deadline this entry was registered for, as a tick index
    /// (`deadline_ms / TICK_MS`). Cascading re-buckets against this.
    tick: u64,
}

/// A per-shard hierarchical timing wheel keyed by absolute deadline ([`UnixMillis`]).
///
/// The owning core registers a deadline whenever a command sets a TTL and drains due
/// entries with [`TimingWheel::advance`]. See the module docs for why a stale entry
/// is harmless (the active drain re-checks the store's real `expire_at`).
#[derive(Debug)]
pub struct TimingWheel {
    /// `slots[level][slot]` is the queue of pending entries bucketed at that level.
    /// Level 0 is the finest ([`TICK_MS`] per slot); each higher level's slot spans
    /// `WHEEL_SIZE` times the level below it.
    slots: Vec<Vec<Queue<Pending>>>,
    /// The current logical tick the wheel has advanced to (`now_ms / TICK_MS`). An
    /// entry whose tick is `<= current_tick` has had its deadline reached. `None`
    /// until the first `advance` establishes the time base; the first advance does
    /// not fire anything (it only sets the origin), matching the Valkey
    /// `now > deadline` boundary, where a key registered for the current tick is not
    /// yet due.
    current_tick: Option<u64>,
    /// The number of entries currently registered.
    len: usize,
    /// What the entries take: see [`Self::bytes`].
    bytes: usize,
    /// The slot [`Self::sweep`] is at, counted through all levels (`level * WHEEL_SIZE + slot`).
    hand: usize,
    /// How many of the entries in that slot the sweep has not looked at yet. They are the ones at
    /// the front of the queue: an entry that is kept goes to the back, and so does a new one.
    unseen: usize,
}

impl Default for TimingWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl TimingWheel {
    /// A fresh, empty wheel with no time base yet (the first [`Self::advance`]
    /// establishes the origin tick).
    #[must_use]
    pub fn new() -> Self {
        let mut slots = Vec::with_capacity(LEVELS);
        for _ in 0..LEVELS {
            let mut level = Vec::with_capacity(WHEEL_SIZE);
            for _ in 0..WHEEL_SIZE {
                level.push(Queue::default());
            }
            slots.push(level);
        }
        TimingWheel {
            slots,
            current_tick: None,
            len: 0,
            bytes: 0,
            hand: 0,
            unseen: 0,
        }
    }

    /// The number of entries currently registered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the wheel holds no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// What the entries cost the allocator: the copies of the keys and the queues they are in.
    /// The frame of the wheel (20 KiB, the same for every shard) is not part of it, so an empty
    /// wheel says 0.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether two deadlines end up in the same place, so that one entry does for both.
    #[must_use]
    pub fn same_tick(a: UnixMillis, b: UnixMillis) -> bool {
        a.0 / TICK_MS == b.0 / TICK_MS
    }

    /// Put an entry at the back of a slot. The caller has counted the entry and its key.
    fn enqueue(&mut self, (level, slot): (usize, usize), entry: Pending) {
        let queue = &mut self.slots[level][slot];
        let before = queue.bytes();
        queue.push_back(entry);
        self.bytes = self.bytes - before + queue.bytes();
    }

    /// Take the entry at the front of a slot out of the wheel.
    fn dequeue(&mut self, (level, slot): (usize, usize)) -> Option<Pending> {
        let queue = &mut self.slots[level][slot];
        let before = queue.bytes();
        let entry = queue.pop_front()?;
        self.len -= 1;
        self.bytes = self.bytes - before + queue.bytes() - allocated_size(entry.key.len());
        Some(entry)
    }

    /// The span, in ticks, of one slot at `level` (`WHEEL_SIZE^level`).
    fn level_span(level: usize) -> u64 {
        (WHEEL_SIZE as u64).pow(level as u32)
    }

    /// Pick the level and slot for an entry whose deadline is `tick`, given the
    /// wheel is currently at `base` ticks. The entry lands in the LOWEST level whose
    /// per-slot span still distinguishes its remaining delay; a deadline already at
    /// or behind `base` is bucketed into level 0's current slot so the next advance
    /// offers it immediately.
    fn position(base: u64, tick: u64) -> (usize, usize) {
        let delay = tick.saturating_sub(base);
        // A deadline already at or behind `base` (delay == 0) must land in level 0's
        // CURRENT slot (`base % WHEEL_SIZE`), NOT `tick % WHEEL_SIZE`: a past `tick`
        // hashes to a slot the forward sweep already passed, so it would wait a full
        // WHEEL_SIZE-tick revolution before being drained. Bucketing it at the current
        // slot lets the very next advance (which drains `base`'s slot) retire it.
        if delay == 0 {
            return (0, (base % WHEEL_SIZE as u64) as usize);
        }
        // Find the finest level whose total span (WHEEL_SIZE slots) covers `delay`.
        for level in 0..LEVELS {
            let span = Self::level_span(level);
            if delay < span * WHEEL_SIZE as u64 {
                // Slot within this level: which of the WHEEL_SIZE buckets at this
                // resolution the absolute `tick` falls into.
                let slot = ((tick / span) % WHEEL_SIZE as u64) as usize;
                return (level, slot);
            }
        }
        // Beyond the top level's reach: clamp into the top level's slot for `tick`
        // (a deadline ~52 years out with the defaults; it cascades down as time
        // approaches). Correctness is unaffected because the lazy backstop governs.
        let top = LEVELS - 1;
        let span = Self::level_span(top);
        let slot = ((tick / span) % WHEEL_SIZE as u64) as usize;
        (top, slot)
    }

    /// Register `(db, key)` to be offered for reclamation once `deadline` has passed.
    ///
    /// Registration is append-only and need not be consistent with the store's real
    /// `expire_at` (the active drain re-checks before deleting; see the module docs),
    /// so a re-TTL or PERSIST simply leaves a harmless stale entry rather than
    /// requiring a wheel update. Cheap: O(1) amortized.
    pub fn register(&mut self, db: u32, key: &[u8], deadline: UnixMillis) {
        let tick = deadline.0 / TICK_MS;
        let base = self.current_tick.unwrap_or(tick);
        self.len += 1;
        self.bytes += allocated_size(key.len());
        self.enqueue(
            Self::position(base, tick),
            Pending {
                db,
                key: key.into(),
                tick,
            },
        );
    }

    /// Forget every entry. For an owner who knows that no key has a deadline any more.
    pub fn clear(&mut self) {
        for queue in self.slots.iter_mut().flatten() {
            // Mostly there are few entries, or a single one: a lock that has been released.
            if !queue.is_empty() {
                *queue = Queue::default();
            }
        }
        self.len = 0;
        self.bytes = 0;
        self.unseen = 0;
    }

    /// Look at up to `looks` entries and drop those that are stale: the key is gone, or its
    /// deadline is in another tick than the one the entry stands for. `deadline_of` says what
    /// deadline a key has now.
    ///
    /// Each call goes on where the last one stopped and the sweep goes round the wheel, so every
    /// entry gets its turn. When `k` keys are rewritten all the time and the wheel is allowed one
    /// and a half entries per key, one to two looks for each rewrite keep it there.
    pub fn sweep(
        &mut self,
        looks: usize,
        mut deadline_of: impl FnMut(u32, &[u8]) -> Option<UnixMillis>,
    ) {
        for _ in 0..looks {
            if self.len == 0 {
                return;
            }
            let slot = |hand: usize| (hand / WHEEL_SIZE, hand % WHEEL_SIZE);
            let mut at = slot(self.hand);
            // Entries may have fired or moved on to a finer level since the last call.
            self.unseen = self.unseen.min(self.slots[at.0][at.1].len());
            while self.unseen == 0 {
                self.hand = (self.hand + 1) % (LEVELS * WHEEL_SIZE);
                at = slot(self.hand);
                self.unseen = self.slots[at.0][at.1].len();
            }
            self.unseen -= 1;
            let queue = &mut self.slots[at.0][at.1];
            let current = queue.front().is_some_and(|entry| {
                deadline_of(entry.db, &entry.key)
                    .is_some_and(|deadline| deadline.0 / TICK_MS == entry.tick)
            });
            if current {
                let before = queue.bytes();
                queue.rotate();
                self.bytes = self.bytes - before + queue.bytes();
            } else {
                self.dequeue(at);
            }
        }
    }

    /// Advance the wheel to `now` and pop up to `max` entries whose deadline has
    /// strictly passed (the Valkey boundary `now > deadline`, i.e. tick strictly
    /// before the current `now` tick); entries exactly at `now == deadline` stay.
    /// Returns the `(db, key)` pairs the caller should attempt to reclaim (after
    /// re-checking the store's real `expire_at`).
    ///
    /// Cascades coarse-level entries down into finer levels as ticks elapse. The
    /// `max` bound keeps the drain off the command-path critical section: the caller
    /// uses a small cap (e.g. `MAX_RECLAIM_PER_CALL`) so a flood of co-expiring keys
    /// is reclaimed across several calls instead of stalling one command. Entries not
    /// returned this call remain bucketed in level 0's elapsed slots and are returned
    /// by a subsequent advance.
    ///
    /// The first advance only establishes the time origin (it sets `current_tick`
    /// and returns nothing), so a deadline registered before any advance is measured
    /// against real elapsed ticks rather than firing spuriously at startup.
    ///
    /// ## Bounded per-call work across an idle gap (#4)
    ///
    /// The `max` cap bounds the POPPED keys, but the tick WALK is bounded too: an EMPTY
    /// wheel fast-forwards `current_tick` to `now_tick` in O(1) (the common idle case),
    /// and a non-empty wheel processes at most [`MAX_TICKS_PER_CALL`] elapsed ticks per
    /// call, carrying `current_tick` forward so later commands converge. So the first
    /// command after a long idle gap does NOT pay O(gap).
    pub fn advance(&mut self, now: UnixMillis, max: usize) -> Vec<(u32, Box<[u8]>)> {
        let now_tick = now.0 / TICK_MS;
        let Some(mut cur) = self.current_tick else {
            self.current_tick = Some(now_tick);
            return Vec::new();
        };
        if max == 0 {
            // Nothing to pop; do not move the clock so a later non-zero-max call still
            // cascades these ticks. (A zero-budget drain is a no-op.)
            return Vec::new();
        }

        // O(1) empty-wheel fast-forward (the #4 advance bound): with no registered
        // entries there is nothing to cascade or drain across the elapsed ticks, so jump
        // straight to `now_tick` instead of walking each tick. This is the common case
        // for the first command after an idle gap, which otherwise paid O(gap).
        if self.len == 0 {
            self.current_tick = Some(now_tick);
            return Vec::new();
        }

        let mut due: Vec<(u32, Box<[u8]>)> = Vec::new();

        // Bound the tick walk to MAX_TICKS_PER_CALL elapsed ticks (the #4 advance
        // bound): even a non-empty, sparsely-populated wheel crossed by a large gap pays
        // only O(cap) per call, and `current_tick` carries forward so subsequent
        // commands converge to `now`. The reclamation stays bounded; the lazy backstop
        // is the correctness guarantee.
        let walk_limit = now_tick.min(cur.saturating_add(MAX_TICKS_PER_CALL));

        // Walk tick by tick from the current position up to (but NOT including)
        // now_tick: a key with deadline tick T is due only once we have advanced PAST
        // T (now_tick > T), matching `now > deadline`. At each elapsed tick we cascade
        // higher levels down, then drain level 0's slot for that tick.
        while cur < walk_limit {
            // The tick we are about to retire is `cur` (entries due strictly before
            // now_tick). Cascade higher levels at level boundaries so their entries
            // reach finer slots before we drain.
            self.cascade(cur);

            let slot = (cur % WHEEL_SIZE as u64) as usize;
            // Drain this slot up to the remaining budget.
            while due.len() < max {
                let Some(p) = self.dequeue((0, slot)) else {
                    break;
                };
                due.push((p.db, p.key));
            }
            if due.len() >= max {
                // Budget exhausted mid-slot: keep `current_tick` at `cur` so the
                // remaining entries in this (and later) elapsed slots are drained by
                // the next call. We have NOT finished retiring `cur`.
                self.current_tick = Some(cur);
                return due;
            }
            cur += 1;
        }

        self.current_tick = Some(cur);
        due
    }

    /// Cascade entries from higher levels down toward level 0 as the wheel reaches a
    /// level boundary at `tick`. When `tick` crosses a slot boundary of level
    /// `level >= 1` (i.e. `tick` is a multiple of that level's span), the entries in
    /// that level's now-current slot are re-bucketed into the appropriate finer level
    /// against the new base, so they land in level 0 by the time their tick is
    /// retired.
    fn cascade(&mut self, tick: u64) {
        for level in 1..LEVELS {
            let span = Self::level_span(level);
            // Only re-bucket this level when `tick` is at one of its slot boundaries
            // (its resolution): between boundaries the level's contents are not yet
            // ready to move down.
            if tick % span != 0 {
                continue;
            }
            let slot = ((tick / span) % WHEEL_SIZE as u64) as usize;
            if self.slots[level][slot].is_empty() {
                continue;
            }
            let drained = std::mem::take(&mut self.slots[level][slot]);
            self.bytes -= drained.bytes();
            for p in drained {
                // Re-bucket against the new base `tick`; an entry whose deadline is
                // now within a finer level moves there, otherwise it stays at this
                // resolution one slot further along (handled by position()).
                self.enqueue(Self::position(tick, p.tick), p);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(t: u64) -> UnixMillis {
        UnixMillis(t)
    }

    /// Drain every due entry at `now`, advancing repeatedly until the wheel has both
    /// fully caught up to `now_tick` AND popped everything due. A single `advance` is
    /// bounded (the #4 per-call tick cap + the `max` pop cap), so "an empty batch" no
    /// longer means "fully drained": we keep going until `current_tick == now_tick` and
    /// a final advance yields nothing.
    fn drain_all(w: &mut TimingWheel, now: UnixMillis, max: usize) -> Vec<Vec<u8>> {
        let now_tick = now.0 / TICK_MS;
        let mut out = Vec::new();
        loop {
            let batch = w.advance(now, max);
            let empty = batch.is_empty();
            for (_, k) in batch {
                out.push(k.into_vec());
            }
            // Stop once the wheel has caught up to `now` AND the last advance popped
            // nothing (no more due entries this tick).
            if empty && w.current_tick == Some(now_tick) {
                break;
            }
        }
        out
    }

    #[test]
    fn first_advance_sets_origin_and_fires_nothing() {
        let mut w = TimingWheel::new();
        w.register(0, b"k", ms(50));
        // Before any time base, the first advance only establishes the origin.
        let fired = w.advance(ms(10_000), 100);
        assert!(fired.is_empty(), "first advance must not fire");
        assert_eq!(w.len(), 1, "the entry is still registered");
    }

    #[test]
    fn alive_at_deadline_due_one_tick_past() {
        // Valkey boundary `now > deadline`: a key with deadline D is ALIVE at now==D
        // and due only once now strictly exceeds D by at least one tick.
        let mut w = TimingWheel::new();
        // Establish the origin at t=0.
        assert!(w.advance(ms(0), 100).is_empty());
        // Deadline at exactly 100ms (tick 1).
        w.register(0, b"k", ms(100));
        // At now == 100 (tick 1): the key's tick (1) is not strictly before now_tick
        // (1), so it is NOT due.
        assert!(w.advance(ms(100), 100).is_empty(), "alive at deadline");
        // At now == 200 (tick 2): now_tick 2 > deadline tick 1, so it fires.
        let fired = w.advance(ms(200), 100);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].1.as_ref(), b"k");
        assert!(w.is_empty());
    }

    #[test]
    fn advance_yields_exactly_due_keys_none_early() {
        let mut w = TimingWheel::new();
        assert!(w.advance(ms(0), 100).is_empty());
        w.register(0, b"soon", ms(100)); // tick 1
        w.register(0, b"later", ms(1_000)); // tick 10
        // Advance to t=500 (tick 5): only "soon" (tick 1 < 5) is due; "later" is not.
        let fired = w.advance(ms(500), 100);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].1.as_ref(), b"soon");
        // "later" is still registered.
        assert_eq!(w.len(), 1);
        // Advance past tick 10 -> "later" fires.
        let fired2 = w.advance(ms(1_100), 100);
        assert_eq!(fired2.len(), 1);
        assert_eq!(fired2[0].1.as_ref(), b"later");
        assert!(w.is_empty());
    }

    #[test]
    fn bounded_drain_takes_ceil_n_over_m_advances() {
        // N due entries, max M per advance => ceil(N/M) advances to drain all.
        let mut w = TimingWheel::new();
        assert!(w.advance(ms(0), 100).is_empty());
        let n = 25usize;
        for i in 0..n {
            // All share the same tick (1) so they are all due at once.
            w.register(0, format!("k{i}").as_bytes(), ms(100));
        }
        let m = 10usize;
        let now = ms(10_000);
        let mut advances = 0;
        let mut total = 0;
        loop {
            let batch = w.advance(now, m);
            if batch.is_empty() {
                break;
            }
            advances += 1;
            total += batch.len();
            assert!(batch.len() <= m, "each advance respects the max bound");
        }
        assert_eq!(total, n, "all entries eventually drained");
        // ceil(25/10) = 3.
        assert_eq!(advances, 3, "ceil(N/M) advances");
        assert!(w.is_empty());
    }

    #[test]
    fn cascade_across_levels_brings_distant_deadline_due() {
        // A deadline far enough out to land in a higher level must cascade down and
        // still fire at the right tick.
        let mut w = TimingWheel::new();
        assert!(w.advance(ms(0), 100).is_empty());
        // Level 0 spans TICK_MS*WHEEL_SIZE = 100*64 = 6400ms. Pick a deadline beyond
        // that so it starts in level 1+.
        let deadline = TICK_MS * (WHEEL_SIZE as u64) * 3; // tick 192, in level 1
        w.register(0, b"far", ms(deadline));
        // Not due before the deadline tick.
        assert!(
            w.advance(ms(deadline), 100).is_empty(),
            "alive at the deadline tick"
        );
        // Due once strictly past (advance one full tick beyond).
        let fired = w.advance(ms(deadline + TICK_MS), 100);
        assert_eq!(fired.len(), 1, "cascaded entry fires after its deadline");
        assert_eq!(fired[0].1.as_ref(), b"far");
        assert!(w.is_empty());
    }

    #[test]
    fn many_distinct_deadlines_fire_in_order_across_levels() {
        let mut w = TimingWheel::new();
        assert!(w.advance(ms(0), 100).is_empty());
        // A spread of deadlines crossing level boundaries.
        let deadlines = [
            100u64,    // level 0
            6_400,     // level 0 edge / level 1 start
            12_800,    // level 1
            409_600,   // level 2 range
            1_000_000, // level 2/3
        ];
        for (i, d) in deadlines.iter().enumerate() {
            w.register(0, format!("k{i}").as_bytes(), ms(*d));
        }
        // Drain fully at a time well past the largest deadline.
        let fired = drain_all(&mut w, ms(2_000_000), 100);
        assert_eq!(fired.len(), deadlines.len(), "all distinct deadlines fired");
        assert!(w.is_empty());
    }

    #[test]
    fn determinism_under_fixed_now_sequence() {
        // The same registrations replayed against the same `now` sequence yield the
        // identical due-key sequence (ADR-0003: the wheel reads time only via `now`).
        let run = || -> Vec<(u32, Vec<u8>)> {
            let mut w = TimingWheel::new();
            w.advance(ms(0), 100);
            for i in 0..50u32 {
                w.register(
                    i % 3,
                    format!("key{i}").as_bytes(),
                    ms(100 + u64::from(i) * 37),
                );
            }
            let mut out = Vec::new();
            // A fixed sequence of advances.
            for step in [200u64, 600, 1_500, 3_000, 10_000] {
                for (db, k) in w.advance(ms(step), 7) {
                    out.push((db, k.into_vec()));
                }
                // Drain the rest at this step with the same bounded cap.
                loop {
                    let b = w.advance(ms(step), 7);
                    if b.is_empty() {
                        break;
                    }
                    for (db, k) in b {
                        out.push((db, k.into_vec()));
                    }
                }
            }
            out
        };
        let a = run();
        let b = run();
        assert_eq!(a, b, "identical now sequence => identical due sequence");
        assert_eq!(a.len(), 50, "every registered key eventually fired");
    }

    #[test]
    fn past_deadline_fires_on_the_immediately_following_advance() {
        // The #3 fix: a deadline already at or behind the wheel base must be bucketed
        // into level 0's CURRENT slot, so the very next advance (one tick past the base)
        // retires it, instead of waiting up to a full WHEEL_SIZE-tick revolution.
        let mut w = TimingWheel::new();
        // Establish the origin well into the wheel (base tick 1000 -> slot 1000 % 64).
        assert!(w.advance(ms(1000 * TICK_MS), 100).is_empty());
        // Register a deadline FAR in the past (tick 3, base tick 1000).
        w.register(0, b"stale", ms(3 * TICK_MS));
        assert_eq!(w.len(), 1);
        // The immediately-following advance (one tick past the base) fires it; the old
        // tick%WHEEL_SIZE bucketing would have parked it ~a revolution away.
        let fired = w.advance(ms(1001 * TICK_MS), 100);
        assert_eq!(fired.len(), 1, "past deadline fires on the next advance");
        assert_eq!(fired[0].1.as_ref(), b"stale");
        assert!(w.is_empty());
    }

    #[test]
    fn empty_wheel_fast_forwards_over_a_huge_gap_in_o1() {
        // The #4 fix (a): an EMPTY wheel advanced across an enormous idle gap does NOT
        // walk every tick; it fast-forwards current_tick to now_tick in O(1) and returns
        // immediately. A 30-day gap is ~25.9M ticks (TICK_MS=100); walking it would be
        // O(gap), here it is a single jump.
        let mut w = TimingWheel::new();
        assert!(w.advance(ms(0), 100).is_empty()); // origin at tick 0
        let huge = 30u64 * 24 * 60 * 60 * 1000; // 30 days in ms
        let fired = w.advance(ms(huge), 100);
        assert!(fired.is_empty(), "empty wheel fires nothing across the gap");
        // current_tick jumped straight to now_tick (no per-tick walk).
        assert_eq!(w.current_tick, Some(huge / TICK_MS));
        // A subsequent registration + advance still works against the fast-forwarded
        // base (no spurious early fire, normal operation resumes).
        w.register(0, b"k", ms(huge + 100));
        assert!(
            w.advance(ms(huge + 100), 100).is_empty(),
            "alive at deadline"
        );
        let fired2 = w.advance(ms(huge + 200), 100);
        assert_eq!(fired2.len(), 1);
        assert_eq!(fired2[0].1.as_ref(), b"k");
    }

    #[test]
    fn nonempty_wheel_advance_is_bounded_per_call_across_a_gap() {
        // The #4 fix (b): a non-empty, SPARSE wheel crossed by a large gap processes at
        // most MAX_TICKS_PER_CALL elapsed ticks per call (bounded work), carrying
        // current_tick forward so subsequent calls converge. The entry far in the future
        // is NOT reached in the first bounded call, but current_tick still advanced by
        // exactly the cap.
        let mut w = TimingWheel::new();
        assert!(w.advance(ms(0), 100).is_empty()); // origin at tick 0
        // One entry whose deadline is well beyond a single capped walk.
        let far_tick = MAX_TICKS_PER_CALL * 10; // 2560 ticks out
        w.register(0, b"far", ms(far_tick * TICK_MS));
        // Advance across the whole gap in ONE call: the walk is capped, so current_tick
        // advances by exactly MAX_TICKS_PER_CALL (not the full gap) and "far" is not yet
        // due.
        let now_tick = far_tick + 1;
        let fired = w.advance(ms(now_tick * TICK_MS), 100);
        assert!(
            fired.is_empty(),
            "the far entry is not reached in one capped call"
        );
        assert_eq!(
            w.current_tick,
            Some(MAX_TICKS_PER_CALL),
            "current_tick advanced by exactly the per-call cap, not the full gap"
        );
        // Subsequent calls converge: each advances the (now still non-empty) wheel by up
        // to the cap until the entry's tick is retired. A bounded number of calls drains
        // it (here it is reached once current_tick passes far_tick).
        let mut calls = 0;
        loop {
            let batch = w.advance(ms(now_tick * TICK_MS), 100);
            calls += 1;
            if !batch.is_empty() {
                assert_eq!(batch[0].1.as_ref(), b"far");
                break;
            }
            assert!(calls < 100, "must converge in a bounded number of calls");
        }
        assert!(w.is_empty());
    }

    /// What `len` and `bytes` have to be, counted from scratch.
    fn recount(w: &TimingWheel) -> (usize, usize) {
        let mut len = 0;
        let mut bytes = 0;
        for queue in w.slots.iter().flatten() {
            len += queue.len();
            bytes += queue.bytes();
            bytes += queue
                .iter()
                .map(|p| allocated_size(p.key.len()))
                .sum::<usize>();
        }
        (len, bytes)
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

    #[test]
    fn the_bytes_are_what_a_recount_says_after_every_step() {
        let mut number = numbers(1);
        let mut w = TimingWheel::new();
        let mut now = 5_000_000;
        w.advance(ms(now), 1);
        for step in 0..20_000 {
            match number(100) {
                // Deadlines on every level, some of them past, for keys of all lengths.
                0..=59 => {
                    let key = vec![b'k'; number(70) as usize];
                    let reach = 10u64.pow(2 + number(8) as u32);
                    let deadline = ms(now - 1_000 + number(reach));
                    w.register(number(3) as u32, &key, deadline);
                }
                60..=79 => {
                    let reach = 10u64.pow(1 + number(6) as u32);
                    now += number(reach);
                    w.advance(ms(now), number(200) as usize);
                }
                // Half of the entries it looks at are stale.
                80..=98 => w.sweep(number(50) as usize, |db, key| {
                    (number(2) == 0).then(|| ms(u64::from(db) + key.len() as u64))
                }),
                _ if number(20) == 0 => w.clear(),
                _ => {}
            }
            assert_eq!((w.len(), w.bytes()), recount(&w), "after step {step}");
        }
        drain_all(&mut w, ms(now + 200_000_000_000), 1_000);
        assert_eq!(recount(&w), (0, 0), "an empty wheel takes nothing");
    }

    #[test]
    fn a_sweep_looks_at_every_entry_and_drops_only_the_stale_ones() {
        let mut w = TimingWheel::new();
        w.advance(ms(0), 1);
        // Entries on several levels, and a few of them in the same slot.
        let deadline = |i: u64| ms(100 + i * i * 70);
        for i in 0..300u64 {
            w.register(0, format!("k{i}").as_bytes(), deadline(i));
        }
        // Every third key is gone, and every third one after it has got a later deadline.
        let mut looked_at = std::collections::BTreeSet::new();
        for _ in 0..100 {
            w.sweep(3, |_, key| {
                let i: u64 = std::str::from_utf8(&key[1..]).unwrap().parse().unwrap();
                assert!(looked_at.insert(i), "k{i} had two turns in one round");
                match i % 3 {
                    0 => None,
                    1 => Some(ms(deadline(i).0 + TICK_MS)),
                    _ => Some(deadline(i)),
                }
            });
        }
        assert_eq!(looked_at.len(), 300, "one round is one look at each entry");
        assert_eq!(w.len(), 100);
        let mut left = drain_all(&mut w, ms(100 + 300 * 300 * 70 + 200), 1_000);
        left.sort();
        let mut expected: Vec<Vec<u8>> = (0..300u64)
            .filter(|i| i % 3 == 2)
            .map(|i| format!("k{i}").into_bytes())
            .collect();
        expected.sort();
        assert_eq!(left, expected, "what is left still fires");
    }

    #[test]
    fn a_wheel_whose_keys_are_rewritten_all_the_time_stays_in_proportion() {
        const KEYS: usize = 2_000;
        let mut number = numbers(2);
        let mut w = TimingWheel::new();
        let mut now = 1_000_000;
        w.advance(ms(now), 1);
        let mut deadlines: Vec<Option<UnixMillis>> = vec![None; KEYS];
        let mut looks = 0;
        let mut longest = 0;
        // 100 rewrites per key, 20 a millisecond, with a TTL that none of them lives to see.
        for write in 0..KEYS * 100 {
            now += u64::from(write % 20 == 0);
            assert!(w.advance(ms(now), 20).is_empty(), "nothing is due");
            let i = number(KEYS as u64) as usize;
            let deadline = ms(now + 3_600_000);
            let before = deadlines[i].replace(deadline);
            if !before.is_some_and(|before| TimingWheel::same_tick(before, deadline)) {
                w.register(0, &i.to_le_bytes(), deadline);
            }
            if w.len() > KEYS * 3 / 2 {
                w.sweep(4, |_, key| {
                    looks += 1;
                    deadlines[usize::from_le_bytes(key.try_into().unwrap())]
                });
            }
            longest = longest.max(w.len());
        }
        assert!(longest <= KEYS * 8 / 5, "{longest} entries, {KEYS} keys");
        let per_rewrite = f64::from(looks) / (KEYS * 100) as f64;
        assert!(per_rewrite < 2.0, "{per_rewrite} looks for each rewrite");
    }

    #[test]
    fn zero_max_is_a_noop_and_preserves_entries() {
        let mut w = TimingWheel::new();
        w.advance(ms(0), 100);
        w.register(0, b"k", ms(100));
        let fired = w.advance(ms(10_000), 0);
        assert!(fired.is_empty(), "max==0 fires nothing");
        assert_eq!(w.len(), 1, "max==0 keeps the entry");
        // A later non-zero drain still gets it.
        let fired2 = w.advance(ms(10_000), 100);
        assert_eq!(fired2.len(), 1);
    }
}

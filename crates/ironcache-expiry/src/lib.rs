// SPDX-License-Identifier: MIT OR Apache-2.0
//! The timing wheel of a shard (EXPIRATION.md #51, ADR-0002/0003/0005): it holds the deadlines of
//! the shard's keys and hands each of them out once it has passed, without looking at the others.
//!
//! The store owns it, and gives it a [`Timer`] for each deadline that a key gets. It only serves to
//! free the memory of expired keys in time. That no client sees an expired key is up to the store,
//! which checks the deadline whenever a key is used.
//!
//! ## Old timers
//!
//! A timer stays in the wheel when its key is deleted or gets another deadline, since neither the
//! key nor the wheel knows where the timer is. That does no harm, because the store looks at the
//! key before it removes anything. If the deadline has moved on, the timer even does for the new one:
//! it comes out, and the store registers it again. But those of deleted keys take memory: a key that
//! is written and deleted every second with a TTL of an hour would have 3,600 timers. So the store
//! compares [`TimingWheel::len`] with the number of its keys that have a deadline, and when there are
//! many more timers than that it calls [`TimingWheel::sweep`], which looks at a few of them at a time
//! and drops the old ones.
//!
//! ## Structure
//!
//! There are [`LEVELS`] levels of [`WHEEL_SIZE`] slots each. A slot of the first level is for one
//! tick, which is [`TICK_MS`], and a slot of the next level for as many ticks as the whole level
//! below it. A timer goes into the lowest level that reaches its deadline. When the time of a slot
//! on a higher level comes, its timers move down. This is the hashed hierarchical timing wheel of
//! Varghese and Lauck. A timer moves a few times at most, and nothing is ever sorted.
//!
//! All keys that got the same TTL at about the same time are in one slot, which may be millions.
//! [`TimingWheel::advance`] moves them down a few at a time, and stops the clock of the wheel until
//! they have arrived. It goes from one filled slot to the next, so the time in between costs
//! nothing.
//!
//! What a timer stands for can be a lot of work as well, such as a hash with a million fields whose
//! time is up. Then its owner does a part of it, sets the timer aside ([`TimingWheel::set_aside`]), and
//! comes back to it later. Until then the wheel does not say that it is done.
//!
//! ## Determinism
//!
//! The time comes in as an argument, from the Env clock (ADR-0003). There is no other clock here,
//! no randomness and no lock.

#![forbid(unsafe_code)]

mod queue;

use ironcache_storage::UnixMillis;
use queue::Queue;

/// How many milliseconds a tick has. A key that expires is removed up to a tick later than it
/// could be.
pub const TICK_MS: u64 = 100;

/// Slots per level: as many as a `u64` has bits.
pub const WHEEL_SIZE: usize = 64;

/// The number of levels. Together they reach `WHEEL_SIZE.pow(LEVELS)` ticks ahead, 19 days. A
/// deadline beyond that goes round the last level until it is near enough.
pub const LEVELS: usize = 4;

/// How many timers [`TimingWheel::advance`] moves down for each one that it may hand out. A move
/// takes about ten nanoseconds. No timer moves more often than there are levels.
const MOVES: usize = 4;

/// A slot is this many bits of a tick.
const SLOT_BITS: u32 = WHEEL_SIZE.trailing_zeros();

/// If the clock is set back by no more than this many ticks, a minute, the wheel waits for it.
const PATIENCE: u32 = 600;

/// The wheel starts at this tick, in the middle of what a `u32` can count. That leaves almost seven
/// years on either side.
const START: u32 = 1 << 31;

/// The tick of a deadline that is too far away to count.
const FAR: u32 = u32::MAX;

/// The tick of a timer that is to come out as soon as possible, whatever its deadline is.
const AT_ONCE: u32 = 0;

/// What the owner of the wheel gives it for a deadline, and gets back when the deadline has passed.
/// To the wheel these are just numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timer {
    /// The hash by which the owner finds the key.
    pub hash: u64,
    /// Whatever else the owner has to know.
    pub tag: u32,
}

/// A timer in the wheel. The fields of [`Timer`] are on their own here, so that it takes 16 bytes.
#[derive(Debug, Clone, Copy)]
struct Entry {
    hash: u64,
    tag: u32,
    /// The tick of the deadline, counted from [`TimingWheel::origin`].
    tick: u32,
}

impl Entry {
    fn timer(self) -> Timer {
        Timer {
            hash: self.hash,
            tag: self.tag,
        }
    }
}

/// See the module documentation.
#[derive(Debug)]
pub struct TimingWheel {
    /// Slot `s` of level `l` is at `l * WHEEL_SIZE + s`.
    slots: Vec<Queue<Entry>>,
    /// Which slots are not empty: bit `s` of `filled[l]`.
    filled: [u64; LEVELS],
    /// Timers whose slot has had its time, on their way to a lower level.
    falling: Vec<Queue<Entry>>,
    /// Timers that were handed out, but their owner is not done with them yet.
    aside: Queue<Entry>,
    /// The tick, counted from 1970, that ticks are counted from in here.
    origin: u64,
    /// The tick that the wheel is at. All timers before it have been handed out, except for the `late` ones.
    current: u32,
    /// Whether there may be timers whose deadline had passed already when they went in. They come out at the end of the current
    /// tick.
    late: bool,
    len: usize,
    bytes: usize,
    /// The slot that [`Self::sweep`] is at.
    hand: usize,
    /// How many timers in that slot the sweep has not looked at yet. They are the ones at the front
    /// of the queue: a timer that stays goes to the back, and so does a new one.
    unseen: usize,
}

impl TimingWheel {
    /// An empty wheel that is at the time `now`.
    ///
    /// If [`Self::advance`] is called with an earlier time later, or with one that is years ahead, the
    /// wheel starts anew then.
    #[must_use]
    pub fn new(now: UnixMillis) -> Self {
        let mut wheel = TimingWheel {
            slots: std::iter::repeat_with(Queue::default)
                .take(LEVELS * WHEEL_SIZE)
                .collect(),
            filled: [0; LEVELS],
            falling: Vec::new(),
            aside: Queue::default(),
            origin: 0,
            current: 0,
            late: false,
            len: 0,
            bytes: 0,
            hand: 0,
            unseen: 0,
        };
        wheel.start_at(now);
        wheel
    }

    /// The number of timers in the wheel, old ones included.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there is no timer in the wheel.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// What the timers cost the allocator. The frame of the wheel, 20 KiB, is not part of it, so
    /// this is 0 for an empty wheel.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// All timers for deadlines before this time have been handed out, and their owner is done with them. `None`: there may be
    /// some whose deadline had passed already when they went in. This can last if the clock was set back, and the wheel waits
    /// for it.
    #[must_use]
    pub fn done_before(&self) -> Option<UnixMillis> {
        let tick = self.origin + u64::from(self.current);
        let is_done = !self.late && self.aside.is_empty();
        is_done.then(|| UnixMillis(tick.saturating_mul(TICK_MS)))
    }

    /// Hand `timer` out when `deadline` has passed.
    pub fn register(&mut self, deadline: UnixMillis, timer: Timer) {
        self.enqueue(Entry {
            hash: timer.hash,
            tag: timer.tag,
            tick: self.tick_of(deadline),
        });
    }

    /// Keep `timer`, which [`Self::advance`] has handed out. Its owner has more to do for it than it may
    /// do at once, and asks for it again with [`Self::next_set_aside`].
    pub fn set_aside(&mut self, timer: Timer) {
        let before = self.aside.bytes();
        self.aside.push_back(Entry {
            hash: timer.hash,
            tag: timer.tag,
            tick: AT_ONCE,
        });
        self.bytes = self.bytes - before + self.aside.bytes();
        self.len += 1;
    }

    /// Take out the timer that was set aside first.
    pub fn next_set_aside(&mut self) -> Option<Timer> {
        let before = self.aside.bytes();
        let entry = self.aside.pop_front()?;
        self.bytes = self.bytes - before + self.aside.bytes();
        self.len -= 1;
        Some(entry.timer())
    }

    /// Whether there is anything to do at `now`, for [`Self::advance`] or because of a timer that was set
    /// aside.
    #[inline]
    #[must_use]
    pub fn is_behind(&self, now: UnixMillis) -> bool {
        let now = self.tick_of(now);
        now > self.current
            || !self.falling.is_empty()
            || !self.aside.is_empty()
            || self.is_far_ahead_of(now)
    }

    /// Go on to `now` and return up to `max` timers whose deadline has passed. A deadline has passed
    /// for the wheel when its tick is over.
    ///
    /// This does only so much work at once. As long as [`Self::is_behind`] says so there may be more
    /// to come, and another call goes on from there.
    ///
    /// A timer can come out too early, if its deadline was years away when it went in, or if the
    /// clock is set back later. Then its owner has to register it again, as for a deadline that has
    /// moved on.
    pub fn advance(&mut self, now: UnixMillis, max: usize) -> Vec<Timer> {
        let mut now_tick = self.tick_of(now);
        // In a few years there would be no numbers left.
        if self.is_far_ahead_of(now_tick) || now_tick > START + START / 2 {
            self.start_at(now);
            now_tick = self.current;
        }
        let mut due = Vec::new();
        let mut moves = max * MOVES;
        loop {
            while !self.falling.is_empty() {
                if moves == 0 {
                    return due;
                }
                moves -= 1;
                if let Some(entry) = self.next_falling() {
                    self.enqueue(entry);
                }
            }
            if self.current >= now_tick {
                return due;
            }
            let slot = self.current as usize % WHEEL_SIZE;
            while due.len() < max {
                let Some(entry) = self.dequeue(slot) else {
                    break;
                };
                due.push(entry.timer());
            }
            if due.len() >= max {
                return due;
            }
            self.turn_to(self.next_stop().min(now_tick));
        }
    }

    /// Look at up to `looks` timers and drop the old ones. `deadline_of` says which deadline the key
    /// of a timer has now, or `None` if the key is gone or has another timer. A timer that comes out
    /// before that deadline stays.
    ///
    /// Each call goes on where the last one stopped, so every timer gets its turn. When `k` keys are
    /// rewritten all the time and there may be one and a half timers for each of them, one to two
    /// looks for each rewrite keep it at that.
    pub fn sweep(
        &mut self,
        looks: usize,
        mut deadline_of: impl FnMut(Timer) -> Option<UnixMillis>,
    ) {
        for _ in 0..looks {
            // Somebody will ask for those that were set aside soon.
            if self.len == self.aside.len() {
                return;
            }
            // Those that are on their way down come first, and what is kept of them has arrived.
            if let Some(entry) = self.next_falling() {
                if self.is_current(entry, &mut deadline_of) {
                    self.enqueue(entry);
                }
                continue;
            }
            // Timers may have left the slot since the last call.
            self.unseen = self.unseen.min(self.slots[self.hand].len());
            while self.unseen == 0 {
                self.hand = (self.hand + 1) % self.slots.len();
                self.unseen = self.slots[self.hand].len();
            }
            self.unseen -= 1;
            let Some(&entry) = self.slots[self.hand].front() else {
                return;
            };
            if self.is_current(entry, &mut deadline_of) {
                let queue = &mut self.slots[self.hand];
                let before = queue.bytes();
                queue.rotate();
                self.bytes = self.bytes - before + queue.bytes();
            } else {
                self.dequeue(self.hand);
            }
        }
    }

    /// Forget all timers. For an owner who knows that no key has a deadline any more.
    pub fn clear(&mut self) {
        if self.len == 0 {
            return;
        }
        for queue in &mut self.slots {
            // Mostly there are few timers, or a single one: of a lock that was released.
            if !queue.is_empty() {
                *queue = Queue::default();
            }
        }
        self.falling.clear();
        self.aside = Queue::default();
        self.filled = [0; LEVELS];
        self.late = false;
        self.len = 0;
        self.bytes = 0;
        self.unseen = 0;
    }

    /// All timers, in no particular order, and the time of each: it comes out at the end of this tick.
    /// For tests.
    #[doc(hidden)]
    pub fn iter(&self) -> impl Iterator<Item = (Timer, UnixMillis)> {
        let time = |tick| UnixMillis((self.origin + u64::from(tick)) * TICK_MS);
        let queues = self.slots.iter().chain(&self.falling);
        queues
            .chain([&self.aside])
            .flat_map(Queue::iter)
            .map(move |entry| (entry.timer(), time(entry.tick)))
    }

    fn is_current(
        &self,
        entry: Entry,
        deadline_of: &mut impl FnMut(Timer) -> Option<UnixMillis>,
    ) -> bool {
        entry.tick == AT_ONCE
            || deadline_of(entry.timer()).is_some_and(|at| self.tick_of(at) >= entry.tick)
    }

    #[inline]
    fn tick_of(&self, at: UnixMillis) -> u32 {
        let tick = (at.0 / TICK_MS).saturating_sub(self.origin);
        u32::try_from(tick).unwrap_or(FAR)
    }

    /// Whether the clock was set back so far that it is no use to wait for it.
    #[inline]
    fn is_far_ahead_of(&self, now_tick: u32) -> bool {
        now_tick.saturating_add(PATIENCE) < self.current
    }

    /// Set the clock of the wheel to `now`, however far that is from where it was. All timers have
    /// to find their slots again.
    #[cold]
    fn start_at(&mut self, now: UnixMillis) {
        let old_origin = self.origin;
        self.origin = (now.0 / TICK_MS).saturating_sub(START.into());
        self.current = self.tick_of(now);
        self.late = false;
        for at in 0..self.slots.len() {
            self.release(at);
        }
        for entry in self.falling.iter_mut().flat_map(Queue::iter_mut) {
            entry.tick = match entry.tick {
                // It may be near enough to count now, but only the owner knows the deadline.
                FAR | AT_ONCE => AT_ONCE,
                tick => {
                    let tick = (old_origin + u64::from(tick)).saturating_sub(self.origin);
                    u32::try_from(tick).unwrap_or(FAR)
                }
            };
            self.late |= entry.tick < self.current;
        }
    }

    /// The slot for a timer with the deadline `tick`.
    #[inline]
    fn slot_for(&self, tick: u32) -> usize {
        // A deadline that has passed already goes into the slot that is emptied next.
        let tick = tick.max(self.current);
        let bits = u32::BITS - (tick - self.current).leading_zeros();
        // The first level is for delays of up to SLOT_BITS bits, and so on.
        let level = (bits.saturating_sub(1) / SLOT_BITS).min(LEVELS as u32 - 1);
        level as usize * WHEEL_SIZE + (tick >> (SLOT_BITS * level)) as usize % WHEEL_SIZE
    }

    #[inline]
    fn enqueue(&mut self, entry: Entry) {
        self.late |= entry.tick < self.current;
        let at = self.slot_for(entry.tick);
        let queue = &mut self.slots[at];
        let before = queue.bytes();
        queue.push_back(entry);
        self.bytes = self.bytes - before + queue.bytes();
        self.len += 1;
        self.filled[at / WHEEL_SIZE] |= 1 << (at % WHEEL_SIZE);
    }

    /// Take the timer at the front of a slot out of the wheel.
    fn dequeue(&mut self, at: usize) -> Option<Entry> {
        let queue = &mut self.slots[at];
        let before = queue.bytes();
        let entry = queue.pop_front()?;
        self.bytes = self.bytes - before + queue.bytes();
        self.len -= 1;
        if queue.is_empty() {
            self.filled[at / WHEEL_SIZE] &= !(1 << (at % WHEEL_SIZE));
        }
        Some(entry)
    }

    /// Take the next timer that is on its way down out of the wheel.
    fn next_falling(&mut self) -> Option<Entry> {
        let queue = self.falling.last_mut()?;
        let before = queue.bytes();
        let entry = queue.pop_front()?;
        self.bytes = self.bytes - before + queue.bytes();
        self.len -= 1;
        if queue.is_empty() {
            self.falling.pop();
        }
        Some(entry)
    }

    /// Send the timers of a slot on their way down.
    fn release(&mut self, at: usize) {
        if !self.slots[at].is_empty() {
            self.falling.push(std::mem::take(&mut self.slots[at]));
            self.filled[at / WHEEL_SIZE] &= !(1 << (at % WHEEL_SIZE));
        }
    }

    /// The first tick after the current one at which a slot has its time that is not empty. `FAR`
    /// if there is none.
    fn next_stop(&self) -> u32 {
        let mut stop = FAR;
        for (level, &filled) in self.filled.iter().enumerate() {
            let bits = SLOT_BITS * level as u32;
            // The slots of this level whose time is yet to come are the next WHEEL_SIZE ones, and
            // this is the first of them.
            let first = (self.current >> bits) + 1;
            let empty = filled
                .rotate_right(first % WHEEL_SIZE as u32)
                .trailing_zeros();
            if empty < u64::BITS {
                stop = stop.min((first + empty) << bits);
            }
        }
        stop
    }

    /// The current tick is over, and nothing happens before `tick`.
    fn turn_to(&mut self, tick: u32) {
        self.current = tick;
        self.late = false;
        for level in 1..LEVELS {
            let bits = SLOT_BITS * level as u32;
            if tick.trailing_zeros() < bits {
                return;
            }
            self.release(level * WHEEL_SIZE + (tick >> bits) as usize % WHEEL_SIZE);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// A moment in our days, in milliseconds. It is not at the start of a tick.
    const TODAY: u64 = 1_797_000_000_050;
    const HOUR: u64 = 3_600_000;
    const DAY: u64 = 24 * HOUR;

    fn ms(t: u64) -> UnixMillis {
        UnixMillis(t)
    }

    fn timer(i: u64) -> Timer {
        Timer {
            hash: i,
            tag: !(i as u32),
        }
    }

    /// Everything that is due at `now`, handed out `max` at a time.
    fn all_due(w: &mut TimingWheel, now: u64, max: usize) -> Vec<u64> {
        let mut due = Vec::new();
        while w.is_behind(ms(now)) {
            let some = w.advance(ms(now), max);
            assert!(some.len() <= max);
            for t in some {
                assert_eq!(t, timer(t.hash));
                due.push(t.hash);
            }
        }
        assert!(w.advance(ms(now), max).is_empty(), "it is not behind");
        due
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

    /// Check what the wheel says about itself against a recount.
    fn check(w: &TimingWheel) {
        let queues = || w.slots.iter().chain(&w.falling).chain([&w.aside]);
        assert_eq!(w.len(), queues().map(|q| q.iter().count()).sum::<usize>());
        assert_eq!(w.bytes(), queues().map(Queue::bytes).sum::<usize>());
        for (at, queue) in w.slots.iter().enumerate() {
            let filled = w.filled[at / WHEEL_SIZE] >> (at % WHEEL_SIZE) & 1;
            assert_eq!(filled == 1, !queue.is_empty(), "slot {at}");
        }
    }

    #[test]
    fn a_timer_takes_sixteen_bytes() {
        assert_eq!(size_of::<Entry>(), 16);
        let mut w = TimingWheel::new(ms(TODAY));
        for i in 0..100_000 {
            w.register(ms(TODAY + HOUR), timer(i));
        }
        assert!(w.bytes() < 100_000 * 17, "{}", w.bytes());
    }

    #[test]
    fn a_timer_comes_out_when_the_tick_of_its_deadline_is_over() {
        for delay in [
            0,
            1,
            99,
            100,
            6_300,
            6_400,
            409_599,
            HOUR,
            18 * DAY,
            90 * DAY,
        ] {
            let mut w = TimingWheel::new(ms(TODAY));
            let deadline = TODAY + delay;
            w.register(ms(deadline), timer(1));
            let tick = deadline / TICK_MS * TICK_MS;
            assert_eq!(all_due(&mut w, tick + TICK_MS - 1, 9), [], "{delay}");
            assert_eq!(all_due(&mut w, tick + TICK_MS, 9), [1], "{delay}");
            assert!(w.is_empty());
        }
    }

    #[test]
    fn it_hands_out_what_is_due_and_nothing_else() {
        for seed in 0..5 {
            let mut number = numbers(seed);
            let mut w = TimingWheel::new(ms(TODAY));
            let mut now = TODAY;
            let mut model: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
            let mut deadlines = Vec::new();
            for i in 0..5_000 {
                // Up to three years ahead, but mostly not, and sometimes in the past.
                let reach = 10u64.pow(2 + number(10) as u32);
                let deadline = now - 1_000 + number(reach);
                w.register(ms(deadline), timer(i));
                deadlines.push(deadline);
                // One in the past comes out at the end of the tick that the wheel is at.
                let tick = (deadline / TICK_MS).max(w.origin + u64::from(w.current));
                model.entry(tick).or_default().push(i);
                if number(10) > 0 {
                    continue;
                }
                let reach = 10u64.pow(1 + number(8) as u32);
                now += number(reach);
                // Sometimes a step or two only, as when there is a lot to do.
                let is_all = number(3) > 0;
                if is_all {
                    let mut due = all_due(&mut w, now, 1 + number(30) as usize);
                    let left = model.split_off(&(now / TICK_MS));
                    let mut expected: Vec<u64> = model.into_values().flatten().collect();
                    model = left;
                    due.sort_unstable();
                    expected.sort_unstable();
                    assert_eq!(due, expected, "at {now}");
                } else {
                    for t in w.advance(ms(now), number(5) as usize) {
                        let due = model.range_mut(..now / TICK_MS);
                        let found = due.map(|(_, all)| all).find_map(|all| {
                            let at = all.iter().position(|&i| i == t.hash)?;
                            Some(all.swap_remove(at))
                        });
                        assert!(found.is_some(), "{} came out at {now}", t.hash);
                    }
                }
                check(&w);
                let time = ms((w.origin + u64::from(w.current)) * TICK_MS);
                let mut left = model.values().flatten();
                let is_late = left.any(|&i| deadlines[i as usize] < time.0);
                match w.done_before() {
                    Some(before) => assert_eq!((before, is_late), (time, false), "at {now}"),
                    None => assert!(is_late || !is_all, "at {now}"),
                }
            }
            let left = model.values().map(Vec::len).sum::<usize>();
            assert_eq!(w.len(), left);
            now += 4 * 365 * DAY;
            // The wheel starts anew, and knows at once that there is something whose time was up before.
            assert!(w.advance(ms(now), 0).is_empty());
            assert_eq!(w.done_before(), None);
            // That comes out at the end of the first tick.
            assert_eq!(all_due(&mut w, now, 100), []);
            assert_eq!(all_due(&mut w, now + TICK_MS, 100).len(), left);
            assert!(w.done_before() > Some(ms(now)));
            check(&w);
            assert_eq!((w.len(), w.bytes()), (0, 0));
        }
    }

    #[test]
    fn many_keys_with_the_same_ttl_do_not_hold_up_a_command() {
        const KEYS: u64 = 100_000;
        for ttl in [HOUR, 10 * DAY] {
            let mut w = TimingWheel::new(ms(TODAY));
            for i in 0..KEYS {
                w.register(ms(TODAY + ttl + i / 1_000), timer(i));
            }
            let step = ttl / 5_000;
            let mut now = TODAY;
            let mut calls = 0;
            let mut left = KEYS as usize;
            while now < TODAY + ttl - step {
                now += if w.is_behind(ms(now)) { 0 } else { step };
                let before = w.falling.iter().map(Queue::len).sum::<usize>();
                assert!(w.advance(ms(now), 20).is_empty(), "nothing is due yet");
                if before > 0 {
                    calls += 1;
                    let after = w.falling.iter().map(Queue::len).sum::<usize>();
                    assert!(before - after <= 20 * MOVES, "one call moves few of them");
                }
            }
            assert!(calls > 1_000, "{calls} calls");
            // They come out on time, and a few at a time too.
            now = TODAY + ttl + TICK_MS;
            while left > 0 {
                assert!(w.is_behind(ms(now + TICK_MS)));
                left -= w.advance(ms(now + TICK_MS), 20).len();
            }
            check(&w);
        }
    }

    #[test]
    fn a_timer_that_was_set_aside_waits_for_its_owner() {
        let mut w = TimingWheel::new(ms(TODAY));
        for i in 0..5 {
            w.register(ms(TODAY + 1_000), timer(i));
        }
        w.register(ms(TODAY + 2_000), timer(5));
        let now = ms(TODAY + 1_100);
        assert_eq!(w.advance(now, 2), [timer(0), timer(1)]);
        w.set_aside(timer(1));
        w.set_aside(timer(0));
        check(&w);
        // The others do not wait for them, but the wheel is not done.
        assert_eq!(w.advance(now, 5), [timer(2), timer(3), timer(4)]);
        assert_eq!((w.len(), w.iter().count(), w.done_before()), (3, 3, None));
        // There is something to do, whatever time it is.
        assert!(w.is_behind(now) && w.is_behind(ms(TODAY)));
        // A sweep does not look at them, also if there is no other one.
        for _ in 0..2 {
            w.sweep(10, |t| {
                assert_eq!(t, timer(5));
                None
            });
            assert_eq!(w.len(), 2);
        }
        // Whoever has not had enough waits until the others had their turn.
        assert_eq!(w.next_set_aside(), Some(timer(1)));
        w.set_aside(timer(1));
        assert_eq!(w.next_set_aside(), Some(timer(0)));
        check(&w);
        assert_eq!(w.next_set_aside(), Some(timer(1)));
        assert_eq!(w.next_set_aside(), None);
        check(&w);
        assert!(!w.is_behind(now));
        assert_eq!(w.done_before(), Some(ms(TODAY + 1_050)));
        w.set_aside(timer(4));
        w.clear();
        check(&w);
        assert_eq!((w.len(), w.bytes(), w.is_behind(now)), (0, 0, false));
        assert_eq!(w.next_set_aside(), None);
    }

    #[test]
    fn time_in_which_nothing_happens_takes_no_time() {
        let mut w = TimingWheel::new(ms(TODAY));
        w.register(ms(TODAY + 18 * DAY), timer(1));
        // One call is enough to go 17 days ahead, or two when the timer moves down on the way.
        assert!(w.advance(ms(TODAY + 17 * DAY), 1).is_empty());
        assert!(!w.is_behind(ms(TODAY + 17 * DAY)));
        assert_eq!(all_due(&mut w, TODAY + 19 * DAY, 1), [1]);
        assert!(w.advance(ms(TODAY + 1_000 * DAY), 1).is_empty());
        assert!(!w.is_behind(ms(TODAY + 1_000 * DAY)));
    }

    #[test]
    fn nothing_happens_without_a_budget() {
        let mut w = TimingWheel::new(ms(TODAY));
        w.register(ms(TODAY), timer(1));
        w.register(ms(TODAY + 10_000), timer(2));
        assert!(w.advance(ms(TODAY + HOUR), 0).is_empty());
        assert!(w.is_behind(ms(TODAY + HOUR)));
        assert_eq!(all_due(&mut w, TODAY + HOUR, 1), [1, 2]);
    }

    #[test]
    fn it_copes_with_a_clock_that_is_set() {
        // Deadlines in the next eleven days, and which of them come out when the clock is at `now`.
        let deadline = |i: u64| TODAY + i * i * i;
        let full = || {
            let mut w = TimingWheel::new(ms(TODAY));
            (0..1_000).for_each(|i| w.register(ms(deadline(i)), timer(i)));
            w
        };
        let all_due_in_order = |w: &mut TimingWheel, now: u64| {
            // The wheel may start anew, and then it takes a tick more.
            let mut due = all_due(w, now, 100);
            due.extend(all_due(w, now + TICK_MS, 100));
            due.sort_unstable();
            due
        };
        let past = |now: u64| -> Vec<u64> {
            let over = |i: &u64| deadline(*i) / TICK_MS <= now / TICK_MS;
            (0..1_000).filter(over).collect()
        };

        // Set back a little: the wheel waits until the clock is there again.
        let mut w = full();
        assert!(!w.is_behind(ms(TODAY - 50_000)));
        assert!(w.advance(ms(TODAY - 50_000), 100).is_empty());
        assert_eq!(w.current, START);

        // Set back a lot: every deadline is further away now, but a new one is not.
        for back in [2 * 60_000, HOUR, 400 * DAY, 9_000 * DAY] {
            let mut w = full();
            let now = TODAY - back;
            assert!(w.is_behind(ms(now)));
            assert_eq!(all_due(&mut w, now, 100), []);
            check(&w);
            w.register(ms(now + 1_000), timer(5_000));
            assert_eq!(all_due(&mut w, now + 1_200, 100), [5_000], "{back}");
            assert_eq!(w.len(), 1_000);
            // Then it is right again.
            let due = all_due_in_order(&mut w, TODAY + HOUR);
            if back < 7 * 365 * DAY {
                assert_eq!(due, past(TODAY + HOUR), "{back}");
            } else {
                // They were too far away to count, so their owner has to register them again.
                assert_eq!(due.len(), 1_000);
            }
            check(&w);
        }

        // Set forward, or not called for a long time.
        for forward in [HOUR, DAY, 20 * DAY, 3_000 * DAY, 9_000 * DAY] {
            let mut w = full();
            let now = TODAY + forward;
            assert_eq!(all_due_in_order(&mut w, now), past(now), "{forward}");
            w.register(ms(now + HOUR), timer(5_000));
            assert!(!all_due(&mut w, now + HOUR - 1_000, 100).contains(&5_000));
            assert!(all_due(&mut w, now + HOUR + 1_000, 100).contains(&5_000));
            check(&w);
        }
    }

    #[test]
    fn it_can_start_without_knowing_the_time() {
        let mut w = TimingWheel::new(ms(0));
        for i in 0..100 {
            w.register(ms(TODAY + i * HOUR), timer(i));
        }
        // All of them are too far away to count, so they come out as soon as the time is known.
        assert!(w.is_behind(ms(TODAY)));
        assert!(w.advance(ms(TODAY), 100).is_empty());
        // Meanwhile a sweep must not take them for old ones.
        w.sweep(1_000, |t| Some(ms(TODAY + t.hash * HOUR)));
        assert_eq!(w.len(), 100);
        assert_eq!(all_due(&mut w, TODAY + TICK_MS, 10).len(), 100);
        for i in 0..100 {
            w.register(ms(TODAY + i * HOUR), timer(i));
        }
        assert_eq!(all_due(&mut w, TODAY + 10 * HOUR, 10).len(), 10);
    }

    #[test]
    fn it_runs_for_as_long_as_you_like() {
        let mut w = TimingWheel::new(ms(TODAY));
        let mut now = TODAY;
        for i in 0..2_000 {
            w.register(ms(now + 15 * DAY), timer(i));
            now += 15 * DAY;
            assert_eq!(all_due(&mut w, now, 1), []);
            assert_eq!(
                all_due(&mut w, now + TICK_MS, 1),
                [i],
                "after {i} times 15 days"
            );
        }
    }

    #[test]
    fn a_sweep_looks_at_every_timer_and_drops_only_the_old_ones() {
        for falling in [false, true] {
            let mut w = TimingWheel::new(ms(TODAY));
            // Timers on several levels, and a few of them in the same slot.
            let deadline = |i: u64| ms(TODAY + 100 + i * i * 70);
            for i in 0..300 {
                w.register(deadline(i), timer(i));
            }
            if falling {
                (0..LEVELS * WHEEL_SIZE).for_each(|at| w.release(at));
            }
            let mut looked_at = std::collections::BTreeSet::new();
            for _ in 0..100 {
                w.sweep(3, |t| {
                    let i = t.hash;
                    assert!(looked_at.insert(i), "{i} had two turns in one round");
                    match i % 4 {
                        // The key is gone or has another timer, or this one would be too late for it.
                        0 => None,
                        1 => Some(ms(deadline(i).0 - TICK_MS)),
                        // It has the same deadline as before, or a later one.
                        2 => Some(deadline(i)),
                        _ => Some(ms(deadline(i).0 + TICK_MS)),
                    }
                });
                check(&w);
            }
            assert_eq!(looked_at.len(), 300, "one round is one look at each");
            let mut left = all_due(&mut w, deadline(300).0 + 200, 1_000);
            left.sort_unstable();
            assert!(left.into_iter().eq((0..300).filter(|i| i % 4 >= 2)));
        }
    }

    #[test]
    fn a_sweep_does_not_wait_for_timers_that_have_left() {
        let mut w = TimingWheel::new(ms(TODAY));
        for i in 0..1_000 {
            w.register(ms(TODAY + 100), timer(i));
        }
        w.register(ms(TODAY + HOUR), timer(1_000));
        // It begins with the slot that has a thousand of them, and they are due before it is through.
        w.sweep(1, |_| Some(ms(TODAY + 100)));
        assert_eq!(all_due(&mut w, TODAY + 300, 1_000).len(), 1_000);
        let mut looked_at = Vec::new();
        w.sweep(1, |t| {
            looked_at.push(t.hash);
            None
        });
        assert_eq!(looked_at, [1_000]);
        assert!(w.is_empty());
    }

    #[test]
    fn a_wheel_whose_keys_are_rewritten_all_the_time_stays_in_proportion() {
        const KEYS: usize = 2_000;
        let mut number = numbers(2);
        // The TTL starts anew with each write, or the key always ends at the same moment.
        for ttl in [true, false] {
            let mut now = TODAY;
            let mut w = TimingWheel::new(ms(now));
            let mut timers = vec![None; KEYS];
            let mut looks = 0;
            let mut longest = 0;
            // 100 rewrites per key, 20 a millisecond, and none of the deadlines is reached.
            for write in 0..KEYS as u64 * 100 {
                now += u64::from(write % 20 == 0);
                assert!(w.advance(ms(now), 20).is_empty(), "nothing is due");
                let key = number(KEYS as u64);
                let deadline = ms(if ttl { now + HOUR } else { TODAY + 5 * HOUR });
                // The tag is the number of the write, so only the last timer of a key is current.
                let timer = Timer {
                    hash: key,
                    tag: write as u32,
                };
                w.register(deadline, timer);
                timers[key as usize] = Some((timer, deadline));
                if w.len() > KEYS * 3 / 2 {
                    w.sweep(4, |t| {
                        looks += 1;
                        let (current, deadline) = timers[t.hash as usize]?;
                        (current == t).then_some(deadline)
                    });
                }
                longest = longest.max(w.len());
            }
            assert!(longest <= KEYS * 8 / 5, "{longest} timers, {KEYS} keys");
            let per_rewrite = f64::from(looks) / (KEYS * 100) as f64;
            assert!(per_rewrite < 2.2, "{per_rewrite} looks for each rewrite");
        }
    }

    #[test]
    fn sweeps_and_steps_in_any_order_keep_the_books() {
        let mut number = numbers(1);
        let mut now = TODAY;
        let mut w = TimingWheel::new(ms(now));
        for i in 0..4_000 {
            let reach = 10u64.pow(2 + number(9) as u32);
            match number(100) {
                0..=59 => w.register(ms(now - 1_000 + number(reach)), timer(i)),
                60..=79 => {
                    now += number(reach);
                    for _ in 0..number(30) {
                        w.next_set_aside();
                    }
                    for t in w.advance(ms(now), number(200) as usize) {
                        if number(4) == 0 {
                            w.set_aside(t);
                        }
                    }
                }
                80..=97 => w.sweep(number(50) as usize, |t| {
                    (t.hash % 2 == 0).then_some(ms(now))
                }),
                98 => now -= number(reach),
                _ if number(20) == 0 => w.clear(),
                _ => {}
            }
            check(&w);
        }
        assert_eq!(w.iter().count(), w.len());
        w.clear();
        check(&w);
        assert_eq!((w.len(), w.bytes()), (0, 0));
    }
}

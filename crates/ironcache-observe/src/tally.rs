// SPDX-License-Identifier: MIT OR Apache-2.0
//! Numbers that only one thread makes larger.
//!
//! Each shard counts for itself what its commands do, and everybody else only reads that, for `INFO` and `/metrics`. So it
//! does not need a `fetch_add`. On x86, that is a locked instruction, even if nobody else wants the number: it takes about
//! twenty cycles, and what comes after it has to wait. A command counts in seven or eight places. To load a number and to
//! store the sum are two plain instructions.
//!
//! What another thread stores in between would get lost, though. `CONFIG RESETSTAT` may run on any shard, and it is for all
//! of them. So it leaves the number alone and only notes where to count from ([`Tally::reset`]).

use core::sync::atomic::{AtomicU64, Ordering};

/// Make `number` larger. Only the one thread that changes it may do that.
#[inline]
pub(crate) fn bump(number: &AtomicU64, by: u64) {
    let sum = number.load(Ordering::Relaxed).wrapping_add(by);
    number.store(sum, Ordering::Relaxed);
}

/// A number that one thread makes larger, and that everybody can read and set to 0.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    /// All there has ever been.
    all: AtomicU64,
    /// How much of it was there at the last reset.
    old: AtomicU64,
}

impl Tally {
    /// Only the thread whose number this is may do that.
    #[inline]
    pub(crate) fn add(&self, more: u64) {
        bump(&self.all, more);
    }

    /// How much there is since the last reset.
    pub(crate) fn get(&self) -> u64 {
        let all = self.all.load(Ordering::Relaxed);
        // If a reset comes in between, it is newer than `all`. Then there is nothing yet.
        all.saturating_sub(self.old.load(Ordering::Relaxed))
    }

    pub(crate) fn reset(&self) {
        self.old
            .store(self.all.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_counts_from_the_last_reset_on() {
        let tally = Tally::default();
        tally.add(5);
        tally.add(2);
        assert_eq!(tally.get(), 7);
        tally.reset();
        assert_eq!(tally.get(), 0);
        tally.add(3);
        assert_eq!(tally.get(), 3);
        tally.reset();
        tally.reset();
        assert_eq!(tally.get(), 0);
    }

    /// The thread whose number it is goes on adding while another one resets it.
    #[test]
    fn a_reset_by_another_thread_never_gets_lost() {
        const MANY: u64 = 1 << 40;
        for _ in 0..500 {
            let tally = Tally::default();
            tally.add(MANY);
            std::thread::scope(|threads| {
                threads.spawn(|| (0..10_000).for_each(|_| tally.add(1)));
                while tally.get() == MANY {
                    std::hint::spin_loop();
                }
                tally.reset();
            });
            assert!(tally.get() < MANY, "{tally:?}");
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! When a connection has to let the others on its shard go on ([`Turn`]).

use ironcache_env::Monotonic;
use std::future::poll_fn;
use std::pin::pin;
use std::time::Duration;

/// After this long a connection gives way before it runs another command. Its client may have sent a million
/// of them at once, and nobody else on the shard gets anything until then.
const TURN: Duration = Duration::from_millis(1);

#[cfg(test)]
thread_local! {
    /// No turn ends on this thread. That is for tests that have to know what a connection does in one go, however slow the
    /// machine is.
    pub(crate) static ENDLESS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// For how long a connection has kept its shard to itself.
#[derive(Default)]
pub(crate) struct Turn {
    /// When the first command of this turn began.
    began: Option<Monotonic>,
    is_over: bool,
}

impl Turn {
    /// A command begins, or has just run.
    pub(crate) fn goes_on(&mut self, now: Monotonic) {
        let began = *self.began.get_or_insert(now);
        self.is_over = now.saturating_duration_since(began) >= TURN;
    }

    pub(crate) fn is_over(&self) -> bool {
        #[cfg(test)]
        if ENDLESS.get() {
            return false;
        }
        self.is_over
    }

    /// Wait for `future`. The others go on in the meantime, unless there is nothing to wait for.
    pub(crate) async fn wait<T>(&mut self, future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        poll_fn(|cx| {
            let polled = future.as_mut().poll(cx);
            if polled.is_pending() {
                *self = Turn::default();
            }
            polled
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;
    use std::task::{Context, Poll, Waker};

    #[test]
    fn a_turn_ends_after_a_while_and_begins_anew_with_a_wait() {
        let at = |micros| Monotonic::from_since_origin(Duration::from_micros(micros));
        let mut turn = Turn::default();
        for (now, is_over) in [(5000, false), (5999, false), (6000, true), (6500, true)] {
            turn.goes_on(at(now));
            assert_eq!(turn.is_over(), is_over, "{now}");
        }
        let context = &mut Context::from_waker(Waker::noop());

        // Nobody else gets to do anything when there is nothing to wait for.
        assert_eq!(pin!(turn.wait(ready(7))).poll(context), Poll::Ready(7));
        assert!(turn.is_over());

        let mut is_first = true;
        let moment = poll_fn(|_| {
            if std::mem::take(&mut is_first) {
                Poll::Pending
            } else {
                Poll::Ready(7)
            }
        });
        {
            let mut waits = pin!(turn.wait(moment));
            assert_eq!(waits.as_mut().poll(context), Poll::Pending);
            assert_eq!(waits.as_mut().poll(context), Poll::Ready(7));
        }
        assert!(!turn.is_over());
        for (now, is_over) in [(9000, false), (10_000, true)] {
            turn.goes_on(at(now));
            assert_eq!(turn.is_over(), is_over, "{now}");
        }
    }
}

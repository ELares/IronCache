// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a shard shares its time between its clients and the copies that it works on.
//!
//! A replica, a node that gets some slots, and the new process of a live upgrade want to know what has changed in a shard,
//! while its clients go on. So the shard looks up some of it, and then the clients have their turn. It is the same on the
//! shard that gets all this, and has clients, too.
//!
//! With a few clients, the next step comes soon. But if a hundred of them have something to do all the time, their turn
//! takes long, and they can change more in it than there is in one step. Then the copy would only get older. So the longer
//! their turn was, the longer the next step may be ([`Share`]).

use std::cell::Cell;
use std::future::poll_fn;
use std::pin::pin;
use std::time::Duration;

use ironcache_env::{Clock, Monotonic, SystemEnv};
use tokio::task::yield_now;

/// However long the clients had their turn, no step goes on when it has so many bytes, or after such a time. It may be that
/// only one of them has done something that takes long.
const MOST: usize = 4 * 1024 * 1024;
const LONGEST: Duration = Duration::from_millis(20);

thread_local! {
    /// How many steps this shard has made for all its copies.
    static STEPS: Cell<u32> = const { Cell::new(0) };
}

/// What one copy gets of the time of a shard. All of them together get between a quarter and a third of it, or one step after
/// each turn of the clients if that is more.
pub(crate) struct Share<C = SystemEnv> {
    clock: C,
    /// When the last turn of the clients was over.
    since: Cell<Monotonic>,
    /// So long the step after it may be.
    time: Cell<Duration>,
    /// What this copy has done on the side since then.
    on_the_side: Cell<Duration>,
}

impl Share {
    pub(crate) fn new() -> Self {
        Self::with(SystemEnv::new())
    }
}

impl<C: Clock> Share<C> {
    fn with(clock: C) -> Self {
        Share {
            since: Cell::new(clock.now()),
            time: Cell::default(),
            on_the_side: Cell::default(),
            clock,
        }
    }

    /// Whether a step that has `bytes` already goes on, because the turn of the clients before it was so long.
    pub(crate) fn goes_on(&self, bytes: usize) -> bool {
        let took = self.clock.now().saturating_duration_since(self.since.get());
        bytes < MOST && took < self.time.get()
    }

    /// The step is over, and the clients of this shard have their turn.
    pub(crate) async fn rest(&self) {
        let (steps, before) = (STEPS.get(), self.clock.now());
        yield_now().await;
        let now = self.clock.now();
        // Each of the others has made one meanwhile.
        let others = STEPS.get().wrapping_sub(steps);
        STEPS.set(STEPS.get().wrapping_add(1));
        let on_the_side = self.on_the_side.take();
        let turn = now
            .saturating_duration_since(before)
            .saturating_sub(on_the_side);
        let time = turn / others.saturating_add(1).saturating_mul(3);
        self.time.set(time.min(LONGEST).saturating_sub(on_the_side));
        self.since.set(now);
    }

    /// Do `work`, which is a part of the same copy and goes on while the clients have their turn. The time that it takes is
    /// not theirs, so the next step is shorter.
    pub(crate) async fn on_the_side<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|cx| {
            let before = self.clock.now();
            let polled = work.as_mut().poll(cx);
            let took = self.clock.now().saturating_duration_since(before);
            self.on_the_side.set(self.on_the_side.get() + took);
            polled
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::rc::Rc;
    use tokio::task::{LocalSet, spawn_local};

    /// A clock that only goes on when somebody has worked.
    #[derive(Clone, Default)]
    struct Work(Rc<Cell<Duration>>);

    impl Work {
        fn takes(&self, millis: u64) {
            self.0.set(self.0.get() + Duration::from_millis(millis));
        }

        /// The clients have their turn, and need so long for it.
        async fn turn(&self, millis: u64, share: &Share<Work>) {
            let work = self.clone();
            let clients = spawn_local(async move { work.takes(millis) });
            share.rest().await;
            clients.await.unwrap();
        }
    }

    impl Clock for Work {
        fn now(&self) -> Monotonic {
            Monotonic::from_since_origin(self.0.get())
        }

        fn now_unix_millis(&self) -> u64 {
            0
        }
    }

    #[test]
    fn the_longer_the_clients_had_their_turn_the_longer_is_the_next_step() {
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        LocalSet::new().block_on(&runtime.unwrap(), async {
            let work = Work::default();
            let share = Share::with(work.clone());
            assert!(!share.goes_on(0));
            work.turn(0, &share).await;
            assert!(!share.goes_on(0), "nobody else had anything to do");

            work.turn(30, &share).await;
            assert!(!share.goes_on(MOST));
            work.takes(9);
            assert!(share.goes_on(MOST - 1));
            work.takes(1);
            assert!(!share.goes_on(0));
            work.turn(3, &share).await;
            work.takes(1);
            assert!(!share.goes_on(0), "only the last turn counts");
            work.turn(3_000, &share).await;
            work.takes(19);
            assert!(share.goes_on(0));
            work.takes(1);
            assert!(!share.goes_on(0));

            // Something else is done for this copy meanwhile.
            let on_the_side = async {
                work.takes(4);
                yield_now().await;
                work.takes(3);
            };
            tokio::join!(work.turn(60, &share), share.on_the_side(on_the_side));
            work.takes(12);
            assert!(share.goes_on(0));
            work.takes(1);
            assert!(!share.goes_on(0), "20 - 4 - 3 are over");

            // Two more copies.
            let others = [work.clone(), work.clone()].map(Share::with);
            let others = others.map(|other| {
                spawn_local(async move {
                    loop {
                        other.rest().await;
                    }
                })
            });
            for _ in 0..3 {
                work.turn(90, &share).await;
            }
            work.takes(9);
            assert!(share.goes_on(0));
            work.takes(1);
            assert!(!share.goes_on(0));
            for other in others {
                other.abort();
            }
            work.turn(45, &share).await;
            work.takes(14);
            assert!(share.goes_on(0));
        });
    }
}

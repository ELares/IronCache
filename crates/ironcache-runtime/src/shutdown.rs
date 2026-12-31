// SPDX-License-Identifier: MIT OR Apache-2.0
//! How all parts of a server hear that it is to stop (SHUTDOWN.md).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "tokio")]
use std::sync::{Mutex, MutexGuard, PoisonError};
#[cfg(feature = "tokio")]
use tokio::sync::oneshot;

/// Whether the server is to stop. All its parts have a clone of this, and can look at it at any time. A part that
/// sleeps until then waits for [`Self::begins`].
#[derive(Debug, Clone, Default)]
pub struct Shutdown(Arc<State>);

#[derive(Debug, Default)]
struct State {
    has_begun: AtomicBool,
    /// For each call of [`Shutdown::begins`], as long as the server is not to stop.
    #[cfg(feature = "tokio")]
    waiting: Mutex<Vec<oneshot::Sender<()>>>,
}

impl Shutdown {
    /// The server is to stop. There is no way back.
    pub fn begin(&self) {
        self.0.has_begun.store(true, Ordering::SeqCst);
        #[cfg(feature = "tokio")]
        for one in self.waiting().drain(..) {
            // An error means that this one does not wait any more.
            let _ = one.send(());
        }
    }

    /// Whether the server is to stop.
    #[must_use]
    pub fn has_begun(&self) -> bool {
        self.0.has_begun.load(Ordering::Relaxed)
    }

    /// Returns when the server is to stop, or at once if it is already.
    ///
    /// Each part of the server calls this once, and keeps what it gets, because all these calls are remembered. It may
    /// look at that as often as it wants to: that costs next to nothing, and no shard shares anything with another by it.
    #[cfg(feature = "tokio")]
    pub fn begins(&self) -> impl Future<Output = ()> + Send + use<> {
        let (sender, receiver) = oneshot::channel();
        let mut waiting = self.waiting();
        // `begin` sets the flag before it takes the lock. So it has set it by now, or it still finds this one.
        if self.has_begun() {
            let _ = sender.send(());
        } else {
            waiting.push(sender);
        }
        drop(waiting);
        // An error means that nobody else is left, and that is the end, too.
        async move { receiver.await.unwrap_or(()) }
    }

    #[cfg(feature = "tokio")]
    fn waiting(&self) -> MutexGuard<'_, Vec<oneshot::Sender<()>>> {
        self.0
            .waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(all(test, feature = "tokio"))]
mod tests {
    use super::*;
    use core::time::Duration;
    use std::sync::atomic::AtomicUsize;
    use std::thread;

    /// Whether it returns within this time.
    fn is_told(begins: impl Future<Output = ()>, limit: Duration) -> bool {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async { tokio::time::timeout(limit, begins).await.is_ok() })
    }

    #[test]
    fn everybody_is_told_once_it_begins() {
        let shutdown = Shutdown::default();
        assert!(!shutdown.has_begun());
        assert!(!is_told(shutdown.begins(), Duration::from_millis(50)));
        let waiting = [(); 3].map(|()| {
            let begins = shutdown.begins();
            thread::spawn(move || is_told(begins, Duration::from_secs(20)))
        });
        shutdown.clone().begin();
        assert!(shutdown.has_begun());
        for one in waiting {
            assert!(one.join().unwrap());
        }
        // Who asks later hears it at once, also after somebody has said it twice.
        shutdown.begin();
        assert!(is_told(shutdown.begins(), Duration::from_secs(20)));
    }

    /// Two threads in step: whenever one of them asks, the other one says it.
    #[test]
    fn who_asks_at_that_very_moment_is_told_too() {
        static ASKS: AtomicUsize = AtomicUsize::new(0);
        static HAS_SAID: AtomicUsize = AtomicUsize::new(0);
        let until = |counter: &AtomicUsize, round: usize| {
            while counter.load(Ordering::SeqCst) < round {
                thread::yield_now();
            }
        };
        let servers = vec![(); 20_000].into_iter().map(|()| Shutdown::default());
        let servers: Vec<Shutdown> = servers.collect();
        let theirs = servers.clone();
        let asks = thread::spawn(move || {
            let rounds = theirs.iter().enumerate();
            let asked = rounds.map(|(round, shutdown)| {
                until(&HAS_SAID, round);
                ASKS.store(round + 1, Ordering::SeqCst);
                shutdown.begins()
            });
            asked.collect::<Vec<_>>()
        });
        for (round, shutdown) in servers.iter().enumerate() {
            until(&ASKS, round + 1);
            shutdown.begin();
            HAS_SAID.store(round + 1, Ordering::SeqCst);
        }
        let asked = asks.join().unwrap();
        let all = async {
            for begins in asked {
                begins.await;
            }
        };
        assert!(is_told(all, Duration::from_secs(20)));
    }
}

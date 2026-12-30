// SPDX-License-Identifier: MIT OR Apache-2.0
//! The signals that the server reacts to: SIGINT and SIGTERM stop it (#139), SIGUSR1 starts a live upgrade
//! (#638), and SIGHUP has it read the TLS certificate again (#563).
//!
//! Signal handling lives in the binary only (CLI_BINARY.md), so the determinism boundary holds.

use std::future::Future;
use std::sync::Arc;

use tokio::runtime::{Builder, Runtime};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;

use crate::persist::PersistState;

/// What a signal asks the server to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalOutcome {
    /// SIGINT or SIGTERM: stop. A SIGINT after that ends the process at once.
    Shutdown,
    /// SIGUSR1: start a process that takes over ([`crate::live_upgrade`]). If that does not work the server just
    /// goes on.
    LiveUpgrade,
    /// SIGHUP: [`super::reload_on_sighup`]. The server goes on, whether it uses TLS or not.
    Reload,
}

/// Which of the signals comes first. It takes any futures, so a test needs no real signals.
pub(crate) async fn resolve_signal<I, T, U, H>(
    sigint: I,
    sigterm: T,
    sigusr1: U,
    sighup: H,
) -> SignalOutcome
where
    I: Future,
    T: Future,
    U: Future,
    H: Future,
{
    tokio::select! {
        _ = sigint => SignalOutcome::Shutdown,
        _ = sigterm => SignalOutcome::Shutdown,
        _ = sigusr1 => SignalOutcome::LiveUpgrade,
        _ = sighup => SignalOutcome::Reload,
    }
}

/// Wait for a signal that the server can do without. If it could not be caught, this never ends.
async fn recv_if_caught(signal: &mut Option<Signal>) {
    match signal {
        Some(signal) => {
            signal.recv().await;
        }
        None => std::future::pending().await,
    }
}

/// The signals that [`wait_for_signal`] waits for. To be created once: a signal that arrives while nobody
/// waits is then still there for the next call.
#[derive(Debug)]
pub struct Signals {
    rt: Runtime,
    interrupt: Signal,
    terminate: Signal,
    /// The trigger of a live upgrade. Without it the server can still be stopped.
    user1: Option<Signal>,
    /// The trigger to read the TLS certificate again (#563). It is caught without TLS as well: a signal
    /// that nobody catches would end the server, and this one does not only come from somebody who wants
    /// a reload. `systemctl reload` sends it, and so does a terminal when it is closed.
    hangup: Option<Signal>,
    /// Somebody wanted to stop the server during [`Self::run_unless_stopped`], and that has not happened yet.
    stop_pending: bool,
}

impl Signals {
    /// Catch the signals from now on. `None`: that is not possible.
    #[must_use]
    pub fn new() -> Option<Self> {
        let rt = Builder::new_current_thread().enable_all().build().ok()?;
        let context = rt.enter();
        let interrupt = signal(SignalKind::interrupt()).ok()?;
        let terminate = signal(SignalKind::terminate()).ok()?;
        let user1 = signal(SignalKind::user_defined1()).ok();
        let hangup = signal(SignalKind::hangup()).ok();
        drop(context);
        Some(Signals {
            rt,
            interrupt,
            terminate,
            user1,
            hangup,
            stop_pending: false,
        })
    }

    fn wait(&mut self) -> SignalOutcome {
        if self.stop_pending {
            return SignalOutcome::Shutdown;
        }
        self.rt.block_on(resolve_signal(
            self.interrupt.recv(),
            self.terminate.recv(),
            recv_if_caught(&mut self.user1),
            recv_if_caught(&mut self.hangup),
        ))
    }

    /// Do `work`, which hears by the receiver that it gets if somebody wants to stop the server meanwhile. Then it
    /// should come to an end soon. The stop is not forgotten: it is what [`wait_for_signal`] returns next.
    pub fn run_unless_stopped<F: Future>(
        &mut self,
        work: impl FnOnce(watch::Receiver<bool>) -> F,
    ) -> F::Output {
        let Self {
            rt,
            interrupt,
            terminate,
            user1,
            hangup: _,
            stop_pending,
        } = self;
        let (stop, stopped) = watch::channel(*stop_pending);
        rt.block_on(async {
            let mut work = std::pin::pin!(work(stopped));
            loop {
                tokio::select! {
                    biased;
                    done = &mut work => return done,
                    _ = interrupt.recv() => {}
                    _ = terminate.recv() => {}
                    () = recv_if_caught(user1) => {
                        tracing::warn!("ironcache: SIGUSR1 ignored, a live upgrade is going on already");
                        continue;
                    }
                }
                *stop_pending = true;
                stop.send_replace(true);
            }
        })
    }
}

/// Block the main thread until a signal arrives that the server has to do something about. If that is a stop, a SIGINT
/// ends the process at once from then on (SHUTDOWN.md), with a non-zero code if the save of `persist` is not done. The
/// signal handler itself does not end anything, as in Redis [redis-sigterm-sigint-graceful-shutdown].
///
/// Without `signals` this is a stop.
#[must_use]
pub fn wait_for_signal(
    signals: Option<&mut Signals>,
    persist: Option<&Arc<PersistState>>,
) -> SignalOutcome {
    let outcome = signals.map_or(SignalOutcome::Shutdown, Signals::wait);
    if outcome == SignalOutcome::Shutdown {
        // Without this thread the server still stops, only not faster.
        let persist = persist.cloned();
        let _ = std::thread::Builder::new()
            .name("ironcache-force-stop".to_string())
            .spawn(move || exit_on_an_interrupt(persist.as_deref()));
    }
    outcome
}

/// The server is stopping. Wait for a SIGINT, and then end the process at once: whoever presses Ctrl-C now insists.
/// Another SIGTERM changes nothing. It comes from somebody who does not know that there has been one already, or from a
/// wrapper that passes it on, and must not cost the data.
///
/// This has a thread and a runtime of its own, since the main thread waits for the shards meanwhile.
fn exit_on_an_interrupt(persist: Option<&PersistState>) {
    let Ok(rt) = Builder::new_current_thread().enable_all().build() else {
        return;
    };
    rt.block_on(async {
        let (Ok(mut interrupt), Ok(mut terminate)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) else {
            return;
        };
        loop {
            tokio::select! {
                _ = interrupt.recv() => break,
                _ = terminate.recv() => {}
            }
            tracing::info!(
                "ironcache: SIGTERM while the server is stopping already; only SIGINT ends it at once"
            );
        }
        let unsaved = persist.is_some_and(|persist| !persist.final_save.is_saved());
        tracing::warn!(
            unsaved,
            "ironcache: SIGINT while the server is stopping -> forcing immediate exit"
        );
        std::process::exit(i32::from(unsaved));
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_stop_during_other_work_is_not_forgotten() {
        let mut signals = Signals::new().unwrap();
        let calm = signals.run_unless_stopped(|stopped| async move { *stopped.borrow() });
        assert!(!calm, "nobody has said anything");

        // The runtime of the signals can also do what else the work needs.
        let done = signals.run_unless_stopped(|_| async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            7
        });
        assert_eq!(done, 7);

        signals.stop_pending = true;
        let told = signals.run_unless_stopped(|mut stopped| async move {
            stopped.wait_for(|stopped| *stopped).await.is_ok()
        });
        assert!(told, "the next work hears of it, too");
        assert_eq!(signals.wait(), SignalOutcome::Shutdown);
    }
}

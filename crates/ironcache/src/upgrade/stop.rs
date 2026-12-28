// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a signal does to `ironcache upgrade`: Ctrl-C, `kill`, or a terminal or an SSH session that is gone.
//!
//! - Before the server is held up, it ends the command, as it ends any program.
//! - Then the server has to get its writes and its save policy back first, and the upgrade is called off.
//! - Once the programs are swapped, the command goes on until one of them runs as it should, the new one or the old one,
//!   also if nobody is there any more to see it. A second Ctrl-C ends it all the same, and leaves everything as it is.

use std::io;
use std::sync::Arc;
use std::task::Poll;

use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;

/// The exit code of a command that was ended by Ctrl-C.
const INTERRUPTED: i32 = 130;

/// Whether somebody wants the upgrade to stop, and whether it still can.
#[derive(Debug, Clone, Default)]
pub struct Stop {
    state: Arc<watch::Sender<State>>,
    hears_signals: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct State {
    /// Somebody wants it to stop.
    is_asked: bool,
    /// The programs are swapped.
    is_late: bool,
}

impl Stop {
    /// For the command. (With the default one nobody can stop it.)
    #[must_use]
    pub fn on_signals() -> Self {
        Self {
            hears_signals: true,
            ..Self::default()
        }
    }

    /// The server is about to be held up. From now on, a signal no longer ends the command by itself.
    pub(super) fn begin(&self) {
        if !self.hears_signals {
            return;
        }
        if let Err(e) = self.hear_signals() {
            tracing::warn!(
                error = %e,
                "upgrade: a signal will end this command at once, and the server will hold up its \
                 writes until the pause is over"
            );
        }
    }

    fn hear_signals(&self) -> io::Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?;
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        let signals = {
            let _context = runtime.enter();
            let all = [
                ("SIGINT", SignalKind::interrupt()),
                ("SIGTERM", SignalKind::terminate()),
                ("SIGHUP", SignalKind::hangup()),
            ];
            let heard = all.into_iter().filter(|(_, kind)| !ignores(&status, *kind));
            let heard = heard.map(|(name, kind)| Ok((name, signal(kind)?)));
            heard.collect::<io::Result<Vec<_>>>()?
        };
        let stop = self.clone();
        let hear = move || runtime.block_on(stop.hear(signals));
        std::thread::Builder::new()
            .name("signals".to_owned())
            .spawn(hear)?;
        Ok(())
    }

    async fn hear(self, mut signals: Vec<(&'static str, Signal)>) {
        loop {
            let next = std::future::poll_fn(|cx| {
                let mut signals = signals.iter_mut();
                let come = signals.find_map(|(name, signal)| {
                    let has_come = signal.poll_recv(cx).is_ready();
                    has_come.then_some(*name)
                });
                come.map_or(Poll::Pending, Poll::Ready)
            });
            if self.ask(next.await) {
                std::process::exit(INTERRUPTED);
            }
        }
    }

    /// This signal has come. Returns whether the command has to end at once.
    pub(super) fn ask(&self, signal: &str) -> bool {
        let mut before = State::default();
        self.state.send_modify(|state| {
            before = *state;
            state.is_asked = true;
        });
        match (before.is_late, before.is_asked) {
            (false, false) => tracing::warn!(
                signal,
                "upgrade: called off by a signal; the server gets back what was taken from it"
            ),
            // It is on its way.
            (false, true) => (),
            (true, false) => tracing::warn!(
                signal,
                "upgrade: a signal to stop, but the programs are swapped already; this command goes \
                 on until one of them runs as it should (a second Ctrl-C ends it at once)"
            ),
            // One that has lost its terminal can get two of these.
            (true, true) if signal == "SIGHUP" => (),
            (true, true) => {
                tracing::error!(
                    signal,
                    "upgrade: ended by a second signal; nobody looks any more whether the server is \
                     well"
                );
                return true;
            }
        }
        false
    }

    /// Wait until somebody wants the upgrade to stop.
    pub(super) async fn asked(&self) {
        // This is an error only when the sender is gone, and that is here.
        let _ = self.state.subscribe().wait_for(|it| it.is_asked).await;
    }

    /// The programs are about to be swapped. Returns whether nobody wants the upgrade to stop. After that it is too late.
    pub(super) fn may_swap(&self) -> bool {
        self.state.send_if_modified(|state| {
            state.is_late = !state.is_asked;
            state.is_late
        })
    }
}

/// Whether this process does not listen to such a signal, by its `/proc/self/status`: whoever has started it wants it to
/// go on (`nohup`).
fn ignores(status: &str, kind: SignalKind) -> bool {
    let mask = status.lines().find_map(|line| line.strip_prefix("SigIgn:"));
    let mask = mask.and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok());
    mask.is_some_and(|mask| mask >> (kind.as_raw_value() - 1) & 1 == 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signal_stops_the_upgrade_as_long_as_that_is_possible() {
        let stop = Stop::default();
        assert!(!stop.ask("SIGINT"));
        // Ctrl-C twice in a row: the server has to get its writes back all the same.
        assert!(!stop.ask("SIGINT"));
        assert!(!stop.may_swap());

        let stop = Stop::default();
        assert!(stop.may_swap());
        assert!(!stop.ask("SIGHUP"));
        assert!(!stop.ask("SIGHUP"));
        assert!(stop.ask("SIGINT"));
    }

    #[test]
    fn what_the_parent_process_ignores_is_ignored() {
        // What `nohup` leads to. The other one has been stopped by `trap '' INT TERM`.
        for (mask, hangup, others) in [
            ("0000000000000001", true, false),
            ("0000000000004002", false, true),
            ("0000000000001000", false, false),
        ] {
            let status = format!("Name:\tironcache\nSigBlk:\tffff\nSigIgn:\t{mask}\nSigCgt:\tff\n");
            assert_eq!(ignores(&status, SignalKind::hangup()), hangup, "{mask}");
            assert_eq!(ignores(&status, SignalKind::interrupt()), others, "{mask}");
            assert_eq!(ignores(&status, SignalKind::terminate()), others, "{mask}");
        }
        // Not on Linux.
        assert!(!ignores("", SignalKind::hangup()));
    }
}

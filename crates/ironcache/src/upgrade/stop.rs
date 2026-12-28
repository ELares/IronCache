// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a signal does to `ironcache upgrade`: Ctrl-C, `kill`, or a terminal or an SSH session that is gone.
//!
//! - Before the server is held up, it ends the command, as it ends any program. Only the new program is removed again.
//! - Then the server has to get its writes and its save policy back first, and the upgrade is called off.
//! - Once the programs are swapped, the command goes on until one of them runs as it should, the new one or the old one,
//!   also if nobody is there any more to see it. A second Ctrl-C ends it all the same, and leaves everything as it is.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::task::Poll;

use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;

/// Those that end a program, and that can be heard.
const SIGNALS: [(&str, SignalKind); 3] = [
    ("SIGINT", SignalKind::interrupt()),
    ("SIGTERM", SignalKind::terminate()),
    ("SIGHUP", SignalKind::hangup()),
];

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
    so_far: SoFar,
}

/// How far the upgrade has come.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum SoFar {
    /// Nobody has noticed anything.
    #[default]
    Nothing,
    /// The server is held up.
    HeldUp,
    /// The programs are swapped.
    Swapped,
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

    /// Listen to signals from now on. If one ends the command at once, these files are removed.
    pub(super) fn begin(&self, files: [PathBuf; 2]) {
        if !self.hears_signals {
            return;
        }
        if let Err(e) = self.hear_signals(files) {
            tracing::warn!(
                error = %e,
                "upgrade: a signal will end this command at once, and the server will hold up its \
                 writes until the pause is over"
            );
        }
    }

    fn hear_signals(&self, files: [PathBuf; 2]) -> io::Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?;
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        let signals = {
            let _context = runtime.enter();
            let heard = SIGNALS.into_iter();
            let heard = heard.filter(|(_, kind)| !ignores(&status, *kind));
            let heard = heard.map(|(name, kind)| Ok((name, kind, signal(kind)?)));
            heard.collect::<io::Result<Vec<_>>>()?
        };
        let stop = self.clone();
        let hear = move || runtime.block_on(stop.hear(signals, files));
        std::thread::Builder::new()
            .name("signals".to_owned())
            .spawn(hear)?;
        Ok(())
    }

    async fn hear(self, mut signals: Vec<(&'static str, SignalKind, Signal)>, files: [PathBuf; 2]) {
        loop {
            let next = std::future::poll_fn(|cx| {
                let mut signals = signals.iter_mut();
                let come = signals.find_map(|(name, kind, signal)| {
                    let has_come = signal.poll_recv(cx).is_ready();
                    has_come.then_some((*name, *kind))
                });
                come.map_or(Poll::Pending, Poll::Ready)
            });
            let (name, kind) = next.await;
            if self.ask(name) {
                for file in &files {
                    let _ = std::fs::remove_file(file);
                }
                // What a shell says of a program that this signal has ended.
                std::process::exit(128 + kind.as_raw_value());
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
        match (before.so_far, before.is_asked) {
            (SoFar::Nothing, _) => {
                tracing::warn!(signal, "upgrade: ended by a signal; nothing was changed");
                return true;
            }
            (SoFar::HeldUp, false) => tracing::warn!(
                signal,
                "upgrade: called off by a signal; the server gets back what was taken from it"
            ),
            // It is on its way.
            (SoFar::HeldUp, true) => (),
            (SoFar::Swapped, false) => tracing::warn!(
                signal,
                "upgrade: a signal to stop, but the programs are swapped already; this command goes \
                 on until one of them runs as it should (a second Ctrl-C ends it at once)"
            ),
            // One that has lost its terminal can get two of these.
            (SoFar::Swapped, true) if signal == "SIGHUP" => (),
            (SoFar::Swapped, true) => {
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

    /// The server is about to be held up. Returns whether nobody wants the upgrade to stop. From then on, the server has to
    /// get something back first.
    pub(super) fn may_hold_up(&self) -> bool {
        self.goes_on(SoFar::HeldUp)
    }

    /// The programs are about to be swapped. Returns whether nobody wants the upgrade to stop. After that it is too late.
    pub(super) fn may_swap(&self) -> bool {
        self.goes_on(SoFar::Swapped)
    }

    fn goes_on(&self, so_far: SoFar) -> bool {
        self.state.send_if_modified(|state| {
            if !state.is_asked {
                state.so_far = so_far;
            }
            !state.is_asked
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
    use std::path::Path;
    use std::process::Command;
    use std::time::Duration;

    #[test]
    fn a_signal_stops_the_upgrade_as_long_as_that_is_possible() {
        let stop = Stop::default();
        assert!(stop.ask("SIGHUP"));
        // The process ends a moment later. Until then nothing must happen to the server.
        assert!(!stop.may_hold_up());

        let stop = Stop::default();
        assert!(stop.may_hold_up());
        assert!(!stop.ask("SIGINT"));
        // Ctrl-C twice in a row: the server has to get its writes back all the same.
        assert!(!stop.ask("SIGINT"));
        assert!(!stop.may_swap());

        let stop = Stop::default();
        assert!(stop.may_hold_up());
        assert!(stop.may_swap());
        assert!(!stop.ask("SIGHUP"));
        assert!(!stop.ask("SIGHUP"));
        assert!(stop.ask("SIGINT"));
    }

    /// The command that is ended here is this test, which runs itself once more for that.
    #[test]
    fn a_command_that_is_ended_at_once_leaves_nothing_behind() {
        const FOLDER: &str = "IC_TEST_UPGRADE_IN";
        let files = |folder: &Path| ["new", "lock"].map(|name| folder.join(name));
        if let Some(folder) = std::env::var_os(FOLDER) {
            let folder = Path::new(&folder);
            Stop::on_signals().begin(files(folder));
            std::fs::write(folder.join("ready"), "").unwrap();
            std::thread::sleep(Duration::from_secs(60));
            return;
        }
        let folder = std::env::temp_dir().join(format!("ic-upgrade-stop-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        for file in files(&folder) {
            std::fs::write(file, "").unwrap();
        }
        let mut command = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--nocapture"])
            .arg("upgrade::stop::tests::a_command_that_is_ended_at_once_leaves_nothing_behind")
            .env(FOLDER, &folder)
            .spawn()
            .unwrap();
        while !folder.join("ready").exists() {
            let ended = command.try_wait().unwrap();
            assert!(ended.is_none(), "{ended:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
        let signal = ["-TERM".to_owned(), command.id().to_string()];
        assert!(
            Command::new("kill")
                .args(signal)
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(command.wait().unwrap().code(), Some(128 + 15));
        assert!(files(&folder).iter().all(|file| !file.exists()));
        std::fs::remove_dir_all(&folder).unwrap();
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

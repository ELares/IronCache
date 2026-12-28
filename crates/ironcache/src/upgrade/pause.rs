// SPDX-License-Identifier: MIT OR Apache-2.0
//! THE LOSSLESS WRITE-FREEZE (#388): the data-loss-window-closing step of `ironcache upgrade`.
//!
//! v1 (#387) is SAVE-first: it issues a loopback `SAVE` then swaps + restarts. That is data-safe in
//! the sense that the snapshot survives the restart, but it leaves a small WINDOW: between the `SAVE`
//! completing and the old process actually dying at `systemctl restart`, the still-living old process
//! can ACKNOWLEDGE writes that are NOT in the snapshot, and those writes are lost on restart.
//!
//! This module closes that window using the engine primitive `CLIENT PAUSE <ms> WRITE` (PROD-7). The
//! orchestrator (see [`super::run_with`]) issues the freeze BEFORE the final `SAVE`, in this order:
//!
//! 1. `CLIENT PAUSE <ms> WRITE` -- node-wide; the serve loop holds every WRITE command before it is
//!    dispatched (reads and admin like `SAVE`/`INFO`/`PING` still proceed), so no further write is
//!    executed or acked while the freeze is active.
//! 2. let in-flight writes DRAIN -- a short fixed pause so any command already buffered on a
//!    connection at the instant the freeze landed finishes and is reflected in the snapshot.
//! 3. `SAVE` (confirm `LASTSAVE` advanced) -- captures a state AFTER which no write is acked. The old
//!    process will not save again (see [`super::save`]), so from here on the pause is all that keeps
//!    a write from being acknowledged and lost.
//! 4. swap + `systemctl restart` -- the old process dies; the new one boots UNPAUSED from the
//!    complete snapshot and accepts writes once `/readyz` is `200`.
//!
//! ## Why this is lossless (the engine no-ack proof)
//!
//! The serve loop gates each command against the pause window BEFORE it is dispatched. Under a
//! `WRITE` pause a write command BLOCKS there (it does not reject/error) while reads and admin
//! commands (`SAVE`, `INFO`, `PING`) pass through -- so once the freeze is active no further WRITE on
//! any connection is executed or acknowledged, yet the orchestrator's own `SAVE` (step 3) still runs.
//! The only writes that can still be acked after the freeze are those ALREADY buffered on a
//! connection when the freeze landed; the DRAIN pause in step 2 lets those finish and land in the
//! snapshot. So the `SAVE` in step 3 captures a state after which NO acknowledged write exists
//! outside it. (A `WRITE` pause that also stalled reads/`SAVE` would deadlock this very save; the
//! engine pause is genuinely write-only for exactly this reason.)
//!
//! ## No unpause on the happy path; UNPAUSE on an abort
//!
//! On a normal upgrade the old process DIES at the restart, so its pause state evaporates with it and
//! the fresh new process boots unpaused -- NO explicit unpause is needed. But if the upgrade ABORTS
//! AFTER the freeze and BEFORE the restart (e.g. the final `SAVE` fails), or if the restart does not
//! reach the old process (another server's unit), that keeps running, and leaving it WRITE-frozen
//! would wedge production until the window elapses. So the orchestrator issues a best-effort `CLIENT
//! UNPAUSE` whenever the upgrade fails after the freeze (see [`Pauser::unfreeze`]).

use std::time::Duration;

use crate::client::{AskError, Connection, Server, within};

/// How long the whole pause/unpause exchange (connect + AUTH + the one command) is allowed to take.
/// Generous but bounded so a wedged server does not hang the upgrade.
const PAUSE_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);

/// The fixed DRAIN pause between issuing `CLIENT PAUSE WRITE` and the final `SAVE`: long enough for
/// every connection to finish the command batch it had already buffered when the freeze landed and
/// reach its post-batch stall, so no acked write is left outside the snapshot. The serve loop re-
/// checks the pause within ~50ms, so this is comfortably above one batch-quantum.
pub const DRAIN_PAUSE: Duration = Duration::from_millis(500);

/// The safety MARGIN added to the time for the save and `--health-timeout` when deriving the freeze
/// window. See [`derive_pause_window`].
pub const PAUSE_WINDOW_MARGIN: Duration = Duration::from_secs(10);

/// Derive the freeze window (the `<ms>` for `CLIENT PAUSE <ms> WRITE`) from the time that the save may
/// take and the health-gate budget.
///
/// The window must COMFORTABLY exceed the time from the freeze to the old process dying. In between
/// are the save, which may take `save_timeout`, and the swap; the old process dies at
/// `systemctl restart`, right after that and NOT after the whole health gate. So `save_timeout` plus
/// `health_timeout` plus [`PAUSE_WINDOW_MARGIN`] is a generous upper bound, and the window is moot once
/// the old process is gone. An upgrade that is called off lifts the freeze itself.
/// Saturating + clamped to a `u64` millis so an absurd `--health-timeout` cannot overflow.
#[must_use]
pub fn derive_pause_window(save_timeout: Duration, health_timeout: Duration) -> u64 {
    let total = save_timeout
        .saturating_add(health_timeout)
        .saturating_add(PAUSE_WINDOW_MARGIN);
    u64::try_from(total.as_millis()).unwrap_or(u64::MAX)
}

/// What the write-freeze step needs.
#[derive(Debug, Clone)]
pub struct PauseTarget {
    /// The running server.
    pub server: Server,
    /// The `<ms>` for `CLIENT PAUSE <ms> WRITE` (see [`derive_pause_window`]).
    pub window_ms: u64,
}

/// The write-freeze seam, so the orchestrator's losslessness step is unit-testable with a mock (a
/// real loopback `CLIENT PAUSE` needs a live server). The real one is [`LoopbackPauser`].
pub trait Pauser {
    /// FREEZE writes node-wide: issue `CLIENT PAUSE <window_ms> WRITE`, then let in-flight writes
    /// DRAIN, so a subsequent `SAVE` captures a state after which no acknowledged write exists.
    ///
    /// # Errors
    ///
    /// Returns an [`AskError`] when the freeze could not be established -- a FATAL condition (we never
    /// swap over a server we could not freeze). The server is not frozen then.
    fn freeze(&self, target: &PauseTarget) -> Result<(), AskError>;

    /// UN-FREEZE writes node-wide: issue `CLIENT UNPAUSE`. Called ONLY if the upgrade fails after the
    /// freeze, so that an old process that is still there is not left write-frozen. On a NORMAL upgrade
    /// this is never called -- the old process dies at the restart and its pause state dies with it.
    ///
    /// # Errors
    ///
    /// Returns an [`AskError`] when the server refused or did not answer.
    fn unfreeze(&self, target: &PauseTarget) -> Result<(), AskError>;
}

/// `CLIENT PAUSE <ms> WRITE` (then a drain) and `CLIENT UNPAUSE` over a connection to the server.
pub struct LoopbackPauser;

impl Pauser for LoopbackPauser {
    fn freeze(&self, target: &PauseTarget) -> Result<(), AskError> {
        let window = target.window_ms.to_string();
        let mut was_asked = false;
        let frozen = within(PAUSE_EXCHANGE_TIMEOUT, async {
            let mut connection = Connection::open(&target.server).await?;
            was_asked = true;
            let pause = ["CLIENT", "PAUSE", &window, "WRITE"];
            connection.ask(&pause).await?;
            // Let any command already buffered on a connection when the freeze landed finish and reach
            // its post-batch stall, so the upcoming SAVE reflects it.
            tokio::time::sleep(DRAIN_PAUSE).await;
            Ok(())
        });
        if was_asked && matches!(frozen, Err(AskError::Connection(_))) {
            // The server may have done it although its answer did not reach us.
            if let Err(e) = self.unfreeze(target) {
                tracing::error!(
                    error = %e,
                    window_ms = target.window_ms,
                    "upgrade: the server may be holding up its writes; it goes on with them after \
                     window_ms, or when somebody runs CLIENT UNPAUSE"
                );
            }
        }
        frozen
    }

    fn unfreeze(&self, target: &PauseTarget) -> Result<(), AskError> {
        within(PAUSE_EXCHANGE_TIMEOUT, async {
            let mut connection = Connection::open(&target.server).await?;
            connection.ask(&["CLIENT", "UNPAUSE"]).await.map(|_ok| ())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::made_up;

    #[test]
    fn the_window_covers_the_save_the_health_budget_and_a_margin() {
        let secs = Duration::from_secs;
        assert_eq!(derive_pause_window(secs(60), secs(30)), 100_000);
        assert_eq!(derive_pause_window(secs(300), Duration::ZERO), 310_000);
        // A huge budget saturates rather than overflowing.
        assert_eq!(derive_pause_window(secs(60), Duration::MAX), u64::MAX);
    }

    /// If only its answer is missing, the server may hold up its writes, and nobody else would end that.
    #[test]
    fn a_freeze_that_has_not_worked_leaves_nothing_behind() {
        let refusal = b"-NOPERM no\r\n".to_vec();
        let ok = b"+OK\r\n".to_vec();
        let pause = "CLIENT PAUSE 1000 WRITE";
        for (scripts, expected) in [
            // Somebody else may have paused the clients, and it is not for us to end that.
            (vec![vec![refusal], vec![ok.clone()]], vec![pause]),
            (vec![vec![vec![]], vec![ok]], vec![pause, "CLIENT UNPAUSE"]),
        ] {
            let (server, commands) = made_up::server(scripts);
            let target = PauseTarget {
                server,
                window_ms: 1000,
            };
            LoopbackPauser.freeze(&target).unwrap_err();
            assert_eq!(*commands.lock().unwrap(), expected);
        }
    }
}

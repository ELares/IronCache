// SPDX-License-Identifier: MIT OR Apache-2.0
//! How `ironcache upgrade` restarts the server: with `systemctl`, which stops the old process, waits until it has ended,
//! and starts the unit again, with the program that is in its place by then.
//!
//! Whether the new version runs is another question ([`super::health`]): a unit of `Type=simple`, as ours is, counts as
//! started as soon as there is a process.

use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use super::proc::{BoundedError, run_bounded};

/// The bound on a `systemctl` invocation: a wedged systemctl / hung unit must not hang the upgrade
/// forever (review fix #7). A restart waits until the old process has saved and ended, for which systemd
/// gives it 90 s by default (`TimeoutStopSec`), so this has to be longer.
const SYSTEMCTL_TIMEOUT: Duration = Duration::from_secs(120);

/// A typed service-manager failure.
#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    /// The manager tool (e.g. `systemctl`) could not be spawned at all.
    #[error("could not run {tool}: {detail}")]
    Spawn {
        /// The tool name.
        tool: String,
        /// Why the spawn failed.
        detail: String,
    },
    /// The manager tool ran but reported a non-zero status.
    #[error("{tool} failed (status {status}): {stderr}")]
    CommandFailed {
        /// The tool name.
        tool: String,
        /// The exit status (code or "a signal").
        status: String,
        /// The captured stderr (trimmed).
        stderr: String,
    },
    /// The manager tool did not exit within its timeout and was killed (review fix #7).
    #[error("{tool} did not exit within {timeout:?} (killed); the restart is in an unknown state")]
    Timeout {
        /// The tool name.
        tool: String,
        /// The deadline that elapsed.
        timeout: Duration,
    },
}

/// How the server process is restarted onto the swapped-in binary.
pub trait ServiceManager {
    /// Restart `unit`, returning once the manager reports the restart was issued/completed.
    ///
    /// # Errors
    ///
    /// Returns a [`ServiceError`] when the restart could not be issued.
    fn restart(&self, unit: &str) -> Result<(), ServiceError>;
}

/// systemd.
pub struct SystemdManager {
    /// The program that talks to it.
    systemctl: PathBuf,
}

impl Default for SystemdManager {
    fn default() -> Self {
        Self {
            systemctl: "systemctl".into(),
        }
    }
}

impl ServiceManager for SystemdManager {
    fn restart(&self, unit: &str) -> Result<(), ServiceError> {
        // systemd starts a unit only so many times in a while (`StartLimitBurst=`). A new version that has crashed at every
        // start may have used them up, and the old one needs one more. If this fails, so does the next command, and says why.
        let _ = self.run(&["reset-failed", unit]);
        self.run(&["restart", unit])
    }
}

impl SystemdManager {
    /// Run `systemctl` with these words, for [`SYSTEMCTL_TIMEOUT`] at most.
    fn run(&self, words: &[&str]) -> Result<(), ServiceError> {
        let tool = "systemctl".to_owned();
        let mut command = Command::new(&self.systemctl);
        // Ctrl-C goes to all processes of a group. It is meant for this command, which goes on now ([`super::stop`]), and not
        // for the one that it waits for.
        command.args(words).process_group(0);
        let output = match run_bounded(&mut command, SYSTEMCTL_TIMEOUT) {
            Ok(output) => output,
            Err(BoundedError::Timeout { timeout, .. }) => {
                return Err(ServiceError::Timeout { tool, timeout });
            }
            Err(BoundedError::Spawn { detail, .. } | BoundedError::Wait { detail, .. }) => {
                return Err(ServiceError::Spawn { tool, detail });
            }
        };
        if output.status.success() {
            return Ok(());
        }
        let code = output.status.code();
        Err(ServiceError::CommandFailed {
            tool,
            status: code.map_or_else(|| "a signal".to_owned(), |code| code.to_string()),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn a_unit_is_restarted_even_if_it_has_crashed_too_often() {
        let dir = std::env::temp_dir().join(format!("ic-upgrade-systemctl-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let asked = dir.join("asked");
        // It knows only one unit. Its group has the number of its first process.
        let script = format!(
            "#!/bin/sh\necho \"$@\" >> '{}'\n[ $(ps -o pgid= -p $$) = $$ ] || exit 7\n\
             [ \"$2\" = cache ] && exit\necho \"Unit $2.service not found.\" >&2\nexit 5\n",
            asked.display()
        );
        let systemctl = dir.join("systemctl");
        std::fs::write(&systemctl, script).unwrap();
        std::fs::set_permissions(&systemctl, Permissions::from_mode(0o755)).unwrap();
        let systemd = SystemdManager { systemctl };
        systemd.restart("cache").unwrap();
        let refused = systemd.restart("cash").unwrap_err().to_string();
        assert_eq!(
            refused,
            "systemctl failed (status 5): Unit cash.service not found."
        );
        assert_eq!(
            std::fs::read_to_string(asked).unwrap(),
            "reset-failed cache\nrestart cache\nreset-failed cash\nrestart cash\n"
        );
        std::fs::remove_dir_all(&dir).unwrap();

        // On a machine without systemd.
        let refused = systemd.restart("cache").unwrap_err();
        assert!(matches!(refused, ServiceError::Spawn { .. }), "{refused}");
    }
}

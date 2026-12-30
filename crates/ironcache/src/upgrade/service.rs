// SPDX-License-Identifier: MIT OR Apache-2.0
//! How `ironcache upgrade` restarts the server: with `systemctl`, which stops the old process, waits until it has ended,
//! and starts the unit again, with the program that is in its place by then.
//!
//! Whether the new version runs is another question ([`super::health`]): a unit of `Type=simple`, as ours is, counts as
//! started as soon as there is a process.
//!
//! systemd restarts whatever it is told to, so it is asked first whether the server belongs to that unit.

use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use super::proc::{BoundedError, run_bounded};

/// The bound on a `systemctl` invocation: a wedged systemctl / hung unit must not hang the upgrade
/// forever (review fix #7). A restart waits until the old process has ended, for which our unit gives it 90 s
/// (`TimeoutStopSec`), so this has to be longer. What the process may take to save comes on top.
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
    /// Whether this is a process of `unit`. If it is not, a restart is about another server, or starts one that somebody has
    /// stopped.
    ///
    /// # Errors
    ///
    /// Returns a [`ServiceError`] when the manager can't say it.
    fn has_process(&self, unit: &str, process_id: u32) -> Result<bool, ServiceError>;

    /// How many bytes the unit of this process can have, or `None` if there is no limit.
    fn memory_limit(&self, process_id: u32) -> Option<u64>;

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
    /// How long a restart may take.
    patience: Duration,
}

impl SystemdManager {
    /// For a server that may take so long to save. It does that when it is stopped, too, and with much data its unit gives it
    /// more time than ours.
    #[must_use]
    pub fn new(save_timeout: Duration) -> Self {
        Self {
            systemctl: "systemctl".into(),
            patience: SYSTEMCTL_TIMEOUT.saturating_add(save_timeout),
        }
    }
}

impl ServiceManager for SystemdManager {
    fn has_process(&self, unit: &str, process_id: u32) -> Result<bool, ServiceError> {
        let show = ["show", "--property=MainPID,ControlGroup", unit];
        let says = self.run(&show, SYSTEMCTL_TIMEOUT)?;
        let property = |name: &str| {
            let mut lines = says.lines();
            lines.find_map(|line| line.strip_prefix(name)?.strip_prefix('='))
        };
        let Some(main) = property("MainPID") else {
            tracing::warn!(
                unit,
                "upgrade: this systemctl does not say which process the unit has, so nobody knows \
                 whether it is the unit of the server"
            );
            return Ok(true);
        };
        // The server may see other numbers than we do (`PrivatePIDs=`). It is the first one then.
        if main == process_id.to_string() || process_id == 1 {
            return Ok(true);
        }
        // The unit may run a script that runs the server.
        let group = property("ControlGroup").filter(|group| !group.is_empty());
        let groups = std::fs::read_to_string(format!("/proc/{process_id}/cgroup"));
        Ok(group.is_some_and(|group| is_in(&groups.unwrap_or_default(), group)))
    }

    fn memory_limit(&self, process_id: u32) -> Option<u64> {
        ironcache_config::cgroup::memory_limit_of(process_id)
    }

    fn restart(&self, unit: &str) -> Result<(), ServiceError> {
        // systemd starts a unit only so many times in a while (`StartLimitBurst=`). A new version that has crashed at every
        // start may have used them up, and the old one needs one more. If this fails, so does the next command, and says why.
        let _ = self.run(&["reset-failed", unit], SYSTEMCTL_TIMEOUT);
        let restarted = self.run(&["restart", unit], self.patience);
        restarted.map(|_says_nothing| ())
    }
}

/// Whether a process is in this control `group`, or in one below it. Each unit has a group of its own.
///
/// `groups` is what Linux says about the process: a line for each hierarchy, such as `0::/system.slice/cache.service`.
fn is_in(groups: &str, group: &str) -> bool {
    let mut paths = groups.lines().filter_map(|line| line.splitn(3, ':').nth(2));
    paths.any(|path| format!("{path}/").contains(&format!("{group}/")))
}

impl SystemdManager {
    /// Run `systemctl` with these words, for so long at most. Returns what it says.
    fn run(&self, words: &[&str], patience: Duration) -> Result<String, ServiceError> {
        let tool = "systemctl".to_owned();
        let mut command = Command::new(&self.systemctl);
        // Ctrl-C goes to all processes of a group. It is meant for this command, which goes on now ([`super::stop`]), and not
        // for the one that it waits for.
        command.args(words).process_group(0);
        let output = match run_bounded(&mut command, patience) {
            Ok(output) => output,
            Err(BoundedError::Timeout { timeout, .. }) => {
                return Err(ServiceError::Timeout { tool, timeout });
            }
            Err(BoundedError::Spawn { detail, .. } | BoundedError::Wait { detail, .. }) => {
                return Err(ServiceError::Spawn { tool, detail });
            }
        };
        if output.status.success() {
            return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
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

    /// A folder with a `systemctl` in it that does what this script says. The script can write to the file `asked` there.
    fn made_up(name: &str, script: &str) -> (PathBuf, SystemdManager) {
        let dir = format!("ic-upgrade-systemctl-{name}-{}", std::process::id());
        let dir = std::env::temp_dir().join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let systemctl = dir.join("systemctl");
        let script = format!("#!/bin/sh\nasked='{}/asked'\n{script}", dir.display());
        std::fs::write(&systemctl, script).unwrap();
        std::fs::set_permissions(&systemctl, Permissions::from_mode(0o755)).unwrap();
        let patience = SYSTEMCTL_TIMEOUT;
        (
            dir,
            SystemdManager {
                systemctl,
                patience,
            },
        )
    }

    #[test]
    fn a_unit_is_restarted_even_if_it_has_crashed_too_often() {
        // It knows only one unit. Its group has the number of its first process.
        let script = "echo \"$@\" >> \"$asked\"\n[ $(ps -o pgid= -p $$) = $$ ] || exit 7\n\
             [ \"$2\" = cache ] && exit\necho \"Unit $2.service not found.\" >&2\nexit 5\n";
        let (dir, systemd) = made_up("restart", script);
        systemd.restart("cache").unwrap();
        let refused = systemd.restart("cash").unwrap_err().to_string();
        assert_eq!(
            refused,
            "systemctl failed (status 5): Unit cash.service not found."
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("asked")).unwrap(),
            "reset-failed cache\nrestart cache\nreset-failed cash\nrestart cash\n"
        );
        std::fs::remove_dir_all(&dir).unwrap();

        // On a machine without systemd.
        let refused = systemd.restart("cache").unwrap_err();
        assert!(matches!(refused, ServiceError::Spawn { .. }), "{refused}");
    }

    /// systemd goes on with a restart that nobody waits for any more.
    #[test]
    fn nobody_waits_for_a_restart_for_ever() {
        let (dir, mut systemd) =
            made_up("slow", "[ \"$1\" = restart ] && exec sleep 100\nexit 0\n");
        systemd.patience = Duration::from_millis(300);
        let ended = systemd.restart("cache").unwrap_err();
        let is_right =
            matches!(ended, ServiceError::Timeout { timeout, .. } if timeout == systemd.patience);
        assert!(is_right, "{ended}");
        std::fs::remove_dir_all(&dir).unwrap();

        let patience = |save| SystemdManager::new(save).patience;
        assert_eq!(patience(Duration::from_secs(600)), Duration::from_secs(720));
        assert_eq!(patience(Duration::MAX), Duration::MAX);
    }

    #[test]
    fn a_process_belongs_to_the_unit_that_has_started_it() {
        // Linux says in which group this process is, and there it is the group of `script`.
        let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        let own = groups
            .lines()
            .next()
            .and_then(|line| line.splitn(3, ':').nth(2));
        let script = format!(
            "[ \"$1 $2\" = 'show --property=MainPID,ControlGroup' ] || exit 7\n\
             case $3 in\n\
             cache) echo MainPID=77; echo ControlGroup=/system.slice/cache.service;;\n\
             script) printf '%s\\n' 'ControlGroup={}' MainPID=77;;\n\
             stopped) echo MainPID=0; echo ControlGroup=;;\n\
             other) echo 'no such option';;\n\
             *) echo 'Access denied' >&2; exit 1;;\n\
             esac\n",
            own.unwrap_or_default()
        );
        let (dir, systemd) = made_up("show", &script);
        let this = std::process::id();
        for (unit, process_id, expected) in [
            ("cache", 77, true),
            ("cache", this, false),
            ("script", this, own.is_some()),
            // Somebody has started the server by hand.
            ("stopped", this, false),
            // It counts the processes itself.
            ("cache", 1, true),
            // This one is not from systemd. The server will show whether it was restarted.
            ("other", 77, true),
        ] {
            let has = systemd.has_process(unit, process_id).unwrap();
            assert_eq!(has, expected, "{unit} {process_id}");
        }
        let refused = systemd.has_process("secret", 77).unwrap_err().to_string();
        assert_eq!(refused, "systemctl failed (status 1): Access denied");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn each_unit_has_a_group_of_its_own() {
        for (groups, expected) in [
            ("0::/system.slice/cache.service\n", true),
            (
                "12:pids:/\n1:name=systemd:/system.slice/cache.service\n0::/\n",
                true,
            ),
            ("0::/system.slice/cache.service/below\n", true),
            // The whole machine is a container.
            ("0::/docker/ab/system.slice/cache.service\n", true),
            ("0::/system.slice/cache.service2\n", false),
            (
                "0::/system.slice/system-cache.slice/cache@1.service\n",
                false,
            ),
            ("0::/user.slice/user-0.slice/session-3.scope\n", false),
            ("0::/\n", false),
            ("", false),
        ] {
            let is_in = is_in(groups, "/system.slice/cache.service");
            assert_eq!(is_in, expected, "{groups}");
        }
    }
}

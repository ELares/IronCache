// SPDX-License-Identifier: MIT OR Apache-2.0
//! The programs that `ironcache upgrade` needs the help of: `curl`, `tar`, `systemctl`, and the new version of itself, which
//! has to say its version. None of them may hang for ever, and the upgrade with it.
//!
//! Starting a program is no `fork` of the server (invariant 4): this is a command that an operator runs.

use std::io;
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::Duration;

use ironcache_env::{Clock as _, SystemEnv};

/// How often to look whether the program has ended.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Linux does not run a file while somebody has it open for writing (`ETXTBSY`). For a file that was written only just now,
/// that can be another program that was started meanwhile, and has not yet closed what it got from this one. So this is over
/// soon.
const BUSY_FOR: Duration = Duration::from_millis(100);
const BUSY_TRIES: u32 = 10;

/// A bounded-run failure: the child could not be spawned, an IO error occurred reading its output, or
/// it did not exit within the deadline (and was killed).
#[derive(Debug, thiserror::Error)]
pub enum BoundedError {
    /// The command could not be spawned at all.
    #[error("could not spawn {program}: {detail}")]
    Spawn {
        /// The program path / name.
        program: String,
        /// The OS error.
        detail: String,
    },
    /// The child did not exit within the deadline and was killed.
    #[error("{program} did not exit within {timeout:?} (killed)")]
    Timeout {
        /// The program path / name.
        program: String,
        /// The deadline that elapsed.
        timeout: Duration,
    },
    /// An IO error while waiting for / collecting the child's output.
    #[error("waiting for {program}: {detail}")]
    Wait {
        /// The program path / name.
        program: String,
        /// The OS error.
        detail: String,
    },
}

/// Run this command, and return how it has ended and what it has said. What it can read is empty. After `timeout` it is
/// killed.
///
/// # Errors
/// If it does not start or takes too long. It is no error here if it ends with one.
pub fn run_bounded(command: &mut Command, timeout: Duration) -> Result<Output, BoundedError> {
    let program = command.get_program().to_string_lossy().into_owned();
    command.stdin(Stdio::null());
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = match spawn(command) {
        Ok(child) => child,
        Err(e) => {
            let detail = e.to_string();
            return Err(BoundedError::Spawn { program, detail });
        }
    };
    let env = SystemEnv::new();
    let start = env.now();
    let error = loop {
        match child.try_wait() {
            Ok(None) if env.now().saturating_duration_since(start) < timeout => {
                sleep(POLL_INTERVAL);
            }
            Ok(None) => break BoundedError::Timeout { program, timeout },
            Ok(Some(_)) => {
                return child.wait_with_output().map_err(|e| BoundedError::Wait {
                    program,
                    detail: e.to_string(),
                });
            }
            Err(e) => {
                let detail = e.to_string();
                break BoundedError::Wait { program, detail };
            }
        }
    };
    let _ = child.kill();
    let _ = child.wait();
    Err(error)
}

/// Start it, see [`BUSY_FOR`].
fn spawn(command: &mut Command) -> io::Result<Child> {
    for _ in 0..BUSY_TRIES {
        match command.spawn() {
            Err(e) if e.kind() == io::ErrorKind::ExecutableFileBusy => sleep(BUSY_FOR),
            done => return done,
        }
    }
    command.spawn()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ic-upgrade-proc-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    #[cfg(unix)]
    fn write_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::write(path, body).unwrap();
        let mut perm = std::fs::metadata(path).unwrap().permissions();
        perm.set_mode(0o755);
        std::fs::set_permissions(path, perm).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn fast_command_returns_output() {
        let dir = temp_dir("fast");
        let script = dir.join("echo-version");
        write_script(&script, "#!/bin/sh\necho 'ironcache 1.2.3'\nexit 0\n");
        let mut command = Command::new(&script);
        let out = run_bounded(command.arg("--version"), Duration::from_secs(5)).expect("runs");
        assert!(out.status.success());
        assert!(String::from_utf8_lossy(&out.stdout).contains("1.2.3"));
    }

    #[test]
    fn hung_command_times_out_and_is_killed() {
        let mut command = Command::new("sleep");
        let err = run_bounded(command.arg("300"), Duration::from_millis(300)).unwrap_err();
        assert!(matches!(err, BoundedError::Timeout { .. }), "{err:?}");
    }

    /// Ctrl-C goes to all processes of a group. So it ends a download, too.
    #[test]
    fn a_command_is_in_the_group_of_its_caller() {
        let mut ask = Command::new("/bin/sh");
        ask.args(["-c", "ps -o pgid= -p $$; ps -o pgid= -p $PPID"]);
        let out = run_bounded(&mut ask, Duration::from_secs(5)).unwrap();
        let said = String::from_utf8(out.stdout).unwrap();
        let groups: Vec<&str> = said.split_whitespace().collect();
        assert_eq!(groups.len(), 2, "{said}");
        assert_eq!(groups[0], groups[1]);
    }

    #[test]
    fn unspawnable_is_a_typed_error() {
        let mut command = Command::new("/this/does/not/exist/ironcache");
        let err = run_bounded(&mut command, Duration::from_secs(1)).expect_err("cannot spawn");
        assert!(matches!(err, BoundedError::Spawn { .. }), "{err:?}");
    }

    #[cfg(unix)]
    #[test]
    fn nonzero_exit_is_returned_as_output_not_error() {
        let dir = temp_dir("nonzero");
        let script = dir.join("fail");
        write_script(&script, "#!/bin/sh\nexit 7\n");
        let mut command = Command::new(&script);
        let out = run_bounded(&mut command, Duration::from_secs(5)).expect("runs (nonzero is Ok)");
        assert_eq!(
            out.status.code(),
            Some(7),
            "the nonzero status is surfaced in Output"
        );
    }

    /// See [`BUSY_FOR`].
    #[test]
    fn a_file_that_is_being_written_is_run_a_moment_later() {
        let script = temp_dir("busy").join("busy");
        write_script(&script, "#!/bin/sh\necho 'ironcache 9.9.9'\n");
        let writer = std::fs::File::options().append(true).open(&script).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                sleep(BUSY_FOR * 2);
                drop(writer);
            });
            let out = run_bounded(&mut Command::new(&script), Duration::from_secs(5)).unwrap();
            assert_eq!(out.stdout, b"ironcache 9.9.9\n");
        });
    }
}

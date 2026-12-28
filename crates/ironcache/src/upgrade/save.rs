// SPDX-License-Identifier: MIT OR Apache-2.0
//! SAVE-FIRST: the data-safety step of `ironcache upgrade` (the operator's core concern).
//!
//! Before swapping the binary and restarting, we make the running server's in-memory working set
//! durable so it survives the restart. We do this by connecting to the running server like a client
//! and issuing a synchronous, fsync'd `SAVE` (the existing #58 persistence path: each shard
//! dumps its partition + the manifest commits before `+OK`). To KNOW the snapshot is current (not a
//! stale prior one) we read `LASTSAVE` before and after and confirm it ADVANCED.
//!
//! ## The old server must not save again
//!
//! A server also saves when it is stopped. In releases from before `shutdown_save_timeout_secs`
//! existed, that save can be cut off half way. What it leaves in the `data_dir` is then partly new
//! and partly old, and the snapshot we have just confirmed is gone. Those servers skip that save if
//! they have no save policy, so we switch the policy off after our own save
//! ([`Saver::stop_saves`]), and put it back if the upgrade is called off and the server goes on
//! ([`Saver::resume_saves`]). Newer servers save at the end in any case, and see it through.
//!
//! This is also why our save is a plain `SAVE` and not `SAVE HANDOFF`: that one may put the snapshot
//! into RAM (`/dev/shm`) only. It would be the only copy, a power cut would take it, and so does
//! systemd when it stops a service with `DynamicUser=`.
//!
//! ## Honest behavior with no persistence
//!
//! If the server has NO `data_dir` there is no snapshot to make current, so the restart WOULD lose
//! the in-memory data. We surface that as [`SaveOutcome::NoPersistence`] (a loud warning the
//! orchestrator gates on `--yes`), NOT a silent success. A server that has a `data_dir` and fails to
//! save is another matter: that is [`SaveError::Failed`], and no flag makes us go on.
//!
//! Whatever goes wrong with the connection or the login is a hard [`SaveError`], too: we will not swap
//! over a server that we could not even talk to.

use std::io::{self, ErrorKind};
use std::time::Duration;

use super::stop::Stop;
use crate::client::{AskError, Connection, Server, within};

/// How long reading and changing the save policy may take (connect + AUTH + the commands).
const POLICY_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long to wait before the next `SAVE` when the server is still busy with another one.
const ANOTHER_SAVE_POLL: Duration = Duration::from_millis(100);

/// A typed SAVE-first failure (no stringly-typed errors). Distinct from the "no persistence
/// configured" case, which is an [`SaveOutcome`], not an error: a `SaveError` means we could not
/// reason about data safety at all (connect/auth/protocol), which is fatal regardless of `--yes`.
#[derive(Debug, thiserror::Error)]
pub enum SaveError {
    /// The server cannot be reached, does not let us in, or gives an answer that makes no sense.
    #[error(transparent)]
    Server(#[from] AskError),
    /// The save takes too long.
    #[error("{0} (with --save-timeout a save may take longer)")]
    Timeout(io::Error),
    /// Somebody wants the upgrade to stop. The server may go on with its save, which does no harm.
    #[error("stopped by a signal")]
    Stopped,
    /// The server could not save, because the disk is full, for example.
    #[error("the running server could not save: {0}")]
    Failed(String),
    /// The server did not let us read its save policy, or switch it off.
    #[error(
        "the running server refused {command} ({detail}). Without that it saves once more when it \
         is stopped, and an older server can ruin its snapshot with that. Allow the command, or \
         see 'By hand' in docs/UPGRADE.md"
    )]
    PolicyRefused {
        /// The command it refused.
        command: &'static str,
        /// The server's error text.
        detail: String,
    },
    /// `SAVE` returned `+OK` but `LASTSAVE` did NOT advance, so we cannot confirm the snapshot is
    /// current (a surprising server state; refuse to swap over an unconfirmed save).
    #[error(
        "SAVE reported success but LASTSAVE did not advance (before={before}, after={after}); \
         cannot confirm the snapshot is current"
    )]
    NotAdvanced {
        /// The LASTSAVE value before the save.
        before: i64,
        /// The LASTSAVE value after the save.
        after: i64,
    },
}

/// The result of the SAVE-first attempt.
#[derive(Debug, Clone)]
pub enum SaveOutcome {
    /// The save was triggered and `LASTSAVE` advanced: the on-disk snapshot is current, so the
    /// restart will not lose data.
    Confirmed {
        /// The post-save `LASTSAVE` unix-seconds.
        last_save: i64,
    },
    /// The server has no persistence configured (no `data_dir`): the restart would lose the
    /// in-memory working set. The orchestrator turns this into a loud warning gated on `--yes` (an
    /// honest data-loss acknowledgement).
    NoPersistence {
        /// How we know, for the warning.
        reason: String,
    },
}

/// What the SAVE-first step needs.
#[derive(Debug, Clone)]
pub struct SaveTarget {
    /// The running server.
    pub server: Server,
    /// How long the whole SAVE-first exchange (connect + AUTH + INFO + LASTSAVE + SAVE + LASTSAVE) may
    /// take. A real `SAVE` blocks for the dump; this is bounded so a wedged server does not hang the
    /// upgrade indefinitely (the operator can re-run).
    pub save_timeout: Duration,
    /// Whoever does not want to wait for the save.
    pub stop: Stop,
}

/// The SAVE-first seam, so the orchestrator's data-safety step is unit-testable with a mock (a real
/// SAVE needs a live server). The real one is [`LoopbackSaver`].
pub trait Saver {
    /// Make the running server's in-memory working set durable, returning a [`SaveOutcome`].
    ///
    /// # Errors
    ///
    /// Returns a [`SaveError`] when the server failed to save or the exchange could not be completed
    /// (connect/auth/protocol/timeout) -- a FATAL condition (we never swap over a save we could not
    /// reason about).
    fn save_first(&self, target: &SaveTarget) -> Result<SaveOutcome, SaveError>;

    /// Switch the server's save policy off, so that it does not save again when it is stopped (see
    /// the module docs). Returns the policy it had, for [`Self::resume_saves`], or `None` if there
    /// was none and nothing had to be changed.
    ///
    /// # Errors
    ///
    /// Returns a [`SaveError`] when the server refused or did not answer. Its policy is then the one
    /// it had before.
    fn stop_saves(&self, target: &SaveTarget) -> Result<Option<String>, SaveError>;

    /// Put back the `policy` that [`Self::stop_saves`] switched off. Called on every way out on which
    /// the old server may go on. It leaves a server alone that has a policy: by then a new process
    /// may answer, which has read its own.
    ///
    /// # Errors
    ///
    /// Returns a [`SaveError`] when the server refused or did not answer.
    fn resume_saves(&self, target: &SaveTarget, policy: &str) -> Result<(), SaveError>;
}

/// `SAVE`, confirmed by `LASTSAVE`, and `CONFIG SET save` over a connection to the server.
pub struct LoopbackSaver;

impl Saver for LoopbackSaver {
    fn save_first(&self, target: &SaveTarget) -> Result<SaveOutcome, SaveError> {
        let saved = within(target.save_timeout, async {
            tokio::select! {
                saved = save_exchange(&target.server) => saved,
                () = target.stop.asked() => Err(SaveError::Stopped),
            }
        });
        saved.map_err(|e| match e {
            SaveError::Server(AskError::Connection(e)) if e.kind() == ErrorKind::TimedOut => {
                SaveError::Timeout(e)
            }
            e => e,
        })
    }

    fn stop_saves(&self, target: &SaveTarget) -> Result<Option<String>, SaveError> {
        let mut policy = None;
        let stopped = within(
            POLICY_EXCHANGE_TIMEOUT,
            stop_exchange(&target.server, &mut policy),
        );
        if let (Err(_), Some(policy)) = (&stopped, &policy) {
            // The server may have done it although its answer did not reach us.
            if let Err(e) = self.resume_saves(target, policy) {
                tracing::error!(
                    error = %e,
                    "upgrade: the server may have lost its save policy; check CONFIG GET save, and \
                     if it is empty, run CONFIG SET save \"{policy}\""
                );
            }
        }
        stopped.map(|()| policy)
    }

    fn resume_saves(&self, target: &SaveTarget, policy: &str) -> Result<(), SaveError> {
        within(
            POLICY_EXCHANGE_TIMEOUT,
            resume_exchange(&target.server, policy),
        )
    }
}

/// The conversation that makes the snapshot current: `INFO`, `LASTSAVE`, `SAVE`, `LASTSAVE`.
async fn save_exchange(server: &Server) -> Result<SaveOutcome, SaveError> {
    let mut connection = Connection::open(server).await?;

    // Ask first: an older server without a data_dir answers `SAVE` with `+OK` and does nothing.
    if has_no_data_dir(&mut connection).await? {
        return Ok(SaveOutcome::NoPersistence {
            reason: "the server has no data_dir".to_owned(),
        });
    }

    let before = last_save(&mut connection).await?;
    save(&mut connection).await?;
    let mut after = last_save(&mut connection).await?;
    if after == before {
        // This counts in seconds, and the server may have saved in the same one already, for its save
        // policy. The next second is another one.
        tokio::time::sleep(Duration::from_secs(1)).await;
        save(&mut connection).await?;
        after = last_save(&mut connection).await?;
    }
    if after > before {
        Ok(SaveOutcome::Confirmed { last_save: after })
    } else {
        Err(SaveError::NotAdvanced { before, after })
    }
}

/// `SAVE` (blocking, fsync'd) into the data_dir; not `SAVE HANDOFF`, see the module docs.
async fn save(connection: &mut Connection) -> Result<(), SaveError> {
    loop {
        match connection.ask(&["SAVE"]).await {
            Ok(_done) => return Ok(()),
            // Another save is running, for the save policy for example. It may have begun before the last
            // writes, so it is not enough. `save_timeout` ends the wait.
            Err(AskError::Refused(why)) if why.contains("save already in progress") => {
                tokio::time::sleep(ANOTHER_SAVE_POLL).await;
            }
            Err(AskError::Refused(why)) => return Err(SaveError::Failed(why)),
            Err(e) => return Err(e.into()),
        }
    }
}

/// Whether the server says that it has no `data_dir`.
async fn has_no_data_dir(connection: &mut Connection) -> Result<bool, AskError> {
    match connection.ask(&["INFO", "persistence"]).await {
        Ok(info) => Ok(info.lines().any(|line| line == "persistence_enabled:0")),
        // The user may not be allowed to run INFO. `SAVE` will tell.
        Err(AskError::Refused(_)) => Ok(false),
        Err(e) => Err(e),
    }
}

/// `LASTSAVE`: when the last save was that went well, in seconds since 1970.
async fn last_save(connection: &mut Connection) -> Result<i64, AskError> {
    let time = connection.ask(&["LASTSAVE"]).await?;
    let time = time
        .parse()
        .map_err(|_| io::Error::other(format!("LASTSAVE is {time:?}, and that is no time")));
    Ok(time?)
}

/// Switch the save policy off. `policy` gets the one that is in force as soon as we know it, so that
/// the caller can put it back if we fail after that. It stays `None` if there is no policy.
async fn stop_exchange(server: &Server, policy: &mut Option<String>) -> Result<(), SaveError> {
    let mut connection = Connection::open(server).await?;
    let current = save_policy(&mut connection).await?;
    if current.is_empty() {
        return Ok(());
    }
    *policy = Some(current);
    set_save_policy(&mut connection, "").await
}

/// Put `policy` back, unless the server has one.
async fn resume_exchange(server: &Server, policy: &str) -> Result<(), SaveError> {
    let mut connection = Connection::open(server).await?;
    if save_policy(&mut connection).await?.is_empty() {
        set_save_policy(&mut connection, policy).await?;
    }
    Ok(())
}

/// `CONFIG GET save`: the save policy (`"900 1"`), empty if the server saves only when it is told to.
async fn save_policy(connection: &mut Connection) -> Result<String, SaveError> {
    const COMMAND: &str = "CONFIG GET save";
    let setting = connection.ask_for_list(&["CONFIG", "GET", "save"]).await;
    // The name of the setting, then its value.
    let policy = setting.and_then(|mut words| {
        let unknown = || AskError::Refused("it does not know this setting".to_owned());
        words.pop().ok_or_else(unknown)
    });
    policy.map_err(|e| refusal_of(COMMAND, e))
}

/// `CONFIG SET save <policy>`; an empty policy switches it off.
async fn set_save_policy(connection: &mut Connection, policy: &str) -> Result<(), SaveError> {
    const COMMAND: &str = "CONFIG SET save";
    let done = connection.ask(&["CONFIG", "SET", "save", policy]).await;
    done.map(|_ok| ()).map_err(|e| refusal_of(COMMAND, e))
}

/// The error for a `command` about the save policy that has not worked.
fn refusal_of(command: &'static str, e: AskError) -> SaveError {
    match e {
        AskError::Refused(detail) => SaveError::PolicyRefused { command, detail },
        e @ AskError::Connection(_) => e.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::made_up::{self, Commands};
    use ironcache_env::{Clock as _, SystemEnv};

    /// What to do with a server that follows these `scripts`, and the commands that it has got so far.
    fn fake_server(scripts: Vec<Vec<Vec<u8>>>) -> (SaveTarget, Commands) {
        let (server, commands) = made_up::server(scripts);
        let target = SaveTarget {
            server,
            save_timeout: Duration::from_secs(20),
            stop: Stop::default(),
        };
        (target, commands)
    }

    fn line(reply: &str) -> Vec<u8> {
        format!("{reply}\r\n").into_bytes()
    }
    fn bulk(text: &str) -> Vec<u8> {
        format!("${}\r\n{text}\r\n", text.len()).into_bytes()
    }
    /// The answer to `INFO persistence`, shortened.
    fn info(enabled: u8) -> Vec<u8> {
        bulk(&format!(
            "# Persistence\r\nloading:0\r\npersistence_enabled:{enabled}\r\nsave:\r\n\r\n"
        ))
    }
    /// The answer to `CONFIG GET save`.
    fn policy(value: &str) -> Vec<u8> {
        [line("*2"), bulk("save"), bulk(value)].concat()
    }

    #[test]
    fn confirmed_when_lastsave_advances() {
        let (target, commands) =
            fake_server(vec![vec![info(1), line(":100"), line("+OK"), line(":200")]]);
        let out = LoopbackSaver.save_first(&target).expect("exchange ok");
        assert!(
            matches!(out, SaveOutcome::Confirmed { last_save: 200 }),
            "{out:?}"
        );
        // A plain SAVE: with HANDOFF the snapshot might be in RAM only.
        assert_eq!(
            *commands.lock().unwrap(),
            ["INFO persistence", "LASTSAVE", "SAVE", "LASTSAVE"]
        );
    }

    /// Older servers answer `SAVE` with `+OK` when they have no data_dir, so it is not even tried.
    #[test]
    fn a_server_without_a_data_dir_has_no_persistence() {
        let (target, commands) = fake_server(vec![vec![info(0)]]);
        let out = LoopbackSaver.save_first(&target).expect("exchange ok");
        assert!(matches!(out, SaveOutcome::NoPersistence { .. }), "{out:?}");
        assert_eq!(*commands.lock().unwrap(), ["INFO persistence"]);
    }

    /// A full disk is not "no persistence", which `--yes` would accept.
    #[test]
    fn a_save_that_fails_is_an_error() {
        let (target, _) = fake_server(vec![vec![
            info(1),
            line(":100"),
            line("-ERR shard 0 save failed: No space left on device"),
        ]]);
        let err = LoopbackSaver.save_first(&target).expect_err("must error");
        assert!(
            matches!(&err, SaveError::Failed(reason) if reason.contains("No space left")),
            "{err:?}"
        );
    }

    #[test]
    fn a_save_that_is_already_running_is_waited_for() {
        let busy = line("-ERR Background save already in progress");
        let (target, commands) = fake_server(vec![vec![
            info(1),
            line(":100"),
            busy.clone(),
            busy,
            line("+OK"),
            line(":200"),
        ]]);
        let out = LoopbackSaver.save_first(&target).expect("exchange ok");
        assert!(matches!(out, SaveOutcome::Confirmed { .. }), "{out:?}");
        assert_eq!(
            commands.lock().unwrap()[2..],
            ["SAVE", "SAVE", "SAVE", "LASTSAVE"]
        );
    }

    /// The server has just saved on its own, and the time of the last save is still the same after ours.
    #[test]
    fn a_second_save_within_a_second_is_repeated() {
        for (then, confirmed) in [(":201", true), (":200", false)] {
            let script = vec![
                info(1),
                line(":200"),
                line("+OK"),
                line(":200"),
                line("+OK"),
                line(then),
            ];
            let (target, commands) = fake_server(vec![script]);
            let env = SystemEnv::new();
            let start = env.now();
            let out = LoopbackSaver.save_first(&target);
            // Any earlier, it could be the same second again.
            let waited = env.now().saturating_duration_since(start);
            assert!(waited >= Duration::from_secs(1), "{waited:?}");
            let is_right = match &out {
                Ok(SaveOutcome::Confirmed { last_save }) => confirmed && *last_save == 201,
                Err(SaveError::NotAdvanced { before, after }) => {
                    !confirmed && (*before, *after) == (200, 200)
                }
                _ => false,
            };
            assert!(is_right, "{out:?}");
            assert_eq!(
                commands.lock().unwrap()[1..],
                ["LASTSAVE", "SAVE", "LASTSAVE", "SAVE", "LASTSAVE"]
            );
        }
    }

    /// A user who may not run INFO can still save.
    #[test]
    fn a_refused_info_does_not_matter() {
        let (target, _) = fake_server(vec![vec![
            line("-NOPERM no permissions to run the 'info' command"),
            line(":100"),
            line("+OK"),
            line(":200"),
        ]]);
        let out = LoopbackSaver.save_first(&target).expect("exchange ok");
        assert!(matches!(out, SaveOutcome::Confirmed { .. }), "{out:?}");
    }

    #[test]
    fn a_save_that_takes_too_long_is_an_error() {
        // The answer to SAVE never comes, and the connection stays open: another answer is awaited.
        let (mut target, _) =
            fake_server(vec![vec![info(1), line(":100"), Vec::new(), Vec::new()]]);
        target.save_timeout = Duration::from_millis(200);
        let err = LoopbackSaver.save_first(&target).expect_err("must error");
        assert!(err.to_string().contains("--save-timeout"), "{err}");
    }

    /// Meanwhile the clients can't write.
    #[test]
    fn nobody_has_to_wait_for_a_long_save() {
        let (target, _) = fake_server(vec![vec![info(1), line(":100"), Vec::new(), Vec::new()]]);
        let stop = target.stop.clone();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                stop.ask("SIGINT");
            });
            // The server would have 20 seconds.
            let err = LoopbackSaver.save_first(&target).expect_err("stopped");
            assert!(matches!(err, SaveError::Stopped), "{err:?}");
        });
    }

    #[test]
    fn it_logs_in_before_it_does_anything() {
        // From 0 to anything counts as advanced.
        let save = [info(1), line(":0"), line("+OK"), line(":50")];
        let script = [vec![line("+OK")], save.to_vec()].concat();
        let refused = vec![line("-WRONGPASS invalid password")];
        let (mut target, commands) = fake_server(vec![script, refused]);
        target.server.password = Some("s3cr3t".to_owned());
        let out = LoopbackSaver.save_first(&target).expect("ok");
        assert!(
            matches!(out, SaveOutcome::Confirmed { last_save: 50 }),
            "{out:?}"
        );
        assert_eq!(commands.lock().unwrap()[0], "AUTH s3cr3t");

        target.server.user = Some("saver".to_owned());
        let err = LoopbackSaver.save_first(&target).expect_err("no login");
        assert_eq!(err.to_string(), "WRONGPASS invalid password");
        assert_eq!(commands.lock().unwrap()[5..], ["AUTH saver s3cr3t"]);
    }

    #[test]
    fn a_server_that_is_not_there_is_an_error() {
        let (mut target, _) = fake_server(vec![]);
        // Nothing listening on this port.
        target.server.address = "127.0.0.1:1".to_owned();
        let err = LoopbackSaver
            .save_first(&target)
            .expect_err("connect must fail");
        let said = err.to_string();
        assert!(said.starts_with("no connection to 127.0.0.1:1: "), "{said}");
    }

    #[test]
    fn stop_saves_switches_the_policy_off_and_returns_it() {
        let (target, commands) = fake_server(vec![vec![policy("900 1"), line("+OK")]]);
        let was = LoopbackSaver.stop_saves(&target).expect("ok");
        assert_eq!(was.as_deref(), Some("900 1"));
        assert_eq!(
            *commands.lock().unwrap(),
            ["CONFIG GET save", "CONFIG SET save "]
        );
    }

    #[test]
    fn stop_saves_changes_nothing_when_there_is_no_policy() {
        let (target, commands) = fake_server(vec![vec![policy("")]]);
        assert_eq!(LoopbackSaver.stop_saves(&target).expect("ok"), None);
        assert_eq!(*commands.lock().unwrap(), ["CONFIG GET save"]);
    }

    #[test]
    fn a_server_that_keeps_its_policy_is_an_error() {
        let refusal = || line("-NOPERM no permissions to run the 'config' command");
        // It does not say what the policy is, it does not know the setting, or it does not change it.
        for script in [
            vec![vec![refusal()]],
            vec![vec![line("*0")]],
            vec![vec![policy("900 1"), refusal()], vec![policy("900 1")]],
        ] {
            let (target, _) = fake_server(script);
            let err = LoopbackSaver.stop_saves(&target).expect_err("refused");
            assert!(matches!(err, SaveError::PolicyRefused { .. }), "{err:?}");
        }
    }

    /// The server has switched its policy off, but we never hear of it: undo that before giving up.
    #[test]
    fn a_lost_answer_does_not_leave_the_server_without_its_policy() {
        let (target, commands) = fake_server(vec![
            vec![policy("900 1"), Vec::new()],
            vec![policy(""), line("+OK")],
        ]);
        let err = LoopbackSaver.stop_saves(&target).expect_err("no answer");
        let is_lost = matches!(err, SaveError::Server(AskError::Connection(_)));
        assert!(is_lost, "{err:?}");
        assert_eq!(
            *commands.lock().unwrap(),
            [
                "CONFIG GET save",
                "CONFIG SET save ",
                "CONFIG GET save",
                "CONFIG SET save 900 1"
            ]
        );
    }

    /// Whoever has a policy keeps it: by now it can be the new process that answers.
    #[test]
    fn resume_saves_leaves_a_server_alone_that_has_a_policy() {
        let (target, commands) = fake_server(vec![vec![policy("60 100")]]);
        LoopbackSaver.resume_saves(&target, "900 1").expect("ok");
        assert_eq!(*commands.lock().unwrap(), ["CONFIG GET save"]);
    }
}

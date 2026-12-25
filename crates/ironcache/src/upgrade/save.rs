// SPDX-License-Identifier: MIT OR Apache-2.0
//! SAVE-FIRST: the data-safety step of `ironcache upgrade` (the operator's core concern).
//!
//! Before swapping the binary and restarting, we make the running server's in-memory working set
//! durable so it survives the restart. We do this by connecting to the running server over RESP on
//! loopback and issuing a synchronous, fsync'd `SAVE` (the existing #58 persistence path: each shard
//! dumps its partition + the manifest commits before `+OK`). To KNOW the snapshot is current (not a
//! stale prior one) we read `LASTSAVE` before and after and confirm it ADVANCED (or, when the
//! pre-save value is `0`, that it became non-zero).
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
//! ## Credentials
//!
//! An optional `requirepass` is sent via `AUTH` as the FIRST command. The password comes from a file
//! (read by the caller) and is sent only over the loopback socket -- it is never placed in argv or
//! logged. We treat a connect/auth/protocol failure as a hard [`SaveError`] (we will not swap over a
//! server we could not even talk to).
//!
//! ## Determinism seam
//!
//! The connect/IO timeout is driven through the `ironcache-runtime` timer seam (the sanctioned timer
//! boundary, like `persist.rs`), never wall-clock; no `std::time::Instant`/`SystemTime` is read here.

use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// How long reading and changing the save policy may take (connect + AUTH + the commands).
const POLICY_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);

/// A typed SAVE-first failure (no stringly-typed errors). Distinct from the "no persistence
/// configured" case, which is an [`SaveOutcome`], not an error: a `SaveError` means we could not
/// reason about data safety at all (connect/auth/protocol), which is fatal regardless of `--yes`.
#[derive(Debug, thiserror::Error)]
pub enum SaveError {
    /// Could not connect to the running server on the RESP address.
    #[error("connecting to the running server at {addr}: {detail}")]
    Connect {
        /// The RESP address.
        addr: String,
        /// Why the connect failed.
        detail: String,
    },
    /// An IO error during the exchange (write/read on the socket).
    #[error("RESP IO during SAVE-first: {0}")]
    Io(String),
    /// The server rejected `AUTH` (wrong/missing password).
    #[error("AUTH failed during SAVE-first: {0}")]
    Auth(String),
    /// A reply was not the RESP shape we expected.
    #[error("unexpected RESP reply during SAVE-first ({context}): {detail}")]
    Protocol {
        /// Which step produced it.
        context: String,
        /// The unexpected reply (lossy).
        detail: String,
    },
    /// The whole exchange exceeded its time limit.
    #[error(
        "the running server did not answer within {0:?} (with --save-timeout a save may take longer)"
    )]
    Timeout(Duration),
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

/// What the SAVE-first step needs: the RESP `host:port` and an optional loopback password.
#[derive(Debug, Clone)]
pub struct SaveTarget {
    /// The RESP `host:port` of the running server.
    pub resp_addr: String,
    /// An optional `requirepass` (sent only over loopback, never logged).
    pub auth: Option<String>,
    /// How long the whole SAVE-first exchange (connect + AUTH + INFO + LASTSAVE + SAVE + LASTSAVE) may
    /// take. A real `SAVE` blocks for the dump; this is bounded so a wedged server does not hang the
    /// upgrade indefinitely (the operator can re-run).
    pub save_timeout: Duration,
}

/// The SAVE-first seam, so the orchestrator's data-safety step is unit-testable with a mock (a real
/// loopback SAVE needs a live server). v1 ships [`LoopbackSaver`]; the #388 lossless write-freeze
/// will introduce a `WriteFreezeSaver` behind the same trait.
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

/// The v1 saver: `SAVE`, confirmed by `LASTSAVE`, and `CONFIG SET save` over a loopback connection.
pub struct LoopbackSaver;

impl Saver for LoopbackSaver {
    fn save_first(&self, target: &SaveTarget) -> Result<SaveOutcome, SaveError> {
        bounded(
            target.save_timeout,
            save_exchange(&target.resp_addr, target.auth.as_deref()),
        )
    }

    fn stop_saves(&self, target: &SaveTarget) -> Result<Option<String>, SaveError> {
        let mut policy = None;
        let stopped = bounded(
            POLICY_EXCHANGE_TIMEOUT,
            stop_exchange(&target.resp_addr, target.auth.as_deref(), &mut policy),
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
        bounded(
            POLICY_EXCHANGE_TIMEOUT,
            resume_exchange(&target.resp_addr, target.auth.as_deref(), policy),
        )
    }
}

/// Run `exchange` on a throwaway current-thread tokio runtime (this is the short-lived CLI process;
/// no shard executor is involved) and give up after `limit`, measured by the runtime timer seam.
fn bounded<T>(
    limit: Duration,
    exchange: impl Future<Output = Result<T, SaveError>>,
) -> Result<T, SaveError> {
    use ironcache_runtime::Runtime as _;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| SaveError::Io(format!("building the SAVE-first runtime: {e}")))?;
    rt.block_on(async {
        let clock = ironcache_runtime::TokioRuntime::new();
        tokio::select! {
            biased;
            result = exchange => result,
            () = clock.timer(limit) => Err(SaveError::Timeout(limit)),
        }
    })
}

/// Connect to the running server, and `AUTH` if there is a password.
async fn connect(
    resp_addr: &str,
    password: Option<&str>,
) -> Result<tokio::net::TcpStream, SaveError> {
    let mut stream = tokio::net::TcpStream::connect(resp_addr)
        .await
        .map_err(|e| SaveError::Connect {
            addr: resp_addr.to_owned(),
            detail: e.to_string(),
        })?;

    // AUTH first (if a password was supplied). The password rides only the loopback socket; it is
    // never logged or placed in argv.
    if let Some(pw) = password {
        write_command(&mut stream, &[b"AUTH", pw.as_bytes()]).await?;
        let reply = read_reply(&mut stream).await?;
        match reply {
            Reply::Simple(s) if s.eq_ignore_ascii_case("OK") => {}
            Reply::Error(e) => return Err(SaveError::Auth(e)),
            other => {
                return Err(SaveError::Protocol {
                    context: "AUTH".to_owned(),
                    detail: other.to_string(),
                });
            }
        }
    }

    Ok(stream)
}

/// How long to wait before the next `SAVE` when the server is still busy with another one.
const ANOTHER_SAVE_POLL: Duration = Duration::from_millis(100);

/// The conversation that makes the snapshot current: `INFO`, `LASTSAVE`, `SAVE`, `LASTSAVE`.
async fn save_exchange(resp_addr: &str, password: Option<&str>) -> Result<SaveOutcome, SaveError> {
    let mut stream = connect(resp_addr, password).await?;

    // Ask first: an older server without a data_dir answers `SAVE` with `+OK` and does nothing.
    if has_no_data_dir(&mut stream).await? {
        return Ok(SaveOutcome::NoPersistence {
            reason: "the server has no data_dir".to_owned(),
        });
    }

    // LASTSAVE before, to detect advancement.
    let before = lastsave(&mut stream).await?;

    // SAVE (blocking, fsync'd) into the data_dir; not `SAVE HANDOFF`, see the module docs.
    loop {
        write_command(&mut stream, &[b"SAVE"]).await?;
        match read_reply(&mut stream).await? {
            Reply::Simple(s) if s.eq_ignore_ascii_case("OK") => break,
            // Another save is running, for the save policy for example. It may have begun before the last
            // writes, so it is not enough. `save_timeout` ends the wait.
            Reply::Error(reason) if reason.contains("save already in progress") => {
                tokio::time::sleep(ANOTHER_SAVE_POLL).await;
            }
            Reply::Error(reason) => return Err(SaveError::Failed(reason)),
            other => {
                return Err(SaveError::Protocol {
                    context: "SAVE".to_owned(),
                    detail: other.to_string(),
                });
            }
        }
    }

    // LASTSAVE after; confirm it advanced (or moved off 0).
    let after = lastsave(&mut stream).await?;
    if after > before || (before == 0 && after != 0) {
        Ok(SaveOutcome::Confirmed { last_save: after })
    } else {
        Err(SaveError::NotAdvanced { before, after })
    }
}

/// Whether the server says that it has no `data_dir`.
async fn has_no_data_dir(stream: &mut tokio::net::TcpStream) -> Result<bool, SaveError> {
    write_command(stream, &[b"INFO", b"persistence"]).await?;
    Ok(match read_reply(stream).await? {
        Reply::Bulk(info) => info.lines().any(|line| line == "persistence_enabled:0"),
        // Nothing we can use (the user may not be allowed to run INFO): `SAVE` will tell.
        _ => false,
    })
}

/// Switch the save policy off. `policy` gets the one that is in force as soon as we know it, so that
/// the caller can put it back if we fail after that. It stays `None` if there is no policy.
async fn stop_exchange(
    resp_addr: &str,
    password: Option<&str>,
    policy: &mut Option<String>,
) -> Result<(), SaveError> {
    let mut stream = connect(resp_addr, password).await?;
    let current = save_policy(&mut stream).await?;
    if current.is_empty() {
        return Ok(());
    }
    *policy = Some(current);
    set_save_policy(&mut stream, "").await
}

/// Put `policy` back, unless the server has one.
async fn resume_exchange(
    resp_addr: &str,
    password: Option<&str>,
    policy: &str,
) -> Result<(), SaveError> {
    let mut stream = connect(resp_addr, password).await?;
    if save_policy(&mut stream).await?.is_empty() {
        set_save_policy(&mut stream, policy).await?;
    }
    Ok(())
}

/// `CONFIG GET save`: the save policy (`"900 1"`), empty if the server saves only when it is told to.
async fn save_policy(stream: &mut tokio::net::TcpStream) -> Result<String, SaveError> {
    const COMMAND: &str = "CONFIG GET save";
    write_command(stream, &[b"CONFIG", b"GET", b"save"]).await?;
    let reply = match read_reply(stream).await? {
        // The name of the setting, then its value.
        Reply::Array(2) => {
            read_reply(stream).await?;
            read_reply(stream).await?
        }
        Reply::Array(0) => Reply::Error("it does not know this setting".to_owned()),
        other => other,
    };
    match reply {
        Reply::Bulk(policy) => Ok(policy),
        Reply::Error(detail) => Err(SaveError::PolicyRefused {
            command: COMMAND,
            detail,
        }),
        other => Err(SaveError::Protocol {
            context: COMMAND.to_owned(),
            detail: other.to_string(),
        }),
    }
}

/// `CONFIG SET save <policy>`; an empty policy switches it off.
async fn set_save_policy(
    stream: &mut tokio::net::TcpStream,
    policy: &str,
) -> Result<(), SaveError> {
    const COMMAND: &str = "CONFIG SET save";
    write_command(stream, &[b"CONFIG", b"SET", b"save", policy.as_bytes()]).await?;
    match read_reply(stream).await? {
        Reply::Simple(s) if s.eq_ignore_ascii_case("OK") => Ok(()),
        Reply::Error(detail) => Err(SaveError::PolicyRefused {
            command: COMMAND,
            detail,
        }),
        other => Err(SaveError::Protocol {
            context: COMMAND.to_owned(),
            detail: other.to_string(),
        }),
    }
}

/// Issue `LASTSAVE` and parse its integer reply (the unix-seconds of the last successful save).
async fn lastsave(stream: &mut tokio::net::TcpStream) -> Result<i64, SaveError> {
    write_command(stream, &[b"LASTSAVE"]).await?;
    match read_reply(stream).await? {
        Reply::Integer(n) => Ok(n),
        Reply::Error(e) => Err(SaveError::Protocol {
            context: "LASTSAVE".to_owned(),
            detail: e,
        }),
        other => Err(SaveError::Protocol {
            context: "LASTSAVE".to_owned(),
            detail: other.to_string(),
        }),
    }
}

/// Encode `args` as a RESP2 command array and write it. Small, self-contained encoder (the codebase
/// already hand-builds RESP in `cmd_cli`); we only need the request side.
async fn write_command(
    stream: &mut tokio::net::TcpStream,
    args: &[&[u8]],
) -> Result<(), SaveError> {
    let mut buf = Vec::with_capacity(32);
    buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        buf.extend_from_slice(a);
        buf.extend_from_slice(b"\r\n");
    }
    stream
        .write_all(&buf)
        .await
        .map_err(|e| SaveError::Io(e.to_string()))?;
    stream
        .flush()
        .await
        .map_err(|e| SaveError::Io(e.to_string()))
}

/// The minimal RESP reply shapes SAVE-first needs. One that does not fit its command is surfaced as a
/// protocol error by the caller.
#[derive(Debug)]
enum Reply {
    /// `+<text>\r\n`
    Simple(String),
    /// `-<text>\r\n`
    Error(String),
    /// `:<int>\r\n`
    Integer(i64),
    /// `$<len>\r\n<bytes>\r\n`
    Bulk(String),
    /// `*<count>\r\n`. The items follow, each as a reply of its own.
    Array(i64),
    /// Any other leading byte, captured for the error message.
    Other(u8),
}

impl std::fmt::Display for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Reply::Simple(s) => write!(f, "+{s}"),
            Reply::Error(e) => write!(f, "-{e}"),
            Reply::Integer(n) => write!(f, ":{n}"),
            Reply::Bulk(s) => write!(f, "the string {s:?}"),
            Reply::Array(n) => write!(f, "an array of {n}"),
            // Render the unexpected RESP leading byte (the captured field) so that it is diagnosable.
            Reply::Other(b) => write!(f, "unexpected RESP type byte '{}'", *b as char),
        }
    }
}

/// Read ONE RESP reply (of an array only the header, see [`Reply::Array`]). Reads byte-by-byte until
/// the terminating CRLF of the first line, then the body of a bulk string. A connection close
/// mid-reply is an IO error.
async fn read_reply(stream: &mut tokio::net::TcpStream) -> Result<Reply, SaveError> {
    let first = read_one(stream).await?;
    let line = read_line(stream).await?;
    match first {
        b'+' => Ok(Reply::Simple(line)),
        b'-' => Ok(Reply::Error(line)),
        b':' => number(&line).map(Reply::Integer),
        b'*' => number(&line).map(Reply::Array),
        b'$' => match usize::try_from(number(&line)?) {
            Ok(len) if len <= MAX_BULK => {
                let mut body = vec![0u8; len + 2]; // + CRLF
                stream
                    .read_exact(&mut body)
                    .await
                    .map_err(|e| SaveError::Io(e.to_string()))?;
                body.truncate(len);
                Ok(Reply::Bulk(String::from_utf8_lossy(&body).into_owned()))
            }
            // Null (-1), or far more than any answer we ask for.
            _ => Ok(Reply::Other(first)),
        },
        other => Ok(Reply::Other(other)),
    }
}

/// The longest bulk string we accept. `INFO persistence` is a few hundred bytes.
const MAX_BULK: usize = 1024 * 1024;

/// The number in the first line of a reply.
fn number(line: &str) -> Result<i64, SaveError> {
    line.trim().parse().map_err(|_| SaveError::Protocol {
        context: "the number in a reply".to_owned(),
        detail: line.to_owned(),
    })
}

/// Read one byte, mapping EOF to an IO error (a closed connection mid-reply).
async fn read_one(stream: &mut tokio::net::TcpStream) -> Result<u8, SaveError> {
    let mut b = [0u8; 1];
    let n = stream
        .read(&mut b)
        .await
        .map_err(|e| SaveError::Io(e.to_string()))?;
    if n == 0 {
        return Err(SaveError::Io("connection closed mid-reply".to_owned()));
    }
    Ok(b[0])
}

/// Read up to and including the line's terminating `\r\n`, returning the line WITHOUT the CRLF. A
/// bounded read (a single RESP status/integer line is tiny); a stray lone `\n` is tolerated.
async fn read_line(stream: &mut tokio::net::TcpStream) -> Result<String, SaveError> {
    let mut out = Vec::with_capacity(32);
    loop {
        let b = read_one(stream).await?;
        if b == b'\n' {
            break;
        }
        if b == b'\r' {
            // Expect the following '\n'; consume it.
            let nl = read_one(stream).await?;
            if nl == b'\n' {
                break;
            }
            // A bare '\r' not followed by '\n': keep both bytes and continue (very defensive).
            out.push(b'\r');
            out.push(nl);
            continue;
        }
        out.push(b);
        if out.len() > 4096 {
            return Err(SaveError::Io("reply line exceeded 4 KiB".to_owned()));
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write as _};
    use std::sync::{Arc, Mutex};

    /// A scripted server on a thread of its own: it takes one connection per script, answers every
    /// command with the next reply, and hangs up after the last one. An empty reply is an answer that
    /// gets lost. Returns where it listens, and the commands it has got so far.
    fn fake_server(scripts: Vec<Vec<Vec<u8>>>) -> (SaveTarget, Arc<Mutex<Vec<String>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let target = SaveTarget {
            resp_addr: listener.local_addr().unwrap().to_string(),
            auth: None,
            save_timeout: Duration::from_secs(20),
        };
        let commands = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&commands);
        std::thread::spawn(move || {
            for script in scripts {
                let (mut sock, _) = listener.accept().unwrap();
                let mut from = BufReader::new(sock.try_clone().unwrap());
                for reply in script {
                    log.lock().unwrap().push(read_command(&mut from));
                    sock.write_all(&reply).unwrap();
                }
            }
        });
        (target, commands)
    }

    /// Read one command, its words joined by spaces.
    fn read_command(from: &mut impl BufRead) -> String {
        fn header(from: &mut impl BufRead, kind: char) -> usize {
            let mut line = String::new();
            from.read_line(&mut line).unwrap();
            line.trim_end().strip_prefix(kind).unwrap().parse().unwrap()
        }
        let words: Vec<String> = (0..header(from, '*'))
            .map(|_| {
                let mut word = vec![0u8; header(from, '$') + 2]; // + CRLF
                from.read_exact(&mut word).unwrap();
                word.truncate(word.len() - 2);
                String::from_utf8(word).unwrap()
            })
            .collect();
        words.join(" ")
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

    #[test]
    fn not_advanced_is_an_error() {
        let (target, _) = fake_server(vec![vec![info(1), line(":200"), line("+OK"), line(":200")]]);
        let err = LoopbackSaver.save_first(&target).expect_err("must error");
        assert!(
            matches!(
                err,
                SaveError::NotAdvanced {
                    before: 200,
                    after: 200
                }
            ),
            "{err:?}"
        );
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

    #[test]
    fn auth_is_sent_and_failure_is_typed() {
        let (mut target, commands) = fake_server(vec![vec![line("-WRONGPASS invalid password")]]);
        target.auth = Some("bad".to_owned());
        let err = LoopbackSaver.save_first(&target).expect_err("auth failure");
        assert!(matches!(err, SaveError::Auth(_)), "{err:?}");
        assert_eq!(*commands.lock().unwrap(), ["AUTH bad"]);
    }

    #[test]
    fn auth_ok_then_confirmed() {
        // From 0 to anything counts as advanced.
        let (mut target, _) = fake_server(vec![vec![
            line("+OK"),
            info(1),
            line(":0"),
            line("+OK"),
            line(":50"),
        ]]);
        target.auth = Some("s3cr3t".to_owned());
        let out = LoopbackSaver.save_first(&target).expect("ok");
        assert!(
            matches!(out, SaveOutcome::Confirmed { last_save: 50 }),
            "{out:?}"
        );
    }

    #[test]
    fn connect_failure_is_typed() {
        // Nothing listening on this port.
        let target = SaveTarget {
            resp_addr: "127.0.0.1:1".to_owned(),
            auth: None,
            save_timeout: Duration::from_secs(20),
        };
        let err = LoopbackSaver
            .save_first(&target)
            .expect_err("connect must fail");
        assert!(matches!(err, SaveError::Connect { .. }), "{err:?}");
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
        assert!(matches!(err, SaveError::Io(_)), "{err:?}");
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

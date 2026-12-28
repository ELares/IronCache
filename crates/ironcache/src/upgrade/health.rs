// SPDX-License-Identifier: MIT OR Apache-2.0
//! The HEALTH-GATE seam for `ironcache upgrade` (docs/design/UPGRADE.md "Post-swap stabilization
//! probe").
//!
//! After the restart, the new server must clear a bar before the `.old` slot is considered safely
//! superseded; a miss triggers auto-rollback. The [`LoopbackProbe`] confirms, within the budget:
//!
//! 1. RESTART HAPPENED (no false positive): the scraped `ironcache_uptime_seconds` must be STRICTLY
//!    LESS than what the old process would show by now, which is the pre-restart baseline `U0`
//!    (captured before `systemctl restart`) plus the time that the gate has been waiting. On-disk
//!    `--version` + `/readyz` + `PING` alone CANNOT prove the new binary is the running process: if
//!    `systemctl restart` no-ops, or a stale/old process still holds the port, `/readyz` + `PING`
//!    answer from the OLD server while the on-disk `--version` reads the NEW bytes -- the gate would
//!    pass while old code serves. This is one extra GET on the same `/metrics` endpoint; no engine
//!    change.
//! 2. STABILIZATION (no crash-loop greenlight): the gate does not return on the FIRST passing poll.
//!    It requires SUSTAINED health -- the scraped uptime must reach `>= STABILIZATION_WINDOW` (a
//!    binary that passes once then crash-loops never lets uptime cross the window, because each
//!    restart resets uptime toward 0).
//! 3. READINESS: `GET /readyz` returns `200` (strict status-line parse). `/readyz` is load-gated (it
//!    is `200` only once every shard's load-on-boot has returned), so a `200` confirms the snapshot
//!    RELOADED -- the "working set reattached" condition UPGRADE.md wants (the v1 reattach is the
//!    persistence reload of the SAVE-first snapshot; the #62 mmap warm-restart is deferred). A
//!    replica is not ready before it has copied everything from its primary, too. How long that
//!    takes says nothing about the new version, so the gate does not wait for it ([`READYZ`]).
//! 4. LIVENESS: `PING -> +PONG` over RESP confirms the server is actually accepting connections and
//!    answering commands, not merely that the ops port is up.
//! 5. VERSION: the on-disk `<target> --version` equals the EXPECTED target version. The running
//!    server's INFO `ironcache_version` is `CARGO_PKG_VERSION` (pinned `0.0.0` in dev/lock builds),
//!    NOT the stamped build version, so it is NOT a reliable over-the-wire version signal; the
//!    authoritative version check is the on-disk binary's `--version`. The uptime-reset check (1) is
//!    what ties that on-disk binary to the RUNNING process.

use std::path::PathBuf;
use std::time::Duration;

use ironcache_env::{Clock as _, SystemEnv};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::client::{Connection, Server};

/// How long to wait between health polls. Short enough to catch a fast-booting server promptly,
/// long enough not to hammer the endpoint.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// How long one question may take, with the connection (so a single hung connect does not eat the
/// whole budget).
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);

/// The STABILIZATION window (UPGRADE.md default): the restarted server must stay up + healthy until
/// its scraped uptime reaches at least this many seconds before the gate returns Ok. Guards against a
/// binary that passes one poll then crash-loops (each restart resets uptime toward 0, so it never
/// crosses the window).
pub const STABILIZATION_WINDOW: Duration = Duration::from_secs(5);

/// Whether the server is ready, except that a replica may still be copying its primary. A server that
/// does not know this difference ignores what comes after the question mark.
const READYZ: &str = "/readyz?exclude=copy";

/// What the health gate probes: the ops `/readyz`+`/metrics` address, the server (for `PING`), the
/// on-disk binary path (for the `--version` check), the expected version, and the pre-restart uptime
/// baseline `U0`.
#[derive(Debug, Clone)]
pub struct HealthTarget {
    /// `host:port` of the ops endpoint serving `/readyz` + `/metrics`.
    pub readyz_addr: String,
    /// Where it serves clients, for the `PING` liveness check.
    pub server: Server,
    /// The on-disk binary now installed at the target path, whose `--version` must equal
    /// [`Self::expected_version`].
    pub binary: PathBuf,
    /// The exact version the upgrade targeted (from the new binary's `--version` pre-swap).
    pub expected_version: String,
    /// The pre-restart `ironcache_uptime_seconds` baseline (scraped BEFORE `systemctl restart`).
    /// `None` when no baseline was available (no metrics endpoint then); then, and for 0, nothing says
    /// that the restart has happened. Otherwise the uptime has to be less than that of the old process
    /// would be by now, so a no-op restart / stale process fails the gate.
    pub baseline_uptime: Option<u64>,
}

/// A typed probe failure. The orchestrator stringifies it into the health-gate reason; rollback
/// keys off whether the gate passed, not the variant.
#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    /// The gate did not pass within the budget; `reason` says which condition last failed.
    #[error("not healthy within the budget: {reason}")]
    NotHealthy {
        /// The last-observed failing condition (readyz status, ping result, version, or
        /// restart-not-detected / not-yet-stable).
        reason: String,
    },
}

/// The post-swap health gate. An implementation returns `Ok(())` only when the new server is fully
/// healthy on the expected version (and actually restarted + stabilized) within `budget`; tests
/// inject a mock.
pub trait HealthProbe {
    /// PRE-FLIGHT the `/readyz` endpoint BEFORE the swap (review fix #3): confirm that a server answers
    /// for `/readyz` at `readyz_addr`, ready or not, so the health gate can actually run. If nothing is
    /// listening (a unit that does not expose `--metrics-addr`), or something else (the port for the
    /// clients), fail EARLY with an actionable error rather than swapping and then auto-rolling-back a
    /// healthy binary on a gate that could never have passed.
    ///
    /// # Errors
    ///
    /// Returns [`ProbeError::NotHealthy`] when there is no `/readyz` at this address.
    fn preflight(&self, readyz_addr: &str) -> Result<(), ProbeError>;

    /// Scrape the pre-restart `ironcache_uptime_seconds` baseline `U0` from `/metrics` (review fix
    /// #2). `None` when the metric is unavailable; the gate then only requires a small post-restart
    /// uptime.
    fn baseline_uptime(&self, readyz_addr: &str) -> Option<u64>;

    /// The FULL gate: restart-detected + stabilized + readiness + liveness + EXACT version match,
    /// within `budget`.
    ///
    /// # Errors
    ///
    /// Returns [`ProbeError::NotHealthy`] if the gate is not cleared in time.
    fn gate(&self, target: &HealthTarget, budget: Duration) -> Result<(), ProbeError>;

    /// A readiness+liveness gate WITHOUT the exact-version check, for the rollback re-probe when the
    /// prior version is unknown (we only need to confirm the restored binary came back up). Still
    /// requires the restart-detected + stabilization conditions.
    ///
    /// # Errors
    ///
    /// Returns [`ProbeError::NotHealthy`] if readiness+liveness is not reached in time.
    fn gate_ready_only(&self, target: &HealthTarget, budget: Duration) -> Result<(), ProbeError>;
}

/// Poll `/metrics` (uptime) + `/readyz` + `PING` + on-disk `--version`.
pub struct LoopbackProbe;

impl HealthProbe for LoopbackProbe {
    fn preflight(&self, readyz_addr: &str) -> Result<(), ProbeError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| ProbeError::NotHealthy {
                reason: format!("could not build the preflight runtime: {e}"),
            })?;
        let looked = rt.block_on(attempt(READYZ, async {
            match ask_readyz(readyz_addr).await? {
                (Some(200 | 503), _) => Ok(()),
                (_, line) => Err(format!("this is no answer for /readyz: {line:?}")),
            }
        }));
        looked.map_err(|reason| ProbeError::NotHealthy { reason })
    }

    fn baseline_uptime(&self, readyz_addr: &str) -> Option<u64> {
        scrape_uptime(readyz_addr)
    }

    fn gate(&self, target: &HealthTarget, budget: Duration) -> Result<(), ProbeError> {
        run_gate(target, budget, true)
    }

    fn gate_ready_only(&self, target: &HealthTarget, budget: Duration) -> Result<(), ProbeError> {
        run_gate(target, budget, false)
    }
}

/// Scrape `ironcache_uptime_seconds` from the `/metrics` endpoint at `readyz_addr`, returning the
/// value or `None` when the endpoint is unreachable / the metric is absent. Used by the orchestrator
/// to capture the pre-restart baseline `U0` BEFORE issuing `systemctl restart`. Runs on a throwaway
/// current-thread runtime (this is the short-lived CLI).
#[must_use]
pub fn scrape_uptime(readyz_addr: &str) -> Option<u64> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    rt.block_on(uptime(readyz_addr)).ok()
}

/// Drive the polling gate on a throwaway current-thread runtime. `check_version` gates the exact
/// `--version` match (the rollback ready-only re-probe passes `false`).
fn run_gate(
    target: &HealthTarget,
    budget: Duration,
    check_version: bool,
) -> Result<(), ProbeError> {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            return Err(ProbeError::NotHealthy {
                reason: format!("could not build the probe runtime: {e}"),
            });
        }
    };
    rt.block_on(poll_until_healthy(target, budget, check_version))
}

/// Poll until the server is restarted + stabilized + ready + live (+ version) or the budget elapses.
/// Returns the LAST failing reason on timeout.
async fn poll_until_healthy(
    target: &HealthTarget,
    budget: Duration,
    check_version: bool,
) -> Result<(), ProbeError> {
    let env = SystemEnv::new();
    let start = env.now();

    // The version check is on-disk + constant across polls, so evaluate it ONCE up front; a mismatch
    // never resolves by waiting, so fail fast rather than burning the whole budget.
    if check_version {
        if let Err(reason) = check_disk_version(target) {
            return Err(ProbeError::NotHealthy { reason });
        }
    }

    let baseline = target.baseline_uptime.unwrap_or(0);
    let window_secs = STABILIZATION_WINDOW.as_secs();
    loop {
        // If the old process is still there, this is what it shows at least. (It may show more, because
        // it is asked a moment later.)
        let waited = env.now().saturating_duration_since(start);
        let old = baseline.saturating_add(waited.as_secs());
        let last_reason = match probe_once(target).await {
            Ok(uptime) => {
                // (1) restart-detected: a no-op restart / stale process -> fail.
                if baseline > 0 && uptime >= old {
                    format!(
                        "restart not detected: scraped uptime {uptime}s >= {old}s, which the old \
                         process has by now (the old/stale process is still serving)"
                    )
                } else if uptime < window_secs {
                    // (2) stabilization: keep polling until uptime crosses the window. A crash-loop
                    // keeps resetting uptime toward 0, so it never crosses -> times out -> rollback.
                    format!(
                        "not yet stable: uptime {uptime}s < stabilization window {window_secs}s"
                    )
                } else {
                    // Restarted AND stable AND (readyz+ping passed inside probe_once) -> healthy.
                    return Ok(());
                }
            }
            Err(reason) => reason,
        };
        if env.now().saturating_duration_since(start) >= budget {
            return Err(ProbeError::NotHealthy {
                reason: format!("timed out after {budget:?}; last: {last_reason}"),
            });
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// The on-disk binary at `target.binary` must report exactly `target.expected_version`. Returns
/// `Err(reason)` on a mismatch or an unrunnable binary.
fn check_disk_version(target: &HealthTarget) -> Result<(), String> {
    match super::verify::probe_binary_version(&target.binary) {
        Ok(v) if v == target.expected_version => Ok(()),
        Ok(v) => Err(format!(
            "version mismatch: installed binary reports {v}, expected {}",
            target.expected_version
        )),
        Err(e) => Err(format!(
            "could not read the installed binary's version: {e}"
        )),
    }
}

/// One round of `/readyz` + `PING` + `/metrics` uptime, each under [`ATTEMPT_TIMEOUT`]. Returns
/// `Ok(uptime_secs)` (the scraped uptime, for the caller's restart-detected + stabilization checks)
/// only when `/readyz` is 200 AND `PING` answers `+PONG` AND uptime scrapes; otherwise the failing
/// reason.
async fn probe_once(target: &HealthTarget) -> Result<u64, String> {
    attempt("/readyz", http_readyz(&target.readyz_addr)).await?;
    attempt("PING", ping(&target.server)).await?;
    uptime(&target.readyz_addr).await
}

/// Ask this, and give up after [`ATTEMPT_TIMEOUT`].
async fn attempt<T>(
    what: &str,
    question: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    let answer = tokio::time::timeout(ATTEMPT_TIMEOUT, question).await;
    answer.unwrap_or_else(|_late| Err(format!("{what} attempt timed out")))
}

/// How long the server has been running, in seconds.
async fn uptime(addr: &str) -> Result<u64, String> {
    attempt("/metrics", http_metrics_uptime(addr)).await
}

/// `GET /readyz` and require a `200` status. Any connect/IO error or non-200 is a failing reason.
async fn http_readyz(addr: &str) -> Result<(), String> {
    match ask_readyz(addr).await? {
        (Some(200), _) => Ok(()),
        (_, line) => Err(format!("/readyz not ready (status line: {line:?})")),
    }
}

/// `GET /readyz`: the status code, if this is an answer of an HTTP server, and the first line, or as much
/// of it as is good for a message.
async fn ask_readyz(addr: &str) -> Result<(Option<u16>, String), String> {
    let raw = http_get(addr, READYZ).await?;
    let text = String::from_utf8_lossy(&raw);
    let line: String = text
        .lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(80)
        .collect();
    Ok((status_code(&line), line))
}

/// Parse the numeric status code from an HTTP status line `HTTP/x.y <code> <reason>`: split on
/// whitespace and parse the SECOND token. Returns `None` if the line is malformed. Strict: the
/// previous `contains(" 200 ")` would match a `200` appearing anywhere (a header value, a body
/// substring); this only accepts a well-formed status line whose code token is `200`.
fn status_code(status_line: &str) -> Option<u16> {
    let mut parts = status_line.split_whitespace();
    let proto = parts.next()?;
    if !proto.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse::<u16>().ok()
}

/// `GET /metrics` and extract `ironcache_uptime_seconds`. The Prometheus exposition renders it as a
/// line `ironcache_uptime_seconds <secs>`; we find that line and parse the value. A missing endpoint
/// / metric is an `Err` (used by the gate; `scrape_uptime` maps it to `None`).
async fn http_metrics_uptime(addr: &str) -> Result<u64, String> {
    let raw = http_get(addr, "/metrics").await?;
    let text = String::from_utf8_lossy(&raw);
    for line in text.lines() {
        // The metric line is `ironcache_uptime_seconds <value>` (no labels on this gauge). Skip the
        // `# HELP` / `# TYPE` comment lines, which also contain the metric name.
        if line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("ironcache_uptime_seconds") {
            let val = rest.trim();
            if let Ok(secs) = val.parse::<u64>() {
                return Ok(secs);
            }
        }
    }
    Err("/metrics did not report ironcache_uptime_seconds".to_owned())
}

/// Issue a bounded `GET <path>` over HTTP/1.1 and return the raw response bytes (status line +
/// headers + body, up to a cap). Connection-close, one request per connection.
async fn http_get(addr: &str, path: &str) -> Result<Vec<u8>, String> {
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| format!("{path} connect to {addr} failed: {e}"))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("{path} write failed: {e}"))?;
    let mut raw = Vec::with_capacity(2048);
    let mut chunk = [0u8; 2048];
    loop {
        let n = stream
            .read(&mut chunk)
            .await
            .map_err(|e| format!("{path} read failed: {e}"))?;
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&chunk[..n]);
        // Bound the read: the metrics body is a few KiB; cap so a hostile endpoint cannot stream
        // unbounded. 256 KiB is far above any real /metrics or /readyz response.
        if raw.len() > 256 * 1024 {
            break;
        }
    }
    Ok(raw)
}

/// Log in, then `PING`, and require `+PONG`.
async fn ping(server: &Server) -> Result<(), String> {
    let answer = async { Connection::open(server).await?.ask(&["PING"]).await };
    match answer.await {
        Ok(answer) if answer == "PONG" => Ok(()),
        Ok(other) => Err(format!("PING did not return PONG, but {other:?}")),
        Err(e) => Err(format!("PING: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use tokio::net::TcpListener;

    /// A mock probe demonstrating the trait is cleanly mockable; the orchestration tests in `mod`
    /// use their own scripted version.
    struct ScriptedProbe {
        outcomes: RefCell<Vec<Result<(), String>>>,
    }
    impl HealthProbe for ScriptedProbe {
        fn preflight(&self, _addr: &str) -> Result<(), ProbeError> {
            Ok(())
        }
        fn baseline_uptime(&self, _addr: &str) -> Option<u64> {
            None
        }
        fn gate(&self, _t: &HealthTarget, _b: Duration) -> Result<(), ProbeError> {
            match self.outcomes.borrow_mut().remove(0) {
                Ok(()) => Ok(()),
                Err(r) => Err(ProbeError::NotHealthy { reason: r }),
            }
        }
        fn gate_ready_only(&self, t: &HealthTarget, b: Duration) -> Result<(), ProbeError> {
            self.gate(t, b)
        }
    }

    fn target(readyz: &str, resp: &str) -> HealthTarget {
        HealthTarget {
            readyz_addr: readyz.to_owned(),
            server: Server::at(resp),
            binary: PathBuf::from("/nonexistent"),
            expected_version: "9.9.9".to_owned(),
            baseline_uptime: None,
        }
    }

    /// A fake ops server that answers `/readyz` and `/metrics` (with a scripted uptime sequence) and
    /// a RESP `PING`. Each accepted connection serves one request. `uptimes` is consumed per
    /// `/metrics` scrape (the last value repeats once exhausted). It is a replica that is still
    /// copying its primary, so it has the `readyz_status` only for whoever does not ask for the copy.
    fn spawn_ops_server(
        readyz_status: &'static str,
        uptimes: Vec<u64>,
    ) -> (String, std::sync::Arc<tokio::sync::Mutex<Vec<u64>>>) {
        let uptimes = std::sync::Arc::new(tokio::sync::Mutex::new(uptimes));
        let up2 = std::sync::Arc::clone(&uptimes);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap().to_string()).unwrap();
                loop {
                    let (mut s, _) = listener.accept().await.unwrap();
                    let mut buf = [0u8; 512];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("GET /readyz") {
                        let status = if req.starts_with("GET /readyz?exclude=copy ") {
                            readyz_status
                        } else {
                            "503 Service Unavailable"
                        };
                        let body = format!(
                            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        let _ = s.write_all(body.as_bytes()).await;
                    } else if req.starts_with("GET /metrics") {
                        let up = {
                            let mut g = up2.lock().await;
                            if g.len() > 1 {
                                g.remove(0)
                            } else {
                                *g.first().unwrap_or(&0)
                            }
                        };
                        let body_inner = format!("ironcache_uptime_seconds {up}\n");
                        let body = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_inner}",
                            body_inner.len()
                        );
                        let _ = s.write_all(body.as_bytes()).await;
                    } else {
                        // RESP PING (the resp_addr points here too in these tests).
                        let _ = s.write_all(b"+PONG\r\n").await;
                    }
                    let _ = s.flush().await;
                }
            });
        });
        let addr = rx.recv().unwrap();
        (addr, uptimes)
    }

    #[test]
    fn mock_scripted_probe_returns_outcomes_in_order() {
        let p = ScriptedProbe {
            outcomes: RefCell::new(vec![Err("not yet".to_owned()), Ok(())]),
        };
        let t = target("x", "y");
        assert!(p.gate(&t, Duration::from_secs(1)).is_err());
        assert!(p.gate(&t, Duration::from_secs(1)).is_ok());
    }

    /// A 200 /readyz status line passes the strict status parse; 503 and a spoofed body do not.
    #[tokio::test(flavor = "current_thread")]
    async fn http_readyz_accepts_200() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            let _ = s.flush().await;
        });
        http_readyz(&addr).await.expect("200 readyz passes");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_readyz_rejects_503() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            let _ = s.flush().await;
        });
        let err = http_readyz(&addr).await.expect_err("503 fails");
        assert!(err.contains("not ready"), "{err}");
    }

    /// HIGH fix #9: the strict status-line parser rejects a `200` that appears only in the reason
    /// phrase / a header, accepting only a well-formed `HTTP/x.y 200 ...` status line.
    #[test]
    fn status_code_is_strict() {
        assert_eq!(status_code("HTTP/1.1 200 OK"), Some(200));
        assert_eq!(status_code("HTTP/1.0 503 Service Unavailable"), Some(503));
        // A 200 only in the reason phrase is NOT accepted as the code.
        assert_eq!(status_code("HTTP/1.1 503 got 200 somewhere"), Some(503));
        // Not a status line.
        assert_eq!(status_code("X-Foo: 200"), None);
        assert_eq!(status_code(""), None);
        assert_eq!(status_code("HTTP/1.1 notacode OK"), None);
    }

    /// Otherwise the new version could never pass, however good it is.
    #[test]
    fn the_address_of_readyz_has_to_be_right() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let long = "x".repeat(1_000);
        for (reply, refused) in [
            ("HTTP/1.1 200 OK\r\n\r\n", None),
            ("HTTP/1.1 503 Service Unavailable\r\n\r\n", None),
            (
                "HTTP/1.1 404 Not Found\r\n\r\n",
                Some("HTTP/1.1 404 Not Found"),
            ),
            // The port for the clients.
            ("-ERR no\r\n-ERR no\r\n", Some("-ERR no")),
            ("", Some("")),
            (&long, Some(&long[..80])),
        ] {
            let looked = std::thread::scope(|scope| {
                scope.spawn(|| {
                    let (mut client, _) = listener.accept().unwrap();
                    let mut request = [0; 1_024];
                    std::io::Read::read(&mut client, &mut request).unwrap();
                    std::io::Write::write_all(&mut client, reply.as_bytes()).unwrap();
                });
                LoopbackProbe.preflight(&addr)
            });
            let expected = refused.map(|line| format!("this is no answer for /readyz: {line:?}"));
            let said = looked.err().map(|ProbeError::NotHealthy { reason }| reason);
            assert_eq!(said, expected);
        }
        drop(listener);
        let ProbeError::NotHealthy { reason } = LoopbackProbe.preflight(&addr).unwrap_err();
        assert!(reason.contains("connect to"), "{reason}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_server_is_alive_if_it_answers_a_ping_with_pong() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Server::at(&listener.local_addr().unwrap().to_string());
        for (reply, expected) in [
            ("+PONG\r\n", Ok(())),
            ("+OK\r\n", Err("PING did not return PONG, but \"OK\"")),
            ("-LOADING not yet\r\n", Err("PING: LOADING not yet")),
        ] {
            let answer = async {
                let (mut client, _) = listener.accept().await.unwrap();
                client.write_all(reply.as_bytes()).await.unwrap();
                client.read_exact(&mut [0; 14]).await.unwrap();
            };
            let (said, ()) = tokio::join!(ping(&server), answer);
            assert_eq!(said, expected.map_err(str::to_owned));
        }
    }

    /// Nobody may wait for ever, least of all while the clients of the old server can't write.
    #[test]
    fn a_question_without_an_answer_ends() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::scope(|scope| {
            scope.spawn(|| assert_eq!(LoopbackProbe.baseline_uptime(&addr), None));
            let unreachable = LoopbackProbe.preflight(&addr).unwrap_err().to_string();
            assert!(unreachable.ends_with("timed out"), "{unreachable}");
        });
    }

    /// `http_metrics_uptime` parses the gauge line (and skips the # HELP/# TYPE comment lines).
    #[tokio::test(flavor = "current_thread")]
    async fn metrics_uptime_parses_the_gauge() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            let body = "# HELP ironcache_uptime_seconds Seconds.\n# TYPE ironcache_uptime_seconds gauge\nironcache_uptime_seconds 42\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            s.write_all(resp.as_bytes()).await.unwrap();
            let _ = s.flush().await;
        });
        assert_eq!(http_metrics_uptime(&addr).await.unwrap(), 42);
    }

    /// The version check fails fast on a mismatch (an unrunnable binary -> could-not-read reason),
    /// and the poll loop returns that without waiting out the whole budget.
    #[tokio::test(flavor = "current_thread")]
    async fn version_mismatch_fails_fast() {
        let t = target("127.0.0.1:1", "127.0.0.1:1"); // addrs never reached: version fails first
        let err = poll_until_healthy(&t, Duration::from_secs(5), true)
            .await
            .expect_err("version check fails");
        match err {
            ProbeError::NotHealthy { reason } => {
                assert!(
                    reason.contains("version") || reason.contains("installed binary"),
                    "{reason}"
                );
            }
        }
    }

    /// CRITICAL fix #2: a no-op restart (uptime stays LARGE, >= the pre-restart baseline) FAILS the
    /// gate even though /readyz + PING answer -- the old/stale process is still serving.
    #[test]
    fn stale_process_uptime_not_reset_fails_the_gate() {
        // The ops server reports uptime 1000 (large, never resets). baseline = 900.
        let (addr, _) = spawn_ops_server("200 OK", vec![1000]);
        let t = HealthTarget {
            readyz_addr: addr.clone(),
            server: Server::at(&addr),
            binary: PathBuf::from("/nonexistent"),
            expected_version: "x".to_owned(),
            baseline_uptime: Some(900),
        };
        // check_version=false (ready-only) so the /nonexistent binary is not probed; we are testing
        // the uptime-reset gate. Short budget so the timeout fires fast.
        let err = run_gate(&t, Duration::from_millis(600), false).expect_err("stale process fails");
        let ProbeError::NotHealthy { reason } = err;
        assert!(
            reason.contains("restart not detected") || reason.contains("still serving"),
            "{reason}"
        );
    }

    /// CRITICAL fix #2 + HIGH fix #4: a restarted server whose uptime resets small THEN crosses the
    /// stabilization window passes the gate; a small-but-never-crossing (crash-loop) uptime does not.
    #[test]
    fn restarted_and_stabilized_passes_but_crashloop_does_not() {
        let window = STABILIZATION_WINDOW.as_secs();
        // CASE A: uptime sequence 0, 1, then >= window -> passes once it crosses the window.
        let (addr, _) = spawn_ops_server("200 OK", vec![0, 1, window, window]);
        let t = HealthTarget {
            readyz_addr: addr.clone(),
            server: Server::at(&addr),
            binary: PathBuf::from("/nonexistent"),
            expected_version: "x".to_owned(),
            baseline_uptime: Some(500), // small post-restart uptime is < baseline -> restart detected
        };
        run_gate(&t, Duration::from_secs(5), false).expect("crosses the window -> healthy");

        // CASE B: a crash-loop -- uptime never crosses the window (always 0/1) -> times out, not
        // greenlit.
        let (addr2, _) = spawn_ops_server("200 OK", vec![0, 1, 0, 1, 0]);
        let t2 = HealthTarget {
            readyz_addr: addr2.clone(),
            server: Server::at(&addr2),
            binary: PathBuf::from("/nonexistent"),
            expected_version: "x".to_owned(),
            baseline_uptime: Some(500),
        };
        let err =
            run_gate(&t2, Duration::from_millis(900), false).expect_err("crash-loop not stable");
        let ProbeError::NotHealthy { reason } = err;
        assert!(
            reason.contains("stable") || reason.contains("timed out"),
            "{reason}"
        );

        // CASE C: the old server had only just been started when it was asked. It would be older by now
        // than this one, although this one is older than it was then.
        let (addr3, _) = spawn_ops_server("200 OK", vec![window]);
        let t3 = HealthTarget {
            readyz_addr: addr3.clone(),
            server: Server::at(&addr3),
            baseline_uptime: Some(window - 1),
            ..t2
        };
        run_gate(&t3, Duration::from_secs(20), false).expect("the restart has happened");
    }

    /// `scrape_uptime` returns the value when the endpoint serves it, and `None` when unreachable.
    #[test]
    fn scrape_uptime_reads_and_handles_absent() {
        let (addr, _) = spawn_ops_server("200 OK", vec![123]);
        assert_eq!(scrape_uptime(&addr), Some(123));
        // Nothing listening here.
        assert_eq!(scrape_uptime("127.0.0.1:1"), None);
    }
}

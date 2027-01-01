// SPDX-License-Identifier: MIT OR Apache-2.0
//! The out-of-band operations HTTP endpoint (OBSERVABILITY.md, #152): a bounded, hand-rolled
//! tokio HTTP/1.1 responder bound on `--metrics-addr` that serves
//!
//!   * `GET /metrics` -> the Prometheus text exposition of the cross-shard counter rollup plus
//!     the process gauges (uptime, jemalloc memory, keyspace, maxmemory, persistence, and in
//!     raft-mode the control-plane role/term/commit/voters),
//!   * `GET /livez`   -> `200 OK` once the process is up (a Kubernetes liveness probe), and
//!   * `GET /readyz`  -> `200 OK` when load-on-boot has finished AND (in raft-mode) a leader is
//!     recognized, this node knows the state of the cluster, and a new cluster has its slots AND,
//!     if it is a replica, it has a complete copy of its primary AND the node is not draining, else
//!     `503` with a short reason (a readiness probe; a draining node fails readiness so k8s
//!     deprograms its endpoint before shutdown). `GET /readyz?exclude=copy` does not ask for the
//!     copy. That is for whoever wants to know whether the server has started.
//!
//! ## Why hand-rolled instead of a web framework
//!
//! The surface is three fixed routes with no body parsing, no routing tree, and no middleware,
//! so a full HTTP stack (hyper/axum) would be dead weight on the static musl/aarch64 build. A
//! minimal tokio reader that bounds the request (a whole-request deadline + a small header cap +
//! a connection-concurrency cap) and matches the request line is enough, adds NO new third-party
//! crate, and keeps the dependency tree pure-Rust (ADR-0017). It is NOT a general HTTP server:
//! anything malformed/oversized is answered with a fixed `400`/`413` and the connection is closed.
//!
//! ## Default-on (localhost) and the hot path
//!
//! This listener is spawned when a metrics bind is resolved (see [`spawn_metrics_server`]). By
//! DEFAULT (#555) that is a LOCALHOST bind (`127.0.0.1:9091`), so `/metrics` and the k8s probes are
//! scrapable out of the box WITHOUT exposing the ops port publicly; `--metrics-addr off` (or
//! `none` / `disabled` / empty) disables the endpoint and binds no socket (byte-identical to the
//! prior default-off boot). Whether it runs or not, the `/metrics` handler only READS existing
//! atomics (the per-shard [`MetricsRegistry`] cells, the jemalloc mallctl, the persistence atomics,
//! the raft status watch); it never touches the command hot path, takes no shard lock, and adds no
//! per-command cost.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use ironcache_env::{Clock, Monotonic, SystemEnv};
use ironcache_observe::{MetricsGauges, MetricsRegistry, RaftGauges, ReplicationInfo};
use ironcache_runtime::Shutdown;
use ironcache_server::View;
use ironcache_store::process_memory;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// The maximum request bytes the responder will read before rejecting with `413` (a tiny cap:
/// the probes send only a request line + a few headers, never a body). Bounds the per-connection
/// buffer so the endpoint cannot be driven to allocate on a hostile client.
const MAX_REQUEST_BYTES: usize = 8 * 1024;

/// The WHOLE-REQUEST deadline: the ENTIRE request-read phase (every `read` plus the parse) must
/// complete within this window, else the connection is dropped. Unlike a per-`read` timeout (which a
/// slow-drip client resets on every byte, holding the socket for hours up to the size cap), this is
/// a single deadline over the whole read loop, so a slowloris dribble cannot extend the hold.
const REQUEST_DEADLINE: Duration = Duration::from_secs(10);

/// The maximum number of metrics connections served concurrently. The accept loop holds a
/// [`tokio::sync::Semaphore`] of this many permits and acquires one (non-blocking) before spawning a
/// `serve_conn` task, so a flood of connections cannot accumulate unbounded parked tasks (a task
/// DoS). Small: the ops port serves scrapes + probes, never a high fan-in. At capacity the EXCESS
/// connection is dropped/closed IMMEDIATELY (see [`accept_loop`]) rather than queued without bound or
/// blocking the accept loop.
const MAX_CONCURRENT_CONNS: usize = 128;

/// Why a server is not ready before it has loaded its data. `ironcache upgrade` looks for this text in the answers of any
/// version, so it has to stay as it is.
pub const LOADING: &str = "load-on-boot incomplete";

/// Every answer has the number of this process in this header, the `process_id` of `INFO`. `ironcache upgrade` sees by it
/// whether it has been given the address of the right server.
pub const PROCESS_ID: &str = "X-IronCache-Process-Id";

/// The shared state the metrics HTTP handler reads at scrape time. Cloned (`Arc` inside) into the
/// accept loop and each connection task. Every field is a cheap, lock-free read; the heavy
/// `RaftHandle`/`PersistState` are the same handles the serve layer already shares by `Arc`.
#[derive(Clone)]
pub struct MetricsState {
    /// The per-shard counter registry; `aggregate()` sums every shard's cell across threads.
    registry: MetricsRegistry,
    /// Liveness: set `true` at the END of boot (the process is serving). `/livez` returns 200
    /// once this is set; it never flips back (a liveness probe answers "is the process up"). No
    /// shard can be missing from a process that is up: the start fails if one of them cannot be
    /// started, and a panic ends the process.
    live: Arc<AtomicBool>,
    /// Whether load-on-boot has finished, which is the first part of readiness. Distinct from
    /// `live` so a booted-but-not-ready node (still loading a snapshot, or a raft node with no
    /// leader yet) is correctly kept out of a load-balancer rotation.
    ready: Arc<ReadyState>,
    /// The metrics task's OWN env (the determinism seam, ADR-0003): its monotonic origin anchors
    /// `uptime` and its clock answers each scrape. `SystemEnv::now()` takes `&self`, so a shared
    /// `Arc<ClockState>` needs NO lock; it is read only on the metrics path, never the command
    /// hot path.
    clock: Arc<ClockState>,
    /// The bound TCP (RESP) port and the shard count, for the `ironcache_shards` gauge and the
    /// boot facts.
    shards: u64,
    /// The current effective `maxmemory` ceiling source (a cheap atomic load each scrape).
    maxmemory: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// The raft control-plane handle, `Some` only in raft-governance mode; read for the
    /// `ironcache_raft_*` gauges and the `/readyz` leader gate.
    raft: Option<ironcache_server::RaftHandle>,
    /// The persistence state, `Some` only when a `data_dir` is configured; read for the
    /// last-save + dirty gauges.
    persist: Option<Arc<crate::persist::PersistState>>,
    /// The structured-topology read state (#365): membership/slots/epoch + node identity, served as
    /// JSON at `/topology` (coherent single-node answer in standalone mode). Read-only.
    topology: crate::topology::TopologyHandle,
    /// The cross-shard coordinator inbox senders (#556), for the `ironcache_shard_inbox_depth`
    /// back-pressure gauge. At scrape the handler SAMPLES each shard's inbox length
    /// ([`crate::coordinator::inbox_depths`]) -- a cheap, lock-free read that costs the hop hot path
    /// nothing (no per-enqueue/dequeue atomic). `None` only in the degenerate unit-test state with no
    /// coordinator wired, in which case the gauge renders an all-zero slice sized to the shard count.
    inbox: Option<crate::coordinator::Inbox>,
    /// The graceful shutdown (#543): `Some` on a real boot. When it has begun, `/readyz` returns
    /// 503 (draining) so k8s deprograms this pod's Service endpoint the MOMENT shutdown begins --
    /// belt-and-suspenders with the chart's preStop lame-duck, and the fallback where the native
    /// `SleepAction` preStop is unavailable (k8s < 1.29). `None` in the degenerate unit-test state.
    shutdown: Option<Shutdown>,
}

/// The boot-anchored clock for uptime. One [`SystemEnv`] whose monotonic `origin` is captured at
/// metrics-server start; `uptime_secs` is `now - boot` through that same env (the origins must
/// match, so the boot instant and every later read come from THIS env).
struct ClockState {
    env: SystemEnv,
    boot: Monotonic,
}

impl ClockState {
    fn new() -> Self {
        let env = SystemEnv::new();
        let boot = env.now();
        ClockState { env, boot }
    }

    fn uptime_secs(&self) -> u64 {
        self.env
            .now()
            .saturating_duration_since(self.boot)
            .as_secs()
    }
}

/// Readiness flags, gated separately so `/readyz` can report WHY it is not ready. Load-on-boot is
/// done once EVERY shard's load-on-boot (`coordinator::load_shard_on_boot`) has RETURNED -- whether
/// it restored a snapshot or was a no-op because persistence is off; the raft leader gate is
/// evaluated live from the `RaftHandle` at scrape time (a node can lose its leader after boot), so
/// it is not a stored flag.
///
/// ## Why a per-shard countdown rather than a single flag
///
/// `coordinator::run_drain_loop` only SPAWNS the shard threads and returns; each shard's snapshot
/// restore runs ASYNC on its own executor AFTER the boot wiring returns. A single boot-time flag
/// flipped right after `run_server_observed` returns would therefore report READY while shards are
/// still loading -- on a persistence node with a sizeable snapshot, `/readyz` would answer 200 over
/// an EMPTY/PARTIAL keyspace and k8s would route traffic to it. So readiness AND-reduces a per-shard
/// signal: `load_pending` starts at the shard count, each shard decrements it AFTER its
/// `load_shard_on_boot` completes, and load-on-boot is "done" only when it reaches 0. With
/// persistence OFF every shard's load is an immediate no-op, so the counter drains to 0 promptly and
/// readiness flips fast (no behavior change vs the no-persistence case).
#[derive(Debug)]
pub struct ReadyState {
    /// The number of shards that have NOT YET finished load-on-boot. Initialized to the shard count
    /// (see [`ReadyState::with_shards`]); each shard decrements it once via [`signal_shard_loaded`]
    /// after its `load_shard_on_boot` returns. Load-on-boot is complete when this reaches 0.
    ///
    /// [`signal_shard_loaded`]: ReadyState::signal_shard_loaded
    load_pending: AtomicUsize,
}

impl Default for ReadyState {
    /// A zero-shard [`ReadyState`]: load-on-boot reads as ALREADY done (nothing to wait for). Used
    /// only by the unit tests / a degenerate no-shard boot; the real boot uses
    /// [`ReadyState::with_shards`].
    fn default() -> Self {
        Self::with_shards(0)
    }
}

impl ReadyState {
    /// Build readiness for a node with `shards` shards: load-on-boot is NOT done until all `shards`
    /// have signalled completion. `shards == 0` reads as already-done.
    #[must_use]
    pub fn with_shards(shards: usize) -> Self {
        ReadyState {
            load_pending: AtomicUsize::new(shards),
        }
    }

    /// Signal that ONE shard has finished its load-on-boot (its `load_shard_on_boot` returned, data
    /// loaded or a persistence-off no-op). Decrements the pending count; the LAST shard's call makes
    /// [`load_done`] flip to `true`. Saturating, so an over-signal (a wiring bug) cannot underflow.
    ///
    /// [`load_done`]: ReadyState::load_done
    pub fn signal_shard_loaded(&self) {
        // `fetch_update` with a saturating decrement: never wrap below 0 even if called more times
        // than there are shards (a defensive guard; the wiring signals exactly once per shard).
        let _ = self
            .load_pending
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                Some(n.saturating_sub(1))
            });
    }

    /// Whether load-on-boot has completed for EVERY shard (the pending count reached 0).
    #[must_use]
    pub fn load_done(&self) -> bool {
        self.load_pending.load(Ordering::SeqCst) == 0
    }
}

impl MetricsState {
    /// Build the shared metrics state. `maxmemory` is a closure over the runtime-config cell so a
    /// `CONFIG SET maxmemory` is reflected in the gauge; `raft`/`persist` are the same handles the
    /// serve layer shares (`None` outside raft-mode / with persistence off); `topology` is the
    /// `/topology` read state (#365).
    // lint-allow: a boot-wiring constructor that threads the live handles the admin HTTP endpoints
    // read; bundling these distinct boot products into a struct would just relocate the list.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        registry: MetricsRegistry,
        live: Arc<AtomicBool>,
        ready: Arc<ReadyState>,
        shards: usize,
        maxmemory: Arc<dyn Fn() -> u64 + Send + Sync>,
        raft: Option<ironcache_server::RaftHandle>,
        persist: Option<Arc<crate::persist::PersistState>>,
        topology: crate::topology::TopologyHandle,
        inbox: Option<crate::coordinator::Inbox>,
        shutdown: Option<Shutdown>,
    ) -> Self {
        MetricsState {
            registry,
            live,
            ready,
            clock: Arc::new(ClockState::new()),
            shards: shards as u64,
            maxmemory,
            raft,
            persist,
            topology,
            inbox,
            shutdown,
        }
    }

    /// Assemble the process gauges for a `/metrics` scrape: uptime (Env clock), the jemalloc
    /// memory figures (one mallctl read), the processor time (one system call), maxmemory, the
    /// persistence atomics, and the raft status. Each is a cheap, lock-free read off the command hot path.
    fn gauges(&self) -> MetricsGauges {
        let (used_memory, used_memory_rss) = process_memory();
        let off = ironcache_observe::PersistRuntime::new();
        let saves = self.persist.as_ref().map_or(&off, |p| &*p.stats);
        let raft = self.raft.as_ref().map(|h| {
            let s = h.status();
            RaftGauges {
                is_leader: s.is_leader(),
                current_term: s.current_term,
                commit_index: s.commit_index,
                voters: h.config().voters.len() as u64,
            }
        });
        let (repl_link_up, repl_lag_offset) = self.replication_gauges();
        MetricsGauges {
            uptime_secs: self.clock.uptime_secs(),
            shards: self.shards,
            used_memory,
            used_memory_rss,
            cpu_time: crate::serve::cpu_time(),
            maxmemory: (self.maxmemory)(),
            last_save_unix: saves.last_save_unix_secs(),
            last_save_ok: saves.last_bgsave_ok(),
            rdb_changes_since_save: saves.dirty(),
            snapshots_set_aside: saves.snapshots_set_aside(),
            repl_link_up,
            repl_lag_offset,
            raft,
        }
    }

    /// The replication gauges (#549): whether a replica has a connection and a complete copy, and how many changes are
    /// missing. For a primary the first is always true, and the second is about the replica that lacks the most. This
    /// is what `INFO` shows, too.
    fn replication_gauges(&self) -> (bool, u64) {
        let info = self.replication();
        (info.is_up(), info.missing())
    }

    fn replication(&self) -> ReplicationInfo {
        let (map, replication) = (&self.topology.cluster, &self.topology.replication);
        ironcache_server::replication_info(map.as_deref(), replication.as_deref())
    }

    /// Whether the node is READY to serve traffic. Returns `Ok(())` when load-on-boot is done AND
    /// (raft-mode) a leader is recognized and the state of the cluster is known; otherwise
    /// `Err(reason)` with a short cause string the `/readyz` body reports. A replica also
    /// `needs_copy`: until it has everything from its primary, it can neither serve anybody nor
    /// take its place. So whoever restarts one node after the other has to wait for that, or the
    /// next one that is stopped may be the only one that has the data.
    fn readiness(&self, needs_copy: bool) -> Result<(), &'static str> {
        // Draining (P0-5): fail readiness the instant graceful shutdown begins so k8s stops routing
        // NEW clients here BEFORE the drain -- deprogramming the Service endpoint. Checked FIRST so a
        // draining node is never reported ready regardless of load / leader state. Belt-and-suspenders
        // with the chart's preStop lame-duck (and the fallback when SleepAction is unavailable).
        if self.shutdown.as_ref().is_some_and(Shutdown::has_begun) {
            return Err("draining");
        }
        if !self.ready.load_done() {
            return Err(LOADING);
        }
        if let Some(raft) = &self.raft {
            // A raft node is ready only once it recognizes a leader (it has joined a formed
            // cluster / an election has resolved). `leader_id` is `Some` on a leader or a
            // follower that knows its leader; `None` while forming or mid-election.
            let status = raft.status();
            if status.leader_id.is_none() {
                return Err("raft: no leader recognized");
            }
            // If its disk is full, it stands still, and does not even notice that it has no leader any more.
            if raft.is_cut_off() {
                return Err("raft: no contact with the majority of the cluster");
            }
            // It hears of nothing that the others decide.
            if status.contradicted_by.is_some() {
                return Err("raft: the leader contradicts what this node knows to be decided");
            }
            // Before that it has no slots, so it could only refuse every key.
            match status.view {
                View::Unknown => return Err("raft: the state of the cluster is not known yet"),
                View::Held => return Err("replication: asking the replicas for newer data"),
                View::Shown => {}
            }
            // The same goes for all nodes of a new cluster. The leader is about to give them the slots.
            let map = self.topology.cluster.as_ref();
            if self.topology.gives_out_slots && map.is_some_and(|map| map.current_epoch() == 0) {
                return Err("raft: the new cluster has no slots yet");
            }
        }
        match self.replication() {
            ReplicationInfo::Replica {
                is_complete: false, ..
            } if needs_copy => {
                Err("replication: this replica does not have everything from its primary yet")
            }
            _ => Ok(()),
        }
    }

    /// Render the response (status line + headers + body) for a parsed request `(method, path)`.
    /// Pure: it reads the live state and returns the bytes; the connection handler writes them.
    /// This is the routing core, exposed for tests.
    #[must_use]
    pub fn respond(&self, method: &str, path: &str) -> Vec<u8> {
        // Only GET (and HEAD, treated as GET without a body by clients) is meaningful here.
        if method != "GET" && method != "HEAD" {
            return http_response(405, "Method Not Allowed", "text/plain; charset=utf-8", b"");
        }
        // Any page can have a query string (probes may append one). Only one of them means something.
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        match path {
            "/metrics" => {
                // The node rollup (unchanged), then the additive per-shard labeled detail (#362):
                // `ironcache_shard_*{shard="i"}` series so the console can render shard-level views.
                let mut body =
                    ironcache_observe::render_prometheus(self.registry.aggregate(), self.gauges());
                body.push_str(&ironcache_observe::render_prometheus_shards(
                    &self.registry.per_shard_snapshots(),
                ));
                // Command-latency HISTOGRAM (#546): the node-wide rollup (the p99/p99.9-graphable
                // `ironcache_command_duration_seconds_*` series) then the additive per-shard detail.
                body.push_str(&ironcache_observe::render_latency_histogram(
                    &self.registry.aggregate_latency(),
                ));
                body.push_str(&ironcache_observe::render_latency_histogram_shards(
                    &self.registry.per_shard_latency(),
                ));
                // COORDINATOR inbox-depth gauge (#556): SAMPLE each shard's cross-shard inbox length
                // at scrape (a cheap, lock-free read that costs the hop hot path nothing), then render
                // the node-wide + per-shard `ironcache_(shard_)inbox_depth` back-pressure series. With
                // no coordinator inbox wired (the degenerate unit-test state) render an all-zero slice
                // sized to the shard count, so the series always appears.
                let inbox_depths = self.inbox.as_ref().map_or_else(
                    || vec![0u64; self.shards as usize],
                    crate::coordinator::inbox_depths,
                );
                body.push_str(&ironcache_observe::render_inbox_depth(&inbox_depths));
                http_response(
                    200,
                    "OK",
                    "text/plain; version=0.0.4; charset=utf-8",
                    body.as_bytes(),
                )
            }
            "/topology" => {
                // Structured topology read (#365): the console reads membership/slots/epoch/raft
                // state from this JSON instead of parsing human-readable CLUSTER text. Read-only by
                // construction (it only reads the live SlotMap/RaftHandle snapshots).
                let body =
                    crate::topology::render_topology_json(&self.topology, self.raft.as_ref());
                http_response(
                    200,
                    "OK",
                    "application/json; charset=utf-8",
                    body.as_bytes(),
                )
            }
            "/livez" => {
                if self.live.load(Ordering::SeqCst) {
                    http_response(200, "OK", "text/plain; charset=utf-8", b"OK\n")
                } else {
                    http_response(
                        503,
                        "Service Unavailable",
                        "text/plain; charset=utf-8",
                        b"starting\n",
                    )
                }
            }
            "/readyz" => {
                let needs_copy = !query.split('&').any(|part| part == "exclude=copy");
                match self.readiness(needs_copy) {
                    Ok(()) => http_response(200, "OK", "text/plain; charset=utf-8", b"OK\n"),
                    Err(reason) => {
                        let body = format!("not ready: {reason}\n");
                        http_response(
                            503,
                            "Service Unavailable",
                            "text/plain; charset=utf-8",
                            body.as_bytes(),
                        )
                    }
                }
            }
            _ => http_response(
                404,
                "Not Found",
                "text/plain; charset=utf-8",
                b"not found\n",
            ),
        }
    }
}

/// Build a complete HTTP/1.1 response: status line, `Content-Type`, `Content-Length`, [`PROCESS_ID`],
/// `Connection: close` (we serve one request per connection), and the body.
fn http_response(code: u16, reason: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 192);
    let header = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
         {PROCESS_ID}: {}\r\nConnection: close\r\n\r\n",
        body.len(),
        std::process::id()
    );
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(body);
    out
}

/// Parse the request LINE (`METHOD SP PATH SP HTTP/x.y`) from the head of the buffered request.
/// Returns `Some((method, path))` once a CRLF-terminated request line is present, `None` if the
/// line is incomplete (the caller reads more). A line with the wrong shape yields `Some` with an
/// empty method so the responder answers `400`/`405` rather than hanging.
fn parse_request_line(buf: &[u8]) -> Option<(String, String)> {
    // Find the end of the first line (CRLF or bare LF, tolerant).
    let line_end = buf.iter().position(|&b| b == b'\n')?;
    let line = &buf[..line_end];
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let text = String::from_utf8_lossy(line);
    let mut parts = text.split(' ');
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();
    Some((method, path))
}

/// Serve ONE metrics connection: read (bounded by [`MAX_REQUEST_BYTES`] + the whole-request
/// [`REQUEST_DEADLINE`]) until the request line is complete, respond, flush, and close. Never reads
/// a body. Any read error / deadline / oversize closes the connection (a fixed `413` for oversize,
/// then close).
///
/// The ENTIRE request-read phase is wrapped in ONE [`REQUEST_DEADLINE`] timeout: a slow-drip client
/// that sends one byte at a time cannot reset a per-read timer to hold the socket for hours -- the
/// single deadline fires regardless of per-read progress and the connection is dropped. The write +
/// flush run AFTER the deadline (a stalled WRITER is a separate, bounded concern: best-effort and
/// the connection closes either way).
async fn serve_conn(stream: tokio::net::TcpStream, state: MetricsState) {
    serve_conn_with_deadline(stream, state, REQUEST_DEADLINE).await;
}

/// [`serve_conn`] with an explicit whole-request `deadline`, so a test can drive the slowloris-drop
/// path on a SHORT deadline instead of the production [`REQUEST_DEADLINE`]. Production always calls
/// it with the const; the deadline is the ONLY parameter.
async fn serve_conn_with_deadline(
    mut stream: tokio::net::TcpStream,
    state: MetricsState,
    deadline: Duration,
) {
    // The whole request-read phase under ONE deadline. `Err(_)` is the deadline elapsing; the inner
    // `Option` is `None` on EOF/read-error before a full request line (just close, nothing to send).
    let read_phase = tokio::time::timeout(deadline, async {
        let mut buf: Vec<u8> = Vec::with_capacity(1024);
        let mut chunk = [0u8; 1024];
        loop {
            let read = match stream.read(&mut chunk).await {
                Ok(n) if n > 0 => n,
                // EOF (0 bytes) before a full request line, or a read error: close, nothing to send.
                Ok(_) | Err(_) => return None,
            };
            buf.extend_from_slice(&chunk[..read]);
            if buf.len() > MAX_REQUEST_BYTES {
                return Some(http_response(
                    413,
                    "Payload Too Large",
                    "text/plain; charset=utf-8",
                    b"request too large\n",
                ));
            }
            if let Some((method, path)) = parse_request_line(&buf) {
                return Some(state.respond(&method, &path));
            }
            // Request line not complete yet; loop to read more (bounded by the size cap + deadline).
        }
    })
    .await;
    // `Ok(Some(resp))` is a full request line (or the 413 oversize response) within the deadline.
    // Anything else -- the deadline elapsing (a slowloris drip), or EOF/error before a request line
    // -- drops the connection with no reply.
    let Ok(Some(response)) = read_phase else {
        return;
    };
    // Best-effort write + flush; ignore errors (the client may have gone away).
    let _ = stream.write_all(&response).await;
    let _ = stream.flush().await;
}

/// The metrics ACCEPT loop: bind `addr`, then accept connections and spawn a bounded
/// [`serve_conn`] per connection on the metrics runtime. Returns when the listener errors
/// unrecoverably (a transient accept error backs off and continues).
///
/// CONCURRENCY CAP: at most [`MAX_CONCURRENT_CONNS`] connections are served at once. A
/// [`tokio::sync::Semaphore`] of that many permits gates the spawn; a permit is acquired BEFORE the
/// task spawns and held (moved into the task) for the connection's lifetime, so unbounded
/// `serve_conn` tasks cannot accumulate under a connection flood (a task-accumulation DoS). When all
/// permits are in use the EXCESS connection is dropped IMMEDIATELY (the accepted stream is closed by
/// drop) rather than queued without bound -- the accept loop never blocks, so a slow/at-capacity
/// endpoint cannot stall accepting (which would also delay observing other errors). The ops port is
/// scrape + probe traffic, so the cap is generous headroom in practice.
async fn accept_loop(listener: tokio::net::TcpListener, state: MetricsState) {
    let permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_CONNS));
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                // Acquire a permit WITHOUT awaiting: at capacity we drop (close) the excess
                // connection instead of parking the accept loop or queueing tasks without bound.
                let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                    // Over the concurrency cap: close this connection immediately (drop the stream).
                    drop(stream);
                    continue;
                };
                let state = state.clone();
                tokio::spawn(async move {
                    // Hold the permit for the whole connection; it is released on completion (drop).
                    let _permit = permit;
                    serve_conn(stream, state).await;
                });
            }
            Err(e) => {
                // A transient accept error (EMFILE etc.) should not kill the endpoint; back off.
                tracing::warn!(error = %e, "metrics: accept error; backing off");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// Resolve `metrics_addr` (a `host:port` string) to a [`SocketAddr`]. Tries a direct parse first
/// (the common `0.0.0.0:9100` form), then a blocking DNS resolution for a hostname form. Returns
/// the FIRST resolved address.
fn resolve_metrics_addr(metrics_addr: &str) -> anyhow::Result<SocketAddr> {
    use std::net::ToSocketAddrs as _;
    if let Ok(sa) = metrics_addr.parse::<SocketAddr>() {
        return Ok(sa);
    }
    metrics_addr
        .to_socket_addrs()
        .map_err(|e| anyhow::anyhow!("resolving metrics-addr '{metrics_addr}': {e}"))?
        .next()
        .ok_or_else(|| anyhow::anyhow!("metrics-addr '{metrics_addr}' resolved to no address"))
}

/// Spawn the metrics HTTP listener on its OWN OS thread + current-thread tokio runtime, bound on
/// `metrics_addr`. Returns once the listener is BOUND (a bind failure is a hard boot error, like
/// the RESP listener) so a misconfigured `--metrics-addr` fails fast rather than silently. The
/// background thread then runs the accept loop for the process lifetime; it is detached (the
/// process exit tears it down), matching the orchestrator-friendly posture.
///
/// Called whenever a metrics bind is resolved -- by DEFAULT the localhost bind (#555,
/// `127.0.0.1:9091`), or an explicit `--metrics-addr`. `--metrics-addr off` resolves to NO bind (see
/// `cli::effective_metrics_addr`), so this is not called, no thread is spawned, and no socket is
/// bound.
pub fn spawn_metrics_server(metrics_addr: &str, state: MetricsState) -> anyhow::Result<()> {
    let listener = bind(metrics_addr)?;
    spawn_thread(move || serve(listener, state))
}

/// The same for a process that has just taken over from another one ([`crate::live_upgrade`]). That one has the port
/// until it is gone, and with much data the kernel needs a while for that. So this tries again and again, on the
/// thread of the endpoint.
///
/// A failure is only logged, for this process is serving its clients already.
pub fn spawn_metrics_server_after_takeover(metrics_addr: &str, state: MetricsState) {
    let metrics_addr = metrics_addr.to_owned();
    let spawned = spawn_thread(move || {
        let mut attempts = 1;
        let bound = loop {
            let bound = bind(&metrics_addr);
            if bound.is_ok() || attempts == TAKEOVER_ATTEMPTS {
                break bound;
            }
            attempts += 1;
            std::thread::sleep(TAKEOVER_PAUSE);
        };
        match bound {
            Ok(listener) => serve(listener, state),
            Err(e) => tracing::error!(error = %e, "metrics: endpoint disabled"),
        }
    });
    if let Err(e) = spawned {
        tracing::error!(error = %e, "metrics: endpoint disabled");
    }
}

/// How often a process that has taken over tries to bind its metrics port, and how long it waits in between.
/// Together that is two minutes. A process needs roughly a quarter of a second for each GB until it is gone.
const TAKEOVER_ATTEMPTS: u32 = 2_400;
const TAKEOVER_PAUSE: Duration = Duration::from_millis(50);

fn bind(metrics_addr: &str) -> anyhow::Result<std::net::TcpListener> {
    let addr = resolve_metrics_addr(metrics_addr)?;
    let listener = std::net::TcpListener::bind(addr)
        .map_err(|e| anyhow::anyhow!("binding metrics-addr {addr}: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| anyhow::anyhow!("metrics listener set_nonblocking: {e}"))?;
    tracing::info!(%addr, "metrics: serving /metrics, /livez, /readyz");
    Ok(listener)
}

fn spawn_thread(run: impl FnOnce() + Send + 'static) -> anyhow::Result<()> {
    std::thread::Builder::new()
        .name("ironcache-metrics".to_string())
        .spawn(run)
        .map(drop)
        .map_err(|e| anyhow::anyhow!("spawning the metrics thread: {e}"))
}

/// Answer requests for the rest of the process's life.
fn serve(listener: std::net::TcpListener, state: MetricsState) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(error = %e, "metrics: failed to build runtime; endpoint disabled");
            return;
        }
    };
    rt.block_on(async move {
        match tokio::net::TcpListener::from_std(listener) {
            Ok(listener) => accept_loop(listener, state).await,
            Err(e) => {
                tracing::error!(error = %e, "metrics: adopting listener failed; endpoint disabled");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{
        PRIMARY, REPLICA, link_to_primary, one_of_two, one_of_two_with_raft,
    };
    use crate::topology::tests::handle_of;
    use ironcache_observe::ShardCounters;
    use ironcache_server::ServerContext;

    fn test_state() -> (
        MetricsState,
        MetricsRegistry,
        Arc<AtomicBool>,
        Arc<ReadyState>,
    ) {
        let registry = MetricsRegistry::new(2);
        let live = Arc::new(AtomicBool::new(false));
        // Two shards: load-on-boot is not done until BOTH have signalled.
        let ready = Arc::new(ReadyState::with_shards(2));
        let state = MetricsState::new(
            registry.clone(),
            Arc::clone(&live),
            Arc::clone(&ready),
            2,
            Arc::new(|| 0),
            None,
            None,
            crate::topology::TopologyHandle::standalone("test-node-id", 6379, 2),
            None,
            None, // nothing that could stop in the default test state
        );
        (state, registry, live, ready)
    }

    #[test]
    fn a_process_that_has_taken_over_waits_for_the_port() {
        use std::io::{Read as _, Write as _};
        let old = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = old.local_addr().unwrap();
        let (state, _registry, live, _ready) = test_state();
        live.store(true, Ordering::SeqCst);
        spawn_metrics_server_after_takeover(&addr.to_string(), state);
        std::thread::sleep(TAKEOVER_PAUSE * 2);
        drop(old);

        let ask = || -> std::io::Result<String> {
            let mut stream = std::net::TcpStream::connect(addr)?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.write_all(b"GET /livez HTTP/1.1\r\n\r\n")?;
            let mut answer = String::new();
            stream.read_to_string(&mut answer)?;
            Ok(answer)
        };
        let answer = (0..400).find_map(|_| {
            std::thread::sleep(Duration::from_millis(25));
            ask().ok().filter(|answer| answer.starts_with("HTTP/"))
        });
        let answer = answer.expect("the port is free, so the endpoint should be there");
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }

    #[test]
    fn the_upgrade_command_hears_which_process_it_is() {
        use crate::upgrade::health::{HealthProbe as _, LoopbackProbe};
        let addr = format!("127.0.0.1:{}", ironcache_runtime::test_ports::free_port());
        spawn_metrics_server(&addr, test_state().0).unwrap();
        let process = LoopbackProbe.preflight(&addr).unwrap();
        assert_eq!(process, Some(std::process::id()));
    }

    #[test]
    fn readyz_returns_503_while_draining() {
        // A booted, loaded, non-raft node that can be stopped: ready until drain begins.
        let registry = MetricsRegistry::new(1);
        let live = Arc::new(AtomicBool::new(true));
        let ready = Arc::new(ReadyState::with_shards(0)); // load-on-boot already done
        let shutdown = Shutdown::default();
        let state = MetricsState::new(
            registry,
            Arc::clone(&live),
            Arc::clone(&ready),
            1,
            Arc::new(|| 0),
            None, // no raft -> the leader gate is skipped
            None,
            crate::topology::TopologyHandle::standalone("test-node-id", 6379, 1),
            None,
            Some(shutdown.clone()),
        );
        // Not draining + load done -> READY (200).
        let resp = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(
            resp.starts_with("HTTP/1.1 200"),
            "ready when not draining: {resp}"
        );
        // Drain begins -> /readyz flips to 503 `draining` so k8s deprograms this endpoint.
        shutdown.begin();
        let resp = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(
            resp.starts_with("HTTP/1.1 503"),
            "503 while draining: {resp}"
        );
        assert!(resp.contains("draining"), "reason names draining: {resp}");
    }

    #[test]
    fn metrics_route_returns_prometheus_text() {
        let (state, registry, _live, _ready) = test_state();
        // Drive two shard counters through their registry cells.
        let s0 = ShardCounters::with_cell(registry.shard_cell(0));
        let s1 = ShardCounters::with_cell(registry.shard_cell(1));
        for _ in 0..5 {
            s0.on_command();
        }
        for _ in 0..3 {
            s1.on_command();
        }
        let resp = state.respond("GET", "/metrics");
        let text = String::from_utf8(resp).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"), "{text}");
        assert!(
            text.contains("Content-Type: text/plain; version=0.0.4"),
            "{text}"
        );
        assert!(
            text.contains("# TYPE ironcache_commands_processed_total counter"),
            "{text}"
        );
        // 5 + 3 commands aggregated across the two shards.
        assert!(
            text.contains("ironcache_commands_processed_total 8\n"),
            "{text}"
        );
        // Per-shard labeled detail (#362): the SAME scrape carries the additive
        // `ironcache_shard_*{shard="i"}` series, here 5 on shard 0 and 3 on shard 1.
        assert!(
            text.contains("ironcache_shard_commands_processed_total{shard=\"0\"} 5\n"),
            "{text}"
        );
        assert!(
            text.contains("ironcache_shard_commands_processed_total{shard=\"1\"} 3\n"),
            "{text}"
        );
        assert!(text.contains("ironcache_uptime_seconds"), "{text}");
    }

    #[test]
    fn metrics_route_includes_the_latency_histogram() {
        // #546: driving commands with measured latencies makes the histogram series appear in a
        // `/metrics` scrape with correct semantics (cumulative buckets, +Inf == _count == commands).
        let (state, registry, _live, _ready) = test_state();
        let s0 = ShardCounters::with_cell(registry.shard_cell(0));
        let s1 = ShardCounters::with_cell(registry.shard_cell(1));
        // Six observations across two shards spanning several buckets.
        for us in [10u64, 200, 900] {
            s0.observe_latency(us);
        }
        for us in [40u64, 30_000, 20_000_000] {
            s1.observe_latency(us);
        }
        let text = String::from_utf8(state.respond("GET", "/metrics")).unwrap();
        assert!(
            text.contains("# TYPE ironcache_command_duration_seconds histogram"),
            "{text}"
        );
        // 6 observations total -> _count == 6 and the +Inf bucket == 6.
        assert!(
            text.contains("ironcache_command_duration_seconds_count 6\n"),
            "{text}"
        );
        assert!(
            text.contains("ironcache_command_duration_seconds_bucket{le=\"+Inf\"} 6\n"),
            "{text}"
        );
        // The per-shard labeled histogram is present in the same scrape.
        assert!(
            text.contains("ironcache_shard_command_duration_seconds_bucket{shard=\"0\","),
            "{text}"
        );
    }

    /// A node of a cluster that has loaded its data.
    fn state_of(ctx: &ServerContext) -> MetricsState {
        MetricsState::new(
            MetricsRegistry::new(2),
            Arc::new(AtomicBool::new(true)),
            Arc::new(ReadyState::with_shards(0)),
            2,
            Arc::new(|| 0),
            None,
            None,
            handle_of(ctx),
            None,
            None,
        )
    }

    #[test]
    fn a_replica_is_ready_when_it_has_a_copy() {
        let ctx = one_of_two(REPLICA);
        let now = || ctx.replication.as_ref().unwrap().now();
        let state = state_of(&ctx);
        let get = |page| String::from_utf8(state.respond("GET", page)).unwrap();
        let is_ready = || {
            for page in ["/readyz?exclude=copy", "/readyz?a=b&exclude=copy"] {
                assert!(get(page).starts_with("HTTP/1.1 200 "), "it has started");
            }
            let answer = get("/readyz");
            assert_eq!(get("/readyz?exclude=copying"), answer);
            let is_ready = answer.starts_with("HTTP/1.1 200 ");
            let why = "not ready: replication: this replica does not have everything from its primary yet\n";
            assert!(is_ready || answer.ends_with(why), "{answer}");
            is_ready
        };
        assert!(!is_ready(), "it has no connection yet");
        let link = link_to_primary(&ctx);
        assert!(!is_ready(), "nothing has come yet");
        link.complete(100, now());
        assert!(is_ready());
        link.begin();
        assert!(!is_ready(), "it begins again");
        link.complete(100, now());
        drop(link);
        assert!(is_ready(), "it still has everything up to a moment ago");

        let map = ctx.cluster.as_deref().unwrap();
        map.fail_over(PRIMARY, REPLICA, None).unwrap();
        assert!(is_ready(), "it is a primary now");
    }

    /// If the disk with its log is full, it still knows of the leader that it had before.
    #[test]
    fn a_node_that_has_lost_contact_is_not_ready() {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        let mut state = state_of(&ctx);
        state.raft.clone_from(&ctx.raft);
        let get = || String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(get().starts_with("HTTP/1.1 200 "));
        raft.cut_off_for_test(true);
        let why = "\r\n\r\nnot ready: raft: no contact with the majority of the cluster\n";
        assert!(get().ends_with(why), "{}", get());
        raft.cut_off_for_test(false);
        assert!(get().starts_with("HTTP/1.1 200 "));
    }

    #[test]
    fn a_new_cluster_is_not_ready_before_it_has_its_slots() {
        let (ctx, _raft) = one_of_two_with_raft(PRIMARY);
        let mut state = state_of(&ctx);
        state.raft.clone_from(&ctx.raft);
        let map = ctx.cluster.as_ref().unwrap();
        map.set_committed_epoch(0);
        // If the configuration does not say who gets them, that is up to the operator, who needs the nodes for it.
        for (gives_out_slots, is_ready) in [(false, true), (true, false)] {
            state.topology.gives_out_slots = gives_out_slots;
            let answer = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
            assert_eq!(answer.starts_with("HTTP/1.1 200 "), is_ready, "{answer}");
            let why = "\r\n\r\nnot ready: raft: the new cluster has no slots yet\n";
            assert_eq!(answer.ends_with(why), !is_ready, "{answer}");
        }
        map.set_committed_epoch(1);
        let answer = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    }

    #[test]
    fn metrics_route_includes_replication_gauges() {
        // #549: the replication gauges appear in a scrape. Without replication: link up, no lag.
        let (state, _r, _l, _rd) = test_state();
        let text = String::from_utf8(state.respond("GET", "/metrics")).unwrap();
        assert!(
            text.contains("# TYPE ironcache_replication_link_up gauge\n"),
            "{text}"
        );
        assert!(text.contains("ironcache_replication_link_up 1\n"), "{text}");
        assert!(
            text.contains("ironcache_replication_lag_offset 0\n"),
            "{text}"
        );

        // A replica that is connected, but 50 changes behind.
        let ctx = one_of_two(REPLICA);
        let link = link_to_primary(&ctx);
        link.complete(100, ctx.replication.as_ref().unwrap().now());
        link.set_head(150);
        let state = state_of(&ctx);
        let text = String::from_utf8(state.respond("GET", "/metrics")).unwrap();
        assert!(text.contains("ironcache_replication_link_up 1\n"), "{text}");
        assert!(
            text.contains("ironcache_replication_lag_offset 50\n"),
            "a lagging replica reports its offset lag: {text}"
        );

        // Without a connection nobody knows whether there are more of them by now.
        drop(link);
        let text = String::from_utf8(state.respond("GET", "/metrics")).unwrap();
        assert!(text.contains("ironcache_replication_link_up 0\n"), "{text}");
        assert!(
            text.contains("ironcache_replication_lag_offset 50\n"),
            "{text}"
        );
    }

    #[test]
    fn topology_endpoint_serves_json_with_a_coherent_standalone_answer() {
        let (state, _registry, _live, _ready) = test_state();
        let resp = String::from_utf8(state.respond("GET", "/topology")).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
        assert!(
            resp.contains("Content-Type: application/json"),
            "topology is served as JSON: {resp}"
        );
        let body = resp.split("\r\n\r\n").nth(1).unwrap_or("");
        // Standalone (test_state has no cluster map): node identity + a single-node slot answer.
        assert!(body.starts_with("{\"schema_version\":1,"), "{body}");
        assert!(body.contains("\"id\":\"test-node-id\""), "{body}");
        assert!(body.contains("\"mode\":\"none\""), "{body}");
        assert!(
            body.contains("\"start\":0,\"end\":16383,\"owner_id\":\"test-node-id\""),
            "self owns all slots: {body}"
        );
        assert!(body.contains("\"raft\":null"), "{body}");
    }

    #[test]
    fn livez_flips_with_the_live_flag() {
        let (state, _registry, live, _ready) = test_state();
        let before = String::from_utf8(state.respond("GET", "/livez")).unwrap();
        assert!(before.starts_with("HTTP/1.1 503"), "{before}");
        live.store(true, Ordering::SeqCst);
        let after = String::from_utf8(state.respond("GET", "/livez")).unwrap();
        assert!(after.starts_with("HTTP/1.1 200 OK"), "{after}");
    }

    #[test]
    fn readyz_503_before_ready_200_after() {
        let (state, _registry, _live, ready) = test_state();
        let before = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(before.starts_with("HTTP/1.1 503"), "{before}");
        assert!(before.contains("load-on-boot incomplete"), "{before}");
        // Two shards: readiness flips to 200 only after BOTH have signalled their load complete.
        ready.signal_shard_loaded();
        let after_one = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(
            after_one.starts_with("HTTP/1.1 503"),
            "one of two shards loaded: still not ready -- {after_one}"
        );
        ready.signal_shard_loaded();
        let after = String::from_utf8(state.respond("GET", "/readyz")).unwrap();
        assert!(after.starts_with("HTTP/1.1 200 OK"), "{after}");
    }

    #[test]
    fn load_done_countdown_reaches_zero() {
        // The per-shard countdown: load_done is false until every shard has signalled, and a
        // defensive over-signal cannot underflow it back to "not done".
        let ready = ReadyState::with_shards(3);
        assert!(!ready.load_done(), "3 pending");
        ready.signal_shard_loaded();
        assert!(!ready.load_done(), "2 pending");
        ready.signal_shard_loaded();
        assert!(!ready.load_done(), "1 pending");
        ready.signal_shard_loaded();
        assert!(ready.load_done(), "0 pending -> done");
        // Over-signal: saturating, so it stays done (never wraps to a huge pending count).
        ready.signal_shard_loaded();
        assert!(ready.load_done(), "over-signal stays done");
    }

    #[test]
    fn zero_shard_ready_state_is_done() {
        // A degenerate zero-shard node has nothing to load: load-on-boot reads as already done.
        let ready = ReadyState::with_shards(0);
        assert!(ready.load_done());
        assert!(ReadyState::default().load_done());
    }

    #[test]
    fn unknown_path_is_404() {
        let (state, _r, _l, _rd) = test_state();
        let resp = String::from_utf8(state.respond("GET", "/nope")).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 Not Found"), "{resp}");
    }

    #[test]
    fn non_get_is_405() {
        let (state, _r, _l, _rd) = test_state();
        let resp = String::from_utf8(state.respond("POST", "/metrics")).unwrap();
        assert!(resp.starts_with("HTTP/1.1 405"), "{resp}");
    }

    #[test]
    fn query_string_is_stripped() {
        let (state, _r, live, _rd) = test_state();
        live.store(true, Ordering::SeqCst);
        let resp = String::from_utf8(state.respond("GET", "/livez?foo=bar")).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
    }

    #[test]
    fn request_line_parse_incomplete_then_complete() {
        // No newline yet -> None (read more).
        assert!(parse_request_line(b"GET /metrics HTTP/1.1").is_none());
        // CRLF-terminated -> parsed.
        let (m, p) = parse_request_line(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        assert_eq!(m, "GET");
        assert_eq!(p, "/metrics");
        // Bare LF tolerated.
        let (m, p) = parse_request_line(b"GET /livez HTTP/1.1\n").unwrap();
        assert_eq!(m, "GET");
        assert_eq!(p, "/livez");
    }

    #[test]
    fn resolve_addr_parses_socketaddr() {
        let sa = resolve_metrics_addr("127.0.0.1:9111").unwrap();
        assert_eq!(sa.port(), 9111);
    }

    /// F2 slowloris: a client that connects, sends a PARTIAL request line, then STALLS (never
    /// sending the terminating newline and never closing) is dropped by the WHOLE-REQUEST deadline,
    /// NOT held until the 8 KiB cap. We run `serve_conn_with_deadline` with a short deadline and
    /// assert it RETURNS within ~the deadline (a per-read timeout would never fire here -- the
    /// client makes one tiny write then goes idle, which under a per-read timer that resets on
    /// progress would hold for hours).
    #[tokio::test]
    async fn slow_drip_request_is_dropped_within_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // The CLIENT: connect, send a partial request line, then stall (hold the socket open,
        // sending nothing more). Kept alive in this task so the server side cannot see EOF.
        let client = tokio::spawn(async move {
            let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
            c.write_all(b"GET /metr").await.unwrap(); // partial: no newline, far under the 8 KiB cap.
            // Stall: never send the rest, never close, just park well past the server's deadline.
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(c);
        });

        let (stream, _peer) = listener.accept().await.unwrap();
        let (state, _r, _l, _rd) = test_state();
        // A SHORT whole-request deadline so the test is fast; production uses REQUEST_DEADLINE.
        let short_deadline = Duration::from_millis(200);
        // The server-side serve must RETURN by ~the deadline. Wrap in a generous outer timeout so a
        // regression (a per-read timer that never fires on a stalled drip) FAILS the test instead of
        // hanging it. The outer bound is far below the client's 30s stall, so completing under it
        // proves the deadline -- not the client closing -- dropped the connection.
        let served = tokio::time::timeout(
            Duration::from_secs(5),
            serve_conn_with_deadline(stream, state, short_deadline),
        )
        .await;
        assert!(
            served.is_ok(),
            "serve_conn must drop a stalled slow-drip connection at the whole-request deadline, \
             not hold it"
        );
        client.abort();
    }

    /// The deadline path still serves a COMPLETE request that arrives in time: a full request line
    /// within the deadline gets the normal response (the deadline only drops the slow path).
    #[tokio::test]
    async fn complete_request_within_deadline_is_served() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
            c.write_all(b"GET /livez HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut raw = Vec::new();
            c.read_to_end(&mut raw).await.unwrap();
            String::from_utf8_lossy(&raw).into_owned()
        });

        let (stream, _peer) = listener.accept().await.unwrap();
        let (state, _r, live, _rd) = test_state();
        live.store(true, Ordering::SeqCst);
        serve_conn_with_deadline(stream, state, Duration::from_secs(5)).await;
        let body = client.await.unwrap();
        assert!(body.starts_with("HTTP/1.1 200 OK"), "{body}");
    }
}

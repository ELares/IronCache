// SPDX-License-Identifier: MIT OR Apache-2.0
//! The IronCache binary's library surface.
//!
//! The crate ships as one binary (`src/main.rs`), but the server wiring lives in this
//! library half so integration tests (`tests/`) can boot the REAL `run_server` (the
//! actual thread-per-core topology + the cross-shard coordinator), rather
//! than reimplementing a serve loop. `main.rs` consumes the same modules.
//!
//! Determinism / shared-nothing invariants (ADR-0002/0003) are unchanged: this is the
//! same code the binary runs, just reachable by name for tests.

#![forbid(unsafe_code)]

/// Persist-thread CPU pinning glue (#589): apply the `persist-cpu` knob to the current thread so a
/// save's off-core encode runs on a DEDICATED persist core instead of stealing a pinned datapath
/// serving core. The safe orchestration only (parse the knob + select cpus + call the runtime pin);
/// the `sched_setaffinity` `unsafe` lives in the `ironcache-runtime` seam, keeping this binary
/// `#![forbid(unsafe_code)]`. A graceful no-op when unset (default), on non-Linux, or on a bad core.
pub mod affinity;
/// The lines of clients that wait at a shard for an element of a list or a sorted set (`BLPOP` and its
/// relatives), and how they get it.
pub mod blocking;
pub mod boot_snapshot;
pub mod client;
/// `ironcache upgrade --cluster`: all nodes of a cluster get a new version, one after the other.
pub mod cluster_upgrade;
/// What the serve loop needs of the connection to a client, with tokio or io_uring.
mod connection;
pub mod coordinator;
mod data_dir;
/// The save that a server makes before it ends, after a signal or for `SHUTDOWN`.
pub mod final_save;
/// After a start: are there keys whose slot belongs to another node?
mod foreign_keys;
/// A new process takes over from the running one (`SIGUSR1`), and clients hardly notice.
pub mod live_upgrade;
/// The key locks of one shard, which keep a transaction across shards apart from everybody else.
mod locks;
/// The out-of-band operations HTTP endpoint (OBSERVABILITY.md, #152): a bounded, hand-rolled
/// tokio HTTP/1.1 responder on `--metrics-addr` serving Prometheus `/metrics`, `/livez`, and
/// `/readyz`. Enabled by DEFAULT on a localhost bind (#555, `127.0.0.1:9091`); disable it with
/// `--metrics-addr off`.
pub mod metrics_http;
pub mod multikey;
/// Boot-time PANIC HOOK for crash ergonomics (#551): a process-wide hook installed once at boot that
/// logs (via `tracing`) the panic message + location + build version + a "report at <issues URL>"
/// line before the `panic = "abort"` release build aborts, so even a crashing process leaves
/// actionable last words. Boot/panic-path, outside the ADR-0003 determinism boundary.
pub mod panic_hook;
/// Durable on-disk SNAPSHOT persistence serve wiring (#58): the cross-shard SAVE/BGSAVE fan-out,
/// the manifest commit, LASTSAVE, load-on-boot, and the periodic save policy. Default-off (only
/// engaged when a `data_dir` is configured); the engine half lives in `ironcache-persist`.
pub mod persist;
// The upgrade-handoff snapshot staging target + its RAM-headroom guard (#390): stage the handoff
// snapshot on tmpfs (/dev/shm) to remove the disk I/O, but ONLY when it fits in available RAM with
// headroom (tmpfs is RAM -- a too-big snapshot would OOM), else the durable data_dir. Pure decision +
// a Linux MemAvailable read; the OOM-prevention guard is the correctness core.
pub mod handoff;
pub mod pubsub;
pub mod raft_boot;
/// Copies of the data of one node on another one.
pub mod replication;
pub mod serve;
/// What a transaction runs in when it needs more than one shard: locks on all of them.
mod session;
/// How a command gets at keys that are on several shards.
mod shards;
mod spanning_combine;
mod spanning_move;
mod spanning_sort;
#[cfg(test)]
mod test_shard;
pub mod test_support;
/// The structured topology read endpoint (#365): the versioned JSON `/topology` document the
/// console reads membership/slots/epoch/raft state from, coherent in standalone mode.
pub mod topology;
/// A new raft cluster begins with the nodes and slots of the configuration, without a `CLUSTER MEET` or
/// `CLUSTER ADDSLOTS`.
pub mod turnkey_bootstrap;
/// `ironcache upgrade`: the operator-run, verified (sha256), data-safe (SAVE-first), health-gated,
/// auto-rolling-back binary self-updater (#387 mechanism). The signature anchor (#386), HTTPS
/// auto-fetch, and the lossless write-freeze (#388) are explicit follow-ups with seams left here
/// (the `Verifier`/`BinarySource` traits). Operator-run + privileged; NEVER a RESP surface.
pub mod upgrade;
pub mod whole_keyspace;

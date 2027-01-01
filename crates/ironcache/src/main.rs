// SPDX-License-Identifier: MIT OR Apache-2.0
//! IronCache binary entry point (CLI_BINARY.md, ADR-0020).
//!
//! One static binary, six modes. The `server` mode (the default) boots the
//! shared-nothing thread-per-core runtime and serves clients. The default
//! global allocator is jemalloc (ADR-0006). Signal handling for graceful shutdown
//! lives here in the binary, never in the library crates, so the determinism
//! boundary (ADR-0003) holds.

mod cli;
mod cluster_bus;
mod cmd_cli;
mod doubts;
mod fd_budget;
mod sockact_log;
#[cfg(test)]
mod test_log;

use anyhow::Context as _;
use clap::Parser;
use cli::{Cli, Command};
// The server wiring lives in the crate's library half (`src/lib.rs`) so integration
// tests can boot the real `run_server`; the binary consumes the same modules here.
use ironcache::live_upgrade::{self, start::Program};
use ironcache::metrics_http::{self, MetricsState, ReadyState};
use ironcache::raft_boot;
use ironcache::serve;
use ironcache_config::{Config, ConfigOverlay, TlsMode};
use ironcache_observe::MetricsRegistry;
use std::backtrace::BacktraceStatus;
use std::io::Write as _;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

// jemalloc as the global allocator (ADR-0006). Not available on MSVC; the static
// release targets (musl, macos) all have it.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Build-time jemalloc tuning (ADR-0006). Exporting the `malloc_conf` C string is
// the tikv-jemallocator-sanctioned way to set boot options without env vars. We
// enable the background purge thread by default (flipping jemalloc's upstream-off
// default, the way Redis does) and lower `dirty_decay_ms` below the stock 10 s so
// dirty pages return to the OS faster under eviction churn. The exact decay value
// is a config knob (#85); 5 s is a sensible sub-10 s default until that lands.
//
// NOT ON A MAC: jemalloc has no background threads there. Asked for them, it prints a line about
// that, and stops half way through its own start. It works all the same, but from then on every
// allocation of every thread takes the lock of that start, and all threads share one arena. With 8
// shards, loading 2 million keys took 5.3 s instead of 0.2 s.
//
// LARGE BLOCKS. A free block of `oversize_threshold` or more goes back to the system at once, and
// the default is 8 MB. A command that reads or writes such a value needs a new block each time, and
// the system has to make all its pages anew, which takes longer than the rest of the command. With
// 32 MB such a block waits for the next one, like all smaller ones. There is still a limit, so that
// a few huge values do not fill a small machine.
//
// TRANSPARENT HUGE PAGES (#512). On Linux, the default-off `hugepages` Cargo
// feature appends `thp:always,metadata_thp:auto`, so jemalloc backs its extents
// (the per-shard hashbrown store tables AND the value blobs, all of which flow
// through the global allocator) and its own arena metadata with 2 MiB transparent
// huge pages via madvise(MADV_HUGEPAGE). The `-r 1M` random-key hot path touches a
// random table bucket plus a random value per GET, so with 4 KiB pages the TLB
// thrashes; 2 MiB pages cut the TLB-miss rate for the same coverage. This is a
// process-wide memory HINT, not an engine decision, so it stays clear of the
// ADR-0003 determinism boundary (no clock/RNG). It is compiled in ONLY on Linux
// (jemalloc builds THP support on Linux and nowhere else): on macOS and other
// targets the string stays THP-free, so there is no jemalloc "Invalid conf pair"
// warning and the feature is inert. See docs/design/CONFIG.md ("Transparent huge
// pages") for the RSS/latency tradeoff, why the default is OFF, and the runtime
// override.
//
// TUNABILITY (the tunability tenet: env-dependent tradeoffs are config knobs with a
// safe default). THP is a behavior tradeoff, so it is a
// knob with a safe default rather than a baked-in choice. It is DEFAULT-OFF because
// `thp:always` can raise RSS (2 MiB allocation granularity) and, on some kernels,
// add khugepaged compaction latency spikes; keeping it off preserves an honest RSS
// figure for the maxmemory ceiling (ADR-0006). The build-time knob is the
// `hugepages` feature (flips the compiled default). The RUNTIME knob, which works on
// ANY shipped binary with no rebuild, is jemalloc's own env override
// `_RJEM_MALLOC_CONF=thp:always` (or `thp:never`): jemalloc layers it on top of this
// static string, overriding only the `thp` key, so the others stay as they are.
//
// tikv-jemalloc-sys builds jemalloc with the `_rjem_` prefix on our targets
// (musl/macos; macOS forces prefixing), so the symbol downstream is
// `_rjem_malloc_conf`. Same cfg-gate as the allocator so MSVC (which has no
// jemalloc here) is unaffected.

// The Linux + `hugepages` string: background purge + decay, PLUS THP on the
// jemalloc extents and metadata (the #512 huge-page path).
#[cfg(all(not(target_env = "msvc"), target_os = "linux", feature = "hugepages"))]
const MALLOC_CONF_CSTR: &core::ffi::CStr = c"background_thread:true,dirty_decay_ms:5000,oversize_threshold:33554432,thp:always,metadata_thp:auto";

// Every other non-MSVC target/feature combination: the THP-free default. Emitting no
// `thp:` token keeps non-Linux jemalloc (which has no THP support compiled in)
// warning-free, and keeps THP off by default even on Linux (opt-in per the tradeoff).
#[cfg(all(
    not(target_env = "msvc"),
    not(target_vendor = "apple"),
    not(all(target_os = "linux", feature = "hugepages"))
))]
const MALLOC_CONF_CSTR: &core::ffi::CStr =
    c"background_thread:true,dirty_decay_ms:5000,oversize_threshold:33554432";

// On a Mac, without the background threads.
#[cfg(target_vendor = "apple")]
const MALLOC_CONF_CSTR: &core::ffi::CStr = c"dirty_decay_ms:5000,oversize_threshold:33554432";

#[cfg(not(target_env = "msvc"))]
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static malloc_conf: Option<&'static libc::c_char> = Some(unsafe {
    // `MALLOC_CONF_CSTR` is a NUL-terminated C string literal; jemalloc reads this
    // pointer at init. Cast to the `libc::c_char` the exported symbol type requires.
    &*MALLOC_CONF_CSTR.as_ptr().cast::<libc::c_char>()
});

fn main() -> ExitCode {
    let Err(err) = run() else {
        return ExitCode::SUCCESS;
    };
    let _ = writeln!(std::io::stderr(), "Error: {}", in_words(&err));
    ExitCode::FAILURE
}

/// The error, and below it what led to it. Many errors name their cause in their own text. Then the cause is not
/// named again.
fn in_words(err: &anyhow::Error) -> String {
    if err.backtrace().status() == BacktraceStatus::Captured {
        return format!("{err:?}");
    }
    let mut last = err.to_string();
    let mut words = last.clone();
    let mut before = "\n\nCaused by:\n    ";
    for cause in err.chain().skip(1).map(ToString::to_string) {
        if !last.contains(&cause) {
            words = words + before + &cause;
            before = "\n    ";
            last = cause;
        }
    }
    words
}

fn run() -> anyhow::Result<()> {
    // With the name `redis-cli` this program is `ironcache cli` (ADR-0020).
    let mut words: Vec<_> = std::env::args_os().collect();
    let name = words.first().map(|name| name.to_string_lossy());
    if name.is_some_and(|name| cli::invoked_as_redis_cli(&name)) {
        words.insert(1, "cli".into());
    }
    let cli = Cli::parse_from(words);

    // STRUCTURED LOGGING (OBSERVABILITY.md, #152): install ONE tracing subscriber at boot,
    // filtered by `--log-level`, BEFORE any operational log fires. The operational `tracing::*`
    // logs (boot banner, errors, the cluster-tls/dns/persistence/shutdown messages) are then
    // FILTERED by this level (the previously-dead `--log-level` flag becomes live). The sink is
    // stderr (orchestrator-friendly). Installed for EVERY mode so a `cli`/`check`/`config`
    // invocation also honors the level; the default level preserves the prior effective
    // verbosity (info). A failed install (a second subscriber in the same process, e.g. a test
    // harness) is non-fatal: the existing subscriber stands.
    install_tracing(&cli.log_level);

    // CRASH ERGONOMICS (#551): install the process-wide panic hook now, right after the tracing
    // sink is up and BEFORE any listener binds. The release profile is `panic = "abort"`, so a
    // panic terminates the process with no orderly unwind; this hook makes the LAST log line
    // actionable (panic message + `file:line` location + build version + a report URL) instead of a
    // bare abort. Boot/panic-path, outside the ADR-0003 determinism boundary (no clock/RNG).
    ironcache::panic_hook::install_panic_hook(cli::BUILD_VERSION);

    let command = cli.command.as_ref();

    match command {
        None | Some(Command::Server) => cmd_server(&cli),
        Some(Command::Cli(args)) => cmd_cli::run(args),
        Some(Command::Bench) => cmd_bench(),
        Some(Command::Check) => cmd_check(&cli),
        Some(Command::Config) => cmd_config(&cli),
        Some(Command::Upgrade(args)) => cmd_upgrade(args),
    }
}

/// Install the process-wide `tracing` subscriber filtered by `--log-level` (OBSERVABILITY.md,
/// #152), writing to STDERR. Maps the level string (`error`/`warn`/`info`/`debug`/`trace`, the
/// Redis `loglevel` vocabulary plus the standard extras) to a `LevelFilter`; an unrecognized
/// value falls back to `info` (the prior default) with a one-line note, rather than failing boot.
///
/// A suppressed `debug!`/`trace!` short-circuits at the level check BEFORE its arguments are
/// formatted, so the level gate adds no allocation on a quiet hot path. Installing is best-effort:
/// a second install in the same process (a test that already set a global subscriber) is ignored,
/// so this never panics a re-entrant harness.
fn install_tracing(log_level: &str) {
    use tracing_subscriber::fmt;

    let (level, unknown) = parse_log_level(log_level);
    let subscriber = fmt()
        .with_max_level(level)
        .with_writer(std::io::stderr)
        // A line that cannot be written is dropped, as in Redis. By default the library reports that with
        // `eprintln!`, which panics for the same reason, and a panic ends the process.
        .log_internal_errors(false)
        // Compact, timestamp-free lines keep the orchestrator log clean (the platform adds its
        // own timestamps); the target is the module path, which is plenty for ops triage.
        .with_target(true)
        .finish();
    // `try_init`-style: ignore an "already set" error so a re-entrant test harness is safe.
    if tracing::subscriber::set_global_default(subscriber).is_ok() && unknown {
        tracing::warn!(
            requested = log_level,
            "unknown --log-level; defaulting to info"
        );
    }
}

/// Map a `--log-level` string to a `LevelFilter` (OBSERVABILITY.md, #152). Returns the filter and
/// a `bool` that is `true` when the input was UNRECOGNIZED (the caller falls back to `info` and
/// logs a note). The vocabulary is the Redis `loglevel` names plus the standard tracing extras;
/// matching is case-insensitive. Pure, so the level mapping is unit-tested without installing a
/// global subscriber.
fn parse_log_level(log_level: &str) -> (tracing::level_filters::LevelFilter, bool) {
    use tracing::level_filters::LevelFilter;
    match log_level.to_ascii_lowercase().as_str() {
        "error" => (LevelFilter::ERROR, false),
        "warn" | "warning" => (LevelFilter::WARN, false),
        "info" => (LevelFilter::INFO, false),
        "debug" | "verbose" => (LevelFilter::DEBUG, false),
        "trace" => (LevelFilter::TRACE, false),
        _ => (LevelFilter::INFO, true),
    }
}

/// Resolve the effective config from the layered sources (CONFIG.md): defaults ->
/// TOML file -> env vars -> CLI flags.
fn load_config(cli: &Cli) -> anyhow::Result<Config> {
    // Read the env layer FIRST: it carries the #527 config-rollback escape hatch
    // (`IRONCACHE_IGNORE_UNKNOWN_CONFIG_KEYS`) that, together with the `--ignore-unknown-config-keys`
    // CLI flag, must be resolved BEFORE the config FILE is parsed -- the hatch decides whether an
    // unknown FILE key is a loud WARN (a rollback past a forward-incompatible key) or a hard boot
    // failure (the strict default). The file's OWN `ignore_unknown_config_keys = true` also enables
    // it; from_toml_file ORs the two, so the switch works set at ANY layer.
    let env_overlay = ConfigOverlay::from_env().context("reading IRONCACHE_* env vars")?;
    let bootstrap_ignore_unknown =
        cli.ignore_unknown_config_keys || env_overlay.ignore_unknown_config_keys == Some(true);
    let file_overlay = if let Some(path) = &cli.config {
        ConfigOverlay::from_toml_file(path, bootstrap_ignore_unknown)
            .with_context(|| format!("loading config file {}", path.display()))?
    } else {
        // A conventional default path is checked but optional.
        let default_path = Path::new("/etc/ironcache/ironcache.toml");
        ConfigOverlay::from_optional_toml_file(default_path, bootstrap_ignore_unknown)
            .with_context(|| format!("loading config file {}", default_path.display()))?
    };

    // CLI flags overlay (highest of the startup layers).
    // The `--runtime` flag (#28): parse the token to a `RuntimeBackend` here so a typo
    // is a clean boot error (mirrors the IRONCACHE_RUNTIME env parse), with the CLI as the highest
    // non-runtime-CONFIG layer. `None` (the no-flag default) leaves the lower layers showing through.
    let cli_runtime = match cli.runtime.as_deref() {
        Some(tok) => Some(ironcache_config::parse_runtime_backend(tok).ok_or_else(|| {
            anyhow::anyhow!(
                "--runtime: not a runtime backend (expected tokio / io_uring / io_uring_raw): {tok}"
            )
        })?),
        None => None,
    };
    let cli_overlay = ConfigOverlay {
        bind: cli.bind,
        port: cli.port,
        shards: cli.shards,
        runtime: cli_runtime,
        // The dedicated persist core (#589): the raw string folds through; it is parsed + validated
        // on the resolved value in `Config::validate`, so a bad `--persist-cpu` fails boot here.
        persist_cpu: cli.persist_cpu.clone(),
        // The #527 escape hatch also flows through as an overlay field for completeness (CONFIG GET
        // parity + a single precedence story); it was ALREADY consumed above to parse the FILE, and
        // it is a bootstrap-only knob so apply_to never folds it onto the live Config.
        ignore_unknown_config_keys: cli.ignore_unknown_config_keys.then_some(true),
        ..Default::default()
    };

    // resolve() hard-fails on a malformed/overflowing maxmemory (it no longer
    // silently degrades to 0 = unlimited), so a bad ceiling stops boot here.
    let cfg = Config::resolve(&[file_overlay, env_overlay, cli_overlay])
        .context("resolving effective config")?;
    cfg.validate().context("validating effective config")?;
    Ok(cfg)
}

fn cmd_server(cli: &Cli) -> anyhow::Result<()> {
    // SOCKET ACTIVATION (#389): capture the systemd `LISTEN_*` environment ONCE, then UNSET it (the
    // `sd_listen_fds` convention). This is the FIRST action of the server boot, before any config
    // load or thread spawn, so the unset is sound (no other thread reads the environment yet) and the
    // captured snapshot feeds every later consumer -- the loud adopt-vs-fallback log below and the
    // RESP listener adoption in `run_shards`. Clearing the vars stops a later-exec'd child from
    // re-adopting fds meant for THIS pid. A no-op when not socket-activated (env absent). Boot/OS
    // seam, outside the ADR-0003 determinism boundary.
    ironcache_runtime::listen_fds::prime_from_env_and_unset();
    // What a live upgrade starts. Later there may be another file where this process came from, and then Linux
    // does not tell its name any more.
    let program = Program::of_this_process();

    let mut cfg = load_config(cli)?;
    // FD BUDGET (#532, Redis `adjustOpenFilesLimit` parity): before wiring any shard,
    // raise the `RLIMIT_NOFILE` soft limit toward the hard limit where the kernel
    // allows, else CLAMP `maxclients` down to fit the file-descriptor budget with a
    // LOUD warning. This makes a low `ulimit -n` a clean bounded ceiling at boot
    // rather than an `EMFILE` mid-traffic. Boot / OS-seam code, outside ADR-0003.
    fd_budget::apply_fd_budget(&mut cfg)?;
    // OOMKill GUARD (P0-1): if `maxmemory` was left unset and this process runs under a finite cgroup
    // MEMORY limit (that of a container, or `MemoryMax=` of a systemd unit), cap it at a fraction of the
    // limit so the cache EVICTS under pressure instead of being OOMKilled (exit 137 -> data loss). No-op
    // when `maxmemory` is set explicitly or there is no cgroup limit. Boot / OS-seam, outside ADR-0003
    // (like `apply_fd_budget` above). Logged at INFO when it fires.
    cfg.apply_cgroup_memory_guard();
    // CLUSTER-BUS SECURITY (#557): if a clustered mode is configured WITHOUT a cluster_secret and
    // with cluster_tls off, the inter-node RAFTMSG bus + replication stream run plaintext and
    // unauthenticated, so any peer reaching the bus port could join consensus or siphon the
    // keyspace. Emit a LOUD boot warning naming the exposure + how to secure it (a no-op for the
    // default standalone node and for any authenticated posture). Boot / OS-seam, outside ADR-0003.
    cluster_bus::warn_if_unauthenticated(&cfg);
    say_doubts(&cfg);
    tracing::info!(
        version = cli::BUILD_VERSION,
        bind = %cfg.bind,
        port = cfg.port,
        shards = cfg.shards,
        "ironcache: binding"
    );
    if live_upgrade::is_new_process(&cfg) {
        tracing::info!(
            "ironcache: this process takes over from another one, which hands it its socket"
        );
    } else {
        // SOCKET ACTIVATION (#562, #389): state LOUDLY whether this boot ADOPTED the listening fd(s)
        // systemd passed (the listen queue then survives an upgrade restart with no connection-refused
        // window) or FELL BACK to self-binding, and why (e.g. no LISTEN_FDS, or a LISTEN_PID mismatch).
        // Without this an operator cannot tell from the logs which path a socket-activated upgrade took.
        // Boot / OS-seam, outside ADR-0003 (the classification is the pure runtime-crate `classify`).
        sockact_log::log_boot_socket_activation();
    }

    // OUT-OF-BAND METRICS / HEALTH (OBSERVABILITY.md, #152; DEFAULT-ON #555). Resolve the effective
    // ops-endpoint bind (the tunability principle): with NO `--metrics-addr` this is the LOCALHOST
    // default (`127.0.0.1:9091`), so `/metrics` + the k8s probes are scrapable out of the box without
    // exposing the port publicly; an explicit `host:port` overrides it, and `--metrics-addr off`
    // disables the endpoint entirely (`metrics_addr` is then `None`). When enabled we build the
    // per-shard counter registry (sized to the shard count, adopted by each shard at boot) and the
    // liveness / readiness flags, boot the server with the registry threaded through every shard's
    // context, then spawn the HTTP endpoint. When DISABLED the registry is `None`, the shards use a
    // standalone counter cell, and NO listener is spawned (byte-identical to the prior default-off
    // boot). The `live`/`ready` flags exist regardless (cheap atomics) but are only read by the
    // endpoint.
    let metrics_addr = cli::effective_metrics_addr(cli.metrics_addr.as_deref());
    let metrics_enabled = metrics_addr.is_some();
    let registry = metrics_enabled.then(|| MetricsRegistry::new(cfg.shards));
    let live = Arc::new(AtomicBool::new(false));
    // Readiness gates on ACTUAL per-shard load-on-boot completion (OBSERVABILITY.md, #152): sized to
    // the shard count, it reports `/readyz` not-ready until EVERY shard's `load_shard_on_boot` has
    // returned. Threaded into the server boot below so each shard signals one unit when it finishes
    // loading; the flag is never flipped prematurely here. Built only when the endpoint is enabled.
    let ready = metrics_enabled.then(|| Arc::new(ReadyState::with_shards(cfg.shards)));

    // From here on a signal does what it is meant to do, instead of ending the process at once.
    let mut signals = serve::Signals::new();
    let handles = serve::run_server_observed(&cfg, registry.clone(), ready.clone())
        .context("starting server")?;
    let shutdown = handles.set.shutdown();
    if let Some(arrival) = &handles.arrival {
        // The old process still serves. If this one is told to stop before it has taken over, it ends here.
        let signals = signals.as_mut().context("signals cannot be caught")?;
        signals.run_unless_stopped(|stopped| arrival.wait(stopped));
    }

    // The metrics endpoint reads the live boot handles (the raft status, persistence atomics, and
    // the runtime-config maxmemory). Spawn it AFTER the shards are up so a `/metrics` scrape sees a
    // live server. A bind failure here is a hard boot error (a misconfigured `--metrics-addr`
    // should fail fast, like the RESP listener), so propagate it before we mark the node live.
    // `registry` and `ready` are both `Some` exactly when the endpoint is enabled (built together
    // under `metrics_enabled`); the metrics state SHARES the SAME `ready` the shards signal into.
    if let (Some(metrics_addr), Some(registry), Some(ready)) =
        (metrics_addr, registry, ready.as_ref())
    {
        let runtime = std::sync::Arc::clone(&handles.runtime);
        let state = MetricsState::new(
            registry,
            Arc::clone(&live),
            Arc::clone(ready),
            cfg.shards,
            Arc::new(move || runtime.maxmemory()),
            handles.raft.clone(),
            handles.persist.clone(),
            handles.topology.clone(),
            // The coordinator inbox, so `/metrics` samples the per-shard inbox-depth gauge (#556).
            Some(handles.inbox.clone()),
            // The graceful shutdown (P0-5): `/readyz` returns 503 the moment drain begins so
            // k8s deprograms this pod's endpoint before SIGTERM drains it.
            Some(shutdown.clone()),
        );
        if handles.arrival.is_some() {
            metrics_http::spawn_metrics_server_after_takeover(metrics_addr, state);
        } else {
            metrics_http::spawn_metrics_server(metrics_addr, state)
                .context("starting the metrics endpoint")?;
        }
    }

    // Boot is complete: the process is SERVING (liveness). Readiness is NOT flipped here: the
    // synchronous boot wiring only SPAWNS the shards, whose load-on-boot runs async afterward, so
    // each shard signals the `/readyz` countdown itself once its `load_shard_on_boot` returns (#152).
    // The raft-leader gate, when applicable, is evaluated live by `/readyz` from the raft handle.
    live.store(true, std::sync::atomic::Ordering::SeqCst);
    handles.opening.has_started();

    // THE SIGNAL LOOP. Only a stop ends it (#139): from then on `wait_for_signal` has a SIGINT end the process
    // at once. A SIGUSR1 (#638) starts a new process that takes over; this one ends as
    // soon as that has happened, so `run` only comes back if it has not. A SIGHUP (#563) rotates a soon-to-expire
    // cert after the operator has replaced the configured cert/key files: no restart, no dropped connections.
    let persist = handles.persist.as_ref();
    loop {
        match serve::wait_for_signal(signals.as_mut(), persist) {
            serve::SignalOutcome::Shutdown => break,
            serve::SignalOutcome::Reload => {
                serve::reload_on_sighup(handles.tls_reload.as_ref());
            }
            serve::SignalOutcome::LiveUpgrade => {
                if let Some(signals) = &mut signals {
                    live_upgrade::old::run(&handles, program.as_ref(), signals);
                }
            }
        }
    }
    tracing::info!("ironcache: shutting down");
    // In a cluster this node confirms nothing any more that it copies from now on. If others copy it, one of them gets its
    // place first, while everything else goes on as always.
    ironcache::replication::leave_for_good(&handles.ctx, &handles.inbox);

    // GRACEFUL STOP (#139, SHUTDOWN.md). From now on the shards know of it. With persistence the server saves
    // first, and the process ends as soon as that is over: it does not wait for connections that are still open.
    // Without persistence there is nothing to save, and `shutdown_and_join` drives the bounded per-shard drain.
    shutdown.begin();
    if let Some(persist) = persist {
        if let Err(reason) = ironcache::final_save::wait(persist) {
            tracing::error!(
                %reason,
                "ironcache: STOPPED WITHOUT SAVING; everything written since the last good snapshot is lost"
            );
            anyhow::bail!("stopped without saving: {reason}");
        }
        tracing::info!("ironcache: everything is saved -> exit 0");
        return Ok(());
    }
    if handles.set.shutdown_and_join().is_err() {
        // A shard thread panicked; surface it as a non-zero exit rather than
        // pretending shutdown was clean.
        anyhow::bail!("one or more shard threads panicked during shutdown");
    }
    Ok(())
}

fn cmd_bench() -> anyhow::Result<()> {
    // CLI_BINARY.md: the benchmark harness is #8. Until then a script must not take this for a run
    // that went well.
    anyhow::bail!(
        "`ironcache bench` is not built yet; to measure a running server, use `redis-benchmark`, or \
         `loadgen` from the `ironcache-bench` package in the source code"
    )
}

fn cmd_check(cli: &Cli) -> anyhow::Result<()> {
    // Self-check: resolve and validate the effective config, report it. It does not look at the data.
    let mut cfg = load_config(cli)?;
    // Apply the K8s/k3s OOMKill guard so `check` reports the EFFECTIVE maxmemory the server will
    // boot with (an auto-derived cap under a cgroup memory limit), not the pre-derivation `0`.
    cfg.apply_cgroup_memory_guard();
    check_certificates(&cfg)?;
    say_doubts(&cfg);
    println!("ironcache check: configuration OK");
    println!("  bind        = {}:{}", cfg.bind, cfg.port);
    println!("  shards      = {}", cfg.shards);
    // The per-shard runtime backend (#28), reported as the EFFECTIVE runtime this binary
    // + kernel will actually use -- not just the config request. io_uring is honored only on a Linux
    // io_uring-feature build with TLS off AND a kernel that provides io_uring (PROBED here, the same
    // gate the boot selection uses); every other case serves on tokio. Reporting the request alone
    // misled operators into believing a non-io_uring binary (or an incapable kernel) was on io_uring.
    let runtime_desc: String = match cfg.runtime {
        ironcache_config::RuntimeBackend::Tokio => "tokio".to_owned(),
        ironcache_config::RuntimeBackend::IoUring if cfg.tls == ironcache_config::TlsMode::On => {
            "io_uring requested -> tokio (TLS is on, and io_uring does not work with it)".to_owned()
        }
        ironcache_config::RuntimeBackend::IoUring => {
            #[cfg(all(target_os = "linux", feature = "io_uring"))]
            {
                match ironcache_runtime::uring_probe::probe_uring_caps() {
                    Ok(_) => {
                        "io_uring (Linux, io_uring feature, TLS off, kernel-capable)".to_owned()
                    }
                    Err(e) => format!(
                        "io_uring requested -> tokio (this kernel cannot provide io_uring: {e})"
                    ),
                }
            }
            #[cfg(not(all(target_os = "linux", feature = "io_uring")))]
            {
                "io_uring requested -> tokio (this binary is not a Linux build with the io_uring \
                 feature)"
                    .to_owned()
            }
        }
        ironcache_config::RuntimeBackend::IoUringRaw
            if cfg.tls == ironcache_config::TlsMode::On =>
        {
            "io_uring_raw requested -> tokio (TLS is on, and io_uring does not work with it)"
                .to_owned()
        }
        ironcache_config::RuntimeBackend::IoUringRaw => {
            #[cfg(all(target_os = "linux", feature = "io_uring_raw"))]
            {
                match ironcache_runtime::uring_probe::probe_uring_caps() {
                    Ok(_) => "io_uring_raw (Linux, io_uring_raw feature, TLS off, kernel-capable)"
                        .to_owned(),
                    Err(e) => format!(
                        "io_uring_raw requested -> tokio (this kernel cannot provide io_uring: {e})"
                    ),
                }
            }
            #[cfg(not(all(target_os = "linux", feature = "io_uring_raw")))]
            {
                "io_uring_raw requested -> tokio (this binary is not a Linux build with the \
                 io_uring_raw feature)"
                    .to_owned()
            }
        }
    };
    println!("  runtime     = {runtime_desc}");
    println!("  databases   = {}", cfg.databases);
    // The dedicated persist core (#589): report the effective knob (empty = off / no pin).
    println!(
        "  persist-cpu = {}",
        if cfg.persist_cpu.is_empty() {
            "off (no pin)"
        } else {
            cfg.persist_cpu.as_str()
        }
    );
    println!(
        "  maxmemory   = {} bytes{}",
        cfg.maxmemory,
        if cfg.maxmemory == 0 {
            " (unlimited, unless its systemd unit has a memory limit)"
        } else {
            ""
        }
    );
    println!("  policy      = {}", cfg.maxmemory_policy);
    println!(
        "  requirepass = {}",
        if cfg.requirepass.is_some() {
            "set"
        } else {
            "unset"
        }
    );
    // Transport TLS posture (#105): report the client-listener mode + cert/key when on.
    match cfg.tls {
        ironcache_config::TlsMode::Off => println!("  tls         = off (plaintext)"),
        ironcache_config::TlsMode::On => {
            println!("  tls         = on (rustls, server-auth, client listener)");
            if let Some(cert) = &cfg.tls_cert_path {
                println!("  tls_cert    = {}", cert.display());
            }
            if let Some(key) = &cfg.tls_key_path {
                println!("  tls_key     = {}", key.display());
            }
        }
    }
    print_allocator_check();
    Ok(())
}

/// The server can run with this configuration, but maybe not as somebody expects.
fn say_doubts(cfg: &Config) {
    for doubt in doubts::doubts(cfg) {
        tracing::warn!("ironcache: {doubt}");
    }
}

/// The server reads these files when it starts, and does not start if they are no good. A certificate that the other nodes
/// refuse only at the moment is no error, but the log says so.
fn check_certificates(cfg: &Config) -> anyhow::Result<()> {
    if let (TlsMode::On, Some(cert), Some(key)) = (cfg.tls, &cfg.tls_cert_path, &cfg.tls_key_path) {
        ironcache_runtime::build_server_config(&cert.to_string_lossy(), &key.to_string_lossy())
            .context("the certificate for clients")?;
    }
    if cfg.cluster_tls == TlsMode::On {
        raft_boot::build_cluster_security(cfg)?;
    }
    if let Some(doubt) = raft_boot::check_own_certificate(cfg)? {
        tracing::warn!("ironcache: {doubt}");
    }
    Ok(())
}

/// Report the live allocator configuration so `check` confirms the ADR-0006
/// jemalloc tuning (background purge thread on, sub-10s dirty decay) actually
/// landed.
#[cfg(not(target_env = "msvc"))]
fn print_allocator_check() {
    use tikv_jemalloc_ctl::{opt, raw};
    let bg = opt::background_thread::read()
        .map_or_else(|e| format!("unavailable ({e})"), |v| v.to_string());
    // dirty_decay_ms has no typed key in tikv-jemalloc-ctl; read it via the raw
    // mallctl path (it is an ssize_t).
    let decay = unsafe { raw::read::<libc::ssize_t>(b"opt.dirty_decay_ms\0") }
        .map_or_else(|e| format!("unavailable ({e})"), |v| format!("{v} ms"));
    println!("  allocator   = jemalloc (background_thread={bg}, dirty_decay_ms={decay})");
}

#[cfg(target_env = "msvc")]
fn print_allocator_check() {
    // Report "libc" (Redis's name for a system-malloc build), matching INFO's
    // `mem_allocator` (serve.rs GLOBAL_ALLOCATOR_NAME) so the same allocator has one
    // name across `check` and INFO.
    println!("  allocator   = libc (jemalloc not built on this target)");
}

fn cmd_config(cli: &Cli) -> anyhow::Result<()> {
    // Print the effective configuration (CLI_BINARY.md `config` reads the config).
    let mut cfg = load_config(cli)?;
    // Report the EFFECTIVE maxmemory (an auto-derived cgroup cap when unset), matching what the
    // server boots with -- consistent with `check` and INFO.
    cfg.apply_cgroup_memory_guard();
    println!("# effective ironcache configuration");
    println!("bind = \"{}\"", cfg.bind);
    println!("port = {}", cfg.port);
    println!("shards = {}", cfg.shards);
    println!("runtime = \"{}\"", cfg.runtime.name());
    println!("databases = {}", cfg.databases);
    println!("maxmemory = {}", cfg.maxmemory);
    println!("maxmemory-policy = \"{}\"", cfg.maxmemory_policy);
    println!("timeout = {}", cfg.timeout_secs);
    println!(
        "requirepass = {}",
        if cfg.requirepass.is_some() {
            "\"<set>\""
        } else {
            "\"\""
        }
    );
    Ok(())
}

/// `ironcache upgrade` (#387): the verified, data-safe, health-gated, auto-rolling-back binary
/// self-updater. Translates the clap [`cli::UpgradeArgs`] into the module's resolved
/// [`ironcache::upgrade::UpgradeArgs`] (reading the auth password from its FILE so it never lands in
/// argv/logs), then drives the orchestrator. A failure is surfaced as a nonzero exit via the
/// returned `anyhow::Result`; the structured per-step logging lives in the module.
fn cmd_upgrade(args: &cli::UpgradeArgs) -> anyhow::Result<()> {
    use ironcache::{client, upgrade};

    // CLUSTER MODE (#392): a completely separate orchestrator path. Branch FIRST so the single-node
    // flow below is byte-unchanged when `--cluster` is absent.
    if args.cluster {
        return cmd_upgrade_cluster(args);
    }

    let server = client::Server {
        address: args.resp_addr.clone(),
        user: args.user.clone(),
        // From a file, which keeps the secret out of argv/logs.
        password: upgrade::read_auth_file(args.auth_file.as_deref())
            .context("reading the --auth-file password")?,
        tls: args
            .tls
            .for_server(&args.resp_addr)
            .context("--tls-ca or --tls-name")?,
    };

    // Resolve the binary source: a LOCAL `--binary` + `--sha256sums`, or a REMOTE `--from-url` +
    // `--sums-url` fetch (#394). `fetched` owns the downloaded temp dir; it is held for the whole
    // run so the extracted binary + derived manifest stay on disk until the swap completes.
    let (binary, sha256sums, fetched) = resolve_upgrade_source(args)?;

    let resolved = upgrade::UpgradeArgs {
        binary,
        sha256sums,
        target: args.target.clone(),
        unit: args.unit.clone(),
        readyz_addr: args.readyz_addr.clone(),
        server,
        health_timeout: std::time::Duration::from_secs(args.health_timeout),
        save_timeout: std::time::Duration::from_secs(args.save_timeout),
        no_rollback: args.no_rollback,
        yes: args.yes,
        allow_same: args.allow_same,
        no_freeze: args.no_freeze,
        restart: args.restart,
    };

    // A release archive (--from-url, --to, or a local one) hands the orchestrator a DERIVED per-binary
    // manifest. Its AUTHENTICITY was already verified when it was unpacked, against the real
    // SHA256SUMS.minisig (fail-closed), so it runs integrity-only downstream.
    // A bare local --binary runs the full pinned-key selection (minisign over the operator's real
    // SHA256SUMS + .minisig when a key is committed).
    let outcome = if fetched.is_some() {
        upgrade::run_integrity_only(&resolved)
    } else {
        upgrade::run(&resolved)
    };
    match outcome {
        Ok(outcome) => {
            tracing::info!(
                version = %outcome.installed_version,
                previous = outcome.previous_version.as_deref().unwrap_or("(unknown)"),
                save_confirmed = outcome.save_confirmed,
                keys_before = outcome.keys_before,
                keys = outcome.keys,
                "ironcache upgrade: SUCCESS"
            );
            say(&format!(
                "upgrade succeeded: now running {} (was {}), with {} keys ({} before the restart){}",
                outcome.installed_version,
                outcome.previous_version.as_deref().unwrap_or("unknown"),
                outcome.keys,
                outcome.keys_before,
                if outcome.save_confirmed {
                    ""
                } else {
                    " [WARNING: no persisted snapshot was confirmed; in-memory data was not saved]"
                },
            ));
            Ok(())
        }
        Err(e) => {
            tracing::error!(error = %e, "ironcache upgrade: FAILED");
            // Propagate as a nonzero exit; anyhow prints the full error chain.
            Err(anyhow::Error::new(e).context("ironcache upgrade failed"))
        }
    }
}

/// Tell whoever has started an upgrade. If the terminal is gone by now, `println!` would end the process, half way.
fn say(line: &str) {
    let _ = writeln!(std::io::stdout(), "{line}");
}

/// `ironcache upgrade --cluster`: all nodes of a cluster get a new version, one after the other.
fn cmd_upgrade_cluster(args: &cli::UpgradeArgs) -> anyhow::Result<()> {
    use ironcache::cluster_upgrade::inventory;
    use ironcache::cluster_upgrade::nodes::Servers;
    use ironcache::cluster_upgrade::programs::Installer;
    use ironcache::cluster_upgrade::roll::{Limits, Roll};
    use std::time::Duration;

    let (path, version) = args.require_cluster_inputs().map_err(anyhow::Error::msg)?;
    let nodes =
        inventory::load(path).with_context(|| format!("the inventory {}", path.display()))?;
    let installer = match args.actuator_command.as_deref() {
        None => Installer::Ssh,
        Some(command) => {
            Installer::from_template(command).context("--actuator-command is empty")?
        }
    };
    let limits = Limits {
        most_missing: args.max_lag,
        looks: args.max_ticks,
    };
    let servers = Servers::new(Duration::from_secs(args.per_node_timeout), installer);
    let mut roll = Roll::new(servers, nodes, version, limits);

    if args.dry_run {
        let steps = roll.preview().context("nothing was changed")?;
        for (step, number) in steps.iter().zip(1..) {
            say(&format!("{number}. {step}"));
        }
        say(&format!(
            "Nothing was changed. After {} steps all nodes would have {version}.",
            steps.len()
        ));
        return Ok(());
    }
    roll.run(&mut say).with_context(|| {
        "the upgrade of the cluster has stopped. Run the same command again, and it goes on from here"
    })?;
    say(&format!(
        "All nodes have {version}, and all replicas have a complete copy."
    ));
    Ok(())
}

/// Resolve the upgrade's binary source into a `(binary, sha256sums)` pair plus the optional fetch
/// guard. EXACTLY ONE source must be given (#394):
/// - LOCAL: `--binary <path>` + `--sha256sums <path>`, where the path is a release archive or a bare binary.
/// - REMOTE explicit: `--from-url <url>` + `--sums-url <url>`.
/// - REMOTE GitHub: `--to <version|latest>` (+ optional `--repo`), which resolves this platform's
///   asset URLs itself.
///
/// A release archive is verified (after the download, on the remote paths), its binary is extracted, and the
/// [`fetch::Fetched`] guard returned (its temp dir must outlive the run).
fn resolve_upgrade_source(
    args: &cli::UpgradeArgs,
) -> anyhow::Result<(
    std::path::PathBuf,
    std::path::PathBuf,
    Option<ironcache::upgrade::fetch::Fetched>,
)> {
    use ironcache::upgrade::fetch;

    let from_archive = |release: fetch::Fetched| {
        let (binary, sums) = (release.binary.clone(), release.sha256sums.clone());
        (binary, sums, Some(release))
    };

    // Exactly one of the three source modes must be selected.
    let n_sources = [
        args.binary.is_some(),
        args.from_url.is_some(),
        args.to.is_some(),
    ]
    .into_iter()
    .filter(|&m| m)
    .count();
    if n_sources == 0 {
        anyhow::bail!(
            "a binary source is required: `--binary <path> --sha256sums <path>` (local), \
             `--from-url <url> --sums-url <url>` (remote), or `--to <tag|latest>` (GitHub)"
        );
    }
    if n_sources > 1 {
        anyhow::bail!(
            "the sources --binary, --from-url, and --to are mutually exclusive; choose exactly ONE"
        );
    }

    // REMOTE GitHub: `--to <version|latest>` -> resolve this platform's asset URLs, then fetch.
    if let Some(spec) = args.to.as_deref() {
        let repo = args.repo.as_deref().unwrap_or(fetch::DEFAULT_UPGRADE_REPO);
        let plat = fetch::target_plat().ok_or_else(|| {
            anyhow::anyhow!(
                "this platform has no published release asset (the release ships Linux musl/glibc on \
                 amd64/arm64); use --from-url or --binary instead"
            )
        })?;
        let bounds = fetch::FetchBounds::default();
        let tag = if spec.eq_ignore_ascii_case("latest") {
            say(&format!("upgrade: resolving the latest release of {repo}"));
            fetch::resolve_latest_tag(repo, bounds).context("resolving the latest release tag")?
        } else {
            spec.to_owned()
        };
        let version = fetch::version_from_tag(&tag);
        let (tarball_url, sums_url) = fetch::github_release_urls(repo, &tag, version, plat);
        say(&format!("upgrade: fetching {tarball_url}"));
        let fetched = fetch::fetch_release(&tarball_url, &sums_url, bounds)
            .context("fetching the release from GitHub")?;
        return Ok(from_archive(fetched));
    }

    // REMOTE explicit: `--from-url <url>` + `--sums-url <url>`.
    if let Some(url) = args.from_url.as_deref() {
        let sums_url = args.sums_url.as_deref().ok_or_else(|| {
            anyhow::anyhow!(
                "--from-url requires --sums-url (the SHA256SUMS URL that vouches for the tarball)"
            )
        })?;
        if args.sha256sums.is_some() {
            anyhow::bail!(
                "--sha256sums is for the local --binary source; use --sums-url with --from-url"
            );
        }
        say(&format!("upgrade: fetching {url}"));
        let fetched = fetch::fetch_release(url, sums_url, fetch::FetchBounds::default())
            .context("fetching the release over HTTPS")?;
        say(&format!(
            "upgrade: fetched + verified the tarball; installing the extracted binary {}",
            fetched.binary.display()
        ));
        return Ok(from_archive(fetched));
    }

    // LOCAL: `--binary <path>` + `--sha256sums <path>`.
    let binary = args
        .binary
        .clone()
        .expect("exactly one source selected; binary is it");
    let sums = args
        .sha256sums
        .clone()
        .ok_or_else(|| anyhow::anyhow!("--binary requires --sha256sums"))?;
    if fetch::is_release_archive(&binary) {
        say(&format!("upgrade: unpacking {}", binary.display()));
        let release = fetch::unpack_release(&binary, &sums, fetch::FetchBounds::default())
            .context("unpacking the release archive")?;
        return Ok(from_archive(release));
    }
    Ok((binary, sums, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::level_filters::LevelFilter;

    /// Parse an `ironcache upgrade ...` argv into its [`cli::UpgradeArgs`] (via the real clap surface).
    fn parse_upgrade(argv: &[&str]) -> cli::UpgradeArgs {
        use clap::Parser as _;
        let full: Vec<&str> = std::iter::once("ironcache")
            .chain(std::iter::once("upgrade"))
            .chain(argv.iter().copied())
            .collect();
        match cli::Cli::try_parse_from(full)
            .expect("upgrade args parse")
            .command
        {
            Some(cli::Command::Upgrade(a)) => a,
            other => panic!("expected the upgrade subcommand, got {other:?}"),
        }
    }

    #[test]
    fn resolve_source_local_returns_the_paths() {
        let args = parse_upgrade(&["--binary", "/tmp/ic", "--sha256sums", "/tmp/SUMS"]);
        let (bin, sums, fetched) = resolve_upgrade_source(&args).expect("local mode resolves");
        assert_eq!(bin, std::path::PathBuf::from("/tmp/ic"));
        assert_eq!(sums, std::path::PathBuf::from("/tmp/SUMS"));
        assert!(fetched.is_none(), "local mode does not fetch");
    }

    #[test]
    fn a_cause_is_named_only_once() {
        let words = |causes: &[&str]| {
            let (last, rest) = causes.split_last().unwrap();
            let mut err = anyhow::anyhow!("{last}");
            for text in rest.iter().rev() {
                err = err.context((*text).to_owned());
            }
            in_words(&err)
        };
        assert_eq!(words(&["no such file"]), "no such file");
        assert_eq!(words(&["a", "b"]), "a\n\nCaused by:\n    b");
        assert_eq!(words(&["a", "b", "c"]), "a\n\nCaused by:\n    b\n    c");
        assert_eq!(
            words(&["reading x: no such file", "no such file"]),
            "reading x: no such file"
        );
        assert_eq!(
            words(&[
                "unpacking",
                "checking: reading x: no such file",
                "reading x: no such file",
                "no such file"
            ]),
            "unpacking\n\nCaused by:\n    checking: reading x: no such file"
        );
    }

    #[test]
    fn a_local_release_archive_is_unpacked() {
        let archive = "/nowhere/ironcache-1.2.3-linux-amd64-musl.tar.gz";
        let args = parse_upgrade(&["--binary", archive, "--sha256sums", "/nowhere/SHA256SUMS"]);
        let err = resolve_upgrade_source(&args).expect_err("there is no such file");
        let err = format!("{err:#}");
        assert!(err.contains("unpacking") && err.contains(archive), "{err}");
    }

    #[test]
    fn resolve_source_binary_without_sums_errors() {
        let args = parse_upgrade(&["--binary", "/tmp/ic"]);
        let err = resolve_upgrade_source(&args).expect_err("--binary needs --sha256sums");
        assert!(
            err.to_string().contains("--binary requires --sha256sums"),
            "{err}"
        );
    }

    #[test]
    fn resolve_source_from_url_without_sums_url_errors() {
        let args = parse_upgrade(&["--from-url", "https://x/a.tar.gz"]);
        let err = resolve_upgrade_source(&args).expect_err("--from-url needs --sums-url");
        assert!(
            err.to_string().contains("--from-url requires --sums-url"),
            "{err}"
        );
    }

    #[test]
    fn resolve_source_both_modes_is_rejected() {
        let args = parse_upgrade(&[
            "--binary",
            "/tmp/ic",
            "--sha256sums",
            "/tmp/SUMS",
            "--from-url",
            "https://x/a.tar.gz",
            "--sums-url",
            "https://x/SHA256SUMS",
        ]);
        let err = resolve_upgrade_source(&args).expect_err("cannot mix local + remote");
        assert!(err.to_string().contains("mutually exclusive"), "{err}");
    }

    #[test]
    fn resolve_source_no_source_is_rejected() {
        let args = parse_upgrade(&[]);
        let err = resolve_upgrade_source(&args).expect_err("a source is required");
        assert!(
            err.to_string().contains("a binary source is required"),
            "{err}"
        );
    }

    #[test]
    fn resolve_source_to_conflicts_with_other_sources() {
        // --to is mutually exclusive with --binary (checked before any platform/network work).
        let args = parse_upgrade(&[
            "--to",
            "latest",
            "--binary",
            "/tmp/ic",
            "--sha256sums",
            "/tmp/S",
        ]);
        let err = resolve_upgrade_source(&args).expect_err("--to + --binary is rejected");
        assert!(err.to_string().contains("mutually exclusive"), "{err}");
        // And with --from-url.
        let args2 = parse_upgrade(&[
            "--to",
            "2026.0701.1",
            "--from-url",
            "https://x/a.tgz",
            "--sums-url",
            "https://x/S",
        ]);
        let err2 = resolve_upgrade_source(&args2).expect_err("--to + --from-url is rejected");
        assert!(err2.to_string().contains("mutually exclusive"), "{err2}");
    }

    /// On a platform with no published release asset (e.g. macOS), `--to` fails at the platform check
    /// BEFORE any network access. On Linux CI `target_plat` is `Some`, so this path would try to reach
    /// GitHub; gate the assertion to non-Linux so it is deterministic (the happy path is covered by
    /// the fetch unit tests).
    #[cfg(not(target_os = "linux"))]
    #[test]
    fn resolve_source_to_on_unsupported_platform_errors_before_network() {
        let args = parse_upgrade(&["--to", "latest"]);
        let err = resolve_upgrade_source(&args).expect_err("no asset for this platform");
        assert!(
            err.to_string().contains("no published release asset"),
            "{err}"
        );
    }

    #[test]
    fn parse_log_level_maps_the_vocabulary() {
        assert_eq!(parse_log_level("error"), (LevelFilter::ERROR, false));
        assert_eq!(parse_log_level("warn"), (LevelFilter::WARN, false));
        assert_eq!(parse_log_level("warning"), (LevelFilter::WARN, false));
        assert_eq!(parse_log_level("info"), (LevelFilter::INFO, false));
        assert_eq!(parse_log_level("debug"), (LevelFilter::DEBUG, false));
        assert_eq!(parse_log_level("trace"), (LevelFilter::TRACE, false));
        // Case-insensitive.
        assert_eq!(parse_log_level("INFO"), (LevelFilter::INFO, false));
        assert_eq!(parse_log_level("Debug"), (LevelFilter::DEBUG, false));
    }

    #[test]
    fn parse_log_level_unknown_falls_back_to_info() {
        let (level, unknown) = parse_log_level("loud");
        assert_eq!(level, LevelFilter::INFO);
        assert!(unknown, "an unrecognized level must flag the fallback");
    }

    #[test]
    fn parse_log_level_filters_debug_at_info() {
        // A debug-line is SUPPRESSED at info (info is less verbose) and VISIBLE at debug. We assert
        // the relation on the LevelFilter the subscriber installs from the flag: DEBUG > INFO, so a
        // DEBUG event passes the debug filter but not the info filter.
        let (info, _) = parse_log_level("info");
        let (debug, _) = parse_log_level("debug");
        assert!(
            tracing::Level::DEBUG <= debug,
            "a debug event must pass the debug filter"
        );
        assert!(
            tracing::Level::DEBUG > info,
            "a debug event must be suppressed at info"
        );
    }

    #[test]
    fn install_tracing_does_not_panic() {
        // Installing the subscriber from the flag must not panic (a second install in the same
        // process is ignored). This also exercises the unknown-level branch.
        install_tracing("info");
        install_tracing("nonsense");
    }

    /// With a setting that it cannot follow, jemalloc stops before it makes the arenas for the threads, and every
    /// allocation takes a lock.
    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn the_allocator_has_finished_its_start() {
        let arenas = tikv_jemalloc_ctl::arenas::narenas::read().unwrap();
        let processors = std::thread::available_parallelism().unwrap().get();
        assert!(arenas > 1 || processors == 1, "{arenas} arena");
        let purges_on_its_own = tikv_jemalloc_ctl::opt::background_thread::read().unwrap();
        assert_eq!(purges_on_its_own, !cfg!(target_vendor = "apple"));
    }

    /// The memory of a value of 16 MB is there for the next one, and that of a huge value goes back at once.
    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn the_allocator_keeps_large_blocks_but_no_huge_ones() {
        let held = || {
            tikv_jemalloc_ctl::epoch::advance().unwrap();
            tikv_jemalloc_ctl::stats::resident::read().unwrap()
        };
        let stays_of = |bytes: usize| {
            let before = held();
            drop(std::hint::black_box(vec![1_u8; bytes]));
            held().saturating_sub(before)
        };
        let (large, huge) = (stays_of(16 << 20), stays_of(64 << 20));
        assert!(large >= 12 << 20, "only {large} bytes of 16 MB");
        assert!(huge <= 16 << 20, "still {huge} bytes of 64 MB");
    }

    // The exported `malloc_conf` string (#512, ADR-0006). Asserts the compile-time
    // string always carries the ADR-0006 background-purge + decay defaults, and that
    // the `thp:` huge-page token appears IF AND ONLY IF this is a Linux build with the
    // default-off `hugepages` feature on. This locks in the Linux gating (no `thp:`
    // token on non-Linux, so no jemalloc "Invalid conf pair" warning there) and the
    // opt-in default (no `thp:` token without the feature). Gated to non-MSVC, where
    // the `MALLOC_CONF_CSTR` const (and jemalloc itself) exist.
    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn malloc_conf_carries_thp_only_on_linux_with_the_hugepages_feature() {
        let conf = MALLOC_CONF_CSTR
            .to_str()
            .expect("malloc_conf is valid UTF-8");
        // The ADR-0006 defaults are always present, except what a Mac does not have.
        assert_eq!(
            conf.contains("background_thread:true"),
            !cfg!(target_vendor = "apple"),
            "malloc_conf keeps the background purge thread: {conf}"
        );
        assert!(
            conf.contains("dirty_decay_ms:5000"),
            "malloc_conf keeps the sub-10 s dirty decay: {conf}"
        );
        // THP is present exactly when Linux AND the hugepages feature are both on.
        let want_thp = cfg!(target_os = "linux") && cfg!(feature = "hugepages");
        assert_eq!(
            conf.contains("thp:always"),
            want_thp,
            "thp:always present iff Linux + hugepages feature (was {conf:?})"
        );
        // No `thp:` token at all off that path, so non-Linux jemalloc never warns.
        if !want_thp {
            assert!(
                !conf.contains("thp:"),
                "no thp token unless Linux + hugepages: {conf}"
            );
        }
    }
}

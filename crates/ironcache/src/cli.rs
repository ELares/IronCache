// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clap CLI surface (CLI_BINARY.md, ADR-0020).
//!
//! One binary, six modes: `server | cli | bench | check | config | upgrade`, with
//! global root flags (`--config`, `--bind`, `--port`, `--log-level`,
//! `--metrics-addr`). The `redis-cli` argv[0] alias forwards to `cli`
//! (ADR-0020 "convenience, not the primary dispatch").

use clap::{Parser, Subcommand};
use ironcache_runtime::{ClientTls, TlsConfigError, tls_for};
use std::ffi::OsString;
use std::net::IpAddr;
use std::path::PathBuf;

/// The version string reported by `--version`/`-V` and the server boot banner.
///
/// Prefers the compile-time `IRONCACHE_BUILD_VERSION` (the rolling-release
/// workflow stamps the calendar version `YYYY.MMDD.N` there, see RELEASING.md)
/// and otherwise the workspace package version `CARGO_PKG_VERSION` (the normal
/// dev/CI/test case, where the lockfile pins every crate at `0.0.0`).
/// `option_env!` is read at compile time and never touches `Cargo.lock`, so it
/// cannot break `cargo build --locked` the way bumping the `Cargo.toml` version
/// would. `build.rs` emits `rerun-if-env-changed=IRONCACHE_BUILD_VERSION`, so a
/// cached target still re-stamps when the variable changes rather than baking a
/// stale value.
pub const BUILD_VERSION: &str = match option_env!("IRONCACHE_BUILD_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

/// Top-level CLI. The default subcommand (none given) is `server`, matching
/// `ironcache server` zero-config boot (CLI_BINARY.md).
#[derive(Debug, Parser)]
#[command(
    name = "ironcache",
    version = BUILD_VERSION,
    about = "The most efficient Redis-compatible cache, in one static binary.",
    propagate_version = true
)]
pub struct Cli {
    /// Path to a TOML config file, which has to exist. Without this option the file is
    /// `/etc/ironcache/ironcache.toml`, if there is one.
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Bind address override (root flag, highest non-runtime precedence).
    #[arg(long, global = true, value_name = "IP")]
    pub bind: Option<IpAddr>,

    /// Port override.
    #[arg(long, global = true, value_name = "PORT")]
    pub port: Option<u16>,

    /// Log level (reserved; structured logging lands with observability).
    #[arg(long, global = true, value_name = "LEVEL", default_value = "info")]
    pub log_level: String,

    /// Metrics / health endpoint bind (serves `/metrics`, `/livez`, `/readyz`). Absent means the
    /// DEFAULT localhost bind [`DEFAULT_METRICS_ADDR`] (`127.0.0.1:9091`), so a Prometheus scrape and
    /// the k8s probes work out of the box WITHOUT exposing the ops port publicly (#555, the
    /// tunability principle: env-dependent tradeoffs default SAFE, not off). Override with any
    /// `host:port` (e.g. `0.0.0.0:9121` to expose it behind a network policy), or DISABLE the
    /// endpoint with `off` (also `none` / `disabled` / an empty value). Resolution lives in
    /// [`effective_metrics_addr`].
    #[arg(long, global = true, value_name = "ADDR")]
    pub metrics_addr: Option<String>,

    /// Shard count override (defaults to available parallelism).
    #[arg(long, global = true, value_name = "N")]
    pub shards: Option<usize>,

    /// Per-shard async I/O backend: `tokio` (default, portable), or on Linux `io_uring_raw` (in the
    /// published binaries) or `io_uring`. Each of these requires the build feature of its name and
    /// TLS off, and falls back to tokio otherwise.
    #[arg(long, global = true, value_name = "BACKEND")]
    pub runtime: Option<String>,

    /// Dedicated persist core (#589): which CPU core(s) the off-datapath `ic-persist` thread pins to
    /// during a save, so its encode stops stealing a serving core. `off` (default, no pin), `auto`
    /// (reserve the highest core of the process cpuset), or an explicit cpu list (`8`, `6-7`,
    /// `6-7,10`). Linux-only (a no-op elsewhere). Env `IRONCACHE_PERSIST_CPU`; TOML `persist_cpu`.
    #[arg(long, global = true, value_name = "off|auto|LIST")]
    pub persist_cpu: Option<String>,

    /// #527 config-rollback ESCAPE HATCH: boot past an UNKNOWN config-file key with a loud warning
    /// (one line per key, naming it) instead of hard-failing. OFF by default (strict, so a typo is
    /// caught in normal ops); turn it ON only for a DOWNGRADE, where an old binary must start past a
    /// forward-incompatible key a newer build wrote into the config file rather than bricking the
    /// rollback. Env `IRONCACHE_IGNORE_UNKNOWN_CONFIG_KEYS`; TOML `ignore_unknown_config_keys`. It
    /// relaxes unknown KEYS only -- a malformed file or a bad VALUE still fails boot.
    #[arg(long, global = true)]
    pub ignore_unknown_config_keys: bool,

    /// The subcommand. Absent means `server`.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// The six modes (ADR-0020).
// The `Upgrade` variant carries the (intentionally flat, many-flag) `UpgradeArgs`, so it is far larger
// than the unit variants. This enum is parsed ONCE at process start, not stored in bulk, so the size
// difference is immaterial and boxing it would only obscure the clap `Subcommand` derive.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the cache server (the daemon). This is the default mode.
    Server,
    /// Send one command to a server, and print the answer as `redis-cli` does: `ironcache cli CLUSTER NODES`. If the answer
    /// is an error, this ends with one.
    ///
    /// Without a command, or with only `PING`, it asks whether the server answers, for the health checks of containers. There
    /// an error is an answer, too: the server may want a login.
    ///
    /// It has no prompt, and does not read commands from its standard input. Under the name `redis-cli` it is the same
    /// program.
    // Without the short help, because `-h` is the host, as in redis-cli.
    #[command(disable_help_flag = true)]
    Cli(CliArgs),
    /// Benchmark harness. It is not built yet (#8), and this ends with an error.
    Bench,
    /// Validate config and run a self-check.
    Check,
    /// Print the effective configuration.
    Config,
    /// Self-update: swap the on-disk binary to a new version and restart the systemd-managed
    /// server onto it, DATA-SAFELY (SAVE-first + lossless write-freeze) and SAFELY (sha256 INTEGRITY,
    /// minisign AUTHENTICITY once a public key is pinned #386, health-gate, auto-rollback).
    /// Operator-run + privileged; NOT a RESP surface. Ctrl-C calls it off until the binaries are
    /// swapped; then it goes on until one of them runs as it should.
    Upgrade(UpgradeArgs),
}

/// How to recognize a server that has `tls = "on"`.
#[derive(Debug, clap::Args)]
pub struct TlsArgs {
    /// For a server with `tls = "on"`: connect with TLS, and make sure that it is the right server. In this PEM file is
    /// the certificate of the server itself, or that of the authority which has signed it.
    #[arg(id = "tls_ca", long = "tls-ca", value_name = "FILE")]
    pub ca: Option<PathBuf>,

    /// With `--tls-ca`: the name or the IP address that the certificate is for, if that is not the host in the address of
    /// the server.
    #[arg(
        id = "tls_name",
        long = "tls-name",
        value_name = "NAME",
        requires = "tls_ca"
    )]
    pub name: Option<String>,

    /// Instead of `--tls-ca`: connect with TLS, and take any certificate. Whoever gets in between can read everything,
    /// also a password.
    #[arg(id = "tls_insecure_skip_verify", long = "tls-insecure-skip-verify")]
    pub insecure_skip_verify: bool,
}

impl TlsArgs {
    /// How to connect with the server at this address, `None` for without TLS.
    ///
    /// # Errors
    /// The file is no good, or this is no name.
    pub fn for_server(&self, address: &str) -> Result<Option<ClientTls>, TlsConfigError> {
        let (ca, name) = (self.ca.as_deref(), self.name.as_deref());
        tls_for(address, ca, name, self.insecure_skip_verify)
    }
}

/// Arguments for `ironcache cli`, those before the command. Their short names are those of redis-cli.
#[derive(Debug, clap::Args)]
pub struct CliArgs {
    /// Host to connect to.
    #[arg(short = 'h', long, default_value = "127.0.0.1")]
    pub host: String,
    /// Port to connect to.
    #[arg(short = 'p', long, default_value_t = ironcache_config::DEFAULT_PORT)]
    pub port: u16,
    /// The number of the database, if that is not 0.
    #[arg(short = 'n', value_name = "DB")]
    pub database: Option<u32>,

    /// The user to log in as, if that is not `default`.
    #[arg(long, value_name = "NAME")]
    pub user: Option<String>,
    /// A file with the password. Without this option it is taken from the environment: `REDISCLI_AUTH`, or in the container
    /// of a server its own `IRONCACHE_REQUIREPASS`.
    #[arg(long, value_name = "PATH")]
    pub auth_file: Option<PathBuf>,

    #[command(flatten)]
    pub tls: TlsArgs,

    /// The command and its arguments. All options have to come before it.
    #[arg(value_name = "COMMAND", trailing_var_arg = true)]
    pub command: Vec<OsString>,

    /// Print help.
    #[arg(long, action = clap::ArgAction::Help)]
    pub help: Option<bool>,
}

/// Arguments for `ironcache upgrade` (the #387 mechanism). `--binary` + `--sha256sums` are the v1
/// local source + integrity manifest; the swap target, unit, health, auth, and rollback knobs all
/// have safe defaults.
// The four flag fields (`--no-rollback`, `--yes`, `--allow-same`, `--no-freeze`) are independent
// operator toggles on a clap argument bag, not a state machine; the bool-per-flag shape is the clap
// idiom and the clearest surface here.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, clap::Args)]
pub struct UpgradeArgs {
    /// Path to the release archive to install, as it was published
    /// (`ironcache-<version>-linux-<arch>-<libc>.tar.gz`; the LOCAL source). Its sha256 must match its
    /// entry in `--sha256sums`. A bare binary works too, but the published `SHA256SUMS` only lists the
    /// archives. The new binary must run + report a version. Mutually exclusive with the remote
    /// `--from-url` fetch (#394); exactly one source must be given.
    #[arg(long, value_name = "PATH")]
    pub binary: Option<PathBuf>,

    /// Path to the release `SHA256SUMS` to verify `--binary` against (its sha256 must equal the
    /// entry whose file name matches `--binary`'s basename). Its signature, `SHA256SUMS.minisig`, has
    /// to be next to it. Required with `--binary`.
    #[arg(long, value_name = "PATH")]
    pub sha256sums: Option<PathBuf>,

    /// REMOTE source (#394): fetch the release TARBALL from this HTTPS URL instead of a local
    /// `--binary`. The tarball is downloaded (bounded), verified against the `--sums-url`
    /// `SHA256SUMS`, and its `ironcache` binary extracted, then installed through the SAME verified /
    /// SAVE-first / health-gated / auto-rollback flow as the local path. Requires `--sums-url`;
    /// mutually exclusive with `--binary`.
    #[arg(long, value_name = "URL")]
    pub from_url: Option<String>,

    /// The HTTPS URL of the release `SHA256SUMS` that vouches for the `--from-url` tarball. Required
    /// when `--from-url` is given.
    #[arg(long, value_name = "URL")]
    pub sums_url: Option<String>,

    /// REMOTE source (#394): fetch a specific release TAG or `latest` from GitHub Releases. The value
    /// is the git TAG: a rolling build is tagged by its calendar version (e.g. `2026.0701.1`), while a
    /// formal release is tagged `vX.Y.Z` (INCLUDE the leading `v` -- `--to v1.2.3`, NOT `--to 1.2.3`,
    /// even though `ironcache --version` prints the bare `1.2.3`). Resolves this platform's asset URL
    /// (+ the `SHA256SUMS`), then downloads / verifies / extracts / installs it exactly like
    /// `--from-url`. `latest` follows the `releases/latest` redirect to the newest rolling build.
    /// Mutually exclusive with `--binary` and `--from-url`.
    #[arg(long, value_name = "TAG|latest")]
    pub to: Option<String>,

    /// The `owner/repo` to fetch `--to` from (default `ELares/IronCache`).
    #[arg(long, value_name = "OWNER/REPO")]
    pub repo: Option<String>,

    /// The program to replace, which has to be the one that the unit runs (`ExecStart`). The old one
    /// is kept next to it, with `.old` at the end of its name.
    #[arg(long, value_name = "PATH", default_value = "/usr/local/bin/ironcache")]
    pub target: PathBuf,

    /// The systemd unit to restart onto the new binary.
    #[arg(long, value_name = "NAME", default_value = "ironcache")]
    pub unit: String,

    /// The ops endpoint serving `/readyz` to health-probe after the restart.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:9121")]
    pub readyz_addr: String,

    /// Where the server serves its clients (`host:port`), for the SAVE, and to ask which version runs.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:6379")]
    pub resp_addr: String,

    /// The user to log in as, if that is not `default`. It needs `+ping +info +save +lastsave +client|pause
    /// +client|unpause +config|get +config|set`.
    #[arg(long, value_name = "NAME")]
    pub user: Option<String>,

    /// Path to a file holding the password of this user (kept out of argv/logs; the password is read
    /// from this FILE, never passed on the command line).
    #[arg(long, value_name = "PATH")]
    pub auth_file: Option<PathBuf>,

    #[command(flatten)]
    pub tls: TlsArgs,

    /// How long (seconds) the new server may take until it is ready. Then it has to stay up for five
    /// seconds more. If it does not, the old version is put back. The time in which it loads its data
    /// does not count, up to ten times the `--save-timeout`.
    #[arg(long, value_name = "SECS", default_value_t = 30)]
    pub health_timeout: u64,

    /// How long (seconds) the running server may take for its SAVE before the upgrade is called off.
    /// Writes wait meanwhile. A large data set on a slow disk needs more. The new server may take ten
    /// times as long to load it.
    #[arg(long, value_name = "SECS", default_value_t = 60)]
    pub save_timeout: u64,

    /// Skip auto-rollback on a failed health gate: leave the new binary in place and report failure
    /// (for an operator who wants to debug the new binary in situ).
    #[arg(long)]
    pub no_rollback: bool,

    /// Skip the confirm prompt. ALSO permits proceeding when persistence is not configured
    /// (accepting the in-memory data loss across the restart) and with a same-version target.
    #[arg(long)]
    pub yes: bool,

    /// Permit upgrading to the SAME version already installed (a re-install / repair) without
    /// `--yes`. Off by default, since a same-version upgrade is usually a mistake.
    #[arg(long)]
    pub allow_same: bool,

    /// Opt OUT of the lossless write-freeze (#388). By default `ironcache upgrade` issues a node-wide
    /// `CLIENT PAUSE WRITE` before the final SAVE so NO acknowledged write is lost across the upgrade.
    /// `--no-freeze` skips that (SAVE-first only). A server from a release that does not have
    /// `shutdown_save_timeout_secs` then loses the writes that it still acknowledges after the SAVE,
    /// which it can do for up to 5 seconds; a newer one saves them when it is stopped. For a
    /// read-mostly or rebuildable cache where availability matters more than that.
    #[arg(long)]
    pub no_freeze: bool,

    /// Restart the server even if it has a `handoff_socket`. Without this the upgrade ends before anything
    /// has changed then, because such a server can be upgraded without a restart (live upgrade, SIGUSR1).
    /// This command cannot do that.
    #[arg(long)]
    pub restart: bool,

    /// Upgrade all nodes of a cluster (`cluster_mode = "raft"`), one after the other, while clients go on
    /// reading and writing. Needs `--inventory` and `--to`. Every primary must have a replica, which takes its
    /// place before it is stopped. The command can be broken off at any time: run again, it goes on where it was.
    /// None of the options above matter then, because they are about the server on this machine. How to log in at the
    /// nodes is in the inventory.
    #[arg(long, conflicts_with_all = ["user", "auth_file", "tls_ca", "tls_insecure_skip_verify"])]
    pub cluster: bool,

    /// With `--cluster`: a TOML file with all nodes of the cluster, also those without data. Each `[[node]]` has an
    /// `id`, a `resp_addr`, an `ssh_target` and an `upgrade_source`, a `user` and an `auth` (the password) if it needs a
    /// login, and a `tls_ca` and a `tls_name` like the options above if it has `tls = "on"`.
    #[arg(long, value_name = "FILE")]
    pub inventory: Option<PathBuf>,

    /// With `--cluster`: only show the steps, and change nothing.
    #[arg(long)]
    pub dry_run: bool,

    /// With `--cluster`: how a node gets its new version, if not with
    /// `ssh <ssh_target> ironcache upgrade <upgrade_source> --yes`. In the words of this command `{id}`,
    /// `{source}` and `{target}` stand for the `id`, the `upgrade_source` and the `ssh_target` of the node. It
    /// must end with 0 only when the node runs with the new version, such as
    /// `docker compose up -d --force-recreate --wait {id}`.
    #[arg(long, value_name = "COMMAND")]
    pub actuator_command: Option<String>,

    /// With `--cluster`: go on only while no replica lacks more changes than this. With 0 it is enough that each of
    /// them is connected and has a complete copy.
    #[arg(long, value_name = "N", default_value_t = 0)]
    pub max_lag: u64,

    /// With `--cluster`: how long (in seconds) a node may take for an answer.
    #[arg(long, value_name = "SECS", default_value_t = 30)]
    pub per_node_timeout: u64,

    /// With `--cluster`: how many times to look at the cluster, twice in a second, while there is nothing to do but
    /// wait, for example until a replica has a complete copy. Then the upgrade stops. (7200: an hour.)
    #[arg(long, value_name = "N", default_value_t = 7200)]
    pub max_ticks: usize,
}

impl UpgradeArgs {
    /// The inventory and the new version, which `--cluster` needs.
    ///
    /// # Errors
    /// What is missing.
    pub fn require_cluster_inputs(&self) -> Result<(&std::path::Path, &str), String> {
        let inventory = self.inventory.as_deref().ok_or_else(|| {
            "`--cluster` needs `--inventory <FILE>`, a file with all nodes of the cluster"
                .to_owned()
        })?;
        let target = self.to.as_deref().ok_or_else(|| {
            "`--cluster` needs `--to <TAG>`, the version that the nodes will have".to_owned()
        })?;
        Ok((inventory, target))
    }
}

/// The DEFAULT metrics / health endpoint bind (#555). A LOCALHOST address so `/metrics`, `/livez`,
/// and `/readyz` are scrapable out of the box WITHOUT exposing the ops port publicly, per the
/// tunability principle (env-dependent tradeoffs default SAFE, not off). Override with any
/// `host:port` (e.g. `0.0.0.0:9121` to expose it behind a network policy) or disable it with `off`;
/// [`effective_metrics_addr`] applies the policy. Chosen distinct from the RESP port (6379) and from
/// the deployment artifacts' publicly-exposed `9121` so a local default cannot collide with them.
pub const DEFAULT_METRICS_ADDR: &str = "127.0.0.1:9091";

/// Resolve the EFFECTIVE metrics bind from the (optional) `--metrics-addr` value:
///
///   * absent (`None`) -> the default localhost bind [`DEFAULT_METRICS_ADDR`] (endpoint ON),
///   * a disable sentinel (`off` / `none` / `disabled` / empty, case-insensitive) -> `None` (OFF),
///   * any other value -> that `host:port` (the operator's override).
///
/// This is the single place the default-on-localhost policy is applied, keeping it OVERRIDABLE and
/// DISABLE-ABLE (the tunability principle: never a baked-in one-way choice). `None` in the return
/// means the endpoint is disabled and no listener is bound.
#[must_use]
pub fn effective_metrics_addr(raw: Option<&str>) -> Option<&str> {
    let value = raw.unwrap_or(DEFAULT_METRICS_ADDR).trim();
    let disabled = value.is_empty()
        || value.eq_ignore_ascii_case("off")
        || value.eq_ignore_ascii_case("none")
        || value.eq_ignore_ascii_case("disable")
        || value.eq_ignore_ascii_case("disabled");
    if disabled { None } else { Some(value) }
}

/// Returns true when the binary was invoked under a `redis-cli` basename, in
/// which case dispatch forwards to `cli` (ADR-0020 alias).
#[must_use]
pub fn invoked_as_redis_cli(argv0: &str) -> bool {
    let base = std::path::Path::new(argv0)
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    // Strip a trailing .exe for the Windows case.
    let base = base.strip_suffix(".exe").unwrap_or(&base);
    base == "redis-cli"
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_definition_is_valid() {
        // Catches arg-conflict / id-collision bugs at test time.
        Cli::command().debug_assert();
    }

    #[test]
    fn build_version_matches_option_env_fallback() {
        // BUILD_VERSION is IRONCACHE_BUILD_VERSION when the rolling-release
        // workflow stamps it, and CARGO_PKG_VERSION otherwise. Mirror that exact
        // fallback so this holds in both worlds (dev/CI where the var is unset,
        // and a stamped release build where it is set).
        let expected = option_env!("IRONCACHE_BUILD_VERSION").unwrap_or(env!("CARGO_PKG_VERSION"));
        assert_eq!(BUILD_VERSION, expected);
        assert!(!BUILD_VERSION.is_empty());
    }

    #[test]
    fn clap_version_is_wired_to_build_version() {
        // The `version = BUILD_VERSION` attribute must actually reach clap, so
        // `--version` prints the stamped build and not Cargo's `0.0.0`.
        assert_eq!(Cli::command().get_version(), Some(BUILD_VERSION));
    }

    #[test]
    fn redis_cli_alias_detection() {
        assert!(invoked_as_redis_cli("redis-cli"));
        assert!(invoked_as_redis_cli("/usr/local/bin/redis-cli"));
        assert!(invoked_as_redis_cli("redis-cli.exe"));
        assert!(!invoked_as_redis_cli("ironcache"));
        assert!(!invoked_as_redis_cli("/opt/ironcache"));
    }

    #[test]
    fn parses_server_with_flags() {
        let cli = Cli::try_parse_from(["ironcache", "--port", "7000", "server"]).unwrap();
        assert_eq!(cli.port, Some(7000));
        assert!(matches!(cli.command, Some(Command::Server)));
    }

    #[test]
    fn parses_ignore_unknown_config_keys_flag() {
        // #527 config-rollback escape hatch: OFF by default, ON when the flag is present (a global
        // flag, so it works before OR after the subcommand).
        let off = Cli::try_parse_from(["ironcache", "server"]).unwrap();
        assert!(!off.ignore_unknown_config_keys, "strict by default");
        let on =
            Cli::try_parse_from(["ironcache", "--ignore-unknown-config-keys", "server"]).unwrap();
        assert!(on.ignore_unknown_config_keys, "flag flips the hatch on");
    }

    #[test]
    fn no_subcommand_is_allowed() {
        let cli = Cli::try_parse_from(["ironcache"]).unwrap();
        assert!(cli.command.is_none());
    }

    #[test]
    fn metrics_addr_defaults_on_localhost() {
        // #555, tunability principle: an ABSENT `--metrics-addr` resolves to the localhost default
        // (endpoint ON, scrapable out of the box, not publicly exposed) -- the safe default, not off.
        assert_eq!(effective_metrics_addr(None), Some(DEFAULT_METRICS_ADDR));
        assert_eq!(effective_metrics_addr(None), Some("127.0.0.1:9091"));
    }

    #[test]
    fn metrics_addr_override_is_honored() {
        // An explicit bind overrides the default (e.g. exposing it behind a network policy).
        assert_eq!(
            effective_metrics_addr(Some("0.0.0.0:9121")),
            Some("0.0.0.0:9121")
        );
        // Surrounding whitespace is trimmed so a config-templated value is not mis-parsed.
        assert_eq!(
            effective_metrics_addr(Some("  127.0.0.1:9091  ")),
            Some("127.0.0.1:9091")
        );
    }

    /// Parse an `ironcache upgrade ...` argv into its [`UpgradeArgs`] (via the real clap surface).
    fn parse_upgrade(argv: &[&str]) -> UpgradeArgs {
        let full: Vec<&str> = ["ironcache", "upgrade"]
            .into_iter()
            .chain(argv.iter().copied())
            .collect();
        match Cli::try_parse_from(full)
            .expect("upgrade args parse")
            .command
        {
            Some(Command::Upgrade(a)) => a,
            other => panic!("expected the upgrade subcommand, got {other:?}"),
        }
    }

    #[test]
    fn cluster_flags_parse_into_the_expected_values() {
        let args = parse_upgrade(&[
            "--cluster",
            "--inventory",
            "/etc/ironcache/cluster.toml",
            "--to",
            "v1.2.3",
            "--max-lag",
            "8",
            "--per-node-timeout",
            "20",
            "--max-ticks",
            "500",
            "--dry-run",
        ]);
        assert!(args.cluster);
        assert!(args.dry_run);
        assert_eq!(
            args.inventory.as_deref(),
            Some(std::path::Path::new("/etc/ironcache/cluster.toml"))
        );
        assert_eq!(args.to.as_deref(), Some("v1.2.3"));
        assert_eq!(args.max_lag, 8);
        assert_eq!(args.per_node_timeout, 20);
        assert_eq!(args.max_ticks, 500);
    }

    #[test]
    fn cluster_tuning_flags_have_sensible_defaults() {
        let args = parse_upgrade(&["--cluster", "--inventory", "/tmp/inv.toml", "--to", "v1"]);
        assert_eq!(args.max_lag, 0);
        assert_eq!(args.per_node_timeout, 30);
        assert_eq!(args.max_ticks, 7200);
        assert!(!args.dry_run);
    }

    #[test]
    fn cluster_without_inventory_is_a_clear_error() {
        let args = parse_upgrade(&["--cluster", "--to", "v1.2.3"]);
        let err = args
            .require_cluster_inputs()
            .expect_err("cluster needs --inventory");
        assert!(err.contains("--inventory"), "{err}");
    }

    #[test]
    fn cluster_without_to_is_a_clear_error() {
        let args = parse_upgrade(&["--cluster", "--inventory", "/tmp/inv.toml"]);
        let err = args
            .require_cluster_inputs()
            .expect_err("cluster needs --to");
        assert!(err.contains("--to"), "{err}");
    }

    /// Whoever gives one of these means it for all nodes. If it were ignored, passwords could go out in plain text.
    #[test]
    fn what_is_in_the_inventory_is_no_option_of_a_cluster() {
        let refused = |options: &[&str]| {
            let program = ["ironcache", "upgrade", "--to", "v1"];
            let words = program.iter().chain(options);
            Cli::try_parse_from(words).is_err()
        };
        for option in [
            &["--user", "a"][..],
            &["--auth-file", "a"],
            &["--tls-ca", "a"],
            &["--tls-insecure-skip-verify"],
        ] {
            assert!(!refused(option), "{option:?}");
            let of_a_cluster = [option, &["--cluster", "--inventory", "a"]].concat();
            assert!(refused(&of_a_cluster), "{option:?}");
        }
        // Without the file, nobody would check the name.
        assert!(refused(&["--tls-name", "a"]));
        assert!(!refused(&["--tls-name", "a", "--tls-ca", "a"]));
    }

    #[test]
    fn cluster_inputs_resolve_when_both_present() {
        let args = parse_upgrade(&[
            "--cluster",
            "--inventory",
            "/tmp/inv.toml",
            "--to",
            "v1.2.3",
        ]);
        let (inv, target) = args.require_cluster_inputs().expect("both present");
        assert_eq!(inv, std::path::Path::new("/tmp/inv.toml"));
        assert_eq!(target, "v1.2.3");
    }

    #[test]
    fn single_node_upgrade_still_parses_unchanged() {
        // The single-node path is untouched: no --cluster, the source flags still parse, and cluster
        // mode is off with the tuning knobs at their defaults.
        let args = parse_upgrade(&["--binary", "/tmp/ic", "--sha256sums", "/tmp/SUMS"]);
        assert!(!args.cluster, "single-node is not cluster mode");
        assert!(args.inventory.is_none());
        assert_eq!(
            args.binary.as_deref(),
            Some(std::path::Path::new("/tmp/ic"))
        );
    }

    #[test]
    fn metrics_addr_disable_sentinels_turn_it_off() {
        // The endpoint stays DISABLE-ABLE (tunability): a sentinel value binds no listener.
        for raw in [
            "off", "OFF", "Off", "none", "None", "disable", "disabled", "", "   ",
        ] {
            assert_eq!(
                effective_metrics_addr(Some(raw)),
                None,
                "'{raw}' should disable the metrics endpoint"
            );
        }
    }
}

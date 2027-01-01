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

/// The heading in the help of the options that `upgrade` and `cli` do not use.
const SETTINGS: &str = "Settings of the server (for `server`, `check` and `config`)";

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
    /// The configuration file (TOML). Without this option it is `/etc/ironcache/ironcache.toml`, if there is one.
    ///
    /// What is set in the environment (such as `IRONCACHE_PORT`) counts more than what is in the file, and an option on the
    /// command line counts more than both.
    #[arg(long, global = true, value_name = "PATH", help_heading = SETTINGS)]
    pub config: Option<PathBuf>,

    /// The IP address to listen on (default: 127.0.0.1, which only this machine can reach).
    ///
    /// `0.0.0.0` stands for all addresses of the machine. Before you use that, set a password (`requirepass`), or keep
    /// strangers away from the port in another way.
    #[arg(long, global = true, value_name = "IP", help_heading = SETTINGS)]
    pub bind: Option<IpAddr>,

    /// The port for clients (default: 6379).
    #[arg(long, global = true, value_name = "PORT", help_heading = SETTINGS)]
    pub port: Option<u16>,

    /// How much goes to the log: `error`, `warn`, `info`, `debug` or `trace`.
    #[arg(long, global = true, value_name = "LEVEL", default_value = "info")]
    pub log_level: String,

    /// Where to answer `/metrics`, `/livez` and `/readyz` by HTTP, or `off` (default: 127.0.0.1:9091).
    ///
    /// Only this machine can reach the default. For Prometheus or the probes of Kubernetes, take an address such as
    /// `0.0.0.0:9121`, and keep strangers away from it, because it asks nobody for a password.
    #[arg(long, global = true, value_name = "ADDR", help_heading = SETTINGS)]
    pub metrics_addr: Option<String>,

    /// How many shards share the keys, each with a thread of its own (default: the number of processors).
    ///
    /// Only those processors count that the server may use, so in a container with a limit it can be less than the machine
    /// has. There can be at most 256 shards.
    #[arg(long, global = true, value_name = "N", help_heading = SETTINGS)]
    pub shards: Option<usize>,

    /// How to talk to the network: `tokio`, or on Linux also `io_uring_raw` or `io_uring` (default: `tokio`).
    ///
    /// The published programs have `io_uring_raw`. For `io_uring` the program has to be built with the feature of this
    /// name. Both only work without TLS. If the chosen one does not work, the server takes `tokio`; `ironcache check` says
    /// which one it is going to be.
    #[arg(long, global = true, value_name = "BACKEND", help_heading = SETTINGS)]
    pub runtime: Option<String>,

    /// On which processors a save does its work, so that it can leave the others to the clients (only on Linux; default:
    /// `off`).
    ///
    /// `auto` is the last one of those that the server may use. A list looks like `8`, `6-7` or `6-7,10`. With `off` the
    /// system decides.
    #[arg(long, global = true, value_name = "off|auto|LIST", help_heading = SETTINGS)]
    pub persist_cpu: Option<String>,

    /// Start even if the configuration file has settings that this version does not know.
    ///
    /// This is for the way back to an older version. The log has a warning for each of these settings. Without this option
    /// they are an error, because mostly it is a typing mistake. A wrong value is an error in any case.
    #[arg(long, global = true, help_heading = SETTINGS)]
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
    /// Run the server. That is also what happens without a command.
    Server,
    /// Send one command to a server, and print the answer as `redis-cli` does: `ironcache cli CLUSTER NODES`.
    ///
    /// If the answer is an error, this ends with one. Without a command, or with only `PING`, it asks whether the server
    /// answers, for the health checks of containers. There an error is an answer, too: the server may want a login.
    ///
    /// It has no prompt, and does not read commands from its standard input. Under the name `redis-cli` it is the same
    /// program.
    // Without the short help, because `-h` is the host, as in redis-cli.
    #[command(disable_help_flag = true)]
    Cli(CliArgs),
    /// Not built yet, so this ends with an error. To measure a server, use `redis-benchmark`.
    Bench,
    /// Check the configuration, and say what the server would make of it. It starts nothing.
    Check,
    /// Print the most important settings as they would be in effect.
    Config,
    /// Replace the server on this machine with another version, or with `--cluster` those of a whole cluster, one by one.
    ///
    /// It checks the checksum and the signature of the new version, has all data saved while writes wait, replaces the
    /// program, and restarts the server with systemd. If the new version does not become ready in time, it puts the old one
    /// back. It needs the rights to do all that (root). Ctrl-C calls it off until the programs are swapped. After that it
    /// goes on until one of them runs as it should.
    Upgrade(UpgradeArgs),
}

/// How to recognize a server that has `tls = "on"`.
#[derive(Debug, clap::Args)]
pub struct TlsArgs {
    /// For a server with `tls = "on"`: connect with TLS, and make sure with this certificate (PEM) that it is the right
    /// one.
    ///
    /// It is the certificate of the server itself, or that of the authority which has signed it.
    #[arg(id = "tls_ca", long = "tls-ca", value_name = "FILE")]
    pub ca: Option<PathBuf>,

    /// With `--tls-ca`: the name or the IP address that the certificate is for, if that is not the address of the server.
    #[arg(
        id = "tls_name",
        long = "tls-name",
        value_name = "NAME",
        requires = "tls_ca"
    )]
    pub name: Option<String>,

    /// Instead of `--tls-ca`: connect with TLS, and take any certificate.
    ///
    /// Whoever gets in between can read everything, also a password.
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
    /// A file with the password.
    ///
    /// Without this option it is taken from the environment: `REDISCLI_AUTH`, or in the container of a server its own
    /// `IRONCACHE_REQUIREPASS`.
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
    /// The new version: the archive of a release, `ironcache-<version>-linux-<arch>-<libc>.tar.gz`. It needs
    /// `--sha256sums`.
    ///
    /// It has to keep the name that it was published with, because the checksums are listed by name. To fetch a release
    /// from the network, use `--to` or `--from-url` instead. It can also be the program itself, if `SHA256SUMS` lists that.
    #[arg(long, value_name = "PATH")]
    pub binary: Option<PathBuf>,

    /// With `--binary`: the file `SHA256SUMS` of the release. Its signature, `SHA256SUMS.minisig`, has to be next to it.
    #[arg(long, value_name = "PATH")]
    pub sha256sums: Option<PathBuf>,

    /// Fetch the archive of a release from this address (only `https`). It needs `--sums-url`.
    #[arg(long, value_name = "URL")]
    pub from_url: Option<String>,

    /// With `--from-url`: the address of the file `SHA256SUMS` of the release.
    ///
    /// Its signature has to be at the same address with `.minisig` at the end.
    #[arg(long, value_name = "URL")]
    pub sums_url: Option<String>,

    /// Fetch this release from GitHub: its tag, such as `v1.2.3` or `2026.0701.1`, or `latest` for the newest one.
    ///
    /// The tag of a version like 1.2.3 begins with a `v`, which `ironcache --version` does not print. Those with a date
    /// have none. With `--cluster` this is the version that the nodes will have, and the inventory says where each of them
    /// gets it.
    #[arg(long, value_name = "TAG|latest")]
    pub to: Option<String>,

    /// With `--to`: the repository on GitHub, if it is not `ELares/IronCache`.
    #[arg(long, value_name = "OWNER/REPO")]
    pub repo: Option<String>,

    /// The program to replace. It has to be the one that the unit runs (`ExecStart`).
    ///
    /// The old one is kept next to it, with `.old` at the end of its name.
    #[arg(long, value_name = "PATH", default_value = "/usr/local/bin/ironcache")]
    pub target: PathBuf,

    /// The systemd unit of the server.
    #[arg(long, value_name = "NAME", default_value = "ironcache")]
    pub unit: String,

    /// Where the server answers `/readyz`, which is its `--metrics-addr`.
    ///
    /// This is how the upgrade sees whether the new version is ready.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:9121")]
    pub readyz_addr: String,

    /// Where the server answers its clients. This is how the upgrade asks for a save, and which version runs.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:6379")]
    pub resp_addr: String,

    /// The user to log in as, if that is not `default`.
    ///
    /// It needs `+ping +info +save +lastsave +client|pause +client|unpause +config|get +config|set`.
    #[arg(long, value_name = "NAME")]
    pub user: Option<String>,

    /// A file with the password of this user. On the command line everybody on the machine could read it.
    #[arg(long, value_name = "PATH")]
    pub auth_file: Option<PathBuf>,

    #[command(flatten)]
    pub tls: TlsArgs,

    /// How many seconds the new server may take until it is ready.
    ///
    /// After that it has to stay up for five seconds more. If it does not, the old version is put back. The time in which
    /// it loads its data does not count, up to ten times the `--save-timeout`.
    #[arg(long, value_name = "SECS", default_value_t = 30)]
    pub health_timeout: u64,

    /// How many seconds the server that runs may take to save its data before the upgrade is called off.
    ///
    /// Writes wait meanwhile. A large data set on a slow disk needs more. The new server may take ten times as long to load
    /// it.
    #[arg(long, value_name = "SECS", default_value_t = 60)]
    pub save_timeout: u64,

    /// Do not put the old version back if the new one does not become ready, for example to find out why.
    #[arg(long)]
    pub no_rollback: bool,

    /// Do not ask whether to go on.
    ///
    /// This also agrees to lose all data if the server has no `data_dir` to save it in, and to install the version that is
    /// there already.
    #[arg(long)]
    pub yes: bool,

    /// Go on even if this version is installed already, for example to repair it.
    #[arg(long)]
    pub allow_same: bool,

    /// Let clients go on writing during the save and until the server is stopped.
    ///
    /// Without this option their writes wait from before the save until the new version is there, so none of them is lost.
    /// With it, a server of a release without the setting `shutdown_save_timeout_secs` loses what it takes after the save,
    /// for up to five seconds. A newer one saves that, too, when it is stopped. This is for a cache that can be filled
    /// again.
    #[arg(long)]
    pub no_freeze: bool,

    /// Restart the server even if it has a `handoff_socket`.
    ///
    /// Such a server can get a new version without a restart (live upgrade, SIGUSR1), which this command cannot do. So
    /// without this option it ends before anything has changed.
    #[arg(long)]
    pub restart: bool,

    /// Upgrade all nodes of a cluster (`cluster_mode = "raft"`), one by one. It needs `--inventory` and `--to`.
    ///
    /// Clients go on reading and writing. Every primary must have a replica, which takes its place before it is stopped.
    /// The command can be broken off at any time: run again, it goes on where it was. The options above don't matter then,
    /// except for `--to`, because they are about the server on this machine. How to log in at the nodes is in the
    /// inventory.
    #[arg(long, conflicts_with_all = ["user", "auth_file", "tls_ca", "tls_insecure_skip_verify"])]
    pub cluster: bool,

    /// With `--cluster`: a file (TOML) with all nodes of the cluster, also those without data.
    ///
    /// Each `[[node]]` has an `id`, a `resp_addr`, an `ssh_target` and an `upgrade_source`, a `user` and an `auth` (the
    /// password) if it needs a login, and a `tls_ca` and a `tls_name` like the options above if it has `tls = "on"`.
    #[arg(long, value_name = "FILE")]
    pub inventory: Option<PathBuf>,

    /// With `--cluster`: only show the steps, and change nothing.
    #[arg(long)]
    pub dry_run: bool,

    /// With `--cluster`: how a node gets its new version, if not with `ssh <ssh_target> ironcache upgrade <upgrade_source>
    /// --yes`.
    ///
    /// In the words of this command `{id}`, `{source}` and `{target}` stand for the `id`, the `upgrade_source` and the
    /// `ssh_target` of the node. It must end with 0 only when the node runs with the new version, such as `docker compose
    /// up -d --force-recreate --wait {id}`.
    #[arg(long, value_name = "COMMAND")]
    pub actuator_command: Option<String>,

    /// With `--cluster`: go on only while no replica lacks more changes than this.
    ///
    /// With 0 it is enough that each of them is connected and has a complete copy.
    #[arg(long, value_name = "N", default_value_t = 0)]
    pub max_lag: u64,

    /// With `--cluster`: how many seconds a node may take for an answer.
    #[arg(long, value_name = "SECS", default_value_t = 30)]
    pub per_node_timeout: u64,

    /// With `--cluster`: how many times to look at the cluster, twice in a second, while there is nothing to do but wait.
    ///
    /// That is so for example until a replica has a complete copy. Then the upgrade stops. 7200 is an hour.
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

    /// The help is for people who have never seen the source code.
    #[test]
    fn the_help_says_what_things_do_and_names_nothing_internal() {
        fn check(command: &clap::Command, path: &str) {
            let of_options = command.get_arguments().map(|option| {
                let (short, long) = (option.get_help(), option.get_long_help());
                (option.get_id().to_string(), short, long)
            });
            let own = (String::new(), command.get_about(), command.get_long_about());
            for (name, short, long) in of_options.chain([own]) {
                let short = short.unwrap_or_else(|| panic!("{path} {name} has no help"));
                let short = short.to_string();
                assert!(short.len() <= 130, "the first part is for `-h`: {short}");
                let long = long.map(ToString::to_string).unwrap_or_default();
                for text in [&short, &long] {
                    // Numbers of issues, links of the documentation of the code, names of its documents.
                    let is_number = |part: &str| part.starts_with(|c: char| c.is_ascii_digit());
                    let names_an_issue = text.split('#').skip(1).any(is_number);
                    let internal = ["[`", ".md", "ADR-", "PROD-", "HA-", "RESP"];
                    let internal = internal.iter().find(|word| text.contains(**word));
                    assert!(
                        !names_an_issue && internal.is_none(),
                        "{path} {name}: {text}"
                    );
                }
            }
            for command in command.get_subcommands() {
                check(command, &format!("{path} {}", command.get_name()));
            }
        }
        check(&Cli::command(), "ironcache");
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

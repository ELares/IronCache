// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironcache upgrade` with a real server, which wants TLS and a login, and with a client that goes on writing. Only
//! systemd is a made-up one, and nobody has signed the new versions.

mod common;

use ironcache::client::{AskError, Connection, Server, within};
use ironcache::upgrade::health::LoopbackProbe;
use ironcache::upgrade::pause::LoopbackPauser;
use ironcache::upgrade::save::{LoopbackSaver, SaveError, SaveOutcome, SaveTarget, Saver};
use ironcache::upgrade::service::{ServiceError, ServiceManager};
use ironcache::upgrade::source::LocalFile;
use ironcache::upgrade::stop::Stop;
use ironcache::upgrade::verify::{Verifier, VerifyError, probe_binary_version};
use ironcache::upgrade::{
    Confirm, UpgradeArgs, UpgradeDeps, UpgradeError, UpgradeOutcome, run_with,
};
use ironcache_runtime::tls_for;
use std::cell::{Cell, RefCell};
use std::fs::{File, Permissions};
use std::io::Write as _;
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const PROGRAM: &str = env!("CARGO_BIN_EXE_ironcache");

/// What a version does when it is started: it is the program of this build,
const RUNS: &str = concat!("exec '", env!("CARGO_BIN_EXE_ironcache"), "' \"$@\"");
/// the same, but nobody hears from it whether it is ready,
const SAYS_NOTHING: &str = concat!(
    "exec '",
    env!("CARGO_BIN_EXE_ironcache"),
    "' server --metrics-addr off --config \"$5\""
);
/// or it ends at once.
const ENDS: &str = "exit 1";

/// The end of what the upgrade says if it has gone back.
const IS_BACK: &str = "(auto-rolled back to the prior binary, which is back and healthy)";

/// What a user must be allowed to do for an upgrade (`--user`).
const RIGHTS: &str =
    "+ping +info +save +lastsave +client|pause +client|unpause +config|get +config|set";

/// For this name, and marked as that of an authority, as `openssl req -x509` does it.
const CERTIFICATE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../ironcache-runtime/tests/tls/cluster/authority.pem"
);
const NAME: &str = "ironcache-cluster";

/// A server that is installed on this machine.
struct Service {
    /// All its files.
    dir: PathBuf,
    port: u16,
    metrics_port: u16,
    process: RefCell<Option<Child>>,
    /// During this step of the upgrade comes this signal.
    signal: Cell<Option<(&'static str, &'static str)>>,
    /// The server that is replaced next ends without a last save.
    ends_at_once: Cell<bool>,
}

impl Service {
    /// Version 1 runs, with 1,000 keys.
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("ic-upgrade-{name}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(dir.join("data")).unwrap();
        let service = Self {
            port: common::free_port(),
            metrics_port: common::free_port(),
            process: RefCell::new(None),
            signal: Cell::new(None),
            ends_at_once: Cell::new(false),
            dir,
        };
        let users = format!(
            "user default off\nuser app on >app ~* &* +@all\nuser operator on >secret {RIGHTS}\n"
        );
        std::fs::write(service.dir.join("users.acl"), users).unwrap();
        let config = format!(
            "port = {}\nshards = 2\ndata_dir = '{dir}/data'\naclfile = '{dir}/users.acl'\n\
             save_interval_secs = 900\nsave_min_changes = 1\n\
             tls = 'on'\ntls_cert_path = '{CERTIFICATE}'\ntls_key_path = '{CERTIFICATE}'\n",
            service.port,
            dir = service.dir.display(),
        );
        std::fs::write(service.dir.join("config.toml"), config).unwrap();
        service.write_version("ironcache", "1.0.0", RUNS);
        service.start();
        service.until_ready();
        let server = service.as_user("app", "app");
        let write = async {
            let mut connection = Connection::open(&server).await?;
            for key in 0..1_000 {
                let (name, value) = (format!("key:{key}"), key.to_string());
                connection.ask(&["SET", &name, &value]).await?;
            }
            Ok::<_, AskError>(())
        };
        within(Duration::from_secs(20), write).unwrap();
        service
    }

    /// A program that says this version when it is asked with `--version`, and does this when it is started. In `INFO` the
    /// program of this build says `0.0.0`, as 0.1.0 does, so it can only pass for 0.1.0.
    fn write_version(&self, file: &str, version: &str, run: &str) -> PathBuf {
        let path = self.dir.join(file);
        let says = format!("if [ \"$1\" = --version ]; then echo ironcache {version}; exit; fi");
        std::fs::write(&path, format!("#!/bin/sh\n{says}\n{run}\n")).unwrap();
        std::fs::set_permissions(&path, Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn start(&self) {
        let mut log = File::options();
        let log = log.create(true).append(true);
        let log = log.open(self.dir.join("log")).unwrap();
        let process = Command::new(self.dir.join("ironcache"))
            .args(["server", "--metrics-addr"])
            .arg(format!("127.0.0.1:{}", self.metrics_port))
            .arg("--config")
            .arg(self.dir.join("config.toml"))
            // Whoever runs this test may be a service of systemd.
            .env_remove("INVOCATION_ID")
            .env_remove("SYSTEMD_EXEC_PID")
            .env_remove("NOTIFY_SOCKET")
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        *self.process.borrow_mut() = Some(process);
    }

    fn stop(&self) {
        self.end("-TERM");
    }

    fn end(&self, signal: &str) {
        let Some(mut process) = self.process.borrow_mut().take() else {
            return;
        };
        // It may have ended already.
        let id = process.id().to_string();
        let _ = Command::new("kill")
            .args([signal, &id])
            .stderr(Stdio::null())
            .status();
        process.wait().unwrap();
    }

    fn as_user(&self, user: &str, password: &str) -> Server {
        let address = format!("127.0.0.1:{}", self.port);
        let ca = Some(Path::new(CERTIFICATE));
        Server {
            tls: tls_for(&address, ca, Some(NAME), false).unwrap(),
            user: Some(user.to_owned()),
            password: Some(password.to_owned()),
            address,
        }
    }

    fn until_ready(&self) {
        let server = self.as_user("app", "app");
        let ready = within(Duration::from_secs(20), async {
            while Connection::open(&server).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, AskError>(())
        });
        ready.expect("the server does not start");
    }

    /// The reply to a command, whose words are separated by spaces.
    fn ask(&self, command: &str) -> String {
        let server = self.as_user("app", "app");
        let words: Vec<&str> = command.split(' ').collect();
        let ask = async { Connection::open(&server).await?.ask(&words).await };
        // Nobody holds up the writes any more when this is called.
        within::<_, AskError>(Duration::from_secs(5), ask).unwrap()
    }

    fn process_id(&self) -> String {
        let info = self.ask("INFO server");
        let mut lines = info.lines();
        let id = lines.find_map(|line| line.strip_prefix("process_id:"));
        id.unwrap().to_owned()
    }

    /// What the program in this file says.
    fn version_of(&self, file: &str) -> String {
        probe_binary_version(&self.dir.join(file)).unwrap()
    }

    /// The server is what it was before the upgrade: it has all its keys, saves on its own, and takes writes.
    fn is_as_before(&self) {
        assert_eq!(self.ask("DBSIZE"), "1000");
        assert_eq!(self.ask("GET key:999"), "999");
        assert_eq!(self.ask("SET key:0 0"), "OK");
        let server = self.as_user("app", "app");
        let ask = async {
            let mut connection = Connection::open(&server).await?;
            connection.ask_for_list(&["CONFIG", "GET", "save"]).await
        };
        let policy = within::<_, AskError>(Duration::from_secs(5), ask).unwrap();
        assert_eq!(policy, ["save", "900 1"]);
        for left in ["ironcache.new", "ironcache.lock"] {
            assert!(!self.dir.join(left).exists(), "{left}");
        }
    }

    /// Install `version` with `ironcache upgrade`.
    fn upgrade(
        &self,
        version: &Path,
        change: impl FnOnce(&mut UpgradeArgs),
    ) -> Result<UpgradeOutcome, UpgradeError> {
        let mut args = UpgradeArgs {
            binary: version.to_owned(),
            sha256sums: self.dir.join("SHA256SUMS"),
            target: self.dir.join("ironcache"),
            unit: "ironcache".to_owned(),
            readyz_addr: format!("127.0.0.1:{}", self.metrics_port),
            server: self.as_user("operator", "secret"),
            health_timeout: Duration::from_secs(15),
            save_timeout: Duration::from_secs(20),
            no_rollback: false,
            yes: false,
            allow_same: false,
            no_freeze: false,
            restart: false,
        };
        change(&mut args);
        let deps = UpgradeDeps {
            source: LocalFile::new(args.binary.clone()),
            verifier: Unsigned,
            service: self,
            probe: LoopbackProbe,
            saver: self,
            pauser: LoopbackPauser,
            // Such a signal reaches everybody in this process, and that can be other tests.
            stop: if self.signal.get().is_none() {
                Stop::default()
            } else {
                Stop::on_signals()
            },
        };
        run_with(&args, deps, &mut Yes)
    }

    /// The same while a client goes on counting, until a moment after it. Also returns the last number that it was told by
    /// each server.
    fn upgrade_while_somebody_counts(
        &self,
        version: &Path,
        change: impl FnOnce(&mut UpgradeArgs),
    ) -> (Result<UpgradeOutcome, UpgradeError>, Vec<u64>) {
        let (stop, server) = (AtomicBool::new(false), self.as_user("app", "app"));
        let (upgraded, counted) = std::thread::scope(|scope| {
            let counts = scope.spawn(|| count(&server, &stop));
            let upgraded = self.upgrade(version, change);
            std::thread::sleep(Duration::from_millis(200));
            stop.store(true, Ordering::Relaxed);
            (upgraded, counts.join().unwrap())
        });
        assert_eq!(self.ask("DBSIZE"), "1001");
        let now: u64 = self.ask("GET counter").parse().unwrap();
        let last = *counted.last().unwrap();
        // The last command may have been carried out without an answer.
        assert!((last..=last + 1).contains(&now), "{now} after {last}");
        self.ask("DEL counter");
        (upgraded, counted)
    }

    fn step(&self, step: &str) {
        let Some((_, signal)) = self.signal.get().filter(|(during, _)| *during == step) else {
            return;
        };
        let id = std::process::id().to_string();
        let sent = Command::new("kill").args([signal, &id]).status().unwrap();
        assert!(sent.success());
        // The upgrade hears of it a moment later.
        std::thread::sleep(Duration::from_millis(200));
    }
}

impl Saver for &Service {
    fn save_first(&self, target: &SaveTarget) -> Result<SaveOutcome, SaveError> {
        self.step("save");
        LoopbackSaver.save_first(target)
    }

    fn stop_saves(&self, target: &SaveTarget) -> Result<Option<String>, SaveError> {
        LoopbackSaver.stop_saves(target)
    }

    fn resume_saves(&self, target: &SaveTarget, policy: &str) -> Result<(), SaveError> {
        LoopbackSaver.resume_saves(target, policy)
    }
}

/// This server has the unit `ironcache`.
impl ServiceManager for &Service {
    fn has_process(&self, unit: &str, process_id: u32) -> Result<bool, ServiceError> {
        let own = self.process.borrow().as_ref().map(Child::id);
        Ok(unit == "ironcache" && own == Some(process_id))
    }

    fn memory_limit(&self, _: u32) -> Option<u64> {
        None
    }

    fn restart(&self, unit: &str) -> Result<(), ServiceError> {
        assert_eq!(unit, "ironcache", "nobody wants this one to be restarted");
        self.step("restart");
        self.end(if self.ends_at_once.take() {
            "-KILL"
        } else {
            "-TERM"
        });
        self.start();
        Ok(())
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.stop();
        if !std::thread::panicking() {
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }
}

struct Unsigned;

impl Verifier for Unsigned {
    fn verify(&self, _: &Path, _: &str, _: &Path) -> Result<(), VerifyError> {
        Ok(())
    }
}

struct Yes;

impl Confirm for Yes {
    fn confirm(&mut self, _summary: &str) -> bool {
        true
    }
}

/// Count in `counter` until it is time to `stop`. What the client was told once has to stay true. Returns the last number
/// that it was told by each server.
fn count(server: &Server, stop: &AtomicBool) -> Vec<u64> {
    let mut last = Vec::new();
    let counting = async {
        while !stop.load(Ordering::Relaxed) {
            // Between the old server and the new one there is none.
            let Ok(mut connection) = Connection::open(server).await else {
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            let before = last.last().copied().unwrap_or(0);
            let mut number: u64 = before;
            while let Ok(next) = connection.ask(&["INCR", "counter"]).await {
                let next = next.parse().unwrap();
                assert!(next > number, "{next} after {number}");
                number = next;
                if stop.load(Ordering::Relaxed) {
                    break;
                }
            }
            if number > before {
                last.push(number);
            }
        }
        Ok::<_, AskError>(())
    };
    within(Duration::from_secs(60), counting).unwrap();
    last
}

#[test]
fn an_upgrade_loses_nothing_that_a_client_was_told_is_done() {
    let service = Service::new("counts");
    let version_2 = service.write_version("new", "0.1.0", RUNS);

    // This is the port for the clients. Nobody there could say whether the new version is ready.
    let wrong_port = |args: &mut UpgradeArgs| args.readyz_addr = args.server.address.clone();
    let called_off = service.upgrade(&version_2, wrong_port).unwrap_err();
    let is_right = matches!(called_off, UpgradeError::ReadyzPreflight { .. });
    assert!(is_right, "{called_off}");
    service.is_as_before();

    // Without a save policy 0.1.0 does not save when it is stopped, so it has to have saved everything by then.
    service.ends_at_once.set(true);
    let (upgraded, counted) = service.upgrade_while_somebody_counts(&version_2, |_| ());
    let upgraded = upgraded.unwrap();
    assert_eq!(upgraded.installed_version, "0.1.0");
    assert_eq!(upgraded.previous_version.as_deref(), Some("1.0.0"));
    assert!(upgraded.save_confirmed);
    // One of them is the counter.
    assert_eq!((upgraded.keys_before, upgraded.keys), (1_001, 1_001));
    assert_eq!(counted.len(), 2, "by two servers: {counted:?}");
    service.is_as_before();
}

/// The new version runs, and clients write. But it does not say that it is ready.
#[test]
fn what_was_written_stays_if_the_new_version_is_taken_back() {
    let service = Service::new("written");
    let new = service.write_version("new", "0.1.0", SAYS_NOTHING);
    let not_long = |args: &mut UpgradeArgs| args.health_timeout = Duration::from_secs(5);
    let (failed, counted) = service.upgrade_while_somebody_counts(&new, not_long);
    let failed = failed.unwrap_err().to_string();
    assert!(failed.ends_with(IS_BACK), "{failed}");
    assert_eq!(counted.len(), 3, "by three servers: {counted:?}");
    assert_eq!(service.version_of("ironcache"), "1.0.0");
    service.is_as_before();
}

#[test]
fn a_version_that_does_not_start_is_taken_back() {
    let service = Service::new("goes-back");
    let broken = service.write_version("new", "2.0.0", ENDS);
    let failed = service.upgrade(&broken, |_| ()).unwrap_err().to_string();
    assert!(failed.ends_with(IS_BACK), "{failed}");
    service.is_as_before();
}

/// Somebody has changed the configuration since the old server was started, so the new one looks somewhere else.
#[test]
fn a_new_version_without_the_data_is_no_success() {
    let service = Service::new("nodata");
    let new = service.write_version("new", "0.1.0", RUNS);
    let config = service.dir.join("config.toml");
    let right = std::fs::read_to_string(&config).unwrap();
    std::fs::create_dir(service.dir.join("other")).unwrap();
    std::fs::write(&config, right.replace("/data'", "/other'")).unwrap();
    let failed = service.upgrade(&new, |_| ()).unwrap_err();
    let is_right = matches!(failed, UpgradeError::NoData { .. });
    assert!(is_right, "{failed}");
    let why = "it has found no snapshot in its data_dir";
    assert!(failed.to_string().contains(why), "{failed}");
    // It serves, and nobody restarts it once more.
    assert_eq!(service.version_of("ironcache"), "0.1.0");
    assert_eq!(service.ask("DBSIZE"), "0");
    service.ask("SET new 1");

    // Everything is where the old server has saved it.
    std::fs::write(&config, right).unwrap();
    service.stop();
    service.start();
    service.until_ready();
    service.is_as_before();
}

/// Ctrl-C, or an SSH session that is gone.
#[test]
fn a_signal_does_not_leave_the_server_half_way() {
    for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        // Whoever runs this test may ignore them (`nohup`), and the upgrade would do so, too.
        // SAFETY: this takes away no handler of anybody.
        unsafe { libc::signal(signal, libc::SIG_DFL) };
    }
    let service = Service::new("signal");
    let new = service.write_version("new", "0.1.0", RUNS);
    let process = service.process_id();

    for signal in ["-INT", "-TERM", "-HUP"] {
        // The server holds up its writes by now.
        service.signal.set(Some(("save", signal)));
        let stopped = service.upgrade(&new, |_| ()).unwrap_err();
        let is_right = matches!(stopped, UpgradeError::Stopped { .. });
        assert!(is_right, "{stopped}");
        assert_eq!(service.process_id(), process);
        assert_eq!(service.version_of("ironcache"), "1.0.0");
        service.is_as_before();
    }

    // Now the new version is in its place, and somebody has to see whether it runs.
    service.signal.set(Some(("restart", "-HUP")));
    let upgraded = service.upgrade(&new, |_| ()).unwrap();
    assert_eq!(upgraded.installed_version, "0.1.0");
    assert_ne!(service.process_id(), process);
    service.is_as_before();

    // With `nohup`, the end of the terminal is no reason to stop at all. Only Linux says what a process ignores.
    if cfg!(target_os = "linux") {
        // SAFETY: as above.
        unsafe { libc::signal(libc::SIGHUP, libc::SIG_IGN) };
        service.signal.set(Some(("save", "-HUP")));
        service
            .upgrade(&new, |args| args.allow_same = true)
            .unwrap();
        service.is_as_before();
    }
}

/// To restart it would stop another server, or start one that somebody has stopped.
#[test]
fn the_unit_of_another_server_is_left_alone() {
    let service = Service::new("unit");
    let new = service.write_version("new", "0.1.0", RUNS);
    let process = service.process_id();
    let refused = service.upgrade(&new, |args| args.unit = "other".to_owned());
    let refused = refused.unwrap_err().to_string();
    let why = format!("`systemctl status {process}` says which one that is. Nothing was changed");
    assert!(refused.ends_with(&why), "{refused}");
    assert_eq!(service.process_id(), process);
    assert_eq!(service.version_of("ironcache"), "1.0.0");
    service.is_as_before();
}

/// If somebody has prepared a server for live upgrades, they do not want it to stop for one.
#[test]
fn a_server_that_can_be_upgraded_live_is_not_restarted_unasked() {
    let service = Service::new("live");
    let new = service.write_version("new", "0.1.0", RUNS);
    let config = File::options()
        .append(true)
        .open(service.dir.join("config.toml"));
    let socket = service.dir.join("socket");
    writeln!(config.unwrap(), "handoff_socket = '{}'", socket.display()).unwrap();
    service.stop();
    service.start();
    service.until_ready();
    let process = service.process_id();
    let refused = service.upgrade(&new, |args| args.yes = true).unwrap_err();
    assert!(matches!(refused, UpgradeError::Live { .. }), "{refused}");
    assert_eq!(service.process_id(), process);
    assert_eq!(service.version_of("ironcache"), "1.0.0");
    service.is_as_before();

    let upgraded = service.upgrade(&new, |args| args.restart = true).unwrap();
    assert_eq!(upgraded.installed_version, "0.1.0");
    assert_ne!(service.process_id(), process);
    service.is_as_before();
}

/// The terminal may be gone when the command has something to say. It goes on, and only the exit code tells how it has ended.
#[test]
fn nobody_has_to_read_what_the_command_says() {
    let (ours, nobody_reads) = UnixStream::pair().unwrap();
    drop(ours);
    let missing = "/nowhere/ironcache-1.0.0-linux-amd64-musl.tar.gz";
    let ended = Command::new(PROGRAM)
        .args(["upgrade", "--binary", missing])
        .args(["--sha256sums", "/nowhere/SHA256SUMS"])
        .stdout(OwnedFd::from(nobody_reads))
        .output()
        .unwrap();
    let error = String::from_utf8(ended.stderr).unwrap();
    assert_eq!(ended.status.code(), Some(1), "{error}");
    let why = "Error: unpacking the release archive";
    assert!(error.starts_with(why), "{error}");
}

#[test]
fn a_target_that_the_unit_does_not_run_is_not_upgraded() {
    let service = Service::new("target");
    let new = service.write_version("new", "2.0.0", RUNS);
    let missing = service.dir.join("missing");
    let process = service.process_id();
    let refused = service.upgrade(&new, |args| args.target.clone_from(&missing));
    let refused = refused.unwrap_err();
    assert!(
        matches!(refused, UpgradeError::NoTarget { .. }),
        "{refused}"
    );
    assert!(!missing.exists());
    assert_eq!(service.process_id(), process);

    let another = service.write_version("another", "1.5.0", RUNS);
    let failed = service.upgrade(&new, |args| args.target.clone_from(&another));
    let failed = failed.unwrap_err().to_string();
    let why =
        "the server says that its version is 0.0.0. --target has to be the file that the unit runs";
    assert!(failed.contains(why), "{failed}");
    assert_eq!(service.version_of("another"), "1.5.0");
    // It was restarted once, and has all its data again.
    assert_ne!(service.process_id(), process);
    service.is_as_before();
}

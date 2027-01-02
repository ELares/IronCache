// SPDX-License-Identifier: MIT OR Apache-2.0
//! The units that we ship (`packaging/ironcache.{service,socket}`), with a real systemd: does the server get along with
//! everything that they forbid, and do they do what the documents say?
//!
//! This installs a service, for which it needs the rights of the administrator. So it only runs on a machine that is
//! there for nothing else. Those of GitHub are, and they say so in the environment.

#![allow(clippy::print_stderr)] // Says why the test was skipped, and what the service has logged.

mod common;

use common::{Client, DEADLINE, free_port, run};
use ironcache::upgrade::service::{ServiceManager as _, SystemdManager};
use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;
use tokio::time::{sleep, timeout};

const SERVICE: &str = include_str!("../../../packaging/ironcache.service");
const SOCKET: &str = include_str!("../../../packaging/ironcache.socket");

/// Run a command as the administrator.
fn sudo(words: &[&str]) -> Output {
    let output = Command::new("sudo").arg("-n").args(words).output();
    output.expect("sudo can be run")
}

/// The same, but it has to succeed. What the command says.
fn sudo_well(words: &[&str]) -> String {
    let Output {
        status,
        stdout,
        stderr,
    } = sudo(words);
    let said = String::from_utf8(stdout).unwrap();
    let error = String::from_utf8_lossy(&stderr);
    assert!(status.success(), "{words:?}: {said}{error}");
    said
}

/// Write a file for systemd.
fn write_unit(name: &str, text: &str) {
    let file = std::env::temp_dir().join(name.replace('/', "-"));
    std::fs::write(&file, text).unwrap();
    let unit = format!("/run/systemd/system/{name}");
    sudo_well(&["install", "-D", "-m0644", file.to_str().unwrap(), &unit]);
    std::fs::remove_file(file).unwrap();
    sudo_well(&["systemctl", "daemon-reload"]);
}

/// Whether this machine is there for nothing else.
fn may_install() -> bool {
    let is_throw_away = std::env::var_os("GITHUB_ACTIONS").is_some();
    if !is_throw_away || !Path::new("/run/systemd/system").exists() {
        eprintln!("skipped: this is not one of GitHub's machines with systemd");
        return false;
    }
    true
}

/// A service that is installed the way DEPLOY.md says, but with names and ports that nobody else has. It goes away with
/// this.
struct Service {
    name: String,
    port: u16,
}

impl Service {
    /// With a data dir, with live upgrades, and with a CPU for the thread that saves. All of that is in a file of its
    /// own beside the unit, as the documents say.
    fn install() -> Self {
        let service = Service {
            name: format!("ironcache-test-{}", std::process::id()),
            port: free_port(),
        };
        let name = &service.name;
        let program = format!("/usr/local/bin/{name}");
        sudo_well(&[
            "install",
            "-m0755",
            env!("CARGO_BIN_EXE_ironcache"),
            &program,
        ]);
        let metrics = format!("--metrics-addr 127.0.0.1:{}\n", free_port());
        let own = format!(
            "[Service]\n\
             StateDirectory={name}\n\
             ReadWritePaths=/var/lib/{name}\n\
             Environment=IRONCACHE_DATA_DIR=/var/lib/{name}\n\
             Environment=IRONCACHE_HANDOFF_SOCKET=/run/{name}/upgrade.sock\n\
             Environment=IRONCACHE_PERSIST_CPU=0\n\
             Environment=IRONCACHE_PORT={}\n",
            service.port
        );
        service.write(
            ".service",
            &service.renamed(SERVICE, "--metrics-addr 127.0.0.1:9121\n", &metrics),
        );
        service.write(".service.d/override.conf", &own);
        service
    }

    /// Also let systemd listen on the port.
    fn install_socket(&self) {
        let address = format!("ListenStream=127.0.0.1:{}\n", self.port);
        let unit = self.renamed(SOCKET, "ListenStream=127.0.0.1:6379\n", &address);
        self.write(".socket", &unit);
    }

    /// One of the units that we ship, with another name and another address.
    fn renamed(&self, unit: &str, from: &str, to: &str) -> String {
        assert!(unit.contains(from), "{from:?} is not in the unit");
        unit.replace(from, to).replace("ironcache", &self.name)
    }

    /// Write a unit, or an addition to it (`.service.d/...`), for systemd.
    fn write(&self, part: &str, text: &str) {
        write_unit(&format!("{}{part}", self.name), text);
    }

    fn systemctl(&self, words: &str) {
        let words = words.split(' ').chain([self.name.as_str()]);
        let command: Vec<&str> = ["systemctl"].into_iter().chain(words).collect();
        sudo_well(&command);
    }

    /// What systemd knows about it.
    fn property(&self, name: &str) -> String {
        let said = sudo_well(&["systemctl", "show", "--value", "-p", name, &self.name]);
        said.trim().to_owned()
    }

    /// Give it another limit while it runs. systemd can say that this is done before Linux knows of it.
    async fn may_have(&self, megabytes: u64) {
        let unit = format!("{}.service", self.name);
        let limit = format!("MemoryMax={megabytes}M");
        sudo_well(&["systemctl", "set-property", "--runtime", &unit, &limit]);
        let bytes = (megabytes << 20).to_string();
        let is_so = async {
            while self.group("memory.max").trim() != bytes {
                sleep(Duration::from_millis(10)).await;
            }
        };
        let in_time = timeout(DEADLINE, is_so).await.is_ok();
        assert!(in_time, "it can have {}", self.group("memory.max"));
    }

    /// Install a new version that begins with another program. That takes so many MB, and keeps them until
    /// [`Self::free_the_memory`]. After that comes the server.
    fn install_a_greedy_version(&self, megabytes: usize) {
        let name = &self.name;
        let script = format!(
            "#!/bin/sh\n\
             grep -q MemFree: /sys/devices/system/node/node0/meminfo || exit 1\n\
             taken=/run/{name}/taken\n\
             (head -c {megabytes}M /dev/zero; touch $taken; while [ -e $taken ]; do sleep 0.1; done) |\n\
             tail -n 1 > /dev/null &\n\
             until [ -e $taken ]; do sleep 0.1; done\n\
             exec /usr/local/bin/{name}-new \"$@\"\n"
        );
        let file = std::env::temp_dir().join(format!("{name}-script"));
        std::fs::write(&file, script).unwrap();
        let program = format!("/usr/local/bin/{name}");
        sudo_well(&["mv", &program, &format!("{program}-new")]);
        sudo_well(&["install", "-m0755", file.to_str().unwrap(), &program]);
        std::fs::remove_file(file).unwrap();
    }

    /// The other program ends, and there is no trace of it any more.
    async fn free_the_memory(&self) {
        let name = &self.name;
        sudo_well(&["rm", &format!("/run/{name}/taken")]);
        let is_alone = async {
            while self.group("cgroup.procs").lines().count() > 1 {
                sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(DEADLINE, is_alone).await.unwrap();
        let program = format!("/usr/local/bin/{name}");
        sudo_well(&["mv", &format!("{program}-new"), &program]);
    }

    /// What Linux says about the control group of the unit.
    fn group(&self, file: &str) -> String {
        let name = &self.name;
        std::fs::read_to_string(format!("/sys/fs/cgroup/system.slice/{name}.service/{file}"))
            .unwrap()
    }

    fn log(&self) -> String {
        sudo_well(&["journalctl", "--no-pager", "-o", "cat", "-u", &self.name])
    }

    /// Wait for a line in the log.
    async fn says(&self, text: &str) {
        let looking = async {
            while !self.log().contains(text) {
                sleep(Duration::from_millis(50)).await;
            }
        };
        let in_time = timeout(DEADLINE, looking).await.is_ok();
        assert!(in_time, "there is no {text:?} in the log");
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let name = &self.name;
        if std::thread::panicking() {
            let log = sudo(&["journalctl", "--no-pager", "-u", name]);
            eprintln!("{}", String::from_utf8_lossy(&log.stdout));
        }
        sudo(&["systemctl", "stop", &format!("{name}.socket")]);
        sudo(&["systemctl", "stop", name]);
        sudo(&["systemctl", "clean", "--what=all", name]);
        sudo(&["systemctl", "reset-failed", name]);
        for file in [
            format!("system/{name}.socket"),
            format!("system/{name}.service"),
            format!("system/{name}.service.d"),
            format!("system.control/{name}.service.d"),
        ] {
            sudo(&["rm", "-rf", &format!("/run/systemd/{file}")]);
        }
        for program in [name, &format!("{name}-new")] {
            sudo(&["rm", "-f", &format!("/usr/local/bin/{program}")]);
        }
        sudo(&["systemctl", "daemon-reload"]);
    }
}

#[test]
fn the_server_gets_along_with_the_unit_that_we_ship() {
    if !may_install() {
        return;
    }
    run(async {
        let service = Service::install();
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
        // Long enough for the save of a server that is stopped (docs/UPGRADE.md, check 8).
        assert_eq!(service.property("TimeoutStopUSec"), "1min 30s");
        // If there is not enough memory for the two processes of a live upgrade, one has to be left.
        assert_eq!(service.property("OOMPolicy"), "continue");
        let first = service.property("MainPID");
        client.ask_well("SET key 1").await;
        client.ask_well("SAVE").await;
        service.says("persist thread pinned to cpu(s) [0]").await;
        service.systemctl("reload");
        service.says("SIGHUP received").await;

        // A new process takes over, and systemd knows that this is the service now.
        service.systemctl("kill -s USR1");
        assert!(client.is_closed().await);
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$1");
        client.ask_well("SET key 2").await;
        drop(client);
        let second = service.property("MainPID");
        assert!(second != first && second != "0", "{first}, then {second}");

        // The server saves when it is stopped. Then it raises the limit of open files itself, if it has to, and keeps
        // to 70 % of the memory that the unit can have.
        service.write(
            ".service.d/limits.conf",
            "[Service]\nLimitNOFILE=1024:65535\nMemoryMax=400M\n",
        );
        service.systemctl("restart");
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$2");
        service.says("raised the open-file soft limit").await;
        assert_eq!(client.figure("memory", "maxmemory").await, 293_601_280);

        // Two processes would need more than this.
        service.may_have(70).await;
        service.systemctl("kill -s USR1");
        service
            .says("not enough memory: the new process needs")
            .await;
        assert_eq!(client.ask("GET key").await, "$2");
        assert_eq!(service.property("Result"), "success");
        assert_eq!(service.property("NRestarts"), "0", "it has not ended");
    });
}

/// A volume for the data of a service. systemd knows it, but it is not there yet.
struct Volume {
    disk: String,
    unit: String,
}

impl Volume {
    fn new(service: &str) -> Self {
        let place = format!("/var/lib/private/{service}");
        let name = sudo_well(&["systemd-escape", "--path", "--suffix=mount", &place]);
        let volume = Volume {
            disk: format!("/var/tmp/{service}.disk"),
            unit: name.trim().to_owned(),
        };
        let disk = &volume.disk;
        let unit = format!("[Mount]\nWhat={disk}\nWhere={place}\nType=ext4\nOptions=loop\n");
        write_unit(&volume.unit, &unit);
        volume
    }

    /// From now on it can be mounted. There is nothing on it.
    fn comes(&self) {
        sudo_well(&["truncate", "-s", "64M", &self.disk]);
        sudo_well(&["mkfs.ext4", "-q", "-F", &self.disk]);
    }
}

impl Drop for Volume {
    fn drop(&mut self) {
        sudo(&["systemctl", "stop", &self.unit]);
        sudo(&["systemctl", "reset-failed", &self.unit]);
        let unit = format!("/run/systemd/system/{}", self.unit);
        sudo(&["rm", "-f", &unit, &self.disk]);
        sudo(&["systemctl", "daemon-reload"]);
    }
}

/// Unless its unit names the volume, it starts without its data, and saves to the disk below.
#[test]
fn a_server_does_not_start_without_the_volume_of_its_data() {
    if !may_install() {
        return;
    }
    run(async {
        let service = Service::install();
        let volume = Volume::new(&service.name);
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
        client.ask_well("SET key below").await;
        drop(client);
        service.systemctl("stop");
        service.says("everything is saved -> exit 0").await;

        let line = "RequiresMountsFor=/var/lib/private/ironcache\n";
        assert!(SERVICE.contains(&format!("\n# {line}")), "{line}");
        let line = line.replace("ironcache", &service.name);
        service.write(".service.d/volume.conf", &format!("[Unit]\n{line}"));
        let started = sudo(&["systemctl", "start", &service.name]);
        assert!(!started.status.success());
        assert_eq!(service.property("ActiveState"), "inactive");

        volume.comes();
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$-1", "it does not use it");
        client.ask_well("SET key 1").await;

        // If the volume goes, the server ends before that, and saves.
        sudo_well(&["systemctl", "stop", &volume.unit]);
        assert!(client.is_closed().await);
        assert_eq!(service.property("ActiveState"), "inactive");
        assert_eq!(service.property("Result"), "success");
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$1");
    });
}

/// Something else takes the memory while a new process gets the data. The old one has to notice that in time, so that
/// Linux does not have to end anybody.
#[test]
fn a_live_upgrade_ends_before_the_memory_runs_out() {
    const COUNT: usize = 150;
    if !may_install() {
        return;
    }
    run(async {
        let service = Service::install();
        let limit = "[Service]\nMemoryMax=500M\nMemorySwapMax=0\n";
        service.write(".service.d/memory.conf", limit);
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
        let value = "x".repeat(1_000_000);
        for n in 0..COUNT {
            client.ask_well(format!("SET key:{n} {value}")).await;
        }
        let process = service.property("MainPID");

        service.install_a_greedy_version(200);
        service.systemctl("kill -s USR1");
        service.says("not enough memory for two processes: ").await;
        assert_eq!(client.ask("DBSIZE").await, format!(":{COUNT}"));
        client.ask_well("SET key:0 1").await;
        assert_eq!(service.property("MainPID"), process);
        let events = service.group("memory.events");
        assert!(events.contains("\noom_kill 0\n"), "{events}");

        // As soon as that is over, the same works.
        service.free_the_memory().await;
        service.systemctl("kill -s USR1");
        assert!(client.is_closed().await);
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("DBSIZE").await, format!(":{COUNT}"));
        assert_eq!(client.ask("GET key:0").await, "$1");
        drop(client);
        assert_ne!(service.property("MainPID"), process);
    });
}

/// `ironcache upgrade` asks for this before it touches anything.
#[test]
fn systemd_knows_whose_server_it_is() {
    if !may_install() {
        return;
    }
    run(async {
        let service = Service::install();
        service.write(".service.d/memory.conf", "[Service]\nMemoryMax=400M\n");
        let name = &service.name;
        let from_a_script = format!(
            "[Service]\nExecStart=\n\
             ExecStart=/bin/sh -c '/usr/local/bin/{name} server --metrics-addr off & wait'\n"
        );
        for is_a_script in [false, true] {
            if is_a_script {
                service.write(".service.d/script.conf", &from_a_script);
            }
            service.systemctl("restart");
            let mut client = Client::connect(service.port).await;
            let process_id = client.figure("server", "process_id").await as u32;
            let main = service.property("MainPID");
            assert_eq!(main != process_id.to_string(), is_a_script);
            let systemd = SystemdManager::new(Duration::ZERO);
            for (unit, expected) in [
                (name.as_str(), true),
                (&format!("{name}.service"), true),
                ("systemd-journald", false),
                ("ironcache-nobody-has-this", false),
            ] {
                let has = systemd.has_process(unit, process_id);
                assert_eq!(has.unwrap(), expected, "{unit}");
            }
            assert_eq!(systemd.memory_limit(process_id), Some(400 << 20));
        }
    });
}

/// If systemd listens on the port, the next client starts a server that was stopped. So the documents say to stop the
/// socket as well.
#[test]
fn a_stopped_server_stays_so_only_without_its_socket() {
    if !may_install() {
        return;
    }
    run(async {
        let service = Service::install();
        service.install_socket();
        let both = [format!("{}.socket", service.name), service.name.clone()];
        // The service starts the socket, too, although nobody has enabled it.
        service.systemctl("start");
        service.says("ADOPTED 1 systemd socket-activation").await;
        let mut client = Client::connect(service.port).await;
        client.ask_well("SET key 1").await;

        service.systemctl("stop");
        assert_eq!(service.property("ActiveState"), "inactive");
        assert!(client.is_closed().await);
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$1");
        assert_eq!(service.property("ActiveState"), "active");

        client.send(["SHUTDOWN"]).await;
        assert!(client.is_closed().await);
        // One that is about to end may still take a connection, and closes it without an answer.
        let (mut client, value) = loop {
            let mut client = Client::connect(service.port).await;
            if let Some(value) = client.ask_if_open("GET key").await {
                break (client, value);
            }
        };
        assert_eq!(value, "$1");

        sudo_well(&["systemctl", "stop", &both[0], &both[1]]);
        assert!(client.is_closed().await);
        let is_open = Client::connect_if_open(service.port).await.is_some();
        assert!(!is_open, "somebody still listens");
        assert_eq!(service.property("ActiveState"), "inactive");

        // It starts together with its socket again.
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$1");
        let socket = sudo_well(&["systemctl", "is-active", &both[0]]);
        assert_eq!(socket.trim(), "active");
    });
}

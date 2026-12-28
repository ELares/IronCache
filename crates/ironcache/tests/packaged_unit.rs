// SPDX-License-Identifier: MIT OR Apache-2.0
//! The unit that we ship (`packaging/ironcache.service`), with a real systemd: does the server get along with everything
//! that the unit forbids?
//!
//! This installs a service, for which it needs the rights of the administrator. So it only runs on a machine that is
//! there for nothing else. Those of GitHub are, and they say so in the environment.

#![allow(clippy::print_stderr)] // Says why the test was skipped, and what the service has logged.

mod common;

use common::{Client, DEADLINE, free_port, run};
use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;
use tokio::time::{sleep, timeout};

const UNIT: &str = include_str!("../../../packaging/ironcache.service");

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

/// A service that is installed the way DEPLOY.md says, but with names and ports that nobody else has. It goes away with
/// this.
struct Service {
    name: String,
    port: u16,
}

impl Service {
    /// With a data dir, with live upgrades, and with a CPU for the thread that saves.
    fn install() -> Self {
        let service = Service {
            name: format!("ironcache-test-{}", std::process::id()),
            port: free_port(),
        };
        let name = &service.name;
        let more = format!(
            "Environment=IRONCACHE_DATA_DIR=/var/lib/ironcache\n\
             Environment=IRONCACHE_PERSIST_CPU=0\n\
             Environment=IRONCACHE_PORT={}\n\n[Install]\n",
            service.port
        );
        let metrics = format!("--metrics-addr 127.0.0.1:{}", free_port());
        let mut unit = UNIT.to_owned();
        for (from, to) in [
            ("\n# StateDirectory=", "\nStateDirectory="),
            ("\n# ReadWritePaths=", "\nReadWritePaths="),
            ("\n# Environment=", "\nEnvironment="),
            (" --metrics-addr 127.0.0.1:9121\n", &format!(" {metrics}\n")),
            ("\n[Install]\n", &more),
            ("ironcache", name),
        ] {
            assert!(unit.contains(from), "{from:?} is not in the unit");
            unit = unit.replace(from, to);
        }
        let program = format!("/usr/local/bin/{name}");
        sudo_well(&[
            "install",
            "-m0755",
            env!("CARGO_BIN_EXE_ironcache"),
            &program,
        ]);
        service.write("", &unit);
        service
    }

    /// Write the unit, or an addition to it (`.d/...`), for systemd.
    fn write(&self, part: &str, text: &str) {
        let file = std::env::temp_dir().join(&self.name);
        std::fs::write(&file, text).unwrap();
        let unit = format!("/run/systemd/system/{}.service{part}", self.name);
        sudo_well(&["install", "-D", "-m0644", file.to_str().unwrap(), &unit]);
        std::fs::remove_file(file).unwrap();
        sudo_well(&["systemctl", "daemon-reload"]);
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
        sudo(&["systemctl", "stop", name]);
        sudo(&["systemctl", "clean", "--what=all", name]);
        sudo(&["systemctl", "reset-failed", name]);
        let unit = format!("/run/systemd/system/{name}.service");
        let program = format!("/usr/local/bin/{name}");
        sudo(&["rm", "-rf", &unit, &format!("{unit}.d"), &program]);
        sudo(&["systemctl", "daemon-reload"]);
    }
}

#[test]
fn the_server_gets_along_with_the_unit_that_we_ship() {
    let is_throw_away = std::env::var_os("GITHUB_ACTIONS").is_some();
    if !is_throw_away || !Path::new("/run/systemd/system").exists() {
        eprintln!("skipped: this is not one of GitHub's machines with systemd");
        return;
    }
    run(async {
        let service = Service::install();
        service.systemctl("start");
        let mut client = Client::connect(service.port).await;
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

        // The server saves when it is stopped. Then it raises the limit of open files itself, if it has to.
        service.write(".d/files.conf", "[Service]\nLimitNOFILE=1024:65535\n");
        service.systemctl("restart");
        let mut client = Client::connect(service.port).await;
        assert_eq!(client.ask("GET key").await, "$2");
        service.says("raised the open-file soft limit").await;
        assert_eq!(service.property("Result"), "success");
        assert_eq!(service.property("NRestarts"), "0", "it has not ended");
    });
}

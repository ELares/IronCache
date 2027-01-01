// SPDX-License-Identifier: MIT OR Apache-2.0
//! Our image (`Dockerfile`) and the files for Docker Compose (`deploy/compose`), with the real Docker: do the servers
//! come up, can they save, and is everything still there afterwards?
//!
//! This needs images from the internet and, for Compose, the usual ports. So it only runs on the machines of GitHub.

#![allow(clippy::print_stderr)] // Says why a test was skipped, and what the servers have logged.

mod common;

use common::{Client, free_port, run};
use std::process::Command;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const DOCKERFILE: &str = include_str!("../../../Dockerfile");

const COMPOSE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/compose");

/// Run a command of Docker: has it succeeded, and what has it said?
fn docker(words: &[&str]) -> (bool, String) {
    let output = Command::new("docker")
        .args(words)
        .env_remove("IRONCACHE_VERSION")
        .env("IRONCACHE_CLUSTER_SECRET", "only-for-this-test")
        .output();
    match output {
        Ok(output) => {
            let said = [output.stdout, output.stderr].concat();
            let said = String::from_utf8_lossy(&said).into_owned();
            (output.status.success(), said)
        }
        Err(why) => (false, format!("docker can't be run: {why}")),
    }
}

/// The same, but it has to succeed.
fn docker_well(words: &[&str]) -> String {
    let (is_well, said) = docker(words);
    assert!(is_well, "docker {words:?}: {said}");
    said
}

/// Whether this is a machine for these tests, and this command can fetch the images that they need. It can't if the
/// registry does not answer, for example. But if there is no such image, something here has the wrong name for it.
fn can_fetch(images: &[&str]) -> bool {
    if std::env::var_os("GITHUB_ACTIONS").is_none() {
        eprintln!("skipped: this is not one of GitHub's machines");
        return false;
    }
    let (are_here, said) = docker(images);
    if !are_here {
        let is_wrong = ["not found", "manifest unknown", "denied"];
        let is_wrong = is_wrong.iter().any(|words| said.contains(words));
        assert!(!is_wrong, "docker {images:?}: {said}");
        eprintln!("skipped: the images can't be fetched: {said}");
    }
    are_here
}

/// Ask until this is the answer. Docker accepts connections before the server does, and a cluster has to find together.
async fn until(port: u16, command: &str, expected: &str) {
    let mut last = None;
    let asking = async {
        loop {
            if let Some(mut client) = Client::connect_if_open(port).await {
                last = client.ask_if_open(command).await;
                if last.as_deref() == Some(expected) {
                    return;
                }
            }
            sleep(Duration::from_millis(200)).await;
        }
    };
    let in_time = timeout(Duration::from_secs(60), asking).await.is_ok();
    assert!(in_time, "{command} at {port}: {last:?} for a minute");
}

/// Our image, a container and a volume. They all have the same name, and go away with this.
struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        let name = &self.0;
        if std::thread::panicking() {
            eprintln!("{}", docker(&["logs", name]).1);
        }
        docker(&["rm", "-f", name]);
        docker(&["volume", "rm", name]);
        docker(&["rmi", name]);
    }
}

/// The server in the image is the one that the tests have built. It is not static, so it needs the libraries of this
/// machine.
#[test]
fn a_server_in_our_image_saves_to_a_new_volume() {
    if !can_fetch(&["pull", "-q", "alpine:3"])
        || !can_fetch(&["pull", "-q", "gcr.io/distroless/static:nonroot"])
    {
        return;
    }
    run(async {
        let container = Container(format!("ironcache-test-{}", std::process::id()));
        let name = container.0.as_str();
        let files = std::env::temp_dir().join(name);
        let is_arm = cfg!(target_arch = "aarch64");
        let program = files.join(if is_arm { "dist/arm64" } else { "dist/amd64" });
        std::fs::create_dir_all(&program).unwrap();
        std::fs::copy(env!("CARGO_BIN_EXE_ironcache"), program.join("ironcache")).unwrap();
        std::fs::write(files.join("Dockerfile"), DOCKERFILE).unwrap();
        docker_well(&["build", "-q", "-t", name, files.to_str().unwrap()]);
        std::fs::remove_dir_all(&files).unwrap();

        let port = free_port();
        let volume = format!("{name}:/var/lib/ironcache");
        let mut words = vec!["run", "-d", "--name", name, "--network", "host"];
        words.extend(["-v", &volume, "-v", "/lib:/lib:ro"]);
        words.extend(["-v", "/lib64:/lib64:ro", "-v", "/usr/lib:/usr/lib:ro"]);
        let port_word = port.to_string();
        words.extend([
            name,
            "server",
            "--port",
            &port_word,
            "--metrics-addr",
            "off",
        ]);
        docker_well(&words);
        until(port, "SET key 1", "+OK").await;
        until(port, "SAVE", "+OK").await;
        until(port, "SET key 2", "+OK").await;

        // It saves once more when it is stopped.
        docker_well(&["stop", "-t", "60", name]);
        let how = docker_well(&["inspect", "-f", "{{.State.ExitCode}}", name]);
        assert_eq!(how.trim(), "0");
        docker_well(&["start", name]);
        until(port, "GET key", "$2").await;
        let said = docker_well(&["logs", name]);
        assert!(!said.contains("ERROR"), "{said}");
    });
}

/// The servers of a file for Compose. They go away with this, and their volumes, too.
struct Stack {
    file: String,
    name: String,
}

impl Stack {
    fn words<'a>(&'a self, words: &[&'a str]) -> Vec<&'a str> {
        let these = ["compose", "-p", &self.name, "-f", &self.file];
        [&these, words].concat()
    }

    /// Write a key at each of these ports, and save. New containers with the same volumes have to know it still.
    async fn keeps(&self, keys: &[(u16, &str)]) {
        docker_well(&self.words(&["up", "-d"]));
        for (port, key) in keys {
            until(*port, &format!("SET {key} 1"), "+OK").await;
            until(*port, "SAVE", "+OK").await;
        }
        docker_well(&self.words(&["down"]));
        docker_well(&self.words(&["up", "-d"]));
        for (port, key) in keys {
            until(*port, &format!("GET {key}"), "$1").await;
        }
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", docker(&self.words(&["logs", "--no-color"])).1);
        }
        docker(&self.words(&["down", "-v", "-t", "1"]));
    }
}

/// With the image that the files name, which is the last one that was published. Both take the port 6379, so this is one
/// test.
#[test]
fn the_files_for_compose_work_with_the_published_image() {
    let stack = |file: &str| Stack {
        file: format!("{COMPOSE}/{file}"),
        name: format!("ironcache-test-{}", std::process::id()),
    };
    let one = stack("docker-compose.yml");
    let three = stack("docker-compose.cluster.yml");
    if !can_fetch(&three.words(&["pull", "-q"])) {
        return;
    }
    run(async {
        one.keeps(&[(6379, "key")]).await;
        drop(one);
        three.keeps(&[(6379, "b"), (6380, "c"), (6381, "a")]).await;
    });
}

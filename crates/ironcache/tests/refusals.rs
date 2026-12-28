// SPDX-License-Identifier: MIT OR Apache-2.0
//! When the program cannot do what it is asked to, it says why and ends with an error. It does not go
//! on with a part of it.

mod common;

use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread::JoinHandle;
use std::time::Duration;

const PROGRAM: &str = env!("CARGO_BIN_EXE_ironcache");

/// Run a command that has to fail by itself, and return what it says about that.
fn error_of(command: &mut Command) -> String {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // 30 seconds at least, before it counts as one that goes on.
    for _ in 0..1_500 {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    let said = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.code(), Some(1), "it said: {said}");
    said
}

/// The event loops of 32 shards alone take more files than that. A server that starts with some of its
/// shards would never answer for the keys of the others.
#[cfg(unix)]
#[test]
fn a_server_that_may_open_too_few_files_does_not_start() {
    let start = "ulimit -n 100 && exec \"$0\" server --port 0 --shards 32 --metrics-addr off";
    let said = error_of(Command::new("sh").args(["-c", start, PROGRAM]));
    assert!(said.contains("this process may open 100 files"), "{said}");
}

/// The system would give each of the two a part of the connections, and they do not have the same data.
#[test]
fn a_second_server_on_the_same_port_does_not_start() {
    let port = common::free_port();
    let first = ironcache::test_support::run_server_for_test(port, 1);
    let address = format!("127.0.0.1:{port}");
    let port = port.to_string();
    let start = ["server", "--shards", "1", "--metrics-addr", "off", "--port"];
    let said = error_of(Command::new(PROGRAM).args(start).arg(&port));
    let expected = format!("cannot listen on {address}");
    assert!(said.contains(&expected), "{said}");
    first.shutdown_and_join().unwrap();
}

/// Each of the two would replace the snapshots of the other one.
#[test]
fn a_second_server_with_the_same_data_dir_does_not_start() {
    let dir = std::env::temp_dir().join(format!("ironcache-one-dir-{}", std::process::id()));
    let start = |port: u16| {
        let mut server = Command::new(PROGRAM);
        server
            .args(["server", "--shards", "1", "--metrics-addr", "off", "--port"])
            .arg(port.to_string())
            .env("IRONCACHE_DATA_DIR", &dir)
            .stderr(Stdio::null());
        server
    };
    let port = common::free_port();
    let answers = || {
        // 30 seconds at least, before it counts as one that does not start.
        for _ in 0..1_500 {
            if let Ok(mut client) = TcpStream::connect(("127.0.0.1", port)) {
                client.write_all(b"PING\r\n").unwrap();
                return client.read(&mut [0]).unwrap() == 1;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    };
    let mut first = start(port).spawn().unwrap();
    let is_there = answers();
    let said = error_of(&mut start(common::free_port()));
    let goes_on = answers();
    // The next one does not have to clean up after it.
    first.kill().unwrap();
    first.wait().unwrap();
    let mut next = start(port).spawn().unwrap();
    let is_replaced = answers();
    next.kill().unwrap();
    next.wait().unwrap();
    assert!(is_there && goes_on && is_replaced);
    let expected = format!("another process uses the data_dir '{}'", dir.display());
    assert!(said.contains(&expected), "{said}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// It could serve its clients, but it would not be a part of the cluster.
#[test]
fn a_node_of_a_cluster_does_not_start_without_its_port_or_its_log() {
    let dir = std::env::temp_dir().join(format!("ironcache-refusals-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("node.toml");
    let port = common::port_for_node();
    let start = |data_dir: &Path| {
        let id = "a".repeat(40);
        let text = format!(
            "port = {port}\nshards = 1\ndata_dir = '{}'\n\
             cluster_enabled = true\ncluster_mode = 'raft'\ncluster_announce_id = '{id}'\n\
             [[cluster_topology.nodes]]\n\
             id = '{id}'\nhost = '127.0.0.1'\nport = {port}\nslots = [[0, 16383]]\n",
            data_dir.display()
        );
        std::fs::write(&config, text).unwrap();
        let options = ["server", "--metrics-addr", "off", "--config"];
        error_of(Command::new(PROGRAM).args(options).arg(&config))
    };

    let taken = TcpListener::bind(("127.0.0.1", port + 10_000)).unwrap();
    let said = start(&dir.join("data"));
    let address = taken.local_addr().unwrap();
    let expected = format!("the other nodes of the cluster: cannot listen on {address}");
    assert!(said.contains(&expected), "{said}");
    drop(taken);

    // That is not a folder.
    let said = start(&config);
    let expected = format!("the cluster's log in '{}", config.display());
    assert!(said.contains(&expected), "{said}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The other nodes would refuse this certificate. The node would wait for them for ever, and `check` says so before.
#[test]
fn a_node_with_a_certificate_that_is_no_good_does_not_start() {
    let dir = std::env::temp_dir().join(format!("ironcache-certificate-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("node.toml");
    let port = common::port_for_node();
    let certificates = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ironcache-runtime/tests/tls/cluster"
    );
    let error_with = |command: &str, settings: String| {
        let id = "a".repeat(40);
        let text = format!(
            "port = {port}\nshards = 1\ndata_dir = '{}'\n{settings}\n\
             cluster_enabled = true\ncluster_mode = 'raft'\ncluster_announce_id = '{id}'\n\
             [[cluster_topology.nodes]]\n\
             id = '{id}'\nhost = '127.0.0.1'\nport = {port}\nslots = [[0, 16383]]\n",
            dir.join("data").display()
        );
        std::fs::write(&config, text).unwrap();
        let options = [command, "--metrics-addr", "off", "--config"];
        error_of(Command::new(PROGRAM).args(options).arg(&config))
    };
    let between_nodes = |certificate: &str, key: &str| {
        format!(
            "cluster_secret = 'only the nodes know this'\ncluster_tls = 'on'\n\
             cluster_tls_cert_path = '{certificates}/{certificate}.pem'\n\
             cluster_tls_key_path = '{certificates}/{key}.pem'\n\
             cluster_ca_path = '{certificates}/{certificate}.pem'"
        )
    };
    for command in ["check", "server"] {
        let said = error_with(command, between_nodes("authority", "authority"));
        assert!(
            said.contains("is no good for the other nodes"),
            "{command}: {said}"
        );
        assert!(said.contains("CA:TRUE"), "{command}: {said}");
        let said = error_with(command, between_nodes("node", "next"));
        assert!(said.contains("cluster TLS"), "{command}: {said}");
        let for_clients = format!(
            "tls = 'on'\ntls_cert_path = '{certificates}/node.pem'\n\
             tls_key_path = '{certificates}/next.pem'"
        );
        let said = error_with(command, for_clients);
        assert!(said.contains("rustls rejected"), "{command}: {said}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_config_file_that_is_named_has_to_exist() {
    let file = std::env::temp_dir().join("ironcache-there-is-no-such-file.toml");
    let said = error_of(
        Command::new(PROGRAM)
            .arg("--config")
            .arg(&file)
            .arg("config"),
    );
    assert!(
        said.contains("ironcache-there-is-no-such-file.toml"),
        "{said}"
    );
}

#[test]
fn a_command_that_is_not_built_yet_fails() {
    let said = error_of(Command::new(PROGRAM).arg("bench"));
    assert!(said.contains("not built yet"), "{said}");
}

/// A server for one `PING`, which it answers like this.
fn one_answer(answer: &'static str) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let server = std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        client.read_exact(&mut [0; 14]).unwrap();
        client.write_all(answer.as_bytes()).unwrap();
    });
    (port, server)
}

/// The health checks of the containers use `cli`.
#[test]
fn cli_fails_if_a_ping_gets_no_answer() {
    for (answer, healthy) in [
        ("+PONG\r\n", true),
        ("-NOAUTH Authentication required.\r\n", true),
        ("", false),
        ("HTTP/1.1 400 Bad Request\r\n", false),
    ] {
        let (port, server) = one_answer(answer);
        let output = Command::new(PROGRAM)
            .args(["cli", "-p", &port])
            .output()
            .unwrap();
        server.join().unwrap();
        assert_eq!(output.status.success(), healthy, "{answer:?}: {output:?}");
    }
}

/// A script must not take a command that was never sent for one that went well.
#[cfg(unix)]
#[test]
fn cli_knows_no_other_command_than_ping() {
    let dir = std::env::temp_dir().join(format!("ironcache-cli-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let other_name = dir.join("redis-cli");
    std::os::unix::fs::symlink(PROGRAM, &other_name).unwrap();
    for program in [&[PROGRAM, "cli"][..], &[other_name.to_str().unwrap()]] {
        let run = |words: &[&str]| {
            let mut command = Command::new(program[0]);
            command.args(&program[1..]).args(words).output().unwrap()
        };
        for ping in [&[][..], &["PING"], &["ping"]] {
            let (port, server) = one_answer("+PONG\r\n");
            let output = run(&[&["-p", &port], ping].concat());
            server.join().unwrap();
            assert!(output.status.success(), "{program:?} {ping:?}: {output:?}");
            assert_eq!(output.stdout, b"+PONG\n", "{program:?} {ping:?}");
        }
        for other in [&["SET", "a", "1"][..], &["FLUSHALL"], &["-n", "1", "PING"]] {
            let output = run(other);
            // It has not even looked for a server.
            assert_eq!(
                output.status.code(),
                Some(2),
                "{program:?} {other:?}: {output:?}"
            );
            assert_eq!(output.stdout, b"", "{program:?} {other:?}");
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

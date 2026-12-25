// SPDX-License-Identifier: MIT OR Apache-2.0
//! When the program cannot do what it is asked to, it says why and ends with an error. It does not go
//! on with a part of it.

use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::process::{Command, Stdio};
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
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let first = ironcache::test_support::run_server_for_test(address.port(), 1);
    let port = address.port().to_string();
    let start = ["server", "--shards", "1", "--metrics-addr", "off", "--port"];
    let said = error_of(Command::new(PROGRAM).args(start).arg(&port));
    let expected = format!("cannot listen on {address}");
    assert!(said.contains(&expected), "{said}");
    first.shutdown_and_join().unwrap();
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

/// The health checks of the containers use `cli`.
#[test]
fn cli_fails_if_a_ping_gets_no_answer() {
    for (answer, healthy) in [
        ("+PONG\r\n", true),
        ("-NOAUTH Authentication required.\r\n", true),
        ("", false),
        ("HTTP/1.1 400 Bad Request\r\n", false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port().to_string();
        let server = std::thread::spawn(move || {
            let (mut client, _) = listener.accept().unwrap();
            client.read_exact(&mut [0; 14]).unwrap();
            client.write_all(answer.as_bytes()).unwrap();
        });
        let output = Command::new(PROGRAM)
            .args(["cli", "-p", &port])
            .output()
            .unwrap();
        server.join().unwrap();
        assert_eq!(output.status.success(), healthy, "{answer:?}: {output:?}");
    }
}

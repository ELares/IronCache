// SPDX-License-Identifier: MIT OR Apache-2.0
//! The console ends when it gets a SIGTERM, which is how Docker, Kubernetes and systemd stop it.

#![cfg(unix)]

use std::io::BufRead as _;
use std::process::{Command, Stdio};

#[test]
fn a_sigterm_ends_the_console() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_ironcache-console"))
        .args(["--http-addr", "127.0.0.1:0"])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = std::io::BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    while !line.contains("console: serving") {
        line.clear();
        let length = log.read_line(&mut line).unwrap();
        assert_ne!(length, 0, "the console ended by itself");
    }
    let kill = format!("kill -TERM {}", child.id());
    assert!(
        Command::new("sh")
            .args(["-c", &kill])
            .status()
            .unwrap()
            .success()
    );
    // Without a handler it would have been killed by the signal, and that is no success.
    let status = child.wait().unwrap();
    assert!(status.success(), "{status:?}");
}

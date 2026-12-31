// SPDX-License-Identifier: MIT OR Apache-2.0
//! A server that nobody uses sleeps: none of its threads looks again and again whether there is something to do. The
//! test looks at what its whole process does, so it is alone in this test binary.

#![cfg(unix)]

use ironcache_runtime::bootstrap::{AcceptGate, DRAIN_GRACE, ShardConfig, run_shards};
use ironcache_runtime::{Runtime as _, TokioRuntime};
use std::io::Read as _;
use std::net::TcpStream;
use std::thread::sleep;
use std::time::Duration;

/// How often the threads of this process go to sleep within half a second, and how long they work.
fn effort() -> (i64, Duration) {
    let so_far = || {
        // SAFETY: all of it are numbers, and `getrusage` only writes to the `rusage` that it gets a pointer to.
        let used = unsafe {
            let mut used: libc::rusage = std::mem::zeroed();
            assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &raw mut used), 0);
            used
        };
        let time = |part: libc::timeval| {
            Duration::from_secs(part.tv_sec as u64) + Duration::from_micros(part.tv_usec as u64)
        };
        (used.ru_nvcsw, time(used.ru_utime) + time(used.ru_stime))
    };
    let before = so_far();
    sleep(Duration::from_millis(500));
    let after = so_far();
    (after.0 - before.0, after.1.saturating_sub(before.1))
}

fn check_that_it_sleeps() {
    // It may still have something to do.
    sleep(Duration::from_millis(200));
    let (naps, work) = effort();
    let is_little = naps < 20 && work < Duration::from_millis(100);
    assert!(is_little, "{naps} naps, {work:?} of work");
}

#[test]
fn a_server_without_clients_sleeps() {
    let gate = AcceptGate::new(true);
    let config = ShardConfig {
        shards: 3,
        bind: "127.0.0.1:0".parse().unwrap(),
        shard_owner_ports: false,
        drain_task_grace: DRAIN_GRACE,
        accept_gate: gate.clone(),
    };
    let greet = |rt: TokioRuntime, mut client: tokio::net::TcpStream, _, _| async move {
        let _ = rt.send(&mut client, b"hello".to_vec()).await;
    };
    let set = run_shards(&config, greet, vec![(); 3], |_, (), _| async {}).unwrap();
    let address = set.listener().unwrap().local_addr().unwrap();
    let client = || {
        let client = TcpStream::connect(address).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        client
    };
    let is_greeted = |mut client: TcpStream| client.read_exact(&mut [0; 5]).is_ok();

    // Also after it has had something to do.
    for _ in 0..2 {
        check_that_it_sleeps();
        assert!(is_greeted(client()));
    }

    // Also if somebody has to wait.
    gate.close();
    let waiting = client();
    check_that_it_sleeps();
    gate.open();
    assert!(is_greeted(waiting));
    set.shutdown_and_join().unwrap();
}

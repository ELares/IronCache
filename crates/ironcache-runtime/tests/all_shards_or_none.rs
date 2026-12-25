// SPDX-License-Identifier: MIT OR Apache-2.0
//! `run_shards` starts all the shards it is asked for, or it returns an error. The test lowers the number
//! of files that its process may open, so it is alone in this test binary.

#![cfg(unix)]

use ironcache_runtime::TokioRuntime;
use ironcache_runtime::bootstrap::{AcceptGate, DRAIN_GRACE, ShardConfig, ShardId, run_shards};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Let this process have no more than `files` files open at a time.
fn limit_open_files(files: libc::rlim_t) {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: both calls only use the `rlimit` that they get a pointer to, and it outlives them.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit), 0);
        limit.rlim_cur = files;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit), 0);
    }
}

#[test]
fn a_shard_without_an_event_loop_is_an_error() {
    limit_open_files(40);
    let cfg = ShardConfig {
        shards: 32,
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        shard_owner_ports: false,
        drain_task_grace: DRAIN_GRACE,
        accept_gate: AcceptGate::new(true),
    };
    let serve = |_rt: TokioRuntime,
                 _s: tokio::net::TcpStream,
                 _shard: ShardId,
                 _sd: Arc<AtomicBool>| async {};
    let drain = |_idx: usize, _inbox: (), _shutdown: Arc<AtomicBool>| async {};

    let Err(error) = run_shards(&cfg, serve, vec![(); 32], drain) else {
        panic!("32 shards are said to run, and there are not enough files for them");
    };
    let text = error.to_string();
    assert!(
        text.contains("cannot start the event loop of shard") && text.contains(" of 32: "),
        "{text}"
    );
}

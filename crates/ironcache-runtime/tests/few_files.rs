// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a server does if it cannot open as many files as it needs. The tests change that limit for their whole process, so
//! they are alone in this test binary, and take turns.

#![cfg(unix)]

use ironcache_runtime::bootstrap::{AcceptGate, DRAIN_GRACE, ShardConfig, ShardId, run_shards};
use ironcache_runtime::{Runtime as _, Shutdown, TokioRuntime};
use socket2::{Domain, Socket, Type};
use std::fs::File;
use std::io::Read as _;
use std::os::fd::AsRawFd as _;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

static TURNS: Mutex<()> = Mutex::new(());

/// Set how many files this process may have open at a time, and return how many it was before.
fn limit_open_files(files: libc::rlim_t) -> libc::rlim_t {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: both calls only use the `rlimit` that they get a pointer to, and it outlives them.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit), 0);
        let before = std::mem::replace(&mut limit.rlim_cur, files);
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit), 0);
        before
    }
}

/// For as long as this lives, no file can get a number from `files` on.
struct FewFiles(libc::rlim_t, #[allow(dead_code)] MutexGuard<'static, ()>);

impl FewFiles {
    fn new(files: libc::rlim_t) -> Self {
        let turn = TURNS.lock().unwrap_or_else(PoisonError::into_inner);
        FewFiles(limit_open_files(files), turn)
    }
}

impl Drop for FewFiles {
    fn drop(&mut self) {
        limit_open_files(self.0);
    }
}

fn config(shards: usize) -> ShardConfig {
    ShardConfig {
        shards,
        bind: "127.0.0.1:0".parse().unwrap(),
        shard_owner_ports: false,
        drain_task_grace: DRAIN_GRACE,
        accept_gate: AcceptGate::new(true),
    }
}

/// `run_shards` starts all the shards it is asked for, or it returns an error.
#[test]
fn a_shard_without_an_event_loop_is_an_error() {
    let _few = FewFiles::new(40);
    let serve = |_: TokioRuntime, _: tokio::net::TcpStream, _: ShardId, _: Shutdown| async {};
    let drain = |_: usize, (): (), _: Shutdown| async {};

    let Err(error) = run_shards(&config(32), serve, vec![(); 32], drain) else {
        panic!("32 shards are said to run, and there are not enough files for them");
    };
    let text = error.to_string();
    assert!(
        text.contains("cannot start the event loop of shard") && text.contains(" of 32: "),
        "{text}"
    );
}

/// Nobody can be served while there is no file for the connection. As soon as there is one, the server goes on.
#[test]
fn a_server_goes_on_when_it_can_open_files_again() {
    let few = FewFiles::new(256);
    let greet = |rt: TokioRuntime, mut client: tokio::net::TcpStream, _, _| async move {
        let _ = rt.send(&mut client, b"hello".to_vec()).await;
    };
    let set = run_shards(&config(2), greet, vec![(); 2], |_, (), _| async {}).unwrap();
    let address = set.listener().unwrap().local_addr().unwrap();
    let is_greeted_within = |mut client: &Socket, limit: Duration| {
        client.set_read_timeout(Some(limit)).unwrap();
        client.read_exact(&mut [0; 5]).is_ok()
    };

    let clients = [(); 4].map(|()| Socket::new(Domain::IPV4, Type::STREAM, None).unwrap());
    let [late, early @ ..] = &clients;
    // The system always takes the lowest number that is free.
    let next = File::open("/dev/null").unwrap().as_raw_fd();
    limit_open_files(next.try_into().unwrap());
    for client in early {
        client.connect(&address.into()).unwrap();
        assert!(!is_greeted_within(client, Duration::from_millis(50)));
    }
    limit_open_files(256);
    late.connect(&address.into()).unwrap();
    assert!(is_greeted_within(late, Duration::from_secs(20)));
    // Those who came before have waited in the queue of the socket. Only a Mac closes such connections.
    let have_waited = !cfg!(target_vendor = "apple");
    for client in early {
        let limit = Duration::from_secs(20);
        assert_eq!(is_greeted_within(client, limit), have_waited);
    }
    set.shutdown_and_join().unwrap();
    drop(few);
}

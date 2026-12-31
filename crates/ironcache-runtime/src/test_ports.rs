// SPDX-License-Identifier: MIT OR Apache-2.0
//! Ports for the servers that tests start.
//!
//! A test that lets the system choose a port, and closes it again so that its server can open it, may find that another
//! test has got the same one in between. The ports here are not among those that the system chooses, and a process
//! never gets the same one twice.
//!
//! **A port belongs to a process until that ends**, whether somebody listens there or not. Many tests stop a node of a
//! cluster and start it again later. If the node of another test came up at its port meanwhile, the others would take
//! it for the one that they miss: all tests give their nodes the same ids.

use std::fs::File;
use std::net::TcpStream;
use std::os::fd::AsRawFd as _;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};

/// Linux chooses ports from 32,768 on, and all others begin further up.
struct Ports {
    first: u16,
    count: u16,
    /// Whoever gets one also uses those that are so much higher.
    more: &'static [u16],
    /// How many this process has looked at already.
    looked_at: AtomicU32,
}

static OF_SERVERS: Ports = Ports::new(13_000, 7_000, &[]);
static OF_NODES: Ports = Ports::new(10_000, 2_700, &[10_000, 20_000]);

impl Ports {
    const fn new(first: u16, count: u16, more: &'static [u16]) -> Self {
        Ports {
            first,
            count,
            more,
            looked_at: AtomicU32::new(0),
        }
    }

    /// The first of `count` in a row that nobody uses. From now on they belong to this process.
    fn next(&self, count: u16) -> u16 {
        /// Processes with consecutive numbers begin so far from each other.
        const APART: u32 = 20;
        let all = u32::from(self.count);
        let start = std::process::id() % (all / APART) * APART;
        // Nobody listens there to find that out. If another test started a program in that moment, the new process would have a
        // copy of the open port until it begins, and a client that comes by then would be sent away.
        let is_unused = |port: u16| TcpStream::connect(("127.0.0.1", port)).is_err();
        for _ in 0..all {
            let looked_at = self.looked_at.fetch_add(count.into(), Ordering::Relaxed);
            let place = (start + looked_at % all) % all;
            let Ok(place) = u16::try_from(place + u32::from(count)) else {
                continue;
            };
            if place > self.count {
                continue;
            }
            let ports = self.first + place - count..self.first + place;
            let is_free = |port| {
                let mut all = self.more.iter().map(|&more| port + more);
                belongs_to_us(port) && is_unused(port) && all.all(is_unused)
            };
            if ports.clone().all(is_free) {
                return ports.start;
            }
        }
        panic!("there are no {count} free ports in a row");
    }
}

/// Whether `port` belongs to this process, from now on if it belonged to nobody. For each port there is a byte in a
/// file that all of them know, and whoever has locked it has the port. The system takes the lock away when the process
/// ends. Without such a file nobody can say anything against it.
fn belongs_to_us(port: u16) -> bool {
    /// It stays open: closing it would end all its locks.
    static FILE: OnceLock<Option<File>> = OnceLock::new();
    let file = FILE.get_or_init(|| {
        let path = std::env::temp_dir().join("ironcache-test-ports");
        let mut options = File::options();
        options.write(true).create(true).truncate(false);
        options.open(path).ok()
    });
    let Some(file) = file else { return true };
    // SAFETY: this is a C struct, and all zeros are valid.
    let mut byte: libc::flock = unsafe { std::mem::zeroed() };
    byte.l_type = libc::F_WRLCK as _;
    byte.l_whence = libc::SEEK_SET as _;
    byte.l_start = port.into();
    byte.l_len = 1;
    // SAFETY: the file is open, and the struct is valid for the whole call.
    unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLK, &raw const byte) == 0 }
}

/// A port for a server.
pub fn free_port() -> u16 {
    OF_SERVERS.next(1)
}

/// The first of `count` ports in a row, for a server that opens one for each shard.
pub fn free_ports_in_a_row(count: usize) -> u16 {
    OF_SERVERS.next(count.try_into().unwrap())
}

/// A port for a node of a cluster with Raft, which also uses those that are 10,000 and 20,000 higher.
pub fn port_for_node() -> u16 {
    OF_NODES.next(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::process::Command;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn nobody_gets_a_port_that_somebody_has() {
        const COUNT: u16 = 100;
        // In a cluster nobody would use these.
        static PORTS: Ports = Ports::new(12_700, COUNT, &[100]);
        let mut all: Vec<u16> = (0..COUNT / 2).map(|_| PORTS.next(1)).collect();
        // It goes through all of them before it begins again.
        let taken = TcpListener::bind(("127.0.0.1", all[1] + 100)).unwrap();
        for _ in 0..COUNT / 10 {
            let first = PORTS.next(3);
            assert!((12_700..=12_797).contains(&first), "{first}");
            all.extend(first..first + 3);
        }
        let last = PORTS.next(1);
        all.push(last);
        let count = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), count, "one was given out twice");

        let is_taken = |port: &u16| port + 100 == taken.local_addr().unwrap().port();
        assert!(
            !(0..2 * COUNT)
                .map(|_| PORTS.next(1))
                .any(|port| is_taken(&port))
        );
    }

    /// Not even for the moment in which a port is looked at. A client that has found somebody there believes that it is the
    /// server.
    #[test]
    fn nobody_listens_at_a_port_that_is_free() {
        static PORTS: Ports = Ports::new(12_940, 30, &[30]);
        let is_over = &AtomicBool::new(false);
        let starts_programs = || {
            while !is_over.load(Ordering::Relaxed) {
                assert!(Command::new("true").status().unwrap().success());
            }
        };
        let is_open = |port: &u16| TcpStream::connect(("127.0.0.1", *port)).is_ok();
        let listening = std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(starts_programs);
            }
            let looking = scope.spawn(move || {
                let ports = std::iter::repeat_with(|| PORTS.next(1)).take(400);
                let ports = ports.flat_map(|port| [port, port + 30]);
                ports.filter(is_open).collect::<Vec<_>>()
            });
            let listening = looking.join();
            is_over.store(true, Ordering::Relaxed);
            listening.unwrap()
        });
        assert!(listening.is_empty(), "somebody listens at {listening:?}");
    }

    #[test]
    fn a_port_belongs_to_a_process_until_it_ends() {
        const NAME: &str = "test_ports::tests::a_port_belongs_to_a_process_until_it_ends";
        const IS_ANOTHER: &str = "IRONCACHE_TEST_PORT_OF_ANOTHER";
        // All processes begin at the first one.
        static PORTS: Ports = Ports::new(12_900, 20, &[]);
        // Nobody listens there.
        let port = PORTS.next(1);
        if std::env::var_os(IS_ANOTHER).is_some() {
            println!("{IS_ANOTHER}={port}.");
            return;
        }
        // The same test once more, in a process of its own.
        let of_another = || {
            let mut test = Command::new(std::env::current_exe().unwrap());
            test.args(["--exact", NAME, "--nocapture"]);
            let output = test.env(IS_ANOTHER, "1").output().unwrap();
            let output = String::from_utf8(output.stdout).unwrap();
            let (_, port) = output.split_once(&format!("{IS_ANOTHER}=")).unwrap();
            let (port, _) = port.split_once('.').unwrap();
            port.parse::<u16>().unwrap()
        };
        let next = of_another();
        assert!(next > port, "{next} is not after {port}");
        assert_eq!(of_another(), next, "the other process has ended");
    }
}

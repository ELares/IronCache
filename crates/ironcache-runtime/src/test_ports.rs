// SPDX-License-Identifier: MIT OR Apache-2.0
//! Ports for the servers that tests start.
//!
//! A test that lets the system choose a port, and closes it again so that its server can open it, may find that another
//! test has got the same one in between. The ports here are not among those that the system chooses, a process never
//! gets the same one twice, and processes that run at the same time begin at different places.

use std::net::TcpListener;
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

    /// The first of `count` in a row that nobody uses.
    fn next(&self, count: u16) -> u16 {
        /// Processes with consecutive numbers begin so far from each other.
        const APART: u32 = 20;
        let all = u32::from(self.count);
        let start = std::process::id() % (all / APART) * APART;
        let is_open = |port: u16| TcpListener::bind(("127.0.0.1", port)).is_ok();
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
            let is_free =
                |port| is_open(port) && self.more.iter().all(|&more| is_open(port + more));
            if ports.clone().all(is_free) {
                return ports.start;
            }
        }
        panic!("there are no {count} free ports in a row");
    }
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
}

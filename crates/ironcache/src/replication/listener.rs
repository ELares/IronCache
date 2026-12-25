// SPDX-License-Identifier: MIT OR Apache-2.0
//! The port where other nodes connect if they want a copy of something.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use ironcache_clusterbus::ClusterSecurity;
use ironcache_repl::pairing::Pairing;
use ironcache_repl::wire::Preamble;
use tokio::io::AsyncReadExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::spawn_local;
use tokio::time::{sleep, timeout};

use super::PATIENCE;
use crate::coordinator::{Inbox, ShardWork};

/// What this port is more than the one for the clients.
const OFFSET: u16 = 20_000;

/// So many connections may be at their beginning at the same time. The others have to wait for that.
const AT_ONCE: usize = 256;

/// The port for other nodes if the one for the clients is `port`.
#[must_use]
pub const fn port_for(port: u16) -> u16 {
    if port <= u16::MAX - OFFSET {
        port + OFFSET
    } else {
        port - OFFSET
    }
}

/// A connection of another node. It has only said which shard it is for.
pub struct Connection {
    pub(super) tcp: std::net::TcpStream,
    pub(super) from: SocketAddr,
    pub(super) preamble: Preamble,
    pub(super) security: Option<ClusterSecurity>,
    /// It is still at its beginning ([`AT_ONCE`]).
    pub(super) beginning: OwnedSemaphorePermit,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Connection from {}: {:?}", self.from, self.preamble)
    }
}

/// Take the connections of other nodes as long as the server runs, and give each of them to its shard.
pub(super) async fn run(
    listener: std::net::TcpListener,
    security: Option<ClusterSecurity>,
    inbox: Inbox,
) {
    let listener = match TcpListener::from_std(listener) {
        Ok(listener) => listener,
        Err(e) => {
            tracing::error!(error = %e, "ironcache: this node can't have replicas");
            return;
        }
    };
    let beginnings = Arc::new(Semaphore::new(AT_ONCE));
    loop {
        let Ok(beginning) = Arc::clone(&beginnings).acquire_owned().await else {
            return;
        };
        match listener.accept().await {
            Ok((tcp, from)) => {
                let (security, inbox) = (security.clone(), inbox.clone());
                spawn_local(pass_on(tcp, from, beginning, security, inbox));
            }
            Err(e) => {
                // There are too many open files, for example. That can be better again in a moment.
                tracing::warn!(error = %e, "ironcache: can't take the connection of another node");
                sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Find out which shard the connection is for. If it says something else, it ends here.
async fn pass_on(
    mut tcp: TcpStream,
    from: SocketAddr,
    beginning: OwnedSemaphorePermit,
    security: Option<ClusterSecurity>,
    inbox: Inbox,
) {
    let mut bytes = [0; Preamble::LEN];
    let Ok(Ok(_)) = timeout(PATIENCE, tcp.read_exact(&mut bytes)).await else {
        return;
    };
    let Some(preamble) = Preamble::from_bytes(bytes) else {
        return;
    };
    let Ok(tcp) = tcp.into_std() else { return };
    let shard = shard_for(preamble, inbox.len() as u32);
    let connection = Connection {
        tcp,
        from,
        preamble,
        security,
        beginning,
    };
    let work = ShardWork::Replicate(Box::new(connection));
    let _ = inbox[shard].send(work).await;
}

/// Which of the `shards` of this node somebody wants. If there is no such shard, the first one says so.
fn shard_for(preamble: Preamble, shards: u32) -> usize {
    let Preamble {
        target, targets, k, ..
    } = preamble;
    let pairing = Pairing::new(shards, targets);
    pairing
        .and_then(|pairing| pairing.source(target, k))
        .unwrap_or(0) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_repl::wire::VERSION;

    #[test]
    fn the_port_for_other_nodes_follows_from_the_one_for_clients() {
        let ports = [6379, 45_535, 45_536, 65_535];
        assert_eq!(ports.map(port_for), [26_379, 65_535, 25_536, 45_535]);
    }

    #[test]
    fn a_connection_gets_to_the_shard_that_has_the_keys() {
        let shard = |target, targets, k| {
            let preamble = Preamble {
                version: VERSION,
                target,
                targets,
                k,
            };
            shard_for(preamble, 4)
        };
        assert_eq!([0, 1, 2, 3].map(|target| shard(target, 4, 0)), [0, 1, 2, 3]);
        assert_eq!([0, 1, 2, 3].map(|k| shard(0, 1, k)), [0, 1, 2, 3]);
        assert_eq!([0, 1].map(|k| shard(5, 6, k)), [1, 3]);
        // There is no such shard.
        assert_eq!([shard(0, 4, 1), shard(4, 4, 0), shard(0, 0, 0)], [0, 0, 0]);
    }
}

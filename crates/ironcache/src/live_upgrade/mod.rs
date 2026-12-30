// SPDX-License-Identifier: MIT OR Apache-2.0
//! A live upgrade: a new process takes over the port and the data of the running one, and clients hardly notice
//! (docs/design/LIVE_UPGRADE.md).
//!
//! `SIGUSR1` starts it. The old process starts the new one, and hands it its listening socket. Every shard gets its
//! data from the shard with the same number, over a unix socket:
//!
//! 1. The old process sends everything, and goes on serving. It keeps a list of the keys that change meanwhile.
//! 2. It sends what is on that list, again and again, until there is hardly anything left on it.
//! 3. It refuses writes from now on, and sends the rest. The new process saves everything to the data dir, if there
//!    is one.
//! 4. It tells the new process to take over, and ends as soon as that has happened.
//!
//! Until step 4 the old process has everything, so if something goes wrong it ends the new one and goes on by
//! itself. Nobody but the old process ever decides that. Whatever is wrong, the new process just ends, and
//! whether it does, crashes or hangs, the old one notices.
//!
//! - [`old`] is what the old process does, [`start`] how it starts the new one, and [`send`] what its shards do.
//! - [`new`] is what the new process does, and [`save`] how it saves what it gets.
//! - [`wire`] is what they say to each other.
//! - `memory` sees to it that there is enough for both of them, and `oom` tells Linux which one it should end if there
//!   is not.

mod memory;
pub mod new;
pub mod old;
mod oom;
pub mod save;
pub mod send;
pub mod start;
pub mod wire;

use ironcache_config::{ClusterMode, Config, HandoffRole};
use ironcache_server::dispatch::ServerContext;

/// Whether this process was started by another one that it takes over from.
#[must_use]
pub fn is_new_process(config: &Config) -> bool {
    config.handoff_role == HandoffRole::Receiver && config.handoff_socket.is_some()
}

/// The settings that both processes need to have in common. Each shard gets the keys of one other shard, and the
/// new process does not open a port of its own.
fn settings(ctx: &ServerContext) -> Vec<wire::Setting> {
    let layout = if ctx.layout().turns().is_some() {
        "in turn"
    } else {
        "ranges"
    };
    [
        ("shards", ctx.shards.to_string()),
        ("databases", ctx.databases.to_string()),
        ("which shard has which key", layout.to_owned()),
        ("bind", ctx.boot.bind.to_string()),
        ("port", ctx.boot.port.to_string()),
    ]
    .map(|(name, value)| (name.to_owned(), value))
    .to_vec()
}

/// Whether somebody has prepared a server with this configuration for live upgrades, and they are possible.
#[must_use]
pub fn is_prepared(config: &Config) -> bool {
    config.handoff_socket.is_some() && obstacle(config).is_none()
}

/// Why a server with this configuration cannot be upgraded live, whatever the new process is.
fn obstacle(config: &Config) -> Option<&'static str> {
    if config.cluster_mode == ClusterMode::ShardOwners {
        return Some("each shard has a port of its own (cluster_mode = shard-owners)");
    }
    if config.cluster_enabled && config.cluster_mode == ClusterMode::Raft {
        return Some(
            "the nodes of a cluster that manages itself (cluster_mode = raft) cannot do that; \
             upgrade the replica first, and then fail over to it",
        );
    }
    None
}

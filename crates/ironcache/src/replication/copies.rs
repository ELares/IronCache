// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clients that keep copies of keys (`CLIENT TRACKING`), when another node gets these keys.
//!
//! A node tells such a client when a key changes that it has read. But of what happens at another node it hears nothing. So
//! the client has to be told before anything can change there. Then it reads the key again, and is sent to that node.
//!
//! - If this node gives away some slots ([`super::export`]) or its place ([`super::hand_over`]), there is a moment in which
//!   it does nothing with these keys any more, and the other node cannot change them yet. That is when they are told
//!   ([`forget`]). They do not notice more of it than that they have to wait.
//! - If this node only hears that something has gone, each of its shards tells them as soon as it notices ([`Seen`]).

use std::sync::Arc;

use ironcache_cluster::SlotMap;
use ironcache_protocol::CLUSTER_SLOTS;
use ironcache_repl::wire::SlotSet;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::tracking;

use super::is_uncertain;
use crate::coordinator::Inbox;
use crate::locks::LockSet;
use crate::shards::{Here, Shards};

/// Another node is about to get these slots, or everything that this one has (`None`). So tell all clients to forget what
/// they have read there. This node already refuses to read anything there: nobody would tell a client about what it reads
/// after this.
pub(super) async fn forget(
    ctx: &ServerContext,
    home: ShardId,
    inbox: &Inbox,
    slots: Option<SlotSet>,
) {
    // If it has become a replica in the meantime, it hears of all changes, and so do its clients.
    debug_assert!(
        is_uncertain(ctx) || ctx.is_replica(),
        "it still reads there"
    );
    let slots = Arc::new(slots);
    let each = (0..home.total).map(|shard| {
        let slots = Arc::clone(&slots);
        let work = move |_: &mut Here<'_>| match &*slots {
            Some(slots) => tracking::slots_go(|slot| slots.has(slot)),
            None => tracking::everything_goes(),
        };
        (shard, LockSet::default(), work)
    });
    let shards = Shards {
        ctx,
        home,
        inbox,
        db: 0,
    };
    // If one of the shards is gone, the server is about to end, and closes all connections.
    let _ = shards.on_each(each).await;
}

/// What this node had when a shard looked the last time.
pub(super) struct Seen {
    /// The number of its role.
    role: u64,
    /// The slots that clients could read here.
    slots: SlotSet,
}

impl Seen {
    pub(super) fn now(map: &SlotMap) -> Self {
        let is_here = |slot: &u16| map.owns(*slot) || map.copies(*slot);
        Seen {
            role: map.role_number(),
            slots: (0..CLUSTER_SLOTS).filter(is_here).collect(),
        }
    }

    /// The nodes have agreed on something. If this one has lost anything by that, tell the clients of this shard.
    pub(super) fn look_again(&mut self, map: &SlotMap) {
        let before = std::mem::replace(self, Self::now(map));
        if map.is_replica() && self.role != before.role {
            // The slots are the same ones, but it gets their keys from another node now.
            tracking::everything_goes();
            return;
        }
        let slots = before.slots.iter();
        let gone: SlotSet = slots.filter(|&slot| !self.slots.has(slot)).collect();
        if !gone.is_empty() {
            tracking::slots_go(|slot| gone.has(slot));
        }
    }
}

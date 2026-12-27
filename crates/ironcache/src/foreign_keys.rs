// SPDX-License-Identifier: MIT OR Apache-2.0
//! After a start: are there keys whose slot belongs to another node?
//!
//! A node loads everything that is in its snapshot. If another node has the slot of a key, all clients go there, and nobody
//! can reach the key here. That happens if a server with data becomes one of several nodes that share the slots, or if
//! somebody has given slots to another node without their keys. These may be the only copy of something. So this node keeps
//! them, as Redis does, but somebody has to hear of it.
//!
//! There are others that another node has as well ([`SlotMap::is_left_over`]). Those are removed
//! (`replication/leftovers.rs`), and do not count here.

use std::collections::BTreeMap;
use std::time::Duration;

use ironcache_cluster::SlotMap;
use ironcache_config::ClusterMode;
use ironcache_env::Clock as _;
use ironcache_protocol::{CLUSTER_SLOTS, key_slot};
use ironcache_server::ServerContext;
use ironcache_storage::{Keyspace as _, ScanCursor, UnixMillis};
use tokio::time::sleep;

use crate::coordinator::this_shards_store;
use crate::serve::shard_env;

/// This looks at the keys for so long at a time, and then the shard does something else for so many times as long.
const TURN: Duration = Duration::from_millis(1);
const REST: u32 = 9;

/// Look through the keys of this shard, once, and write it into the log if there are some that nobody can reach.
pub(crate) async fn look(ctx: ServerContext, shard: usize) {
    let Some(map) = &ctx.cluster else {
        return;
    };
    if let Some(raft) = &ctx.raft {
        // Until then this node does not know who has which slots.
        if !raft.applied(0).await {
            return;
        }
    }
    let found = find(&ctx, map).await;
    let Some((slot, node)) = (found.keys()).find_map(|&slot| Some((slot, map.owner_id(slot)?)))
    else {
        return;
    };
    tracing::warn!(
        shard,
        keys = found.values().sum::<u64>(),
        slots = found.len(),
        slot,
        %node,
        "ironcache: the snapshot of this node has keys of slots that belong to other nodes. All clients go there, so nobody \
         can reach these keys here. This node keeps them"
    );
}

/// In which slots of other nodes this shard has keys, and how many.
async fn find(ctx: &ServerContext, map: &SlotMap) -> BTreeMap<u16, u64> {
    let mut found = BTreeMap::new();
    // If each shard is a node to its clients, all of these nodes are in this process. And a replica only keeps what its
    // primary has.
    let has_everything = ctx.cluster_mode() == ClusterMode::ShardOwners
        || (0..CLUSTER_SLOTS).all(|slot| map.owns(slot));
    if has_everything || map.is_replica() {
        return found;
    }
    let is_elsewhere = |slot: u16| {
        !map.owns(slot) && map.arriving_since(slot).is_none() && !map.is_left_over(slot)
    };
    let (store, env) = (this_shards_store(ctx), shard_env());
    for db in 0..ctx.databases {
        let mut cursor = ScanCursor::START;
        loop {
            let began = env.borrow().now();
            let now = UnixMillis(env.borrow().now_unix_millis());
            let mut took = Duration::ZERO;
            while took < TURN {
                let count = |key: &[u8], _| {
                    let slot = key_slot(key);
                    if is_elsewhere(slot) {
                        *found.entry(slot).or_insert(0) += 1;
                    }
                    false
                };
                (cursor, _) = store.borrow_mut().scan_step(db, cursor, 256, now, count);
                took = env.borrow().now().saturating_duration_since(began);
                if cursor.is_start() {
                    break;
                }
            }
            sleep(took * REST).await;
            if cursor.is_start() {
                break;
            }
        }
    }
    // Slots may have moved in the meantime. And what nobody has can still come here (`CLUSTER ADDSLOTS`).
    found.retain(|&slot, _| is_elsewhere(slot) && map.owner_id(slot).is_some());
    if map.is_replica() {
        found.clear();
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_shard::{on_a_shard, run};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two};

    #[test]
    fn only_what_nobody_can_reach_and_nobody_removes_is_found() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let map = ctx.cluster.clone().unwrap();
            // The slots of `a`, `b` and `c` are 15495, 3300 and 7365.
            for n in 0..1000 {
                for (db, tag) in [(0, "a"), (1, "a"), (0, "b"), (0, "c")] {
                    let set = format!("SET {{{tag}}}:{n} 1");
                    assert_eq!(run(&ctx, db, &set), Some(true));
                }
            }
            let mut found = BTreeMap::new();
            assert_eq!(find(&ctx, &map).await, found, "it has all slots itself");

            // Somebody gives a slot to the other node, without its keys, and takes the owner away from another one.
            map.give_slots(&[15495, 0], REPLICA).unwrap();
            map.clear_slot_owners(&[3300]);
            found.insert(15495, 2000);
            assert_eq!(find(&ctx, &map).await, found);
            let mut owners = ctx.clone();
            owners.boot.cluster_mode = ClusterMode::ShardOwners;
            let its = find(&owners, &map).await;
            assert!(its.is_empty(), "the other node is another shard");

            // One slot moves to the other node as it should, and one is about to come back.
            map.move_slots(&[(&[7365], None, REPLICA)]).unwrap();
            map.serves(PRIMARY, 1, 4_000).unwrap();
            map.hand_over_slots(&[7365], PRIMARY, REPLICA, 1, u64::MAX)
                .unwrap();
            assert!(!map.owns(7365) && map.is_left_over(7365));
            assert_eq!(find(&ctx, &map).await, found);
            map.move_slots(&[(&[15495], None, PRIMARY)]).unwrap();
            assert!(find(&ctx, &map).await.is_empty());
            map.keep_slots(&[15495]);
            assert!(
                map.is_left_over(15495),
                "it may have got something meanwhile"
            );
            assert!(find(&ctx, &map).await.is_empty());

            // A replica copies everything from its primary.
            map.note_removed(15495, map.leftovers([15495].into_iter())[0].1);
            assert_eq!(find(&ctx, &map).await, found);
            let slots: Vec<u16> = (0..CLUSTER_SLOTS).collect();
            map.give_slots(&slots, REPLICA).unwrap();
            assert!(find(&ctx, &map).await.len() > 1);
            let becomes_one = async { map.set_primary(PRIMARY, REPLICA).unwrap() };
            let (found, ()) = tokio::join!(find(&ctx, &map), becomes_one);
            assert!(found.is_empty());
        });
    }
}

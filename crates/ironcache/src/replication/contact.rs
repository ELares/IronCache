// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a primary does while it is cut off from the majority of the cluster
//! ([`ServerContext::is_cut_off`](ironcache_server::dispatch::ServerContext::is_cut_off)).
//!
//! The others can't tell it any more that one of its replicas has its place, so it refuses all commands about its keys
//! from that moment on ([`super::check`]). If it does not pass at once, it also gives up on those who wait for it:
//!
//! - **Its replicas.** Maybe they can still hear it. But it can't do anything for anybody, and as long as they hear it,
//!   none of them takes its place.
//! - **Clients in a blocking command**, because nothing will come for them.
//!
//! On the other hand, a node whose shards are not at work can't do much either, even if it still has contact. So every
//! shard says all the time that it is.
//!
//! Clients in a blocking command also have to know it if the slots of their keys have moved to another node. So every shard
//! looks at that, too, whenever the nodes have agreed on something.

use std::rc::Rc;
use std::time::Duration;

use tokio::time::sleep;

use super::{LOOK, Shard, source};
use crate::blocking;

/// A primary only gives up on the others after this time. When a replica gets its place, it is cut off for a moment as well,
/// and if that one has not asked it before, the last changes are still on their way.
const CERTAIN: Duration = Duration::from_secs(1);

/// Do that on this shard, as long as the server runs.
pub(super) async fn run(shard: Rc<Shard>) {
    let (map, replication) = (&shard.map, &shard.replication);
    let is_first = shard.index == 0;
    let (mut since, mut has_given_up) = (None, false);
    let (mut epoch, mut is_new) = (map.current_epoch(), false);
    loop {
        let now = replication.now();
        replication.beat(now);
        // The number of a change is there before the change itself, so there is a second look.
        let was_new = is_new;
        let before = std::mem::replace(&mut epoch, map.current_epoch());
        is_new = epoch != before;
        if is_new || was_new {
            blocking::send_away(&shard.ctx);
        }
        if shard.ctx.is_cut_off() && !map.is_replica() {
            let began = *since.get_or_insert(now);
            if now.saturating_duration_since(began) >= CERTAIN {
                if is_first && !has_given_up {
                    tracing::warn!(
                        "ironcache: this primary has no contact with the majority of the cluster, so it refuses all \
                         commands about its keys, and one of its replicas may take its place"
                    );
                }
                has_given_up = true;
                source::end_all();
                blocking::give_up(&shard.ctx);
            }
        } else {
            if is_first && has_given_up {
                tracing::info!(
                    is_replica = map.is_replica(),
                    "ironcache: this node has contact with the majority of the cluster again"
                );
            }
            (since, has_given_up) = (None, false);
        }
        sleep(LOOK).await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::shard_of;
    use super::*;
    use crate::test_shard::{Client, on_a_shard};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two_with_raft};
    use tokio::task::spawn_local;

    /// Mostly it is clear in a moment. If not, nothing is going to come for them.
    #[test]
    fn clients_wait_until_it_is_clear_where_their_keys_are() {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        on_a_shard(ctx, |ctx| async move {
            let shard = Rc::new(shard_of(ctx.clone()));
            let (map, replication) = (&shard.map, &shard.replication);
            let mut client = Client::connect(&ctx, &shard.inbox).await;
            client.send("BLPOP a 0").await;
            assert!(client.has_to_wait().await);
            spawn_local(run(Rc::clone(&shard)));
            // It has looked at everything once.
            sleep(LOOK / 2).await;

            // When this node wants to give its place away, the nodes have just agreed on something else. Then they refuse.
            map.set_committed_epoch(5);
            replication.hand_over(map.role_number(), REPLICA);
            sleep(3 * LOOK).await;
            replication.keep_role();
            sleep(2 * LOOK).await;
            assert!(client.has_to_wait().await);

            raft.cut_off_for_test(true);
            let began = replication.now();
            assert_eq!(client.reply().await, "-CLUSTERDOWN The cluster is down");
            let took = replication.now().saturating_duration_since(began);
            assert!(took >= CERTAIN, "{took:?}");
            raft.cut_off_for_test(false);
            sleep(2 * LOOK).await;

            // The next time they agree. The number of the change is there before the change itself.
            client.send("BLPOP a 0").await;
            assert!(client.has_to_wait().await);
            replication.hand_over(map.role_number(), REPLICA);
            map.set_committed_epoch(6);
            sleep(LOOK).await;
            map.fail_over(PRIMARY, REPLICA, None).unwrap();
            assert_eq!(client.reply().await, "-MOVED 15495 10.0.0.5:7005");
        });
    }
}

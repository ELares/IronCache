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
//! looks at that, too, whenever the nodes have agreed on something. The same goes for clients that keep copies of keys
//! ([`super::copies`]). These hear at once that this node is cut off, because in a moment somebody else may change the keys.

use std::rc::Rc;
use std::time::Duration;

use ironcache_server::tracking;
use tokio::time::sleep;

use super::copies::Seen;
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
    let mut seen = Seen::now(map);
    loop {
        let now = replication.now();
        replication.beat(now);
        // The number of a change is there before the change itself, so there is a second look.
        let was_new = is_new;
        let before = std::mem::replace(&mut epoch, map.current_epoch());
        is_new = epoch != before;
        if is_new || was_new {
            blocking::send_away(&shard.ctx);
            seen.look_again(map);
        }
        if shard.ctx.is_cut_off() && !map.is_replica() {
            let began = *since.get_or_insert_with(|| {
                tracking::everything_goes();
                now
            });
            if now.saturating_duration_since(began) >= CERTAIN {
                if is_first && !has_given_up {
                    tracing::warn!(
                        "ironcache: this primary has no contact with the majority of the cluster, so it refuses all \
                         commands about its keys, and one of its replicas may take its place"
                    );
                }
                has_given_up = true;
                source::end_all(now);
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
    use crate::test_support::{PRIMARY, REPLICA, link_to_primary, one_of_two_with_raft};
    use ironcache_cluster::NodeEntry;
    use ironcache_server::RaftHandle;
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

    /// Run `test` on the only shard of the node `me`. The client keeps copies of the keys `a` and `b`.
    fn with_copies(
        me: &'static str,
        test: impl AsyncFnOnce(&Shard, &RaftHandle, &mut Client) + Send + 'static,
    ) {
        let (ctx, raft) = one_of_two_with_raft(me);
        on_a_shard(ctx, move |ctx| async move {
            let shard = Rc::new(shard_of(ctx));
            let mut client = Client::with_copies(&shard.ctx, &shard.inbox).await;
            let link = (me == REPLICA).then(|| link_to_primary(&shard.ctx));
            if let Some(link) = &link {
                link.complete(7, shard.replication.now());
                assert_eq!(client.ask("READONLY").await, "+OK");
            }
            for key in ["a", "b"] {
                assert_eq!(client.ask(&format!("EXISTS {key}")).await, ":0");
            }
            spawn_local(run(Rc::clone(&shard)));
            // It has looked at everything once.
            sleep(LOOK / 2).await;
            test(&shard, &raft, &mut client).await;
        });
    }

    /// Soon after that, a replica can have its place.
    #[test]
    fn clients_forget_their_copies_as_soon_as_their_node_is_cut_off() {
        with_copies(PRIMARY, async |shard, raft, client| {
            raft.cut_off_for_test(true);
            let began = shard.replication.now();
            assert_eq!(client.has_to_forget().await, "*");
            let took = shard.replication.now().saturating_duration_since(began);
            assert!(took < CERTAIN / 2, "{took:?}");
            // Once is enough.
            sleep(2 * CERTAIN).await;
            assert!(client.has_to_wait().await);
        });
    }

    /// The nodes have agreed on it, and this one was not asked, or it is only a replica of the one that was.
    #[test]
    fn clients_forget_their_copies_of_a_slot_that_has_gone() {
        for me in [PRIMARY, REPLICA] {
            with_copies(me, async |shard, _, client| {
                let another = "cccccccccccccccccccccccccccccccccccccccc";
                shard.map.meet(NodeEntry {
                    id: another.into(),
                    host: "10.0.0.6".into(),
                    port: 7006,
                });
                // The number of the change is there before the change itself.
                shard.map.set_committed_epoch(5);
                sleep(LOOK).await;
                shard.map.give_slots(&[15495], another).unwrap();
                assert_eq!(client.has_to_forget().await, "a");
                sleep(2 * LOOK).await;
                assert!(client.has_to_wait().await);
            });
        }
    }

    #[test]
    fn clients_forget_their_copies_if_the_data_comes_from_another_node_now() {
        let fail_over = |shard: &Shard| {
            shard.map.set_committed_epoch(5);
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
        };
        with_copies(PRIMARY, async move |shard, _, client| {
            let mut waiting = Client::connect(&shard.ctx, &shard.inbox).await;
            waiting.send("BLPOP list 0").await;
            assert!(waiting.has_to_wait().await);
            fail_over(shard);
            // Everybody hears of it at the first look.
            assert!(waiting.reply().await.starts_with("-MOVED"));
            let began = shard.replication.now();
            assert_eq!(client.has_to_forget().await, "*");
            let took = shard.replication.now().saturating_duration_since(began);
            assert!(took < LOOK / 2, "{took:?}");
        });
        // Whoever gets the place goes on with what it has, and hears of every change.
        with_copies(REPLICA, async move |shard, _, client| {
            fail_over(shard);
            sleep(3 * LOOK).await;
            assert!(client.has_to_wait().await);
        });
    }
}

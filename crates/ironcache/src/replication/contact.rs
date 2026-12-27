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
    loop {
        let now = replication.now();
        replication.beat(now);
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
                blocking::send_away(&shard.ctx);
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

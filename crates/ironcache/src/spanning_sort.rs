// SPDX-License-Identifier: MIT OR Apache-2.0
//! `SORT` and `SORT_RO`, when the elements, the keys that their `BY` and `GET` patterns lead to, and the
//! destination are not all on one shard (COORDINATOR.md #107).
//!
//! The steps are those of a `SORT` on one shard ([`ironcache_server::cmd_sort`]). Only the reading and the
//! storing is done by the shards that have the keys, and the sorting here.
//!
//! With `STORE` it runs in a session ([`crate::session`]) that has all the shards locked for reading if
//! there are patterns: which keys they lead to is only known once the elements are. Without `STORE` there
//! are no locks. Then each look at the shards sees what is there at that moment.

use crate::shards::{Here, Shards};
use bytes::Bytes;
use ironcache_protocol::ErrorReply;
use ironcache_server::cmd_sort::{
    Pattern, Room, Sort, look_up, read_elements, reply_sorted, store_sorted,
};
use ironcache_server::{Request, Value};

pub(crate) async fn sort(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let in_cluster = shards.ctx.info.cluster_enabled;
    let sort = Sort::parse(request, cmd_upper == b"SORT", in_cluster)?;
    let elements = shards.read(&sort.source, |here, key| {
        read_elements(here.store, here.db, here.now, key)
    });
    let elements = elements.await??;
    // The client does not hear of changes to the keys that the patterns lead to, as in Redis: the command
    // does not name them.
    let inbox = shards.inbox.not_reading();
    let shards = Shards {
        inbox: &inbox,
        ..shards
    };
    let room = sort.room_for_weights(&elements.all)?;
    let weights = look_up_all(shards, sort.weighed_by(), &elements.all, room).await?;
    let elements = sort.order(elements, weights.into_iter().next())?;
    let room = sort.room_for_gets(&elements)?;
    let found = look_up_all(shards, sort.looks_up(), &elements, room).await?;
    let result = sort.result(elements, found);
    match &sort.destination {
        None => Ok(reply_sorted(result)),
        Some(destination) => {
            let store = shards.write(destination, move |here, key| {
                store_sorted(here.store, here.db, here.now, key, result)
            });
            store.await
        }
    }
}

/// Look up what each of `patterns` leads to from each of `elements`, as long as there is `room`.
async fn look_up_all(
    shards: Shards<'_>,
    patterns: impl IntoIterator<Item = &Pattern>,
    elements: &[Vec<u8>],
    room: Room,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, ErrorReply> {
    let patterns: Vec<&Pattern> = patterns.into_iter().collect();
    let mut keys = Vec::with_capacity(patterns.len() * elements.len());
    for pattern in &patterns {
        for element in elements {
            let key = Bytes::from(pattern.key_for(element));
            keys.push((key, pattern.field().cloned()));
        }
    }
    let read = move |here: &mut Here<'_>, key: &Bytes, field: &Option<Bytes>| {
        look_up(here.store, here.db, here.now, key, field.as_deref(), &room)
    };
    let found = shards.read_each(keys, read).await?.into_iter();
    let mut found = found.collect::<Result<Vec<_>, _>>()?.into_iter();
    Ok(patterns
        .iter()
        .map(|_| found.by_ref().take(elements.len()).collect())
        .collect())
}

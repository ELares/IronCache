// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that read several keys, combine what they find, and reply the result or store it at one
//! more key (COORDINATOR.md #107): the algebra of sets and of sorted sets, `ZRANGESTORE`, `BITOP`,
//! `PFCOUNT` and `PFMERGE`.
//!
//! The shards that have the sources read them, all at the same time. The result is put together here, and
//! stored by the shard that has the destination. All of that is done with the functions that the commands
//! themselves use when everything is on one shard, so it cannot make a difference where the keys are.
//!
//! The sources are all read before anything is written. If one of them holds the wrong kind of value, the
//! command ends there, and the destination is what it was.
//!
//! What stores a result runs in a session ([`crate::session`]), so the sources and the destination cannot
//! change on the way. What only reads does not: it sees each shard at one moment, but not all of them at
//! the same one.

use crate::serve::ShardStoreImpl;
use crate::shards::{Here, Shards};
use bytes::Bytes;
use ironcache_protocol::ErrorReply;
use ironcache_server::cmd_bitmap::{bitop_compute, parse_bitop, store_bits};
use ironcache_server::cmd_hll::{count_union, merge_objects, read_hll, store_merged};
use ironcache_server::cmd_set::{
    SetOp, parse_sintercard, read_source, reply_parts, set_of_parts, store_parts, which_are_in,
};
use ironcache_server::cmd_string::read_string;
use ironcache_server::cmd_zset::{
    AggOp, Aggregation, RangeToStore, ScoredMember, count_common, members_reply, parse_zintercard,
    read_agg_source, store_zset,
};
use ironcache_server::names::Names;
use ironcache_server::{Request, Value};
use ironcache_storage::{EncodingThresholds, SetValue};
use std::sync::Arc;

/// A shard sends the members of a set without having been asked for them if it is not larger than this.
const FEW: usize = 512;

pub(crate) async fn combine(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let args = &request.args;
    match cmd_upper {
        b"SINTER" => reply_sets(shards, SetOp::Inter, &args[1..]).await,
        b"SUNION" => reply_sets(shards, SetOp::Union, &args[1..]).await,
        b"SDIFF" => reply_sets(shards, SetOp::Diff, &args[1..]).await,
        b"SINTERCARD" => {
            let (keys, limit) = parse_sintercard(request)?;
            let parts = combine_sets(shards, SetOp::Inter, keys).await?;
            let count = parts.iter().map(Names::len).sum::<usize>();
            Ok(Value::Integer(count.min(limit) as i64))
        }
        b"SINTERSTORE" => store_sets(shards, SetOp::Inter, args).await,
        b"SUNIONSTORE" => store_sets(shards, SetOp::Union, args).await,
        b"SDIFFSTORE" => store_sets(shards, SetOp::Diff, args).await,
        b"ZINTER" => aggregate(shards, AggOp::Inter, request).await,
        b"ZUNION" => aggregate(shards, AggOp::Union, request).await,
        b"ZDIFF" => aggregate(shards, AggOp::Diff, request).await,
        b"ZINTERCARD" => {
            let (keys, limit) = parse_zintercard(request)?;
            let common = count_common(read_agg_sources(shards, keys).await?);
            Ok(Value::Integer(common.min(limit) as i64))
        }
        b"ZINTERSTORE" => aggregate_and_store(shards, AggOp::Inter, request).await,
        b"ZUNIONSTORE" => aggregate_and_store(shards, AggOp::Union, request).await,
        b"ZDIFFSTORE" => aggregate_and_store(shards, AggOp::Diff, request).await,
        b"ZRANGESTORE" => {
            let range = RangeToStore::parse(request)?;
            let pairs = shards.read(&args[2], move |here, key| {
                range.read(here.store, here.db, here.now, key)
            });
            let pairs = pairs.await??;
            store_pairs(shards, &args[1], "zrangestore", pairs).await
        }
        b"BITOP" => {
            let op = parse_bitop(request)?;
            let sources = read_sources(shards, &args[3..], |here, key| {
                read_string(here.store, here.db, here.now, key).map(Option::unwrap_or_default)
            });
            let result = bitop_compute(op.as_slice(), &sources.await?);
            let store = shards.write(&args[2], move |here, key| {
                store_bits(here.store, here.db, here.now, key, result)
            });
            store.await
        }
        b"PFCOUNT" => Ok(count_union(&read_hlls(shards, &args[1..]).await?)),
        b"PFMERGE" => {
            // The destination is a source too.
            let merged = merge_objects(&read_hlls(shards, &args[1..]).await?);
            let store = shards.write(&args[1], move |here, key| {
                store_merged(here.store, here.db, here.now, key, merged)
            });
            store.await
        }
        _ => Err(ErrorReply::syntax_error()),
    }
}

/// Have each of `keys` read by its shard. The first of them that is not what it should be is the error.
async fn read_sources<T: Send + 'static>(
    shards: Shards<'_>,
    keys: &[Bytes],
    read: impl Fn(&mut Here<'_>, &Bytes) -> Result<T, ErrorReply> + Clone + Send + 'static,
) -> Result<Vec<T>, ErrorReply> {
    let keys = keys.iter().map(|key| (key.clone(), ())).collect();
    let sources = shards.read_each(keys, move |here, key, ()| read(here, key));
    sources.await?.into_iter().collect()
}

/// The members that `op` finds in the sets at `keys`. Those of a union come in several parts, one for each
/// key, and can be there several times.
///
/// Small sets come here as a whole. The shard of a large one only says how large it is, and is then asked
/// for the members that are still in question. So nobody copies a large set to find out which of a few
/// members it has.
async fn combine_sets(
    shards: Shards<'_>,
    op: SetOp,
    keys: &[Bytes],
) -> Result<Vec<Names>, ErrorReply> {
    let read = |keys, most| {
        read_sources(shards, keys, move |here, key| {
            read_source(here.store, here.db, here.now, key, most)
        })
    };
    if op == SetOp::Union {
        let sets = read(keys, usize::MAX).await?.into_iter();
        return Ok(sets.filter_map(|set| set.members).collect());
    }
    let mut sets = read(keys, FEW).await?;

    // Everything in the result is in this one.
    let first = match op {
        SetOp::Inter => (0..sets.len()).min_by_key(|&place| sets[place].count),
        _ => None,
    };
    let first = first.unwrap_or(0);
    let mut members = if let Some(members) = sets[first].members.take() {
        members
    } else {
        let all = read(&keys[first..=first], usize::MAX).await?.pop();
        all.and_then(|set| set.members).unwrap_or_default()
    };

    // The other ones decide which of them stay.
    let stays = |is_there: bool| is_there == (op == SetOp::Inter);
    let mut large = Vec::new();
    for (place, set) in sets.into_iter().enumerate() {
        if place == first {
            continue;
        }
        if let Some(set) = set.members {
            let set = set_of_parts::<ShardStoreImpl>(&[set], &EncodingThresholds::defaults());
            members.retain(|member| stays(set.contains(member)));
        } else {
            large.push(keys[place].clone());
        }
    }
    if members.is_empty() || large.is_empty() {
        return Ok(vec![members]);
    }
    let in_question = Arc::new(members);
    let names = Arc::clone(&in_question);
    let answers = read_sources(shards, &large, move |here, key| {
        which_are_in(here.store, here.db, here.now, key, &names)
    });
    let answers = answers.await?;
    let mut members = Arc::unwrap_or_clone(in_question);
    let mut places = 0..;
    members.retain(|_| {
        let place = places.next().unwrap_or_default();
        answers.iter().all(|is_there| stays(is_there[place]))
    });
    Ok(vec![members])
}

async fn reply_sets(shards: Shards<'_>, op: SetOp, keys: &[Bytes]) -> Result<Value, ErrorReply> {
    let parts = combine_sets(shards, op, keys).await?;
    Ok(reply_parts::<ShardStoreImpl>(op, parts))
}

/// `args` are those of a command like `SINTERSTORE destination key [key ...]`, with its name.
async fn store_sets(shards: Shards<'_>, op: SetOp, args: &[Bytes]) -> Result<Value, ErrorReply> {
    let parts = combine_sets(shards, op, &args[2..]).await?;
    let store = shards.write(&args[1], move |here, key| {
        store_parts(here.store, here.db, here.now, key, op, &parts)
    });
    store.await
}

async fn read_agg_sources(
    shards: Shards<'_>,
    keys: &[Bytes],
) -> Result<Vec<Vec<ScoredMember>>, ErrorReply> {
    let read =
        |here: &mut Here<'_>, key: &Bytes| read_agg_source(here.store, here.db, here.now, key);
    read_sources(shards, keys, read).await
}

async fn aggregate(shards: Shards<'_>, op: AggOp, request: &Request) -> Result<Value, ErrorReply> {
    let args = Aggregation::parse(request, op, false)?;
    let pairs = args.combine(read_agg_sources(shards, &args.keys).await?);
    Ok(members_reply(pairs, args.with_scores))
}

async fn aggregate_and_store(
    shards: Shards<'_>,
    op: AggOp,
    request: &Request,
) -> Result<Value, ErrorReply> {
    let args = Aggregation::parse(request, op, true)?;
    let pairs = args.combine(read_agg_sources(shards, &args.keys).await?);
    store_pairs(shards, &request.args[1], op.store_command(), pairs).await
}

async fn store_pairs(
    shards: Shards<'_>,
    destination: &Bytes,
    command: &'static str,
    pairs: Vec<ScoredMember>,
) -> Result<Value, ErrorReply> {
    let store = shards.write(destination, move |here, key| {
        store_zset(here.store, here.db, here.now, key, command, pairs)
    });
    store.await
}

/// A key that does not exist is not among them.
async fn read_hlls(shards: Shards<'_>, keys: &[Bytes]) -> Result<Vec<Vec<u8>>, ErrorReply> {
    let read = |here: &mut Here<'_>, key: &Bytes| read_hll(here.store, here.db, here.now, key);
    let objects = read_sources(shards, keys, read).await?;
    Ok(objects.into_iter().flatten().collect())
}

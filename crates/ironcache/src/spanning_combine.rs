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

use crate::shards::{Here, Shards};
use bytes::Bytes;
use ironcache_protocol::ErrorReply;
use ironcache_server::cmd_bitmap::{bitop_compute, parse_bitop, store_bits};
use ironcache_server::cmd_hll::{count_union, merge_objects, read_hll, store_merged};
use ironcache_server::cmd_set::{SetOp, parse_sintercard, read_members, set_combine, store_set};
use ironcache_server::cmd_string::read_string;
use ironcache_server::cmd_zset::{
    AggOp, Aggregation, RangeToStore, ScoredMember, count_common, members_reply, parse_zintercard,
    read_agg_source, store_zset,
};
use ironcache_server::{Request, Value};

pub(crate) async fn combine(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let args = &request.args;
    match cmd_upper {
        b"SINTER" => combine_sets(shards, SetOp::Inter, &args[1..]).await,
        b"SUNION" => combine_sets(shards, SetOp::Union, &args[1..]).await,
        b"SDIFF" => combine_sets(shards, SetOp::Diff, &args[1..]).await,
        b"SINTERCARD" => {
            let (keys, limit) = parse_sintercard(request)?;
            let members = set_combine(SetOp::Inter, &read_sets(shards, keys).await?);
            Ok(Value::Integer(members.len().min(limit) as i64))
        }
        b"SINTERSTORE" => combine_and_store_sets(shards, SetOp::Inter, args).await,
        b"SUNIONSTORE" => combine_and_store_sets(shards, SetOp::Union, args).await,
        b"SDIFFSTORE" => combine_and_store_sets(shards, SetOp::Diff, args).await,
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

async fn read_sets(shards: Shards<'_>, keys: &[Bytes]) -> Result<Vec<Vec<Vec<u8>>>, ErrorReply> {
    let read = |here: &mut Here<'_>, key: &Bytes| read_members(here.store, here.db, here.now, key);
    read_sources(shards, keys, read).await
}

async fn combine_sets(shards: Shards<'_>, op: SetOp, keys: &[Bytes]) -> Result<Value, ErrorReply> {
    let members = set_combine(op, &read_sets(shards, keys).await?);
    let members = members
        .into_iter()
        .map(|member| Value::bulk(Bytes::from(member)));
    Ok(Value::Set(members.collect()))
}

/// `args` are those of a command like `SINTERSTORE destination key [key ...]`, with its name.
async fn combine_and_store_sets(
    shards: Shards<'_>,
    op: SetOp,
    args: &[Bytes],
) -> Result<Value, ErrorReply> {
    let members = set_combine(op, &read_sets(shards, &args[2..]).await?);
    let store = shards.write(&args[1], move |here, key| {
        store_set(here.store, here.db, here.now, key, op, members)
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

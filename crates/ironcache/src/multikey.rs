// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that name several keys and do the same with each (COORDINATOR.md #107), when the keys are
//! not all on one shard.
//!
//! For some of them every key is a matter of its own. All shards work at the same time, each on the keys that
//! it has, and the replies are put together here:
//!
//! - `MGET` ([`get_all`]): the values, back in the order of the client's keys.
//! - The others ([`fan_out_multikey`]): each shard gets the same command for its keys. The reply to `MSET` is
//!   `+OK`, and that to `DEL`, `EXISTS`, `UNLINK` and `TOUCH` the sum.
//!
//! If one of the shards answers with an error, so does the command: a value that could not be read must
//! not look like a key that does not exist.
//!
//! That is atomic on each shard, but not across them: another client can see that an `MSET` has arrived
//! on one shard and not yet on another, and with a memory limit one shard can take its part of it while
//! another refuses. Who needs more puts the command into a `MULTI`.
//!
//! The others look at all the keys before they do anything ([`set_all`], [`pop_from_first`]). They run in
//! a session, which keeps everybody else off the keys until they are done.

use crate::coordinator::{self, Inbox, ShardReply};
use crate::locks::{self, Access, LockSet};
use crate::shards::{Here, Shards};
use bytes::Bytes;
use ironcache_env::Clock;
use ironcache_protocol::ErrorReply;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::cmd_list::parse_mpop_args;
use ironcache_server::cmd_string::{SetAll, set_pairs, strings};
use ironcache_server::cmd_util::each_once;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{Allowance, Layout, ProtoVersion, Request, UnixMillis, Value, parse_block};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The command `verb` for each shard that has any of `keys`, with those that it has. They keep their order.
fn group_by_owner(verb: &[u8], keys: &[Bytes], layout: Layout) -> Vec<(usize, Request)> {
    let mut by_shard: BTreeMap<usize, Vec<Bytes>> = BTreeMap::new();
    for key in keys {
        let args = by_shard.entry(layout.shard_of(key));
        let args = args.or_insert_with(|| vec![Bytes::copy_from_slice(verb)]);
        args.push(key.clone());
    }
    let by_shard = by_shard.into_iter();
    by_shard
        .map(|(shard, args)| (shard, Request { args }))
        .collect()
}

/// Group MSET's (key, value) PAIRS by `owner(key)`, building one per-shard sub-`MSET` of
/// that shard's pairs flattened (`[MSET, k, v, k, v, ...]`). Mirrors [`group_by_owner`]
/// but carries the value alongside each key so the pair stays together on its owner shard.
/// Pairs are bucketed in original relative order (deterministic). `pairs` are the flat
/// `[k0, v0, k1, v1, ...]` args (the caller has validated an even count).
fn group_pairs_by_owner(pairs: &[bytes::Bytes], layout: Layout) -> Vec<(usize, Request)> {
    // The owner of each PAIR is the owner of its key (pairs[2i]).
    let n_pairs = pairs.len() / 2;
    let owners: Vec<usize> = (0..n_pairs)
        .map(|i| layout.shard_of(&pairs[2 * i]))
        .collect();

    let mut shard_order: Vec<usize> = Vec::new();
    for &o in &owners {
        if !shard_order.contains(&o) {
            shard_order.push(o);
        }
    }

    let mut subreqs: Vec<(usize, Request)> = Vec::with_capacity(shard_order.len());
    for &shard in &shard_order {
        let mut args: Vec<bytes::Bytes> = vec![bytes::Bytes::from_static(b"MSET")];
        for (i, &o) in owners.iter().enumerate() {
            if o == shard {
                args.push(pairs[2 * i].clone()); // key
                args.push(pairs[2 * i + 1].clone()); // value
            }
        }
        subreqs.push((shard, Request { args }));
    }
    subreqs
}

/// `MGET`. Each shard copies the values that it has ([`strings`]), and here they get back into the order of the client's
/// keys. All of them count together, so what the client gets is never more than it may, whatever shards that comes from.
///
/// Without one of the shards this is an error: a nil would say that there is no such key.
pub(crate) async fn get_all(shards: Shards<'_>, request: &Request) -> Result<Value, ErrorReply> {
    let keys = &request.args[1..];
    let mut by_shard: BTreeMap<usize, (Vec<usize>, Vec<Bytes>)> = BTreeMap::new();
    for (place, key) in keys.iter().enumerate() {
        let (places, keys) = by_shard.entry(shards.owner(key)).or_default();
        places.push(place);
        keys.push(key.clone());
    }
    let allowance = Arc::new(Allowance::of(shards.ctx));
    let mut places = Vec::with_capacity(by_shard.len());
    let work = by_shard.into_iter().map(|(shard, (of_keys, keys))| {
        places.push(of_keys);
        let touches = LockSet::of_keys(&keys, Access::Read);
        let allowance = Arc::clone(&allowance);
        let copy = move |here: &mut Here<'_>| {
            strings(here.store, here.db, here.now, &keys, &allowance).finish()
        };
        (shard, touches, copy)
    });
    let copies = shards.on_each(work).await?;
    let mut values = vec![Value::Null; keys.len()];
    for (places, copies) in places.into_iter().zip(copies) {
        for (place, copy) in places.into_iter().zip(copies?) {
            values[place] = copy;
        }
    }
    Ok(Value::Array(Some(values)))
}

/// SUM per-shard Integer sub-replies into one Integer (DEL / EXISTS / UNLINK / TOUCH), or
/// the error of a shard.
#[must_use]
fn sum_integers(replies: Vec<(usize, ShardReply)>) -> Value {
    if let Some(error) = coordinator::first_error(&replies) {
        return Value::error(error);
    }
    let mut total: i64 = 0;
    for (_, r) in replies {
        if let Value::Integer(n) = r.value {
            total = total.saturating_add(n);
        }
    }
    Value::Integer(total)
}

/// Merge per-shard sub-`MSET` `+OK` replies: `+OK` IFF every shard succeeded; otherwise
/// SURFACE the error so a client is never told `+OK` when a shard did not apply its pairs.
/// A sub-`MSET` non-OK reply can be EITHER a shard-unavailable Error (shutdown / shard
/// panic) OR a genuine `-OOM`: `MSET` is `denyoom`, and the admission gate runs PER SHARD,
/// so a shard over its budget rejects its sub-`MSET` with `-OOM`. We surface any error
/// uniformly (the right behavior). Note the divergence this exposes: because the fan-out
/// has NO global barrier and admission is per-shard, a spanning `MSET` can PARTIALLY apply on
/// some shards and still reply `-OOM` -- unlike single-node Redis, where `denyoom` is checked
/// once before any write so `MSET` is all-or-nothing. In a `MULTI` it is all-or-nothing here too.
#[must_use]
fn merge_mset(replies: &[(usize, ShardReply)]) -> Value {
    coordinator::first_error(replies).map_or_else(Value::ok, Value::error)
}

/// The home-core SCATTER-GATHER for a SHARD-SPANNING multi-key command (MSET / DEL / EXISTS /
/// UNLINK / TOUCH), encoding the reassembled [`Value`] into `out` with the home connection's
/// `proto` (COORDINATOR.md #107, Stage 2a).
///
/// The home shard's subset runs LOCALLY + SYNCHRONOUSLY via [`coordinator::run_local_keyed`]
/// (the `local` closure); every other participating shard runs its subset via its drain
/// loop ([`dispatch_remote_keyed`](ironcache_server::dispatch_remote_keyed)).
/// [`coordinator::fan_out_split`] gathers the `(shard, reply)` pairs, then the per-command
/// reassembly runs. The keys are extracted directly here (`req.args[1..]`, or the strided
/// keys for MSET) -- the caller (the serve loop) has already classified this as a SPANNING
/// KeyedMulti command, so the args are well-formed for these five.
///
/// `cmd_upper` is the uppercased command token (the serve loop computed it for routing).
/// Each argument is a distinct orthogonal seam the fan-out threads through (mirroring the
/// whole-keyspace `fan_out_and_merge` shape); bundling them into a struct would only
/// obscure the per-call borrows, so the over-7-args lint is allowed here with that reason.
#[allow(clippy::too_many_arguments)]
pub async fn fan_out_multikey(
    inbox: &Inbox,
    ctx: &ServerContext,
    cmd_upper: &[u8],
    request: &Request,
    db: u32,
    home: ShardId,
    out: &mut Vec<u8>,
    proto: ProtoVersion,
) {
    let layout = ctx.layout();

    let merged = match cmd_upper {
        b"MSET" => {
            // Pairs are args[1..]; group by owner(key), one sub-MSET per owning shard.
            let pairs = &request.args[1..];
            let subreqs = group_pairs_by_owner(pairs, layout);
            let replies = coordinator::fan_out_split(ctx, inbox, home, db, subreqs, |r| {
                coordinator::run_local_keyed(inbox, ctx, r, db)
            })
            .await;
            merge_mset(&replies)
        }
        // DEL / EXISTS / UNLINK / TOUCH: keys are args[1..]; one sub-CMD per owning shard,
        // SUM the integer replies.
        b"DEL" | b"EXISTS" | b"UNLINK" | b"TOUCH" => {
            let subreqs = group_by_owner(cmd_upper, &request.args[1..], layout);
            let replies = coordinator::fan_out_split(ctx, inbox, home, db, subreqs, |r| {
                coordinator::run_local_keyed(inbox, ctx, r, db)
            })
            .await;
            sum_integers(replies)
        }
        // The serve loop only routes the five supported commands here; any other token is a
        // routing bug. Reply a well-formed error rather than panicking.
        _ => Value::error(ironcache_protocol::ErrorReply::err(
            "non-fan-out multi-key command",
        )),
    };
    encode_into(out, &merged, proto);
}

/// `MSETNX` and `MSETEX`: set all the keys, or none of them if that is not what the client wants.
///
/// This runs in a session ([`crate::session`]), so nobody creates or deletes one of the keys in between.
pub(crate) async fn set_all(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let all = if cmd_upper == b"MSETNX" {
        SetAll::parse_msetnx(request)?
    } else {
        // Whichever shard they are on, they all get the same deadline.
        let now = UnixMillis(crate::serve::shard_env().borrow().now_unix_millis());
        SetAll::parse_msetex(request, now)?
    };
    let exist = shards.exist(all.keys()).await?;
    if !all.only_if.allows(exist.into_iter()) {
        return Ok(Value::Integer(0));
    }
    let mut by_shard: BTreeMap<usize, Vec<Bytes>> = BTreeMap::new();
    for pair in all.pairs.chunks_exact(2) {
        let pairs = by_shard.entry(shards.owner(&pair[0])).or_default();
        pairs.extend_from_slice(pair);
    }
    let expire = all.expire;
    let sets = by_shard.into_iter().map(|(shard, pairs)| {
        let touches = LockSet::of_keys(pairs.iter().step_by(2), Access::Write);
        let set = move |here: &mut Here<'_>| {
            set_pairs(here.store, here.db, here.now, &pairs, expire);
        };
        (shard, touches, set)
    });
    shards.on_each(sets).await?;
    Ok(Value::Integer(1))
}

/// `LMPOP` and `ZMPOP`, and in a transaction the pops that would block elsewhere: pop from the first of
/// the keys that exists.
///
/// This runs in a session ([`crate::session`]), so that key is still the first when it gets there, unless
/// it expires on the way. Then it is the next one's turn.
pub(crate) async fn pop_from_first(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let args = &request.args;
    // The command has to make sense as a whole, also if none of the keys exists. If one comes again, there
    // is nothing new to find out about it.
    let keys = match cmd_upper {
        b"LMPOP" => each_once(parse_mpop_args(&args[1..], "lmpop", &[b"LEFT", b"RIGHT"])?.keys),
        b"ZMPOP" => each_once(parse_mpop_args(&args[1..], "zmpop", &[b"MIN", b"MAX"])?.keys),
        _ => parse_block(cmd_upper, request)?.keys,
    };
    // `LMPOP numkeys key [key ...] LEFT`, `BLMPOP timeout numkeys key [key ...] LEFT`, and
    // `BLPOP key [key ...] timeout`.
    let numkeys_at = match cmd_upper {
        b"LMPOP" | b"ZMPOP" => Some(1),
        b"BLMPOP" | b"BZMPOP" => Some(2),
        _ => None,
    };
    let from = numkeys_at.map_or(1, |at| at + 1);
    let to = from + locks::keys_of(cmd_upper, request).count();
    let exist = shards.exist(keys.iter()).await?;
    let nothing = Value::Array(None);
    for (key, _) in keys.iter().zip(exist).filter(|(_, exists)| *exists) {
        // The same command, for that key alone.
        let mut one = args[..from].to_vec();
        if let Some(at) = numkeys_at {
            one[at] = Bytes::from_static(b"1");
        }
        one.push(key.clone());
        one.extend_from_slice(&args[to..]);
        let popped = shards.run(key, &Request { args: one }).await?;
        if popped != nothing {
            return Ok(popped);
        }
    }
    Ok(nothing)
}

/// Encode `value` for `proto` and append to `out` (the home-core encode; mirrors the serve
/// loop / coordinator / whole_keyspace encode). Encoding stays on the home core with the
/// home proto.
fn encode_into(out: &mut Vec<u8>, value: &Value, proto: ProtoVersion) {
    // Vec<u8> is a bytes::BufMut sink: encode writes straight into `out` (no temp BytesMut + copy).
    ironcache_protocol::encode(out, value, proto);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_shard::{NO_CHANGE, on_a_shard, on_one_shard, on_two_shards, two_shards};
    use ironcache_observe::CounterDeltas;

    fn reply(value: Value) -> ShardReply {
        ShardReply {
            value,
            deltas: CounterDeltas::default(),
        }
    }

    fn bytes(parts: &[&[u8]]) -> Vec<bytes::Bytes> {
        parts
            .iter()
            .map(|p| bytes::Bytes::copy_from_slice(p))
            .collect()
    }

    /// A shard is asked once which of its keys exist, and then the first of those gives what it has.
    #[test]
    fn a_pop_asks_about_each_key_once() {
        on_a_shard(two_shards(), |ctx| async move {
            let pop = async |shards: Shards<'_>, request: &Request| {
                pop_from_first(shards, &request.args[0], request).await
            };
            for (command, expected, left) in [
                (
                    "LMPOP 5 x{a} l{a} x{a} l{a} y{a} RIGHT COUNT 2",
                    "x{a} l{a} y{a}, l{a}",
                    1,
                ),
                (
                    "BLMPOP 0 5 x{a} l{a} x{a} l{a} y{a} RIGHT COUNT 2",
                    "x{a} l{a} y{a}, l{a}",
                    1,
                ),
                ("BLPOP x{a} l{a} x{a} l{a} 0", "x{a} l{a}, l{a}", 2),
                (
                    "ZMPOP 5 x{a} z{a} x{a} z{a} y{a} MIN COUNT 2",
                    "x{a} z{a} y{a}, z{a}",
                    1,
                ),
                (
                    "BZMPOP 0 5 x{a} z{a} x{a} z{a} y{a} MIN COUNT 2",
                    "x{a} z{a} y{a}, z{a}",
                    1,
                ),
                ("BZPOPMAX x{a} z{a} x{a} z{a} 0", "x{a} z{a}, z{a}", 2),
                // Nobody has anything.
                ("LMPOP 3 x{a} y{a} x{a} LEFT", "x{a} y{a}", 3),
            ] {
                for prepare in [
                    "DEL l{a} z{a}",
                    "RPUSH l{a} 1 2 3",
                    "ZADD z{a} 1 one 2 two 3 three",
                ] {
                    on_one_shard(&ctx, prepare);
                }
                let (reply, asked) = on_two_shards(&ctx, command, NO_CHANGE, pop).await;
                assert_eq!(asked.join(", "), expected, "{command}");
                let kind = if command.contains('Z') {
                    "ZCARD z{a}"
                } else {
                    "LLEN l{a}"
                };
                assert_eq!(on_one_shard(&ctx, kind), Value::Integer(left), "{command}");
                assert_eq!(
                    reply == Ok(Value::Array(None)),
                    left == 3,
                    "{command}: {reply:?}"
                );
            }
        });
    }

    #[test]
    fn each_shard_gets_the_command_for_its_own_keys() {
        let layout = Layout::ranges(4);
        let keys = bytes(&[b"a", b"b", b"c", b"a", b"{a}2", b"d"]);
        let mut found = 0;
        for (shard, request) in group_by_owner(b"DEL", &keys, layout) {
            assert_eq!(request.args[0].as_ref(), b"DEL");
            let of_the_shard = keys.iter().filter(|key| layout.shard_of(key) == shard);
            assert!(request.args[1..].iter().eq(of_the_shard), "{shard}");
            found += request.args.len() - 1;
        }
        assert_eq!(found, keys.len());
    }

    #[test]
    fn group_pairs_by_owner_keeps_pairs_on_their_key_owner() {
        let layout = Layout::ranges(4);
        // MSET k1 v1 k2 v2 k3 v3
        let pairs = bytes(&[b"k1", b"v1", b"k2", b"v2", b"k3", b"v3"]);
        let subreqs = group_pairs_by_owner(&pairs, layout);
        let mut seen_keys: Vec<Vec<u8>> = Vec::new();
        for (shard, req) in &subreqs {
            assert_eq!(req.args[0].as_ref(), b"MSET");
            // The sub-request is [MSET, k, v, k, v, ...]: an odd number of trailing args
            // would be a flatten bug.
            assert_eq!((req.args.len() - 1) % 2, 0, "flattened pairs stay even");
            let mut i = 1;
            while i + 1 < req.args.len() {
                let key = &req.args[i];
                assert_eq!(
                    layout.shard_of(key),
                    *shard,
                    "pair lives on its key's owner"
                );
                seen_keys.push(key.to_vec());
                i += 2;
            }
        }
        seen_keys.sort();
        assert_eq!(
            seen_keys,
            vec![b"k1".to_vec(), b"k2".to_vec(), b"k3".to_vec()],
            "every pair placed once"
        );
    }

    #[test]
    fn sum_integers_sums_or_is_an_error() {
        let replies = vec![
            (0usize, reply(Value::Integer(2))),
            (1usize, reply(Value::Integer(3))),
        ];
        assert_eq!(sum_integers(replies), Value::Integer(5));

        let with_dead = vec![
            (0usize, reply(Value::Integer(4))),
            (
                1usize,
                reply(Value::error(ErrorReply::err(
                    coordinator::SHARD_UNAVAILABLE_MSG,
                ))),
            ),
        ];
        assert!(matches!(sum_integers(with_dead), Value::Error(_)));
    }

    #[test]
    fn merge_mset_ok_unless_a_shard_unavailable() {
        let all_ok = vec![(0usize, reply(Value::ok())), (1usize, reply(Value::ok()))];
        assert_eq!(merge_mset(&all_ok), Value::ok());

        let one_dead = vec![
            (0usize, reply(Value::ok())),
            (
                1usize,
                reply(Value::error(ErrorReply::err(
                    coordinator::SHARD_UNAVAILABLE_MSG,
                ))),
            ),
        ];
        assert!(matches!(merge_mset(&one_dead), Value::Error(_)));
    }
}

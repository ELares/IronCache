// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that name several keys and do the same with each (COORDINATOR.md #107), when the keys are
//! not all on one shard.
//!
//! For some of them every key is a matter of its own ([`fan_out_multikey`]). Each shard gets the command
//! for the keys that it has, all of them at the same time, and the replies are put together here:
//!
//! - `MGET`: the values, back in the order of the client's keys.
//! - `MSET`: `+OK`.
//! - `DEL`, `EXISTS`, `UNLINK` and `TOUCH`: the sum.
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
use ironcache_server::cmd_string::{SetAll, set_pairs};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{Layout, ProtoVersion, Request, UnixMillis, Value, parse_block};
use std::collections::BTreeMap;

/// One key's routing fact: its OWNER shard and its ORIGINAL position in the command's key
/// list (the index used to place its reply back in the requested order, MGET's invariant).
struct KeyAt {
    /// The shard that owns this key.
    shard: usize,
    /// The key's 0-based position among the command's KEYS (not its arg index): for MGET
    /// `MGET k0 k1 k2` these are 0,1,2, i.e. the output-array slot the value belongs in.
    pos: usize,
}

/// Group a command's keys by OWNER shard, building one per-shard sub-[`Request`] of the
/// keys that shard owns AND recording each key's ORIGINAL position so the caller can map
/// each shard's reply back to the requested order (COORDINATOR.md #107, Stage 2a).
///
/// `verb` is the command token (`b"MGET"` / `b"DEL"` / ...); `keys` are the command's
/// keys in their ORIGINAL order (already extracted by the caller, typically
/// `req.args[1..]`). Returns:
/// - `subreqs`: one `(shard, Request)` per shard that owns at least one key, each request
///   being `[verb, that shard's keys in their original relative order...]`. A shard owning
///   no key is absent (so [`coordinator::fan_out_split`] does not contact it).
/// - `positions`: for each `(shard, _)` in `subreqs` (SAME order), the ORIGINAL positions
///   of that shard's keys, in the SAME order they appear in the sub-request. So
///   `positions[i][j]` is the original position of the j-th key in `subreqs[i]`'s request.
///
/// Determinism: the per-shard key order is preserved as the keys' original RELATIVE order
/// (a stable bucketing), so the sub-request and its `positions` stay in lockstep.
fn group_by_owner(
    verb: &[u8],
    keys: &[bytes::Bytes],
    layout: Layout,
) -> (Vec<(usize, Request)>, Vec<Vec<usize>>) {
    // Bucket each key into its owner shard, preserving original position. Using a Vec of
    // (shard, pos) then a stable partition keeps the per-shard key order = original order.
    let placed: Vec<KeyAt> = keys
        .iter()
        .enumerate()
        .map(|(pos, k)| KeyAt {
            shard: layout.shard_of(k),
            pos,
        })
        .collect();

    // Collect the DISTINCT participating shards in first-seen order (deterministic).
    let mut shard_order: Vec<usize> = Vec::new();
    for p in &placed {
        if !shard_order.contains(&p.shard) {
            shard_order.push(p.shard);
        }
    }

    let mut subreqs: Vec<(usize, Request)> = Vec::with_capacity(shard_order.len());
    let mut positions: Vec<Vec<usize>> = Vec::with_capacity(shard_order.len());
    for &shard in &shard_order {
        // The sub-request: the verb + this shard's keys, in original relative order.
        let mut args: Vec<bytes::Bytes> = Vec::new();
        args.push(bytes::Bytes::copy_from_slice(verb));
        let mut pos_for_shard: Vec<usize> = Vec::new();
        for p in &placed {
            if p.shard == shard {
                args.push(keys[p.pos].clone());
                pos_for_shard.push(p.pos);
            }
        }
        subreqs.push((shard, Request { args }));
        positions.push(pos_for_shard);
    }
    (subreqs, positions)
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

/// Reassemble per-shard sub-`MGET` array replies into ONE array of length `num_keys`,
/// placing each returned value back at its key's ORIGINAL position (NOT shard order) --
/// the order-preservation invariant the MGET fan-out exists to uphold (COORDINATOR.md
/// #107, Stage 2a).
///
/// `replies` are the `(shard, ShardReply)` pairs from [`coordinator::fan_out_split`];
/// `positions[i]` are the original positions of `subreqs[i]`'s keys (SAME order). The error
/// of a shard is the answer: a Null would say that the key does not exist.
#[must_use]
fn reassemble_mget(
    num_keys: usize,
    subreqs: &[(usize, Request)],
    positions: &[Vec<usize>],
    replies: Vec<(usize, ShardReply)>,
) -> Value {
    if let Some(error) = coordinator::first_error(&replies) {
        return Value::error(error);
    }
    let mut out: Vec<Value> = vec![Value::Null; num_keys];

    for (shard, reply) in replies {
        // Find this shard's index in subreqs to recover its key positions. fan_out_split
        // returns each shard at most once, so the first match is the one.
        let Some(idx) = subreqs.iter().position(|(s, _)| *s == shard) else {
            continue; // a shard not in subreqs cannot occur, but ignore defensively.
        };
        let pos_list = &positions[idx];
        if let Value::Array(Some(values)) = reply.value {
            // Place each returned value back at its key's ORIGINAL position. The sub-reply
            // is in the sub-request's key order, which equals pos_list's order, so the
            // j-th value belongs at pos_list[j].
            for (j, v) in values.into_iter().enumerate() {
                if let Some(&orig) = pos_list.get(j) {
                    if orig < out.len() {
                        out[orig] = v;
                    }
                }
            }
        }
    }
    Value::Array(Some(out))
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

/// The home-core SCATTER-GATHER for a SHARD-SPANNING multi-key command (one of the SIX:
/// MGET / MSET / DEL / EXISTS / UNLINK / TOUCH), encoding the reassembled [`Value`] into
/// `out` with the home connection's `proto` (COORDINATOR.md #107, Stage 2a).
///
/// The home shard's subset runs LOCALLY + SYNCHRONOUSLY via [`coordinator::run_local_keyed`]
/// (the `local` closure); every other participating shard runs its subset via its drain
/// loop ([`dispatch_remote_keyed`](ironcache_server::dispatch_remote_keyed)).
/// [`coordinator::fan_out_split`] gathers the `(shard, reply)` pairs, then the per-command
/// reassembly runs. The keys are extracted directly here (`req.args[1..]`, or the strided
/// keys for MSET) -- the caller (the serve loop) has already classified this as a SPANNING
/// KeyedMulti command, so the args are well-formed for these six.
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
        b"MGET" => {
            // Keys are args[1..]; one sub-MGET per owning shard, reassembled to original order.
            let keys = &request.args[1..];
            let (subreqs, positions) = group_by_owner(b"MGET", keys, layout);
            let replies =
                coordinator::fan_out_split(ctx, inbox, home, db, clone_subreqs(&subreqs), |r| {
                    coordinator::run_local_keyed(inbox, ctx, r, db)
                })
                .await;
            reassemble_mget(keys.len(), &subreqs, &positions, replies)
        }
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
            let keys = &request.args[1..];
            let (subreqs, _positions) = group_by_owner(cmd_upper, keys, layout);
            let replies = coordinator::fan_out_split(ctx, inbox, home, db, subreqs, |r| {
                coordinator::run_local_keyed(inbox, ctx, r, db)
            })
            .await;
            sum_integers(replies)
        }
        // The serve loop only routes the six supported commands here; any other token is a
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
    // The command has to make sense as a whole, also if none of the keys exists.
    match cmd_upper {
        b"LMPOP" => drop(parse_mpop_args(request, "lmpop", &[b"LEFT", b"RIGHT"])?),
        b"ZMPOP" => drop(parse_mpop_args(request, "zmpop", &[b"MIN", b"MAX"])?),
        _ => drop(parse_block(cmd_upper, request)?),
    }
    // `LMPOP numkeys key [key ...] LEFT`, `BLMPOP timeout numkeys key [key ...] LEFT`, and
    // `BLPOP key [key ...] timeout`.
    let numkeys_at = match cmd_upper {
        b"LMPOP" | b"ZMPOP" => Some(1),
        b"BLMPOP" | b"BZMPOP" => Some(2),
        _ => None,
    };
    let args = &request.args;
    let from = numkeys_at.map_or(1, |at| at + 1);
    let to = from + locks::keys_of(cmd_upper, request).count();
    let keys = &args[from..to];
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

/// Clone the per-shard sub-requests (cheap: `Request` is `Vec<Bytes>`, the `Bytes` are
/// refcounted), so the MGET path can keep the originals for the reassembly position lookup
/// while handing owned sub-requests to [`coordinator::fan_out_split`].
fn clone_subreqs(subreqs: &[(usize, Request)]) -> Vec<(usize, Request)> {
    subreqs.iter().map(|(s, r)| (*s, r.clone())).collect()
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

    fn bulk(s: &str) -> Value {
        Value::bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn group_by_owner_partitions_keys_and_records_positions() {
        // Over n shards, keys are bucketed to their owner and each sub-request carries the
        // keys in original relative order with matching positions.
        let layout = Layout::ranges(4);
        let keys = bytes(&[b"a", b"b", b"c", b"d", b"e"]);
        let (subreqs, positions) = group_by_owner(b"MGET", &keys, layout);
        // Every original key appears exactly once across the sub-requests, and the verb
        // leads each sub-request.
        let mut seen_positions: Vec<usize> = Vec::new();
        for ((shard, req), pos_list) in subreqs.iter().zip(positions.iter()) {
            assert_eq!(req.args[0].as_ref(), b"MGET", "verb leads sub-request");
            assert_eq!(req.args.len() - 1, pos_list.len(), "keys match positions");
            for (j, &orig) in pos_list.iter().enumerate() {
                // The j-th key in the sub-request is keys[orig], and orig's owner is shard.
                assert_eq!(req.args[1 + j], keys[orig]);
                assert_eq!(layout.shard_of(&keys[orig]), *shard);
                seen_positions.push(orig);
            }
        }
        seen_positions.sort_unstable();
        assert_eq!(seen_positions, vec![0, 1, 2, 3, 4], "every key placed once");
    }

    #[test]
    fn reassemble_mget_restores_original_argument_order_not_shard_order() {
        // Two shards, keys interleaved: k0->shard A, k1->shard B, k2->shard A. The shard
        // replies arrive in arbitrary order; the reassembly must place each value at its
        // ORIGINAL position (k0, k1, k2), NOT grouped by shard.
        // Build subreqs/positions by hand to control the mapping precisely.
        let subreqs = vec![
            (
                0usize,
                Request {
                    args: bytes(&[b"MGET", b"k0", b"k2"]),
                },
            ),
            (
                1usize,
                Request {
                    args: bytes(&[b"MGET", b"k1"]),
                },
            ),
        ];
        let positions = vec![vec![0usize, 2usize], vec![1usize]];
        // Shard 0 returns [v0, v2] (its keys in order); shard 1 returns [v1]. Deliver them
        // OUT of shard order (shard 1 first) to prove order comes from positions, not arrival.
        let replies = vec![
            (1usize, reply(Value::Array(Some(vec![bulk("v1")])))),
            (
                0usize,
                reply(Value::Array(Some(vec![bulk("v0"), bulk("v2")]))),
            ),
        ];
        let merged = reassemble_mget(3, &subreqs, &positions, replies);
        let Value::Array(Some(items)) = merged else {
            panic!("MGET reassembly must be an array");
        };
        assert_eq!(
            items,
            vec![bulk("v0"), bulk("v1"), bulk("v2")],
            "original order"
        );
    }

    #[test]
    fn reassemble_mget_is_an_error_without_one_of_the_shards() {
        // Shard 0 returns [v0, Null] (k2 absent). Shard 1 is gone, and nobody knows about k1.
        let subreqs = vec![
            (
                0usize,
                Request {
                    args: bytes(&[b"MGET", b"k0", b"k2"]),
                },
            ),
            (
                1usize,
                Request {
                    args: bytes(&[b"MGET", b"k1"]),
                },
            ),
        ];
        let positions = vec![vec![0usize, 2usize], vec![1usize]];
        let replies = vec![
            (
                0usize,
                reply(Value::Array(Some(vec![bulk("v0"), Value::Null]))),
            ),
            (
                1usize,
                reply(Value::error(ErrorReply::err(
                    coordinator::SHARD_UNAVAILABLE_MSG,
                ))),
            ),
        ];
        let merged = reassemble_mget(3, &subreqs, &positions, replies);
        let error = ErrorReply::err(coordinator::SHARD_UNAVAILABLE_MSG);
        assert_eq!(merged, Value::error(error));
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

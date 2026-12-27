// SPDX-License-Identifier: MIT OR Apache-2.0
//! Home-core SCATTER-GATHER for the whole-keyspace commands (COORDINATOR.md #107, the
//! final piece of coordinator Stage 1).
//!
//! [`CommandClass::WholeKeyspace`] commands (KEYS / SCAN / DBSIZE / FLUSHALL / FLUSHDB /
//! RANDOMKEY) used to run HOME-ONLY, so after the keyspace was PARTITIONED across shards
//! (ADR-0002) they covered only the home shard's ~1/N of keys. This module fans them out
//! across ALL shards and MERGES the per-shard partials so they cover the WHOLE keyspace
//! again (no regression):
//!
//! - **DBSIZE**: [`fan_out_all`] -> SUM the per-shard integer counts -> one Integer.
//! - **KEYS pattern**: [`fan_out_all`] -> CONCATENATE the per-shard key arrays (order is
//!   irrelevant; Redis gives no KEYS order guarantee). Each shard already glob-filtered.
//! - **FLUSHDB / FLUSHALL**: [`fan_out_all`] (broadcast) -> `+OK` IFF every shard
//!   succeeded; any shard error (e.g. shard-unavailable) surfaces as the error.
//! - **RANDOMKEY**: [`fan_out_all`] -> collect the NON-nil per-shard keys -> pick ONE
//!   UNIFORMLY among the shards-that-have-a-key using the HOME shard's Env RNG seam
//!   (ADR-0003; NO std rand), or nil if every shard was empty.
//! - **SCAN cursor [MATCH] [COUNT] [TYPE]**: NOT a broadcast. It goes through one shard after the
//!   other ([`scan_shards`]).
//!
//! With one shard the home shard IS the only shard: [`fan_out_all`] degenerates to the single local
//! call (no channel), and every merge is the reply of that shard.
//!
//! ## shard-owners: HOME-ONLY scope (#526)
//!
//! In `cluster_mode = shard-owners` the node advertises its N internal shards as N cluster
//! nodes (one per port). Because each shard's store holds EXACTLY its slot range (#520), a
//! whole-keyspace command issued to shard `i`'s port must answer for shard `i` ONLY -- the
//! per-node Redis Cluster view -- NOT the global fan-out (which would make a per-node
//! aggregator over-count DBSIZE by N and return N copies from SCAN). The serve loop routes
//! those commands to [`run_home_only`] (DBSIZE / KEYS / RANDOMKEY / FLUSHDB / FLUSHALL) and
//! [`scan_shards`] with `home_only` (SCAN pinned to the home shard). Static/Raft keep
//! the global scatter-gather above (one logical keyspace), byte-unchanged.

use crate::coordinator::{self, Inbox, ShardReply};
use bytes::Bytes;
use ironcache_env::{Env, Rng};
use ironcache_observe::KeyspaceDbLine;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ErrorReply, ProtoVersion, Request, ScanCursor, Value};
use std::collections::BTreeMap;

/// MERGE the per-shard `DBSIZE` partials into one Integer: SUM the per-shard counts, or the
/// error of a shard (a wrong arity, or the shard is gone, because the server is shutting down).
/// A non-Integer non-Error reply cannot occur (the per-shard `cmd_dbsize` always returns an
/// Integer or a wrong-arity Error).
#[must_use]
pub fn merge_dbsize(replies: Vec<(usize, ShardReply)>) -> Value {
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

/// MERGE the per-shard `KEYS pattern` partials: CONCATENATE the per-shard key arrays into
/// one array, or the error of a shard. Order is irrelevant (Redis promises none).
#[must_use]
pub fn merge_keys(replies: Vec<(usize, ShardReply)>) -> Value {
    if let Some(error) = coordinator::first_error(&replies) {
        return Value::error(error);
    }
    let mut out: Vec<Value> = Vec::new();
    for (_, r) in replies {
        if let Value::Array(Some(keys)) = r.value {
            out.extend(keys);
        }
    }
    Value::Array(Some(out))
}

/// MERGE the per-shard `FLUSHDB`/`FLUSHALL` partials: `+OK` IFF EVERY shard succeeded; any
/// shard error (a syntax error on a bad option, identical on every shard, OR a
/// shard-unavailable) is surfaced. A flush must be all-or-surfaced so a client never
/// believes the keyspace is empty when a shard failed to clear.
#[must_use]
pub fn merge_flush(replies: &[(usize, ShardReply)]) -> Value {
    coordinator::first_error(replies).map_or_else(Value::ok, Value::error)
}

/// MERGE the per-shard `RANDOMKEY` partials: collect the NON-nil per-shard keys and pick
/// ONE UNIFORMLY among the shards that HAVE a key, drawing the choice from `pick` (a u64
/// the HOME core drew from its Env RNG seam, ADR-0003; NEVER std rand). Returns nil
/// ([`Value::Null`] degraded per proto by the encoder) if every shard's db was empty.
///
/// The pick is UNIFORM OVER THE SHARDS-THAT-HAVE-A-KEY, NOT over all keys (a
/// proportional-to-size pick is explicitly not required this pass; documented). The
/// error of a shard is surfaced.
#[must_use]
pub fn merge_randomkey(replies: Vec<(usize, ShardReply)>, pick: u64) -> Value {
    if let Some(error) = coordinator::first_error(&replies) {
        return Value::error(error);
    }
    // A shard whose db is empty has a null for an answer, and no candidate.
    let keys = replies.into_iter().map(|(_, r)| r.value);
    let mut candidates: Vec<Value> = keys
        .filter(|key| matches!(key, Value::BulkString(Some(_))))
        .collect();
    if candidates.is_empty() {
        return Value::Null;
    }
    // Uniform pick among the shards-that-have-a-key, indexed by the home Env RNG draw.
    let idx = (pick % candidates.len() as u64) as usize;
    candidates.swap_remove(idx)
}

/// Add up what the shards have answered to `__ICINFOKEYSPACE`. The number of keys is the one that each shard
/// gives for DBSIZE, so the sums are those of [`merge_dbsize`]. Unlike there, a shard that answers with an
/// error (it is gone, because the server is shutting down) counts as empty: `INFO` still has a lot to say
/// without these numbers.
#[must_use]
pub fn merge_keyspace_lines(replies: &[(usize, ShardReply)]) -> Vec<KeyspaceDbLine> {
    // For each database its keys, those with a deadline, and the sum of the deadlines.
    let mut sums: BTreeMap<u32, (u64, u64, u128)> = BTreeMap::new();
    for (_, reply) in replies {
        let Value::Array(Some(numbers)) = &reply.value else {
            continue;
        };
        for line in numbers.chunks(4) {
            let &[
                Value::Integer(db),
                Value::Integer(keys),
                Value::Integer(expires),
                Value::Integer(deadline),
            ] = line
            else {
                break;
            };
            let (all_keys, all_expires, deadlines) = sums.entry(db as u32).or_default();
            *all_keys += keys as u64;
            *all_expires += expires as u64;
            *deadlines += u128::from(expires as u64) * u128::from(deadline as u64);
        }
    }
    let lines = sums.into_iter();
    lines
        .map(|(db, (keys, expires, deadlines))| KeyspaceDbLine {
            db,
            keys,
            expires,
            deadline: (deadlines / u128::from(expires).max(1)) as u64,
        })
        .collect()
}

/// Gather the NODE-WIDE INFO `# Keyspace` lines (#531): fan `__ICINFOKEYSPACE <databases>` out to
/// EVERY shard (the SAME scatter-gather DBSIZE uses -- the home shard's partial runs LOCALLY +
/// synchronously via the `local` closure, the rest via their drain loops), and add the answers up
/// with [`merge_keyspace_lines`]. The result feeds INFO's keyspace section so its `dbN:keys=...`
/// counts equal DBSIZE on a multi-shard node. Called ONLY for INFO on a >1-shard node whose reply
/// includes the keyspace section (a cold, rare command), never on the data hot path; `db` is the
/// issuing connection's selected DB (threaded to the fan-out purely as the `ShardWork.db`, ignored by
/// the per-db gather).
pub async fn gather_node_keyspace(
    inbox: &Inbox,
    ctx: &ServerContext,
    databases: u32,
    db: u32,
    home: usize,
) -> Vec<KeyspaceDbLine> {
    let request = Request {
        args: vec![
            bytes::Bytes::from_static(ironcache_server::ICINFOKEYSPACE),
            bytes::Bytes::from(databases.to_string()),
        ],
    };
    let replies = coordinator::fan_out_all(ctx, inbox, &request, db, home, || {
        coordinator::run_local_whole_keyspace(ctx, &request, db)
    })
    .await;
    merge_keyspace_lines(&replies)
}

/// The home-core SCATTER-GATHER for a broadcast whole-keyspace command (DBSIZE / KEYS /
/// FLUSHDB / FLUSHALL / RANDOMKEY): [`fan_out_all`] then the per-command merge, encoding
/// the merged [`Value`] into `out` with the home connection's `proto`.
///
/// `cmd_upper` is the uppercased command token (the caller already computed it for
/// routing). `randomkey_pick` is a u64 the caller drew from the home Env RNG seam, used
/// ONLY by RANDOMKEY to choose a shard (ignored otherwise). SCAN is NOT handled here (it
/// asks one shard after the other, see [`scan_shards`]).
///
/// Each argument is a distinct orthogonal seam (inbox/ctx/cmd/request/db/home/pick/out/
/// proto) the fan-out threads through, mirroring the serve loop's dispatch call shape;
/// bundling them into a struct would only obscure the per-call borrows, so the
/// over-7-args lint is allowed here with that justification.
#[allow(clippy::too_many_arguments)]
pub async fn fan_out_and_merge(
    inbox: &Inbox,
    ctx: &ServerContext,
    cmd_upper: &[u8],
    request: &Request,
    db: u32,
    home: usize,
    randomkey_pick: u64,
    out: &mut Vec<u8>,
    proto: ProtoVersion,
) {
    // The home shard's partial runs LOCALLY + SYNCHRONOUSLY (the `local` closure); every
    // other shard runs it via its drain loop. `fan_out_all` gathers the pairs by shard id.
    let replies = coordinator::fan_out_all(ctx, inbox, request, db, home, || {
        coordinator::run_local_whole_keyspace(ctx, request, db)
    })
    .await;

    let merged = match cmd_upper {
        b"DBSIZE" => merge_dbsize(replies),
        b"KEYS" => merge_keys(replies),
        b"FLUSHDB" | b"FLUSHALL" => merge_flush(&replies),
        b"RANDOMKEY" => merge_randomkey(replies, randomkey_pick),
        // SCAN is routed to `scan_shards`, never here; any other token cannot reach
        // here (the serve loop only sends WholeKeyspace commands to the fan-out path).
        _ => Value::error(ironcache_protocol::ErrorReply::err(
            "non-fan-out whole-keyspace command",
        )),
    };
    encode_into(out, &merged, proto);
}

/// Serve a broadcast whole-keyspace command (DBSIZE / KEYS / RANDOMKEY / FLUSHDB / FLUSHALL)
/// from the HOME shard ONLY -- NO fan-out (#526, shard-owners). Since the slot-owner
/// alignment (#520) each internal shard's store holds EXACTLY the keys in its slot range, so
/// the connecting shard's local partial IS the per-node Redis Cluster answer:
/// - `DBSIZE`: this shard's key count (a per-node sum over the N ports equals the true total,
///   each port distinct -- no more over-count by N).
/// - `KEYS pattern`: only this shard's matching keys (the union across ports is the keyspace,
///   each key once).
/// - `RANDOMKEY`: a key OWNED by this shard (its own Env RNG seam draws it, ADR-0003), or nil
///   if this shard is empty.
/// - `FLUSHDB` / `FLUSHALL`: clears ONLY this shard's slice, matching a real Redis Cluster
///   node flushing its own slots (an operator wiping the whole dataset uses a cluster-aware
///   tool that visits every node, exactly as with Redis Cluster).
///
/// This is the SAME per-shard partial [`fan_out_and_merge`] runs on every shard, but for the
/// home shard alone and encoded directly (no scatter-gather, no merge, no RNG shard-pick).
/// Static/Raft never reach here -- they keep the global [`fan_out_and_merge`], so their single
/// logical keyspace stays byte-unchanged.
pub async fn run_home_only(
    inbox: &Inbox,
    ctx: &ServerContext,
    request: &Request,
    db: u32,
    out: &mut Vec<u8>,
    proto: ProtoVersion,
) {
    let reply = match inbox.turn(ctx, request).await {
        Ok(_turn) => coordinator::run_local_whole_keyspace(ctx, request, db).value,
        Err(error) => Value::error(error),
    };
    encode_into(out, &reply, proto);
}

/// Run `request`, which is about all the keys of a shard, on `shard`: right here if that is `home`,
/// else by a hop.
pub(crate) async fn run_on_shard(
    inbox: &Inbox,
    ctx: &ServerContext,
    request: &Request,
    db: u32,
    home: usize,
    shard: usize,
) -> Value {
    if shard != home {
        return coordinator::dispatch_one_value(inbox, shard, request, db).await;
    }
    match inbox.turn(ctx, request).await {
        Ok(_turn) => coordinator::run_local_whole_keyspace(ctx, request, db).value,
        Err(error) => Value::error(error),
    }
}

/// `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`: one step through all the keys of the node.
///
/// It goes through one shard after the other, and the cursor says how far it has got: on which shard
/// it is, and where it goes on there ([`ScanCursor::on_shard`]). A shard that has no more keys passes
/// on what is left of `COUNT` to the next one. So a client gets a small database with a single call,
/// as from Redis, however many shards there are.
///
/// With `home_only` (shard-owners, #526) this port stands for one node of the cluster, which has the keys
/// of the shard `home` and no others. So the scan never leaves that one, whatever the cursor says.
pub(crate) async fn scan_shards(
    inbox: &Inbox,
    ctx: &ServerContext,
    request: &Request,
    db: u32,
    home: usize,
    home_only: bool,
) -> Value {
    if request.args.len() < 2 {
        return Value::error(ErrorReply::wrong_arity("scan"));
    }
    let Some(cursor) = ScanCursor::from_token(&request.args[1]) else {
        return Value::error(ErrorReply::invalid_cursor());
    };
    let (mut shard, mut cursor) = cursor.split();
    let mut last = inbox.len() - 1;
    if home_only {
        (shard, last) = (home, home);
    }
    if shard > last {
        // There were more shards when the client got this one.
        return Value::error(ErrorReply::invalid_cursor());
    }
    let mut step = request.clone();
    let mut keys = Vec::new();
    let next = loop {
        step.args[1] = cursor.to_token().into();
        let reply = run_on_shard(inbox, ctx, &step, db, home, shard).await;
        let (next, more, left) = match parts_of_a_step(reply) {
            Ok(parts) => parts,
            Err(error) => return error,
        };
        keys.extend(more);
        if !next.is_start() {
            break next.on_shard(shard);
        }
        if shard == last {
            break ScanCursor::START;
        }
        shard += 1;
        cursor = ScanCursor::START;
        if left == 0 {
            break cursor.on_shard(shard);
        }
        // If there are two, the last `COUNT` is the one that counts.
        step.args.truncate(request.args.len());
        let count = [Bytes::from_static(b"COUNT"), left.to_string().into()];
        step.args.extend(count);
    };
    let next = Value::bulk(next.to_token().into_bytes());
    Value::Array(Some(vec![next, Value::Array(Some(keys))]))
}

/// What a shard has answered to one step ([`cmd_scan_part`]): where it goes on there, the keys, and how
/// many keys of `COUNT` are left.
///
/// [`cmd_scan_part`]: ironcache_server::cmd_keyspace::cmd_scan_part
///
/// # Errors
/// It has answered with an error, and this is it.
fn parts_of_a_step(reply: Value) -> Result<(ScanCursor, Vec<Value>, i64), Value> {
    let Value::Array(Some(parts)) = reply else {
        return Err(reply);
    };
    if let Ok(
        [
            Value::BulkString(Some(next)),
            Value::Array(Some(keys)),
            Value::Integer(left),
        ],
    ) = <[Value; 3]>::try_from(parts)
    {
        if let Some(next) = ScanCursor::from_token(&next) {
            return Ok((next, keys, left));
        }
    }
    let error = ErrorReply::err(coordinator::SHARD_UNAVAILABLE_MSG);
    Err(Value::error(error))
}

/// Encode `value` for `proto` and append to `out` (the home-core encode; mirrors the serve
/// loop / coordinator encode). Encoding stays on the home core with the home proto.
fn encode_into(out: &mut Vec<u8>, value: &Value, proto: ProtoVersion) {
    // Vec<u8> is a bytes::BufMut sink: encode writes straight into `out` (no temp BytesMut + copy).
    ironcache_protocol::encode(out, value, proto);
}

/// Draw the RANDOMKEY shard-pick u64 from the home shard's Env RNG seam (ADR-0003), the
/// SAME seam the single-shard `dispatch_keyed_data` RANDOMKEY arm draws its index from.
/// Drawn ONCE on the home core, ONLY for a well-formed (arity-1) RANDOMKEY, so the
/// per-command RNG stream is not perturbed by anything else (mirrors the dispatch draw).
#[must_use]
pub fn randomkey_pick(request: &Request) -> u64 {
    if request.args.len() == 1 {
        crate::serve::shard_env().borrow_mut().rng().next_u64()
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_observe::CounterDeltas;
    use ironcache_protocol::ErrorReply;

    fn reply(value: Value) -> ShardReply {
        ShardReply {
            value,
            deltas: CounterDeltas::default(),
        }
    }

    fn bulk(s: &str) -> Value {
        Value::bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn dbsize_merge_sums_per_shard_counts() {
        let replies = vec![
            (0, reply(Value::Integer(3))),
            (1, reply(Value::Integer(5))),
            (2, reply(Value::Integer(0))),
        ];
        assert_eq!(merge_dbsize(replies), Value::Integer(8));
    }

    #[test]
    fn the_databases_of_the_shards_are_added_up() {
        let part = |numbers: &[i64]| {
            let numbers = numbers.iter().map(|&n| Value::Integer(n));
            reply(Value::Array(Some(numbers.collect())))
        };
        let gone = ErrorReply::err(coordinator::SHARD_UNAVAILABLE_MSG);
        let lines = merge_keyspace_lines(&[
            (0, part(&[0, 5, 1, 1_000, 3, 2, 0, 0])),
            (1, part(&[0, 4, 3, 2_000])),
            (2, part(&[])),
            (3, reply(Value::error(gone))),
        ]);
        let line = |db, keys, expires, deadline| KeyspaceDbLine {
            db,
            keys,
            expires,
            deadline,
        };
        assert_eq!(lines, [line(0, 9, 4, 1_750), line(3, 2, 0, 0)]);
    }

    #[test]
    fn an_answer_without_the_part_of_a_shard_is_an_error() {
        let gone = || {
            let error = ErrorReply::err(coordinator::SHARD_UNAVAILABLE_MSG);
            (1, reply(Value::error(error)))
        };
        let missing = |merged: Value| assert_eq!(merged, gone().1.value);
        missing(merge_dbsize(vec![(0, reply(Value::Integer(4))), gone()]));
        let keys = || (0, reply(Value::Array(Some(vec![bulk("a")]))));
        missing(merge_keys(vec![keys(), gone()]));
        missing(merge_randomkey(vec![(0, reply(bulk("a"))), gone()], 7));
        missing(merge_flush(&[(0, reply(Value::ok())), gone()]));
        missing(parts_of_a_step(gone().1.value).unwrap_err());
        missing(parts_of_a_step(Value::Array(Some(vec![bulk("0")]))).unwrap_err());
    }

    #[test]
    fn keys_merge_concatenates_all_shard_arrays() {
        let replies = vec![
            (0, reply(Value::Array(Some(vec![bulk("a"), bulk("b")])))),
            (1, reply(Value::Array(Some(vec![bulk("c")])))),
            (2, reply(Value::Array(Some(vec![])))),
        ];
        let Value::Array(Some(keys)) = merge_keys(replies) else {
            panic!("merge_keys must return an array");
        };
        let got: Vec<Vec<u8>> = keys
            .into_iter()
            .map(|v| match v {
                Value::BulkString(Some(b)) => b.to_vec(),
                other => panic!("non-bulk key {other:?}"),
            })
            .collect();
        assert_eq!(got, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn flush_merge_ok_only_when_all_ok() {
        let all_ok = vec![(0, reply(Value::ok())), (1, reply(Value::ok()))];
        assert_eq!(merge_flush(&all_ok), Value::ok());

        let one_err = vec![
            (0, reply(Value::ok())),
            (1, reply(Value::error(ErrorReply::syntax_error()))),
        ];
        assert!(matches!(merge_flush(&one_err), Value::Error(_)));
    }

    #[test]
    fn randomkey_merge_empty_is_nil_and_pick_selects_a_present_key() {
        // Every shard empty -> nil.
        let empty = vec![(0, reply(Value::Null)), (1, reply(Value::BulkString(None)))];
        assert_eq!(merge_randomkey(empty, 0), Value::Null);

        // Two shards have a key; the pick selects deterministically among them. (ShardReply
        // is not Clone, so build the input twice.)
        let some = || {
            vec![
                (0, reply(bulk("k0"))),
                (1, reply(Value::Null)),
                (2, reply(bulk("k2"))),
            ]
        };
        // pick 0 -> first candidate (k0); pick 1 -> second candidate (k2).
        assert_eq!(merge_randomkey(some(), 0), bulk("k0"));
        assert_eq!(merge_randomkey(some(), 1), bulk("k2"));
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! BLOCKING list/zset command parsing + the non-blocking ATTEMPT (PROD-9 HA polish).
//!
//! The blocking commands (BLPOP / BRPOP / BLMOVE / BRPOPLPUSH / BLMPOP / BZPOPMIN /
//! BZPOPMAX / BZMPOP) first try the non-blocking op; only when it would have returned
//! nil/empty does the client WAIT (that is the business of the serve layer: it knows the
//! connection, the other shards and the time, which this runtime-agnostic crate does not).
//! This module is the SHARED, PURE half:
//!
//! - parse each blocking command's grammar (the SAME grammar as its non-blocking sibling
//!   plus a leading/trailing `timeout`), returning a [`BlockSpec`] (the timeout, the keys,
//!   the direction, the operation) or an [`ErrorReply`] for a malformed command;
//! - [`try_block_op`]: ATTEMPT the non-blocking op against the store and return either a
//!   ready [`Value`] reply (data present, an error, or a WRONGTYPE) to send immediately, or
//!   `None` (every key empty/absent), so that the client has to wait.
//!
//! The pop bodies REUSE the exact reply shapes the non-blocking siblings build (the
//! `[key, element]` BLPOP shape, the `[key, member, score]` BZPOPMIN shape, the BLMPOP /
//! BZMPOP `[key, [...]]` shapes), so a blocked pop that succeeds is byte-identical to the
//! non-blocking pop it stands in for. Keyspace notifications are recorded by the SAME store
//! mutation path (the rmw closures), so a blocking pop fires the same `lpop`/`rpop`/
//! `zpopmin`/`zpopmax` event as the non-blocking pop.

use crate::cmd_list::{move_generic, parse_mpop_args, record_pop};
use crate::cmd_util::{ascii_upper, each_once, parse_f64, parse_i64};
use crate::cmd_zset::{finish_removal, pop_event};
use bytes::Bytes;
use ironcache_protocol::{ErrorReply, Request, Value};
use ironcache_storage::{DataType, ExpireWrite, RmwAction, RmwEntry, RmwStep, Store, UnixMillis};

/// The commands that can make a connection wait. A thin predicate (a single match) shared by the
/// router's interception gate, the in-MULTI no-block path, and the registry cross-check contract.
#[must_use]
pub fn is_blocking_command(cmd_upper: &[u8]) -> bool {
    is_blocking_pop(cmd_upper) || cmd_upper == b"WAIT"
}

/// The blocking commands that wait for a key: all of them but `WAIT`.
#[must_use]
pub fn is_blocking_pop(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"BLPOP"
            | b"BRPOP"
            | b"BLMOVE"
            | b"BRPOPLPUSH"
            | b"BLMPOP"
            | b"BZPOPMIN"
            | b"BZPOPMAX"
            | b"BZMPOP"
    )
}

/// A parsed blocking timeout in MILLISECONDS. `None` is the Redis `0` "block forever".
pub type BlockTimeoutMs = Option<u64>;

/// Parse the time-out of a blocking command: seconds, also a part of one (`BLPOP k 0.1`). `0` -> `None`
/// (block forever). The limits and the texts of the errors are those of Redis.
fn parse_timeout_secs(arg: &[u8]) -> Result<BlockTimeoutMs, ErrorReply> {
    let Some(seconds) = parse_f64(arg) else {
        return Err(ErrorReply::err("timeout is not a float or out of range"));
    };
    // Rounded up: a very short time must not turn into the 0 that means forever.
    let ms = (seconds * 1000.0).ceil();
    if ms >= i64::MAX as f64 {
        return Err(ErrorReply::err("timeout is out of range"));
    }
    if seconds < 0.0 {
        return Err(ErrorReply::err("timeout is negative"));
    }
    Ok((ms > 0.0).then_some(ms as u64))
}

/// `WAIT numreplicas timeout`: for how many replicas to wait, and for how long at most. The clients of a replica have
/// changed nothing that they could wait for.
pub fn parse_wait(req: &Request, is_on_replica: bool) -> Result<(i64, BlockTimeoutMs), ErrorReply> {
    let [_, replicas, timeout] = req.args.as_slice() else {
        return Err(ErrorReply::wrong_arity("wait"));
    };
    if is_on_replica {
        return Err(ErrorReply::err(
            "WAIT cannot be used with replica instances.",
        ));
    }
    let replicas = parse_i64(replicas).ok_or_else(ErrorReply::not_an_integer)?;
    let timeout = parse_i64(timeout)
        .ok_or_else(|| ErrorReply::err("timeout is not an integer or out of range"))?;
    let timeout = u64::try_from(timeout).map_err(|_| ErrorReply::err("timeout is negative"))?;
    Ok((replicas, (timeout > 0).then_some(timeout)))
}

/// A no-write rmw step that returns `reply` (value untouched). The shared short-circuit for
/// the blocking pop bodies (WRONGTYPE, a skip sentinel).
fn keep(reply: Value) -> RmwStep<Value> {
    RmwStep {
        action: RmwAction::Keep,
        expire: ExpireWrite::Unchanged,
        reply,
    }
}

/// The WRONGTYPE no-write step.
fn wrong_type() -> RmwStep<Value> {
    keep(Value::error(ErrorReply::wrong_type()))
}

fn bulk(bytes: Vec<u8>) -> Value {
    Value::BulkString(Some(Bytes::from(bytes)))
}

/// The parsed, validated form of a blocking command: its timeout, the operation, and the
/// keys. Built by [`parse_block`]; consumed by [`try_block_op`] (the attempt) and by the serve
/// layer (the wait).
#[derive(Debug, Clone)]
pub struct BlockSpec {
    /// The blocking timeout (ms), or `None` for "block forever".
    pub timeout_ms: BlockTimeoutMs,
    /// The keys that the command takes from, and waits for: from the first one that has something.
    /// So a key that comes again makes no difference, and is here only once. These are parts of the
    /// request, not copies, and keep all of it alive.
    pub keys: Vec<Bytes>,
    /// The concrete operation + its parsed parameters.
    pub op: BlockOp,
}

impl BlockSpec {
    /// What it takes from: a list or a sorted set.
    #[must_use]
    pub fn takes_from(&self) -> DataType {
        match self.op {
            BlockOp::Pop { .. } | BlockOp::Move { .. } | BlockOp::LMPop { .. } => DataType::List,
            BlockOp::ZPop { .. } | BlockOp::ZMPop { .. } => DataType::ZSet,
        }
    }
}

/// The blocking OPERATION, carrying the per-command parsed parameters [`try_block_op`] needs.
#[derive(Debug, Clone)]
pub enum BlockOp {
    /// BLPOP / BRPOP: pop one element from the first non-empty list. `left` selects the end.
    Pop { left: bool },
    /// BLMOVE / BRPOPLPUSH: move one element from the only key to the list `to`, which can be the same
    /// one. What happens to `to` does not matter until there is something to move.
    Move {
        to: Bytes,
        from_left: bool,
        to_left: bool,
    },
    /// BLMPOP: pop up to `count` from the first non-empty list at the chosen end.
    LMPop { left: bool, count: usize },
    /// BZPOPMIN / BZPOPMAX: pop one extreme member from the first non-empty zset.
    ZPop { max: bool },
    /// BZMPOP: pop up to `count` extreme members from the first non-empty zset.
    ZMPop { max: bool, count: usize },
}

/// Parse + validate a blocking command (NOT `WAIT`, which the serve layer handles directly:
/// it touches no keys). Returns the [`BlockSpec`] on success, or the byte-exact error reply
/// for a malformed command (wrong arity, a bad timeout, a bad direction/COUNT): that is
/// replied immediately, and the client never waits.
pub fn parse_block(cmd_upper: &[u8], req: &Request) -> Result<BlockSpec, ErrorReply> {
    match cmd_upper {
        b"BLPOP" => parse_pop(req, "blpop", BlockOp::Pop { left: true }),
        b"BRPOP" => parse_pop(req, "brpop", BlockOp::Pop { left: false }),
        b"BLMOVE" => parse_blmove(req),
        b"BRPOPLPUSH" => parse_brpoplpush(req),
        b"BLMPOP" => parse_blmpop(req),
        b"BZPOPMIN" => parse_pop(req, "bzpopmin", BlockOp::ZPop { max: false }),
        b"BZPOPMAX" => parse_pop(req, "bzpopmax", BlockOp::ZPop { max: true }),
        b"BZMPOP" => parse_bzmpop(req),
        // The router only calls this for `is_blocking_command` minus WAIT, so this is
        // unreachable in practice; treat any stray token as a wrong-arity defensive error.
        _ => Err(ErrorReply::wrong_arity(&String::from_utf8_lossy(cmd_upper))),
    }
}

/// `BLPOP key [key ...] timeout` and its relatives with the same words: BRPOP, BZPOPMIN, BZPOPMAX.
fn parse_pop(req: &Request, name: &str, op: BlockOp) -> Result<BlockSpec, ErrorReply> {
    match req.args.as_slice() {
        [_, keys @ .., timeout] if !keys.is_empty() => Ok(BlockSpec {
            timeout_ms: parse_timeout_secs(timeout)?,
            keys: each_once(keys),
            op,
        }),
        _ => Err(ErrorReply::wrong_arity(name)),
    }
}

/// `BLMOVE src dst LEFT|RIGHT LEFT|RIGHT timeout`.
fn parse_blmove(req: &Request) -> Result<BlockSpec, ErrorReply> {
    if req.args.len() != 6 {
        return Err(ErrorReply::wrong_arity("blmove"));
    }
    let from_left = parse_lr(&req.args[3])?;
    let to_left = parse_lr(&req.args[4])?;
    let timeout_ms = parse_timeout_secs(&req.args[5])?;
    Ok(BlockSpec {
        timeout_ms,
        keys: vec![req.args[1].clone()],
        op: BlockOp::Move {
            to: req.args[2].clone(),
            from_left,
            to_left,
        },
    })
}

/// `BRPOPLPUSH src dst timeout` == `BLMOVE src dst RIGHT LEFT timeout`.
fn parse_brpoplpush(req: &Request) -> Result<BlockSpec, ErrorReply> {
    if req.args.len() != 4 {
        return Err(ErrorReply::wrong_arity("brpoplpush"));
    }
    let timeout_ms = parse_timeout_secs(&req.args[3])?;
    Ok(BlockSpec {
        timeout_ms,
        keys: vec![req.args[1].clone()],
        op: BlockOp::Move {
            to: req.args[2].clone(),
            from_left: false,
            to_left: true,
        },
    })
}

/// Parse a `LEFT`/`RIGHT` direction token (case-insensitive) into `from_left`.
fn parse_lr(arg: &[u8]) -> Result<bool, ErrorReply> {
    match ascii_upper(arg).as_slice() {
        b"LEFT" => Ok(true),
        b"RIGHT" => Ok(false),
        _ => Err(ErrorReply::syntax_error()),
    }
}

/// `BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT n]`: after the leading `timeout`, the
/// REMAINDER is exactly the LMPOP grammar.
fn parse_blmpop(req: &Request) -> Result<BlockSpec, ErrorReply> {
    // Minimum: command + timeout + numkeys + 1 key + direction = 5 args.
    if req.args.len() < 5 {
        return Err(ErrorReply::wrong_arity("blmpop"));
    }
    let timeout_ms = parse_timeout_secs(&req.args[1])?;
    let parsed = parse_mpop_args(&req.args[2..], "blmpop", &[b"LEFT", b"RIGHT"])?;
    Ok(BlockSpec {
        timeout_ms,
        keys: each_once(parsed.keys),
        op: BlockOp::LMPop {
            left: parsed.direction == b"LEFT",
            count: parsed.count,
        },
    })
}

/// `BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT n]`: after the leading `timeout`, this is
/// the ZMPOP grammar.
fn parse_bzmpop(req: &Request) -> Result<BlockSpec, ErrorReply> {
    if req.args.len() < 5 {
        return Err(ErrorReply::wrong_arity("bzmpop"));
    }
    let timeout_ms = parse_timeout_secs(&req.args[1])?;
    let parsed = parse_mpop_args(&req.args[2..], "bzmpop", &[b"MIN", b"MAX"])?;
    Ok(BlockSpec {
        timeout_ms,
        keys: each_once(parsed.keys),
        op: BlockOp::ZMPop {
            max: parsed.direction == b"MAX",
            count: parsed.count,
        },
    })
}

/// ATTEMPT the non-blocking operation against `store`. Returns:
/// - `Some(value)` -> a READY reply to send immediately (data found, OR a WRONGTYPE error).
/// - `None` -> EVERY key was empty/absent: the client has to wait.
///
/// A WRONGTYPE on the first existing key is returned as a ready error (Redis: a blocking pop
/// against a wrong-type key errors immediately, it does not block). The pop bodies REUSE the
/// exact reply shapes + the store mutation path of the non-blocking siblings, so keyspace
/// notifications fire identically.
pub fn try_block_op<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    spec: &BlockSpec,
) -> Option<Value> {
    let keys = &spec.keys;
    match &spec.op {
        BlockOp::Pop { left } => try_bpop(store, db, now, keys, *left),
        BlockOp::Move {
            to,
            from_left,
            to_left,
        } => keys.iter().find_map(|from| {
            // Without a source, a move says nil.
            let moved = move_generic(store, db, now, from, to, *from_left, *to_left);
            (moved != Value::Null).then_some(moved)
        }),
        BlockOp::LMPop { left, count } => {
            crate::cmd_list::pop_some_from_first(store, db, now, keys, *left, *count)
        }
        BlockOp::ZPop { max } => try_bzpop(store, db, now, keys, *max),
        BlockOp::ZMPop { max, count } => {
            crate::cmd_zset::pop_some_from_first(store, db, now, keys, *max, *count)
        }
    }
}

/// The reply a blocking command sends when its timeout elapses with no element delivered.
/// Every blocking pop family uses the Redis NULL ARRAY (RESP2 `*-1`, RESP3 `_`) on timeout.
#[must_use]
pub fn block_timeout_reply() -> Value {
    Value::Array(None)
}

/// The NON-BLOCKING dispatch entry for a blocking command (the EXEC-replay / in-MULTI path):
/// parse + ATTEMPT, replying the result if data is present (or a parse / WRONGTYPE error),
/// else the NIL-ARRAY timeout reply IMMEDIATELY (Redis: a blocking command inside MULTI/EXEC
/// behaves non-blocking and returns nil at once if empty). It NEVER waits -- the serve layer's
/// live path intercepts the blocking command BEFORE dispatch; this arm is reached ONLY via EXEC
/// replay (and any direct dispatch with no serve-layer interception), where blocking is not
/// allowed. A malformed command replies the byte-exact parse error.
pub fn cmd_block_nonblocking<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    cmd_upper: &[u8],
    req: &Request,
) -> Value {
    let spec = match parse_block(cmd_upper, req) {
        Ok(s) => s,
        Err(e) => return Value::error(e),
    };
    // Data present (or a WRONGTYPE) -> that reply; every key empty -> nothing, at once. Like in Redis
    // that is a null array, except for a move: its reply is an element, so there it is a null string.
    try_block_op(store, db, now, &spec).unwrap_or_else(|| match spec.op {
        BlockOp::Move { .. } => Value::Null,
        _ => block_timeout_reply(),
    })
}

/// BLPOP/BRPOP attempt: pop one element from the FIRST non-empty list (in `keys` order),
/// replying `[key, element]`. `None` if every key is empty/absent.
fn try_bpop<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    keys: &[Bytes],
    left: bool,
) -> Option<Value> {
    for key in keys {
        let outcome = store.rmw_mut(db, key, now, |entry| match entry {
            // Absent: skip (the Null sentinel keeps scanning).
            RmwEntry::Vacant => keep(Value::Null),
            RmwEntry::OccupiedMut(mut o) => {
                let th = o.thresholds();
                let Some(list) = o.as_list_mut() else {
                    return wrong_type();
                };
                let popped = if left {
                    list.pop_front(&th)
                } else {
                    list.pop_back(&th)
                };
                let Some(elem) = popped else {
                    // An empty list is never stored, so this is unreachable; skip defensively.
                    return keep(Value::Null);
                };
                record_pop(key, db, left);
                let reply = Value::Array(Some(vec![Value::bulk(key.clone()), bulk(elem)]));
                let action = if list.is_empty() {
                    RmwAction::Delete
                } else {
                    RmwAction::Mutated
                };
                RmwStep {
                    action,
                    expire: ExpireWrite::Unchanged,
                    reply,
                }
            }
            RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
        });
        match outcome {
            // Skip a missing/empty key; return any real reply or WRONGTYPE.
            Value::Null => {}
            other => return Some(other),
        }
    }
    None
}

/// BZPOPMIN/BZPOPMAX attempt: pop one extreme member from the FIRST non-empty zset (in
/// `keys` order), replying `[key, member, score]`. `None` if every key is empty/absent.
// `member`/`max` read as similar to clippy but are distinct (the popped member vs the
// min/max direction flag); the names mirror the zset handler's spelling.
#[allow(clippy::similar_names)]
fn try_bzpop<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    keys: &[Bytes],
    max: bool,
) -> Option<Value> {
    for key in keys {
        let outcome = store.rmw_mut(db, key, now, |entry| match entry {
            RmwEntry::Vacant => keep(Value::Null),
            RmwEntry::OccupiedMut(mut o) => {
                let Some(zset) = o.as_zset_mut() else {
                    return wrong_type();
                };
                let popped = if max {
                    zset.pop_max(1)
                } else {
                    zset.pop_min(1)
                };
                let Some((member, score)) = popped.into_iter().next() else {
                    // An empty zset is never stored; skip defensively.
                    return keep(Value::Null);
                };
                // BZPOPMIN/BZPOPMAX reply is a FLAT 3-element [key, member, score] in BOTH
                // protocols (the score a RESP3 double / RESP2 bulk), unlike ZPOPMIN's
                // WITHSCORES nested pair shape.
                let reply = Value::Array(Some(vec![
                    Value::bulk(key.clone()),
                    bulk(member),
                    Value::Double(score),
                ]));
                finish_removal(zset, pop_event(max), key, db, reply)
            }
            RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
        });
        match outcome {
            Value::Null => {}
            other => return Some(other),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_storage::{CountingAccounting, NewValue};
    use ironcache_store::ShardStore;

    type TestStore = ShardStore<ironcache_eviction::Policy, CountingAccounting>;

    fn test_store() -> TestStore {
        ShardStore::with_hooks(
            1,
            ironcache_eviction::Policy::cache_default(),
            CountingAccounting::new(),
        )
    }

    fn req(parts: &[&[u8]]) -> Request {
        Request {
            args: parts.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
        }
    }

    const NOW: UnixMillis = UnixMillis(0);

    fn rpush(store: &mut TestStore, key: &[u8], elems: &[&[u8]]) {
        let mut args = vec![b"RPUSH".as_slice(), key];
        args.extend_from_slice(elems);
        let r = req(&args);
        crate::cmd_list::cmd_rpush(store, 0, NOW, &r);
    }

    #[test]
    fn timeout_zero_is_block_forever() {
        assert_eq!(parse_timeout_secs(b"0").unwrap(), None);
    }

    #[test]
    fn timeout_fractional_seconds_to_ms() {
        assert_eq!(parse_timeout_secs(b"0.1").unwrap(), Some(100));
        assert_eq!(parse_timeout_secs(b"1").unwrap(), Some(1000));
        // Rounded up: 0 would be forever.
        assert_eq!(parse_timeout_secs(b"0.0001").unwrap(), Some(1));
        assert_eq!(parse_timeout_secs(b"1.0001").unwrap(), Some(1001));
    }

    #[test]
    fn a_very_long_timeout_is_accepted_and_a_longer_one_is_not() {
        let ten_years = 10 * 365 * 24 * 60 * 60_u64;
        assert_eq!(
            parse_timeout_secs(ten_years.to_string().as_bytes()).unwrap(),
            Some(ten_years * 1000)
        );
        for arg in [b"9223372036854776".as_slice(), b"1e300", b"inf"] {
            assert_eq!(
                parse_timeout_secs(arg).unwrap_err().line(),
                "-ERR timeout is out of range"
            );
        }
    }

    #[test]
    fn timeout_negative_is_error() {
        for arg in [b"-1".as_slice(), b"-0.0001", b"-inf"] {
            assert_eq!(
                parse_timeout_secs(arg).unwrap_err().line(),
                "-ERR timeout is negative"
            );
        }
    }

    #[test]
    fn timeout_non_float_is_error() {
        for arg in [b"xx".as_slice(), b"", b"nan", b" 1"] {
            assert_eq!(
                parse_timeout_secs(arg).unwrap_err().line(),
                "-ERR timeout is not a float or out of range"
            );
        }
    }

    #[test]
    fn wait_takes_whole_numbers() {
        let wait = |replicas: &str, timeout: &str| {
            let request = req(&[b"WAIT", replicas.as_bytes(), timeout.as_bytes()]);
            parse_wait(&request, false).map_err(|error| error.line())
        };
        assert_eq!(wait("2", "1500"), Ok((2, Some(1500))));
        assert_eq!(wait("-1", "0"), Ok((-1, None)), "0 is forever");
        for (replicas, timeout, error) in [
            ("1.5", "0", "-ERR value is not an integer or out of range"),
            ("a", "-1", "-ERR value is not an integer or out of range"),
            ("1", "0.5", "-ERR timeout is not an integer or out of range"),
            ("1", "-1", "-ERR timeout is negative"),
        ] {
            assert_eq!(wait(replicas, timeout), Err(error.to_owned()));
        }
        assert_eq!(
            parse_wait(&req(&[b"WAIT", b"1"]), true).unwrap_err().line(),
            "-ERR wrong number of arguments for 'wait' command"
        );
        assert_eq!(
            parse_wait(&req(&[b"WAIT", b"a", b"b"]), true)
                .unwrap_err()
                .line(),
            "-ERR WAIT cannot be used with replica instances."
        );
    }

    #[test]
    fn blpop_on_present_list_pops_immediately() {
        let mut store = test_store();
        rpush(&mut store, b"k", &[b"a", b"b"]);
        let spec = parse_block(b"BLPOP", &req(&[b"BLPOP", b"k", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(
            reply,
            Value::Array(Some(vec![
                Value::bulk(Bytes::from_static(b"k")),
                Value::bulk(Bytes::from_static(b"a")),
            ]))
        );
    }

    #[test]
    fn blpop_on_empty_returns_none() {
        let mut store = test_store();
        let spec = parse_block(b"BLPOP", &req(&[b"BLPOP", b"missing", b"0"])).unwrap();
        assert!(try_block_op(&mut store, 0, NOW, &spec).is_none());
    }

    #[test]
    fn blpop_first_non_empty_wins() {
        let mut store = test_store();
        rpush(&mut store, b"k2", &[b"x"]);
        // k1 empty, k2 present: BLPOP serves k2.
        let spec = parse_block(b"BLPOP", &req(&[b"BLPOP", b"k1", b"k2", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(
            reply,
            Value::Array(Some(vec![
                Value::bulk(Bytes::from_static(b"k2")),
                Value::bulk(Bytes::from_static(b"x")),
            ]))
        );
    }

    #[test]
    fn brpop_pops_the_tail() {
        let mut store = test_store();
        rpush(&mut store, b"k", &[b"a", b"b"]);
        let spec = parse_block(b"BRPOP", &req(&[b"BRPOP", b"k", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(
            reply,
            Value::Array(Some(vec![
                Value::bulk(Bytes::from_static(b"k")),
                Value::bulk(Bytes::from_static(b"b")),
            ]))
        );
    }

    #[test]
    fn blpop_wrongtype_is_ready_error() {
        let mut store = test_store();
        store.upsert(0, b"k", NewValue::Bytes(b"v"), ExpireWrite::Clear, NOW);
        let spec = parse_block(b"BLPOP", &req(&[b"BLPOP", b"k", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert!(matches!(reply, Value::Error(_)));
    }

    #[test]
    fn bzpopmin_present_replies_key_member_score() {
        let mut store = test_store();
        crate::cmd_zset::cmd_zadd(
            &mut store,
            0,
            NOW,
            &req(&[b"ZADD", b"z", b"1", b"a", b"2", b"b"]),
        );
        let spec = parse_block(b"BZPOPMIN", &req(&[b"BZPOPMIN", b"z", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(
            reply,
            Value::Array(Some(vec![
                Value::bulk(Bytes::from_static(b"z")),
                Value::bulk(Bytes::from_static(b"a")),
                Value::Double(1.0),
            ]))
        );
    }

    #[test]
    fn bzpopmax_pops_highest() {
        let mut store = test_store();
        crate::cmd_zset::cmd_zadd(
            &mut store,
            0,
            NOW,
            &req(&[b"ZADD", b"z", b"1", b"a", b"2", b"b"]),
        );
        let spec = parse_block(b"BZPOPMAX", &req(&[b"BZPOPMAX", b"z", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(
            reply,
            Value::Array(Some(vec![
                Value::bulk(Bytes::from_static(b"z")),
                Value::bulk(Bytes::from_static(b"b")),
                Value::Double(2.0),
            ]))
        );
    }

    #[test]
    fn blmove_present_moves_and_empty_returns_none() {
        let mut store = test_store();
        rpush(&mut store, b"src", &[b"a"]);
        let spec = parse_block(
            b"BLMOVE",
            &req(&[b"BLMOVE", b"src", b"dst", b"LEFT", b"RIGHT", b"0"]),
        )
        .unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(reply, Value::bulk(Bytes::from_static(b"a")));
        // src now empty.
        assert!(try_block_op(&mut store, 0, NOW, &spec).is_none());
    }

    #[test]
    fn brpoplpush_is_right_left_move() {
        let mut store = test_store();
        rpush(&mut store, b"src", &[b"a", b"b"]);
        let spec =
            parse_block(b"BRPOPLPUSH", &req(&[b"BRPOPLPUSH", b"src", b"dst", b"0"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        // RIGHT pop -> 'b'.
        assert_eq!(reply, Value::bulk(Bytes::from_static(b"b")));
    }

    #[test]
    fn blmpop_parses_and_pops() {
        let mut store = test_store();
        rpush(&mut store, b"k", &[b"a", b"b", b"c"]);
        let spec = parse_block(
            b"BLMPOP",
            &req(&[b"BLMPOP", b"0", b"1", b"k", b"LEFT", b"COUNT", b"2"]),
        )
        .unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        assert_eq!(
            reply,
            Value::Array(Some(vec![
                Value::bulk(Bytes::from_static(b"k")),
                Value::Array(Some(vec![
                    Value::bulk(Bytes::from_static(b"a")),
                    Value::bulk(Bytes::from_static(b"b")),
                ])),
            ]))
        );
    }

    #[test]
    fn bzmpop_parses_and_pops() {
        let mut store = test_store();
        crate::cmd_zset::cmd_zadd(
            &mut store,
            0,
            NOW,
            &req(&[b"ZADD", b"z", b"1", b"a", b"2", b"b"]),
        );
        let spec = parse_block(b"BZMPOP", &req(&[b"BZMPOP", b"0", b"1", b"z", b"MIN"])).unwrap();
        let reply = try_block_op(&mut store, 0, NOW, &spec).unwrap();
        // [key, [[member, score]]] shape (ZMPOP).
        assert!(matches!(reply, Value::Array(Some(_))));
    }

    /// What a command given in one line is about.
    fn parse(command: &str) -> BlockSpec {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        parse_block(words[0], &req(&words)).expect("a blocking command")
    }

    #[test]
    fn a_pop_waits_for_all_its_keys_and_a_move_for_its_source() {
        assert_eq!(parse("BLPOP k1 k2 0").keys, ["k1", "k2"]);
        for command in [
            "BLMOVE src dst LEFT RIGHT 0",
            "BRPOPLPUSH src dst 0",
            // It is the same list.
            "BLMOVE dst dst RIGHT LEFT 0",
        ] {
            let moves = parse(command);
            let source = command.split(' ').nth(1).unwrap();
            assert_eq!(moves.keys, [source]);
            let BlockOp::Move { to, .. } = &moves.op else {
                panic!("{:?}", moves.op)
            };
            assert_eq!(to, "dst");
            assert_eq!(moves.takes_from(), DataType::List);
        }
        let sorted = parse("BZPOPMIN z1 z2 0");
        assert_eq!(sorted.keys, ["z1", "z2"]);
        assert_eq!(sorted.takes_from(), DataType::ZSet);
    }

    /// It takes from the first key that has something. So only the first time matters that a key is named.
    #[test]
    fn a_key_is_there_once_however_often_it_is_named() {
        for command in [
            "BLPOP b a b b c a 0",
            "BRPOP b a b b c a 0",
            "BZPOPMIN b a b b c a 0",
            "BZPOPMAX b a b b c a 0",
            "BLMPOP 0 6 b a b b c a LEFT COUNT 2",
            "BZMPOP 0 6 b a b b c a MAX",
        ] {
            assert_eq!(parse(command).keys, ["b", "a", "c"], "{command}");
        }
    }

    /// A client may wait with a great many of them.
    #[test]
    fn the_keys_are_parts_of_the_request() {
        for words in [
            vec![b"BLPOP".as_slice(), b"a", b"b", b"0"],
            vec![b"BRPOPLPUSH", b"a", b"b", b"0"],
            vec![b"BLMPOP", b"0", b"2", b"a", b"b", b"LEFT"],
            vec![b"BZMPOP", b"0", b"2", b"a", b"b", b"MIN"],
        ] {
            let request = req(&words);
            let spec = parse_block(words[0], &request).unwrap();
            let mut keys = spec.keys;
            if let BlockOp::Move { to, .. } = spec.op {
                keys.push(to);
            }
            assert_eq!(keys, ["a", "b"]);
            for key in keys {
                let is_it = |arg: &Bytes| arg.as_ptr() == key.as_ptr();
                assert!(request.args.iter().any(is_it), "{words:?}");
            }
        }
    }

    #[test]
    fn a_move_from_a_list_to_itself_turns_it() {
        let mut store = test_store();
        rpush(&mut store, b"k", &[b"a", b"b", b"c"]);
        for (command, moved, list) in [
            ("BLMOVE k k LEFT RIGHT 0", "a", ["b", "c", "a"]),
            ("BRPOPLPUSH k k 0", "a", ["a", "b", "c"]),
        ] {
            let reply = try_block_op(&mut store, 0, NOW, &parse(command));
            assert_eq!(reply, Some(Value::bulk(moved)), "{command}");
            let all = req(&[b"LRANGE", b"k", b"0", b"-1"]);
            let now = crate::cmd_list::cmd_lrange(&mut store, 0, NOW, &all);
            assert_eq!(now, Value::Array(Some(list.map(Value::bulk).into())));
        }
    }

    #[test]
    fn arity_errors() {
        assert!(parse_block(b"BLPOP", &req(&[b"BLPOP", b"k"])).is_err());
        assert!(parse_block(b"BLMOVE", &req(&[b"BLMOVE", b"s", b"d"])).is_err());
        assert!(parse_block(b"BLMPOP", &req(&[b"BLMPOP", b"0"])).is_err());
    }
}

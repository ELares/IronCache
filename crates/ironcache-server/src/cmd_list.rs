// SPDX-License-Identifier: MIT OR Apache-2.0
//! List-type command handlers over the storage waist (COMMANDS.md list semantics,
//! COLLECTIONS.md / LIST_LARGE.md, the in-place-mutation RMW extension, PR-5).
//!
//! Every MUTATING list command routes through [`Store::rmw_mut`] (the collection
//! in-place-mutation arm): the closure edits the stored list through the typed
//! [`ListValue`] view on [`RmwEntry::OccupiedMut`] and returns [`RmwAction::Mutated`]
//! (the store measures the byte delta, recomputes the encoding, and deletes the key
//! if the edit emptied the list), or [`RmwAction::Insert`] to create the list on a
//! missing key (LPUSH/RPUSH/... on a vacant key), or [`RmwAction::Delete`] when the
//! handler knows the post-edit count is zero (e.g. LPOP that drains the last element).
//! READ-ONLY list commands (LLEN/LRANGE/LINDEX/LPOS) also go through `rmw_mut` with
//! [`RmwAction::Keep`] (no write, no accounting change): the typed view is the only
//! way to read list contents through the waist, and `Keep` leaves the value untouched.
//!
//! WRONGTYPE is checked before any mutation: a list command on a non-list key returns
//! `-WRONGTYPE` with no write (the typed [`OccupiedEntryMut::as_list_mut`] returns
//! `None` for a non-list, and the handler maps that to WRONGTYPE + `Keep`).
//!
//! A list is NEVER stored empty: when the last element is removed (LPOP/RPOP/LREM/
//! LTRIM to empty) the key is deleted (the store's empty-collection-deletes-key
//! backstop, plus the explicit `Delete` action where the handler can tell). So an
//! empty list is never observable, matching Redis.
//!
//! The NON-blocking multi-key pop LMPOP is here (it pops from the first non-empty list
//! among the named keys). The BLOCKING variants (BLPOP/BRPOP/BLMOVE/BLMPOP) are in
//! `cmd_block`.

use crate::cmd_util::{ascii_upper, parse_i64_strict};
use bytes::Bytes;
use ironcache_config::notify::{EventClass, record};
use ironcache_protocol::{ErrorReply, Request, Value};
use ironcache_storage::{
    DataType, ExpireWrite, ListValue, NewValueOwned, RmwAction, RmwEntry, RmwStep, Store,
    UnixMillis,
};

/// A no-write rmw step that returns `reply` (value untouched, TTL untouched). The
/// shared abort/short-circuit path for the list handlers (WRONGTYPE, read replies).
fn keep(reply: Value) -> RmwStep<Value> {
    RmwStep {
        action: RmwAction::Keep,
        expire: ExpireWrite::Unchanged,
        reply,
    }
}

/// The WRONGTYPE no-write step (a list command against a non-list key).
fn wrong_type() -> RmwStep<Value> {
    keep(Value::error(ErrorReply::wrong_type()))
}

/// A bulk reply from owned bytes.
fn bulk(bytes: Vec<u8>) -> Value {
    Value::BulkString(Some(Bytes::from(bytes)))
}

/// Build a serialized list value (one element-vector) from `elems` for the CREATE
/// path (LPUSH/RPUSH/... on a missing key). The store classifies the bytes as a list
/// via [`NewValueOwned::List`].
fn new_list(elems: Vec<Vec<u8>>) -> NewValueOwned {
    NewValueOwned::list(elems)
}

/// Record the event of a push to the left or the right end of the list at `key`.
fn record_push(key: &[u8], db: u32, left: bool) {
    record(
        EventClass::List,
        if left { "lpush" } else { "rpush" },
        key,
        db,
    );
}

/// Record the event of a pop from the left or the right end of the list at `key`.
pub(crate) fn record_pop(key: &[u8], db: u32, left: bool) {
    record(
        EventClass::List,
        if left { "lpop" } else { "rpop" },
        key,
        db,
    );
}

// ---------------------------------------------------------------------------
// Push commands: LPUSH / RPUSH (create-on-missing) and LPUSHX / RPUSHX (only if the
// key already holds a list). Variadic; return the new length.
// ---------------------------------------------------------------------------

/// Shared body for LPUSH/RPUSH/LPUSHX/RPUSHX. `front` selects the end; `only_existing`
/// gates the X variants (no create on a missing key). Elements are pushed in argument
/// order, each becoming the NEW head for the front variants (so `LPUSH k a b c` yields
/// `c b a` at the head, matching Redis).
fn push_generic<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    req: &Request,
    front: bool,
    only_existing: bool,
    cmd_name: &str,
) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity(cmd_name));
    }
    // The elements to push, in argument order.
    let elems: Vec<Vec<u8>> = req.args[2..].iter().map(|b| b.to_vec()).collect();
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => {
            if only_existing {
                // LPUSHX/RPUSHX on a missing key: no-op, reply 0.
                return keep(Value::Integer(0));
            }
            // Create the list. For a front push, the elements are prepended in order,
            // so the LAST argument ends up at the head: building head-to-tail means
            // reversing the args for a front push, appending for a back push.
            let mut ordered: Vec<Vec<u8>> = Vec::with_capacity(elems.len());
            if front {
                for e in elems.iter().rev() {
                    ordered.push(e.clone());
                }
            } else {
                ordered.extend(elems.iter().cloned());
            }
            let len = ordered.len() as i64;
            record_push(key, db, front);
            RmwStep {
                action: RmwAction::Insert(new_list(ordered)),
                // A freshly created list has no TTL (Redis: a created key has no TTL).
                expire: ExpireWrite::Clear,
                reply: Value::Integer(len),
            }
        }
        RmwEntry::OccupiedMut(mut o) => {
            let th = o.thresholds();
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            for e in &elems {
                if front {
                    list.push_front(e, &th);
                } else {
                    list.push_back(e, &th);
                }
            }
            record_push(key, db, front);
            let len = list.len() as i64;
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: Value::Integer(len),
            }
        }
        // `rmw_mut` yields Vacant or OccupiedMut, never the read-only Occupied arm.
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LPUSH key element [element ...]` -> the new list length.
pub fn cmd_lpush<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    push_generic(store, db, now, req, true, false, "lpush")
}

/// `RPUSH key element [element ...]` -> the new list length.
pub fn cmd_rpush<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    push_generic(store, db, now, req, false, false, "rpush")
}

/// `LPUSHX key element [element ...]` -> the new length, or 0 if the key is absent
/// (only pushes if the key already holds a list).
pub fn cmd_lpushx<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    push_generic(store, db, now, req, true, true, "lpushx")
}

/// `RPUSHX key element [element ...]` -> the new length, or 0 if the key is absent.
pub fn cmd_rpushx<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    push_generic(store, db, now, req, false, true, "rpushx")
}

// ---------------------------------------------------------------------------
// Pop commands: LPOP / RPOP, with the optional count form.
// ---------------------------------------------------------------------------

/// Shared body for LPOP/RPOP. `front` selects the end. Without a count, returns the
/// single popped element as a bulk (or nil if absent). With a count, returns an array
/// of up to `count` popped elements (or nil array if the key is absent); a count of 0
/// returns an empty array on a present key, and changes nothing. When the pop drains the
/// list, the key is deleted (RmwAction::Delete, or the store's empty backstop on the
/// Mutated path).
fn pop_generic<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    req: &Request,
    front: bool,
    cmd_name: &str,
) -> Value {
    // Arity: `LPOP key` or `LPOP key count`.
    if req.args.len() < 2 || req.args.len() > 3 {
        return Value::error(ErrorReply::wrong_arity(cmd_name));
    }
    // Parse the optional count. A non-integer is the not-an-integer error; a negative
    // count is the must-be-positive error (Redis classes these distinctly).
    let count: Option<i64> = if req.args.len() == 3 {
        match parse_i64_strict(&req.args[2]) {
            Some(n) if n < 0 => {
                return Value::error(ErrorReply::value_out_of_range_must_be_positive());
            }
            Some(n) => Some(n),
            None => return Value::error(ErrorReply::not_an_integer()),
        }
    } else {
        None
    };

    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => {
            // Absent key: nil for the single form, the NULL ARRAY for the count form
            // (Redis LPOP/RPOP with count on a missing key returns a nil array).
            let reply = if count.is_some() {
                Value::Array(None)
            } else {
                Value::Null
            };
            keep(reply)
        }
        RmwEntry::OccupiedMut(mut o) => {
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            match count {
                None => {
                    // Single-element pop -> a bulk (the list is non-empty here, since an
                    // empty list is never stored).
                    let popped = if front {
                        list.pop_front()
                    } else {
                        list.pop_back()
                    };
                    let reply = popped.map_or(Value::Null, bulk);
                    finish_pop(list, key, db, front, reply)
                }
                Some(0) => keep(Value::Array(Some(Vec::new()))),
                Some(n) => {
                    let n = n as usize;
                    let mut out: Vec<Value> = Vec::with_capacity(n.min(list.len()));
                    for _ in 0..n {
                        let popped = if front {
                            list.pop_front()
                        } else {
                            list.pop_back()
                        };
                        match popped {
                            Some(e) => out.push(bulk(e)),
                            None => break,
                        }
                    }
                    finish_pop(list, key, db, front, Value::Array(Some(out)))
                }
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// After the pop of at least one element from the list at `key`: record the event, and
/// choose the action. That is `Delete` if the list is now empty (the handler knows the
/// post-edit count is zero), else `Mutated` (the store measures the delta). Both honor the
/// empty-collection-deletes-key contract.
fn finish_pop(
    list: &dyn ListValue,
    key: &[u8],
    db: u32,
    left: bool,
    reply: Value,
) -> RmwStep<Value> {
    record_pop(key, db, left);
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

/// `LPOP key [count]` -> the popped element(s) or nil.
pub fn cmd_lpop<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    pop_generic(store, db, now, req, true, "lpop")
}

/// `RPOP key [count]` -> the popped element(s) or nil.
pub fn cmd_rpop<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    pop_generic(store, db, now, req, false, "rpop")
}

// ---------------------------------------------------------------------------
// Read commands: LLEN / LRANGE / LINDEX / LPOS. They use rmw_mut with Keep (no write):
// the typed list view is the only way to read list contents through the waist.
// ---------------------------------------------------------------------------

/// `LLEN key` -> the list length, 0 if absent; WRONGTYPE on a non-list.
pub fn cmd_llen<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 2 {
        return Value::error(ErrorReply::wrong_arity("llen"));
    }
    store.rmw_mut(db, &req.args[1], now, |entry| match entry {
        RmwEntry::Vacant => keep(Value::Integer(0)),
        RmwEntry::OccupiedMut(mut o) => match o.as_list_mut() {
            Some(list) => keep(Value::Integer(list.len() as i64)),
            None => wrong_type(),
        },
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LRANGE key start stop` -> the inclusive sub-range as a bulk array (empty array if
/// absent or the range is empty); WRONGTYPE on a non-list.
pub fn cmd_lrange<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 4 {
        return Value::error(ErrorReply::wrong_arity("lrange"));
    }
    let (Some(start), Some(stop)) = (
        parse_i64_strict(&req.args[2]),
        parse_i64_strict(&req.args[3]),
    ) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    store.rmw_mut(db, &req.args[1], now, move |entry| match entry {
        RmwEntry::Vacant => keep(Value::Array(Some(Vec::new()))),
        RmwEntry::OccupiedMut(mut o) => match o.as_list_mut() {
            Some(list) => {
                let items = list.range(start, stop).into_iter().map(bulk).collect();
                keep(Value::Array(Some(items)))
            }
            None => wrong_type(),
        },
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LINDEX key index` -> the element at `index` (negative from the tail), or nil if
/// out of range / absent; WRONGTYPE on a non-list.
pub fn cmd_lindex<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 3 {
        return Value::error(ErrorReply::wrong_arity("lindex"));
    }
    let Some(index) = parse_i64_strict(&req.args[2]) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    store.rmw_mut(db, &req.args[1], now, move |entry| match entry {
        RmwEntry::Vacant => keep(Value::Null),
        RmwEntry::OccupiedMut(mut o) => match o.as_list_mut() {
            Some(list) => keep(list.get(index).map_or(Value::Null, bulk)),
            None => wrong_type(),
        },
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]` -> the matched
/// index/indices (a single integer without COUNT, an array with COUNT), or nil /
/// empty array when no match; WRONGTYPE on a non-list.
pub fn cmd_lpos<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity("lpos"));
    }
    let element = req.args[2].clone();
    // Parse the option tail: RANK r (non-zero), COUNT c (>= 0), MAXLEN m (>= 0).
    let mut rank: i64 = 1;
    let mut count: Option<usize> = None;
    let mut maxlen: usize = 0;
    let mut i = 3;
    while i < req.args.len() {
        let opt = ascii_upper(&req.args[i]);
        match opt.as_slice() {
            b"RANK" => {
                if i + 1 >= req.args.len() {
                    return Value::error(ErrorReply::syntax_error());
                }
                match parse_i64_strict(&req.args[i + 1]) {
                    // A non-integer RANK is the generic not-an-integer error (Redis
                    // throws it in the integer parse, before the zero check).
                    None => return Value::error(ErrorReply::not_an_integer()),
                    // RANK 0 has its own specific reply (the rank can't be zero).
                    Some(0) => return Value::error(ErrorReply::lpos_rank_zero()),
                    Some(r) => rank = r,
                }
                i += 2;
            }
            b"COUNT" => {
                if i + 1 >= req.args.len() {
                    return Value::error(ErrorReply::syntax_error());
                }
                match parse_i64_strict(&req.args[i + 1]) {
                    // A non-integer COUNT is the generic not-an-integer error.
                    None => return Value::error(ErrorReply::not_an_integer()),
                    // A negative COUNT has its own specific reply.
                    Some(c) if c < 0 => return Value::error(ErrorReply::lpos_count_negative()),
                    Some(c) => count = Some(c as usize),
                }
                i += 2;
            }
            b"MAXLEN" => {
                if i + 1 >= req.args.len() {
                    return Value::error(ErrorReply::syntax_error());
                }
                match parse_i64_strict(&req.args[i + 1]) {
                    // A non-integer MAXLEN is the generic not-an-integer error.
                    None => return Value::error(ErrorReply::not_an_integer()),
                    // A negative MAXLEN has its own specific reply.
                    Some(m) if m < 0 => return Value::error(ErrorReply::lpos_maxlen_negative()),
                    Some(m) => maxlen = m as usize,
                }
                i += 2;
            }
            _ => return Value::error(ErrorReply::syntax_error()),
        }
    }

    store.rmw_mut(db, &req.args[1], now, move |entry| {
        let with_count = count.is_some();
        match entry {
            RmwEntry::Vacant => {
                // Absent key: nil without COUNT, empty array with COUNT.
                let reply = if with_count {
                    Value::Array(Some(Vec::new()))
                } else {
                    Value::Null
                };
                keep(reply)
            }
            RmwEntry::OccupiedMut(mut o) => {
                let Some(view) = o.as_list_mut() else {
                    return wrong_type();
                };
                let positions = view.pos(&element, rank, count, maxlen);
                let reply = if with_count {
                    Value::Array(Some(
                        positions
                            .into_iter()
                            .map(|p| Value::Integer(p as i64))
                            .collect(),
                    ))
                } else {
                    positions
                        .first()
                        .map_or(Value::Null, |&p| Value::Integer(p as i64))
                };
                keep(reply)
            }
            RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
        }
    })
}

// ---------------------------------------------------------------------------
// In-place edit commands: LSET / LINSERT / LREM / LTRIM.
// ---------------------------------------------------------------------------

/// `LSET key index element` -> +OK; `-ERR no such key` if absent; `-ERR index out of
/// range` if the index is out of bounds; WRONGTYPE on a non-list.
pub fn cmd_lset<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 4 {
        return Value::error(ErrorReply::wrong_arity("lset"));
    }
    let Some(index) = parse_i64_strict(&req.args[2]) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    let element = req.args[3].clone();
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        // LSET on a missing key is `-ERR no such key` (NOT a create).
        RmwEntry::Vacant => keep(Value::error(ErrorReply::no_such_key())),
        RmwEntry::OccupiedMut(mut o) => {
            let th = o.thresholds();
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            if list.set(index, &element, &th) {
                record(EventClass::List, "lset", key, db);
                RmwStep {
                    action: RmwAction::Mutated,
                    expire: ExpireWrite::Unchanged,
                    reply: Value::ok(),
                }
            } else {
                keep(Value::error(ErrorReply::index_out_of_range()))
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LINSERT key BEFORE|AFTER pivot element` -> the new length, `-1` if `pivot` is not
/// found, `0` if the key is absent; WRONGTYPE on a non-list.
pub fn cmd_linsert<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 5 {
        return Value::error(ErrorReply::wrong_arity("linsert"));
    }
    let where_ = ascii_upper(&req.args[2]);
    let before = match where_.as_slice() {
        b"BEFORE" => true,
        b"AFTER" => false,
        _ => return Value::error(ErrorReply::syntax_error()),
    };
    let pivot = req.args[3].clone();
    let element = req.args[4].clone();
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        // LINSERT on a missing key returns 0 (no create).
        RmwEntry::Vacant => keep(Value::Integer(0)),
        RmwEntry::OccupiedMut(mut o) => {
            let th = o.thresholds();
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            let result = if before {
                list.insert_before(&pivot, &element, &th)
            } else {
                list.insert_after(&pivot, &element, &th)
            };
            match result {
                Some(len) => {
                    record(EventClass::List, "linsert", key, db);
                    RmwStep {
                        action: RmwAction::Mutated,
                        expire: ExpireWrite::Unchanged,
                        reply: Value::Integer(len as i64),
                    }
                }
                // Pivot not found: -1, no edit (Keep, no accounting change).
                None => keep(Value::Integer(-1)),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LREM key count element` -> the number removed. `count > 0` head->tail, `count < 0`
/// tail->head, `count == 0` all matches. Removing the last element deletes the key.
/// WRONGTYPE on a non-list; 0 on a missing key.
pub fn cmd_lrem<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 4 {
        return Value::error(ErrorReply::wrong_arity("lrem"));
    }
    let Some(count) = parse_i64_strict(&req.args[2]) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    let element = req.args[3].clone();
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => keep(Value::Integer(0)),
        RmwEntry::OccupiedMut(mut o) => {
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            let removed = list.remove_matching(count, &element);
            if removed == 0 {
                return keep(Value::Integer(0));
            }
            record(EventClass::List, "lrem", key, db);
            // If the removals emptied the list, delete the key explicitly; else Mutated
            // (the store measures the delta).
            let action = if list.is_empty() {
                RmwAction::Delete
            } else {
                RmwAction::Mutated
            };
            RmwStep {
                action,
                expire: ExpireWrite::Unchanged,
                reply: Value::Integer(removed as i64),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `LTRIM key start stop` -> +OK. Trims to the inclusive range; an out-of-range range
/// trims to empty, which DELETES the key. WRONGTYPE on a non-list; +OK on a missing key.
pub fn cmd_ltrim<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 4 {
        return Value::error(ErrorReply::wrong_arity("ltrim"));
    }
    let (Some(start), Some(stop)) = (
        parse_i64_strict(&req.args[2]),
        parse_i64_strict(&req.args[3]),
    ) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        // LTRIM on a missing key is +OK (no-op).
        RmwEntry::Vacant => keep(Value::ok()),
        RmwEntry::OccupiedMut(mut o) => {
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            list.trim(start, stop);
            // Also when nothing had to go, as in Redis.
            record(EventClass::List, "ltrim", key, db);
            let action = if list.is_empty() {
                RmwAction::Delete
            } else {
                RmwAction::Mutated
            };
            RmwStep {
                action,
                expire: ExpireWrite::Unchanged,
                reply: Value::ok(),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

// ---------------------------------------------------------------------------
// LMOVE / RPOPLPUSH: pop from src end, push to dst end. src == dst rotates.
// ---------------------------------------------------------------------------

/// Shared body for LMOVE/RPOPLPUSH. Pops one element from `src` at the `from_left`
/// end and pushes it to `dst` at the `to_left` end. Returns the moved element (bulk),
/// or nil if `src` is absent/empty. When `src == dst` this is a rotation (a single
/// list edited in one rmw). WRONGTYPE if either key holds a non-list.
///
/// This is for two keys on one shard; otherwise the coordinator takes the two halves apart.
///
/// The source matters first, as in Redis (`lmoveGenericCommand`): if it is missing the reply is nil,
/// whatever the destination holds. And an element is only taken out if it can be put in: a source with a
/// single element would otherwise be gone in between, and with it its time to live.
fn move_generic<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
) -> Value {
    // The src == dst rotation: one list, one rmw (pop one end, push the other).
    if src == dst {
        return rotate_in_place(store, db, now, src, from_left, to_left);
    }

    let fits = matches!(store.type_of(db, dst, now), Some(DataType::List) | None);
    let moved = store.rmw_mut(db, src, now, move |entry| match entry {
        RmwEntry::Vacant => keep(Value::Null),
        RmwEntry::OccupiedMut(mut o) => {
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            if !fits {
                return wrong_type();
            }
            let popped = if from_left {
                list.pop_front()
            } else {
                list.pop_back()
            };
            // Redis pushes before it says that it has popped, so its events come in this order.
            record_push(dst, db, to_left);
            finish_pop(list, src, db, from_left, popped.map_or(Value::Null, bulk))
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    });
    if let Value::BulkString(Some(elem)) = &moved {
        push_one_to_end(store, db, now, dst, elem, to_left);
    }
    moved
}

/// The `src == dst` rotation for LMOVE/RPOPLPUSH: one list, one rmw (pop one end, push
/// the other). Replies the moved element as a bulk, or nil if the key is absent.
fn rotate_in_place<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    from_left: bool,
    to_left: bool,
) -> Value {
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => keep(Value::Null),
        RmwEntry::OccupiedMut(mut o) => {
            let th = o.thresholds();
            let Some(list) = o.as_list_mut() else {
                return wrong_type();
            };
            let moved = if from_left {
                list.pop_front()
            } else {
                list.pop_back()
            };
            let Some(elem) = moved else {
                // An empty list is never stored, so this is unreachable in practice;
                // be defensive and reply nil with no edit.
                return keep(Value::Null);
            };
            if to_left {
                list.push_front(&elem, &th);
            } else {
                list.push_back(&elem, &th);
            }
            record_push(key, db, to_left);
            record_pop(key, db, from_left);
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: bulk(elem),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// Push one `elem` to `key` at the `to_left` end, creating the list if the key is
/// absent: the second half of a move, whose events the first half has recorded. The caller
/// has already validated that `key` is a list or absent, so the OccupiedMut non-list arm is
/// defensive.
fn push_one_to_end<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    elem: &[u8],
    to_left: bool,
) {
    let push_elem = elem.to_vec();
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => RmwStep {
            action: RmwAction::Insert(new_list(vec![push_elem])),
            expire: ExpireWrite::Clear,
            reply: (),
        },
        RmwEntry::OccupiedMut(mut o) => {
            let th = o.thresholds();
            if let Some(list) = o.as_list_mut() {
                if to_left {
                    list.push_front(&push_elem, &th);
                } else {
                    list.push_back(&push_elem, &th);
                }
            }
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    });
}

/// `LMOVE source destination LEFT|RIGHT LEFT|RIGHT` -> the moved element, or nil.
pub fn cmd_lmove<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    move_between_ends(store, db, now, req)
}

/// `RPOPLPUSH source destination` -> the moved element, or nil. Equivalent to
/// `LMOVE source destination RIGHT LEFT`.
pub fn cmd_rpoplpush<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    move_between_ends(store, db, now, req)
}

fn move_between_ends<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    match parse_move(req) {
        Ok((from_left, to_left)) => move_generic(
            store,
            db,
            now,
            &req.args[1],
            &req.args[2],
            from_left,
            to_left,
        ),
        Err(error) => Value::error(error),
    }
}

/// Parse a `LMOVE source destination LEFT|RIGHT LEFT|RIGHT` or a `RPOPLPUSH source destination`: whether
/// the element is taken from the left end of the source, and whether it is put at the left end of the
/// destination.
pub fn parse_move(req: &Request) -> Result<(bool, bool), ErrorReply> {
    let is_left = |end: &[u8]| match ascii_upper(end).as_slice() {
        b"LEFT" => Ok(true),
        b"RIGHT" => Ok(false),
        _ => Err(ErrorReply::syntax_error()),
    };
    if ascii_upper(req.command()) == b"RPOPLPUSH" {
        match req.args.len() {
            3 => Ok((false, true)),
            _ => Err(ErrorReply::wrong_arity("rpoplpush")),
        }
    } else if let [_, _, _, from, to] = req.args.as_slice() {
        Ok((is_left(from)?, is_left(to)?))
    } else {
        Err(ErrorReply::wrong_arity("lmove"))
    }
}

// ---------------------------------------------------------------------------
// LMPOP: pop from the first non-empty list among several keys (the non-blocking
// multi-key pop, Redis 7). `LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT count]`.
// ---------------------------------------------------------------------------

/// `LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT count]` -> a two-element reply
/// `[key, [elements...]]` for the FIRST key (in argument order) that holds a non-empty
/// list, popping up to `count` (default 1) elements from the chosen end; or nil if EVERY
/// listed key is missing/empty (Redis `lmpopCommand` / `lmpopGenericCommand`).
///
/// Parsing (Redis order): `numkeys` must be a positive integer matching the number of key
/// args; then exactly `LEFT` or `RIGHT`; then an optional `COUNT count` (count must be a
/// positive integer). A wrong `numkeys`, a missing/invalid direction, or a bad COUNT is a
/// syntax / out-of-range error. WRONGTYPE if the FIRST non-empty matching key holds a
/// non-list (Redis stops at the first key that exists and errors if it is the wrong type).
///
/// This is for keys that are all on one shard. When they are not, the coordinator finds the first key
/// that exists, and then runs the command for that one alone.
pub fn cmd_lmpop<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    let parsed = match parse_mpop_args(req, "lmpop", &[b"LEFT", b"RIGHT"]) {
        Ok(p) => p,
        Err(e) => return Value::error(e),
    };
    let left = parsed.direction == b"LEFT";
    // Scan the keys in order; pop from the FIRST one that holds a non-empty list.
    for key in &parsed.keys {
        let key = Bytes::copy_from_slice(key);
        let outcome = store.rmw_mut(db, &key, now, |entry| match entry {
            // A missing key contributes nothing; keep scanning (reply None signals "skip").
            RmwEntry::Vacant => keep(Value::Null),
            RmwEntry::OccupiedMut(mut o) => {
                let Some(list) = o.as_list_mut() else {
                    // WRONGTYPE: the first EXISTING key is the wrong type -> error, no pop.
                    return wrong_type();
                };
                let mut out: Vec<Value> = Vec::with_capacity(parsed.count.min(list.len()));
                for _ in 0..parsed.count {
                    let popped = if left {
                        list.pop_front()
                    } else {
                        list.pop_back()
                    };
                    match popped {
                        Some(e) => out.push(bulk(e)),
                        None => break,
                    }
                }
                // A two-element [key, [elements]] reply.
                let reply = Value::Array(Some(vec![bulk(key.to_vec()), Value::Array(Some(out))]));
                finish_pop(list, &key, db, left, reply)
            }
            RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
        });
        match outcome {
            // Skip a missing key (Null sentinel) and keep scanning the rest.
            Value::Null => {}
            // A real reply (the pop result) OR a WRONGTYPE error: return it (first match wins).
            other => return other,
        }
    }
    // No key held a non-empty list: the NULL ARRAY reply (Redis LMPOP calls addReplyNullArray
    // -> RESP2 `*-1`, RESP3 `_`). DISTINCT from a missing-key skip's `Value::Null` sentinel.
    Value::Array(None)
}

/// The parsed form of an `LMPOP`/`ZMPOP`-style multi-key pop request (shared shape).
pub struct MpopArgs {
    /// The key names (already validated to equal `numkeys`).
    pub keys: Vec<Vec<u8>>,
    /// The chosen direction/order token (UPPERCASE), one of `allowed`.
    pub direction: Vec<u8>,
    /// The COUNT (default 1), already validated positive.
    pub count: usize,
}

/// Parse the COMMON `<numkeys> key [key ...] <DIR> [COUNT count]` grammar LMPOP and ZMPOP
/// share (Redis `lmpopGenericCommand` / `zmpopGenericCommand`). `cmd_name` is the
/// arity-error spelling; `allowed` is the set of accepted direction tokens (`LEFT`/`RIGHT`
/// for LMPOP, `MIN`/`MAX` for ZMPOP). The returned `direction` is whichever of `allowed`
/// matched. Errors mirror Redis: wrong arity, a `numkeys` that is not a positive integer or
/// does not match the key count, a missing/invalid direction, a malformed COUNT, or trailing
/// junk are the matching syntax / out-of-range errors.
pub fn parse_mpop_args(
    req: &Request,
    cmd_name: &str,
    allowed: &[&[u8]],
) -> Result<MpopArgs, ErrorReply> {
    // Minimum: token + numkeys + 1 key + direction = 4 args.
    if req.args.len() < 4 {
        return Err(ErrorReply::wrong_arity(cmd_name));
    }
    let numkeys = match parse_i64_strict(&req.args[1]) {
        Some(n) if n > 0 => n as usize,
        // Too small, or no number at all: Redis has the same words for both.
        _ => return Err(ErrorReply::numkeys_should_be_positive()),
    };
    // The keys span args[2..2+numkeys]; the direction follows, then an optional COUNT count.
    let dir_idx = 2usize.saturating_add(numkeys);
    // There must be room for all keys + the direction token.
    if dir_idx >= req.args.len() {
        return Err(ErrorReply::syntax_error());
    }
    let keys: Vec<Vec<u8>> = req.args[2..dir_idx].iter().map(|b| b.to_vec()).collect();
    // The direction token must be exactly one of `allowed` (case-insensitive).
    let dir_up = ascii_upper(&req.args[dir_idx]);
    let Some(direction) = allowed.iter().find(|d| **d == dir_up.as_slice()) else {
        return Err(ErrorReply::syntax_error());
    };
    // The optional COUNT count tail (args after the direction).
    let mut count = 1usize;
    let tail = &req.args[dir_idx + 1..];
    match tail {
        [] => {}
        [kw, cnt] if ascii_upper(kw) == b"COUNT" => {
            count = match parse_i64_strict(cnt) {
                Some(n) if n > 0 => n as usize,
                _ => return Err(ErrorReply::err("count should be greater than 0")),
            };
        }
        // Anything else after the direction (a lone COUNT, a bad keyword, extra tokens) is
        // a syntax error.
        _ => return Err(ErrorReply::syntax_error()),
    }
    Ok(MpopArgs {
        keys,
        direction: (*direction).to_vec(),
        count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_storage::CountingAccounting;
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

    /// LRANGE k 0 -1 as a Vec of owned element bytes (for asserting list contents).
    fn contents(store: &mut TestStore, key: &[u8]) -> Vec<Vec<u8>> {
        let reply = cmd_lrange(store, 0, NOW, &req(&[b"LRANGE", key, b"0", b"-1"]));
        match reply {
            Value::Array(Some(items)) => items
                .into_iter()
                .map(|v| match v {
                    Value::BulkString(Some(b)) => b.to_vec(),
                    other => panic!("non-bulk element: {other:?}"),
                })
                .collect(),
            other => panic!("LRANGE not an array: {other:?}"),
        }
    }

    fn err_line(v: &Value) -> String {
        match v {
            Value::Error(e) => e.line(),
            other => panic!("expected an error, got {other:?}"),
        }
    }

    // ---- Fix 1: LMOVE/RPOPLPUSH SOURCE-FIRST ordering. ----

    #[test]
    fn lmove_missing_src_wrongtype_dst_returns_nil_not_wrongtype() {
        // Redis lmoveGenericCommand looks up the SOURCE first; a missing source replies
        // nil and returns WITHOUT inspecting the destination. So even a wrong-type dst
        // does NOT turn this into WRONGTYPE.
        let mut store = test_store();
        // dst holds a STRING (wrong type for a list push), src is absent.
        store.upsert(
            0,
            b"dst",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        let reply = cmd_lmove(
            &mut store,
            0,
            NOW,
            &req(&[b"LMOVE", b"missing", b"dst", b"LEFT", b"RIGHT"]),
        );
        assert_eq!(
            reply,
            Value::Null,
            "missing src -> nil (dst never inspected)"
        );
    }

    #[test]
    fn rpoplpush_missing_src_wrongtype_dst_returns_nil() {
        let mut store = test_store();
        store.upsert(
            0,
            b"dst",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        let reply = cmd_rpoplpush(
            &mut store,
            0,
            NOW,
            &req(&[b"RPOPLPUSH", b"missing", b"dst"]),
        );
        assert_eq!(
            reply,
            Value::Null,
            "missing src -> nil (dst never inspected)"
        );
    }

    #[test]
    fn lmove_present_src_wrongtype_dst_is_wrongtype_and_does_not_lose_element() {
        // Source present + non-empty, destination wrong type: WRONGTYPE, and src keeps
        // its element (the move is a no-op on a dst-WRONGTYPE).
        let mut store = test_store();
        // src = [a, b, c]
        cmd_rpush(
            &mut store,
            0,
            NOW,
            &req(&[b"RPUSH", b"src", b"a", b"b", b"c"]),
        );
        // dst is a STRING.
        store.upsert(
            0,
            b"dst",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        let reply = cmd_lmove(
            &mut store,
            0,
            NOW,
            &req(&[b"LMOVE", b"src", b"dst", b"LEFT", b"RIGHT"]),
        );
        assert_eq!(
            err_line(&reply),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        // src is UNCHANGED: the element popped from the LEFT was restored to the LEFT.
        assert_eq!(
            contents(&mut store, b"src"),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            "the popped element is restored to src on a dst-WRONGTYPE"
        );
    }

    #[test]
    fn lmove_present_src_wrongtype_dst_keeps_the_only_element() {
        // Taking this one out would have deleted src.
        let mut store = test_store();
        cmd_rpush(&mut store, 0, NOW, &req(&[b"RPUSH", b"src", b"only"]));
        store.upsert(
            0,
            b"dst",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        let reply = cmd_lmove(
            &mut store,
            0,
            NOW,
            &req(&[b"LMOVE", b"src", b"dst", b"LEFT", b"RIGHT"]),
        );
        assert_eq!(
            err_line(&reply),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        assert_eq!(contents(&mut store, b"src"), vec![b"only".to_vec()]);
    }

    #[test]
    fn lmove_wrongtype_src_is_wrongtype() {
        // A wrong-type SOURCE is WRONGTYPE (the pop's type check catches it).
        let mut store = test_store();
        store.upsert(
            0,
            b"src",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        let reply = cmd_lmove(
            &mut store,
            0,
            NOW,
            &req(&[b"LMOVE", b"src", b"dst", b"LEFT", b"RIGHT"]),
        );
        assert_eq!(
            err_line(&reply),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
    }

    #[test]
    fn lmove_happy_path_moves_one_element() {
        let mut store = test_store();
        cmd_rpush(
            &mut store,
            0,
            NOW,
            &req(&[b"RPUSH", b"src", b"a", b"b", b"c"]),
        );
        // LMOVE src dst LEFT RIGHT: pop 'a' off the left of src, push to right of dst.
        let reply = cmd_lmove(
            &mut store,
            0,
            NOW,
            &req(&[b"LMOVE", b"src", b"dst", b"LEFT", b"RIGHT"]),
        );
        assert_eq!(reply, Value::BulkString(Some(Bytes::from_static(b"a"))));
        assert_eq!(
            contents(&mut store, b"src"),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(contents(&mut store, b"dst"), vec![b"a".to_vec()]);
    }

    // ---- Fix 3: LPOS specific option error strings. ----

    #[test]
    fn lpos_rank_zero_is_specific_error() {
        let mut store = test_store();
        cmd_rpush(&mut store, 0, NOW, &req(&[b"RPUSH", b"k", b"a"]));
        let reply = cmd_lpos(
            &mut store,
            0,
            NOW,
            &req(&[b"LPOS", b"k", b"a", b"RANK", b"0"]),
        );
        assert_eq!(
            err_line(&reply),
            "-ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list"
        );
    }

    #[test]
    fn lpos_negative_count_is_specific_error() {
        let mut store = test_store();
        cmd_rpush(&mut store, 0, NOW, &req(&[b"RPUSH", b"k", b"a"]));
        let reply = cmd_lpos(
            &mut store,
            0,
            NOW,
            &req(&[b"LPOS", b"k", b"a", b"COUNT", b"-1"]),
        );
        assert_eq!(err_line(&reply), "-ERR COUNT can't be negative");
    }

    #[test]
    fn lpos_negative_maxlen_is_specific_error() {
        let mut store = test_store();
        cmd_rpush(&mut store, 0, NOW, &req(&[b"RPUSH", b"k", b"a"]));
        let reply = cmd_lpos(
            &mut store,
            0,
            NOW,
            &req(&[b"LPOS", b"k", b"a", b"MAXLEN", b"-1"]),
        );
        assert_eq!(err_line(&reply), "-ERR MAXLEN can't be negative");
    }

    #[test]
    fn lpos_non_integer_option_is_not_an_integer() {
        // A NON-integer COUNT/RANK/MAXLEN is still the generic not-an-integer error,
        // DISTINCT from the negative/zero specific replies.
        let mut store = test_store();
        cmd_rpush(&mut store, 0, NOW, &req(&[b"RPUSH", b"k", b"a"]));
        let reply = cmd_lpos(
            &mut store,
            0,
            NOW,
            &req(&[b"LPOS", b"k", b"a", b"COUNT", b"xx"]),
        );
        assert_eq!(
            err_line(&reply),
            "-ERR value is not an integer or out of range"
        );
    }

    // ---- Fix 5: list integer args use the strict (string2ll) parser. ----

    #[test]
    fn lindex_rejects_leading_zero_index() {
        // Redis parses list index args via string2ll, which rejects leading zeros: a
        // `007` index is the not-an-integer error, not a parse-to-7.
        let mut store = test_store();
        cmd_rpush(
            &mut store,
            0,
            NOW,
            &req(&[b"RPUSH", b"k", b"a", b"b", b"c"]),
        );
        let reply = cmd_lindex(&mut store, 0, NOW, &req(&[b"LINDEX", b"k", b"007"]));
        assert_eq!(
            err_line(&reply),
            "-ERR value is not an integer or out of range"
        );
        // A canonical index still works.
        let ok = cmd_lindex(&mut store, 0, NOW, &req(&[b"LINDEX", b"k", b"1"]));
        assert_eq!(ok, Value::BulkString(Some(Bytes::from_static(b"b"))));
    }

    #[test]
    fn lpop_rejects_leading_plus_count() {
        // string2ll rejects a leading '+': `+2` is not-an-integer, not parse-to-2.
        let mut store = test_store();
        cmd_rpush(&mut store, 0, NOW, &req(&[b"RPUSH", b"k", b"a", b"b"]));
        let reply = cmd_lpop(&mut store, 0, NOW, &req(&[b"LPOP", b"k", b"+2"]));
        assert_eq!(
            err_line(&reply),
            "-ERR value is not an integer or out of range"
        );
    }

    // ---- Competitor-regression lock-in: LSET 64-bit index safety. ----

    #[test]
    fn lset_i64_extreme_index_is_out_of_range_and_does_not_corrupt() {
        // Class of bug: a competitor TRUNCATED a 64-bit LSET index to 32 bits BEFORE the
        // bounds check, so a huge index wrapped into range and silently overwrote the WRONG
        // element (data corruption). Our defense: the index is parsed as a full i64
        // (`parse_i64_strict`) and `ListVal::resolve_index` bounds-checks in i64 with NO
        // narrowing and no overflow (a positive index is never added to the length; a negative
        // index only moves TOWARD zero), so a 64-bit-extreme index is rejected with
        // `-ERR index out of range` and NOTHING is written.
        let mut store = test_store();
        cmd_rpush(
            &mut store,
            0,
            NOW,
            &req(&[b"RPUSH", b"k", b"a", b"b", b"c"]),
        );
        // i64::MAX and i64::MIN both PARSE as valid i64 (so this is not a not-an-integer error)
        // yet are far out of range; each is rejected and leaves the list untouched.
        for idx in [
            b"9223372036854775807".as_slice(),  // i64::MAX
            b"-9223372036854775808".as_slice(), // i64::MIN
        ] {
            let reply = cmd_lset(&mut store, 0, NOW, &req(&[b"LSET", b"k", idx, b"z"]));
            assert_eq!(
                err_line(&reply),
                "-ERR index out of range",
                "a 64-bit-extreme LSET index is out of range, not a wrapped overwrite"
            );
        }
        // The list is byte-for-byte unchanged: no element was silently corrupted.
        assert_eq!(
            contents(&mut store, b"k"),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            "no element was overwritten by an out-of-range 64-bit index"
        );
        // A normal negative index still resolves (-1 = last), proving the bounds math works.
        let ok = cmd_lset(&mut store, 0, NOW, &req(&[b"LSET", b"k", b"-1", b"Z"]));
        assert_eq!(ok, Value::ok());
        assert_eq!(
            contents(&mut store, b"k"),
            vec![b"a".to_vec(), b"b".to_vec(), b"Z".to_vec()]
        );
    }
}

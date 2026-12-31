// SPDX-License-Identifier: MIT OR Apache-2.0
//! Set-type command handlers over the storage waist (COMMANDS.md set semantics,
//! COLLECTIONS.md / OBJECT_ENCODING_MAPPING.md #40, the in-place-mutation RMW
//! extension, PR-7).
//!
//! Every MUTATING set command routes through [`Store::rmw_mut`] (the collection
//! in-place-mutation arm): the closure edits the stored set through the typed
//! [`SetValue`] view on [`RmwEntry::OccupiedMut`] and returns [`RmwAction::Mutated`]
//! (the store measures the byte delta, recomputes the encoding, and deletes the key if
//! the edit emptied the set), or [`RmwAction::Insert`] to create the set on a missing
//! key (SADD/SMOVE-into-dst/*STORE on a vacant key), or [`RmwAction::Delete`] when the
//! handler knows the post-edit count is zero (e.g. SREM/SPOP that drains the last
//! member). READ-ONLY set commands (SMEMBERS/SISMEMBER/SMISMEMBER/SCARD/SRANDMEMBER/
//! SSCAN, and the source reads of SINTER/SUNION/SDIFF) only borrow the set
//! ([`Store::read`]).
//!
//! WRONGTYPE is checked before any mutation: a set command on a non-set key returns
//! `-WRONGTYPE` with no write (the typed [`OccupiedEntryMut::as_set_mut`] returns `None`
//! for a non-set, and the handler maps that to WRONGTYPE + [`RmwAction::Keep`]). A MISSING key is
//! treated as an EMPTY set for the read/algebra commands (SISMEMBER/SCARD/SMEMBERS/
//! SINTER/SUNION/SDIFF), matching Redis.
//!
//! A set is NEVER stored empty: when the last member is removed (SREM/SPOP to empty) the
//! key is deleted (the store's empty-collection-deletes-key backstop, plus the explicit
//! `Delete` action where the handler can tell). So an empty set is never observable,
//! matching Redis.
//!
//! ## SPOP / SRANDMEMBER determinism (ADR-0003)
//!
//! SPOP/SRANDMEMBER randomness enters through the Env RNG seam: the CALLER (dispatch)
//! draws a seed `u64` and passes it in (mirroring RANDOMKEY/HRANDFIELD); the store reads
//! no RNG. The handler picks members by their numbers ([`SetValue::member_at`]), with random
//! numbers that all come from that one seed, so a seeded replay is byte-identical.
//!
//! ## Commands with several keys
//!
//! The handlers here are for keys that are all on one shard. When they are not, the coordinator
//! (COORDINATOR.md) has each shard read or write its own keys with the parts the handlers are made of:
//! [`Members`], [`store_parts`].
//!
//! [`SetValue`]: ironcache_storage::SetValue
//! [`OccupiedEntryMut::as_set_mut`]: ironcache_storage::OccupiedEntryMut::as_set_mut

use crate::cmd_keyspace::remove_key;
use crate::cmd_util::{
    ascii_upper, count_distinct, count_lookups, look_at, parse_i64, parse_pop_count,
    parse_signed_count, pick_distinct, pick_random, random_numbers,
};
use crate::names::Names;
use crate::parts::{Members, Most, Part};
use crate::replies::{Allowance, length_as_bulk};
use crate::scan_options::{ScanOptions, Scanned, scan_reply};
use bytes::Bytes;
use ironcache_config::notify::{EventClass, record};
use ironcache_protocol::{ErrorReply, Request, Value};
use ironcache_storage::{
    EncodingThresholds, ExpireWrite, NewValueOwned, RmwAction, RmwEntry, RmwStep, ScanCursor,
    SetValue, Store, UnixMillis, ValueRef,
};
use std::cmp::Reverse;
use std::ops::ControlFlow;

/// A no-write rmw step that returns `reply` (value untouched, TTL untouched). The shared
/// abort/short-circuit path for the set handlers (WRONGTYPE, read replies).
fn keep(reply: Value) -> RmwStep<Value> {
    RmwStep {
        action: RmwAction::Keep,
        expire: ExpireWrite::Unchanged,
        reply,
    }
}

/// The WRONGTYPE no-write step (a set command against a non-set key).
fn wrong_type() -> RmwStep<Value> {
    keep(Value::error(ErrorReply::wrong_type()))
}

/// A bulk reply from owned bytes.
fn bulk(bytes: Vec<u8>) -> Value {
    Value::BulkString(Some(Bytes::from(bytes)))
}

/// Build a CREATE-path set value from `members` (SADD/*STORE on a missing key). The store
/// builds the concrete set via [`NewValueOwned::Set`] (dedup + the encoding ladder).
fn new_set(members: Vec<Vec<u8>>) -> NewValueOwned {
    NewValueOwned::set(members)
}

// ---------------------------------------------------------------------------
// SADD / SREM: variadic member add / remove. SADD creates on a missing key; SREM
// emptying the set deletes the key.
// ---------------------------------------------------------------------------

/// `SADD key member [member ...]` -> the number of NEW members added (already-present
/// members do NOT count; without a new one nothing has changed). Creates the set on a
/// missing key. WRONGTYPE on a non-set.
pub fn cmd_sadd<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity("sadd"));
    }
    let members: Vec<Vec<u8>> = req.args[2..].iter().map(|b| b.to_vec()).collect();
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => {
            // Create the set from the members. Count DISTINCT new members (a repeated
            // member in one SADD counts once, like Redis).
            let added = count_distinct(members.iter().map(Vec::as_slice));
            record(EventClass::Set, "sadd", key, db);
            RmwStep {
                action: RmwAction::Insert(new_set(members)),
                // A freshly created set has no TTL (Redis: a created key has no TTL).
                expire: ExpireWrite::Clear,
                reply: Value::Integer(added),
            }
        }
        RmwEntry::OccupiedMut(mut o) => {
            let th = o.thresholds();
            let Some(set) = o.as_set_mut() else {
                return wrong_type();
            };
            let mut added: i64 = 0;
            for m in &members {
                if set.add(m, &th) {
                    added += 1;
                }
            }
            if added == 0 {
                return keep(Value::Integer(0));
            }
            record(EventClass::Set, "sadd", key, db);
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: Value::Integer(added),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `SREM key member [member ...]` -> the number of members actually removed. Removing the
/// last member deletes the key (empty-collection-deletes-key). 0 on a missing key;
/// WRONGTYPE on a non-set.
pub fn cmd_srem<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity("srem"));
    }
    let members: Vec<Bytes> = req.args[2..].to_vec();
    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => keep(Value::Integer(0)),
        RmwEntry::OccupiedMut(mut o) => {
            let Some(set) = o.as_set_mut() else {
                return wrong_type();
            };
            let mut removed: i64 = 0;
            for m in &members {
                if set.remove(m) {
                    removed += 1;
                }
            }
            if removed == 0 {
                return keep(Value::Integer(0));
            }
            record(EventClass::Set, "srem", key, db);
            let action = if set.is_empty() {
                RmwAction::Delete
            } else {
                RmwAction::Mutated
            };
            RmwStep {
                action,
                expire: ExpireWrite::Unchanged,
                reply: Value::Integer(removed),
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

// ---------------------------------------------------------------------------
// Read commands: SMEMBERS / SISMEMBER / SMISMEMBER / SCARD. They only borrow the set. A missing
// key reads as empty.
// ---------------------------------------------------------------------------

/// `SMEMBERS key` -> the SET of members (empty if absent); WRONGTYPE on a non-set. Replies
/// with a RESP3 set (`~`, degrading to a `*` array under RESP2) via [`Value::Set`], matching
/// Redis's set reply for SMEMBERS. The order is that of [`SetValue::each`] (unspecified to clients,
/// stable here).
pub fn cmd_smembers<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 2 {
        return Value::error(ErrorReply::wrong_arity("smembers"));
    }
    match look_at(store, db, now, &req.args[1], ValueRef::as_set) {
        Ok(Some(set)) => whole_set::<S>(set),
        Ok(None) => Value::Set(Vec::new()),
        Err(error) => Value::error(error),
    }
}

/// `SISMEMBER key member` -> 1 if the member is present, 0 otherwise (0 on a missing key);
/// WRONGTYPE on a non-set.
pub fn cmd_sismember<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 3 {
        return Value::error(ErrorReply::wrong_arity("sismember"));
    }
    look_at(store, db, now, &req.args[1], ValueRef::as_set).map_or_else(Value::error, |set| {
        let is_member = set.is_some_and(|set| set.contains(&req.args[2]));
        Value::Integer(i64::from(is_member))
    })
}

/// `SMISMEMBER key member [member ...]` -> an array of 1/0 per requested member (all 0 on
/// a missing key); WRONGTYPE on a non-set.
pub fn cmd_smismember<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity("smismember"));
    }
    look_at(store, db, now, &req.args[1], ValueRef::as_set).map_or_else(Value::error, |set| {
        let is_member = |member: &Bytes| {
            let is_member = set.is_some_and(|set| set.contains(member));
            Value::Integer(i64::from(is_member))
        };
        Value::Array(Some(req.args[2..].iter().map(is_member).collect()))
    })
}

/// `SCARD key` -> the member count, 0 if absent; WRONGTYPE on a non-set.
pub fn cmd_scard<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 2 {
        return Value::error(ErrorReply::wrong_arity("scard"));
    }
    look_at(store, db, now, &req.args[1], ValueRef::as_set).map_or_else(Value::error, |set| {
        Value::Integer(set.map_or(0, |set| set.len() as i64))
    })
}

// ---------------------------------------------------------------------------
// SPOP / SRANDMEMBER: random member selection. Caller draws the seed (Env RNG seam).
// SPOP removes; SRANDMEMBER does not.
// ---------------------------------------------------------------------------

/// `SPOP key [count]` -> one random member (no count) removed and returned (nil if the
/// key is absent), or up to `count` DISTINCT random members removed and returned as an
/// array. Emptying the set deletes the key. WRONGTYPE on a non-set. `seed` is drawn from
/// the Env RNG by dispatch (ADR-0003); the handler derives indices deterministically.
pub fn cmd_spop<S: Store>(
    store: &mut S,
    db: u32,
    seed: u64,
    now: UnixMillis,
    req: &Request,
) -> Value {
    if req.args.len() < 2 {
        return Value::error(ErrorReply::wrong_arity("spop"));
    }
    if req.args.len() > 3 {
        return Value::error(ErrorReply::syntax_error());
    }
    // Unlike SRANDMEMBER, SPOP does not accept a negative count.
    let count = match req.args.get(2).map(|count| parse_pop_count(count)) {
        None => None,
        Some(Ok(count)) => Some(count),
        Some(Err(error)) => return Value::error(error),
    };

    let key = &req.args[1];
    store.rmw_mut(db, key, now, move |entry| match entry {
        RmwEntry::Vacant => {
            // Missing key: nil (no count) or an empty set (with count).
            keep(match count {
                None => Value::Null,
                Some(_) => Value::Set(Vec::new()),
            })
        }
        RmwEntry::OccupiedMut(mut o) => {
            let Some(set) = o.as_set_mut() else {
                return wrong_type();
            };
            if count == Some(0) {
                return keep(Value::Set(Vec::new()));
            }
            record(EventClass::Set, "spop", key, db);
            let places = pick_distinct(count.unwrap_or(1), set.len(), random_numbers(seed));
            let mut members = members_at(set, &places);
            let reply = match count {
                None => members.pop().unwrap_or(Value::Null),
                Some(_) => Value::Set(members),
            };
            let action = if places.len() == set.len() {
                RmwAction::Delete
            } else {
                set.remove_at(places);
                RmwAction::Mutated
            };
            RmwStep {
                action,
                expire: ExpireWrite::Unchanged,
                reply,
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    })
}

/// `SRANDMEMBER key [count]` -> one random member (no count: a bulk, nil if absent), or
/// `count` members: a POSITIVE count returns up to `min(count, card)` DISTINCT members; a
/// NEGATIVE count returns exactly `|count|` members WITH REPEATS, as long as the `allowance`
/// is enough for them. Does NOT remove.
/// WRONGTYPE on a non-set. `seed` from the Env RNG (ADR-0003).
pub fn cmd_srandmember<S: Store>(
    store: &mut S,
    db: u32,
    seed: u64,
    now: UnixMillis,
    req: &Request,
    allowance: &Allowance,
) -> Value {
    if req.args.len() < 2 {
        return Value::error(ErrorReply::wrong_arity("srandmember"));
    }
    if req.args.len() > 3 {
        return Value::error(ErrorReply::syntax_error());
    }
    let count = match req.args.get(2).map(|count| parse_signed_count(count)) {
        None => None,
        Some(Ok(count)) => Some(count),
        Some(Err(error)) => return Value::error(error),
    };

    let set = match look_at(store, db, now, &req.args[1], ValueRef::as_set) {
        Ok(Some(set)) => set,
        Ok(None) => return count.map_or(Value::Null, |_| Value::Array(Some(Vec::new()))),
        Err(error) => return Value::error(error),
    };
    let size = |place| {
        let member = set.member_at(place);
        member.map_or(0, |member| length_as_bulk(member.len()))
    };
    let places = match pick_random(count, set.len(), seed, size, allowance) {
        Ok(places) => places,
        Err(error) => return Value::error(error),
    };
    let mut members = members_at(set, &places);
    // An array and not a set, because a member can be in it more than once.
    match count {
        None => members.pop().unwrap_or(Value::Null),
        Some(_) => Value::Array(Some(members)),
    }
}

/// The members at these places, as a client gets them.
fn members_at(set: &dyn SetValue, places: &[usize]) -> Vec<Value> {
    let members = places.iter().filter_map(|&place| set.member_at(place));
    members.map(|member| bulk(member.into_owned())).collect()
}

// ---------------------------------------------------------------------------
// SMOVE: move a member from src to dst. Removing the last member deletes src; creates dst.
// WRONGTYPE if either is a non-set.
// ---------------------------------------------------------------------------

/// `SMOVE source destination member` -> 1 if the member was moved, 0 if it was not a
/// member of source. WRONGTYPE if either key holds a non-set. Removing the last member
/// from source deletes source; the member is added to destination (created if absent). If
/// the member is already in destination, it is just removed from source (Redis parity).
/// This is for two keys on one shard; otherwise the coordinator takes the two halves apart.
pub fn cmd_smove<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() != 4 {
        return Value::error(ErrorReply::wrong_arity("smove"));
    }
    let src = req.args[1].clone();
    let dst = req.args[2].clone();
    let member = req.args[3].clone();

    // (1) Look at SRC first, in Redis's `smoveCommand` order: a MISSING src short-circuits to
    // 0 BEFORE the dst type is ever checked (so `SMOVE missing-src nonset-dst member` is 0,
    // NOT WRONGTYPE); a NON-SET src is WRONGTYPE. ONLY THEN is dst's type checked (a non-set
    // dst is WRONGTYPE). A missing dst is fine (created on the add).
    let looked = count_lookups(store, 0, |store| {
        let set = look_at(store, db, now, &src, ValueRef::as_set)?;
        let is_member = set.map(|set| set.contains(&member));
        if is_member.is_some() {
            look_at(store, db, now, &dst, ValueRef::as_set)?;
        }
        Ok(is_member)
    });
    let is_member = match looked {
        Ok(Some(is_member)) => is_member,
        Ok(None) => return Value::Integer(0),
        Err(error) => return Value::error(error),
    };
    // src == dst: SMOVE of a member to its own set is a no-op success iff present.
    if !is_member || src == dst {
        return Value::Integer(i64::from(is_member));
    }

    // (2) Remove the member from src, which is a set and has it. (So the other arms are only
    // defensive no-ops.)
    let removed = store.rmw_mut(db, &src, now, |entry| match entry {
        RmwEntry::Vacant => keep(Value::Integer(0)),
        RmwEntry::OccupiedMut(mut o) => {
            let Some(set) = o.as_set_mut() else {
                return wrong_type();
            };
            if set.remove(&member) {
                record(EventClass::Set, "srem", &src, db);
                let action = if set.is_empty() {
                    RmwAction::Delete
                } else {
                    RmwAction::Mutated
                };
                RmwStep {
                    action,
                    expire: ExpireWrite::Unchanged,
                    reply: Value::Integer(1),
                }
            } else {
                keep(Value::Integer(0))
            }
        }
        RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
    });
    if removed != Value::Integer(1) {
        return removed;
    }

    // (3) Add the member to dst (create if absent). dst's type was validated above.
    store.rmw_mut(db, &dst, now, |entry| {
        let action = match entry {
            RmwEntry::Vacant => RmwAction::Insert(new_set(vec![member.to_vec()])),
            RmwEntry::OccupiedMut(mut o) => {
                let th = o.thresholds();
                if o.as_set_mut().is_some_and(|set| set.add(&member, &th)) {
                    RmwAction::Mutated
                } else {
                    // It was there already.
                    RmwAction::Keep
                }
            }
            RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
        };
        if !matches!(action, RmwAction::Keep) {
            record(EventClass::Set, "sadd", &dst, db);
        }
        RmwStep {
            action,
            // A created set has no TTL, and one that was there keeps what it has.
            expire: ExpireWrite::Unchanged,
            reply: (),
        }
    });
    Value::Integer(1)
}

// ---------------------------------------------------------------------------
// Set algebra: SINTER / SUNION / SDIFF (variadic keys -> array) and SINTERCARD
// (numkeys key... [LIMIT n]). A missing source = empty set.
// ---------------------------------------------------------------------------

/// The set-algebra operation requested.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOp {
    /// SINTER / SINTERSTORE / SINTERCARD: the members that all sources have.
    Inter,
    /// SUNION / SUNIONSTORE: the members of all sources.
    Union,
    /// SDIFF / SDIFFSTORE: the members of the first source that no other one has.
    Diff,
}

impl SetOp {
    /// The command that stores the result, which gives its name to the event too.
    fn store_command(self) -> &'static str {
        match self {
            SetOp::Inter => "sinterstore",
            SetOp::Union => "sunionstore",
            SetOp::Diff => "sdiffstore",
        }
    }

    /// Call `visit` with each member of the result until it breaks off. One that several sources of a
    /// union have comes several times.
    ///
    /// Nothing is copied, except for a difference with many small sets, and nobody is asked for more than
    /// what is needed. So an intersection takes as long as the smallest set is large.
    fn each<S: Store>(self, sets: &[Source<'_>], visit: Visit<'_>) {
        let _ = match self {
            SetOp::Inter => {
                // Without one of the sources nothing is left.
                let sets: Option<Vec<&dyn SetValue>> = sets.iter().copied().collect();
                let mut sets = sets.unwrap_or_default();
                sets.sort_by_key(|set| set.len());
                let Some((smallest, others)) = sets.split_first() else {
                    return;
                };
                smallest.each(&mut |member| {
                    if others.iter().all(|set| set.contains(member)) {
                        visit(member)
                    } else {
                        ControlFlow::Continue(())
                    }
                })
            }
            SetOp::Union => sets.iter().flatten().try_for_each(|set| set.each(visit)),
            SetOp::Diff => {
                let Some((Some(first), others)) = sets.split_first() else {
                    return;
                };
                let mut others: Vec<&dyn SetValue> = others.iter().copied().flatten().collect();
                // The largest one is the most likely to have a member.
                others.sort_by_key(|set| Reverse(set.len()));
                let mut together = S::new_set();
                if is_quicker_together(first.len(), others.iter().map(|set| set.len())) {
                    SetOp::Union.for_all::<S>(&sets[1..], |member| {
                        together.add(member, &EncodingThresholds::defaults());
                    });
                    others = vec![&together];
                }
                first.each(&mut |member| {
                    if others.iter().any(|set| set.contains(member)) {
                        ControlFlow::Continue(())
                    } else {
                        visit(member)
                    }
                })
            }
        };
    }

    /// Call `visit` with each member, as [`Self::each`] does, but never break off.
    fn for_all<S: Store>(self, sets: &[Source<'_>], mut visit: impl FnMut(&[u8])) {
        self.each::<S>(sets, &mut |member| {
            visit(member);
            ControlFlow::Continue(())
        });
    }
}

/// Whether to put the sets with these sizes together to find out which of so many `names` are in any of
/// them. If there are many small sets, that takes less than to ask each of them for every name.
pub(crate) fn is_quicker_together(names: usize, sizes: impl Iterator<Item = usize>) -> bool {
    let (sets, members) = sizes.fold((0, 0), |(sets, members), size| (sets + 1, members + size));
    names * sets > names + 2 * members
}

/// A source of a set operation. A key that does not exist is a set without members.
type Source<'a> = Option<&'a dyn SetValue>;

/// What to do with a member. It can say that this was the last one.
type Visit<'a> = &'a mut dyn FnMut(&[u8]) -> ControlFlow<()>;

/// The sources at `keys`. Anything but a set is an error, also if the result does not depend on it.
fn read_sources<'a, S: Store>(
    store: &'a mut S,
    db: u32,
    now: UnixMillis,
    keys: &[Bytes],
) -> Result<Vec<Source<'a>>, ErrorReply> {
    let set = |value: ValueRef<'a>| value.as_set().ok_or_else(ErrorReply::wrong_type);
    let values = store.read_all(db, keys, now).into_iter();
    values.map(|value| value.map(set).transpose()).collect()
}

/// The members that `op` finds in `sources`. Those of a union can be there several times.
fn members_of<S: Store>(op: SetOp, sources: &[Source<'_>]) -> Names {
    let first = sources.first().copied().flatten();
    let mut members = Names::with_room_for(first.map_or(0, SetValue::len));
    op.for_all::<S>(sources, |member| members.push(member));
    members
}

/// The same as a set, so each of them is there once.
fn set_of<S: Store>(op: SetOp, sources: &[Source<'_>], thresholds: &EncodingThresholds) -> S::Set {
    let mut set = S::new_set();
    op.for_all::<S>(sources, |member| {
        set.add(member, thresholds);
    });
    set
}

/// The reply with all members of `set`.
fn whole_set<S: Store>(set: &dyn SetValue) -> Value {
    Value::Set(members_of::<S>(SetOp::Union, &[Some(set)]).into_values())
}

/// `SINTER key [key ...]` / `SUNION key [key ...]` / `SDIFF key [key ...]` -> the result
/// set (a missing source key = empty set). WRONGTYPE if any key is a non-set. Replies with a
/// RESP3 set (`~`, degrading to a `*` array under RESP2) via [`Value::Set`], matching Redis's
/// set reply for SINTER/SUNION/SDIFF.
fn algebra_generic<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    req: &Request,
    op: SetOp,
    cmd_name: &str,
) -> Value {
    if req.args.len() < 2 {
        return Value::error(ErrorReply::wrong_arity(cmd_name));
    }
    let sources = match read_sources(store, db, now, &req.args[1..]) {
        Ok(sources) => sources,
        Err(error) => return Value::error(error),
    };
    match op {
        SetOp::Inter | SetOp::Diff => Value::Set(members_of::<S>(op, &sources).into_values()),
        SetOp::Union => whole_set::<S>(&set_of::<S>(op, &sources, &EncodingThresholds::defaults())),
    }
}

/// `SINTER key [key ...]` -> the intersection as an array.
pub fn cmd_sinter<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    algebra_generic(store, db, now, req, SetOp::Inter, "sinter")
}

/// `SUNION key [key ...]` -> the union as an array.
pub fn cmd_sunion<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    algebra_generic(store, db, now, req, SetOp::Union, "sunion")
}

/// `SDIFF key [key ...]` -> the difference (first minus the rest) as an array.
pub fn cmd_sdiff<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    algebra_generic(store, db, now, req, SetOp::Diff, "sdiff")
}

/// `SINTERCARD numkeys key [key ...] [LIMIT limit]` -> the cardinality of the
/// intersection, capped at `limit` (0 = no limit). WRONGTYPE if any key is a non-set. A
/// missing source key = empty set (so any missing key -> 0). Redis 7.
pub fn cmd_sintercard<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    let (keys, limit) = match parse_sintercard(req) {
        Ok(parsed) => parsed,
        Err(error) => return Value::error(error),
    };
    let sources = match read_sources(store, db, now, keys) {
        Ok(sources) => sources,
        Err(error) => return Value::error(error),
    };
    let mut count = 0;
    SetOp::Inter.each::<S>(&sources, &mut |_| {
        count += 1;
        if count < limit {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    });
    Value::Integer(count as i64)
}

/// Parse `numkeys key [key ...] [LIMIT limit]`, the arguments of SINTERCARD: the keys, and the number at
/// which to stop counting.
pub fn parse_sintercard(req: &Request) -> Result<(&[Bytes], usize), ErrorReply> {
    // At least numkeys + 1 key.
    if req.args.len() < 3 {
        return Err(ErrorReply::wrong_arity("sintercard"));
    }
    let numkeys = parse_i64(&req.args[1])
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n > 0)
        .ok_or_else(ErrorReply::numkeys_should_be_positive)?;
    let (keys, options) = req.args[2..]
        .split_at_checked(numkeys)
        .ok_or_else(ErrorReply::numkeys_greater_than_args)?;
    Ok((keys, parse_limit(options)?))
}

/// Parse the `[LIMIT limit]` of SINTERCARD and ZINTERCARD: the number at which to stop counting. It is
/// `usize::MAX` without a limit, or with a limit of 0.
pub fn parse_limit(mut options: &[Bytes]) -> Result<usize, ErrorReply> {
    let mut limit = usize::MAX;
    while let [option, rest @ ..] = options {
        let (b"LIMIT", [number, rest @ ..]) = (ascii_upper(option).as_slice(), rest) else {
            return Err(ErrorReply::syntax_error());
        };
        limit = match parse_i64(number).and_then(|n| usize::try_from(n).ok()) {
            Some(0) => usize::MAX,
            Some(n) => n,
            None => return Err(ErrorReply::limit_cant_be_negative()),
        };
        options = rest;
    }
    Ok(limit)
}

// ---------------------------------------------------------------------------
// SINTERSTORE / SUNIONSTORE / SDIFFSTORE: store the result in dest, return cardinality.
// An empty result DELETES dest; dest is overwritten. WRONGTYPE if any source is a non-set.
// ---------------------------------------------------------------------------

/// Shared body for SINTERSTORE/SUNIONSTORE/SDIFFSTORE: compute the algebra over the source
/// keys, then upsert the result into `dest` (or DELETE dest if the result is empty -- Redis
/// deletes dest on an empty result), returning the cardinality. WRONGTYPE if any source is
/// a non-set (checked BEFORE the dest write, so a WRONGTYPE leaves dest untouched). dest is
/// OVERWRITTEN on a non-empty result (even if it was a non-set, matching Redis: the
/// destination type is not checked).
fn store_generic<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    req: &Request,
    op: SetOp,
) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity(op.store_command()));
    }
    let thresholds = store.encoding_thresholds();
    // The destination can be one of the sources, so it is only written to once they have been read. A
    // WRONGTYPE leaves it untouched.
    let result = match read_sources(store, db, now, &req.args[2..]) {
        Ok(sources) => set_of::<S>(op, &sources, &thresholds),
        Err(error) => return Value::error(error),
    };
    store_result(store, db, now, &req.args[1], op, result)
}

/// Store the result of `op` at `dest`, whatever is there now, and reply how many members it has. Without
/// any, nothing is there afterwards. The destination of a *STORE has no TTL.
fn store_result<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    dest: &[u8],
    op: SetOp,
    result: S::Set,
) -> Value {
    let count = result.len() as i64;
    if count == 0 {
        remove_key(store, db, now, dest);
    } else {
        store.put_set(db, dest, result, now);
        record(EventClass::Set, op.store_command(), dest, db);
    }
    Value::Integer(count)
}

// ---------------------------------------------------------------------------
// The parts of these commands for sources that are on several shards (COORDINATOR.md #107).
// ---------------------------------------------------------------------------

/// The members of a set.
impl Members for Names {
    fn names(&self) -> &Names {
        self
    }

    fn retain(&mut self, mut stays: impl FnMut(&[u8]) -> bool) {
        let left: Names = self.iter().filter(|name| stays(name)).collect();
        if left.len() < self.len() {
            *self = left;
        }
    }

    fn read<S: Store>(
        store: &mut S,
        db: u32,
        now: UnixMillis,
        key: &[u8],
        most: Most,
    ) -> Result<Part<Self>, ErrorReply> {
        let source = look_at(store, db, now, key, ValueRef::as_set)?;
        let count = source.map_or(0, SetValue::len);
        let mut members = (count <= most.members).then(|| Names::with_room_for(count));
        if let (Some(set), Some(names)) = (source, &mut members) {
            let visited = set.each(&mut |name| {
                names.push(name);
                if names.bytes() > most.bytes {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            });
            if visited.is_break() {
                members = None;
            }
        }
        Ok(Part { count, members })
    }

    fn which_are_in<S: Store>(
        store: &mut S,
        db: u32,
        now: UnixMillis,
        key: &[u8],
        names: &Names,
    ) -> Result<Vec<bool>, ErrorReply> {
        let source = look_at(store, db, now, key, ValueRef::as_set)?;
        let is_there = |name: &[u8]| source.is_some_and(|set| set.contains(name));
        Ok(names.iter().map(is_there).collect())
    }
}

/// A set of the members in `parts`. One can be there several times.
pub fn set_of_parts<S: Store>(parts: &[Names], thresholds: &EncodingThresholds) -> S::Set {
    let mut set = S::new_set();
    for member in parts.iter().flat_map(Names::iter) {
        set.add(member, thresholds);
    }
    set
}

/// The reply with the members in `parts`, which are the result of `op`.
pub fn reply_parts<S: Store>(op: SetOp, mut parts: Vec<Names>) -> Value {
    match op {
        SetOp::Inter | SetOp::Diff => Value::Set(parts.pop().unwrap_or_default().into_values()),
        SetOp::Union => whole_set::<S>(&set_of_parts::<S>(&parts, &EncodingThresholds::defaults())),
    }
}

/// Store the members in `parts`, which are the result of `op`, at `dest`.
pub fn store_parts<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    dest: &[u8],
    op: SetOp,
    parts: &[Names],
) -> Value {
    let result = set_of_parts::<S>(parts, &store.encoding_thresholds());
    store_result(store, db, now, dest, op, result)
}

/// `SINTERSTORE destination key [key ...]` -> the cardinality stored at destination.
pub fn cmd_sinterstore<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    store_generic(store, db, now, req, SetOp::Inter)
}

/// `SUNIONSTORE destination key [key ...]` -> the cardinality stored at destination.
pub fn cmd_sunionstore<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    store_generic(store, db, now, req, SetOp::Union)
}

/// `SDIFFSTORE destination key [key ...]` -> the cardinality stored at destination.
pub fn cmd_sdiffstore<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    store_generic(store, db, now, req, SetOp::Diff)
}

// ---------------------------------------------------------------------------
// SSCAN: cursored iteration over the set's member table.
// ---------------------------------------------------------------------------

/// `SSCAN key cursor [MATCH pattern] [COUNT n]` -> the 2-element reply
/// `[next_cursor_bulkstring, [member, ...]]`. The cursor is the decimal wire token; `0`
/// starts and a returned `0` means complete. MATCH globs the member. A missing key is
/// `[0, []]`. WRONGTYPE on a non-set.
///
/// A small set comes as a whole, whatever COUNT and the cursor say, as in Redis. In a large one
/// COUNT is how many members a step looks at, more or less.
pub fn cmd_sscan<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity("sscan"));
    }
    let Some(cursor) = ScanCursor::from_token(&req.args[2]) else {
        return Value::error(ErrorReply::invalid_cursor());
    };
    let set = match look_at(store, db, now, &req.args[1], ValueRef::as_set) {
        Ok(Some(set)) => set,
        Ok(None) => return scan_reply(ScanCursor::START, Vec::new()),
        Err(error) => return Value::error(error),
    };
    let options = match ScanOptions::parse(&req.args[3..], Scanned::Members) {
        Ok(options) => options,
        Err(error) => return Value::error(error),
    };
    let mut found = Vec::new();
    let next = set.scan(cursor, options.count, &mut |member| {
        if options.matches(member) {
            found.push(bulk(member.to_vec()));
        }
    });
    scan_reply(next, found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_storage::{CountingAccounting, DataType, Store};
    use ironcache_store::ShardStore;
    use std::collections::BTreeSet;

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
    const SEED: u64 = 0xABCD_1234_5678_9EF0;

    /// The reply may be as long as it gets.
    fn cmd_srandmember(
        store: &mut TestStore,
        db: u32,
        seed: u64,
        now: UnixMillis,
        req: &Request,
    ) -> Value {
        super::cmd_srandmember(store, db, seed, now, req, &Allowance::new(0))
    }

    fn int(v: &Value) -> i64 {
        match v {
            Value::Integer(n) => *n,
            other => panic!("expected an integer, got {other:?}"),
        }
    }

    fn err_line(v: &Value) -> String {
        match v {
            Value::Error(e) => e.line(),
            other => panic!("expected an error, got {other:?}"),
        }
    }

    fn bulk_bytes(v: &Value) -> Option<Vec<u8>> {
        match v {
            Value::BulkString(Some(b)) => Some(b.to_vec()),
            Value::Null => None,
            other => panic!("expected a bulk or nil, got {other:?}"),
        }
    }

    /// Sorted members from an array OR set reply (SMEMBERS/SINTER/SUNION/SDIFF and SPOP-count
    /// reply with a `Value::Set`; SRANDMEMBER-count replies with a `Value::Array`).
    fn sorted_array(v: &Value) -> Vec<Vec<u8>> {
        let items = match v {
            Value::Array(Some(items)) | Value::Set(items) => items,
            other => panic!("expected an array or set, got {other:?}"),
        };
        let mut out: Vec<Vec<u8>> = items
            .iter()
            .map(|i| match i {
                Value::BulkString(Some(b)) => b.to_vec(),
                other => panic!("non-bulk in array/set: {other:?}"),
            })
            .collect();
        out.sort();
        out
    }

    // ---- SADD: new-member count, dedup, TYPE, WRONGTYPE. ----

    #[test]
    fn sadd_counts_only_new_members_and_dedups() {
        let mut s = test_store();
        assert_eq!(
            int(&cmd_sadd(
                &mut s,
                0,
                NOW,
                &req(&[b"SADD", b"k", b"a", b"b", b"a"])
            )),
            2,
            "a repeated member in one SADD counts once"
        );
        // One existing, one new -> 1.
        assert_eq!(
            int(&cmd_sadd(
                &mut s,
                0,
                NOW,
                &req(&[b"SADD", b"k", b"a", b"c"])
            )),
            1
        );
        assert_eq!(int(&cmd_scard(&mut s, 0, NOW, &req(&[b"SCARD", b"k"]))), 3);
        assert_eq!(s.type_of(0, b"k", NOW), Some(DataType::Set));
    }

    #[test]
    fn sadd_wrongtype_on_a_string_key() {
        let mut s = test_store();
        s.upsert(
            0,
            b"str",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        assert_eq!(
            err_line(&cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"str", b"a"]))),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        // The string is untouched.
        assert_eq!(s.read(0, b"str", NOW).unwrap().as_bytes(), b"v");
    }

    // ---- SREM + empty-deletes-key. ----

    #[test]
    fn srem_variadic_and_empty_deletes_key() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k", b"a", b"b", b"c"]));
        assert_eq!(
            int(&cmd_srem(
                &mut s,
                0,
                NOW,
                &req(&[b"SREM", b"k", b"a", b"b", b"zzz"])
            )),
            2
        );
        assert_eq!(int(&cmd_scard(&mut s, 0, NOW, &req(&[b"SCARD", b"k"]))), 1);
        // Remove the last member -> key gone.
        assert_eq!(
            int(&cmd_srem(&mut s, 0, NOW, &req(&[b"SREM", b"k", b"c"]))),
            1
        );
        assert!(
            !s.contains(0, b"k", NOW),
            "emptying the set deletes the key"
        );
        assert_eq!(s.used_memory(), 0);
        // SREM on a missing key -> 0.
        assert_eq!(
            int(&cmd_srem(&mut s, 0, NOW, &req(&[b"SREM", b"k", b"a"]))),
            0
        );
    }

    // ---- SISMEMBER / SMISMEMBER. ----

    #[test]
    fn sismember_and_smismember() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k", b"a", b"b"]));
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"k", b"a"])
            )),
            1
        );
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"k", b"z"])
            )),
            0
        );
        // Missing key -> 0.
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"nope", b"a"])
            )),
            0
        );
        // SMISMEMBER: per-member 1/0.
        match cmd_smismember(
            &mut s,
            0,
            NOW,
            &req(&[b"SMISMEMBER", b"k", b"a", b"z", b"b"]),
        ) {
            Value::Array(Some(items)) => {
                assert_eq!(
                    items,
                    vec![Value::Integer(1), Value::Integer(0), Value::Integer(1)]
                );
            }
            other => panic!("SMISMEMBER not an array: {other:?}"),
        }
        // Missing key -> all 0.
        assert_eq!(
            cmd_smismember(&mut s, 0, NOW, &req(&[b"SMISMEMBER", b"nope", b"a", b"b"])),
            Value::Array(Some(vec![Value::Integer(0), Value::Integer(0)]))
        );
    }

    // ---- SPOP: single, count, nil, empty-deletes. ----

    #[test]
    fn spop_single_count_nil_and_empty_deletes() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k", b"a", b"b", b"c"]));
        // SPOP (no count) returns one member that WAS in the set and removes it.
        let popped = bulk_bytes(&cmd_spop(&mut s, 0, SEED, NOW, &req(&[b"SPOP", b"k"]))).unwrap();
        assert!([b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].contains(&popped));
        assert_eq!(int(&cmd_scard(&mut s, 0, NOW, &req(&[b"SCARD", b"k"]))), 2);
        // SPOP key 5 (count > card) returns the remaining 2 DISTINCT members and deletes
        // the key (drained).
        let rest = sorted_array(&cmd_spop(
            &mut s,
            0,
            SEED,
            NOW,
            &req(&[b"SPOP", b"k", b"5"]),
        ));
        assert_eq!(rest.len(), 2);
        assert!(
            !s.contains(0, b"k", NOW),
            "SPOP that drains deletes the key"
        );
        // SPOP on a missing key: nil (no count) / empty set (with count).
        assert_eq!(
            cmd_spop(&mut s, 0, SEED, NOW, &req(&[b"SPOP", b"k"])),
            Value::Null
        );
        assert_eq!(
            cmd_spop(&mut s, 0, SEED, NOW, &req(&[b"SPOP", b"k", b"3"])),
            Value::Set(Vec::new())
        );
        // SPOP with a negative count is the value-out-of-range error.
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k2", b"x"]));
        assert_eq!(
            err_line(&cmd_spop(
                &mut s,
                0,
                SEED,
                NOW,
                &req(&[b"SPOP", b"k2", b"-1"])
            )),
            "-ERR value is out of range, must be positive"
        );
    }

    #[test]
    fn spop_takes_as_many_as_asked_for() {
        let mut s = test_store();
        cmd_sadd(
            &mut s,
            0,
            NOW,
            &req(&[b"SADD", b"k", b"a", b"b", b"c", b"d", b"e"]),
        );
        let mut taken = Vec::new();
        for (count, left) in [(0, 5), (1, 4), (3, 1)] {
            let count = format!("{count}");
            let spop = req(&[b"SPOP", b"k", count.as_bytes()]);
            taken.extend(sorted_array(&cmd_spop(&mut s, 0, SEED, NOW, &spop)));
            assert_eq!(
                int(&cmd_scard(&mut s, 0, NOW, &req(&[b"SCARD", b"k"]))),
                left
            );
        }
        // Each of them was there, and is not any more.
        let last = sorted_array(&cmd_smembers(&mut s, 0, NOW, &req(&[b"SMEMBERS", b"k"])));
        taken.extend(last);
        taken.sort_unstable();
        assert_eq!(taken, [b"a", b"b", b"c", b"d", b"e"]);
    }

    // ---- SRANDMEMBER: +count distinct, -count repeats, nil. ----

    #[test]
    fn srandmember_distinct_repeats_and_nil() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k", b"a", b"b", b"c"]));
        // No count -> one bulk; the set is NOT modified.
        let one = bulk_bytes(&cmd_srandmember(
            &mut s,
            0,
            SEED,
            NOW,
            &req(&[b"SRANDMEMBER", b"k"]),
        ));
        assert!(one.is_some());
        assert_eq!(
            int(&cmd_scard(&mut s, 0, NOW, &req(&[b"SCARD", b"k"]))),
            3,
            "no removal"
        );
        // +count: DISTINCT, up to card. count 10 > card 3 -> exactly 3 distinct.
        let pos = sorted_array(&cmd_srandmember(
            &mut s,
            0,
            SEED,
            NOW,
            &req(&[b"SRANDMEMBER", b"k", b"10"]),
        ));
        assert_eq!(pos, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        // -count: WITH REPEATS, exactly |count| (may repeat; length is exact).
        match cmd_srandmember(&mut s, 0, SEED, NOW, &req(&[b"SRANDMEMBER", b"k", b"-5"])) {
            Value::Array(Some(items)) => assert_eq!(items.len(), 5),
            other => panic!("not an array: {other:?}"),
        }
        // Missing key: nil (no count) / empty array (with count).
        assert_eq!(
            cmd_srandmember(&mut s, 0, SEED, NOW, &req(&[b"SRANDMEMBER", b"nope"])),
            Value::Null
        );
        assert_eq!(
            cmd_srandmember(&mut s, 0, SEED, NOW, &req(&[b"SRANDMEMBER", b"nope", b"3"])),
            Value::Array(Some(Vec::new()))
        );
    }

    #[test]
    fn spop_and_srandmember_are_deterministic_under_a_fixed_seed() {
        // ADR-0003: a fixed seed yields the same selection on a fresh store with the same
        // contents. SRANDMEMBER does not mutate, so two calls with the same seed match.
        let mut s = test_store();
        cmd_sadd(
            &mut s,
            0,
            NOW,
            &req(&[b"SADD", b"k", b"a", b"b", b"c", b"d", b"e"]),
        );
        let a = cmd_srandmember(&mut s, 0, SEED, NOW, &req(&[b"SRANDMEMBER", b"k", b"3"]));
        let b = cmd_srandmember(&mut s, 0, SEED, NOW, &req(&[b"SRANDMEMBER", b"k", b"3"]));
        assert_eq!(a, b, "same seed + same contents -> identical SRANDMEMBER");
    }

    // ---- SMOVE: moved / not-member / WRONGTYPE / last-deletes-src / creates-dst. ----

    #[test]
    fn smove_moved_notmember_wrongtype_and_edges() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"src", b"a", b"b"]));
        // Move a present member -> 1; dst created.
        assert_eq!(
            int(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"src", b"dst", b"a"])
            )),
            1
        );
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"src", b"a"])
            )),
            0
        );
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"dst", b"a"])
            )),
            1
        );
        // Move a NON-member -> 0, dst untouched.
        assert_eq!(
            int(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"src", b"dst", b"zzz"])
            )),
            0
        );
        // Moving the LAST member from src deletes src.
        assert_eq!(
            int(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"src", b"dst", b"b"])
            )),
            1
        );
        assert!(!s.contains(0, b"src", NOW), "emptying src deletes it");
        // WRONGTYPE if either key is a non-set.
        s.upsert(
            0,
            b"str",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        assert_eq!(
            err_line(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"str", b"dst", b"a"])
            )),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"src2", b"m"]));
        assert_eq!(
            err_line(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"src2", b"str", b"m"])
            )),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        // A WRONGTYPE dst must NOT have removed the member from src.
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"src2", b"m"])
            )),
            1
        );
    }

    #[test]
    fn smove_missing_src_returns_zero_before_checking_dst_type() {
        // Redis `smoveCommand` returns 0 immediately when the SOURCE key is missing, BEFORE
        // checking the destination type. So a missing src with a non-set (string) dst is 0,
        // NOT WRONGTYPE.
        let mut s = test_store();
        s.upsert(
            0,
            b"string-dst",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        assert_eq!(
            int(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"missing-src", b"string-dst", b"member"])
            )),
            0,
            "missing src -> 0 (not WRONGTYPE), dst type not yet checked"
        );
        // The string dst is untouched (no write happened).
        assert_eq!(s.read(0, b"string-dst", NOW).unwrap().as_bytes(), b"v");
        // A NON-SET src is still WRONGTYPE (src probed before dst).
        assert_eq!(
            err_line(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"string-dst", b"other-dst", b"member"])
            )),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        // A SET src with a NON-SET dst is WRONGTYPE (dst checked after a present src), and the
        // member is NOT removed from src.
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"set-src", b"m"]));
        assert_eq!(
            err_line(&cmd_smove(
                &mut s,
                0,
                NOW,
                &req(&[b"SMOVE", b"set-src", b"string-dst", b"m"])
            )),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"set-src", b"m"])
            )),
            1,
            "a WRONGTYPE dst leaves the member in src"
        );
    }

    // ---- SINTER / SUNION / SDIFF incl. missing-key-as-empty. ----

    #[test]
    fn set_algebra_with_missing_key_as_empty() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"a", b"1", b"2", b"3"]));
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"b", b"2", b"3", b"4"]));
        // SINTER.
        assert_eq!(
            sorted_array(&cmd_sinter(&mut s, 0, NOW, &req(&[b"SINTER", b"a", b"b"]))),
            vec![b"2".to_vec(), b"3".to_vec()]
        );
        // SINTER with a missing key -> empty (missing = empty set). SINTER replies with a
        // `Value::Set` (RESP3 `~`), so an empty result is the empty set.
        assert_eq!(
            cmd_sinter(&mut s, 0, NOW, &req(&[b"SINTER", b"a", b"missing"])),
            Value::Set(Vec::new())
        );
        // SUNION (missing key skipped).
        assert_eq!(
            sorted_array(&cmd_sunion(
                &mut s,
                0,
                NOW,
                &req(&[b"SUNION", b"a", b"b", b"missing"])
            )),
            vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec(), b"4".to_vec()]
        );
        // SDIFF: a minus b -> {1}.
        assert_eq!(
            sorted_array(&cmd_sdiff(&mut s, 0, NOW, &req(&[b"SDIFF", b"a", b"b"]))),
            vec![b"1".to_vec()]
        );
        // SDIFF with a missing first key -> empty (the empty set reply).
        assert_eq!(
            cmd_sdiff(&mut s, 0, NOW, &req(&[b"SDIFF", b"missing", b"a"])),
            Value::Set(Vec::new())
        );
        // WRONGTYPE if any source is a non-set.
        s.upsert(
            0,
            b"str",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        assert_eq!(
            err_line(&cmd_sinter(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTER", b"a", b"str"])
            )),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
    }

    #[test]
    fn smembers_and_algebra_reply_with_a_resp3_set_marker() {
        // SMEMBERS/SINTER/SUNION/SDIFF reply with a `Value::Set`: RESP3 encodes the `~` set
        // marker, degrading to a `*` array under RESP2 (canonical Redis set reply, ADR-0019).
        use ironcache_protocol::{ProtoVersion, encode_to_vec};
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"a", b"x"]));
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"b", b"x"]));

        // SMEMBERS is a set reply.
        let m = cmd_smembers(&mut s, 0, NOW, &req(&[b"SMEMBERS", b"a"]));
        assert!(matches!(m, Value::Set(_)), "SMEMBERS replies with a set");
        assert_eq!(
            encode_to_vec(&m, ProtoVersion::Resp3),
            b"~1\r\n$1\r\nx\r\n",
            "RESP3 SMEMBERS uses the `~` set marker"
        );
        assert_eq!(
            encode_to_vec(&m, ProtoVersion::Resp2),
            b"*1\r\n$1\r\nx\r\n",
            "RESP2 SMEMBERS degrades to the `*` array marker"
        );

        // SINTER is a set reply too.
        let i = cmd_sinter(&mut s, 0, NOW, &req(&[b"SINTER", b"a", b"b"]));
        assert!(matches!(i, Value::Set(_)), "SINTER replies with a set");
        assert_eq!(encode_to_vec(&i, ProtoVersion::Resp3), b"~1\r\n$1\r\nx\r\n");
        assert_eq!(encode_to_vec(&i, ProtoVersion::Resp2), b"*1\r\n$1\r\nx\r\n");

        // SUNION / SDIFF are set replies as well.
        assert!(matches!(
            cmd_sunion(&mut s, 0, NOW, &req(&[b"SUNION", b"a", b"b"])),
            Value::Set(_)
        ));
        assert!(matches!(
            cmd_sdiff(&mut s, 0, NOW, &req(&[b"SDIFF", b"a", b"b"])),
            Value::Set(_)
        ));

        // And so is SPOP with a count, also if it takes nothing out.
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"c", b"p", b"q", b"r"]));
        for count in [b"1", b"0"] {
            assert!(matches!(
                cmd_spop(&mut s, 0, SEED, NOW, &req(&[b"SPOP", b"c", count])),
                Value::Set(_)
            ));
        }

        // The duplicate-/scan-/multi-bool replies STAY arrays in BOTH protocols (not sets):
        // SRANDMEMBER-with-count, SMISMEMBER, SSCAN.
        assert!(matches!(
            cmd_srandmember(&mut s, 0, SEED, NOW, &req(&[b"SRANDMEMBER", b"c", b"2"])),
            Value::Array(_)
        ));
        assert!(matches!(
            cmd_smismember(&mut s, 0, NOW, &req(&[b"SMISMEMBER", b"c", b"p"])),
            Value::Array(_)
        ));
        assert!(matches!(
            cmd_sscan(&mut s, 0, NOW, &req(&[b"SSCAN", b"c", b"0"])),
            Value::Array(_)
        ));
    }

    // ---- SINTERCARD + LIMIT. ----

    #[test]
    fn sintercard_and_limit() {
        let mut s = test_store();
        cmd_sadd(
            &mut s,
            0,
            NOW,
            &req(&[b"SADD", b"a", b"1", b"2", b"3", b"4"]),
        );
        cmd_sadd(
            &mut s,
            0,
            NOW,
            &req(&[b"SADD", b"b", b"2", b"3", b"4", b"5"]),
        );
        // Intersection {2,3,4} -> 3.
        assert_eq!(
            int(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"2", b"a", b"b"])
            )),
            3
        );
        // LIMIT caps the cardinality.
        assert_eq!(
            int(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"2", b"a", b"b", b"LIMIT", b"2"])
            )),
            2
        );
        // LIMIT 0 = no limit.
        assert_eq!(
            int(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"2", b"a", b"b", b"LIMIT", b"0"])
            )),
            3
        );
        // numkeys <= 0.
        assert_eq!(
            err_line(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"0", b"a"])
            )),
            "-ERR numkeys should be greater than 0"
        );
        // numkeys > supplied keys.
        assert_eq!(
            err_line(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"3", b"a", b"b"])
            )),
            "-ERR Number of keys can't be greater than number of args"
        );
        // A LIMIT that is negative, or no number at all: the same words for both.
        for limit in [b"-1", b"no"] {
            assert_eq!(
                err_line(&cmd_sintercard(
                    &mut s,
                    0,
                    NOW,
                    &req(&[b"SINTERCARD", b"2", b"a", b"b", b"LIMIT", limit])
                )),
                "-ERR LIMIT can't be negative"
            );
        }
        assert_eq!(
            err_line(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"no", b"a", b"b"])
            )),
            "-ERR numkeys should be greater than 0"
        );
    }

    // ---- Competitor-regression lock-in: SINTERCARD numkeys must be > 0 (no zero-key crash). ----

    #[test]
    fn sintercard_rejects_nonpositive_numkeys_without_panicking() {
        // Class of bug: a competitor CRASHED on `SINTERCARD 0 ...` (a zero/negative numkeys
        // reached the intersection machinery and indexed/divided by an empty key set). Our
        // defense: `cmd_sintercard` rejects `numkeys <= 0` UP FRONT with
        // `-ERR numkeys should be greater than 0`, so a zero-key intersection is never run.
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"a", b"1", b"2", b"3"]));
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"b", b"2", b"3", b"4"]));
        // numkeys == 0 and numkeys < 0 are both the specific error (no panic).
        assert_eq!(
            err_line(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"0", b"a"])
            )),
            "-ERR numkeys should be greater than 0"
        );
        assert_eq!(
            err_line(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"-1", b"a", b"b"])
            )),
            "-ERR numkeys should be greater than 0"
        );
        // A valid numkeys still computes the intersection cardinality ({2,3} -> 2).
        assert_eq!(
            int(&cmd_sintercard(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERCARD", b"2", b"a", b"b"])
            )),
            2
        );
    }

    // ---- SINTERSTORE / SUNIONSTORE / SDIFFSTORE incl. empty-result-deletes-dest. ----

    /// Look for all members of one set in the others, one after the other: that is slow, but hard to get
    /// wrong. The members are in the order in which the commands reply them.
    fn by_hand(op: SetOp, sets: &[Vec<Vec<u8>>]) -> Vec<Vec<u8>> {
        let mut found: Vec<Vec<u8>> = match op {
            SetOp::Inter => sets.iter().min_by_key(|set| set.len()).unwrap().clone(),
            SetOp::Diff => sets[0].clone(),
            SetOp::Union => sets.concat(),
        };
        let mut seen = BTreeSet::new();
        found.retain(|member| {
            let mut others = sets.iter().skip(1);
            match op {
                SetOp::Inter => sets.iter().all(|set| set.contains(member)),
                SetOp::Diff => !others.any(|set| set.contains(member)),
                SetOp::Union => seen.insert(member.clone()),
            }
        });
        found
    }

    fn members(value: &Value) -> Vec<Vec<u8>> {
        let Value::Set(members) = value else {
            panic!("expected a set, got {value:?}");
        };
        members.iter().map(|m| bulk_bytes(m).unwrap()).collect()
    }

    /// Put up to five made-up sets at the keys `0` to `4`: small and large ones, of numbers and of names.
    /// If they are uneven, the first one can be much larger than all the others.
    fn made_up_sets(
        store: &mut TestStore,
        mut below: impl FnMut(usize) -> usize,
        is_uneven: bool,
    ) -> Vec<Vec<Vec<u8>>> {
        // What a member is called, and how many there are.
        let (is_named, most) = (below(2) == 0, [6, 40, 300][below(3)]);
        for key in 0..=below(5) {
            let mut words = vec![b"SADD".to_vec(), key.to_string().into_bytes()];
            let most_here = match key {
                0 if is_uneven => 2 * most,
                _ if is_uneven => 5,
                _ => most,
            };
            for _ in 0..below(most_here) {
                let member = below(most);
                words.push(if is_named || (key == 1 && member % 7 == 0) {
                    format!("m{member}").into_bytes()
                } else {
                    member.to_string().into_bytes()
                });
            }
            if words.len() > 2 {
                let words: Vec<&[u8]> = words.iter().map(Vec::as_slice).collect();
                int(&cmd_sadd(store, 0, NOW, &req(&words)));
            }
        }
        let sets = (0..5).map(|key| {
            let request = req(&[b"SMEMBERS", key.to_string().as_bytes()]);
            members(&cmd_smembers(store, 0, NOW, &request))
        });
        sets.collect()
    }

    /// Made-up sets, some of them not there. The commands and the parts of them for other shards all have
    /// to find what is found by hand.
    #[test]
    fn set_algebra_finds_what_is_there() {
        const OPS: [(SetOp, &str); 3] = [
            (SetOp::Inter, "SINTER"),
            (SetOp::Union, "SUNION"),
            (SetOp::Diff, "SDIFF"),
        ];
        let mut random = random_numbers(7);
        let mut below = move |n: usize| (random() % n as u64) as usize;
        let mut many_small_ones = 0;
        for round in 0..400 {
            let mut store = test_store();
            let is_uneven = round % 2 == 0;
            let sets = made_up_sets(&mut store, &mut below, is_uneven);
            let mut keys: Vec<usize> = (0..=below(12)).map(|_| below(5)).collect();
            if is_uneven {
                for key in &mut keys {
                    *key = 1 + *key % 4;
                }
                keys[0] = 0;
            }
            let sources: Vec<Vec<Vec<u8>>> = keys.iter().map(|&key| sets[key].clone()).collect();
            let names: Vec<Bytes> = keys.iter().map(|key| key.to_string().into()).collect();
            let others = sources[1..].iter().map(Vec::len).filter(|len| *len > 0);
            many_small_ones += u32::from(is_quicker_together(sources[0].len(), others));
            for (op, name) in OPS {
                let at = format!("{name} {keys:?}, round {round}");
                let mut expected = by_hand(op, &sources);
                let ask = |command: &str, first: &[&str]| {
                    let first = first.iter().map(|word| Bytes::from((*word).to_owned()));
                    let args = std::iter::once(Bytes::from(command.to_owned())).chain(first);
                    Request {
                        args: args.chain(names.iter().cloned()).collect(),
                    }
                };
                let request = ask(name, &[]);
                let mut found = members(&match op {
                    SetOp::Inter => cmd_sinter(&mut store, 0, NOW, &request),
                    SetOp::Union => cmd_sunion(&mut store, 0, NOW, &request),
                    SetOp::Diff => cmd_sdiff(&mut store, 0, NOW, &request),
                });
                let parts = keys.iter().map(|key| {
                    let key = key.to_string();
                    let part = Names::read(&mut store, 0, NOW, key.as_bytes(), Most::ALL);
                    part.unwrap().members.unwrap()
                });
                if op == SetOp::Union {
                    // The members of a large set have an order of their own.
                    let parts = reply_parts::<TestStore>(op, parts.collect());
                    assert_eq!(members(&parts), found, "{at}, in parts");
                    expected.sort_unstable();
                    found.sort_unstable();
                }
                assert_eq!(found, expected, "{at}");

                let request = ask(op.store_command(), &["to"]);
                let count = match op {
                    SetOp::Inter => cmd_sinterstore(&mut store, 0, NOW, &request),
                    SetOp::Union => cmd_sunionstore(&mut store, 0, NOW, &request),
                    SetOp::Diff => cmd_sdiffstore(&mut store, 0, NOW, &request),
                };
                assert_eq!(int(&count) as usize, expected.len(), "{at}");
                let stored = cmd_smembers(&mut store, 0, NOW, &req(&[b"SMEMBERS", b"to"]));
                expected.sort_unstable();
                assert_eq!(sorted_array(&stored), expected, "{at}, stored");
                assert_eq!(store.contains(0, b"to", NOW), !expected.is_empty(), "{at}");
            }
            let expected = by_hand(SetOp::Inter, &sources).len();
            for limit in [0, 1, 2, expected, expected + 1] {
                let mut request = req(&[b"SINTERCARD", names.len().to_string().as_bytes()]);
                request.args.extend(names.iter().cloned());
                request.args.push(Bytes::from("LIMIT"));
                request.args.push(limit.to_string().into());
                let most = if limit == 0 { usize::MAX } else { limit };
                assert_eq!(
                    int(&cmd_sintercard(&mut store, 0, NOW, &request)) as usize,
                    expected.min(most),
                    "SINTERCARD {keys:?} LIMIT {limit}, round {round}"
                );
            }
        }
        // Both ways to work out a difference were taken.
        assert!((50..350).contains(&many_small_ones), "{many_small_ones}");
    }

    /// Another shard is only sent the members of a set if they are not too many. It can always ask whether
    /// the set has some of them.
    #[test]
    fn a_source_for_another_shard() {
        let mut store = test_store();
        let request = req(&[b"SADD", b"set", b"a", b"b", b"c"]);
        assert_eq!(cmd_sadd(&mut store, 0, NOW, &request), Value::Integer(3));
        crate::cmd_string::cmd_set(&mut store, 0, NOW, &req(&[b"SET", b"text", b"a"]));
        let names = |names: &[&'static [u8]]| names.iter().copied().collect::<Names>();
        let mut read = |key: &[u8], members, bytes| {
            Names::read(&mut store, 0, NOW, key, Most { members, bytes })
        };
        let abc = names(&[b"a", b"b", b"c"]);
        for (key, most, bytes, count, members) in [
            (&b"set"[..], 3, 3, 3, Some(abc.clone())),
            (b"set", 2, 3, 3, None),
            (b"set", 3, 2, 3, None),
            (b"none", 0, 0, 0, Some(Names::default())),
        ] {
            let part = read(key, most, bytes);
            assert_eq!(part, Ok(Part { count, members }), "{most} {bytes}");
        }
        assert_eq!(read(b"text", 9, 9), Err(ErrorReply::wrong_type()));

        let asked = names(&[b"c", b"x", b"", b"a", b"c"]);
        let mut which = |key: &[u8]| Names::which_are_in(&mut store, 0, NOW, key, &asked);
        assert_eq!(which(b"set"), Ok(vec![true, false, false, true, true]));
        assert_eq!(which(b"none"), Ok(vec![false; 5]));
        assert_eq!(which(b"text"), Err(ErrorReply::wrong_type()));

        // The members can be there several times.
        let parts = [abc.clone(), names(&[b"x", b"a"]), Names::default(), abc];
        let count = store_parts(&mut store, 0, NOW, b"to", SetOp::Union, &parts);
        assert_eq!(count, Value::Integer(4));
        let stored = cmd_smembers(&mut store, 0, NOW, &req(&[b"SMEMBERS", b"to"]));
        assert_eq!(sorted_array(&stored), [b"a", b"b", b"c", b"x"]);
        let reply = reply_parts::<TestStore>(SetOp::Union, parts.to_vec());
        assert_eq!(reply, stored);
        for op in [SetOp::Inter, SetOp::Diff] {
            let reply = reply_parts::<TestStore>(op, vec![names(&[b"c", b"a"])]);
            assert_eq!(members(&reply), [b"c", b"a"]);
        }
        let count = store_parts(&mut store, 0, NOW, b"to", SetOp::Diff, &[Names::default()]);
        assert_eq!(count, Value::Integer(0));
        assert!(!store.contains(0, b"to", NOW));
    }

    #[test]
    fn store_variants_cardinality_overwrite_and_empty_deletes_dest() {
        let mut s = test_store();
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"a", b"1", b"2", b"3"]));
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"b", b"2", b"3", b"4"]));
        // SINTERSTORE dest a b -> 2 stored.
        assert_eq!(
            int(&cmd_sinterstore(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERSTORE", b"dest", b"a", b"b"])
            )),
            2
        );
        assert_eq!(
            sorted_array(&cmd_smembers(&mut s, 0, NOW, &req(&[b"SMEMBERS", b"dest"]))),
            vec![b"2".to_vec(), b"3".to_vec()]
        );
        // SUNIONSTORE overwrites dest.
        assert_eq!(
            int(&cmd_sunionstore(
                &mut s,
                0,
                NOW,
                &req(&[b"SUNIONSTORE", b"dest", b"a", b"b"])
            )),
            4
        );
        assert_eq!(
            int(&cmd_scard(&mut s, 0, NOW, &req(&[b"SCARD", b"dest"]))),
            4
        );
        // SDIFFSTORE with an EMPTY result DELETES dest (a minus a = empty).
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"dest", b"keepme"]));
        assert_eq!(
            int(&cmd_sdiffstore(
                &mut s,
                0,
                NOW,
                &req(&[b"SDIFFSTORE", b"dest", b"a", b"a"])
            )),
            0
        );
        assert!(!s.contains(0, b"dest", NOW), "an empty result deletes dest");
        // *STORE WRONGTYPE on a non-set source leaves dest untouched.
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"dest2", b"x"]));
        s.upsert(
            0,
            b"str",
            ironcache_storage::NewValue::Bytes(b"v"),
            ExpireWrite::Clear,
            NOW,
        );
        assert_eq!(
            err_line(&cmd_sinterstore(
                &mut s,
                0,
                NOW,
                &req(&[b"SINTERSTORE", b"dest2", b"a", b"str"])
            )),
            "-WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        assert_eq!(
            int(&cmd_sismember(
                &mut s,
                0,
                NOW,
                &req(&[b"SISMEMBER", b"dest2", b"x"])
            )),
            1,
            "dest untouched on WRONGTYPE"
        );
    }

    // ---- SSCAN small-all-at-once + large-cursored + MATCH. ----

    #[test]
    fn sscan_small_all_at_once_and_match() {
        let mut s = test_store();
        cmd_sadd(
            &mut s,
            0,
            NOW,
            &req(&[b"SADD", b"k", b"apple", b"banana", b"avocado"]),
        );
        // A small (listpack) set returns ALL at cursor 0.
        let reply = cmd_sscan(&mut s, 0, NOW, &req(&[b"SSCAN", b"k", b"0"]));
        let (cursor, members) = parse_sscan(&reply);
        assert_eq!(cursor, "0", "small set completes in one batch");
        let mut m = members;
        m.sort();
        assert_eq!(
            m,
            vec![b"apple".to_vec(), b"avocado".to_vec(), b"banana".to_vec()]
        );
        // MATCH globs the member.
        let (_c, matched) = parse_sscan(&cmd_sscan(
            &mut s,
            0,
            NOW,
            &req(&[b"SSCAN", b"k", b"0", b"MATCH", b"a*"]),
        ));
        let mut matched = matched;
        matched.sort();
        assert_eq!(matched, vec![b"apple".to_vec(), b"avocado".to_vec()]);
        // Missing key -> [0, []].
        let (c, empty) = parse_sscan(&cmd_sscan(&mut s, 0, NOW, &req(&[b"SSCAN", b"nope", b"0"])));
        assert_eq!(c, "0");
        assert!(empty.is_empty());
    }

    #[test]
    fn sscan_large_cursored_visits_every_member_once() {
        let mut s = test_store();
        // Build a hashtable-encoded set (a long member forces hashtable).
        let big = vec![b'q'; 100];
        cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k", &big]));
        for i in 0..300u32 {
            cmd_sadd(
                &mut s,
                0,
                NOW,
                &req(&[b"SADD", b"k", format!("m{i}").as_bytes()]),
            );
        }
        assert_eq!(
            s.read(0, b"k", NOW).unwrap().encoding().encoding_name(),
            "hashtable"
        );
        // Drive SSCAN to completion with a small COUNT; collect every member exactly once.
        let mut seen: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut cursor = "0".to_string();
        for _ in 0..1000 {
            let reply = cmd_sscan(
                &mut s,
                0,
                NOW,
                &req(&[b"SSCAN", b"k", cursor.as_bytes(), b"COUNT", b"7"]),
            );
            let (next, members) = parse_sscan(&reply);
            for m in members {
                assert!(seen.insert(m), "a member was returned twice across SSCAN");
            }
            if next == "0" {
                break;
            }
            cursor = next;
        }
        assert_eq!(seen.len(), 301, "SSCAN visited every member exactly once");
    }

    /// Parse an SSCAN reply `[cursor_bulk, [member, ...]]` into (cursor, members).
    fn parse_sscan(v: &Value) -> (String, Vec<Vec<u8>>) {
        match v {
            Value::Array(Some(items)) => {
                assert_eq!(items.len(), 2, "SSCAN reply is a 2-tuple");
                let cursor = match &items[0] {
                    Value::BulkString(Some(b)) => String::from_utf8_lossy(b).into_owned(),
                    other => panic!("cursor not a bulk: {other:?}"),
                };
                let members = match &items[1] {
                    Value::Array(Some(ms)) => ms
                        .iter()
                        .map(|m| match m {
                            Value::BulkString(Some(b)) => b.to_vec(),
                            other => panic!("member not a bulk: {other:?}"),
                        })
                        .collect(),
                    other => panic!("members not an array: {other:?}"),
                };
                (cursor, members)
            }
            other => panic!("SSCAN reply not an array: {other:?}"),
        }
    }

    // ---- Arity. ----

    #[test]
    fn arity_errors() {
        let mut s = test_store();
        assert_eq!(
            err_line(&cmd_sadd(&mut s, 0, NOW, &req(&[b"SADD", b"k"]))),
            "-ERR wrong number of arguments for 'sadd' command"
        );
        assert_eq!(
            err_line(&cmd_smembers(&mut s, 0, NOW, &req(&[b"SMEMBERS"]))),
            "-ERR wrong number of arguments for 'smembers' command"
        );
        assert_eq!(
            err_line(&cmd_smove(&mut s, 0, NOW, &req(&[b"SMOVE", b"a", b"b"]))),
            "-ERR wrong number of arguments for 'smove' command"
        );
    }
}

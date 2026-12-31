// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions (TRANSACTIONS.md) on one shard: WATCH / UNWATCH (per-key dirty-CAS registration), the EXEC
//! transaction runner, and what a refused command means for the open transaction.
//!
//! Redis transactions are not transactions in the rollback sense (ADR-0010, "queue then apply"): `MULTI`
//! opens a per-connection queue, each command after it that could run replies `+QUEUED` rather than
//! executing, and `EXEC` applies the staged batch in order, collecting a per-command reply array. There is
//! NO rollback: a per-command runtime error at EXEC time (WRONGTYPE, a not-an-integer INCR) becomes an Error
//! ELEMENT in the array and the batch continues [multi-exec-no-rollback].

use super::{ServerContext, acl_enforce, acl_resolve_if_stale, ascii_upper, dispatch_inner};
use crate::command_stats::Ran;
use crate::conn::ConnState;
use crate::memory::{admit, room_needed};
use crate::replies::Allowance;
use crate::subcommands::name_of;
use crate::{KeyspaceFn, MemoryFn, RollupFn};
use ironcache_env::Env;
use ironcache_observe::CounterDeltas;
use ironcache_protocol::{ErrorReply, Request, Value};
use ironcache_storage::{ActiveExpiry, Admit, Keyspace, PolicySwap, Store, UnixMillis, Watch};

/// `WATCH key [key ...]` (TRANSACTIONS.md per-key dirty-CAS, PR-10b). Marks each key
/// watched on the connection's accept shard: per key, [`Watch::watch_snapshot`] records
/// the key's current version + present/absent status into a [`WatchEntry`] pushed onto
/// `state.watch`. Replies `+OK`. A key that the client watches already goes on as it is
/// ([`ConnState::new_to_watch`]).
///
/// WATCH inside MULTI is rejected with `-ERR WATCH inside MULTI is not
/// allowed` WITHOUT dirtying the transaction (the txn stays open + clean, so a following
/// EXEC still runs): the queue gate excludes WATCH from queueing, and this arm returns the
/// error when `in_multi`.
///
/// Every key here is on this connection's accept shard: the serve loop sends the keys of other shards
/// there.
pub(crate) fn cmd_watch<S: Store + Watch>(
    state: &mut ConnState,
    store: &mut S,
    now: UnixMillis,
    req: &Request,
) -> Value {
    // WATCH inside MULTI: error, txn left OPEN + CLEAN (no dirty_exec).
    if state.in_multi {
        return Value::error(ErrorReply::watch_inside_multi());
    }
    for key in state.new_to_watch(&req.args[1..]) {
        let entry = store.watch_snapshot(state.db, &key, now);
        state.watch.push(entry);
    }
    Value::ok()
}

/// `UNWATCH` (TRANSACTIONS.md, PR-10b). Flushes the connection's watch set: deregister
/// every snapshot from the store ([`Watch::unwatch`]), then clear the connection-side
/// list. Always replies `+OK` (UNWATCH never errors; an empty watch set is a clean
/// no-op).
///
/// UNWATCH is a NORMAL command (NOT control-flow): inside MULTI it QUEUES like any other
/// and is REPLAYED at EXEC, where it runs as a no-op-ish (the dirty-CAS already cleared
/// the watches at EXEC entry, so `state.watch` is already empty). Outside MULTI it runs
/// here directly. Either way it just clears whatever watch set is present.
pub(crate) fn cmd_unwatch<S: Watch>(state: &mut ConnState, store: &mut S) -> Value {
    store.unwatch(&state.watch);
    state.clear_watch();
    Value::ok()
}

/// End the transaction of the client, if it has one, and its watches, whether it has run or not. This shard
/// forgets them right away. The serve loop tells the others about theirs.
pub(crate) fn end_transaction<S: Watch>(state: &mut ConnState, store: &mut S) {
    store.unwatch(&state.watch);
    state.clear_watch();
    state.clear_txn();
}

/// Refuse the command `cmd` because of `error`, before it has begun. Returns the reply.
///
/// Inside a `MULTI` the client has to learn at `EXEC` that part of its transaction is missing. And an `EXEC`
/// that is refused itself ends the transaction, as in Redis. The client thinks so too: it would be surprised
/// to get `QUEUED` for whatever it sends next.
#[must_use]
pub fn refuse<S: Watch>(
    state: &mut ConnState,
    store: &mut S,
    cmd: &[u8],
    error: ErrorReply,
) -> Value {
    if cmd == b"EXEC" {
        end_transaction(state, store);
        return Value::error(ErrorReply::exec_abort_because(&error));
    }
    state.dirty_exec |= state.in_multi;
    Value::error(error)
}

/// Why the user of the connection may not run `req`, a command that `EXEC` is about to run, if that is
/// so. It was allowed when it was queued, but their rights may have changed since.
///
/// `user_is_gone` is what [`acl_resolve_if_stale`] found out at the start of the `EXEC`.
#[must_use]
pub fn exec_denies(
    state: &ConnState,
    user_is_gone: bool,
    cmd_upper: &[u8],
    req: &Request,
) -> Option<ErrorReply> {
    if user_is_gone {
        let name = name_of(cmd_upper, req);
        return Some(ErrorReply::noperm_command(&state.acl_user_name, &name));
    }
    acl_enforce(state.acl_user.as_deref(), cmd_upper, req)
}

/// Run `EXEC` (TRANSACTIONS.md "queue then apply", PR-10a). Decides the three Redis
/// outcomes and, on the apply path, REPLAYS each queued command against the SAME
/// already-borrowed store/env by calling [`dispatch_inner`] per command (the
/// re-entrancy the dispatch split exists for):
/// - NOT in a transaction -> `-ERR EXEC without MULTI`;
/// - in a transaction but DIRTIED (a queue-time error) -> `-EXECABORT ...`, drop the
///   queue, exit MULTI, apply nothing;
/// - otherwise -> run every queued command in order, collect each reply into an array
///   element, and return the array (an empty MULTI;EXEC is an empty array `*0`). There
///   is NO rollback: a per-command runtime error (WRONGTYPE, not-an-integer) is an Error
///   element and the batch continues.
///
/// Over `maxmemory`, a transaction with a command that adds data is refused as a whole
/// ([`admit`]). Once it is let in, none of its commands is refused for lack of memory.
///
/// If the replies are more than the client may leave unread, all commands run, but it does not get
/// any reply ([`Allowance`]).
///
/// Every key is on this connection's accept shard: a transaction that needs other shards is run by the
/// serve loop. So nothing gets in between, and no lock is needed.
///
/// Determinism (ADR-0003): the whole batch reuses the SINGLE `now` the serve loop read
/// once for this EXEC command, so a replay reaps/expires identically. How long each command
/// takes is measured with the other clock, and only counted ([`ConnState::ran`]). Exiting the
/// transaction clears the queue in all three branches.
#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_transaction<
    E: Env,
    S: Store + Admit + ActiveExpiry + Keyspace + PolicySwap + Watch,
>(
    ctx: &ServerContext,
    state: &mut ConnState,
    env: &mut E,
    store: &mut S,
    now: UnixMillis,
    rollup: RollupFn<'_>,
    keyspace: KeyspaceFn<'_>,
    mem: MemoryFn<'_>,
    deltas: &mut CounterDeltas,
) -> Value {
    if !state.in_multi {
        return Value::error(ErrorReply::exec_without_multi());
    }
    if state.dirty_exec {
        // A queue-time error dirtied the batch: refuse the whole thing and apply
        // nothing. EXEC clears the WATCH set on EVERY exit path (TRANSACTIONS.md, PR-10b),
        // the EXECABORT path included.
        end_transaction(state, store);
        return Value::error(ErrorReply::exec_abort());
    }
    // This comes before the check of the watched keys, as in Redis: they may be evicted here.
    if ctx.maxmemory() > 0 {
        let queued = state.queued.iter();
        let room = queued.map(|q| room_needed(&ascii_upper(q.command()), q));
        if let Err(oom) = admit(ctx, store, now, room.sum(), deltas) {
            return refuse(state, store, b"EXEC", oom);
        }
    }
    // WATCH dirty-CAS check (TRANSACTIONS.md per-key dirty-CAS, PR-10b), BEFORE running
    // the batch. If ANY watched key was modified between WATCH and now (its version moved,
    // or its present/absent status changed), the optimistic lock failed: EXEC ABORTS,
    // returning a NULL ARRAY (`Value::Array(None)`, which the encoder renders as RESP2
    // `*-1` / RESP3 `_`) and applying NOTHING. NOTE this is the null ARRAY, not the null
    // bulk (`Value::Null` -> RESP2 `$-1`): Redis's abort reply is `addReply(c,
    // shared.nullarray[...])` (src/multi.c execCommand). The watches are deregistered +
    // cleared (EXEC always clears watches) and the transaction exits. The check is
    // O(watched keys), each a version compare + a present/absent probe.
    if state.watch.iter().any(|e| store.watch_is_dirty(e, now)) {
        end_transaction(state, store);
        return Value::Array(None);
    }
    // Take the queue OUT of `state` so we can pass `&mut state` to `dispatch_inner` per
    // command without aliasing `state.queued`. Exit the transaction NOW (before running)
    // so a queued RESET/MULTI/etc. sees a clean post-EXEC connection state, matching
    // Redis (EXEC ends the transaction, then runs the batch).
    //
    // The CAS passed: the watches have served their purpose. They end here too, so the
    // batch's own writes do not re-trigger a watch and a queued UNWATCH at EXEC is a
    // clean no-op against an already-empty set.
    let queued = std::mem::take(&mut state.queued);
    end_transaction(state, store);
    // F1 (live revocation, EXEC sub-case): bring the connection's cached ACL identity up to date
    // BEFORE replaying the batch, then RE-CHECK ACL per queued command below. This closes the race
    // where an EXTERNAL `ACL SETUSER` / `DELUSER` revokes a permission BETWEEN `MULTI` and `EXEC`:
    // the commands were queued under the OLD permissions, but Redis re-checks ACL at EXEC time
    // (per queued command), so a now-forbidden command must be denied at replay. `deauthed` is
    // `true` when the connection's user was DELUSER'd mid-transaction: every queued command is then
    // denied (the identity is gone). The HOT PATH (no mutation since MULTI opened) is the same one
    // relaxed load + compare as the router, so a transaction that ran with no concurrent ACL change
    // pays nothing here.
    let deauthed = !acl_resolve_if_stale(ctx, state);
    let allowance = Allowance::of(ctx);
    let mut replies = Vec::with_capacity(queued.len());
    let mut begin = env.now();
    for q in queued {
        // Re-derive the uppercased token per queued command (cheap; the request was
        // validated at queue time). Reuse the SAME borrowed store/env + `now`:
        // no re-borrow of the thread-locals, no double-borrow. Counter deltas
        // ACCUMULATE across the batch (they use `+=`).
        let qcmd = ascii_upper(q.command());
        // F1: per-queued-command ACL re-check at EXEC. When the user was DELUSER'd mid-txn, deny
        // every command (NOPERM on the now-nonexistent identity); otherwise run the same
        // `acl_enforce` the router runs for a live command, so a permission revoked between MULTI
        // and EXEC denies the affected command (the rest of the batch still runs, Redis parity).
        let reply = if let Some(deny) = exec_denies(state, deauthed, &qcmd, &q) {
            Value::error(deny)
        } else {
            dispatch_inner(
                ctx, state, env, store, now, rollup, keyspace, mem, deltas, &q, &qcmd,
            )
        };
        let end = env.now();
        let took = end.saturating_duration_since(begin);
        begin = end;
        // A `HELLO` counts for its own reply, too.
        let (reply, ran) = Ran::new(ctx, q, reply, took, &allowance, state.proto);
        replies.push(reply);
        state.ran.push(ran);
    }
    allowance.reply_to_exec(state, replies)
}

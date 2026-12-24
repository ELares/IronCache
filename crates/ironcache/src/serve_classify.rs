// SPDX-License-Identifier: MIT OR Apache-2.0
//! Routing/dispatch CLASSIFICATION predicates split out of `serve.rs` (#625): the small, pure
//! command-shape gates the serve router consults to pick a route (the subscribe family, the multi-key
//! and spanning-combine fan-out families, the spanning-MOVE reject), plus the replies to an internal
//! verb and to a command that does not work across shards. Leaf helpers with no serve state beyond the
//! reply-encoder shim.

use super::{ShardState, encode_into};
use ironcache_protocol::ErrorReply;
use ironcache_server::{ConnState, Request};
use std::cell::RefCell;
use std::rc::Rc;

/// Whether `cmd_upper` starts or ends a subscription (SERVER_PUSH.md #20).
///
/// Their confirmations are pushes, one for each channel, and not a reply. So they cannot be queued in a
/// `MULTI`: there is no place for them among the replies of the `EXEC`.
pub(crate) fn is_subscribe_command(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"SUBSCRIBE"
            | b"UNSUBSCRIBE"
            | b"PSUBSCRIBE"
            | b"PUNSUBSCRIBE"
            // Sharded Pub/Sub (#410).
            | b"SSUBSCRIBE"
            | b"SUNSUBSCRIBE"
    )
}

/// Whether `cmd_upper` is one of the SIX multi-key DATA commands the coordinator fans out
/// across shards when its keys SPAN shards (COORDINATOR.md #107, Stage 2a): MGET, MSET,
/// DEL, EXISTS, UNLINK, TOUCH. Every OTHER spanning multi-key command (SINTER*/SUNION*/
/// SDIFF*/ZUNION*/ZINTER*/ZDIFF*/BITOP/PFCOUNT/PFMERGE spanning, RENAME/RENAMENX/COPY/MOVE/
/// SMOVE/LMOVE/RPOPLPUSH) is DEFERRED (Stage 2b/2c) and stays on the home sync fall-through;
/// MSETNX is DEFERRED to Stage 3 (it needs cross-shard atomicity), so it is NOT here. This
/// list is the single gate the serve loop and [`crate::multikey::fan_out_multikey`]'s match
/// agree on.
pub(crate) fn is_fan_out_multikey(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"MGET" | b"MSET" | b"DEL" | b"EXISTS" | b"UNLINK" | b"TOUCH"
    )
}

/// Reply the standard unknown-command error for a CLIENT-issued INTERNAL verb (the
/// coordinator's `__ICSTORESET`, COORDINATOR.md #107 Stage 2b). The verb is in the command
/// registry so the coordinator's internal path can dispatch it, but a client must never reach
/// it: this renders the SAME `-ERR unknown command ...` reply the dispatch `_ =>` arm renders
/// for a genuinely unknown token (name + leading args, single-quoted), and bumps
/// commands_processed like every other reply path so the rejection still counts.
pub(crate) fn reject_internal_verb(
    conn: &ConnState,
    state_rc: &Rc<RefCell<ShardState>>,
    request: &Request,
    out: &mut Vec<u8>,
) {
    state_rc.borrow_mut().counters.on_command();
    let name = String::from_utf8_lossy(request.command()).into_owned();
    let rest: Vec<&[u8]> = request.args[1..].iter().map(bytes::Bytes::as_ref).collect();
    encode_into(
        out,
        &ironcache_server::Value::error(ironcache_protocol::ErrorReply::unknown_command(
            &name, &rest,
        )),
        conn.proto,
    );
}

/// Whether `cmd_upper` is one of the set-algebra OR sorted-set-algebra commands the
/// coordinator GATHERS + (shared) COMBINES + STOREs across shards when its keys SPAN shards
/// (COORDINATOR.md #107, Stage 2b-1 + 2b-2). This is the single gate the serve loop uses to
/// route to the spanning-combine path; [`is_fan_out_spanning_zset`] then splits the zset
/// subset (dispatched to [`crate::spanning_combine::fan_out_zset`]) from the set subset
/// (dispatched to [`crate::spanning_combine::fan_out_set`]).
///
/// Set forms (Stage 2b-1): SINTER, SUNION, SDIFF, SINTERCARD (read) + SINTERSTORE,
/// SUNIONSTORE, SDIFFSTORE (store). Zset forms (Stage 2b-2): ZUNION, ZINTER, ZDIFF,
/// ZINTERCARD (read) + ZUNIONSTORE, ZINTERSTORE, ZDIFFSTORE (store) + ZRANGESTORE (a 2-key
/// copy-range). BITOP + HyperLogLog forms (Stage 2b-3): BITOP (write), PFCOUNT (read),
/// PFMERGE (write). Every OTHER spanning multi-key command (RENAME/COPY/MOVE/SMOVE/LMOVE/
/// RPOPLPUSH) stays on the home sync fall-through (deferred). The command set is DISJOINT
/// from [`is_fan_out_multikey`]'s, so the fan-out branches are mutually exclusive.
pub(crate) fn is_fan_out_spanning_combine(cmd_upper: &[u8]) -> bool {
    is_fan_out_spanning_zset(cmd_upper)
        || matches!(
            cmd_upper,
            b"SINTER"
                | b"SUNION"
                | b"SDIFF"
                | b"SINTERCARD"
                | b"SINTERSTORE"
                | b"SUNIONSTORE"
                | b"SDIFFSTORE"
                | b"BITOP"
                | b"PFCOUNT"
                | b"PFMERGE"
        )
}

/// Whether `cmd_upper` is one of the EIGHT sorted-set-algebra commands the coordinator gathers,
/// (shared) combines, and stores across shards (COORDINATOR.md #107, Stage 2b-2). The read
/// forms are ZUNION, ZINTER, ZDIFF, ZINTERCARD; the store forms are ZUNIONSTORE, ZINTERSTORE,
/// ZDIFFSTORE, and ZRANGESTORE (a 2-key copy-range). This splits the zset subset of
/// [`is_fan_out_spanning_combine`] so the serve loop dispatches it to
/// [`crate::spanning_combine::fan_out_zset`] (the set subset goes to `fan_out_set`).
pub(crate) fn is_fan_out_spanning_zset(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"ZUNION"
            | b"ZINTER"
            | b"ZDIFF"
            | b"ZINTERCARD"
            | b"ZUNIONSTORE"
            | b"ZINTERSTORE"
            | b"ZDIFFSTORE"
            | b"ZRANGESTORE"
    )
}

/// Whether `cmd_upper` is one of the THREE element-move commands the coordinator applies
/// ATOMICALLY across the two owner shards when its keys span shards (COORDINATOR.md #107, the
/// PROD-9 cross-shard atomicity slice): SMOVE (set member move), LMOVE / RPOPLPUSH (list
/// element move). The serve loop dispatches a spanning invocation of these to
/// [`crate::spanning_move::fan_out_spanning_move`] (the gather-validate-then-commit), ending
/// the prior SILENT home-subset partial-apply. A co-located invocation routes via Stage 1
/// (the single-shard handler), unchanged. The set is DISJOINT from [`is_fan_out_multikey`] /
/// [`is_fan_out_spanning_combine`] / [`is_spanning_move_reject`], so the branches are mutually
/// exclusive.
pub(crate) fn is_fan_out_spanning_move(cmd_upper: &[u8]) -> bool {
    matches!(cmd_upper, b"SMOVE" | b"LMOVE" | b"RPOPLPUSH")
}

/// Whether `cmd_upper` is a spanning multi-key command this slice REJECTS LOUDLY (rather than
/// silently home-subset partial-apply) when its keys span internal shards (COORDINATOR.md
/// #107). These need more than a two-hop element move: RENAME / RENAMENX / COPY transfer an
/// ARBITRARY-typed value object intact (no cross-shard serialize/restore primitive exists
/// yet -- `Keyspace::move_object` is same-shard only by design); LMPOP / ZMPOP are
/// first-non-empty multi-key pops; SORT ... STORE writes a sorted projection. A spanning
/// invocation is rejected with a clear, descriptive error naming the co-location (hash-tag)
/// remedy (see [`unsupported_across_shards`]): correct, or explicitly refused, never silently
/// wrong. NOTE: SORT is
/// only rejected when it carries a STORE dest on a DIFFERENT owner than the source (the gate
/// caller checks `owner_shard_set == None`, which a SORT without STORE -- one key -- never
/// triggers). The set is DISJOINT from the fan-out predicates.
///
/// MSETEX (#412) joins this set: it is an ATOMIC all-or-nothing multi-key set (the NX/XX gate
/// must see every key before any write, and a shared TTL applies to all), so a naive per-shard
/// fan-out (like MSET) would break the gate's atomicity. A spanning MSETEX is therefore
/// rejected loudly rather than partial-applied; the cross-shard atomic MSETEX (the gather-then
/// -conditional-fan-out that `spanning_msetnx` does for MSETNX) is a deferred follow-up. On a
/// single-node deployment (every key home-owned) MSETEX never spans, so this never fires there.
pub(crate) fn is_spanning_move_reject(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"RENAME" | b"RENAMENX" | b"COPY" | b"LMPOP" | b"ZMPOP" | b"SORT" | b"MSETEX"
    )
}

/// The error for a SHARD-SPANNING invocation of a multi-key command that cannot be applied across shards
/// (RENAME/RENAMENX/COPY/LMPOP/ZMPOP/SORT...STORE), a clear LOUD one rather than letting it SILENTLY
/// operate on only the home subset (the cardinal safety bug). It names the co-location (hash-tag) remedy
/// so a client can make the command single-shard. This is a plain `ERR` (not `-CROSSSLOT`): IronCache
/// presents as a SINGLE NODE. With `shards == 1` every key is home-owned, so this never happens.
pub(crate) fn unsupported_across_shards(cmd_upper: &[u8]) -> ErrorReply {
    let name = String::from_utf8_lossy(cmd_upper);
    ErrorReply::err(format!(
        "{name} across internal shards is not supported yet; \
         use a hash tag so the keys co-locate on one shard \
         (e.g. {{tag}}key1 {{tag}}key2)"
    ))
}

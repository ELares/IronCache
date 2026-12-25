// SPDX-License-Identifier: MIT OR Apache-2.0
//! ACL / pre-auth command gating split out of `dispatch.rs` (#625): the pre-auth allow-list, the
//! stale-ACL refresh, and the per-command ACL enforcement. These are the security boundary the
//! dispatch engine + the serve-layer router both consult.

use super::{ServerContext, ascii_upper};
use crate::conn::ConnState;
use crate::subcommands::{name_of, subcommands_of};
use ironcache_protocol::{ErrorReply, Request};

/// The PRE-AUTH ALLOW-LIST (Redis: `HELLO`, `AUTH`, `QUIT`, `RESET`). With `requirepass`
/// configured, a connection that has NOT yet authenticated may run ONLY these commands;
/// every other command (data, admin, whole-keyspace, CLUSTER mutators, persistence,
/// SHUTDOWN, the cross-shard fan-outs) is `-NOAUTH`. This is the SINGLE SOURCE OF TRUTH
/// for that allow-list. `cmd` MUST be the uppercased command token (the only form the callers hold).
///
/// Keep this list IDENTICAL to Redis (`ACLCheckAllPerm` allow-set: HELLO/AUTH/RESET +
/// QUIT, which is connection teardown): do NOT add or remove a command here without a
/// deliberate parity change -- it is the security boundary.
#[inline]
#[must_use]
pub(crate) fn command_allowed_pre_auth(cmd: &[u8]) -> bool {
    matches!(cmd, b"AUTH" | b"HELLO" | b"QUIT" | b"RESET")
}

/// Whether the client has to log in first. Until then it may not do much, nor send much.
#[inline]
#[must_use]
pub fn is_logged_out(ctx: &ServerContext, conn: &ConnState) -> bool {
    // Without a password to ask for this is one relaxed load.
    ctx.requires_auth() && !conn.authenticated
}

/// Whether the client has to log in before it may run `cmd`.
#[inline]
#[must_use]
pub fn must_log_in(ctx: &ServerContext, conn: &ConnState, cmd: &[u8]) -> bool {
    is_logged_out(ctx, conn) && !command_allowed_pre_auth(cmd)
}

/// LIVE-REVOCATION RE-RESOLVE (F1): bring a connection's cached ACL identity up to date with the
/// registry when a mutation has happened SINCE the identity was cached, run ONCE per command at
/// the router chokepoint right BEFORE [`acl_enforce`]. This is what makes a mid-session `ACL
/// SETUSER app -@all` / `ACL DELUSER app` (or an `ACL SETUSER default ...` narrowing the implicit
/// default) take effect on the offending connection's VERY NEXT command, instead of being fail-open
/// until that client re-AUTHs or disconnects (the F1 finding; Redis revokes live).
///
/// ## Hot path: one relaxed load + integer compare
///
/// The COMMON case is no mutation since the connection cached its user: the live registry
/// `generation` equals `conn.acl_user_gen`, so this returns `true` after ONE relaxed atomic load
/// and an integer compare -- no lock, no allocation, byte-identical on the no-ACL path (where the
/// generation never moves at all). Only when the generation MOVED (rare: an `ACL` admin verb ran)
/// does it take the registry lock to re-resolve the connection's user by `acl_user_name`:
/// - user still present -> refresh `conn.acl_user` (`None` when all-permissive, so a back-to-
///   permissive default re-collapses to the byte-identical fast path; `Some` when narrowed, so a
///   fresh restriction is picked up) and update `conn.acl_user_gen`; returns `true`.
/// - user DELETED (`ACL DELUSER`) -> DEAUTHENTICATE the connection (clear `authenticated` + drop
///   the cached user back to the implicit default and reset the name) so its next command hits the
///   NOAUTH gate, and return `false` so the caller CLOSES it -- mirroring Redis, which kills a
///   deleted user's clients. Closing (vs silently reverting to the all-permissive default) is the
///   safe choice: a no-requirepass deployment would otherwise leave the connection running as the
///   permissive default after its narrowed user was deleted. A connection that waits for something, be
///   it only for its next command, looks here as well when users change, so it is closed at once.
///
/// Returns `true` when the connection remains a valid identity (possibly refreshed), `false` when it
/// has to be closed: it was deauthenticated, or its user lost a channel it is subscribed to (Redis
/// disconnects such a client too; it would go on receiving messages otherwise). `conn.should_close`
/// is then set as well, for a caller that still has a reply to send.
#[must_use]
pub fn acl_resolve_if_stale(ctx: &ServerContext, conn: &mut ConnState) -> bool {
    // HOT PATH: one relaxed load + compare. Unchanged generation -> nothing to do.
    if ctx.acl.generation() == conn.acl_user_gen {
        return true;
    }
    let stays = acl_resolve(ctx, conn) && conn.may_stay_subscribed();
    conn.should_close |= !stays;
    stays
}

/// Look up the rights of the user the connection is logged in as. Returns `false` when that user no
/// longer exists; the connection is then logged out.
#[must_use]
pub(crate) fn acl_resolve(ctx: &ServerContext, conn: &mut ConnState) -> bool {
    match ctx
        .acl
        .resolve_if_stale(&conn.acl_user_name, conn.acl_user_gen)
    {
        crate::acl::AclResolution::Refresh { user, generation } => {
            conn.acl_user = user;
            conn.acl_user_gen = generation;
            true
        }
        crate::acl::AclResolution::Deauth => {
            conn.log_out(ctx.requires_auth());
            false
        }
    }
}

/// THE PER-COMMAND ACL ENFORCEMENT CHECK (#106). Given the connection's cached ACL identity
/// (`acl_user`, `None` == the implicit all-permissive default), the command token, and the
/// parsed request, decide whether the user may run it. Returns `None` when ALLOWED and
/// `Some(ErrorReply)` (a `-NOPERM`) when DENIED. This is the value the ACL engine adds: it is
/// wired at the router chokepoint right after the existing NOAUTH gate, so it covers EVERY
/// command path (home, cross-shard, whole-keyspace, pubsub, MULTI-queue, CLUSTER mutators).
///
/// ## Hot-path discipline (cheap)
///
/// The COMMON case is the no-ACL deployment: the connection is the implicit default
/// (`acl_user == None`), so this returns `None` after a single test, without an allocation. Only
/// an ACL-governed connection (a narrowed `Some(user)`) pays for the checks:
/// 1. the COMMAND test: the user's compiled command-rule replay (`can_run_command`, O(rules)).
/// 2. the CHANNEL test: ONLY for a pub/sub command, over its channel args.
/// 3. the KEY test: ONLY for a command that names keys, a glob match over its FEW key args
///    (extracted via the #89 command-spec key spec) against the user's key patterns.
///
/// The pre-auth allow-list commands (AUTH/HELLO/QUIT/RESET) are NEVER denied here (they ran
/// before the user was even resolved); they are short-circuited by `acl_user == None` for the
/// default and explicitly exempted for a narrowed user so a locked-down user can still AUTH /
/// switch users / RESET (Redis: these are always permitted).
#[must_use]
pub fn acl_enforce(
    acl_user: Option<&crate::acl::User>,
    cmd_upper: &[u8],
    req: &Request,
) -> Option<ErrorReply> {
    // FAST GATE: a connection with no cached narrowed user is the implicit all-permissive default and
    // is never denied (the `?` returns `None` == ALLOWED). Whoever has narrowed rights is held to them,
    // also at the moment when the registry has just lost its last narrowed user.
    let user = acl_user?;

    // The connection-control / handshake commands are ALWAYS allowed (Redis: a user can
    // always AUTH/HELLO/QUIT/RESET regardless of command perms, so it can re-authenticate or
    // disconnect). This mirrors the pre-auth allow-list.
    if command_allowed_pre_auth(cmd_upper) {
        return None;
    }

    // (a) COMMAND permission. If the command has subcommands, the one that is asked for decides: whoever
    // is not in @dangerous may ask for CLUSTER SLOTS, but not for CLUSTER ADDSLOTS.
    let sub = match req.args.get(1) {
        Some(word) if !subcommands_of(cmd_upper).is_empty() => Some(ascii_upper(word)),
        _ => None,
    };
    if !user.can_run_command_sub(cmd_upper, sub.as_deref()) {
        let name = name_of(cmd_upper, req);
        return Some(ErrorReply::noperm_command(&user.name, &name));
    }

    // (b) CHANNEL permission. Leaving a channel needs none, as in Redis.
    if !user.channels.is_allchannels() {
        let allowed = match cmd_upper {
            b"SUBSCRIBE" | b"SSUBSCRIBE" => {
                req.args.iter().skip(1).all(|c| user.can_access_channel(c))
            }
            b"PSUBSCRIBE" => req
                .args
                .iter()
                .skip(1)
                .all(|p| user.can_access_channel_pattern(p)),
            // args[2] is the message.
            b"PUBLISH" | b"SPUBLISH" => req.args.get(1).is_none_or(|c| user.can_access_channel(c)),
            _ => true,
        };
        if !allowed {
            return Some(ErrorReply::noperm_channel());
        }
    }

    // (c) KEY permission: EVERY key the command names has to match one of the user's patterns. The
    // command table says which arguments are keys, also for commands that are not routed by them (the
    // blocking pops, WATCH, MEMORY USAGE). A command that works on the whole keyspace names no key;
    // it is governed by its COMMAND permission alone (@keyspace / @dangerous), exactly like Redis.
    if !user.keys.is_allkeys() {
        // SORT's BY and GET patterns read keys that only show up while it runs, so nothing here can
        // check them. Like Redis, allow them only to a user who may read every key.
        if matches!(cmd_upper, b"SORT" | b"SORT_RO") && crate::sort_reads_unnamed_keys(req) {
            return Some(ErrorReply::noperm_key());
        }
        let allowed = match crate::route::command_keys(cmd_upper, req) {
            crate::route::KeySpec::None => true,
            crate::route::KeySpec::One(key) => user.can_access_key(key),
            crate::route::KeySpec::Many(keys) => keys.iter().all(|key| user.can_access_key(key)),
        };
        if !allowed {
            return Some(ErrorReply::noperm_key());
        }
    }

    None
}

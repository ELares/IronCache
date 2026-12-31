// SPDX-License-Identifier: MIT OR Apache-2.0
//! What there is to do about a command once it is over ([`record_command`]): it is counted for `INFO` and
//! `/metrics`, its time and its bytes go to its keys (`HOTKEYS`), and if it was slow it is logged (`SLOWLOG`,
//! `LATENCY`).

use super::{HomeShard, ShardState, ascii_upper, is_subscribe_command};
use ironcache_env::{Clock, SystemEnv};
use ironcache_protocol::ErrorReply;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ConnState, Outcome, Ran, Request, command_number};
use std::cell::RefCell;
use std::rc::Rc;

/// A command of `conn` is over: count it, and log it if it was slow. Every command counts exactly once, wherever it has run,
/// and whether it came alone or in a transaction ([`record_transaction`]). Returns its number, for
/// [`ConnState::last_command`].
///
/// It took `elapsed_us` microseconds, which are measured once for all of this, and its reply has `reply_bytes`. When it
/// began, `slow_threshold` was the limit of the slow log ([`record_slow_command`]). There is none if this is negative.
pub(crate) fn record_command(
    home: HomeShard<'_>,
    conn: &ConnState,
    request: &Request,
    outcome: Outcome,
    elapsed_us: u64,
    reply_bytes: u64,
    slow_threshold: i64,
) -> usize {
    let ran = Ran {
        number: command_number(&ascii_upper(request.command()), request),
        elapsed_us,
        outcome,
        slow_threshold,
        reply_bytes,
        request: None,
    };
    record(home, conn, &ran, Some(request));
    ran.number
}

/// The commands of a transaction have run ([`ConnState::ran`]). From now on each of them is a command like any other.
pub(crate) fn record_transaction(home: HomeShard<'_>, conn: &mut ConnState) {
    for ran in std::mem::take(&mut conn.ran) {
        record(home, conn, &ran, ran.request.as_ref());
    }
}

/// `request` is only missing if nobody would look at it.
fn record(home: HomeShard<'_>, conn: &ConnState, ran: &Ran, request: Option<&Request>) {
    let HomeShard {
        ctx, env, state_rc, ..
    } = home;
    if !count_command(state_rc, ran) {
        return; // It has not run, so nothing was slow, and no key was used.
    }
    // The gate is ONE relaxed atomic load, so the default (no session) path never reaches the recorder.
    if ctx.hotkeys.is_active() {
        if let Some(request) = request {
            record_hotkeys(ctx, env, request, ran.elapsed_us, ran.reply_bytes);
        }
    }
    if ran.slow_threshold >= 0 {
        record_slow_command(ctx, env, conn, request, ran.elapsed_us, ran.slow_threshold);
    }
}

/// Whether `reply` says that a command is queued now. It is counted when it runs, if it ever does.
pub(crate) fn is_queued(conn: &ConnState, reply: &[u8]) -> bool {
    conn.in_multi && reply == b"+QUEUED\r\n"
}

/// Count a command for `INFO` and `/metrics` (#413, #546), on the shard of its connection. They add up what the shards
/// have. A few relaxed atomic adds, no lock and no allocation.
///
/// Like in Redis, what was refused is only counted as that: it is none of the commands that were processed, and its time
/// is nobody's latency. Returns whether the command has run.
fn count_command(state_rc: &Rc<RefCell<ShardState>>, ran: &Ran) -> bool {
    let counters = &state_rc.borrow().counters;
    if let Outcome::Failed(code) | Outcome::Refused(code) = ran.outcome {
        counters.on_error(code as usize);
    }
    let failed = match ran.outcome {
        // What does not exist has no name to be counted under. It is refused, too, but a web request gets no reply that
        // says so.
        _ if ran.number == 0 => return false,
        Outcome::Refused(_) => {
            counters.on_command_refused(ran.number);
            return false;
        }
        Outcome::Failed(_) => true,
        Outcome::Worked => false,
    };
    counters.on_command();
    counters.observe_latency(ran.elapsed_us);
    counters.on_command_stat(ran.number, ran.elapsed_us, failed);
    true
}

/// A command has run that this node began in the role `wrote_as` ([`super::RoutePlan::writes_as`]). Unless `reply` is an
/// error, something is written. If there is a reply, the client is about to hear of that.
///
/// Of several roles, the first one counts until the client has heard of it. The commands of a pipeline that run on
/// different shards may have run in another order than their replies are in.
pub(crate) fn note_write(conn: &mut ConnState, wrote_as: Option<u64>, reply: &[u8]) {
    let first = reply.first();
    if first == Some(&b'-') {
        return;
    }
    conn.last_wrote_as = wrote_as.or(conn.last_wrote_as);
    if first.is_some() {
        conn.wrote_as = conn.wrote_as.into_iter().chain(wrote_as).min();
    }
}

/// Count an error that a client is sent for another reason than a command that has just run.
pub(crate) fn count_error(state_rc: &Rc<RefCell<ShardState>>, error: &ErrorReply) {
    let kind = error.code() as usize;
    state_rc.borrow().counters.on_error(kind);
}

/// Whether the client does not want the reply to `request`, which is `reply` (`CLIENT REPLY`). This has to be
/// asked once after each command, and after the hooks that look at the reply.
///
/// The confirmations of `SUBSCRIBE` and its relatives are no replies but messages, which a client always
/// gets.
pub(crate) fn hides_reply(conn: &mut ConnState, request: &Request, reply: &[u8]) -> bool {
    let is_confirmation =
        || reply.first() != Some(&b'-') && is_subscribe_command(&ascii_upper(request.command()));
    conn.hides_reply() && !is_confirmation()
}

/// Attribute what a command has used to its keys, while somebody wants to know that (`HOTKEYS`, #428): the time that it
/// took, and the bytes of the command and of its reply. One without a key (`PING`, `HOTKEYS` itself) only counts for the
/// totals of the session. An `EXEC` does not count at all, since its commands do ([`record_transaction`]).
fn record_hotkeys(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    request: &Request,
    cmd_elapsed_us: u64,
    reply_bytes: u64,
) {
    let cmd_upper = ascii_upper(request.command());
    if cmd_upper == b"EXEC" {
        return;
    }
    let req_bytes: u64 = request.args.iter().map(|a| a.len() as u64).sum();
    let net_bytes = req_bytes.saturating_add(reply_bytes);
    let now_ms = env.borrow().now_unix_millis();
    let keys: Vec<&[u8]> = match ironcache_server::command_keys(&cmd_upper, request) {
        ironcache_server::KeySpec::One(k) => vec![k],
        ironcache_server::KeySpec::Many(ks) => ks,
        ironcache_server::KeySpec::None => Vec::new(),
    };
    ctx.hotkeys.record(&keys, cmd_elapsed_us, net_bytes, now_ms);
}

/// Record a command that took `elapsed_us` microseconds into the SLOWLOG ring if that is as long as
/// `threshold_micros` or more, and as the LATENCY `command` event if it is a meaningful spike (PROD-7).
///
/// Every command that has run gets here unless there is no SLOWLOG (then the caller does not ask). So a quick one costs
/// two comparisons: the caller has measured the time already, for INFO COMMANDSTATS, and nobody needs the date.
/// The locks of the ring and the monitor are only taken for a command that really was slow (rare).
///
/// The args + this connection's addr/name are copied into the entry (capped by the ring builder). As in Redis an `EXEC`
/// gets none. That would not say what was slow, and each of its commands can have one ([`record_transaction`]).
///
/// Whoever did not keep the `request` knows that it was not slow ([`Ran::request`]).
pub(super) fn record_slow_command(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    request: Option<&Request>,
    elapsed_us: u64,
    threshold_micros: i64,
) {
    // `0` logs everything; a positive value logs only commands at/above it.
    let is_slow = elapsed_us >= u64::try_from(threshold_micros).unwrap_or(0);
    // The fixed floor of the always-tracked event; subsystem events are a follow-up.
    let is_spike = elapsed_us >= ironcache_observe::LATENCY_COMMAND_FLOOR_MICROS;
    if !(is_slow || is_spike) {
        return;
    }
    let unix_secs = env.borrow().now_unix_millis() / 1000;
    let logged = |request: &&Request| is_slow && !request.command().eq_ignore_ascii_case(b"EXEC");
    if let Some(request) = request.filter(logged) {
        let raw_args: Vec<Vec<u8>> = request.args.iter().map(|a| a.to_vec()).collect();
        // SECRET-LEAK FIX: SLOWLOG entries are readable by any @admin via `SLOWLOG GET`, and with
        // `slowlog-log-slower-than 0` EVERY command (including auth) is logged. Redact the secret
        // args of auth/password-setting commands BEFORE they enter the ring, so a password never
        // sits in the slow log in cleartext (Redis applies the same per-command sensitive-arg rule).
        let cmd_upper = ascii_upper(request.command());
        let raw_args = redact_args_for_slowlog(&cmd_upper, raw_args);
        ctx.slowlog.record(
            unix_secs,
            elapsed_us,
            &raw_args,
            conn.client.addr.clone(),
            conn.client.names().name.clone(),
        );
    }
    if is_spike {
        ctx.latency.record("command", unix_secs, elapsed_us / 1000);
    }
}

/// The placeholder a redacted SLOWLOG argument is replaced with (Redis convention).
const SLOWLOG_REDACTED: &[u8] = b"(redacted)";

/// Redact the secret arguments of `args` (the verbatim request, `args[0]` = command) for a
/// SLOWLOG entry, based on the UPPERCASED command `cmd_upper`. Returns the (possibly rewritten)
/// argument vector; non-sensitive commands are returned UNCHANGED.
///
/// This runs ONLY inside [`record_slow_command`], i.e. only for a command already deemed slow,
/// so it is off the hot path. It mirrors the Redis per-command sensitive-arg rule:
/// - `AUTH`: every arg after the verb is the credential (`AUTH pass` or `AUTH user pass`); redact
///   all of them. (Redis only redacts the password; redacting every post-verb arg is a strict
///   superset that can never leak the password and never reveals a username either.)
/// - `HELLO`: redact the two args following an `AUTH` token (the username and password).
/// - `CONFIG SET`: when the parameter (arg2, case-insensitive) is `requirepass` or `masterauth`,
///   redact its value (arg3).
/// - `ACL SETUSER`/`DELUSER`/`GETUSER`: redact the user's name and all rules, as Redis does. A
///   password that is typed without its `>` is not recognizable as one.
fn redact_args_for_slowlog(cmd_upper: &[u8], mut args: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    match cmd_upper {
        b"AUTH" => {
            // Redact every arg after the verb (the credential(s)).
            for a in args.iter_mut().skip(1) {
                *a = SLOWLOG_REDACTED.to_vec();
            }
        }
        b"HELLO" => {
            // Redact the (user, pass) pair following an AUTH token, wherever it sits.
            let mut i = 1;
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"AUTH") {
                    for a in args.iter_mut().skip(i + 1).take(2) {
                        *a = SLOWLOG_REDACTED.to_vec();
                    }
                    break;
                }
                i += 1;
            }
        }
        b"CONFIG" => {
            // CONFIG SET <param> <value> [<param> <value> ...]: redact the value of every
            // requirepass/masterauth pair (case-insensitive param match).
            if args.len() >= 2 && args[1].eq_ignore_ascii_case(b"SET") {
                let mut i = 2;
                while i + 1 < args.len() {
                    if args[i].eq_ignore_ascii_case(b"requirepass")
                        || args[i].eq_ignore_ascii_case(b"masterauth")
                    {
                        args[i + 1] = SLOWLOG_REDACTED.to_vec();
                    }
                    i += 2;
                }
            }
        }
        b"ACL" => {
            let about_users = [&b"SETUSER"[..], b"DELUSER", b"GETUSER"];
            if args
                .get(1)
                .is_some_and(|sub| about_users.iter().any(|s| sub.eq_ignore_ascii_case(s)))
            {
                for a in args.iter_mut().skip(2) {
                    *a = SLOWLOG_REDACTED.to_vec();
                }
            }
        }
        _ => {}
    }
    args
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Per-command observability hooks split out of `serve.rs` (#625): the INFO COMMANDSTATS/ERRORSTATS +
//! LATENCY recorder, the HOTKEYS attribution, and the SLOWLOG record + arg redaction. These run
//! AFTER a command's reply is encoded (off the per-key hot path). Behavior-preserving relocation:
//! the bodies are byte-identical to their former in-`serve.rs` definitions.

use super::{ShardState, ascii_upper, is_subscribe_command};
use ironcache_env::{Clock, SystemEnv};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ConnState, Request, command_code};
use std::cell::RefCell;
use std::rc::Rc;

/// Record one command into the serving shard's INFO COMMANDSTATS / ERRORSTATS tables (#413),
/// driven off the already-encoded reply so there is no second dispatch. `out_before` is the
/// offset where THIS command's reply began in `out`; an error reply starts with `-`, and its
/// CODE is the first token after the `-` (up to a space or CR). Only REGISTRY commands are
/// tracked (an unknown command has no canonical name and was rejected); the name key is the
/// registry `&'static`, so a record allocates nothing. `elapsed_us` is this command's measured
/// micros (shared with the slowlog timing read). Off the per-key hot path; one map update.
///
/// Returns the command for [`ConnState::last_command`].
pub(crate) fn record_command_stats(
    state_rc: &Rc<RefCell<ShardState>>,
    request: &Request,
    out_before: usize,
    out: &[u8],
    elapsed_us: u64,
) -> u64 {
    // LATENCY HISTOGRAM (#546): record this command's elapsed micros into the shard's per-shard
    // histogram FIRST, before the `spec_of` gate below early-returns for an unknown command. The
    // histogram is the operator-facing tail-latency view (p99/p99.9 graphable from `/metrics`), so
    // it must count EVERY command that reached the timing site -- known or not -- to stay consistent
    // with the commands-processed total. This is the single per-command choke point every serve path
    // funnels through (the tokio loop, the io_uring loop, and the deferred-hop drain all call it with
    // the SAME reused SLOWLOG/COMMANDSTATS elapsed), so recording here covers them all with no new
    // clock read: a branchless find-bucket + one relaxed atomic increment (see `observe_latency`).
    state_rc.borrow().counters.observe_latency(elapsed_us);
    let cmd_upper = ascii_upper(request.command());
    let Some(spec) = ironcache_server::spec_of(&cmd_upper) else {
        return 0;
    };
    // The reply for THIS command begins at `out_before`; a leading `-` is an error reply (the
    // command ran but failed). A push/array/status/integer/bulk lead byte is a success.
    let failed = out.get(out_before) == Some(&b'-');
    // COMMANDSTATS node-wide (#527): record this command's calls/usec/failed into THIS shard's
    // per-command atomic slot in the metrics registry (indexed by the command's STABLE ordinal), so
    // INFO COMMANDSTATS sums it across shards via `aggregate_command_stats` -- the per-command analog
    // of the #545 `# Stats` rollup. ONE relaxed atomic add, no lock, no allocation (the slot is
    // pre-allocated). Only registry commands reach here (the `spec_of` gate above), so the ordinal is
    // always present; a defensive miss is a no-op.
    let index = ironcache_server::command_stat_index(spec.name);
    if let Some(index) = index {
        state_rc
            .borrow()
            .counters
            .on_command_stat(index, elapsed_us, failed);
    }
    if failed {
        // The error CODE: the first whitespace/CR-delimited token after the `-`. ERRORSTATS stays
        // serving-shard-scoped (#527 follow-up): record it into THIS shard's local error table for
        // the `errorstat_*` section (cross-shard error aggregation is the remaining smaller follow-up).
        let code_start = out_before + 1;
        let rest = &out[code_start..];
        let code_len = rest
            .iter()
            .position(|&b| b == b' ' || b == b'\r')
            .unwrap_or(rest.len());
        state_rc
            .borrow_mut()
            .command_stats
            .record_error(&rest[..code_len]);
    }
    index.map_or(0, |index| command_code(index, &cmd_upper, request))
}

/// `request` for [`ConnState::last_command`], if it has not run yet.
pub(crate) fn code_of(request: &Request) -> u64 {
    let cmd_upper = ascii_upper(request.command());
    let index = ironcache_server::command_stat_index(&cmd_upper);
    index.map_or(0, |index| command_code(index, &cmd_upper, request))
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

/// HOTKEYS recording hook (#428): attribute one command's resource use to its keys while a tracking
/// session is active. The CALLER gates this on `ctx.hotkeys.is_active()` (one relaxed atomic), so the
/// default (no session) path never reaches here. Piggybacks the already-measured `cmd_elapsed_us`
/// (the CPU metric) and the reply byte delta; the request payload bytes are summed here. A command
/// with no routable key (HOTKEYS itself, PING, ...) attributes nothing to any key, only to the
/// session totals.
pub(crate) fn record_hotkeys(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    request: &Request,
    cmd_elapsed_us: u64,
    reply_bytes: u64,
) {
    let cmd_upper = ascii_upper(request.command());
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

/// Record a command into the SLOWLOG ring + the LATENCY `command` event IF it met the threshold
/// (PROD-7). Called ONLY when the SLOWLOG was enabled at the start of the command (the hot-path hook
/// short-circuits otherwise), so the elapsed-time read + the threshold compare are the only cost on
/// a fast command, and the ring/monitor locks are touched ONLY for a genuinely slow command (rare).
///
/// `start` is the monotonic instant captured before dispatch; the elapsed micros are measured here
/// through the SAME Env clock seam (ADR-0003). The unix TIMESTAMP for the entry is read from the Env
/// wall clock. The args + this connection's addr/name are copied into the entry (capped by the ring
/// builder). The LATENCY `command` event samples the same elapsed time in milliseconds, gated on a
/// fixed floor so the monitor only records meaningful spikes.
pub(crate) fn record_slow_command(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    request: &Request,
    start: ironcache_env::Monotonic,
    threshold_micros: i64,
) {
    // Read the clock ONCE (monotonic now + wall unix) under a single short borrow.
    let (elapsed, unix_secs) = {
        let e = env.borrow();
        let elapsed = e.now().saturating_duration_since(start);
        let unix_secs = e.now_unix_millis() / 1000;
        (elapsed, unix_secs)
    };
    let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
    // Threshold compare: `threshold_micros` is >= 0 here (the caller gated on enabled). `0` logs
    // everything; a positive value logs only commands at/above it.
    if micros >= u64::try_from(threshold_micros).unwrap_or(0) {
        let raw_args: Vec<Vec<u8>> = request.args.iter().map(|a| a.to_vec()).collect();
        // SECRET-LEAK FIX: SLOWLOG entries are readable by any @admin via `SLOWLOG GET`, and with
        // `slowlog-log-slower-than 0` EVERY command (including auth) is logged. Redact the secret
        // args of auth/password-setting commands BEFORE they enter the ring, so a password never
        // sits in the slow log in cleartext (Redis applies the same per-command sensitive-arg rule).
        let cmd_upper = ascii_upper(request.command());
        let raw_args = redact_args_for_slowlog(&cmd_upper, raw_args);
        ctx.slowlog.record(
            unix_secs,
            micros,
            &raw_args,
            conn.client.addr.clone(),
            conn.client.names().name.clone(),
        );
    }
    // LATENCY `command` event (PROD-7): sample this command's elapsed time in MILLISECONDS, gated on
    // a fixed floor so only meaningful spikes are recorded (a sub-millisecond command is never a
    // latency event). This is the always-tracked event; subsystem events are a follow-up.
    if micros >= ironcache_observe::LATENCY_COMMAND_FLOOR_MICROS {
        ctx.latency.record("command", unix_secs, micros / 1000);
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

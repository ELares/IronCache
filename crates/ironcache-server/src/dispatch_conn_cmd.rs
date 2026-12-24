// SPDX-License-Identifier: MIT OR Apache-2.0
//! Connection + server-admin command handlers split out of `dispatch.rs` (#625): PING/ECHO/LOLWUT,
//! the SAVE/BGSAVE/LASTSAVE + SHUTDOWN + WAIT no-persistence fallbacks, HELLO + AUTH + SELECT, and
//! COMMAND / COMMAND GETKEYS. Each is a self-contained handler returning a RESP `Value`. The commands
//! about clients are in [`crate::cmd_client`].

use super::{ServerContext, ascii_upper, parse_int_arg};
use crate::cmd_client::client_name;
use crate::command_spec;
use crate::conn::ConnState;
use ironcache_protocol::{ErrorReply, ProtoVersion, Request, Value};

/// `PING` -> `+PONG`; `PING msg` -> bulk `msg`.
pub(crate) fn cmd_ping(req: &Request) -> Value {
    match req.args.len() {
        1 => Value::simple("PONG"),
        2 => Value::BulkString(Some(req.args[1].clone())),
        _ => Value::error(ErrorReply::wrong_arity("ping")),
    }
}

/// `ECHO msg` -> bulk `msg`.
pub(crate) fn cmd_echo(req: &Request) -> Value {
    if req.args.len() != 2 {
        return Value::error(ErrorReply::wrong_arity("echo"));
    }
    Value::BulkString(Some(req.args[1].clone()))
}

/// `LOLWUT [VERSION version]` -> a bulk string naming the server and its version. Redis
/// renders generative ASCII art selected by the optional VERSION argument; IronCache returns
/// a small, stable banner so clients and health probes that call LOLWUT get a non-error bulk
/// reply (the observable contract here is a bulk string, never an error, for any probe form).
/// Redis is lenient about the arguments: it draws art for any argument shape and errors ONLY
/// when the VERSION option is given a non-integer value (it parses argv[2] as a long). This
/// matches that leniency, so the only error path is `LOLWUT VERSION <non-integer>`. The art
/// bytes themselves are server-specific and never asserted by clients.
pub(crate) fn cmd_lolwut(req: &Request) -> Value {
    if req.args.len() >= 3
        && req.args[1].eq_ignore_ascii_case(b"VERSION")
        && crate::cmd_util::parse_i64(&req.args[2]).is_none()
    {
        return Value::error(ErrorReply::not_an_integer());
    }
    let banner = format!("IronCache ver. {}\n", ironcache_observe::SERVER_VERSION);
    Value::bulk(banner)
}

/// `SAVE` PERSISTENCE-DISABLED fallback (#58): reached only when the serve layer did NOT
/// intercept the command (no data_dir configured / a path that reaches dispatch directly), so
/// there is nothing to dump through the storage waist. Redis replies `+OK` to a successful SAVE;
/// with persistence off a SAVE is a no-op success (there is no on-disk target). The cross-shard
/// dump + manifest commit is the binary serve layer's job (it holds the concrete stores).
pub(crate) fn cmd_persist_save_fallback(req: &Request) -> Value {
    if req.args.len() != 1 {
        return Value::error(ErrorReply::wrong_arity("save"));
    }
    Value::ok()
}

/// `BGSAVE [SCHEDULE]` PERSISTENCE-DISABLED fallback (#58): the serve-layer non-intercept path.
/// Redis replies `+Background saving started`; with persistence off there is no background save
/// to start, but the reply is the Redis-faithful acknowledgement (a no-op success). Accepts the
/// bare form and an optional trailing arg (Redis BGSAVE SCHEDULE), which is ignored here.
pub(crate) fn cmd_persist_bgsave_fallback(req: &Request) -> Value {
    if req.args.is_empty() {
        return Value::error(ErrorReply::wrong_arity("bgsave"));
    }
    Value::SimpleString("Background saving started".to_owned())
}

/// `LASTSAVE` PERSISTENCE-DISABLED fallback (#58): the serve-layer non-intercept path. Redis
/// returns the unix time of the last successful save as an integer; with no committed save (or
/// persistence off) that is `0`. The real value (the committed manifest's `save_unix_secs`) is
/// reported by the serve layer when persistence is configured.
pub(crate) fn cmd_persist_lastsave_fallback(req: &Request) -> Value {
    if req.args.len() != 1 {
        return Value::error(ErrorReply::wrong_arity("lastsave"));
    }
    Value::Integer(0)
}

/// The resolved save decision a `SHUTDOWN [NOSAVE|SAVE]` carries (#139, SHUTDOWN.md). The serve
/// layer resolves the modifier ONCE via [`parse_shutdown`], then drives the stop sequence. A
/// `data_dir` counts as a save point here, with or without a save interval
/// [redis-shutdown-save-nosave-default].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownMode {
    /// Bare `SHUTDOWN`: save iff a `data_dir` is configured, else exit without saving.
    Default,
    /// `SHUTDOWN SAVE`: save, or refuse to exit if there is no `data_dir`.
    Save,
    /// `SHUTDOWN NOSAVE`: exit without saving, even with a `data_dir`.
    NoSave,
}

/// Parse a `SHUTDOWN [NOSAVE|SAVE]` request into its resolved [`ShutdownMode`], or an `-ERR syntax
/// error` for a bad/extra modifier (#139). `SAVE` and `NOSAVE` are the ONLY two modifiers v1 honors
/// (SHUTDOWN.md "the only two modifiers"); the Redis ABORT / FORCE / NOW grammar is deferred (#150).
/// The token is matched case-insensitively (RESP command args are byte slices; Redis matches the
/// SHUTDOWN modifier with a case-insensitive compare). Shared by the serve-layer interception and
/// the [`cmd_shutdown_fallback`] dispatch arm so the two cannot disagree on the grammar.
///
/// # Errors
///
/// Returns an `-ERR syntax error` when there is more than one modifier or the single modifier is
/// neither `SAVE` nor `NOSAVE`.
pub fn parse_shutdown(req: &Request) -> Result<ShutdownMode, ErrorReply> {
    match req.args.get(1..) {
        // Bare `SHUTDOWN`: the default save-iff-policy-configured decision.
        Some([]) | None => Ok(ShutdownMode::Default),
        Some([modifier]) => {
            if modifier.eq_ignore_ascii_case(b"SAVE") {
                Ok(ShutdownMode::Save)
            } else if modifier.eq_ignore_ascii_case(b"NOSAVE") {
                Ok(ShutdownMode::NoSave)
            } else {
                Err(ErrorReply::syntax_error())
            }
        }
        // More than one modifier (e.g. `SHUTDOWN SAVE NOSAVE`) is a syntax error.
        Some(_) => Err(ErrorReply::syntax_error()),
    }
}

/// `SHUTDOWN [NOSAVE|SAVE]` NEVER-INTERCEPTED fallback (#139, SHUTDOWN.md): reached ONLY when the
/// serve layer did NOT intercept the command (a SHUTDOWN reaching dispatch directly, e.g. an EXEC
/// replay inside a transaction). The actual stop sequence -- drain, save-on-exit, process exit-0 --
/// lives in the binary's serve layer, which owns the runtime + the per-shard stores; this generic
/// dispatch path has neither, so it does NOT exit the process here. It still VALIDATES the modifier
/// grammar (so a bad modifier replies `-ERR syntax error` consistently) and otherwise returns `+OK`
/// without acting. A documented minor divergence from Redis (which would exit); the serve-layer
/// interception is the live path for every non-MULTI SHUTDOWN.
pub(crate) fn cmd_shutdown_fallback(req: &Request) -> Value {
    match parse_shutdown(req) {
        Ok(_) => Value::ok(),
        Err(e) => Value::error(e),
    }
}

/// The CURRENT number of in-sync replicas (PROD-9 WAIT): the runtime quorum count the WAIT
/// command reports + the serve layer blocks on. `ctx.in_sync_replicas` is `Some` only in
/// raft-governance mode; on a single node / standalone (the default), it is `None`, so the
/// count is `0` (no replica has acknowledged anything), exactly the value `WAIT N timeout`
/// returns once it times out with no replicas.
#[must_use]
pub fn in_sync_replica_count(ctx: &ServerContext) -> i64 {
    ctx.in_sync_replicas
        .as_ref()
        .map_or(0, |c| i64::try_from(c.count()).unwrap_or(i64::MAX))
}

/// `WAIT numreplicas timeout` where it does not wait: in a transaction. As in Redis it replies with the
/// CURRENT count of in-sync replicas. (Anywhere else the serve layer handles it, which can wait.)
pub(crate) fn cmd_wait_fallback(ctx: &ServerContext, req: &Request) -> Value {
    match crate::cmd_block::parse_wait(req) {
        Ok(_) => Value::Integer(in_sync_replica_count(ctx)),
        Err(error) => Value::error(error),
    }
}

/// `HELLO [proto] [AUTH user pass] [SETNAME name]` (CONNECTION_LIFECYCLE.md).
///
/// With no version it reports the server map and keeps the current proto;
/// `HELLO 2`/`HELLO 3` switch; any other version is `-NOPROTO`. AUTH and SETNAME
/// options are applied in order before the reply is built.
pub(crate) fn cmd_hello(ctx: &ServerContext, state: &mut ConnState, req: &Request) -> Value {
    let mut idx = 1;
    let mut new_proto = state.proto;

    // Optional protocol version (must be the first arg if present and numeric).
    if idx < req.args.len() {
        // The version token is only consumed if it parses as a number; otherwise
        // it must be an option keyword (AUTH/SETNAME).
        if let Some(ver) = parse_int_arg(&req.args[idx]) {
            new_proto = match ver {
                2 => ProtoVersion::Resp2,
                3 => ProtoVersion::Resp3,
                _ => return Value::error(ErrorReply::noproto()),
            };
            idx += 1;
        } else if !is_hello_option(&req.args[idx]) {
            // A non-numeric, non-option first token is an unsupported version.
            return Value::error(ErrorReply::noproto());
        }
    }

    // Parse the option tail: AUTH <user> <pass> and SETNAME <name>, in any order.
    let mut pending_auth: Option<(Vec<u8>, Vec<u8>)> = None;
    let mut pending_name: Option<String> = None;
    while idx < req.args.len() {
        let opt = ascii_upper(&req.args[idx]);
        match opt.as_slice() {
            b"AUTH" => {
                if idx + 2 >= req.args.len() {
                    return Value::error(ErrorReply::wrong_arity("hello"));
                }
                pending_auth = Some((req.args[idx + 1].to_vec(), req.args[idx + 2].to_vec()));
                idx += 3;
            }
            b"SETNAME" => {
                if idx + 1 >= req.args.len() {
                    return Value::error(ErrorReply::wrong_arity("hello"));
                }
                pending_name = match client_name(&req.args[idx + 1]) {
                    Ok(name) => Some(name),
                    Err(error) => return Value::error(error),
                };
                idx += 2;
            }
            _ => {
                return Value::error(ErrorReply::hello_syntax_error(&String::from_utf8_lossy(
                    &req.args[idx],
                )));
            }
        }
    }

    // Apply AUTH if provided; a failed AUTH aborts HELLO without switching proto.
    if let Some((user, pass)) = pending_auth {
        if !log_in(ctx, state, &user, &pass) {
            return Value::error(ErrorReply::wrongpass());
        }
    }

    // If auth is required and still not satisfied, HELLO is refused with NOAUTH.
    if ctx.requires_auth() && !state.authenticated {
        return Value::error(ErrorReply::noauth());
    }

    // Commit proto and name only after all checks pass.
    state.proto = new_proto;
    if let Some(name) = pending_name {
        state.client.names().name = name;
    }

    hello_map(ctx, state)
}

/// Build the HELLO reply map (server, version, proto, id, mode, role, modules).
fn hello_map(ctx: &ServerContext, state: &ConnState) -> Value {
    let pairs = vec![
        (Value::bulk_str("server"), Value::bulk_str("ironcache")),
        (
            Value::bulk_str("version"),
            Value::bulk_str(ironcache_observe::SERVER_VERSION),
        ),
        (
            Value::bulk_str("proto"),
            Value::Integer(state.proto.as_i64()),
        ),
        (Value::bulk_str("id"), Value::Integer(state.id as i64)),
        (Value::bulk_str("mode"), Value::bulk_str("standalone")),
        (Value::bulk_str("role"), Value::bulk_str("master")),
        (Value::bulk_str("modules"), Value::Array(Some(vec![]))),
    ];
    let _ = ctx;
    Value::Map(pairs)
}

fn is_hello_option(arg: &[u8]) -> bool {
    let u = ascii_upper(arg);
    matches!(u.as_slice(), b"AUTH" | b"SETNAME")
}

/// `AUTH [user] pass` (PROTOCOL.md Tier-0, ERRORS.md auth strings).
///
/// `AUTH <pass>` logs in as `default`; `AUTH <user> <pass>` as that ACL user (#106).
pub(crate) fn cmd_auth(ctx: &ServerContext, state: &mut ConnState, req: &Request) -> Value {
    let (user, pass): (&[u8], &[u8]) = match req.args.len() {
        // A password alone, on a server that asks for none, is most likely a client pointed at the
        // wrong server. Redis says so rather than accept it. Naming the user is fine: `default`
        // without a password takes any.
        2 if ctx.acl.default_has_no_password() => {
            return Value::error(ErrorReply::auth_no_password_set());
        }
        2 => (b"default", &req.args[1]),
        3 => (&req.args[1], &req.args[2]),
        _ => return Value::error(ErrorReply::wrong_arity("auth")),
    };
    if log_in(ctx, state, user, pass) {
        Value::ok()
    } else {
        Value::error(ErrorReply::wrongpass())
    }
}

/// Log the connection in as `user` (an empty name means `default`). Returns `false`, changing
/// nothing, for a wrong password as well as for an unknown or disabled user, so that a reply never
/// tells which it was.
///
/// The ACL registry holds every credential: `requirepass` is the `default` user's password there. It
/// compares in CONSTANT TIME against SHA-256 digests; the plaintext guess lives only as `pass`.
///
/// The user's rights are cached on the connection, so the per-command check needs no lock (#106).
/// They are looked up here once more, together with the registry generation they belong to: a change
/// that slips in after the password check is then either in these rights or newer than this
/// generation, and the next command picks it up (F1, live revocation).
fn log_in(ctx: &ServerContext, state: &mut ConnState, user: &[u8], pass: &[u8]) -> bool {
    let name = if user.is_empty() {
        crate::acl::DEFAULT_USER.into()
    } else {
        String::from_utf8_lossy(user)
    };
    let Some(user) = ctx.acl.authenticate(&name, pass) else {
        return false;
    };
    state.authenticated = true;
    // Reuse the existing allocation rather than reassign (clippy::assigning_clones).
    state.acl_user_name.clone_from(&user.name);
    // THIS user, and not one that somebody else puts in its place before the next line.
    state.acl_user_gen = user.since;
    state.publish_user();
    super::dispatch_acl::acl_resolve(ctx, state)
}

/// `SELECT index` (PROTOCOL.md Tier-0). Validates the range `[0, databases)`.
pub(crate) fn cmd_select(ctx: &ServerContext, state: &mut ConnState, req: &Request) -> Value {
    if req.args.len() != 2 {
        return Value::error(ErrorReply::wrong_arity("select"));
    }
    let Some(idx) = parse_int_arg(&req.args[1]) else {
        return Value::error(ErrorReply::not_an_integer());
    };
    if idx < 0 || idx >= i64::from(ctx.databases) {
        return Value::error(ErrorReply::select_out_of_range());
    }
    state.db = idx as u32;
    Value::ok()
}

/// `COMMAND [COUNT|INFO|DOCS|LIST|GETKEYS|...]` command introspection (PROTOCOL.md, #158).
///
/// CLUSTER-AWARE CLIENTS need a REAL command table here: a `RedisCluster` (redis-py), go-redis, or
/// ioredis calls bare `COMMAND` at connect to learn each command's key positions so it can compute
/// the slot of a command's keys and route to the owning node. The prior PR-1 stub returned an EMPTY
/// table, which made redis-py raise `"<CMD> command doesn't exist in Redis commands"` and refuse to
/// route ANY keyed op against a cluster. We now project the real table from the single-source
/// [`command_spec`] registry. The SINGLE-NODE path is functionally unaffected (a non-cluster client
/// does not consult the command table to route), so this is purely additive correctness.
pub(crate) fn cmd_command(req: &Request) -> Value {
    if req.args.len() == 1 {
        // Bare COMMAND: the full command table, one flat entry per client-visible command.
        let entries = command_spec::CLIENT_COMMAND_NAMES
            .iter()
            .filter_map(|name| command_spec::spec_of(name).map(command_table_entry))
            .collect();
        return Value::Array(Some(entries));
    }
    let sub = ascii_upper(&req.args[1]);
    match sub.as_slice() {
        // COUNT: the number of client-visible commands (the real count, not 0).
        b"COUNT" => Value::Integer(command_spec::CLIENT_COMMAND_NAMES.len() as i64),
        // LIST: a flat array of every command name (lowercased, as Redis renders names).
        b"LIST" => Value::Array(Some(
            command_spec::CLIENT_COMMAND_NAMES
                .iter()
                .map(|n| Value::bulk(n.to_ascii_lowercase()))
                .collect(),
        )),
        // INFO [name ...]: one table entry per requested command (NULL array element for an
        // unknown name, matching Redis). Bare `COMMAND INFO` (no names) returns the full table.
        b"INFO" => {
            if req.args.len() == 2 {
                let entries = command_spec::CLIENT_COMMAND_NAMES
                    .iter()
                    .filter_map(|name| command_spec::spec_of(name).map(command_table_entry))
                    .collect();
                return Value::Array(Some(entries));
            }
            let entries = req.args[2..]
                .iter()
                .map(|name| {
                    let upper = name.to_ascii_uppercase();
                    command_spec::spec_of(&upper).map_or(Value::Array(None), command_table_entry)
                })
                .collect();
            Value::Array(Some(entries))
        }
        // GETKEYS <command> [args ...]: extract the routable keys of the supplied command line via
        // the registry's key-spec (the SAME extraction the router uses). This is what a cluster
        // client falls back to for a `movablekeys` command. Errors match Redis's classes.
        b"GETKEYS" => cmd_command_getkeys(req),
        // DOCS: an empty map is well-formed and accepted by clients at startup. (A full DOCS body
        // -- summaries/since/group -- is not needed for routing; clients tolerate an empty map.)
        b"DOCS" => Value::Map(vec![]),
        // Any other subcommand: an empty, well-formed array (COMMAND is probed at client startup
        // with assorted subcommands; an empty array is more tolerant than an error).
        _ => Value::Array(Some(vec![])),
    }
}

/// One `COMMAND` table entry for a [`command_spec::CommandSpec`], as the Redis flat array
/// `[name, arity, [flags], first_key, last_key, step, [acl-cats], [tips], [key-specs], [subcmds]]`
/// (#158). A cluster client reads `name`/`arity`/`flags`/`first_key`/`last_key`/`step` to route;
/// the trailing three (acl-cats/tips/key-specs/subcommands) are emitted EMPTY (well-formed and
/// tolerated -- redis-py reads them only when present).
///
/// `arity` follows the Redis encoding: a POSITIVE n for `Exact(n)`, a NEGATIVE -n for `Min(n)`.
/// `flags` carry the routing-relevant set: `write`/`readonly`, `denyoom`, and `movablekeys` for a
/// command whose keys are option/numkeys-dependent (so the client falls back to `COMMAND GETKEYS`).
fn command_table_entry(spec: &command_spec::CommandSpec) -> Value {
    let arity = match spec.arity {
        // Redis arity encoding: positive n = exactly n total args; negative -n = at least n.
        command_spec::Arity::Exact(n) => i64::try_from(n).unwrap_or(i64::MAX),
        command_spec::Arity::Min(n) => -i64::try_from(n).unwrap_or(i64::MAX),
    };
    let (first_key, last_key, step, movable) = command_spec::command_key_positions(spec);
    let mut flags: Vec<Value> = Vec::new();
    flags.push(Value::simple(if spec.is_write {
        "write"
    } else {
        "readonly"
    }));
    if spec.denyoom {
        flags.push(Value::simple("denyoom"));
    }
    if movable {
        flags.push(Value::simple("movablekeys"));
    }
    Value::Array(Some(vec![
        Value::bulk(spec.name.to_ascii_lowercase()),
        Value::Integer(arity),
        Value::Array(Some(flags)),
        Value::Integer(first_key),
        Value::Integer(last_key),
        Value::Integer(step),
        // acl-categories, tips, key-specs, subcommands: empty (well-formed; not needed for routing).
        Value::Array(Some(vec![])),
        Value::Array(Some(vec![])),
        Value::Array(Some(vec![])),
        Value::Array(Some(vec![])),
    ]))
}

/// `COMMAND GETKEYS <command> [arg ...]` -> the routable keys of the supplied command line (#158).
/// Reuses the registry's [`command_spec::extract_keys`] (the SAME key extraction the cluster router
/// uses), so a cluster client's movable-key fallback agrees byte-for-byte with how the server would
/// route. Redis error parity: a missing inner command line is `wrong_arity`; an unknown inner
/// command is `Invalid command specified`; a known command with no key args is the
/// `command_no_key_args` message.
pub(crate) fn cmd_command_getkeys(req: &Request) -> Value {
    if req.args.len() < 3 {
        return Value::error(ErrorReply::wrong_arity("command|getkeys"));
    }
    // Build the inner request (the command + its args) the extraction operates on: args[2..].
    let inner = Request {
        args: req.args[2..].to_vec(),
    };
    let upper = ascii_upper(&inner.args[0]);
    let Some(spec) = command_spec::spec_of(&upper) else {
        return Value::error(ErrorReply::err("Invalid command specified"));
    };
    match command_spec::extract_keys(spec.key_spec, &inner) {
        crate::route::KeySpec::None => Value::error(ErrorReply::command_no_key_args()),
        crate::route::KeySpec::One(k) => Value::Array(Some(vec![Value::bulk(k.to_vec())])),
        crate::route::KeySpec::Many(keys) => Value::Array(Some(
            keys.into_iter().map(|k| Value::bulk(k.to_vec())).collect(),
        )),
    }
}

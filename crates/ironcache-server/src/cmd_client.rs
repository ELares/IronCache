// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLIENT <subcommand>` (ADMIN_COMMANDS.md): what a client can find out about itself and the others,
//! and how it has them leave, wait or go on.
//!
//! What it sees of the others, and how it reaches them, is in [`ironcache_observe::clients`]. The texts
//! and the order of the checks are those of Redis 7.4.

use crate::cmd_util::{ascii_upper, parse_i64_strict};
use crate::command_spec::{command_code, command_name, command_stat_index, subcommand_spec};
use crate::conn::{ConnState, ReplyMode};
use crate::dispatch::ServerContext;
use crate::tracking::Tracking;
use bytes::Bytes;
use ironcache_env::Clock;
use ironcache_observe::ClientHandle;
use ironcache_observe::clients::{Unblock, flag};
use ironcache_protocol::{ErrorReply, Request, Value};
use std::collections::BTreeSet;
use std::ops::Bound;

/// Runs a `CLIENT` command.
pub(crate) fn cmd_client<E: Clock>(
    ctx: &ServerContext,
    state: &mut ConnState,
    env: &E,
    req: &Request,
) -> Value {
    run(ctx, state, env, req).unwrap_or_else(Value::error)
}

fn run<E: Clock>(
    ctx: &ServerContext,
    state: &mut ConnState,
    env: &E,
    req: &Request,
) -> Result<Value, ErrorReply> {
    let Some(sub) = req.args.get(1) else {
        return Err(ErrorReply::wrong_arity("client"));
    };
    let unknown = || ErrorReply::unknown_subcommand("CLIENT", &String::from_utf8_lossy(sub));
    let sub_upper = ascii_upper(sub);
    // Who may use a subcommand is decided with the table, so one that is missing there does not exist.
    if subcommand_spec(b"CLIENT", &sub_upper).is_none() {
        return Err(unknown());
    }
    let args = &req.args[2..];
    if !takes(&sub_upper, args.len()) {
        let sub_lower = String::from_utf8_lossy(sub).to_lowercase();
        return Err(ErrorReply::wrong_arity(&format!("client|{sub_lower}")));
    }
    if matches!(sub_upper.as_slice(), b"INFO" | b"KILL" | b"LIST") {
        // These look at the client that has sent them, too. What it has told the others about itself is
        // from before the commands that came along with this one.
        if let Some(index) = command_stat_index(b"CLIENT") {
            state.last_command = command_code(index, b"CLIENT", req);
        }
        state.publish();
    }
    match sub_upper.as_slice() {
        b"CACHING" => caching(state, &args[0]),
        b"GETNAME" => Ok(name_of(state)),
        b"GETREDIR" => Ok(Value::Integer(redirection(state))),
        b"HELP" => Ok(help()),
        b"ID" => Ok(Value::Integer(state.id as i64)),
        b"INFO" => {
            let mut line = String::new();
            describe(&mut line, &state.client, env.now().as_millis());
            Ok(text(line))
        }
        b"KILL" => kill(ctx, state, env.now().as_millis(), args),
        b"LIST" => list(ctx, env.now().as_millis(), args),
        b"NO-EVICT" => {
            state.no_evict = is_on(&args[0])?;
            Ok(Value::ok())
        }
        b"NO-TOUCH" => {
            state.no_touch = is_on(&args[0])?;
            Ok(Value::ok())
        }
        b"PAUSE" if args.len() <= 2 => pause(ctx, env, args),
        b"REPLY" => reply(state, &args[0]),
        b"SETINFO" => set_info(state, &args[0], &args[1]),
        b"SETNAME" => {
            state.client.names().name = client_name(&args[0])?;
            Ok(Value::ok())
        }
        b"TRACKING" => tracking(ctx, state, args),
        b"TRACKINGINFO" => Ok(tracking_info(state)),
        b"UNBLOCK" if args.len() <= 2 => unblock(ctx, args),
        b"UNPAUSE" => {
            ctx.clients.unpause();
            Ok(Value::ok())
        }
        _ => Err(unknown()),
    }
}

/// Whether a subcommand can have this many arguments.
fn takes(sub_upper: &[u8], args: usize) -> bool {
    match sub_upper {
        b"GETNAME" | b"GETREDIR" | b"HELP" | b"ID" | b"INFO" | b"TRACKINGINFO" | b"UNPAUSE" => {
            args == 0
        }
        b"CACHING" | b"NO-EVICT" | b"NO-TOUCH" | b"REPLY" | b"SETNAME" => args == 1,
        b"SETINFO" => args == 2,
        b"KILL" | b"PAUSE" | b"TRACKING" | b"UNBLOCK" => args >= 1,
        _ => true,
    }
}

/// `ON` or `OFF`.
fn is_on(arg: &[u8]) -> Result<bool, ErrorReply> {
    match ascii_upper(arg).as_slice() {
        b"ON" => Ok(true),
        b"OFF" => Ok(false),
        _ => Err(ErrorReply::syntax_error()),
    }
}

/// Text that a client may show as it is.
fn text(text: String) -> Value {
    Value::VerbatimString {
        format: *b"txt",
        data: text.into(),
    }
}

/// Whether `value` can stand in a line of `CLIENT LIST`, where a space ends a field.
fn is_one_word(value: &[u8]) -> bool {
    value.iter().all(u8::is_ascii_graphic)
}

/// A name that a client wants to have (`CLIENT SETNAME`, `HELLO SETNAME`). An empty one means none.
pub(crate) fn client_name(name: &[u8]) -> Result<String, ErrorReply> {
    if is_one_word(name) {
        Ok(String::from_utf8_lossy(name).into_owned())
    } else {
        Err(ErrorReply::client_name_invalid_chars())
    }
}

/// `CLIENT GETNAME`.
fn name_of(state: &ConnState) -> Value {
    match state.client.names().name.as_str() {
        "" => Value::Null,
        name => Value::bulk_str(name),
    }
}

/// `CLIENT SETINFO <option> <value>`: what software the client is.
fn set_info(state: &ConnState, option: &[u8], value: &[u8]) -> Result<Value, ErrorReply> {
    let mut names = state.client.names();
    let info = match ascii_upper(option).as_slice() {
        b"LIB-NAME" => &mut names.lib_name,
        b"LIB-VER" => &mut names.lib_ver,
        _ => {
            let option = String::from_utf8_lossy(option);
            return Err(ErrorReply::err(format!("Unrecognized option '{option}'")));
        }
    };
    if !is_one_word(value) {
        let option = String::from_utf8_lossy(option);
        return Err(ErrorReply::err(format!(
            "{option} cannot contain spaces, newlines or special characters."
        )));
    }
    *info = String::from_utf8_lossy(value).into_owned();
    Ok(Value::ok())
}

/// `CLIENT REPLY <ON|OFF|SKIP>`. The serving layer drops the replies that the client does not want
/// ([`ConnState::hides_reply`]). This is one of them unless the client wants all from now on.
fn reply(state: &mut ConnState, mode: &[u8]) -> Result<Value, ErrorReply> {
    state.reply_mode = match (ascii_upper(mode).as_slice(), state.reply_mode) {
        (b"ON", _) => ReplyMode::On,
        (b"OFF", _) | (b"SKIP", ReplyMode::Off) => ReplyMode::Off,
        (b"SKIP", _) => ReplyMode::SkipNext,
        _ => return Err(ErrorReply::syntax_error()),
    };
    Ok(Value::ok())
}

/// What `TYPE` tells apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Normal,
    PubSub,
    /// A replica or a master. Those have connections of their own, which nobody finds here.
    Replication,
}

impl Kind {
    fn named(name: &[u8]) -> Result<Kind, ErrorReply> {
        match ascii_upper(name).as_slice() {
            b"NORMAL" => Ok(Kind::Normal),
            b"PUBSUB" => Ok(Kind::PubSub),
            b"MASTER" | b"REPLICA" | b"SLAVE" => Ok(Kind::Replication),
            _ => {
                let name = String::from_utf8_lossy(name);
                Err(ErrorReply::err(format!("Unknown client type '{name}'")))
            }
        }
    }

    fn of(client: &ClientHandle) -> Kind {
        let activity = client.activity();
        if activity.sub + activity.psub + activity.ssub > 0 {
            Kind::PubSub
        } else {
            Kind::Normal
        }
    }
}

/// `CLIENT LIST [TYPE <type> | ID <id> ...]`.
fn list(ctx: &ServerContext, now_ms: u64, args: &[Bytes]) -> Result<Value, ErrorReply> {
    let clients = match args {
        [] => ctx.clients.snapshot(),
        [option, kind] if option.eq_ignore_ascii_case(b"TYPE") => {
            let kind = Kind::named(kind)?;
            let mut clients = ctx.clients.snapshot();
            clients.retain(|client| Kind::of(client) == kind);
            clients
        }
        [option, ids @ ..] if option.eq_ignore_ascii_case(b"ID") && !ids.is_empty() => {
            let mut clients = Vec::new();
            for id in ids {
                let id =
                    parse_i64_strict(id).ok_or_else(|| ErrorReply::err("Invalid client ID"))?;
                clients.extend(by_id(ctx, id));
            }
            clients
        }
        _ => return Err(ErrorReply::syntax_error()),
    };
    let mut lines = String::new();
    for client in &clients {
        describe(&mut lines, client, now_ms);
    }
    Ok(text(lines))
}

fn by_id(ctx: &ServerContext, id: i64) -> Option<std::sync::Arc<ClientHandle>> {
    ctx.clients.by_id(u64::try_from(id).ok()?)
}

/// Adds the line about `client`: all fields of Redis 7.4 in the same order. ADMIN_COMMANDS.md says what
/// they mean here.
fn describe(lines: &mut String, client: &ClientHandle, now_ms: u64) {
    use core::fmt::Write;

    // This comes first, so that the command shown with it is the one that the client waits for.
    let waits = client.is_waiting();
    let activity = client.activity();
    let buffers = client.buffers();
    let names = client.names().clone();
    let unsent = client.unsent();
    let has = |flag| activity.flags & flag != 0;
    let listens = Kind::of(client) == Kind::PubSub;
    let flags: String = [
        (listens, 'P'),
        (activity.multi > 0, 'x'),
        (waits, 'b'),
        (has(flag::TRACKING), 't'),
        (has(flag::REDIRECT_IS_GONE), 'R'),
        (has(flag::BCAST), 'B'),
        (has(flag::READONLY), 'r'),
        (has(flag::NO_EVICT), 'e'),
        (has(flag::NO_TOUCH), 'T'),
    ]
    .iter()
    .filter_map(|&(is_set, letter)| is_set.then_some(letter))
    .collect();
    let seconds_since = |then_ms: u64| now_ms.saturating_sub(then_ms) / 1000;
    let memory = buffers.qbuf + buffers.qbuf_free + activity.multi_mem + buffers.rbs;
    let redir = if has(flag::TRACKING) {
        activity.redir as i64
    } else {
        -1
    };

    let _ = write!(
        lines,
        "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} db={} sub={} psub={} ssub={} \
         multi={} watch={}",
        client.id,
        client.addr,
        client.laddr,
        client.fd,
        names.name,
        seconds_since(client.since_ms),
        seconds_since(client.last_use_ms()),
        if flags.is_empty() { "N" } else { &flags },
        activity.db,
        activity.sub,
        activity.psub,
        activity.ssub,
        activity.multi as i64 - 1,
        activity.watch,
    );
    let _ = writeln!(
        lines,
        " qbuf={} qbuf-free={} argv-mem=0 multi-mem={} rbs={} rbp={} obl={} oll=0 omem=0 tot-mem={} \
         events={} cmd={} user={} redir={} resp={} lib-name={} lib-ver={}",
        buffers.qbuf,
        buffers.qbuf_free,
        activity.multi_mem,
        buffers.rbs,
        buffers.rbp,
        unsent,
        memory,
        if unsent > 0 { "rw" } else { "r" },
        command_name(activity.cmd),
        names.user,
        redir,
        if has(flag::RESP3) { 3 } else { 2 },
        names.lib_name,
        names.lib_ver,
    );
}

/// Whom `CLIENT KILL` is about: the clients that fit everything that is given here.
#[derive(Default)]
struct Wanted<'a> {
    id: Option<u64>,
    addr: Option<&'a [u8]>,
    laddr: Option<&'a [u8]>,
    user: Option<String>,
    kind: Option<Kind>,
    /// In seconds.
    min_age: u64,
    /// Not the one with this id.
    except: Option<u64>,
}

impl<'a> Wanted<'a> {
    /// Reads pairs of an option and its value. `own_id` is the client that asks.
    fn parse(ctx: &ServerContext, own_id: u64, args: &'a [Bytes]) -> Result<Self, ErrorReply> {
        let mut wanted = Wanted {
            except: Some(own_id),
            ..Wanted::default()
        };
        for option in args.chunks(2) {
            let [option, value] = option else {
                return Err(ErrorReply::syntax_error());
            };
            match ascii_upper(option).as_slice() {
                b"ID" => {
                    let id = parse_i64_strict(value).filter(|&id| id > 0);
                    let id =
                        id.ok_or_else(|| ErrorReply::err("client-id should be greater than 0"))?;
                    wanted.id = Some(id as u64);
                }
                b"MAXAGE" => {
                    let age = parse_i64_strict(value).ok_or_else(|| {
                        ErrorReply::err("maxage is not an integer or out of range")
                    })?;
                    if age <= 0 {
                        return Err(ErrorReply::err("maxage should be greater than 0"));
                    }
                    wanted.min_age = age as u64;
                }
                b"TYPE" => wanted.kind = Some(Kind::named(value)?),
                b"ADDR" => wanted.addr = Some(value),
                b"LADDR" => wanted.laddr = Some(value),
                b"USER" => {
                    let name = String::from_utf8_lossy(value).into_owned();
                    if ctx.acl.get_user(&name).is_none() {
                        return Err(ErrorReply::err(format!("No such user '{name}'")));
                    }
                    wanted.user = Some(name);
                }
                b"SKIPME" => match ascii_upper(value).as_slice() {
                    b"YES" => wanted.except = Some(own_id),
                    b"NO" => wanted.except = None,
                    _ => return Err(ErrorReply::syntax_error()),
                },
                _ => return Err(ErrorReply::syntax_error()),
            }
        }
        Ok(wanted)
    }

    fn fits(&self, client: &ClientHandle, now_ms: u64) -> bool {
        let age = now_ms.saturating_sub(client.since_ms) / 1000;
        self.except != Some(client.id)
            && self.id.is_none_or(|id| id == client.id)
            && self.addr.is_none_or(|addr| addr == client.addr.as_bytes())
            && self
                .laddr
                .is_none_or(|addr| addr == client.laddr.as_bytes())
            && self.kind.is_none_or(|kind| kind == Kind::of(client))
            && self.user.as_ref().is_none_or(|u| *u == client.names().user)
            && self.min_age <= age
    }
}

/// `CLIENT KILL <address>` and `CLIENT KILL <option> <value> ...`. Only the older of the two, the first
/// one, reaches the client itself without being told to.
fn kill(
    ctx: &ServerContext,
    state: &mut ConnState,
    now_ms: u64,
    args: &[Bytes],
) -> Result<Value, ErrorReply> {
    let (wanted, is_older_form) = match args {
        [addr] => {
            let addr = Some(addr.as_ref());
            (
                Wanted {
                    addr,
                    ..Wanted::default()
                },
                true,
            )
        }
        _ => (Wanted::parse(ctx, state.id, args)?, false),
    };
    let mut killed = 0;
    for client in ctx.clients.snapshot() {
        if !wanted.fits(&client, now_ms) {
            continue;
        }
        if client.id == state.id {
            // It still gets this reply.
            state.should_close = true;
        } else {
            client.kill();
        }
        killed += 1;
    }
    match (is_older_form, killed) {
        (true, 0) => Err(ErrorReply::err("No such client")),
        (true, _) => Ok(Value::ok()),
        (false, _) => Ok(Value::Integer(killed)),
    }
}

/// `CLIENT UNBLOCK <id> [TIMEOUT|ERROR]`.
fn unblock(ctx: &ServerContext, args: &[Bytes]) -> Result<Value, ErrorReply> {
    let how = args.get(1).map(|how| ascii_upper(how));
    let how = match how.as_deref() {
        None | Some(b"TIMEOUT") => Unblock::TimeOut,
        Some(b"ERROR") => Unblock::Fail,
        Some(_) => {
            let message = "CLIENT UNBLOCK reason should be TIMEOUT or ERROR";
            return Err(ErrorReply::err(message));
        }
    };
    let id = parse_i64_strict(&args[0]).ok_or_else(ErrorReply::not_an_integer)?;
    let was_waiting = by_id(ctx, id).is_some_and(|client| client.unblock(how));
    Ok(Value::Integer(i64::from(was_waiting)))
}

/// `CLIENT PAUSE <milliseconds> [WRITE|ALL]`.
fn pause<E: Clock>(ctx: &ServerContext, env: &E, args: &[Bytes]) -> Result<Value, ErrorReply> {
    let mode = args.get(1).map(|mode| ascii_upper(mode));
    let writes_only = match mode.as_deref() {
        None | Some(b"ALL") => false,
        Some(b"WRITE") => true,
        Some(_) => return Err(ErrorReply::err("CLIENT PAUSE mode must be WRITE or ALL")),
    };
    let ms = parse_i64_strict(&args[0])
        .ok_or_else(|| ErrorReply::err("timeout is not an integer or out of range"))?;
    let Ok(ms) = u64::try_from(ms) else {
        return Err(ErrorReply::err("timeout is negative"));
    };
    // For Redis the end of a pause is a point in time, which has to fit into a signed number.
    if ms > (i64::MAX as u64).saturating_sub(env.now_unix_millis()) {
        return Err(ErrorReply::err("timeout is out of range"));
    }
    ctx.clients.pause(env.now().as_millis(), ms, writes_only);
    Ok(Value::ok())
}

/// `CLIENT HELP`.
fn help() -> Value {
    let lines = [
        "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CACHING (YES|NO)",
        "    Enable/disable tracking of the keys for next command in OPTIN/OPTOUT modes.",
        "GETREDIR",
        "    Return the client ID we are redirecting to when tracking is enabled.",
        "GETNAME",
        "    Return the name of the current connection.",
        "ID",
        "    Return the ID of the current connection.",
        "INFO",
        "    Return information about the current client connection.",
        "KILL <ip:port>",
        "    Kill connection made from <ip:port>.",
        "KILL <option> <value> [<option> <value> [...]]",
        "    Kill connections. Options are:",
        "    * ADDR <ip:port>",
        "      Kill connections made from the specified address",
        "    * LADDR <ip:port>",
        "      Kill connections made to specified local address",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "      Kill connections by type.",
        "    * USER <username>",
        "      Kill connections authenticated by <username>.",
        "    * SKIPME (YES|NO)",
        "      Skip killing current connection (default: yes).",
        "    * ID <client-id>",
        "      Kill connections by client id.",
        "    * MAXAGE <maxage>",
        "      Kill connections older than the specified age.",
        "LIST [options ...]",
        "    Return information about client connections. Options:",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "      Return clients of specified type.",
        "    * ID <client-id> [<client-id> ...]",
        "      Return the clients with these ids.",
        "UNPAUSE",
        "    Stop the current client pause, resuming traffic.",
        "PAUSE <timeout> [WRITE|ALL]",
        "    Suspend all, or just write, clients for <timeout> milliseconds.",
        "REPLY (ON|OFF|SKIP)",
        "    Control the replies sent to the current connection.",
        "SETNAME <name>",
        "    Assign the name <name> to the current connection.",
        "SETINFO <option> <value>",
        "    Set client meta attr. Options are:",
        "    * LIB-NAME: the client lib name.",
        "    * LIB-VER: the client lib version.",
        "UNBLOCK <clientid> [TIMEOUT|ERROR]",
        "    Unblock the specified blocked client.",
        "TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> [...]]",
        "         [OPTIN] [OPTOUT] [NOLOOP]",
        "    Control server assisted client side caching.",
        "TRACKINGINFO",
        "    Report tracking status for the current connection.",
        "NO-EVICT (ON|OFF)",
        "    Protect current client connection from eviction. No connection is ever evicted here.",
        "NO-TOUCH (ON|OFF)",
        "    Accepted and shown in CLIENT LIST, but without an effect so far.",
        "HELP",
        "    Print this help.",
    ];
    Value::Array(Some(lines.iter().map(|line| Value::simple(line)).collect()))
}

/// The options of `CLIENT TRACKING`, and the prefixes among them.
fn tracking_options(
    ctx: &ServerContext,
    args: &[Bytes],
) -> Result<(Tracking, Vec<Bytes>), ErrorReply> {
    let mut options = Tracking::default();
    let mut prefixes = Vec::new();
    let mut args = args.iter();
    while let Some(option) = args.next() {
        match ascii_upper(option).as_slice() {
            b"NOLOOP" => options.noloop = true,
            b"BCAST" => options.bcast = true,
            b"OPTIN" => options.optin = true,
            b"OPTOUT" => options.optout = true,
            b"PREFIX" => {
                let prefix = args.next().ok_or_else(ErrorReply::syntax_error)?;
                // It outlives the input that it came with.
                prefixes.push(Bytes::copy_from_slice(prefix));
            }
            b"REDIRECT" => {
                let id = args.next().ok_or_else(ErrorReply::syntax_error)?;
                if options.redirect.is_some() {
                    let message = "A client can only redirect to a single other client";
                    return Err(ErrorReply::err(message));
                }
                let id = parse_i64_strict(id).ok_or_else(ErrorReply::not_an_integer)?;
                let target = by_id(ctx, id).ok_or_else(|| {
                    ErrorReply::err("The client ID you want redirect to does not exist")
                })?;
                options.redirect = Some(target);
            }
            _ => return Err(ErrorReply::syntax_error()),
        }
    }
    Ok((options, prefixes))
}

/// How a client is tracked after a `CLIENT TRACKING ON` with these options. That may not be the first one:
/// `before` is how it is tracked until now.
fn tracked_with(
    mut options: Tracking,
    prefixes: Vec<Bytes>,
    before: Option<&Tracking>,
) -> Result<Tracking, ErrorReply> {
    let changes = |change: fn(&Tracking, &Tracking) -> bool| {
        before.is_some_and(|before| change(before, &options))
    };
    let problem = if !options.bcast && !prefixes.is_empty() {
        Some("PREFIX option requires BCAST mode to be enabled")
    } else if changes(|before, now| before.bcast != now.bcast) {
        Some(
            "You can't switch BCAST mode on/off before disabling tracking for this client, and \
             then re-enabling it with a different mode.",
        )
    } else if options.bcast && (options.optin || options.optout) {
        Some("OPTIN and OPTOUT are not compatible with BCAST")
    } else if options.optin && options.optout {
        Some("You can't specify both OPTIN mode and OPTOUT mode")
    } else if changes(|before, now| before.optin && now.optout || before.optout && now.optin) {
        Some(
            "You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and \
             then re-enabling it with a different mode.",
        )
    } else {
        None
    };
    if let Some(problem) = problem {
        return Err(ErrorReply::err(problem));
    }
    if let Some(before) = before {
        options.prefixes.clone_from(&before.prefixes);
        options.caching = before.caching;
    }
    if options.bcast {
        add_prefixes(&mut options.prefixes, prefixes)?;
    }
    Ok(options)
}

/// Add the prefixes that a `BCAST` client names to those that it has already.
fn add_prefixes(all: &mut BTreeSet<Bytes>, new: Vec<Bytes>) -> Result<(), ErrorReply> {
    let overlap = |prefix: &[u8], which: &str, other: &[u8]| {
        Err(ErrorReply::err(format!(
            "Prefix '{}' overlaps with {which} prefix '{}'. Prefixes for a single client must not \
             overlap.",
            String::from_utf8_lossy(prefix),
            String::from_utf8_lossy(other)
        )))
    };
    for prefix in &new {
        if let Some(existing) = overlapping(all, prefix) {
            return overlap(prefix, "an existing", existing);
        }
    }
    // In order, one that begins with another one comes after it. All between the two begin with it as well.
    let mut order: Vec<usize> = (0..new.len()).collect();
    order.sort_by_key(|&at| &new[at]);
    for pair in order.windows(2) {
        if new[pair[1]].starts_with(&new[pair[0]]) {
            let (first, second) = (pair[0].min(pair[1]), pair[0].max(pair[1]));
            return overlap(&new[first], "another provided", &new[second]);
        }
    }
    if new.is_empty() {
        all.insert(Bytes::new()); // It wants to hear of all keys.
    }
    all.extend(new);
    Ok(())
}

/// The first of the prefixes that some key can begin with as well as with `prefix`.
fn overlapping<'a>(prefixes: &'a BTreeSet<Bytes>, prefix: &[u8]) -> Option<&'a Bytes> {
    // The empty one is there if the client has once wanted to hear of all keys. The others do not overlap
    // each other, so only the neighbours of the new one can overlap it.
    let empty = prefixes.first().filter(|first| first.is_empty());
    let below = (Bound::<&[u8]>::Unbounded, Bound::Excluded(prefix));
    let below = prefixes.range::<[u8], _>(below).next_back();
    let above = (Bound::Included(prefix), Bound::<&[u8]>::Unbounded);
    let above = prefixes.range::<[u8], _>(above).next();
    empty
        .or_else(|| below.filter(|other| prefix.starts_with(other)))
        .or_else(|| above.filter(|other| other.starts_with(prefix)))
}

/// `CLIENT TRACKING <ON|OFF> [REDIRECT <id>] [PREFIX <prefix> ...] [BCAST] [OPTIN] [OPTOUT] [NOLOOP]`:
/// have the server tell the client when something changes that it has read (CLIENT_TRACKING.md).
fn tracking(
    ctx: &ServerContext,
    state: &mut ConnState,
    args: &[Bytes],
) -> Result<Value, ErrorReply> {
    let (options, prefixes) = tracking_options(ctx, &args[1..])?;
    let tracking = if is_on(&args[0])? {
        let before = state.tracking.as_deref();
        Some(tracked_with(options, prefixes, before)?)
    } else {
        None
    };
    state.track(tracking);
    Ok(Value::ok())
}

/// `CLIENT CACHING <YES|NO>`: whether what the next command reads counts. Without it nothing does with
/// `OPTIN`, and everything does with `OPTOUT`.
fn caching(state: &mut ConnState, answer: &[u8]) -> Result<Value, ErrorReply> {
    let Some(tracking) = &mut state.tracking else {
        return Err(ErrorReply::err(
            "CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or \
             OPTOUT mode enabled",
        ));
    };
    let (is_right, message) = match ascii_upper(answer).as_slice() {
        b"YES" => (
            tracking.optin,
            "CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
        ),
        b"NO" => (
            tracking.optout,
            "CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
        ),
        _ => return Err(ErrorReply::syntax_error()),
    };
    if !is_right {
        return Err(ErrorReply::err(message));
    }
    tracking.caching = true;
    Ok(Value::ok())
}

/// The client that hears of the changes instead of this one: 0 if there is none, -1 without tracking.
fn redirection(state: &ConnState) -> i64 {
    state.tracking.as_ref().map_or(-1, |tracking| {
        let target = tracking.redirect.as_ref();
        target.map_or(0, |target| target.id as i64)
    })
}

/// `CLIENT TRACKINGINFO`.
fn tracking_info(state: &ConnState) -> Value {
    let off = Tracking::default();
    let tracking = state.tracking.as_deref().unwrap_or(&off);
    let is_on = state.tracking.is_some();
    let flags = [
        (is_on, "on"),
        (!is_on, "off"),
        (tracking.bcast, "bcast"),
        (tracking.optin, "optin"),
        (tracking.optin && tracking.caching, "caching-yes"),
        (tracking.optout, "optout"),
        (tracking.optout && tracking.caching, "caching-no"),
        (tracking.noloop, "noloop"),
        (tracking.redirect_is_gone, "broken_redirect"),
    ];
    let flags = flags.iter().filter(|(is_set, _)| *is_set);
    let flags = flags.map(|(_, name)| Value::bulk_str(name)).collect();
    let prefixes = tracking.prefixes.iter();
    let prefixes = prefixes.map(|p| Value::bulk(p.clone())).collect();
    Value::Map(vec![
        (Value::bulk_str("flags"), Value::Set(flags)),
        (
            Value::bulk_str("redirect"),
            Value::Integer(redirection(state)),
        ),
        (Value::bulk_str("prefixes"), Value::Array(Some(prefixes))),
    ])
}

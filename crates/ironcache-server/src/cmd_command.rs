// SPDX-License-Identifier: MIT OR Apache-2.0
//! `COMMAND`: what this server can do, for programs to read (PROTOCOL.md, #158).
//!
//! A cluster client (redis-py, go-redis, ioredis) asks for it when it connects. It has to know where the keys
//! of a command are to find the node that has them, and sends no command that it does not find in here.
//!
//! Nothing is described a second time for it. It all comes from the tables that the server itself works with:
//! [`crate::command_spec`], [`crate::subcommands`] and [`crate::acl::categories`]. The replies are those of
//! Redis 7.4, and `tests/differential.rs` compares the two.

use crate::acl::categories::{Category, categories_of, names_in};
use crate::cmd_util::ascii_upper;
use crate::command_spec::{
    Arity, CLIENT_COMMAND_NAMES, CommandSpec, KeySpecKind, client_spec, command_key_positions,
    extract_keys,
};
use crate::glob::glob_match;
use crate::replies::{Allowance, Values};
use crate::route::KeySpec;
use crate::subcommands::{
    SubcommandSpec, everything, full_name, help, no_such, split, subcommand_spec, subcommands_of,
};
use bytes::Bytes;
use ironcache_protocol::{ErrorReply, ProtoVersion, Request, Value, encode_to_vec};
use std::collections::HashMap;

/// `COMMAND` and its subcommands, for a client that has the protocol `proto`.
pub(crate) fn cmd_command(req: &Request, allowance: &Allowance, proto: ProtoVersion) -> Value {
    if req.args.len() == 1 {
        return describe_all();
    }
    let (sub, args) = split(req);
    match (sub.as_slice(), args) {
        (b"COUNT", []) => Value::Integer(CLIENT_COMMAND_NAMES.len() as i64),
        // Summaries and the like, which this server does not have. Clients can do without.
        (b"DOCS", _) => Value::Map(vec![]),
        (b"GETKEYS", [name, ..]) => get_keys(name, args),
        (b"HELP", []) => command_help(),
        (b"INFO", []) => describe_all(),
        (b"INFO", names) => describe_each(names, allowance, proto),
        (b"LIST", filter) => list(filter),
        _ => Value::error(no_such(req)),
    }
}

/// The command called `name`, and that subcommand of it if one is named. `None` if there is no such one.
fn find(
    name: &[u8],
    sub: Option<&[u8]>,
) -> Option<(&'static CommandSpec, Option<&'static SubcommandSpec>)> {
    let spec = client_spec(&ascii_upper(name))?;
    match sub {
        None => Some((spec, None)),
        Some(sub) => subcommand_spec(spec.name, sub).map(|sub| (spec, Some(sub))),
    }
}

/// The same for a whole name, which can be that of a subcommand: `config|get`.
fn find_by_name(name: &[u8]) -> Option<(&'static CommandSpec, Option<&'static SubcommandSpec>)> {
    let mut parts = name.splitn(2, |byte| *byte == b'|');
    find(parts.next()?, parts.next())
}

/// The reply to a bare `COMMAND`: all commands, and with each one its subcommands.
fn describe_all() -> Value {
    let all = CLIENT_COMMAND_NAMES
        .iter()
        .filter_map(|name| client_spec(name));
    Value::Array(Some(all.map(|spec| describe(spec, None)).collect()))
}

/// `COMMAND INFO name [name ...]`: the same about each of these commands. The name may be that of a subcommand
/// (`config|get`), and for one that does not exist there is a nil.
///
/// What there is to say about one command can take 24 KB, and a client can name it any number of times. So each one is only
/// described once, and that is encoded, which is much shorter.
fn describe_each(names: &[Bytes], allowance: &Allowance, proto: ProtoVersion) -> Value {
    let mut descriptions = HashMap::new();
    let mut reply = Values::new(allowance, names.len());
    for name in names {
        let Some((spec, sub)) = find_by_name(name) else {
            reply.add(None);
            continue;
        };
        let description = descriptions
            .entry(full_name(spec.name, sub))
            .or_insert_with(|| {
                let description = encode_to_vec(&describe(spec, sub), proto);
                Bytes::from(description.into_boxed_slice())
            });
        reply.add_encoded(description.clone());
    }
    reply.into_reply()
}

/// What a client needs to know about a command, or about one of its subcommands. Two lists are left empty:
/// the tips, and the detailed places of the keys, of which the three numbers are the short form.
fn describe(spec: &CommandSpec, sub: Option<&SubcommandSpec>) -> Value {
    let arity = match sub.map_or(spec.arity, |sub| sub.arity) {
        Arity::Exact(n) => n as i64,
        Arity::Min(n) => -(n as i64),
    };
    let (first_key, last_key, step, _) = command_key_positions(spec, sub);
    let subcommands = match sub {
        None => subcommands_of(spec.name),
        Some(_) => &[],
    };
    let subcommands = subcommands.iter().map(|sub| describe(spec, Some(sub)));
    let subcommands: Vec<_> = subcommands.collect();
    // With RESP3 this is a set in Redis, even in the place of a list.
    let nothing = || Value::Set(Vec::new());
    Value::Array(Some(vec![
        Value::bulk(full_name(spec.name, sub)),
        Value::Integer(arity),
        flags(spec, sub),
        Value::Integer(first_key),
        Value::Integer(last_key),
        Value::Integer(step),
        categories(spec, sub),
        nothing(),
        nothing(),
        if subcommands.is_empty() {
            nothing()
        } else {
            Value::Array(Some(subcommands))
        },
    ]))
}

/// The flags of a command, in the order in which Redis lists them.
///
/// Redis has some more: for scripts, which there are none of here, and for commands that it runs while it
/// reads its snapshot, when this server does not listen yet.
fn flags(spec: &CommandSpec, sub: Option<&SubcommandSpec>) -> Value {
    let categories = categories_of(spec.name, sub);
    let is = |category| categories.contains(category);
    let (.., has_movable_keys) = command_key_positions(spec, sub);
    let all = [
        ("write", is(Category::Write)),
        ("readonly", is(Category::Read)),
        ("denyoom", spec.denyoom),
        // It only tells when that was.
        ("admin", is(Category::Admin) && spec.name != b"LASTSAVE"),
        ("pubsub", is(Category::Pubsub)),
        ("blocking", is(Category::Blocking)),
        ("fast", is(Category::Fast)),
        (
            "no_auth",
            crate::dispatch::command_allowed_pre_auth(spec.name),
        ),
        ("no_multi", matches!(spec.name, b"SAVE" | b"SHUTDOWN")),
        // The client has to ask `COMMAND GETKEYS` for them.
        ("movablekeys", has_movable_keys),
    ];
    let set = all.into_iter().filter(|(_, is_set)| *is_set);
    Value::Set(set.map(|(flag, _)| Value::simple(flag)).collect())
}

/// The ACL categories of a command.
fn categories(spec: &CommandSpec, sub: Option<&SubcommandSpec>) -> Value {
    let categories = categories_of(spec.name, sub);
    let names = Category::all()
        .iter()
        .filter(|category| categories.contains(**category))
        .map(|category| Value::SimpleString(format!("@{}", category.name())));
    Value::Set(names.collect())
}

/// `COMMAND GETKEYS command [arg ...]`: the keys in it. They are found as when the command is run.
fn get_keys(name: &[u8], command: &[Bytes]) -> Value {
    let refuse = |why| Value::error(ErrorReply::err(why));
    let has_subcommands = !subcommands_of(&ascii_upper(name)).is_empty();
    let sub = command.get(1).filter(|_| has_subcommands);
    let Some((spec, sub)) = find(name, sub.map(|sub| &sub[..])) else {
        return refuse("Invalid command specified");
    };
    // A channel is shown in the place of a key, so that clients find its node. But it is none.
    let is_channel = matches!(
        spec.key_spec,
        KeySpecKind::ShardChannel | KeySpecKind::ShardChannels
    );
    let (first_key, _, _, has_movable_keys) = command_key_positions(spec, sub);
    if is_channel || (first_key == 0 && !has_movable_keys) {
        return Value::error(ErrorReply::command_no_key_args());
    }
    let arity = sub.map_or(spec.arity, |sub| sub.arity);
    if !arity.accepts(command.len()) {
        return refuse("Invalid number of arguments specified for command");
    }
    let request = Request {
        args: command.to_vec(),
    };
    let keys = match extract_keys(spec.key_spec, &request) {
        KeySpec::None => return refuse("Invalid arguments specified for command"),
        KeySpec::One(key) => vec![key],
        KeySpec::Many(keys) => keys,
    };
    let keys = keys.into_iter().map(|key| Value::bulk(key.to_vec()));
    Value::Array(Some(keys.collect()))
}

/// `COMMAND LIST [FILTERBY MODULE name | ACLCAT category | PATTERN pattern]`: the names of the commands and
/// of all subcommands.
fn list(filter: &[Bytes]) -> Value {
    let all = || everything().map(|(command, sub)| full_name(command, sub));
    let names: Vec<_> = match filter {
        [] => all().collect(),
        [word, kind, value] if word.eq_ignore_ascii_case(b"FILTERBY") => {
            match ascii_upper(kind).as_slice() {
                // There are no modules.
                b"MODULE" => Vec::new(),
                b"ACLCAT" => {
                    let category = std::str::from_utf8(value).ok();
                    category
                        .and_then(Category::from_name)
                        .map_or_else(Vec::new, names_in)
                }
                b"PATTERN" => {
                    let pattern = value.to_ascii_lowercase();
                    all()
                        .filter(|name| glob_match(&pattern, name.as_bytes()))
                        .collect()
                }
                _ => return Value::error(ErrorReply::syntax_error()),
            }
        }
        _ => return Value::error(ErrorReply::syntax_error()),
    };
    Value::Array(Some(names.into_iter().map(Value::bulk).collect()))
}

fn command_help() -> Value {
    help(
        "COMMAND",
        &[
            "(no subcommand)",
            "    Return details about all Redis commands.",
            "COUNT",
            "    Return the total number of commands in this Redis server.",
            "LIST",
            "    Return a list of all commands in this Redis server.",
            "INFO [<command-name> ...]",
            "    Return details about multiple Redis commands.",
            "    If no command names are given, documentation details for all",
            "    commands are returned.",
            "DOCS [<command-name> ...]",
            "    Return documentation details about multiple Redis commands.",
            "    If no command names are given, documentation details for all",
            "    commands are returned.",
            "GETKEYS <full-command>",
            "    Return the keys from a full Redis command.",
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ProtoVersion::{Resp2, Resp3};

    /// The reply to `line` for a client with this protocol, if it may have so many bytes.
    fn reply_to(line: &str, limit: u64, proto: ProtoVersion) -> Value {
        let args = line
            .split(' ')
            .map(|word| Bytes::copy_from_slice(word.as_bytes()));
        let request = Request {
            args: args.collect(),
        };
        cmd_command(&request, &Allowance::new(limit), proto)
    }

    /// The reply to `line`, written in short ([`show`]).
    fn ask(line: &str) -> String {
        show(&reply_to(line, 0, Resp2))
    }

    /// What there is to say about a command.
    fn description(name: &str) -> Value {
        let (spec, sub) = find_by_name(name.as_bytes()).expect("there is such a command");
        describe(spec, sub)
    }

    /// A list as `[…]`, a set as `{…}`, an error as `-…`, and what is encoded as it is.
    fn show(value: &Value) -> String {
        let all = |items: &[Value]| items.iter().map(show).collect::<Vec<_>>().join(" ");
        match value {
            Value::SimpleString(text) => text.clone(),
            Value::BulkString(Some(text)) => String::from_utf8_lossy(text).into_owned(),
            Value::Integer(number) => number.to_string(),
            Value::Array(Some(items)) => format!("[{}]", all(items)),
            Value::Set(items) => format!("{{{}}}", all(items)),
            Value::Map(entries) if entries.is_empty() => "(empty map)".to_owned(),
            Value::Null => "null".to_owned(),
            Value::Encoded(reply) => String::from_utf8_lossy(reply).into_owned(),
            Value::Error(error) => error.line(),
            other => panic!("no other kind of value belongs here: {other:?}"),
        }
    }

    #[test]
    fn a_command_is_described_as_in_redis() {
        for (name, expected) in [
            (
                "get",
                "[get 2 {readonly fast} 1 1 1 {@read @string @fast} {} {} {}]",
            ),
            (
                "SET",
                "[set -3 {write denyoom} 1 1 1 {@write @string @slow} {} {} {}]",
            ),
            // Every other word is a key, all but the last word are, and the client has to ask.
            (
                "mset",
                "[mset -3 {write denyoom} 1 -1 2 {@write @string @slow} {} {} {}]",
            ),
            (
                "blpop",
                "[blpop -3 {write blocking} 1 -2 1 {@write @list @slow @blocking} {} {} {}]",
            ),
            (
                "zunion",
                "[zunion -3 {readonly movablekeys} 0 0 0 {@read @sortedset @slow} {} {} {}]",
            ),
            // Clients find the node of the channel as they find that of a key.
            (
                "spublish",
                "[spublish 3 {pubsub fast} 1 1 1 {@pubsub @fast} {} {} {}]",
            ),
            (
                "auth",
                "[auth -2 {fast no_auth} 0 0 0 {@fast @connection} {} {} {}]",
            ),
            (
                "save",
                "[save 1 {admin no_multi} 0 0 0 {@admin @slow @dangerous} {} {} {}]",
            ),
            (
                "lastsave",
                "[lastsave 1 {fast} 0 0 0 {@admin @fast @dangerous} {} {} {}]",
            ),
            (
                "config|get",
                "[config|get -3 {admin} 0 0 0 {@admin @slow @dangerous} {} {} {}]",
            ),
            (
                "Memory|Usage",
                "[memory|usage -3 {readonly} 2 2 1 {@read @slow} {} {} {}]",
            ),
        ] {
            assert_eq!(show(&description(name)), expected);
        }
        // With its subcommands.
        assert_eq!(
            show(&description("slowlog")),
            "[slowlog -2 {} 0 0 0 {@slow} {} {} [\
             [slowlog|get -2 {admin} 0 0 0 {@admin @slow @dangerous} {} {} {}] \
             [slowlog|help 2 {} 0 0 0 {@slow} {} {} {}] \
             [slowlog|len 2 {admin} 0 0 0 {@admin @slow @dangerous} {} {} {}] \
             [slowlog|reset 2 {admin} 0 0 0 {@admin @slow @dangerous} {} {} {}]]]"
        );
    }

    /// However often a client names it, and in whatever letters.
    #[test]
    fn a_command_is_described_once() {
        let line = "COMMAND INFO get config GET nosuch config|get Config|GET get";
        for proto in [Resp2, Resp3] {
            let encoded = |name| Value::Encoded(encode_to_vec(&description(name), proto).into());
            let [get, config, config_get] = ["get", "config", "config|get"].map(encoded);
            let reply = reply_to(line, 0, proto);
            let expected = [
                &get,
                &config,
                &get,
                &Value::Null,
                &config_get,
                &config_get,
                &get,
            ];
            assert_eq!(reply, Value::Array(Some(expected.map(Value::clone).into())));

            let Value::Array(Some(parts)) = reply else {
                unreachable!()
            };
            let places = parts.iter().map(|part| match part {
                Value::Encoded(description) => Some(description.as_ptr()),
                _ => None,
            });
            let places: Vec<_> = places.collect();
            assert!([2, 6].map(|again| places[again]) == [places[0]; 2]);
            assert_eq!(places[5], places[4]);

            // Each time counts, because the client gets it. A nil is `$-1` and the end of its line.
            let length = |part: &Value| encode_to_vec(part, proto).len() as u64;
            let length = 3 * length(&get) + length(&config) + 2 * length(&config_get) + 5;
            assert!(matches!(reply_to(line, length, proto), Value::Array(_)));
            let too_long = ErrorReply::reply_too_long(length - 1);
            assert_eq!(reply_to(line, length - 1, proto), Value::error(too_long));
        }
    }

    #[test]
    fn what_does_not_exist_is_null() {
        for name in [
            "nosuch",
            "config|bogus",
            "config|",
            "config|get|x",
            "get|x",
            "|",
            // The shards use it among themselves.
            "__ICPUBLISH",
        ] {
            assert_eq!(ask(&format!("COMMAND INFO {name}")), "[null]", "{name}");
        }
        assert!(ask("COMMAND INFO nosuch get").starts_with("[null *10\r\n$3\r\nget\r\n:2\r\n"));
    }

    #[test]
    fn all_commands_are_told() {
        let count = CLIENT_COMMAND_NAMES.len();
        assert_eq!(ask("COMMAND COUNT"), count.to_string());
        let Value::Array(Some(all)) = describe_all() else {
            panic!("not a list");
        };
        assert_eq!(all.len(), count);
        assert!(!all.contains(&Value::Null));
        assert_eq!(ask("COMMAND INFO"), ask("COMMAND"));
        assert_eq!(ask("COMMAND DOCS"), "(empty map)");
        assert_eq!(ask("COMMAND DOCS get set"), "(empty map)");
        assert!(ask("COMMAND HELP").starts_with("[COMMAND <subcommand> "));
    }

    #[test]
    fn names_can_be_filtered() {
        let all = ask("COMMAND LIST");
        let names: Vec<_> = all[1..all.len() - 1].split(' ').collect();
        assert_eq!(names.len(), everything().count());
        for name in ["get", "config", "config|get", "client|no-evict"] {
            assert!(names.contains(&name), "{name}");
        }

        let some = |filter: &str| ask(&format!("COMMAND LIST FILTERBY {filter}"));
        assert_eq!(
            some("PATTERN M?[MO]*"),
            "[memory memory|doctor memory|help memory|stats memory|usage]"
        );
        assert_eq!(some("pattern nosuch"), "[]");
        assert_eq!(
            some("ACLCAT hyperloglog"),
            "[pfadd pfcount pfmerge pfdebug]"
        );
        assert_eq!(some("aclcat nosuch"), "[]");
        assert_eq!(some("MODULE nosuch"), "[]");
        for line in [
            "COMMAND LIST x",
            "COMMAND LIST FILTERBY",
            "COMMAND LIST FILTERBY PATTERN",
            "COMMAND LIST FILTERBY PATTERN a b",
            "COMMAND LIST FILTERBY NOSUCH a",
        ] {
            assert_eq!(ask(line), "-ERR syntax error", "{line}");
        }
    }

    #[test]
    fn the_keys_of_a_command_are_found() {
        for (command, keys) in [
            ("get a", "[a]"),
            ("mset a 1 b 2", "[a b]"),
            ("ZUNIONSTORE to 2 a b WEIGHTS 1 2", "[to a b]"),
            ("sort a by b get c store to", "[a to]"),
            ("blmpop 0 2 a b left", "[a b]"),
            ("object encoding a", "[a]"),
            ("memory usage a samples 5", "[a]"),
            ("pfdebug encoding a", "[a]"),
        ] {
            assert_eq!(
                ask(&format!("COMMAND GETKEYS {command}")),
                keys,
                "{command}"
            );
        }
        let no_such = "-ERR Invalid command specified";
        let no_keys = "-ERR The command has no key arguments";
        let wrong_number = "-ERR Invalid number of arguments specified for command";
        for (command, error) in [
            ("nosuch a", no_such),
            ("object nosuch a", no_such),
            ("__ICEXISTS a", no_such),
            ("ping", no_keys),
            ("object help", no_keys),
            ("object", no_keys),
            ("config get a", no_keys),
            ("debug object a", no_keys),
            ("spublish channel message", no_keys),
            // This comes before the number of words.
            ("ping a b c", no_keys),
            ("get", wrong_number),
            ("get a b", wrong_number),
            ("object encoding", wrong_number),
            ("memory usage", wrong_number),
            ("zunion x a", "-ERR Invalid arguments specified for command"),
        ] {
            assert_eq!(
                ask(&format!("COMMAND GETKEYS {command}")),
                error,
                "{command}"
            );
        }
    }
}

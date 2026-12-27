// SPDX-License-Identifier: MIT OR Apache-2.0
//! The subcommands of commands like `CONFIG` and `CLIENT`: which there are, how many words they take, and
//! which ACL categories they are in.
//!
//! One that is not in here does not exist: [`crate::command_spec::check`] refuses it before anybody else
//! sees it, no user can be given the right to it, and `COMMAND` does not show it.
//!
//! Everything in here is as in Redis (`COMMAND INFO config|get`); `tests/differential.rs` compares the two.
//! A mistake in the categories would give somebody rights that they must not have. A user without
//! `@dangerous` must neither change the server nor see what the others do on it: `CLIENT LIST` shows their
//! addresses and `SLOWLOG GET` their keys, so both are dangerous, although they only look.
//!
//! `DEBUG` is missing, as in Redis: it looks at its words itself.

use crate::acl::Category;
use crate::cmd_util::{UpperToken, ascii_upper};
use crate::command_spec::Arity::{self, Exact, Min};
use crate::command_spec::CLIENT_COMMAND_NAMES;
use bytes::Bytes;
use ironcache_protocol::{ErrorReply, Request, Value};

/// One subcommand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubcommandSpec {
    /// Its name in upper case, without that of the command.
    pub name: &'static [u8],
    /// How many words it takes, both names included.
    pub arity: Arity,
    /// The ACL categories it is in, besides `@slow`, in which they all are.
    pub categories: &'static [Category],
}

impl SubcommandSpec {
    /// Whether the word after its name is a key.
    #[must_use]
    pub fn reads_a_key(&self) -> bool {
        self.categories.contains(&Category::Read)
    }
}

const fn sub(name: &'static [u8], arity: Arity, categories: &'static [Category]) -> SubcommandSpec {
    SubcommandSpec {
        name,
        arity,
        categories,
    }
}

/// For everybody.
const ANYBODY: &[Category] = &[];
/// Only for those who run the server.
const ADMINS: &[Category] = &[Category::Admin, Category::Dangerous];

const ACL: &[SubcommandSpec] = &[
    sub(b"CAT", Min(2), ANYBODY),
    sub(b"DELUSER", Min(3), ADMINS),
    sub(b"GENPASS", Min(2), ANYBODY),
    sub(b"GETUSER", Exact(3), ADMINS),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"LIST", Exact(2), ADMINS),
    sub(b"LOAD", Exact(2), ADMINS),
    sub(b"SAVE", Exact(2), ADMINS),
    sub(b"SETUSER", Min(3), ADMINS),
    sub(b"USERS", Exact(2), ADMINS),
    sub(b"WHOAMI", Exact(2), ANYBODY),
];

const CONNECTION: &[Category] = &[Category::Connection];
const CONNECTION_ADMINS: &[Category] =
    &[Category::Connection, Category::Admin, Category::Dangerous];

/// `NO-EVICT` exempts a client from a limit, so it is dangerous. `NO-TOUCH`, which looks like it, is only
/// about the client's own reads.
const CLIENT: &[SubcommandSpec] = &[
    sub(b"CACHING", Exact(3), CONNECTION),
    sub(b"GETNAME", Exact(2), CONNECTION),
    sub(b"GETREDIR", Exact(2), CONNECTION),
    sub(b"HELP", Exact(2), CONNECTION),
    sub(b"ID", Exact(2), CONNECTION),
    sub(b"INFO", Exact(2), CONNECTION),
    sub(b"KILL", Min(3), CONNECTION_ADMINS),
    sub(b"LIST", Min(2), CONNECTION_ADMINS),
    sub(b"NO-EVICT", Exact(3), CONNECTION_ADMINS),
    sub(b"NO-TOUCH", Exact(3), CONNECTION),
    sub(b"PAUSE", Min(3), CONNECTION_ADMINS),
    sub(b"REPLY", Exact(3), CONNECTION),
    sub(b"SETINFO", Exact(4), CONNECTION),
    sub(b"SETNAME", Exact(3), CONNECTION),
    sub(b"TRACKING", Min(3), CONNECTION),
    sub(b"TRACKINGINFO", Exact(2), CONNECTION),
    sub(b"UNBLOCK", Min(3), CONNECTION_ADMINS),
    sub(b"UNPAUSE", Exact(2), CONNECTION_ADMINS),
];

/// `REBALANCE` and `RECOVER` are ours, `MIGRATESLOTS` and `CANCELSLOTMIGRATIONS` are from Valkey 9. `REPLICATE` takes more words
/// than in Redis, too: `<node-id> <slot> [<slot> ...]`.
const CLUSTER: &[SubcommandSpec] = &[
    sub(b"ADDSLOTS", Min(3), ADMINS),
    sub(b"ADDSLOTSRANGE", Min(4), ADMINS),
    sub(b"BUMPEPOCH", Exact(2), ADMINS),
    sub(b"CANCELSLOTMIGRATIONS", Exact(2), ADMINS),
    sub(b"COUNTKEYSINSLOT", Exact(3), ANYBODY),
    sub(b"DELSLOTS", Min(3), ADMINS),
    sub(b"DELSLOTSRANGE", Min(4), ADMINS),
    sub(b"FAILOVER", Min(2), ADMINS),
    sub(b"FLUSHSLOTS", Exact(2), ADMINS),
    sub(b"FORGET", Exact(3), ADMINS),
    sub(b"GETKEYSINSLOT", Exact(4), ANYBODY),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"INFO", Exact(2), ANYBODY),
    sub(b"KEYSLOT", Exact(3), ANYBODY),
    sub(b"MEET", Min(4), ADMINS),
    sub(b"MIGRATESLOTS", Min(4), ADMINS),
    sub(b"MYID", Exact(2), ANYBODY),
    sub(b"NODES", Exact(2), ANYBODY),
    sub(b"REBALANCE", Min(2), ADMINS),
    sub(b"RECOVER", Exact(2), ADMINS),
    sub(b"REPLICATE", Min(3), ADMINS),
    sub(b"RESET", Min(2), ADMINS),
    sub(b"SET-CONFIG-EPOCH", Exact(3), ADMINS),
    sub(b"SETSLOT", Min(4), ADMINS),
    sub(b"SHARDS", Exact(2), ANYBODY),
    sub(b"SLOTS", Exact(2), ANYBODY),
];

const COMMAND: &[SubcommandSpec] = &[
    sub(b"COUNT", Exact(2), CONNECTION),
    sub(b"DOCS", Min(2), CONNECTION),
    sub(b"GETKEYS", Min(3), CONNECTION),
    sub(b"HELP", Exact(2), CONNECTION),
    sub(b"INFO", Min(2), CONNECTION),
    sub(b"LIST", Min(2), CONNECTION),
];

const CONFIG: &[SubcommandSpec] = &[
    sub(b"GET", Min(3), ADMINS),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"RESETSTAT", Exact(2), ADMINS),
    sub(b"REWRITE", Exact(2), ADMINS),
    sub(b"SET", Min(4), ADMINS),
];

/// From Redis 8.6.
const HOTKEYS: &[SubcommandSpec] = &[
    sub(b"GET", Exact(2), ADMINS),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"RESET", Exact(2), ADMINS),
    sub(b"START", Min(2), ADMINS),
    sub(b"STOP", Exact(2), ADMINS),
];

const LATENCY: &[SubcommandSpec] = &[
    sub(b"DOCTOR", Exact(2), ADMINS),
    sub(b"GRAPH", Exact(3), ADMINS),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"HISTORY", Exact(3), ADMINS),
    sub(b"LATEST", Exact(2), ADMINS),
    sub(b"RESET", Min(2), ADMINS),
];

const MEMORY: &[SubcommandSpec] = &[
    sub(b"DOCTOR", Exact(2), ANYBODY),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"STATS", Exact(2), ANYBODY),
    sub(b"USAGE", Min(3), &[Category::Read]),
];

const KEYSPACE: &[Category] = &[Category::Keyspace];
const KEYSPACE_READ: &[Category] = &[Category::Keyspace, Category::Read];

const OBJECT: &[SubcommandSpec] = &[
    sub(b"ENCODING", Exact(3), KEYSPACE_READ),
    sub(b"FREQ", Exact(3), KEYSPACE_READ),
    sub(b"HELP", Exact(2), KEYSPACE),
    sub(b"IDLETIME", Exact(3), KEYSPACE_READ),
    sub(b"REFCOUNT", Exact(3), KEYSPACE_READ),
];

const CHANNELS: &[Category] = &[Category::Pubsub];

const PUBSUB: &[SubcommandSpec] = &[
    sub(b"CHANNELS", Min(2), CHANNELS),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"NUMPAT", Exact(2), CHANNELS),
    sub(b"NUMSUB", Min(2), CHANNELS),
    sub(b"SHARDCHANNELS", Min(2), CHANNELS),
    sub(b"SHARDNUMSUB", Min(2), CHANNELS),
];

const SLOWLOG: &[SubcommandSpec] = &[
    sub(b"GET", Min(2), ADMINS),
    sub(b"HELP", Exact(2), ANYBODY),
    sub(b"LEN", Exact(2), ADMINS),
    sub(b"RESET", Exact(2), ADMINS),
];

/// The subcommands of `cmd_upper`. None for a command that is one by itself.
#[must_use]
pub fn subcommands_of(cmd_upper: &[u8]) -> &'static [SubcommandSpec] {
    match cmd_upper {
        b"ACL" => ACL,
        b"CLIENT" => CLIENT,
        b"CLUSTER" => CLUSTER,
        b"COMMAND" => COMMAND,
        b"CONFIG" => CONFIG,
        b"HOTKEYS" => HOTKEYS,
        b"LATENCY" => LATENCY,
        b"MEMORY" => MEMORY,
        b"OBJECT" => OBJECT,
        b"PUBSUB" => PUBSUB,
        b"SLOWLOG" => SLOWLOG,
        _ => &[],
    }
}

/// All commands of clients, and after each one its subcommands.
pub fn everything() -> impl Iterator<Item = (&'static [u8], Option<&'static SubcommandSpec>)> {
    CLIENT_COMMAND_NAMES.iter().flat_map(|&command| {
        let subcommands = subcommands_of(command).iter().map(Some);
        let all = std::iter::once(None).chain(subcommands);
        all.map(move |sub| (command, sub))
    })
}

/// The subcommand `name`, in upper or lower case, of `cmd_upper`.
#[must_use]
pub fn subcommand_spec(cmd_upper: &[u8], name: &[u8]) -> Option<&'static SubcommandSpec> {
    let mut all = subcommands_of(cmd_upper).iter();
    all.find(|sub| sub.name.eq_ignore_ascii_case(name))
}

/// What users call a command and one of its subcommands: `config|get`.
#[must_use]
pub fn full_name(cmd_upper: &[u8], subcommand: Option<&SubcommandSpec>) -> String {
    let mut name = String::from_utf8_lossy(cmd_upper).to_lowercase();
    if let Some(sub) = subcommand {
        name.push('|');
        name.push_str(&String::from_utf8_lossy(sub.name).to_lowercase());
    }
    name
}

/// What users call the thing that `request` asks for. `cmd_upper` is its first word in upper case.
#[must_use]
pub fn name_of(cmd_upper: &[u8], request: &Request) -> String {
    let word = request.args.get(1);
    full_name(
        cmd_upper,
        word.and_then(|name| subcommand_spec(cmd_upper, name)),
    )
}

/// The subcommand that `request` asks for, in upper case, and the words after it.
///
/// [`crate::command_spec::check`] has counted the words, but whoever takes them out does it with a pattern
/// all the same: a panic would end the server.
#[must_use]
pub fn split(request: &Request) -> (UpperToken, &[Bytes]) {
    match request.args.get(1..) {
        Some([name, words @ ..]) => (ascii_upper(name), words),
        _ => (ascii_upper(b""), &[]),
    }
}

/// The reply to a subcommand that does not exist.
#[must_use]
pub fn no_such(request: &Request) -> ErrorReply {
    let (command, name) = names(request);
    ErrorReply::no_such_subcommand(&command, &name)
}

/// The reply of a command that finds out by itself that it cannot do anything with its words. In Redis that
/// is `DEBUG`, and those subcommands for which the table only says how many words they need at least.
#[must_use]
pub fn syntax_error(request: &Request) -> ErrorReply {
    let (command, name) = names(request);
    ErrorReply::unknown_subcommand(&command, &name)
}

/// The first two words of `request` as the client wrote them.
fn names(request: &Request) -> (String, String) {
    let word = |i: usize| {
        let word = request
            .args
            .get(i)
            .map(|word| String::from_utf8_lossy(word));
        word.unwrap_or_default().into_owned()
    };
    (word(0), word(1))
}

/// The reply to `CONFIG HELP` and its like: `lines`, and around them what is the same for all.
#[must_use]
pub fn help(command: &str, lines: &[&str]) -> Value {
    let first = format!("{command} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:");
    let last = ["HELP", "    Print this help."];
    let all = std::iter::once(first.as_str())
        .chain(lines.iter().copied())
        .chain(last);
    Value::Array(Some(all.map(Value::simple).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command_spec::spec_of;

    #[test]
    fn every_subcommand_has_a_name_of_its_own_and_room_for_it() {
        let with_some = CLIENT_COMMAND_NAMES
            .iter()
            .filter(|name| !subcommands_of(name).is_empty());
        assert_eq!(with_some.count(), 11);
        for command in CLIENT_COMMAND_NAMES {
            let all = subcommands_of(command);
            // Sorted, so none is there twice.
            assert!(all.is_sorted_by(|a, b| a.name < b.name));
            for sub in all {
                let name = full_name(command, Some(sub));
                assert_eq!(sub.name, sub.name.to_ascii_uppercase(), "{name}");
                assert!(!sub.arity.accepts(1), "{name}");
                assert_eq!(subcommand_spec(command, sub.name), Some(sub), "{name}");
                let in_lower_case = sub.name.to_ascii_lowercase();
                assert_eq!(subcommand_spec(command, &in_lower_case), Some(sub));
            }
            if !all.is_empty() {
                let help = subcommand_spec(command, b"HELP").unwrap();
                assert_eq!(help.arity, Exact(2));
                // `COMMAND` is one by itself, too.
                let alone = spec_of(command).unwrap().arity.accepts(1);
                assert_eq!(alone, *command == b"COMMAND");
            }
        }
        assert_eq!(subcommand_spec(b"CONFIG", b"BOGUS"), None);
        assert_eq!(subcommand_spec(b"GET", b"GET"), None);
    }

    #[test]
    fn names_are_written_as_in_redis() {
        let get = subcommand_spec(b"CONFIG", b"get");
        assert_eq!(full_name(b"CONFIG", get), "config|get");
        assert_eq!(full_name(b"CONFIG", None), "config");
    }

    #[test]
    fn what_shows_others_or_changes_the_server_is_only_for_admins() {
        // The ones that may be used without `@dangerous`. Whoever adds one has to be sure that it neither
        // changes anything for others nor tells about them.
        let is_harmless = |sub: &SubcommandSpec| {
            !sub.categories.contains(&Category::Dangerous) && sub.name != b"HELP"
        };
        let harmless: Vec<_> = everything()
            .filter(|(_, sub)| sub.is_some_and(is_harmless))
            .map(|(command, sub)| full_name(command, sub))
            .collect();
        assert_eq!(
            harmless.join(" "),
            "client|caching client|getname client|getredir client|id client|info client|no-touch \
             client|reply client|setinfo client|setname client|tracking client|trackinginfo \
             command|count command|docs command|getkeys command|info command|list \
             memory|doctor memory|stats memory|usage \
             cluster|countkeysinslot cluster|getkeysinslot cluster|info cluster|keyslot \
             cluster|myid cluster|nodes cluster|shards cluster|slots \
             object|encoding object|freq object|idletime object|refcount \
             pubsub|channels pubsub|numpat pubsub|numsub pubsub|shardchannels pubsub|shardnumsub \
             acl|cat acl|genpass acl|whoami"
        );
    }

    #[test]
    fn help_begins_and_ends_the_same_way_for_all() {
        let Value::Array(Some(lines)) = help("CONFIG", &["GET <pattern>", "    Return it."]) else {
            panic!("not a list");
        };
        let expected = [
            "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "GET <pattern>",
            "    Return it.",
            "HELP",
            "    Print this help.",
        ];
        assert_eq!(lines, expected.map(Value::simple));
    }
}

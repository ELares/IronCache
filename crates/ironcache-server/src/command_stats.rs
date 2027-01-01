// SPDX-License-Identifier: MIT OR Apache-2.0
//! What INFO tells about the commands that have run (`# Commandstats`) and about the errors that clients got
//! (`# Errorstats`).
//!
//! Each shard counts for itself, in `ironcache_observe`, which doesn't know any names. So every command and
//! every subcommand has a number here.

use crate::cmd_util::ascii_upper;
use crate::command_spec::check;
use crate::dispatch::ServerContext;
use crate::replies::{Allowance, length_of_reply};
use crate::subcommands::{everything, full_name, subcommands_of};
use core::fmt::Write;
use core::hash::{BuildHasherDefault, Hasher};
use ironcache_observe::CmdStat;
use ironcache_protocol::{ErrorCode, ProtoVersion, Request, Value, encode_to_vec};
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

struct Numbers {
    /// The name for each number. The first one stands for no command.
    names: Vec<String>,
    /// The number of each command. Those of its subcommands follow, in the order of their table.
    commands: HashMap<&'static [u8], usize, BuildHasherDefault<NameHasher>>,
}

/// A quick hash for the names of commands (FNV-1a), since every command that runs is looked up. The names are always the same
/// ones, so nobody can slow this down by choosing them.
struct NameHasher(u64);

impl Default for NameHasher {
    fn default() -> Self {
        NameHasher(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for NameHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }

    /// How long the name is. It makes no difference.
    fn write_usize(&mut self, _: usize) {}

    fn finish(&self) -> u64 {
        self.0
    }
}

fn numbers() -> &'static Numbers {
    static NUMBERS: OnceLock<Numbers> = OnceLock::new();
    NUMBERS.get_or_init(|| {
        let mut names = vec!["NULL".to_owned()];
        let mut commands = HashMap::default();
        for (command, sub) in everything() {
            if sub.is_none() {
                commands.insert(command, names.len());
            }
            names.push(full_name(command, sub));
        }
        Numbers { names, commands }
    })
}

/// The number of the command or subcommand that `request` asks for, 0 if there is no such one.
#[must_use]
pub fn command_number(cmd_upper: &[u8], request: &Request) -> usize {
    let Some(&number) = numbers().commands.get(cmd_upper) else {
        return 0;
    };
    let subcommands = subcommands_of(cmd_upper);
    match request.args.get(1) {
        Some(word) if !subcommands.is_empty() => {
            let mut names = subcommands.iter().map(|sub| sub.name);
            let place = names.position(|name| name.eq_ignore_ascii_case(word));
            place.map_or(0, |place| number + 1 + place)
        }
        _ => number,
    }
}

/// The name for a [`command_number`], as Redis writes it: `get`, `client|list`, or `NULL` for 0.
#[must_use]
pub fn command_name(number: usize) -> &'static str {
    numbers().names.get(number).map_or("NULL", String::as_str)
}

/// What has come of a command, as INFO tells it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It has run, and its reply is no error.
    Worked,
    /// It has begun, but its reply is an error.
    Failed(ErrorCode),
    /// It has not even begun.
    Refused(ErrorCode),
}

impl Outcome {
    /// `reply` is the encoded reply to `request`.
    #[must_use]
    pub fn of(request: &Request, reply: &[u8]) -> Self {
        match ErrorCode::of(reply) {
            None => Outcome::Worked,
            Some(code) if was_refused(&ascii_upper(request.command()), request, reply) => {
                Outcome::Refused(code)
            }
            Some(code) => Outcome::Failed(code),
        }
    }
}

/// A command of a transaction that has run. It counts from then on, not when it is queued, and like any other: with its
/// own time, and with what has come of it. This is what somebody has to know who counts it, once the transaction is over.
#[derive(Clone, Debug)]
pub struct Ran {
    /// Which command it was ([`command_number`]).
    pub number: usize,
    /// So many microseconds it took.
    pub elapsed_us: u64,
    pub outcome: Outcome,
    /// The limit of the slow log when it had run.
    pub slow_threshold: i64,
    /// How long its reply is. This is 0 if nobody wants to know it (`HOTKEYS`).
    pub reply_bytes: u64,
    /// The command itself. There may be a large value in it, which should not be in memory twice until the transaction is
    /// over. So this is only here if somebody is going to look at it: it was slow, or `HOTKEYS` wants to know its keys.
    pub request: Option<Request>,
}

impl Ran {
    /// `request` has run for a client with this protocol, and `took` so long. Returns what the client gets as well, which is
    /// what is kept of `reply` ([`Allowance::keep`]).
    #[must_use]
    pub fn new(
        ctx: &ServerContext,
        request: Request,
        reply: Value,
        took: Duration,
        allowance: &Allowance,
        proto: ProtoVersion,
    ) -> (Value, Self) {
        let outcome = match &reply {
            Value::Error(_) => Outcome::of(&request, &encode_to_vec(&reply, proto)),
            Value::Encoded(encoded) => Outcome::of(&request, encoded),
            _ => Outcome::Worked,
        };
        let reply = allowance.keep(reply, proto);
        let elapsed_us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        let slow_threshold = ctx.slowlog.log_slower_than_micros();
        let is_slow = u64::try_from(slow_threshold).is_ok_and(|least| elapsed_us >= least);
        let wants_keys = ctx.hotkeys.is_active();
        let ran = Ran {
            number: command_number(&ascii_upper(request.command()), &request),
            elapsed_us,
            outcome,
            slow_threshold,
            reply_bytes: if wants_keys {
                length_of_reply(&reply, proto)
            } else {
                0
            },
            request: Some(request).filter(|_| is_slow || wants_keys),
        };
        (reply, ran)
    }
}

/// Whether `error`, which is the reply to `request`, means that the command has not even begun. INFO tells
/// that apart from one that failed while it ran.
fn was_refused(cmd_upper: &[u8], request: &Request, error: &[u8]) -> bool {
    let means_refused = |code| {
        matches!(
            code,
            ErrorCode::NoAuth
                | ErrorCode::NoPerm
                | ErrorCode::Loading
                | ErrorCode::Oom
                | ErrorCode::NoReplicas
                | ErrorCode::ReadOnly
                | ErrorCode::Moved
                | ErrorCode::Ask
                | ErrorCode::TryAgain
                | ErrorCode::CrossSlot
                | ErrorCode::ClusterDown
        )
    };
    // What an `EXEC` gets that is refused, whatever the reason is, what a client gets that has subscribed to
    // something and asks for something else, and what cannot be in a transaction.
    let has_text = error.starts_with(b"-EXECABORT Transaction discarded because of: ")
        || error.starts_with(b"-ERR Can't execute '")
        || error.starts_with(b"-ERR Command not allowed inside a transaction")
        || error.ends_with(b" is not allowed in transactions\r\n");
    has_text
        || ErrorCode::of(error).is_some_and(means_refused)
        || check(cmd_upper, request).is_err()
}

/// Write the lines of `# Commandstats`: one for each command that somebody has sent, sorted by name.
/// `stats` has the figures of each [`command_number`] in its place.
pub(crate) fn render_command_stats(out: &mut String, stats: &[CmdStat]) {
    let mut lines: Vec<_> = numbers()
        .names
        .iter()
        .zip(stats)
        .filter(|(_, stat)| stat.calls + stat.rejected_calls > 0)
        .collect();
    lines.sort_unstable_by_key(|&(name, _)| name);
    for (name, stat) in lines {
        let per_call = if stat.calls == 0 {
            0.0
        } else {
            stat.usec as f64 / stat.calls as f64
        };
        let _ = write!(
            out,
            "cmdstat_{name}:calls={},usec={},usec_per_call={per_call:.2},rejected_calls={},failed_calls={}\r\n",
            stat.calls, stat.usec, stat.rejected_calls, stat.failed_calls
        );
    }
}

/// Write the lines of `# Errorstats`: how many errors of each kind clients have been sent, by the first word
/// of the error. `counts` has the number of each [`ErrorCode`] in its place.
pub(crate) fn render_error_stats(out: &mut String, counts: &[u64]) {
    let codes = ErrorCode::ALL.iter().map(|code| code.token());
    let mut errors: Vec<_> = codes.zip(counts).filter(|(_, count)| **count > 0).collect();
    errors.sort_unstable();
    for (code, count) in errors {
        let _ = write!(out, "errorstat_{code}:count={count}\r\n");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use ironcache_observe::{COMMAND_STAT_SLOTS, ERROR_STAT_SLOTS};
    use ironcache_protocol::ErrorReply;

    fn request(line: &str) -> Request {
        let words = line.split(' ');
        Request {
            args: words
                .map(|w| Bytes::copy_from_slice(w.as_bytes()))
                .collect(),
        }
    }

    fn number(line: &str) -> usize {
        let request = request(line);
        command_number(&request.command().to_ascii_uppercase(), &request)
    }

    #[test]
    fn every_command_and_subcommand_has_a_number_that_leads_back_to_its_name() {
        let mut expected = 1;
        for (command, sub) in everything() {
            let name = full_name(command, sub);
            assert_eq!(number(&name.replace('|', " ")), expected, "{name}");
            assert_eq!(command_name(expected), name);
            expected += 1;
        }
        // Each shard has room for all of them.
        assert!(expected <= COMMAND_STAT_SLOTS, "{expected}");
        for number in [0, expected, usize::MAX] {
            assert_eq!(command_name(number), "NULL");
        }
    }

    #[test]
    fn names_are_found_in_upper_and_lower_case() {
        let name = |line| command_name(number(line));
        assert_eq!(name("GET list"), "get");
        assert_eq!(name("Client LiSt normal"), "client|list");
        assert_eq!(name("client"), "client");
        // As in Redis, a subcommand that does not exist is no command.
        assert_eq!(name("client bogus"), "NULL");
        assert_eq!(name("bogus"), "NULL");
        assert_eq!(name("__ICPUBLISH"), "NULL");
    }

    #[test]
    fn a_command_is_shown_once_somebody_has_sent_it() {
        let mut stats = vec![CmdStat::default(); COMMAND_STAT_SLOTS];
        stats[number("SET")].calls = 2;
        stats[number("SET")].usec = 5;
        stats[number("CONFIG GET")].rejected_calls = 1;
        stats[number("GET")] = CmdStat {
            calls: 3,
            usec: 30,
            rejected_calls: 4,
            failed_calls: 1,
        };
        let mut out = String::new();
        render_command_stats(&mut out, &stats);
        assert_eq!(
            out,
            "cmdstat_config|get:calls=0,usec=0,usec_per_call=0.00,rejected_calls=1,failed_calls=0\r\n\
             cmdstat_get:calls=3,usec=30,usec_per_call=10.00,rejected_calls=4,failed_calls=1\r\n\
             cmdstat_set:calls=2,usec=5,usec_per_call=2.50,rejected_calls=0,failed_calls=0\r\n"
        );
    }

    #[test]
    fn a_command_that_did_not_begin_was_refused() {
        let refused = |line, error: ErrorReply| {
            let reply = format!("{}\r\n", error.line());
            let outcome = Outcome::of(&request(line), reply.as_bytes());
            let (is_refused, code) = match outcome {
                Outcome::Refused(code) => (true, code),
                Outcome::Failed(code) => (false, code),
                Outcome::Worked => panic!("{line}: {reply}"),
            };
            assert_eq!(code, error.code(), "{line}");
            is_refused
        };
        assert!(refused("get a", ErrorReply::noauth()));
        assert!(refused("get a", ErrorReply::noperm_command("ann", "get")));
        assert!(refused("set a b", ErrorReply::oom()));
        assert!(refused("set a b", ErrorReply::loading()));
        // Too few words, or too many.
        assert!(refused("get", ErrorReply::wrong_arity("get")));
        let too_many = ErrorReply::wrong_arity("config|rewrite");
        assert!(refused("config rewrite now", too_many));
        for error in [ErrorReply::oom(), ErrorReply::wrong_arity("exec")] {
            assert!(refused("exec", ErrorReply::exec_abort_because(&error)));
        }
        // At the wrong time.
        assert!(refused("get a", ErrorReply::subscribe_mode("get")));
        assert!(refused("save", ErrorReply::not_in_a_transaction()));
        let subscribe = ErrorReply::not_allowed_in_transactions("SUBSCRIBE");
        assert!(refused("subscribe a", subscribe));
        // These ran.
        assert!(!refused("incr a", ErrorReply::not_an_integer()));
        assert!(!refused("lpush a b", ErrorReply::wrong_type()));
        assert!(!refused("exec", ErrorReply::exec_abort()));
        assert!(!refused("exec", ErrorReply::exec_without_multi()));
        // There is no error in these replies, only a value.
        for reply in ["+OK\r\n", "$4\r\n-ERR\r\n", "*1\r\n-ERR x\r\n", ""] {
            let outcome = Outcome::of(&request("get a"), reply.as_bytes());
            assert_eq!(outcome, Outcome::Worked, "{reply}");
        }
    }

    #[test]
    fn every_kind_of_error_can_be_counted_and_shown() {
        let mut counts = [0; ERROR_STAT_SLOTS];
        for (i, &code) in ErrorCode::ALL.iter().enumerate() {
            // `ALL` is made to be looked up with the number of the code. This also fails if there are more
            // codes than numbers can be kept.
            assert_eq!(code as usize, i);
            counts[code as usize] = i as u64;
        }
        let mut out = String::new();
        render_error_stats(&mut out, &counts);
        // The first one was not seen.
        assert!(!out.contains("errorstat_ERR:"), "{out}");
        assert_eq!(out.lines().count(), ErrorCode::ALL.len() - 1);
        let line = format!(
            "errorstat_WRONGTYPE:count={}\r\n",
            ErrorCode::WrongType as u64
        );
        assert!(out.contains(&line), "{out}");
        assert!(out.lines().is_sorted(), "{out}");
    }
}

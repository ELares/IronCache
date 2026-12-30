// SPDX-License-Identifier: MIT OR Apache-2.0
//! The options with which commands give a string a time to live, and the EXPIRE family.
//!
//! The answers are those of Redis 7.4.9, and those to MSETEX the ones of Redis 8.4. `tests/differential.rs` asks
//! a real Redis for many more of them.

use super::*;

/// When the tests begin. With a clock near 0 a deadline that has passed would look like a number that is wrong
/// anyway.
const START: u64 = 1_766_000_000_000;

const NO_NUMBER: &str = "-ERR value is not an integer or out of range";
const SYNTAX: &str = "-ERR syntax error";
const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value";

/// What a command is told whose time cannot be.
fn invalid(command: &str) -> String {
    format!("-ERR invalid expire time in '{command}' command")
}

struct Shard {
    ctx: ServerContext,
    conn: ConnState,
    store: TestStore,
}

impl Shard {
    /// A shard with the string `s`, which has 10 seconds to live, and the list `l`.
    fn new() -> Self {
        let ctx = ctx(None);
        let mut shard = Shard {
            conn: state(&ctx),
            store: test_store(16),
            ctx,
        };
        assert_eq!(shard.ask("SET s text PX 10000"), "OK");
        assert_eq!(shard.ask("RPUSH l a"), "1");
        shard
    }

    fn ask(&mut self, command: &str) -> String {
        let command: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let now = UnixMillis(START);
        text(&run_on(
            &self.ctx,
            &mut self.conn,
            &mut self.store,
            now,
            &command,
        ))
    }

    /// The answer to a command that has to leave everything as it is.
    fn refuses(&mut self, command: &str) -> String {
        let changes = self.store.changes();
        let before = changes.load(Ordering::Relaxed);
        let answer = self.ask(command);
        assert_eq!(changes.load(Ordering::Relaxed), before, "{command}");
        assert_eq!(self.ask("GET s"), "text", "{command}");
        assert_eq!(self.ask("PTTL s"), "10000", "{command}");
        assert_eq!(self.ask("EXISTS l none"), "1", "{command}");
        answer
    }
}

#[test]
fn a_time_to_live_that_cannot_be_is_refused() {
    for (options, error) in [
        ("EX 0", None),
        ("EX -1", None),
        ("PX 0", None),
        ("px -1", None),
        ("EXAT 0", None),
        ("EXAT -1", None),
        ("PXAT 0", None),
        ("PXAT -9223372036854775808", None),
        // There are not that many milliseconds.
        ("EX 9223372036854775", None),
        ("EXAT 9223372036854776", None),
        ("PX 9223372036854775807", None),
        ("EX x", Some(NO_NUMBER)),
        ("PXAT 9223372036854775808", Some(NO_NUMBER)),
        // The last number counts.
        ("EX 10 EX x", Some(NO_NUMBER)),
        ("EX x EX 0", None),
        // All the words come before the number.
        ("EX x NO", Some(SYNTAX)),
        ("EX 0 EX", Some(SYNTAX)),
        ("EX 0 PX 10", Some(SYNTAX)),
    ] {
        for (start, name) in [
            ("SET s x", "set"),
            ("SET none x XX", "set"),
            ("SET l x GET", "set"),
            ("MSETEX 2 none x s y", "msetex"),
            ("GETEX s", "getex"),
        ] {
            let command = format!("{start} {options}");
            let error = error.map_or_else(|| invalid(name), str::to_owned);
            assert_eq!(Shard::new().refuses(&command), error, "{command}");
        }
    }
    for (number, error) in [("0", None), ("-1", None), ("x", Some(NO_NUMBER))] {
        for name in ["setex", "psetex"] {
            let command = format!("{name} s {number} x");
            let error = error.map_or_else(|| invalid(name), str::to_owned);
            assert_eq!(Shard::new().refuses(&command), error, "{command}");
        }
    }
}

#[test]
fn getex_looks_at_the_number_only_if_there_is_a_string() {
    for (command, answer) in [
        ("GETEX none EX 0", "nil"),
        ("GETEX none PXAT x", "nil"),
        ("GETEX l EX -1", WRONG_TYPE),
        ("GETEX l PX x", WRONG_TYPE),
        ("GETEX l PX", SYNTAX),
        ("GETEX none EX 10 NO", SYNTAX),
        ("GETEX none EX 10 PERSIST", SYNTAX),
        ("GETEX none KEEPTTL", SYNTAX),
        ("GETEX s NX EX 10", SYNTAX),
    ] {
        assert_eq!(Shard::new().refuses(command), answer, "{command}");
    }
}

#[test]
fn what_is_accepted_takes_effect() {
    // The command, its answer, and how long `s` has to live then.
    for (command, answer, left) in [
        ("GETEX s", "text", "10000"),
        ("GETEX s EX 5", "text", "5000"),
        ("GETEX s ex x EX 1 eX 5", "text", "5000"),
        ("GETEX s PXAT 1766000000007", "text", "7"),
        ("GETEX s PERSIST PERSIST", "text", "-1"),
        // A point in time that has passed.
        ("GETEX s PXAT 1766000000000", "text", "-2"),
        ("GETEX s EXAT 1", "text", "-2"),
        ("SET s x EXAT 1", "OK", "-2"),
        ("SET s x", "OK", "-1"),
        ("SET s x KEEPTTL KEEPTTL", "OK", "10000"),
        ("SET s x XX EX 1 XX EX 5", "OK", "5000"),
        ("SET s x GET PX 7 GET", "text", "7"),
        ("SET s x NX PX 7 NX", "nil", "10000"),
        ("SET s x IFEQ no IFEQ text", "OK", "-1"),
        ("SET s x IFEQ text IFEQ no", "nil", "10000"),
        ("MSETEX 1 s x XX PX 7 XX", "1", "7"),
        ("MSETEX 1 s x KEEPTTL KEEPTTL", "1", "10000"),
        ("MSETEX 2 none x s y NX NX", "0", "10000"),
        ("SETEX s 5 x", "OK", "5000"),
        ("PSETEX s 5 x", "OK", "5"),
    ] {
        let mut shard = Shard::new();
        assert_eq!(shard.ask(command), answer, "{command}");
        assert_eq!(shard.ask("PTTL s"), left, "{command}");
    }
}

#[test]
fn msetex_says_what_is_wrong_with_its_numbers_as_redis_does() {
    let (number, pairs) = (
        "-ERR invalid numkeys value",
        "-ERR wrong number of key-value pairs",
    );
    for (command, error) in [
        ("MSETEX 0 s x", number),
        ("MSETEX -1 s x", number),
        ("MSETEX s x EX 10", number),
        ("MSETEX 2147483648 s x", number),
        ("MSETEX 2147483647 s x", pairs),
        ("MSETEX 2 s x none", pairs),
        ("MSETEX 1 s x none", SYNTAX),
        ("MSETEX 1 s x GET", SYNTAX),
    ] {
        assert_eq!(Shard::new().refuses(command), error, "{command}");
    }
}

#[test]
fn the_expire_family_reads_its_options_before_its_number() {
    let others = "-ERR NX and XX, GT or LT options at the same time are not compatible";
    let both = "-ERR GT and LT options at the same time are not compatible";
    for command in ["EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"] {
        for (arguments, answer) in [
            ("s x NO", "-ERR Unsupported option NO"),
            ("s x NX XX", others),
            ("none x LT NX", others),
            ("l x GT LT", both),
            ("s x NX", NO_NUMBER),
            ("none x", NO_NUMBER),
            // It has one already.
            ("s 1 NX NX", "0"),
            ("none 1", "0"),
        ] {
            let command = format!("{command} {arguments}");
            assert_eq!(Shard::new().refuses(&command), answer, "{command}");
        }
    }
    // For these a time that has passed is fine: the key goes.
    for command in [
        "EXPIRE s -1",
        "PEXPIRE s 0",
        "EXPIREAT s 1",
        "PEXPIREAT s 0",
    ] {
        let mut shard = Shard::new();
        assert_eq!(shard.ask(command), "1", "{command}");
        assert_eq!(shard.ask("EXISTS s"), "0", "{command}");
    }
}

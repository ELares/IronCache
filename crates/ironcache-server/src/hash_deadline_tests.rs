// SPDX-License-Identifier: MIT OR Apache-2.0
//! A field of a hash whose time is up is gone: no command uses it, shows it, or brings it back.
//!
//! The answers here are those of Redis 7.4.9. (HGETDEL, HGETEX and HSETEX came with Redis 8.) There is one
//! difference: until its background task has come by, Redis still counts such a field in HLEN, HDEL and
//! HSET. Here it is gone at once.

use super::*;

/// When the tests begin.
const START: u64 = 1_766_000_000_000;

struct Server {
    ctx: ServerContext,
    conn: ConnState,
    store: TestStore,
    /// Milliseconds since [`START`].
    now: u64,
}

impl Server {
    /// A server with a hash `h`, whose field `a` has 10 ms to live. Its field `b` stays.
    fn new() -> Self {
        let ctx = ctx(None);
        let mut server = Server {
            conn: state(&ctx),
            store: test_store(16),
            ctx,
            now: 0,
        };
        assert_eq!(server.ask("HSET h a 5 b 1"), "2");
        assert_eq!(server.ask("HPEXPIRE h 10 FIELDS 1 a"), "[1]");
        server
    }

    fn run(&mut self, command: &[&[u8]]) -> Value {
        let now = UnixMillis(START + self.now);
        run_on(&self.ctx, &mut self.conn, &mut self.store, now, command)
    }

    /// The answer to a command, as text.
    fn ask(&mut self, command: &str) -> String {
        let command: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        text(&self.run(&command))
    }
}

fn text(value: &Value) -> String {
    let list = |items: &[Value]| {
        let items: Vec<String> = items.iter().map(text).collect();
        format!("[{}]", items.join(" "))
    };
    match value {
        Value::SimpleString(line) => line.clone(),
        Value::Error(error) => error.line(),
        Value::Integer(number) => number.to_string(),
        Value::BulkString(Some(bytes)) => String::from_utf8_lossy(bytes).into_owned(),
        Value::Null | Value::BulkString(None) | Value::Array(None) => "nil".to_owned(),
        Value::Array(Some(items)) => list(items),
        Value::Map(pairs) => {
            let items = pairs.iter().flat_map(|(field, value)| [field, value]);
            list(&items.cloned().collect::<Vec<_>>())
        }
        other => format!("{other:?}"),
    }
}

#[test]
fn no_command_uses_or_shows_a_field_whose_time_is_up() {
    // The command, its answer, and what `a` is afterwards.
    for (command, answer, after) in [
        ("HINCRBY h a 1", "1", "1"),
        ("HINCRBYFLOAT h a 0.5", "0.5", "0.5"),
        ("HSETNX h a new", "1", "new"),
        ("HSET h a new", "1", "new"),
        ("HSETEX h FNX FIELDS 1 a new", "1", "new"),
        ("HSETEX h KEEPTTL FIELDS 1 a new", "1", "new"),
        ("HSETEX h FXX FIELDS 1 a new", "0", "nil"),
        ("HDEL h a", "0", "nil"),
        ("HGETDEL h FIELDS 2 a b", "[nil 1]", "nil"),
        ("HGETEX h PX 5 FIELDS 1 a", "[nil]", "nil"),
        ("HEXPIRE h 10 FIELDS 1 a", "[-2]", "nil"),
        ("HPERSIST h FIELDS 2 a b", "[-2 -1]", "nil"),
        ("HTTL h FIELDS 2 a b", "[-2 -1]", "nil"),
        ("HPEXPIRETIME h FIELDS 2 a b", "[-2 -1]", "nil"),
        ("HGET h a", "nil", "nil"),
        ("HMGET h a b", "[nil 1]", "nil"),
        ("HSTRLEN h a", "0", "nil"),
        ("HEXISTS h a", "0", "nil"),
        ("HLEN h", "1", "nil"),
        ("HKEYS h", "[b]", "nil"),
        ("HVALS h", "[1]", "nil"),
        ("HGETALL h", "[b 1]", "nil"),
        ("HRANDFIELD h 10", "[b]", "nil"),
        ("HSCAN h 0", "[0 [b 1]]", "nil"),
        ("SORT l BY nosort GET *->a GET *->b", "[nil 1]", "nil"),
        ("SORT l BY *->a GET *->a", "[nil]", "nil"),
    ] {
        let mut server = Server::new();
        assert_eq!(server.ask("RPUSH l h"), "1");
        server.now += 11;
        assert_eq!(server.ask(command), answer, "{command}");
        assert_eq!(server.ask("HGET h a"), after, "{command}");
        // If it is there it is a new one, and does not have the old deadline.
        let left = if after == "nil" { "[-2]" } else { "[-1]" };
        assert_eq!(server.ask("HTTL h FIELDS 1 a"), left, "{command}");
    }
}

#[test]
fn a_hash_with_no_field_left_is_no_key() {
    // The command, its answer, and the time that the key has afterwards. -1 is a key that stays: a new one,
    // because the old one had a deadline. -2 is none.
    for (command, answer, left) in [
        ("HINCRBY h a 1", "1", "-1"),
        ("HINCRBYFLOAT h a 1", "1", "-1"),
        ("HSETNX h a 1", "1", "-1"),
        ("HSET h a 1", "1", "-1"),
        ("HSETEX h FIELDS 1 a 1", "1", "-1"),
        ("HSETEX h EX 10 FIELDS 1 a 1", "1", "-1"),
        ("HSETEX h FXX FIELDS 1 a 1", "0", "-2"),
        ("HDEL h a", "0", "-2"),
        ("HGETDEL h FIELDS 1 a", "[nil]", "-2"),
        ("HGETEX h FIELDS 1 a", "[nil]", "-2"),
        ("HEXPIRE h 10 FIELDS 1 a", "[-2]", "-2"),
        ("HPERSIST h FIELDS 1 a", "[-2]", "-2"),
        ("HTTL h FIELDS 1 a", "[-2]", "-2"),
        ("HLEN h", "0", "-2"),
        ("HGETALL h", "[]", "-2"),
        ("HRANDFIELD h", "nil", "-2"),
        ("HRANDFIELD h 1", "[]", "-2"),
        ("HSCAN h 0", "[0 []]", "-2"),
        ("DUMP h", "nil", "-2"),
    ] {
        let mut server = Server::new();
        assert_eq!(server.ask("HDEL h b"), "1");
        assert_eq!(server.ask("PEXPIRE h 100000"), "1");
        server.now += 11;
        assert_eq!(server.ask(command), answer, "{command}");
        assert_eq!(server.ask("PTTL h"), left, "{command}");
    }
}

#[test]
fn a_key_that_does_not_exist_answers_for_every_field() {
    for (command, answer) in [
        ("HEXPIRE none 10 FIELDS 2 a b", "[-2 -2]"),
        ("HPEXPIREAT none 0 FIELDS 2 a b", "[-2 -2]"),
        ("HTTL none FIELDS 2 a b", "[-2 -2]"),
        ("HPEXPIRETIME none FIELDS 2 a b", "[-2 -2]"),
        ("HPERSIST none FIELDS 2 a b", "[-2 -2]"),
        ("HGETDEL none FIELDS 2 a b", "[nil nil]"),
        ("HGETEX none EX 10 FIELDS 2 a b", "[nil nil]"),
        ("HMGET none a b", "[nil nil]"),
    ] {
        let mut server = Server::new();
        assert_eq!(server.ask(command), answer, "{command}");
        assert_eq!(server.ask("EXISTS none"), "0", "{command}");
    }
}

#[test]
fn wrong_arguments_get_the_errors_of_redis() {
    let position = "-ERR Mandatory argument FIELDS is missing or not at the right position";
    let positive = "-ERR Number of fields must be a positive integer";
    let greater = "-ERR Parameter `numFields` should be greater than 0";
    let matching = "-ERR The `numfields` parameter must match the number of arguments";
    let negative = "-ERR invalid expire time, must be >= 0";
    for (command, error) in [
        ("HEXPIRE h 10 NOPE 1 a", position),
        ("HEXPIRE h 10 NX XX FIELDS 1 a", position),
        ("HTTL h NOPE 1 a", position),
        ("HPERSIST h NOPE 1 a", position),
        ("HGETEX h EX 10 a", position),
        ("HSETEX h FNX KEEPTTL a 1", position),
        ("HEXPIRE h 10 FIELDS 0 a", greater),
        ("HPEXPIREAT h 10 FIELDS x a", greater),
        ("HTTL h FIELDS 0 a", positive),
        ("HPERSIST h FIELDS -1 a", positive),
        ("HGETDEL h FIELDS x a", positive),
        ("HGETEX h EX 10 FIELDS", positive),
        ("HSETEX h EX 10 FIELDS 0", positive),
        ("HEXPIRE h 10 FIELDS 2 a", matching),
        ("HEXPIRE h 10 FIELDS 1 a b", matching),
        ("HTTL h FIELDS 9223372036854775807 a", matching),
        ("HSETEX h FIELDS 2 a 1", matching),
        ("HSETEX h FIELDS 9223372036854775807 a 1", matching),
        ("HEXPIRE h -1 FIELDS 1 a", negative),
        ("HPEXPIREAT h -1 FIELDS 1 a", negative),
        ("HGETEX h EX -1 FIELDS 1 a", negative),
        ("HSETEX h PXAT -1 FIELDS 1 a 1", negative),
        (
            "HEXPIRE h x FIELDS 1 a",
            "-ERR value is not an integer or out of range",
        ),
        // One millisecond later than any deadline can be, and more than there are.
        (
            "HPEXPIREAT h 70368744177664 FIELDS 1 a",
            "-ERR invalid expire time in 'hpexpireat' command",
        ),
        (
            "HEXPIRE h 9223372036854775807 FIELDS 1 a",
            "-ERR invalid expire time in 'hexpire' command",
        ),
    ] {
        let mut server = Server::new();
        assert_eq!(server.ask(command), error, "{command}");
        // Nothing has happened to the hash.
        assert_eq!(server.ask("HMGET h a b"), "[5 1]", "{command}");
        assert_eq!(server.ask("HPTTL h FIELDS 2 a b"), "[10 -1]", "{command}");
    }
}

#[test]
fn a_replica_hides_a_field_whose_time_is_up_and_keeps_it() {
    let mut server = Server::new();
    assert_eq!(server.ask("HSET h c 33"), "1");
    assert_eq!(server.ask("HPEXPIRE h 5000 FIELDS 1 c"), "[1]");
    server.store.set_passive(true);
    server.now += 11;
    for (command, answer) in [
        ("HGET h a", "nil"),
        ("HMGET h a b c", "[nil 1 33]"),
        ("HLEN h", "2"),
        ("HEXISTS h a", "0"),
        ("HSTRLEN h a", "0"),
        ("HKEYS h", "[b c]"),
        ("HVALS h", "[1 33]"),
        ("HGETALL h", "[b 1 c 33]"),
        ("HSCAN h 0", "[0 [b 1 c 33]]"),
        ("HPTTL h FIELDS 3 a b c", "[-2 -1 4989]"),
    ] {
        assert_eq!(server.ask(command), answer, "{command}");
    }
    // It goes when the primary says so. As long as its time was not up, it was there: it still is.
    server.now -= 11;
    assert_eq!(server.ask("HGET h a"), "5");
}

#[test]
fn a_command_that_changes_nothing_is_no_write() {
    // The command, and whether it changes the hash for a client that watches it.
    for (command, changes) in [
        ("HGET h b", false),
        ("HDEL h none", false),
        ("HSETNX h b 2", false),
        ("HINCRBY h a x", false),
        ("HPERSIST h FIELDS 2 b none", false),
        ("HEXPIRE h 10 XX FIELDS 1 b", false),
        ("HGETDEL h FIELDS 1 none", false),
        ("HGETEX h FIELDS 1 a", false),
        ("HSETEX h FNX FIELDS 1 b 2", false),
        ("HSET h b 1", true),
        ("HDEL h b", true),
        ("HSETNX h c 1", true),
        ("HINCRBY h b 1", true),
        ("HPERSIST h FIELDS 1 a", true),
        ("HEXPIRE h 10 FIELDS 1 b", true),
        ("HGETDEL h FIELDS 1 b", true),
        ("HGETEX h EX 10 FIELDS 1 b", true),
        ("HSETEX h FXX FIELDS 1 b 2", true),
    ] {
        let mut server = Server::new();
        assert_eq!(server.ask("WATCH h"), "OK");
        let mut another = state(&server.ctx);
        std::mem::swap(&mut server.conn, &mut another);
        server.ask(command);
        std::mem::swap(&mut server.conn, &mut another);
        assert_eq!(server.ask("MULTI"), "OK");
        assert_eq!(server.ask("PING"), "QUEUED");
        let expected = if changes { "nil" } else { "[PONG]" };
        assert_eq!(server.ask("EXEC"), expected, "{command}");
    }
}

#[test]
fn a_dump_has_the_deadlines_of_the_fields() {
    let mut server = Server::new();
    assert_eq!(server.ask("HSET h c 3 d 4"), "2");
    assert_eq!(server.ask("HPEXPIRE h 9000 FIELDS 1 c"), "[1]");
    assert_eq!(server.ask("HPEXPIRE h 5000 FIELDS 1 d"), "[1]");
    server.now += 11;
    let copy = |server: &mut Server| {
        let Value::BulkString(Some(dump)) = server.run(&[b"DUMP", b"h"]) else {
            panic!("no dump");
        };
        let restored = server.run(&[b"RESTORE", b"copy", b"0", &dump, b"REPLACE"]);
        assert_eq!(restored, Value::ok());
        // The type of the value, and the version of the format.
        (dump[0], dump[dump.len() - 10])
    };
    assert_eq!(copy(&mut server), (24, 12));
    assert_eq!(server.ask("HMGET copy a b c d"), "[nil 1 3 4]");
    assert_eq!(
        server.ask("HPTTL copy FIELDS 4 a b c d"),
        "[-2 -1 8989 4989]"
    );
    // Without deadlines it has the form that every Redis can read.
    assert_eq!(server.ask("HPERSIST h FIELDS 2 c d"), "[1 1]");
    assert_eq!(copy(&mut server), (4, 9));
    assert_eq!(server.ask("HMGET copy a b c d"), "[nil 1 3 4]");
    assert_eq!(server.ask("HPTTL copy FIELDS 3 b c d"), "[-1 -1 -1]");
}

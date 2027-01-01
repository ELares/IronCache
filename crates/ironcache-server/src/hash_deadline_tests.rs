// SPDX-License-Identifier: MIT OR Apache-2.0
//! A field of a hash whose time is up is gone: no command uses it, shows it, or brings it back.
//!
//! The answers here are those of Redis 7.4.9. (HGETDEL, HGETEX and HSETEX came with Redis 8.) There is one
//! difference: until its background task has come by, Redis still counts such a field in HLEN, HDEL and
//! HSET. Here it is gone at once.

use super::*;
use ironcache_env::SplitMix64;
use ironcache_storage::{ExpireWrite, RmwAction, RmwEntry, RmwStep};
use ironcache_store::Entry;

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

    /// Give `h` so many more fields, `x0` and so on, that only have 5 ms to live.
    fn add(&mut self, count: usize) {
        let names = (0..count).map(|n| format!("x{n}")).collect::<Vec<_>>();
        if count > 0 {
            let pairs = names.join(" 1 ");
            assert_eq!(self.ask(&format!("HSET h {pairs} 1")), count.to_string());
            let names = names.join(" ");
            self.ask(&format!("HPEXPIRE h 5 FIELDS {count} {names}"));
        }
    }

    /// How many fields `h` has, also if their time is up.
    fn count_all(&self) -> usize {
        let hash = self.store.peek(0, b"h");
        hash.and_then(Entry::collection_len).unwrap_or(0)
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
        // With a hundred others, `a` is not among the first that go.
        for others in [0, 100] {
            let mut server = Server::new();
            server.add(others);
            assert_eq!(server.ask("RPUSH l h"), "1");
            server.now += 11;
            assert_eq!(server.ask(command), answer, "{command}");
            assert_eq!(server.ask("HGET h a"), after, "{command}");
            // If it is there it is a new one, and does not have the old deadline.
            let left = if after == "nil" { "[-2]" } else { "[-1]" };
            assert_eq!(server.ask("HTTL h FIELDS 1 a"), left, "{command}");
        }
    }
}

/// To remove a million of them takes a long time, and nobody else has a turn meanwhile.
#[test]
fn a_command_only_removes_a_few_of_very_many() {
    // The command, and how many are left of a thousand fields and `a`, whose time is up, and `b`.
    for (command, left) in [
        ("HGET h b", 982),
        ("HMGET h x500 b", 982),
        ("HEXISTS h a", 982),
        ("HLEN h", 982),
        ("HPTTL h FIELDS 2 a b", 982),
        ("HSCAN h 0", 982),
        ("SORT l BY nosort GET *->b", 982),
        ("HSET h b 2", 982),
        ("HSET h c 1 d 2", 984),
        ("HPEXPIRE h 10 FIELDS 1 b", 982),
        // Those that a command names have to go as well.
        ("HDEL h a x500", 980),
        ("HGETDEL h FIELDS 1 a", 981),
        ("HPERSIST h FIELDS 3 a b x500", 980),
        ("HINCRBY h a 1", 982),
        // To go through all fields takes that long in any case.
        ("HGETALL h", 1),
        ("HKEYS h", 1),
        ("HVALS h", 1),
        ("HRANDFIELD h", 1),
        ("DUMP h", 1),
        // Without `b` it is no hash any more, and goes as a whole.
        ("HDEL h b", 0),
        ("HGETDEL h FIELDS 1 b", 0),
        ("HPEXPIRE h 0 FIELDS 1 b", 0),
        // These do not look at the fields.
        ("EXISTS h", 1_002),
        ("TYPE h", 1_002),
        ("EXPIRE h 10", 1_002),
    ] {
        let mut server = Server::new();
        server.add(1_000);
        assert_eq!(server.ask("RPUSH l h"), "1");
        server.now += 11;
        assert_eq!(server.count_all(), 1_002);
        server.ask(command);
        assert_eq!(server.count_all(), left, "{command}");
    }
}

/// Nobody can tell that they are still there: the answers are those of a server on which they all go before each command.
#[test]
fn nobody_notices_those_that_are_left() {
    let mut had_some_left = 0;
    for seed in 1..=4 {
        let mut servers = [Server::new(), Server::new()];
        for server in &mut servers {
            // The background task and the other commands would help.
            assert_eq!(server.ask("DEBUG SET-ACTIVE-EXPIRE 0"), "OK");
            assert_eq!(server.ask("CONFIG SET hash-max-listpack-entries 50"), "OK");
        }
        let mut rng = SplitMix64::new(seed);
        for step in 0..3_000 {
            let command = some_command(&mut |limit| rng.gen_below(limit));
            let wait = [0, 0, 0, 1, 100, 1_000][rng.gen_below(6) as usize];
            let what = format!("{command} (seed {seed}, step {step})");
            for server in &mut servers {
                server.now += wait;
            }
            let [server, other] = &mut servers;
            other.remove_all();
            had_some_left += usize::from(server.count_all() > other.count_all() + 20);
            assert_eq!(server.answer(&command), other.answer(&command), "{what}");
            // It is the same key, with the same deadline, or there is none.
            assert_eq!(server.ask("PTTL h"), other.ask("PTTL h"), "{what}");
        }
    }
    assert!(had_some_left > 1_000, "{had_some_left} times");
}

/// A command on `h` with fields that `below` chooses. Some of them have a deadline after it.
fn some_command(below: &mut dyn FnMut(u64) -> u64) -> String {
    let mut fields = |most: u64, value: &str| {
        let count = 1 + below(most);
        let fields = (0..count).map(|_| format!(" f{}{value}", below(300)));
        format!("{count}{}", fields.collect::<String>())
    };
    let without_count = |fields: String| fields.split_once(' ').unwrap().1.to_owned();
    let (few, many) = (fields(3, ""), fields(150, ""));
    let (few_values, many_values) = (fields(3, " 1"), fields(150, " 2"));
    let one = without_count(fields(1, ""));
    let ms = [1, 50, 500, 5_000][below(4) as usize];
    match below(32) {
        0..4 => format!("HSET h {}", without_count(many_values)),
        4..9 => format!("HPEXPIRE h {ms} FIELDS {many}"),
        9 => format!(
            "HPEXPIRE h {ms} {} FIELDS {many}",
            ["NX", "XX", "GT", "LT"][below(4) as usize]
        ),
        10 => format!("HSETEX h PX {ms} FIELDS {many_values}"),
        11 => format!("HSETEX h KEEPTTL FIELDS {few_values}"),
        12 => format!(
            "HSETEX h {} FIELDS {few_values}",
            ["FNX", "FXX"][below(2) as usize]
        ),
        13 => format!("HSET h {}", without_count(few_values)),
        14 => format!("HSETNX h {one} 3"),
        15 => format!("HINCRBY h {one} 4"),
        16 => format!("HINCRBYFLOAT h {one} 0.5"),
        17 => format!(
            "HDEL h {}",
            without_count(if below(4) == 0 { many } else { few })
        ),
        18 => format!("HGETDEL h FIELDS {few}"),
        19 => format!("HGETEX h PX {ms} FIELDS {few}"),
        20 => format!("HGETEX h PERSIST FIELDS {few}"),
        21 => format!("HPERSIST h FIELDS {few}"),
        22 => format!("HGET h {one}"),
        23 => format!("HMGET h {}", without_count(many)),
        24 => format!("HEXISTS h {one}"),
        25 => format!("HSTRLEN h {one}"),
        26 => format!("HPEXPIRETIME h FIELDS {many}"),
        27..29 => "HLEN h".to_owned(),
        29 => "PEXPIRE h 100000".to_owned(),
        30 => "HSCAN".to_owned(),
        _ => ["HGETALL h", "HKEYS h", "HVALS h", "HRANDFIELD h 1000"][below(4) as usize].to_owned(),
    }
}

impl Server {
    /// Remove all fields of `h` whose time is up.
    fn remove_all(&mut self) {
        let now = UnixMillis(START + self.now);
        self.store.rmw_mut(0, b"h", now, |entry| {
            if let RmwEntry::OccupiedMut(mut entry) = entry {
                let hash = entry.as_hash_mut().expect("it is a hash");
                hash.reap_expired_fields(now, usize::MAX);
            }
            RmwStep {
                action: RmwAction::Tidied,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
    }

    /// The answer to a command, in order if that is what it is about. `HSCAN` stands for all steps of one.
    fn answer(&mut self, command: &str) -> Vec<String> {
        let mut answer = String::new();
        if command == "HSCAN" {
            let mut cursor = "0".to_owned();
            loop {
                let step = self.ask(&format!("HSCAN h {cursor} COUNT 7"));
                let step = step.trim_start_matches('[').trim_end_matches(']');
                let (next, fields) = step.split_once(" [").expect("a cursor and a list");
                answer = format!("{answer} {fields}");
                next.clone_into(&mut cursor);
                if cursor == "0" {
                    break;
                }
            }
        } else {
            answer = self.ask(command);
        }
        let mut words: Vec<String> = answer.split_whitespace().map(str::to_owned).collect();
        if [
            "HSCAN",
            "HGETALL h",
            "HKEYS h",
            "HVALS h",
            "HRANDFIELD h 1000",
        ]
        .contains(&command)
        {
            for word in &mut words {
                *word = word.trim_matches(['[', ']']).to_owned();
            }
            words.sort();
        }
        words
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
        for others in [0, 100] {
            let mut server = Server::new();
            server.add(others);
            assert_eq!(server.ask("HDEL h b"), "1");
            assert_eq!(server.ask("PEXPIRE h 100000"), "1");
            server.now += 11;
            assert_eq!(server.ask(command), answer, "{command}");
            assert_eq!(server.ask("PTTL h"), left, "{command}");
        }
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
    let no_number = "-ERR value is not an integer or out of range";
    let too_short = "-ERR wrong number of arguments for 'hgetex' command";
    let hsetex_arity = "-ERR wrong number of arguments for 'hsetex' command";
    let hsetex_number = "-ERR invalid number of fields";
    let hsetex_condition = "-ERR Only one of FXX or FNX arguments can be specified";
    let hsetex_time = "-ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified";
    for (command, error) in [
        ("HEXPIRE h 10 NOPE 1 a", position),
        ("HEXPIRE h 10 NX XX FIELDS 1 a", position),
        ("HTTL h NOPE 1 a", position),
        ("HPERSIST h NOPE 1 a", position),
        ("HGETEX h EX 10 a", too_short),
        ("HGETEX h EX 10 a 1 b", position),
        ("HSETEX h FNX KEEPTTL a 1", "-ERR unknown argument: a"),
        ("HEXPIRE h 10 FIELDS 0 a", greater),
        ("HPEXPIREAT h 10 FIELDS x a", greater),
        ("HTTL h FIELDS 0 a", positive),
        ("HPERSIST h FIELDS -1 a", positive),
        ("HGETDEL h FIELDS x a", positive),
        ("HGETEX h EX 10 FIELDS", too_short),
        ("HGETEX h EX 10 FIELDS 0 a", positive),
        ("HSETEX h EX 10 FIELDS 0", hsetex_arity),
        ("HSETEX h FNX FIELDS x a", hsetex_arity),
        ("HSETEX h FIELDS 0 a 1", hsetex_number),
        ("HSETEX h FIELDS x a 1", hsetex_number),
        ("HEXPIRE h 10 FIELDS 2 a", matching),
        ("HEXPIRE h 10 FIELDS 1 a b", matching),
        ("HTTL h FIELDS 9223372036854775807 a", matching),
        ("HSETEX h FIELDS 2 a 1", hsetex_arity),
        ("HSETEX h FIELDS 1 a 1 b", hsetex_arity),
        ("HSETEX h FIELDS 2147483647 a 1", hsetex_arity),
        ("HSETEX h FIELDS 9223372036854775807 a 1", hsetex_number),
        ("HSETEX h FNX FNX FIELDS 1 a 1", hsetex_condition),
        ("HSETEX h FNX EX 10 FXX FIELDS 1 a 1", hsetex_condition),
        ("HSETEX h EX 10 EX 10 FIELDS 1 a 1", hsetex_time),
        ("HSETEX h KEEPTTL PX 10 FIELDS 1 a 1", hsetex_time),
        ("HSETEX h EX x KEEPTTL FIELDS 1 a 1", no_number),
        ("HEXPIRE h -1 FIELDS 1 a", negative),
        ("HPEXPIREAT h -1 FIELDS 1 a", negative),
        ("HGETEX h EX -1 FIELDS 1 a", negative),
        ("HSETEX h PXAT -1 FIELDS 1 a 1", negative),
        ("HEXPIRE h x FIELDS 1 a", no_number),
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
fn something_else_than_a_hash_is_an_error_whatever_the_arguments_are() {
    for command in [
        "HEXPIRE KEY x FIELDS 1 a",
        "HPEXPIRE KEY -1 FIELDS 1 a",
        "HEXPIREAT KEY 10 NO 1 a",
        "HPEXPIREAT KEY 10 FIELDS 0 a",
        "HTTL KEY NO 1 a",
        "HPTTL KEY FIELDS 0 a",
        "HEXPIRETIME KEY FIELDS 2 a",
        "HPEXPIRETIME KEY FIELDS x a",
        "HPERSIST KEY FIELDS 2 a",
        "HGETDEL KEY FIELDS 0 a",
        "HGETEX KEY EX x FIELDS 1 a",
        "HGETEX KEY FIELDS 2 a",
        "HGETEX KEY EX 10 FIELDS",
    ] {
        let mut server = Server::new();
        assert_eq!(server.ask("SET text 1"), "OK");
        let mut ask = |key| server.ask(&command.replace("KEY", key));
        assert_eq!(
            ask("text"),
            "-WRONGTYPE Operation against a key holding the wrong kind of value",
            "{command}"
        );
        // With a hash, or without a key, it is about the arguments.
        assert!(ask("h").starts_with("-ERR "), "{command}");
        assert_eq!(ask("h"), ask("none"), "{command}");
    }
    // HSETEX is the other way round.
    let mut server = Server::new();
    assert_eq!(server.ask("SET text 1"), "OK");
    let error = "-ERR invalid number of fields";
    assert_eq!(server.ask("HSETEX text FIELDS 0 a 1"), error);
}

#[test]
fn the_options_of_hsetex_may_come_in_any_order() {
    for (options, answer, left) in [
        ("FNX EX 7", "1", "7"),
        ("ex 7 fnx", "1", "7"),
        ("KEEPTTL FNX", "1", "-1"),
        ("PX 7000 FXX", "0", "-2"),
        ("FXX PXAT 1", "0", "-2"),
        ("PXAT 1 FNX", "1", "-2"),
    ] {
        let mut server = Server::new();
        let command = format!("HSETEX h {options} FIELDS 2 c 1 d 2");
        assert_eq!(server.ask(&command), answer, "{command}");
        let expected = format!("[{left} {left}]");
        assert_eq!(server.ask("HTTL h FIELDS 2 c d"), expected, "{command}");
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
    // At random only the others come up, and both of them.
    let all = server.ask("HRANDFIELD h 9");
    assert!(["[b c]", "[c b]"].contains(&all.as_str()), "{all}");
    let many = server.ask("HRANDFIELD h -50");
    let times = |name| many.matches(name).count();
    assert!((10..40).contains(&times('b')), "{many}");
    assert_eq!(times('b') + times('c'), 50, "{many}");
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

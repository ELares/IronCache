// SPDX-License-Identifier: MIT OR Apache-2.0
//! No command may bring the server down, whatever its arguments are, or hold up its shard for minutes
//! because it has very many of them.
//!
//! In the shipped build a panic ends the process (`panic = "abort"`), an integer overflow is a panic
//! (`overflow-checks`), and so is a request for more memory than there can be. Any of them costs all
//! clients their connections, and all the data that is not on disk. So every command gets arguments here
//! that are good at finding these: numbers at the edges of their types, numbers that are fine until
//! something is added to them, words that are options somewhere, keys of every type.
//!
//! What the commands answer is only looked at in the test with very many elements. But each of them has to work once in
//! a while: whoever only hears of a mistake in the arguments does not get far. What only a whole server can do has a test
//! of its own (`crates/ironcache/tests/made_up_clients.rs`).

use super::*;
use crate::command_spec::{CLIENT_COMMAND_NAMES, CommandClass, spec_of};
use ironcache_store::{Entry, FrozenSlot};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};

const NUMBERS: &[&str] = &[
    "9223372036854775807",
    "9223372036854775806",
    "-9223372036854775808",
    "-9223372036854775807",
    "18446744073709551615",
    // These fit until they are taken for seconds, or for bytes with 8 bits each.
    "9223372036854775",
    "9223372036854776",
    "-9223372036854775",
    "1152921504606846975",
    "4294967296",
    "4294967295",
    "2147483648",
    "-2147483648",
    // Times that are not over yet.
    "4102444800",
    "4102444800000",
    "16384",
    "-3",
    "-1",
    "0",
    "1",
    "2",
    "100",
];

const OTHERS: &[&str] = &[
    "",
    "a",
    "f",
    "*",
    "[",
    "[a",
    "(a",
    "-",
    "+",
    "(1",
    "1.5",
    "inf",
    "-inf",
    "nan",
    "1e308",
    "-1e308",
    "1e-320",
    "xx",
    "#0",
    "#1",
    "u8",
    "i64",
    "u63",
    "NX",
    "XX",
    "GT",
    "LT",
    "CH",
    "INCR",
    "EX",
    "PX",
    "EXAT",
    "PXAT",
    "KEEPTTL",
    "GET",
    "SET",
    "PERSIST",
    "FIELDS",
    "LIMIT",
    "COUNT",
    "MATCH",
    "TYPE",
    "WITHSCORES",
    "WITHVALUES",
    "BYSCORE",
    "BYLEX",
    "REV",
    "RANK",
    "MAXLEN",
    "MIN",
    "MAX",
    "LEFT",
    "RIGHT",
    "BEFORE",
    "WEIGHTS",
    "AGGREGATE",
    "STORE",
    "BY",
    "ALPHA",
    "DESC",
    "BIT",
    "OVERFLOW",
    "SAT",
    "ENCODING",
    "USAGE",
    "START",
    "METRICS",
    "CPU",
    "SLOTS",
    "DURATION",
];

/// One key of every type, and one that does not exist.
const KEYS: &[&str] = &["str", "num", "list", "set", "zset", "hash", "hll", "none"];

const DATA: &[&str] = &[
    "SET str hello",
    "SET num 9223372036854775807",
    "RPUSH list a b c",
    "SADD set a b c",
    "ZADD zset 1 a 2.5 b inf c",
    "HSET hash f 1 g x",
    "HPEXPIREAT hash 4102444800000 FIELDS 1 g",
    "PFADD hll a b c",
];

/// Commands that are right but for the numbers: `#` is any of [`NUMBERS`], and `?` one of any kind.
/// Arguments thrown together would hardly ever make one of these.
const FORMS: &[&str] = &[
    "SET str v EX #",
    "SET str v PXAT #",
    "GETEX num EX #",
    "GETEX num PXAT #",
    "SETEX str # v",
    "PSETEX str # v",
    "EXPIRE str #",
    "PEXPIRE str #",
    "EXPIREAT str #",
    "PEXPIREAT str #",
    "TTL str",
    "EXPIRETIME str",
    "INCRBY num #",
    "DECRBY num #",
    "INCRBYFLOAT num ?",
    "GETRANGE str # #",
    "SUBSTR str # #",
    "SETRANGE str # x",
    "SETBIT str # 1",
    "GETBIT str #",
    "BITCOUNT str # # BIT",
    "BITPOS str 1 # # BIT",
    "BITFIELD str SET u8 # #",
    "BITFIELD str OVERFLOW SAT INCRBY i64 0 #",
    "BITFIELD str OVERFLOW FAIL INCRBY u63 1 #",
    "BITOP AND none str num",
    "BITOP NOT none hll",
    "PFDEBUG GETREG hll",
    "PFDEBUG TODENSE hll",
    "MSETEX # str v num v EX #",
    "MSETEX 2 str v num v PXAT #",
    "LRANGE list # #",
    "LTRIM list # #",
    "LINDEX list #",
    "LSET list # x",
    "LREM list # a",
    "LPOP list #",
    "LPOS list a RANK # COUNT # MAXLEN #",
    "LMPOP # list LEFT COUNT #",
    "LMPOP 2 none list RIGHT COUNT #",
    "LINSERT list BEFORE b ?",
    "LMOVE list none LEFT RIGHT",
    "BLMOVE list none RIGHT LEFT ?",
    "BRPOPLPUSH list none ?",
    "BLMPOP ? 2 none list RIGHT COUNT #",
    "SPOP set #",
    "SRANDMEMBER set #",
    "SINTERCARD # set LIMIT #",
    "SINTERCARD 2 set none LIMIT #",
    "SSCAN set # COUNT #",
    "ZADD zset INCR ? a",
    "ZINCRBY zset ? c",
    "ZRANGE zset # # WITHSCORES",
    "ZRANGE zset ? ? BYSCORE LIMIT # #",
    "ZRANGE zset - + BYLEX LIMIT # #",
    "ZREVRANGE zset # #",
    "ZRANGEBYSCORE zset ? ? LIMIT # #",
    "ZREVRANGEBYSCORE zset inf -inf LIMIT # #",
    "ZRANGEBYLEX zset - + LIMIT # #",
    "ZREVRANGEBYLEX zset + - LIMIT # #",
    "ZCOUNT zset -inf (1",
    "ZLEXCOUNT zset - [a",
    "ZINTER 2 zset set WEIGHTS ? 1",
    "ZDIFF 2 zset none WITHSCORES",
    "ZINTERCARD 2 zset set LIMIT #",
    "ZREMRANGEBYRANK zset # #",
    "ZREMRANGEBYSCORE zset ? ?",
    "ZREMRANGEBYLEX zset - [b",
    "ZPOPMIN zset #",
    "ZMPOP # zset MAX COUNT #",
    "ZMPOP 2 none zset MIN COUNT #",
    "BZMPOP ? 2 none zset MIN COUNT #",
    "ZRANDMEMBER zset #",
    "ZRANDMEMBER zset # WITHSCORES",
    "ZUNIONSTORE none 2 zset set WEIGHTS ? ?",
    "ZINTERSTORE none 2 zset set WEIGHTS ? ?",
    "ZDIFFSTORE none 2 zset set",
    "ZRANGESTORE none zset # #",
    "ZUNION 2 zset set WEIGHTS 1 ?",
    "ZSCAN zset # COUNT #",
    "HINCRBY hash f #",
    "HINCRBYFLOAT hash f ?",
    "HRANDFIELD hash #",
    "HRANDFIELD hash # WITHVALUES",
    "HSCAN hash # COUNT #",
    "HEXPIRE hash # FIELDS 1 f",
    "HPEXPIRE hash # FIELDS 1 f",
    "HEXPIREAT hash # FIELDS 1 f",
    "HPEXPIREAT hash # FIELDS 1 f",
    "HPERSIST hash FIELDS 1 g",
    "HGETDEL hash FIELDS 1 f",
    "HTTL hash FIELDS 1 f",
    "HPTTL hash FIELDS 1 f",
    "HEXPIRETIME hash FIELDS 1 f",
    "HPEXPIRETIME hash FIELDS 1 f",
    "HGETEX hash PXAT # FIELDS 1 f",
    "HSETEX hash EX # FIELDS 1 f v",
    "SORT list ALPHA LIMIT # #",
    "SORT_RO list ALPHA LIMIT # #",
    "COPY str none DB #",
    "MOVE str #",
    "SELECT #",
    "SWAPDB # #",
    "SCAN # COUNT #",
    "OBJECT FREQ str",
    "OBJECT ENCODING list",
    "DEBUG OBJECT list",
    "MEMORY USAGE str SAMPLES #",
    "RESTORE none # xx",
    "CLUSTER GETKEYSINSLOT # #",
    "AUTH default ?",
    "SLOWLOG GET #",
    "LATENCY HISTORY command",
    "CONFIG SET hash-max-listpack-entries #",
    "CLIENT PAUSE # WRITE",
    "CLIENT LIST ID # #",
    "CLIENT KILL MAXAGE #",
    "WAIT # #",
    "HOTKEYS START METRICS 1 CPU COUNT # DURATION # SAMPLE #",
    "HOTKEYS START METRICS 1 CPU DURATION #",
    "HOTKEYS START METRICS 1 CPU SLOTS # #",
    "HOTKEYS START METRICS # CPU",
    "HOTKEYS GET",
    // Longer than a time can be. (Any shorter one would be slept.)
    "DEBUG SLEEP 1e300",
];

/// These do not work here: they need clients that wait, other nodes or a folder for the data. And no payload for a
/// `RESTORE` is text.
const NOT_HERE: &[&str] = &[
    "ACL",
    "BGSAVE",
    "CLUSTER",
    "PSUBSCRIBE",
    "PUBLISH",
    "PUBSUB",
    "PUNSUBSCRIBE",
    "RESTORE",
    "SAVE",
    "SPUBLISH",
    "SSUBSCRIBE",
    "SUBSCRIBE",
    "SUNSUBSCRIBE",
    "UNSUBSCRIBE",
];

/// Numbers that look random and are the same in every run (splitmix64).
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as usize
    }

    fn one_of(&mut self, all: &[&'static str]) -> &'static str {
        all[self.below(all.len())]
    }

    fn argument(&mut self) -> &'static str {
        match self.below(5) {
            0 | 1 => self.one_of(NUMBERS),
            2 => self.one_of(KEYS),
            _ => self.one_of(OTHERS),
        }
    }
}

/// A server with [`DATA`] whose longest string is a megabyte, so that a command which adds a long one is
/// quick here.
struct Server {
    ctx: ServerContext,
    conn: ConnState,
    store: TestStore,
}

impl Server {
    fn with_data() -> Self {
        let ctx = ctx(None);
        ctx.runtime.set_proto_max_bulk_len(1 << 20);
        let mut server = Server {
            conn: state(&ctx),
            store: test_store(16),
            ctx,
        };
        for command in DATA {
            server.run(&command.split(' ').collect::<Vec<_>>());
        }
        server
    }

    fn run(&mut self, command: &[&str]) -> Value {
        let now = UnixMillis(1_766_000_000_000);
        let command: Vec<&[u8]> = command.iter().map(|part| part.as_bytes()).collect();
        run_on(&self.ctx, &mut self.conn, &mut self.store, now, &command)
    }
}

/// So `many` of each of [`FORMS`], and as many of every command with arguments of any kind.
fn made_up_commands(dice: &mut Dice, many: usize) -> Vec<Vec<&'static str>> {
    let mut commands: Vec<Vec<&str>> = Vec::new();
    for form in FORMS {
        for _ in 0..many {
            let parts = form.split(' ').map(|part| match part {
                "#" => dice.one_of(NUMBERS),
                "?" => dice.argument(),
                part => part,
            });
            commands.push(parts.collect());
        }
    }
    for name in CLIENT_COMMAND_NAMES {
        let name = std::str::from_utf8(name).expect("a name");
        for _ in 0..many {
            let mut command = vec![name];
            if dice.below(4) > 0 {
                command.push(dice.one_of(KEYS));
            }
            command.extend((0..dice.below(6)).map(|_| dice.argument()));
            commands.push(command);
        }
    }
    commands
}

#[test]
fn no_command_brings_the_server_down() {
    let mut dice = Dice(2026);
    let commands = made_up_commands(&mut dice, 150);
    let mut by_name: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (at, command) in commands.iter().enumerate() {
        by_name.entry(command[0]).or_default().push(at);
    }
    let by_name: Vec<Vec<usize>> = by_name.into_values().collect();

    let mut server = Server::with_data();
    let mut problems: Vec<String> = Vec::new();
    let mut worked: BTreeSet<&str> = NOT_HERE.iter().copied().collect();
    let mut same_name = &by_name[0];
    for turn in 0..commands.len() * 3 {
        if turn % 50 == 0 {
            server = Server::with_data();
        }
        if turn % 10 == 0 {
            same_name = &by_name[dice.below(by_name.len())];
        }
        // One after the other, then in any order, and then several with the same name in a row: some
        // only do harm after another one.
        let at = match turn / commands.len() {
            0 => turn,
            1 => dice.below(commands.len()),
            _ => same_name[dice.below(same_name.len())],
        };
        // Now and then, twenty in a row are a transaction.
        let command: &[&str] = match turn % 500 {
            120 | 320 => &["MULTI"],
            140 => &["EXEC"],
            340 => &["DISCARD"],
            _ => &commands[at],
        };
        match catch_unwind(AssertUnwindSafe(|| server.run(command))) {
            Ok(Value::Error(_)) => {}
            Ok(reply) if reply == Value::simple("QUEUED") => {}
            Ok(_) => {
                worked.insert(command[0]);
            }
            Err(_) => {
                problems.push(command.join(" "));
                server = Server::with_data();
            }
        }
    }
    problems.sort();
    problems.dedup();
    assert!(problems.is_empty(), "{}", problems.join("\n"));

    let names = CLIENT_COMMAND_NAMES.iter();
    let names = names.map(|name| std::str::from_utf8(name).expect("a name"));
    let never: Vec<&str> = names.filter(|name| !worked.contains(name)).collect();
    assert!(never.is_empty(), "only errors from {never:?}");
}

/// While a save or a copy for a replica reads the tables of a shard, the first write to each of them has
/// to make a copy of it, with everything that is in it. Whoever only wants to know something must not
/// have to wait for that.
#[test]
fn a_command_that_only_reads_copies_no_table_during_a_save() {
    let mut server = Server::with_data();
    // Holding on to them is what a save does.
    let lent = server.store.freeze();
    let places = |tables: &[FrozenSlot]| -> Vec<*const Entry> {
        let entries = tables.iter().flat_map(FrozenSlot::entries);
        entries.map(std::ptr::from_ref).collect()
    };
    let before = places(&lent);
    let (mut names, mut worked) = (BTreeSet::new(), BTreeSet::new());
    for command in made_up_commands(&mut Dice(2027), 50) {
        let spec = spec_of(command[0].as_bytes()).expect("a command");
        let has_a_key = matches!(
            spec.class,
            CommandClass::KeyedSingle | CommandClass::KeyedMulti
        );
        if spec.is_write || !has_a_key {
            continue;
        }
        names.insert(command[0]);
        if !matches!(server.run(&command), Value::Error(_)) {
            worked.insert(command[0]);
        }
        let after = places(&server.store.freeze());
        assert_eq!(after, before, "{}", command.join(" "));
    }
    let never: Vec<_> = names.difference(&worked).collect();
    assert!(never.is_empty(), "only errors from {never:?}");

    // Here it is seen that a table was copied.
    server.run(&["SADD", "set", "d"]);
    assert_ne!(places(&server.store.freeze()), before);
}

#[test]
fn a_new_key_with_very_many_elements_does_not_take_minutes() {
    // To compare each of them with every other one would take longer than a test may.
    const MANY: usize = 400_000;
    let elements: Vec<String> = (0..MANY).map(|n| format!("element:{n}")).collect();
    let mut server = Server::with_data();
    for name in ["SADD", "HSET", "ZADD"] {
        // The key is called like the command.
        let mut command = vec![name, name];
        for element in elements.iter().map(String::as_str) {
            match name {
                "SADD" => command.push(element),
                "HSET" => command.extend([element, "1"]),
                _ => command.extend(["1", element]),
            }
        }
        // The first few come up again, and do not count twice.
        command.extend_from_within(2..10);
        assert_eq!(server.run(&command), Value::Integer(MANY as i64), "{name}");
    }
}

#[test]
fn a_reply_with_repeats_has_a_limit_for_every_type() {
    let long = "x".repeat(1 << 20);
    let mut server = Server::with_data();
    for command in [
        &["SADD", "s", &long][..],
        &["ZADD", "z", "1", &long],
        &["HSET", "field", &long, "1"],
        &["HSET", "value", "1", &long],
    ] {
        assert_eq!(server.run(command), Value::Integer(1));
    }
    for (name, key, more) in [
        ("SRANDMEMBER", "s", &[][..]),
        ("ZRANDMEMBER", "z", &[]),
        ("ZRANDMEMBER", "z", &["WITHSCORES"]),
        ("HRANDFIELD", "field", &[]),
        ("HRANDFIELD", "value", &["WITHVALUES"]),
    ] {
        // A megabyte three times is fine, but not half a gigabyte.
        for (count, is_fine) in [("-3", true), ("-512", false)] {
            let mut command = vec![name, key, count];
            command.extend(more);
            // (Whole replies are too long to be shown.)
            let is_right = match server.run(&command) {
                Value::Array(Some(_)) | Value::Pairs(_) => is_fine,
                Value::Error(error) => !is_fine && error == ErrorReply::value_out_of_range(),
                _ => false,
            };
            assert!(is_right, "{name} {key} {count}");
        }
    }
}

#[test]
fn no_setting_brings_the_server_down() {
    let Value::Map(settings) = Server::with_data().run(&["CONFIG", "GET", "*"]) else {
        panic!("no settings");
    };
    let mut accepted = 0;
    let mut problems: Vec<String> = Vec::new();
    for (name, _) in &settings {
        let Value::BulkString(Some(name)) = name else {
            panic!("no name: {name:?}");
        };
        let name = std::str::from_utf8(name).expect("a name");
        for number in NUMBERS {
            let tried = catch_unwind(|| {
                let mut server = Server::with_data();
                let reply = server.run(&["CONFIG", "SET", name, number]);
                for command in DATA {
                    server.run(&command.split(' ').collect::<Vec<_>>());
                }
                reply == Value::ok()
            });
            match tried {
                Ok(true) => accepted += 1,
                Ok(false) => {}
                Err(_) => problems.push(format!("CONFIG SET {name} {number}")),
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    assert!(accepted > 100, "only {accepted} of them were accepted");
}

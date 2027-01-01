// SPDX-License-Identifier: MIT OR Apache-2.0
//! What counts as a change of a key: which keyspace events a command makes, and whether a transaction
//! notices that a key it WATCHes has changed. Redis decides both at the same places, and so do we.
//!
//! The events are those of Redis 7.4.9, except for the commands that are newer: MSETEX, DELIFEQ, HGETDEL,
//! HGETEX and HSETEX.

use super::*;
use crate::command_spec::{CLIENT_COMMAND_NAMES, is_write};
use ironcache_config::notify::drain;
use std::collections::BTreeSet;

const NOW: UnixMillis = UnixMillis(1_766_000_000_000);

/// What there is before each command.
const DATA: &[&str] = &[
    "SET string 5",
    "SET timed 5 EX 1000",
    "RPUSH list a b c",
    "RPUSH list1 a",
    "SADD set a b c",
    "SADD set1 a",
    "HSET hash f 1 g 2",
    "HEXPIRE hash 500 FIELDS 1 g",
    "HSET hash1 f 1",
    "ZADD zset 1 a 2 b 3 c",
    "ZADD zset1 1 a",
    "PFADD hll a b c",
    "PFADD dense a b c",
    "PFDEBUG TODENSE dense",
    "CONFIG SET notify-keyspace-events KEA",
];

/// These keys, and some more.
const KEYS: [&str; 15] = [
    "string", "timed", "list", "list1", "set", "set1", "hash", "hash1", "zset", "zset1", "hll",
    "dense", "new", "new2", "none",
];

/// Commands, and what subscribers are told about each. (`@1` is a key in database 1.)
const COMMANDS: &[(&str, &str)] = &[
    // Strings.
    ("GET string", ""),
    ("SET string 1", "set string"),
    ("SET list 1", "set list"),
    ("SET string 1 EX 10", "set string, expire string"),
    ("SET timed 1 KEEPTTL", "set timed"),
    ("SET string 1 GET", "set string"),
    ("SET string 1 NX", ""),
    ("SET new 1 XX", ""),
    ("SET new 1 NX PX 10000", "set new, expire new"),
    ("SETNX new 1", "set new"),
    ("SETNX string 1", ""),
    ("SETEX string 10 1", "set string, expire string"),
    ("PSETEX new 10000 1", "set new, expire new"),
    ("GETSET timed 1", "set timed"),
    ("GETSET new 1", "set new"),
    ("GETSET list 1", ""),
    ("MSET new 1 string 2 new 3", "set new, set string, set new"),
    ("MSETNX new 1 new2 2", "set new, set new2"),
    ("MSETNX new 1 string 2", ""),
    ("MSETEX 2 new 1 string 2", "set new, set string"),
    ("MSETEX 1 string 2 EX 10", "set string, expire string"),
    ("MSETEX 2 new 1 string 2 NX", ""),
    ("APPEND string 1", "append string"),
    ("APPEND string ", "append string"),
    ("APPEND new 1", "append new"),
    ("SETRANGE string 1 x", "setrange string"),
    ("SETRANGE string 1 ", ""),
    ("SETRANGE new 1 x", "setrange new"),
    ("INCR string", "incrby string"),
    ("INCR new", "incrby new"),
    ("INCR list", ""),
    ("DECR string", "incrby string"),
    ("INCRBY string 0", "incrby string"),
    ("DECRBY string 2", "incrby string"),
    ("INCRBYFLOAT string 0.5", "incrbyfloat string"),
    ("INCRBYFLOAT list 0.5", ""),
    ("GETDEL string", "del string"),
    ("GETDEL list", ""),
    ("GETDEL new", ""),
    ("GETEX string", ""),
    ("GETEX string EX 10", "expire string"),
    ("GETEX string EXAT 1", "del string"),
    ("GETEX string PERSIST", ""),
    ("GETEX timed PERSIST", "persist timed"),
    ("DELIFEQ string 5", "del string"),
    ("DELIFEQ string 6", ""),
    // Their bits. A 5 is 0011 0101.
    ("SETBIT string 1 1", "setbit string"),
    ("SETBIT string 2 1", ""),
    ("SETBIT string 100 0", "setbit string"),
    ("SETBIT new 0 0", "setbit new"),
    ("BITFIELD string GET u8 0", ""),
    ("BITFIELD string SET u8 0 54", "setbit string"),
    ("BITFIELD string SET u8 0 53", ""),
    ("BITFIELD string SET u8 8 0", "setbit string"),
    (
        "BITFIELD string INCRBY u8 0 1 INCRBY u8 0 -1",
        "setbit string",
    ),
    ("BITFIELD string OVERFLOW FAIL INCRBY u8 0 250", ""),
    ("BITFIELD new SET u8 0 0", "setbit new"),
    ("BITOP NOT new string", "set new"),
    ("BITOP AND string none none", "del string"),
    ("BITOP AND new none none", ""),
    ("PFADD hll z", "pfadd hll"),
    ("PFADD hll a", ""),
    ("PFADD hll", ""),
    ("PFADD dense z", "pfadd dense"),
    ("PFADD dense a", ""),
    ("PFADD new", "pfadd new"),
    ("PFMERGE new hll", "pfadd new"),
    ("PFMERGE hll", "pfadd hll"),
    // Keys of any type.
    ("TOUCH string", ""),
    ("DEL string new list", "del string, del list"),
    ("DEL new", ""),
    ("UNLINK string", "del string"),
    ("EXPIRE string 10", "expire string"),
    ("EXPIRE timed 1000", "expire timed"),
    ("PEXPIRE string 10000", "expire string"),
    ("EXPIREAT string 4000000000", "expire string"),
    ("PEXPIREAT string 4000000000000", "expire string"),
    ("EXPIRE string -1", "del string"),
    ("EXPIREAT string 1", "del string"),
    ("EXPIRE string 10 XX", ""),
    ("EXPIRE timed 10 GT", ""),
    ("EXPIRE new 10", ""),
    ("PERSIST timed", "persist timed"),
    ("PERSIST string", ""),
    ("RENAME string new", "rename_from string, rename_to new"),
    ("RENAME string list", "rename_from string, rename_to list"),
    ("RENAME string string", ""),
    ("RENAMENX string new", "rename_from string, rename_to new"),
    ("RENAMENX string list", ""),
    ("COPY string new", "copy_to new"),
    ("COPY string list REPLACE", "copy_to list"),
    ("COPY string list", ""),
    ("COPY string string DB 1", "copy_to string@1"),
    ("MOVE string 1", "move_from string, move_to string@1"),
    ("MOVE new 1", ""),
    ("SORT list ALPHA STORE new", "sortstore new"),
    ("SORT new STORE list", "del list"),
    ("SORT new STORE new2", ""),
    // Lists.
    ("LPUSH list x y", "lpush list"),
    ("LPUSH string x", ""),
    ("RPUSH new x", "rpush new"),
    ("LPUSHX list x", "lpush list"),
    ("LPUSHX new x", ""),
    ("RPUSHX list x", "rpush list"),
    ("RPUSHX new x", ""),
    ("LPOP list", "lpop list"),
    ("LPOP list 0", ""),
    ("LPOP list1", "lpop list1, del list1"),
    ("RPOP list 2", "rpop list"),
    ("RPOP list 5", "rpop list, del list"),
    ("RPOP new", ""),
    ("LMPOP 2 new list LEFT", "lpop list"),
    ("LMPOP 1 list1 RIGHT COUNT 5", "rpop list1, del list1"),
    ("LMPOP 1 new LEFT", ""),
    ("LSET list 0 a", "lset list"),
    ("LSET list 5 a", ""),
    ("LINSERT list BEFORE a x", "linsert list"),
    ("LINSERT list AFTER none x", ""),
    ("LREM list 0 a", "lrem list"),
    ("LREM list 0 none", ""),
    ("LREM list1 0 a", "lrem list1, del list1"),
    ("LTRIM list 0 0", "ltrim list"),
    ("LTRIM list 0 -1", "ltrim list"),
    ("LTRIM list 5 9", "ltrim list, del list"),
    ("LTRIM new 0 0", ""),
    ("LMOVE list new LEFT RIGHT", "rpush new, lpop list"),
    ("LMOVE list list RIGHT LEFT", "lpush list, rpop list"),
    ("LMOVE list1 list1 LEFT LEFT", "lpush list1, lpop list1"),
    ("LMOVE list string LEFT LEFT", ""),
    ("LMOVE new list LEFT LEFT", ""),
    ("RPOPLPUSH list1 list", "lpush list, rpop list1, del list1"),
    ("BLPOP new list 0", "lpop list"),
    ("BRPOP list1 0", "rpop list1, del list1"),
    ("BLMPOP 0 1 list LEFT", "lpop list"),
    ("BLMOVE list new LEFT LEFT 0", "lpush new, lpop list"),
    ("BRPOPLPUSH list new 0", "lpush new, rpop list"),
    // Sets.
    ("SADD set x a", "sadd set"),
    ("SADD set a", ""),
    ("SADD new x", "sadd new"),
    ("SREM set a none", "srem set"),
    ("SREM set none", ""),
    ("SREM set1 a", "srem set1, del set1"),
    ("SPOP set", "spop set"),
    ("SPOP set 2", "spop set"),
    ("SPOP set 0", ""),
    ("SPOP set 9", "spop set, del set"),
    ("SPOP set1", "spop set1, del set1"),
    ("SPOP new", ""),
    ("SMOVE set new a", "srem set, sadd new"),
    ("SMOVE set1 set a", "srem set1, del set1"),
    ("SMOVE set set a", ""),
    ("SMOVE set new none", ""),
    ("SINTERSTORE new set set1", "sinterstore new"),
    ("SUNIONSTORE list set set1", "sunionstore list"),
    ("SDIFFSTORE set set set1", "sdiffstore set"),
    ("SDIFFSTORE set set set", "del set"),
    ("SDIFFSTORE new set set", ""),
    // Hashes.
    ("HSET hash f 1", "hset hash"),
    ("HSET new f 1 g 2", "hset new"),
    ("HMSET hash x 1", "hset hash"),
    ("HSETNX hash x 1", "hset hash"),
    ("HSETNX hash f 1", ""),
    ("HINCRBY hash f 0", "hincrby hash"),
    ("HINCRBY new f 1", "hincrby new"),
    ("HINCRBY hash f x", ""),
    ("HINCRBYFLOAT hash f 0.5", "hincrbyfloat hash"),
    ("HDEL hash f none", "hdel hash"),
    ("HDEL hash none", ""),
    ("HDEL hash1 f", "hdel hash1, del hash1"),
    ("HEXPIRE hash 10 FIELDS 1 f", "hexpire hash"),
    ("HEXPIRE hash 0 FIELDS 1 f", "hdel hash"),
    ("HEXPIRE hash 10 XX FIELDS 1 f", ""),
    ("HEXPIRE hash 10 FIELDS 1 none", ""),
    ("HPEXPIRE hash 10000 FIELDS 1 f", "hexpire hash"),
    ("HEXPIREAT hash 4000000000 FIELDS 1 f", "hexpire hash"),
    ("HEXPIREAT hash1 1 FIELDS 1 f", "hdel hash1, del hash1"),
    ("HPEXPIREAT hash 4000000000000 FIELDS 1 f", "hexpire hash"),
    ("HPERSIST hash FIELDS 2 f g", "hpersist hash"),
    ("HPERSIST hash FIELDS 1 f", ""),
    ("HGETDEL hash FIELDS 1 f", "hdel hash"),
    ("HGETDEL hash1 FIELDS 1 f", "hdel hash1, del hash1"),
    ("HGETDEL hash FIELDS 1 none", ""),
    ("HGETEX hash FIELDS 1 f", ""),
    ("HGETEX hash EX 10 FIELDS 1 f", "hexpire hash"),
    ("HGETEX hash EXAT 1 FIELDS 1 f", "hdel hash"),
    ("HGETEX hash PERSIST FIELDS 1 g", "hpersist hash"),
    ("HGETEX hash PERSIST FIELDS 1 f", ""),
    ("HSETEX hash FIELDS 1 f 1", "hset hash"),
    ("HSETEX hash EX 10 FIELDS 1 f 1", "hset hash, hexpire hash"),
    ("HSETEX hash EXAT 1 FIELDS 1 f 1", "hset hash, hdel hash"),
    ("HSETEX hash FNX FIELDS 1 f 1", ""),
    ("HSETEX new FIELDS 1 f 1", "hset new"),
    // Sorted sets.
    ("ZADD zset 5 a", "zadd zset"),
    ("ZADD zset 1 a", ""),
    ("ZADD zset NX 5 a", ""),
    ("ZADD zset GT 0 a", ""),
    ("ZADD zset 1 a 1 x", "zadd zset"),
    ("ZADD new 1 a", "zadd new"),
    ("ZADD new XX 1 a", ""),
    ("ZADD zset INCR 1 a", "zincr zset"),
    ("ZADD zset INCR 0 a", ""),
    ("ZADD zset NX INCR 1 a", ""),
    ("ZADD new INCR 1 a", "zincr new"),
    ("ZINCRBY zset 1 a", "zincr zset"),
    ("ZINCRBY zset 0 a", ""),
    ("ZINCRBY zset 0 x", "zincr zset"),
    ("ZINCRBY new 1 a", "zincr new"),
    ("ZREM zset a none", "zrem zset"),
    ("ZREM zset none", ""),
    ("ZREM zset1 a", "zrem zset1, del zset1"),
    ("ZREMRANGEBYRANK zset 0 0", "zremrangebyrank zset"),
    ("ZREMRANGEBYRANK zset 5 9", ""),
    ("ZREMRANGEBYSCORE zset 2 +inf", "zremrangebyscore zset"),
    (
        "ZREMRANGEBYLEX zset1 - +",
        "zremrangebylex zset1, del zset1",
    ),
    ("ZPOPMIN zset", "zpopmin zset"),
    ("ZPOPMIN zset 0", ""),
    ("ZPOPMIN zset1", "zpopmin zset1, del zset1"),
    ("ZPOPMAX zset 2", "zpopmax zset"),
    ("ZPOPMAX new", ""),
    ("ZMPOP 2 new zset MIN", "zpopmin zset"),
    ("ZMPOP 1 zset1 MAX COUNT 5", "zpopmax zset1, del zset1"),
    ("ZMPOP 1 new MIN", ""),
    ("BZPOPMIN new zset 0", "zpopmin zset"),
    ("BZPOPMAX zset1 0", "zpopmax zset1, del zset1"),
    ("BZMPOP 0 1 zset MAX", "zpopmax zset"),
    ("ZRANGESTORE new zset 0 1", "zrangestore new"),
    ("ZRANGESTORE zset new 0 1", "del zset"),
    ("ZUNIONSTORE new 2 zset zset1", "zunionstore new"),
    ("ZINTERSTORE new 2 zset zset1", "zinterstore new"),
    ("ZINTERSTORE zset1 2 zset new", "del zset1"),
    ("ZDIFFSTORE new 2 zset zset1", "zdiffstore new"),
    ("ZDIFFSTORE new 2 zset zset", ""),
];

/// Commands that come just after the time of `timed` is up.
const TOO_LATE_FOR_THE_KEY: &[(&str, &str)] = &[
    ("GET timed", "expired timed"),
    ("DEL timed", "expired timed"),
    ("SET timed 1", "expired timed, set timed"),
    ("SET timed 1 GET", "expired timed, set timed"),
    ("SET timed 1 XX", "expired timed"),
    ("MSET timed 1", "expired timed, set timed"),
    ("INCR timed", "expired timed, incrby timed"),
    ("SETBIT timed 1 1", "expired timed, setbit timed"),
    ("BITOP NOT timed string", "expired timed, set timed"),
    ("PFADD timed a", "expired timed, pfadd timed"),
    ("PFMERGE timed hll", "expired timed, pfadd timed"),
    (
        "RENAME string timed",
        "expired timed, rename_from string, rename_to timed",
    ),
    ("COPY string timed", "expired timed, copy_to timed"),
    (
        "SORT list ALPHA STORE timed",
        "expired timed, sortstore timed",
    ),
    ("LPUSH timed x", "expired timed, lpush timed"),
    (
        "LMOVE list timed LEFT LEFT",
        "expired timed, lpush timed, lpop list",
    ),
    ("SADD timed x", "expired timed, sadd timed"),
    ("SMOVE set timed a", "expired timed, srem set, sadd timed"),
    (
        "SINTERSTORE timed set set",
        "expired timed, sinterstore timed",
    ),
    ("HSET timed f 1", "expired timed, hset timed"),
    ("ZADD timed 1 a", "expired timed, zadd timed"),
    (
        "ZRANGESTORE timed zset 0 1",
        "expired timed, zrangestore timed",
    ),
];

/// Commands that come just after the time of `g` in `hash` is up.
const TOO_LATE_FOR_THE_FIELD: &[(&str, &str)] = &[
    ("HGET hash g", "hexpired hash"),
    // Redis always leaves `g` to its background task. Here, whoever comes first removes it.
    ("HGET hash f", "hexpired hash"),
    ("HINCRBY hash g 1", "hexpired hash, hincrby hash"),
];

/// A server with one shard.
struct Server {
    ctx: ServerContext,
    store: TestStore,
    now: UnixMillis,
}

impl Server {
    /// One that has [`DATA`].
    fn new() -> Self {
        let ctx = ctx(None);
        let store = test_store(ctx.databases);
        let mut server = Server {
            ctx,
            store,
            now: NOW,
        };
        let mut client = server.client();
        for command in DATA {
            let reply = server.ask(&mut client, command);
            assert!(!matches!(reply, Value::Error(_)), "{command}: {reply:?}");
        }
        server
    }

    fn client(&self) -> ConnState {
        state(&self.ctx)
    }

    fn run(&mut self, client: &mut ConnState, command: &[&[u8]]) -> Value {
        run_on(&self.ctx, client, &mut self.store, self.now, command)
    }

    fn ask(&mut self, client: &mut ConnState, command: &str) -> Value {
        let command: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        self.run(client, &command)
    }

    /// Run `command`, and check that it makes these `events`. For those who watch a key, it has to be a
    /// change of the same keys.
    fn check(self, command: &[&[u8]], events: &str) {
        self.check_after(0, command, events);
    }

    /// The same, when the command comes `wait` milliseconds after the others have begun to watch.
    fn check_after(mut self, wait: u64, command: &[&[u8]], events: &str) {
        let what = command.join(&b' ').escape_ascii().to_string();
        let mut watching = KEYS.map(|key| {
            let mut client = self.client();
            assert_eq!(self.ask(&mut client, &format!("WATCH {key}")), Value::ok());
            (key, client)
        });
        assert!(drain().is_empty(), "nothing has changed yet");
        self.now.0 += wait;
        let mut client = self.client();
        let reply = self.run(&mut client, command);
        assert_eq!(told(), events, "{what} -> {reply:?}");

        let mut noticed = BTreeSet::new();
        for (key, client) in &mut watching {
            assert_eq!(self.ask(client, "MULTI"), Value::ok());
            assert_eq!(self.ask(client, "PING"), Value::simple("QUEUED"));
            if self.ask(client, "EXEC") == Value::Array(None) {
                noticed.insert(*key);
            }
        }
        let changed = events
            .split(", ")
            .filter_map(|event| event.split(' ').nth(1));
        let changed: BTreeSet<&str> = changed.filter(|key| !key.contains('@')).collect();
        assert_eq!(noticed, changed, "{what} -> {reply:?}");
    }
}

/// What subscribers are told about the last commands, as in [`COMMANDS`].
fn told() -> String {
    let events = drain().into_iter().map(|event| {
        let key = String::from_utf8(event.key).unwrap();
        let database = if event.db == 0 { "" } else { "@1" };
        format!("{} {key}{database}", event.event)
    });
    events.collect::<Vec<_>>().join(", ")
}

#[test]
fn commands_tell_what_they_change() {
    for (command, events) in COMMANDS {
        let command: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        Server::new().check(&command, events);
    }
}

#[test]
fn what_is_past_its_time_goes_first() {
    for (time, commands) in [
        (1_000_000, TOO_LATE_FOR_THE_KEY),
        (500_000, TOO_LATE_FOR_THE_FIELD),
    ] {
        for (command, events) in commands {
            let command: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            let mut server = Server::new();
            if time > 500_000 {
                // It would be gone long ago.
                let mut client = server.client();
                server.ask(&mut client, "HDEL hash g");
                assert_eq!(told(), "hdel hash");
            }
            server.check_after(time + 1, &command, events);
        }
    }
}

/// There is one event for all fields that go at the same time, and the hash goes with the last one.
#[test]
fn fields_that_nobody_asks_for_are_told_too() {
    let mut server = Server::new();
    let [mut client, mut watching] = [server.client(), server.client()];
    for command in [
        "FLUSHALL",
        "HSET fields a 1 b 2 c 3",
        "HPEXPIRE fields 1000 FIELDS 2 a b",
        "HPEXPIRE fields 3000 FIELDS 1 c",
    ] {
        server.ask(&mut client, command);
    }
    told();
    for (wait, events) in [
        (900, ""),
        (300, "hexpired fields"),
        (300, ""),
        (1_700, "hexpired fields, del fields"),
    ] {
        server.ask(&mut watching, "WATCH fields");
        server.now.0 += wait;
        server.ask(&mut client, "PING");
        assert_eq!(told(), events, "{wait}");
        server.ask(&mut watching, "MULTI");
        let reply = server.ask(&mut watching, "EXEC");
        assert_eq!(reply == Value::Array(None), !events.is_empty(), "{wait}");
    }
    assert_eq!(server.ask(&mut client, "EXISTS fields"), Value::Integer(0));
}

/// There is one event for all fields that go with one command, and if nothing else is left, the hash goes with them.
#[test]
fn a_command_tells_once_that_fields_are_gone() {
    let mut server = Server::new();
    let mut client = server.client();
    let names = (0..50).map(|n| n.to_string()).collect::<Vec<_>>();
    server.ask(
        &mut client,
        &format!("HSET fields stays 1 {} 1", names.join(" 1 ")),
    );
    server.ask(
        &mut client,
        &format!("HPEXPIRE fields 1 FIELDS 50 {}", names.join(" ")),
    );
    server.now.0 += 1;
    told();
    for (command, events) in [
        // Twenty at a time.
        ("HGET fields stays", "hexpired fields"),
        ("HSET fields 49 1", "hexpired fields, hset fields"),
        (
            "HPEXPIRE fields 1 FIELDS 1 49",
            "hexpired fields, hexpire fields",
        ),
        ("HGET fields stays", ""),
        ("HDEL fields stays", "hdel fields"),
    ] {
        server.ask(&mut client, command);
        assert_eq!(told(), events, "{command}");
    }
    server.now.0 += 1;
    server.ask(&mut client, "HLEN fields");
    assert_eq!(told(), "hexpired fields, del fields");
}

/// Whatever happens to a key in another database, that database is named.
#[test]
fn an_event_names_the_database() {
    let mut server = Server::new();
    let mut client = server.client();
    for (wait, command, events) in [
        (0, "SELECT 1", ""),
        (0, "SADD key a", "sadd key@1"),
        // Nothing is left of it.
        (0, "SREM key a", "srem key@1, del key@1"),
        (0, "SET key 1 PX 100", "set key@1, expire key@1"),
        // The command notices that its time is up.
        (101, "GET key", "expired key@1"),
        (0, "SET key 1 PX 100", "set key@1, expire key@1"),
        // It is gone before a command asks for it.
        (1_000, "PING", "expired key@1"),
    ] {
        server.now.0 += wait;
        server.ask(&mut client, command);
        assert_eq!(told(), events, "{command}");
    }
}

/// Every key that has to make room is told of, with its database.
#[test]
fn what_makes_room_is_told() {
    let ctx = ctx_with_budget(LIMIT);
    let (mut client, mut store) = (state(&ctx), test_store(ctx.databases));
    for command in ["CONFIG SET notify-keyspace-events Ee", "SELECT 1"] {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        assert_eq!(
            run_on(&ctx, &mut client, &mut store, NOW, &words),
            Value::ok()
        );
    }
    let evicted = fill_admitted(&ctx, &mut client, &mut store, 10_000);
    let told = drain();
    assert!(evicted > 0);
    assert_eq!(told.len() as u64, evicted);
    for event in told {
        assert_eq!((event.event, event.db), ("evicted", 1));
        assert!(!store.contains(1, &event.key, NOW), "{:?}", event.key);
    }
}

#[test]
fn restore_tells_what_it_changes() {
    let mut server = Server::new();
    let mut client = server.client();
    let Value::BulkString(Some(dump)) = server.ask(&mut client, "DUMP string") else {
        panic!("no dump");
    };
    for (key, ttl, options, events) in [
        ("new", "0", "", "restore new"),
        ("new", "10000", "", "restore new"),
        ("list", "0", "REPLACE", "restore list"),
        ("list", "0", "", ""),
        // This is long ago.
        ("list", "1", "ABSTTL REPLACE", "del list"),
        ("new", "1", "ABSTTL", ""),
    ] {
        let mut command: Vec<&[u8]> = vec![b"RESTORE", key.as_bytes(), ttl.as_bytes(), &dump];
        command.extend(options.split_whitespace().map(str::as_bytes));
        Server::new().check(&command, events);
    }
}

/// Another command that writes needs a line above.
#[test]
fn no_command_is_missing() {
    // These are not about single keys, or have a test of their own. Nobody is told about PFDEBUG.
    let others: [&[u8]; 5] = [b"FLUSHDB", b"FLUSHALL", b"SWAPDB", b"RESTORE", b"PFDEBUG"];
    let with_events = COMMANDS.iter().filter(|(_, events)| !events.is_empty());
    let there: BTreeSet<&[u8]> = with_events
        .filter_map(|(command, _)| command.split(' ').next())
        .map(str::as_bytes)
        .collect();
    let missing: Vec<_> = CLIENT_COMMAND_NAMES
        .iter()
        .filter(|name| is_write(name) && !others.contains(name) && !there.contains(*name))
        .map(|name| name.escape_ascii().to_string())
        .collect();
    assert_eq!(missing, Vec::<String>::new());
}

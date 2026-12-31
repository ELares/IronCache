// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a server says about itself and its keys: `INFO` and `MEMORY`. All of this is the same for a server
//! with a single shard, for one with several, and for a real Redis.

use super::{Client, Reply, keys_of_each_shard};
use std::collections::{BTreeMap, BTreeSet};

/// What clients send, and the errors they get for that.
const ERRORS: &[(&[&str], &[&str])] = &[
    (&["NOSUCH a"], &["ERR"]),
    (&["GET"], &["ERR"]),
    (&["CONFIG BOGUS"], &["ERR"]),
    (&["LPUSH text a", "INCR text"], &["WRONGTYPE", "ERR"]),
    (&["AUTH nobody x"], &["WRONGPASS"]),
    (&["AUTH reader x", "GET text"], &["NOPERM"]),
    (&["EXEC"], &["ERR"]),
    // A transaction has the errors of its commands, if they run.
    (
        &["MULTI", "LPUSH text a", "SET other 1", "INCR text", "EXEC"],
        &["WRONGTYPE", "ERR"],
    ),
    // Also those behind a long reply.
    (
        &[
            "MULTI",
            "SETRANGE long 1000000 x",
            "GET long",
            "INCR text",
            "EXEC",
        ],
        &["ERR"],
    ),
    (&["MULTI", "LPUSH text a", "DISCARD"], &[]),
    (&["MULTI", "GET", "EXEC"], &["ERR", "EXECABORT"]),
    // This is a value and no error.
    (
        &["MULTI", "SET other -ERR", "GET other", "EXEC", "GET other"],
        &[],
    ),
    // They count even if the client does not want to hear of them.
    (
        &[
            "CLIENT REPLY OFF",
            "NOSUCH",
            "LPUSH text a",
            "MULTI",
            "INCR text",
            "EXEC",
            "CLIENT REPLY ON",
        ],
        &["ERR", "WRONGTYPE", "ERR"],
    ),
    (&["SUBSCRIBE news", "GET text", "RESET"], &["ERR"]),
];

/// What clients send, and what `INFO commandstats` says about it: how often each command has run, was refused
/// before it could begin, and failed while it ran.
const COMMANDS: &[(&[&str], &[&str])] = &[
    (&["GET text", "get text"], &["get 2 0 0"]),
    (&["INCR text"], &["incr 1 0 1"]),
    (&["GET", "GET a b", "GET text"], &["get 1 2 0"]),
    // Subcommands count by themselves.
    (
        &["CONFIG GET port", "Config Get", "CONFIG HELP x"],
        &["config|get 1 1 0", "config|help 0 1 0"],
    ),
    (
        &["OBJECT", "OBJECT ENCODING text"],
        &["object 0 1 0", "object|encoding 1 0 0"],
    ),
    // What does not exist has no name.
    (&["NOSUCH", "CONFIG NOSUCH", "NOSUCH GET"], &[]),
    // The client may not do it, or not now.
    (&["AUTH reader x", "GET text"], &["auth 1 0 0", "get 0 1 0"]),
    (
        &["SUBSCRIBE news", "GET text", "CONFIG GET port", "RESET"],
        &[
            "config|get 0 1 0",
            "get 0 1 0",
            "reset 1 0 0",
            "subscribe 1 0 0",
        ],
    ),
    (
        &["MULTI", "SAVE", "GET", "EXEC"],
        &["exec 1 0 1", "get 0 1 0", "multi 1 0 0", "save 0 1 0"],
    ),
    (&["EXEC", "EXEC 1"], &["exec 1 1 1"]),
    // The commands of a transaction count like any other, but only if they run.
    (
        &["MULTI", "GET text", "INCR text", "GET text", "EXEC"],
        &["exec 1 0 0", "get 2 0 0", "incr 1 0 1", "multi 1 0 0"],
    ),
    (
        &["MULTI", "GET text", "DISCARD"],
        &["discard 1 0 0", "multi 1 0 0"],
    ),
    (
        &["MULTI", "GET text", "GET", "GET text", "EXEC"],
        &["exec 1 0 1", "get 0 1 0", "multi 1 0 0"],
    ),
    (
        &["WATCH text", "SET text some", "MULTI", "GET text", "EXEC"],
        &["exec 1 0 0", "multi 1 0 0", "set 1 0 0", "watch 1 0 0"],
    ),
    // Wherever each of them runs.
    (
        &[
            "MULTI",
            "MSET a 1 b 1 c 1 d 1",
            "LPUSH a x",
            "LPUSH b x",
            "LPUSH c x",
            "LPUSH d x",
            "MGET a b c d",
            "SUNION a b c d",
            "CONFIG GET port",
            "CONFIG SET nothing 1",
            "ACL WHOAMI",
            "PUBLISH news x",
            "PUBSUB CHANNELS",
            "EXEC",
        ],
        &[
            "acl|whoami 1 0 0",
            "config|get 1 0 0",
            "config|set 1 0 1",
            "exec 1 0 0",
            "lpush 4 0 4",
            "mget 1 0 0",
            "mset 1 0 0",
            "multi 1 0 0",
            "publish 1 0 0",
            "pubsub|channels 1 0 0",
            "sunion 1 0 1",
        ],
    ),
];

/// What a client sends, and what the slow log has of that if its limit is 0: every command that has run, one after
/// the other. An `EXEC` is not among them.
const LOGGED: &[(&[&str], &[&str])] = &[
    (
        &["GET text", "GET", "NOSUCH", "INCR text"],
        &["GET text", "INCR text"],
    ),
    (
        &["MULTI", "GET text", "INCR text", "EXEC"],
        &["MULTI", "GET text", "INCR text"],
    ),
    (&["MULTI", "GET text", "DISCARD"], &["MULTI", "DISCARD"]),
    (&["MULTI", "GET", "GET text", "EXEC"], &["MULTI"]),
    (
        &["WATCH text", "SET text some", "MULTI", "GET text", "EXEC"],
        &["WATCH text", "SET text some", "MULTI"],
    ),
    // It counts what the limit is when a command has run.
    (
        &[
            "MULTI",
            "GET text",
            "CONFIG SET slowlog-log-slower-than 10000000",
            "GET a",
            "CONFIG SET slowlog-log-slower-than 0",
            "GET b",
            "EXEC",
        ],
        &[
            "MULTI",
            "GET text",
            "CONFIG SET slowlog-log-slower-than 0",
            "GET b",
        ],
    ),
    (
        &[
            "MULTI",
            "SET a 1",
            "SET b 1",
            "MGET a b c d",
            "SET c 1",
            "PING",
            "SET d 1",
            "INCR text",
            "EXEC",
        ],
        &[
            "MULTI",
            "SET a 1",
            "SET b 1",
            "MGET a b c d",
            "SET c 1",
            "PING",
            "SET d 1",
            "INCR text",
        ],
    ),
];

/// Everything in this file, for a server with `shards` shards. One of its own does not know them, so a
/// Redis has one.
pub async fn check(port: u16, shards: usize) {
    check_errors(port, shards).await;
    check_commands(port, shards).await;
    check_slow_log(port, shards).await;
    check_databases(port).await;
    check_sections(port).await;
    check_memory(port, shards).await;
}

/// Every error that a client gets is counted, whichever shard the client is on. The shards take turns in
/// getting the new ones.
async fn check_errors(port: u16, shards: usize) {
    let mut observer = Client::connect(port).await;
    observer.ask_well("SET text some").await;
    let reader = "ACL SETUSER reader on nopass -@all +echo";
    observer.ask_well(reader).await;
    for &(commands, errors) in ERRORS {
        observer.ask_well("CONFIG RESETSTAT").await;
        for _ in 0..shards {
            let mut client = Client::connect(port).await;
            client.send(commands.iter().chain(&["ECHO done"])).await;
            while client.reply().await != "$done" {}
        }
        let mut expected: BTreeMap<String, usize> = BTreeMap::new();
        for &error in errors {
            *expected.entry(error.to_owned()).or_default() += shards;
        }
        assert_eq!(counted(&mut observer).await, expected, "{commands:?}");
    }

    // An error that comes later than its command.
    observer.ask_well("CONFIG RESETSTAT").await;
    let mut waiting = Client::connect(port).await;
    let id = waiting.ask("CLIENT ID").await.replace(':', "");
    waiting.send(["BLPOP nothing 0"]).await;
    observer.until_waiting(1).await;
    let unblock = format!("CLIENT UNBLOCK {id} ERROR");
    assert_eq!(observer.ask(unblock).await, ":1");
    assert!(waiting.reply().await.starts_with("-UNBLOCKED "));
    let expected = |code: &str| BTreeMap::from([(code.to_owned(), 1_usize)]);
    assert_eq!(counted(&mut observer).await, expected("UNBLOCKED"));

    // One without a command.
    observer.ask_well("CONFIG RESETSTAT").await;
    let mut confused = Client::connect(port).await;
    confused.send_bytes(b"*1\r\n:1\r\n").await;
    let reply = confused.reply().await;
    assert!(reply.starts_with("-ERR Protocol error"), "{reply}");
    assert_eq!(counted(&mut observer).await, expected("ERR"));

    // One of a server that has no room.
    let policy = "CONFIG SET maxmemory-policy noeviction";
    observer.ask_well(policy).await;
    observer.ask_well("CONFIG SET maxmemory 1").await;
    observer.ask_well("CONFIG RESETSTAT").await;
    let reply = observer.ask("SET other 1").await;
    assert!(reply.starts_with("-OOM "), "{reply}");
    assert_eq!(counted(&mut observer).await, expected("OOM"));
    observer.ask_well("CONFIG SET maxmemory 0").await;
}

/// How many errors there have been of each kind.
async fn counted(client: &mut Client) -> BTreeMap<String, usize> {
    let info = client.ask("INFO errorstats").await;
    let lines = info.split("\\r\\n");
    let counts = lines.filter_map(|line| line.strip_prefix("errorstat_"));
    let counts = counts.map(|line| {
        let (code, count) = line.split_once(":count=").expect("a count");
        (code.to_owned(), count.parse().expect("a number"))
    });
    let counts: BTreeMap<String, usize> = counts.collect();
    let total = client.figure("stats", "total_error_replies").await;
    assert_eq!(total, counts.values().sum::<usize>(), "{info}");
    counts
}

/// Every command counts, whichever shard the client is on.
async fn check_commands(port: u16, shards: usize) {
    let mut observer = Client::connect(port).await;
    observer.ask_well("SET text some").await;
    let reader = "ACL SETUSER reader on nopass -@all +echo";
    observer.ask_well(reader).await;
    for &(commands, expected) in COMMANDS {
        observer.ask_well("CONFIG RESETSTAT").await;
        for _ in 0..shards {
            let mut client = Client::connect(port).await;
            client.send(commands.iter().chain(&["ECHO done"])).await;
            while client.reply().await != "$done" {}
        }
        let info = observer.ask("INFO commandstats").await;
        let processed = observer.figure("stats", "total_commands_processed");
        let processed = processed.await;
        let lines = info.split("\\r\\n");
        let lines = lines.filter_map(|line| line.strip_prefix("cmdstat_"));
        let mut calls = 0;
        let mut found: Vec<String> = lines
            .map(|line| {
                let (name, figures) = line.split_once(':').expect("a name");
                let figure = |wanted: &str| {
                    let mut all = figures.split(',').filter_map(|part| part.split_once('='));
                    let (_, figure) = all.find(|(name, _)| *name == wanted).expect("it is there");
                    figure.parse::<usize>().expect("a number")
                };
                calls += figure("calls");
                let [ran, refused, failed] =
                    ["calls", "rejected_calls", "failed_calls"].map(|name| figure(name) / shards);
                format!("{name} {ran} {refused} {failed}")
            })
            // The ones that this test sends itself.
            .filter(|line| {
                !["config|resetstat ", "echo "]
                    .iter()
                    .any(|own| line.starts_with(own))
            })
            .collect();
        found.sort();
        assert_eq!(found, expected, "{commands:?}");
        // What was refused is not among them, and the first `INFO` has not said that it ran itself.
        assert_eq!(processed, calls + 1, "{commands:?}");
    }
}

/// Every command that has run is in the slow log, if it took long enough, whichever shard the client is on and whether
/// it came alone or in a transaction.
async fn check_slow_log(port: u16, shards: usize) {
    let mut observer = Client::connect(port).await;
    observer.ask_well("SET text some").await;
    let limit = "CONFIG SET slowlog-log-slower-than";
    observer.ask_well(format!("{limit} 0")).await;
    for &(commands, expected) in LOGGED {
        for _ in 0..shards {
            let mut client = Client::connect(port).await;
            client.ask_well("CLIENT SETNAME me").await;
            observer.ask_well("SLOWLOG RESET").await;
            client.send(commands.iter().chain(&["ECHO done"])).await;
            while client.reply().await != "$done" {}
            observer.send(["SLOWLOG GET 100"]).await;
            let Reply::Array(entries) = observer.value().await else {
                panic!("no log");
            };
            // The newest one is the first.
            let entries = entries.iter().rev().map(ToString::to_string);
            let of_client = entries.filter(|entry| entry.ends_with(" $me]"));
            let mut found: Vec<String> = of_client
                .map(|entry| {
                    let (_, words) = entry.split_once(" [").expect("a command");
                    let (words, _) = words.split_once(']').expect("the end of it");
                    words.replace('$', "")
                })
                .collect();
            assert_eq!(found.pop().as_deref(), Some("ECHO done"));
            assert_eq!(found, expected, "{commands:?}");
        }
    }
    observer.ask_well(format!("{limit} 10000")).await;
}

/// All keys of a database count, and all that have a deadline, whichever shard they are on.
async fn check_databases(port: u16) {
    let mut client = Client::connect(port).await;
    client.ask_well("FLUSHALL").await;
    assert_eq!(databases(&mut client).await, "");
    for n in 0..20 {
        client.ask_well(format!("SET key:{n} v")).await;
    }
    for n in 0..8 {
        client.ask_well(format!("EXPIRE key:{n} 1000")).await;
    }
    client.ask_well("SELECT 3").await;
    for n in 0..5 {
        client.ask_well(format!("SET key:{n} v EX 100")).await;
    }
    client.ask_well("SELECT 0").await;
    for (command, expected) in [
        ("PING", "db0:keys=20,expires=8 db3:keys=5,expires=5"),
        (
            "PERSIST key:0",
            "db0:keys=20,expires=7 db3:keys=5,expires=5",
        ),
        ("SET key:1 v", "db0:keys=20,expires=6 db3:keys=5,expires=5"),
        (
            "DEL key:2 key:19",
            "db0:keys=18,expires=5 db3:keys=5,expires=5",
        ),
        ("SWAPDB 0 3", "db0:keys=5,expires=5 db3:keys=18,expires=5"),
        ("FLUSHDB", "db3:keys=18,expires=5"),
        ("FLUSHALL", ""),
    ] {
        client.ask_well(command).await;
        assert_eq!(databases(&mut client).await, expected, "after {command}");
    }
}

/// The lines about the databases, without the average time to live: it takes a Redis a while to find out.
async fn databases(client: &mut Client) -> String {
    let info = client.ask("INFO keyspace").await;
    let lines = info.split("\\r\\n").filter(|line| line.starts_with("db"));
    let counts = lines.filter_map(|line| line.split(",avg_ttl=").next());
    counts.collect::<Vec<_>>().join(" ")
}

/// `INFO` shows the sections that were asked for.
async fn check_sections(port: u16) {
    const USUAL: &str =
        "CPU Clients Cluster Errorstats Keyspace Memory Persistence Replication Server Stats";
    const ALL: &str = "CPU Clients Cluster Commandstats Errorstats Keyspace Memory Persistence \
                       Replication Server Stats";
    let mut client = Client::connect(port).await;
    for (command, expected) in [
        ("INFO", USUAL),
        ("INFO default", USUAL),
        ("INFO all", ALL),
        ("INFO everything", ALL),
        ("INFO default commandstats", ALL),
        ("INFO keyspace all", ALL),
        ("INFO server keyspace bogus", "Keyspace Server"),
        ("INFO KEYSPACE Server server", "Keyspace Server"),
        ("INFO errorstats commandstats", "Commandstats Errorstats"),
        ("INFO bogus", ""),
    ] {
        let info = client.ask(command).await;
        let lines = info[1..].split("\\r\\n");
        let names = lines.filter_map(|line| line.strip_prefix("# "));
        // Ours has nothing to say about these two.
        let names = names.filter(|name| !["Modules", "Latencystats"].contains(name));
        let names: BTreeSet<&str> = names.collect();
        assert_eq!(Vec::from_iter(names).join(" "), expected, "{command}");
    }
}

/// `MEMORY USAGE` finds a key wherever it is, and `MEMORY STATS` and `INFO` know what the process takes, both
/// in a transaction as well.
async fn check_memory(port: u16, shards: usize) {
    const NO_NUMBER: &str = "-ERR value is not an integer or out of range";
    const BAD_SYNTAX: &str = "-ERR syntax error";
    let mut client = Client::connect(port).await;
    let mut commands = Vec::new();
    let mut sizes = Vec::new();
    for key in keys_of_each_shard(shards, 1) {
        client.ask_well(format!("SET {key} value")).await;
        let command = format!("MEMORY USAGE {key}");
        let size = client.ask(&command).await;
        assert!(size.starts_with(':') && size != ":0", "{key}: {size}");
        for (options, expected) in [
            ("SAMPLES 5", size.as_str()),
            ("SAMPLES 1 samples 0", size.as_str()),
            ("SAMPLES", BAD_SYNTAX),
            ("SAMPLES -1", BAD_SYNTAX),
            ("SAMPLES x", NO_NUMBER),
            ("BOGUS 1", BAD_SYNTAX),
        ] {
            let reply = client.ask(format!("{command} {options}")).await;
            assert_eq!(reply, expected, "{options}");
        }
        commands.push(command);
        sizes.push(size);
    }
    assert_eq!(
        client.ask("MEMORY USAGE").await,
        "-ERR wrong number of arguments for 'memory|usage' command"
    );
    assert_eq!(client.ask("MEMORY USAGE missing").await, "$-1");
    let reply = client.ask("MEMORY USAGE missing SAMPLES x").await;
    assert_eq!(reply, NO_NUMBER);

    // With commands about no key in between.
    commands.extend(["MEMORY STATS", "MEMORY USAGE missing", "INFO memory"].map(str::to_owned));
    let replies = client.transaction(&commands).await;
    let expected = format!("[{} [", sizes.join(" "));
    assert!(replies.starts_with(&expected), "{replies}");
    assert!(replies.contains("] $-1 $# Memory"), "{replies}");
    for replies in [replies, client.ask("MEMORY STATS").await] {
        assert!(replies.contains("$total.allocated :"), "{replies}");
        assert!(!replies.contains("$total.allocated :0 "), "{replies}");
        assert!(!replies.contains("used_memory:0\\r"), "{replies}");
    }
}

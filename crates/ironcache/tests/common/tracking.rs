// SPDX-License-Identifier: MIT OR Apache-2.0
//! What clients hear that have their keys tracked (`CLIENT TRACKING`, CLIENT_TRACKING.md). All of this is
//! the same for a server with a single shard, for one with several, and for a real Redis.
//!
//! With four shards, each of the keys `a`, `b`, `c` and `d` is on another one.

use super::{Client, Reply};
use std::collections::BTreeSet;

/// Which commands read: what somebody else does before, what the client does, and which of the four keys
/// it hears of when they all change after that.
const READS: &[(&str, &str, &str)] = &[
    ("SET a 1", "GET a", "a"),
    ("", "GET a", "a"),
    ("RPUSH a x", "!GET a", "a"),
    ("SET a 1", "MGET a b c", "a b c"),
    ("SET a 1", "EXISTS a b; TOUCH c d", "a b c d"),
    (
        "SET a 1",
        "TTL a; TYPE b; STRLEN c; OBJECT ENCODING d",
        "a b c d",
    ),
    (
        "SET a 1",
        "DUMP a; SUBSTR b 0 0; GETBIT c 1; BITCOUNT d",
        "a b c d",
    ),
    ("SET a 1", "GETRANGE a 0 0; BITFIELD_RO c GET u8 0", "a c"),
    ("SET a 1", "MEMORY USAGE a; MEMORY USAGE d", "a d"),
    ("PFADD a x", "PFCOUNT a b", "a b"),
    (
        "RPUSH a x",
        "LRANGE a 0 -1; LLEN b; LINDEX c 0; LPOS d x",
        "a b c d",
    ),
    (
        "SADD a x",
        "SMEMBERS a; SCARD b; SISMEMBER c x; SRANDMEMBER d",
        "a b c d",
    ),
    ("SADD a x", "SINTER a b; SSCAN c 0", "a b c"),
    ("SADD a x", "SUNION a b c; SDIFF d a", "a b c d"),
    ("SADD a x", "SINTERCARD 2 a b", "a b"),
    (
        "HSET a f 1",
        "HGETALL a; HGET b f; HMGET c f; HSCAN d 0",
        "a b c d",
    ),
    (
        "ZADD a 1 x",
        "ZRANGE a 0 -1; ZSCORE b x; ZRANK c x; ZCOUNT d 0 1",
        "a b c d",
    ),
    ("ZADD a 1 x", "ZUNION 2 a b; ZDIFF 2 c d", "a b c d"),
    ("ZADD a 1 x", "ZINTERCARD 2 a b", "a b"),
    ("SET a 1", "MULTI; GET a; MGET b c; EXEC", "a b c"),
    ("SADD a x", "MULTI; SINTER a b; SET c 1; EXEC", "a b"),
    // In whichever database.
    ("", "SELECT 1; GET a; SELECT 0", "a"),
    // What the patterns lead to does not count.
    (
        "RPUSH a b c; SET b 1; SET c 2",
        "SORT_RO a ALPHA GET *",
        "a",
    ),
    // They count even if the command is wrong in another way.
    (
        "SADD a x",
        "!SINTERCARD 2 a b LIMIT -1; !ZUNION 2 c d BOGUS",
        "a b c d",
    ),
    ("RPUSH a b", "!SORT_RO a GET * BOGUS", "a"),
    ("", "MULTI; SINTERCARD 2 b c LIMIT -1; EXEC", "b c"),
    // These are for writing, even if they only have a look this time.
    ("RPUSH a b c; SET b 1; SET c 2", "SORT a ALPHA GET *", ""),
    ("SET a 1", "GETEX a; BITFIELD b GET u8 0", ""),
    ("SET a 1", "GETSET a 2; GETDEL b; SET c 1 GET", ""),
    (
        "SADD a x y",
        "SMOVE a b x; SMOVE a c z; SUNIONSTORE d a b",
        "",
    ),
    ("SET a 1", "COPY a b; RENAME a c", ""),
    ("RPUSH a x", "LMOVE a b LEFT LEFT; BLPOP a b 0", ""),
    ("ZADD a 1 x", "ZUNIONSTORE b 1 a; ZRANGESTORE c a 0 -1", ""),
    // Nobody has seen anything.
    ("SET a 1", "!GET; !GET a b", ""),
    ("SET a 1", "WATCH a; UNWATCH", ""),
    ("SET a 1", "MULTI; GET a; DISCARD", ""),
    ("SET a 1", "KEYS *; SCAN 0; RANDOMKEY; DBSIZE", ""),
];

/// Which commands change something: what somebody else does before the client reads all four keys, what
/// they do after that, and which keys the client hears of.
const CHANGES: &[(&str, &str, &str)] = &[
    ("", "SET a 1", "a"),
    ("SET a 1", "SET a 1", "a"),
    ("SET a 1", "SET a 2 NX", ""),
    ("SET a 1", "SET b 2 XX", ""),
    ("", "MSET a 1 b 2 c 3 d 4", "a b c d"),
    ("", "MSETNX a 1 b 2", "a b"),
    ("SET b 1", "MSETNX a 1 b 2", ""),
    ("SET a 1; SET c 1", "DEL a b c d", "a c"),
    ("SET a 1; SET c 1", "UNLINK a b c d", "a c"),
    ("SET a 1", "EXPIRE a 100", "a"),
    ("SET a 1", "EXPIRE a -1", "a"),
    ("SET a 1 EX 100", "PERSIST a", "a"),
    ("SET a 1", "PERSIST a", ""),
    ("SET a 1 EX 100", "GETEX a PERSIST", "a"),
    ("SET a 1", "GETEX a; GET a; TTL a", ""),
    ("SET a 1", "GETDEL a", "a"),
    (
        "SET a 1",
        "APPEND a x; INCR b; SETRANGE c 1 x; SETBIT d 1 1",
        "a b c d",
    ),
    ("RPUSH a x", "!APPEND a x", ""),
    ("SET a 1; SET b 2", "RENAME a b", "a b"),
    ("SET a 1; SET b 2", "RENAMENX a b", ""),
    ("SET a 1", "COPY a b", "b"),
    ("SET a 1; SET b 2", "COPY a b", ""),
    ("SET a 1", "MOVE a 1", "a"),
    ("RPUSH a x", "LMOVE a b LEFT RIGHT", "a b"),
    ("RPUSH a x", "RPOPLPUSH a b", "a b"),
    ("", "LMOVE a b LEFT RIGHT", ""),
    ("SADD a x", "SMOVE a b x", "a b"),
    ("SADD a x", "SMOVE a b y; SADD a x; SREM a y", ""),
    ("SADD a x", "SUNIONSTORE c a b", "c"),
    ("SADD a x; SADD c y", "SINTERSTORE c a b", "c"),
    ("SADD a x", "SINTERSTORE c a b", ""),
    ("ZADD a 1 x", "ZUNIONSTORE c 2 a b", "c"),
    ("ZADD a 1 x", "ZRANGESTORE b a 0 -1", "b"),
    ("RPUSH a 2 1", "SORT a STORE b", "b"),
    ("SET a 1", "BITOP NOT b a", "b"),
    ("PFADD a x", "PFMERGE b a", "b"),
    ("HSET a f 1", "HSET a f 1", "a"),
    ("HSET a f 1", "HDEL a f", "a"),
    ("HSET a f 1", "HDEL a g", ""),
    ("RPUSH c x", "LMPOP 3 a b c LEFT", "c"),
    ("RPUSH d x", "BLPOP a b c d 0", "d"),
    ("ZADD d 1 x", "BZPOPMIN a b c d 0", "d"),
    ("RPUSH a x", "BLMOVE a b LEFT LEFT 0", "a b"),
    ("", "MULTI; SET a 1; SET b 1; EXEC", "a b"),
    ("", "MULTI; SET a 1; SET b 1; DISCARD", ""),
    (
        "RPUSH a x",
        "MULTI; SET b 1; LMOVE a c LEFT LEFT; DEL d; EXEC",
        "a b c",
    ),
    ("", "SELECT 1; SET a 1; SELECT 0", "a"),
    ("", "FLUSHALL", "*"),
    ("", "FLUSHDB", "*"),
    ("", "SELECT 1; FLUSHDB; SELECT 0", "*"),
    ("SET a 1", "MULTI; DEL a; FLUSHALL; SET b 1; EXEC", "* a"),
];

/// Who does something in a story.
#[derive(Clone, Copy)]
enum Who {
    /// The client that has its keys tracked.
    Reader,
    /// Another one.
    Writer,
}
use Who::{Reader, Writer};

/// Who does something, what that is, and what the reader hears then.
type Step = (Who, &'static str, &'static str);

/// What happens to a client with certain options.
const STORIES: &[(&str, &[Step])] = &[
    (
        "",
        &[
            (Reader, "GET a", ""),
            (Writer, "SET a 1", "a"),
            // Once is enough.
            (Writer, "SET a 2", ""),
            (Reader, "GET a; GET a", ""),
            (Writer, "SET a 3; SET b 3", "a"),
            // It hears of what it does itself, too.
            (Reader, "GET a; SET a 1", "a"),
            (Reader, "MULTI; GET a; SET a 1; GET b; EXEC", "a"),
            (Writer, "SET a 1; SET b 1", "b"),
            (Reader, "MULTI; SET a 1; GET a; EXEC", ""),
            (Writer, "SET a 1", "a"),
            (Reader, "EXISTS a; FLUSHALL", "*"),
            (Writer, "SET a 1", ""),
        ],
    ),
    // On and off.
    (
        "",
        &[
            (Reader, "GET a; CLIENT TRACKING off", ""),
            (Writer, "SET a 1", ""),
            (Reader, "GET b; CLIENT TRACKING on; GET c", ""),
            (Writer, "MSET a 1 b 1 c 1", "c"),
            (
                Reader,
                "MULTI; CLIENT TRACKING off; GET a; CLIENT TRACKING on; GET b; GET c; EXEC; GET d",
                "",
            ),
            (Writer, "MSET a 1 b 1 c 1 d 1", "b c d"),
            (Reader, "GET a; RESET; HELLO 3; GET b", ""),
            (Writer, "MSET a 1 b 1", ""),
            // It cannot be told in the old protocol.
            (Reader, "CLIENT TRACKING on; GET a; HELLO 2", ""),
            (Writer, "SET a 1", ""),
            (Reader, "HELLO 3; GET b", ""),
            (Writer, "MSET a 1 b 1", "b"),
        ],
    ),
    (
        " OPTIN",
        &[
            (Reader, "GET a", ""),
            (Writer, "SET a 1", ""),
            (Reader, "CLIENT CACHING yes; GET a; GET b", ""),
            (Writer, "MSET a 1 b 1", "a"),
            (Reader, "CLIENT CACHING yes; MGET a b c; GET d", ""),
            (Writer, "MSET a 1 b 1 c 1 d 1", "a b c"),
            (
                Reader,
                "CLIENT CACHING yes; MULTI; GET a; GET b; EXEC; GET c",
                "",
            ),
            (Writer, "MSET a 1 b 1 c 1", "a b"),
            (
                Reader,
                "MULTI; GET a; CLIENT CACHING yes; GET b; GET c; EXEC; GET d",
                "",
            ),
            (Writer, "MSET a 1 b 1 c 1 d 1", "b c"),
            (Reader, "MULTI; CLIENT CACHING yes; EXEC; GET a", ""),
            (Reader, "CLIENT CACHING yes; PING; GET b", ""),
            (Reader, "CLIENT CACHING yes; CLIENT ID; GET c", ""),
            (Writer, "MSET a 1 b 1 c 1", "c"),
        ],
    ),
    (
        " OPTOUT",
        &[
            (Reader, "GET a", ""),
            (Writer, "SET a 1", "a"),
            (Reader, "CLIENT CACHING no; GET a; GET b", ""),
            (Writer, "MSET a 1 b 1", "b"),
            (Reader, "CLIENT CACHING no; MGET a b; MGET c d", ""),
            (Writer, "MSET a 1 b 1 c 1 d 1", "c d"),
            (
                Reader,
                "CLIENT CACHING no; MULTI; GET a; GET b; EXEC; GET c",
                "",
            ),
            (Writer, "MSET a 1 b 1 c 1", "c"),
        ],
    ),
    (
        " NOLOOP",
        &[
            (Reader, "GET a; SET a 1", ""),
            // It has to read it again.
            (Writer, "SET a 2", ""),
            (Reader, "EXISTS a b c d; MSET a 1 b 1 c 1", ""),
            (Writer, "MSET a 1 b 1 c 1 d 1", "d"),
            (Reader, "EXISTS a b; MULTI; SET a 1; SET b 1; EXEC", ""),
            (Writer, "DEL a b c d; SADD a x y; SADD b z", ""),
            (
                Reader,
                "EXISTS a b c d; SMOVE a b x; SUNIONSTORE c a b; RENAME c d",
                "",
            ),
            (Reader, "EXISTS a; FLUSHALL", "*"),
        ],
    ),
    (
        " BCAST",
        &[
            (Writer, "SET a 1", "a"),
            (Writer, "MSET a 1 b 1 c 1", "a b c"),
            (Writer, "SET d 1 XX; GET a", ""),
            (Reader, "GET d; SET a 1", "a"),
            (Writer, "MULTI; DEL a; SET d 1; EXEC", "a d"),
            (Writer, "FLUSHDB", "*"),
        ],
    ),
    (
        " BCAST PREFIX a PREFIX b:",
        &[
            (
                Writer,
                "MSET a 1 ab 1 abc 1 b 1 b: 1 b:c 1 c 1 d 1",
                "a ab abc b: b:c",
            ),
            (Writer, "RENAME ab c", "ab"),
            (Writer, "SUNIONSTORE b:c nothing; SADD e a", "b:c"),
            // More prefixes come on top.
            (Reader, "CLIENT TRACKING on BCAST PREFIX d; GET c", ""),
            (Writer, "MSET a 1 b: 1 c 1 d 1", "a b: d"),
            (Reader, "CLIENT TRACKING off", ""),
            (Writer, "MSET a 1 b: 1 c 1 d 1", ""),
            (Reader, "CLIENT TRACKING on; GET c", ""),
            (Writer, "MSET a 1 b: 1 c 1 d 1", "c"),
        ],
    ),
    (
        " BCAST NOLOOP",
        &[
            (Reader, "SET a 1", ""),
            (Reader, "MULTI; SET a 1; SET b 1; EXEC; MSET c 1 d 1", ""),
            (Writer, "RENAME a b", "a b"),
        ],
    ),
];

/// Have `client` do something: commands, separated by `; `. One with a `!` in front has to fail, and none of
/// the others. Returns what the client is told by the way: the keys that have changed, `*` for all keys, or
/// `gone` if the client is gone that was to be told instead.
///
/// Whoever has got the reply to a change can rely on it that everybody has been told before they get any
/// other reply. So nothing here has to wait for a message.
pub async fn told(client: &mut Client, commands: &str) -> String {
    let commands = commands.split("; ").filter(|command| !command.is_empty());
    let commands: Vec<&str> = commands.collect();
    let mut told = BTreeSet::new();
    if !commands.is_empty() {
        let sent = commands
            .iter()
            .map(|command| command.trim_start_matches('!'));
        client.send(sent).await;
        hear(client, &commands, &mut told).await;
    }
    // With BCAST, Redis tells a client of its own changes when it has run all that the client has sent.
    client.send(["PING the-end"]).await;
    hear(client, &["PING the-end"], &mut told).await;
    in_one_line(told)
}

/// What `client` is told until it has got the replies to all of these commands, which it has sent already.
pub async fn told_until_replied(client: &mut Client, commands: &[&str]) -> String {
    let mut told = BTreeSet::new();
    hear(client, commands, &mut told).await;
    in_one_line(told)
}

fn in_one_line(told: BTreeSet<String>) -> String {
    told.into_iter().collect::<Vec<_>>().join(" ")
}

/// Add to `told` what `client` is told until it has got the replies to all of these commands.
async fn hear(client: &mut Client, commands: &[&str], told: &mut BTreeSet<String>) {
    let mut commands = commands.iter().peekable();
    while let Some(command) = commands.peek() {
        let reply = client.value().await;
        if let Some(keys) = changed_keys(&reply) {
            told.extend(keys);
        } else {
            let fails = reply.to_string().starts_with('-');
            assert_eq!(fails, command.starts_with('!'), "{command}: {reply}");
            commands.next();
        }
    }
}

/// What a message says about keys. `None` if it is something else, like the reply to a command.
pub fn changed_keys(message: &Reply) -> Option<Vec<String>> {
    let Reply::Array(items) = message else {
        return None;
    };
    let [first, second, third] = items.as_slice() else {
        return None;
    };
    match (first.to_string().as_str(), second.to_string().as_str()) {
        (">", "$invalidate") | ("$message", "$__redis__:invalidate") => Some(match third {
            Reply::Array(keys) => {
                let names = keys.iter().map(|key| key.to_string().replacen('$', "", 1));
                names.collect()
            }
            Reply::One(_) => vec!["*".to_owned()],
        }),
        (">", "$tracking-redir-broken") => Some(vec!["gone".to_owned()]),
        _ => None,
    }
}

/// A new client that has its keys tracked, with these options (each with a space in front).
pub async fn tracked(port: u16, options: &str) -> Client {
    let mut client = Client::connect(port).await;
    client.ask_well("HELLO 3").await;
    client
        .ask_well(format!("CLIENT TRACKING on{options}"))
        .await;
    client
}

/// Check what is written above with the server at `port`. Connections go to its shards in turn, so everything
/// is done once for a client of each shard.
pub async fn check(port: u16, shards: usize) {
    let mut writer = Client::connect(port).await;
    for _ in 0..shards {
        let mut reader = tracked(port, "").await;
        for &(before, command, expected) in READS {
            told(&mut writer, &format!("FLUSHALL; {before}")).await;
            assert_eq!(told(&mut reader, "").await, "*");
            assert_eq!(told(&mut reader, command).await, "", "{command}");
            told(&mut writer, "SET a 1; SET b 1; SET c 1; SET d 1").await;
            let heard = told(&mut reader, "").await;
            assert_eq!(heard, expected, "{before:?}, {command}");
        }
        for &(before, change, expected) in CHANGES {
            told(&mut writer, &format!("FLUSHALL; {before}")).await;
            assert_eq!(told(&mut reader, "EXISTS a b c d").await, "*");
            told(&mut writer, change).await;
            let heard = told(&mut reader, "").await;
            assert_eq!(heard, expected, "{before:?}, {change}");
        }
    }
    for (options, steps) in STORIES {
        for _ in 0..shards {
            told(&mut writer, "FLUSHALL").await;
            let mut reader = tracked(port, options).await;
            for (number, &(who, commands, expected)) in steps.iter().enumerate() {
                let heard = match who {
                    Reader => told(&mut reader, commands).await,
                    Writer => {
                        told(&mut writer, commands).await;
                        told(&mut reader, "").await
                    }
                };
                assert_eq!(heard, expected, "{options:?}, step {number}: {commands}");
            }
        }
    }
}

/// Check what happens if a client has another one hear of the changes to its keys.
pub async fn check_redirection(port: u16, shards: usize) {
    /// What the other one does first, and whether it can hear anything then.
    const TARGETS: &[(&str, bool)] = &[
        ("HELLO 3", true),
        ("SUBSCRIBE __redis__:invalidate", true),
        ("PSUBSCRIBE news:*", true),
        // It could not tell a message from a reply.
        ("PING", false),
    ];
    let mut writer = Client::connect(port).await;
    for &(first, can_hear) in TARGETS {
        for protocol in [2, 3].repeat(shards) {
            let what = format!("RESP{protocol}, to one after {first}");
            told(&mut writer, "FLUSHALL").await;
            let mut target = Client::connect(port).await;
            let id = target.ask("CLIENT ID").await.replace(':', "");
            told(&mut target, first).await;
            let mut reader = Client::connect(port).await;
            let start = format!("HELLO {protocol}; CLIENT TRACKING on REDIRECT {id}; GET a");
            assert_eq!(told(&mut reader, &start).await, "", "{what}");
            for (change, expected) in [("SET a 1", "a"), ("FLUSHALL", "*")] {
                told(&mut writer, change).await;
                assert_eq!(told(&mut reader, "").await, "", "{what}");
                let expected = if can_hear { expected } else { "" };
                assert_eq!(told(&mut target, "").await, expected, "{what}");
            }

            // It goes away.
            told(&mut reader, "GET a").await;
            told(&mut writer, &format!("CLIENT KILL ID {id}; SET a 1")).await;
            let expected = if protocol == 3 { "gone" } else { "" };
            assert_eq!(told(&mut reader, "").await, expected, "{what}");
            let info = reader.ask("CLIENT TRACKINGINFO").await;
            assert!(info.contains("$broken_redirect"), "{what}: {info}");
            told(
                &mut reader,
                "CLIENT TRACKING off; CLIENT TRACKING on; GET a",
            )
            .await;
            told(&mut writer, "SET a 1").await;
            let expected = if protocol == 3 { "a" } else { "" };
            assert_eq!(told(&mut reader, "").await, expected, "{what}");
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Made-up commands with arguments that make little sense: too many or too few of them, numbers that are none,
//! options that do not go together, keys of another type. Whoever sends one has made a mistake, and should hear the
//! same about it from us as from a real Redis 7.4.

use super::Client;
use ironcache_env::{Rng as _, SplitMix64};
use std::collections::BTreeMap;

/// What there is before each of the commands.
const BEFORE: [&str; 8] = [
    "FLUSHALL",
    "SET s hello",
    "SET n 10",
    "RPUSH l a b c a 1",
    "SADD t a b c",
    "SADD i 1 2 3",
    "HSET h a 1 b x c 2.5",
    "ZADD z 1 a 2 b 3 c",
];

/// Complete commands, with all the words that go together. A mistake in one of these comes late, or is a small one.
const COMPLETE: &[&str] = &[
    "BITCOUNT s 0 -1 BIT",
    "BITFIELD s GET u8 0 OVERFLOW SAT INCRBY i8 8 1 SET u8 #1 5",
    "BITOP AND d s n",
    "BITPOS s 1 0 -1 BYTE",
    "COPY s d DB 1 REPLACE",
    "EXPIRE s 100 GT",
    "GETEX s EX 100",
    "GETRANGE s 1 -1",
    "HEXPIRE h 100 NX FIELDS 2 a b",
    "HINCRBY h a 1",
    "HPERSIST h FIELDS 1 a",
    "HPEXPIREAT h 99999999999999 GT FIELDS 1 a",
    "HPTTL h FIELDS 2 a b",
    "HRANDFIELD h 2 WITHVALUES",
    "HSCAN h 0 MATCH * COUNT 10 NOVALUES",
    "HSET h a 1 d 2",
    "LINSERT l BEFORE b x",
    "LMOVE l d LEFT RIGHT",
    "LMPOP 2 d l LEFT COUNT 2",
    "LPOP l 2",
    "LPOS l a RANK 1 COUNT 2 MAXLEN 10",
    "LRANGE l 0 -1",
    "LREM l -1 a",
    "LSET l 0 x",
    "LTRIM l 1 2",
    "MOVE s 1",
    "PEXPIREAT s 99999999999999 NX",
    "PSETEX s 100000 x",
    "RESTORE d 0 x REPLACE ABSTTL IDLETIME 10",
    "RESTORE d 100000 x FREQ 10",
    "SCAN 0 MATCH * COUNT 10 TYPE string",
    "SET s x GET EX 100",
    "SET s x XX KEEPTTL",
    "SETBIT s 7 1",
    "SETRANGE s 1 x",
    "SINTERCARD 2 t i LIMIT 1",
    "SMOVE t d a",
    "SORT l BY nosort LIMIT 0 2 GET # DESC ALPHA STORE d",
    "SPOP t 2",
    "SRANDMEMBER t -2",
    "SSCAN t 0 MATCH * COUNT 10",
    "SWAPDB 0 1",
    "ZADD z GT INCR 1 a",
    "ZADD z NX CH 1 a 2 d",
    "ZADD z XX LT CH 1 a 2 b",
    "ZCOUNT z (1 +inf",
    "ZDIFF 2 z d WITHSCORES",
    "ZINTER 2 z t WEIGHTS 1 2 AGGREGATE MAX WITHSCORES",
    "ZINTERCARD 2 z t LIMIT 1",
    "ZINTERSTORE d 2 z t WEIGHTS 1 2 AGGREGATE MIN",
    "ZLEXCOUNT z [a (c",
    "ZMPOP 2 d z MIN COUNT 2",
    "ZPOPMAX z 2",
    "ZPOPMIN z 2",
    "ZRANDMEMBER z 2 WITHSCORES",
    "ZRANGE z 0 -1 REV WITHSCORES",
    "ZRANGE z (1 3 BYSCORE LIMIT 0 2 WITHSCORES",
    "ZRANGE z [c [a BYLEX REV LIMIT 0 2",
    "ZRANGEBYLEX z [a [c LIMIT 0 2",
    "ZRANGEBYSCORE z 1 3 WITHSCORES LIMIT 0 2",
    "ZRANGESTORE d z 3 1 BYSCORE REV LIMIT 0 2",
    "ZRANGESTORE d z [a [c BYLEX",
    "ZRANK z a WITHSCORE",
    "ZREMRANGEBYLEX z - [b",
    "ZREMRANGEBYRANK z 0 1",
    "ZREMRANGEBYSCORE z 1 2",
    "ZREVRANGE z 0 -1 WITHSCORES",
    "ZREVRANGEBYLEX z [c [a LIMIT 0 2",
    "ZREVRANGEBYSCORE z 3 1 WITHSCORES LIMIT 0 2",
    "ZSCAN z 0 MATCH * COUNT 10",
    "ZUNION 2 z t WEIGHTS 1 2 AGGREGATE SUM WITHSCORES",
    "ZUNIONSTORE d 2 z t WEIGHTS 1 2 AGGREGATE SUM",
];

/// The keys from [`BEFORE`]. The last two do not exist.
const KEYS: &str = "s n l t i h z m d";

const VALUES: &str = "0 1 -1 2 3 10 abc 1.5 -1.5 a b c x (1 (2 [a (b + - +inf -inf nan inf 1e3 9223372036854775807 \
     9223372036854775808 -9223372036854775808 99999999999999999999 2147483648 007 -0 +5 1a é";

/// Each command, with the words that mean something to it or to one of its relatives.
const COMMANDS: &[(&str, &str)] = &[
    ("APPEND", ""),
    ("BITCOUNT", "BYTE BIT"),
    (
        "BITFIELD",
        "GET SET INCRBY OVERFLOW WRAP SAT FAIL u8 i8 u64 i64 #1",
    ),
    ("BITFIELD_RO", "GET SET u8 i8"),
    ("BITOP", "AND OR XOR NOT"),
    ("BITPOS", "BYTE BIT"),
    ("COPY", "DB REPLACE"),
    ("DBSIZE", ""),
    ("DECR", ""),
    ("DECRBY", ""),
    ("DEL", ""),
    ("DUMP", ""),
    ("ECHO", ""),
    ("EXISTS", ""),
    ("EXPIRE", "NX XX GT LT"),
    ("EXPIREAT", "NX XX GT LT"),
    ("EXPIRETIME", ""),
    ("GET", ""),
    ("GETBIT", ""),
    ("GETDEL", ""),
    ("GETEX", "EX PX EXAT PXAT PERSIST"),
    ("GETRANGE", ""),
    ("GETSET", ""),
    ("HDEL", ""),
    ("HEXISTS", ""),
    ("HEXPIRE", "NX XX GT LT FIELDS"),
    ("HEXPIREAT", "NX XX GT LT FIELDS"),
    ("HEXPIRETIME", "FIELDS"),
    ("HGET", ""),
    ("HGETALL", ""),
    ("HINCRBY", ""),
    ("HINCRBYFLOAT", ""),
    ("HKEYS", ""),
    ("HLEN", ""),
    ("HMGET", ""),
    ("HMSET", ""),
    ("HPERSIST", "FIELDS"),
    ("HPEXPIRE", "NX XX GT LT FIELDS"),
    ("HPEXPIREAT", "NX XX GT LT FIELDS"),
    ("HPEXPIRETIME", "FIELDS"),
    ("HPTTL", "FIELDS"),
    ("HRANDFIELD", "WITHVALUES"),
    ("HSCAN", "MATCH COUNT NOVALUES"),
    ("HSET", ""),
    ("HSETNX", ""),
    ("HSTRLEN", ""),
    ("HTTL", "FIELDS"),
    ("HVALS", ""),
    ("INCR", ""),
    ("INCRBY", ""),
    ("INCRBYFLOAT", ""),
    ("KEYS", ""),
    ("LINDEX", ""),
    ("LINSERT", "BEFORE AFTER"),
    ("LLEN", ""),
    ("LMOVE", "LEFT RIGHT"),
    ("LMPOP", "LEFT RIGHT COUNT"),
    ("LPOP", "COUNT"),
    ("LPOS", "RANK COUNT MAXLEN"),
    ("LPUSH", ""),
    ("LPUSHX", ""),
    ("LRANGE", ""),
    ("LREM", ""),
    ("LSET", ""),
    ("LTRIM", ""),
    ("MGET", ""),
    ("MOVE", ""),
    ("MSET", ""),
    ("MSETNX", ""),
    ("OBJECT", "ENCODING REFCOUNT IDLETIME FREQ HELP"),
    ("PERSIST", ""),
    ("PEXPIRE", "NX XX GT LT"),
    ("PEXPIREAT", "NX XX GT LT"),
    ("PEXPIRETIME", ""),
    ("PFADD", ""),
    ("PFCOUNT", ""),
    ("PFMERGE", ""),
    ("PING", ""),
    ("PSETEX", ""),
    ("PTTL", ""),
    ("RANDOMKEY", ""),
    ("RENAME", ""),
    ("RENAMENX", ""),
    ("RESTORE", "REPLACE ABSTTL IDLETIME FREQ"),
    ("RPOP", ""),
    ("RPOPLPUSH", ""),
    ("RPUSH", ""),
    ("RPUSHX", ""),
    ("SADD", ""),
    ("SCAN", "MATCH COUNT TYPE string list"),
    ("SCARD", ""),
    ("SDIFF", ""),
    ("SDIFFSTORE", ""),
    ("SELECT", ""),
    ("SET", "NX XX GET EX PX EXAT PXAT KEEPTTL"),
    ("SETBIT", ""),
    ("SETEX", ""),
    ("SETNX", ""),
    ("SETRANGE", ""),
    ("SINTER", ""),
    ("SINTERCARD", "LIMIT"),
    ("SINTERSTORE", ""),
    ("SISMEMBER", ""),
    ("SMEMBERS", ""),
    ("SMISMEMBER", ""),
    ("SMOVE", ""),
    ("SORT", "BY GET LIMIT ASC DESC ALPHA STORE nosort *"),
    ("SORT_RO", "BY GET LIMIT ASC DESC ALPHA nosort *"),
    ("SPOP", ""),
    ("SRANDMEMBER", "WITHVALUES"),
    ("SREM", ""),
    ("SSCAN", "MATCH COUNT NOVALUES"),
    ("STRLEN", ""),
    ("SUBSTR", ""),
    ("SUNION", ""),
    ("SUNIONSTORE", ""),
    ("SWAPDB", ""),
    ("TOUCH", ""),
    ("TTL", ""),
    ("TYPE", ""),
    ("UNLINK", ""),
    ("ZADD", "NX XX GT LT CH INCR"),
    ("ZCARD", ""),
    ("ZCOUNT", ""),
    ("ZDIFF", "WITHSCORES"),
    ("ZDIFFSTORE", "WITHSCORES"),
    ("ZINCRBY", ""),
    ("ZINTER", "WEIGHTS AGGREGATE SUM MIN MAX WITHSCORES"),
    ("ZINTERCARD", "LIMIT WITHSCORES WEIGHTS"),
    ("ZINTERSTORE", "WEIGHTS AGGREGATE SUM MIN MAX WITHSCORES"),
    ("ZLEXCOUNT", ""),
    ("ZMPOP", "MIN MAX COUNT"),
    ("ZMSCORE", ""),
    ("ZPOPMAX", "COUNT WITHSCORES"),
    ("ZPOPMIN", "COUNT WITHSCORES"),
    ("ZRANDMEMBER", "WITHSCORES"),
    ("ZRANGE", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZRANGEBYLEX", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZRANGEBYSCORE", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZRANGESTORE", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZRANK", "WITHSCORE"),
    ("ZREM", ""),
    ("ZREMRANGEBYLEX", ""),
    ("ZREMRANGEBYRANK", ""),
    ("ZREMRANGEBYSCORE", ""),
    ("ZREVRANGE", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZREVRANGEBYLEX", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZREVRANGEBYSCORE", "BYSCORE BYLEX REV LIMIT WITHSCORES"),
    ("ZREVRANK", "WITHSCORE"),
    ("ZSCAN", "MATCH COUNT NOSCORES"),
    ("ZSCORE", ""),
    ("ZUNION", "WEIGHTS AGGREGATE SUM MIN MAX WITHSCORES"),
    ("ZUNIONSTORE", "WEIGHTS AGGREGATE SUM MIN MAX WITHSCORES"),
];

/// What these reply depends on chance, comes in an order that nobody promises, or says more about the server than
/// about the data. So only their errors have to be the same.
const ONLY_ERRORS: &str = "DUMP HGETALL HINCRBYFLOAT HKEYS HRANDFIELD HSCAN HVALS INCRBYFLOAT KEYS OBJECT RANDOMKEY \
     SCAN SDIFF SINTER SMEMBERS SORT SORT_RO SPOP SRANDMEMBER SSCAN SUNION ZRANDMEMBER ZSCAN";

/// Whether Redis may take something in such a command for right that makes no sense. Ours refuses it.
fn is_left_out(name: &str, words: &[&str]) -> bool {
    let has_one_of = |others: &[&str]| words.iter().any(|word| others.contains(word));
    match name {
        // Redis calculates with the largest number there is, or the least, and gets one that it should not.
        "GETEX" | "PSETEX" | "SET" => has_one_of(&["9223372036854775807"]),
        "LSET" => has_one_of(&["9223372036854775807", "-9223372036854775808"]),
        // It has the C library read a cursor, which does not mind a sign.
        "HSCAN" | "SSCAN" | "ZSCAN" => has_one_of(&["+5", "-0"]),
        // And it goes on somewhere, whatever the number is. Ours says which shard it is about.
        "SCAN" => has_one_of(&["+5", "-0", "9223372036854775807"]),
        _ => false,
    }
}

fn one_of<'a>(dice: &mut SplitMix64, words: &'a str) -> &'a str {
    let count = words.split_whitespace().count() as u64;
    let nth = dice.gen_below(count) as usize;
    words.split_whitespace().nth(nth).unwrap()
}

/// Whether something happens that happens so often in a hundred times.
fn happens(dice: &mut SplitMix64, often: u64) -> bool {
    dice.gen_below(100) < often
}

/// A word for a command that knows these `options`.
fn some_word(dice: &mut SplitMix64, options: &'static str) -> &'static str {
    if !options.is_empty() && happens(dice, 50) {
        one_of(dice, options)
    } else if happens(dice, 25) {
        one_of(dice, KEYS)
    } else {
        one_of(dice, VALUES)
    }
}

/// A command with any words that it could have.
fn any_words(dice: &mut SplitMix64) -> Vec<&'static str> {
    let (name, options) = COMMANDS[dice.gen_below(COMMANDS.len() as u64) as usize];
    let mut words = vec![name];
    if !options.is_empty() && happens(dice, 10) {
        words.push(one_of(dice, options));
    }
    // Mostly it begins with a key of the right type.
    let key = match name.as_bytes()[0] {
        b'H' => "h",
        b'L' => "l",
        b'S' => "t",
        b'Z' => "z",
        _ => "s",
    };
    if happens(dice, 57) {
        words.push(key);
    } else if happens(dice, 88) {
        words.push(one_of(dice, KEYS));
    }
    for _ in 0..dice.gen_below(7) {
        words.push(some_word(dice, options));
    }
    words
}

/// One of the [`COMPLETE`] commands, with up to two mistakes.
fn nearly_right(dice: &mut SplitMix64) -> Vec<&'static str> {
    let command = COMPLETE[dice.gen_below(COMPLETE.len() as u64) as usize];
    let mut words: Vec<&str> = command.split(' ').collect();
    let mut known = COMMANDS.iter().filter(|(name, _)| *name == words[0]);
    let (_, options) = known.next().unwrap();
    for _ in 0..dice.gen_below(3) {
        // The first one is the name.
        let last = words.len() - 1;
        let at = 1 + dice.gen_below(last as u64) as usize;
        match dice.gen_below(5) {
            0 if last > 1 => {
                words.remove(at);
            }
            1 => words.insert(at, some_word(dice, options)),
            2 => words.swap(at, last),
            3 => {
                // An option comes again, with what belongs to it.
                let end = words.len().min(at + 1 + dice.gen_below(3) as usize);
                words.extend_from_within(at..end);
            }
            _ => words[at] = some_word(dice, options),
        }
    }
    words
}

fn made_up(dice: &mut SplitMix64) -> String {
    let words = if happens(dice, 50) {
        any_words(dice)
    } else {
        nearly_right(dice)
    };
    if is_left_out(words[0], &words) {
        return made_up(dice);
    }
    let command = words.join(" ");
    if happens(dice, 10) {
        command.to_lowercase()
    } else {
        command
    }
}

/// The reply to a command that comes after all of [`BEFORE`].
async fn answer(client: &mut Client) -> String {
    for _ in BEFORE {
        client.reply().await;
    }
    let answer = client.reply().await;
    // It may have gone to another database.
    assert_eq!(client.reply().await, "+OK");
    answer
}

/// Send the same `count` commands to the real Redis at `redis_port` and to the server at `port`. What Redis refuses has
/// to be refused in the same words, and what it does has to be done with the same reply.
pub async fn compare(redis_port: u16, port: u16, seed: u64, count: usize) {
    const AT_ONCE: usize = 100;
    let mut dice = SplitMix64::new(seed);
    let mut redis = Client::connect(redis_port).await;
    let mut ours = Client::connect(port).await;
    let mut different = BTreeMap::new();
    for _ in 0..count.div_ceil(AT_ONCE) {
        let commands: Vec<String> = (0..AT_ONCE).map(|_| made_up(&mut dice)).collect();
        let mut all = Vec::new();
        for command in &commands {
            all.extend(BEFORE);
            all.extend([command.as_str(), "SELECT 0"]);
        }
        redis.send(&all).await;
        ours.send(&all).await;
        for command in commands {
            let expected = answer(&mut redis).await;
            let found = answer(&mut ours).await;
            let name = command.split(' ').next().unwrap().to_uppercase();
            let is_refused = expected.starts_with('-') || found.starts_with('-');
            let is_open = ONLY_ERRORS.split_whitespace().any(|other| other == name);
            if expected != found && (is_refused || !is_open) {
                // One example is enough for each mistake.
                different.insert((name, expected, found), command);
            }
        }
    }
    let listed: Vec<String> = different
        .iter()
        .map(|((_, expected, found), command)| {
            format!("{command}\n    Redis: {expected}\n    ours:  {found}")
        })
        .collect();
    assert!(listed.is_empty(), "seed {seed}:\n{}", listed.join("\n"));
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Command CATEGORIES for the ACL engine (#106, Redis ACL `@category` rules).
//!
//! Redis groups commands into named categories (`@read`, `@write`, `@admin`,
//! `@dangerous`, `@keyspace`, `@fast`, `@slow`, `@connection`, `@string`, ...) so an
//! operator can grant or revoke a whole class at once (`+@read`, `-@dangerous`). This
//! module is the SINGLE SOURCE OF TRUTH mapping an UPPERCASE command token to the set
//! of categories it belongs to.
//!
//! ## How the mapping is derived
//!
//! Two categories are DERIVED from the existing #89 command registry so they can never
//! drift from the command's real semantics:
//! - `@write` iff [`crate::command_spec::CommandSpec::is_write`],
//! - `@read` iff the command touches a key and is NOT a write (a keyed read).
//!
//! The remaining categories (`@admin`, `@dangerous`, `@keyspace`, `@connection`, the
//! per-type `@string`/`@list`/`@hash`/`@set`/`@sortedset`/`@bitmap`/`@hyperloglog`/
//! `@pubsub`/`@transaction`, and the `@fast`/`@slow` speed split)
//! are explicit tables here. They are those of Redis 7.4 (`COMMAND INFO`), and `tests/differential.rs`
//! compares the two: a rule must not mean something else here than there.
//!
//! A command with subcommands, like `CONFIG`, is only `@slow` by itself (and `COMMAND` `@connection`). The
//! others are those of the subcommand that is asked for ([`crate::subcommands`]).

use crate::command_spec::{self, CommandClass, KeySpecKind};
use crate::subcommands::{SubcommandSpec, everything, full_name, subcommands_of};

/// The ACL categories IronCache recognizes: all the Redis ones, so an aclfile written for Redis
/// loads here. `@geo`, `@stream` and `@scripting` hold no command, because IronCache has none. Each is
/// a bit in a [`CategorySet`] so a command's membership is a cheap bit test and a user's
/// `+@cat`/`-@cat` rule is a bit operation. The names map 1:1 to the `@<name>` spelling
/// `ACL CAT` lists and `ACL SETUSER ... +@<name>` parses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Category {
    /// Commands that READ the keyspace (keyed, non-write): GET, MGET, LRANGE, ...
    Read,
    /// Commands that WRITE the keyspace (the registry `is_write` flag): SET, DEL, LPUSH, ...
    Write,
    /// For those who run the server: CONFIG SET, CLIENT KILL, ACL SETUSER, SHUTDOWN, ...
    Admin,
    /// DANGEROUS commands an unprivileged user should not run: all those of @admin, and FLUSHALL,
    /// FLUSHDB, SWAPDB, KEYS, INFO, ...
    Dangerous,
    /// Keyspace-management commands: DEL, EXISTS, EXPIRE, TTL, RENAME, KEYS, SCAN, TYPE, ...
    Keyspace,
    /// Connection / handshake commands: PING, ECHO, HELLO, AUTH, SELECT, RESET, QUIT, CLIENT ID, ...
    Connection,
    /// Pub/Sub commands: SUBSCRIBE, UNSUBSCRIBE, PUBLISH, PSUBSCRIBE, PUNSUBSCRIBE, PUBSUB NUMSUB, ...
    Pubsub,
    /// Transaction commands: MULTI, EXEC, DISCARD, WATCH, UNWATCH.
    Transaction,
    /// String type commands.
    String,
    /// List type commands.
    List,
    /// Hash type commands.
    Hash,
    /// Set type commands.
    Set,
    /// Sorted-set type commands.
    Sortedset,
    /// Bitmap commands.
    Bitmap,
    /// HyperLogLog commands.
    Hyperloglog,
    /// O(1)/O(log N) "fast" commands (Redis ACL `@fast`).
    Fast,
    /// O(N)-or-worse "slow" commands (Redis ACL `@slow`). Every command is exactly one of
    /// `@fast`/`@slow` in Redis; we mirror that.
    Slow,
    /// Commands that may make the client wait: BLPOP, BLMOVE, BZPOPMIN, WAIT, ...
    Blocking,
    /// Geo commands. None yet.
    Geo,
    /// Stream commands. None yet.
    Stream,
    /// Scripting commands. None yet.
    Scripting,
}

impl Category {
    /// The lowercase `@<name>` spelling WITHOUT the leading `@` (e.g. `"read"`), used by
    /// `ACL CAT` output and `+@<name>` parsing.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Category::Read => "read",
            Category::Write => "write",
            Category::Admin => "admin",
            Category::Dangerous => "dangerous",
            Category::Keyspace => "keyspace",
            Category::Connection => "connection",
            Category::Pubsub => "pubsub",
            Category::Transaction => "transaction",
            Category::String => "string",
            Category::List => "list",
            Category::Hash => "hash",
            Category::Set => "set",
            Category::Sortedset => "sortedset",
            Category::Bitmap => "bitmap",
            Category::Hyperloglog => "hyperloglog",
            Category::Fast => "fast",
            Category::Slow => "slow",
            Category::Blocking => "blocking",
            Category::Geo => "geo",
            Category::Stream => "stream",
            Category::Scripting => "scripting",
        }
    }

    /// The single bit this category occupies in a [`CategorySet`].
    #[must_use]
    fn bit(self) -> u32 {
        1u32 << (self as u32)
    }

    /// The category called `name` (without the leading `@`), in upper or lower case. `None` for an
    /// unrecognized name (the parser rejects an unknown `@cat` rule).
    #[must_use]
    pub fn from_name(name: &str) -> Option<Category> {
        let mut all = Category::all().iter().copied();
        all.find(|category| category.name().eq_ignore_ascii_case(name))
    }

    /// Every category, in the order in which Redis lists them.
    #[must_use]
    pub fn all() -> &'static [Category] {
        &[
            Category::Keyspace,
            Category::Read,
            Category::Write,
            Category::Set,
            Category::Sortedset,
            Category::List,
            Category::Hash,
            Category::String,
            Category::Bitmap,
            Category::Hyperloglog,
            Category::Geo,
            Category::Stream,
            Category::Pubsub,
            Category::Admin,
            Category::Fast,
            Category::Slow,
            Category::Blocking,
            Category::Dangerous,
            Category::Connection,
            Category::Transaction,
            Category::Scripting,
        ]
    }
}

/// A set of [`Category`] flags as a packed bitset (one `u32` is ample for the v1 list).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CategorySet(u32);

impl CategorySet {
    /// The empty set.
    #[must_use]
    pub const fn empty() -> CategorySet {
        CategorySet(0)
    }

    /// Add `c` to the set.
    fn insert(&mut self, c: Category) {
        self.0 |= c.bit();
    }

    /// Whether `c` is in the set (a single bit test, the cheap query the compiled
    /// per-user category test uses).
    #[must_use]
    pub fn contains(self, c: Category) -> bool {
        self.0 & c.bit() != 0
    }
}

/// The categories the per-type membership is keyed on, by the leading byte(s) of the
/// command. Returns the type category for a known data command, or `None` for a
/// command with no data-type category (admin/connection/etc.). This is an explicit
/// transcription of Redis's per-type `acl_categories`.
// Flat, canonical Redis const tables (one per data type) plus a single match: splitting it would
// scatter the single-source-of-truth transcription with no readability gain, so the line count is
// allowed here.
#[allow(clippy::too_many_lines)]
fn type_category(cmd: &[u8]) -> Option<Category> {
    // The string / numeric family.
    const STRING: &[&[u8]] = &[
        b"GET",
        b"SET",
        b"SETNX",
        b"SETEX",
        b"PSETEX",
        b"GETSET",
        b"GETEX",
        b"GETDEL",
        b"GETRANGE",
        b"SUBSTR",
        b"SETRANGE",
        b"STRLEN",
        b"APPEND",
        b"INCR",
        b"DECR",
        b"INCRBY",
        b"DECRBY",
        b"INCRBYFLOAT",
        b"MGET",
        b"MSET",
        b"MSETNX",
        b"MSETEX",
        b"DELIFEQ",
    ];
    const LIST: &[&[u8]] = &[
        b"LPUSH",
        b"RPUSH",
        b"LPUSHX",
        b"RPUSHX",
        b"LPOP",
        b"RPOP",
        b"LLEN",
        b"LRANGE",
        b"LINDEX",
        b"LSET",
        b"LINSERT",
        b"LREM",
        b"LTRIM",
        b"LMOVE",
        b"RPOPLPUSH",
        b"LPOS",
        b"LMPOP",
        b"BLPOP",
        b"BRPOP",
        b"BLMOVE",
        b"BRPOPLPUSH",
        b"BLMPOP",
    ];
    const HASH: &[&[u8]] = &[
        b"HSET",
        b"HMSET",
        b"HSETNX",
        b"HGET",
        b"HMGET",
        b"HDEL",
        b"HGETALL",
        b"HKEYS",
        b"HVALS",
        b"HLEN",
        b"HEXISTS",
        b"HSTRLEN",
        b"HINCRBY",
        b"HINCRBYFLOAT",
        b"HRANDFIELD",
        b"HSCAN",
        b"HEXPIRE",
        b"HPEXPIRE",
        b"HEXPIREAT",
        b"HPEXPIREAT",
        b"HTTL",
        b"HPTTL",
        b"HEXPIRETIME",
        b"HPEXPIRETIME",
        b"HPERSIST",
        b"HGETDEL",
        b"HGETEX",
        b"HSETEX",
    ];
    const SET: &[&[u8]] = &[
        b"SADD",
        b"SREM",
        b"SMEMBERS",
        b"SISMEMBER",
        b"SMISMEMBER",
        b"SCARD",
        b"SPOP",
        b"SRANDMEMBER",
        b"SMOVE",
        b"SINTER",
        b"SUNION",
        b"SDIFF",
        b"SINTERCARD",
        b"SINTERSTORE",
        b"SUNIONSTORE",
        b"SDIFFSTORE",
        b"SSCAN",
    ];
    const ZSET: &[&[u8]] = &[
        b"ZADD",
        b"ZINCRBY",
        b"ZREM",
        b"ZSCORE",
        b"ZMSCORE",
        b"ZCARD",
        b"ZCOUNT",
        b"ZLEXCOUNT",
        b"ZRANK",
        b"ZREVRANK",
        b"ZRANGE",
        b"ZREVRANGE",
        b"ZRANGEBYSCORE",
        b"ZREVRANGEBYSCORE",
        b"ZRANGEBYLEX",
        b"ZREVRANGEBYLEX",
        b"ZRANGESTORE",
        b"ZPOPMIN",
        b"ZPOPMAX",
        b"ZMPOP",
        b"ZRANDMEMBER",
        b"ZREMRANGEBYRANK",
        b"ZREMRANGEBYSCORE",
        b"ZREMRANGEBYLEX",
        b"ZSCAN",
        b"ZUNION",
        b"ZINTER",
        b"ZDIFF",
        b"ZINTERCARD",
        b"ZUNIONSTORE",
        b"ZINTERSTORE",
        b"ZDIFFSTORE",
        b"BZPOPMIN",
        b"BZPOPMAX",
        b"BZMPOP",
    ];
    const BITMAP: &[&[u8]] = &[
        b"SETBIT",
        b"GETBIT",
        b"BITCOUNT",
        b"BITPOS",
        b"BITOP",
        b"BITFIELD",
        b"BITFIELD_RO",
    ];
    const HLL: &[&[u8]] = &[b"PFADD", b"PFCOUNT", b"PFMERGE", b"PFDEBUG"];

    if STRING.contains(&cmd) {
        Some(Category::String)
    } else if LIST.contains(&cmd) {
        Some(Category::List)
    } else if HASH.contains(&cmd) {
        Some(Category::Hash)
    } else if SET.contains(&cmd) {
        Some(Category::Set)
    } else if ZSET.contains(&cmd) {
        Some(Category::Sortedset)
    } else if BITMAP.contains(&cmd) {
        Some(Category::Bitmap)
    } else if HLL.contains(&cmd) {
        Some(Category::Hyperloglog)
    } else {
        None
    }
}

/// The ADMIN command set (Redis ACL `@admin`): commands that manage the server rather than the
/// keyspace. More are among the subcommands ([`crate::subcommands`]).
fn is_admin(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"SHUTDOWN" | b"SAVE" | b"BGSAVE" | b"LASTSAVE" | b"DEBUG" | b"PFDEBUG"
    )
}

/// The DANGEROUS command set (Redis ACL `@dangerous`): commands that can wipe data, leak
/// the keyspace, or reconfigure the server, which an unprivileged user typically should
/// not run. `-@dangerous` is the canonical "lock down" rule. Everything in `@admin` is in here, too.
fn is_dangerous(cmd: &[u8]) -> bool {
    is_admin(cmd)
        || matches!(
            cmd,
            b"FLUSHALL"
                | b"FLUSHDB"
                | b"INFO"
                | b"KEYS"
                | b"SWAPDB"
                | b"SORT"
                | b"SORT_RO"
                | b"RESTORE"
        )
}

/// The KEYSPACE command set (Redis ACL `@keyspace`): generic key-management commands.
fn is_keyspace(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"DEL"
            | b"UNLINK"
            | b"EXISTS"
            | b"TYPE"
            | b"DUMP"
            | b"RESTORE"
            | b"KEYS"
            | b"SCAN"
            | b"DBSIZE"
            | b"RANDOMKEY"
            | b"RENAME"
            | b"RENAMENX"
            | b"COPY"
            | b"MOVE"
            | b"TOUCH"
            | b"FLUSHDB"
            | b"FLUSHALL"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"EXPIREAT"
            | b"PEXPIREAT"
            | b"TTL"
            | b"PTTL"
            | b"EXPIRETIME"
            | b"PEXPIRETIME"
            | b"PERSIST"
            | b"SWAPDB"
    )
}

/// The CONNECTION command set (Redis ACL `@connection`): handshake / connection control.
fn is_connection(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"PING"
            | b"ECHO"
            | b"HELLO"
            | b"AUTH"
            | b"SELECT"
            | b"RESET"
            | b"QUIT"
            | b"COMMAND"
            | b"READONLY"
            | b"READWRITE"
            | b"ASKING"
            | b"WAIT"
    )
}

/// The PUBSUB command set (Redis ACL `@pubsub`), including the sharded forms (#410).
fn is_pubsub(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"SUBSCRIBE"
            | b"UNSUBSCRIBE"
            | b"PSUBSCRIBE"
            | b"PUNSUBSCRIBE"
            | b"PUBLISH"
            // Sharded Pub/Sub (#410): SSUBSCRIBE / SUNSUBSCRIBE / SPUBLISH are @pubsub like the rest.
            | b"SSUBSCRIBE"
            | b"SUNSUBSCRIBE"
            | b"SPUBLISH"
    )
}

/// The TRANSACTION command set (Redis ACL `@transaction`).
fn is_transaction(cmd: &[u8]) -> bool {
    matches!(cmd, b"MULTI" | b"EXEC" | b"DISCARD" | b"WATCH" | b"UNWATCH")
}

/// The FAST command set (Redis ACL `@fast`). Every command is exactly one of `@fast`/`@slow`;
/// this is the explicit `@fast` list, everything else is `@slow`. It is the one of Redis, also where
/// that is a surprise: `SET` is slow, `MGET` is fast.
// One flat list, like those above.
#[allow(clippy::too_many_lines)]
fn is_fast(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        // String / numeric.
        b"GET"
            | b"MGET"
            | b"SETNX"
            | b"GETSET"
            | b"GETEX"
            | b"GETDEL"
            // Only ours (#412), O(1) like GETDEL.
            | b"DELIFEQ"
            | b"STRLEN"
            | b"APPEND"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"INCRBYFLOAT"
            | b"GETBIT"
            | b"BITFIELD_RO"
            // Keyspace / ttl.
            | b"UNLINK"
            | b"SWAPDB"
            | b"EXISTS"
            | b"TYPE"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"EXPIREAT"
            | b"PEXPIREAT"
            | b"TTL"
            | b"PTTL"
            | b"EXPIRETIME"
            | b"PEXPIRETIME"
            | b"PERSIST"
            | b"MOVE"
            | b"RENAMENX"
            // List ends.
            | b"LPUSH"
            | b"RPUSH"
            | b"LPUSHX"
            | b"RPUSHX"
            | b"LPOP"
            | b"RPOP"
            | b"LLEN"
            // Hash.
            | b"HSET"
            | b"HMSET"
            | b"HSETNX"
            | b"HGET"
            | b"HMGET"
            | b"HDEL"
            | b"HLEN"
            | b"HEXISTS"
            | b"HSTRLEN"
            | b"HINCRBY"
            | b"HINCRBYFLOAT"
            // Hash field TTL (#408): O(N) over the FIELDS count, like HDEL/HMGET (Redis @fast).
            | b"HEXPIRE"
            | b"HPEXPIRE"
            | b"HEXPIREAT"
            | b"HPEXPIREAT"
            | b"HTTL"
            | b"HPTTL"
            | b"HEXPIRETIME"
            | b"HPEXPIRETIME"
            | b"HPERSIST"
            | b"HGETDEL"
            | b"HGETEX"
            | b"HSETEX"
            // Set.
            | b"SADD"
            | b"SREM"
            | b"SMOVE"
            | b"SPOP"
            | b"SISMEMBER"
            | b"SMISMEMBER"
            | b"SCARD"
            // Sortedset.
            | b"ZADD"
            | b"ZINCRBY"
            | b"ZREM"
            | b"ZSCORE"
            | b"ZMSCORE"
            | b"ZCARD"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZCOUNT"
            | b"ZLEXCOUNT"
            | b"ZPOPMIN"
            | b"ZPOPMAX"
            | b"BZPOPMIN"
            | b"BZPOPMAX"
            // Hll.
            | b"PFADD"
            // Connection / control.
            | b"PING"
            | b"ECHO"
            | b"LOLWUT"
            | b"HELLO"
            | b"AUTH"
            | b"SELECT"
            | b"RESET"
            | b"QUIT"
            | b"MULTI"
            | b"DISCARD"
            | b"WATCH"
            | b"UNWATCH"
            | b"READONLY"
            | b"READWRITE"
            | b"ASKING"
            | b"PUBLISH"
            | b"SPUBLISH"
            | b"DBSIZE"
            | b"TOUCH"
            | b"LASTSAVE"
    )
}

/// The categories of `cmd_upper` as a whole. None for a command that does not exist.
#[must_use]
pub fn category_bits(cmd_upper: &[u8]) -> CategorySet {
    let mut set = CategorySet::empty();
    let Some(spec) = command_spec::client_spec(cmd_upper) else {
        return set;
    };
    // @read / @write are DERIVED from the #89 registry so they never drift from the
    // command's real semantics. Only some forms of MEMORY, OBJECT and DEBUG read a key. That is no reason
    // to allow the others to everybody who may read.
    let has_forms =
        !subcommands_of(cmd_upper).is_empty() || matches!(spec.key_spec, KeySpecKind::Arg2After(_));
    if spec.is_write {
        set.insert(Category::Write);
    } else if (spec.class != CommandClass::AlwaysHome && !has_forms) || cmd_upper == b"LOLWUT" {
        set.insert(Category::Read);
    }

    if let Some(tc) = type_category(cmd_upper) {
        set.insert(tc);
    }
    if is_admin(cmd_upper) {
        set.insert(Category::Admin);
    }
    if is_dangerous(cmd_upper) {
        set.insert(Category::Dangerous);
    }
    if is_keyspace(cmd_upper) {
        set.insert(Category::Keyspace);
    }
    if is_connection(cmd_upper) {
        set.insert(Category::Connection);
    }
    if is_pubsub(cmd_upper) {
        set.insert(Category::Pubsub);
    }
    if is_transaction(cmd_upper) {
        set.insert(Category::Transaction);
    }
    if crate::cmd_block::is_blocking_command(cmd_upper) {
        set.insert(Category::Blocking);
    }
    // SORT works on three types at once.
    if matches!(cmd_upper, b"SORT" | b"SORT_RO") {
        set.insert(Category::List);
        set.insert(Category::Set);
        set.insert(Category::Sortedset);
    }
    // Every command is exactly one of @fast / @slow.
    set.insert(if is_fast(cmd_upper) {
        Category::Fast
    } else {
        Category::Slow
    });
    set
}

/// The categories of a subcommand. All subcommands are `@slow`.
#[must_use]
pub fn subcommand_category_bits(sub: &SubcommandSpec) -> CategorySet {
    let mut set = CategorySet::empty();
    for &category in sub.categories {
        set.insert(category);
    }
    set.insert(Category::Slow);
    set
}

/// The categories of a command, or of one of its subcommands.
#[must_use]
pub fn categories_of(cmd_upper: &[u8], sub: Option<&SubcommandSpec>) -> CategorySet {
    sub.map_or_else(|| category_bits(cmd_upper), subcommand_category_bits)
}

/// The names of all commands and subcommands in `category`, as `ACL CAT` lists them.
#[must_use]
pub fn names_in(category: Category) -> Vec<String> {
    everything()
        .filter(|&(command, sub)| categories_of(command, sub).contains(category))
        .map(|(command, sub)| full_name(command, sub))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subcommands::subcommand_spec;

    #[test]
    fn read_and_write_are_derived_from_registry() {
        let g = category_bits(b"GET");
        assert!(g.contains(Category::Read));
        assert!(!g.contains(Category::Write));
        let s = category_bits(b"SET");
        assert!(s.contains(Category::Write));
        assert!(!s.contains(Category::Read));
    }

    /// All categories of a command or of a subcommand (`config|get`), written as in `COMMAND INFO`.
    fn of(name: &str) -> String {
        let upper = name.to_ascii_uppercase();
        let (command, sub) = upper.split_once('|').unwrap_or((&upper, ""));
        let (command, sub) = (command.as_bytes(), sub.as_bytes());
        let bits = categories_of(command, subcommand_spec(command, sub));
        let names = Category::all()
            .iter()
            .filter(|category| bits.contains(**category))
            .map(|category| format!("@{}", category.name()));
        names.collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn commands_are_in_the_categories_of_redis() {
        // As `COMMAND INFO` of Redis 7.4.9 shows them. `tests/differential.rs` compares them all, but needs
        // a Redis.
        for (name, categories) in [
            ("get", "@read @string @fast"),
            ("set", "@write @string @slow"),
            ("mget", "@read @string @fast"),
            ("pfcount", "@read @hyperloglog @slow"),
            ("publish", "@pubsub @fast"),
            ("bzpopmin", "@write @sortedset @fast @blocking"),
            ("wait", "@slow @blocking @connection"),
            ("sort_ro", "@read @set @sortedset @list @slow @dangerous"),
            ("keys", "@keyspace @read @slow @dangerous"),
            ("move", "@keyspace @write @fast"),
            ("swapdb", "@keyspace @write @fast @dangerous"),
            ("info", "@slow @dangerous"),
            ("lastsave", "@admin @fast @dangerous"),
            ("shutdown", "@admin @slow @dangerous"),
            ("debug", "@admin @slow @dangerous"),
            ("exec", "@slow @transaction"),
            ("lolwut", "@read @fast"),
            // The ones with subcommands.
            ("config", "@slow"),
            ("config|get", "@admin @slow @dangerous"),
            ("config|help", "@slow"),
            ("client", "@slow"),
            ("client|id", "@slow @connection"),
            ("client|no-touch", "@slow @connection"),
            ("client|no-evict", "@admin @slow @dangerous @connection"),
            ("command", "@slow @connection"),
            ("command|count", "@slow @connection"),
            ("memory", "@slow"),
            ("memory|usage", "@read @slow"),
            ("memory|doctor", "@slow"),
            ("object", "@slow"),
            ("object|freq", "@keyspace @read @slow"),
            ("object|help", "@keyspace @slow"),
            ("pubsub", "@slow"),
            ("pubsub|channels", "@pubsub @slow"),
            ("latency|reset", "@admin @slow @dangerous"),
            ("cluster|slots", "@slow"),
            ("cluster|forget", "@admin @slow @dangerous"),
            ("acl|whoami", "@slow"),
            ("acl|setuser", "@admin @slow @dangerous"),
        ] {
            assert_eq!(of(name), categories, "{name}");
        }
        // There is no such command, and no client may use this one.
        assert_eq!(of("nosuch"), "");
        assert_eq!(category_bits(command_spec::ICPUBLISH), CategorySet::empty());
    }

    #[test]
    fn a_whole_command_is_in_no_category_that_a_part_of_it_is_not_in() {
        // Rules like `-@dangerous` look at the subcommand. One that only the whole command is in would be
        // shown by `COMMAND INFO`, but would do nothing.
        for (command, sub) in everything() {
            let whole = category_bits(command);
            let part = categories_of(command, sub);
            let name = full_name(command, sub);
            assert_eq!(whole.0 & !part.0, 0, "{name}");
        }
    }

    #[test]
    fn everything_in_admin_is_dangerous() {
        let dangerous = names_in(Category::Dangerous);
        for name in names_in(Category::Admin) {
            assert!(dangerous.contains(&name), "{name}");
        }
    }

    #[test]
    fn type_categories() {
        assert!(category_bits(b"LPUSH").contains(Category::List));
        assert!(category_bits(b"HSET").contains(Category::Hash));
        assert!(category_bits(b"SADD").contains(Category::Set));
        assert!(category_bits(b"ZADD").contains(Category::Sortedset));
        assert!(category_bits(b"SETBIT").contains(Category::Bitmap));
        assert!(category_bits(b"PFADD").contains(Category::Hyperloglog));
        assert!(category_bits(b"GET").contains(Category::String));
    }

    #[test]
    fn blocking_commands_are_in_the_categories_of_their_twins() {
        // `-@list` has to stop BLPOP as well as LPOP.
        for (blocking, twin) in [
            (&b"BLPOP"[..], &b"LPOP"[..]),
            (b"BRPOP", b"RPOP"),
            (b"BLMOVE", b"LMOVE"),
            (b"BRPOPLPUSH", b"RPOPLPUSH"),
            (b"BLMPOP", b"LMPOP"),
            (b"BZPOPMIN", b"ZPOPMIN"),
            (b"BZPOPMAX", b"ZPOPMAX"),
            (b"BZMPOP", b"ZMPOP"),
        ] {
            let name = String::from_utf8_lossy(blocking);
            assert!(crate::cmd_block::is_blocking_command(blocking), "{name}");
            let (blocking, twin) = (category_bits(blocking), category_bits(twin));
            assert!(blocking.contains(Category::Blocking), "{name}");
            assert!(!twin.contains(Category::Blocking), "{name}");
            for category in [Category::List, Category::Sortedset, Category::Write] {
                assert_eq!(
                    blocking.contains(category),
                    twin.contains(category),
                    "{name} and @{}",
                    category.name()
                );
            }
        }
        assert!(category_bits(b"WAIT").contains(Category::Blocking));
    }

    #[test]
    fn fast_slow_partition_is_total_for_known_commands() {
        for &name in crate::command_spec::CLIENT_COMMAND_NAMES {
            let bits = category_bits(name);
            let fast = bits.contains(Category::Fast);
            let slow = bits.contains(Category::Slow);
            assert!(
                fast ^ slow,
                "command {} must be exactly one of @fast/@slow (fast={fast}, slow={slow})",
                String::from_utf8_lossy(name)
            );
        }
    }

    #[test]
    fn names_round_trip() {
        for &c in Category::all() {
            assert_eq!(Category::from_name(c.name()), Some(c));
        }
        assert_eq!(Category::from_name("nope"), None);
    }
}

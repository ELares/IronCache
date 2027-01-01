<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# Command coverage

IronCache implements the Redis command set broadly, with Redis-identical observable semantics
for the commands it supports. A command is either supported (and behaves like Redis) or is
documented as unsupported; the wire protocol and a command's observable behavior are never bent.

**Source of truth.** This page is a scannable, by-category summary. The authoritative,
always-current list is the command registry in the code,
[`crates/ironcache-server/src/command_spec.rs`](../crates/ironcache-server/src/command_spec.rs)
(the `spec_of` match; the client-facing name list is `CLIENT_COMMAND_NAMES` in the same
file), which is also what a live server projects through introspection:

```sh
redis-cli -p 6379 COMMAND COUNT   # the number of client-facing commands (207)
redis-cli -p 6379 COMMAND LIST    # the full name list, with all subcommands
redis-cli -p 6379 COMMAND INFO GET
```

If this table and the code ever disagree, the code and the live `COMMAND` output win.

**RESP2 / RESP3.** Every command works over both RESP2 and RESP3; a connection starts in RESP2
and switches to RESP3 on `HELLO 3`. The command set and the returned values are identical across
the two; only the types of the replies differ (RESP3 adds maps, sets, doubles, booleans, texts and push
messages). They are those of Redis 7.4, which a test compares in both protocols. See
[docs/CLIENT_LIBRARIES.md](CLIENT_LIBRARIES.md).

## By category

| Category | Commands |
| --- | --- |
| Connection / protocol | `PING` `ECHO` `HELLO` `AUTH` `SELECT` `RESET` `QUIT` `LOLWUT` |
| Server / introspection | `INFO` `CONFIG` `CLIENT` `COMMAND` `DBSIZE` `MEMORY` `OBJECT` `SLOWLOG` `LATENCY` `DEBUG` `HOTKEYS`* `FLUSHDB` `FLUSHALL` `SWAPDB` `SHUTDOWN` `ACL` |
| Persistence | `SAVE` `BGSAVE` `LASTSAVE` |
| Strings / numerics | `GET` `SET` `GETSET` `GETDEL` `GETEX` `SETEX` `PSETEX` `SETNX` `APPEND` `STRLEN` `SUBSTR` `GETRANGE` `SETRANGE` `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` `MGET` `MSET` `MSETNX` `MSETEX`* `DELIFEQ`* |
| Generic keyspace | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `SCAN` `RANDOMKEY` `RENAME` `RENAMENX` `COPY` `MOVE` `TOUCH` `SORT` `SORT_RO` `DUMP` `RESTORE` `OBJECT` |
| Expiry / TTL | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `EXPIRETIME` `PEXPIRETIME` `TTL` `PTTL` `PERSIST` |
| Hashes | `HSET` `HSETNX` `HMSET` `HGET` `HMGET` `HGETALL` `HKEYS` `HVALS` `HDEL` `HLEN` `HEXISTS` `HSTRLEN` `HINCRBY` `HINCRBYFLOAT` `HRANDFIELD` `HSCAN` `HGETEX` `HGETDEL` `HSETEX` |
| Hash-field TTL | `HEXPIRE` `HPEXPIRE` `HEXPIREAT` `HPEXPIREAT` `HEXPIRETIME` `HPEXPIRETIME` `HTTL` `HPTTL` `HPERSIST` |
| Lists | `LPUSH` `LPUSHX` `RPUSH` `RPUSHX` `LPOP` `RPOP` `LRANGE` `LINDEX` `LSET` `LINSERT` `LREM` `LTRIM` `LLEN` `LPOS` `LMOVE` `RPOPLPUSH` `LMPOP` |
| Sets | `SADD` `SREM` `SMEMBERS` `SISMEMBER` `SMISMEMBER` `SCARD` `SPOP` `SRANDMEMBER` `SMOVE` `SINTER` `SUNION` `SDIFF` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` `SINTERCARD` `SSCAN` |
| Sorted sets | `ZADD` `ZREM` `ZSCORE` `ZMSCORE` `ZRANK` `ZREVRANK` `ZINCRBY` `ZCARD` `ZCOUNT` `ZLEXCOUNT` `ZRANGE` `ZRANGEBYSCORE` `ZRANGEBYLEX` `ZREVRANGE` `ZREVRANGEBYSCORE` `ZREVRANGEBYLEX` `ZRANGESTORE` `ZPOPMIN` `ZPOPMAX` `ZMPOP` `ZRANDMEMBER` `ZUNION` `ZINTER` `ZDIFF` `ZUNIONSTORE` `ZINTERSTORE` `ZDIFFSTORE` `ZINTERCARD` `ZREMRANGEBYRANK` `ZREMRANGEBYSCORE` `ZREMRANGEBYLEX` `ZSCAN` |
| Bitmaps | `SETBIT` `GETBIT` `BITCOUNT` `BITPOS` `BITOP` `BITFIELD` `BITFIELD_RO` |
| HyperLogLog | `PFADD` `PFCOUNT` `PFMERGE` |
| Transactions | `MULTI` `EXEC` `DISCARD` `WATCH` `UNWATCH` |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` `PUBLISH` `PUBSUB` `SSUBSCRIBE` `SUNSUBSCRIBE` `SPUBLISH` |
| Blocking | `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `BLMPOP` `BZPOPMIN` `BZPOPMAX` `BZMPOP` `WAIT` |
| Cluster | `CLUSTER` `ASKING` `READONLY` `READWRITE` |

`*` = an IronCache operational extension beyond the Redis command set (`HOTKEYS` reports the
hottest keys; `MSETEX` is a multi-set with a shared expiry; `DELIFEQ` is a compare-and-delete).
The hash-field TTL family (`HEXPIRE` and friends) are the standard Redis 7.4 commands, and `HGETEX` /
`HGETDEL` / `HSETEX` those of Redis 8.

## What is missing

- **Lua scripts and functions**: `EVAL`, `EVALSHA`, `SCRIPT`, `FCALL`, `FUNCTION`.
- **Streams**: `XADD`, `XREAD` and all others that begin with `X`.
- **Geo commands**: `GEOADD`, `GEOSEARCH` and the others.
- **Modules**, and `LCS`, `MONITOR`, `ROLE` and `TIME`.
- **What belongs to the replication of Redis**: `REPLICAOF`, `SLAVEOF`, `FAILOVER`, `PSYNC`, `REPLCONF`.
  Here `CLUSTER REPLICATE` and `CLUSTER FAILOVER` do that ([REPLICATION.md](design/REPLICATION.md)). A
  Redis server cannot be a replica of an IronCache node, nor the other way round. `MIGRATE` is missing,
  too; `CLUSTER SETSLOT` moves a slot with its keys.
- **The append-only file**: `BGREWRITEAOF`, `WAITAOF`. There are only snapshots.
- **Some subcommands** of Redis 7.4: `ACL DRYRUN` and `LOG`, `CLUSTER COUNT-FAILURE-REPORTS`, `LINKS`,
  `MYSHARDID`, `REPLICAS`, `SAVECONFIG` and `SLAVES`, `COMMAND GETKEYSANDFLAGS`, `LATENCY HISTOGRAM`,
  `MEMORY MALLOC-STATS` and `PURGE`. `COMMAND DOCS` answers with an empty map.
- **ACL selectors**, and key patterns for reading or writing only (`%R~`, `%W~`).

## Notable behavior notes

- **What cannot run is refused in the words of Redis**, before it has done anything, and dooms the
  transaction it is in. If there are two reasons, the other one may be named: a client that has to log in
  hears of nothing else ([PROTOCOL.md](design/PROTOCOL.md)).
- **`COMMAND` and the ACL categories** describe each command and subcommand as Redis 7.4 does: words,
  flags, places of the keys, categories. A `CLUSTER REPLICATE` can also have slots after the node, and
  a client may start a subscription when the memory is full.
- **A client may send any number of commands before it reads the first reply.** But if it gets more
  than `query-buffer-limit` (1 GiB) ahead of its replies, its connection is closed. Redis goes on, and
  keeps all the replies in memory. A single command may have 1,048,576 words, and in Redis 7.4 any
  number ([PROTOCOL.md](design/PROTOCOL.md), [HARDENING.md](design/HARDENING.md)).
- **The commands of a pipeline about keys on different shards can run side by side.** The replies come in
  the right order, but another client may see the second change before the first one. If that matters, wait for
  the first reply, or send both in a `MULTI` ([PROTOCOL.md](design/PROTOCOL.md)).
- **A step of `SCAN`, `HSCAN`, `SSCAN` or `ZSCAN` may return up to 63 elements more than `COUNT`.** A `SCAN` can
  go on after a restart of the server, and at a replica with as many shards. Then one reply can have a 256th
  of all keys of a shard. The scan of a collection begins once more then, so elements come twice. In Redis they
  can be missed ([KEYSPACE.md](design/KEYSPACE.md)).
- **`SHUTDOWN` knows `SAVE`, `NOSAVE` and `NOW`**, but not `FORCE` and `ABORT`. If the node is a primary with
  replicas, it gives its place to one of them first, unless it is told to stop `NOW`. Redis only waits until they
  have everything ([SHUTDOWN.md](design/SHUTDOWN.md)).
- **Transactions take any keys of a node.** The keys of a `MULTI`/`EXEC` block and of its `WATCH` may
  be on any shard, and neither another transaction nor a command about a single key sees only some
  of its changes ([TRANSACTIONS.md](design/TRANSACTIONS.md)). In cluster mode the node has to own all
  their slots, otherwise the reply is `-MOVED`. `SUBSCRIBE` and its relatives are refused in a
  transaction.
- **Commands take any keys of a node.** The keys of one command may be on any shard, and those that a
  `SORT` finds with its `BY` and `GET` patterns too. Commands that write somewhere what they have read
  elsewhere (`RENAME`, `SMOVE`, `LMOVE`, `SINTERSTORE`, `MSETNX`, `LMPOP`, ...) are atomic.
- **What a short command may take has a limit.** `SRANDMEMBER`, `HRANDFIELD` and `ZRANDMEMBER` with a
  negative count refuse replies over 512 MB, and `SORT` does the same with what its `BY` or its `GET`s
  find. (Each result counts as 128 bytes and its own length: that is about four million short ones.)
  No reply to one of these three, to `MGET`, `HMGET`, `HGETEX`, `COMMAND INFO` or `CLIENT LIST` is
  longer than `output-buffer-limit` (1 GiB): it is an error then. Redis goes on until the memory is
  used up.
- **`MGET`, `MSET`, `DEL` and commands that only read are atomic per shard.** Another client may see
  some keys of an `MSET` before the others, and `SINTER` may see one set before a change or a
  transaction and another one after it. Send them in a `MULTI` where that matters
  ([COORDINATOR.md](design/COORDINATOR.md)).
- **Blocking commands take any keys of a node.** Whoever waits longest is served first, whichever
  command brings the element, and before any command that comes later. If the keys of one client are on
  several shards, two things can differ from Redis: when one transaction fills two of its keys, it may be
  served from either, and a key that has become something else in the meantime is passed over
  instead of ending the wait with `-WRONGTYPE` ([BLOCKING_COMMANDS.md](design/BLOCKING_COMMANDS.md)).
- **`CLIENT` has all subcommands of Redis 7.4, and is about all clients of the node**, whichever shard
  they are on. `CLIENT LIST` has the same fields in the same order. The sizes of buffers are those of our
  own ([ADMIN_COMMANDS.md](design/ADMIN_COMMANDS.md)). `CLIENT NO-EVICT` and `CLIENT NO-TOUCH` are
  accepted and shown, but have no effect.
- **Client-side caching** (`CLIENT TRACKING`) has all modes and options of Redis 7.4, wherever the
  client and the keys are. Clients also hear of `SWAPDB`, and those with `NOLOOP` of keys that have
  expired, which Redis does not tell. A `FLUSHALL` can be told more than once
  ([CLIENT_TRACKING.md](design/CLIENT_TRACKING.md)).
- **Cluster routing.** In cluster mode, keyed commands hash to one of 16384 CRC16 slots and route
  with `-MOVED` like Redis Cluster; a multi-key command that spans slots is
  rejected with `CROSSSLOT`. With Raft there is no `-ASK` and no `-TRYAGAIN`: while a slot moves to
  another node, its owner has all its keys, and that node copies them. So `ASKING` has no effect, and one
  command is enough to move a slot with its keys: `CLUSTER SETSLOT <slot> MIGRATING <id>` sent to any node, or
  `IMPORTING <id>` sent to the destination. When that one has everything, the owner gives the slot away by
  itself. `CLUSTER SETSLOT <slot> NODE <id>` does the same, and answers when the slot is there, or with an error
  after 10 seconds, while the slot is still on its way. `CLUSTER MIGRATESLOTS` moves many slots at once, also to
  several nodes, and `CLUSTER CANCELSLOTMIGRATIONS` calls that off. They are commands of Valkey 9, but here any node
  can get the first one, and it has no `AUTH`. `CLUSTER REBALANCE APPLY`, which is our own, divides all slots
  evenly ([REBALANCE_APPLY.md](design/REBALANCE_APPLY.md)). When a slot has moved, a client that waits for one of its
  keys (`BLPOP`) gets `-MOVED`, and a transaction with a watched key in it is not executed. The old node removes
  the keys of the slot. As long as a slot is on its way, `FLUSHALL` and `FLUSHDB` at the destination leave its
  keys alone, because they are still those of the owner. So whoever wants to empty a whole cluster does that when no
  slot is on its way.
- **Pub/Sub in a cluster.** A sharded channel (`SSUBSCRIBE`, `SPUBLISH`) is at the primary that has its slot, and
  the other nodes answer with `-MOVED`, also the replicas, unlike in Redis. Whoever listens gets a `sunsubscribe` when
  the slot goes to another node. An ordinary channel is at every node, and a `PUBLISH` reaches the clients of all
  nodes, as in Redis. Its reply only counts those of the node that it was sent to. (Without Raft, with
  `cluster_mode = "static"`, it reaches only these.)
- **Commands that change a cluster with Raft** are sent to one node, and all nodes hear of it. If the reply is
  `-CLUSTERDOWN`, it is not certain whether it has happened. Then the same command can be sent again: a
  `CLUSTER ADDSLOTS`, for example, may name slots that the node has already, unlike in Redis.
- **Nodes that are down.** With Raft, a node that has not answered the leader for three seconds has the flag `fail`
  and is `disconnected` in `CLUSTER NODES`, as in Redis, whichever node is asked. Its `health` in `CLUSTER SHARDS` is
  `fail`, `CLUSTER INFO` counts its slots in `cluster_slots_fail`, and `CLUSTER SLOTS` leaves it out if it is a
  replica, so that no client reads there. A node that has not heard the leader for so long itself can't tell. It says
  `fail?` of all others, and counts their slots in `cluster_slots_pfail`. Without Raft the nodes do not hear of each
  other, so each one always calls all of them `connected`.
- **Keyspace notifications.** `notify-keyspace-events` drives keyspace / keyevent Pub/Sub messages
  (including `expired` / `evicted`); disabled by default so the write hot path pays nothing. Every
  command makes the events that it makes in Redis 7.4, also the `del` of a key whose last element is
  taken. `keymiss` (`m`) and `new` (`n`) can be set, but are never sent.
- **What counts as a change for `WATCH`** is what Redis counts: `HSET` of the value that a field has
  already is a change, `SADD` of a member that is there already is none. The one difference is `PFCOUNT`.
  In Redis it can be a change, because it stores the count it has worked out with the value. Here it
  never writes.
- **Keyspace hits and misses** (in `INFO stats` and the metrics) are those of Redis: every look of a command
  for a key in order to read it is one or the other. So an `MGET` of ten keys counts ten times, and `TTL`,
  `TYPE` and `EXISTS` count like a `GET`. A key of the wrong type is a hit. Commands that write only count
  if the client also gets to know what was there (`GETDEL`, `SET` with `GET`), and for the keys that they take
  their data from (`COPY`, `SUNIONSTORE`). The one difference is `SCAN` with `TYPE`: in Redis, each key whose
  type it looks at is a hit. Here it does not count, because nobody has asked for these keys.
- **Hash fields with a TTL.** A field whose time is up is gone for every command from that moment on.
  (Redis 7.4 still counts it in `HLEN`, `HDEL` and `HSET` until its background task has removed it.) A
  replica hides it until the primary has removed it. As with keys, that is about a tenth of a second later,
  also if nobody uses the hash. The hash goes with its last field. Until then it still shows up in `EXISTS`,
  `DBSIZE` and `SCAN`, as in Redis.
- **DUMP emits STRING + SET + HASH + ZSET + LIST; RESTORE accepts all of them.** `DUMP` (encode) emits
  the **STRING type** (a HyperLogLog counts, since an HLL is stored as a string) and the **SET, HASH,
  ZSET, and LIST types in their plain RDB forms** (`RDB_TYPE_SET`, `RDB_TYPE_HASH`, `RDB_TYPE_ZSET_2`
  8-byte binary-double scores, and `RDB_TYPE_LIST` the element count then each element as a raw RDB
  string in head-to-tail order). The plain forms are always valid and always Redis-loadable at any
  cardinality (the compact `intset` / `listpack` / `skiplist` / `quicklist` encodings are a size
  optimization, not a correctness requirement), so a set, hash, zset, or list `DUMP`ed here `RESTORE`s
  on a real Redis with identical members/fields/scores/order (+inf/-inf preserved). A hash with field
  TTLs is emitted as `RDB_TYPE_HASH_METADATA`, so it keeps them; Redis can read that from 7.4 on.
  `RESTORE` (decode)
  accepts the **STRING type, the SET type in all three RDB encodings** (`intset`, `listpack`, and the
  plain length-prefixed set), **the HASH type in ALL of its encodings** (the non-field-TTL `listpack`
  and plain length-prefixed hash, AND the four Redis 7.4+ field-TTL forms `RDB_TYPE_HASH_METADATA` /
  `RDB_TYPE_HASH_LISTPACK_EX` plus their pre-GA variants, decoded WITH each field's per-field expiry),
  **the ZSET type in all these encodings** (`RDB_TYPE_ZSET_2` binary-double scores, the legacy
  `RDB_TYPE_ZSET` ASCII scores, and `listpack`), **and the LIST type in the modern
  `RDB_TYPE_LIST_QUICKLIST_2` encoding** (the quicklist of listpack plus plain nodes that Redis 7.x
  DUMPs, insertion order preserved across nodes) **plus the trivial legacy `RDB_TYPE_LIST`**, so a set,
  a hash (with OR without field TTLs, per-field deadlines preserved), a sorted set, OR a list `DUMP`ed
  by a real Redis `RESTORE`s here with identical members/fields/scores/order (a NaN score is refused,
  matching `ZADD`; +inf/-inf are preserved). All four aggregate types therefore round-trip
  BIDIRECTIONALLY with real Redis, and `RESTORE` now accepts EVERY hash form a Redis 7.4+ can `DUMP`
  (#612 hash decode complete). It also accepts what Redis before 7.0 `DUMP`s: there, lists, small hashes
  and small sorted sets are ziplists (types 10, 12, 13 and 14). Only a zipmap (9) is refused as bad data.
  Redis 2.4 and older versions had these, and `DUMP` came after them.

For the full type-by-type feature list see the [README](../README.md); for the byte-for-byte
parity story see [docs/design/DIFFERENTIAL_TESTING.md](design/DIFFERENTIAL_TESTING.md).

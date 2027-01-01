# Design: Generic keyspace commands and the SCAN cursor-stability contract

Issue: #129. Decisions: ADR-0005 (per-shard map), ADR-0009 (behavioral
equivalence), ADR-0011 (slot-ready), ADR-0047 (the order of a scan). Related: #35
(per-slot hash table), #75 (slot migration), #40 (DUMP/RESTORE consumers), #128
(per-type commands).

## Goal and scope

The generic keyspace commands (`DEL`, `UNLINK`, `EXISTS`, `TYPE`, `KEYS`,
`RANDOMKEY`, `RENAME`, `COPY`, `TOUCH`, `DUMP`/`RESTORE`) and, the load-bearing
part, the `SCAN`/`HSCAN`/`SSCAN`/`ZSCAN` cursor-stability contract. The cursor
guarantee is a cross-cutting concurrency/migration invariant, not a per-collection
behavior, which is why it is owned here separately from #128.

## Design

### Generic commands

`DEL`/`UNLINK` (multi-key delete; the two do the same, see "What is removed is
freed in turns"), `EXISTS` (counts), `TYPE`, `TOUCH`, `RANDOMKEY`,
`RENAME`/`RENAMENX`, and `COPY` are compositions of the storage primitives (#34);
cross-shard forms (a `RENAME`/`COPY` whose two keys differ in shard) go through the
coordinator (#29). `KEYS` is supported but documented as O(N) and discouraged,
exactly as in Redis: every shard goes through all of its keys once, and does nothing
else meanwhile.

### What is removed is freed in turns

To free a list with a million elements, or all keys of a shard, takes many
milliseconds, because each of them has an allocation of its own. Nobody else would
have a turn meanwhile. So no command does that, whatever it is that removes the
data: `DEL` and `UNLINK`, `FLUSHALL` and `FLUSHDB` with and without `ASYNC`, a new
value for the key, `RENAME`, a deadline, an eviction, or a replica that begins from
scratch.

- **The key is gone at once.** If its value has more than 1,000 elements, they go
  into a queue of the shard, and so do the tables of a database with more than 1,000
  keys. Less than that is freed on the spot, which takes 10 to 100 microseconds.
- **The shard frees what is in the queue between its commands**, like the keys whose
  time is up (EXPIRATION.md): a quarter of a millisecond at a time, and then it makes
  a pause of a millisecond. So that takes a fifth of its time at most.
- **It does not need more memory because of this.** New data could come quicker than
  the old data goes, for example when a cache is filled again after a `FLUSHALL`. So
  while something is in the queue, the old and the new data of a shard together may
  take only an eighth more than it had before, and 4 MB more at most. Whoever wants to
  add something beyond that has to free as much first.
- **What is in the queue counts for nobody** (ADR-0034): no key is evicted to make room
  for something that is about to go. But it is still there, so `used_memory` in `INFO`
  falls only as the shard goes on.
- **This is about whole values.** What a command takes out of a collection that stays, it
  frees itself: an `LTRIM` that removes 200,000 elements takes about 3 milliseconds.

The allocator has to do something with all of that as well. It joins the free blocks and
gives them back to the system, partly in the shard's own thread, and partly in a thread
of its own that holds a lock which the shard needs. If that is very much at once, the
shard waits for it. So a shard that has come down by 32 MB within a short time asks for
it after each further 4 MB, and another thread does it (ADR-0006). With 500 MB in one
shard (Linux), other clients now wait 3 ms at most, while it is freed and afterwards, as
long as the machine has a core to spare. They waited up to 58 ms when each command freed
everything itself, and 190 for five million keys.

Redis has a thread of its own for this. It uses it for `UNLINK`, `FLUSHALL` and
`FLUSHDB`, and for everything else only with the `lazyfree-lazy-*` settings. Here each
shard does it itself: there may be no core to spare for such a thread, and it would
have to share the locks of the allocator with the shards.

### SCAN cursor-stability contract

The contract IronCache must keep: every key present for the entire scan is
returned at least once; keys may be returned more than once; keys added or
removed during the scan may or may not appear. The challenge is keeping this
across a table resize.

The server remembers nothing of a scan between two calls. So the cursor alone has
to say where it goes on, and that place must still be the right one when tables
have grown and shrunk in the meantime.

A replica that is copying its primary has only a part of the keys until the copy is
complete (REPLICATION.md). Until then `SCAN` answers `-LOADING`, as from a Redis
replica. After that, the client can go on with the same cursor.

Redis achieves it with reverse-binary-iteration over its dict bucket index, a
trick tied to its bucket layout and its incremental two-table rehash
[redis-dict-two-table-rehash]. Here a scan goes through the keys in an order that
no change of a table has any influence on (ADR-0047):

1. one shard after the other,
2. on each shard one table of the database after the other (there are 256 of them
   by default, #570),
3. in each table by what the hashes of the keys begin with.

A segment of a table (DASHTABLE.md) holds all of its keys whose hashes begin with
the same bits. So a call takes whole segments, at most 64 keys each, until it has
looked at `COUNT` keys or more. It finds the next one without looking at any other
key: a call costs the same with a thousand keys as with a hundred million. When a
segment is split or two of them are merged between two calls, the order stays the
same. If a segment begins before the place in the cursor after a merge, the call
leaves out what comes before it. So no key comes twice, unless the scan goes on after
a restart or at another replica.

If a shard has no more keys, the call goes on with the next one as long as it has
looked at fewer than `COUNT` keys. So a client gets a small database with a single
call, as from Redis, however many shards there are.

The cursor is a number with these parts:

| Bits | |
|---|---|
| 0 to 11 | a mark of the hash function |
| 12 to 31 | the place in the table: what the hashes there begin with |
| 32 to 39 | the shard |
| 40 to 63 | the table |

With 256 tables it is less than 2^48, because some clients read it as a
floating-point number, which has 53 bits for this.

**After a restart, or at another replica.** The hash function of the tables has a
secret seed, so that nobody can choose keys that all end up in the same place, and
every process has another one. So a place in a table only means something to the
process that has made the cursor. The mark shows whether this is the one. If it is
not, the call returns all keys of that table, whatever `COUNT` says, and the scan
goes on with the next table. Which table a key is in is the same everywhere, so
nothing is missed. For this there have to be as many shards and tables there as
here. With fewer shards the answer is `-ERR invalid cursor`, or keys come again or
are missed, and the client has to begin again.

**What the order shows.** Whoever may run `SCAN` or `KEYS` sees which keys come
together, and so a little of what the secret hash function does with them. The
order in which `HSCAN`, `SSCAN` and `ZSCAN` return members shows the same.

### HSCAN, SSCAN and ZSCAN

They go through the members of a large collection in the same way, in the order of
its own table (COLLECTIONS.md). The same is true for their steps. A small collection
is returned as a whole, whatever `COUNT` and the cursor say, as in Redis.

All large collections of a shard have the same hash function. So the cursor stays the
right one if another collection takes the place of the first one, as in
`SUNIONSTORE s s t`. A replica does that whenever it gets a large collection as a whole
(REPLICATION.md).

| Bits | |
|---|---|
| 0 to 31 | a mark of the hash function |
| 32 | whether the scan has begun once more |
| 33 to 52 | the place in the table: what the hashes there begin with |

**After a restart, or at another replica,** the scan of a collection begins once more,
still in small steps, because no part of a collection is the same everywhere. So
members come twice, but none is missed. If it happens to the same scan again, the call
returns all members at once. A client whose calls go to two replicas in turn comes to
an end that way.

The options are read as in Redis: first the cursor, then the key, and the rest only if
there is something to scan. So a wrong `COUNT` is no error if the key does not exist.

### SCAN in a cluster

As with Redis Cluster, a node only knows its own keys, and a client that wants all
of them scans every primary. If a slot moves from a node that the client has not
scanned yet to one that it has, the keys of that slot are missed. So whoever needs
every key has to wait until no slots are about to move (`CLUSTER NODES` shows
them). While a slot is on its way, the keys that the new node has already come
from both nodes (REPLICATION.md, "Slots that move").

### DUMP / RESTORE

`DUMP` emits, and `RESTORE` accepts, a byte-identical serialization blob
compatible with the Valkey/Redis format (the requirement #39/#40 lean on): the
value type, its version, and the payload, with the trailing version + CRC. This
is specified here as the canonical serializer so #39/#40 (intset/HLL/OBJECT
ENCODING) have one blob format to target, validated against the oracle
[valkey-resp-identical]. The 512 MB value bound [bulk-string-max-512mb] applies.

> **LOUD NOTE (current reality): DUMP emits STRING + SET + HASH + ZSET + LIST; RESTORE accepts all of
> them.** As implemented today, `DUMP` (encode) emits the **STRING type** (a HyperLogLog counts, since an
> HLL is stored as a string) and the **SET, HASH, ZSET, and LIST types in their plain RDB forms**
> (`RDB_TYPE_SET`, `RDB_TYPE_HASH`, `RDB_TYPE_ZSET_2` 8-byte binary-double scores, and `RDB_TYPE_LIST`
> the element count then each element as a raw RDB string in head-to-tail order). The plain forms are
> always valid and Redis-loadable at any cardinality (the compact intset/listpack/skiplist/quicklist
> encodings are a size optimization, not a correctness requirement), so a set, hash, zset, or list
> `DUMP`ed here `RESTORE`s on a real Redis with identical members/fields/scores/order (+inf/-inf
> preserved). A hash with field TTLs is emitted as `RDB_TYPE_HASH_METADATA`, so it keeps them; Redis can
> read that from 7.4 on. `RESTORE` (decode) accepts the **STRING type, the SET type in all three RDB encodings**
> (intset, listpack, and the plain length-prefixed set), **the HASH type in ALL of its encodings** (the
> non-field-TTL listpack and plain length-prefixed hash, AND the four Redis 7.4+ field-TTL forms
> `RDB_TYPE_HASH_METADATA` / `RDB_TYPE_HASH_LISTPACK_EX` plus their pre-GA variants, decoded WITH each
> field's per-field expiry deadline), **the ZSET type in all these encodings** (`RDB_TYPE_ZSET_2`
> binary-double scores, the legacy `RDB_TYPE_ZSET` ASCII scores, and listpack), **and the LIST type in
> the modern `RDB_TYPE_LIST_QUICKLIST_2` encoding** (the quicklist of listpack plus plain nodes that
> Redis 7.x DUMPs, insertion order preserved across nodes) **plus the trivial legacy `RDB_TYPE_LIST`**,
> so a set, a hash (with OR without field TTLs, per-field deadlines preserved), a sorted set, OR a list
> `DUMP`ed by a real Redis `RESTORE`s with identical members/fields/scores/order (a NaN score is
> refused, matching `ZADD`; +inf/-inf are preserved). All four core aggregate types therefore
> round-trip BIDIRECTIONALLY with real Redis, and `RESTORE` now accepts EVERY hash form a Redis 7.4+ can
> `DUMP` (#612 hash decode complete: the GA metadata form's delta-encoded ttl is undone against the
> 8-byte `minExpire` header, the listpack_ex form stores each ttl absolute). It also accepts what Redis
> before 7.0 `DUMP`s: there, lists, small hashes and small sorted sets are ziplists (types 10, 12, 13 and
> 14). Only a zipmap (9) is refused as bad data. Redis 2.4 and older versions had these, and `DUMP` came
> after them.

## Acceptance and test hooks

- A SCAN during which the tables grow or shrink returns every key that stays once, and
  one that goes on after a restart or at another replica at least once
  (`crates/ironcache-store/src/scan.rs`, `crates/ironcache-store/tests/index_growth.rs`).
- A call looks at `COUNT` keys or a few more, however many there are, and a small
  database takes one call with any number of shards
  (`crates/ironcache/tests/coordinator_stage1.rs`).
- `DUMP` then `RESTORE` round-trips byte-identically and matches the oracle for
  every type (#97).

## References

- ADR-0005, ADR-0009, ADR-0011; issues #35, #75, #40, #39, #128, #34, #29, #51,
  #8, #95, #97, #98.
- Claims: [redis-dict-two-table-rehash], [valkey-resp-identical],
  [bulk-string-max-512mb], [redis-cluster-moved-ask], [redis-cluster-hash-slots-16384].

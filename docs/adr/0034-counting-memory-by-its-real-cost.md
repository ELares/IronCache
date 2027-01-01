# ADR-0034: Shards count what their data really costs, and the node adds it up

Status: Accepted
Issue: #118

This replaces the part of ADR-0006 that says how memory is counted. Its choice of
the allocator stands.

## Context

ADR-0006 has `maxmemory` limit what the allocator has given out, as in Redis
[redis-maxmemory-accounting]. Each shard was to have its own jemalloc arena and
to read its own statistics. That was never built. What was built let each shard
count the bytes of its keys and values, and evict when that count was over its
share and the process was over the limit. This had two faults:

- The count left out the headers of the objects, the rounding to the
  allocator's block sizes, the tables, the structure of collections and the
  copies of keys in the timing wheel. A node with a limit of 64 MB and 16-byte
  values used 160 MB and had not evicted a key.
- To learn by how much a collection had changed, every command on a hash, a set
  or a sorted set added up all of it. `HGET` took 3 ms with a million fields.

A limit has to hold for any kind of data, and with any number of shards. It must
not make a command slower, or a key bigger. And it must not cost data that did
not have to go.

## Decision

**A shard counts what its data costs the allocator**: each key with its value and
all their parts, the tables and the timing wheel, in the block sizes of jemalloc.
It works this out from lengths and capacities, without asking the allocator. A
collection keeps its own size, and each change adds or subtracts what it changes.
The count is exact, with one exception: the tree in a large sorted set does not
tell how many nodes it has, so the size of the set is estimated, to within 10%.

**The node adds the shards up.** A gauge that all shards share has the sum of the
counts, and the *overhead*, which is everything else: connection and replication
buffers, and what the server needs for itself. The overhead is the allocator's
figure minus that sum. It is read every 100 ms, and it goes half of the way to a
new reading in that time, so that a short peak drives out little data. The node
is over its limit when the sum and the overhead are. Each eviction lowers the sum
at once, so it does no harm that the allocator's figure is a little old.

**Who gives way.** A shard looks at this before each write that may add data, and
every 100 ms in the background. If the node is over its limit, a shard that has
more than its share (what the overhead leaves of `maxmemory`, divided by the
number of shards) evicts until one of the two is no longer so. While the node is
within its limit, a shard may have more than its share. If the node is over by
more than a 64th, all shards evict, but none of them below a quarter of its part
of `maxmemory`: when buffers fill up the memory, eviction does not help. A single
write evicts about 500 keys at most, or as many as it needs room for. It is
refused with `-OOM` only if the policy finds nothing to evict.

**The allocator's figure is that of live allocations.** jemalloc's
`stats.allocated` also has the free blocks that each thread keeps at hand. We
subtract them, for the limit and for `used_memory` in `INFO`. Redis does not
count such blocks, evicting a key does not free them, and on a node with 8 shards
they came and went by several MB within a second.

**The seeds of the tables' hashes come from `Env`** (ADR-0003). They decide when a
table grows, so they have a say in when a key is evicted.

## Rejected Alternatives

- **Statistics of one arena per shard** (ADR-0006). To bring them up to date takes
  a pass over all arenas, which is too slow before a write, and old figures lead
  to evictions that were not needed. They also mix the data of a shard with the
  buffers of its connections.
- **Asking the allocator for the size of every block.** The blocks inside the
  standard library's containers cannot be reached.
- **A fixed share for each shard.** Large values are not spread evenly. The shard
  that has them would evict while others have room.
- **A limit on the resident size.** It depends on how full the pages are and on
  when freed ones are returned, and evicting a key usually does not change it.
  Redis does not limit it either.

## Consequences

- Measured on one Apple M1 Pro, before and after, with an evicting policy and a
  limit of 64 MB. The figures are `used_memory` as a share of the limit after
  writing several times as much, with 1 and 8 shards.

  | | before | after |
  | --- | --- | --- |
  | 16-byte values | 2.55 / 2.51 | 1.00 / 1.00 |
  | 256-byte values | 1.33 / 1.33 | 1.00 / 1.00 |
  | 100 KB values | 1.14 / 1.19 | 1.00 / 1.00 |
  | hashes with 100 fields | 2.23 / 2.31 | 1.00 / 1.00 |
  | hashes with 10,000 fields | 2.92 / 2.94 | 0.99 / 0.94 |
  | 50,000 small keys, TTL renewed 40 times | 1.53 / 1.61 | 0.11 / 0.19 |
  | limit lowered from 128 to 64 MB | 2.55 / 2.51 | 1.00 / 1.00, after less than half a second |
  | `HGET` with 1,000 / 1,000,000 fields | 1.8 / 2,827 us | 0.8 / 1.0 us |
  | `HSET` of one field, same sizes | 2.5 / 5,621 us | 0.8 / 0.8 us |

  `GET` and `SET` take the same number of instructions, to within half a percent,
  and a key takes no more memory. `DEL` of a key with a TTL takes a fifth more: it
  also removes old entries from the timing wheel.
- **The process is larger than the limit.** The allocator keeps pages that are
  partly used, pages that were freed a moment ago, and a few hundred KB to 1 MB of
  free blocks for each thread. In the measurements above the process had 68 to 95
  MB. After the limit is lowered, much of what is evicted stays with the process.
- **A running save is not counted.** While it reads the tables, a shard that
  changes one works on a copy, and eviction cannot free the other. With many
  writes, a save can need as much again as the data.
- The overhead comes from the allocator, so it is an input like the time: a run
  that is to be repeated exactly needs the same figures. Without any, as in the
  tests, the overhead is 0 and the limit applies to what the shards count.
- The block sizes of jemalloc are now written down in the code. A test compares
  the count with what the allocator says. If they ever differ, the overhead makes
  up for it, and only the shares are a little off.

## Amendment (2026-12-24): what a timer costs

The decision stands: the timing wheel counts. But it no longer has copies of the
keys. A timer names its key by table and hash and takes 16 bytes, however long the
key is (`docs/design/EXPIRATION.md`).

`DEL` no longer looks for old timers, so for a key with a TTL it now takes 2% more
instructions than before this decision, not a fifth. The timers of deleted keys
stay until the shard clears them away. It begins with that when there are more than
one and a half times as many timers as keys with a deadline.

## Amendment (2026-12-25): what a save needs for itself

The decision stands. But one part of a save was not a copy that a shard had left
to it: it put the files of all shards together in memory before it wrote them, and
for a moment it had that twice. No shard counts such memory, so it was overhead, and
a node close to its limit evicted keys to make room for it. With 160 MB of data and a
limit of 200 MB, one save cost 6,225 of 16,000 keys.

A save now writes through a buffer of 256 KB for each shard, and a start reads in the
same way (`docs/design/PERSISTENCE.md`). So the overhead hardly changes while they run.

## Amendment (2026-12-28): nothing counts twice

The decision stands, but the overhead no longer goes half of the way to a new reading
every 100 ms.

For the other shards, a large collection is overhead while one of them builds it. When
it is complete, its shard counts it. For some 100 ms it was there twice then: as data,
and in the overhead, which went down slowly. On a node with several shards that had
room for the result and 20 MB more, one `ZUNIONSTORE` with a million members cost 4,300
to 18,700 of 100,000 other keys, and sometimes the result as well. Under `noeviction`,
writes were refused for up to 0.1 s. A start with one large collection did the same to
what the other shards had already loaded.

- **The overhead is the lowest reading of the last 300 to 600 ms.** So it goes down at
  once, and up only when something has stayed for that long.
- **Nobody goes by an old figure.** Before a shard evicts anything or refuses a write,
  the allocator is asked again, unless that was less than 5 ms ago and nobody has
  counted a large collection since. Asking takes 15 to 40 us, so on a node that is
  always full it takes less than 1% of one core.
- **While a save runs**, nobody knows how much of what it holds is still there. The
  overhead stays as it is, unless what the shards do not count is less than that.
- **A node that loads its snapshot has no limit** until the last shard has its part. Then
  the shards make room if the data is too much, and the log says so.

The price is that buffers that grow quickly count 300 to 600 ms later. It was 100 to
200 ms.

## Amendment (2026-12-30): one shard asks for all of them

The decision stands, but not every shard asks the allocator every 100 ms any more.

To answer, jemalloc adds up what each of its arenas has, and there is about one for each
thread. So asking took longer the more shards there were, and more of them asked, one after
the other. A server with 128 shards needed a whole core for that alone, also when it had
nothing to do.

- **Every 100 ms, the first shard that comes by asks for all of them.** The shards take turns
  with their background work, instead of doing it at the same moment.
- **If the node would be over its limit with what does not count yet, the shard that has found
  this out looks again every 10 ms**, until it is gone, or it counts.

The second part is there for commands that need much memory for a moment, again and again. In
an experiment they needed 50 MB for 25 to 75 ms each, with pauses of 10 to 30 ms. Whoever
looks every 100 ms often finds one of them three times in a row, and takes that for something
that stays. With one shard, keys had to go for it 66 times a minute, with two shards 30 times,
and with 8 every other minute, although each of them asked, and at different moments. Now that
did not happen once in 300 minutes, neither with one shard nor with 128.

## Amendment (2026-12-31): what a long command needs does not count

The decision stands, but the overhead is no longer simply the lowest reading of 300 to 600 ms.

That was meant for what a command needs while it runs: it is gone before it counts. But a
command can take longer than that. On a laptop, a `ZUNIONSTORE` with 4 million members takes
1.3 s, and until its end it keeps a list of these members, which takes more than 120 MB. For the
other shards, this list had been there for long enough. When the result was complete, its shard
counted it a moment before the list was gone. If another shard looked just then, and there was
no room for both, it evicted keys. In an experiment that happened in 4 of 20 rounds, and cost
3,577 keys, although there was room for the result.

- **A round is over when every shard has come by since it began**, and the allocator is asked
  then. A shard does its background work between two commands, never in the middle of one. So a
  command is there at the end of one round, or of two, and only what is there at the end of four
  rounds in a row counts. As long as no shard is busy, a round takes 100 ms, as before.
- **After a second, a round is over in any case.** Otherwise a shard that is stuck would keep the
  others from noticing what they need themselves. So what a command needs does not count for
  three seconds. The price is that if a shard is busy with one long command after the other,
  buffers that grow count only after 3 to 8 seconds.
- **The figure for `INFO` does not wait for the end of a round.** If it is older than 100 ms,
  whoever comes by asks for a new one. Such a reading can only lower the overhead.

After that, none of 20 rounds cost a key. Redis does not evict anything for what a command needs
either, because it does nothing else meanwhile.

## Amendment (2027-01-01): what is about to go does not count

The decision stands. But a shard no longer frees everything at once that it removes. What is very
large, or very much, goes bit by bit between its commands (`docs/design/KEYSPACE.md`). Until then it
is memory that the node has in use, and that no shard counts.

- **It is no overhead either**, as what a save still holds. Otherwise the other shards would evict
  keys to make room for something that is about to go.
- **The shard does not need more memory because of this.** As long as something waits to be freed, it may
  take, together with what the shard has by now, an eighth more than the shard had before, and 4 MB
  more at most. Whoever wants to add something beyond that first frees as much. So a full node with 8
  shards that is emptied and filled again at once takes up to 32 MB more than its limit for a moment.
- **For the other shards, the room is there at once.** If one of them removes something very large, and the
  others add as much before it is freed, the node is above its limit by that much, mostly for less than
  a second.

## Amendment (2027-01-01): each shard keeps its share

The decision stands, except for what happens when the node is over its limit by more than a 64th.
Then all shards evicted, down to a quarter of their part. But that is also so each time that somebody
lowers `maxmemory`, or when a node starts with more data than it may have. The shards do not begin at
the same moment, and with large values one is done before the next one begins. So the first ones
evicted nearly everything, and nothing was left to do for the last. With 200 MB in values of 10 KB on
four shards, and half of that as the new limit, they kept 13, 13, 75 and 100 % of their keys, and
more than a third of the keys that had just been read were gone.

- **A shard goes down to its share**, however much the node is over its limit. If it has less than that,
  another one has more, and has to give way. It does so at its next write, or within 100 ms.
- **Meanwhile the excess must not grow.** As long as the node is over by more than a 64th, a shard that
  has less than its share makes room for what a write is about to add to it.
- **If the others do not give way, all shards do**, as before, and none of them below a quarter of its
  part. The others may not be able to: a `volatile-*` policy finds nothing to evict there, or a long
  command keeps the shard busy. So once the node is over by more than a 64th, each shard looks every
  100 ms at how much less it has become. If that is less than a 50th, which would take more than five
  seconds for all of it, the shard gives way as well, until the node is within its limit.

With the same data, each shard then keeps 50 %, and so the node has all keys that had just been read. If one
shard has nothing that may be evicted, the node is within its limit after 0.4 to 0.6 seconds. As long
as clients write to such a node it is over by up to a 64th most of the time, as before.

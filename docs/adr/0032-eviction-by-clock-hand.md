# ADR-0032: Eviction by a clock hand over a usage counter

Status: Accepted
Issue: #46
Supersedes: ADR-0008

## Context

ADR-0008 chose S3-FIFO. Its queues and ghost list turned out to cost about 49
bytes per key, so they were removed (docs/bench/OPTIMIZATION_LOG.md, round 9),
and all that was left of the policy was the 2-bit usage counter on each object.
That was not enough to evict by:

- Reads raised the counter and nothing lowered it. Once every key in a full
  cache had been read, a new key was the only one with a count of 0, so each new
  key was evicted to make room for the next. The cache could no longer follow
  its clients to other keys.
- Finding 64 keys to evict took a scan of the whole shard.
- `*-random` and `*-lfu` kept a second copy of every key in a list, and searched
  that list for each key added or removed. Switching to one of them on a live
  server did so for every key in it.
- `volatile-ttl` did not look at the deadline.

The replacement has to follow a change in popularity, cost the same per eviction
however many keys a shard holds, add no memory per key, and pick the same
victims on every run (ADR-0003). It has to work on the tables of ADR-0005, of
either index type, also while a save shares them.

## Decision

Every policy evicts by a **clock hand**. Each shard has one hand that goes round
all its tables and stays where it stopped. For each key it passes, the policy
answers two questions: what is the key's rank, and what is its usage counter to
be from now on. Keys with a rank of 0 go. When there are none, the lowest ranks
of a sample go. The policies differ only in those two answers:

- `*-lru`, the default: the rank is the counter, which stops at 3, and the hand
  lowers it by one. This is the counter of S3-FIFO's main queue
  [s3fifo-freq-counter-2bit-cap3] without the queue.
- `*-lfu`: the rank is the counter, which has 7 bits and grows ever more slowly
  with the number of uses, and the hand halves the number it stands for.
- `*-random`: all ranks are equal, and a random number settles the order.
- `volatile-ttl`: the rank is the deadline.

EVICTION.md has the details.

## Rejected Alternatives

- **S3-FIFO with its queues.** Rejected on Efficient: the memory per key is what
  got them removed.
- **SIEVE.** It has the same hand and needs only one bit per object
  [sieve-algorithm], but the hand goes along a queue in order of insertion, and
  the links of that queue are memory per key again.
- **Redis's sampling** of 5 random keys [redis-maxmemory-samples-5]. It compares
  idle times, which needs a clock value in every object [redis-lru-bits]. It
  also needs a way to reach a random entry that does not depend on where the
  entry sits in its table, since that differs from run to run (ADR-0003).
- **W-TinyLFU.** Its sketch takes about 8 bytes per key [wtinylfu-cmsketch-4bit],
  and its admission filter would drop a key right after the client was told that
  it is stored.
- **Evicting from the index segment that a new key falls into** (DASHTABLE.md).
  Which keys share a segment depends on a hash that is seeded differently in every
  process, so the victims would not be the same on every run (ADR-0003), and only
  one of the two index types has segments.

## Consequences

- No memory per key: the counter fits in bits the object had to spare. Storing or
  deleting a key costs the same under every policy, and changing the policy on a
  live server takes constant time. Plain `GET` and `SET` are as fast as before.
- The order is approximate. A key's place in the round follows from its hash,
  not from its age, so a key that was never read may go sooner or later than
  others like it.
- One search always finishes the table it is in, a 256th of a database by
  default, so with very many keys per shard a single write can take
  noticeably longer than the average.
- During a save, the counters in a table stay as they are until something is
  stored in the table or evicted from it, because the save thread may be reading
  them.
- Measured on one Apple M1 Pro over loopback, before and after, with an optimised
  build and one shard. "New set" is a cache full of keys that were each read once,
  after which the clients read and store 15,000 new keys, over and over, that would
  fit several times. "Zipf" is the same with 20,000 new keys, a few of them popular;
  a plain LRU of the same size reaches 81%. With eight shards the results are alike.

  | | before | after |
  | --- | --- | --- |
  | `allkeys-lru`, new set, hit rate per round | 0, 0, 0, 0% | 0, 82, 100, 100% |
  | `allkeys-lfu`, new set, hit rate per round | 0, 39, 62, 73% | 0, 82, 100, 100% |
  | `allkeys-lru`, Zipf, hit rate | 34% | 80% |
  | `allkeys-lfu`, Zipf, hit rate | 75% | 80% |
  | `allkeys-random`, time per new key with 5,000 / 150,000 keys | 7 / 99 us | 3 / 3 us |
  | `allkeys-lfu`, time per new key with 5,000 / 150,000 keys | 13 / 230 us | 3 / 3 us |
  | `allkeys-lfu`, memory per small key | 93 bytes | 49 bytes |

- Not verified on public traces. The comparison of policies in #47 has not been
  run, and this decision is to be looked at again when it is.

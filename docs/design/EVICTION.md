# Design: Eviction policies and Redis policy-name mapping

Issues: #48 (eviction policies), #50 (Redis maxmemory-policy mapping).
Decisions: ADR-0032 (clock hand, supersedes ADR-0008), ADR-0007 (cache mode
default), ADR-0034 (how memory is counted), ADR-0005 (per-shard map), ADR-0003
(determinism). Related: #46 (parent decision), #47 (bake-off), #51 (TTL), #34
(storage hooks).

This describes the code as it is. What was planned but does not exist is under
[Not implemented](#not-implemented).

## Goal and scope

When a node is over `maxmemory`, its shards have to make room. ADMISSION.md says
when, and how much. This document covers which keys go. The choice has to follow
what clients ask for now, cost the same however many keys the shard holds, need no
memory per key beyond bits the object has to spare, and be the same on every run
(ADR-0003).

The policies are in `crates/ironcache-eviction`. The search for keys to evict is
in `crates/ironcache-store/src/evict.rs`.

## Design

### The usage counter

Every key has a 7-bit usage counter in its object (OBJECT_LAYOUT.md). It starts
at 0 when the key is created and goes up when the key is used: read, overwritten
or modified. It stays with the key when `EXPIRE` or `RENAME` rebuilds the object.
It is not saved to disk or sent to replicas.

Under the `*-lfu` policies every use counts up to 16. From there on, each
8 further steps stand for twice as many uses, so the maximum of 127 is reached
after about 250,000. Under every other policy the counter stops at 3. Policies
that ignore it still count, so after a change of policy the server knows which
keys are in use.

### The hand

A shard keeps each database in a number of tables (`slots_per_db`, 256 by
default). One hand goes round all tables of all databases and stays where it
stopped. When room is needed, the hand moves on from table to table. For each key
it passes, the policy gives

- the key's **rank**: the lower, the sooner it goes, and
- the **counter** the key is left with, which is how popularity fades.

It stops at the end of a table that had keys of rank 0. All of those go. If there
are none, it stops at the end of the table in which it has seen 64 keys that may
go, and the lowest 16th of them go. Either way, at least one key goes for every
256 that it looked at. Keys of equal rank go in the order of a hash of their
names. Where a key sits in its table must not matter, because that differs from
run to run.

The keys found are evicted one by one, only as far as needed; the rest are kept
for the next time. Before a key goes it is looked at again: if it has been used
since, it stays. Expired keys that the hand comes across are removed, and do not
count as evicted.

Under a `volatile-*` policy, tables without any key that has a deadline are
skipped. If such keys are rare, the hand settles for fewer than 64 of them after
it has looked at 1,024 keys.

### Cost

For each key that it finds, the hand looks at 256 at most, and usually at fewer
than 20, whatever the number of keys in the shard. It can take more under a
`volatile-*` policy when fewer than one key in 256 has a deadline. Storing and
deleting keys costs the same under all policies. Changing the policy does not
touch the keys.

A single search is less even, because it always finishes the table it is in: with
10 million keys in a shard, that is about 40,000 keys. The names of the keys that
were found and not yet evicted take memory, at most for one table.

### During a save

The save thread writes one table after the other to the file, as they were when the
save began. The shard may not write to a table while they share it, not even a
counter, so it first copies a table that it has to change. Until then, or until the
save is through with that table, its counters stay as they are: uses do not count,
and the hand lowers nothing. Storing and evicting keys are changes, so a shard that
is short of memory soon has its own copy of most tables. What only the save still
uses does not count towards the limit, because evicting keys would not free it.

### Redis policy names (#50)

`maxmemory-policy` takes these eight names, in any case, in the configuration
and in `CONFIG SET`. `CONFIG GET` and `INFO` return the name that was set.

| Name | Keys that may go | Which go first | Counter after the hand |
| --- | --- | --- | --- |
| `noeviction` | none: the write gets `-OOM` | | |
| `allkeys-lru` (default) | all | counter at 0, or else lowest | 1 less |
| `volatile-lru` | with a deadline | the same | 1 less |
| `allkeys-lfu` | all | lowest counter | half as many uses |
| `volatile-lfu` | with a deadline | the same | half as many uses |
| `allkeys-random` | all | drawn by lot | unchanged |
| `volatile-random` | with a deadline | the same | unchanged |
| `volatile-ttl` | with a deadline | nearest deadline of those seen | unchanged |

Under a `volatile-*` policy a write gets `-OOM` when no key has a deadline, as in
Redis.

### Differences from Redis

- `*-lru` does not compare times of last use, which Redis does for 5 keys at a
  time [redis-lru-lfu-sampling] [redis-maxmemory-samples-5]. A key that is no
  longer used goes when the hand comes by for the fourth time, at the latest. New
  keys that have not been read go in no particular order. `OBJECT IDLETIME` always
  returns 0.
- `OBJECT FREQ` is on our own scale: 0 to 127, starting at 0, against 0 to 255
  starting at 5 [redis-lfu-counter-encoding]. It goes down as the hand passes,
  not with time [redis-lfu-decay-time]. A server that is not short of memory
  never lowers it.
- `TTL` and its variants, `OBJECT ENCODING` and `OBJECT REFCOUNT` count as a use of
  the key. In Redis they do not. `EXISTS`, `TYPE` and `MEMORY USAGE` count in
  neither.
- `allkeys-lrm` and `volatile-lrm`, new in Redis 8.6 [redis-lrm-policy-new], are
  refused, as are `lfu-log-factor` and `lfu-decay-time`. `maxmemory-samples`,
  `CLIENT NO-TOUCH`, and `IDLETIME` and `FREQ` in a `RESTORE` are accepted and
  have no effect.

## Not implemented

- **S3-FIFO** (ADR-0008) with its queues and ghost list, **SIEVE**, and the
  **W-TinyLFU** admission filter (WTINYLFU.md).
- **An `EvictionPolicy` trait** to plug in other algorithms. `Policy` is an enum.
- **Eviction inside an index segment** (DASHTABLE.md).
- **The advisor** that was to choose and tune policies. ADVISOR.md and its
  companions, TIERED_STORE.md and EVICTION_ORACLE.md are plans, and they still
  assume the algorithms above.

## Open questions

- How this compares on public traces: #47 has not been run.
- Whether a search should be able to stop inside a table, to bound the time of a
  single write in very large shards. It would have to do so without depending on
  the position of keys.

## Acceptance and test hooks

- `crates/ironcache-store/tests/eviction_policies.rs`: what each policy keeps and
  drops, and that a run can be repeated exactly.
- `crates/ironcache-store/src/evict.rs`: the bound on the number of keys looked at
  per eviction, whatever the size of the shard.
- `crates/ironcache/tests/eviction_multi_shard.rs`: the same over a socket, with
  several shards and with the policy changed while the server runs.
- `crates/ironcache/tests/memory_limit.rs`: a full node keeps to `maxmemory`, and
  uses it, whatever is written to it.

## References

- ADR-0003, ADR-0005, ADR-0007, ADR-0008, ADR-0032, ADR-0034; issues #34, #46,
  #47, #48, #50, #51.
- Claims: [redis-lru-lfu-sampling], [redis-maxmemory-samples-5],
  [redis-lfu-counter-encoding], [redis-lfu-decay-time], [redis-lrm-policy-new].

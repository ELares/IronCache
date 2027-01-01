# ADR-0006: Default global allocator and memory-accounting strategy

Status: Accepted
Issue: #41

## Context

IronCache competes on bytes-per-key and throughput-per-core, and both are
decided below the data structures, in the global allocator. The allocator also
determines whether `maxmemory` can be an honest bound (invariant 3): the limit
must be checked against allocator-attributed bytes, not naive object sizes
[redis-maxmemory-accounting]. The realistic candidates in Rust are
tikv-jemallocator (jemalloc) and the mimalloc crate.

## Decision

Ship **tikv-jemallocator (jemalloc 5.3.1)** [tikv-jemallocator-version] as the
default `#[global_allocator]`. Account `used_memory` per shard by reading
jemalloc's `mallctl` statistics (the `epoch` + `stats.allocated` path), so
`maxmemory` is enforced against allocator-attributed **logical** bytes (the
analog of Redis `used_memory`), not naive object sizes [redis-maxmemory-accounting].
This is what invariant 3 means by "allocator-attributed bytes": it is the live
allocated total, not RSS. RSS (`stats.resident`) can exceed the logical ceiling
under fragmentation and unpurged dirty pages; the decay and defrag machinery
below keep RSS close to the logical bound rather than letting them diverge.
Enable jemalloc's **background purge thread** by default, flipping the
upstream-off default the way Redis does [jemalloc-background-thread-default]
[redis-jemalloc-bg-thread-default], and tune `dirty_decay_ms` below the stock
10 s for eviction churn (the exact value is a config knob, #85). Per-shard
arenas keep accounting and fragmentation shard-local, consistent with
shared-nothing (ADR-0002).

## Rejected Alternatives

- **mimalloc.** Faster on some microbenchmarks (about 13 percent over tcmalloc on
  leanN, over 2.5x over jemalloc on sh6bench) [mimalloc-benchmarks] and used by
  DragonflyDB [dragonfly-mimalloc-version], available in Rust
  [mimalloc-rust-version]. Rejected as the default on one decisive leg: it has no
  `je_get_defrag_hint()` equivalent, so the online defragmenter (#43) would have
  no per-allocation sparseness query to drive compaction [redis-jemalloc-frag-hint]
  [redis-active-defrag-jemalloc]. (mimalloc can report process RSS via
  `mi_process_info`, so accounting alone does not rule it out; the defrag-hint gap
  does.) It stays a build-time alternative to benchmark in #42.
- **The system allocator.** Rejected: no introspection, no tuned decay; RSS
  under churny eviction is unpredictable.

## Consequences

- Honest `maxmemory` (invariant 3) is achievable via `mallctl`, and online
  defrag (#43) has the `je_get_defrag_hint()` hook it needs.
- jemalloc's dirty-page decay (upstream `dirty_decay_ms=10000`, muzzy off)
  [jemalloc-decay-defaults] governs RSS return under churn; IronCache lowers it
  for eviction churn and enables the background purger (see the Decision), rather
  than running the stock value. jemalloc is also what Redis and Valkey run
  [redis-bundled-jemalloc-version], so behavior is well understood, and
  active-defrag requires jemalloc [redis-active-defrag-jemalloc], which this
  choice provides.
- The allocator-vs-mimalloc throughput and RSS comparison under a real cache
  workload is the empirical follow-up (#42's benchmark).
- Because both the store tables and the value blobs flow through jemalloc, the
  transparent-huge-page lever for the random-key hot path (#512) rides the same
  `malloc_conf` seam: a default-off `thp:always` (the `hugepages` build feature, or
  the `_RJEM_MALLOC_CONF=thp:always` runtime override) backs jemalloc's extents with
  2 MiB pages to cut TLB misses. It is Linux-only and opt-in because `thp:always` can
  raise the very RSS this ADR accounts against `maxmemory`; the RSS/latency tradeoff
  and the knobs are documented in docs/design/CONFIG.md ("Transparent huge pages").

## Amendment (#118, 2026-12-24): how memory is counted

ADR-0034 replaces what is said above about counting. There are no arenas per
shard, and no shard reads `mallctl` to learn its share. Each shard works out what
its data costs, and the node adds that up and compares it with the allocator's
figure. That figure is now `stats.allocated` without the free blocks that each
thread keeps at hand.

The limit is on live allocations, as the Decision says. RSS is not counted
against `maxmemory`, contrary to the last point of the Consequences.

## Amendment (#41, 2026-12-27): no background thread on a Mac

jemalloc has no background threads on macOS. Unused pages are returned there by
the threads that allocate and free. The option must not be set: jemalloc then
stops half way through its own start, and from then on all threads share one
arena, and take a lock for every allocation. The option is part of the server's
`malloc_conf` for the other systems, and no Cargo feature switches it on.

## Amendment (#41, 2026-12-30): large blocks are kept as well

jemalloc returns a free block at once if it has `oversize_threshold` bytes or
more, 8 MB by default. A command that reads or writes a value of 7 MB or more
needs such a block, so each one paid for new pages, and that took longer than the
rest of the command. The server's `malloc_conf` now says 32 MB. A block below that
waits for the next command, and goes back during `dirty_decay_ms`, like all others.

The price is more RSS for a few seconds after such a value was used. On Linux, with
four shards and 16 values of 24 MB, it was 595 MB at most instead of 403, and after
six seconds what it had been before. This does not count against `maxmemory`, which
is about live allocations. Without any limit, 16 values of 100 MB took up to 2,239
MB instead of 1,643, so there is still one.

## Amendment (#41, 2027-01-01): a shard that frees very much has it given back in portions

Since a shard frees what is deleted in turns (KEYSPACE.md), the longest pauses after
that came from the allocator. It joins free blocks with their neighbours, and gives
them back to the system. It does a part of that in the thread that frees, and the
rest in its background thread, which holds the lock of the shard's arena meanwhile.
When hundreds of megabytes become free within moments, both take many milliseconds.
With 500 MB in one shard (Linux), another client waited up to 50 ms in the seconds
after a `FLUSHALL`.

So there is now never that much to join. A thread of our own gives back what is free
while the shard is still freeing (`give_back.rs` in `ironcache-store`, with
`arena.<i>.purge`). It is one thread for all shards, and it starts when it is needed
for the first time. A shard asks for it when it has come down by 32 MB, then after
each 4 MB, and at the end. Then the longest wait was 3 ms. Up to 32 MB we have seen
none above 2.1 ms without it. When all cores are busy it is not always quick enough:
in two of eight runs, one request still waited 10 or 11 ms. Without it, some waited
more than 5 ms in all eight, and up to 16.

The price is that memory which is soon needed again has to come from the system once
more. To empty a server and fill it again at once took 2 % longer with two million
keys, and 17 % with 500 sets that had a million members together. And a shard that is
as busy as it can be answers fewer requests while values of 1,000 bytes are freed: 12 %
fewer for half a second. With 100 bytes there is no difference. A shard that frees
less than 4 MB in 100 ms leaves everything to the allocator, as before.

Three other cures were measured and do not work as well. If a shard gives the memory
back by itself, its clients wait for the system instead: up to 5 ms, and more than a
hundred times over 2 ms. Shorter turns only move the waits: there is as much to join
in the end. And without a limit for large blocks (`oversize_threshold:0`) only the
part of the shard's own thread is gone.

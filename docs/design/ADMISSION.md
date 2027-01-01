# Design: Connection admission, max-clients, output-buffer limits, OOM-write/DoS contract

Issue: #137 (merged from connection-admission, client-output-buffer-limits, and
DoS-and-abuse-limits). Decisions: ADR-0007 (cache mode), ADR-0034 (how memory is
counted), ADR-0002 (shared-nothing).
Related: #138 (per-frame parser limits), #51 (reclamation pressure), #86 (metrics),
#15 (connection lifecycle).

## Goal and scope

This bounds aggregate inbound and buffer pressure: a `maxclients` cap, the memory
limit and what happens to a write that finds it reached, and how much a client may
leave unread. It complements per-frame hardening (#138): that bounds a
single request, this bounds connections and buffers in aggregate.

## Design

### Connection admission and maxclients

- A `maxclients` cap is enforced at accept: when the global live-connection count
  reaches the limit, a new connection is refused at the accept gate with the
  Redis-compatible error (`-ERR max number of clients reached`) and closed, rather
  than admitted and starved. `maxclients` is a single process-wide cap, matching
  Redis semantics, so the limit holds regardless of how accepts are balanced
  across cores (round-robin vs least-loaded is an open runtime question, #25) and
  it never refuses a client while capacity remains on another core.
- The count is one relaxed atomic accounting cell (or a sum of per-core cells read
  on the accept slow path), not a hot-path shared counter: accept is not the
  GET/SET fast path (ADR-0002), so a single relaxed increment/decrement at
  connect/disconnect is cheap and bounces no cache line per request. This keeps a
  true global cap without a static per-core split, which would cliff-edge under
  accept skew (refusing clients on a busy core while others sit idle).

### The memory limit

`maxmemory` limits the live allocations of the whole process, the `used_memory` of
`INFO`. ADR-0034 has the reasons for what follows.

- Each shard counts what its data costs the allocator, and passes on every 8 KiB of
  change to a gauge that all shards share (`ProcessMemoryGauge`). The gauge also has
  the overhead: buffers and whatever else no shard counts. It is worked out every
  100 ms from the allocator's own figure, and is the lowest one of the last few rounds.
  A round is over when every shard has come by between two commands. That takes 100 ms,
  or longer if one of them is busy with a long command, but a second at most. So a rise
  counts after 300 to 600 ms, but nothing goes for what a single command needs in up to
  three seconds, or for what is counted as data a moment later. Asking the allocator takes
  longer the more shards there are, so one of them does it for all. If the node would be
  over its limit with what does not count yet, somebody looks again every 10 ms to see
  whether that stays.
- Before a shard evicts anything or refuses a write, it makes sure that the overhead is
  not out of date: if the last figure is older than 5 ms, the allocator is asked again.
- While a node loads its snapshot, nothing is evicted and nothing is refused. That
  begins when the last shard has its part.
- While the node is over its limit, a shard evicts before each write that may add
  data (`admit` in `crates/ironcache-server/src/memory.rs`), and in a background
  cycle every 100 ms, so a node without traffic also shrinks to a new, lower limit.
- It is the shards with more than their share that evict, down to that share. Another
  one only makes room for what a write is about to add to it, and only when the node is
  over by more than a 64th of the limit. But if the others do not give way then, because
  the policy finds nothing to evict there or because they are busy, all shards do after
  100 to 200 ms. None goes below a quarter of its part.
- The process needs more memory than this: for pages that are only partly used,
  pages that were freed a moment ago, free blocks that the allocator keeps for each
  thread, and the old state of tables that a running save still reads. Leave room
  for that between `maxmemory` and the limit of the host or the container.

### OOM-write contract

- In cache mode (ADR-0007) a write makes the room it needs, so eviction cannot fall
  behind the writes. It gets the Redis-recognized `-OOM ...` error (the exact byte
  string pinned to the oracle, #97) only if there is nothing the policy may evict,
  as under a `volatile-*` policy when no key has a deadline. Reads and
  memory-releasing commands (`GET`, `DEL`, `UNLINK`, `EXPIRE`, `TTL`) are always
  served. In strict datastore mode (`noeviction`, ADR-0007) the `-OOM` rejection is
  the normal at-capacity behavior. The contract is explicit so a client sees a
  clean, Redis-recognized error rather than a stall or an OOM-kill.
- A transaction is let in or refused as a whole, before its first command runs, and so
  is a command that needs several shards. Each shard that gets new data evicts first, or
  refuses. So neither of them ends halfway, and both can go over the limit by what they
  add, as any single write can. The next write makes up for it.

### What a client may leave unread

- If there is more for a client than it may leave unread, its connection is closed. So
  one that does not read cannot use up the memory of the node. There are two limits,
  because this can be about two things. Both are settings that `CONFIG SET` can change:
  `output-buffer-limit` (1 GiB) is for replies, which are made in portions, so that only
  a single very large one can get over it, or all those to a transaction (HARDENING.md),
  and `pubsub-output-buffer-limit` (32 MiB) is for the messages of channels that the
  client listens to (SERVER_PUSH.md). In Redis both are part of `client-output-buffer-limit`,
  as the hard limits of the classes `normal` (which has none by default) and `pubsub`.
  There are no soft limits here. What a replica may lag behind is bounded in another way
  (REPLICATION.md).
- There is no limit for all clients together (`maxmemory-clients` in Redis, #137). Their
  buffers count as used memory, so a node in cache mode evicts keys to make room for
  them.

### What can be seen

- `rejected_connections` in `INFO stats` counts the clients that `maxclients` has refused.
- An `-OOM` is among the errors (`errorstat_OOM` in `INFO errorstats`), and
  `evicted_keys` tells how many keys had to go.
- `client_output_buffer_limit_disconnections` in `INFO stats` counts the clients that were
  cut off because they left too much unread. The log names each of them.

## Open questions

- A limit for the buffers of all clients together, which closes the connections with the
  largest ones first.
- Whether writes should be slowed down before they are refused (latency vs simplicity),
  measured on the harness (#8).

## Acceptance and test hooks

- At `maxclients` a new connection gets `-ERR max number of clients reached` and
  is closed; existing connections are unaffected. The cap is global: connections
  arriving skewed onto one core are admitted up to the process-wide limit, not a
  per-core fraction (a skew test).
- Under a write flood, a node in cache mode stays within 10% of its limit, uses at
  least 85% of it, and refuses no write (`crates/ironcache/tests/memory_limit.rs`).
  Strict mode `-OOM`s at capacity while `GET`/`DEL`/`EXPIRE` still succeed.
- What a shard counts is what the allocator gave it, whatever is done to the data
  (`crates/ironcache-store/tests/memory_count.rs`).
- A client that does not read is cut off when its limit is reached, for replies
  (`crates/ironcache/tests/conn_limits.rs`) and for messages
  (`crates/ironcache/tests/listeners.rs`).

## References

- ADR-0002, ADR-0007, ADR-0034; issues #138, #51, #86, #15, #8, #118.
- Claims: [redis-maxmemory-policy-default-rc].

# Design: Cross-shard coordinator: topology, transactions, MGET/MSET atomicity, and back-pressure

Issue: #107. Decisions: ADR-0002 (shared-nothing thread-per-core), ADR-0010
(transaction and scripting surface scope), ADR-0033 (key locks for transactions over
several shards). Related: #29 (parent coordinator +
txn-surface umbrella), #109 (apply ADR-0010 to the coordinator), #19/TRANSACTIONS.md,
#130/BLOCKING_COMMANDS.md, #137/ADMISSION.md, runtime-bakeoff.md (#26) crossover.

## Goal and scope

Shared-nothing thread-per-core makes single-key GET/SET lock-free, but every
multi-key command (MGET, MSET, MULTI/EXEC across shards, Pub/Sub fan-out) spans
shards owned by different cores, and a core cannot reach into another core's map
[dragonfly-shard-formula]. This spec defines the coordination path that preserves
the lock-free single-shard fast path, gives defined atomicity for cross-shard
operations, and applies back-pressure without deadlock. Out of scope: the
transaction command surface itself (TRANSACTIONS.md #19), blocking-command parking
(BLOCKING_COMMANDS.md #130), and the multi-node story.

## Design

### Coordinator placement and topology

- Each connection lives its whole life on one home core (ADR-0002); a per-connection
  async task on that core doubles as the cross-shard coordinator, fanning out
  per-shard subcommands and reassembling replies, adapting Dragonfly's connection
  fiber [dragonfly-coordinator-fiber] to a Rust stackless async task. Stackless
  tasks cut per-connection memory versus a stackful fiber, serving the minimal-memory
  tenet.
- Fan-out uses bounded MPSC channels, one inbound queue per shard core: the
  coordinator pushes a work item with the commands for that shard;
  the owning core drains its queue, executes in its serialized single-threaded
  context (no lock, ADR-0002, [glommio-locks-never-necessary]), and returns a reply
  on a per-request response channel. The coordinator reassembles replies into the
  client-visible order the command expects (e.g. MGET preserves argument order).

### Transactions and their locks

- A command that stays on one shard needs no lock: the shard runs it from start to end
  before it does anything else. The same goes for a transaction whose keys are all on one
  shard. It is sent there in one message.
- A transaction with keys on several shards locks them on each shard for as long as it takes
  (ADR-0033, TRANSACTIONS.md "Transactions across shards"). No shard keeps data about another
  one's locks, and there is no counter or queue that all cores share.
- Work that wants a locked key waits in a task of its own, never in the loop that drains the
  shard's queue. Everything behind it would be stuck otherwise, down to the messages that
  would end the wait.
- `GET` and `SET` read one thread-local number to learn that no lock is in use, and nothing
  else.

### Commands with several keys

A command whose keys are all on one shard runs there, whichever shard that is. Otherwise the home
core has every shard do a part of it, and puts the parts together with the same code that the
command uses when it runs on one shard. What it does must not depend on where the keys are. The
test `spanning_commands.rs` holds a server with several shards against one with a single shard, and
`differential.rs` against a real Redis.

| what the command does | examples | locks |
| --- | --- | --- |
| Every key is a matter of its own | `MGET` `MSET` `DEL` `EXISTS` `UNLINK` `TOUCH` | none |
| It only reads | `SINTER` `ZUNION` `PFCOUNT` `SORT` | none |
| It writes, depending on what it has read | `SINTERSTORE` `BITOP` `RENAME` `COPY` `SMOVE` `LMOVE` `MSETNX` `LMPOP` `BLPOP` `SORT ... STORE` | its keys |
| It changes all shards | `SWAPDB` | all shards |

- With locks, the command is a transaction of its own (ADR-0033, TRANSACTIONS.md "Transactions
  across shards"): other clients see it done or not at all. Whatever can make it fail is checked
  before anything is written. What it moves arrives at its new key before it leaves the old one, so
  it is not lost if it cannot get there. (A snapshot is another matter: every shard makes its own.
  See TRANSACTIONS.md, "What atomicity does not cover".)
- Without locks, a shard does what it is asked for at one moment, but not all of them do it at the
  same one. So `SINTER` can see one set before a change and another after it, and a set can change
  before its shard is asked about it once more. In a `MULTI` it cannot.
- A command can name a key any number of times. Its shard hears of it once, and sends it once.
- Shards only send what can make a difference. All members of a small set go to the home core. Of a
  large one (more than 512 members, or 64 KB of names) `SINTER` and `SDIFF` first hear nothing but
  the size, and then ask its shard about the members that are still in question. So a small set and a
  set of millions on another shard cost one message more, and not a copy of the large one. `SDIFF`
  has a large one sent only if it has far fewer members than are in question. The result of a union
  has all members, so there they are all sent. With sorted sets (`ZINTER`, `ZDIFF`) it is the same,
  and the answer for a `ZINTER` has the scores. No answer takes more memory than the key that it is
  about.
- The patterns of a `SORT` can lead to any key, on any shard. With `STORE` it locks all shards for
  reading. Like Redis, it takes no such pattern in cluster mode, unless that has the slot of the
  sorted key.

### MGET/MSET atomicity

- MGET and MSET execute per shard atomically: each participating shard runs its
  key subset in its serialized context, and the coordinator gathers the parts.
  There is no global cross-shard snapshot and no stop-the-world barrier: MSET is
  visible per shard as each shard applies, matching Redis Cluster multi-key
  semantics rather than a single-instant global commit. This avoids a hop barrier
  on the common multi-key path. The same goes for the other commands about several
  keys or all of them (`EXISTS`, `SUNION`, `DEL`, `KEYS`, `FLUSHALL`). A client that
  needs several keys to change at once, or to see them as they are at one moment,
  sends the command in a `MULTI` (TRANSACTIONS.md #19).

### Back-pressure and the cost crossover

- Per-shard channels are bounded: when a shard's inbound queue is full the
  coordinator awaits a slot rather than dropping work or growing unbounded memory,
  so a hot or slow shard throttles its producers instead of exhausting memory. The
  await-vs-reject policy (block the coordinator vs reply -BUSY when the queue stays
  full past a threshold) is an open knob below; either way memory is bounded.
- Replies take memory as well, and a long pipeline can keep a shard busy. So a shard need not
  get through with the commands of a pipeline that it is sent together. After 1 ms, or with
  256 KiB of replies, it answers with what it has, and the home core sends the others again
  later (PROTOCOL.md, "A client that sends more than it reads"). How many it sends at once
  depends on how far the shards got the last time, so there is little that is sent in vain.
- The shards that copy values for one MGET count them together. So these are never more than
  `output-buffer-limit` allows, on whichever shards the keys are (HARDENING.md).
- The coordinator hop costs roughly one context switch (~5us) plus channel
  latency per remote shard, and a context switch is more expensive than an io_uring
  op (<4us) [glommio-context-switch-vs-io], so the hop is the dominant cost on
  multi-key traffic. runtime-bakeoff.md (#26) measures throughput and tail latency
  at multi-key fractions of 0%, 5%, 25%, 50% to locate the crossover where this
  hop cost erases the per-core win and a shared concurrent map would do better;
  that crossover is an input to the #23/#19 and #24 decisions.

### Surface realized (ADR-0010 cross-reference)

- This coordinator realizes ADR-0010's scoped transaction surface: single-shard
  MULTI/EXEC/WATCH is the lock-free fast path run wholly on the owning core, and
  multi-shard transactions run through this coordinator under key locks (ADR-0033). Lua
  (EVAL/EVALSHA/SCRIPT) and Functions (FUNCTION/FCALL) are a Tier 4 non-goal
  because server-blocking script execution [functions-redis-7.0] is incompatible
  with thread-per-core; native atomic ops (#23) serve the common atomic use cases.
  This spec references ADR-0010 and does not re-decide the surface (discharging
  #109); the command semantics live in TRANSACTIONS.md (#19). Redis runs every
  command on one thread [redis-command-execution-single-threaded], making its
  MULTI/EXEC trivially atomic; IronCache reconstructs that atomicity over shards
  here instead of inheriting the single-thread ceiling.

## Open questions

- Back-pressure policy: await on a full shard channel (bound latency to fairness)
  vs reply -BUSY past a depth/time threshold (bound coordinator stall); decided on
  the harness (#8).
- Bounded channel depth per shard, and whether depth scales with shard fan-in.
- Pub/Sub topology: a dedicated channel-broker shard vs broadcast to all shards
  (#29 open decision), measured against the same hop budget.
- The exact multi-key fraction at which a shared map (papaya) wins, from
  runtime-bakeoff.md (#26) and the #24 bake-off.

## Acceptance and test hooks

- Single-key GET/SET of a key on the connection's own shard never enters a shard channel;
  only work for other shards takes the coordinator path.
- MGET preserves argument order across shards; MSET is observed per shard with no
  global barrier (a cross-shard ordering test).
- Transactions with overlapping keys on several shards, in any key order, do not block each
  other forever, and neither another transaction nor a command on one shard sees half of one
  (`tests/coordinator_txn.rs`).
- A saturated shard channel back-pressures its coordinators (await or -BUSY per
  the chosen policy) and total queued memory stays bounded (a back-pressure test).
- The coordinator-hop cost and the multi-key-fraction crossover are recorded from
  runtime-bakeoff.md (#26) at 0/5/25/50% multi-key.

## References

- ADR-0002, ADR-0010, ADR-0033; issues #29, #109, #19, #130, #137, #23, #24, #26, #8, #1;
  specs TRANSACTIONS.md, BLOCKING_COMMANDS.md, ADMISSION.md, RUNTIME.md,
  runtime-bakeoff.md.
- Claims: [dragonfly-coordinator-fiber],
  [dragonfly-shard-formula], [glommio-locks-never-necessary],
  [glommio-context-switch-vs-io], [redis-command-execution-single-threaded],
  [functions-redis-7.0].

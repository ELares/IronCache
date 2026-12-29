# Design: Blocking command semantics (BLPOP/BRPOP/BLMOVE/BLMPOP/BZPOPMIN/BZMPOP, WAIT, XREAD BLOCK) under shared-nothing

Issue: #130. Decisions: ADR-0002 (shared-nothing thread-per-core, a connection
lives on one core), ADR-0033 (key locks over several shards). Related:
#29/COORDINATOR.md (messages between shards), #137/ADMISSION.md (maxclients
accounting, output buffers), #19/TRANSACTIONS.md (no-block-inside-EXEC),
#140/CONNECTION_LIFECYCLE.md (dead-peer reaping, already shipped), #15/PROTOCOL.md
(connection state machine), #86/OBSERVABILITY.md (metrics).

## Goal and scope

Blocking pops, WAIT, and BLOCK forms are a distinct interaction model: a client
parks until a key gains data or a timeout fires, with FIFO wakeup fairness, timeout
precision, and the rule that blocking commands do not block inside EXEC
[redis-blocking-commands-exist-and-block]. The connection of the client and the keys
it waits for can be on different shards, and the keys on several. A client cannot tell,
so it must not make a difference. This spec says where a client waits, who is served
and when, how a client gets exactly one reply, what happens inside MULTI/EXEC, and how
a wait ends early. Out of scope: the connection-lifecycle reaper itself
(CONNECTION_LIFECYCLE.md #140, already shipped) and the transaction surface
(TRANSACTIONS.md #19).

## Design

### Where a client waits

- BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BLMPOP/BZPOPMIN/BZPOPMAX/BZMPOP take an element at once
  if there is one. Otherwise the client waits until somebody brings one, or until its
  timeout elapses [redis-blocking-commands-exist-and-block].
- **It waits at the shard of the key**, wherever its own connection is. For every key
  that somebody waits for, this shard keeps a line, first come first served
  [redis-blocking-fifo-wakeup-fairness]. If the keys of a command are on several shards,
  the client waits at each of them. BLMOVE waits for its source only.
- A line is for a key in one database, and for one type. Who waits for a list is not
  concerned with a sorted set of that name. It keeps its place until the key is a list.
- **While a client waits, the server only keeps a copy of its command**, and nothing else
  of what has come in with it. At each shard it has one place in the line of a key, however
  often the command names that key.
- **No element slips through** between the look at the keys and the wait. If all keys are
  on one shard, that shard does both in one step, on its own account or because of one
  message (`ShardWork::Wait`). If they are on several, the command runs like a transaction
  across shards (TRANSACTIONS.md): it locks the keys everywhere, takes an element from the
  first key that has one, or else gets in line on all the shards before it lets go.
- The connection itself waits for the reply, its timer, its socket, and for somebody who
  ends the wait. It does not look at anything again and again in the meantime.

### Who is served, and when

- **The store tells the shard that a key has appeared**: a list or a sorted set where there
  was none (`ironcache_store::ready`). So it does not matter which command has brought it:
  a push, but also RENAME, COPY, MOVE, RESTORE, SORT with STORE, ZUNIONSTORE, or SWAPDB. The
  shard only listens while somebody waits there.
- **As soon as the command is over, the shard serves the lines** of the keys that have
  appeared. After a transaction it does so when the whole transaction is over, so a client
  never gets something that the transaction takes back. That comes before anything else the
  shard does, also before the next command in the same pipeline. So whoever waits longest is
  served first, and nobody who comes later can take the element from under a client that
  waits.
- **The shard runs the command of the client itself** and sends the finished reply to the
  connection. A client that was only woken would have to come back and might find nothing.
- What may have changed in the meantime is checked again, as if the command had just come in:
  the rights of the user (`-NOPERM`, or the connection is closed if the user is gone),
  `min-replicas-to-write`, and for a move the memory limit. While `CLIENT PAUSE` is in force
  nobody is served.
- If a transaction has locked the key, the line stands still until it is over. Nobody is
  passed over.
- An element that is moved can end up where the next client waits. Then that line is served
  too, and so on.

### One reply for each client

- Two shards can have something for the same client at the same moment, and just then its
  time may be up. All sides share one atomic state of the client: it waits, it is taken, or
  it is over. A shard has to take the client before it takes an element, and only one of them
  can.
- If the time is up, or the client is killed, while a shard has it, the connection waits for
  that shard. What was taken for the client is sent to it.
- Once it has its answer, the client gives up its places on the other shards. It does that
  before the reply is written, which can take its time.
- An element is lost if its client goes away after the server has taken it and before the
  reply has arrived. That is the same in Redis.

### BLMOVE from one shard to another

- If somebody brings an element for a BLMOVE whose destination is on another shard, the shard
  of the source runs the move, like an LMOVE between shards: with locks on both lists
  (COORDINATOR.md, "Commands with several keys"). It begins right away and has the lock on
  the source before anybody else gets to run.
- If the destination is locked at that moment, the move has to let go of the source and wait for
  its turn, so that no two wait for each other. Somebody else can take the element then. In that
  case the client goes on waiting, in its old place.

### Timeouts

- The connection has a timer of its own runtime for the timeout. If nothing has come by
  then, the reply is a null array. A timeout of 0 means block forever
  [redis-blpop-timeout-double-zero-forever], so there is no timer. Timeouts are a decimal
  number of seconds. They are rounded up to whole milliseconds, so that a very short one
  does not turn into 0.

### WAIT and XREAD BLOCK

- WAIT is satisfied by replication-ack progress rather than by a key: it returns once the
  requested number of replicas acknowledge prior writes, or when its timeout elapses. WAIT
  does not make the system strongly consistent overall
  [redis-wait-not-strongly-consistent], so it is a bounded-acknowledgement wait,
  not a linearizability guarantee. Its connection does not stand in any line. It is told when a
  replica has got something, and when the node becomes a replica itself, which ends the wait with an error
  ([REPLICATION.md](REPLICATION.md), "How far a replica is").
- XREAD BLOCK is not built, since there are no streams (NON_GOALS.md). It would park a
  stream reader until new entries arrive past the requested id; the special `$` id means
  deliver only entries added after the call blocks
  [redis-xread-block-semantics-dollar-id]. A stream would be one more type that lines can be
  for.

### No blocking inside MULTI/EXEC

- Inside a transaction a blocking command does not block: when a key has nothing
  available the command behaves as its non-blocking form and returns immediately
  (a null/empty reply) rather than parking the EXEC
  [redis-blocking-noop-inside-multi-exec]. Blocking inside EXEC would stall the
  atomic apply and the owning core.

### While a client waits

- The connection goes on reading, so it notices when the client closes it. What
  the client sends in the meantime runs after the wait, and may take as much memory as other
  unread input (`query-buffer-limit`).
- What others have for the client is sent right away: invalidations if it tracks keys, and
  messages if it is subscribed to something with RESP3.
- `CLIENT UNBLOCK` ends the wait as if its time was up, or with an error
  (ADMIN_COMMANDS.md). The commands behind it go on.
- `CLIENT KILL`, the end of the user, and the stop of the server reach the connection at once.
  It is closed, and gives up its places. So a waiting client neither leaks a slot of `maxclients`
  (ADMISSION.md #137) nor holds up a stop (SHUTDOWN.md).
- The idle `timeout` does not count for it (CONNECTION_LIFECYCLE.md).
- `blocked_clients` in INFO counts the clients of all shards that wait (METRICS.md).
- When its slot moves to another node, the client gets `-MOVED`, as in Redis (REPLICATION.md). If
  an element comes at that very moment, the new node has it, too. So before the old one hands out
  anything, it looks once more whether the slot is still its own.

### Differences from Redis

Redis looks at all keys of a client again when it serves it, in the order of the command. Here
every shard looks at its own keys only. If the keys are on several shards, a client can notice
that:

- If one transaction brings something to two of them, the client may get either.
- If an earlier key has become something else in the meantime, the client is served from the
  other one. In Redis it gets `-WRONGTYPE`.

And wherever the keys are:

- A list that takes the place of something else (`SORT ... STORE` over a string) has appeared.
  Redis only notices a list where there was nothing.
- A timeout that is negative is an error, however small it is. In Redis `-0.0001` is rounded
  to 0, which means forever.

## Acceptance and test hooks

- Wherever the clients and the keys are, the same clients get the same elements as on a server with
  one shard, and as in a real Redis, in made-up sequences of all these commands
  (`waiting_clients.rs`, `differential.rs`).
- Two blocked clients are served oldest-first
  [redis-blocking-fifo-wakeup-fairness][redis-blocking-commands-exist-and-block], and whatever
  brings an element serves them (`waiting_clients.rs`).
- Every element is taken exactly once, with many clients on many keys and shards
  (`waiting_clients.rs`).
- BLPOP with timeout 0 blocks indefinitely until data or disconnect; a non-zero
  timeout returns null [redis-blpop-timeout-double-zero-forever] (`blocking.rs`).
- BLPOP inside MULTI/EXEC returns immediately as non-blocking instead of parking
  the EXEC [redis-blocking-noop-inside-multi-exec] (`coordinator_txn.rs`).
- A client that is killed, whose user is gone, or that closes its connection gives up its places,
  and what comes then stays where it is (`waiting_clients.rs`, `acl.rs`).

## References

- ADR-0002, ADR-0033; issues #29, #19, #137, #140, #15, #86, #8, #1;
  specs COORDINATOR.md, ADMISSION.md, TRANSACTIONS.md, CONNECTION_LIFECYCLE.md,
  PROTOCOL.md, OBSERVABILITY.md.
- Claims: [redis-blocking-commands-exist-and-block],
  [redis-blocking-fifo-wakeup-fairness], [redis-blocking-noop-inside-multi-exec],
  [redis-blpop-timeout-double-zero-forever], [redis-xread-block-semantics-dollar-id],
  [redis-wait-not-strongly-consistent].

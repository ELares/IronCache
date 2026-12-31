# Design: MULTI/EXEC/DISCARD/WATCH with optimistic locking and no rollback

Issue: #19. Decisions: ADR-0010 (transaction and scripting surface scope, applied
not re-decided), ADR-0033 (key locks for transactions over several shards), ADR-0002
(shared-nothing thread-per-core). Related: #29/COORDINATOR.md (cross-shard execution
path), #130/BLOCKING_COMMANDS.md (no-block-inside-EXEC), #137/ADMISSION.md
(per-connection buffer accounting), #15/PROTOCOL.md (connection state machine).

## Goal and scope

Redis transactions are not transactions in the rollback sense: MULTI opens a queue,
each staged command replies +QUEUED, and EXEC applies the batch atomically against
the keyspace with no interleaving; there is no rollback, and WATCH adds optimistic
concurrency so a watched key changed before EXEC aborts the batch [multi-exec-no-rollback].
This spec reproduces that surface exactly, including its sharp edges, on the
shared-nothing model. ADR-0010 already pinned that the surface is MULTI/EXEC/DISCARD/
WATCH with no Lua/Functions; this spec applies that decision and does not re-decide
it. Out of scope: Lua scripting (Tier 4 non-goal, ADR-0010) and the coordinator
mechanics themselves (COORDINATOR.md #29).

## Design

### Queue then apply

- MULTI marks the connection in transaction state; each subsequent command is
  validated for arity and name and, if valid, staged on a per-connection queue with
  a +QUEUED reply rather than executed [multi-exec-no-rollback]. EXEC applies the
  staged batch as one atomic unit with no interleaving from other connections; the
  late apply keeps the queue cheap and holds no keys until commit. DISCARD drops
  the queue and leaves transaction state without applying anything.
- A command that is refused at queue time, for whatever reason (PROTOCOL.md, "What can
  refuse a command": unknown command, wrong arity, no right to it, ...), marks the
  transaction dirty; EXEC then refuses the whole batch with an error and applies
  nothing, faithful to Redis. This is distinct from a runtime error below.
- For the statistics a queued command is a command like any other from the moment on
  that it runs: `INFO commandstats` has its own time and its own error, the slow log
  its own entry, and `HOTKEYS` what its keys have cost. If it never runs it counts
  nowhere. EXEC is one more call, with the time of the whole transaction, but it is not
  in the slow log, which is to say what was slow. All of this is as in Redis.

### No rollback on runtime errors

- Errors discovered while EXEC runs a queued command (for example a type error
  against an existing key) do not unwind prior commands: EXEC runs the remaining
  queued commands and returns an array of per-command replies, some of which may be
  errors [multi-exec-no-rollback]. IronCache keeps no undo log; this is the
  deliberate Redis contract clients depend on, and the cost of true rollback (an
  undo log plus broken compatibility) is rejected.

### WATCH optimistic locking via per-key dirty-CAS

- WATCH records, for each watched key, a version stamp owned by the key's shard
  (ADR-0002): any write that modifies the key bumps its version. At EXEC the
  owning shards compare the recorded stamps; if any watched key's version moved,
  EXEC aborts and returns a null reply, leaving the keyspace untouched
  [multi-exec-no-rollback]. Versioning is O(watched keys), avoiding the O(db) cost
  of snapshotting the keyspace at WATCH. WATCH tracking is shard-local on the
  owning core (ADR-0010 consequence); DISCARD and a completed EXEC both clear all
  watches, matching Redis unwatch timing. WATCH of a key on another shard asks that
  shard to take the stamp, and the end of the watch is reported to it as well.
- A client watches a key once. To name it again changes nothing, in the same WATCH or in a
  later one: the first stamp is the oldest one, so it is the one that counts.

### Three ways to run EXEC

A client cannot tell which shard a key is on, so the keys of a transaction may be on any of
them. `EXEC` takes the cheapest way that is enough:

1. **Everything is on the connection's own shard.** The commands run there one after the
   other. The shard does nothing else in the meantime, so no lock is needed (ADR-0010's fast
   path).
2. **Everything is on one other shard.** That shard gets the commands and the watched keys in
   one message, and does the same.
3. **Anything else.** The transaction locks what it touches, runs its commands on the shards
   they belong to, and lets go. The rest of this section is about this case.

### Transactions across shards

- **What is locked.** Every key that a command names or that the client watches, on the shard
  that owns it, for reading or for writing. A command that touches keys it does not name
  (`FLUSHALL`, `KEYS`, `SORT` with `BY` or `GET`) locks whole shards.
- **For how long.** From before the first command until after the last one, on all shards
  (strict two-phase locking). So no other transaction, and no command about keys of one shard,
  sees half of it. The watched keys are checked when all locks are taken, and before anything
  runs.
- **Who waits.** Other transactions that need the same keys, and ordinary commands that do.
  They wait in one line, first come first served. The shard goes on serving everybody else:
  what has to wait does so in a task of its own. The reply to `CLIENT PAUSE` waits for those who
  are in line, so nothing changes after it. A live upgrade gets in line too, and refuses the
  writes behind it with `LOADING`. So does a node of a cluster that gives its place or some of its
  slots to another one (REPLICATION.md), and it sends whoever is behind it there. That is why a
  command that had to wait looks once more at which node has the slot of its key.
- **What it costs others.** While no transaction holds locks on a shard, an ordinary command
  reads one thread-local number to find that out. It does not look at its keys.
- **Why nobody waits forever.** On one shard, a transaction joins the lines for all its locks
  in one step, so it only waits for those who came before it. Across shards, it first asks all
  of them at once, and one where a lock is taken says so right away. Then the transaction lets
  go of everything and asks again, one shard after the other in ascending order, and waits at
  each. Whoever waits for shard 5 holds locks on shards below 5 only, so there is no circle.
- **How the commands run.** Those that stay on one shard are collected. They are sent, to all
  shards at the same time, when a command comes along that needs several shards (`MGET`,
  `SUNION`) or that is not about keys (`SELECT`, `PUBLISH`), and at the end. So a transaction of
  single-key commands takes two round trips, one for the locks and one for the commands. The
  replies are in the order of the commands.

A single command that needs all this, like `RENAME` with its keys on two shards, takes the same
way without a `MULTI` (COORDINATOR.md, "Commands with several keys").

### When EXEC refuses

- A command that was refused when it was queued: `EXECABORT`, and nothing runs. This includes
  the replies of a cluster (`MOVED`), of a server that is short of replicas (`NOREPLICAS`), and
  of one that takes no writes at the moment (`LOADING`).
- The same reasons are checked again at `EXEC`. If the slot of a key has moved, the reply is
  the `MOVED` or `ASK` a single command would get. For the others it is
  `EXECABORT Transaction discarded because of: ` and the reason. Every shard has to agree before
  the first command runs, so nothing is left half done.
- Over the memory limit, a transaction with a command that adds data (`OOM`), as in Redis. The
  shards that it adds data to first evict what the policy lets them. Once it runs it is not
  refused any more, however much it adds.
- A shard that does not answer, which happens only while the server shuts down, refuses too.
- An `EXEC` that is refused itself (`EXEC now` has a word too many) gets `EXECABORT Transaction
  discarded because of: ` and the reason, too, and the transaction is over.
- The rights of the user are checked again as well. A command they no longer allow gets
  `NOPERM` as its reply, and the others run.

### The replies

- Once the first command has run, nothing can be refused or taken back. So the client gets nothing
  before all of them have run. Until then each shard keeps the replies to its commands, in the form
  in which the client gets them. (A `HELLO` in the transaction can change the form of those after
  it.)
- Together they may take as much memory as `output-buffer-limit` allows, on all shards. If there is
  more, the rest is not kept, but the commands run all the same. Then the connection is closed
  without a reply, as in Redis: an error would mean that nothing has happened.
- After that they go out in portions of 256 KiB, like the replies to a pipeline (HARDENING.md), and
  what is on its way is not kept any longer. So they are in memory only once, however long they are.
  Still they are one reply. The next command of the client waits until all of it has gone out, and so
  do the messages of the channels that it listens to.

### What atomicity does not cover

- Outside of a `MULTI`, a command that only reads, or for which every key is a matter of its own,
  runs on each shard on its own, at slightly different moments (COORDINATOR.md, "MGET/MSET
  atomicity"). `MGET`, `EXISTS`, `SUNION`, `KEYS`, `DBSIZE` and the like can see one shard as it
  was before a transaction and another as it is after it. `MSET`, `DEL` or `FLUSHALL` can come
  before the transaction on one shard and after it on another. In a `MULTI` of its own, the same
  command takes its turn on all the shards at once.
- Every shard writes its own part of a snapshot and has its own replication stream, and neither
  says where a transaction begins or ends. A crash, a failover or a snapshot at the very moment
  that a transaction runs can keep a part of it. The save at a graceful stop does not: it waits
  for the transactions that have begun (SHUTDOWN.md).
- Time goes on. A key can expire while a transaction has it locked, also a watched one, after it
  was checked. Eviction may take a locked key too.

### Limits on the queue

- The queued commands of a connection may take as much memory as its unread input
  (`query-buffer-limit`). The command that goes over it gets an error, and `EXEC` refuses the
  transaction.
- A command is gone as soon as it has run, so what a transaction writes is not in the queue and in the
  store at the same time. Only the slow log and `HOTKEYS` can still ask for it, until the end of the
  transaction.
- Commands that arrive in one flush are queued in order, so a pipelined `MULTI ... EXEC` is the
  same as one sent step by step.
- `SAVE` and `SHUTDOWN` cannot be queued, as in Redis. The `SUBSCRIBE` family cannot either,
  unlike in Redis: its replies are not a part of the reply to `EXEC`. In raft mode it is the same
  with the `CLUSTER` commands that change the cluster. They wait until the nodes have agreed, or
  until a slot has arrived, and nobody could get at the keys of the transaction until then.

## Open questions

- WATCH version granularity: a per-key counter vs a per-shard epoch (precision vs
  memory per key).
- Marks in the snapshots and replication streams, so that they never hold a part of a
  transaction.

## Acceptance and test hooks

- EXEC applies queued commands atomically with no interleaving from other
  connections, wherever the keys are (`tests/coordinator_txn.rs`).
- A dirtied WATCH makes EXEC return null and leaves the keyspace untouched
  [multi-exec-no-rollback] (a dirty-CAS abort test).
- Queue-time command errors abort the whole batch; runtime errors at EXEC do not
  unwind prior commands and EXEC returns the per-command reply array
  [multi-exec-no-rollback] (a no-rollback test).
- The lock table never grants two locks that exclude each other, forgets nobody who
  waits, and agrees with a simple model over random sequences (`locks_tests.rs`).
- A transaction with a shard that takes no writes applies nothing (`serve_tests.rs`).
- A queue past its limit makes EXEC error; a pipelined MULTI ... EXEC applies as one unit.
- A command has the same reply as on its own, wherever it runs and whatever protocol the client has
  (`tests/coordinator_txn.rs`). If there are more replies than `output-buffer-limit` allows, all
  commands have run, and the connection is closed (`tests/conn_limits.rs`). What the client has got of
  a long reply takes no memory any more, and nothing comes in between (`tests/pipelines.rs`).
- While it runs, a transaction keeps no more replies than that, and none of the values that it writes is
  in memory twice. Nothing is left of it when it is over (`tests/transaction_memory.rs`).

## References

- ADR-0010, ADR-0033, ADR-0002; issues #29, #109, #130, #137, #15, #97, #1;
  specs COORDINATOR.md, BLOCKING_COMMANDS.md, ADMISSION.md, PROTOCOL.md.
- Claims: [multi-exec-no-rollback].

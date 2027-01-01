# ADR-0037: A replica gets what has changed, not a log of writes

Status: Accepted
Issue: #77

## Context

ADR-0026 says that replicas are copied asynchronously, and ADR-0036 that a replica
copies a whole node. This record is about what the primary sends them.

Redis sends every write to its replicas, as one stream of bytes with an id and an
offset. A ring buffer holds the end of this stream, 1 MB of it by default
[redis-repl-backlog-size-default], so that a replica that was away for a moment can
go on where it was. A second id makes that possible across one failover
[redis-psync2-secondary-replid]. The first design for IronCache took this over, with
a ring that grows with the load and goes to disk. What was built of it was a ring in
memory for the last 65,536 changes of each shard, with files for older ones as an option.
Every change had the whole new value of its key in it. There were these problems:

- **A log is as long as the writes are many**, and a cache overwrites its keys all the
  time. A counter that goes up a thousand times is a thousand entries, although only
  the last one matters.
- **A log has to end somewhere.** Whoever falls behind further than that starts from
  scratch. While the first copy is made, the log goes on. If it does not reach back to
  the beginning of the copy when that is over, everything starts again, and on a busy
  server with much data that never ends.
- **There is no single order of writes.** Each shard has its own data and its own
  thread (ADR-0002). One stream for a node would need a place where all shards put
  their writes in line. With a stream for each shard, one id and one offset do not say
  how far a replica is, and the two nodes can have different numbers of shards.

## Decision

**The store remembers, for each shard that copies from it, which keys have changed
since that one last had everything. It remembers their names, and what is at a key is
looked up when it is sent.**

- Each shard of a replica has a connection to every shard of the primary that has keys
  for it. With `g` as the greatest common divisor of the two numbers of shards, these
  are the ones whose number leaves the same remainder when it is divided by `g`.
- What is sent forms units. At the end of a unit the replica has what the shard of the
  primary had at one moment, and it applies a unit as a whole. There is one unit on its
  way at a time.
- The first copy is made from the tables of the store, which a thread reads while the
  shard goes on (the way in which snapshots are made, #60). Names of changed keys come
  after the last table.
- Every shard counts its changes, and a replica confirms the number up to which it has
  everything. `WAIT`, `INFO`, `min-replicas-to-write` and failovers go by what a replica
  has confirmed, never by what was sent.
- When a connection breaks, the shard goes on remembering the names for five minutes, so
  that the other one gets what it has missed when it comes back.

## Rejected Alternatives

- **A log of commands in a ring buffer, as in Redis.** Besides the problems above, the
  replica has to run every command again. It does not say how often a value was
  replaced, so it costs the most when it is needed the least.
- **The same with a ring that goes to disk.** That moves the end of the log further
  away. The log gets longer, the replica has even more to catch up with, and a server
  whose disk is slow or full gets a new way to fail.
- **A log of changed keys with their new values.** This is what there was. It costs the
  whole value for every write, also if somebody writes to the same large value again and
  again.
- **The protocol between Redis nodes (PSYNC),** so that a Redis server could be a
  replica. It needs the log of commands, one order for all shards, and a file in the
  format of Redis for the first copy. `INFO` and `WAIT` are what clients and tools use,
  and they work as in Redis.
- **One connection between two nodes.** A thread in the middle would have to collect
  what all shards send. A slow shard on one side would hold up all of them.
- **A file with a snapshot first.** It needs disk space and time, and Redis has reasons
  not to load what comes directly into memory by default
  [redis-repl-diskless-load-default-disabled]: two copies in memory, or none if the
  connection breaks. Here a replica gives up its old copy at the beginning, as Redis
  does with a file, but its last snapshot stays on its disk until the new copy is
  complete.
- **To drop replicas when the server is busy** [keydb-fastsync-overload]. A replica that
  gets its data later only makes the list of names longer. So the primary makes a pause
  after each unit that is ten times as long as its clients had to wait for it, up to 100
  ms.

## Consequences

- A slow replica cannot use up the memory of its primary. If the names of the changed
  keys of a shard take more than an eighth of the memory that it uses (at least 1 MB, at
  most 64 MB), a database is sent from scratch instead.
- A first copy ends, however much is written meanwhile.
- `offset` in `INFO` counts changes and not bytes. Tools that compare the offsets of two
  nodes still work.
- A replica skips values that were there for a moment only. Nobody can tell, except that
  there are no keyspace events for such changes on a replica.
- A large value is sent as a whole whenever something in it has changed. That is at most
  once in each unit, but with lists or sets of many megabytes it is a lot. Sending only
  the changed parts of large collections is planned.
- After a failover, the other replicas and the old primary copy everything from the new
  primary, because its count of changes has nothing to do with theirs. Redis can avoid
  that. It is planned for the case in which the old primary is there again, or a replica
  had everything.
- Redis cannot be a replica of IronCache, or the other way round. ADR-0026 says that
  tools for the replication of Redis work unchanged. That is true for `INFO`, `WAIT` and
  the `CLUSTER` commands, but not for tools that connect as a replica.

## Amendment (2026-12-30): after a failover

The other replicas do not copy everything any more (ADR-0049). The old primary still does.

## Amendment (2026-12-31): a few elements of a large collection

**If a command changes a few elements of a large hash, set or sorted set, the store also remembers their names, and
only these elements are sent, with what they are now.** One changed field in a hash with a million of them used to cost
55 MB on the network, and other clients of the shard waited for 50 ms. Now it is less than 1 KB, and nobody notices.

- **Large** is a collection that takes 1 KB of memory or more. That was measured with one random change after the other:
  in a hash with 32 fields (1.6 KB), remembering names saves the primary 2 % of its instructions, and with 16
  fields (870 bytes) it costs 1 % more. For sets and sorted sets the limit is at about the same place. The replica and the
  network are better off with any size.
- **All of it is sent** if more than a quarter of the elements have changed since the last unit, because it would cost more
  to look them up one by one. If a hash is written to so fast that this is so every time, there is nothing to gain, and the
  primary has more to do than before, since it finds that out anew for each unit (5 and 8 % in two measurements).
- **The replica has to have the rest as the primary has it.** With a name of a key it does not matter what the replica has
  there, and that is why so little can go wrong with it. With names of elements it does. So names of elements are only kept
  for somebody who has got the key in the same session. After a failover or a restart, whole keys are sent (ADR-0049).
  If nothing else can have changed meanwhile, the replica also hears how many elements there are, and gets all of them if
  it has another number.

Rejected:

- **To send the commands**, for large collections only. It is less for a command like `ZREMRANGEBYSCORE`, but it needs
  every command in the right order and with the same clock, and a second way for random ones such as `SPOP`. A
  counter in a hash that goes up a thousand times would be sent a thousand times again.
- **To let each command say what it has changed.** There are thirty of them, and one that forgets something would make a
  replica wrong without a word. Now they all go through the same wrapper around the collection.
- **Lists in the same way.** An element of a list has no name. What can be counted is how many were added and removed at
  the two ends. That comes later. Until then, a list is sent as a whole.

## Amendment (2026-12-31): the two ends of a large list

**Of a large list, the replica gets what is new at its two ends, and hears how much has gone from them.** A queue with a
million elements and 100 changes per second used to cost 226 MB per second on the network. Now it is less than 0.1.

- **The store counts** how many elements next to each other are still there, and how many have gone and come on both sides
  of them. That takes the same few bytes for any number of changes.
- **If an element in the middle changes**, everything in front of it counts as new, or everything behind it, whichever is
  less. With 100 of them per second, anywhere in a list with 100,000 elements, a third less is sent than before (91 MB per
  second instead of 140). That is still a lot. But mostly lists are queues, or they are cut off at some length, and both
  only change at their ends.
- **It may only be applied once**, unlike names. So the replica first compares how many elements the list had before, and
  after a broken connection the list is sent as a whole.
- **Large** means the same as above. The primary already has less to do from about 500 bytes on, and the replica always
  has. But one limit for all collections is simpler.
- What is sent is now always as it was at the moment when its name was taken from the list of changes: a key that has
  changed again by then waits for the next round. So the replica always hears how many elements there are, also in a hash,
  a set or a sorted set.

Rejected:

- **To write down the places of elements**, as if they were names. It would help somebody who uses a long list like an
  array. But each push to the front moves all places, so they would have to be counted from something that stays. That
  can still be added if somebody needs it.
- **To cut a list into numbered pieces** and to send those that have changed. Then a list would need another form in
  memory, or a second structure next to it, which every command would have to keep up to date.

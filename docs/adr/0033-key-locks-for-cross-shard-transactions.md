# ADR-0033: Transactions over several shards lock their keys

Status: Accepted
Issue: #30

## Context

ADR-0010 settled what a transaction offers, and that one with keys on several
shards runs "in txid order through the coordinator", which is VLL
[dragonfly-vll-citation]. That part was never built. A transaction was refused
unless all its keys were on the shard of the client's connection.

A client cannot see which shard a key is on, nor which one its connection is on, and
a common hash tag for the keys does not help with the second. With the default of one
shard per CPU core most transactions failed: with 8 shards 176 of 200 did, although
each of them used one key only. Client libraries that send a pipeline as a transaction
by default, such as redis-py, failed just as often.

What `EXEC` needs is that nobody sees or changes the keys of a transaction from its
first command until after its last, on any shard. It must not slow down commands that
have nothing to do with a transaction, and a shard must never stand still while
it waits for another one (ADR-0002).

## Decision

A transaction whose keys are all on one shard runs there in one go, as ADR-0010 says.
Any other **locks its keys** on each shard for as long as it runs, for reading or for
writing (strict two-phase locking).

- Each shard has a table of the locks on its own keys, which only its own thread
  touches. A second kind of lock covers the whole shard, for commands like `FLUSHALL`.
- Requests for a lock wait in one line, first come first served, and join the lines
  for all their keys in one step.
- A transaction asks all its shards at once. A shard where a lock is taken says so
  right away. The transaction then lets go of everything, and asks one shard after
  the other, in ascending order, waiting at each.
- An ordinary command only looks at the locks while there are any. If its key is
  locked, it waits in the same line, in a task of its own.

TRANSACTIONS.md has the details. The surface stays as ADR-0010 set it.

## Rejected Alternatives

- **VLL**, as ADR-0010 planned: each transaction takes a number from a counter that
  all cores share, and every shard runs transactions in the order of the numbers. Two
  transactions that ask two shards at the same time can arrive in a different order at
  each, so a shard has to find out, refuse, and have the transaction start over with a
  new number. Ordinary commands have to look at the locks here as well. It takes as many
  messages as the decision above, and adds a counter and an order that all shards have to
  keep.
- **Holding up all shards** while such a transaction runs. This is much simpler, but each
  transaction would cost every client of the server two round trips between cores.
- **Running the commands shard by shard without locks**, like `MSET`. Other clients would
  see half of a transaction, and `WATCH` would not protect anything.
- **Refusing them, as before.** Rejected on Compatible: clients have no way to know which
  transactions will work.

## Consequences

- Transactions and `WATCH` work with any keys of a node. In cluster mode the node has to
  own the slots of them all.
- Transactions that want the same keys at the same time wait for each other. A key that
  many clients change in transactions with keys on other shards becomes a bottleneck.
- Measured on one Apple M1 Pro over loopback, with an optimised build. Each transaction
  has two `INCR`, and 4 clients send them one at a time:

  | keys | 1 shard | 4 shards | 8 shards |
  | --- | --- | --- | --- |
  | both on one shard, median | 72 us | 92 us | 93 us |
  | two random keys, median | | 124 us | 141 us |
  | always the same two keys, median | | 247 us | 270 us |
  | the same two keys, 32 clients, median | | 2.0 ms | 2.2 ms |

  Plain `GET` and `SET` cost the server as much CPU time as before.
- The locks are in memory only. A crash, a failover or a snapshot while a transaction runs
  can keep a part of it, because every shard has its own snapshot file and its own
  replication stream (TRANSACTIONS.md, "What atomicity does not cover").
- Commands that change keys on several shards and are not atomic yet, or are refused
  (`RENAME`, `COPY`, `LMPOP`, `SMOVE`), can use the same locks.

## Amendment (2026-12-24): commands outside of a transaction

They do now. A single command that writes to one shard what it has read on another runs like
a transaction with one command. So `RENAME`, `COPY`, `LMPOP` and the others work with any keys
of a node, and nobody sees them half done. Commands that only read, and those for which every
key is a matter of its own (`MGET`, `MSET`, `DEL`), take no locks (COORDINATOR.md, "Commands
with several keys").

# Design: CLIENT TRACKING (each shard tracks its own keys, a mailbox for each client)

Issue: #21. Decisions: ADR-0002 (shared-nothing; a change on any shard must reach every client that
keeps a copy), ADR-0019 (RESP3-first reply shaping, RESP2 fallback). Related: SERVER_PUSH.md (#20,
the frames, and when they go out), PROTOCOL.md (#15, HELLO), COORDINATOR.md (#107, messages between
shards), TRANSACTIONS.md (#19), EVICTION.md, EXPIRATION.md.

## Goal and scope

With client-side caching, a client keeps copies of what it has read, and the server tells it when a
copy may be out of date. That moves the hottest reads off the server. All of it stands on one
promise: **nobody goes on with an old value without having been told**. A message too many only costs
another read, so in doubt there is one. This document is about how a client is tracked, who
remembers what, and who hears of what, and when. What the frames look like is in SERVER_PUSH.md.

## Design

### How a client is tracked

- `CLIENT TRACKING ON|OFF [REDIRECT id] [PREFIX p ...] [BCAST] [OPTIN] [OPTOUT] [NOLOOP]`,
  `CLIENT CACHING YES|NO`, `CLIENT TRACKINGINFO` and `CLIENT GETREDIR` do what they do in Redis 7.4
  [client-tracking-options]: which options go together, which changes are refused, what a second `ON`
  keeps, and how long a `CACHING` counts (for the next command, or the next transaction).
- In the default mode the server remembers which keys the client has read. When one of them changes,
  the client hears of it once, and has to read the key again to hear of the next change.
- With `BCAST` it only remembers what the client's keys begin with (`PREFIX`), and the client hears of
  every change to such a key. That costs next to no memory, however many keys there are.
- With RESP3 the messages come on the same connection [resp3-opt-in-via-hello]. A client without it
  names another connection that gets them (`REDIRECT`): as a push if that one has RESP3, or else, if
  it is subscribed to anything, as a message of the channel `__redis__:invalidate`
  [resp2-invalidation-channel]. If that connection is gone, a client with RESP3 is told so.

### Each shard tracks its own keys

- Each shard has a table (`ironcache-server/src/tracking.rs`): which of its keys have been read by
  whom since they last changed, who listens for what, and how each client is tracked. There is none
  as long as no client has its keys tracked. This replaces the earlier plan of one table for the
  node, which every read of a tracked client and every write would have had to get at (ADR-0002).
- When a client changes how it is tracked, or is gone, its connection tells all shards. The client
  gets its reply after all of them know. Inside a transaction they know before its next command runs.
- What a shard does for a client carries the number of that client, and whether what it reads counts
  (`OnBehalf`). The shard remembers a key in one go with reading it, so no change can get in between.
- The store tells what changes (`ironcache-storage/src/changes.rs`), at the few places that every
  change passes. So it does not matter what causes it: a command, a transaction, a client that has
  waited for an element, a deadline, eviction, replication, or a slot that arrives. Nor can a new
  command forget to tell.

### From the change to the client

- Each connection has a mailbox (`ironcache-observe/src/clients.rs`). It is the one thing that shards
  share here, behind a lock that is held for as long as it takes to add a message.
- The shard that changes a key puts the message into the mailbox of everybody concerned, in one go
  with the change, and so before the reply to the change goes out. The connection sends what is in the
  mailbox before the reply to the next command of its client, or at once if it has nothing else to
  do. So whoever knows that a change is done can rely on it: a client that asks anything now hears of
  the change before it gets its answer.
- A message never overtakes a reply: the one about a key comes after the reply that the copy was made
  from, and the one about a client's own change comes after the reply to the command, or to the
  `EXEC`.
- If a client does not read what it is sent, its mailbox fills up. At 4 MiB, one message takes the
  place of all: forget everything. Nobody waits for that client, and it is not disconnected.

### What counts

- **As read** counts each key that is named by a command that does not write, whether the key is there
  or not, and even if it is of the wrong type: `GET`, `MGET`, `EXISTS`, `TTL`, `SINTER` and so on, also
  in a transaction. What a writing command reads on the way does not (`SMOVE`, `SORT`, `GETEX`), nor
  does `WATCH`, nor what `KEYS` and `SCAN` find, nor the keys that a pattern of `SORT_RO` leads to.
- **As a change** counts what counts for `WATCH`, and that a key expires or is evicted. Only the name
  of a key matters, not its database.
- `FLUSHALL`, `FLUSHDB`, `SWAPDB`, and a replica that takes a new copy of all data from its primary
  tell every client with tracking to forget everything.

### When another node gets the keys

In a cluster, a node only hears of changes to its own keys. So its clients have to forget their copies before
another node can change anything (`crates/ironcache/src/replication/copies.rs`). After that, a client only hears
from the new node what happens to a key.

- Before a slot moves, and before a primary hands over its place to a replica, the node holds up all commands
  for a moment (REPLICATION.md). It does nothing with these keys any more from then on, so nobody can get
  another copy. That is when everybody is told who has read a key in one of these slots. A client with `BCAST`
  may have a copy of anything, so it has to forget everything.
- A primary that is cut off from the others can't hear that a replica has its place. When it stops answering
  commands about its keys, it tells its clients to forget everything. No replica takes the place that early.
- The rest is only told when it has happened, within about two tenths of a second: the slots of a replica's
  primary have moved, somebody has taken a slot away with `CLUSTER DELSLOTS`, or a node has become a replica of
  another one without being asked.
- To find the keys of some slots, a shard has to go through its whole table. The clients have to wait meanwhile.
  With 100,000 keys, that was about 15 milliseconds in a test. If there are more, everybody has to forget
  everything instead.

A replica hears of a change when it gets it from its primary, and so do its clients.

### Limits

- `tracking-table-max-keys` (1,000,000, 0 for no limit) is how many keys the node remembers in the
  default mode. Each shard may remember an equal part of that. If there is one too many, the shard
  forgets another one, and tells those who have read it that it has changed. It takes the keys in
  turn, and never the one that has only just been read.
- There is no limit in bytes. The table counts as part of the memory of the process, so `maxmemory`
  makes room for it like for everything else (EVICTION.md).
- `INFO` shows `tracking_clients`, `tracking_total_keys`, `tracking_total_items` (a key counts once
  for each of its readers) and `tracking_total_prefixes`. The numbers of keys and items are those of
  up to 100 ms ago.

### Differences from Redis 7.4

- `SWAPDB` is told. Redis tells nobody, and clients take what they have read in one database for what
  is in the other one now.
- A client with `NOLOOP` hears of a key that has expired or been evicted, even if it was its own
  command that came across it. In the default mode Redis leaves it with the old value.
- After a `FLUSHALL`, `FLUSHDB` or `SWAPDB` a client can hear up to once from each shard that it has
  to forget everything.
- With `BCAST`, keys that begin with different prefixes can come in one message, and what a client
  with `NOLOOP` has not changed alone is told: somebody else pushes an element, and the client that
  waits for it takes it.
- If several prefixes overlap, the error can name another pair of them.
- A field of a hash whose time is up is told when a command that writes uses the hash the next time.
  Redis has a background task that removes such fields. (Commands that read do not show the field any
  more, so only a copy that was made earlier is concerned.)

### Costs

- Without any client that has its keys tracked, a change looks at one pointer of its shard, and a
  command at whether its client has tracking on.
- For a client that has, each read looks up its keys in the table, and a message to another shard gets
  a small envelope. With `BCAST` clients, each change looks up the beginning of the key once for each
  length that prefixes have.

## Acceptance and test hooks

- `crates/ironcache/tests/common/tracking.rs` lists what counts as read and as a change, and what
  clients with different options hear, step by step. `client_tracking.rs` checks it with one shard and
  with several, for clients on each of them, and `differential.rs` with a real Redis.
- The comparisons with made-up commands (`spanning_commands.rs`, `differential.rs`) also compare which
  keys clients hear of, in both modes.
- `client_tracking.rs` also has clients that keep copies while others write, and never find an old
  value among them, one that does not read, and what is not the same as in Redis.
- `crates/ironcache-store/tests/changes.rs` checks that the store tells of every kind of change, and
  the tests of `tracking.rs` and `clients.rs` who hears of it, and what happens at the limits.
- The tests of `replication/{export,hand_over,contact}.rs` check that clients have forgotten their copies before
  another node can change the keys.

## References

- ADR-0002, ADR-0019; issues #21, #20, #15, #107, #409; specs SERVER_PUSH.md, PROTOCOL.md,
  COORDINATOR.md, TRANSACTIONS.md, EVICTION.md, EXPIRATION.md, ADMIN_COMMANDS.md.
- Claims: [client-tracking-options], [resp3-opt-in-via-hello], [resp2-invalidation-channel].

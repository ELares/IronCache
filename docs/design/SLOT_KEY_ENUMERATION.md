<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->

# Design: the keys of a slot (`COUNTKEYSINSLOT` / `GETKEYSINSLOT`)

Issue: #371. Decisions: ADR-0002 (shared-nothing thread-per-core), ADR-0025 (which
shard has a slot). Related: CLUSTER_CONTRACT.md (the slot of a key and the slot map),
COORDINATOR.md (hops between shards), KEYSPACE.md (going through all keys), REPLICATION.md
("Slots that move").

## Goal and scope

`CLUSTER COUNTKEYSINSLOT <slot>` says how many keys this node has in a slot, and `CLUSTER
GETKEYSINSLOT <slot> <count>` returns up to `count` of them. Operators look into a slot
with these commands, and tools for Redis Cluster use them to move a slot key by key.
IronCache does not need them to move a slot.

Both only read. They cost a server without cluster mode nothing, and they cost writes
nothing.

## How it works

- The slot decides which shard has a key (`Layout` in `route.rs`), so all keys of a slot
  are on one shard. The shard that the client is connected to asks that one. The others
  notice nothing of it.
- That shard has to look at all keys of the selected database and work out the slot of
  each. It does that in steps of about 4,096 keys (`Keyspace::scan_step`), each of which
  takes less than a millisecond. In a step it counts the keys that match, or returns them.
  The shard of the client adds that up, and asks for the next step, until there are no more
  keys or it has `count` of them (`look_for_slot` in `serve_spanning.rs`).
- Between two steps the shard serves other clients. So nobody waits for long, however many
  keys there are.
- Keys whose time is up do not count, also if they are still there: nobody can read them any
  more.

`CLUSTER` is a command for the shard of the client. So the serve loop looks whether it is
one of these two (`parse_slot_scan`). If something is wrong with the slot or the count, the
answer comes from `cmd_cluster.rs`, in the words of Redis.

As long as nothing changes, `GETKEYSINSLOT` returns the same keys every time. There is no
cursor: whoever wants the next ones has to remove the first ones.

A key that is there all the time counts exactly once, whatever happens to others meanwhile
(KEYSPACE.md, "SCAN"). One that comes or goes while the shard looks may count or not. So
equal counts on two nodes do not show that a slot has arrived (ADR-0046).

## Rejected: keeping count

Each shard could count the keys of its slots while they are written, or keep them in one
table per slot as Valkey does [valkey-per-slot-dict-16b]. Then both commands would take no
time. But every write that adds or removes a key would have to work out its slot once more
inside of the store, for two commands that hardly anybody uses. If something needs the
counts all the time one day, they can be kept in cluster mode only, without a change of
the commands.

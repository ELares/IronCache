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
  are on one shard. The shard that the client is connected to asks that one and passes its
  answer on. The others notice nothing of it.
- That shard goes through all keys of the selected database once (`Keyspace::visit_keys`)
  and works out the slot of each. It counts those that match, or collects them until it
  has `count`. Keys whose time is up do not count, also if they are still there: nobody
  can read them any more.
- Meanwhile it does nothing else, as with `KEYS`. With 100,000 keys on a shard this takes
  about 9 ms.

`CLUSTER` is a command for the shard of the client. So the serve loop looks whether it is
one of these two (`parse_slot_scan`), and sends the other shard an internal command
instead (`__ICCOUNTKEYSINSLOT`, `__ICGETKEYSINSLOT`), which no client can send. If
something is wrong with the slot or the count, the answer comes from `cmd_cluster.rs`, in
the words of Redis.

As long as nothing changes, `GETKEYSINSLOT` returns the same keys every time. There is no
cursor: whoever wants the next ones has to remove the first ones.

While clients write, the count is that of one moment. So equal counts on two nodes do not
show that a slot has arrived (ADR-0046).

## Rejected: keeping count

Each shard could count the keys of its slots while they are written, or keep them in one
table per slot as Valkey does [valkey-per-slot-dict-16b]. Then both commands would take no
time. But every write that adds or removes a key would have to work out its slot once more
inside of the store, for two commands that hardly anybody uses. If something needs the
counts all the time one day, they can be kept in cluster mode only, without a change of
the commands.

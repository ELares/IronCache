# ADR-0036: A replica copies a whole node

Status: Accepted
Issue: #77

## Context

The cluster's map had one replica for each slot. `CLUSTER REPLICATE <node> <slot> [slot ...]`
named it slot by slot, and a node could own some slots and be the replica of
others. The rest of the server did not work like that:

- A replica takes over a full copy by putting it in the place of everything it
  has. A node with slots of its own lost them: in the three-node layout of
  DEPLOY.md, where every node owns a third of the slots, making one of them the
  replica of another erased all 1,004 of its keys.
- There was room for one replica per slot. A second one silently took the place
  of the first, so no cluster could survive the loss of two copies.
- When a slot moved to another node, its replica was still the one that copied
  from the old owner.

It also was not what clients and tools for Redis Cluster know, where a replica
belongs to a node and serves everything that this node does.

## Decision

**A replica belongs to a node, and has a copy of everything that this node, its
primary, has.** It owns no slots. The map says who the primary of each node is, and
the replicas of a slot are those of its owner. A primary can have any number of
replicas, and a replica cannot have replicas of its own.

- `CLUSTER REPLICATE <node>` makes the node that gets the command a replica of
  that one, with the checks of Redis: it may have neither slots nor keys, unless
  it is a replica already.
- `CLUSTER REPLICATE <node> <slot> [slot ...]`, the form that there was before,
  names another node, which becomes a replica of the owner of these slots. They
  have to belong to one owner.
- A failover is one entry in the Raft log. It gives all slots of the primary to
  its replica, and makes the old primary and its other replicas copy the new one.
  It has no effect if the replica does not belong to that primary any more when
  its turn comes.
- A replica that is given slots is none any more.
- Every node checks these rules again when it applies an entry, so the order of
  the log decides between two commands that contradict each other.

## Rejected Alternatives

- **Nodes that own slots and have copies of others**, which is what the map
  allowed. Three machines would be enough for three primaries with a replica
  each. But every shard would need a second store, or a mark on every key, and a
  copy could not be swapped in as a whole. Memory limits, eviction, snapshots,
  INFO and WAIT would all have to tell the two apart. Several servers on a machine
  do the same, and Redis does it that way.
- **Replicas for some slots of a node, on nodes that own none.** No data would be
  lost, but a replica could copy from several nodes at once, each with a history
  of its own, and only a part of a node could be taken over when it fails.
- **Only the form of Redis for `CLUSTER REPLICATE`.** The other one can be sent to
  any node, so scripts that use it go on working.

## Consequences

- Naming a replica cannot erase data any more: a node with slots is refused, and
  so is one with keys when it gets the command itself.
- Replicas need nodes of their own. Three primaries with a replica each are six
  servers, which fit on three machines if no machine has a primary together with
  its own replica.
- Slots that move to another node are copied by the replicas of that node.
- The log has two new kinds of entries, which versions before this one cannot read.
  A cluster in raft mode is upgraded from them as a whole, not node by node
  (docs/UPGRADE.md). Logs and snapshots of these versions can be read. Where they
  say that a node with slots of its own is the replica of others, it is none any
  more.
- The streams between two nodes can now be laid out for whole nodes, whatever
  number of shards each of them has (REPLICATION.md).

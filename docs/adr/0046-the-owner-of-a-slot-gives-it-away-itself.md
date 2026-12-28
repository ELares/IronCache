# ADR-0046: The owner of a slot gives it away itself

Status: Accepted
Issue: #75

## Context

To move a slot to another node, an operator had to do three things: tell both nodes about it (`CLUSTER SETSLOT <slot>
MIGRATING` and `IMPORTING`), compare how many keys of the slot each of them had, and then give the slot away (`CLUSTER
SETSLOT <slot> NODE`). The new node copied the slot, and whatever changed in it, over the connections of the replication
(ADR-0037).

That lost writes that clients had got an `OK` for. What was written in the last moment before the slot was given away was
still on its way then. Nobody can choose a better moment from outside: as long as clients write, there is always something
on its way, and equal numbers of keys do not show it.

It also sent clients back and forth (`-ASK`), as Redis does it, where every key is at one of the two nodes. Here the old
node has all keys until the end. So a client could write a key at the new node, and the old one had it removed there again,
because it did not know such a key.

## Decision

**All nodes know that a slot is about to move. Its owner goes on serving it, while the new node copies it. As soon as that
one has everything, the owner holds up its clients for a moment, and gives the slot away.**

- One command begins a move: `CLUSTER SETSLOT <slot> MIGRATING <id>` to any node, or `IMPORTING <id>` to the new one. It is
  an entry in the Raft log. The move has a number, that of its entry, and a copy is only good for moves with a number that
  it knew when it began.
- Until the end the owner serves all keys of the slot, and all other nodes send clients there (`-MOVED`). There is no
  `-ASK`.
- The owner makes the switch in the same way as a primary hands over its place (ADR-0042). It waits until the new node has
  caught up, without holding up anybody. Then it holds up all writes, waits until those that have begun are done and the new
  node has the rest, holds up everything else, too, and has the nodes agree. When the new node has heard of it, the clients
  go on, and are sent there.
- The entry that gives the slots away names their moves, and the run of the owner. If a move was called off in the
  meantime, if the owner was started again, or if a replica has its place, nothing comes of it. So it does no harm if it
  arrives late.
- If the others do not say whether they agree, the owner does not know whether it still has these slots. It refuses commands
  about them until it does, and serves all others.
- If the new node does not get the rest within a second, the clients of the owner go on, and it tries it again later, with
  more time, but never more than 5 seconds.
- Slots that move to the same node go together if they are ready within 5 seconds, so the clients are held up once for all
  of them.
- `CLUSTER SETSLOT <slot> NODE <id>` moves a slot in the same way, and answers when it is there.

## Rejected Alternatives

- **An operator or a controller gives the slots away**, as before. Whoever looks at the nodes from outside does not know
  what is on its way, and cannot hold up anybody.
- **The new node takes the slot when it has caught up.** It does not know what it lacks. It would have to ask the owner to
  hold up its clients, and then the owner would have to find out what has become of it, and when they may go on. So most of
  it is the owner's work anyway.
- **Every key moves for itself, as in Redis** [redis-cluster-legacy-migration]. Nobody has to wait for all keys at once, but
  commands about several keys fail while these are at different nodes, and there is a time when a slot has two nodes.
- **Only the commands about these slots are held up**, or those about one key after the other. Then the clients of all other
  slots would not notice anything. But this node knows when all commands that have begun are done, not when those about some
  slots are, and it is a matter of milliseconds. Valkey pauses the writes of the old node for this step, too
  [valkey-atomic-slot-migration].
- **The clients of a slot are never held up**, not even for the last changes. Then the last changes of the old owner and the
  first ones of the new one would have to be put in order. That is more than one owner at the same time.

## Consequences

- What was confirmed to a client before a slot moves is there after it.
- All clients of the old node wait for a moment, also those that want nothing of these slots. With 100 slots and 12 clients
  that write all the time, all on one computer, it was 9 to 16 milliseconds.
- The new node has the keys only in its memory at first, like everything that clients write. If it crashes before a
  snapshot, and has no replica, they are gone.
- The owner has to be there. Slots of a node that is gone for good can only be taken away from it (`CLUSTER DELSLOTS`), and
  given to another one without their keys (`CLUSTER ADDSLOTS`).
- Scripts that begin a move at both nodes, and give the slot away when both have the same number of keys, go on working.

## Amendment (2026-12-27): the keys go where nobody is served with them

After a move, the old owner still had all keys of the slot. Nobody could reach them, but they needed room, they were in its
snapshots, and `SCAN` and `KEYS` found them. And a client that keeps what it has read (`CLIENT TRACKING`) did not hear
anything of the move. It could go on with an old value for ever.

- All nodes note of which slots a node may still have keys that another one has as well: the old owner, when a slot has
  moved, and the new node, when a move was called off. That follows from the entries in the log, and is part of the state
  that they lead to. So a node knows it after a start, too, when it may have loaded an old snapshot of its data.
- The node removes these keys by itself. Each shard spends at most a tenth of its time on that. Replicas and clients with
  tracking hear of it as of any key that goes.
- The note stays until the slot comes back, or the node becomes a replica. When the slot comes back, its copy begins with
  removing what is there.
- `FLUSHALL` and `FLUSHDB` at the new node of a slot leave the keys alone that are on their way. Their owner still serves
  them. It would not hear that they are gone here, and would give the slot away without them.

Rejected:

- **The old owner removes everything in the moment of the switch.** If the slot has many keys, all of its clients have to
  wait until that is done.
- **Every node removes whatever is not in its slots.** If somebody takes slots away from a node (`CLUSTER DELSLOTS`) and
  gives them to another one, or starts a node with the files of a server that was not in a cluster, these may be the only
  copies. Such keys stay where they are.
- **The old owner keeps a list of its own.** It could lose it at a restart, and nobody would remove the keys then.

## Amendment (2026-12-28): what the new node has is only certain after a snapshot

The consequences above say that the keys of a slot that has just moved are gone if the new node crashes before a snapshot
"and has no replica". A replica is not enough: it copies the new node while that one copies the old one. After a large move it
may lack some of the keys, or be busy with a copy from scratch. The old node has begun to remove its own keys by then.

So whoever takes a node out of the cluster has the others save first (`BGSAVE`, deploy/SCALING.md). The old node does not wait
for that by itself. It would need twice the memory in the meantime, and nobody could say for how long.

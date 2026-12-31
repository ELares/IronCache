<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->

# Design: many slots with one command

Issue: #371. Decisions: ADR-0046 (how a slot moves to another node). Related: REPLICATION.md ("Slots that move": the copy, and the
switch), CLUSTER_CONTRACT.md (the slot map), REBALANCING.md (a controller that would decide by itself when slots move;
it is not built).

When a cluster gets one more node, or one has to go, thousands of slots move. Somebody says that with one command, and
the nodes do the rest. This document is about these commands: which slots they choose, and what can go wrong.

| Command | What it does |
|---|---|
| `CLUSTER REBALANCE [DRYRUN]` | shows for each node how many slots it has, and how many it should have |
| `CLUSTER REBALANCE APPLY` | begins all moves that lead to that |
| `CLUSTER MIGRATESLOTS SLOTSRANGE <first> <last> ... NODE <id> ...` | begins the moves that somebody has chosen, for example all slots of a node that has to go |
| `CLUSTER CANCELSLOTMIGRATIONS` | calls off all moves of slots that are about to leave the node that gets it |

The last two are commands of Valkey 9. Without Raft nobody decides for all nodes, so there only the first one works.

## Which slots move

`SlotMap::rebalance_moves` (`crates/ironcache-cluster/src/rebalance.rs`) works that out from the slot map. It changes
nothing.

- All nodes get the same number of slots, except for replicas, which have none of their own. If that does not come out
  even, those that have the most keep one more. So nothing moves only because of the rounding.
- Slots that are on their way already count for the node that gets them, and none of them is sent elsewhere. So the
  command can be sent again at any time, for example by somebody who did not get a reply. If nothing has changed
  meanwhile, nothing new begins.
- Slots that belong to nobody stay that way.
- A node that is down counts like any other, because it may be back soon. What is to go there stays where it is until then.
  A `CLUSTER FORGET` of that node ends these moves, and then the command has to be sent once more.
- It does not matter which node is asked. They all come to the same result.

It does not look at how many keys the slots have, or how busy they are. A node can't have a weight of its own either.
Whoever needs something like that names the slots with `MIGRATESLOTS`.

## What the nodes agree on

The node that gets the command proposes a single `MoveSlots` entry for all of it, however many nodes give or get slots.
The command is done when that is in the log and this node has applied it. From then on each slot moves as after a
`CLUSTER SETSLOT <slot> MIGRATING <id>`.

- The entry has an effect as a whole or not at all. What the asked node knows may be old, so it does not refuse anything
  only because of that. It proposes what it was told, and then looks what has become of it. If one of the nodes is
  unknown, for example, or a replica, the command says so, and no slot begins to move.
- If the nodes can't agree in time, the reply is `-CLUSTERDOWN`, and nobody knows what will come of it. Then the same
  command can be sent again. It has no effect twice.
- All slots begin to move at the same time. Each shard of the new node copies all of its slots from a shard of the old
  one in one go, and all slots of one pair of nodes change their owner together if they are ready within five seconds.
  If they went in portions, a shard would have to go through all of its keys once for each of them. The clients of the
  old node would have to wait once for each portion, too.

## What was planned, and is not built

- The first design had a controller on the leader. It took one slot after the other, sent its keys over the cluster
  bus, and gave the slot away when the counts were the same. That is what the owner of the slot does now (ADR-0046),
  for all of them together.
- At first `REBALANCE APPLY` began at most 128 moves, so it had to be sent again and again.
- Nothing begins to move by itself.

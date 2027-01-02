# ADR-0039: A primary that is cut off stops before a replica takes its place

Status: Accepted
Issue: #77

## Context

If a primary says nothing for `failover_timeout_secs` (5 seconds by default), one of its
replicas takes its place (ADR-0036, ADR-0037). Two things were wrong with that.

- **The primary may be alive.** Maybe it is only cut off from the others, or its machine
  stood still for a while. It can't hear then that another node has its place. So it went
  on: it took writes and confirmed them, for as long as this lasted. When it heard from
  the others again, it became a replica and removed all of it.
- **The replica decided alone.** If only the connection between the two was broken, it
  took the place of a primary that was perfectly well, and that clients still wrote to.
  Everything was lost that had come since the connection broke.

ADR-0026 names the writes on the minority side of a partition as something that can be
lost, but nothing limited how many. In Redis, a master that does not see the majority
stops after the node timeout, and a replica needs the votes of a majority that has not
heard from the master for as long.

## Decision

**A primary with replicas only serves its keys for a certain time after its last contact
with the majority. The leader of the cluster does not let a replica take a place on its
own before that time is over.**

- The time is `failover_timeout_secs`, but at least 4 seconds. The primary stops one
  second before it ends. The leader counts from the last sign of life that it has got
  itself, and agrees half a second before it ends.
- A node is in contact as of some moment if everything that the cluster had decided until
  then about its place is in its log. For the leader that is the moment at which a
  majority still followed it. The others hear from the leader up to when it has heard from
  them, together with everything that they lack in their logs.
- When a message arrives says nothing about how old it is. After a standstill, a node
  finds old ones in its buffers. So each node says when it has sent a message, by its own
  clock, and gets the last such time back. The clocks need not agree about the time.
- If an entry in the log gives the place of a primary to another node, the primary stops
  at once, before it confirms that it has the entry.
- Each node says with its messages whether it is well: whether its shards are at work, and
  whether it hears anything from the others. If not, it is replaced like one that is gone,
  and by then it does not serve any more either.
- A primary whose time is over refuses all commands about its keys, reads as well, with
  `-CLUSTERDOWN The cluster is down`. If that lasts for a second, it also closes the
  connections with its replicas, because they would not take its place while they hear it,
  and it sends away the clients that wait in a blocking command. When it is in contact
  again, it goes on if it still has its place.
- All this is checked when a command runs on its shard, after everything that it had to
  wait for.
- Every node says how long its own `failover_timeout_secs` is. For a primary the shortest
  counts that it has heard of.

## Rejected Alternatives

- **`min_replicas_to_write` limits the loss.** It is off by default, and it stops the
  writes as well when only a replica has failed. A primary can be cut off together with
  a replica, and then it does not help at all.
- **The primary stops when it sees no leader any more.** What it sees may be old, and a
  leader can be cut off with it, or have been replaced without knowing it.
- **Every command asks the majority first.** This is what the tier with strong consistency
  is for (#78). It costs every command a round trip.
- **Entries in the log that prolong the time.** Each of them is a write to the disk of
  every node. The leader and the others exchange messages ten times a second anyway.
- **The replicas agree among themselves that the primary is gone.** Mostly there is only
  one. The leader hears from every node all the time.
- **Reads go on.** Nobody could say how old they are. Redis refuses them as well, unless
  `cluster-allow-reads-when-down` is set. Something like that can be added.

## Consequences

- A primary confirms nothing any more once a replica can have its place. What it takes
  between the moment when it is cut off and the moment when it stops (up to 4 seconds by
  default) is still lost if a replica takes over. `WAIT` tells a client whether a write is
  one of those, as before.
- A replica that can't reach its primary, while the others can, does not take over. It
  goes on trying to connect, and its log says what is wrong.
- A primary with replicas needs the majority of all nodes that vote. Without it, nobody
  serves its keys. A cluster of two is an exception: neither of them can decide anything
  without the other one, so the primary goes on. So does a primary without replicas.
- If the primary was the leader as well, the next leader does not know when it was heard
  for the last time, and waits from the moment at which it was elected. That is one or two
  seconds more until a replica takes over.
- If an election takes unusually long, primaries with replicas refuse commands for a
  moment, although nothing is wrong with them. That is why less than 4 seconds count as 4.
- All nodes should have the same `failover_timeout_secs`. Otherwise the shortest one
  counts for the primaries, and that of the leader for the failover.
- `CLUSTER FAILOVER` does not wait for this time. If the primary can't be reached at that
  moment, it goes on until its time is over.
- It does not help if a process stands still exactly between the check and the write, or
  if the clock of a machine stands still, for example because it is suspended.
- `CLUSTER INFO` says `cluster_state:fail` on every node that has no contact with the
  majority, as in Redis.
- The entry for a failover says whether the replica acts on its own, and the messages
  between the nodes of a cluster with replicas have one more part. ADR-0036 says what a
  new kind of entry means for upgrades.

## Amendment (2026-12-25): the time of the primary counts for everybody

At first every node said its own `failover_timeout_secs` with its messages, and a primary
went by the shortest one that it had heard of. With different settings that left a gap: a
primary that had only just begun did not know yet that another node had a shorter one, so
it went on when the others did not wait for it any more.

Now the time is in the log of the cluster. A primary names its own `failover_timeout_secs`
in the entry with which it begins to serve its replicas (ADR-0038). It goes by that once it
has applied the entry itself, and by 4 seconds before. The leader and the replicas wait for
as long as the entry says. A leader that has just been elected agrees to nothing before it
has committed an entry of its own, because only then it has applied everything that was
decided before.

So the nodes may have different settings, and that of the primary counts.

## Amendment (2026-12-25): a primary looks again before it confirms a write

Every command looks whether the primary may still go on. But a machine can also stand
still after a write, and before the reply to it. Then the primary went on where it had
stopped, and confirmed writes that the new primary does not have.

Now it looks once more right before it sends the reply to a write, both at its contact and
at its role. If a replica may have its place, it closes the connection and sends nothing.
That is what a client sees after a crash, too: it does not know whether its last writes
are done. Replies to reads are sent, because they were right when the primary had read
them.

So what does not help any more is only a process that stands still exactly between this
second look and the system call that sends the reply.

There is another gap that this record has not named: `CLUSTER FORGET` of one of two nodes
that vote. If that one is alive, but can't be reached, it does not hear of it, and goes on.

## Amendment (2026-12-26): and again before each part of a long reply

A reply that is too long for the buffers of the connection goes out in parts, whenever the
client has read something. The amendment before this one looks only before the first part.
So if a client took 5,000 elements off a list, and the primary stood still while the client
was still reading, the client got the rest of them after the failover, too. The new primary
still had all of these elements, and gave them to somebody else once more.

Now the primary looks before each part. A client that has got only a part of a reply sees
that the connection breaks off, as after a crash.

## Amendment (2027-01-01): what is a sign of life

The leader lets a replica take over `failover_timeout_secs` less half a second after it has
last heard that the primary is well. The primary has stopped half a second before that. It
counts from the last of its own times that the leader has sent back. So whenever a primary
goes on because of some moment, the leader has to have heard from it since. And the leader
should not wait because of something that is no news.

- **What comes late** does not count any more: a message that answers something older than
  2 seconds. A node gives a connection up after that time, but its system goes on trying to
  deliver what was sent on it, for many seconds. So the leader used to wait anew each time
  that something late arrived from a primary which had stopped long ago. It can't tell whether
  a message was on its way for so long, or whether its sender has not heard from it for so
  long. So it does not send the time of such a message back either, and the primary does not
  go on because of it.
- **A request for votes** does not count either. A primary that does not hear the leader any
  more asks for votes, and used to say with that for 3 seconds that it was well.
- **Every message says what time it is**, also if there are no replicas. Until now nobody said
  it then. So when a node got its first replica, the leader had never heard that it was well,
  or only long ago, and would have let the replica take over at once.
- **One of two voters** goes on as a primary whether it hears from the other one or not,
  because nothing can be decided without its consent. If a third one joined, it still had all
  of its time left, although the leader might not have heard from it for a while. Now only
  what the leader knows counts again at that moment.

So far the wait of the replica has covered most of the last two: it does not take over before
it has not heard anything from its primary itself for `failover_timeout_secs` either.

## Amendment (2027-01-01): a replica goes by what the leader has heard

Until now a replica also waited until it had not heard anything from its primary itself
for `failover_timeout_secs`. But the primary may be cut off from the leader, and not from
its replicas. Then it stopped after 4 seconds, and closed the connections with them one
second later. Only then their time began. So nobody served the slots for about 6 seconds.
In a network that loses half of all packets, what the primary had sent long ago still
arrived at a replica once in a while, and then it took up to 16 seconds.

What a replica hears from its primary does not say whether that one still serves anything.
Only the time of the leader does. So now a replica asks for the place as soon as the
leader says, with its log (ADR-0045), that it has not heard from the primary for
`failover_timeout_secs` less half a second. That is the moment from which on the leader
agrees, and by then the primary has stopped.

- So from now on only the leader sees to it that there are never two primaries at once.
- A primary that is cut off does not close the connections with its replicas any more.
  What it has confirmed right before it stopped still gets to them, as far as the network
  lets it through. But it does not say any more that they have everything now. So the copy
  of a replica that is cut off together with its primary gets older, and it stops showing
  it to clients in time.
- A replica that does not hear from its primary, while the leader does, still does not take
  over.
- If only the connection between the primary and the leader is broken, nobody serves the
  slots for less than a second. With half of all packets lost, it was less than 2.5 seconds
  in half of 141 attempts, less than 4.4 in nine of ten, and 10 at most: if the primary gets
  a single sign of life through just before its time is over, the leader waits anew, because
  the primary may have got the answer.

## Amendment (2027-01-01): a new leader does not begin to wait anew

If the primary was the leader as well, the next leader waited from the moment at which it
was elected, because it did not know when the primary was heard for the last time. An
election takes one to two seconds, and longer if nobody wins the first one. So it took a
replica about a second longer to take over than if the primary was not the leader, and in a
cluster of three nodes every third failure is one of this kind.

Now each node says with its vote for how long it has neither followed a leader nor led the
others itself. A primary can only have been in contact through an earlier leader while a
majority followed that one, and at least one node of that majority has voted for the new
leader. So the new leader waits from the latest of these moments, and not from its election.

- A replica takes over after the same time as always, if there is a new leader by then. So
  nobody serves the slots for about half a second, and not for two.
- The new leader lets at least a second go by after its election. If nobody led the cluster
  for a while, the primaries have stopped, and the first message of each says that it is not
  well. Within this second they hear from the new leader, and say that they are.
- A node that was started again does not know any more whom it has followed before. So it
  says for how long it has been running.
- If one of the votes does not say anything about this, as from version 0.1.0, the new
  leader waits from its election.

# ADR-0049: After a failover, the other replicas go on with what they have

Status: Accepted
Issue: #77

## Context

When a primary fails, one of its replicas takes its place (ADR-0039, ADR-0044), and the others are replicas of that one from
then on. Until now, each of them removed all of its data and copied the new primary from scratch, because the numbers of its
changes have nothing to do with those of the old one (ADR-0037). So after every failover there was only one node with the
data until the first copy was complete, which can take minutes with many gigabytes. If the new primary failed in this time as
well, everything was lost, although other nodes had had nearly all of it a moment before. And a server that has just got the
work of another one had to send everything it has to all others.

All of these copies are nearly the same. They were made by the same primary, and differ only in what it had changed in the last
moment. Redis makes use of that: its replicas keep the end of the log of the primary, and a second id says that a new primary
goes on where the old one was [redis-psync2-secondary-replid]. We have no log. We have the names of the keys that have changed,
and what is at a key is looked up when it is sent.

Two things are harder than in Redis:

- **Nobody has a prefix of the other one.** Each shard has a connection of its own to each shard of the primary, and there are
  units, not commands. When the primary fails, each of two replicas can have something that the other one lacks. In Redis
  there is one stream, and the replica with the greatest offset has everything that any other one has.
- **The nodes can have different numbers of shards.** So a shard of the new primary may have had its keys from two shards of
  the old one, and another replica has them on three.

## Decision

**A shard of a replica notes which keys change, and every now and then how much it has of its primary at that moment. After a
failover, the two shards find out from their notes in which keys they can differ, and only these are sent.**

- It begins with this when its copy is complete. The notes form rounds of at least a quarter of a second. At the beginning of
  each round, the shard notes what it has: the run of the primary, and for each of its shards the number of the last change.
  What is noted later belongs to the names in this round.
- A replica that connects to another primary says how much it has of the old one. The shard there looks for its last round
  that began with no more than that. What it has at the keys of this round and of all later ones is what the replica gets. And
  it answers how much it had of the old primary itself.
- With this, the replica looks for a round of its own in the same way, and sends the names in it and in all later ones. It gets
  what is at these keys, too.
- This is enough. Take the last change of the old primary that both have got. Neither round began later than that. From there
  to this change, both have got everything and noted the names. So where neither of them has a name, both have had what the
  old primary had at that change, and nothing has happened since.
- For this to be true, a shard also has to note what changes nothing here: a key may be gone before it has ever come here, while
  the other replica has got it.
- Everybody goes on taking notes after that, so it works for one failover after the other. But whoever has another primary does
  not hear any more what happens at the one before. If that one gets its place back, there is a gap. So the rounds before and
  after a change of the primary are kept apart, and a node only compares what belongs together.
- The names may take 1/64 of the memory that the shard uses, at least 256 KB and at most 8 MB, and four times as much if there
  are only three rounds. The replicas of a primary are only milliseconds apart, unless a connection was broken. The new
  primary keeps its names for five minutes after the failover.

## Rejected Alternatives

- **A log at every replica, as in Redis.** ADR-0037 has the reasons against a log. Every replica would have to keep one for the
  case that it gets the place.
- **To compare the data,** for example with a sum for each table. That needs no notes, and it would also help a node that comes
  back after a long time. But both nodes have to go through all of their data for it, right after a failover.
- **To keep the old data until the new copy is complete.** That needs memory for two copies. To replace it table by table does
  not, but everything is sent all the same.
- **Only the names of the new primary.** Whatever the replica has got in the last moment, and the new primary has not, would
  stay there: a key that nobody else has, or an old value.

## Consequences

- After a failover it takes about a second until there are two copies again, and no longer minutes. A second failure costs
  nothing then.
- The old primary still begins from scratch when it is back, and so does every node that was started again.
- A replica notes the names of all keys that change, as the primary does for each of its replicas.
- If a database was emptied at the replica since the round that it has found, it begins from scratch: there is no list of what
  the new primary may still have. The same goes for one that lacks more than what the names of the new primary go back to.
- A key whose time is up can stay at a replica, where nobody sees it, until this node is a primary itself.

## Amendment (2026-12-30): the old primary

An old primary that still runs goes on with what it has as well, after a planned failover or when it was cut off. It has
everything up to its own last change, and says so. The new primary can lack the last changes. The old one needs no rounds to
know which keys these are: it keeps the names of what each replica has not confirmed yet, and until now, it forgot them when
it was not a primary any more. So this costs nothing while it is one. Only a node that was started again begins from scratch.

## Amendment (2026-12-30): keys whose time is up

They do not stay at a replica any more. With every unit, a primary also says up to which deadline it has no key any more. That
is how far its timing wheel has come (EXPIRATION.md), and the wheel of the replica goes on to the same time. So nobody has to
know the names of these keys, and it does not matter whether the clocks of the two nodes agree.

## Amendment (2026-12-30): nodes that were started again

They go on with what they have as well, if they were stopped in an orderly way. A snapshot says for each shard what a shard
notes at the beginning of a round: how much it has, and of which run. So its manifest has version 3 (ADR-0038), at a replica as
well. The shard reads that in the same step in which it freezes its tables, and leaves it out if it is not exact. At a
replica, a save waits until no unit of its primary is halfway. After a start, the notes of the shard begin with what the
snapshot says.

If the primary is the same as before, it still has the names of all that the replica has not confirmed. This is enough: a
replica that is told to stop confirms nothing that is not in its last snapshot. After a crash, its last snapshot is older than
what it has confirmed, and it begins from scratch, unless the notes of its primary go back that far.

A primary could keep the names of all that a replica has not saved yet. Then a crash would not mean a new copy either. But
between two saves there may be a quarter of an hour, and these are many names, so this has to wait until somebody needs it.

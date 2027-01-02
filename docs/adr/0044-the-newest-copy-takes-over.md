# ADR-0044: The replica with the newest copy takes over

Status: Accepted
Issue: #77

## Context

When a primary with several replicas failed, the first one that asked for its place got it. That was often the one with the
oldest copy. If the connection between a replica and its primary is broken, the replica wants the place all the time, and
the leader of the cluster refuses, because it still hears from the primary (ADR-0039). When the primary really fails, this
replica does not have to wait any more, but the others do: they have heard from it until just now. So it was the first,
and everything that the primary had taken since the connection broke was lost, although the others had it. That was also so
for writes that `WAIT` had confirmed.

If the primary is cut off from the majority, but not from its replicas, the difference is greater still: they only begin to
wait when it closes the connections with them.

## Decision

**Before a replica asks for the place of its primary on its own, it finds out whether another replica has a newer copy. If
so, it says that when it asks, and the leader lets the others go first.**

- One second before its time is over, it begins to ask the other replicas how much they have of this primary. A primary that
  was started again asks the same (ADR-0038), and what is newer is decided in the same way: first by the run of the primary
  from which a copy is, then by the number of changes in it.
- It does not wait for the answers. A replica that does not answer, has no complete copy, or is about to stop does not
  count: it could not take the place now.
- The leader agrees to a replica that knows of no newer copy as before, when it has not heard from the primary for
  `failover_timeout_secs` less half a second. If a replica says that another one has a newer copy, the leader waits for
  another `failover_timeout_secs` and 2 seconds before it agrees.
- This is counted by the leader, because only the leader knows when it has heard from the primary last. A replica that was
  cut off does not. The additional time is that long because a primary that is cut off keeps its connections for
  `failover_timeout_secs`, and only then do its replicas begin to wait.
- What another replica has also counts for `replica_max_lag`.

## Rejected Alternatives

- **The leader collects the requests for a while, and chooses one.** Every failover would take longer, also if all replicas
  have the same, and that is the usual case.
- **A replica waits longer by itself if it has less**, for some time per place in the order, as in Redis. It would count from
  when it has heard from the primary last. For the one that matters here, that was long ago.
- **The replicas tell the leader all the time how much they have.** These would be many messages for something that is needed
  rarely, and when it is needed, they are old.
- **The shards are compared one by one.** In the last moment before a failure, each of two replicas can have something that
  the other one lacks. Then neither has the newest copy, and whoever takes over would have to get the rest from the other
  one first. One number for all shards tells an old copy from a new one, and that is what this is about.

## Consequences

- If a replica with a newer copy is there, it gets the place. If it fails as well, another one takes it, after 11.5 seconds
  instead of 4.5 with the default.
- Nothing changes if a primary has one replica, or if all have the same. Otherwise a failover can take up to a second
  longer than before, if the one with the newest copy is the last to notice that the primary is gone.
- With several shards, a write that `WAIT` has confirmed for one of several replicas can still be lost, if it was one of the
  last ones, and another replica has more in total. If all of them have it, it can't.
- If only a replica with an old copy is there, it still takes over, however old that copy is.

## Amendment (2027-01-01): three seconds more, and not seven

The replicas do not wait for their own silence any more, but go by what the leader has heard (ADR-0039, the amendment of the
same day). So all of them know at the same moment that the place is free, no matter who has heard from the primary last.

- The time that the leader gives to the others does not have to contain another `failover_timeout_secs` any more. It is 3
  seconds: enough to ask, and to ask once more if the leader has changed or a message got lost.
- If the replica with the newest copy fails as well, another one takes the place after 7.5 seconds instead of 11.5 with the
  default.
- A failover does not take a second longer any more if the one with the newest copy has heard from the primary last.

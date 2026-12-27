# ADR-0045: A replica with an old copy does not take over on its own

Status: Accepted
Issue: #77

## Context

If the connection between a primary and one of its replicas is broken, but both can reach the other nodes, the primary goes
on. It has contact with the majority, and the leader of the cluster refuses to give its place away (ADR-0039). The copy of
the replica gets older all the time. If the primary fails after an hour, the replica takes its place, and everything that
clients have written in this hour is lost for good: when the primary is back, it has to copy its successor. If another
replica has a newer copy, that one goes first (ADR-0044). But mostly there is only one.

Redis has a limit for this, `cluster-replica-validity-factor`: a replica whose connection was broken for longer than about 10
times the node timeout does not try to take over [redis-cluster-replica-validity-factor-default].

The replica can't measure this by itself. It knows how old its copy is, but not when the primary has failed: for the
replica, it has been silent all the time. If it only looked at the age, then a copy that was perfectly good would not be
good enough any more if the cluster had no majority for some minutes after the primary had failed.

## Decision

**A replica does not take the place of its primary on its own if that one has gone on without it for longer than
`failover_max_age_secs`. The default is 60, and 0 means that it does not matter.**

- This is the age of the copy, less the time for which nobody in the cluster has heard from the primary that it is well.
- For the second one, the leader says with its log which nodes have not told it for more than a second that they are well,
  and for how long. The others keep that. Their answers name those that have been silent for more than 3 seconds, as a new
  leader may have been away itself. All these times are ages, so no two clocks have to agree.
- A node says nothing about the others if it has not heard this from the leader for 3 seconds. A replica that was cut off
  from all of them waits for that before it decides anything.
- The replica decides, with its own setting. A value below the `failover_timeout_secs` of the primary counts as that, since
  the primary may be gone for so long before anybody takes its place.
- It says in its log why it does nothing, already while the primary is well, and names `CLUSTER FAILOVER FORCE`, which does
  not ask how old anything is.

## Rejected Alternatives

- **The replica only looks at the age of its copy,** as in Redis, and the time in which there was no majority counts. The
  administrator would have to step in after every longer failure of the network, although nothing is missing.
- **The leader decides.** It would have to know how old each copy is. If the replica decides, the entry in the log stays as
  it is.
- **No limit, as before.** An old copy may be better than none for a cache, and 0 is there for that. But whoever keeps
  something in it that is not anywhere else should be asked first.
- **A limit in changes instead of seconds.** That is `replica_max_lag`. But a replica without a connection does not hear
  how many there are.
- **The primary stops if it has no replica any more.** That is `min_replicas_to_write`, and off by default, because then the
  failure of a replica stops the writes.

## Consequences

- After a broken connection of more than a minute, and then a failure of the primary, nobody serves its slots until it is
  back, or until somebody sends `CLUSTER FAILOVER FORCE`. If the primary comes back with its `data_dir`, it goes on with its
  last snapshot, and asks its replicas for newer data (ADR-0038).
- Up to a minute of writes can still be lost without a question. `min_replicas_to_write` is there for those who can't accept
  that.
- This was the last open point of ADR-0044: it is not true any more that a replica takes over however old its copy is.
- Failovers with a good copy take as long as before.

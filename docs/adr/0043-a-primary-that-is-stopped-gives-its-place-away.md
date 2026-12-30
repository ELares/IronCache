# ADR-0043: A primary that is stopped gives its place to a replica first

Status: Accepted
Issue: #139

## Context

Servers are stopped on purpose far more often than they fail: for an upgrade, for a new setting, because
a machine is needed for something else, or because Kubernetes moves a pod. A primary with replicas just
went. Its replicas can't tell that from a failure. They waited for `failover_timeout_secs` (5 by
default) before one of them took its place, and until then nobody had its slots. In a test with 16
busy clients every stop of a primary was a pause of 5.7 seconds for all of them. And
whatever the primary had confirmed in its last moments, and the replica did not have yet, was gone.

`CLUSTER FAILOVER` before the stop avoids both (ADR-0042). But somebody has to send it, to the right node, and
whoever stops a server often does not know that it is a primary, or what that means: a supervisor,
a rollout, somebody who restarts a machine.

## Decision

**A primary with replicas that is told to stop gives its place to one of them before anything else
happens.** It does what it also does after a `CLUSTER FAILOVER`, only that it chooses the replica itself.
Until then it serves its clients as always, and it stops as a replica.

- This is so for SIGTERM, SIGINT and `SHUTDOWN`, also with `NOSAVE`. `SHUTDOWN NOW` is without it.
- It asks its replicas how much they have, the one that lacks the least first. Only one that
  answers within a second, has a complete copy, and is not about to stop itself gets the place. So one
  that stands still does not.
- If a replica is still copying, or does not catch up, the primary tries it again and again, for
  `shutdown_failover_timeout_secs` (10 by default, 0: not at all). After that it stops as a primary, and says so in its
  log.
- If no replica has a connection with it, or all of them are about to stop, it does not wait. So if all nodes of a
  cluster are stopped at the same time, this takes no longer than before, and its own last
  snapshot has everything.
- As soon as it has proposed that a replica gets its place, it goes on until that is certain, even if the time is over.
  If the server stays up after all, because a `SHUTDOWN` can't save, it knows whether it is still a primary.

## Rejected Alternatives

- **It only waits until its replicas have everything**, as Redis does (`shutdown-timeout`). Then nothing
  is lost, but nobody has the slots until the replicas notice that it is gone.
- **Whoever stops it sends `CLUSTER FAILOVER` before**, for example from a `preStop` hook. That has to be
  set up for every kind of supervisor, needs a program that finds the right replica, and does not help when
  somebody just restarts a machine. The server knows all of this, and is always there when it is stopped.
- **Only if a setting asks for it**, as in Valkey (`shutdown-on-sigterm failover`). Nobody who stops a primary
  wants an outage. Whoever does not want this can say so.
- **The primary tells a replica to ask for the place.** That is one more message in each direction, and one more thing that
  can get lost, for the same result.
- **A replica that is about to stop says that it has nothing.** Then the primary would not need to know why. But a
  primary that was just started asks the same question to find out who has the newest data (ADR-0038), and would throw
  away what only this replica has.

## Consequences

- When a primary is stopped, or its machine is restarted, its clients wait for some milliseconds, and nothing is lost. In
  the test above, no client had to wait for more than 50 milliseconds in 10 stops, and nothing was
  lost of 2.16 million writes.
- After a restart it is a replica. Whoever wants to have it as a primary again sends it a
  `CLUSTER FAILOVER`.
- A stop can take up to `shutdown_failover_timeout_secs` longer than before if a replica is there, but not ready.
  Supervisors have to allow for that: the grace period for pods is 75 seconds now.
- A rolling restart, one node after the other, only works that way if each node has a complete copy
  again before the next one is stopped. Whoever does it has to wait for that, as
  `ironcache upgrade --cluster` does.
- If the signal gets to a replica some milliseconds after it has said that it is not about to stop, it
  gets the place, and stops all the same. Nothing is lost, because it saves everything that it has confirmed, but nobody has the
  slots until it is back.
- If most of the nodes with a vote are gone, nobody can decide that a replica gets the place. Then the primary
  tries it for the whole time, and stops as a primary.

## Amendment (2026-12-29): after a second, all writes wait

At first every attempt was the same as after a `CLUSTER FAILOVER`: the replica had 5 seconds to get near while the
clients went on, and after that 5 seconds for the rest. But a value is always sent as a whole. If a large one changes
all the time, the replica gets it again and again. When that takes longer than 5 seconds, it is never near, and no
attempt could work. Then the primary stopped as a primary after all: nobody had its slots until the failover, and whatever
it had confirmed since the last time that the replica had everything was gone.

So a primary that is about to stop gives a replica only one second to get near. After that it holds up all writes, and
goes on doing so until a replica has everything, or the time is over. Then only the last state of such a value is still to
be sent. Its clients have to wait for that, but they would have to wait for a failover otherwise, and lose something.
While a replica takes in such a value, it answers no question. So the writers also wait for one that does not answer, as
long as it is connected.
After a `CLUSTER FAILOVER` this stays as it was: the primary can just go on there if it does not work.

- **It holds up all writes from the beginning.** Then the clients would also have to wait in the usual case, in which the
  replica lacks something for some milliseconds only because so much is written.
- **It only holds up whoever changes the large value.** Nobody can tell beforehand who that is, and other values can be
  just as large.

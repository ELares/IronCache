# ADR-0038: A primary that was started again asks its replicas first

Status: Accepted
Issue: #77

## Context

After a crash, a primary has what was in its last snapshot. That may be hours old, or
there is none. Its replicas have nearly everything (ADR-0036, ADR-0037).

If the primary stays away, one of them takes its place after `failover_timeout_secs` (5
seconds by default). But systemd, Kubernetes and the like start a server again at once,
which mostly takes less time than that. Then nobody took over, for the primary was
there again, and it still had its slots. It went on with its old data. The replicas saw
that it had been started again, removed what they had, and made a copy of that. So a
crash that was over after a second cost everything since the last snapshot, although
there were complete copies of it, and although `WAIT` had confirmed it.

Redis has the same problem. It is known there as a reason not to start a primary without
a snapshot automatically.

## Decision

**A primary that was started again serves nobody before it has asked its replicas how
much they have. If one of them has more, that one takes its place.**

- Every start of a server begins a *run*. Its number is greater than those of the runs
  before. All shards count their changes, and the sum of that is a *position* in the run.
- A complete copy knows the run and the position of what it is a copy of. So does the
  snapshot of a primary with replicas: they are in its manifest.
- The log of the cluster says in which run a primary serves its replicas.
- After a start, a node hears from the log what its role is. If it is a primary with
  replicas, and the log names another run than this one, it shows this role to nobody:
  clients and replicas get what they get from a node that does not know its slots yet.
- It asks all its replicas for the run and the position of their copies, on the port on
  which they copy from it. What comes from the run in the log is newer than anything
  else. Otherwise the greater run counts, and in the same run the greater position.
- If a replica has more, the primary proposes a failover to it. If not, it writes its new
  run to the log, and serves as soon as it has applied that.
- Only a replica that has answered within the last second gets the place. Otherwise the
  slots could go to a node that is gone by now.
- An automatic failover names the run of the primary that it is about. If the primary
  serves in another one when its turn comes, it has no effect.
- For a replica that does not answer, the primary waits as long as a replica waits for a
  primary that says nothing, which is `failover_timeout_secs`, but for 10 seconds at most.

## Rejected Alternatives

- **A primary always gives up its role when it is started again.** Then every planned
  restart changes the primary, and all other nodes copy everything again. When all nodes
  are started at once, only the primary has a snapshot of the last data.
- **It waits until a replica takes over on its own.** That takes the full timeout at
  every start, and may never happen, for example with `replica_max_lag`.
- **The replica decides.** It could compare what it has with what the primary offers, and
  refuse to copy something older. But at that time the primary already takes writes. There
  are two versions of the data then, and one of them has to go.
- **The two put together what they have.** If only one of them has a key, nobody can tell
  whether it is new or was deleted.
- **A mark on the disk after an orderly stop,** so that the primary need not ask. The
  questions take hardly any time if all replicas answer, and the mark would be one more
  thing that can be wrong.
- **Every write goes to the disk before it is confirmed.** That is what the tier with
  strong consistency is for (#78). It costs every write something, not only a restart.

## Consequences

- After a crash, everything is there that a complete replica had, however fast the primary
  is started again.
- After a crash the primary is mostly another node, since the replicas have more than its
  last snapshot. After an orderly stop it stays the same, because the last snapshot has
  everything.
- A primary with replicas serves a little later after a start: the questions and an entry
  in the log take one or two tenths of a second. If a replica does not answer, it takes
  as long as is said above.
- A primary goes on without a replica that does not answer in this time. If that one had
  newer data, it is lost.
- A copy is only in the memory of a replica. When all nodes were started again, the
  primary goes on with its snapshot, also if a replica has saved a newer one.
- Whoever wants to bring back an old snapshot of a primary has to stop its replicas,
  too. Otherwise the newer data wins (deploy/BACKUP.md).
- A snapshot that says how far it is has a manifest of version 3, which older versions of
  IronCache do not read. Nodes without replicas write the same versions as before.
- The log has another new kind of entry. ADR-0036 says what that means for upgrades.
- A key that goes because its time is up does not count as a change any more. The deadline
  is part of what a replica has, so nothing is missing without that, and reads remove such
  keys even while the last snapshot is made. A replica would seem to have more than that.

## Amendment (2026-12-28): a replica that is not at its address

If nobody listened at the address of a replica, the primary took that for an answer: it
is not running, so it has nothing. But a replica that has got another address, without the
cluster having heard of it, has everything. Then all changes since the last snapshot were
lost. Another node that had the address by now said that it had nothing, too.

- The first message between two nodes about data says for which of them it is. If it is
  another one, that one says so.
- Whenever a replica connects to its primary, it says how much it has. A primary that was
  started again still refuses to serve it, but takes note of that. So it hears from a
  replica that it does not find itself.
- If a replica is not at its address, the primary goes on without it as soon as the others
  have not heard from it for 3 seconds. If it does not know what they have heard, it does so
  when the replica has not come by itself for 2 seconds.

So a primary whose replica is gone for good serves up to 3 seconds later after a start than
before.

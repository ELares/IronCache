# ADR-0042: A primary hands over its place itself

Status: Accepted
Issue: #77

## Context

`CLUSTER FAILOVER` lets a replica take the place of its primary, for example before that one is
stopped for an upgrade. Nothing is wrong with the primary then, so there is no reason why
anything should be lost.

But the replica did it alone. It had to have a copy that was up to date a moment ago, and then it
proposed to the others that it gets the place. The primary heard of that from the log of the
cluster, like every other node. It went on until then, and what it confirmed in the last moment
did not always get to the replica any more. In a test with 16 busy clients and 20 failovers, 136 of
1.8 million confirmed writes were lost.

`ironcache upgrade --cluster` avoided that from outside: it let the clients of the primary wait
(`CLIENT PAUSE`), waited until the replica had everything (`WAIT`), and only then sent
`CLUSTER FAILOVER`. Whoever sent that command alone, for example with the button in the console, did
not know what else there is to do.

## Decision

**The replica only asks for the place. The primary holds up its clients, waits until the replica
has everything, and proposes itself that the replica gets its place.**

1. First it waits until the replica has everything that there is by now. Nobody has to wait for
   that.
2. Then it holds up all commands that write. As soon as those are done that have begun, and the
   replica has what was missing, it holds up all others, too.
3. Now it proposes the entry in the log of the cluster (`FailOver`, ADR-0036). From here on, the
   replica may have the place without the knowledge of the primary. So the primary serves none of
   its keys any more until it knows what has come of it. If nobody can say that, it proposes
   the entry again.
4. The replica closes the connection as soon as it serves the keys. After that the clients go on,
   and the old primary sends them there.

- If something is wrong before the third step, nothing has happened: the clients go on, and
  the one who has sent the command hears why. The same goes if the replica does not get the
  rest in time (5 seconds), or closes the connection.
- If the others do not agree within 2 seconds, commands about keys get `-CLUSTERDOWN The cluster is
  down`, as with a primary that is cut off (ADR-0039). Until then they wait.
- `CLUSTER FAILOVER` needs the primary. If that can't be reached, the command is refused. With `FORCE`, the
  replica goes on without it, and whatever it lacks is lost.
- The question and its answer go over the port from which the replica copies. So they have the
  same protection (`cluster_tls`, `cluster_secret`).

## Rejected Alternatives

- **The replica proposes, and the primary only holds up its clients**, as in Redis. The primary has
  to let them go on at some time, but the replica may still get the place after that, if its
  proposal was on its way for that long. Then everything is lost that the clients have written in between.
  Only the one that proposes knows whether anything can still come of it.
- **Everybody holds up the clients with `CLIENT PAUSE` first.** That is what the upgrade command did. It takes
  five commands to two nodes in the right order, and a guess how long all of this takes. If it
  takes longer, writes are lost, and nobody notices.
- **The primary holds up its clients at once.** If the replica takes nothing at that moment, all of them would
  wait for 5 seconds, and for nothing.
- **It refuses writes meanwhile.** All clients would have to try again, and many do not. To wait for some
  milliseconds is what they do anyway.

## Consequences

- `CLUSTER FAILOVER` loses nothing that was confirmed. In the same test as above, clients had to wait
  for about 20 milliseconds, and nothing was lost of 1.9 million writes.
- The reply to the command comes when it has happened, and not before that, as it is in Redis. If it
  is an error that begins with `CLUSTERDOWN`, nobody knows yet. All others say that nothing has
  happened.
- Replies to writes that are still on their way to the client when the replica gets the place are sent, unlike those
  of ADR-0039, because the replica has all of these writes.
- What ADR-0039 says about `CLUSTER FAILOVER`, that a primary goes on until its time is over if it can't be
  reached, is only true for `FORCE` now.
- If the primary hears nothing from the others in the third step, it serves nobody although it still has its
  place, maybe. Before that step it makes sure that it is in contact with the majority, so this takes a
  failure in just these milliseconds.
- If the replica fails in just these milliseconds, the old primary is the replica of a node that is gone. It
  has everything, and `CLUSTER FAILOVER FORCE` gives it its place back.
- Slots that are just coming to the primary from another node (`CLUSTER SETSLOT ... IMPORTING`) are not held up.
  Whatever comes too late is still at the node that has the slot.

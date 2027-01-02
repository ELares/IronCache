# Design: Replicas that get what has changed

Issues: #77 (replication), #365 (what a primary knows about its replicas).
Decisions: ADR-0026 (replication is asynchronous, and `WAIT` limits what can be lost
without being strong consistency), ADR-0036 (a replica copies a whole node), ADR-0037
(it gets what has changed, not a log of writes), ADR-0038 (a primary that was started
again asks its replicas first), ADR-0039 (a primary that is cut off stops), ADR-0042 (a primary
hands over its place itself), ADR-0046 (the owner of a slot gives it away itself). Related: REPLICA_READ.md (#147, reading
from a replica), CONTROL_PLANE.md (#73, the Raft log, which says who copies whom),
MIGRATION.md (#75), LIVE_UPGRADE.md (a new process copies the old one in much the same
way), #78 (an opt-in tier with strong consistency, which is not built).

## Goal and scope

In a cluster with Raft (`cluster_mode = "raft"`), a node can be the replica of another
one. It has a copy of all its data, which is a moment old, and it can take its place. This
document is about how the copy is made and kept up to date, how the nodes know how far it
is, and what can be lost. The same connections bring slots to a node that they are about
to move to.

This is what the code does (`crates/ironcache/src/replication/`, `crates/ironcache-repl`,
and `follow.rs` in `crates/ironcache-store`). An earlier version of this document described
a log of writes with a ring buffer that goes to disk. ADR-0037 says why there is none. How
to set up and run replicas is in DEPLOY.md and UPGRADE.md.

## Design

### Who copies whom

Replication is between nodes (ADR-0036). A replica has a copy of everything that one
other node, its primary, has, and owns no slots. The slot map of the cluster says who the
primary of each node is (`SlotMap::primary_of`), so the replicas of a slot are those of its
owner, also after the slot has moved. Two entries of the Raft log change it: `SetPrimary`
makes a node the replica of another one, and `FailOver` gives all slots of a node to one of
its replicas, which its other replicas and the node itself then copy.

The slot map counts the roles of a node: each time that its primary changes, there is a new
number. Whatever a node does as a replica belongs to one of these numbers, and stops when
there is another one.

### Pairs of shards

Every shard has its data for itself (ADR-0002), and a node gives the slots to its shards in
turn: slot 0 to shard 0, slot 1 to shard 1, and so on. The two nodes can have different
numbers of shards. With `g` as the greatest common divisor of both numbers, shard `i` of the
primary and shard `j` of the replica have slots in common if `i` and `j` leave the same
remainder when they are divided by `g`. Each of these pairs has a connection of its own.

| Primary | Replica | Connections |
|---|---|---|
| 4 shards | 4 shards | 4, one for each shard |
| 2 shards | 4 shards | 4: 0-0, 0-2, 1-1, 1-3 |
| 2 shards | 3 shards | 6, every shard with every other one |

No shard waits for another one, and nobody has to put in line what they send. So there is no
order between the connections either, and the shards of a replica can show different moments.

The shard that copies opens the connection. The other node listens on its client port plus
20,000 (minus 20,000 if the client port is above 45,535). The first 18 bytes only say which
shard the connection is for, and it is given to that one. Everything after them is encrypted
with `cluster_tls`, and with a `cluster_secret` both ends prove that they know it, before one
of them says anything else. Then the shard says who it is, for which node that is, and what it
wants. It gets that if the slot map of the other node says that it is a replica of this one, or
if the node has the slots that the other one asks for. If another node has the address by now,
that one says so, and nobody takes it for a sign of life of the right one. The messages are
described in `crates/ironcache-repl/src/wire.rs`.

What clients publish goes to the same port of the other nodes, but on connections of its own (SERVER_PUSH.md).

A replica does not know how many shards its primary has when it connects for the first time,
or after the primary was started again with another number. So the answer has that number, and
the replica connects again with what it has learnt.

### Names of keys, not a log

The store does not keep a list of the writes for its replicas. For each shard that copies from
it, it keeps the names of the keys that have changed since that one last had everything. What
is at a key is looked up when it is sent.

- A key that is written to a thousand times in the meantime is sent once, with its last value.
- A replica that is slow or far away costs its primary a list of names, and nothing else.
- If the names take more than an eighth of the memory that the shard uses (at least 1 MB, at
  most 64 MB), the shard forgets them and sends this database from scratch.
- `FLUSHALL` is one message for each database.
- A replica never decides on its own that a key goes. When the time of a key is up, the replica
  does not show it any more, and the primary removes it and says so. A primary that was started
  again cannot name the keys that it has left out when it loaded its data. So with every unit it
  also says up to which deadline it has no key any more, and the replica removes those that it
  still has. The clock of the replica does not matter for that.
- That also goes for the fields of hashes, and for these the primary says nothing else. The
  replica has their deadlines, and leaves out what is over until then.
- Only the primary evicts keys, so a replica needs as much memory as its primary.

A key is sent in the format that it has in a snapshot, with its encoding and its deadline.

### Large collections

Mostly a command changes a few elements of a collection, and the replica has all the others already.
So if a collection takes 1 KB of memory or more, the store also remembers what has changed in it, and
only that is sent (`crates/ironcache-repl/src/part.rs`).

- Of a hash, a set or a sorted set, it remembers the names of the elements that have changed, and
  what those are now is sent. As with keys, an element that changes a thousand times in the meantime
  is sent once.
- The elements of a list have no names, and their places change as soon as something comes or goes in
  front of them. So the store counts how many elements next to each other are still there, and how
  many have gone and come on both sides of them (`crates/ironcache-store/src/kept.rs`). Those that
  have come are sent. For a queue, that is only what is new in it. If something changes in the middle,
  everything in front of it counts as new, or everything behind it, whichever is less. So one such
  change can cost half of the list, and several of them more.
- No command has to know about that. If there is a replica, a command that changes such a collection
  gets it in a wrapper that writes down what happens (`crates/ironcache-store/src/touched.rs`).
- It only works if the replica has the rest of the collection as the primary had it. So all of it
  is sent in the first copy, if the key was set anew, and if the replica only knows that there may be
  a difference (after a failover or a restart, see below).
- A key whose time is up is sent as well, as long as the primary has it. What is sent can be from a
  while ago, and if a command has given the key another deadline since then, only that comes next. The
  replica hides such a key until it hears that it is gone.
- After a broken connection, the primary does not know how much of the last unit has arrived. For
  names that does not matter, but nobody may take the same three elements from a list twice. So then
  the list is sent as a whole.
- All of it is also sent if more than a quarter of the elements with names have changed, if nothing of
  a list is left, and if the names of all changed keys and elements take more memory than they may.
  Then the shard first forgets the names of elements, and only if that is not enough, those of keys.
- Below 1 KB, the primary has little or nothing to gain from it (measured, ADR-0037).

The replica checks what it gets, because it also hears how many elements the collection has, or how
many a list had before. Fields whose time is up do not count, since maybe only one of the two nodes has
removed them so far. If the replica has another number, or no such collection at all, it connects again,
says that this key is different here, and gets all of it. Until then, clients can't read from it. This
should only happen if the clocks of two nodes differ, or if one of them is set back: a key whose time is
up is left out by one of them, and goes on living at the other one.

Strings, and all keys of slots that move to another node, are always sent as a whole.

### Units

What is sent belongs to a unit: some keys, and then a mark that says "with this you have
everything up to the change number *n*". The replica applies a unit as a whole. Its clients
see what was there before it or what is there after it, which are two states that the shard of
the primary had at some moment. Transactions are never there by halves as far as they are
about this shard: the last keys of a unit are looked up in one go, while no transaction is
halfway.

There is one unit on its way at a time. The next one begins when the replica has confirmed
it, and after a pause that is ten times as long as the clients of the primary had to wait for
the last one, at least 1 and at most 100 ms. Nobody pauses while a client waits in `WAIT` for
what is missing.

A lot may have changed since the last unit. Then only a part of the keys is looked up in one
go: 256 KB at first, and four times as much each time that this was not enough, up to 16 MB.
The rest is sent while clients go on writing, and after that the keys that have changed in the
meantime, which are mostly fewer. If a key changes before its turn has come, it is only sent after
that. So everything that is sent is as it was at the moment when its name was taken from the list.
The largest value does not count for this, since the clients have to wait for it in any case.

While the rest is sent, the clients have their turn after every 256 KB. But if a hundred of
them have something to do all the time, such a turn can take 20 ms, and more may change in it
than was sent before. So a copy has its share of the time: after a turn of the clients, it may
work a third as long as that took, for up to 4 MB or 20 ms. If a shard works on several copies,
each of them gets less, and all of them together never get more than a third of the time. The
same goes for the shard that applies what comes, since it can have clients as well.

If 16 MB are not enough either, clients may change more than can be sent in the same time, and
this could go on for ever. So a unit ends there: the tables with the rest of its keys are
frozen, as for a snapshot, and the unit gets what they have at this moment. Until that is sent,
a write to one of them copies the table first.

A replica keeps up to 8 MB of a unit in memory until it is complete. If there is more, it
applies the unit piece by piece, and nobody can read from it until that is over. If its primary
fails in this moment, it takes its place with what it has (see "What can be lost").

If there is nothing new, there is an empty unit every second. A replica that has heard nothing
for 10 seconds connects again. A primary that has heard nothing for 30 seconds closes the
connection.

### The first copy

A replica that has nothing yet removes whatever it has. Then it gets the tables of the store,
one after the other. (By default, every database of a shard has 256.) They are read by a thread of
their own while the shard goes on, in the way in which snapshots are made: a write to a table
that is being read makes a copy of this table first. The names of keys that change meanwhile
wait until the last table is done. So the first copy ends, however much clients write.

Until then, the replica sends its clients to the primary, and it does not save anything: `SAVE`
and `BGSAVE` answer `-LOADING`, and the last snapshot stays on the disk, since it has more than
the memory at this time. Questions about all keys get the same answer: `SCAN`, `KEYS`, `DBSIZE`,
`RANDOMKEY`, `CLUSTER COUNTKEYSINSLOT` and `CLUSTER GETKEYSINSLOT`. From the answer to one of them,
nobody could tell that something is missing. The replica never needs memory for two copies.

### When a connection breaks

The shard of the primary goes on remembering names for a replica that is away, and knows which
of them were on their way. If the replica comes back within five minutes, it gets these again, and
then everything that has changed since. It is the same if the primary itself was cut off, and has
closed the connection because of that.

It begins from scratch if it has another number of shards now, or if more was on its way than
names: a whole table, or more than 64 MB of them. If one of the two was started again, see "When a
node was started again" below.

### When the primary is another one

After a failover, the other replicas have nearly everything already that the new primary has: all of them were copies of the
same node. So they keep it, and only get what can be different (ADR-0049, `replication/history.rs`).

1. As soon as its copy is complete, every shard of a replica notes which keys change. These notes form rounds of at least a
   quarter of a second. At the beginning of each round, the shard notes how much it has of its primary: the run, and for
   each shard of the primary the number of the last change.
2. When a replica connects to its new primary, it says how much it has of the old one. The shard there looks for its last
   round that began with no more than that. It answers how much of the old primary it had itself, and will send what it has at
   all keys that have changed since the beginning of this round.
3. The replica looks for its own last round that began with no more than what the new primary had, and names all keys that
   have changed here since then. It gets what is at these keys, too. Otherwise it would keep what it has got in the last
   moment, and the new primary has not.
4. From here on it is as after a broken connection. Clients can't read from the replica until the first unit is there.

If neither of the two shards has noted a key, both have there what the old primary had at the last change that both have got.
For this to be true, a shard also notes the names of keys that its primary says are gone, if they have never been here: the
other replica may have them.

The replica begins from scratch if nobody has these notes any more: the names take up to 1/64 of the memory that the shard
uses (at least 256 KB, at most 8 MB, and four times as much for the last three rounds), and the new primary forgets them after
five minutes. So it does if the replica has emptied a database since its round began, because nobody knows then which keys the
new primary may still have there.

**The old primary** is a replica now. It goes on in the same way if its process still runs, for example after a `CLUSTER
FAILOVER`, or when it was cut off for a while. What it has is everything up to its own last change. After a `CLUSTER
FAILOVER`, the new primary has all of that, too. Otherwise it may lack the last changes. The old one knows the names of these
keys without any rounds: a primary keeps them for each replica until that one has confirmed that it has everything (see
above).

### When a node was started again

A snapshot also says what the data in it is (PERSISTENCE.md, `what_a_shard_has` in `replication/mod.rs`). For a shard of a
replica, that is how much it has of each shard of its primary. For a shard of a primary with replicas, it is its own last
change. When a shard has loaded its data, it begins its notes with that (see above). So a node that was stopped in an orderly
way goes on with what it has:

- **A replica whose primary is the same as before** says how much it has. The primary still has the names of all that the
  replica has not confirmed, as after a broken connection. The replica has not confirmed anything that is not in its last
  snapshot (see "When a replica is stopped"), so nothing is missing in them.
- **A replica that finds another primary,** and an old primary that has given its place away before it was stopped, do what is
  said above. There are no changes that they would have to name.
- **If a primary was started again and keeps its place,** its replicas say how much they have of its last run, and that is
  what its own notes begin with.

A node begins from scratch if nobody knows any more in which keys it can be different:

- After a crash, its last snapshot is older than what it has confirmed. So its primary does not have all the names any more. If
  the primary was a replica itself until a moment ago, its notes may go back far enough.
- The names are kept for five minutes. If a node was away for longer than that, they are gone.
- What the snapshot says is of no use if the node has another number of shards now, or if it could not load everything.

### How far a replica is

Every shard counts its changes, and a replica says up to which one it has everything. All
figures come from that, and none of them from what was sent:

- `WAIT n ms` takes the numbers of all shards at this moment, and returns when `n` replicas have
  confirmed all of them. In Redis only the writes of this client count. Here those of others
  count, too, so it never promises too much, but it may wait for a little longer. If the node was
  or becomes a replica since the last write of the client, another node has gone on without it, and
  may not have had that write. Then the client gets the same error as in Redis (`-UNBLOCKED force
  unblock from blocking operation, instance state changed (master -> replica?)`), but its connection
  stays.
- A replica also knows how old its copy is, and only shows it to clients as long as it is recent
  (REPLICA_READ.md). When a message has come says little about that: a node that stood still finds what was sent to
  it before. So a replica says with every confirmation what time it is, by its own clock, and the primary sends the last
  such time back with the next unit. The copy is from some later moment than that. So it counts as a little older than it is,
  by about a second if nothing is new.
- `INFO replication` has the fields of Redis. The offset of a primary is the sum of the numbers of
  its shards, that of a replica is as much less as there are changes missing. `lag` is the time
  since the copy was up to date, in seconds.
- `min_replicas_to_write` counts the replicas whose copy is complete and at most
  `min_replicas_max_lag` seconds old. With fewer of them, writes get `-NOREPLICAS`.
- `/topology`, the metrics (METRICS.md) and `CLUSTER SHARDS` show the same.

### What clients can do on a replica

Reading is described in REPLICA_READ.md. Commands that write to a key get `-MOVED` with the
address of the primary, others that write, such as `FLUSHALL`, get `-READONLY`.

This is checked twice. The first time is when the command comes in. But it may have to wait for a
lock, or on its way to another shard, and the node may become a replica in that time. What it
changed then would be lost without a word. So the shard asks again at the moment when it runs the
command. When a node becomes a replica, clients that wait in a blocking command get the answer
that they would get for the same command now. The same goes for a primary that is cut off (below).

### When somebody wants a replica to take over

`CLUSTER FAILOVER`, sent to a replica, gives it the place of its primary, and nothing is lost (ADR-0042,
`replication/hand_over.rs`). It has to have all of its connections, and a copy that is at most three seconds old. Then it
asks the primary, on the port from which it copies, and that one does the rest:

1. If nobody leads the cluster, it waits for that, but for 3 seconds at most. After that it refuses, because nobody could
   agree to it. Then it waits until the replica has everything that has changed by now. Clients do not notice either of the
   two. If this takes longer than 5 seconds, the replica takes nothing at the moment, and the primary refuses.
2. It holds up all commands that write, waits until those are done that have begun, and until the replica has the rest. If
   it still lacks something after 5 seconds, everybody goes on. Otherwise the primary holds up all other commands, too. When
   those are done, it has a lock on all of its data that keeps everybody from writing (TRANSACTIONS.md), and keeps that
   until the end. If something has been written since it asked the replica, that one gets it now. A write that is even
   later has to wait for the lock, and then its client is sent to the new primary.
3. From now on it does nothing with its keys: it counts as cut off (see below). Clients that keep copies of keys have to
   forget them (CLIENT_TRACKING.md). Then it proposes the entry `FailOver`, and the replica may have its place, whether
   this node hears of it or not. So it stays cut off until it knows what has come of the entry. If nobody can say that, it
   proposes it again. After 2 seconds it lets its clients go on, but refuses commands about its keys until it knows.
4. As soon as the replica serves its clients, it closes the connection. Then the old primary lets its own clients go on, and
   sends them there (`-MOVED`).

Until the third step the replica can call it off by closing the connection. In a test with 16 busy clients and all nodes on
one machine, clients had to wait for about 20 milliseconds.

**The replica has to hear of it.** With everything that it confirms, it says whether it has been in contact with the majority
of the nodes within the last second. If not, the primary refuses: maybe only the connection between the replica and the leader
is broken. Then the entry would be decided, the old primary would send all clients to the replica, and the replica would send
them back, for as long as it does not hear the leader. Only a connection that breaks in the very last second is not noticed.

### When a primary fails

**By force.** If the primary is gone, and no replica takes its place by itself, somebody has to decide whether what a
replica has is good enough. The refusal of a `CLUSTER FAILOVER` says how much that is. With `CLUSTER FAILOVER FORCE`,
the replica goes on with it, whatever that is: an old copy, a part of a copy, or only its own last snapshot after a
restart. A majority of the nodes has to agree, as always. `TAKEOVER`, which does without that in Redis, does not exist.

**Unplanned.** The node that leads the cluster hears from all others ten times a second. With its log, it says which of them
have not told it for more than a second that they are well, and for how long. So every replica knows for how long nobody has
heard from its primary, and one shard of it looks at that. Half a second before `failover_timeout_secs` (5, and at least 4)
are over, the replica proposes to take the place. This is the setting of the primary: it writes it to the log of the cluster
when it begins to serve its replicas, so everybody goes by the same time. Three things have to be true:

- Its copy is complete. With `replica_max_lag`, it lacks no more changes than that, as far as this node knows. 0, the
  default, means that the number does not matter.
- It has heard from the leader in the last 3 seconds. Otherwise it may be the one that is cut off, and not the primary.
- It has asked the other replicas for a second how much they have (see "Several replicas" below).

The leader only agrees if it has not heard from the primary for as long itself (ADR-0039). If the primary is gone, but the copy
of a replica is not good enough for its place, the log of that replica says why, a few seconds later.

**It does not matter whether the replica itself hears from the primary.** If it does, but the leader does not, then the
primary has stopped by now (see "When a primary is cut off"), and waiting any longer would help nobody. If the connection
between these two is broken, and the others hear from the primary, that one is well, and what it has taken since then would be
lost. Then the replica goes on trying to connect, and says so in its log. `CLUSTER FAILOVER` does not depend on any of this.

**An old copy.** If the primary fails later, all that it has taken since that connection broke is lost with it. After a
while, this is more than anybody would want to give up without having been asked. So a replica does not take over on its
own if the primary has gone on without it for longer than `failover_max_age_secs` (60; 0 means that this does not matter).
Its log says so, and that `CLUSTER FAILOVER FORCE` does it all the same (ADR-0045).

The time is the difference between two others: how old the copy is, and for how long nobody in the cluster has heard from
the primary that it is well. Every node knows the second one, since the leader says it with its log
(`ironcache-raft-net/src/contact.rs`). A node that was away itself does nothing until it has heard that again. The time
after the failure does not count. A copy that was good enough when the primary failed still is an hour later, if it took
so long until there was a majority again. The value of the replica counts, and it is at least the
`failover_timeout_secs` of the primary, since that one may be gone for so long before anybody takes its place.

**Several replicas.** All of them know at the same moment that it is time, but the copy of one of them may be old, because its
connection has been broken for a while. The newest one is to get the place (ADR-0044):

1. One second before that moment, each replica begins to ask the others: how much do you have of this primary? A primary
   that was started again asks the same (below), and what is the newest is decided in the same way. Nobody waits for the
   answers. Whoever does not say anything, has no complete copy, or is about to stop does not count.
2. If another one has a newer copy, the replica says so in its proposal. The leader only agrees to that one three seconds
   later. By then the others have had their turn, even if one of them has to try it a second time.
3. If the one with the newest copy does not take the place, because it fails as well, the next one gets it that way.

What another replica has also counts for `replica_max_lag`. If several replicas have the same, the first entry in the log
is the one that counts, since the others are no replicas of this primary any more when their turn comes.

How much a replica has is one number for all shards. In the last moment before a failure, each of two replicas can have
something that the other one lacks. So a write is only sure to survive if `WAIT` has counted all replicas that could take
over.

**The old primary** becomes a replica as soon as it hears of that. A node that was cut off hears of all changes in a row,
and may have been a replica for a moment only. So it waits for a second before it changes anything because of its role. Then
it goes on with what it has, and so do **the other replicas** (see "When the primary is another one"). Whatever the new
primary did not have yet is gone then.

### When a primary is cut off

A primary that is cut off from the others can't hear that a replica has taken its place. So it stops before that can
happen (ADR-0039, `ironcache-raft-net/src/contact.rs`):

1. The nodes say with every message between them when they have sent it, and get the last time back that has arrived at
   the other end. So each knows up to when it was in contact with the majority, however long a message was on its way.
2. If that is `failover_timeout_secs` less one second ago, a primary with replicas refuses all commands about its keys
   with `-CLUSTERDOWN The cluster is down`, reads as well. `CLUSTER INFO` says `cluster_state:fail`. Clients that keep
   copies of keys have to forget them. The leader lets no replica take the place earlier than half a second after that.
   If the primary was the leader itself, the others tell the next one with their votes when they had last heard from it, so
   the election does not come on top.
   What comes late is no sign of life for the leader: a message that answers something older than two seconds. In a bad
   network, the last messages of a primary can arrive long after it has stopped. The time of such a message does not go back
   to its sender either, or that one would go on although the leader does not wait for it.
3. If it goes on for another second, clients that wait in a blocking command are sent away.
4. The connections with the replicas stay open. So what the primary has confirmed just before still gets to them, as far as
   the network lets it through. But it does not tell them any more that this is all there is, since somebody else may have its
   place. So a copy gets older from that moment on, and a replica that is cut off together with its primary stops showing it
   to clients after twice the `failover_timeout_secs`.
5. When it is in contact again, it hears of what has happened. If its place is still its own, it goes on with all that
   it has, and its replicas get what they have missed.

It is the same for a machine that stands still for a while: when it goes on, the first command that it finds is refused
already, unless it was only for a moment. It may have stopped right after a write. So before a client gets the reply to
a write, the primary looks once more, and again before each part of a long reply (`LPOP` with a count, for example). If a
replica may have its place by then, it closes the connection instead, as if it had crashed. Then the client knows that it
does not know. (If it is just giving its place away itself, nothing is lost. So the reply waits until that is decided, but
not longer than 2 seconds.) A primary whose shards all hang is replaced, too. It says to the others that it is not well, and
does not serve any more when its shards go on. If only some of them hang, it keeps its place, because a replica can only take
all of it: nobody gets at the keys of these shards until they go on, or until somebody ends the server.

A primary without replicas has nobody who could take its place, so it goes on whatever happens. So does one in a cluster
with only two nodes that vote: neither of them can decide anything without the other one.

### When a primary is started again

Mostly a server is started again at once after a crash, before any replica takes its place. Then it has the last
snapshot, or nothing, and its replicas have more. If it just went on, they would copy that, and lose what they have. So
it asks them first (ADR-0038, `replication/comeback.rs`):

1. It loads its snapshot, and hears from the log of the cluster what its role is, as every node does
   (CONTROL_PLANE.md). If it is a primary with replicas, its shards do not see that yet: clients get `-CLUSTERDOWN`, and
   replicas are told to come again.
2. At the same time it asks every replica on the port from which it is copied: how much do you have of me? The answer is
   the number of a *run* and a position in it, or nothing. The run is the one in which the primary was when the copy was
   made. Every start of a server begins a new one with a greater number. The manifest of its own snapshot has the same
   two numbers. A replica also says this by itself whenever it tries to connect to its primary, at least once a second.
3. When all have answered, or after `failover_timeout_secs` (at most 10 seconds), it compares. The log says in which run
   it has served its replicas for the last time. Data from this run is newer than any other, and otherwise the greater
   run and the greater position count.
4. If a replica has more, the node proposes to give its place to that one, and becomes a replica itself. Otherwise it
   proposes an entry that says in which run it serves now, and as soon as that is applied, it does. It asks again and
   again until then, and a replica only gets the place if it has just answered, because another one may be gone by now.

A failover that a replica proposes because the primary says nothing names the run that this replica knows. If the
primary has written another one to the log in the meantime, that failover comes too late, and has no effect. So a
primary that is allowed to go on cannot lose its place because of something that was decided before.

If nobody listens at the address of a replica, it may not be running. Then it has nothing, for a copy is only in memory, and
nobody waits for it. But it may also be somewhere else now, and the cluster has not heard of it. Then it comes by itself. So
the primary only goes on without it if the others have not heard from it for 3 seconds either. If it does not know that,
because the cluster has just got a new leader, it gives the replica 2 seconds to come. The same goes for an address that
another node has by now. If a replica that has moved gets the place, clients find it when the cluster has noticed where it is.
That takes some seconds (CONTROL_PLANE.md, "Between the nodes").

A replica that is there but says nothing may hang, or be cut off. The primary waits for it until the time in step 3 is over.

A primary without replicas goes on at once. But if some of its slots are about to move to another node, it has to write
its new run to the log before it does: what it had said in its last run about these slots may still arrive ("Slots that
move" below).

### When a primary is stopped

A primary that is told to stop gives its place to one of its replicas first (ADR-0043,
`crates/ironcache/src/replication/leave.rs`). That goes as after a `CLUSTER FAILOVER` ("When somebody wants a replica to
take over" above), only that the primary chooses the replica itself: it asks them how much they have, the one that lacks the
least first. One that does not have a complete copy yet, or does not answer within a second, is asked again later. One that
is about to stop itself does not get it.

Nobody has to wait while the replica gets what it lacks at this moment, and mostly that is very little. But the primary waits
only one second for that. Then it holds up all writes until a replica has everything. If a large string or list changes all the
time, a replica gets all of it again and again, and would never have everything otherwise. If there are several replicas, each
of them has a second in turn, and nobody can write anything in between. A replica that takes in a large value has no time for
questions, so one that is connected but does not answer keeps the writers waiting as well. (If it hangs, that lasts until the
time below is over, but its connection is closed after 30 seconds in any case.) Should it turn out that none of them can
have the place at the moment, for example because the primary is cut off, the clients go on until that changes.

It tries this for `shutdown_failover_timeout_secs`, but it does not wait if no replica is connected, or if all of them
are about to stop. Everything else that belongs to a stop comes after that, so its clients notice nothing before it is a
replica. `SHUTDOWN NOW` is without all this.

So nobody has to wait either if all nodes are restarted one after the other, as long as each one has a complete copy again
before the next one is stopped. That is why a replica says that it is not ready (`/readyz`) before it has one. A rolling update
of Kubernetes waits for that, and so does whoever moves the pods away from a machine (`kubectl drain`) if there is a
PodDisruptionBudget. Mostly it only takes a second or two, because a node goes on with what it had when it was stopped.

### When a replica is stopped

Before a node that is told to stop takes its last snapshots, it ends its copying, and from this moment on it confirms
nothing any more. So whatever it has confirmed is in its last snapshot, and whoever counts on that is right also after all
nodes were stopped: a client that has waited for it (`WAIT`), and a primary that has given it its place.

It does not take the place of its primary by itself any more either. That one may have been stopped, too, but a little
later. Then it has saved more.

### Slots that move

A slot can move to another node while clients use it (ADR-0046). The nodes agree on that through the Raft log
(`MoveSlots`), so all of them know the same: this slot is about to move to that node
(`crates/ironcache-cluster/src/moves.rs`). Who has it now is not part of this. It is whoever owns the slot, also after a
failover. REBALANCE_APPLY.md describes the commands that begin many moves at once.

The shards of the new node open connections as those of a replica do, but only for these slots
(`crates/ironcache/src/replication/import.rs`). First they remove what they have in them, so nothing can come back
that was left from an earlier attempt. Then they copy the keys, and whatever changes in them. Until the slot
has moved, its owner serves all of its keys, and the new node sends clients there (`-MOVED`).

Every move has a number: that of the entry in the log that began it. If a move is called off (`KeepSlots`) and
begun again, it has a new one. A copy says which numbers its slots had when it began, and is no good for a move with a
greater number. So a copy that has missed the time in between is never taken for a complete one. It is the same if
the owner of the slot fails and a replica takes its place, because that one may not have had everything.

Slots that begin to move later get a copy of their own, and the others go on. When the nodes agree that a slot
belongs to the new node, nothing is applied to it any more from this moment on.

What comes counts for the memory limit of the new node, like everything that clients write there. If the node is over
`maxmemory`, it evicts keys before it takes more. If it may not evict anything, it gives up: it removes what has come so far, and
begins again after a second, then after two, and so on, up to 5 minutes. A part of the slots is of no use to anybody, and the
clients of this node could not write anything as long as it is there. Before it removes anything, it asks the owner to begin from
scratch, because that one refuses this while it hands over the slots (see below). (A replica takes whatever its primary has.)

When the new node has everything, it is the owner that makes the switch, because only the owner can hold up its clients
(`crates/ironcache/src/replication/export.rs`). It goes like handing over a place ("When somebody wants a replica to take
over" above):

1. It waits until the new node has everything that has changed up to now. Nobody has to wait for that.
2. It holds up all writes. When those that have begun are done, nothing changes any more. It waits until the new node has
   the rest, and has said so after this moment. Then it holds up all other commands as well, and has the lock on all of its
   data until the end. If something has been written since it asked the new node, that one gets it now.
3. From now on it does nothing with these slots, and clients that keep copies of their keys have to forget them. Then it
   proposes an entry that gives the slots away (`HandOverSlots`), with the numbers of their moves and its own run. So
   nothing comes of it if somebody has called a move off in the meantime, if the owner was started again, or if a replica
   has its place.
4. With everything that the new node confirms, it says how many of these slots are still on their way, as far as it knows.
   When it has heard that they are its own, the clients of the old owner go on. It sends them there.

The new node also says whether it has been in contact with the majority of the nodes within the last second. If not, it gets
nothing, for the same reason as a replica (see above), and the old owner goes on.

After the third step the new node may be the owner, although the old one has not heard of it yet. So the old one refuses all
commands about these slots with `-CLUSTERDOWN The cluster is down` until it knows what has become of them. If that takes
longer than two seconds, the clients go on with all other slots. In this time the new node gets no copy from scratch
either. It would begin with removing what it has, and it might be the owner before it has everything again.

Slots that move to the same node change their owner together if they are ready within five seconds, so the clients have to
wait only once. A client that waits for a key in one of these slots (`BLPOP`) gets `-MOVED`. A transaction with a watched
key in one of them is not executed: what happens to this key from now on, the old owner does not hear.

If something goes wrong before the third step, the owner goes on with the slots, and tries it again later: after one second,
then after two, and so on, but at least every 30 seconds. The log says why.

When a slot has moved, the old owner still has its keys. If a move is called off, the new node has some of them. All nodes
note which slots of a node that is about (`crates/ironcache-cluster/src/leftovers.rs`), and that node removes the keys
(`crates/ironcache/src/replication/leftovers.rs`). After each step of about a millisecond, a shard serves its clients for
nine times as long. The note stays until the slot comes back, so a node that was started again with an old snapshot removes
them once more. Keys are only removed if another node has them as well. After a `CLUSTER DELSLOTS` they stay where they are.

If somebody empties the new node (`FLUSHALL`), the keys that are on their way there stay. Only their owner can remove them.

## What can be lost, and other limits

- **Writes that the replica did not have yet when its primary failed.** That is what asynchronous means
  (ADR-0026) [redis-cluster-async-replication]. With `WAIT` for all replicas, a client knows that a write is not one of
  them. If it only waits for some of them, another one may take over, but mostly that is the one with the newest copy.
- **What a primary has taken while its only replica had no connection with it,** if it fails then, and this was not longer
  than `failover_max_age_secs`. `min_replicas_to_write` prevents that, too.
- **What a primary takes between the moment when it is cut off and the moment when it stops,** if a replica
  has its place after that. This is up to one second less than `failover_timeout_secs`. With
  `min_replicas_to_write` it can be shorter: such a primary takes no writes any more after
  `min_replicas_max_lag` seconds.
- **Everything that a replica lacks if it takes the place of its primary with `CLUSTER FAILOVER FORCE`.** Nobody asks the
  primary. If it is still there, and only can't be reached, it goes on until its time is over. As soon as it hears of the
  failover, it copies the new one, and what only it had is gone.
- **The last writes of a primary that was stopped without giving its place away,** because no replica could have it in time,
  or because of `SHUTDOWN NOW`. They are in its last snapshot. But if a replica takes its place before it is back, that one's
  copy counts.
- **What only a replica has that does not answer** when its primary is started again. The primary waits for it for
  `failover_timeout_secs`, but at most for 10 seconds, and then goes on without it.
- **What came after the last snapshot of the primary, if all nodes were started again.** Then nobody has it in memory any
  more. A replica may have saved a newer snapshot, but it does not load that to take over.
- **Parts of a transaction over several shards.** A replica gets every shard for itself. After a failover,
  what the transaction did on one shard may be there, and what it did on another one may not.
- **Parts of what has changed together, if the primary fails while a unit of more than 8 MB is on its way,** for example
  after the connection was broken for a while. The replica has a part of this unit then: some keys as they were at the last
  moment, others as they were before. If an `LMOVE` has moved an element between two lists, it can be in neither of them or
  in both. The same goes for the keys of a transaction.
- **The keys of a slot that has just moved, if its new node crashes** before its next snapshot. It has copied them into its
  memory. The old node does not serve them any more, and has begun to remove them. A replica of the new node copies them,
  too, but it may still lack some after a large move, or be busy with a copy from scratch.
- **Two slots of a replica can show different moments,** if they are on different shards. Two keys of the
  same slot cannot, as long as the primary lives.
- A string is sent as a whole when something in it has changed. With one of many megabytes that changes
  all the time, this is a lot. A long list that changes in the middle can cost nearly as much.
- A node that has crashed mostly makes a new copy, and so does one that was away for more than five minutes. Until that is
  complete, it can't take over from another one.
- If a primary fails for good before the first copy was complete, the replica cannot take its place, and
  has only its last snapshot. A start brings that back.
- Both nodes need the same number of databases.
- There are no keyspace events on a replica for changes that come from its primary.

| What | How much |
|---|---|
| Messages in one piece, and work on a shard before its clients have their turn | 256 KB or 1 ms. After a long turn a third of its time, up to 4 MB or 20 ms |
| Keys that are looked up in one go at the end of a unit | 256 KB, then 1, 4 and 16 MB; what is left then comes from frozen tables |
| Pause between two units | 10 times the wait for clients, 1 to 100 ms |
| Part of a unit that a replica keeps in memory | 8 MB |
| Names of changed keys for one connection | 1/8 of the memory of the shard, 1 to 64 MB |
| Names that are on their way and could be sent again | 64 MB |
| Names of changed keys that a shard of a replica keeps for the time after a failover | 1/64 of the memory of the shard, 256 KB to 8 MB, and four times as much for the last three rounds |
| How long a new primary, or one that was started again, keeps these names | 300 s |
| Signs of life | every second |
| Silence before a replica connects again, or a primary closes the connection | 10 s, 30 s |
| How long a primary waits after a start for the answers of its replicas | `failover_timeout_secs`, at most 10 s |
| How long a primary with replicas goes on without contact with the majority | 1 s less than `failover_timeout_secs` |
| How long the leader has not heard from a primary before it agrees that a replica takes its place | 0.5 s less than `failover_timeout_secs`; if another one has a newer copy, 3 s more than that |
| For how long a primary may have gone on without a replica that takes its place on its own | `failover_max_age_secs` (60 s) |
| How long the clients of a primary may have to wait while it hands over its place | 5 s for the replica, 2 s for the other nodes, 1 s until the replica serves them |
| How long a primary that is stopped tries to give its place away | `shutdown_failover_timeout_secs` (10 s). After the first second whoever writes may have to wait |
| How long the clients of a node may have to wait when some of its slots move | 1 s for the new node, twice as long each time that this is not enough, but at most 5 s; 2 s for the other nodes; 1 s until the new node has heard of it |
| How long slots that are ready to move wait for others that move to the same node | 5 s |
| How long a primary remembers a shard that is away | 300 s |
| Connections of a node that have only just begun | 256 |

## Open questions

- Large strings: if a part of one changes, all of it is sent. The same goes for the collections in slots that move.
- Going on without a new copy after a crash. The primary would have to keep the names of all that a replica has not saved yet.

## Acceptance and test hooks

- `replication/source.rs`, `replication/target.rs`: each end of a connection against one that the test plays.
  Whatever breaks, and whatever clients do meanwhile, the copy has the same as the shard in the end, byte for
  byte, and at the end of every unit it has what the shard had at one moment.
- `replication/control.rs`: when a replica takes over, and when it lets another one go first. `replication/import.rs`: slots
  that come, and stay away. `replication/export.rs`: how they get to their new node, against one that the test plays, and
  others that agree, say nothing, or have decided something else in the meantime.
- `tests/replicas.rs`: whole nodes with different numbers of shards, each of which is the primary once. Readers
  never see half of a transaction, and no value goes back.
- `replication/history.rs`: made-up nodes with stores of their own write, save, fail, come back, are started again, and take
  each other's place in any order. Whenever a replica has got everything from its primary, both have the same.
- `replication/comeback.rs`: which data is the newest after a start.
- `replication/asking.rs`: nodes are asked how much they have of a primary.
- `replication/hand_over.rs`: what a primary does with its clients when a replica is to have its place, also if the replica
  takes nothing or goes away, or if the others say nothing or do not agree. In `tests/replicas.rs`, clients go on writing
  while the nodes hand over to each other several times. Nothing that was confirmed is lost.
- `tests/cluster_processes.rs`: nodes that crash, stand still, are started again at once, or are upgraded one after the
  other while clients write. Nothing that was confirmed with `WAIT` is lost in a failover or a restart, also if only one of
  two replicas has it, and nothing at all in an upgrade.
- `ironcache-store/src/follow.rs`: whoever passes on all news has the same as the store.

## References

- ADR-0002, ADR-0026, ADR-0036, ADR-0037, ADR-0038, ADR-0044, ADR-0049; issues #77, #365, #147, #73, #75, #78; specs REPLICA_READ.md,
  CONTROL_PLANE.md, MIGRATION.md, LIVE_UPGRADE.md.
- Claims: [redis-cluster-async-replication].

# ADR-0041: A node with nothing in its log asks the others first

Status: Accepted
Issue: #149

## Context

The log says who has a vote (ADR-0040), but somebody has to write that down first. So a node
with nothing in its log took the nodes in its configuration file for the members of a new
cluster, and voted. But it can't tell why there is nothing in its log. It may be one of the
first nodes of a new cluster. Or the cluster has been there for years, and only this node is
new, or has lost its disk.

Raft relies on every node to remember what it has voted for, and what it has confirmed
[raft-overview]. A node that has lost its disk and votes as if it were new breaks that:

- One of three nodes had lost its disk while another one was down. The two that were up were
  a majority again. What the lost disk and the node that was down had decided together was
  forgotten without a word.
- Two of three nodes had lost their disks. The two were a majority, so they could begin a
  second cluster, and the one that still knew everything was left alone.
- A cluster with one node was to get two more, with a larger number of `replicas` in the Helm
  chart. The two new ones were a majority of the three in their files. Afterwards there were two
  clusters, and both said that all was well.

There was a setting for these cases (`cluster_raft_joining`). Somebody had to think of it each
time, and it must not be set on the first nodes of a new cluster.

## Decision

**A node with nothing in its log asks all nodes in its configuration how far they have got.
What it does next depends on their answers.**

- **Nobody has anything.** If all of them are there, and all files name the same nodes, they
  begin a cluster together.
- **Some have a log, and its members are the nodes in the file.** Then this node is one of
  them, and has lost its disk. Whoever leads the others tells it everything. If nobody has led
  them for a while (3 seconds), and all of them are there, it takes part in the election. But it
  votes only for a node whose log goes at least as far as the furthest one of all, and in no
  term that somebody has reached already, since it may have voted in that one.
- **Somebody belongs to a cluster with other members.** Then this node begins nothing. It is let
  in with `CLUSTER MEET`, or it is a member already, and the leader tells it everything.

Four rules make sure that the answers can be relied on:

- All have to answer twice, one round after the other, and nobody may have been started again
  in between. Then there was a moment between the two at which all of them were there. If one
  round were enough, one node could lose its disk after its answer, and what it had said would
  not be true any more.
- Before the node listens to a leader, so many others that know everything have to have said in
  which term they are that one of them has heard of the latest leader. This node may have
  helped to elect that one before it lost its disk, and the leader before may not know it yet.
- The node goes on asking until a leader has sent it all of the log. If it has only got a
  snapshot when that leader goes down, it still lacks the entries after it.
- Until then, the others do not rely on its answers either, except for how far it has got.

## Rejected Alternatives

- **Most of the first nodes are enough to begin a cluster.** Then the one that is missing may
  be the one that knows a cluster that is there already.
- **A node without a log never votes before a leader has told it everything.** That is safe,
  but if most of the nodes lose their disks, there is no leader any more. Without persistent
  disks it is enough if two of three pods are replaced at the same time. The third one knows
  everything, and would wait for ever.
- **Somebody has to give the node its vote back.** The most common case would need a person,
  too: one disk is lost, and all the others are fine.
- **A setting says at each start whether the cluster is a new one.** Nobody can check whether
  it is right. It is still there, for a node that must not begin a cluster in any case.
- **A snapshot is enough to vote again.** In a simulation, such nodes elected a leader that
  lacked something that was decided, and one of them was elected itself.

## Consequences

- All nodes that the files name have to be up once at the same time before a new cluster
  begins. Until then their logs say who is missing. A node that will not come has to be taken
  out of the files. As soon as the cluster has begun, a majority is enough, as before.
- A node that has lost its disk only has to be started again. If all nodes are up, that is
  true even if most of them have lost their disks. Then the cluster goes on with what the one
  knows that knows the most.
- If too many are missing for that, there still is `CLUSTER RECOVER` (ADR-0040).
- Pods that a larger number of `replicas` adds wait until they are let in, and do not begin a
  second cluster.
- A node whose file names no others asks nobody. If it loses its disk, it begins a cluster of
  its own. So the files should name all nodes that the cluster has by now.
- If the file names other nodes than those with a vote, and there is no leader without this
  node, it waits for ever. Then the file has to be corrected.
- Version 0.1.0 does not know the question. While a cluster is upgraded, a node that has lost
  its log waits until the others have the new version, too.
- If the node is started again before it has got all of the log, it takes the part that it has
  for everything. It would have to write down that this is not so.

## Amendment (2026-12-26): if there is a cluster, it says who belongs to it, not the file

By this record, a node went by its file even if there was a cluster already: it only took part if
the members were the nodes in the file. If they were others, or with `cluster_raft_joining`, it
listened to every leader at once. That was meant for new nodes. But a node that has joined long
ago can lose its disk, too, and nobody has changed its file since then. In a simulation, such a
node had helped to elect a leader, lost its disk, and then confirmed entries for the leader before
that one, which had stood still and did not know about it yet. So the cluster decided the same
thing twice. That happened to 1 of 22,000 made-up clusters, and to 4 of 4,000 in which nodes lost
their disks much more often.

Now the file only says whom to ask first.

- The node also asks those that the others name, and everybody who writes to it.
- If anybody has something in its log, there is a cluster, and the one whose log goes on the
  furthest says who belongs to it. Nobody can lead the others who knows less. If this node is none
  of them, it waits until it is let in. If it is one of them, everything is as above, but with the
  members in place of the nodes in the file.
- A node with `cluster_raft_joining` asks as well. The setting only means that it never begins a
  cluster.
- A node that has heard of a cluster says so when another one asks it. So the first nodes only begin
  a new one if none of them knows of one that is there already.

Two of the rules above have become more exact:

- Before the node listens to a leader, more than half of those with a vote have to have said in
  which term they are, this node not among them. (If only one other node has a vote, that one is
  enough.) As long as nobody knows whether the last change of the members is decided, this goes for
  the votes before it as well.
- If more than half of those with a vote have never forgotten anything, this node not among them,
  one of them has everything that was decided. Then only those with a vote have to be there, and it
  does not count what somebody else knows beyond that. Otherwise everybody has to be there who
  belongs to the cluster, since a node without a vote may be the only one that still knows something.

At first, what anybody had in its log counted in any case. Then 2 of 33,000 made-up clusters never had
a leader again. A leader had written something that only a node without a vote had got, and then it
lost its disk. After that it voted only for somebody who knew this, and nobody with a vote did.

So a file that is out of date does no harm any more, as long as one of the nodes in it is still
there. Two things are still true. A node whose file names no others begins a cluster of its own if it
has lost its disk. And if most of those with a vote have forgotten something, and somebody without a
vote knows the most, nobody can lead them. Then `CLUSTER RECOVER` has to go on with that one.

## Amendment (2026-12-26): a node writes down that something is missing

By this record, a node knew only as long as it ran that it had not got everything back yet. If it was
started again at that moment, it took the part that it had for everything, and had a vote. A leader
sends its log in two steps, first a snapshot and then what comes after it, so there is such a moment.

In a test with three real nodes, two of them had lost their logs. They had got back 101 of 133
entries when all three went down. When only these two were started again, they elected one of
themselves, and a slot that had moved belonged to its old owner again. In a simulation in which
nodes often went down at that moment, 20 of 7,000 clusters decided something twice.

Now this is in the log of the node.

- If there is nothing in its log when it is started, a node writes down that something may be missing,
  before it writes anything else. It takes that back as soon as it has everything by the rules above.
- If it is started again before that, it asks the others again, whatever it has by then, and has no
  vote until they have answered. What is in its own log counts like the answer of another node.
- If that does not name any other node, it waits until it hears from one. Whoever has sent it this part
  has more, but may have joined only later. Only `CLUSTER RECOVER` makes the node go on alone.

With this, none of 14,000 such clusters decided anything twice, and the two real nodes waited for the
third one. The last of the consequences above is not true any more.

## Amendment (2026-12-31): a new cluster can have replicas from the beginning

The topology said which node has which slots, but not whose replica a node is. So a new cluster had
none until somebody had sent `CLUSTER REPLICATE` to each of them. If that was forgotten, nobody
noticed before a node was lost, and its keys with it.

- A node in the topology can have `replica_of`, the id of its primary. Like the slots, that is a
  part of the first decision in the log. Later on, only the log counts.
- A replica gives up what it has for what its primary has. If there are keys in its snapshot,
  `CLUSTER REPLICATE` refuses it. Such a node does not begin a new cluster either. It waits, like one
  with `cluster_raft_joining`, and so nobody begins one. A cluster without any logs may be one that
  has lost them, and then the snapshots are all that is left. Which of the two has what counts, only
  a person can say.
- The node does not refuse to start. A replica that has lost only its log has a snapshot, too. It
  gets the log back from the others, and nobody has to do anything.

## Amendment (2026-12-31): the first nodes have to agree on what each of them has

By this record, the first nodes only began a cluster if all files named the same nodes. But the files
also say which slots each node has, and now whose replica it is. Whoever led the cluster first had its
own file decided for all of them. If one file was different, it was chance which one counted. A node
could become a replica that was none by its own file, and give up its keys without having looked at
them first (the amendment above).

- With its answer, a node sends a number that stands for the slots and the primaries of all nodes in
  its file. The first nodes only begin a cluster if it is the same for all. Otherwise their logs say
  which node has something else in its file.
- The number is a hash, so the log can't say what the difference is. Whoever corrects a file has to
  look at both anyway.
- Where the nodes are may differ, as before: a name in one file can be an address in another one, and
  each node tells the others itself where it is.
- A node goes on telling the number when it has begun the cluster, until it is started again. It may
  hear from all others a moment before one of them does, and that one still has to know that they
  mean the same.
- If there is a cluster, nobody looks at the number. The files are out of date then in any case.

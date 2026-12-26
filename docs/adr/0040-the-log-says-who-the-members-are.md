# ADR-0040: The log says who the members of a cluster are

Status: Accepted
Issue: #149

## Context

In a cluster, a majority of the nodes decides who leads, and what is in the log
(ADR-0027) [raft-overview]. So every node has to know which nodes have a vote. Every
change of that was in the log (`CLUSTER MEET`, `CLUSTER FORGET`), but not who had a vote
before the first change. Each node took that from the topology in its own configuration
file.

That only works if all files are the same, for as long as the cluster exists. But files
change when a cluster grows, and never on all machines at once.

- A cluster of three was to get four more nodes. Their files named all seven, as the guide
  says. Two of them were let in with `CLUSTER MEET`. When the first three were stopped, the
  other four elected a leader, although two of them did not belong to the cluster yet, and
  gave a slot to one of them. The first three, started again on their own, gave the same
  slot to another node. Both was decided by what each side took for a majority.
- One of three nodes was started again after its file had got two more nodes. From then
  on it waited for the votes of three out of five, while the others went by two out of
  three.

## Decision

**The first leader of a cluster writes down who the members are, as the first entry of
the log. From then on only the log counts.**

- The entry (`EntryPayload::Members`) names all nodes with a vote, and those that only get
  the log so far. The leader takes them from its file. After that, they change by one node
  at a time, as before.
- Like every change of the members, the entry counts from the moment at which it is in the
  log of a node, whether it is committed yet or not.
- It also has a number for the cluster, which is drawn at random. So two clusters can be
  told apart, whatever their nodes are called.
- What a file says about votes only counts until a node has this entry, or a snapshot that
  names the members.
- A node that is to join an existing cluster (`cluster_raft_joining`) does not take
  anything about votes from its file. Until it has heard from a leader who the members
  are, it neither votes nor wants to be elected.
- A node that has been let in gets a vote only when it has some of the log. Otherwise it
  would count for a majority, and could not vote.
- A cluster that an older version has begun has no such entry. The first leader of this
  version writes down the members as its own log and file say, and gives the cluster its
  number.

## Rejected Alternatives

- **All files have to be the same.** Nothing can check that, and they can't be while a
  cluster grows.
- **One entry for each of the first nodes that gives it a vote.** The first of these entries
  would have to be decided by a single node. But then each of the first nodes could begin a
  cluster of its own.
- **Each node keeps the list from its file at its first start.** Then a later change of
  the file does nothing, but the lists of two nodes can still be different.
- **A node without a log only votes for nodes in its file.** That does not help the ones
  that have a log, and it does not make their majorities the same.
- **The first leader waits until all nodes have this version** before it writes the entry.
  It can't know what a node runs that is down, and a cluster would go on with the fault for
  as long as one of them is.

## Consequences

- Who has a vote does not depend on the files of a running cluster any more. To change it,
  there are `CLUSTER MEET` and `CLUSTER FORGET`. The files still say where the nodes are.
- The files of the first nodes still have to agree when the cluster begins. If they do not,
  two clusters can begin side by side. With the number of the cluster, nodes will be able to
  ignore the messages of another one, which they can't yet.
- A node that joins shows no voters (`ironcache_raft_voters` is 0) until it has heard from
  the cluster.
- Older versions can't read the entry. While a cluster of theirs is upgraded one node after
  the other, a new node can only lead if most of the others are new as well. Then the old
  ones hear nothing new until they are upgraded, too. No nodes should be added meanwhile.

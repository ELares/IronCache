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

## Amendment (2026-12-26): a node ignores what another cluster says

To Raft, the first entries of two clusters are the same: the first one of the first term.
So if a node had been a cluster of its own before, and then got a new configuration or a
`CLUSTER MEET` without losing its old log, it followed the leader of the other cluster. But
it went on counting the voters of its old one, which was only itself. It said that all was
well, and decided on its own who has which slots.

Now every message between nodes says which cluster it is about, by the number from the first
entry of the log.

- A node is certain of its cluster once this entry is committed, or once it has a snapshot
  that names the number. It stores that. From then on it refuses every message about another
  cluster, and nothing changes because of it. Its own log says so, and the sender hears it.
- Before that, it takes what any leader sends. If two nodes have led a new cluster one
  after the other, both may have written the entry, and only one of the two will stay.
- Whoever asks for a vote, or sends entries, names the cluster of its own log. The answer
  names the same one, whatever the other node belongs to, and it counts only if that is
  still the cluster of the log. If answers were not checked, a vote for the leader of one
  cluster could count for that of the other. In a simulation of two clusters whose
  messages all got to the other one, too, that happened to 1 pair in 100.
- Messages that say nothing about it are taken. Older versions send them.

Two clusters can still begin side by side if the files of the first nodes do not agree.
But they stay apart, and the logs of their nodes say so.

## Amendment (2026-12-26): one node can go on alone

If most of the nodes are gone for good, or have lost their logs, nobody can win an election
any more: those without a log do not know who the members are, and give no votes. All that
was left was to take the data out, and to start again without a cluster. With exactly two
votes, the node without a log could be started as one of the first ones of a new cluster. It
gave its vote then, but without knowing whether the other one still went by the right list.

- `CLUSTER RECOVER` tells one node to go on alone. All entries in its log count from now on.
  It writes a snapshot of that state, with a new number for the cluster, and with itself as
  the only member. The others join it like new nodes.
- It is refused if the node hears from a leader, or has no log.
- So a cluster may have a snapshot at its beginning, not the entry with the members. In both
  cases one write says who the members are.

What else was possible:

- **A node without a log votes if that can do no harm.** With an even number of votes, one
  such vote more than half would be safe if the members never changed. But a candidate may go by
  an old list. Two nodes let in a third one while the first of them is cut off, and the second
  one loses its log. The first one still believes in two votes, and would win with that of the
  second one, without what the other two have decided.
- **A node goes on alone after some time.** It can't tell whether the others are gone, or only
  cut off from it.
- **An option at the start.** The node would have to be stopped, and it may have keys that are
  not saved.

## Amendment (2026-12-26): how a cluster begins

What this record says about the first nodes has changed with ADR-0041. A node with nothing in its
log does not go by its file at once, but asks the others first. So if the files of the first
nodes do not agree, no cluster begins, and the logs say why.

## Amendment (2026-12-27): it asks the others before that

`CLUSTER RECOVER` did what it was told. Whoever sent it had to find out which of the nodes that
were left knew the most, and to send it to one of them only. A mistake cost decisions of the
cluster, or made two clusters out of one.

- The node asks all members that it knows who they are now, while it waits for a leader.
  Whoever does not answer within 3 seconds is taken for gone.
- It is refused if enough of them answer to elect a leader, if one of them has more in its log,
  or if one belongs to another cluster, which mostly is one that has got the same command
  before. The error names that one.
- Who has a vote is up to the one with the most in its log. Nodes that have lost their logs do
  not count as votes, since they give none before they have heard from everybody.

What it can't find out is whether those that do not answer are really gone. If two nodes that
can't reach each other, or two at the same moment, get the command, there still are two
clusters.

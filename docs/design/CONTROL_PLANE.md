# Design: Raft control plane for the authoritative slot map

Issue: #73. Decisions: ADR-0025 (cluster partition map and slot ownership),
ADR-0011 (single-node-first, slot-ready layout), ADR-0012 (scale-out targets),
ADR-0002 (shared-nothing; per-shard slots are the migration and execution unit).
Related: #70 (client
cluster contract), #75 (slot migration), #68 (clustering umbrella).

## Goal and scope

One authoritative answer to "which node owns slot N right now, and at what config
epoch." The Redis-compatible baseline gossips a per-node served-slots bitmap on a
cluster bus at base_port+10000 [redis-cluster-bus-port], which has no linearizable
arbiter and whose bitmap size caps the design near 1000 masters
[redis-cluster-why-16384]. This folds the slot map, config epoch, membership
roster, and replica promotion into a small in-binary Raft group; config changes
flow only through Raft. Scope is the control plane: the slot->node map, epoch,
membership commit, and promotion. Out of scope: the partition layout itself
(ADR-0025), the data-plane failure signal (#74), and per-slot data migration
mechanics (#75).

## Design

### Raft group and the replicated state machine

- A single Raft group owns the authoritative state; Raft is the
  multi-Paxos-equivalent decomposition into leader election, log replication, and
  safety [raft-overview]. The replicated state machine is exactly the config: the
  slot->node map of ADR-0025, the monotonic config epoch, the membership roster,
  and replica role assignments. No user data ever passes through the log, which
  keeps the blast radius config-sized and the log small enough to snapshot cheaply.
- Every node of the cluster has a vote. One that has just joined gets the log without having one (a learner),
  and its vote as soon as it has everything that the leader has. So the more nodes there are, the more of them
  have to confirm each change. The first plan was that three to five nodes vote, however many others there are
  (ADR-0012 aims at several thousand). That is not built. Who votes is in the log itself (ADR-0040).

### Config epoch and committed-map projection

- Every committed change bumps the config epoch monotonically. CLUSTER SLOTS and
  CLUSTER SHARDS are pure projections of the committed map at the current epoch
  (#70), never of in-flight log entries, so a client never observes a slot owner
  that Raft has not committed. The epoch is the tie-breaker for stale clients: a
  MOVED carries the destination at the committing epoch.

### After a start

- The commit index is not stored, as in the Raft paper. So a node that has just started knows its log, but not
  which entries of it are committed. When it learns that from the leader, it applies all of them again, and so it
  goes through every role that it has ever had. Nobody may act on those. The slot map that the shards look at
  therefore stays as it was at the start until the node has caught up (`ConfigSm::held_back`): it has no slots and
  knows nobody else.
- It has caught up once it has applied what its leader says is committed, if that includes an entry of the leader's
  own term. A new leader does not know at first which of the older entries are committed, and says so by its commit
  index: that is 0 if the leader has just started, too. With the first entry of its own term it knows all.
- Until then the node refuses every key with `-CLUSTERDOWN Hash slot not served`, and `/readyz` says that it is not
  ready. So a node that cannot reach the others when it starts takes no write that would be lost: they may have
  given its slots to another node. A node that is alone in its cluster knows everything as soon as it has elected
  itself.
- For a primary with replicas this goes on for a little longer. They may have newer data than it has loaded, so it asks
  them first. Then the log either has a failover to one of them, or an entry (`ConfigCmd::Serves`) that says in which
  run of its process this node serves from now on (ADR-0038, REPLICATION.md).

### Membership and promotion go only through Raft

- Adding, removing, or promoting a node is a Raft proposal, not a gossip event.
  This replaces the eventually-consistent, "last failover wins" posture of an
  external Sentinel quorum [redis-sentinel-quorum-vs-majority]: one quorum, one
  source of truth, and no second arbiter to disagree. A replica proposes to take the
  place of its primary when it has heard nothing from it for too long and has a
  complete copy, or when an operator asks it to (REPLICATION.md). That is one
  committed entry, which gives it all slots of the primary and bumps the epoch, and
  which has no effect if it is no replica of this primary any more when its turn
  comes.
- The leader does not take such a proposal if a replica makes it on its own, and the
  leader has heard from the primary itself not long ago. It says how long the replica
  has to wait. A primary that hears nothing from the majority stops before that time is
  over, so there is no moment at which two nodes serve the same slot (ADR-0039,
  REPLICATION.md).

### The beginning of a cluster

- Every node of a new cluster starts with the same topology in its configuration. It says who votes, which all of them
  have to know before anything can be decided. The first leader writes that down as the first entry of the log
  (`EntryPayload::Members`, ADR-0040). From then on, a node goes by its log, whatever its configuration says. This entry
  also gives the cluster a number, drawn at random.
- A node with nothing in its log can't tell whether it is one of the first nodes of a new cluster, or has lost its disk, or
  is to join a cluster that is there already. So it asks the others how far they have got, and who belongs to the cluster
  (ADR-0041, `crates/ironcache-raft-net/src/roll_call.rs`): the nodes in its topology, those that they name, and whoever
  writes to it. With the question it tells them where it is, since they may only know an old address.
  1. All nodes in its topology are there, have nothing in their logs either, and have the same topology: the same nodes, and
     for each of these the same slots and the same primary. Then they begin a cluster. Whoever leads it first has its own
     topology decided for all of them, so a mistake in one file would count or not, by chance. (With its answer, a node sends
     a number that stands for the slots and the primaries, `plan` in `crates/ironcache/src/turnkey_bootstrap.rs`. It goes on
     doing that when it has begun, since others may ask a moment later.)
  2. Somebody has something in its log. Then the one whose log goes on the furthest says who the members are, whatever is in
     the topology. If this node is one of them, whoever leads them tells it everything. If nobody leads them, and all are
     there, it takes part in the election after a while. But it votes only for those who know enough
     (`RaftNode::begin_with`, `crates/ironcache-raft/src/beginning.rs`).
  3. It is none of them. Then it waits until somebody lets it in.
- Until a leader has sent it the whole log, a node like this has no vote of its own (`RaftNode::is_whole`), except in the
  second case. It may have voted for somebody before, and confirmed something, without knowing it now. For the same reason it
  takes nothing from a leader before most of those with a vote have said in which term they are. That something may be
  missing is in its log, too (`RaftStorage::is_partial`), so a restart in between does not change anything about that.
- With `cluster_raft_joining`, a node never begins a cluster. It asks the others all the same.
- If a node is to be a replica by its topology (`replica_of`), and its snapshot has keys, it does not begin a cluster either
  (`IfNew`, `if_new` in `crates/ironcache/src/raft_boot.rs`), and so nobody does. A replica gives up what it has for what its
  primary has, and nobody else may have these keys. `CLUSTER REPLICATE` refuses such a node, too. This only matters for a new
  cluster. In one that is there already, a replica that has lost its log comes back with a snapshot in any case.
- A new node is let in with `CLUSTER MEET`, which names no more than an address. Whoever gets the command asks the node that
  listens for the others there (`RAFTWHO`, `crates/ironcache-raft-net/src/who.rs`) for its id, for its cluster, and whether
  it waits to be let in. If it belongs to another cluster, or is about to begin one, or can't be asked, nothing changes. At
  first an id was made up if there was no answer at once. Then the cluster had a member that did not exist, and the node
  itself was not let in.
- If the cluster knows the node already, but at another address, the same command tells it the new one
  (`ConfigCmd::SetAddress`). Mostly nobody has to do that ("Between the nodes" below). It is an entry of its own, because a
  node may propose at any time that it is there itself, and then it names the address in its own configuration, which may be of
  no use for the others.
- `CLUSTER FORGET` lets a node go. Both commands change two things, first the table with the addresses and the slots, and then
  who the members are. A node with slots stays in the table, so it stays a member, too: otherwise it would go on to serve
  them, and would not hear when somebody else gets them. If only the first change comes about, the same command does the
  rest when it is sent again.
- Every node takes these commands, like all others that change the cluster. What it proposes goes to the leader
  (`crates/ironcache-raft-net/src/proposals.rs`), and the leader decides what is left to do: only there it is certain who the
  members are, and there is one change of them at a time.
- Those who have a vote after a change already have to agree to the change itself. So the leader makes none after which
  too few of the voters would be up. If one of three nodes is down, for example, neither of the other two can go before it.
  Otherwise the change could neither be decided nor taken back, and the cluster would stand still until the node is up
  again. For the same reason, a node that has joined gets its vote only while it answers. One that does not answer keeps
  nobody else from getting one.
- If most of the nodes are gone for good, nobody can win an election any more. Then somebody can tell one of the others to
  go on alone (`CLUSTER RECOVER`, `RaftNode::go_on_alone`, `crates/ironcache-raft/src/beginning.rs`). Nobody can say any
  more which of the last entries in its log were committed, so from then on all of them are. It writes a snapshot of that
  state, with itself as the only member and with a new number for the cluster. This one write is the beginning of a new
  cluster that has the nodes and slots of the old one. The others join it without a log. If they were not gone after all,
  there are two clusters, which take nothing from each other. So the node asks all of them who they are before that
  (`crates/ironcache-raft-net/src/alone.rs`), and changes nothing if enough of them are there to elect a leader, if one of
  them knows more, or if one of them has gone on alone before.
- No node does that by itself, as it can't tell whether the others are gone or only cut off. It is not needed if the others
  have only lost their disks, and are all up again.
- Which nodes the slot map has, who owns which slots, and who copies whom, is decided in the log, too, like every later
  change of it. At first it has no nodes.
- If the topology gives slots to somebody, or says whose replica somebody is, the leader proposes all of it as one entry
  (`ConfigCmd::Form`). That has an effect only if it is the first decision in the log. Each node sees this when it
  applies the entry, so nobody has to find out beforehand whether the cluster is new: the next leader may propose the
  same again, and so may one that has just been started and does not know yet what is committed.
- It was a series of entries at first, and a leader looked at its own state before it began. If that leader was lost
  in the middle, the next one saw a cluster that was not new any more, and left it as it was, without most of its
  slots.

### Between the nodes

- The loop that runs the Raft engine never waits for the network (`crates/ironcache-raft-net/src/links.rs`). For each
  of the other nodes there is a task with a connection of its own, which gets what there is to say to that node. A
  leader that waited for a machine that has lost its power would say nothing to the others either, and in a cluster
  of three nobody could take over from that machine: the two that are left are only a majority together.
- Every node has to find all the others, since each of them may lead the cluster one day, or need the vote of just that
  other node. So it looks for a node at up to three places:
  1. Where that node says that it is. It does so with every message. A node that was away for a while may not know the
     others that have joined meanwhile, but one of them may need its vote now, and what it has missed only comes from a
     leader that hears from it.
  2. At the address in its own configuration.
  3. At the address on which the nodes have agreed: the one with which the node has joined, or a later one.
     That is in the log, and entries count here that are not known to be committed yet: after a start, a node hears what is
     committed only from a leader, and there may be none without that vote.

  None of the three is always right. They are tried one after the other, but first the one where the node was the last
  time. The port is always the one for clients plus 10,000 (minus 10,000 if there is no such port).
- A message says who it is for. A node that gets one for somebody else refuses it, so that the sender goes on looking.
- A message also says which cluster it is about, by its number. The logs of two clusters look the same to Raft, so without
  that they could get mixed as soon as their nodes reach each other: when a node has got a new configuration and has kept
  its old log, or when a cluster has begun twice. A node is certain of its cluster once the entry with the number is
  committed, and stores that. From then on it takes nothing that is about another one. Before that it follows any leader,
  since the entry can still be replaced. Whoever asks names the cluster of its own log, and an answer names the one that
  was named in the question. So a vote that somebody has asked for in one cluster never counts in another one.
- A node has the address for itself that its own configuration names in the topology. That is what it tells clients. The
  address on which it listens is `0.0.0.0` in most cases, which is no address for anybody else.
- That may not be the address at which the others know it, because it may have moved. So a node keeps that one, too
  (`crates/ironcache-cluster/src/addresses.rs`), and only that one is in the state that it sends to others. As long as they do
  not know a node at all, it is not in that state either.
- Raft finds a node that has moved at once, since the node says where it is. But everything that looks into the slot map goes
  by the agreed address: what clients are told (`MOVED`, `CLUSTER NODES`), and where a node asks for data. So each node
  compares the two addresses of all from which it hears (`crates/ironcache/src/serve_addresses.rs`). The leader hears from all
  others, and they from the leader. If the two are not the same, it looks for the other node at both of them:
  - If the node is where all look for it, nothing changes. The two addresses may both be right, for example with a router in
    between, and somebody may have sent `CLUSTER MEET` because of that.
  - If it is not there any more, but where it says itself, all look for it there from now on. That takes about 4 seconds.
  - If it is at neither of the two, the log says so.
- So what a node says about itself counts in the end, and its own configuration has to name an address that is good for its
  clients and for all other nodes. One that only means the own machine, like `127.0.0.1`, never replaces one that is good for
  all, whoever names it.
- At first somebody had to tell the cluster about each node that had moved. Until then nobody reached the keys of a primary,
  and a primary did not find the replica that had newer data after a crash.
- Version 0.1.0 put the address on which it listened into the state that it stored and sent to others. If that is `0.0.0.0`,
  nobody can find the node there. In that version, each node had its own idea of the addresses, so the others may not notice
  it. The node itself does, as soon as it has the state again, and tells them where it is (`say_where_this_node_is`).
- A node listens for the others where it listens for its clients (`bind`), and not at its address in the topology. That
  one may belong to a router, or mean something else on the machine itself: Debian gives a machine's own name the address
  `127.0.1.1`, where nobody else can connect.
- What can't be delivered is dropped, since Raft says again whatever still matters. A node has 2 seconds to accept a
  connection, and 2 seconds to confirm what it was sent.
- A leader shows up every 100 ms. A node that has heard nothing for 1 to 2 seconds (each time another value in
  between) wants a new election, and a leader that has not heard from a majority for 1 second steps down. So nothing
  can be decided for 1 to 2 seconds when a leader is lost. Clients do not notice: a node can serve them for a few
  seconds without a leader (a primary without replicas for as long as it likes), and a `CLUSTER` command that changes
  something waits for the next one. In return, a node that has to wait for the processor or the disk for a moment
  stays the leader.
- Such a command also waits if the node that it was sent to still takes the old leader for it, or if the new one has not
  heard from all the others yet and can't tell who is there. As long as it is certain that nothing was done, the node asks
  again ten times a second, for 4 seconds at most. If the leader is lost once it has begun with the change, nobody knows
  what has become of it, and the answer says so (`-CLUSTERDOWN`).
- As soon as something is decided, the leader tells all others. So whoever has asked for it has to wait for the disks of a
  majority and for two round trips, and all nodes change at nearly the same moment.
- A leader stays the leader as long as a majority answers it, whatever the answers are. Somebody who wants to be elected
  meanwhile gets no votes, not even the leader's own if it is in a newer term: it may be a node that was cut off for a
  while, or one that was removed from the cluster and has not heard of it.
- A node first asks whether it would be elected, and stays in its term if not. Whoever says no names the term in which it
  is itself. Without a leader, that is how the others learn of the newest term, and nobody is elected for an older one.
- A follower that has another log than its leader says where the two may still be the same. So the leader finds that place
  with one question for each term in which they differ, not with one for each entry. What is committed is the same in every
  log, and a follower never writes it again, however old the message is that it gets.
- If a leader has something else there nevertheless, nodes have lost what they had confirmed: somebody has put older files
  back, for example. Nobody can tell from inside the cluster which of the two is right. So the follower keeps what it has,
  gives no answer, and says so in its log and in `/readyz`, until somebody decides.
- A follower may lack entries that are not in the log of the leader any more. It gets the snapshot instead, in pieces of
  `raft_snapshot_chunk_bytes`. There is only one piece on its way at a time, and the next one goes out when it is
  confirmed. Meanwhile all that the leader sends is an empty message with every heartbeat. If the follower answers these
  but has not confirmed the piece within the shortest election timeout, the piece is lost, and it is sent again. On a slow
  link all other messages wait behind a piece. That is why it is small: a leader that hears nothing from a majority for a
  second gives up.
- What has come after that snapshot meanwhile is the last piece. Until the follower has it, the leader makes no newer
  snapshot. Otherwise the follower would have to begin again, and as long as there are enough changes, it would never get to
  the end. But the leader does not wait for a follower that has not answered for a while, and its log does not get longer than
  16 times `raft_snapshot_threshold`.
- Who the members are is in the log. The part of the log that a snapshot stands for is gone, so the snapshot names them,
  too, in the same file as the state. If these were two files, a node that went down in between would go on with a list
  that nobody else has, and count other majorities.
- A new leader changes the members only once something of its own term is committed. Before that it may not know of a change
  that an older leader had begun.
- A node that is being removed takes part until that is decided: it can still ask for votes and lead, although its own vote does
  not count any more. If it was the leader, it may be the only one that has heard of its removal so far. Then it has the
  newest log, and to the others it is a voter, so none of them could be elected without it.
- If the leader itself is removed, the last thing that it says is that this is decided. So the others know at once that nobody
  leads them any more. The next election begins within a quarter of a second then, and not after 1 to 2 seconds. Each node
  waits for another, random time, so that they do not all ask for the votes at the same moment. If two of them do, there is
  a second election after the usual time.
- If there are replicas, every message also says when it was sent, and the last such time that has come from the
  other node. The leader only sends that back together with everything that the other one lacks in its log. So a
  node knows up to which moment it has heard of everything that was decided (ADR-0039,
  `crates/ironcache-raft-net/src/contact.rs`).
- A node that votes alone leads its cluster at once.

### What a node has to keep

- A node has an id of 40 digits, and the nodes know each other by the first 16 of them. It is the same wherever a node is, and
  whatever else is in its configuration. So whoever lets a node in needs nothing but its id to agree with it on that.
- Everything that a node has told the others is in its log, `ironcache-raft-<port>.log` in its `data_dir`, with the snapshot
  beside it (`.snap`). Whom it has voted for, and what it has confirmed: the others count on that. A node that has lost its log
  has to ask them for it first (ADR-0041).
- If the disk is full, a node can't write down what it is about to tell the others, so it must not tell it. But it does not end
  (`crates/ironcache-raft-net/src/storage.rs`): what its shards have in memory would be gone, and nobody can save that either
  while the disk is full. So in a `data_dir`, a file beside the log (`.reserve`) keeps 1 MB for it, which is used when nothing
  else is left. That is enough for a long time. Only elections and changes of the cluster are in the log, and a snapshot
  replaces them every now and then. When this is full as well, the thread with the log waits until there is room. For the other
  nodes, it is the same as if this one could not be reached: if it is a primary with replicas, it stops, and one of them takes
  its place.
- The port in that name is the one of the cluster bus. Without a `data_dir`, the log is in the system's folder for temporary
  files, which all servers of a machine share. In a `data_dir`, there is only one server. So if there is no log with the port
  of the node, but one with another, that is its own, and the node had another port the last time. It gives the log its new
  name, and goes on with it. If there is more than one, it can't tell which was the last, and does not start.
- This matters most if all nodes of a cluster get other ports at once. Without their logs, they would begin a new cluster, with
  the slots of their configurations. Keys whose slots have moved since then would be where nobody looks for them.
- The log also says whose it is. If somebody has mixed up the folders of two nodes, neither of them starts: with the votes and the
  confirmations of another one, a node would break its own word. The logs of versions before this one do not say it. The node
  adds it as soon as it has seen that the log knows at least one of the nodes in its configuration. If it knows none of them, it
  belongs to another cluster, or all nodes have got other ids, and the node does not start either.
- Only one server may run with the id of a node. If there are two, each of them only knows what it has confirmed itself, and the
  others count both as one. So before a node takes part, it looks for another server with its id (`twin.rs` in
  `ironcache-raft-net`): at the address in its own configuration, at the one in its log, and where the others say that the node
  is. The others matter most. If a node has moved, and somebody switches on its old machine again, nothing on that one says so.
  If there is another server, the node does not start. It waits for the answers for a second at most. `CLUSTER MEET` asks at the
  old address of a node in the same way before it changes that. So nobody lets in a copy that has kept the id.
- If the two don't see each other at that moment, both run. But each message says which process has sent it, with a number that
  is another one after each start. If a node was started again, the process before is gone, and nothing more comes from it after
  a few seconds. If both go on to send something, there are two servers, and the log of whoever hears from both says so. The
  cluster does not decide which of them is the right one.

### Who notices that a node is gone

- There is no gossip, and no second protocol for this. (MEMBERSHIP.md describes one that was never built.) The
  leader sends every node a message several times a second, and tells the others which ones have not answered for a
  while. So every node knows how long another one has been silent, also if the leader fails (`contact.rs` in
  `ironcache-raft-net`).
- Silence changes nothing by itself. Who has which slots only changes with an entry of the log. For a failover a
  replica proposes one, and the leader only agrees when the old primary has certainly stopped (ADR-0039,
  REPLICATION.md). So who has which slots in `CLUSTER SLOTS` never goes back and forth because a message was late.
- For people, and for clients that read from replicas, the leader also says which members have not answered it for three
  seconds. Those are down: `CLUSTER NODES`, `SHARDS`, `SLOTS` and `INFO` show it, and every node shows the same.
  Nothing is decided by it. After an election, those that were down before stay so until they answer, and each of the others
  has three seconds for its first answer. So has a node that has just joined. A node that is no member (any more) is down
  as well: after `CLUSTER RECOVER`, the one that goes on alone still knows the others and their slots. A node that has not
  heard the leader for three seconds itself does not know who is down.

### Correctness bar

- Jepsen found 21 kinds of failures in Redis-Raft: split-brain, lost updates, stale/aborted reads, total data
  loss on failover or membership change [jepsen-redis-raft-21-issues]. Keeping user data out of the log shrinks the
  surface, but the config plane must still be free of every one of them. The simulation in `ironcache-sim` and
  `ironcache-raft-net` looks for them, with partitions, pauses, crashes, lost logs, and nodes that come and go.
  Jepsen itself has not been run (JEPSEN_PLAN.md).

## Open questions

- From how many nodes on only some of them should vote: higher fault tolerance versus commit latency under
  the ADR-0012 failover budget.
- The node-count or commit-latency threshold that forces sharded/hierarchical
  multi-Raft instead of one group.

## Acceptance and test hooks

- Slot ownership is linearizable: a committed map at epoch E is never contradicted
  by any node; a DST/Jepsen history shows no two nodes serving the same slot as
  owner at the same epoch.
- No gossip-propagated slot bitmap exists; internal node count is not bitmap-capped.
- Failover and promotion run in-binary with no Sentinel process
  [redis-sentinel-quorum-vs-majority]; promotion respects the lag gate.
- CLUSTER SLOTS/SHARDS render from the committed map, whoever is silent for a moment. Only a replica that is down is not in
  CLUSTER SLOTS.

## References

- ADR-0025, ADR-0011, ADR-0012, ADR-0002; issues #73, #74, #70, #75, #68, #99.
- Claims: [raft-overview], [redis-cluster-bus-port], [redis-cluster-why-16384],
  [redis-sentinel-quorum-vs-majority], [jepsen-redis-raft-21-issues].

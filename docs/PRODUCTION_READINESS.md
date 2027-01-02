<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# What is tested, and what nobody has tried yet

For whoever decides whether to run IronCache where it matters. As of January 2027. (Until December there was a
report from July here, with the findings of that time. It is in the git history.)

**In short:** a single server does what Redis does for the commands that it has, and that is tested a lot. A
cluster is tested with real processes that are killed, stopped and cut off from each other, but on one machine. Of
neither is there a record that it has run for weeks under real load. So begin with data that you can get
again from somewhere else, have a [backup](../deploy/BACKUP.md), and try the failures that you are afraid of before they come
by themselves.

## What is tested

All of this runs before a change is merged, if it concerns what is tested:

- **The commands.** There are about 4,000 tests in all. One of them sends the same commands to IronCache and to a Redis
  7.4.9 that is built from source, and compares the replies byte for byte, with one and with four shards, with RESP2 and
  RESP3 ([DIFFERENTIAL_TESTING.md](design/DIFFERENTIAL_TESTING.md)).
- **Clients.** redis-py, go-redis and ioredis, against a single server, a cluster of three nodes, and
  one server whose shards look like nodes ([DRIVER_MATRIX.md](../tests/drivers/DRIVER_MATRIX.md)).
- **Saving and loading.** Saves that fail or are cut off, files that are damaged, missing or too new, another number of
  shards at the next start, and a snapshot that the last release has written.
- **Stopping and upgrading.** Real processes that get signals at every moment, `ironcache upgrade` for a server with TLS and
  users of its own, the live upgrade, and the unit that we ship under a real systemd.
- **Clusters.** The code that agrees on who is who (Raft) runs in a simulation, with thousands of random
  courses of events: messages that get lost, nodes that crash or forget everything. And clusters of real processes, while
  clients write: primaries that crash, stand still or are shut down, nodes that come, go, or have lost their disk, slots that
  move, all nodes stopped at once, and a rolling upgrade.
- **Input from strangers.** The parser gets random and damaged input, and is fuzzed for a short time.
- **Kubernetes.** The chart and the manifests are checked against the schemas of Kubernetes. The chart is installed and
  upgraded in a real cluster (kind), with one node. What it gives to each node of bigger clusters is given to a real
  server, which has to accept it.
- **Docker.** A server in our image saves to a new volume, is stopped, and has everything when it is started again. So do
  the servers of the Compose files, one and three, with the image that these files name.
- **The rest.** Lints, the licenses and known holes of the dependencies, the oldest compiler that we support, static
  builds, both io_uring paths, and the throughput compared with the version before.

## What nobody has tried yet

Or not since much of it was written anew in December 2026:

- **Clusters on several machines.** An earlier version ran on AWS. What a slow network does to today's is only
  simulated. A bad one was tried by hand in January 2027, on one computer where each node had a network of its own. For 0.3
  to 14 seconds a node, or the connection between two of them, was cut off, in both directions or only in one, or lost 20 to
  80 % of its packets, while clients tried to write on all nodes. That was done about 2,900 times with three and with five
  nodes, and more than 830 times a replica took over. Never did two nodes take writes of the same slot at a time, nothing was
  lost that all replicas had, and afterwards all had the same data. (Without the rule that a primary stops that is cut off,
  this test finds two at a time within 20 seconds.) But before a replica takes over, nobody takes the writes of its slots for
  a moment. If a node or a connection was cut off, that was less than a second as a rule, and at most 2.2 seconds (in the last
  1,350 times, with the rules of today). If a node lost many of its packets, or if two things went wrong at once, it was up to
  10 seconds. And if neither a primary nor any of its replicas can reach the node that leads the cluster, nobody takes these
  writes until one of them can. A primary that is cut off goes on for up to 4 seconds: what it confirms in this time is lost
  if a replica takes its place.
- **Kubernetes on real machines.** With three to eight nodes it was only tried by hand, in December 2026 and January 2027, on
  Kubernetes 1.37 with all machines on one computer (kind): that a cluster forms, with and without replicas and TLS between the
  pods, updates, a crash, a drained machine, one that is gone, a lost volume, more nodes and fewer nodes
  ([what clients noticed](../deploy/KUBERNETES.md#what-clients-notice)), another version of the chart, bigger disks (without
  a storage that really makes them bigger), and going from 0.1.0 to today's version, there also on Kubernetes 1.32.
- **`ironcache upgrade` as a whole, with a signed release and a real systemd.** The steps are tested one by one.
- **Throughput on a server.** All figures in the README are from July 2026.
- **Long runs.** Days or weeks of traffic, and what becomes of the memory then. There is only a plan
  ([soak-memory-stability.md](experiments/soak-memory-stability.md)).
- **Much data.** Nothing that we have a record of had more than a few gigabytes per node.
- **Other clients** than the three above.

## What to know before you rely on it

- **There are only snapshots, no append-only file**, so a crash loses what came after the last one. Without a `data_dir`
  nothing is saved at all. With one, a server saves when it is stopped, and with `save_interval_secs` also in between, which is
  off by default, and 15 minutes in the chart ([DEPLOY.md](../DEPLOY.md#8-persistence-rpo-and-the-pvc)).
- **Replication is asynchronous**, as in Redis. A primary that crashes can take writes with it that it has confirmed.
  `min_replicas_to_write` and `WAIT` make that less likely, but do not rule it out: with several shards, even a write
  that `WAIT` has confirmed for one of several replicas can be lost
  ([ADR-0044](adr/0044-the-newest-copy-takes-over.md)).
- **A cluster without a majority stops.** Then the primaries with replicas refuse all commands about their keys
  ([ADR-0039](adr/0039-a-primary-that-is-cut-off-stops-first.md)).
- **Small collections need about twice the memory that they need in Redis.**
- **Some commands are missing**: [the list](COMMAND_COVERAGE.md#what-is-missing).
- **The images, and with them the chart and the Compose files, are still version 0.1.0** from July 2026. It has none of the
  corrections that the [CHANGELOG](../CHANGELOG.md) lists under "Unreleased".

## What is missing around it

- Nothing measures how much of the code the tests reach.
- Nothing resizes a cluster on Kubernetes by itself. That would take an operator
  ([KUBERNETES.md](../deploy/KUBERNETES.md#what-the-chart-cant-do)).

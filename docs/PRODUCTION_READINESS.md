<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# What is tested, and what nobody has tried yet

For whoever decides whether to run IronCache where it matters. As of December 2026. (Until then there was a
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

- **Clusters on several machines.** An earlier version ran on AWS. What a slow or bad network does to today's is only
  simulated.
- **Kubernetes on real machines.** With three to eight nodes it was only tried by hand, in December 2026, on Kubernetes
  1.37 with all machines on one computer (kind): that a cluster forms, with and without replicas and TLS between the pods,
  updates, a crash, a drained machine, one that is gone, a lost volume, growing with `helm upgrade`
  ([what clients noticed](../deploy/KUBERNETES.md#what-clients-notice)), another version of the chart, bigger disks (without
  a storage that really makes them bigger), and going from 0.1.0 to today's version, there also on Kubernetes 1.32. Making
  a cluster smaller has not been tried there either.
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
- **Small collections need about twice the memory that they need in Redis**, and hash fields with a TTL are only removed
  when the hash is used the next time.
- **Some commands are missing**: [the list](COMMAND_COVERAGE.md#what-is-missing).
- **The images, and with them the chart and the Compose files, are still version 0.1.0** from July 2026. It has none of the
  corrections that the [CHANGELOG](../CHANGELOG.md) lists under "Unreleased".

## What is missing around it

- Nothing measures how much of the code the tests reach.
- Nothing resizes a cluster on Kubernetes by itself. That would take an operator
  ([KUBERNETES.md](../deploy/KUBERNETES.md#what-the-chart-cant-do)).

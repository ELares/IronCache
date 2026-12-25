# Cluster rolling-upgrade docker smoke (#630)

A live, on-demand docker smoke for `ironcache upgrade --cluster`: it takes a real 3-node raft
cluster from one binary version to the next **under continuous write load**, with containers that are
replaced one after the other. Its predecessor found the bugs #733 (the driver reported success too
early) and #728/#735 (it lost track of the nodes after a failover).

## What it asserts

1. the command reports **SUCCESS**;
2. **every node -- including the old primary -- reaches the target version** (regression gate for
   [#733], where the old primary was silently left on the old binary);
3. **zero acked-write loss** across the roll (RPO=0, the durability guarantee);
4. only a **brief, bounded write-pause** (< 5% of writes): writes wait while a replica takes over
   (`CLIENT PAUSE`), and this single-entry writer also blips when its entry node is recreated -- so a
   short pause is expected + correct; a SUSTAINED outage (the cluster going unavailable) is the
   real failure this catches.

## Why its own topology

Here node 1 owns all 16384 slots, node 3 becomes its replica at runtime, and node 2 only votes. That is
the smallest cluster in which a replica can take the place of a primary while the third node keeps the
majority. It is deliberately different from `deploy/compose/docker-compose.cluster.yml`, whose three nodes
all have slots and no replicas: `ironcache upgrade --cluster` refuses such a cluster.

The two node binaries come from **one source tree** and differ only by the compile-time
`IRONCACHE_BUILD_VERSION` stamp (v1 = 1.0.0, v2 = 2.0.0). So this harness builds them from source rather
than committing ~130MB artifacts.

## Prerequisites

- A **Linux docker engine** (the cluster runs `debian:bookworm-slim` containers). On Apple Silicon,
  [colima]/[lima] work; if your docker CLI is not already on `PATH`, set `IC_DOCKER_BIN` to its
  directory (e.g. `export IC_DOCKER_BIN="$HOME/.local/ctr/bin"`).
- `bash`, and this repo checked out (the build mounts it to compile `ironcache`).

## Run

```sh
cd tests/cluster-upgrade-smoke
./build.sh     # builds bin/ironcache-v1 (1.0.0) + bin/ironcache-v2 (2.0.0) + the driver image
./smoke.sh     # brings up the cluster, rolls v1 -> v2 under load, asserts, tears down
```

`smoke.sh` is self-contained and tears everything (containers + volumes) down on exit. Knobs:
`DURATION` (writer seconds, default 90), `IRONCACHE_CLUSTER_SECRET` (local-only smoke value),
`IC_DOCKER_BIN` (extra docker-CLI PATH dir).

## Not a required CI gate

This needs a Docker host, which CI only uses to build images and to check the compose files. CI has the
same with processes in place of containers, and with one version that is started again:
`an_upgrade_of_a_cluster_loses_nothing` in `crates/ironcache/tests/cluster_processes.rs`. Run this smoke
**on demand** before a release, or when something about containers has changed.

## Files

| file | role |
|---|---|
| `build.sh` | build the two versioned node binaries + the driver-runner image from source |
| `smoke.sh` | the orchestrator: bring up, form, replicate, load, roll, verify, assert, tear down |
| `docker-compose.smoke.yml` | the 3-node master+replica cluster (bind-mounts `bin/ironcache-${IC_VER_N}`) |
| `config/node{1,2,3}.toml` | per-node server config (raft, node-1 owns all slots) |
| `inventory.toml` | how the command reaches the nodes (compose-network addresses) |
| `recreate.sh` | the `--actuator-command`: bump a node's binary tag + `--force-recreate` it |
| `load.sh` / `verify.sh` | the writer (record every acked key) / the post-roll zero-loss verifier |
| `Dockerfile.driver` | the driver-runner image (glibc + docker CLI + compose plugin) |
| `versions.env.example` | the all-v1 baseline `smoke.sh` seeds `versions.env` from |

[#630]: https://github.com/ELares/IronCache/issues/630
[#733]: https://github.com/ELares/IronCache/issues/733
[#728]: https://github.com/ELares/IronCache/issues/728
[#735]: https://github.com/ELares/IronCache/issues/735
[colima]: https://github.com/abiosoft/colima
[lima]: https://github.com/lima-vm/lima

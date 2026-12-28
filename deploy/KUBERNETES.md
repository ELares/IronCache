<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# IronCache on Kubernetes: what the chart does, and what it can't do

How to install it is in [DEPLOY.md](../DEPLOY.md#5-kubernetes). Then there are [UPGRADE.md](../docs/UPGRADE.md) for new
versions, [SCALING.md](SCALING.md) before you change the size of a cluster, [BACKUP.md](BACKUP.md), and
[K3S.md](K3S.md) for small machines. This page says why the chart (`deploy/helm/ironcache`) is made the way it is. The
manifests in `deploy/k8s` do the same for a cluster of three nodes, without the options.

**Tested:** the chart is installed and upgraded in a real cluster (kind) with ONE node, for each change of the chart, and what
it renders is checked against the schemas of Kubernetes. More nodes have never been tried on Kubernetes
([what else is not](../docs/PRODUCTION_READINESS.md)).

**The image** that the chart installs by default is still version 0.1.0. What this page says about the server is newer
than that. So 0.1.0 takes no `maxmemory` from the pod's limit (set one in `extraConfig`), goes on saying that it is
ready while it stops, and a primary does not give its place to a replica.

## What the chart does

**Who a pod is**
- A StatefulSet, so that each pod keeps its name and its volume. The names are resolved by a Service without an address
  of its own, and with `publishNotReadyAddresses`, because the nodes have to find each other before they are ready.
- All pods start at once (`podManagementPolicy: Parallel`): a new cluster begins only when all of its nodes are there. This
  setting has no effect on updates, which go one by one.
- The ConfigMap has the topology with all nodes, and divides the slots evenly. An init container writes the id of the pod
  in front of it, which it works out from the pod's number.
- The secret of the cluster is made at the first installation, and kept by each `helm upgrade`. `helm template` and GitOps
  tools can't look it up, so they need `clusterSecret.value` or `clusterSecret.existingSecret`.

**Starting**
- `/readyz` says 503 until a node has loaded its data, knows its leader, and, if it is a replica, has a complete copy of its
  primary. `/livez` only says whether the process is there.
- The startup probe gives a node 10 minutes to load its data (`startupProbe.failureThreshold`), and asks for
  `/readyz?exclude=copy`: a replica that is still copying must not be started again because of that.

**Stopping**
- Before a pod gets the signal to stop, it waits 10 seconds (`preStop.sleepSeconds`), so that the Services can send new
  connections elsewhere. The image has no shell, so this is Kubernetes' own `sleep`, which needs version 1.30. `/readyz`
  says 503 from the signal on.
- Then a primary with replicas gives its place to one of them, and the node saves everything. For all of that the pod has
  75 seconds (`terminationGracePeriodSeconds`). If a save takes longer than 45, raise `shutdown_save_timeout_secs`
  and these 75 together.

**Updates**
- One pod after the other, the highest number first. The next one is stopped when the last one has been ready for 15 seconds
  (`minReadySeconds`). `updateStrategy.partition` keeps the pods below a number at the old version.
- This, and not the PodDisruptionBudget, is what makes an update safe. That one (`maxUnavailable: 1`, from three nodes on)
  only holds up what goes through the eviction API: `kubectl drain`, and an autoscaler that takes machines away.
- A change of the ConfigMap restarts the pods. A change of a Secret (certificates, passwords) does not: see
  "Rotating a certificate" in [DEPLOY.md](../DEPLOY.md#rotating-a-certificate).

**Memory and processors**
- The server takes 70 % of the pod's memory limit as its `maxmemory`, and evicts keys when it gets there (`allkeys-lru`),
  instead of being killed. The rest is for what the allocator has but does not use, and for the tables that a save holds
  on to while clients write. With very small values, or large snapshots under many writes, set `maxmemory` lower.
- There is no processor limit, because one would stop the threads in the middle of their work. If there is one, the
  server makes as many shards as it allows.

**Where the pods run**
- On different machines if possible (`podAntiAffinity.type: soft`), or only there (`hard`). `topologySpread.enabled` also spreads
  them over zones. Without that, a zone that fails can take the majority along.

**What the pods may do**
- They get along with the policy `restricted`: no root, a read-only root file system, no capabilities, seccomp. They have
  no token for the API.
- `networkPolicy.enabled` lets only the pods of the cluster reach the ports between the nodes. (flannel, the default of k3s,
  ignores that.)

**The volumes**
- They stay when a pod or the whole release goes (`Retain`, from Kubernetes 1.27 on). So delete those that you don't need
  any more by hand.
- **There are no replicas.** Each node has its own part of the keys, and if its volume is lost, they are gone. A backup
  is up to you, because it depends on the storage ([BACKUP.md](BACKUP.md)).

**Watching**
- `/metrics`, and, if you want them, a ServiceMonitor, a PrometheusRule with alerts, and a dashboard for Grafana. The
  console is a Deployment of its own (`console.enabled`), with an Ingress if you like.
- `values.schema.json` refuses values that make no sense, and `helm test` sends a `PING`.

## What the chart can't do

**Change the size of a cluster.** The chart only renders files. To add a node, somebody has to let it in, and to have
slots moved to it. Before one goes, its slots have to go elsewhere, but `kubectl scale` stops the pod at once. And
when slots have moved, the ConfigMap no longer says what is true, but the log of the cluster does
([SCALING.md](SCALING.md) has the steps). An HPA would do all of that wrong by itself, so don't use one.

**Set up replicas.** They need more nodes, and one `CLUSTER REPLICATE` for each of them (DEPLOY.md, "Replicas").

An operator could do both: compare what is there with what is wanted, and send the commands that a person sends today. They
all exist (`CLUSTER MEET`, `REBALANCE APPLY`, `MIGRATESLOTS`, `FORGET`, `REPLICATE`), so it would not need anything
new in the server. Nobody has written one. A cluster that keeps its size does not need it.

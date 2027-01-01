<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# IronCache on Kubernetes: what the chart does, and what it can't do

How to install it is in [DEPLOY.md](../DEPLOY.md#5-kubernetes). Then there are [UPGRADE.md](../docs/UPGRADE.md) for new
versions, [SCALING.md](SCALING.md) before you change the size of a cluster, [BACKUP.md](BACKUP.md), and
[K3S.md](K3S.md) for small machines. This page says why the chart (`deploy/helm/ironcache`) is made the way it is. The
manifests in `deploy/k8s` do the same for a cluster of three nodes, without the options.

**Tested:** for each change of the chart, it is installed and upgraded in a real cluster (kind) with ONE node, what it
renders is checked against the schemas of Kubernetes, and a server has to accept what each pod of clusters of several sizes
gets. With three to eight nodes it was tried by hand in December 2026, on Kubernetes 1.37:
[what clients noticed](#what-clients-notice), and [what nobody has tried yet](../docs/PRODUCTION_READINESS.md).

**The image** that the chart installs by default is still version 0.1.0. What this page says about the server is newer
than that. So 0.1.0 takes no `maxmemory` from the pod's limit (set one in `extraConfig`), goes on saying that it is
ready while it stops, and a primary does not give its place to a replica.

**To send a command,** use the small client in the image. (It has no `redis-cli`, and no shell.) It logs in with the password
of its pod, and with `tls.enabled` it needs `--tls-insecure-skip-verify`, which does no harm inside of a pod. That of 0.1.0 can
only ask whether the server answers.

```sh
kubectl exec ic-ironcache-0 -c ironcache -- ironcache cli CLUSTER NODES
```

## What the chart does

**Who a pod is**
- A StatefulSet, so that each pod keeps its name and its volume. The names are resolved by a Service without an address
  of its own, and with `publishNotReadyAddresses`, because the nodes have to find each other before they are ready.
- All pods start at once (`podManagementPolicy: Parallel`): a new cluster begins only when all of its nodes are there.
  Updates go one by one all the same, unless they come too early (see **Updates**).
- The ConfigMap has the topology with all nodes, and divides the slots evenly. With `cluster.replicasPerPrimary`, only the
  first nodes get some, and the others are their replicas. An init container writes the id of the pod in front of that,
  which it works out from the pod's number.
- The secret of the cluster is made at the first installation, and kept by each `helm upgrade`. `helm template` and GitOps
  tools can't look it up, so they need `clusterSecret.value` or `clusterSecret.existingSecret`.

**Starting**
- `/readyz` says 503 until a node has loaded its data, knows its leader and its slots, and, if it is a replica, has a
  complete copy of its primary. `/livez` only says whether the process is there.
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
- **Don't begin an update before all pods have been ready for these 15 seconds.** Some versions of Kubernetes (1.35.0 and
  1.37.0, but not 1.36.0) stop all pods that have not at once, and clients have to wait until these are back. `kubectl
  rollout status` does not tell you, but this does:

  ```sh
  kubectl wait --for=jsonpath='{.status.availableReplicas}'=6 statefulset/ic-ironcache --timeout=5m
  ```
- This, and not the PodDisruptionBudget, is what makes an update safe. That one (`maxUnavailable: 1`, from three nodes on)
  only holds up what goes through the eviction API: `kubectl drain`, and an autoscaler that takes machines away.
- A change of the ConfigMap restarts the pods. A change of a Secret (certificates, passwords) does not: see
  "Rotating a certificate" in [DEPLOY.md](../DEPLOY.md#rotating-a-certificate).
- A new version of the chart only restarts pods that are different. Whatever Kubernetes never lets change in a
  StatefulSet stays as it is ([UPGRADE.md](../docs/UPGRADE.md#another-version-of-the-chart)).

**Memory and processors**
- The server takes 70 % of the pod's memory limit as its `maxmemory`, and evicts keys when it gets there (`allkeys-lru`),
  instead of being killed. The rest is for what the allocator has but does not use, and for the tables that a save holds
  on to while clients write. With very small values, or large snapshots under many writes, set `maxmemory` lower.
- There is no processor limit, because one would stop the threads in the middle of their work. If there is one, the
  server makes as many shards as it allows.

**Where the pods run**
- On different machines if possible (`podAntiAffinity.type: soft`), or only there (`hard`). `topologySpread.enabled` also
  spreads them over zones. Without that, a zone that fails can take the majority along.

**What the pods may do**
- They get along with the policy `restricted`: no root, a read-only root file system, no capabilities, seccomp. They have
  no token for the API.
- `networkPolicy.enabled` lets only the pods of the cluster reach the ports between the nodes. (flannel, the default of k3s,
  ignores that.)

**The volumes**
- They stay when a pod or the whole release goes (`Retain`, from Kubernetes 1.27 on). So delete those that you don't need
  any more by hand.
- Another `persistence.size` alone does not make them bigger: Kubernetes refuses it. [SCALING.md](SCALING.md) has the steps.
- **By default there are no replicas.** Each node has its own part of the keys, and if its volume is lost, they are gone.
  With `replicas: 6` and `cluster.replicasPerPrimary: 1`, each of three nodes has one, which has everything that its primary
  has.
- Backups are up to you, because they depend on the storage ([BACKUP.md](BACKUP.md)).

**Watching**
- `/metrics`, and, if you want them, a ServiceMonitor, a PrometheusRule with alerts, and a dashboard for Grafana. The
  console is a Deployment of its own (`console.enabled`), with an Ingress if you like.
- `values.schema.json` refuses values that make no sense, and `helm test` sends a `PING`.

## What clients notice

Twelve clients wrote all the time, each a greater value than the last one, and with each write they asked for the value that
was there before. So a write that is lost shows. There was little data, all machines were containers on one computer (kind),
and the volumes were its disk. The image was built from the source code of December 2026 and January 2027: in 0.1.0 a node that
stops does not give its place away.

| What happened | Each of three primaries had a replica | Three nodes without replicas |
| --- | --- | --- |
| An update | Nobody waited for longer than 0.1 s. Of 3.6 million writes none was lost | The slots of each node were away for 1.9 to 2.5 s, and with more data that takes longer: a node saves all of it, and loads it again. Of 2.4 million writes none was lost |
| A machine was emptied (`kubectl drain`) | Nobody waited for longer than 0.05 s. Of a million writes none was lost | Not tried. The slots are away until the pod is back |
| A server crashed (SIGKILL) | Its slots were away for 0.8 s. 4 of its 2,000 keys lacked their last write | Its slots were away for 1.1 s, and all 2,000 keys had the value that was saved last |
| A machine was gone | Its slots were away for 5.4 and 6.0 s, and 1 and 4 of its 2,000 keys lacked their last write | Not tried. The slots are away until the pod is back with its volume |
| The cluster got another size, with the steps in [SCALING.md](SCALING.md) | Three nodes got a replica each, then there were eight nodes. And six became four, and then six again. Nobody waited for longer than 0.1 s. Of 6 million writes none was lost | Five nodes became three, and then five again. That restarts the nodes like an update. Who wrote to one that was away waited for 2.1 to 4.3 s. Of 4 million writes none was lost |
| An update that came too early (see **Updates**) | All pods stopped, and nobody had an answer for 2.9 and 4.9 s. Of a million writes none was lost | Not tried |

- After a crash a replica may lack the writes of the last moment, as in Redis. `cluster.minReplicasToWrite` and `WAIT` are
  for those who can't have that ([DEPLOY.md](../DEPLOY.md#8-persistence-rpo-and-the-pvc)).
- 5 seconds is how long a replica waits for its primary before it takes the place of it (`failover_timeout_secs`).
- **Give your clients a short timeout for new connections, about half a second.** The address of a pod that is gone does not
  refuse anybody, there is just no answer. A client that waits for that for 5 seconds has to wait longer than the cluster
  needed.

## When a machine has to go

**To empty one:**

```sh
kubectl drain MACHINE --ignore-daemonsets --delete-emptydir-data
```

It needs the second option because of the folder with the configuration, which the init container writes at each start. A
primary gives its place away before its pod stops. The PodDisruptionBudget lets go of one pod at a time, so if somebody
empties another machine meanwhile, that waits until the pod is back and has copied everything. If a volume belongs to its
machine, as those of kind and k3s do, its pod is not back before the machine is (`kubectl uncordon MACHINE`).

**If one is gone and does not come back,** a replica has the place after some seconds, but Kubernetes does not start the pod
anywhere else, because it may still be running there. You have to say that it does not:

```sh
kubectl delete node MACHINE
```

If the volume was lost as well, the new pod waits for it (`Pending`). Then look first whether another node has the slots
(`CLUSTER NODES`), because without a replica this volume had the only copy. If so, the pod can have a new one:

```sh
kubectl delete pvc data-ic-ironcache-0 --wait=false
kubectl delete pod ic-ironcache-0
```

It begins with nothing, asks the others who they are, and copies everything from the node that has its place now.

## What the chart can't do

**Change the size of a cluster.** The chart only renders files. To add a node, somebody has to let it in, and to have
slots moved to it. Before one goes, its slots have to go elsewhere, but `kubectl scale` stops the pod at once. And
when slots have moved, the ConfigMap no longer says what is true, but the log of the cluster does
([SCALING.md](SCALING.md) has the steps). An HPA would do all of that wrong by itself, so don't use one.

**Give replicas to a cluster that is there already.** `cluster.replicasPerPrimary` only counts when a cluster begins, like
the slots. After that, each new replica takes a `CLUSTER MEET` and a `CLUSTER REPLICATE`
([SCALING.md](SCALING.md#replicas-for-a-cluster-that-is-there-already)).

**Keep a replica away from its primary.** For Kubernetes all pods of a StatefulSet are alike, so nobody can tell it that
pod 3 must not run on the machine of pod 0. If there is a machine for each pod, `podAntiAffinity.type: hard` makes sure that
no two of them share one. With fewer machines some pairs may, and then both are lost with the machine. `kubectl get pods -o
wide` shows it, and a pod that is deleted may start on another machine, if its volume can follow it.

An operator could do the first two: compare what is there with what is wanted, and send the commands that a person sends
today. They all exist (`CLUSTER MEET`, `REBALANCE APPLY`, `MIGRATESLOTS`, `FORGET`, `REPLICATE`), so it would not need
anything new in the server. Nobody has written one. A cluster that keeps its size does not need it.

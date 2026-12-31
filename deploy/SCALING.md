<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->

# Scaling IronCache on Kubernetes

**Read this before you resize a cluster.** IronCache is a sharded, Raft-governed
store: the 16384 hash slots are partitioned across nodes and consensus membership
is quorum-sensitive. That makes it fundamentally different from a stateless
Deployment -- `kubectl scale`, HPA, and VPA are **not** safe scaling tools here.
After a `kubectl scale` up, the new pod is **crash-looping** (it is not in the cluster
topology, so it refuses to boot); a bare scale-down **orphans a slot range and
yanks a Raft voter**. This document is the runbook for doing it correctly.

The single most important rule:

> **Never change the replica count of a running cluster with `kubectl scale` or an
> HPA. `helm upgrade` with more `replicas` is only the first step of growing, and with
> fewer the last one of shrinking. The steps in between need somebody who watches them.**

The strongest recommendation in this document: **size the cluster correctly at
install time**, and when you outgrow it prefer standing up a new, correctly-sized
cluster and migrating clients over resizing a live one. Online in-place resizing
is possible but is a **manual, not-yet-turnkey** procedure today (see the gaps in
section 3); there is no autoscaler and no fully-wired one-command resize.

---

## 1. Why a cache cluster is not a stateless Deployment

Three properties of IronCache make blunt replica-count changes unsafe:

1. **Slot ownership is static at bootstrap.** The 16384 slots are split evenly
   across `replicas` nodes (with `cluster.replicasPerPrimary`, across those that are not
   replicas) by the chart's topology template
   (`deploy/helm/ironcache/templates/configmap.yaml`) and baked into the
   `cluster_topology` ConfigMap. An init container stamps each pod's stable
   `cluster_announce_id` from its ordinal, and **boot requires that id to be
   present in the topology** -- a cluster-enabled pod whose id is not listed
   (e.g. the ordinal `-3` that `kubectl scale` adds to a 3-node cluster) fails config
   validation and **crash-loops**. `helm upgrade` renders a topology that names it. Then
   it comes up as an idle empty node, and waits until somebody lets it in.

2. **Membership is a Raft quorum.** Availability requires a majority of voters.
   Deleting a voter without first demoting it shrinks the quorum abruptly and can
   cost you write availability (or, below majority, the whole cluster). Keep the
   replica count **odd** (3, 5, 7): one node more does not make up for another failure.
   With one replica for each primary it is always even, and 6 nodes get along without
   two of them, like 5.

3. **The static ConfigMap and the live slot map can diverge.** Once you perform
   an online reshard (section 3), the authoritative slot map lives in the Raft
   log, not in the ConfigMap. The ConfigMap is now a stale description of
   reality. This does **not** silently corrupt a running cluster (the Raft log
   wins on restart -- section 5), but it has real consequences you must manage.

Related design docs: `docs/design/NODE_LIFECYCLE.md`,
`docs/design/MIGRATION.md`, `docs/design/REBALANCING.md`,
`docs/design/REBALANCE_APPLY.md`, `docs/design/CONTROL_PLANE.md`.

---

## 2. Vertical scaling (resize each node) -- the SAFE default

Giving each node more CPU / memory / disk does **not** touch membership or the
slot map, so it is the preferred way to grow capacity.

- **CPU / memory:** edit `resources.requests` / `resources.limits` and
  `helm upgrade` **without changing `replicas`**. This rolls the StatefulSet one
  pod at a time (RollingUpdate); `minReadySeconds` + the readiness gate + the
  PodDisruptionBudget keep the roll safe.
  - If you raise the memory **limit**, IronCache auto-derives `maxmemory` from the
    cgroup limit (~70%) at boot, so the effective cache size grows with it (see
    `values.yaml` `resources.limits.memory`). No separate change is needed unless
    you set `maxmemory` explicitly.
- **Disk (PVC) growth** needs a StorageClass with `allowVolumeExpansion: true`.
  Kubernetes never lets a StatefulSet change its volumes, so it refuses a
  `helm upgrade` with another `persistence.size`. Let the volumes grow that are
  there, and then replace the StatefulSet, but not its pods. No pod restarts for
  that. With the release `ic`, three pods, and `persistence.size: 20Gi` in the values:

  ```sh
  for i in 0 1 2; do
    kubectl patch pvc data-ic-ironcache-$i \
      -p '{"spec":{"resources":{"requests":{"storage":"20Gi"}}}}'
  done
  kubectl delete statefulset ic-ironcache --cascade=orphan
  helm upgrade ic $CHART -f values.yaml
  ```

  `kubectl get pvc` shows when a volume has its new size. A PVC can't get smaller.
- **Thread-per-core note:** IronCache sizes its runtime from the CPU it is
  allotted (cgroup-aware). Prefer **integer** CPU limits (or no CPU limit) so the
  per-core runtime is not CFS-throttled mid-slice; the chart ships with no CPU
  limit by default for exactly this reason.

Vertical scaling has a ceiling (one node is one machine), but within it, it is the
low-risk lever. Reach for horizontal scaling only when a single node can no longer
hold its share.

---

## 3. Horizontal scale-OUT (add nodes) -- manual, not turnkey

**This is not a `kubectl scale` operation, and it is not one command.** The
Raft-mode primitives to do it online exist. A whole cycle, in which a node comes, gets
its share of the slots, gives it back, and goes, is tested with real processes and with
clients that write all the time (`a_cluster_grows_and_gets_smaller_again` in
`crates/ironcache/tests/cluster_processes.rs`). The steps below were tried on Kubernetes 1.37
(kind) as well, in December 2026: a cluster of three nodes got three replicas, and later two
nodes more, while clients wrote. No client waited for longer than 0.7 s, and of 8 million
writes none was lost. There is **no automation stitching them together**, so treat online
scale-out as an advanced, operator-driven procedure and validate it in staging first.

### Preferred approach: size correctly, or re-provision to grow

Because online scale-out is manual and leaves the ConfigMap stale (section 5), the
least-surprising path for most operators is:

1. Provision at the replica count you need (`replicas: N`, odd).
2. If you outgrow it, stand up a **new**, larger cluster and migrate clients to it
   (dual-write / backfill / cutover) rather than growing in place.

### Advanced: online scale-out (manual, operator-supervised)

If you must grow in place and accept the manual steps and risks:

1. **Start the new pods.** `helm upgrade` with the larger number of `replicas` renders a
   topology that names all pods, and starts the new ones with it. (`kubectl scale` does not
   touch the topology, so there they refuse to start.) A new pod has nothing in its log, so
   it asks the others, and hears that there is a cluster that does not count on it. It owns
   **zero** slots, and its log says `raft: there is a cluster already, and this node does not
   belong to it`. Nothing has to be edited by hand for that, and `cluster_raft_joining` is not
   needed. Until step 2, the new pods are not ready
   (`/readyz` says `raft: no leader recognized`), and Kubernetes does not restart the other
   pods with the new topology before that. So leave out `--wait` and `--atomic` here.
2. **Admit it to the quorum.** On any pod of the cluster:
   `CLUSTER MEET <new-pod-dns> <clientPort>`. It enters as a non-voting **learner**
   and is auto-promoted to voter once caught up (`docs/design/NODE_LIFECYCLE.md`).
   If the pod can't be asked who it is within a few seconds, or belongs to another
   cluster, the command is an error that says why, and nothing has changed.
3. **Move the slots.** `CLUSTER REBALANCE DRYRUN` prints the target
   distribution; `CLUSTER REBALANCE APPLY`, sent once to any pod, then has the slots divided
   evenly across all known nodes. Their new nodes copy them, and the old ones
   serve them until the new ones have everything, and then give them away (DEPLOY.md, "Moving
   slots after growth"). `CLUSTER NODES` on a pod shows its slots that are on their way
   (`[5->-<id>]`). When there are none any more, DRYRUN has nothing left
   to move. Note APPLY balances toward **equal** ownership; it has no per-node weighting.
4. **Verify** with `CLUSTER SLOTS` that all 16384 slots are owned and the new node
   carries its share.
5. **Reconcile the rendered topology** (section 5) so a future re-provision does
   not fall back to the old layout.

If the nodes of the cluster have replicas, a new one needs its own. So add two nodes, let both of
them in, and make one the replica of the other before step 3 (`CLUSTER REPLICATE`, see the next part).
Replicas get no slots from `REBALANCE`.

**Gaps to be aware of:** (a) a new pod takes no part until somebody lets it in; (b) it gets no
slots until somebody sends `REBALANCE APPLY`; (c) for each change of IronCache this is tested with
real processes, but not on Kubernetes, so exercise it in staging.

### Replicas for a cluster that is there already

`cluster.replicasPerPrimary` only counts when a cluster begins, like the slots: which node copies which
is in the Raft log from then on. A running cluster gets its replicas like this, here one for each of
three nodes (`$CHART` is the chart, and `ic` the name of the release):

1. **Start the new pods**, without `--wait` and `--atomic`, as above. They wait until somebody lets them in:

   ```sh
   helm upgrade ic $CHART -f values.yaml --set replicas=6,cluster.replicasPerPrimary=1
   ```

2. **Let them in.** The image has no `redis-cli`, but another pod can have one:

   ```sh
   kubectl run redis-cli -it --rm --restart=Never --image=redis:7-alpine -- sh
   node() { echo "ic-ironcache-$1.ic-ironcache-headless"; }           # in the same namespace
   for i in 3 4 5; do redis-cli -h $(node 0) CLUSTER MEET $(node $i).<namespace>.svc.cluster.local 6379; done
   ```

3. **Say whom each of them copies**, on the new node itself. It refuses that if it has slots already, so
   do not send a `REBALANCE APPLY` before:

   ```sh
   for i in 3 4 5; do redis-cli -h $(node $i) CLUSTER REPLICATE $(redis-cli -h $(node $((i - 3))) CLUSTER MYID); done
   redis-cli -h $(node 0) CLUSTER NODES                               # three of them are a "slave" now
   ```

4. **Only then** raise `cluster.minReplicasToWrite`, if you want that.

Do steps 2 and 3 one soon after the other. A new pod is ready as soon as it is in the cluster, also when it is
no replica yet, and 15 seconds later (`minReadySeconds`) Kubernetes goes on to restart the old pods with the new
topology. An old one whose replica is not there yet is away for the time of its restart, as in every update without
replicas. Nothing is lost by that.

### A single node is not a cluster of one

With `cluster.enabled=false` there is no Raft log to grow, so a new cluster beside the single
node is the way to go. If you switch that release to `cluster.enabled=true` nevertheless, with
three `replicas` for example, the new pods wait for the first one, and Kubernetes does not
restart that one before they are ready. `kubectl delete pod <name>-0` makes it start with the
new configuration, and the cluster begins. But of the data in it, only the keys in its own
third of the slots are served from then on.

---

## 4. Horizontal scale-IN (remove nodes) -- manual, its slots first

> **`kubectl scale --replicas N-1` on a live cluster causes data loss.**

A StatefulSet scale-down deletes the **highest-ordinal pod first, immediately,
with no slot-drain hook.** The chart's `preStop` is only a lame-duck sleep (it
deprograms the Service endpoint); it does **not** hand off slots. That pod still
owns a slot range and is a Raft voter, so a bare scale-down orphans its slots
(`cluster_state: fail` for that keyspace) and yanks a voter from the quorum in one
step. (With replicas, the highest numbers belong to replicas at first, but that changes with
each update and each failure: `CLUSTER NODES` says who has slots now.)

`CLUSTER REBALANCE APPLY` does **not** help here: it spreads slots evenly across
all known nodes and cannot target a node to zero, so it will never drain a node
for decommission. `CLUSTER MIGRATESLOTS` does: it says which slots go where.

### Safe decommission sequence

Do this **before** reducing the replica count. To drain the highest-ordinal node
`-N` to zero slots:

1. **Move every slot off the target.** `CLUSTER NODES` shows which slots `-N` owns. Then one
   command on any node gives them to the others:
   `CLUSTER MIGRATESLOTS SLOTSRANGE <first> <last> NODE <survivor-id> SLOTSRANGE <first> <last>
   NODE <other-survivor-id>`, with as many ranges after each `SLOTSRANGE` as are needed. It answers at
   once. Each survivor copies its slots, and
   the target gives them away as soon as it has everything. Wait until
   `CLUSTER SLOTS` shows the target owns **zero** slots.
2. **Have the survivors save.** The keys that have moved are only in their memory so far, and
   the target removes its own. Send `BGSAVE` to each of them, and wait until `LASTSAVE` gives
   another number than before.
3. **Leave the quorum cleanly.** `CLUSTER FORGET <target-id>` once, on any node:
   the others hear of it through the Raft log. FORGET is **refused while the node
   still owns any slot** (`Can't forget node ... while it still serves slots`), which
   enforces step 1 (`docs/design/NODE_LIFECYCLE.md`: "a node is never removed from the
   map while it still owns a slot"). Otherwise it also takes the vote away from the
   node. If the target is the leader, the others elect another one.
4. **Only now** reduce the count: `kubectl scale statefulset/<name>
   --replicas N-1` (or `helm upgrade`), and shrink the topology ConfigMap to
   match.
5. **The PVC is retained by design** (the chart's
   `persistentVolumeClaimRetentionPolicy`). If the decommission is permanent,
   delete the leftover PVC manually: `kubectl delete pvc data-<name>-<N>`.

Keep the resulting voter count **odd**. Removing one node from a 3-node cluster
leaves 2 voters (no clean majority for one failure) -- prefer removing down to 1
(standalone) or returning to the next odd size.

---

## 5. Divergence: the static ConfigMap vs. the live slot map

This is the reason horizontal scaling needs care (and, ultimately, an operator) --
but it is **not** the "a restart silently corrupts my cluster" story it might
first appear to be.

**What is safe:** the **Raft log wins on restart.** The ConfigMap's slot layout
counts **only for a genuinely new cluster**: it is one entry in the Raft log, which
has an effect only if it is the very first decision about the cluster
(`crates/ironcache/src/turnkey_bootstrap.rs`), with a regression test that a
restart does **not** re-apply the layout. Who has a vote is in the log as well
(ADR-0040), so a changed topology does not change what a majority is. So a routine
`helm upgrade`, `kubectl rollout restart`, or single-pod reschedule after an online
reshard does **not** revert your slot moves. A pod that has lost its volume asks the others
what has been decided, and does not begin anything of its own (ADR-0041). The data of its
slots is another matter: without a replica, that is gone.

**What is genuinely at risk after a reshard:**

1. **The ConfigMap becomes a misleading source of truth.** Anything that reads or
   re-derives topology from it -- an operator eyeballing the manifest, a GitOps
   diff, a fresh re-render from `replicas` -- now describes a layout the live
   cluster no longer has.
2. **A fresh re-provision falls back to the stale layout.** If you wipe state
   (delete the PVCs / Raft logs) and reinstall, the cluster bootstraps from the
   ConfigMap's slot ranges, which are the *pre-reshard* layout, not your live one.
3. **A changed `replicas` does not change the cluster.** Pods that a larger number
   adds are not let in by themselves, they wait for that (section 3, step 2).
   Nodes that a smaller number leaves out are gone, but the cluster still counts
   their votes, and their slots are still theirs (section 4).

**Mitigations, in order of preference:**

1. **Do not reshard in place.** Use the "size correctly / re-provision" path
   (section 3). No divergence is possible if the live map always matches the
   rendered one.
2. **If you did reshard, reconcile the source.** Re-render the topology so its
   slot ranges match live `CLUSTER SLOTS`, and commit that to your values / GitOps
   source before any re-provision.
3. **An operator.** The durable fix is a controller that owns the
   slot map, reconciles desired vs. live membership, and drives
   MEET / REBALANCE / SETSLOT / FORGET
   automatically -- so `replicas` becomes a safe declarative intent again. Nobody has
   written one yet ([KUBERNETES.md](KUBERNETES.md#what-the-chart-cant-do)).

---

## 6. Do NOT use HPA or VPA on the StatefulSet

**HorizontalPodAutoscaler is unsafe and must not target the IronCache
StatefulSet.** HPA scales replica count on CPU/memory signals -- exactly the blunt
replica change forbidden above: on a scale-up it spawns pods that crash-loop (not
in the topology); on a scale-down it deletes a slot-owning voter with no drain,
losing data and risking the quorum. There is no metric on which autoscaling the
membership is safe. Leave HPA off entirely.

**VerticalPodAutoscaler must be used with care, if at all.** VPA in `Auto` /
`Recreate` mode **evicts and restarts pods** to resize them -- churning a Raft
quorum on the autoscaler's schedule, potentially several nodes in a window. If you
use VPA at all, restrict it to `Off` (recommendation-only) or `Initial` (applies
only at pod creation) mode and drive the actual resize through a controlled
`helm upgrade` (section 2). Never let VPA restart a live quorum automatically.

For load spikes, prefer vertical headroom (section 2) and cluster-aware clients
that pipeline and spread across nodes, not reactive replica autoscaling.

---

## 7. Quick reference

| Action | Safe tool | Never use |
| --- | --- | --- |
| More CPU / RAM per node | `helm upgrade` (resources.*), replicas unchanged | -- |
| Bigger disk | expandable StorageClass: patch the PVCs, then replace the StatefulSet (section 2) | `persistence.size` alone, PVC shrink |
| Add a node | `helm upgrade` (replicas) -> MEET -> REBALANCE APPLY -> reconcile | `kubectl scale`, HPA |
| Add replicas | `helm upgrade` (replicas, cluster.replicasPerPrimary) -> MEET -> REPLICATE | `kubectl scale`, HPA |
| Remove a node | MIGRATESLOTS for all of its slots -> FORGET -> `kubectl scale N-1` -> reconcile | `kubectl scale` first |
| Autoscaling | none (size correctly; vertical headroom) | HPA (any), VPA Auto/Recreate |

Online scale-out and scale-in are **manual, operator-supervised** procedures
today: the Raft primitives (MEET / REBALANCE APPLY / MIGRATESLOTS / FORGET) work, and are
tested one after the other, but nobody but you sends them, and nobody has tried yet to make a
cluster smaller on Kubernetes. When in doubt, prefer standing up a correctly-sized new cluster
and migrating clients. [KUBERNETES.md](KUBERNETES.md) says what the chart does by itself and what
it can't do.

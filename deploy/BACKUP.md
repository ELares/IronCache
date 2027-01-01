<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->

# Backup, restore, and DR for IronCache on Kubernetes

IronCache persists to a PersistentVolume, but **a PVC is not a backup**. A deleted
namespace, a corrupted volume, a fat-fingered `kubectl delete pvc`, or -- on
k3s with the local-path provisioner -- a lost node, all destroy the
data with the volume. This document is the backup/restore/DR runbook.

> **A cluster of several nodes does not replace a backup.** Each node has its own
> part of the keys, and nobody else has a copy of it, unless you have set up replicas
> ([DEPLOY.md](../DEPLOY.md), "Replicas"; in the chart `cluster.replicasPerPrimary`, which is 0
> by default). What all nodes know
> through Raft is only who belongs to the cluster, and who has which slots. So if the
> volume of a node is lost, its keys are gone. With replicas you still need backups,
> for logical errors, and in case that several nodes are lost together.
>
> **On k3s with `local-path`, an off-node backup is MANDATORY, not optional.**
> local-path is hostPath-backed on ONE node, and there is no CSI snapshot support, so
> PVC or node loss means that everything on it is lost.

The chart deliberately ships **no always-on backup CronJob**: getting data off a
ReadWriteOnce volume to object storage is environment-specific (your storage
class, your object store, your credentials) and IronCache has no native
object-store integration, so a bundled job would be half-working. Instead this
runbook gives you the artifact, the methods, and copy-paste references to wire up
in your environment.

---

## 1. What a backup actually is

IronCache's durable state lives entirely under `data_dir` (the chart's
`persistence.mountPath`, default `/var/lib/ironcache`). A complete backup is a
copy of that directory. It contains:

| File(s) | What | Notes |
| --- | --- | --- |
| `dump.manifest` | The commit point | Written + fsync'd **LAST**; names the files that are the snapshot |
| `dump-shard-<n>-<id>.icss` | Per-shard base snapshot (one file per shard) | Binary "ICSS" format, CRC-32 per file. `<id>` is a new one in every save |
| `dump-shard-<n>-<id>-delta-<k>.icsd` | Incremental delta snapshots | Only when `snapshot_deltas` is enabled |
| `ironcache-raft-<port>.log` | The durable raft log (cluster mode) | `<port>` = the raft BUS port (clientPort+10000). A node with another port finds its log all the same, and gives it a new name. Carries committed cluster MEMBERSHIP + slot-ownership config, NOT key writes |
| `ironcache-raft-<port>.log.snap` | The raft log's snapshot sidecar | Co-located with the log under `data_dir`. Says what the log no longer has: the slots and the cluster members up to there. The two belong together: a node does not start with a log whose snapshot is missing |
| `ironcache-raft-<port>.log.reserve` | 1 MB of nothing | Keeps room for the raft log when the disk is full. No backup needs it |

What makes this safe to copy:

- **Crash-safe writes.** Each shape is written `tmp -> fsync -> rename`, and the
  manifest is fsync'd LAST. No save touches the files of the one before, so a
  `dump.manifest` always names complete files, also after a crash in the middle
  of a save. The files of the old snapshot are deleted **after** the manifest has
  changed, so a copy is good if `dump.manifest` did not change meanwhile.
  Each shard file carries a CRC-32, so a torn file is detected on load.
- **Room for two snapshots.** During a save the old and the new one are both on
  the volume.
- **Portable across nodes and shard counts.** A snapshot taken with 8 shards
  loads on a 2-shard node: each shard re-hashes every key through the ownership
  router and keeps only the keys it owns. So a backup is not pinned to the exact
  shard layout it was taken on.

Two properties to respect:

- **The snapshot holds the DATA; the raft state holds the MEMBERSHIP.** The `.icss`
  snapshot is the durable keyspace (as of the last save). The raft log + its
  `.log.snap` sidecar hold the committed cluster membership and slot
  ownership -- **not** post-snapshot key writes (SET/DEL are not journaled to the
  raft log). Back up the **whole `data_dir`**, not just the `.icss` files: if all nodes
  are lost, the raft files of one of them say which node had which slots (section 6).
- **Not a global point-in-time.** Shards dump at slightly different instants (no
  cross-shard lock -- a deliberate cache tradeoff). Each shard is
  self-consistent; the set is "fuzzy" across shards. Fine for a cache; do not
  treat an IronCache backup as an ACID transactional snapshot.

---

## 2. RPO and RTO

- **RPO (how much you can lose).** A file-copy backup is only as fresh as the last
  SAVE it captured -- the durable keyspace is the snapshot, and post-snapshot key
  writes are **not** journaled to the raft log, so the raft log does not improve
  DATA RPO. The chart's default periodic policy is `saveIntervalSecs: 900` (a save
  every 15 min if >= `saveMinChanges` writes happened), so a naive daily copy of
  the periodic snapshot has an RPO up to 15 min *plus* the backup interval. Tighten
  it by issuing an explicit `SAVE` (or `BGSAVE`) immediately before each copy,
  and/or shortening `saveIntervalSecs`. (Losing less when a *node* is lost is
  what replicas are for, not backups.)
- **RTO (how long to come back).** On restore the node reloads the snapshot on
  boot; time scales with dataset size and storage throughput. Size the
  `startupProbe` budget (`failureThreshold * periodSeconds`, default 10 min) to
  your worst-case reload so a restoring node is not CrashLooped mid-load. A replica
  mostly copies everything from its primary after that.

---

## 3. Method 1 -- CSI VolumeSnapshot / Velero (managed Kubernetes)

**The cleanest path where your StorageClass has a CSI driver with snapshot
support** (most managed clouds; NOT local-path k3s). A `VolumeSnapshot` captures
the whole PVC -- snapshot files, manifest, AND raft log -- as one crash-consistent
block/filesystem image, which is exactly the atomic `data_dir` unit you want.

- **Ad-hoc / scripted:** create a `VolumeSnapshot` per pod's PVC:

  ```yaml
  apiVersion: snapshot.storage.k8s.io/v1
  kind: VolumeSnapshot
  metadata:
    name: ic-data-ironcache-0-20260101
  spec:
    volumeSnapshotClassName: <your-csi-snapshot-class>
    source:
      persistentVolumeClaimName: data-<release>-ironcache-0   # one per ordinal
  ```

  Snapshot **every** ordinal's PVC (each node owns a distinct slot range). For a
  tighter cross-node point, quiesce writes first (see the `CLIENT PAUSE WRITE`
  fence used by `ironcache upgrade --cluster`, `docs/UPGRADE.md`) -- though for a
  cache the per-PVC crash-consistent image is usually sufficient.

- **Scheduled / off-cluster:** use a backup operator such as **Velero** (with its
  CSI snapshot plugin) or an external-snapshotter schedule to take recurring
  snapshots and ship them to object storage with retention. This is the
  recommended production setup on clusters that support it; IronCache needs no
  special handling beyond "snapshot the whole PVC of each pod".

CSI snapshots are storage-native (fast, offloaded to the backend) and capture the
raft log automatically, so this method sidesteps every ReadWriteOnce / shell-free
constraint below. Prefer it when available.

---

## 4. Method 2 -- app-level file copy (local-path / no CSI)

When there is no CSI snapshot support (single-node k3s local-path, hostPath, some
edge storage), copy the `data_dir` files to object storage yourself. Two shape
constraints drive the design:

- The PVC is **ReadWriteOnce** and mounted by the running pod, so the copier must
  share that mount.
- The IronCache image is **distroless / shell-free**, so you cannot `kubectl exec
  ... sh -c 'tar ...'` inside the cache container, and there is no "dump snapshot
  to stdout" RESP verb. The copier must be a **separate image** that has your
  object-store client.

The portable pattern is a **backup sidecar** in the StatefulSet pod (it shares the
data volume) that, on a schedule: (1) triggers a fresh save over RESP to
localhost, then (2) copies the files of that snapshot to your bucket. Reference
sketch (adapt the image + destination + credentials to your environment; this is
NOT shipped by the chart):

```yaml
# An extra container in the cache pod (via a chart values override / kustomize
# patch) that shares the data volume. Uses an image with your object-store client
# (rclone / aws-cli / restic) plus a RESP client to trigger the save.
- name: backup
  image: <your-image-with-rclone-and-redis-cli>
  volumeMounts:
    - name: data                       # SAME PVC the cache mounts
      mountPath: /var/lib/ironcache    # writable, for the hard links
  env:
    - name: RCLONE_CONFIG_DEST_TYPE
      value: s3
    # ... object-store credentials from a Secret ...
  command: ["/bin/sh", "-c"]
  args:
    - |
      data=/var/lib/ironcache
      links=$data/backup-links
      while true; do
        # 1. Save. SAVE answers when the snapshot is complete, and only one save runs
        #    at a time. Any other answer but OK means that the files are older than
        #    you think: alert on it.
        while reply=$(redis-cli -h 127.0.0.1 -p 6379 SAVE)
          echo "$reply" | grep -q "already in progress"
        do sleep 1; done
        [ "$reply" = OK ] || echo "backup: SAVE failed: $reply" >&2
        # 2. The next save deletes these files, maybe before they are copied, so
        #    hold on to them with hard links. That takes no space and no time. If
        #    the manifest has changed meanwhile, some may be missing: once more.
        until rm -rf $links && mkdir $links &&
          ln $data/dump.manifest $data/dump-shard-*.ics? $links/ &&
          cmp -s $data/dump.manifest $links/dump.manifest
        do sleep 1; done
        # 3. Copy, into a folder of its own, because every save has other names.
        dest=dest:my-bucket/$(hostname)/$(date +%Y-%m-%dT%H-%M-%S)
        rclone copy $links $dest &&
          rclone copy $data $dest --max-depth 1 --include 'ironcache-raft-*.log*' ||
          echo "backup: the copy failed" >&2
        rm -rf $links
        sleep 3600
      done
```

Notes and gotchas:

- **Consistency:** trigger `SAVE` (returns `+OK` when the manifest is
  committed; other clients go on meanwhile) or `BGSAVE` + poll before copying. Always include `dump.manifest` AND
  every file it references; include the `ironcache-raft-*.log*` files for a cluster
  node.
- **Hard links** need a file system that has them, and a sidecar that runs as the
  same user as the server. Without them, copy directly, compare `dump.manifest`
  before and after, and copy again if it has changed. The periodic save must then
  be rarer than a copy takes.
- **One folder per backup.** A tool that only adds files to one folder keeps the
  files of all saves, and only the last manifest.
- **Alternative -- a node-pinned CronJob:** a `CronJob` whose pod mounts the same
  PVC read-only can work where the CSI driver permits multiple pods per node for a
  ReadWriteOnce volume (node-affinity it to the cache pod's node). The sidecar
  avoids that fragility; pick per your driver.
- **Do not** attempt to `kubectl cp` / `exec tar` against the cache container --
  the shell-free image has no `tar`/`sh`.

---

## 5. Method 3 -- per-key logical dump (small / selective / cross-version)

For small datasets, selective keys, or a **version-portable** export (e.g. moving
between binary versions where a snapshot's manifest version would block a
downgrade, section 6), use `DUMP`/`RESTORE` over RESP -- a pure network client, no
PVC access needed:

- Iterate keys (`SCAN`) and `DUMP <key>` each; the blob is Redis/Valkey-compatible
  (round-trip verified against a redis oracle).
- Restore with `RESTORE <key> <ttl> <blob>` per key.

This has **no bulk-export command** -- it is a per-key loop, so it is slow and
O(keyspace); use it for small or selective backups, not as the primary path for a
large cache. Its upside is format portability: a `DUMP` blob is not tied to the
IronCache snapshot manifest version.

---

## 6. Restore runbook

1. **Provision a clean target.** Recreate the PVC (or the whole release). Ensure
   the node you are restoring into is **not running** -- restore into the PVC
   before the pod boots, or scale the workload down first. A load-on-boot reads
   whatever is in `data_dir` at startup, and a server that stops saves its own
   data there, over yours.
2. **Place the data.** Put the files of ONE backup of this node back under `data_dir`
   (`/var/lib/ironcache`): `dump.manifest` and its `dump-shard-*.icss` (+ any
   `*.icsd`). From a CSI `VolumeSnapshot`, restore by creating the PVC `dataSource`
   from the snapshot instead.
3. **The raft files of a cluster** (`ironcache-raft-<port>.log` **and its `.log.snap`
   sidecar**) are only needed if ALL nodes have lost theirs:
   - **If other nodes of the cluster still have theirs, leave them out**, and delete those that came
     along with a volume snapshot. The node asks the others when it starts, and they
     tell it who belongs to the cluster and who has which slots now. An old log does not have what
     this node has confirmed since then, and the cluster relies on that.
   - **If all are lost**, put the raft files of ONE node back into its own `data_dir`, those of the
     newest backup, and start all nodes. The others ask that one. In a backup that
     was made with 0.1.0 there may also be a `.log.cfg`, which says who the members of the cluster
     are; it belongs to the `.log.snap` beside it. Without any raft files, the nodes begin
     a new cluster with the slots of the topology. If slots have moved since it was written,
     keys end up where nobody looks for them ("Keys that nobody can reach" in
     [docs/RUNBOOK.md](../docs/RUNBOOK.md#keys-that-nobody-can-reach)). And a node that is a
     replica in the topology (`replica_of`) does not begin with a restored snapshot. Its log
     says what to do.
4. **Boot and watch the load.** Start the pod, with the same `cluster_announce_id` as before;
   it auto-loads the snapshot on startup. The number of shards may be another one. The
   `startupProbe` suspends liveness/readiness until the reload finishes, so size its budget
   to the dataset (section 2). Confirm with `DBSIZE` / `CLUSTER INFO`.
5. **Replicas.** A node that is a replica copies
   everything from its primary, whatever was restored. A primary asks its replicas for
   newer data before it serves, and gives its place to one that has some. So to go BACK
   to an older state, stop the replicas of this node first, and then the node itself.
   Their copies are only in their memory. When you start all of them again, the node
   serves what you have restored, and the replicas copy that.
6. **Verify, then resume traffic.** What was written after the backup is missing, if there was no
   replica that has it.

### Version caveat (#530): do not restore a newer snapshot onto an older binary

The manifest carries a format version. A base-only snapshot is v1; enabling
`snapshot_deltas` writes a v2 manifest that a pre-delta binary does **not**
understand, and replicas and primaries with replicas write v3, which says what the data
is. A binary that does not know the version logs this **loudly** and, by DEFAULT
(`refuse_empty_start_on_version_mismatch = false`, which the chart does not
override), boots with an **empty keyspace**. It first moves your newer dump out of the
way of its own saves, into a folder in the `data_dir` (versions before that was added
**overwrite it with their next save**). Set
`refuse_empty_start_on_version_mismatch = true` (via `extraConfig`) to make it
fail-CLOSED (refuse to boot) instead -- strongly recommended for any node whose
data you care about. Either way: **restore onto a binary version >= the one that
took the backup.** If you must move data to an older version, use the logical
`DUMP`/`RESTORE` path (section 5), which is manifest-version independent. Keep your
backups tagged with the IronCache version that produced them.

### A backup that does not load as a whole

The start says so in the log and in INFO (`snapshot_load_status:incomplete`), and serves what it could
load. Most often a file was not copied, or was cut off. Nothing is lost by this: what you have restored is
kept in a folder in the `data_dir`. Stop the server so that nothing starts it again (`kubectl scale` to 0
pods, `docker compose stop`, or `systemctl stop ironcache.socket ironcache.service`), delete `dump.manifest`
and `dump-shard-*` after that, and restore again. After a `SHUTDOWN` it would be back before you have
copied the first file.

---

## 7. DR principles

- **Off-node and off-cluster.** A backup on the same node/cluster does not survive
  the failure that takes them out. Ship backups to object storage in a different
  failure domain (ideally a different region/account).
- **Test restores.** An untested backup is a hypothesis. Periodically restore into
  a scratch namespace and verify `DBSIZE` / spot-check keys. RTO is only real once
  measured.
- **Retention + immutability.** Keep enough history to survive a
  logical-corruption you notice late; object-lock / versioned buckets defend
  backups against the same credential compromise that could delete your cluster.
- **Right-size the safety budgets.** `shutdown_save_timeout_secs` (default 45) limits the
  save when the server stops, `terminationGracePeriodSeconds` must cover the preStop sleep,
  the time for a primary to give its place to a replica (10 seconds)
  and that save, and the `startupProbe` must cover the reload, or a large dataset loses its
  shutdown save or CrashLoops on restore. A stop that did not save exits with a non-zero
  code. See `deploy/helm/ironcache/values.yaml` and `docs/UPGRADE.md`.

Related: `deploy/SCALING.md` (resize safety), `docs/UPGRADE.md` (rolling upgrades),
`deploy/KUBERNETES.md` (what the chart does, and why).

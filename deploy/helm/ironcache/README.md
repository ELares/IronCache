<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# IronCache Helm chart

Deploys IronCache as a **StatefulSet Raft cluster** (or, with `cluster.enabled=false`,
independent standalone nodes). The full walkthrough with production posture lives
in [`DEPLOY.md` section 5 (Kubernetes)](../../../DEPLOY.md); this file is the
chart-local summary.

## What it deploys

- A StatefulSet of `replicas` nodes with stable per-pod identity. The chart
  renders the full `[[cluster_topology.nodes]]` TOML into a ConfigMap
  (`templates/configmap.yaml`), splitting the 16384 hash slots EVENLY across the
  nodes (node `i` owns `[i*16384/N, (i+1)*16384/N)`); no manual slot math.
- With `cluster.replicasPerPrimary`, only the first nodes have slots, and the others are
  their replicas: of 6 nodes with 1 replica each, node 3 copies node 0, 4 copies 1, and 5
  copies 2. The pods of the StatefulSet are called replicas as well, but that is only
  Kubernetes' word for them.
- Each node id is a deterministic `sha256("<fullname>-<ordinal>")` truncated to
  40 hex chars (`ironcache.nodeId` in `templates/_helpers.tpl`). A BusyBox init
  container (`stamp-identity.sh`) recomputes THIS pod's id from its StatefulSet
  ordinal and PREPENDS `cluster_announce_id` to the config the main container
  reads via `--config`, so the announce id always matches the topology entry.
- A headless Service with `publishNotReadyAddresses` (peers must resolve by DNS
  before Raft reaches quorum), a client Service on `service.clientPort`, a
  quorum-preserving PodDisruptionBudget (`pdb.maxUnavailable`), and liveness /
  readiness probes on `/livez` + `/readyz` at the metrics port.
- Optionally (`console.enabled=true`) a separate STATELESS console Deployment
  with its own Service, PDB, and an egress-allowlisting NetworkPolicy.

## Install

### From a git checkout

```sh
git clone https://github.com/ELares/IronCache
cd IronCache
helm install ironcache deploy/helm/ironcache
```

### From the GHCR OCI registry (cosign-signed)

A `v*` release packages the chart, pushes it to GHCR as an OCI artifact and keyless-signs
it with cosign (Sigstore/Fulcio via GitHub OIDC). `v0.1.0` is older than that, so there
is no chart in the registry before the next one:

```sh
helm install ironcache oci://ghcr.io/elares/charts/ironcache --version <chart-version>

# (optional) verify the signature before installing:
cosign verify ghcr.io/elares/charts/ironcache:<chart-version> \
  --certificate-identity-regexp 'https://github.com/ELares/IronCache/.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Upgrades are `helm upgrade ironcache <chart-ref>` with a newer checkout or `--version`
(OCI), and with your values (`-f values.yaml` or `--reset-then-reuse-values`, not `--reuse-values`).
`NOTES.txt` prints the endpoints and loud warnings (auto-generated cluster secret, auth off,
cleartext bus without `clusterTls`) after install. From image `0.1.0` to a later one all pods
have to stop first, and the chart refuses it before that: `docs/UPGRADE.md`, "From 0.1.0".

## Key values

See `values.yaml` for the full commented surface. The ones that matter first:

| Value | Default | Notes |
| --- | --- | --- |
| `replicas` | `3` | All nodes, the replicas among them included. Without any, keep it ODD (3, 5, 7) for an unambiguous Raft majority. `1` = standalone. |
| `image.tag` | `""` | Empty = the chart `appVersion` (an immutable pinned release) -- the recommended default. Set only to override. The registry tag has NO leading `v` (the image CI strips it); `"v0.1.0"` does not exist and fails the pull. |
| `cluster.enabled` | `true` | `false` deploys `replicas` INDEPENDENT standalone nodes (only sensible with `replicas=1`). |
| `cluster.replicasPerPrimary` | `0` | With `replicas=6` and `1`, three nodes share the slots and each has a replica, which takes its place if it fails or is restarted. Without, the keys of a node whose volume is lost are gone. For a new cluster, and with an image newer than `0.1.0` ([SCALING.md](../../SCALING.md) for one that is there already). Use `podAntiAffinity.type=hard` with it if there are enough machines. |
| `persistence.enabled` | `true` | `data_dir` on a PVC (`persistence.size`, `persistence.storageClassName`); the Raft log must survive a pod restart. `false` = emptyDir, data lost on reschedule. |
| `persistence.saveIntervalSecs` / `saveMinChanges` | `900` / `1` | The background-save cadence that bounds the RPO. |
| `auth.enabled` | `false` | Client AUTH (`requirepass`) via a chart Secret (`auth.password`) or `auth.existingSecret` (key `requirepass`). STRONGLY recommended. |
| `acl.existingSecret` | `""` | A Secret with an ACL file (key `aclfile`), for more users than the one with the password: the console, for example. |
| `clusterSecret.value` / `existingSecret` | `""` | The shared bus/replication secret: nodes only talk to each other if both know it. Image `0.1.0` sends it in the handshake, so set `networkPolicy.enabled` with that one. Auto-generated on first install and PRESERVED across `helm upgrade` (#747). Under GitOps / `helm template` / `--dry-run` the lookup is blind and it WOULD regenerate, so set an explicit value there. |
| `clusterTls.enabled` | `false` | Encrypts the node-to-node bus + replication links. Without it the data travels in cleartext on the pod network. |
| `clusterTls.ca` | `""` | Optional since #660: when empty the chart writes `cluster.ca` = the cert, so a self-signed cluster cert acts as its own CA. Set it only for a distinct external-PKI trust chain. |
| `tls.enabled` | `false` | TLS on the PUBLIC client RESP listener (separate from `clusterTls`). |
| `metrics.port` | `9121` | The chart passes `--metrics-addr 0.0.0.0:<port>`; probes and Prometheus scrape here. `metrics.serviceMonitor.enabled` renders a ServiceMonitor (needs the Prometheus Operator CRD). Its job is called `ironcache`, as the alert rules expect. |
| `extraConfig` / `extraEnv` | | More settings of the cache, as TOML or as environment variables. |
| `console.enabled` | `false` | The stateless monitoring/management console for the nodes of this release. It needs a login for the nodes if they have one, and tokens of its own; see `deploy/CONSOLE_DEPLOY.md` for the HA + security walkthrough. |

## Observability

Every node serves `/metrics` + `/livez` + `/readyz` on `metrics.port`; the
starter Grafana dashboard ships in the chart at
`dashboards/ironcache-dashboard.json` (set `metrics.grafanaDashboard.enabled=true`
to auto-provision it as a sidecar-discoverable ConfigMap, or import it manually),
and the Prometheus alert rules in `alerts/ironcache-alerts.yml` (set
`metrics.prometheusRule.enabled=true` to ship them as a PrometheusRule; see
`docs/METRICS.md`).

The chart is CI-gated by `helm lint` + `helm template | kubeconform` across a matrix of
value sets plus `values.schema.json` negative tests (`.github/workflows/deploy-lint.yml`),
and by a live `helm install` + `helm upgrade` + `helm test` on a kind cluster
(`.github/workflows/chart-e2e.yml`).

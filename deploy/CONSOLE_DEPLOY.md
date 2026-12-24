<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# Deploying the console (HA, stateless, off the data path)

The IronCache console is a SEPARATE monitoring + management server, not part of the
cache data plane. This is the deployment runbook for running it in HA: **N
identical stateless replicas behind a load balancer**, so a replica loss is
transparent and the cache data path is never touched. It complements the full
config reference in [`../DEPLOY.md`](../DEPLOY.md); read this for the console
topology, the security posture, and the two-replicas-behind-an-LB walkthroughs.

Artifacts referenced here:

| Path | What it is |
| --- | --- |
| `../Dockerfile.console` | The stateless, nonroot, distroless console image. |
| `compose/docker-compose.console.yml` + `compose/config/console-nginx.conf` | Two replicas behind an nginx LB (an overlay on a cache compose file). |
| `k8s/ironcache-console.yaml` | Raw manifests: Secret + Deployment + Service + PDB + NetworkPolicy. |
| `helm/ironcache` (`console.*` values) | The same set, templated, off by default. |
| `aclfile.console.example` | The least-privilege node ACL users the console dials as. |

## 1. Data-path isolation (the load-bearing guarantee)

The console NEVER sits between a client and a shard. Clients talk RESP straight to
the cache nodes; the console is a side-car observer that POLLS the nodes (as an ACL
user of your choice) and serves a dashboard. Removing, restarting, or overloading the
console cannot slow, drop, or corrupt a single cache request, because no cache
traffic flows through it. Deploy it as its own workload (its own Deployment /
compose services), never in the request path, and this holds by construction.

## 2. The HA model

Run two or more replicas behind one load balancer:

- **Stateless replicas.** A replica keeps no durable state: no volume, no per-pod
  identity, no sticky session. Auth is an `Authorization: Bearer` header (never a
  cookie), resolved from config identical on every replica, so ANY replica serves
  ANY request. The topology view is re-derived per replica by polling the nodes.
- **Load balancer + per-replica readiness.** The console's own `GET /livez` and
  `GET /readyz` are the LB health checks. `/readyz` returns `503` until that
  replica's first successful poll, so a cold replica is held out of rotation; a
  replica whose process is down fails the probe and is routed around. A single
  replica loss is therefore transparent to the operator.
- **A PodDisruptionBudget.** With 2+ replicas a PDB (`maxUnavailable: 1`) keeps at
  least one console serving through a voluntary disruption (a node drain, a rolling
  node upgrade), so operator visibility is never fully interrupted. The console has
  NO quorum (each replica is independent), so unlike the cache it needs no odd
  count -- two is enough for HA.
- **Shared history for consistency.** Point every replica at ONE shared metrics
  backend with `IRONCACHE_CONSOLE_PROMETHEUS_URL`. The alternative (the per-replica
  embedded trend buffer) makes each replica show a different history window behind
  the LB and drops that window on a replica loss; the console logs a boot WARNING if
  the embedded buffer is used on a non-loopback bind for exactly this reason. It is
  off unless `IRONCACHE_CONSOLE_HISTORY_EMBEDDED_HOURS` is set; with neither of the two
  there is no history.

## 3. Security posture

The console is a web UI that proxies a metrics backend and reaches internal nodes,
so it is hardened against the classic monitoring-console exposure and SSRF risks:

- **Not internet-facing.** Keep the console on a private / VPN-restricted network,
  reachable by operators but not from the data-client network or the public
  internet. In k8s the Service is `ClusterIP` (never a public `LoadBalancer` by
  default); front it with an Ingress that YOU lock down (source allowlist / VPN /
  mTLS). Terminate TLS at that edge.
- **Egress allowlist.** The console may reach ONLY DNS, the cache node ports (RESP +
  the node metrics/admin port), and the shared metrics backend -- nothing else. The
  shipped `NetworkPolicy` (both raw k8s and Helm) pins that reachable set so a
  tricked or compromised replica cannot pivot. See section 6.
- **Non-root, read-only container.** The image runs as an unprivileged user (uid
  65532), and the manifests set `runAsNonRoot`, `readOnlyRootFilesystem: true`,
  `allowPrivilegeEscalation: false`, `capabilities: drop: [ALL]`, and the
  `RuntimeDefault` seccomp profile. The console needs no writable filesystem.
- **Least-privilege node credential.** The console has ONE login on the nodes, for the
  poll loop and for every management action, so the rights of that user are the limit
  for everything that can be done through the console. Choose it with
  `IRONCACHE_CONSOLE_NODE_USER`:
  - `console_monitor` from `aclfile.console.example`, to watch only: it has no key
    access and changes nothing (PING, INFO, the slowlog, the client list). A leaked
    password cannot destroy anything.
  - `console_admin` from the same file, if the console is to manage the cache, too. Its
    password is worth as much as one of an operator.
  - No user, but a password file: the console logs in as `default`.
  - No password file: the console does not log in. On a cache without a password it can do
    everything then, on any other nothing.
- **Management reaches one node.** Every action goes to the first seed, and the console
  does not follow the redirects of a cluster. So on a cluster it can change only the
  keys that this node owns.
- **Tokens.** The API of the console has tokens of its own. A read token is needed to see
  addresses, key names and clients, and an admin token to change something. On an address
  that other machines can reach, a console without tokens serves only its health and a
  summary. On a loopback address it serves everything, so set tokens, too, if a proxy on
  the same machine makes that address public.
- **Secrets, never literals.** The node password and the console API tokens are
  mounted from a Secret (the password as a file via
  `IRONCACHE_CONSOLE_NODE_PASSWORD_FILE`, the tokens as env from `secretKeyRef`),
  never written as plaintext into a manifest.

## 4. Two replicas behind an LB: docker-compose

The console overlay ships TWO named, identical replicas (`console-1`, `console-2`)
plus an nginx LB (`console-lb`) that proxies `/` to either and marks a dead replica
down + retries the other, so a replica loss is invisible. Overlay it onto a cache
compose file:

```sh
cd deploy/compose
# In a .env file beside the compose files. For the cluster, its nodes (the default is the
# single node of docker-compose.yml):
#   IRONCACHE_CONSOLE_SEEDS=ironcache-1:6379,ironcache-2:6379,ironcache-3:6379
#   IRONCACHE_CONSOLE_NODE_HTTP_URL=http://ironcache-1:9121
# To see more than a summary:
#   IRONCACHE_CONSOLE_READ_TOKEN=<generate-a-token>
# If the cache has a password: a file with it (deploy/compose/README.md has the commands):
#   IRONCACHE_CONSOLE_NODE_PASSWORD_FILE=/run/secrets/console_node_password
# That logs in as `default`. The README also has the way to a user with fewer rights.
# For history, a Prometheus that the console can reach:
#   IRONCACHE_CONSOLE_PROMETHEUS_URL=http://prometheus:9090

docker compose -f docker-compose.cluster.yml -f docker-compose.console.yml up -d
curl localhost:9180/readyz     # served by whichever replica the LB picks
docker compose -f docker-compose.cluster.yml -f docker-compose.console.yml down
```

Kill one replica (`docker compose ... stop console-1`) and the LB keeps serving from
the other -- the transparent-replica-loss acceptance, demonstrated locally.

Scaling note: the LB upstream lists the replicas by name (`console-1`,
`console-2`), which is deterministic and needs no service-discovery. To go beyond
two, add a `console-3` service and a matching `server console-3:9180;` line in
`config/console-nginx.conf`. (Plain `docker compose up --scale` is not used here:
open-source nginx resolves a named upstream server once at load, so a single scaled
service would not fan out across replicas without a `resolver` directive; the named
services avoid that footgun.)

## 5. Two replicas behind an LB: Kubernetes / Helm

**Raw manifests.** Apply AFTER the cache (`k8s/ironcache.yaml`) is up:

```sh
kubectl create namespace ironcache      # if not already created for the cache
# First edit the Secret placeholders (node password + console tokens) and the shared
# metrics backend URL, and give the nodes the user that the console logs in as: switch on
# the parts marked CONSOLE in k8s/ironcache.yaml, and apply that file again.
kubectl -n ironcache apply -f k8s/ironcache-console.yaml
kubectl -n ironcache rollout status deploy/ironcache-console
kubectl -n ironcache get pods -l app.kubernetes.io/component=console   # 2 replicas
```

This renders a Secret + a 2-replica Deployment + a `ClusterIP` Service + a PDB + a
NetworkPolicy. Front the Service with a VPN-locked Ingress for operator access;
do not expose it publicly.

**Helm.** Enable the console in the same release (it is off by default). The secrets are
made out-of-band, so the credentials never land in values or the Helm release history:

```sh
kubectl create namespace ironcache      # if it is not there yet
# The users for the nodes: a copy of deploy/aclfile.console.example with your passwords,
# and with a user for yourself. The console logs in as console_monitor.
kubectl -n ironcache create secret generic ironcache-acl --from-file=aclfile=./aclfile
kubectl -n ironcache create secret generic ironcache-console-secret \
  --from-literal=console_node_password="$MONITOR_PASSWORD" \
  --from-literal=console_read_token="$(openssl rand -hex 24)" \
  --from-literal=console_admin_token="$(openssl rand -hex 24)"

helm upgrade --install ironcache deploy/helm/ironcache --namespace ironcache \
  --set acl.existingSecret=ironcache-acl \
  --set console.enabled=true \
  --set console.replicas=2 \
  --set console.prometheusUrl=http://prometheus.monitoring.svc.cluster.local:9090 \
  --set console.nodePasswordSecret.existingSecret=ironcache-console-secret \
  --set console.tokensSecret.existingSecret=ironcache-console-secret
```

It polls the nodes of its own release, with TLS if they have it (`console.nodeTls`).
`console.seeds` and `console.nodeHttpUrl` point it at another cache. `console.replicas=2`
renders the Deployment, the Service, a PDB, and the egress NetworkPolicy. Delete one
console pod (`kubectl -n ironcache delete pod <console-pod>`) and the Service keeps
serving from the survivor while the Deployment reschedules the replacement --
transparent replica loss.

## 6. The egress allowlist (NetworkPolicy)

The `NetworkPolicy` is the SSRF-containment control. It selects only console pods
and restricts them to:

- **Ingress:** the single HTTP port (`9180`) -- every other port is closed. Who may
  reach it is enforced at the VPN-locked Ingress / LB in front (tighten further with
  `console.networkPolicy.ingressFrom` for your ingress controller).
- **Egress:** DNS, the cache pods on the RESP + metrics ports, and the shared
  metrics backend. The backend usually lives in another namespace, so its egress
  peer is operator-supplied: set `console.networkPolicy.prometheusEgress` (Helm) or
  uncomment the backend block in `k8s/ironcache-console.yaml` to match your
  `IRONCACHE_CONSOLE_PROMETHEUS_URL`. Left unset, history queries fail CLOSED.

Enforcement needs a NetworkPolicy-aware CNI; on a CNI that ignores it the policy is
inert (fails open), so treat it as defense-in-depth, alongside the private-network
posture, not the only egress control.

## 7. Pre-production checklist

- [ ] `console.replicas` >= 2 and the PDB is present.
- [ ] Image pinned to an immutable tag (not `latest`).
- [ ] `IRONCACHE_CONSOLE_SEEDS` names the cache node(s), and
      `IRONCACHE_CONSOLE_NODE_HTTP_URL` the metrics port of one, for the cluster view.
- [ ] A SHARED `IRONCACHE_CONSOLE_PROMETHEUS_URL` (consistent history across replicas).
- [ ] `aclfile.console.example` loaded on the nodes, with your passwords; the console
      dials as `console_monitor` (read-only), unless it is to manage the cache.
- [ ] Node password + console tokens come from a Secret; a read token is set
      (ENFORCE mode).
- [ ] Service is `ClusterIP`; a VPN-locked Ingress with TLS at the edge fronts it
      (not a public LoadBalancer).
- [ ] The NetworkPolicy is applied and its backend egress peer matches the metrics
      backend.

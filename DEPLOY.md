<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# Deploying IronCache

This guide covers the production deployment artifacts that ship in this repo:

- Two multi-stage, non-root container images (`Dockerfile` for the cache,
  `Dockerfile.console` for the console), published to GHCR by
  `.github/workflows/image.yml`.
- `deploy/compose/` -- single-node and 3-node Raft cluster docker-compose files,
  plus `docker-compose.console.yml` (two stateless console replicas behind an LB).
- `deploy/helm/ironcache/` -- a Helm chart deploying the cache StatefulSet and an
  optional stateless console Deployment (`console.enabled=true`).
- `deploy/k8s/` -- the same StatefulSet as raw, Helm-free YAML, plus
  `ironcache-console.yaml` (the console Deployment + Service).

The deploy artifacts are lint-gated on every PR that touches them
(`.github/workflows/deploy-lint.yml`: `helm lint` + `kubeconform` on the rendered
chart and the raw manifests, `hadolint` on both Dockerfiles, `docker compose
config` on the compose files).

It maps every knob to the REAL config key, explains the ports, and is honest
about what was validated offline versus what needs a live cluster to confirm.

---

## 1. The binary, the ports, and how it is configured

IronCache is one static binary, `ironcache`. The default subcommand is `server`.
Configuration is layered, highest precedence first:

```
runtime CONFIG SET  >  CLI flags  >  IRONCACHE_* env vars  >  TOML file  >  built-in defaults
```

The TOML file is `--config <path>` or, if unset, `/etc/ironcache/ironcache.toml`
when present. A file that you name with `--config` has to exist. The structured
cluster topology (`[[cluster_topology.nodes]]`) is **TOML-only** -- it has no
env/CLI form -- so cluster deployments mount a TOML file. Single scalars (the announce id, the secret, the TLS toggles, data_dir, the
save policy) are settable by env, which is how the orchestrator injects per-pod
values without rewriting the file.

### Ports

| Port (default) | Purpose | How it is set / derived |
| --- | --- | --- |
| `6379` | client RESP listener | `port` / `IRONCACHE_PORT` / `--port` |
| `16379` | Raft cluster-bus (`RAFTMSG`) | `port + 10000` (raft mode only) |
| `26379` | replication data plane, and what clients `PUBLISH` for those at other nodes | `port + 20000` (raft mode only) |
| `127.0.0.1:9091` (default) | HTTP `/metrics` + `/livez` + `/readyz` | `--metrics-addr <ip:port>` |

The cluster-bus and replication ports are always 10000 and 20000 above the client port;
you do not configure them separately. (If a client port is too high for that, they are
that much below it.) They are only used in raft-governance mode.

If you choose another client port for a node in raft mode, take one below 12768. Linux
gives the ports from 32768 on to outgoing connections (`sysctl net.ipv4.ip_local_port_range`).
If one of the node's three ports is among those, any program can have it at the moment when
the node starts. The node ends then, and says `cannot listen on <address>: Address already
in use`.

The health/metrics HTTP endpoint is ON by DEFAULT since #555, bound to `127.0.0.1:9091`,
so a scrape and the k8s probes work out of the box without exposing the port publicly
(there is no env var or TOML key for it, only the `--metrics-addr` flag). To make it
reachable from outside the pod/host, override the bind (all deployment artifacts here pass
`--metrics-addr 0.0.0.0:9121`, behind a NetworkPolicy); to turn it off entirely, pass
`--metrics-addr off`.

### The config keys you will actually set (REAL names)

| Key (TOML) | Env var | Meaning |
| --- | --- | --- |
| `bind` | `IRONCACHE_BIND` | listen address (use `0.0.0.0` in a container) |
| `port` | `IRONCACHE_PORT` | client RESP port (default 6379) |
| `shards` | `IRONCACHE_SHARDS` | per-core runtimes (default = available parallelism) |
| `maxmemory` | `IRONCACHE_MAXMEMORY` | memory ceiling ("512mb", "1gb"; 0, the default, = 70 % of what the container or the systemd unit can have, or unlimited if they have no limit) |
| `maxmemory_policy` | `IRONCACHE_MAXMEMORY_POLICY` | eviction policy (default `allkeys-lru`) |
| `requirepass` | `IRONCACHE_REQUIREPASS` | client AUTH password (hashed at rest) |
| `maxclients` | `IRONCACHE_MAXCLIENTS` | max connections (default 10000; 0 = unlimited) |
| `timeout` | `IRONCACHE_TIMEOUT` | disconnect a client after this many seconds without a command, or without taking anything of its replies (default 0 = never) |
| `tcp_keepalive_secs` | `IRONCACHE_TCP_KEEPALIVE` | SO_KEEPALIVE idle interval (default 300; 0 = off) |
| `output_buffer_limit` | `IRONCACHE_OUTPUT_BUFFER_LIMIT` | how many bytes of replies may be ready for a client at once, before its connection is closed. It takes a very large reply to get there, not a long pipeline (default 1 GiB; at least 1 MiB; 0 = unbounded) |
| `pubsub_output_buffer_limit` | `IRONCACHE_PUBSUB_OUTPUT_BUFFER_LIMIT` | how many bytes of messages may wait for a client that listens to channels, before its connection is closed, and for another node of a cluster, before some are left out (default 32 MiB; at least 1 MiB; 0 = unbounded) |
| `query_buffer_limit` | `IRONCACHE_QUERY_BUFFER_LIMIT` | how many bytes a client may have sent that have not run yet (default 1 GiB; at least 1 MiB; 0 = unbounded; at most 1 MiB until it has logged in) |
| `notify_keyspace_events` | `IRONCACHE_NOTIFY_KEYSPACE_EVENTS` | keyspace-notification flags, e.g. `"KEA"` (default `""` = off) |
| `databases` | (TOML only) | logical database count (default 16) |
| `slots_per_db` | (TOML only) | per-DB store partitions (default 256; NOT the 16384 cluster slots) |
| `runtime` | `IRONCACHE_RUNTIME` | async backend: `tokio` (default), or on Linux also `io_uring_raw` or `io_uring` ([see below](#io_uring-runtime-linux-opt-in)) |
| `data_dir` | `IRONCACHE_DATA_DIR` | durable snapshot + Raft log dir (enables persistence) |
| `save_interval_secs` | `IRONCACHE_SAVE_INTERVAL_SECS` | periodic save cadence (0 = off) |
| `save_min_changes` | `IRONCACHE_SAVE_MIN_CHANGES` | min writes before a periodic save fires |
| `shutdown_save_timeout_secs` | `IRONCACHE_SHUTDOWN_SAVE_TIMEOUT_SECS` | how long the save on a graceful stop may take (default 45; 0 = no limit), see section 8 |
| `shutdown_failover_timeout_secs` | `IRONCACHE_SHUTDOWN_FAILOVER_TIMEOUT_SECS` | for how long a primary with replicas tries to give its place to one of them when it is stopped, before that save (default 10; 0 = not at all) |
| `persist_cpu` | `IRONCACHE_PERSIST_CPU` | dedicate a core to the persist thread: `off` (default) / `auto` / a cpu list (`8`, `6-7`); Linux-only, see below |
| `handoff_socket` | `IRONCACHE_HANDOFF_SOCKET` | the path of a unix socket for live upgrades (unset by default, then there are none); see `docs/UPGRADE.md`, "Live upgrade" |
| `refuse_empty_start_on_version_mismatch` | `IRONCACHE_REFUSE_EMPTY_START_ON_VERSION_MISMATCH` | refuse to boot if nothing of the snapshot can be loaded (too new, damaged), instead of a loud empty start |
| `cluster_enabled` | `IRONCACHE_CLUSTER_ENABLED` | turn on cluster mode (boot-only) |
| `cluster_mode` | `IRONCACHE_CLUSTER_MODE` | `static` (default), `raft`, or `shard-owners` (see note below). With `raft` there has to be a `cluster_topology` |
| `cluster_announce_id` | `IRONCACHE_CLUSTER_ANNOUNCE_ID` | this node's stable 40-hex id; no other server may have the same |
| `cluster_topology.nodes` | (TOML only) | the peer list + slot ownership |
| `failover_timeout_secs` | `IRONCACHE_FAILOVER_TIMEOUT_SECS` | if this node is a primary and says nothing for so many seconds, one of its replicas takes its place (default 5; less than 4 count as 4). If it hears nothing from the majority of the nodes, it stops one second earlier. As a replica it serves reads until its copy is twice as old. The nodes may have different values: that of the primary counts |
| `replica_max_lag` | `IRONCACHE_REPLICA_MAX_LAG` | how many changes a replica may lack for these two things (default 0 = that does not matter) |
| `failover_max_age_secs` | `IRONCACHE_FAILOVER_MAX_AGE_SECS` | if the connection between a primary and this node, its replica, is broken for more seconds than this, and then the primary fails, the replica does not take its place on its own (default 60; 0 = that does not matter). What the primary has taken in this time would be lost. `CLUSTER FAILOVER FORCE` does it all the same |
| `min_replicas_to_write` | `IRONCACHE_MIN_REPLICAS_TO_WRITE` | a primary refuses writes if fewer replicas than this have a recent copy (default 0 = off) |
| `min_replicas_max_lag` | `IRONCACHE_MIN_REPLICAS_MAX_LAG` | how old such a copy may be, in seconds (default 10; 0 switches the check off) |
| `raft_snapshot_threshold` | `IRONCACHE_RAFT_SNAPSHOT_THRESHOLD` | Raft-log compaction threshold |
| `raft_snapshot_chunk_bytes` | `IRONCACHE_RAFT_SNAPSHOT_CHUNK_BYTES` | How much of a snapshot of the cluster's log goes to a node that needs it at a time, in bytes (default 64 KiB). On a slow link it should not take longer than a second |
| `cluster_secret` | `IRONCACHE_CLUSTER_SECRET` | shared peer-auth secret (bus + repl) |
| `cluster_tls` | `IRONCACHE_CLUSTER_TLS` | `off` (default) / `on` -- encrypt bus + repl |
| `cluster_tls_cert_path` | `IRONCACHE_CLUSTER_TLS_CERT_PATH` | cluster TLS cert (PEM chain) |
| `cluster_tls_key_path` | `IRONCACHE_CLUSTER_TLS_KEY_PATH` | cluster TLS private key |
| `cluster_ca_path` | `IRONCACHE_CLUSTER_CA_PATH` | cluster CA to verify peer certs |
| `tls` | `IRONCACHE_TLS` | `off` (default) / `on` -- TLS on the public client port |
| `tls_cert_path` | `IRONCACHE_TLS_CERT_PATH` | client TLS cert (PEM chain) |
| `tls_key_path` | `IRONCACHE_TLS_KEY_PATH` | client TLS private key |

`cluster_mode = "shard-owners"` (#517) is the third mode: a SINGLE node advertises
its own shards as the slot owners, binding one client listener PER shard
(`port .. port+shards-1`) so a cluster-aware client routes each key straight to the
owning shard's port and skips the internal cross-shard hop -- the zero-hop mode
behind the cluster-aware benchmark numbers. Its constraints are enforced at boot
(`Config::validate` / `validate_shard_owners` in `ironcache-config`): it REQUIRES
`cluster_enabled = true`, takes NO `cluster_topology` (owners derive from the shard
count), is REJECTED with the io_uring runtime (which has no listener for each
shard), and is incompatible with systemd socket activation (it needs N self-bound
ports, but activation passes one inherited socket -- the bootstrap refuses the
combo, `bind_shard_owner_listeners` in `ironcache-runtime`). The address in `bind` is the
one at which clients are told to find the shards. With `bind = "0.0.0.0"` that is
`127.0.0.1`, which only works on the machine itself (there is a warning in the log). For
clients on other machines, set `bind` to the address that they use.

A documented single-node template with one comment per field is at
[`deploy/ironcache.example.toml`](deploy/ironcache.example.toml); copy it and edit the values.

Self-check any config without starting the server:

```sh
ironcache check --config /etc/ironcache/ironcache.toml
```

---

## 2. The container image

`Dockerfile` is a two-stage build:

- **stage** (`alpine`, throwaway): stages the prebuilt **static musl** binary for
  the target arch. The binary is the SAME one the release pipeline builds (the
  `*-unknown-linux-musl` targets, `crt-static`, no libc dependency); the image CI
  unpacks it into `dist/<arch>/ironcache`.
- **final** (`gcr.io/distroless/static:nonroot`): just CA certs + the nonroot user
  (uid 65532) + the binary. No shell, no package manager, no toolchain. Runs as
  `USER 65532:65532`. `/var/lib/ironcache` is a `VOLUME` for the `data_dir`, and belongs to
  this user (not yet in image 0.1.0). If you mount a directory of the host there, give it to
  this user, too: `sudo chown 65532:65532 DIR`. The client / bus / repl / metrics ports are
  `EXPOSE`d (metadata only).

Because the image is distroless (no shell/curl), container health checks probe via
the binary's own tiny TCP client (`ironcache cli -p 6379`, with `tls=on` also
`--tls-ca`, see [`docs/TLS.md`](docs/TLS.md)); Kubernetes uses the HTTP `/livez` +
`/readyz` endpoints directly. The same client sends any command, and logs in with the
`IRONCACHE_REQUIREPASS` of its container: `docker exec CONTAINER ironcache cli INFO memory`.
(In image 0.1.0 it can only ask whether the server answers.)

Publish: pushing a `v*` tag triggers `.github/workflows/image.yml`, which builds
the musl binaries (same reproducible recipe as `release.yml`), then `docker buildx`
builds a multi-arch (`linux/amd64` + `linux/arm64`) image and pushes
`ghcr.io/elares/ironcache:<version>` + `:latest` with build provenance + an SBOM.
The image tag STRIPS the leading `v` (image.yml `ver="${TAG#v}"`): a `v0.1.0` git
tag publishes `:0.1.0`, so pin `image.tag=0.1.0`, never `v0.1.0` (the latter is
manifest-unknown). Note the two release channels diverge here: images publish on
`v*` tags ONLY, while binary tarballs also roll continuously to `releases/latest`
on every push to main, so the GHCR `:latest` image can lag the rolling binary
channel. It is a SEPARATE workflow from the binary release, so it cannot break or
duplicate the binary-release jobs.

---

## 3. Single node

### docker-compose

```sh
cd deploy/compose
docker compose up -d
redis-cli -p 6379 ping
curl localhost:9121/readyz
```

### Plain docker

```sh
# Image 0.1.0 needs this once, or it can't save. Docker gives a new volume to root, not to the server's user.
docker run --rm -v ironcache-data:/data alpine:3 chown 65532:65532 /data

docker run -d --name ironcache --restart unless-stopped --stop-timeout 60 \
  -p 6379:6379 -p 9121:9121 \
  -v ironcache-data:/var/lib/ironcache \
  -e IRONCACHE_DATA_DIR=/var/lib/ironcache \
  ghcr.io/elares/ironcache:latest \
  server --bind 0.0.0.0 --metrics-addr 0.0.0.0:9121
```

### Bare-metal install (any Linux host)

No container required: the release tarballs are static (musl) or glibc-2.17-pinned
Linux binaries. Two channels publish them (RELEASING.md): formal `v*` tags, and a
ROLLING CalVer build (`YYYY.MMDD.N`) on every push to main, which is what
`releases/latest` points at. Asset name:
`ironcache-<version>-linux-<amd64|arm64>-<musl|glibc>.tar.gz` (the version in the
asset name has NO leading `v`, matching what `ironcache --version` prints).

Fetch, verify against the consolidated `SHA256SUMS`, and install:

```sh
# Resolve the newest rolling tag (or set tag=v0.1.0 for a formal release).
tag="$(curl -fsSLI -o /dev/null -w '%{url_effective}' \
  https://github.com/ELares/IronCache/releases/latest | sed 's#.*/tag/##')"
asset="ironcache-${tag#v}-linux-amd64-musl.tar.gz"   # or -arm64-, or -glibc
curl -fLO "https://github.com/ELares/IronCache/releases/download/${tag}/${asset}"
curl -fLO "https://github.com/ELares/IronCache/releases/download/${tag}/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS             # must print: ${asset}: OK
tar -xzf "$asset"                                    # extracts one file: ironcache
sudo install -m0755 ironcache /usr/local/bin/ironcache
ironcache --version
```

Install the hardened systemd units from the repo's `packaging/` directory (they are
tracked in git, not release assets -- without a checkout, fetch them raw from
`https://raw.githubusercontent.com/ELares/IronCache/main/packaging/<unit>`):

```sh
sudo install -m0644 packaging/ironcache.service /etc/systemd/system/ironcache.service
sudo install -m0644 packaging/ironcache.socket  /etc/systemd/system/ironcache.socket
sudo systemctl daemon-reload
sudo systemctl enable --now ironcache.socket ironcache.service
```

**Persistence needs three lines for the unit.** The shipped unit is the in-memory
default with `ProtectSystem=strict` (the whole filesystem is read-only to the
service), so setting `data_dir` alone gets you a node that cannot write its
snapshot. Put them into a file beside the unit, which `systemctl edit ironcache`
opens, so that you can replace the unit with that of a newer version:

```ini
[Service]
StateDirectory=ironcache
ReadWritePaths=/var/lib/ironcache
Environment=IRONCACHE_DATA_DIR=/var/lib/ironcache
```

then `systemctl restart ironcache`, and `redis-cli SAVE` has to say `OK`. Also set a save
cadence (`IRONCACHE_SAVE_INTERVAL_SECS` / `IRONCACHE_SAVE_MIN_CHANGES`, or the TOML
keys) -- the built-in periodic-save default is OFF (section 8).

**If the data is on a volume of its own,** mount it at `/var/lib/private/ironcache`:
that is where systemd really has the folder of a service without a user of its own,
and `/var/lib/ironcache` is only a link to it. And let the service wait for it:

```ini
[Unit]
RequiresMountsFor=/var/lib/private/ironcache
```

Otherwise the server also starts if the volume is not there, for example after a power
cut. It has no data then, takes writes, and saves them to the disk below. With this
line it does not start, and `systemctl start ironcache` tries to mount the volume again.
(systemd has to know the volume, from `/etc/fstab` or from a unit of its own.)

**Memory.** Give the server a limit, or it takes what it gets until Linux ends it.
That can be its own (`maxmemory`), or one of the unit:

```ini
[Service]
MemoryMax=4G
```

The server sees that, and without a `maxmemory` it keeps to 70 % of it: it evicts
keys instead of being ended. The rest is for buffers, for what the allocator holds
on to, and for a save while clients write. (A live upgrade needs the memory for the
data twice, [docs/UPGRADE.md](docs/UPGRADE.md).)

If there are values of more than 7 MB, each shard needs room for a few of them on top:
the allocator keeps the memory of a value of up to 28 MB for some seconds, so that the
next one is quicker. With `_RJEM_MALLOC_CONF=oversize_threshold:8388608` in the
environment of the server it gives back what is larger than 7 MB at once.

**File descriptors.** At boot the server budgets `RLIMIT_NOFILE` against
`maxclients` (`fd_budget.rs`). It keeps 64 for itself and 8 for each shard, RAISES
the soft limit toward the hard limit to fit `maxclients` on top of that, and
otherwise CLAMPS `maxclients` with a loud WARN. If the limit does not even cover its
own share, it does not start. The shipped unit sets both limits to 65535
(`LimitNOFILE=65535`): raise that line if you raise `maxclients` past ~65k.
Running WITHOUT systemd, make sure the HARD limit (`ulimit -Hn`) is at least
`maxclients + 64 + 8 * shards`; the server can only self-raise the soft limit up to
it.

**The 9091-vs-9121 metrics trap.** The server's own metrics default is
`127.0.0.1:9091` (`DEFAULT_METRICS_ADDR`), but `ironcache upgrade` health-gates
against `127.0.0.1:9121` by default (its `--readyz-addr` default). The shipped unit
already runs `--metrics-addr 127.0.0.1:9121` for exactly this reason; if you run
the server with default flags instead, every default-flags upgrade stops at once,
with `there is no /readyz at 127.0.0.1:9121`. Either keep the server on
`--metrics-addr 127.0.0.1:9121` or pass `--readyz-addr 127.0.0.1:9091` to
`ironcache upgrade`.

First boot + verify:

```sh
redis-cli -p 6379 ping            # PONG (or: ironcache cli -p 6379)
curl 127.0.0.1:9121/readyz        # 200 once every shard finished load-on-boot
journalctl -u ironcache -n 20     # boot banner, fd budget, socket-activation path
```

Later upgrades to a formal release are then one command, `ironcache upgrade --to v1.2.3`
(the tags KEEP the leading `v` here). The rolling builds have no signature yet, so the
command refuses them, and they are put in place by hand. See
[`docs/UPGRADE.md`](docs/UPGRADE.md), also for what to look at before.

### systemd socket activation (restart without a connection-refused window)

For a bare-metal / VM single node managed by systemd, run IronCache under socket
activation so an `ironcache upgrade` (or any `systemctl restart`) does NOT drop a
connection. The packaging ships both units:

- `packaging/ironcache.socket` opens the RESP listening socket and holds the listen
  queue.
- `packaging/ironcache.service` (`Wants=`/`After=ironcache.socket`) receives that
  socket's fd via the `sd_listen_fds` protocol (`LISTEN_FDS` / `LISTEN_PID`) and
  ADOPTS it instead of binding its own.

Install and enable both:

```sh
install -m0644 packaging/ironcache.socket   /etc/systemd/system/ironcache.socket
install -m0644 packaging/ironcache.service  /etc/systemd/system/ironcache.service
systemctl daemon-reload
systemctl enable --now ironcache.socket   # opens the listen socket
systemctl enable ironcache.service        # started on the first connection / boot
```

Why this removes the refused window: because SYSTEMD owns the listening socket, it
stays open ACROSS the service restart. While the old process exits and the new one
starts, incoming clients QUEUE in the kernel backlog (a brief added latency) instead
of getting `ECONNREFUSED`. Perceived downtime collapses to the new process's startup
time. This is stronger than `SO_REUSEPORT` for the restart case: a closed
`SO_REUSEPORT` socket loses its queued connections, whereas this single listen queue
is never closed.

Notes:

- The listen ADDRESS is authoritative from the `.socket` unit's `ListenStream=`, NOT
  from `--bind` / `IRONCACHE_BIND`, when socket-activated. The packaged default is
  `ListenStream=127.0.0.1:6379` (loopback, matching IronCache's safe bind default);
  to expose beyond loopback edit that line (e.g. `ListenStream=6379`), not `--bind`.
- Deepen the backlog that absorbs the restart with `Backlog=` in the socket unit;
  systemd caps it at `net.core.somaxconn`, so raise that sysctl to match.
- Without `ironcache.socket` the service opens the port itself, at `--bind`. Then do not
  install that file. It is not enough not to enable it, because the service starts it
  (`Wants=`).
- To stop the server, stop both: `systemctl stop ironcache.socket ironcache.service`.
  If only the service is stopped, the next client starts it again.
- The boot logs state which path was taken: `socket-activation: ADOPTED ...` when it
  adopted the passed fd, or `... FELL BACK to self-binding ...` (with the reason)
  otherwise, so a mis-set unit is diagnosable from `journalctl -u ironcache`.
- Scope: activation covers the RESP CLIENT listener. The Raft cluster-bus and
  replication listeners always self-bind, so this is aimed at the single-node
  upgrade path.

### io_uring runtime (Linux, opt-in)

The server uses tokio (epoll) for its clients' connections. On Linux it can use io_uring
instead, if you choose that when it starts: `--runtime io_uring_raw`,
`IRONCACHE_RUNTIME=io_uring_raw`, or TOML `runtime = "io_uring_raw"`. Programs and images
have it if they were published after 2026-07-23 (0.1.0 is older). A build from source needs
the cargo feature: `cargo build --release -p ironcache --features io_uring_raw`. (There is an
older variant, `io_uring`, with a feature of that name. It is in no published program.)

Selecting it can never fail a boot: the server FALLS BACK to tokio with a one-line
log when the feature is absent from the build, the host is not Linux, the kernel
lacks io_uring or the container forbids it, or client TLS is ON (`tls = "on"` forces
tokio; rustls does not compose with the io_uring path yet). It is REJECTED at config
validation with `cluster_mode = "shard-owners"`. `ironcache check` reports the effective
backend.

Honest performance guidance: it is for clients with very long PIPELINES. On a 16-core arm64
bench host it measured +34% throughput at pipeline depth 32, but 8 to 12% less than tokio
at depths of 1 to 16 ([COALESCING_REBENCH.md](docs/bench/COALESCING_REBENCH.md)). If your
clients do not send that much at once, stay on tokio; either way, A/B on your own hardware
before flipping a fleet.

### Transparent hugepages (Linux)

The store tables and value blobs flow through jemalloc, and random-key workloads
are dTLB-bound on 4 KiB pages. Backing the allocator with 2 MiB THP is a measured
win: ~45% fewer dTLB misses and ~5% fewer CPU cycles on a 16-core arm64 bench host
(qps-neutral there because that workload was not TLB-bottlenecked;
`docs/bench/OPTIMIZATION_LOG.md`). It is OFF by default and there are two ways in:

- **Build-time**: `cargo build --release -p ironcache --features hugepages`
  appends `thp:always,metadata_thp:auto` to the compiled jemalloc `malloc_conf`
  (Linux-only; inert elsewhere).
- **Runtime, ANY binary including the shipped tarballs/images (no rebuild)**: set
  `_RJEM_MALLOC_CONF=thp:always` in the process environment (e.g. an
  `Environment=` line in the unit) and restart. jemalloc reads it once at process
  init, so it cannot be flipped live and there is no `CONFIG SET` for it.

Caveat -- RSS vs `maxmemory`: THP rounds resident memory up to 2 MiB granularity,
and the `maxmemory` ceiling is on allocated memory, not on RSS, so the process gets
larger at the same `maxmemory` -- leave more margin between `maxmemory` and the
host/cgroup limit when enabling it. Some kernels also add occasional khugepaged
compaction latency. Verify it is live with
`grep AnonHugePages /proc/<pid>/smaps | awk '$2>0' | head`.

---

## 4. docker-compose 3-node Raft cluster

See `deploy/compose/README.md`. In short: set a shared
`IRONCACHE_CLUSTER_SECRET` in a `.env` file, then
`docker compose -f docker-compose.cluster.yml up -d`. Each node mounts its own
`config/nodeN.toml` (full topology + its stable `cluster_announce_id`); peers
resolve by the compose service-name DNS.

---

## 5. Kubernetes

Two equivalent paths: the Helm chart (`deploy/helm/ironcache`) and the raw
manifests (`deploy/k8s/ironcache.yaml`). Both deploy a **StatefulSet** with:

- a **headless Service** giving every pod stable DNS
  `<pod>.<svc>.<ns>.svc.cluster.local`, which is how Raft peers find each other;
  `publishNotReadyAddresses: true` so a peer is resolvable during boot (Raft
  formation needs it before `/readyz`);
- a **client Service** (a single in-cluster endpoint);
- a **ConfigMap** with the base TOML (full topology) + an init-container script;
- a **Secret** for `cluster_secret`, `requirepass`, and optional TLS material;
- a **PodDisruptionBudget** (`maxUnavailable: 1`) so a node drain keeps the
  Raft majority quorum;
- a **PVC volumeClaimTemplate** mounting `data_dir`;
- **livenessProbe `/livez`** and **readinessProbe `/readyz`** on the metrics port;
- `podAntiAffinity` to spread pods across nodes;
- a non-root, read-only-rootfs, all-capabilities-dropped security context.

### Per-pod identity (how Raft forms)

The topology is TOML-only and lists every node by its headless-Service DNS name
with a deterministic 40-hex id `sha256("<name>-<ordinal>")[:40]`. Each pod must
announce the id matching its own topology entry. A small **BusyBox init
container** reads the pod's StatefulSet ordinal from its hostname, recomputes that
same id (`sha256sum | cut -c1-40`), and writes the final config (the id PREPENDED,
so it stays a top-level key and is not absorbed into the last topology table) into
an `emptyDir` the main container reads via `--config`. The runtime container stays
distroless / shell-free.

### Helm

```sh
helm install ic deploy/helm/ironcache --namespace cache --create-namespace \
  --set replicas=3 \
  --set clusterSecret.value="$(openssl rand -hex 24)" \
  --set auth.enabled=true --set auth.password="$(openssl rand -hex 24)" \
  --set image.tag=0.1.0 \
  --set persistence.storageClassName=fast-ssd
```

Production guidance baked into `values.yaml`:

- Set a STABLE `clusterSecret.value` (or `clusterSecret.existingSecret`). A blank
  value auto-generates a RANDOM secret on install. A `helm upgrade` keeps it, but
  `helm template` and GitOps tools make a new one every time -- which would split the
  cluster.
- Enable `auth.*` and pin `image.tag` to an immutable version.
- Consider `clusterTls.enabled=true` for a zero-trust pod network (without it whoever can
  read the traffic between the pods can read the data).
- Without replicas of the data, keep `replicas` ODD (3, 5, 7): with one pod more, no more of them
  may fail than before. The 16384 slots are split evenly automatically.
- If the keys of a node must survive the loss of its volume, set `replicas=6` and
  `cluster.replicasPerPrimary=1`: three nodes share the slots, and each has a replica. With six
  machines or more, `podAntiAffinity.type=hard` keeps the two apart. This takes an image newer
  than `0.1.0`.

### Raw manifests

```sh
kubectl create namespace ironcache
# Edit the Secret placeholders (cluster_secret / requirepass) first!
kubectl -n ironcache apply -f deploy/k8s/ironcache.yaml
```

### The console (optional, stateless)

The monitoring/management console (epic #352) is a SEPARATE, stateless workload,
off by default. It is a Deployment of N identical replicas behind a Service (no
PVC, no per-pod identity), so it scales horizontally and any replica serves any
request; see "Console HA" under section 7 for the statelessness details.

- **Helm:** enable it in the same release with `--set console.enabled=true`. It polls
  the nodes of that release (tune `console.replicas`, `console.prometheusUrl`, and the
  `acl.existingSecret` / `console.nodePasswordSecret` / `console.tokensSecret`
  references). It renders a Deployment + Service + (at 2+ replicas) a
  PodDisruptionBudget.
- **Raw manifests:** `kubectl -n ironcache apply -f deploy/k8s/ironcache-console.yaml`
  (edit the Secret placeholders + the Prometheus env first, and switch on the parts
  marked CONSOLE in `ironcache.yaml`).
- **docker-compose:** overlay `docker-compose.console.yml` (two replicas + an nginx
  LB) onto a cache compose file.

In every form: point the console at the nodes (`IRONCACHE_CONSOLE_SEEDS`), a SHARED
Prometheus for consistent history (`IRONCACHE_CONSOLE_PROMETHEUS_URL`), and the
least-privilege node user (`console_monitor`, section 6); set a read token, because it
shows no more than a summary without one; and keep the console Service behind a
VPN-locked LB (#369). The dedicated runbook
(HA model, data-path isolation, security posture, 2-replica walkthroughs) is
[`deploy/CONSOLE_DEPLOY.md`](deploy/CONSOLE_DEPLOY.md).

---

## 6. Enabling auth and TLS

### Client AUTH (requirepass)

Set `requirepass` (TOML) or `IRONCACHE_REQUIREPASS` (env). The server hashes it at
rest (SHA-256); the plaintext never persists past config load. In Helm,
`auth.enabled=true` + `auth.password=...` (or `auth.existingSecret`). Richer ACL
users are loaded from an `aclfile` (`IRONCACHE_ACLFILE`) if you provide one, in Helm
from the Secret in `acl.existingSecret`.

### Least-privilege monitoring users (per-subcommand ACL)

A long-running monitoring service (the bundled console, a metrics poller, a
dashboard) should NOT hold a full-access credential: a single leaked monitoring
password must not be able to mutate or destroy anything. IronCache supports the
Redis 7 per-subcommand ACL rule `+command|subcommand` for exactly this:
`+slowlog|get` grants ONLY `SLOWLOG GET` (never `SLOWLOG RESET`), `+client|list`
grants ONLY `CLIENT LIST` (never `CLIENT KILL`), `+config|get` only `CONFIG GET`
(never `CONFIG SET`), and `+cluster|info` / `+cluster|slots` / `+cluster|shards`
/ `+cluster|nodes` / `+cluster|myid` grant the topology reads without the
`MEET` / `SETSLOT` / `FORGET` mutators a bare `+cluster` would include. The
rules compose Redis-style: `+cmd|sub` is additive on top of other rules, a later
`-cmd` removes the whole command including prior subcommand grants, a bare
`+cmd` grants every subcommand, and a `|sub` rule is rejected for a command that
has no subcommands. The commands that have some are ACL, CLIENT, CLUSTER, COMMAND,
CONFIG, HOTKEYS, LATENCY, MEMORY, OBJECT, PUBSUB, and SLOWLOG. A category rule goes
by the subcommand as well: `+@connection` grants all of CLIENT, and a `-@dangerous`
after it takes away KILL, LIST, NO-EVICT, PAUSE, UNBLOCK, and UNPAUSE. The generic
read-only monitor shape is:

```
user monitor on >CHANGE_ME resetkeys resetchannels -@all +ping +info +slowlog|get +client|list
```

(no key access, no writes, no CONFIG, no KEYS/SCAN, no flush, no bare
`+client`/`+cluster`). Management actions belong on a SEPARATE scoped credential.

`deploy/aclfile.console.example` is a ready-to-adapt aclfile applying this model
to the bundled console, defining the two scoped users it authenticates as
(`IRONCACHE_CONSOLE_NODE_USER` + `IRONCACHE_CONSOLE_NODE_PASSWORD_FILE`; a console has
one login, for polling and for changes): `console_monitor` (read-only:
PING/INFO/SLOWLOG GET/CLIENT LIST, no key access, no mutation) for a console that only
watches, and `console_admin` (the management surface: CONFIG GET/SET, the CLUSTER
mutators, INFO, SAVE, key CRUD) for one that is to manage the cache, and that is
still denied the destructive verbs (FLUSHALL, FLUSHDB, SHUTDOWN, KEYS, SWAPDB,
DEBUG, RESTORE, SLOWLOG RESET, the destructive CLUSTER slot ops, ...) and, by
default, ACL (so a scoped admin cannot rewrite the node's users to escalate
itself; node-ACL management stays on a separate credential). Replace the
`CHANGE_ME_*` passwords, decide how the `default` user is secured, and load it via
`IRONCACHE_ACLFILE`. (Version 0.1.0 does not know `+slowlog|get` and does not start with
it: take it out there.) The exact enforcement is pinned by the
`reference_console_aclfile_loads_and_enforces_least_privilege` test.

TLS uses rustls + the `ring` provider (pure Rust, compiled into the binary by
default; no OpenSSL, no `--features` flag). The full guide (openssl cert generation,
what is and is NOT covered, the client side, and the rotation story) is
[`docs/TLS.md`](docs/TLS.md).

### Client-port TLS (public listener)

`tls=on` + `tls_cert_path` + `tls_key_path`. The client port becomes TLS-only
(plaintext clients are rejected). Server-auth only: client identity is AUTH / ACL
inside the session, NOT a client cert (no mTLS on the client port yet). In Helm,
`tls.enabled=true` + the cert/key. Connect with a TLS-capable Redis client
(`redis-cli --tls --cacert ...`), or with `ironcache cli --tls-ca ...`.

### Cluster TLS + the shared secret (bus + replication)

`cluster_secret` is a long random string that all nodes have. Both ends of a bus or repl
connection prove to each other that they know it, without sending it; a peer that cannot
is dropped, so a stranger who reaches the port cannot join the bus, forge `RAFTMSG`, or
pull replication. Make one with `openssl rand -hex 32`.

`cluster_tls=on` additionally ENCRYPTS those links and REQUIRES
`cluster_tls_cert_path` + `cluster_tls_key_path`. Point `cluster_ca_path` at the
cluster CA so a dialed peer's cert is verified. A single self-signed cluster cert used as
BOTH the cert and the CA verifies against itself -- the simple no-PKI-but-secure setup.
Without TLS the data can be read and changed on its way, so TLS + secret is the recommended
pairing.

### Rotating a certificate

**Client listener: hot reload on `SIGHUP` (#563), no restart.** Replace the
`tls_cert_path` / `tls_key_path` files in place and send the node `SIGHUP`
(`kill -HUP <pid>`). It re-reads those paths, rebuilds + validates the config, and
atomically swaps it in: new handshakes present the new cert, existing connections are
undisturbed. A bad or missing replacement is logged and REJECTED, keeping the previous
good cert live (the listener is never torn down), so re-issue a valid pair and `SIGHUP`
again.

**Cluster bus (`cluster_tls`): still restart-only.** `SIGHUP` does not reload the
intra-cluster cert. To rotate it, replace the cluster cert/key files and restart the
nodes, one after the other. That works as it is if the same CA has signed the new cert. A
self-signed cert that all nodes share is its own CA, so all of them have to know the new one
before the first node shows it: [`docs/TLS.md`](docs/TLS.md) section 4.2 has the steps.

---

## 7. Health, readiness, and metrics

The endpoint is ON by default at `127.0.0.1:9091` (override with `--metrics-addr
<ip:port>`, disable with `--metrics-addr off`). It serves:

- `GET /livez` -> `200` once the process is up and serving (liveness). The
  Kubernetes livenessProbe uses this.
- `GET /readyz` -> `200` only when EVERY shard has finished load-on-boot AND, in
  raft mode, the node knows its leader and its slots, and a replica has a complete
  copy of its primary; `503` otherwise. The readinessProbe uses this -- a node with
  a large snapshot to load, one that has not yet joined a quorum, or a replica that
  is still copying stays out of the client Service and pauses the rolling update
  until it is genuinely ready. The startupProbe uses `GET /readyz?exclude=copy`,
  which does not wait for the copy: Kubernetes would start a pod again that takes too
  long for it.
- `GET /metrics` -> Prometheus exposition (per-shard counter rollup + process and
  raft gauges). Scrape it directly, or enable the chart's `metrics.serviceMonitor`.

Full catalog of every `ironcache_*` series and the key `INFO` fields is in
[`docs/METRICS.md`](docs/METRICS.md); a starter Grafana dashboard ships in the
chart at
[`deploy/helm/ironcache/dashboards/`](deploy/helm/ironcache/dashboards/) (set
`metrics.grafanaDashboard.enabled=true` to auto-provision it) and the Prometheus
alert rules in [`deploy/helm/ironcache/alerts/`](deploy/helm/ironcache/alerts/) (set
`metrics.prometheusRule.enabled=true` to ship them as a PrometheusRule).

When something is wrong at 3am, [`docs/RUNBOOK.md`](docs/RUNBOOK.md) is the
symptom-to-action index: every operator-visible error string, log line, and probe
state, each with what it means, what to check, and how to resolve it.

### Console HA: stateless replicas behind a load balancer

The IronCache console (issue #352) is designed to run as **N identical stateless
replicas behind a load balancer** (issue #363), separate from the data path:

- **No per-instance session state.** Auth is a `Authorization: Bearer` header
  (never a cookie), resolved from config that is identical on every replica, so
  any replica can serve any request; there is no sticky-session requirement.
- **Topology is derived, not stored.** Each replica independently polls the seed
  nodes and rebuilds its view, so replicas converge without shared state.
- **Readiness is per-replica.** The console's own `GET /livez` / `GET /readyz`
  (its HTTP listener) are the load balancer's health checks: `/readyz` returns
  `503` until that replica's first successful poll, so a cold replica is held out
  of rotation, and a replica whose process is DOWN fails the probe and is routed
  around. (Readiness latches once ready, so a still-running replica that has only
  lost backend connectivity keeps serving a degraded view rather than ejecting
  itself; liveness/readiness gate startup + process health, not backend reachability.)
- **History must be SHARED for consistency.** Point every replica at one shared
  Prometheus with `IRONCACHE_CONSOLE_PROMETHEUS_URL`. The alternative,
  `IRONCACHE_CONSOLE_HISTORY_EMBEDDED_HOURS`, keeps a PER-REPLICA in-memory trend
  window, so behind an LB each replica shows a different `/api/timeseries` window
  and a replica loss drops its window. The console logs a boot WARNING if embedded
  history is used on a non-loopback bind for exactly this reason.
- **Least privilege + exposure.** Each replica dials nodes as the scoped
  `console_monitor` user (see the aclfile above), and the console is kept behind a
  VPN-locked, SG-restricted load balancer, not world-reachable (issue #369).

The reference container image (`Dockerfile.console`), the Helm values
(`console.*`), and the raw manifests (`deploy/k8s/ironcache-console.yaml`, including
an egress-restricting NetworkPolicy) ship the HA packaging (#363). The full
deployment runbook -- the HA model, the data-path-isolation guarantee, the security
posture, and the two-replicas-behind-an-LB walkthroughs for compose and k8s/Helm --
is [`deploy/CONSOLE_DEPLOY.md`](deploy/CONSOLE_DEPLOY.md).

---

## 8. Persistence, RPO, and the PVC

`data_dir` is the SINGLE enable switch for durable persistence (the on-disk
snapshot, `dump.manifest` and the `dump-shard-*` files it names) AND the durable Raft log
(`ironcache-raft-<bus-port>.log`). With no `data_dir` the node is purely in-memory
and the Raft log lands in the OS temp dir (lost on a `/tmp`-clearing reboot) -- so
ALWAYS set `data_dir` (onto a PVC) for a cluster.

Every server needs a `data_dir` of its own. Of two servers with the same one, each would
replace the snapshots of the other, so a server locks the folder, and a second one does not
start: `another process uses the data_dir '...'`. The lock is gone as soon as the server has
ended, however that happens, and it leaves no file behind. On a network drive it only keeps
away servers on the same machine.

RPO is governed by the save policy: `save_interval_secs` + `save_min_changes` (the
Redis `save <seconds> <changes>` cadence). Two different defaults are in play, so
be precise about which you are running. The BUILT-IN default is
`save_interval_secs = 0` -- periodic saves are OFF until you configure a cadence
(a final save on graceful shutdown STILL runs whenever `data_dir` is set, so a
data_dir-only setup has shutdown-save durability but loses everything since the
last explicit SAVE/BGSAVE on an ungraceful crash). The deploy artifacts in this
repo (`deploy/ironcache.example.toml`, compose, Helm, raw k8s) all configure
900s / >=1 change, which means up to ~15 minutes of writes can be lost on an
ungraceful crash of a single node; tighten the interval for a smaller RPO at the
cost of more I/O.

A graceful shutdown (SIGTERM, SIGINT, `SHUTDOWN`) performs a final save, unless nothing
has changed since the last one. Before that the node begins to refuse writes with
`-LOADING`, so whatever was acknowledged is in the snapshot. The save may take
`shutdown_save_timeout_secs` (default 45). If it fails or takes longer, the process logs
`STOPPED WITHOUT SAVING` and exits with code 1. In a cluster,
a primary with replicas first gives its place to one of them, so nobody has to wait and
nothing is lost while it is away. For that it has `shutdown_failover_timeout_secs`
(default 10), but mostly it takes some milliseconds. The
supervisor has to grant these times and a little more: the StatefulSet's
`terminationGracePeriodSeconds` (75s, 10s of which go to the preStop sleep), systemd's
`TimeoutStopSec` (90s in the unit), `stop_grace_period` in the compose files (60s, and 75s
for the cluster).
`docker stop` waits for 10s only, unless the container was started with
`--stop-timeout 60`. Raise the limit and the supervisor's time together for a large
dataset.

In a cluster, `min_replicas_to_write` bounds how many ACKNOWLEDGED writes a failover can
lose to the async-replication window: an owner refuses writes while fewer replicas than that
have a recent copy. It does not wait for them, so the last writes may not have reached them.
`WAIT` tells a client when they have.

Each pod gets its own PVC via the StatefulSet `volumeClaimTemplate`
(`ReadWriteOnce`, default 10Gi); set `persistence.storageClassName` to an SSD class
in production. PVCs are NOT deleted by `helm uninstall` / `kubectl delete sts` --
remove them explicitly when you mean to discard data.

### Dedicated persist core (snapshot tail latency)

During a save the off-datapath `ic-persist-<shard>` thread reads the frozen keyspace to
encode + fsync it. Under the thread-per-core model that thread is an EXTRA runnable thread
on top of the shard threads, so on a fully-pinned box (all cores serving) it lands on a
serving core and steals serving time, stretching the request-latency tail during the save.
`persist_cpu` (env `IRONCACHE_PERSIST_CPU`, CLI `--persist-cpu`) dedicates a core to it so
the encode runs off the datapath cores. It is Linux-only (a no-op elsewhere) and defaults
to `off` (no pin, unchanged behavior).

**Under systemd** the unit has to allow it: `SystemCallFilter=sched_setaffinity`. The packaged
one does, but not the one that came with versions up to 2026.0921.1. With a copy of that, or without
the line in a filter of your own, systemd kills the server at its first save.

The recommended deployment gives the server ONE extra core: pin the datapath (shards) to
`0..N-1` with `taskset` and set `persist_cpu` to core `N`. `sched_setaffinity` is bounded
by the process cpuset, not by the inherited `taskset` mask, so the persist thread escapes
onto core `N` even though the datapath is confined to `0..N-1`:

```sh
# 8 datapath cores (0-7) + 1 dedicated persist core (8). The persist thread escapes the
# taskset mask onto core 8; the shards stay on 0-7.
IRONCACHE_PERSIST_CPU=8 taskset -c 0-7 ironcache --port 6379 --shards 8 server
```

On Kubernetes, request one extra CPU beyond the shard count, set the pod's CPU manager
policy to `static` (so the datapath cores are exclusive), and set `IRONCACHE_PERSIST_CPU`
to a reserved core id. `auto` instead reserves the HIGHEST core of the process's current
affinity mask, which suits a deployment that has already confined the datapath to the
lower cores via a cpuset.

Trade-off (the tunability tenet: a knob with a safe default): dedicating a core costs you a
serving (or spare) core, so it only pays off on a host with a core to spare. And it is a
PARTIAL fix: pinning removes the persist thread's CPU steal but not its MEMORY-BANDWIDTH
share (it still reads the frozen keyspace), so it closes part, not all, of the gap to
millisecond-class snapshot tails. Confirm the pin is live: the server logs
`persist thread pinned to cpu(s) [...]` once on the first save, and
`CONFIG GET persist-cpu` reports the effective value.

### Dump-format compatibility policy

The on-disk snapshot (`dump.manifest` + the `dump-shard-*` files) carries an integer
FORMAT VERSION, bumped only on a breaking layout change. A binary reads the versions up to
its own. A start with a NEWER dump (a downgrade or a failed-upgrade rollback) emits a LOUD
`ERROR` log, sets the dump aside in a folder in the `data_dir`, where no save overwrites it, and
starts with an empty keyspace. Set `refuse_empty_start_on_version_mismatch = true`
(`IRONCACHE_REFUSE_EMPTY_START_ON_VERSION_MISMATCH=true`) to FAIL CLOSED: the node refuses to
boot instead, so you can roll the correct binary forward again before clients see an empty
cache. Practical rule: upgrade format versions forward only, and when you must roll a binary
back, restore a snapshot the older binary can read (or wipe the `data_dir`) rather than pointing
it at a newer dump.

The same happens with a dump that is damaged, except that the node starts with every file that is
still good (`docs/RUNBOOK.md`, "Damaged snapshot").

A downgrade has a second boot hazard: the config FILE. If a newer build wrote a config
key the older binary does not recognize, the old binary hard-fails at boot (the config
file is STRICT by default, so an unknown key is a typo-guard, not a silent drop). To keep
a rollback from bricking on a forward-incompatible key, set the config-rollback escape
hatch on the OLD binary: `ignore_unknown_config_keys = true`
(`IRONCACHE_IGNORE_UNKNOWN_CONFIG_KEYS=true`, or `--ignore-unknown-config-keys`). It turns
an unknown FILE key into a loud WARN that NAMES the ignored key and lets the node boot,
while still applying every key the old binary DOES understand; it relaxes unknown keys
only, so a malformed file or a bad value still fails. Leave it OFF in steady state (so a
real typo is still caught) and set it only for the rollback (CONFIG.md, #527).

---

## 9. Raft cluster formation, quorum, and scaling

- **Formation (TURNKEY)**: in raft mode every node boots from the SAME topology
  (the voter set + the peer bus addresses, `host:(port+10000)`, AND for each node its
  `slots`, or the node whose replica it is, `replica_of`). A new cluster begins as soon as
  ALL of them are up. Then they elect a leader, which takes one to two seconds. In a new
  cluster the leader has the topology's nodes, slots and replicas decided, all of it at
  once, through the replicated log, so all nodes converge on one ownership view --
  `cluster_state:ok` with all 16384 slots assigned -- with NO operator action.
  You do NOT hand-run `CLUSTER MEET` / `CLUSTER ADDSLOTS` / `CLUSTER REPLICATE` for what is
  in the topology; those commands are reserved for RUNTIME changes (adding a node,
  rebalancing). The declared slots and replicas only count if nothing has ever been decided
  about the cluster, so a node RESTART does not take back any runtime change, migration or
  failover.
  The same is true of who has a vote: the first leader writes that to the log, and after
  that only `CLUSTER MEET` and `CLUSTER FORGET` change it. So the topology has to be the
  same on all nodes when the cluster begins: the nodes, their slots, and who is a replica of
  whom. If one node was told something else, none of them begins anything, and their logs
  say which one it is. Later on the topology only says where a node finds the others, and
  whom it asks first if it has lost its disk.
- **Why all of them have to be up at first**: a node with nothing in its log can't tell
  whether it is new, or has lost its disk. So it asks the others how far they have got
  (ADR-0041). One that does not answer may be the only one that knows more. If that takes
  longer than 5 seconds, the log of each waiting node says which one is missing, and why. Once
  the cluster has begun, a majority is enough.
- **A node that has lost its disk** only has to be started again, with the same
  configuration. It asks the others, and the leader tells it everything. The topology may be
  out of date, as long as one of the nodes in it is still there: that one names the others. If
  most of the nodes have lost their disks, and all are up again, they go on with what the one
  knows that knows the most. As long as too many are missing for that, the node waits, and
  says so in its log.
- **A node that gets another address** needs the new one in its own configuration. The others notice
  it by themselves within some seconds, see "A node has another address" in
  [docs/RUNBOOK.md](docs/RUNBOOK.md). With names that stay the same, as in Kubernetes and in Compose,
  there is nothing to do.
- **Names**: peer DNS is resolved LAZILY at dial time, so a peer that is not up yet does not
  abort another node's boot -- the others try again and again. If a name has an IPv4 and
  an IPv6 address, both are tried, the IPv4 one first.
- **Without slots in the topology** (`slots = []` for every node), the nodes still find each other and
  elect a leader, but all keys are refused with `-CLUSTERDOWN Hash slot not served` until somebody has
  given the slots away: with `CLUSTER ADDSLOTSRANGE`, or all at once with `redis-cli --cluster create
  <host>:<port> ...` and the addresses of all nodes. That makes some of them replicas as well, if it is told to
  (`--cluster-replicas 1`).
- **Quorum / PDB**: a Raft cluster needs a majority alive: two of three nodes, three of five,
  but four of six. So an even number only makes sense if the nodes are needed anyway, as with
  three primaries and a replica of each. The PodDisruptionBudget (`maxUnavailable: 1`) ensures a
  voluntary disruption (drain, rolling node upgrade) takes at most one pod at a time, so a 3-node
  cluster always keeps its 2-node majority.
- **Scaling / durability**: `min_replicas_to_write` is the write-side durability
  knob -- raise it toward the number of replicas that every owner has for stronger
  durability (a failover loses less) at the cost of write availability when a replica is
  down. New nodes have to be let in, and get slots with `CLUSTER REBALANCE APPLY` (below). More
  `replicas` in the chart only start the pods for that ([deploy/SCALING.md](deploy/SCALING.md)).

### Cluster on bare metal (three hosts)

The same turnkey formation works on three plain Linux hosts (VMs or metal, any
cloud) with no orchestrator -- the per-node configs below are the
`deploy/compose/config/node*.toml` pattern with real host addresses. Install the
binary + units on each host first (section 3 "Bare-metal install", including the
persistence edit -- a cluster node NEEDS `data_dir` for its durable Raft log).

**1. One TOML per node** at `/etc/ironcache/ironcache.toml` (read by default). All
three files are IDENTICAL except `cluster_announce_id`. Node ids are any stable
40-hex strings (`openssl rand -hex 20` once per node); each node's
`cluster_announce_id` MUST equal its own `[[cluster_topology.nodes]]` entry's `id`
(`Config::validate` enforces the match and rejects slot gaps/overlaps/dup ids --
pre-flight with `ironcache check --config /etc/ironcache/ironcache.toml`). Host A:

```toml
bind = "0.0.0.0"
port = 6379
cluster_enabled = true
cluster_mode = "raft"
cluster_announce_id = "<HOST-A-40-hex-id>"   # the ONLY per-node line
data_dir = "/var/lib/ironcache"
save_interval_secs = 900
save_min_changes = 1
min_replicas_to_write = 0                    # see "Replicas" below

[[cluster_topology.nodes]]
id = "<HOST-A-40-hex-id>"
host = "10.0.0.1"                            # DNS names also work (resolved lazily)
port = 6379
slots = [[0, 5460]]

[[cluster_topology.nodes]]
id = "<HOST-B-40-hex-id>"
host = "10.0.0.2"
port = 6379
slots = [[5461, 10922]]

[[cluster_topology.nodes]]
id = "<HOST-C-40-hex-id>"
host = "10.0.0.3"
port = 6379
slots = [[10923, 16383]]
```

The settings of the server have to stand above the first node. TOML makes whatever comes after
`[[cluster_topology.nodes]]` a part of that node, also at the end of the file. The server does not start
then, and says which setting it is. (Versions up to 2026.0921.1 ignored it without a word, also a password.)

`host` and `port` are what the other nodes connect to, and what every node tells its clients
(`CLUSTER SLOTS`, `-MOVED`). So clients have to reach the nodes there, too. `bind` only says where
a node listens, with all of its three ports (see 2.). It has to be an address of its own machine, or
`0.0.0.0` for all of them. With the default, `127.0.0.1`, only programs on the same machine reach it, so
the nodes would not find each other. The address in the topology does not have to be one of the machine
itself: a router or a container may pass the connections on. If it does so from another `port`, then it
has to do the same with that one plus 10000, and plus 20000.

**2. Network**: open THREE ports between the hosts -- `6379` (client), `16379`
(cluster bus, `port + 10000`), `26379` (replication, `port + 20000`) -- plus
`9121` from your monitoring network if you scrape metrics. The bus/repl ports are
derived, never configured.

**3. Secret**: set the SAME `IRONCACHE_CLUSTER_SECRET` on every node (a systemd
drop-in `Environment=` line, or TOML `cluster_secret`); without it the node boots
with a LOUD unauthenticated-bus warning. Add `cluster_tls` (section 6) when the
inter-host network is not trusted.

**4. Boot all three** (`systemctl restart ironcache`), in ANY order -- an early node waits
for the others, and the cluster begins when the last one is up. (After that, two of them are
enough.) The elected leader auto-applies the declared topology (the turnkey
formation above): no `CLUSTER MEET`, no `ADDSLOTS`.

**5. Verify** from any host:

```sh
redis-cli -c -h 10.0.0.1 cluster info    # cluster_state:ok, cluster_slots_assigned:16384,
                                         # cluster_known_nodes:3, cluster_raft_leader:<id>,
                                         # and the same cluster_raft_id on every node
redis-cli -c -h 10.0.0.1 cluster slots   # the three ranges above
redis-cli -c -h 10.0.0.1 set smoke ok    # -c follows the -MOVED redirect to the owner
```

**Replicas.** Each of these nodes has a third of the data, and nobody else has a copy of
it. A replica is a node of its own, as in Redis Cluster: it copies everything that one
other node, its primary, has, and owns no slots. So for a replica of every node, run a
second server on each host, for the node of ANOTHER host: say, A gets a replica of B, B one
of C, and C one of A. It has a port and a `data_dir` of its own (with port 6380 it also needs
16380 and 26380 open), and an entry in the topology of all nodes, without slots, that says
whose replica it is:

```toml
[[cluster_topology.nodes]]
id = "<HOST-A-SECOND-40-hex-id>"
host = "10.0.0.1"
port = 6380
slots = []
replica_of = "<HOST-B-40-hex-id>"
```

All six nodes vote. The cluster goes on as long as four of them are up, so any one host can
fail. If fewer are left, the primaries that have replicas stop, too: they refuse all commands about
their keys with `-CLUSTERDOWN The cluster is down`, because somebody else may have their place, and
go on when enough nodes are back (ADR-0039).

Like the slots, `replica_of` only counts when a new cluster begins. From then on the Raft log
says who copies whom, also when a replica has taken the place of its primary, so the two do not
change back when they are started again. (Versions up to 2026.0921.1 ignore it without a word.) In
a cluster that is there already, tell each new replica once whose it is, after it has been let in
(`CLUSTER MEET`, "Scale-out" below):

```sh
redis-cli -h 10.0.0.1 -p 6380 cluster replicate <HOST-B-40-hex-id>
redis-cli -h 10.0.0.1 -p 6380 cluster nodes      # it is a "slave" of B now
```

A node that has slots, or keys, refuses that, as in Redis: a replica replaces all it has with
the data of its primary. For the same reason, a node whose snapshot has keys does not begin a
new cluster as a replica, and the others wait for it. Its log says what to do.
There is a second form of the command, `CLUSTER REPLICATE <node-id> <slot> [slot
...]`, which any node accepts for another one: that one becomes a replica of the node that
owns these slots. (There is no `REPLICAOF`/`SLAVEOF`.) The replica then copies the data over
the replication port, serves reads on connections that have sent `READONLY`, and takes over
all slots of its primary when that has said nothing for `failover_timeout_secs`, neither to it
nor to the node that leads the cluster. (It does not if it had already been without a connection for
more than `failover_max_age_secs` by then.) A primary that
is started again sooner than that asks its replicas before it serves. If one of them has newer
data than the last snapshot, which is what mostly happens after a crash, that one takes over.

`INFO replication` on the replica says `master_link_status:up` when it has everything. As long as
an owner has no such replica, `min_replicas_to_write >= 1` fails EVERY write to it with
`-NOREPLICAS Not enough good replicas to write.` So keep it 0 until all of them have one.

A replica and its primary may have different numbers of `shards`. But there is a connection for each
two of them that can have the same keys: 8 for 8 and 8 shards, also 8 for 8 and 4, but 56 for 8 and
7. So give them the same number, or let one be a multiple of the other.

**Scale-out (adding a fourth host).** The Raft-native join flow is: the new node boots with
`cluster_mode = "raft"`, an empty `data_dir`, and the FULL topology including itself, which
tells it where the others are. It asks them, hears that there is a cluster without it, and
waits as a NON-VOTER. Its log says so. The operator runs
`CLUSTER MEET <host> <client-port>` on any node of the cluster, the joiner is staged as a
non-voting LEARNER (the quorum stays 3), and AUTO-PROMOTES to a voter once its log catches
up. The other nodes find the new one through the log, so their files can stay as they are. A
node that has lost its disk asks the nodes in its file, and they name all others. Only a node
whose file names nobody else needs a change, like the first one of a cluster that had only
one at the beginning. Without its disk, it would begin a cluster of its own.

With `cluster_raft_joining = true` (or `IRONCACHE_CLUSTER_RAFT_JOINING=true`), the new node
never begins a cluster, whatever is in its topology. That is not needed if a node of the
cluster is in there.

The node that gets the command asks the new one on its cluster-bus port (client port + 10000)
for its id, and whether it is free. If it gets no answer within a few seconds, or if the node belongs to
another cluster or is about to begin one, the command is an error that says why, and nothing
has changed. The new node must not run an older version than the others: 0.1.0 does not
answer that question.

`CLUSTER FORGET <id>`, also on any node, lets one go. As long as it has slots it is
refused, so move those to other nodes first. (Slots of a replica are its primary's, so a replica
can go at any time.) It is refused, too, if most of the nodes that would be left are down, because then
nothing could be decided any more. So let those go first that are gone for good. If the leader goes, the
others elect another one. Stop the node afterwards. Send the command only once: all nodes hear of it.
(`redis-cli --cluster del-node` sends it to each of them, so it can't be used.)

If a node with slots is gone for good, and has no replica that could take its place, the keys in its
slots are lost. Then `CLUSTER DELSLOTSRANGE <first> <last>` takes the slots away from it, and
`CLUSTER ADDSLOTSRANGE <first> <last>` gives them to the node that gets this command.

All of this is tested with real processes (`crates/ironcache/tests/cluster_processes.rs`).

**If most of the nodes are gone for good**, and not only their disks, the others can't elect a leader any more. Then
`CLUSTER RECOVER` tells one of them to go on alone. It keeps its keys and what it knows of the nodes and slots, and the
others can join it again. Before that, it asks all others whether one of them knows more, and whether there are enough of
them after all. But it can't tell whether those that do not answer are really gone, so make sure of that first: see "Lost
raft quorum" in [docs/RUNBOOK.md](docs/RUNBOOK.md#lost-raft-quorum-no-leader).

**Moving slots after growth**: `CLUSTER REBALANCE` (or `... DRYRUN`) prints the
read-only per-node plan (`current_slots` / `target_slots` / `slots_to_move`).
`CLUSTER REBALANCE APPLY` (raft mode only) has the slots divided evenly. Once is enough: all slots that have
to move begin with it at the same time, and the nodes do the rest. The new node of a slot copies its keys, and then
everything that changes in them, while the old one serves them as before. As soon as the new node has everything, the
old one gives it the slots. For that, all clients of the old node wait for a moment, usually some milliseconds, and up to
some tens of them if more than a thousand slots go together. Whoever then wants something of these slots is sent on
(`-MOVED`). Everything that was confirmed to them is there. After that the old node removes the keys of the slots, a few at
a time, so its memory gets free a little later.

The command answers when the nodes have agreed on what moves, and not when it is there. It can be sent again at any time:
slots that are on their way count for the node that gets them.

All nodes that `CLUSTER NODES` shows get their share, also one that is down at the moment. Slots that are to go there stay
where they are until it is back. If it does not come back, `CLUSTER FORGET <id>` calls these moves off, and another
`CLUSTER REBALANCE APPLY` divides the slots among the nodes that are left.

`CLUSTER MIGRATESLOTS SLOTSRANGE <first> <last> [<first> <last> ...] NODE <dest-id>` moves the slots that you name, as in
Valkey 9. More `SLOTSRANGE ... NODE ...` for other nodes can follow in the same command. Any node can get it, whoever has the
slots now (in Valkey, that must be the one that has them). **To take a node out**, give all of its slots to the others in this
way. When `CLUSTER NODES` shows none for it any more, `CLUSTER FORGET <id>` lets it go. This, for example, empties a
fourth node that got its slots with `REBALANCE APPLY`:

```
CLUSTER MIGRATESLOTS SLOTSRANGE 0 1364 NODE <a> SLOTSRANGE 5461 6825 NODE <b> SLOTSRANGE 10922 12287 NODE <c>
```

`CLUSTER CANCELSLOTMIGRATIONS` calls off all moves of slots that are about to leave the node that gets the command. If some
of them have arrived at their new node just before that, it is too late for these, and the reply is an error that names them.

`CLUSTER SETSLOT <slot> MIGRATING <dest-id>` moves a single slot in the same way. Any node can get this
command, and it answers at once. `CLUSTER SETSLOT <slot> NODE <dest-id>` does the same, but answers when the
slot is there. If that takes longer than 10 seconds, it says so with an error, and the slot is still on
its way. `CLUSTER SETSLOT <slot> STABLE` calls a move off, and the new node removes what it has copied.
`CLUSTER NODES` shows the moves of the node that you ask, at the end of its own line: `[5->-<id>]` for a slot
that is about to move to that node, and `[5-<-<id>]` for one that is about to come from it.

- If slots do not arrive, the log of the new node says why it can't copy them, and the log of the old node
  why it does not give them away. Until then the old one goes on with them.
- The new node needs memory for the keys. If it has too little (`maxmemory`), it evicts keys as usual, and these can be some
  that have just arrived. If it may not evict anything (`maxmemory-policy noeviction`), it removes what it has of these slots
  so far, so that its own clients can go on writing, says so in its log, and tries it again after a pause. The old node goes on
  with them until then.
- The new node has the keys only in its memory at first, like everything that clients write, and the old one removes its
  own. So send a `BGSAVE` to the new node when the slots are there. Its replicas copy the keys, too, but after a large move
  they may need a while.
- A node that is gone for good can't give its slots away. If it had no replica,
  `CLUSTER DELSLOTSRANGE` takes them away from it, and `CLUSTER ADDSLOTSRANGE` at another node gives them
  to that one, without their keys. If they were about to move when it failed, their new node may have the last copy of these
  keys, and `DELSLOTSRANGE` would have it removed. See
  [docs/RUNBOOK.md](docs/RUNBOOK.md#slots-do-not-arrive-at-their-new-node) first.
- `redis-cli --cluster reshard` and `rebalance` can't be used: they move the keys themselves, with `MIGRATE`, which does not
  exist here. `fix` can't give out slots that nobody has, because it does that in a `MULTI`, where a raft cluster can't be
  changed. Use `CLUSTER ADDSLOTSRANGE` instead.

**From a single server to a cluster** (raft mode), with its data:

1. Write the configuration of all nodes with the same topology. The server that has the data gets all slots in it
   (`slots = [[0, 16383]]`), and the others get none (`slots = []`).
2. Stop the server (it saves everything if it has a `data_dir`), and start all nodes: this one with the `data_dir` that it had,
   and the others with new, empty ones. The number of shards may be another one.
3. When `CLUSTER INFO` says `cluster_state:ok`, send `CLUSTER REBALANCE APPLY` to one of them. The slots move to the others, with
   their keys, while clients go on.

Do not divide the slots in the topology instead. Then clients go to the other nodes for their slots from the beginning, but the
keys are still at this one. It says so in its log: see "Keys that nobody can reach" in
[docs/RUNBOOK.md](docs/RUNBOOK.md#keys-that-nobody-can-reach).

---

## 10. What is tested, and what is not

A single server is tested a lot, and a cluster with real processes on one machine. Nobody has tried yet, or not since much
of it was written anew: clusters on several machines, Kubernetes on real ones, and runs of weeks.
[docs/PRODUCTION_READINESS.md](docs/PRODUCTION_READINESS.md) has the whole list, and what to know before you rely on
IronCache.

---

## 11. Crash troubleshooting (panics, backtraces, core dumps)

The release binary is built `panic = "abort"` (a panic terminates the process
immediately, with no orderly unwind) and is size-stripped, but it is tuned so a
crash is still diagnosable.

### What you always get: the panic hook

At boot, before any listener binds, the server installs a process-wide panic hook.
The instant a panic fires, and BEFORE the abort, it writes ONE actionable `ERROR`
line through the normal log sink (stderr, i.e. journald under the systemd unit):

```
ERROR ironcache::panic: ironcache PANICKED and is aborting: <message> (at
  <file>:<line>:<col>; build <version>). Please report this crash at
  https://github.com/ELares/IronCache/issues
```

The `file:line:col` LOCATION is baked into the binary as static string data, so it
is present even on the stripped release artifact regardless of `strip`. That single
line already tells you WHERE it crashed and on WHICH build, so a bug report is
actionable even without a backtrace.

### Turning on the backtrace: RUST_BACKTRACE

Set `RUST_BACKTRACE=1` (or `full` for unabridged frames) in the process
environment. The packaging systemd unit ships it on:

```ini
# packaging/ironcache.service, [Service]
Environment=RUST_BACKTRACE=1
```

With it set, the panic hook ALSO logs a captured backtrace after the summary line.
The release profile keeps the SYMBOL TABLE (`[profile.release] strip =
"debuginfo"` in the root `Cargo.toml`, NOT `strip = "symbols"`), so on a
system-linker build the backtrace frames resolve to FUNCTION NAMES.

Two caveats worth knowing up front:

- The published **static-musl** binary (the one the container image and the
  release tarballs ship) is linked by `zig cc`, which strips it FULLY, so its
  backtrace frames are raw addresses. On that artifact the panic hook's own
  `file:line` line is your crash site; for named frames, reproduce the crash with a
  from-source or glibc `cargo build --release` (which retains the symbol table).
- Full `file:line` on EVERY backtrace frame needs DWARF line tables, which the
  release build omits for size. Use the hook's `file:line` for the crash site, or a
  debug `cargo build` when you want line numbers throughout the trace.

Read it from the journal:

```sh
journalctl -u ironcache -n 100 --no-pager        # recent logs incl. the panic line
journalctl -u ironcache -p err --no-pager         # only ERROR (the panic summary + trace)
```

You can also force a panic on a `--release` build to see exactly what an operator
would get, using the shipped demonstration example:

```sh
RUST_BACKTRACE=1 cargo run -p ironcache --example forced_panic --release
```

### Core dumps

For a post-mortem beyond the backtrace (inspecting memory, all threads), enable
core dumps. On a `systemd-coredump`-equipped host they are captured automatically
and read with `coredumpctl` (no writable path needed in the sandbox, because
`systemd-coredump` collects the core out of process):

```sh
coredumpctl list ironcache            # crashes captured for the unit
coredumpctl info ironcache            # signal, command line, and a symbolized trace
coredumpctl gdb ironcache             # open the newest core in gdb (needs gdb installed)
```

Notes for this unit:

- The core is stored under `/var/lib/systemd/coredump/` (compressed) and indexed by
  the journal; `coredumpctl` finds it by unit name even though the service runs as a
  transient `DynamicUser`.
- `abort()` raises `SIGABRT`, which is a core-generating signal, so a
  `panic = "abort"` crash DOES produce a core when core dumps are enabled.
- If cores are disabled globally, raise the limit
  (`ulimit -c unlimited` / `LimitCORE=infinity` in the unit) and confirm
  `/proc/sys/kernel/core_pattern` routes to `systemd-coredump` (the distro default);
  the unit's strict `ProtectSystem`/`PrivateTmp` sandbox does not block out-of-process
  `systemd-coredump` collection.
- Symbols: `coredumpctl` resolves function names from the binary's symbol table.
  A system-linker build retains it (`strip = "debuginfo"`, as above); the shipping
  static-musl binary is stripped, so for named frames from a core, load it against a
  from-source / glibc build of the SAME commit. Either way, keep the exact binary
  that produced the core on hand for the cleanest symbolization.

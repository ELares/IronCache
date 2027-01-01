<p align="center">
  <img src="docs/assets/ironcache-logo.png" alt="IronCache" width="320">
</p>

# IronCache

**A Redis-compatible cache in one static Rust binary: thread-per-core, replicated, clustered.**

IronCache speaks the Redis wire protocol (RESP2 and RESP3) and keeps the observable
Redis contract for the commands it implements, so existing Redis clients, libraries,
and `redis-cli` work against it unchanged. It is a shared-nothing, thread-per-core
engine: the keyspace is sharded so each shard is owned and mutated by exactly one
core, with no hot-path locks. It ships as a single static binary that carries the
server plus the operator tooling (config preflight, a verified self-upgrade, a
connectivity smoke client).

The engine is functional and broad: 207 client-facing commands (what a live server
reports via `COMMAND COUNT`; the registry is `CLIENT_COMMAND_NAMES` in
`crates/ironcache-server/src/command_spec.rs`) across all the core
data types, transactions, pub/sub with keyspace notifications, blocking commands,
on-disk persistence, and an opt-in Raft-governed multi-node cluster with replication,
automatic failover, and online slot migration. It does not have Lua scripts, streams, geo
commands or modules ([the whole list](docs/COMMAND_COVERAGE.md#what-is-missing)). It is
exercised by 3,900+ in-tree tests, a harness that compares its replies with those of a real
`redis-server`, and a real client-driver matrix (redis-py, go-redis, ioredis) in both
single-node and cluster mode.

This project is also an experiment in method: it uses AI to mine prior art, propose
approaches, and adversarially verify every load-bearing claim before trusting it. The
[research corpus](docs/research/) and the version-pinned
[`claims.yaml`](docs/prior-art/claims.yaml) are the output of that process.

---

## Features

### Wire protocol and data types

- **RESP2 and RESP3**, negotiated by `HELLO`, with the error texts of Redis.
- **Strings and numerics**: GET/SET (with the full option set), GETSET, GETDEL,
  GETEX, SETEX/PSETEX/SETNX, APPEND, STRLEN, GETRANGE/SETRANGE/SUBSTR,
  INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT, MGET/MSET/MSETNX.
- **TTL / expiry**: EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT, TTL/PTTL,
  EXPIRETIME/PEXPIRETIME, PERSIST, with active and lazy reaping.
- **Lists**: LPUSH/RPUSH(/X), LPOP/RPOP, LRANGE, LINDEX, LSET, LINSERT, LREM, LTRIM,
  LPOS, LMOVE/RPOPLPUSH, LMPOP.
- **Hashes**: HSET/HMSET/HSETNX, HGET/HMGET/HGETALL/HKEYS/HVALS, HDEL, HLEN, HEXISTS,
  HSTRLEN, HINCRBY/HINCRBYFLOAT, HRANDFIELD, HSCAN, HGETEX, HSETEX, HGETDEL, and a TTL for
  each field (HEXPIRE and its relatives).
- **Sets**: SADD/SREM, SMEMBERS, SISMEMBER/SMISMEMBER, SCARD, SPOP, SRANDMEMBER,
  SMOVE, SINTER/SUNION/SDIFF (and the STORE + CARD variants), SSCAN.
- **Sorted sets**: ZADD, ZREM, ZSCORE/ZMSCORE, ZRANK/ZREVRANK, ZINCRBY, ZCARD,
  ZCOUNT/ZLEXCOUNT, the full ZRANGE family (by index/score/lex, plus ZRANGESTORE),
  ZPOPMIN/ZPOPMAX, ZMPOP, ZRANDMEMBER, ZUNION/ZINTER/ZDIFF (and the STORE / CARD
  variants), ZREMRANGEBY*, ZSCAN.
- **Bitmaps**: SETBIT/GETBIT, BITCOUNT, BITPOS, BITOP, BITFIELD/BITFIELD_RO.
- **HyperLogLog**: PFADD, PFCOUNT, PFMERGE (Redis-compatible dense representation).
- **Generic keyspace**: DEL/UNLINK, EXISTS, TYPE, KEYS, SCAN, DBSIZE, RANDOMKEY,
  RENAME/RENAMENX, COPY, MOVE, SWAPDB, TOUCH, FLUSHDB/FLUSHALL, OBJECT, SORT/SORT_RO,
  DUMP/RESTORE (in the format of Redis).

### Transactions, pub/sub, and blocking

- **Transactions**: MULTI/EXEC/DISCARD with WATCH/UNWATCH dirty-CAS, on any keys of a
  node.
- **Pub/Sub**: SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE, PUBLISH, PUBSUB
  introspection, fanned out across shards by a cross-shard coordinator, and in a raft
  cluster to the clients of all nodes.
- **Keyspace notifications**: the Redis `notify-keyspace-events` keyspace and
  keyevent events (including `expired` / `evicted`), delivered through the same
  Pub/Sub fan-out. Disabled by default; the write hot path pays nothing until a flag
  is set.
- **Blocking commands**: BLPOP/BRPOP, BLMOVE/BRPOPLPUSH, BLMPOP, BZPOPMIN/BZPOPMAX,
  BZMPOP, and WAIT, on any keys of a node.
- **Client-side caching**: CLIENT TRACKING with all modes of Redis 7.4. Clients hear of every
  change of what they have read, whoever makes it.

### Architecture

- **Thread-per-core, shared-nothing**: there is one shard for each core, with a thread of its
  own. Only this thread touches the data of the shard, so there are no hot-path locks. Rust
  ownership makes that rule a compile-time guarantee. The operating system decides on which
  core a thread runs; `taskset` can pin the whole server.
- **One acceptor** that gives the connections to the shards in turn, with a cross-shard
  coordinator for multi-key, whole-keyspace, and pub/sub commands.
- **A swappable Runtime seam**: the data path is written against a `Runtime` trait,
  with a portable tokio (epoll/kqueue) implementation and an **optional io_uring
  datapath** on Linux (default-off, opt-in; see [Build features](#build-features))
  behind the same seam.
- **A Dash extendible-hashing index by DEFAULT**: since the #285 flip, each slot's
  key index is the Dash table (the `ironcache-dashtable` crate) instead of a
  SwissTable. Segments grow one at a time, so there is no power-of-two doubling
  trough and bytes/key stays FLAT as the keyspace grows (measured, see
  [Benchmarks](#benchmarks)), at throughput parity. The SwissTable arm stays built
  and CI-gated behind the `hashbrown-index` build feature, so the flip is
  reversible.
- **Large collections do not stop a shard**: a sorted set knows the rank of its members, sets
  and hashes grow in small steps, and a command that asks for a part of a collection only
  looks at that part (ADR-0047, ADR-0048).
- **Eviction**: a `maxmemory` ceiling with a configurable policy (default
  `allkeys-lru`).

### Durability and persistence

- **On-disk snapshot**: SAVE / BGSAVE / LASTSAVE write a per-shard snapshot
  (`dump-shard-<n>-<save id>.icss`) plus a manifest under `data_dir`. A save that fails or is
  interrupted leaves the snapshot before it complete.
- **Load on boot**: a node with a `data_dir` restores its keyspace at startup;
  `/readyz` does not report ready until every shard has finished loading, and whoever
  connects before that waits.
- **Save policy**: `save_interval_secs` + `save_min_changes` (the Redis
  `save <seconds> <changes>` cadence), with a final save on graceful shutdown.
- **Write-side durability bound** in a cluster: `min-replicas-to-write` /
  `min-replicas-max-lag` (as in Redis, off by default) refuses a write (`-NOREPLICAS`)
  unless enough replicas have a recent copy, bounding the failover loss window.

### Clustering and high availability (opt-in)

- **Raft-governed control plane**: the 16384-slot ownership map, the config epoch,
  the node roster, and replica roles live in a replicated log. User data never enters
  the Raft log; only the cluster control state does.
- **Slot routing**: CRC16 slot hashing (Redis-identical), with `-MOVED` redirects like
  Redis Cluster.
- **Replication**: asynchronous, without a fork. A replica has a copy of everything that
  its primary has. Each shard gets its data straight from the shards of the primary that
  have it, and after a broken connection only what has changed meanwhile. Of a large hash,
  set or sorted set, it only gets the elements that have changed. A replica serves
  **reads** to clients that have sent `READONLY`, as long as its copy is recent; otherwise
  it sends them to the primary (`-MOVED`).
- **Automatic failover**: when a primary says nothing any more, a replica with a complete
  copy takes its place through a committed `FailOver` entry. The committed apply is the
  fence, so there are never two owners of a slot.
- **Online slot migration**: the new node copies a slot while the old one goes on serving
  all its keys, so no client is sent back and forth (`-ASK`). When it has everything, the old
  node holds up its clients for some milliseconds, and a single committed entry gives the slot
  away: no confirmed write is lost, and there is exactly one owner at any time. One command
  (`CLUSTER REBALANCE APPLY`) divides all slots evenly after a new node has joined.
- **Turnkey formation**: in raft mode a fresh cluster auto-applies its static
  topology (node table + slot ownership) through the log and reaches
  `cluster_state:ok` with no operator `CLUSTER MEET` / `ADDSLOTS`; the auto-apply is
  fresh-only and idempotent, so a restart never re-bootstraps.
- **Robustness**: Pre-Vote and check-quorum, a chunked `InstallSnapshot` path to
  catch up a far-behind or newly added node, runtime voter-set reconfiguration with
  learners, and leader-hint forwarding (a follower forwards a cluster proposal to the
  leader and relays the commit).
- **Split-brain fence**: slot ownership moves only through the committed Raft log, and
  every change bumps a monotonic config epoch, so there is never a committed state
  with two owners of a slot. The paths that fail most easily are tested in a deterministic
  simulation over thousands of seeded partition/crash/heal timelines, and with clusters of
  real server processes that are killed, stopped and cut off.

Without `cluster_mode = "raft"` none of this runs. `DEPLOY.md` and the
[design records](docs/design/) have the details.

### Security

- **AUTH / requirepass**, stored as a SHA-256 digest **at rest** (never plaintext)
  and compared in constant time.
- **ACL**: per-user enable/disable, password rules, command and category rules
  (`+@read`, `-@dangerous`, `+config|get`, ...), key patterns, and channel patterns, via
  `ACL SETUSER/GETUSER/DELUSER/LIST/USERS/CAT/WHOAMI/GENPASS/LOAD/SAVE`, with an
  optional `aclfile`. Passwords are SHA-256 at rest. Selectors, and patterns for reading or
  writing only (`%R~`, `%W~`), are not there.
- **TLS** on three planes: the public client port (`tls`), the **cluster bus**, and
  the **replication** link (`cluster_tls`, with peer-cert verification against a CA).
  rustls + `ring` (pure Rust, compiled in by default, no OpenSSL). Cert generation,
  mTLS scope, and the rotation story are in [`docs/TLS.md`](docs/TLS.md).
- **Cluster peer auth**: nodes prove to each other that they know a shared
  `cluster_secret`, without sending it, on the bus and replication links.
- **Secret hygiene**: secret arguments are redacted from SLOWLOG, INFO, and
  logs; the long-lived `cluster_secret` and transient plaintext are held in
  `Zeroizing` and scrubbed from the heap. The scope (what is and is not protected, and
  why) is documented in `SECURITY.md` and `docs/THREAT_MODEL.md`.

### Operability

- **HTTP health and metrics** (on by default at `127.0.0.1:9091`; override with
  `--metrics-addr`, disable with `--metrics-addr off`): `/livez` (liveness),
  `/readyz` (ready only when every shard has loaded and, in raft mode, a leader is
  known and a replica has a complete copy of its primary), and `/metrics` (Prometheus
  exposition: per-shard counters plus process and raft gauges). Every series is
  cataloged in `docs/METRICS.md`.
- **Introspection**: INFO, CLIENT, COMMAND (a real command table for cluster-aware
  clients), CLUSTER, OBJECT, SLOWLOG, MEMORY, LATENCY.
- **DoS guards**: `maxmemory` with eviction, `maxclients`, an idle-connection
  timeout, and a per-connection output-buffer bound.
- **On-call runbook**: [`docs/RUNBOOK.md`](docs/RUNBOOK.md) indexes every
  operator-visible error string, log line, and probe state with a symptom-to-action
  diagnostic sequence.

### Seamless upgrades

- **`ironcache upgrade`**: a verified, data-safe, self-rolling-back binary self-update
  that swaps a running node to a new version. It verifies the new artifact (the signature
  of `SHA256SUMS`, and the checksum of the archive in there), takes
  an fsync'd snapshot first, swaps the binary atomically while keeping exactly one
  rollback slot (the live path is never absent, even if the process is killed
  mid-swap), restarts the node, and health-gates the result: `/readyz`, a real
  process-restart proof (another process id, so a no-op restart or a stale process
  cannot false-pass), the version that the running server reports, and a stabilization
  window. Any miss auto-rolls-back to the previous binary.
- **Lossless across the restart**: before the snapshot it issues a node-wide
  `CLIENT PAUSE WRITE` (writes hold; reads and admin like SAVE keep serving) so no
  acknowledged write is lost in the save-to-reload window; `--no-freeze` opts out. A
  failed upgrade unpauses and leaves the node untouched.
- **Three upgrade shapes**: the in-place single-node upgrade above (fed from a local
  release archive (`--binary`), a `--from-url` tarball, or `--to <TAG>|latest` fetched from GitHub
  Releases); a whole-cluster rolling upgrade (`ironcache upgrade --cluster
  --inventory <FILE> --to <TAG>`: before a primary is restarted, a replica takes its
  place, and no confirmed write is lost; `--dry-run` shows all steps); and a
  **live upgrade**: after a `SIGUSR1`, a server with a `handoff_socket` starts a new
  process and hands everything over to it while it goes on serving its clients. They have
  to connect again once, and writes are refused for some milliseconds. The operator runbook
  is [`docs/UPGRADE.md`](docs/UPGRADE.md).
- **How it is tested**: the command with a real server that has TLS and users of its own, also
  with signals in the middle of it; the live upgrade under a real systemd, with the unit that we
  ship. An earlier version of the command was also run on a live AWS node, under continuous
  writes.

### Deployment

- A multi-stage, non-root, distroless container image (`Dockerfile`) published to
  GHCR.
- A **Helm chart** (`deploy/helm/ironcache`) and equivalent raw **Kubernetes**
  manifests (`deploy/k8s/`), deploying a StatefulSet with headless + client Services,
  a PDB, a PVC for `data_dir`, and `/livez` + `/readyz` probes.
- **docker-compose** for a single node and a 3-node Raft cluster (`deploy/compose/`).
- A bundled **monitoring console** (`crates/ironcache-console`, published as
  `ghcr.io/elares/ironcache-console`, built from `Dockerfile.console`): a separate,
  stateless dashboard server that polls the nodes as a scoped ACL user and never
  sits on the data path. The HA deployment runbook is
  [`deploy/CONSOLE_DEPLOY.md`](deploy/CONSOLE_DEPLOY.md).
- A shipped **Grafana dashboard** (`deploy/helm/ironcache/dashboards/ironcache-dashboard.json`) and
  **Prometheus alert rules** (`deploy/helm/ironcache/alerts/ironcache-alerts.yml`) over the
  `/metrics` series cataloged in [`docs/METRICS.md`](docs/METRICS.md).
- **CalVer rolling releases** on every push to `main` plus formal `v*` releases:
  reproducible `musl` + `glibc` tarballs for **amd64 and arm64**, a consolidated
  `SHA256SUMS`, and a keyless Sigstore build-provenance attestation on both
  channels; a formal `v*` release additionally attaches a CycloneDX SBOM and a
  minisign signature over `SHA256SUMS` (see [`RELEASING.md`](RELEASING.md)).

See [`DEPLOY.md`](DEPLOY.md) for the full deployment guide, every config key, the
ports, and what was validated offline versus on a live cluster.

---

## Compatibility

IronCache speaks RESP2 and RESP3 and honors the observable Redis contract for the
commands it implements. Compatibility is tiered and explicit: a command is either
supported with Redis-identical semantics, or it is documented as unsupported. We do
not bend the wire protocol or a command's observable behavior to win a benchmark.

- **Differential-tested**: a harness sends the same commands to IronCache and to a real
  `redis-server` 7.4 and compares the replies byte for byte, except where Redis itself leaves
  something open, like the order of the members of a set (see
  [docs/design/DIFFERENTIAL_TESTING.md](docs/design/DIFFERENTIAL_TESTING.md)).
- **Real client drivers validated** in both single-node and cluster mode (54 checks,
  all passing): **redis-py 6.4.0**, **go-redis v9.7.0**, and **ioredis 5.11.1**. The
  cluster checks confirm topology discovery via `CLUSTER SLOTS` and `MOVED`-routing
  end to end. The one documented gap is a client limitation, not an IronCache defect:
  ioredis is RESP2-only and cannot decode the RESP3 map byte (redis-py and go-redis
  negotiate RESP3 against the same server cleanly). The full matrix is in
  [tests/drivers/DRIVER_MATRIX.md](tests/drivers/DRIVER_MATRIX.md).

A few deliberate model differences from single-node Redis are documented rather than
silently wrong. `MGET`, `MSET`, `DEL` and commands that only read, like `SINTER`, see or
change their keys at one moment per shard, not at the same moment on all shards. Where that
matters, send them in a `MULTI`.

- **Connecting a client**: copy-paste connect + SET/GET/PING snippets for redis-py, go-redis,
  and ioredis are in [docs/CLIENT_LIBRARIES.md](docs/CLIENT_LIBRARIES.md).
- **Command coverage**: the supported commands by category are in
  [docs/COMMAND_COVERAGE.md](docs/COMMAND_COVERAGE.md) (the command registry is the source of
  truth; a live server reports its set via `COMMAND LIST` / `COMMAND COUNT`), and so are those
  [that are missing](docs/COMMAND_COVERAGE.md#what-is-missing).

---

## Install

**Platforms.** Linux is the production target (the io_uring datapath, transparent
huge pages, and systemd socket activation are Linux-only). macOS is supported for
development builds. Windows is unsupported (no artifacts, untested).

### Prebuilt binaries (Linux)

Every push to `main` publishes a CalVer **rolling release** (a normal, non-prerelease
release, so `releases/latest` is always the newest build), and formal `v*` releases
are cut from the same pipeline. Each release carries static `musl` tarballs for
x86_64 and aarch64 Linux plus glibc-2.17-pinned `gnu` fallbacks (asset scheme
`ironcache-<version>-linux-<amd64|arm64>-<musl|glibc>.tar.gz`, the binary at the
tarball root), a consolidated `SHA256SUMS`, and a keyless Sigstore build-provenance
attestation. Formal `v*` releases additionally attach a CycloneDX SBOM and a
minisign signature over `SHA256SUMS`; the verification recipes live in
[`RELEASING.md`](RELEASING.md).

```sh
# Fetch the newest build for your platform (here arm64 musl; swap in amd64 and/or
# glibc) plus the checksum manifest. `gh release download` defaults to releases/latest.
gh release download --repo ELares/IronCache \
  --pattern 'ironcache-[0-9]*-linux-arm64-musl.tar.gz' --pattern SHA256SUMS

# Verify integrity + provenance, then install.
sha256sum -c SHA256SUMS --ignore-missing
gh attestation verify ironcache-[0-9]*-linux-arm64-musl.tar.gz --repo ELares/IronCache
tar -xzf ironcache-[0-9]*-linux-arm64-musl.tar.gz
sudo install -m 0755 ironcache /usr/local/bin/ironcache
ironcache --version
```

Without `gh`, download the same two assets from the GitHub releases page (the asset
name embeds the version) and run the same `sha256sum -c SHA256SUMS --ignore-missing`.

### Docker

```sh
docker pull ghcr.io/elares/ironcache:latest
```

Images build only on `v*` tags, so `:latest` tracks the last formal `v*` release and
can LAG the rolling binary channel above by days of merges. Immutable pins drop the
`v` prefix: tag `v0.1.0` publishes `ghcr.io/elares/ironcache:0.1.0`.

### From source

You need `rustup` (the repo's `rust-toolchain.toml` auto-pins the exact stable
toolchain on the first `cargo` invocation; the workspace MSRV is 1.85, edition 2024)
and a C compiler such as gcc or clang (the `ring` crypto dependency compiles C).

```sh
git clone https://github.com/ELares/IronCache
cd IronCache
cargo build --release -p ironcache
target/release/ironcache server
```

### Build features

A build from source has none of these unless you ask for them (`default = []` on the
`ironcache` crate). The published Linux binaries and images are built with
`io_uring_raw`:

- **`io_uring_raw`**: the Linux io_uring datapath. The server only uses it if you
  choose it at boot, with `--runtime io_uring_raw` (or
  `IRONCACHE_RUNTIME=io_uring_raw`, or TOML `runtime = "io_uring_raw"`). Where it
  cannot work (feature absent, an old kernel, io_uring forbidden in a container, TLS
  on) the server LOGS why and uses tokio instead. It is worth a try for very deep
  pipelines on a single endpoint: +34% at pipeline depth 32, but 8 to 12% less than
  tokio at depths of 1 to 16
  ([docs/bench/COALESCING_REBENCH.md](docs/bench/COALESCING_REBENCH.md)). More in
  [docs/design/IOURING_DATAPATH.md](docs/design/IOURING_DATAPATH.md).
- **`io_uring`**: the older one, on top of `tokio-uring` (`--runtime io_uring`). It
  does not build for musl, so it is in no published binary.
- **`hugepages`**: backs the store tables and value blobs with transparent huge
  pages by appending `thp:always,metadata_thp:auto` to the baked-in jemalloc
  `malloc_conf`. The same behavior is available at RUNTIME on any binary (including
  the shipped ones, no rebuild) via `_RJEM_MALLOC_CONF=thp:always`. Measured (A/B in
  [docs/bench/OPTIMIZATION_LOG.md](docs/bench/OPTIMIZATION_LOG.md)): ~45% fewer dTLB
  misses and ~5% fewer cycles on both index arms, qps-neutral. Default off because
  `thp:always` can raise RSS, which the `maxmemory` ceiling does not include.
- **`hashbrown-index`**: the SwissTable fallback arm for the store's per-slot index
  (the pre-#285 default), kept fully CI-gated so the Dash-index flip is reversible.

---

## Quick start

### Run it in one command (Docker)

The fastest way to a running, Redis-compatible server. This maps the client port and starts
the server in the foreground:

```sh
docker run --rm -p 6379:6379 ghcr.io/elares/ironcache:latest server --bind 0.0.0.0
```

In another terminal, point any Redis client at it (here `redis-cli`):

```sh
redis-cli -p 6379 PING             # -> PONG
redis-cli -p 6379 SET hello world  # -> OK
redis-cli -p 6379 GET hello        # -> "world"
```

That is a full Redis-compatible server: `redis-cli`, redis-py, go-redis, ioredis, and any
other RESP client work against it unchanged (see
[docs/CLIENT_LIBRARIES.md](docs/CLIENT_LIBRARIES.md)). For a persistent, metrics-exposed
container (a named data volume plus the `/metrics` + `/readyz` endpoints), see
[Run the container](#run-the-container) below.

### Build and run from source

You need `rustup` and a C compiler (see [Install: from source](#from-source); the
pinned toolchain installs itself, MSRV 1.85, edition 2024).

```sh
cargo build --workspace
cargo test --workspace          # 3,600+ tests

# boot the server on every core (sharded, thread-per-core) and talk to it with any
# Redis client
cargo run -p ironcache -- server
redis-cli -p 6379 SET hello world   # -> OK
redis-cli -p 6379 GET hello         # -> "world"

# one binary, six modes: server (default) | cli | check | config | upgrade | bench.
# `cli` sends one command, and prints the answer as redis-cli does (it has no prompt)
cargo run -p ironcache -- cli -p 6379 GET hello   # -> "world"
cargo run -p ironcache -- check         # preflight: validate config + self-check
cargo run -p ironcache -- config        # print the effective configuration
cargo run -p ironcache -- upgrade --to v1.2.3   # install a signed release from GitHub
# `bench` is not built yet and ends with an error (tracked by #8); `upgrade` is the
# verified data-safe self-update (see "Seamless upgrades" and docs/UPGRADE.md)
```

### Runnable examples

Small, self-contained programs that connect to a running IronCache over RESP and demonstrate
common use. Start a server first (`cargo run -p ironcache -- server`, listening on
`127.0.0.1:6379`), then in another terminal run any of:

```sh
cargo run -p ironcache --example hello_world   # PING + SET / GET / DEL
cargo run -p ironcache --example expiry        # SET with EX, TTL, wait, then GONE
cargo run -p ironcache --example pipeline      # a pipelined batch of commands
cargo run -p ironcache --example pubsub        # SUBSCRIBE + PUBLISH across two connections
cargo run -p ironcache --example transactions  # MULTI / EXEC atomic block
```

Each prints what it does and asserts the result. They share a tiny standard-library-only RESP
helper (`crates/ironcache/examples/common/resp.rs`) so they add no dependencies; for real
applications use a real client library (see [docs/CLIENT_LIBRARIES.md](docs/CLIENT_LIBRARIES.md)).
Point `IRONCACHE_ADDR` at a different `host:port` to run them against another server.

### Run the container

```sh
# Image 0.1.0 needs this once, or it can't save. Docker gives a new volume to root, not to the server's user.
docker run --rm -v ironcache-data:/data alpine:3 chown 65532:65532 /data

docker run -d --name ironcache --restart unless-stopped --stop-timeout 60 \
  -p 6379:6379 -p 9121:9121 \
  -v ironcache-data:/var/lib/ironcache \
  -e IRONCACHE_DATA_DIR=/var/lib/ironcache \
  ghcr.io/elares/ironcache:latest \
  server --bind 0.0.0.0 --metrics-addr 0.0.0.0:9121

redis-cli -p 6379 ping
curl localhost:9121/readyz
```

A turnkey 3-node Raft cluster is one command away:
`docker compose -f deploy/compose/docker-compose.cluster.yml up -d` (the formation,
ports, and teardown are in [`DEPLOY.md`](DEPLOY.md)).

### Configuration

Configuration is layered, highest precedence first:

```
runtime CONFIG SET  >  CLI flags  >  IRONCACHE_* env vars  >  TOML file  >  built-in defaults
```

The most common knobs (every key, with its env var, is in
[`DEPLOY.md`](DEPLOY.md)):

| Key (TOML) | Env var | Meaning |
| --- | --- | --- |
| `bind` / `port` | `IRONCACHE_BIND` / `IRONCACHE_PORT` | listen address and client port (default 6379) |
| `shards` | `IRONCACHE_SHARDS` | per-core runtimes (default = available parallelism) |
| `maxmemory` / `maxmemory_policy` | `IRONCACHE_MAXMEMORY` / `..._POLICY` | memory ceiling + eviction policy |
| `maxclients` | `IRONCACHE_MAXCLIENTS` | max connections (default 10000) |
| `requirepass` | `IRONCACHE_REQUIREPASS` | client AUTH password (hashed at rest) |
| `aclfile` | `IRONCACHE_ACLFILE` | ACL users loaded at boot |
| `data_dir` | `IRONCACHE_DATA_DIR` | durable snapshot + Raft-log dir (enables persistence) |
| `save_interval_secs` / `save_min_changes` | `IRONCACHE_SAVE_*` | periodic save cadence |
| `tls` + `tls_cert_path` + `tls_key_path` | `IRONCACHE_TLS*` | TLS on the client port |
| `cluster_enabled` / `cluster_mode` | `IRONCACHE_CLUSTER_*` | turn on clustering; `static` or `raft` |
| `cluster_secret` / `cluster_tls` | `IRONCACHE_CLUSTER_SECRET` / `_TLS` | peer auth + bus/repl encryption |
| `min_replicas_to_write` | `IRONCACHE_MIN_REPLICAS_TO_WRITE` | write-side durability guardrail |

TOML keys use underscores and the file parse is STRICT: `maxmemory-policy` (the
hyphen spelling) is the runtime `CONFIG GET` / `CONFIG SET` name, and a config file
that uses it fails boot with an unknown-key error (the accepted keys are
`KNOWN_TOML_KEYS` in `crates/ironcache-config/src/lib.rs`; the
`--ignore-unknown-config-keys` downgrade hatch relaxes unknown keys only, loudly).

A documented single-node config template you can copy and edit is at
[`deploy/ironcache.example.toml`](deploy/ironcache.example.toml) (run it with
`ironcache server --config <file>`; validate it with `ironcache check --config <file>`).

In raft mode the cluster-bus port is `port + 10000` and the replication port is
`port + 20000`, both derived automatically.

---

## Benchmarks

IronCache is built to be measured, not asserted. The headline is a **fair, pinned
head-to-head against Dragonfly v1.39.0** (the other thread-per-core engine), with a
reproducible artifact behind every number
([docs/bench/DRAGONFLY_REBENCH.md](docs/bench/DRAGONFLY_REBENCH.md)). Supporting results
follow: a **pipelined pinned-core depth sweep**, the **memory of collections next to
Redis**, the **index-memory measurement** behind the Dash default, and an earlier
**small-node (2-vCPU) worst-case** run. Baselines track the LATEST release of each engine,
never a distro-packaged older one (the version-pinned matrix is
[docs/bench/COMPETITORS.md](docs/bench/COMPETITORS.md)). Where a competitor wins a row, this
section says so.

**All of the throughput figures are from July 2026, with the versions of that time.** Much
of the server has changed since, and nobody has repeated them on the same machines yet.

### Versus Dragonfly, fair and pinned (dated 2026-07-15)

The head-to-head against the other thread-per-core engine, run so the comparison
is airtight: **Dragonfly PINNED to v1.39.0** (image digest recorded), both
engines on the **same 8 pinned server cores** with a disjoint 8-core
`memtier_benchmark` generator, value sizes **128B and 256B**, pipeline depth
**swept 1 / 16 / 32 / 64**, persistence off, reproduced twice. Full method + raw
logs: [docs/bench/DRAGONFLY_REBENCH.md](docs/bench/DRAGONFLY_REBENCH.md). Every
number below has a reproducible artifact; IronCache figures are the **shipped
tokio binary** unless a row says io_uring. GET / SET in millions of ops/sec, mean
of two runs, 128B values.

**Cluster-aware (both engines owner-routed).** This is how a real cluster client
routes (go-redis, lettuce, `redis-cli -c`): each key goes straight to its owning
endpoint. IronCache runs `cluster_mode = "shard-owners"` (#517, one listener per
shard); Dragonfly runs `--cluster_mode=emulated`. Both driven by
`memtier --cluster-mode`.

| pipeline | IronCache (shard-owners) | Dragonfly v1.39.0 | IronCache GET |
| ---: | ---: | ---: | :--- |
| 1  | 0.70 / 0.69 | **1.02 / 0.98** | -31% |
| 16 | **3.35 / 2.91** | 2.82 / 2.61 | **+19%** |
| 32 | **4.08 / 3.46** | 2.83 / 3.34 | **+44%** |
| 64 | **4.31** / 3.95 | 3.45 / **3.98** | **+25%** |

At every pipeline depth of 16 or more, IronCache **leads GET by +19 to +60%**
(the +60% is the 256B leg), on the SHIPPED binary. At 256B IronCache leads GET at
every depth. SET also leads at 128B pipeline 16 to 32 (+4 to +12%) and across the
256B legs, with one honest exception: **128B pipeline 64, where SET is a
within-noise tie** (IronCache 3.95 vs Dragonfly 3.98). The single row Dragonfly
wins outright is **pipeline 1** (no pipelining), by about 30%: with no batch to amortize, its
leaner per-command path shows, and IronCache's own per-key cluster routing cost
is not yet paid back at depth 1 (single-endpoint IronCache is actually faster
than cluster-routed at depth 1). Real high-throughput deployments pipeline,
which is where the lead lives.

**Single-endpoint (both engines native, one port).** The client sends random
keys to one port; IronCache then pays a cross-shard hop that a cluster-aware
client avoids. This is IronCache's WORST routing, shown for honesty. In this run the
tokio binary falls off at deep pipelines, because every hop was a message of its own; the
io_uring build stays competitive and wins 256B GET outright. Two days later the hops of a
pipeline were put together (#674), which doubled the throughput of the tokio binary there
([below](#pipeline-depth-on-8-pinned-cores-dated-2026-07-13-and-2026-07-17)). The comparison
with Dragonfly was not repeated after that.

| pipeline | IC-tokio (shipped) | IC-io_uring | Dragonfly v1.39.0 |
| ---: | ---: | ---: | ---: |
| 16 | 2.23 / 2.16 | **2.81** / 2.60 | 2.50 / 2.54 |
| 32 | 1.85 / 1.32 | **2.65** / 2.83 | 2.62 / **3.23** |
| 64 | 1.26 / 1.01 | 2.98 / 2.95 | **3.34 / 3.83** |

**Memory** (`used_memory` delta over exactly-N distinct 128B keys, fine keycount
sweep in ONE environment: colima aarch64 Linux, IronCache on jemalloc vs Dragonfly
on mimalloc, populated via `redis-cli --pipe` / `DEBUG POPULATE`. Each engine's
allocator is inherent to it and materially shapes bytes/key):

| keys | IronCache (Dash index) | Dragonfly v1.39.0 |
| ---: | ---: | ---: |
| 550k | 175.4 | **169.2** |
| 700k | 160.6 | **157.0** |
| 800k | 161.3 | **154.6** |
| 900k | **162.1** | 182.8 |
| 1M   | **163.8** | 177.0 |

IronCache's Dash index holds a **FLAT 160 to 164 B/key** across the range;
Dragonfly's dashtable OSCILLATES hard (154 to 183). So IronCache wins the whole
850k to 1M range (by 13 to 21 B/key), and IronCache's WORST case (164) beats
Dragonfly's WORST case (183). Dragonfly wins a **narrow 550k to 800k window** by
about 4%, where its CompactObj inlines these short keys and lands the value in an
exact allocator bin. That window is an object-encoding difference, not a table
one (the index slot cost is about 12 to 14 B/key either way, measured
resize-free), so it is bounded and honest: predictable-flat versus lower-but-swingy.
(Measured again in December 2026 on an Apple M-series Mac, `used_memory` grows by 174 to
177 bytes for each of these keys, from 550k to 2M of them, and by 232 to 236 in Redis 7.4.9.)

**How to read this (honestly).** On the realistic pipelined, cluster-aware
config IronCache leads Dragonfly on GET at every pipelined depth and on SET at all
but one cell (the 128B pipeline-64 SET is a within-noise tie), on the shipped
binary, with a reproducible artifact behind every number. Baseline p99.9 latency
**ties** Dragonfly (measured identical at a matched load). At **pipeline 1** (no pipelining)
Dragonfly's leaner per-command path wins about 30%. During a snapshot, the p99.9 on c7g is
**30ms** since PR #742 (794ms before; Dragonfly 19ms, Valkey 510ms, Redis 719ms at the same
config), see `docs/bench/TAIL_LATENCY.md`. Memory is a wash decided by keycount: IronCache
flat-and-predictable, Dragonfly lower in a narrow short-key window and much higher in others.
There is no fair comparison of the throughput with Redis 8 yet, so no multiple is claimed here.

### Pipeline depth on 8 pinned cores (dated 2026-07-13 and 2026-07-17)

**Setup.** A 16-core Graviton3 (c7g.4xlarge), the server pinned to 8 cores (8 shards) and the
load generator to the other 8 over loopback, 128 connections, 90% GET, 128-byte values, 1M
keys (zipf 0.99). "One endpoint" is one process with 8 shards behind one port, "cluster-aware"
a load generator that sends each key to the port of its shard, as the client libraries for
Redis Cluster do. Requests per second:

| Pipeline depth | One endpoint, before #674 | One endpoint, since #674 | Cluster-aware |
| ---: | ---: | ---: | ---: |
| 1 | 256k | 260k | 291k |
| 8 | 1.84M | 1.90M | 1.61M |
| 16 | 1.44M | 2.81M | 2.98M |
| 32 | 1.07M | 2.47M | **5.59M** |

With one endpoint, seven of eight keys belong to another shard than the one that has the
connection, and the command has to go there and the reply back. Before #674 each command was
a message of its own, and more than eight at a time made it slower. Now those of a pipeline
that go to the same shard travel together. A cluster-aware client needs no such messages,
and at depth 32 that is still worth more than a factor of two. `--runtime io_uring_raw` is
faster than tokio at depth 32 (+34%) and slower at depths of 1 to 16 (-8 to -12%). The
records are in [docs/bench/COALESCING_REBENCH.md](docs/bench/COALESCING_REBENCH.md) and
[docs/bench/OPTIMIZATION_LOG.md](docs/bench/OPTIMIZATION_LOG.md).

### Collections, next to Redis 7.4.9 (dated 2026-12-27)

Bytes for each member of one large collection, with names of 10 bytes, by how much
`used_memory` grows (100,000 to 2 million members; it depends on how full the tables are):

| | IronCache | Redis 7.4.9 |
| --- | ---: | ---: |
| set | 34 to 36 | 30 to 45 |
| hash, values of 10 bytes | **58 to 60** | 72 to 87 |
| sorted set | **60 to 62** | 110 to 124 |

And for each key with a small collection, where Redis packs everything into one string of
bytes and IronCache does not yet:

| Members | 1 | 5 | 20 | 100 |
| --- | ---: | ---: | ---: | ---: |
| hash: IronCache | 174 | 403 | 1,277 | 5,585 |
| hash: Redis | **107** | **207** | **596** | **2,649** |
| sorted set: IronCache | 158 | 403 | 1,277 | 4,561 |
| sorted set: Redis | **107** | **159** | **404** | **1,625** |

So a cache of many small hashes needs about twice the memory that it needs in Redis. As for
time: with a million members, `ZRANK`, `SINTER` with a small set, a step of `HSCAN`, and
`RENAME` take 0.1 to 0.2 ms, about as long as in Redis.

### Index memory: flat bytes/key (dated 2026-07-15)

The measurement behind the Dash-index default (see Architecture): an organic
live-server sweep of `used_memory` per key across keycounts, both index arms.
hashbrown (SwissTable) OSCILLATES over a ~7.7 B/key band, peaking right after its
power-of-two doubling boundaries (112.5 to 115.8 B/key at the trough keycounts);
the Dash index stays FLAT (108.3 to 110.2 B/key): parity at hashbrown's best
points, **3.5 to 4.8% of TOTAL bytes better at the trough keycounts, never worse**.
Throughput is PARITY across five independent paired rounds (-2.2 / +0.6 / -3.0 /
+0.2 / -0.2%), and full-table iteration (the eviction/snapshot/flush walks) is 2.2x
faster. The comparison of the fingerprints, which cost about 5% more cycles then, takes a
tenth of the instructions since December 2026 (#860). The hashbrown arm stays CI-gated behind
`hashbrown-index`, so the arms remain comparable and the flip reversible.

### Small-node (2-vCPU) worst case

An earlier run (2026-06-21) benchmarked all four engines on 2-vCPU `t4g.medium`
nodes -- the worst case for a thread-per-core design (no core headroom), where
single-threaded Redis stays most competitive. It predated the Redis 8 baseline (it
used Redis 7.4.1) and, unlike every number above, its raw `memtier` logs were never
committed to `docs/bench/`, so those standings are NOT reproducible and are not
published here. The pinned, artifact-backed head-to-head above (real core count,
both engines owner-routed) is the authoritative comparison; on only two
cores the multi-threaded engines have no headroom to stretch, which is exactly why
that worst case is not the standing IronCache should be measured on.

---

## Repository layout

- [README.md](README.md): this overview.
- [DEPLOY.md](DEPLOY.md): the production deployment guide (container, Helm, k8s,
  compose) and every config key.
- [docs/RUNBOOK.md](docs/RUNBOOK.md): the on-call operator runbook (symptom to action
  for every operator-visible error string, log line, and probe state).
- [SECURITY.md](SECURITY.md) and [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md): the
  security policy and threat model.
- [CHANGELOG.md](CHANGELOG.md): notable changes.
- [docs/design/](docs/design/): the per-subsystem design records (protocol, runtime,
  persistence, ACL, TLS, clustering, observability, ...).
- [docs/adr/](docs/adr/): the architecture decision records.
- [docs/PRIOR_ART.md](docs/PRIOR_ART.md) and
  [docs/prior-art/claims.yaml](docs/prior-art/claims.yaml): the version-pinned
  comparative survey and the single source of truth for every numeric prior-art claim.
- [docs/bench/](docs/bench/): the competitor matrix and the optimization log.
- The [GitHub issues](https://github.com/ELares/IronCache/issues): the design record,
  indexed from the [vision EPIC (#1)](https://github.com/ELares/IronCache/issues/1).

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [GOVERNANCE.md](GOVERNANCE.md). Prose in
this project uses no em dashes or en dashes.

## License

Dual-licensed under your choice of [MIT](LICENSE-MIT) or
[Apache-2.0](LICENSE-APACHE). Copyright is held collectively by
"The IronCache Authors".

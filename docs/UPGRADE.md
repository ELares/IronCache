# IronCache rolling-upgrade runbook (zero-downtime + rollback)

This is the operator procedure for replacing a running IronCache binary with a new
version WITHOUT dropping the working set or refusing client connections, and for
rolling back a bad one. It covers the supported upgrade shapes:

- **Single node** via the systemd socket-activation handoff (#389 `LISTEN_FDS`, #390
  SAVE-to-durable-dir, #388 lossless write-freeze). systemd holds
  the listening socket open across the restart, so clients queue in the kernel backlog
  instead of getting `ECONNREFUSED`.
- **Single node, live**: a new process takes over from the running one, which serves until the
  new one has all the data.
- **HA cluster** (raft-governance mode) via a controlled replica failover (#392 / HA-8):
  promote an in-sync replica, upgrade the demoted node, repeat.

Every command, metric, `INFO` field, CLI flag, config key, and unit-file directive named
below was verified against the code; the source is cited inline and collected in
[Reference: verified against](#reference-verified-against) at the end. This document is a
peer of `docs/RUNBOOK.md` (symptom-to-action) and `DEPLOY.md` (install / config);
`docs/design/UPGRADE.md` is the mechanism DESIGN (verified-rollback swap, #83 / ADR-0020).

---

## Which procedure applies

| You run | Downtime lever | Procedure |
|---------|----------------|-----------|
| One node, no persistence | none available (data is in-memory) | [Single node](#single-node-rolling-upgrade); accept the cold working set, or add persistence first |
| One node + `data_dir` + `ironcache.socket` | socket-activation handoff | [Single node](#single-node-rolling-upgrade) -- zero refused connections, warm restart |
| One node that cannot wait until its data is loaded again, and has memory for it twice | a second process | [Live upgrade](#live-upgrade-sigusr1), with or without a `data_dir` |
| A raft cluster (`cluster_mode = raft`) with replicas | replica failover | [HA cluster](#ha-cluster-rolling-upgrade) -- ownership moves off the node before you touch it |
| A raft cluster with replicas or a `cluster_secret`, of a release before 2026.1224 | none: all nodes stop | [All nodes at once](#from-an-older-release-all-nodes-at-once) |
| A Kubernetes StatefulSet (the Helm chart) | per-node availability gap (no-replica default), or out-of-band failover-freeze | [Kubernetes](#kubernetes-helm-rolling-upgrades) -- the native rollout has no failover-before-drain hook |

`cluster_mode` and `data_dir` are config keys (`Config::cluster_mode` / `Config::data_dir`
in `crates/ironcache-config/src/lib.rs`; TOML `cluster_mode = "raft"` / `data_dir = "..."`,
or `IRONCACHE_CLUSTER_MODE` / `IRONCACHE_DATA_DIR`). Confirm your posture with
`ironcache check` (below) and `CLUSTER INFO`.

---

## Pre-flight checks (run before every upgrade)

1. **Config is valid on the new binary.** Run the new binary's config self-check (the
   nginx `-t` analogue). It resolves + validates the effective config and prints it
   WITHOUT binding a port; a malformed `maxmemory`, a bad policy, or an unresolvable
   overlay fails HERE instead of at boot
   (`cmd_check` in `crates/ironcache/src/main.rs`):

   ```sh
   ironcache check
   # ironcache check: configuration OK
   #   bind        = 127.0.0.1:6379
   #   shards      = 8
   #   runtime     = tokio
   #   databases   = 16
   #   persist-cpu = off (no pin)
   #   maxmemory   = 0 bytes (unlimited)
   #   policy      = allkeys-lru
   #   requirepass = set
   #   tls         = off (plaintext)
   #   allocator   = jemalloc (background_thread=true, dirty_decay_ms=5000)
   ```

   Give it the options and the environment of the server. It is stricter than 0.1.0 and the
   rolling builds before 2026.1224, which ignored these things:

   - A file named with `--config` has to exist. They ran with the defaults if it did not.
   - `proto_max_bulk_len` can be 1 GiB at most.
   - `databases` times `slots_per_db` can be 16,777,216 at most.
   - The limit on open files has to cover what the server needs for itself: 64, and 8 for
     each shard. The check does not look at this one, because the limit is that of the
     service (`LimitNOFILE=`, `ulimit -n`).
   - Nobody else may listen on the port. Two servers of theirs could have the same one, and each got
     a part of the clients. The check does not look at this one either.
   - With `cluster_mode = "raft"`, too, the `slots` in `cluster_topology` have to exist, and no two
     nodes may have the same one. They did not look at that. A new cluster with a slot that does not
     exist crashed at every start (it works again with this version, once the configuration is right),
     and a slot that two nodes had went to the second of them.

2. **The last snapshot committed cleanly.** In a persisted deployment, confirm the most
   recent background save succeeded before you swap, so a warm restart reloads a good
   dump. `INFO persistence` reports `rdb_last_bgsave_status:ok` (`err` after a failed
   save, e.g. a full disk), plus `rdb_last_save_time` and `rdb_changes_since_last_save`
   (`push_persistence_section` in `crates/ironcache-observe/src/lib.rs`; #549). Force a
   fresh, known-good snapshot immediately before the swap:

   ```sh
   redis-cli SAVE        # has to say OK; repeat it if another save is in progress
   redis-cli LASTSAVE    # watch this unix time advance
   redis-cli INFO persistence | grep -E 'rdb_last_bgsave_status|rdb_last_save_time'
   ```

   (`SAVE` / `BGSAVE` / `LASTSAVE` are verified in the dispatch table, `docs/RUNBOOK.md`
   "Persistence + lifecycle".) `ironcache upgrade` also does a SAVE-first itself, but a
   green pre-flight status means the swap does not depend on that final save being the
   first successful one.

3. **Replication is healthy (HA only).** Every replica you are relying on for failover
   must have its link up and its lag inside the promotion bound, or a `CLUSTER FAILOVER`
   will refuse (see [HA cluster](#ha-cluster-rolling-upgrade)). Check per node:

   ```sh
   redis-cli INFO replication      # master_link_status:up ; slave_repl_offset near master_repl_offset
   ```

   or scrape `/metrics`: `ironcache_replication_link_up` must be `1` and
   `ironcache_replication_lag_offset` small (`render_prometheus` in
   `crates/ironcache-observe/src/lib.rs`; #549). The promotion lag bound is
   `replica_max_lag` (`Config::replica_max_lag`, default `DEFAULT_REPLICA_MAX_LAG` = 256,
   `crates/ironcache-config/src/lib.rs`).

4. **The ops endpoint is reachable.** `ironcache upgrade`'s health gate probes `/readyz`
   and the RESP `PING`; the packaged unit exposes the endpoint on `127.0.0.1:9121`
   (`packaging/ironcache.service` `ExecStart ... --metrics-addr 127.0.0.1:9121`). Confirm
   it answers now:

   ```sh
   curl -fsS http://127.0.0.1:9121/readyz && echo   # expect: ready
   ```

   > PORT MISMATCH TRAP: `ironcache upgrade`'s `--readyz-addr` DEFAULTS to
   > `127.0.0.1:9121` -- the PACKAGED unit's `--metrics-addr` -- but a server booted
   > WITHOUT an explicit `--metrics-addr` serves the ops endpoint on `127.0.0.1:9091`
   > (`DEFAULT_METRICS_ADDR` in `crates/ironcache/src/cli.rs`). On such a node the health
   > gate can never turn green and a HEALTHY upgrade would be auto-rolled-back at the
   > `--health-timeout`; pass `--readyz-addr 127.0.0.1:9091` (or whatever your unit binds).

5. **The users have the rights you expect.** Every command and subcommand is in the ACL
   categories that it has in Redis 7.4. 0.1.0 and the rolling builds before 2026.1224 have some
   of them in others, so a user whose rules name a category (`ACL LIST` shows them) can have
   other rights on the new version:

   | Rules | Allowed as well from now on | Not allowed any more |
   |-------|-----------------------------|----------------------|
   | `+@all -@dangerous` | `MOVE`, `CLIENT TRACKING`, `ACL WHOAMI` | `LATENCY` |
   | `+@all -@admin` | `INFO`, `SWAPDB`, `MEMORY`, `COMMAND`, `CLIENT TRACKING`, `ACL WHOAMI` | |
   | `+@all -@write` | `PFCOUNT`, `PUBLISH`, `SPUBLISH` | |
   | `+@all -@list -@sortedset` | | the blocking pops (`BLPOP`, `BZPOPMIN`, ...), `SORT` |
   | `+@read` | `PFCOUNT`, `MEMORY USAGE` | |
   | `+@write` | | `PFCOUNT`, `PUBLISH`, `SPUBLISH` |
   | `+@admin` | | `INFO`, `SWAPDB`, `MEMORY`, `COMMAND`, `CLIENT TRACKING` |
   | `+@connection` | `WAIT` and `CLIENT`. That includes `CLIENT KILL`, `LIST` and `PAUSE`, unless there is a `-@dangerous` after it | |

   Some 20 commands have moved between `@fast` and `@slow`: `SET` is slow now, and `MGET` fast.

   There are rules for more subcommands as well, like `+acl|list` and `+latency|latest`. Write
   none of them into the `aclfile` before you are sure that you will not go back, because an
   older version does not start with a rule that it does not know.

   And two mistakes in an `aclfile` now stop the start, as they do in Redis. A `~pattern` after
   `~*` (or a `&pattern` after `&*`) does not narrow anything: put `resetkeys` (`resetchannels`)
   in between, or leave out what you did not mean. And a `<password` or `!hash` has to be one that
   the user has. `ACL SETUSER` said `OK` to both before, and does not any more.

---

## Single node rolling upgrade

### How the handoff works

With socket activation enabled, **systemd** owns the RESP listening socket, not the
server. `packaging/ironcache.socket` opens `ListenStream=127.0.0.1:6379` with
`Backlog=1024` and `ReusePort=false` and hands the fd to `ironcache.service` via the
`sd_listen_fds` protocol (`LISTEN_FDS` / `LISTEN_PID`). The server ADOPTS that fd instead
of self-binding (`listener_for` -> `adopt_listener_fd` in
`crates/ironcache-runtime/src/tokio_rt.rs`). Because the single listen queue is never closed across the restart,
in-flight and new connections QUEUE in the kernel backlog during the brief swap window
rather than being refused (`packaging/ironcache.socket` header). This beats
`SO_REUSEPORT` for upgrades: a closed reuseport socket loses its queued connections; this
one does not.

The boot LOUDLY states which listener path it took, so you can confirm the handoff from
the logs (#562):

```
INFO socket-activation: ADOPTED 1 systemd socket-activation listening fd(s) [resp=fd3]; systemd owns the listen queue, so it survives an upgrade restart with no connection-refused window
```

If activation was not in effect you instead see `FELL BACK to self-binding its own
listener: not socket-activated (no LISTEN_FDS in the environment)`, and a rejected
activation environment (a foreign `LISTEN_PID`, a malformed count) logs at WARN naming the
reason (`crates/ironcache/src/sockact_log.rs`; the classification is
`classify` in `crates/ironcache-runtime/src/listen_fds.rs`). The packaged
`ironcache.socket` sets `FileDescriptorName=resp`, and adoption selects the fd NAMED
`resp` when `LISTEN_FDNAMES` disambiguates a multi-socket activation (falling back to the
first passed fd on an unnamed single-socket unit -- `resp_listener_fd` in
`crates/ironcache-runtime/src/listen_fds.rs`); that name is what the `[resp=fd3]` above
shows. Naming the fd future-proofs a second `[Socket]` (e.g. a replication listener as
`FileDescriptorName=repl`) without positional ambiguity.

### One-time setup (persisted, socket-activated)

```sh
# Enable durable snapshots so the restart reloads the working set (edit the config):
#   data_dir = "/var/lib/ironcache"          # (or IRONCACHE_DATA_DIR)
#   save_interval_secs = 900                  # also save regularly, in case of a crash
#   save_min_changes   = 1
# then install both units and enable the socket FIRST:
install -m0644 packaging/ironcache.socket  /etc/systemd/system/ironcache.socket
install -m0644 packaging/ironcache.service /etc/systemd/system/ironcache.service
systemctl daemon-reload
systemctl enable --now ironcache.socket
systemctl enable --now ironcache.service
```

`save_interval_secs` / `save_min_changes` are config keys
(`crates/ironcache-config/src/lib.rs`; TOML or `IRONCACHE_SAVE_INTERVAL_SECS` /
`IRONCACHE_SAVE_MIN_CHANGES`). With a `data_dir`, `SHUTDOWN` and the upgrade restart save in
any case; that may take up to `shutdown_save_timeout_secs` (default 45). Without a `data_dir`
the restart comes back cold.

### The upgrade

`ironcache upgrade` is the single operator command (verified: `UpgradeArgs` in
`crates/ironcache/src/cli.rs`, `cmd_upgrade` in `crates/ironcache/src/main.rs`). It performs the whole
swap safely: sha256 INTEGRITY of the new artifact and the minisign signature of its
`SHA256SUMS` (AUTHENTICITY, #386), a lossless write-freeze (node-wide `CLIENT PAUSE WRITE`, #388) then a
final SAVE into the `data_dir`, an atomic never-absent binary swap keeping one `.old` slot, a
systemd restart that adopts the socket-activation fd, a health gate, and AUTO-ROLLBACK on any
miss. If the server cannot save, the upgrade stops there, also with `--yes`.

```sh
# From a release on GitHub:
ironcache upgrade --to v1.2.3
# From the files of a release that are already on this machine: the archive for its platform,
# SHA256SUMS, and SHA256SUMS.minisig next to it. The archive keeps the name it was published with:
ironcache upgrade \
  --binary  /tmp/ironcache-1.2.3-linux-amd64-musl.tar.gz \
  --sha256sums /tmp/SHA256SUMS \
  --target  /usr/local/bin/ironcache \
  --unit    ironcache \
  --readyz-addr 127.0.0.1:9121 \
  --resp-addr   127.0.0.1:6379 \
  --health-timeout 30
```

Verified flags and defaults (`UpgradeArgs` in `crates/ironcache/src/cli.rs`):

| Flag | Default | Purpose |
|------|---------|---------|
| `--binary` + `--sha256sums` | -- | LOCAL release archive + its signed checksum manifest |
| `--from-url` + `--sums-url` | -- | REMOTE tarball + its `SHA256SUMS` URL (#394) |
| `--to <TAG\|latest>` `--repo <owner/repo>` | repo `ELares/IronCache` | fetch a GitHub release tag |
| `--target` | `/usr/local/bin/ironcache` | live binary path to swap onto (`.new`/`.old` live beside it) |
| `--unit` | `ironcache` | systemd unit to restart |
| `--readyz-addr` | `127.0.0.1:9121` | ops endpoint the health gate probes `/readyz` on |
| `--resp-addr` | `127.0.0.1:6379` | RESP addr for the SAVE-first + `PING` probe |
| `--auth-file` | -- | file holding the password of the `default` user (kept out of argv/logs) |
| `--health-timeout` | `30` (s) | how long to wait for the restarted server before failing/rolling back |
| `--save-timeout` | `60` (s) | how long the SAVE may take before the upgrade is called off; writes wait meanwhile, and a large data set on a slow disk needs more |
| `--no-rollback` | off | leave the new binary in place on a failed gate (debug in situ) |
| `--yes` | off | skip the confirm prompt; also allow persistence-off + same-version |
| `--allow-same` | off | permit re-installing the SAME version without `--yes` |
| `--no-freeze` | off | skip the `CLIENT PAUSE WRITE` freeze (SAVE-first only); an [older server](#from-an-older-release-or-by-hand) then loses what it still acknowledges after the SAVE, for up to 5 s |

Exactly one source (`--binary`, `--from-url`, or `--to`) must be given. If persistence is
NOT configured, `ironcache upgrade` refuses unless `--yes` (you are accepting a cold
restart).

> LOGIN: the command logs in as the `default` user, to the old server and to the new one.
> `requirepass` is that user's password unless the `aclfile` says otherwise, because the file
> wins:
>
> - The file gives `default` a password of its own: use that one in `--auth-file`. 0.1.0 and the
>   rolling builds before 2026.1224 ignore it, so when you upgrade from one of them, first run
>   `CONFIG SET requirepass <the password from the file>` on the running server. Otherwise one of
>   the two servers refuses the login, and the old binary is put back.
> - The file switches `default` off: the command cannot log in. Switch the user on for the time of
>   the upgrade, or replace the binary by hand.

> SIGNED RELEASES ONLY: nothing is installed without a valid signature. The formal releases
> have one, the rolling builds do not have one yet. Install those
> [by hand](#from-an-older-release-or-by-hand).

> TAG SHAPE: `--to` takes the git TAG, and a FORMAL release tag includes the leading `v`
> (`--to v1.2.3`, NOT `--to 1.2.3`) even though `ironcache --version` prints the bare
> `1.2.3`; a rolling build is tagged by its calendar version (e.g. `--to 2026.0701.1`),
> and `--to latest` follows the `releases/latest` redirect to the newest rolling build
> (the `--to` doc on `UpgradeArgs` in `crates/ironcache/src/cli.rs`).

### From an older release, or by hand

A server also saves when it is stopped. In releases that do not have the setting
`shutdown_save_timeout_secs` (up to 2026.0921.1, and a few after it), that save can be cut
off half way, after it has already written over the good snapshot. With 200 MB in 4 shards,
7 of 12 upgrades from such a release came up without some or all of the keys. So once the
snapshot is confirmed, the old server must not save again.

**With the tool**, run the `upgrade` command of the NEW binary, because the installed one does
not know about this. It is in the release archive:

```sh
cd /tmp && tar -xzf ironcache-1.2.3-linux-amd64-musl.tar.gz
./ironcache upgrade --to v1.2.3
# or without a network:
./ironcache upgrade --binary ironcache-1.2.3-linux-amd64-musl.tar.gz --sha256sums SHA256SUMS
```

After its SAVE it switches off the old server's save policy (`CONFIG SET save ""`), and puts it
back if the upgrade is called off. If the server refuses that, the upgrade stops before the
swap. Such an old server takes up to 5 seconds longer to stop while clients are connected.

`--cluster` cannot upgrade a cluster of such a release. Its nodes are upgraded
[all at once](#from-an-older-release-all-nodes-at-once).

**By hand**, also for packages and images:

```sh
redis-cli CONFIG GET save             # note it, in case the old server has to go on
redis-cli CLIENT PAUSE 60000 WRITE    # writes wait for up to 60 s; the SAVE and the stop have to fit in
redis-cli SAVE                        # has to say OK (repeat it if another save is in progress), and
                                      # LASTSAVE has to advance
redis-cli CONFIG SET save ""          # the old server must not save again
systemctl stop ironcache              # then replace the binary and start it
```

The `SAVE` of 0.1.0 is slow with many keys, and writes wait meanwhile. On a laptop it took
5 seconds for 250,000 keys in 4 shards, 20 for 500,000 and 82 for a million. Time one on your
server beforehand. If it takes more than about 30 seconds, give the tool a longer
`--save-timeout`, and the `CLIENT PAUSE` above more than 60000.

If the server refuses the `CONFIG SET`, stop it all the same, but copy its `data_dir` before,
and put the copy back before the new one starts.

To call the upgrade off, set the policy again (`CONFIG SET save "900 1"`, or whatever it was)
and send `CLIENT UNPAUSE`. Do the same if the tool was killed half way: `CONFIG GET save` shows
whether the policy is off.

### Live upgrade (SIGUSR1)

What is above restarts the server, and after that it needs some time to load its data: about 2.4 seconds for
1 GB. In a live upgrade the old process serves its clients until a new one has everything. Then writes are
refused with `-LOADING` for some milliseconds, every connection is closed once, and whoever connects again
gets the new process. Nothing that the server has said `OK` to is lost, also without a `data_dir`. How this
works is in [design/LIVE_UPGRADE.md](design/LIVE_UPGRADE.md).

**What it needs**

- Both versions are 2026.1224 or later. Restart the server once to get there from an older one.
- Free memory for the data once more, and a quarter on top. The server refuses if there is less, but with the
  packaged systemd unit it cannot see that, so look yourself (`free -m`). With a `data_dir`, there also has to be room
  on the disk for a second snapshot.
- `handoff_socket` in the configuration of the running server. This is the path of a unix socket, through which the
  new process gets the data. Every server needs its own. It has to be in a folder where only the user of the server
  can create files, because the new process trusts whoever is there.
- A server that is not in a raft cluster and not in the mode `shard-owners`.
- Nobody may wait for the end of the process to start another one, or to stop everything else. In a container that is
  the case for the first process. supervisord, runit, s6, daemontools and launchd do it, too. The server
  recognizes them, except for launchd, and refuses. systemd is fine if the unit has `NotifyAccess=main`.

The packaged unit has that, and a folder for the socket. So this is all that is missing (`systemctl edit
ironcache`, then restart the server once):

```ini
[Service]
Environment=IRONCACHE_HANDOFF_SOCKET=/run/ironcache/upgrade.sock
```

A unit of your own needs `NotifyAccess=main` and `RuntimeDirectory=ironcache`.

**How to do it**

1. Check the new binary: its signature, and `./ironcache check` with the options and the environment of the
   server.
2. Keep a copy of the old binary, and put the new one in its place in one step. (A program that is running
   must not be written to.)

   ```sh
   cp /usr/local/bin/ironcache /usr/local/bin/ironcache.old
   install -m0755 ./ironcache /usr/local/bin/ironcache.new
   mv /usr/local/bin/ironcache.new /usr/local/bin/ironcache
   ```

3. Send the signal:

   ```sh
   systemctl kill -s USR1 ironcache
   # or, without systemd:
   kill -USR1 "$(redis-cli INFO server | sed -n 's/^process_id://p' | tr -d '\r')"
   ```

4. Look into the log. This is how it ends, with the time without writes in milliseconds:

   ```
   INFO ironcache: live upgrade: the new process has everything bytes=... took_ms=... without_writes_ms=...
   INFO ironcache: the new process has taken over -> exit 0
   INFO ironcache: this process has taken over from the old one
   ```

   `INFO server` has another `process_id`, and the new `ironcache_version`.

To go back, put the old binary in its place again and send the signal once more.

`ironcache upgrade` cannot do this: it always restarts the server. If the configuration that it reads has a
`handoff_socket`, it says so and does nothing.

**If it does not work**, the old process goes on as if nothing had happened, and says why:

```
ERROR ironcache: no live upgrade, this process goes on as before why=...
```

For example, there may not be enough memory, or the new process does not start: then it has said more itself,
right before that. Clients have not noticed anything, except when it was in the last step already: then writes
were refused for up to 40 seconds.

**What is different afterwards**

- The new process has read the configuration again. So this is also a way to change settings that need a restart.
  Some have to stay the same: `databases`, `bind`, `port`, and whether the server is a node of a cluster. If
  one of them is different, there is no live upgrade. The number of shards stays the same until the next restart,
  whatever the configuration says.
- As after a restart, everything is gone that was changed in the running server only, like `CONFIG SET`, or
  `ACL SETUSER` without `ACL SAVE`, and so are the statistics and the slow log.
- What belonged to a connection is gone together with it: subscriptions, a `MULTI` that had not come to its `EXEC`,
  and the wait of a blocking command.
- A server that was started in a terminal goes on in the background.

No save runs during a live upgrade. With a `data_dir`, the new process has saved everything before it takes
over.

---

## HA cluster rolling upgrade

In a raft-governance cluster (`cluster_mode = raft`) some nodes OWN slots, and serve their reads
and writes. Others are REPLICAS: a replica has a copy of everything that one other node, its
primary, has, no slots of its own, and serves READONLY reads
(`crates/ironcache/src/replica_attach.rs`). Who copies whom is decided through the Raft control
plane, NOT with a `REPLICAOF`/`SLAVEOF` command (those do not exist in IronCache). The operator
levers are the raft-mode `CLUSTER` mutators, handled by `try_raft_cluster_mutator`
(`crates/ironcache/src/serve_cluster_cmd.rs`):

- `CLUSTER REPLICATE <node-id>` makes the node that gets the command a replica of the other one
  (commits `SetPrimary`; `build_replicate`). As in Redis, it must have neither slots nor keys.
- `CLUSTER FAILOVER`, sent to an in-sync replica, gives it all slots of its primary, and makes the
  old primary and its other replicas copy from it. That is one entry in the Raft log, which also
  bumps the config epoch (commits `FailOver`; `build_failover`).

The strategy: **move ownership off a node before you upgrade it.**

You can drive that whole sequence AUTOMATICALLY with `ironcache upgrade --cluster`
([Automated](#automated-ironcache-upgrade---cluster)), or perform it BY HAND with the
per-node commands ([Manual](#1-confirm-the-topology-and-write-safety)). The automated path
runs the same steps the manual sections describe, with the added failover-freeze fence.

### From an older release: all nodes at once

Two things have changed since the releases before 2026.1224 that keep a cluster from running
with both:

- With a `cluster_secret`, a node of theirs and one of this version do not talk to each other.
  They sent the secret itself, and now the nodes only prove that they know it (`docs/TLS.md`).
- They cannot read what a newer node writes into the Raft log when a replica is named or takes
  over.

So a cluster that has a secret or replicas is not upgraded node by node:

1. Stop the replicas first, so that none of them takes over in the next step.
2. On every node that owns slots, take the steps [by hand](#from-an-older-release-or-by-hand), up
   to the stop.
3. When all nodes have stopped, copy the `data_dir` of each of them, in case you want to go back:
   the older version cannot read the Raft log any more when a newer one has written to it.
4. If the cluster has a `cluster_secret`, make a new one (`openssl rand -hex 32`) and give it to
   all nodes. The old one was sent over the network, so somebody may have seen it.
5. Replace the binaries, and start all nodes. The cluster has the members and the slots that it
   had, because this version reads the Raft log and the snapshots of the older ones.
6. Look at `CLUSTER NODES`. A node of theirs could own slots and also be the replica of others.
   Now it only has its own slots, and is a `master`. What it was the replica of needs another one:
   a node without slots (DEPLOY.md, section 9).

Without a secret and without replicas, each node can be upgraded like a single one.

### Automated: `ironcache upgrade --cluster`

`ironcache upgrade --cluster` runs the whole roll from ONE orchestrator invocation: it
discovers the live topology, upgrades the replicas first (each via the single-node flow on
its host), promotes an upgraded in-sync replica, then upgrades the old primary LAST. The
dynamic topology (roles, versions, lag, membership) is read live over the authenticated
RESP surface; a small static TOML **inventory** supplies what cannot be discovered: how to
reach each node (`resp_addr` + optional `auth`) and how to actuate its out-of-band binary
swap (`ssh_target` + `upgrade_source`), plus the observe `seeds`.

**Safety model (RPO 0).** Before each promotion the driver applies a *failover-freeze*
fence: `CLIENT PAUSE WRITE` on the OLD primary (no further write is acknowledged), drain
the chosen candidate's master-side lag to EXACTLY 0, and only THEN `CLUSTER FAILOVER`. If
the drain does not reach 0 within `--drain-timeout`, it FAILS CLOSED (unpause, no
promotion). So freeze-drain-failover loses **zero acknowledged writes** (RPO 0), and the
primary is always upgraded last. Only one node is ever down at a time, so reads stay served
throughout.

**Inventory format** (TOML; all values below are PLACEHOLDERS -- use your own hosts):

```toml
# Which node(s) to CLUSTER-observe from (the seed discovery order). Each must name a
# [[node]] id; at least one is required.
seeds = ["node-a"]

[[node]]
id             = "node-a"                 # announce id (the promotion / CLUSTER FAILOVER target)
resp_addr      = "10.0.0.1:6379"          # authenticated RESP host:port (INFO / CLUSTER / PAUSE)
auth           = "REQUIREPASS"            # optional requirepass (sent only over the RESP socket)
ssh_target     = "deploy@node-a.example"  # opaque ssh target (user@host or an ssh alias)
upgrade_source = "--to v1.2.3"            # the per-node `ironcache upgrade` source args

[[node]]
id             = "node-b"
resp_addr      = "10.0.0.2:6379"
ssh_target     = "deploy@node-b.example"
upgrade_source = "--to v1.2.3"

[[node]]
id             = "node-c"
resp_addr      = "10.0.0.3:6379"
ssh_target     = "deploy@node-c.example"
upgrade_source = "--to v1.2.3"
```

The inventory is validated fail-closed before any node is touched: it must be well-formed
TOML with at least one `[[node]]`, unique non-empty ids, well-formed `host:port` addresses,
and at least one seed that names a declared node. An unknown key or a bad address is a clear
error, not a silent default.

**Preview first, then run.** `--dry-run` OBSERVES the cluster once and prints the derived
plan (current versions, the replica roll order, the promotion candidate, the primary
upgraded LAST) then EXITS, taking NO action -- confirm primary-last before committing:

```sh
# Preview the plan (no upgrade, no failover):
ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3 --dry-run

# Execute the roll:
ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3
```

Both `--inventory <FILE>` and `--to <TAG>` are REQUIRED in cluster mode (dev / lock builds
pin a constant version, so the target cannot be inferred). The per-node local flags
(`--target`, `--unit`, `--resp-addr`, `--readyz-addr`, `--auth-file`) do NOT apply on the
orchestrator; each node's reach + actuation comes from the inventory.

Cluster-mode tuning flags (sensible defaults; match the driver / server defaults):

| Flag | Default | Purpose |
|------|---------|---------|
| `--inventory <FILE>` | -- (required) | the static actuation-map TOML |
| `--to <TAG>` | -- (required) | the explicit target version to roll to |
| `--max-lag <N>` | server `replica_max_lag` (256) | promotion candidate pre-filter (the freeze drains to lag 0 regardless) |
| `--drain-timeout <SECS>` | `60` | failover-freeze drain bound before failing closed |
| `--pause-ms <MS>` | `30000` | the `CLIENT PAUSE WRITE` window on the old primary during a promotion |
| `--per-node-timeout <SECS>` | `30` | bound on each per-node RESP exchange |
| `--max-ticks <N>` | `300` | tick budget before failing loud (`StalledAfterBudget`) instead of looping |
| `--dry-run` | off | observe once, print the plan, take no action |
| `--actuator-command <TEMPLATE>` | off (SSH) | actuate each node's swap by running a LOCAL command instead of SSH |

**Actuation: SSH by default, or a local command.** By default the driver actuates each
node's out-of-band binary swap over SSH (`ssh <ssh_target> ironcache upgrade <upgrade_source>
--yes`), so the node's own hardened single-node upgrade (verify -> SAVE -> swap -> restart ->
health-gate -> auto-rollback) runs on the node host. For deployments that actuate through a
container orchestrator, `systemd`, or config-management rather than an interactive SSH login,
`--actuator-command '<TEMPLATE>'` runs a local command per node instead, with `{id}` /
`{source}` / `{target}` replaced by that node's inventory `id` / `upgrade_source` /
`ssh_target`. The command is run directly (no shell), must exit 0 only once the node is up on
the new binary, and the orchestration (observe -> replicas first -> failover-freeze -> primary
last) is identical to the SSH path. For example, to roll a docker-composed cluster:

```sh
ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3 \
  --actuator-command 'docker compose up -d --force-recreate --wait {id}'
```

On a stall or an action error the driver exits NONZERO and names the blocking step (no
quorum, no in-sync candidate, or a node upgrade that did not complete), fail-closed. The
manual sections below describe the same mechanism step by step (and are the fallback if you
prefer to drive it yourself).

### 1. Confirm the topology and write-safety

```sh
redis-cli CLUSTER INFO        # cluster_enabled:1, state ok
redis-cli CLUSTER NODES       # who owns what, who replicates what
redis-cli CLUSTER SHARDS
```

For an upgrade that must not lose an acknowledged write to the async-replication window,
require replica acknowledgement on the owner BEFORE you start
(`Config::min_replicas_to_write` in `crates/ironcache-config/src/lib.rs`, default 0 =
disabled):

```
min_replicas_to_write = 1     # owner rejects writes with -NOREPLICAS when under-replicated
min_replicas_max_lag  = 10    # in-sync bound, in LOGICAL WRITE OFFSETS (the default,
                              # DEFAULT_MIN_REPLICAS_MAX_LAG = 10)
```

`min_replicas_max_lag` counts LOGICAL WRITES (the same offset unit as
`ironcache_replication_lag_offset`), not seconds; a replica lagging past it stops counting
toward `min_replicas_to_write` (`Config::min_replicas_max_lag`, default
`DEFAULT_MIN_REPLICAS_MAX_LAG` = 10).

### 2. Upgrade the replicas first

A replica restart does not move ownership; the owner keeps serving throughout. Upgrade
each replica node one at a time with the single-node [`ironcache upgrade`](#the-upgrade)
flow. After each one comes back, confirm it re-attached before touching the next:

```sh
redis-cli INFO replication | grep -E 'role|master_link_status|slave_repl_offset'
# role:replica ; master_link_status:up ; slave_repl_offset catching up to master_repl_offset
```

`master_link_status` flips `up`/`down` in `push_replication_section`
(`crates/ironcache-observe/src/lib.rs`); the same signal is
`ironcache_replication_link_up` on `/metrics`.

### 3. Promote a replica, then upgrade the old owner

When only the owner is left on the old version, promote a healthy, in-sync replica so the
owner role moves off the node you are about to restart. Run ON the replica you want to
become owner:

```sh
redis-cli -h <replica-host> -p <replica-port> CLUSTER FAILOVER
```

`CLUSTER FAILOVER` REFUSES (so you cannot promote an unsafe node) when
(`build_failover` in `crates/ironcache/src/serve_cluster_cmd.rs`):

- the node is not a replica -> `You should send CLUSTER FAILOVER to a replica`;
- it is not in sync (its link is down, or its lag exceeds the bound) -> `CLUSTER FAILOVER
  refused: this replica is not in sync ...`;
- you passed `FORCE`/`TAKEOVER` (those bypass the safety gates and are unsupported) ->
  use a bare `CLUSTER FAILOVER`.

On a single-node cluster `CLUSTER FAILOVER` / `CLUSTER REPLICATE` return
`... is not supported on a single-node cluster` (`crates/ironcache-server/src/cmd_cluster.rs`).

When it says OK, the replica has all slots of the old owner (the config epoch bumped), and the
old owner is a replica of it, as its other replicas are. Now upgrade the old owner with the
single-node flow, like any other replica, and verify it rejoins (`CLUSTER NODES`, `/readyz`
green).

### Unplanned failover (what happens if a node just dies)

If a node is stopped without a controlled `CLUSTER FAILOVER`, its replicas detect the
master link down and, after `failover_timeout_secs` of CONTINUOUS down-time, an in-sync
replica SELF-proposes its own promotion through Raft (HA-8;
`Config::failover_timeout_secs` in `crates/ironcache-config/src/lib.rs`, default
`DEFAULT_FAILOVER_TIMEOUT_SECS` = 5 s). A replica is only promotable while its link was up
and its lag was `<= replica_max_lag` (`Config::replica_max_lag`, default
`DEFAULT_REPLICA_MAX_LAG` = 256), so a stale replica is never promoted. The controlled `CLUSTER FAILOVER` is
preferred for upgrades because it moves ownership with no down-timeout window and no
write-rejection blip.

### How the clustered driver is verified (#392)

The rolling-upgrade driver's guarantees are checked across layers, because an in-process
loopback harness cannot deterministically drive a real committed failover, and booting a
real raft cluster is load-sensitive (flaky as a hard CI gate). The split
(`crates/ironcache/tests/cluster_upgrade_live.rs`):

- **Always-on CI gate -- the FREEZE** (`freeze_seam_holds_a_real_write`): on a MINIMAL
  single-node server (no raft, no formation, so deterministic) the driver's exact freeze
  seam (`CLIENT PAUSE <ms> WRITE` via the shipped `Pauser`) is shown to HOLD a live
  concurrent write (no `+OK`) until `CLIENT UNPAUSE`, then release + apply it. This is the
  reliable hard gate for the load-bearing RPO=0 mechanism the failover-freeze fence uses.
- **On-demand full live acceptance** (`live_cluster_upgrade_acceptance`, `#[ignore]`):
  against a REAL 3-node raft cluster it proves real OBSERVE (the `INFO` / `CLUSTER INFO`
  parse assembles a correct cluster view) and primary-last SEQUENCING (both replicas
  upgraded before the primary, exactly one failover, `old_primary_id` fixed, terminates
  completed; the promotion EFFECT is made controllable since a loopback self-promotion is
  not deterministic). It PASSES when run but is gated off the default CI run (load-sensitive
  formation timing); run with `cargo test -- --ignored` / nightly.
- **DST promotion correctness**: the committed-promotion semantics (at most one owner per
  epoch across partition/heal timelines) are proven exhaustively by the deterministic
  split-brain gate `ironcache_raft::tests::failover_split_brain_gate`, not on a live cluster.
- **Docker smoke (local, not CI)**: a real committed promotion under sustained traffic plus
  the adversarial no-freeze control (which must SHOW acked-write loss when the freeze is
  disabled) are a docker-harness follow-up that exercises the real RESP transport and the
  real binary swap end to end.

---

## Kubernetes (Helm) rolling upgrades

A `helm upgrade` that changes `image.tag` triggers a **StatefulSet RollingUpdate**: the
controller deletes and recreates pods one at a time, highest ordinal first, gated by the
readiness probe + `minReadySeconds` (see `deploy/SCALING.md` for why the readiness gate --
NOT the PodDisruptionBudget -- is what paces the roll). **The native rollout has no
failover-before-drain hook**, so what an image bump costs a slot-owner depends entirely on
whether that slot has an in-sync replica.

### Case A -- the chart (no replicas)

The chart's static topology assigns each of the `replicas` nodes a slot range as its **sole
owner, with no replica** (`cluster.minReplicasToWrite: 0`): the pods are replicas of the
StatefulSet, not of each other. So there is **nothing to fail over to**: when the rollout
deletes a primary pod, its slots are **unavailable for the duration of that pod's graceful
restart** -- SIGTERM and a last save, pod recreated with the new image, snapshot +
raft-log reload from the **retained** PVC, then `/readyz` passes.

- **RPO = 0** -- *provided persistence is on* (`persistence.enabled: true`, the default).
  SIGTERM makes the node save its working set, and the PVC is retained across the pod
  recreate (`persistentVolumeClaimRetentionPolicy`), so the node reloads exactly what it had.
  If the save fails or takes longer than `shutdown_save_timeout_secs`, the container ends with
  a non-zero code and the log says `STOPPED WITHOUT SAVING`. If you disable persistence, a
  rolled pod comes back cold.
- **Availability: a per-node gap.** Each node's slots are down for its restart window. The
  readiness gate + one-at-a-time ordinal serialization confine it to one node at a time; size
  `startupProbe.failureThreshold * periodSeconds` and `terminationGracePeriodSeconds` to your
  worst-case reload so a healthy node is not CrashLooped or SIGKILLed mid-save.

This is **safe** (no data loss) but **not zero-downtime** for the slots on the pod being
rolled. For many caches that is acceptable; if it is not, use Case B.

**A release before 2026.1224 cannot be rolled.** The chart gives the nodes a `cluster_secret`, so the
first new pod would not talk to the old ones ([all nodes at once](#from-an-older-release-all-nodes-at-once)).
It would never get ready, and the rollout would stand still. Stop all pods instead:

```sh
# 1. In every pod: the steps by hand ("From an older release, or by hand"), up to the stop.
# 2. Stop them all. The volumes stay. Take snapshots of them now, in case you want to go back.
kubectl scale statefulset ironcache --replicas=0
# 3. Put the new image.tag and a new clusterSecret.value (openssl rand -hex 32) into your values.
#    This starts all pods again.
helm upgrade ironcache <chart-ref> -f values.yaml
```

### Case B -- a replicated (HA) cluster

If the owner of a slot has an in-sync replica (see [HA cluster](#ha-cluster-rolling-upgrade)),
the slot can fail over instead of going dark. The chart does not deploy such a cluster: every one
of its nodes has slots, and a replica is a node without any. It takes manifests of your own, with
more nodes in the topology than there are slot ranges. And note **how** a slot fails over when
the StatefulSet rolls:

- **Bare rollout = UNPLANNED failover.** Deleting a primary pod is an ungraceful owner loss
  from the cluster's view: an in-sync replica self-proposes promotion only after
  `failover_timeout_secs` of continuous downtime (default 5 s), so those slots see a brief
  write-rejection blip + the down-timeout window. RPO is bounded by the replica's lag
  (`replica_max_lag`, default 256) and is 0 for the graceful save-on-exit case, but the blip
  is client-visible.
- **Controlled failover = no blip, RPO = 0.** The `CLUSTER FAILOVER` fence moves ownership to
  a caught-up replica *before* the old primary is touched, with no down-timeout window. That
  is exactly what the `ironcache upgrade --cluster` driver orchestrates (pause writes -> drain
  the candidate to lag 0 -> `CLUSTER FAILOVER` -> commit; fail-closed on drain timeout). See
  [HA cluster rolling upgrade](#ha-cluster-rolling-upgrade).

**The gap on Kubernetes:** the native StatefulSet rollout does not invoke the controlled
fence, and the chart's `preStop` is a **lame-duck sleep only** (it deprograms the Service
endpoint; it does not fail over slots). A pod's `preStop` also *cannot* safely run the fence
itself: there is no self-failover command -- a controlled handoff has to identify the Raft
leader, poll a candidate's lag to 0 cluster-wide, and `CLUSTER FAILOVER` the *candidate*, none
of which a single terminating node can drive within its grace window. So for a zero-downtime
upgrade of a replicated cluster you must run the controlled failover **out of band**:

1. Before touching a primary, move its ownership to an upgraded, in-sync replica with the
   `ironcache upgrade --cluster` driver or the [manual](#3-promote-a-replica-then-upgrade-the-old-owner)
   `CLUSTER FAILOVER` sequence. On Kubernetes this means driving the roll from the driver
   (e.g. an `--actuator-command` that recreates each pod in order) rather than a bare
   `helm upgrade`, or performing the failover by hand and then letting the rollout proceed.
2. Automating failover-before-drain on *every* pod deletion (so a bare `helm upgrade` becomes
   safe) requires a controller reconciling cluster state -- it is out of scope for a
   declarative chart and is part of the planned operator (see `deploy/K8S_READINESS_PLAN.md`).

### RPO knob

`cluster.minReplicasToWrite` (`min_replicas_to_write`) is 0 by default, so writes are accepted
whether or not there are replicas. With the chart's topology (Case A) it MUST stay 0 -- `>= 1`
would fail every write `-NOREPLICAS`. Where the owners have replicas (Case B), `>= 1` makes an
owner refuse writes while fewer of them than that are in sync, so that a failover can only lose
the writes of the last moment. It does not wait for them: `WAIT` does.

---

## Verify the new version took over

After any upgrade, confirm the NEW binary is the one serving:

1. **Version.** `INFO server` reports `ironcache_version:<real>` (the load-bearing field,
   from the build's `CARGO_PKG_VERSION`) alongside a fixed `redis_version:7.4.0`
   compatibility tag (`build_info` in `crates/ironcache-observe/src/lib.rs`). Check the REAL one:

   ```sh
   redis-cli INFO server | grep -E 'ironcache_version|redis_version|uptime_in_seconds'
   ```

   `uptime_in_seconds` (and the `ironcache_uptime_seconds` gauge on `/metrics`,
   `render_prometheus` in `crates/ironcache-observe/src/lib.rs`) resetting toward zero
   PROVES a real restart happened, or a live upgrade: there is a new process after both.

2. **Readiness.** `/readyz` returns `200` only once load-on-boot finished for every shard
   AND (in raft mode) a leader is recognized; otherwise `503` with
   `not ready: load-on-boot incomplete` or `not ready: raft: no leader recognized`
   (`ReadyState` in `crates/ironcache/src/metrics_http.rs`). Liveness is `/livez`; both plus
   `/metrics` are served on the ops endpoint (boot log `metrics: serving /metrics, /livez,
   /readyz`).

   ```sh
   curl -fsS http://127.0.0.1:9121/readyz && echo    # ready
   ```

3. **Health metrics stayed healthy.** The command-latency histogram
   `ironcache_command_duration_seconds` (#546, buckets `0.000025 .. 10, +Inf`) and the
   cross-shard hop counters `ironcache_hops_sent_total` / `ironcache_hops_served_total` /
   `ironcache_local_served_total` plus the `ironcache_inbox_depth` gauge (#556) should
   return to their pre-upgrade shape (`render_latency_histogram`, `render_prometheus`, and
   `render_inbox_depth` in `crates/ironcache-observe/src/lib.rs`). A p99 query:

   ```
   histogram_quantile(0.99, sum(rate(ironcache_command_duration_seconds_bucket[5m])) by (le))
   ```

   A hop-counter or inbox-depth jump that does not settle, or a p99 that stays elevated,
   is a sign the new binary is not behaving; consider rolling back.

4. **Persistence + replication (as applicable).** `rdb_last_bgsave_status:ok`, and on a
   replica `master_link_status:up` with `slave_repl_offset` catching up.

---

## Rollback

### Automatic (the default)

`ironcache upgrade` is the primary rollback path: it health-gates the restarted server for
`--health-timeout` seconds and, on ANY miss (process down, `/readyz` never green, `PING`
fails, or the reported version is not exactly the requested target), it AUTO-RESTORES the
retained `.old` binary, restarts, and re-probes -- with no operator action, so a bad build
never strands the node (`docs/design/UPGRADE.md` "Auto-rollback on any miss";
`UpgradeArgs::no_rollback` in `crates/ironcache/src/cli.rs` to opt OUT). The state directory is
never written during a rollback; the working set comes back through the normal load path.

### Manual

To go back deliberately, run the upgrade IN REVERSE toward the previous artifact:

```sh
ironcache upgrade --binary /path/to/OLD-ironcache --sha256sums /path/to/SHA256SUMS \
  --allow-same --yes
```

or restore the `ironcache.old` slot beside the target and `systemctl restart ironcache`.
For a persisted node, the working set reloads from the last committed snapshot.

### Downgrade / snapshot-version mismatch (#530)

A downgrade (or a rollback to a binary older than the one that wrote the on-disk dump) can
hit a snapshot whose FORMAT version this binary does not understand (the manifest has format
`1`, or `2` with `snapshot_deltas`). The start finds out before it loads anything, and logs:

```
ERROR ironcache: THE SNAPSHOT CANNOT BE LOADED AS A WHOLE dir=/var/lib/ironcache problem=a newer
version of IronCache has written it: this version reads formats up to 2, and it has format 3
```

**What the operator sees, and does:**

- **Default (`refuse_empty_start_on_version_mismatch` unset / `false`):** the node boots with an
  EMPTY keyspace. It first puts the newer snapshot into a folder of its own,
  `snapshot-set-aside-<id>` in the data dir, so no save can overwrite it. To get the data back, go
  BACK UP to the newer binary, with the files from the folder in the data dir again
  (`docs/RUNBOOK.md`, "Damaged snapshot").
- **Fail-closed (`refuse_empty_start_on_version_mismatch = true`):** the node REFUSES to
  boot instead of starting empty, with
  `refusing to boot: nothing of the snapshot in <data_dir> can be loaded (...)`. Nothing has changed
  on disk; boot the NEWER binary (or point `data_dir` at a compatible snapshot) and try again. Set
  this key (TOML `refuse_empty_start_on_version_mismatch = true` or
  `IRONCACHE_REFUSE_EMPTY_START_ON_VERSION_MISMATCH=1`;
  `Config::refuse_empty_start_on_version_mismatch` in `crates/ironcache-config/src/lib.rs`)
  on any node where a downgrade wiping the keyspace is worse than a refused boot -- which
  is almost always. It also refuses if the manifest is damaged or missing, or if no file of the
  snapshot can be loaded.

There is no CLI flag for this key; it is TOML/env only.

A file with data has a version of its own. It is `1`, and `2` only if one of its keys takes 4 GiB or more.
Older versions of IronCache cannot read such a file, and take it for a damaged one.

---

## Reference: verified against

Citations are SYMBOL names (functions / consts / types), not line numbers: line numbers
rot as the code moves; symbols are greppable.

| Item | Where confirmed |
|------|-----------------|
| `ironcache check` output | `cmd_check` in `crates/ironcache/src/main.rs` |
| `ironcache upgrade` flags/defaults | `UpgradeArgs` in `crates/ironcache/src/cli.rs`; `cmd_upgrade` in `crates/ironcache/src/main.rs` |
| Live upgrade: its log lines and time limits | `crates/ironcache/src/live_upgrade/old.rs`, `new.rs` |
| Live upgrade: when the server refuses | `check` and `Surroundings` in `crates/ironcache/src/live_upgrade/start.rs`; `obstacle` in `mod.rs` |
| Live upgrade: what has to stay the same | `settings` in `crates/ironcache/src/live_upgrade/mod.rs` |
| Live upgrade: clients notice only this | `crates/ironcache/tests/live_upgrade.rs` |
| Socket-activation adopt/self-bind | `listener_for` / `adopt_listener_fd` in `crates/ironcache-runtime/src/tokio_rt.rs` |
| Socket-activation boot log (#562) | `crates/ironcache/src/sockact_log.rs`; `classify` / `Activation::boot_summary` in `crates/ironcache-runtime/src/listen_fds.rs` |
| `ironcache.socket` `ListenStream`/`Backlog`/`ReusePort`/`FileDescriptorName=resp` | `packaging/ironcache.socket`; `resp_listener_fd` in `crates/ironcache-runtime/src/listen_fds.rs` |
| `ironcache.service` `ExecStart --metrics-addr 127.0.0.1:9121`, `Wants`/`After` socket | `packaging/ironcache.service` |
| Server default ops bind `127.0.0.1:9091` | `DEFAULT_METRICS_ADDR` / `effective_metrics_addr` in `crates/ironcache/src/cli.rs` |
| `INFO server` `ironcache_version` / `redis_version:7.4.0` | `build_info` in `crates/ironcache-observe/src/lib.rs` |
| `INFO persistence` `rdb_last_bgsave_status:ok\|err` (#549) | `push_persistence_section` in `crates/ironcache-observe/src/lib.rs` |
| `INFO replication` `master_link_status`, `role`, offsets | `push_replication_section` in `crates/ironcache-observe/src/lib.rs` |
| `/metrics` latency histogram (#546) | `render_latency_histogram` in `crates/ironcache-observe/src/lib.rs` |
| `/metrics` hop counters + inbox depth (#556) | `render_prometheus` / `render_inbox_depth` in `crates/ironcache-observe/src/lib.rs` |
| `/metrics` `ironcache_uptime_seconds`, repl gauges (#549) | `render_prometheus` in `crates/ironcache-observe/src/lib.rs` |
| `/readyz` / `/livez` semantics | `ReadyState` in `crates/ironcache/src/metrics_http.rs` |
| `CLUSTER REPLICATE` -> `SetPrimary` + refusals | `try_raft_cluster_mutator` / `build_replicate` in `crates/ironcache/src/serve_cluster_cmd.rs`; `SlotMap::may_replicate` in `crates/ironcache-cluster/src/lib.rs` |
| `CLUSTER FAILOVER` -> `FailOver` + refusals | `try_raft_cluster_mutator` / `build_failover` in `crates/ironcache/src/serve_cluster_cmd.rs` |
| Older releases cannot read the new entries of the Raft log, this one can read theirs | `get_config` in `codec.rs` and `storage.rs`, `ConfigSm::apply` in `config_sm.rs`, all in `crates/ironcache-raft-net/src/` |
| `failover_timeout_secs` (5), `replica_max_lag` (256), `min_replicas_to_write` (0), `min_replicas_max_lag` (10) | `Config` fields + `DEFAULT_FAILOVER_TIMEOUT_SECS` / `DEFAULT_REPLICA_MAX_LAG` / `DEFAULT_MIN_REPLICAS_MAX_LAG` in `crates/ironcache-config/src/lib.rs` |
| #530 error text | `Problem::TooNew` and `Checked::log` in `crates/ironcache-persist/src/check.rs` |
| #530 fail-closed at boot | `BootSnapshot::choose` in `crates/ironcache/src/boot_snapshot.rs` |
| #530 `refuse_empty_start_on_version_mismatch` key | `Config::refuse_empty_start_on_version_mismatch` in `crates/ironcache-config/src/lib.rs` |
| Versions of the snapshot format | `MANIFEST_VERSION_BASE` / `MANIFEST_VERSION_DELTA` in `crates/ironcache-persist/src/format.rs`; `VERSION` / `VERSION_WITH_LONG_RECORDS` in `crates/ironcache-persist/src/data.rs` |
| `cluster_mode`, `data_dir`, `handoff_socket`, save points | `Config::cluster_mode` / `Config::data_dir` / `Config::handoff_socket` in `crates/ironcache-config/src/lib.rs` |

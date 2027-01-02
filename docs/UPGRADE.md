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
- **HA cluster** (raft-governance mode) via a controlled replica failover (#392):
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
| A raft cluster with replicas or a `cluster_secret`, of a release up to 2026.0921.1 | none: all nodes stop | [All nodes at once](#from-an-older-release-all-nodes-at-once) |
| A Kubernetes StatefulSet (the Helm chart) | replica failover with `cluster.replicasPerPrimary`; without it none (each node is away once, one after the other) | [Kubernetes](#kubernetes-helm-rolling-upgrades) -- `helm upgrade` |
| The same with the image `0.1.0` | none: all pods stop | [From 0.1.0](#from-010) |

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
   #   maxmemory   = 0 bytes (unlimited, unless its systemd unit has a memory limit)
   #   policy      = allkeys-lru
   #   requirepass = set
   #   tls         = off (plaintext)
   #   allocator   = jemalloc (background_thread=true, dirty_decay_ms=5000)
   ```

   Give it the options and the environment of the server. It is stricter than 0.1.0 and the
   rolling builds up to 2026.0921.1, which ignored these things:

   - A file named with `--config` has to exist. They ran with the defaults if it did not.
   - No setting of the server may stand below the nodes of `cluster_topology`, for example at the end of the
     file. TOML makes it a part of the last node, so it had no effect with them, also if it was `requirepass`
     or `maxmemory`. Move it above the first node, and it counts from the upgrade on: with a password, the
     clients need that. A `cluster_secret` has to come to all nodes at once, so take it out if you want to
     upgrade them one after the other. Any other key that does not exist there is an error as well.
   - The setting `upgrade_handoff_dir` of the rolling builds from 2026.0709.4 on does not exist any more.
     Take it out of the configuration file before the upgrade. The server that runs does not notice that.
   - `proto_max_bulk_len` can be 1 GiB at most and 1 MiB at least. `query_buffer_limit` and
     `output_buffer_limit` can be 1 MiB at least, or 0 for no limit.
   - `databases` times `slots_per_db` can be 16,777,216 at most.
   - The limit on open files has to cover what the server needs for itself: 64, and 8 for
     each shard. The check does not look at this one, because the limit is that of the
     service (`LimitNOFILE=`, `ulimit -n`).
   - Nobody else may listen on the port. Two servers of theirs could have the same one, and each got
     a part of the clients. The check does not look at this one either. In raft mode the same goes for
     the port of the replication (the port + 20000).
   - With `cluster_mode = "raft"`, too, the `slots` in `cluster_topology` have to exist, and no two
     nodes may have the same one. They did not look at that. A new cluster with a slot that does not
     exist crashed at every start (it works again with this version, once the configuration is right),
     and a slot that two nodes had went to the second of them. No two nodes may have the same `host`
     and `port` either.
   - With `cluster_mode = "raft"` there has to be a `cluster_topology`. Without one, they ran as a cluster of
     their own without Raft, in which nothing takes over when a node fails.
   - In raft mode, the port for the other nodes (the port + 10000) is opened at the address in `bind`, like
     the other two. They took the one that the node has in `cluster_topology`. With `bind = "127.0.0.1"`,
     which is the default, the others can't connect any more; a warning in the log says so.
   - The cluster's log in the `data_dir` (`ironcache-raft-*.log`) and its `.snap` have to be complete. They went
     on without the damaged part, or took a log without its snapshot for a whole one.
     [What to do](RUNBOOK.md#a-damaged-log-of-the-cluster) if a node says that there is something wrong with them.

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

3. **Replication is healthy (HA only).** Every replica you are relying on for failover has to be
   connected with its primary and have a complete copy of it, or a `CLUSTER FAILOVER` will refuse
   (see [HA cluster](#ha-cluster-rolling-upgrade)). Check per node:

   ```sh
   redis-cli INFO replication      # on a replica: role:slave ; master_link_status:up
   ```

   or scrape `/metrics`: `ironcache_replication_link_up` must be `1` (`render_prometheus` in
   `crates/ironcache-observe/src/lib.rs`; #549). `ironcache_replication_lag_offset` is the number
   of changes that a replica lacks, as far as it knows.

4. **The ops endpoint is reachable.** `ironcache upgrade` asks `/readyz` whether the new
   version is ready; the packaged unit exposes the endpoint on `127.0.0.1:9121`
   (`packaging/ironcache.service` `ExecStart ... --metrics-addr 127.0.0.1:9121`). Confirm
   it answers now:

   ```sh
   curl -fsS http://127.0.0.1:9121/readyz && echo   # expect: OK
   ```

   > PORT MISMATCH TRAP: `ironcache upgrade`'s `--readyz-addr` DEFAULTS to
   > `127.0.0.1:9121` -- the PACKAGED unit's `--metrics-addr` -- but a server booted
   > WITHOUT an explicit `--metrics-addr` serves the ops endpoint on `127.0.0.1:9091`
   > (`DEFAULT_METRICS_ADDR` in `crates/ironcache/src/cli.rs`). On such a node the upgrade
   > stops before it changes anything, with `there is no /readyz at 127.0.0.1:9121`; pass
   > `--readyz-addr 127.0.0.1:9091` (or whatever your unit binds). It also stops there if another
   > server answers at that address: each answer of the endpoint says which process it comes from.

5. **The users have the rights you expect.** Every command and subcommand is in the ACL
   categories that it has in Redis 7.4. 0.1.0 and the rolling builds up to 2026.0921.1 have some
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

   There are rules for more subcommands as well, like `+acl|list` and `+latency|latest`. An older
   version does not know them (see check 6).

   And two mistakes in an `aclfile` now stop the start, as they do in Redis. A `~pattern` after
   `~*` (or a `&pattern` after `&*`) does not narrow anything: put `resetkeys` (`resetchannels`)
   in between, or leave out what you did not mean. And a `<password` or `!hash` has to be one that
   the user has. `ACL SETUSER` said `OK` to both before, and does not any more.

6. **You can still go back.** An older version does not start if its configuration file has a
   setting that it does not know, or its `aclfile` a rule. `ironcache upgrade` puts the old version
   back if the new one does not run as it should, and then no server would run at all. So as long as
   you may want to go back, write nothing new into these two files. New settings can go into the
   environment of the server: `systemctl edit ironcache`, and then for example

   ```ini
   [Service]
   Environment=IRONCACHE_SHUTDOWN_SAVE_TIMEOUT_SECS=120
   ```

   A version that does not know such a variable only says so in its log.

7. **`maxmemory` is large enough.** It counts what the data really takes now. 0.1.0 and the rolling
   builds up to 2026.0921.1 only counted the bytes of the keys and values. So a server of theirs that is at
   its `maxmemory` takes more than that: a tenth more with values of 100 KB, a third more with
   values of 256 bytes, and two to three times as much with values of 16 bytes or with hashes. At the
   first start with this version, everything above the limit is evicted, or writes are refused if the
   policy is `noeviction`. Ask the old server:

   ```sh
   redis-cli INFO memory | grep -E '^(used_memory|maxmemory):'
   ```

   If `used_memory` is greater than `maxmemory`, first set `maxmemory` in the configuration to a tenth
   more than `used_memory`. The server takes that much already. (`ironcache upgrade` looks at this as
   well, and warns before it asks whether to go on. With `--yes` the warning is only in its log.)

   Without a `maxmemory` the limit is 70 % of what the container or the systemd unit can have
   (`MemoryMax=`, `MemoryHigh=`). 0.1.0 had no limit there, until Linux ended it. So if `used_memory` is
   above that, give the container or the unit more memory, or set a `maxmemory`. (`ironcache upgrade`
   warns of this as well.)

8. **The unit or the Compose file is that of the new version.** `ironcache upgrade` only replaces the
   program, and a new tag only the image. But with a `data_dir` this version saves whenever it is stopped,
   and may take 45 seconds for that. If it is killed before it is done, everything since the last
   snapshot is lost. The older files do not say how long it may take:

   - systemd: `systemctl show --property=TimeoutStopUSec ironcache` has to say `1min 30s`, or more. Install
     the unit of the new version, and then `systemctl daemon-reload`. If you have changed the old one, first put
     your changes into a file of your own, as in [One-time setup](#one-time-setup-persisted-socket-activated).
   - Compose: the service needs `stop_grace_period: 60s`, as in the files in `deploy/compose/`.
   - `docker run`: `--stop-timeout 60`.
   - Kubernetes: `terminationGracePeriodSeconds: 75`. The chart has that.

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
# Install both units.
install -m0644 packaging/ironcache.socket  /etc/systemd/system/ironcache.socket
install -m0644 packaging/ironcache.service /etc/systemd/system/ironcache.service
# What is your own goes into a file beside the unit, so that you can replace the unit with that of a newer version.
mkdir -p /etc/systemd/system/ironcache.service.d
cat > /etc/systemd/system/ironcache.service.d/override.conf <<'END'
[Service]
# A folder for the snapshots. Without the first two lines the server may not write there.
StateDirectory=ironcache
ReadWritePaths=/var/lib/ironcache
Environment=IRONCACHE_DATA_DIR=/var/lib/ironcache
# Also save every 15 minutes if anything has changed, in case of a crash.
Environment=IRONCACHE_SAVE_INTERVAL_SECS=900
Environment=IRONCACHE_SAVE_MIN_CHANGES=1
END
systemctl daemon-reload
systemctl enable --now ironcache.socket
systemctl enable --now ironcache.service
redis-cli SAVE        # has to say OK
```

The last three are also settings of the configuration file (`data_dir`, `save_interval_secs` and
`save_min_changes`, `crates/ironcache-config/src/lib.rs`). With a `data_dir`, `SHUTDOWN` and the upgrade
restart save in any case; that may take up to `shutdown_save_timeout_secs` (default 45). Without a
`data_dir` the restart comes back cold. If the server can't write to the folder, it runs all the same, but
nothing is saved: then its log says `ironcache: the data_dir cannot be written to`, and `SAVE` is an error.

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
| `--target` | `/usr/local/bin/ironcache` | the program to replace, which has to be the one that the unit runs: `systemctl show --property=ExecStart ironcache` says it. The command has to be able to write to its folder, for the `.new`, `.old` and `.lock` beside it. As long as the `.lock` is locked, a second upgrade of the same program is refused |
| `--unit` | `ironcache` | systemd unit to restart. The server at `--resp-addr` has to belong to it, or nothing happens: `systemctl status <process_id>` says which unit it has |
| `--readyz-addr` | `127.0.0.1:9121` | where the server answers for `/readyz`: its `--metrics-addr` |
| `--resp-addr` | `127.0.0.1:6379` | where the server serves its clients, for the SAVE, and to ask which version runs |
| `--user` | `default` | the user to log in as, see LOGIN below |
| `--auth-file` | -- | file holding the password of this user (kept out of argv/logs) |
| `--tls-ca` | -- | for a server with `tls = on`: connect with TLS, and check its certificate with the one in this PEM file, which is the same one or that of the authority that has signed it |
| `--tls-name` | the host in `--resp-addr` | with `--tls-ca`: the name or the IP address that the certificate is for |
| `--tls-insecure-skip-verify` | off | connect with TLS, and take any certificate |
| `--health-timeout` | `30` (s) | how long the new version may take until it is ready, before the old one is put back; the time in which it loads its data does not count, up to ten times the `--save-timeout` |
| `--save-timeout` | `60` (s) | how long the SAVE may take before the upgrade is called off; writes wait meanwhile, and a large data set on a slow disk needs more |
| `--no-rollback` | off | leave the new binary in place on a failed gate (debug in situ) |
| `--yes` | off | skip the confirm prompt; also allow persistence-off + same-version |
| `--allow-same` | off | permit re-installing the SAME version without `--yes` |
| `--no-freeze` | off | skip the `CLIENT PAUSE WRITE` freeze (SAVE-first only); an [older server](#from-an-older-release-or-by-hand) then loses what it still acknowledges after the SAVE, for up to 5 s |
| `--restart` | off | restart the server even if it has a `handoff_socket`. Without this the command does nothing then, because such a server can be upgraded [without a restart](#live-upgrade-sigusr1) |

Exactly one source (`--binary`, `--from-url`, or `--to`) must be given. If persistence is
NOT configured, `ironcache upgrade` refuses unless `--yes` (you are accepting a cold
restart).

The server has to be running, because the command asks it to save, and compares it with the one that
comes after the restart. One that is stopped has nothing to lose: check the new program (its signature,
and `./ironcache check --config ...`), put it in the place of the old one, and start the unit.

> LOGIN: without `--user` the command logs in as the `default` user, to the old server and to the
> new one. `requirepass` is that user's password unless the `aclfile` says otherwise, because the
> file wins:
>
> - The file gives `default` a password of its own: use that one in `--auth-file`. 0.1.0 and the
>   rolling builds up to 2026.0921.1 ignore it, so when you upgrade from one of them, first run
>   `CONFIG SET requirepass <the password from the file>` on the running server. Otherwise one of
>   the two servers refuses the login, and the old binary is put back.
> - The file switches `default` off: give the command another user with `--user`, and the password
>   of that one in `--auth-file`.
>
> This line in the `aclfile` makes a user that can do an upgrade, and nothing with the keys.
> (`CONFIG SET` changes any setting, so its password is worth as much as that of an administrator.)
>
> ```
> user operator on >PASSWORD +ping +info +save +lastsave +client|pause +client|unpause +config|get +config|set
> ```

> TLS: a server with `tls = on` needs `--tls-ca`. If its certificate is not for the host in
> `--resp-addr`, which is `127.0.0.1` by default, say in `--tls-name` for what name it is.

> CTRL-C, `kill`, or an SSH session that breaks off: until the programs are swapped, this calls the
> upgrade off, and the server goes on with its writes and its save policy. After that the command goes
> on by itself until the new version runs as it should, or the old one again. A second Ctrl-C ends it
> all the same: then see for yourself whether the server is well.
>
> If it is ended by force after that moment (`kill -9`, a power cut), the new program is in its place, and
> nobody has seen whether it is well. The next run says that this version `is already installed`. With
> `--allow-same` it restarts the server once more, looks at it as usual, and can still go back: the
> `.old` stays as it is. If no server runs, there is nothing to ask: put the `.old` back [by hand](#manual).

> SIGNED RELEASES ONLY: nothing is installed without a valid signature. The formal releases
> have one, the rolling builds do not have one yet. Install those
> [by hand](#from-an-older-release-or-by-hand).

> TAG SHAPE: `--to` takes the git TAG, and a FORMAL release tag includes the leading `v`
> (`--to v1.2.3`, NOT `--to 1.2.3`) even though `ironcache --version` prints the bare
> `1.2.3`. A rolling build is tagged by its calendar version (e.g. `2026.0701.1`), and `latest` is
> the newest of them. As long as they have no signature, `--to` refuses both.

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
systemctl stop ironcache.socket ironcache.service
                                      # then replace the binary, and start it: systemctl start ironcache
```

Stop the socket, too. Otherwise systemd goes on listening on the port, and the next client starts the old
server again, before the new binary is in its place. (`systemctl start ironcache` starts both.) With Compose
it is `docker compose stop`: whatever ends in another way, `SHUTDOWN` too, is started again at once.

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

- Both versions are later than 2026.0921.1. Restart the server once to get there from an older one.
- Free memory for the data once more, a quarter on top, and some for the server itself (about 70 MB, more on a large
  machine). The server refuses if its container or systemd unit cannot have that much (`MemoryMax=`), or if the machine
  has less. If others take the memory meanwhile, it ends the new process and goes on. With a `data_dir`, there also has
  to be room on the disk for a second snapshot.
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

A unit of your own needs `NotifyAccess=main` and `RuntimeDirectory=ironcache`, and it should have
`OOMPolicy=continue`: without that systemd stops the server if there was not enough memory for the new process.

**How to do it**

1. Check the new binary: its signature, and `./ironcache check` with the options and the environment of the
   server.
2. Keep a copy of the old binary, and put the new one in its place in one step. (A program that is running
   must not be written to.)

   ```sh
   # If you have to begin again, the old one is not there any more, and its copy has to stay.
   cmp -s ./ironcache /usr/local/bin/ironcache || cp /usr/local/bin/ironcache /usr/local/bin/ironcache.old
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

`ironcache upgrade` cannot do this: it always restarts the server. If the server says that it can be upgraded live
(`live_upgrade_enabled:1` in `INFO server`: it has a `handoff_socket`), the command does nothing, unless you add
`--restart`.

**If it does not work**, the old process goes on as if nothing had happened, and says why:

```
ERROR ironcache: no live upgrade, this process goes on as before why=...
```

For example, there may not be enough memory (`not enough memory for two processes: 30 of 4096 MB are left, and 82 are
needed`), or the new process does not start: then it has said more itself, right before that. Clients have not noticed
anything, except when it was in the last step already: then writes were refused for up to 40 seconds.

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

In a raft-governance cluster (`cluster_mode = raft`) a node is one of these:

- a **primary**: it has slots, and serves their reads and writes;
- a **replica**: it has a copy of everything that one other node has, its primary, and no slots
  of its own. It serves reads on connections that have sent `READONLY`;
- a node **without data**, which only votes.

All nodes agree through Raft on who copies whom. There is no `REPLICAOF`/`SLAVEOF` command, but
there are these two (`crates/ironcache/src/serve_cluster_cmd.rs`):

- `CLUSTER REPLICATE <node-id>` makes the node that gets the command a replica of the other one
  (`build_replicate`). As in Redis, it must have neither slots nor keys.
- `CLUSTER FAILOVER`, sent to a replica with a current copy, gives it all slots of its primary, and nothing
  is lost: the primary lets its clients wait for a moment, until the replica has everything
  (`crates/ironcache/src/replication/hand_over.rs`). From then on the old primary and its other replicas copy from it.

The strategy: **before a primary is stopped, one of its replicas takes its place.** The command
`ironcache upgrade --cluster` does that for all nodes
([Automated](#automated-ironcache-upgrade---cluster)). The same can be done
[by hand](#by-hand-one-node-after-the-other).

### From an older release: all nodes at once

Three things have changed since 2026.0921.1 that keep a cluster from running with an older release
and this one:

- With a `cluster_secret`, a node of theirs and one of this version do not talk to each other.
  They sent the secret itself, and now the nodes only prove that they know it (`docs/TLS.md`).
- They cannot read what a newer node writes into the Raft log when a replica is named or takes
  over.
- A replica gets its copy in another way. So a node of this version cannot copy one of theirs,
  or be copied by it.

So a cluster that has a secret or replicas is not upgraded node by node:

1. Stop the replicas first, so that none of them takes over in the next step. With systemd that is
   `systemctl stop ironcache.socket ironcache.service`: without the first one, the next client starts them again.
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

Without a secret and without replicas, each node can be upgraded like a single one. But the older
nodes do not understand what the ones with this version say (whose log then has the WARN `another node
can't be reached`, because `the other node has closed the connection`). So a node of this version only
leads once most of them have it, and from then on the ones that are left hear nothing new, although they
go on serving their keys. Upgrade all of them one soon after the other, and do not add nodes or move
slots meanwhile.

If the number of nodes is even, upgrade the two in the middle at the same time, for example the second and the
third of four. While exactly half of the nodes have this version, nobody leads the cluster. A node that is
started then is not ready (`/readyz` says `raft: no leader recognized`), and does not serve its keys, before the
next one has this version, too.

If a node comes back without its Raft log, because its `data_dir` was not kept, it has to ask the others how much
they know before it can be ready, and the older ones do not answer. Then go on with the next node all the same.

No node may go back to its older version alone after that. It can't read what the nodes with this version have
written into the Raft log, and cuts it off there without a word. If it is needed for a majority then, the cluster
forgets what was decided since, and a node that still knows it does not follow the others any more
(`docs/RUNBOOK.md`, "The leader contradicts a node"). So:

- Give `ironcache upgrade` the option `--no-rollback`. Otherwise it puts the older version back by itself if the
  node is not ready in time.
- Copy the `data_dir` of each node when it has stopped, and before the new version starts.
- If you have to go back, stop all nodes, and start all of them with the older version and with these copies. What
  clients have written since is not in them.

**Moves of slots have to be complete before that**, whichever way it is done: `CLUSTER SETSLOT <slot> NODE <id>` for each
slot that is on its way (`migrations` in the `/topology` of a node). The older versions send clients on to the new node
of such a slot (`-ASK`), so some of its keys are only there. This version begins every move with a new copy of
what the owner of the slot has, and removes whatever else the new node has in this slot.

Some of what scripts and settings may count on is now as in Redis:

- `INFO replication` says `role:slave` on a replica (before: `role:replica`). `master_link_status:up`
  means that it is connected *and* has everything. The `lag` of a replica is in seconds.
- `min_replicas_max_lag` is in seconds (default 10). It was a number of changes. Whoever has set it
  to thousands of them would now let copies count that are hours old.
- `replica_max_lag` is off by default (0). The default was 256 changes, and with that no replica of a
  busy primary could take over. `repl_backlog_disk_bytes` has no effect any more.
- A key in a slot that no node has is refused with `-CLUSTERDOWN Hash slot not served`. A node without
  a topology in its configuration needs `CLUSTER ADDSLOTS` before it takes any key. A raft node that
  has just been started answers like this until it has heard from the others; `/readyz` waits for that.
- `CLUSTER ADDSLOTS` and `ADDSLOTSRANGE` refuse slots that another node has (`-ERR Slot 5 is already busy`).
  They took them away from it before, and its keys in there could not be reached any more. `CLUSTER SETSLOT`
  refuses an id that no node has. It said `OK` before, and did nothing.
- `CLUSTER SETSLOT <slot> MIGRATING <id>` or `IMPORTING <id>` is enough to move a slot to another node. Those who send
  both can go on doing so. The owner serves all keys of the slot until that node has everything, and there is no `-ASK`
  any more. Then it gives the slot away by itself. `CLUSTER SETSLOT <slot> NODE <id>` waits for that, and moves the slot
  with its keys also if nobody has begun with that before. It gave the slot away at once, and keys that were not there yet
  could not be reached any more.
- `CLUSTER REBALANCE APPLY` begins all moves at once that are needed to divide the slots evenly. It stopped after 128 before,
  so scripts had to send it again and again. They can still do that.
- When a slot has moved, the old node removes its keys. They stayed there before. What is left from moves with an older
  version still does, until the slot comes back.
- A replica refuses `FLUSHALL` and `FLUSHDB` with `-READONLY`, and `WAIT` with an error. While it does not
  have everything yet, it refuses `SAVE` and `BGSAVE` with `-LOADING`.

### Automated: `ironcache upgrade --cluster`

This command gives all nodes of a cluster the new version, one after the other, while clients go
on reading and writing. It runs on any machine that reaches the client ports of all nodes. It asks
them how the cluster is, does the next thing, and asks again:

1. The nodes without slots come first: those without data, and then the replicas. After each one
   it waits until all replicas have a complete copy again.
2. Then a replica takes the place of the first primary that has the old version. So that one is a
   replica now, and is upgraded like the others. It goes on like this until no primary is left.

A node that has slots is never stopped, and no two nodes are down at the same time.

**No write is lost that a client was told is done.** A replica takes over with `CLUSTER FAILOVER`: the
old primary lets its clients wait for a moment until the replica has the last changes, gives it its
place, and sends the clients there (`-MOVED`). If the last changes do not arrive in time, nothing has
changed, and the upgrade stops.

**Every primary needs a replica.** If one has none, the command says so before it changes
anything. Give it one, or run `ironcache upgrade` on this node: then nobody serves its slots for as
long as it takes to restart.

**The inventory** is a file that says how each node is reached. *All* nodes of the cluster belong
in it, also those without data. (The values here are only examples.)

```toml
[[node]]
id             = "1111111111111111111111111111111111111111"  # as in CLUSTER NODES
resp_addr      = "10.0.0.1:6379"          # where it serves clients
user           = "operator"               # if that is not the `default` user
auth           = "PASSWORD"               # the password of this user, if there is one
tls_ca         = "/etc/ironcache/ca.pem"  # if it has `tls = on`, like `--tls-ca` above; a file on this machine
tls_name       = "node-a.example"         # like `--tls-name`, if the certificate is not for the host in `resp_addr`
ssh_target     = "deploy@node-a.example"  # user@host, or an alias that ssh knows
upgrade_source = "--to v1.2.3"            # the arguments for `ironcache upgrade` on this node

[[node]]
id             = "2222222222222222222222222222222222222222"
resp_addr      = "10.0.0.2:6379"
ssh_target     = "deploy@node-b.example"
upgrade_source = "--to v1.2.3"

[[node]]
id             = "3333333333333333333333333333333333333333"
resp_addr      = "10.0.0.3:6379"
ssh_target     = "deploy@node-c.example"
upgrade_source = "--to v1.2.3"
```

What a node does is not in there, because the cluster knows that. The command does nothing if a node
is missing, if there is one too many, or if an address is that of another node. The file may have
passwords, so nobody else should be able to read it.

The `user` needs no more than `+info +cluster|nodes +cluster|failover`. The login for the upgrade of
a single node is another one: it is in `upgrade_source`, such as
`--to v1.2.3 --user operator --auth-file /etc/ironcache/operator`.

**Preview first, then run.** With `--dry-run` the command shows all steps, and changes nothing:

```sh
ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3 --dry-run
# 1. upgrade 3333333333333333333333333333333333333333 (now 1.2.2)
# 2. upgrade 2222222222222222222222222222222222222222 (now 1.2.2)
# 3. wait until 2222222222222222222222222222222222222222 has everything from 1111111111111111111111111111111111111111
# 4. let 2222222222222222222222222222222222222222 take the place of 1111111111111111111111111111111111111111
# 5. wait until 1111111111111111111111111111111111111111 has everything from 2222222222222222222222222222222222222222
# 6. upgrade 1111111111111111111111111111111111111111 (now 1.2.2)
# 7. wait until 1111111111111111111111111111111111111111 has everything from 2222222222222222222222222222222222222222
# Nothing was changed. After 7 steps all nodes would have v1.2.3.

ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3
```

It prints each step when it begins. If something does not work, it says what, and stops. The cluster
goes on. It can also be broken off at any time. In both cases, run the same command again: it sees
how far the nodes are, and goes on from there.

| Flag | Default | Purpose |
|------|---------|---------|
| `--inventory <FILE>` | -- (required) | the file with all nodes |
| `--to <TAG>` | -- (required) | the version that all nodes will have. A node is done when it says this one in `INFO` (`ironcache_version`); a `v` in front does not matter |
| `--dry-run` | off | show the steps, and change nothing |
| `--actuator-command <COMMAND>` | off (ssh) | how a node gets the new version, see below |
| `--max-lag <N>` | `0` | go on only while no replica lacks more changes than this. With `0` it is enough that each of them is connected and has a complete copy |
| `--per-node-timeout <SECS>` | `30` | how long a node may take for an answer |
| `--max-ticks <N>` | `7200` | how many times to look, twice in a second, while there is nothing to do but wait, for example for a complete copy (7200: an hour). Then the upgrade stops |

The flags of the upgrade of [a single server](#the-upgrade) (`--target`, `--unit`, `--auth-file` and
so on) are about the server on this machine. They go into the `upgrade_source` of a node. Those for
the login and for TLS are refused together with `--cluster`.

**How a node gets the new version.** For each node the command runs `ssh <ssh_target> ironcache
upgrade <upgrade_source> --yes`. So everything happens there that is described in
[The upgrade](#the-upgrade): the check of the files, the save, the restart, and the way back if the new
version does not work. If the connection breaks off, or is dead for a minute, the upgrade of that node
goes on there, but this command ends. Run it again a little later. Where nodes are containers, or
something else than ssh installs programs, give it a command of your own:

```sh
ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3 \
  --actuator-command 'docker compose up -d --force-recreate --wait {target}'
```

In each of its words `{id}`, `{target}` and `{source}` stand for the `id`, the `ssh_target` and the
`upgrade_source` of the node. No shell reads the command, so quotes or `&&` mean nothing in it. It must
end without an error only when the node runs with the new version.

### By hand, one node after the other

**1. Look at the cluster.**

```sh
redis-cli CLUSTER INFO        # cluster_state:ok, and cluster_raft_leader:<id>
redis-cli CLUSTER NODES       # who has which slots, and who copies whom
```

With `min_replicas_to_write = 1` a primary refuses writes with `-NOREPLICAS` if no replica has a recent
copy, so a failover can only lose the writes of the last moment. "Recent" means: not older than
`min_replicas_max_lag` seconds (default 10), as in Redis. Whoever wants to be certain about a write can
ask how many replicas have it: `WAIT 1 1000` (`crates/ironcache-config/src/lib.rs` describes the
settings).

**2. Upgrade the nodes without slots**, one after the other, with
[`ironcache upgrade`](#the-upgrade). Nobody notices, because the primaries serve all slots. After each
one wait until it has a complete copy again:

```sh
redis-cli INFO replication | grep -E 'role|master_link_status|master_sync_in_progress'
# role:slave ; master_link_status:up ; master_sync_in_progress:0
```

`master_link_status` is `up` only if the replica is connected and has everything (`replication_info` in
`crates/ironcache-server/src/replication.rs`). On `/metrics` that is `ironcache_replication_link_up`.
`ironcache upgrade` begins with a `SAVE`, and as long as a replica does not have everything, it refuses
that with `-LOADING`: its last snapshot has more than it has itself.

**3. Let a replica take the place of the primary.**

```sh
redis-cli -h <replica> CLUSTER FAILOVER              # has to say OK
redis-cli -h <primary> CLUSTER NODES | grep myself   # is a slave now
```

The primary lets its clients wait until the replica has everything, and then the replica gets its place. Usually that takes
some milliseconds, and the clients go on at the new primary. After an `OK` it has happened, and nothing that was confirmed is
lost.

After an error that begins with `ERR`, everything is as before, and the error says why:

- `You should send CLUSTER FAILOVER to a replica`: this node is a primary.
- `CLUSTER FAILOVER refused: this replica is not in sync: ...`, and then what it has: it is not connected with its primary, or
  has not got everything yet. Wait until it has, as in step 2.
- `CLUSTER FAILOVER refused: the primary does not answer: ...`: the replica can't reach it just now.
- `CLUSTER FAILOVER refused by the primary: ...`: it says itself what is wrong. Mostly the replica did not get the last
  changes within 5 seconds.

The errors for a replica that lacks something, and for a primary that does not answer, name `CLUSTER FAILOVER FORCE`. That is
for a primary that is gone for good (docs/RUNBOOK.md, "A primary is gone, and no replica takes its place"), and not for an
upgrade: whatever the replica lacks is lost with it. `TAKEOVER` is not supported.

An error that begins with `CLUSTERDOWN` means that nobody knows yet whether it has happened. The replica
may still take over a little later, so look at `CLUSTER NODES` before you try again.

**4. Upgrade the old primary.** It is a replica now, and has to get what it lacks from the new one. Wait until it has
done that, as in step 2, and upgrade it. Then go on with the next primary.

### When a primary fails

If a primary says nothing any more for its `failover_timeout_secs` (default 5), a replica that has a complete
copy proposes to take its place, and does it if most of the nodes agree (`crates/ironcache/src/replication/control.rs`).
If there are several, the one with the newest copy goes first (ADR-0044).
What the old primary has confirmed just before, and the replica did not have yet, is lost: see
`min_replicas_to_write` and `WAIT` above. When the old primary is back, it is a replica of the new one.

If the primary itself is well, but cut off from most of the nodes, it stops before that: it answers
`-CLUSTERDOWN The cluster is down` to everything about its keys. So keep more than half of the nodes running at any time,
or the primaries that have replicas stop as well (ADR-0039).

With `replica_max_lag` a replica does not take over if it lacks more changes than that, as far as it
knows from the primary and from its other replicas. This is off by default: on a busy node that many changes are a moment,
and nobody would serve the slots.

If the connection between a replica and its primary had been broken for more than `failover_max_age_secs` (default 60) when
the primary failed, the replica does not take over on its own (ADR-0045). Then somebody has to decide whether its old copy
is better than none (`CLUSTER FAILOVER FORCE`).

For an upgrade a `CLUSTER FAILOVER` is better: nobody waits for the timeout, and nothing is lost.

A primary that is stopped (SIGTERM, SIGINT, `SHUTDOWN`) does that by itself: it gives its place to a replica with a complete
copy before it stops, and tries that for up to `shutdown_failover_timeout_secs` (default 10). So a restart without the steps
above costs nothing either, if such a replica is there. After it, the node is a replica. `SHUTDOWN NOW` stops it as a primary.

### How this is verified

- `an_upgrade_of_a_cluster_loses_nothing` (`crates/ironcache/tests/cluster_processes.rs`) has a real cluster
  of five processes, two primaries among them, and clients that write all the time. All nodes are restarted in the
  way of this command. After that everything has to be there that was confirmed, also on the replicas.
- The tests in `crates/ironcache/src/cluster_upgrade/` have a made-up cluster in which things go wrong: a node does
  not get the new version, or gets a wrong one, the last changes do not arrive, there is no leader, or a
  primary does not hear that another one has taken its place.
- `failover_split_brain_gate` (`crates/ironcache-raft/src/lib_tests.rs`) simulates networks that break and
  heal: nodes that know the same decisions agree on who has which slot, and in the end all of them do.
- The tests in `crates/ironcache-raft-net/src/contact_tests.rs` simulate nodes that are cut off, stand still, hang or
  are started again: whoever serves a slot is its owner by the newest decision that any node has heard of.
- `tests/cluster-upgrade-smoke/` runs the command itself, with containers and two versions. It needs Docker and
  is started by hand.

---

## Kubernetes (Helm) rolling upgrades

A `helm upgrade` that changes `image.tag` triggers a **StatefulSet RollingUpdate**: the
controller deletes and recreates pods one at a time, highest ordinal first, gated by the
readiness probe + `minReadySeconds` (see `deploy/SCALING.md` for why the readiness gate --
NOT the PodDisruptionBudget -- is what paces the roll). What an image bump costs a slot-owner depends
entirely on whether it has an in-sync replica, which gets its place when it is stopped.

**Before you begin, wait until all pods have been ready for `minReadySeconds`**, 15 seconds in the chart. Some
versions of Kubernetes (1.35.0 and 1.37.0, for example) stop all pods that have not at once, and then clients
have to wait until these are back, also with replicas. For a cluster of three pods:

```sh
kubectl wait --for=jsonpath='{.status.availableReplicas}'=3 statefulset/ironcache --timeout=5m
```

### Case A -- without replicas (the default)

The chart's static topology assigns each of the `replicas` nodes a slot range as its **sole
owner, with no replica**: the pods are replicas of the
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
- **Availability: a per-node gap.** Each node's slots are down for its restart window: about
  2 seconds with little data ([measured](../deploy/KUBERNETES.md#what-clients-notice)), and longer
  with more, because all of it is saved and loaded again. The readiness gate + one-at-a-time
  ordinal serialization confine it to one node at a time; size
  `startupProbe.failureThreshold * periodSeconds` and `terminationGracePeriodSeconds` to your
  worst-case reload so a healthy node is not CrashLooped or SIGKILLed mid-save.

This is **safe** (no data loss) but **not zero-downtime** for the slots on the pod being
rolled. For many caches that is acceptable; if it is not, use Case B.

### Case B -- with replicas (`cluster.replicasPerPrimary`)

If the primaries have replicas (see [HA cluster](#ha-cluster-rolling-upgrade)), clients need not wait
for a pod that is replaced. In the chart that takes `replicas: 6` and `cluster.replicasPerPrimary: 1`, for example, or, in a
cluster that is there already, [some commands](../deploy/SCALING.md#replicas-for-a-cluster-that-is-there-already).

**A bare rollout** is enough for that. A primary gives its place to a replica before its pod stops, and nothing is lost.
In our tests no client waited for longer than 0.1 seconds ([measured](../deploy/KUBERNETES.md#what-clients-notice)).
And a new pod that is a replica is not ready before it has copied everything from its primary, so Kubernetes does not stop the
next one earlier. The probes have to be those of the chart: the readiness probe asks for `/readyz`, and the startup probe for
`/readyz?exclude=copy`. If that one asked for `/readyz`, too, Kubernetes would start a pod again that takes longer to copy
than the probe allows.

**`ironcache upgrade --cluster`** also looks before every step whether the other nodes are well, and stops as soon as
something is wrong. It replaces all replicas first, so that every primary changes as rarely as possible, while a rollout goes by
the numbers of the pods. The StatefulSet must not replace pods on its own then:

1. Give it `updateStrategy: {type: OnDelete}`, and then the new image. Nothing happens yet.
2. Run the command in a place from where it reaches all pods and may delete them. In the
   [inventory](#automated-ironcache-upgrade---cluster) the `resp_addr` is the address of a pod, and the
   `ssh_target` its name:

   ```sh
   ironcache upgrade --cluster --inventory cluster.toml --to v1.2.3 \
     --actuator-command 'sh upgrade-pod.sh {target}'
   ```

   with a small `upgrade-pod.sh` like this one:

   ```sh
   set -e
   kubectl delete pod "$1"                                        # returns when it has stopped
   until kubectl get pod "$1" >/dev/null 2>&1; do sleep 1; done   # the StatefulSet makes a new one
   kubectl wait --for=condition=Ready pod "$1" --timeout=15m
   ```

The chart's `preStop` hook only sleeps for a moment, until the Service sends no more clients there. The server
gives its place away after that.

### From 0.1.0

**All pods with 0.1.0 have to stop before they get a later version**, also a single one. Its nodes do not talk to later ones
([all nodes at once](#from-an-older-release-all-nodes-at-once)), so a rollout would never get further than its first pod. And
what it saves when it is stopped [can be incomplete](#from-an-older-release-or-by-hand). As long as there are such pods, the
chart refuses a later image, and changes nothing. For a cluster of three:

```sh
# 1. Every pod saves a last time, and takes no more writes. Their image has no shell, so another pod
#    asks them. Go on only if the last line is "all pods have saved".
kubectl run saver --rm -i --restart=Never --image=redis:7.4 --command -- sh -ec '
  for i in 0 1 2; do
    node="redis-cli -e -h ironcache-$i.ironcache-headless"
    $node CLIENT PAUSE 600000 WRITE
    $node SAVE
    $node CONFIG SET save ""
  done' && echo "all pods have saved"
# 2. Stop them all. The volumes stay. Take snapshots of them now, in case you want to go back.
kubectl scale statefulset ironcache --replicas=0
kubectl wait --for=delete pod --timeout=2m \
  -l app.kubernetes.io/instance=ironcache,app.kubernetes.io/name=ironcache
# 3. Put the new image.tag into your values, and in a cluster also a new clusterSecret.value
#    (openssl rand -hex 32). This starts all pods again.
helm upgrade ironcache <chart-ref> -f values.yaml
```

With `auth.enabled`, the first of these commands needs the password. Put this in front of `--command` (or name your own
Secret there). With `tls.enabled`, write `redis-cli --tls --insecure` in it.

```sh
--env="REDISCLI_AUTH=$(kubectl get secret ironcache-secret -o jsonpath='{.data.requirepass}' | base64 -d)"
```

Do not take only the new chart, and leave the image as it is. That restarts all pods as well, and with 0.1.0 each of them can
lose what was written since its last save.

### Another version of the chart

A new version of the chart restarts a pod only if something in this pod is different. The version itself is only in the labels
of the objects around it.

Kubernetes never lets some parts of a StatefulSet change: the volumes that new pods get, and before 1.33 also how many old
revisions it remembers. The chart looks at the StatefulSet that is there, and leaves these parts as they are. Tools that
render the chart without asking the cluster (Argo CD, `helm template`) can't do that. There, Kubernetes may refuse the new
version (`updates to statefulset spec for fields other than ... are forbidden`, or since 1.37 at the latest
`spec.volumeClaimTemplates: ... field is immutable`). Then delete the StatefulSet once, but not its pods, and apply the new
one. It takes over the pods and the volumes, and clients do not notice:

```sh
kubectl delete statefulset ironcache --cascade=orphan
```

Give `helm upgrade` your own file with values (`-f values.yaml`), or `--reset-then-reuse-values` (Helm 3.14 and later) for those
that the release has already. With `--reuse-values`, whatever is new in the chart has no value, and Helm stops with `nil pointer
evaluating interface {}`.

### RPO knob

`cluster.minReplicasToWrite` (`min_replicas_to_write`) is 0 by default, so writes are accepted
whether or not there are replicas. Without any (Case A) it MUST stay 0 -- `>= 1`
would fail every write `-NOREPLICAS`. Where the owners have replicas (Case B), `>= 1` makes an
owner refuse writes while fewer of them than that have a recent copy, so that a failover can only
lose the writes of the last moment. It does not wait for them: `WAIT` does.

---

## Verify the new version took over

After any upgrade, confirm the NEW binary is the one serving:

1. **Version.** `INFO server` reports `ironcache_version:<real>` (the load-bearing field, the
   same as `ironcache --version`; 0.1.0 and the builds before 2026.0720.9 say `0.0.0` there)
   alongside a fixed `redis_version:7.4.0` compatibility tag (`build_info` in
   `crates/ironcache-observe/src/lib.rs`). Check the REAL one:

   ```sh
   redis-cli INFO server | grep -E 'ironcache_version|redis_version|uptime_in_seconds'
   ```

   `uptime_in_seconds` (and the `ironcache_uptime_seconds` gauge on `/metrics`,
   `render_prometheus` in `crates/ironcache-observe/src/lib.rs`) resetting toward zero
   PROVES a real restart happened, or a live upgrade: there is a new process after both.

2. **Readiness.** `/readyz` returns `200` only once load-on-boot finished for every shard
   AND (in raft mode) a leader is recognized and the node has heard from it which slots it
   has; otherwise `503` with the reason: `not ready: load-on-boot incomplete`, `not ready:
   raft: no leader recognized`, `not ready: raft: the state of the cluster is not known yet`, for
   a primary `not ready: replication: asking the replicas for newer data`, or for a replica
   `not ready: replication: this replica does not have everything from its primary yet`
   (`readiness` in `crates/ironcache/src/metrics_http.rs`). `ironcache upgrade` does not wait for
   the last one. Liveness is `/livez`; both plus
   `/metrics` are served on the ops endpoint (boot log `metrics: serving /metrics, /livez,
   /readyz`).

   ```sh
   curl -fsS http://127.0.0.1:9121/readyz && echo    # OK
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
   replica `master_link_status:up`: it is connected, and has everything.

---

## Rollback

### Automatic (the default)

`ironcache upgrade` is the primary rollback path. Within `--health-timeout` seconds after the
restart there has to be another process than before (`process_id` and `run_id` in `INFO`), which says
in `ironcache_version` that it is the new version, and `/readyz` has to say 200. Then it has to stay
like that for 5 seconds. If any of this does not come true, the command puts the retained `.old`
binary back, restarts the unit, and looks at it in the same way, with no operator action
(`docs/design/UPGRADE.md` "Auto-rollback on any miss"; `--no-rollback` opts OUT). The command itself
writes nothing to the state directory. But if the new version runs, it saves when it is stopped, as at
every stop. So the old one also gets what clients have written in the meantime.

The old version has to start with the configuration as it is now ([check 6](#pre-flight-checks-run-before-every-upgrade)).
If it does not, the command says so, and no server runs.

The time in which the server loads its data (`/readyz` says `not ready: load-on-boot incomplete`) does
not count, up to ten times the `--save-timeout`: it depends on the data, and going back takes as long
once more. If the server ends while it is loading, that time does count.

A new version that runs, but has not loaded what the old one has just saved, is not taken back. That is
an error of its own, see [If data is missing](#if-data-is-missing).

The error says what has become of it. If the server was not restarted at all, because systemd has
refused it, only the file is put back, and the old server goes on with its writes and its save
policy. If the old version runs again after the restart, the unit runs another file than `--target`;
that one is put back as well.

A node of a Raft cluster that comes from an older release must not go back alone. Opt out there:
[From an older release](#from-an-older-release-all-nodes-at-once).

### If data is missing

`ironcache upgrade` knows when the old server has saved, and asks the new one which snapshot it has
loaded. If that is another one, or not all of it, the command ends with an error and leaves the server
as it is. It does not go back by itself: the unit would give the old version the same folder, and a server
that is stopped saves first. Nothing is lost so far.

- `it has found no snapshot in its data_dir`, or it is `older than the last one`: the new server looks
  somewhere else than the old one. Somebody may have changed the unit or the configuration since the old
  one was started, or a volume is not mounted. `systemctl cat ironcache` and the configuration file say
  which `data_dir` it has now. Correct that, and restart the server. What it has got since the upgrade is
  saved in the wrong folder.
- `it could not load all of its snapshot`: its log names the files, and
  [Damaged snapshot](RUNBOOK.md#damaged-snapshot) says what to do with them. If the old version could read
  them, copy the `data_dir` first. Then stop the server without a save (`SHUTDOWN NOSAVE`), and go
  [back by hand](#manual).

At the end of an upgrade the command says how many keys there are, and how many the old server had. Some
less are normal: those whose time was up in the meantime.

### Manual

To go back deliberately, run the upgrade IN REVERSE toward the previous artifact:

```sh
ironcache upgrade --binary /path/to/OLD-ironcache --sha256sums /path/to/SHA256SUMS \
  --allow-same --yes
```

or restore the `ironcache.old` slot beside the target and `systemctl restart ironcache`. That is the last
program that was different: to install the same version once more leaves it as it is.
For a persisted node, the working set reloads from the last committed snapshot.

**From this version to 2026.0921.1 or an older one:** copy the `data_dir` first, when the server is stopped.

- They can load the snapshot of a single server, and of a node without replicas.
- They cannot load that of a primary with replicas or of a replica. They start without any data then, say that they are
  ready, and their next save replaces the snapshot. A cluster has to go back
  [as a whole](#from-an-older-release-all-nodes-at-once), with the copies from before the upgrade.
- They do not start with settings that they do not know ([check 6](#pre-flight-checks-run-before-every-upgrade)).

### Downgrade / snapshot-version mismatch (#530)

A downgrade (or a rollback to a binary older than the one that wrote the on-disk dump) can
hit a snapshot whose FORMAT version this binary does not understand (the manifest has format
`1`, `2` with `snapshot_deltas`, or `3` if the node has replicas or is one). The start finds out
before it loads anything, and logs something like this:

```
ERROR ironcache: THE SNAPSHOT CANNOT BE LOADED AS A WHOLE dir=/var/lib/ironcache problem=a newer
version of IronCache has written it: this version reads formats up to 2, and it has format 3
```

**What the operator sees, and does:**

- **Default (`refuse_empty_start_on_version_mismatch` unset / `false`):** the node boots with an
  EMPTY keyspace. It first puts the newer snapshot into a folder of its own,
  `snapshot-set-aside-<id>` in the data dir, so no save can overwrite it. To get the data back, go
  BACK UP to the newer binary, with the files from the folder in the data dir again
  (`docs/RUNBOOK.md`, "Damaged snapshot"). **A version up to 2026.0921.1 does not put it aside**: its next
  save overwrites it, also the one when it is stopped. So copy the `data_dir` before you go back, or set the
  key below. They know it, too.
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
| `INFO replication` `master_link_status`, `role`, offsets | `push_replication_section` in `crates/ironcache-observe/src/lib.rs`; `replication_info` in `crates/ironcache-server/src/replication.rs` |
| `/metrics` latency histogram (#546) | `render_latency_histogram` in `crates/ironcache-observe/src/lib.rs` |
| `/metrics` hop counters + inbox depth (#556) | `render_prometheus` / `render_inbox_depth` in `crates/ironcache-observe/src/lib.rs` |
| `/metrics` `ironcache_uptime_seconds`, repl gauges (#549) | `render_prometheus` in `crates/ironcache-observe/src/lib.rs` |
| `/readyz` / `/livez` semantics | `readiness` and `ReadyState` in `crates/ironcache/src/metrics_http.rs` |
| `CLUSTER REPLICATE` -> `SetPrimary` + refusals | `try_raft_cluster_mutator` / `build_replicate` in `crates/ironcache/src/serve_cluster_cmd.rs`; `SlotMap::set_primary` in `crates/ironcache-cluster/src/lib.rs`, and `ConfigSm::outcomes` in `crates/ironcache-raft-net/src/config_sm.rs`, where the reply comes from |
| `CLUSTER FAILOVER [FORCE]` -> `FailOver` + refusals | `build_failover` in `crates/ironcache/src/serve_cluster_cmd.rs`; `for_replica` and `take_over` in `crates/ironcache/src/replication/hand_over.rs` |
| A primary that is stopped gives its place away first | `leave_for_good` and `give_place_away` in `crates/ironcache/src/replication/leave.rs` |
| Older releases cannot read the new entries of the Raft log, this one can read theirs | `get_config` in `codec.rs` and `storage.rs`, `ConfigSm::apply` in `config_sm.rs`, all in `crates/ironcache-raft-net/src/` |
| What `ironcache upgrade --cluster` does next, and when it stops | `Cluster::next` in `crates/ironcache/src/cluster_upgrade/plan.rs`; `Roll` in `roll.rs`; `UpgradeError` in `mod.rs` |
| `failover_timeout_secs` (5, at least 4), `replica_max_lag` (0: no limit), `failover_max_age_secs` (60), `min_replicas_to_write` (0), `min_replicas_max_lag` (10, in seconds), `shutdown_failover_timeout_secs` (10) | `Config` fields + `DEFAULT_FAILOVER_TIMEOUT_SECS` / `DEFAULT_REPLICA_MAX_LAG` / `DEFAULT_MIN_REPLICAS_MAX_LAG` in `crates/ironcache-config/src/lib.rs` |
| #530 error text | `Problem::TooNew` and `Checked::log` in `crates/ironcache-persist/src/check.rs` |
| #530 fail-closed at boot | `BootSnapshot::choose` in `crates/ironcache/src/boot_snapshot.rs` |
| #530 `refuse_empty_start_on_version_mismatch` key | `Config::refuse_empty_start_on_version_mismatch` in `crates/ironcache-config/src/lib.rs` |
| After going back, the old version also has what clients have written since the upgrade | `what_was_written_stays_if_the_new_version_is_taken_back` in `crates/ironcache/tests/upgrade.rs`; with the newest release: `scripts/ci/mixed-version-compat.sh` |
| Versions of the snapshot format | `MANIFEST_VERSION_BASE` / `MANIFEST_VERSION_DELTA` / `MANIFEST_VERSION_ORIGIN` in `crates/ironcache-persist/src/format.rs`; `VERSION` / `VERSION_WITH_LONG_RECORDS` in `crates/ironcache-persist/src/data.rs` |
| `cluster_mode`, `data_dir`, `handoff_socket`, save points | `Config::cluster_mode` / `Config::data_dir` / `Config::handoff_socket` in `crates/ironcache-config/src/lib.rs` |

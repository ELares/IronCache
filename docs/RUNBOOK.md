# IronCache operator runbook (symptom to action)

This is the 3am on-call guide: a symptom-to-action index of every operator-visible
error string, log line, and probe state IronCache can emit, each with what it means,
what to check, and how to resolve it. It is a companion to `DEPLOY.md` (how to deploy)
and `docs/design/` (why the system behaves this way).

Everything here is verified against the source; the leading wire tokens (`-NOAUTH`,
`-OOM`, `-MOVED`, ...) and the field/metric names are part of the contract, not
paraphrases. Where a signal is planned but not yet emitted, it says so explicitly.

## How to use this document

1. If you have a **client-facing error string** (starts with `-`), jump to
   [Client-facing wire errors](#client-facing-wire-errors).
2. If you have a **log line** (from stderr / the orchestrator log), jump to
   [Boot and runtime log lines](#boot-and-runtime-log-lines).
3. If a **probe** is failing (`/livez`, `/readyz`), jump to
   [Probe states](#probe-states).
4. If you have a **symptom** (slow, OOM, refused connections, hung stop), jump to
   [Common scenarios](#common-scenarios).
5. The tools you will reach for are in
   [Diagnostic commands](#diagnostic-commands) and [Key metrics](#key-metrics-to-watch).

Conventions: an arrow `->` means "results in"; `--` is a plain separator. Wire error
lines are shown exactly as the server sends them (without the trailing `\r\n`).

---

## First 60 seconds

```
# Is the process alive, and has it finished loading?
curl -s localhost:9121/livez     # 200 "OK" = process up; 503 "starting" = still booting
curl -s localhost:9121/readyz    # 200 "OK" = serving; 503 "not ready: <reason>"

# Is it answering RESP at all?
redis-cli -h <host> -p 6379 PING          # -> PONG

# One-shot health snapshot (no auth needed for these read fields):
redis-cli ... INFO server clients memory persistence stats replication

# What is it doing right now?
redis-cli ... INFO stats | grep instantaneous_ops_per_sec
redis-cli ... SLOWLOG GET 10
redis-cli ... CLIENT LIST
```

The ops HTTP endpoint (`/livez`, `/readyz`, `/metrics`) is ON by default at
`127.0.0.1:9091` (since #555); override the bind with `--metrics-addr <ip:port>` or
disable it with `--metrics-addr off` (see `DEPLOY.md` section 7). The RESP
introspection commands (`INFO`, `SLOWLOG`, `CLIENT`, ...) work regardless.

Where there is no `redis-cli`, as in the image of the server, `ironcache cli` sends the same
commands and prints the same answers: `kubectl exec POD -c ironcache -- ironcache cli SLOWLOG GET 10`.
It logs in with the password of its container. (In version 0.1.0 it can only ask whether the
server answers.)

---

## Probe states

The ops HTTP endpoint (default `127.0.0.1:9091`, set by `--metrics-addr`) serves
three fixed routes. Semantics are in `crates/ironcache/src/metrics_http.rs`.

| Route | Code + body | Meaning |
|-------|-------------|---------|
| `GET /livez` | `200` `OK` | Process is up and serving, with all its shards. Set once at end of boot; never flips back. |
| `GET /livez` | `503` `starting` | Process is still booting (has not reached "ready" in `main`). |
| `GET /readyz` | `200` `OK` | Load-on-boot is complete for EVERY shard AND (raft mode) a leader is recognized, the node knows the state of the cluster, a new cluster has its slots, and a replica has a complete copy of its primary. |
| `GET /readyz` | `503` `not ready: load-on-boot incomplete` | At least one shard has not finished restoring its snapshot. |
| `GET /readyz` | `503` `not ready: raft: no leader recognized` | Raft mode: the node has not yet joined a formed cluster / an election is unresolved. |
| `GET /readyz` | `503` `not ready: raft: no contact with the majority of the cluster` | Raft mode: it still knows of a leader, but has heard from nobody for seconds. Mostly the disk with the cluster's log is full: see [below](#full-disk-save-failure). |
| `GET /readyz` | `503` `not ready: raft: the state of the cluster is not known yet` | Raft mode: there is a leader, but this node has not heard from it yet which slots it has. Until then it refuses every key. This only takes a moment after a start. |
| `GET /readyz` | `503` `not ready: raft: the new cluster has no slots yet` | Raft mode, when a cluster starts for the first time: it has a leader, which is about to give the nodes the slots that the configuration names. |
| `GET /readyz` | `503` `not ready: replication: asking the replicas for newer data` | Raft mode: this primary was started again, and one of its replicas may have more than it has loaded. It refuses every key until that is clear. This only takes a moment if all its replicas answer. If one does not, it takes `failover_timeout_secs`, but 10 seconds at most. |
| `GET /readyz` | `503` `not ready: replication: this replica does not have everything from its primary yet` | Raft mode: until then it can neither serve anybody nor take the place of its primary. See [below](#a-readyz-stuck-at-not-ready-replication-this-replica-does-not-have-everything-from-its-primary-yet). |
| `GET /readyz?exclude=copy` | as above | The same without the last one: whether the server has started. This is for a **startup** probe, and `ironcache upgrade` asks for it. |
| `GET /metrics` | `200` | Prometheus exposition (see [Key metrics](#key-metrics-to-watch)). |
| `GET /topology` | `200` (JSON) | Structured membership/slots/epoch/raft state (read-only). |

`/livez` is the Kubernetes **liveness** probe. It tells whether the process is there, and
nothing about how fast it answers: a shard that is busy with one long command is no reason
to restart the node and lose what is in memory. `/readyz` is the **readiness** probe (hold
traffic + the rolling update until genuinely ready).

### A `/readyz` stuck at `not ready: load-on-boot incomplete`

Readiness AND-reduces a per-shard countdown: it flips to ready only when every shard's
`load_shard_on_boot` has returned (`ReadyState` in `metrics_http.rs`). A stuck readiness
means a shard has not finished restoring its on-disk snapshot.

- Check: `du -h <data_dir>/dump-shard-*.icss` -- a large snapshot legitimately takes
  time to load; readiness deliberately holds traffic so you never serve an empty or
  partial keyspace. Whoever connects without asking for it has to wait as well.
- Check stderr for the version-mismatch error (below): a snapshot this binary cannot
  read is discarded, and depending on config either logged or refused (fail-closed).
- With persistence OFF every shard's load is an immediate no-op, so readiness should
  flip almost instantly.

### A `/readyz` stuck at `not ready: raft: no leader recognized`

Only in raft-governance mode. Evaluated live from the raft handle at scrape time, so it
reflects the CURRENT leader state (a node can lose its leader after boot). See
[Lost raft quorum](#lost-raft-quorum-no-leader). If the node is new, or has lost its disk, see
[A node with nothing in its log waits](#a-node-with-nothing-in-its-log-waits).

### A `/readyz` stuck at `not ready: replication: this replica does not have everything from its primary yet`

A replica copies everything from scratch if it is new, has crashed, or was away from its primary for more than five minutes. How
long that takes depends on the data and on the network. Otherwise it mostly goes on with what it has: after a failover, and
after a restart, whichever of the two nodes that was. That only takes a second or two.

- Check `INFO replication` on the replica. `master_link_status:down` with `master_sync_in_progress:1` means that it is
  copying. With `0` it has no connection with its primary: look whether that one is up, and whether the replication port
  (client port + 20000) can be reached. The log says why it does not work ([Replication](#replication-cratesironcachesrcreplication)).
- A rolling update stands still until the replica is ready. That is on purpose: if the primary were stopped now, nobody
  could take its place. If the primary is gone for good, a replica with an incomplete copy never gets ready by itself. Then
  somebody has to decide, see [A primary is gone](#a-primary-is-gone-and-no-replica-takes-its-place).
- If a replica is started again and again while it copies, its **startup** probe asks for `/readyz`. It has to ask for
  `/readyz?exclude=copy`.

---

## Key metrics to watch

Two independent surfaces expose the same underlying counters: the Prometheus `/metrics`
endpoint and the RESP `INFO` command. Names below are verified in
`crates/ironcache-observe/src/lib.rs`.

### Prometheus `/metrics`

Node-wide series (from `render_prometheus`):

| Metric | Type | Watch for |
|--------|------|-----------|
| `ironcache_command_duration_seconds_bucket{le="..."}` / `_count` / `_sum` | histogram | Command latency (the p99 source, #546). |
| `ironcache_commands_processed_total` | counter | Throughput (rate = ops/sec), without what was refused. |
| `ironcache_connections_received_total` | counter | Connection churn. |
| `ironcache_connected_clients` | gauge | Live connection count (vs `maxclients`). |
| `ironcache_keyspace_hits_total` / `ironcache_keyspace_misses_total` | counter | Hit ratio. |
| `ironcache_expired_keys_total` | counter | TTL reclamation rate. |
| `ironcache_evicted_keys_total` | counter | maxmemory eviction rate (an eviction storm shows here). |
| `ironcache_error_replies_total` | counter | Errors that clients were sent; `INFO errorstats` shows which. |
| `ironcache_keyspace_keys` | gauge | Total live keys. |
| `ironcache_used_memory_bytes` / `ironcache_used_memory_rss_bytes` | gauge | Memory + RSS. |
| `ironcache_maxmemory_bytes` | gauge | The effective ceiling. |
| `ironcache_persistence_last_save_unixtime` | gauge | Last successful save (staleness). |
| `ironcache_persistence_last_save_ok` | gauge | `0`: [the last save has failed](#full-disk-save-failure). |
| `ironcache_persistence_rdb_changes_since_save` | gauge | Dirty keys since last save (RPO exposure). |
| `ironcache_persistence_snapshots_set_aside` | gauge | Above 0: [a damaged snapshot](#damaged-snapshot) is kept in the data dir. |
| `ironcache_uptime_seconds` | gauge | Process uptime (a reset proves a real restart). |
| `ironcache_shards` | gauge | Configured shard count. |
| `ironcache_raft_is_leader` / `ironcache_raft_current_term` / `ironcache_raft_commit_index` / `ironcache_raft_voters` | gauge | Raft state (raft mode only). |

Per-shard detail (from `render_prometheus_shards`, #362) carries a `{shard="i"}` label
on the same names with an `ironcache_shard_` prefix, e.g.
`ironcache_shard_commands_processed_total{shard="0"}`,
`ironcache_shard_connected_clients{shard="0"}`,
`ironcache_shard_evicted_keys_total{shard="0"}`. This is how you find a **hot shard**
(one shard's counters far above the others).

Per-shard latency histogram: `ironcache_shard_command_duration_seconds_bucket{shard="i",le="..."}`.

**p99 query** (Prometheus): the histogram buckets are in seconds
(`0.000025 .. 10, +Inf`), so:

```
histogram_quantile(0.99, sum(rate(ironcache_command_duration_seconds_bucket[5m])) by (le))
```

Note: replication is exported both ways. `/metrics` carries `ironcache_replication_link_up`
(on a replica: 1 = it is connected with its primary, and has everything) and
`ironcache_replication_lag_offset` (how many changes a replica lacks); `INFO replication` (below) has
the same in RESP form.

### `INFO` sections (RESP)

Request specific sections: `INFO server clients memory persistence stats replication`. All figures are
about the whole node, whichever connection asks.
Load-bearing fields per section:

- `# Server`: `redis_version:7.4.0` (compatibility tag), `ironcache_version:<real>`,
  `redis_mode:standalone`, `process_id`, `run_id`, `tcp_port`, `uptime_in_seconds`,
  `io_threads_active` (= shard count), `live_upgrade_enabled` (1 if it has a `handoff_socket`,
  and can be upgraded [without a restart](UPGRADE.md#live-upgrade-sigusr1)).
- `# Clients`: `connected_clients`, `maxclients`, `blocked_clients` (how many wait in a
  BLPOP, BLMOVE, WAIT or the like, on all shards), `tracking_clients` (with
  `CLIENT TRACKING`), `cluster_connections:0`.
  Connection saturation = `connected_clients` near `maxclients`.
- `# Memory`: `used_memory`, `used_memory_human`, `used_memory_rss`, `maxmemory`,
  `maxmemory_policy`, `mem_fragmentation_ratio` (RSS/used), `mem_allocator`.
  `maxmemory` limits `used_memory`, which is what the process has allocated. The RSS
  is larger: with 64 MB in use we have seen 68 to 95 MB. A save needs more on top.
  After a `FLUSHALL`, or when something very large was deleted, both fall bit by bit: the
  shards free it between their commands ([KEYSPACE.md](design/KEYSPACE.md)). When less
  than 32 MB become free in a shard, the RSS follows some seconds later.
- `# Persistence`: `loading:0` (always 0: nobody gets an answer before all data is
  loaded, whoever connects has to wait for that), `rdb_changes_since_last_save`,
  `rdb_bgsave_in_progress` (`1` while any save runs), `rdb_last_save_time`, `aof_enabled:0`
  (snapshots only, no AOF), `persistence_enabled`, `save` (the active policy
  `"<secs> <changes>"`, empty when off), `rdb_last_bgsave_status:ok|err` (the explicit
  last-save outcome, added in #549).
  A failed save flips it to `err`; corroborate with `rdb_last_save_time` staleness and the
  log lines below. `snapshot_load_status:ok|incomplete` says whether this start could load the
  whole snapshot, `snapshots_set_aside` how many [damaged ones](#damaged-snapshot) are kept.
- `# Stats`: `total_connections_received`, `total_commands_processed`,
  `instantaneous_ops_per_sec` (coarse ops/sec), `rejected_connections` (refused by the
  `maxclients` gate), `client_output_buffer_limit_disconnections` (cut off, because they did
  not read), `expired_keys`, `evicted_keys`, `keyspace_hits`, `keyspace_misses`,
  `total_error_replies`, `tracking_total_keys`, `tracking_total_items`, `tracking_total_prefixes`.
  When `tracking_total_keys` is at `tracking-table-max-keys`, clients are told to drop copies that
  are still good.
- `# Replication`, with the fields of Redis. On a primary: `role:master`, `connected_slaves`, and one line
  `slaveN:ip=..,port=..,state=..,offset=..,lag=..` per replica. `state` is `online` when the replica has a
  complete copy (`send_bulk` before that), and `lag` is the age of its copy in seconds.
  `master_repl_offset` counts the changes of all shards; the `offset` of a replica is the same if it
  lacks nothing. `min_slaves_good_slaves` is there with `min-replicas-to-write`.
  On a replica: `role:slave`, `master_host`, `master_port`, `master_link_status` (`up`: it is connected, and
  has everything), `master_sync_in_progress` (`1` during the first copy), `master_last_io_seconds_ago`,
  `slave_repl_offset`, `slave_read_only:1`.
- `# Errorstats`: `errorstat_<CODE>:count=<n>` for each kind of error that clients were sent, such as
  `WRONGTYPE`, `OOM` or `NOPERM`; `ERR` is all that has no kind of its own.
- `# Keyspace`: `dbN:keys=<n>,expires=<m>,avg_ttl=<ms>` per non-empty DB: its keys, how many of them
  have a TTL, and how long those have left on average, in milliseconds.

---

## Diagnostic commands

Every command below is verified present in the dispatch table
(`crates/ironcache-server/src/dispatch.rs`, `cmd_config.rs`, `cmd_introspect.rs`,
`cmd_cluster.rs`, `cmd_acl.rs`).

### CLIENT
`CLIENT ID | INFO | LIST [TYPE type | ID id ...] | KILL <ip:port> | KILL <ID id | ADDR addr |
LADDR addr | USER user | TYPE type | MAXAGE seconds | SKIPME yes/no> ... | UNBLOCK <id>
[TIMEOUT|ERROR] | PAUSE <ms> [WRITE|ALL] | UNPAUSE | REPLY <ON|OFF|SKIP> | GETNAME | SETNAME <name>
| SETINFO <LIB-NAME|LIB-VER> <value> | NO-EVICT <ON|OFF> | NO-TOUCH <ON|OFF> | TRACKING ... |
TRACKINGINFO | GETREDIR | CACHING <YES|NO> | HELP`.

`CLIENT LIST` shows all clients of the node, one per line, with the fields that Redis 7.4 has
(what they mean here: [ADMIN_COMMANDS.md](design/ADMIN_COMMANDS.md)). To find a noisy or stuck
one, look at
- `addr=`, `name=`, `user=`, `lib-name=`: who it is;
- `age=` and `idle=`: for how many seconds it has been connected, and has done nothing;
- `cmd=`: its last command. With a `b` in `flags=` it is waiting in that one, or a `CLIENT
  PAUSE` holds it up;
- `obl=`: bytes that are being sent to it. If this does not go down, the client does not read;
- `oll=` and `omem=`: how many messages wait for it, because it listens to channels, and how much
  memory they take;
- `tot-mem=`: the memory that its connection takes, with those messages.

`CLIENT KILL ID <id>` (or `ADDR <ip:port>`) drops it at once, whatever it is doing. All options
that are given have to fit, so `CLIENT KILL USER worker MAXAGE 3600` closes the connections of
that user that are at least an hour old. `CLIENT UNBLOCK <id>` only ends its wait in a blocking
command.
`CLIENT PAUSE <ms> WRITE` holds writes node-wide (this is what `ironcache upgrade` uses
for a lossless swap); `CLIENT UNPAUSE` releases early.

### INFO
`INFO [section ...]` -- sections above. `INFO all` (or an explicit `commandstats`) adds
`# Commandstats`, with a line for each command and each subcommand (`cmdstat_config|get`) that was
sent. Together with `# Errorstats` that pinpoints WHICH command or WHICH error is spiking:
- `calls`, `usec`: how often it ran, and how long that took;
- `failed_calls`: how many of those calls were answered with an error (`WRONGTYPE`, a syntax error);
- `rejected_calls`: how often it was refused before it ran, which is not among the calls. It had the
  wrong number of words, the user has no right to it, the memory is full, the key is on another node.

A command in a transaction counts when it runs, with its own time and its own error, and not at all if it
never does, because of a `DISCARD` or an `EXEC` that gives up. `cmdstat_exec` has the time of the whole
transaction. A command that waits, like `BLPOP`, counts as soon as it begins to, without the time that it
waits. One that does not exist only shows up in `# Errorstats`.

### MEMORY
`MEMORY USAGE <key> [SAMPLES n]` (what the key and its value count towards `maxmemory` in
bytes, nil if absent; `SAMPLES` is accepted and has no effect),
`MEMORY DOCTOR` (human-readable assessment), `MEMORY STATS` (what the whole process takes:
`total.allocated` and `allocator.allocated`, which are the same here, `allocator.resident`,
`fragmentation` and `fragmentation.bytes`). The limit and the policy are in `INFO memory`.

### SLOWLOG
`SLOWLOG GET [count]` (default 10; entry shape
`[id, unix_time, micros, [args...], client_addr, client_name]`), `SLOWLOG LEN`,
`SLOWLOG RESET`. Defaults: `slowlog-log-slower-than` = 10000 us (10 ms),
`slowlog-max-len` = 128 (`crates/ironcache-observe/src/ops.rs`). `-1` disables it, `0`
logs every command that runs. This is the first stop for a p99 spike with a specific slow command.

Of a transaction it has the commands that were slow, and not the `EXEC`, as in Redis. A transaction can take
long although none of them does, because it has very many, or has to wait for the keys of another one. That
shows in `LATENCY HISTORY command` and in the `usec` of `cmdstat_exec`.

### LATENCY
`LATENCY LATEST` (`[event, unix_secs, latest_ms, max_ms]`), `LATENCY HISTORY <event>`,
`LATENCY RESET [event ...]`, `LATENCY DOCTOR`. Tracked event: `command`. Latency
monitoring is ON by default in IronCache (a deliberate divergence from Redis).

### CONFIG
`CONFIG GET <pattern> [pattern...]`, `CONFIG SET <param> <value> [param value...]`,
`CONFIG RESETSTAT` (zero the `# Stats`/`# Clients` since-boot counters),
`CONFIG REWRITE` (returns `-ERR The server is running without a config file` today).
Live-tunable params include `maxmemory`, `maxmemory-policy`, `maxclients`, `timeout`,
`slowlog-log-slower-than`, `slowlog-max-len`, `save`, `requirepass`,
`notify-keyspace-events`, `proto-max-bulk-len`, `tcp-keepalive`, `tracking-table-max-keys`.
Restart-required params (`bind`, `port`, `databases`, `shards`) reject a runtime `CONFIG SET` with
`-ERR CONFIG SET failed (possibly related to argument '<param>') - can't set immutable config`.

### DEBUG
`DEBUG OBJECT <key>` (encoding + serialized length), `DEBUG SLEEP <seconds>` (blocks the
owning shard -- use with care), `DEBUG SET-ACTIVE-EXPIRE <0|1>`,
`DEBUG STRINGMATCH-LEN <pattern> <string>`, `DEBUG JMAP` / `DEBUG QUICKLIST-PACKED-THRESHOLD`
(no-ops).

### Persistence + lifecycle
`SAVE` (a snapshot; it answers when everything is on the disk, and the other clients go on
meanwhile), `BGSAVE` (the same, but it answers at once), `LASTSAVE` (unix time of the
last successful save -- an upgrade watches this advance), `DBSIZE`, `SHUTDOWN [SAVE|NOSAVE]`.
`SAVE` and `BGSAVE` are an error without a `data_dir` and while another save runs.
`SHUTDOWN` with no modifier saves iff a `data_dir` is configured (see
[Hung or slow shutdown](#hung-or-slow-graceful-shutdown) and `docs/design/SHUTDOWN.md`).

### CLUSTER / ACL
`CLUSTER INFO | MYID | SLOTS | SHARDS | NODES | KEYSLOT <key> | COUNTKEYSINSLOT <slot>`
(read/introspection). Mutators require cluster mode (see the cluster errors below). In raft mode, `CLUSTER NODES` says
`fail` of a node that has been down for more than three seconds, whichever node is asked. If it says `fail?` of all others, the
asked node itself has no connection with the leader.
`ACL WHOAMI | LIST | USERS | CAT | GETUSER <name> | GENPASS`. `ACL WHOAMI` confirms which
user a connection authenticated as.

### `ironcache check` (preflight, the nginx `-t` analogue)
`ironcache check [--config ...]` resolves + validates the effective config WITHOUT
binding a port and prints it: `bind`, `shards`, `runtime`, `databases`, `persist-cpu`
(the #589 save-thread pin; `off (no pin)` by default), `maxmemory`,
`policy`, `requirepass` (set/unset), `tls`, and the live `allocator` line. A malformed
`maxmemory`, a bad `maxmemory-policy`, an unresolvable overlay, or a certificate that is no
good for `tls` or `cluster_tls` fails here with a clear error instead of at boot
(`crates/ironcache/src/main.rs` `cmd_check`). Run it before every deploy and after every
config edit. `ironcache config` prints the same resolved config in TOML form.

---

## Client-facing wire errors

These are the `-<TOKEN> <message>` lines the server sends a client. Clients switch on the
leading token, so the spelling is fixed. The catalog lives in
`crates/ironcache-protocol/src/error.rs`; the operator-relevant ones are indexed here.
(Per-command argument/syntax errors -- `-ERR syntax error`, `-WRONGTYPE ...`,
`-ERR value is not an integer or out of range`, the ZSET/BITMAP/EXPIRE option errors, etc.
-- are application bugs on the client side, not node-health signals, and are omitted.)

### Authentication and permissions

| Wire line | Means | Check / fix |
|-----------|-------|-------------|
| `-NOAUTH Authentication required.` | The connection ran a command before `AUTH` and `requirepass`/ACL is set. | Client is not authenticating. Confirm the client is configured with the password; `ACL WHOAMI` on a working connection. A NOAUTH LOOP (every command fails) means the client library is not sending `AUTH`/`HELLO AUTH` -- see [NOAUTH loop](#noauth-loop). |
| `-WRONGPASS invalid username-password pair or user is disabled.` | Wrong password, unknown user, or a disabled ACL user. | Verify the secret; `ACL LIST` / `ACL GETUSER <name>` to confirm the user exists and is `on`. |
| `-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?` | Client sent `AUTH` but the node has NO password configured. | Either the client is pointed at the wrong node, or `requirepass` was expected but not set. `CONFIG GET requirepass`. |
| `-NOPERM User <user> has no permissions to run the '<cmd>' command` | ACL denies the command for this user. | `ACL GETUSER <user>` and widen the command rules if intended. |
| `-NOPERM No permissions to access a key` / `-NOPERM No permissions to access a channel` | ACL key/channel pattern denies this key/channel. | `ACL GETUSER <user>`; adjust `~pattern` / `&pattern`. |

### Capacity and admission

| Wire line | Means | Check / fix |
|-----------|-------|-------------|
| `-OOM command not allowed when used memory > 'maxmemory'.` | A write was refused at the memory ceiling, because the policy may not evict anything: it is `noeviction`, or it is a `volatile-*` policy and no key has a TTL. | See [OOM / eviction storm](#oom--eviction-storm). `INFO memory` (`used_memory` vs `maxmemory`), `INFO stats` (`evicted_keys`). Raise `maxmemory` or change `maxmemory-policy`. |
| `-ERR max number of clients reached` | The `maxclients` connection ceiling is full; the new connection is rejected and closed (`crates/ironcache/src/serve.rs`). | See [Connection exhaustion](#connection-exhaustion). `INFO clients` (`connected_clients` vs `maxclients`), `INFO stats` (`rejected_connections`). `CLIENT LIST` to find leaked connections; raise `maxclients` (mind the fd budget). |

### Cluster and replication (raft / multi-node modes)

| Wire line | Means | Check / fix |
|-----------|-------|-------------|
| `-MOVED <slot> <ip:port>` | The key's slot is permanently owned by another node; the client should refresh its slot map and retry at the address. | Normal in cluster mode. A MOVED STORM (constant redirects) means a stale client slot cache or an unstable map -- see [Cluster MOVED storm](#cluster-moved-storm). |
| `-ASK <slot> <ip:port>` | Only in a cluster without Raft (`cluster_mode = "static"`), where an operator moves the keys of a slot by hand: the key is at the other node already. The client sends `ASKING`, and then the command once to that node. With Raft, the owner of a slot has all its keys until it has moved. | Expected until all keys are there and `CLUSTER SETSLOT <slot> NODE <id>` was sent to all nodes. |
| `-TRYAGAIN Multiple keys request during rehashing of slot` | As with `-ASK`, only without Raft: one node has some of the keys, and the other node the rest. | The client tries again until all of them are in one place. |
| `-CROSSSLOT Keys in request don't hash to the same slot` | A multi-key command's keys do not all hash to one slot (cluster mode). | Application must group keys with hash tags `{...}` so multi-key ops stay in one slot. |
| `-CLUSTERDOWN Hash slot not served` | The addressed slot has no owner, as far as this node knows. | From one node only (raft mode): it has just started, or cannot reach the others; look at its `/readyz`. From all nodes: the slot map has a gap, see `CLUSTER SLOTS` / `CLUSTER INFO`; `CLUSTER ADDSLOTS` gives the slots to a node. |
| `-CLUSTERDOWN NOTLEADER <message>` | Raft mode: a change of the cluster was not confirmed. Nobody has led the cluster for 3 seconds, or the leader was lost just now. | It may have been made all the same, so look at `CLUSTER NODES` before you send it again. If it goes on, see [Lost raft quorum](#lost-raft-quorum-no-leader). |
| `-NOREPLICAS Not enough good replicas to write.` | Fewer replicas than `min-replicas-to-write` have a recent copy. | `INFO replication`: `connected_slaves`, and `state` and `lag` of each. A replica is away, has not copied everything yet, or its copy is older than `min-replicas-max-lag` seconds; recover it or relax the guard. |
| `-LOADING server is loading the dataset in memory` | To `SCAN`, `KEYS`, `DBSIZE`, `RANDOMKEY`, `SAVE` or `BGSAVE`: this replica is copying its primary, and has only a part of the keys so far. To a write: the server is about to stop, and saves its data. | Try it again when `INFO replication` says `master_link_status:up`, or ask the primary. A `SCAN` goes on with the same cursor. |
| `-READONLY You can't write against a read only replica.` | A command for the whole database, such as `FLUSHALL`, was sent to a replica. | Send it to the primary (`INFO replication`, `master_host`). |
| `-ERR CLUSTER FAILOVER refused: this replica is not in sync: <what it has>. ...` | A replica that lacks something does not take the place of its primary, since that would be lost. | Wait for `master_link_status:up` in its `INFO replication`. If the primary is gone, see [A primary is gone, and no replica takes its place](#a-primary-is-gone-and-no-replica-takes-its-place). |
| `-ERR CLUSTER FAILOVER refused: the primary does not answer: <why>. ...` | Only the primary can see to it that nothing is lost, and the replica can't reach it (port + 20000). | If it is there, look at the network between the two, and at the log of the replica. If it is gone, see [A primary is gone, and no replica takes its place](#a-primary-is-gone-and-no-replica-takes-its-place). |
| `-ERR CLUSTER FAILOVER refused by the primary: <why>` | The primary keeps its place, and goes on as before. The reason is in its log, too. | `the replica has not caught up within 5s`: it is too slow for what clients write, or takes nothing at the moment. Try again later. `the replica has no contact with the majority of the cluster`: it reaches the primary, but not the leader, so it would not hear that it has the place. Look at its connections with the others (cluster bus, port + 10000). The other reasons say what to wait for. |
| `-CLUSTERDOWN The primary was asked to hand over, but it is not certain yet what has come of that. ...` | The connection with the primary broke at that moment, or the nodes have not agreed yet. | The replica may still get the place, so look at `CLUSTER NODES` before you try again. |
| `-CLUSTERDOWN Hash slot <slot> is still on its way to node <id>, ...` | `CLUSTER SETSLOT <slot> NODE <id>` waits for 10 seconds until the slot is there with all its keys. | It goes on without the command, so look at `CLUSTER NODES` later. If the slot does not arrive, see [Slots do not arrive at their new node](#slots-do-not-arrive-at-their-new-node). |
| `-ERR This instance has cluster support disabled` | A CLUSTER mutator (MEET/ADDSLOTS/SETSLOT/...) was run on a `cluster-enabled no` node. | Expected on a standalone node; the CLUSTER introspection verbs still work. |

### Internal degradation

| Wire line | Means | Check / fix |
|-----------|-------|-------------|
| `-ERR cross-shard target unavailable` | The shard that owns the key has stopped already, because the server is shutting down (`crates/ironcache/src/coordinator.rs`). Outside of that it cannot happen: a panic ends the whole process. | Connect again after the restart. |
| `-ERR nothing was saved: this server has no data_dir, so persistence is off` | `SAVE` or `BGSAVE` on a server that has nowhere to save to. | Set `data_dir` if the data has to survive a restart. |
| `-ERR Background save already in progress` | `SAVE` or `BGSAVE` while another save runs, maybe that of the save policy. It may have begun before your last writes. | Send it again when `INFO persistence` says `rdb_bgsave_in_progress:0`. |
| `-EXECABORT Transaction discarded because of previous errors.` | A queued command inside `MULTI` errored, so `EXEC` applied nothing. | Client-side; the reply to that command says what was wrong with it. |
| `-EXECABORT Transaction discarded because of: <error>` | Every command was queued, but at `EXEC` the server could not take them (`NOREPLICAS`, `LOADING`, a shard that is shutting down). Nothing was applied. | See the row of the error it names. The client can send the transaction again. |
| `-NOPROTO unsupported protocol version` | `HELLO <n>` asked for a protocol version the server does not support. | Client should request RESP2 or RESP3 only. |

---

## Boot and runtime log lines

IronCache logs to STDERR (orchestrator-friendly), filtered by `--log-level`
(`error`/`warn`/`info`/`debug`/`trace`). The operator-critical `warn!`/`error!` sites are
indexed below with the file that emits them. Message text is verbatim.

### Boot facts (info)
- `ironcache: binding` with `version`, `bind`, `port`, `shards` (`main.rs`).
- `ironcache: loading the snapshot; whoever connects waits until that is done` with `dir` and
  `keys` (`boot_snapshot.rs`). Clients can connect, but they get no answer yet, and `/readyz`
  is 503.
- `ironcache: there is no snapshot here, so this server starts empty` with `dir`. That is right
  for a new server. If there should be one, look whether the volume of the `data_dir` is mounted:
  what clients write from now on is saved in the wrong place. (With `RequiresMountsFor=` in its unit the
  server does not start then, see DEPLOY.md.)
- `ironcache: ready (PING -> +PONG). Ctrl-C to stop.` -- everything is loaded, and clients are
  served.
- `metrics: serving /metrics, /livez, /readyz` with `addr` (`metrics_http.rs`) -- the ops
  endpoint bound.
- `ironcache: shutting down` -- a stop signal was received.

### FD budget / maxclients clamp (#532, `crates/ironcache/src/fd_budget.rs`)
- WARN `maxclients clamped to fit the open-file limit (RLIMIT_NOFILE): the requested
  maxclients plus reserved fds exceeds the file-descriptor budget; raise 'ulimit -n' or
  the systemd LimitNOFILE= to restore the requested ceiling` with fields
  `requested_maxclients`, `soft_limit`, `hard_limit`, `reserved_fds`, `clamped_maxclients`.
  -> Your effective `maxclients` is LOWER than configured. Raise `ulimit -n` /
  `LimitNOFILE=` and restart. This is why `INFO clients` `maxclients` can be below what you
  set. (The server keeps 64 fds for itself, and 8 for each shard.)
- ERROR `this process may open N files, but a server with S shards needs R for itself` and
  exit code 1 -> The limit is too low to start at all. Same remedy, or fewer `--shards`.
- WARN `could not raise the open-file soft limit; clamping maxclients to the current limit`
  (fields `error`, `target`, `hard_limit`) -- `setrlimit` was denied; same remedy.
- INFO `raised the open-file soft limit (RLIMIT_NOFILE) to fit maxclients plus reserved fds`
  -- benign; the requested ceiling was preserved by raising the soft limit.

### Clients that do not read (`crates/ironcache/src/serve_wait.rs`)
- WARN `closed a connection, because there was more for its client to read than the setting allows` (fields `client`:
  its address, `bytes`, `limit`, `setting`). `setting` says what this was about:
  - `output-buffer-limit`: a single command, or all commands of a transaction together, asked for about that much, or more.
    Apart from that it makes no difference how many commands the client sends at once. What it has sent has run, although
    it got no reply. -> Ask for less at once (`HSCAN`, `GETRANGE`, or `LRANGE` in steps), or raise the setting.
    `MGET`, `HMGET`, `HGETEX` and a few others (docs/design/HARDENING.md) are not in the log: they return an error that names
    the setting, and the client can go on.
  - `pubsub-output-buffer-limit`: the messages of channels that the client listens to. -> The client hangs, or it takes
    longer for a message than it takes until the next one comes. It can connect again, but it has missed what was published
    in between. If it does keep up on average, and only large bursts are too much, raise the setting (`CONFIG SET`, it
    counts at once). `CLIENT LIST` shows how much waits for each client (`omem=`) before it comes to this.
- The same line for all clients of a shard at once that listen to events of the keyspace: the shard was busy with one
  command for so long that the events of the others became too many. -> `SLOWLOG GET` says which command that was.

### Data dir (`crates/ironcache/src/data_dir.rs`)
- `another process uses the data_dir '<data_dir>': every server needs one of its own` -- the server does not start,
  because the two would replace each other's snapshots. -> Is the server running already, or does another one have
  the same `data_dir`? On Linux `sudo fuser <data_dir>` says which process it is, on a Mac `lsof <data_dir>`.
- ERROR `ironcache: the data_dir cannot be created, so nothing will be saved` (fields `data_dir`, `why`). The server runs,
  but every save will fail. -> Fix permissions / the mount, and start it again.
- ERROR `ironcache: the data_dir cannot be written to, so nothing will be saved` (fields `data_dir`, `why`). The same.
  -> With `Permission denied`, the folder has to belong to the user that the server runs as. In our image that is
  65532, and Docker gives a volume to root if the image is 0.1.0 (README.md, "Run the container").
- WARN `ironcache: the data_dir cannot be locked, so nobody will notice if another server uses it, too` (fields
  `data_dir`, `why`) -- the server may not read the folder, or its file system knows no locks.

### Snapshot that cannot be loaded (`crates/ironcache-persist/src/check.rs`, `crates/ironcache/src/boot_snapshot.rs`)
- ERROR `ironcache: THE SNAPSHOT CANNOT BE LOADED AS A WHOLE` (fields `dir`, `problem`), one line for
  each file. -> A file is damaged or missing, or a newer version has written the snapshot. The node
  starts with the rest. See [Damaged snapshot](#damaged-snapshot).
- ERROR `ironcache: the damaged snapshot is kept here, where no save touches it` (field `folder`).
- ERROR `ironcache: until that works, no save replaces the snapshot` (field `error`) -- the folder
  could not be made. Every save fails until it can. Look at the disk and the permissions.
- WARN `ironcache: a damaged snapshot from an earlier start is still kept here; ...` (field `folder`),
  at every start. -> Delete the folder when you do not need it any more.
- `refusing to boot: nothing of the snapshot in <data_dir> can be loaded (...)` -- the node does not
  start, since `refuse_empty_start_on_version_mismatch` is set. Nothing has changed on disk.

### Load-on-boot / maxmemory (`crates/ironcache/src/coordinator.rs`)
- WARN `ironcache: the snapshot takes more memory than maxmemory allows. The node evicts what its policy lets it, and refuses
  writes if that is not enough` (fields `used_memory`, `maxmemory`, `maxmemory_policy`) -- all of the snapshot was loaded, and
  now the node makes room. `evicted_keys` in `INFO stats` says how many keys that has cost. -> To keep all of them, set a
  higher `maxmemory` in the configuration, stop the server with `SHUTDOWN NOSAVE`, and start it again. That works as long as
  it has not saved since: until then the snapshot still has everything.
- WARN `ironcache: the snapshot of this node has keys of slots that belong to other nodes. All clients go there, so nobody can
  reach these keys here. This node keeps them` (fields `shard`; `keys`, `slots`: how many; `slot`, `node`: one of the slots,
  and who has it) -> see [Keys that nobody can reach](#keys-that-nobody-can-reach).

### Saves (`crates/ironcache/src/persist.rs`)
- ERROR `ironcache: A SAVE HAS FAILED. The snapshot before it is still there; what was written
  since then is only in memory` (field `error`) -- for every failed save, also those of `BGSAVE`
  and the save policy. See [Full-disk SAVE failure](#full-disk-save-failure).

### Graceful shutdown and its save (#139/#543, `main.rs` + `final_save.rs`)
- INFO `ironcache: this node is about to stop, so one of its replicas is to have its place first` -- a primary with
  replicas. What comes next is the same as after a [`CLUSTER FAILOVER`](#replication-cratesironcachesrcreplication), and maybe one of these:
  - INFO `ironcache: a replica can not have the place of this node yet` (fields `replica`, `why`) -- it goes on trying,
    for up to `shutdown_failover_timeout_secs`.
  - WARN `ironcache: this node stops without knowing that one of its replicas has its place. Nobody has its slots until one
    does, or until it is back` -- the INFO lines before it say why. If there are none, no replica was connected, or all of
    them were about to stop as well. Start this node again soon: with the default settings a replica takes its place after 5
    seconds, and what that one lacks is lost.
- INFO `ironcache: nothing has changed since the last save, so there is nothing to save` -- the
  last snapshot has everything already, and stays as it is.
- INFO `ironcache: everything is saved -> exit 0` / `ironcache: SHUTDOWN -> exit 0`
  (field `mode`) -- a clean stop.
- ERROR `ironcache: STOPPED WITHOUT SAVING; everything written since the last good snapshot
  is lost` (field `reason`), exit code 1 -> the save at the end failed (e.g. full disk, see
  [Full-disk SAVE failure](#full-disk-save-failure)) or was not finished within
  `shutdown_save_timeout_secs`.
- ERROR `ironcache: SHUTDOWN: could not save; staying up` (field `error`) -- the client got
  the same error. The server goes on; `SHUTDOWN NOSAVE` ends it without saving.
- INFO `ironcache: SIGTERM while the server is stopping already; only SIGINT ends it at once`
  -- somebody else has stopped the server, too. The save goes on.
- WARN `ironcache: SIGINT while the server is stopping -> forcing immediate exit` -- a Ctrl-C
  (SIGINT) during a stop ended the process at once. With `unsaved=true` the save was not done,
  and the exit code is 1.

### Live upgrade (`crates/ironcache/src/live_upgrade/`)
- ERROR `ironcache: no live upgrade, this process goes on as before` (field `why`) -- somebody has sent SIGUSR1,
  and the new process could not take over. Clients are served as before, and there is no hurry. What there is
  to do is in `why`: free some memory, set `handoff_socket`, add `NotifyAccess=main` to the unit, or look at what
  the new process has logged right before. `signal: 9 (SIGKILL)` most likely means that the memory has run out, and
  that Linux has ended the new process (see `dmesg`). `docs/UPGRADE.md`, "Live upgrade", has the rules.
- INFO `ironcache: the new process has taken over -> exit 0` -- the end of the old process. The next line is from the
  new one: `ironcache: this process has taken over from the old one`.
- WARN `ironcache: live upgrade: refused another process` (field `peer`) -- a process that the server has not started
  has connected to its `handoff_socket`. It got nothing. Find out what it is (`ps -p <peer>`), and whether the
  folder of the socket is one that others can write to.

### Raft / cluster (`crates/ironcache/src/raft_boot.rs`)
- `invalid config value for cluster_topology: the setting '<name>' stands below the node '<id>', so for TOML it is a part of
  that. ...` -- the server does not start. Move the setting above the first `[[cluster_topology.nodes]]` of the file. It has had
  no effect so far, and will have one then: with `requirepass`, the clients need the password, and a `cluster_secret` has to be
  the same on all nodes, so they have to be stopped and started together. If this node has to run at once, start it with
  `--ignore-unknown-config-keys`. Then it says the same as a WARN, and goes on without the setting.
- `invalid config value for cluster_topology: node '<id>' is to be a replica of '<id>', <reason>` -- the server does not start.
  The `replica_of` of a node has to be the `id` of another one in the same topology that is no replica itself, and the node
  has no `slots` of its own.
- INFO `ironcache: this node had another port the last time, so the log of its cluster gets another name` (fields `was`, `is`)
  -- nothing to do. The node goes on with everything that it knew.
- `the port for the other nodes of the cluster: cannot listen on <address>: <reason>` -- the server does not start,
  because the port for the cluster bus is in use, or `bind` is not an address of this machine. If it starts at the next try,
  an outgoing connection had the port: choose a lower one for the clients ([Ports](../DEPLOY.md#ports)).
- `the cluster's log in '<file>': <reason>` -- the server does not start. If it can't write to its `data_dir`, fix
  permissions / the mount. If the log or the snapshot beside it is damaged, or not complete:
  [A damaged log of the cluster](#a-damaged-log-of-the-cluster). `there is no such file, but more than one that this node may
  have had with another port: <files>`: the port of the node has changed, and there are the logs of more than one earlier port,
  because versions before this one began a new log each time. Keep the one that was written last (`ls -lt`), and move the others
  out of the `data_dir`, each with its `.snap` and `.cfg` if it has these.
- `the cluster's log in '<file>': it is that of another node, whose id begins with <id>, and this one's begins with <id>. ...`,
  and `the cluster's log in '<file>' belongs to other nodes than those in cluster_topology. Their ids begin with <ids>. ...` --
  the server does not start: [The log of other nodes](#the-log-of-other-nodes).
- `another server runs with the id of this node, and listens for the others at <host>:<port>. ...` -- the server does not start:
  [Two servers with one id](#two-servers-with-one-id).
- `the certificate in cluster_tls_cert_path = '<file>' is no good for the other nodes: <reason>` -- the server does not
  start, because no other node would ever accept this certificate. As a WARN: the server has started, but the others refuse
  it for now. It has expired, or is not valid yet, or no authority in `cluster_ca_path` has signed it. `docs/TLS.md` says
  how to make a good one, and how to replace the one of a running cluster.
- WARN `only programs on this machine can reach this node, but the nodes of its cluster are not all on one machine: set
  bind` (fields `bind`, `host`) -- the others can't connect to this node, and it says `cluster_state:fail` sooner or
  later. Set `bind` to the address of its machine, or to `0.0.0.0`.

### Socket activation (`crates/ironcache/src/sockact_log.rs`, `crates/ironcache-runtime/src/bootstrap.rs`)
- INFO `socket-activation: ADOPTED <n> systemd socket-activation listening fd(s) [<name=fd>...];
  systemd owns the listen queue, so it survives an upgrade restart with no connection-refused
  window` (#562) -- this boot ADOPTED the fd(s) systemd passed; the upgrade handoff is in effect.
- INFO `socket-activation: FELL BACK to self-binding its own listener: not socket-activated (no
  LISTEN_FDS in the environment)` -- the normal, non-socket-activated boot.
- WARN `socket-activation: FELL BACK to self-binding its own listener: the socket-activation
  environment was REJECTED and not adopted (<reason>)` -> a `LISTEN_*` env was PRESENT but rejected
  (a foreign/missing `LISTEN_PID`, a malformed count); the socket-activated upgrade silently
  degraded to a self-bind. Fix the unit / re-exec so `LISTEN_PID` names this process.
- The shard-owners listener mode returns `shard-owners mode is incompatible with systemd
  socket activation (LISTEN_FDS): it needs N distinct self-bound ports, but activation
  supplies one inherited socket for one port`. -> Do not combine systemd socket activation
  with the shard-owners listener mode; let IronCache bind its own ports. See
  `docs/UPGRADE.md` for the full rolling-upgrade + rollback procedure.

### Runtime backend fallback (`serve.rs`)
- WARN `runtime = io_uring[_raw] requested with TLS on; the io_uring datapath does not support
  TLS in v1 -- falling back to the tokio backend for this node`.
- WARN `runtime = io_uring[_raw] requested, but this kernel cannot provide io_uring (<reason>);
  falling back to the tokio backend for this node`. -> The kernel is too old, or io_uring is
  forbidden, as it is by default in Docker containers.
- WARN `runtime = io_uring[_raw] requested, but this build/target/kernel cannot provide it;
  falling back to the tokio backend for this node`. -> The node runs on tokio. Expected on macOS,
  after the warning above, and for `io_uring` with a published binary: that has only
  `io_uring_raw`.

### Between the nodes of a raft cluster (`crates/ironcache-raft-net/`)
- INFO `raft: this node leads the cluster now` / `raft: another node leads the cluster now` (field
  `leader`: the first 16 digits of its node id) / `raft: this node knows of no leader any more` (field
  `term`: it goes up with every election). -> Normal at a start, and when a leader goes away: the
  others elect a new one within a few seconds, and only changes of the cluster have to wait for it.
  If this goes on all the time, the nodes often do not hear from each other for a second or more: look
  for a lack of CPU or memory, a very slow disk (each node stores what it votes for before it
  answers), or an unstable network.
- WARN `raft cluster-bus: another node can't be reached` (fields `node`, `why`), later INFO `raft
  cluster-bus: another node can be reached again` -> it is down, hangs, or is cut off, its name does not
  resolve, or the `handshake` has failed: then the two have another `cluster_secret`, another
  `cluster_tls`, or different versions. With `invalid peer certificate`, this node does not accept the
  certificate of the other one: `cluster_ca_path` has to have the authority that has signed it
  (`docs/TLS.md`). Or it says `this is node ..., not ...` (the first 16 digits of
  their ids): another node is at this address, so look at the topology in the configurations. If the node
  may be at more than one address, `why` has the reason for each of them. It is tried again all the time,
  but the log names each reason only once, unless it has not come up for a minute. For `this node belongs to
  the cluster ..., not to ...`, see [A node of another cluster](#a-node-of-another-cluster).
- ERROR `raft: the leader has decided something else than what this node knows to be decided, so this node does
  not follow it` (fields `leader`, `entry`) -> [The leader contradicts a node](#the-leader-contradicts-a-node).
- WARN `raft cluster-bus: a node of another cluster sends messages to this one, which does not take them`
  (fields `node`, `address`, `its_cluster`, `this_cluster`) -> [A node of another
  cluster](#a-node-of-another-cluster). It says so once for each such node.
- WARN `raft cluster-bus: the handshake with another node has failed` (fields `from`, `why`) -> somebody at this
  address has connected, and does not know the `cluster_secret`, or has another `cluster_tls` or another version. With
  `the other node refuses the certificate of this one`, look at `cluster_tls_cert_path` here and at `cluster_ca_path`
  there. The log names a reason once for each address, until a node from there has come in.
- WARN `raft cluster-bus: can't take the connection of another node` (field `why`) -> too many open files,
  most likely; it tries again.
- WARN `raft: there was nothing in the log of this node, so it waits until all nodes in its configuration are there, and
  agree on the cluster that they begin` (fields `node`, `why`) / WARN `raft: this node has lost its log, or a part of it, and
  no leader has told it everything again. If the others can't elect one without its vote, it can only vote once all of them
  are there` (fields `node`, `why`) / WARN `raft: there is a cluster already, and this node does not belong to it. It waits
  until the cluster lets it in (CLUSTER MEET)` (fields `node`, `cluster`) / INFO `raft: this node waits until a cluster lets
  it in (CLUSTER MEET)` -> [A node with nothing in its log waits](#a-node-with-nothing-in-its-log-waits).
- ERROR `raft: nobody knows of a cluster, and this node does not begin a new one: its configuration says that it is a replica
  of '<id>' there, so it would give up what it has for what that one has, and the snapshot in '<data_dir>' has <n> keys. ...`
  -> none of the nodes begins the cluster until somebody has decided about these keys: [A node with nothing in its log
  waits](#a-node-with-nothing-in-its-log-waits), step 3.
- WARN `raft: this node has lost its log, or a part of it, and the rest does not name any other node. It waits until it hears
  from one. If there is none any more, CLUSTER RECOVER lets it go on alone` -> start the others, or see
  [Lost raft quorum](#lost-raft-quorum-no-leader), step 7.
- INFO `raft: all nodes in the configuration of this one are there, and have nothing in their logs, so the cluster begins`
  -> once in the life of a cluster, on each of its first nodes.
- INFO `raft: this node has lost its log, or a part of it, and nobody leads the others. It votes only for those who know
  everything up to this entry` (field `entry`) -> it helps the others to elect a leader, which then tells it the rest.
- INFO `ironcache: the new cluster has the nodes, slots and replicas of the configuration now` -> once in the life
  of a cluster, on the node that leads it at that moment.
- INFO `ironcache: a node has another address now, and the whole cluster knows it` (fields `node`, `was_at`, `is_at`) -> the
  others have noticed that a node has moved. Nobody has to do anything.
- WARN `ironcache: a node is not at the address that the cluster knows, and at the one that is in its own configuration, it does
  not answer either` (fields `node`, `known_at`, `says_at`) -> clients are sent to `known_at`, and don't find the node there:
  [A node has another address](#a-node-has-another-address).
- WARN `ironcache: a node has another address now, but that can't be changed in the cluster: ...` (the same fields) -> clients
  are sent to `known_at`, until the id that it names is forgotten: [A node has another address](#a-node-has-another-address).
- INFO `ironcache: an older version told the cluster that this node was at ... Now clients are sent to ...` -> once after an
  upgrade from 0.1.0.
- ERROR `raft: two servers run with the id of this node. ...` (fields `node`, `one`, `other`) -> the cluster is in danger. Stop
  one of them at once: [Two servers with one id](#two-servers-with-one-id).
- WARN `raft: the disk with the cluster's log is full. The log uses the 1 MB now that was kept for it. ...` / WARN `raft: no
  room can be kept for the cluster's log, ...` (fields `path`, `why`) -> the node goes on as before, but not for ever: make
  room ([Full-disk SAVE failure](#full-disk-save-failure)).
- ERROR `raft: the disk with the cluster's log is full, so this node can't take part in the cluster until there is room
  again` (field `path`), once a minute, and later INFO `raft: there is room for the cluster's log again` -> the same, but
  now the others can't reach this node.
- WARN `raft: from now on this node is the only member of a new cluster, as somebody has told it to go on without the
  others` (field `cluster`: its new number) -> the node got a `CLUSTER RECOVER`
  ([Lost raft quorum](#lost-raft-quorum-no-leader), step 7). If the others were not gone after all, there are two clusters
  now: [A node of another cluster](#a-node-of-another-cluster).

### Replication (`crates/ironcache/src/replication/`)
- INFO `ironcache: this shard begins to copy from another node`, later `ironcache: this shard has a
  complete copy now` (fields `shard`, `node`) -> a replica copies everything: it is new, it has
  crashed, or it was away from its primary for too long. While it copies, it serves no reads and cannot
  take over.
- INFO `ironcache: this shard goes on with the copy that it has, and only gets what is different at the other node`
  (fields `shard`, `node`, `keys`: how many of its own keys may be different) -> after a failover, or after a restart of
  one of the two nodes.
- WARN `ironcache: this shard can't copy from the other node now, and tries again` (fields `shard`,
  `node`, `why`) -> it has not reached the replication port of its primary (its port + 20000) for more than a
  second, or that one refuses it, or the connection has broken. It goes on trying, and says so again only if the
  reason changes. There is nothing to do if `why` is `something here was not the same as there, and this shard gets
  it again`: it has got a part of a large collection that did not fit what it has, and now it gets all of it. That
  should be very rare, so please report it if it comes again and again.
- WARN `ironcache: the connection of another node is over before it has begun` (fields `from`, `error`) -> the same,
  seen by the primary. The cluster secret or the TLS files of the two are different, or somebody
  else tries to connect.
- WARN `ironcache: nobody has heard from the primary for too long, so this replica wants to take its
  place` (fields `node`, `seconds`) -> an automatic failover. `CLUSTER NODES` shows whether most of the
  nodes have agreed.
- WARN `ironcache: nobody has heard from the primary for too long. Another replica has a newer copy than this one, so this
  one only takes its place if that one does not` (the same fields; `replica`: the other one; `changes`: how many this one
  lacks, if somebody can say that) -> the same. The other replica should have the place soon. If this one gets it all the
  same, about three seconds later, then the other one has failed as well, and what this one lacks is lost.
- WARN `ironcache: the others still hear from the primary, so this replica does not take its place. Only the connection
  between these two seems to be broken` (the same fields) -> the replica can't reach the port of its primary + 20000, or
  is cut off from it in some other way. Clients notice nothing, but the copy gets older and older, and what is not in it
  is lost if the primary fails now. So look at the network between the two.
- WARN `ironcache: the others still hear from the primary, but this replica has not got anything from it for so long that it
  does not take its place on its own any more. Only the connection between these two seems to be broken` (the same fields)
  -> the same, for longer than `failover_max_age_secs`. If the primary fails now, and has no other replica, nobody serves
  its slots until somebody decides.
- ERROR `ironcache: the primary is gone, but it had gone on for too long without this replica, so this one does not take its
  place on its own. If its old copy is better than none, send it CLUSTER FAILOVER FORCE` (fields `node`; `seconds`: for how
  long it had gone on) -> now it has failed, and no replica with a newer copy has taken its place:
  [A primary is gone, and no replica takes its place](#a-primary-is-gone-and-no-replica-takes-its-place).
- ERROR `ironcache: the primary is gone, but this replica lacks more changes than replica_max_lag allows, so it does not take
  its place on its own. If its copy is better than none, send it CLUSTER FAILOVER FORCE` (fields `node`; `seconds`: for how
  long nobody has heard from it; `changes`: how many this one lacks, if somebody can say that) -> the same.
- WARN `ironcache: nobody has heard from the primary for too long, but this replica has no complete copy, so it does not take
  its place on its own` (fields `node`, `seconds`) -> the same. This replica was started again since it had a complete copy, or
  it had not copied everything yet. If the whole cluster has just been started, the primary may only need longer for that
  than the others.
- INFO `ironcache: a replica is to have the place of this node, which holds up its clients until then` (field `replica`) ->
  somebody has sent `CLUSTER FAILOVER` to that replica, or this node is about to stop. What comes next is one of these:
  - INFO `ironcache: a replica has the place of this node now, and has everything` -> it has worked, usually after some
    milliseconds. This node is a replica now.
  - INFO `ironcache: a replica does not get the place of this node` (field `why`), or `ironcache: a replica does not want the
    place of this node any more` -> this node keeps its place, and its clients go on. If these lines come alone, nobody had
    to wait. Only if `why` is `the cluster has changed in the meantime`, look at `CLUSTER NODES`.
  - WARN `ironcache: a replica was to have the place of this node, but the others do not say whether they agree. Until they
    do, this node refuses all commands about its keys` -> clients get `-CLUSTERDOWN The cluster is down`. The cluster has
    lost its majority or its leader at that moment, see [Lost raft quorum](#lost-raft-quorum-no-leader).
- WARN `ironcache: somebody wants this replica to take the place of its primary, whatever it lacks (CLUSTER FAILOVER
  FORCE)` (fields `primary`; `has`: what it goes on with) -> somebody has sent this command. Everything else is lost.
- INFO `ironcache: slots of this node have moved to another one, which has everything that was in them` (fields `to`; `slots`:
  how many; `held_up`: how long the clients of this node had to wait) -> a move is complete.
- WARN `ironcache: there were keys here in slots that are about to move here from another node. They are gone now, because what
  that node has takes their place` (fields `shard`, `node`, `keys`: how many) -> mostly they are left from an earlier copy of the
  same slots: this node was started again while they were on their way, or somebody has called the move off just before. Then
  nothing is lost. Otherwise this node had keys that did not belong to it, and they were in its last snapshot only: see
  [Keys that nobody can reach](#keys-that-nobody-can-reach).
- WARN `ironcache: this node has no room for the slots that are about to move here: it is over maxmemory, and may not evict
  anything. It has removed what it had of them so far, and tries it again after a pause. The other node goes on with them`
  (fields `shard`, `node`, `pause`) -> see [Slots do not arrive at their new node](#slots-do-not-arrive-at-their-new-node).
- WARN `ironcache: another node does not get the slots yet that are about to move there from this one. This node goes on with
  them, and tries it again` (fields `to`, `why`) -> it says so again only if the reason changes. See
  [Slots do not arrive at their new node](#slots-do-not-arrive-at-their-new-node).
- WARN `ironcache: some slots were to move to another node now, but the others do not say whether they agree. Until they do,
  this node refuses all commands about them` (fields `to`, `slots`) -> clients get `-CLUSTERDOWN The cluster is down` for these
  slots, and only for these. The cluster has lost its majority or its leader at that moment, see
  [Lost raft quorum](#lost-raft-quorum-no-leader).
- WARN `ironcache: this primary has no contact with the majority of the cluster, so it refuses all commands about its
  keys, and one of its replicas may take its place` -> clients get `-CLUSTERDOWN The cluster is down`. See
  [Lost raft quorum](#lost-raft-quorum-no-leader). Later INFO `ironcache: this node has contact with the majority of the
  cluster again` (field `is_replica`: whether it was replaced).
- INFO `ironcache: this primary was started again, and asks its replicas for newer data` -> normal after a restart of a
  primary with replicas. What comes next is one of these:
  - INFO `ironcache: no replica has newer data than this primary, so it goes on` -> it serves again.
  - WARN `ironcache: a replica has newer data than this primary, so it takes its place` (fields `node`; `kept`: how far
    the snapshot is; `replicas`: how far each of them is) -> normal after a crash. This node becomes a replica of that
    one, and copies the newer data. How far somebody is, is the number of changes since a start of the primary: `71 changes
    in run <number>`. With a larger number, that start was later.
  - After that WARN `ironcache: that replica is not at the address that the cluster knows. Clients and other nodes are sent
    there, too, and can't find it. ...` (fields `node`, `address`) -> it has moved. Until the cluster notices that, nobody
    reaches these keys. If `CLUSTER NODES` does not show its new address after 10 seconds, see
    [A node has another address](#a-node-has-another-address).
  - WARN `ironcache: this primary goes on, although some of its replicas have not said whether they have newer data`
    (field `silent`) -> they did not answer within `failover_timeout_secs`, or 10 seconds if that is less. If one of
    them had more, that is lost.
- WARN `ironcache: clients of another node do not hear what is published here` (fields `node`; `lost`: how many messages;
  `why`) -> what clients `PUBLISH` at this node does not get to those who listen at that one: it can't be reached at its port
  + 20000, or does not take the messages fast enough. Nobody sends them again. The log says it at most once a minute. INFO
  `ironcache: clients of another node hear again what is published here` (`lost`: how many more there were) -> all is well.
- The server does not start: `the port for the replicas of this node: ...` -> somebody else uses the port
  + 20000. If it starts at the next try, it was an outgoing connection ([Ports](../DEPLOY.md#ports)).

### Metrics endpoint (`metrics_http.rs`)
- WARN `metrics: accept error; backing off` (field `error`) -- a transient accept error
  (e.g. EMFILE); the endpoint backs off and continues.
- ERROR `metrics: failed to build runtime; endpoint disabled` / `metrics: adopting listener
  failed; endpoint disabled` -> `/metrics` + probes are DOWN even though the data path is
  up; a livenessProbe on `/livez` would then restart a healthy node -- check the fd budget
  and the `--metrics-addr` value.

---

## Common scenarios

### High p99 latency
1. `redis-cli ... INFO stats` -- is `instantaneous_ops_per_sec` unusually high (load), or
   flat (so latency is per-command)?
2. `SLOWLOG GET 20` -- which commands crossed 10 ms? Look for O(N) commands (large `KEYS`,
   big-range `ZRANGE`, `SORT`, large multi-key ops).
3. `LATENCY LATEST` / `LATENCY DOCTOR` -- spike events for the `command` event.
4. Prometheus:
   `histogram_quantile(0.99, sum(rate(ironcache_command_duration_seconds_bucket[5m])) by (le))`
   for the trend; compare per-shard
   `ironcache_shard_command_duration_seconds_bucket{shard=...}` to isolate a
   [hot shard](#hot-shard).
5. `INFO memory` -- a high `mem_fragmentation_ratio` or eviction churn adds tail latency;
   see [OOM / eviction storm](#oom--eviction-storm).

### OOM / eviction storm
Symptom: clients get `-OOM command not allowed when used memory > 'maxmemory'.`, or
`evicted_keys` is climbing fast.
1. `INFO memory` -- `used_memory` vs `maxmemory`, and `maxmemory_policy`.
2. `INFO stats` -- `evicted_keys` rate; on Prometheus, `rate(ironcache_evicted_keys_total[1m])`.
3. If policy is `noeviction`, every write past the ceiling gets `-OOM` by design; switch to
   an eviction policy (`CONFIG SET maxmemory-policy allkeys-lru`) or raise the ceiling
   (`CONFIG SET maxmemory <bytes>`).
4. If a `volatile-*` policy still OOMs, no key with a TTL is left to evict -- set TTLs, switch
   to an `allkeys-*` policy, or raise the ceiling.
5. If `evicted_keys` climbs fast, the working set does not fit into `maxmemory` -- raise it, add
   nodes, or shed load.
6. Right after a start, look into the log for `the snapshot takes more memory than maxmemory allows`. If it is there,
   keys that you still need may be in the snapshot ([Load-on-boot](#load-on-boot--maxmemory-cratesironcachesrccoordinatorrs)).

### Hot shard
IronCache is shard-per-core and shared-nothing; one hot key or an uneven hash lands all
load on one shard.
1. Compare per-shard series:
   `ironcache_shard_commands_processed_total{shard=...}` and
   `ironcache_shard_connected_clients{shard=...}`. One shard far above the rest = hot shard.
2. Per-shard latency: `ironcache_shard_command_duration_seconds_bucket{shard=...}`.
3. A single hot KEY cannot be split by adding shards (it hashes to one slot); mitigate at
   the application (key sharding / client-side caching). Uneven load across many keys is
   helped by more shards/nodes.

### Connection exhaustion
Symptom: new clients get `-ERR max number of clients reached`; `rejected_connections`
climbs.
1. `INFO clients` -- `connected_clients` vs `maxclients`.
2. `CLIENT LIST` -- look for many connections from one `addr` with a high `idle=` (a client without
   pooling / a connection leak). `CLIENT KILL ADDR <ip:port>` or `CLIENT KILL USER <name>` to reclaim.
3. Raise the ceiling with `CONFIG SET maxclients <n>` -- BUT if the boot log shows the
   `maxclients clamped to fit the open-file limit (RLIMIT_NOFILE)` WARN, the fd budget is
   the real cap: raise `ulimit -n` / systemd `LimitNOFILE=` and restart, else the clamp
   re-applies.
4. Confirm the idle-connection `timeout` is set so dead peers are reaped. `CONFIG SET timeout
   <seconds>` also closes those that are idle already.

### Hung or slow graceful shutdown
Symptom: `systemctl restart` / a k8s rollout takes a long time, or the supervisor SIGKILLs
the pod. Background: SIGTERM/SIGINT drive an ordered stop (stop admitting, refuse writes,
complete in-flight, drain connections, save) -- see `docs/design/SHUTDOWN.md`. #543 fixed a
hang in this path.
1. In the log, find the last shutdown line: `ironcache: shutting down` then either
   `... -> exit 0` (clean), `STOPPED WITHOUT SAVING`, or the `SIGINT while the server is
   stopping -> forcing immediate exit` WARN. Nothing after `shutting down` means that the
   supervisor killed it.
2. A primary with replicas gives its place to one of them first. If the log says `a replica can not have the place of this
   node yet`, it has tried that for up to `shutdown_failover_timeout_secs` (default 10). `SHUTDOWN NOW` does not try it. If
   the reasons are that the replica `still lacks something` and that it `has said nothing for 1s`, one after the other, a
   large value takes too long on its way: raise that limit, and what the supervisor grants.
3. Otherwise a slow stop is almost always the SAVE that every stop makes if a `data_dir` is
   configured and something has changed since the last save. It may take
   `shutdown_save_timeout_secs` (default 45), with the wait for a save that is already running.
   For a large keyspace raise that limit, and with it what the supervisor grants: Kubernetes
   `terminationGracePeriodSeconds` (which also has to cover the preStop sleep), systemd
   `TimeoutStopSec`, `docker stop -t`. Or stop with `SHUTDOWN NOSAVE` when you do not need the
   snapshot.
4. If you must stop NOW, a SIGINT during the stop (`kill -INT`, Ctrl-C) ends the process at once
   (the WARN above), with exit code 1 if that cut off the save. Another SIGTERM changes nothing.
5. `STOPPED WITHOUT SAVING` -> its `reason` says why; for a write error see
   [Full-disk SAVE failure](#full-disk-save-failure).

### Damaged snapshot
Symptom: ERROR `THE SNAPSHOT CANNOT BE LOADED AS A WHOLE` at the start, INFO
`snapshot_load_status:incomplete`, the alert `IronCacheSnapshotSetAside`, or fewer keys after a
restart than before.
1. The log names each file, what is wrong with it, and how many keys it has. The node serves the rest,
   and `/readyz` is 200: without traffic it would not get its data back either, and the rest of the
   data would be gone, too. If you prefer to load the data from its source again, `FLUSHALL` first.
2. The snapshot as it was is in `<data_dir>/snapshot-set-aside-<id>/`, with the list of its problems in
   `README.txt`. No save touches this folder. From the next save on it takes as much space as the
   snapshot.
3. Find what is needed to load it:
   - `is damaged` / `is missing` -> the same file from a backup. Files of different snapshots do not fit
     together: take the file only if the `dump.manifest` of the backup is the same, or else the whole
     backup (`deploy/BACKUP.md`).
   - `a newer version of IronCache has written it` -> that version, see
     [below](#failed-upgrade-rollback--empty-boot).
   - `has keys in databases that this server does not have` -> set `databases` to what it was.
   - `cannot be read` -> the error of the operating system says why.
4. To load it, stop the node so that nothing starts it again: `systemctl stop ironcache.socket
   ironcache.service`, `docker compose stop`, or in Kubernetes no pods for the StatefulSet. (`SHUTDOWN` is
   not enough: systemd starts it again when a client comes, and the others do it at once.) Then delete
   `dump.manifest` and `dump-shard-*` in the data dir, copy those of the folder and the good files there,
   and start. What clients have written since the damaged start is not in it. If you need both, start a
   second node on a copy and move the missing keys (`SCAN`, `DUMP`, `RESTORE`).
5. A file that has changed on its own points to a failing disk. A missing or shorter one is more often
   a copy that was not finished.
6. Delete the folder when you do not need it any more. The alert ends after the next save.

### Failed upgrade rollback / empty boot
Symptom: after a downgrade or a rolled-back `ironcache upgrade`, a node boots with an empty
keyspace, or refuses to boot.
1. Look for the ERROR `THE SNAPSHOT CANNOT BE LOADED AS A WHOLE` with the problem `a newer version of
   IronCache has written it ...`.
2. The node started EMPTY, and keeps the newer snapshot in `<data_dir>/snapshot-set-aside-<id>/`, so
   no save overwrites it. A version up to 2026.0921.1 does not do that: its next save overwrites the
   snapshot, also the one when it is stopped. Then copy the files in the `data_dir` before anything else.
3. Roll FORWARD to the version that wrote it, with the files from the folder back in the data dir
   ([Damaged snapshot](#damaged-snapshot), step 4). Or delete the folder if you accept the loss.
4. To make this fail-closed in future, set `refuse_empty_start_on_version_mismatch = true`
   so the node refuses to boot (`refusing to boot: nothing of the snapshot in ...`) instead of
   starting empty. `ironcache upgrade` itself is health-gated and auto-rolls-back (there has to be
   a new process with the new version, and `/readyz` has to say 200), so prefer it over a manual
   binary swap.

### NOAUTH loop
Symptom: a client's every command returns `-NOAUTH Authentication required.`.
1. The node has `requirepass`/ACL set and the client is not sending `AUTH` (or `HELLO ... AUTH`).
2. Confirm with a manual `redis-cli -a <pw> ... PING` -> `PONG`, then `ACL WHOAMI`.
3. Fix the client config (many libraries need the password in the connection URL / options,
   not a post-connect `AUTH`). If the node should NOT require auth, `CONFIG GET requirepass`
   and clear it deliberately.
4. `-WRONGPASS` instead of `-NOAUTH` means the client IS sending a credential but it is
   wrong / the user is disabled -- `ACL GETUSER <name>`.

### Cluster MOVED storm
Symptom: clients see constant `-MOVED <slot> <ip:port>` redirects and throughput drops.
1. A MOVED is normal once (the client updates its slot cache and retries). A STORM means the
   client is not caching the map, or the map is changing under it.
2. `CLUSTER SLOTS` / `CLUSTER NODES` (or `GET /topology`) on each node -- confirm they agree
   on ownership.
3. If ownership is changing (slots are being moved, or replicas take over), let it come to an end.
   Each change costs every client one MOVED.
4. If a slot is unowned you will see `-CLUSTERDOWN Hash slot not served` -- the map has a
   gap, or the node has just started and does not know the map yet.
5. `-CLUSTERDOWN The cluster is down` comes from a primary with replicas that does not hear from
   the majority of the nodes: see [Lost raft quorum](#lost-raft-quorum-no-leader). For a moment it also comes from one that
   is just being replaced after a failure, or that has just become a primary. If a node only says it about some of its slots,
   these were about to move to another node when the majority was lost.

### A node has another address
Symptom: `CLUSTER NODES` shows a node at an address where it is not any more. Clients are sent there (`-MOVED`) and can't connect.
If the node is a primary, its replicas can't find it, and the log says `ironcache: this shard can't copy from the other node now,
and tries again`.

When a node moves, only its own configuration has to be right. It tells the others where it is, and they look for it there if it
is not at the old address any more. After about 5 seconds, `CLUSTER NODES` shows the new address on every node, and the log of
one of them says `ironcache: a node has another address now, and the whole cluster knows it`. So:
1. Change the address in the configuration of the node itself: `host` and `port` of its own entry in `cluster_topology`, and
   `port` if that is another one. Clients and all other nodes have to reach it there.
2. If it has moved to another machine, see to it that the server on the old one has stopped, and does not start again with that
   machine ([Two servers with one id](#two-servers-with-one-id)). Then start the new one. In its `data_dir`, it finds what it
   knew about the cluster, also with another port.
3. Change the address in the configurations of the others as well. They only need it if they lose their own logs, or if so many
   nodes move at once that the others can't agree on anything meanwhile.

If all nodes move at once, change all addresses in all configurations before you start them. That is how they find each other.

If the old address does not go away:
1. Look for `ironcache: a node is not at the address that the cluster knows, and at the one that is in its own configuration, it
   does not answer either` in the logs of the others, above all in that of the leader (`cluster_raft_leader` in `CLUSTER INFO`).
   Then they do not reach the node at `says_at`. Correct its configuration, or let them through to its cluster bus (its port
   + 10000).
2. If its configuration names an address like `127.0.0.1`, `localhost` or `0.0.0.0`, the others leave it at the old one, because
   each of them would look for the node on its own machine.
3. `ironcache: a node has another address now, but that can't be changed in the cluster: ...` names a second id. Version 0.1.0
   made one up if nobody answered at the address that `CLUSTER MEET` named. Send `CLUSTER FORGET <that id>` to any node. The
   new address counts within 10 seconds after that.
4. `CLUSTER MEET <host> <port>` at any node tells all of them another address. The node that gets the command asks there who it
   is. The address stays as long as the node can be found there, whatever its own configuration says.

A node always shows its own address as its own configuration names it. If the configurations have names for the nodes, and a name
leads to another address now, there is nothing to do.

### Two servers with one id
Symptom: a raft-mode node exits at boot with `another server runs with the id of this node, and listens for the others at
<host>:<port>. ...`. Or `CLUSTER MEET` changes nothing, because `another server still runs there with this id`. Or the log of a
node says `raft: two servers run with the id of this node. ...`, with the address of each of them (`one`, `other`), and the first
16 digits of the id (`node`).

Each node has one vote, and the others count on what it has confirmed. If two servers run with its id, each of them only knows
what it has confirmed itself, but the others take both for one. So something can count as decided that most of the nodes do not
have, and get lost again: who has which slots, for example. That is why a node does not start if another server with its id
answers at the address in its own configuration, at the one in its log, or where the others say that the node is. If the two
don't see each other at that moment, both run. Then the nodes that hear from both write the ERROR into their logs, once a minute.
1. Find out which one is right. Mostly a node has moved, and its old machine was switched on again. Or somebody has copied a
   machine or a configuration to add a new node. `CLUSTER NODES` at the other nodes shows where they send clients.
2. Stop the wrong one, so that it does not start again with its machine: `systemctl disable --now ironcache.socket
   ironcache.service`. If both run, do that at once.
3. If the right one had refused to start, start it now. (systemd tries that every 2 seconds anyway.)
4. If the other one is meant to be a new node, give it an id of its own (`cluster_announce_id`, and `id` in `cluster_topology`)
   and an empty `data_dir`. Then let it in with `CLUSTER MEET`.
5. If both have run, clients may have written to the wrong one. Nobody else has that. So keep its `data_dir` until you are certain
   that nothing is missing. And look at `CLUSTER NODES` on all nodes: each of them has to show the same slots.

### Slots do not arrive at their new node
Symptom: `CLUSTER NODES` on their owner still shows slots on their way to another node (`[5->-<id>]` at the end of its own line)
long after `CLUSTER REBALANCE APPLY`, `MIGRATESLOTS`, or `SETSLOT`. The owner goes on with them, so nothing is lost, and there
is time.
1. If the new node is down, they wait for it. If it is gone for good, `CLUSTER FORGET <id>` calls these moves off.
   Otherwise look at its log. `ironcache: this shard can't copy from the other node now, and tries again` says why it gets
   nothing. Mostly it can't reach the replication port of the owner (its port + 20000). With `this node has ... databases`,
   that is the number of the owner, and the new node needs the same (`databases`). `ironcache: this node has no room for the slots
   that are about to move here` says what it means. Give the new node more memory (`CONFIG SET maxmemory`), or call the move
   off (step 5). It tries it again by itself, but after a while only every 5 minutes. If you do not want to wait, call the move
   off and begin it again.
2. If it does copy, large slots take their time. `CLUSTER COUNTKEYSINSLOT <slot>` on both nodes shows how far it is. (The shard
   looks at all of its keys for that, but its other clients get their turn meanwhile.)
3. Look at the log of the owner. `ironcache: another node does not get the slots yet ...` says what has gone wrong at the end.
   With `it has not caught up within 5s` or `it still lacked something after ... without new writes`, the new node is too slow
   for what clients write, or takes nothing at the moment. With `it has no contact with the majority of the cluster`, the
   new node reaches this one, but it does not hear the leader. Look at its connections with the others (their cluster bus, port
   + 10000). In each case the owner tries it again by itself.
4. If the owner is gone for good, and has no replica, its slots can't move any more. What the new node has copied until then
   may be the last copy of the keys, and it removes that as soon as somebody takes the slots away from the owner. So send
   `SAVE` to the new node first, and copy its `data_dir`: these keys are in the snapshot. Then `CLUSTER DELSLOTSRANGE` takes
   the slots away from the owner, and `CLUSTER ADDSLOTSRANGE`, sent to the new node right after that, gives them to it. Look
   at `CLUSTER COUNTKEYSINSLOT` there. If keys are missing, get them from the copy, as in
   [Keys that nobody can reach](#keys-that-nobody-can-reach), step 3.
5. `CLUSTER SETSLOT <slot> STABLE` calls a move off, and `CLUSTER CANCELSLOTMIGRATIONS` at the owner all moves of its slots. The
   new node then removes what it has copied (`ironcache: removed the keys of slots that another node has` in its log).

### Keys that nobody can reach
Symptom: a node says at its start that its snapshot has keys of slots that belong to other nodes. For clients these keys are
missing, because they are sent to the other nodes.
1. This happens if a server with data becomes one of several nodes that share the slots from the beginning. For the right way
   see "From a single server to a cluster" in [DEPLOY.md](../DEPLOY.md). It also happens if somebody has given slots to another node
   with `CLUSTER DELSLOTS` and `CLUSTER ADDSLOTS`, which moves no keys. If version 0.1.0 has moved the slots, the other node
   has the keys as well, and those here are only old copies. The same is true for a former replica that was forgotten
   (`CLUSTER FORGET`) and let in again with its old `data_dir`.
2. `CLUSTER COUNTKEYSINSLOT <slot>` and `CLUSTER GETKEYSINSLOT <slot> <count>` on this node show what there is.
3. If you need these keys, copy the `data_dir` of the node, and start a server without `cluster_enabled` with this copy, on
   another port. All keys can be read there, and a client can write them into the cluster.
4. If you do not need them, they only take up room. To remove them in raft mode, let the slots move here and back again:
   `CLUSTER MIGRATESLOTS SLOTSRANGE <first> <last> NODE <this node>`, and then the same for the other node. The keys of the other node
   take the place of the old ones, and when the slots have gone back, this node removes everything that it has of them.

### A primary is gone, and no replica takes its place
Symptom: clients can't reach the owner of some slots. `CLUSTER NODES` on the others says `fail` in its line, and still names it
with these slots, although it has been away for longer than its `failover_timeout_secs`, and has replicas.
1. If the others say `cluster_state:fail`, there is no majority: [Lost raft quorum](#lost-raft-quorum-no-leader).
2. If the primary can be started again with its `data_dir`, do that. It asks its replicas for newer data, and goes on with
   whatever is newest.
3. A replica takes over by itself if it had a complete copy when the primary went away. (With `replica_max_lag`, it must not
   lack more changes than that, either, also compared with the other replicas.) So it does not if it was started again since
   then, or if it had not copied everything yet. It does not, either, if its connection with the primary had been broken for
   longer than `failover_max_age_secs` (60) by then. In each of these cases its log says so, some seconds later. If another
   one has a newer copy, but can't take the place, it takes three seconds longer.
4. Send `CLUSTER FAILOVER` to each of its replicas. It is refused as long as the primary is gone, and the error says what
   that replica has:
   - `it last had everything <n> seconds ago`: take the one with the smallest number.
   - `it has had no connection with its primary yet, and only has what was here before`: that is its own last snapshot, if
     it has a `data_dir`. `LASTSAVE` says when that was, and `DBSIZE` how many keys are there.
   - `it has only got a part of what its primary has`: its last snapshot may be better. If it has one (`dump.manifest` in
     its `data_dir`), start the node again. Then it has that one, and says what is above. Without a snapshot it would have
     nothing after that.
5. Send `CLUSTER FAILOVER FORCE` to the one that you have chosen. It takes the slots as soon as most of the nodes have agreed,
   and the other replicas copy it. Everything that it lacks is lost.
6. When the old primary comes back, it copies the new one, and its own data is gone. If you still want something from it, copy
   its `data_dir` before you start it. If it was only cut off, it may have taken writes until it heard of this.

### Lost raft quorum (no leader)
Symptom: `/readyz` returns `not ready: raft: no leader recognized`, `CLUSTER INFO` says
`cluster_state:fail`, CLUSTER mutators return `-CLUSTERDOWN <message>`, and primaries with replicas
answer `-CLUSTERDOWN The cluster is down`.
1. `ironcache_raft_voters` and `ironcache_raft_is_leader` across nodes -- a majority must be
   up to elect a leader. With N voters you need floor(N/2)+1 alive.
2. `GET /topology` / `CLUSTER INFO` per node to see who is reachable. (`CLUSTER NODES` says `fail?` of all other nodes
   then: without a leader, no node can tell which ones are down.)
3. Look for the WARN `another node can't be reached` in the logs: it says which node, and why (a failed
   `handshake` points at a node with another `cluster_secret`, another `cluster_tls` or another
   version). The cluster bus is the client port + 10000.
4. A primary without replicas goes on. One with replicas refuses its keys, reads as well, from one
   second before `failover_timeout_secs` is over: for all that it knows, the others have given its
   place to a replica (ADR-0039). There is no setting to go on in spite of that. Its data is
   still there, and it serves again as soon as it hears from the majority. Config changes wait for
   a leader, too, so restore the down voters.
5. Do not restart the nodes that still work: a node that starts without a quorum cannot know
   whether its slots are still its own, so it refuses every key with `-CLUSTERDOWN Hash slot not
   served` until it has one.
6. Nodes that have only lost their disks are not gone. Start them again with the same configuration. They ask the others how
   much they know, and once all nodes are up, it takes a few seconds until the one leads them that knows the most. What
   nobody knows any more is lost. If all of them are up, and there still is no leader after a minute, the one that knows the
   most has no vote. It had just been let in, most likely. Then go on with that one, as in the next step.
7. If so many of them are gone for good that there will never be a majority again, one node has to go on without the others:
   1. Make sure that those that are gone stay away, above all if you just can't reach them: switch them off, or take them
      off the network. If they were only cut off, there would be two clusters afterwards, and both would serve the same
      slots.
   2. Send `CLUSTER RECOVER` to one of the nodes that are left. It asks all the others first, for up to 3 seconds. If one of
      them gives a reason against it, nothing is changed, and the error says what it is:
      - `The node <id> ... knows more about the cluster than this one`: send the command to that one. What was decided
        without the node that goes on is lost.
      - `<n> of the <m> nodes with a vote are there`: these can elect a leader. If they do not do that within a few seconds,
        they can't reach each other (step 3 above). Only if you want to give the others up all the same, stop them first.
      - `The node <id> ... belongs to the cluster ...`: that one was sent the command before, and is alone in a new cluster.
        This node has to join it, as in step 5 below.
   3. If it answers `OK`, this node is the only member of a new cluster now (`cluster_raft_id` is another one), and leads it.
      The nodes and slots in `CLUSTER NODES` are the same as before, and all others have the flag `fail` until they are let in.
   4. If that node is a replica of one that is gone, and was not restarted since then, it takes its place by itself after
      `failover_timeout_secs`. If it was, `CLUSTER FAILOVER FORCE` lets it go on with what it has saved
      ([A primary is gone, and no replica takes its place](#a-primary-is-gone-and-no-replica-takes-its-place)).
   5. The other nodes that are left join the new cluster. Stop each of them, and move `ironcache-raft-<port>.log` and, if they
      are there, the same name with `.snap` and `.cfg` out of the `data_dir`, and nothing else: its keys are in other files.
      Start it again, and send `CLUSTER MEET <host> <port>` to the new cluster. Then it has the same slots as before.
   6. Remove those that do not come back (`CLUSTER FORGET <id>`), but first give their slots to somebody else if they still
      have any (DEPLOY.md, "Scale-out").

### The log of other nodes
Symptom: a raft-mode node exits at boot with `the cluster's log in '<log>': it is that of another node, whose id begins with <id>,
and this one's begins with <id>. ...`, or with `the cluster's log in '<log>' belongs to other nodes than those in
cluster_topology. Their ids begin with <ids>. ...`.
1. In the first case, the log says what another node has told the others, for example its vote. They count on that. With it, this
   node would break its own word. In the second case, the log knows none of the nodes in the configuration, not even this one. The
   node would wait for others that do not exist, or that belong to somebody else. So it does not start, and changes nothing.
2. If the server has got the `data_dir` of another node, give it back its own. The keys in that folder are those of the other
   node, too.
3. If the node has got another id than before, or all of them have (`cluster_announce_id`, and `id` in `cluster_topology`), give
   back the ones that they had. The error names the first 16 digits. In the Helm chart, the ids are made of the full name of the
   release (`fullnameOverride`), so a release with another name can't go on with the volumes of the old one.
4. Without a `data_dir`, the log is in the system's folder for temporary files, and has only the port in its name. So a server may
   find the one of another server there that had its port before. Give each server a `data_dir` of its own.
5. Only if you want a new cluster that knows nothing of the old one, move `<log>`, with its `.snap` and `.cfg` if it has these,
   out of the `data_dir` of EVERY node. The keys are in other files, and stay. But the new cluster has the slots of the
   configuration. If slots have moved since that was written, keys end up where nobody looks for them
   ([Keys that nobody can reach](#keys-that-nobody-can-reach)). And a node with a `replica_of` there does not begin it with a
   snapshot: [A node with nothing in its log waits](#a-node-with-nothing-in-its-log-waits), step 3.

### A damaged log of the cluster
Symptom: a raft-mode node exits at boot with `the cluster's log in '<log>': <reason>`, and the
reason is one of these: `it is damaged at byte <n>`, `'<log>.snap' beside it is damaged`, `entry <n>
is neither in it nor in the snapshot beside it`, `it is older than the snapshot beside it`, `it has a
record of a later version at byte <n>`.
1. These files say who is in the cluster and who has which slots, and what this node has voted for
   and confirmed. The others go by that. If the node went on with less, the cluster could
   decide the same thing twice. So it does not start, and changes nothing in the files. (What was being
   written when the power failed is no reason. The node takes it out, since nobody has heard of it, and
   logs `the last write to the cluster's log did not come to its end, so it does not count`.) The keys
   are in other files, `dump.manifest` and `dump-shard-*`, which have nothing to do with this.
2. After `a record of a later version`, start that later version again.
3. If the files come from a backup, the log and its `.snap` have to be from the same one.
4. In all other cases the node gets the log from the others. Move `<log>`, `<log>.snap` and, if it is there, `<log>.cfg` out
   of the `data_dir`, and start the node again with its configuration as it is. It asks the others how much they know. If
   they have a leader, that one tells it everything. If they have none, because there is no majority without this node, all
   of them have to be up. Then it takes part after a few seconds, but votes only for somebody who knows as much as any
   of them. In the end it has the same slots and the same vote as before, and its own keys.
5. If it goes on waiting, its log says for whom, and why:
   [A node with nothing in its log waits](#a-node-with-nothing-in-its-log-waits).
6. If more than one node has a damaged log, do the same with each of them. What none of the others knows is lost: the last
   changes of the cluster may be among that. So compare `CLUSTER NODES` with what you expect.
7. A disk that has damaged one file may damage others. Look for its errors in the log of the system.

### The leader contradicts a node
Symptom: a raft-mode node logs the ERROR `raft: the leader has decided something else than what this node knows
to be decided, so this node does not follow it`. Its `/readyz` says `raft: the leader contradicts what this node
knows to be decided`, and after a few seconds its `CLUSTER INFO` says `cluster_state:fail`.
1. What a majority of the nodes has decided never changes. So most of the others have lost a part of their logs, and have
   gone on without it: somebody has put older files back, or has gone back to version 0.1.0 on one of the nodes, which cuts
   off what it can't read (docs/UPGRADE.md, "From an older release").
2. The node keeps what it knows, and does not hear any more what the others decide. If it has no replicas, it serves its
   keys as before. If it has, it stops, since one of them may take its place.
3. **Do not restart it yet.** After a start it may take over what the leader has without a word, and what the others have
   forgotten is gone for good. First compare `CLUSTER NODES` on this node and on the leader. Where they differ, the
   others have forgotten a change, or have made another one since. Make those again on the leader that still matter.
4. Then restart the node. If it says the same thing again, its snapshot has what the others have forgotten. In that case
   it has to give up its log: [A damaged log of the cluster](#a-damaged-log-of-the-cluster), step 4.

### A node with nothing in its log waits
Symptom: a raft-mode node that is new, or has lost its disk, does not get ready. Its `/readyz` says `raft: no leader
recognized`, its `CLUSTER INFO` says `cluster_raft_id:none`, and its log says why.
1. Such a node can't tell whether the cluster is a new one, or has been there for a long time. If it did not care, it could
   begin a second one beside the first, or help to forget what was decided (ADR-0041). So it asks the nodes in its
   `cluster_topology`, and those that they name, again and again. If they have a leader, that one tells it everything. If
   not, this node has to know how much each of them knows, so it waits until all of them have answered. That is why a new
   cluster only begins once all of its first nodes are up. Later on, a majority is enough.
2. After 5 seconds its log says for which node it waits (`node`, the first 16 digits of an id), and for what reason (`why`).
   For a new cluster that is `raft: there was nothing in the log of this node, so it waits until all nodes in its
   configuration are there, and agree on the cluster that they begin`. If there is a cluster already, and this node belongs
   to it, it is `raft: this node has lost its log, or a part of it, and no leader has told it everything again`. These are
   the reasons:
   - `<host>:<port>: <reason>`: that node can't be asked. The port is the one of its cluster bus (client port + 10000). Is it
     up, and is the address right? It also has to have the same `cluster_secret` and `cluster_tls`, and at least the same
     version: 0.1.0 does not know this question.
   - `<host>:<port>: this is the node <id>`: there is another one at this address.
   - `there are other nodes in its configuration than in this one`: the `cluster_topology` of all first nodes has to name the
     same ones. Correct it where it is wrong, and start that node again.
   - `its configuration gives other slots or replicas to the nodes than this one`: the `slots` and the `replica_of` of each
     of them have to be the same everywhere, too, since whoever leads the new cluster first decides them for all. The order
     of the nodes does not matter, nor does it whether `slots` has one range or several that make the same one. Compare the
     two configurations, correct the one that is wrong, and start that node again.
   - `it waits to be let in by a cluster, and does not begin one`: it has `cluster_raft_joining = true`, which none of the
     first nodes of a cluster may have. Or it has heard of a cluster that it does not belong to. Or it is to be a replica, and
     has keys (step 3). Its log says which of these it is.
   - `it has heard from the node <id> that there is a cluster already`: this node wants to ask that one, too, but can't.
   - `it belongs to the cluster <a>, and the node <b> to <c>`: [A node of another cluster](#a-node-of-another-cluster).
3. After `raft: nobody knows of a cluster, and this node does not begin a new one`: by the `replica_of` in the configuration, this
   node is to be a replica from the beginning, but there is a snapshot with keys in its `data_dir`. A replica gives up all that
   it has for what its primary has, so these keys may be the only copy. Look which of the two nodes has the newer data: `ls -l`
   says when each of them has written its `dump.manifest`. (It is this one if it has taken the place of its primary since the
   configuration was written.) If it is the other one, or nobody needs the keys, move `dump.manifest` and `dump-shard-*` out of
   the `data_dir` of this node, and start it again. Otherwise let the two change places in the `cluster_topology` of all nodes
   (`slots` and `replica_of`), move these files out of the `data_dir` of the other one, and start all nodes again.
4. If a node is gone for good before a new cluster has begun, take it out of the `cluster_topology` of all the others, give
   its slots to one of them there, and start them again. If the cluster has been there before, and too few are left to
   elect a leader: [Lost raft quorum](#lost-raft-quorum-no-leader), step 7.
5. After `raft: there is a cluster already, and this node does not belong to it`, or `raft: this node waits until a cluster
   lets it in`, send `CLUSTER MEET <host> <port>` to any node of the cluster (DEPLOY.md, "Scale-out").
6. A member that has lost its disk only has to be started again. Its `cluster_topology` may be out of date, as long as one of
   the nodes in it is still there: that one names the others. If it goes down before it has got everything back, it knows
   that after the next start, and asks the others again.

### A node of another cluster
Symptom: a raft-mode node logs `raft cluster-bus: a node of another cluster sends messages to this one,
which does not take them`, or `this node belongs to the cluster <a>, not to <b>` as the reason why another
one can't be reached. The nodes do not all have the same `cluster_raft_id` in `CLUSTER INFO`. Or `CLUSTER MEET`
says that the node can't be let in, because it belongs to another cluster, or does not wait to be let in.
1. A cluster gets a number when it begins, and its nodes keep it with their log. They take nothing that another
   cluster says. So there are two clusters here, and each of them knows on its own who belongs to it and who
   has which slots, and has its own keys. Nothing can make one of the two.
2. There are three ways to get there. A node was part of another cluster, or one of its own, and then got a new
   configuration, but has kept its `data_dir`. Or a node has lost its disk, and its configuration did not name any other
   node of its cluster, so it did not ask them, and began one of its own. (That happens to the first node of a cluster that
   had only one at the beginning, so its `cluster_topology` should name the others, too, once they are there.) Or somebody
   has sent `CLUSTER RECOVER` to a node, and the others were not gone.
3. See with `cluster_raft_id` which nodes belong together, and decide which cluster stays. What clients have
   written to the other one is only there. Get it out first if it matters.
4. Stop all nodes that have to change to the other cluster. If the one that they leave goes on without
   them, remove them there (`CLUSTER FORGET <id>`), or it lets them in again.
5. Then one after the other: move the whole `data_dir` of the node away, not only the log, since the keys in
   it are those of the other cluster, too. (But after a `CLUSTER RECOVER` only the log, and its `.snap` and `.cfg`: the
   node had its keys before that.) Start it with a `cluster_topology` that names the nodes of the cluster that stays, and
   itself. If `CLUSTER NODES` there does not have it yet, let it in with `CLUSTER MEET <host> <port>`.
6. A node that has no `cluster_raft_id` yet, but does not wait to be let in either, waits for the nodes in its configuration,
   to begin a cluster with them. So that has to name a node of the cluster that is there:
   [A node with nothing in its log waits](#a-node-with-nothing-in-its-log-waits).

### Full-disk SAVE failure
Symptom: `SAVE` answers with an error, the log says `A SAVE HAS FAILED` with the reason (for
`BGSAVE` and the save policy that is the only place), a stop logs `STOPPED WITHOUT SAVING`, or
`rdb_last_save_time` stops advancing while `rdb_changes_since_last_save` climbs.
1. `df -h <data_dir mount>` -- a full or read-only volume is the usual cause. A save needs room for a
   second snapshot, and each `snapshot-set-aside-*` folder ([Damaged snapshot](#damaged-snapshot))
   takes as much again.
2. `INFO persistence` -- `rdb_last_save_time` (staleness) and `rdb_changes_since_last_save`
   (unsaved dirty keys = your RPO exposure). On Prometheus,
   `ironcache_persistence_last_save_unixtime` and
   `ironcache_persistence_rdb_changes_since_save`.
3. The PREVIOUS committed snapshot stays valid on a failed save (fail-closed), so you do not
   lose the last good dump -- but new writes are not yet durable. Free space / fix the mount,
   then `BGSAVE` and confirm `LASTSAVE` advances.
4. `rdb_last_bgsave_status:ok|err` (INFO `# Persistence`, #549) and
   `ironcache_persistence_last_save_ok` are the explicit signals: `err` and `0` from a failed
   save until the next good one. The chart has the alert `IronCacheSaveFailed`.
5. `/readyz` stays `200`. The server still has all the data, and a full volume often hits all
   nodes at the same time: taking them out of service would make an outage of it.
6. With `cluster_mode = "raft"`, the cluster's log is on the same volume, and a node writes to it at
   every election and every change of the cluster. For that it keeps 1 MB free, in
   `ironcache-raft-<port>.log.reserve`. Its log says when it begins to use this: from then on, there
   is not much time left. If this is used up, too, the node waits, the others can't reach it, and
   its `/readyz` says `503`. A primary with replicas stops then after some seconds, and one of them
   takes its place, if it has room itself. The node does not end, and keeps what it has in memory.
   As soon as there is room, it goes on by itself.

---

## Where to look next

- `DEPLOY.md` -- ports, config keys, the health/metrics endpoint, k8s/Helm probes, the
  persistence/RPO and Raft-formation sections.
- `docs/design/SHUTDOWN.md` -- the graceful-stop contract (SAVE-on-exit, grace timeouts,
  exit codes).
- `docs/design/OBSERVABILITY.md` -- the INFO/SLOWLOG/LATENCY parity and the metric registry.
- `docs/THREAT_MODEL.md` and `SECURITY.md` -- auth/TLS/ACL posture.
- The error catalog source of truth: `crates/ironcache-protocol/src/error.rs`.

# Design: Persistence umbrella (durability tiers, forkless snapshot, on-disk engine)

Issue: #58. Decisions: ADR-0014 (ephemeral default, opt-in snapshot/warm-restart),
ADR-0022 (forkless serialization, no huge pages, no overcommit tuning), ADR-0023
(cold engine: reject RocksDB, adopt a hybrid log). Related: #60 (snapshot), #62
(warm restart), #63 (append-log), #64 (hybrid-log engine), #66 (placement), #65
(cold-engine decision), #67, #34 (storage hooks), #28 (io_uring).

## Goal and scope

IronCache is ephemeral by default (ADR-0014). This spec is the umbrella for the
opt-in durability menu layered on that default: three durability tiers with
honest loss windows, a live loss-visibility metric contract, a fail-closed posture
on persistence error, one shared io_uring write path, and the on-disk layout that
hosts both the snapshot and the cold engine decided in ADR-0023. It does not
re-decide the durability stance (ADR-0014 owns that) or the cold-engine choice
(ADR-0023 owns that); it composes them. Conflicts resolve Efficient over Scalable.

## Design

### Three durability tiers with honest loss windows

- **Tier 0, ephemeral (default).** No persistence on the hot path; loss window on
  crash is the whole dataset, which is the cache contract (ADR-0014). Like Garnet,
  the storage tier, the append-log, and compaction all ship off
  [garnet-storage-tier-default-off] [garnet-aof-default-off]
  [garnet-compaction-default-none], and checkpointing is opt-in rather than
  always-on [garnet-checkpoint-modes].
- **Tier 1, interval / os-buffered.** Writes are buffered and flushed on an
  interval; the loss window is the configured interval plus in-flight buffer. We do
  not advertise a single marketing number: Redis `appendfsync everysec`
  [redis-appendfsync-default] claims a 1 s window but its real worst case is about
  2 s when a background fsync is already in flight
  [redis-everysec-real-worst-case-2s]. We publish the live metric below instead.
- **Tier 2, strict group-commit.** A write is acknowledged only after its record
  is durable; the loss window is zero for acknowledged writes, paid as added ACK
  latency batched by a group-commit window (size is an open question). Whether the
  strict tier blocks the client ACK or pipelines behind `durable_offset` is open.

### durable_offset and fsync-lag metric contract

- The engine exports a monotonic `durable_offset` (the highest log offset known
  fsynced) and a `fsync_lag` gauge (appended-but-not-yet-durable bytes/age), both
  live, both surfaced through the observability registry (#86, fsync-lag is named
  there). This is the honest substitute for a static loss claim, the same reason we
  reject the everysec marketing window [redis-everysec-real-worst-case-2s]; a
  client or operator reads the actual window rather than trusting a label.

### Fail closed on persistence error

- Any persistence write error (fsync failure, ENOSPC, IO error) fails closed:
  IronCache rejects further writes that require that durability tier rather than
  silently degrading. Redis ships RDB checksums and a blocked-write-on-save-error
  default [redis-rdb-compression-checksum-defaults], but a blocked save is not the
  same as fail-closed on every persistence error path; we make the rejection
  explicit so no acknowledged write is silently non-durable. The reject reuses the
  OOM-write contract surface (ADMISSION #137) so clients see a defined error, not
  a stall.

### Shared io_uring write path

- Snapshot, append-log, warm-restart, and cold-tier writes all go through one
  io_uring submission path (#28, RUNTIME) rather than per-feature blocking
  `pwrite`/`fsync`. One back-pressured streaming writer means one place to reason
  about ordering, `durable_offset` advancement, and fail-closed, and it is what
  lets the forkless serializer stream without an RSS spike (below).

### Forkless snapshot and warm restart

- The only snapshot path is the forkless versioned serializer: an epoch cut plus a
  pre-image write-hook gives a consistent point-in-time view with no `fork()` and
  constant extra memory regardless of dataset size
  [dragonfly-forkless-snapshot-mechanism] [dragonfly-snapshot-constant-memory], so
  there is no COW RSS doubling [redis-cow-rss-doubling] and no visible memory spike
  during the snapshot [dragonfly-bgsave-memory-efficiency]. The page-size/overcommit
  consequences of forklessness are ADR-0022. Warm restart writes an mmap state file
  on graceful shutdown and rebuilds in seconds on restart
  [memcached-warm-restart-mmap-sigusr1] (#62); whether it shares one on-disk format
  with the snapshot is open.

### On-disk hybrid-log plus segment/manifest layout

- On disk the durable state is an append-only hybrid log written as fixed-size
  segments tracked by a manifest (the file of record listing live segments and the
  durable cut). The cold tier that backs warm-but-evicted keys on flash is the
  hybrid-log engine decided in ADR-0023: a hot/cold split (F2-style) of a hot log
  in memory and a cold log on disk with a read cache [f2-hot-cold-log-two-tier],
  append-only so there is no compaction tail latency and the design is fast enough
  to be the steady-state engine [faster-peak-throughput]. This spec only states
  that the snapshot, the append-log, and the cold tier share this segment/manifest
  layout and the io_uring writer; the engine internals and the F2-vs-FASTER
  benchmark are ADR-0023 and #64.

### Current implementation: snapshot-only durability and the RPO contract

What ships today is **SNAPSHOT-ONLY** durability (Tier 0 + a partial Tier 1), and it
is important to be honest about the data-loss window (RPO) so operators are not lulled
into a false sense of durability:

- **Durability is via SNAPSHOTS only.** There is **no AOF / append-only file** in this
  build. Data is persisted by an explicit `SAVE` / `BGSAVE` (a forkless per-shard dump
  committed via an fsync'd manifest), or by the periodic save policy when one is
  configured. `CONFIG SET appendonly yes` is therefore **rejected** (it is not silently
  accepted), and `CONFIG GET appendonly` is always `no`. The append-log / hybrid-log
  tiers above remain the roadmap (#63/#64).
- **The default save policy is OFF.** With no `data_dir` configured, persistence is
  entirely off (the ephemeral default, ADR-0014): nothing is ever written and a crash
  loses the whole dataset. Even with a `data_dir` set, the **periodic** save policy
  (`save_interval_secs` / `save_min_changes`, also settable at runtime via
  `CONFIG SET save "<seconds> <changes>"`) **defaults to disabled** -- so until an interval
  is configured, data persists ONLY on an explicit `SAVE` / `BGSAVE` and when the server is
  stopped (`SHUTDOWN`, SIGTERM or SIGINT, see SHUTDOWN.md).
- **The RPO (data-loss window) equals the save interval.** Because the only durable
  points are explicit saves and the periodic cadence, a crash loses every write since
  the last committed snapshot. With the periodic policy enabled the worst-case RPO is
  approximately the configured `save_interval_secs` (plus the tail of writes admitted
  after the last tick); **with the default OFF policy and no explicit save, the RPO is
  UNBOUNDED** (the entire keyspace can be lost). `CONFIG GET save` reports the real
  active policy (empty when off), `LASTSAVE` / INFO `# Persistence` `rdb_last_save_time`
  report the last committed save time (seeded on boot from the loaded snapshot), and
  INFO `rdb_changes_since_last_save` reports how many writes are currently at risk -- so
  the live loss window is observable rather than guessed. The zero-RPO strict tier
  (Tier 2 above) is still roadmap.
- **A save that did not happen is never reported as done.** `SAVE` and `BGSAVE` are an
  error without a `data_dir` and while another save runs (which may have begun before the
  client's last writes). For a `BGSAVE` in a transaction, the save begins when that is over
  (`Background saving scheduled`, as in Redis). A failed save of any kind is an `ERROR` in the
  log, and shows in INFO `rdb_last_bgsave_status` and `ironcache_persistence_last_save_ok`
  until the next good one. Writes that come during a save stay in
  `rdb_changes_since_last_save` after it.

### How a save goes: frozen tables, a thread per shard, small buffers (#571, #588)

1. **Freeze.** A shard keeps its keys in many small tables (256 for each database), each behind an `Arc`. A
   save takes a reference to every one of them (`ShardStore::freeze`). That copies no keys, so it is over
   at once.
2. **Write.** Each shard has a thread for its save, `ic-persist-<n>`. It writes one key after the other to
   the file of the shard, through a buffer of 256 KB. As soon as it has written a table, it lets go of it.
3. **Serve.** Meanwhile the shard goes on serving. Before it changes a table that the save still needs, it
   makes a copy for itself and leaves the old one to the save.
4. **Commit.** When all shards have written their files, the manifest is replaced (next section).

- **Memory.** A save needs the buffers, and a second copy of the tables that clients write to before the
  save is through with them. If they write everywhere at once, that is as much again as the data. If they do
  not write, it is next to nothing, however large the data or a single key is. `maxmemory` does not include
  the old copies (ADR-0034), so room for them has to be left beside it.
- **Consistency is deliberately fuzzy between shards.** The file of a shard has its keys as they were at one
  moment, the freeze. But the shards do not freeze at the same moment, so a snapshot can have a write to one
  shard and lack an earlier one to another. IronCache is a **cache**: a restore point that is only
  approximately one moment, and never holds up a request, is worth more than an exact one for which all shards
  would have to stop. No durability is promised for transactions across keys. This is a conscious decision
  (#571).
- **Crash-safety does not depend on that.** The **manifest is written LAST** (tmp -> fsync -> rename, after
  every per-shard file is durable), and no save touches the files of the one before, so a start loads a
  complete snapshot, this one or the prior one, never a half-written file or a mix of the two.

A shard's file has a header (what kind of file it is, its format version, the shard) and then one record after
the other: the database, a length, and the key with its value, encoding and deadlines, in the form in which
replication sends it. The CRC of all that is in the manifest. A record of 4 GiB or more has `0xFFFFFFFF` for its
length, and the real one in the next 8 bytes. A file with such a record has format version 2, which older versions
do not read. All others have version 1.

### Only what has changed: deltas (#676)

With `snapshot_deltas` (off by default) most saves only write what has changed since the save before, so they are
smaller and faster. Each shard writes the keys that have changed, with the value that they have now, or that they
are gone. A start loads the last full save, and then the small ones that were built on it, one after the other.

- **What has changed** is known to the store, because the save *follows* it (`ironcache-store/src/follow.rs`), as
  a live upgrade does. It keeps a list of names for each follower. A save takes the list at the moment when it
  freezes the tables, and writes what they have for these keys.
- **`FLUSHALL`, `FLUSHDB` and `SWAPDB`** are more than such a list can say, so the next save is a full one. Only a
  database that has less than an eighth of all keys is emptied key by key, because then a full save would be much
  more work.
- **The list is limited** to an eighth of the memory that the data takes, but at least 1 MB and at most 64 MB for
  each shard, which is enough for about a million names. If it gets longer, the next save is a full one.
- **The other full saves** are the first one after a start, the one after a save that has failed or was only for a
  handoff, and every ninth one.

### Every save has its own files (ADR-0035)

A save must not damage the snapshot before it, whatever goes wrong and whenever:

1. The save takes an id that no file in the directory has. Each shard writes
   `dump-shard-<n>-<id>.icss`, a delta `dump-shard-<n>-<id of its full save>-delta-<k>.icsd`
   (tmp -> fsync -> rename).
2. `dump.manifest` is replaced. It names the files and their CRCs, so this one rename makes them the
   snapshot. The directory is fsynced, and only a confirmed rename counts.
3. Every `dump-shard-*` file that the manifest does not name is deleted.

Until step 2 the snapshot is the old one, and after it the new one, both complete. A save that fails
deletes what it has written. What a crash leaves behind is deleted at the start of the next save. A disk
needs room for two snapshots.

- **Before the first save** in a directory there is a manifest that names no files. So files without a
  manifest always mean that the manifest was lost.
- **Older versions** wrote `dump-shard-<n>.icss` in every save. Load takes the names from the manifest, so
  each version reads the files of the other. The next save replaces them.
- **Another server** with the same directory would delete these files in step 3, as its manifest does not name them. So a
  server locks the directory before it reads anything there, and a second one does not start (`data_dir.rs`).
- **A live upgrade** (LIVE_UPGRADE.md) has two processes with one directory. The old one does not save as long as
  the new one is there. The new one writes everything that it gets, a full file for each shard and small ones with
  what changes later, and makes them the snapshot before the old one hears that it may stop. If the old one goes on
  instead, it has ended the new one before, and deletes its files.
- `SnapshotDir` (`ironcache-persist`) is the only code that picks names, writes the manifest and deletes.
- **The manifest has the oldest version that has room for what is in it,** so that older versions of IronCache can read
  as much as possible: 1 for full files only, 2 if there are deltas, and 3 if it says how far the node was. The snapshot
  of a primary with replicas does that, with the number of its run and its position in it. After a crash this node has to
  find out whether a replica has more (ADR-0038). The numbers are read before the shards freeze their tables, so the
  snapshot has at least as much as they say. In the last save of an orderly stop it is exactly that.

### A damaged snapshot is set aside (ADR-0035)

Load skips a file that is damaged or missing, so the server has less than the snapshot had, and its next
save would replace what is left of it. Therefore a start reads all files once before the shards load them
(`check_snapshot`, next section):

- Each **problem** is an error in the log: the manifest is damaged, missing, or of a newer version, a file is
  damaged or missing or cannot be read, or it has keys in databases that the server does not have. The start
  goes on with the rest, or not at all if there is no rest and `refuse_empty_start_on_version_mismatch` is
  set. INFO has `snapshot_load_status:incomplete`. `/readyz` does not fail: that would not bring the data
  back, and would take the rest away, too.
- **Before a save may replace such a snapshot**, all its files are in `snapshot-set-aside-<id>/`, as hard links,
  or as copies where the file system has none. If that is not possible, the save fails. The start does it,
  and if it could not, the next save does. A save also looks at the manifest first, in case it has been
  damaged while the server was running.
- The id comes from the names, sizes and times of the files, so further starts use the same folder. Nobody
  deletes the folder but the operator.

### How a start goes

1. **Check** (`check_snapshot`). All cores together read all files once. That finds what is damaged, and which
   shards of this server have keys in which file.
2. **Load** (`load_shard`). Each shard reads the files with keys for it, and takes only those. If the server has
   as many shards as before, that is just the file that the same shard has written, so the shards together
   read the snapshot once. With another number, most shards read more than one file.

Both go through the files with small buffers, so a start needs little more memory than the data takes
afterwards. A hash, a set or a sorted set is put together element by element in its final form, so the time for it
only grows with its size. The same code reads what a replica gets from its primary.

### The save-backpressure throttle has no effect any more (#577)

`save-backpressure-percent` made the shard sleep between the steps in which it copied its keys for a save.
Since #588 it copies none, so nothing uses the setting. `CONFIG SET` still takes it (1 to 100), so that
setups which have it do not fail.

It would not be worth reviving. It was meant to cut the p99.9 latency during a save, which was 3.5s on a c7g. But
at 25 percent that became 6.8s, and at 10 percent 16.75s: a slower save is in the way for longer. What has helped
instead:

- The frozen tables (#588), for the copying was done by the serving core: 3.5s -> 291ms.
- Not to keep the other shards waiting (#742). Each shard had handled its part of the save in the loop that
  also handles the commands from other shards. Now it has a task of its own: 794ms -> 30ms, not far from the
  19ms of Dragonfly.

For a while the memory bandwidth of the machine was believed to be the limit. Measurements have disproved that
(#676). docs/bench/TAIL_LATENCY.md has the figures, and CONFIG.md says what a dedicated core for the save does.

## Open questions

- Group-commit batching window for the strict tier (latency vs syscall amortization).
- Whether warm-restart mmap and forkless snapshot share one on-disk format or two.
- Segment size and manifest compaction cadence for the append-log (#63).
- Does the strict tier block the client ACK or pipeline behind `durable_offset`?

## Acceptance and test hooks

- Forkless snapshot is the only snapshot path; no fork+COW code exists, asserted
  structurally.
- Storage tier, append-log, and compaction are verified off by default
  [garnet-storage-tier-default-off] [garnet-aof-default-off]
  [garnet-compaction-default-none], matching the Tier-0 ephemeral posture.
- Three named tiers each have a documented loss window, and an injected fsync
  failure makes the next durability-requiring write fail closed (no silent loss).
- `durable_offset` and `fsync_lag` are exported live and advance only past a real
  fsync; a fault-injection test shows lag rising and the offset frozen.
- Snapshot, append-log, and cold-tier writes all flow through the shared io_uring
  path (#28); a no-blocking-pwrite lint guards it.

## References

- ADR-0014, ADR-0022, ADR-0023, ADR-0035; issues #58, #60, #62, #63, #64, #66, #65, #67,
  #34, #28, #86, #137, #571, #577, #576.
- Claims: [dragonfly-forkless-snapshot-mechanism], [dragonfly-snapshot-constant-memory],
  [dragonfly-bgsave-memory-efficiency], [redis-cow-rss-doubling],
  [garnet-storage-tier-default-off], [garnet-aof-default-off],
  [garnet-compaction-default-none], [garnet-checkpoint-modes],
  [redis-appendfsync-default], [redis-everysec-real-worst-case-2s],
  [redis-rdb-compression-checksum-defaults], [memcached-warm-restart-mmap-sigusr1],
  [f2-hot-cold-log-two-tier], [faster-peak-throughput].

# Design documents

How the parts of the server work, and why. The decisions themselves are in the
[Architecture Decision Records](../adr/INDEX.md). Many of these documents were written before there was any
code, and not everything was built, or not in that way. So this list has three parts, and what was built in
another way or not at all says so at its top. Citations of claims are checked in CI by
[`check-prior-art-claims.sh`](../../scripts/ci/check-prior-art-claims.sh).

## What is there

Clients and commands

- [PROTOCOL.md](PROTOCOL.md): RESP2 and RESP3, how requests are read and replies written, what a connection
  remembers, and in which order a command can be refused (#15).
- [ERRORS.md](ERRORS.md): the texts of the errors (#18).
- [HARDENING.md](HARDENING.md): the limits for what a client may send (#138).
- [ADMISSION.md](ADMISSION.md): `maxclients`, output buffers, and what happens when the memory is full (#137).
- [CONNECTION_LIFECYCLE.md](CONNECTION_LIFECYCLE.md): idle clients, clients that are gone, and what is freed when a
  connection ends (#140).
- [COMMANDS.md](COMMANDS.md): strings, lists, hashes, sets and sorted sets (#128). What is missing is in
  [COMMAND_COVERAGE.md](../COMMAND_COVERAGE.md).
- [KEYSPACE.md](KEYSPACE.md): commands for all types, `SCAN` and its promise, `DUMP`/`RESTORE` (#129).
- [BITMAPS.md](BITMAPS.md): `SETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`, `BITFIELD` (#131).
- [HYPERLOGLOG.md](HYPERLOGLOG.md): the same bytes as in Redis (#115).
- [TRANSACTIONS.md](TRANSACTIONS.md): `MULTI`/`EXEC`/`WATCH`, also with keys of several shards (#19).
- [BLOCKING_COMMANDS.md](BLOCKING_COMMANDS.md): `BLPOP` and the others, `WAIT` (#130).
- [SERVER_PUSH.md](SERVER_PUSH.md): Pub/Sub and keyspace notifications (#20, #108).
- [CLIENT_TRACKING.md](CLIENT_TRACKING.md): clients that keep copies hear when a key changes (#21).
- [ADMIN_COMMANDS.md](ADMIN_COMMANDS.md): `CLIENT`, `COMMAND`, `RESET` (#150).
- [TROUBLESHOOTING_COMMANDS.md](TROUBLESHOOTING_COMMANDS.md): `MEMORY`, `LATENCY` (#151).

Keys and memory

- [STORAGE_API.md](STORAGE_API.md): the few functions by which the commands reach the data (#34).
- [DASHTABLE.md](DASHTABLE.md): the table of the keys (#285).
- [OBJECT_LAYOUT.md](OBJECT_LAYOUT.md): what one key takes (#111).
- [COLLECTIONS.md](COLLECTIONS.md): what hashes, sets and sorted sets are made of (#113), with
  [ZSET_LARGE.md](ZSET_LARGE.md) for the order of a sorted set (#134) and [LIST_LARGE.md](LIST_LARGE.md) for lists (#135).
- [OBJECT_ENCODING_MAPPING.md](OBJECT_ENCODING_MAPPING.md): what `OBJECT ENCODING` says (#40).
- [EVICTION.md](EVICTION.md): the policies, and how the keys to evict are found (#48, #50).
- [EXPIRATION.md](EXPIRATION.md): deadlines and timers (#51).

Shards, threads and the network

- [RUNTIME.md](RUNTIME.md): one thread for each shard, and nothing shared (#25).
- [COORDINATOR.md](COORDINATOR.md): commands with keys of other shards (#107).
- [IOURING_DATAPATH.md](IOURING_DATAPATH.md): io_uring for the network on Linux (#28).

Saving, stopping, starting

- [PERSISTENCE.md](PERSISTENCE.md): snapshots, what they cost, and what can be lost (#58).
- [SHUTDOWN.md](SHUTDOWN.md): what happens when a server is stopped (#139).
- [UPGRADE.md](UPGRADE.md): `ironcache upgrade` (#83).
- [LIVE_UPGRADE.md](LIVE_UPGRADE.md): a new process takes over from the running one (#391).

Clusters and replicas

- [CLUSTER_CONTRACT.md](CLUSTER_CONTRACT.md): what clients see of a cluster: slots, `MOVED`, `CLUSTER` (#70).
- [CONTROL_PLANE.md](CONTROL_PLANE.md): how the nodes agree on who is a member and who has which slot (#73).
- [REPLICATION.md](REPLICATION.md): how a replica copies its primary, failover, slots that move, and what can be
  lost (#77).
- [REPLICA_READ.md](REPLICA_READ.md): reading from replicas (#147).
- [REBALANCE_APPLY.md](REBALANCE_APPLY.md): many slots with one command (#371).
- [SLOT_KEY_ENUMERATION.md](SLOT_KEY_ENUMERATION.md): the keys of a slot (#371).

Operation and security

- [CLI_BINARY.md](CLI_BINARY.md): the program and its subcommands (#81).
- [CONFIG.md](CONFIG.md): the file, the environment, `CONFIG GET`/`SET`/`REWRITE` (#85).
- [OBSERVABILITY.md](OBSERVABILITY.md): `INFO`, `SLOWLOG`, `LATENCY`, Prometheus (#86, #152).
- [AUTH.md](AUTH.md): passwords (#104).
- [ACL.md](ACL.md): users and their rights (#106).
- [TLS.md](TLS.md): encrypted connections, and the secret of a cluster (#105).
- [SECRETS.md](SECRETS.md): how passwords stay out of logs, and what protects them in memory (#145). The adversary
  model is in [THREAT_MODEL.md](../THREAT_MODEL.md) (#142).
- [SUPPLY_CHAIN.md](SUPPLY_CHAIN.md): the checks of the dependencies (#144).
- [PERF_REGRESSION_GATE.md](PERF_REGRESSION_GATE.md): each pull request is compared with the version before (#159).

## Built in another way, or only partly

- [HASHTABLE.md](HASHTABLE.md): the index that the default one has replaced. It can still be built (#35).
- [ENCODINGS.md](ENCODINGS.md): short forms for numbers and strings (#112).
- [SNAPSHOT.md](SNAPSHOT.md): snapshots with a version in each entry (#60). See PERSISTENCE.md.
- [RUNTIME_ABSTRACTION.md](RUNTIME_ABSTRACTION.md): the interface for several runtimes (#27).
- [MIGRATION.md](MIGRATION.md): the first design for moving slots (#75). See REPLICATION.md, and ADR-0046.
- [NODE_LIFECYCLE.md](NODE_LIFECYCLE.md): how a node joins and leaves, with gossip (#149). See CONTROL_PLANE.md.
- [REPL_FIDELITY.md](REPL_FIDELITY.md): what a primary knows about its replicas (#365). See REPLICATION.md.
- [DISTRIBUTION.md](DISTRIBUTION.md): the way from one node to many (#68).
- [PACKAGING.md](PACKAGING.md): archives, images, the unit for systemd, Homebrew (#84).
- [TESTING.md](TESTING.md), [DIFFERENTIAL_TESTING.md](DIFFERENTIAL_TESTING.md),
  [PROPERTY_TESTING.md](PROPERTY_TESTING.md) and [CLIENT_DRIVER_MATRIX.md](CLIENT_DRIVER_MATRIX.md): plans for the tests
  (#95, #97, #98, #158). What there is is in [PRODUCTION_READINESS.md](../PRODUCTION_READINESS.md).
- [BENCHMARK.md](BENCHMARK.md): the plan for the benchmarks (#8). The results are in [docs/bench](../bench).

## Not built

- [COMPRESSION.md](COMPRESSION.md), [COMPRESSION_MUTATION.md](COMPRESSION_MUTATION.md),
  [COMPRESSION_ADVISOR.md](COMPRESSION_ADVISOR.md) and [DICTIONARIES.md](DICTIONARIES.md): compressed values
  (#52, #56, #92, #55).
- [TIERED_STORE.md](TIERED_STORE.md) and [HYBRIDLOG_ENGINE.md](HYBRIDLOG_ENGINE.md): values on an SSD (#66, #64).
- [DURABLE_LOG.md](DURABLE_LOG.md): a log of all writes, like `appendonly` in Redis (#63).
- [WARM_RESTART.md](WARM_RESTART.md): a restart that keeps the memory (#62).
- [DISK_IO.md](DISK_IO.md): io_uring for files (#67).
- [AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md): encrypted files (#143).
- [DEFRAG.md](DEFRAG.md): active defragmentation (#43).
- [WTINYLFU.md](WTINYLFU.md): a filter that keeps rarely used keys out (#49).
- [ADVISOR.md](ADVISOR.md), [ADVISOR_SAFETY.md](ADVISOR_SAFETY.md), [ADVISOR_AUDIT.md](ADVISOR_AUDIT.md) and
  [ADVISOR_PROMOTION.md](ADVISOR_PROMOTION.md): a part of the server that tunes the rest (#126, #91, #153, #154).
- [EVICTION_ORACLE.md](EVICTION_ORACLE.md): the best possible hit ratio, to compare with (#93).
- [MEMBERSHIP.md](MEMBERSHIP.md): gossip between the nodes (#74).
- [REBALANCING.md](REBALANCING.md): slots that move by themselves (#148).
- [JEPSEN_PLAN.md](JEPSEN_PLAN.md): tests with Jepsen (#99).

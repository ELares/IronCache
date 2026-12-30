# ADR index

Every accepted or proposed Architecture Decision Record, and the `[DECISION]`
issue it resolves. Format and rules: [README.md](README.md). Open decisions are
in [OPEN.md](OPEN.md); research questions in [QUESTIONS.md](QUESTIONS.md).

| ADR | Title | Status | Issue |
| --- | --- | --- | --- |
| [0001](0001-adopt-adrs-and-tenet-conflict-order.md) | Adopt ADRs and the ranked-tenet conflict order | Accepted | #4 |
| [0002](0002-shared-nothing-thread-per-core.md) | Shared-nothing thread-per-core concurrency model | Accepted | #24 |
| [0003](0003-design-for-determinism.md) | Design the runtime for determinism (DST) | Accepted | #31 |
| [0004](0004-memory-reclamation-backbone.md) | Memory-reclamation backbone | Accepted | #33 |
| [0005](0005-per-shard-unsynchronized-map.md) | Per-shard unsynchronized map | Accepted | #36 |
| [0006](0006-default-allocator-and-accounting.md) | Default allocator (jemalloc) and memory accounting | Accepted | #41 |
| [0007](0007-memory-ceiling-and-eviction-on-by-default.md) | Memory ceiling + eviction on by default | Accepted | #45 |
| [0008](0008-default-eviction-policy-s3fifo.md) | Default eviction policy is S3-FIFO | Superseded by 0032 | #46 |
| [0009](0009-compatibility-tiering.md) | Compatibility tiering (Tier 0-4), behavioral equivalence | Accepted | #16 |
| [0010](0010-transaction-and-scripting-surface.md) | Transaction + scripting surface scope (between shards see 0033) | Accepted | #30 |
| [0011](0011-single-node-first-slot-ready.md) | Single-node-first, slot-ready layout | Accepted | #69 |
| [0012](0012-scale-out-targets.md) | Headline scale-out targets | Accepted | #146 |
| [0013](0013-advisor-default-posture.md) | Advisor default posture (shadow/off) | Accepted | #155 |
| [0014](0014-durability-stance.md) | Durability stance (ephemeral default) | Accepted | #59 |
| [0015](0015-default-value-codec.md) | Default value codec (zstd low) | Accepted | #53 |
| [0016](0016-headline-efficiency-metrics.md) | Headline metrics (per-core, memory-at-hit-ratio) | Accepted | #7 |
| [0017](0017-per-tenet-acceptance-gates.md) | Per-tenet acceptance targets and release gates | Accepted | #157 |
| [0018](0018-encoding-conversion-thresholds.md) | Fixed encoding-conversion thresholds | Accepted | #37 |
| [0019](0019-resp3-reply-shaping.md) | RESP3 reply-shaping policy and error fidelity | Accepted | #17 |
| [0020](0020-cli-dispatch-and-signing.md) | CLI mode dispatch (clap) and artifact signing (minisign) | Accepted | #82 |
| [0021](0021-c-bound-zstd-vs-pure-rust.md) | C-bound zstd default, pure-Rust behind a feature | Accepted | #54 |
| [0022](0022-thp-snapshot-stance.md) | THP and snapshot stance (forkless serialization, no huge pages, no overcommit tuning) | Accepted | #44 |
| [0023](0023-cold-tier-engine.md) | Cold-tier engine (reject RocksDB/LSM, adopt hybrid log) | Accepted | #65 |
| [0024](0024-geo-command-scope.md) | Geo command family scope (non-goal for v1) | Accepted | #133 |
| [0025](0025-cluster-partition-count.md) | Cluster keyspace partition count (16384 dual-purpose unit) | Accepted | #72 |
| [0026](0026-replication-consistency-model.md) | Default replication and consistency model (async primary/replica plus WAIT) | Accepted | #76 |
| [0027](0027-hand-rolled-env-respecting-raft.md) | Hand-rolled, Env-respecting Raft, verified in deterministic simulation | Accepted | #73 |
| [0028](0028-streams-non-goal-reevaluation.md) | Re-evaluate the Streams non-goal after v1 (stay deferred) | Accepted | #418 |
| [0029](0029-vector-similarity-search-scope.md) | Off-path vector similarity search scope (decline a native type for now) | Accepted | #415 |
| [0030](0030-probabilistic-membership-types.md) | Probabilistic membership types beyond HLL (adopt Bloom-first, staged) | Accepted | #416 |
| [0031](0031-native-json-document-type.md) | Native JSON document type scope (decline in the core binary for now) | Accepted | #417 |
| [0032](0032-eviction-by-clock-hand.md) | Eviction by a clock hand over a usage counter (supersedes 0008) | Accepted | #46 |
| [0033](0033-key-locks-for-cross-shard-transactions.md) | Transactions over several shards lock their keys | Accepted | #30 |
| [0034](0034-counting-memory-by-its-real-cost.md) | Shards count what their data really costs, and the node adds it up (amends 0006) | Accepted | #118 |
| [0035](0035-every-save-has-its-own-files.md) | Every save has its own files | Accepted | #60 |
| [0036](0036-a-replica-copies-a-whole-node.md) | A replica copies a whole node | Accepted | #77 |
| [0037](0037-a-replica-gets-what-has-changed.md) | A replica gets what has changed, not a log of writes | Accepted | #77 |
| [0038](0038-a-restarted-primary-asks-its-replicas.md) | A primary that was started again asks its replicas first | Accepted | #77 |
| [0039](0039-a-primary-that-is-cut-off-stops-first.md) | A primary that is cut off stops before a replica takes its place | Accepted | #77 |
| [0040](0040-the-log-says-who-the-members-are.md) | The log says who the members of a cluster are | Accepted | #149 |
| [0041](0041-a-node-without-a-log-asks-the-others-first.md) | A node with nothing in its log asks the others first | Accepted | #149 |
| [0042](0042-a-primary-hands-over-its-place-itself.md) | A primary hands over its place itself | Accepted | #77 |
| [0043](0043-a-primary-that-is-stopped-gives-its-place-away.md) | A primary that is stopped gives its place to a replica first | Accepted | #139 |
| [0044](0044-the-newest-copy-takes-over.md) | The replica with the newest copy takes over | Accepted | #77 |
| [0045](0045-an-old-copy-does-not-take-over.md) | A replica with an old copy does not take over on its own | Accepted | #77 |
| [0046](0046-the-owner-of-a-slot-gives-it-away-itself.md) | The owner of a slot gives it away itself | Accepted | #75 |
| [0047](0047-a-scan-goes-in-the-order-of-the-tables.md) | A scan goes through the keys in the order of the tables | Accepted | #129 |
| [0048](0048-a-large-sorted-set-counts-its-members.md) | A large sorted set is a table and a tree that counts its members | Accepted | #134 |
| [0049](0049-replicas-go-on-after-a-failover.md) | After a failover, the other replicas go on with what they have | Accepted | #77 |

As `[DECISION]` issues close, each adds its row here and its `NNNN-*.md` record.
The numbering is monotonic and never reused, even after supersession.

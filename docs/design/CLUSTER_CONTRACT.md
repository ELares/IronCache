# Design: Redis-Cluster-compatible client wire contract

Issue: #70. Decisions: ADR-0025 (internal partition count decoupled from the
16384 compatibility slots, #72/#71), ADR-0011 (single-node-first, slot-ready
layout), ADR-0012 (scale-out targets). Related: #71 (internal shard map), #11
(snapshot mechanics), #147 (replica-read routing), #68 (clustering parent).

## Goal and scope

IronCache must look like a Redis Cluster to any unmodified client that already
speaks the protocol, so an off-the-shelf redis-cli, go-redis, lettuce, or ioredis
routes reads and writes without changes. This spec fixes the client-visible wire
contract only: the 16384-slot space, CRC16/XMODEM slotting, hash-tag co-location,
the CROSSSLOT rejection, MOVED/ASK redirection, the CLUSTER SLOTS / CLUSTER SHARDS
topology projection, and sharded Pub/Sub slot routing. It renders the partition
model committed in ADR-0025: the internal shard/migration unit (#71/#72) is owned
there and may be finer than 16384; this layer translates it up to the fixed
client view. Out of scope: the internal shard map (#71), snapshot/migration
mechanics (#11), membership and consensus (#73), and replica-read
routing (#147).

## Design

### Slot space and hashing

- The wire slot space is exactly 16384 slots [redis-cluster-16384-slots], adopted
  verbatim; a key's slot is CRC16(key) mod 16384 using the XMODEM CRC16 variant
  (poly 0x1021, init 0x0000, no reflection, no output XOR)
  [redis-cluster-crc16-xmodem]. The bitwise form CRC16(key) & 0x3FFF is identical
  [redis-cluster-hash-slots-16384]. Any other hash desyncs every client, so no
  alternative is offered. The 16384 count is kept on the wire even when the
  internal partition map is finer (ADR-0025); 16384 was chosen upstream to keep
  the gossip served-slots bitmap at 2 KB [redis-cluster-why-16384], and IronCache
  keeps the number for client compatibility, not for that gossip reason.

### Hash tags and CROSSSLOT

- Hash tags co-locate keys: only the substring between the first `{` and the
  first following `}` is hashed, and only when at least one character lies between
  them [redis-cluster-hash-tags][redis-cluster-hash-tag-rule]. The fallbacks are
  adopted exactly: a missing brace, or an empty `{}` with nothing between the
  braces, hashes the whole key (so `foo{}` and `foo` hash by the whole key, while
  `{user1000}.following` and `{user1000}.followers` share a slot). A multi-key
  command whose keys do not all resolve to one slot is rejected with the CROSSSLOT
  error rather than scattered [redis-cluster-hash-tags]; best-effort scatter is
  rejected because it violates the client's atomicity expectation. The CROSSSLOT
  string is drawn from the canonical error catalog (ERRORS.md).

### MOVED / ASK redirection

- Redirection is client-side. A node returns MOVED <slot> <host:port> when a slot
  is permanently relocated, and the client updates its cached slot map; it returns
  ASK <slot> <host:port> during an in-flight move, and the client retries only
  that one query at the target after sending ASKING, without updating its map
  [redis-cluster-moved-ask]. MOVED, ASK, and CROSSSLOT are RESP error frames
  carried over the wire framing in PROTOCOL.md. With Raft there is no ASK: the owner
  of a slot has all its keys until it has moved, and the new node copies them
  (REPLICATION.md, "Slots that move"). Without Raft an operator moves the keys by
  hand, and there it is as in Redis. Proxy-side rerouting that hides
  moves is rejected: it defeats the client-side slot cache the contract feeds.

### CLUSTER SLOTS / CLUSTER SHARDS projection

- CLUSTER SLOTS and CLUSTER SHARDS are computed on demand from internal state, not
  stored as a second source of truth. The translation layer coalesces contiguous
  internal partitions (ADR-0025) into the 16384-slot ranges the client expects, so
  the projection always renders the full 16384-slot space regardless of internal
  granularity. The nodes, the slots and who copies whom are what the log of the cluster says
  (CONTROL_PLANE.md). There is no gossip as in Redis. Which of the nodes are down is not in the log: the leader
  says it to the others (CONTROL_PLANE.md, "Who notices that a node is gone").
  Replica role/health fields in CLUSTER SHARDS depend on the replication model,
  which serves replica reads via asynchronous replication
  [redis-cluster-async-replication]; the read-routing half is specified in #147.

### Sharded Pub/Sub routing

- `SPUBLISH`, `SSUBSCRIBE` and `SUNSUBSCRIBE` with names route by the same CRC16/XMODEM slotting as
  keys [redis-cluster-crc16-xmodem], so a channel is at the node that has the key of the same name, and
  a message stays there [sharded-pubsub-7.0]. A node without the slot answers `-MOVED`, nobody has it:
  `-CLUSTERDOWN Hash slot not served`, names of several slots: `-CROSSSLOT`. In a transaction an
  `SPUBLISH` is checked when it is queued and again at `EXEC`, like a key.
- When a slot leaves a node, each client that listens there to a channel of the slot gets what came
  before and then a push `sunsubscribe <channel> <how many it still has>`, as in Redis. So it knows that
  it has to look for the channel elsewhere. The node looks every 100 ms. (If the node is lost, the
  connection is, too.)
- `SUBSCRIBE`, `PSUBSCRIBE` and `PUBLISH` have nothing to do with slots, and any node takes them. With Raft, a
  message goes to those who listen at any node (SERVER_PUSH.md, "Between the nodes of a cluster").

## With and without a cluster

- With `cluster_enabled = false`, which is the default, every `CLUSTER` subcommand is refused with
  `-ERR This instance has cluster support disabled`, as in Redis. Only a subcommand that does not exist, or has the
  wrong number of words, is refused before that.
- A node without a topology has no slots, as in Redis. A key whose slot belongs to no node is refused with
  `-CLUSTERDOWN Hash slot not served`. In raft mode a node that has just started gives the same answer until it
  has heard which slots it has (CONTROL_PLANE.md).
- With Raft (`cluster_mode = "raft"`) the nodes decide together about every change, so a change at one node holds for
  all. Without it (`static`), `MEET`, `ADDSLOTS`, `DELSLOTS`, `SETSLOT`, `FLUSHSLOTS`, `FORGET`, `BUMPEPOCH` and
  `SET-CONFIG-EPOCH` only change what the asked node believes, and has to be told to each of them. What needs an
  agreement (`REPLICATE`, `FAILOVER`, `RECOVER`, `MIGRATESLOTS`, `CANCELSLOTMIGRATIONS`, `REBALANCE APPLY`) is refused
  there with `-ERR CLUSTER <SUBCOMMAND> needs a cluster whose nodes decide together (cluster_mode = "raft")`.

What is different from Redis:

- `CLUSTER FLUSHSLOTS` also works if there are still keys. In Redis that is an error.
- `CLUSTER RESET` does not exist (`-ERR CLUSTER RESET is not supported`).
- With Raft there is no `ASK` (above), and `CLUSTER BUMPEPOCH` always replies `+STILL <epoch>` and changes nothing: the
  epoch is the number of the last change that the nodes have agreed on.
- Without Raft, a `PUBLISH` only reaches those who listen at the same node, because the nodes have no connections
  to each other. In Redis it reaches the clients of all nodes, and so it does here with Raft. For the same reason
  `redis-cli --cluster create` can't be used without Raft: it waits for the nodes to hear of each other, and they
  never do.
- A replica sends whoever asks for a sharded channel to its primary. In Redis one can listen there, too.
- A transaction may have keys and sharded channels of several slots, if the node has all of them. In Redis
  its `EXEC` is refused with `-CROSSSLOT`.

`CLUSTER INFO` and `CLUSTER NODES` are verbatim strings (`txt`) in RESP3, as in Redis.

## Acceptance and test hooks

- CRC16/XMODEM slot assignment matches a reference Redis Cluster bit-for-bit
  across a key corpus, including hash-tagged and empty-/missing-brace keys.
- With `cluster_enabled = false`, every CLUSTER subcommand (including KEYSLOT/INFO/
  SLOTS) returns `-ERR This instance has cluster support disabled`.
- Unmodified redis-py, go-redis and ioredis route reads and writes with
  no errors against a running IronCache.
- A cross-slot multi-key command returns CROSSSLOT; a hash-tag-co-located one
  succeeds, as in Redis.
- MOVED and ASK responses drive correct client map refresh and one-shot ASKING
  retry.
- CLUSTER SLOTS / CLUSTER SHARDS always render exactly 16384 slots regardless of
  the internal partition granularity (ADR-0025).
- `SSUBSCRIBE` and `SPUBLISH` only work at the node with the slot of the channel, and whoever listens hears it when
  the slot goes to another one (`crates/ironcache/src/serve_pubsub_cmd.rs`, `crates/ironcache/tests/replicas.rs`,
  `shard_owners_mode.rs`).

## References

- ADR-0025, ADR-0011, ADR-0012; issues #70, #71, #72, #11, #147, #73, #74, #68;
  specs CONTROL_PLANE.md, PROTOCOL.md, ERRORS.md.
- Claims: [redis-cluster-16384-slots], [redis-cluster-crc16-xmodem],
  [redis-cluster-hash-slots-16384], [redis-cluster-hash-tags],
  [redis-cluster-hash-tag-rule], [redis-cluster-moved-ask],
  [redis-cluster-why-16384], [redis-cluster-async-replication],
  [sharded-pubsub-7.0].

# Design: Unified server-push channel (Pub/Sub, sharded Pub/Sub, keyspace notifications, CSC)

Issue: #20 (absorbs #108, the Pub/Sub fan-out topology under shared-nothing). Decisions:
ADR-0002 (shared-nothing thread-per-core), ADR-0019 (RESP3 reply-shaping / RESP2 fallback).
Related: #15/PROTOCOL.md (HELLO per-connection proto state), #107/COORDINATOR.md (cross-shard
fan-out and back-pressure), #70/CLUSTER_CONTRACT.md (slot routing), #86/OBSERVABILITY.md
(queue-depth and drop metrics), #137/ADMISSION.md (pubsub-class output-buffer limits), #21
(CLIENT TRACKING, the CSC state machine that feeds this path).

## Goal and scope

Four Redis features deliver data outside the request/reply flow: classic Pub/Sub, sharded
Pub/Sub, keyspace notifications, and client-side-caching (CSC) invalidations. On the wire they
are one shape: a RESP3 push frame (`>`) on RESP3 connections and a multi-bulk array on RESP2
connections [resp-type-prefixes]. This spec is about the first three: what a message looks like, who
gets it, in which order, and what happens if a client does not read. Invalidations go out at the same
moments, but get to the connection in another way (see below). Out of
scope: who hears of which invalidation (#21, CLIENT_TRACKING.md) and the
client-visible cluster contract (#70, the slot-math reference here).

## Design

### What a message looks like

- A message is a push of some strings: `message channel payload`, `pmessage pattern channel payload`,
  `smessage channel payload`. The events of the keyspace are messages like any others.
- With RESP3 a push begins with `>`, without it with `*`, like an array [resp-type-prefixes]. Nothing
  else about a message is different. So a shard encodes it once, and all of its clients that get it
  share these bytes. Each connection copies them behind what it sends next and sets the first byte:
  only the connection knows whether its client has switched to RESP3 by now [resp3-opt-in-via-hello]
  (PROTOCOL.md, ADR-0019). Ten thousand listeners take ten thousand places in a queue, but not ten
  thousand copies of the message.

### Routing tables and fan-out topology (absorbs #108)

- Subscription state is per-shard, not a global registry. Under shared-nothing thread-per-core
  (ADR-0002) a global subscriber table would be a cross-core hot structure on every PUBLISH; a
  per-shard channel-broker keeps fan-out local to the core that owns the channel. This is the
  #108 decision: a per-shard broker over a single broadcast-to-all-shards registry.
- Classic Pub/Sub channels and patterns are not slotted, so a PUBLISH must still reach subscribers
  on any core. Delivery is a fan-out message handed to peer shards through the cross-shard
  coordinator (COORDINATOR.md), never a shared lock: each shard has the message for its own clients.
  Pattern matching (PSUBSCRIBE) is evaluated per shard against that shard's pattern table.
- Only those shards are asked on which anybody listens to any channel or pattern, or, for SPUBLISH,
  to any sharded channel. Each shard says that in a flag that all can read
  (`crates/ironcache/src/keyspace_events.rs`, `Feed::may_want`). It is set before the client gets
  the reply to its SUBSCRIBE, so whoever has heard from that client reaches it.
- Sharded Pub/Sub confines a message to the node that has the channel's slot [sharded-pubsub-7.0].
  SSUBSCRIBE and SPUBLISH route by the same CRC16/XMODEM-over-16384 slotting with hash-tag
  co-location as keys [redis-cluster-crc16-xmodem-rrc][redis-cluster-hash-tag-rule][redis-cluster-hash-slots-16384],
  so a sharded channel and a same-tagged key are at one node. Which node that is, and what it answers for
  the others, is in CLUSTER_CONTRACT.md. A client is served by the shard that has its connection, whatever
  it listens to. So within the node an SPUBLISH goes to all shards with such clients, like a PUBLISH.
- When a slot leaves the node, each shard takes the channels of this slot out of its table and leaves a note for
  every client that listens to one, behind the messages that came before. The connection takes the channel
  out of its own list when it sends the note as `sunsubscribe channel count`. So the count is right,
  whatever else the client has asked for in the meantime. The cluster's map counts the slots that the node
  has lost, and each shard looks at that number every 100 ms.

### Keyspace notifications (off by default)

- Keyspace notifications are off by default and activate only via the `notify-keyspace-events`
  config flag string [keyspace-notifications-off-by-default], publishing to `__keyspace@db__`
  and `__keyevent@db__`. Off preserves the hot-path CPU budget: all that a write pays is one look
  at a flag of its shard. For those who listen, an event is a message like any other.
- A command records its event at the place where it changes the key, and only if it does change
  it: `SADD` of a member that is in the set already is no event. The names are those of Redis 7.4,
  which are not always the name of the command (`INCR` is an `incrby`, `BLPOP` an `lpop`). When a
  command takes the last element, the `del` of the key comes after its own event.
- The same places decide what a transaction that watches the key notices. (It also notices
  `FLUSHDB`, `FLUSHALL` and `SWAPDB`, for which there are no events, as in Redis.)
- The shard that has a key tells about it. If one command changes keys on several shards, their
  events can come in another order than in Redis: `SMOVE` adds the member before it removes it, so
  `sadd` can come before `srem`.

### How the shards tell each other of events

- Those who listen can have their connections on any shard. So each shard has a feed, where the others
  leave all events of a command as one bundle, but only if somebody on that shard listens to a channel
  or a pattern. The feeds share the bundle, and each shard makes the messages for its own clients. One
  note in its queue wakes the shard, and there is no second one before it has looked. If the queue is
  full, the shard has work to do, and it looks into its feed before each piece of that. So no event is
  lost, whether a command changes one key or ten thousand.
- No shard ever waits for another one here. Two that waited for each other would never go on (#543).
- What has happened first is told first, whichever shards the keys are on, as far as one thing came
  before the other. The events of a command are in all feeds before its locks are given back, and
  before anybody gets a reply. And a shard takes in what is in its feed before it leaves a message for
  its own clients, before it runs the next command of a client that listens, and before it changes who
  listens to what. So an event comes before a message that was published after it. A client with RESP3
  that changes something itself gets the reply, then the event, and then the reply to its next command,
  as in Redis. And whoever begins to listen hears nothing of what had happened before.
- A feed may hold as much as `pubsub-output-buffer-limit` allows for a client. It only comes to that if
  its shard is busy with one thing for very long. Then the events are given up, and all clients of the
  shard that listen to events are disconnected, for the same reason as below: they would not notice
  that something is missing.

### CSC invalidation delivery

- On RESP3 an invalidation is a push on the same connection (the lead path); on RESP2 it is a
  message of the `__redis__:invalidate` channel, delivered to a REDIRECT connection that is
  subscribed to something [resp2-invalidation-channel]. What to invalidate and when is owned by
  CLIENT_TRACKING.md (#21).
- Invalidations do not wait among the messages. A message of a channel can only be delivered or
  not, so a client that is too slow for them gets disconnected. Invalidations can be summed up: many of
  them come to "forget everything". So they wait in the mailbox of the connection, which does that
  when it is full. The connection writes them at the same moments as messages, and before them: a
  message may be about a key that has changed, and the client may then look into its own cache.

### Between the nodes of a cluster

- With Raft (`cluster_mode = "raft"`), a `PUBLISH` is for those who listen at any node, as in Redis. Each node has
  a connection to each other one for what its own clients publish, from the first time on that somebody does. It
  goes to the port for replicas and is protected like theirs (REPLICATION.md).
- A shard hands a message over to the first shard before its own clients hear of it, and that one sends it to the
  other nodes. So they get what is published at one node in the same order, whatever shard it comes from. Between
  what is published at different nodes no order is promised.
- Whoever gets a message from another node leaves it for its own clients, and does not pass it on.
- Nobody waits for that, and as in Redis a message can get lost on its way: if the other node can't be reached, if
  the connection breaks, or if more than `pubsub-output-buffer-limit` waits for that node already. The log says so,
  at most once a minute for each node (RUNBOOK.md). A message is only given up after an attempt to connect that has
  begun after it was published.
- The reply to a `PUBLISH` and those to `PUBSUB` are about the clients of the asked node, as in Redis.
- Keyspace notifications stay where they are, as in Redis, and so do sharded messages.
- With `cluster_mode = "static"` the nodes have no connections to each other, and a message stays at its node.

### The order

- A push caused by a command comes after that command's reply, so a client never sees an invalidation
  or a message before the reply of the command that caused it. The messages of one client come in the
  order in which they got to its shard. No order between connections is promised, which
  avoids a global lock under shared-nothing (ADR-0002).
- What there is for a client goes out while it sends nothing, and otherwise before the reply to its
  next command. How much that is, is settled when it is the turn of the command. So nobody can keep a
  client from getting its replies, or from leaving a channel, by publishing more and more.
- What came before an `UNSUBSCRIBE` or a `RESET` is sent before its confirmation, and nothing comes
  after that. A client without RESP3 would take it for a reply.

### Back-pressure (absorbs #108)

- Whoever publishes never waits for those who listen. What a client has not been sent yet waits on its
  shard, and its connection fetches a portion of 256 KiB each time the client has taken the one before.
- `pubsub-output-buffer-limit` (32 MiB unless it is set; 0 is no limit) says how much may wait for a
  client, each message with its full size, whoever else gets it. If there is as much already when the
  next one comes, the connection is closed. A client notices that and can connect again. It would not
  notice that messages are missing. This is the hard limit of the class `pubsub` in Redis, but a client
  that keeps up is never cut off, however large a single message is.
- There is no soft limit. (Redis also closes a connection that has had more than 8 MB waiting for a
  minute.) A client that lags for a while and stays below the limit loses nothing.
- `CLIENT LIST` shows what waits for a client (`oll`, `omem`, and in `tot-mem`). Each connection that is
  closed for this is in the log, and `INFO stats` counts them (`client_output_buffer_limit_disconnections`;
  `ironcache_client_output_buffer_limit_disconnections_total` in `/metrics`).

## Open questions

- Per-DB versus single cross-DB namespace for keyspace notifications, pending the SELECT
  decision.
- Whether replicas should also have sharded channels, as in Redis. For now only the primary has them.

## Acceptance and test hooks

- A message has the bytes that the encoder of the protocol makes, with RESP3 and without it
  [resp-type-prefixes][resp3-opt-in-via-hello] (`crates/ironcache/src/pubsub.rs`).
- Thousands of messages at once, from a pipeline, a transaction or a single command with many keys, reach
  everybody who listens, on every shard (`crates/ironcache/tests/listeners.rs`, `keyspace_notifications.rs`).
- What has happened before something else is told before it, on every shard (`keyspace_notifications.rs`,
  `crates/ironcache/src/keyspace_events.rs`).
- What is published at any node of a cluster gets to those who listen at all of them, once and in the right order
  (`replicas.rs`). A node that hangs holds up nobody, and hears again what is new when it goes on
  (`cluster_processes.rs`, `crates/ironcache/src/replication/messages.rs`).
- Keyspace notifications default off and activate only via the config flag string
  [keyspace-notifications-off-by-default].
- SSUBSCRIBE and a key write to the same hash tag resolve to one node via CRC16
  [redis-cluster-crc16-xmodem-rrc][redis-cluster-hash-tag-rule] (`crates/ironcache/src/serve_pubsub_cmd.rs`).
- A push caused by a command arrives after that command's reply on the same connection
  (per-connection FIFO).
- A client that does not read is cut off when the limit is reached, and is seen before that. Whoever
  publishes and the others who listen do not notice it (`listeners.rs`).

## References

- ADR-0002, ADR-0019; issues #20, #108, #15, #107, #70, #21, #86, #137; specs PROTOCOL.md,
  CLUSTER_CONTRACT.md, COORDINATOR.md, OBSERVABILITY.md, ADMISSION.md, CLIENT_TRACKING.md.
- Claims: [resp-type-prefixes], [resp3-opt-in-via-hello], [sharded-pubsub-7.0],
  [keyspace-notifications-off-by-default], [resp2-invalidation-channel],
  [redis-cluster-crc16-xmodem-rrc], [redis-cluster-hash-slots-16384], [redis-cluster-hash-tag-rule].

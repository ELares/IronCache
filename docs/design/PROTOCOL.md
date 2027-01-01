# Design: RESP protocol surface, parser, and connection state machine

Issue: #15. Decisions: ADR-0009 (compatibility tiering), ADR-0019 (reply
shaping). Related: #18 (error catalog), #138 (hardening), #95 (conformance).

## Goal and scope

Keeping the Redis contract is IronCache's headline promise, and it decomposes
into three surfaces versioned separately: the wire serialization (RESP2/RESP3
framing), the interaction model (pipelining, inline commands, the per-connection
state machine, push), and the command surface (owned by #128/#129). This
document specifies the bottom of the stack: the parser, the serializer, the
`HELLO`-driven per-connection state, and the Tier 0 connection commands every
unmodified client touches on connect, so redis-cli, redis-py, ioredis, Jedis,
go-redis, and StackExchange.Redis connect without modification. All conflicts
resolve to Compatible first.

## Design

### Wire parser

- A single decoder handles both RESP2 multibulk requests and inline commands.
  Requests are arrays of bulk strings; the decoder reads `*<n>` then `<n>`
  `$<len>\r\n<bytes>` items. Inline commands (a bare line with no `*`) are
  accepted for redis-cli and netcat ergonomics and split on whitespace, with the
  quoting rules of Redis (`"a b\n"`, `'a b'`).
- Lengths are written in one way only, as in Redis: `*+1`, `*01` and `$-0` are
  protocol errors.
- The parser is incremental and non-blocking: it consumes from a per-connection
  read buffer owned by the connection's core (shared-nothing, ADR-0002), returns
  one fully-parsed command at a time, and never copies the payload where a borrow
  into the read buffer suffices (zero-copy into the command dispatch; the value
  is copied only when it is stored). SIMD scanning of CRLF and lengths is a later
  optimization behind the same interface, not part of this contract.
- A command that arrives in pieces is not looked at again from its beginning with
  each of them (`Partial`). So it costs the same in however many pieces it comes.
- All size and shape limits (bulk length, multibulk count, inline length, and what
  a client may send before it has logged in) are enforced here per the hardening
  design (#138); the 512 MB bulk cap is the default of the tunable
  `proto-max-bulk-len` [bulk-string-max-512mb], not a hard constant.
- On input, the RESP3 attribute marker (`|`) and streamed-aggregate markers are
  tolerated (parsed and skipped); IronCache does not emit them in v1, per #15.

### Serializer and reply shaping

- The serializer is parameterized by the connection's negotiated protocol. Under
  RESP2 it emits RESP2 shapes; under RESP3 it emits native aggregates (map `%`,
  set `~`, double `,`, big number `(`, verbatim `=`, push `>`) exactly where
  Redis does, per ADR-0019 and the type markers [resp-type-prefixes]. Null
  follows ADR-0019 (`_` under proto=3, `$-1`/`*-1` under proto=2)
  [resp2-null-encodings].
- Error replies come only from the canonical catalog (#18); the serializer never
  hand-writes error text.

### Per-connection state machine (HELLO-driven)

- A connection starts in RESP2 [resp3-opt-in-via-hello]. `HELLO` with no version
  reports the server-info map (the fields `server`, `version`, `proto`, `id`,
  `mode`, `role`, `modules`) and keeps the current proto; `HELLO 2` / `HELLO 3`
  switch proto; an unsupported version returns `-NOPROTO` [hello-noproto-error].
- Per-connection state: protocol version, authenticated user (default user per
  [acl-default-user]), selected DB, name, RESP3 push/tracking flags, and the
  MULTI queue (the transaction surface is ADR-0010). State is shard-core-local;
  no cross-core sharing.

### Tier 0 connection commands (ADR-0009)

`PING`, `HELLO`, `AUTH`, `SELECT`, `QUIT`, `RESET`, and the `CLIENT`
subcommands needed so handshakes succeed (`CLIENT SETNAME/GETNAME/SETINFO/ID`),
plus `COMMAND DOCS`/`COMMAND COUNT` stubs sufficient for client startup. The
admin `CLIENT` subcommands that #15 also listed (`LIST`, `KILL`, `INFO`,
`NO-EVICT`, `NO-TOUCH`) and the full `COMMAND` introspection family are
deliberately deferred to the admin-command design (audit-filed): they are not
handshake-critical, so Tier 0 is scoped to handshake-only here, a deliberate
narrowing of #15's listed set. Tier 0 only needs the handshake to complete for
every mainstream client against the ~240-command expectation
[redis-core-command-count].

### Interaction model

- Pipelining: replies are written in the order of the commands. The commands also
  run in that order, except for those about keys on different shards: they run side by
  side, if none of them is on the shard of the connection (next section).
- Push: RESP3 push frames (`>`) carry pub/sub [sharded-pubsub-7.0] and
  client-side-caching invalidation [client-tracking-options]; under RESP2,
  invalidation uses the `__redis__:invalidate` channel [resp2-invalidation-channel].
  The push delivery mechanism is detailed with the server-push design (#20).

### A client that sends more than it reads

A client may send all its commands before it reads the first reply. `redis-py` does that with a pipeline,
however long it is. Once the sockets are full, the server can only go on if the client reads, and the client
only reads when all its commands have been taken. So the server never waits for the client alone:

- While a connection sends, it takes in what the client sends (`both_ways.rs` in `ironcache-runtime`). This
  may take as much memory as `query-buffer-limit` allows (1 GiB), together with everything else that has
  arrived and has not run yet. A client that gets further ahead of its replies is closed. Redis runs its
  commands instead, and keeps all the replies in memory.
- After 1 ms the others on the shard get their turn, and only then the next command of this client runs
  (`serve_turn.rs`). A single command is never interrupted.
- The replies go out at the end of each turn, as soon as there are 256 KiB of them, and when everything has
  run that has arrived. So they never take much more memory than that, unless a single one does.
- Commands for other shards are collected and sent there together, 1024 of them at most (`serve_hop.rs`). These
  shards work side by side. Each of them stops when its part has taken 1 ms, or when it has made 256 KiB of
  replies. What it has not run by then is the next command again, once the client has taken the replies that
  come before. If a shard gets so far ahead of another one that 256 KiB of replies wait for those before them,
  it has to wait as well. So a client that does not read costs about 256 KiB for each shard, unless single
  replies are longer.
- A command that nothing has held up runs before the connection waits for its client. That is why the
  collected ones go to their shards before any reply goes out. Otherwise one could still run after a
  `CLIENT PAUSE` has got its reply, whenever the client reads (ADMIN_COMMANDS.md). One that its shard did not get
  to is looked at as if it had only just come: there may be a pause now, its slot may belong to another node, or
  the user may have lost the right to it.
- `timeout` counts from the moment when something has got through last, in either direction. So it also
  closes a client that takes nothing of its replies, but not one that is only slow. `CLIENT KILL` closes
  either at once.
- A connection that has nothing to do keeps no buffer of more than 16 KiB.

### What can refuse a command

A command is refused before it has begun if

1. the client still has to log in (`NOAUTH`),
2. there is no such command or subcommand, or it has the wrong number of words,
3. the user has no right to it (`NOPERM`, ACL.md),
4. the client has subscribed to something under RESP2, and would take the reply for a message,
5. it cannot be in a transaction and there is one (`SAVE`, `SHUTDOWN`, the `SUBSCRIBE` family),
6. its keys are not served here (`MOVED`, `ASK`, `CROSSSLOT`, `TRYAGAIN`, `CLUSTERDOWN`), or it changes all the
   data and this node is a replica (`READONLY`) or can't tell what it is now (`CLUSTERDOWN`),
7. it writes, and the server takes no more writes, because it is about to stop, or it asks about all keys,
   and this replica has only copied some of them so far (`LOADING`),
8. it writes, and too few replicas are up to date (`NOREPLICAS`),
9. it adds data, and the memory is full (`OOM`, ADMISSION.md).

If there are several reasons, the client hears of the first one in this order. Redis may name another.
That the login comes first is on purpose: whoever has not logged in learns nothing else.

A command that is refused has done nothing. It counts as rejected in `INFO commandstats`, and not as a
call, so it is not in `total_commands_processed` either, nor in the slow log. In a `MULTI` it dooms the
transaction, and an `EXEC` that is refused itself ends it (TRANSACTIONS.md). For the first two reasons a
`CLIENT PAUSE` does not hold the refusal up.

A line of a web request, `POST` or `Host:` in the place of a command, closes the connection without a
reply, as in Redis. A web page can make the browser of somebody inside the network send a request to this
port, and its body would be taken for commands otherwise.

`RESET` puts a connection back to how it was at the beginning, as in Redis: RESP2, database 0, no name, no
transaction, no watched keys, no subscriptions, no `CLIENT TRACKING`, and no `READONLY`. If there is a password, the
client has to log in again. What `CLIENT SETINFO` has said stays.

`COMMAND DOCS` always returns an empty map. redis-py, go-redis and ioredis do not need it.

## Acceptance and test hooks

- Every mainstream client (redis-cli, redis-py, ioredis, go-redis, Jedis,
  StackExchange.Redis) completes connect + `HELLO` + a `GET`/`SET` round trip
  unmodified, under both proto=2 and post-`HELLO 3`.
- The differential oracle (#96/#97) diffs framing and reply shapes against pinned
  Valkey [valkey-resp-identical] in both proto modes.
- Parser fuzzing and the hardening limits (#138) are merge-gating for this crate.
- Whatever a client sends is taken for the same as in Redis, or refused with the same error, byte for
  byte (`tests/differential.rs`, `what_a_client_sends_is_read_as_in_redis`).
- A client that sends 30 MB before it reads gets all replies, one that has piled up work does not hold up
  the others, and connections that wait keep no large buffers (`tests/pipelines.rs`), with every backend.
- What will not run is refused in the words of Redis, inside a transaction and outside of
  one (`tests/differential.rs`, `what_will_not_run_is_refused_as_in_redis`), without
  waiting for the end of a pause, and a web request ends the connection
  (`tests/command_table.rs`).

## References

- ADR-0009 (tiers), ADR-0019 (reply shaping); issues #18, #138, #20, #128, #129,
  #95, #96.
- Claims: [resp3-opt-in-via-hello], [resp-type-prefixes], [resp2-null-encodings],
  [hello-noproto-error], [bulk-string-max-512mb], [acl-default-user],
  [client-default-resp3-redis8], [redis-core-command-count], [sharded-pubsub-7.0],
  [client-tracking-options], [resp2-invalidation-channel], [valkey-resp-identical].

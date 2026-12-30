# Design: Admin and introspection command family (CLIENT LIST/INFO/KILL/PAUSE/NO-EVICT/NO-TOUCH, COMMAND DOCS/INFO/COUNT/GETKEYS)

Issue: #150. Decisions: ADR-0009 (behavioral equivalence, not bit-identical),
ADR-0002 (shared-nothing thread-per-core, which decides how clients see and reach
each other). Related: #15 (PROTOCOL: Tier 0 handshake CLIENT subset and
the open RESET question this resolves), #86 (OBSERVABILITY: INFO/SLOWLOG/LATENCY
and the metric registry these commands draw on), #104 (AUTH: the default user
RESET deauthenticates to), #137 (ADMISSION: maxmemory-clients client eviction
that NO-EVICT exempts), #40 (OBJECT ENCODING/DEBUG OBJECT, a sibling
introspection surface, out of scope here).

## Goal and scope

#15 scoped Tier 0 to the handshake only: it requires the `CLIENT`
subcommands a client touches on connect (`SETNAME/GETNAME/SETINFO/ID`) plus
`COMMAND DOCS`/`COMMAND COUNT` stubs, and explicitly deferred the admin
subcommands (`LIST`, `INFO`, `KILL`, `NO-EVICT`, `NO-TOUCH`) and the full
`COMMAND` introspection family to this audit-filed design. This document owns that
deferred surface: the operator-facing `CLIENT` administration commands and the
`COMMAND` introspection family that client libraries use for arity validation and
tooling. The contract is ADR-0009 behavioral equivalence, not bit-identical replies:
the error texts, the order of the checks and the fields of a line are those of Redis
7.4, and this document says what the fields mean here and where the behavior differs.
It also resolves the RESET semantics #15 left open.

## Design

### How clients see and reach each other

- A connection stays on one shard for its whole life, and only that shard touches its
  state (ADR-0002). What others may know, the connection copies to a small record of its
  own (`ironcache_observe::clients::ClientHandle`): whenever it sends replies, and before
  it has to wait for something. That is about fifteen plain stores, without a lock.
- What others want from a connection they leave in the same record: that it is killed, or
  that its wait is over. It looks there before each command. If it is waiting for
  something it is woken, whatever that is: input, an element for a `BLPOP`, the end of a
  `CLIENT PAUSE`, or a client that does not read what it is sent.
- All shards share one list of these records, like the counters behind `INFO`. So
  `CLIENT LIST` and `CLIENT KILL` need no messages between shards, and cover the clients
  of all of them. They take time for each client that is connected. The lock around the
  list is taken when a client connects or leaves and by commands about clients, never on
  the way of an ordinary command.
- Ids are given out once for the whole node, counting up from 1. No other client ever gets
  the same id until the server restarts.

### CLIENT LIST and CLIENT INFO

- `CLIENT LIST` returns one line for each connection and `CLIENT INFO` the same line for
  the one that asks. The line has all fields of Redis 7.4 in the same order
  [redis-client-list-fields]: `id addr laddr fd name age idle flags db sub psub ssub multi
  watch qbuf qbuf-free argv-mem multi-mem rbs rbp obl oll omem tot-mem events cmd user
  redir resp lib-name lib-ver`. Those of later versions (`io-thread`, `tot-net-in`,
  `tot-net-out`, `tot-cmds`) are left out.
- `TYPE normal|master|replica|pubsub` and `ID <id> [<id> ...]` choose among the clients.
  Replicas and masters talk through listeners of their own, so these two types never
  find anybody.
- The line about another client shows it as it was when it last sent replies or began to
  wait, and the one about the client that asks as it is at this command.
- Most fields say what they say in Redis. These need a remark:

  | Field | Here |
  |---|---|
  | `flags` | `P` subscribed, `x` in a `MULTI`, `b` waiting in a blocking command or for the end of a `CLIENT PAUSE`, `t` tracking keys, `R` tracking with a `REDIRECT` to a client that is gone, `B` tracking with `BCAST`, `r` `READONLY`, `e` `NO-EVICT`, `T` `NO-TOUCH`, `N` none of these. The other letters of Redis are never shown |
  | `qbuf`, `qbuf-free` | the bytes that have arrived and have not run yet, and the room for more of them. `qbuf` goes up while a client sends commands and does not read the replies |
  | `multi-mem` | the commands that are queued in a `MULTI` |
  | `rbs`, `rbp` | the size of the buffer for replies, and how much of it the last replies have taken |
  | `obl` | the bytes that are being sent. If it does not go down, the client is not reading |
  | `oll`, `omem` | how many messages wait for the client, because it listens to channels, and how much memory they take. Replies are not in here |
  | `argv-mem` | always 0, since there is nothing here that it could be about |
  | `tot-mem` | the sum of `qbuf`, `qbuf-free`, `multi-mem`, `rbs` and `omem` |
  | `events` | `r`, or `rw` while something is being sent |
  | `cmd` | the last command, with its subcommand if it has one (`config\|get`), or `NULL` if there is no such command. For a client that waits, the command that it waits for |

- In a transaction Redis shows the state in the middle of it (`flags=x`, `cmd=exec`). Here
  the transaction has been taken from the connection by then, and `CLIENT INFO` in a
  `MULTI` shows `multi=-1` and itself as the last command.

### CLIENT KILL

- Both forms are supported: `CLIENT KILL <ip:port>`, which returns `OK` or an error if
  there is no such client, and `CLIENT KILL <option> <value> ...` with `ID`, `ADDR`,
  `LADDR`, `TYPE`, `USER`, `MAXAGE` (at least that many seconds old) and `SKIPME yes|no`
  [redis-client-kill-filters]. A client has to fit all options that are given. The reply is
  how many there were. The one that asks is only among them with `SKIPME no`, or if it
  gives its own address in the first form.
- No command of a killed client begins any more, not even one that a `CLIENT PAUSE` has
  held up, and nothing more is sent to it. Its connection closes at once, whatever it is
  waiting for, and `CLIENT LIST` does not show it any more even before that. A
  command that is already running on another shard is not stopped.
- If the client that asks is one of them, it still gets the reply. The commands behind it in
  the same pipeline do not run.

### CLIENT UNBLOCK

- `CLIENT UNBLOCK <id> [TIMEOUT|ERROR]` ends the wait of a client in a blocking command: as
  if its time was up, or with `-UNBLOCKED client unblocked via CLIENT UNBLOCK`. The reply is
  1, or 0 if the client was not in one. A client that a `CLIENT PAUSE` holds up is not.
- If a shard has just taken an element for that client, the client gets the element, though
  the reply was 1. Nothing is lost that way (BLOCKING_COMMANDS.md, "One reply for each
  client").

### CLIENT PAUSE and CLIENT UNPAUSE

- `CLIENT PAUSE <timeout> [WRITE | ALL]` holds up commands for `timeout` milliseconds: all
  of them (`ALL`, the default), or only those that write, and `PUBLISH`
  [redis-client-pause-modes]. `CLIENT UNPAUSE` ends a pause early. No pause holds up
  `CLIENT UNPAUSE` itself, or nobody could end one of all commands. (In Redis nobody can.)
- The end of the pause is one number for the whole node. Each connection looks at it right
  before each command runs, and nothing can come between the two. When the reply to `CLIENT
  PAUSE` comes, the writes that had passed this point before are done, on all shards. So no
  client changes anything after it, which failover and live upgrades build on.
- No key is evicted during a pause, as in Redis. Nobody looks for keys whose time is up,
  either. A command that still runs may remove some of these (in Redis it does not), but no
  client could see them any more.
- A second pause can only add to one that is in force: the later end counts, and `WRITE`
  does not let through what `ALL` holds up.
- While a client is held up it gets the replies to its earlier commands, and messages if it
  has subscribed to something. It is not idle, and it can be killed. If it leaves, the
  command that was held up does not run.
- Clients in blocking commands are not served during a pause (BLOCKING_COMMANDS.md).

### CLIENT REPLY

- `CLIENT REPLY OFF` means no replies from now on, not even to this command, until `CLIENT
  REPLY ON`. `CLIENT REPLY SKIP` leaves out its own reply and the next one. The commands run
  all the same.
- Messages still come: those of channels and of client-side caching, and the confirmations of
  `SUBSCRIBE` and its relatives.
- A transaction is one command in this respect: with an `OFF` or a `SKIP` in it, the whole reply to
  its `EXEC` is left out. (Redis sends an incomplete one.)
- `QUIT` and a violation of the protocol close the connection also while replies are off, without
  a word. (Redis leaves it open.)

### CLIENT NO-EVICT and NO-TOUCH

- `CLIENT NO-EVICT ON|OFF` is for the `maxmemory-clients` limit of Redis, which closes the
  connections with the largest buffers [redis-client-no-evict-no-touch]. There is no such
  limit here yet (#137), so no connection is ever evicted. Each has limits of its own
  instead (`query-buffer-limit`, `output-buffer-limit`, `pubsub-output-buffer-limit`).
- `CLIENT NO-TOUCH ON|OFF` is to keep the commands of a connection from counting as a use of
  the keys, so that a scan by an operator does not disturb the eviction
  [redis-client-no-evict-no-touch]. That would be the usage counter of ADR-0032.
- Both are accepted and shown in `flags`, and have no effect so far.

### COMMAND DOCS / INFO / COUNT / GETKEYS

- The `COMMAND` introspection family is specified to its Redis reply shapes so
  client libraries that fetch the command table at startup validate arity
  unchanged [redis-command-introspection]: `COMMAND INFO` returns an array with
  one nested entry per command of `name, arity, flags, first-key, last-key, step`
  plus the post-6.0 `acl-categories, tips, key-specs, subcommands`; `COMMAND
  COUNT` returns an integer; `COMMAND GETKEYS` returns the array of keys a given
  full invocation would touch; `COMMAND DOCS` returns a map of command name to its
  documentation. A non-existent command yields `nil` in its `COMMAND INFO` slot.
- Everything comes from the tables that the server itself works with (the per-command
  semantics are owned by #128/#129): the arity and the subcommands are those that a
  command is checked against before it runs, the flags and the categories those that the
  permission check and the memory limit go by, and `COMMAND GETKEYS` finds keys as the
  cluster slot router (CLUSTER_CONTRACT #70) does. So what a client concludes from
  `COMMAND` is what the server does, by construction.
- The subcommands are listed with their command and can be asked for by name (`COMMAND INFO
  config|get`). Two parts of an entry are empty: the tips, and the detailed key
  specifications, of which first-key, last-key and step are the short form. The flags that
  only matter for scripts, or while a server loads its snapshot, are not shown.
- `COMMAND DOCS` returns an empty map so far. There are no summaries in the tables, and
  clients can do without. This supersedes the Tier 0 `COMMAND DOCS`/`COUNT` startup stubs
  PROTOCOL.md (#15) carried.

### RESET semantics (resolving the #15 open question)

- PROTOCOL.md (#15) left exact `RESET` semantics open pending this design. RESET
  clears the per-connection state enumerated in PROTOCOL.md back to a
  freshly-connected connection: it discards any `MULTI` queue and `WATCH` set
  (aborting a transaction), resets the protocol to RESP2, deauthenticates to the
  default user (AUTH.md #104 default user, ADR-0009) [acl-default-user],
  re-`SELECT`s DB 0, clears the connection name, ends its subscriptions, turns off
  client-side-caching tracking, `READONLY` and `NO-EVICT`/`NO-TOUCH`, and turns
  replies on again, so that the client always gets the `+RESET`. The library that
  `CLIENT SETINFO` has named stays. It does not close the connection and does not
  touch keyspace data. All of this is state of the connection on its own core
  (ADR-0002). Other cores only have to forget the keys that it watches there.

## Open questions

- Whether `CLIENT NO-EVICT ON` should also imply a higher output-buffer hard
  limit for that connection (#137) or only exempt it from the aggregate cap.

## Acceptance and test hooks

- The same commands get the same replies from Redis 7.4 and from here, word for word, except for
  numbers that each server has its own of: the texts of all errors, the fields and flags of a
  line, how a wait ends, and which replies come with `CLIENT REPLY`
  (`tests/differential.rs`, `clients_are_told_and_shown_the_same_as_in_redis`).
- With several shards, a client sees all others and finds each of them by all options of `CLIENT
  LIST` and `CLIENT KILL`. A killed client is gone at once, whatever it is waiting for. A pause
  holds up nothing but the command and what comes after it, and lets nothing run for a client
  that has left (`tests/client_command.rs`) [redis-client-list-fields]
  [redis-client-kill-filters] [redis-client-pause-modes].
- `CLIENT NO-EVICT ON` keeps the connection alive under a client-buffer flood
  that evicts non-exempt clients (#137); `CLIENT NO-TOUCH ON` leaves a hot key's
  usage counter unchanged across a read (an eviction-metadata test)
  [redis-client-no-evict-no-touch]. Neither exists yet.
- `COMMAND COUNT` returns an integer, `COMMAND INFO GET SET MISSING` returns the
  10-element nested arrays with a `nil` for the missing command, `COMMAND GETKEYS
  SET k v` returns `[k]`, and `COMMAND DOCS` returns a map; an unmodified client
  that validates arity from `COMMAND INFO` connects and runs unchanged (a
  client-startup test) [redis-command-introspection].
- What `COMMAND` says about each command and subcommand is what Redis 7.4 says, apart from a
  short list in the test (`tests/differential.rs`, `commands_are_described_as_in_redis`), and
  there is an answer to everything that it lists (`tests/command_table.rs`).
- `RESET` returns `+RESET` and clears MULTI/WATCH, proto, auth, name, DB,
  tracking, CLIENT REPLY and NO-EVICT/NO-TOUCH to defaults without closing the
  connection (a RESET state-clear test), confirming the #15 resolution.

## References

- ADR-0002 (shared-nothing thread-per-core; a connection's state stays on its core),
  ADR-0009 (behavioral equivalence, the compatibility map COMMAND DOCS honors),
  ADR-0032 (eviction and the usage counter NO-TOUCH is to leave alone);
  AUTH.md (#104, the default user RESET deauthenticates to); issues #15
  (PROTOCOL, deferred CLIENT subset and the RESET open question), #86
  (OBSERVABILITY, INFO and the byte counters), #137 (ADMISSION,
  maxmemory-clients NO-EVICT exempts), #128/#129 (per-command spec registry
  feeding COMMAND), #70 (CLUSTER_CONTRACT, shared key-spec), #40 (sibling
  OBJECT/DEBUG introspection, out of scope), #96/#97 (conformance/differential
  oracle).
- Claims: [redis-client-list-fields], [redis-client-kill-filters],
  [redis-client-pause-modes], [redis-client-no-evict-no-touch],
  [redis-command-introspection], [acl-default-user].

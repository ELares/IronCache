# Design: Full ACL engine and aclfile persistence

Issue: #106 (spun out of #22). Decisions: ADR-0009 (compat tiering, ACL is a
compatibility surface), ADR-0002 (shared-nothing, per-connection identity off the
data path). Related: #104/AUTH.md (the M1 default-user this extends), #22 (parent
security umbrella), #142 (threat model), #85/CONFIG.md (aclfile path and reload).

## Goal and scope

This specifies the full Redis-compatible ACL engine as an additive superset of the
M1 default-user (AUTH.md): named users, command and key and channel permissions,
selectors, and `aclfile` persistence. The build is deferred past M1 (the M1 slice
ships only the degenerate single default-user); the shape is fixed now so the later
implementation is additive, not a rewrite of the auth path. Scope: the ACL command
surface, the permission model, and aclfile load/save. The handshake and credential
storage are AUTH.md (#104); the transport is TLS (#105, separate spec).

## Design

### Permission model (superset of the default user)

- A user is `on`/`off`, a set of passwords (SHA-256 hashes, `>pass`/`#hash`), a
  command rule set, a key-pattern set, and a channel-pattern set
  [acl-default-user]. The M1 default user `on nopass ~* &* +@all` (AUTH.md) is the
  all-permissive degenerate case of exactly this model, so adding the engine adds
  users and narrows rules without changing the default user's behavior.
- Command rules: `+cmd`/`-cmd` for individual commands and `+@category`/
  `-@category` for the command categories (read, write, admin, dangerous, and the
  rest) [acl-default-user]. Key rules: `~pattern`, with the read/write-scoped
  `%R~`/`%W~` forms (Redis 7.0+) [acl-default-user]. Channel rules: `&pattern` for
  pub/sub channel access [acl-default-user].
- Selectors: a user may carry multiple permission selectors `(+cmd ~key)` so a
  single identity can hold distinct command/key bundles (the Redis selector form).
  This is an IronCache ACL-parity design target, not asserted from a pinned claim;
  it is the superset form the M1 default user degenerates out of.
- Per-subcommand grants: a command may be granted or revoked at subcommand
  granularity with the Redis 7 `+cmd|sub` / `-cmd|sub` form. The least-privilege
  monitor user relies on `+slowlog|get`, which grants read-only `SLOWLOG GET`
  WITHOUT `SLOWLOG RESET` (so the monitor can read the slow log but cannot wipe it,
  keeping the audit trail intact). Per-subcommand carve-outs ARE supported here; the
  CLUSTER_CONTRACT.md "no per-subcommand carve-out" note is narrowly about the
  CLUSTER command when clustering is disabled and does not imply the feature is
  globally unsupported. This is an IronCache ACL-parity design target, not asserted
  from a pinned claim.
- Each command and each subcommand is in the categories that it has in Redis 7.4
  (`tests/differential.rs` compares them all), so that a rule means the same on both
  servers. A category rule goes by the subcommand: `CONFIG GET` is `@admin` and
  `@dangerous`, `CONFIG HELP` is not, and `CONFIG` as a whole is only `@slow`. `DEBUG`
  has no subcommands in this sense, as in Redis, and is granted as a whole or not at all.
- A rule that cannot do what it says is an error, as in Redis, and then none of the rules
  of that `ACL SETUSER` (or of that `aclfile`) apply: a name that does not exist, a
  password to be removed that the user does not have, a pattern where all keys or all
  channels are allowed already. The error names the rule, but never a password.

### Command surface

- `ACL SETUSER`, `GETUSER`, `DELUSER`, `LIST`, `CAT`, `GENPASS`, `WHOAMI`, and
  `USERS` (the Redis ACL subcommand surface; `SETUSER` token syntax is the part
  pinned by [acl-default-user]). `GETUSER` reports the user in the Redis-recognized
  field shape so existing tooling parses it (verified differentially against the
  oracle, not asserted here); `CAT` lists the command categories; `GENPASS` returns
  a cryptographically-random secret (an IronCache design requirement, not a pinned
  claim).
  Its bytes come from the operating system (`Env::fill_secret`), never from the RNG
  behind eviction and sampling, whose output gives away what follows.
- Enforcement is a per-connection check (ADR-0002): the connection resolves to a
  user at auth time (AUTH.md), and each command is gated against that user's
  resolved command/key/channel rules on the owning core, with no shared lookup on
  the hot path. A command that does not exist, or that has the wrong number of words,
  gets that error first, whatever the rights of the user are, as in Redis
  (PROTOCOL.md, "What can refuse a command").
- EVERY key a command names has to match, including the commands that are not routed
  by their keys (the blocking pops, `WATCH`, `MEMORY USAGE`). The command table says
  which arguments those are, for the permission check as well as for `COMMAND
  GETKEYS`. The keys that a `SORT` with `BY` or `GET` patterns reads only show up
  while it runs, so such a `SORT` takes a user who may read all keys.
- Channels: `SUBSCRIBE`, `SSUBSCRIBE`, `PUBLISH` and `SPUBLISH` are checked by name.
  A `PSUBSCRIBE` pattern has to be one of the user's own patterns (as in Redis) or
  continue one that ends in a single `*`, so `&news.*` allows `news.eu.*`.
  Unsubscribing takes no permission.
- A change reaches the connections that are open: a command sees it at once, and a
  client that only listens is disconnected within a second when its user is deleted
  or loses a channel it is subscribed to, and gets nothing any more that is published
  after the change. So is a client that waits in a `BLPOP` or the like when its user
  is deleted. If the user only loses the key, the client gets `-NOPERM` once there is
  something to pop, as in Redis. `RESET`, like a new connection, leaves the client
  with the rights the default user has at that moment.
- A user that is deleted and then created again is a new user, although it has the
  name. Connections of the old one are not logged in as the new one.
- A command that is refused while a transaction is queued makes `EXEC` fail with
  `-EXECABORT`, so a transaction never runs without the command.

### aclfile persistence

- Users persist to an `aclfile` (one `user ...` line per user) loaded at startup
  and rewritten by `ACL SAVE`, an IronCache-provided Redis-compatible aclfile.
  `ACL LOAD` re-reads it. The aclfile path is a configuration parameter owned by
  the config system (#85); whether it sits in the hot-reload partition or is
  reload-only via `ACL LOAD` is an open question below. When no aclfile is
  configured, only the default user exists (the M1 posture), so aclfile is purely
  additive.
- `ACL SAVE` writes a new file next to the old one and puts it in its place, so that
  a server that starts meanwhile finds one or the other. The permissions of the file
  stay as they were. Where the file cannot be replaced (its folder is not writable, or
  the file is mounted into a container by itself), it is written over.
- Names and patterns must not contain blanks, which separate the words in the file.

### Compatibility tier and deferral

- ACL is a compatibility surface (ADR-0009): behavioral equivalence on the command
  shapes and error tokens, verified against the pinned Valkey oracle
  [valkey-resp-identical] [valkey-license-bsd3] (TESTING.md). The engine build is
  deferred past M1; this spec is the contract the deferred task implements so it
  extends, rather than rewrites, the AUTH default-user path.

## Open questions

- Whether `%R`/`%W` key-permission enforcement ships with the first ACL build or
  follows the coarse `~pattern` form (Redis added `%R%W` in 7.0; both are in the
  pinned shape).
- The aclfile-vs-CONFIG precedence when both define users (Redis forbids mixing;
  match that), and whether the aclfile path is a hot-reloadable parameter or
  reload-only via `ACL LOAD`, both settled with the CONFIG layering (#85).
- ACL attempt/error rate limiting, shared with the AUTH open question (#104) and
  informed by the threat model (#142).

## Acceptance and test hooks

- `ACL SETUSER`/`GETUSER`/`DELUSER`/`LIST`/`CAT`/`GENPASS`/`WHOAMI`/`USERS` match
  the pinned oracle reply shapes (#97); `GETUSER` field order/contents parse with
  unmodified tooling [acl-default-user].
- A user restricted by `+@read ~cache:*` can run `GET cache:x` but is denied
  `SET other:y` and a disallowed channel, with the Redis-exact `-NOPERM` token
  (ERRORS.md).
- An `aclfile` round-trips: users defined, `ACL SAVE`, restart, `ACL LOAD`, and the
  user set is identical (a persistence test).
- The default-user-only configuration (no aclfile) behaves exactly as the M1
  AUTH.md default user (a no-regression test), proving the engine is additive.

## References

- ADR-0002, ADR-0009; issues #104, #22, #142, #85, #97, #1; specs AUTH.md,
  ERRORS.md, CONFIG.md, TESTING.md.
- Claims: [acl-default-user], [valkey-resp-identical], [valkey-license-bsd3].

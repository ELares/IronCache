// SPDX-License-Identifier: MIT OR Apache-2.0
//! The SINGLE source of truth for per-command DATA attributes (#89).
//!
//! Before this module, a command's metadata was spread across SEVERAL hand-synced
//! per-command tables that had to be edited in lockstep: the queue-time arity table
//! ([`crate::cmd_txn::arity_of`]), the cross-shard routing class
//! ([`crate::route::classify`]), the key-extraction pattern
//! ([`crate::route::command_keys`]), the `maxmemory` denyoom set
//! ([`crate::admission::is_denyoom`]), and the MULTI queue-gate control set
//! (`dispatch.rs`). Keeping six tables in agreement by hand (guarded only by a dual
//! 148-entry cross-check array) was the worst hand-sync debt in the server.
//!
//! This module collapses those DATA attributes into ONE [`CommandSpec`] per command,
//! looked up by [`spec_of`]. The legacy functions are now THIN WRAPPERS that read this
//! registry, so their call sites and signatures are unchanged but they can no longer
//! drift from each other: there is exactly one place to edit a command's arity, class,
//! key spec, denyoom flag, or control flag.
//!
//! ## What stays a match arm (NOT data)
//!
//! The dispatch HANDLER (cmd -> the function that runs the command) cannot be const
//! data: the handlers have varied signatures (some take `wheel`, some draw an RNG seed,
//! some take `ctx`), so the dispatch match arms in `dispatch.rs` STAY as match arms.
//! This registry is the source for every command's DATA attributes; the dispatch
//! handler match is the ONE remaining hand-sync, and it is cross-checked against this
//! registry by `crate::cmd_txn::tests::table_covers_every_dispatch_arm` (a single
//! registry-vs-dispatch-arm check, which replaces the old dual hand-listed arrays).
//!
//! ## Determinism (ADR-0003)
//!
//! [`spec_of`] is a PURE function of the UPPERCASED command token: no I/O, no state, no
//! clock, no RNG. The attributes are transcribed from the canonical Redis command table
//! (src/commands.def) for arity and from the IronCache routing/admission semantics for
//! the rest.

#![forbid(unsafe_code)]

use crate::route::KeySpec;
use ironcache_protocol::Request;

/// The INTERNAL token the cross-shard coordinator uses to fan a PUBLISH out to every shard's
/// LOCAL subscriber table (SERVER_PUSH.md #20 / COORDINATOR.md #107, PR 91a). NOT a client
/// command: the serve-loop router gates it (like the `__ICSTORE*` dest-write verbs) so a
/// client sending it gets `unknown command`; only the coordinator issues it (broadcasting
/// `__ICPUBLISH <channel> <payload>` to peer shards, each of which delivers to its local
/// subscribers and returns the local receiver count). It is in the [`spec_of`] registry so
/// the registry-vs-dispatch cross-check stays exact and `classify` returns `AlwaysHome` (it
/// has no routable key; the coordinator dispatches it directly, never through the router's
/// keyed branches).
pub const ICPUBLISH: &[u8] = b"__ICPUBLISH";

/// The INTERNAL token the cross-shard coordinator uses to deliver a SHARDED publish (#410), the
/// SPUBLISH analog of [`ICPUBLISH`]. NOT a client command (the serve-loop router gates it like
/// `__ICPUBLISH`): the coordinator broadcasts `__ICSPUBLISH <channel> <payload>` to every shard,
/// each of which delivers to its LOCAL SHARD-channel subscribers (the `shard_channels` table,
/// NOT `channels`, and with NO pattern delivery) and returns its local receiver count. In the
/// [`spec_of`] registry (`AlwaysHome`, no routable key) so the registry-vs-dispatch cross-check
/// stays exact.
pub const ICSPUBLISH: &[u8] = b"__ICSPUBLISH";

/// The INTERNAL token the cross-shard coordinator uses to gather PUBSUB introspection from every
/// shard's LOCAL subscription table (SERVER_PUSH.md #20 / COORDINATOR.md #107, PR 91b). NOT a
/// client command: the serve-loop router gates it (like `__ICPUBLISH` / the `__ICSTORE*` verbs)
/// so a client sending it gets `unknown command`; only the coordinator issues it (broadcasting
/// `__ICPUBSUB <subcommand> [args]` to peer shards, each of which returns its LOCAL partial --
/// channel names / per-channel counts / pattern names -- which the home core merges per
/// subcommand). It is in the [`spec_of`] registry so the registry-vs-dispatch cross-check stays
/// exact and `classify` returns `AlwaysHome` (it has no routable key; the coordinator dispatches
/// it directly, never through the router's keyed branches).
pub const ICPUBSUB: &[u8] = b"__ICPUBSUB";

/// The INTERNAL token the cross-shard coordinator uses to ask the shard that OWNS a key whether
/// that key is PRESENT and LIVE (HA-6 online slot migration on a MULTI-SHARD node, COORDINATOR.md
/// #107). NOT a client command: the serve-loop router gates it (like `__ICPUBLISH` / the
/// `__ICSTORE*` verbs) so a client sending it gets `unknown command`; only the coordinator issues
/// it (`__ICEXISTS <key>` to the key's owner shard, which replies `:1` / `:0` from a pure
/// [`crate::route`]-routed `contains_live` read -- never reaping, never folding a counter).
///
/// Unlike `__ICPUBLISH` / `__ICPUBSUB`, this verb is DELIBERATELY ABSENT from the [`spec_of`]
/// registry: it is dispatched DIRECTLY by the coordinator's presence hop and is NEVER seen by
/// `classify` or the dispatch-arm match (the migration source builds + sends it itself, and the
/// owner shard's drain loop answers it in `run_remote` BEFORE any keyed dispatch). `spec_of`
/// therefore returns `None` for it (an unknown token), exactly as for any unregistered byte
/// string, so the registry-vs-dispatch cross-check is untouched.
pub const ICEXISTS: &[u8] = b"__ICEXISTS";

/// The INTERNAL whole-keyspace verbs the cross-shard coordinator uses for the per-shard halves of
/// `CLUSTER COUNTKEYSINSLOT` / `GETKEYSINSLOT` (#371, SLOT_KEY_ENUMERATION.md). NOT client commands:
/// the serve-loop router rewrites a CLUSTER slot-scan into one of these and fans it out, and the
/// internal-verb client gate rejects a client that sends them directly. Like [`ICEXISTS`] they are
/// DELIBERATELY ABSENT from the [`spec_of`] registry (dispatched only via the whole-keyspace fan-out,
/// which allow-lists them in its defense check), so the registry-vs-dispatch cross-check is untouched.
pub const ICCOUNTKEYSINSLOT: &[u8] = b"__ICCOUNTKEYSINSLOT";
/// See [`ICCOUNTKEYSINSLOT`]; this is the `GETKEYSINSLOT` (collect up to `<count>` keys) half.
pub const ICGETKEYSINSLOT: &[u8] = b"__ICGETKEYSINSLOT";

/// The INTERNAL whole-keyspace verb the coordinator uses to gather the NODE-WIDE `# Keyspace`
/// section for INFO (#531): `__ICINFOKEYSPACE <databases>` asks every shard for its per-db key
/// count, and the home core SUMS the partials element-wise into the per-db node totals (the SAME
/// scatter-gather DBSIZE uses, so INFO's `# Keyspace` matches DBSIZE on a multi-shard node). Each
/// shard replies an Array of `<databases>` Integers, `[db_len(0), db_len(1), ...]`. NOT a client
/// command: like [`ICCOUNTKEYSINSLOT`]/[`ICGETKEYSINSLOT`] it is DELIBERATELY ABSENT from the
/// [`spec_of`] registry (dispatched only via the whole-keyspace fan-out, which allow-lists it in
/// its defense check), so the registry-vs-dispatch cross-check is untouched.
pub const ICINFOKEYSPACE: &[u8] = b"__ICINFOKEYSPACE";

/// The queue-time arity rule for a known command, mirroring the `arity` field of the
/// Redis command table (src/commands.def). Redis encodes arity as a single signed int:
/// a POSITIVE `n` means EXACTLY `n` total arguments (command token included); a NEGATIVE
/// `-n` means AT LEAST `n`. We split that into two explicit variants.
///
/// This enum is the canonical home of the arity rule; [`crate::cmd_txn`] re-exports it so
/// existing `use cmd_txn::Arity` paths and the `queue_validate` arity gate keep working.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arity {
    /// Exactly `n` arguments total (the command token counts as one).
    Exact(usize),
    /// At least `n` arguments total (variadic tail).
    Min(usize),
}

impl Arity {
    /// Whether `argc` (the total argument count, command token included) satisfies this
    /// rule. Matches Redis `commandCheckArity`: `(arity > 0 && argc != arity) || argc <
    /// -arity` is the REJECT condition, so here we return the ACCEPT.
    #[must_use]
    pub fn accepts(self, argc: usize) -> bool {
        match self {
            Arity::Exact(n) => argc == n,
            Arity::Min(n) => argc >= n,
        }
    }
}

/// How a command must be routed across shards (COORDINATOR.md #107).
///
/// This enum is the canonical home of the routing class; [`crate::route`] re-exports it
/// so existing `use route::CommandClass` paths keep working. See [`crate::route`] for the
/// full per-variant routing semantics (home fast path vs single owner hop vs whole
/// keyspace fan-out).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandClass {
    /// Control / connection / transaction commands (and PING/ECHO/INFO/CONFIG/...): no
    /// single owned key, so they ALWAYS run on the home shard.
    AlwaysHome,
    /// A single-key data command whose key is `args[1]` and whose handler touches only
    /// the store/wheel/db/now/env-rng (no [`crate::ConnState`]).
    KeyedSingle,
    /// A multi-key (or non-`args[1]`-keyed) data command; its keys are extracted by
    /// [`crate::route::command_keys`] for owner-set routing.
    KeyedMulti,
    /// A whole-keyspace command (KEYS/SCAN/DBSIZE/FLUSHALL/FLUSHDB/RANDOMKEY).
    WholeKeyspace,
}

/// Which arguments of a command are KEYS, named after where they sit. This is the const,
/// per-command shape; [`extract_keys`] turns a kind + a concrete [`Request`] into a [`KeySpec`].
///
/// It is the ONE answer to "which bytes are keys", for every command, including those that are not
/// routed by their keys: the router, the cluster slot check, the ACL key check, client tracking, the
/// hot-key report and `COMMAND GETKEYS` all read it. So a command whose first argument is no key must
/// say [`KeySpecKind::NoKeys`]; an `AUTH` that claimed one would put a password into the hot-key report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySpecKind {
    /// The command names no key.
    NoKeys,
    /// The single key is `args[1]`; [`KeySpec::None`] if it is absent.
    Arg1,
    /// The keys are `args[1..]` up to the last argument, which is a timeout (BLPOP/BRPOP/
    /// BZPOPMIN/BZPOPMAX).
    AllButLastArg,
    /// `args[1]` is a timeout, `numkeys` is at `args[2]`, keys=`args[3..3+numkeys]`
    /// (BLMPOP/BZMPOP).
    NumkeysAtArg2,
    /// The key is `args[2]`, but only after this one subcommand (`MEMORY USAGE key`,
    /// `DEBUG OBJECT key`). The others name no key.
    Arg2After(&'static [u8]),
    /// All of `args[1..]` are keys (DEL/EXISTS/UNLINK/TOUCH/SINTER/SUNION/SDIFF/PFCOUNT/
    /// PFMERGE/MGET, and the dest+sources *STORE commands whose dest=args[1] joins the
    /// set so the whole span is args[1..]).
    AllFromArg1,
    /// MSET stride: keys at `args[1]`, `args[3]`, `args[5]`, ...; the interleaved values
    /// are NOT keys. A malformed (no pair / odd-arg) MSET -> [`KeySpec::None`].
    MsetStrided,
    /// Two keys at `args[1]` and `args[2]` (RENAME/RENAMENX/COPY/SMOVE/LMOVE/RPOPLPUSH/
    /// ZRANGESTORE; trailing options follow the two keys).
    TwoKeysArg1Arg2,
    /// BITOP: `args[1]` is the OPERATION (not a key); dest=`args[2]`, sources=`args[3..]`.
    BitopDestArg2SourcesFrom3,
    /// `numkeys` at `args[1]`, keys=`args[2..2+numkeys]` (ZUNION/ZINTER/ZDIFF/ZINTERCARD/
    /// SINTERCARD; any trailing LIMIT/WEIGHTS option is after the keys).
    NumkeysAtArg1,
    /// MSETEX: `numkeys` at `args[1]`, then `numkeys` key/value PAIRS, so the keys are
    /// STRIDED at `args[2]`, `args[4]`, ... (the interleaved values are NOT keys); trailing
    /// NX/XX/expire options follow the pairs. Distinct from [`KeySpecKind::NumkeysAtArg1`]
    /// (contiguous keys) and [`KeySpecKind::MsetStrided`] (no `numkeys` prefix, whole tail).
    /// Extracting EXACTLY these keys is what gates every MSETEX key through the ACL
    /// key-pattern check (the Redis 8.6 MSETEX ACL-bypass fix, #412).
    MsetexNumkeysStrided,
    /// dest=`args[1]`, `numkeys` at `args[2]`, source keys=`args[3..3+numkeys]`; the dest
    /// joins the routed set (ZUNIONSTORE/ZINTERSTORE/ZDIFFSTORE).
    ZstoreDestNumkeysAtArg2,
    /// OBJECT `<subcommand> <key>`: the key is `args[2]` (the subcommand is `args[1]`).
    ObjectArg2,
    /// SORT `<key> [...options... [STORE dest]]`: the source key is `args[1]`, PLUS the
    /// STORE destination key (the arg after a `STORE` token) when present. The BY/GET
    /// PATTERN keys are NOT extracted (Redis's SORT getkeys returns only the source + the
    /// STORE dest; the BY/GET patterns are substituted at run time and are not key args).
    /// `SORT_RO` has no STORE, so it always yields just the source key.
    SortKeys,
}

/// The SINGLE per-command record: all the DATA attributes that used to live in separate
/// hand-synced tables. The dispatch HANDLER is deliberately NOT a field (handlers have
/// varied signatures and stay as match arms); everything else about a command is here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSpec {
    /// The UPPERCASE command token, e.g. `b"GET"`.
    pub name: &'static [u8],
    /// The queue-time arity rule (src/commands.def).
    pub arity: Arity,
    /// The cross-shard routing class.
    pub class: CommandClass,
    /// The key-extraction pattern (see [`KeySpecKind`]).
    ///
    /// CLUSTER (CLUSTER_CONTRACT.md, slice 2): adding a keyed
    /// (`KeyedSingle`/`KeyedMulti`) command requires choosing the CORRECT `KeySpecKind` so the
    /// cluster slot check (`serve::cluster_redirect`) extracts the right keys; a wrong kind
    /// yields the wrong slot (wrong MOVED / missing CROSSSLOT / local exec of a foreign key).
    /// The `keyed_command_set_is_pinned_for_cluster_slot_correctness` guard test enforces a
    /// conscious review by failing whenever the keyed-command set changes.
    pub key_spec: KeySpecKind,
    /// `true` iff this is a `denyoom` write the `maxmemory` ceiling gates (ADMISSION.md).
    pub denyoom: bool,
    /// `true` iff this is a transaction-control verb that BYPASSES MULTI queueing
    /// (MULTI/EXEC/DISCARD/RESET/QUIT/WATCH); these fall through to their dispatch arms
    /// instead of being staged.
    pub control: bool,
    /// `true` iff this command MUTATES the keyspace (HA-7d replica-read gate, REPLICA_READ.md
    /// #147). A REPLICA serves a keyed command locally (under the connection READONLY bit) ONLY
    /// when `is_write == false`; a write (`is_write == true`) always returns `-MOVED` to the slot
    /// owner, never a stale local mutation. CONSERVATIVE: an unknown command (no registry entry)
    /// is treated as a write by [`is_write`], so a replica never serves an unrecognized command
    /// locally. This flag is consulted ONLY on the cold cluster-redirect path; it does not touch
    /// the hot owns() routing.
    pub is_write: bool,
}

/// Whether `cmd_upper` (UPPERCASE token) MUTATES the keyspace (HA-7d replica-read gate). A thin
/// wrapper over the registry's [`CommandSpec::is_write`]; an UNKNOWN command (no registry entry)
/// is conservatively treated as a write (`true`), so the replica-read router never serves an
/// unrecognized command locally on a replica. Pure function of the bytes (no I/O, no state).
#[must_use]
pub fn is_write(cmd_upper: &[u8]) -> bool {
    spec_of(cmd_upper).is_none_or(|s| s.is_write)
}

/// Whether the command `cmd_upper` (UPPERCASE token) counts as a WRITE for the purpose of
/// `CLIENT PAUSE WRITE` -- i.e. whether the serve loop must HOLD it while a write-pause is active so
/// that a write is never executed (or acked) during the lossless upgrade write-freeze. This is the
/// per-command write classifier used by the serve-loop pause gate; it is consulted ONLY when a pause
/// is already armed (never on the default hot path).
///
/// It extends [`is_write`] with the two transaction cases the bare command token does not capture:
///
/// * `EXEC` is a write iff the staged transaction (`queued`) contains ANY write command -- an `EXEC`
///   that runs a write must be held under a WRITE pause (otherwise a `MULTI; SET; EXEC` would slip a
///   write through). An EXEC of a read-only / empty transaction is NOT a write, so it proceeds.
/// * `in_multi` (a command being QUEUED inside an open `MULTI`, other than the control verbs) does
///   NOT execute now -- it only stages -- so it is NOT held here; the write is held at its `EXEC`.
///   The control verbs (MULTI/EXEC/DISCARD/WATCH/...) are handled by their own arms; EXEC is gated
///   above, and the rest are non-writes.
///
/// CONSERVATIVE by construction: an UNKNOWN command is a write via [`is_write`], and EXEC is treated
/// as a write whenever its queue holds even one write, so no write slips past a WRITE pause.
#[must_use]
pub fn request_is_write_for_pause(cmd_upper: &[u8], in_multi: bool, queued: &[Request]) -> bool {
    // EXEC: a write iff the staged batch holds any write. spec_of(EXEC).control == true, so EXEC is
    // reached here even while `in_multi`.
    if cmd_upper == b"EXEC" {
        return queued
            .iter()
            .any(|q| is_write(&q.command().to_ascii_uppercase()));
    }
    // A command being QUEUED inside an open MULTI does not execute now (only EXEC runs the batch), so
    // it is not held here. The transaction-control verbs (which bypass queueing) are non-writes and
    // fall through to `is_write` below as false.
    if in_multi {
        return false;
    }
    // ACL is not one: an administrator must be able to lock somebody out during a pause.
    is_write(cmd_upper)
}

/// One SUBCOMMAND record of a CONTAINER command (CLUSTER / CONFIG / CLIENT / SLOWLOG today;
/// ACL / COMMAND can be added later) for PER-SUBCOMMAND ACL (Redis 7 `+cluster|slots`). It carries
/// only the attributes the ACL layer needs to grant a subcommand independently of its
/// container: the @write flag (whether the subcommand mutates the keyspace) and the
/// @admin / @dangerous flags. The category derivation that reads these lives in
/// [`crate::acl::categories::subcommand_category_bits`].
///
/// This is DELIBERATELY separate from [`CommandSpec`]: a container's bare-command categories
/// (e.g. `category_bits(b"CLUSTER")` = `{Admin, Dangerous, Slow}`) are UNCHANGED, so the
/// no-subcommand path stays byte-identical; only an explicit `cmd|sub` rule or a narrowed
/// user invoking a recognized subcommand consults this table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubcommandSpec {
    /// The UPPERCASE subcommand token, e.g. `b"SLOTS"`.
    pub name: &'static [u8],
    /// `true` iff this subcommand MUTATES the keyspace (the @write derivation). Every CLUSTER
    /// subcommand touches NO key, so all are `false`; the field exists for a future container
    /// whose subcommand writes (so the ACL @write/@read derivation has a single source).
    pub is_write: bool,
    /// `true` iff this subcommand carries the `@admin` category.
    pub admin: bool,
    /// `true` iff this subcommand carries the `@dangerous` category.
    pub dangerous: bool,
}

/// The CLUSTER subcommand table, TRANSCRIBED from the authoritative dispatch arms in
/// [`crate::cmd_cluster::cmd_cluster`] (the read / mutate / deferred split) so ACL and dispatch
/// can never disagree on which token is which.
///
/// ============================ CO-EDIT CONTRACT (READ THIS) ============================
/// THREE artifacts encode the SAME CLUSTER subcommand split and MUST be edited together:
/// (A) the `match sub` arms in [`crate::cmd_cluster::cmd_cluster`] (cmd_cluster.rs), which decide
/// whether a subcommand EXISTS and whether it READS or MUTATES; (B) THIS table, the ACL view that
/// carries each entry's `admin` / `dangerous` flags; (C) the `expected_reads` /
/// `expected_mutators` hand-lists in the `cluster_subcommand_table_matches_dispatch_arms` pin
/// test (the tests module below). The pin test asserts (B) == (C); it CANNOT parse the dispatch
/// arms (A) at runtime, so keeping (A) in sync with (B) and (C) is a HUMAN obligation enforced by
/// this contract, not by the compiler.
///
/// SECURITY BOUNDARY: the read-vs-mutator classification here IS the ACL escalation boundary. A
/// subcommand tagged `admin: false, dangerous: false` (a "read") whose cmd_cluster dispatch
/// ACTUALLY MUTATES the slot map / node table would let a `-@dangerous +cluster|<x>` user reshape
/// the cluster -- a silent privilege escalation. When you add or reclassify a CLUSTER subcommand,
/// re-confirm against the cmd_cluster.rs arm that every `admin/dangerous: false` entry only READS.
/// =====================================================================================
///
/// * Reads / introspection (`admin: false, dangerous: false`): KEYSLOT, MYID, INFO, SLOTS,
///   SHARDS, NODES, COUNTKEYSINSLOT, GETKEYSINSLOT, HELP.
/// * Mutators + deferred (`admin: true, dangerous: true`): ADDSLOTS, DELSLOTS, ADDSLOTSRANGE,
///   DELSLOTSRANGE, SETSLOT, FLUSHSLOTS, MEET, FORGET, BUMPEPOCH, SET-CONFIG-EPOCH, REPLICATE,
///   FAILOVER, RESET.
///
/// `is_write` is `false` for all (a CLUSTER subcommand touches no key; it mutates only the
/// cluster topology, which the @admin / @dangerous flags govern).
const CLUSTER_SUBCOMMANDS: &[SubcommandSpec] = &[
    // -- Read / introspection subcommands: NOT @admin, NOT @dangerous (a cluster-mode client
    // needs these to route, so they can be granted without the mutators).
    SubcommandSpec {
        name: b"KEYSLOT",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"MYID",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"INFO",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"SLOTS",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"SHARDS",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"NODES",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"COUNTKEYSINSLOT",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"GETKEYSINSLOT",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"HELP",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    // -- Mutator + deferred subcommands: @admin + @dangerous (they reshape the slot map / the
    // node table, or are the deferred replication / failover / reset verbs). A `-@dangerous`
    // user is NOPERM on every one of these even with `+@all`.
    SubcommandSpec {
        name: b"ADDSLOTS",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"DELSLOTS",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"ADDSLOTSRANGE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"DELSLOTSRANGE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"SETSLOT",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"FLUSHSLOTS",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"MEET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"FORGET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"BUMPEPOCH",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"SET-CONFIG-EPOCH",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"REPLICATE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"FAILOVER",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"RESET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    // REBALANCE (#371) is a DRY-RUN planner today (it mutates nothing), but it is the entry point
    // to a future slot-moving APPLY, so it is admin/dangerous-tier now to avoid an ACL
    // reclassification when APPLY lands.
    SubcommandSpec {
        name: b"REBALANCE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
];

/// The CONFIG subcommand table, TRANSCRIBED from the authoritative dispatch arms in
/// [`crate::cmd_config::cmd_config`] (cmd_config.rs).
///
/// ============================ CO-EDIT CONTRACT (READ THIS) ============================
/// THREE artifacts encode the SAME CONFIG subcommand set and MUST be edited together:
/// (A) the `match sub` arms in [`crate::cmd_config::cmd_config`] (cmd_config.rs), which decide
/// which subcommands EXIST; (B) THIS table, the ACL view that carries each entry's `admin` /
/// `dangerous` flags; (C) the `non_dangerous` / `dangerous` hand-lists in the
/// `config_subcommand_table_matches_dispatch_arms` pin test. The pin test asserts (B) == (C); it
/// CANNOT parse the dispatch arms (A) at runtime, so keeping (A) in sync with (B) and (C) is a
/// HUMAN obligation enforced by this contract, not by the compiler.
///
/// SECURITY BOUNDARY: in Redis 7 the four operative CONFIG subcommands GET / SET / REWRITE /
/// RESETSTAT are ALL `@admin @slow @dangerous` (verified against `redis-server`
/// `COMMAND INFO config|<sub>`); CONFIG HELP alone is `@slow` (NOT admin/dangerous). So the
/// per-subcommand VALUE is granularity, NOT a read/mutate split among the operative four:
/// `-@dangerous` denies every operative CONFIG subcommand, and `+config|get` then re-allows ONLY
/// `CONFIG GET` (the read half) while `CONFIG SET` (the mutate half) stays denied. `is_write` is
/// `false` for all (CONFIG touches no key; Redis models it `@admin`, not `@write`).
const CONFIG_SUBCOMMANDS: &[SubcommandSpec] = &[
    // GET / SET / REWRITE / RESETSTAT: @admin @slow @dangerous (operative; all denied by -@dangerous).
    SubcommandSpec {
        name: b"GET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"SET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"REWRITE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"RESETSTAT",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    // HELP: @slow only (NOT @admin/@dangerous), so it survives a -@dangerous carve-out.
    SubcommandSpec {
        name: b"HELP",
        is_write: false,
        admin: false,
        dangerous: false,
    },
];

/// The CLIENT subcommand table, TRANSCRIBED from the authoritative dispatch arms in
/// [`crate::dispatch::cmd_client`] (dispatch.rs).
///
/// ============================ CO-EDIT CONTRACT (READ THIS) ============================
/// THREE artifacts encode the SAME CLIENT subcommand split and MUST be edited together:
/// (A) the `match sub` arms in `cmd_client` (dispatch.rs), which decide which subcommands EXIST and
/// whether each is a privileged control; (B) THIS table, the ACL view that carries each entry's
/// `admin` / `dangerous` flags; (C) the `non_dangerous` / `dangerous` hand-lists in the
/// `client_subcommand_table_matches_dispatch_arms` pin test. The pin test asserts (B) == (C); it
/// CANNOT parse the dispatch arms (A) at runtime, so keeping (A) in sync with (B) and (C) is a
/// HUMAN obligation enforced by this contract, not by the compiler.
///
/// SECURITY BOUNDARY: the `@admin`/`@dangerous` tags below are TRANSCRIBED FROM REDIS (verified
/// against `redis-server` `COMMAND INFO client|<sub>`); a privileged CLIENT control mistagged as a
/// plain read would let a `-@dangerous` user run it -- an escalation. Two non-obvious calls:
///   * `CLIENT LIST` is informational ("a read") but is `@admin @dangerous` in Redis because it
///     LEAKS every connection's address/name to the caller, so it is tagged dangerous here.
///   * `CLIENT NO-EVICT` and `CLIENT NO-TOUCH` look alike (both per-connection on/off toggles) but
///     Redis tags them DIFFERENTLY: `NO-EVICT` is `@admin @dangerous` (it exempts the connection
///     from client-eviction, a privileged operability control), while `NO-TOUCH` is `@slow
///     @connection`, NOT dangerous (it only changes whether the caller's OWN reads bump key
///     idle-time). They are classified accordingly.
///
/// `is_write` is `false` for all (CLIENT touches no key; Redis models it `@admin`/`@connection`,
/// not `@write`). NOTE: the Redis `@connection` category these subcommands also carry is NOT
/// modeled at subcommand granularity (the effective set is `{@slow}` for the reads, `{@admin,
/// @dangerous, @slow}` for the privileged ones, mirroring CLUSTER); this is fail-closed -- a
/// `+@connection`-only user without an explicit `+client|<sub>` is DENIED the CLIENT reads (more
/// restrictive than Redis, never an escalation), and the read-only monitoring pattern grants the
/// reads EXPLICITLY (`+client|info +client|list`).
const CLIENT_SUBCOMMANDS: &[SubcommandSpec] = &[
    // -- Non-dangerous subcommands (`@slow @connection` in Redis; admin=false, dangerous=false):
    // per-connection introspection / naming the caller manages for itself.
    SubcommandSpec {
        name: b"ID",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"GETNAME",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"SETNAME",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"SETINFO",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"INFO",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    SubcommandSpec {
        name: b"NO-TOUCH",
        is_write: false,
        admin: false,
        dangerous: false,
    },
    // -- Privileged subcommands (`@admin @slow @dangerous` in Redis; admin=true, dangerous=true):
    // they inspect/kill/pause OTHER connections (LIST/KILL/PAUSE/UNPAUSE) or exempt this one from
    // eviction (NO-EVICT). A `-@dangerous` user is NOPERM on all of these.
    SubcommandSpec {
        name: b"LIST",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"KILL",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"PAUSE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"UNPAUSE",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"NO-EVICT",
        is_write: false,
        admin: true,
        dangerous: true,
    },
];

/// The SLOWLOG subcommand table, TRANSCRIBED from the authoritative dispatch arms in
/// [`crate::dispatch`]'s `cmd_slowlog` (dispatch.rs).
///
/// ============================ CO-EDIT CONTRACT (READ THIS) ============================
/// THREE artifacts encode the SAME SLOWLOG subcommand set and MUST be edited together:
/// (A) the `match sub` arms in `cmd_slowlog` (dispatch.rs), which decide which subcommands EXIST;
/// (B) THIS table, the ACL view that carries each entry's `admin` / `dangerous` flags; (C) the
/// `non_dangerous` / `dangerous` hand-lists in the `slowlog_subcommand_table_matches_dispatch_arms`
/// pin test. The pin test asserts (B) == (C); it CANNOT parse the dispatch arms (A) at runtime, so
/// keeping (A) in sync with (B) and (C) is a HUMAN obligation enforced by this contract, not by
/// the compiler.
///
/// SECURITY BOUNDARY: in Redis 7 the three operative SLOWLOG subcommands GET / LEN / RESET are ALL
/// `@admin @slow @dangerous` (verified against `redis-server` `COMMAND INFO slowlog|<sub>`);
/// SLOWLOG HELP alone is `@slow`. So, exactly as with CONFIG, the per-subcommand VALUE is
/// GRANULARITY, not a category split: `-@dangerous` denies every operative SLOWLOG subcommand, and
/// `+slowlog|get` (or `+slowlog|len`) then re-allows ONLY the read half while `SLOWLOG RESET` (the
/// log wipe) stays denied. This is what lets a least-privilege monitoring credential read the slow
/// log without being able to destroy the evidence. NOTE the reads still leak recon (a slowlog
/// entry's argv can carry key NAMES), which is WHY Redis tags them @dangerous; granting
/// `+slowlog|get` to a monitor is an informed opt-in, not a free pass. `is_write` is `false` for
/// all (SLOWLOG touches no key).
const SLOWLOG_SUBCOMMANDS: &[SubcommandSpec] = &[
    // GET / LEN / RESET: @admin @slow @dangerous (operative; all denied by -@dangerous).
    SubcommandSpec {
        name: b"GET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"LEN",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    SubcommandSpec {
        name: b"RESET",
        is_write: false,
        admin: true,
        dangerous: true,
    },
    // HELP: @slow only (NOT @admin/@dangerous), so it survives a -@dangerous carve-out.
    SubcommandSpec {
        name: b"HELP",
        is_write: false,
        admin: false,
        dangerous: false,
    },
];

/// The per-subcommand table for a CONTAINER command `cmd_upper` (UPPERCASE), or `None` for a
/// command that has no per-subcommand ACL surface. CLUSTER / CONFIG / CLIENT / SLOWLOG have one
/// today; ACL / COMMAND would each add an arm here (and a `const` table above) when their
/// subcommands are split. PURE function of the bytes.
#[must_use]
pub fn subcommands_of(cmd_upper: &[u8]) -> Option<&'static [SubcommandSpec]> {
    match cmd_upper {
        b"CLUSTER" => Some(CLUSTER_SUBCOMMANDS),
        b"CONFIG" => Some(CONFIG_SUBCOMMANDS),
        b"CLIENT" => Some(CLIENT_SUBCOMMANDS),
        b"SLOWLOG" => Some(SLOWLOG_SUBCOMMANDS),
        _ => None,
    }
}

/// The [`SubcommandSpec`] for `(cmd_upper, sub_upper)` (both UPPERCASE), or `None` when `cmd` is
/// not a container OR `sub` is not one of its recognized subcommands. PURE function of the bytes.
#[must_use]
pub fn subcommand_spec(cmd_upper: &[u8], sub_upper: &[u8]) -> Option<&'static SubcommandSpec> {
    subcommands_of(cmd_upper)?
        .iter()
        .find(|s| s.name == sub_upper)
}

/// Extract the routing KEY(s) of a command from `req` per its [`KeySpecKind`]
/// (COORDINATOR.md #107, Stage 1). This is the GENERIC extraction keyed by pattern: it
/// preserves EXACTLY the per-pattern logic the legacy `command_keys` match used (the
/// `numkeys` parse, the MSET stride, the BITOP/dest+sources walk), now in one place.
///
/// A malformed/short request (an index past the end, an unparseable `numkeys`) yields
/// [`KeySpec::None`] so the home handler emits the proper wrong-arity error rather than
/// the routing layer guessing.
#[must_use]
pub fn extract_keys(kind: KeySpecKind, req: &Request) -> KeySpec<'_> {
    match kind {
        KeySpecKind::NoKeys => KeySpec::None,
        KeySpecKind::Arg1 => crate::route::single_key(req).map_or(KeySpec::None, KeySpec::One),
        // All of args[1..] are keys.
        KeySpecKind::AllFromArg1 => keys_from(req, 1),
        KeySpecKind::AllButLastArg => keys_range(req, 1, req.args.len().saturating_sub(1).max(1)),
        KeySpecKind::NumkeysAtArg2 => {
            let Some(numkeys) = req.args.get(2).and_then(|a| parse_count(a)) else {
                return KeySpec::None;
            };
            if numkeys == 0 || 3usize.saturating_add(numkeys) > req.args.len() {
                return KeySpec::None;
            }
            keys_range(req, 3, 3 + numkeys)
        }
        KeySpecKind::Arg2After(subcommand) => match req.args.get(1) {
            Some(arg) if arg.eq_ignore_ascii_case(subcommand) => keys_at(req, &[2]),
            _ => KeySpec::None,
        },
        // MSET key value [key value ...]: keys at args[1], args[3], ... There must be at
        // least one pair and an EVEN number of pair args (else malformed -> home).
        KeySpecKind::MsetStrided => {
            if req.args.len() < 3 || (req.args.len() - 1) % 2 != 0 {
                return KeySpec::None;
            }
            let idxs: Vec<usize> = (1..req.args.len()).step_by(2).collect();
            keys_at(req, &idxs)
        }
        // Two keys at args[1], args[2] (extra options follow the keys).
        KeySpecKind::TwoKeysArg1Arg2 => keys_at(req, &[1, 2]),
        // BITOP <op> <dest> <src...>: args[1] is the operation; dest=args[2], sources=args[3..].
        KeySpecKind::BitopDestArg2SourcesFrom3 => {
            if req.args.len() < 4 {
                return KeySpec::None;
            }
            keys_from(req, 2)
        }
        // numkeys=args[1], keys=args[2..2+numkeys].
        KeySpecKind::NumkeysAtArg1 => {
            let Some(numkeys) = req.args.get(1).and_then(|a| parse_count(a)) else {
                return KeySpec::None;
            };
            if numkeys == 0 || 2usize.saturating_add(numkeys) > req.args.len() {
                return KeySpec::None;
            }
            keys_range(req, 2, 2 + numkeys)
        }
        // MSETEX numkeys key value [key value ...]: keys STRIDED at args[2], args[4], ...
        // (numkeys of them); the interleaved values and the trailing options are NOT keys. A
        // malformed/short request (bad numkeys, or fewer than numkeys pairs) -> None (home).
        KeySpecKind::MsetexNumkeysStrided => {
            let Some(numkeys) = req.args.get(1).and_then(|a| parse_count(a)) else {
                return KeySpec::None;
            };
            let Some(pairs_end) = numkeys.checked_mul(2).and_then(|n| n.checked_add(2)) else {
                return KeySpec::None;
            };
            if numkeys == 0 || pairs_end > req.args.len() {
                return KeySpec::None;
            }
            let idxs: Vec<usize> = (2..pairs_end).step_by(2).collect();
            keys_at(req, &idxs)
        }
        // dest=args[1], numkeys=args[2], keys=args[3..3+numkeys]; dest joins the set.
        KeySpecKind::ZstoreDestNumkeysAtArg2 => {
            let Some(numkeys) = req.args.get(2).and_then(|a| parse_count(a)) else {
                return KeySpec::None;
            };
            if numkeys == 0 || 3usize.saturating_add(numkeys) > req.args.len() {
                return KeySpec::None;
            }
            let mut idxs = Vec::with_capacity(1 + numkeys);
            idxs.push(1usize); // dest
            idxs.extend(3..3 + numkeys); // source keys
            keys_at(req, &idxs)
        }
        // OBJECT <subcommand> <key>: the key is args[2].
        KeySpecKind::ObjectArg2 => keys_at(req, &[2]),
        // SORT <key> [...] [STORE dest]: the source key, plus the destination the command will
        // write to. The BY/GET pattern args are NOT keys. Without STORE it is just the source (One).
        KeySpecKind::SortKeys => {
            let Some(src) = req.args.get(1) else {
                return KeySpec::None;
            };
            let dest = crate::cmd_sort::named_by_options(&req.args[2..]).store;
            match dest {
                Some(d) => KeySpec::Many(vec![src.as_ref(), d]),
                None => KeySpec::One(src.as_ref()),
            }
        }
    }
}

/// Parse `args[i]` as a NON-NEGATIVE decimal integer (a `numkeys`-style count). Returns
/// `None` on a non-numeric / negative / overflowing token, so the caller falls back HOME.
/// (Same logic as the legacy `route::parse_count`.)
fn parse_count(arg: &[u8]) -> Option<usize> {
    if arg.is_empty() || !arg.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(arg).ok()?.parse::<usize>().ok()
}

/// Collect `req.args[start..]` (all trailing args) as borrowed key slices, collapsing to
/// `One`/`None` for 1/0 keys so the single-key fast path stays alloc-free.
fn keys_from(req: &Request, start: usize) -> KeySpec<'_> {
    let Some(tail) = req.args.get(start..) else {
        return KeySpec::None;
    };
    match tail {
        [] => KeySpec::None,
        [one] => KeySpec::One(one.as_ref()),
        many => KeySpec::Many(many.iter().map(bytes::Bytes::as_ref).collect()),
    }
}

/// Collect the CONTIGUOUS range `req.args[start..end]`. An out-of-range `end` yields
/// `None` -> home. 0 -> `None`, 1 -> `One`, else `Many`.
fn keys_range(req: &Request, start: usize, end: usize) -> KeySpec<'_> {
    let Some(slice) = req.args.get(start..end) else {
        return KeySpec::None;
    };
    match slice {
        [] => KeySpec::None,
        [one] => KeySpec::One(one.as_ref()),
        many => KeySpec::Many(many.iter().map(bytes::Bytes::as_ref).collect()),
    }
}

/// Collect the args at `idxs` (each an index into `req.args`) as borrowed key slices. An
/// out-of-range index yields `None` -> home. 0 -> `None`, 1 -> `One`, else `Many`.
fn keys_at<'a>(req: &'a Request, idxs: &[usize]) -> KeySpec<'a> {
    let mut keys: Vec<&'a [u8]> = Vec::with_capacity(idxs.len());
    for &i in idxs {
        match req.args.get(i) {
            Some(b) => keys.push(b.as_ref()),
            None => return KeySpec::None,
        }
    }
    match keys.len() {
        0 => KeySpec::None,
        1 => KeySpec::One(keys[0]),
        _ => KeySpec::Many(keys),
    }
}

/// The [`CommandSpec`] for a known UPPERCASED command token, or `None` if the token is
/// not a command this server implements. This is THE registry: a single `match` over the
/// 148 command names, each returning a `&'static CommandSpec` whose every field is the
/// single source of truth for that command's arity, class, key spec, denyoom, and control
/// attributes.
///
/// This is a flat lookup TABLE, so its length (`too_many_lines`) and the many arms
/// sharing the same field values (`match_same_arms`) are intentional: collapsing
/// same-valued arms would group unrelated commands and defeat the one-arm-per-command
/// registry-vs-dispatch cross-check. Both lints are allowed here with that justification
/// (matching the legacy `arity_of`/`classify` tables this registry replaces).
#[allow(clippy::too_many_lines, clippy::match_same_arms)]
#[must_use]
pub fn spec_of(cmd_upper: &[u8]) -> Option<&'static CommandSpec> {
    use Arity::{Exact, Min};
    use CommandClass::{AlwaysHome, KeyedMulti, KeyedSingle, WholeKeyspace};
    use KeySpecKind::{
        AllButLastArg, AllFromArg1, Arg1, Arg2After, BitopDestArg2SourcesFrom3, MsetStrided,
        MsetexNumkeysStrided, NoKeys, NumkeysAtArg1, NumkeysAtArg2, ObjectArg2, SortKeys,
        TwoKeysArg1Arg2, ZstoreDestNumkeysAtArg2,
    };
    let spec: &'static CommandSpec = match cmd_upper {
        // -- Tier-0 / connection (dispatch.rs). --
        b"PING" => &CommandSpec {
            name: b"PING",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ECHO" => &CommandSpec {
            name: b"ECHO",
            arity: Exact(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"LOLWUT" => &CommandSpec {
            name: b"LOLWUT",
            // LOLWUT [VERSION version]: the bare form plus the optional VERSION option.
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HELLO" => &CommandSpec {
            name: b"HELLO",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"AUTH" => &CommandSpec {
            name: b"AUTH",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SELECT" => &CommandSpec {
            name: b"SELECT",
            arity: Exact(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // QUIT's command-table arity is -1 (Min(1)) in src/commands.def, not Exact(1).
        b"QUIT" => &CommandSpec {
            name: b"QUIT",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: true,
            is_write: false,
        },
        b"RESET" => &CommandSpec {
            name: b"RESET",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: true,
            is_write: false,
        },
        b"CLIENT" => &CommandSpec {
            name: b"CLIENT",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"COMMAND" => &CommandSpec {
            name: b"COMMAND",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"INFO" => &CommandSpec {
            name: b"INFO",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"CONFIG" => &CommandSpec {
            name: b"CONFIG",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Operability / admin introspection (PROD-7). All AlwaysHome admin containers (like
        // CONFIG/CLIENT): they own no routable key (MEMORY USAGE reads its key on the HOME shard --
        // a foreign-shard MEMORY USAGE is a documented single-shard-scope limitation, consistent
        // with how the default deployment serves a key's owner). arity Min(2) (token + subcommand);
        // none denyoom; none a txn control verb; none a write. The @admin/@dangerous/@slow ACL
        // categories are assigned in acl/categories.rs. --
        b"SLOWLOG" => &CommandSpec {
            name: b"SLOWLOG",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // HOTKEYS (#428): the faithful Redis 8.6 hot-key tracking container (START/STOP/GET/RESET).
        // An AlwaysHome admin container (token + subcommand, arity Min(2)). `key_spec: None` (the
        // genuinely-no-key case) so the per-command hot-key recording hook never attributes the
        // HOTKEYS verb itself to a fake key (e.g. its subcommand token). @admin/@slow/@dangerous are
        // assigned in acl/categories.rs.
        b"HOTKEYS" => &CommandSpec {
            name: b"HOTKEYS",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"MEMORY" => &CommandSpec {
            name: b"MEMORY",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: Arg2After(b"USAGE"),
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"LATENCY" => &CommandSpec {
            name: b"LATENCY",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // DEBUG conformance subset (#411): an AlwaysHome admin container (token + subcommand,
        // arity Min(2)), like CONFIG/SLOWLOG. NOT key-routed (Redis DEBUG carries no key spec --
        // DEBUG OBJECT reads its key on the LOCAL shard, the same node-local scope Redis cluster
        // gives DEBUG; the conformance suites are single-node so every key is home). NOT a
        // keyspace write (SET-ACTIVE-EXPIRE toggles a node flag, not a key), so `is_write: false`.
        // The @admin/@dangerous ACL categories are assigned in acl/categories.rs.
        b"DEBUG" => &CommandSpec {
            name: b"DEBUG",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: Arg2After(b"OBJECT"),
            denyoom: false,
            control: false,
            is_write: false,
        },
        // CLUSTER (CLUSTER_CONTRACT.md #70, slice 1): the read-only/introspection CLUSTER
        // surface. Like CONFIG it is an admin container command: AlwaysHome (never
        // key-routed -- KEYSLOT computes the slot of an ARGUMENT but the command itself
        // owns no key), arity Min(2) (the token plus a subcommand), not denyoom, not a txn
        // control verb.
        b"CLUSTER" => &CommandSpec {
            name: b"CLUSTER",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- PERSISTENCE (#58 durable on-disk snapshot). SAVE/BGSAVE/LASTSAVE are admin
        // commands with NO key: AlwaysHome (never key-routed), arity Exact(1) each (the bare
        // token; src/commands.def gives SAVE/BGSAVE/LASTSAVE arity 1), not denyoom (they do not
        // allocate keyspace), not a txn control verb, and NOT is_write (they do not mutate the
        // keyspace -- they DUMP it; the replica-read gate must not treat SAVE as a write, and a
        // snapshot is taken on the home shard then fanned out to dump every shard's partition).
        // The cross-shard SAVE/BGSAVE fan-out + the manifest commit live in the binary's serve
        // layer (it owns the per-shard stores + the data_dir + the env Clock for the timestamp).
        b"SAVE" => &CommandSpec {
            name: b"SAVE",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"BGSAVE" => &CommandSpec {
            name: b"BGSAVE",
            // Redis BGSAVE accepts an optional SCHEDULE arg (arity -1); we accept the bare form
            // and ignore a trailing arg, so Min(1).
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"LASTSAVE" => &CommandSpec {
            name: b"LASTSAVE",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- GRACEFUL SHUTDOWN (#139, SHUTDOWN.md). `SHUTDOWN [NOSAVE|SAVE]` is an admin command
        // with NO key: AlwaysHome (never key-routed), arity Min(1) (the bare token plus an OPTIONAL
        // NOSAVE/SAVE modifier; src/commands.def gives SHUTDOWN arity -1), not denyoom (it allocates
        // no keyspace), not a txn control verb, and NOT is_write (it does not mutate the keyspace --
        // it optionally DUMPs it then exits, exactly like SAVE; the replica-read gate must not treat
        // SHUTDOWN as a write). The actual save-on-exit + the process exit-0 live in the binary's
        // serve layer (it owns the per-shard stores, the data_dir, and the env Clock for the save
        // timestamp); the serve router INTERCEPTS SHUTDOWN before this generic dispatch, so this arm
        // is only the never-intercepted fallback (a SHUTDOWN inside MULTI, a documented divergence).
        b"SHUTDOWN" => &CommandSpec {
            name: b"SHUTDOWN",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- ACL. It needs a subcommand. The serve layer handles it, since most of them are about the
        // users of the whole server, so it has no arm in `dispatch_inner`. --
        b"ACL" => &CommandSpec {
            name: b"ACL",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Transaction control (cmd_txn / dispatch). The 6 control verbs (control: true)
        // bypass MULTI queueing; WATCH/UNWATCH arities are -2 / 1 (src/commands.def). --
        b"MULTI" => &CommandSpec {
            name: b"MULTI",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: true,
            is_write: false,
        },
        b"EXEC" => &CommandSpec {
            name: b"EXEC",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: true,
            is_write: false,
        },
        b"DISCARD" => &CommandSpec {
            name: b"DISCARD",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: true,
            is_write: false,
        },
        b"WATCH" => &CommandSpec {
            name: b"WATCH",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: AllFromArg1,
            denyoom: false,
            control: true,
            is_write: false,
        },
        b"UNWATCH" => &CommandSpec {
            name: b"UNWATCH",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // READONLY / READWRITE (REPLICA_READ.md #147, HA-7d): connection commands that set/clear
        // the per-connection read-only bit. AlwaysHome (no key), arity 1, not a write.
        b"READONLY" => &CommandSpec {
            name: b"READONLY",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"READWRITE" => &CommandSpec {
            name: b"READWRITE",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // ASKING (HA-6 online slot migration): the one-shot connection command a client sends after
        // an -ASK redirect, before re-issuing the command at the destination. AlwaysHome (no key),
        // arity 1, not a write. Intercepted by the serve router (which owns the one-shot flag), but
        // registered here so COMMAND/arity see it and the home dispatch has a real arm.
        b"ASKING" => &CommandSpec {
            name: b"ASKING",
            arity: Exact(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Strings (cmd_string). --
        b"GET" => &CommandSpec {
            name: b"GET",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SET" => &CommandSpec {
            name: b"SET",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"SETNX" => &CommandSpec {
            name: b"SETNX",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"GETSET" => &CommandSpec {
            name: b"GETSET",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"STRLEN" => &CommandSpec {
            name: b"STRLEN",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"INCR" => &CommandSpec {
            name: b"INCR",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"DECR" => &CommandSpec {
            name: b"DECR",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"INCRBY" => &CommandSpec {
            name: b"INCRBY",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"DECRBY" => &CommandSpec {
            name: b"DECRBY",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"INCRBYFLOAT" => &CommandSpec {
            name: b"INCRBYFLOAT",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"APPEND" => &CommandSpec {
            name: b"APPEND",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // GETRANGE / SUBSTR: the inclusive signed-range substring read (src/commands.def
        // GETRANGE arity 4; SUBSTR is a literal alias with the same arity 4). KeyedSingle,
        // args[1], a pure READ (not denyoom, not a write).
        b"GETRANGE" => &CommandSpec {
            name: b"GETRANGE",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SUBSTR" => &CommandSpec {
            name: b"SUBSTR",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // SETRANGE: overwrite-with-zero-pad-extend (src/commands.def arity 4). KeyedSingle,
        // args[1], a denyoom WRITE (it can grow the value, so the maxmemory ceiling gates it).
        b"SETRANGE" => &CommandSpec {
            name: b"SETRANGE",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // GETDEL: GET then DEL atomically (src/commands.def arity 2). KeyedSingle, args[1], a
        // WRITE (it removes the key) but NOT denyoom (like DEL, it only frees memory).
        b"GETDEL" => &CommandSpec {
            name: b"GETDEL",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"MGET" => &CommandSpec {
            name: b"MGET",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"MSET" => &CommandSpec {
            name: b"MSET",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: MsetStrided,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // MSETNX: set ALL keys only if NONE exist, atomic all-or-nothing (src/commands.def
        // arity -3). KeyedMulti with the MSET stride key spec (keys at args[1], args[3], ...);
        // the interleaved values are NOT keys. A denyoom WRITE.
        b"MSETNX" => &CommandSpec {
            name: b"MSETNX",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: MsetStrided,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // MSETEX numkeys key value [...] [NX|XX] [EX|PX|EXAT|PXAT|KEEPTTL]: atomic multi-key
        // set with a shared expiration (Redis 8.4, #412). Arity -4 (token + numkeys + >= 1
        // pair). KeyedMulti with the numkeys-strided key spec (keys at args[2], args[4], ...;
        // values + options are NOT keys), so every key is gated through the ACL key-pattern
        // check (the Redis 8.6 ACL-bypass fix). A denyoom WRITE.
        b"MSETEX" => &CommandSpec {
            name: b"MSETEX",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: MsetexNumkeysStrided,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // -- Generic keyspace (cmd_keyspace). --
        b"DEL" => &CommandSpec {
            name: b"DEL",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // DELIFEQ key value: compare-and-delete (Valkey 9.0, #412). Arity 3, KeyedSingle on
        // args[1]. A WRITE but NOT denyoom (a delete only frees memory, like DEL/GETDEL).
        b"DELIFEQ" => &CommandSpec {
            name: b"DELIFEQ",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"EXISTS" => &CommandSpec {
            name: b"EXISTS",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"TYPE" => &CommandSpec {
            name: b"TYPE",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // DUMP key (#129): serialize a value to the Redis blob. Read-only, single-key.
        b"DUMP" => &CommandSpec {
            name: b"DUMP",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // RESTORE key ttl blob [REPLACE|ABSTTL|IDLETIME n|FREQ n] (#129): recreate a value from a
        // DUMP blob. A single-key WRITE that allocates a value (denyoom); arity Min(4).
        b"RESTORE" => &CommandSpec {
            name: b"RESTORE",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"KEYS" => &CommandSpec {
            name: b"KEYS",
            arity: Exact(2),
            class: WholeKeyspace,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SCAN" => &CommandSpec {
            name: b"SCAN",
            arity: Min(2),
            class: WholeKeyspace,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"DBSIZE" => &CommandSpec {
            name: b"DBSIZE",
            arity: Exact(1),
            class: WholeKeyspace,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"RANDOMKEY" => &CommandSpec {
            name: b"RANDOMKEY",
            arity: Exact(1),
            class: WholeKeyspace,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"RENAME" => &CommandSpec {
            name: b"RENAME",
            arity: Exact(3),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"RENAMENX" => &CommandSpec {
            name: b"RENAMENX",
            arity: Exact(3),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"COPY" => &CommandSpec {
            name: b"COPY",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // MOVE has exactly ONE key (args[1]); args[2] is the destination DB index, NOT a
        // key -- so its key_spec is Arg1, and it is NOT denyoom (Redis flags it write-fast).
        b"MOVE" => &CommandSpec {
            name: b"MOVE",
            arity: Exact(3),
            class: KeyedMulti,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"SWAPDB" => &CommandSpec {
            name: b"SWAPDB",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"TOUCH" => &CommandSpec {
            name: b"TOUCH",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"UNLINK" => &CommandSpec {
            name: b"UNLINK",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"FLUSHDB" => &CommandSpec {
            name: b"FLUSHDB",
            arity: Min(1),
            class: WholeKeyspace,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"FLUSHALL" => &CommandSpec {
            name: b"FLUSHALL",
            arity: Min(1),
            class: WholeKeyspace,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- TTL / EXPIRE family (cmd_expire). --
        b"EXPIRE" => &CommandSpec {
            name: b"EXPIRE",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"PEXPIRE" => &CommandSpec {
            name: b"PEXPIRE",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"EXPIREAT" => &CommandSpec {
            name: b"EXPIREAT",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"PEXPIREAT" => &CommandSpec {
            name: b"PEXPIREAT",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"TTL" => &CommandSpec {
            name: b"TTL",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PTTL" => &CommandSpec {
            name: b"PTTL",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"EXPIRETIME" => &CommandSpec {
            name: b"EXPIRETIME",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PEXPIRETIME" => &CommandSpec {
            name: b"PEXPIRETIME",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PERSIST" => &CommandSpec {
            name: b"PERSIST",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"GETEX" => &CommandSpec {
            name: b"GETEX",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"SETEX" => &CommandSpec {
            name: b"SETEX",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"PSETEX" => &CommandSpec {
            name: b"PSETEX",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // -- Lists (cmd_list). --
        b"LPUSH" => &CommandSpec {
            name: b"LPUSH",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"RPUSH" => &CommandSpec {
            name: b"RPUSH",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"LPUSHX" => &CommandSpec {
            name: b"LPUSHX",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"RPUSHX" => &CommandSpec {
            name: b"RPUSHX",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"LPOP" => &CommandSpec {
            name: b"LPOP",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"RPOP" => &CommandSpec {
            name: b"RPOP",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"LLEN" => &CommandSpec {
            name: b"LLEN",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"LRANGE" => &CommandSpec {
            name: b"LRANGE",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"LINDEX" => &CommandSpec {
            name: b"LINDEX",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"LSET" => &CommandSpec {
            name: b"LSET",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"LINSERT" => &CommandSpec {
            name: b"LINSERT",
            arity: Exact(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"LREM" => &CommandSpec {
            name: b"LREM",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"LTRIM" => &CommandSpec {
            name: b"LTRIM",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"LMOVE" => &CommandSpec {
            name: b"LMOVE",
            arity: Exact(5),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"RPOPLPUSH" => &CommandSpec {
            name: b"RPOPLPUSH",
            arity: Exact(3),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"LPOS" => &CommandSpec {
            name: b"LPOS",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT n] (src/commands.def arity -4).
        // KeyedMulti with the numkeys-at-args[1] key spec (keys at args[2..2+numkeys]); the
        // direction + COUNT trail the keys. A WRITE (it pops), NOT denyoom (a pop frees memory).
        b"LMPOP" => &CommandSpec {
            name: b"LMPOP",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- BLOCKING list pops (PROD-9). These are SERVE-LAYER routed (intercepted in
        // `route_and_dispatch` like SUBSCRIBE): they need the per-connection waker + the runtime
        // timer seam to PARK, which `dispatch_inner` cannot reach, so they have NO dispatch arm and
        // are ABSENT from `dispatch_arm_names`. They are `AlwaysHome` (the serve layer attempts the
        // pop on the home shard; the co-located/single-key case is fully supported, multi-shard-
        // spanning blocking is documented), so they do NOT enter the keyed cluster cross-check. The
        // registry entry gives them arity validation (queue-time + the serve-layer arity gate) and
        // `classify` -> AlwaysHome. A WRITE (the pop removes an element); NOT denyoom (a pop frees
        // memory). The arity mirrors src/commands.def (BLPOP/BRPOP -3, BLMOVE 6, BRPOPLPUSH 4,
        // BLMPOP -5).
        b"BLPOP" => &CommandSpec {
            name: b"BLPOP",
            arity: Min(3),
            class: AlwaysHome,
            key_spec: AllButLastArg,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"BRPOP" => &CommandSpec {
            name: b"BRPOP",
            arity: Min(3),
            class: AlwaysHome,
            key_spec: AllButLastArg,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"BLMOVE" => &CommandSpec {
            name: b"BLMOVE",
            arity: Exact(6),
            class: AlwaysHome,
            key_spec: TwoKeysArg1Arg2,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"BRPOPLPUSH" => &CommandSpec {
            name: b"BRPOPLPUSH",
            arity: Exact(4),
            class: AlwaysHome,
            key_spec: TwoKeysArg1Arg2,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"BLMPOP" => &CommandSpec {
            name: b"BLMPOP",
            arity: Min(5),
            class: AlwaysHome,
            key_spec: NumkeysAtArg2,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- Hashes (cmd_hash). --
        b"HSET" => &CommandSpec {
            name: b"HSET",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HMSET" => &CommandSpec {
            name: b"HMSET",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HSETNX" => &CommandSpec {
            name: b"HSETNX",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HGET" => &CommandSpec {
            name: b"HGET",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HMGET" => &CommandSpec {
            name: b"HMGET",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HDEL" => &CommandSpec {
            name: b"HDEL",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"HGETALL" => &CommandSpec {
            name: b"HGETALL",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HKEYS" => &CommandSpec {
            name: b"HKEYS",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HVALS" => &CommandSpec {
            name: b"HVALS",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HLEN" => &CommandSpec {
            name: b"HLEN",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HEXISTS" => &CommandSpec {
            name: b"HEXISTS",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HSTRLEN" => &CommandSpec {
            name: b"HSTRLEN",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HINCRBY" => &CommandSpec {
            name: b"HINCRBY",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HINCRBYFLOAT" => &CommandSpec {
            name: b"HINCRBYFLOAT",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // Hash field TTL (#408). Setters (HEXPIRE family + HPERSIST) are writes; the readers
        // (HTTL family) are reads. All take the key at arg1 and a FIELDS block (arity >= 6 for
        // the setters, which carry a ttl arg, >= 5 for the readers + HPERSIST).
        b"HEXPIRE" => &CommandSpec {
            name: b"HEXPIRE",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"HPEXPIRE" => &CommandSpec {
            name: b"HPEXPIRE",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"HEXPIREAT" => &CommandSpec {
            name: b"HEXPIREAT",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"HPEXPIREAT" => &CommandSpec {
            name: b"HPEXPIREAT",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"HTTL" => &CommandSpec {
            name: b"HTTL",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HPTTL" => &CommandSpec {
            name: b"HPTTL",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HEXPIRETIME" => &CommandSpec {
            name: b"HEXPIRETIME",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HPEXPIRETIME" => &CommandSpec {
            name: b"HPEXPIRETIME",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HPERSIST" => &CommandSpec {
            name: b"HPERSIST",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // Hash field-TTL accessors (#408). Both are writes: HGETDEL deletes the fields, and
        // HGETEX can mutate the field TTLs (so both MOVED on a replica).
        b"HGETDEL" => &CommandSpec {
            name: b"HGETDEL",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"HGETEX" => &CommandSpec {
            name: b"HGETEX",
            arity: Min(5),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // HSETEX (#408) sets field values + TTLs; denyoom (it grows the dataset). arity -6.
        b"HSETEX" => &CommandSpec {
            name: b"HSETEX",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HRANDFIELD" => &CommandSpec {
            name: b"HRANDFIELD",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"HSCAN" => &CommandSpec {
            name: b"HSCAN",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Sets (cmd_set). --
        b"SADD" => &CommandSpec {
            name: b"SADD",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"SREM" => &CommandSpec {
            name: b"SREM",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"SMEMBERS" => &CommandSpec {
            name: b"SMEMBERS",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SISMEMBER" => &CommandSpec {
            name: b"SISMEMBER",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SMISMEMBER" => &CommandSpec {
            name: b"SMISMEMBER",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SCARD" => &CommandSpec {
            name: b"SCARD",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SPOP" => &CommandSpec {
            name: b"SPOP",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"SRANDMEMBER" => &CommandSpec {
            name: b"SRANDMEMBER",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SMOVE" => &CommandSpec {
            name: b"SMOVE",
            arity: Exact(4),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"SINTER" => &CommandSpec {
            name: b"SINTER",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SUNION" => &CommandSpec {
            name: b"SUNION",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SDIFF" => &CommandSpec {
            name: b"SDIFF",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SINTERCARD" => &CommandSpec {
            name: b"SINTERCARD",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SINTERSTORE" => &CommandSpec {
            name: b"SINTERSTORE",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"SUNIONSTORE" => &CommandSpec {
            name: b"SUNIONSTORE",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"SDIFFSTORE" => &CommandSpec {
            name: b"SDIFFSTORE",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"SSCAN" => &CommandSpec {
            name: b"SSCAN",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Sorted sets (cmd_zset). --
        b"ZADD" => &CommandSpec {
            name: b"ZADD",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"ZINCRBY" => &CommandSpec {
            name: b"ZINCRBY",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"ZREM" => &CommandSpec {
            name: b"ZREM",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"ZSCORE" => &CommandSpec {
            name: b"ZSCORE",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZMSCORE" => &CommandSpec {
            name: b"ZMSCORE",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZCARD" => &CommandSpec {
            name: b"ZCARD",
            arity: Exact(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZRANK" => &CommandSpec {
            name: b"ZRANK",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZREVRANK" => &CommandSpec {
            name: b"ZREVRANK",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZCOUNT" => &CommandSpec {
            name: b"ZCOUNT",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZLEXCOUNT" => &CommandSpec {
            name: b"ZLEXCOUNT",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZRANGE" => &CommandSpec {
            name: b"ZRANGE",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZREVRANGE" => &CommandSpec {
            name: b"ZREVRANGE",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZRANGEBYSCORE" => &CommandSpec {
            name: b"ZRANGEBYSCORE",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZREVRANGEBYSCORE" => &CommandSpec {
            name: b"ZREVRANGEBYSCORE",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZRANGEBYLEX" => &CommandSpec {
            name: b"ZRANGEBYLEX",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZREVRANGEBYLEX" => &CommandSpec {
            name: b"ZREVRANGEBYLEX",
            arity: Min(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZREMRANGEBYRANK" => &CommandSpec {
            name: b"ZREMRANGEBYRANK",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"ZREMRANGEBYSCORE" => &CommandSpec {
            name: b"ZREMRANGEBYSCORE",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"ZREMRANGEBYLEX" => &CommandSpec {
            name: b"ZREMRANGEBYLEX",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"ZPOPMIN" => &CommandSpec {
            name: b"ZPOPMIN",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"ZPOPMAX" => &CommandSpec {
            name: b"ZPOPMAX",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"ZRANDMEMBER" => &CommandSpec {
            name: b"ZRANDMEMBER",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZSCAN" => &CommandSpec {
            name: b"ZSCAN",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZRANGESTORE" => &CommandSpec {
            name: b"ZRANGESTORE",
            arity: Min(5),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"ZUNION" => &CommandSpec {
            name: b"ZUNION",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZINTER" => &CommandSpec {
            name: b"ZINTER",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZDIFF" => &CommandSpec {
            name: b"ZDIFF",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"ZUNIONSTORE" => &CommandSpec {
            name: b"ZUNIONSTORE",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: ZstoreDestNumkeysAtArg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"ZINTERSTORE" => &CommandSpec {
            name: b"ZINTERSTORE",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: ZstoreDestNumkeysAtArg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"ZDIFFSTORE" => &CommandSpec {
            name: b"ZDIFFSTORE",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: ZstoreDestNumkeysAtArg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"ZINTERCARD" => &CommandSpec {
            name: b"ZINTERCARD",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // ZMPOP numkeys key [key ...] MIN|MAX [COUNT n] (src/commands.def arity -4).
        // KeyedMulti with the numkeys-at-args[1] key spec (keys at args[2..2+numkeys]); the
        // direction + COUNT trail the keys. A WRITE (it pops), NOT denyoom (a pop frees memory).
        b"ZMPOP" => &CommandSpec {
            name: b"ZMPOP",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: NumkeysAtArg1,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- BLOCKING zset pops (PROD-9). SERVE-LAYER routed exactly like the blocking list pops
        // above (AlwaysHome, no dispatch arm, absent from `dispatch_arm_names`): the serve layer
        // attempts the pop on the home shard and PARKS on the per-shard FIFO waiter registry when
        // every key is empty. A WRITE; NOT denyoom. Arity mirrors src/commands.def (BZPOPMIN/
        // BZPOPMAX -3, BZMPOP -5).
        b"BZPOPMIN" => &CommandSpec {
            name: b"BZPOPMIN",
            arity: Min(3),
            class: AlwaysHome,
            key_spec: AllButLastArg,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"BZPOPMAX" => &CommandSpec {
            name: b"BZPOPMAX",
            arity: Min(3),
            class: AlwaysHome,
            key_spec: AllButLastArg,
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"BZMPOP" => &CommandSpec {
            name: b"BZMPOP",
            arity: Min(5),
            class: AlwaysHome,
            key_spec: NumkeysAtArg2,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // WAIT numreplicas timeout (PROD-9): block until at least `numreplicas` replicas have
        // acknowledged this connection's writes, or `timeout` ms elapse; reply the integer count
        // of acked replicas. SERVE-LAYER routed (it reads the runtime in-sync replica ack count +
        // the timer seam, neither in `dispatch_inner`): AlwaysHome, no dispatch arm, no keys (it
        // touches no keyspace, so NOT a write). Arity 3 (src/commands.def).
        b"WAIT" => &CommandSpec {
            name: b"WAIT",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Bitmaps (cmd_bitmap). --
        b"SETBIT" => &CommandSpec {
            name: b"SETBIT",
            arity: Exact(4),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"GETBIT" => &CommandSpec {
            name: b"GETBIT",
            arity: Exact(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"BITCOUNT" => &CommandSpec {
            name: b"BITCOUNT",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"BITPOS" => &CommandSpec {
            name: b"BITPOS",
            arity: Min(3),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"BITOP" => &CommandSpec {
            name: b"BITOP",
            arity: Min(4),
            class: KeyedMulti,
            key_spec: BitopDestArg2SourcesFrom3,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"BITFIELD" => &CommandSpec {
            name: b"BITFIELD",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"BITFIELD_RO" => &CommandSpec {
            name: b"BITFIELD_RO",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- HyperLogLog (cmd_hll). All three are Redis arity -2 (Min(2)). --
        b"PFADD" => &CommandSpec {
            name: b"PFADD",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"PFCOUNT" => &CommandSpec {
            name: b"PFCOUNT",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PFMERGE" => &CommandSpec {
            name: b"PFMERGE",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: AllFromArg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // PFDEBUG <sub> <key> (#242 part 3): the HLL introspection verbs (GETREG / ENCODING /
        // TODENSE). The key is args[2], so it routes like OBJECT (KeyedMulti + ObjectArg2 --
        // KeyedSingle would misroute on args[1], the subcommand). A single key never spans
        // shards, so it always takes the co-located path to that one owner. is_write + denyoom
        // because TODENSE mutates in place and can allocate the 12304-byte dense object; Redis
        // likewise flags PFDEBUG as a write.
        b"PFDEBUG" => &CommandSpec {
            name: b"PFDEBUG",
            arity: Min(3),
            class: KeyedMulti,
            key_spec: ObjectArg2,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // -- Generic: SORT / SORT_RO (cmd_sort). --
        // SORT key [...] [STORE dest] (src/commands.def arity -2). KeyedMulti with the SortKeys
        // spec (the source key args[1] PLUS the STORE dest when present, so the ACL per-key check
        // and the cluster slot check see BOTH keys). A denyoom WRITE (the STORE form writes the
        // dest; even the non-STORE form is conservatively a write since the registry has one
        // is_write per command and SORT-with-STORE mutates). The BY/GET pattern keys are NOT
        // extracted (Redis's SORT getkeys returns only the source + STORE dest).
        b"SORT" => &CommandSpec {
            name: b"SORT",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: SortKeys,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // SORT_RO key [...] (src/commands.def arity -2): the read-only SORT (NO STORE). The
        // SortKeys spec yields just the source key here (SORT_RO has no STORE token). A pure
        // READ: not denyoom, not a write (so a replica / a `+@read -@write` user can run it).
        b"SORT_RO" => &CommandSpec {
            name: b"SORT_RO",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Introspection (cmd_introspect). --
        b"OBJECT" => &CommandSpec {
            name: b"OBJECT",
            arity: Min(2),
            class: KeyedMulti,
            key_spec: ObjectArg2,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- INTERNAL cross-shard verb (cmd_set::cmd_icstoreset), COORDINATOR.md #107 Stage
        // 2b. `__ICSTORESET dest m...` writes a spanning set-*STORE result to the dest owner
        // (a single-key denyoom write keyed on args[1]). It is in the registry so it routes /
        // admits like any keyed write AND so the registry-vs-dispatch cross-check stays exact,
        // but it is CLIENT-UNREACHABLE: the serve-loop router and the queue-time validator
        // reject it before routing, so a client `__ICSTORESET` gets unknown-command; only the
        // coordinator issues it internally. Arity Min(2) (token + dest; members optional). --
        b"__ICSTORESET" => &CommandSpec {
            name: b"__ICSTORESET",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // -- INTERNAL cross-shard verb (cmd_zset::cmd_icstorezset), COORDINATOR.md #107 Stage
        // 2b-2. `__ICSTOREZSET dest m1 s1 ...` writes a spanning zset *STORE / ZRANGESTORE
        // result to the dest owner (a single-key denyoom write keyed on args[1]). It is in the
        // registry so it routes / admits like any keyed write AND so the registry-vs-dispatch
        // cross-check stays exact, but it is CLIENT-UNREACHABLE: the serve-loop router and the
        // queue-time validator reject it before routing, so a client `__ICSTOREZSET` gets
        // unknown-command; only the coordinator issues it internally. Arity Min(2) (token +
        // dest; member/score pairs optional). --
        b"__ICSTOREZSET" => &CommandSpec {
            name: b"__ICSTOREZSET",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // -- INTERNAL cross-shard verb (cmd_hll::cmd_icstorehll), COORDINATOR.md #107 Stage
        // 2b-3. `__ICSTOREHLL dest <dense-hll-bytes>` writes a spanning-PFMERGE merged HLL to
        // the dest owner (a single-key denyoom write keyed on args[1]) with the dest TTL
        // PRESERVED (unlike the set/zset *STORE verbs, which clear it). It is in the registry
        // so it routes / admits like any keyed write AND so the registry-vs-dispatch
        // cross-check stays exact, but it is CLIENT-UNREACHABLE: the serve-loop router rejects
        // it before routing, so a client `__ICSTOREHLL` gets unknown-command; only the
        // coordinator issues it internally. Arity Min(2) (token + dest; the object follows). --
        b"__ICSTOREHLL" => &CommandSpec {
            name: b"__ICSTOREHLL",
            arity: Min(2),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        // -- Pub/Sub (SERVER_PUSH.md #20, PR 91a; handled in the SERVE layer, NOT
        // `dispatch_inner`). SUBSCRIBE/UNSUBSCRIBE/PUBLISH are AlwaysHome (no routable key:
        // they register/look-up the per-shard subscription table on the connection's home
        // shard, and PUBLISH fans out via the coordinator), control: false, denyoom: false.
        // They are in the registry so their arity is validated and `classify` returns
        // AlwaysHome (the router never treats them as keyed/whole-keyspace); the serve loop
        // intercepts them before dispatch, so they have NO `dispatch_inner` arm and are NOT
        // in `dispatch_arm_names` (the cross-check enumerates only the dispatch-arm list). --
        b"SUBSCRIBE" => &CommandSpec {
            name: b"SUBSCRIBE",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"UNSUBSCRIBE" => &CommandSpec {
            name: b"UNSUBSCRIBE",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Pattern Pub/Sub + introspection (SERVER_PUSH.md #20, PR 91b; also SERVE-layer
        // routed, NOT `dispatch_inner`). PSUBSCRIBE (arity Min 2) / PUNSUBSCRIBE (arity Min 1,
        // zero-pattern unsubscribe-all) register/look-up the per-shard `patterns` table on the
        // home shard; PUBSUB (arity Min 2: a subcommand is required) fans the introspection
        // gather out via the coordinator. All AlwaysHome (no routable key), control: false,
        // denyoom: false. In the registry so arity validates + `classify` returns AlwaysHome;
        // intercepted in the serve loop, so NO `dispatch_inner` arm + NOT in `dispatch_arm_names`. --
        b"PSUBSCRIBE" => &CommandSpec {
            name: b"PSUBSCRIBE",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PUNSUBSCRIBE" => &CommandSpec {
            name: b"PUNSUBSCRIBE",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PUBSUB" => &CommandSpec {
            name: b"PUBSUB",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"PUBLISH" => &CommandSpec {
            name: b"PUBLISH",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- Sharded Pub/Sub (#410; also SERVE-layer routed, NOT `dispatch_inner`). SSUBSCRIBE
        // (arity Min 2) / SUNSUBSCRIBE (arity Min 1, zero-channel unsubscribe-all) register the
        // per-shard `shard_channels` table; SPUBLISH (arity Exact 3) fans out via the coordinator.
        // AlwaysHome on a single node (the channel-slot -> owner-node routing is a cluster-mode
        // follow-up; node-local delivery is already confined since pub/sub does not cross nodes).
        // In the registry so arity validates + `classify` returns AlwaysHome; intercepted in the
        // serve loop, so NO `dispatch_inner` arm + NOT in `dispatch_arm_names`. --
        b"SSUBSCRIBE" => &CommandSpec {
            name: b"SSUBSCRIBE",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SUNSUBSCRIBE" => &CommandSpec {
            name: b"SUNSUBSCRIBE",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SPUBLISH" => &CommandSpec {
            name: b"SPUBLISH",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- INTERNAL cross-shard SHARDED pub/sub fan-out verb (#410), the SPUBLISH analog of
        // `__ICPUBLISH`. `__ICSPUBLISH <channel> <payload>` delivers to a shard's LOCAL
        // shard-channel subscribers and returns the local receiver count. AlwaysHome; in the
        // registry so the cross-check stays exact, but CLIENT-UNREACHABLE (the serve-loop router
        // rejects a client `__ICSPUBLISH` like `__ICPUBLISH`); only the coordinator issues it.
        // Arity Exact(3); handled by the coordinator's run_remote pub/sub branch, so absent from
        // `dispatch_arm_names`. --
        b"__ICSPUBLISH" => &CommandSpec {
            name: b"__ICSPUBLISH",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- INTERNAL cross-shard pub/sub fan-out verb (SERVER_PUSH.md #20 / COORDINATOR.md
        // #107, PR 91a). `__ICPUBLISH <channel> <payload>` delivers to a shard's LOCAL
        // subscribers and returns the local receiver count. AlwaysHome (no routable key); in
        // the registry so the cross-check stays exact, but CLIENT-UNREACHABLE: the serve-loop
        // router rejects a client `__ICPUBLISH` with unknown-command (the same gate as the
        // `__ICSTORE*` verbs); only the coordinator issues it. Arity Exact(3) (token + channel
        // + payload). It is handled by the coordinator's run_remote pub/sub branch, NOT a
        // `dispatch_inner` arm, so it too is absent from `dispatch_arm_names`. --
        b"__ICPUBLISH" => &CommandSpec {
            name: b"__ICPUBLISH",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: true,
        },
        // -- INTERNAL cross-shard PUBSUB-introspection gather verb (SERVER_PUSH.md #20 /
        // COORDINATOR.md #107, PR 91b). `__ICPUBSUB <subcommand> [args]` returns a shard's LOCAL
        // introspection partial. AlwaysHome (no routable key); in the registry so the cross-check
        // stays exact, but CLIENT-UNREACHABLE: the serve-loop router rejects a client `__ICPUBSUB`
        // with unknown-command (the same gate as `__ICPUBLISH`); only the coordinator issues it.
        // Arity Min(2) (token + subcommand; NUMSUB carries channels after). It is handled by the
        // coordinator's run_remote pub/sub branch, NOT a `dispatch_inner` arm, so it too is absent
        // from `dispatch_arm_names`. --
        b"__ICPUBSUB" => &CommandSpec {
            name: b"__ICPUBSUB",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: NoKeys,
            denyoom: false,
            control: false,
            is_write: false,
        },
        _ => return None,
    };
    Some(spec)
}

/// The CLIENT-VISIBLE command tokens this server implements, in a stable order, for the
/// `COMMAND` / `COMMAND COUNT` / `COMMAND INFO` introspection (#158, PROD-8 driver matrix).
///
/// CLUSTER-AWARE CLIENT REQUIREMENT: a cluster client (redis-py `RedisCluster`, go-redis,
/// ioredis) calls bare `COMMAND` at connect to build its command -> key-position table so it can
/// compute the slot of each command's keys and route to the owning node. An EMPTY `COMMAND` reply
/// (the prior PR-1 stub) makes redis-py raise `"<CMD> command doesn't exist in Redis commands"`
/// and refuse to route ANY keyed op. Surfacing the real table from this single-source registry
/// fixes that without touching the data path.
///
/// The internal cross-shard verbs (`__ICSTORE*`, `__ICPUBLISH`, `__ICPUBSUB`) are EXCLUDED: they
/// are client-unreachable (the serve-loop router rejects a client that sends them), so they must
/// not appear in the public command table a client builds its routing from. Every other registry
/// entry is included. The list is asserted to match the registry (minus the internal verbs) by
/// `tests::client_command_names_match_registry`, so it cannot drift.
pub const CLIENT_COMMAND_NAMES: &[&[u8]] = &[
    // Tier-0 / connection / admin.
    b"PING",
    b"ECHO",
    b"LOLWUT",
    b"HELLO",
    b"AUTH",
    b"SELECT",
    b"QUIT",
    b"RESET",
    b"READONLY",
    b"READWRITE",
    b"CLIENT",
    b"COMMAND",
    b"INFO",
    b"CONFIG",
    b"SLOWLOG",
    b"MEMORY",
    b"LATENCY",
    b"HOTKEYS",
    b"DEBUG",
    b"CLUSTER",
    b"SAVE",
    b"BGSAVE",
    b"LASTSAVE",
    b"SHUTDOWN",
    // Transaction control.
    b"MULTI",
    b"EXEC",
    b"DISCARD",
    b"WATCH",
    b"UNWATCH",
    // Strings.
    b"GET",
    b"SET",
    b"SETNX",
    b"GETSET",
    b"STRLEN",
    b"INCR",
    b"DECR",
    b"INCRBY",
    b"DECRBY",
    b"INCRBYFLOAT",
    b"APPEND",
    b"GETRANGE",
    b"SUBSTR",
    b"SETRANGE",
    b"GETDEL",
    b"MGET",
    b"MSET",
    b"MSETNX",
    b"MSETEX",
    b"DELIFEQ",
    // Keyspace.
    b"DEL",
    b"EXISTS",
    b"TYPE",
    b"DUMP",
    b"RESTORE",
    b"KEYS",
    b"SCAN",
    b"DBSIZE",
    b"RANDOMKEY",
    b"RENAME",
    b"RENAMENX",
    b"COPY",
    b"MOVE",
    b"SWAPDB",
    b"TOUCH",
    b"UNLINK",
    b"FLUSHDB",
    b"FLUSHALL",
    // TTL / EXPIRE.
    b"EXPIRE",
    b"PEXPIRE",
    b"EXPIREAT",
    b"PEXPIREAT",
    b"TTL",
    b"PTTL",
    b"EXPIRETIME",
    b"PEXPIRETIME",
    b"PERSIST",
    b"GETEX",
    b"SETEX",
    b"PSETEX",
    // Lists.
    b"LPUSH",
    b"RPUSH",
    b"LPUSHX",
    b"RPUSHX",
    b"LPOP",
    b"RPOP",
    b"LLEN",
    b"LRANGE",
    b"LINDEX",
    b"LSET",
    b"LINSERT",
    b"LREM",
    b"LTRIM",
    b"LMOVE",
    b"RPOPLPUSH",
    b"LPOS",
    b"LMPOP",
    b"BLPOP",
    b"BRPOP",
    b"BLMOVE",
    b"BRPOPLPUSH",
    b"BLMPOP",
    // Hashes.
    b"HSET",
    b"HMSET",
    b"HSETNX",
    b"HGET",
    b"HMGET",
    b"HDEL",
    b"HGETALL",
    b"HKEYS",
    b"HVALS",
    b"HLEN",
    b"HEXISTS",
    b"HSTRLEN",
    b"HINCRBY",
    b"HINCRBYFLOAT",
    b"HRANDFIELD",
    b"HSCAN",
    b"HEXPIRE",
    b"HPEXPIRE",
    b"HEXPIREAT",
    b"HPEXPIREAT",
    b"HTTL",
    b"HPTTL",
    b"HEXPIRETIME",
    b"HPEXPIRETIME",
    b"HPERSIST",
    b"HGETDEL",
    b"HGETEX",
    b"HSETEX",
    // Sets.
    b"SADD",
    b"SREM",
    b"SMEMBERS",
    b"SISMEMBER",
    b"SMISMEMBER",
    b"SCARD",
    b"SPOP",
    b"SRANDMEMBER",
    b"SMOVE",
    b"SINTER",
    b"SUNION",
    b"SDIFF",
    b"SINTERCARD",
    b"SINTERSTORE",
    b"SUNIONSTORE",
    b"SDIFFSTORE",
    b"SSCAN",
    // Sorted sets.
    b"ZADD",
    b"ZINCRBY",
    b"ZREM",
    b"ZSCORE",
    b"ZMSCORE",
    b"ZCARD",
    b"ZRANK",
    b"ZREVRANK",
    b"ZCOUNT",
    b"ZLEXCOUNT",
    b"ZRANGE",
    b"ZREVRANGE",
    b"ZRANGEBYSCORE",
    b"ZREVRANGEBYSCORE",
    b"ZRANGEBYLEX",
    b"ZREVRANGEBYLEX",
    b"ZREMRANGEBYRANK",
    b"ZREMRANGEBYSCORE",
    b"ZREMRANGEBYLEX",
    b"ZPOPMIN",
    b"ZPOPMAX",
    b"ZRANDMEMBER",
    b"ZSCAN",
    b"ZRANGESTORE",
    b"ZUNION",
    b"ZINTER",
    b"ZDIFF",
    b"ZUNIONSTORE",
    b"ZINTERSTORE",
    b"ZDIFFSTORE",
    b"ZINTERCARD",
    b"ZMPOP",
    b"BZPOPMIN",
    b"BZPOPMAX",
    b"BZMPOP",
    b"WAIT",
    // Bitmaps.
    b"SETBIT",
    b"GETBIT",
    b"BITCOUNT",
    b"BITPOS",
    b"BITOP",
    b"BITFIELD",
    b"BITFIELD_RO",
    // HyperLogLog.
    b"PFADD",
    b"PFCOUNT",
    b"PFMERGE",
    b"PFDEBUG",
    // Generic.
    b"SORT",
    b"SORT_RO",
    // Introspection.
    b"OBJECT",
    // Pub/sub.
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"PUBLISH",
    b"PUBSUB",
    b"SSUBSCRIBE",
    b"SUNSUBSCRIBE",
    b"SPUBLISH",
    // The rest.
    b"ACL",
    b"ASKING",
];

/// The STABLE ordinal of a client command in [`CLIENT_COMMAND_NAMES`] (#527), for indexing a shard's
/// per-command COMMANDSTATS atomic slot ([`ironcache_observe::ShardCounters::on_command_stat`]) so
/// the node-wide INFO COMMANDSTATS rollup sums each command across shards -- the per-command analog
/// of what #545 did for the top-level `# Stats`.
///
/// Backed by a once-built name->ordinal map so the serve loop's per-command lookup is ONE hash (the
/// SAME cost the prior per-shard `CommandStats` HashMap tally paid), with no allocation. `None` for a
/// token not in the client table -- the internal `__IC*` verbs, which `spec_of` rejects and the serve
/// loop never records. The ordinals are dense over `[0, CLIENT_COMMAND_NAMES.len())`, which
/// `command_stat_slots_fit_the_registry` asserts fits [`ironcache_observe::COMMAND_STAT_SLOTS`].
#[must_use]
pub fn command_stat_index(name: &[u8]) -> Option<usize> {
    use std::collections::HashMap;
    use std::sync::OnceLock;
    static INDEX: OnceLock<HashMap<&'static [u8], usize>> = OnceLock::new();
    INDEX
        .get_or_init(|| {
            CLIENT_COMMAND_NAMES
                .iter()
                .enumerate()
                .map(|(i, &n)| (n, i))
                .collect()
        })
        .get(name)
        .copied()
}

/// Render the node-wide INFO `# Commandstats` BODY (no header) from the cross-shard per-command
/// rollup (#527: [`ironcache_observe::MetricsRegistry::aggregate_command_stats`]). One
/// `cmdstat_<lowercased name>:calls=..,usec=..,usec_per_call=..,rejected_calls=..,failed_calls=..`
/// line per command with a non-zero call count, mapping each [`CLIENT_COMMAND_NAMES`] ordinal back to
/// its name (`agg[ordinal]`). SORTED by name so the body is deterministic (ADR-0003), and carrying
/// the exact Redis field shape go-redis / redis-py parse -- the SAME shape the prior serving-shard
/// `CommandStats::render_commandstats` produced, now node-wide.
pub fn render_commandstats_agg(out: &mut String, agg: &[ironcache_observe::CmdStat]) {
    use core::fmt::Write;
    let mut rows: Vec<(&'static [u8], ironcache_observe::CmdStat)> = CLIENT_COMMAND_NAMES
        .iter()
        .enumerate()
        .filter_map(|(i, &name)| {
            let s = *agg.get(i)?;
            (s.calls > 0).then_some((name, s))
        })
        .collect();
    rows.sort_unstable_by(|a, b| a.0.cmp(b.0));
    for (name, s) in rows {
        let lname = String::from_utf8_lossy(name).to_ascii_lowercase();
        #[allow(clippy::cast_precision_loss)]
        let per_call = if s.calls == 0 {
            0.0
        } else {
            s.usec as f64 / s.calls as f64
        };
        let _ = write!(
            out,
            "cmdstat_{lname}:calls={},usec={},usec_per_call={per_call:.2},rejected_calls={},failed_calls={}\r\n",
            s.calls, s.usec, s.rejected_calls, s.failed_calls
        );
    }
}

/// The Redis `COMMAND` key-position triple `(first_key, last_key, step)` plus a `movable` flag for
/// a command's [`KeySpecKind`] (#158). These are the positions a cluster client reads to find a
/// command's keys WITHOUT a server round-trip (the `begin_search index` / `find_keys range` spec).
///
/// * `first_key` / `last_key` are 1-based arg positions; a NEGATIVE `last_key` counts from the end
///   (Redis: `-1` = the last arg). `step` is the stride between successive keys.
/// * A command with NO key is `(0, 0, 0)`, the Redis "no keys" marker.
/// * `movable == true` flags a command whose key positions depend on a `numkeys` arg, a subcommand
///   or an option scan (NumkeysAtArg1 / ZstoreDestNumkeysAtArg2 / SortKeys / ObjectArg2 / ...): a
///   cluster client then falls back to `COMMAND GETKEYS` (which calls [`extract_keys`]) instead of
///   the static positions. For those we still report a best-effort `first_key` (Redis does too) so
///   a client that ignores `movablekeys` at least starts at the right offset.
// `match_same_arms` allowed: each `KeySpecKind` arm is kept SEPARATE (even when two arms share the
// same positions) so the per-kind mapping stays one-line-per-kind self-documenting, mirroring the
// `spec_of` registry's same allow. Merging same-valued arms would group unrelated key shapes.
#[allow(clippy::match_same_arms)]
#[must_use]
pub fn command_key_positions(spec: &CommandSpec) -> (i64, i64, i64, bool) {
    match spec.key_spec {
        KeySpecKind::NoKeys => (0, 0, 0, false),
        KeySpecKind::Arg1 => (1, 1, 1, false),
        // BLPOP key [key ...] timeout: the last key is the last argument but one.
        KeySpecKind::AllButLastArg => (1, -2, 1, false),
        // numkeys at arg 2 -> movable; best-effort first key is arg 3.
        KeySpecKind::NumkeysAtArg2 => (3, 3, 1, true),
        // MEMORY USAGE key: movable, because the other subcommands have no key.
        KeySpecKind::Arg2After(_) => (2, 2, 1, true),
        // DEL/EXISTS/MGET/... : keys are args[1..], step 1.
        KeySpecKind::AllFromArg1 => (1, -1, 1, false),
        // MSET key value [key value ...] : keys at 1,3,5,..., step 2.
        KeySpecKind::MsetStrided => (1, -1, 2, false),
        // RENAME/COPY/SMOVE/LMOVE/... : keys at args 1 and 2.
        KeySpecKind::TwoKeysArg1Arg2 => (1, 2, 1, false),
        // BITOP <op> <dest> <src...> : dest=2, sources=3.. -> first key is arg 2; movable (the op
        // at arg 1 is not a key).
        KeySpecKind::BitopDestArg2SourcesFrom3 => (2, -1, 1, true),
        // numkeys at arg 1 -> movable; best-effort first key is arg 2.
        KeySpecKind::NumkeysAtArg1 => (2, 2, 1, true),
        // MSETEX numkeys at arg 1 -> movable; best-effort first key is arg 2, stride 2.
        KeySpecKind::MsetexNumkeysStrided => (2, 2, 2, true),
        // dest=1, numkeys at arg 2, sources from 3 -> movable; first key (the dest) is arg 1.
        KeySpecKind::ZstoreDestNumkeysAtArg2 => (1, 1, 1, true),
        // OBJECT <sub> <key> : the key is arg 2 -> movable (the subcommand at arg 1 is not a key).
        KeySpecKind::ObjectArg2 => (2, 2, 1, true),
        // SORT <key> [... STORE dest] : the source key is arg 1; the STORE dest is option-scanned
        // -> movable, first key arg 1.
        KeySpecKind::SortKeys => (1, 1, 1, true),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use bytes::Bytes;

    fn req(parts: &[&[u8]]) -> Request {
        Request {
            args: parts.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
        }
    }

    /// The per-command WRITE classifier the `CLIENT PAUSE WRITE` serve-loop gate uses. A plain write
    /// (SET) is a write; a read (GET) / admin (PING/INFO/SAVE/CLIENT/AUTH) is not. EXEC is a write
    /// IFF its staged batch holds a write, and a command being queued inside an open MULTI is not
    /// held (only its EXEC is). An unknown command is conservatively a write.
    #[test]
    fn write_for_pause_classifies_reads_admin_writes_and_exec() {
        // Plain write vs read vs admin (NOT in a MULTI).
        assert!(request_is_write_for_pause(b"SET", false, &[]));
        assert!(request_is_write_for_pause(b"DEL", false, &[]));
        assert!(!request_is_write_for_pause(b"GET", false, &[]));
        assert!(!request_is_write_for_pause(b"PING", false, &[]));
        assert!(!request_is_write_for_pause(b"INFO", false, &[]));
        assert!(!request_is_write_for_pause(b"SAVE", false, &[]));
        assert!(!request_is_write_for_pause(b"CLIENT", false, &[]));
        assert!(!request_is_write_for_pause(b"AUTH", false, &[]));
        assert!(!request_is_write_for_pause(b"ACL", false, &[]));
        // Unknown command: conservatively a write.
        assert!(request_is_write_for_pause(b"NOTACOMMAND", false, &[]));
        // Queued inside an open MULTI: the command does not execute now, so it is NOT held here
        // (even a SET) -- only the EXEC that runs the batch is.
        assert!(!request_is_write_for_pause(b"SET", true, &[]));
        assert!(!request_is_write_for_pause(b"GET", true, &[]));
        // EXEC of a batch with a write -> a write. spec_of(EXEC).control is true, so this is reached
        // even while in_multi.
        let write_batch = [req(&[b"SET", b"k", b"v"]), req(&[b"GET", b"k"])];
        assert!(request_is_write_for_pause(b"EXEC", true, &write_batch));
        // EXEC of a read-only batch -> not a write (reads proceed under a WRITE pause).
        let read_batch = [req(&[b"GET", b"k"]), req(&[b"TTL", b"k"])];
        assert!(!request_is_write_for_pause(b"EXEC", true, &read_batch));
        // EXEC of an empty transaction -> not a write.
        assert!(!request_is_write_for_pause(b"EXEC", true, &[]));
    }

    /// COMMAND-TABLE CONSISTENCY (#158): every name in [`CLIENT_COMMAND_NAMES`] is a real registry
    /// command, the list has no duplicates, and it excludes the internal cross-shard verbs (which a
    /// client must never see in the command table it routes from). A drift here would feed a cluster
    /// client a wrong/empty table and break MOVED-routing, exactly the bug the driver matrix found.
    #[test]
    fn client_command_names_match_registry() {
        use std::collections::BTreeSet;
        let mut seen: BTreeSet<&[u8]> = BTreeSet::new();
        for name in CLIENT_COMMAND_NAMES {
            assert!(
                spec_of(name).is_some(),
                "CLIENT_COMMAND_NAMES has {:?} which has no registry spec",
                String::from_utf8_lossy(name)
            );
            assert!(
                !name.starts_with(b"__IC"),
                "internal verb {:?} must NOT be in the client command table",
                String::from_utf8_lossy(name)
            );
            assert!(
                seen.insert(name),
                "duplicate command name {:?} in CLIENT_COMMAND_NAMES",
                String::from_utf8_lossy(name)
            );
        }
        // And the other way round: no command of the table is missing. The table is a `match`, so its
        // names can only be read from its source, which also names the subcommands.
        let table = include_str!("command_spec.rs");
        let names = table
            .lines()
            .filter_map(|line| line.trim().strip_prefix("name: b\"")?.strip_suffix("\","))
            .filter(|name| spec_of(name.as_bytes()).is_some());
        for name in names {
            assert!(
                seen.contains(name.as_bytes()) || name.starts_with("__IC"),
                "CLIENT_COMMAND_NAMES lacks {name}"
            );
        }
    }

    /// COMMANDSTATS ordinal coherence (#527): every client command has a DENSE ordinal that fits the
    /// per-shard atomic COMMANDSTATS table capacity ([`ironcache_observe::COMMAND_STAT_SLOTS`]), the
    /// ordinal round-trips (name -> index -> name), and an internal verb has none. If the command
    /// surface ever outgrows the slot cap, this fails so the cap is bumped (never a silently-dropped
    /// command in INFO COMMANDSTATS).
    #[test]
    fn command_stat_slots_fit_the_registry() {
        assert!(
            CLIENT_COMMAND_NAMES.len() <= ironcache_observe::COMMAND_STAT_SLOTS,
            "COMMAND_STAT_SLOTS ({}) must cover every client command ({})",
            ironcache_observe::COMMAND_STAT_SLOTS,
            CLIENT_COMMAND_NAMES.len()
        );
        for (i, &name) in CLIENT_COMMAND_NAMES.iter().enumerate() {
            assert_eq!(
                command_stat_index(name),
                Some(i),
                "ordinal must round-trip for {:?}",
                String::from_utf8_lossy(name)
            );
        }
        // An internal cross-shard verb is never a client command, so it has no stat ordinal.
        assert_eq!(command_stat_index(ICINFOKEYSPACE), None);
    }

    /// COMMANDSTATS render (#527): the node-wide aggregate renders one `cmdstat_<name>` line per
    /// command with a non-zero call count, in the Redis field shape, sorted for determinism, and
    /// OMITS zero-call commands.
    #[test]
    fn render_commandstats_agg_shapes_and_skips_zero() {
        let mut agg =
            vec![ironcache_observe::CmdStat::default(); ironcache_observe::COMMAND_STAT_SLOTS];
        let get = command_stat_index(b"GET").unwrap();
        let set = command_stat_index(b"SET").unwrap();
        agg[get] = ironcache_observe::CmdStat {
            calls: 3,
            usec: 30,
            rejected_calls: 0,
            failed_calls: 1,
        };
        agg[set] = ironcache_observe::CmdStat {
            calls: 2,
            usec: 10,
            rejected_calls: 0,
            failed_calls: 0,
        };
        let mut out = String::new();
        render_commandstats_agg(&mut out, &agg);
        assert!(
            out.contains("cmdstat_get:calls=3,usec=30,usec_per_call=10.00,rejected_calls=0,failed_calls=1\r\n"),
            "{out}"
        );
        assert!(
            out.contains(
                "cmdstat_set:calls=2,usec=10,usec_per_call=5.00,rejected_calls=0,failed_calls=0\r\n"
            ),
            "{out}"
        );
        // A command with no calls must not appear.
        assert!(!out.contains("cmdstat_ping"), "{out}");
        // Deterministic order: GET sorts before SET.
        assert!(out.find("cmdstat_get").unwrap() < out.find("cmdstat_set").unwrap());
    }

    /// COMMAND key-position projection (#158): the `(first, last, step, movable)` a cluster client
    /// reads to route must match each command's real key layout (cross-checked against the canonical
    /// Redis COMMAND table positions).
    #[test]
    fn command_key_positions_match_redis() {
        let pos = |c: &[u8]| command_key_positions(spec_of(c).unwrap());
        // Single-key data commands: (1, 1, 1).
        assert_eq!(pos(b"GET"), (1, 1, 1, false));
        assert_eq!(pos(b"SET"), (1, 1, 1, false));
        assert_eq!(pos(b"ZADD"), (1, 1, 1, false));
        // No-key commands: (0, 0, 0).
        assert_eq!(pos(b"PING"), (0, 0, 0, false));
        assert_eq!(pos(b"INFO"), (0, 0, 0, false));
        assert_eq!(pos(b"KEYS"), (0, 0, 0, false));
        // The last argument is a timeout.
        assert_eq!(pos(b"BLPOP"), (1, -2, 1, false));
        assert_eq!(pos(b"BLMOVE"), (1, 2, 1, false));
        assert_eq!(pos(b"WATCH"), (1, -1, 1, false));
        assert!(pos(b"BLMPOP").3, "BLMPOP must be movablekeys");
        // Variadic all-from-arg1: (1, -1, 1).
        assert_eq!(pos(b"MGET"), (1, -1, 1, false));
        assert_eq!(pos(b"DEL"), (1, -1, 1, false));
        // MSET stride 2: (1, -1, 2).
        assert_eq!(pos(b"MSET"), (1, -1, 2, false));
        // Two-key: (1, 2, 1).
        assert_eq!(pos(b"RENAME"), (1, 2, 1, false));
        // Movable (numkeys / option-scan) commands flag movablekeys.
        assert!(pos(b"ZUNIONSTORE").3, "ZUNIONSTORE must be movablekeys");
        assert!(pos(b"SORT").3, "SORT must be movablekeys");
        assert!(pos(b"BITOP").3, "BITOP must be movablekeys");
        assert!(pos(b"OBJECT").3, "OBJECT must be movablekeys");
    }

    /// REGISTRY-CONSISTENCY (#89): spot-check that `spec_of` returns the SAME attributes a
    /// representative command had in the legacy per-attribute tables. A wrong field here is
    /// a latent routing/admission/arity regression; this is the registry's self-guard
    /// alongside the existing arity / classify / denyoom / command_keys tests (which all
    /// pass UNCHANGED because the wrappers derive from this registry).
    #[test]
    fn spec_of_spot_checks_match_the_legacy_tables() {
        let g = spec_of(b"GET").unwrap();
        assert_eq!(g.arity, Arity::Exact(2));
        assert_eq!(g.class, CommandClass::KeyedSingle);
        assert_eq!(g.key_spec, KeySpecKind::Arg1);
        assert!(!g.denyoom);
        assert!(!g.control);

        let s = spec_of(b"SET").unwrap();
        assert_eq!(s.arity, Arity::Min(3));
        assert_eq!(s.class, CommandClass::KeyedSingle);
        assert_eq!(s.key_spec, KeySpecKind::Arg1);
        assert!(s.denyoom);

        let mset = spec_of(b"MSET").unwrap();
        assert_eq!(mset.arity, Arity::Min(3));
        assert_eq!(mset.class, CommandClass::KeyedMulti);
        assert_eq!(mset.key_spec, KeySpecKind::MsetStrided);
        assert!(mset.denyoom);

        let del = spec_of(b"DEL").unwrap();
        assert_eq!(del.arity, Arity::Min(2));
        assert_eq!(del.class, CommandClass::KeyedMulti);
        assert_eq!(del.key_spec, KeySpecKind::AllFromArg1);
        assert!(!del.denyoom);

        let bitop = spec_of(b"BITOP").unwrap();
        assert_eq!(bitop.arity, Arity::Min(4));
        assert_eq!(bitop.class, CommandClass::KeyedMulti);
        assert_eq!(bitop.key_spec, KeySpecKind::BitopDestArg2SourcesFrom3);
        assert!(bitop.denyoom);

        let object = spec_of(b"OBJECT").unwrap();
        assert_eq!(object.arity, Arity::Min(2));
        assert_eq!(object.class, CommandClass::KeyedMulti);
        assert_eq!(object.key_spec, KeySpecKind::ObjectArg2);

        let exec = spec_of(b"EXEC").unwrap();
        assert_eq!(exec.arity, Arity::Exact(1));
        assert_eq!(exec.class, CommandClass::AlwaysHome);
        assert_eq!(exec.key_spec, KeySpecKind::NoKeys);
        assert!(exec.control);

        let keys = spec_of(b"KEYS").unwrap();
        // NOTE: the legacy arity_of table has KEYS = Exact(2) (IronCache's KEYS takes
        // exactly one pattern arg), NOT Min(2) -- we assert the ACTUAL transcribed value so
        // this guard matches the legacy table byte-for-byte.
        assert_eq!(keys.arity, Arity::Exact(2));
        assert_eq!(keys.class, CommandClass::WholeKeyspace);
        assert_eq!(keys.key_spec, KeySpecKind::NoKeys);
        assert!(!keys.control);
    }

    /// The ONLY control=true commands are the 6 transaction-control verbs that bypass MULTI
    /// queueing (the dispatch.rs queue-gate exclusion set). Nothing else is control.
    #[test]
    fn control_set_is_exactly_the_six_queue_gate_verbs() {
        let control_verbs: &[&[u8]] = &[b"MULTI", b"EXEC", b"DISCARD", b"RESET", b"QUIT", b"WATCH"];
        // The 6 are control.
        for c in control_verbs {
            assert!(
                spec_of(c).is_some_and(|s| s.control),
                "{:?} must be control",
                String::from_utf8_lossy(c)
            );
        }
        // Nothing else is control: count the control=true specs across the whole registry by
        // walking the dispatch-arm list (the registry name set) and asserting exactly 6.
        let all = super::tests::all_registry_names();
        let n_control = all
            .iter()
            .filter(|c| spec_of(c).is_some_and(|s| s.control))
            .count();
        assert_eq!(n_control, control_verbs.len(), "exactly 6 control verbs");
    }

    /// CLUSTER SLOT-CHECK GUARD (CLUSTER_CONTRACT.md #70, slice 2). The per-command
    /// `KeySpecKind` is the SINGLE chokepoint the cluster redirect check
    /// (`serve::cluster_redirect`) reads to extract a command's keys and compute its slot. A
    /// future multi-key / odd-key-position command (SORT, EVAL, GEORADIUS ... STORE, LMPOP,
    /// ZMPOP, XREAD) added as `KeyedSingle`/`KeyedMulti` WITHOUT a correct `KeySpecKind` would
    /// silently get the WRONG slot (wrong MOVED / missing CROSSSLOT / local exec of a foreign
    /// key). This guard PINS the exact set of keyed (`KeyedSingle` + `KeyedMulti`) command
    /// names: adding (or reclassifying) a keyed command FAILS this test until the author
    /// consciously updates the list AND, in doing so, reviews the new command's `KeySpecKind`
    /// for cluster correctness. (`AlwaysHome` WATCH is keyed in Redis but is handled by its own
    /// dedicated cluster WATCH guard in `serve`, so it is intentionally NOT in this set.)
    #[test]
    #[allow(clippy::too_many_lines)] // the pinned keyed-command name list is intentionally long
    fn keyed_command_set_is_pinned_for_cluster_slot_correctness() {
        let mut keyed: Vec<&'static [u8]> = all_registry_names()
            .into_iter()
            .filter(|c| {
                spec_of(c).is_some_and(|s| {
                    matches!(
                        s.class,
                        CommandClass::KeyedSingle | CommandClass::KeyedMulti
                    )
                })
            })
            .collect();
        keyed.sort_unstable();

        // The EXACT sorted set of keyed (KeyedSingle + KeyedMulti) commands. To add a keyed
        // command: add it here AND verify its `KeySpecKind` extracts the right keys so the
        // cluster slot check (CROSSSLOT / MOVED) is correct for it.
        // NOTE: byte (ASCII) order, NOT lexical-case order: `_` (0x5F) sorts AFTER `Z` (0x5A),
        // so the `__ICSTORE*` internal store verbs come LAST.
        let expected: &[&[u8]] = &[
            b"APPEND",
            b"BITCOUNT",
            b"BITFIELD",
            b"BITFIELD_RO",
            b"BITOP",
            b"BITPOS",
            b"COPY",
            b"DECR",
            b"DECRBY",
            b"DEL",
            b"DELIFEQ",
            b"DUMP",
            b"EXISTS",
            b"EXPIRE",
            b"EXPIREAT",
            b"EXPIRETIME",
            b"GET",
            b"GETBIT",
            b"GETDEL",
            b"GETEX",
            b"GETRANGE",
            b"GETSET",
            b"HDEL",
            b"HEXISTS",
            b"HEXPIRE",
            b"HEXPIREAT",
            b"HEXPIRETIME",
            b"HGET",
            b"HGETALL",
            b"HGETDEL",
            b"HGETEX",
            b"HINCRBY",
            b"HINCRBYFLOAT",
            b"HKEYS",
            b"HLEN",
            b"HMGET",
            b"HMSET",
            b"HPERSIST",
            b"HPEXPIRE",
            b"HPEXPIREAT",
            b"HPEXPIRETIME",
            b"HPTTL",
            b"HRANDFIELD",
            b"HSCAN",
            b"HSET",
            b"HSETEX",
            b"HSETNX",
            b"HSTRLEN",
            b"HTTL",
            b"HVALS",
            b"INCR",
            b"INCRBY",
            b"INCRBYFLOAT",
            b"LINDEX",
            b"LINSERT",
            b"LLEN",
            b"LMOVE",
            b"LMPOP",
            b"LPOP",
            b"LPOS",
            b"LPUSH",
            b"LPUSHX",
            b"LRANGE",
            b"LREM",
            b"LSET",
            b"LTRIM",
            b"MGET",
            b"MOVE",
            b"MSET",
            b"MSETEX",
            b"MSETNX",
            b"OBJECT",
            b"PERSIST",
            b"PEXPIRE",
            b"PEXPIREAT",
            b"PEXPIRETIME",
            b"PFADD",
            b"PFCOUNT",
            b"PFDEBUG",
            b"PFMERGE",
            b"PSETEX",
            b"PTTL",
            b"RENAME",
            b"RENAMENX",
            b"RESTORE",
            b"RPOP",
            b"RPOPLPUSH",
            b"RPUSH",
            b"RPUSHX",
            b"SADD",
            b"SCARD",
            b"SDIFF",
            b"SDIFFSTORE",
            b"SET",
            b"SETBIT",
            b"SETEX",
            b"SETNX",
            b"SETRANGE",
            b"SINTER",
            b"SINTERCARD",
            b"SINTERSTORE",
            b"SISMEMBER",
            b"SMEMBERS",
            b"SMISMEMBER",
            b"SMOVE",
            b"SORT",
            b"SORT_RO",
            b"SPOP",
            b"SRANDMEMBER",
            b"SREM",
            b"SSCAN",
            b"STRLEN",
            b"SUBSTR",
            b"SUNION",
            b"SUNIONSTORE",
            b"TOUCH",
            b"TTL",
            b"TYPE",
            b"UNLINK",
            b"ZADD",
            b"ZCARD",
            b"ZCOUNT",
            b"ZDIFF",
            b"ZDIFFSTORE",
            b"ZINCRBY",
            b"ZINTER",
            b"ZINTERCARD",
            b"ZINTERSTORE",
            b"ZLEXCOUNT",
            b"ZMPOP",
            b"ZMSCORE",
            b"ZPOPMAX",
            b"ZPOPMIN",
            b"ZRANDMEMBER",
            b"ZRANGE",
            b"ZRANGEBYLEX",
            b"ZRANGEBYSCORE",
            b"ZRANGESTORE",
            b"ZRANK",
            b"ZREM",
            b"ZREMRANGEBYLEX",
            b"ZREMRANGEBYRANK",
            b"ZREMRANGEBYSCORE",
            b"ZREVRANGE",
            b"ZREVRANGEBYLEX",
            b"ZREVRANGEBYSCORE",
            b"ZREVRANK",
            b"ZSCAN",
            b"ZSCORE",
            b"ZUNION",
            b"ZUNIONSTORE",
            b"__ICSTOREHLL",
            b"__ICSTORESET",
            b"__ICSTOREZSET",
        ];
        assert_eq!(
            keyed, expected,
            "the keyed (KeyedSingle/KeyedMulti) command set changed: a keyed command was added \
             or reclassified. Update the pinned list AND verify the new command's KeySpecKind \
             extracts the correct keys so the cluster slot check (CROSSSLOT/MOVED) is correct."
        );
    }

    /// CLUSTER SUBCOMMAND-TABLE PIN (per-subcommand ACL). The [`CLUSTER_SUBCOMMANDS`] table is the
    /// ACL view of the CLUSTER container, and the `(admin, dangerous)` flags on its entries ARE the
    /// privilege boundary `+cluster|<sub>` enforces.
    ///
    /// WHAT THIS TEST CHECKS, PRECISELY (no over-claiming): it asserts the TABLE equals the
    /// `expected_reads` / `expected_mutators` HAND-LISTS below, that each entry carries the flags
    /// its bucket implies, and a few structural invariants (non-empty, unique, reads and mutators
    /// disjoint, their union == the whole table). It DOES NOT (cannot, without a running engine)
    /// parse the `match sub` arms in [`crate::cmd_cluster::cmd_cluster`] -- so it catches
    /// table-vs-hand-list drift, NOT table-vs-dispatch drift directly. Keeping the dispatch arms,
    /// this table, and these hand-lists in agreement is the HUMAN co-edit obligation documented on
    /// all three (see the CO-EDIT CONTRACT comment on `CLUSTER_SUBCOMMANDS` and on the cmd_cluster
    /// match). SECURITY: a dispatch arm that mutates but is hand-listed/tagged as a "read" would be
    /// an ACL escalation this test cannot see; that is why the read bucket must be re-confirmed by
    /// eye against cmd_cluster.rs whenever it changes.
    ///
    /// (NOTE: `LINKS` is intentionally absent -- the dispatch has no LINKS arm, so the ACL table
    /// must not list it either, or the two would disagree.)
    #[test]
    fn cluster_subcommand_table_matches_dispatch_arms() {
        use std::collections::BTreeSet;

        // The READ / introspection subcommands cmd_cluster dispatches (admin=false, dangerous=false).
        let expected_reads: &[&[u8]] = &[
            b"KEYSLOT",
            b"MYID",
            b"INFO",
            b"SLOTS",
            b"SHARDS",
            b"NODES",
            b"COUNTKEYSINSLOT",
            b"GETKEYSINSLOT",
            b"HELP",
        ];
        // The MUTATOR + deferred subcommands cmd_cluster dispatches (admin=true, dangerous=true).
        let expected_mutators: &[&[u8]] = &[
            b"ADDSLOTS",
            b"DELSLOTS",
            b"ADDSLOTSRANGE",
            b"DELSLOTSRANGE",
            b"SETSLOT",
            b"FLUSHSLOTS",
            b"MEET",
            b"FORGET",
            b"BUMPEPOCH",
            b"SET-CONFIG-EPOCH",
            b"REPLICATE",
            b"FAILOVER",
            b"RESET",
            b"REBALANCE",
        ];

        let table = subcommands_of(b"CLUSTER").expect("CLUSTER has a subcommand table");

        // Structural invariants on the table itself (cheap, catch a duplicated / empty entry):
        // every name is non-empty, and the names are UNIQUE (a duplicate would let one entry's
        // flags silently shadow another via `subcommand_spec`'s first-match `find`).
        let table_names: BTreeSet<&[u8]> = table.iter().map(|s| s.name).collect();
        assert!(
            table.iter().all(|s| !s.name.is_empty()),
            "every CLUSTER subcommand name must be non-empty"
        );
        assert_eq!(
            table_names.len(),
            table.len(),
            "CLUSTER subcommand names must be unique (a duplicate shadows another entry's flags)"
        );

        // The two hand-list buckets are DISJOINT and their UNION is the whole table (no subcommand
        // is both a read and a mutator; none is left unclassified).
        let read_set: BTreeSet<&[u8]> = expected_reads.iter().copied().collect();
        let mutator_set: BTreeSet<&[u8]> = expected_mutators.iter().copied().collect();
        assert!(
            read_set.is_disjoint(&mutator_set),
            "a CLUSTER subcommand is listed as BOTH a read and a mutator (classification conflict)"
        );
        let expected_names: BTreeSet<&[u8]> = read_set.union(&mutator_set).copied().collect();
        // The table's full name-set equals reads + mutators (no extra, none missing).
        assert_eq!(
            table_names, expected_names,
            "the CLUSTER subcommand table drifted from the cmd_cluster dispatch arms: update the \
             table in command_spec.rs, the cmd_cluster match arms, AND this pin's hand-lists \
             together (see the CO-EDIT CONTRACT) so ACL and dispatch agree."
        );

        // Every read subcommand is NOT @admin / NOT @dangerous, and is in the table (the name-set
        // equality above guarantees the lookup is Some).
        for name in expected_reads {
            let spec = subcommand_spec(b"CLUSTER", name).expect("read sub in CLUSTER table");
            assert!(
                !spec.admin && !spec.dangerous && !spec.is_write,
                "{:?} must be a read (not admin/dangerous/write)",
                String::from_utf8_lossy(name)
            );
        }
        // Every mutator subcommand is @admin + @dangerous (and writes no key).
        for name in expected_mutators {
            let spec = subcommand_spec(b"CLUSTER", name).expect("mutator sub in CLUSTER table");
            assert!(
                spec.admin && spec.dangerous && !spec.is_write,
                "{:?} must be a mutator (admin + dangerous, no key write)",
                String::from_utf8_lossy(name)
            );
        }

        // A non-container command and an unknown subcommand both resolve to None.
        assert!(subcommands_of(b"GET").is_none());
        assert!(subcommand_spec(b"CLUSTER", b"BOGUS").is_none());
        assert!(subcommand_spec(b"GET", b"SLOTS").is_none());
    }

    /// Shared pin assertion for a per-subcommand ACL table (used by the CONFIG and CLIENT pins;
    /// CLUSTER keeps its own inline test as the reference). Asserts the
    /// `subcommands_of(container)` table equals the `non_dangerous` + `dangerous` HAND-LISTS, that
    /// each entry carries the flags its bucket implies (`is_write == false` for all three
    /// containers -- none is a keyspace write), and the structural invariants the CLUSTER pin uses
    /// (non-empty names, UNIQUE names, the two buckets DISJOINT, their UNION == the table). It does
    /// NOT parse the dispatch `match` arms (it cannot at runtime) -- so it catches table-vs-hand-list
    /// drift; keeping the dispatch arms in sync is the HUMAN co-edit obligation documented on each
    /// table + its dispatch match (the CO-EDIT CONTRACT). SECURITY: a privileged subcommand
    /// mis-bucketed as non-dangerous would be an ACL escalation this test cannot see, so the
    /// non-dangerous bucket must be re-confirmed by eye against the dispatch + Redis tags.
    fn assert_subcommand_table_pin(container: &[u8], non_dangerous: &[&[u8]], dangerous: &[&[u8]]) {
        use std::collections::BTreeSet;
        let label = String::from_utf8_lossy(container).into_owned();
        let table = subcommands_of(container).expect("container has a subcommand table");

        let table_names: BTreeSet<&[u8]> = table.iter().map(|s| s.name).collect();
        assert!(
            table.iter().all(|s| !s.name.is_empty()),
            "{label}: every subcommand name must be non-empty"
        );
        assert_eq!(
            table_names.len(),
            table.len(),
            "{label}: subcommand names must be unique (a duplicate shadows another entry's flags)"
        );

        let nd: BTreeSet<&[u8]> = non_dangerous.iter().copied().collect();
        let dg: BTreeSet<&[u8]> = dangerous.iter().copied().collect();
        assert!(
            nd.is_disjoint(&dg),
            "{label}: a subcommand is BOTH non-dangerous and dangerous (classification conflict)"
        );
        let expected_names: BTreeSet<&[u8]> = nd.union(&dg).copied().collect();
        assert_eq!(
            table_names, expected_names,
            "{label}: subcommand table drifted from the dispatch arms -- update the table, the \
             dispatch match arms, AND this pin's hand-lists together (see the CO-EDIT CONTRACT)."
        );

        for name in non_dangerous {
            let spec = subcommand_spec(container, name).expect("non-dangerous sub in table");
            assert!(
                !spec.admin && !spec.dangerous && !spec.is_write,
                "{label} {:?} must be non-admin/non-dangerous/non-write",
                String::from_utf8_lossy(name)
            );
        }
        for name in dangerous {
            let spec = subcommand_spec(container, name).expect("dangerous sub in table");
            assert!(
                spec.admin && spec.dangerous && !spec.is_write,
                "{label} {:?} must be @admin + @dangerous (no key write)",
                String::from_utf8_lossy(name)
            );
        }
    }

    /// CONFIG SUBCOMMAND-TABLE PIN (per-subcommand ACL). Same contract as the CLUSTER pin: it
    /// asserts [`CONFIG_SUBCOMMANDS`] equals the hand-lists transcribed from the `cmd_config`
    /// dispatch arms and that each carries the right Redis-7 flags. The dispatch arms, the table,
    /// and these hand-lists are the THREE artifacts the CO-EDIT CONTRACT binds together.
    #[test]
    fn config_subcommand_table_matches_dispatch_arms() {
        // @slow only (non-dangerous): HELP. @admin+@slow+@dangerous (operative): the other four.
        let non_dangerous: &[&[u8]] = &[b"HELP"];
        let dangerous: &[&[u8]] = &[b"GET", b"SET", b"REWRITE", b"RESETSTAT"];
        assert_subcommand_table_pin(b"CONFIG", non_dangerous, dangerous);

        // The granularity boundary directly: GET is dangerous (so -@dangerous denies it until
        // +config|get re-allows it), HELP is not; an unknown subcommand resolves to None.
        assert!(
            subcommand_spec(b"CONFIG", b"GET")
                .expect("config|get")
                .dangerous
        );
        assert!(
            !subcommand_spec(b"CONFIG", b"HELP")
                .expect("config|help")
                .dangerous
        );
        assert!(subcommand_spec(b"CONFIG", b"BOGUS").is_none());
    }

    /// CLIENT SUBCOMMAND-TABLE PIN (per-subcommand ACL). Same contract as the CLUSTER pin, over the
    /// `cmd_client` (dispatch.rs) arms. The flags are TRANSCRIBED FROM REDIS (`COMMAND INFO
    /// client|<sub>`): the reads are `@slow @connection`, the privileged controls `@admin
    /// @dangerous`.
    #[test]
    fn client_subcommand_table_matches_dispatch_arms() {
        // Non-dangerous (@slow @connection): per-connection introspection / naming.
        let non_dangerous: &[&[u8]] = &[
            b"ID",
            b"GETNAME",
            b"SETNAME",
            b"SETINFO",
            b"INFO",
            b"NO-TOUCH",
        ];
        // Privileged (@admin @dangerous): inspect/kill/pause OTHER connections, or exempt this one
        // from eviction. NOTE: LIST is informational but @dangerous (it leaks every client's
        // addr/name); NO-EVICT is @dangerous while its look-alike NO-TOUCH is not (Redis ground
        // truth) -- a mutator mistagged as a read would be an escalation.
        let dangerous: &[&[u8]] = &[b"LIST", b"KILL", b"PAUSE", b"UNPAUSE", b"NO-EVICT"];
        assert_subcommand_table_pin(b"CLIENT", non_dangerous, dangerous);

        // The two look-alike toggles are tagged DIFFERENTLY (the non-obvious call).
        assert!(
            subcommand_spec(b"CLIENT", b"NO-EVICT")
                .expect("client|no-evict")
                .dangerous
        );
        assert!(
            !subcommand_spec(b"CLIENT", b"NO-TOUCH")
                .expect("client|no-touch")
                .dangerous
        );
        // CLIENT has NO `HELP` dispatch arm, so it must NOT be in the table (don't invent one).
        assert!(subcommand_spec(b"CLIENT", b"HELP").is_none());
    }

    /// SLOWLOG SUBCOMMAND-TABLE PIN (per-subcommand ACL). Same contract as the CLUSTER pin: it
    /// asserts [`SLOWLOG_SUBCOMMANDS`] equals the hand-lists transcribed from the `cmd_slowlog`
    /// dispatch arms (dispatch.rs) and that each carries the right Redis-7 flags (`COMMAND INFO
    /// slowlog|<sub>`: GET / LEN / RESET are `@admin @slow @dangerous`, HELP is `@slow`). The
    /// dispatch arms, the table, and these hand-lists are the THREE artifacts the CO-EDIT
    /// CONTRACT binds together.
    #[test]
    fn slowlog_subcommand_table_matches_dispatch_arms() {
        // @slow only (non-dangerous): HELP. @admin+@slow+@dangerous (operative): GET / LEN / RESET.
        let non_dangerous: &[&[u8]] = &[b"HELP"];
        let dangerous: &[&[u8]] = &[b"GET", b"LEN", b"RESET"];
        assert_subcommand_table_pin(b"SLOWLOG", non_dangerous, dangerous);

        // The granularity boundary directly: GET is dangerous (so -@dangerous denies it until
        // `+slowlog|get` re-allows it, while RESET stays denied); an unknown subcommand is None.
        assert!(
            subcommand_spec(b"SLOWLOG", b"GET")
                .expect("slowlog|get")
                .dangerous
        );
        assert!(
            subcommand_spec(b"SLOWLOG", b"RESET")
                .expect("slowlog|reset")
                .dangerous
        );
        assert!(
            !subcommand_spec(b"SLOWLOG", b"HELP")
                .expect("slowlog|help")
                .dangerous
        );
        assert!(subcommand_spec(b"SLOWLOG", b"BOGUS").is_none());
    }

    /// `extract_keys` is byte-identical to the legacy `command_keys` per-pattern logic. A
    /// few representative shapes (the full per-command surface is covered by the unchanged
    /// `route::tests::command_keys_key_spec_table`, which now routes through this function).
    #[test]
    fn extract_keys_preserves_the_legacy_patterns() {
        assert_eq!(
            extract_keys(KeySpecKind::AllFromArg1, &req(&[b"DEL", b"a", b"b"])),
            KeySpec::Many(vec![b"a", b"b"])
        );
        assert_eq!(
            extract_keys(KeySpecKind::Arg1, &req(&[b"GET", b"k"])),
            KeySpec::One(b"k")
        );
        assert_eq!(
            extract_keys(KeySpecKind::Arg1, &req(&[b"GET"])),
            KeySpec::None
        );
        assert_eq!(
            extract_keys(
                KeySpecKind::MsetStrided,
                &req(&[b"MSET", b"k1", b"v1", b"k2", b"v2"])
            ),
            KeySpec::Many(vec![b"k1", b"k2"])
        );
        assert_eq!(
            extract_keys(
                KeySpecKind::BitopDestArg2SourcesFrom3,
                &req(&[b"BITOP", b"AND", b"d", b"s"])
            ),
            KeySpec::Many(vec![b"d", b"s"])
        );
        assert_eq!(
            extract_keys(KeySpecKind::NoKeys, &req(&[b"X", b"k"])),
            KeySpec::None
        );
    }

    /// The commands that name keys although they are not ROUTED by them. For everything else the
    /// router and the cluster slot check would trip over a wrong entry; for these only the permission
    /// check, the hot-key report and COMMAND GETKEYS would, and quietly.
    #[test]
    fn commands_that_are_not_routed_by_a_key_still_name_theirs() {
        type Words = &'static [&'static [u8]];
        let named: &[(Words, Words)] = &[
            (&[b"BLPOP", b"a", b"b", b"0"], &[b"a", b"b"]),
            (&[b"BRPOP", b"a", b"0"], &[b"a"]),
            (&[b"BZPOPMIN", b"a", b"b", b"0"], &[b"a", b"b"]),
            (&[b"BZPOPMAX", b"a", b"0"], &[b"a"]),
            (
                &[b"BLMOVE", b"a", b"b", b"LEFT", b"LEFT", b"0"],
                &[b"a", b"b"],
            ),
            (&[b"BRPOPLPUSH", b"a", b"b", b"0"], &[b"a", b"b"]),
            (&[b"BLMPOP", b"0", b"2", b"a", b"b", b"LEFT"], &[b"a", b"b"]),
            (&[b"BZMPOP", b"0", b"1", b"a", b"MIN"], &[b"a"]),
            (&[b"WATCH", b"a", b"b"], &[b"a", b"b"]),
            (&[b"MEMORY", b"USAGE", b"a", b"SAMPLES", b"5"], &[b"a"]),
            (&[b"DEBUG", b"object", b"a"], &[b"a"]),
        ];
        for (line, expected) in named {
            let request = req(line);
            let keys: Vec<&[u8]> = match crate::route::command_keys(line[0], &request) {
                KeySpec::None => vec![],
                KeySpec::One(key) => vec![key],
                KeySpec::Many(keys) => keys,
            };
            assert_eq!(&keys, expected, "{}", String::from_utf8_lossy(line[0]));
        }
        // Too short to say: no key, so that the command itself replies with its arity error.
        for line in [
            &[b"BLPOP".as_slice()][..],
            &[b"BLPOP".as_slice(), b"a"][..],
            &[b"BLMPOP".as_slice(), b"0", b"5", b"a", b"LEFT"][..],
            &[b"MEMORY".as_slice(), b"USAGE"][..],
        ] {
            assert_eq!(
                crate::route::command_keys(line[0], &req(line)),
                KeySpec::None
            );
        }

        // All the others name none. A new command that does has to be added above.
        for name in all_registry_names() {
            let spec = spec_of(name).unwrap();
            let routed = matches!(
                spec.class,
                CommandClass::KeyedSingle | CommandClass::KeyedMulti
            );
            let listed = named.iter().any(|(line, _)| line[0] == name);
            assert_eq!(
                spec.key_spec != KeySpecKind::NoKeys,
                routed || listed,
                "{}",
                String::from_utf8_lossy(name)
            );
        }
    }

    /// The exhaustive registry name set, in dispatch-arm order. Shared by the consistency
    /// tests here and the registry-vs-dispatch cross-check in `cmd_txn`. It IS the single
    /// hand-listed dispatch-arm list (see `cmd_txn::tests::table_covers_every_dispatch_arm`
    /// for why ONE hand-list of the dispatch handler arms is the lone remaining hand-sync).
    pub(crate) fn all_registry_names() -> Vec<&'static [u8]> {
        crate::cmd_txn::tests::dispatch_arm_names().to_vec()
    }
}

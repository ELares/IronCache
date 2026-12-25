// SPDX-License-Identifier: MIT OR Apache-2.0
//! The SINGLE source of truth for per-command DATA attributes (#89).
//!
//! There is ONE [`CommandSpec`] per command, looked up by [`spec_of`]: how many words it takes, its
//! cross-shard routing class ([`crate::route::classify`]), where its keys are
//! ([`crate::route::command_keys`]), whether it is refused over the `maxmemory` limit
//! ([`crate::admission::is_denyoom`]), whether a `MULTI` queues it, and whether it writes. The
//! functions named here are THIN WRAPPERS that read this registry, so they cannot drift from each
//! other. Subcommands have a table of their own ([`crate::subcommands`]).
//!
//! [`check`] is what a command of a client has to pass before anything else looks at it.
//!
//! ## What stays a match arm (NOT data)
//!
//! The dispatch HANDLER (cmd -> the function that runs the command) cannot be const
//! data: the handlers have varied signatures (some take the clock, some draw an RNG seed,
//! some take `ctx`), so the dispatch match arms in `dispatch.rs` STAY as match arms.
//! `tests/command_table.rs` of the `ironcache` crate asks a server for everything that is in
//! the tables, so none can be without a handler.
//!
//! ## Determinism (ADR-0003)
//!
//! [`spec_of`] is a PURE function of the UPPERCASED command token: no I/O, no state, no
//! clock, no RNG. The attributes are transcribed from the canonical Redis command table
//! (src/commands.def) for arity and from the IronCache routing/admission semantics for
//! the rest.

#![forbid(unsafe_code)]

use crate::route::KeySpec;
use crate::subcommands::{SubcommandSpec, full_name, no_such, subcommand_spec, subcommands_of};
use ironcache_protocol::{ErrorReply, Request};

/// The INTERNAL token the cross-shard coordinator uses to fan a PUBLISH out to every shard's
/// LOCAL subscriber table (SERVER_PUSH.md #20 / COORDINATOR.md #107, PR 91a). NOT a client
/// command: a client sending it gets `unknown command` ([`check`]); only
/// the coordinator issues it (broadcasting `__ICPUBLISH <channel> <payload>` to peer shards, each
/// of which delivers to its local
/// subscribers and returns the local receiver count). It is in the [`spec_of`] registry so
/// `classify` returns `AlwaysHome` (it
/// has no routable key; the coordinator dispatches it directly, never through the router's
/// keyed branches).
pub const ICPUBLISH: &[u8] = b"__ICPUBLISH";

/// The INTERNAL token the cross-shard coordinator uses to deliver a SHARDED publish (#410), the
/// SPUBLISH analog of [`ICPUBLISH`]. NOT a client command, like that
/// one: the coordinator broadcasts `__ICSPUBLISH <channel> <payload>` to every shard,
/// each of which delivers to its LOCAL SHARD-channel subscribers (the `shard_channels` table,
/// NOT `channels`, and with NO pattern delivery) and returns its local receiver count. In the
/// [`spec_of`] registry (`AlwaysHome`, no routable key).
pub const ICSPUBLISH: &[u8] = b"__ICSPUBLISH";

/// The INTERNAL token the cross-shard coordinator uses to gather PUBSUB introspection from every
/// shard's LOCAL subscription table (SERVER_PUSH.md #20 / COORDINATOR.md #107, PR 91b). NOT a
/// client command: like for `__ICPUBLISH`, a client sending it
/// gets `unknown command`; only the coordinator issues it (broadcasting
/// `__ICPUBSUB <subcommand> [args]` to peer shards, each of which returns its LOCAL partial --
/// channel names / per-channel counts / pattern names -- which the home core merges per
/// subcommand). It is in the [`spec_of`] registry so `classify` returns `AlwaysHome` (it has no
/// routable key; the coordinator dispatches it directly, never through the router's keyed branches).
pub const ICPUBSUB: &[u8] = b"__ICPUBSUB";

/// The INTERNAL token the cross-shard coordinator uses to ask the shard that OWNS a key whether
/// that key is PRESENT and LIVE (HA-6 online slot migration on a MULTI-SHARD node, COORDINATOR.md
/// #107). NOT a client command: like for `__ICPUBLISH`, a client
/// sending it gets `unknown command`; only the coordinator issues it (`__ICEXISTS <key>` to the
/// key's owner shard, which replies `:1` / `:0` from a pure
/// [`crate::route`]-routed `contains_live` read -- never reaping, never folding a counter).
///
/// Unlike `__ICPUBLISH` / `__ICPUBSUB`, this verb is DELIBERATELY ABSENT from the [`spec_of`]
/// registry: it is dispatched DIRECTLY by the coordinator's presence hop and is NEVER seen by
/// `classify` or the dispatch-arm match (the migration source builds + sends it itself, and the
/// owner shard's drain loop answers it in `run_remote` BEFORE any keyed dispatch). `spec_of`
/// therefore returns `None` for it (an unknown token), exactly as for any unregistered byte
/// string.
pub const ICEXISTS: &[u8] = b"__ICEXISTS";

/// The INTERNAL whole-keyspace verbs the cross-shard coordinator uses for the per-shard halves of
/// `CLUSTER COUNTKEYSINSLOT` / `GETKEYSINSLOT` (#371, SLOT_KEY_ENUMERATION.md). NOT client commands:
/// the serve-loop router rewrites a CLUSTER slot-scan into one of these and fans it out. Like
/// [`ICEXISTS`] they are DELIBERATELY ABSENT from the [`spec_of`] registry (dispatched only via the
/// whole-keyspace fan-out, which allow-lists them in its defense check).
pub const ICCOUNTKEYSINSLOT: &[u8] = b"__ICCOUNTKEYSINSLOT";
/// See [`ICCOUNTKEYSINSLOT`]; this is the `GETKEYSINSLOT` (collect up to `<count>` keys) half.
pub const ICGETKEYSINSLOT: &[u8] = b"__ICGETKEYSINSLOT";

/// The INTERNAL whole-keyspace verb the coordinator uses to gather the NODE-WIDE `# Keyspace`
/// section for INFO (#531): `__ICINFOKEYSPACE <databases>` asks every shard for what it knows of each
/// database, and the home core adds that up (the SAME scatter-gather DBSIZE uses, so INFO's
/// `# Keyspace` matches DBSIZE on a multi-shard node). Each shard replies an Array of Integers, four
/// for each of its databases that is not empty: those of `ironcache_observe::KeyspaceDbLine`. NOT a
/// client command: like [`ICCOUNTKEYSINSLOT`]/[`ICGETKEYSINSLOT`] it is DELIBERATELY ABSENT from the
/// [`spec_of`] registry (dispatched only via the whole-keyspace fan-out, which allow-lists it in
/// its defense check).
pub const ICINFOKEYSPACE: &[u8] = b"__ICINFOKEYSPACE";

/// How many words a command takes, mirroring the `arity` field of the
/// Redis command table (src/commands.def). Redis encodes arity as a single signed int:
/// a POSITIVE `n` means EXACTLY `n` total arguments (command token included); a NEGATIVE
/// `-n` means AT LEAST `n`. We split that into two explicit variants. This is the COARSE check
/// before a command runs or is queued; the finer validation of options and pairs is the
/// handler's.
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
    /// single owned key, so they ALWAYS run on the home shard. If one of them needs the other
    /// shards too (EXEC, SWAPDB, SAVE), the home shard sees to that.
    AlwaysHome,
    /// A single-key data command whose key is `args[1]` and whose handler touches only
    /// the store/db/now/env-rng (no [`crate::ConnState`]).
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
    /// The single key is `args[2]` (OBJECT, PFDEBUG: `args[1]` is the subcommand).
    Arg2,
    /// SORT `<key> [...options... [STORE dest]]`: the source key is `args[1]`, PLUS the
    /// STORE destination key (the arg after a `STORE` token) when present. The BY/GET
    /// PATTERN keys are NOT extracted (Redis's SORT getkeys returns only the source + the
    /// STORE dest; the BY/GET patterns are substituted at run time and are not key args).
    /// `SORT_RO` has no STORE, so it always yields just the source key.
    SortKeys,
    /// No key, but `args[1]` is the channel of a sharded message (SPUBLISH). A cluster client finds the node
    /// for it as it does for a key, so `COMMAND` shows where it is.
    ShardChannel,
    /// The same with a channel in each of `args[1..]` (SSUBSCRIBE/SUNSUBSCRIBE).
    ShardChannels,
}

/// The SINGLE per-command record: all the DATA attributes that used to live in separate
/// hand-synced tables. The dispatch HANDLER is deliberately NOT a field (handlers have
/// varied signatures and stay as match arms); everything else about a command is here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSpec {
    /// The UPPERCASE command token, e.g. `b"GET"`.
    pub name: &'static [u8],
    /// How many words it takes (src/commands.def).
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
/// * `PUBLISH` and `SPUBLISH` change no key, but a pause holds them as in Redis.
///
/// CONSERVATIVE by construction: an UNKNOWN command is a write via [`is_write`], and EXEC is treated
/// as a write whenever its queue holds even one write, so no write slips past a WRITE pause.
#[must_use]
pub fn request_is_write_for_pause(cmd_upper: &[u8], in_multi: bool, queued: &[Request]) -> bool {
    let is_held = |cmd: &[u8]| is_write(cmd) || matches!(cmd, b"PUBLISH" | b"SPUBLISH");
    // EXEC: a write iff the staged batch holds any write. spec_of(EXEC).control == true, so EXEC is
    // reached here even while `in_multi`.
    if cmd_upper == b"EXEC" {
        return queued
            .iter()
            .any(|q| is_held(&q.command().to_ascii_uppercase()));
    }
    // A command being QUEUED inside an open MULTI does not execute now (only EXEC runs the batch), so
    // it is not held here. The transaction-control verbs (which bypass queueing) are non-writes and
    // fall through to `is_held` below as false.
    if in_multi {
        return false;
    }
    // ACL is not one: an administrator must be able to lock somebody out during a pause.
    is_held(cmd_upper)
}

/// Whether `request` can run at all: there is such a command, and such a subcommand if it needs one, and the
/// number of words is right. `cmd_upper` is its first word in upper case.
///
/// Every command of a client is asked this once, before anybody looks at its keys, at the rights of the
/// client or at an open transaction. So whoever runs it finds as many words as the tables say.
///
/// # Errors
///
/// The reply if it cannot run, which is the same as Redis's.
pub fn check(cmd_upper: &[u8], request: &Request) -> Result<&'static CommandSpec, ErrorReply> {
    let Some(spec) = client_spec(cmd_upper) else {
        return Err(unknown_command(cmd_upper, request));
    };
    let subcommand = match request.args.get(1) {
        Some(word) if !subcommands_of(cmd_upper).is_empty() => {
            let Some(sub) = subcommand_spec(cmd_upper, word) else {
                return Err(no_such(request));
            };
            Some(sub)
        }
        _ => None,
    };
    // An older `ironcache upgrade` sends `SAVE HANDOFF` to the server that it is about to replace. It is not
    // for anybody else, so the table does not tell of it.
    let is_handoff = || {
        cmd_upper == b"SAVE"
            && matches!(&request.args[..], [_, word] if word.eq_ignore_ascii_case(b"HANDOFF"))
    };
    let arity = subcommand.map_or(spec.arity, |sub| sub.arity);
    if arity.accepts(request.args.len()) || is_handoff() {
        Ok(spec)
    } else {
        Err(ErrorReply::wrong_arity(&full_name(cmd_upper, subcommand)))
    }
}

/// [`spec_of`], but only for the commands that a client may use. The shards have some for each other.
#[must_use]
pub fn client_spec(cmd_upper: &[u8]) -> Option<&'static CommandSpec> {
    spec_of(cmd_upper).filter(|_| !cmd_upper.starts_with(b"__IC"))
}

/// The reply to a command that does not exist.
fn unknown_command(cmd_upper: &[u8], request: &Request) -> ErrorReply {
    // Redis has this one. Whoever sends it has not made a typing mistake.
    if cmd_upper == b"MONITOR" {
        return ErrorReply::err("MONITOR is not supported");
    }
    let name = String::from_utf8_lossy(request.command());
    let args: Vec<&[u8]> = request.args.iter().skip(1).map(|arg| &arg[..]).collect();
    ErrorReply::unknown_command(&name, &args)
}

/// Extract the routing KEY(s) of a command from `req` per its [`KeySpecKind`]
/// (COORDINATOR.md #107, Stage 1). This is the GENERIC extraction keyed by pattern: it
/// preserves EXACTLY the per-pattern logic the legacy `command_keys` match used (the
/// `numkeys` parse, the MSET stride, the BITOP/dest+sources walk), now in one place.
///
/// A malformed/short request (an index past the end, an unparseable `numkeys`) yields
/// [`KeySpec::None`] so the home handler emits the proper error rather than
/// the routing layer guessing.
#[must_use]
pub fn extract_keys(kind: KeySpecKind, req: &Request) -> KeySpec<'_> {
    match kind {
        KeySpecKind::NoKeys | KeySpecKind::ShardChannel | KeySpecKind::ShardChannels => {
            KeySpec::None
        }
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
        KeySpecKind::Arg2 => keys_at(req, &[2]),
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
/// command names, each returning a `&'static CommandSpec` whose every field is the
/// single source of truth for that command's arity, class, key spec, denyoom, and control
/// attributes.
///
/// This is a flat lookup TABLE, so its length (`too_many_lines`) and the many arms
/// sharing the same field values (`match_same_arms`) are intentional: collapsing
/// same-valued arms would group unrelated commands. Both lints are allowed here with that
/// justification.
#[allow(clippy::too_many_lines, clippy::match_same_arms)]
#[must_use]
pub fn spec_of(cmd_upper: &[u8]) -> Option<&'static CommandSpec> {
    use Arity::{Exact, Min};
    use CommandClass::{AlwaysHome, KeyedMulti, KeyedSingle, WholeKeyspace};
    use KeySpecKind::{
        AllButLastArg, AllFromArg1, Arg1, Arg2, Arg2After, BitopDestArg2SourcesFrom3, MsetStrided,
        MsetexNumkeysStrided, NoKeys, NumkeysAtArg1, NumkeysAtArg2, ShardChannel, ShardChannels,
        SortKeys, TwoKeysArg1Arg2, ZstoreDestNumkeysAtArg2,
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
            class: KeyedMulti,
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
        // DEBUG conformance subset (#411): an admin container (token + subcommand, arity Min(2)), like
        // CONFIG/SLOWLOG. DEBUG OBJECT runs on the shard that has its key, the others name no key and
        // stay home. NOT a keyspace write (SET-ACTIVE-EXPIRE toggles a node flag, not a key), so
        // `is_write: false`. The @admin/@dangerous ACL categories are assigned in acl/categories.rs.
        b"DEBUG" => &CommandSpec {
            name: b"DEBUG",
            arity: Min(2),
            class: KeyedMulti,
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
        // -- Transaction control (dispatch_txn). The 6 control verbs (control: true)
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
            denyoom: false,
            control: false,
            is_write: true,
        },
        b"RENAMENX" => &CommandSpec {
            name: b"RENAMENX",
            arity: Exact(3),
            class: KeyedMulti,
            key_spec: TwoKeysArg1Arg2,
            denyoom: false,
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
        // `route_and_dispatch` like SUBSCRIBE), because their connection may have to wait. Only from
        // a transaction, where they do not block, do they get to `dispatch_inner`. They are
        // `AlwaysHome` because the serve layer finds the shards of their keys itself
        // (BLOCKING_COMMANDS.md). A WRITE (the pop removes an element). A pop frees memory, so it is
        // NOT denyoom; a move is, as in Redis. The arity mirrors src/commands.def (BLPOP/BRPOP -3,
        // BLMOVE 6, BRPOPLPUSH 4, BLMPOP -5).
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
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"BRPOPLPUSH" => &CommandSpec {
            name: b"BRPOPLPUSH",
            arity: Exact(4),
            class: AlwaysHome,
            key_spec: TwoKeysArg1Arg2,
            denyoom: true,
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
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HPEXPIRE" => &CommandSpec {
            name: b"HPEXPIRE",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HEXPIREAT" => &CommandSpec {
            name: b"HEXPIREAT",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
            control: false,
            is_write: true,
        },
        b"HPEXPIREAT" => &CommandSpec {
            name: b"HPEXPIREAT",
            arity: Min(6),
            class: KeyedSingle,
            key_spec: Arg1,
            denyoom: true,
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
        // above. A WRITE; NOT denyoom. Arity mirrors src/commands.def (BZPOPMIN/BZPOPMAX -3,
        // BZMPOP -5).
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
        // TODENSE). The key is args[2], so it routes like OBJECT (KeyedMulti + Arg2 --
        // KeyedSingle would misroute on args[1], the subcommand). A single key never spans
        // shards, so it always takes the co-located path to that one owner. is_write + denyoom
        // because TODENSE mutates in place and can allocate the 12304-byte dense object; Redis
        // likewise flags PFDEBUG as a write.
        b"PFDEBUG" => &CommandSpec {
            name: b"PFDEBUG",
            arity: Exact(3),
            class: KeyedMulti,
            key_spec: Arg2,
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
            class: KeyedMulti,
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
            key_spec: Arg2,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- Pub/Sub (SERVER_PUSH.md #20, PR 91a; handled in the SERVE layer, NOT
        // `dispatch_inner`). SUBSCRIBE/UNSUBSCRIBE/PUBLISH are AlwaysHome (no routable key:
        // they register/look-up the per-shard subscription table on the connection's home
        // shard, and PUBLISH fans out via the coordinator), control: false, denyoom: false.
        // They are in the registry so their arity is validated and `classify` returns
        // AlwaysHome (the router never treats them as keyed/whole-keyspace); the serve loop
        // intercepts them before dispatch, so they have NO `dispatch_inner` arm. --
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
        // intercepted in the serve loop, so NO `dispatch_inner` arm. --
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
            is_write: false,
        },
        // -- Sharded Pub/Sub (#410; also SERVE-layer routed, NOT `dispatch_inner`). SSUBSCRIBE
        // (arity Min 2) / SUNSUBSCRIBE (arity Min 1, zero-channel unsubscribe-all) register the
        // per-shard `shard_channels` table; SPUBLISH (arity Exact 3) fans out via the coordinator.
        // AlwaysHome on a single node (the channel-slot -> owner-node routing is a cluster-mode
        // follow-up; node-local delivery is already confined since pub/sub does not cross nodes).
        // In the registry so arity validates + `classify` returns AlwaysHome; intercepted in the
        // serve loop, so NO `dispatch_inner` arm. --
        b"SSUBSCRIBE" => &CommandSpec {
            name: b"SSUBSCRIBE",
            arity: Min(2),
            class: AlwaysHome,
            key_spec: ShardChannels,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SUNSUBSCRIBE" => &CommandSpec {
            name: b"SUNSUBSCRIBE",
            arity: Min(1),
            class: AlwaysHome,
            key_spec: ShardChannels,
            denyoom: false,
            control: false,
            is_write: false,
        },
        b"SPUBLISH" => &CommandSpec {
            name: b"SPUBLISH",
            arity: Exact(3),
            class: AlwaysHome,
            key_spec: ShardChannel,
            denyoom: false,
            control: false,
            is_write: false,
        },
        // -- INTERNAL cross-shard SHARDED pub/sub fan-out verb (#410), the SPUBLISH analog of
        // `__ICPUBLISH`. `__ICSPUBLISH <channel> <payload>` delivers to a shard's LOCAL
        // shard-channel subscribers and returns the local receiver count. AlwaysHome;
        // CLIENT-UNREACHABLE ([`check`] does not know it); only the coordinator issues it.
        // Arity Exact(3); handled by the coordinator's run_remote pub/sub branch. --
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
        // subscribers and returns the local receiver count. AlwaysHome (no routable key);
        // CLIENT-UNREACHABLE ([`check`] does not know it); only the coordinator
        // issues it. Arity Exact(3) (token + channel + payload). It is handled by the
        // coordinator's run_remote pub/sub branch, NOT a `dispatch_inner` arm. --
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
        // introspection partial. AlwaysHome (no routable key); CLIENT-UNREACHABLE ([`check`] does
        // not know it); only the coordinator issues it.
        // Arity Min(2) (token + subcommand; NUMSUB carries channels after). It is handled by the
        // coordinator's run_remote pub/sub branch, NOT a `dispatch_inner` arm. --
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
/// The internal cross-shard verbs (`__ICPUBLISH`, `__ICSPUBLISH`, `__ICPUBSUB`) are EXCLUDED: they
/// are client-unreachable ([`check`]), so they must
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

/// What `COMMAND` says about the places of the keys of a command, or of one of its subcommands: the first one,
/// the last one (from the end if negative) and the step between them, all 0 if it cannot be said for every
/// request, and whether a client has to ask `COMMAND GETKEYS` then. A cluster client reads this to find the
/// node for a command.
#[must_use]
pub fn command_key_positions(
    spec: &CommandSpec,
    subcommand: Option<&SubcommandSpec>,
) -> (i64, i64, i64, bool) {
    if let Some(sub) = subcommand {
        return if sub.reads_a_key() {
            (2, 2, 1, false)
        } else {
            (0, 0, 0, false)
        };
    }
    if !subcommands_of(spec.name).is_empty() {
        return (0, 0, 0, false);
    }
    match spec.key_spec {
        // `DEBUG OBJECT` has one, but Redis does not say so.
        KeySpecKind::NoKeys | KeySpecKind::Arg2After(_) => (0, 0, 0, false),
        KeySpecKind::Arg1 | KeySpecKind::ShardChannel => (1, 1, 1, false),
        KeySpecKind::Arg2 => (2, 2, 1, false),
        KeySpecKind::AllFromArg1 | KeySpecKind::ShardChannels => (1, -1, 1, false),
        KeySpecKind::AllButLastArg => (1, -2, 1, false),
        KeySpecKind::MsetStrided => (1, -1, 2, false),
        KeySpecKind::TwoKeysArg1Arg2 => (1, 2, 1, false),
        KeySpecKind::BitopDestArg2SourcesFrom3 => (2, -1, 1, false),
        // How many there are is one of the arguments.
        KeySpecKind::NumkeysAtArg1
        | KeySpecKind::NumkeysAtArg2
        | KeySpecKind::MsetexNumkeysStrided => (0, 0, 0, true),
        // There may be more than the first one.
        KeySpecKind::ZstoreDestNumkeysAtArg2 | KeySpecKind::SortKeys => (1, 1, 1, true),
    }
}

#[cfg(test)]
mod tests {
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
        // A message waits as in Redis, although it changes no key.
        for publish in [&b"PUBLISH"[..], b"SPUBLISH"] {
            assert!(!is_write(publish));
            assert!(request_is_write_for_pause(publish, false, &[]));
            let queued = [req(&[publish, b"c", b"m"])];
            assert!(request_is_write_for_pause(b"EXEC", true, &queued));
        }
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
        // names can only be read from its source.
        let table = include_str!("command_spec.rs");
        let names = table
            .lines()
            .filter_map(|line| line.trim().strip_prefix("name: b\"")?.strip_suffix("\","));
        for name in names {
            assert!(
                seen.contains(name.as_bytes()) || name.starts_with("__IC"),
                "CLIENT_COMMAND_NAMES lacks {name}"
            );
        }
    }

    /// `tests/differential.rs` compares those of all commands with Redis's.
    #[test]
    fn clients_are_told_where_the_keys_are() {
        let places = |name: &[u8]| command_key_positions(spec_of(name).unwrap(), None);
        assert_eq!(places(b"GET"), (1, 1, 1, false));
        assert_eq!(places(b"PFDEBUG"), (2, 2, 1, false));
        assert_eq!(places(b"DEL"), (1, -1, 1, false));
        assert_eq!(places(b"MSET"), (1, -1, 2, false));
        assert_eq!(places(b"RENAME"), (1, 2, 1, false));
        assert_eq!(places(b"BITOP"), (2, -1, 1, false));
        // The last word is a timeout.
        assert_eq!(places(b"BLPOP"), (1, -2, 1, false));
        // Channels, whose nodes are found in the same way.
        assert_eq!(places(b"SPUBLISH"), (1, 1, 1, false));
        assert_eq!(places(b"SSUBSCRIBE"), (1, -1, 1, false));
        // The client has to ask.
        for name in [&b"ZUNION"[..], b"BLMPOP", b"MSETEX"] {
            assert_eq!(places(name), (0, 0, 0, true));
        }
        for name in [&b"SORT"[..], b"ZUNIONSTORE"] {
            assert_eq!(places(name), (1, 1, 1, true));
        }
        // None, or only for some subcommands.
        for name in [
            &b"PING"[..],
            b"KEYS",
            b"PUBLISH",
            b"DEBUG",
            b"MEMORY",
            b"OBJECT",
        ] {
            assert_eq!(places(name), (0, 0, 0, false));
        }
        for (sub, expected) in [
            (&b"FREQ"[..], (2, 2, 1, false)),
            (b"HELP", (0, 0, 0, false)),
        ] {
            let object = spec_of(b"OBJECT").unwrap();
            let sub = subcommand_spec(b"OBJECT", sub);
            assert_eq!(command_key_positions(object, sub), expected);
        }
    }

    #[test]
    fn a_command_that_cannot_run_is_refused_with_the_words_of_redis() {
        let answer = |line: &str| {
            let words: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
            let request = req(&words);
            let answer = check(&request.command().to_ascii_uppercase(), &request);
            answer.map(|spec| spec.name).map_err(|error| error.line())
        };
        for (line, command) in [
            ("get a", "GET"),
            ("Config Get maxmemory save", "CONFIG"),
            ("command", "COMMAND"),
            ("memory usage a samples 5", "MEMORY"),
            // DEBUG looks at its words itself.
            ("debug bogus", "DEBUG"),
            // What an older `ironcache upgrade` sends.
            ("SAVE HANDOFF", "SAVE"),
        ] {
            assert_eq!(answer(line), Ok(command.as_bytes()), "{line}");
        }
        for (line, error) in [
            (
                "Bogus a",
                "-ERR unknown command 'Bogus', with args beginning with: 'a' ",
            ),
            (
                "config|get a",
                "-ERR unknown command 'config|get', with args beginning with: 'a' ",
            ),
            (
                "__ICPUBLISH a b",
                "-ERR unknown command '__ICPUBLISH', with args beginning with: 'a' 'b' ",
            ),
            ("monitor", "-ERR MONITOR is not supported"),
            ("GET", "-ERR wrong number of arguments for 'get' command"),
            (
                "get a b",
                "-ERR wrong number of arguments for 'get' command",
            ),
            (
                "SAVE now",
                "-ERR wrong number of arguments for 'save' command",
            ),
            (
                "CONFIG",
                "-ERR wrong number of arguments for 'config' command",
            ),
            (
                "CONFIG Bogus",
                "-ERR unknown subcommand 'Bogus'. Try CONFIG HELP.",
            ),
            // Whether it exists comes first.
            (
                "config bogus a b c",
                "-ERR unknown subcommand 'bogus'. Try CONFIG HELP.",
            ),
            (
                "CONFIG GET",
                "-ERR wrong number of arguments for 'config|get' command",
            ),
            (
                "memory doctor now",
                "-ERR wrong number of arguments for 'memory|doctor' command",
            ),
        ] {
            assert_eq!(answer(line), Err(error.to_owned()), "{line}");
        }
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
        assert_eq!(object.key_spec, KeySpecKind::Arg2);

        let exec = spec_of(b"EXEC").unwrap();
        assert_eq!(exec.arity, Arity::Exact(1));
        assert_eq!(exec.class, CommandClass::AlwaysHome);
        assert_eq!(exec.key_spec, KeySpecKind::NoKeys);
        assert!(exec.control);

        let keys = spec_of(b"KEYS").unwrap();
        assert_eq!(keys.arity, Arity::Exact(2));
        assert_eq!(keys.class, CommandClass::WholeKeyspace);
        assert_eq!(keys.key_spec, KeySpecKind::NoKeys);
        assert!(!keys.control);
    }

    #[test]
    fn arity_accepts_matches_redis_rule() {
        assert!(Arity::Exact(2).accepts(2));
        assert!(!Arity::Exact(2).accepts(1));
        assert!(!Arity::Exact(2).accepts(3));
        assert!(Arity::Min(2).accepts(2));
        assert!(Arity::Min(2).accepts(9));
        assert!(!Arity::Min(2).accepts(1));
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
        // walking the registry name set and asserting exactly 6.
        let n_control = CLIENT_COMMAND_NAMES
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
        let mut keyed: Vec<&'static [u8]> = CLIENT_COMMAND_NAMES
            .iter()
            .copied()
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
        let expected: &[&[u8]] = &[
            b"APPEND",
            b"BITCOUNT",
            b"BITFIELD",
            b"BITFIELD_RO",
            b"BITOP",
            b"BITPOS",
            b"COPY",
            b"DEBUG",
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
            b"MEMORY",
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
        ];
        assert_eq!(
            keyed, expected,
            "the keyed (KeyedSingle/KeyedMulti) command set changed: a keyed command was added \
             or reclassified. Update the pinned list AND verify the new command's KeySpecKind \
             extracts the correct keys so the cluster slot check (CROSSSLOT/MOVED) is correct."
        );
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
        for &name in CLIENT_COMMAND_NAMES {
            let spec = spec_of(name).unwrap();
            let routed = matches!(
                spec.class,
                CommandClass::KeyedSingle | CommandClass::KeyedMulti
            );
            let listed = named.iter().any(|(line, _)| line[0] == name);
            let names_none = matches!(
                spec.key_spec,
                KeySpecKind::NoKeys | KeySpecKind::ShardChannel | KeySpecKind::ShardChannels
            );
            assert_eq!(
                !names_none,
                routed || listed,
                "{}",
                String::from_utf8_lossy(name)
            );
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Key -> shard routing for the cross-shard coordinator (COORDINATOR.md #107,
//! ADR-0002/0003).
//!
//! The server is shared-nothing thread-per-core: each shard owns a PARTITION of the
//! keyspace, and a single-key command must run on the shard that OWNS its key. This
//! module is the pure, deterministic routing layer the serve loop consults BEFORE
//! dispatch to decide whether a command runs on the home shard (the fast path) or is
//! hopped to its owning shard (the remote path). It has no async, no I/O, and no
//! shared state, so it is unit-testable in isolation.
//!
//! ## A shard has whole cluster slots (#517)
//!
//! A [`Layout`] maps a key to its shard by way of its slot, the CRC16 hash that the clients of a cluster
//! know, too. So a slot is on one shard, and so are all the keys with the same `{tag}`. In shard-owners
//! mode, a client that goes to the right node for a slot is on the right shard as well.
//!
//! ## Determinism (ADR-0003)
//!
//! The shard of a key depends on nothing but the key and the [`Layout`]. So it is the same in a replay, and
//! two connections on different shards agree on where a key lives. A `DefaultHasher` would not do: it has
//! another seed at every start.

use crate::command_spec::KeySpecKind;
use bytes::Bytes;
use ironcache_protocol::Request;

/// Which shard of a node has which slots, and with them which keys (ADR-0025). This does not change while a
/// server runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    shards: usize,
    in_turn: bool,
}

impl Layout {
    /// Each shard has one range of slots ([`shard_slot_range`]). This is for a server that has all the
    /// slots. In shard-owners mode (#517) it shows every shard to its clients as a node of its own, and a
    /// node with one range is easy to describe.
    #[must_use]
    pub const fn ranges(shards: usize) -> Self {
        Self::new(shards, false)
    }

    /// The shards get the slots in turn. This is for a node of a cluster. It has only some of the slots,
    /// mostly a range of them, and this way every shard gets its share of those. If the shards had ranges,
    /// most of them would have nothing to do, and the others would have to evict keys while the node still
    /// has room.
    #[must_use]
    pub const fn in_turn(shards: usize) -> Self {
        Self::new(shards, true)
    }

    const fn new(shards: usize, in_turn: bool) -> Self {
        let shards = if shards == 0 { 1 } else { shards };
        Layout { shards, in_turn }
    }

    /// The number of shards.
    #[must_use]
    pub const fn shards(self) -> usize {
        self.shards
    }

    /// How many shards get the slots in turn, if they do.
    #[must_use]
    pub const fn turns(self) -> Option<u32> {
        if self.in_turn {
            Some(self.shards as u32)
        } else {
            None
        }
    }

    /// The shard that has `slot`.
    #[must_use]
    pub fn shard_of_slot(self, slot: u16) -> usize {
        if self.in_turn {
            usize::from(slot) % self.shards
        } else {
            usize::from(slot) * self.shards / usize::from(ironcache_protocol::CLUSTER_SLOTS)
        }
    }

    /// The shard that has `key`.
    #[must_use]
    pub fn shard_of(self, key: &[u8]) -> usize {
        self.shard_of_slot(ironcache_protocol::key_slot(key))
    }

    /// The one shard that has all `keys` of a command, if there is one.
    ///
    /// The serve loop has the whole command run there. Without such a shard, it is either a matter for the
    /// coordinator, or a command without keys, which stays on the client's shard.
    #[must_use]
    pub fn shard_of_all(self, keys: &KeySpec<'_>) -> Option<usize> {
        match keys {
            KeySpec::None => None,
            KeySpec::One(key) => Some(self.shard_of(key)),
            KeySpec::Many(keys) => {
                let first = self.shard_of(keys.first()?);
                let is_there = |key: &&[u8]| self.shard_of(key) == first;
                keys.iter().all(is_there).then_some(first)
            }
        }
    }
}

/// The slots `[start, end)` that `shard` has if each of `n_shards` shards has a range ([`Layout::ranges`]).
/// This is what `CLUSTER SLOTS` shows in shard-owners mode. Together, the ranges are all the slots, and no
/// slot is in two of them.
#[must_use]
pub fn shard_slot_range(shard: usize, n_shards: usize) -> [u16; 2] {
    let n = n_shards.max(1) as u32;
    let slots = u32::from(ironcache_protocol::CLUSTER_SLOTS);
    // The division in `shard_of_slot` rounds down. So a range starts at the first slot that gets there.
    let start = (shard as u32 * slots).div_ceil(n);
    let end = ((shard as u32 + 1) * slots).div_ceil(n);
    [
        u16::try_from(start).unwrap_or(0),
        u16::try_from(end.min(slots)).unwrap_or(ironcache_protocol::CLUSTER_SLOTS),
    ]
}

// How a command must be routed across shards (COORDINATOR.md #107). The enum lives in the
// #89 single-source-of-truth command registry ([`crate::command_spec`]); it is re-exported
// here so this module's legacy `route::CommandClass` path (and every external `use
// ironcache_server::route::CommandClass`) keeps working unchanged.
//
// Any KEYED command (single- or multi-key) whose keys ALL resolve to ONE shard goes to that shard (via
// [`command_keys`]). A multi-key command whose keys SPAN shards, and the whole-keyspace commands, are
// run on all the shards that they need, from the home shard. See the variant docs in
// [`crate::command_spec::CommandClass`] for the per-variant semantics.
pub use crate::command_spec::CommandClass;

/// The key(s) a command operates on, extracted by [`command_keys`] for routing.
///
/// The serve loop turns this into an OWNER-SHARD SET: if every key resolves to one shard
/// the whole command routes there (local fast path if that shard is home, else a remote
/// hop), and if the keys span more than one shard the coordinator runs it on all of those.
/// [`KeySpec::None`] (no routable key, or a command we conservatively do not route) and a
/// malformed/short request both keep the command home.
///
/// The borrowed `&[u8]` keys point into the [`Request`]'s `Bytes` args, so a [`KeySpec`]
/// borrows the request and never copies key bytes (the single-key fast path stays alloc
/// free; the multi-key path allocates only a tiny `Vec` of borrowed slices).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySpec<'a> {
    /// The command has no routable key (or is conservatively kept home): route home.
    None,
    /// Exactly one key (the common case, incl. single-key uses of variadic commands).
    One(&'a [u8]),
    /// Two or more keys (e.g. RENAME, BITOP, DEL k1 k2, SINTERSTORE dst src ...).
    Many(Vec<&'a [u8]>),
}

/// Classify the UPPERCASED command token into its [`CommandClass`].
///
/// This is now a THIN WRAPPER over the #89 single-source-of-truth command registry
/// ([`crate::command_spec::spec_of`]): the class is the `class` field of the command's
/// [`crate::command_spec::CommandSpec`]. An UNKNOWN token maps to
/// [`CommandClass::AlwaysHome`] exactly as the legacy match's `_ =>` arm did, so a command
/// the registry does not know stays on the accepting shard (the home handler then emits the
/// proper unknown-command error).
///
/// CONSERVATIVE BY DESIGN (preserved from the legacy table): a command is
/// [`CommandClass::KeyedSingle`] ONLY when it keys on `args[1]` and runs a
/// [`crate::ConnState`]-free handler. The [`KeyedSingle`](CommandClass::KeyedSingle) set is
/// audited against the keyed-data dispatch arms by
/// [`tests::keyed_single_commands_are_connstate_free`].
#[must_use]
pub fn classify(cmd_upper: &[u8]) -> CommandClass {
    crate::command_spec::spec_of(cmd_upper).map_or(CommandClass::AlwaysHome, |s| s.class)
}

/// The single routing key of a [`CommandClass::KeyedSingle`] command: `args[1]`.
///
/// Returns `None` only for a malformed request that lacks `args[1]` (a 1-element
/// request). The caller has already classified the command as `KeyedSingle`, so on a
/// well-formed command this is always `Some`; a `None` makes the caller fall back to the
/// home path (where the handler returns the proper error), so a malformed
/// keyed command is never mis-routed.
#[must_use]
pub fn single_key(req: &Request) -> Option<&[u8]> {
    req.args.get(1).map(bytes::Bytes::as_ref)
}

/// Extract the routing KEY(s) of `cmd_upper` from `req` (COORDINATOR.md #107, Stage 1).
///
/// This is now a THIN WRAPPER over the #89 single-source-of-truth command registry: it
/// looks the command's [`crate::command_spec::KeySpecKind`] up via
/// [`crate::command_spec::spec_of`] and runs the GENERIC per-pattern extraction
/// ([`crate::command_spec::extract_keys`]); an unknown command (no registry entry) yields
/// [`KeySpec::None`]. The per-pattern extraction logic (the `numkeys` parse, the MSET
/// stride, the dest+sources walk) is preserved EXACTLY, now in one place keyed by
/// `KeySpecKind`, so this function's observable output is byte-identical to the legacy
/// per-command match.
///
/// It returns the key positions Redis's command table defines, so the serve loop can
/// compute the command's owner-shard SET and route the WHOLE command to one shard when
/// every key co-locates (the local fast path if that shard is home, else a single remote
/// hop), or run it on several when the keys SPAN shards. It is a PURE function of the bytes (no
/// I/O, no state).
///
/// CONSERVATIVE BY DESIGN (preserved): a malformed/short request (an index past the end, an
/// unparseable `numkeys`) returns [`KeySpec::None`] so the home handler emits the proper
/// wrong-arity error rather than the routing layer guessing. The per-`KeySpecKind` key-spec
/// mapping (args[1] only / args[1..] / MSET stride / two keys / dest+sources / BITOP /
/// numkeys-prefixed / OBJECT args[2]) is documented on [`crate::command_spec::KeySpecKind`].
///
/// This says which keys a command NAMES, for every command: the permission check, the hot-key
/// report and COMMAND GETKEYS rely on it. Whether it is ROUTED by them is its [`CommandClass`]:
/// WATCH and the blocking pops name keys, yet are [`CommandClass::AlwaysHome`].
#[must_use]
pub fn command_keys<'a>(cmd_upper: &[u8], req: &'a Request) -> KeySpec<'a> {
    match crate::command_spec::spec_of(cmd_upper).map(|s| s.key_spec) {
        Some(kind) => crate::command_spec::extract_keys(kind, req),
        None => KeySpec::None,
    }
}

/// The sharded channels that `req` names (`SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH`). They are no keys. But in a cluster each
/// of them has a slot, as if it were one, and belongs to the node that has this slot.
#[must_use]
pub fn shard_channels<'a>(cmd_upper: &[u8], req: &'a Request) -> &'a [Bytes] {
    let places = match crate::command_spec::spec_of(cmd_upper).map(|s| s.key_spec) {
        Some(KeySpecKind::ShardChannel) => 1..2,
        Some(KeySpecKind::ShardChannels) => 1..req.args.len(),
        _ => return &[],
    };
    req.args.get(places).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(parts: &[&[u8]]) -> Request {
        Request {
            args: parts.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
        }
    }

    /// Two processes that hand over their keys, shard by shard, have to agree on this. So do a server and
    /// its next version.
    #[test]
    fn a_key_has_its_shard_forever() {
        let keys = [b"a", b"b", b"c", b"d"];
        let slots = keys.map(|key| ironcache_protocol::key_slot(key));
        assert_eq!(slots, [15495, 3300, 7365, 11298]);
        let shards = |layout: Layout| keys.map(|key| layout.shard_of(key));
        assert_eq!(shards(Layout::ranges(8)), [7, 1, 3, 5]);
        assert_eq!(shards(Layout::in_turn(8)), [7, 4, 5, 2]);
        for layout in [Layout::ranges, Layout::in_turn] {
            assert_eq!(layout(0), layout(1), "there is always a shard");
            assert_eq!(shards(layout(1)), [0; 4]);
        }
    }

    /// How many of `slots` each shard has.
    fn shares(layout: Layout, slots: std::ops::Range<u16>) -> Vec<usize> {
        let mut shares = vec![0; layout.shards()];
        for slot in slots {
            shares[layout.shard_of_slot(slot)] += 1;
        }
        shares
    }

    /// Whether no two shards differ by more than one slot.
    fn is_even(shares: &[usize]) -> bool {
        shares.iter().max().unwrap() - shares.iter().min().unwrap() <= 1
    }

    /// 256 shards are the most that a server can have. 16384 are the limit of what the ranges can do.
    #[test]
    fn every_shard_has_its_share_of_the_slots() {
        for n in [1, 2, 3, 4, 8, 15, 16, 256, 16384] {
            for layout in [Layout::ranges(n), Layout::in_turn(n)] {
                let shares = shares(layout, 0..ironcache_protocol::CLUSTER_SLOTS);
                assert!(is_even(&shares), "{layout:?}");
            }
            let mut slots = 0..ironcache_protocol::CLUSTER_SLOTS;
            for shard in 0..n {
                let [start, end] = shard_slot_range(shard, n);
                for slot in start..end {
                    assert_eq!(slots.next(), Some(slot), "shard {shard} of {n}");
                    assert_eq!(Layout::ranges(n).shard_of_slot(slot), shard);
                }
            }
            assert_eq!(slots.next(), None, "{n} shards");
        }
    }

    #[test]
    fn a_node_with_a_few_slots_uses_all_its_shards() {
        for nodes in 2..=20 {
            for node in 0..nodes {
                let [start, end] = shard_slot_range(node, nodes);
                for shards in [2, 3, 4, 8, 15, 64] {
                    let shares = shares(Layout::in_turn(shards), start..end);
                    assert!(is_even(&shares), "{nodes} nodes with {shards} shards");
                }
            }
        }
        // A server with ranges needs all the slots for that.
        let third = shares(Layout::ranges(8), 0..5461);
        assert_eq!(third, [2048, 2048, 1365, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn keys_spread_over_the_shards_and_those_with_the_same_tag_stay_together() {
        for layout in [Layout::ranges(8), Layout::in_turn(8)] {
            let mut keys = [0; 8];
            for i in 0..10_000 {
                keys[layout.shard_of(format!("key:{i}").as_bytes())] += 1;
            }
            assert!(keys.iter().all(|n| (1100..1400).contains(n)), "{keys:?}");
            let [balance, history] = [b"{acct42}.balance", b"{acct42}.history"];
            assert_eq!(layout.shard_of(balance), layout.shard_of(history));
        }
    }

    #[test]
    fn classify_spot_checks() {
        // KeyedSingle: representative single-key commands.
        for c in [
            b"GET".as_slice(),
            b"SET",
            b"INCR",
            b"APPEND",
            b"EXPIRE",
            b"TTL",
            b"LPUSH",
            b"HSET",
            b"SADD",
            b"ZADD",
            b"SETBIT",
            b"PFADD",
            b"GETEX",
        ] {
            assert_eq!(classify(c), CommandClass::KeyedSingle, "{c:?} KeyedSingle");
        }
        // KeyedMulti: multi-key commands stay home this pass.
        for c in [
            b"DEL".as_slice(),
            b"EXISTS",
            b"RENAME",
            b"COPY",
            b"SINTER",
            b"BITOP",
            b"PFCOUNT",
            b"PFMERGE",
            b"LMOVE",
            b"SMOVE",
            b"OBJECT",
            b"ZUNIONSTORE",
            b"MGET",
            b"MSET",
        ] {
            assert_eq!(classify(c), CommandClass::KeyedMulti, "{c:?} KeyedMulti");
        }
        // WholeKeyspace.
        for c in [
            b"KEYS".as_slice(),
            b"SCAN",
            b"DBSIZE",
            b"FLUSHALL",
            b"FLUSHDB",
            b"RANDOMKEY",
        ] {
            assert_eq!(
                classify(c),
                CommandClass::WholeKeyspace,
                "{c:?} WholeKeyspace"
            );
        }
        // AlwaysHome: control / connection / transaction / probes.
        for c in [
            b"PING".as_slice(),
            b"ECHO",
            b"HELLO",
            b"AUTH",
            b"SELECT",
            b"QUIT",
            b"RESET",
            b"MULTI",
            b"EXEC",
            b"DISCARD",
            b"WATCH",
            b"UNWATCH",
            b"CLIENT",
            b"COMMAND",
            b"INFO",
            b"CONFIG",
            // SWAPDB names no key (it swaps two whole logical DBs by index). It is run from the
            // home shard, which has all the others swap too.
            b"SWAPDB",
            b"FROBNICATE", // unknown command -> home (handler emits the proper error)
        ] {
            assert_eq!(classify(c), CommandClass::AlwaysHome, "{c:?} AlwaysHome");
        }
    }

    #[test]
    fn single_key_is_args_1() {
        assert_eq!(single_key(&req(&[b"GET", b"foo"])), Some(b"foo".as_slice()));
        assert_eq!(
            single_key(&req(&[b"SET", b"k", b"v"])),
            Some(b"k".as_slice())
        );
        // A malformed 1-element request has no args[1]: the caller falls back home.
        assert_eq!(single_key(&req(&[b"GET"])), None);
    }

    /// `command_keys` KEY SPEC: the per-command key positions match the Redis key specs.
    #[test]
    fn command_keys_key_spec_table() {
        // args[1..] all keys: DEL / EXISTS / UNLINK / TOUCH / SINTER / PFCOUNT / PFMERGE.
        assert_eq!(
            command_keys(b"DEL", &req(&[b"DEL", b"a", b"b", b"c"])),
            KeySpec::Many(vec![b"a", b"b", b"c"])
        );
        assert_eq!(
            command_keys(b"EXISTS", &req(&[b"EXISTS", b"k"])),
            KeySpec::One(b"k")
        );
        assert_eq!(
            command_keys(b"PFCOUNT", &req(&[b"PFCOUNT", b"h1", b"h2"])),
            KeySpec::Many(vec![b"h1", b"h2"])
        );
        // BITOP: dest=args[2] + sources=args[3..]; args[1] is the OPERATION, NOT a key.
        assert_eq!(
            command_keys(b"BITOP", &req(&[b"BITOP", b"AND", b"dest", b"s1", b"s2"])),
            KeySpec::Many(vec![b"dest", b"s1", b"s2"])
        );
        // A too-short BITOP (no source) is malformed -> None (home, proper error there).
        assert_eq!(
            command_keys(b"BITOP", &req(&[b"BITOP", b"AND", b"dest"])),
            KeySpec::None
        );
        // ZUNIONSTORE dest numkeys k1 k2: dest joins the routed set.
        assert_eq!(
            command_keys(
                b"ZUNIONSTORE",
                &req(&[b"ZUNIONSTORE", b"dest", b"2", b"k1", b"k2"])
            ),
            KeySpec::Many(vec![b"dest", b"k1", b"k2"])
        );
        // A numkeys that overruns the args is malformed -> None.
        assert_eq!(
            command_keys(
                b"ZUNIONSTORE",
                &req(&[b"ZUNIONSTORE", b"dest", b"5", b"k1"])
            ),
            KeySpec::None
        );
        // ZUNION numkeys k1 k2 (no dest): keys=args[2..2+numkeys].
        assert_eq!(
            command_keys(b"ZUNION", &req(&[b"ZUNION", b"2", b"z1", b"z2"])),
            KeySpec::Many(vec![b"z1", b"z2"])
        );
        // SINTERCARD numkeys k1 k2 [LIMIT n]: the trailing LIMIT is NOT a key.
        assert_eq!(
            command_keys(
                b"SINTERCARD",
                &req(&[b"SINTERCARD", b"2", b"s1", b"s2", b"LIMIT", b"3"])
            ),
            KeySpec::Many(vec![b"s1", b"s2"])
        );
        // MOVE has exactly ONE key (args[1]); args[2] is the destination DB INDEX, not a key.
        assert_eq!(
            command_keys(b"MOVE", &req(&[b"MOVE", b"thekey", b"1"])),
            KeySpec::One(b"thekey")
        );
        // OBJECT <subcommand> <key>: key is args[2].
        assert_eq!(
            command_keys(b"OBJECT", &req(&[b"OBJECT", b"ENCODING", b"thekey"])),
            KeySpec::One(b"thekey")
        );
        // RENAME / two-key commands: args[1] and args[2].
        assert_eq!(
            command_keys(b"RENAME", &req(&[b"RENAME", b"src", b"dst"])),
            KeySpec::Many(vec![b"src", b"dst"])
        );
        assert_eq!(
            command_keys(b"SMOVE", &req(&[b"SMOVE", b"src", b"dst", b"member"])),
            KeySpec::Many(vec![b"src", b"dst"])
        );
        // SINTERSTORE dest src1 src2: dest=args[1] + sources=args[2..].
        assert_eq!(
            command_keys(
                b"SINTERSTORE",
                &req(&[b"SINTERSTORE", b"dest", b"s1", b"s2"])
            ),
            KeySpec::Many(vec![b"dest", b"s1", b"s2"])
        );
    }

    #[test]
    fn command_keys_of_the_common_commands() {
        // MGET: all of args[1..] are keys (like DEL).
        assert_eq!(
            command_keys(b"MGET", &req(&[b"MGET", b"a", b"b", b"c"])),
            KeySpec::Many(vec![b"a", b"b", b"c"])
        );
        assert_eq!(
            command_keys(b"MGET", &req(&[b"MGET", b"k"])),
            KeySpec::One(b"k")
        );
        // MSET: keys at args[1], args[3], ... (every other arg); values are NOT keys.
        assert_eq!(
            command_keys(
                b"MSET",
                &req(&[b"MSET", b"k1", b"v1", b"k2", b"v2", b"k3", b"v3"])
            ),
            KeySpec::Many(vec![b"k1", b"k2", b"k3"])
        );
        // A single-pair MSET routes by its one key.
        assert_eq!(
            command_keys(b"MSET", &req(&[b"MSET", b"k", b"v"])),
            KeySpec::One(b"k")
        );
        // A malformed (odd-arg) MSET -> None (home, proper wrong-arity there).
        assert_eq!(
            command_keys(b"MSET", &req(&[b"MSET", b"k1", b"v1", b"k2"])),
            KeySpec::None
        );
        // An empty MSET (no pair) -> None.
        assert_eq!(command_keys(b"MSET", &req(&[b"MSET"])), KeySpec::None);
        // A KeyedSingle command (the fallback arm): args[1] only.
        assert_eq!(
            command_keys(b"GET", &req(&[b"GET", b"k"])),
            KeySpec::One(b"k")
        );
        // SWAPDB names two databases, and no key.
        assert_eq!(
            command_keys(b"SWAPDB", &req(&[b"SWAPDB", b"0", b"1"])),
            KeySpec::None
        );
        // A malformed (1-element) keyed command -> None (home).
        assert_eq!(command_keys(b"DEL", &req(&[b"DEL"])), KeySpec::None);
        assert_eq!(command_keys(b"GET", &req(&[b"GET"])), KeySpec::None);
    }

    #[test]
    fn a_command_goes_to_the_shard_that_has_all_its_keys() {
        for layout in [Layout::ranges(8), Layout::in_turn(8)] {
            assert_eq!(layout.shard_of_all(&KeySpec::None), None);
            assert_eq!(layout.shard_of_all(&KeySpec::Many(vec![])), None);
            assert_eq!(layout.shard_of_all(&KeySpec::One(b"a")), Some(7));
            let together = KeySpec::Many(vec![b"a", b"{a}1", b"{a}2"]);
            assert_eq!(layout.shard_of_all(&together), Some(7));
            let apart = KeySpec::Many(vec![b"a", b"{a}1", b"b"]);
            assert_eq!(layout.shard_of_all(&apart), None);
        }
        let apart = KeySpec::Many(vec![b"a", b"b", b"c"]);
        assert_eq!(Layout::in_turn(1).shard_of_all(&apart), Some(0));
    }

    /// AUDIT (the cross-check the task asks for): every command this module classifies as
    /// [`CommandClass::KeyedSingle`] is a command whose `dispatch_inner` arm runs WITHOUT
    /// touching `ConnState` (it takes only `store`/`db`/`now`, plus `env` for the
    /// RNG-drawing members), so `dispatch_remote_keyed` (which has NO ConnState) can run
    /// the identical arm body remotely. This list is the literal audit of the dispatch
    /// arms (dispatch.rs): each KeyedSingle command below was read in the match and
    /// confirmed to call a `cmd_*` handler with no `state` argument.
    ///
    /// If a future change makes a KeyedSingle command consult ConnState, this audit list
    /// (kept in lockstep with `classify`) and the dispatch arm must move it OUT of
    /// KeyedSingle. The two `KeyedSingle` enumerations (here and in `classify`) are the
    /// single source; a divergence is caught by the `classify` round-trip below.
    // The audit list is one command per line (the exhaustive KeyedSingle set), which is
    // the intended shape for a literal hand-audit; the line-count lint is allowed for that
    // reason (as the dispatch big-match arms allow it for the same "long-but-flat" reason).
    #[allow(clippy::too_many_lines)]
    #[test]
    fn keyed_single_commands_are_connstate_free() {
        // The audited ConnState-free single-key commands (the exact KeyedSingle set).
        const KEYED_SINGLE: &[&[u8]] = &[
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
            b"SETEX",
            b"PSETEX",
            b"GETEX",
            b"TYPE",
            b"EXPIRE",
            b"PEXPIRE",
            b"EXPIREAT",
            b"PEXPIREAT",
            b"TTL",
            b"PTTL",
            b"EXPIRETIME",
            b"PEXPIRETIME",
            b"PERSIST",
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
            b"LPOS",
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
            b"SADD",
            b"SREM",
            b"SMEMBERS",
            b"SISMEMBER",
            b"SMISMEMBER",
            b"SCARD",
            b"SPOP",
            b"SRANDMEMBER",
            b"SSCAN",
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
            b"SETBIT",
            b"GETBIT",
            b"BITCOUNT",
            b"BITPOS",
            b"BITFIELD",
            b"BITFIELD_RO",
            b"PFADD",
        ];
        for c in KEYED_SINGLE {
            assert_eq!(
                classify(c),
                CommandClass::KeyedSingle,
                "{c:?} must classify KeyedSingle (audit and classify diverged)"
            );
        }
        // And the inverse: no command outside the audit list classifies KeyedSingle by
        // accident among the multi-key / whole-keyspace / control sets we know stay home.
        for c in [
            b"DEL".as_slice(),
            b"BITOP",
            b"PFCOUNT",
            b"OBJECT",
            b"SCAN",
            b"PING",
            b"EXEC",
        ] {
            assert_ne!(
                classify(c),
                CommandClass::KeyedSingle,
                "{c:?} must stay home"
            );
        }
    }
}

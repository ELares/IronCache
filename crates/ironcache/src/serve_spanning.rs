// SPDX-License-Identifier: MIT OR Apache-2.0
//! Where a command runs, and how it runs when that is more than one shard (COORDINATOR.md #107).
//!
//! The router uses this for a single command, and a transaction ([`super::serve_txn`]) for each
//! command it contains. For a command that needs several shards the two only differ in the inbox: a
//! transaction passes the one of its session, which leads past its own locks.

use super::{
    dispatch_spanning_combine, encode_into, is_fan_out_multikey, is_fan_out_spanning_combine,
    is_fan_out_spanning_move, is_spanning_move_reject, unsupported_across_shards,
};
use crate::coordinator;
use bytes::Bytes;
use ironcache_protocol::ErrorReply;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ConnState, Request, SlotScan, Value, is_blocking_pop, route};

/// Where a command runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// On the shard of the client's connection. It owns all the keys, or there are none.
    Home,
    /// On this other shard, which owns all the keys.
    Shard(usize),
    /// On several shards.
    Spanning(Spanning),
}

impl Place {
    /// Where `request` runs, a command of the class `class`.
    ///
    /// For the common command with one key this is a hash and a compare, without an allocation.
    pub(crate) fn of(
        ctx: &ServerContext,
        home: ShardId,
        class: route::CommandClass,
        cmd_upper: &[u8],
        request: &Request,
    ) -> Self {
        let on = |shard| {
            if shard == home.index {
                Place::Home
            } else {
                Place::Shard(shard)
            }
        };
        // A command that lacks its keys stays here too, where its handler says what is wrong with it.
        let by_keys = || {
            let keys = route::command_keys(cmd_upper, request);
            match route::owner_shard_set(&keys, home.total) {
                Some(shard) => on(shard),
                None if matches!(keys, route::KeySpec::Many(_)) => {
                    Spanning::of_keys(cmd_upper).map_or(Place::Home, Place::Spanning)
                }
                None => Place::Home,
            }
        };
        match class {
            route::CommandClass::KeyedSingle => route::single_key(request)
                .map_or(Place::Home, |key| on(route::owner_shard(key, home.total))),
            route::CommandClass::KeyedMulti => by_keys(),
            route::CommandClass::WholeKeyspace => Place::Spanning(Spanning::WholeKeyspace),
            route::CommandClass::AlwaysHome if is_blocking_pop(cmd_upper) => by_keys(),
            // Outside of cluster mode this command is an error, and so is a malformed one. The home
            // dispatch has the right words for both.
            route::CommandClass::AlwaysHome
                if cmd_upper == b"CLUSTER" && ctx.info.cluster_enabled =>
            {
                ironcache_server::parse_slot_scan(request)
                    .map_or(Place::Home, |scan| Place::Spanning(Spanning::Slot(scan)))
            }
            route::CommandClass::AlwaysHome => Place::Home,
        }
    }
}

/// How a command runs that needs more than one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Spanning {
    /// It is about all the keys there are: `KEYS`, `DBSIZE`, `FLUSHALL`.
    WholeKeyspace,
    /// `CLUSTER COUNTKEYSINSLOT` and `GETKEYSINSLOT` (#371). One shard has the slot; the others are asked
    /// too, and have nothing to add.
    Slot(SlotScan),
    /// Every key is a matter of its own: `MGET`, `MSET`, `DEL`.
    EachKey,
    /// The keys are read and combined, and the result may be written to one more: `SINTERSTORE`,
    /// `BITOP`, `PFCOUNT`.
    Combine,
    /// An element goes from one key to another: `SMOVE`, `LMOVE`.
    Move,
    /// `MSETNX`: it looks at all the keys, and then writes all of them or none.
    SetIfNone,
    /// It pops from the first of its keys that has something. Only the blocking pops do this so far, and
    /// only in a transaction, where they do not block: anywhere else they are caught earlier.
    FirstWithData,
    /// It would need a step that does not exist between shards yet: `RENAME`, `LMPOP`. It gets an error
    /// that says so, instead of silently working on the keys of one shard only.
    Unsupported,
}

impl Spanning {
    /// How the multi-key command `cmd_upper` runs when its keys are on more than one shard.
    fn of_keys(cmd_upper: &[u8]) -> Option<Self> {
        if is_fan_out_multikey(cmd_upper) {
            Some(Spanning::EachKey)
        } else if is_fan_out_spanning_combine(cmd_upper) {
            Some(Spanning::Combine)
        } else if is_fan_out_spanning_move(cmd_upper)
            || matches!(cmd_upper, b"BLMOVE" | b"BRPOPLPUSH")
        {
            Some(Spanning::Move)
        } else if cmd_upper == b"MSETNX" {
            Some(Spanning::SetIfNone)
        } else if is_blocking_pop(cmd_upper) {
            Some(Spanning::FirstWithData)
        } else if is_spanning_move_reject(cmd_upper) {
            Some(Spanning::Unsupported)
        } else {
            None
        }
    }
}

/// Whether a whole-keyspace command is only about the shard it arrives at.
///
/// In shard-owners mode (#526) every shard is a cluster node of its own to the clients, and has exactly
/// the slots of that node (#520). There `DBSIZE` answers for one node, as in Redis Cluster. A cluster
/// tool that asks every node would otherwise count all the keys once per shard.
pub(crate) fn shards_are_nodes(ctx: &ServerContext) -> bool {
    ctx.cluster_mode() == ironcache_config::ClusterMode::ShardOwners
}

/// Run `request`, which needs more than one shard, and encode its reply into `out`.
///
/// The shards count what it does to their data. Counting the command itself is up to the caller.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_spanning(
    ctx: &ServerContext,
    conn: &ConnState,
    home: ShardId,
    inbox: &coordinator::Inbox,
    spanning: Spanning,
    cmd_upper: &[u8],
    request: &Request,
    out: &mut Vec<u8>,
) {
    let (db, proto) = (conn.db, conn.proto);
    match spanning {
        Spanning::WholeKeyspace => {
            let home_only = shards_are_nodes(ctx);
            if cmd_upper == b"SCAN" {
                // Each call walks one shard; the cursor says which. With `home_only` it never moves on
                // to another.
                crate::whole_keyspace::scan_cross_shard(
                    inbox, ctx, request, db, home.index, out, proto, home_only,
                )
                .await;
            } else if home_only {
                crate::whole_keyspace::run_home_only(inbox, ctx, request, db, out, proto).await;
            } else {
                // RANDOMKEY picks one of the shards' answers with a number from this shard's Env RNG
                // seam (ADR-0003). Nothing else may draw one: that would change what RANDOMKEY, SPOP
                // and random eviction get next, and a replay would no longer match.
                let pick = if cmd_upper == b"RANDOMKEY" {
                    crate::whole_keyspace::randomkey_pick(request)
                } else {
                    0
                };
                crate::whole_keyspace::fan_out_and_merge(
                    inbox, ctx, cmd_upper, request, db, home.index, pick, out, proto,
                )
                .await;
            }
        }
        Spanning::Slot(scan) => {
            // Ask every shard with the internal form of the command, and add up or join the answers.
            let (verb, args): (&'static [u8], _) = match scan {
                SlotScan::Count { slot } => (
                    ironcache_server::ICCOUNTKEYSINSLOT,
                    vec![slot.to_string().into()],
                ),
                SlotScan::Get { slot, count } => (
                    ironcache_server::ICGETKEYSINSLOT,
                    vec![slot.to_string().into(), count.to_string().into()],
                ),
            };
            let internal = command(verb, args);
            crate::whole_keyspace::fan_out_and_merge(
                inbox, ctx, verb, &internal, db, home.index, 0, out, proto,
            )
            .await;
        }
        Spanning::EachKey => {
            crate::multikey::fan_out_multikey(inbox, ctx, cmd_upper, request, db, home, out, proto)
                .await;
        }
        Spanning::Combine => {
            dispatch_spanning_combine(ctx, conn, home, inbox, cmd_upper, request, out).await;
        }
        Spanning::Move => {
            // A blocking move that does not block is a plain one, without the timeout.
            let plain = is_blocking_pop(cmd_upper).then(|| {
                ironcache_server::parse_block(cmd_upper, request)?;
                let (verb, end): (&'static [u8], _) = match cmd_upper {
                    b"BLMOVE" => (b"LMOVE", 5),
                    _ => (b"RPOPLPUSH", 3),
                };
                Ok::<_, ErrorReply>((verb, command(verb, request.args[1..end].to_vec())))
            });
            let (cmd_upper, request) = match &plain {
                None => (cmd_upper, request),
                Some(Ok((verb, request))) => (*verb, request),
                Some(Err(error)) => return encode_into(out, &Value::error(error.clone()), proto),
            };
            crate::spanning_move::fan_out_spanning_move(
                inbox, ctx, cmd_upper, request, db, home, out, proto,
            )
            .await;
        }
        Spanning::SetIfNone => {
            crate::spanning_move::fan_out_spanning_msetnx(
                inbox, ctx, request, db, home, out, proto,
            )
            .await;
        }
        Spanning::FirstWithData => {
            let reply = pop_from_first_with_data(ctx, home, inbox, db, cmd_upper, request).await;
            encode_into(out, &reply, proto);
        }
        Spanning::Unsupported => {
            encode_into(
                out,
                &Value::error(unsupported_across_shards(cmd_upper)),
                proto,
            );
        }
    }
}

/// Run a blocking pop, without blocking, for one of its keys after the other, until one has something.
async fn pop_from_first_with_data(
    ctx: &ServerContext,
    home: ShardId,
    inbox: &coordinator::Inbox,
    db: u32,
    cmd_upper: &[u8],
    request: &Request,
) -> Value {
    let args = &request.args;
    // `BLMPOP timeout numkeys key [key ...] LEFT`, but `BLPOP key [key ...] timeout`.
    let (before, keys) = match cmd_upper {
        b"BLMPOP" | b"BZMPOP" => (vec![args[1].clone(), Bytes::from_static(b"1")], 3),
        _ => (Vec::new(), 1),
    };
    let mut after = keys;
    if let route::KeySpec::Many(names) = route::command_keys(cmd_upper, request) {
        after += names.len();
    }
    for key in &args[keys..after] {
        let mut one = before.clone();
        one.push(key.clone());
        one.extend_from_slice(&args[after..]);
        let one = command(&args[0], one);
        let owner = route::owner_shard(key, home.total);
        let reply = coordinator::run_on_owner(inbox, ctx, home, owner, &one, db).await;
        if !matches!(reply, Value::Array(None)) {
            return reply;
        }
    }
    ironcache_server::block_timeout_reply()
}

/// The command `name` with `args`.
fn command(name: &[u8], args: Vec<Bytes>) -> Request {
    Request {
        args: std::iter::once(Bytes::copy_from_slice(name))
            .chain(args)
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_server::command_spec::{CLIENT_COMMAND_NAMES, KeySpecKind, spec_of};

    /// A command without a kind would run on the connection's shard, and silently miss the keys of the
    /// others.
    #[test]
    fn every_command_with_several_keys_has_a_kind() {
        for name in CLIENT_COMMAND_NAMES {
            let spec = spec_of(name).expect("a command of the table");
            let one_key = matches!(
                spec.key_spec,
                KeySpecKind::NoKeys
                    | KeySpecKind::Arg1
                    | KeySpecKind::ObjectArg2
                    | KeySpecKind::Arg2After(_)
            );
            // WATCH goes to the shards of its keys on a path of its own.
            if !one_key && spec.name != b"WATCH" {
                assert!(
                    Spanning::of_keys(spec.name).is_some(),
                    "{}",
                    String::from_utf8_lossy(spec.name)
                );
            }
        }
    }
}

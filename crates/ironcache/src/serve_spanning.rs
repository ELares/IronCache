// SPDX-License-Identifier: MIT OR Apache-2.0
//! Where a command runs, and how it runs when that is more than one shard (COORDINATOR.md #107).
//!
//! A command that comes by itself is run by [`run_by_itself`], one in a transaction by
//! [`super::serve_txn`]. For a command that needs several shards the two hardly differ: both use
//! [`run_spanning`], and give it the inbox of a session if it needs to have the keys to itself.

use super::{HomeShard, begin_steps, encode_into};
use crate::coordinator::{Inbox, follow_up, shard_unavailable_error};
use crate::locks::{self, Access, LockSet};
use crate::replication;
use crate::session::{Part, Refusal, Session};
use crate::shards::{Here, Shards};
use crate::whole_keyspace::scan_shards;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{
    ConnState, ErrorReply, Layout, Request, ScanCursor, SlotScan, Value, cmd_keyspace,
    is_blocking_pop, route,
};
use std::collections::{BTreeMap, BTreeSet};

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
        let layout = ctx.layout();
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
            match layout.shard_of_all(&keys) {
                Some(shard) if leads_elsewhere(cmd_upper, request, shard, layout) => {
                    Place::Spanning(Spanning::Sort)
                }
                Some(shard) => on(shard),
                None if matches!(keys, route::KeySpec::Many(_)) => {
                    Spanning::of_keys(cmd_upper).map_or(Place::Home, Place::Spanning)
                }
                None => Place::Home,
            }
        };
        match class {
            route::CommandClass::KeyedSingle => {
                route::single_key(request).map_or(Place::Home, |key| on(layout.shard_of(key)))
            }
            route::CommandClass::KeyedMulti => by_keys(),
            route::CommandClass::WholeKeyspace => Place::Spanning(Spanning::WholeKeyspace),
            route::CommandClass::AlwaysHome if is_blocking_pop(cmd_upper) => by_keys(),
            route::CommandClass::AlwaysHome if cmd_upper == b"SWAPDB" && home.total > 1 => {
                Place::Spanning(Spanning::SwapDatabases)
            }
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

/// Whether this is a `SORT` that may read keys on other shards than `shard`, which has all the keys that
/// it names: a `BY` or `GET` pattern can lead anywhere.
fn leads_elsewhere(cmd_upper: &[u8], request: &Request, shard: usize, layout: Layout) -> bool {
    layout.shards() > 1
        && matches!(cmd_upper, b"SORT" | b"SORT_RO")
        && !ironcache_server::sort_patterns_stay(request, |slot| {
            layout.shard_of_slot(slot) == shard
        })
}

/// How a command runs that needs more than one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Spanning {
    /// It is about all the keys there are: `KEYS`, `DBSIZE`, `FLUSHALL`.
    WholeKeyspace,
    /// `CLUSTER COUNTKEYSINSLOT` and `GETKEYSINSLOT` (#371). They are for the shard that has the slot.
    Slot(SlotScan),
    /// Every key is a matter of its own: `MGET`, `MSET`, `DEL`.
    EachKey,
    /// The keys are read and combined, and the result may be written to one more: `SINTERSTORE`,
    /// `BITOP`, `PFCOUNT`.
    Combine,
    /// `SORT` and `SORT_RO`. The elements can lead to further keys, which the command does not name.
    Sort,
    /// `SMOVE`: a member goes from one set to another.
    MoveMember,
    /// `LMOVE` and `RPOPLPUSH`: an element goes from one list to another. `BLMOVE` and `BRPOPLPUSH` only
    /// get here in a transaction, where they do not block. Anywhere else they are caught earlier.
    MoveElement,
    /// `RENAME`, `RENAMENX` and `COPY`: a key gets the whole value of another.
    HandOver,
    /// `MSETNX` and `MSETEX`: they look at all the keys, and then set all of them or none.
    SetAll,
    /// `LMPOP` and `ZMPOP`: they pop from the first of the keys that exists. So do the blocking pops in a
    /// transaction.
    PopFromFirst,
    /// `SWAPDB`: every shard has a part of each database.
    SwapDatabases,
}

impl Spanning {
    /// How the multi-key command `cmd_upper` runs when its keys are on more than one shard.
    fn of_keys(cmd_upper: &[u8]) -> Option<Self> {
        Some(match cmd_upper {
            b"MGET" | b"MSET" | b"DEL" | b"EXISTS" | b"UNLINK" | b"TOUCH" => Spanning::EachKey,
            b"SINTER" | b"SUNION" | b"SDIFF" | b"SINTERCARD" | b"SINTERSTORE" | b"SUNIONSTORE"
            | b"SDIFFSTORE" | b"ZINTER" | b"ZUNION" | b"ZDIFF" | b"ZINTERCARD" | b"ZINTERSTORE"
            | b"ZUNIONSTORE" | b"ZDIFFSTORE" | b"ZRANGESTORE" | b"BITOP" | b"PFCOUNT"
            | b"PFMERGE" => Spanning::Combine,
            b"SORT" | b"SORT_RO" => Spanning::Sort,
            b"SMOVE" => Spanning::MoveMember,
            b"LMOVE" | b"RPOPLPUSH" | b"BLMOVE" | b"BRPOPLPUSH" => Spanning::MoveElement,
            b"RENAME" | b"RENAMENX" | b"COPY" => Spanning::HandOver,
            b"MSETNX" | b"MSETEX" => Spanning::SetAll,
            b"LMPOP" | b"ZMPOP" | b"BLPOP" | b"BRPOP" | b"BLMPOP" | b"BZPOPMIN" | b"BZPOPMAX"
            | b"BZMPOP" => Spanning::PopFromFirst,
            _ => return None,
        })
    }

    /// Whether other clients have to keep off the keys until `request` is done.
    ///
    /// They have to if it changes something that depends on what it has seen on another shard. If it only
    /// reads, it sees what is there on each shard at some moment, which need not be the same one for all
    /// of them. Who needs that puts it into a `MULTI`.
    fn needs_a_session(self, cmd_upper: &[u8], request: &Request) -> bool {
        match self {
            Spanning::WholeKeyspace | Spanning::Slot(_) | Spanning::EachKey => false,
            Spanning::SwapDatabases => true,
            Spanning::Combine
            | Spanning::Sort
            | Spanning::MoveMember
            | Spanning::MoveElement
            | Spanning::HandOver
            | Spanning::SetAll
            | Spanning::PopFromFirst => {
                locks::keys_of(cmd_upper, request).any(|(_, access)| access == Access::Write)
            }
        }
    }
}

/// Whether a whole-keyspace command is only about the shard it arrives at.
///
/// In shard-owners mode (#526) every shard is a cluster node of its own to the clients, and has exactly
/// the slots of that node (#520). There `DBSIZE` answers for one node, as in Redis Cluster. A cluster
/// tool that asks every node would otherwise count all the keys once per shard.
fn shards_are_nodes(ctx: &ServerContext) -> bool {
    ctx.cluster_mode() == ironcache_config::ClusterMode::ShardOwners
}

/// Add what a command touches, which runs at `place`, to what a session needs from each shard.
pub(crate) fn add_parts(
    parts: &mut BTreeMap<usize, Part>,
    ctx: &ServerContext,
    home: ShardId,
    place: Place,
    cmd_upper: &[u8],
    request: &Request,
) {
    let layout = ctx.layout();
    let room = ironcache_server::room_needed(cmd_upper, request);
    let mut grow = BTreeSet::new();
    for (key, access) in locks::keys_of(cmd_upper, request) {
        let shard = layout.shard_of(key);
        let part = parts.entry(shard).or_default();
        part.locks.add_key(key.clone(), access);
        if room > 0 && access == Access::Write && grow.insert(shard) {
            part.room += room;
        }
    }
    if let Some(access) = locks::whole_shard(cmd_upper, request) {
        let shards = match place {
            Place::Shard(shard) => shard..shard + 1,
            Place::Spanning(_) if !shards_are_nodes(ctx) => 0..home.total,
            Place::Home | Place::Spanning(_) => home.index..home.index + 1,
        };
        for shard in shards {
            parts.entry(shard).or_default().locks.add_whole(access);
        }
    }
}

/// Run `request`, which needs more than one shard and is not part of a transaction, and encode its reply
/// into `out`.
pub(crate) async fn run_by_itself(
    home: HomeShard<'_>,
    conn: &ConnState,
    spanning: Spanning,
    cmd_upper: &[u8],
    request: &Request,
    out: &mut Vec<u8>,
) {
    let refused = if spanning.needs_a_session(cmd_upper, request) {
        let mut parts = BTreeMap::new();
        let place = Place::Spanning(spanning);
        add_parts(&mut parts, home.ctx, home.id, place, cmd_upper, request);
        match Session::open(home.ctx, home.id, home.inbox, parts).await {
            Ok(session) => {
                let inbox = &session.inbox;
                run_spanning(home, inbox, conn, spanning, cmd_upper, request, out).await;
                return session.end(home.ctx, home.inbox, home.id);
            }
            Err(refusal) => refusal,
        }
    } else {
        // What a write does on several shards is done as a whole before the save at the end of the
        // process, or it does not begin. (A session sees to that by itself.)
        let steps = if ironcache_server::is_write(cmd_upper) {
            begin_steps()
        } else {
            Ok(None)
        };
        match steps {
            Ok(_until_it_is_done) => {
                let inbox = home.inbox;
                run_spanning(home, inbox, conn, spanning, cmd_upper, request, out).await;
                return follow_up(home.ctx, inbox, home.id.index, None);
            }
            Err(()) => Refusal::Loading,
        }
    };
    encode_into(out, &Value::error(refused.into_error()), conn.proto);
}

/// Run `request`, which needs more than one shard, and encode its reply into `out`. `inbox` leads to the
/// shards: past the locks of a session if there is one.
///
/// The shards count what it does to their data. Counting the command itself is up to the caller.
pub(crate) async fn run_spanning(
    home: HomeShard<'_>,
    inbox: &Inbox,
    conn: &ConnState,
    spanning: Spanning,
    cmd_upper: &[u8],
    request: &Request,
    out: &mut Vec<u8>,
) {
    // What a command only looks at to know what to write does not count as read, as in Redis.
    let not_reading =
        (inbox.remembers() && ironcache_server::is_write(cmd_upper)).then(|| inbox.not_reading());
    let inbox = not_reading.as_ref().unwrap_or(inbox);
    let shards = Shards {
        ctx: home.ctx,
        home: home.id,
        inbox,
        db: conn.db,
    };
    let reply = match spanning {
        Spanning::WholeKeyspace => {
            return run_whole_keyspace(shards, conn, cmd_upper, request, out).await;
        }
        Spanning::Slot(scan) => look_for_slot(shards, scan).await,
        Spanning::EachKey if cmd_upper == b"MGET" => {
            crate::multikey::get_all(shards, request).await
        }
        Spanning::EachKey => {
            return crate::multikey::fan_out_multikey(
                inbox, home.ctx, cmd_upper, request, conn.db, home.id, out, conn.proto,
            )
            .await;
        }
        Spanning::Combine => crate::spanning_combine::combine(shards, cmd_upper, request).await,
        Spanning::Sort => crate::spanning_sort::sort(shards, cmd_upper, request).await,
        Spanning::MoveMember => crate::spanning_move::move_member(shards, request).await,
        Spanning::MoveElement => {
            crate::spanning_move::move_element(shards, cmd_upper, request).await
        }
        Spanning::HandOver => crate::spanning_move::hand_over(shards, cmd_upper, request).await,
        Spanning::SetAll => crate::multikey::set_all(shards, cmd_upper, request).await,
        Spanning::PopFromFirst => crate::multikey::pop_from_first(shards, cmd_upper, request).await,
        Spanning::SwapDatabases => crate::spanning_move::swap_databases(shards, request).await,
    };
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => {
            // Its keys count as read nevertheless, as in Redis and with a single shard. It may have failed
            // before any shard has seen them.
            if inbox.remembers() {
                let keys = locks::keys_of(cmd_upper, request).map(|(key, _)| key);
                let _ = shards.exist(keys).await;
            }
            Value::error(error)
        }
    };
    encode_into(out, &reply, conn.proto);
}

/// Run a command that is about all the keys there are.
async fn run_whole_keyspace(
    shards: Shards<'_>,
    conn: &ConnState,
    cmd_upper: &[u8],
    request: &Request,
    out: &mut Vec<u8>,
) {
    let Shards {
        ctx,
        home,
        inbox,
        db,
    } = shards;
    let proto = conn.proto;
    let home_only = shards_are_nodes(ctx);
    if cmd_upper == b"SCAN" {
        let shard = home.index;
        let reply = scan_shards(inbox, ctx, request, db, shard, home_only).await;
        encode_into(out, &reply, proto);
    } else if home_only {
        crate::whole_keyspace::run_home_only(inbox, ctx, request, db, out, proto).await;
    } else {
        // RANDOMKEY picks one of the shards' answers with a number from this shard's Env RNG seam
        // (ADR-0003). Nothing else may draw one: that would change what RANDOMKEY, SPOP and random
        // eviction get next, and a replay would no longer match.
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

/// `CLUSTER COUNTKEYSINSLOT` and `GETKEYSINSLOT`: go through the keys of the shard that has the slot, one step after the
/// other. Other clients get their turn in between.
async fn look_for_slot(shards: Shards<'_>, scan: SlotScan) -> Result<Value, ErrorReply> {
    let ctx = shards.ctx;
    let (slot, most) = match scan {
        SlotScan::Count { slot } => (slot, None),
        SlotScan::Get { slot, count } => (slot, Some(count)),
    };
    let shard = ctx.layout().shard_of_slot(slot);
    let copies_begun = replication::copies_begun(ctx);
    // The shard does not ask that itself, as it does for `DBSIZE`, because this one takes no lock.
    if replication::is_incomplete(ctx) {
        return Err(ErrorReply::loading());
    }
    let (mut count, mut keys) = (0, Vec::new());
    let mut cursor = ScanCursor::START;
    while most.is_none_or(|most| keys.len() < most) {
        let left = most.map_or(0, |most| most - keys.len());
        let step = move |here: &mut Here<'_>| {
            cmd_keyspace::look_for_slot(here.store, here.db, here.now, slot, cursor, left)
        };
        let mut found = shards.on_each([(shard, LockSet::default(), step)]).await?;
        let found = found.pop().ok_or_else(shard_unavailable_error)?;
        if copies_begun != replication::copies_begun(ctx) {
            return Err(ErrorReply::loading());
        }
        count += found.count;
        keys.extend(found.keys);
        cursor = found.next;
        if cursor.is_start() {
            break;
        }
        // The shard may be the one of this client, and then nobody else would get a turn.
        tokio::task::yield_now().await;
    }
    Ok(if most.is_some() {
        let keys = keys.into_iter().map(|key| Value::bulk(key.into_vec()));
        Value::Array(Some(keys.collect()))
    } else {
        Value::Integer(count as i64)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{build_inboxes, this_shards_store};
    use crate::test_shard::{NO_CHANGE, on_a_shard, on_two_shards, two_shards};
    use crate::test_support::{REPLICA, link_to_primary, one_of_two};
    use ironcache_protocol::key_slot;
    use ironcache_server::command_spec::{CLIENT_COMMAND_NAMES, KeySpecKind, spec_of};
    use ironcache_store::KvObj;
    use std::future::{Future as _, poll_fn};
    use std::pin::pin;

    /// A command without a kind would run on the connection's shard, and silently miss the keys of the
    /// others.
    #[test]
    fn every_command_with_several_keys_has_a_kind() {
        for name in CLIENT_COMMAND_NAMES {
            let spec = spec_of(name).expect("a command of the table");
            let one_key = matches!(
                spec.key_spec,
                KeySpecKind::NoKeys
                    | KeySpecKind::ShardChannel
                    | KeySpecKind::ShardChannels
                    | KeySpecKind::Arg1
                    | KeySpecKind::Arg2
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

    /// So many keys there are in the slot of `a`, and as many in others.
    const KEYS: usize = 20_000;

    fn fill(ctx: &ServerContext) {
        let store = this_shards_store(ctx);
        let mut store = store.borrow_mut();
        for i in 0..KEYS {
            for name in [format!("{{a}}{i}"), format!("other:{i}")] {
                store.insert_object(0, KvObj::from_bytes(name.as_bytes(), b"1", None));
            }
        }
    }

    /// What a client hears that is connected to the shard with the keys, and how many turns others had until then. They do
    /// something with each of them.
    async fn ask(
        ctx: &ServerContext,
        scan: SlotScan,
        mut others: impl FnMut(usize),
    ) -> (Result<Value, ErrorReply>, usize) {
        let inbox = build_inboxes(1).0;
        let shards = Shards {
            ctx,
            home: ShardId { index: 0, total: 1 },
            inbox: &inbox,
            db: 0,
        };
        let mut looking = pin!(look_for_slot(shards, scan));
        let mut turns = 0;
        let reply = poll_fn(|cx| {
            let reply = looking.as_mut().poll(cx);
            if reply.is_pending() {
                turns += 1;
                others(turns);
            }
            reply
        });
        (reply.await, turns)
    }

    #[test]
    fn others_get_their_turn_while_a_shard_looks_for_the_keys_of_a_slot() {
        let slot = key_slot(b"a");
        on_a_shard(one_of_two(REPLICA), move |ctx| async move {
            fill(&ctx);
            let count = SlotScan::Count { slot };
            let (reply, turns) = ask(&ctx, count, |_| ()).await;
            assert_eq!(reply, Ok(Value::Integer(KEYS as i64)));
            assert_eq!(turns, 9);
            for (wanted, found, most_turns) in [
                (0, 0, 0),
                (5, 5, 1),
                (KEYS - 1, KEYS - 1, 9),
                (usize::MAX, KEYS, 9),
            ] {
                let get = SlotScan::Get {
                    slot,
                    count: wanted,
                };
                let (reply, turns) = ask(&ctx, get, |_| ()).await;
                assert!(turns <= most_turns, "{turns} for {wanted}");
                let Ok(Value::Array(Some(keys))) = reply else {
                    panic!("{reply:?}");
                };
                assert_eq!(keys.len(), found);
                let keys = keys.into_iter().map(|key| match key {
                    Value::BulkString(Some(key)) if key_slot(&key) == slot => key,
                    other => panic!("{other:?}"),
                });
                assert_eq!(keys.collect::<BTreeSet<_>>().len(), found);
            }

            // This node begins to copy its primary meanwhile. Until it has everything, nobody knows what keys there are.
            let mut link = None;
            let begin = |turn| {
                if turn == 3 {
                    link.insert(link_to_primary(&ctx)).begin();
                }
            };
            let loading = Err(ErrorReply::loading());
            assert_eq!(ask(&ctx, count, begin).await, (loading.clone(), 3));
            assert_eq!(ask(&ctx, count, |_| ()).await, (loading, 0));
        });
    }

    #[test]
    fn another_shard_is_asked_for_one_step_at_a_time() {
        on_a_shard(two_shards(), |ctx| async move {
            fill(&ctx);
            let slot = key_slot(b"a");
            let count = async |shards: Shards<'_>, _: &Request| {
                look_for_slot(shards, SlotScan::Count { slot }).await
            };
            let (reply, asked) = on_two_shards(&ctx, "PING", NO_CHANGE, count).await;
            assert_eq!(reply, Ok(Value::Integer(KEYS as i64)));
            assert_eq!(asked.len(), 10);
        });
    }
}

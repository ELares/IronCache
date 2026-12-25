// SPDX-License-Identifier: MIT OR Apache-2.0
//! Blocking commands from the side of the connection (BLOCKING_COMMANDS.md): what they do at once
//! ([`begin_blocking`]), and how the connection waits if that is not enough ([`Parked`]).
//!
//! For an element of a list or a sorted set a client waits at the shards that have its keys, see
//! [`crate::blocking`].

use super::serve_wait::{ClientSide, End, Event};
use super::{HomeShard, Place, add_parts};
use crate::blocking::{Outcome, Tried, Wait, Waiting, line_up, try_now};
use crate::coordinator::{self, ShardWork, shard_unavailable_error};
use crate::locks::LockSet;
use crate::session::{Refusal, Session};
use crate::shards::{Here, Shards};
use ironcache_env::{Clock, Monotonic};
use ironcache_observe::clients::Unblock;
use ironcache_protocol::ErrorReply;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_runtime::{Runtime, TokioRuntime};
use ironcache_server::{
    BlockOp, BlockSpec, ConnState, Request, Value, in_sync_replica_count, owner_shard, parse_block,
    parse_wait,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

/// What a blocking command has come to so far.
pub(crate) enum First {
    Reply(Value),
    /// The connection has to wait for the reply.
    Waits(BlockPark),
}

/// What a connection waits for.
pub(crate) enum BlockPark {
    /// `WAIT`: as many replicas as that have to have all the data.
    Replicas {
        enough: i64,
        until: Option<Monotonic>,
    },
    /// `BLPOP` and its relatives: there has to be something in one of the keys.
    Element(Waiting),
}

impl BlockPark {
    /// Do not wait. Returns what to reply, or `None` if the connection has to be closed.
    pub(crate) async fn give_up(self, home: HomeShard<'_>) -> Option<Value> {
        match self {
            BlockPark::Replicas { .. } => Some(Value::Integer(in_sync_replica_count(home.ctx))),
            BlockPark::Element(waiting) => {
                let outcome = waiting.stop(home.id, home.inbox).await;
                it_is_over(home);
                outcome.unwrap_or_else(Outcome::nothing).into_reply()
            }
        }
    }
}

/// A client of this shard does not wait any longer. Others may have been held up behind it.
fn it_is_over(home: HomeShard<'_>) {
    coordinator::follow_up(home.ctx, home.inbox, home.id.index, None);
}

/// Run a blocking command up to the point where it has to wait. `place` is where its keys are.
pub(crate) async fn begin_blocking(
    home: HomeShard<'_>,
    conn: &ConnState,
    place: Place,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<First, ErrorReply> {
    if cmd_upper == b"WAIT" {
        let (enough, timeout_ms) = parse_wait(request)?;
        let in_sync = in_sync_replica_count(home.ctx);
        return Ok(if in_sync >= enough {
            First::Reply(Value::Integer(in_sync))
        } else {
            let until = from_now(home, timeout_ms);
            First::Waits(BlockPark::Replicas { enough, until })
        });
    }
    let spec = parse_block(cmd_upper, request)?;
    let until = from_now(home, spec.timeout_ms);
    match place {
        Place::Home => begin_here(home, conn, &spec, request, until).await,
        Place::Shard(shard) => begin_on(home, shard, conn, spec, request, until).await,
        Place::Spanning(_) => {
            begin_on_several(home, place, conn, &spec, cmd_upper, request, until).await
        }
    }
}

fn from_now(home: HomeShard<'_>, timeout_ms: Option<u64>) -> Option<Monotonic> {
    let now = home.env.borrow().now();
    timeout_ms.map(|ms| now.saturating_add(Duration::from_millis(ms)))
}

/// All the keys are on the shard of the connection.
async fn begin_here(
    home: HomeShard<'_>,
    conn: &ConnState,
    spec: &BlockSpec,
    request: &Request,
    until: Option<Monotonic>,
) -> Result<First, ErrorReply> {
    let turn = home.inbox.turn(request).await?;
    let pop = || try_now(home.ctx, conn.db, request, spec);
    let first = home.inbox.on_behalf(pop).map(|popped| {
        popped.map_or_else(
            || {
                let (mut waiting, client) = Waiting::new(conn, request, until);
                waiting.is_in_line(home.id.index, line_up(home.id, conn.db, spec, client));
                First::Waits(BlockPark::Element(waiting))
            },
            First::Reply,
        )
    });
    // A move has filled another list.
    coordinator::follow_up(home.ctx, home.inbox, home.id.index, turn.as_ref());
    drop(turn);
    first
}

/// All the keys are on `shard`, which is another one.
async fn begin_on(
    home: HomeShard<'_>,
    shard: usize,
    conn: &ConnState,
    spec: BlockSpec,
    request: &Request,
    until: Option<Monotonic>,
) -> Result<First, ErrorReply> {
    let (mut waiting, client) = Waiting::new(conn, request, until);
    let (reply, tried) = oneshot::channel();
    let wait = Wait {
        db: conn.db,
        spec,
        client,
        reply,
    };
    home.state_rc.borrow().counters.on_hop_sent();
    // If the shard is gone, so is the sending end of the reply.
    let wait = ShardWork::Wait(Box::new(wait));
    let _ = home.inbox.send(shard, wait).await;
    match tried
        .await
        .unwrap_or_else(|_| Err(shard_unavailable_error()))?
    {
        Tried::Reply(popped) => Ok(First::Reply(popped)),
        Tried::InLine(place) => {
            waiting.is_in_line(shard, place);
            Ok(First::Waits(BlockPark::Element(waiting)))
        }
    }
}

/// The keys are on several shards. This runs like a transaction with one command. If there is nothing to
/// take, the client gets in line on all the shards before anybody else can bring something.
async fn begin_on_several(
    home: HomeShard<'_>,
    place: Place,
    conn: &ConnState,
    spec: &BlockSpec,
    cmd_upper: &[u8],
    request: &Request,
    until: Option<Monotonic>,
) -> Result<First, ErrorReply> {
    let HomeShard { ctx, id, inbox, .. } = home;
    let mut parts = BTreeMap::new();
    add_parts(&mut parts, ctx, id, place, cmd_upper, request);
    // What it only looks at does not count as read.
    let session = Session::open(ctx, id, &inbox.not_reading(), parts)
        .await
        .map_err(Refusal::into_error)?;
    let shards = Shards {
        ctx,
        home: id,
        inbox: &session.inbox,
        db: conn.db,
    };
    let popped = match spec.op {
        BlockOp::Move { .. } => {
            crate::spanning_move::move_element(shards, cmd_upper, request).await
        }
        _ => crate::multikey::pop_from_first(shards, cmd_upper, request).await,
    };
    let first = match popped {
        Ok(Value::Null | Value::Array(None)) => {
            let waiting = line_up_on_each(shards, conn, spec, request, until).await;
            waiting.map(|waiting| First::Waits(BlockPark::Element(waiting)))
        }
        popped => popped.map(First::Reply),
    };
    session.end(ctx, inbox, id);
    first
}

/// Get in line on every shard that has a key to wait for.
async fn line_up_on_each(
    shards: Shards<'_>,
    conn: &ConnState,
    spec: &BlockSpec,
    request: &Request,
    until: Option<Monotonic>,
) -> Result<Waiting, ErrorReply> {
    let (mut waiting, client) = Waiting::new(conn, request, until);
    let (db, total) = (shards.db, shards.home.total);
    let keys = spec.wait_keys().iter();
    let at: BTreeSet<usize> = keys.map(|key| owner_shard(key, total)).collect();
    let work = at.iter().map(|&index| {
        let (spec, client) = (spec.clone(), Arc::clone(&client));
        let work = move |_: &mut Here<'_>| line_up(ShardId { index, total }, db, &spec, client);
        (index, LockSet::default(), work)
    });
    let places = shards.on_each(work).await?;
    for (&shard, place) in at.iter().zip(places) {
        waiting.is_in_line(shard, place);
    }
    Ok(waiting)
}

/// How often `WAIT` looks how many replicas have got everything. Nobody tells it when one has.
const LOOK_AT_REPLICAS_EVERY: Duration = Duration::from_millis(50);

/// A connection whose client waits in a blocking command.
pub(crate) struct Parked<'a> {
    pub(crate) home: HomeShard<'a>,
    pub(crate) side: ClientSide<'a>,
}

impl Parked<'_> {
    /// Wait for the reply. `None` if the connection has to be closed.
    pub(crate) async fn wait(self, park: BlockPark) -> Option<Value> {
        match park {
            BlockPark::Replicas { enough, until } => self.for_replicas(enough, until).await,
            BlockPark::Element(waiting) => self.for_element(waiting).await,
        }
    }

    async fn for_element(mut self, mut waiting: Waiting) -> Option<Value> {
        let home = self.home;
        let HomeShard { id, inbox, env, .. } = home;
        let until = waiting.until;
        let mut time_is_up = std::pin::pin!(async move {
            let Some(until) = until else {
                return std::future::pending().await;
            };
            let left = until.saturating_duration_since(env.borrow().now());
            TokioRuntime::new().timer(left).await;
        });
        // An answer always counts, also if the connection has to be closed: the element is out of its list.
        // And the places are given up before the reply is sent, which can take its time.
        let outcome = loop {
            // They are looked at in this order. A client that sends without a pause must not keep us from
            // looking at the others.
            let event = tokio::select! {
                biased;
                outcome = waiting.answer() => {
                    waiting.leave_others(id, inbox).await;
                    break outcome;
                }
                () = &mut time_is_up => Event::End(End::Unblocked(Unblock::TimeOut)),
                event = self.side.event() => event,
            };
            let Some(end) = self.side.is_the_end(event).await else {
                continue;
            };
            let outcome = waiting.stop(id, inbox).await;
            break outcome.unwrap_or_else(|| match end {
                End::Close => Outcome::Disconnect,
                End::Unblocked(Unblock::TimeOut) => Outcome::nothing(),
                End::Unblocked(Unblock::Fail) => Outcome::Reply(unblocked()),
            });
        };
        it_is_over(home);
        outcome.into_reply()
    }

    async fn for_replicas(mut self, enough: i64, until: Option<Monotonic>) -> Option<Value> {
        let rt = TokioRuntime::new();
        loop {
            let in_sync = in_sync_replica_count(self.home.ctx);
            let now = self.home.env.borrow().now();
            let left = until.map_or(LOOK_AT_REPLICAS_EVERY, |until| {
                until.saturating_duration_since(now)
            });
            if in_sync >= enough || left.is_zero() {
                return Some(Value::Integer(in_sync));
            }
            let event = tokio::select! {
                () = rt.timer(left.min(LOOK_AT_REPLICAS_EVERY)) => Event::Nudge,
                event = self.side.event() => event,
            };
            match self.side.is_the_end(event).await {
                None => {}
                Some(End::Close) => return None,
                Some(End::Unblocked(Unblock::TimeOut)) => return Some(Value::Integer(in_sync)),
                Some(End::Unblocked(Unblock::Fail)) => return Some(unblocked()),
            }
        }
    }
}

/// What a client gets instead of what it has waited for (`CLIENT UNBLOCK <id> ERROR`).
fn unblocked() -> Value {
    Value::error(ErrorReply::unblocked_by_client())
}

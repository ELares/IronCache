// SPDX-License-Identifier: MIT OR Apache-2.0
//! Blocking commands from the side of the connection (BLOCKING_COMMANDS.md): what they do at once
//! ([`begin_blocking`]), and how the connection waits if that is not enough ([`Parked`]).
//!
//! For an element of a list or a sorted set a client waits at the shards that have its keys, see
//! [`crate::blocking`].

use super::serve_wait::{ClientSide, End, Event};
use super::{HomeShard, Place, add_parts};
use crate::blocking::{Outcome, Tried, Wait, Waiting, line_up, try_now};
use crate::connection::Connection;
use crate::coordinator::{self, ShardWork, shard_unavailable_error};
use crate::locks::LockSet;
use crate::session::{Refusal, Session};
use crate::shards::{Here, Shards};
use ironcache_env::{Clock, Monotonic};
use ironcache_observe::clients::Unblock;
use ironcache_protocol::ErrorReply;
use ironcache_repl::status::{Replication, Waiter};
use ironcache_runtime::{Runtime, TokioRuntime};
use ironcache_server::{
    BlockOp, BlockSpec, ConnState, Request, ServerContext, Value, parse_block, parse_wait,
    replicas_up_to_date,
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
    /// `WAIT`: as many replicas as that have to have all the data. This node has to keep the `role` for so long in which
    /// it has written what the client is asking about.
    Replicas {
        enough: i64,
        role: Option<u64>,
        until: Option<Monotonic>,
    },
    /// `BLPOP` and its relatives: there has to be something in one of the keys.
    Element(Waiting),
}

impl BlockPark {
    /// Do not wait after all: the connection has to be closed.
    pub(crate) async fn give_up(self, home: HomeShard<'_>) {
        if let BlockPark::Element(waiting) = self {
            // Nobody can be told any more what it may have got by now.
            let _ = waiting.stop(home.id, home.inbox).await;
            it_is_over(home);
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
        let ctx = home.ctx;
        let (enough, timeout_ms) = parse_wait(request, ctx.is_replica())?;
        let role = conn.last_wrote_as.or_else(|| ctx.role_number());
        let count = have_it(ctx, role, replicas_up_to_date(ctx))?;
        return Ok(if count >= enough {
            First::Reply(Value::Integer(count))
        } else {
            let until = from_now(home, timeout_ms);
            First::Waits(BlockPark::Replicas {
                enough,
                role,
                until,
            })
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

/// For a client that this node has written something for when it had this `role`: so many replicas have that. If it was a
/// replica since, the cluster has gone on with what another node had, and nobody knows whether that was among it.
fn have_it(ctx: &ServerContext, role: Option<u64>, count: i64) -> Result<i64, ErrorReply> {
    // This number only goes up. If it is still the same now, it was so when the replicas were counted.
    if ctx.role_number() == role {
        Ok(count)
    } else {
        Err(ErrorReply::unblocked_by_new_role())
    }
}

fn from_now(home: HomeShard<'_>, timeout_ms: Option<u64>) -> Option<Monotonic> {
    let now = home.env.borrow().now();
    timeout_ms.map(|ms| now.saturating_add(Duration::from_millis(ms)))
}

/// Is over at this time. Without one it never is.
async fn time_is_up(home: HomeShard<'_>, until: Option<Monotonic>) {
    let Some(until) = until else {
        return std::future::pending().await;
    };
    let left = until.saturating_duration_since(home.env.borrow().now());
    TokioRuntime::new().timer(left).await;
}

/// All the keys are on the shard of the connection.
async fn begin_here(
    home: HomeShard<'_>,
    conn: &ConnState,
    spec: &BlockSpec,
    request: &Request,
    until: Option<Monotonic>,
) -> Result<First, ErrorReply> {
    let turn = home.inbox.turn(home.ctx, request).await?;
    let pop = || try_now(home.ctx, conn.db, request, spec);
    let first = home.inbox.on_behalf(pop).map(|popped| {
        popped.map_or_else(
            || {
                let (mut waiting, client) = Waiting::new(conn, request, until);
                let here = home.id.index;
                let place = line_up(home.ctx.layout(), here, conn.db, spec, client);
                waiting.is_in_line(here, place);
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
    let (db, layout) = (shards.db, shards.ctx.layout());
    let keys = spec.wait_keys().iter();
    let at: BTreeSet<usize> = keys.map(|key| layout.shard_of(key)).collect();
    let work = at.iter().map(|&shard| {
        let (spec, client) = (spec.clone(), Arc::clone(&client));
        let work = move |_: &mut Here<'_>| line_up(layout, shard, db, &spec, client);
        (shard, LockSet::default(), work)
    });
    let places = shards.on_each(work).await?;
    for (&shard, place) in at.iter().zip(places) {
        waiting.is_in_line(shard, place);
    }
    Ok(waiting)
}

/// A connection whose client waits in a blocking command.
pub(crate) struct Parked<'a, C> {
    pub(crate) home: HomeShard<'a>,
    pub(crate) side: ClientSide<'a, C>,
}

impl<C: Connection> Parked<'_, C> {
    /// Wait for the reply. `None` if the connection has to be closed.
    pub(crate) async fn wait(self, park: BlockPark) -> Option<Value> {
        match park {
            BlockPark::Replicas {
                enough,
                role,
                until,
            } => {
                let reply = self.for_replicas(enough, role, until).await?;
                Some(reply.map_or_else(Value::error, Value::Integer))
            }
            BlockPark::Element(waiting) => self.for_element(waiting).await,
        }
    }

    async fn for_element(mut self, mut waiting: Waiting) -> Option<Value> {
        let home = self.home;
        let HomeShard { id, inbox, .. } = home;
        let mut time_is_up = std::pin::pin!(time_is_up(home, waiting.until));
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
                End::Unblocked(Unblock::Fail) => {
                    Outcome::Reply(Value::error(ErrorReply::unblocked_by_client()))
                }
            });
        };
        it_is_over(home);
        outcome.into_reply()
    }

    async fn for_replicas(
        mut self,
        enough: i64,
        role: Option<u64>,
        until: Option<Monotonic>,
    ) -> Option<Result<i64, ErrorReply>> {
        let home = self.home;
        // Without replication there will never be a replica. But the client has said how long it wants to wait.
        let waiter = home.ctx.replication.as_deref();
        let waiter = waiter.map(Replication::wait_for_acks);
        let up_to_date = || {
            let count = waiter.as_ref().map_or(0, |waiter| waiter.count() as i64);
            have_it(home.ctx, role, count)
        };
        let mut time_is_up = std::pin::pin!(time_is_up(home, until));
        loop {
            // What comes after this is not missed.
            let news = waiter.as_ref().map(Waiter::news);
            let count = up_to_date();
            if count.as_ref().map_or(true, |&count| count >= enough) {
                return Some(count);
            }
            let news = async {
                match news {
                    Some(news) => news.await,
                    None => std::future::pending().await,
                }
            };
            let event = tokio::select! {
                biased;
                () = &mut time_is_up => Event::End(End::Unblocked(Unblock::TimeOut)),
                () = news => Event::Nudge,
                event = self.side.event() => event,
            };
            match self.side.is_the_end(event).await {
                None => {}
                Some(End::Close) => return None,
                Some(End::Unblocked(Unblock::TimeOut)) => return Some(up_to_date()),
                Some(End::Unblocked(Unblock::Fail)) => {
                    return Some(Err(ErrorReply::unblocked_by_client()));
                }
            }
        }
    }
}

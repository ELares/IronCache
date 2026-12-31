// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions (TRANSACTIONS.md): which commands may be queued in a `MULTI`, `WATCH` for keys of other
//! shards, and `EXEC`.
//!
//! `EXEC` runs a transaction in one of three ways, the cheapest one that is enough:
//!
//! - Everything it touches is on the client's own shard. The commands run there one after the other,
//!   with nothing in between ([`HomeShard::run_at_home`]).
//! - Everything is on ONE other shard. That shard gets all of it in one message, and does the same
//!   ([`HomeShard::run_on_one_shard`]).
//! - Everything else runs in a [`Session`], which holds locks on the keys for as long as it takes
//!   ([`HomeShard::run_in_session`]).
//!
//! In each of them the replies are kept within an [`Allowance`], until all commands have run. Then
//! [`answer_exec`] begins to hand them out.

use super::{
    PORTION, Place, ShardState, ShardStoreImpl, Spanning, add_parts, ascii_upper, comes_too_late,
    dispatch_at_home, encode_into, handle_acl_command, handle_publish, handle_pubsub,
    info_reply_includes_keyspace, is_cluster_change, is_queued, is_subscribe_command,
    node_keyspace, record_transaction, redirect_elsewhere, run_spanning, tell_shards,
    write_guardrail,
};
use crate::coordinator::{self, Inbox, ShardWork, Transacted, shard_unavailable_error};
use crate::keyspace_events;
use crate::locks::{self, Access, LockSet};
use crate::session::{Part, Refusal, Session};
use crate::shards::Shards;
use bytes::Bytes;
use ironcache_env::{Clock, Monotonic, SystemEnv};
use ironcache_protocol::{ErrorCode, ErrorReply};
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::cmd_util::UpperToken;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{
    Allowance, ConnState, ICPUBLISH, ICSPUBLISH, Ran, Request, Rest, Value, acl_resolve_if_stale,
    exec_denies, is_blocking_pop, refuse, route,
};
use ironcache_storage::{Watch, WatchEntry};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::oneshot;

/// The shard that a client's connection lives on, with everything its commands may need there.
#[derive(Clone, Copy)]
pub(crate) struct HomeShard<'a> {
    pub(crate) ctx: &'a ServerContext,
    pub(crate) id: ShardId,
    pub(crate) inbox: &'a Inbox,
    pub(crate) env: &'a Rc<RefCell<SystemEnv>>,
    pub(crate) store_rc: &'a Rc<RefCell<ShardStoreImpl>>,
    pub(crate) state_rc: &'a Rc<RefCell<ShardState>>,
    pub(crate) persist: Option<&'a Arc<crate::persist::PersistState>>,
}

/// Handle a command that arrives inside a `MULTI`: queue it, or run it if it is `EXEC` or one of the few
/// others that are not queued. Returns whether to close the connection.
pub(crate) async fn route_in_multi(
    home: HomeShard<'_>,
    conn: &mut ConnState,
    cmd_upper: &[u8],
    class: route::CommandClass,
    place: Place,
    request: &Request,
    out: &mut Vec<u8>,
) -> bool {
    if cmd_upper == b"EXEC" {
        return home.exec(conn, request, out).await;
    }
    // What would refuse the command outside of a transaction refuses it here too, and dooms the
    // transaction: EXEC will not run a part of it.
    let has_to_wait = match cmd_upper {
        b"SAVE" | b"SHUTDOWN" => true,
        // Until the other nodes have agreed, or a slot has arrived. Until then nobody could get at the keys of the
        // transaction, and some of these commands wait for somebody who has to. (Redis queues them: there they only change
        // what this node believes.)
        b"CLUSTER" => home.ctx.raft.is_some() && is_cluster_change(request),
        _ => false,
    };
    let refused = if has_to_wait {
        Some(ErrorReply::not_in_a_transaction())
    } else if is_subscribe_command(cmd_upper) {
        // A DOCUMENTED DIVERGENCE from Redis (SERVER_PUSH.md #20), which queues them and runs them at
        // EXEC. The confirmations are pushes of their own, not a reply, so they have no place among the
        // replies of an EXEC here. The other pub/sub commands (PUBLISH, SPUBLISH, PUBSUB) do have a
        // reply, and are queued like anything else.
        let name = String::from_utf8_lossy(cmd_upper);
        Some(ErrorReply::not_allowed_in_transactions(&name))
    } else if let Some(error) =
        redirect_elsewhere(home, conn, class, cmd_upper, request, conn.txn_asking).await
    {
        Some(error)
    } else {
        write_guardrail(home.ctx, class, cmd_upper, request)
    };
    if let Some(error) = refused {
        let reply = refuse(conn, &mut *home.store_rc.borrow_mut(), cmd_upper, error);
        encode_into(out, &reply, conn.proto);
        return false;
    }
    let before = out.len();
    let close = home.dispatch(conn, cmd_upper, request, out);
    if is_queued(conn, &out[before..]) && home.is_not_enough_for(cmd_upper, place, request) {
        conn.txn_leaves_home = true;
    }
    close
}

/// End the watches of `conn`. This shard forgets them right away. For the other shards,
/// [`release_watches`] has to follow.
pub(crate) fn end_watches(store_rc: &RefCell<ShardStoreImpl>, conn: &mut ConnState) {
    if !conn.watch.is_empty() {
        store_rc.borrow_mut().unwatch(&conn.watch);
    }
    conn.clear_watch();
}

/// Tell the other shards about the watches of `conn` that are over.
pub(crate) async fn release_watches(inbox: &Inbox, conn: &mut ConnState) {
    let mut over: BTreeMap<usize, Vec<WatchEntry>> = BTreeMap::new();
    for (shard, entry) in std::mem::take(&mut conn.unwatch_elsewhere) {
        over.entry(shard).or_default().push(entry);
    }
    for (shard, entries) in over {
        // If the shard is gone, so are its watches.
        let _ = inbox[shard].send(ShardWork::Unwatch(entries)).await;
    }
}

/// `WATCH`, for `keys` that are not all on this shard: the shard of a key is the one to notice when it
/// changes.
pub(crate) async fn watch_across_shards(
    ctx: &ServerContext,
    home: ShardId,
    inbox: &Inbox,
    conn: &mut ConnState,
    keys: &[Bytes],
) -> Value {
    let (db, layout) = (conn.db, ctx.layout());
    let mut by_shard: BTreeMap<usize, Vec<Bytes>> = BTreeMap::new();
    for key in conn.new_to_watch(keys) {
        let owner = layout.shard_of(&key);
        by_shard.entry(owner).or_default().push(key);
    }
    let here = by_shard.remove(&home.index).unwrap_or_default();
    let mut asked = Vec::with_capacity(by_shard.len());
    for (shard, keys) in by_shard {
        let (reply, entries) = oneshot::channel();
        // If the shard is gone, so is the sending end of the reply.
        let _ = inbox[shard]
            .send(ShardWork::Watch { db, keys, reply })
            .await;
        asked.push((shard, entries));
    }
    let mut locks = LockSet::default();
    for key in &here {
        locks.add_key(key.clone(), Access::Read);
    }
    let turn = locks::turn(locks).await;
    conn.watch.extend(coordinator::watch_here(ctx, db, &here));
    drop(turn);
    let mut reply = Value::ok();
    for (shard, entries) in asked {
        match entries.await {
            Ok(entries) => conn
                .watch_elsewhere
                .extend(entries.into_iter().map(|entry| (shard, entry))),
            Err(_) => reply = Value::error(shard_unavailable_error()),
        }
    }
    reply
}

/// Why `EXEC` does not run a transaction that has no error of its own.
enum Refused {
    /// Another node of the cluster has one of the keys now, or may have it. The client gets the same reply as for a
    /// single command.
    Elsewhere(ErrorReply),
    /// This server does not take such commands at the moment.
    Because(ErrorReply),
    /// A key that the client watches has changed.
    Changed,
}

impl From<Refusal> for Refused {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Changed => Refused::Changed,
            Refusal::Elsewhere(_) | Refusal::Uncertain => Refused::Elsewhere(refusal.into_error()),
            refusal => Refused::Because(refusal.into_error()),
        }
    }
}

/// A command of a transaction that is about to run.
struct Queued {
    cmd_upper: UpperToken,
    request: Request,
    place: Place,
}

impl Queued {
    /// The one shard that can run this command without knowing anything about the connection.
    fn shard(&self, home: ShardId) -> Option<usize> {
        match self.place {
            Place::Shard(shard) => Some(shard),
            Place::Home if is_about_keys(&self.cmd_upper, &self.request) => Some(home.index),
            Place::Home | Place::Spanning(_) => None,
        }
    }
}

/// Whether a shard can run the command for a connection of another one.
fn is_about_keys(cmd_upper: &[u8], request: &Request) -> bool {
    let can_have_keys = matches!(
        route::classify(cmd_upper),
        route::CommandClass::KeyedSingle | route::CommandClass::KeyedMulti
    ) || is_blocking_pop(cmd_upper);
    // `MEMORY USAGE` has one, `MEMORY STATS` does not.
    can_have_keys
        && !matches!(
            route::command_keys(cmd_upper, request),
            route::KeySpec::None
        )
}

/// The commands that wait to be sent to their shards, and their places in the transaction.
#[derive(Default)]
struct Collected {
    commands: Vec<(usize, Request)>,
    places: Vec<usize>,
}

/// Answer an `EXEC` with `reply`. If that has the replies to the commands of a transaction ([`Allowance::reply_to_exec`]),
/// only as many of them go into `out` as make a [`PORTION`]. The others stay with the connection ([`Rest`]).
pub(crate) fn answer_exec(conn: &mut ConnState, reply: Value, out: &mut Vec<u8>) {
    let Value::Array(Some(replies)) = reply else {
        return encode_into(out, &reply, conn.proto);
    };
    conn.rest = Rest::begin(replies, out);
    conn.rest.put_next(out, PORTION);
}

impl HomeShard<'_> {
    /// Run `request` as a command of `conn` on this shard.
    fn dispatch(
        self,
        conn: &mut ConnState,
        cmd_upper: &[u8],
        request: &Request,
        out: &mut Vec<u8>,
    ) -> bool {
        dispatch_at_home(
            self.ctx,
            conn,
            self.env,
            self.store_rc,
            self.state_rc,
            request,
            cmd_upper,
            None,
            out,
        )
    }

    /// Whether a queued command needs more than this shard's store and its connection.
    fn is_not_enough_for(self, cmd_upper: &[u8], place: Place, request: &Request) -> bool {
        match place {
            Place::Home => match cmd_upper {
                // For these see `run_here`; and the replies before a HELLO are written in another way
                // than those after it.
                b"PUBLISH" | b"SPUBLISH" | b"PUBSUB" | b"ACL" | b"HELLO" => true,
                b"CLUSTER" => self.ctx.raft.is_some(),
                b"INFO" => self.id.total > 1 && info_reply_includes_keyspace(request),
                _ => false,
            },
            Place::Spanning(Spanning::WholeKeyspace) => self.id.total > 1,
            Place::Shard(_) | Place::Spanning(_) => true,
        }
    }

    /// `EXEC`. Returns whether to close the connection.
    async fn exec(self, conn: &mut ConnState, request: &Request, out: &mut Vec<u8>) -> bool {
        if conn.dirty_exec {
            // This only says so.
            return self.dispatch(conn, b"EXEC", request, out);
        }
        let writes = self.queued_writes(conn);
        let done = self.run(conn, request, out).await;
        record_transaction(self, conn);
        match done {
            Ok(()) => {
                if let Some(persist) = self.persist {
                    (0..writes).for_each(|_| persist.note_write());
                    if std::mem::take(&mut conn.save_wanted) {
                        persist.stats.schedule_save(true);
                    }
                }
                conn.should_close
            }
            Err(refused) => {
                let reply = match refused {
                    Refused::Elsewhere(error) => Value::error(error),
                    Refused::Because(error) => Value::error(ErrorReply::exec_abort_because(&error)),
                    Refused::Changed => Value::Array(None),
                };
                conn.clear_txn();
                end_watches(self.store_rc, conn);
                encode_into(out, &reply, conn.proto);
                false
            }
        }
    }

    /// How many writes there are for the save policy to count.
    fn queued_writes(self, conn: &ConnState) -> usize {
        if self.persist.is_none() {
            return 0;
        }
        let queued = conn.queued.iter();
        queued
            .filter(|request| ironcache_server::is_write(&ascii_upper(request.command())))
            .count()
    }

    async fn run(
        self,
        conn: &mut ConnState,
        request: &Request,
        out: &mut Vec<u8>,
    ) -> Result<(), Refused> {
        if let Some(refused) = self.refuses(conn).await {
            return Err(refused);
        }
        if !conn.txn_leaves_home && conn.watch_elsewhere.is_empty() {
            return self.run_at_home(conn, request, out).await;
        }
        let queued = std::mem::take(&mut conn.queued).into_iter();
        let queued: Vec<Queued> = queued
            .map(|request| {
                let cmd_upper = ascii_upper(request.command());
                let class = route::classify(&cmd_upper);
                Queued {
                    place: Place::of(self.ctx, self.id, class, &cmd_upper, &request),
                    cmd_upper,
                    request,
                }
            })
            .collect();
        // The transaction is over for the connection: from here on its commands run.
        conn.clear_txn();
        if let Some(shard) = only_shard(conn, &queued) {
            self.run_on_one_shard(conn, shard, queued, out).await?;
        } else {
            self.run_in_session(conn, queued, out).await?;
        }
        Ok(())
    }

    /// Check once more what may have changed since the commands were queued.
    async fn refuses(self, conn: &ConnState) -> Option<Refused> {
        let guarded = self.ctx.boot.min_replicas_to_write > 0;
        let mut too_few_replicas = None;
        let has_to_look = self.ctx.cluster.is_some() || guarded;
        let queued: &[Request] = if has_to_look { &conn.queued } else { &[] };
        for request in queued {
            let cmd_upper = ascii_upper(request.command());
            let class = route::classify(&cmd_upper);
            if let Some(error) =
                redirect_elsewhere(self, conn, class, &cmd_upper, request, conn.txn_asking).await
            {
                // On a replica, a command that changes everything is no reason to go to another node.
                return Some(if error.code() == ErrorCode::ReadOnly {
                    Refused::Because(error)
                } else {
                    Refused::Elsewhere(error)
                });
            }
            if guarded && too_few_replicas.is_none() {
                too_few_replicas = write_guardrail(self.ctx, class, &cmd_upper, request);
            }
        }
        if comes_too_late(conn, b"EXEC") {
            return Some(Refused::Because(ErrorReply::loading()));
        }
        too_few_replicas.map(Refused::Because)
    }

    /// Everything is on this shard. The commands run in one go, so they need no locks. They only have to
    /// wait for the transactions that do.
    async fn run_at_home(
        self,
        conn: &mut ConnState,
        request: &Request,
        out: &mut Vec<u8>,
    ) -> Result<(), Refused> {
        let touches = || {
            let mut set = LockSet::of_all(&conn.queued);
            set.add_watched(&conn.watch);
            set
        };
        let turn = coordinator::turn(self.ctx, touches).await?;
        // The store can only tell what has happened to them here.
        if coordinator::has_moved(self.ctx, &conn.watch) {
            return Err(Refused::Changed);
        }
        self.dispatch(conn, b"EXEC", request, out);
        coordinator::follow_up(self.ctx, self.inbox, self.id.index, turn.as_ref());
        drop(turn);
        Ok(())
    }

    /// Everything is on `shard`, which is not this one. It checks the watched keys as well.
    async fn run_on_one_shard(
        self,
        conn: &mut ConnState,
        shard: usize,
        queued: Vec<Queued>,
        out: &mut Vec<u8>,
    ) -> Result<(), Refused> {
        let user_is_gone = !acl_resolve_if_stale(self.ctx, conn);
        let allowance = Arc::new(Allowance::of(self.ctx));
        let mut commands = Vec::with_capacity(queued.len());
        let mut denied = Vec::with_capacity(queued.len());
        for Queued {
            cmd_upper, request, ..
        } in queued
        {
            let error = exec_denies(conn, user_is_gone, &cmd_upper, &request);
            denied.push(if let Some(error) = error {
                Some(self.has_run(conn, request, Value::error(error), None, &allowance))
            } else {
                commands.push(request);
                None
            });
        }
        let watched = conn.watch_elsewhere.iter();
        let (reply, transacted) = oneshot::channel();
        let work = ShardWork::Transaction {
            watched: watched.map(|(_, entry)| entry.clone()).collect(),
            db: conn.db,
            commands,
            kept: Some((Arc::clone(&allowance), conn.proto)),
            reply,
        };
        // If the shard is gone, so is the sending end of the reply.
        let _ = self.inbox.send(shard, work).await;
        let done = transacted.await.unwrap_or(Err(Refusal::Unavailable));
        let Transacted { replies, ran } = done?;
        let mut done = replies.into_iter().zip(ran);
        end_watches(self.store_rc, conn);
        let all = denied.into_iter();
        let all = all.filter_map(|denied| denied.or_else(|| done.next()));
        let (replies, ran) = all.unzip();
        conn.ran = ran;
        let reply = allowance.reply_to_exec(conn, replies);
        answer_exec(conn, reply, out);
        Ok(())
    }

    /// `request`, a command of a transaction, has run since `begin`, or it was not allowed to (`None`). Returns what is kept
    /// of its reply, and what there is to count.
    fn has_run(
        self,
        conn: &ConnState,
        request: Request,
        reply: Value,
        begin: Option<Monotonic>,
        allowance: &Allowance,
    ) -> (Value, Ran) {
        let took = begin.map(|begin| self.env.borrow().now().saturating_duration_since(begin));
        let took = took.unwrap_or_default();
        Ran::new(self.ctx, request, reply, took, allowance, conn.proto)
    }

    /// The general case: hold locks on everything, then run the commands wherever they belong.
    ///
    /// Commands on different shards do not have to wait for each other, since nobody can watch. So a
    /// command that stays on one shard is only put aside for it. It is sent, together with all the others
    /// that are, when a command comes along that is about several shards, or about none: that one may
    /// depend on any of them.
    async fn run_in_session(
        self,
        conn: &mut ConnState,
        queued: Vec<Queued>,
        out: &mut Vec<u8>,
    ) -> Result<(), Refused> {
        let parts = self.parts(conn, &queued);
        let mut session = Session::open(self.ctx, self.id, self.inbox, parts).await?;
        end_watches(self.store_rc, conn);
        let user_is_gone = !acl_resolve_if_stale(self.ctx, conn);
        let allowance = Arc::new(Allowance::of(self.ctx));
        // The replies do not arrive in the order of the commands.
        let mut done = vec![(Value::Null, None); queued.len()];
        let mut collected = Collected::default();
        for (place, command) in queued.into_iter().enumerate() {
            let shard = command.shard(self.id);
            let Queued {
                cmd_upper,
                request,
                place: runs_at,
            } = command;
            if let Some(error) = exec_denies(conn, user_is_gone, &cmd_upper, &request) {
                let (reply, ran) =
                    self.has_run(conn, request, Value::error(error), None, &allowance);
                done[place] = (reply, Some(ran));
                continue;
            }
            if let Some(shard) = shard {
                collected.commands.push((shard, request));
                collected.places.push(place);
                continue;
            }
            self.run_collected(&session, conn, &mut collected, &allowance, &mut done)
                .await;
            let begin = self.env.borrow().now();
            let mut reply = Vec::new();
            let to = &mut reply;
            if let Place::Spanning(spanning) = runs_at {
                // This one asks a shard something that no lock stands in the way of. The session only
                // leads to those that it has locks on.
                let inbox = match spanning {
                    Spanning::Slot(_) => self.inbox,
                    _ => &session.inbox,
                };
                run_spanning(self, inbox, conn, spanning, &cmd_upper, &request, to).await;
                keyspace_events::publish(self.ctx, self.inbox, self.id.index);
            } else {
                self.run_here(conn, &cmd_upper, &request, to).await;
                // It may have been a `CLIENT TRACKING` or `CLIENT CACHING`. That counts for the rest.
                if conn.tracking_changed {
                    tell_shards(self.id, self.inbox, conn).await;
                }
                session.inbox.work_for(conn.on_behalf());
            }
            let reply = Value::Encoded(reply.into_boxed_slice().into());
            let (reply, ran) = self.has_run(conn, request, reply, Some(begin), &allowance);
            done[place] = (reply, Some(ran));
        }
        self.run_collected(&session, conn, &mut collected, &allowance, &mut done)
            .await;
        session.end(self.ctx, self.inbox, self.id);
        let (replies, ran): (_, Vec<_>) = done.into_iter().unzip();
        conn.ran = ran.into_iter().flatten().collect();
        let reply = allowance.reply_to_exec(conn, replies);
        answer_exec(conn, reply, out);
        Ok(())
    }

    /// What a transaction needs from each shard: the keys of its commands, and the watched ones.
    fn parts(self, conn: &ConnState, queued: &[Queued]) -> BTreeMap<usize, Part> {
        let mut parts: BTreeMap<usize, Part> = BTreeMap::new();
        for Queued {
            cmd_upper,
            request,
            place,
        } in queued
        {
            add_parts(&mut parts, self.ctx, self.id, *place, cmd_upper, request);
        }
        for entry in &conn.watch {
            let part = parts.entry(self.id.index).or_default();
            part.watched.push(entry.clone());
        }
        for (shard, entry) in &conn.watch_elsewhere {
            parts.entry(*shard).or_default().watched.push(entry.clone());
        }
        for part in parts.values_mut() {
            part.locks.add_watched(&part.watched);
        }
        parts
    }

    /// Run the commands that were put aside, all shards at the same time, and take in their replies.
    async fn run_collected(
        self,
        session: &Session,
        conn: &ConnState,
        collected: &mut Collected,
        allowance: &Arc<Allowance>,
        all: &mut [(Value, Option<Ran>)],
    ) {
        let Collected { commands, places } = std::mem::take(collected);
        let shards = Shards {
            ctx: self.ctx,
            home: self.id,
            inbox: &session.inbox,
            db: conn.db,
        };
        let kept = (Arc::clone(allowance), conn.proto);
        let done = shards.run_all(commands, &kept).await;
        for (place, done) in places.into_iter().zip(done) {
            all[place] = done;
        }
        keyspace_events::publish(self.ctx, self.inbox, self.id.index);
    }

    /// Run a command of a transaction that is not about keys. Most of them the shard's own dispatch can
    /// run. The others are the same that the router handles itself when they come on their own.
    async fn run_here(
        self,
        conn: &mut ConnState,
        cmd_upper: &[u8],
        request: &Request,
        out: &mut Vec<u8>,
    ) {
        let (ctx, id, inbox) = (self.ctx, self.id, self.inbox);
        match cmd_upper {
            b"PUBLISH" => {
                return handle_publish(ctx, ICPUBLISH, conn, inbox, id, request, out).await;
            }
            b"SPUBLISH" => {
                return handle_publish(ctx, ICSPUBLISH, conn, inbox, id, request, out).await;
            }
            b"PUBSUB" => return handle_pubsub(ctx, conn, inbox, id, request, out).await,
            b"ACL" => return handle_acl_command(ctx, conn, self.env, request, out),
            _ => {}
        }
        let node_keyspace = node_keyspace(ctx, inbox, id, conn.db, cmd_upper, request).await;
        dispatch_at_home(
            ctx,
            conn,
            self.env,
            self.store_rc,
            self.state_rc,
            request,
            cmd_upper,
            node_keyspace.as_deref(),
            out,
        );
        keyspace_events::publish(ctx, inbox, id.index);
    }
}

/// The one shard, other than the client's own, that everything in a transaction is on, if there is one.
fn only_shard(conn: &ConnState, queued: &[Queued]) -> Option<usize> {
    if !conn.watch.is_empty() {
        return None;
    }
    let watched = conn.watch_elsewhere.iter().map(|&(shard, _)| Some(shard));
    let mut shards = watched.chain(queued.iter().map(|command| match command.place {
        Place::Shard(shard) => Some(shard),
        Place::Home | Place::Spanning(_) => None,
    }));
    let first = shards.next()??;
    shards.all(|shard| shard == Some(first)).then_some(first)
}

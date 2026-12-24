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

use super::{
    Place, ShardState, ShardStoreImpl, Spanning, ascii_upper, dispatch_at_home, encode_into,
    handle_acl_command, handle_persist_command, handle_publish, handle_pubsub, handle_request,
    handle_spublish, info_reply_includes_keyspace, node_keyspace, publish_pending_keyspace_events,
    redirect_elsewhere, run_spanning, shard_blocking, shards_are_nodes, try_raft_cluster_mutator,
    unsupported_across_shards, wake_blocking_waiters_home, write_guardrail,
};
use crate::coordinator::{self, Inbox, ShardWork, Transacted, shard_unavailable_error};
use crate::locks::{self, Access, LockSet};
use crate::session::{Part, Refusal, Session};
use bytes::Bytes;
use ironcache_env::SystemEnv;
use ironcache_protocol::ErrorReply;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::cmd_util::UpperToken;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{
    ConnState, ProtoVersion, Request, TimingWheel, Value, acl_resolve_if_stale, exec_denies,
    is_blocking_pop, route,
};
use ironcache_storage::{Watch, WatchEntry};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::Range;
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
    pub(crate) wheel_rc: &'a Rc<RefCell<TimingWheel>>,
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
    let refused = if matches!(cmd_upper, b"SAVE" | b"SHUTDOWN") {
        Some(ErrorReply::not_in_a_transaction())
    } else if let Some(error) =
        redirect_elsewhere(home, conn, class, cmd_upper, request, conn.txn_asking).await
    {
        Some(error)
    } else if home.ctx.boot.min_replicas_to_write > 0 {
        write_guardrail(home.ctx, class, cmd_upper, request)
    } else {
        None
    };
    let refused = refused.or_else(|| {
        (place == Place::Spanning(Spanning::Unsupported))
            .then(|| unsupported_across_shards(cmd_upper))
    });
    if let Some(error) = refused {
        home.state_rc.borrow_mut().counters.on_command();
        conn.dirty_exec = true;
        encode_into(out, &Value::error(error), conn.proto);
        return false;
    }
    let queued = conn.queued.len();
    let close = home.dispatch(conn, cmd_upper, request, out);
    if conn.queued.len() > queued && home.is_not_enough_for(cmd_upper, place, request) {
        conn.txn_leaves_home = true;
    }
    close
}

/// Give up the transaction of `conn`, and its watches.
pub(crate) fn discard(store_rc: &RefCell<ShardStoreImpl>, conn: &mut ConnState) {
    conn.clear_txn();
    end_watches(store_rc, conn);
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
    let db = conn.db;
    let mut by_shard: BTreeMap<usize, Vec<Bytes>> = BTreeMap::new();
    for key in keys {
        let owner = route::owner_shard(key, home.total);
        by_shard.entry(owner).or_default().push(key.clone());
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
    /// Another node of the cluster has one of the keys now. The client gets the same reply as for a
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
            Refusal::Loading => Refused::Because(ErrorReply::loading()),
            Refusal::Unavailable => Refused::Because(shard_unavailable_error()),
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
            Place::Home if is_about_keys(&self.cmd_upper) => Some(home.index),
            Place::Home | Place::Spanning(_) => None,
        }
    }
}

/// Whether a shard can run the command for a connection of another one.
fn is_about_keys(cmd_upper: &[u8]) -> bool {
    matches!(
        route::classify(cmd_upper),
        route::CommandClass::KeyedSingle | route::CommandClass::KeyedMulti
    ) || is_blocking_pop(cmd_upper)
}

/// The commands that wait to be sent to one shard, and their places in the transaction.
#[derive(Default)]
struct Collected {
    commands: Vec<Request>,
    places: Vec<usize>,
}

/// The replies to the commands of a transaction. They do not arrive in the order of the commands.
struct Replies {
    encoded: Vec<u8>,
    /// Where in `encoded` the reply to each command is.
    of: Vec<Range<usize>>,
}

impl Replies {
    fn new(commands: usize) -> Self {
        Replies {
            encoded: Vec::new(),
            of: vec![0..0; commands],
        }
    }

    /// The reply to the command at `place` is what has been added to `encoded` since it ended at `from`.
    fn added(&mut self, place: usize, from: usize) {
        self.of[place] = from..self.encoded.len();
    }

    fn add(&mut self, place: usize, reply: &Value, proto: ProtoVersion) {
        let from = self.encoded.len();
        encode_into(&mut self.encoded, reply, proto);
        self.added(place, from);
    }

    /// The reply to `EXEC`: an array of them all.
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(format!("*{}\r\n", self.of.len()).as_bytes());
        for reply in &self.of {
            out.extend_from_slice(&self.encoded[reply.clone()]);
        }
    }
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
        handle_request(
            self.ctx,
            conn,
            self.env,
            self.store_rc,
            self.wheel_rc,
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
                b"BGSAVE" | b"LASTSAVE" => self.persist.is_some(),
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
        if request.args.len() != 1 || conn.dirty_exec {
            // This only says what is wrong.
            return self.dispatch(conn, b"EXEC", request, out);
        }
        let writes = self.queued_writes(conn);
        match self.run(conn, request, out).await {
            Ok(()) => {
                if let Some(persist) = self.persist {
                    (0..writes).for_each(|_| persist.note_write());
                }
                conn.should_close
            }
            Err(refused) => {
                let reply = match refused {
                    Refused::Elsewhere(error) => Value::error(error),
                    Refused::Because(error) => Value::error(ErrorReply::exec_abort_because(&error)),
                    Refused::Changed => Value::Array(None),
                };
                self.state_rc.borrow_mut().counters.on_command();
                discard(self.store_rc, conn);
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
        self.state_rc.borrow_mut().counters.on_command();
        Ok(())
    }

    /// Check once more what may have changed since the commands were queued.
    async fn refuses(self, conn: &ConnState) -> Option<Refused> {
        let guarded = self.ctx.boot.min_replicas_to_write > 0;
        if self.ctx.cluster.is_none() && !guarded {
            return None;
        }
        let mut too_few_replicas = None;
        for request in &conn.queued {
            let cmd_upper = ascii_upper(request.command());
            let class = route::classify(&cmd_upper);
            if let Some(error) =
                redirect_elsewhere(self, conn, class, &cmd_upper, request, conn.txn_asking).await
            {
                return Some(Refused::Elsewhere(error));
            }
            if guarded && too_few_replicas.is_none() {
                too_few_replicas = write_guardrail(self.ctx, class, &cmd_upper, request);
            }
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
            let mut set = LockSet::default();
            for request in &conn.queued {
                set.add_command(&ascii_upper(request.command()), request);
            }
            set.add_watched(&conn.watch);
            set
        };
        let turn = coordinator::turn(touches).await;
        let turn = turn.map_err(Refused::Because)?;
        self.dispatch(conn, b"EXEC", request, out);
        drop(turn);
        if !conn.ready_keys.is_empty() {
            let blocked = shard_blocking();
            let mut blocked = blocked.borrow_mut();
            for (db, key) in conn.ready_keys.drain(..) {
                blocked.wake_one(db, &key);
            }
        }
        publish_pending_keyspace_events(self.inbox, self.id.index);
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
        let mut commands = Vec::with_capacity(queued.len());
        let mut denied = Vec::with_capacity(queued.len());
        for Queued {
            cmd_upper, request, ..
        } in queued
        {
            let error = exec_denies(conn, user_is_gone, &cmd_upper, &request);
            if error.is_none() {
                commands.push(request);
            }
            denied.push(error);
        }
        let watched = conn.watch_elsewhere.iter();
        let (reply, transacted) = oneshot::channel();
        let work = ShardWork::Transaction {
            watched: watched.map(|(_, entry)| entry.clone()).collect(),
            db: conn.db,
            commands,
            reply,
        };
        // If the shard is gone, so is the sending end of the reply.
        let _ = self.inbox[shard].send(work).await;
        let mut replies = match transacted.await {
            Ok(Transacted::Done(replies)) => replies.into_iter(),
            Ok(Transacted::Changed) => return Err(Refused::Changed),
            Ok(Transacted::Loading) => return Err(Refusal::Loading.into()),
            Err(_) => return Err(Refusal::Unavailable.into()),
        };
        end_watches(self.store_rc, conn);
        let replies = denied.into_iter().filter_map(|denied| match denied {
            Some(error) => Some(Value::error(error)),
            None => replies.next(),
        });
        encode_into(out, &Value::Array(Some(replies.collect())), conn.proto);
        Ok(())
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
        let session = Session::open(self.ctx, self.id, self.inbox, parts).await?;
        end_watches(self.store_rc, conn);
        let user_is_gone = !acl_resolve_if_stale(self.ctx, conn);
        let mut replies = Replies::new(queued.len());
        let mut collected: BTreeMap<usize, Collected> = BTreeMap::new();
        for (place, command) in queued.into_iter().enumerate() {
            let shard = command.shard(self.id);
            let Queued {
                cmd_upper,
                request,
                place: runs_at,
            } = command;
            if let Some(error) = exec_denies(conn, user_is_gone, &cmd_upper, &request) {
                replies.add(place, &Value::error(error), conn.proto);
                continue;
            }
            if let Some(shard) = shard {
                let batch = collected.entry(shard).or_default();
                batch.commands.push(request);
                batch.places.push(place);
                continue;
            }
            self.send_collected(&session, conn, &mut collected, &mut replies)
                .await;
            let from = replies.encoded.len();
            let to = &mut replies.encoded;
            if let Place::Spanning(spanning) = runs_at {
                // This one asks the shards something that no lock stands in the way of, and it asks all
                // of them. The session only leads to those that it has locks on.
                let inbox = match spanning {
                    Spanning::Slot(_) => self.inbox,
                    _ => &session.inbox,
                };
                run_spanning(
                    self.ctx, conn, self.id, inbox, spanning, &cmd_upper, &request, to,
                )
                .await;
                wake_blocking_waiters_home(conn.db, &cmd_upper, &request);
                publish_pending_keyspace_events(self.inbox, self.id.index);
            } else {
                self.run_here(conn, &cmd_upper, &request, to).await;
            }
            replies.added(place, from);
        }
        self.send_collected(&session, conn, &mut collected, &mut replies)
            .await;
        drop(session);
        replies.write(out);
        Ok(())
    }

    /// What a transaction needs from each shard: the keys of its commands, and the watched ones.
    fn parts(self, conn: &ConnState, queued: &[Queued]) -> BTreeMap<usize, Part> {
        let mut parts: BTreeMap<usize, Part> = BTreeMap::new();
        for command in queued {
            let access = Access::of(&command.cmd_upper);
            for key in locks::keys_of(&command.cmd_upper, &command.request) {
                let owner = route::owner_shard(key, self.id.total);
                let part = parts.entry(owner).or_default();
                part.locks.add_key(key.clone(), access);
            }
            if let Some(access) = locks::whole_shard(&command.cmd_upper, &command.request) {
                let shards = match command.place {
                    Place::Shard(shard) => shard..shard + 1,
                    Place::Spanning(_) if !shards_are_nodes(self.ctx) => 0..self.id.total,
                    Place::Home | Place::Spanning(_) => self.id.index..self.id.index + 1,
                };
                for shard in shards {
                    parts.entry(shard).or_default().locks.add_whole(access);
                }
            }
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
    async fn send_collected(
        self,
        session: &Session,
        conn: &ConnState,
        collected: &mut BTreeMap<usize, Collected>,
        replies: &mut Replies,
    ) {
        let mut here = None;
        let mut asked = Vec::with_capacity(collected.len());
        for (shard, Collected { commands, places }) in std::mem::take(collected) {
            if shard == self.id.index {
                here = Some((commands, places));
                continue;
            }
            let (reply, transacted) = oneshot::channel();
            let work = ShardWork::Transaction {
                watched: Vec::new(),
                db: conn.db,
                commands,
                reply,
            };
            // If the shard is gone, so is the sending end of the reply.
            let _ = session.inbox[shard].send(work).await;
            asked.push((places, transacted));
        }
        let mut take_in = |places: Vec<usize>, transacted| {
            let mut values = match transacted {
                Some(Transacted::Done(values)) => values.into_iter(),
                // It said it was ready, so it can only have gone away since.
                _ => Vec::new().into_iter(),
            };
            for place in places {
                let gone = || Value::error(shard_unavailable_error());
                let value = values.next().unwrap_or_else(gone);
                replies.add(place, &value, conn.proto);
            }
        };
        if let Some((commands, places)) = here {
            let values =
                coordinator::run_commands(self.ctx, self.inbox, self.id.index, conn.db, &commands);
            take_in(places, Some(Transacted::Done(values)));
        }
        for (places, transacted) in asked {
            take_in(places, transacted.await.ok());
        }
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
            b"PUBLISH" => return handle_publish(conn, inbox, id, request, out).await,
            b"SPUBLISH" => return handle_spublish(conn, inbox, id, request, out).await,
            b"PUBSUB" => return handle_pubsub(conn, inbox, id, request, out).await,
            b"ACL" => return handle_acl_command(ctx, conn, self.env, request, out),
            b"BGSAVE" | b"LASTSAVE" => {
                if let Some(persist) = self.persist {
                    return handle_persist_command(
                        persist, ctx, conn, id, inbox, cmd_upper, request, out,
                    )
                    .await;
                }
            }
            b"CLUSTER" if ctx.raft.is_some() => {
                let changes = try_raft_cluster_mutator(ctx, conn, self.state_rc, request, out);
                if changes.await.is_some() {
                    return;
                }
            }
            _ => {}
        }
        let node_keyspace = node_keyspace(ctx, inbox, id, conn.db, cmd_upper, request).await;
        dispatch_at_home(
            ctx,
            conn,
            self.env,
            self.store_rc,
            self.wheel_rc,
            self.state_rc,
            request,
            cmd_upper,
            node_keyspace.as_deref(),
            out,
        );
        publish_pending_keyspace_events(inbox, id.index);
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

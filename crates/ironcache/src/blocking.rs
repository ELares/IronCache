// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clients that wait for an element of a list or a sorted set (BLOCKING_COMMANDS.md).
//!
//! `BLPOP` and its relatives take an element if there is one. If not, the client waits until somebody
//! brings one. It waits at the shard that has the key, wherever its connection is, and if its keys are on
//! several shards it waits at each of them.
//!
//! ## The lines
//!
//! For every key that somebody waits for, the shard of the key keeps a line ([`Lines`]). The store tells
//! when such a key appears ([`ironcache_store::ready`]). As soon as the command that has brought it is
//! over, the shard gives the elements to the clients in the line, first come first served
//! ([`serve_waiting`]). It does that before any other command gets to see the key, also when the next one
//! comes in the same pipeline. A client does not have to come and look: it gets the finished reply.
//!
//! ## One reply for each client
//!
//! Two shards can have something for the same client at the same moment, and just then its time can be up.
//! That is why they all share its [`Status`]. Only who manages to change it goes ahead.

use crate::coordinator::{self, Inbox, ShardWork};
use crate::locks::{self, Access, Held, LockSet};
use crate::replication;
use crate::serve::{
    Place, Spanning, add_parts, ascii_upper, is_shard_closed, shard_env, shard_state,
    write_guardrail,
};
use crate::session::{Refusal, Session};
use crate::shards::{Shards, count_expired};
use bytes::Bytes;
use ironcache_config::notify::set_command_flags;
use ironcache_env::{Clock, Monotonic};
use ironcache_protocol::ErrorReply;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_runtime::{Runtime, TokioRuntime};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::tracking::{self, OnBehalf};
use ironcache_server::{
    AclResolution, BlockOp, BlockSpec, CommandClass, ConnState, Layout, Request, UnixMillis, User,
    Value, acl_enforce, block_timeout_reply, parse_block, room_needed, try_block_op,
    with_its_own_memory,
};
use ironcache_storage::{DataType, Store};
use ironcache_store::ready::{self, Created};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Waker};
use tokio::sync::{mpsc, oneshot};

/// Whether a client still waits. Its connection and the shards where it waits share this.
#[derive(Debug, Default)]
struct Status(AtomicU8);

impl Status {
    const WAITS: u8 = 0;
    /// A shard has the client. Nobody else may give it anything.
    const TAKEN: u8 = 1;
    /// A shard has the client, and its time is up. The shard has to answer, even if there is nothing.
    const LAST: u8 = 2;
    /// The client has its answer, or it does not want one any more.
    const OVER: u8 = 3;

    /// For a shard that has something for the client. If it cannot have the client, it learns why.
    fn take(&self) -> Result<(), u8> {
        self.0
            .compare_exchange(
                Self::WAITS,
                Self::TAKEN,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(drop)
    }

    /// For a shard that has the client, but nothing for it after all. Returns whether the client goes on
    /// waiting. If it does not, it has to get an answer.
    fn give_back(&self) -> bool {
        self.0
            .compare_exchange(
                Self::TAKEN,
                Self::WAITS,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// For the shard that has the client and answers it now.
    fn end(&self) {
        self.0.store(Self::OVER, Ordering::Release);
    }

    /// For the client that does not want to wait any longer. Returns whether that is the end of it. If
    /// not, a shard has the client, and the answer is on its way or there already.
    fn leave(&self) -> bool {
        let left = |status| match status {
            Self::WAITS => Some(Self::OVER),
            Self::TAKEN => Some(Self::LAST),
            _ => None,
        };
        self.0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, left)
            == Ok(Self::WAITS)
    }
}

/// How a wait ends.
#[derive(Debug, PartialEq)]
pub(crate) enum Outcome {
    Reply(Value),
    /// The connection has to be closed.
    Disconnect,
}

impl Outcome {
    /// There was nothing for the client.
    pub(crate) fn nothing() -> Self {
        Outcome::Reply(block_timeout_reply())
    }

    /// The reply, or `None` if the connection has to be closed.
    pub(crate) fn into_reply(self) -> Option<Value> {
        match self {
            Outcome::Reply(reply) => Some(reply),
            Outcome::Disconnect => None,
        }
    }
}

/// A client that waits, as the shards know it.
#[derive(Debug)]
pub(crate) struct Client {
    status: Arc<Status>,
    /// Where the answer goes. There is room for one, and there is only one.
    answer: mpsc::Sender<Outcome>,
    /// Its command, in memory of its own.
    request: Request,
    /// Who it is, for those who have their keys tracked.
    on_behalf: OnBehalf,
    /// What it may do, and when that was looked up. It can change while the client waits.
    user: Option<Arc<User>>,
    user_name: String,
    user_generation: u64,
}

impl Client {
    /// What its command is about. The keys are parts of [`Self::request`], so whoever keeps this keeps
    /// nothing else of what the client has sent.
    fn spec(&self) -> Result<BlockSpec, ErrorReply> {
        parse_block(&ascii_upper(self.request.command()), &self.request)
    }

    /// The reply to a client that gets nothing after all, or why it is disconnected. This looks once more
    /// at what may have changed since the client began to wait. `touches` is what its command touches here.
    fn refused(&self, ctx: &ServerContext, touches: &LockSet) -> Option<Outcome> {
        let mut user = self.user.clone();
        if ctx.acl.generation() != self.user_generation {
            user = match ctx
                .acl
                .resolve_if_stale(&self.user_name, self.user_generation)
            {
                AclResolution::Refresh { user, .. } => user,
                AclResolution::Deauth => return Some(Outcome::Disconnect),
            };
        }
        let (cmd_upper, request) = (ascii_upper(self.request.command()), &self.request);
        let has_moved = || match &ctx.raft {
            // It has waited, so its slot may be at another node since the router has looked. That one has got
            // what is here, too.
            Some(_) => replication::check_slots(ctx, touches).err(),
            // Slots only move by hand, and the router knows better who may use one meanwhile (`ASKING`).
            None => replication::check(ctx, || touches.clone()).err(),
        };
        let refused = acl_enforce(user.as_deref(), &cmd_upper, request)
            .or_else(|| has_moved().map(Refusal::into_error))
            .or_else(|| write_guardrail(ctx, CommandClass::KeyedMulti, &cmd_upper, request));
        refused.map(|error| Outcome::Reply(Value::error(error)))
    }

    /// Only for the shard that has the client.
    fn answer(&self, outcome: Outcome) {
        self.status.end();
        // The client may be gone.
        let _ = self.answer.try_send(outcome);
    }
}

/// A client that waits, from the side of its connection.
#[derive(Debug)]
pub(crate) struct Waiting {
    status: Arc<Status>,
    answered: mpsc::Receiver<Outcome>,
    /// The shards where it waits, and its place at each of them.
    places: Vec<(usize, u64)>,
    /// How long it is willing to wait.
    pub(crate) until: Option<Monotonic>,
}

impl Waiting {
    /// Get ready to wait: the client of the connection `conn`, which has sent `request`.
    pub(crate) fn new(
        conn: &ConnState,
        request: &Request,
        until: Option<Monotonic>,
    ) -> (Self, Arc<Client>) {
        let status = Arc::new(Status::default());
        let (answer, answered) = mpsc::channel(1);
        let client = Client {
            status: Arc::clone(&status),
            answer,
            request: with_its_own_memory(request),
            on_behalf: conn.on_behalf().not_reading(),
            user: conn.acl_user.clone(),
            user_name: conn.acl_user_name.clone(),
            user_generation: conn.acl_user_gen,
        };
        let waiting = Waiting {
            status,
            answered,
            places: Vec::new(),
            until,
        };
        (waiting, Arc::new(client))
    }

    /// The client has got a place at `shard`.
    pub(crate) fn is_in_line(&mut self, shard: usize, place: u64) {
        self.places.push((shard, place));
    }

    /// Wait for the answer. There is only one.
    pub(crate) async fn answer(&mut self) -> Outcome {
        // Without an answer, the shards where the client was in line are gone.
        self.answered.recv().await.unwrap_or(Outcome::Disconnect)
    }

    /// After the answer: give up the places at the other shards. The one that has answered has taken care
    /// of its own.
    pub(crate) async fn leave_others(self, home: ShardId, inbox: &Inbox) {
        if self.places.len() > 1 {
            self.leave_all(home, inbox).await;
        }
    }

    /// Stop waiting, and give up all places. A shard may have something for the client at this very
    /// moment. Then the answer is still coming, and this is it.
    pub(crate) async fn stop(mut self, home: ShardId, inbox: &Inbox) -> Option<Outcome> {
        let outcome = if self.status.leave() {
            None
        } else {
            Some(self.answer().await)
        };
        self.leave_all(home, inbox).await;
        outcome
    }

    async fn leave_all(&self, home: ShardId, inbox: &Inbox) {
        for &(shard, place) in &self.places {
            if shard == home.index {
                leave(place);
            } else {
                // If the shard is gone, so is the place.
                let _ = inbox[shard].send(ShardWork::StopWaiting(place)).await;
            }
        }
    }
}

impl Drop for Waiting {
    /// Whatever has happened, a shard must not take an element for somebody who does not listen.
    fn drop(&mut self) {
        self.status.leave();
    }
}

/// Asks the shard that has all the keys of a blocking command to run it, or else to have the client wait.
#[derive(Debug)]
pub struct Wait {
    pub(crate) db: u32,
    pub(crate) client: Arc<Client>,
    pub(crate) reply: oneshot::Sender<Result<Tried, ErrorReply>>,
}

/// What comes of that.
#[derive(Debug)]
pub(crate) enum Tried {
    Reply(Value),
    /// There is nothing yet, and this is the client's place.
    InLine(u64),
}

impl Wait {
    pub(crate) fn touches(&self) -> LockSet {
        LockSet::of_all([&self.client.request])
    }

    /// Do that on the shard `here`. What this returns sends the reply.
    pub(crate) fn run(self, ctx: &ServerContext, here: ShardId) -> impl FnOnce() + use<> {
        let Wait { db, client, reply } = self;
        shard_state().borrow().counters.on_hop_served();
        let tried = coordinator::may_run(ctx, || LockSet::of_all([&client.request]))
            .map_err(Refusal::into_error)
            .and_then(|()| try_now(ctx, db, &client.request, &client.spec()?))
            .and_then(|popped| match popped {
                Some(popped) => Ok(Tried::Reply(popped)),
                None => line_up(ctx.layout(), here.index, db, client).map(Tried::InLine),
            });
        move || {
            if let Err(Ok(Tried::InLine(place))) = reply.send(tried) {
                // The connection is gone.
                leave(place);
            }
        }
    }
}

/// Run a blocking command whose keys are all on this shard, without waiting. `None` if there is nothing
/// to take.
pub(crate) fn try_now(
    ctx: &ServerContext,
    db: u32,
    request: &Request,
    spec: &BlockSpec,
) -> Result<Option<Value>, ErrorReply> {
    let room = room_needed(&ascii_upper(request.command()), request);
    if ctx.maxmemory() > 0 && !coordinator::make_room(ctx, room) {
        return Err(ErrorReply::oom());
    }
    set_command_flags(ctx.runtime.notify_flags());
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    let store = coordinator::this_shards_store(ctx);
    let mut store = store.borrow_mut();
    let popped = try_block_op(&mut *store, db, now, spec);
    count_expired(&mut store);
    Ok(popped)
}

/// What a client waits for: a database, what the key has to be, and the key.
type Name = (u32, DataType, Bytes);

/// A client in line at this shard.
struct Waiter {
    db: u32,
    /// What its command is about ([`Client::spec`]). Of the keys there are only those of this shard.
    spec: BlockSpec,
    /// What the command touches here.
    touches: LockSet,
    client: Arc<Client>,
}

impl Waiter {
    /// What it waits for here.
    fn names(&self) -> impl Iterator<Item = Name> {
        let data_type = self.spec.takes_from();
        let keys = self.spec.keys.iter();
        keys.map(move |key| (self.db, data_type, key.clone()))
    }

    /// [`try_now`] for this client. Until now, the shard was at work for the one that has brought
    /// something.
    fn try_now(&self, ctx: &ServerContext) -> Result<Option<Value>, ErrorReply> {
        let client = &self.client;
        tracking::on_behalf(client.on_behalf, || {
            try_now(ctx, self.db, &client.request, &self.spec)
        })
    }

    /// Whether the element goes to another shard than `here`.
    fn moves_away_from(&self, here: usize, layout: Layout) -> bool {
        matches!(&self.spec.op, BlockOp::Move { to, .. } if layout.shard_of(to) != here)
    }
}

/// The places of the clients that wait for one key.
#[derive(Default)]
struct Line {
    places: BTreeSet<u64>,
    /// Whether the key is in [`Lines::appeared`].
    noted: bool,
}

/// The clients that wait on one shard.
#[derive(Default)]
struct Lines {
    /// The latest place. They are counted up, so who has the smallest came first. A client has the same
    /// place in all the lines of the shard.
    latest: u64,
    waiting: HashMap<u64, Rc<Waiter>>,
    by_name: HashMap<Name, Line>,
    /// The keys that have appeared since they were last looked at, in that order.
    appeared: VecDeque<Name>,
}

impl Lines {
    fn join(&mut self, waiter: Waiter) -> u64 {
        self.latest += 1;
        for name in waiter.names() {
            let line = if let Some(line) = self.by_name.get_mut(&name) {
                line
            } else {
                // There may still be a line when this client has left. So its name is not a part of the
                // client's command: that would keep all of it.
                let (db, data_type, key) = name;
                let name = (db, data_type, Bytes::copy_from_slice(&key));
                self.by_name.entry(name).or_default()
            };
            line.places.insert(self.latest);
        }
        self.waiting.insert(self.latest, Rc::new(waiter));
        self.latest
    }

    fn leave(&mut self, place: u64) {
        let Some(waiter) = self.waiting.remove(&place) else {
            return;
        };
        for name in waiter.names() {
            if let Some(line) = self.by_name.get_mut(&name) {
                line.places.remove(&place);
                if line.places.is_empty() {
                    self.by_name.remove(&name);
                }
            }
        }
    }

    /// This key has appeared, if anybody waits for it.
    fn note(&mut self, name: Name) {
        if let Some(line) = self.by_name.get_mut(&name) {
            if !line.noted {
                line.noted = true;
                self.appeared.push_back(name);
                READY.set(true);
            }
        }
    }

    /// Any key of these two databases may have appeared. Who came first is looked at first.
    fn note_databases(&mut self, first: u32, second: u32) {
        let lines = self.by_name.iter();
        let mut names: Vec<_> = lines
            .filter(|((db, ..), _)| *db == first || *db == second)
            .map(|(name, line)| (line.places.first().copied(), name.clone()))
            .collect();
        names.sort_unstable_by_key(|(place, _)| *place);
        for (_, name) in names {
            self.note(name);
        }
    }

    /// The next key to look at.
    fn next(&mut self) -> Option<Name> {
        while let Some(name) = self.appeared.pop_front() {
            // Everybody may have left.
            if let Some(line) = self.by_name.get_mut(&name) {
                line.noted = false;
                return Some(name);
            }
        }
        READY.set(false);
        None
    }

    fn first(&self, name: &Name) -> Option<(u64, Rc<Waiter>)> {
        let place = *self.by_name.get(name)?.places.first()?;
        Some((place, Rc::clone(self.waiting.get(&place)?)))
    }
}

thread_local! {
    /// Whether a key has appeared that somebody waits for. Every command has to ask that.
    static READY: Cell<bool> = const { Cell::new(false) };
    /// Whether [`serve_lines`] is at work. What it does can lead back to it.
    static SERVING: Cell<bool> = const { Cell::new(false) };
    static LINES: RefCell<Lines> = RefCell::default();
}

/// Hears from the store what appears there ([`ironcache_store::ready`]).
fn appeared(created: Created<'_>) {
    LINES.with_borrow_mut(|lines| match created {
        Created::Key(db, key, data_type) => {
            lines.note((db, data_type, Bytes::copy_from_slice(key)));
        }
        Created::Databases(first, second) => lines.note_databases(first, second),
    });
}

/// Put a client in line on the shard `here`, for those of its keys that are there. Returns its place.
pub(crate) fn line_up(
    layout: Layout,
    here: usize,
    db: u32,
    client: Arc<Client>,
) -> Result<u64, ErrorReply> {
    let is_here = |key: &Bytes| layout.shard_of(key) == here;
    let mut spec = client.spec()?;
    spec.keys.retain(is_here);
    // The rest of the keys can be many, and their places would be kept as long as the client waits.
    spec.keys.shrink_to_fit();
    let mut touches = LockSet::of_keys(&spec.keys, Access::Write);
    if let BlockOp::Move { to, .. } = &spec.op {
        if is_here(to) {
            touches.add_key(to.clone(), Access::Write);
        }
    }
    let waiter = Waiter {
        db,
        spec,
        touches,
        client,
    };
    ready::listen(Some(appeared));
    Ok(LINES.with_borrow_mut(|lines| lines.join(waiter)))
}

/// Take a client out of all the lines of this shard. It may have been taken out already.
pub(crate) fn leave(place: u64) {
    LINES.with_borrow_mut(|lines| {
        lines.leave(place);
        if lines.waiting.is_empty() {
            ready::listen(None);
        }
    });
}

/// Send away the clients in line whose keys are at another node now, because their slots have moved or this node has become
/// a replica. They get the reply that their command would get if it came now. As long as this node is a replica, this has to
/// be done again and again: another shard may have such a client for a moment.
///
/// Whoever waits for a key that another node may have by now ([`replication::is_uncertain`]) goes on waiting. Mostly that is
/// clear in a moment, and then it hears where to go.
pub(crate) fn send_away(ctx: &ServerContext) {
    send_away_unless(ctx, |refusal| *refusal == Refusal::Uncertain);
}

/// The same, but nobody goes on waiting because something is not clear. It does not look as if that would change soon.
pub(crate) fn give_up(ctx: &ServerContext) {
    send_away_unless(ctx, |_| false);
}

fn send_away_unless(ctx: &ServerContext, goes_on: impl Fn(&Refusal) -> bool) {
    let waiting: Vec<(u64, Rc<Waiter>)> = LINES.with_borrow(|lines| {
        let waiting = lines.waiting.iter();
        waiting
            .map(|(place, waiter)| (*place, Rc::clone(waiter)))
            .collect()
    });
    for (place, waiter) in waiting {
        let refusal = match replication::check_slots(ctx, &waiter.touches) {
            Err(refusal) if !goes_on(&refusal) => refusal,
            _ => continue,
        };
        match waiter.client.status.take() {
            Ok(()) => {
                leave(place);
                let reply = Value::error(refusal.into_error());
                waiter.client.answer(Outcome::Reply(reply));
            }
            Err(Status::OVER) => leave(place),
            Err(_) => {}
        }
    }
}

/// Give what has come in to the clients that wait for it. This has to follow everything that can bring
/// something ([`coordinator::follow_up`]). `held` are the locks under which that has happened.
///
/// If nothing has come in that somebody waits for, this is one thread-local read.
#[inline]
pub(crate) fn serve_waiting(
    ctx: &ServerContext,
    inbox: &Inbox,
    shard_index: usize,
    held: Option<&Held>,
) {
    if READY.get() {
        serve_lines(ctx, inbox, shard_index, held);
    }
}

#[cold]
fn serve_lines(ctx: &ServerContext, inbox: &Inbox, shard_index: usize, held: Option<&Held>) {
    // Taking an element is a write. When there are writes again, the next one gets here, or the shard's
    // own timer.
    if is_shard_closed()
        // `CLIENT PAUSE`. Both kinds of it hold up writes.
        || ctx
            .clients
            .paused(|| shard_env().borrow().now().as_millis())
            .is_some()
        || coordinator::this_shards_store(ctx).borrow().is_passive()
        || SERVING.replace(true)
    {
        return;
    }
    let here = ShardId {
        index: shard_index,
        total: inbox.len(),
    };
    set_command_flags(ctx.runtime.notify_flags());
    let mut later = Vec::new();
    while let Some(name) = LINES.with_borrow_mut(Lines::next) {
        if !serve_line(ctx, inbox, here, held, &name) {
            later.push(name);
        }
    }
    LINES.with_borrow_mut(|lines| later.into_iter().for_each(|name| lines.note(name)));
    SERVING.set(false);
}

/// Serve the clients in the line for `name`, one after the other, as long as there is something for them.
/// Returns `false` if somebody else has to finish first. Nobody is passed over in the meantime.
fn serve_line(
    ctx: &ServerContext,
    inbox: &Inbox,
    here: ShardId,
    held: Option<&Held>,
    name: &Name,
) -> bool {
    let (db, data_type, key) = name;
    let store = coordinator::this_shards_store(ctx);
    while let Some((place, waiter)) = LINES.with_borrow(|lines| lines.first(name)) {
        let now = UnixMillis(shard_env().borrow().now_unix_millis());
        if store.borrow_mut().type_of(*db, key, now) != Some(*data_type) {
            // It is used up, or it is something now that these clients do not wait for.
            return true;
        }
        if locks::blocked_by_others(&waiter.touches, held) {
            return false;
        }
        let client = &waiter.client;
        match client.status.take() {
            Ok(()) => {}
            Err(Status::OVER) => {
                leave(place);
                continue;
            }
            // Another shard may have something for it, or its own move is under way. Until that is certain,
            // it keeps its place.
            Err(_) => return false,
        }
        let outcome = match client.refused(ctx, &waiter.touches) {
            Some(refused) => refused,
            None if waiter.moves_away_from(here.index, ctx.layout()) => {
                start_move(ctx, inbox, here, place, waiter);
                return false;
            }
            None => match waiter.try_now(ctx) {
                Ok(Some(popped)) => Outcome::Reply(popped),
                // To make room for a move, the very list was evicted.
                Ok(None) if client.status.give_back() => return true,
                Ok(None) => Outcome::nothing(),
                Err(error) => Outcome::Reply(Value::error(error)),
            },
        };
        leave(place);
        client.answer(outcome);
    }
    true
}

/// Serve the client at `place`, whose element goes to a list on another shard. That takes a while, so it
/// gets a task of its own.
fn start_move(ctx: &ServerContext, inbox: &Inbox, here: ShardId, place: u64, waiter: Rc<Waiter>) {
    let (ctx, mut inbox) = (ctx.clone(), inbox.clone());
    inbox.work_for(waiter.client.on_behalf);
    let mut moving = Box::pin(async move {
        move_away(&ctx, &inbox, here, place, &waiter).await;
    });
    // It begins right now, with the lock on the list. So nobody gets at the element in the meantime.
    let mut context = Context::from_waker(Waker::noop());
    if moving.as_mut().poll(&mut context).is_pending() {
        TokioRuntime::new().spawn_on_shard(moving);
    }
}

/// Such a move runs like an `LMOVE` that a client of this shard has sent.
async fn move_away(ctx: &ServerContext, inbox: &Inbox, here: ShardId, place: u64, waiter: &Waiter) {
    let request = &waiter.client.request;
    let cmd_upper = ascii_upper(request.command());
    let spanning = Place::Spanning(Spanning::MoveElement);
    let mut parts = BTreeMap::new();
    add_parts(&mut parts, ctx, here, spanning, &cmd_upper, request);
    let session = match Session::open(ctx, here, inbox, parts).await {
        Ok(session) => session,
        Err(refusal @ (Refusal::OutOfMemory | Refusal::Elsewhere(_) | Refusal::ReadOnly)) => {
            let error = Value::error(refusal.into_error());
            finish(place, &waiter.client, Some(error));
            return coordinator::follow_up(ctx, inbox, here.index, None);
        }
        // Writes are refused at the moment. The key is still among those to look at, so the shard's timer
        // is going to try again.
        Err(Refusal::Loading | Refusal::Uncertain | Refusal::Unavailable | Refusal::Changed) => {
            return finish(place, &waiter.client, None);
        }
    };
    let shards = Shards {
        ctx,
        home: here,
        inbox: &session.inbox,
        db: waiter.db,
    };
    let moved = crate::spanning_move::move_element(shards, &cmd_upper, request).await;
    let moved = match moved.unwrap_or_else(Value::error) {
        // Somebody else was faster.
        Value::Null => None,
        moved => Some(moved),
    };
    finish(place, &waiter.client, moved);
    session.end(ctx, inbox, here);
}

/// The end of a move: the client gets its reply. If there was nothing to move, it goes on waiting and
/// keeps its place, unless its time is up.
fn finish(place: u64, client: &Client, reply: Option<Value>) {
    let outcome = match reply {
        Some(reply) => Outcome::Reply(reply),
        None if client.status.give_back() => return,
        None => Outcome::nothing(),
    };
    leave(place);
    client.answer(outcome);
}

#[cfg(test)]
#[path = "blocking_tests.rs"]
mod tests;

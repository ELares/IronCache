// SPDX-License-Identifier: MIT OR Apache-2.0
//! The cross-shard coordinator substrate (COORDINATOR.md #107, PASS 1).
//!
//! The server is shared-nothing thread-per-core (ADR-0002): each shard owns a
//! PARTITION of the keyspace (by [`ironcache_server::Layout`]) and per-shard state
//! (STORE/ENV/ShardState) lives in thread-local `Rc<RefCell<..>>` on that shard's
//! single thread. A connection stays for life on the "home" shard that
//! got it from the acceptor. So a single-key command whose key is NOT home-owned must
//! HOP to the owning shard, run there against that shard's partition, and return its
//! reply for the home connection to encode.
//!
//! This module is that hop's substrate:
//! - [`ShardWork`] / [`ShardReply`]: the request-in / reply-out envelope (all `Send`:
//!   [`Request`] is `Vec<Bytes>`, [`Value`]/[`CounterDeltas`] are `Send`).
//! - [`Inbox`] + [`build_inboxes`]: one bounded MPSC queue PER shard (the cross-thread
//!   channel; back-pressure is await-on-full).
//! - [`run_drain_loop`]: the per-shard consumer the bootstrap spawns on each shard's
//!   LocalSet; it runs each unit of remote work against THIS shard's thread-locals.
//! - [`dispatch_via_send_owned`], [`dispatch_batch_send`]: the home-core side that enqueues work to
//!   the owning shard. The serve loop awaits the oneshot replies, then encodes them on the home core
//!   with the home proto ([`encode_hop_reply`]).
//!
//! ## Borrow discipline (critical, ADR-0002/0005)
//!
//! The drain loop runs on the SAME single-threaded LocalSet as the shard's connection
//! tasks and its expiry timer. A `RefCell` borrow of any per-shard cell held ACROSS an
//! `.await` would double-borrow-panic when an interleaved connection task on the same
//! thread borrows the same cell. So [`run_remote`] takes and releases every borrow
//! INSIDE one synchronous call and holds NOTHING across the `rx.recv().await` in the
//! drain loop, exactly the contract the expiry timer task already follows.

use crate::locks::{self, Held, LockSet};
use crate::serve::{ShardState, ShardStoreImpl, shard_env, shard_state, shard_store};
use crate::session::Refusal;
use ironcache_env::Clock;
use ironcache_observe::ClientHandle;
use ironcache_persist::SaveMode;
use ironcache_protocol::{ErrorReply, key_slot};
use ironcache_runtime::Runtime;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::tracking::{self, OnBehalf, Tracking};
// `Admit` (evict_to_fit) + `Store` (used_memory) are brought into scope for the load-on-boot
// maxmemory enforcement (durability fix #4); the concrete shard store implements both.
use ironcache_server::{
    CommandClass, CounterDeltas, ProtoVersion, Request, UnixMillis, Value, admit, classify,
    dispatch_remote_keyed, dispatch_remote_whole_keyspace, maybe_hot_swap_policy, room_needed,
};
use ironcache_storage::{Admit, Store, Watch, WatchEntry};
use ironcache_store::{BeginsWith, ChangedKeys, FollowerId};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// The bounded depth of each shard's cross-shard inbound queue (COORDINATOR.md #107).
///
/// A bounded channel gives back-pressure for free: when a shard's queue is full, the
/// enqueuing home core AWAITS in [`Inbox::send`] until the owning shard drains one,
/// rather than growing an unbounded backlog under a cross-shard hot-key flood. 1024 is a
/// deliberate first cut: deep enough that a momentary burst does not serialize home
/// cores, shallow enough to bound memory. A fast `-BUSY`-style rejection threshold (fail
/// rather than await past a high-water mark) is a deferred knob (the open `-BUSY` knob,
/// COORDINATOR.md); PASS 1 uses pure await-on-full.
pub const INBOX_DEPTH: usize = 1024;

/// One unit of cross-shard work: a single-key command to run on the shard that OWNS its
/// key, plus the oneshot the owning shard sends the reply back on.
///
/// All fields are `Send` so the envelope crosses the thread boundary: [`Request`] is
/// `Vec<Bytes>` (refcounted byte buffers), `db` is a `u32`, and the oneshot sender is
/// `Send`. The reply travels back as a [`ShardReply`] (or, for a `Batch`, a `Vec` of them).
///
/// `Batch` is the deep-pipeline SET-squash (#674): a RUN of pipelined cross-shard commands destined
/// for the SAME owning shard is coalesced into ONE message (one mpsc send + one oneshot) instead of
/// N, mirroring Dragonfly's MultiCommandSquasher. The owning shard runs each request in order and
/// replies with a `Vec<ShardReply>` in the SAME order; the home core demuxes them back to their wire
/// positions. `Single` is the un-coalesced path (a lone hop, or a fan-out leg), byte-identical to the
/// pre-#674 message.
#[derive(Debug)]
pub enum ShardWork {
    /// One request to run on the owning shard, its reply on a single-use oneshot.
    Single {
        /// The decoded request to run on the owning shard (cloned/moved from the home core;
        /// the clone is cheap, `Bytes` are refcounted).
        request: Request,
        /// The logical database the issuing connection had selected (`SELECT`), so the
        /// remote command runs against the right DB on the owning shard.
        db: u32,
        /// The channel the owning shard sends the reply back on (consumed once).
        reply: oneshot::Sender<ShardReply>,
    },
    /// A COALESCED run of requests for one owning shard (#674): run in order, one reply `Vec` back.
    Batch {
        /// The requests to run IN ORDER on the owning shard. All share one `db` (a run cannot cross a
        /// `SELECT`, which is `AlwaysHome` and forces a barrier that drains the run first).
        requests: Vec<Request>,
        /// The DB the whole run shares.
        db: u32,
        /// The reply channel: one [`ShardReply`] per request, in request order (consumed once).
        reply: oneshot::Sender<Vec<ShardReply>>,
    },
    /// The commands of a transaction that run on this shard, one after the other with nothing in
    /// between: all of them, or in a session ([`crate::session`]) those up to the next command that
    /// needs several shards.
    Transaction {
        /// The keys the client watches here. If one of them has changed, nothing runs.
        watched: Vec<WatchEntry>,
        /// The database they run in.
        db: u32,
        /// The commands, in order.
        commands: Vec<Request>,
        /// Where to send their replies, in order, or why none of them has run.
        reply: oneshot::Sender<Result<Vec<Value>, Refusal>>,
    },
    /// Hold locks here for a transaction that needs several shards, and run what it sends.
    Session(Box<crate::session::Join>),
    /// Do a part of a command that needs several shards.
    Step(crate::shards::Step),
    /// Watch keys of this shard for a client of another one.
    Watch {
        /// The database the client is in.
        db: u32,
        /// The keys to watch.
        keys: Vec<bytes::Bytes>,
        /// Where to send the entries that tell later whether a key has changed.
        reply: oneshot::Sender<Vec<WatchEntry>>,
    },
    /// Stop watching keys of this shard.
    Unwatch(Vec<WatchEntry>),
    /// Run a blocking command, or have the client wait here if there is nothing for it yet
    /// ([`crate::blocking`]).
    Wait(Box<crate::blocking::Wait>),
    /// The client with this place does not wait here any longer.
    StopWaiting(u64),
    /// Do this work, and mind that it is for this client ([`tracking::on_behalf`]).
    OnBehalf(OnBehalf, Box<ShardWork>),
    /// This is how a client has its keys tracked from now on ([`tracking::set`]).
    Track {
        /// The client.
        client: Arc<ClientHandle>,
        /// How, or `None` for not at all.
        tracking: Option<Box<Tracking>>,
        /// Where to say that it is done.
        done: oneshot::Sender<()>,
    },
    /// Hand over everything that is here to the new process of a live upgrade.
    LiveUpgrade(crate::live_upgrade::send::Task),
    /// Give another node of the cluster a copy of what is here, as long as it wants one ([`crate::replication`]).
    Replicate(Box<crate::replication::listener::Connection>),
    /// This node is about to stop. If it is a primary, give its place to a replica, and say when that is over
    /// ([`crate::replication::leave_for_good`]).
    Leave(oneshot::Sender<()>),
}

impl ShardWork {
    /// What this work touches, so what must not be locked by somebody else when it runs. A session, a live
    /// upgrade and the copy for another node are not in here: they ask for their locks themselves.
    fn touches(&self) -> LockSet {
        let mut set = LockSet::default();
        match self {
            ShardWork::Single { request, .. } => return LockSet::of_all([request]),
            ShardWork::Batch { requests, .. } => return LockSet::of_all(requests),
            ShardWork::Transaction {
                watched, commands, ..
            } => {
                set = LockSet::of_all(commands);
                set.add_watched(watched);
            }
            ShardWork::Watch { keys, .. } => {
                for key in keys {
                    set.add_key(key.clone(), locks::Access::Read);
                }
            }
            ShardWork::Step(step) => set = step.touches.clone(),
            ShardWork::Wait(wait) => set = wait.touches(),
            ShardWork::OnBehalf(_, work) => return work.touches(),
            ShardWork::Session(_)
            | ShardWork::Unwatch(_)
            | ShardWork::StopWaiting(_)
            | ShardWork::Track { .. }
            | ShardWork::LiveUpgrade(_)
            | ShardWork::Replicate(_)
            | ShardWork::Leave(_) => {}
        }
        set
    }
}

/// The reply for one [`ShardWork`]: the command's [`Value`] plus the counter deltas it
/// produced on the owning shard.
///
/// The `deltas` are carried back ONLY so the home core does not DOUBLE-COUNT the data
/// deltas: the owning shard has ALREADY folded them into its own counters (where the
/// data lives), so the home core ignores `deltas` for the data figures and only
/// attributes the connection-level `commands_processed`. They are returned (not dropped
/// remotely) so a future observability pass can attribute cross-shard work if desired.
#[derive(Debug)]
pub struct ShardReply {
    /// The reply value to encode on the home core with the home connection's proto.
    pub value: Value,
    /// The counter deltas the command produced on the owning shard (already folded
    /// there; see the struct docs for why they ride back).
    pub deltas: CounterDeltas,
}

impl ShardReply {
    /// The command has not run.
    fn refused(error: ErrorReply) -> Self {
        ShardReply {
            value: Value::error(error),
            deltas: CounterDeltas::default(),
        }
    }
}

/// The set of per-shard inbound queues, indexed by shard. Shared (cloned) into every
/// shard's serve closure so any home core can enqueue to any owning shard.
///
/// `Arc<[Sender]>` (a shared SLICE, not a `Vec`) is the right shape: it is built once at
/// boot, never resized, and cloned cheaply per connection; the senders are `Send + Sync`
/// (tokio MPSC). This is NOT a `std::sync` lock (the invariant the hot-path lint guards):
/// it is an `Arc` over lock-free channel senders.
///
/// A transaction that needs several shards has an inbox of its own ([`crate::session`]). It leads past
/// the locks that the transaction holds on them.
#[derive(Debug, Clone)]
pub struct Inbox {
    queues: Arc<[mpsc::Sender<ShardWork>]>,
    in_session: bool,
    /// Whose commands go this way. Each connection has an `Inbox` of its own.
    client: OnBehalf,
}

impl std::ops::Deref for Inbox {
    type Target = [mpsc::Sender<ShardWork>];

    fn deref(&self) -> &Self::Target {
        &self.queues
    }
}

impl From<Vec<mpsc::Sender<ShardWork>>> for Inbox {
    fn from(queues: Vec<mpsc::Sender<ShardWork>>) -> Self {
        Inbox {
            queues: queues.into(),
            in_session: false,
            client: OnBehalf::NOBODY,
        }
    }
}

impl Inbox {
    /// The inbox of a session, which leads to the tasks that hold its locks. It is for the same client as
    /// this one.
    pub(crate) fn of_session(&self, queues: Vec<mpsc::Sender<ShardWork>>) -> Self {
        Inbox {
            queues: queues.into(),
            in_session: true,
            client: self.client,
        }
    }

    /// From now on, this is for commands of `client`.
    pub(crate) fn work_for(&mut self, client: OnBehalf) {
        self.client = client;
    }

    /// The same inbox for a part of a command that reads what the client has not asked for.
    pub(crate) fn not_reading(&self) -> Self {
        Inbox {
            client: self.client.not_reading(),
            ..self.clone()
        }
    }

    /// Whether the client wants to hear of changes to what it reads.
    pub(crate) fn remembers(&self) -> bool {
        self.client.remembers()
    }

    /// Have a shard do something for the client. This waits as long as its queue is full. `false` if the
    /// shard is gone. (What is for nobody in particular goes straight into a queue.)
    pub(crate) async fn send(&self, shard: usize, work: ShardWork) -> bool {
        let work = if self.client == OnBehalf::NOBODY {
            work
        } else {
            ShardWork::OnBehalf(self.client, Box::new(work))
        };
        self.queues[shard].send(work).await.is_ok()
    }

    /// Do something for the client on this shard.
    pub(crate) fn on_behalf<T>(&self, work: impl FnOnce() -> T) -> T {
        tracking::on_behalf(self.client, work)
    }

    /// Whether this leads to a session. What comes by it has been let in already ([`let_in`]).
    pub(crate) fn in_session(&self) -> bool {
        self.in_session
    }

    /// [`turn`] for `request`.
    pub(crate) async fn turn(
        &self,
        ctx: &ServerContext,
        request: &Request,
    ) -> Result<Option<Held>, ErrorReply> {
        self.turn_for(ctx, || LockSet::of_all([request])).await
    }

    /// [`turn`] for a command on this inbox. A session has the locks already, so it never waits.
    pub(crate) async fn turn_for(
        &self,
        ctx: &ServerContext,
        touches: impl Fn() -> LockSet,
    ) -> Result<Option<Held>, ErrorReply> {
        if self.in_session {
            return Ok(None);
        }
        turn(ctx, touches).await.map_err(Refusal::into_error)
    }
}

/// Wait until a command that `touches` this may run on THIS shard, because no transaction holds a lock
/// on it. Keep the answer until it has run.
///
/// # Errors
/// It may not run any more ([`may_run`]).
pub(crate) async fn turn(
    ctx: &ServerContext,
    touches: impl Fn() -> LockSet,
) -> Result<Option<Held>, Refusal> {
    let held = if locks::in_use() {
        locks::turn(touches()).await
    } else {
        None
    };
    may_run(ctx, touches)?;
    Ok(held)
}

/// Whether something that `touches` this may happen on THIS shard, now that it is its turn. The router has asked the
/// same before, but it may have had to wait since then.
///
/// # Errors
/// - This node has become a replica ([`crate::replication::check`]).
/// - It writes, and the shard takes no writes any more. A live upgrade stands in the same line as the commands, and
///   what is written after its turn never gets to the new server; nor is it in the snapshot of a server that stops.
pub(crate) fn may_run(ctx: &ServerContext, touches: impl Fn() -> LockSet) -> Result<(), Refusal> {
    crate::replication::check(ctx, &touches)?;
    if crate::serve::is_shard_closed() && touches().writes() {
        return Err(Refusal::Loading);
    }
    Ok(())
}

/// The receiver end of a single cross-shard hop (from [`dispatch_via_send_owned`]).
pub type HopReceiver = oneshot::Receiver<ShardReply>;

/// The out-param `route_and_dispatch` sets to tell the serve loop whether the command was DEFERRED
/// as a cross-shard hop (#8 overlap + #674 coalescing): `NotHop` = a synchronous/barrier command
/// whose reply is already in `out` (run its hooks now); `Deferred(target)` = a remote hop bound for
/// owning shard `target`, RECORDED but not yet sent (the drain groups a run's hops per shard and
/// sends ONE coalesced [`ShardWork::Batch`] per shard with >= 2, a [`ShardWork::Single`] for a lone
/// hop, then demuxes the replies in wire order -- so the per-command send is deferred to drain time,
/// where the coalescing happens).
#[derive(Debug, Default)]
pub enum HopOutcome {
    /// The command produced its reply synchronously (or is a park/close); not a deferred hop.
    #[default]
    NotHop,
    /// A remote single-key hop bound for owning shard `usize`; recorded, sent + coalesced at drain.
    Deferred(usize),
}

/// Build `n` bounded per-shard inbound queues, returning the shared [`Inbox`] of senders
/// (one per shard, captured into the serve closure) and the matching receivers (one per
/// shard, handed to that shard's [`run_drain_loop`] by the bootstrap).
///
/// Each channel is bounded to [`INBOX_DEPTH`] for await-on-full back-pressure. The
/// returned `Vec<Receiver>` is in shard-index order, so `receivers[i]` belongs to shard
/// `i`; the bootstrap moves each out by index.
///
/// # Panics
///
/// Panics if `n == 0` (a running server has at least one shard; the caller passes
/// `config.shards.max(1)`).
#[must_use]
pub fn build_inboxes(n: usize) -> (Inbox, Vec<mpsc::Receiver<ShardWork>>) {
    assert!(n >= 1, "build_inboxes requires at least one shard");
    let mut senders = Vec::with_capacity(n);
    let mut receivers = Vec::with_capacity(n);
    for _ in 0..n {
        let (tx, rx) = mpsc::channel::<ShardWork>(INBOX_DEPTH);
        senders.push(tx);
        receivers.push(rx);
    }
    (Inbox::from(senders), receivers)
}

/// Sample each shard's cross-shard inbox OCCUPANCY (#556, the coordinator back-pressure gauge):
/// `max_capacity - capacity` per shard, i.e. the number of cross-shard work items currently queued
/// and not yet drained. Returned in shard-index order (`[i]` is shard `i`'s inbox).
///
/// This is the SAMPLING side of the inbox-depth gauge: it is read ONLY at `/metrics` scrape time
/// (the cold observability path), NEVER on the hop hot path. The tokio mpsc channel already tracks
/// its own length, so this needs no per-enqueue/dequeue atomic and adds ZERO cost to
/// [`Inbox::send`] / [`run_drain_loop`] -- the reason inbox depth is SAMPLED rather than
/// counted (the four-series design in #556). `capacity()` counts free slots (queued items plus any
/// outstanding reserved permits); the coordinator only ever uses plain `send().await` (no long-lived
/// permits), so `max_capacity - capacity` equals the queued-item count in practice.
#[must_use]
pub fn inbox_depths(inbox: &Inbox) -> Vec<u64> {
    inbox
        .iter()
        .map(|tx| (tx.max_capacity().saturating_sub(tx.capacity())) as u64)
        .collect()
}

/// The per-shard DRAIN LOOP (COORDINATOR.md #107): consume cross-shard work for the keys
/// THIS shard owns, run each unit against this shard's thread-locals, and reply.
///
/// Spawned once per shard on the shard's LocalSet by the bootstrap (alongside the accept
/// loop), parameterized by `ctx` (the shard's [`ServerContext`], for the admission budget
/// / policy generation / databases / boot policy name). It loops until every [`Inbox`]
/// sender is dropped (server shutdown), running [`run_remote`] per unit and sending the
/// reply on the unit's oneshot (a dropped receiver -- the home connection went away -- is
/// ignored).
///
/// ## Borrow discipline
///
/// NO `RefCell` borrow is held across the `rx.recv().await`: [`run_remote`] is a
/// synchronous call that acquires + releases every per-shard borrow before returning, so
/// when the loop suspends on `recv()` nothing of this shard's state is borrowed and an
/// interleaved connection task can borrow freely (the same contract the expiry timer
/// follows). See the module docs.
// This is the per-shard boot sequence + the steady-state AND post-shutdown drain loops in one
// function (they share every captured handle).
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub async fn run_drain_loop(
    shard_index: usize,
    mut rx: mpsc::Receiver<ShardWork>,
    ctx: ServerContext,
    inbox: Inbox,
    persist: Option<Arc<crate::persist::PersistState>>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    ready: Option<Arc<crate::metrics_http::ReadyState>>,
    arrival: Option<Arc<crate::live_upgrade::new::Arrival>>,
    replication: Option<Arc<crate::replication::Setup>>,
) {
    // The runtime TIMER seam (ADR-0003) the shutdown-flag poll below arms; imported at the top of
    // the fn (not mid-body) so clippy's items-after-statements stays happy.
    use ironcache_runtime::Runtime;
    // Shard 0 makes the save when the server stops. The others and the main thread wait for it, so they
    // have to hear from it even if this function returns early.
    let shard_zero = persist
        .as_ref()
        .filter(|_| shard_index == 0)
        .map(|persist| crate::final_save::ShardZero::new(Arc::clone(persist)));
    if let Some(persist) = persist.as_ref() {
        crate::serve::adopt_persist(persist);
    }
    // Bring up THIS shard's background tasks AT SHARD BOOT (COORDINATOR.md #107): lazily
    // init the per-shard handles + spawn the active-expiry timer ONCE. The drain loop is
    // spawned on the shard's LocalSet, so this is the shard-boot hook a connectionless
    // (but key-owning) shard needs -- a shard can now own keys without ever accepting a
    // connection, so its expiry timer must start here, not on first connection. Idempotent
    // (guarded), so the serve loop calling it again per connection is harmless.
    // Adopt THIS shard's metrics cell (OBSERVABILITY.md, #152) BEFORE `ensure_shard_started`
    // builds the `ShardState` (whose `ShardCounters` must wrap the adopted cell). A no-op when
    // the `/metrics` endpoint is disabled (`metrics_registry` is `None`).
    crate::serve::adopt_metrics_cell(ctx.metrics_registry.as_ref(), shard_index);
    // Adopt the shared process-global allocator-memory gauge (PROD-SAFETY #1/#2) at shard boot so a
    // key-owning shard's expiry tick publishes the live jemalloc figure even if it never accepts a
    // connection. A no-op once adopted; the figure feeds the maxmemory admission gate.
    crate::serve::adopt_process_memory_gauge(&ctx.process_memory);
    crate::serve::ensure_shard_started(&ctx, &inbox, shard_index);

    // THE DATA of this shard, BEFORE the drain loop services any remote work and before the shard accepts
    // connections (the drain loop is spawned ahead of the accept loop). In a live upgrade the old process
    // sends it. Otherwise, when a data_dir is configured (#58), this shard loads ITS OWN keys from the
    // committed snapshot; a missing / torn / wrong-version file loads NOTHING. The store borrow is taken +
    // released inside the synchronous call (no `.await` held across it).
    if let Some(arrival) = &arrival {
        arrival.take_over(&ctx, shard_index);
    } else if let Some(persist) = &persist {
        load_shard_on_boot(&ctx, persist, shard_index);
    }
    if let Some(persist) = persist.as_ref().filter(|_| shard_index == 0) {
        // LASTSAVE seed (durability footgun fix #2): once, on shard 0, seed the node-level last-save
        // time from the LOADED snapshot's `dump.manifest` save timestamp, so `LASTSAVE` and the INFO
        // `rdb_last_save_time` reflect the on-disk snapshot the node booted from instead of `0` (an
        // operator's "snapshot stale" monitor would otherwise misfire the instant the node boots). A
        // missing / torn manifest (nothing loaded) leaves it at `0`. Shard 0 is the single seed point
        // (one manifest read), mirroring shard 0 hosting the periodic-save timer. After a live upgrade
        // the time is there already: all of it was saved.
        persist.seed_last_save_from_manifest();
        // The PERIODIC SAVE timer (#58 save policy) is hosted on SHARD 0 only (one timer per node,
        // not N). It is spawned whenever PERSISTENCE is enabled (a data_dir exists) and reads the
        // LIVE save policy from the runtime overlay (`ctx.runtime.save_policy()`) each tick, so a
        // runtime `CONFIG SET save "900 1"` takes effect even on a node booted with the policy OFF
        // (the durability footgun fix: the policy is no longer frozen at boot). While the policy is
        // OFF (interval 0) the loop just idles on a coarse poll and never saves, so a default
        // persistence-off node (no data_dir -> no PersistState) still has NO timer at all. Shard
        // 0's executor (this drain loop) is the natural home-core host for the fan-out (it OWNS the
        // inbox passed here).
        spawn_periodic_save(ctx.clone(), inbox.clone(), Arc::clone(persist));
    }
    // Mark this shard's data complete: a stop before that has nothing to save. TMPFS HANDOFF CLEANUP
    // (#390): the shard that drives the node-wide countdown to zero removes the ephemeral tmpfs handoff
    // staging dir (a no-op unless THIS boot loads from tmpfs). Placed AFTER the shard-0 seed above, so the
    // durable LASTSAVE seed reads the staging manifest BEFORE cleanup can remove it (shard 0's decrement
    // is required for the count to reach zero, so the seed always precedes any cleanup).
    if let Some(persist) = &persist {
        persist.note_shard_loaded();
    }
    // READINESS SIGNAL (OBSERVABILITY.md, #152): this shard has now finished its load-on-boot --
    // either it has got its data above, or there was none (persistence off). Decrement the per-shard readiness
    // countdown so `/readyz` reports 200 only AFTER every shard reaches this point, never while a
    // snapshot restore is still in flight (k8s would otherwise route to an empty/partial keyspace).
    // This MUST come after the load above and before the drain loop services any work. `None` when
    // the metrics endpoint is off (a no-op).
    if let Some(ready) = ready.as_ref() {
        ready.signal_shard_loaded();
    }
    // From now on other nodes can have a copy of what is here, and this shard can have one of another node. Only
    // in raft mode the nodes agree on who has a copy of whom.
    if let Some(setup) = &replication {
        crate::replication::start(&ctx, &inbox, shard_index, persist.clone(), setup);
    }
    // A new cluster begins with the nodes and slots of the configuration, if it names any. One shard sees to
    // that for the node.
    if shard_index == 0 {
        if let (Some(cluster), Some(raft), Some(topology)) = (
            ctx.cluster.clone(),
            ctx.raft.clone(),
            ctx.boot.cluster_topology.as_ref(),
        ) {
            crate::turnkey_bootstrap::spawn_on_shard(cluster, raft, topology);
        }
    }
    // THE STOP (#139, SHUTDOWN.md). Every shard looks at the shutdown flag on each turn of this loop, a
    // single relaxed load, so that steady traffic cannot hide it. With persistence, shard 0 then starts
    // the save before the end, and every shard goes on serving its inbox until that save is over,
    // because the save needs all of them. Without persistence they stay for a moment, so that commands
    // still under way get their answer.
    let rt = ironcache_runtime::TokioRuntime::new();
    // The flag is looked at after this time at the latest (through the runtime timer SEAM, ADR-0003).
    let poll = std::time::Duration::from_millis(20);
    // Without persistence: leave after ~120 ms without work, or ~1 s of such pauses in all.
    let idle_gap_ticks: u32 = 6;
    let hard_cap_ticks: u32 = 50;
    let (mut idle_ticks, mut total_ticks): (u32, u32) = (0, 0);
    let mut stopping = false;
    loop {
        if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
            if shard_index == 0 && !stopping {
                // Clients that wait in a blocking command would hold up the stop.
                ctx.clients.nudge_all();
            }
            let leave = match &persist {
                Some(persist) => {
                    if let Some(shard_zero) = shard_zero.as_ref().filter(|_| !stopping) {
                        shard_zero.start(&inbox, &ctx);
                    }
                    persist.final_save.is_over()
                }
                None => idle_ticks >= idle_gap_ticks || total_ticks >= hard_cap_ticks,
            };
            if leave {
                return;
            }
            stopping = true;
        }
        tokio::select! {
            maybe = rx.recv() => {
                match maybe {
                    Some(work) => {
                        idle_ticks = 0;
                        // A `Batch` (#674) runs its requests in order, each followed up on its own, and
                        // sends one reply Vec back. An `__ICSAVE` runs OFF the drain loop (the #676
                        // HOL-block fix) so this loop keeps draining cross-shard hops during the save.
                        process_shard_work(&ctx, &inbox, shard_index, work);
                    }
                    // All senders dropped (the process is already tearing down): stop the loop.
                    None => return,
                }
            }
            () = rt.timer(poll) => {
                if stopping {
                    idle_ticks = idle_ticks.saturating_add(1);
                    total_ticks = total_ticks.saturating_add(1);
                }
            }
        }
    }
}

/// Process ONE received [`ShardWork`] on the owning shard's drain loop: run its request(s), send the
/// reply, and follow up ([`follow_up`]). A `Batch` (#674) runs each request IN ORDER and follows it up
/// before the next one, collects one [`ShardReply`] per request, and sends the `Vec` back once. The final
/// DATA STATE, the wire bytes, and every counter/keyspace event are identical to N `Single`s.
///
/// Work that has to wait for a transaction's locks does so in a task of its own. The loop itself must
/// never wait for a lock: everything behind it would be stuck, down to the requests of other
/// transactions, and two shards could end up waiting for each other. Nothing is reordered by that: a
/// connection has at most one piece of work on its way to a shard.
fn process_shard_work(ctx: &ServerContext, inbox: &Inbox, shard_index: usize, work: ShardWork) {
    if locks::in_use() {
        let touches = work.touches();
        if locks::blocked(&touches) {
            let (ctx, inbox) = (ctx.clone(), inbox.clone());
            ironcache_runtime::TokioRuntime::new().spawn_on_shard(async move {
                let held = locks::take(touches).await;
                run_shard_work(&ctx, &inbox, shard_index, work, Some(&held), false);
            });
            return;
        }
    }
    run_shard_work(ctx, inbox, shard_index, work, None, false);
}

/// Run a piece of work whose turn it is. `held` are the locks it has waited for.
///
/// What a session sends (`in_session`) runs even if the shard has stopped to take writes in the
/// meantime. The session was let in before that, and it must not end halfway. Whoever stops the writes
/// has to wait for it.
///
/// A session has locks too, but it does not say so here (`held` is `None`). So they keep off the clients
/// that wait for what it brings, until it is over.
pub(crate) fn run_shard_work(
    ctx: &ServerContext,
    inbox: &Inbox,
    shard_index: usize,
    work: ShardWork,
    held: Option<&Held>,
    in_session: bool,
) {
    match work {
        ShardWork::Single { request, db, reply } => {
            // #676 HOL-BLOCK FIX: `__ICSAVE` runs the whole per-shard
            // save (freeze + await the off-core persist thread). Awaiting it INLINE here PARKED this
            // shard's drain loop for the ENTIRE save wall-time, so every cross-shard HOP queued to this
            // shard stalled ~the save duration (measured: during-save p99.9 ~= save wall-time; ~7/8 of
            // commands are hops in the default round-robin-accept config, and `fan_out_save` parks EVERY
            // sibling at once). SPAWN the save off the drain loop (`spawn_on_shard` = spawn_local -> SAME
            // shard thread + thread-locals) so the loop returns to `rx.recv()` and keeps draining hops
            // while the save runs concurrently. The freeze (the point-in-time cut) still runs
            // synchronously at the top of `save_shard_local`; the `reply` oneshot is MOVED into the task
            // so the home core's gather still receives this shard's manifest entry. SaveGuard
            // serialization + the manifest-last commit are unaffected: the home awaits EVERY per-shard
            // reply before committing, and the next save cannot start until this reply frees the guard,
            // so a shard never has two saves in flight. A save changes nothing, so there is nothing to
            // follow up on this path.
            //
            // This also goes for the save before the exit: the drain loop stays until it is over, so the
            // task is not cut off.
            if crate::serve::ascii_upper(request.command()) == crate::persist::ICSAVE {
                let ctx = ctx.clone();
                ironcache_runtime::TokioRuntime::new().spawn_on_shard(async move {
                    let r = run_local_save(&ctx, &request).await;
                    let _ = reply.send(r);
                });
                return;
            }
            let r = run_remote(ctx, &request, db, in_session);
            let _ = reply.send(r);
        }
        ShardWork::Batch {
            requests,
            db,
            reply,
        } => {
            let mut replies = Vec::with_capacity(requests.len());
            for request in &requests {
                replies.push(run_remote(ctx, request, db, in_session));
                // The next one must not get what a client is waiting for.
                follow_up(ctx, inbox, shard_index, held);
            }
            let _ = reply.send(replies);
        }
        ShardWork::Transaction {
            watched,
            db,
            commands,
            reply,
        } => {
            let done = run_transaction(ctx, &watched, db, &commands, in_session);
            let _ = reply.send(done);
        }
        ShardWork::Session(join) => crate::session::join(ctx, inbox, shard_index, *join),
        ShardWork::Step(step) => {
            // Only a session sends one that writes, so it needs no check either.
            debug_assert!(in_session || !step.touches.writes());
            step.run(ctx);
        }
        ShardWork::Watch { db, keys, reply } => {
            if let Err(entries) = reply.send(watch_here(ctx, db, &keys)) {
                // The client is gone.
                this_shards_store(ctx).borrow_mut().unwatch(&entries);
            }
        }
        ShardWork::Unwatch(entries) => this_shards_store(ctx).borrow_mut().unwatch(&entries),
        ShardWork::Wait(wait) => {
            let total = inbox.len();
            let index = shard_index;
            wait.run(ctx, ShardId { index, total });
        }
        ShardWork::StopWaiting(place) => crate::blocking::leave(place),
        ShardWork::OnBehalf(client, work) => {
            tracking::on_behalf(client, || {
                run_shard_work(ctx, inbox, shard_index, *work, held, in_session);
            });
            return;
        }
        ShardWork::Track {
            client,
            tracking,
            done,
        } => {
            tracking::set(&client, tracking.as_deref());
            let _ = done.send(());
        }
        ShardWork::LiveUpgrade(task) => {
            ironcache_runtime::TokioRuntime::new().spawn_on_shard(task.run(ctx.clone()));
        }
        ShardWork::Replicate(connection) => {
            let (ctx, inbox) = (ctx.clone(), inbox.clone());
            let serve = crate::replication::source::serve(ctx, inbox, shard_index, *connection);
            ironcache_runtime::TokioRuntime::new().spawn_on_shard(serve);
        }
        ShardWork::Leave(done) => {
            let (ctx, inbox) = (ctx.clone(), inbox.clone());
            let (index, total) = (shard_index, inbox.len());
            ironcache_runtime::TokioRuntime::new().spawn_on_shard(async move {
                crate::replication::give_place_away(&ctx, &inbox, ShardId { index, total }).await;
                let _ = done.send(());
            });
        }
    }
    follow_up(ctx, inbox, shard_index, held);
}

/// Do on this shard what follows from a command or whatever else has changed its data: clients that wait
/// for an element get it, and those who listen to the keyspace hear what has happened.
///
/// Everything that can change data calls this when it is done, before another command gets its turn, and
/// before it gives back the locks it has (`held`). Then nobody is faster than a client that has waited.
///
/// Mostly there is nothing to do, and this is two thread-local reads.
pub(crate) fn follow_up(
    ctx: &ServerContext,
    inbox: &Inbox,
    shard_index: usize,
    held: Option<&Held>,
) {
    crate::blocking::serve_waiting(ctx, inbox, shard_index, held);
    publish_pending_keyspace_events(inbox, shard_index);
}

/// The store of the shard this runs on.
pub(crate) fn this_shards_store(ctx: &ServerContext) -> Rc<RefCell<ShardStoreImpl>> {
    shard_store(
        ctx.databases,
        ctx.info.maxmemory_policy,
        crate::serve::scan_reserved_bits(ctx.shards),
    )
}

/// Start watching `keys`, which are on this shard, for a client in the database `db`.
pub(crate) fn watch_here(ctx: &ServerContext, db: u32, keys: &[bytes::Bytes]) -> Vec<WatchEntry> {
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    let store = this_shards_store(ctx);
    let mut store = store.borrow_mut();
    keys.iter()
        .map(|key| store.watch_snapshot(db, key, now))
        .collect()
}

/// Whether a client's watch on `watched`, keys of this shard, has caught a change. If the slot of a key has moved, that is
/// one, too: whoever has it now does not tell this node what happens to the key.
pub(crate) fn has_changed(ctx: &ServerContext, watched: &[WatchEntry]) -> bool {
    if watched.is_empty() {
        return false;
    }
    // Without Raft, whoever moves a slot by hand also removes its keys.
    let map = ctx.cluster.as_deref().filter(|_| ctx.raft.is_some());
    if map.is_some_and(|map| watched.iter().any(|entry| !map.owns(key_slot(&entry.key)))) {
        return true;
    }
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    let store = this_shards_store(ctx);
    let mut store = store.borrow_mut();
    watched.iter().any(|entry| store.watch_is_dirty(entry, now))
}

/// Whether this shard can run a transaction now, or its part of one, or of a command that needs several
/// shards. That is asked once, before any of it runs. What is let in runs to its end: it is not refused
/// halfway, whatever happens to the shard in the meantime.
///
/// `touches` tells what it touches here, and `room` about how many bytes of data it adds.
pub(crate) fn let_in(
    ctx: &ServerContext,
    touches: impl Fn() -> LockSet,
    room: impl FnOnce() -> u64,
    watched: &[WatchEntry],
) -> Result<(), Refusal> {
    may_run(ctx, touches)?;
    // This comes before the watched keys, as in Redis: they may be evicted here.
    if ctx.maxmemory() > 0 && !make_room(ctx, room()) {
        return Err(Refusal::OutOfMemory);
    }
    if has_changed(ctx, watched) {
        return Err(Refusal::Changed);
    }
    Ok(())
}

/// Make room on this shard for about `room` bytes of data. Returns whether they may be added.
pub(crate) fn make_room(ctx: &ServerContext, room: u64) -> bool {
    if room == 0 {
        return true;
    }
    ironcache_config::notify::set_command_flags(ctx.runtime.notify_flags());
    let env = shard_env();
    let mut env = env.borrow_mut();
    let now = UnixMillis(env.now_unix_millis());
    let store = this_shards_store(ctx);
    let mut store = store.borrow_mut();
    let state = shard_state();
    let mut state = state.borrow_mut();
    let generation = &mut state.last_policy_generation;
    maybe_hot_swap_policy(&ctx.runtime, &mut *env, &mut *store, generation);
    let mut deltas = CounterDeltas::default();
    let made = admit(ctx, &mut *store, now, room, &mut deltas);
    state.counters.apply(deltas);
    made.is_ok()
}

/// Run `commands`, a transaction or a part of one, on this shard, which owns all their keys, with nothing
/// in between. They all see the same time, like the commands of a transaction that stays on the client's
/// own shard. They run if they are [`let_in`], and in a session (`in_session`) they have been already.
///
/// The caller has to follow this up ([`follow_up`]).
pub(crate) fn run_transaction(
    ctx: &ServerContext,
    watched: &[WatchEntry],
    db: u32,
    commands: &[Request],
    in_session: bool,
) -> Result<Vec<Value>, Refusal> {
    if !in_session {
        let touches = || LockSet::of_all(commands);
        let room = || {
            let each = commands
                .iter()
                .map(|request| room_needed(&crate::serve::ascii_upper(request.command()), request));
            each.sum()
        };
        let_in(ctx, touches, room, watched)?;
    }
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    let replies = commands
        .iter()
        .map(|request| run_keyed_at(ctx, request, db, now, true).value);
    Ok(replies.collect())
}

/// Run ONE unit of remote keyed work against THIS shard's thread-local state, returning
/// the reply + the deltas it produced (already folded into this shard's counters).
///
/// This is the synchronous heart of the drain loop: it lazily inits + BRIEFLY borrows
/// this shard's thread-local ENV / STORE / ShardState (the SAME accessors
/// `handle_request` uses, so the per-shard lazy-init is shared), reads `now` from THIS
/// shard's Env clock (the determinism seam, ADR-0003 -- NOT a home-supplied now), runs
/// [`dispatch_remote_keyed`], folds the resulting [`CounterDeltas`] into THIS shard's
/// counters (the data lives here, so the data counters live here too), and returns the
/// reply + a COPY of the deltas (so the home core can avoid double-counting).
///
/// Every borrow is taken and dropped inside this function: nothing escapes to be held
/// across the caller's `.await` (the no-borrow-across-await contract).
fn run_remote(ctx: &ServerContext, request: &Request, db: u32, in_session: bool) -> ShardReply {
    // INTERNAL `__ICPUBLISH <channel> <payload>` (SERVER_PUSH.md #20, PR 91a): the cross-shard
    // PUBLISH fan-out. It touches the per-shard SUBSCRIPTION table, NOT the store/env, so
    // it is handled BEFORE any store borrow and produces NO counter deltas (a PUBLISH is not a
    // keyed write). Delivery is synchronous non-blocking `try_send` (see `run_local_publish`),
    // so no RefCell borrow is held across an `.await` (the drain loop's no-borrow-across-await
    // contract). It returns the count of LOCAL subscribers that received the message; the home
    // core SUMS the per-shard counts into the PUBLISH integer reply.
    if crate::serve::ascii_upper(request.command()) == ironcache_server::ICPUBLISH {
        return ShardReply {
            value: run_local_publish(request),
            deltas: CounterDeltas::default(),
        };
    }

    // INTERNAL `__ICSPUBLISH <channel> <payload>` (#410): the cross-shard SHARDED PUBLISH
    // fan-out, the SPUBLISH analog of `__ICPUBLISH`. Delivers to THIS shard's LOCAL shard-channel
    // subscribers (NO pattern delivery) and returns the local receiver count; the home core SUMS
    // the per-shard counts into the SPUBLISH integer reply. Same no-store / no-deltas /
    // no-borrow-across-await contract as `__ICPUBLISH`.
    if crate::serve::ascii_upper(request.command()) == ironcache_server::ICSPUBLISH {
        return ShardReply {
            value: run_local_spublish(request),
            deltas: CounterDeltas::default(),
        };
    }

    // NOTE: `__ICSAVE` is NOT handled here. A shard waits for the thread that writes its file, so that is
    // an ASYNC unit, and [`run_shard_work`] gives it a task of its own BEFORE this synchronous `run_remote`
    // is reached (the async [`run_local_save`]). Keeping `run_remote` fully SYNCHRONOUS keeps the
    // hot cross-shard keyed / whole-keyspace path off the async state machine; only the save path is
    // async. A stray `__ICSAVE` reaching here would fall through to the keyed dispatcher, which
    // defensively refuses a mis-routed internal verb -- but `run_shard_work` intercepts it first.

    // INTERNAL `__ICPUBSUB <subcommand> [args]` (SERVER_PUSH.md #20, PR 91b): the cross-shard
    // PUBSUB-introspection gather. Like `__ICPUBLISH` it touches ONLY the per-shard SUBSCRIPTION
    // table (read-only) and produces NO counter deltas (introspection is not a keyed write), so it
    // is handled BEFORE any store borrow. It returns THIS shard's local partial (channels with a
    // local sub / per-channel local counts / local patterns); the home core MERGES the partials.
    if crate::serve::ascii_upper(request.command()) == ironcache_server::ICPUBSUB {
        return ShardReply {
            value: run_local_pubsub(request),
            deltas: CounterDeltas::default(),
        };
    }

    // INTERNAL `__ICEXISTS <key>` (HA-6 online slot migration on a MULTI-SHARD node,
    // COORDINATOR.md #107): the cross-shard PRESENCE query. The migration SOURCE shard's ASK
    // decision needs to know whether a migrating-slot key is still PRESENT on the shard that
    // OWNS it, which on a multi-shard node may be a SIBLING of the
    // accept shard. This runs a PURE `contains_live` read against THIS shard's store: it never
    // reaps the key, fires a hook, or folds a counter (so NO deltas, like the pub/sub verbs),
    // exactly the cold-redirect-safe semantics of the local `contains_live`. It reads `now` from
    // THIS shard's Env clock (the determinism seam, ADR-0003 -- the owning shard's wall clock,
    // not a home-supplied timestamp) and borrows the store read-only, both taken + released
    // inside this synchronous call (the no-borrow-across-await contract). It replies `:1` when
    // the key is present-and-live here, else `:0` (a malformed `__ICEXISTS` with no key -> `:0`).
    if crate::serve::ascii_upper(request.command()) == ironcache_server::ICEXISTS {
        let present = request.args.get(1).is_some_and(|key| {
            let env = shard_env();
            let store_rc = shard_store(
                ctx.databases,
                ctx.info.maxmemory_policy,
                crate::serve::scan_reserved_bits(ctx.shards),
            );
            let now = UnixMillis(env.borrow().now_unix_millis());
            // A SHORT read-only borrow that drops before this closure returns; no `.await` runs
            // while it is held (this whole `run_remote` is synchronous).
            store_rc.borrow().contains_live(db, key.as_ref(), now)
        });
        return ShardReply {
            value: Value::Integer(i64::from(present)),
            deltas: CounterDeltas::default(),
        };
    }

    // Lazily init + clone the per-shard handles (Rc clones, cheap), exactly as
    // serve_connection / handle_request do. These accessors are the shared per-shard
    // lazy-init, so the drain loop and the connection tasks see the SAME store/env.
    let env = shard_env();
    let store_rc = shard_store(
        ctx.databases,
        ctx.info.maxmemory_policy,
        crate::serve::scan_reserved_bits(ctx.shards),
    );
    let state_rc = shard_state();

    // Read `now` once from THIS shard's wall clock (ADR-0003: the determinism seam is the
    // owning shard's Env, not a home-supplied timestamp), via a SHORT shared borrow that
    // drops before the mutable store borrow below (distinct RefCells, no alias).
    let now = UnixMillis(env.borrow().now_unix_millis());

    // Copy the shard's last-seen policy generation OUT into a local so dispatch can take
    // `&mut` it without holding a state_rc borrow across the store borrow (mirrors
    // handle_request's discipline; the rollup closure does not exist here, but the
    // separate-borrow discipline is identical).
    let mut shard_generation = state_rc.borrow().last_policy_generation;

    // Pick the per-shard dispatcher by command class. KEYED commands (single/multi) run
    // the full keyed path (policy hot-swap + active drain + admission gate); WHOLE-KEYSPACE
    // partials (the scatter-gather fan-out, COORDINATOR.md #107) run the lean keyspace path
    // (no admission/expiry: a count/iterate/flush/random is not a denyoom write). Anything
    // else never reaches the drain loop (the serve loop only enqueues those two classes);
    // dispatch_remote_* refuses a mis-routed command defensively.
    let cmd_upper = crate::serve::ascii_upper(request.command());

    // The router of another shard has sent this. It has asked before whether this node has the keys, but that may have
    // changed in the meantime. A session had its turn when it got its locks.
    if !in_session {
        let touches = || LockSet::of_all([request]);
        if let Err(refusal) = crate::replication::check(ctx, touches) {
            return ShardReply::refused(refusal.into_error());
        }
    }
    // -- NO WRITES AT THE MOMENT. That router has asked for this, too, but shards don't stop their writes at the same
    // instant, so the shard that has the key has to ask itself. Nothing that comes here is being queued in a MULTI (a
    // transaction's commands are sent once it runs), so the classifier runs with `in_multi = false` / no staged batch.
    // Reads pass straight through.
    if !in_session
        && crate::serve::is_shard_closed()
        && ironcache_server::request_is_write_for_pause(&cmd_upper, false, &[])
    {
        return ShardReply::refused(ErrorReply::loading());
    }

    // The internal whole-keyspace partials run `cmd_keyspace` / `db_len` reads over THIS shard's
    // partition, but are NOT in `spec_of`, so `classify` returns `AlwaysHome` for them; allow-list
    // them alongside the classified set: the two #371 slot-scans and the #531 `__ICINFOKEYSPACE`
    // per-db key-count gather for the node-wide INFO `# Keyspace`.
    let is_whole_keyspace = matches!(classify(&cmd_upper), CommandClass::WholeKeyspace)
        || cmd_upper == ironcache_server::ICCOUNTKEYSINSLOT
        || cmd_upper == ironcache_server::ICGETKEYSINSLOT
        || cmd_upper == ironcache_server::ICINFOKEYSPACE;

    let mut deltas = CounterDeltas::default();
    let lazy_expired;
    let value = {
        let mut store = store_rc.borrow_mut();
        // The Env is a SEPARATE RefCell from the store; the mutable borrow here (for the
        // RNG-drawing members + the policy hot-swap seed) does not alias the held
        // store borrow. `now` was read above from a distinct, now-dropped borrow.
        let mut env_ref = env.borrow_mut();
        let v = if is_whole_keyspace {
            // The whole-keyspace partial reads no generation; it runs the SAME
            // cmd_keyspace::* handlers against THIS shard's partition.
            dispatch_remote_whole_keyspace(&mut *env_ref, &mut *store, db, now, request)
        } else {
            dispatch_remote_keyed(
                ctx,
                &mut *env_ref,
                &mut *store,
                db,
                now,
                &mut shard_generation,
                &mut deltas,
                request,
                in_session,
            )
        };
        drop(env_ref);
        // Drain the lazy-backstop expiry the command produced (the store accumulates it
        // inside the primitives), folding it into expired_keys alongside the active drain,
        // exactly like handle_request.
        lazy_expired = store.take_lazy_expired();
        v
        // The store borrow DROPS here, before the state borrow below.
    };

    // Fold this command's deltas into THIS shard's counters (the data lives here) and
    // write back the possibly-advanced policy generation. The home core will NOT re-apply
    // these data deltas (it only attributes commands_processed for the issuing conn).
    {
        deltas.expired += lazy_expired;
        let mut st = state_rc.borrow_mut();
        if deltas != CounterDeltas::default() {
            st.counters.apply(deltas);
        }
        // COORDINATOR HOP OBSERVABILITY (#556, the #517 zero-hop measurement harness): THIS shard
        // just SERVED a peer's cross-shard request off its inbox (a remote keyed or whole-keyspace
        // unit -- the pure-infra verbs `__ICPUBLISH`/`__ICEXISTS`/`__ICSAVE`/... returned earlier and
        // are not client requests). ONE relaxed atomic on the borrow the drain path ALREADY takes, so
        // no new alloc / clock / lock. Symmetric with the home shard's `hops_sent` bump in
        // `route_and_dispatch`; an operator sees how much work each shard does FOR its peers.
        st.counters.on_hop_served();
        st.last_policy_generation = shard_generation;
    }

    ShardReply { value, deltas }
}

/// Run a [`CommandClass::WholeKeyspace`](ironcache_server::CommandClass) command's PARTIAL
/// against THIS (home) shard's thread-local state, SYNCHRONOUSLY, returning the home
/// shard's [`ShardReply`] (COORDINATOR.md #107, the whole-keyspace fan-out). This is the
/// `local` closure [`fan_out_all`] runs for the home shard -- the home core does NOT
/// round-trip its OWN partial through its channel; it runs it inline, exactly like the
/// single-key local fast path.
///
/// It reads `now` from THIS shard's Env clock (the determinism seam, ADR-0003) and runs
/// the SAME [`dispatch_remote_whole_keyspace`] the remote shards run, so the home shard's
/// partial is byte-identical to every other shard's. Whole-keyspace partials produce no
/// counter deltas to fold (a count/iterate/flush/random is not counted), so the returned
/// [`ShardReply`] carries default deltas. Every per-shard borrow is taken + released inside
/// this synchronous call (the no-borrow-across-await contract; the caller awaits remote
/// replies AFTER this returns).
pub fn run_local_whole_keyspace(ctx: &ServerContext, request: &Request, db: u32) -> ShardReply {
    let env = shard_env();
    let store_rc = shard_store(
        ctx.databases,
        ctx.info.maxmemory_policy,
        crate::serve::scan_reserved_bits(ctx.shards),
    );
    let now = UnixMillis(env.borrow().now_unix_millis());
    let lazy_expired;
    let value = {
        let mut store = store_rc.borrow_mut();
        let mut env_ref = env.borrow_mut();
        let v = dispatch_remote_whole_keyspace(&mut *env_ref, &mut *store, db, now, request);
        drop(env_ref);
        // A whole-keyspace read may lazily expire keys it skips; drain + fold the backstop
        // count into THIS shard's expired_keys, exactly as run_remote / handle_request do.
        lazy_expired = store.take_lazy_expired();
        v
    };
    if lazy_expired > 0 {
        let state_rc = shard_state();
        state_rc.borrow_mut().counters.apply(CounterDeltas {
            expired: lazy_expired,
            ..CounterDeltas::default()
        });
    }
    ShardReply {
        value,
        deltas: CounterDeltas::default(),
    }
}

/// The SEND half of a cross-shard hop (COORDINATOR.md #107): build the oneshot, enqueue the
/// [`ShardWork`] to `inbox[target]`, and return the reply receiver WITHOUT awaiting it -- so a
/// PIPELINE of hops can be issued back-to-back (the owner is a single FIFO consumer that drains the
/// whole run) and their replies awaited together, collapsing N serialized round-trips into one. This is
/// the same enqueue-all-then-await-all shape [`fan_out_all`] already uses. Returns `None` if the owning
/// shard's receiver is gone (shutdown / shard died); the caller answers the hop with the
/// shard-unavailable error then ([`encode_hop_reply`]), rather than hang.
///
/// `send().await` applies the bounded-queue back-pressure (suspends only if the owner's queue is full).
///
/// The home core does NOT re-apply the reply's deltas (the owning shard already folded them into its own
/// counters); attributing the issuing connection's `commands_processed` is the router's job.
pub async fn dispatch_via_send_owned(
    inbox: &Inbox,
    target: usize,
    request: Request,
    db: u32,
) -> Option<oneshot::Receiver<ShardReply>> {
    let (tx, rx) = oneshot::channel::<ShardReply>();
    let work = ShardWork::Single {
        request,
        db,
        reply: tx,
    };
    inbox.send(target, work).await.then_some(rx)
}

/// The COALESCED send (#674): enqueue ONE [`ShardWork::Batch`] of `requests` (all for owning shard
/// `target`, all sharing `db`) and return the reply receiver -- one [`ShardReply`] per request, in
/// order. Collapses a run of same-shard pipelined hops from N messages+oneshots to ONE. `None` = the
/// owning shard's queue receiver is gone (shutdown / shard died); the drain encodes shard-unavailable
/// for every hop in the batch, IN ORDER. Same bounded-queue back-pressure as the single send.
pub async fn dispatch_batch_send(
    inbox: &Inbox,
    target: usize,
    requests: Vec<Request>,
    db: u32,
) -> Option<oneshot::Receiver<Vec<ShardReply>>> {
    let (tx, rx) = oneshot::channel::<Vec<ShardReply>>();
    let work = ShardWork::Batch {
        requests,
        db,
        reply: tx,
    };
    inbox.send(target, work).await.then_some(rx)
}

/// The receiver for a coalesced [`ShardWork::Batch`] (#674): one [`ShardReply`] per request, in order.
pub type BatchReceiver = oneshot::Receiver<Vec<ShardReply>>;

/// Encode ONE already-awaited, demuxed hop reply into `out` (the #674 coalescing drain): `Some(value)`
/// encodes it with `proto`; `None` (the owning shard was gone, or a short batch reply) encodes the
/// proto-shaped shard-unavailable error IN ORDER. The caller has already awaited the (batched) reply
/// and pulled this hop's `Value` out of it in wire order, so this is the pure encode step.
pub fn encode_hop_reply(value: Option<Value>, out: &mut Vec<u8>, proto: ProtoVersion) {
    match value {
        Some(v) => encode_into(out, &v, proto),
        None => encode_into(out, &Value::error(shard_unavailable_error()), proto),
    }
}

/// A SINGLE-TARGET cross-shard hop that returns the owning shard's reply [`Value`] (NOT
/// encoded), so the home core can POST-PROCESS it before encoding -- used by the
/// cross-shard SCAN, which hops to ONE shard per call (the current composite-cursor shard
/// index) and must REWRITE the returned inner cursor into the composite wire cursor before
/// encoding. On a send/await failure (the owning shard's drain loop is gone) it returns
/// the shard-unavailable error [`Value`] so the caller still produces a well-formed reply.
///
/// Like for every hop, the home core does NOT re-apply the reply's deltas (the owning
/// shard already folded them); the serve loop bumps the issuing connection's
/// `commands_processed` separately.
pub async fn dispatch_one_value(inbox: &Inbox, target: usize, request: &Request, db: u32) -> Value {
    let (tx, rx) = oneshot::channel::<ShardReply>();
    let work = ShardWork::Single {
        request: request.clone(),
        db,
        reply: tx,
    };
    // If the shard is gone, so is the sending end of the reply.
    let _ = inbox.send(target, work).await;
    match rx.await {
        Ok(reply) => reply.value,
        Err(_) => Value::error(shard_unavailable_error()),
    }
}

/// Run `request` on shard `owner`, which owns all its keys, and return the reply unencoded: right here
/// if that is this shard, else by a hop.
pub async fn run_on_owner(
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
    owner: usize,
    request: &Request,
    db: u32,
) -> Value {
    if owner == home.index {
        match inbox.turn(ctx, request).await {
            Ok(_turn) => run_local_keyed(inbox, ctx, request, db).value,
            Err(error) => Value::error(error),
        }
    } else {
        dispatch_one_value(inbox, owner, request, db).await
    }
}

/// CROSS-SHARD KEY-PRESENCE query (HA-6 online slot migration on a MULTI-SHARD node,
/// COORDINATOR.md #107): ask the shard that OWNS `key` whether it is PRESENT and LIVE, returning
/// the bool. This is the cross-shard counterpart of a local `contains_live`, reusing the EXACT
/// single-target hop mechanism a coordinated single-key op already uses ([`dispatch_one_value`]):
/// it builds an `__ICEXISTS <key>` request, enqueues it to `inbox[target]` (await-on-full
/// back-pressure), and awaits the owning shard's `:1` / `:0` reply.
///
/// ## Deadlock-free (the same reasoning as every other single-key cross-shard hop)
///
/// The migration SOURCE shard calls this from its serve loop (the cold migration redirect, BEFORE
/// holding any `RefCell` borrow -- the caller drops every store borrow before awaiting). The owning
/// shard's drain loop runs on a SEPARATE LocalSet / core and answers `__ICEXISTS` in [`run_remote`]
/// (a synchronous `contains_live` read that holds no borrow across an `.await`), so the awaiting
/// source shard never blocks the owner's progress and the owner never re-enters the source. This is
/// byte-for-byte the [`dispatch_one_value`] pattern that Stage 1 routing already
/// proved deadlock-free; the presence verb is just a different, side-effect-free unit of work.
///
/// On a dead owner shard (send error / cancelled oneshot, only at shutdown or a shard panic) it
/// returns `false` -- "treat as absent" -- so the SOURCE emits the SAFE, idempotent `-ASK` the
/// client retries (the pre-fix conservative behavior), never a wrong-owner serve.
pub async fn presence_via(inbox: &Inbox, target: usize, key: &[u8], db: u32) -> bool {
    let request = Request {
        args: vec![
            bytes::Bytes::from_static(ironcache_server::ICEXISTS),
            bytes::Bytes::copy_from_slice(key),
        ],
    };
    let (tx, rx) = oneshot::channel::<ShardReply>();
    let work = ShardWork::Single {
        request,
        db,
        reply: tx,
    };
    if inbox[target].send(work).await.is_err() {
        return false;
    }
    match rx.await {
        Ok(reply) => matches!(reply.value, Value::Integer(1)),
        Err(_) => false,
    }
}

/// SCATTER-GATHER a [`CommandClass::WholeKeyspace`](ironcache_server::CommandClass)
/// command across ALL `n_shards` shards and gather the per-shard replies, paired by shard
/// index (COORDINATOR.md #107, the whole-keyspace fan-out). The home core MERGES the
/// returned partials per command (DBSIZE sums, KEYS concatenates, FLUSH all-OK, RANDOMKEY
/// picks one); SCAN uses the single-target [`dispatch_one_value`] instead (it hops to ONE shard
/// per call, so fan-out is overkill for it).
///
/// The HOME shard (`home`) runs LOCALLY and SYNCHRONOUSLY via the `local` closure (the
/// caller runs `dispatch_remote_whole_keyspace` against the home thread-locals, like the
/// existing local fast path) -- it does NOT round-trip through the home shard's own
/// channel. Every OTHER shard gets a [`ShardWork`] (the same `request` + `db` + a oneshot)
/// and the home core awaits its reply with the usual await-on-full back-pressure. A shard
/// whose drain loop is gone (send error / oneshot cancelled, e.g. during shutdown) yields
/// a SHARD-UNAVAILABLE error reply for that shard rather than hanging or panicking; the
/// caller's merge surfaces it (FLUSH turns any error into a surfaced error; DBSIZE/KEYS
/// treat it as that shard contributing nothing -- documented at each merge site).
///
/// The returned vector is sorted by shard index `0..n_shards` (ordering is irrelevant for
/// DBSIZE/KEYS/FLUSH/RANDOMKEY but the deterministic order keeps the merge reproducible).
/// The requests are dispatched concurrently (all oneshots are created and enqueued, then
/// awaited), so a slow shard does not serialize the others beyond the await-on-full bound.
pub async fn fan_out_all(
    ctx: &ServerContext,
    inbox: &Inbox,
    request: &Request,
    db: u32,
    home: usize,
    local: impl FnOnce() -> ShardReply,
) -> Vec<(usize, ShardReply)> {
    let n_shards = inbox.len();
    let mut replies: Vec<(usize, ShardReply)> = Vec::with_capacity(n_shards);

    // Enqueue the work to every NON-home shard first (creating each oneshot), collecting
    // the receivers, so the shards process concurrently while the home core then runs its
    // OWN partial locally and finally gathers the remote replies in shard order.
    let mut pending: Vec<(usize, oneshot::Receiver<ShardReply>)> = Vec::with_capacity(n_shards);
    for target in 0..n_shards {
        if target == home {
            continue;
        }
        let (tx, rx) = oneshot::channel::<ShardReply>();
        let work = ShardWork::Single {
            request: request.clone(),
            db,
            reply: tx,
        };
        // Await-on-full back-pressure. A send error means the owning shard's receiver is
        // gone (shutdown / shard died): record a shard-unavailable reply for it directly
        // (no receiver to await) rather than hang.
        if inbox[target].send(work).await.is_err() {
            replies.push((target, shard_unavailable_reply()));
        } else {
            pending.push((target, rx));
        }
    }

    // The HOME shard's partial: run LOCALLY + SYNCHRONOUSLY on the home thread-locals (the
    // `local` closure), exactly like the single-key local fast path -- no self-channel hop.
    let reply = match inbox.turn(ctx, request).await {
        Ok(_turn) => local(),
        Err(error) => ShardReply::refused(error),
    };
    replies.push((home, reply));

    // Gather the remote replies. A cancelled oneshot (the owning shard's drain loop went
    // away after we enqueued) maps to a shard-unavailable reply, never a hang/panic.
    for (target, rx) in pending {
        match rx.await {
            Ok(reply) => replies.push((target, reply)),
            Err(_) => replies.push((target, shard_unavailable_reply())),
        }
    }

    // Sort by shard index so the merge is deterministic (irrelevant for DBSIZE/KEYS/FLUSH/
    // RANDOMKEY, but reproducible). n_shards is small (one per core), so this is cheap.
    replies.sort_by_key(|&(shard, _)| shard);
    replies
}

/// SCATTER a DIFFERENT sub-request to each participating shard concurrently and gather
/// the per-shard replies (COORDINATOR.md #107, Stage 2a -- the multi-key DATA fan-out).
///
/// This GENERALIZES [`fan_out_all`] (which broadcasts the SAME request to every shard)
/// to the multi-key case, where each shard must run a DIFFERENT sub-request (only the
/// keys that shard OWNS): `subreqs` is one `(shard_index, sub_request)` pair PER
/// PARTICIPATING shard (the caller groups the command's keys by owner and builds one
/// sub-request per shard that owns at least one key; a shard owning none is simply
/// absent from `subreqs`).
///
/// The entry whose `shard == home.index` runs LOCALLY + SYNCHRONOUSLY via the `local`
/// closure on the home thread-locals (mirroring [`fan_out_all`] / [`run_local_whole_keyspace`]
/// -- NO self-channel hop). Every OTHER entry is sent as a [`ShardWork`] (that shard's
/// sub-request + `db` + a oneshot) and the home core awaits all the replies concurrently
/// (all enqueued first, then awaited, with the usual await-on-full back-pressure). A dead
/// shard (send error / cancelled oneshot, only at shutdown / a shard panic) yields a
/// SHARD-UNAVAILABLE [`ShardReply`] for that shard rather than a hang.
///
/// Returns the `(shard_index, reply)` pairs in NO guaranteed order (the caller maps each
/// shard's reply back to the original key positions via the index bookkeeping it created
/// when it built `subreqs`, so ordering here is irrelevant -- unlike [`fan_out_all`],
/// which sorts by shard for a reproducible merge). The `local` closure runs SYNCHRONOUSLY
/// and returns before any `.await`, so NO `RefCell` borrow of the home thread-locals is
/// held across the awaits (the no-borrow-across-await contract, exactly as [`fan_out_all`]).
pub async fn fan_out_split(
    ctx: &ServerContext,
    inbox: &Inbox,
    home: ShardId,
    db: u32,
    subreqs: Vec<(usize, Request)>,
    local: impl FnOnce(&Request) -> ShardReply,
) -> Vec<(usize, ShardReply)> {
    let mut replies: Vec<(usize, ShardReply)> = Vec::with_capacity(subreqs.len());
    let mut pending: Vec<(usize, oneshot::Receiver<ShardReply>)> =
        Vec::with_capacity(subreqs.len());
    // The home shard's sub-request, deferred so its `local` closure runs AFTER every
    // remote sub-request is enqueued (so the shards process concurrently while the home
    // core then runs its own subset locally and finally gathers the remote replies).
    let mut home_subreq: Option<Request> = None;

    for (shard, req) in subreqs {
        if shard == home.index {
            // The home shard's subset: run it LOCALLY + SYNCHRONOUSLY below (no self hop).
            home_subreq = Some(req);
            continue;
        }
        let (tx, rx) = oneshot::channel::<ShardReply>();
        let work = ShardWork::Single {
            request: req,
            db,
            reply: tx,
        };
        // Await-on-full back-pressure. If the shard is gone, so is the sending end of its reply, and the
        // gather below records that.
        let _ = inbox.send(shard, work).await;
        pending.push((shard, rx));
    }

    // The HOME shard's subset (if it owns any key): run LOCALLY + SYNCHRONOUSLY on the
    // home thread-locals, exactly like the single-key local fast path -- no self-channel
    // hop. The closure returns before any await, so no borrow is held across the awaits.
    if let Some(req) = home_subreq {
        let reply = match inbox.turn(ctx, &req).await {
            Ok(_turn) => local(&req),
            Err(error) => ShardReply::refused(error),
        };
        replies.push((home.index, reply));
    }

    // Gather the remote replies. A cancelled oneshot (the owning shard's drain loop went
    // away after we enqueued) maps to a shard-unavailable reply, never a hang/panic.
    for (shard, rx) in pending {
        match rx.await {
            Ok(reply) => replies.push((shard, reply)),
            Err(_) => replies.push((shard, shard_unavailable_reply())),
        }
    }

    replies
}

/// Fan an `__ICSAVE` out to EVERY shard for a full cross-shard SAVE (#58), running the home
/// shard's part INLINE (no self-channel hop) and every other shard's off
/// its own drain loop. Returns the `(shard_index, reply)` pairs in NO guaranteed order (the caller
/// maps each shard's reply to its manifest entry by the index it built).
///
/// This mirrors [`fan_out_split`] structurally (enqueue every REMOTE sub-request first so the shards
/// save concurrently, then run the HOME shard's partial locally, then gather the remote replies), but
/// the home partial is the ASYNC [`run_local_save`] -- which awaits the thread that writes the file, so
/// that shard 0 services its OWN clients in the meantime too (the entire benefit for a
/// single-shard node) -- and a synchronous `FnOnce` local closure cannot express that await. NO
/// `RefCell` borrow is held across any await, exactly like `fan_out_split`'s no-borrow-across-await
/// contract.
///
/// A dead shard (send error / cancelled oneshot, only at shutdown / a shard panic) yields a
/// SHARD-UNAVAILABLE [`ShardReply`] for that shard rather than a hang.
pub async fn fan_out_save(
    ctx: &ServerContext,
    inbox: &Inbox,
    home: ShardId,
    db: u32,
    subreqs: Vec<(usize, Request)>,
) -> Vec<(usize, ShardReply)> {
    let mut replies: Vec<(usize, ShardReply)> = Vec::with_capacity(subreqs.len());
    let mut pending: Vec<(usize, oneshot::Receiver<ShardReply>)> =
        Vec::with_capacity(subreqs.len());
    // The home shard's __ICSAVE, deferred so its inline save runs AFTER every remote
    // sub-request is enqueued (so the shards save concurrently), exactly as fan_out_split orders it.
    let mut home_subreq: Option<Request> = None;

    for (shard, req) in subreqs {
        if shard == home.index {
            home_subreq = Some(req);
            continue;
        }
        let (tx, rx) = oneshot::channel::<ShardReply>();
        let work = ShardWork::Single {
            request: req,
            db,
            reply: tx,
        };
        // Await-on-full back-pressure; a send error means the owning shard's receiver is gone
        // (shutdown / shard died): record a shard-unavailable reply for it directly.
        if inbox[shard].send(work).await.is_err() {
            replies.push((shard, shard_unavailable_reply()));
        } else {
            pending.push((shard, rx));
        }
    }

    // The HOME shard saves its OWN partition INLINE (no self hop). It awaits the thread that writes the
    // file, so shard 0 services its clients during its own save too.
    if let Some(req) = home_subreq {
        replies.push((home.index, run_local_save(ctx, &req).await));
    }

    // Gather the remote replies. A cancelled oneshot (the owning shard's drain loop went away after
    // we enqueued) maps to a shard-unavailable reply, never a hang/panic.
    for (shard, rx) in pending {
        match rx.await {
            Ok(reply) => replies.push((shard, reply)),
            Err(_) => replies.push((shard, shard_unavailable_reply())),
        }
    }

    replies
}

/// Run ONE keyed sub-request's subset against THIS (home) shard's thread-local state,
/// SYNCHRONOUSLY, for the multi-key DATA fan-out (COORDINATOR.md #107, Stage 2a). This is
/// the `local` closure [`fan_out_split`] runs for the home shard: the home core does NOT
/// round-trip its OWN subset through its channel; it runs it inline, exactly like the
/// single-key local fast path and [`run_local_whole_keyspace`].
///
/// It is the byte-identical home-core counterpart of the per-shard [`run_remote`] keyed
/// path: it reads `now` from THIS shard's Env clock (the determinism seam, ADR-0003), runs
/// the SAME [`dispatch_remote_keyed`] every remote shard runs (so the home shard's subset
/// is byte-identical to a remote shard's), and FOLDS the produced [`CounterDeltas`] into
/// THIS shard's counters (the data the sub-MGET/sub-MSET touched lives here, so its data
/// counters live here too). The returned [`ShardReply`] carries a COPY of the deltas so a
/// future observability pass could attribute the home subset (the merge layer ignores
/// them, like every other home-core path). Every per-shard borrow is taken + released
/// inside this synchronous call (the no-borrow-across-await contract).
#[must_use]
pub fn run_local_keyed(
    inbox: &Inbox,
    ctx: &ServerContext,
    request: &Request,
    db: u32,
) -> ShardReply {
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    inbox.on_behalf(|| run_keyed_at(ctx, request, db, now, inbox.in_session))
}

/// [`run_local_keyed`] at a time the caller has read, for several commands that belong together, and that
/// may have been [`let_in`] together.
fn run_keyed_at(
    ctx: &ServerContext,
    request: &Request,
    db: u32,
    now: UnixMillis,
    let_in: bool,
) -> ShardReply {
    let env = shard_env();
    let store_rc = this_shards_store(ctx);
    let state_rc = shard_state();
    let mut shard_generation = state_rc.borrow().last_policy_generation;

    let mut deltas = CounterDeltas::default();
    let lazy_expired;
    let value = {
        let mut store = store_rc.borrow_mut();
        let mut env_ref = env.borrow_mut();
        let v = dispatch_remote_keyed(
            ctx,
            &mut *env_ref,
            &mut *store,
            db,
            now,
            &mut shard_generation,
            &mut deltas,
            request,
            let_in,
        );
        drop(env_ref);
        lazy_expired = store.take_lazy_expired();
        v
        // The store borrow DROPS here, before the state borrow below.
    };

    {
        deltas.expired += lazy_expired;
        let mut st = state_rc.borrow_mut();
        if deltas != CounterDeltas::default() {
            st.counters.apply(deltas);
        }
        st.last_policy_generation = shard_generation;
    }

    ShardReply { value, deltas }
}

/// Deliver an `__ICPUBLISH <channel> <payload>` to THIS shard's LOCAL subscribers and
/// return the count delivered as a [`Value::Integer`] (SERVER_PUSH.md #20, PR 91a). This is
/// the per-shard delivery the cross-shard PUBLISH fan-out runs on EVERY shard: the home shard
/// runs it LOCALLY via [`fan_out_publish`]'s closure (no self-channel hop), every other shard
/// runs it inside [`run_remote`] off the inbox.
///
/// It looks the channel up in this shard's [`crate::serve::shard_pubsub`] table and
/// `try_send`s a [`crate::pubsub::ServerPush::Message`] to each local subscriber (NEVER
/// `send().await`: a push must not block the publishing shard); a slow consumer past the
/// channel bound is SHED inside `ShardPubSub::deliver` (its sender dropped, so its serve loop
/// disconnects), keeping shard memory bounded. The borrow of the subscription table is taken +
/// released entirely within this SYNCHRONOUS call (try_send is non-blocking), so nothing is
/// held across the caller's `.await` (the no-borrow-across-await contract).
///
/// A malformed `__ICPUBLISH` (missing channel/payload) delivers to nobody and returns 0; the
/// coordinator only ever issues it well-formed (the PUBLISH arity is validated client-side).
///
/// PATTERN delivery (PR 91b): in addition to the exact `channel` subscribers, this also delivers
/// to every LOCAL pattern subscriber whose pattern `glob_match`es `channel` (a `pmessage`), via
/// [`crate::pubsub::ShardPubSub::deliver_patterns`] with the binary-safe Redis matcher. The
/// returned count is exact-channel + pattern receivers (a connection subscribed to BOTH the
/// exact channel AND a matching pattern is counted TWICE -- it receives BOTH a `message` and a
/// `pmessage`, Redis semantics, NO dedup). Both fan-outs hold the table borrow only across the
/// synchronous `try_send`s (no `.await` between borrow and release).
#[must_use]
pub fn run_local_publish(request: &Request) -> Value {
    let (Some(channel), Some(payload)) = (request.args.get(1), request.args.get(2)) else {
        return Value::Integer(0);
    };
    let push = crate::pubsub::ServerPush::Message {
        channel: channel.clone(),
        payload: payload.clone(),
    };
    let pubsub = crate::serve::shard_pubsub();
    let mut count = pubsub.borrow_mut().deliver(channel.as_ref(), &push);
    // Pattern subscribers: each matching pattern delivers a `pmessage` and counts toward the
    // PUBLISH receiver total IN ADDITION to the exact-channel delivery above (no dedup).
    count += pubsub.borrow_mut().deliver_patterns(
        channel.as_ref(),
        payload,
        ironcache_server::glob::glob_match,
    );
    Value::Integer(count)
}

/// Deliver an `__ICSPUBLISH <channel> <payload>` to THIS shard's LOCAL SHARD-channel subscribers
/// and return the count (#410), the SPUBLISH analog of [`run_local_publish`]. UNLIKE the regular
/// publish there is NO pattern delivery (sharded Pub/Sub has no PSSUBSCRIBE) and the SHARD-channel
/// table (`shard_channels`) is consulted, NOT `channels` -- so an SPUBLISH never reaches a regular
/// SUBSCRIBE subscriber. The table borrow is held only across the synchronous `try_send`s (no
/// `.await` between borrow and release). A malformed verb delivers to nobody and returns 0.
#[must_use]
pub fn run_local_spublish(request: &Request) -> Value {
    let (Some(channel), Some(payload)) = (request.args.get(1), request.args.get(2)) else {
        return Value::Integer(0);
    };
    let push = crate::pubsub::ServerPush::SMessage {
        channel: channel.clone(),
        payload: payload.clone(),
    };
    let pubsub = crate::serve::shard_pubsub();
    let count = pubsub.borrow_mut().deliver_shard(channel.as_ref(), &push);
    Value::Integer(count)
}

// #576 FROZEN-SLOT soundness: the shard hands its FROZEN slot tables to a dedicated persist OS thread,
// so what it ships MUST be `Send`. The store's Arc-wrapped slot-table type is `!Send` under EITHER
// index backend (#285: hashbrown or the dashtable feature's DashIndex -- both hold `Entry`, a `!Send`
// tagged `NonNull<u8>`, and inherit its autotraits), so the store wraps each frozen slot in
// `ironcache_store::FrozenSlot`, whose `unsafe impl Send` is justified by the backend-independent
// freeze invariant (a frozen slot's entries are de-facto immutable for the save -- every datapath
// write COWs via a DEEP `Arc::make_mut` clone first and the shared freq bump is gated off; see the
// `FrozenSlot` type doc). This static assertion pins that the shipped type IS `Send`, so a regression
// that broke the wrapper would fail HERE at compile time rather than as an `unsafe` footgun.
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<Vec<ironcache_store::FrozenSlot>>();
};

/// The parsed `__ICSAVE` request (#676): the shard index, the target snapshot dir, and what to write.
type IcsaveParsed = (u32, std::path::PathBuf, SaveMode);

/// Parse `__ICSAVE <save_unix_secs> <shard_index> <dir> <save_id> [delta_epoch]` (#676). The PRESENCE of
/// the delta epoch marks a delta save, onto the base `save_id`. Returns a malformed-request error `Value`
/// on any bad shape. The save timestamp arg is validated but unused here (`now` comes from the shard Env
/// clock, ADR-0003).
fn parse_icsave(request: &Request) -> Result<IcsaveParsed, Value> {
    let number = |arg: &bytes::Bytes| std::str::from_utf8(arg).ok()?.parse::<u64>().ok();
    let parsed = match request.args.get(1..).unwrap_or_default() {
        [secs, shard, dir, save_id, delta_epoch @ ..] if delta_epoch.len() <= 1 => (|| {
            number(secs)?;
            let shard = u32::try_from(number(shard)?).ok()?;
            let dir = std::path::PathBuf::from(String::from_utf8_lossy(dir).into_owned());
            let save_id = number(save_id)?;
            let mode = match delta_epoch.first() {
                None => SaveMode::Base { save_id },
                Some(delta_epoch) => SaveMode::Delta {
                    base_epoch: save_id,
                    delta_epoch: number(delta_epoch)?,
                },
            };
            Some((shard, dir, mode))
        })(),
        _ => None,
    };
    parsed.ok_or_else(|| {
        Value::error(ironcache_protocol::ErrorReply::err(
            "malformed __ICSAVE".to_owned(),
        ))
    })
}

/// Write ONE shard's save file for the decided mode (#676): the whole frozen keyspace as a BASE file, or
/// ONLY the changed keys (each a PUT of the frozen value or a TOMBSTONE) as a DELTA file. Returns the
/// manifest reply the home core collects. Runs ON the persist thread (the caller wraps it in
/// `catch_unwind`); touches only the frozen `Arc`s + the filesystem. The `Arc`s are released when it
/// returns, or when it panics.
fn write_shard_save(
    mode: SaveMode,
    frozen: Vec<ironcache_store::FrozenSlot>,
    changed: &ChangedKeys,
    shard_index: u32,
    now: UnixMillis,
    dir: &std::path::Path,
) -> std::io::Result<crate::persist::SaveReply> {
    match mode {
        SaveMode::Base { save_id } => {
            ironcache_persist::save_frozen_shard(frozen, shard_index, save_id, dir, now)
                .map(crate::persist::SaveReply::Base)
        }
        SaveMode::Delta {
            base_epoch,
            delta_epoch,
        } => {
            let id = (base_epoch, delta_epoch);
            ironcache_persist::save_frozen_delta(&frozen, changed, shard_index, id, dir, now)
                .map(crate::persist::SaveReply::Delta)
        }
    }
}

thread_local! {
    /// Who follows the store of this shard for the next delta of the snapshot (#676).
    static SNAPSHOT_FOLLOWER: Cell<Option<FollowerId>> = const { Cell::new(None) };
}

/// The keys that a delta has to write: those that have changed since the save before. It is empty for a
/// full save. In both cases the next delta begins here. `None` if a delta is not enough
/// ([`crate::persist::SaveReply::NeedsBase`]).
fn begin_snapshot(
    store: &mut ShardStoreImpl,
    mode: SaveMode,
    snapshot_deltas: bool,
) -> Option<ChangedKeys> {
    let follower = SNAPSHOT_FOLLOWER.get();
    match mode {
        SaveMode::Base { .. } => {
            if let Some(id) = follower {
                store.unfollow(id);
            }
            let id = snapshot_deltas.then(|| store.follow(BeginsWith::Everything));
            SNAPSHOT_FOLLOWER.set(id);
            Some(ChangedKeys::default())
        }
        SaveMode::Delta { .. } => {
            let id = follower?;
            store.changed_keys(id)?;
            Some(store.take_news(id)?.changed)
        }
    }
}

/// Run ONE shard's `__ICSAVE` against THIS shard's store (#58): write its whole partition, or what has
/// changed since the save before (#676), to a new file in the given directory. Returns the entry of that
/// file for the manifest ([`crate::persist::encode_save_reply`]). An I/O error becomes a proto error that the
/// home core surfaces as a failed SAVE.
///
/// ## The shard goes on serving (#576)
///
/// - FREEZE: the shard calls [`ShardStore::freeze`](ironcache_store::ShardStore::freeze), which
///   takes an `Arc` clone of every non-empty slot table (O(slots) atomic refcount bumps, NOT an
///   O(N-keys) copy). Returns a `Vec<FrozenSlot>`. A SHORT `borrow_mut`, dropped immediately.
/// - HAND OFF: the frozen slots move to a DEDICATED persist thread (`std::thread`, `ic-persist-<n>`),
///   which does ALL the O(N) work OFF the serving core: it encodes the entries one after the other and
///   writes them to the file through a small buffer ([`ironcache_persist::save_frozen_shard`]), so it needs
///   next to no memory. It touches ONLY the frozen `Arc`s + the filesystem, never a live shard cell.
/// - SERVE THROUGHOUT: while the persist thread runs, the shard task AWAITS the result on a
///   `tokio::sync::oneshot` (a cross-thread wake, NOT a blocking join), so the shard keeps serving.
///   Datapath reads share the frozen `Arc`s (a shared deref, no atomic); datapath writes COW a still
///   frozen slot on first touch (`Arc::make_mut`, a one-time ~0.7ms deep-clone per written slot) and
///   then mutate the fresh copy, so a write is NEVER visible in the concurrent save and NEVER touches a
///   pointee the persist thread reads. That thread lets go of each slot as soon as it has written it. From
///   then on a write to it needs no copy, and the old version of a copied one is freed.
/// - END: once the result arrives (success OR error -- both mean that the persist thread has let go of all
///   its `FrozenSlot`s), the shard takes note of that
///   ([`ShardStore::settle`](ironcache_store::ShardStore::settle)). From then on it counts uses of keys
///   everywhere again. It looks from time to time anyway, so nothing depends on it that this task gets here.
///
/// ## Consistency (#576): a per-shard POINT-IN-TIME as of the freeze
///
/// Because a write COWs a still-frozen slot before mutating it, the entries the persist thread reads are
/// IMMUTABLE for the save: a key written mid-save keeps its PRE-freeze value in the file (or is omitted if
/// newly created), while the live store keeps the new value. Cross-shard it stays FUZZY (each shard freezes
/// at its own instant), the accepted cache warm-start tradeoff (see [`ironcache_persist`]).
///
/// ## Crash-safety (#530): the manifest is written LAST
///
/// The persist thread writes only this shard's file (atomic tmp -> fsync -> rename). The manifest -- the
/// COMMIT POINT -- is written by the home core via [`ironcache_persist::SnapshotDir::commit`] only AFTER
/// every shard's reply (each returned only once its persist thread FINISHED its file write). So a crash
/// between the per-shard writes and the manifest leaves the PRIOR committed snapshot intact, and an
/// un-committed `.icss` (a cancelled/panicked save) is ignored by load and deleted by the next save. `now` is
/// read from THIS shard's Env clock (ADR-0003, the lazy-expiry basis); the save produces NO counter deltas.
///
/// ## The `save-backpressure-percent` knob (#578) has no effect
///
/// It stays settable (CONFIG), but there is no serving-side copy loop left that it could throttle.
async fn save_shard_local(ctx: &ServerContext, request: &Request) -> Value {
    let (shard_index, dir, mode) = match parse_icsave(request) {
        Ok(parsed) => parsed,
        Err(e) => return e,
    };

    let env = shard_env();
    let store_rc = shard_store(
        ctx.databases,
        ctx.info.maxmemory_policy,
        crate::serve::scan_reserved_bits(ctx.shards),
    );
    // `now` from THIS shard's wall clock (ADR-0003), a short borrow dropped immediately.
    let now = UnixMillis(env.borrow().now_unix_millis());

    // FREEZE (#576): Arc-clone every non-empty slot table (O(slots), no O(N-keys) copy), so the datapath
    // COWs a frozen slot on its first write. In the SAME borrow, take the names of the keys that have changed
    // since the save before, if this is a delta (#676): that way the two belong together. A SHORT
    // `borrow_mut`, dropped at the end of this block -- no store borrow is held across the await below.
    let (frozen, changed) = {
        let mut store = store_rc.borrow_mut();
        let Some(changed) = begin_snapshot(&mut store, mode, ctx.boot.snapshot_deltas) else {
            return crate::persist::encode_save_reply(&crate::persist::SaveReply::NeedsBase);
        };
        if matches!(mode, SaveMode::Delta { .. }) {
            // For an operator who wants to know whether deltas are worth it.
            tracing::info!(
                shard = shard_index,
                dirty_keys = changed.len(),
                live_keys = store.len(),
                "ironcache: this save writes only what has changed"
            );
        }
        (store.freeze(), changed)
    };

    // The oneshot carries the persist thread's save result (a BASE or DELTA manifest entry) back to
    // this shard task via a cross-thread wake (does NOT block the executor).
    let (done_tx, done_rx) = oneshot::channel::<std::io::Result<crate::persist::SaveReply>>();
    let dir_for_thread = dir.clone();
    // The `persist-cpu` knob (#589): which core(s) to pin THIS persist thread to. Cloned into the
    // closure so the pin is applied ON the persist thread (affinity is per-thread). Empty = the
    // default no-pin (float, byte-unchanged); a no-op on non-Linux (see `crate::affinity`).
    let persist_cpu_spec = ctx.boot.persist_cpu.clone();
    let spawned = std::thread::Builder::new()
        .name(format!("ic-persist-{shard_index}"))
        .spawn(move || {
            // #589: pin this persist thread to the configured dedicated persist core(s) BEFORE the
            // encode, so its off-core read+encode+fsync stops competing for a pinned datapath serving
            // core. A graceful no-op when the knob is unset (default) or on a non-Linux host; a bad
            // core just logs once and runs unpinned. Purely a scheduling action (ADR-0003 untouched).
            crate::affinity::apply_persist_pin(&persist_cpu_spec);
            // OFF the serving core: iterate the frozen slots, encode each entry, and write the file.
            // Touches ONLY the frozen `Arc`s (de-facto immutable for the save -- the datapath COWs before
            // any write) + the filesystem, never a live shard cell (ADR-0002 datapath isolation).
            //
            // #585: run the encode+write under `catch_unwind` so a panic here (an encode bug, a
            // filesystem edge) is LOGGED with its cause instead of surfacing to the shard only as an
            // opaque `RecvError`. On a panic the save fails (turned into an `io::Error`); the DURABLE
            // prior snapshot is intact (the manifest is written last), so this is a failed save, never
            // data loss. `AssertUnwindSafe` is sound: the caught closure only READS the frozen `Arc`s
            // (immutable for the save) + the filesystem, so a mid-encode unwind leaves no shared state
            // observably broken.
            //
            // The frozen `Arc`s move into it, so in any case they are released BEFORE the send below: by
            // the time the shard hears of the result, every live slot is back to strong_count 1.
            let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                write_shard_save(mode, frozen, &changed, shard_index, now, &dir_for_thread)
            })) {
                Ok(r) => r,
                Err(panic) => {
                    let cause = panic
                        .downcast_ref::<&str>()
                        .map(|s| (*s).to_string())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "non-string panic payload".to_string());
                    tracing::error!(
                        shard = shard_index,
                        cause = %cause,
                        "ic-persist thread panicked during save; save FAILED (durable prior snapshot intact)"
                    );
                    Err(std::io::Error::other(format!(
                        "persist thread panicked: {cause}"
                    )))
                }
            };
            // The receiver may be gone (this save task was cancelled at shutdown): the send error is
            // harmless -- the un-committed `.icss` is ignored by load (the manifest is written last).
            let _ = done_tx.send(result);
        });
    if let Err(e) = spawned {
        // The spawn consumed + dropped `frozen` (releasing the frozen `Arc`s).
        store_rc.borrow_mut().settle();
        return Value::error(ironcache_protocol::ErrorReply::err(format!(
            "save failed: cannot spawn persist thread: {e}"
        )));
    }

    // AWAIT the persist thread's atomic file-write result WITHOUT blocking the executor. The shard keeps
    // serving throughout: reads share the frozen `Arc`s, writes COW. A `RecvError` (the result sender
    // dropped) means the persist thread panicked -- surfaced as a failed save, not a hang.
    let result = done_rx.await;
    // END (#576). All three arms below mean the persist thread's closure has FULLY exited (it dropped
    // `frozen` and its `done_tx` before/at return).
    store_rc.borrow_mut().settle();
    match result {
        Ok(Ok(reply)) => crate::persist::encode_save_reply(&reply),
        Ok(Err(e)) => Value::error(ironcache_protocol::ErrorReply::err(format!(
            "save failed: {e}"
        ))),
        Err(_) => Value::error(ironcache_protocol::ErrorReply::err(
            "save failed: persist thread ended without a result",
        )),
    }
}

/// Run the HOME shard's `__ICSAVE` LOCALLY (#58), returning the home shard's [`ShardReply`]. This is the
/// async local step [`fan_out_save`] runs for the home shard: the home core does NOT round-trip its OWN save
/// through its channel; it runs the SAME [`save_shard_local`] as every remote shard, and serves its clients
/// just as they do while its persist thread writes. A save produces no counter deltas, so the reply carries
/// default deltas.
pub async fn run_local_save(ctx: &ServerContext, request: &Request) -> ShardReply {
    ShardReply {
        value: save_shard_local(ctx, request).await,
        deltas: CounterDeltas::default(),
    }
}

/// Load this shard's keys from the snapshot into its store, when the server starts (#58): those that the
/// router is going to look for here. They can be in any file of the snapshot, for this server may have
/// another [`Layout`](ironcache_server::Layout) than the one that has written it. The shard only reads files
/// that have some. A file that is missing or damaged is left out, and [`crate::boot_snapshot`] reports that.
///
/// The store is borrowed and released here, without an `.await` in between. `now` comes from the clock of
/// this shard's env (ADR-0003). A key that has expired by then is left out.
fn load_shard_on_boot(
    ctx: &ServerContext,
    persist: &Arc<crate::persist::PersistState>,
    shard_index: usize,
) {
    let env = shard_env();
    let store_rc = shard_store(
        ctx.databases,
        ctx.info.maxmemory_policy,
        crate::serve::scan_reserved_bits(ctx.shards),
    );
    let now = UnixMillis(env.borrow().now_unix_millis());
    let layout = ctx.layout();
    // Load from the dir THIS boot resolved (#390): the tmpfs upgrade-handoff staging dir when a
    // valid, fresher-or-equal handoff is present, else the durable `data_dir`. Resolved ONCE, by the
    // first shard that comes here, so every shard loads from the SAME source (no mid-boot flap).
    let boot = persist.boot_snapshot(&ctx.boot, layout);
    let load_dir = &boot.dir;
    let (loaded, evicted, over_budget) = {
        let mut store = store_rc.borrow_mut();
        let shard_of = |key: &[u8]| layout.shard_of(key);
        let loaded = ironcache_persist::load_shard(
            &mut store,
            load_dir,
            &boot.snapshot,
            shard_index,
            now,
            shard_of,
        );
        // MAXMEMORY ENFORCEMENT ON LOAD (durability footgun fix #4): a snapshot LARGER than
        // `maxmemory` would otherwise load fully and boot the node ALREADY over the ceiling (an OOM
        // risk the live admission path never gets a chance to prevent, since admission only runs on
        // WRITES). After the load, if the ceiling is enabled and this shard is over its even-split
        // per-shard budget, run the SAME `evict_to_fit` path the live admission gate uses so the
        // loaded keyspace respects `maxmemory` from the first served command. With the ceiling OFF
        // (`per_shard_budget() == 0`, the default) this is a no-op, so the default boot is
        // byte-unchanged. The store borrow is held only across this synchronous evict (no `.await`).
        let budget = ctx.per_shard_budget();
        let (evicted, over_budget) = if budget > 0 && store.used_memory() > budget {
            let evicted = store.evict_to_fit(budget, now);
            // If eviction could not get under budget (e.g. a policy that protects every key), the
            // node is still over the ceiling -> surface it loudly rather than silently OOM-risking.
            (evicted, store.used_memory() > budget)
        } else {
            (0, false)
        };
        (loaded, evicted, over_budget)
    };
    for problem in loaded.problems {
        persist.note_load_problem(boot, shard_index, problem);
    }
    if loaded.keys > 0 {
        tracing::info!(
            shard = shard_index,
            loaded = loaded.keys,
            evicted,
            dir = %load_dir.display(),
            "ironcache: shard loaded keys from snapshot"
        );
    }
    if evicted > 0 {
        tracing::warn!(
            shard = shard_index,
            evicted,
            "ironcache: load-on-boot snapshot exceeded maxmemory; evicted to fit the ceiling"
        );
    }
    if over_budget {
        // Eviction ran but could not bring this shard under its budget (the loaded snapshot is
        // larger than maxmemory and the policy cannot evict enough): LOUD warning so an operator
        // sees the node booted over the ceiling rather than discovering an OOM later.
        tracing::warn!(
            shard = shard_index,
            budget_bytes = ctx.per_shard_budget(),
            used_bytes = store_rc.borrow().used_memory(),
            "ironcache: load-on-boot left this shard OVER maxmemory (snapshot larger than the \
             ceiling and the eviction policy could not free enough); the node is over budget"
        );
    }
}

/// The coarse poll cadence the periodic-save loop ticks on while the save policy is OFF (or between
/// the per-interval deadlines), so a runtime `CONFIG SET save` is noticed within a bounded delay
/// even when the node booted with the policy disabled. A second is a fine granularity for a cadence
/// expressed in seconds and is far off any hot path (this is a cold home-core timer). Driven through
/// the Runtime timer seam (ADR-0003), never wall-clock.
const PERIODIC_SAVE_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// Spawn the PERIODIC SAVE timer (#58 save policy) on SHARD 0's executor (one timer per node). It
/// reads the LIVE save policy from the runtime overlay (`ctx.runtime.save_policy()`) so a runtime
/// `CONFIG SET save "<seconds> <changes>"` takes effect even on a node booted with the policy OFF
/// (the durability footgun fix). It ticks on a coarse poll and, once the configured `interval_secs`
/// of wall-clock has elapsed AND at least `min_changes` writes happened since the last save, it
/// triggers a full cross-shard save (the SAME [`crate::persist::do_save_all`] SAVE/BGSAVE use).
/// While the policy is OFF (interval 0) it simply idles -- no save. This is spawned whenever
/// persistence is enabled; a default persistence-off node has no [`crate::persist::PersistState`],
/// so it gets no timer at all (byte-unchanged).
///
/// ## Borrow / determinism discipline
///
/// The loop awaits through the [`Runtime`] timer SEAM (NOT `tokio::time`, ADR-0003) and holds NO
/// RefCell borrow across the awaits (the save fan-out's per-shard `save_shard_local` is synchronous
/// and runs on each shard's own executor, so this home-core task only awaits channel replies). The
/// elapsed-interval accounting + the save timestamp come from the env Clock seam (no `Instant`).
fn spawn_periodic_save(
    ctx: ServerContext,
    inbox: Inbox,
    persist: Arc<crate::persist::PersistState>,
) {
    use ironcache_runtime::Runtime;
    let rt = ironcache_runtime::TokioRuntime::new();
    let home = ShardId {
        index: 0,
        total: inbox.len(),
    };
    rt.spawn_on_shard(async move {
        // The unix-seconds at which the current interval started accumulating; reset whenever the
        // policy changes or a save fires. Read from shard 0's Env clock (ADR-0003), never Instant.
        let mut window_start = shard_env().borrow().now_unix_millis() / 1_000;
        loop {
            rt.timer(PERIODIC_SAVE_POLL).await;
            // The server is about to end, and the save it makes for that must not have to wait.
            if persist.final_save.refuses_writes() {
                continue;
            }
            // A replica that has just begun to copy its primary saves when it has everything.
            if crate::replication::is_incomplete(&ctx) {
                continue;
            }
            // Read the LIVE policy each tick so a `CONFIG SET save` is honored without a restart.
            let (interval_secs, min_changes) = ctx.runtime.save_policy();
            let now_secs = shard_env().borrow().now_unix_millis() / 1_000;
            let is_off = interval_secs == 0;
            let has_elapsed = !is_off && now_secs.saturating_sub(window_start) >= interval_secs;
            // OFF: keep the window anchored at now so turning the policy ON later starts a fresh interval
            // rather than firing immediately on stale elapsed. ELAPSED: open a fresh window regardless of
            // whether we save below, so a skipped (too-few-changes) tick does not re-fire every poll.
            if is_off || has_elapsed {
                window_start = now_secs;
            }
            // Skip if too few writes happened since the last save (the `changes` half of the Redis
            // `save <seconds> <changes>` policy). `min_changes == 0` always fires.
            let is_due = has_elapsed && persist.dirty() >= min_changes;
            // A BGSAVE that came in a transaction asks for one, too.
            if !is_due && !persist.stats.save_scheduled() {
                continue;
            }
            // Serialize against a concurrent SAVE/BGSAVE; if one is already running, skip this tick.
            // The RAII guard releases the latch on completion, panic, OR cancellation (H3).
            let Some(_guard) = persist.try_begin_save() else {
                continue;
            };
            persist.stats.schedule_save(false);
            // The save timestamp from shard 0's Env clock (the determinism seam, ADR-0003).
            let _ = crate::persist::do_save_all(&persist, &inbox, &ctx, home, 0, now_secs).await;
        }
    });
}

/// Fan a `PUBLISH <channel> <payload>` out to EVERY shard's LOCAL subscriber table and SUM the
/// per-shard receiver counts into the PUBLISH integer reply (SERVER_PUSH.md #20 / COORDINATOR.md
/// #107, PR 91a). Modeled on [`fan_out_all`]: classic Pub/Sub channels are NOT slotted, so a
/// PUBLISH must reach subscribers on ANY core; it broadcasts the SAME `__ICPUBLISH channel
/// payload` request to every shard.
///
/// The HOME shard's delivery runs LOCALLY + SYNCHRONOUSLY via [`run_local_publish`] (no
/// self-channel hop, exactly like `fan_out_all`'s `local` closure); every OTHER shard gets a
/// [`ShardWork`] carrying the `__ICPUBLISH` request (its [`run_remote`] pub/sub branch delivers
/// to that shard's local subscribers and returns its local count). The home core then SUMS all
/// the per-shard integer counts. A shard whose drain loop is gone (send error / cancelled
/// oneshot, only at shutdown / a shard panic) contributes 0 (it cannot have delivered), so a
/// degraded shard never hangs the PUBLISH.
///
/// `db` is carried for envelope symmetry with the other fan-outs (classic Pub/Sub channels are
/// a single cross-DB namespace this pass, so delivery itself ignores it). The `local` closure
/// (`run_local_publish`) returns before any `.await`, so NO RefCell borrow of the home shard's
/// subscription table is held across the awaits (the no-borrow-across-await contract).
pub async fn fan_out_publish(
    inbox: &Inbox,
    channel: &[u8],
    payload: &[u8],
    db: u32,
    home: usize,
) -> i64 {
    let n_shards = inbox.len();
    // The broadcast request the coordinator issues to every shard: the internal verb the
    // run_remote pub/sub branch + the home `run_local_publish` both decode.
    let request = Request {
        args: vec![
            bytes::Bytes::from_static(ironcache_server::ICPUBLISH),
            bytes::Bytes::copy_from_slice(channel),
            bytes::Bytes::copy_from_slice(payload),
        ],
    };

    // Enqueue to every NON-home shard first (each with its own oneshot), so the shards deliver
    // concurrently while the home core then delivers its OWN subset locally and gathers.
    let mut pending: Vec<oneshot::Receiver<ShardReply>> = Vec::with_capacity(n_shards);
    let mut total: i64 = 0;
    for target in 0..n_shards {
        if target == home {
            continue;
        }
        let (tx, rx) = oneshot::channel::<ShardReply>();
        let work = ShardWork::Single {
            request: request.clone(),
            db,
            reply: tx,
        };
        // Await-on-full back-pressure on the INBOX (the cross-shard queue, NOT the push
        // channel). A send error means that shard's drain loop is gone (shutdown): it
        // contributes 0 (it delivered to nobody), never a hang.
        if inbox[target].send(work).await.is_ok() {
            pending.push(rx);
        }
    }

    // The HOME shard's delivery: LOCAL + SYNCHRONOUS (no self-channel hop), exactly like the
    // single-key local fast path. The closure returns before the awaits below.
    total += publish_count(&run_local_publish(&request));

    // Gather the remote per-shard counts. A cancelled oneshot (a shard's drain loop went away
    // after we enqueued) contributes 0, never a hang/panic.
    for rx in pending {
        if let Ok(reply) = rx.await {
            total += publish_count(&reply.value);
        }
    }
    total
}

/// FIRE-AND-FORGET fan-out for KEYSPACE NOTIFICATIONS (#543). The notification path IGNORES the
/// delivery count (a notification's value is the delivery, not a reply), so unlike [`fan_out_publish`]
/// this ENQUEUES the `__ICPUBLISH` to every non-home shard and RETURNS WITHOUT awaiting the per-shard
/// reply oneshots.
///
/// WHY (the deadlock this removes): notification fan-out is driven from the coordinator DRAIN loop
/// (a cross-shard keyed write that recorded events) AND the home serve loop. When it AWAITED the
/// replies, two shards' DRAIN loops could each block inside their own fan-out awaiting the other's
/// `__ICPUBLISH` reply -- and while a drain loop is parked in its fan-out it is NOT back at its inbox
/// `recv`, so it cannot service the OTHER shard's `__ICPUBLISH`. That is a cross-shard request/reply
/// CYCLE: both drain loops wait forever and the mutator's reply (assembled after the inline publish)
/// never flushes. Enqueue-and-return breaks the cycle: no drain loop ever blocks on a sibling's
/// reply, so every inbox keeps draining.
///
/// ORDERING: a subscriber gets the events in the order in which they happened, as far as one of them
/// came before the other (those about the same key do). Each target drain loop delivers its inbox FIFO.
/// This shard delivers to its own subscribers at once, but only if nothing waits in its inbox. That can
/// be an earlier event of another shard, and even one about the same key: the two events of a `RENAME`
/// come from the shard of the client. Then this one has to wait behind it.
///
/// BEST-EFFORT enqueue (`try_send`, NOT `send().await`): a keyspace/pub-sub notification is delivered
/// on a best-effort basis (Redis keyspace events are explicitly lossy under subscriber pressure), so
/// when a target inbox is FULL we DROP this event rather than block. Blocking would re-introduce the
/// very deadlock this function removes from the reply path: if two drain loops each `send().await`
/// into the other's full inbox, neither is back at its own `recv` to drain it, so neither send ever
/// gets capacity -- a send-side cross-shard cycle. `try_send` cannot block, so a drain loop always
/// returns to servicing its inbox; back-pressure is bounded by the inbox depth (a flood is dropped,
/// never queued unboundedly). A closed inbox (a shard tearing down) is likewise a silent miss, as the
/// awaited path already tolerated. Because it never awaits, this is a plain synchronous function.
fn fan_out_publish_notify(inbox: &Inbox, channel: &[u8], payload: &[u8], db: u32, home: usize) {
    let request = Request {
        args: vec![
            bytes::Bytes::from_static(ironcache_server::ICPUBLISH),
            bytes::Bytes::copy_from_slice(channel),
            bytes::Bytes::copy_from_slice(payload),
        ],
    };
    let enqueue = |shard: usize| {
        // ShardWork requires a reply channel, but the count is ignored: the receiver is dropped at
        // once, and the target's `reply.send` fails harmlessly.
        let (reply, _) = oneshot::channel::<ShardReply>();
        let request = request.clone();
        inbox[shard].try_send(ShardWork::Single { request, db, reply })
    };
    for shard in (0..inbox.len()).filter(|shard| *shard != home) {
        // An Err (Full = best-effort drop, or Closed = shard tearing down) simply misses this delivery.
        let _ = enqueue(shard);
    }
    let own = &inbox[home];
    let nothing_waits = own.capacity() == own.max_capacity();
    // If there is no room to wait, better too early than not at all.
    if nothing_waits || enqueue(home).is_err() {
        let _ = run_local_publish(&request);
    }
}

/// Fan a SHARDED publish (`SPUBLISH channel payload`) out to every shard's LOCAL shard-channel
/// table and SUM the per-shard receiver counts (#410), the SPUBLISH analog of [`fan_out_publish`].
/// Broadcasts the internal `__ICSPUBLISH <channel> <payload>` (whose [`run_remote`] branch calls
/// [`run_local_spublish`], delivering to `shard_channels` with NO pattern delivery); the home
/// shard delivers its own subset LOCALLY + synchronously. Because IronCache Pub/Sub is node-local
/// (no cross-node bus), an SPUBLISH is already confined to this node, which is the sharded-Pub/Sub
/// "no cluster-bus amplification" property at the node boundary.
pub async fn fan_out_spublish(
    inbox: &Inbox,
    channel: &[u8],
    payload: &[u8],
    db: u32,
    home: usize,
) -> i64 {
    let n_shards = inbox.len();
    let request = Request {
        args: vec![
            bytes::Bytes::from_static(ironcache_server::ICSPUBLISH),
            bytes::Bytes::copy_from_slice(channel),
            bytes::Bytes::copy_from_slice(payload),
        ],
    };
    let mut pending: Vec<oneshot::Receiver<ShardReply>> = Vec::with_capacity(n_shards);
    let mut total: i64 = 0;
    for target in 0..n_shards {
        if target == home {
            continue;
        }
        let (tx, rx) = oneshot::channel::<ShardReply>();
        let work = ShardWork::Single {
            request: request.clone(),
            db,
            reply: tx,
        };
        if inbox[target].send(work).await.is_ok() {
            pending.push(rx);
        }
    }
    total += publish_count(&run_local_spublish(&request));
    for rx in pending {
        if let Ok(reply) = rx.await {
            total += publish_count(&reply.value);
        }
    }
    total
}

/// DRAIN this shard's pending keyspace events (PROD-8) and PUBLISH each through the existing Pub/Sub
/// fan-out, so subscribers of `__keyspace@<db>__:<key>` and `__keyevent@<db>__:<event>` (and PSUBSCRIBE
/// patterns, on whichever shard their connection is) receive them exactly like a client's PUBLISH.
/// `home` is THIS shard's index.
///
/// This is part of what follows everything that can record events ([`follow_up`]). A transaction calls it
/// after each of its parts as well. A client that is subscribed itself still gets the reply first: pushes
/// go through a channel of their own, which its connection looks at when the replies have been sent.
///
/// FAST PATH: the drain returns an empty Vec when nothing was recorded (a read, a command that changed
/// nothing, or notifications disabled -- the common case), so this costs a single thread-local `is_empty`
/// check. The `__ICPUBLISH` that a fan-out enqueues does NOT go through dispatch, so it records nothing
/// -- no notification loop.
pub(crate) fn publish_pending_keyspace_events(inbox: &Inbox, home: usize) {
    for event in ironcache_config::notify::drain() {
        if event.keyspace {
            let (channel, payload) = (event.keyspace_channel(), event.event.as_bytes());
            fan_out_publish_notify(inbox, &channel, payload, event.db, home);
        }
        if event.keyevent {
            let (channel, payload) = (event.keyevent_channel(), &event.key);
            fan_out_publish_notify(inbox, &channel, payload, event.db, home);
        }
    }
}

/// Extract the integer receiver count a shard's `__ICPUBLISH` delivery returned. The pub/sub
/// branch always replies a [`Value::Integer`]; anything else (the shard-unavailable error, only
/// at shutdown) counts as 0 (that shard delivered to nobody).
fn publish_count(value: &Value) -> i64 {
    match value {
        Value::Integer(n) => *n,
        _ => 0,
    }
}

/// Run an `__ICPUBSUB <subcommand> [args]` PUBSUB-introspection PARTIAL against THIS shard's
/// LOCAL subscription table and return the shard's contribution as a [`Value`] (SERVER_PUSH.md
/// #20, PR 91b). The home core MERGES the per-shard partials (see [`fan_out_pubsub`]); the wire
/// shape of each partial is chosen so the merge is a simple union / sum / union-count:
///
/// - `CHANNELS [pat]` -> a [`Value::Array`] of this shard's channel names that have >= 1 LOCAL
///   subscriber (glob-filtered by `pat` if present). Home UNIONS + dedups.
/// - `NUMSUB [ch ...]` -> a FLAT [`Value::Array`] `[ch1, n1, ch2, n2, ...]` of this shard's LOCAL
///   per-channel subscriber counts, in the REQUESTED order (a channel with no local sub -> 0).
///   Home SUMS the counts per channel position.
/// - `NUMPAT` -> a [`Value::Array`] of this shard's LOCAL pattern names (with >= 1 subscriber).
///   Home UNIONS them and COUNTS the DISTINCT total (the same pattern on two shards is ONE).
///
/// It borrows the per-shard subscription table briefly (read-only) and returns before any
/// `.await` (the drain loop's no-borrow-across-await contract). A malformed `__ICPUBSUB` (no
/// subcommand) contributes an empty array (the home merge surfaces the client-side error; the
/// coordinator only issues it well-formed, validated client-side).
#[must_use]
pub fn run_local_pubsub(request: &Request) -> Value {
    let Some(sub) = request.args.get(1) else {
        return Value::Array(Some(Vec::new()));
    };
    let pubsub = crate::serve::shard_pubsub();
    let table = pubsub.borrow();
    match crate::serve::ascii_upper(sub.as_ref()).as_slice() {
        b"CHANNELS" => {
            // Optional glob filter (args[2]); None -> every locally-subscribed channel.
            let pat = request.args.get(2).map(bytes::Bytes::as_ref);
            let names = table.local_channels(pat, ironcache_server::glob::glob_match);
            Value::Array(Some(names.into_iter().map(Value::bulk).collect()))
        }
        b"NUMSUB" => {
            // One [name, local_count] pair per requested channel, in the requested order.
            let mut flat: Vec<Value> = Vec::with_capacity((request.args.len() - 2) * 2);
            for ch in &request.args[2..] {
                flat.push(Value::bulk(ch.clone()));
                flat.push(Value::Integer(table.local_numsub(ch.as_ref())));
            }
            Value::Array(Some(flat))
        }
        b"NUMPAT" => {
            let names = table.local_patterns();
            Value::Array(Some(names.into_iter().map(Value::bulk).collect()))
        }
        // SHARDCHANNELS / SHARDNUMSUB (#410): the sharded analogs of CHANNELS / NUMSUB over the
        // SHARD-channel table. Same wire-shape so the home core reuses the CHANNELS / NUMSUB
        // merges (union+dedup / sum-per-channel).
        b"SHARDCHANNELS" => {
            let pat = request.args.get(2).map(bytes::Bytes::as_ref);
            let names = table.local_shard_channels(pat, ironcache_server::glob::glob_match);
            Value::Array(Some(names.into_iter().map(Value::bulk).collect()))
        }
        b"SHARDNUMSUB" => {
            let mut flat: Vec<Value> = Vec::with_capacity((request.args.len() - 2) * 2);
            for ch in &request.args[2..] {
                flat.push(Value::bulk(ch.clone()));
                flat.push(Value::Integer(table.local_shard_numsub(ch.as_ref())));
            }
            Value::Array(Some(flat))
        }
        // An unknown subcommand never reaches the coordinator (the serve layer validates it
        // before fanning out); contribute an empty array defensively.
        _ => Value::Array(Some(Vec::new())),
    }
}

/// Fan a `PUBSUB <subcommand> [args]` introspection request out to EVERY shard's LOCAL
/// subscription table and MERGE the per-shard partials into the Redis-shaped reply
/// (SERVER_PUSH.md #20 / COORDINATOR.md #107, PR 91b). Modeled on [`fan_out_all`]: subscription
/// state is per-shard (a channel may have subscribers on several shards), so introspection must
/// gather from every core. It broadcasts the SAME internal `__ICPUBSUB <subcommand> [args]`
/// request (built from `request.args[1..]`) to every shard.
///
/// The HOME shard's partial runs LOCALLY + SYNCHRONOUSLY via [`run_local_pubsub`] (no
/// self-channel hop, exactly like `fan_out_all`'s `local` closure); every OTHER shard runs it in
/// its [`run_remote`] `__ICPUBSUB` branch. The home core then MERGES per subcommand:
///
/// - CHANNELS: UNION + dedup the per-shard channel-name arrays -> array of bulk strings.
/// - NUMSUB: SUM the per-shard `[ch, n]` pairs per channel, preserving the REQUESTED order ->
///   flat `[ch1, n1, ch2, n2, ...]` array.
/// - NUMPAT: UNION the per-shard pattern-name arrays + COUNT the distinct total -> integer.
///
/// A shard whose drain loop is gone (send error / cancelled oneshot, only at shutdown / a shard
/// panic) contributes an empty partial (it had no subscribers to report), so a degraded shard
/// never hangs the introspection. The `local` closure returns before any `.await`, so NO RefCell
/// borrow of the home shard's table is held across the awaits (the no-borrow-across-await
/// contract).
pub async fn fan_out_pubsub(
    ctx: &ServerContext,
    inbox: &Inbox,
    request: &Request,
    home: usize,
) -> Value {
    // The broadcast request: the internal verb + the original subcommand and its args.
    let mut args: Vec<bytes::Bytes> = Vec::with_capacity(request.args.len());
    args.push(bytes::Bytes::from_static(ironcache_server::ICPUBSUB));
    args.extend(request.args[1..].iter().cloned());
    let ic_request = Request { args };

    // `db` is irrelevant to introspection (channels are a single cross-DB namespace this pass);
    // pass 0 for envelope symmetry with the other fan-outs.
    let replies = fan_out_all(ctx, inbox, &ic_request, 0, home, || ShardReply {
        value: run_local_pubsub(&ic_request),
        deltas: CounterDeltas::default(),
    })
    .await;

    // The subcommand drives the merge (the serve layer already validated it is one of the three).
    match crate::serve::ascii_upper(request.args.get(1).map_or(&b""[..], bytes::Bytes::as_ref))
        .as_slice()
    {
        // NUMSUB and the sharded SHARDNUMSUB (#410) both SUM per channel across shards.
        b"NUMSUB" | b"SHARDNUMSUB" => merge_pubsub_numsub(&request.args[2..], &replies),
        b"NUMPAT" => merge_pubsub_numpat(replies),
        // CHANNELS and the sharded SHARDCHANNELS (#410) both UNION+dedup across shards (the
        // fall-through); any other token cannot reach here post-validation.
        _ => merge_pubsub_channels(replies),
    }
}

/// MERGE the per-shard `PUBSUB CHANNELS` partials: UNION + DEDUP the per-shard channel-name
/// arrays into one array of bulk strings (a channel may have subscribers on more than one shard,
/// so the same name can appear in two partials -> dedup). Order is irrelevant (Redis gives none).
fn merge_pubsub_channels(replies: Vec<(usize, ShardReply)>) -> Value {
    let mut seen: std::collections::HashSet<bytes::Bytes> = std::collections::HashSet::new();
    let mut out: Vec<Value> = Vec::new();
    for (_, r) in replies {
        if let Value::Array(Some(items)) = r.value {
            for item in items {
                if let Value::BulkString(Some(name)) = item {
                    if seen.insert(name.clone()) {
                        out.push(Value::bulk(name));
                    }
                }
            }
        }
    }
    Value::Array(Some(out))
}

/// MERGE the per-shard `PUBSUB NUMSUB` partials: each partial is a flat `[ch, n, ch, n, ...]`
/// array in the SAME requested order, so the home SUMS the counts position by position and emits
/// the flat `[ch1, sum1, ch2, sum2, ...]` reply in the requested order. `requested` is the
/// original channel list (the source of truth for order + names); a channel with no subscriber on
/// any shard sums to 0. A shard-unavailable empty partial contributes 0 to every channel.
fn merge_pubsub_numsub(requested: &[bytes::Bytes], replies: &[(usize, ShardReply)]) -> Value {
    let mut totals: Vec<i64> = vec![0; requested.len()];
    for (_, r) in replies {
        if let Value::Array(Some(items)) = &r.value {
            // The partial is [ch0, n0, ch1, n1, ...]; the counts sit at odd indices, aligned to
            // `requested` by position (run_local_pubsub built it in the requested order).
            for (pos, total) in totals.iter_mut().enumerate() {
                if let Some(Value::Integer(n)) = items.get(pos * 2 + 1) {
                    *total = total.saturating_add(*n);
                }
            }
        }
    }
    let mut flat: Vec<Value> = Vec::with_capacity(requested.len() * 2);
    for (ch, total) in requested.iter().zip(totals) {
        flat.push(Value::bulk(ch.clone()));
        flat.push(Value::Integer(total));
    }
    Value::Array(Some(flat))
}

/// MERGE the per-shard `PUBSUB NUMPAT` partials: UNION the per-shard pattern-name arrays and
/// COUNT the DISTINCT total (the same pattern subscribed on two shards is ONE pattern, NOT two),
/// returning a [`Value::Integer`]. A shard-unavailable empty partial contributes no pattern.
fn merge_pubsub_numpat(replies: Vec<(usize, ShardReply)>) -> Value {
    let mut seen: std::collections::HashSet<bytes::Bytes> = std::collections::HashSet::new();
    for (_, r) in replies {
        if let Value::Array(Some(items)) = r.value {
            for item in items {
                if let Value::BulkString(Some(name)) = item {
                    seen.insert(name);
                }
            }
        }
    }
    Value::Integer(i64::try_from(seen.len()).unwrap_or(i64::MAX))
}

/// A [`ShardReply`] carrying the cross-shard unavailable error (the owning shard's drain
/// loop / receiver is gone, only during shutdown or a shard panic). Used by
/// [`fan_out_all`] so a dead shard contributes a well-formed error rather than a hang;
/// no counter deltas are attributed (the command never ran on that shard).
fn shard_unavailable_reply() -> ShardReply {
    ShardReply::refused(shard_unavailable_error())
}

/// The message of [`shard_unavailable_error`], without the `-ERR `.
pub const SHARD_UNAVAILABLE_MSG: &str = "cross-shard target unavailable";

/// The error of the first shard that answered with one, if any did. The whole command has failed then:
/// whatever the other shards have found, without this part it is not the answer.
pub(crate) fn first_error(
    replies: &[(usize, ShardReply)],
) -> Option<ironcache_protocol::ErrorReply> {
    replies.iter().find_map(|(_, reply)| match &reply.value {
        Value::Error(error) => Some(error.clone()),
        _ => None,
    })
}

/// The error a home core encodes when the owning shard is unreachable (its drain loop /
/// receiver is gone, only during shutdown or a shard panic). A generic `-ERR` so the
/// client gets a well-formed RESP reply instead of a stalled connection.
pub(crate) fn shard_unavailable_error() -> ironcache_protocol::ErrorReply {
    ironcache_protocol::ErrorReply::err(SHARD_UNAVAILABLE_MSG)
}

/// Encode `value` for `proto` and append to `out` (the home-core encode, mirroring the
/// serve loop's `encode_into`). Encoding stays on the home core and uses the home
/// connection's negotiated proto, never the owning shard's.
fn encode_into(out: &mut Vec<u8>, value: &Value, proto: ProtoVersion) {
    // Vec<u8> is a bytes::BufMut sink: encode writes straight into `out` (no temp BytesMut + copy).
    ironcache_protocol::encode(out, value, proto);
}

// A tiny compile-time anchor that the per-shard handle types stay reachable from this
// module (the coordinator owns the concrete ShardStoreImpl + ShardState references via
// the serve accessors). Kept as a type alias use so a future refactor that moves the
// thread-locals breaks here loudly rather than silently.
#[allow(dead_code)]
type _ShardHandles = (Rc<RefCell<ShardStoreImpl>>, Rc<RefCell<ShardState>>);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{PRIMARY, REPLICA, one_of_two};

    #[test]
    fn build_inboxes_makes_one_queue_per_shard() {
        let (inbox, rxs) = build_inboxes(4);
        assert_eq!(inbox.len(), 4);
        assert_eq!(rxs.len(), 4);
    }

    #[test]
    #[should_panic(expected = "at least one shard")]
    fn build_inboxes_rejects_zero() {
        let _ = build_inboxes(0);
    }

    /// A write that another shard has sent, or that had to wait for its turn, comes when this node has just given its
    /// place to a replica, and is about to stop.
    #[test]
    fn a_write_that_comes_too_late_first_hears_who_has_its_key() {
        let ctx = one_of_two(PRIMARY);
        let request = Request {
            args: ["SET", "a", "1"].map(bytes::Bytes::from).to_vec(),
        };
        let says = || {
            let sent = run_remote(&ctx, &request, 0, false).value;
            let waited = may_run(&ctx, || LockSet::of_all([&request]));
            [sent, Value::error(waited.unwrap_err().into_error())]
        };
        crate::serve::set_shard_loading(true);
        let loading = || Value::error(ErrorReply::loading());
        assert_eq!(says(), [loading(), loading()]);
        let map = ctx.cluster.as_ref().unwrap();
        map.fail_over(PRIMARY, REPLICA, None).unwrap();
        let moved = || Value::error(ErrorReply::moved(15495, "10.0.0.5:7005"));
        assert_eq!(says(), [moved(), moved()]);
    }
}

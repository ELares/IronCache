// SPDX-License-Identifier: MIT OR Apache-2.0
//! The cross-shard coordinator substrate (COORDINATOR.md #107, PASS 1).
//!
//! The server is shared-nothing thread-per-core (ADR-0002): each shard owns a
//! PARTITION of the keyspace (by [`ironcache_server::owner_shard`]) and per-shard state
//! (STORE/ENV/ShardState) lives in thread-local `Rc<RefCell<..>>` on that shard's
//! single thread. A connection is pinned for life to the random "home" shard the kernel
//! SO_REUSEPORT-routed it to. So a single-key command whose key is NOT home-owned must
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
//! - [`dispatch_via`]: the home-core side that enqueues work to the owning shard and
//!   awaits the oneshot reply, then encodes on the home core with the home proto.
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
use ironcache_protocol::ErrorReply;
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
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

// #391 PR-2 RECEIVER-role boot substitution. The streamed handoff rides an AF_UNIX socket, so the
// receive path is unix-only; these types back the receive-load helpers + their socket-pair tests.
#[cfg(unix)]
use crate::upgrade::stream::HandoffError;
#[cfg(unix)]
use ironcache_repl::ReplOffset;
#[cfg(unix)]
use ironcache_storage::{AccountingHook, EvictionHook};
#[cfg(unix)]
use ironcache_store::ShardStore;
#[cfg(unix)]
use std::time::Duration;
#[cfg(unix)]
use tokio::io::{AsyncRead, AsyncWrite};

/// The bounded depth of each shard's cross-shard inbound queue (COORDINATOR.md #107).
///
/// A bounded channel gives back-pressure for free: when a shard's queue is full, the
/// enqueuing home core AWAITS in [`dispatch_via`] until the owning shard drains one,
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
}

impl ShardWork {
    /// What this work touches, so what must not be locked by somebody else when it runs. A session is
    /// not in here: it asks for its locks itself.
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
            | ShardWork::Track { .. } => {}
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
    pub(crate) async fn turn(&self, request: &Request) -> Result<Option<Held>, ErrorReply> {
        self.turn_for(|| LockSet::of_all([request])).await
    }

    /// [`turn`] for a command on this inbox. A session has the locks already, so it never waits.
    pub(crate) async fn turn_for(
        &self,
        touches: impl Fn() -> LockSet,
    ) -> Result<Option<Held>, ErrorReply> {
        if self.in_session {
            return Ok(None);
        }
        turn(touches).await
    }
}

/// Wait until a command that `touches` this may run on THIS shard, because no transaction holds a lock
/// on it. Keep the answer until it has run.
///
/// # Errors
/// The command writes, and the shard takes no writes any more. That has to be known when the command
/// runs. A live upgrade stands in the same line as the command, and what is written after its turn never
/// gets to the new server; nor is it in the snapshot of a server that stops.
pub(crate) async fn turn(touches: impl Fn() -> LockSet) -> Result<Option<Held>, ErrorReply> {
    let held = if locks::in_use() {
        locks::turn(touches()).await
    } else {
        None
    };
    if crate::serve::is_shard_closed() && touches().writes() {
        return Err(ErrorReply::loading());
    }
    Ok(held)
}

/// The receiver end of a single deferred cross-shard hop (from [`dispatch_via_send`]); the serve
/// loop parks a run of these and drains them together via [`finish_hop`].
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

/// The depth of a per-shard cutover CONTROL channel (#638 slice-3): a single in-flight cutover
/// trigger per shard is enough (one streamed cutover at a time), and the shard drains it promptly in
/// its drain loop's 3rd select arm.
const CUTOVER_CONTROL_DEPTH: usize = 1;

/// Build `n` per-shard CUTOVER CONTROL channels (#638 slice-3): a DEDICATED, bounded `mpsc` PER shard
/// carrying the [`CutoverStart`](crate::upgrade::cutover_coord::CutoverStart) trigger, SEPARATE from
/// the data inbox so a SIGUSR1-driven cutover trigger never queues behind cross-shard data traffic
/// (no head-of-line blocking). Returns the senders (host side, one per shard, held in `BootHandles`
/// for the in-server cutover host to deliver on) and the matching receivers (one per shard, in shard
/// order, each moved into that shard's [`run_drain_loop`] alongside its data receiver).
#[must_use]
pub fn build_cutover_control(
    n: usize,
) -> (
    Vec<mpsc::Sender<crate::upgrade::cutover_coord::CutoverStart>>,
    Vec<mpsc::Receiver<crate::upgrade::cutover_coord::CutoverStart>>,
) {
    let mut senders = Vec::with_capacity(n);
    let mut receivers = Vec::with_capacity(n);
    for _ in 0..n {
        let (tx, rx) = mpsc::channel(CUTOVER_CONTROL_DEPTH);
        senders.push(tx);
        receivers.push(rx);
    }
    (senders, receivers)
}

/// Sample each shard's cross-shard inbox OCCUPANCY (#556, the coordinator back-pressure gauge):
/// `max_capacity - capacity` per shard, i.e. the number of cross-shard work items currently queued
/// and not yet drained. Returned in shard-index order (`[i]` is shard `i`'s inbox).
///
/// This is the SAMPLING side of the inbox-depth gauge: it is read ONLY at `/metrics` scrape time
/// (the cold observability path), NEVER on the hop hot path. The tokio mpsc channel already tracks
/// its own length, so this needs no per-enqueue/dequeue atomic and adds ZERO cost to
/// [`dispatch_via_send`] / [`run_drain_loop`] -- the reason inbox depth is SAMPLED rather than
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
// function (they share every captured handle); it sits at the line budget by nature, so the #391
// PR-2 receiver-role branch tips it just over -- allow it, matching the house style for the other
// long boot/serve functions (serve.rs / replica_attach.rs). The #638 slice-3 cutover-control
// receiver adds the 8th argument, so allow the arg count too.
#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
pub async fn run_drain_loop(
    shard_index: usize,
    mut rx: mpsc::Receiver<ShardWork>,
    mut cutover_rx: mpsc::Receiver<crate::upgrade::cutover_coord::CutoverStart>,
    ctx: ServerContext,
    inbox: Inbox,
    persist: Option<Arc<crate::persist::PersistState>>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    ready: Option<Arc<crate::metrics_http::ReadyState>>,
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

    // #391 PR-2 RECEIVER-ROLE BOOT SUBSTITUTION (see [`resolve_receive_role`]): when this process was
    // booted as the streamed-handoff receiver, THIS shard PULLS + INSTALLS its store over the socket
    // instead of loading from disk. `Ok(false)` on the DEFAULT path (the common case, and every
    // non-unix build), so the disk-load block below runs exactly as today (one cheap branch). A
    // receive FAILURE returns `Err(())`: we install nothing and return WITHOUT signaling this shard
    // ready, so `/readyz` never reports a half-loaded receiver as ready (data-safe; PR-6 turns this
    // into an explicit unserving abort/exit).
    let Ok(received) = resolve_receive_role(&ctx, shard_index).await else {
        return;
    };

    // PERSISTENCE LOAD-ON-BOOT (#58): when a data_dir is configured, THIS shard loads ITS OWN
    // committed snapshot file (`dump-shard-<shard_index>.icss`) into its store BEFORE the drain
    // loop services any remote work and before the shard accepts connections (the drain loop is
    // spawned ahead of the serve loop). A missing / torn / wrong-version file loads NOTHING (the
    // shard starts empty, today's behavior). With persistence OFF (`None`) this whole block is
    // skipped, so the boot path is byte-unchanged. The store borrow is taken + released inside the
    // synchronous load (no `.await` held across it). SKIPPED in the receiver role (`received`): the
    // store was already installed from the stream above, so a disk load would clobber it.
    if let Some(persist) = persist.as_ref().filter(|_| !received) {
        load_shard_on_boot(&ctx, persist, shard_index);
        // LASTSAVE seed (durability footgun fix #2): once, on shard 0, seed the node-level last-save
        // time from the LOADED snapshot's `dump.manifest` save timestamp, so `LASTSAVE` and the INFO
        // `rdb_last_save_time` reflect the on-disk snapshot the node booted from instead of `0` (an
        // operator's "snapshot stale" monitor would otherwise misfire the instant the node boots). A
        // missing / torn manifest (nothing loaded) leaves it at `0`. Shard 0 is the single seed point
        // (one manifest read), mirroring shard 0 hosting the periodic-save timer.
        if shard_index == 0 {
            persist.seed_last_save_from_manifest();
        }
        // The PERIODIC SAVE timer (#58 save policy) is hosted on SHARD 0 only (one timer per node,
        // not N). It is spawned whenever PERSISTENCE is enabled (a data_dir exists) and reads the
        // LIVE save policy from the runtime overlay (`ctx.runtime.save_policy()`) each tick, so a
        // runtime `CONFIG SET save "900 1"` takes effect even on a node booted with the policy OFF
        // (the durability footgun fix: the policy is no longer frozen at boot). While the policy is
        // OFF (interval 0) the loop just idles on a coarse poll and never saves, so a default
        // persistence-off node (no data_dir -> no PersistState) still has NO timer at all. Shard
        // 0's executor (this drain loop) is the natural home-core host for the fan-out (it OWNS the
        // inbox passed here).
        if shard_index == 0 {
            spawn_periodic_save(ctx.clone(), inbox.clone(), Arc::clone(persist));
        }
    }
    // Mark this shard's load-on-boot done, also if it got its data from a stream: a stop before that has
    // nothing to save. TMPFS HANDOFF CLEANUP (#390): the shard that drives the node-wide countdown to
    // zero removes the ephemeral tmpfs handoff staging dir (a no-op unless THIS boot loads from tmpfs).
    // Placed AFTER the shard-0 seed above, so the durable LASTSAVE seed reads the staging manifest
    // BEFORE cleanup can remove it (shard 0's decrement is required for the count to reach zero, so the
    // seed always precedes any cleanup).
    if let Some(persist) = persist.as_ref() {
        persist.note_shard_loaded();
    }
    // READINESS SIGNAL (OBSERVABILITY.md, #152): this shard has now finished its load-on-boot --
    // either `load_shard_on_boot` restored its snapshot above (persistence on), or there was nothing
    // to load (persistence off, the `if let` was skipped). Decrement the per-shard readiness
    // countdown so `/readyz` reports 200 only AFTER every shard reaches this point, never while a
    // snapshot restore is still in flight (k8s would otherwise route to an empty/partial keyspace).
    // This MUST come after the load above and before the drain loop services any work. `None` when
    // the metrics endpoint is off (a no-op).
    if let Some(ready) = ready.as_ref() {
        ready.signal_shard_loaded();
    }
    // HA-7d LIVE replica attach: ONLY in raft-governance mode (`ctx.raft.is_some()`). The
    // DEFAULT static path and the raft-control-plane-WITHOUT-replicas path are byte-unchanged:
    // this is the SOLE invocation of `replica_attach`, gated here, and it does no work until an
    // `AssignReplica` naming this node is committed into `ctx.cluster`. It installs this shard's
    // primary repl observer + listener and spawns the replica control task on the shard's
    // LocalSet (the drain loop runs there), exactly the executor `spawn_on_shard` needs. It is
    // idempotent per shard (guarded), so a connection arriving before the drain loop's first
    // poll calling it again is harmless. The store handle is the SAME `Rc` the serve loop holds.
    if ctx.raft.is_some() {
        let store_rc = crate::serve::shard_store(
            ctx.databases,
            ctx.info.maxmemory_policy,
            crate::serve::scan_reserved_bits(ctx.shards),
        );
        let (bind, port) = (ctx.boot.bind, ctx.info.tcp_port);
        crate::replica_attach::spawn_on_shard(
            &ctx,
            store_rc,
            bind,
            port,
            shard_index,
            persist.clone(),
        );
    }
    // TURNKEY cluster formation (PROD-turnkey): on SHARD 0 only (one driver per node, mirroring the
    // periodic-save host) in raft-mode WITH a static topology, spawn the bootstrap driver. Once this
    // node is the leader AND the committed config is still FRESH (a truly fresh cluster), it proposes
    // the topology's declared node table + slot ownership through the unchanged Raft propose path, so
    // a deploy from the shipped static topology converges to cluster_state:ok + full slot coverage
    // WITHOUT a manual CLUSTER MEET / ADDSLOTS. It is fresh-only + idempotent (the guard goes false
    // the instant the bootstrap commits, and a restart recovers a non-empty committed config), so it
    // NEVER re-bootstraps / clobbers a committed config / runtime migration. A topology that declares
    // no slots (e.g. the existing acceptance tests) makes the driver a no-op, leaving their manual
    // MEET/ADDSLOTS flow untouched. The store handle is the SAME shard-0 LocalSet the driver pins to.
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
    // The #638 slice-3 CUTOVER CONTROL arm is live until its channel closes. `cutover_open` gates the
    // 3rd select branch so a closed control channel (the host senders dropped at process teardown)
    // DISABLES the arm rather than busy-looping on `recv()` returning `None`.
    let mut cutover_open = true;
    loop {
        if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
            // COMMITTED-CUTOVER FAST EXIT (#638): on a committed streamed cutover the NEW already durably
            // promoted this shard's state@E (the receiver publishes `dump-shard-<n>.icss` BEFORE it sends
            // Served), so another save would only DELAY the handoff exit (holding the quiesced client
            // connections past the fast drain) for zero durability gain. Skip it and exit(0) immediately
            // -- the handoff already succeeded, the exit is the last step. The normal SIGINT/SIGTERM stop
            // does NOT set this flag.
            let handed_over = ironcache_runtime::bootstrap::is_cutover_exit();
            if handed_over && shard_index == 0 {
                tracing::info!(
                    "ironcache: committed-cutover fast exit (state@E already promoted by the NEW) -> exit 0"
                );
                std::process::exit(0);
            }
            if shard_index == 0 && !stopping {
                // Clients that wait in a blocking command would hold up the stop.
                ctx.clients.nudge_all();
            }
            let leave = match persist.as_ref().filter(|_| !handed_over) {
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
            // THE #638 SLICE-3 CUTOVER CONTROL ARM (the 3rd branch): a `CutoverStart` delivered by the
            // in-server cutover host spawns THIS shard's per-shard cutover task on THIS shard's
            // LocalSet, CONCURRENTLY with the drain loop + connection tasks (the shard KEEPS SERVING
            // through Phase 1). Separate from the data inbox above, so the trigger never queues behind
            // cross-shard traffic. A closed channel (`None`) disables the arm to avoid a busy loop.
            maybe_cut = cutover_rx.recv(), if cutover_open => {
                match maybe_cut {
                    Some(start) => spawn_shard_cutover(&ctx, shard_index, start),
                    None => cutover_open = false,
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

/// Spawn THIS shard's per-shard cutover TASK on its OWN LocalSet (#638 slice-3), wiring the tested
/// [`run_shard_cutover_task`](crate::upgrade::cutover_coord::run_shard_cutover_task) (slice 2) into
/// the live shard. Invoked by the drain loop's 3rd select arm when the in-server cutover host delivers
/// a [`CutoverStart`](crate::upgrade::cutover_coord::CutoverStart):
///
/// 1. RE-ADOPT the host-accepted handoff stream onto THIS shard's tokio runtime (the host converted it
///    to a reactor-free `std` stream so it could cross the thread; the re-adopted tokio stream is now
///    reactor-bound to this shard and never crosses a thread again -- design risk 4).
/// 2. Build the `ensure` ring-install seam (`ensure_shard_ring` + `shard_store`), run as the task's
///    FIRST synchronous action so the observer ring is present before `freeze_cut` latches `F`. It
///    reuses the raft/replica ring when present (idempotent), so a raft node is never double-installed.
/// 3. `spawn_local` the task so it runs CONCURRENTLY with the drain loop + connection tasks: the shard
///    KEEPS SERVING through Phase 1. The `!Send` store/ring/stream never leave this thread; only the
///    `Send` `CutoverCoord` (inside `start`) coordinates the cross-shard barrier.
///
/// `now` is read from THIS shard's Env clock (the determinism seam, ADR-0003); the replid is the
/// node's per-boot repl history token when present (raft mode), else a zero sentinel (a non-raft node
/// has no replication identity, and the receiver ignores the HELLO replid on adopt).
#[cfg(unix)]
fn spawn_shard_cutover(
    ctx: &ServerContext,
    shard_index: usize,
    start: crate::upgrade::cutover_coord::CutoverStart,
) {
    let crate::upgrade::cutover_coord::CutoverStart {
        coord,
        shard,
        chunk_max,
        stream,
    } = start;
    // Step 1: re-adopt the host-accepted std stream onto THIS shard's runtime.
    let stream = match tokio::net::UnixStream::from_std(stream) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(
                shard = shard_index,
                error = %e,
                "ironcache: could not adopt the per-shard cutover handoff stream; skipping this \
                 shard's cutover (the host barrier fail-closes to Abort)"
            );
            return;
        }
    };
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    let replid = ctx
        .repl_history_id
        .unwrap_or_else(|| ironcache_repl::ReplId::from_bytes([0u8; 20]));
    // Step 2: the ring-install seam, captured into the task (run as its FIRST synchronous action).
    let ensure_ctx = ctx.clone();
    let ensure = move || {
        let ring = crate::serve::ensure_shard_ring(&ensure_ctx, shard_index);
        let store = shard_store(
            ensure_ctx.databases,
            ensure_ctx.info.maxmemory_policy,
            crate::serve::scan_reserved_bits(ensure_ctx.shards),
        );
        (store, ring)
    };
    // Step 3: spawn the !Send task on this shard's LocalSet (concurrent with serving). Detach the
    // JoinHandle (drop it): the fire-and-forget task runs the cutover to its own commit/abort
    // independently of the drain loop (dropping the handle does NOT cancel a spawned tokio task).
    drop(tokio::task::spawn_local(
        crate::upgrade::cutover_coord::run_shard_cutover_task(
            coord, shard, stream, ensure, replid, now, chunk_max,
        ),
    ));
    tracing::info!(
        shard = shard_index,
        "ironcache: streamed cutover started on this shard (Phase 1 runs while still serving)"
    );
}

/// Off unix there is NO streamed cutover (the handoff rides an AF_UNIX socket), so
/// [`CutoverStart`](crate::upgrade::cutover_coord::CutoverStart) is uninhabited and this is
/// unreachable; it exists to keep the drain loop's 3rd select arm uniform across platforms.
#[cfg(not(unix))]
fn spawn_shard_cutover(
    _ctx: &ServerContext,
    _shard_index: usize,
    start: crate::upgrade::cutover_coord::CutoverStart,
) {
    match start {}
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
            // dump (freeze + await the off-core persist thread). Awaiting it INLINE here PARKED this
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

/// Whether a client's watch on `watched`, keys of this shard, has caught a change.
pub(crate) fn has_changed(ctx: &ServerContext, watched: &[WatchEntry]) -> bool {
    if watched.is_empty() {
        return false;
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
/// `writes` tells whether it writes here, and `room` about how many bytes of data it adds.
pub(crate) fn let_in(
    ctx: &ServerContext,
    writes: impl FnOnce() -> bool,
    room: impl FnOnce() -> u64,
    watched: &[WatchEntry],
) -> Result<(), Refusal> {
    if crate::serve::is_shard_closed() && writes() {
        return Err(Refusal::Loading);
    }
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
        let names = || {
            commands
                .iter()
                .map(|request| (crate::serve::ascii_upper(request.command()), request))
        };
        let writes = || names().any(|(cmd_upper, _)| ironcache_server::is_write(&cmd_upper));
        let room = || {
            names()
                .map(|(cmd_upper, request)| room_needed(&cmd_upper, request))
                .sum()
        };
        let_in(ctx, writes, room, watched)?;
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

    // NOTE (#571): `__ICSAVE` is NOT handled here. Because the per-shard dump now YIELDS between
    // snapshot chunks (a bounded save tail, not a full-keyspace block), it is an ASYNC unit, and
    // [`run_shard_work`] gives it a task of its own BEFORE this synchronous `run_remote` is
    // reached (the yielding [`run_local_save`]). Keeping `run_remote` fully SYNCHRONOUS keeps the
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
    // OWNS it (the FNV `owner_shard`), which on a multi-shard node may be a SIBLING of the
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

    // -- THE `-LOADING` WRITE-QUIESCE GATE ON THE CROSS-SHARD PATH (#391, Decision 2 Option C). A
    // write to a key THIS shard OWNS but that a SIBLING home core received is dispatched HERE (via
    // the inbox), NOT through this shard's `route_and_dispatch`, so the quiesce must ALSO reject it
    // on the OWNING shard -- BEFORE `dispatch_remote_keyed` reaches the store's write funnel and
    // assigns a ring offset. Without this second gate a cross-shard write could land above this
    // shard's latched cut offset E during the brief window where the owner is quiesced but the
    // sender's home shard is not yet (the flag is PER-SHARD, so the two do not flip atomically). It
    // reads THIS (owning) shard's core-local flag on THIS shard's thread: one predictable-not-taken
    // bool load on the default path, short-circuiting the write classifier. Nothing that comes here is
    // being queued in a MULTI (a transaction's commands are sent once it runs), so the classifier
    // runs with `in_multi = false` / no staged batch. Reads pass straight through, and so does a
    // session, which had its turn when it got its locks.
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

/// The HOME-CORE side of a cross-shard hop (COORDINATOR.md #107): enqueue `request` to
/// the shard that owns its key, await the reply, and encode it on the home core with the
/// home connection's `proto`.
///
/// Build a oneshot, send the [`ShardWork`] to `inbox[target]` (AWAITS if that shard's
/// queue is full -- the back-pressure), then await the reply. If the send fails or the
/// oneshot errs (the owning shard's drain loop is gone, e.g. during shutdown), encode a
/// proto-shaped error so the connection gets a well-formed reply rather than a hang.
///
/// The home core does NOT re-apply `reply.deltas` (the owning shard already folded the
/// data deltas into its own counters); attributing the issuing connection's
/// `commands_processed` is the serve loop's job (it does so the same way for the local
/// fast path), so this function only produces the encoded reply bytes.
pub async fn dispatch_via(
    inbox: &Inbox,
    target: usize,
    request: &Request,
    db: u32,
    out: &mut Vec<u8>,
    proto: ProtoVersion,
) {
    // The full hop = the SEND half then the AWAIT half, back to back (the non-pipelined path).
    let rx = dispatch_via_send(inbox, target, request, db).await;
    finish_hop(rx, out, proto).await;
}

/// The SEND half of a cross-shard hop (COORDINATOR.md #107): build the oneshot, enqueue the
/// [`ShardWork`] to `inbox[target]`, and return the reply receiver WITHOUT awaiting it -- so a
/// PIPELINE of hops can be issued back-to-back (the owner is a single FIFO consumer that drains the
/// whole run) and their replies awaited together in [`finish_hop`], collapsing N serialized
/// round-trips into one. This is the same enqueue-all-then-await-all shape [`fan_out_all`] already
/// uses. Returns `None` if the owning shard's receiver is gone (shutdown / shard died); the caller
/// records that and [`finish_hop`] encodes the shard-unavailable error IN ORDER at assembly time.
///
/// `send().await` still applies the bounded-queue back-pressure (suspends only if the owner's queue
/// is full), exactly as the non-pipelined path did.
pub async fn dispatch_via_send(
    inbox: &Inbox,
    target: usize,
    request: &Request,
    db: u32,
) -> Option<oneshot::Receiver<ShardReply>> {
    let (tx, rx) = oneshot::channel::<ShardReply>();
    let work = ShardWork::Single {
        // Clone is cheap: Request is Vec<Bytes> (refcounted buffers).
        request: request.clone(),
        db,
        reply: tx,
    };
    inbox.send(target, work).await.then_some(rx)
}

/// As [`dispatch_via_send`] but takes the request BY VALUE (no clone) -- used by the #674 drain, which
/// already owns the request clone it grouped into a per-shard bucket. `None` = owner gone at send.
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

/// The AWAIT half of a cross-shard hop: await the reply from [`dispatch_via_send`] and encode it
/// into `out` with the home connection's `proto`. A `None` receiver (owner already gone at send) or
/// an oneshot error (owner died mid-flight) both encode the proto-shaped shard-unavailable error --
/// byte-identical to the fused [`dispatch_via`]. The home core deliberately does NOT re-apply
/// `reply.deltas` (the owning shard already folded those data counters into its own `ShardState`;
/// applying them here too would double-count); the issuing connection's `commands_processed` is
/// bumped by the serve loop, matching the local fast path.
pub async fn finish_hop(
    rx: Option<oneshot::Receiver<ShardReply>>,
    out: &mut Vec<u8>,
    proto: ProtoVersion,
) {
    match rx {
        Some(rx) => match rx.await {
            Ok(reply) => {
                let _ = &reply.deltas;
                encode_into(out, &reply.value, proto);
            }
            Err(_) => encode_into(out, &Value::error(shard_unavailable_error()), proto),
        },
        None => encode_into(out, &Value::error(shard_unavailable_error()), proto),
    }
}

/// The receiver for a coalesced [`ShardWork::Batch`] (#674): one [`ShardReply`] per request, in order.
pub type BatchReceiver = oneshot::Receiver<Vec<ShardReply>>;

/// Encode ONE already-awaited, demuxed hop reply into `out` (the #674 coalescing drain): `Some(value)`
/// encodes it with `proto`; `None` (the owning shard was gone, or a short batch reply) encodes the
/// proto-shaped shard-unavailable error IN ORDER -- byte-identical to [`finish_hop`]'s paths. The
/// caller has already awaited the (batched) reply and pulled this hop's `Value` out of it in wire
/// order, so this is the pure encode step.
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
/// Like [`dispatch_via`], the home core does NOT re-apply the reply's deltas (the owning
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
        match inbox.turn(request).await {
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
/// byte-for-byte the [`dispatch_via`] / [`dispatch_one_value`] pattern that Stage 1 routing already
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
/// picks one); SCAN uses the single-target [`dispatch_via`] instead (it hops to ONE shard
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
    let reply = match inbox.turn(request).await {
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
        let reply = match inbox.turn(&req).await {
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

/// Fan an `__ICSAVE` out to EVERY shard for a full cross-shard SAVE (#58/#571), running the home
/// shard's dump on the YIELDING save path INLINE (no self-channel hop) and every other shard off
/// its own drain loop. Returns the `(shard_index, reply)` pairs in NO guaranteed order (the caller
/// maps each shard's reply to its manifest entry by the index it built).
///
/// This mirrors [`fan_out_split`] structurally (enqueue every REMOTE sub-request first so the shards
/// dump concurrently, then run the HOME shard's partial locally, then gather the remote replies), but
/// the home partial is the ASYNC yielding [`run_local_save`] -- which awaits between snapshot chunks
/// so shard 0 services its OWN queued writes during its dump too (the entire benefit for a
/// single-shard node) -- and a synchronous `FnOnce` local closure cannot express that await. NO
/// `RefCell` borrow is held across any await: `run_local_save` releases its per-chunk store borrow
/// before each yield, exactly like `fan_out_split`'s no-borrow-across-await contract.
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
    // The home shard's __ICSAVE, deferred so its inline yielding dump runs AFTER every remote
    // sub-request is enqueued (so the shards dump concurrently), exactly as fan_out_split orders it.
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

    // The HOME shard dumps its OWN partition INLINE on the YIELDING path (no self hop): it awaits
    // between chunks with the per-chunk store borrow released, so shard 0 services its queued writes
    // during its own dump too.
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

/// Run ONE shard's `__ICSAVE <save_unix_secs> <shard_index> <dir>` against THIS shard's store
/// (#58 persistence, #576 per-slot Arc-COW off-thread persist): DUMP this shard's whole partition to
/// `<dir>/dump-shard-<shard_index>.icss` ATOMICALLY (tmp -> fsync -> rename) and return its manifest
/// entry encoded as `*3 [:shard :keys :crc]` (see [`crate::persist::encode_save_reply`]). On an I/O
/// error it returns a proto error the home core surfaces as a failed SAVE.
///
/// ## Per-slot Arc-COW freeze (#576): the shard does NO O(N) copy; the datapath stays uncontended
///
/// The seconds-long p99.9 stalls (#576) were NOT the encode+fsync (#586 already moved those off-thread)
/// -- they were the O(N) `snapshot_chunk` COPY of the whole keyspace into owned records, which HAD to
/// stay on the serving core (the store is `!Send`) and contended the datapath on memory bandwidth
/// (throttling only STRETCHED that contention). This fix removes the serving-side copy entirely:
///
/// - FREEZE: the shard calls [`ShardStore::begin_save`](ironcache_store::ShardStore::begin_save), which
///   takes an `Arc` clone of every non-empty slot table (O(slots) atomic refcount bumps, NOT an
///   O(N-keys) copy) and flips the store's `saving` flag. Returns a `Vec<FrozenSlot>`. A SHORT
///   `borrow_mut`, dropped immediately.
/// - HAND OFF: the frozen slots move to a DEDICATED persist thread (`std::thread`, `ic-persist-<n>`)
///   which does ALL the O(N) work OFF the serving core --
///   [`dump_frozen_slots`](ironcache_persist::dump_frozen_slots) iterates each frozen slot's entries,
///   reconstructs + encodes each (`to_kvobj` + `encode_kvobj` + CRC), then
///   [`write_shard_dump`](ironcache_persist::write_shard_dump)s the sealed file ATOMICALLY. It touches
///   ONLY the frozen `Arc`s + the filesystem, never a live shard cell.
/// - SERVE THROUGHOUT: while the persist thread runs, the shard task AWAITS the result on a
///   `tokio::sync::oneshot` (a cross-thread wake, NOT a blocking join), so the shard keeps serving.
///   Datapath reads share the frozen `Arc`s (a shared deref, no atomic); datapath writes COW a still
///   frozen slot on first touch (`Arc::make_mut`, a one-time ~0.7ms deep-clone per written slot) and
///   then mutate the fresh copy, so a write is NEVER visible in the concurrent dump and NEVER touches a
///   pointee the persist thread reads.
/// - END: once the result arrives (success OR error -- both mean the persist thread's closure has fully
///   exited, so all its reads are done and its `FrozenSlot`s are dropped), the shard clears the `saving`
///   flag via [`ShardStore::end_save`](ironcache_store::ShardStore::end_save). It is cleared ONLY here
///   (not on task cancellation): if this task is cancelled at shutdown the flag stays set, which is the
///   SAFE direction (the datapath keeps COWing + skips freq bumps, never racing the still-running
///   persist thread) on an already-exiting process.
///
/// So the ONLY shard-thread cost is O(slots) refcount bumps at freeze plus a one-time COW per slot that
/// is actually written DURING the save; the whole O(N) encode+fsync is off the serving core. That is
/// what reaches ms-class datapath latency during a save (the p99.9 lever #571/#578/#586 could not).
///
/// ## Consistency (#576): a per-shard POINT-IN-TIME as of the freeze (stronger than #571)
///
/// Because a write COWs a still-frozen slot before mutating it, the entries the persist thread reads are
/// IMMUTABLE for the save, so the dump is a per-shard POINT-IN-TIME view AS OF `begin_save`: a key
/// written mid-save keeps its PRE-freeze value in the dump (or is omitted if newly created), while the
/// live store keeps the new value. This is STRONGER than the pre-#576 chunked walk (which could capture
/// a mid-dump write). Cross-shard it stays FUZZY (each shard freezes at its own instant), the accepted
/// cache warm-start tradeoff (see [`ironcache_persist`]).
///
/// ## Crash-safety (unchanged, #530): the manifest is written LAST
///
/// The persist thread writes only this shard's per-shard file (atomic tmp -> fsync -> rename). The
/// manifest -- the COMMIT POINT -- is still written LAST by the home core via
/// [`ironcache_persist::write_manifest`] only AFTER every shard's reply (each returned only once its
/// persist thread FINISHED its file write). So a crash between the per-shard writes and the manifest
/// leaves the PRIOR committed snapshot intact, and a torn/un-committed `.icss` (a cancelled/panicked
/// save) is ignored by load. `now` is read from THIS shard's Env clock (ADR-0003, the lazy-expiry
/// basis); the save produces NO counter deltas.
///
/// ## Save-backpressure throttle (#578): now INERT for the tail (the copy it throttled is gone)
///
/// The `save-backpressure-percent` knob stays settable (CONFIG), but the freeze-based save does NO
/// serving-side copy loop for it to throttle, so it no longer paces the datapath -- consistent with the
/// #576 finding that throttling only STRETCHED (never bounded) the during-save tail. It is not read
/// here.
/// The parsed `__ICSAVE` request (#676): the shard index, the target snapshot dir, and the DELTA mode
/// (`Some((base_epoch, delta_epoch))` for a delta save, `None` for a base save).
type IcsaveParsed = (u32, std::path::PathBuf, Option<(u64, u64)>);

/// Parse `__ICSAVE <save_unix_secs> <shard_index> <dir> [base_epoch delta_epoch]` (#676) into the
/// shard index, the target dir, and the DELTA mode (the trailing epochs; their PRESENCE marks a delta
/// save, both-or-neither). Returns a malformed-request error `Value` on any bad shape. The save
/// timestamp arg is validated but unused here (`now` comes from the shard Env clock, ADR-0003).
fn parse_icsave(request: &Request) -> Result<IcsaveParsed, Value> {
    let malformed = |m: &str| {
        Err(Value::error(ironcache_protocol::ErrorReply::err(
            m.to_owned(),
        )))
    };
    let (Some(secs_arg), Some(shard_arg), Some(dir_arg)) = (
        request.args.get(1),
        request.args.get(2),
        request.args.get(3),
    ) else {
        return malformed("malformed __ICSAVE");
    };
    let parse_u64 = |b: &bytes::Bytes| {
        std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
    };
    let (Some(_save_secs), Some(shard_index)) = (parse_u64(secs_arg), parse_u64(shard_arg)) else {
        return malformed("malformed __ICSAVE");
    };
    #[allow(clippy::cast_possible_truncation)]
    let shard_index = shard_index as u32;
    let dir = std::path::PathBuf::from(String::from_utf8_lossy(dir_arg).into_owned());
    // A DELTA save appends `base_epoch` (arg[4]) + `delta_epoch` (arg[5]); their ABSENCE is a BASE
    // save (the default / pre-delta shape). Both-or-neither: a lone/unparseable epoch is malformed.
    let delta_mode = match (request.args.get(4), request.args.get(5)) {
        (Some(be), Some(de)) => {
            let (Some(base_epoch), Some(delta_epoch)) = (parse_u64(be), parse_u64(de)) else {
                return malformed("malformed __ICSAVE delta epochs");
            };
            Some((base_epoch, delta_epoch))
        }
        (None, None) => None,
        _ => return malformed("malformed __ICSAVE delta args"),
    };
    Ok((shard_index, dir, delta_mode))
}

/// Encode + atomically write ONE shard's save file for the decided mode (#676): the whole frozen
/// keyspace as a BASE `dump-shard-<n>.icss`, or ONLY the drained dirty keys (each a PUT of the frozen
/// value or a TOMBSTONE) as a DELTA `dump-shard-<n>-delta-<epoch>.icsd`. Returns the manifest reply the
/// home core collects. Runs ON the persist thread (the caller wraps it in `catch_unwind`); touches
/// only the frozen `Arc`s + the filesystem.
fn encode_shard_save(
    delta_mode: Option<(u64, u64)>,
    frozen: &[ironcache_store::FrozenSlot],
    dirty_for_delta: &[(u32, Box<[u8]>)],
    shard_index: u32,
    now: UnixMillis,
    dir: &std::path::Path,
) -> std::io::Result<crate::persist::SaveReply> {
    match delta_mode {
        None => {
            let dump = ironcache_persist::dump_frozen_slots(frozen, shard_index, now);
            ironcache_persist::write_shard_dump(&dump, shard_index, dir)
                .map(crate::persist::SaveReply::Base)
        }
        Some((base_epoch, delta_epoch)) => {
            let dump = ironcache_persist::build_delta_from_frozen(
                frozen,
                dirty_for_delta,
                shard_index,
                base_epoch,
                delta_epoch,
                now,
            );
            ironcache_persist::write_delta_file(&dump, shard_index, base_epoch, delta_epoch, dir)
                .map(crate::persist::SaveReply::Delta)
        }
    }
}

async fn save_shard_local(ctx: &ServerContext, request: &Request) -> Value {
    let (shard_index, dir, delta_mode) = match parse_icsave(request) {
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

    // FREEZE (#576): Arc-clone every non-empty slot table (O(slots), no O(N-keys) copy) and set the
    // store's `saving` flag, so the datapath COWs a frozen slot on its first write and skips the shared
    // freq bump for the save window. A SHORT `borrow_mut`, dropped at the end of this block -- no
    // store borrow is held across the await below.
    //
    // #676 EPOCH CUT: when incremental delta snapshots are configured, take the dirty set AT the
    // freeze instant, in the SAME borrow -- ensure per-shard dirty tracking is armed, then drain the
    // keys mutated since the last save. On a DELTA save this drained set IS the delta's key list
    // (encoded below); on a BASE save it is discarded (the base re-reads the whole frozen store), but
    // draining STILL resets the "since" point so the NEXT delta captures only writes after this cut.
    // When the flag is off (the default) this is skipped entirely and the save is a plain base.
    let (frozen, dirty_at_cut, live_keys) = {
        let mut store = store_rc.borrow_mut();
        let frozen: Vec<ironcache_store::FrozenSlot> = store.begin_save();
        let dirty = if ctx.boot.snapshot_deltas {
            store.enable_dirty_tracking();
            store.take_dirty_keys()
        } else {
            None
        };
        // The live key count, only when metering (the fraction's denominator).
        let live = dirty.as_ref().map(|_| store.len() as u64);
        (frozen, dirty, live)
    };
    if let (Some(dirty), Some(live)) = (&dirty_at_cut, live_keys) {
        // Real-server #676 telemetry (INFO, so an operator who opted into snapshot_deltas actually
        // sees it): distinct keys changed since the last save (the delta's size) vs the live count --
        // the dirty FRACTION that the go/no-go turned on. Once per save per shard, opt-in only.
        tracing::info!(
            shard = shard_index,
            dirty_keys = dirty.len(),
            live_keys = live,
            "#676 snapshot epoch cut"
        );
    }

    // For a DELTA save, the drained dirty set IS the delta's key list -- move it (owned) to the
    // persist thread. A delta requested with NO dirty set (tracking was never armed) would silently
    // encode an EMPTY delta and drop those writes on reload; fail the save loudly instead. On a base
    // save the set (if any) is simply dropped here.
    let dirty_for_delta: Vec<(u32, Box<[u8]>)> = if delta_mode.is_some() {
        let Some(dirty) = dirty_at_cut else {
            store_rc.borrow_mut().end_save();
            return Value::error(ironcache_protocol::ErrorReply::err(
                "delta __ICSAVE with no armed dirty set",
            ));
        };
        dirty.into_iter().collect()
    } else {
        drop(dirty_at_cut);
        Vec::new()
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
            // OFF the serving core: iterate the frozen slots, reconstruct + encode each entry (the
            // `to_kvobj` deep-clone + `encode_kvobj` codec + CRC), and write the sealed file ATOMICALLY.
            // Touches ONLY the frozen `Arc`s (de-facto immutable for the save -- the datapath COWs before
            // any write) + the filesystem, never a live shard cell (ADR-0002 datapath isolation).
            //
            // #585: run the encode+write under `catch_unwind` so a panic here (an encode bug, a
            // filesystem edge) is LOGGED with its cause instead of surfacing to the shard only as an
            // opaque `RecvError`. On a panic the save fails (turned into an `io::Error`); the DURABLE
            // prior snapshot is intact (the manifest is written last), so this is a failed save, never
            // data loss. `AssertUnwindSafe` is sound: the caught closure only READS the frozen `Arc`s
            // (immutable for the save) + the filesystem, so a mid-encode unwind leaves no shared state
            // observably broken (the frozen slots are dropped below regardless).
            let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                encode_shard_save(
                    delta_mode,
                    &frozen,
                    &dirty_for_delta,
                    shard_index,
                    now,
                    &dir_for_thread,
                )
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
            // Release the frozen `Arc`s NOW (all reads + the file write are done): a slot that the
            // datapath COW'd away is freed here (no live reader remains); a still-shared slot just
            // decrements its atomic refcount. Done BEFORE the send so that by the time the shard clears
            // `saving` every live slot is back to strong_count 1.
            drop(frozen);
            // The receiver may be gone (this save task was cancelled at shutdown): the send error is
            // harmless -- the un-committed `.icss` is ignored by load (the manifest is written last).
            let _ = done_tx.send(result);
        });
    if let Err(e) = spawned {
        // The spawn consumed + dropped `frozen` (releasing the frozen `Arc`s), but the `saving` flag is
        // still set: clear it so the datapath resumes its fast path, then surface the failure.
        store_rc.borrow_mut().end_save();
        return Value::error(ironcache_protocol::ErrorReply::err(format!(
            "save failed: cannot spawn persist thread: {e}"
        )));
    }

    // AWAIT the persist thread's atomic file-write result WITHOUT blocking the executor. The shard keeps
    // serving throughout: reads share the frozen `Arc`s, writes COW. A `RecvError` (the result sender
    // dropped) means the persist thread panicked -- surfaced as a failed save, not a hang.
    let result = done_rx.await;
    // END (#576): clear the `saving` flag. All three arms below mean the persist thread's closure has
    // FULLY exited (it dropped `frozen` and its `done_tx` before/at return), so its reads are complete
    // and no freq bump resuming here can race them. Cleared only on this normal-completion path (a
    // cancelled task never reaches here -- the flag then safely stays set on an exiting process).
    store_rc.borrow_mut().end_save();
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

/// Run the HOME shard's `__ICSAVE` partial LOCALLY (#58 persistence, #571 yielding, #576 off-thread
/// persist), returning the home shard's [`ShardReply`]. This is the async local step [`fan_out_save`]
/// runs for the home shard: the home core does NOT round-trip its OWN save through its channel; it
/// dumps inline via the SAME [`save_shard_local`] every remote shard runs (so the home shard's file is
/// byte-identical to a remote shard's), COPYING chunk-by-chunk to its dedicated persist thread and
/// awaiting between chunks so the home shard's OWN queued writes are serviced during its dump too. A
/// save produces no counter deltas, so the reply carries default deltas. The per-chunk store borrow is
/// released before each yield (the no-borrow-across-await contract).
pub async fn run_local_save(ctx: &ServerContext, request: &Request) -> ShardReply {
    ShardReply {
        value: save_shard_local(ctx, request).await,
        deltas: CounterDeltas::default(),
    }
}

/// LOAD this shard's slice of the committed snapshot into its store at boot (#58 load-on-boot),
/// RE-SHARDING across any shard-count change (the C1 fix). THIS shard reads EVERY manifest shard
/// file and keeps only the keys it OWNS under the CURRENT shard count (`ctx.shards`), using the
/// SAME `ironcache_server::owner_shard` hash the router routes a single-key command with. So a
/// snapshot saved with N shards loads CORRECTLY into a node with M != N shards: with fewer shards
/// no key is lost (every file is read), with more shards no GET misroutes (each key lands on its
/// real owner). A missing manifest / a missing or torn shard file loads NOTHING for that file (the
/// shard's keys from it are absent, never corrupt-loaded). Synchronous: the store borrow is taken +
/// released here (no `.await` held across it), and `now` is read from THIS shard's Env clock (the
/// determinism seam, ADR-0003: an already-expired key is dropped on load).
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
    // The CURRENT shard count: the router computes owner_shard(key, shard_count), so re-shard with
    // the SAME count + hash the live serve loop routes with.
    let shard_count = ctx.shards.max(1);
    // Load from the dir THIS boot resolved (#390): the tmpfs upgrade-handoff staging dir when a
    // valid, fresher-or-equal handoff is present, else the durable `data_dir`. Resolved ONCE at
    // `PersistState::from_config`, so every shard loads from the SAME source (no mid-boot flap).
    let load_dir = &persist.boot_load_dir;
    let (loaded, evicted, over_budget) = {
        let mut store = store_rc.borrow_mut();
        let loaded = ironcache_persist::load_shard_resharded(
            &mut store,
            load_dir,
            shard_index,
            shard_count,
            now,
            ironcache_server::owner_shard,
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
    if loaded > 0 {
        tracing::info!(
            shard = shard_index,
            loaded,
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

    // #391 PR-6 DURABLE-RECOVERY MERGE (W2): when this boot loaded from a PROMOTED streamed-cutover
    // dir, the bulk above is state@F; MERGE the bounded promoted delta log `(F, E]` so the recovered
    // store is state@E -- exactly what a NEW that crashed AFTER `Commit` must come back with (the
    // cutover promotes bulk + delta together, and today's loader read only the bulk). A normal
    // (non-cutover) `data_dir` has NO delta file, so this is a cheap existence probe that no-ops and
    // the default boot is byte-unchanged. Single-node upgrade keeps the shard layout, so shard N's
    // delta aligns with shard N's bulk. A torn delta is logged LOUDLY (fail-closed: the tail is not
    // half-applied) but does not block boot (matching the bulk loader's lenient torn-file posture).
    let shard_u32 = u32::try_from(shard_index).unwrap_or(u32::MAX);
    if crate::upgrade::commit::has_promoted_delta(load_dir, shard_u32) {
        let mut store = store_rc.borrow_mut();
        match crate::upgrade::commit::replay_promoted_delta(&mut store, load_dir, shard_u32, now) {
            Ok(applied) if applied > 0 => tracing::info!(
                shard = shard_index,
                applied,
                "ironcache: merged promoted streamed-cutover delta log (recovered state@E)"
            ),
            Ok(_) => {}
            Err(e) => tracing::error!(
                shard = shard_index,
                error = %e,
                "ironcache: promoted streamed-cutover delta log is torn; recovered the bulk only \
                 (state@F). This is a NEW-crash-after-commit recovery with a corrupt tail."
            ),
        }
    }
}

/// #391 PR-2: the RECEIVER-role boot decision for [`run_drain_loop`], resolving to whether the shard's
/// store was loaded over the streamed-handoff socket (vs. the default disk load).
///
/// Returns:
/// - `Ok(false)` when this process is NOT the streamed-handoff receiver (no `handoff_socket`, or the
///   default sender role) -- the caller then takes the unchanged disk load. This is the common path
///   and the ONLY one a default deployment (or any non-unix build) ever takes.
/// - `Ok(true)` when this shard's store was pulled over the socket and INSTALLED (adopted) into its
///   thread-local store on the fully verified, cutover-acked path.
/// - `Err(())` when the receive FAILED at any point: NOTHING was installed (the live store handle is
///   untouched) and the caller must abort this shard's boot WITHOUT serving or signaling readiness.
///
/// SCOPE (PR-2 is the LOAD + install only): a received shard MUST NOT start serving client traffic
/// yet. The global serving gate + the serve-flip are PR-5, and the orchestrator that spawns the
/// sibling (and keeps its client acceptor closed until the flip) is PR-6; no live deployment enters
/// receive mode before PR-6 wires that spawn, so this path is dormant until then.
///
/// The streamed handoff is AF_UNIX-only, so the receive machinery is `#[cfg(unix)]`; on other
/// platforms the sibling stub always returns `Ok(false)` (disk load).
#[cfg(unix)]
async fn resolve_receive_role(ctx: &ServerContext, shard_index: usize) -> Result<bool, ()> {
    let Some(plan) = crate::upgrade::drive::HandoffPlan::receiver_from_config(&ctx.boot) else {
        return Ok(false); // not the receiver -> the caller takes the unchanged disk load.
    };
    match receive_shard_from_handoff(ctx, &plan, shard_index).await {
        Ok(final_offset) => {
            // #638 slice-4 RECEIVER FLIP BARRIER: THIS shard committed (its store was received +
            // adopted). Report the commit to the process-global cross-shard flip barrier; the LAST
            // shard to report performs the single all-or-nothing `set_serving(true)` flip, so the
            // sibling begins serving only AFTER every shard committed -- never on the first shard's
            // commit while a sibling shard is still receiving (which would serve a not-ready store).
            crate::serve::report_receiver_shard_committed();
            tracing::info!(
                shard = shard_index,
                final_offset = final_offset.0,
                "ironcache: shard loaded via streamed handoff (receiver role); store installed"
            );
            Ok(true)
        }
        Err(e) => {
            // Data-safe abort: NOTHING is installed (the live store handle is untouched) and this
            // shard does NOT report a commit, so the cross-shard flip barrier never reaches N and the
            // process-global serve gate stays `false` -- the sibling never serves a partial keyspace.
            tracing::error!(
                shard = shard_index,
                error = %e,
                "ironcache: streamed-handoff receive-load FAILED; installing nothing (data-safe \
                 abort, shard left unready + node kept unserving via the flip barrier)."
            );
            Err(())
        }
    }
}

/// The non-unix stub of [`resolve_receive_role`]: the streamed handoff rides an AF_UNIX socket, so on
/// a non-unix build there is never a receiver role -- this always resolves to `Ok(false)` (disk load),
/// keeping the boot path byte-unchanged there.
#[cfg(not(unix))]
async fn resolve_receive_role(_ctx: &ServerContext, _shard_index: usize) -> Result<bool, ()> {
    Ok(false)
}

/// #391 PR-2 / #638: connect to the handoff socket for THIS shard and pull its store into the
/// thread-local [`ShardStoreImpl`], adopting ONLY on the fully verified, cutover-COMMITTED path.
///
/// The receiver dials the sender's node-local socket (retrying while it is not yet bound, bounded by
/// the plan timeout), then drives the **PR-4 commit protocol** (bulk -> `BulkStaged` -> delta ->
/// `Prepared` -> await `Commit`/`Abort` -> `Served`) via [`receive_shard_into`] into a FRESH store
/// (offset-gated apply, `first == F+1` contiguity, `applied == final_offset`, CRC + db-count verified
/// inside the transport). Only a COMMITTED result is installed; on ANY error/abort nothing is installed
/// and the live store is untouched. `now` is read from THIS shard's Env clock (the determinism seam,
/// ADR-0003), and `make_store` builds the SAME concrete [`ShardStoreImpl`] the live serve path uses, so
/// the installed store is type-identical.
///
/// # Errors
/// Any [`HandoffError`] from the connect, the staging setup, or the transport (socket error, timeout,
/// verify/contiguity failure, or a peer abort).
#[cfg(unix)]
async fn receive_shard_from_handoff(
    ctx: &ServerContext,
    plan: &crate::upgrade::drive::HandoffPlan,
    shard_index: usize,
) -> Result<ReplOffset, HandoffError> {
    let reserved_bits = crate::serve::scan_reserved_bits(ctx.shards);
    let policy = ctx.info.maxmemory_policy;
    let dbs = ctx.databases;
    let store_rc = shard_store(dbs, policy, reserved_bits);
    let now = UnixMillis(shard_env().borrow().now_unix_millis());
    // CONNECT to the sender's PER-SHARD handoff socket `<base>.<shard_index>` (#638 PR-1): shard i
    // binds/connects its own suffixed path so its stream is reactor-bound to shard i and never
    // crosses a thread (deterministic i<->i pairing). The sender's HELLO still carries the shard id
    // the transport verifies. The base `plan.socket` stays the well-known rendezvous both ends agree
    // on; only the per-shard suffix is derived (inside `connect_handoff_for_shard`).
    tracing::debug!(
        shard = shard_index,
        base_socket = %plan.socket.display(),
        "ironcache: receiver role connecting to per-shard handoff socket (<base>.<shard>) for shard boot-load"
    );
    let mut stream =
        crate::upgrade::drive::connect_handoff_for_shard(&plan.socket, shard_index, plan.timeout)
            .await?;
    // The PR-4 receiver needs a per-shard STAGING dir (Refinement A: fsync the bulk state@F + the
    // bounded delta before `Prepared`). A throwaway per-shard/per-pid dir under the system temp,
    // removed after the receive regardless of outcome; the durable copy on COMMIT lands in `data_dir`.
    let staging_dir = std::env::temp_dir().join(format!(
        "ic-cutover-recv-{}-shard-{shard_index}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&staging_dir);
    let staging = crate::upgrade::commit::Staging::new(&staging_dir)?;
    // The node data dir (when persistence is configured): the committed shard's state@E is durably
    // published there so a subsequent NEW boot reloads it. `None` on a persistence-off receiver (the
    // adopt is then in-memory-only, matching a non-persistent node's steady state).
    let data_dir = ctx.boot.data_dir.clone();
    let result = receive_shard_into(
        &mut stream,
        &store_rc,
        move || crate::serve::fresh_shard_store(dbs, policy, reserved_bits),
        dbs,
        now,
        plan.timeout,
        &staging,
        data_dir.as_deref(),
    )
    .await;
    // Remove the throwaway staging dir (the durable copy, if any, is already in `data_dir`).
    let _ = std::fs::remove_dir_all(&staging_dir);
    result
}

/// #391 PR-2 / #638 (the testable seam): pull a shard's store from `stream` and, on the fully verified
/// cutover-COMMITTED path ONLY, INSTALL it as the thread-local store `store_rc`.
///
/// This drives the **PR-4 commit protocol** the live SIGUSR1 sender speaks (`run_shard_cutover_task`
/// -> `sender_phase1_bulk` / `send_delta_await_prepared` / `send_commit` / `await_served`), NOT the
/// legacy `recv_shard` (which only ever sent `HELLO_ACK` + `CutoverAck` and so DEADLOCKED the live
/// sender waiting on `BulkStaged` -- the bug the #638 slice-5 real-server acceptance surfaced):
/// 1. [`receive_shard_to_prepared`](crate::upgrade::commit::receive_shard_to_prepared): recv bulk ->
///    fsync it to `staging` -> `BulkStaged` -> recv + verify the bounded delta -> fsync it -> `Prepared`.
/// 2. [`recv_await_commit`](crate::upgrade::stream::recv_await_commit): await the host's cross-shard
///    `Commit`/`Abort` (the receiver's half of the write-authority transfer -- NOTHING is served before
///    a `Commit`, so an aborted flip never leaves a half-adopted shard).
/// 3. On `Commit`: when a `data_dir` is configured, DURABLY publish this shard's `state@E` to
///    `dump-shard-<n>.icss` (per-shard-safe, so a NEW crash right after the cutover cannot lose the
///    adopted keyspace), then `Served` (unblocking the sender's `await_served` so the OLD drains +
///    exits), then ADOPT the store in ONE statement -- mirroring the HA-7d full-sync atomic swap so a
///    mid-stream error leaves `store_rc` exactly as it was.
/// 4. On `Abort` / ANY error: install NOTHING (the live store handle is untouched). The caller does not
///    report to the receiver flip barrier, so the sibling never serves a partial keyspace.
///
/// Generic over the store hooks + stream so it is driven directly over a `UnixStream::pair` in the unit
/// tests, and concretely over the real socket by [`receive_shard_from_handoff`]. `staging` is the
/// per-shard Refinement-A staging area; `data_dir` (when `Some`) is the node data dir the promoted
/// snapshot lands in.
///
/// # Errors
/// Any [`HandoffError`] from the transport; on error nothing is installed.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)] // the receiver's PR-4 inputs; mirrors the sender primitives.
async fn receive_shard_into<E, A, S, M>(
    stream: &mut S,
    store_rc: &Rc<RefCell<ShardStore<E, A>>>,
    make_store: M,
    expected_databases: u32,
    now: UnixMillis,
    timeout: Duration,
    staging: &crate::upgrade::commit::Staging,
    data_dir: Option<&std::path::Path>,
) -> Result<ReplOffset, HandoffError>
where
    E: EvictionHook,
    A: AccountingHook,
    S: AsyncRead + AsyncWrite + Unpin,
    M: FnMut() -> ShardStore<E, A>,
{
    use crate::upgrade::commit::receive_shard_to_prepared;
    use crate::upgrade::stream::{ShardCommit, recv_await_commit, send_served};

    // PHASE 1 + 3: recv bulk (fsync to staging, outside the outage) -> BulkStaged -> recv + verify the
    // bounded delta (fsync) -> Prepared. Bounded so a hung/wedged sender aborts rather than hangs.
    let (prepared, _entry) = match tokio::time::timeout(
        timeout,
        receive_shard_to_prepared(stream, make_store, expected_databases, now, staging),
    )
    .await
    {
        Ok(res) => res?,
        Err(_elapsed) => {
            return Err(HandoffError::Timeout {
                phase: "recv-shard",
            });
        }
    };

    // AWAIT the host's cross-shard COMMIT/ABORT. On a dropped socket (host crash before Commit) this
    // fail-closes -> the receiver adopts nothing (no split-brain).
    let committed = match tokio::time::timeout(timeout, recv_await_commit(stream, prepared)).await {
        Ok(res) => res?,
        Err(_elapsed) => {
            return Err(HandoffError::Timeout { phase: "commit" });
        }
    };
    let loaded = match committed {
        ShardCommit::Committed(loaded) => *loaded,
        // The flip aborted (a sibling shard failed, or the host aborted): adopt NOTHING.
        ShardCommit::Aborted => return Err(HandoffError::Aborted),
    };

    // DURABLE PUBLISH (state@E) BEFORE the OLD exits: write this shard's `dump-shard-<n>.icss` to the
    // node data dir so a subsequent NEW boot reloads state@E and a NEW crash right after the cutover
    // cannot lose the adopted keyspace. Per-shard-safe (distinct file), and the OLD is already quiesced
    // (state@E too), so a concurrent OLD save is benign (identical content, atomic tmp->rename).
    // BEST-EFFORT: the sender has RELEASED authority + sent Commit, so an error here must NOT abort the
    // adopt (that would strand a W3 standby); the in-memory adopt below still stands.
    if let Some(dir) = data_dir {
        let _ = std::fs::create_dir_all(dir);
        if let Err(e) = ironcache_persist::save_shard_to_dir(&loaded.store, loaded.shard, dir, now)
        {
            tracing::error!(
                shard = loaded.shard,
                error = %e,
                "ironcache: streamed-handoff receiver could not durably publish state@E to data_dir; \
                 the in-memory adopt still stands (a NEW crash before its own next save would be cold)"
            );
        }
    }

    // SERVED: tell the sender the commit landed (its `await_served` returns -> the OLD drains + exits).
    send_served(stream).await?;

    // ADOPT: install the verified store as THIS shard's thread-local store in one statement. Only
    // reached on a COMMITTED flip, so the live handle is never left half-populated.
    let final_offset = loaded.final_offset;
    *store_rc.borrow_mut() = loaded.store;
    Ok(final_offset)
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
            // Read the LIVE policy each tick so a `CONFIG SET save` is honored without a restart.
            let (interval_secs, min_changes) = ctx.runtime.save_policy();
            let now_secs = shard_env().borrow().now_unix_millis() / 1_000;
            if interval_secs == 0 {
                // The periodic save is OFF: keep the window anchored at now so turning the policy
                // ON later starts a fresh interval rather than firing immediately on stale elapsed.
                window_start = now_secs;
                continue;
            }
            // Not enough wall-clock has elapsed for this interval yet.
            if now_secs.saturating_sub(window_start) < interval_secs {
                continue;
            }
            // The interval elapsed: open a fresh window regardless of whether we save below, so a
            // skipped (too-few-changes) tick does not re-fire every poll.
            window_start = now_secs;
            // Skip if too few writes happened since the last save (the `changes` half of the Redis
            // `save <seconds> <changes>` policy). `min_changes == 0` always fires.
            let dirty = persist.dirty();
            if dirty < min_changes {
                continue;
            }
            // Serialize against a concurrent SAVE/BGSAVE; if one is already running, skip this tick.
            // The RAII guard releases the latch on completion, panic, OR cancellation (H3).
            let Some(_guard) = persist.try_begin_save() else {
                continue;
            };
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
pub async fn fan_out_pubsub(inbox: &Inbox, request: &Request, home: usize) -> Value {
    // The broadcast request: the internal verb + the original subcommand and its args.
    let mut args: Vec<bytes::Bytes> = Vec::with_capacity(request.args.len());
    args.push(bytes::Bytes::from_static(ironcache_server::ICPUBSUB));
    args.extend(request.args[1..].iter().cloned());
    let ic_request = Request { args };

    // `db` is irrelevant to introspection (channels are a single cross-DB namespace this pass);
    // pass 0 for envelope symmetry with the other fan-outs.
    let replies = fan_out_all(inbox, &ic_request, 0, home, || ShardReply {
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
}

/// #391 PR-2 RECEIVER-role load tests: the boot-substitution install step ([`receive_shard_into`])
/// driven over a `UnixStream::pair` by the merged PR-1 frozen sender (`send_shard_from_frozen` /
/// `send_bulk_from_frozen`), in ONE process (no sibling). The data-safety focus: a successful receive
/// installs EXACTLY the sender's keyspace (value + encoding + absolute TTL) as the thread-local store,
/// and on ANY error NOTHING is installed (the live store is never left half-populated). The wire-level
/// contiguity / `first == F+1` / `applied == final_offset` gates live in and are exercised by
/// `upgrade::stream`; here we prove the ADOPT-ONLY-ON-ACK / DROP-ON-ERROR install contract this PR
/// adds, plus a real receiver-side verify failure (a db-count mismatch) that installs nothing.
#[cfg(all(test, unix))]
mod receiver_load_tests {
    use super::*;
    use crate::upgrade::commit::{Staging, send_shard_to_prepared};
    use crate::upgrade::stream::{await_served, freeze_cut, send_bulk_from_frozen, send_commit};
    use ironcache_repl::{ReplId, ReplObserver, ReplRing};
    use ironcache_storage::{ExpireWrite, NewValue, Store};
    use ironcache_store::SnapshotCursor;
    use std::collections::HashMap;
    use tokio::net::UnixStream;

    /// A throwaway per-test staging dir + `data_dir=None` receiver-side inputs for [`receive_shard_into`]
    /// (the receiver now speaks the PR-4 commit protocol, so every test drives the whole
    /// bulk -> Prepared -> Commit -> Served sequence). Persistence is off in these unit tests -- the
    /// adopt is in-memory only -- so `data_dir` is `None`; the staging dir is removed on drop.
    struct RecvStaging {
        staging: Staging,
        dir: std::path::PathBuf,
    }
    impl RecvStaging {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "ic-recv-load-{tag}-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let staging = Staging::new(&dir).expect("staging dir");
            Self { staging, dir }
        }
    }
    impl Drop for RecvStaging {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// Drive the FULL PR-4 SENDER half the live SIGUSR1 cutover speaks -- the mirror of
    /// [`receive_shard_into`]: freeze + bulk -> await BulkStaged -> quiesce + delta -> await Prepared
    /// (`send_shard_to_prepared`), then `send_commit`, then `await_served`. Pairs against a receiver that
    /// runs to a COMMIT; the two halves must match (the legacy `send_shard`/`send_cutover` deadlocked the
    /// PR-4 receiver, the bug the #638 slice-5 acceptance surfaced). Returns the sender's cut offset E.
    async fn send_shard_commit_served(
        stream: &mut UnixStream,
        store: &Rc<RefCell<ShardStore>>,
        ring: &Rc<RefCell<ReplRing>>,
        shard: u32,
    ) -> Result<ReplOffset, HandoffError> {
        let e = send_shard_to_prepared(stream, store, ring, shard, replid(), NOW, 4).await?;
        send_commit(stream).await?;
        await_served(stream).await?;
        Ok(e)
    }

    const DBS: u32 = 4;
    const NOW: UnixMillis = UnixMillis(1_000);
    /// A far-future absolute TTL deadline, so no key lazily expires at [`NOW`] and the tests can assert
    /// the deadline round-trips VERBATIM (proving no rebase to load time).
    const TTL_AT: UnixMillis = UnixMillis(NOW.0 + 10_000_000);
    /// A deadline far above a healthy socket-pair handoff (ms), so the timer never fires on a green run.
    const GENEROUS: Duration = Duration::from_secs(10);

    fn replid() -> ReplId {
        ReplId::from_bytes([0xCD; 20])
    }

    /// A fresh store with an OBSERVED ring installed BEFORE the writes (so every write is tracked as a
    /// delta `StreamOp`), returned with its ring for the frozen sender.
    fn observed(dbs: u32) -> (ShardStore, Rc<RefCell<ReplRing>>) {
        let ring = ReplRing::new(4096, ReplOffset::ZERO);
        let mut store = ShardStore::new(dbs);
        store.set_write_observer(ReplObserver::boxed(Rc::clone(&ring)));
        (store, ring)
    }

    /// Populate `store` with `n` keys spread across databases, mixing INT-encodable and RAW values
    /// (so the round-trip proves ENCODING fidelity) and giving every third key an ABSOLUTE TTL.
    fn populate(store: &mut ShardStore, n: u32) {
        for i in 0..n {
            let db = i % DBS;
            let key = format!("k{i}");
            let val = if i % 2 == 0 {
                format!("{}", i * 7) // an integer string -> int encoding
            } else {
                format!("val-{i}") // a non-numeric string -> raw encoding
            };
            let exp = if i % 3 == 0 {
                ExpireWrite::Set(TTL_AT)
            } else {
                ExpireWrite::Clear
            };
            store.upsert(
                db,
                key.as_bytes(),
                NewValue::Bytes(val.as_bytes()),
                exp,
                NOW,
            );
        }
    }

    /// Dump a store's whole keyspace as `(db, key) -> encoded-KvObj`. The encoded bytes carry value +
    /// type + encoding + ABSOLUTE TTL, so map equality proves full-fidelity convergence in ONE assert.
    fn dump_map(store: &ShardStore, now: UnixMillis) -> HashMap<(u32, Vec<u8>), Vec<u8>> {
        let mut m = HashMap::new();
        let dbs = store.databases();
        let mut c = SnapshotCursor::START;
        while !c.is_done(dbs) {
            let (chunk, next) = store.snapshot_chunk(c, 256, now);
            c = next;
            for (db, key, kv) in chunk {
                m.insert((db, key.into_vec()), ironcache_repl::encode_kvobj(&kv));
            }
        }
        m
    }

    /// Dump a store's whole keyspace as `(db, key) -> KvObj` (to read an absolute-TTL deadline back).
    fn kv_map(
        store: &ShardStore,
        now: UnixMillis,
    ) -> HashMap<(u32, Vec<u8>), ironcache_store::KvObj> {
        let mut m = HashMap::new();
        let dbs = store.databases();
        let mut c = SnapshotCursor::START;
        while !c.is_done(dbs) {
            let (chunk, next) = store.snapshot_chunk(c, 256, now);
            c = next;
            for (db, key, kv) in chunk {
                m.insert((db, key.into_vec()), kv);
            }
        }
        m
    }

    /// SUCCESS: a full frozen handoff installs EXACTLY the sender's keyspace as the thread-local store
    /// -- value + encoding + absolute TTL -- and REPLACES the whole store (a pre-existing sentinel is
    /// gone), adopting through the sender's exact cut offset.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_role_load_installs_exact_keyspace_with_encoding_and_ttl() {
        crate::serve::unquiesce_shard(); // defensive: fresh thread-local serve gate.
        let (src_bare, ring) = observed(DBS);
        let src = Rc::new(RefCell::new(src_bare));
        populate(&mut src.borrow_mut(), 40);

        // The receiver's live store handle, pre-seeded with a STALE sentinel to prove the install
        // REPLACES the whole store (adopt, not merge).
        let mut recv_store = ShardStore::new(DBS);
        recv_store.upsert(
            0,
            b"sentinel",
            NewValue::Bytes(b"stale"),
            ExpireWrite::Clear,
            NOW,
        );
        let store_rc = Rc::new(RefCell::new(recv_store));

        let rs = RecvStaging::new("install-exact");
        let (mut a, mut b) = UnixStream::pair().expect("socket pair");
        // The receiver now speaks PR-4; drive the matching PR-4 sender (bulk -> Prepared -> Commit ->
        // Served), NOT the legacy `send_shard_from_frozen` (which would deadlock the commit await).
        let sender = send_shard_commit_served(&mut a, &src, &ring, 0);
        let receiver = receive_shard_into(
            &mut b,
            &store_rc,
            || ShardStore::new(DBS),
            DBS,
            NOW,
            GENEROUS,
            &rs.staging,
            None,
        );
        let (sres, rres) = tokio::join!(sender, receiver);

        let final_off = sres.expect("sender completes");
        let recv_off = rres.expect("receiver installs the store");
        assert_eq!(
            recv_off, final_off,
            "the receiver adopted through the sender's exact cut offset"
        );

        // The installed store equals the sender's keyspace across value + encoding + absolute TTL.
        let want = dump_map(&src.borrow(), NOW);
        let got = dump_map(&store_rc.borrow(), NOW);
        assert_eq!(
            got, want,
            "installed store == sender keyspace (value + encoding + absolute TTL)"
        );
        // The stale sentinel is GONE: the install replaced the whole store, it did not merge.
        assert!(
            store_rc.borrow_mut().read(0, b"sentinel", NOW).is_none(),
            "install REPLACED the whole thread-local store (sentinel gone), not merged"
        );
        // An absolute TTL deadline survived VERBATIM (k0 carries TTL_AT; no rebase to load time).
        let kv = kv_map(&store_rc.borrow(), NOW);
        assert_eq!(
            kv.get(&(0u32, b"k0".to_vec())).and_then(|o| o.expire_at),
            Some(TTL_AT),
            "the absolute TTL deadline round-trips verbatim (no rebase)"
        );
        crate::serve::unquiesce_shard(); // the PR-4 sender permanently quiesced; tidy the thread-local.
    }

    /// DROP-ON-ERROR (mid-stream): the sender streams the BULK then DROPS the socket WITHOUT the
    /// cutover, so the receiver's cutover read hits EOF after a partial load. NOTHING is installed --
    /// the live store keeps its pre-existing keyspace exactly (never left half-populated).
    #[tokio::test(flavor = "current_thread")]
    async fn receive_role_load_drops_store_on_midstream_error() {
        let (mut src, ring) = observed(DBS);
        populate(&mut src, 40);

        // Pre-seed the receiver's live store with a known keyspace that MUST survive a failed receive.
        let mut recv_store = ShardStore::new(DBS);
        recv_store.upsert(
            0,
            b"keep",
            NewValue::Bytes(b"safe"),
            ExpireWrite::Clear,
            NOW,
        );
        let store_rc = Rc::new(RefCell::new(recv_store));
        let before = dump_map(&store_rc.borrow(), NOW);

        let rs = RecvStaging::new("drop-midstream");
        let (mut a, mut b) = UnixStream::pair().expect("socket pair");
        // The sender ships the BULK (chunk_max = 1 -> many frames, a real partial transfer), then DROPS
        // `a` BEFORE the PR-4 commit sequence; the receiver then sees EOF mid-stream (either its
        // BulkStaged reply cannot flush or the delta read hits EOF) and aborts -- adopting NOTHING.
        let sender = async move {
            let (frozen, cut) = freeze_cut(&mut src, &ring);
            let _ = send_bulk_from_frozen(&mut a, &frozen, 0, DBS, replid(), cut, NOW, 1).await;
            // `a` drops here (no delta / Commit) -> the receiver's read hits EOF mid-stream.
        };
        let receiver = receive_shard_into(
            &mut b,
            &store_rc,
            || ShardStore::new(DBS),
            DBS,
            NOW,
            GENEROUS,
            &rs.staging,
            None,
        );
        let ((), rres) = tokio::join!(sender, receiver);

        assert!(
            rres.is_err(),
            "a mid-stream drop (bulk received, no cutover) aborts the receive-load"
        );
        assert_eq!(
            dump_map(&store_rc.borrow(), NOW),
            before,
            "the live store is UNCHANGED on a mid-stream error (never left half-populated)"
        );
        assert_eq!(
            store_rc
                .borrow_mut()
                .read(0, b"keep", NOW)
                .unwrap()
                .as_bytes(),
            b"safe",
            "the pre-existing keyspace survives the failed receive intact"
        );
    }

    /// FAIL-CLOSED VERIFY: a receiver expecting more databases than the sender advertises aborts the
    /// receive at the HELLO (before any key is loaded), installing NOTHING. This exercises a real
    /// receiver-side verification failure (the db-count gate) end-to-end through the install seam.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_role_load_fail_closed_on_db_count_mismatch_installs_nothing() {
        crate::serve::unquiesce_shard(); // defensive: fresh thread-local serve gate.
        let (src_bare, ring) = observed(DBS);
        let src = Rc::new(RefCell::new(src_bare));
        populate(&mut src.borrow_mut(), 12);

        // The receiver expects TWICE the sender's database count.
        let mut recv_store = ShardStore::new(DBS * 2);
        recv_store.upsert(
            0,
            b"keep",
            NewValue::Bytes(b"safe"),
            ExpireWrite::Clear,
            NOW,
        );
        let store_rc = Rc::new(RefCell::new(recv_store));
        let before = dump_map(&store_rc.borrow(), NOW);

        let rs = RecvStaging::new("fail-closed-dbcount");
        let (mut a, mut b) = UnixStream::pair().expect("socket pair");
        // The PR-4 sender streams the HELLO; the receiver rejects the db-count at the HELLO (before any
        // key), so the sender observes the abort at `await_bulk_staged` and NOTHING is installed.
        let sender = send_shard_commit_served(&mut a, &src, &ring, 0);
        let receiver = receive_shard_into(
            &mut b,
            &store_rc,
            || ShardStore::new(DBS * 2),
            DBS * 2,
            NOW,
            GENEROUS,
            &rs.staging,
            None,
        );
        let (sres, rres) = tokio::join!(sender, receiver);

        assert!(
            rres.is_err(),
            "a db-count mismatch fails the receive-load closed"
        );
        assert!(sres.is_err(), "the sender observes the receiver's abort");
        assert_eq!(
            dump_map(&store_rc.borrow(), NOW),
            before,
            "a fail-closed verify installs NOTHING (the live store is untouched)"
        );
    }
}

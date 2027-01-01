// SPDX-License-Identifier: MIT OR Apache-2.0
//! Per-shard core-local state split out of `serve.rs` (#625): the `thread_local!` shard-state block
//! (store / env / pub-sub registry / metrics cells / lifecycle flags) and every `shard_*` accessor + the
//! loading flag + the lazy background-expiry task + the metrics-cell adoption helpers. Shared-nothing
//! (ADR-0002): each item is core-local and never crosses threads.

use super::{ShardState, ShardStoreImpl};
use crate::blocking;
use crate::coordinator::Inbox;
use crate::keyspace_events::change_listeners;
use ironcache_config::ClusterMode;
use ironcache_env::{Clock, Env, Monotonic, Rng, SystemEnv};
use ironcache_eviction::{Policy, map_policy_name};
use ironcache_observe::ShardCounters;
use ironcache_runtime::{Runtime, TokioRuntime};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::tracking;
use ironcache_server::{
    CounterDeltas, EXPIRE_CYCLE_INTERVAL, MAX_RECLAIM_AT_ONCE, Patience, Room, ShardAccounting,
    TIMERS_PER_CYCLE, UnixMillis, make_room, maybe_hot_swap_policy,
};
use ironcache_storage::{ActiveExpiry, Admit};
use ironcache_store::ShardStore;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// How long a shard that has more keys to expire, to evict or to free waits before it goes on. The clients of
/// the shard get their turn in between.
const SHORT_PAUSE: Duration = Duration::from_millis(1);

/// So long a shard goes on with keys and fields whose time is up, or with what it has to free, before it makes such a pause.
/// Its clients wait for that, so it should be less than they notice. With the pauses, it is about a fifth of the shard's time
/// at most.
pub(crate) const BACKGROUND_TURN: Duration = Duration::from_micros(250);

/// If the node would be over its limit with all that it uses, the shard that has found this out looks again after
/// so long whether it still does.
const LOOK_AGAIN: Duration = Duration::from_millis(10);

thread_local! {
    // The shard's core-local state. Created lazily on first use on each shard
    // thread; never shared across threads.
    static SHARD: RefCell<Option<Rc<RefCell<ShardState>>>> = const { RefCell::new(None) };
    // This shard's PRE-ALLOCATED metrics counter cell (OBSERVABILITY.md, #152), adopted at shard
    // boot from the process-wide `MetricsRegistry` by shard index. Set ONCE per shard thread by
    // [`adopt_metrics_cell`] (called from the drain-loop boot AND the first connection, both of
    // which know this shard's index) BEFORE [`shard_state`] first builds the `ShardState`, so the
    // shard's `ShardCounters` mutate the SAME cell the out-of-band metrics task reads across
    // threads. `None` on the DEFAULT path (no `--metrics-addr`): `shard_state` then builds a
    // standalone counter cell, byte-identical to before this feature.
    static METRICS_CELL: RefCell<Option<std::sync::Arc<ironcache_observe::ShardCountersCell>>> =
        const { RefCell::new(None) };
    // What the memory of the node consists of (PROD-SAFETY #1/#2, ADR-0034): the SHARED node-level
    // `Arc<ProcessMemoryGauge>` from the server context, ADOPTED per shard at boot, BEFORE the store
    // is built, which adds what it counts. Everybody else has the gauge from the context. `None`
    // until adopted (the first connection / drain-loop boot adopts it); a store that is built
    // before that, in a test, counts for itself.
    static PROCESS_MEMORY_GAUGE: RefCell<Option<std::sync::Arc<ironcache_observe::ProcessMemoryGauge>>> =
        const { RefCell::new(None) };
    // The shard's per-shard store: the per-DB hashbrown kvobj map (ADR-0005) wired
    // with the configured eviction policy. Held as Rc<RefCell<..>> exactly like ENV,
    // so it is core-local and unsynchronized; created lazily per shard thread. The
    // concrete ShardStore implements the Store + Admit waist traits the generic
    // dispatch runs against.
    static STORE: RefCell<Option<Rc<RefCell<ShardStoreImpl>>>> = const { RefCell::new(None) };
    // One SystemEnv per shard thread (the sanctioned real-time boundary). It is
    // wrapped in a RefCell so the determinism seam's RNG half is REACHABLE: the
    // shard is single-threaded (current-thread runtime, !Send tasks), so clock
    // reads go through `.borrow()` and `Env::rng` through `.borrow_mut()` with no
    // cross-core synchronization. A bare `Rc<SystemEnv>` would make `.rng()`
    // (which needs `&mut self`) structurally uncallable; PR-2/PR-3 need RNG on the
    // hot path (sampling keys for eviction, RANDOMKEY, SPOP).
    static ENV: RefCell<Option<Rc<RefCell<SystemEnv>>>> = const { RefCell::new(None) };
    static STARTED_AT: RefCell<Option<ironcache_env::Monotonic>> = const { RefCell::new(None) };
    // Whether THIS shard thread has already spawned its background active-expiry timer
    // task (PR-3c). Spawned exactly ONCE per shard, lazily on the first connection (the
    // shard's tokio LocalSet must exist, which it does once a connection is being
    // served), so an idle shard that has had at least one connection still reclaims
    // expired memory with no further commands. A plain Cell suffices (single-threaded
    // per shard; shared-nothing ADR-0002).
    static EXPIRE_TASK_SPAWNED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Whether a live upgrade has stopped the writes of THIS shard ([`crate::live_upgrade`]): the last changes are on
    // their way to the new process, and nothing may be added to them. Reads go on. Core-local like the rest
    // (ADR-0002), so whoever sets it knows that no command of this shard is half done.
    static LOADING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // The node's persistence state, so that [`is_shard_loading`] can ask it whether writes are refused
    // because the process is about to end. Empty without a data_dir.
    static PERSIST: std::cell::OnceCell<Arc<crate::persist::PersistState>> =
        const { std::cell::OnceCell::new() };
    // Who listens to what on this shard (SERVER_PUSH.md): only clients whose connections are here. Whoever
    // publishes on another shard tells this one ([`crate::coordinator`]).
    static PUBSUB: RefCell<Option<Rc<RefCell<crate::pubsub::ShardPubSub>>>> =
        const { RefCell::new(None) };
}

/// Stop the writes of THIS shard for a live upgrade, or allow them again. Whoever stops them must have the locks of
/// the whole shard ([`crate::locks`]), or a transaction could be cut in half.
pub(crate) fn set_shard_loading(loading: bool) {
    LOADING.with(|c| c.set(loading));
}

/// Let this shard know the node's persistence state. Done once, before it runs any command.
pub(crate) fn adopt_persist(persist: &Arc<crate::persist::PersistState>) {
    PERSIST.with(|cell| {
        let _ = cell.set(Arc::clone(persist));
    });
}

/// Whether THIS shard refuses writes at the moment: a new process is about to take over
/// ([`set_shard_loading`]), or the node makes the save before the end of the process
/// ([`crate::final_save::FinalSave::refuses_writes`]).
///
/// This is the HOT-PATH read the dispatch write gate ([`route_and_dispatch`]) and the cross-shard
/// drain gate ([`is_shard_closed`]) consult: a core-local `Cell<bool>` load
/// (shared-nothing ADR-0002) and, with a data_dir, one relaxed load of a value that changes only when
/// the server stops. `false` on every normal command, so the default path pays one
/// predictable-not-taken branch and never reaches the write classifier. `pub(crate)` so the
/// coordinator drain loop reads the OWNING shard's flag on its own thread.
#[must_use]
pub(crate) fn is_shard_loading() -> bool {
    LOADING.with(std::cell::Cell::get)
        || PERSIST.with(|cell| cell.get().is_some_and(|p| p.final_save.refuses_writes()))
}

/// Whether THIS shard refuses also the writes that began before [`is_shard_loading`] said so: the ones
/// that another shard passes on to it, or that were waiting for a transaction. Before the save at the end
/// of the process that is a little later, because what takes several steps is done to the end.
#[must_use]
pub(crate) fn is_shard_closed() -> bool {
    LOADING.with(std::cell::Cell::get)
        || PERSIST.with(|cell| cell.get().is_some_and(|p| p.final_save.is_closed()))
}

/// Before a write in several steps on several shards. The save at the end of the process waits until the
/// returned guard is dropped. `Err`: it has begun already, so writes are refused.
pub(crate) fn begin_steps() -> Result<Option<crate::final_save::Steps>, ()> {
    PERSIST.with(|cell| match cell.get() {
        Some(persist) => crate::final_save::Steps::begin(persist).map(Some).ok_or(()),
        None => Ok(None),
    })
}

/// Who listens to what on this shard (SERVER_PUSH.md #20), created on first use like [`shard_store`] and
/// [`shard_state`].
pub(crate) fn shard_pubsub() -> Rc<RefCell<crate::pubsub::ShardPubSub>> {
    PUBSUB.with(|cell| {
        let mut b = cell.borrow_mut();
        if b.is_none() {
            *b = Some(Rc::new(RefCell::new(crate::pubsub::ShardPubSub::default())));
        }
        Rc::clone(b.as_ref().unwrap())
    })
}

/// Bring up THIS shard's background tasks at shard boot: lazily init the per-shard
/// store/env/state handles and spawn the background task ([`spawn_expire_task`]) ONCE.
///
/// Called from the coordinator's per-shard drain-loop setup at SHARD BOOT (not on the
/// first connection), because a shard can now OWN keys (and so need active expiry) even
/// if it never accepts a connection (COORDINATOR.md #107 partitions the keyspace across
/// shards). It is idempotent (the spawn is guarded by [`EXPIRE_TASK_SPAWNED`]) and runs
/// on the shard's LocalSet (the drain loop is spawned there), which is exactly what
/// `spawn_on_shard` needs. `shard` is the number of this shard, and `inbox` leads to all of them.
///
/// The [`TokioRuntime`] backend is zero-sized (it carries no state; the shard's tasks
/// live on the LocalSet), so it is constructed here rather than threaded in.
pub(crate) fn ensure_shard_started(ctx: &ServerContext, inbox: &Inbox, shard: usize) {
    let env = shard_env();
    let store_rc = shard_store(ctx.databases, ctx.info.maxmemory_policy);
    let state_rc = shard_state();
    let rt = TokioRuntime::new();
    spawn_expire_task(
        rt,
        env,
        store_rc,
        state_rc,
        ctx.clone(),
        inbox.clone(),
        shard,
    );
}

/// Spawn the task that does what a shard has to do also when no command comes (PR-3c, ADR-0034): it
/// removes expired keys, it evicts keys when the node is over `maxmemory`, it tells those who listen
/// for that, it frees what was removed, and it keeps the figures up to date that others go by. It also
/// serves the clients that wait for an element and could not get it when it came, because writes were
/// stopped at that moment, and tells clients that another node has their slots. Only the first call on a
/// shard does anything ([`EXPIRE_TASK_SPAWNED`]).
///
/// The task sleeps for [`EXPIRE_CYCLE_INTERVAL`], or for [`SHORT_PAUSE`] while there is more to
/// remove, or until it is time to [`LOOK_AGAIN`], through the Runtime timer SEAM (NOT `tokio::time` directly,
/// ADR-0003). What it does then depends on the shard's Env clock (NOT std time).
///
/// ## Borrow discipline (critical, ADR-0002/0005)
///
/// Each step borrows the per-shard ENV / STORE / STATE RefCells ONLY briefly
/// and DROPS every borrow BEFORE the next `.await`. A RefCell borrow held across an
/// await would double-borrow-panic when a concurrently-scheduled command handler runs
/// on the same single thread between the timer firing and resuming. The steps are
/// non-async functions that return plain values, so no `Ref`/`RefMut` is alive when the
/// loop awaits the timer.
pub(crate) fn spawn_expire_task(
    rt: TokioRuntime,
    env: Rc<RefCell<SystemEnv>>,
    store_rc: Rc<RefCell<ShardStoreImpl>>,
    state_rc: Rc<RefCell<ShardState>>,
    ctx: ServerContext,
    inbox: Inbox,
    shard: usize,
) {
    if EXPIRE_TASK_SPAWNED.with(std::cell::Cell::get) {
        return;
    }
    EXPIRE_TASK_SPAWNED.with(|c| c.set(true));
    // The limit has to be right from the first write on, not only after the first cycle.
    look_at_memory(&ctx, &env, shard);
    let turn = EXPIRE_CYCLE_INTERVAL * shard as u32 / ctx.shards.max(1) as u32;
    rt.spawn_on_shard(async move {
        // The shards start at the same moment. From here on they take turns, so that they do not all want the processor
        // at once, and that there is always one that comes by soon.
        rt.timer(turn).await;
        let mut wait = EXPIRE_CYCLE_INTERVAL;
        let mut waited = Duration::ZERO;
        let mut slots_lost = SlotsLost::default();
        let mut shrinking = Shrinking::default();
        loop {
            // Await the cycle interval through the Runtime timer seam (NOT tokio::time
            // directly). No RefCell borrow is held across this await.
            rt.timer(wait).await;
            waited += wait;
            if waited >= EXPIRE_CYCLE_INTERVAL {
                waited = Duration::ZERO;
                housekeeping_tick(&store_rc);
                tracking_tick(&ctx);
                slots_tick(&ctx, &inbox, shard, &mut slots_lost);
                shrinking.another_cycle(store_rc.borrow().bytes_in_use());
            }
            let looks_again = look_at_memory(&ctx, &env, shard);
            // The keyspace events that are wanted (PROD-8). A shard without commands has not looked.
            ironcache_config::notify::set_command_flags(ctx.runtime.notify_flags());
            let more_to_remove = make_way_tick(&ctx, &env, &store_rc, &state_rc);
            // Otherwise this would wait for the next command on this shard.
            crate::coordinator::follow_up(&ctx, &inbox, shard, None);
            if more_to_remove && store_rc.borrow().has_waste() {
                // That has a turn of its own. So neither of the two has to wait until nothing is left of the other.
                rt.timer(SHORT_PAUSE).await;
                waited += SHORT_PAUSE;
            }
            let more_to_free = free_tick(&env, &store_rc);
            let there_is_more = more_to_remove || more_to_free;
            if shrinking.is_time_to_give_back(store_rc.borrow().bytes_in_use(), there_is_more) {
                ironcache_store::give_back();
            }
            let next = if there_is_more {
                SHORT_PAUSE
            } else if looks_again {
                LOOK_AGAIN
            } else {
                EXPIRE_CYCLE_INTERVAL
            };
            wait = next.min(EXPIRE_CYCLE_INTERVAL.saturating_sub(waited));
        }
    });
}

/// The part of the background cycle that has nothing to do with time or with limits. Every shard does
/// it, also a replica, and also while it is handed over: the data stays as it is.
///
/// This is SYNCHRONOUS, like the other steps of [`spawn_expire_task`], and releases every borrow
/// before it returns.
pub(crate) fn housekeeping_tick(store_rc: &Rc<RefCell<ShardStoreImpl>>) {
    let mut store = store_rc.borrow_mut();
    // Find out which tables a save or a live upgrade is done with. After this, somebody looks how much memory
    // the node needs, and has to know how much the others take.
    store.settle();
    store.trim_timers(TIMERS_PER_CYCLE);
    // THIS shard's live key count for its metrics cell (OBSERVABILITY.md, #152), a GAUGE store OFF
    // the command hot path. A no-op when `/metrics` is disabled (no adopted cell); when enabled the
    // `/metrics` keyspace gauge is refreshed every cycle (eventually-consistent, zero per-command
    // cost).
    publish_keyspace_keys(store.len() as u64);
}

/// Forget what this shard has remembered for clients with `CLIENT TRACKING` and does not need any more,
/// and publish for INFO how much is left. Like [`housekeeping_tick`], every shard does this at all times.
fn tracking_tick(ctx: &ServerContext) {
    tracking::tidy_up(ctx);
    let counts = tracking::counts();
    METRICS_CELL.with(|cell| {
        if let Some(cell) = cell.borrow().as_ref() {
            cell.set_tracking(counts.keys, counts.items);
        }
    });
}

/// How many slots this node had lost when a shard looked the last two times.
#[derive(Default)]
pub(crate) struct SlotsLost([u64; 2]);

impl SlotsLost {
    /// Now it is `lost`. Whether the shard has something to do about it: another slot has gone since the last look, or
    /// shortly before that. A command for the shard may have been on its way at that time, so it looks twice.
    pub(crate) fn is_new(&mut self, lost: u64) -> bool {
        let [newer, older] = self.0;
        self.0 = [lost, newer];
        lost != older
    }
}

/// Tell the clients of this shard, `home`, what they have to know if this node has lost some slots, to another node or to
/// none.
///
/// - Nobody publishes anything here any more for the sharded channels in these slots. So whoever listens to one has to go to
///   another node.
/// - Whoever waits for one of these keys has to go there as well, and those who keep copies of them have to forget them. If
///   the nodes decide together, this is not all that such clients have to know, and `replication::contact` looks after them.
fn slots_tick(ctx: &ServerContext, inbox: &Inbox, home: usize, seen: &mut SlotsLost) {
    let Some(map) = ctx.cluster.as_deref() else {
        return;
    };
    // If each shard has a port of its own, the slots always stay where they are, whatever the map says.
    if !seen.is_new(map.slots_lost()) || ctx.cluster_mode() == ClusterMode::ShardOwners {
        return;
    }
    change_listeners(inbox, home, |table| table.let_go(|slot| map.owns(slot)));
    if ctx.raft.is_none() {
        blocking::send_away(ctx);
        tracking::slots_go(|slot| !map.owns(slot));
    }
}

/// Remove what is there for too long, and what there is no room for ([`expire_cycle_tick`] and
/// [`evict_cycle_tick`]). Returns whether there may be more to do.
///
/// Nothing goes while a `CLIENT PAUSE` is on, as in Redis. Whoever holds up the writes wants the data to stand
/// still, so that a replica can get all of it.
pub(crate) fn make_way_tick(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    store_rc: &Rc<RefCell<ShardStoreImpl>>,
    state_rc: &Rc<RefCell<ShardState>>,
) -> bool {
    let pause = ctx.clients.paused(|| env.borrow().now().as_millis());
    if pause.is_some() {
        // The other shards may not evict anything either, so that says nothing about them.
        state_rc.borrow_mut().patience = Patience::default();
        return false;
    }
    let more_to_expire = expire_cycle_tick(env, store_rc, state_rc, &ctx.runtime);
    let more_to_evict = evict_cycle_tick(ctx, env, store_rc, state_rc);
    more_to_expire || more_to_evict
}

/// Free what the store has thrown away. Returns whether there may be more of it.
///
/// Nobody can see that, so it always goes on: also at a replica, while a `CLIENT PAUSE` is on, and while the shard is handed
/// over.
pub(crate) fn free_tick(
    env: &Rc<RefCell<SystemEnv>>,
    store_rc: &Rc<RefCell<ShardStoreImpl>>,
) -> bool {
    free_for_a_turn(&mut store_rc.borrow_mut(), || env.borrow().now())
}

/// Free what this store has thrown away until a [`BACKGROUND_TURN`] is over by this `clock`. Returns whether there may be
/// more.
pub(crate) fn free_for_a_turn(store: &mut ShardStoreImpl, clock: impl Fn() -> Monotonic) -> bool {
    let began = clock();
    while store.free_some() {
        if clock().saturating_duration_since(began) >= BACKGROUND_TURN {
            return true;
        }
    }
    false
}

/// Notices when a shard needs much less memory than a moment ago: after something very large was deleted, or very many keys
/// have expired.
///
/// The allocator gives back what is free, but when that is very much at once, the shard has to wait for it. So it asks for
/// that itself ([`ironcache_store::give_back`]), each time that it has removed another [`PORTION`], and at the end. It only
/// begins with that when it has come down by [`MUCH`]. Less than that does not take long, and may soon be needed again.
///
/// The end matters most. The allocator has the values in blocks with room for many of them, and the values go in any order.
/// So most of the blocks are not free before nearly all values are gone.
#[derive(Debug, Default)]
pub(crate) struct Shrinking {
    /// The most that it had since it began to shrink.
    most: usize,
    /// The most that it had since it last asked.
    last: usize,
    /// The most that it had in this cycle.
    in_cycle: usize,
}

/// See [`Shrinking`].
pub(crate) const MUCH: usize = 32 << 20;
pub(crate) const PORTION: usize = 4 << 20;

impl Shrinking {
    /// Another [`EXPIRE_CYCLE_INTERVAL`] is over, and the shard has so many bytes.
    pub(crate) fn another_cycle(&mut self, bytes: usize) {
        if bytes + PORTION > self.in_cycle {
            // It does not shrink any more, or so slowly that the allocator keeps up with it.
            (self.most, self.last) = (bytes, bytes);
        }
        self.in_cycle = bytes;
    }

    /// Now it has so many bytes, and is about to remove more, or has nothing more to remove. Returns whether what is free
    /// should go back to the system.
    pub(crate) fn is_time_to_give_back(&mut self, bytes: usize, there_is_more: bool) -> bool {
        for most in [&mut self.most, &mut self.last, &mut self.in_cycle] {
            *most = bytes.max(*most);
        }
        let least = if there_is_more { PORTION } else { 1 };
        let is_time = bytes + MUCH <= self.most && bytes + least <= self.last;
        if is_time {
            self.last = bytes;
        }
        is_time
    }
}

/// Evict this shard's part when the node is over `maxmemory`. The write gate does the same before
/// every write, but a shard without writes has to give way too: when another shard needs the room,
/// and after a `CONFIG SET maxmemory` to a lower value. Returns whether there is more to evict, so
/// that the caller comes back soon.
///
/// Like [`expire_cycle_tick`] this is SYNCHRONOUS and releases every borrow before it returns.
pub(crate) fn evict_cycle_tick(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    store_rc: &Rc<RefCell<ShardStoreImpl>>,
    state_rc: &Rc<RefCell<ShardState>>,
) -> bool {
    // It begins anew unless it is needed now.
    let mut patience = std::mem::take(&mut state_rc.borrow_mut().patience);
    // As in `expire_cycle_tick`.
    if is_shard_loading() {
        return false;
    }
    let mut store = store_rc.borrow_mut();
    // A passive replica holds what its primary holds.
    if store.is_passive() {
        return false;
    }
    let mut env = env.borrow_mut();
    let now = UnixMillis(env.now_unix_millis());
    let Some(limit) = ctx.exceeded_limit(store.node_memory(), now) else {
        return false;
    };
    let mut state = state_rc.borrow_mut();
    let generation = &mut state.last_policy_generation;
    maybe_hot_swap_policy(&ctx.runtime, &mut *env, &mut *store, generation);
    if !store.policy_evicts() {
        return false;
    }
    let is_up_to_all = patience.is_over(&limit, store.node_memory(), now);
    let (evicted, room) = make_room(limit, &mut *store, now, 0, is_up_to_all);
    // If it was up to this shard as well, and it has done its part, the next time begins anew, too.
    if !is_up_to_all || room == Room::MoreToDo {
        state.patience = patience;
    }
    state.counters.apply(CounterDeltas {
        evicted,
        ..CounterDeltas::default()
    });
    room == Room::MoreToDo
}

/// Remove keys and fields whose deadline has passed although nobody has asked for them. Returns whether there
/// may be more to do, so that the caller comes back soon.
///
/// Like [`evict_cycle_tick`] this is SYNCHRONOUS and releases every borrow before it returns.
pub(crate) fn expire_cycle_tick(
    env: &Rc<RefCell<SystemEnv>>,
    store_rc: &Rc<RefCell<ShardStoreImpl>>,
    state_rc: &Rc<RefCell<ShardState>>,
    runtime: &ironcache_config::RuntimeConfig,
) -> bool {
    // A shard that is handed over must not change any more: the new process has its last changes already. The
    // same goes for the save before the end.
    if is_shard_loading() {
        return false;
    }
    // With DEBUG SET-ACTIVE-EXPIRE 0 (#411) an expired key stays until somebody asks for it. The flag
    // lives in the per-node runtime `Arc`, so a toggle on any connection reaches every shard.
    if !runtime.active_expire_enabled() {
        return false;
    }
    // The WORK (which keys are due) is decided by the Env clock (ADR-0003), so a DST
    // replay removes the identical keys; only the FIRING schedule is wall-clock.
    let now = UnixMillis(env.borrow().now_unix_millis());
    let clock = || env.borrow().now();
    let (expired, more) = expire_for_a_turn(&mut *store_rc.borrow_mut(), now, clock);
    if expired > 0 {
        state_rc.borrow_mut().counters.apply(CounterDeltas {
            expired,
            ..CounterDeltas::default()
        });
    }
    more
}

/// Remove what is due at `now` until a [`BACKGROUND_TURN`] is over by this `clock`. Returns how many keys that were, and
/// whether there is more to do.
pub(crate) fn expire_for_a_turn(
    store: &mut impl ActiveExpiry,
    now: UnixMillis,
    clock: impl Fn() -> Monotonic,
) -> (u64, bool) {
    let (began, mut expired) = (clock(), 0);
    loop {
        expired += store.expire_due(now, MAX_RECLAIM_AT_ONCE);
        let more = store.has_overdue(now);
        if !more || clock().saturating_duration_since(began) >= BACKGROUND_TURN {
            return (expired, more);
        }
    }
}

pub(crate) fn shard_state() -> Rc<RefCell<ShardState>> {
    SHARD.with(|cell| {
        let mut b = cell.borrow_mut();
        if b.is_none() {
            // Build the shard's counters over its ADOPTED registry cell when the metrics endpoint
            // is enabled (so the shard's mutations land in the cell the metrics task reads across
            // threads), else over a fresh standalone cell (the default, byte-identical path).
            let counters = METRICS_CELL.with(|c| {
                c.borrow().as_ref().map_or_else(ShardCounters::new, |cell| {
                    ShardCounters::with_cell(std::sync::Arc::clone(cell))
                })
            });
            *b = Some(Rc::new(RefCell::new(ShardState {
                counters,
                // Start at 0 (the RuntimeConfig generation also starts at 0): the first
                // CONFIG SET maxmemory-policy bumps it, and this shard notices on its
                // next command.
                last_policy_generation: 0,
                patience: Patience::default(),
            })));
        }
        Rc::clone(b.as_ref().unwrap())
    })
}

/// Adopt THIS shard's pre-allocated metrics cell from the registry by index (OBSERVABILITY.md,
/// #152), so the shard's [`ShardCounters`] mutate the SAME cell the out-of-band `/metrics` task
/// reads across threads. Idempotent and a no-op when metrics are disabled (`registry` is `None`)
/// or already adopted; MUST run BEFORE [`shard_state`] first builds the `ShardState` (the
/// drain-loop boot and the first connection both call it with this shard's index).
pub(crate) fn adopt_metrics_cell(
    registry: Option<&ironcache_observe::MetricsRegistry>,
    shard_index: usize,
) {
    let Some(registry) = registry else { return };
    METRICS_CELL.with(|c| {
        let mut b = c.borrow_mut();
        if b.is_none() {
            *b = Some(registry.shard_cell(shard_index));
        }
    });
}

/// Publish THIS shard's live key count into its adopted metrics cell (OBSERVABILITY.md, #152), a
/// GAUGE store off the command hot path. Called from the periodic active-expiry tick, so the
/// `/metrics` keyspace gauge is eventually-consistent (bounded by the expiry cycle) at zero
/// per-command cost. A no-op when metrics are disabled (no adopted cell).
fn publish_keyspace_keys(keys: u64) {
    METRICS_CELL.with(|c| {
        if let Some(cell) = c.borrow().as_ref() {
            cell.set_keyspace_keys(keys);
        }
    });
}

/// Adopt THIS shard's reference to the SHARED memory gauge of the node (PROD-SAFETY #1/#2), into
/// which its store counts. Idempotent (a no-op once adopted); MUST run before the store is built. Both
/// the drain-loop boot and the first connection call it with the node-level gauge from the context.
pub(crate) fn adopt_process_memory_gauge(
    gauge: &std::sync::Arc<ironcache_observe::ProcessMemoryGauge>,
) {
    PROCESS_MEMORY_GAUGE.with(|c| {
        let mut b = c.borrow_mut();
        if b.is_none() {
            *b = Some(std::sync::Arc::clone(gauge));
        }
    });
}

/// Find out how much memory the node uses, unless another shard has just done that (PROD-SAFETY #1/#2), OFF the
/// command hot path. So the `maxmemory` gate knows what is used beyond what the shards count. Returns whether to
/// [`LOOK_AGAIN`].
fn look_at_memory(ctx: &ServerContext, env: &Rc<RefCell<SystemEnv>>, shard: usize) -> bool {
    let now = env.borrow().now_unix_millis();
    ctx.process_memory.read(shard, now, ctx.maxmemory())
}

/// The per-DB store slot count (#570, `store-slots-per-db`) resolved from the boot config,
/// defaulting to [`ironcache_store::DEFAULT_SLOTS_PER_DB`]. Set ONCE in `run_server_inner`
/// before any shard spawns, then read by every per-shard store construction below. A
/// process-global boot fact (the store-geometry sibling of the leaked `policy_name`), read
/// once per store build OFF the hot path; the store rounds it up to a power of two. Relaxed
/// ordering suffices: the boot store happens-before the shard spawn that reads it, and the
/// value never changes at runtime (it is structurally restart-required, like `databases`).
pub(crate) static STORE_SLOTS_PER_DB: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(ironcache_store::DEFAULT_SLOTS_PER_DB);

/// Build a FRESH [`ShardStoreImpl`] with this shard's configured eviction policy and accounting,
/// WITHOUT caching it in the thread-local (unlike [`shard_store`], which builds-once-and-caches the
/// LIVE store).
///
/// [`shard_store`] uses it, and tests that need another store of the same kind.
pub(crate) fn fresh_shard_store(databases: u32, policy_name: &str) -> ShardStoreImpl {
    // Build the shard's eviction policy from the configured name, seeding the Random variant
    // from THIS shard's Env RNG (ADR-0003: no std rand; the seed comes through the determinism
    // seam). The name was validated at config time, so map_policy_name cannot return None here;
    // fall back to the cache default defensively if a future un-validated path slips in.
    let env = shard_env();
    let seed = env.borrow_mut().rng().next_u64();
    let policy = map_policy_name(policy_name, seed).unwrap_or_else(Policy::cache_default);
    // The layout of the tables has a say in how much memory they take, and so in what is evicted.
    // Its random part comes from the Env as well.
    ironcache_store::seed_hashes(env.borrow_mut().rng().next_u64());
    let gauge = PROCESS_MEMORY_GAUGE.with(|c| c.borrow().clone());
    let accounting = ShardAccounting::new(gauge.unwrap_or_default());
    let now = UnixMillis(env.borrow().now_unix_millis());
    ShardStore::with_hooks(databases, policy, accounting)
        // The per-DB slot partition (#570): the configured (or default) slot count, published
        // by `run_server_inner` at boot. Bounds a table resize to ~one slot's entries.
        .with_slots_per_db(STORE_SLOTS_PER_DB.load(Ordering::Relaxed))
        .starting_at(now)
}

pub(crate) fn shard_store(databases: u32, policy_name: &str) -> Rc<RefCell<ShardStoreImpl>> {
    STORE.with(|cell| {
        let mut b = cell.borrow_mut();
        if b.is_none() {
            *b = Some(Rc::new(RefCell::new(fresh_shard_store(
                databases,
                policy_name,
            ))));
        }
        Rc::clone(b.as_ref().unwrap())
    })
}

pub(crate) fn shard_env() -> Rc<RefCell<SystemEnv>> {
    ENV.with(|cell| {
        let mut b = cell.borrow_mut();
        if b.is_none() {
            let env = SystemEnv::new();
            // Record the shard's boot instant for uptime.
            STARTED_AT.with(|s| {
                use ironcache_env::Clock;
                *s.borrow_mut() = Some(env.now());
            });
            *b = Some(Rc::new(RefCell::new(env)));
        }
        Rc::clone(b.as_ref().unwrap())
    })
}

pub(crate) fn shard_started_at() -> ironcache_env::Monotonic {
    STARTED_AT.with(|s| s.borrow().unwrap_or(ironcache_env::Monotonic::ZERO))
}

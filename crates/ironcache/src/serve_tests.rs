// SPDX-License-Identifier: MIT OR Apache-2.0

use super::*;
use crate::coordinator::{ShardReply, ShardWork};
use crate::test_shard::{Client, LONG, connect_to, is_writing, on_a_shard, run, until};
use crate::test_support::{
    PRIMARY, REPLICA, context_of, link_to_primary, one_of_two, one_of_two_at, one_of_two_with_raft,
};
use ironcache_env::{Clock, Env, Monotonic, Rng};
use ironcache_protocol::ErrorReply;
use ironcache_repl::pairing::Pairing;
use ironcache_repl::status::{Link, Replication};
use ironcache_runtime::{ShardId, TokioRuntime};
use ironcache_server::dispatch::Fate;
use ironcache_server::{CounterDeltas, Value};
use ironcache_storage::{
    Admit, ExpireWrite, Keyspace, NewValue, NewValueOwned, RmwAction, RmwStep, Store,
};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::task::spawn_local;

/// The per-shard handles that the steps of the background task work on.
type TimerFixtures = (
    Rc<RefCell<SystemEnv>>,
    Rc<RefCell<ShardStoreImpl>>,
    Rc<RefCell<ShardState>>,
);

/// Build a per-shard store + env + state for the timer-task tests, but
/// independent of the shard thread-locals so a test can plant entries directly.
/// The store has been there for a minute.
fn timer_fixtures() -> TimerFixtures {
    let env = Rc::new(RefCell::new(SystemEnv::new()));
    let boot = UnixMillis(env.borrow().now_unix_millis() - 60_000);
    let accounting = ShardAccounting::new(Arc::default());
    let store = ShardStore::with_hooks(16, Policy::cache_default(), accounting).starting_at(boot);
    let store = Rc::new(RefCell::new(store));
    let state = Rc::new(RefCell::new(ShardState {
        counters: ShardCounters::new(),
        last_policy_generation: 0,
        patience: Patience::default(),
    }));
    (env, store, state)
}

/// Plant a key with a deadline already in the PAST relative to the real wall clock
/// (deadline 1ms after the Unix epoch), so the next active-expiry cycle finds it due
/// regardless of the precise SystemEnv `now`.
fn plant_expired(store: &Rc<RefCell<ShardStoreImpl>>, key: &[u8]) {
    // now=0 so the upsert itself does not lazily reap it before the cycle runs.
    store.borrow_mut().upsert(
        0,
        key,
        NewValue::Bytes(b"v"),
        ExpireWrite::Set(UnixMillis(1)),
        UnixMillis(0),
    );
}

/// A command is in the slow log if it took as long as the limit says or longer. For `LATENCY` it is an event from a
/// millisecond on, whatever the limit of the slow log is.
#[test]
fn a_command_is_slow_from_the_limit_on() {
    let env = shard_env();
    let (conn, request) = (test_conn(), rreq(&[b"GET", b"k"]));
    for (micros, limit, is_slow, is_event) in [
        (0, 0, true, false),
        (199, 200, false, false),
        (200, 200, true, false),
        (999, 10_000, false, false),
        (1_000, 10_000, false, true),
        (10_000, 10_000, true, true),
    ] {
        let ctx = guardrail_ctx(0, 0);
        serve_hooks::record_slow_command(&ctx, &env, &conn, Some(&request), micros, limit);
        let slow = ctx.slowlog.get(None).into_iter().map(|entry| entry.micros);
        assert!(slow.eq(is_slow.then_some(micros)), "{micros} {limit}");
        let events = ctx.latency.latest().into_iter().map(|event| event.2);
        let expected = is_event.then_some(micros / 1_000);
        assert!(events.eq(expected), "{micros} {limit}");
    }
}

/// Whoever waits for that line in the log may use everything from then on, the metrics endpoint as well.
#[test]
fn a_server_is_ready_when_it_has_started_and_loaded() {
    for loads_first in [true, false] {
        let gate = AcceptGate::new(false);
        let opening = Opening::new(gate.clone(), true);
        let is_ready = |has_loaded: bool| {
            let ((), log) = crate::test_log::log_of(|| {
                if has_loaded {
                    opening.has_loaded();
                } else {
                    opening.has_started();
                }
            });
            log.contains("ironcache: ready")
        };
        assert!(!is_ready(loads_first));
        assert_eq!(gate.is_open(), loads_first, "only the data matters to them");
        assert!(is_ready(!loads_first));
        assert!(gate.is_open());
    }
    // Without a data_dir there is nothing to wait for.
    let opening = Opening::new(AcceptGate::new(true), false);
    let ((), log) = crate::test_log::log_of(|| opening.has_started());
    assert!(log.contains("ironcache: ready"));
}

/// SIGNAL SEAM (arm selection, deterministic): [`resolve_signal`] maps SIGINT and SIGTERM to
/// `Shutdown`, SIGUSR1 to `LiveUpgrade` and SIGHUP to `Reload`, whichever fires. Driven with plain futures (a
/// `ready` for the arm under test, `pending` for the others) so it is hermetic -- no real signals reach
/// the test process.
#[tokio::test(flavor = "current_thread")]
async fn resolve_signal_maps_each_arm() {
    use std::future::{pending, ready};
    // SIGINT -> Shutdown.
    assert_eq!(
        resolve_signal(ready(()), pending::<()>(), pending::<()>(), pending::<()>()).await,
        SignalOutcome::Shutdown,
        "SIGINT initiates the graceful shutdown"
    );
    // SIGTERM -> Shutdown.
    assert_eq!(
        resolve_signal(pending::<()>(), ready(()), pending::<()>(), pending::<()>()).await,
        SignalOutcome::Shutdown,
        "SIGTERM initiates the graceful shutdown"
    );
    // SIGUSR1 -> LiveUpgrade (#638).
    assert_eq!(
        resolve_signal(pending::<()>(), pending::<()>(), ready(()), pending::<()>()).await,
        SignalOutcome::LiveUpgrade,
        "SIGUSR1 starts a live upgrade"
    );
    // SIGHUP -> Reload (#563).
    assert_eq!(
        resolve_signal(pending::<()>(), pending::<()>(), pending::<()>(), ready(())).await,
        SignalOutcome::Reload,
        "SIGHUP reads the TLS certificate again"
    );
}

#[test]
fn an_idle_shard_removes_expired_keys_without_any_command() {
    let (env, store, state) = timer_fixtures();
    // One turn is not enough for so many.
    for i in 0..5_000 {
        plant_expired(&store, format!("k{i}").as_bytes());
    }
    let rt_cfg = ironcache_config::RuntimeConfig::from_config(&ironcache_config::Config::default());
    let tick = || expire_cycle_tick(&env, &store, &state, &rt_cfg);
    assert!(tick(), "it has to come back soon");
    assert_ne!(store.borrow().len(), 0, "others have to wait for it");
    while tick() {}
    assert_eq!(store.borrow().len(), 0);
    assert_eq!(state.borrow().counters.snapshot().expired_keys, 5_000);
}

/// It goes on for as long as a turn may take, whatever it can do in that time. But it always does something.
#[test]
fn a_shard_removes_expired_keys_in_short_turns() {
    for (step, turns) in [
        // So long it takes to remove a hundred keys, and so many turns it has to come back for.
        (Duration::ZERO, 1),
        (BACKGROUND_TURN / 4, 3),
        (BACKGROUND_TURN / 2, 5),
        (BACKGROUND_TURN, 10),
        (BACKGROUND_TURN * 9, 10),
    ] {
        let (env, store, _) = timer_fixtures();
        // That takes ten steps. After a full one, it would have to look whether there are more.
        for i in 0..10 * MAX_RECLAIM_AT_ONCE - 1 {
            plant_expired(&store, format!("k{i}").as_bytes());
        }
        let time = Cell::new(Monotonic::ZERO);
        let clock = || time.replace(time.get().saturating_add(step));
        let now = UnixMillis(env.borrow().now_unix_millis());
        let (mut expired, mut taken, mut more) = (0, 0, true);
        while more {
            let (removed, is_more) = expire_for_a_turn(&mut *store.borrow_mut(), now, clock);
            (expired, taken, more) = (expired + removed, taken + 1, is_more);
        }
        assert_eq!((expired, taken), (999, turns), "{step:?}");
        assert_eq!(store.borrow().len(), 0);
    }
}

/// Put a list with so many elements at `key`.
fn plant_list(store: &Rc<RefCell<ShardStoreImpl>>, key: &[u8], count: usize) {
    let value = NewValueOwned::list(vec![b"element".to_vec(); count]);
    let now = UnixMillis(0);
    store.borrow_mut().rmw(0, key, now, |_| RmwStep {
        action: RmwAction::Insert(value),
        expire: ExpireWrite::Clear,
        reply: (),
    });
}

/// It is the same with what has to be freed.
#[test]
fn a_shard_frees_what_is_removed_in_short_turns() {
    for (step, turns) in [
        // So long a piece takes. There are 20, and then what they were in.
        (Duration::ZERO, 1),
        (BACKGROUND_TURN / 4, 6),
        (BACKGROUND_TURN / 2, 11),
        // After a full turn it always looks once more.
        (BACKGROUND_TURN, 22),
        (BACKGROUND_TURN * 9, 22),
    ] {
        let (_, store, _) = timer_fixtures();
        plant_list(&store, b"list", 20 * 64);
        store.borrow_mut().delete(0, b"list", UnixMillis(0));
        assert!(store.borrow().has_waste());
        let time = Cell::new(Monotonic::ZERO);
        let clock = || time.replace(time.get().saturating_add(step));
        let mut taken = 1;
        while free_for_a_turn(&mut store.borrow_mut(), clock) {
            taken += 1;
        }
        assert_eq!(taken, turns, "{step:?}");
        assert!(!store.borrow().has_waste());
    }
}

/// Run the background task of a shard with this store and this context, and `test` beside it.
fn with_expire_task<F: Future<Output = ()>>(
    (env, store, state): TimerFixtures,
    ctx: &ServerContext,
    test: impl FnOnce() -> F,
) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&rt, async {
        let (to_itself, _inbox) = tokio::sync::mpsc::channel(1);
        let inbox = coordinator::Inbox::from(vec![to_itself]);
        // There is one for each thread, so a test can only do this once.
        spawn_expire_task(
            TokioRuntime::new(),
            env,
            store,
            state,
            ctx.clone(),
            inbox,
            0,
        );
        test().await;
    });
}

/// Nobody can see that something is freed, so nothing stops a shard from doing it.
#[test]
fn a_shard_always_frees_what_is_removed() {
    let fixtures = timer_fixtures();
    let (env, store) = (Rc::clone(&fixtures.0), Rc::clone(&fixtures.1));
    let ctx = guardrail_ctx(0, 0);
    let change = |situation: usize, is_on: bool| match situation {
        1 if is_on => {
            let now = env.borrow().now().as_millis();
            ctx.clients.pause(now, 3_600_000, true);
        }
        1 => ctx.clients.unpause(),
        // DEBUG SET-ACTIVE-EXPIRE 0 (#411).
        2 => ctx.runtime.set_active_expire(!is_on),
        // A replica, and a shard that is handed over.
        3 => store.borrow_mut().set_passive(is_on),
        4 => set_shard_loading(is_on),
        _ => {}
    };
    with_expire_task(fixtures, &ctx, || async {
        for situation in 0..5 {
            change(situation, true);
            plant_list(&store, b"list", 20_000);
            store.borrow_mut().flush_all();
            assert!(store.borrow().has_waste());
            until(|| !store.borrow().has_waste()).await;
            change(situation, false);
        }
    });
}

/// Wait until this is so. Unlike [`until`], this looks after each step of the shard's tasks, as a client can come then.
async fn step_by_step(mut is_so: impl FnMut() -> bool) {
    let looking = async {
        while !is_so() {
            tokio::task::yield_now().await;
        }
    };
    let in_time = tokio::time::timeout(LONG, looking).await;
    in_time.expect("it does not get any further");
}

/// Plant so many expired keys, and throw away a list with so many elements.
fn plant_both(store: &Rc<RefCell<ShardStoreImpl>>, keys: usize, elements: usize) {
    (0..keys).for_each(|i| plant_expired(store, format!("k{i}").as_bytes()));
    plant_list(store, b"list", elements);
    store.borrow_mut().delete(0, b"list", UnixMillis(0));
    assert!(store.borrow().has_waste());
}

/// Give a new shard so many expired keys, and a list with so many elements to free. Returns how many keys and bytes are
/// left when it is done with one of the two.
fn left_when_one_is_done(keys: usize, elements: usize) -> (usize, usize) {
    let test = move || {
        let fixtures = timer_fixtures();
        let store = Rc::clone(&fixtures.1);
        let left = || (store.borrow().len(), store.borrow().waste_bytes());
        let then = Cell::new((0, 0));
        with_expire_task(fixtures, &guardrail_ctx(0, 0), || async {
            plant_both(&store, keys, elements);
            step_by_step(|| left().0 == 0 || left().1 == 0).await;
            then.set(left());
            step_by_step(|| left() == (0, 0)).await;
        });
        then.get()
    };
    std::thread::spawn(test).join().unwrap()
}

#[test]
fn neither_expired_keys_nor_what_has_to_be_freed_wait_for_the_other() {
    let (keys, bytes) = left_when_one_is_done(20_000, 2_000);
    assert!(keys > 1_000 && bytes == 0, "{keys} keys, {bytes} bytes");
    let (keys, bytes) = left_when_one_is_done(300, 300_000);
    assert!(keys == 0 && bytes > 1_000, "{keys} keys, {bytes} bytes");
}

/// The clients of the shard wait for only one of the two at a time, and it goes on after a short pause.
#[test]
fn expired_keys_and_what_has_to_be_freed_have_turns_of_their_own() {
    let fixtures = timer_fixtures();
    let (env, store) = (Rc::clone(&fixtures.0), Rc::clone(&fixtures.1));
    let left = || (store.borrow().len(), store.borrow().waste_bytes());
    with_expire_task(fixtures, &guardrail_ctx(0, 0), || async {
        plant_both(&store, 2_000, 300_000);
        let mut before = left();
        step_by_step(|| {
            let now = left();
            let is_one = now.0 == before.0 || now.1 == before.1;
            // Once no more keys are there, it goes on with the other at once.
            assert!(is_one || now.0 == 0, "{before:?} {now:?}");
            before = now;
            now.0 == 0
        })
        .await;

        plant_both(&store, 0, 300_000);
        let (mut before, mut turns) = (left(), Vec::new());
        step_by_step(|| {
            let now = left();
            if now != before {
                turns.push(env.borrow().now());
            }
            before = now;
            now.1 == 0
        })
        .await;
        // Without anything to do, the task only comes by every 100 ms.
        let pauses = turns.windows(2);
        let pauses = pauses.map(|two| two[1].saturating_duration_since(two[0]));
        let (short, long): (Vec<_>, Vec<_>) = pauses.partition(|pause| pause.as_millis() < 50);
        assert!(short.len() > long.len(), "{short:?} {long:?}");
    });
}

/// A shard asks for what it has freed to go back to the system only when that is very much within a short time.
#[test]
fn a_shard_that_shrinks_very_much_gives_memory_back_again_and_again() {
    use super::serve_shard_state::{MUCH, Shrinking};
    /// So many times, the shard gets so many bytes more, or less. It has something more to remove each time but the last.
    fn steps(count: usize, by: isize) -> Vec<(isize, bool)> {
        (1..=count).map(|step| (by, step < count)).collect()
    }
    // Returns after which steps it asks. A cycle has ten of them.
    let asks = |changes: &[Vec<(isize, bool)>]| -> Vec<usize> {
        let (mut shrinking, mut bytes, mut asks) = (Shrinking::default(), 100 * MUCH, vec![]);
        for (step, &(change, there_is_more)) in changes.iter().flatten().enumerate() {
            if step % 10 == 0 {
                shrinking.another_cycle(bytes);
            }
            bytes = bytes.saturating_add_signed(change);
            if shrinking.is_time_to_give_back(bytes, there_is_more) {
                asks.push(step);
            }
        }
        asks
    };
    let mb = 1 << 20;
    // It begins with 32 MB. After that it is each time that there are 4 MB more, and at the end.
    assert_eq!(asks(&[steps(46, -mb)]), [31, 35, 39, 43, 45]);
    assert_eq!(asks(&[steps(18, -3 * mb)]), [10, 12, 14, 16, 17]);
    assert_eq!(asks(&[steps(7, -10 * mb)]), [3, 4, 5, 6]);
    assert_eq!(asks(&[steps(1, -100 * mb), steps(20, 0)]), [0]);
    // Nothing has become free since the last time.
    let nothing = || steps(1, 0);
    assert_eq!(asks(&[steps(1, -100 * mb), nothing(), nothing()]), [0]);
    // It can also begin in the middle of a cycle, or when the shard has just grown.
    assert_eq!(asks(&[steps(7, 0), steps(6, -8 * mb)]), [10, 11, 12]);
    assert_eq!(asks(&[steps(7, 20 * mb), steps(6, -8 * mb)]), [10, 11, 12]);
    // What is freed and needed again at once stays.
    let again = [steps(3, -10 * mb), steps(3, 10 * mb)].concat();
    assert_eq!(asks(&vec![again; 50]), []);
    // So does what a shard frees over a long time. For that the allocator is quick enough.
    assert_eq!(asks(&[steps(500, -mb / 3)]), []);
    // After a cycle without much to free it begins anew.
    let pause = [steps(30, -mb), steps(15, 0), steps(30, -mb)];
    assert_eq!(asks(&pause), []);
}

#[test]
fn an_idle_shard_leaves_expired_keys_alone_when_it_is_told_to() {
    let (env, store, state) = timer_fixtures();
    plant_expired(&store, b"k1");
    plant_expired(&store, b"k2");
    let rt_cfg = ironcache_config::RuntimeConfig::from_config(&ironcache_config::Config::default());
    // It does not come back soon either: that would keep the core busy with nothing.
    let nothing = || {
        assert!(!expire_cycle_tick(&env, &store, &state, &rt_cfg));
        assert_eq!(store.borrow().len(), 2);
    };
    // DEBUG SET-ACTIVE-EXPIRE 0 (#411).
    rt_cfg.set_active_expire(false);
    nothing();
    rt_cfg.set_active_expire(true);
    // While the shard is handed over.
    set_shard_loading(true);
    nothing();
    set_shard_loading(false);
    // A replica waits for its primary.
    store.borrow_mut().set_passive(true);
    nothing();
    store.borrow_mut().set_passive(false);

    assert!(!expire_cycle_tick(&env, &store, &state, &rt_cfg));
    assert_eq!(store.borrow().len(), 0);
    assert_eq!(state.borrow().counters.snapshot().expired_keys, 2);
}

#[test]
fn a_replica_does_not_keep_what_its_primary_has_lost() {
    let (env, store, state) = timer_fixtures();
    for i in 0..250 {
        plant_expired(&store, format!("k{i}").as_bytes());
    }
    let now = UnixMillis(env.borrow().now_unix_millis());
    store.borrow_mut().set_passive(true);
    store.borrow_mut().set_gone_there(Some(now));
    let rt_cfg = ironcache_config::RuntimeConfig::from_config(&ironcache_config::Config::default());
    while expire_cycle_tick(&env, &store, &state, &rt_cfg) {}
    assert_eq!(store.borrow().len(), 0);
    let counted = state.borrow().counters.snapshot().expired_keys;
    assert_eq!(counted, 0, "the primary has counted them");
}

#[test]
fn nothing_goes_on_its_own_during_a_pause() {
    let ctx = context_of(ironcache_config::Config::default());
    adopt_process_memory_gauge(&ctx.process_memory);
    let (env, _, state) = timer_fixtures();
    let store = Rc::new(RefCell::new(fresh_shard_store(16, "allkeys-lru")));
    let now = UnixMillis(env.borrow().now_unix_millis());
    for i in 0..5_000 {
        let key = format!("k{i}").into_bytes();
        let value = NewValue::Bytes(&[b'x'; 100]);
        let mut store = store.borrow_mut();
        store.upsert(0, &key, value, ExpireWrite::Clear, now);
    }
    plant_expired(&store, b"old");
    let limit = store.borrow().used_memory() / 2;
    ctx.runtime.set_maxmemory(limit);
    let tick = || make_way_tick(&ctx, &env, &store, &state);

    let millis = env.borrow().now().as_millis();
    ctx.clients.pause(millis, 3_600_000, true);
    assert!(!tick(), "it need not come back soon");
    assert_eq!(store.borrow().len(), 5_001);

    // The timers go off every 100 ms. If the eviction came across this key before its timer, it would be counted later.
    std::thread::sleep(Duration::from_millis(110));
    ctx.clients.unpause();
    while tick() {}
    let left = store.borrow().len() as u64;
    let gone = state.borrow().counters.snapshot();
    assert_eq!((gone.expired_keys, gone.evicted_keys), (1, 5_000 - left));
    assert!(left > 0 && store.borrow().used_memory() <= limit);
}

#[test]
fn an_idle_shard_clears_away_the_timers_of_deleted_keys() {
    // The keys would have stayed for a day, and nobody starts another timer.
    let (env, store, _) = timer_fixtures();
    let now = env.borrow().now_unix_millis();
    let at = ExpireWrite::Set(UnixMillis(now + 86_400_000));
    let key = |i: usize| format!("k{i}").into_bytes();
    for i in 0..5_000 {
        let value = NewValue::Bytes(b"v");
        store
            .borrow_mut()
            .upsert(0, &key(i), value, at, UnixMillis(now));
    }
    for i in 100..5_000 {
        store.borrow_mut().delete(0, &key(i), UnixMillis(now));
    }
    // A replica has the same to do.
    store.borrow_mut().set_passive(true);
    let before = store.borrow().timers();
    housekeeping_tick(&store);
    let looked_at = before - store.borrow().timers();
    assert!(looked_at <= TIMERS_PER_CYCLE, "{looked_at} in one turn");
    for _ in 0..5 {
        housekeeping_tick(&store);
    }
    let left = store.borrow().timers();
    assert!((100..=220).contains(&left), "{left} timers for 100 keys");
    assert!(store.borrow().all_deadlines_have_timers());
}

#[test]
fn evict_cycle_tick_makes_room_on_an_idle_shard() {
    let ctx = context_of(ironcache_config::Config::default());
    adopt_process_memory_gauge(&ctx.process_memory);
    let (env, _, state) = timer_fixtures();
    let store = Rc::new(RefCell::new(fresh_shard_store(16, "noeviction")));
    let now = UnixMillis(env.borrow().now_unix_millis());
    for i in 0..20_000 {
        let key = format!("k{i}").into_bytes();
        let value = NewValue::Bytes(&[b'x'; 100]);
        let mut store = store.borrow_mut();
        store.upsert(0, &key, value, ExpireWrite::Clear, now);
    }
    let used = store.borrow().used_memory();
    let rt_cfg = &ctx.runtime;
    let tick = || evict_cycle_tick(&ctx, &env, &store, &state);
    let evicted = || state.borrow().counters.snapshot().evicted_keys;

    // No limit, a limit that is not reached, a policy that keeps everything.
    rt_cfg.set_policy_name("allkeys-lru");
    rt_cfg.set_maxmemory(0);
    assert!(!tick());
    rt_cfg.set_maxmemory(used + 10_000);
    assert!(!tick());
    rt_cfg.set_policy_name("noeviction");
    rt_cfg.set_maxmemory(used / 2);
    assert!(!tick());
    // A replica leaves it to its primary to evict.
    rt_cfg.set_policy_name("allkeys-lru");
    store.borrow_mut().set_passive(true);
    assert!(!tick());
    store.borrow_mut().set_passive(false);
    // Not all shards of this node have their data yet.
    ctx.process_memory.begin_to_load();
    assert!(!tick());
    ctx.process_memory.has_loaded(0);
    assert_eq!((store.borrow().len(), evicted()), (20_000, 0));

    // The shard has seen no command since the policy was changed. It evicts in short turns.
    let mut turns = 1;
    while tick() {
        turns += 1;
        assert!(evicted() < turns * 1_000, "{} in {turns} turns", evicted());
    }
    assert!(turns > 5, "{turns} turns");
    let left = store.borrow().used_memory();
    assert!(left <= used / 2 && left > used * 48 / 100, "{left}");
    assert_eq!(store.borrow().len() as u64 + evicted(), 20_000);

    // What is not data counts as well.
    rt_cfg.set_maxmemory(left);
    assert!(!tick());
    ctx.process_memory.publish(left + left / 4, 0);
    while tick() {}
    let left_now = store.borrow().used_memory();
    assert!(left_now <= left * 3 / 4 + 10_000, "{left_now} of {left}");
}

/// The other shard of the node has more than its share, so it has to give way, and not this one. But it does not.
#[test]
fn an_idle_shard_gives_way_for_another_one_only_if_that_does_not() {
    let ctx = context_of(ironcache_config::Config {
        shards: 2,
        ..ironcache_config::Config::default()
    });
    adopt_process_memory_gauge(&ctx.process_memory);
    let (env, _, state) = timer_fixtures();
    let store = Rc::new(RefCell::new(fresh_shard_store(16, "allkeys-lru")));
    let now = UnixMillis(env.borrow().now_unix_millis());
    for i in 0..5_000 {
        let key = format!("k{i}").into_bytes();
        let value = NewValue::Bytes(&[b'x'; 100]);
        let mut store = store.borrow_mut();
        store.upsert(0, &key, value, ExpireWrite::Clear, now);
    }
    let used = store.borrow().used_memory();
    ctx.process_memory.count_more(3 * used);
    ctx.runtime.set_policy_name("allkeys-lru");
    let tick = || make_way_tick(&ctx, &env, &store, &state);
    let cycle = || std::thread::sleep(EXPIRE_CYCLE_INTERVAL);

    // After each of these the other one has as much time again.
    let all_is_well: &dyn Fn() = &|| {
        ctx.runtime.set_maxmemory(5 * used);
        assert!(!tick());
        ctx.runtime.set_maxmemory(3 * used);
    };
    let nobody_may_evict: &dyn Fn() = &|| {
        let now = env.borrow().now().as_millis();
        ctx.clients.pause(now, 3_600_000, true);
        assert!(!tick());
        ctx.clients.unpause();
    };
    for begin_anew in [all_is_well, nobody_may_evict, all_is_well] {
        cycle();
        begin_anew();
        assert!(!tick());
        cycle();
        // It has done something about it.
        ctx.process_memory.count_less(used / 4);
        assert!(!tick());
        ctx.process_memory.count_more(used / 4);
    }
    assert_eq!(store.borrow().len(), 5_000);
    ctx.runtime.set_maxmemory(3 * used + used / 2);
    cycle();
    assert!(!tick());
    cycle();
    while tick() {}
    // Now the node is within its limit, and this shard has not given more than it had to.
    let left = store.borrow().used_memory();
    assert!(
        left <= used / 2 && left > used * 48 / 100,
        "{left} of {used}"
    );
    // A little more is up to the other one again.
    let keys = store.borrow().len();
    ctx.process_memory.count_more(used / 100);
    for _ in 0..3 {
        assert!(!tick());
        cycle();
    }
    assert_eq!(store.borrow().len(), keys);
}

/// Another shard has needed a lot until a moment ago. This one evicts nothing for that, because it asks the allocator again
/// before.
#[test]
fn an_idle_shard_evicts_nothing_because_of_an_old_figure() {
    static USED: AtomicU64 = AtomicU64::new(0);
    let gauge = ironcache_observe::ProcessMemoryGauge::new();
    let gauge = Arc::new(gauge.asking(|| (USED.load(Ordering::Relaxed), 0), 0));
    adopt_process_memory_gauge(&gauge);
    let (env, _, state) = timer_fixtures();
    let store = Rc::new(RefCell::new(fresh_shard_store(16, "allkeys-lru")));
    for i in 0..1_000 {
        let key = format!("k{i}").into_bytes();
        let now = UnixMillis(env.borrow().now_unix_millis());
        let value = NewValue::Bytes(&[b'x'; 100]);
        let mut store = store.borrow_mut();
        store.upsert(0, &key, value, ExpireWrite::Clear, now);
    }
    let data = store.borrow().node_memory();
    USED.store(data + 100_000, Ordering::Relaxed);
    gauge.read(0, env.borrow().now_unix_millis() - 100, 0);
    let mut ctx = context_of(ironcache_config::Config::default());
    ctx.process_memory = gauge;
    ctx.runtime.set_policy_name("allkeys-lru");
    ctx.runtime.set_maxmemory(data + 50_000);
    assert!(ctx.memory_limit().unwrap().excess(data) >= 50_000);

    USED.store(data + 10_000, Ordering::Relaxed);
    assert!(!evict_cycle_tick(&ctx, &env, &store, &state));
    assert_eq!(store.borrow().len(), 1_000);
}

/// The node suddenly needs 50 MB, and `limit` is its limit. How long does it take until this shard, one of so many, has asked
/// the allocator for the `count`-th time? Nobody else asks.
fn time_until_it_has_asked(count: u64, shard: usize, shards: usize, limit: u64) -> Duration {
    static ASKED: AtomicU64 = AtomicU64::new(0);
    ASKED.store(0, Ordering::Relaxed);
    let ask = || {
        let is_first = ASKED.fetch_add(1, Ordering::Relaxed) == 0;
        (if is_first { 1_000 } else { 50_000_000 }, 0)
    };
    let gauge = ironcache_observe::ProcessMemoryGauge::new().asking(ask, 0);
    let mut ctx = context_of(ironcache_config::Config {
        shards,
        maxmemory: limit,
        ..ironcache_config::Config::default()
    });
    ctx.process_memory = Arc::new(gauge);
    let (tell, time) = std::sync::mpsc::channel();
    on_a_shard(ctx, move |ctx| async move {
        let (inbox, _queues) = coordinator::build_inboxes(shards);
        let begun = shard_env().borrow().now();
        ensure_shard_started(&ctx, &inbox, shard);
        let asked = ASKED.load(Ordering::Relaxed);
        assert_eq!(
            asked, 1,
            "the limit has to be right from the first write on"
        );
        until(|| ASKED.load(Ordering::Relaxed) >= count).await;
        let now = shard_env().borrow().now();
        tell.send(now.saturating_duration_since(begun)).unwrap();
    });
    time.recv().unwrap()
}

/// If the 50 MB counted, there would be no room for them. Perhaps they are gone soon, and nobody has to evict anything.
#[test]
fn a_shard_looks_again_soon_if_the_node_may_be_over_its_limit() {
    let time = time_until_it_has_asked(20, 0, 1, 40_000_000);
    assert!(time < Duration::from_millis(1_200), "{time:?}");
    // Otherwise it asks ten times a second.
    for limit in [0, 60_000_000] {
        let time = time_until_it_has_asked(5, 0, 1, limit);
        assert!(time >= Duration::from_millis(390), "{limit}: {time:?}");
    }
}

/// They do not all come by at once, although they start at the same moment.
#[test]
fn the_shards_take_turns() {
    for (shard, shards) in [(9, 10), (99, 100)] {
        let time = time_until_it_has_asked(2, shard, shards, 0).as_millis();
        assert!((180..800).contains(&time), "{shard} of {shards}: {time} ms");
    }
}

/// The node suddenly needs 50 MB. That counts once it has stayed for three rounds, and a round is only over when every shard
/// has said that it was there. If they did not say which ones they are, it would take three seconds.
#[test]
fn every_shard_says_that_it_was_there() {
    static HAS_BEGUN: AtomicBool = AtomicBool::new(false);
    let ask = || {
        let is_first = !HAS_BEGUN.swap(true, Ordering::Relaxed);
        (if is_first { 1_000 } else { 50_000_000 }, 0)
    };
    let gauge = ironcache_observe::ProcessMemoryGauge::new().asking(ask, 3);
    let mut ctx = context_of(ironcache_config::Config {
        shards: 3,
        ..ironcache_config::Config::default()
    });
    ctx.process_memory = Arc::new(gauge);
    let times = std::thread::scope(|scope| {
        let shards = [0, 1, 2].map(|shard| {
            let ctx = ctx.clone();
            let (tell, time) = std::sync::mpsc::channel();
            scope.spawn(move || {
                on_a_shard(ctx, move |ctx| async move {
                    let (inbox, _queues) = coordinator::build_inboxes(3);
                    let begun = shard_env().borrow().now();
                    ensure_shard_started(&ctx, &inbox, shard);
                    until(|| ctx.process_memory.overhead() > 1_000).await;
                    let now = shard_env().borrow().now();
                    tell.send(now.saturating_duration_since(begun)).unwrap();
                });
            });
            time
        });
        shards.map(|time| time.recv().unwrap().as_millis())
    });
    let expected = 250..2_000;
    assert!(
        times.iter().all(|time| expected.contains(time)),
        "{times:?}"
    );
}

/// What was on its way to the shard at the first time is there at the second one.
#[test]
fn a_shard_looks_twice_for_each_slot_that_has_gone() {
    let mut seen = SlotsLost::default();
    let looks = [0, 0, 3, 3, 3, 4, 5, 5, 5].map(|lost| seen.is_new(lost));
    let expected = [false, false, true, true, false, true, true, true, false];
    assert_eq!(looks, expected);
}

#[test]
fn spawn_expire_task_drains_an_idle_shard_via_the_timer_seam() {
    // Wiring smoke for the SPAWNED async task: run it on a current-thread LocalSet
    // (as a shard does), plant expired keys, and assert the timer task reclaims them
    // with NO command ever issued. This exercises spawn_on_shard + Runtime::timer +
    // the borrow discipline (a held RefCell borrow across the await would panic here
    // because the test thread reborrows the same cells between ticks).
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        let (env, store, state) = timer_fixtures();
        // One turn of the task for every EXPIRE_CYCLE_INTERVAL would take ten seconds for these.
        for i in 0..10_000 {
            plant_expired(&store, format!("idle-{i}").as_bytes());
        }

        let runtime = TokioRuntime::new();
        let (to_itself, _inbox) = tokio::sync::mpsc::channel(1);
        // EXPIRE_TASK_SPAWNED is thread-local; this test thread spawns exactly once.
        spawn_expire_task(
            runtime,
            Rc::clone(&env),
            Rc::clone(&store),
            Rc::clone(&state),
            guardrail_ctx(0, 0),
            coordinator::Inbox::from(vec![to_itself]),
            0,
        );

        // Drive the LocalSet: the timer task awaits EXPIRE_CYCLE_INTERVAL (100ms) then
        // drains. Yield-sleep past a BOUNDED number of cycles (no wall-clock deadline,
        // so this stays off std::time per the determinism lint). While we sleep we ALSO
        // reborrow the shared cells (as a command handler would), proving the task does
        // not hold a borrow across its await.
        for _ in 0..40 {
            tokio::time::sleep(EXPIRE_CYCLE_INTERVAL).await;
            // Reborrow the cells between the task's awaits: would panic if the task
            // held a borrow across .await.
            if store.borrow().is_empty() {
                break;
            }
        }
        assert!(
            store.borrow().is_empty(),
            "the background timer task reclaimed the idle shard's expired keys"
        );
        assert_eq!(
            state.borrow().counters.snapshot().expired_keys,
            10_000,
            "idle reclamation folded into expired_keys"
        );
    });
}

#[test]
fn shard_env_rng_is_reachable_as_wired() {
    // Regression for the determinism seam: the shard hands out an
    // owned-mutable env handle (Rc<RefCell<SystemEnv>>), so BOTH halves of the
    // seam are reachable. A bare Rc<SystemEnv> would make `.rng()` (which needs
    // `&mut self`) structurally uncallable. Prove the RNG path works through
    // the borrow, as the per-connection code is wired.
    let env = shard_env();
    // Clock half: reachable via shared borrow.
    let _ = env.borrow().now();
    // RNG half: reachable via mutable borrow. Two draws differ (the stream
    // advances), confirming we hold a live, mutable RNG and not a no-op.
    let mut handle = env.borrow_mut();
    let a = handle.rng().next_u64();
    let b = handle.rng().next_u64();
    assert_ne!(a, b, "RNG stream did not advance through the env handle");
}

#[test]
fn dbsize_flush_do_not_advance_rng_only_randomkey_does() {
    // FIX 3 (deterministic regression guard): the whole-keyspace fan-out's RNG-draw
    // decision -- the EXACT gate `route_and_dispatch` uses -- must draw the home Env
    // RNG ONLY for RANDOMKEY. Drawing for DBSIZE / FLUSHALL / FLUSHDB (all arity-1)
    // would advance the per-shard SplitMix64 stream that RANDOMKEY / SPOP / *-random
    // eviction read from, breaking ADR-0003 replay AND the shards == 1 byte-identical
    // parity (the home path draws 0 for these). We snapshot the thread-local RNG by
    // CLONING it before and after each gate evaluation: if a non-RANDOMKEY command did
    // not draw, the two clones are at the SAME state, so their next draw matches.
    use ironcache_server::Request;

    // The gate, lifted verbatim from `route_and_dispatch` (kept in sync by review): a
    // non-RANDOMKEY whole-keyspace command must yield 0 WITHOUT touching the RNG.
    fn gate_pick(cmd_upper: &[u8], request: &Request) -> u64 {
        if cmd_upper == b"RANDOMKEY" {
            crate::whole_keyspace::randomkey_pick(request)
        } else {
            0
        }
    }

    fn req(parts: &[&[u8]]) -> Request {
        Request {
            args: parts
                .iter()
                .map(|p| bytes::Bytes::copy_from_slice(p))
                .collect(),
        }
    }

    let env = shard_env();

    // Snapshot = a CLONE of the live RNG state (cloning does NOT advance the real
    // stream). Two snapshots taken with NO draw between them are at the same state, so
    // their next draw matches; a draw in between makes the post-snapshot's next draw
    // differ (the stream advanced).
    let snapshot = |env: &Rc<RefCell<SystemEnv>>| -> ironcache_env::SplitMix64 {
        env.borrow_mut().rng().clone()
    };

    // Non-RANDOMKEY arity-1 whole-keyspace commands must NOT draw: the stream stays put.
    for cmd in [b"DBSIZE".as_slice(), b"FLUSHALL", b"FLUSHDB"] {
        let mut before = snapshot(&env);
        let pick = gate_pick(cmd, &req(&[cmd]));
        assert_eq!(
            pick,
            0,
            "{} must yield pick 0",
            String::from_utf8_lossy(cmd)
        );
        let mut after = snapshot(&env);
        assert_eq!(
            before.next_u64(),
            after.next_u64(),
            "{} must NOT advance the RNG stream (FIX 3)",
            String::from_utf8_lossy(cmd)
        );
    }

    // RANDOMKEY (arity 1) MUST draw: the live stream advances, so a snapshot before vs
    // after the gate is at a DIFFERENT state (their next draws differ).
    let mut before = snapshot(&env);
    let _ = gate_pick(b"RANDOMKEY", &req(&[b"RANDOMKEY"]));
    let mut after = snapshot(&env);
    assert_ne!(
        before.next_u64(),
        after.next_u64(),
        "RANDOMKEY MUST advance the RNG stream (the draw the gate exists to gate)"
    );
}

#[test]
fn a_node_knows_where_the_others_reach_it() {
    let mut config = ironcache_config::Config {
        bind: "0.0.0.0".parse().unwrap(),
        port: 6379,
        ..Default::default()
    };
    let [this, another] = ["a", "b"].map(|digit| digit.repeat(40));
    let is_at = |config: &_, host: &str, port| {
        assert_eq!(own_address(config, &this), (host.to_owned(), port));
    };
    // As in Redis, it doesn't know that if nobody has told it.
    is_at(&config, "", 6379);
    config.bind = "10.0.0.5".parse().unwrap();
    is_at(&config, "10.0.0.5", 6379);

    let node = |id: &String, host: &str| ironcache_config::ClusterNode {
        id: id.clone(),
        host: host.to_owned(),
        port: 7000,
        slots: Vec::new(),
        replica_of: None,
    };
    config.cluster_topology = Some(ironcache_config::ClusterTopology {
        nodes: vec![node(&another, "node-1"), node(&this, "node-2")],
    });
    is_at(&config, "node-2", 7000);
}

/// The cluster node id is DRAWN ONLY FROM THE ENV SEAM (ADR-0003), so the same seed
/// yields the same 40-hex id every time: `node_id_hex` is pure over `&mut impl Rng`.
/// This pins the determinism contract (CLUSTER_CONTRACT.md #70) without touching the OS.
#[test]
fn node_id_hex_is_deterministic_for_a_seed() {
    const SEED: u64 = 0xC0FF_EE12_3456_789A;
    let mut a = ironcache_env::TestEnv::new(SEED);
    let mut b = ironcache_env::TestEnv::new(SEED);
    let id_a = node_id_hex(a.rng());
    let id_b = node_id_hex(b.rng());
    // Same seed -> identical id (the determinism invariant).
    assert_eq!(id_a, id_b, "same seed must yield the same node id");
    // Shape: exactly 40 lowercase-hex chars, matching the Redis node-id width.
    assert_eq!(id_a.len(), 40, "node id must be 40 hex chars: {id_a:?}");
    assert!(
        id_a.bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "node id must be lowercase hex: {id_a:?}"
    );
    // A DIFFERENT seed yields a different id (the draw actually uses the stream).
    let mut c = ironcache_env::TestEnv::new(SEED ^ 0x1);
    assert_ne!(
        id_a,
        node_id_hex(c.rng()),
        "a different seed should yield a different id"
    );
}

/// #527: the process RUN ID (INFO `run_id`) is a DISTINCT per-boot draw from the SAME env seam
/// as `cluster_node_id` (ADR-0003), mirroring how the real boot draws it (a second `node_id_hex`
/// off `boot_env` right after the node id). Two properties matter: within ONE boot the run id
/// differs from the node id (an independent draw off the stream, not the same value), and a
/// DIFFERENT boot seed yields a DIFFERENT run id -- the mechanism that makes `run_id` change on
/// every restart while staying entirely on the sanctioned seam (no raw entropy). The 40-hex
/// shape + non-zero-ness are covered by `node_id_hex_is_deterministic_for_a_seed` (same helper).
#[test]
fn run_id_is_a_distinct_per_boot_draw_from_the_same_seam() {
    // One boot: node id is the first draw, run id the second -> they differ.
    let mut boot = ironcache_env::TestEnv::new(0x5EED_1234_5678_9ABC);
    let node_id = node_id_hex(boot.rng());
    let run_id = node_id_hex(boot.rng());
    assert_eq!(run_id.len(), 40, "run id must be 40 hex chars: {run_id:?}");
    assert_ne!(
        node_id, run_id,
        "the run id must be a distinct draw from the node id, not a copy"
    );
    assert_ne!(
        run_id, "0000000000000000000000000000000000000000",
        "the run id must not be the old zero placeholder"
    );
    // A DIFFERENT boot (a different seed, as SystemEnv is wall-clock-seeded per boot) yields a
    // DIFFERENT run id -> the run id changes on restart.
    let mut other = ironcache_env::TestEnv::new(0x5EED_1234_5678_9ABD);
    let _ = node_id_hex(other.rng()); // consume the node-id draw so we compare the RUN-id draw
    let run_id_other = node_id_hex(other.rng());
    assert_ne!(
        run_id, run_id_other,
        "a different boot must yield a different run id"
    );
}

// ----- cluster_redirect / moved_if_unowned (CLUSTER_CONTRACT.md #70, slice 2) -----
//
// `cluster_redirect` is PURE over (map, route, cmd, request), so it is tested directly
// without a socket. The fixture is a TWO-node map: node A (self) owns the LOW half
// [0, 8191], node B owns the HIGH half [8192, 16383]. A key whose `key_slot` is in the
// high half is therefore foreign (-> MOVED), one in the low half is owned (-> None).

const RID_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const RID_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// A two-node SlotMap with `self` = node A (low half), node B advertised on
/// `10.0.0.2:7002` (the MOVED target).
fn redirect_map() -> ironcache_cluster::SlotMap {
    ironcache_cluster::SlotMap::build(
        vec![
            (
                ironcache_cluster::NodeEntry {
                    id: RID_A.into(),
                    host: "10.0.0.1".into(),
                    port: 7001,
                },
                vec![[0, 8191]],
            ),
            (
                ironcache_cluster::NodeEntry {
                    id: RID_B.into(),
                    host: "10.0.0.2".into(),
                    port: 7002,
                },
                vec![[8192, 16383]],
            ),
        ],
        RID_A,
    )
    .expect("a two-way split is valid")
}

fn rreq(parts: &[&[u8]]) -> Request {
    Request {
        args: parts
            .iter()
            .map(|p| bytes::Bytes::copy_from_slice(p))
            .collect(),
    }
}

#[test]
fn only_a_command_that_becomes_a_hop_may_follow_parked_hops() {
    let (total, index) = (4, 0);
    let home = ShardId { index, total };
    let mut ctx = guardrail_ctx(0, 0);
    ctx.shards = total;
    let key_on = |shard: usize, tag: &str| {
        (0..u32::MAX)
            .map(|i| format!("{tag}{i}"))
            .find(|k| ctx.layout().shard_of(k.as_bytes()) == shard)
            .unwrap()
    };
    let (mine, theirs, other) = (key_on(0, "a"), key_on(1, "b"), key_on(2, "c"));
    let (mine, theirs, other) = (mine.as_bytes(), theirs.as_bytes(), other.as_bytes());
    let mut conn = ConnState::new(1, ProtoVersion::Resp2, false, String::new(), String::new());
    let plan = |conn: &ConnState, parts: &[&[u8]]| RoutePlan::new(&ctx, conn, &rreq(parts), home);
    let joins = |conn: &ConnState, parts: &[&[u8]]| plan(conn, parts).joins_hop_run(conn);

    // Every key on ONE other shard: parked as a hop, so it is applied after the hops ahead of it.
    assert!(joins(&conn, &[b"get", theirs]));
    assert!(joins(&conn, &[b"DEL", theirs, theirs]));
    // Runs on this shard, or on several at once, or registers here to block: it has to wait.
    assert!(!joins(&conn, &[b"GET", mine]));
    assert!(!joins(&conn, &[b"MGET", theirs, other]));
    assert!(!joins(&conn, &[b"RENAME", mine, theirs]));
    assert!(!joins(&conn, &[b"BLPOP", theirs, b"0"]));
    assert!(!joins(&conn, &[b"FLUSHALL"]));
    assert!(!joins(&conn, &[b"PING"]));
    assert!(!joins(&conn, &[b"GET"]));
    // Inside MULTI the command is queued here, not sent.
    conn.in_multi = true;
    assert!(!joins(&conn, &[b"GET", theirs]));

    // Neither is what will be refused.
    let refused = plan(&conn, &[b"GET", theirs, theirs]).refusal.unwrap();
    assert_eq!(
        refused.line(),
        "-ERR wrong number of arguments for 'get' command"
    );

    // Of a client that has yet to log in, the keys are not even looked at.
    ctx.acl
        .set_default_password(Some("the digest of some password"));
    let mut conn = ConnState::new(1, ProtoVersion::Resp2, true, String::new(), String::new());
    let refused = plan(&conn, &[b"GET", theirs]);
    assert_eq!(
        refused.refusal,
        Some(ironcache_protocol::ErrorReply::noauth())
    );
    assert!(refused.place == Place::Home);
    assert_eq!(plan(&conn, &[b"AUTH", b"pw"]).refusal, None);
    conn.authenticated = true;
    assert!(joins(&conn, &[b"GET", theirs]));
}

/// Whoever has the slot now does not tell this node what happens to the key. The transaction itself is about another one.
#[test]
fn a_transaction_does_not_run_if_a_key_that_it_watches_has_moved() {
    on_a_shard(one_of_two_with_raft(PRIMARY).0, |ctx| async move {
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let map = ctx.cluster.clone().unwrap();
        for command in ["WATCH a", "MULTI", "SET b 1"] {
            client.ask(command).await;
        }
        map.give_slots(&[15495], REPLICA).unwrap();
        assert_eq!(client.ask("EXEC").await, "*-1");

        // Now it moves while the transaction waits for its turn.
        map.give_slots(&[15495], PRIMARY).unwrap();
        for command in ["WATCH a", "MULTI", "SET b 1"] {
            client.ask(command).await;
        }
        let lock = is_writing("b").await;
        client.send("EXEC").await;
        assert!(client.has_to_wait().await);
        map.give_slots(&[15495], REPLICA).unwrap();
        drop(lock);
        assert_eq!(client.reply().await, "*-1");
        assert_eq!(client.ask("EXISTS b").await, ":0");
    });
}

/// The watches of a client on other shards end there too, whichever way they end here.
#[tokio::test(flavor = "current_thread")]
async fn a_shard_hears_when_a_watch_of_its_keys_is_over() {
    use crate::coordinator::{ShardWork, build_inboxes, watch_here};
    let (total, index) = (3, 0);
    let home = ShardId { index, total };
    let mut ctx = guardrail_ctx(0, 0);
    ctx.shards = total;
    let (inbox, mut queues) = build_inboxes(total);
    let mut conn = ConnState::new(1, ProtoVersion::Resp2, false, String::new(), String::new());
    let keys: Vec<bytes::Bytes> = (0..20).map(|n| format!("key:{n}").into()).collect();

    // This task plays the other two shards.
    let others = async {
        let mut watched = Vec::new();
        for (shard, queue) in queues.iter_mut().enumerate().skip(1) {
            let Some(ShardWork::Watch { db, keys, reply }) = queue.recv().await else {
                panic!("shard {shard} was not asked to watch");
            };
            let is_there = |key: &bytes::Bytes| ctx.layout().shard_of(key) == shard;
            assert!(keys.iter().all(is_there));
            let entries = watch_here(&ctx, db, &keys);
            watched.push(entries.clone());
            reply.send(entries).unwrap();
        }
        watched
    };
    let twice = [&keys[..], &keys].concat();
    let watch = watch_across_shards(&ctx, home, &inbox, &mut conn, &twice);
    let (reply, watched) = tokio::join!(watch, others);
    assert_eq!(reply, ironcache_server::Value::ok());
    assert_eq!(conn.watch.len() + conn.watch_elsewhere.len(), keys.len());

    // There is nothing new in this one, so nobody is asked, and it does not wait.
    let again = watch_across_shards(&ctx, home, &inbox, &mut conn, &twice);
    let reply = tokio::time::timeout(Duration::ZERO, again).await;
    assert_eq!(reply, Ok(ironcache_server::Value::ok()));
    assert_eq!(conn.watch.len() + conn.watch_elsewhere.len(), keys.len());

    end_watches(&shard_store(ctx.databases, "allkeys-lru"), &mut conn);
    assert!(conn.watch.is_empty() && conn.watch_elsewhere.is_empty());
    release_watches(&inbox, &mut conn).await;
    assert!(conn.unwatch_elsewhere.is_empty());
    for (queue, watched) in queues.iter_mut().skip(1).zip(watched) {
        let Ok(ShardWork::Unwatch(over)) = queue.try_recv() else {
            panic!("the watches were not ended");
        };
        let keys = |entries: &[ironcache_storage::WatchEntry]| -> Vec<Vec<u8>> {
            entries.iter().map(|entry| entry.key.to_vec()).collect()
        };
        assert_eq!(keys(&over), keys(&watched));
    }
}

/// While a shard hands its data over to another process it takes no writes, and so no transaction with
/// one: neither a part of it nor all of it.
#[tokio::test(flavor = "current_thread")]
async fn a_shard_that_takes_no_writes_refuses_a_transaction_with_one() {
    use crate::coordinator::{ShardWork, build_inboxes, run_shard_work, run_transaction};
    use crate::locks::LockSet;
    use crate::session::{Part, Refusal, Session};
    use ironcache_server::Value;
    let ctx = guardrail_ctx(0, 0);
    let (inbox, _queues) = build_inboxes(1);
    let home = ShardId { index: 0, total: 1 };
    let (get, set) = (rreq(&[b"GET", b"k"]), rreq(&[b"SET", b"k", b"v"]));
    let run = |commands: &[Request]| {
        let done = run_transaction(&ctx, &[], 0, commands.to_vec(), None, false);
        done.map(|done| done.replies)
    };
    let open = |command: &Request| {
        let part = Part {
            locks: LockSet::of_all([command]),
            room: ironcache_server::room_needed(command.command(), command),
            ..Part::default()
        };
        Session::open(&ctx, home, &inbox, [(0, part)].into())
    };
    ctx.runtime.set_policy_name("noeviction");
    assert_eq!(run(&[set.clone(), get.clone()]).unwrap().len(), 2);

    for refusal in [Refusal::Loading, Refusal::OutOfMemory] {
        set_shard_loading(refusal == Refusal::Loading);
        ctx.runtime
            .set_maxmemory(u64::from(refusal == Refusal::OutOfMemory));
        let both = run(&[get.clone(), set.clone(), get.clone()]);
        assert_eq!(both, Err(refusal.clone()));
        assert_eq!(run(&[get.clone(), get.clone()]).unwrap().len(), 2);
        assert_eq!(open(&set).await.err(), Some(refusal.clone()));
        assert_eq!(open(&get).await.err(), None);

        // A session that has begun must not end halfway, so what it sends to a shard is not refused.
        for in_session in [false, true] {
            let (reply, single) = tokio::sync::oneshot::channel();
            let work = ShardWork::Single {
                request: set.clone(),
                db: 0,
                reply,
            };
            run_shard_work(&ctx, &inbox, 0, work, None, in_session);
            assert_eq!(single.await.unwrap().value == Value::ok(), in_session);
            let (reply, several) = tokio::sync::oneshot::channel();
            let work = ShardWork::Transaction {
                watched: Vec::new(),
                db: 0,
                commands: vec![set.clone(), set.clone()],
                kept: None,
                reply,
            };
            run_shard_work(&ctx, &inbox, 0, work, None, in_session);
            let done = if in_session {
                Ok(vec![Value::ok(), Value::ok()])
            } else {
                Err(refusal.clone())
            };
            assert_eq!(several.await.unwrap().map(|done| done.replies), done);
        }
    }

    set_shard_loading(false);
    ctx.runtime.set_maxmemory(0);
    assert_eq!(open(&set).await.err(), None);
    assert_eq!(run(&[set, get]).unwrap().len(), 2);
}

/// Nobody gets the reply to one command of a transaction before all have run, on whichever shards that is. So each shard
/// counts what the others keep, too.
#[tokio::test(flavor = "current_thread")]
async fn a_shard_keeps_no_more_replies_than_the_client_may_have() {
    use crate::coordinator::run_transaction;
    use ironcache_server::Allowance;
    use std::sync::Arc;
    let ctx = guardrail_ctx(0, 0);
    let kept = (Arc::new(Allowance::new(10)), ProtoVersion::Resp2);
    let run = |commands: &[Request]| {
        let done = run_transaction(&ctx, &[], 0, commands.to_vec(), Some(&kept), false);
        done.unwrap().replies
    };
    let (set, get) = (rreq(&[b"SET", b"k", b"some"]), rreq(&[b"GET", b"k"]));
    let some = || Value::bulk_str("some");
    let first = run(&[set, get.clone(), get.clone()]);
    assert_eq!(first, [Value::ok(), some(), some()]);
    // There is only room for a part of the third one.
    assert_eq!(run(&[get]), [Value::Null]);
}

/// Whoever counts the commands gets to know from the shard which of them has taken the time, and what has come of each.
#[tokio::test(flavor = "current_thread")]
async fn a_shard_says_how_long_each_command_of_a_transaction_took() {
    use crate::coordinator::{Transacted, run_transaction};
    use ironcache_protocol::ErrorCode;
    use ironcache_server::{Allowance, Outcome, command_number};
    use std::sync::Arc;
    let ctx = guardrail_ctx(0, 0);
    let limit = 1_000;
    ctx.slowlog.set_log_slower_than_micros(limit);
    let commands = [
        rreq(&[b"SET", b"k", b"some"]),
        rreq(&[b"SETRANGE", b"long", b"50000000", b"x"]),
        rreq(&[b"INCR", b"k"]),
    ];
    let started = SystemEnv::new();
    // A quick command can take long if the machine is busy, but not each time.
    loop {
        let kept = (Arc::new(Allowance::new(0)), ProtoVersion::Resp2);
        let begin = started.now();
        let done = run_transaction(&ctx, &[], 0, commands.to_vec(), Some(&kept), false);
        let took = started.now().saturating_duration_since(begin).as_micros() as u64;
        let Transacted { replies, ran } = done.unwrap();
        assert_eq!((replies.len(), ran.len()), (3, 3));
        let outcomes = ran.iter().map(|ran| ran.outcome);
        let failed = Outcome::Failed(ErrorCode::Err);
        assert!(outcomes.eq([Outcome::Worked, Outcome::Worked, failed]));
        for (ran, command) in ran.iter().zip(&commands) {
            assert_eq!(ran.number, command_number(command.command(), command));
            assert_eq!(ran.slow_threshold, limit);
            // Only the slow log needs more than that, and it only has what was slow.
            let logged = Some(command).filter(|_| ran.elapsed_us >= 1_000);
            assert_eq!(ran.request.as_ref(), logged);
        }
        let [set, set_range, incr] = [0, 1, 2].map(|i| ran[i].elapsed_us);
        assert!(set + set_range + incr <= took);
        if set_range > 10 * (set + incr) {
            break;
        }
        assert!(started.now().since_origin() < LONG, "{ran:?}");
    }
    // Somebody who only needs the values gets nothing to count.
    let done = run_transaction(&ctx, &[], 0, commands.to_vec(), None, false);
    let Transacted { replies, ran } = done.unwrap();
    assert_eq!((replies.len(), ran.len()), (3, 0));
}

/// Over the memory limit, a shard evicts before it lets something in that adds data. It does not wait for
/// the background task.
#[tokio::test(flavor = "current_thread")]
async fn a_transaction_makes_room_on_the_shards_it_writes_on() {
    use crate::coordinator::{build_inboxes, run_transaction};
    use crate::session::{Part, Session};
    let ctx = guardrail_ctx(0, 0);
    let (inbox, _queues) = build_inboxes(1);
    let home = ShardId { index: 0, total: 1 };
    let store = crate::coordinator::this_shards_store(&ctx);
    let fill = || {
        ctx.runtime.set_maxmemory(0);
        let set = |i: u32| rreq(&[b"SET", &i.to_be_bytes(), &[b'x'; 100]]);
        let sets: Vec<Request> = (0..400).map(set).collect();
        let done = run_transaction(&ctx, &[], 0, sets, None, false);
        assert_eq!(done.unwrap().replies.len(), 400);
        let used = store.borrow().used_memory();
        ctx.runtime.set_maxmemory(used / 2);
        used
    };
    let evicted = || shard_state().borrow().counters.snapshot().evicted_keys;
    let (get, set) = (rreq(&[b"GET", b"k"]), rreq(&[b"SET", b"k", b"v"]));

    // The policy is changed at the same time, and no command has told this shard yet.
    fill();
    ctx.runtime.set_policy_name("allkeys-lru");
    let run = |commands| {
        assert!(run_transaction(&ctx, &[], 0, commands, None, false).is_ok());
    };
    run(vec![get.clone(), get]);
    assert_eq!((store.borrow().len(), evicted()), (400, 0));
    let used = fill();
    run(vec![set.clone(), set.clone()]);
    let left = store.borrow().used_memory();
    // A new key may bring a table with it.
    assert!(left <= used / 2 + 3_000, "{left} of {used}");
    assert!(evicted() > 100, "{}", evicted());

    let before = evicted();
    for room in [0, 100] {
        let used = fill();
        let part = Part {
            room,
            ..Part::default()
        };
        let session = Session::open(&ctx, home, &inbox, [(0, part)].into()).await;
        assert!(session.is_ok());
        let left = store.borrow().used_memory();
        assert_eq!(left <= used / 2, room > 0, "{left} of {used}");
        assert_eq!(evicted() > before, room > 0);
    }
}

/// A live upgrade stands in the same line as the commands that wait for a transaction. A write that gets
/// its turn after it must not run: the new server would not have it, and the client would think so.
#[tokio::test(flavor = "current_thread")]
async fn a_write_whose_turn_comes_after_the_writes_have_stopped_does_not_run() {
    use crate::coordinator::{build_inboxes, run_on_owner};
    use crate::locks::{self, Access, LockSet};
    use ironcache_server::Value;
    let ctx = guardrail_ctx(0, 0);
    let (inbox, _queues) = build_inboxes(1);
    let home = ShardId { index: 0, total: 1 };
    let ask = |command: &[&[u8]]| {
        let (request, inbox, ctx) = (rreq(command), &inbox, &ctx);
        async move { run_on_owner(inbox, ctx, home, 0, &request, 0).await }
    };
    let loading = Value::error(ironcache_protocol::ErrorReply::loading());
    assert_eq!(ask(&[b"SET", b"k", b"early"]).await, Value::ok());
    let early = ask(&[b"GET", b"k"]).await;

    // Somebody has the key, the upgrade wants the whole shard, and then come a write and a read.
    let mut key = LockSet::default();
    key.add_key("k".into(), Access::Write);
    let transaction = locks::try_take(key).unwrap();
    let upgrade = async {
        let turn = locks::take(LockSet::whole(Access::Read)).await;
        set_shard_loading(true);
        drop(turn);
    };
    let (write, read) = (ask(&[b"SET", b"k", b"late"]), ask(&[b"GET", b"k"]));
    let end = async { drop(transaction) };
    let ((), write, read, ()) = tokio::join!(upgrade, write, read, end);
    assert_eq!((write, &read), (loading.clone(), &early));

    // It may also have been on its way for another reason. Nobody holds any locks now.
    assert_eq!(ask(&[b"SET", b"k", b"late"]).await, loading);
    assert_eq!(ask(&[b"GET", b"k"]).await, early);
    set_shard_loading(false);
    assert_eq!(ask(&[b"SET", b"k", b"late"]).await, Value::ok());
}

/// `CLIENT UNPAUSE` (case-insensitive, exactly 2 args) is the pause-recovery command the pause
/// stall must never hold; everything else (incl. other CLIENT subcommands and a malformed UNPAUSE
/// with extra args) is NOT exempt and is gated normally.
#[test]
fn client_unpause_is_recognized_for_the_pause_exemption() {
    assert!(request_is_client_unpause(&rreq(&[b"CLIENT", b"UNPAUSE"])));
    assert!(request_is_client_unpause(&rreq(&[b"client", b"unpause"])));
    assert!(request_is_client_unpause(&rreq(&[b"Client", b"UnPause"])));
    // NOT an exempt UNPAUSE: other subcommands, PAUSE itself, a bare CLIENT, or trailing args.
    assert!(!request_is_client_unpause(&rreq(&[
        b"CLIENT", b"PAUSE", b"100"
    ])));
    assert!(!request_is_client_unpause(&rreq(&[
        b"CLIENT", b"KILL", b"ID", b"1"
    ])));
    assert!(!request_is_client_unpause(&rreq(&[b"CLIENT"])));
    assert!(!request_is_client_unpause(&rreq(&[b"GET", b"UNPAUSE"])));
    assert!(!request_is_client_unpause(&rreq(&[
        b"CLIENT", b"UNPAUSE", b"extra"
    ])));
}

/// Find a short key whose `key_slot` is in `[lo, hi]` (the slot space is dense).
fn key_in_slot_range(lo: u16, hi: u16) -> String {
    for i in 0..100_000u32 {
        let k = format!("k{i}");
        let s = ironcache_protocol::key_slot(k.as_bytes());
        if s >= lo && s <= hi {
            return k;
        }
    }
    panic!("no key in [{lo}, {hi}]");
}

/// A client that may read from this copy, and one that may not because it is too old.
const YES: Option<&dyn Fn(u16) -> bool> = Some(&|_| true);
const NO: Option<&dyn Fn(u16) -> bool> = Some(&|_| false);

#[test]
fn redirect_owned_single_key_proceeds() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // owned by self (node A)
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    assert_eq!(
        cluster_redirect(&map, route, b"GET", &req, None, None, None),
        None,
        "an owned single-key command proceeds (no redirect)"
    );
}

// ----- WRITE-SIDE replication guardrail (ADR-0026, min-replicas-to-write) -----

/// What the guardrail says to these words.
fn guardrail(ctx: &ServerContext, words: &[&[u8]]) -> Option<String> {
    let error = write_guardrail(ctx, route::classify(words[0]), words[0], &rreq(words));
    error.map(|error| error.line())
}

#[test]
fn a_write_needs_enough_good_replicas() {
    let refused = Some("-NOREPLICAS Not enough good replicas to write.".to_owned());
    let set: &[&[u8]] = &[b"SET", b"k", b"v"];
    for (least, good, is_refused) in [
        (0, 0, false),
        (0, 5, false),
        (1, 0, true),
        (1, 1, false),
        (1, 2, false),
        (2, 1, true),
        (2, 2, false),
    ] {
        let expected = refused.clone().filter(|_| is_refused);
        assert_eq!(
            guardrail(&guardrail_ctx(least, good), set),
            expected,
            "{good} of {least}"
        );
    }

    let mut ctx = guardrail_ctx(1, 0);
    let writes: [&[&[u8]]; 3] = [set, &[b"FLUSHALL"], &[b"MSET", b"k", b"v", b"l", b"w"]];
    for words in writes {
        assert_eq!(guardrail(&ctx, words), refused, "{words:?}");
    }
    // None of these changes any data. The last one lacks its key.
    let others: [&[&[u8]]; 4] = [&[b"GET", b"k"], &[b"PING"], &[b"DBSIZE"], &[b"SET"]];
    for words in others {
        assert_eq!(guardrail(&ctx, words), None, "{words:?}");
    }
    // As in Redis, this setting switches it off, too.
    ctx.boot.min_replicas_max_lag = 0;
    assert_eq!(guardrail(&ctx, set), None);
    ctx.boot.min_replicas_max_lag = 10;
    // Without replication there is nobody to wait for.
    ctx.replication = None;
    assert_eq!(guardrail(&ctx, set), None);
}

/// The context of a node in a cluster with the slots of [`redirect_map`]. It wants to have `least` good replicas, and
/// has `good` of them.
fn guardrail_ctx(least: u32, good: usize) -> ServerContext {
    let replication = Arc::new(Replication::new(1, 1));
    let now = replication.now();
    let replicas: Vec<Link> = (0..good)
        .map(|i| {
            let link = replication.link_to_replica(&format!("replica {i}"), one_shard(), (0, 0));
            link.complete(0, now);
            link
        })
        .collect();
    replication.count_good_replicas(now, Duration::from_secs(10));
    drop(replicas);
    let mut ctx = crate::test_support::context_of(ironcache_config::Config {
        port: 7001,
        shards: 1,
        cluster_enabled: true,
        cluster_mode: ironcache_config::ClusterMode::Raft,
        min_replicas_to_write: least,
        min_replicas_max_lag: 10,
        ..ironcache_config::Config::default()
    });
    ctx.info.cluster_node_id = RID_A;
    ctx.cluster = Some(Arc::new(redirect_map()));
    ctx.replication = Some(replication);
    ctx
}

/// Both nodes have one.
fn one_shard() -> Pairing {
    Pairing::new(1, 1).unwrap()
}

/// #549: a FORCED save failure flips INFO `rdb_last_bgsave_status` to `err`. We point the data
/// dir under a regular FILE so `create_dir_all` fails, drive the REAL `do_save_all`, and assert
/// the shared persistence-stats cell (the SAME atomics INFO reads) flips to not-ok. The default
/// (pre-save) status is `ok`, matching Redis. The `err` rendering itself is covered by the observe
/// `# Persistence` render test.
#[test]
fn a_failed_save_flips_rdb_last_bgsave_status_to_err() {
    use std::sync::Arc;
    // A path that cannot be created: its parent is a regular file, so `create_dir_all` fails.
    let blocker = std::env::temp_dir().join(format!("ic-savefail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&blocker);
    let _ = std::fs::remove_file(&blocker);
    std::fs::write(&blocker, b"x").expect("write the blocking file");
    let broken_dir = blocker.join("nested");
    let persist = Arc::new(crate::persist::PersistState::in_dir(broken_dir));
    // Before any save the status is ok (Redis parity).
    assert!(persist.stats.last_bgsave_ok(), "default status is ok");
    // `ctx` is unused on the create-dir failure arm (it returns before the shard fan-out); an
    // empty inbox drives `n_shards == 0`.
    let ctx = guardrail_ctx(0, 0);
    let inbox = crate::coordinator::Inbox::from(Vec::new());
    let home = ShardId { index: 0, total: 0 };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let res = rt.block_on(crate::persist::do_save_all(
        &persist,
        &inbox,
        &ctx,
        home,
        0,
        1_700_000_000,
    ));
    assert!(res.is_err(), "the broken data dir fails the save: {res:?}");
    assert!(
        !persist.stats.last_bgsave_ok(),
        "a failed save flips rdb_last_bgsave_status to err"
    );
    let _ = std::fs::remove_file(&blocker);
}

/// A write that comes during a save may not be in it, so afterwards it still counts for the save policy.
/// Meanwhile `rdb_bgsave_in_progress` says that a save runs.
#[tokio::test]
async fn writes_during_a_save_are_unsaved_after_it() {
    use crate::coordinator::build_inboxes;
    use crate::persist::do_save_all;
    let dir = std::env::temp_dir().join(format!("ic-writes-during-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let persist = std::sync::Arc::new(crate::persist::PersistState::in_dir(dir.clone()));
    let ctx = guardrail_ctx(0, 0);
    // The only shard is on another thread, which the test plays.
    let (inbox, mut shards) = build_inboxes(1);
    let home = ShardId { index: 1, total: 2 };
    persist.note_write();
    persist.note_write();

    let guard = persist.try_begin_save().unwrap();
    let save = do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
    let shard = save_as_a_shard(&mut shards[0], &dir, || {
        assert!(persist.stats.save_in_progress());
        persist.note_write();
    });
    let (saved, ()) = tokio::join!(save, shard);
    saved.unwrap();
    drop(guard);
    assert!(!persist.stats.save_in_progress());
    assert_eq!(persist.last_save(), 1_700_000_000);
    assert_eq!(persist.dirty(), 1, "only the one during the save");
    std::fs::remove_dir_all(&dir).ok();
}

/// Do what the only shard has to do for a save in `dir`: write a file, here without keys. Before that, do `meanwhile`.
async fn save_as_a_shard(
    work: &mut tokio::sync::mpsc::Receiver<crate::coordinator::ShardWork>,
    dir: &std::path::Path,
    meanwhile: impl FnOnce(),
) {
    use crate::coordinator::{ShardReply, ShardWork};
    use crate::persist::{Frozen, SaveReply, encode_save_reply};
    let Some(ShardWork::Single { request, reply, .. }) = work.recv().await else {
        panic!("the shard has to save its keys");
    };
    meanwhile();
    // The last word of the request is the number of the save.
    let save_id = String::from_utf8_lossy(request.args.last().unwrap()).parse();
    let file = ironcache_persist::format::shard_file_name(0, save_id.unwrap());
    std::fs::write(dir.join(&file), b"").unwrap();
    let entry = ironcache_persist::ShardManifestEntry {
        shard: 0,
        file,
        keys: 0,
        crc: 0,
    };
    let _ = reply.send(ShardReply {
        value: encode_save_reply(&SaveReply::Base(entry), &Frozen::default()),
        deltas: ironcache_observe::CounterDeltas::default(),
    });
}

/// A replica that has begun to copy its primary has only a part of the data. The snapshot from before is worth more,
/// so it stays until there is everything.
#[tokio::test]
async fn a_replica_does_not_save_a_part_of_the_data() {
    use crate::coordinator::build_inboxes;
    use crate::persist::{PersistState, do_save_all};
    let dir = std::env::temp_dir().join(format!("ic-save-incomplete-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let persist = Arc::new(PersistState::in_dir(dir.clone()));
    let ctx = one_of_two(REPLICA);
    let link = link_to_primary(&ctx);
    link.begin();
    let (inbox, mut shards) = build_inboxes(1);
    let home = ShardId { index: 1, total: 2 };
    let save = || do_save_all(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
    let error = save().await.unwrap_err();
    assert!(error.contains("does not have everything"), "{error}");
    assert!(shards[0].try_recv().is_err(), "no shard has to write");
    for command in ["SAVE", "BGSAVE"] {
        let (request, mut out) = (rreq(&[command.as_bytes()]), Vec::new());
        let conn = test_conn();
        let word = command.as_bytes();
        handle_persist_command(
            &persist, &ctx, &conn, home, &inbox, word, &request, &mut out,
        )
        .await;
        let reply = String::from_utf8(out).unwrap();
        assert!(reply.starts_with("-LOADING "), "{command}: {reply}");
    }

    // It has everything, but begins again while the shards write.
    complete(&ctx, &link);
    let begin_again = || {
        link.begin();
        complete(&ctx, &link);
    };
    let shard = save_as_a_shard(&mut shards[0], &dir, begin_again);
    let (saved, ()) = tokio::join!(save(), shard);
    let error = saved.unwrap_err();
    assert!(error.contains("has begun to copy"), "{error}");
    assert_eq!(persist.last_save(), 0);

    let shard = save_as_a_shard(&mut shards[0], &dir, || {});
    let (saved, ()) = tokio::join!(save(), shard);
    saved.unwrap();
    assert_eq!(persist.last_save(), 1_700_000_000);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn redirect_foreign_single_key_is_moved() {
    let map = redirect_map();
    let key = key_in_slot_range(8192, 16383); // owned by node B
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let reply = cluster_redirect(&map, route, b"GET", &req, None, None, None)
        .expect("foreign key -> MOVED");
    // The MOVED carries the CLIENT-VISIBLE slot and node B's ADVERTISED host:port.
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

/// Nobody takes a key whose slot has no owner: neither the node that had it, nor one that has just started and does not
/// know anything about the cluster yet.
#[test]
fn a_key_in_a_slot_that_nobody_has_is_refused() {
    let before = redirect_map();
    let key = key_in_slot_range(0, 8191);
    before.clear_slot_owners(&[ironcache_protocol::key_slot(key.as_bytes())]);
    let started = ironcache_cluster::SlotMap::empty_self(RID_A, "10.0.0.1", 7001);
    let key = key.as_bytes();
    let commands: [&[&[u8]]; 3] = [&[b"GET", key], &[b"SET", key, b"v"], &[b"DEL", key, key]];
    let ping: &[&[u8]] = &[b"PING"];
    for map in [&before, &started] {
        let refusal = |words: &[&[u8]]| {
            let route = route::classify(words[0]);
            let error = cluster_redirect(map, route, words[0], &rreq(words), NO, None, None);
            error.map(|error| error.line())
        };
        for words in commands {
            let down = Some("-CLUSTERDOWN Hash slot not served");
            assert_eq!(refusal(words).as_deref(), down);
        }
        assert_eq!(refusal(ping), None);
    }
}

#[test]
fn redirect_cross_slot_multi_key_is_crossslot_regardless_of_ownership() {
    let map = redirect_map();
    // Two keys in DIFFERENT slots: CROSSSLOT, even though neither/both ownership matters.
    let lo = key_in_slot_range(0, 8191);
    let hi = key_in_slot_range(8192, 16383);
    let req = rreq(&[b"MGET", lo.as_bytes(), hi.as_bytes()]);
    let route = route::classify(b"MGET");
    let reply = cluster_redirect(&map, route, b"MGET", &req, None, None, None)
        .expect("cross-slot -> CROSSSLOT");
    assert_eq!(
        reply.line(),
        "-CROSSSLOT Keys in request don't hash to the same slot"
    );
    // Cross-slot precedence holds even when BOTH keys are in the FOREIGN half (so the
    // command would otherwise be MOVED): CROSSSLOT still wins.
    let h1 = key_in_slot_range(8192, 16383);
    // A second high-half key in a DIFFERENT slot than h1.
    let h2 = (0..100_000u32)
        .map(|i| format!("h{i}"))
        .find(|k| {
            let s = ironcache_protocol::key_slot(k.as_bytes());
            s >= 8192 && s != ironcache_protocol::key_slot(h1.as_bytes())
        })
        .expect("a second distinct high-half slot");
    let req2 = rreq(&[b"MGET", h1.as_bytes(), h2.as_bytes()]);
    let reply2 =
        cluster_redirect(&map, route, b"MGET", &req2, None, None, None).expect("still CROSSSLOT");
    assert_eq!(
        reply2.line(),
        "-CROSSSLOT Keys in request don't hash to the same slot",
        "CROSSSLOT takes precedence over MOVED even when all keys are foreign"
    );
}

#[test]
fn a_node_gives_up_exactly_its_own_slots() {
    // It has the lower half of them.
    let ctx = guardrail_ctx(0, 0);
    let expected = ironcache_raft::ConfigCmd::ReleaseSlots {
        node: RID_A.to_owned(),
        slots: (0..8192).collect(),
    };
    assert!(build_flushslots(&ctx).unwrap() == [expected]);
}

#[test]
fn redirect_colocated_multi_key_owned_proceeds() {
    let map = redirect_map();
    // Hash-tagged keys co-locate on ONE slot; pick a tag whose slot is owned by self.
    let tag = (0..100_000u32)
        .map(|i| format!("t{i}"))
        .find(|t| {
            let s = ironcache_protocol::key_slot(format!("{{{t}}}a").as_bytes());
            s <= 8191
        })
        .expect("a tag whose slot is owned by self");
    let k1 = format!("{{{tag}}}a");
    let k2 = format!("{{{tag}}}b");
    assert_eq!(
        ironcache_protocol::key_slot(k1.as_bytes()),
        ironcache_protocol::key_slot(k2.as_bytes()),
        "hash-tagged keys co-locate"
    );
    let req = rreq(&[b"MGET", k1.as_bytes(), k2.as_bytes()]);
    let route = route::classify(b"MGET");
    assert_eq!(
        cluster_redirect(&map, route, b"MGET", &req, None, None, None),
        None,
        "co-located + owned multi-key proceeds"
    );
}

#[test]
fn redirect_exempts_keyless_admin_and_whole_keyspace() {
    let map = redirect_map();
    // AlwaysHome (PING / CLUSTER / MULTI) and WholeKeyspace (KEYS / SCAN) never redirect,
    // even though a foreign-slot key would otherwise be MOVED.
    for cmd in [b"PING".as_slice(), b"CLUSTER", b"MULTI", b"KEYS", b"SCAN"] {
        let req = rreq(&[cmd, b"*"]);
        let route = route::classify(cmd);
        assert_eq!(
            cluster_redirect(&map, route, cmd, &req, None, None, None),
            None,
            "{} must be exempt from cluster redirect",
            String::from_utf8_lossy(cmd)
        );
    }
}

#[test]
fn redirect_malformed_keyed_command_falls_through() {
    let map = redirect_map();
    // A GET with NO key (arity-wrong) yields no slot: fall through so the handler emits
    // the proper error rather than a redirect.
    let req = rreq(&[b"GET"]);
    let route = route::classify(b"GET");
    assert_eq!(
        cluster_redirect(&map, route, b"GET", &req, None, None, None),
        None
    );
}

// ----- redirect_for_keys (the SHARED predicate WATCH uses directly over its key args) -----
//
// `cluster_redirect` reduces a `KeySpec` to this same iterator-based predicate, and the
// WATCH cluster guard calls it directly with `args[1..]`. These pin the predicate over a
// raw key sequence (the exact WATCH call shape) so WATCH and the data path provably share
// ONE rule.

#[test]
fn redirect_for_keys_owned_single_proceeds() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // owned by self
    assert_eq!(
        redirect_for_keys(&map, std::iter::once(key.as_bytes()), None, None, None),
        None,
        "a single owned key proceeds (this is the WATCH-of-owned-key +OK case)"
    );
}

#[test]
fn redirect_for_keys_foreign_single_is_moved() {
    let map = redirect_map();
    let key = key_in_slot_range(8192, 16383); // owned by node B
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    let reply = redirect_for_keys(&map, std::iter::once(key.as_bytes()), None, None, None)
        .expect("foreign key -> MOVED (the WATCH-of-foreign-key case)");
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

#[test]
fn redirect_for_keys_cross_slot_is_crossslot() {
    let map = redirect_map();
    let lo = key_in_slot_range(0, 8191);
    let hi = key_in_slot_range(8192, 16383);
    let keys = [lo.as_bytes(), hi.as_bytes()];
    let reply = redirect_for_keys(&map, keys.iter().copied(), None, None, None)
        .expect("two keys spanning slots -> CROSSSLOT (the WATCH-of-two-spanning-keys case)");
    assert_eq!(
        reply.line(),
        "-CROSSSLOT Keys in request don't hash to the same slot"
    );
}

#[test]
fn redirect_for_keys_empty_is_none() {
    let map = redirect_map();
    let empty: std::iter::Empty<&[u8]> = std::iter::empty();
    assert_eq!(
        redirect_for_keys(&map, empty, None, None, None),
        None,
        "no key -> None (defensive; a well-formed WATCH always has >=1 key)"
    );
}

// ----- HA-7d replica-read routing (REPLICA_READ.md #147) -----
//
// `self` = node A is a REPLICA of node B, which owns all slots. We assert: a READONLY read is served
// locally (None), a WRITE is MOVED to B even under READONLY, and a non-READONLY read is MOVED to B.

/// `redirect_map()`, but node B owns all slots, and `self` (node A) is a replica of it. Returns
/// `(map, key)`; the key belongs to B.
fn redirect_map_of_a_replica() -> (ironcache_cluster::SlotMap, String) {
    let map = redirect_map();
    let all: Vec<u16> = (0..ironcache_protocol::CLUSTER_SLOTS).collect();
    map.give_slots(&all, RID_B).unwrap();
    map.set_primary(RID_A, RID_B).unwrap();
    (map, key_in_slot_range(8192, 16383))
}

/// The replica of `ctx` has everything from its primary now.
fn complete(ctx: &ServerContext, link: &Link) {
    link.complete(7, ctx.replication.as_ref().unwrap().now());
}

/// What `CLUSTER FAILOVER` with these words says to the node of `ctx`.
async fn failover_error(ctx: &ServerContext, words: &[&'static str]) -> String {
    let words: Vec<_> = words.iter().map(|&word| bytes::Bytes::from(word)).collect();
    build_failover(ctx, &words).await.unwrap_err().line()
}

#[test]
fn nobody_takes_over_without_a_majority() {
    on_a_shard(one_of_two(REPLICA), |ctx| async move {
        let link = link_to_primary(&ctx);
        complete(&ctx, &link);
        for word in ["TAKEOVER", "takeover"] {
            let error = failover_error(&ctx, &[word]).await;
            assert!(error.contains("TAKEOVER is not supported"), "{error}");
        }
        for words in [&["NOW"][..], &["FORCE", "TAKEOVER"]] {
            assert_eq!(failover_error(&ctx, words).await, "-ERR syntax error");
        }
    });
}

/// A replica that lacks something does not take the place of its primary: that would be lost. And if it lacks nothing, only
/// the primary can see to it that this stays so. If that one is gone, somebody may want it all the same.
#[test]
fn a_replica_takes_over_with_its_primary_or_by_force() {
    // Nobody listens there.
    let port = ironcache_runtime::test_ports::port_for_node();
    on_a_shard(
        one_of_two_at("127.0.0.1", port, REPLICA),
        |ctx| async move {
            let map = ctx.cluster.as_ref().unwrap();
            let is_refused = async |why: &str| {
                let error = failover_error(&ctx, &[]).await;
                let begin = format!("-ERR CLUSTER FAILOVER refused: {why}");
                assert!(error.starts_with(&begin), "{error}");
                assert!(error.contains("CLUSTER FAILOVER FORCE"), "{error}");
                for word in ["FORCE", "force"] {
                    let word = bytes::Bytes::from(word);
                    let take_over = ironcache_raft::ConfigCmd::FailOver {
                        from: PRIMARY.to_owned(),
                        to: REPLICA.to_owned(),
                        run: map.run_of(PRIMARY),
                        on_its_own: None,
                    };
                    assert_eq!(build_failover(&ctx, &[word]).await.unwrap(), [take_over]);
                }
            };
            let is_new = "this replica is not in sync: it has had no connection with its primary yet, and only has what was \
                      here before.";
            is_refused(is_new).await;
            let link = link_to_primary(&ctx);
            let has_a_part =
                "this replica is not in sync: it has only got a part of what its primary has.";
            is_refused(has_a_part).await;
            complete(&ctx, &link);
            for run in [None, Some(5)] {
                if let Some(run) = run {
                    map.serves(PRIMARY, run, 5000).unwrap();
                }
                assert_eq!(map.run_of(PRIMARY), run);
                is_refused("the primary does not answer: ").await;
            }
            link.begin();
            is_refused(has_a_part).await;
            complete(&ctx, &link);
            drop(link);
            is_refused("this replica is not in sync: it last had everything 0 seconds ago.").await;
        },
    );
}

#[test]
fn a_primary_has_nobody_to_take_over_from() {
    on_a_shard(guardrail_ctx(0, 1), |primary| async move {
        let expected = "-ERR You should send CLUSTER FAILOVER to a replica";
        for words in [&[][..], &["FORCE"], &["TAKEOVER"]] {
            assert_eq!(failover_error(&primary, words).await, expected);
        }
    });
}

/// Whether slots are free is not up to the node that wants them: what it knows may be a moment old.
#[test]
fn a_node_gets_slots_that_were_given_away_a_moment_ago() {
    use ironcache_raft::{ConfigCmd, EntryPayload, NodeId};
    use ironcache_server::{ProposeOutcome, RaftHandle};

    on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        map.meet(ironcache_cluster::NodeEntry {
            id: "c".repeat(40).into(),
            host: "10.0.0.6".into(),
            port: 7006,
        });
        map.give_slots(&[5, 6, 7, 8], &"c".repeat(40)).unwrap();
        let its = Arc::clone(&map);
        ctx.raft = Some(RaftHandle::with_a_log(NodeId(1), map, move |log, what| {
            let EntryPayload::Config(ConfigCmd::AddSlots { slots, .. }) = &what else {
                return log.append(what);
            };
            match slots[..] {
                // The others have agreed on this before.
                [4, 5] => its.del_slots(&[5]).unwrap(),
                // Of this one, the node never hears that it is decided.
                [7] => return ProposeOutcome::Committed(u64::MAX),
                _ => {}
            }
            let is_lost = *slots == [9];
            let done = log.append(what);
            if is_lost {
                // Somebody takes it away again before the client has its reply.
                its.clear_slot_owners(&[9]);
            }
            done
        }));
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        // It has the first one already.
        assert_eq!(client.ask("CLUSTER ADDSLOTS 4 5").await, "+OK");
        let busy = "-ERR Slot 6 is already busy";
        assert_eq!(client.ask("CLUSTER ADDSLOTS 5 6").await, busy);
        let reply = client.ask("CLUSTER ADDSLOTS 7").await;
        let uncertain = "-CLUSTERDOWN The nodes have agreed on this command, but";
        assert!(reply.starts_with(uncertain), "{reply}");
        assert_eq!(client.ask("CLUSTER ADDSLOTS 9").await, "+OK");
        assert_eq!(ctx.cluster.as_ref().unwrap().owner_id(9), None);
    });
}

/// What a node says about an order to move slots depends on what the nodes have agreed on before.
#[test]
fn a_node_says_why_a_slot_does_not_move() {
    use ironcache_raft::{ConfigCmd, EntryPayload, NodeId};
    use ironcache_server::{ProposeOutcome, RaftHandle};

    on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        let its = Arc::clone(&map);
        let mut is_first = true;
        let (orders, heard) = std::sync::mpsc::channel();
        ctx.raft = Some(RaftHandle::with_a_log(NodeId(1), map, move |log, what| {
            orders.send(what.clone()).unwrap();
            if std::mem::take(&mut is_first) {
                // The others have agreed on this before, and this node has not heard of it yet.
                its.give_slots(&[0], REPLICA).unwrap();
            }
            let moves = |slot| match &what {
                EntryPayload::Config(ConfigCmd::MoveSlots { moves }) => moves[0].slots == [slot],
                _ => false,
            };
            if moves(9) {
                // Of this one, the node never hears that it is decided.
                return ProposeOutcome::Committed(u64::MAX);
            }
            let is_called_off = moves(4);
            let done = log.append(what);
            if is_called_off {
                its.keep_slots(&[4]);
            }
            done
        }));
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let map = ctx.cluster.as_ref().unwrap();
        let goes = |slot| map.destination_of(slot);
        // As far as this node knows when it is asked, that one is a replica.
        let to = |slot, node: &str| format!("CLUSTER SETSLOT {slot} MIGRATING {node}");
        assert_eq!(client.ask(&to(5, REPLICA)).await, "+OK");
        assert_eq!(client.ask(&to(5, REPLICA)).await, "+OK");
        assert_eq!(goes(5).as_deref(), Some(REPLICA));
        // It is no error if it is there already.
        assert_eq!(client.ask(&to(0, REPLICA)).await, "+OK");
        assert_eq!(goes(0), None);
        // Somebody calls it off before the client has its reply. All the same, it was about to move.
        assert_eq!(client.ask(&to(4, REPLICA)).await, "+OK");
        assert_eq!(goes(4), None);

        // The one that has it may be told the rest of it, too, if that is true.
        let from = |slot, node: &str| format!("CLUSTER SETSLOT {slot} IMPORTING {node}");
        assert_eq!(client.ask(&from(5, PRIMARY)).await, "+OK");
        let another = format!("-ERR Hash slot 5 does not belong to node {REPLICA}");
        assert_eq!(client.ask(&from(5, REPLICA)).await, another);
        assert_eq!(goes(5).as_deref(), Some(REPLICA));
        let own = "-ERR I'm already the owner of hash slot 6";
        assert_eq!(client.ask(&from(6, PRIMARY)).await, own);
        assert_eq!(goes(0), None);
        let introduces = |what| matches!(what, EntryPayload::Config(ConfigCmd::AddNode { id, .. }) if id == PRIMARY);
        assert!(!heard.try_iter().any(introduces));
        assert_eq!(client.ask(&from(0, REPLICA)).await, "+OK");
        assert_eq!(goes(0).as_deref(), Some(PRIMARY));
        // Maybe the others do not know this one yet.
        let orders: Vec<bool> = heard.try_iter().map(introduces).collect();
        assert_eq!(orders, [true, false]);

        for slot in [0, 5, 6] {
            let stays = format!("CLUSTER SETSLOT {slot} STABLE");
            assert_eq!(client.ask(&stays).await, "+OK");
            assert_eq!(goes(slot), None);
        }

        let nobodys = "-ERR Hash slot 8 belongs to no node";
        map.del_slots(&[8]).unwrap();
        assert_eq!(client.ask(&to(8, REPLICA)).await, nobodys);
        let unknown = "c".repeat(40);
        let expected = format!("-ERR Unknown node {unknown}");
        assert_eq!(client.ask(&to(5, &unknown)).await, expected);
        let all: Vec<u16> = (0..ironcache_protocol::CLUSTER_SLOTS).collect();
        map.give_slots(&all, PRIMARY).unwrap();
        map.set_primary(REPLICA, PRIMARY).unwrap();
        let refused = "-ERR Target node is not a master";
        assert_eq!(client.ask(&to(5, REPLICA)).await, refused);
        let reply = client.ask(&to(9, REPLICA)).await;
        let uncertain = "-CLUSTERDOWN The nodes have agreed on this command, but";
        assert!(reply.starts_with(uncertain), "{reply}");
    });
}

/// Whether another node is there, and whether somebody can copy it, is not up to what the one knows that is asked.
#[test]
fn a_node_copies_one_that_was_let_in_a_moment_ago() {
    use ironcache_raft::{ConfigCmd, EntryPayload, NodeId};
    use ironcache_server::RaftHandle;

    on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        let [new, newer, unknown] = ["c", "d", "e"].map(|digit| digit.repeat(40));
        ctx.raft = Some(RaftHandle::with_a_log(NodeId(1), Arc::clone(&map), {
            let (map, new) = (Arc::clone(&map), [new.clone(), newer.clone()]);
            move |log, what| {
                if let EntryPayload::Config(ConfigCmd::SetPrimary { node, primary }) = &what {
                    for id in new.iter().filter(|&id| [node, primary].contains(&id)) {
                        // The others have agreed on this before.
                        map.meet(ironcache_cluster::NodeEntry {
                            id: id.as_str().into(),
                            host: "10.0.0.6".into(),
                            port: 7006,
                        });
                    }
                }
                log.append(what)
            }
        }));
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let copy = |id: &str| format!("CLUSTER REPLICATE {id}");
        let is_unknown = format!("-ERR Unknown node {unknown}");
        let not_empty = "-ERR To set a master the node must be empty and without assigned slots.";

        // It has keys. That is the last thing that counts, as in Redis.
        assert_eq!(client.ask("SET a 1").await, "+OK");
        let all: Vec<u16> = (0..ironcache_protocol::CLUSTER_SLOTS).collect();
        map.give_slots(&all, REPLICA).unwrap();
        assert_eq!(client.ask(&copy(REPLICA)).await, not_empty);
        assert_eq!(client.ask(&copy(&unknown)).await, is_unknown);
        let myself = "-ERR Can't replicate myself";
        assert_eq!(client.ask(&copy(PRIMARY)).await, myself);
        assert_eq!(client.ask("FLUSHALL").await, "+OK");

        let is_there = |id: &str| map.find_node(|known| known == id).is_some();
        assert!(!is_there(&new), "nobody has said anything yet");
        assert_eq!(client.ask(&copy(&new)).await, "+OK");
        let primary_of = |id: &str| map.primary_of(id).map(String::from);
        assert_eq!(primary_of(PRIMARY), Some(new.clone()));
        assert_eq!(client.ask(&copy(&unknown)).await, is_unknown);
        assert_eq!(client.ask(&copy(REPLICA)).await, "+OK");
        assert_eq!(primary_of(PRIMARY).as_deref(), Some(REPLICA));

        // The other form is for any node: it copies the one that has these slots.
        assert!(!is_there(&newer));
        let of_a_slot = |id: &str| format!("CLUSTER REPLICATE {id} 5");
        assert_eq!(client.ask(&of_a_slot(&newer)).await, "+OK");
        assert_eq!(primary_of(&newer).as_deref(), Some(REPLICA));
        assert_eq!(client.ask(&of_a_slot(&unknown)).await, is_unknown);
        let no_primary = "-ERR I can only replicate a master, not a replica.";
        assert_eq!(client.ask(&copy(&newer)).await, no_primary);
    });
}

#[test]
fn many_slots_begin_to_move_with_one_command() {
    use ironcache_raft::{ConfigCmd, EntryPayload, NodeId, SlotMove};
    use ironcache_server::RaftHandle;

    on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        let new = "c".repeat(40);
        map.meet(ironcache_cluster::NodeEntry {
            id: new.as_str().into(),
            host: "10.0.0.6".into(),
            port: 7006,
        });
        let its: Vec<u16> = (8192..16384).collect();
        map.give_slots(&its, REPLICA).unwrap();
        let (orders, heard) = std::sync::mpsc::channel();
        ctx.raft = Some(RaftHandle::with_a_log(NodeId(1), map, move |log, what| {
            let order = match &what {
                EntryPayload::Config(ConfigCmd::MoveSlots { moves }) => {
                    let order =
                        |its: &SlotMove| (its.from.clone(), its.to.clone(), its.slots.len());
                    moves.iter().map(order).collect()
                }
                EntryPayload::Config(ConfigCmd::KeepSlots { slots }) => {
                    vec![(None, String::new(), slots.len())]
                }
                EntryPayload::Config(ConfigCmd::AddNode { id, .. }) => {
                    vec![(None, id.clone(), 0)]
                }
                other => panic!("nobody wants that: {other:?}"),
            };
            orders.send(order).unwrap();
            log.append(what)
        }));
        let map = ctx.cluster.as_ref().unwrap();
        let heard = || heard.try_iter().collect::<Vec<_>>();
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let nothing = "-ERR No migrations ongoing";
        assert_eq!(client.ask("CLUSTER CANCELSLOTMIGRATIONS").await, nothing);

        // They may come from several nodes, and go to several ones. One of these is there already.
        let command = format!(
            "CLUSTER MIGRATESLOTS SLOTSRANGE 0 99 8192 8192 NODE {REPLICA} SLOTSRANGE 100 299 9000 9001 NODE {new}"
        );
        assert_eq!(client.ask(&command).await, "+OK");
        let orders = [[(None, REPLICA.to_owned(), 101), (None, new.clone(), 202)]];
        assert_eq!(heard(), orders);
        assert!(map.are_going_to(&new, &[100, 299, 9000, 9001]));
        assert!(map.are_going_to(REPLICA, &[0, 99, 8192, 8999]));
        // Whoever is not sure whether that has worked sends it again.
        assert_eq!(client.ask(&command).await, "+OK");
        assert_eq!(heard(), orders);

        // Maybe the others do not know this one yet.
        let command = format!(
            "CLUSTER MIGRATESLOTS SLOTSRANGE 9000 9000 NODE {new} SLOTSRANGE 9002 9002 NODE {PRIMARY}"
        );
        assert_eq!(client.ask(&command).await, "+OK");
        let its = (None, PRIMARY.to_owned(), 1);
        let orders = [
            vec![(None, PRIMARY.to_owned(), 0)],
            vec![(None, new.clone(), 1), its],
        ];
        assert_eq!(heard(), orders);
        assert!(map.are_going_to(PRIMARY, &[9002]));
        map.keep_slots(&[9002]);

        // Only those that leave this node.
        assert_eq!(client.ask("CLUSTER CANCELSLOTMIGRATIONS").await, "+OK");
        assert_eq!(heard(), [[(None, String::new(), 300)]]);
        assert!(map.are_going_to(PRIMARY, &[0, 99, 100, 299]));
        assert!(map.are_going_to(&new, &[9000]));
        assert_eq!(client.ask("CLUSTER CANCELSLOTMIGRATIONS").await, nothing);

        // If one part of it is a mistake, nothing begins.
        let unknown = "d".repeat(40);
        let command = format!(
            "CLUSTER MIGRATESLOTS SLOTSRANGE 0 9 NODE {new} SLOTSRANGE 10 19 NODE {unknown}"
        );
        let why = format!("-ERR Unknown node {unknown}");
        assert_eq!(client.ask(&command).await, why);
        assert_eq!(heard(), [[(None, new.clone(), 10), (None, unknown, 10)]]);
        assert!(map.are_going_to(PRIMARY, &[0, 9]));
        let words = "CLUSTER MIGRATESLOTS SLOTSRANGE 0 9 TO x";
        assert_eq!(client.ask(words).await, "-ERR syntax error");

        // 8192 and 8190 slots stay for the time being, and 2 are on their way to the new node. The two can keep 5461 each.
        assert_eq!(client.ask("CLUSTER REBALANCE APPLY").await, "+OK");
        let (one, two) = (Some(PRIMARY.to_owned()), Some(REPLICA.to_owned()));
        let orders = [[(one, new.clone(), 2730), (two, new.clone(), 2729)]];
        assert_eq!(heard(), orders);
        // They are on their way, so there is nothing left to do.
        assert_eq!(client.ask("CLUSTER REBALANCE APPLY").await, "+OK");
        assert!(heard().is_empty());
    });
}

/// Until the nodes have agreed on a command, a slot can go to another node. Then it stays there.
#[test]
fn nobody_brings_back_what_has_just_moved() {
    use ironcache_raft::{ConfigCmd, EntryPayload, NodeId};
    use ironcache_server::RaftHandle;
    use std::sync::Mutex;

    const THIRD: &str = "0000000000000000000000000000000000000003";

    on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        map.meet(ironcache_cluster::NodeEntry {
            id: THIRD.into(),
            host: "10.0.0.9".into(),
            port: 7009,
        });
        // Whoever has a slot is no replica.
        map.give_slots(&[0], REPLICA).unwrap();
        // The slots that arrive at other nodes just before the next change.
        let arriving = Arc::new(Mutex::new(Vec::new()));
        let (nodes, before) = (Arc::clone(&map), Arc::clone(&arriving));
        ctx.raft = Some(RaftHandle::with_a_log(NodeId(1), map, move |log, what| {
            for (slots, node) in std::mem::take(&mut *before.lock().unwrap()) {
                nodes.give_slots(slots, node).unwrap();
            }
            match &what {
                EntryPayload::Config(
                    ConfigCmd::KeepSlots { .. } | ConfigCmd::ReleaseSlots { .. },
                ) => log.append(what),
                other => panic!("nobody wants that: {other:?}"),
            }
        }));
        let map = ctx.cluster.as_ref().unwrap();
        let begin = |slots: &[u16], to: &str| map.move_slots(&[(slots, None, to)]).unwrap();
        let arrive = |these: &[(&'static [u16], &'static str)]| {
            *arriving.lock().unwrap() = these.to_vec();
        };
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let too_late = "-ERR Too late for slots that have just moved:";

        // Nothing is wrong if a slot was not about to move, or if it still can stay.
        let stays = "CLUSTER SETSLOT 5 STABLE";
        assert_eq!(client.ask(stays).await, "+OK");
        begin(&[5, 6, 7, 9, 11], REPLICA);
        begin(&[8], THIRD);
        assert_eq!(client.ask(stays).await, "+OK");
        assert!(map.owns(5) && map.destination_of(5).is_none());
        begin(&[5], REPLICA);
        arrive(&[(&[5], REPLICA)]);
        assert_eq!(client.ask(stays).await, format!("{too_late} 5"));
        assert_eq!(client.ask(stays).await, "+OK", "it stays where it is now");

        let all_stay = "CLUSTER CANCELSLOTMIGRATIONS";
        arrive(&[(&[6, 7, 11], REPLICA), (&[8], THIRD)]);
        let expected = format!("{too_late} 6-8 11. The others stay where they are");
        assert_eq!(client.ask(all_stay).await, expected);
        assert!(map.are_going_to(REPLICA, &[5, 6, 7, 11]) && map.are_going_to(THIRD, &[8]));
        assert!(map.owns(9) && map.own_moves().is_empty());
        begin(&[9, 10], REPLICA);
        assert_eq!(client.ask(all_stay).await, "+OK");
        begin(&[9, 10], REPLICA);
        arrive(&[(&[9, 10], REPLICA)]);
        assert_eq!(client.ask(all_stay).await, format!("{too_late} 9-10"));

        arrive(&[(&[1], REPLICA)]);
        assert_eq!(client.ask("CLUSTER FLUSHSLOTS").await, "+OK");
        assert!(map.are_going_to(REPLICA, &[0, 1, 5, 6, 7, 9, 10, 11]));
        assert_eq!(map.slots_assigned(), 9, "nobody has the others any more");
    });
}

/// `CLUSTER SETSLOT <slot> NODE <id>` is over when the slot is there. It moves with its keys, so that can take a while.
#[test]
fn a_node_waits_until_a_slot_has_arrived() {
    use ironcache_raft::{ConfigCmd, EntryPayload, NodeId};
    use ironcache_server::RaftHandle;

    on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        map.give_slots(&[0], REPLICA).unwrap();
        map.del_slots(&[8, 9]).unwrap();
        let its = Arc::clone(&map);
        ctx.raft = Some(RaftHandle::with_a_log(NodeId(1), map, move |log, what| {
            match &what {
                EntryPayload::Config(ConfigCmd::MoveSlots { moves }) => {
                    assert_eq!(moves[0].from, None);
                }
                EntryPayload::Config(ConfigCmd::AddSlots { slots, .. }) => {
                    if *slots == [9] {
                        // Somebody was faster.
                        its.add_slots_to(PRIMARY, slots).unwrap();
                    }
                }
                other => panic!("nobody wants that: {other:?}"),
            }
            log.append(what)
        }));
        let map = ctx.cluster.as_ref().unwrap();
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let bring = |slot: u16| format!("CLUSTER SETSLOT {slot} NODE {REPLICA}");
        assert_eq!(client.ask(&bring(0)).await, "+OK", "it is there already");
        assert_eq!(client.ask(&bring(8)).await, "+OK", "nobody has had it");
        assert!(map.are_going_to(REPLICA, &[8]) && map.destination_of(8).is_none());
        let busy = "-ERR Slot 9 is already busy";
        assert_eq!(client.ask(&bring(9)).await, busy);

        client.send(&bring(5)).await;
        until(|| map.destination_of(5).is_some()).await;
        assert!(client.has_to_wait().await);
        map.give_slots(&[5], REPLICA).unwrap();
        assert_eq!(client.reply().await, "+OK");

        // Somebody calls it off.
        client.send(&bring(6)).await;
        until(|| map.destination_of(6).is_some()).await;
        map.keep_slots(&[6]);
        let reply = client.reply().await;
        let expected =
            format!("-CLUSTERDOWN Hash slot 6 is not on its way to node {REPLICA} any more");
        assert!(reply.starts_with(&expected), "{reply}");
        // This one does not arrive at all.
        let reply = client.ask(&bring(7)).await;
        let expected =
            format!("-CLUSTERDOWN Hash slot 7 is still on its way to node {REPLICA}, and");
        assert!(reply.starts_with(&expected), "{reply}");
        assert_eq!(map.destination_of(7).as_deref(), Some(REPLICA));
    });
}

/// Such a command waits for others, and nobody could get at the keys of the transaction until then.
#[test]
fn a_transaction_does_not_change_the_cluster() {
    let refused = "-ERR Command not allowed inside a transaction";
    let changes = [
        "MEET 10.0.0.9 7009",
        "FORGET x",
        "RECOVER",
        "ADDSLOTS 1",
        "ADDSLOTSRANGE 1 2",
        "DELSLOTS 1",
        "DELSLOTSRANGE 1 2",
        "FLUSHSLOTS",
        "SETSLOT 1 STABLE",
        "SET-CONFIG-EPOCH 1",
        "MIGRATESLOTS SLOTSRANGE 1 2 NODE x",
        "CANCELSLOTMIGRATIONS",
        "REPLICATE x",
        "FAILOVER",
        "rebalance apply",
    ];
    on_a_shard(one_of_two_with_raft(PRIMARY).0, move |ctx| async move {
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        for change in changes {
            assert_eq!(client.ask("MULTI").await, "+OK");
            let reply = client.ask(&format!("CLUSTER {change}")).await;
            assert_eq!(reply, refused, "{change}");
            let reply = client.ask("EXEC").await;
            assert!(reply.starts_with("-EXECABORT"), "{change}: {reply}");
        }
        // These answer at once.
        assert_eq!(client.ask("MULTI").await, "+OK");
        for command in ["MYID", "KEYSLOT a", "REBALANCE", "REBALANCE DRYRUN"] {
            let reply = client.ask(&format!("CLUSTER {command}")).await;
            assert_eq!(reply, "+QUEUED", "{command}");
        }
    });
    // Without Raft it only changes what this node believes.
    on_a_shard(one_of_two(PRIMARY), |ctx| async move {
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let change = format!("CLUSTER SETSLOT 1 NODE {REPLICA}");
        for (command, reply) in [("MULTI", "+OK"), (&change, "+QUEUED")] {
            assert_eq!(client.ask(command).await, reply);
        }
    });
}

/// Without Raft, `ASKING` lets a client get at a slot that is about to come. That is good for one command, whatever comes of
/// that, or for one transaction.
#[test]
fn asking_counts_for_the_next_command() {
    on_a_shard(one_of_two(REPLICA), |ctx| async move {
        let map = ctx.cluster.clone().unwrap();
        map.give_slots(&[0], REPLICA).unwrap();
        // The slot of `a`.
        map.set_importing(15495, PRIMARY).unwrap();
        let inbox = crate::coordinator::build_inboxes(1).0;
        let mut client = Client::connect(&ctx, &inbox).await;
        let moved = "-MOVED 15495 10.0.0.1:7001";
        let expected = [
            ("SET a 1", moved),
            ("ASKING", "+OK"),
            ("SET a 1", "+OK"),
            ("STRLEN a", moved),
            ("ASKING", "+OK"),
            ("STRLEN a", ":1"),
            // This one is refused, and that was it.
            ("ASKING", "+OK"),
            (
                "STRLEN",
                "-ERR wrong number of arguments for 'strlen' command",
            ),
            ("STRLEN a", moved),
            ("ASKING", "+OK"),
            ("MULTI", "+OK"),
            ("STRLEN a", "+QUEUED"),
            ("STRLEN a", "+QUEUED"),
            ("DISCARD", "+OK"),
            ("STRLEN a", moved),
            ("MULTI", "+OK"),
            ("STRLEN a", moved),
        ];
        for (command, reply) in expected {
            assert_eq!(client.ask(command).await, reply, "{command}");
        }
    });
}

#[test]
fn replica_serves_readonly_read_locally() {
    let (map, key) = redirect_map_of_a_replica();
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    // READONLY, and the copy is good enough: served locally.
    assert_eq!(
        cluster_redirect(&map, route, b"GET", &req, YES, None, None),
        None,
        "a READONLY GET for a replicated slot is served locally (no MOVED)"
    );
}

#[test]
fn a_replica_that_has_taken_over_serves_everything() {
    let (map, key) = redirect_map_of_a_replica();
    map.fail_over(RID_B, RID_A, None).unwrap();
    let commands: [&[&[u8]]; 2] = [&[b"GET", key.as_bytes()], &[b"SET", key.as_bytes(), b"v"]];
    for command in commands {
        let route = route::classify(command[0]);
        for may_read in [None, YES, NO] {
            let request = rreq(command);
            let error = cluster_redirect(&map, route, command[0], &request, may_read, None, None);
            assert_eq!(error, None);
        }
    }
}

#[test]
fn replica_read_past_the_lag_bound_moves_to_owner() {
    // HA-8 staleness bound (REPLICA_READ.md): a READONLY read for a slot this node replicates is
    // served LOCALLY only while the copy is good enough (`replication::may_read`). When it is not,
    // the SAME read returns MOVED to the OWNER -- a stale replica never serves a stale read.
    let (map, key) = redirect_map_of_a_replica();
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    // READONLY but NOT in sync: the replica is too stale to serve -> MOVED to the owner (B).
    let reply = cluster_redirect(&map, route, b"GET", &req, NO, None, None)
        .expect("a READONLY read past the lag bound MOVEDs to the owner");
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

#[test]
fn replica_moves_write_even_under_readonly() {
    let (map, key) = redirect_map_of_a_replica();
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    let req = rreq(&[b"SET", key.as_bytes(), b"v"]);
    let route = route::classify(b"SET");
    // SET is a write: MOVED to the OWNER (B) even on a READONLY connection.
    let reply = cluster_redirect(&map, route, b"SET", &req, YES, None, None)
        .expect("a write on a replica is MOVED to the owner even under READONLY");
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

#[test]
fn replica_moves_non_readonly_read() {
    let (map, key) = redirect_map_of_a_replica();
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    // A non-READONLY (default) connection gets MOVED to the owner for the strong read.
    let reply = cluster_redirect(&map, route, b"GET", &req, None, None, None)
        .expect("a non-READONLY read of a replicated-but-not-owned slot is MOVED to the owner");
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

// ----- HA-6 online slot migration: the ASK / ASKING / MOVED / TRYAGAIN decision table -----
//
// `self` = node A owns the low half [0,8191]; node B owns [8192,16383] advertised on
// 10.0.0.2:7002. These pin the migration redirect over every case in `migration_decision`,
// using an in-test `key_present` closure (the serve path supplies the real store resolver).

/// SOURCE side, MIGRATING slot, the key is ABSENT locally (migrated already) -> -ASK to dest.
#[test]
fn migrating_source_absent_key_is_ask_to_dest() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // A-owned (self is the source)
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_migrating(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    // The key is NOT present locally (migrated away / never existed).
    let key_present = |_k: &[u8]| false;
    let ctx = MigrationCtx {
        asking: false,
        key_present: &key_present,
    };
    let reply = cluster_redirect(&map, route, b"GET", &req, None, Some(&ctx), None)
        .expect("absent key on a migrating slot -> ASK");
    // ASK carries the client-visible slot and the DEST's advertised host:port (B = 10.0.0.2:7002).
    assert_eq!(reply.line(), format!("-ASK {slot} 10.0.0.2:7002"));
}

/// SOURCE side, MIGRATING slot, the key IS present locally (not migrated yet) -> serve (None).
#[test]
fn migrating_source_present_key_is_served() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191);
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_migrating(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let key_present = |_k: &[u8]| true; // present locally
    let ctx = MigrationCtx {
        asking: false,
        key_present: &key_present,
    };
    assert_eq!(
        cluster_redirect(&map, route, b"GET", &req, None, Some(&ctx), None),
        None,
        "a present key on a migrating slot is served locally"
    );
}

/// SOURCE side, MIGRATING slot, MULTI-KEY split (one present, one absent) -> -TRYAGAIN.
#[test]
fn migrating_source_mixed_multikey_is_tryagain() {
    let map = redirect_map();
    // Two co-located (hash-tagged) keys on an A-owned slot.
    let tag = (0..100_000u32)
        .map(|i| format!("t{i}"))
        .find(|t| ironcache_protocol::key_slot(format!("{{{t}}}a").as_bytes()) <= 8191)
        .expect("a self-owned tag");
    let k1 = format!("{{{tag}}}a");
    let k2 = format!("{{{tag}}}b");
    let slot = ironcache_protocol::key_slot(k1.as_bytes());
    map.set_migrating(slot, RID_B).expect("B is known");
    let req = rreq(&[b"MGET", k1.as_bytes(), k2.as_bytes()]);
    let route = route::classify(b"MGET");
    // k1 present, k2 absent -> split across the cutover.
    let k1_bytes = k1.clone();
    let key_present = move |k: &[u8]| k == k1_bytes.as_bytes();
    let ctx = MigrationCtx {
        asking: false,
        key_present: &key_present,
    };
    let reply = cluster_redirect(&map, route, b"MGET", &req, None, Some(&ctx), None)
        .expect("a split multi-key on a migrating slot -> TRYAGAIN");
    assert_eq!(
        reply.line(),
        "-TRYAGAIN Multiple keys request during rehashing of slot"
    );
}

/// DESTINATION side, IMPORTING slot, NO ASKING -> MOVED to the real owner (not served here).
#[test]
fn importing_dest_without_asking_is_moved_to_owner() {
    let map = redirect_map();
    // A B-owned slot that self (A) is IMPORTING (does not own yet).
    let key = key_in_slot_range(8192, 16383);
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_importing(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let key_present = |_k: &[u8]| false;
    let ctx = MigrationCtx {
        asking: false, // NO ASKING
        key_present: &key_present,
    };
    let reply = cluster_redirect(&map, route, b"GET", &req, None, Some(&ctx), None)
        .expect("an importing slot without ASKING -> MOVED to the owner");
    // MOVED to the OWNER (B = 10.0.0.2:7002), NOT served locally.
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

/// DESTINATION side, IMPORTING slot, ASKING set -> serve locally (None). The ASK second leg.
#[test]
fn importing_dest_with_asking_is_served() {
    let map = redirect_map();
    let key = key_in_slot_range(8192, 16383);
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_importing(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let key_present = |_k: &[u8]| false;
    let ctx = MigrationCtx {
        asking: true, // ASKING set
        key_present: &key_present,
    };
    assert_eq!(
        cluster_redirect(&map, route, b"GET", &req, None, Some(&ctx), None),
        None,
        "an importing slot WITH ASKING is served locally (the ASK second leg)"
    );
}

/// POST-FLIP: once ownership has flipped to B and the migration is cleared (the FLIP clears it
/// in lockstep), the old owner (self) serves plain MOVED, never ASK.
#[test]
fn post_flip_source_serves_moved_not_ask() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // was A-owned
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    // Migrate, then FLIP ownership to B (set_slot_node clears the migration in lockstep).
    map.set_migrating(slot, RID_B).expect("B is known");
    map.set_slot_node(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    // Even an ABSENT key now yields MOVED (not ASK): the slot is no longer migrating.
    let key_present = |_k: &[u8]| false;
    let ctx = MigrationCtx {
        asking: false,
        key_present: &key_present,
    };
    let reply = cluster_redirect(&map, route, b"GET", &req, None, Some(&ctx), None)
        .expect("post-FLIP the old owner serves MOVED");
    assert_eq!(
        reply.line(),
        format!("-MOVED {slot} 10.0.0.2:7002"),
        "after the FLIP the source serves MOVED to the new owner, never ASK"
    );
}

// ----- HA-6 MULTI-SHARD presence exactness: the `xshard_presence_keys` routing predicate -----
//
// It decides WHEN the migration ASK decision needs a CROSS-SHARD presence hop (vs the
// byte-identical local read). `home(index, total)` builds the accept shard's identity.

fn home(index: usize, total: usize) -> ShardId {
    ShardId { index, total }
}

/// SINGLE-SHARD short-circuit: `home.total == 1` always returns None (every key is home-owned),
/// so the resolver stays the pure local `contains_live` -- byte-identical to pre-fix. This is the
/// FIRST gate, checked before the slot map or the keys are even looked at.
#[test]
fn xshard_presence_single_shard_is_always_none() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // self-owned
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_migrating(slot, RID_B).expect("B is known"); // even a MIGRATING slot
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    assert_eq!(
        xshard_presence_keys(
            &map,
            route,
            b"GET",
            &req,
            home(0, 1),
            route::Layout::in_turn(1)
        ),
        None,
        "a single-shard node never needs a cross-shard presence hop"
    );
}

/// NON-MIGRATING slot: even on a multi-shard node, a slot that is NOT MIGRATING (or not owned)
/// never consults presence, so no hop is needed -> None (local resolver, byte-unchanged).
#[test]
fn xshard_presence_non_migrating_slot_is_none() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // self-owned, NOT migrating
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    // 8 shards: the key is almost surely not on the accept shard we pass, but the slot
    // is not migrating, so it does not matter.
    assert_eq!(
        xshard_presence_keys(
            &map,
            route,
            b"GET",
            &req,
            home(0, 8),
            route::Layout::in_turn(8)
        ),
        None,
        "a non-migrating slot never consults presence, so no hop"
    );
}

/// MIGRATING slot, key on a SIBLING shard: returns Some([(key, owner)]) so the caller hops to the
/// shard that has it for an EXACT presence read. This is the multi-shard case the fix targets.
#[test]
fn xshard_presence_migrating_sibling_key_returns_owner_hop() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191); // self-owned slot
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_migrating(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let (total, layout) = (8, route::Layout::in_turn(8));
    let owner = layout.shard_of(key.as_bytes());
    // Accept on a DIFFERENT shard than that one (a sibling): the local read would be wrong.
    let accept = (owner + 1) % total;
    let got = xshard_presence_keys(&map, route, b"GET", &req, home(accept, total), layout)
        .expect("a migrating-slot key on a sibling shard needs a presence hop");
    assert_eq!(
        got,
        vec![(key.as_bytes().to_vec(), owner)],
        "the hop goes to the shard that has the key"
    );
}

/// MIGRATING slot, key HOME-owned: returns None (the local read is exact, zero hop), even on a
/// multi-shard node -- the cross-shard branch is taken ONLY for a non-home key.
#[test]
fn xshard_presence_migrating_home_key_is_none() {
    let map = redirect_map();
    let key = key_in_slot_range(0, 8191);
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_migrating(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let (total, layout) = (8, route::Layout::in_turn(8));
    let owner = layout.shard_of(key.as_bytes());
    // Accept ON that shard: the key is home, so the local read is exact -> no hop.
    assert_eq!(
        xshard_presence_keys(&map, route, b"GET", &req, home(owner, total), layout),
        None,
        "a home-owned key uses the exact local read, no cross-shard hop"
    );
}

/// THE STATIC-PATH IDENTITY: with NO migration state on the map, the migration-aware redirect
/// (Some(ctx)) is BYTE-IDENTICAL to the static redirect (None) for every owned/foreign case --
/// the migration arms never fire when no slot is tagged, so the default path is unchanged.
#[test]
fn no_migration_state_is_byte_identical_to_static_redirect() {
    let map = redirect_map();
    let owned = key_in_slot_range(0, 8191);
    let foreign = key_in_slot_range(8192, 16383);
    // A present resolver + ASKING set that WOULD change a migrating/importing decision IF a slot
    // were tagged; with no tag, neither matters and both calls must agree.
    let key_present = |_k: &[u8]| true;
    let ctx_ask = MigrationCtx {
        asking: true,
        key_present: &key_present,
    };
    for (cmd, key) in [(b"GET".as_slice(), &owned), (b"GET".as_slice(), &foreign)] {
        let req = rreq(&[cmd, key.as_bytes()]);
        let route = route::classify(cmd);
        let with_mig = cluster_redirect(&map, route, cmd, &req, None, Some(&ctx_ask), None);
        let without_mig = cluster_redirect(&map, route, cmd, &req, None, None, None);
        assert_eq!(
            with_mig, without_mig,
            "no migration state -> Some(ctx) must equal None for key {key}"
        );
    }
}

// ----- HA-6 Finding 1: the one-shot ASKING is consumed EXACTLY ONCE PER COMMAND, before any
// early return -- so a flag set by `ASKING` can never LEAK past a pubsub / in_multi / WATCH
// early return into a later command (which would serve a key on a non-owner -> divergence). -----

/// A fresh connection for the consume-asking unit tests.
fn test_conn() -> ConnState {
    ConnState::new(
        1,
        ProtoVersion::Resp2,
        false,
        "10.0.0.9:5000".to_string(),
        "10.0.0.1:7001".to_string(),
    )
}

/// The rights of a client are looked at once more right before it is sent what others have published. They may have
/// changed while the connection waited for another shard.
#[test]
fn a_client_that_has_lost_a_channel_is_not_sent_what_comes_from_there() {
    use crate::pubsub::{Listener, ShardPubSub};
    let ctx = context_of(Config::default());
    let env = Rc::new(RefCell::new(SystemEnv::new()));
    let mut conn = test_conn();
    conn.sub_channels.insert("news".into());
    let client = Arc::clone(&conn.client);
    let listener = Listener::new(client, Arc::clone(&ctx.runtime), ShardCounters::default());
    let mut table = ShardPubSub::default();
    table.channels.add("news".into(), listener.clone());
    for (rights, may_have_it) in [(&b"&new*"[..], true), (b"&other", false)] {
        let mut out = Vec::new();
        let change = rreq(&[b"ACL", b"SETUSER", b"default", b"resetchannels", rights]);
        handle_acl_command(&ctx, &conn, &env, &change, &mut out);
        assert_eq!(out, b"+OK\r\n");
        out.clear();
        table.publish(b"news", b"x");
        let left = serve_wait::add_news(&ctx, &mut conn, &listener, 1, &mut out);
        assert_eq!(left, may_have_it.then_some(0));
        let message: &[u8] = b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$1\r\nx\r\n";
        assert_eq!(out, if may_have_it { message } else { b"" });
    }
}

/// `ASKING` itself sets the flag (in the router) and must NOT consume the flag it is about to
/// set: `consume_one_shot_asking` returns false for `ASKING` and leaves `conn.asking` untouched.
#[test]
fn consume_asking_does_not_clear_on_the_asking_command_itself() {
    let mut conn = test_conn();
    conn.asking = true; // a prior ASKING already set it; this command IS `ASKING`
    let was = consume_one_shot_asking(b"ASKING", &mut conn);
    assert!(!was, "ASKING does not report itself as a captured one-shot");
    assert!(
        conn.asking,
        "ASKING must NOT clear the flag it is about to (re)set"
    );
}

/// THE LEAK-CLOSED INVARIANT: after `ASKING`, the VERY NEXT command -- including an early-
/// returning one (a pubsub command like SUBSCRIBE, or a no-op) -- CONSUMES the flag. So a third
/// command can never see a stale `asking == true`. This is exactly the sequence the Finding 1
/// hole allowed: `ASKING; SUBSCRIBE ch; GET <importing-slot key>` previously left the flag set
/// for the GET because SUBSCRIBE returned early before the (old) consume site.
#[test]
fn consume_asking_clears_on_an_early_returning_command_no_leak() {
    let mut conn = test_conn();
    // ASKING set the flag (its own handler does conn.asking = true).
    conn.asking = true;
    // The NEXT command is SUBSCRIBE -- a pubsub command that EARLY-RETURNS in route_and_dispatch.
    // consume_one_shot_asking runs at the TOP, BEFORE that early return, so it consumes here.
    let captured = consume_one_shot_asking(b"SUBSCRIBE", &mut conn);
    assert!(captured, "the command right after ASKING captures asking");
    assert!(
        !conn.asking,
        "the one-shot is cleared even though SUBSCRIBE early-returns -> NO leak to the next cmd"
    );
    // The THIRD command (e.g. GET on an importing slot) now sees asking == false: it would be
    // MOVED to the owner, never wrongly served locally on this non-owner node.
    let next = consume_one_shot_asking(b"GET", &mut conn);
    assert!(
        !next,
        "a command two hops after ASKING must NOT see a leaked asking"
    );
}

/// A non-ASKING command with NO prior ASKING captures false and leaves the flag clear (the
/// overwhelmingly common path: a single bool read+write, no behavioral change).
#[test]
fn consume_asking_is_false_without_a_prior_asking() {
    let mut conn = test_conn();
    assert!(!conn.asking);
    let captured = consume_one_shot_asking(b"GET", &mut conn);
    assert!(!captured);
    assert!(!conn.asking, "still clear");
}

/// RESET still clears a pending ASKING (conn.rs reset() parity), so the consume helper and RESET
/// agree: neither lets a stale one-shot survive.
#[test]
fn reset_clears_a_pending_asking() {
    let mut conn = test_conn();
    conn.asking = true;
    conn.reset(false);
    assert!(!conn.asking, "RESET clears the one-shot ASKING");
}

// ----- HA-6 ASKING-IN-MULTI: the PRE-MULTI one-shot ASKING is carried into the transaction it
// opens (`conn.txn_asking`) so the in-MULTI QUEUE-TIME cluster redirect honors it, and it is
// cleared on EXEC / DISCARD / RESET so it can NEVER leak past the transaction. These pin the
// connection-state side of the fix (the router records `txn_asking` for the opening MULTI; the
// queue-time redirect in `route_in_multi` consults it). -----

/// The PRE-MULTI ASKING carried into a transaction is CLEARED when the transaction ends
/// (`clear_txn`, called by EXEC / DISCARD), so an `ASKING; MULTI; ...; EXEC` cannot leave a stale
/// `txn_asking` for a command issued AFTER the transaction. This is the leak-fix invariant
/// extended across the transaction boundary.
#[test]
fn txn_asking_is_cleared_when_the_transaction_ends() {
    let mut conn = test_conn();
    // The router records the pre-MULTI ASKING into txn_asking for the MULTI that opens the txn.
    conn.txn_asking = true;
    conn.enter_multi();
    assert!(
        conn.txn_asking,
        "enter_multi must NOT clobber the router-recorded pre-MULTI ASKING"
    );
    // EXEC / DISCARD clear the transaction (and with it txn_asking): no leak past the txn.
    conn.clear_txn();
    assert!(
        !conn.txn_asking,
        "clear_txn (EXEC/DISCARD) clears the transaction-scoped ASKING -> no leak past the txn"
    );
}

/// RESET inside a MULTI aborts the transaction AND clears the transaction-scoped ASKING, so a
/// RESET cannot carry a pre-MULTI ASKING forward (the same no-leak contract as the one-shot).
#[test]
fn reset_clears_the_transaction_scoped_asking() {
    let mut conn = test_conn();
    conn.txn_asking = true;
    conn.enter_multi();
    conn.reset(false);
    assert!(
        !conn.txn_asking,
        "RESET clears the transaction-scoped ASKING (no carry past the aborted txn)"
    );
    assert!(!conn.in_multi, "RESET also aborts the transaction");
}

/// THE IN-MULTI QUEUE-TIME DECISION the wiring fix enables: the SAME `cluster_redirect` predicate
/// `route_in_multi` now calls, over an IMPORTING slot, built with the transaction-scoped ASKING.
/// WITH asking -> served (None, the queued command runs on the importing destination at EXEC);
/// WITHOUT asking -> MOVED to the owner (the queued command would dirty the transaction). This is
/// exactly the non-MULTI importing behavior, now reachable from inside a transaction.
#[test]
fn in_multi_importing_slot_honors_transaction_scoped_asking() {
    let map = redirect_map();
    let key = key_in_slot_range(8192, 16383); // a B-owned slot self (A) is IMPORTING
    let slot = ironcache_protocol::key_slot(key.as_bytes());
    map.set_importing(slot, RID_B).expect("B is known");
    let req = rreq(&[b"GET", key.as_bytes()]);
    let route = route::classify(b"GET");
    let key_present = |_k: &[u8]| false;

    // txn_asking == true (the client did `ASKING; MULTI; GET k; ...`): the queued command is
    // SERVED on the importing destination (None -> proceed -> queue, run at EXEC).
    let mig_asking = MigrationCtx {
        asking: true,
        key_present: &key_present,
    };
    assert_eq!(
        cluster_redirect(&map, route, b"GET", &req, None, Some(&mig_asking), None),
        None,
        "an in-MULTI command on an IMPORTING slot WITH the transaction-scoped ASKING is served"
    );

    // txn_asking == false (a plain `MULTI; GET k; ...`, no preceding ASKING): MOVED to the owner,
    // which the in-MULTI path turns into a dirtied transaction -> EXECABORT, exactly as today.
    let mig_no_asking = MigrationCtx {
        asking: false,
        key_present: &key_present,
    };
    let reply = cluster_redirect(&map, route, b"GET", &req, None, Some(&mig_no_asking), None)
        .expect("an in-MULTI importing command WITHOUT ASKING is MOVED (dirties the txn)");
    assert_eq!(reply.line(), format!("-MOVED {slot} 10.0.0.2:7002"));
}

/// THE DEFAULT-PATH IDENTITY for the in-MULTI redirect: on a NON-migrating slot, the migration
/// context the in-MULTI path now passes (`Some(ctx)`, with the transaction-scoped ASKING) is
/// BYTE-IDENTICAL to the pre-fix `None`, for both an owned (proceed) and a foreign (MOVED) key --
/// so a transaction over non-migrating slots queues / redirects EXACTLY as before HA-6.
#[test]
fn in_multi_non_migrating_slot_is_byte_identical_to_pre_fix() {
    let map = redirect_map();
    let owned = key_in_slot_range(0, 8191);
    let foreign = key_in_slot_range(8192, 16383);
    // An ASKING + present resolver that WOULD matter on a migrating/importing slot; with no tag
    // neither is consulted, so the migration-aware call must equal the old `None` call.
    let key_present = |_k: &[u8]| true;
    let ctx_ask = MigrationCtx {
        asking: true,
        key_present: &key_present,
    };
    for key in [&owned, &foreign] {
        let req = rreq(&[b"GET", key.as_bytes()]);
        let route = route::classify(b"GET");
        let with_mig = cluster_redirect(&map, route, b"GET", &req, None, Some(&ctx_ask), None);
        let pre_fix = cluster_redirect(&map, route, b"GET", &req, None, None, None);
        assert_eq!(
            with_mig, pre_fix,
            "no migration state -> the in-MULTI Some(ctx) must equal the pre-fix None for {key}"
        );
    }
}

/// What a client is sent for `commands`, up to the reply to a `PING` that it sends afterwards. Or it is cut off before
/// that.
///
/// Its connection is on one of the two shards of a primary, which has the key `b`. The test itself is the other one, which
/// has the key `a`. When it gets a command, `happens` comes first, and its `answer` after that. Without one, the client
/// waits for an element of `b`. It gets one just before `happens`.
fn is_sent(
    commands: &'static str,
    happens: fn(&ServerContext, &ironcache_server::RaftHandle),
    answer: Option<Value>,
) -> String {
    let (mut ctx, raft) = one_of_two_with_raft(PRIMARY);
    ctx.shards = 2;
    raft.cut_off_for_test(false);
    let (tell, told) = std::sync::mpsc::channel();
    on_a_shard(ctx, move |ctx| async move {
        let (inbox, mut shards) = coordinator::build_inboxes(2);
        let mut other = shards.pop().unwrap();
        let home = ShardId { index: 0, total: 2 };
        let (mut client, serving) = connect_to(&ctx, &inbox, home).await;
        client.write_all(commands.as_bytes()).await.unwrap();

        if let Some(value) = answer {
            let Some(ShardWork::Single { reply, .. }) = other.recv().await else {
                panic!("there is one command for the other shard");
            };
            happens(&ctx, &raft);
            let deltas = CounterDeltas::default();
            reply.send(ShardReply { value, deltas }).unwrap();
        } else {
            until(|| shard_state().borrow().counters.snapshot().blocked_clients == 1).await;
            assert_eq!(run(&ctx, 0, "RPUSH b 1"), Some(true));
            coordinator::follow_up(&ctx, &inbox, 0, None);
            happens(&ctx, &raft);
        }
        // It may be gone already.
        let _ = client.write_all(b"PING\r\n").await;
        let (mut sent, end) = (Vec::new(), b"+PONG\r\n");
        while !sent.ends_with(end) {
            if client.read_buf(&mut sent).await.unwrap_or(0) == 0 {
                break;
            }
        }
        drop(client);
        serving.await.unwrap();
        tell.send(String::from_utf8(sent).unwrap()).unwrap();
    });
    told.recv().unwrap()
}

/// [`REPLICA`] has the place of [`PRIMARY`] now.
fn replace(ctx: &ServerContext) {
    let map = ctx.cluster.as_ref().unwrap();
    map.fail_over(PRIMARY, REPLICA, None).unwrap();
}

/// The node of `ctx` has handed over everything to the replica with this id.
fn hand_over(ctx: &ServerContext, to: &str) {
    let role = ctx.role_number().unwrap();
    ctx.replication.as_ref().unwrap().hand_over(role, to);
}

/// The same, but the others still have to agree. `decides` is what comes of it a moment later.
fn is_handing_over(
    ctx: &ServerContext,
    raft: &ironcache_server::RaftHandle,
    to: &str,
    decides: fn(&ServerContext),
) {
    hand_over(ctx, to);
    raft.cut_off_for_test(true);
    let (ctx, raft) = (ctx.clone(), raft.clone());
    spawn_local(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        decides(&ctx);
        raft.cut_off_for_test(false);
    });
}

/// If a machine stands still for a while, another node can have its place when it goes on, without the last writes.
#[test]
fn nobody_hears_of_a_write_that_may_be_lost_by_then() {
    let nothing = |_: &ServerContext, _: &ironcache_server::RaftHandle| {};
    let cut_off = |_: &ServerContext, raft: &ironcache_server::RaftHandle| {
        raft.cut_off_for_test(true);
    };
    let replaced = |ctx: &ServerContext, _: &ironcache_server::RaftHandle| replace(ctx);
    let (ok, nil) = (Some(Value::ok()), Some(Value::Null));
    let down = ironcache_server::ErrorReply::clusterdown("The cluster is down");
    let error = Some(Value::error(down));

    let writes = "SET b 1\r\nSET a 1\r\n";
    let all = "+OK\r\n+OK\r\n+PONG\r\n";
    assert_eq!(is_sent(writes, nothing, ok.clone()), all);
    let waits = "BLPOP b 0\r\n";
    let element = "*2\r\n$1\r\nb\r\n$1\r\n1\r\n+PONG\r\n";
    assert_eq!(is_sent(waits, nothing, None), element);
    // The other node has everything if this one has given it the place itself.
    let has_given_it = |ctx: &ServerContext, _: &ironcache_server::RaftHandle| {
        hand_over(ctx, REPLICA);
        replace(ctx);
    };
    let another_one_has_it = |ctx: &ServerContext, _: &ironcache_server::RaftHandle| {
        hand_over(ctx, "another");
        replace(ctx);
    };
    let does_not_hear_who_has_it = |ctx: &ServerContext, raft: &ironcache_server::RaftHandle| {
        hand_over(ctx, REPLICA);
        raft.cut_off_for_test(true);
    };
    assert_eq!(is_sent(writes, has_given_it, ok.clone()), all);
    for happens in [another_one_has_it, does_not_hear_who_has_it] {
        assert_eq!(is_sent(writes, happens, ok.clone()), "");
    }
    for happens in [cut_off, replaced] {
        for (commands, answer) in [
            (writes, &ok),
            ("GET b\r\nSET a 1\r\n", &ok),
            ("SET b 1\r\nGET a\r\n", &nil),
            ("SET b 1\r\nSET a 1\r\n", &error),
            ("MULTI\r\nSET b 1\r\nEXEC\r\nGET a\r\n", &nil),
            (waits, &None),
        ] {
            assert_eq!(is_sent(commands, happens, answer.clone()), "", "{commands}");
        }
        // It was right when it was read. And nobody takes an error for a write.
        let reads = is_sent("GET b\r\nGET a\r\n", happens, nil.clone());
        assert_eq!(reads, "$-1\r\n$-1\r\n+PONG\r\n");
        let refused = is_sent("GET b\r\nSET a 1\r\n", happens, error.clone());
        let expected = "$-1\r\n-CLUSTERDOWN The cluster is down\r\n+PONG\r\n";
        assert_eq!(refused, expected);
    }
}

/// If a node has had several roles since the client has last heard of something, the first of them counts. What it wrote
/// then may be gone, whatever it is now.
#[test]
fn the_first_write_counts_that_a_client_has_not_heard_of() {
    let mut conn = test_conn();
    for (wrote_as, reply, counts) in [
        (None, "$-1", None),
        (Some(4), "-ERR no", None),
        (Some(4), "+OK", Some(4)),
        (Some(6), "+OK", Some(4)),
        (None, "$-1", Some(4)),
        // It has run on another shard, and its reply had to wait.
        (Some(2), ":1", Some(2)),
    ] {
        note_write(&mut conn, wrote_as, reply.as_bytes());
        assert_eq!(conn.wrote_as, counts, "{wrote_as:?} {reply}");
    }
}

/// There is only something to wait for if it has handed over everything.
#[test]
fn a_node_knows_what_may_have_become_of_a_write() {
    let begins = || {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        raft.cut_off_for_test(false);
        let role = ctx.role_number().unwrap();
        assert_eq!(ctx.fate_of(role), Fate::Kept);
        (ctx, raft, role)
    };
    let (ctx, raft, role) = begins();
    raft.cut_off_for_test(true);
    assert_eq!(ctx.fate_of(role), Fate::MayBeLost);
    hand_over(&ctx, REPLICA);
    assert_eq!(ctx.fate_of(role), Fate::Undecided);
    replace(&ctx);
    // It has heard of that. But as long as it hears nothing else, it could be over again.
    assert_eq!(ctx.fate_of(role), Fate::Undecided);
    raft.cut_off_for_test(false);
    assert_eq!(ctx.fate_of(role), Fate::Kept);

    for successor in [None, Some("another")] {
        let (ctx, _, role) = begins();
        if let Some(successor) = successor {
            hand_over(&ctx, successor);
            assert_eq!(ctx.fate_of(role), Fate::Kept);
        }
        replace(&ctx);
        assert_eq!(ctx.fate_of(role), Fate::MayBeLost);
    }
}

/// If a node gives its place away itself, nothing is lost, and nobody has to notice.
#[test]
fn a_client_hears_of_a_write_as_soon_as_it_is_decided_who_has_it() {
    let writes = "SET b 1\r\nSET a 1\r\n";
    let all = "+OK\r\n+OK\r\n+PONG\r\n";
    let ok = || Some(Value::ok());
    let agree = |ctx: &ServerContext, raft: &ironcache_server::RaftHandle| {
        is_handing_over(ctx, raft, REPLICA, replace);
    };
    let nothing_has_come_of_it = |ctx: &ServerContext, raft: &ironcache_server::RaftHandle| {
        is_handing_over(ctx, raft, REPLICA, |ctx| {
            ctx.replication.as_ref().unwrap().keep_role();
        });
    };
    let prefer_another_one = |ctx: &ServerContext, raft: &ironcache_server::RaftHandle| {
        is_handing_over(ctx, raft, "another", replace);
    };
    assert_eq!(is_sent(writes, agree, ok()), all);
    assert_eq!(is_sent(writes, nothing_has_come_of_it, ok()), all);
    assert_eq!(is_sent(writes, prefer_another_one, ok()), "");
}

/// A primary that is about to stop gives its place to a replica first, and takes no writes after that. Its clients must
/// not wait until it does again, but go to the other node.
#[test]
fn a_node_that_takes_no_writes_first_says_who_has_the_keys() {
    let mut ctx = one_of_two(PRIMARY);
    ctx.boot.min_replicas_to_write = 1;
    on_a_shard(ctx, |ctx| async move {
        let (inbox, _shard) = coordinator::build_inboxes(1);
        let replication = ctx.replication.as_ref().unwrap();
        let count = || replication.count_good_replicas(replication.now(), Duration::from_secs(10));
        let link = replication.link_to_replica(REPLICA, one_shard(), (0, 0));
        link.complete(0, replication.now());
        count();
        let mut clients = Vec::new();
        for _ in 0..3 {
            clients.push(Client::connect(&ctx, &inbox).await);
        }
        let [client, early, late] = &mut clients[..] else {
            unreachable!()
        };
        assert_eq!(client.ask("SET a 1").await, "+OK");
        for client in [&mut *early, &mut *late] {
            assert_eq!(client.ask("MULTI").await, "+OK");
            assert_eq!(client.ask("SET a 2").await, "+QUEUED");
        }
        drop(link);
        count();
        assert_eq!(
            client.ask("SET a 2").await,
            ErrorReply::no_replicas().line()
        );

        // This is a better reason than that there are too few replicas.
        set_shard_loading(true);
        let loading = ErrorReply::loading();
        for command in ["SET a 2", "DEL a", "BLPOP a 0", "FLUSHALL"] {
            assert_eq!(client.ask(command).await, loading.line(), "{command}");
        }
        assert_eq!(client.ask("EXISTS a").await, ":1");
        let aborted = ErrorReply::exec_abort_because(&loading);
        assert_eq!(early.ask("EXEC").await, aborted.line());

        // And this is an even better one.
        replace(&ctx);
        let moved = ErrorReply::moved(15495, "10.0.0.5:7005").line();
        for command in ["SET a 2", "DEL a", "BLPOP a 0", "EXISTS a"] {
            assert_eq!(client.ask(command).await, moved, "{command}");
        }
        assert_eq!(client.ask("FLUSHALL").await, ErrorReply::read_only().line());
        assert_eq!(late.ask("EXEC").await, moved);
        // Neither is in a transaction any more.
        for client in [early, late] {
            assert_eq!(client.ask("PING").await, "+PONG");
        }
    });
}

/// Its slot may be at another node by now. A single command says so, and so does a transaction that has waited for a key.
#[test]
fn a_transaction_does_not_say_that_it_is_its_own_fault() {
    use crate::locks::{self, Access, LockSet};
    on_a_shard(one_of_two(PRIMARY), |ctx| async move {
        let (inbox, _shard) = coordinator::build_inboxes(1);
        let mut client = Client::connect(&ctx, &inbox).await;
        let key = bytes::Bytes::from_static(b"a");
        let held = locks::take(LockSet::of_keys([&key], Access::Write)).await;
        assert_eq!(client.ask("MULTI").await, "+OK");
        assert_eq!(client.ask("SET a 1").await, "+QUEUED");
        client.send("EXEC").await;
        assert!(client.has_to_wait().await);

        let replication = ctx.replication.as_ref().unwrap();
        replication.unsettle([15495].into_iter().collect());
        drop(held);
        let down = "-CLUSTERDOWN The cluster is down";
        assert_eq!(client.reply().await, down);
        assert_eq!(client.ask("SET a 1").await, down);
        assert_eq!(client.ask("SET b 1").await, "+OK");
        replication.settle();
        assert_eq!(client.ask("SET a 1").await, "+OK");
    });
}

/// A long reply goes out in parts, whenever the client has read something.
#[test]
fn nobody_hears_the_rest_of_it_either() {
    const LENGTH: usize = 30 << 20;
    type Happens = fn(&ServerContext, &ironcache_server::RaftHandle);
    let cut_off: Happens = |_, raft| raft.cut_off_for_test(true);
    let has_given_it: Happens = |ctx, raft| is_handing_over(ctx, raft, REPLICA, replace);
    let transaction = "MULTI\r\nGETDEL b\r\nEXEC\r\n";
    // What the client is sent before the value.
    let begin = "+OK\r\n+QUEUED\r\n*1\r\n";
    for (commands, begin, happens, is_all) in [
        ("GETDEL b\r\n", "", None, true),
        ("GETDEL b\r\n", "", Some(cut_off), false),
        ("GETDEL b\r\n", "", Some(has_given_it), true),
        ("GET b\r\n", "", Some(cut_off), true),
        (transaction, begin, Some(cut_off), false),
        (transaction, begin, Some(has_given_it), true),
    ] {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        raft.cut_off_for_test(false);
        on_a_shard(ctx, move |ctx| async move {
            let (inbox, _shard) = coordinator::build_inboxes(1);
            let long = "x".repeat(LENGTH);
            assert_eq!(run(&ctx, 0, &format!("SET b {long}")), Some(true));
            let home = ShardId { index: 0, total: 1 };
            let (mut client, serving) = connect_to(&ctx, &inbox, home).await;
            client.write_all(commands.as_bytes()).await.unwrap();
            let mut sent = vec![0; 10];
            client.read_exact(&mut sent).await.unwrap();
            if let Some(happens) = happens {
                happens(&ctx, &raft);
            }
            let all = format!("{begin}${LENGTH}\r\n{long}\r\n").into_bytes();
            while sent.len() < all.len() && client.read_buf(&mut sent).await.is_ok_and(|n| n > 0) {}
            assert!(all.starts_with(&sent));
            assert_eq!(sent.len() == all.len(), is_all, "{}", sent.len());
            drop(client);
            serving.await.unwrap();
        });
    }
}

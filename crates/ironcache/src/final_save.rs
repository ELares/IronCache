// SPDX-License-Identifier: MIT OR Apache-2.0
//! The save that a server with a `data_dir` makes before it ends (#139, SHUTDOWN.md), after a signal
//! as well as for the `SHUTDOWN` command.
//!
//! - Every write that a client got an answer for is in it: the shards refuse writes from before they
//!   take their snapshots until the end ([`FinalSave::refuse_writes`]).
//! - A write in several steps on several shards is in it as a whole or not at all, and so is a
//!   transaction: no new one begins once writes are refused, and the snapshots wait for those that have
//!   begun ([`Steps`]).
//! - After a signal, shard 0 makes the save, and it needs all the others for it. They stay until shard 0
//!   says that it is over ([`FinalSave::is_over`]). They cannot tell by themselves: shard 0 may be busy
//!   with a slow command, and their own part may take a while to write.
//! - If nothing has changed since the last save, that one is as good as another, and there is no new one
//!   ([`is_everything_saved`]).
//! - Running out of time ends the waiting, never the save itself. A save that is dropped halfway leaves
//!   threads behind that still write its files, while the next one already starts.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ironcache_config::Config;
use ironcache_env::{Clock as _, SystemEnv};
use ironcache_runtime::bootstrap::{DRAIN_GRACE, ShardId};
use ironcache_runtime::{Runtime as _, TokioRuntime};
use ironcache_server::dispatch::ServerContext;
use tokio::sync::oneshot;

use crate::coordinator::Inbox;
use crate::persist::{PersistState, do_save_all, is_everything_saved, wait_to_begin_save};
use crate::replication;

/// What the shards and the main thread have to know about the save before the end. One per node, in
/// its [`PersistState`].
#[derive(Debug, Default)]
pub struct FinalSave {
    /// How long the save may take, with the wait for one that is already running. `None`: any time.
    limit: Option<Duration>,
    /// Shard 0 is at it, or the main thread has found out that there is nothing to save. Only the first
    /// one gets to say what comes of it.
    begun: AtomicBool,
    /// What came of the save after a signal, once it is over.
    outcome: OnceLock<Result<(), String>>,
    /// How many there are who want writes to be refused.
    refusals: AtomicUsize,
    /// How many writes in several steps have begun ([`Steps`]).
    steps: AtomicUsize,
    /// How many there are who want a shard to refuse also what another one has passed on to it.
    closed: AtomicUsize,
    /// How many such saves wait for one that is already running, or for a live upgrade.
    waiting: AtomicUsize,
}

impl FinalSave {
    /// The state at boot.
    #[must_use]
    pub fn new(config: &Config) -> Self {
        FinalSave {
            limit: limit(config),
            ..Self::default()
        }
    }

    /// Whether the save after a signal is over, well or not, so that the shards may leave.
    #[must_use]
    pub fn is_over(&self) -> bool {
        self.outcome.get().is_some()
    }

    /// Whether the save after a signal is over and has worked.
    #[must_use]
    pub fn is_saved(&self) -> bool {
        matches!(self.outcome.get(), Some(Ok(())))
    }

    /// Refuse writes until the returned guard is dropped. The ones that have begun go on until
    /// [`Self::close`].
    fn refuse_writes(&self) -> Raised<'_> {
        Raised::new(&self.refusals)
    }

    /// Refuse also what a shard has already passed on to another, until the returned guard is dropped.
    ///
    /// A shard learns about the save from the same queue, so whatever comes behind that request sees the
    /// refusal, and whatever came before it is part of the snapshot. To be called when no [`Steps`] are
    /// left, or one of them could be cut in half.
    fn close(&self) -> Raised<'_> {
        Raised::new(&self.closed)
    }

    /// Whether writes are refused at the moment. Every command asks this.
    #[must_use]
    pub fn refuses_writes(&self) -> bool {
        self.refusals.load(Ordering::Relaxed) > 0
    }

    /// Whether a shard has to refuse the writes that others pass on to it.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed) > 0
    }

    /// Whether the server is about to end, and this save has to wait for its turn. A live upgrade gives way to
    /// it.
    #[must_use]
    pub fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::Relaxed) > 0
    }

    /// Wait until all the writes in several steps are done that began before writes were refused.
    async fn steps_are_done(&self) {
        let rt = TokioRuntime::new();
        while self.steps.load(Ordering::SeqCst) > 0 {
            rt.timer(Duration::from_millis(1)).await;
        }
    }
}

/// Counts as one in one of the counters of [`FinalSave`] as long as it exists.
#[derive(Debug)]
struct Raised<'a>(&'a AtomicUsize);

impl<'a> Raised<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Raised(counter)
    }
}

impl Drop for Raised<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A write that is done in several steps on several shards, like `LMOVE`, `MSET` or a transaction. The
/// save before the end does not take its snapshots before this is dropped, so none of the steps is
/// refused.
#[derive(Debug)]
pub struct Steps(Arc<PersistState>);

impl Steps {
    /// Begin such a write. `None`: writes are refused.
    #[must_use]
    pub fn begin(persist: &Arc<PersistState>) -> Option<Self> {
        persist.final_save.steps.fetch_add(1, Ordering::SeqCst);
        let steps = Steps(Arc::clone(persist));
        // Count first, then look. The save does it the other way round, so one of the two sees the other.
        (persist.final_save.refusals.load(Ordering::SeqCst) == 0).then_some(steps)
    }
}

impl Drop for Steps {
    fn drop(&mut self) {
        self.0.final_save.steps.fetch_sub(1, Ordering::SeqCst);
    }
}

fn limit(config: &Config) -> Option<Duration> {
    let secs = config.shutdown_save_timeout_secs;
    (secs > 0).then(|| Duration::from_secs(secs))
}

/// How long a stopping shard has to wait for its drain loop, which stays until the save is over.
#[must_use]
pub fn drain_task_grace(config: &Config) -> Duration {
    if config.data_dir.is_none() {
        return DRAIN_GRACE;
    }
    limit(config).map_or(Duration::MAX, |limit| limit.saturating_add(DRAIN_GRACE))
}

/// How often the main thread looks whether the save is over. A write that was let through just before
/// writes were refused is done after this time.
const POLL: Duration = Duration::from_millis(20);

/// Whether the disk has everything already, because the server is stopped while a shard still loads its
/// data, and nothing was written since. To be asked [`POLL`] after writes were refused.
fn nothing_to_save(persist: &PersistState) -> bool {
    persist.is_loading() && persist.dirty() == 0
}

/// Save everything because the process is about to end. Runs on the shard `home`; the drain loops of the
/// others have to be running.
///
/// After `Ok` the caller has to end the process: writes stay refused, and no other save can start.
///
/// # Errors
///
/// Why the data is not saved: the save failed, or it was not finished within
/// `shutdown_save_timeout_secs`. Writes are welcome again.
pub async fn save_before_exit(
    persist: &Arc<PersistState>,
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
    db: u32,
) -> Result<(), String> {
    let rt = TokioRuntime::new();
    let limit = persist.final_save.limit;
    let (mut done, outcome) = oneshot::channel();
    {
        let (persist, inbox, ctx) = (Arc::clone(persist), inbox.clone(), ctx.clone());
        rt.spawn_on_shard(async move {
            // A save that is already running has to finish first. It does not replace this one: it may
            // have started before the last writes.
            let wait = limit.unwrap_or(Duration::MAX);
            let waiting = Raised::new(&persist.final_save.waiting);
            let Some(latch) = wait_to_begin_save(&persist, wait).await else {
                return;
            };
            drop(waiting);
            if done.is_closed() {
                return;
            }
            let refused = persist.final_save.refuse_writes();
            tokio::select! {
                biased;
                () = persist.final_save.steps_are_done() => {}
                () = done.closed() => return,
            }
            let closed = persist.final_save.close();
            let now_secs = crate::serve::shard_env().borrow().now_unix_millis() / 1_000;
            let save = save_what_is_there(&persist, &inbox, &ctx, home, db, now_secs);
            let mut save = std::pin::pin!(save);
            let outcome = tokio::select! {
                biased;
                outcome = &mut save => outcome,
                () = done.closed() => {
                    // Out of time. Should the server stay up, this is a background save like any other.
                    drop((refused, closed));
                    let _ = save.await;
                    return;
                }
            };
            let saved = outcome.is_ok();
            if done.send(outcome).is_ok() && saved {
                std::mem::forget((latch, refused, closed));
            }
        });
    }
    let late = |limit: Duration| {
        let error = format!(
            "the save was not finished within {} s (shutdown_save_timeout_secs)",
            limit.as_secs()
        );
        // Should it be finished later after all, it counts as a good one again.
        persist.record_save_failed(&error);
        Err(error)
    };
    let Some(limit) = limit else {
        return outcome
            .await
            .unwrap_or_else(|_| Err("the save was cut off".to_owned()));
    };
    tokio::select! {
        biased;
        // No answer: the time went by with waiting for the other save.
        outcome = outcome => outcome.unwrap_or_else(|_| late(limit)),
        () = rt.timer(limit) => late(limit),
    }
}

/// Save everything, if the last snapshot does not have it already. A replica that has only a part of what its primary has
/// does not save either: the last snapshot is the best that there is.
async fn save_what_is_there(
    persist: &Arc<PersistState>,
    inbox: &Inbox,
    ctx: &ServerContext,
    home: ShardId,
    db: u32,
    now_secs: u64,
) -> Result<(), String> {
    if !replication::is_incomplete(ctx) {
        if is_everything_saved(persist, inbox, ctx, home).await {
            tracing::info!(
                "ironcache: nothing has changed since the last save, so there is nothing to save"
            );
            // If the answer took too long, it counts as a save that has failed by now ([`save_before_exit`]).
            persist.stats.set_last_bgsave_ok(true);
            return Ok(());
        }
        let saved = do_save_all(persist, inbox, ctx, home, db, now_secs).await;
        // It may have begun with that just now.
        if saved.is_ok() || !replication::is_incomplete(ctx) {
            return saved;
        }
    }
    tracing::warn!(
        "ironcache: this replica does not have everything from its primary yet, so it does not save anything; the \
         last snapshot stays as it is"
    );
    Ok(())
}

/// Shard 0's duty to say what came of the save after a signal. The other shards and the main thread wait
/// for that, so they also have to hear about it when shard 0 leaves early.
#[derive(Debug)]
pub struct ShardZero(Arc<PersistState>);

impl ShardZero {
    /// For the drain loop of shard 0, before it does anything else.
    #[must_use]
    pub fn new(persist: Arc<PersistState>) -> Self {
        ShardZero(persist)
    }

    /// The server stops: refuse writes for good, and save.
    pub fn start(&self, inbox: &Inbox, ctx: &ServerContext) {
        std::mem::forget(self.0.final_save.refuse_writes());
        if self.0.final_save.begun.swap(true, Ordering::SeqCst) {
            return;
        }
        let home = ShardId {
            index: 0,
            total: inbox.len(),
        };
        let (persist, inbox, ctx) = (Arc::clone(&self.0), inbox.clone(), ctx.clone());
        let rt = TokioRuntime::new();
        rt.spawn_on_shard(async move {
            rt.timer(POLL).await;
            let outcome = if nothing_to_save(&persist) {
                Ok(())
            } else {
                save_before_exit(&persist, &inbox, &ctx, home, 0).await
            };
            let _ = persist.final_save.outcome.set(outcome);
        });
    }
}

impl Drop for ShardZero {
    fn drop(&mut self) {
        // This changes nothing if the save is over.
        let gone = Err("shard 0, which makes the save, is not running".to_owned());
        let _ = self.0.final_save.outcome.set(gone);
    }
}

/// Wait, on the main thread, for the save that shard 0 makes after a signal.
///
/// # Errors
///
/// Why the data is not saved.
pub fn wait(persist: &PersistState) -> Result<(), String> {
    // Shard 0 looks after the limit itself, unless it is stuck in a slow command.
    const MARGIN: Duration = Duration::from_secs(2);

    let save = &persist.final_save;
    std::mem::forget(save.refuse_writes());
    std::thread::sleep(POLL);
    // Shard 0 does not look at the stop flag before it has loaded its data.
    if nothing_to_save(persist) && !save.begun.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    let clock = SystemEnv::new();
    let start = clock.now();
    loop {
        if let Some(outcome) = save.outcome.get() {
            return outcome.clone();
        }
        if let Some(limit) = save.limit {
            if clock.now().saturating_duration_since(start) > limit.saturating_add(MARGIN) {
                return Err(format!(
                    "shard 0 was too busy to save within {} s (shutdown_save_timeout_secs)",
                    limit.as_secs()
                ));
            }
        }
        std::thread::sleep(POLL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The state of a node with one shard, which has loaded its data.
    fn persist(shutdown_save_timeout_secs: u64) -> Arc<PersistState> {
        let config = Config {
            data_dir: Some(std::env::temp_dir().join("ic-final-save-unit")),
            shards: 1,
            shutdown_save_timeout_secs,
            ..Config::default()
        };
        let persist = PersistState::from_config(&config).unwrap();
        persist.shards_pending_load.store(0, Ordering::SeqCst);
        persist
    }

    #[test]
    fn writes_are_refused_until_nobody_wants_that_any_more() {
        let save = FinalSave::default();
        assert!(!save.refuses_writes());
        let one = save.refuse_writes();
        let two = save.refuse_writes();
        drop(one);
        assert!(save.refuses_writes());
        drop(two);
        assert!(!save.refuses_writes());
    }

    /// A replica that has only a part of the data can stop. But it leaves the last snapshot alone.
    #[tokio::test]
    async fn a_replica_that_does_not_have_everything_stops_without_a_new_snapshot() {
        use crate::test_support::{REPLICA, link_to_primary, one_of_two};
        let ctx = one_of_two(REPLICA);
        let link = link_to_primary(&ctx);
        link.begin();
        let persist = persist(1);
        let (inbox, mut shards) = crate::coordinator::build_inboxes(1);
        let home = ShardId { index: 1, total: 2 };
        let saved = save_what_is_there(&persist, &inbox, &ctx, home, 0, 1_700_000_000);
        assert_eq!(saved.await, Ok(()));
        assert!(shards[0].try_recv().is_err(), "no shard has to write");
        assert_eq!(persist.last_save(), 0);
    }

    #[test]
    fn a_stopping_shard_waits_for_as_long_as_the_save_may_take() {
        let mut config = Config::default();
        assert_eq!(drain_task_grace(&config), DRAIN_GRACE);
        config.data_dir = Some("/data".into());
        config.shutdown_save_timeout_secs = 30;
        assert_eq!(
            drain_task_grace(&config),
            Duration::from_secs(30) + DRAIN_GRACE
        );
        config.shutdown_save_timeout_secs = 0;
        assert_eq!(drain_task_grace(&config), Duration::MAX);
    }

    #[test]
    fn if_shard_0_is_gone_nothing_is_saved() {
        // Without a limit: if nobody told the main thread, it would wait forever.
        let persist = persist(0);
        drop(ShardZero::new(Arc::clone(&persist)));
        assert!(persist.final_save.is_over());
        assert!(!persist.final_save.is_saved());
        wait(&persist).unwrap_err();
    }

    #[test]
    fn a_shard_0_that_does_not_get_to_the_save_does_not_hold_up_the_stop() {
        let persist = persist(1);
        let shard_0 = ShardZero::new(Arc::clone(&persist));
        let (over, stopped) = std::sync::mpsc::channel();
        std::thread::spawn(move || over.send(wait(&persist)));
        let outcome = stopped.recv_timeout(Duration::from_secs(20));
        outcome.expect("still waiting").unwrap_err();
        drop(shard_0);
    }

    #[test]
    fn writes_in_several_steps_begin_only_before_the_refusal_and_are_waited_for() {
        let persist = persist(1);
        let save = &persist.final_save;
        let steps = Steps::begin(&persist).unwrap();
        let refused = save.refuse_writes();
        assert!(Steps::begin(&persist).is_none());
        assert!(!save.is_closed(), "the steps that have begun go on");
        assert_eq!(save.steps.load(Ordering::SeqCst), 1);
        drop(steps);
        assert_eq!(save.steps.load(Ordering::SeqCst), 0);
        drop(refused);
        assert!(Steps::begin(&persist).is_some());
    }

    #[test]
    fn a_stop_during_the_boot_has_nothing_to_save_unless_something_was_written() {
        for (written, saved) in [(false, true), (true, false)] {
            let persist = persist(0);
            persist.shards_pending_load.store(1, Ordering::SeqCst);
            if written {
                persist.note_write();
            }
            // Shard 0 does not get to save.
            let shard_0 = ShardZero::new(Arc::clone(&persist));
            let stopped = std::thread::scope(|scope| {
                let stopped = scope.spawn(|| wait(&persist).is_ok());
                std::thread::sleep(POLL * 5);
                drop(shard_0);
                stopped.join().unwrap()
            });
            assert_eq!(stopped, saved, "written: {written}");
        }
    }
}

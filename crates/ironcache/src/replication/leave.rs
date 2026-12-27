// SPDX-License-Identifier: MIT OR Apache-2.0
//! A primary that is about to stop gives its place to one of its replicas first.
//!
//! Otherwise nobody would have its slots until its replicas notice that it is gone. And if one of them takes its place
//! then, whatever has not got there in time is lost.
//!
//! What happens is the same as after a `CLUSTER FAILOVER` ([`super::hand_over`]), only that it is the primary here that
//! chooses the replica. It comes before everything else that belongs to a stop. So this node serves its clients as always
//! until then, and stops as a replica after that.
//!
//! Only a replica will do that has just said that it has a complete copy, and that it is not about to stop itself. If all
//! nodes of a cluster are stopped at the same time, all replicas say that they are, and nobody waits for anything. Then
//! the primary has everything in its last snapshot, and goes on with that when all are back.

use std::io;
use std::time::Duration;

use ironcache_cluster::{NodeEntry, SlotMap};
use ironcache_clusterbus::ClusterSecurity;
use ironcache_repl::status::Replication;
use ironcache_repl::wire::{Has, Question};
use ironcache_runtime::bootstrap::ShardId;
use ironcache_runtime::{Runtime as _, TokioRuntime};
use ironcache_server::dispatch::ServerContext;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

use super::comeback::ask;
use super::hand_over::{Ready, parts};
use super::{LOOK, SIGN_OF_LIFE, in_time};
use crate::coordinator::{Inbox, ShardWork};
use crate::raft_boot::build_cluster_security;

/// The main thread waits for so much longer than the shard that does it, in case that one is busy.
const MARGIN: Duration = Duration::from_secs(1);

/// How often this node asks whether the replica serves its clients already.
const SOON: Duration = Duration::from_millis(5);

/// This node was told to stop, and it is not going to change its mind. If it is a primary with replicas, one of them gets
/// its place now. This is for the main thread.
pub fn leave_for_good(ctx: &ServerContext, inbox: &Inbox) {
    if let Some(replication) = &ctx.replication {
        std::mem::forget(replication.leave());
    }
    let Some(limit) = limit(ctx) else { return };
    let Ok(runtime) = Builder::new_current_thread().enable_time().build() else {
        return;
    };
    let (done, is_done) = oneshot::channel();
    runtime.block_on(async {
        let asking = async {
            if inbox[0].send(ShardWork::Leave(done)).await.is_ok() {
                let _ = is_done.await;
            }
        };
        let _ = timeout(limit.saturating_add(MARGIN), asking).await;
    });
}

/// For how long this node has to try it. `None`: there is nothing to give to anybody, or it is not to try it.
fn limit(ctx: &ServerContext) -> Option<Duration> {
    let limit = Duration::from_secs(ctx.boot.shutdown_failover_timeout_secs);
    let (map, _, replication) = parts(ctx).ok()?;
    let is_copied = map.is_copied() && replication.has_all_heads();
    (is_copied && !limit.is_zero()).then_some(limit)
}

/// If this node, which is about to stop, is a primary with replicas, one of them gets its place, so that nothing is lost.
/// This runs on the shard `home`, and does not take longer than `shutdown_failover_timeout_secs`.
pub(crate) async fn give_place_away(ctx: &ServerContext, inbox: &Inbox, home: ShardId) {
    let Some(limit) = limit(ctx) else { return };
    tracing::info!(
        "ironcache: this node is about to stop, so one of its replicas is to have its place first"
    );
    let (done, is_done) = oneshot::channel();
    let (its_ctx, inbox) = (ctx.clone(), inbox.clone());
    TokioRuntime::new().spawn_on_shard(async move {
        let search = Search::new(&its_ctx, &inbox, home);
        search.run(done).await;
    });
    let _ = timeout(limit, is_done).await;
    if ctx.cluster.as_deref().is_some_and(SlotMap::is_copied) {
        tracing::warn!(
            "ironcache: this node stops without knowing that one of its replicas has its place. Nobody has its slots until \
             one does, or until it is back"
        );
    }
}

/// A primary looks for a replica that can have its place.
struct Search<'a> {
    ctx: &'a ServerContext,
    inbox: &'a Inbox,
    home: ShardId,
    /// Why it has not worked the last time.
    why: String,
}

impl<'a> Search<'a> {
    fn new(ctx: &'a ServerContext, inbox: &'a Inbox, home: ShardId) -> Self {
        Search {
            ctx,
            inbox,
            home,
            why: String::new(),
        }
    }

    /// Until a replica has the place of this node, or none of them can have it. It says so when it is `done`, and gives up
    /// when nobody waits for that any more.
    async fn run(mut self, mut done: oneshot::Sender<()>) {
        loop {
            let found = tokio::select! {
                biased;
                // The time is over, and nothing has happened yet.
                () = done.closed() => return,
                found = self.find() => found,
            };
            let Some((ready, replica)) = found else { break };
            // From here on it goes on until it is certain, however long that takes. Should the server not stop after all,
            // it has to know whether it still has its place.
            let Err(why) = ready.hand_over(replica.serves()).await else {
                break;
            };
            self.note(&replica.node, why);
            sleep(LOOK).await;
        }
        let _ = done.send(());
    }

    /// Wait until a replica has everything, and all clients are held up. `None`: this node is no primary with replicas any
    /// more, or none of them is there, or all of them are about to stop, too.
    async fn find(&mut self) -> Option<(Ready<'a>, Replica)> {
        let (map, _, replication) = parts(self.ctx).ok()?;
        let security = match build_cluster_security(&self.ctx.boot) {
            Ok(security) => security,
            Err(why) => {
                tracing::warn!(%why, "ironcache: this node can not ask its replicas");
                return None;
            }
        };
        while map.is_copied() {
            let mut is_any_left = false;
            for copy in replication.nearest_replicas() {
                let Some(node) = map.find_node(|id| id == copy.node()) else {
                    continue;
                };
                let replica = Replica {
                    node,
                    question: Question::CopyOf(map.me().id.into()),
                    security: security.clone(),
                };
                let why = match replica.says().await {
                    Ok(has) if has.is_leaving => continue,
                    Ok(Has { copy: None, .. }) => "it does not have everything yet".to_owned(),
                    Ok(_) => match self.wait_for(&replica, replication).await {
                        Ok(ready) => return Some((ready, replica)),
                        Err(why) => why,
                    },
                    Err(why) => why.to_string(),
                };
                is_any_left = true;
                self.note(&replica.node, why);
            }
            if !is_any_left {
                break;
            }
            sleep(LOOK).await;
        }
        None
    }

    /// Wait until `replica` has everything, or say why that does not work ([`Ready::for_replica`]).
    async fn wait_for(
        &self,
        replica: &Replica,
        replication: &Replication,
    ) -> Result<Ready<'a>, String> {
        let id = &*replica.node.id;
        let is_gone = async {
            while (replication.replicas().iter()).any(|copy| copy.node() == id) {
                sleep(LOOK).await;
            }
        };
        tokio::select! {
            biased;
            () = is_gone => Err("it is not connected any more".to_owned()),
            ready = Ready::for_replica(self.ctx, self.inbox, self.home, id) => ready,
        }
    }

    /// It has not worked with this replica.
    fn note(&mut self, replica: &NodeEntry, why: String) {
        if self.why != why {
            tracing::info!(
                replica = %replica.id,
                why,
                "ironcache: a replica can not have the place of this node yet"
            );
            self.why = why;
        }
    }
}

/// A replica of this node.
struct Replica {
    node: NodeEntry,
    /// How much it has of this node.
    question: Question,
    security: Option<ClusterSecurity>,
}

impl Replica {
    async fn says(&self) -> io::Result<Has> {
        let answer = ask(&self.node, &self.question, self.security.as_ref());
        in_time(SIGN_OF_LIFE, answer).await
    }

    /// Wait until it is no replica of this node any more, but serves its clients. Or until it says nothing.
    async fn serves(&self) {
        while self.says().await.is_ok_and(|has| has.copy.is_some()) {
            sleep(SOON).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::hand_over::tests::{Others, Pair, with_a_replica_of};
    use super::super::made_up::{OtherNode, listener};
    use super::super::source::say;
    use super::super::source::tests::Target;
    use super::*;
    use crate::test_shard::{LONG, until};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two_at};
    use ironcache_repl::status::Point;
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use tokio::task::{JoinHandle, spawn_local};

    /// What a replica says when somebody asks it how much it has.
    #[derive(Debug, Clone, Copy)]
    enum Says {
        /// Not a word.
        Silence,
        /// It does not have everything yet, or it is no replica any more.
        Nothing,
        Everything,
        /// It has everything, but it is about to stop.
        Goodbye,
    }

    /// What the test wants the replica to say, and how often somebody has asked.
    struct Answers {
        says: Cell<Says>,
        asked: Cell<usize>,
    }

    impl Answers {
        async fn give(&self, replica: OtherNode) {
            let mut unanswered = Vec::new();
            loop {
                let (mut stream, question) = replica.hears().await;
                assert_eq!(question, Question::CopyOf(PRIMARY.to_owned()));
                self.asked.set(self.asked.get() + 1);
                let (run, position) = (5, 1);
                let (is_complete, is_leaving) = match self.says.get() {
                    Says::Silence => {
                        unanswered.push(stream);
                        continue;
                    }
                    Says::Nothing => (false, false),
                    Says::Everything => (true, false),
                    Says::Goodbye => (true, true),
                };
                let copy = is_complete.then_some(Point { run, position });
                let has = Has { copy, is_leaving };
                // Whoever has asked may not want to know it any more.
                let _ = say(&mut stream, &has.to_bytes()).await;
            }
        }
    }

    /// Run `test` on the only shard of a primary. If it is about to stop, it has so many seconds to give its place to its
    /// replica, which says this about itself.
    fn within(
        seconds: u64,
        says: Says,
        others: Others,
        test: impl AsyncFnOnce(&mut Pair, &Answers) + Send + 'static,
    ) {
        let (listener, port) = listener();
        let mut ctx = one_of_two_at("127.0.0.1", port, PRIMARY);
        ctx.boot.shutdown_failover_timeout_secs = seconds;
        with_a_replica_of(ctx, others, async move |pair| {
            let answers = Rc::new(Answers {
                says: Cell::new(says),
                asked: Cell::new(0),
            });
            let its = Rc::clone(&answers);
            let replica = OtherNode::new(listener);
            spawn_local(async move { its.give(replica).await });
            test(pair, &answers).await;
        });
    }

    /// The primary is about to stop.
    fn stops(pair: &Pair) -> JoinHandle<()> {
        let (ctx, inbox) = (pair.ctx.clone(), pair.inbox.clone());
        let home = ShardId { index: 0, total: 1 };
        spawn_local(async move { give_place_away(&ctx, &inbox, home).await })
    }

    /// It does not try it any longer, although it still could. This is less than the time that a replica has to catch up.
    async fn is_over(stops: JoinHandle<()>) {
        let is_over = timeout(3 * SIGN_OF_LIFE, stops).await;
        is_over.expect("it still tries").unwrap();
    }

    /// How often it has told the others that the replica is to have the place.
    fn proposed(pair: &Pair) -> usize {
        pair.asked.load(Ordering::Relaxed)
    }

    #[test]
    fn a_replica_gets_the_place_before_the_primary_stops() {
        within(
            60,
            Says::Everything,
            Others::Agree,
            async |pair, answers| {
                let stops = pair.until_held_up_by(async |pair| stops(pair)).await;
                pair.client.send("SET a 3").await;
                assert_eq!(proposed(pair), 0);
                assert_eq!(pair.replica.changes().await, ["0 a"]);
                until(|| pair.map.is_replica()).await;
                assert_eq!(proposed(pair), 1);

                // The replica does not know it yet, so the clients still have to wait. But not for a whole second.
                assert!(pair.client.has_to_wait().await);
                assert!(!stops.is_finished());
                answers.says.set(Says::Nothing);
                let is_over = timeout(SIGN_OF_LIFE / 2, stops).await;
                is_over.expect("the clients still wait").unwrap();
                let reply = pair.client.reply().await;
                assert!(reply.starts_with("-MOVED 15495 127.0.0.1:"), "{reply}");
            },
        );
    }

    #[test]
    fn nobody_waits_for_replicas_that_stop_as_well() {
        within(60, Says::Goodbye, Others::Agree, async |pair, answers| {
            is_over(stops(pair)).await;
            assert_eq!(answers.asked.get(), 1);
            assert_eq!(proposed(pair), 0);
            pair.goes_on().await;
        });
    }

    #[test]
    fn nobody_waits_for_replicas_that_are_gone() {
        within(60, Says::Everything, Others::Agree, async |pair, _| {
            assert_eq!(pair.client.ask("SET a 1").await, "+OK");
            let stops = stops(pair);
            let replication = pair.ctx.replication.clone().unwrap();
            until(|| replication.is_waited_for(0, 0)).await;
            pair.replica = Target::new(&pair.ctx, 0, 1);
            is_over(stops).await;
            assert_eq!(proposed(pair), 0);
            pair.goes_on().await;
        });
    }

    #[test]
    fn a_replica_that_is_still_copying_gets_it_later() {
        within(60, Says::Nothing, Others::Agree, async |pair, answers| {
            let stops = stops(pair);
            until(|| answers.asked.get() == 3).await;
            pair.goes_on().await;
            assert_eq!(pair.replica.changes().await, ["0 a"]);
            assert_eq!(proposed(pair), 0);
            answers.says.set(Says::Everything);
            until(|| pair.map.is_replica()).await;
            answers.says.set(Says::Nothing);
            is_over(stops).await;
        });
    }

    #[test]
    fn a_replica_that_says_nothing_does_not_get_it() {
        within(3, Says::Silence, Others::Agree, async |pair, answers| {
            let stops = stops(pair);
            until(|| answers.asked.get() == 2).await;
            assert!(!stops.is_finished());
            // It has a connection, but that alone does not say much. Nobody has to wait for it.
            pair.goes_on().await;
            stops.await.unwrap();
            assert_eq!(proposed(pair), 0);
            pair.goes_on().await;
        });
    }

    #[test]
    fn the_clients_go_on_when_the_time_is_over() {
        within(3, Says::Everything, Others::Agree, async |pair, _| {
            let stops = pair.until_held_up_by(async |pair| stops(pair)).await;
            pair.client.send("SET a 3").await;
            assert!(pair.client.has_to_wait().await);
            stops.await.unwrap();
            let reply = timeout(SIGN_OF_LIFE, pair.client.reply()).await;
            assert_eq!(reply.expect("it still has to wait"), "+OK");
            pair.goes_on().await;
            assert_eq!(proposed(pair), 0);
        });
    }

    /// The server may stay up after all, for example because it can not save.
    #[test]
    fn it_becomes_certain_even_if_the_time_is_over() {
        within(
            1,
            Says::Everything,
            Others::Silent,
            async |pair, answers| {
                stops(pair).await.unwrap();
                assert!(proposed(pair) > 0);
                assert!(pair.ctx.is_cut_off());
                *pair.others.lock().unwrap() = Others::Agree;
                answers.says.set(Says::Nothing);
                until(|| !pair.ctx.is_cut_off()).await;
                assert!(pair.map.is_replica());
            },
        );
    }

    #[test]
    fn it_tries_again_if_nothing_has_come_of_it() {
        within(
            60,
            Says::Everything,
            Others::HaveChanged,
            async |pair, answers| {
                let stops = stops(pair);
                until(|| proposed(pair) == 2).await;
                *pair.others.lock().unwrap() = Others::Agree;
                until(|| pair.map.is_replica()).await;
                answers.says.set(Says::Nothing);
                is_over(stops).await;
            },
        );
    }

    #[test]
    fn it_only_tries_if_there_is_something_to_give() {
        for seconds in [0, 60] {
            within(
                seconds,
                Says::Everything,
                Others::Agree,
                async move |pair, answers| {
                    if seconds > 0 {
                        // It has not loaded its data yet.
                        let replication = pair.ctx.replication.clone();
                        pair.ctx.replication = Some(Arc::new(Replication::new(5, 1)));
                        assert_eq!(limit(&pair.ctx), None);
                        pair.ctx.replication = replication;
                        assert_eq!(limit(&pair.ctx), Some(LONG));
                        // Somebody else has its place already.
                        pair.map.fail_over(PRIMARY, REPLICA, Some(5)).unwrap();
                    }
                    assert_eq!(limit(&pair.ctx), None);
                    is_over(stops(pair)).await;
                    assert_eq!((answers.asked.get(), proposed(pair)), (0, 0));
                },
            );
        }
    }
}

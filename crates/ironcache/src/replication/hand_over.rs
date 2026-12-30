// SPDX-License-Identifier: MIT OR Apache-2.0
//! A replica takes the place of its primary, and nothing is lost (`CLUSTER FAILOVER`).
//!
//! The replica asks for it, but it is the primary that does it: only that one can hold up its clients.
//!
//! 1. It waits until the replica has everything up to now. So what is missing after that is not much.
//! 2. It holds up all writes. As soon as those that have begun are done, it has everything that there will be, and waits
//!    until the replica has that, too. Then it holds up all other commands as well. When they are done, it has the locks that
//!    keep everybody from writing. Should something have been written since it asked the replica, that one gets it now.
//! 3. It does nothing with its keys any more, and tells clients that keep copies of them to forget them. Then it has the
//!    nodes agree that the replica has its place now.
//! 4. When the replica knows that, it closes the connection. The primary, which is a replica now, lets its clients go on,
//!    and tells them where the slots are.
//!
//! Until the third step nothing has happened, and the primary goes on if something is wrong. After that, it may have been
//! replaced even if it does not hear of it. So it serves nobody until it knows what has become of it.

use std::io;
use std::pin::pin;
use std::time::Duration;

use ironcache_cluster::{Role, SlotMap};
use ironcache_observe::Hold;
use ironcache_protocol::ErrorReply;
use ironcache_raft::ConfigCmd;
use ironcache_repl::status::Replication;
use ironcache_repl::wire::{Objection, Preamble, Question};
use ironcache_runtime::SecureStream;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ProposeOutcome, RaftHandle, View};
use tokio::io::AsyncReadExt as _;
use tokio::time::{sleep, timeout};

use super::source::say;
use super::{LOOK, PATIENCE, SIGN_OF_LIFE, copies, dial, in_time, read_block};
use crate::coordinator::Inbox;
use crate::raft_boot::build_cluster_security;
use crate::serve::just_changed;
use crate::session::{Session, wait_for_all};

/// So long the clients of the primary may have to wait until the replica has everything. It is the same in Redis. And so
/// long it has time for that before they have to wait.
pub(super) const CATCH_UP: Duration = Duration::from_secs(5);

/// So long they may have to wait until the nodes have agreed. After that they hear that the cluster is down.
pub(crate) const AGREEMENT: Duration = Duration::from_secs(2);

/// The replica waits for so long until it has the place, or knows why not.
const LONGEST: Duration = Duration::from_secs(20);

const HAS_CHANGED: &str = "the cluster has changed in the meantime";

/// Why nobody has to wait for an agreement now.
pub(super) const NO_LEADER: &str = "nobody leads the cluster at the moment";

/// The replica `to` wants to have the place of this node, and waits at the other end of `stream`. This runs on the shard
/// `home`.
pub(super) async fn hand_over(
    ctx: &ServerContext,
    inbox: &Inbox,
    home: ShardId,
    to: &str,
    mut stream: SecureStream,
) -> io::Result<()> {
    let done = {
        // Nothing comes from there any more, so whatever this is about, it is the end of the connection.
        let mut hangs_up = pin!(async {
            let _ = stream.read_u8().await;
        });
        let ready = tokio::select! {
            biased;
            () = &mut hangs_up => {
                tracing::info!(replica = to, "ironcache: a replica does not want the place of this node any more");
                return Ok(());
            }
            ready = Ready::for_replica(ctx, inbox, home, to) => ready,
        };
        match ready {
            Ok(ready) => ready.hand_over(hangs_up).await,
            Err(why) => Err(why),
        }
    };
    let Err(why) = done else {
        return Ok(());
    };
    tracing::info!(
        replica = to,
        why,
        "ironcache: a replica does not get the place of this node"
    );
    in_time(PATIENCE, say(&mut stream, &Objection(why).to_bytes())).await
}

/// The replica `to` of this node has everything, and nobody can change anything until this is gone.
pub(super) struct Ready<'a> {
    ctx: &'a ServerContext,
    inbox: &'a Inbox,
    home: ShardId,
    to: String,
    /// What has begun can not write anything any more, and nothing else begins.
    hold: (Session, Hold<'a>),
    /// The number of the role in which this is so.
    role: u64,
}

impl<'a> Ready<'a> {
    /// Wait until the replica `to` of this node has nearly everything. Then hold up the clients, and wait until it has the
    /// rest. Or say why that is not possible.
    ///
    /// This and everything else here that says why is for the logs of both nodes.
    pub(super) async fn for_replica(
        ctx: &'a ServerContext,
        inbox: &'a Inbox,
        home: ShardId,
        to: &str,
    ) -> Result<Self, String> {
        // Maybe the others are just electing somebody.
        let (_, raft, _) = parts(ctx)?;
        raft.until(|now| now.leader_id.is_some()).await;
        // If it takes nothing at the moment, nobody has to wait for that.
        if !catches_up(ctx, to, CATCH_UP).await? {
            return Err(format!("the replica has not caught up within {CATCH_UP:?}"));
        }
        let hold = hold_writes(ctx, to)?;
        let ready = Self::while_nobody_writes(hold, ctx, inbox, home, to, CATCH_UP).await?;
        ready.map_err(|_| {
            format!("the replica still lacked something after {CATCH_UP:?} without new writes")
        })
    }

    /// Wait until the replica `to` of this node has everything. Nobody can write anything meanwhile, because of `hold`. If
    /// this takes longer than `limit`, the caller gets that back, and can go on with it. Or say why it is not possible.
    pub(super) async fn while_nobody_writes(
        hold: Hold<'a>,
        ctx: &'a ServerContext,
        inbox: &'a Inbox,
        home: ShardId,
        to: &str,
        limit: Duration,
    ) -> Result<Result<Self, Hold<'a>>, String> {
        let (map, _, replication) = parts(ctx)?;
        let role = map.role_number();
        check(ctx, to)?;
        let has_the_rest = async {
            drop(wait_for_all(ctx, home, inbox).await);
            has_everything(replication, to).await;
            // Those who only read would hear in a moment that the cluster is down.
            hold.hold_all();
            let nobody_writes = wait_for_all(ctx, home, inbox).await;
            // What was written since the replica was asked is written for good: those clients have been told so. But if it has
            // begun its copy again, nobody waits for that.
            if nobody_writes.is_ok() && is_complete(replication, to) {
                has_everything(replication, to).await;
            }
            nobody_writes
        };
        let Ok(nobody_writes) = timeout(limit, has_the_rest).await else {
            hold.hold_only_writes();
            return Ok(Err(hold));
        };
        check(ctx, to)?;
        let nobody_writes =
            nobody_writes.map_err(|_| "a shard of the primary has stopped already")?;
        Ok(Ok(Ready {
            ctx,
            inbox,
            home,
            to: to.to_owned(),
            hold: (nobody_writes, hold),
            role,
        }))
    }

    /// The replica gets the place of this node, unless the cluster is not the same any more. When `it_serves` its clients,
    /// those of this node go on.
    pub(super) async fn hand_over(self, it_serves: impl Future<Output = ()>) -> Result<(), String> {
        let Ready {
            ctx,
            inbox,
            home,
            to,
            hold,
            role,
        } = self;
        let (map, raft, replication) = parts(ctx)?;
        let me = map.me().id;
        let command = ConfigCmd::FailOver {
            run: map.run_of(&me),
            from: me.into(),
            to: to.clone(),
            on_its_own: None,
        };
        // From here on, this node may have been replaced at any moment, until it is certain that nothing has come of it.
        replication.hand_over(role, &to);
        if map.role_number() == role {
            copies::forget(ctx, home, inbox, None).await;
        }
        let mut is_certain = pin!(async {
            while map.role_number() == role {
                // If this is not decided, or if nobody says so, it may still happen. So it has to be decided.
                if let ProposeOutcome::Committed(index) = raft.propose(command.clone()).await {
                    if raft.applied(index).await {
                        return;
                    }
                }
                sleep(LOOK).await;
            }
        });
        let mut hold = Some(hold);
        if timeout(AGREEMENT, &mut is_certain).await.is_err() {
            tracing::warn!(
                replica = to,
                "ironcache: a replica was to have the place of this node, but the others do not say whether they agree. \
                 Until they do, this node refuses all commands about its keys"
            );
            hold = None;
            is_certain.await;
        }
        if map.my_primary().is_none_or(|its| *its.id != *to) {
            replication.keep_role();
            return Err(HAS_CHANGED.to_owned());
        }
        // If the clients went to the replica before it knows, it would send them back.
        let _ = timeout(SIGN_OF_LIFE, it_serves).await;
        drop(hold);
        tracing::info!(
            replica = to,
            "ironcache: a replica has the place of this node now, and has everything"
        );
        Ok(())
    }
}

/// What there is only in a cluster whose nodes can have replicas.
pub(super) fn parts(ctx: &ServerContext) -> Result<(&SlotMap, &RaftHandle, &Replication), String> {
    let (Some(map), Some(raft), Some(replication)) = (&ctx.cluster, &ctx.raft, &ctx.replication)
    else {
        return Err("the primary can not have replicas".to_owned());
    };
    Ok((map, raft, replication))
}

/// The replica `to` of this node gets what it lacks at the moment, while the clients go on. Whether it has that within
/// `limit`, or why it can not have the place of this node.
pub(super) async fn catches_up(
    ctx: &ServerContext,
    to: &str,
    limit: Duration,
) -> Result<bool, String> {
    let (_, _, replication) = parts(ctx)?;
    check(ctx, to)?;
    let is_not_far = has_everything(replication, to);
    Ok(timeout(limit, is_not_far).await.is_ok())
}

/// From now on nobody can write anything until the result is gone, so that the replica `to` gets the rest.
pub(super) fn hold_writes<'a>(ctx: &'a ServerContext, to: &str) -> Result<Hold<'a>, String> {
    let hold = ctx.clients.hold_writes();
    let hold = hold.ok_or("the primary holds up its clients for something else already")?;
    tracing::info!(
        replica = to,
        "ironcache: a replica is to have the place of this node, which holds up its clients until then"
    );
    Ok(hold)
}

/// Whether the replica `to` can get the place of this node, or why not.
pub(super) fn check(ctx: &ServerContext, to: &str) -> Result<(), String> {
    let (map, raft, replication) = parts(ctx)?;
    let why = if raft.status().view != View::Shown {
        "the primary was started a moment ago, and does not serve anybody yet"
    } else if ctx.is_cut_off() {
        "the primary has no contact with the majority of the cluster"
    } else if raft.leader_id().is_none() {
        // With two voters, that is how it hears of it if they are cut off from each other.
        NO_LEADER
    } else if !map.primary_of(to).is_some_and(|its| map.is_self(&its)) {
        "the primary does not know it as its replica"
    } else if !is_complete(replication, to) {
        "the replica does not have everything from the primary yet"
    } else if !is_in_contact(replication, to) {
        "the replica has no contact with the majority of the cluster"
    } else {
        return Ok(());
    };
    Err(why.to_owned())
}

/// Whether the replica `to` has a copy of everything, however old that is.
fn is_complete(replication: &Replication, to: &str) -> bool {
    let (copies, now) = (replication.replicas(), replication.now());
    let mut its = copies.iter().filter(|copy| copy.node() == to);
    its.any(|copy| copy.age(now).is_some())
}

/// Whether the replica `to` would hear that it has the place of this node, as far as it has said. If it did not, nobody would
/// serve the slots: this node would send all clients there, and that one would send them back.
fn is_in_contact(replication: &Replication, to: &str) -> bool {
    let copies = replication.replicas();
    let mut its = copies.iter().filter(|copy| copy.node() == to);
    its.any(|copy| copy.is_in_contact())
}

/// Wait until the replica `to` has everything that has changed by now.
async fn has_everything(replication: &Replication, to: &str) {
    let changes = replication.wait_for_acks();
    loop {
        let news = changes.news();
        if changes.has_come_to(to) {
            return;
        }
        news.await;
    }
}

/// This node, a replica in this `role`, gets the place of its primary, which hands it over.
pub(crate) async fn take_over(ctx: &ServerContext, role: &Role) -> Result<(), ErrorReply> {
    let (Some(map), Some(primary)) = (&ctx.cluster, &role.primary) else {
        return Err(just_changed());
    };
    let security = build_cluster_security(&ctx.boot);
    let security = security.map_err(|why| ErrorReply::err(why.to_string()))?;
    let question = Question::HandOver(map.me().id.into()).to_bytes();
    let ask = async {
        let mut stream = dial(primary, Preamble::QUESTION, security.as_ref()).await?;
        say(&mut stream, &question).await?;
        Ok(stream)
    };
    let mut stream = in_time(PATIENCE, ask).await.map_err(|why| {
        ErrorReply::err(format!(
            "CLUSTER FAILOVER refused: the primary does not answer: {why}. If it is gone for good, CLUSTER FAILOVER FORCE \
             goes on without it"
        ))
    })?;
    let has_changed = async {
        while map.role_number() == role.number {
            sleep(Duration::from_millis(1)).await;
        }
    };
    let answer = async {
        let answer = read_block(&mut stream).await.ok();
        if let Some(Objection(why)) = answer.and_then(|answer| Objection::from_bytes(&answer)) {
            return ErrorReply::err(format!("CLUSTER FAILOVER refused by the primary: {why}"));
        }
        // The connection is closed. If it has worked, this node hears of it, too.
        sleep(AGREEMENT).await;
        nobody_knows()
    };
    let error = tokio::select! {
        biased;
        () = has_changed => None,
        error = answer => Some(error),
        () = sleep(LONGEST) => Some(nobody_knows()),
    };
    if let Some(error) = error {
        return Err(error);
    }
    if map.is_replica() {
        // Another node was faster.
        return Err(just_changed());
    }
    Ok(())
}

fn nobody_knows() -> ErrorReply {
    ErrorReply::clusterdown(
        "The primary was asked to hand over, but it is not certain yet what has come of that. Look at CLUSTER NODES",
    )
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::made_up::with_a_primary;
    use super::super::source::tests::{Target, open};
    use super::*;
    use crate::coordinator::{build_inboxes, this_shards_store};
    use crate::locks::{self, Access, LockSet};
    use crate::test_shard::{Client, LONG, Sent, is_writing, on_a_shard, run, until};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two};
    use ironcache_cluster::{NodeEntry, SlotMap};
    use ironcache_raft::{EntryPayload, NodeId};
    use ironcache_server::RaftHandle;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    const DOWN: &str = "-CLUSTERDOWN The cluster is down";
    /// The replica has the slot of the key `a`.
    const MOVED: &str = "-MOVED 15495 10.0.0.5:7005";

    /// What the other nodes say when the primary wants to give its place away.
    #[derive(Debug, Clone, Copy)]
    pub(crate) enum Others {
        Agree,
        Silent,
        /// They agree, but nothing comes of it, because the cluster has changed in the meantime.
        HaveChanged,
        /// Another replica has just got the place.
        PreferAnother,
    }

    /// The other replica.
    const ANOTHER: &str = "cccccccccccccccccccccccccccccccccccccccc";

    /// The only shard of a primary, its replica, and a client.
    pub(crate) struct Pair {
        pub(crate) ctx: ServerContext,
        pub(crate) map: Arc<SlotMap>,
        pub(crate) inbox: Inbox,
        pub(crate) others: Arc<Mutex<Others>>,
        /// How often the primary has asked them.
        pub(crate) asked: Arc<AtomicUsize>,
        pub(crate) replica: Target,
        pub(crate) client: Client,
    }

    /// Run `test` on the only shard of a primary. Its replica has everything, but does not take anything new before the
    /// test wants that.
    fn with_a_replica(others: Others, test: impl AsyncFnOnce(&mut Pair) + Send + 'static) {
        with_a_replica_of(one_of_two(PRIMARY), others, test);
    }

    /// The same for the primary that `ctx` is about.
    pub(crate) fn with_a_replica_of(
        ctx: ServerContext,
        others: Others,
        test: impl AsyncFnOnce(&mut Pair) + Send + 'static,
    ) {
        on_a_shard(ctx, move |mut ctx| async move {
            let map = ctx.cluster.clone().unwrap();
            let others = Arc::new(Mutex::new(others));
            let asked = Arc::new(AtomicUsize::new(0));
            let decides = {
                let (map, others, asked) = (map.clone(), others.clone(), Arc::clone(&asked));
                move |what| {
                    asked.fetch_add(1, Ordering::Relaxed);
                    let expected = ConfigCmd::FailOver {
                        from: PRIMARY.to_owned(),
                        to: REPLICA.to_owned(),
                        run: Some(5),
                        on_its_own: None,
                    };
                    assert_eq!(what, EntryPayload::Config(expected));
                    match *others.lock().unwrap() {
                        Others::Agree => map.fail_over(PRIMARY, REPLICA, Some(5)).unwrap(),
                        Others::Silent => return ProposeOutcome::NotLeader,
                        Others::HaveChanged => {}
                        Others::PreferAnother => {
                            join_as_a_replica(&map);
                            map.fail_over(PRIMARY, ANOTHER, Some(5)).unwrap();
                        }
                    }
                    ProposeOutcome::Committed(0)
                }
            };
            map.serves(PRIMARY, 5, 5000).unwrap();
            ctx.raft = Some(RaftHandle::that_decides(NodeId(1), decides));
            let changes = this_shards_store(&ctx).borrow().changes();
            let replication = ctx.replication.clone().unwrap();
            replication.set_head(0, changes);
            let mut replica = Target::new(&ctx, 0, 1);
            replica.connect().await.unwrap();
            replica.unit().await;
            until(|| is_complete(&replication, REPLICA)).await;
            let inbox = build_inboxes(1).0;
            let mut pair = Pair {
                client: Client::connect(&ctx, &inbox).await,
                ctx,
                map,
                inbox,
                others,
                asked,
                replica,
            };
            test(&mut pair).await;
        });
    }

    /// There is another replica, too.
    fn join_as_a_replica(map: &SlotMap) {
        map.meet(NodeEntry {
            id: ANOTHER.into(),
            host: "10.0.0.6".into(),
            port: 7006,
        });
        map.set_primary(ANOTHER, PRIMARY).unwrap();
    }

    impl Pair {
        /// The replica wants to have the place, but it does not have the last change yet.
        async fn until_held_up(&mut self) -> SecureStream {
            let begins = async |pair: &Pair| wants_the_place(&pair.ctx, REPLICA).await;
            self.until_held_up_by(begins).await
        }

        /// Somebody `begins` to give the place to the replica, but that one does not have the last change yet. For the
        /// change before that nobody has had to wait, and now the primary holds up whoever wants to write.
        pub(crate) async fn until_held_up_by<T>(
            &mut self,
            begins: impl AsyncFnOnce(&Self) -> T,
        ) -> T {
            assert_eq!(self.client.ask("SET a 1").await, "+OK");
            while !self.replica.take_next().await {}
            let begun = begins(self).await;
            let replication = self.ctx.replication.as_ref().unwrap();
            until(|| replication.is_waited_for(0, 0, replication.now())).await;
            assert_eq!(self.client.ask("SET a 2").await, "+OK");
            assert_eq!(self.is_holding_up(), None);
            assert_eq!(self.replica.confirm().await, ["0 a"]);
            until(|| self.is_holding_up().is_some()).await;
            assert_eq!(self.is_holding_up(), Some("writes"));
            begun
        }

        /// Whether the primary holds up its clients. Those who only read may still go on.
        pub(crate) fn is_holding_up(&self) -> Option<&'static str> {
            let pause = self.ctx.clients.paused(|| 0)?;
            Some(if pause.writes_only { "writes" } else { "all" })
        }

        /// The primary goes on as if nothing had happened.
        pub(crate) async fn goes_on(&mut self) {
            assert_eq!(self.is_holding_up(), None);
            assert!(!self.map.is_replica() && !self.ctx.is_cut_off());
            assert_eq!(self.client.ask("SET a last").await, "+OK");
        }
    }

    /// A node with this id wants to have the place of the node of `ctx`.
    async fn wants_the_place(ctx: &ServerContext, id: &str) -> SecureStream {
        let question = Question::HandOver(id.to_owned()).to_bytes();
        open(ctx, Preamble::QUESTION, &question).await
    }

    /// Why it does not get it.
    async fn objection(stream: &mut SecureStream) -> String {
        let answer = timeout(LONG, read_block(stream)).await;
        let answer = answer.expect("nothing has come").unwrap();
        Objection::from_bytes(&answer).unwrap().0
    }

    #[test]
    fn a_replica_gets_the_place_as_soon_as_it_has_everything() {
        with_a_replica(Others::Agree, async |pair| {
            let stream = pair.until_held_up().await;
            pair.client.send("SET a 3").await;
            assert!(pair.client.has_to_wait().await);
            let mut reader = Client::connect(&pair.ctx, &pair.inbox).await;
            assert_eq!(reader.ask("EXISTS a").await, ":1");
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);

            // Now it has the rest. The clients wait until it says that it serves them.
            assert_eq!(pair.replica.changes().await, ["0 a"]);
            until(|| pair.map.is_replica()).await;
            assert_eq!(pair.is_holding_up(), Some("all"));
            drop(stream);
            assert_eq!(pair.client.reply().await, MOVED);
            assert_eq!(reader.ask("EXISTS a").await, MOVED);
            assert_eq!(pair.is_holding_up(), None);
            assert_eq!(pair.asked.load(Ordering::Relaxed), 1);
        });
    }

    /// Nobody has agreed yet. As soon as they have, somebody can change the keys there.
    #[test]
    fn clients_forget_their_copies_before_the_replica_has_the_place() {
        with_a_replica(Others::Silent, async |pair| {
            let mut keeps = Client::with_copies(&pair.ctx, &pair.inbox).await;
            assert_eq!(keeps.ask("EXISTS a").await, ":0");
            let _stream = wants_the_place(&pair.ctx, REPLICA).await;
            until(|| pair.asked.load(Ordering::Relaxed) > 0).await;
            assert_eq!(keeps.has_to_forget().await, "*");
        });
    }

    #[test]
    fn a_replica_may_not_want_the_place_any_more() {
        with_a_replica(Others::Agree, async |pair| {
            let stream = pair.until_held_up().await;
            pair.client.send("SET a 3").await;
            drop(stream);
            let reply = timeout(CATCH_UP / 2, pair.client.reply()).await;
            assert_eq!(reply.expect("it still has to wait"), "+OK");
            pair.goes_on().await;
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn the_replica_gets_what_has_begun_before() {
        with_a_replica(Others::Agree, async |pair| {
            let transaction = locks::take(LockSet::whole(Access::Write)).await;
            let _stream = wants_the_place(&pair.ctx, REPLICA).await;
            until(|| pair.is_holding_up().is_some()).await;
            assert_eq!(run(&pair.ctx, 0, "SET a 1"), Some(true));
            drop(transaction);
            sleep(LOOK).await;
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
            assert_eq!(pair.replica.changes().await, ["0 a"]);
            until(|| pair.map.is_replica()).await;
        });
    }

    /// The replica has confirmed everything, and then somebody is done with something that has begun long before.
    #[test]
    fn the_replica_gets_what_has_ended_last() {
        with_a_replica(Others::Agree, async |pair| {
            let _stream = pair.until_held_up().await;
            while !pair.replica.take_next().await {}
            let goes_on = is_writing("b").await;
            assert_eq!(pair.replica.confirm().await, ["0 a"]);
            until(|| pair.is_holding_up() == Some("all")).await;
            assert_eq!(run(&pair.ctx, 0, "SET b 1"), Some(true));
            drop(goes_on);
            sleep(LOOK).await;
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
            assert_eq!(pair.replica.changes().await, ["0 b"]);
            until(|| pair.map.is_replica()).await;
        });
    }

    /// The replica has confirmed everything, but does not have that any more when the primary is ready.
    #[test]
    fn nobody_waits_for_a_replica_that_begins_again() {
        with_a_replica(Others::Agree, async |pair| {
            let mut stream = pair.until_held_up().await;
            while !pair.replica.take_next().await {}
            let goes_on = is_writing("b").await;
            assert_eq!(pair.replica.confirm().await, ["0 a"]);
            until(|| pair.is_holding_up() == Some("all")).await;
            let mut again = Target::new(&pair.ctx, 0, 1);
            assert_eq!(again.connect().await, Ok(false));
            drop(goes_on);
            let why = "the replica does not have everything from the primary yet";
            assert_eq!(objection(&mut stream).await, why);
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
            pair.goes_on().await;
        });
    }

    /// It has begun before the primary has held up its clients, but arrives only now.
    #[test]
    fn nobody_can_write_while_the_nodes_decide() {
        with_a_replica(Others::Silent, async |pair| {
            let stream = wants_the_place(&pair.ctx, REPLICA).await;
            until(|| pair.asked.load(Ordering::Relaxed) > 0).await;
            let mut write = Sent::arrives(&pair.ctx, &pair.inbox, "SET a 1");
            sleep(LOOK).await;
            assert!(write.waits());
            *pair.others.lock().unwrap() = Others::Agree;
            until(|| pair.map.is_replica()).await;
            drop(stream);
            assert_eq!(write.reply().await, Err(MOVED.to_owned()));
        });
    }

    #[test]
    fn a_primary_that_ends_keeps_its_place() {
        with_a_replica(Others::Agree, async |pair| {
            // Nobody is there for the second shard any more.
            let home = ShardId { index: 0, total: 2 };
            let inbox = build_inboxes(2).0;
            let ready = Ready::for_replica(&pair.ctx, &inbox, home, REPLICA).await;
            let why = "a shard of the primary has stopped already";
            assert_eq!(ready.err().as_deref(), Some(why));
            pair.goes_on().await;
        });
    }

    #[test]
    fn the_cluster_may_change_before_the_replica_has_everything() {
        for who_is_cut_off in [Some(PRIMARY), Some(REPLICA), None] {
            with_a_replica(Others::Agree, async move |pair| {
                let mut stream = pair.until_held_up().await;
                let why = if who_is_cut_off == Some(PRIMARY) {
                    pair.ctx.raft.as_ref().unwrap().cut_off_for_test(true);
                    "the primary has no contact with the majority of the cluster"
                } else if who_is_cut_off == Some(REPLICA) {
                    pair.replica.is_in_contact = false;
                    "the replica has no contact with the majority of the cluster"
                } else {
                    // For a moment it was a replica.
                    join_as_a_replica(&pair.map);
                    pair.map.fail_over(PRIMARY, ANOTHER, Some(5)).unwrap();
                    pair.map.fail_over(ANOTHER, PRIMARY, None).unwrap();
                    HAS_CHANGED
                };
                assert_eq!(pair.replica.changes().await, ["0 a"]);
                assert_eq!(objection(&mut stream).await, why);
                assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
            });
        }
    }

    #[test]
    fn nobody_has_to_wait_for_a_replica_that_takes_nothing() {
        with_a_replica(Others::Agree, async |pair| {
            assert_eq!(pair.client.ask("SET a 1").await, "+OK");
            let mut stream = wants_the_place(&pair.ctx, REPLICA).await;
            let writes = async {
                loop {
                    assert_eq!(pair.client.ask("SET a 2").await, "+OK");
                    assert_eq!(pair.ctx.clients.paused(|| 0), None);
                    sleep(LOOK).await;
                }
            };
            let objection = tokio::select! {
                objection = objection(&mut stream) => objection,
                () = writes => unreachable!(),
            };
            assert_eq!(objection, "the replica has not caught up within 5s");
        });
    }

    #[test]
    fn nobody_has_to_wait_for_ever_for_the_rest() {
        with_a_replica(Others::Agree, async |pair| {
            let mut stream = pair.until_held_up().await;
            pair.client.send("SET a 3").await;
            assert_eq!(pair.client.reply().await, "+OK");
            let why = "the replica still lacked something after 5s without new writes";
            assert_eq!(objection(&mut stream).await, why);
            pair.goes_on().await;
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn a_primary_serves_nobody_while_it_may_have_been_replaced() {
        for in_the_end in [Others::Agree, Others::HaveChanged, Others::PreferAnother] {
            with_a_replica(Others::Silent, async move |pair| {
                let mut stream = wants_the_place(&pair.ctx, REPLICA).await;
                until(|| pair.ctx.is_cut_off()).await;
                assert_eq!(pair.is_holding_up(), Some("all"));
                // They only have to wait for so long.
                for command in ["SET a 1", "EXISTS a"] {
                    assert_eq!(pair.client.ask(command).await, DOWN);
                }
                assert_eq!(pair.client.ask("PING").await, "+PONG");
                *pair.others.lock().unwrap() = in_the_end;
                until(|| !pair.ctx.is_cut_off()).await;
                if let Others::Agree = in_the_end {
                    assert_eq!(pair.client.ask("SET a 1").await, MOVED);
                    return;
                }
                assert_eq!(objection(&mut stream).await, HAS_CHANGED);
                if let Others::HaveChanged = in_the_end {
                    pair.goes_on().await;
                } else {
                    let moved = "-MOVED 15495 10.0.0.6:7006";
                    assert_eq!(pair.client.ask("SET a 1").await, moved);
                }
            });
        }
    }

    #[test]
    fn a_primary_goes_on_if_nothing_has_come_of_it() {
        with_a_replica(Others::HaveChanged, async |pair| {
            let mut stream = pair.until_held_up().await;
            pair.client.send("SET a 3").await;
            pair.replica.changes().await;
            // The client has not noticed any of this.
            assert_eq!(pair.client.reply().await, "+OK");
            assert_eq!(objection(&mut stream).await, HAS_CHANGED);
            pair.goes_on().await;
            assert_eq!(pair.asked.load(Ordering::Relaxed), 1);
        });
    }

    /// Meanwhile its clients go on.
    #[test]
    fn a_primary_waits_until_somebody_leads_the_cluster() {
        with_a_replica(Others::Agree, async |pair| {
            let raft = pair.ctx.raft.clone().unwrap();
            let (raft, elect) = raft.without_a_leader();
            pair.ctx.raft = Some(raft);
            let mut stream = wants_the_place(&pair.ctx, REPLICA).await;
            let answer = timeout(Duration::from_millis(50), objection(&mut stream)).await;
            assert_eq!(answer.ok(), None);
            pair.goes_on().await;
            elect();
            let map = pair.map.clone();
            pair.replica.go_on_until(|| map.is_replica()).await;
        });
    }

    #[test]
    fn a_primary_says_why_it_keeps_its_place() {
        with_a_replica(Others::Agree, async |pair| {
            let says = async |ctx: &ServerContext, id| {
                let mut stream = wants_the_place(ctx, id).await;
                objection(&mut stream).await
            };
            let ctx = &pair.ctx;
            let with_raft = |raft| ServerContext {
                raft,
                ..ctx.clone()
            };
            let why = "the primary can not have replicas";
            assert_eq!(says(&with_raft(None), REPLICA).await, why);
            let is_new = with_raft(Some(RaftHandle::for_test(NodeId(1), None)));
            let why = "the primary was started a moment ago, and does not serve anybody yet";
            assert_eq!(says(&is_new, REPLICA).await, why);
            let raft = ctx.raft.as_ref().unwrap();
            raft.cut_off_for_test(true);
            let why = "the primary has no contact with the majority of the cluster";
            assert_eq!(says(ctx, REPLICA).await, why);
            raft.cut_off_for_test(false);
            let leaderless = with_raft(Some(raft.clone().without_a_leader().0));
            assert_eq!(says(&leaderless, REPLICA).await, NO_LEADER);

            // One at a time.
            let hold = ctx.clients.hold_writes().unwrap();
            let why = "the primary holds up its clients for something else already";
            assert_eq!(says(ctx, REPLICA).await, why);
            assert_eq!(pair.is_holding_up(), Some("writes"));
            drop(hold);

            let nobody = "the primary does not know it as its replica";
            assert_eq!(says(ctx, "unknown").await, nobody);
            join_as_a_replica(&pair.map);
            let why = "the replica does not have everything from the primary yet";
            assert_eq!(says(ctx, ANOTHER).await, why);
            assert_eq!(pair.asked.load(Ordering::Relaxed), 0);
            pair.map.fail_over(PRIMARY, REPLICA, Some(5)).unwrap();
            assert_eq!(says(ctx, ANOTHER).await, nobody);
        });
    }

    /// This is about the other end: what the replica makes of it.
    #[test]
    fn a_replica_asks_its_primary_and_knows_what_has_come_of_it() {
        with_a_primary(|shard, primary| async move {
            let map = &shard.map;
            let asks = async || {
                let outcome = take_over(&shard.ctx, &map.role()).await;
                outcome.map_err(|error| error.line())
            };
            let hears = async || {
                let (stream, question) = primary.hears().await;
                assert_eq!(question, Question::HandOver(REPLICA.to_owned()));
                stream
            };
            let refuses = async {
                let mut stream = hears().await;
                let why = Objection("it does not like that".to_owned());
                say(&mut stream, &why.to_bytes()).await.unwrap();
            };
            let (outcome, ()) = tokio::join!(asks(), refuses);
            let why = "-ERR CLUSTER FAILOVER refused by the primary: it does not like that";
            assert_eq!(outcome, Err(why.to_owned()));

            let gives = || map.fail_over(PRIMARY, REPLICA, None).unwrap();
            let gives_it = async {
                let mut stream = hears().await;
                gives();
                assert!(stream.read_u8().await.is_err(), "the replica hangs up");
            };
            let (outcome, ()) = tokio::join!(asks(), gives_it);
            assert_eq!(outcome, Ok(()));
            map.fail_over(REPLICA, PRIMARY, None).unwrap();

            // It is gone, and only the other nodes know what has become of it.
            let is_gone = async { drop(hears().await) };
            let (outcome, ()) = tokio::join!(asks(), is_gone);
            assert_eq!(outcome, Err(nobody_knows().line()));
            let gives_it_and_is_gone = async {
                drop(hears().await);
                sleep(LOOK).await;
                gives();
            };
            let (outcome, ()) = tokio::join!(asks(), gives_it_and_is_gone);
            assert_eq!(outcome, Ok(()));
            map.fail_over(REPLICA, PRIMARY, None).unwrap();

            // Another replica gets it.
            join_as_a_replica(map);
            let gives_it_to_another = async {
                let _stream = hears().await;
                map.fail_over(PRIMARY, ANOTHER, None).unwrap();
                sleep(LOOK).await;
            };
            let (outcome, ()) = tokio::join!(asks(), gives_it_to_another);
            assert_eq!(outcome, Err(just_changed().line()));
        });
    }
}

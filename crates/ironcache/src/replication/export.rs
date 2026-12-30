// SPDX-License-Identifier: MIT OR Apache-2.0
//! Slots of this node that are about to move away ([`SlotMap::move_slots`]) get to their new owner, and nothing is lost.
//!
//! Until then this node serves them as always, and the other one copies them ([`super::import`]). When that one has
//! everything, it is this node that makes the switch, because only this one can hold up its clients. That goes like
//! [`super::hand_over`], where a replica gets the place of its primary:
//!
//! 1. It waits until the other node has everything up to now. So what is missing after that is not much.
//! 2. It holds up all writes. As soon as those that have begun are done, there is nothing new any more, and it waits until
//!    the other node has the rest. Then it holds up all other commands as well. When they are done, it has the locks that
//!    keep everybody from writing. Should something have been written since it asked the other node, that one gets it now.
//! 3. It does nothing with these slots any more, and tells clients that keep copies of their keys to forget them. Then it
//!    has the nodes agree that the slots belong to the other node now ([`ConfigCmd::HandOverSlots`]).
//! 4. When the other node has heard of that, the clients go on. Whoever wants something of these slots is sent there.
//!
//! Until the third step nothing has happened, and this node goes on if something is wrong. After that, the other node may
//! have the slots even if this one does not hear of it. So it does nothing with them until it knows what has become of
//! it ([`Replication::unsettle`]), and goes on with the rest of its keys.
//!
//! **If it is too late.** What this node has said may arrive at any time. Until then somebody may have called the move
//! off, or this node was started again, or a replica has its place. In all these cases nothing comes of it: it only counts
//! for the move and the run of this node that it was said about.

use std::collections::BTreeMap;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use ironcache_env::Monotonic;
use ironcache_raft::ConfigCmd;
use ironcache_repl::status::Waiter;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::{ProposeOutcome, View};
use tokio::time::{sleep, timeout};

use super::hand_over::{AGREEMENT, CATCH_UP, NO_LEADER};
use super::{LOOK, SIGN_OF_LIFE, Shard, copies};
use crate::session::{Refusal, Session, wait_for_all};

/// At every switch all clients of this node have to wait for a moment. So as soon as one slot could go, it waits for so
/// long for the others that move to the same node.
const TOGETHER: Duration = Duration::from_secs(5);

/// The clients have to wait no longer than this for the last changes to arrive. If that is not enough, it is twice as much
/// the next time, but never more than [`CATCH_UP`].
const FIRST_LIMIT: Duration = Duration::from_secs(1);

/// If it has not worked, this node tries it again after this time. Every further time that is twice as long, but never
/// longer than [`LONGEST_PAUSE`].
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

const HAS_CHANGED: &str = "the cluster has changed in the meantime";

/// It might not hear that it has the slots now. Then nobody would serve them: this node would send all clients there, and
/// that one would send them back.
const NO_CONTACT: &str = "it has no contact with the majority of the cluster";

/// Slots that are about to move away, and since which change that is so.
type Slots = BTreeMap<u16, u64>;

/// See to it as long as the server runs. One shard does this for all of them.
pub(super) async fn run(shard: Rc<Shard>) {
    let mut ways: BTreeMap<Box<str>, Way> = BTreeMap::new();
    loop {
        sleep(LOOK).await;
        let departures = shard.map.departures();
        ways.retain(|to, _| departures.contains_key(to));
        for (to, slots) in departures {
            let way = ways.entry(to.clone()).or_default();
            way.look(&shard, &to, slots).await;
        }
    }
}

/// Whether this node can give slots away now, or why not.
fn check(shard: &Shard) -> Result<(), &'static str> {
    let (ctx, map, replication) = (&shard.ctx, &shard.map, &shard.replication);
    let raft = ctx.raft.as_ref();
    let Some(raft) = raft.filter(|raft| raft.status().view == View::Shown) else {
        return Err("this node was started a moment ago, and does not serve anybody yet");
    };
    // Without replicas it goes on serving its clients then, but there is nobody who could agree on anything.
    if raft.is_cut_off() || ctx.is_cut_off() {
        return Err("this node has no contact with the majority of the cluster");
    }
    if raft.leader_id().is_none() {
        return Err(NO_LEADER);
    }
    if replication.is_leaving() {
        return Err("this node is about to stop");
    }
    if map.run_of(&map.me().id) != Some(replication.run()) {
        // It says that itself as soon as slots are about to leave it ([`super::comeback`]).
        return Err("the others do not know yet with which run this node serves");
    }
    Ok(())
}

/// How far it is with the slots that are about to move to one node.
#[derive(Default)]
struct Way {
    /// Since when one of them could go.
    since: Option<Monotonic>,
    /// How many times in a row it has not worked.
    failures: u32,
    /// Not before this time again.
    again_at: Option<Monotonic>,
    /// Why it has not worked the last time.
    why: String,
}

impl Way {
    /// These `slots` are about to move to the node `to`. If it has got them, make the switch.
    async fn look(&mut self, shard: &Shard, to: &str, slots: Slots) {
        let now = shard.replication.now();
        if self.again_at.is_some_and(|at| now < at) || check(shard).is_err() {
            return;
        }
        let names = shard.map.names_of(to);
        let copied = shard.replication.copied_slots(&names, &slots);
        if copied.is_empty() {
            self.since = None;
            return;
        }
        let since = *self.since.get_or_insert(now);
        let is_all = copied.len() == slots.len();
        if !is_all && now.saturating_duration_since(since) < TOGETHER {
            return;
        }
        let doubled = |first: Duration| first.saturating_mul(1 << self.failures.min(10));
        let (limit, pause) = (doubled(FIRST_LIMIT), doubled(FIRST_PAUSE));
        let switch = Switch {
            shard,
            to,
            names,
            slots: copied,
        };
        let Err(why) = switch.run(limit.min(CATCH_UP)).await else {
            *self = Way::default();
            return;
        };
        if self.why != why {
            tracing::warn!(
                to,
                why,
                "ironcache: another node does not get the slots yet that are about to move there from this one. This node goes \
                 on with them, and tries it again"
            );
            self.why = why;
        }
        self.failures += 1;
        let pause = pause.min(LONGEST_PAUSE);
        self.again_at = Some(shard.replication.now().saturating_add(pause));
    }
}

/// Some slots of this node move to another one, which has a copy of all of them.
struct Switch<'a> {
    shard: &'a Shard,
    /// The id of the other node, and all the ids that it has.
    to: &'a str,
    names: Vec<Box<str>>,
    slots: Slots,
}

impl Switch<'_> {
    /// Do it, or say why it has not worked. If the other node does not get the last changes, the clients do not have to
    /// wait for longer than `limit`.
    async fn run(self, limit: Duration) -> Result<(), String> {
        let (ctx, replication) = (&self.shard.ctx, &self.shard.replication);
        if !replication.is_in_contact(&self.names) {
            return Err(NO_CONTACT.to_owned());
        }
        // If it takes nothing at the moment, nobody has to wait for that.
        let is_not_far = self.has_everything(replication.wait_for_acks());
        if timeout(CATCH_UP, is_not_far).await.is_err() {
            return Err(format!("it has not caught up within {CATCH_UP:?}"));
        }

        let hold = ctx.clients.hold_writes();
        let hold = hold.ok_or("this node holds up its clients for something else already")?;
        let began = replication.now();
        let has_the_rest = async {
            drop(self.wait_for_all().await);
            // It may be gone since it has said that it has everything, so it has to say that again.
            let mut changes = self.has_everything(replication.wait_for_signs()).await;
            hold.hold_all();
            let nobody_writes = self.wait_for_all().await;
            // What was written since it was asked is written for good: those clients have been told so. But if it has begun its
            // copy again, nobody waits for that.
            if nobody_writes.is_ok() && changes.have_come_to(&self.names, &self.slots) {
                changes = self.has_everything(replication.wait_for_acks()).await;
            }
            (changes, nobody_writes)
        };
        let Ok((changes, nobody_writes)) = timeout(limit, has_the_rest).await else {
            return Err(format!(
                "it still lacked something after {limit:?} without new writes"
            ));
        };
        // From here on this node does nothing with the slots. And the other one does not begin its copy again: if it did,
        // it might have only a part of it when it gets them ([`super::source`]).
        replication.unsettle(self.slots.keys().copied().collect());
        let nobody_writes = nobody_writes.map_err(|_| "a shard of this node has stopped already");
        let nobody_writes = match self.check(&changes).and(nobody_writes) {
            Ok(nobody_writes) => nobody_writes,
            Err(why) => {
                replication.settle();
                return Err(why.to_owned());
            }
        };
        drop(changes);
        let slots = self.slots.keys().copied().collect();
        copies::forget(ctx, self.home(), &self.shard.inbox, Some(slots)).await;

        let mut hold = Some((nobody_writes, hold));
        let mut is_certain = pin!(self.agree());
        if timeout(AGREEMENT, &mut is_certain).await.is_err() {
            tracing::warn!(
                to = self.to,
                slots = self.slots.len(),
                "ironcache: some slots were to move to another node now, but the others do not say whether they agree. Until \
                 they do, this node refuses all commands about them"
            );
            hold = None;
            is_certain.await;
        }
        // If the clients went there before that node knows of it, it would send them back.
        let _ = timeout(SIGN_OF_LIFE, self.has_heard()).await;
        replication.settle();
        let held_up = replication.now().saturating_duration_since(began);
        drop(hold);
        let gone = self
            .slots
            .keys()
            .filter(|&&slot| !self.shard.map.owns(slot));
        let count = gone.count();
        if count == 0 {
            return Err(HAS_CHANGED.to_owned());
        }
        tracing::info!(
            to = self.to,
            slots = count,
            ?held_up,
            "ironcache: slots of this node have moved to another one, which has everything that was in them"
        );
        Ok(())
    }

    /// The shard that does all this.
    fn home(&self) -> ShardId {
        ShardId {
            index: self.shard.index as usize,
            total: self.shard.ctx.shards,
        }
    }

    /// Wait until all commands that have begun are done. Nobody can write anything until the result is gone.
    async fn wait_for_all(&self) -> Result<Session, Refusal> {
        let Shard { ctx, inbox, .. } = self.shard;
        wait_for_all(ctx, self.home(), inbox).await
    }

    /// Wait until the other node has all of this in its copy of the slots.
    async fn has_everything<'w>(&self, changes: Waiter<'w>) -> Waiter<'w> {
        loop {
            let news = changes.news();
            if changes.have_come_to(&self.names, &self.slots) {
                break;
            }
            news.await;
        }
        changes
    }

    /// Whether everything is still as it was, and the other node has all of this.
    fn check(&self, changes: &Waiter<'_>) -> Result<(), &'static str> {
        check(self.shard)?;
        let moves = self.shard.map.departures_to(self.to);
        if (self.slots.iter()).any(|(slot, since)| moves.get(slot) != Some(since)) {
            return Err(HAS_CHANGED);
        }
        if !changes.have_come_to(&self.names, &self.slots) {
            return Err("it has begun its copy again");
        }
        if !self.shard.replication.is_in_contact(&self.names) {
            return Err(NO_CONTACT);
        }
        Ok(())
    }

    /// Have the nodes agree that the slots belong to the other node. When this is over, this node knows what has come of it.
    async fn agree(&self) {
        let Shard {
            ctx,
            map,
            replication,
            ..
        } = self.shard;
        let Some(raft) = &ctx.raft else { return };
        let command = ConfigCmd::HandOverSlots {
            slots: self.slots.keys().copied().collect(),
            from: map.me().id.into(),
            to: self.to.to_owned(),
            run: replication.run(),
            as_of: self.slots.values().copied().max().unwrap_or(0),
        };
        let is_any_left = || {
            let moves = map.departures_to(self.to);
            let mut slots = self.slots.iter();
            slots.any(|(slot, since)| moves.get(slot) == Some(since))
        };
        while is_any_left() {
            // If this is not decided, or if nobody says so, it may still happen. So it has to be decided.
            if let ProposeOutcome::Committed(index) = raft.propose(command.clone()).await {
                if raft.applied(index).await {
                    return;
                }
            }
            sleep(LOOK).await;
        }
    }

    /// Wait until the other node knows which slots it has now.
    async fn has_heard(&self) {
        let Shard {
            map, replication, ..
        } = self.shard;
        loop {
            let left = map.departures_to(self.to);
            // This has it say something at once.
            let signs = replication.wait_for_signs();
            let news = signs.news();
            if replication.has_heard(&self.names, &left) {
                return;
            }
            news.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::shard_of;
    use super::super::source::tests::Target;
    use super::*;
    use crate::coordinator::build_inboxes;
    use crate::locks::{self, Access, LockSet};
    use crate::test_shard::{self, Client, Sent, is_writing, on_a_shard, until};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two};
    use bytes::Bytes;
    use ironcache_protocol::Value;
    use ironcache_raft::{EntryPayload, NodeId};
    use ironcache_server::RaftHandle;
    use ironcache_server::dispatch::ServerContext;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::task::{JoinHandle, spawn_local};

    /// The slots of the keys `a` and `b`. They are about to move, since this change.
    const A: u16 = 15495;
    const B: u16 = 3300;
    const SINCE: u64 = 7;

    const DOWN: &str = "-CLUSTERDOWN The cluster is down";
    const A_MOVED: &str = "-MOVED 15495 10.0.0.5:7005";
    const B_MOVED: &str = "-MOVED 3300 10.0.0.5:7005";

    /// What the other nodes say when this one wants to give its slots away.
    #[derive(Debug, Clone, Copy)]
    enum Others {
        Agree,
        Silent,
        /// They agree, but nothing comes of it, because these slots were to stay by then.
        HaveChanged,
    }

    /// The only shard of a node that has all slots but one, and a client. Two slots are about to move to the other node.
    struct Node {
        shard: Rc<Shard>,
        client: Client,
        others: Arc<Mutex<Others>>,
        /// How often the node has asked them.
        asked: Arc<AtomicUsize>,
    }

    fn with_slots_that_move(others: Others, test: impl AsyncFnOnce(&mut Node) + Send + 'static) {
        on_a_shard(one_of_two(PRIMARY), move |mut ctx| async move {
            let map = ctx.cluster.clone().unwrap();
            let replication = ctx.replication.clone().unwrap();
            // With a slot of its own, the other one is no replica any more.
            map.give_slots(&[0], REPLICA).unwrap();
            map.set_committed_epoch(SINCE);
            map.move_slots(&[(&[A, B], None, REPLICA)]).unwrap();
            map.serves(PRIMARY, replication.run(), 5000).unwrap();
            let others = Arc::new(Mutex::new(others));
            let asked = Arc::new(AtomicUsize::new(0));
            let decides = {
                let (map, others, asked) = (map.clone(), others.clone(), Arc::clone(&asked));
                let its_run = replication.run();
                move |what| {
                    asked.fetch_add(1, Ordering::Relaxed);
                    let EntryPayload::Config(ConfigCmd::HandOverSlots {
                        slots,
                        from,
                        to,
                        run,
                        as_of,
                    }) = what
                    else {
                        panic!("it wants something else: {what:?}")
                    };
                    let expected = (PRIMARY, REPLICA, its_run, SINCE);
                    assert_eq!((&*from, &*to, run, as_of), expected);
                    let others = *others.lock().unwrap();
                    match others {
                        Others::Agree => {}
                        Others::Silent => return ProposeOutcome::NotLeader,
                        Others::HaveChanged => map.keep_slots(&slots),
                    }
                    let done = map.hand_over_slots(&slots, &from, &to, run, as_of);
                    assert_eq!(done.is_ok(), matches!(others, Others::Agree), "{done:?}");
                    ProposeOutcome::Committed(0)
                }
            };
            ctx.raft = Some(RaftHandle::that_decides(NodeId(1), decides));
            let shard = shard_of(ctx);
            let changes = shard.store().borrow().changes();
            shard.replication.set_head(0, changes);
            let mut node = Node {
                client: Client::connect(&shard.ctx, &shard.inbox).await,
                shard: Rc::new(shard),
                others,
                asked,
            };
            test(&mut node).await;
        });
    }

    impl Node {
        /// The only shard of the other node. It has these slots, as they are now.
        async fn target(&self, slots: &[u16]) -> Target {
            let mut target = Target::new(&self.shard.ctx, 0, 1).wants(slots, SINCE);
            target.left = slots.len() as u32;
            target.connect().await.unwrap();
            target.unit().await;
            let names = self.shard.map.names_of(REPLICA);
            let its: Slots = slots.iter().map(|&slot| (slot, SINCE)).collect();
            until(|| self.shard.replication.copied_slots(&names, &its) == its).await;
            target
        }

        /// The other node gets what is about to move there.
        fn switches(&self) -> JoinHandle<Result<(), String>> {
            let shard = Rc::clone(&self.shard);
            spawn_local(async move {
                let switch = Switch {
                    shard: &shard,
                    to: REPLICA,
                    names: shard.map.names_of(REPLICA),
                    slots: shard.map.departures_to(REPLICA),
                };
                switch.run(FIRST_LIMIT).await
            })
        }

        /// The same, up to the moment when there is nothing new any more, and the other node lacks the last change.
        async fn until_held_up(&mut self, target: &mut Target) -> JoinHandle<Result<(), String>> {
            assert_eq!(self.client.ask("SET a 1").await, "+OK");
            while !target.take_next().await {}
            let switch = self.switches();
            let replication = &self.shard.replication;
            until(|| replication.is_waited_for(0, 0, replication.now())).await;
            // Nobody has to wait for that.
            assert_eq!(self.client.ask("SET a 2").await, "+OK");
            assert_eq!(self.is_holding_up(), None);
            assert_eq!(target.confirm().await, ["0 a"]);
            until(|| self.is_holding_up().is_some()).await;
            assert_eq!(self.is_holding_up(), Some("writes"));
            switch
        }

        fn is_holding_up(&self) -> Option<&'static str> {
            let pause = self.shard.ctx.clients.paused(|| 0)?;
            Some(if pause.writes_only { "writes" } else { "all" })
        }

        fn has_asked(&self) -> usize {
            self.asked.load(Ordering::Relaxed)
        }

        /// The node goes on with its slots as if nothing had happened.
        async fn goes_on(&mut self) {
            assert_eq!(self.is_holding_up(), None);
            assert_eq!(self.shard.replication.unsettled(), None);
            for key in ["a", "b", "c"] {
                let set = format!("SET {key} last");
                assert_eq!(self.client.ask(&set).await, "+OK");
            }
        }
    }

    #[test]
    fn a_node_gets_the_slots_as_soon_as_it_has_everything() {
        with_slots_that_move(Others::Agree, async |node| {
            for key in ["a", "b", "c"] {
                let set = format!("SET {key} 0");
                assert_eq!(node.client.ask(&set).await, "+OK");
            }
            let mut target = node.target(&[A, B]).await;
            let switch = node.until_held_up(&mut target).await;
            node.client.send("SET b 3").await;
            assert!(node.client.has_to_wait().await);
            let (ctx, inbox) = (&node.shard.ctx, &node.shard.inbox);
            let mut reader = Client::connect(ctx, inbox).await;
            assert_eq!(reader.ask("EXISTS a").await, ":1");
            assert_eq!(node.has_asked(), 0);

            // Now it has the rest. The clients wait until it has heard that the slots are there.
            assert_eq!(target.changes().await, ["0 a"]);
            until(|| !node.shard.map.owns(A)).await;
            let replication = &node.shard.replication;
            let gone = replication.now();
            assert_eq!(node.is_holding_up(), Some("all"));
            target.unit().await;
            assert!(node.client.has_to_wait().await);
            target.left = 0;
            target.unit().await;
            assert_eq!(node.client.reply().await, B_MOVED);
            let waited = replication.now().saturating_duration_since(gone);
            assert!(waited < SIGN_OF_LIFE, "{waited:?}");
            assert_eq!(reader.ask("EXISTS a").await, A_MOVED);
            assert_eq!(switch.await.unwrap(), Ok(()));
            // The rest of them has only had to wait.
            assert_eq!(node.client.ask("SET c 3").await, "+OK");
            assert_eq!(node.is_holding_up(), None);
            assert_eq!(node.has_asked(), 1);
        });
    }

    #[test]
    fn the_clients_do_not_wait_for_ever_until_the_other_node_has_heard_of_it() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            let mut switch = node.switches();
            let switched = tokio::select! {
                switched = &mut switch => switched,
                () = target.go_on_until(|| false) => unreachable!(),
            };
            assert_eq!(switched.unwrap(), Ok(()));
            assert_eq!(node.client.ask("SET a 1").await, A_MOVED);
            assert_eq!(node.client.ask("SET c 1").await, "+OK");
        });
    }

    /// Nobody has agreed yet. As soon as they have, somebody can change the keys there.
    #[test]
    fn clients_forget_their_copies_before_the_slots_go() {
        with_slots_that_move(Others::Silent, async |node| {
            let mut target = node.target(&[A, B]).await;
            let (ctx, inbox) = (&node.shard.ctx, &node.shard.inbox);
            let mut keeps = Client::with_copies(ctx, inbox).await;
            for key in ["a", "c"] {
                assert_eq!(keeps.ask(&format!("EXISTS {key}")).await, ":0");
            }
            let _switch = node.switches();
            target.go_on_until(|| node.has_asked() > 0).await;
            assert_eq!(keeps.has_to_forget().await, "a");
            // The slot of the other key stays.
            assert!(keeps.has_to_wait().await);
        });
    }

    #[test]
    fn the_other_node_gets_what_has_begun_before() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            // The next unit waits for its turn, and behind it a client. So what the client writes is not in there.
            let first = is_writing("a").await;
            let key = Bytes::from_static(b"b");
            let is_free = || locks::try_take(LockSet::of_keys([&key], Access::Write)).is_some();
            until(|| !is_free()).await;
            node.client.send("SET a 1").await;
            assert!(node.client.has_to_wait().await);
            let switch = node.switches();
            until(|| node.is_holding_up().is_some()).await;
            drop(first);
            assert!(target.unit().await.is_empty());
            assert_eq!(node.client.reply().await, "+OK");
            sleep(LOOK).await;
            assert_eq!(node.has_asked(), 0);
            target.left = 0;
            assert_eq!(target.changes().await, ["0 a"]);
            target.go_on_until(|| switch.is_finished()).await;
            assert_eq!(switch.await.unwrap(), Ok(()));
            assert_eq!(node.has_asked(), 1);
        });
    }

    /// The other node has it as well, and gives it to somebody there.
    #[test]
    fn whoever_waits_gets_nothing_out_of_a_slot_that_has_gone() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut waits = Client::connect(&node.shard.ctx, &node.shard.inbox).await;
            waits.send("BLPOP a 0").await;
            assert!(waits.has_to_wait().await);
            let mut target = node.target(&[A, B]).await;
            target.left = 0;
            // This push has begun before the writes are held up, and ends after that.
            let first = is_writing("a").await;
            node.client.send("RPUSH a 1").await;
            assert!(node.client.has_to_wait().await);
            let switch = node.switches();
            until(|| node.is_holding_up().is_some()).await;
            drop(first);
            target.go_on_until(|| switch.is_finished()).await;
            assert_eq!(node.client.reply().await, ":1");
            assert_eq!(switch.await.unwrap(), Ok(()));
            // The next command sees that there is something for those who wait.
            assert_eq!(node.client.ask("SET c 1").await, "+OK");
            assert_eq!(waits.reply().await, A_MOVED);
        });
    }

    /// The other node has everything, but here something is still going on that has begun before.
    #[test]
    fn a_node_finishes_everything_before_the_slots_go() {
        for begins_again in [false, true] {
            with_slots_that_move(Others::Agree, async move |node| {
                let mut target = node.target(&[A, B]).await;
                let switch = node.until_held_up(&mut target).await;
                while !target.take_next().await {}
                let goes_on = is_writing("c").await;
                assert_eq!(target.confirm().await, ["0 a"]);
                until(|| node.is_holding_up() == Some("all")).await;
                sleep(LOOK).await;
                assert_eq!(node.has_asked(), 0);
                if begins_again {
                    // Now it has nothing.
                    let mut again = Target::new(&node.shard.ctx, 0, 1).wants(&[A, B], SINCE);
                    assert_eq!(again.connect().await, Ok(false));
                    drop(goes_on);
                    let why = "it has begun its copy again";
                    assert_eq!(switch.await.unwrap(), Err(why.to_owned()));
                    assert_eq!(node.has_asked(), 0);
                    node.goes_on().await;
                } else {
                    drop(goes_on);
                    target.left = 0;
                    target.go_on_until(|| switch.is_finished()).await;
                    assert_eq!(switch.await.unwrap(), Ok(()));
                }
            });
        }
    }

    /// The other node has confirmed everything, and then somebody is done with something that has begun long before.
    #[test]
    fn the_other_node_gets_what_has_ended_last() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            let switch = node.until_held_up(&mut target).await;
            while !target.take_next().await {}
            let goes_on = is_writing("b").await;
            assert_eq!(target.confirm().await, ["0 a"]);
            until(|| node.is_holding_up() == Some("all")).await;
            let set = test_shard::run(&node.shard.ctx, 0, "SET b 1");
            assert_eq!(set, Some(true));
            drop(goes_on);
            sleep(LOOK).await;
            assert_eq!(node.has_asked(), 0);
            target.left = 0;
            assert_eq!(target.changes().await, ["0 b"]);
            target.go_on_until(|| switch.is_finished()).await;
            assert_eq!(switch.await.unwrap(), Ok(()));
        });
    }

    /// It has begun before the node has held up its clients, but arrives only now.
    #[test]
    fn nobody_can_write_while_the_nodes_decide() {
        with_slots_that_move(Others::Silent, async |node| {
            let mut target = node.target(&[A, B]).await;
            let switch = node.switches();
            target.go_on_until(|| node.has_asked() > 0).await;
            let Shard { ctx, inbox, .. } = &*node.shard;
            let writes = |command| Sent::arrives(ctx, inbox, command);
            let (mut a, mut c) = (writes("SET a 1"), writes("SET c 1"));
            sleep(LOOK).await;
            assert!(a.waits() && c.waits());
            *node.others.lock().unwrap() = Others::Agree;
            target.left = 0;
            target.go_on_until(|| switch.is_finished()).await;
            assert_eq!(switch.await.unwrap(), Ok(()));
            assert_eq!(a.reply().await, Err(A_MOVED.to_owned()));
            assert_eq!(c.reply().await, Ok(Value::ok()));
        });
    }

    #[test]
    fn nothing_moves_if_a_shard_is_gone() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            let mut ends = shard_of(ServerContext {
                shards: 2,
                ..node.shard.ctx.clone()
            });
            ends.inbox = build_inboxes(2).0;
            let goes_on = std::mem::replace(&mut node.shard, Rc::new(ends));
            let switch = node.switches();
            target.go_on_until(|| switch.is_finished()).await;
            let why = "a shard of this node has stopped already";
            assert_eq!(switch.await.unwrap(), Err(why.to_owned()));
            assert_eq!(node.has_asked(), 0);
            node.shard = goes_on;
            node.goes_on().await;
        });
    }

    /// Something else happens before the other node has everything.
    #[test]
    fn nothing_moves_if_it_is_not_right_any_more() {
        type Happens = fn(&Shard);
        let cut_off = |shard: &Shard| shard.ctx.raft.as_ref().unwrap().cut_off_for_test(true);
        let stays = |shard: &Shard| shard.map.keep_slots(&[B]);
        let begins_again = |shard: &Shard| {
            shard.map.keep_slots(&[A]);
            shard.map.set_committed_epoch(9);
            shard.map.move_slots(&[(&[A], None, REPLICA)]).unwrap();
        };
        let has_another_run = |shard: &Shard| {
            let run = shard.replication.run();
            shard.map.serves(PRIMARY, run + 1, 5000).unwrap();
        };
        let no_contact = "this node has no contact with the majority of the cluster";
        let unknown_run = "the others do not know yet with which run this node serves";
        let cases: [(Happens, &str); 4] = [
            (cut_off, no_contact),
            (stays, HAS_CHANGED),
            (begins_again, HAS_CHANGED),
            (has_another_run, unknown_run),
        ];
        for (happens, why) in cases {
            with_slots_that_move(Others::Agree, async move |node| {
                let mut target = node.target(&[A, B]).await;
                let switch = node.until_held_up(&mut target).await;
                happens(&node.shard);
                assert_eq!(target.changes().await, ["0 a"]);
                assert_eq!(switch.await.unwrap(), Err(why.to_owned()));
                assert_eq!(node.has_asked(), 0);
                node.shard
                    .ctx
                    .raft
                    .as_ref()
                    .unwrap()
                    .cut_off_for_test(false);
                node.goes_on().await;
            });
        }
    }

    #[test]
    fn a_node_gets_no_slots_if_it_might_not_hear_of_that() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            let switch = node.until_held_up(&mut target).await;
            target.is_in_contact = false;
            assert_eq!(target.changes().await, ["0 a"]);
            assert_eq!(switch.await.unwrap(), Err(NO_CONTACT.to_owned()));
            node.goes_on().await;
            // It takes nothing more now, and nobody waits for it.
            let switched = node.switches().await.unwrap();
            assert_eq!(switched, Err(NO_CONTACT.to_owned()));
            assert_eq!(node.has_asked(), 0);

            target.is_in_contact = true;
            target.left = 0;
            // They may come together, or one after the other.
            let mut news = target.changes().await;
            while news.len() < 2 {
                news.extend(target.changes().await);
            }
            assert_eq!(news, ["0 a", "0 b"]);
            let names = node.shard.map.names_of(REPLICA);
            until(|| node.shard.replication.is_in_contact(&names)).await;
            let switch = node.switches();
            target.go_on_until(|| switch.is_finished()).await;
            assert_eq!(switch.await.unwrap(), Ok(()));
        });
    }

    #[test]
    fn nobody_has_to_wait_for_a_node_that_takes_nothing() {
        with_slots_that_move(Others::Agree, async |node| {
            let _target = node.target(&[A, B]).await;
            assert_eq!(node.client.ask("SET a 1").await, "+OK");
            let switch = node.switches();
            while !switch.is_finished() {
                assert_eq!(node.client.ask("SET a 2").await, "+OK");
                assert_eq!(node.is_holding_up(), None);
                sleep(LOOK).await;
            }
            let why = "it has not caught up within 5s";
            assert_eq!(switch.await.unwrap(), Err(why.to_owned()));
        });
    }

    #[test]
    fn nobody_has_to_wait_for_long_for_the_rest() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            let switch = node.until_held_up(&mut target).await;
            node.client.send("SET a 3").await;
            assert_eq!(node.client.reply().await, "+OK");
            let why = "it still lacked something after 1s without new writes";
            assert_eq!(switch.await.unwrap(), Err(why.to_owned()));
            assert_eq!(node.has_asked(), 0);
            node.goes_on().await;
        });
    }

    #[test]
    fn a_node_does_nothing_with_slots_that_may_be_gone() {
        for in_the_end in [Others::Agree, Others::HaveChanged] {
            with_slots_that_move(Others::Silent, async move |node| {
                let mut target = node.target(&[A, B]).await;
                target.left = 0;
                let switch = node.switches();
                let map = &node.shard.map;
                let replication = &node.shard.replication;
                target
                    .go_on_until(|| replication.unsettled().is_some())
                    .await;
                assert!(map.owns(A) && map.owns(B), "as far as it knows");
                assert_eq!(node.is_holding_up(), Some("all"));
                // The clients only have to wait for so long. Then those who want something else go on.
                for command in ["SET a 1", "EXISTS b", "BLPOP a 0", "FLUSHALL"] {
                    assert_eq!(node.client.ask(command).await, DOWN, "{command}");
                }
                assert_eq!(node.is_holding_up(), None);
                assert_eq!(node.client.ask("SET c 1").await, "+OK");
                assert_eq!(node.client.ask("DBSIZE").await, ":1");
                // If the other node threw away what it has now, it might get the slots with a part of their keys.
                assert_eq!(target.connect().await, Ok(true));
                let mut again = Target::new(&node.shard.ctx, 0, 1).wants(&[A, B], SINCE);
                let why = "this node is about to hand over some of these slots, and nobody gets them from scratch now";
                assert_eq!(again.connect().await, Err(why.to_owned()));

                assert!(!switch.is_finished());
                *node.others.lock().unwrap() = in_the_end;
                let switched = timeout(test_shard::LONG, switch).await;
                let switched = switched.unwrap().unwrap();
                if let Others::Agree = in_the_end {
                    assert_eq!(switched, Ok(()));
                    assert_eq!(node.client.ask("SET a 1").await, A_MOVED);
                    assert_eq!(node.client.ask("EXISTS b").await, B_MOVED);
                    assert_eq!(node.client.ask("FLUSHALL").await, "+OK");
                } else {
                    assert_eq!(switched, Err(HAS_CHANGED.to_owned()));
                    node.goes_on().await;
                }
            });
        }
    }

    #[test]
    fn a_node_says_why_it_can_not_give_slots_away() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut target = node.target(&[A, B]).await;
            let hold = node.shard.ctx.clients.hold_writes().unwrap();
            let why = "this node holds up its clients for something else already";
            assert_eq!(node.switches().await.unwrap(), Err(why.to_owned()));
            assert_eq!(node.is_holding_up(), Some("writes"));
            drop(hold);

            let stops = node.shard.replication.leave();
            let mut switch = node.switches();
            let switched = tokio::select! {
                switched = &mut switch => switched,
                () = target.go_on_until(|| false) => unreachable!(),
            };
            let why = "this node is about to stop";
            assert_eq!(switched.unwrap(), Err(why.to_owned()));
            drop(stops);
            assert_eq!(node.has_asked(), 0);

            for raft in [None, Some(RaftHandle::for_test(NodeId(1), None))] {
                let mut ctx = node.shard.ctx.clone();
                ctx.raft = raft;
                let why = "this node was started a moment ago, and does not serve anybody yet";
                assert_eq!(check(&shard_of(ctx)), Err(why));
            }
            assert_eq!(check(&node.shard), Ok(()));
            let mut ctx = node.shard.ctx.clone();
            ctx.raft = ctx.raft.map(|raft| raft.without_a_leader().0);
            assert_eq!(check(&shard_of(ctx)), Err(NO_LEADER));
        });
    }

    /// The clients have to wait at every switch. So one that would take everything along is better than one for each slot.
    #[test]
    fn slots_go_together_unless_that_takes_too_long() {
        with_slots_that_move(Others::Agree, async |node| {
            let mut first = node.target(&[A]).await;
            first.left = 0;
            let (map, replication) = (&node.shard.map, &node.shard.replication);
            let began = replication.now();
            let task = spawn_local(run(Rc::clone(&node.shard)));
            first.go_on_until(|| !map.owns(A)).await;
            let waited = replication.now().saturating_duration_since(began);
            assert!(waited >= TOGETHER, "{waited:?}");
            assert!(map.owns(B) && node.has_asked() == 1);

            // Now there is only one left, so there is nothing to wait for.
            first
                .go_on_until(|| replication.unsettled().is_none())
                .await;
            let mut second = Target::new(&node.shard.ctx, 0, 1).wants(&[B], SINCE);
            second.connect().await.unwrap();
            let began = replication.now();
            second.go_on_until(|| !map.owns(B)).await;
            let waited = replication.now().saturating_duration_since(began);
            assert!(waited < TOGETHER / 2, "{waited:?}");
            assert_eq!(node.has_asked(), 2);
            assert!(!task.is_finished());
        });
    }

    #[test]
    fn a_node_tries_it_again() {
        with_slots_that_move(Others::HaveChanged, async |node| {
            let mut target = node.target(&[A, B]).await;
            target.left = 0;
            let shard = Rc::clone(&node.shard);
            let (map, replication) = (&shard.map, &shard.replication);
            spawn_local(run(Rc::clone(&shard)));
            // The other node says nothing more for a while. After the first time the clients have some peace.
            let mut ended = replication.now();
            let turns = [
                (Duration::ZERO, FIRST_LIMIT),
                (FIRST_PAUSE, 2 * FIRST_LIMIT),
            ];
            for (pause, limit) in turns {
                until(|| node.is_holding_up().is_some()).await;
                let began = replication.now();
                let paused = began.saturating_duration_since(ended);
                assert!(paused >= pause / 2, "{paused:?}");
                until(|| node.is_holding_up().is_none()).await;
                ended = replication.now();
                let waited = ended.saturating_duration_since(began);
                assert!(waited > limit / 2 && waited < limit * 3 / 2, "{waited:?}");
            }
            assert_eq!(node.has_asked(), 0);
            // Somebody has called it off by the time that the others agree, and it begins again.
            target.go_on_until(|| node.has_asked() == 1).await;
            target
                .go_on_until(|| replication.unsettled().is_none())
                .await;
            node.goes_on().await;
            *node.others.lock().unwrap() = Others::Agree;
            map.move_slots(&[(&[A, B], None, REPLICA)]).unwrap();
            let mut target = node.target(&[A, B]).await;
            sleep(2 * LOOK).await;
            assert_eq!(node.has_asked(), 1, "the others do not know its run yet");
            map.serves(PRIMARY, replication.run(), 5000).unwrap();
            target.go_on_until(|| !map.owns(A) && !map.owns(B)).await;
            assert_eq!(node.has_asked(), 2);
        });
    }
}

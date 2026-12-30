// SPDX-License-Identifier: MIT OR Apache-2.0
//! Slots that are about to move to this node ([`SlotMap::move_slots`]).
//!
//! Until they are here, the other node has them and serves its clients, and this one copies their keys. When the nodes
//! agree that a slot belongs to this one, the copy of it ends in the same moment. If they agree on something else, its keys
//! have to go ([`super::leftovers`]).
//!
//! There can be several copies at a time: slots for which there is none yet get one of their own, and the others go on.
//! And whoever calls a move off and begins again gets a new copy ([`What::Slots`]).

use std::collections::BTreeMap;
use std::rc::Rc;

use ironcache_repl::wire::SlotSet;
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_local};
use tokio::time::sleep;

use super::target::{self, What};
use super::{LOOK, Shard, history, source};

/// Slots that are about to move here, and since which change that is so.
type Slots = BTreeMap<u16, u64>;

/// A copy of some slots of another node.
struct Running {
    slots: SlotSet,
    as_of: u64,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Running {
    fn start(shard: &Rc<Shard>, owner: Box<str>, slots: &Slots) -> Self {
        let as_of = slots.values().copied().max().unwrap_or(0);
        let slots: SlotSet = slots.keys().copied().collect();
        let what = What::Slots {
            owner,
            slots: slots.clone(),
            as_of,
        };
        let stop = watch::Sender::new(false);
        let copy = target::copy(Rc::clone(shard), what, stop.subscribe());
        Running {
            slots,
            as_of,
            stop,
            task: spawn_local(copy),
        }
    }

    /// When this is over, nothing of it is going on any more.
    async fn end(self) {
        self.stop.send_replace(true);
        let _ = self.task.await;
    }

    /// Whether this is a copy of `slot`, if that is about to move here since the change `since`.
    fn has(&self, slot: u16, since: u64) -> bool {
        self.slots.has(slot) && since <= self.as_of
    }
}

/// When to begin with a new copy. Slots often come one by one, and each copy reads through the whole shard of the other
/// node. So this waits until there are no more of them, and the longer, the more copies there are already.
#[derive(Default)]
struct Patience {
    /// The slots without a copy, when this shard has looked for the last time.
    before: Slots,
    /// How often in a row they were the same then.
    same: u32,
}

impl Patience {
    /// These slots have no copy now, and so many other copies are running. Whether it is time to begin with them.
    fn is_over(&mut self, new: &Slots, running: usize) -> bool {
        if *new == self.before {
            self.same = self.same.saturating_add(1);
        } else {
            self.before.clone_from(new);
            self.same = 0;
        }
        !new.is_empty() && self.same >= 1 << running.min(6)
    }
}

/// Copy whatever is about to move to this shard, as long as this is the number of the role of its node.
pub(super) async fn run(shard: &Rc<Shard>, role: u64) {
    let map = &shard.map;
    let mut running: Vec<Running> = Vec::new();
    let mut patience = Patience::default();
    // If this node has just taken the place of its primary, the other replicas of that one come soon.
    let everybody_is_here = shard.replication.now().saturating_add(source::MEMORY);
    while map.role_number() == role {
        let since = |slot: u16| Some((slot, map.arriving_since(slot)?));
        let arriving: Slots = shard.slots().filter_map(since).collect();
        let is_needed =
            |copy: &Running| arriving.iter().any(|(&slot, &since)| copy.has(slot, since));
        let (needed, over): (Vec<_>, Vec<_>) = running.into_iter().partition(is_needed);
        running = needed;
        for copy in over {
            copy.end().await;
        }
        let mut new = arriving;
        new.retain(|&slot, since| !running.iter().any(|copy| copy.has(slot, *since)));
        if patience.is_over(&new, running.len()) {
            for (owner, mut slots) in map.arrivals() {
                slots.retain(|slot, since| new.get(slot) == Some(since));
                if !slots.is_empty() {
                    running.push(Running::start(shard, owner, &slots));
                }
            }
        }
        let now = shard.replication.now();
        source::tidy(now);
        if now >= everybody_is_here {
            history::with(|history| history.forget(&mut shard.store().borrow_mut()));
        }
        sleep(LOOK).await;
    }
    for copy in running {
        copy.end().await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::{Source, complete, emptied, held, put, with_a_primary, write};
    use super::super::{PATIENCE, leftovers};
    use super::*;
    use crate::test_log::begin_log;
    use crate::test_shard::{Client, until};
    use crate::test_support::REPLICA;
    use ironcache_repl::wire::Wants;

    /// The slots of the keys `a`, `b` and `c`.
    const A: u16 = 15495;
    const B: u16 = 3300;
    const C: u16 = 7365;

    /// What the shard wants from this one.
    fn wants(source: &Source) -> (Vec<u16>, u64) {
        let Wants::Slots { slots, as_of } = &source.hello.wants else {
            panic!("it wants everything");
        };
        (slots.iter().collect(), *as_of)
    }

    #[test]
    fn slots_are_copied_as_long_as_they_are_about_to_move_here() {
        with_a_primary(|shard, primary| async move {
            // With a slot of its own, it is no replica any more.
            shard.map.give_slots(&[0], REPLICA).unwrap();
            let (its, role) = (Rc::clone(&shard), shard.map.role_number());
            spawn_local(async move { run(&its, role).await });
            spawn_local(leftovers::run(Rc::clone(&shard)));
            let import = |slot, since| {
                shard.map.set_committed_epoch(since);
                shard.map.move_slots(&[(&[slot], None, REPLICA)]).unwrap();
            };
            for (slot, since) in [(A, 5), (B, 6)] {
                import(slot, since);
            }
            let mut source = primary.accept().await;
            assert_eq!(wants(&source), (vec![B, A], 6));
            source.welcome(1, 1, false).await;
            source
                .send(&[put("a", "1"), put("b", "1"), complete(1)])
                .await;
            source.arrives(1).await;
            assert_eq!(source.left, 2);

            // There is another one. The first two have nothing to do with it.
            import(C, 7);
            let mut third = primary.accept().await;
            assert_eq!(wants(&third), (vec![C], 7));
            third.welcome(1, 2, false).await;
            third.send(&[put("c", "1"), complete(2)]).await;
            third.arrives(2).await;
            assert_eq!(held(&shard), ["a=1", "b=1", "c=1"]);

            // Somebody calls one of the first two off, and begins again at once. Nobody has said here what has happened in
            // between, so that one needs a new copy. The other one goes on without it.
            shard.map.keep_slots(&[B]);
            import(B, 8);
            let mut second = primary.accept().await;
            assert_eq!(
                (wants(&second), second.hello.session.is_none()),
                ((vec![B], 8), true)
            );
            assert_eq!(held(&shard), ["a=1", "b=1", "c=1"]);
            second.welcome(1, 3, false).await;
            until(|| held(&shard) == ["a=1", "c=1"]).await;
            source
                .send(&[put("a", "2"), put("b", "2"), complete(3)])
                .await;
            source.arrives(3).await;
            assert_eq!(source.left, 1);
            assert_eq!(held(&shard), ["a=2", "c=1"]);
            second.send(&[put("b", "3"), complete(3)]).await;
            second.arrives(3).await;
            assert_eq!(held(&shard), ["a=2", "b=3", "c=1"]);

            // One of them is here now, and another one stays where it is. The third is still on its way.
            shard.map.give_slots(&[A], REPLICA).unwrap();
            shard.map.keep_slots(&[B]);
            source.until_closed().await;
            second.until_closed().await;
            third.send(&[put("c", "2"), complete(4)]).await;
            third.arrives(4).await;
            until(|| held(&shard) == ["a=2", "c=2"]).await;

            // It is the same for the only one in a copy.
            shard.map.keep_slots(&[C]);
            import(C, 10);
            third.until_closed().await;
            let mut again = primary.accept().await;
            assert_eq!(
                (wants(&again), again.hello.session.is_none()),
                ((vec![C], 10), true)
            );
            assert_eq!(held(&shard), ["a=2", "c=2"]);
            again.welcome(1, 4, false).await;
            until(|| held(&shard) == ["a=2"]).await;
            again.send(&[put("c", "3"), complete(5)]).await;
            again.arrives(5).await;
            assert_eq!(held(&shard), ["a=2", "c=3"]);

            // If somebody empties this node, the keys of that slot stay: the other one still serves them, and it would not
            // know that they are not here any more.
            let mut client = Client::connect(&shard.ctx, &shard.inbox).await;
            for (command, left) in [("FLUSHDB", &["a=1", "c=3"][..]), ("FLUSHALL", &["c=3"])] {
                for command in ["SELECT 1", "SET a 1", "SELECT 0", "SET a 1", command] {
                    assert_eq!(client.ask(command).await, "+OK", "{command}");
                }
                assert_eq!(held(&shard), left, "{command}");
            }
            // If somebody empties that one, they go.
            assert_eq!(client.ask("SET a 1").await, "+OK");
            again.send(&[emptied(0), complete(6)]).await;
            again.arrives(6).await;
            assert_eq!(held(&shard), ["a=1"]);

            // This one is called off before the other node has even answered. Nobody waits for that.
            import(B, 11);
            let mut silent = primary.accept().await;
            let called_off = shard.replication.now();
            shard.map.keep_slots(&[B]);
            silent.until_closed().await;
            let waited = shard
                .replication
                .now()
                .saturating_duration_since(called_off);
            assert!(waited < PATIENCE / 2, "{waited:?}");
        });
    }

    /// Maybe nobody else has them.
    #[test]
    fn the_log_says_that_other_keys_were_there_before_a_copy() {
        for keys in [2, 0] {
            with_a_primary(move |shard, primary| async move {
                let (_guard, log) = begin_log();
                write(&shard, "b");
                for key in ["a", "{a}1"].iter().take(keys) {
                    write(&shard, key);
                }
                shard.map.give_slots(&[0], REPLICA).unwrap();
                shard.map.set_committed_epoch(5);
                shard.map.move_slots(&[(&[A], None, REPLICA)]).unwrap();
                let (its, role) = (Rc::clone(&shard), shard.map.role_number());
                spawn_local(async move { run(&its, role).await });
                // The second time all of this has come from the other node.
                for number in 1..=2 {
                    let mut source = primary.accept().await;
                    source.welcome(1, number, false).await;
                    until(|| held(&shard) == ["b=0"]).await;
                    let unit = [put("a", "1"), put("{a}1", "1"), complete(number)];
                    source.send(&unit).await;
                    source.arrives(number).await;
                    assert_eq!(held(&shard), ["a=1", "b=0", "{a}1=1"]);
                }
                let log = log.text();
                let its = log
                    .lines()
                    .filter(|line| line.contains("there were keys here"));
                let its: Vec<&str> = its.collect();
                assert_eq!(its.len(), usize::from(keys > 0), "{log}");
                let says = |line: &&str| line.contains("WARN") && line.contains("keys=2");
                assert!(its.iter().all(says), "{log}");
            });
        }
    }

    #[test]
    fn a_copy_begins_once_there_are_no_more_new_slots() {
        let slots = |those: &[u16]| -> Slots { those.iter().map(|&slot| (slot, 5)).collect() };
        let mut patience = Patience::default();
        let mut looks = |those: &[u16], running| patience.is_over(&slots(those), running);
        assert_eq!([looks(&[], 0), looks(&[], 0)], [false, false]);
        assert_eq!([looks(&[A], 0), looks(&[A, B], 0)], [false, false]);
        assert_eq!([looks(&[A, B], 0), looks(&[], 1)], [true, false]);
        // Next to other copies it takes longer.
        let mut how_long = |running| (0..100).find(|_| looks(&[C], running));
        assert_eq!([how_long(2), how_long(0)], [Some(4), Some(0)]);
        let mut patience = Patience::default();
        let mut how_long =
            |slot, running| (0..100).find(|_| patience.is_over(&slots(&[slot]), running));
        assert_eq!(how_long(A, 1), Some(2));
        assert_eq!(how_long(B, 1000), Some(64));
    }
}

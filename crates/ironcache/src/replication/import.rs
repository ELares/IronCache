// SPDX-License-Identifier: MIT OR Apache-2.0
//! Slots that are about to move to this node (`CLUSTER SETSLOT … IMPORTING`).
//!
//! Until they are here, the other node has them, and this one copies their keys. When the nodes agree that a slot
//! belongs to this one, the copy of it ends in the same moment. If they agree on something else, its keys have to go.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use ironcache_cluster::{MigrationState, SlotMap};
use ironcache_env::Monotonic;
use ironcache_protocol::{CLUSTER_SLOTS, key_slot};
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_local};
use tokio::time::sleep;

use super::target::{self, What};
use super::{LOOK, Shard, source};

/// The keys of a slot are only removed if it was not the business of this node for so long.
const CERTAIN: Duration = Duration::from_secs(1);

type Slots = BTreeSet<u16>;

/// Whether `slot` is about to move to this node.
pub(super) fn is_importing(map: &SlotMap, slot: u16) -> bool {
    // A slot that has arrived first belongs to this node, and then it is not about to move any more.
    map.migration_state(slot) == MigrationState::Importing && !map.owns(slot)
}

/// A copy of some slots of another node.
struct Running {
    slots: Slots,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Running {
    fn start(shard: &Rc<Shard>, owner: Box<str>, slots: Slots) -> Self {
        let stop = watch::Sender::new(false);
        let what = What::Slots {
            owner,
            slots: slots.iter().copied().collect(),
        };
        let copy = target::copy(Rc::clone(shard), what, stop.subscribe());
        Running {
            slots,
            stop,
            task: spawn_local(copy),
        }
    }

    /// When this is over, nothing of it is going on any more.
    async fn end(self) {
        self.stop.send_replace(true);
        let _ = self.task.await;
    }

    /// Whether it is still right if these slots are about to come from its node, and no others.
    fn is_right(&self, map: &SlotMap, wanted: &Slots) -> bool {
        // It ends on its own when nothing is about to move here, and something may be again since.
        let goes_on = !self.task.is_finished();
        // It does not matter if some have arrived in the meantime. But they may come from somewhere else now.
        let mut others = self.slots.difference(wanted);
        goes_on && wanted.is_subset(&self.slots) && !others.any(|&slot| is_importing(map, slot))
    }
}

/// Copy whatever is about to move to this shard, as long as this is the number of the role of its node.
pub(super) async fn run(shard: &Rc<Shard>, role: u64) {
    let map = &shard.map;
    let mut running: BTreeMap<Box<str>, Running> = BTreeMap::new();
    let mut before = BTreeMap::new();
    let mut leftovers = Leftovers::default();
    while map.role_number() == role {
        let wanted = wanted(shard);
        let owners: Vec<Box<str>> = running.keys().cloned().collect();
        for owner in owners {
            let nothing = Slots::new();
            let slots = wanted.get(&owner).unwrap_or(&nothing);
            let is_right = |copy: &Running| !slots.is_empty() && copy.is_right(map, slots);
            if !running.get(&owner).is_some_and(is_right) {
                if let Some(copy) = running.remove(&owner) {
                    copy.end().await;
                }
            }
        }
        for (owner, slots) in &wanted {
            // They often come one by one, so this waits until there are no more.
            if !running.contains_key(owner) && before.get(owner) == Some(slots) {
                let copy = Running::start(shard, owner.clone(), slots.clone());
                running.insert(owner.clone(), copy);
            }
        }
        leftovers.see(wanted.values().flatten().copied());
        before = wanted;
        leftovers.remove(shard, role).await;
        source::tidy(shard.replication.now());
        sleep(LOOK).await;
    }
    for copy in running.into_values() {
        copy.end().await;
    }
}

/// The slots of this shard that are about to move to it, for each node that has them now.
fn wanted(shard: &Shard) -> BTreeMap<Box<str>, Slots> {
    let mut wanted: BTreeMap<Box<str>, Slots> = BTreeMap::new();
    let slots = (shard.index..u32::from(CLUSTER_SLOTS)).step_by(shard.count() as usize);
    for slot in slots.map(|slot| slot as u16) {
        if is_importing(&shard.map, slot) {
            if let Some(owner) = shard.map.migration_peer_id(slot) {
                wanted.entry(owner.into()).or_default().insert(slot);
            }
        }
    }
    wanted
}

/// Slots of which there may be keys here although they are not the business of this node.
#[derive(Default)]
struct Leftovers {
    /// When it was found that a slot does not belong here. `None`: it still does.
    of: BTreeMap<u16, Option<Monotonic>>,
}

impl Leftovers {
    /// These slots are about to move here, so there are some keys of them.
    fn see(&mut self, slots: impl Iterator<Item = u16>) {
        self.of.extend(slots.map(|slot| (slot, None)));
    }

    /// Remove the keys of those slots that do not move here any more, and have not arrived either.
    async fn remove(&mut self, shard: &Shard, role: u64) {
        let (map, now) = (&shard.map, shard.replication.now());
        let is_foreign = |slot| !is_importing(map, slot) && !map.owns(slot);
        self.of.retain(|&slot, _| !map.owns(slot));
        let mut gone = Slots::new();
        for (&slot, since) in &mut self.of {
            if !is_foreign(slot) {
                *since = None;
            } else if now.saturating_duration_since(*since.get_or_insert(now)) >= CERTAIN {
                gone.insert(slot);
            }
        }
        if gone.is_empty() {
            return;
        }
        let goes = |key: &[u8]| {
            let slot = key_slot(key);
            gone.contains(&slot) && is_foreign(slot)
        };
        if shard.remove_keys(|| map.role_number() == role, goes).await {
            tracing::info!(
                shard = shard.index,
                slots = gone.len(),
                "ironcache: removed what was here of slots that do not move to this node after all"
            );
            self.of.retain(|slot, _| !gone.contains(slot));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::{Source, complete, gone, held, put, with_a_primary};
    use super::*;
    use crate::test_shard::until;
    use crate::test_support::{PRIMARY, REPLICA};
    use ironcache_repl::wire::Wants;

    /// The slots of the keys `a`, `b` and `c`.
    const A: u16 = 15495;
    const B: u16 = 3300;
    const C: u16 = 7365;

    /// What the shard wants from this one.
    fn wants(source: &Source) -> Vec<u16> {
        let Wants::Slots(slots) = &source.hello.wants else {
            panic!("it wants everything");
        };
        slots.iter().collect()
    }

    #[test]
    fn slots_are_copied_as_long_as_they_are_about_to_move_here() {
        with_a_primary(|shard, primary| async move {
            // With a slot of its own, it is no replica any more.
            shard.map.give_slots(&[0], REPLICA).unwrap();
            let (its, role) = (Rc::clone(&shard), shard.map.role_number());
            spawn_local(async move { run(&its, role).await });
            let import = |slot| shard.map.set_importing(slot, PRIMARY).unwrap();
            for slot in [A, B] {
                import(slot);
            }
            let mut source = primary.accept().await;
            assert_eq!(wants(&source), [B, A]);
            source.welcome(1, 1, false).await;
            source
                .send(&[put("a", "1"), put("b", "1"), complete(1)])
                .await;
            source.arrives(1).await;

            // There is another one, and it comes from the same node.
            import(C);
            source.until_closed().await;
            let mut source = primary.accept().await;
            assert_eq!(wants(&source), [B, C, A]);
            source.welcome(1, 2, false).await;
            let unit = [put("a", "1"), put("b", "1"), put("c", "1"), complete(2)];
            source.send(&unit).await;
            source.arrives(2).await;
            assert_eq!(held(&shard), ["a=1", "b=1", "c=1"]);

            // One of them is here now, and another one stays where it is. The third is still on its way.
            shard.map.give_slots(&[A], REPLICA).unwrap();
            shard.map.clear_migration(B);
            let unit = [gone("a"), gone("b"), put("c", "2"), complete(3)];
            source.send(&unit).await;
            source.arrives(3).await;
            until(|| held(&shard) == ["a=1", "c=2"]).await;

            // Somebody calls this one off, and begins again at once.
            shard.map.clear_migration(C);
            source.send(&[gone("c"), complete(4)]).await;
            source.until_closed().await;
            import(C);
            let mut source = primary.accept().await;
            assert_eq!(wants(&source), [C]);
            source.welcome(1, 3, false).await;
            source.send(&[put("c", "3"), complete(5)]).await;
            source.arrives(5).await;
            assert_eq!(held(&shard), ["a=1", "c=3"]);
        });
    }
}

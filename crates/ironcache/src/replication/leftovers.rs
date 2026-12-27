// SPDX-License-Identifier: MIT OR Apache-2.0
//! Removing the keys of slots that another node has ([`SlotMap::is_left_over`](ironcache_cluster::SlotMap::is_left_over)): those
//! that this one has given away, and those that were about to move here, and then did not.
//!
//! Nobody is served with these keys, so there is no hurry, and the clients come first. But they need room that other keys
//! could have, `SCAN` finds them, and whoever keeps values of its own (`CLIENT TRACKING`) asks the other node for one of them
//! only when it hears that the key is gone here.

use std::rc::Rc;

use ironcache_protocol::key_slot;
use tokio::time::sleep;

use super::{LOOK, Shard};
use crate::serve::is_shard_loading;

/// This is done in small steps. After each of them the shard does something else for so many times as long.
const REST: u32 = 9;

/// Do that on this shard, as long as the server runs.
pub(super) async fn run(shard: Rc<Shard>) {
    let map = &shard.map;
    // While the shard makes its last snapshot nothing changes any more.
    let is_right = || !is_shard_loading();
    loop {
        sleep(LOOK).await;
        let left = map.leftovers(shard.slots());
        if left.is_empty() {
            continue;
        }
        let goes = |key: &[u8]| map.is_left_over(key_slot(key));
        let Some(keys) = shard.remove_keys(is_right, goes, REST).await else {
            continue;
        };
        for &(slot, since) in &left {
            map.note_removed(slot, since);
        }
        if keys > 0 {
            tracing::info!(
                shard = shard.index,
                slots = left.len(),
                keys,
                "ironcache: removed the keys of slots that another node has"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::shard_of;
    use super::*;
    use crate::persist::PersistState;
    use crate::serve::set_shard_loading;
    use crate::test_shard::{on_a_shard, run as run_command, until};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two};
    use std::sync::Arc;
    use tokio::task::spawn_local;

    #[test]
    fn the_keys_of_slots_that_have_gone_are_removed() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let folder = std::env::temp_dir().join("ironcache-leftovers-no-such-folder");
            let persist = Arc::new(PersistState::in_dir(folder));
            let mut shard = shard_of(ctx);
            shard.persist = Some(Arc::clone(&persist));
            let shard = Rc::new(shard);
            let map = &shard.map;
            // With a slot of its own the other node is no replica any more.
            map.give_slots(&[0], REPLICA).unwrap();
            // The slots of `a`, `b` and `c` are 15495, 3300 and 7365.
            for n in 0..3000 {
                for (db, tag) in [(0, "a"), (1, "a"), (0, "b"), (1, "c")] {
                    let set = format!("SET {{{tag}}}:{n} 1");
                    assert_eq!(run_command(&shard.ctx, db, &set), Some(true));
                }
            }
            let count = |tag: &str| {
                let store = shard.store();
                let store = store.borrow();
                let begins = format!("{{{tag}}}");
                let its = store
                    .entries()
                    .filter(|(_, entry)| entry.key().starts_with(begins.as_bytes()));
                its.count()
            };
            let all = || ["a", "b", "c"].map(count);
            // These slots move to the other node.
            let goes = |slots: &[u16], epoch| {
                map.set_committed_epoch(epoch);
                map.move_slots(&[(slots, None, REPLICA)]).unwrap();
                map.serves(PRIMARY, 1, 5000).unwrap();
                map.hand_over_slots(slots, PRIMARY, REPLICA, 1, epoch)
                    .unwrap();
            };
            spawn_local(run(Rc::clone(&shard)));

            goes(&[15495], 1);
            until(|| all() == [0, 3000, 3000]).await;
            until(|| !map.is_left_over(15495)).await;
            // The next snapshot looks different.
            assert_eq!(persist.dirty(), 6000);

            // Not in the middle of the last snapshot.
            set_shard_loading(true);
            goes(&[3300, 7365], 2);
            sleep(3 * LOOK).await;
            assert_eq!(all(), [0, 3000, 3000]);
            set_shard_loading(false);
            until(|| all() == [0; 3]).await;
        });
    }
}

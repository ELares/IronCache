// SPDX-License-Identifier: MIT OR Apache-2.0
//! What clients can do here while this node is a replica, and what it can do with its data.
//!
//! The router looks at the slot map as soon as a command comes in, and sends the client to the primary if it has to
//! go there. After that the command may have to wait, for a lock or on its way to another shard. If this node
//! becomes a replica in the meantime, the command must not change anything any more: that would be lost without a
//! word. So the shard that runs it asks again, at the very moment when it does ([`check`]).
//!
//! The same goes for a primary that can't hear of its end, because it is cut off from the others ([`is_down`]). And for
//! slots that another node may have by now ([`Replication::unsettle`]).

use std::sync::Arc;

use ironcache_cluster::SlotMap;
use ironcache_protocol::key_slot;
use ironcache_repl::status::{Point, Replication};
use ironcache_repl::wire::SlotSet;
use ironcache_server::View;
use ironcache_server::dispatch::ServerContext;

use super::SIGN_OF_LIFE;
use crate::locks::{self, Access, LockSet};
use crate::serve::moved_if_unowned;
use crate::session::Refusal;

/// Whether a client may read the keys of `slot` from the copy that this node has of its primary. That copy can be a
/// little old, so the client has to agree to it first (`READONLY`).
pub(crate) fn may_read(ctx: &ServerContext, slot: u16) -> bool {
    let (Some(map), Some(replication)) = (ctx.cluster.as_deref(), ctx.replication.as_deref())
    else {
        return false;
    };
    let most_age = ctx.boot.failover_timeout().saturating_mul(2);
    let most_lag = ctx.boot.replica_max_lag;
    // The number of the role comes after the slot: when a role begins, it changes before the slots do.
    map.copies(slot) && replication.may_read(map.role_number(), slot, most_age, most_lag)
}

/// Whether this node, in the role with this number, has got everything from its primary up to a moment ago, and still
/// has all its connections.
pub(crate) fn is_current(ctx: &ServerContext, role: u64) -> bool {
    let Some(replication) = ctx.replication.as_deref() else {
        return false;
    };
    let now = replication.now();
    replication.own(role).is_some_and(|copy| {
        let age = copy.age(now);
        // If nothing is new, there is a unit every second, and that says how it was at most a second before.
        copy.is_linked() && age.is_some_and(|age| age <= 3 * SIGN_OF_LIFE)
    })
}

/// What this node, in the role with this number, has of its primary. This is for whoever has to decide whether that is
/// good enough.
pub(crate) fn what_it_has(ctx: &ServerContext, role: u64) -> String {
    let replication = ctx.replication.as_deref();
    let own = replication.and_then(|replication| Some((replication, replication.own(role)?)));
    let Some((replication, copy)) = own else {
        return "it has had no connection with its primary yet, and only has what was here before"
            .to_owned();
    };
    match copy.age(replication.now()) {
        None => "it has only got a part of what its primary has".to_owned(),
        Some(age) => format!("it last had everything {} seconds ago", age.as_secs()),
    }
}

/// Whether this node is a replica that has begun to copy its primary, and does not have everything yet. Then it can't
/// save anything: the last snapshot has more. Nor can it say what keys there are, or how many.
pub(crate) fn is_incomplete(ctx: &ServerContext) -> bool {
    let replication = ctx.replication.as_deref();
    ctx.is_replica() && replication.is_some_and(Replication::is_incomplete)
}

/// How many times this node has begun to copy a primary ([`Replication::begun`]).
pub(crate) fn copies_begun(ctx: &ServerContext) -> u64 {
    ctx.replication.as_deref().map_or(0, Replication::begun)
}

/// How far a snapshot will be that has everything from now on, if a later start of this node has to know that
/// ([`super::comeback`]). `loaded` is what the one has said with which this process has started.
pub(crate) fn point_of_a_save(ctx: &ServerContext, loaded: Option<Point>) -> Option<Point> {
    let (raft, replication) = (ctx.raft.as_ref()?, ctx.replication.as_deref()?);
    if raft.status().view != View::Shown {
        // This node does not know yet whether it may go on with that, so nothing has changed since then.
        return loaded;
    }
    // Without replicas nobody can have more than the snapshot.
    let is_copied = ctx.cluster.as_deref().is_some_and(SlotMap::is_copied);
    is_copied.then(|| replication.point())
}

/// Whether this node can't tell at the moment which slots it has: somebody else may have them by now
/// ([`ServerContext::is_cut_off`]), or it was started a moment ago, and has not heard yet what the nodes have agreed on.
///
/// It is so for as long as nobody has waited for anything since.
fn is_down(ctx: &ServerContext) -> bool {
    let is_new = |map: &SlotMap| {
        let raft = ctx.raft.as_ref();
        // The first thing that they agree on is the first epoch.
        map.current_epoch() == 0 && raft.is_some_and(|raft| raft.status().view != View::Shown)
    };
    ctx.is_cut_off() || ctx.cluster.as_deref().is_some_and(is_new)
}

/// The slots that another node may have by now, without this one knowing it ([`Replication::unsettle`]).
fn unsettled(ctx: &ServerContext) -> Option<Arc<SlotSet>> {
    ctx.replication.as_deref()?.unsettled()
}

/// Whether this node can't tell at the moment whether it still has all of its slots. Whoever wants to know that of some
/// has to ask this before the slot map. If the answer changes in between, the slot map has the truth.
pub(crate) fn is_uncertain(ctx: &ServerContext) -> bool {
    is_down(ctx) || unsettled(ctx).is_some()
}

/// Whether something that `touches` this may happen on this shard now, or why not. The router has looked at the slots
/// already, and those of a primary only move while no such thing is on its way.
///
/// But whoever had to wait for a lock may have waited for the end of such a move. It has the lock now, so this looks again if
/// anybody has one. (Without Raft, slots only move by hand, and the router knows better who may use one meanwhile.)
pub(crate) fn check(ctx: &ServerContext, touches: impl FnOnce() -> LockSet) -> Result<(), Refusal> {
    let is_certain = !is_uncertain(ctx) && !ctx.is_replica();
    let may_have_waited = ctx.raft.is_some() && locks::in_use();
    if is_certain && !may_have_waited {
        return Ok(());
    }
    check_slots(ctx, &touches())
}

/// The same for somebody who may have waited for so long that some slots have moved since the router has looked.
pub(crate) fn check_slots(ctx: &ServerContext, touches: &LockSet) -> Result<(), Refusal> {
    let Some(map) = ctx.cluster.as_deref() else {
        return Ok(());
    };
    // These come before the look at the role and at the slots.
    let (is_down, unsettled) = (is_down(ctx), unsettled(ctx));
    if touches.changes_everything() {
        if map.is_replica() {
            return Err(Refusal::ReadOnly);
        }
        return if is_down || unsettled.is_some() {
            Err(Refusal::Uncertain)
        } else {
            Ok(())
        };
    }
    for (key, access) in touches.uses() {
        let slot = key_slot(key);
        let may_read = |slot| access == Access::Read && may_read(ctx, slot);
        if let Some(error) = moved_if_unowned(map, slot, may_read, None) {
            return Err(match access {
                // The transaction itself is not about it, so its client has nothing to look for there.
                Access::Watch => Refusal::Changed,
                Access::Read | Access::Write => Refusal::Elsewhere(error),
            });
        }
        let may_have_moved = is_down || unsettled.as_ref().is_some_and(|slots| slots.has(slot));
        if may_have_moved && !map.copies(slot) {
            return Err(Refusal::Uncertain);
        }
    }
    if touches.reads_everything() && is_incomplete(ctx) {
        // Nobody could tell from the answer that a part is missing.
        return Err(Refusal::Loading);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::turn;
    use crate::test_shard::{on_a_shard, request};
    use crate::test_support::{
        PRIMARY, REPLICA, link_to_primary, one_of_two, one_of_two_with_raft,
    };
    use ironcache_protocol::ErrorReply;
    use ironcache_raft::NodeId;
    use ironcache_server::RaftHandle;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use tokio::task::{spawn_local, yield_now};

    /// What this node says to `command` when it is about to run.
    fn says(ctx: &ServerContext, command: &str) -> Result<(), String> {
        let request = request(command);
        let checked = check(ctx, || LockSet::of_all([&request]));
        checked.map_err(|refusal| refusal.into_error().line())
    }

    fn assert_says(ctx: &ServerContext, commands: &[&str], expected: &str) {
        for command in commands {
            let said = says(ctx, command);
            assert_eq!(
                said.err().as_deref().unwrap_or("nothing"),
                expected,
                "{command}"
            );
        }
    }

    #[test]
    fn the_snapshot_of_a_node_with_replicas_says_how_far_it_is() {
        let mut ctx = one_of_two(PRIMARY);
        let changes = Arc::new(AtomicU64::new(7));
        ctx.replication.as_ref().unwrap().set_head(0, changes);
        let point = |run, position| Some(Point { run, position });
        let loaded = point(0, 5);
        // It does not know yet whether it goes on with what it has loaded.
        ctx.raft = Some(RaftHandle::for_test(NodeId(1), None));
        assert_eq!(point_of_a_save(&ctx, loaded), loaded);
        ctx.raft = Some(RaftHandle::for_test(NodeId(1), Some(NodeId(1))));
        assert_eq!(point_of_a_save(&ctx, loaded), point(1, 7));

        let map = ctx.cluster.as_ref().unwrap();
        map.fail_over(PRIMARY, REPLICA, None).unwrap();
        assert_eq!(point_of_a_save(&ctx, loaded), None, "nobody copies it");
    }

    /// The key `a` has the slot 15495.
    const MOVED: &str = "-MOVED 15495 10.0.0.1:7001";
    const READ_ONLY: &str = "-READONLY You can't write against a read only replica.";
    const DOWN: &str = "-CLUSTERDOWN The cluster is down";
    const NOT_SERVED: &str = "-CLUSTERDOWN Hash slot not served";

    /// These are about the key `a`, or about all keys.
    const ABOUT_KEYS: &[&str] = &["GET a", "SET a v", "BLPOP a 0", "FLUSHALL", "FLUSHDB"];
    /// These change nothing, and no key in particular counts for them.
    const HARMLESS: &[&str] = &["DBSIZE", "KEYS *", "SCAN 0", "RANDOMKEY", "PING"];

    #[test]
    fn a_primary_does_everything() {
        let ctx = one_of_two(PRIMARY);
        assert_says(&ctx, &["GET a", "SET a v", "FLUSHALL", "DBSIZE"], "nothing");
    }

    #[test]
    fn a_replica_shows_what_is_current_and_changes_nothing() {
        let mut ctx = one_of_two(REPLICA);
        ctx.boot.replica_max_lag = 10;
        let now = ctx.replication.as_ref().unwrap().now();
        assert_says(&ctx, &["GET a"], MOVED);
        let link = link_to_primary(&ctx);
        assert_says(&ctx, &["GET a"], MOVED);
        link.complete(7, now);
        assert_says(&ctx, &["GET a", "EXISTS a", "DBSIZE", "KEYS *"], "nothing");
        assert_says(&ctx, &["SET a v", "GETDEL a", "BLPOP a 0"], MOVED);
        assert_says(&ctx, &["FLUSHALL", "FLUSHDB"], READ_ONLY);

        // It hears that there is more, but does not have that yet.
        link.set_head(17);
        assert_says(&ctx, &["GET a"], "nothing");
        link.set_head(18);
        assert_says(&ctx, &["GET a"], MOVED);
        link.complete(18, now);
        assert_says(&ctx, &["GET a"], "nothing");
        // It has got only a part of what is new.
        link.is_getting_mixed();
        assert_says(&ctx, &["GET a"], MOVED);
        link.complete(19, now);

        // Nobody has the slot any more. If a replica took something for it, that would be lost.
        let map = ctx.cluster.as_ref().unwrap();
        map.clear_slot_owners(&[15495]);
        assert_says(&ctx, &["GET a", "SET a v"], NOT_SERVED);
        assert_says(&ctx, &["GET b"], "nothing");
        assert!(!may_read(&ctx, 15495) && may_read(&ctx, 3300));
        // It is the primary now.
        map.fail_over(PRIMARY, REPLICA, None).unwrap();
        assert_says(&ctx, &["GET b", "SET b v", "FLUSHALL"], "nothing");
    }

    /// What this node says to `commands` that had to wait for a lock, while something `happens`.
    async fn says_later<const N: usize>(
        ctx: &ServerContext,
        commands: [&str; N],
        happens: impl FnOnce(&SlotMap),
    ) -> Vec<Option<String>> {
        let transaction = locks::take(LockSet::whole(Access::Write)).await;
        let waiting = commands.map(|command| {
            let (ctx, request) = (ctx.clone(), request(command));
            spawn_local(async move {
                let turn = turn(&ctx, || LockSet::of_all([&request])).await;
                turn.err().map(|refusal| refusal.into_error().line())
            })
        });
        yield_now().await;
        assert!(waiting.iter().all(|command| !command.is_finished()));
        happens(ctx.cluster.as_ref().unwrap());
        drop(transaction);
        let mut said = Vec::new();
        for command in waiting {
            said.push(command.await.unwrap());
        }
        said
    }

    #[test]
    fn a_command_that_had_to_wait_does_not_change_anything_in_the_new_role() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let commands = ["SET a v", "GET a", "FLUSHALL", "DBSIZE"];
            let said = says_later(&ctx, commands, |map| {
                map.fail_over(PRIMARY, REPLICA, None).unwrap();
            });
            let moved = Some("-MOVED 15495 10.0.0.5:7005".to_owned());
            let expected = [moved.clone(), moved, Some(READ_ONLY.to_owned()), None];
            assert_eq!(said.await, expected);
        });
    }

    #[test]
    fn a_command_that_had_to_wait_looks_for_its_slot_again() {
        on_a_shard(one_of_two(PRIMARY), |mut ctx| async move {
            ctx.raft = Some(RaftHandle::for_test(NodeId(1), Some(NodeId(1))));
            let commands = ["SET a v", "GET a", "SET b v", "FLUSHALL", "DBSIZE"];
            let said = says_later(&ctx, commands, |map| {
                map.give_slots(&[15495], REPLICA).unwrap();
            });
            let moved = Some("-MOVED 15495 10.0.0.5:7005".to_owned());
            assert_eq!(said.await, [moved.clone(), moved, None, None, None]);
        });
    }

    /// The router may have let it in because of an `ASKING`.
    #[test]
    fn slots_that_move_by_hand_are_up_to_the_router() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let said = says_later(&ctx, ["SET a v"], |map| {
                map.give_slots(&[15495], REPLICA).unwrap();
            });
            assert_eq!(said.await, [None]);
        });
    }

    #[test]
    fn a_primary_that_is_cut_off_does_nothing_about_its_keys() {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        assert_says(&ctx, ABOUT_KEYS, "nothing");
        raft.cut_off_for_test(true);
        assert_says(&ctx, ABOUT_KEYS, DOWN);
        assert_says(&ctx, HARMLESS, "nothing");
        raft.cut_off_for_test(false);
        assert_says(&ctx, ABOUT_KEYS, "nothing");

        // If it has no replica any more, nobody can take its place.
        raft.cut_off_for_test(true);
        let map = ctx.cluster.as_ref().unwrap();
        map.forget(REPLICA).unwrap();
        assert_says(&ctx, ABOUT_KEYS, "nothing");
    }

    #[test]
    fn a_node_does_nothing_about_slots_that_it_may_have_lost() {
        let ctx = one_of_two(PRIMARY);
        let (map, replication) = (
            ctx.cluster.clone().unwrap(),
            ctx.replication.clone().unwrap(),
        );
        replication.unsettle([15495].into_iter().collect());
        assert_says(&ctx, ABOUT_KEYS, DOWN);
        assert_says(&ctx, HARMLESS, "nothing");
        assert_says(&ctx, &["GET b", "SET b v", "BLPOP b 0"], "nothing");
        // Now it hears of it.
        map.give_slots(&[0, 15495], REPLICA).unwrap();
        let moved = "-MOVED 15495 10.0.0.5:7005";
        assert_says(&ctx, &["GET a", "SET a v", "BLPOP a 0"], moved);
        assert_says(&ctx, &["FLUSHALL"], DOWN);
        replication.settle();
        assert_says(&ctx, &["FLUSHALL", "SET b v"], "nothing");
        // The router has looked at the slots just before. But somebody who has waited since then has to look again.
        let late = check_slots(&ctx, &LockSet::of_all([&request("BLPOP a 0")]));
        assert_eq!(late.unwrap_err().into_error().line(), moved);
    }

    #[test]
    fn a_replica_that_is_cut_off_still_shows_what_it_has() {
        let (ctx, raft) = one_of_two_with_raft(REPLICA);
        let now = ctx.replication.as_ref().unwrap().now();
        link_to_primary(&ctx).complete(7, now);
        for is_cut_off in [false, true] {
            raft.cut_off_for_test(is_cut_off);
            assert_says(&ctx, &["GET a", "DBSIZE"], "nothing");
            assert_says(&ctx, &["SET a v", "BLPOP a 0"], MOVED);
            assert_says(&ctx, &["FLUSHALL"], READ_ONLY);
        }
    }

    #[test]
    fn a_node_that_was_started_a_moment_ago_does_not_empty_anything() {
        let (mut ctx, raft) = one_of_two_with_raft(PRIMARY);
        let map = SlotMap::empty_self(PRIMARY, "10.0.0.1", 7001);
        ctx.cluster = Some(Arc::new(map));
        ctx.raft = Some(RaftHandle::for_test(NodeId(1), None));
        assert_says(&ctx, &["FLUSHALL", "FLUSHDB"], DOWN);
        assert_says(&ctx, &["GET a", "SET a v"], NOT_SERVED);
        assert_says(&ctx, HARMLESS, "nothing");
        // Now it knows that nobody has agreed on anything yet.
        ctx.raft = Some(raft);
        assert_says(&ctx, &["FLUSHALL", "FLUSHDB"], "nothing");
    }

    #[test]
    fn a_replica_is_incomplete_from_the_beginning_of_a_copy_until_its_end() {
        let ctx = one_of_two(REPLICA);
        let now = ctx.replication.as_ref().unwrap().now();
        let assert_has_everything = || {
            assert!(!is_incomplete(&ctx));
            assert_says(&ctx, HARMLESS, "nothing");
        };
        // It still has what it had before.
        assert_has_everything();
        let link = link_to_primary(&ctx);
        for begun in 1..3 {
            link.begin();
            assert!(is_incomplete(&ctx));
            assert_eq!(copies_begun(&ctx), begun);
            let (harmless, about_everything) = HARMLESS.split_last().unwrap();
            let loading = ErrorReply::loading().line();
            assert_says(&ctx, about_everything, &loading);
            assert_says(&ctx, &[harmless], "nothing");
            // The primary has all of it.
            assert_says(&ctx, &["GET a", "SORT_RO a BY b*"], MOVED);
            link.complete(7, now);
            assert_has_everything();
        }
        // A primary has nothing but what it has.
        link.begin();
        let map = ctx.cluster.as_ref().unwrap();
        map.fail_over(PRIMARY, REPLICA, None).unwrap();
        assert_has_everything();
    }
}

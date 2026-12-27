// SPDX-License-Identifier: MIT OR Apache-2.0
//! What this node does with its data because of its role: the slot map says who has a copy of whom.

use std::mem::replace;
use std::rc::Rc;
use std::time::Duration;

use ironcache_cluster::NodeEntry;
use ironcache_env::Monotonic;
use ironcache_raft::{Claim, ConfigCmd, ProposeOutcome};
use ironcache_repl::status::Point;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

use super::asking::Asking;
use super::target::{self, What};
use super::{LOOK, Shard, import, source};
use crate::blocking;

/// A role in which this shard has to give up its data must be there for so long before that happens.
const CERTAIN: Duration = Duration::from_secs(1);

/// If a node could not take the place of its primary, it tries that again after this time at the latest.
const NEXT_ATTEMPT: Duration = Duration::from_secs(1);

/// So long before a replica may want the place of its primary, it begins to ask the others how much they have. Then
/// nobody has to wait for the answers.
const IN_GOOD_TIME: Duration = Duration::from_secs(1);

/// How often it asks them.
const ASK_AGAIN: Duration = Duration::from_millis(500);

/// Do on this shard what its node has to do in its role, as long as the server runs.
pub(super) async fn run(shard: Rc<Shard>) {
    let store = shard.store();
    loop {
        let role = shard.map.role();
        let is_leaving = shard.replication.is_leaving();
        // It may have replaced the one in which clients have begun to wait for replicas.
        shard.replication.tell_waiting();
        let Some(primary) = role.primary else {
            store.borrow_mut().set_passive(false);
            import::run(&shard, role.number).await;
            continue;
        };
        // Nobody copies from a copy. This one only changes together with its primary from now on, also when the time
        // of a key is up.
        source::end_all();
        store.borrow_mut().set_passive(true);
        let another = || until_another_role(&shard, role.number, is_leaving);
        if is_leaving {
            // What came now might not be in the last snapshot. And whoever has just given away its place would remove
            // all that it has, before it is saved.
            another().await;
            continue;
        }
        if !store.borrow().is_empty() {
            // A node that was cut off hears of everything that it has missed at once, and goes through all the roles
            // that it has had meanwhile. It would be bad to remove the data because of one that is over already.
            if timeout(CERTAIN, another()).await.is_ok() {
                continue;
            }
        }
        let stop = watch::Sender::new(false);
        let what = What::Everything {
            primary: primary.id,
            role: role.number,
        };
        tokio::join!(
            target::copy(Rc::clone(&shard), what, stop.subscribe()),
            async {
                another().await;
                stop.send_replace(true);
            }
        );
    }
}

/// Wait until this is not the number of the role of this node any more, or not the answer any more to whether it is about
/// to stop. Until then it is a replica, so nobody can wait here for something that only its primary gets.
async fn until_another_role(shard: &Shard, number: u64, is_leaving: bool) {
    while shard.map.role_number() == number && shard.replication.is_leaving() == is_leaving {
        blocking::send_away(&shard.ctx);
        sleep(LOOK).await;
    }
}

/// Look after the replicas of this node, and after its primary. One shard does that for all of them.
pub(super) async fn keep_watch(shard: Rc<Shard>) {
    let Some(raft) = &shard.ctx.raft else { return };
    let boot = &shard.ctx.boot;
    let replication = &shard.replication;
    let needs_replicas = boot.min_replicas_to_write > 0 && boot.min_replicas_max_lag > 0;
    let most_age = Duration::from_secs(boot.min_replicas_max_lag);
    let mut quiet = Quiet::new();
    // It asks them while its primary says nothing.
    let mut others = None;
    let mut next_attempt = replication.now();
    // What the log says about this silence already.
    let (mut says_why, mut says_why_not) = (None, false);
    loop {
        sleep(LOOK).await;
        let now = replication.now();
        if needs_replicas {
            replication.count_good_replicas(now, most_age);
        }
        let role = shard.map.role();
        let Some(primary) = role.primary else {
            (quiet, others) = (Quiet::new(), None);
            continue;
        };
        let run = shard.map.run_of(&primary.id);
        let limits = Limits {
            silence: shard.map.patience_of(&primary.id),
            lag: boot.replica_max_lag,
        };
        let own = replication.own(role.number);
        let ahead = if quiet.lasted + IN_GOOD_TIME < limits.silence {
            others = None;
            None
        } else {
            let others = others.get_or_insert_with(|| Asking::about(&primary.id, ASK_AGAIN));
            let point = own.as_ref().and_then(|copy| copy.point());
            who_is_ahead(&shard, others, &primary, point, run)
        };
        let missing = ahead.as_ref().map_or(0, |ahead| ahead.changes);
        let seen = own.map(|copy| Seen {
            silence: copy.silence(now),
            lag: copy.age(now).map(|_| copy.lag().max(missing)),
        });
        let has_leader = raft.leader_id().is_some();
        let whom = (role.number, run);
        let is_too_long = quiet.is_too_long(now, whom, seen, has_leader, limits);
        if quiet.lasted < limits.silence {
            (says_why, says_why_not) = (None, false);
        }
        if !is_too_long || now < next_attempt || replication.is_leaving() {
            continue;
        }
        let claim = Claim {
            others_first: ahead.is_some(),
        };
        let seconds = quiet.lasted.as_secs();
        if says_why.replace(claim) != Some(claim) {
            say_why(&primary, seconds, ahead);
        }
        let take_over = ConfigCmd::FailOver {
            from: primary.id.clone().into(),
            to: shard.map.me().id.into(),
            run,
            on_its_own: Some(claim),
        };
        // If the others do not agree, there is another attempt.
        let mut pause = NEXT_ATTEMPT;
        if let ProposeOutcome::TooEarly(left) = raft.propose(take_over).await {
            // The node that leads the cluster has heard from the primary a little later than this one, or it does not
            // lead for long enough to tell. But that is not so for ever.
            pause = pause.min(left);
            // Otherwise it only waits for the other replica.
            let is_there = left > claim.extra_time(limits.silence);
            let is_long = quiet.lasted >= limits.silence.saturating_mul(2);
            if is_there && is_long && !replace(&mut says_why_not, true) {
                tracing::warn!(
                    node = %primary.id,
                    seconds,
                    "ironcache: the others still hear from the primary, so this replica does not take its place. Only \
                     the connection between these two seems to be broken"
                );
            }
        }
        next_attempt = replication.now().saturating_add(pause);
    }
}

/// The log says that this replica wants the place of its primary.
fn say_why(primary: &NodeEntry, seconds: u64, ahead: Option<Ahead>) {
    let node = &primary.id;
    if let Some(Ahead { replica, changes }) = ahead {
        let changes = Some(changes).filter(|&changes| changes < u64::MAX);
        tracing::warn!(
            %node,
            seconds,
            %replica,
            changes,
            "ironcache: the primary has not said anything for too long. Another replica has a newer copy than this one, \
             so this one only takes its place if that one does not"
        );
    } else {
        tracing::warn!(
            %node,
            seconds,
            "ironcache: the primary has not said anything for too long, so this replica wants to take its place"
        );
    }
}

/// Another replica of the same primary has a newer copy than this one.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Ahead {
    /// So many changes this one does not have.
    changes: u64,
    /// The id of the other one.
    replica: Box<str>,
}

/// Which of the other replicas of `primary` is the furthest ahead of this one. Only those count that could take the place of
/// the primary now. `own` is what this one has ([`missing`]), and `run` the last run with which the primary has served.
fn who_is_ahead(
    shard: &Rc<Shard>,
    others: &mut Asking,
    primary: &NodeEntry,
    own: Option<Point>,
    run: Option<u64>,
) -> Option<Ahead> {
    let replicas = shard.map.replicas_of(&primary.id).into_iter();
    let ahead = replicas.filter_map(|node| {
        if shard.map.is_self(&node.id) {
            return None;
        }
        let said = others.last_answer(shard, &node)?;
        let is_ready = said.is_fresh && !said.has.is_leaving;
        let copy = said.has.copy.filter(|_| is_ready)?;
        let (changes, replica) = (missing(own, copy, run), node.id);
        (changes > 0).then_some(Ahead { changes, replica })
    });
    ahead.max()
}

/// How many changes `other` has that `own` does not have. If they are from two runs, nobody can say that, and it could be
/// any number. `run` is the last run with which the primary has served. If `own` is `None`, then a part of that copy is
/// from this run, and the rest from one before.
fn missing(own: Option<Point>, other: Point, run: Option<u64>) -> u64 {
    let newness = own.map_or((false, u64::MAX, u64::MAX), |own| own.newness(run));
    if other.newness(run) <= newness {
        return 0;
    }
    let position = own
        .filter(|own| own.run == other.run)
        .map(|own| own.position);
    position.map_or(u64::MAX, |position| other.position - position)
}

/// What a replica sees of its primary.
#[derive(Debug, Clone, Copy)]
struct Seen {
    /// Nothing has come from it for so long.
    silence: Duration,
    /// So many changes are missing in the copy. `None`: it is not complete.
    lag: Option<u64>,
}

/// When a replica takes the place of its primary.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// It has heard nothing for so long. The primary itself says how long that is.
    silence: Duration,
    /// Its copy lacks no more changes than this. 0: that does not matter.
    lag: u64,
}

/// Whom a replica waits for: the number of its role, and the run with which its primary serves, as far as it knows.
type Whom = (u64, Option<u64>);

/// How long a replica has heard nothing from its primary.
#[derive(Debug)]
struct Quiet {
    whom: Whom,
    /// This is how long. Only the time counts in which this node was awake, and could see the rest of the cluster:
    /// otherwise it might be the one that is cut off.
    lasted: Duration,
    /// When it was looked at for the last time.
    looked: Monotonic,
}

impl Quiet {
    fn new() -> Self {
        Quiet {
            whom: (0, None),
            lasted: Duration::ZERO,
            looked: Monotonic::ZERO,
        }
    }

    /// Whether this is a reason to take the place of the primary. This has to be asked every [`LOOK`].
    fn is_too_long(
        &mut self,
        now: Monotonic,
        whom: Whom,
        seen: Option<Seen>,
        has_leader: bool,
        limits: Limits,
    ) -> bool {
        let since = now.saturating_duration_since(self.looked);
        self.looked = now;
        let Some(seen) = seen.filter(|_| whom == self.whom) else {
            // It has just begun, or there was no connection to the primary yet, or that one is back.
            self.whom = whom;
            self.lasted = Duration::ZERO;
            return false;
        };
        if seen.silence <= since + Duration::from_millis(1) {
            // Something has come since the last time.
            self.lasted = Duration::ZERO;
        } else if has_leader {
            self.lasted += since.min(2 * LOOK);
        }
        let is_close = |lag| limits.lag == 0 || lag <= limits.lag;
        has_leader && self.lasted >= limits.silence && seen.lag.is_some_and(is_close)
    }
}

#[cfg(test)]
mod tests {
    use super::super::PATIENCE;
    use super::super::made_up::{OtherNode, complete, held, listener, put, with_a_primary, write};
    use super::*;
    use crate::test_shard::{LONG, until};
    use crate::test_support::{PRIMARY, REPLICA, link_to_primary};
    use ironcache_cluster::SHORTEST_PATIENCE;
    use ironcache_raft::{EntryPayload, NodeId};
    use ironcache_repl::wire::{Has, Question};
    use ironcache_server::RaftHandle;
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio::task::spawn_local;

    const LIMITS: Limits = Limits {
        silence: Duration::from_secs(5),
        lag: 100,
    };

    /// A replica that has looked at its primary once in a while.
    struct Replica {
        quiet: Quiet,
        now: u64,
        heard: u64,
        lag: Option<u64>,
        has_leader: bool,
        /// The run of the primary.
        run: Option<u64>,
    }

    impl Replica {
        fn new() -> Self {
            let mut replica = Replica {
                quiet: Quiet::new(),
                now: 1_000_000,
                heard: 1_000_000,
                lag: Some(0),
                has_leader: true,
                run: None,
            };
            replica.look(0);
            replica
        }

        fn look(&mut self, after: u64) -> bool {
            self.now += after;
            let seen = Seen {
                silence: Duration::from_millis(self.now - self.heard),
                lag: self.lag,
            };
            let now = Monotonic::from_since_origin(Duration::from_millis(self.now));
            let (whom, has_leader) = ((3, self.run), self.has_leader);
            (self.quiet).is_too_long(now, whom, Some(seen), has_leader, LIMITS)
        }

        /// How long it takes until it wants to take the place of the primary, if that is less than a minute.
        fn waits(&mut self) -> Option<u64> {
            let began = self.now;
            while self.now < began + 60_000 {
                if self.look(100) {
                    return Some(self.now - began);
                }
            }
            None
        }
    }

    #[test]
    fn a_node_does_not_remove_its_data_because_of_a_role_that_is_over() {
        with_a_primary(|shard, primary| async move {
            write(&shard, "a");
            spawn_local(run(Rc::clone(&shard)));
            let is_passive = || shard.store().borrow().is_passive();
            until(is_passive).await;
            // This has happened long ago, and the node hears of it only now.
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
            until(|| !is_passive()).await;
            assert_eq!(held(&shard), ["a=0"]);

            // Here it is not over so soon.
            shard.map.fail_over(REPLICA, PRIMARY, None).unwrap();
            let mut source = primary.accept().await;
            assert!(is_passive());
            assert_eq!(held(&shard), ["a=0"]);
            source.welcome(1, 1, false).await;
            source.send(&[put("b", "1"), complete(1)]).await;
            source.arrives(1).await;
            assert_eq!(held(&shard), ["b=1"]);
            // When it takes the place of its primary, it goes on with what it has.
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
            source.until_closed().await;
            until(|| !is_passive()).await;
            assert_eq!(held(&shard), ["b=1"]);
        });
    }

    #[test]
    fn a_replica_that_is_about_to_stop_does_not_copy() {
        with_a_primary(|shard, primary| async move {
            spawn_local(run(Rc::clone(&shard)));
            let mut source = primary.accept().await;
            source.welcome(1, 1, false).await;
            source.send(&[put("a", "1"), complete(1)]).await;
            source.arrives(1).await;
            let leaving = shard.replication.leave();
            source.until_closed().await;
            let another = timeout(CERTAIN + 5 * LOOK, primary.accept()).await;
            assert!(another.is_err(), "it does not begin again");
            assert_eq!(held(&shard), ["a=1"]);

            // It stays after all.
            drop(leaving);
            let mut source = primary.accept().await;
            source.welcome(1, 2, false).await;
            source.send(&[put("b", "1"), complete(2)]).await;
            source.arrives(2).await;
            assert_eq!(held(&shard), ["b=1"]);
        });
    }

    #[test]
    fn a_replica_that_is_about_to_stop_does_not_take_over() {
        with_a_primary(|shard, _primary| async move {
            let asked = Arc::new(AtomicUsize::new(0));
            let mut shard = Rc::into_inner(shard).unwrap();
            shard.ctx.raft = Some(RaftHandle::that_decides(NodeId(1), {
                let asked = Arc::clone(&asked);
                move |_| {
                    asked.fetch_add(1, Ordering::Relaxed);
                    ProposeOutcome::NotLeader
                }
            }));
            // It has everything from its primary, which says nothing.
            let link = link_to_primary(&shard.ctx);
            link.begin();
            link.complete(1, shard.replication.now());
            let shard = Rc::new(shard);
            let leaving = shard.replication.leave();
            spawn_local(keep_watch(Rc::clone(&shard)));
            sleep(SHORTEST_PATIENCE + Duration::from_secs(1)).await;
            assert_eq!(asked.load(Ordering::Relaxed), 0);
            drop(leaving);
            until(|| asked.load(Ordering::Relaxed) > 0).await;
        });
    }

    /// Another replica of the same primary.
    struct OtherReplica {
        /// What it answers if somebody asks how much it has. `None`: nothing.
        says: Rc<Cell<Option<Has>>>,
        /// What this replica has said since then, whenever it wanted the place of the primary.
        claims: UnboundedReceiver<Claim>,
    }

    impl OtherReplica {
        /// It has so many changes, and may be about to stop.
        fn has(&self, position: u64, is_leaving: bool) {
            let copy = Some(Point { run: 0, position });
            self.says.set(Some(Has { copy, is_leaving }));
        }

        /// Whether this replica says next that the other one should have the place first.
        async fn is_first(&mut self) -> bool {
            let claim = timeout(LONG, self.claims.recv()).await;
            claim.expect("nobody wants the place").unwrap().others_first
        }

        /// Go on until this replica says that. It has to notice it before it forgets what the other one has said.
        async fn until_first(&mut self, is_first: bool) {
            let looking = async { while self.is_first().await != is_first {} };
            let in_time = timeout(PATIENCE / 2, looking).await;
            assert!(in_time.is_ok(), "it does not say {is_first}");
        }
    }

    /// `test` runs next to a replica that has 100 changes of its primary, which does not say anything any more. The replica
    /// may lack so many changes. There is another one, which has `position` changes at first. The leader does not agree to
    /// anything.
    fn with_another_replica(
        lag: u64,
        position: u64,
        test: impl AsyncFnOnce(OtherReplica) + Send + 'static,
    ) {
        with_a_primary(move |shard, _primary| async move {
            const OTHER: &str = "cccccccccccccccccccccccccccccccccccccccc";
            let (listener, port) = listener();
            let (id, host) = (OTHER.into(), "127.0.0.1".into());
            shard.map.meet(NodeEntry { id, host, port });
            shard.map.set_primary(OTHER, PRIMARY).unwrap();

            let mut shard = Rc::into_inner(shard).unwrap();
            let (claimed, claims) = unbounded_channel();
            shard.ctx.boot.replica_max_lag = lag;
            shard.ctx.raft = Some(RaftHandle::that_decides(NodeId(1), move |command| {
                let EntryPayload::Config(ConfigCmd::FailOver { on_its_own, .. }) = command else {
                    panic!("{command:?}");
                };
                let _ = claimed.send(on_its_own.unwrap());
                ProposeOutcome::TooEarly(LOOK)
            }));
            let link = link_to_primary(&shard.ctx);
            link.begin();
            link.complete(100, shard.replication.now());

            let says = Rc::new(Cell::new(None));
            let other = OtherReplica {
                says: Rc::clone(&says),
                claims,
            };
            other.has(position, false);
            spawn_local(OtherNode::new(listener).answers(move |question| {
                assert_eq!(question, Question::CopyOf(PRIMARY.to_owned()));
                says.get()
            }));
            spawn_local(keep_watch(Rc::new(shard)));
            test(other).await;
        });
    }

    #[test]
    fn a_replica_lets_one_with_a_newer_copy_go_first() {
        with_another_replica(0, 101, async |mut other| {
            // It has asked in time, so it knows that from the beginning.
            assert!(other.is_first().await);
            other.has(100, false);
            other.until_first(false).await;
            other.has(150, false);
            other.until_first(true).await;
            // Whoever is about to stop does not take over.
            other.has(150, true);
            other.until_first(false).await;
            other.has(150, false);
            other.until_first(true).await;
            // It is not there any more.
            other.says.set(None);
            other.until_first(false).await;
        });
    }

    #[test]
    fn a_replica_does_not_take_over_if_another_one_has_much_more() {
        with_another_replica(10, 111, async |mut other| {
            let wants = SHORTEST_PATIENCE + Duration::from_secs(1);
            let claim = timeout(wants, other.is_first()).await;
            assert!(claim.is_err(), "it lacks 11 changes, and says {claim:?}");
            other.has(110, false);
            assert!(other.is_first().await);
        });
    }

    #[test]
    fn a_copy_of_the_last_run_is_newer_than_any_other() {
        let point = |(run, position)| Point { run, position };
        for (own, other, expected) in [
            (Some((5, 7)), (5, 7), 0),
            (Some((5, 7)), (5, 6), 0),
            (Some((5, 7)), (5, 9), 2),
            // The primary has served in the run 5 last. How much that was, nobody knows.
            (Some((4, 900)), (5, 1), u64::MAX),
            (Some((5, 1)), (4, 900), 0),
            (Some((3, 900)), (4, 1), u64::MAX),
            // The clock was wrong at some time.
            (Some((6, 900)), (5, 1), u64::MAX),
            // It was about to copy everything again.
            (None, (5, 1), u64::MAX),
            (None, (4, 900), 0),
        ] {
            let found = missing(own.map(point), point(other), Some(5));
            assert_eq!(found, expected, "{own:?} {other:?}");
        }
    }

    #[test]
    fn a_replica_takes_over_if_it_hears_nothing_for_too_long() {
        assert_eq!(Replica::new().waits(), Some(5100));
        // Everything that it hears starts the time again.
        let mut replica = Replica::new();
        for _ in 0..100 {
            assert!(!replica.look(100));
            replica.heard = replica.now;
        }
        for _ in 0..40 {
            assert!(!replica.look(100));
        }
        replica.heard = replica.now;
        assert_eq!(replica.waits(), Some(5100));
    }

    #[test]
    fn a_replica_that_is_cut_off_does_not_take_over() {
        let mut replica = Replica::new();
        replica.has_leader = false;
        assert_eq!(replica.waits(), None);
        // When it is back, the primary has as much time as always.
        replica.has_leader = true;
        assert!(!replica.look(100));
        replica.heard = replica.now;
        assert_eq!(replica.waits(), Some(5100));

        // While the nodes elect a new leader, the time stands still.
        let mut replica = Replica::new();
        for look in 0..51 {
            replica.has_leader = look < 21;
            assert!(!replica.look(100));
        }
        replica.has_leader = true;
        assert_eq!(replica.waits(), Some(3000));
    }

    #[test]
    fn a_primary_that_serves_again_gets_its_time() {
        let mut replica = Replica::new();
        for _ in 0..50 {
            assert!(!replica.look(100));
        }
        // It has just said so, and there is no connection yet.
        replica.run = Some(1);
        assert!(!replica.look(100));
        assert_eq!(replica.waits(), Some(5000));
    }

    #[test]
    fn a_replica_that_was_busy_itself_does_not_take_over() {
        let mut replica = Replica::new();
        for _ in 0..20 {
            assert!(!replica.look(60_000));
        }
        replica.heard = replica.now + 50;
        assert_eq!(replica.waits(), Some(5100));
    }

    #[test]
    fn a_replica_without_the_data_does_not_take_over() {
        for lag in [None, Some(101)] {
            let mut replica = Replica::new();
            replica.lag = lag;
            assert_eq!(replica.waits(), None);
            replica.lag = Some(100);
            assert_eq!(replica.waits(), Some(100));
        }
        let mut quiet = Quiet::new();
        for second in 0..100 {
            let now = Monotonic::from_since_origin(Duration::from_secs(second));
            assert!(!quiet.is_too_long(now, (3, None), None, true, LIMITS));
        }
    }
}

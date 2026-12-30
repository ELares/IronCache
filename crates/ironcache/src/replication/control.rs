// SPDX-License-Identifier: MIT OR Apache-2.0
//! What this node does with its data because of its role: the slot map says who has a copy of whom.

use std::mem::replace;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use ironcache_cluster::NodeEntry;
use ironcache_config::Config;
use ironcache_env::Monotonic;
use ironcache_raft::{Claim, ConfigCmd, ProposeOutcome};
use ironcache_repl::status::Point;
use ironcache_repl::wire::Past;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

use super::asking::Asking;
use super::target::{self, What};
use super::{LOOK, Shard, history, import, source};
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
        let now = shard.replication.now();
        let has_copies = source::end_all(now);
        store.borrow_mut().set_passive(true);
        if has_copies {
            // Others have copies of this node, and its primary is one of them. So this shard does not have to begin from scratch.
            let mut store = store.borrow_mut();
            let position = store.changes().load(Ordering::Relaxed);
            let has = Past::new(shard.replication.run(), vec![(shard.index, position)]);
            history::with(|history| history.was_primary(&mut store, now, &has));
        }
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
    let mut logged = Logged::default();
    let mut next_attempt = replication.now();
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
        let limits = Limits::new(boot, shard.map.patience_of(&primary.id));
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
            age: copy.age(now),
            lag: copy.lag().max(missing),
        });
        let has_leader = raft.leader_id().is_some();
        let whom = (role.number, run);
        let is_too_long = quiet.is_too_long(now, whom, seen, has_leader, limits);
        if quiet.lasted < limits.silence {
            logged = Logged::default();
        }
        // For so long nobody else has heard from the primary either.
        let silence = raft.silence_of(&primary.id);
        let age = seen.and_then(|seen| seen.age);
        let Some((age, silence)) = age.zip(silence).filter(|_| is_too_long) else {
            continue;
        };
        let next = limits.next(quiet.lasted, silence, age, ahead.is_some());
        match next {
            _ if replication.is_leaving() => {}
            Next::Wait => {}
            Next::OthersHearIt { is_too_old } => {
                logged.others_hear_it(&primary, quiet.lasted, is_too_old);
            }
            Next::IsTooOld => logged.is_too_old(&primary, age.saturating_sub(silence)),
            Next::Claim(_) if now < next_attempt => {}
            Next::Claim(claim) => {
                logged.claims(claim, &primary, quiet.lasted, ahead);
                let take_over = ConfigCmd::FailOver {
                    from: primary.id.into(),
                    to: shard.map.me().id.into(),
                    run,
                    on_its_own: Some(claim),
                };
                // If the others do not agree, there is another attempt.
                let mut pause = NEXT_ATTEMPT;
                if let ProposeOutcome::TooEarly(left) = raft.propose(take_over).await {
                    // The node that leads the cluster has heard from the primary a little later than this one, or it
                    // does not lead for long enough to tell, or it waits for another replica.
                    pause = pause.min(left);
                }
                next_attempt = replication.now().saturating_add(pause);
            }
        }
    }
}

/// What the log says already about the silence of the primary. It says everything only once.
#[derive(Debug, Default)]
struct Logged {
    claim: Option<Claim>,
    /// Whether the copy was too old by then.
    others_hear_it: Option<bool>,
    is_too_old: bool,
}

impl Logged {
    /// This replica wants the place of its primary. It says why, and again only if that changes.
    fn claims(&mut self, claim: Claim, primary: &NodeEntry, quiet: Duration, ahead: Option<Ahead>) {
        if self.claim.replace(claim) == Some(claim) {
            return;
        }
        let (node, seconds) = (&primary.id, quiet.as_secs());
        if let Some(Ahead { replica, changes }) = ahead {
            let changes = Some(changes).filter(|&changes| changes < u64::MAX);
            tracing::warn!(
                %node,
                seconds,
                %replica,
                changes,
                "ironcache: the primary has not said anything for too long. Another replica has a newer copy than this \
                 one, so this one only takes its place if that one does not"
            );
        } else {
            tracing::warn!(
                %node,
                seconds,
                "ironcache: the primary has not said anything for too long, so this replica wants to take its place"
            );
        }
    }

    /// Only this node does not hear from the primary.
    fn others_hear_it(&mut self, primary: &NodeEntry, quiet: Duration, is_too_old: bool) {
        if self.others_hear_it.replace(is_too_old) == Some(is_too_old) {
            return;
        }
        let (node, seconds) = (&primary.id, quiet.as_secs());
        if is_too_old {
            tracing::warn!(
                %node,
                seconds,
                "ironcache: the others still hear from the primary, but this replica has not got anything from it for so \
                 long that it does not take its place on its own any more. Only the connection between these two seems to \
                 be broken"
            );
        } else {
            tracing::warn!(
                %node,
                seconds,
                "ironcache: the others still hear from the primary, so this replica does not take its place. Only the \
                 connection between these two seems to be broken"
            );
        }
    }

    /// The primary is gone, and the copy was so old by then.
    fn is_too_old(&mut self, primary: &NodeEntry, age: Duration) {
        if !replace(&mut self.is_too_old, true) {
            tracing::error!(
                node = %primary.id,
                seconds = age.as_secs(),
                "ironcache: the primary is gone, but it had gone on for too long without this replica, so this one does \
                 not take its place on its own. If its old copy is better than none, send it CLUSTER FAILOVER FORCE"
            );
        }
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
    /// So long ago the copy had everything. `None`: it is not complete.
    age: Option<Duration>,
    /// So many changes are missing in it.
    lag: u64,
}

/// When a replica takes the place of its primary.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// It has heard nothing for so long. The primary itself says how long that is.
    silence: Duration,
    /// Its copy lacks no more changes than this. 0: that does not matter.
    lag: u64,
    /// The copy was not older than this when the primary was last well.
    age: Duration,
}

/// What a replica does that has not heard from its primary for too long.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// It wants to take its place.
    Claim(Claim),
    /// Only this node does not hear from the primary. If that one fails now, the copy may be too old for its place.
    OthersHearIt { is_too_old: bool },
    /// The primary is gone, and nobody else has taken its place either. But the copy is too old for that.
    IsTooOld,
    /// Nothing yet.
    Wait,
}

impl Limits {
    /// `patience` is that of the primary.
    fn new(boot: &Config, patience: Duration) -> Self {
        let age = match boot.failover_max_age_secs {
            0 => Duration::MAX,
            seconds => Duration::from_secs(seconds).max(patience),
        };
        Limits {
            silence: patience,
            lag: boot.replica_max_lag,
            age,
        }
    }

    /// What a replica does with a copy that is so old, if it has heard nothing from its primary for `quiet`, and nobody
    /// else for `silence`. Another replica may have a newer copy.
    fn next(self, quiet: Duration, silence: Duration, age: Duration, others_first: bool) -> Next {
        // What the primary has done since is lost if this replica takes its place.
        let is_too_old = age.saturating_sub(silence) > self.age;
        if silence.saturating_add(IN_GOOD_TIME) < self.silence {
            // The others would not agree. But it may have failed just now.
            let is_long = is_too_old || quiet >= self.silence.saturating_mul(2);
            if is_long {
                Next::OthersHearIt { is_too_old }
            } else {
                Next::Wait
            }
        } else if !is_too_old {
            Next::Claim(Claim { others_first })
        } else {
            // Another replica takes its place, if there is one with a newer copy.
            let last = Claim { others_first: true }.extra_time(self.silence);
            let is_over = silence > self.silence.saturating_add(last);
            if is_over { Next::IsTooOld } else { Next::Wait }
        }
    }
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
        if since > IN_GOOD_TIME {
            // This node stood still, and what the other replicas have said is old by now. It has to ask them once more.
            self.lasted = (self.lasted).min(limits.silence.saturating_sub(IN_GOOD_TIME));
        }
        let is_close = limits.lag == 0 || seen.lag <= limits.lag;
        has_leader && self.lasted >= limits.silence && seen.age.is_some() && is_close
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::{
        OtherNode, complete, gone, held, listener, put, session, with_a_primary, write,
    };
    use super::super::source::tests::Target;
    use super::super::{PATIENCE, unix_now};
    use super::*;
    use crate::test_shard::{LONG, until};
    use crate::test_support::{PRIMARY, REPLICA, link_to_primary};
    use ironcache_cluster::SHORTEST_PATIENCE;
    use ironcache_raft::{EntryPayload, NodeId};
    use ironcache_repl::wire::{Has, Question};
    use ironcache_server::RaftHandle;
    use ironcache_storage::{Keyspace as _, Store as _};
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio::task::spawn_local;

    const LIMITS: Limits = Limits {
        silence: Duration::from_secs(5),
        lag: 100,
        age: Duration::from_secs(60),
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
                age: self.lag.map(|_| Duration::ZERO),
                lag: self.lag.unwrap_or_default(),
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
            assert_eq!(source.hello.past, None, "nobody has a copy of this");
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

    /// A node was a primary, and one of its replicas has its place now. When that one has said for the last time how much it
    /// has, there were 10 changes. After that came one more, then the `last` thing that happened, and two more. The other
    /// one lacks so many of all changes. These are the keys that the old primary names then. `None`: it begins from scratch.
    fn an_old_primary_goes_on(
        last: fn(&Shard),
        missing: u64,
        names: Option<&'static [&'static str]>,
    ) {
        with_a_primary(move |shard, primary| async move {
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
            spawn_local(run(Rc::clone(&shard)));
            for n in 0..10 {
                write(&shard, &n.to_string());
            }
            let mut replica = Target::new(&shard.ctx, 0, 1).of_node(PRIMARY);
            assert_eq!(replica.connect().await, Ok(false));
            assert_eq!(replica.unit().await.len(), 10);
            write(&shard, "1");
            while !replica.take_next().await {}
            last(&shard);
            write(&shard, "3");
            write(&shard, "x");
            let mut has = held(&shard);
            let changes = shard.store().borrow().changes().load(Ordering::Relaxed);
            let own = |position| Past::new(shard.replication.run(), vec![(0, position)]);

            shard.map.fail_over(REPLICA, PRIMARY, None).unwrap();
            // The connection with it may be gone before this shard has heard of that.
            drop(replica);
            let mut source = primary.accept().await;
            assert_eq!(source.hello.past, Some(own(changes)));
            let says = source.has_had(1, own(changes - missing), session(1)).await;
            let owned = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
            assert_eq!(says, names.map(owned));
            if says.is_none() {
                has.clear();
                source = primary.accept().await;
                assert_eq!(source.hello.past, None);
                source.welcome(1, 1, false).await;
                until(|| held(&shard).is_empty()).await;
                assert!(!source::end_all(shard.replication.now()), "it knows them");
            }
            let unit = [put("1", "1"), put("2", "2"), gone("x"), complete(3)];
            source.send(&unit).await;
            source.arrives(3).await;
            has.retain(|item| !["1=0", "2=0", "x=0"].contains(&&**item));
            has.extend(["1=1", "2=2"].map(str::to_owned));
            has.sort_unstable();
            assert_eq!(held(&shard), has);
            // It only takes notes for whoever comes after this primary.
            assert_eq!(shard.store().borrow().followers(), 1);
        });
    }

    #[test]
    fn an_old_primary_goes_on_with_what_it_has() {
        let deletes = |shard: &Shard| {
            assert!(shard.store().borrow_mut().delete(0, b"2", unix_now()));
        };
        an_old_primary_goes_on(deletes, 0, Some(&[]));
        for missing in [1, 4] {
            an_old_primary_goes_on(deletes, missing, Some(&["0 1", "0 2", "0 3", "0 x"]));
        }
        // That can't be, because it has said that it has more.
        an_old_primary_goes_on(deletes, 5, None);
    }

    #[test]
    fn an_old_primary_begins_from_scratch_if_nobody_knows_what_the_other_one_lacks() {
        let empties = |shard: &Shard| {
            shard.store().borrow_mut().flush_db(0);
        };
        an_old_primary_goes_on(empties, 0, Some(&[]));
        an_old_primary_goes_on(empties, 3, None);
        // These are too many to remember their names.
        let writes_a_lot = |shard: &Shard| {
            for n in 0..60_000 {
                write(shard, &format!("one of many {n}"));
            }
        };
        an_old_primary_goes_on(writes_a_lot, 1, None);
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

    #[test]
    fn a_replica_does_not_take_over_while_the_others_hear_from_the_primary() {
        with_a_primary(|shard, _primary| async move {
            let asked = Arc::new(AtomicUsize::new(0));
            let mut shard = Rc::into_inner(shard).unwrap();
            let raft = RaftHandle::that_decides(NodeId(1), {
                let asked = Arc::clone(&asked);
                move |_| {
                    asked.fetch_add(1, Ordering::Relaxed);
                    ProposeOutcome::NotLeader
                }
            });
            shard.ctx.raft = Some(raft.clone());
            let link = link_to_primary(&shard.ctx);
            link.begin();
            link.complete(1, shard.replication.now());
            spawn_local(keep_watch(Rc::new(shard)));
            let looking = async {
                loop {
                    raft.is_well_for_test(PRIMARY);
                    sleep(LOOK).await;
                }
            };
            let time = SHORTEST_PATIENCE + Duration::from_secs(1);
            let _: Result<(), _> = timeout(time, looking).await;
            // Now they do not hear from it any more either, but this node does not know that.
            raft.cut_off_for_test(true);
            sleep(SHORTEST_PATIENCE).await;
            assert_eq!(asked.load(Ordering::Relaxed), 0);
            raft.cut_off_for_test(false);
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
                let (asked, of) = (OTHER.to_owned(), PRIMARY.to_owned());
                assert_eq!(question, Question::CopyOf { asked, of });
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
    fn a_replica_that_stood_still_asks_the_others_once_more() {
        with_another_replica(0, 100, async |mut other| {
            assert!(!other.is_first().await);
            // Meanwhile the primary goes on, and the other one gets everything.
            other.has(200, false);
            std::thread::sleep(IN_GOOD_TIME + 5 * LOOK);
            while other.claims.try_recv().is_ok() {}
            assert!(other.is_first().await);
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
    fn a_replica_does_not_take_over_if_its_copy_was_too_old() {
        let first = Next::Claim(Claim {
            others_first: false,
        });
        let others_hear_it = |is_too_old| Next::OthersHearIt { is_too_old };
        for (quiet, silence, age, expected) in [
            // The others have not heard from the primary for as long as this one.
            (5, 5, 5, first),
            // Whether that is long enough is up to the leader.
            (5, 4, 5, first),
            // It has gone on without this one, but not for long.
            (70, 10, 70, first),
            (71, 10, 71, Next::Wait),
            // It is still there.
            (5, 0, 5, Next::Wait),
            (9, 3, 9, Next::Wait),
            (10, 3, 10, others_hear_it(false)),
            (60, 0, 60, others_hear_it(false)),
            (61, 0, 61, others_hear_it(true)),
            // Then it fails. Somebody else may have a newer copy.
            (3605, 5, 3605, Next::Wait),
            (3612, 12, 3612, Next::Wait),
            (3613, 13, 3613, Next::IsTooOld),
            // This node stood still, so its copy is older than it seemed to be.
            (5, 5, 65, first),
            (5, 5, 66, Next::Wait),
            (5, 0, 61, others_hear_it(true)),
        ] {
            let [quiet, silence, age] = [quiet, silence, age].map(Duration::from_secs);
            let next = LIMITS.next(quiet, silence, age, false);
            assert_eq!(next, expected, "{quiet:?} {silence:?} {age:?}");
        }
        // Nobody knows for how long the primary has been gone.
        let hour = Duration::from_secs(3600);
        let next = LIMITS.next(hour, Duration::MAX, hour, true);
        assert_eq!(next, Next::Claim(Claim { others_first: true }));
    }

    #[test]
    fn a_copy_may_be_as_old_as_the_setting_says() {
        for (setting, patience, expected) in [
            (60, 5, Duration::from_secs(60)),
            // The primary may be away for so long anyway.
            (1, 5, Duration::from_secs(5)),
            (0, 5, Duration::MAX),
        ] {
            let config = Config {
                failover_max_age_secs: setting,
                ..Config::default()
            };
            let limits = Limits::new(&config, Duration::from_secs(patience));
            assert_eq!(limits.age, expected, "{setting}");
        }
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
        for _ in 0..100 {
            assert!(!replica.look(60_000));
        }
        replica.heard = replica.now + 50;
        assert_eq!(replica.waits(), Some(5100));
        // It was about to take over. Now it needs a second for new answers of the other replicas.
        assert!(!replica.look(60_000));
        assert_eq!(replica.waits(), Some(1000));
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

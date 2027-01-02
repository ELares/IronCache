// SPDX-License-Identifier: MIT OR Apache-2.0
//! What this node does with its data because of its role: the slot map says who has a copy of whom.

use std::mem::replace;
use std::rc::Rc;
use std::time::Duration;

use ironcache_cluster::NodeEntry;
use ironcache_config::Config;
use ironcache_env::Monotonic;
use ironcache_raft::{Claim, ConfigCmd, ProposeOutcome};
use ironcache_raft_net::AGREES_EARLIER;
use ironcache_repl::status::Point;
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
            let has = shard.own().now(&store);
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
    let mut watch = Watch::new();
    // It asks them while nobody hears from its primary, and since then.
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
            others = None;
            continue;
        };
        let run = shard.map.run_of(&primary.id);
        let limits = Limits::new(boot, shard.map.patience_of(&primary.id));
        let watched = watch.lasts((role.number, run), now);
        // If nobody leads the cluster, then nobody knows that either.
        let silence = raft.silence_of(&primary.id);
        let silence = silence.filter(|_| raft.leader_id().is_some());
        let is_soon = silence.is_some_and(|silence| limits.is_soon(silence));
        if watched.is_zero() || !is_soon {
            // What they have said before is old by the time that it matters.
            others = None;
        }
        // `None`: it has not been connected with this primary since it was started.
        let own = replication.own(role.number);
        let (asked, ahead) = if is_soon {
            let begin = || (now, Asking::about(&primary.id, ASK_AGAIN));
            let (since, others) = others.get_or_insert_with(begin);
            let point = own.as_ref().and_then(|own| own.point());
            let ahead = who_is_ahead(&shard, others, &primary, point, run);
            (now.saturating_duration_since(*since), ahead)
        } else {
            (Duration::ZERO, None)
        };
        let missing = ahead.as_ref().map_or(0, |ahead| ahead.changes);
        let seen = Seen {
            silence: own.as_ref().map_or(Duration::MAX, |own| own.silence(now)),
            watched,
            age: own.as_ref().and_then(|own| own.age(now)),
            lag: own.map_or(0, |own| own.lag()).max(missing),
            asked,
        };
        if limits.is_well(seen, silence) {
            logged = Logged::default();
        }
        match limits.next(seen, silence, ahead.is_some()) {
            _ if replication.is_leaving() => {}
            Next::Wait => {}
            Next::OthersHearIt { is_too_old } => {
                logged.others_hear_it(&primary, seen.quiet(), is_too_old);
            }
            Next::NotOnItsOwn(why) => logged.not_on_its_own(&primary, silence, why),
            Next::Claim(_) if now < next_attempt => {}
            Next::Claim(claim) => {
                logged.claims(claim, &primary, silence, ahead);
                let take_over = ConfigCmd::FailOver {
                    from: primary.id.into(),
                    to: shard.map.me().id.into(),
                    run,
                    on_its_own: Some(claim),
                };
                // If the others do not agree, there is another attempt.
                let mut pause = NEXT_ATTEMPT;
                if let ProposeOutcome::TooEarly(left) = raft.propose(take_over).await {
                    // The node that leads the cluster has heard from the primary a little later than this one knows, or it
                    // does not lead for long enough to tell, or it waits for another replica. Or the leader is just changing.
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
    not_on_its_own: bool,
}

impl Logged {
    /// This replica wants the place of its primary. It says why, and again only if that changes.
    fn claims(
        &mut self,
        claim: Claim,
        primary: &NodeEntry,
        silence: Option<Duration>,
        ahead: Option<Ahead>,
    ) {
        if self.claim.replace(claim) == Some(claim) {
            return;
        }
        let node = &primary.id;
        let seconds = seconds_of(silence);
        if let Some(Ahead { replica, changes }) = ahead {
            let changes = if_known(changes);
            tracing::warn!(
                %node,
                seconds,
                %replica,
                changes,
                "ironcache: nobody has heard from the primary for too long. Another replica has a newer copy than this one, \
                 so this one only takes its place if that one does not"
            );
        } else {
            tracing::warn!(
                %node,
                seconds,
                "ironcache: nobody has heard from the primary for too long, so this replica wants to take its place"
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

    /// The primary is gone, and nobody has its place, this replica neither.
    fn not_on_its_own(&mut self, primary: &NodeEntry, silence: Option<Duration>, why: WhyNot) {
        if replace(&mut self.not_on_its_own, true) {
            return;
        }
        let (node, seconds) = (&primary.id, seconds_of(silence));
        match why {
            WhyNot::IsTooOld { missed } => tracing::error!(
                %node,
                seconds = missed.as_secs(),
                "ironcache: the primary is gone, but it had gone on for too long without this replica, so this one does \
                 not take its place on its own. If its old copy is better than none, send it CLUSTER FAILOVER FORCE"
            ),
            WhyNot::LacksTooMuch { changes } => tracing::error!(
                %node,
                seconds,
                changes = if_known(changes),
                "ironcache: the primary is gone, but this replica lacks more changes than replica_max_lag allows, so it \
                 does not take its place on its own. If its copy is better than none, send it CLUSTER FAILOVER FORCE"
            ),
            WhyNot::IsNotComplete => tracing::warn!(
                %node,
                seconds,
                "ironcache: nobody has heard from the primary for too long, but this replica has no complete copy, so it \
                 does not take its place on its own"
            ),
        }
    }
}

/// For so many seconds nobody has heard from a primary. `None`: it may have been gone since before anybody has looked.
fn seconds_of(silence: Option<Duration>) -> Option<u64> {
    let silence = silence.filter(|&silence| silence < Duration::MAX);
    silence.map(|silence| silence.as_secs())
}

/// So many changes are missing, if anybody can say that.
fn if_known(changes: u64) -> Option<u64> {
    Some(changes).filter(|&changes| changes < u64::MAX)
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

/// What a replica sees of its primary, and of the other replicas.
#[derive(Debug, Clone, Copy)]
struct Seen {
    /// Nothing has come from it to this node for so long.
    silence: Duration,
    /// For so long this node has had an eye on it without a break ([`Watch`]).
    watched: Duration,
    /// So long ago the copy had everything. `None`: it is not complete.
    age: Option<Duration>,
    /// So many changes are missing in it.
    lag: u64,
    /// For so long it has asked the others how much they have.
    asked: Duration,
}

impl Seen {
    /// For how long nothing has come from the primary although this node was there.
    fn quiet(self) -> Duration {
        self.silence.min(self.watched)
    }
}

/// When a replica takes the place of its primary.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// How long the others wait for the primary. It says that itself.
    patience: Duration,
    /// Nobody has heard for so long that it is well. The leader of the cluster agrees as soon as that is so.
    silence: Duration,
    /// Its copy lacks no more changes than this. 0: that does not matter.
    lag: u64,
    /// The copy was not older than this when the primary was last well.
    age: Duration,
}

/// What a replica does next because of its primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// It wants to take its place.
    Claim(Claim),
    /// Only this node does not hear from the primary. If that one fails now, the copy may be too old for its place.
    OthersHearIt { is_too_old: bool },
    /// The primary is gone, and nobody else has taken its place either. But this replica is not good enough for that.
    NotOnItsOwn(WhyNot),
    /// Nothing yet.
    Wait,
}

/// Why a replica does not take the place of its primary unless somebody tells it to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WhyNot {
    /// The primary had gone on without it for so long.
    IsTooOld { missed: Duration },
    /// So many changes are missing in its copy. `u64::MAX`: nobody knows how many.
    LacksTooMuch { changes: u64 },
    /// It was started again since it had a complete copy, or it has never had one.
    IsNotComplete,
}

impl Limits {
    /// `patience` is that of the primary.
    fn new(boot: &Config, patience: Duration) -> Self {
        let age = match boot.failover_max_age_secs {
            0 => Duration::MAX,
            seconds => Duration::from_secs(seconds).max(patience),
        };
        Limits {
            patience,
            silence: patience.saturating_sub(AGREES_EARLIER),
            lag: boot.replica_max_lag,
            age,
        }
    }

    /// Nobody has heard for `silence` that the primary is well. Is it time to ask the other replicas how much they have?
    fn is_soon(self, silence: Duration) -> bool {
        silence.saturating_add(IN_GOOD_TIME) >= self.silence
    }

    /// Whether the primary is there, for this node as well as for the others.
    fn is_well(self, seen: Seen, silence: Option<Duration>) -> bool {
        seen.quiet() < self.patience && silence.is_some_and(|silence| silence < self.silence)
    }

    /// What a replica does that sees this, if nobody in the cluster has heard for `silence` that the primary is well. `None`:
    /// this node does not know that now. Another replica may have a newer copy.
    ///
    /// Whether anything comes from the primary to this node does not matter for its place. If the others don't hear that it is
    /// well, it does not serve anything any more.
    fn next(self, seen: Seen, silence: Option<Duration>, others_first: bool) -> Next {
        let Some(silence) = silence else {
            return Next::Wait;
        };
        // What the primary has done since is lost if this replica takes its place.
        let missed = seen.age.map(|age| age.saturating_sub(silence));
        let is_too_old = missed.is_some_and(|missed| missed > self.age);
        if silence < self.silence {
            // The others would not agree. But it may have failed just now, or this node may have only just lost it.
            let long = if is_too_old { 1 } else { 2 };
            return if missed.is_some() && seen.quiet() >= self.patience.saturating_mul(long) {
                Next::OthersHearIt { is_too_old }
            } else {
                Next::Wait
            };
        }
        let why_not = match missed {
            None => WhyNot::IsNotComplete,
            Some(missed) if is_too_old => WhyNot::IsTooOld { missed },
            _ if seen.asked < IN_GOOD_TIME => return Next::Wait,
            _ if self.lag > 0 && seen.lag > self.lag => {
                let changes = seen.lag;
                WhyNot::LacksTooMuch { changes }
            }
            _ => return Next::Claim(Claim { others_first }),
        };
        // Another replica takes its place, if there is one that can. And when the whole cluster has just been started, the
        // primary may only need a moment longer than the others.
        let last = Claim { others_first: true }.extra_time();
        if seen.asked > last.saturating_add(IN_GOOD_TIME) {
            Next::NotOnItsOwn(why_not)
        } else {
            Next::Wait
        }
    }
}

/// Whom a replica has an eye on: the number of its role, and the run with which its primary serves, as far as it knows.
type Whom = (u64, Option<u64>);

/// Since when a replica has had an eye on its primary without a break.
#[derive(Debug)]
struct Watch {
    whom: Whom,
    since: Monotonic,
    /// When it has looked for the last time.
    looked: Monotonic,
}

impl Watch {
    fn new() -> Self {
        Watch {
            whom: (0, None),
            since: Monotonic::ZERO,
            looked: Monotonic::ZERO,
        }
    }

    /// For how long that is so by `now`. This has to be asked every [`LOOK`]. It begins anew for another primary, if the
    /// primary serves again after it was started again, and if this node stood still in between.
    fn lasts(&mut self, whom: Whom, now: Monotonic) -> Duration {
        let last = replace(&mut self.looked, now);
        let stood_still = now.saturating_duration_since(last) > IN_GOOD_TIME;
        if stood_still || self.whom != whom {
            (self.whom, self.since) = (whom, now);
        }
        now.saturating_duration_since(self.since)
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
    use crate::test_log::begin_log;
    use crate::test_shard::{LONG, until};
    use crate::test_support::{PRIMARY, REPLICA, link_to_primary};
    use ironcache_cluster::SHORTEST_PATIENCE;
    use ironcache_raft::{EntryPayload, NodeId};
    use ironcache_repl::status::{Link, Replication};
    use ironcache_repl::wire::{Has, Past, Question};
    use ironcache_server::RaftHandle;
    use ironcache_storage::{Keyspace as _, Store as _};
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio::task::spawn_local;

    const LIMITS: Limits = Limits {
        patience: Duration::from_secs(5),
        silence: Duration::from_millis(4500),
        lag: 100,
        age: Duration::from_secs(60),
    };

    /// It wants the place, and knows of nobody who should have it before.
    const FIRST: Next = Next::Claim(Claim {
        others_first: false,
    });

    /// What a replica sees that has heard from its primary just now, has everything, and has asked the others.
    const ALL_IS_WELL: Seen = Seen {
        silence: Duration::ZERO,
        watched: Duration::MAX,
        age: Some(Duration::ZERO),
        lag: 0,
        asked: IN_GOOD_TIME,
    };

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

    /// A replica that has everything from its primary. Nobody agrees if it wants the place of that one.
    struct Replica {
        link: Link,
        raft: RaftHandle,
        replication: Arc<Replication>,
        /// So often it has asked for that place.
        asked: Arc<AtomicUsize>,
    }

    impl Replica {
        /// `test` runs next to it. It knows who leads the cluster as soon as `test` calls the function.
        fn with(test: impl AsyncFnOnce(Replica, Box<dyn FnOnce()>) + Send + 'static) {
            with_a_primary(|shard, _primary| async move {
                let asked = Arc::new(AtomicUsize::new(0));
                let mut shard = Rc::into_inner(shard).unwrap();
                let decides = {
                    let asked = Arc::clone(&asked);
                    move |_| {
                        asked.fetch_add(1, Ordering::Relaxed);
                        ProposeOutcome::NotLeader
                    }
                };
                let raft = RaftHandle::that_decides(NodeId(1), decides);
                let (raft, elect) = raft.without_a_leader();
                shard.ctx.raft = Some(raft.clone());
                let link = link_to_primary(&shard.ctx);
                link.begin();
                link.complete(1, shard.replication.now());
                let replica = Replica {
                    link,
                    raft,
                    replication: Arc::clone(&shard.replication),
                    asked,
                };
                spawn_local(keep_watch(Rc::new(shard)));
                test(replica, Box::new(elect)).await;
            });
        }

        fn asked(&self) -> usize {
            self.asked.load(Ordering::Relaxed)
        }

        /// How long it takes until it asks for the place again.
        async fn until_it_asks(&self) -> Duration {
            let (began, before) = (self.replication.now(), self.asked());
            until(|| self.asked() > before).await;
            self.replication.now().saturating_duration_since(began)
        }

        /// The others hear from the primary for so long.
        async fn others_hear_it(&self, time: Duration) {
            let end = self.replication.now().saturating_add(time);
            while self.replication.now() < end {
                self.raft.is_well_for_test(PRIMARY);
                sleep(LOOK).await;
            }
        }
    }

    #[test]
    fn a_replica_that_is_about_to_stop_does_not_take_over() {
        Replica::with(async |replica, elect| {
            elect();
            let leaving = replica.replication.leave();
            sleep(3 * IN_GOOD_TIME).await;
            assert_eq!(replica.asked(), 0);
            drop(leaving);
            replica.until_it_asks().await;
        });
    }

    #[test]
    fn a_replica_does_not_take_over_while_the_others_hear_from_the_primary() {
        Replica::with(async |replica, elect| {
            elect();
            let time = SHORTEST_PATIENCE + Duration::from_secs(1);
            replica.others_hear_it(time).await;
            // Now they do not hear from it any more either, but this node does not know that.
            replica.raft.cut_off_for_test(true);
            sleep(SHORTEST_PATIENCE).await;
            assert_eq!(replica.asked(), 0);
            replica.raft.cut_off_for_test(false);
            replica.until_it_asks().await;

            // After that it does not know it for a while once more. By then, what the other replicas have said is old.
            replica.raft.cut_off_for_test(true);
            sleep(2 * NEXT_ATTEMPT).await;
            replica.raft.cut_off_for_test(false);
            let took = replica.until_it_asks().await;
            assert!(took + LOOK > IN_GOOD_TIME, "{took:?}");
        });
    }

    /// The primary may only be cut off from the others, or what it has sent before it stopped is still on its way.
    #[test]
    fn a_replica_takes_over_although_it_still_hears_from_its_primary() {
        Replica::with(async |replica, elect| {
            elect();
            replica.others_hear_it(3 * IN_GOOD_TIME).await;
            assert_eq!(replica.asked(), 0);
            let hears = async {
                loop {
                    replica.link.heard(replica.replication.now());
                    sleep(LOOK).await;
                }
            };
            let took = tokio::select! {
                () = hears => unreachable!(),
                took = replica.until_it_asks() => took,
            };
            let expected = SHORTEST_PATIENCE.saturating_sub(AGREES_EARLIER);
            assert!(took + 2 * LOOK > expected, "{took:?}");
            assert!(took < expected + Duration::from_secs(3), "{took:?}");

            // Nobody agrees. Then it does not ask all the time.
            let before = replica.asked();
            sleep(3 * NEXT_ATTEMPT).await;
            let times = replica.asked() - before;
            assert!((1..=3).contains(&times), "{times} times");
        });
    }

    /// Nobody could agree, and maybe this node is the one that is cut off.
    #[test]
    fn a_replica_does_not_want_anything_while_nobody_leads_the_cluster() {
        Replica::with(async |replica, elect| {
            sleep(3 * IN_GOOD_TIME).await;
            assert_eq!(replica.asked(), 0);
            elect();
            let took = replica.until_it_asks().await;
            assert!(
                took + LOOK > IN_GOOD_TIME,
                "it asks the other replicas first: {took:?}"
            );
        });
    }

    /// It was started again, and its primary is gone since then.
    #[test]
    fn a_replica_without_a_copy_says_that_it_does_not_take_over() {
        with_a_primary(|shard, _primary| async move {
            let asked = Arc::new(AtomicUsize::new(0));
            let mut shard = Rc::into_inner(shard).unwrap();
            let decides = {
                let asked = Arc::clone(&asked);
                move |_| {
                    asked.fetch_add(1, Ordering::Relaxed);
                    ProposeOutcome::NotLeader
                }
            };
            shard.ctx.raft = Some(RaftHandle::that_decides(NodeId(1), decides));
            let replication = Arc::clone(&shard.replication);
            let (_guard, log) = begin_log();
            let began = replication.now();
            spawn_local(keep_watch(Rc::new(shard)));
            let line = "but this replica has no complete copy";
            until(|| log.text().contains(line)).await;
            let took = replication.now().saturating_duration_since(began);
            assert!(took > Duration::from_secs(4), "{took:?}");
            assert!(!log.text().contains("seconds"), "nobody knows for how long");
            let known = [11, u64::MAX].map(if_known);
            assert_eq!(known, [Some(11), None], "the same goes for changes");

            // It says so only once.
            sleep(3 * LOOK).await;
            assert_eq!(log.text().matches(line).count(), 1, "{}", log.text());
            assert_eq!(asked.load(Ordering::Relaxed), 0);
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
            // Meanwhile the primary goes on, and the other one gets everything. Then this replica is the first that is awake.
            sleep(LOOK / 2).await;
            other.has(200, false);
            std::thread::sleep(IN_GOOD_TIME + 5 * LOOK);
            while other.claims.try_recv().is_ok() {}
            assert!(other.is_first().await);
        });
    }

    #[test]
    fn a_replica_does_not_take_over_if_another_one_has_much_more() {
        with_another_replica(10, 111, async |mut other| {
            let (_guard, log) = begin_log();
            let wants = SHORTEST_PATIENCE + Duration::from_secs(1);
            let claim = timeout(wants, other.is_first()).await;
            assert!(claim.is_err(), "it lacks 11 changes, and says {claim:?}");
            until(|| log.text().contains("more changes than replica_max_lag")).await;
            assert!(log.text().contains("changes=11"), "{}", log.text());
            other.has(110, false);
            assert!(other.is_first().await);
        });
    }

    #[test]
    fn a_replica_takes_over_when_nobody_has_heard_from_the_primary_for_too_long() {
        for own in [0, 4500, 5000, 9900] {
            for (silence, expected) in [
                (0, Next::Wait),
                (4499, Next::Wait),
                (4500, FIRST),
                (3_600_000, FIRST),
            ] {
                let seen = Seen {
                    silence: Duration::from_millis(own),
                    ..ALL_IS_WELL
                };
                let silence = Some(Duration::from_millis(silence));
                assert_eq!(
                    LIMITS.next(seen, silence, false),
                    expected,
                    "{own} {silence:?}"
                );
            }
        }
        // It asks the others one second before.
        for (silence, expected) in [(3499, false), (3500, true), (4500, true)] {
            let silence = Duration::from_millis(silence);
            assert_eq!(LIMITS.is_soon(silence), expected, "{silence:?}");
        }
        // Nobody knows since when.
        let for_ever = Some(Duration::MAX);
        assert_eq!(LIMITS.next(ALL_IS_WELL, for_ever, false), FIRST);
        let second = Next::Claim(Claim { others_first: true });
        assert_eq!(LIMITS.next(ALL_IS_WELL, for_ever, true), second);

        // This node does not know it at all, it does not know yet what the others have, or it lacks something. Then it says
        // so, but another one has its turn before.
        assert_eq!(LIMITS.next(ALL_IS_WELL, None, false), Next::Wait);
        let complete = Some(Duration::ZERO);
        let not_complete = Next::NotOnItsOwn(WhyNot::IsNotComplete);
        let lacks = |changes| Next::NotOnItsOwn(WhyNot::LacksTooMuch { changes });
        for (age, lag, asked, expected) in [
            (complete, 0, 999, Next::Wait),
            (complete, 0, 1000, FIRST),
            (complete, 100, 1000, FIRST),
            (complete, 100, 9000, FIRST),
            (complete, 101, 1000, Next::Wait),
            (complete, 101, 4000, Next::Wait),
            (complete, 101, 4001, lacks(101)),
            (complete, u64::MAX, 4001, lacks(u64::MAX)),
            (None, 0, 4000, Next::Wait),
            (None, 0, 4001, not_complete),
        ] {
            let seen = Seen {
                age,
                lag,
                asked: Duration::from_millis(asked),
                ..ALL_IS_WELL
            };
            assert_eq!(LIMITS.next(seen, for_ever, false), expected, "{seen:?}");
            // The others still hear from it.
            let silence = Some(Duration::from_millis(4499));
            assert_eq!(LIMITS.next(seen, silence, false), Next::Wait, "{seen:?}");
        }
        // If it can't connect with a primary that is well, the log says that elsewhere.
        let seen = Seen {
            silence: Duration::MAX,
            age: None,
            ..ALL_IS_WELL
        };
        let silence = Some(Duration::ZERO);
        assert_eq!(LIMITS.next(seen, silence, false), Next::Wait);
        let limits = Limits { lag: 0, ..LIMITS };
        let seen = Seen {
            lag: u64::MAX,
            ..ALL_IS_WELL
        };
        assert_eq!(limits.next(seen, for_ever, false), FIRST);
    }

    #[test]
    fn a_replica_does_not_take_over_if_its_copy_was_too_old() {
        let others_hear_it = |is_too_old| Next::OthersHearIt { is_too_old };
        let missed = Duration::from_secs(3600);
        let is_too_old = Next::NotOnItsOwn(WhyNot::IsTooOld { missed });
        for (own, silence, age, expected) in [
            // The others have not heard from the primary for as long as this one.
            (5, 5, 5, FIRST),
            // It has gone on without this one, but not for long.
            (65, 5, 65, FIRST),
            (66, 5, 66, Next::Wait),
            // It is still there.
            (5, 0, 5, Next::Wait),
            (9, 3, 9, Next::Wait),
            (10, 3, 10, others_hear_it(false)),
            (60, 0, 60, others_hear_it(false)),
            (61, 0, 61, others_hear_it(true)),
            // Then it fails. Somebody else may have a newer copy.
            (3605, 5, 3605, Next::Wait),
            (3607, 7, 3607, Next::Wait),
            (3608, 8, 3608, is_too_old),
            // Something comes from it all the time, but this one can't keep up.
            (0, 5, 65, FIRST),
            (0, 5, 66, Next::Wait),
            (4, 0, 66, Next::Wait),
            (5, 0, 66, others_hear_it(true)),
        ] {
            let [own, silence, age] = [own, silence, age].map(Duration::from_secs);
            let seen = Seen {
                silence: own,
                age: Some(age),
                // It begins to ask the others when it is soon time for that.
                asked: (silence + IN_GOOD_TIME).saturating_sub(LIMITS.silence),
                ..ALL_IS_WELL
            };
            let next = LIMITS.next(seen, Some(silence), false);
            assert_eq!(next, expected, "{own:?} {silence:?} {age:?}");

            // The same if it has only just begun to look after this primary, or stood still itself.
            let seen = Seen {
                watched: Duration::from_secs(4),
                ..seen
            };
            let expected = match expected {
                Next::OthersHearIt { .. } => Next::Wait,
                other => other,
            };
            assert_eq!(LIMITS.next(seen, Some(silence), false), expected);
        }
    }

    #[test]
    fn the_log_says_it_again_once_the_primary_was_there_in_between() {
        for (own, silence, expected) in [
            (0, Some(0), true),
            (4999, Some(4499), true),
            (5000, Some(0), false),
            (0, Some(4500), false),
            (0, None, false),
        ] {
            let seen = Seen {
                silence: Duration::from_millis(own),
                ..ALL_IS_WELL
            };
            let silence = silence.map(Duration::from_millis);
            assert_eq!(LIMITS.is_well(seen, silence), expected, "{own} {silence:?}");
        }
    }

    #[test]
    fn a_replica_begins_anew_for_another_primary_or_if_it_stood_still() {
        let mut watch = Watch::new();
        let mut now = Duration::from_secs(1000);
        for (whom, after, expected) in [
            ((3, None), 0, 0),
            ((3, None), 100, 100),
            ((3, None), 100, 200),
            // It was only busy for a moment.
            ((3, None), 1000, 1200),
            ((3, None), 1001, 0),
            ((3, None), 100, 100),
            // The primary was started again.
            ((3, Some(1)), 100, 0),
            ((3, Some(1)), 100, 100),
            ((4, Some(1)), 100, 0),
            ((4, Some(1)), 100, 100),
        ] {
            now += Duration::from_millis(after);
            let lasts = watch.lasts(whom, Monotonic::from_since_origin(now));
            assert_eq!(lasts, Duration::from_millis(expected), "{whom:?}, {after}");
        }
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
            assert_eq!(limits.silence, LIMITS.silence);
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
}

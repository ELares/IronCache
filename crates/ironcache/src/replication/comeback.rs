// SPDX-License-Identifier: MIT OR Apache-2.0
//! A primary that was started again asks its replicas how much they have before it serves anybody.
//!
//! After a crash it only has what was in its last snapshot, if there is one. Its replicas may have got everything up to
//! the last moment. But a replica does what its primary does, so if the primary just went on, the replicas would copy
//! what it has, and what they have would be lost, too. That is why a primary with replicas shows its role to nobody at
//! first ([`ironcache_raft_net::ConfigSm::held_back`]): clients and replicas get nothing from it. What happens next is
//! decided here:
//!
//! - If a replica has more, it takes the place of this node, as in any other failover.
//! - Otherwise this node says in the log of the cluster with which run of its process it serves. Everybody who has
//!   applied that knows it, and so does this node. A failover that was ordered before that has no effect any more.
//!
//! **Who has more.** Every node counts its changes, and says how far it is with the number of its run ([`Point`]). A copy
//! knows how far the primary was when it was complete, and a snapshot knows that, too. What the last run with which
//! this node has served has left behind is newer than everything from the runs before, because each of them began with the
//! best that there was. If two have the same, this node goes on.
//!
//! The same goes for a node without replicas if some of its slots are about to move to another one ([`super::export`]). An
//! earlier run of it may have said that they can go, and nobody knows whether that has got anywhere. If this node served
//! them before everybody knows its present run, and they went after all, what it has done since would be lost.
//!
//! **A replica can be somewhere else** than this node thinks: it has come back at another address, and the cluster has not
//! heard of it. Or something between the two only lets connections through in the one direction. But a replica comes by itself,
//! again and again, because it wants to copy this node, and says each time how much it has. That is as good as an answer.
//!
//! **A replica that is not running** has nothing: a copy is only in the memory of a server. If nobody is at its address, that
//! may be so, but it may also be somewhere else. The same goes for an address that another node has by now. So this node only
//! goes on without the replica if the others have not heard from it for a while either ([`GONE`]), or if nobody knows that,
//! and it has not come by itself ([`COMES_BY_ITSELF`]).
//!
//! **A replica that says nothing** may be gone for good. This node waits for it as long as a replica waits for a primary
//! that says nothing, but not longer than [`PATIENCE`]. If the replica has more after all, that is lost.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use ironcache_cluster::{NodeEntry, SlotMap};
use ironcache_env::Monotonic;
use ironcache_raft::ConfigCmd;
use ironcache_repl::status::Point;
use ironcache_repl::wire::Has;
use ironcache_server::{ProposeOutcome, RaftHandle, View};
use tokio::time::{sleep, timeout};

use super::asking::{Asking, Said};
use super::target::LONGEST_PAUSE;
use super::{LOOK, PATIENCE, Shard};

/// How often a replica is asked. Its answer can change, for example because it is started again itself.
const ASK_AGAIN: Duration = Duration::from_millis(200);

/// A replica is not at its address, and nobody else has heard from it for so long either: then it is not running. Of one that
/// is running, the others have heard about a second ago, as far as this node can know.
const GONE: Duration = Duration::from_secs(3);

/// A replica that is running, and can reach this node, has come by then to copy it. And it comes again by then.
const COMES_BY_ITSELF: Duration = LONGEST_PAUSE.saturating_mul(2);

/// See to it that this node is known with its present run whenever another one copies something from it, and that it does not
/// serve before that if it was started again. `applied` is what the nodes have agreed on, also while the rest of this
/// node does not see it yet. One shard does this for all of them, as soon as it has loaded its data.
pub(super) async fn run(shard: Rc<Shard>, applied: Arc<SlotMap>) {
    let Some(raft) = &shard.ctx.raft else { return };
    let run = shard.replication.run();
    let mut replicas = None;
    loop {
        sleep(LOOK).await;
        match raft.status().view {
            // What this node knows may have been over for a long time.
            View::Unknown => {}
            View::Held => {
                let replicas = replicas.get_or_insert_with(|| {
                    let me = applied.me().id;
                    if applied.replicas_of(&me).is_empty() {
                        tracing::info!(
                            "ironcache: this node was started again while some of its slots are about to move, so the others \
                             have to know that first"
                        );
                    } else {
                        tracing::info!(
                            "ironcache: this primary was started again, and asks its replicas for newer data"
                        );
                    }
                    Replicas::of(&shard, &me)
                });
                if let Some(command) = replicas.look(&shard, &applied) {
                    propose(raft, command).await;
                }
            }
            View::Shown => {
                replicas = None;
                // It has just got its first replica, or the place of its primary, or some of its slots are about to move.
                if shard.map.is_unknown_as(run) {
                    propose(raft, serves(&shard)).await;
                }
            }
        }
    }
}

/// This node serves with its present run, and the others wait for it as long as its own setting says.
fn serves(shard: &Shard) -> ConfigCmd {
    let patience = shard.ctx.boot.failover_timeout().as_millis();
    ConfigCmd::Serves {
        node: shard.map.me().id.into(),
        run: shard.replication.run(),
        patience: u64::try_from(patience).unwrap_or(u64::MAX),
    }
}

/// Have the nodes agree on `command`, and wait until this one knows what came of it. If nothing did, the caller sees
/// that, and tries again.
async fn propose(raft: &RaftHandle, command: ConfigCmd) {
    let ProposeOutcome::Committed(index) = raft.propose(command).await else {
        return;
    };
    let is_applied = async {
        while raft.status().last_applied < index {
            sleep(LOOK).await;
        }
    };
    let _ = timeout(PATIENCE, is_applied).await;
}

/// The replicas of a primary that was started again.
struct Replicas {
    /// Since when this node asks them.
    since: Monotonic,
    asking: Asking,
    /// What the log says already.
    told: Told,
}

/// The others have to agree on what this node has decided. As long as nobody leads them, it decides the same many times in a
/// second, and the log is to say it once.
#[derive(Default)]
struct Told {
    /// What the last decision was.
    decision: Option<String>,
    /// Which replica was not where it should be.
    misplaced: Option<String>,
}

/// Whether this is something else than `last`, which it is from now on.
fn is_new(last: &mut Option<String>, now: String) -> bool {
    let is_new = last.as_ref() != Some(&now);
    *last = Some(now);
    is_new
}

impl Replicas {
    /// Those of the node `primary`, which is this one.
    fn of(shard: &Shard, primary: &str) -> Self {
        Replicas {
            since: shard.replication.now(),
            asking: Asking::about(primary, ASK_AGAIN),
            told: Told::default(),
        }
    }

    /// What `replica` has, if that is clear.
    fn last_word(&mut self, shard: &Rc<Shard>, replica: &NodeEntry) -> Option<Said> {
        let now = shard.replication.now();
        let answer = self.asking.last_answer(shard, replica);
        let hello = shard.replication.last_hello(&replica.id);
        let refused_since = self.asking.refused_since(&replica.id);
        let raft = shard.ctx.raft.as_ref();
        let heard = Heard {
            answer,
            hello: hello.and_then(|hello| Said::new(hello, now, COMES_BY_ITSELF)),
            refused_for: refused_since.map(|since| now.saturating_duration_since(since)),
            silence: raft.and_then(|raft| raft.silence_of(&replica.id)),
        };
        heard.last_word()
    }

    /// What the nodes have to agree on now, if that is clear yet.
    fn look(&mut self, shard: &Rc<Shard>, applied: &SlotMap) -> Option<ConfigCmd> {
        let me = applied.me().id;
        let nodes = applied.replicas_of(&me);
        let says = |replica: &NodeEntry| (replica.id.clone(), self.last_word(shard, replica));
        let replicas = nodes.iter().map(says).collect();
        let now = shard.replication.now();
        let waited = now.saturating_duration_since(self.since);
        let persist = shard.persist.as_ref();
        let situation = Situation {
            known: applied.run_of(&me),
            kept: persist.and_then(|persist| persist.loaded_point()),
            has_loaded: shard.replication.has_all_heads(),
            // Some set the time for failovers to hours, so that there are none.
            is_late: waited >= shard.ctx.boot.failover_timeout().min(PATIENCE),
            replicas,
        };
        let next = situation.decide();
        if next != Next::Wait && is_new(&mut self.told.decision, format!("{next:?}")) {
            situation.tell(&next);
        }
        match next {
            Next::Wait => None,
            Next::GiveWay(replica) => {
                let is_misplaced = self.asking.refused_since(replica).is_some()
                    && is_new(&mut self.told.misplaced, replica.to_owned());
                let node = nodes.iter().find(|node| *node.id == *replica);
                if let Some(node) = node.filter(|_| is_misplaced) {
                    tracing::warn!(
                        node = %replica,
                        address = %format_args!("{}:{}", node.host, node.port),
                        "ironcache: that replica is not at the address that the cluster knows. Clients and other nodes are \
                         sent there, too, and can't find it. If it is where its own configuration says, the others notice \
                         that within some seconds. If not, tell them where it is: CLUSTER MEET <host> <port>"
                    );
                }
                Some(ConfigCmd::FailOver {
                    from: me.into(),
                    to: replica.into(),
                    run: situation.known,
                    on_its_own: None,
                })
            }
            Next::GoOn => Some(serves(shard)),
        }
    }
}

/// What a primary has heard from a replica, and of it.
#[derive(Debug, Clone, Copy)]
struct Heard {
    /// What it has said last when it was asked.
    answer: Option<Said>,
    /// What it has said last by itself.
    hello: Option<Said>,
    /// For so long it has not been at its address any more, but nobody, or another node.
    refused_for: Option<Duration>,
    /// For so long the others have not heard from it, if this node knows that ([`RaftHandle::silence_of`]).
    silence: Option<Duration>,
}

impl Heard {
    /// What it has, if that is clear.
    fn last_word(self) -> Option<Said> {
        let said = self.answer.into_iter().chain(self.hello);
        let last = said.min_by_key(|said| (!said.is_fresh, said.age));
        if last.is_some_and(|last| last.is_fresh) || !self.is_gone() {
            return last;
        }
        let nothing = Has {
            copy: None,
            is_leaving: false,
        };
        Some(Said {
            has: nothing,
            age: Duration::ZERO,
            is_fresh: true,
        })
    }

    /// Whether it is not running, if it has not said anything for a while.
    fn is_gone(self) -> bool {
        let Some(refused_for) = self.refused_for else {
            return false;
        };
        match self.silence {
            // A node that has only just begun to lead the cluster has not heard from anybody yet.
            None | Some(Duration::MAX) => refused_for >= COMES_BY_ITSELF,
            Some(silence) => silence >= GONE,
        }
    }
}

/// What a primary knows after a start.
struct Situation {
    /// The last run with which it has served its replicas.
    known: Option<u64>,
    /// How far its snapshot is. `None`: it does not say so, or there is none.
    kept: Option<Point>,
    /// Everything that is in the snapshot is there.
    has_loaded: bool,
    /// It has waited long enough for the answers.
    is_late: bool,
    /// All its replicas, and what they have said.
    replicas: Vec<(Box<str>, Option<Said>)>,
}

/// What it does then.
#[derive(Debug, PartialEq, Eq)]
enum Next<'a> {
    Wait,
    /// The replica with this id has more.
    GiveWay(&'a str),
    /// Nobody has more.
    GoOn,
}

impl Situation {
    fn decide(&self) -> Next<'_> {
        if !self.is_late && !self.silent().is_empty() {
            return Next::Wait;
        }
        let copies = self.replicas.iter().filter_map(|(id, said)| {
            let said = (*said)?;
            let copy = said.has.copy?.newness(self.known);
            Some((copy, said.is_fresh, &**id))
        });
        // Of a node that had nothing there is nothing to have.
        let copies = copies.filter(|((_, _, position), ..)| *position > 0);
        match copies.max() {
            Some((copy, is_fresh, id))
                if (self.kept).is_none_or(|kept| copy > kept.newness(self.known)) =>
            {
                // It may be gone by now, and nobody else would have the slots then. But that shows soon.
                if is_fresh {
                    Next::GiveWay(id)
                } else {
                    Next::Wait
                }
            }
            _ if self.has_loaded => Next::GoOn,
            _ => Next::Wait,
        }
    }

    /// Those who have not answered yet.
    fn silent(&self) -> Vec<&str> {
        let silent = self.replicas.iter().filter(|(_, said)| said.is_none());
        silent.map(|(id, _)| &**id).collect()
    }

    /// Writes into the log what this node does `next`, and why.
    fn tell(&self, next: &Next<'_>) {
        let silent = self.silent();
        match next {
            Next::Wait => {}
            Next::GiveWay(replica) => tracing::warn!(
                node = %replica,
                kept = self.kept.map_or("not known".to_owned(), in_words),
                replicas = self.in_words(),
                "ironcache: a replica has newer data than this primary, so it takes its place"
            ),
            Next::GoOn if self.replicas.is_empty() => {
                tracing::info!("ironcache: this node goes on with what it has");
            }
            Next::GoOn if silent.is_empty() => tracing::info!(
                "ironcache: no replica has newer data than this primary, so it goes on"
            ),
            Next::GoOn => tracing::warn!(
                ?silent,
                "ironcache: this primary goes on, although some of its replicas have not said whether they have newer data"
            ),
        }
    }

    /// How far the replicas are, for the log.
    fn in_words(&self) -> String {
        let replicas = self.replicas.iter().map(|(id, said)| {
            let copy = match said {
                Some(said) => said.has.copy.map_or("nothing".to_owned(), in_words),
                None => "no answer".to_owned(),
            };
            format!("{id}: {copy}")
        });
        replicas.collect::<Vec<_>>().join(", ")
    }
}

/// How far a node is, for the log.
fn in_words(Point { run, position }: Point) -> String {
    format!("{position} changes in run {run}")
}

#[cfg(test)]
mod tests {
    use super::super::made_up::{shard_of, with_a_primary};
    use super::super::source::say;
    use super::Next::{GiveWay, GoOn, Wait};
    use super::*;
    use crate::test_log::begin_log;
    use crate::test_shard::{on_a_shard, until};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two_at};
    use ironcache_raft::NodeId;
    use ironcache_runtime::test_ports::port_for_node;
    use std::sync::atomic::AtomicU64;

    /// What a replica says.
    #[derive(Debug, Clone, Copy)]
    enum Says {
        /// Not a word.
        Silence,
        /// It has no copy, or not a complete one.
        Nothing,
        /// Its copy is from this run, and has so many changes.
        Has(u64, u64),
        /// It has said that a while ago.
        Had(u64, u64),
    }
    use Says::{Nothing, Silence};

    /// A primary that has served in the run 5, and has loaded a snapshot from this run with so many changes. Its replicas
    /// `a`, `b` and `c`, or the first of them, say this.
    fn started_again(kept: Option<(u64, u64)>, said: &[Says]) -> Situation {
        let point = |(run, position)| Point { run, position };
        let answer = |says| {
            let copy = match says {
                Silence => return None,
                Nothing => None,
                Says::Has(run, position) | Says::Had(run, position) => Some(point((run, position))),
            };
            let is_leaving = false;
            Some(Said {
                has: Has { copy, is_leaving },
                age: Duration::ZERO,
                is_fresh: !matches!(says, Says::Had(..)),
            })
        };
        let ids = ["a", "b", "c"].map(Box::from);
        let replicas = ids.into_iter().zip(said.iter().copied().map(answer));
        Situation {
            known: Some(5),
            kept: kept.map(point),
            has_loaded: true,
            is_late: false,
            replicas: replicas.collect(),
        }
    }

    #[test]
    fn the_one_with_the_newest_data_serves() {
        let at = Says::Has;
        for (kept, said, expected) in [
            // It was stopped in an orderly way, or nobody has written anything since the last save.
            (Some((5, 70)), vec![at(5, 70)], GoOn),
            (Some((5, 70)), vec![at(5, 70), Nothing, at(5, 69)], GoOn),
            (Some((5, 70)), vec![at(5, 71)], GiveWay("a")),
            (
                Some((5, 70)),
                vec![at(5, 71), at(5, 72), at(5, 60)],
                GiveWay("b"),
            ),
            // There was no save in the last run. What came before that is older, whatever its position is.
            (Some((4, 900)), vec![at(5, 1)], GiveWay("a")),
            (Some((4, 900)), vec![at(4, 900)], GoOn),
            (Some((4, 900)), vec![at(4, 901), at(3, 999)], GiveWay("a")),
            (Some((5, 1)), vec![at(4, 900)], GoOn),
            // The clock was wrong at some time.
            (Some((5, 1)), vec![at(9, 900)], GoOn),
            // It keeps nothing on the disk, or the snapshot is damaged.
            (None, vec![at(5, 1), Nothing], GiveWay("a")),
            (None, vec![at(5, 0)], GoOn),
            (None, vec![Nothing, Nothing], GoOn),
            // Of those that have the same, it is always the same one.
            (None, vec![at(5, 7), at(5, 7)], GiveWay("b")),
        ] {
            let situation = started_again(kept, &said);
            assert_eq!(situation.decide(), expected, "{kept:?}, {said:?}");
        }
        // It has only just got its first replicas, so it has not said anything about its run.
        let mut situation = started_again(Some((4, 900)), &[at(5, 3), Nothing]);
        situation.known = None;
        assert_eq!(situation.decide(), GiveWay("a"));
    }

    #[test]
    fn a_primary_waits_for_all_answers_but_not_for_ever() {
        let said = [Says::Has(5, 71), Silence, Nothing];
        let mut situation = started_again(Some((5, 70)), &said);
        assert_eq!(situation.decide(), Wait);
        assert_eq!(situation.silent(), ["b"]);
        situation.is_late = true;
        assert_eq!(situation.decide(), GiveWay("a"));

        let mut situation = started_again(Some((5, 70)), &[Silence]);
        assert_eq!(situation.decide(), Wait);
        situation.is_late = true;
        assert_eq!(situation.decide(), GoOn);
    }

    #[test]
    fn a_replica_that_may_be_gone_does_not_take_over() {
        let (before, now) = (Says::Had, Says::Has);
        for (said, expected) in [
            ([before(5, 72), now(5, 71)], Wait),
            ([now(5, 72), before(5, 71)], GiveWay("a")),
            ([now(5, 71), before(5, 71)], GiveWay("a")),
            ([before(5, 70), now(5, 71)], GiveWay("b")),
            ([before(5, 70), Nothing], GoOn),
            // It has not said anything for so long that nobody waits for it any more.
            ([Silence, now(5, 71)], GiveWay("b")),
        ] {
            let mut situation = started_again(Some((5, 70)), &said);
            situation.is_late = true;
            assert_eq!(situation.decide(), expected, "{said:?}");
        }
    }

    /// For so many seconds the replica has not been at its address, and nobody else has heard from it.
    fn not_there(refused_for: f32, silence: Option<f32>) -> Heard {
        let duration = |seconds| Duration::try_from_secs_f32(seconds).unwrap_or(Duration::MAX);
        Heard {
            answer: None,
            hello: None,
            refused_for: Some(duration(refused_for)),
            silence: silence.map(duration),
        }
    }

    #[test]
    fn nobody_waits_for_a_replica_that_is_not_running() {
        let never = f32::INFINITY;
        for (refused_for, silence, expected) in [
            // The others know that it is gone.
            (0.0, Some(3.0), true),
            (0.0, Some(100.0), true),
            // They have heard from it not long ago. It may be somewhere else, or it has only just gone.
            (0.0, Some(1.2), false),
            (9.0, Some(1.2), false),
            // Nobody knows.
            (0.0, None, false),
            (1.9, None, false),
            (2.0, None, true),
            (1.9, Some(never), false),
            (2.0, Some(never), true),
        ] {
            let heard = not_there(refused_for, silence);
            assert_eq!(heard.is_gone(), expected, "{heard:?}");
            let word = heard.last_word().map(|said| (said.has.copy, said.is_fresh));
            assert_eq!(word, expected.then_some((None, true)), "{heard:?}");

            // Somebody is there, but does not say anything.
            let hangs = Heard {
                refused_for: None,
                ..heard
            };
            assert!(hangs.last_word().is_none(), "{hangs:?}");
        }
    }

    #[test]
    fn a_replica_that_comes_by_itself_is_there() {
        let at = |millis| Monotonic::from_since_origin(Duration::from_millis(millis));
        let hello = |age| Said::new((at(0), has(age)), at(age), COMES_BY_ITSELF);
        let answer = |age| Said::new((at(0), has(age)), at(age), 5 * ASK_AGAIN);
        // It comes about once a second, and this one has come so many milliseconds ago.
        for (age, is_there) in [(0, true), (1_100, true), (2_000, true), (2_001, false)] {
            for silence in [None, Some(100.0)] {
                let heard = Heard {
                    hello: hello(age),
                    ..not_there(9.0, silence)
                };
                let word = heard.last_word().unwrap();
                assert!(word.is_fresh, "{heard:?}");
                assert_eq!(word.has == has(age), is_there, "{heard:?}");
            }
        }
        // The others hear from it. So it is not certain what it has, but nobody can say that it has nothing.
        let heard = Heard {
            hello: hello(5_000),
            ..not_there(9.0, Some(1.2))
        };
        let word = heard.last_word().unwrap();
        assert_eq!((word.has, word.is_fresh), (has(5_000), false));

        // It answers, too. The last word counts, but above all it has to be certain.
        for (answered, came, last) in [
            (10, 20, 10),
            (20, 10, 10),
            (1_100, 1_200, 1_200),
            (900, 2_100, 900),
            (1_100, 2_100, 1_100),
        ] {
            let heard = Heard {
                answer: answer(answered),
                hello: hello(came),
                refused_for: None,
                silence: None,
            };
            assert_eq!(heard.last_word().unwrap().has, has(last), "{heard:?}");
        }
    }

    fn has(position: u64) -> Has {
        Has {
            copy: Some(Point { run: 5, position }),
            is_leaving: false,
        }
    }

    #[test]
    fn a_replica_that_nobody_finds_says_by_itself_what_it_has() {
        // Nobody listens there.
        let mut ctx = one_of_two_at("127.0.0.1", port_for_node(), PRIMARY);
        let raft = RaftHandle::for_test(NodeId(1), Some(NodeId(1)));
        ctx.raft = Some(raft.clone());
        on_a_shard(ctx, move |ctx| async move {
            let shard = Rc::new(shard_of(ctx));
            shard.replication.set_head(0, Arc::new(AtomicU64::new(0)));
            let (_guard, log) = begin_log();
            let mut replicas = Replicas::of(&shard, PRIMARY);
            let mut look = || replicas.look(&shard, &shard.map);
            let start = shard.replication.now();
            let since = |start| shard.replication.now().saturating_duration_since(start);
            // It does run: the others hear from it. So nobody goes on without it.
            raft.is_well_for_test(REPLICA);
            until(|| {
                assert_eq!(look(), None);
                since(start) > 2 * ASK_AGAIN
            })
            .await;

            // It only comes about once a second, so what it says has to count for longer than that.
            shard.replication.note_hello(REPLICA, has(7));
            let came = shard.replication.now();
            let gives_way = ConfigCmd::FailOver {
                from: PRIMARY.to_owned(),
                to: REPLICA.to_owned(),
                run: None,
                on_its_own: None,
            };
            until(|| {
                let says = look();
                // This thread may have had to wait for the others of this machine.
                let is_over = since(came) > LONGEST_PAUSE;
                assert!(is_over || says.as_ref() == Some(&gives_way), "{says:?}");
                is_over
            })
            .await;

            // It does not come any more. It may have gone in the meantime, and after a while that is certain.
            until(|| look().is_none()).await;
            until(|| look().is_some()).await;
            for _ in 0..3 {
                assert!(matches!(look(), Some(ConfigCmd::Serves { .. })));
            }
            assert!(since(start) >= GONE, "{:?}", since(start));

            // The others have not agreed on anything of that, so this node has decided it again and again.
            let log = log.text();
            for told in [
                "a replica has newer data than this primary",
                "that replica is not at the address that the cluster knows",
                "no replica has newer data than this primary",
            ] {
                assert_eq!(log.matches(told).count(), 1, "{told}: {log}");
            }
            assert!(
                log.contains(&format!("{REPLICA}: 7 changes in run 5")),
                "{log}"
            );
        });
    }

    #[test]
    fn the_log_says_how_far_the_replicas_are() {
        let said = [Says::Has(5, 71), Silence, Nothing];
        let situation = started_again(Some((5, 70)), &said);
        assert_eq!(
            situation.in_words(),
            "a: 71 changes in run 5, b: no answer, c: nothing"
        );
    }

    #[test]
    fn what_a_replica_has_said_still_counts_when_it_hangs() {
        with_a_primary(|shard, other| async move {
            let node = shard.map.my_primary().unwrap();
            let mut replicas = Replicas::of(&shard, "somebody");
            let mut last_word = || replicas.last_word(&shard, &node);
            assert!(last_word().is_none());
            let (mut stream, _) = other.hears().await;
            say(&mut stream, &has(7).to_bytes()).await.unwrap();
            until(|| last_word().is_some_and(|said| said.has == has(7))).await;
            // It says something else by itself, and that is newer.
            shard.replication.note_hello(&node.id, has(8));
            assert_eq!(last_word().unwrap().has, has(8));

            // It takes the next question, and says nothing any more.
            let _question = other.hears().await;
            until(|| !last_word().unwrap().is_fresh).await;
            assert_eq!(last_word().unwrap().has, has(8));
        });
    }

    #[test]
    fn a_primary_that_has_not_loaded_everything_can_only_give_way() {
        for (position, expected) in [(70, Wait), (71, GiveWay("a"))] {
            let mut situation = started_again(Some((5, 70)), &[Says::Has(5, position)]);
            situation.has_loaded = false;
            assert_eq!(situation.decide(), expected);
        }
    }
}

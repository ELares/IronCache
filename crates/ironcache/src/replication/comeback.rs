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
//! **A replica that says nothing** may be gone for good. This node waits for it as long as a replica waits for a primary
//! that says nothing, but not longer than [`PATIENCE`]. If the replica has more after all, that is lost.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use ironcache_cluster::{NodeEntry, SlotMap};
use ironcache_clusterbus::ClusterSecurity;
use ironcache_env::Monotonic;
use ironcache_raft::ConfigCmd;
use ironcache_repl::status::Point;
use ironcache_repl::wire::{Has, Preamble, Question};
use ironcache_server::{ProposeOutcome, RaftHandle, View};
use tokio::io::AsyncWriteExt as _;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use super::{LOOK, PATIENCE, Shard, dial, in_time, read_block, unknown};

/// How often a replica is asked. Its answer can change, for example because it is started again itself.
const ASK_AGAIN: Duration = Duration::from_millis(200);

/// Only a replica that has said something in this time can take over. Otherwise it may be gone by now, and nobody else
/// would have the slots.
const FRESH: Duration = Duration::from_secs(1);

/// See to it that this node is known with its present run whenever it is a primary with replicas, and that it does not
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
                    tracing::info!(
                        "ironcache: this primary was started again, and asks its replicas for newer data"
                    );
                    Replicas::new(shard.replication.now())
                });
                if let Some(command) = replicas.look(&shard, &applied) {
                    propose(raft, command).await;
                }
            }
            View::Shown => {
                replicas = None;
                // It has just got its first replica, or the place of its primary.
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

/// How much replicas have said last that they have, and when.
type Answers = Rc<RefCell<BTreeMap<Box<str>, (Monotonic, Option<Point>)>>>;

/// The replicas of a primary that was started again.
struct Replicas {
    /// Since when this node asks them.
    since: Monotonic,
    /// Whom it asks.
    asked: BTreeSet<Box<str>>,
    asking: JoinSet<()>,
    answers: Answers,
}

impl Replicas {
    fn new(now: Monotonic) -> Self {
        Replicas {
            since: now,
            asked: BTreeSet::new(),
            asking: JoinSet::new(),
            answers: Rc::default(),
        }
    }

    /// What the nodes have to agree on now, if that is clear yet.
    fn look(&mut self, shard: &Rc<Shard>, applied: &SlotMap) -> Option<ConfigCmd> {
        let me = applied.me().id;
        let members = applied.members().into_iter();
        let replicas = members.filter(|member| {
            let primary = member.primary.as_deref();
            primary.is_some_and(|primary| applied.is_self(primary))
        });
        let replicas: Vec<NodeEntry> = replicas.map(|member| member.node).collect();
        for replica in &replicas {
            if self.asked.insert(replica.id.clone()) {
                let answers = Rc::clone(&self.answers);
                let asking = ask_again_and_again(
                    Rc::clone(shard),
                    replica.clone(),
                    me.clone().into(),
                    answers,
                );
                self.asking.spawn_local(asking);
            }
        }

        let now = shard.replication.now();
        let waited = now.saturating_duration_since(self.since);
        let answers = self.answers.borrow();
        let said = |replica: &NodeEntry| {
            let &(at, copy) = answers.get(&replica.id)?;
            let age = now.saturating_duration_since(at);
            let is_fresh = age <= FRESH;
            (age <= PATIENCE).then_some(Said { copy, is_fresh })
        };
        let replicas = replicas.iter();
        let persist = shard.persist.as_ref();
        let situation = Situation {
            known: applied.run_of(&me),
            kept: persist.and_then(|persist| persist.loaded_point()),
            has_loaded: shard.replication.has_all_heads(),
            // Some set the time for failovers to hours, so that there are none.
            is_late: waited >= shard.ctx.boot.failover_timeout().min(PATIENCE),
            replicas: replicas
                .map(|replica| (replica.id.clone(), said(replica)))
                .collect(),
        };
        match situation.decide() {
            Next::Wait => None,
            Next::GiveWay(replica) => {
                tracing::warn!(
                    node = %replica,
                    kept = ?situation.kept,
                    replicas = ?situation.replicas,
                    "ironcache: a replica has newer data than this primary, so it takes its place"
                );
                Some(ConfigCmd::FailOver {
                    from: me.into(),
                    to: replica.into(),
                    run: situation.known,
                    on_its_own: false,
                })
            }
            Next::GoOn => {
                let silent = situation.silent();
                if silent.is_empty() {
                    tracing::info!(
                        "ironcache: no replica has newer data than this primary, so it goes on"
                    );
                } else {
                    tracing::warn!(
                        ?silent,
                        "ironcache: this primary goes on, although some of its replicas have not said whether they \
                         have newer data"
                    );
                }
                Some(serves(shard))
            }
        }
    }
}

/// Ask `replica` how much it has of the node `me`, and write down what it says, until nobody wants to know that any
/// more.
async fn ask_again_and_again(shard: Rc<Shard>, replica: NodeEntry, me: String, answers: Answers) {
    let question = Question::CopyOf(me);
    loop {
        let copy = match ask(&replica, &question, shard.security.as_ref()).await {
            Ok(has) => Some(has.copy),
            // Nobody is there, and a copy is only in the memory of a server.
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => Some(None),
            Err(e) => {
                tracing::debug!(node = %replica.id, error = %e, "ironcache: this replica does not answer");
                None
            }
        };
        if let Some(copy) = copy {
            let answer = (shard.replication.now(), copy);
            answers.borrow_mut().insert(replica.id.clone(), answer);
        }
        sleep(ASK_AGAIN).await;
    }
}

/// Ask `node` how much it has of another one.
pub(super) async fn ask(
    node: &NodeEntry,
    question: &Question,
    security: Option<&ClusterSecurity>,
) -> io::Result<Has> {
    let mut stream = dial(node, Preamble::QUESTION, security).await?;
    stream.write_all(&question.to_bytes()).await?;
    stream.flush().await?;
    let answer = in_time(PATIENCE, read_block(&mut stream)).await?;
    Has::from_bytes(&answer).ok_or_else(unknown)
}

/// The last answer of a replica.
#[derive(Debug, Clone, Copy)]
struct Said {
    copy: Option<Point>,
    /// It is not older than [`FRESH`].
    is_fresh: bool,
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
        let worth = |point: Point| (Some(point.run) == self.known, point.run, point.position);
        let copies = self.replicas.iter().filter_map(|(id, said)| {
            let said = (*said)?;
            Some((worth(said.copy?), said.is_fresh, &**id))
        });
        // Of a node that had nothing there is nothing to have.
        let copies = copies.filter(|((_, _, position), ..)| *position > 0);
        match copies.max() {
            Some((copy, is_fresh, id)) if self.kept.is_none_or(|kept| copy > worth(kept)) => {
                // If it is not there any more, that shows soon.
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
}

#[cfg(test)]
mod tests {
    use super::Next::{GiveWay, GoOn, Wait};
    use super::*;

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
            Some(Said {
                copy,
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

    #[test]
    fn a_primary_that_has_not_loaded_everything_can_only_give_way() {
        for (position, expected) in [(70, Wait), (71, GiveWay("a"))] {
            let mut situation = started_again(Some((5, 70)), &[Says::Has(5, position)]);
            situation.has_loaded = false;
            assert_eq!(situation.decide(), expected);
        }
    }
}

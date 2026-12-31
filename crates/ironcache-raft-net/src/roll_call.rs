// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node does first if there was nothing in its log when it was started.
//!
//! It can't tell why there was nothing. Maybe it is one of the first nodes of a new cluster. Then it has to begin that
//! cluster together with the nodes that its configuration names, because nobody else will. But maybe the cluster has been
//! there for a long time, and only this node is new, or has lost its disk. Then a few nodes like it could take themselves
//! for the majority. They would begin a second cluster beside the first one, or go back to something that was decided
//! differently since then. Or an old leader who has not noticed yet that there is another one could decide something with the
//! help of this node, which has forgotten that it has elected the new one.
//!
//! So before it does anything else, it asks the others how far they have got, and who belongs to the cluster
//! ([`who_is`](crate::who_is())): the nodes that its configuration names, everybody whom they name, and whoever writes to it.
//! And it tells them where it is. Otherwise a leader that only knows its old address would never write to it.
//!
//! - Somebody has something in its log. Then there is a cluster, and the configuration does not matter any more. It may be as
//!   old as the cluster, or somebody has changed it for the next node. What counts is what the one says whose log goes on the
//!   furthest, because nobody can lead the others who knows less.
//!   - This node is a member. Then whoever leads the others tells it everything. If nobody leads them, maybe nobody can
//!     without this node. So after a while it takes part, but nobody gets its vote who may lack something that was decided
//!     ([`RaftNode::begin_with`]). That way they get on again whoever of them has lost its disk, and nothing is forgotten that
//!     at least one of them still knows.
//!   - It is none. Then it waits until the cluster lets it in (`CLUSTER MEET`).
//! - Nobody has anything in its log, nobody has heard of somebody who has, and all of them name the same nodes, and the same
//!   for each of these to begin with ([`IfNew::Begin`]). Then they begin the cluster. But a node that is meant to join one
//!   (`cluster_raft_joining`) never begins any, and neither does one that would lose its keys there. Then the others don't
//!   either.
//!
//! To begin, all of them have to be there. To take part, all who have a vote have to be there, and if most of these may have
//! forgotten something, too, everybody else who belongs to the cluster. While one of them answers, another one may just lose
//! its disk, and what it had said before is worth nothing any more. So there are always two rounds, and they only count if
//! nobody was started again between its two answers. Then there was a moment, after the first round and before the second one,
//! in which all of them were there at the same time.
//!
//! And before this node listens to somebody, most of those whose votes that one counts have to have said in which term they
//! are. Then at least one of them has heard of the latest leader ([`RollCall::listens_to`]).
//!
//! It goes on asking until somebody has told it everything ([`RaftNode::is_whole`]). A snapshot alone is only a part of
//! that, and whoever has sent it may be gone before the rest is there. That something is missing is on its disk
//! ([`RaftStorage::is_partial`]). So if it is started again with such a part, it asks the others again.
//!
//! The answers come through the inbox of the node like everything else, so its loop never waits for them.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use ironcache_clusterbus::{ClusterSecurity, PeerEndpoint};
use ironcache_env::{Env as _, Monotonic};
use ironcache_raft::{Effects, NodeId, RaftNode, RaftRng, RaftStorage, Reached, StateMachine};
use ironcache_runtime::Runtime;
use tokio::sync::oneshot;

use crate::links::{Trouble, bus_of};
use crate::{Caller, Event, RaftClusterBusNode, Who, node_id_from_announce, who_is};

/// So long a node may take for its answer.
const PATIENCE: Duration = Duration::from_secs(2);

/// So much time there is between two rounds, at least.
const SHORT_PAUSE: Duration = Duration::from_millis(200);

/// The nodes of a cluster do not start all at once. Only when it takes longer than this, the log says who is missing.
const LONG: Duration = Duration::from_secs(5);

/// From then on, there is this much time between two rounds.
const PAUSE: Duration = Duration::from_secs(1);

/// Anybody can write to a node. It remembers so many of those that it does not listen to.
const MOST_UNHEARD: usize = 16;

/// What a node has said, or why it can't be asked.
type Answer = Result<Who, String>;

/// What a node does if nobody whom it asks knows of a cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IfNew {
    /// It begins one with the nodes in its configuration. This number stands for what these are to have there from the
    /// beginning. Whoever leads the cluster first decides it for all of them, so it has to be the same for all.
    Begin(u64),
    /// It waits, because it is meant to join one that is there already (`cluster_raft_joining`).
    Wait,
    /// It waits until somebody has done something about this: why it must not begin one. But first it asks all of them, since
    /// it does not matter if there is one already.
    Refuse(String),
}

/// What a node knows about the others that it asks.
pub(crate) struct RollCall {
    me: NodeId,
    /// The nodes that its configuration names, and itself.
    nodes: BTreeSet<NodeId>,
    if_new: IfNew,
    /// If there is a cluster, this node leaves it to the others for so long to find a leader. Whoever wants to lead them has
    /// said so by then, and also to this node, if it counts on its vote.
    patience: Duration,
    /// The last word of everybody who can say something about the cluster ([`knows_something`]), also if it can't be asked any
    /// more. This node may be one of them.
    knowing: BTreeMap<NodeId, Who>,
    /// Who has written to this node without being listened to, and when it has done that last.
    unheard: BTreeMap<NodeId, Monotonic>,
    /// Who was asked in this round. Everybody gives exactly one answer, and before that there is no other round.
    answers: BTreeMap<NodeId, Option<Answer>>,
    /// The number of this round. 0: there was none yet.
    round: u64,
    /// When the first one began, and when this one did.
    begun: Option<(Monotonic, Monotonic)>,
    /// If all that are needed were there in the last round.
    together: Option<Together>,
    /// Whether this node takes part.
    has_begun: bool,
    trouble: Trouble,
}

/// All that were needed have answered.
struct Together {
    /// In which of its lives everybody was.
    lives: BTreeMap<NodeId, u64>,
    /// This was so for the first time in this round, and it was over then.
    round: u64,
    since: Monotonic,
}

/// With whom a node takes part.
struct All {
    /// Those whose votes count.
    voters: BTreeSet<NodeId>,
    /// In which of its lives everybody is that has to be there.
    lives: BTreeMap<NodeId, u64>,
    /// So far they have got.
    reached: Reached,
    /// Whether there is nothing in anybody's log. Then they begin a new cluster.
    is_new: bool,
}

/// Why a node does not take part.
#[derive(Debug, PartialEq, Eq)]
enum Obstacle {
    /// This one has to be there, too, but it can't be asked, or there is something wrong with what it says.
    Node(NodeId, String),
    /// There is a cluster, and the node does not belong to it. This one says so.
    IsNoMember(NodeId),
    /// The node belongs to a cluster, but it has no vote there.
    HasNoVote,
    /// It has a part of the log, and that names nobody else. The rest may.
    KnowsNobodyElse,
    /// Nobody knows of a cluster, and the node does not begin one.
    KnowsNobody,
}

impl RollCall {
    /// For this node, whose configuration names these ones.
    pub(crate) fn new<S, M>(
        raft: &RaftNode<S, M>,
        mut nodes: BTreeSet<NodeId>,
        if_new: IfNew,
    ) -> Self
    where
        S: RaftStorage,
        M: StateMachine,
    {
        nodes.insert(raft.id());
        let mut call = RollCall {
            me: raft.id(),
            nodes,
            if_new,
            patience: raft.longest_election_timeout() * 3 / 2,
            knowing: BTreeMap::new(),
            unheard: BTreeMap::new(),
            answers: BTreeMap::new(),
            round: 0,
            begun: None,
            together: None,
            has_begun: false,
            trouble: Trouble::default(),
        };
        call.note_own(raft);
        call
    }

    /// What the nodes would have in a cluster that this one begins ([`IfNew::Begin`]), if it may.
    fn plan(&self) -> Option<u64> {
        match self.if_new {
            IfNew::Begin(plan) => Some(plan),
            _ => None,
        }
    }

    /// Whether this node begins a cluster if there is none yet.
    fn may_begin(&self) -> bool {
        self.plan().is_some()
    }

    /// The nodes that this one would begin a cluster with.
    pub(crate) fn begins_with(&self) -> Option<&BTreeSet<NodeId>> {
        self.may_begin().then_some(&self.nodes)
    }

    /// Whether this node does not belong to any cluster, as far as the others know, and does not begin one either.
    pub(crate) fn has_to_be_let_in(&self) -> bool {
        let has_asked = self.round > 1 || (self.round == 1 && self.is_over());
        has_asked
            && match self.knows_most() {
                Some((_, who)) => !who.members.contains_key(&self.me),
                None => !self.may_begin(),
            }
    }

    /// Whoever has the most in its log. What it says about the members is not older than what anybody else says.
    pub(crate) fn knows_most(&self) -> Option<(NodeId, &Who)> {
        let with_log = self.knowing.iter().filter(|(_, who)| who.has_log());
        // With the same log, one of them may already know that the last change is decided, and the other one does not.
        let is_decided = |who: &Who| {
            who.members
                .values()
                .all(|member| member.votes == member.voted)
        };
        let most = with_log.max_by_key(|(_, who)| (who.reached.log, is_decided(who)));
        most.map(|(node, who)| (*node, who))
    }

    /// Of whom others without anything in their logs have heard in this round ([`Who::heard_from`]).
    fn told(&self) -> impl Iterator<Item = &(NodeId, Option<PeerEndpoint>)> {
        let answers = self.answers.values().flatten();
        answers.filter_map(|answer| answer.as_ref().ok()?.heard_from.as_ref())
    }

    /// Where `node` is, according to the others.
    pub(crate) fn places_of(&self, node: NodeId) -> impl Iterator<Item = &PeerEndpoint> {
        let members = self.knowing.values().map(|who| &who.members);
        let places = members.filter_map(move |members| members.get(&node)?.place.as_ref());
        let told = self.told().filter(move |(other, _)| *other == node);
        places.chain(told.filter_map(|(_, place)| place.as_ref()))
    }

    /// Whether everybody has answered who was asked in this round.
    fn is_over(&self) -> bool {
        self.answers.values().all(Option::is_some)
    }

    /// Whether this node has been asking for longer than it takes to start a few nodes.
    fn takes_long(&self, now: Monotonic) -> bool {
        self.begun
            .is_some_and(|(first, _)| now.saturating_duration_since(first) > LONG)
    }

    /// Whether it is time for the next round, now that this one is over.
    fn is_due(&self, now: Monotonic) -> bool {
        let Some((_, last)) = self.begun else {
            return true;
        };
        let is_first = |together: &Together| together.round == self.round;
        let pause = if self.takes_long(now) {
            PAUSE
        } else {
            SHORT_PAUSE
        };
        self.together.as_ref().is_some_and(is_first) || now.saturating_duration_since(last) >= pause
    }

    /// Who is to be asked now. In a new round that is everybody whom this node has heard of. As long as it goes on, only
    /// those are added that this node has just heard of.
    pub(crate) fn asks(&mut self, now: Monotonic) -> BTreeSet<NodeId> {
        let patience = self.patience;
        self.unheard
            .retain(|_, at| now.saturating_duration_since(*at) < patience);
        if self.is_over() && self.is_due(now) {
            let first = self.begun.map_or(now, |(first, _)| first);
            self.begun = Some((first, now));
            self.round += 1;
            self.answers.clear();
        }
        let members = self.knowing.values().flat_map(|who| who.members.keys());
        let known = self.nodes.iter().chain(self.knowing.keys());
        let known = known.chain(members).chain(self.unheard.keys());
        let known = known.chain(self.told().map(|(node, _)| node));
        let is_new = |node: &NodeId| *node != self.me && !self.answers.contains_key(node);
        let nodes: BTreeSet<_> = known.copied().filter(is_new).collect();
        self.answers.extend(nodes.iter().map(|node| (*node, None)));
        nodes
    }

    /// `from` has sent something, and it is not an answer. Returns whether this node listens to it. If not, it has to be asked
    /// first.
    ///
    /// Before this node has lost its disk, it may have helped to elect somebody. Then most of those whose votes counted have
    /// heard of that election, and are in its term, or in a later one. The leader before that one may not know it yet, and
    /// still count on the same votes. If most of those have said in which term they are, this node not among them, then one of
    /// them has heard of the election, and from then on this node takes nothing from the leader before. (Whoever can lead
    /// the others without this node is in contact with so many of them anyway.)
    ///
    /// While a change of the members is not decided yet, there may be somebody who has never heard of it. So this has to be
    /// true for the votes that counted before it, too.
    pub(crate) fn listens_to(&mut self, from: NodeId, now: Monotonic) -> bool {
        if self.has_begun || self.knows_enough_about(from) {
            self.unheard.remove(&from);
            return true;
        }
        if self.unheard.len() >= MOST_UNHEARD && !self.unheard.contains_key(&from) {
            let first = self.unheard.iter().min_by_key(|(_, at)| **at);
            if let Some(first) = first.map(|(node, _)| *node) {
                self.unheard.remove(&first);
            }
        }
        self.unheard.insert(from, now);
        false
    }

    fn knows_enough_about(&self, from: NodeId) -> bool {
        let witness = |node: &NodeId| self.knowing.get(node).filter(|who| who.is_whole);
        let Some(who) = witness(&from) else {
            return false;
        };
        let agrees = |other: &Who| {
            let both = other.cluster.zip(who.cluster);
            both.is_none_or(|(its, own)| its == own)
        };
        let is_enough = |voters: &BTreeSet<NodeId>| {
            let others = voters.iter().filter(|node| **node != self.me);
            let heard = others
                .clone()
                .filter(|node| witness(node).is_some_and(agrees));
            // If there are only two, nobody has led the other one without the vote of this node.
            let least = (voters.len() / 2 + 1).min(others.count());
            least > 0 && heard.count() >= least
        };
        who.voters().iter().all(is_enough)
    }

    /// `node` has said this, or it can't be asked for this reason. The engine gets told what it has to know. If this node takes
    /// part from now on, returns how far the others have got.
    pub(crate) fn hears<S, M>(
        &mut self,
        raft: &mut RaftNode<S, M>,
        (node, answer): (NodeId, Answer),
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) -> Option<Reached>
    where
        S: RaftStorage,
        M: StateMachine,
    {
        if let Ok(who) = &answer {
            raft.hears_of(who.reached, rng, out);
            self.note(node, who.clone());
        }
        // It may have heard something from a leader meanwhile.
        self.note_own(raft);
        self.answers.insert(node, Some(answer));
        if !self.is_over() {
            return None;
        }
        let all = self.look(now)?;
        self.has_begun = true;
        // If it takes part already, there may be nothing new in this.
        let is_new = raft.begin_with(all.voters, all.reached, rng, out);
        is_new.then_some(all.reached)
    }

    /// What is in the log of this node counts as well.
    fn note_own<S: RaftStorage, M: StateMachine>(&mut self, raft: &RaftNode<S, M>) {
        self.note(self.me, Who::new("", 0, raft, None, None, |_| None));
    }

    fn note(&mut self, node: NodeId, who: Who) {
        if knows_something(&who) {
            self.knowing.insert(node, who);
        } else {
            self.knowing.remove(&node);
        }
    }

    /// This round is over. Returns with whom this node takes part, if it is time for that.
    fn look(&mut self, now: Monotonic) -> Option<All> {
        let Ok(all) = self.all_together() else {
            self.together = None;
            return None;
        };
        let before = self.together.as_ref();
        let Some(together) = before.filter(|before| before.lives == all.lives) else {
            self.together = Some(Together {
                lives: all.lives,
                round: self.round,
                since: now,
            });
            return None;
        };
        let is_long = now.saturating_duration_since(together.since) >= self.patience;
        let is_time = self.round > together.round && (all.is_new || is_long);
        is_time.then_some(all)
    }

    /// According to the answers of this round, with whom this node takes part. Or why it can't.
    fn all_together(&self) -> Result<All, Obstacle> {
        let most = self.knows_most();
        let (members, lists) = if let Some((node, who)) = most {
            if !who.members.contains_key(&self.me) {
                return Err(Obstacle::IsNoMember(node));
            }
            (who.members.keys().copied().collect(), who.voters())
        } else if self.if_new == IfNew::Wait {
            return Err(Obstacle::KnowsNobody);
        } else {
            let nodes = || self.nodes.clone();
            (nodes(), [nodes(), nodes()])
        };
        let voters = lists.iter().find(|voters| voters.contains(&self.me));
        let voters = voters.ok_or(Obstacle::HasNoVote)?;

        // Usually most of those with a vote have never forgotten anything, this node not among them. Then one of them has
        // everything that was decided. What only somebody without a vote has was not, and if this node insisted on that, maybe
        // nobody could lead them any more.
        let is_whole = |node: &&NodeId| {
            let answer = self.answers.get(node).and_then(Option::as_ref);
            answer.is_some_and(|answer| answer.as_ref().is_ok_and(|who| who.is_whole))
        };
        let are_most_whole = lists.iter().all(|voters| {
            let whole = voters.iter().filter(is_whole).count();
            whole > voters.len() / 2
        });
        // If not, somebody without a vote may be the only one left who has something. Or it has got a vote just before this
        // node has lost its disk, and nobody else has heard of that.
        let counts =
            |node: &NodeId| !are_most_whole || lists.iter().any(|voters| voters.contains(node));
        let mut needed: BTreeSet<_> = members.into_iter().filter(counts).collect();
        // Whoever writes to this node may know more than all others.
        needed.extend(self.unheard.keys());
        needed.remove(&self.me);
        if needed.is_empty() {
            return Err(Obstacle::KnowsNobodyElse);
        }

        let is_new = most.is_none();
        let mut reached = match most {
            Some((_, who)) if !are_most_whole => who.reached,
            _ => Reached::default(),
        };
        let mut lives = BTreeMap::new();
        let mut certain = most.and_then(|(node, who)| Some((node, who.cluster?)));
        for node in needed {
            let because = |why: &str| Obstacle::Node(node, why.to_owned());
            let who = match self.answers.get(&node) {
                Some(Some(answer)) => answer.as_ref().map_err(|why| because(why))?,
                _ => return Err(because("it was not asked yet")),
            };
            if let Some(its) = who.cluster {
                let (NodeId(other), another) = *certain.get_or_insert((node, its));
                if its != another {
                    return Err(because(&format!(
                        "it belongs to the cluster {its:016x}, and the node {other:016x} to {another:016x}"
                    )));
                }
            }
            if let Some((NodeId(other), _)) = who.heard_from.as_ref().filter(|_| is_new) {
                return Err(because(&format!(
                    "it has heard from the node {other:016x} that there is a cluster already"
                )));
            }
            if is_new && self.may_begin() {
                if who.is_waiting {
                    return Err(because(
                        "it waits to be let in by a cluster, and does not begin one",
                    ));
                }
                if !who.members.keys().eq(&self.nodes) {
                    return Err(because(
                        "there are other nodes in its configuration than in this one",
                    ));
                }
                if who.plan != self.plan() {
                    return Err(because(
                        "its configuration gives other slots or replicas to the nodes than this one",
                    ));
                }
            }
            if counts(&node) {
                reached = reached.max(who.reached);
            }
            lives.insert(node, who.life);
        }
        if is_new && !self.may_begin() {
            return Err(Obstacle::KnowsNobody);
        }
        Ok(All {
            voters: voters.clone(),
            lives,
            reached,
            is_new,
        })
    }

    /// Writes into the log why this node still waits, if it is not only because the others start a little later.
    fn report(&mut self, now: Monotonic) {
        if self.has_begun || self.round == 0 || !self.is_over() {
            return;
        }
        let has_cluster = self.knows_most().is_some();
        match self.all_together() {
            Err(Obstacle::IsNoMember(node)) if self.if_new != IfNew::Wait => {
                if self.trouble.note("is no member", now) {
                    let cluster = self.knowing.get(&node).and_then(|who| who.cluster);
                    tracing::warn!(
                        node = %format_args!("{:016x}", node.0),
                        cluster = cluster.map(|cluster| format!("{cluster:016x}")),
                        "raft: there is a cluster already, and this node does not belong to it. It waits until the cluster \
                         lets it in (CLUSTER MEET)"
                    );
                }
            }
            Err(Obstacle::IsNoMember(_) | Obstacle::KnowsNobody) => {
                if let IfNew::Refuse(why) = &self.if_new {
                    if self.trouble.note(why, now) {
                        tracing::error!(
                            "raft: nobody knows of a cluster, and this node does not begin a new one: {why}"
                        );
                    }
                } else if self.trouble.note("has to join", now) {
                    tracing::info!(
                        "raft: this node waits until a cluster lets it in (CLUSTER MEET)"
                    );
                }
            }
            Err(Obstacle::Node(node, why)) if self.takes_long(now) => {
                let node = format!("{:016x}", node.0);
                if !self.trouble.note(&format!("{node}: {why}"), now) {
                    return;
                }
                if has_cluster {
                    tracing::warn!(
                        node,
                        why,
                        "raft: this node has lost its log, or a part of it, and no leader has told it everything again. If \
                         the others can't elect one without its vote, it can only vote once all of them are there"
                    );
                } else {
                    tracing::warn!(
                        node,
                        why,
                        "raft: there was nothing in the log of this node, so it waits until all nodes in its configuration \
                         are there, and agree on the cluster that they begin"
                    );
                }
            }
            Err(Obstacle::KnowsNobodyElse) if self.takes_long(now) => {
                if self.trouble.note("knows nobody else", now) {
                    tracing::warn!(
                        "raft: this node has lost its log, or a part of it, and the rest does not name any other node. It \
                         waits until it hears from one. If there is none any more, CLUSTER RECOVER lets it go on alone \
                         (docs/RUNBOOK.md, \"Lost raft quorum\")"
                    );
                }
            }
            // The others are still starting, or it is only the word of the leader that is missing.
            Ok(_) | Err(Obstacle::Node(..) | Obstacle::HasNoVote | Obstacle::KnowsNobodyElse) => {}
        }
    }
}

/// Whether a node can say something about the cluster that others don't know: there is something in its log, or it takes
/// part in one that has only just begun.
fn knows_something(who: &Who) -> bool {
    who.has_log() || who.is_whole
}

impl<R, S, M> RaftClusterBusNode<R, S, M>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
    S: RaftStorage,
    M: StateMachine,
{
    /// If there is nothing in the log of this node, or something may be missing there, it asks the others before it does
    /// anything else.
    ///
    /// Its configuration names these `nodes`. If there is no cluster yet, it does what `if_new` says.
    pub fn ask_first(&mut self, nodes: BTreeSet<NodeId>, if_new: IfNew) {
        if !self.raft.is_whole() {
            let call = RollCall::new(&self.raft, nodes, if_new);
            self.plan = call.plan();
            self.roll_call = Some(call);
        }
    }

    /// Ask the others, if this node still has to and it is time for that.
    pub(crate) fn call_the_roll(&mut self, now: Monotonic) {
        if self.raft.is_whole() {
            self.roll_call = None;
        }
        let has_leader = self.raft.leader_id().is_some();
        if let Some(call) = self.roll_call.as_mut().filter(|_| !has_leader) {
            call.report(now);
        }
        let nodes = self.roll_call.as_mut().map(|call| call.asks(now));
        let node = self.raft.id();
        let caller = self.address.clone();
        let caller = caller.map(|address| Caller { node, address });
        for from in nodes.into_iter().flatten() {
            let places = self.all_places_of(from);
            let (rt, inbox) = (self.rt.clone(), self.inbox_tx.clone());
            let (security, caller) = (self.security.clone(), caller.clone());
            self.rt.spawn_on_shard(async move {
                let answer = ask(&rt, from, &places, security.as_ref(), caller.as_ref()).await;
                let _ = inbox.send(Event::Answer { from, answer });
            });
        }
    }

    /// `from` has answered, or it can't be asked for this reason.
    pub(crate) fn on_answer(
        &mut self,
        from: NodeId,
        answer: Result<Who, String>,
        now: Monotonic,
        effects: &mut Effects,
    ) {
        let Some(call) = &mut self.roll_call else {
            return;
        };
        let rng: &mut dyn RaftRng = self.env.rng();
        match call.hears(&mut self.raft, (from, answer), now, rng, effects) {
            None => {}
            Some(_) if self.raft.is_whole() => tracing::info!(
                "raft: all nodes in the configuration of this one are there, and have nothing in their logs, so the cluster \
                 begins"
            ),
            // It goes on asking. If the one who knows the most loses its disk, too, nobody knows that much any more.
            Some(others) => tracing::info!(
                entry = others.log.index,
                "raft: this node has lost its log, or a part of it, and nobody leads the others. It votes only for those \
                 who know everything up to this entry"
            ),
        }
        self.call_the_roll(now);
    }

    /// Somebody wants to know who this node is.
    pub(crate) fn on_question(
        &mut self,
        caller: Option<Caller>,
        answer: oneshot::Sender<Who>,
        now: Monotonic,
    ) {
        if let Some(Caller { node, address }) = caller {
            self.note_address(node, address, now);
        }
        if let Some(who) = self.who() {
            let _ = answer.send(who);
        }
    }

    /// What this node says about itself, if it has a name ([`Self::set_name`]).
    pub(crate) fn who(&self) -> Option<Who> {
        let me = self.raft.id();
        let place_of = |node| {
            if node == me {
                self.address.as_ref().map(bus_of)
            } else {
                self.places_of(node).into_iter().next()
            }
        };
        let (name, call) = (self.name.as_ref()?, self.roll_call.as_ref());
        let who = Who::new(name, self.life, &self.raft, call, self.plan, place_of);
        Some(who)
    }
}

/// Asks `node`, which is at one of these places. `caller` says who wants to know.
pub(crate) async fn ask<R>(
    rt: &R,
    node: NodeId,
    places: &[PeerEndpoint],
    security: Option<&ClusterSecurity>,
    caller: Option<&Caller>,
) -> Result<Who, String>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    if places.is_empty() {
        return Err("nobody says where it is".to_owned());
    }
    let mut failed = Vec::new();
    for place in places {
        let answer = tokio::select! {
            answer = who_is(rt, place, security, caller) => answer.map_err(|why| why.to_string()),
            () = rt.timer(PATIENCE) => Err("it does not answer".to_owned()),
        };
        let why = match answer {
            Ok(who) if node_id_from_announce(&who.id) == node => return Ok(who),
            Ok(who) => format!("this is the node {}", who.id),
            Err(why) => why,
        };
        failed.push(format!("{place}: {why}"));
    }
    Err(failed.join("; "))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{Address, Envelope, Member, NodeHandle, run_listener};
    use ironcache_env::{SplitMix64, SystemEnv};
    use ironcache_raft::{
        EntryPayload, LogEnd, LogEntry, MemStorage, Members, RaftConfig, RaftMsg,
    };
    use ironcache_runtime::TokioRuntime;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    /// The nodes that begin a cluster.
    const OURS: [u64; 3] = [1, 2, 3];

    /// What they are to have there.
    const PLAN: u64 = 5;

    /// The node 1. There was nothing in its log when it was started, so it asks the others.
    struct Asking {
        raft: RaftNode<MemStorage>,
        call: RollCall,
        now: Monotonic,
        /// Whom it has asked.
        asked: Vec<u64>,
    }

    /// What comes after a round.
    #[derive(Debug, PartialEq, Eq)]
    enum Next {
        /// The next one, in a moment.
        Wait,
        /// The next one at once, because all are there.
        AskAgain,
        /// The node takes part. So far the others have got.
        Begin(Reached),
    }

    impl Asking {
        /// The configuration names these nodes.
        fn new(nodes: impl IntoIterator<Item = u64>, may_begin: bool) -> Self {
            Self::with(MemStorage::new(), nodes, may_begin)
        }

        /// This is on its disk.
        fn with(
            storage: MemStorage,
            nodes: impl IntoIterator<Item = u64>,
            may_begin: bool,
        ) -> Self {
            let raft = RaftNode::new(NodeId(1), BTreeSet::new(), storage, RaftConfig::default());
            let nodes = nodes.into_iter().map(NodeId).collect();
            let if_new = if may_begin {
                IfNew::Begin(PLAN)
            } else {
                IfNew::Wait
            };
            Asking {
                call: RollCall::new(&raft, nodes, if_new),
                raft,
                now: Monotonic::ZERO,
                asked: Vec::new(),
            }
        }

        fn wait(&mut self, time: Duration) {
            self.now = self.now.saturating_add(time);
        }

        fn asks(&mut self) -> Vec<u64> {
            let nodes = self.call.asks(self.now).into_iter();
            nodes.map(|NodeId(node)| node).collect()
        }

        fn hears(&mut self, node: u64, answer: Answer) -> Option<Reached> {
            let (mut random, mut out) = (SplitMix64::new(7), Effects::new());
            let heard = (NodeId(node), answer);
            self.call
                .hears(&mut self.raft, heard, self.now, &mut random, &mut out)
        }

        /// In the next round these nodes say this, and no others give an answer.
        fn round<const N: usize>(&mut self, answers: [(u64, Who); N]) -> Next {
            self.round_of(answers.into())
        }

        fn round_of(&mut self, mut answers: BTreeMap<u64, Who>) -> Next {
            while self.asked.is_empty() {
                self.asked = self.asks();
                self.wait(Duration::from_millis(10));
            }
            let round = self.call.round;
            while self.call.round == round && !self.asked.is_empty() {
                for node in core::mem::take(&mut self.asked) {
                    let answer = answers.remove(&node).ok_or_else(silence);
                    if let Some(reached) = self.hears(node, answer) {
                        return Next::Begin(reached);
                    }
                }
                self.asked = self.asks();
            }
            assert!(answers.is_empty(), "nobody has asked {:?}", answers.keys());
            let are_all_there = self.call.together.as_ref();
            if are_all_there.is_some_and(|together| together.round == round) {
                assert!(!self.asked.is_empty());
                Next::AskAgain
            } else {
                Next::Wait
            }
        }

        /// Because of what it still waits, now that a round is over.
        fn obstacle(&self) -> Obstacle {
            self.call.all_together().err().unwrap()
        }

        /// Because of whom, and why.
        fn who_and_why(&self) -> (u64, String) {
            match self.obstacle() {
                Obstacle::Node(NodeId(node), why) => (node, why),
                other => panic!("{other:?}"),
            }
        }

        fn listens_to(&mut self, from: u64) -> bool {
            self.call.listens_to(NodeId(from), self.now)
        }
    }

    fn silence() -> String {
        "it does not answer".to_owned()
    }

    fn reached(term: u64, index: u64) -> Reached {
        Reached {
            term,
            log: LogEnd { term, index },
        }
    }

    /// All of them have a vote.
    fn voters(nodes: impl IntoIterator<Item = u64>) -> BTreeMap<NodeId, Member> {
        let voter = Member {
            votes: true,
            voted: true,
            place: None,
        };
        let nodes = nodes.into_iter().map(NodeId);
        nodes.map(|node| (node, voter.clone())).collect()
    }

    /// A node that has nothing in its log either, and is in this one of its lives.
    pub(crate) fn blank(life: u64) -> Who {
        Who {
            id: String::new(),
            cluster: None,
            is_waiting: false,
            life,
            reached: Reached::default(),
            is_whole: false,
            members: voters(OURS),
            heard_from: None,
            plan: Some(PLAN),
        }
    }

    /// A node that belongs to a cluster of these ones, and whose log ends there.
    pub(crate) fn member((term, index): (u64, u64), nodes: impl IntoIterator<Item = u64>) -> Who {
        Who {
            reached: reached(term, index),
            is_whole: true,
            members: voters(nodes),
            plan: None,
            ..blank(1)
        }
    }

    /// The leader 2 sends the first `last` entries of its log, all at once. Then these are the voters.
    fn first_part(last: u64, nodes: impl IntoIterator<Item = u64>) -> RaftMsg {
        RaftMsg::InstallSnapshot {
            term: 5,
            leader_id: NodeId(2),
            last_included_index: last,
            last_included_term: 5,
            offset: 0,
            data: ironcache_raft::CountingSm::new().snapshot(),
            done: true,
            members: Members {
                cluster: 9,
                ..Members::of(nodes.into_iter().map(NodeId).collect())
            },
        }
    }

    pub(crate) fn run(test: impl Future<Output = ()>) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        tokio::task::LocalSet::new().block_on(&runtime, test);
    }

    /// One of them may lose its disk while the others give their answers.
    #[test]
    fn a_cluster_begins_once_all_were_there_at_the_same_time() {
        let mut node = Asking::new(OURS, true);
        assert_eq!(node.round([(2, blank(1))]), Next::Wait);
        assert_eq!(node.who_and_why(), (3, silence()));
        for life in [1, 2] {
            let all = [(2, blank(1)), (3, blank(life))];
            assert_eq!(node.round(all), Next::AskAgain);
        }
        assert_eq!(node.round([(3, blank(2))]), Next::Wait);
        let all = || [(2, blank(1)), (3, blank(2))];
        assert_eq!(node.round(all()), Next::AskAgain);
        assert!(!node.raft.is_whole());
        assert_eq!(node.round(all()), Next::Begin(Reached::default()));
        assert!(node.raft.is_whole());
        assert_eq!(node.raft.voters(), &OURS.map(NodeId).into());

        // An answer that comes twice does not make two rounds.
        let mut node = Asking::new(OURS, true);
        assert_eq!(node.asks(), [2, 3]);
        for other in [2, 3, 3] {
            assert_eq!(node.hears(other, Ok(blank(1))), None);
        }
    }

    /// Otherwise some of them could begin without the others.
    #[test]
    fn a_cluster_only_begins_if_all_want_the_same_one() {
        let has_others = Who {
            members: voters([1, 2, 4]),
            ..blank(1)
        };
        let waits = Who {
            is_waiting: true,
            ..blank(1)
        };
        let has_another_plan = Who {
            plan: Some(PLAN + 1),
            ..blank(1)
        };
        for (other, expected) in [
            (has_others, "other nodes in its configuration"),
            (has_another_plan, "gives other slots or replicas"),
            (waits, "it waits to be let in"),
        ] {
            let mut node = Asking::new(OURS, true);
            for _ in 0..3 {
                let all = [(2, blank(1)), (3, other.clone())];
                assert_eq!(node.round(all), Next::Wait);
            }
            let (who, why) = node.who_and_why();
            assert!(who == 3 && why.contains(expected), "{who}: {why}");
            assert!(!node.call.has_to_be_let_in());
        }

        // This one is meant to join a cluster, not to begin one.
        let mut node = Asking::new(OURS, false);
        assert_eq!(node.call.begins_with(), None);
        node.asked = node.asks();
        assert!(!node.call.has_to_be_let_in());
        for _ in 0..3 {
            let all = [(2, blank(1)), (3, blank(1))];
            assert_eq!(node.round(all), Next::Wait);
            assert_eq!(node.obstacle(), Obstacle::KnowsNobody);
            assert!(node.call.has_to_be_let_in());
        }
    }

    /// Whoever has begun it may lead it already, and has not told the others anything yet.
    #[test]
    fn a_node_only_joins_in_if_the_others_have_begun_the_same_cluster() {
        for (plan, expected) in [
            (PLAN, Next::Begin(Reached::default())),
            (PLAN + 1, Next::Wait),
        ] {
            let mut node = Asking::new(OURS, true);
            let has_begun = Who {
                is_whole: true,
                plan: Some(plan),
                ..blank(1)
            };
            let all = || [(2, has_begun.clone()), (3, blank(1))];
            node.round(all());
            assert_eq!(node.round(all()), expected);
            assert_eq!(node.raft.is_whole(), plan == PLAN);
        }
    }

    /// It would lose its keys in a new cluster. In one that is there already, it is as welcome as any other node.
    #[test]
    fn a_node_that_must_not_begin_a_cluster_asks_everybody_first() {
        let mut node = Asking::new(OURS, true);
        node.call.if_new = IfNew::Refuse("it has keys".to_owned());
        assert_eq!(node.call.begins_with(), None);
        // As long as one of them does not answer, that one may know of a cluster.
        for _ in 0..3 {
            assert_eq!(node.round([(2, blank(1))]), Next::Wait);
            assert_eq!(node.who_and_why(), (3, silence()));
        }
        // Whatever keeps the others from beginning one, too, this is the reason that somebody has to see here.
        let waits = Who {
            is_waiting: true,
            members: voters([1, 2, 4]),
            ..blank(1)
        };
        for third in [blank(1), waits] {
            assert_eq!(node.round([(2, blank(1)), (3, third)]), Next::Wait);
            assert_eq!(node.obstacle(), Obstacle::KnowsNobody);
            assert!(node.call.has_to_be_let_in());
        }

        let all = || [(2, member((5, 4), OURS)), (3, blank(1))];
        assert_eq!(node.round(all()), Next::AskAgain);
        assert!(!node.call.has_to_be_let_in());
        node.wait(node.call.patience);
        assert_eq!(node.round(all()), Next::Begin(reached(5, 4)));
    }

    /// The nodes in its configuration have all lost their disks, or were removed long ago.
    #[test]
    fn a_node_hears_of_a_cluster_from_whoever_writes_to_it() {
        let all = || [(2, blank(1)), (3, blank(1))];
        let mut node = Asking::new(OURS, true);
        assert_eq!(node.round(all()), Next::AskAgain);
        // Nobody knows what this one has to say, so it stands in the way until it has been gone for long enough.
        assert!(!node.listens_to(4));
        assert_eq!(node.round(all()), Next::Wait);
        assert_eq!(node.who_and_why(), (4, silence()));
        node.wait(node.call.patience);
        assert_eq!(node.round(all()), Next::AskAgain);

        assert!(!node.listens_to(4));
        let [first, second] = all();
        let others = member((5, 4), [2, 3]);
        let next = node.round([first, second, (4, others)]);
        assert_eq!(next, Next::Wait);
        assert_eq!(node.obstacle(), Obstacle::IsNoMember(NodeId(4)));
        assert!(node.call.has_to_be_let_in());

        // It does not remember everybody. The last one writes twice.
        let many = MOST_UNHEARD as u64 + 1;
        for stranger in (100..100 + many).chain([99 + many]) {
            node.wait(Duration::from_millis(1));
            assert!(!node.listens_to(stranger));
        }
        node.wait(SHORT_PAUSE);
        let expected: Vec<_> = [2, 3, 4].into_iter().chain(101..100 + many).collect();
        assert_eq!(node.asks(), expected);
    }

    /// Everybody with a vote has lost its disk. Somebody else still has everything, but only one of them knows about that one.
    #[test]
    fn nobody_begins_a_cluster_if_one_of_them_has_heard_of_another() {
        let place = PeerEndpoint::new("nine", 9);
        let has_heard = Who {
            heard_from: Some((NodeId(9), Some(place.clone()))),
            ..blank(1)
        };
        let mut node = Asking::new(OURS, true);
        let all = || [(2, blank(1)), (3, has_heard.clone())];
        for _ in 0..3 {
            assert_eq!(node.round(all()), Next::Wait);
            assert_eq!(node.call.answers.len(), 3);
            assert!(node.call.places_of(NodeId(9)).eq([&place]));
            let (who, why) = node.who_and_why();
            assert!(who == 3 && why.contains("there is a cluster already"));
        }
        let says = |node: &Asking| Who::new("", 0, &node.raft, Some(&node.call), None, |_| None);
        assert_eq!(says(&node).heard_from, None);

        let mut ninth = member((5, 4), OURS);
        let itself = Member {
            votes: false,
            voted: false,
            place: Some(place.clone()),
        };
        ninth.members.insert(NodeId(9), itself);
        let all = || {
            let [first, second] = all();
            [first, second, (9, ninth.clone())]
        };
        assert_eq!(node.round(all()), Next::AskAgain);
        assert_eq!(says(&node).heard_from, has_heard.heard_from);
        node.wait(node.call.patience);
        assert_eq!(node.round(all()), Next::Begin(reached(5, 4)));
        assert_eq!(says(&node).heard_from, has_heard.heard_from);
    }

    /// If somebody can lead them without this node, it has done that by then.
    #[test]
    fn a_node_takes_part_if_nobody_leads_the_others() {
        // Its configuration is an old one. The node 7 has been gone for long, and there are others now. The node 4 has got only a
        // part of the log so far, but it goes on further than that of the first one, which has not heard of the node 3 yet. And
        // the node 3 has not found out so far that it is a member.
        let mut node = Asking::new([1, 2, 7], true);
        let now_there = || voters([1, 2, 3, 4]);
        let part = Who {
            reached: Reached {
                term: 8,
                ..reached(5, 6)
            },
            is_whole: false,
            ..member((5, 6), [1, 2, 3, 4])
        };
        let all = |life| {
            let third = Who {
                is_waiting: true,
                members: BTreeMap::new(),
                ..blank(life)
            };
            let first = member((5, 4), [1, 2, 4]);
            [(2, first), (3, third), (4, part.clone())]
        };
        assert_eq!(node.round(all(1)), Next::AskAgain);
        assert_eq!(node.round(all(1)), Next::Wait);
        node.wait(node.call.patience);
        // One of them was started again meanwhile.
        assert_eq!(node.round(all(2)), Next::AskAgain);
        node.wait(node.call.patience / 3);
        assert_eq!(node.round(all(2)), Next::Wait);
        node.wait(node.call.patience);
        assert!(!node.listens_to(2));
        assert_eq!(node.round(all(2)), Next::Begin(part.reached));
        assert_eq!(node.raft.current_term(), 8);
        assert_eq!(node.raft.voters(), &now_there().into_keys().collect());
        assert!(!node.raft.is_whole());
        assert!(node.listens_to(2) && node.listens_to(9));

        // It goes on asking, but only if there is less now, that means something.
        assert_eq!(node.round(all(2)), Next::Wait);
        let with = |end, life| {
            [
                (2, member(end, [1, 2, 3, 4])),
                (3, blank(2)),
                (4, blank(life)),
            ]
        };
        for (end, life, is_new) in [((9, 9), 3, false), ((5, 4), 4, true)] {
            assert_eq!(node.round(with(end, life)), Next::AskAgain);
            node.wait(node.call.patience);
            let expected = if is_new {
                Next::Begin(reached(5, 4))
            } else {
                Next::Wait
            };
            assert_eq!(node.round(with(end, life)), expected);
        }
    }

    /// The one who knows the most says who the members are.
    #[test]
    fn a_node_only_takes_part_where_its_vote_counts() {
        let mut node = Asking::new(OURS, true);
        // The first one does not know yet that this node has joined.
        let first = || (2, member((5, 4), [2, 3]));
        assert_eq!(node.round([first()]), Next::Wait);
        assert_eq!(node.obstacle(), Obstacle::IsNoMember(NodeId(2)));
        assert!(node.call.has_to_be_let_in());
        let change = |votes, voted| {
            let mut second = member((5, 5), OURS);
            let me = second.members.get_mut(&NodeId(1)).unwrap();
            (me.votes, me.voted) = (votes, voted);
            (3, second)
        };
        assert_eq!(node.round([first(), change(false, false)]), Next::Wait);
        assert_eq!(node.obstacle(), Obstacle::HasNoVote);
        assert!(!node.call.has_to_be_let_in());
        for (votes, voted, count) in [(true, false, 3), (false, true, 3), (true, true, 3)] {
            let all = node.call.all_together();
            assert!(all.is_err());
            node.hears(3, Ok(change(votes, voted).1));
            node.hears(2, Ok(first().1));
            assert_eq!(node.call.all_together().ok().unwrap().voters.len(), count);
            node.hears(3, Ok(change(false, false).1));
        }
        // The vote of the node 9 has counted before the last change. That one may not be decided yet.
        let mut last = member((5, 5), 1..=5);
        let gone = Member {
            votes: false,
            voted: true,
            place: None,
        };
        last.members.insert(NodeId(9), gone);
        let all = |second| {
            let others = [3, 4, 5].map(|node| (node, last.clone()));
            let [third, fourth, fifth] = others;
            [second, third, fourth, fifth]
        };
        assert_eq!(node.round(all(first())), Next::Wait);
        assert_eq!(node.who_and_why(), (9, silence()));
        // Somebody with the same log knows that it is.
        let knows_that = (2, member((5, 5), 1..=5));
        assert_eq!(node.round(all(knows_that)), Next::AskAgain);

        // These two are certain that they belong to different clusters.
        let mut node = Asking::new(OURS, true);
        let certain = |cluster| Who {
            cluster: Some(cluster),
            ..member((5, 4), OURS)
        };
        for _ in 0..2 {
            let all = [(2, certain(7)), (3, certain(8))];
            assert_eq!(node.round(all), Next::Wait);
        }
        assert!(node.who_and_why().1.contains("it belongs to the cluster"));
        let all = [(2, certain(8)), (3, certain(8))];
        assert_eq!(node.round(all), Next::AskAgain);
    }

    /// A leader may have told something only to somebody who has no vote, and then its disk was gone. So this was not decided.
    /// But it could have been, if the others with a vote have forgotten something, too.
    #[test]
    fn a_node_does_not_insist_on_what_only_somebody_without_a_vote_has() {
        // So many have a vote now, and so many had one before the last change. So many of these, after this node, have never
        // forgotten anything, and have as many entries as their number says. The others have nothing. The node 9 has nine
        // entries, but no vote: is it there, and has it written to this node, although it has only got a part of the log?
        // And how many entries somebody has to have, then, to get the vote of this node.
        for (now, before, whole, is_there, has_written, expected) in [
            (3, 3, 2, true, false, Some(3)),
            (3, 3, 2, false, false, Some(3)),
            (3, 3, 2, true, true, Some(3)),
            (3, 3, 2, false, true, None),
            (3, 3, 1, true, false, Some(9)),
            (3, 3, 1, false, false, None),
            (2, 2, 1, true, false, Some(9)),
            (2, 2, 1, false, false, None),
            (4, 4, 3, false, false, Some(4)),
            (4, 4, 2, false, false, None),
            (3, 2, 2, false, false, None),
            (3, 2, 2, true, false, Some(9)),
            (4, 3, 2, false, false, None),
            (4, 3, 2, true, false, Some(9)),
            (2, 3, 2, false, false, None),
            (3, 4, 3, false, false, Some(4)),
        ] {
            let last = now.max(before);
            let knows = |index| {
                let members = (1..=last).chain([9]).map(|node| {
                    let member = Member {
                        votes: node <= now,
                        voted: node <= before,
                        place: None,
                    };
                    (NodeId(node), member)
                });
                Who {
                    members: members.collect(),
                    ..member((5, index), [])
                }
            };
            let mut node = Asking::new([1, 2], true);
            if has_written {
                assert!(!node.listens_to(9));
            }
            let mut answers: BTreeMap<_, _> = (2..=last)
                .map(|node| {
                    let has_all = node < 2 + whole;
                    (node, if has_all { knows(node) } else { blank(1) })
                })
                .collect();
            if is_there {
                let ninth = Who {
                    is_whole: !has_written,
                    ..knows(9)
                };
                answers.insert(9, ninth);
            }
            let what = format!("{now} {before} {whole} {is_there} {has_written}");
            let next = node.round_of(answers.clone());
            assert_eq!(
                next == Next::AskAgain,
                expected.is_some(),
                "{what}: {next:?}"
            );
            if expected.is_none() {
                assert_eq!(node.who_and_why(), (9, silence()), "{what}");
            }
            node.wait(node.call.patience / 2);
            if has_written {
                node.listens_to(9);
            }
            node.wait(node.call.patience / 2);
            let next = expected.map(|index| Next::Begin(reached(5, index)));
            assert_eq!(node.round_of(answers), next.unwrap_or(Next::Wait), "{what}");
        }
    }

    /// A leader had told this node a part of its log, and then it was gone. Nobody else has got that far.
    #[test]
    fn what_a_node_has_heard_itself_counts_as_well() {
        let mut node = Asking::new(OURS, true);
        let (mut random, mut out) = (SplitMix64::new(7), Effects::new());
        let part = first_part(6, [1, 2, 4]);
        node.raft
            .on_message(node.now, &mut random, NodeId(2), part, &mut out);
        let who = Who::new("", 0, &node.raft, Some(&node.call), None, |_| None);
        assert_eq!((who.reached, who.heard_from), (reached(5, 6), None));
        let others = || [2, 3].map(|other| (other, member((5, 4), OURS)));
        assert_eq!(node.round(others()), Next::Wait);
        assert_eq!(node.who_and_why(), (4, silence()));
        let who = Who::new("", 0, &node.raft, Some(&node.call), None, |_| None);
        assert_eq!(who.heard_from, None);

        // After a restart it knows from the beginning whom to ask, whatever its configuration says.
        let storage = node.raft.storage().clone();
        let mut node = Asking::with(storage, [3], true);
        assert!(!node.raft.is_whole());
        assert_eq!(node.asks(), [2, 3, 4]);
    }

    /// It has got the beginning of the log from somebody who has joined later than that. Then it was started again.
    #[test]
    fn a_node_does_not_go_on_alone_because_of_an_old_part_of_the_log() {
        let mut node = Asking::new([1, 2], true);
        let (mut random, mut out) = (SplitMix64::new(7), Effects::new());
        let part = first_part(6, [1]);
        node.raft
            .on_message(node.now, &mut random, NodeId(2), part, &mut out);
        let mut node = Asking::with(node.raft.storage().clone(), [1, 3], true);
        let has_nothing = || [(3, blank(1))];
        for _ in 0..3 {
            assert_eq!(node.round(has_nothing()), Next::Wait);
            assert_eq!(node.obstacle(), Obstacle::KnowsNobodyElse);
            node.wait(node.call.patience);
        }
        assert!(!node.call.has_to_be_let_in());

        assert!(!node.listens_to(2));
        let leader = || (2, member((5, 9), [1, 2]));
        let all = || [leader(), (3, blank(1))];
        assert_eq!(node.round(all()), Next::AskAgain);
        assert!(node.listens_to(2));
    }

    /// The one who knows the most was removed from the cluster, and that is the last entry in its log.
    #[test]
    fn the_last_word_of_somebody_who_has_left_counts() {
        let certain = |cluster, end| Who {
            cluster: Some(cluster),
            ..member(end, OURS)
        };
        let mut node = Asking::new([1, 2, 3, 4], true);
        for (its, others, is_same) in [(8, 7, false), (7, 7, true)] {
            let has_left = (4, certain(its, (5, 9)));
            let second = || (2, certain(others, (5, 4)));
            let next = node.round([second(), (3, blank(1)), has_left]);
            assert_eq!(next == Next::AskAgain, is_same, "{next:?}");
            // It can't be asked any more. The node 3 has forgotten something, so maybe the others can't know that.
            let next = node.round([second(), (3, blank(1))]);
            assert_eq!(node.call.all_together().is_ok(), is_same, "{next:?}");
        }
        node.wait(node.call.patience);
        let next = node.round([(2, certain(7, (5, 4))), (3, blank(1))]);
        assert_eq!(next, Next::Begin(reached(5, 9)));
    }

    /// This node was a little late when they have begun the cluster. Only their leader has something in its log so far.
    #[test]
    fn a_node_listens_to_those_who_have_just_begun() {
        let leader = || (2, member((1, 1), OURS));
        let has_begun = Who {
            is_whole: true,
            ..blank(1)
        };
        for (third, listens) in [(blank(1), false), (has_begun, true)] {
            let mut node = Asking::new(OURS, true);
            node.round([leader(), (3, third)]);
            assert_eq!(node.listens_to(2), listens);
        }
    }

    /// This node may have helped to elect somebody, and the one who has led the others before may not know that yet.
    #[test]
    fn a_node_listens_to_the_others_once_enough_have_said_in_which_term_they_are() {
        // The node 2 names so many whose votes count now, and so many whose votes counted before the last change. This node is
        // one of them, or it is not.
        for (first, now, before) in [
            (1, 1, 1),
            (1, 2, 2),
            (1, 3, 3),
            (1, 4, 4),
            (1, 5, 5),
            (1, 2, 3),
            (1, 3, 2),
            (1, 4, 5),
            (1, 5, 4),
            (2, 1, 1),
            (2, 2, 2),
            (2, 3, 3),
            (2, 4, 3),
            (2, 5, 6),
        ] {
            let names = || {
                let all = (first..first + now.max(before)).map(|node| {
                    let member = Member {
                        votes: node < first + now,
                        voted: node < first + before,
                        place: None,
                    };
                    (NodeId(node), member)
                });
                all.collect::<BTreeMap<_, _>>()
            };
            for count in 0..=6 {
                let mut node = Asking::new([1, 2], count % 2 == 0);
                assert!(!node.listens_to(2));
                node.asks();
                for other in 2..=7 {
                    let said = Who {
                        is_whole: other < 2 + count,
                        members: names(),
                        ..member((3 + other, 4), [])
                    };
                    node.hears(other, Ok(said));
                }
                // Those that nobody names do not count, and neither does this node.
                let is_enough = [now, before].into_iter().all(|all| {
                    let heard = (first + all).min(2 + count).saturating_sub(2);
                    let others = first + all - 2;
                    heard > 0 && heard >= (all / 2 + 1).min(others)
                });
                let listens = node.listens_to(2);
                assert_eq!(listens, is_enough, "{first} {now} {before}: {count}");
                assert_eq!(node.call.unheard.is_empty(), listens);
                assert_eq!(node.raft.current_term(), 10);
            }
        }
    }

    #[test]
    fn a_node_does_not_count_those_who_belong_to_another_cluster() {
        let certain = |cluster| Who {
            cluster,
            ..member((5, 4), OURS)
        };
        for (other, listens) in [(Some(7), true), (None, true), (Some(8), false)] {
            let mut node = Asking::new(OURS, true);
            node.round([(2, certain(Some(7)))]);
            assert!(!node.listens_to(2) && !node.listens_to(3));
            node.round([(3, certain(other))]);
            assert_eq!((node.listens_to(2), node.listens_to(3)), (listens, listens));
            // What the one has said that can't be asked any more still counts, until it says something else.
            node.round([(2, certain(Some(7)))]);
            assert_eq!(node.listens_to(2), listens);
            node.round([(2, certain(Some(7))), (3, blank(2))]);
            assert!(!node.listens_to(2) && !node.listens_to(3));
        }
    }

    #[test]
    fn a_node_does_not_ask_too_often() {
        let mut node = Asking::new(OURS, true);
        let moment = Duration::from_millis(250);
        let mut rounds = Vec::new();
        for _ in 0..41 {
            for (nth, other) in node.asks().into_iter().enumerate() {
                assert!(node.asks().is_empty());
                node.hears(other, Err(silence()));
                if nth == 0 {
                    rounds.push(node.now.as_millis());
                }
            }
            assert!(node.asks().is_empty());
            node.wait(moment);
        }
        assert_eq!(rounds[..4], [0, 250, 500, 750]);
        assert_eq!(rounds[rounds.len() - 3..], [8000, 9000, 10_000]);
        // Somebody it has just heard of is asked at once, but only once.
        for _ in 0..2 {
            node.listens_to(9);
        }
        assert_eq!(node.asks(), [9]);
        node.wait(LONG);
        assert!(node.asks().is_empty(), "its answer is still missing");
    }

    /// Its configuration is an old one. The cluster has more members by now.
    #[test]
    fn a_node_asks_until_it_has_everything() {
        run(async {
            let now_there: BTreeSet<_> = [1, 2, 3, 4, 5].map(NodeId).into();
            let begins = |storage| {
                let raft = Asking::with(storage, OURS, true).raft;
                let env = SystemEnv::new();
                let (mut node, _) =
                    RaftClusterBusNode::new(raft, env, TokioRuntime::new(), BTreeMap::new());
                assert_eq!(node.who(), None);
                node.set_name("1".repeat(40));
                node.set_address(("one".to_owned(), 7001));
                node.ask_first(OURS.map(NodeId).into(), IfNew::Begin(PLAN));
                let effects = node.start(Monotonic::ZERO);
                node.tell(effects);
                node
            };
            let names = |who: &Who| who.members.keys().copied().collect::<BTreeSet<_>>();
            let hears = |node: &mut RaftClusterBusNode<_, _, _>, event| {
                let effects = node.take(event, Monotonic::ZERO);
                let is_taken = effects.is_some();
                node.tell(effects.unwrap_or_default());
                is_taken
            };
            let answer = |from, answer| Event::Answer {
                from: NodeId(from),
                answer,
            };
            let from_the_leader = |msg| Event::Inbound {
                from: NodeId(2),
                msg,
                envelope: Envelope::default(),
            };

            let mut node = begins(MemStorage::new());
            let who = node.who().unwrap();
            assert!(!who.is_waiting && !who.is_whole);
            assert_eq!(names(&who), OURS.map(NodeId).into());
            assert_eq!(
                who.members[&NodeId(1)].place,
                Some(PeerEndpoint::new("one", 17_001))
            );

            let first_part = first_part(3, 1..=5);
            assert!(!hears(&mut node, from_the_leader(first_part.clone())));
            for other in 2..=5 {
                assert!(!hears(&mut node, from_the_leader(first_part.clone())));
                let is_there = (other != 3).then(|| member((5, 4), 1..=5));
                let its = answer(other, is_there.ok_or_else(silence));
                assert!(hears(&mut node, its));
            }
            assert!(hears(&mut node, from_the_leader(first_part)));
            assert!(hears(&mut node, Event::MembershipTick));
            let who = node.who().unwrap();
            assert_eq!(who.reached, reached(5, 3));
            assert!(!who.is_waiting && !who.is_whole && node.roll_call.is_some());
            assert_eq!(names(&who), now_there);

            let entry = LogEntry {
                term: 5,
                index: 4,
                payload: EntryPayload::Noop,
            };
            let rest = RaftMsg::AppendEntries {
                term: 5,
                leader: NodeId(2),
                prev_log_index: 3,
                prev_log_term: 5,
                entries: vec![entry],
                leader_commit: 4,
            };
            // If it is started again, it still has a part of the log, and asks the others again before it takes the rest.
            let mut again = begins(node.raft.storage().clone());
            let who = again.who().unwrap();
            assert_eq!(who.reached, reached(5, 3));
            assert!(!who.is_waiting && !who.is_whole && names(&who) == now_there);
            assert!(!hears(&mut again, from_the_leader(rest.clone())));

            assert!(hears(&mut node, from_the_leader(rest)));
            let who = node.who().unwrap();
            assert!(who.is_whole && names(&who) == now_there);
            assert!(hears(&mut node, Event::MembershipTick));
            assert!(node.roll_call.is_none());
            // Somebody still answers.
            assert!(hears(&mut node, answer(3, Ok(blank(1)))));
            assert!(node.roll_call.is_none());

            // These are the first nodes of a new cluster.
            let mut node = begins(MemStorage::new());
            assert_ne!(node.who().unwrap().life, who.life);
            for from in [2, 3, 2, 3] {
                assert!(node.roll_call.is_some());
                hears(&mut node, answer(from, Ok(blank(1))));
            }
            assert!(node.roll_call.is_none());
            // The others may ask once more, and want to know whether it has begun the same cluster as they are about to.
            let who = node.who().unwrap();
            assert!(!who.is_waiting && who.is_whole);
            assert_eq!(names(&who), OURS.map(NodeId).into());
            assert_eq!(who.plan, Some(PLAN));
        });
    }

    /// A node with this name, which says this about itself. Returns where it is.
    pub(crate) async fn says(name: u64, who: Who) -> PeerEndpoint {
        says_at(0, name, who).await
    }

    /// The same, at this port of this machine. 0: at any one.
    pub(crate) async fn says_at(port: u16, name: u64, who: Who) -> PeerEndpoint {
        let id = name.to_string().repeat(40);
        let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (inbox, mut events) = mpsc::unbounded_channel();
        let handle = NodeHandle {
            inbox,
            ..NodeHandle::for_test(node_id_from_announce(&id), None)
        };
        tokio::task::spawn_local(run_listener(TokioRuntime::new(), listener, handle));
        tokio::task::spawn_local(async move {
            while let Some(event) = events.recv().await {
                if let Event::Who { answer, .. } = event {
                    let id = id.clone();
                    answer.send(Who { id, ..who.clone() }).unwrap();
                }
            }
        });
        PeerEndpoint::new("127.0.0.1", port)
    }

    /// The address of a node that listens for the others at this place.
    pub(crate) fn address_of(PeerEndpoint { host, port }: &PeerEndpoint) -> Address {
        (host.clone(), port - 10_000)
    }

    pub(crate) fn id(name: u64) -> NodeId {
        node_id_from_announce(&name.to_string().repeat(40))
    }

    #[test]
    fn it_has_to_be_the_right_node_that_answers() {
        run(async {
            let places = [says(2, blank(2)).await, says(3, blank(3)).await];
            let ask = async |node| ask(&TokioRuntime::new(), id(node), &places, None, None).await;
            for node in [2, 3] {
                assert_eq!(ask(node).await.unwrap().life, node);
            }
            let why = ask(4).await.unwrap_err();
            for (node, place) in ["2", "3"].into_iter().zip(&places) {
                let reason = format!("{place}: this is the node {}", node.repeat(40));
                assert!(why.contains(&reason), "{why}");
            }
        });
    }

    /// The others may only know where it was before.
    #[test]
    fn whoever_is_asked_hears_where_the_one_is_that_asks() {
        run(async {
            let node = |name, peers| {
                let (storage, config) = (MemStorage::new(), RaftConfig::default());
                let raft = RaftNode::new(id(name), BTreeSet::new(), storage, config);
                let (env, rt) = (SystemEnv::new(), TokioRuntime::new());
                RaftClusterBusNode::new(raft, env, rt, peers)
            };
            let [before, now] = [17_001, 17_005].map(|port| PeerEndpoint::new("one", port));
            let address = ("one".to_owned(), 7005);
            let (mut other, handle) = node(2, BTreeMap::from([(id(1), before.clone())]));
            other.set_name("2".repeat(40));
            let mut inbox = other.inbox_rx.take().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let place = PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port());
            tokio::task::spawn_local(run_listener(TokioRuntime::new(), listener, handle));
            assert_eq!(other.places_of(id(1)), std::slice::from_ref(&before));

            let (mut node, _handle) = node(1, BTreeMap::from([(id(2), place)]));
            node.set_address(address.clone());
            node.ask_first([id(2)].into(), IfNew::Wait);
            node.call_the_roll(Monotonic::ZERO);
            let question = inbox.recv().await.unwrap();
            assert!(other.take(question, Monotonic::ZERO).is_none());
            assert_eq!(other.places_of(id(1)), [now, before]);
            assert_eq!(other.addresses(Monotonic::ZERO), [(id(1), address)]);
        });
    }

    /// It has joined the cluster later, or is about to, and its configuration names nobody but itself.
    #[test]
    fn a_node_finds_the_others_through_whoever_writes_to_it() {
        run(async {
            let third = says(3, member((5, 4), [])).await;
            let mut second = member((5, 4), []);
            for (node, place) in [(1, None), (2, None), (3, Some(third))] {
                let member = Member {
                    votes: true,
                    voted: true,
                    place,
                };
                second.members.insert(id(node), member);
            }
            let second = says(2, second).await;

            let storage = MemStorage::new();
            let raft = RaftNode::new(id(1), BTreeSet::new(), storage, RaftConfig::default());
            let (mut node, _handle) = RaftClusterBusNode::new(
                raft,
                SystemEnv::new(),
                TokioRuntime::new(),
                BTreeMap::new(),
            );
            node.ask_first(BTreeSet::new(), IfNew::Wait);
            node.tell(Effects::new());
            let mut inbox = node.inbox_rx.take().unwrap();
            let leads = || Event::Inbound {
                from: id(2),
                msg: RaftMsg::AppendEntries {
                    term: 5,
                    leader: id(2),
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![],
                    leader_commit: 0,
                },
                envelope: Envelope {
                    address: Some(address_of(&second)),
                    ..Envelope::default()
                },
            };
            for other in [2, 3] {
                assert!(node.take(leads(), Monotonic::ZERO).is_none());
                let answer = inbox.recv().await.unwrap();
                let is_there =
                    matches!(&answer, Event::Answer { from, answer: Ok(_) } if *from == id(other));
                assert!(is_there, "{answer:?}");
                node.take(answer, Monotonic::ZERO).unwrap();
            }
            assert!(node.take(leads(), Monotonic::ZERO).is_some());
            assert_eq!(node.raft.leader_id(), Some(id(2)));
        });
    }
}

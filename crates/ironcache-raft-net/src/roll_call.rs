// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node does first if there was nothing in its log when it was started.
//!
//! It can't tell why there was nothing. Maybe it is one of the first nodes of a new cluster. Then it has to begin that
//! cluster together with the nodes that its configuration names, because nobody else will. But maybe the cluster has been
//! there for a long time, and only this node is new, or has lost its disk. Then a few nodes like it could take themselves
//! for the majority. They would begin a second cluster beside the first one, or go back to something that was decided
//! differently since then.
//!
//! So it asks the others how far they have got ([`who_is`](crate::who_is())):
//!
//! - Nobody has anything in its log, and all of them name the same nodes. Then they begin the cluster.
//! - Some have, and in these logs the members are the nodes that this one names, too. Then it is a member, and whoever leads
//!   the others tells it everything. If nobody leads them, maybe nobody can without this node. So after a while it takes
//!   part, but nobody gets its vote who knows less than the one who knows the most ([`RaftNode::begin_with`]). That way
//!   they get on again whoever of them has lost its disk, and nothing is forgotten that at least one of them still
//!   knows.
//! - Somebody belongs to a cluster with other members. For that, one answer is enough, or a message from a node that is not
//!   in the configuration and knows more than those that are. This node waits until they let it in (`CLUSTER MEET`). Or it
//!   is a member there after all, only its configuration does not say so. Then, too, the leader tells it everything.
//!
//! For the first two, all of them have to be there. While one of them answers, another one may just lose its disk, and what
//! it had said before is worth nothing any more. So there are always two rounds, and they only count if nobody was started
//! again between its two answers. Then there was a moment, after the first round and before the second one, in which
//! all of them were there at the same time.
//!
//! And before this node listens to a leader, so many have to have said in which term they are that at least one of them must
//! have heard of the latest leader. This node may have helped to elect that one before it lost its disk, and the one before
//! may not have noticed yet.
//!
//! It goes on asking until somebody has told it everything ([`RaftNode::is_whole`]). A snapshot alone is only a part of
//! that, and whoever has sent it may be gone before the rest is there.
//!
//! The answers come through the inbox of the node like everything else, so its loop never waits for them.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use ironcache_clusterbus::{ClusterSecurity, PeerEndpoint};
use ironcache_env::{Env as _, Monotonic};
use ironcache_raft::{
    Effects, LogEnd, NodeId, RaftMsg, RaftNode, RaftRng, RaftStorage, Reached, StateMachine,
};
use ironcache_runtime::Runtime;

use crate::links::Trouble;
use crate::who::mark_of;
use crate::{Event, RaftClusterBusNode, Who, node_id_from_announce, who_is};

/// So long a node may take for its answer.
const PATIENCE: Duration = Duration::from_secs(2);

/// The nodes of a cluster do not start all at once. Only when it takes longer than this, the log says who is missing.
const LONG: Duration = Duration::from_secs(5);

/// From then on, there is this much time between two rounds.
const PAUSE: Duration = Duration::from_secs(1);

/// What a node knows about the others that it asks.
pub(crate) struct RollCall {
    /// The nodes that its configuration names, and itself.
    nodes: BTreeSet<NodeId>,
    /// All of them but itself.
    others: BTreeSet<NodeId>,
    /// If there was a cluster before, it leaves it to the others for so long to find a leader.
    patience: Duration,
    /// The answers of this round. Everybody gives exactly one, and before that there is no other round.
    answers: BTreeMap<NodeId, Result<Who, String>>,
    /// If all of them were there in the round before, in which of its lives everybody was.
    lives: BTreeMap<NodeId, u64>,
    /// Since when they have been there in these lives.
    since: Monotonic,
    /// Those that have not forgotten anything, and have said in which term they are.
    witnesses: BTreeSet<NodeId>,
    /// After the last round, these belong to a cluster with other members, if they haven't said anything else since then.
    /// And the number of that cluster.
    elsewhere: BTreeMap<NodeId, Option<u64>>,
    /// Somebody who writes to this node, but is not in its configuration.
    stranger: Option<Stranger>,
    /// Whether this node takes part.
    has_begun: bool,
    /// When the first round began, and when this one did.
    begun: Option<(Monotonic, Monotonic)>,
    trouble: Trouble,
}

/// Of all of them, the one that knows the most.
struct Stranger {
    /// Its log goes on until here, at least.
    log: LogEnd,
    node: NodeId,
    cluster: Option<u64>,
    /// When it has written this.
    at: Monotonic,
}

/// What comes after an answer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Nothing, until there is another answer, or the next round.
    Wait,
    /// All are there. The next round comes at once.
    AskAgain,
    /// All are there, and were there at the same time. So far they have got.
    Begin(Reached),
}

impl RollCall {
    /// For this node, whose configuration names these ones.
    pub(crate) fn new<S, M>(raft: &RaftNode<S, M>, nodes: BTreeSet<NodeId>) -> Self
    where
        S: RaftStorage,
        M: StateMachine,
    {
        let others = nodes.iter().copied().filter(|node| *node != raft.id());
        RollCall {
            others: others.collect(),
            nodes,
            // Whoever wants to lead them has said so by then.
            patience: raft.longest_election_timeout() * 3 / 2,
            answers: BTreeMap::new(),
            lives: BTreeMap::new(),
            since: Monotonic::ZERO,
            witnesses: BTreeSet::new(),
            elsewhere: BTreeMap::new(),
            stranger: None,
            has_begun: false,
            begun: None,
            trouble: Trouble::default(),
        }
    }

    /// The nodes that this one would begin a cluster with.
    pub(crate) fn nodes(&self) -> &BTreeSet<NodeId> {
        &self.nodes
    }

    /// Whether there is a cluster that does not count on this node, as far as that knows.
    pub(crate) fn is_elsewhere(&self) -> bool {
        !self.elsewhere.is_empty()
    }

    /// A new round begins. Returns who is to be asked.
    pub(crate) fn begin_round(&mut self, now: Monotonic) -> BTreeSet<NodeId> {
        let first = self.begun.map_or(now, |(first, _)| first);
        self.begun = Some((first, now));
        self.answers.clear();
        self.others.clone()
    }

    /// Whether some have not answered yet in this round.
    fn is_open(&self) -> bool {
        self.begun.is_some() && self.answers.len() < self.others.len()
    }

    /// Whether this node has been asking for longer than it takes to start a few nodes.
    fn takes_long(&self, now: Monotonic) -> bool {
        self.begun
            .is_some_and(|(first, _)| now.saturating_duration_since(first) > LONG)
    }

    /// Whether it is time for the next round.
    pub(crate) fn is_due(&self, now: Monotonic) -> bool {
        let is_recent =
            |(_, last): (Monotonic, Monotonic)| now.saturating_duration_since(last) < PAUSE;
        let is_early = self.takes_long(now) && self.begun.is_some_and(is_recent);
        !self.is_open() && !is_early
    }

    /// `from` has sent this, and it is not an answer. Returns whether this node listens to it.
    ///
    /// `cluster` is the number of the cluster that it is about, if that is known.
    pub(crate) fn listens_to(
        &mut self,
        from: NodeId,
        msg: &RaftMsg,
        cluster: Option<u64>,
        now: Monotonic,
    ) -> bool {
        let log = least_log(msg);
        let is_known = self.nodes.contains(&from);
        let knows_more = |other: &Stranger| other.log > log && !self.is_past(other.at, now);
        if !is_known && !self.stranger.as_ref().is_some_and(knows_more) {
            self.stranger = Some(Stranger {
                log,
                node: from,
                cluster: cluster.filter(|cluster| *cluster != 0),
                at: now,
            });
        }
        let knows_enough = self.witnesses.len() >= self.nodes.len() - self.nodes.len() / 2;
        knows_enough || self.has_begun || self.is_elsewhere()
    }

    /// Whether whoever wants to lead them has said so again since then.
    fn is_past(&self, at: Monotonic, now: Monotonic) -> bool {
        now.saturating_duration_since(at) >= self.patience
    }

    /// In this round, `node` has said this, or it can't be asked for this reason. The engine gets told what it has to know.
    pub(crate) fn hears<S, M>(
        &mut self,
        raft: &mut RaftNode<S, M>,
        (node, answer): (NodeId, Result<Who, String>),
        now: Monotonic,
        rng: &mut dyn RaftRng,
        out: &mut Effects,
    ) -> Next
    where
        S: RaftStorage,
        M: StateMachine,
    {
        if let Ok(who) = &answer {
            raft.hears_of(who.reached, rng, out);
        }
        let next = self.note(node, answer, now);
        if let Next::Begin(others) = next {
            self.has_begun = true;
            if !raft.begin_with(self.nodes.clone(), others, rng, out) {
                // It takes part already.
                return Next::Wait;
            }
        }
        next
    }

    fn note(&mut self, node: NodeId, answer: Result<Who, String>, now: Monotonic) -> Next {
        if answer.as_ref().is_ok_and(is_member) {
            self.witnesses.insert(node);
        }
        self.answers.insert(node, answer);
        if self.is_open() {
            return Next::Wait;
        }
        self.look_elsewhere(now);
        let reached = match self.all_together() {
            Ok(reached) if !self.is_elsewhere() => reached,
            _ => {
                self.lives.clear();
                return Next::Wait;
            }
        };
        let lives = self.who().map(|(node, who)| (node, who.life)).collect();
        if self.lives != lives {
            self.lives = lives;
            self.since = now;
            return Next::AskAgain;
        }
        let is_new = reached.log == LogEnd::default();
        if is_new || self.is_past(self.since, now) {
            Next::Begin(reached)
        } else {
            Next::Wait
        }
    }

    /// Those that have answered in this round.
    fn who(&self) -> impl Iterator<Item = (NodeId, &Who)> {
        let answers = self.answers.iter();
        answers.filter_map(|(node, answer)| Some((*node, answer.as_ref().ok()?)))
    }

    /// This round is over. Who belongs to a cluster with other members?
    fn look_elsewhere(&mut self, now: Monotonic) {
        let own = Some(mark_of(&self.nodes));
        let mut elsewhere = core::mem::take(&mut self.elsewhere);
        elsewhere.retain(|node, _| self.others.contains(node));
        let mut furthest = LogEnd::default();
        for (node, who) in self.who() {
            elsewhere.remove(&node);
            if is_member(who) && who.voters != own {
                elsewhere.insert(node, who.cluster);
            }
            furthest = furthest.max(who.reached.log);
        }
        if let Some(stranger) = &self.stranger {
            if stranger.log > furthest && !self.is_past(stranger.at, now) {
                elsewhere.insert(stranger.node, stranger.cluster);
            }
        }
        self.elsewhere = elsewhere;
    }

    /// How far the others have got, according to the answers of this round. Or because of whom this node can't take part, and
    /// why.
    fn all_together(&self) -> Result<Reached, (NodeId, String)> {
        let mut reached = Reached::default();
        let mut certain = None;
        for (&node, answer) in &self.answers {
            let who = answer.as_ref().map_err(|why| (node, why.clone()))?;
            reached = reached.max(who.reached);
            if let Some(its) = who.cluster {
                let (NodeId(other), another) = *certain.get_or_insert((node, its));
                if its != another {
                    let why = format!(
                        "it belongs to the cluster {its:016x}, and the node {other:016x} to {another:016x}"
                    );
                    return Err((node, why));
                }
            }
        }
        let own = Some(mark_of(&self.nodes));
        for (node, who) in self.who().filter(|(_, who)| who.voters != own) {
            if who.voters.is_some() {
                let why = "there are other nodes in its configuration than in this one";
                return Err((node, why.to_owned()));
            }
            // It knows nothing that could be forgotten.
            if reached.log == LogEnd::default() {
                let why = "it waits to be let in by a cluster, and does not begin one";
                return Err((node, why.to_owned()));
            }
        }
        Ok(reached)
    }

    /// Writes into the log why this node still waits after a round, if it is not only because the others start a little
    /// later.
    fn report(&mut self, now: Monotonic) {
        if self.has_begun || self.is_open() {
            return;
        }
        if let Some((node, cluster)) = self.elsewhere.first_key_value() {
            if self.trouble.note("elsewhere") {
                tracing::warn!(
                    node = %format_args!("{:016x}", node.0),
                    cluster = cluster.map(|cluster| format!("{cluster:016x}")),
                    "raft: there is a cluster already, and its members are not the nodes in the configuration of this one. \
                     If this node is a member, the leader tells it everything. If not, it waits to be let in (CLUSTER MEET)"
                );
            }
        } else if let (Err((node, why)), true) = (self.all_together(), self.takes_long(now)) {
            let node = format!("{:016x}", node.0);
            if self.trouble.note(&format!("{node}: {why}")) {
                tracing::warn!(
                    node,
                    why,
                    "raft: there was nothing in the log of this node, so it waits until all nodes in its configuration are \
                     there, and agree on who belongs to the cluster"
                );
            }
        }
    }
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
    /// The configuration of this node names these nodes, itself among them, and it does not have to wait until a cluster
    /// lets it in. If there is nothing in its log, it begins with asking them.
    pub fn begin_with(&mut self, nodes: BTreeSet<NodeId>) {
        if !self.raft.is_whole() {
            self.roll_call = Some(RollCall::new(&self.raft, nodes));
            self.publish_status();
        }
    }

    /// Ask the others, if this node still has to and it is time for that.
    pub(crate) fn call_the_roll(&mut self, now: Monotonic) {
        if self.raft.is_whole() {
            self.roll_call = None;
        }
        if let Some(call) = self.roll_call.as_mut().filter(|call| call.is_due(now)) {
            let others = call.begin_round(now);
            self.ask_all(others);
        }
    }

    fn ask_all(&self, others: BTreeSet<NodeId>) {
        for from in others {
            let places = self.places_of(from);
            let (rt, inbox) = (self.rt.clone(), self.inbox_tx.clone());
            let security = self.security.clone();
            self.rt.spawn_on_shard(async move {
                let answer = ask(&rt, from, &places, security.as_ref()).await;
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
            Next::Wait => call.report(now),
            Next::AskAgain => {
                let others = call.begin_round(now);
                self.ask_all(others);
            }
            Next::Begin(_) if self.raft.is_whole() => {
                tracing::info!(
                    "raft: all nodes in the configuration of this one are there, and have nothing in their logs, so the \
                     cluster begins"
                );
                self.roll_call = None;
            }
            // It goes on asking. If the one who knows the most loses its disk, too, nobody knows that much any more.
            Next::Begin(others) => tracing::info!(
                entry = others.log.index,
                "raft: this node has lost its log, or a part of it, and nobody leads the others. It votes only for those \
                 who know everything up to this entry"
            ),
        }
    }
}

/// Whether this node belongs to a cluster, and has not forgotten anything.
fn is_member(who: &Who) -> bool {
    who.is_whole && who.has_log()
}

/// The log of whoever sends this goes on until here, at least.
fn least_log(msg: &RaftMsg) -> LogEnd {
    match *msg {
        RaftMsg::RequestVote {
            last_log_term: term,
            last_log_index: index,
            ..
        }
        | RaftMsg::PreVote {
            last_log_term: term,
            last_log_index: index,
            ..
        } => LogEnd { term, index },
        // The first thing that a leader does is to add an entry of its own term.
        RaftMsg::AppendEntries { term, .. } | RaftMsg::InstallSnapshot { term, .. } => {
            LogEnd { term, index: 1 }
        }
        _ => LogEnd::default(),
    }
}

/// Asks `node`, which is at one of these places.
async fn ask<R>(
    rt: &R,
    node: NodeId,
    places: &[PeerEndpoint],
    security: Option<&ClusterSecurity>,
) -> Result<Who, String>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    let mut failed = Vec::new();
    for place in places {
        let answer = tokio::select! {
            answer = who_is(rt, place, security) => answer.map_err(|why| why.to_string()),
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
mod tests {
    use super::*;
    use crate::{Envelope, NodeHandle, run_listener};
    use ironcache_env::{SplitMix64, SystemEnv};
    use ironcache_raft::{EntryPayload, LogEntry, MemStorage, Members, RaftConfig};
    use ironcache_runtime::TokioRuntime;
    use tokio::net::TcpListener;

    /// The configuration of the node that asks.
    const OURS: [u64; 3] = [1, 2, 3];

    type Answer = Result<Who, String>;

    /// The node 1. There was nothing in its log when it was started, so it asks the others.
    struct Asking {
        raft: RaftNode<MemStorage>,
        call: RollCall,
        now: Monotonic,
    }

    impl Asking {
        fn new(nodes: impl IntoIterator<Item = u64>) -> Self {
            let storage = MemStorage::new();
            let raft = RaftNode::new(NodeId(1), BTreeSet::new(), storage, RaftConfig::default());
            let call = RollCall::new(&raft, nodes.into_iter().map(NodeId).collect());
            Asking {
                raft,
                call,
                now: Monotonic::ZERO,
            }
        }

        fn wait(&mut self, time: Duration) {
            self.now = self.now.saturating_add(time);
        }

        /// In the next round the others give these answers. Returns what comes after that.
        fn round(&mut self, answers: impl IntoIterator<Item = Answer>) -> Next {
            assert!(self.call.is_due(self.now));
            let others = self.call.begin_round(self.now);
            let mut next = Next::Wait;
            for (node, answer) in others.into_iter().zip(answers) {
                assert_eq!(next, Next::Wait);
                let (mut random, mut out) = (SplitMix64::new(7), Effects::new());
                let heard = (node, answer);
                next = self
                    .call
                    .hears(&mut self.raft, heard, self.now, &mut random, &mut out);
            }
            next
        }

        /// Because of whom it still waits, after a round is over, and why.
        fn why(&self) -> (u64, String) {
            let (node, why) = self.call.all_together().unwrap_err();
            (node.0, why)
        }

        /// `from` wants to lead them, and its log ends there. Returns whether the node listens to that.
        fn listens_to(&mut self, from: u64, (last_log_term, last_log_index): (u64, u64)) -> bool {
            let msg = RaftMsg::PreVote {
                term: 9,
                candidate: NodeId(from),
                last_log_index,
                last_log_term,
            };
            self.call.listens_to(NodeId(from), &msg, None, self.now)
        }
    }

    fn reached(term: u64, index: u64) -> Reached {
        Reached {
            term,
            log: LogEnd { term, index },
        }
    }

    /// A node that has nothing in its log either, and is in this one of its lives.
    fn blank(life: u64) -> Who {
        Who {
            id: String::new(),
            cluster: None,
            is_waiting: false,
            life,
            reached: Reached::default(),
            is_whole: false,
            voters: Some(mark_of(&OURS.map(NodeId).into())),
        }
    }

    /// A node that belongs to the cluster, and whose log ends there.
    fn member(term: u64, index: u64) -> Who {
        Who {
            reached: reached(term, index),
            is_whole: true,
            ..blank(1)
        }
    }

    /// As far as that node knows, the cluster has other members.
    fn with_others(who: Who) -> Who {
        Who {
            voters: Some(7),
            ..who
        }
    }

    fn nobody() -> Answer {
        Err("it does not answer".to_owned())
    }

    fn run(test: impl Future<Output = ()>) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        tokio::task::LocalSet::new().block_on(&runtime, test);
    }

    /// One of them may lose its disk while the others give their answers.
    #[test]
    fn a_cluster_begins_once_all_were_there_at_the_same_time() {
        let mut node = Asking::new(OURS);
        assert_eq!(node.round([Ok(blank(1)), nobody()]), Next::Wait);
        assert_eq!(node.why(), (3, "it does not answer".to_owned()));
        for (life, next) in [(1, Next::AskAgain), (2, Next::AskAgain)] {
            assert_eq!(node.round([Ok(blank(1)), Ok(blank(life))]), next);
        }
        assert_eq!(node.round([nobody(), Ok(blank(2))]), Next::Wait);
        let all = || [Ok(blank(1)), Ok(blank(2))];
        assert_eq!(node.round(all()), Next::AskAgain);
        assert!(!node.raft.is_whole());
        assert_eq!(node.round(all()), Next::Begin(Reached::default()));
        assert!(node.raft.is_whole());
        assert_eq!(node.raft.voters(), &OURS.map(NodeId).into());
    }

    /// Otherwise some of them could begin without the others.
    #[test]
    fn a_cluster_only_begins_if_all_want_the_same_one() {
        let waits = Who {
            voters: None,
            is_waiting: true,
            ..blank(1)
        };
        for (other, expected) in [
            (with_others(blank(1)), "other nodes in its configuration"),
            (waits, "it waits to be let in"),
        ] {
            let mut node = Asking::new(OURS);
            for _ in 0..3 {
                assert_eq!(node.round([Ok(blank(1)), Ok(other.clone())]), Next::Wait);
                node.wait(PAUSE);
            }
            let (who, why) = node.why();
            assert!(who == 3 && why.contains(expected), "{who}: {why}");
            assert!(!node.call.is_elsewhere());
        }
    }

    /// If somebody can lead them without this node, it has said so by then.
    #[test]
    fn a_node_takes_part_if_nobody_leads_the_others() {
        // The last one only waits until somebody lets it in, but it has got a part of the log already.
        let part = Who {
            reached: Reached {
                term: 8,
                ..reached(5, 6)
            },
            is_whole: false,
            voters: None,
            ..blank(1)
        };
        let mut node = Asking::new([1, 2, 3, 4]);
        let ours = Some(mark_of(&[1, 2, 3, 4].map(NodeId).into()));
        let us = |who: Who| Who {
            voters: who.voters.and(ours),
            ..who
        };
        let all = |life| [member(5, 4), blank(life), part.clone()].map(|who| Ok(us(who)));
        assert_eq!(node.round(all(1)), Next::AskAgain);
        assert_eq!(node.round(all(1)), Next::Wait);
        node.wait(node.call.patience);
        // One of them was started again meanwhile.
        assert_eq!(node.round(all(2)), Next::AskAgain);
        node.wait(node.call.patience / 2);
        assert_eq!(node.round(all(2)), Next::Wait);
        node.wait(node.call.patience / 2);
        let furthest = Reached {
            term: 8,
            ..reached(5, 6)
        };
        assert_eq!(node.round(all(2)), Next::Begin(furthest));
        assert_eq!(node.raft.current_term(), 8);
        assert!(!node.raft.is_whole());

        // It goes on asking, but only if there is less now, that means something.
        assert_eq!(node.round(all(2)), Next::Wait);
        let with_more = || [member(9, 9), blank(2), blank(3)].map(|who| Ok(us(who)));
        assert_eq!(node.round(with_more()), Next::AskAgain);
        node.wait(node.call.patience);
        assert_eq!(node.round(with_more()), Next::Wait);
        let with_less = || [member(5, 4), blank(2), blank(4)].map(|who| Ok(us(who)));
        assert_eq!(node.round(with_less()), Next::AskAgain);
        node.wait(node.call.patience);
        assert_eq!(node.round(with_less()), Next::Begin(reached(5, 4)));

        // With one of them it is not clear what it wants.
        let mut node = Asking::new(OURS);
        for _ in 0..3 {
            let all = [Ok(member(5, 4)), Ok(with_others(blank(1)))];
            assert_eq!(node.round(all), Next::Wait);
            node.wait(node.call.patience);
        }
        assert!(node.why().1.contains("other nodes in its configuration"));
        assert!(!node.call.is_elsewhere());
    }

    #[test]
    fn a_node_does_not_begin_anything_beside_a_cluster_with_other_members() {
        let mut node = Asking::new(OURS);
        let there = || Ok(with_others(member(5, 4)));
        for (answers, is_elsewhere) in [
            // One of them is enough to know that.
            ([there(), nobody()], true),
            ([nobody(), Ok(blank(1))], true),
            ([nobody(), nobody()], true),
            // It has lost its disk, so it does not know any more.
            ([Ok(blank(2)), nobody()], false),
            ([nobody(), there()], true),
            ([there(), there()], true),
            // By now, this node belongs to it.
            ([Ok(member(6, 5)), Ok(member(6, 5))], false),
        ] {
            assert_eq!(node.call.is_elsewhere(), node.listens_to(2, (9, 9)));
            let next = node.round(answers);
            assert_eq!(node.call.is_elsewhere(), is_elsewhere);
            assert_eq!(
                next == Next::Wait,
                is_elsewhere || node.call.lives.is_empty()
            );
            node.wait(PAUSE);
        }

        // These two are certain that they belong to different ones.
        let mut node = Asking::new(OURS);
        let certain = |cluster| {
            let cluster = Some(cluster);
            let member = member(5, 4);
            Ok(Who { cluster, ..member })
        };
        assert_eq!(node.round([certain(7), certain(8)]), Next::Wait);
        assert_eq!(node.round([certain(7), certain(8)]), Next::Wait);
        assert!(node.why().1.contains("it belongs to the cluster"));
        assert_eq!(node.round([certain(8), certain(8)]), Next::AskAgain);
    }

    /// The configuration names nodes that were removed long ago. The members come and go without it.
    #[test]
    fn a_node_hears_of_a_cluster_that_its_configuration_does_not_name() {
        let all = || [Ok(member(5, 4)), Ok(blank(1))];
        for (stranger, is_elsewhere) in [((5, 4), false), ((5, 5), true), ((6, 1), true)] {
            let mut node = Asking::new(OURS);
            node.listens_to(4, stranger);
            // This one knows less, so what the first one has said still counts.
            node.listens_to(5, (1, 1));
            let next = if is_elsewhere {
                Next::Wait
            } else {
                Next::AskAgain
            };
            assert_eq!(node.round(all()), next);
            assert_eq!(node.call.is_elsewhere(), is_elsewhere);
            node.wait(node.call.patience / 2);
            assert_eq!(node.round(all()), Next::Wait);
            assert_eq!(node.call.is_elsewhere(), is_elsewhere);
            // By now it may be gone.
            node.wait(node.call.patience / 2);
            assert_ne!(node.round(all()), Next::Wait);
            assert!(!node.call.is_elsewhere());
        }

        // Those that the configuration names have all lost their disks, but there is a cluster.
        let mut node = Asking::new(OURS);
        node.listens_to(4, (1, 1));
        for _ in 0..3 {
            assert_eq!(node.round([Ok(blank(1)), Ok(blank(1))]), Next::Wait);
        }
        assert!(node.call.is_elsewhere());

        // Somebody who leads the others has at least one entry of this term.
        let mut node = Asking::new(OURS);
        let leads = RaftMsg::AppendEntries {
            term: 6,
            leader: NodeId(4),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        };
        node.call
            .listens_to(NodeId(4), &leads, Some(77), Monotonic::ZERO);
        node.round(all());
        assert_eq!(node.call.elsewhere, [(NodeId(4), Some(77))].into());
    }

    /// This node may have helped to elect somebody, and the one who has led the others before may not know that yet.
    #[test]
    fn a_node_listens_to_the_others_once_enough_have_said_in_which_term_they_are() {
        for (count, enough) in [(2, 1), (3, 2), (4, 2), (5, 3), (6, 3), (7, 4)] {
            for witnesses in 0..count {
                let mut node = Asking::new(1..=count);
                let part = Who {
                    is_whole: false,
                    ..member(5, 4)
                };
                let all = (1..count).map(|nth| {
                    if nth <= witnesses {
                        Ok(member(4 + nth, 4))
                    } else if nth % 2 == 0 {
                        Ok(part.clone())
                    } else {
                        nobody()
                    }
                });
                // With this configuration they would all be from another cluster.
                node.call.nodes = OURS.map(NodeId).into();
                assert!(!node.listens_to(2, (9, 9)));
                node.round(all);
                node.call.nodes = (1..=count).map(NodeId).collect();
                assert!(!node.call.is_elsewhere());
                let listens = node.listens_to(2, (9, 9));
                assert_eq!(listens, witnesses >= enough, "{witnesses} of {count}");
                if witnesses > 0 {
                    assert!(node.raft.current_term() >= 4 + witnesses);
                }
            }
        }
    }

    #[test]
    fn a_node_does_not_ask_too_often() {
        let mut node = Asking::new(OURS);
        let moment = Duration::from_millis(250);
        let mut rounds = Vec::new();
        for _ in 0..40 {
            if node.call.is_due(node.now) {
                rounds.push(node.now.as_millis());
                node.round([nobody(), nobody()]);
            }
            node.wait(moment);
        }
        assert_eq!(rounds[..4], [0, 250, 500, 750]);
        assert_eq!(rounds[rounds.len() - 3..], [7000, 8000, 9000]);
        // The answers of the last round are still missing.
        node.call.begin_round(node.now);
        node.wait(LONG);
        assert!(!node.call.is_due(node.now));
    }

    /// Its configuration is an old one. The cluster has another member by now.
    #[test]
    fn a_node_asks_until_it_has_everything() {
        run(async {
            let nodes: BTreeSet<_> = OURS.map(NodeId).into();
            let now_there: BTreeSet<_> = [1, 2, 3, 4].map(NodeId).into();
            let begins = || {
                let (raft, env) = (Asking::new(OURS).raft, SystemEnv::new());
                let (mut node, handle) =
                    RaftClusterBusNode::new(raft, env, TokioRuntime::new(), BTreeMap::new());
                node.begin_with(OURS.map(NodeId).into());
                let effects = node.start(Monotonic::ZERO);
                node.tell(effects);
                (node, handle.with_name(&"1".repeat(40)))
            };
            let (mut node, handle) = begins();
            let says = || handle.who().unwrap();
            assert!(!says().is_waiting && !says().is_whole);
            assert_eq!(says().voters, Some(mark_of(&nodes)));
            let mut hears = |event| {
                let effects = node.take(event, Monotonic::ZERO);
                let is_taken = effects.is_some();
                if let Some(effects) = effects {
                    node.tell(effects);
                }
                is_taken.then_some(node.roll_call.is_some())
            };
            let from_the_leader = |msg| Event::Inbound {
                from: NodeId(2),
                msg,
                envelope: Envelope::default(),
            };
            let answer = |from, answer| Event::Answer {
                from: NodeId(from),
                answer,
            };

            // The first three entries, in one piece.
            let first_part = RaftMsg::InstallSnapshot {
                term: 5,
                leader_id: NodeId(2),
                last_included_index: 3,
                last_included_term: 5,
                offset: 0,
                data: ironcache_raft::CountingSm::new().snapshot(),
                done: true,
                members: Members {
                    cluster: 9,
                    ..Members::of(now_there.clone())
                },
            };
            assert_eq!(hears(from_the_leader(first_part.clone())), None);
            hears(answer(2, Ok(with_others(member(5, 4)))));
            hears(answer(3, nobody()));
            assert!(says().is_waiting);
            assert_eq!(hears(from_the_leader(first_part)), Some(true));
            assert_eq!(hears(Event::MembershipTick), Some(true));
            assert_eq!(says().reached, reached(5, 3));
            assert!(!says().is_waiting && !says().is_whole);
            assert_eq!(says().voters, Some(mark_of(&nodes)));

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
            hears(from_the_leader(rest)).unwrap();
            assert!(says().is_whole);
            assert_eq!(says().voters, Some(mark_of(&now_there)));
            assert_eq!(hears(Event::MembershipTick), Some(false));
            // Somebody still answers.
            assert_eq!(hears(answer(3, Ok(blank(1)))), Some(false));
            let life = says().life;

            // These are the first nodes of a new cluster.
            let (mut node, handle) = begins();
            assert_ne!(handle.who().unwrap().life, life);
            for from in [2, 3, 2, 3] {
                assert!(node.roll_call.is_some());
                let answer = answer(from, Ok(blank(1)));
                let effects = node.take(answer, Monotonic::ZERO).unwrap();
                node.tell(effects);
            }
            assert!(node.roll_call.is_none());
            let who = handle.who().unwrap();
            assert!(!who.is_waiting && who.is_whole);
            assert_eq!(who.voters, Some(mark_of(&nodes)));
        });
    }

    #[test]
    fn it_has_to_be_the_right_node_that_answers() {
        run(async {
            let name = |node: u64| node.to_string().repeat(40);
            let id = |node| node_id_from_announce(&name(node));
            let mut places = Vec::new();
            for node in [2, 3] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener.local_addr().unwrap().port();
                places.push(PeerEndpoint::new("127.0.0.1", port));
                let handle = NodeHandle::for_test(id(node), None).with_name(&name(node));
                tokio::task::spawn_local(run_listener(TokioRuntime::new(), listener, handle));
            }
            let ask = async |node| ask(&TokioRuntime::new(), id(node), &places, None).await;
            for node in [2, 3] {
                assert_eq!(ask(node).await.unwrap().id, name(node));
            }
            let why = ask(4).await.unwrap_err();
            for (node, place) in [2, 3].into_iter().zip(&places) {
                let reason = format!("{place}: this is the node {}", name(node));
                assert!(why.contains(&reason), "{why}");
            }
        });
    }
}

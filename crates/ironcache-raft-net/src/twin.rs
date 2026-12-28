// SPDX-License-Identifier: MIT OR Apache-2.0
//! Two servers that run with the id of one node.
//!
//! A node has one vote, and it goes by what it has confirmed before. If two servers run with its id, each of them only knows
//! what it has confirmed itself, but the others count both as one. So something could be decided without a majority, and
//! what was decided could get lost.
//!
//! That happens when somebody copies something: the configuration of a node without giving the new one an id of its own, or a
//! whole machine. Or a node has moved to another machine, and one day the old one is switched on again.
//!
//! - Before a node takes part, it looks for itself ([`RaftClusterBusNode::twin`]): where it is by its own configuration, where
//!   it was by its log, and where the others say that it is. If another server with its id is there, it does not start.
//! - If the two don't see each other at that moment, both run. But every message says which process of a node has sent it
//!   ([`Envelope::life`]). When a node is started again, the process before is gone. So if both go on to say something, there
//!   are two servers ([`Lives`]), and the log says so.

use core::time::Duration;
use std::collections::BTreeSet;
use std::fmt;
use std::net::IpAddr;

use ironcache_clusterbus::PeerEndpoint;
use ironcache_env::Monotonic;
use ironcache_raft::{NodeId, RaftStorage, StateMachine};
use ironcache_runtime::Runtime;
use tokio::task::JoinSet;

use crate::links::bus_of;
use crate::roll_call::ask;
use crate::{Address, Envelope, RaftClusterBusNode};

/// Whoever is there answers within some milliseconds. For all others together, a start does not wait longer than this.
const PATIENCE: Duration = Duration::from_secs(1);

/// What a process has sent can still arrive when the next one has begun already. But that is over after a while.
const LATE: Duration = Duration::from_secs(5);

/// So often the log says that there are two.
const AGAIN: Duration = Duration::from_secs(60);

/// So many processes of a node the others remember.
const MOST: usize = 8;

/// A process of another node, and what goes with its messages.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Life {
    /// See [`Who::life`](crate::Who::life).
    number: u64,
    address: Option<Address>,
    postmark: Option<IpAddr>,
    /// Its last message has come then.
    at: Monotonic,
    /// If the node has had another process since then, and this one still sends messages: since when it does.
    goes_on: Option<Monotonic>,
}

impl fmt::Display for Life {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.address {
            Some((host, port)) => write!(f, "{host}:{port}")?,
            None => f.write_str("unknown")?,
        }
        match self.postmark {
            Some(from) => write!(f, " (its messages come from {from})"),
            None => Ok(()),
        }
    }
}

/// The processes of another node from which this one has heard, in the order in which they have begun.
#[derive(Debug, Default)]
pub(crate) struct Lives {
    all: Vec<Life>,
    /// When the log has said the last time that there are two at once.
    reported: Option<Monotonic>,
}

impl Lives {
    /// One of them has sent something. If there are two at once, and the log has to say so now, returns both.
    fn note(&mut self, mut life: Life) -> Option<[Life; 2]> {
        let now = life.at;
        let is_over = |since: Monotonic, long| now.saturating_duration_since(since) >= long;
        let is_it = |its: &Life| its.number == life.number;
        let Some(place) = self.all.iter().position(is_it) else {
            // As far as anybody can tell now, the node was started again.
            if self.all.len() >= MOST {
                self.all.remove(0);
            }
            self.all.push(life);
            return None;
        };
        let before = self.all.remove(place);
        let latest = self.all[place..].last();
        let Some(latest) = latest.filter(|latest| !is_over(latest.at, LATE)) else {
            // It is the latest one itself, or that one is gone.
            self.all.push(life);
            return None;
        };
        // After a longer pause, it counts anew.
        let goes_on = before.goes_on.filter(|_| !is_over(before.at, LATE));
        let goes_on = goes_on.unwrap_or(now);
        life.goes_on = Some(goes_on);
        // The latest one has said something all the time, too.
        let are_two = latest.at.saturating_duration_since(goes_on) >= LATE;
        let is_said = self.reported.is_some_and(|before| !is_over(before, AGAIN));
        let both = (are_two && !is_said).then(|| [latest.clone(), life.clone()]);
        if both.is_some() {
            self.reported = Some(now);
        }
        self.all.insert(place, life);
        both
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
    /// Where another server listens that has the id of this node, if there is one. This node must not listen yet, or it finds
    /// itself.
    ///
    /// If one of the two has moved, only the others may know where the other one is: this node may have been away for so long
    /// that its own log and its configuration are old.
    pub async fn twin(&self) -> Option<PeerEndpoint> {
        let me = self.raft.id();
        let ask_at = |node, places: Vec<PeerEndpoint>| {
            let (rt, security) = (self.rt.clone(), self.security.clone());
            async move {
                let who = ask(&rt, node, &places, security.as_ref(), None).await;
                (node, places, who)
            }
        };
        let others = self.raft.members().all().chain(self.peers.keys().copied());
        let others: BTreeSet<_> = others.filter(|node| *node != me).collect();
        let mut asked = JoinSet::new();
        for node in others {
            asked.spawn_local(ask_at(node, self.places_of(node)));
        }
        let own = self.address.as_ref().map(bus_of);
        // Nobody has said anything yet, so this is what the log says.
        let mut next: Vec<_> = own.into_iter().chain(self.places_of(me)).collect();
        let mut known = Vec::new();
        let looking = async {
            loop {
                for place in next.drain(..) {
                    if !known.contains(&place) {
                        asked.spawn_local(ask_at(me, vec![place.clone()]));
                        known.push(place);
                    }
                }
                let Ok((node, mut places, Ok(who))) = asked.join_next().await? else {
                    continue;
                };
                if node != me {
                    let its = who.members.get(&me);
                    next.extend(its.and_then(|member| member.place.clone()));
                } else if !is_another(who.cluster, self.raft.cluster()) {
                    return places.pop();
                }
            }
        };
        tokio::select! {
            found = looking => found,
            () = self.rt.timer(PATIENCE) => None,
        }
    }

    /// `node` has sent something, and this went with it.
    pub(crate) fn note_sender(&mut self, node: NodeId, envelope: &Envelope, at: Monotonic) {
        let address = envelope.address.clone();
        if let Some(address) = address.clone() {
            self.note_address(node, address, at);
        }
        let Some(number) = envelope.life.filter(|_| self.is_member(node)) else {
            return;
        };
        let life = Life {
            number,
            address,
            postmark: envelope.postmark,
            at,
            goes_on: None,
        };
        if let Some([one, other]) = self.lives.entry(node).or_default().note(life) {
            tracing::error!(
                node = %format_args!("{:016x}", node.0),
                %one,
                %other,
                "raft: two servers run with the id of this node. The others take both for one, so what the cluster has decided \
                 can get lost. Stop one of them at once, and see to it that it can't come back (docs/RUNBOOK.md, \"Two servers \
                 with one id\")"
            );
        }
    }
}

/// Whether these are two clusters. Their nodes may have the same ids. `None`: the node does not know its cluster yet.
fn is_another(one: Option<u64>, other: Option<u64>) -> bool {
    one.zip(other).is_some_and(|(one, other)| one != other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::roll_call::tests::{address_of, blank, id, run, says};
    use crate::{Member, Who};
    use ironcache_env::SystemEnv;
    use ironcache_raft::{ConfigCmd, EntryPayload, LogEntry, MemStorage, RaftConfig, RaftNode};
    use ironcache_runtime::TokioRuntime;
    use std::collections::BTreeMap;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    /// Somebody who listens there, but never says anything.
    async fn silent() -> (TcpListener, PeerEndpoint) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        (listener, PeerEndpoint::new("127.0.0.1", port))
    }

    /// Node 2 answers there. It says that node 1 is at this place.
    async fn says_it_is_at(place: &PeerEndpoint) -> PeerEndpoint {
        let one = Member {
            votes: true,
            voted: true,
            place: Some(place.clone()),
        };
        let mut who = blank(1);
        who.members.insert(id(1), one);
        says(2, who).await
    }

    /// What node 1 finds. By its configuration, it is at `own` itself, and node 2 is at `two`. Its log says of these nodes that
    /// they have moved there.
    async fn finds(
        own: &PeerEndpoint,
        two: &PeerEndpoint,
        log: &[(u64, &PeerEndpoint)],
    ) -> Option<PeerEndpoint> {
        let mut storage = MemStorage::new();
        storage.set_cluster(7);
        for (index, (name, place)) in (1..).zip(log) {
            let (host, port) = address_of(place);
            let id = name.to_string().repeat(40);
            let moves = ConfigCmd::SetAddress { id, host, port };
            storage.append(LogEntry {
                term: 1,
                index,
                payload: EntryPayload::Config(moves),
            });
        }
        let voters = [1, 2].map(id).into();
        let raft = RaftNode::new(id(1), voters, storage, RaftConfig::default());
        let peers = BTreeMap::from([(id(2), two.clone())]);
        let (rt, env) = (TokioRuntime::new(), SystemEnv::new());
        let mut node = RaftClusterBusNode::new(raft, env, rt, peers).0;
        node.set_address(address_of(own));
        node.twin().await
    }

    #[test]
    fn a_node_finds_another_server_with_its_id() {
        run(async {
            let there = says(1, blank(1)).await;
            let gone = silent().await.1;
            assert_eq!(finds(&there, &gone, &[]).await.as_ref(), Some(&there));
            let log = [(1, &there), (2, &gone)];
            assert_eq!(finds(&gone, &gone, &log).await.as_ref(), Some(&there));
            // The others know best where it is. Not all of them are where they were.
            let two = says_it_is_at(&there).await;
            assert_eq!(finds(&gone, &two, &[]).await.as_ref(), Some(&there));
            let log = [(2, &two)];
            assert_eq!(finds(&gone, &gone, &log).await.as_ref(), Some(&there));

            // It was there, but now there is nobody, or another node, or one of another cluster.
            let another = says(3, blank(1)).await;
            let cluster = Some(8);
            let stranger = says(
                1,
                Who {
                    cluster,
                    ..blank(1)
                },
            )
            .await;
            for place in [&gone, &another, &stranger] {
                let two = says_it_is_at(place).await;
                assert_eq!(finds(place, &two, &[(1, place)]).await, None);
            }
        });
    }

    #[test]
    fn a_node_does_not_wait_for_whoever_does_not_answer() {
        run(async {
            let there = says(1, blank(1)).await;
            let ((_one, one), (_two, two)) = (silent().await, silent().await);
            let knows_it = says_it_is_at(&there).await;
            let found = finds(&one, &knows_it, &[(1, &two)]).await;
            assert_eq!(found, Some(there));
            // Each of the two alone would take longer than that.
            let log = [(2, &two)];
            let found = timeout(PATIENCE * 3, finds(&one, &one, &log)).await;
            assert_eq!(found, Ok(None));
        });
    }

    /// Of which processes the log says that they are two, and when, if they send something in this order. The time is in
    /// seconds.
    fn reports(messages: impl IntoIterator<Item = (u64, u64)>) -> Vec<(u64, [u64; 2])> {
        let mut lives = Lives::default();
        let mut reports = Vec::new();
        for (seconds, number) in messages {
            let life = Life {
                number,
                address: None,
                postmark: None,
                at: Monotonic::from_since_origin(Duration::from_secs(seconds)),
                goes_on: None,
            };
            if let Some(both) = lives.note(life) {
                reports.push((seconds, both.map(|life| life.number)));
            }
            assert!(lives.all.len() <= MOST);
        }
        reports
    }

    /// The first one says something every second, the second one from the tenth second on, and each of them until then.
    fn two(first: u64, second: u64) -> Vec<(u64, u64)> {
        let says = |at| {
            let first = (at < first).then_some((at, 1));
            let second = (10..second).contains(&at).then_some((at, 2));
            [first, second]
        };
        (0..200).flat_map(says).flatten().collect()
    }

    #[test]
    fn two_servers_with_one_id_are_noticed_by_what_they_send() {
        let every_minute = [17, 77, 137, 197].map(|at| (at, [2, 1]));
        assert_eq!(reports(two(200, 200)), every_minute);
        // Until one of them is gone.
        for (first, second) in [(100, 200), (200, 100)] {
            assert_eq!(reports(two(first, second)), every_minute[..2]);
        }
        // The others only hear something of one of them now and then.
        for (quiet, first) in [(1, 20), (2, 21)] {
            let messages = two(200, 200);
            let is_heard = |&(at, number): &(u64, u64)| number != quiet || at % 4 == 0;
            let reports = reports(messages.into_iter().filter(is_heard));
            let every_minute = [0, 60, 120].map(|later| (first + later, [2, 1]));
            assert_eq!(reports, every_minute);
        }
        let three = two(200, 200).into_iter().flat_map(|(at, number)| {
            let third = (at > 20 && number == 2).then_some((at, 3));
            [Some((at, number)), third].into_iter().flatten()
        });
        let who: Vec<_> = reports(three).into_iter().map(|(_, both)| both).collect();
        assert_eq!(who[0], [2, 1]);
        assert!(who.len() == 4 && who[1..].iter().all(|both| both[0] == 3));
    }

    #[test]
    fn a_node_that_is_started_again_is_only_one() {
        // For a few seconds, something still comes from the process that is gone.
        for late in 10..16 {
            assert_eq!(reports(two(late, 200)), [], "{late}");
        }
        // When a broken line works again, something can arrive that was sent long ago.
        for late in [30, 60, 90] {
            let old = [(10, 1), (late, 1)];
            let mut messages: Vec<_> = two(10, 200).into_iter().chain(old).collect();
            messages.sort_by_key(|(at, _)| *at);
            assert_eq!(reports(messages), [], "{late}");
        }
        // The new one ends right away, and the one before goes on.
        assert_eq!(reports(two(200, 14)), []);
        // It does not get any further, and is started again every second.
        let again = (0..100).flat_map(|at| [(at, at), (at, at + 1)]);
        assert_eq!(reports(again), []);
    }
}

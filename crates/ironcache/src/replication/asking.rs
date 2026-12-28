// SPDX-License-Identifier: MIT OR Apache-2.0
//! How much other nodes have of a primary.
//!
//! The primary itself wants to know that when it was started again ([`super::comeback`]), and each of its replicas wants to
//! know it before it takes its place ([`super::control`]). Some nodes may never answer. So nobody waits for an answer: the
//! nodes are asked again and again, and whoever has to decide something looks at what they have said last.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use ironcache_cluster::NodeEntry;
use ironcache_clusterbus::ClusterSecurity;
use ironcache_env::Monotonic;
use ironcache_repl::wire::{Has, Preamble, Question};
use tokio::io::AsyncWriteExt as _;
use tokio::task::JoinSet;
use tokio::time::sleep;

use super::{PATIENCE, Shard, dial, in_time, read_block, unknown};

/// As long as it takes to ask so many times, an answer is fresh. After that the node may be gone.
const FRESH: u32 = 5;

/// The last answer of a node.
#[derive(Debug, Clone, Copy)]
pub(super) struct Said {
    pub(super) has: Has,
    /// It has said that so long ago.
    pub(super) age: Duration,
    /// Whether the node should still be there.
    pub(super) is_fresh: bool,
}

impl Said {
    /// It has said that at this time, and for so long that is fresh. `None`: it is too long ago.
    pub(super) fn new(
        (at, has): (Monotonic, Has),
        now: Monotonic,
        fresh: Duration,
    ) -> Option<Self> {
        let age = now.saturating_duration_since(at);
        let is_fresh = age <= fresh;
        (age <= PATIENCE).then_some(Said { has, age, is_fresh })
    }
}

/// A node that is asked.
struct Asked {
    /// Where it is, as far as whoever wants to know this has heard. It can move.
    node: NodeEntry,
    /// What it has said last at this address, and when.
    said: Option<(Monotonic, Has)>,
    /// Since then it has not been there each time, but nobody, or another node.
    refused_since: Option<Monotonic>,
}

impl Asked {
    /// It is asked at this address from now on.
    fn at(node: &NodeEntry) -> Self {
        Asked {
            node: node.clone(),
            said: None,
            refused_since: None,
        }
    }
}

/// Those that are asked, by their ids.
type Nodes = Rc<RefCell<BTreeMap<Box<str>, Asked>>>;

/// Asks nodes how much they have of a primary, as long as this is there.
pub(super) struct Asking {
    primary: Rc<str>,
    every: Duration,
    nodes: Nodes,
    tasks: JoinSet<()>,
}

impl Asking {
    /// They are asked about `primary`, so often.
    pub(super) fn about(primary: &str, every: Duration) -> Self {
        Asking {
            primary: primary.into(),
            every,
            nodes: Rc::default(),
            tasks: JoinSet::new(),
        }
    }

    /// What `node` has said last. After [`PATIENCE`] that is forgotten, and also when nobody is there any more. The first
    /// time that this is called for a node, there is no answer yet, but from then on it is asked. If it has another address
    /// than before, it is asked there, and what has come from the old one does not count.
    pub(super) fn last_answer(&mut self, shard: &Rc<Shard>, node: &NodeEntry) -> Option<Said> {
        let mut nodes = self.nodes.borrow_mut();
        let Some(asked) = nodes.get_mut(&node.id) else {
            nodes.insert(node.id.clone(), Asked::at(node));
            self.tasks.spawn_local(ask_again_and_again(
                Rc::clone(shard),
                node.id.clone(),
                Rc::clone(&self.primary),
                self.every,
                Rc::clone(&self.nodes),
            ));
            return None;
        };
        if asked.node != *node {
            *asked = Asked::at(node);
        }
        Said::new(asked.said?, shard.replication.now(), self.every * FRESH)
    }

    /// Since when the node `id` has not been at its address each time that it was asked, but nobody, or another node. `None`: it
    /// is there, or that is not clear.
    pub(super) fn refused_since(&self, id: &str) -> Option<Monotonic> {
        self.nodes.borrow().get(id)?.refused_since
    }
}

/// Ask the node `id` how much it has of `primary`, and write down what it says, until nobody wants to know that any more.
async fn ask_again_and_again(
    shard: Rc<Shard>,
    id: Box<str>,
    primary: Rc<str>,
    every: Duration,
    nodes: Nodes,
) {
    loop {
        let Some(node) = nodes.borrow().get(&id).map(|asked| asked.node.clone()) else {
            return;
        };
        let answer = ask(&node, &primary, shard.security.as_ref()).await;
        let now = shard.replication.now();
        if let Some(asked) = nodes
            .borrow_mut()
            .get_mut(&id)
            .filter(|asked| asked.node == node)
        {
            match answer {
                Ok(has) => (asked.said, asked.refused_since) = (Some((now, has)), None),
                Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                    asked.said = None;
                    asked.refused_since.get_or_insert(now);
                }
                Err(e) => {
                    asked.refused_since = None;
                    tracing::debug!(node = %id, error = %e, "ironcache: this node does not say how much it has");
                }
            }
        }
        sleep(every).await;
    }
}

/// Ask `node` how much it has of the node `of`.
pub(super) async fn ask(
    node: &NodeEntry,
    of: &str,
    security: Option<&ClusterSecurity>,
) -> io::Result<Has> {
    let question = Question::CopyOf {
        asked: node.id.to_string(),
        of: of.to_owned(),
    };
    let mut stream = dial(node, Preamble::QUESTION, security).await?;
    stream.write_all(&question.to_bytes()).await?;
    stream.flush().await?;
    let answer = in_time(PATIENCE, read_block(&mut stream)).await?;
    if answer.is_empty() {
        // `NOT_ME`. So the right one is not there, just like at an address where nobody is.
        let why = "another node has its address now";
        return Err(io::Error::new(io::ErrorKind::ConnectionRefused, why));
    }
    Has::from_bytes(&answer).ok_or_else(unknown)
}

#[cfg(test)]
mod tests {
    use super::super::made_up::with_a_primary;
    use super::super::source::say;
    use super::*;
    use crate::test_shard::until;
    use ironcache_repl::status::Point;
    use ironcache_repl::wire::NOT_ME;
    use ironcache_runtime::test_ports::port_for_node;
    use tokio::time::timeout;

    const EVERY: Duration = Duration::from_millis(50);

    #[test]
    fn a_node_is_asked_again_and_again() {
        with_a_primary(|shard, other| async move {
            let node = shard.map.my_primary().unwrap();
            let mut asking = Asking::about("somebody", EVERY);
            assert!(asking.last_answer(&shard, &node).is_none());
            let point = |position| Point { run: 5, position };
            let answers = [Some(point(1)), None, Some(point(2))];
            for (copy, is_leaving) in answers.into_iter().zip([false, false, true]) {
                let (mut stream, question) = other.hears().await;
                let (asked, of) = (node.id.to_string(), "somebody".to_owned());
                assert_eq!(question, Question::CopyOf { asked, of });
                let has = Has { copy, is_leaving };
                say(&mut stream, &has.to_bytes()).await.unwrap();
                until(|| {
                    let said = asking.last_answer(&shard, &node);
                    said.is_some_and(|said| said.has == has && said.is_fresh)
                })
                .await;
            }

            // Now it stands still. What it has said last is still known, but it is not certain any more.
            let (mut stream, _) = other.hears().await;
            until(|| {
                let said = asking.last_answer(&shard, &node).unwrap();
                assert_eq!(said.has.copy, Some(point(2)));
                !said.is_fresh
            })
            .await;
            drop(asking);
            let read = timeout(PATIENCE / 2, read_block(&mut stream)).await;
            let read = read.expect("nobody wants to know it any more");
            assert!(read.is_err(), "the connection is closed");
        });
    }

    #[test]
    fn a_node_that_moves_is_asked_where_it_is_now() {
        with_a_primary(|shard, other| async move {
            let node = shard.map.my_primary().unwrap();
            // Nobody listens there.
            let elsewhere = NodeEntry {
                port: port_for_node(),
                ..node.clone()
            };
            let mut asking = Asking::about("somebody", EVERY);
            until(|| {
                assert!(asking.last_answer(&shard, &elsewhere).is_none());
                asking.refused_since(&node.id).is_some()
            })
            .await;

            // That is not about the place where it is now.
            assert!(asking.last_answer(&shard, &node).is_none());
            assert_eq!(asking.refused_since(&node.id), None);
            let has = Has {
                copy: Some(Point {
                    run: 5,
                    position: 1,
                }),
                is_leaving: false,
            };
            let (mut stream, _) = other.hears().await;
            say(&mut stream, &has.to_bytes()).await.unwrap();
            until(|| {
                let said = asking.last_answer(&shard, &node);
                said.is_some_and(|said| said.has == has)
            })
            .await;

            // It moves again while it is asked, so its answer comes from the old place.
            let (mut stream, _) = other.hears().await;
            assert!(asking.last_answer(&shard, &elsewhere).is_none());
            say(&mut stream, &has.to_bytes()).await.unwrap();
            until(|| {
                assert!(asking.last_answer(&shard, &elsewhere).is_none());
                asking.refused_since(&node.id).is_some()
            })
            .await;
        });
    }

    #[test]
    fn what_a_node_has_said_is_over_when_it_is_not_there_any_more() {
        with_a_primary(|shard, other| async move {
            let node = shard.map.my_primary().unwrap();
            let mut asking = Asking::about("somebody", EVERY);
            assert!(asking.last_answer(&shard, &node).is_none());
            let nothing = Has {
                copy: None,
                is_leaving: false,
            };
            let (mut stream, _) = other.hears().await;
            say(&mut stream, &nothing.to_bytes()).await.unwrap();
            until(|| asking.last_answer(&shard, &node).is_some()).await;
            assert_eq!(asking.refused_since(&node.id), None);

            // Another node has its address now.
            let (mut stream, _) = other.hears().await;
            say(&mut stream, &NOT_ME).await.unwrap();
            until(|| asking.refused_since(&node.id).is_some()).await;
            assert!(asking.last_answer(&shard, &node).is_none());
            let since = asking.refused_since(&node.id);

            // And then nobody.
            drop(other);
            sleep(3 * EVERY).await;
            assert!(asking.last_answer(&shard, &node).is_none());
            assert_eq!(asking.refused_since(&node.id), since);
        });
    }

    #[test]
    fn a_node_that_is_there_again_was_not_away_all_the_time() {
        with_a_primary(|shard, other| async move {
            let node = shard.map.my_primary().unwrap();
            let mut asking = Asking::about("somebody", EVERY);
            assert!(asking.last_answer(&shard, &node).is_none());
            let nothing = Has {
                copy: None,
                is_leaving: false,
            };
            let mut away_since = None;
            // It is there again, and says something. The next time it takes the question, but it does not say anything.
            for answer in [Some(nothing.to_bytes()), None] {
                let (mut stream, _) = other.hears().await;
                say(&mut stream, &NOT_ME).await.unwrap();
                until(|| asking.refused_since(&node.id).is_some()).await;
                assert!(asking.refused_since(&node.id) > away_since);
                away_since = asking.refused_since(&node.id);

                let (mut stream, _) = other.hears().await;
                if let Some(answer) = answer {
                    say(&mut stream, &answer).await.unwrap();
                }
                drop(stream);
                until(|| asking.refused_since(&node.id).is_none()).await;
            }
        });
    }
}

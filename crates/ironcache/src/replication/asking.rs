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
    /// Whether the node should still be there.
    pub(super) is_fresh: bool,
}

/// A node that is asked.
struct Asked {
    /// Where it is, as far as whoever wants to know this has heard. It can move.
    node: NodeEntry,
    /// What it has said last at this address, and when.
    said: Option<(Monotonic, Has)>,
}

/// Those that are asked, by their ids.
type Nodes = Rc<RefCell<BTreeMap<Box<str>, Asked>>>;

/// Asks nodes how much they have of a primary, as long as this is there.
pub(super) struct Asking {
    question: Question,
    every: Duration,
    nodes: Nodes,
    tasks: JoinSet<()>,
}

impl Asking {
    /// They are asked about `primary`, so often.
    pub(super) fn about(primary: &str, every: Duration) -> Self {
        Asking {
            question: Question::CopyOf(primary.to_owned()),
            every,
            nodes: Rc::default(),
            tasks: JoinSet::new(),
        }
    }

    /// What `node` has said last. After [`PATIENCE`] that is forgotten. The first time that this is called for a node, there
    /// is no answer yet, but from then on it is asked. If it has another address than before, it is asked there, and what
    /// has come from the old one does not count.
    pub(super) fn last_answer(&mut self, shard: &Rc<Shard>, node: &NodeEntry) -> Option<Said> {
        let mut nodes = self.nodes.borrow_mut();
        let Some(asked) = nodes.get_mut(&node.id) else {
            let asked = Asked {
                node: node.clone(),
                said: None,
            };
            nodes.insert(node.id.clone(), asked);
            self.tasks.spawn_local(ask_again_and_again(
                Rc::clone(shard),
                node.id.clone(),
                self.question.clone(),
                self.every,
                Rc::clone(&self.nodes),
            ));
            return None;
        };
        if asked.node != *node {
            *asked = Asked {
                node: node.clone(),
                said: None,
            };
        }
        let (at, has) = asked.said?;
        let age = shard.replication.now().saturating_duration_since(at);
        let is_fresh = age <= self.every * FRESH;
        (age <= PATIENCE).then_some(Said { has, is_fresh })
    }
}

/// Ask the node `id` this question, and write down what it says, until nobody wants to know that any more.
async fn ask_again_and_again(
    shard: Rc<Shard>,
    id: Box<str>,
    question: Question,
    every: Duration,
    nodes: Nodes,
) {
    loop {
        let Some(node) = nodes.borrow().get(&id).map(|asked| asked.node.clone()) else {
            return;
        };
        let has = match ask(&node, &question, shard.security.as_ref()).await {
            Ok(has) => Some(has),
            // Nobody is there, and a copy is only in the memory of a server.
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => Some(Has {
                copy: None,
                is_leaving: false,
            }),
            Err(e) => {
                tracing::debug!(node = %id, error = %e, "ironcache: this node does not say how much it has");
                None
            }
        };
        if let (Some(has), Some(asked)) = (has, nodes.borrow_mut().get_mut(&id)) {
            if asked.node == node {
                asked.said = Some((shard.replication.now(), has));
            }
        }
        sleep(every).await;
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

#[cfg(test)]
mod tests {
    use super::super::made_up::with_a_primary;
    use super::super::source::say;
    use super::*;
    use crate::test_shard::until;
    use ironcache_repl::status::Point;
    use ironcache_runtime::test_ports::port_for_node;
    use tokio::time::timeout;

    const EVERY: Duration = Duration::from_millis(50);

    const NOTHING: Has = Has {
        copy: None,
        is_leaving: false,
    };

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
                assert_eq!(question, Question::CopyOf("somebody".to_owned()));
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
                let said = asking.last_answer(&shard, &elsewhere);
                said.is_some_and(|said| said.has == NOTHING)
            })
            .await;

            // That is not about the place where it is now.
            assert!(asking.last_answer(&shard, &node).is_none());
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
                let said = asking.last_answer(&shard, &elsewhere);
                said.is_some_and(|said| {
                    assert!(said.has == NOTHING);
                    true
                })
            })
            .await;
        });
    }

    #[test]
    fn a_node_that_is_not_running_has_nothing() {
        with_a_primary(|shard, other| async move {
            let node = shard.map.my_primary().unwrap();
            // Nobody listens at its port any more.
            drop(other);
            let mut asking = Asking::about("somebody", EVERY);
            assert!(asking.last_answer(&shard, &node).is_none());
            until(|| {
                let said = asking.last_answer(&shard, &node);
                said.is_some_and(|said| said.has == NOTHING && said.is_fresh)
            })
            .await;
        });
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A cluster with Raft, all of its nodes in the process of the test.

use super::{Client, port_for_node};
use ironcache::raft_boot::{bus_port, raft_log_path};
use ironcache::test_support::{raft_config_for_test, run_config_for_test};
use ironcache_config::{ClusterNode, ClusterTopology, Config};
use ironcache_runtime::bootstrap::ShardSet;
use std::fmt::Display;
use std::time::Duration;

/// How long the nodes may take to agree. They need a moment for an election, and a busy machine much longer.
pub const AGREEMENT: Duration = Duration::from_secs(60);

/// What the cluster calls the node with this number.
pub fn id(node: usize) -> String {
    format!("{node:x}").repeat(40)
}

pub struct Cluster {
    pub ports: Vec<u16>,
    servers: Vec<ShardSet>,
}

impl Cluster {
    /// Start one node for each element of `slots`, which says what slots it has at first, and wait until all
    /// of them know that. `setting` may change the configuration of each.
    pub async fn start(slots: &[&[[u16; 2]]], setting: impl Fn(&mut Config)) -> Self {
        let ports: Vec<u16> = slots.iter().map(|_| port_for_node()).collect();
        let nodes = std::iter::zip(slots, &ports).enumerate();
        let nodes = nodes.map(|(node, (slots, &port))| ClusterNode {
            id: id(node),
            host: "127.0.0.1".to_owned(),
            port,
            slots: slots.to_vec(),
            replica_of: None,
        });
        let topology = ClusterTopology {
            nodes: nodes.collect(),
        };
        let configs = ports.iter().enumerate().map(|(node, &port)| {
            forget_the_last_one(port);
            let mut config = raft_config_for_test(port, 1, topology.clone(), &id(node));
            setting(&mut config);
            config
        });
        let configs: Vec<Config> = configs.collect();
        // A node with Raft uses a runtime of its own for a moment, which it can't do in one.
        let start = move || configs.iter().map(run_config_for_test).collect();
        let servers = std::thread::spawn(start).join().unwrap();
        let cluster = Cluster { ports, servers };
        let nodes = slots.iter().enumerate();
        let nodes: Vec<String> = nodes.map(|(node, slots)| with_slots(node, slots)).collect();
        cluster.until(&nodes.join(", ")).await;
        cluster
    }

    /// A connection to each node.
    pub async fn clients(&self) -> Vec<Client> {
        let mut clients = Vec::new();
        for &port in &self.ports {
            clients.push(Client::connect(port).await);
        }
        clients
    }

    /// Wait until every node sees the cluster like this ([`view`]).
    pub async fn until(&self, expected: &str) {
        let views = self.until_they_see(|view| view == expected).await;
        views.unwrap_or_else(|views| panic!("not {expected:?}, but {views:#?}"));
    }

    /// Wait until all nodes see the same, whatever that is. Returns it.
    pub async fn until_they_agree(&self) -> String {
        let views = self.until_they_see(|_| true).await;
        views.unwrap_or_else(|views| panic!("they do not agree: {views:#?}"))
    }

    /// Wait until all nodes see the same, and it is right. An error is what each of them has seen last.
    async fn until_they_see(&self, is_right: impl Fn(&str) -> bool) -> Result<String, Vec<String>> {
        let mut clients = self.clients().await;
        let mut views = Vec::new();
        let looking = async {
            loop {
                views.clear();
                for client in &mut clients {
                    views.push(view(client).await);
                }
                if views.iter().all(|view| *view == views[0]) && is_right(&views[0]) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let in_time = tokio::time::timeout(AGREEMENT, looking).await.is_ok();
        if in_time {
            Ok(views.swap_remove(0))
        } else {
            Err(views)
        }
    }

    /// Stop all nodes. All connections must be closed before.
    pub fn stop(self) {
        for server in self.servers {
            server.shutdown_and_join().expect("a shard has panicked");
        }
        for port in self.ports {
            forget_the_last_one(port);
        }
    }
}

/// Send a command that changes the cluster. If the cluster has no leader at that moment, or has just lost it, nobody can
/// say whether the change is made, so the command is sent again. Then a node may say that there is nothing to change.
pub async fn change(client: &mut Client, command: impl AsRef<str>) {
    let command = command.as_ref();
    let mut reply = String::new();
    let mut is_uncertain = false;
    let asking = async {
        loop {
            reply = client.ask(command).await;
            if !reply.starts_with("-CLUSTERDOWN") {
                break;
            }
            is_uncertain = true;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let in_time = tokio::time::timeout(AGREEMENT, asking).await.is_ok();
    assert!(
        in_time && (is_uncertain || reply == "+OK"),
        "{command}: {reply}"
    );
}

/// How the node of this client sees the cluster, for example `0 has 0-100 102, 1 copies 0, 2 has nothing`. If some of its
/// own slots are about to move, or some of others come to it, that is there, too: `0 has 0-100 102 [100->-2]`.
pub async fn view(client: &mut Client) -> String {
    let nodes = client.ask("CLUSTER NODES").await;
    let mut nodes: Vec<String> = super::others::lines(&nodes)
        .into_iter()
        .map(|line| {
            // The nodes are numbers, and their ids nothing but the digit of theirs.
            let words: Vec<&str> = line.split(' ').collect();
            let node = &words[0][..1];
            match (words[3], words.get(8..).unwrap_or_default()) {
                ("-", []) => format!("{node} has nothing"),
                ("-", slots) => {
                    let short = slots.iter().map(|slot| match slot.strip_suffix(']') {
                        Some(its) => format!("{}]", &its[..=its.len() - id(0).len()]),
                        None => (*slot).to_owned(),
                    });
                    format!("{node} has {}", short.collect::<Vec<_>>().join(" "))
                }
                (primary, []) => copies(node, &primary[..1]),
                (_, _) => format!("what is {line:?}?"),
            }
        })
        .collect();
    nodes.sort_unstable();
    nodes.join(", ")
}

/// How a replica is written in a [`view`].
pub fn copies(node: impl Display, primary: impl Display) -> String {
    format!("{node} copies {primary}")
}

/// How a primary with these slots is written in a [`view`].
pub fn with_slots(node: usize, slots: &[[u16; 2]]) -> String {
    let runs = slots.iter().map(|&[first, last]| {
        if first == last {
            format!("{first}")
        } else {
            format!("{first}-{last}")
        }
    });
    let runs: Vec<String> = runs.collect();
    if runs.is_empty() {
        format!("{node} has nothing")
    } else {
        format!("{node} has {}", runs.join(" "))
    }
}

/// Remove what an earlier node with this port has left behind: ports are used again.
fn forget_the_last_one(port: u16) {
    let log = raft_log_path(None, bus_port(port));
    for ending in ["log", "log.cfg", "log.snap"] {
        let _ = std::fs::remove_file(log.with_extension(ending));
    }
}

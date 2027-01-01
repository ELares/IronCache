// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clusters whose nodes are stopped and started again, one after the other or all at once, and some that crash.

mod common;

use common::cluster::{AGREEMENT, change, id, view, with_slots};
use common::processes::{Node, PROGRAM, Processes, READY, TWICE};
use common::{Client, DEADLINE, Reply, free_port, run};
use ironcache::client::AskError;
use ironcache::cluster_upgrade::inventory::{self, Target};
use ironcache::cluster_upgrade::nodes::{Seen, Servers, World, normalize_version};
use ironcache::cluster_upgrade::programs::Installer;
use ironcache::cluster_upgrade::roll::{Limits, Roll};
use ironcache_clusterbus::bus_port;
use ironcache_env::{Clock as _, Monotonic, SystemEnv};
use ironcache_observe::SERVER_VERSION;
use ironcache_protocol::key_slot;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;
use std::rc::Rc;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, spawn_blocking, spawn_local};
use tokio::time::{sleep, timeout};

/// Half of all slots, and the others.
const LOW: &[[u16; 2]] = &[[0, 8191]];
const HIGH: &[[u16; 2]] = &[[8192, 16383]];

/// All slots.
const ALL: &[[u16; 2]] = &[[0, 16383]];

/// What a node says that does not know yet what slots it has.
const NOT_SERVED: &str = "-CLUSTERDOWN Hash slot not served";
/// The same if a command is about all of them, or if somebody else may have them by now.
const DOWN: &str = "-CLUSTERDOWN The cluster is down";

#[test]
fn a_cluster_of_one_node_goes_on_after_a_restart() {
    run(async {
        let mut cluster = Processes::new("one", "", &[(2, &[[0, 16383]])]);
        cluster.start().await;
        let node = &mut cluster.nodes[0];
        assert_eq!(node.client().await.ask("SET a 1").await, "+OK");
        node.stop();

        node.start();
        let mut client = node.client().await;
        let asking = async {
            loop {
                let reply = client.ask("GET a").await;
                if reply != NOT_SERVED {
                    return reply;
                }
                sleep(Duration::from_millis(20)).await;
            }
        };
        // It never says that there is no such key.
        let reply = timeout(AGREEMENT, asking).await;
        assert_eq!(reply.expect("it does not know its slots"), "$1");
    });
}

#[test]
fn a_node_says_after_a_start_which_keys_nobody_can_reach() {
    const TOLD: &str = "has keys of slots that belong to other nodes";
    run(async {
        let mut cluster = Processes::new("unreachable", "", &[(2, ALL), (1, &[])]);
        cluster.start().await;
        let odd = "cluster_topology only names two nodes";
        assert!(cluster.log(0).contains(odd), "{}", cluster.log(0));
        let mut clients = [
            cluster.nodes[0].client().await,
            cluster.nodes[1].client().await,
        ];
        fill(&mut clients[0], "a", 1).await;
        fill(&mut clients[0], "b", 1).await;
        // Somebody gives the slot of the first ones to the other node. In this way, no keys move.
        change(&mut clients[0], "CLUSTER DELSLOTS 15495").await;
        change(&mut clients[1], "CLUSTER ADDSLOTS 15495").await;
        let slots = "0 has 0-15494 15496-16383, 1 has 15495";
        cluster.until(slots).await;
        drop(clients);

        let node = &mut cluster.nodes[0];
        node.stop();
        node.start();
        cluster.until(slots).await;
        let asking = async {
            loop {
                let log = cluster.log(0);
                if let Some(line) = log.lines().find(|line| line.contains(TOLD)) {
                    return line.to_owned();
                }
                sleep(Duration::from_millis(20)).await;
            }
        };
        let line = timeout(AGREEMENT, asking).await;
        let line = line.expect("nobody hears of it");
        assert!(line.contains("keys=1000 slots=1 slot=15495"), "{line}");
        let mut client = cluster.nodes[0].client().await;
        let count = "CLUSTER COUNTKEYSINSLOT 15495";
        assert_eq!(client.ask(count).await, ":1000", "they are still there");
    });
}

#[test]
fn a_node_serves_nothing_before_it_has_heard_from_the_others() {
    run(async {
        let mut cluster = Processes::new("two", "", &[(2, LOW), (2, HIGH)]);
        cluster.start().await;
        let keys = [(0, "b"), (1, "a")];
        for (node, key) in keys {
            let mut client = cluster.nodes[node].client().await;
            assert_eq!(client.ask(format!("SET {key} 1")).await, "+OK");
        }
        for node in &mut cluster.nodes {
            node.stop();
        }

        // For all that it knows, another node may have its slots now.
        cluster.nodes[0].start();
        let mut client = cluster.nodes[0].client().await;
        for _ in 0..50 {
            for command in ["GET b", "SET b 2", "GET a"] {
                assert_eq!(client.ask(command).await, NOT_SERVED, "{command}");
            }
            assert_eq!(client.ask("FLUSHALL").await, DOWN);
            sleep(Duration::from_millis(20)).await;
        }
        let readiness = cluster.nodes[0].readiness().await;
        assert!(readiness.starts_with("HTTP/1.1 503 "), "{readiness}");

        cluster.nodes[1].start();
        cluster.until("0 has 0-8191, 1 has 8192-16383").await;
        for (node, key) in keys {
            let mut client = cluster.nodes[node].client().await;
            assert_eq!(client.ask(format!("GET {key}")).await, "$1");
        }
    });
}

/// It has confirmed more than there is, and the others go by that. They still have all of it. This is what
/// docs/RUNBOOK.md says under "A damaged log of the cluster".
async fn a_node_gets_its_log_back(name: &str, settings: &str, damaged: &str) {
    let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
    let mut cluster = Processes::new(name, settings, nodes);
    cluster.start().await;
    let mut client = cluster.nodes[1].client().await;
    assert_eq!(client.ask("SET a 1").await, "+OK");
    drop(client);
    let log = format!("ironcache-raft-{}", cluster.nodes[1].port + 10_000);
    let file = cluster.dir.join("1").join(log + damaged);
    // It answers before it has written its first snapshot of the log.
    let is_written = async {
        while !file.exists() {
            sleep(Duration::from_millis(20)).await;
        }
    };
    let in_time = timeout(AGREEMENT, is_written).await;
    in_time.unwrap_or_else(|_| panic!("there is no '{}'", file.display()));
    cluster.nodes[1].stop();

    let mut content = std::fs::read(&file).unwrap();
    content[20] ^= 1;
    std::fs::write(&file, content).unwrap();
    let said = cluster.refuses(1);
    assert!(said.contains("the cluster's log in '"), "{said}");
    assert!(said.contains(&format!("{}'", file.display())), "{said}");
    assert!(said.contains("is damaged"), "{said}");

    cluster.loses_its_log(1);
    cluster.nodes[1].start();
    cluster
        .until("0 has 0-8191, 1 has 8192-16383, 2 has nothing")
        .await;
    let mut client = cluster.nodes[1].client().await;
    assert_eq!(client.ask("GET a").await, "$1");
    // It has its vote again, too: these two are a majority.
    cluster.nodes[0].kill();
    one_leader(&cluster, &[1, 2], Some(0)).await;
}

#[test]
fn a_node_with_a_damaged_log_gets_it_from_the_others() {
    run(a_node_gets_its_log_back("damaged", "", ".log"));
}

#[test]
fn a_node_with_a_damaged_snapshot_of_the_log_gets_it_from_the_others() {
    let settings = "raft_snapshot_threshold = 1";
    run(a_node_gets_its_log_back("snapshot", settings, ".log.snap"));
}

/// Somebody has put older logs back on most of the nodes, and they have gone on from there. The third one has stood still
/// meanwhile, and still knows what they have forgotten.
#[test]
fn a_node_says_that_the_others_have_forgotten_something() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("forgotten", "", nodes);
        cluster.start().await;
        let logs = [0, 1].map(|node| {
            let log = format!("ironcache-raft-{}.log", cluster.nodes[node].port + 10_000);
            cluster.dir.join(node.to_string()).join(log)
        });
        let before = logs.each_ref().map(|log| std::fs::read(log).unwrap());
        let moves = format!("CLUSTER SETSLOT 100 NODE {}", id(1));
        change(&mut cluster.nodes[0].client().await, moves).await;
        cluster
            .until("0 has 0-99 101-8191, 1 has 100 8192-16383, 2 has nothing")
            .await;

        cluster.nodes[2].freeze();
        for (node, log, before) in [(0, &logs[0], &before[0]), (1, &logs[1], &before[1])] {
            cluster.nodes[node].kill();
            std::fs::write(log, before).unwrap();
            cluster.nodes[node].start();
        }
        one_leader(&cluster, &[0, 1], None).await;
        cluster.nodes[2].thaw();
        cluster.nodes[2].until_readiness("contradicts").await;
        assert!(cluster.log(2).contains("The leader contradicts a node"));
        let mut client = cluster.nodes[2].client().await;
        let is_well = async {
            while client
                .ask("CLUSTER INFO")
                .await
                .contains("cluster_state:ok")
            {
                sleep(Duration::from_millis(50)).await;
            }
        };
        let in_time = timeout(AGREEMENT, is_well).await;
        in_time.expect("it says that all is well");

        // It has to take over what the others have.
        cluster.nodes[2].stop();
        cluster.loses_its_log(2);
        cluster.nodes[2].start();
        cluster
            .until("0 has 0-8191, 1 has 8192-16383, 2 has nothing")
            .await;
    });
}

/// Which node leads the cluster, as this one sees it.
async fn leader(cluster: &Processes, node: usize) -> Option<usize> {
    let info = cluster.nodes[node].client().await.ask("CLUSTER INFO").await;
    let ids = (0..cluster.nodes.len()).map(id);
    let mut names = ids.map(|id| format!("cluster_raft_leader:{id}"));
    names.position(|name| info.contains(&name))
}

/// Wait until all of these nodes see the same leader, and until it is not `another`. Returns which one it is.
async fn one_leader(cluster: &Processes, nodes: &[usize], another: Option<usize>) -> usize {
    let looking = async {
        loop {
            let first = leader(cluster, nodes[0]).await;
            let mut is_it = first.is_some() && first != another;
            for &node in &nodes[1..] {
                is_it = is_it && leader(cluster, node).await == first;
            }
            if let Some(leader) = first.filter(|_| is_it) {
                return leader;
            }
            sleep(Duration::from_millis(50)).await;
        }
    };
    let found = timeout(AGREEMENT, looking).await;
    found.expect("there is no leader")
}

/// Wait until this node takes so many nodes for voters of the cluster.
async fn until_it_counts(cluster: &Processes, node: usize, voters: usize) {
    let expected = format!("\nironcache_raft_voters {voters}\n");
    let looking = async {
        while !cluster.nodes[node]
            .page("metrics")
            .await
            .contains(&expected)
        {
            sleep(Duration::from_millis(50)).await;
        }
    };
    let in_time = timeout(AGREEMENT, looking).await;
    in_time.unwrap_or_else(|_| panic!("node {node} does not count {voters}"));
}

/// Have `leader` let `node` in, which was started a moment ago. The nodes before it are in the cluster already.
async fn let_in(cluster: &Processes, leader: usize, node: usize) {
    // On a busy machine its start can take longer than the command waits for it.
    drop(cluster.nodes[node].client().await);
    let meet = format!("CLUSTER MEET 127.0.0.1 {}", cluster.nodes[node].port);
    change(&mut cluster.nodes[leader].client().await, meet).await;
    until_it_counts(cluster, leader, node + 1).await;
}

/// What `node` says about `other` in `CLUSTER NODES`, without its id.
async fn line_about(cluster: &Processes, node: usize, other: usize) -> String {
    let nodes = cluster.nodes[node]
        .client()
        .await
        .ask("CLUSTER NODES")
        .await;
    let mut lines = nodes.trim_start_matches('$').split(r"\n");
    let line = lines.find_map(|line| line.strip_prefix(&id(other)));
    line.unwrap_or_else(|| panic!("{nodes}")).to_owned()
}

/// What `node` says about all nodes and their slots, without what each of them only says of itself.
async fn states(cluster: &Processes, node: usize) -> String {
    let mut said = String::new();
    for other in 0..cluster.nodes.len() {
        let line = line_about(cluster, node, other).await;
        let line = line.replace("myself,", "").replace(",leader", "");
        let (_address, state) = line.trim_start().split_once(' ').unwrap();
        let _ = write!(said, "{other}: {state}, ");
    }
    let info = cluster.nodes[node].client().await.ask("CLUSTER INFO").await;
    let lines = info.split(r"\r\n");
    let names = ["cluster_state:", "cluster_slots_ok:", "cluster_slots_fail:"];
    let [state, ok, failed] = names.map(|name| {
        let value = lines.clone().find_map(|line| line.strip_prefix(name));
        value.unwrap_or_else(|| panic!("{info}"))
    });
    let _ = write!(said, "all: {state}, slots: {ok} ok, {failed} failed");
    said
}

/// This is where people look first if something does not work.
#[test]
fn all_nodes_say_which_one_is_down() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("down", "", nodes);
        cluster.start().await;
        let until_they_say = async |cluster: &Processes, nodes: &[usize], expected: &str| {
            for &node in nodes {
                let mut said = String::new();
                let looking = async {
                    while said != expected {
                        sleep(Duration::from_millis(50)).await;
                        said = states(cluster, node).await;
                    }
                };
                let in_time = timeout(AGREEMENT, looking).await;
                in_time.unwrap_or_else(|_| panic!("node {node}: {said}"));
            }
        };
        let all = "0: master - 0 0 0 connected 0-8191, 1: master - 0 0 0 connected 8192-16383, \
                   2: master - 0 0 0 connected, all: ok, slots: 16384 ok, 0 failed";
        until_they_say(&cluster, &[0, 1, 2], all).await;
        cluster.nodes[1].kill();
        let one_is_down = "0: master - 0 0 0 connected 0-8191, \
                           1: master,fail - 0 0 0 disconnected 8192-16383, \
                           2: master - 0 0 0 connected, all: ok, slots: 8192 ok, 8192 failed";
        until_they_say(&cluster, &[0, 2], one_is_down).await;
        cluster.nodes[1].start();
        until_they_say(&cluster, &[0, 1, 2], all).await;
    });
}

/// Otherwise nodes with different configurations would count different majorities, and two of them could decide at the
/// same time.
#[test]
fn only_the_members_have_a_vote_whatever_the_configurations_say() {
    run(async {
        let begins_with: [(usize, &[[u16; 2]]); 3] = [(1, ALL), (1, &[]), (1, &[])];
        let mut cluster = Processes::new("members", "", &begins_with);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1, 2], None).await;
        cluster.add_together(&[1; 4]);
        for node in 3..7 {
            cluster.nodes[node].start();
        }
        for node in [3, 4] {
            let_in(&cluster, first, node).await;
        }
        // Somebody writes the other two into the configuration of a node, although they have not been let in.
        let other = (first + 1) % 3;
        cluster.nodes[other].stop();
        cluster.also_name(other, 3..7);
        cluster.nodes[other].start();
        for node in 0..5 {
            until_it_counts(&cluster, node, 5).await;
        }
        for node in [5, 6] {
            until_it_counts(&cluster, node, 0).await;
        }

        // Only two of the five are left, and two who have no say.
        for node in 0..3 {
            cluster.nodes[node].kill();
        }
        let nobody_leads = async {
            loop {
                for node in 3..7 {
                    let leader = leader(&cluster, node).await;
                    assert!(leader.is_none_or(|leader| leader < 3), "{leader:?}");
                }
                sleep(Duration::from_millis(50)).await;
            }
        };
        let elections = Duration::from_secs(6);
        timeout(elections, nobody_leads).await.unwrap_err();
        cluster.nodes[1].start();
        one_leader(&cluster, &[1, 3, 4], None).await;
    });
}

/// The number of the cluster to which this node belongs, or `None` if it does not know that.
async fn known_number_of(cluster: &Processes, node: usize) -> Option<String> {
    let info = cluster.nodes[node].client().await.ask("CLUSTER INFO").await;
    let (_, number) = info.split_once("cluster_raft_id:").unwrap();
    (!number.starts_with("none")).then(|| number.chars().take(16).collect())
}

/// The same, as soon as the node knows it. It may count the others already, and hear only then that this is decided.
async fn number_of(cluster: &Processes, node: usize) -> String {
    let asking = async {
        loop {
            if let Some(number) = known_number_of(cluster, node).await {
                return number;
            }
            sleep(Duration::from_millis(50)).await;
        }
    };
    let in_time = timeout(AGREEMENT, asking).await;
    in_time.unwrap_or_else(|_| panic!("node {node} does not know its cluster"))
}

/// Somebody has tried it out alone before. That was a cluster, too, and all of them begin in the same way, so to the
/// others its log would look like the beginning of theirs.
#[test]
fn a_node_of_another_cluster_is_not_let_in_before_its_log_is_gone() {
    run(async {
        let mut cluster = Processes::new("another", "", &[(1, LOW), (1, HIGH)]);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1], None).await;
        let ours = number_of(&cluster, first).await;
        cluster.add(1);
        cluster.try_alone(2).await;
        cluster.nodes[2].start();
        let its = number_of(&cluster, 2).await;
        assert_ne!(its, ours);
        let meet = format!("CLUSTER MEET 127.0.0.1 {}", cluster.nodes[2].port);
        let mut client = cluster.nodes[first].client().await;
        let refusal = client.ask(meet).await;
        assert!(
            refusal.starts_with("-ERR Nothing was changed."),
            "{refusal}"
        );
        let why = format!("it belongs to the cluster {its}, and this one is {ours}");
        assert!(refusal.contains(&why), "{refusal}");
        assert_eq!(view(&mut client).await, "0 has 0-8191, 1 has 8192-16383");
        drop(client);

        cluster.nodes[2].stop();
        cluster.loses_its_log(2);
        cluster.nodes[2].start();
        let_in(&cluster, first, 2).await;
        let all = "0 has 0-8191, 1 has 8192-16383, 2 has nothing";
        cluster.until(all).await;
        assert_eq!(number_of(&cluster, 2).await, ours);

        // Later it gets the log of another cluster after all. Then both sides say what is wrong.
        cluster.nodes[2].stop();
        cluster.loses_its_log(2);
        cluster.try_alone(2).await;
        cluster.nodes[2].start();
        let its = number_of(&cluster, 2).await;
        let refusal = format!("this node belongs to the cluster {its}, not to {ours}");
        let both_know = async {
            while !cluster.log(first).contains(&refusal)
                || !cluster.log(2).contains("a node of another cluster sends")
            {
                sleep(Duration::from_millis(50)).await;
            }
        };
        let in_time = timeout(AGREEMENT, both_know).await;
        in_time.expect("nobody says what is wrong");
        for (node, voters) in [(0, 3), (1, 3), (2, 1)] {
            until_it_counts(&cluster, node, voters).await;
        }
        assert_eq!(one_leader(&cluster, &[0, 1], None).await, first);
        assert_eq!(one_leader(&cluster, &[2], None).await, 2);
    });
}

/// Too few of them are left, and this node has noticed it.
async fn until_nobody_leads(cluster: &Processes, node: usize) {
    let nobody_leads = async {
        while leader(cluster, node).await.is_some() {
            sleep(Duration::from_millis(50)).await;
        }
    };
    let in_time = timeout(AGREEMENT, nobody_leads).await;
    in_time.expect("nobody can lead them any more");
}

/// The others have lost their logs of the cluster, but not their keys. This is what docs/RUNBOOK.md says under "Lost raft
/// quorum".
#[test]
fn a_node_goes_on_alone_and_lets_the_others_in_again() {
    run(async {
        let mut cluster = Processes::new("alone", "", &[(1, LOW), (1, HIGH), (1, &[])]);
        cluster.start().await;
        one_leader(&cluster, &[0, 1, 2], None).await;
        let before = number_of(&cluster, 0).await;
        let mut client = cluster.nodes[0].client().await;
        assert_eq!(client.ask("SET b 1").await, "+OK");
        let mut other = cluster.nodes[1].client().await;
        assert_eq!(other.ask("SET a 1").await, "+OK");
        drop(other);
        let refusal = |why: &str| format!("-ERR Nothing was changed. {why}");
        assert_eq!(
            client.ask("CLUSTER RECOVER").await,
            refusal("The cluster has a leader, so there is nothing to recover from")
        );

        for node in [1, 2] {
            cluster.nodes[node].stop();
            cluster.loses_its_log(node);
        }
        until_nobody_leads(&cluster, 0).await;
        // Alone, this one can't help. For all that it knows, the last one has more in its log.
        cluster.nodes[1].start();
        let mut other = cluster.nodes[1].client().await;
        let (knows_nothing, goes_on) =
            tokio::join!(other.ask("CLUSTER RECOVER"), client.ask("CLUSTER RECOVER"));
        assert_eq!(
            knows_nothing,
            refusal(
                "This node does not know anything about the cluster, so it can not go on with it"
            )
        );
        assert_eq!(goes_on, "+OK");
        let now = number_of(&cluster, 0).await;
        assert_ne!(now, before);
        // It still knows the others, but they are not there any more, not even the one that is running.
        let all = "0 has 0-8191, 1 has 8192-16383, 2 has nothing";
        assert_eq!(view(&mut client).await, all);
        for node in [1, 2] {
            let line = line_about(&cluster, 0, node).await;
            assert!(line.contains(" master,fail - 0 0 0 disconnected"), "{line}");
        }

        cluster.nodes[2].start();
        for node in [1, 2] {
            let_in(&cluster, 0, node).await;
            let line = line_about(&cluster, 0, node).await;
            assert!(line.contains(" master - 0 0 0 connected"), "{line}");
        }
        cluster.until(all).await;
        for node in [1, 2] {
            assert_eq!(number_of(&cluster, node).await, now);
        }
        assert_eq!(client.ask("GET b").await, "$1");
        assert_eq!(other.ask("GET a").await, "$1");
        // From now on it is a cluster like any other.
        cluster.nodes[0].kill();
        one_leader(&cluster, &[1, 2], Some(0)).await;
    });
}

/// Most of them are gone for good. One of the two that are left has been away for a while.
#[test]
fn only_the_node_that_knows_the_most_goes_on_alone() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[]), (1, &[]), (1, &[])];
        let mut cluster = Processes::new("most", "", nodes);
        cluster.start().await;
        cluster.nodes[0].stop();
        let first = one_leader(&cluster, &[1, 2, 3, 4], Some(0)).await;
        let mut client = cluster.nodes[first].client().await;
        change(&mut client, "CLUSTER SETSLOT 0 STABLE").await;
        let last = epoch(&mut client).await;
        let mut client = cluster.nodes[1].client().await;
        while epoch(&mut client).await < last {
            sleep(Duration::from_millis(20)).await;
        }
        drop(client);
        for node in [2, 3, 4] {
            cluster.nodes[node].kill();
        }
        until_nobody_leads(&cluster, 1).await;
        cluster.nodes[0].start();

        let ask = async |node: usize| {
            let mut client = cluster.nodes[node].client().await;
            client.ask("CLUSTER RECOVER").await
        };
        let other = format!(
            "-ERR Nothing was changed. The node {}, which listens for the others at 127.0.0.1:{},",
            id(1),
            cluster.nodes[1].port + 10_000
        );
        let refusal = ask(0).await;
        let why = format!("{other} knows more about the cluster than this one");
        assert!(refusal.starts_with(&why), "{refusal}");
        assert_eq!(ask(1).await, "+OK");
        let now = number_of(&cluster, 1).await;
        // Somebody sends it to all that are left.
        let refusal = ask(0).await;
        let why = format!("{other} belongs to the cluster {now}, and this one to ");
        assert!(refusal.starts_with(&why), "{refusal}");

        cluster.nodes[0].stop();
        cluster.loses_its_log(0);
        cluster.nodes[0].start();
        let_in(&cluster, 1, 0).await;
        let all = "0 has 0-8191, 1 has 8192-16383, 2 has nothing, 3 has nothing, 4 has nothing";
        cluster.until_one_of(0..2, &[all]).await;
        assert_eq!(number_of(&cluster, 0).await, now);
    });
}

#[test]
fn a_node_is_let_in_only_if_it_says_that_it_is_free() {
    run(async {
        let mut cluster = Processes::new("free", "", &[(1, ALL)]);
        cluster.start().await;
        let mut client = cluster.nodes[0].client().await;
        let alone = "0 has 0-16383";
        let meet = |port: u16| format!("CLUSTER MEET 127.0.0.1 {port}");

        // Nobody listens there. After a while the command gives up.
        let nobody = free_port();
        let refusal = client.ask(meet(nobody)).await;
        let why = format!(
            "-ERR Nothing was changed. The node that should listen for the others at 127.0.0.1:{} can not be asked",
            nobody + 10_000
        );
        assert!(refusal.starts_with(&why), "{refusal}");
        assert_eq!(view(&mut client).await, alone);

        // This one would begin a cluster with two others, but they are not there.
        cluster.add_together(&[1; 3]);
        cluster.founds(1);
        cluster.names_only(1, 1..4);
        cluster.nodes[1].start();
        drop(cluster.nodes[1].client().await);
        let refusal = client.ask(meet(cluster.nodes[1].port)).await;
        let why = "it does not wait to be let in";
        assert!(refusal.contains(why), "{refusal}");
        assert_eq!(view(&mut client).await, alone);
        cluster.nodes[1].stop();

        // The command comes before the node is there. A busy machine may need more than one.
        let port = cluster.nodes[2].port;
        let meeting = spawn_local(async move {
            loop {
                let reply = client.ask(meet(port)).await;
                if reply == "+OK" {
                    return client;
                }
                assert!(reply.contains("can not be asked"), "{reply}");
                assert_eq!(view(&mut client).await, alone);
            }
        });
        sleep(Duration::from_millis(500)).await;
        cluster.nodes[2].start();
        let mut client = meeting.await.unwrap();
        until_it_counts(&cluster, 2, 2).await;
        let both = "0 has 0-16383, 2 has nothing";
        assert_eq!(view(&mut client).await, both);

        // Nothing happens to members, whoever is asked.
        let ports = [cluster.nodes[0].port, port];
        let mut epochs = Vec::new();
        for asked in [0, 2] {
            let mut client = cluster.nodes[asked].client().await;
            epochs.push(epoch(&mut client).await);
            for port in ports {
                assert_eq!(client.ask(meet(port)).await, "+OK");
                let with_bus_port = format!("{} {}", meet(port), port + 10_000);
                assert_eq!(client.ask(with_bus_port).await, "+OK");
                let with_another = client.ask(format!("{} {port}", meet(port))).await;
                let why = format!("-ERR Invalid bus port specified: {port}.");
                assert!(with_another.starts_with(&why), "{with_another}");
            }
            assert_eq!(view(&mut client).await, both);
            epochs.push(epoch(&mut client).await);
        }
        assert_eq!(epochs, vec![epochs[0]; 4]);
        until_it_counts(&cluster, 0, 2).await;

        // Another one comes. It makes no difference who is asked to let it in, or to let it go.
        cluster.nodes[3].start();
        drop(cluster.nodes[3].client().await);
        let leads = one_leader(&cluster, &[0, 2], None).await;
        let mut leading = cluster.nodes[leads].client().await;
        let mut other = cluster.nodes[2 - leads].client().await;
        let (meet, forget) = (
            meet(cluster.nodes[3].port),
            format!("CLUSTER FORGET {}", id(3)),
        );
        let all = "0 has 0-16383, 2 has nothing, 3 has nothing";
        assert_eq!(other.ask(&meet).await, "+OK");
        assert_eq!(view(&mut other).await, all);
        // The leader lets it go. The other node does not know that yet when it is asked to let it in again.
        assert_eq!(leading.ask(&forget).await, "+OK");
        assert_eq!(other.ask(&meet).await, "+OK");
        assert_eq!(view(&mut other).await, all);
        // It fails, maybe before it has got a vote, and can go nevertheless.
        cluster.nodes[3].kill();
        assert_eq!(other.ask(&forget).await, "+OK");
        assert_eq!(view(&mut other).await, both);
        for node in [0, 2] {
            until_it_counts(&cluster, node, 2).await;
        }
    });
}

/// Their configurations are the same as at the beginning. But if they began again with those, most of them could agree on
/// something that the others know better.
#[test]
fn nodes_that_have_lost_their_logs_only_have_to_be_started_again() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("lost", "", nodes);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1, 2], None).await;
        let number = number_of(&cluster, first).await;

        for (moves, to, view, lost) in [
            (
                100,
                1,
                "0 has 0-99 101-8191, 1 has 100 8192-16383, 2 has nothing",
                vec![first],
            ),
            // From here on, only one of them still knows what was decided last.
            (
                200,
                1,
                "0 has 0-99 101-199 201-8191, 1 has 100 200 8192-16383, 2 has nothing",
                vec![0, 1],
            ),
            (
                100,
                0,
                "0 has 0-199 201-8191, 1 has 200 8192-16383, 2 has nothing",
                vec![1, 2],
            ),
        ] {
            let moves = format!("CLUSTER SETSLOT {moves} NODE {}", id(to));
            change(&mut cluster.nodes[0].client().await, moves).await;
            cluster.until(view).await;
            for node in 0..3 {
                cluster.nodes[node].kill();
            }
            for node in lost {
                cluster.loses_its_log(node);
            }
            for node in 0..3 {
                cluster.nodes[node].start();
            }
            cluster.until(view).await;
            for node in 0..3 {
                until_it_counts(&cluster, node, 3).await;
                assert_eq!(number_of(&cluster, node).await, number);
            }
        }
    });
}

/// One of them has joined later. Its configuration names only a node that has lost its log, too, and the configuration of
/// that one is as old as the cluster. So each of them has to hear from the others who belongs to the cluster by now.
#[test]
fn nodes_that_have_lost_their_logs_find_the_others_with_an_old_configuration() {
    run(async {
        let mut cluster = Processes::new("outdated", "", &[(1, LOW), (1, HIGH)]);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1], None).await;
        cluster.add(1);
        cluster.nodes[2].start();
        let_in(&cluster, first, 2).await;
        let waits = "this node waits until a cluster lets it in";
        assert!(cluster.log(2).contains(waits));
        let mut client = cluster.nodes[0].client().await;
        change(&mut client, "CLUSTER DELSLOTSRANGE 0 99").await;
        drop(client);
        let mut client = cluster.nodes[2].client().await;
        change(&mut client, "CLUSTER ADDSLOTSRANGE 0 99").await;
        drop(client);
        let last_view = "0 has 100-8191, 1 has 8192-16383, 2 has 0-99";
        cluster.until(last_view).await;
        let number = number_of(&cluster, 0).await;

        for node in &mut cluster.nodes {
            node.stop();
        }
        for node in [1, 2] {
            cluster.loses_its_log(node);
        }
        cluster.names_only(2, 1..3);
        for node in &mut cluster.nodes {
            node.start();
        }
        // The node 0 has only one vote of three.
        cluster.until(last_view).await;
        for node in 0..3 {
            until_it_counts(&cluster, node, 3).await;
            assert_eq!(number_of(&cluster, node).await, number);
        }
        let helps = "this node has lost its log, or a part of it, and nobody leads the others";
        assert!([1, 2].iter().any(|&node| cluster.log(node).contains(helps)));
    });
}

/// The leader only knows where the node was before. As long as there is nothing in its log, the node does not send anything
/// that the leader would have to answer.
#[test]
fn a_node_without_a_log_is_found_where_it_is_now() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("elsewhere", "", nodes);
        cluster.start().await;
        let number = number_of(&cluster, 0).await;
        cluster.nodes[2].stop();
        cluster.moves(2);
        cluster.loses_its_log(2);
        cluster.nodes[2].start();
        cluster
            .until("0 has 0-8191, 1 has 8192-16383, 2 has nothing")
            .await;
        until_it_counts(&cluster, 2, 3).await;
        assert_eq!(number_of(&cluster, 2).await, number);
    });
}

/// The others count on what a node has told them, and that is in its own log.
#[test]
fn a_node_does_not_go_on_with_the_log_of_another_one() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("mixed-up", "", nodes);
        cluster.start().await;
        for node in [1, 2] {
            cluster.nodes[node].stop();
        }
        cluster.mix_up(1, 2);
        for (node, of) in [(1, "2222222222222222"), (2, "1111111111111111")] {
            let said = cluster.refuses(node);
            let why = format!("it is that of another node, whose id begins with {of}, and");
            assert!(said.contains(&why), "{said}");
        }
        // Nothing has happened to it.
        cluster.mix_up(1, 2);
        for node in [1, 2] {
            cluster.nodes[node].start();
        }
        let view = "0 has 0-8191, 1 has 8192-16383, 2 has nothing";
        cluster.until(view).await;
        for node in 0..3 {
            until_it_counts(&cluster, node, 3).await;
            assert!(!cluster.log(node).contains("gets another name"));
        }
    });
}

/// Their configurations only say which slots they had in the beginning.
#[test]
fn a_cluster_is_the_same_after_all_of_its_nodes_have_got_other_ports() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("other-ports", "", nodes);
        cluster.start().await;
        let number = number_of(&cluster, 0).await;
        let moves = format!("CLUSTER SETSLOT 3300 NODE {}", id(2));
        change(&mut cluster.nodes[0].client().await, moves).await;
        let last_view = "0 has 0-3299 3301-8191, 1 has 8192-16383, 2 has 3300";
        cluster.until(last_view).await;
        assert_eq!(cluster.nodes[2].client().await.ask("SET b 1").await, "+OK");
        for node in &mut cluster.nodes {
            node.stop();
        }
        cluster.all_move();
        for node in &mut cluster.nodes {
            node.start();
        }
        cluster.until(last_view).await;
        for node in 0..3 {
            until_it_counts(&cluster, node, 3).await;
            assert_eq!(number_of(&cluster, node).await, number);
            // The cluster has agreed on the old addresses, but these are not right any more.
            until_all_know_it_at(&cluster.nodes, "127.0.0.1", cluster.nodes[node].port).await;
        }
        assert_eq!(cluster.nodes[2].client().await.ask("GET b").await, "$1");
    });
}

/// If some of them began before that, the last one could take the place of one that has lost its log, and nobody would
/// know.
#[test]
fn a_new_cluster_waits_for_all_of_its_nodes() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("waits", "", nodes);
        for node in [0, 1] {
            cluster.nodes[node].start();
        }
        let missing = format!("127.0.0.1:{}", cluster.nodes[2].port + 10_000);
        let says_it = async {
            while !(0..2).all(|node| {
                let log = cluster.log(node);
                let why = "it waits until all nodes in its configuration are there";
                log.contains(why) && log.contains(&missing)
            }) {
                sleep(Duration::from_millis(50)).await;
            }
        };
        let in_time = timeout(AGREEMENT, says_it).await;
        in_time.expect("nobody says who is missing");
        for node in [0, 1] {
            assert_eq!(known_number_of(&cluster, node).await, None);
            until_it_counts(&cluster, node, 0).await;
            // Otherwise it would take the slots for given out already.
            let mut client = cluster.nodes[node].client().await;
            assert_eq!(client.ask("CLUSTER BUMPEPOCH").await, "+STILL 0");
        }
        cluster.nodes[2].start();
        cluster
            .until("0 has 0-8191, 1 has 8192-16383, 2 has nothing")
            .await;
        let number = number_of(&cluster, 0).await;
        assert_eq!(number_of(&cluster, 2).await, number);
        for node in &cluster.nodes {
            let mut client = node.client().await;
            let decided = epoch(&mut client).await;
            let still = format!("+STILL {decided}");
            assert_eq!(client.ask("CLUSTER BUMPEPOCH").await, still);
            assert_eq!(epoch(&mut client).await, decided);
        }
    });
}

/// Whoever starts a cluster waits until the nodes are ready, and then uses it. When they have a leader, it takes another
/// moment until they have their slots.
#[test]
fn a_new_cluster_is_ready_when_it_has_its_slots() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("usable", "", nodes);
        for node in &mut cluster.nodes {
            node.start();
        }
        for node in &cluster.nodes {
            let mut client = node.client().await;
            // Without a break, or this would not notice if it is ready a little too early.
            let asking = async {
                loop {
                    let is_ready = node.readiness().await.starts_with(READY);
                    let answer = client.ask("GET b").await;
                    if is_ready {
                        return answer;
                    }
                }
            };
            let answer = timeout(AGREEMENT, asking).await;
            let answer = answer.expect("it is never ready");
            assert!(!answer.starts_with("-CLUSTERDOWN"), "{answer}");
        }
    });
}

/// Nobody has to tell the nodes whose replica they are, since their configuration says so. So a new cluster can do without
/// any of its nodes as soon as the replicas have their copies.
#[test]
fn a_new_cluster_has_the_replicas_of_its_configuration() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(2, LOW), (1, HIGH), (1, &[]), (3, &[])];
        let mut cluster = Processes::new("replicas", "failover_timeout_secs = 4", nodes);
        cluster.begins_as_replica(2, 0);
        cluster.begins_as_replica(3, 1);
        cluster.start().await;
        // The key "b" is in one of the lower slots, and "a" in one of the others.
        for (primary, tag) in [(0, "b"), (1, "a")] {
            let mut client = cluster.nodes[primary].client().await;
            fill(&mut client, tag, primary).await;
            assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        }
        cluster.nodes[0].kill();
        let without_it = "0 copies 2, 1 has 8192-16383, 2 has 0-8191, 3 copies 1";
        cluster.until_one_of(1..4, &[without_it]).await;
        check_filled(&cluster, 2, "b", 0).await;

        // Its configuration only says how the cluster has begun. What the nodes have decided since then counts.
        cluster.nodes[0].start();
        cluster.until(without_it).await;
        until_it_has(&cluster, 0, COUNT).await;
        check_filled(&cluster, 1, "a", 1).await;
    });
}

/// A replica gives up what it has for what its primary has. So before a node with keys becomes one, somebody has to look
/// after them: nobody else may have them. That does not concern a replica that comes back.
#[test]
fn a_new_cluster_waits_as_long_as_a_replica_would_lose_its_keys() {
    run(async {
        let mut cluster = Processes::new("keeps", "", &[(1, ALL), (2, &[])]);
        cluster.begins_as_replica(1, 0);
        cluster.try_alone(1).await;
        cluster.loses_its_log(1);
        for node in &mut cluster.nodes {
            node.start();
        }
        let why = "does not begin a new one: its configuration says that it is a replica of";
        let others_know = "it waits to be let in by a cluster, and does not begin one";
        let waits = async {
            while !(cluster.log(1).contains(why) && cluster.log(0).contains(others_know)) {
                sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(AGREEMENT, waits).await.expect("nobody says why");
        assert!(cluster.log(1).contains("has 1 keys"), "{}", cluster.log(1));
        for node in &cluster.nodes {
            let info = node.client().await.ask("CLUSTER INFO").await;
            assert!(info.contains("cluster_raft_id:none"), "{info}");
        }

        cluster.nodes[1].stop();
        cluster.loses_its_keys(1);
        cluster.nodes[1].start();
        cluster.until("0 has 0-16383, 1 copies 0").await;
        let mut client = cluster.nodes[0].client().await;
        assert_eq!(client.ask("SET b 2").await, "+OK");
        until_it_has(&cluster, 1, 1).await;

        // Its snapshot has keys again, but there is a cluster now.
        cluster.nodes[1].stop();
        cluster.loses_its_log(1);
        cluster.nodes[1].start();
        cluster.until("0 has 0-16383, 1 copies 0").await;
        assert_eq!(client.ask("SET c 3").await, "+OK");
        until_it_has(&cluster, 1, 2).await;
    });
}

/// Whoever leads a new cluster first decides who has what, for all of its nodes. So if one of them was told something else,
/// nobody begins anything before somebody has looked at it.
#[test]
fn a_new_cluster_waits_until_all_configurations_say_the_same() {
    run(async {
        let mut cluster = Processes::new("plans", "", &[(1, LOW), (1, HIGH)]);
        let right = std::fs::read_to_string(cluster.config(1)).unwrap();
        cluster.names_only(1, 0..2);
        for node in &mut cluster.nodes {
            node.start();
        }
        let why = "its configuration gives other slots or replicas to the nodes than this one";
        let waits = async {
            while !(cluster.log(0).contains(why) && cluster.log(1).contains(why)) {
                sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(AGREEMENT, waits).await.expect("nobody says why");
        for node in &cluster.nodes {
            let info = node.client().await.ask("CLUSTER INFO").await;
            assert!(info.contains("cluster_raft_id:none"), "{info}");
        }

        cluster.nodes[1].stop();
        std::fs::write(cluster.config(1), right).unwrap();
        cluster.nodes[1].start();
        cluster.until("0 has 0-8191, 1 has 8192-16383").await;
    });
}

/// A machine that is gone does not answer at one time, and at the next the system says that there is no way to it. The leader
/// tries it again ten times a second, maybe for days.
#[test]
fn the_log_names_each_reason_once() {
    run(async {
        let mut cluster = Processes::new("reasons", "", &[(1, ALL), (1, &[]), (1, &[])]);
        cluster.start().await;
        let leader = one_leader(&cluster, &[0, 1, 2], None).await;
        let gone = (leader + 1) % 3;
        cluster.nodes[gone].kill();
        let place = ("127.0.0.1", bus_port(cluster.nodes[gone].port));
        let listener = TcpListener::bind(place).await.unwrap();
        for number in 0..20 {
            let next = timeout(AGREEMENT, listener.accept()).await;
            let (mut stream, _) = next.expect("nobody comes any more").unwrap();
            let _ = stream.read(&mut [0; 4096]).await;
            if number % 2 == 0 {
                let _ = stream.write_all(b"-ERR not now\r\n").await;
            }
        }
        let log = cluster.log(leader);
        let lines = log.lines().filter(|line| line.contains("can't be reached"));
        let reasons: Vec<&str> = lines.filter_map(|line| line.split("why").nth(1)).collect();
        let different: BTreeSet<_> = reasons.iter().collect();
        assert!(different.len() > 1, "{reasons:?}");
        assert_eq!(different.len(), reasons.len(), "{reasons:?}");
    });
}

/// Somebody has written two more nodes into all configurations, also into those of the new ones. Together these two would
/// be the majority.
#[test]
fn a_cluster_does_not_get_a_second_one_beside_it_when_it_grows() {
    run(async {
        let mut cluster = Processes::new("grows", "", &[(1, ALL)]);
        cluster.start().await;
        let alone = "0 has 0-16383";
        let number = number_of(&cluster, 0).await;
        cluster.add_together(&[1; 2]);
        cluster.also_name(0, 1..3);
        cluster.nodes[0].stop();
        for node in [1, 2] {
            cluster.founds(node);
            cluster.nodes[node].start();
        }
        // For all that they know, the first one may have nothing in its log either.
        sleep(Duration::from_secs(4)).await;
        for node in [1, 2] {
            assert_eq!(leader(&cluster, node).await, None);
        }
        cluster.nodes[0].start();
        cluster.until_one_of(0..1, &[alone]).await;
        for node in [1, 2] {
            // It may not know yet that it has to wait for this. Then the command waits, too.
            let_in(&cluster, 0, node).await;
            assert!(cluster.log(node).contains("there is a cluster already"));
        }
        cluster
            .until("0 has 0-16383, 1 has nothing, 2 has nothing")
            .await;
        for node in 0..3 {
            assert_eq!(number_of(&cluster, node).await, number);
        }
        // By now it does not need the first one any more.
        cluster.nodes[0].kill();
        one_leader(&cluster, &[1, 2], Some(0)).await;
    });
}

/// How many decisions about the cluster this node has heard of.
async fn epoch(client: &mut Client) -> u64 {
    let info = client.ask("CLUSTER INFO").await;
    let (_, epoch) = info.split_once("cluster_current_epoch:").unwrap();
    let digits: String = epoch.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().unwrap()
}

#[test]
fn a_node_can_only_go_without_slots() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, ALL), (1, &[]), (1, &[])];
        let mut cluster = Processes::new("goes", "", nodes);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1, 2], None).await;
        let [goes, stays] = [(first + 1) % 3, (first + 2) % 3];
        let forget = |node: usize| format!("CLUSTER FORGET {}", id(node));
        let mut leading = cluster.nodes[first].client().await;
        let mut other = cluster.nodes[stays].client().await;

        // Whoever has slots stays, and keeps its vote, also if it is the leader itself.
        for (node, client) in [(first, &mut leading), (stays, &mut other)] {
            for command in ["DELSLOTSRANGE", "ADDSLOTSRANGE"] {
                change(client, format!("CLUSTER {command} 0 16383")).await;
            }
            let views =
                (0..3).map(|other| with_slots(other, if other == node { ALL } else { &[] }));
            cluster.until(&views.collect::<Vec<_>>().join(", ")).await;
            let mut leading = cluster.nodes[first].client().await;
            let refusal = leading.ask(forget(node)).await;
            let node = id(node);
            assert_eq!(
                refusal,
                format!("-ERR Can't forget node {node} while it still serves slots")
            );
        }
        let odd = [
            "x",
            &"0".repeat(39),
            &"é".repeat(20),
            &format!("{}é", "a".repeat(15)),
        ];
        for name in odd {
            let unknown = leading.ask(format!("CLUSTER FORGET {name}")).await;
            assert_eq!(unknown, format!("-ERR Unknown node {name}"));
        }

        // A node lets itself go. It does not lead the others.
        let goes_by_itself = cluster.nodes[goes].client().await.ask(forget(goes)).await;
        assert_eq!(goes_by_itself, "+OK");
        for node in [first, stays] {
            until_it_counts(&cluster, node, 2).await;
        }
        let unknown = format!("-ERR Unknown node {}", id(goes));
        assert_eq!(leading.ask(forget(goes)).await, unknown);

        // The leader lets itself go.
        assert_eq!(leading.ask(forget(first)).await, "+OK");
        until_it_counts(&cluster, stays, 1).await;
        let is_left = one_leader(&cluster, &[stays], Some(first)).await;
        assert_eq!(is_left, stays);
        assert_eq!(view(&mut other).await, with_slots(stays, ALL));
        let last = other.ask(forget(stays)).await;
        assert_eq!(last, "-ERR I tried hard but I can't forget myself...");
        assert_eq!(other.ask("SET a 1").await, "+OK");
    });
}

/// Otherwise it would go on copying its old primary, while all others take it for a node without slots: nobody could copy it,
/// and no slot would ever get there.
#[test]
fn a_replica_that_was_forgotten_comes_back_as_a_new_node() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, ALL), (2, &[]), (1, &[])];
        let mut cluster = Processes::new("again", "", nodes);
        cluster.start().await;
        one_leader(&cluster, &[0, 1, 2], None).await;
        let mut client = cluster.nodes[0].client().await;
        let mut again = cluster.nodes[1].client().await;
        change(&mut again, format!("CLUSTER REPLICATE {}", id(0))).await;
        cluster
            .until("0 has 0-16383, 1 copies 0, 2 has nothing")
            .await;
        for key in ["a", "b", "c", "d"] {
            assert_eq!(client.ask(format!("SET {key} old")).await, "+OK");
        }
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");

        let forget = format!("CLUSTER FORGET {}", id(1));
        assert_eq!(client.ask(forget).await, "+OK");
        let role = async {
            while !again.ask("INFO replication").await.contains("role:master") {
                sleep(Duration::from_millis(20)).await;
            }
        };
        let in_time = timeout(AGREEMENT, role).await;
        in_time.expect("it still takes itself for a replica");
        for command in ["SET b new", "DEL c"] {
            client.ask_well(command).await;
        }

        let meet = format!("CLUSTER MEET 127.0.0.1 {}", cluster.nodes[1].port);
        change(&mut client, meet).await;
        cluster
            .until("0 has 0-16383, 1 has nothing, 2 has nothing")
            .await;
        let mut replica = cluster.nodes[2].client().await;
        change(&mut replica, format!("CLUSTER REPLICATE {}", id(1))).await;
        // It still has the old values of `b` and `c`, which are in the first half. They give way to what has come of them.
        let half = format!("CLUSTER MIGRATESLOTS SLOTSRANGE 0 8191 NODE {}", id(1));
        change(&mut client, half).await;
        cluster
            .until("0 has 8192-16383, 1 has 0-8191, 2 copies 1")
            .await;
        assert_eq!(again.ask("WAIT 1 15000").await, ":1");
        replica.ask_well("READONLY").await;
        for client in [&mut again, &mut replica] {
            assert_eq!(client.ask("GET b").await, "$new");
            assert_eq!(client.ask("GET c").await, "$-1");
        }
    });
}

#[test]
fn a_node_can_not_go_if_the_others_are_down() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, ALL), (1, &[]), (1, &[])];
        let mut cluster = Processes::new("needed", "", nodes);
        cluster.start().await;
        one_leader(&cluster, &[0, 1, 2], None).await;
        let forget = |node: usize| format!("CLUSTER FORGET {}", id(node));

        // It takes the leader a second to notice that. If it was the leader itself, there is another one first.
        cluster.nodes[2].kill();
        sleep(Duration::from_millis(1500)).await;
        one_leader(&cluster, &[0, 1], Some(2)).await;
        let mut client = cluster.nodes[0].client().await;
        let refusal = client.ask(forget(1)).await;
        assert!(
            refusal.starts_with("-ERR Can't forget this node: "),
            "{refusal}"
        );

        // It still has its vote, so the two can decide something. They let the one go that is down.
        for (goes, stay) in [(2, &[0, 1][..]), (1, &[0])] {
            assert_eq!(client.ask(forget(goes)).await, "+OK");
            for &node in stay {
                until_it_counts(&cluster, node, stay.len()).await;
            }
            one_leader(&cluster, stay, Some(goes)).await;
        }
        assert_eq!(view(&mut client).await, with_slots(0, ALL));
    });
}

#[test]
fn nodes_that_have_joined_find_the_others_whoever_leads_them() {
    run(async {
        let begins_with: [(usize, &[[u16; 2]]); 3] = [(1, ALL), (1, &[]), (1, &[])];
        let settings = "failover_timeout_secs = 4";
        let mut cluster = Processes::new("joined", settings, &begins_with);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1, 2], None).await;
        for node in [3, 4] {
            cluster.add(1);
            cluster.nodes[node].start();
            let_in(&cluster, first, node).await;
        }
        // The first one is a primary with a replica, so it needs the others.
        let half = "0 8191";
        let mut client = cluster.nodes[0].client().await;
        change(&mut client, format!("CLUSTER DELSLOTSRANGE {half}")).await;
        let mut client = cluster.nodes[3].client().await;
        change(&mut client, format!("CLUSTER ADDSLOTSRANGE {half}")).await;
        let replicate = format!("CLUSTER REPLICATE {}", id(3));
        change(&mut cluster.nodes[4].client().await, replicate).await;
        let view = "0 has 8192-16383, 1 has nothing, 2 has nothing, 3 has 0-8191, 4 copies 3";
        cluster.until(view).await;
        assert_eq!(client.ask("SET b 1").await, "+OK");
        until_it_counts(&cluster, 4, 5).await;

        // Nobody but this one has let them in, and it is gone for good.
        cluster.nodes[first].kill();
        let left: Vec<usize> = (0..5).filter(|&node| node != first).collect();
        let next = one_leader(&cluster, &left, Some(first)).await;
        let served = async {
            while client.ask("SET b 2").await != "+OK" {
                sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(AGREEMENT, served).await.expect("it stays down");
        assert_ne!(next, first);

        // Three of the five have to agree, so at least one of those that have joined. But nobody knows at first what of
        // its log is committed.
        drop(client);
        for &node in &left {
            cluster.nodes[node].kill();
        }
        for &node in &left[1..] {
            cluster.nodes[node].start();
        }
        one_leader(&cluster, &left[1..], None).await;
    });
}

#[test]
fn a_node_can_follow_a_leader_that_it_has_never_heard_of() {
    run(async {
        let begins_with: [(usize, &[[u16; 2]]); 3] = [(1, ALL), (1, &[]), (1, &[])];
        // The state of the cluster takes many messages, and each of them needs an answer.
        let settings = "raft_snapshot_threshold = 2\nraft_snapshot_chunk_bytes = 1000";
        let mut cluster = Processes::new("strangers", settings, &begins_with);
        cluster.start().await;
        let first = one_leader(&cluster, &[0, 1, 2], None).await;
        let away = (first + 1) % 3;
        cluster.nodes[away].kill();
        for node in [3, 4] {
            cluster.add(1);
            cluster.nodes[node].start();
            let_in(&cluster, first, node).await;
        }
        until_it_counts(&cluster, 3, 5).await;
        until_it_counts(&cluster, 4, 5).await;

        // Now one of these two has to lead the cluster, and needs the vote of the one that was away.
        for node in (0..3).filter(|&node| node != away) {
            cluster.nodes[node].kill();
        }
        cluster.nodes[away].start();
        let next = one_leader(&cluster, &[away, 3, 4], None).await;

        // The configuration of a new node names only those with which the cluster has begun.
        cluster.add(1);
        cluster.nodes[5].start();
        let_in(&cluster, next, 5).await;
        until_it_counts(&cluster, 5, 6).await;
    });
}

/// What happens to a primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trouble {
    /// It is gone, and is started again later.
    Crash,
    /// The whole process stands still for a while.
    Frozen,
    /// Its only shard has so much to do that it says nothing to anybody. The rest of the process works.
    Busy,
}

/// A primary does not work any more, after which one of its replicas has to take its place. When it works again, it is
/// a replica itself, and does not do anything that it would have done before.
fn a_replica_takes_over(name: &str, trouble: Trouble) {
    run(async {
        let shards = if trouble == Trouble::Busy { 1 } else { 2 };
        let mut cluster = a_primary_with_two_replicas(name, [shards, 1, 3], 4).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");

        // It only gets to this when it works again.
        let late = "SET 0 late";
        match trouble {
            Trouble::Crash => cluster.nodes[0].kill(),
            Trouble::Frozen => {
                cluster.nodes[0].freeze();
                client.send([late]).await;
            }
            Trouble::Busy => client.send(["DEBUG SLEEP 15", late]).await,
        }
        let views = [led_by(1), led_by(2)];
        let which = cluster.until_one_of(1..3, &[&views[0], &views[1]]).await;
        let primary = which + 1;
        let mut next = cluster.nodes[primary].client().await;
        check_all(&mut next, 0).await;
        set_all(&mut next, 1_000_000).await;

        match trouble {
            Trouble::Crash => cluster.nodes[0].start(),
            Trouble::Frozen => cluster.nodes[0].thaw(),
            Trouble::Busy => assert_eq!(client.reply().await, "+OK"),
        }
        if trouble != Trouble::Crash {
            let reply = client.reply().await;
            let (slot, port) = (key_slot(b"0"), cluster.nodes[primary].port);
            let is_refused = reply == DOWN || reply == format!("-MOVED {slot} 127.0.0.1:{port}");
            assert!(is_refused, "{reply}");
        }
        check_all_nodes(&cluster, primary, 1_000_000).await;
        // If it still has its data, nobody has to send all of it again.
        let (begun, kept) = how_often_it_copies(&cluster, 0);
        let is_as_expected = match trouble {
            Trouble::Crash => begun > 0,
            Trouble::Frozen | Trouble::Busy => begun == 0 && kept > 0,
        };
        assert!(is_as_expected, "{}", cluster.log(0));
    });
}

/// The replicas of a primary that is gone have nearly the same data. So when one of them has its place, the others go on with
/// what they have. If they began from scratch, nobody could take over from the new primary until they are done.
#[test]
fn the_other_replicas_go_on_with_what_they_have() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("go-on", [2, 3, 1], 4).await;
        let writers = Writers::start(&cluster);
        let mut primary = 0;
        for _ in 0..2 {
            let mut client = cluster.nodes[primary].client().await;
            assert_eq!(client.ask("WAIT 2 15000").await, ":2");
            // They only know what has changed since they had a complete copy, and one of them had that a moment later.
            sleep(Duration::from_secs(1)).await;
            let before = [0, 1, 2].map(|node| how_often_it_copies(&cluster, node));
            cluster.nodes[primary].kill();
            let left: Vec<usize> = (0..3).filter(|node| *node != primary).collect();
            let next = until_somebody_has_the_place(&cluster, &left).await;
            let other = left[0] + left[1] - next;

            let mut client = cluster.nodes[next].client().await;
            assert_eq!(client.ask("WAIT 1 15000").await, ":1");
            let ((begun, kept), before) = (how_often_it_copies(&cluster, other), before[other]);
            assert_eq!(begun, before.0, "{}", cluster.log(other));
            assert!(kept > before.1, "{}", cluster.log(other));

            // The one that was killed has nothing.
            cluster.nodes[primary].start();
            cluster.until(&led_by(next)).await;
            primary = next;
        }
        writers.end().await;
        let mut client = cluster.nodes[primary].client().await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        let expected = everything(&mut client).await;
        assert!(expected.len() > 100, "{}", expected.len());
        for node in &cluster.nodes {
            assert!(everything(&mut node.client().await).await == expected);
        }
    });
}

/// When somebody wants another node to be the primary, all of them have everything, or nearly so, also the old one.
#[test]
fn nobody_copies_everything_after_a_planned_failover() {
    run(async {
        let cluster = a_primary_with_two_replicas("planned", [2, 3, 1], NEVER).await;
        let writers = Writers::start(&cluster);
        let mut client = cluster.nodes[0].client().await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        // As above.
        sleep(Duration::from_secs(1)).await;
        for primary in [1, 0, 2] {
            let before = [0, 1, 2].map(|node| how_often_it_copies(&cluster, node));
            let mut client = cluster.nodes[primary].client().await;
            change(&mut client, "CLUSTER FAILOVER").await;
            cluster.until(&led_by(primary)).await;
            assert_eq!(client.ask("WAIT 2 15000").await, ":2");
            for node in (0..3).filter(|node| *node != primary) {
                let ((begun, kept), before) = (how_often_it_copies(&cluster, node), before[node]);
                assert_eq!(begun, before.0, "{}", cluster.log(node));
                assert!(kept > before.1, "{}", cluster.log(node));
            }
        }
        writers.have_lost_nothing(&cluster, &[(2, ALL)]).await;
        let mut client = cluster.nodes[2].client().await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        let expected = everything(&mut client).await;
        assert!(expected.len() > 100, "{}", expected.len());
        for node in &cluster.nodes {
            assert!(everything(&mut node.client().await).await == expected);
        }
    });
}

/// Every node is stopped and started again, one after the other, as for an upgrade. What it had is in its snapshot, and the
/// others know what is new since then.
#[test]
fn nobody_copies_everything_after_a_restart() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("restart", [2, 3, 1], NEVER).await;
        let writers = Writers::start(&cluster);
        let mut client = cluster.nodes[0].client().await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        // As above.
        sleep(Duration::from_secs(1)).await;
        drop(client);
        let mut primary = 0;
        // Twice a replica, then the primary, and then the one that has its place.
        for turn in 0..4 {
            let node = if turn < 2 { turn + 1 } else { primary };
            let before = [0, 1, 2].map(|node| how_often_it_copies(&cluster, node));
            cluster.nodes[node].is_to_stop();
            cluster.nodes[node].until_stopped().await;
            cluster.nodes[node].start();
            cluster.nodes[node].until_readiness(READY).await;
            let was_primary = node == primary;
            primary = until_somebody_has_the_place(&cluster, &[0, 1, 2]).await;
            assert_ne!(node, primary);
            let mut client = cluster.nodes[primary].client().await;
            assert_eq!(client.ask("WAIT 2 15000").await, ":2");
            for other in (0..3).filter(|other| *other != primary) {
                let ((begun, kept), before) = (how_often_it_copies(&cluster, other), before[other]);
                assert_eq!(begun, before.0, "{turn}: {}", cluster.log(other));
                let goes_on = kept > before.1;
                assert_eq!(
                    goes_on,
                    other == node || was_primary,
                    "{turn}: {}",
                    cluster.log(other)
                );
            }
        }
        writers.have_lost_nothing(&cluster, &[(primary, ALL)]).await;
        let mut client = cluster.nodes[primary].client().await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        let expected = everything(&mut client).await;
        assert!(expected.len() > 100, "{}", expected.len());
        for node in &cluster.nodes {
            assert!(everything(&mut node.client().await).await == expected);
        }
    });
}

/// When a primary loads its data, it leaves out the keys whose time was up, and does not know which ones these were. Its replicas
/// go on with what they have. They do not keep these keys either.
#[test]
fn nobody_keeps_what_was_over_before_the_primary_was_back() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("over", [2, 3, 1], NEVER).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        fill(&mut client, "a", 1).await;
        fill(&mut client, "b", 1).await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        let short = (0..COUNT).map(|n| format!("PEXPIRE {{a}}:{n} 5000"));
        client.send(short).await;
        for _ in 0..COUNT {
            assert_eq!(client.reply().await, ":1");
        }
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        // Whatever was changed a moment before the save, the replicas ask for by its name. After this, these keys do not belong
        // to that any more.
        sleep(Duration::from_secs(2)).await;
        client.ask_well("SAVE").await;
        drop(client);
        let before = [1, 2].map(|replica| how_often_it_copies(&cluster, replica).0);
        cluster.nodes[0].kill();
        sleep(Duration::from_millis(3_100)).await;
        for replica in 1..3 {
            until_it_has(&cluster, replica, 3 * COUNT).await;
        }

        cluster.nodes[0].start();
        cluster.nodes[0].until_readiness(READY).await;
        let mut client = cluster.nodes[0].client().await;
        until_it_serves(&mut client).await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        for node in 0..3 {
            until_it_has(&cluster, node, 2 * COUNT).await;
        }
        let expected = everything(&mut client).await;
        for replica in 1..3 {
            let mut client = cluster.nodes[replica].client().await;
            assert!(everything(&mut client).await == expected);
            let copies = how_often_it_copies(&cluster, replica).0;
            assert_eq!(copies, before[replica - 1], "{}", cluster.log(replica));
        }
    });
}

/// How often shards of this node have begun to copy something from scratch, and how often they went on with what they had.
fn how_often_it_copies(cluster: &Processes, node: usize) -> (usize, usize) {
    let log = cluster.log(node);
    let count = |what| log.matches(what).count();
    (
        count("begins to copy"),
        count("goes on with the copy that it has"),
    )
}

/// Wait until these two nodes agree that one of them has all slots, and the other one copies it. Returns the number of the
/// first.
async fn until_somebody_has_the_place(cluster: &Processes, nodes: &[usize]) -> usize {
    let agree = async {
        loop {
            let mut views = Vec::new();
            for &node in nodes {
                views.push(view(&mut cluster.nodes[node].client().await).await);
            }
            let has_it = |primary: &&usize| views.iter().all(|view| *view == led_by(**primary));
            if let Some(&primary) = nodes.iter().find(has_it) {
                return primary;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    let in_time = timeout(AGREEMENT, agree).await;
    in_time.expect("nobody has the place of the primary")
}

/// All keys of this node with their values.
async fn everything(client: &mut Client) -> BTreeMap<String, String> {
    client.ask_well("READONLY").await;
    client.send(["KEYS *"]).await;
    let Reply::Array(keys) = client.value().await else {
        panic!("it does not say which keys it has");
    };
    let keys = keys.iter().map(|key| key.to_string()[1..].to_owned());
    let keys: Vec<String> = keys.collect();
    let mut all = BTreeMap::new();
    for keys in keys.chunks(1_000) {
        client
            .send(keys.iter().map(|key| format!("GET {key}")))
            .await;
        for key in keys {
            all.insert(key.clone(), client.reply().await);
        }
    }
    all
}

/// It does so although the other one is the first to notice that the primary is gone.
#[test]
fn the_replica_with_the_newest_copy_takes_over() {
    run(async {
        // With the last two there is a majority while two others are missing.
        let nodes: &[(usize, &[[u16; 2]])] = &[(2, ALL), (1, &[]), (3, &[]), (1, &[]), (1, &[])];
        let mut cluster = Processes::new("newest", "failover_timeout_secs = 4", nodes);
        cluster.start().await;
        for replica in &cluster.nodes[1..3] {
            let replicate = format!("CLUSTER REPLICATE {}", id(0));
            change(&mut replica.client().await, replicate).await;
        }
        let rest = "3 has nothing, 4 has nothing";
        let view = format!("0 has 0-16383, 1 copies 0, 2 copies 0, {rest}");
        cluster.until(&view).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");

        // Only the first part of this can be on its way to the first replica.
        cluster.nodes[1].freeze();
        for more in [1_000_000, 2_000_000] {
            set_all(&mut client, more).await;
            assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        }
        cluster.nodes[0].kill();
        cluster.nodes[2].freeze();
        cluster.nodes[1].thaw();
        // It waits from the moment when it knows a leader. The other one could still be that for a moment.
        while one_leader(&cluster, &[1, 3, 4], Some(0)).await == 2 {
            sleep(Duration::from_millis(50)).await;
        }
        sleep(Duration::from_secs(1)).await;
        cluster.nodes[2].thaw();

        let view = format!("0 copies 2, 1 copies 2, 2 has 0-16383, {rest}");
        cluster.until_one_of(1..5, &[&view]).await;
        check_all(&mut cluster.nodes[2].client().await, 2_000_000).await;
    });
}

/// The primary has gone on without the replica. How long that was, the replica only hears from the others.
#[test]
fn a_replica_with_an_old_copy_does_not_take_over_by_itself() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(1, ALL), (2, &[]), (1, &[]), (1, &[])];
        let settings = "failover_timeout_secs = 4\nfailover_max_age_secs = 4";
        let mut cluster = Processes::new("old", settings, nodes);
        cluster.start().await;
        let replicate = format!("CLUSTER REPLICATE {}", id(0));
        change(&mut cluster.nodes[1].client().await, replicate).await;
        let view = "0 has 0-16383, 1 copies 0, 2 has nothing, 3 has nothing";
        cluster.until(view).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");

        cluster.nodes[1].freeze();
        sleep(Duration::from_secs(6)).await;
        set_all(&mut client, 1_000_000).await;
        cluster.nodes[0].kill();
        cluster.nodes[1].thaw();
        let says_so = async {
            while !cluster.log(1).contains("its old copy is better than none") {
                sleep(Duration::from_millis(100)).await;
            }
        };
        let in_time = timeout(AGREEMENT, says_so).await;
        in_time.expect("it does not say why it does nothing");
        cluster.until_one_of(1..4, &[view]).await;

        // Somebody decides that this is better than nothing.
        let mut client = cluster.nodes[1].client().await;
        change(&mut client, "CLUSTER FAILOVER FORCE").await;
        until_it_serves(&mut client).await;
        let view = "0 copies 1, 1 has 0-16383, 2 has nothing, 3 has nothing";
        cluster.until_one_of(1..4, &[view]).await;
        check_all(&mut client, 0).await;
    });
}

/// For [`a_primary_with_two_replicas`]: longer than any test takes.
const NEVER: u32 = 60;

/// Start a primary with two replicas. They have so many `shards`, and a replica takes over after a silence of so many
/// seconds.
async fn a_primary_with_two_replicas(name: &str, shards: [usize; 3], timeout: u32) -> Processes {
    let settings = format!("failover_timeout_secs = {timeout}");
    let slots: [&[[u16; 2]]; 3] = [ALL, &[], &[]];
    let nodes: Vec<(usize, &[[u16; 2]])> = shards.into_iter().zip(slots).collect();
    let mut cluster = Processes::new(name, &settings, &nodes);
    cluster.start().await;
    for replica in &cluster.nodes[1..] {
        let replicate = format!("CLUSTER REPLICATE {}", id(0));
        change(&mut replica.client().await, replicate).await;
    }
    cluster.until(&led_by(0)).await;
    cluster
}

/// How a cluster of three looks if this node has all slots, and the others copy it.
fn led_by(primary: usize) -> String {
    let nodes = (0..3).map(|node| {
        if node == primary {
            format!("{node} has 0-16383")
        } else {
            format!("{node} copies {primary}")
        }
    });
    nodes.collect::<Vec<_>>().join(", ")
}

/// Wait until all nodes agree on `primary`. Then check that all of them have what [`set_all`] has written.
async fn check_all_nodes(cluster: &Processes, primary: usize, more: usize) {
    cluster.until(&led_by(primary)).await;
    let mut client = cluster.nodes[primary].client().await;
    assert_eq!(client.ask("WAIT 2 15000").await, ":2");
    for node in &cluster.nodes {
        let mut client = node.client().await;
        client.ask_well("READONLY").await;
        check_all(&mut client, more).await;
    }
}

#[test]
fn a_primary_that_is_back_at_once_gives_way_to_a_replica_with_newer_data() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("back", [2, 1, 3], NEVER).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("SAVE").await, "+OK");

        // The first primary has an old snapshot. If it went on with that, the replicas would copy it. The next one has
        // no snapshot at all.
        let mut primary = 0;
        for more in [1_000_000, 2_000_000] {
            let mut client = cluster.nodes[primary].client().await;
            set_all(&mut client, more).await;
            assert_eq!(client.ask("WAIT 2 15000").await, ":2");
            cluster.nodes[primary].kill();
            cluster.nodes[primary].start();

            // Both replicas have everything, so either of them will do.
            let replicas = [1, 2].map(|further| (primary + further) % 3);
            let views = replicas.map(led_by);
            let which = cluster.until_one_of(0..3, &[&views[0], &views[1]]).await;
            // They are where all look for them.
            let log = cluster.log(primary);
            assert!(!log.contains("not at the address"), "{log}");
            primary = replicas[which];
            check_all_nodes(&cluster, primary, more).await;
        }
    });
}

#[test]
fn a_primary_goes_on_after_a_restart_if_nobody_has_newer_data() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("restart", [2, 1, 3], NEVER).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        // So it does not give its place to a replica.
        client.send(["SHUTDOWN NOW"]).await;
        cluster.nodes[0].until_stopped().await;
        cluster.nodes[0].start();
        check_all_nodes(&cluster, 0, 0).await;

        // All of them at once. Nobody but the primary has a snapshot.
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 1_000_000).await;
        assert_eq!(client.ask("SAVE").await, "+OK");
        for node in &mut cluster.nodes {
            node.kill();
        }
        for node in &mut cluster.nodes {
            node.start();
        }
        check_all_nodes(&cluster, 0, 1_000_000).await;
    });
}

/// A primary that is back after a crash asks its replicas for newer data. It has to know where they are by then, or it goes on
/// with what it has itself, and they copy that.
#[test]
fn a_primary_finds_the_data_at_a_replica_that_has_moved() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("moved", [2, 1, 3], NEVER).await;
        cluster.nodes[1].stop();
        cluster.moves(1);
        cluster.nodes[1].start();
        drop(cluster.nodes[1].client().await);
        let port = cluster.nodes[1].port;
        let meet = format!("CLUSTER MEET 127.0.0.1 {port}");
        change(&mut cluster.nodes[2].client().await, meet).await;
        until_all_know_it_at(&cluster.nodes, "127.0.0.1", port).await;

        // So it is the only one that has everything.
        cluster.nodes[2].stop();
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        cluster.nodes[0].kill();
        cluster.nodes[0].start();
        cluster.until_one_of(0..2, &[&led_by(1)]).await;
        cluster.nodes[2].start();
        check_all_nodes(&cluster, 1, 0).await;
    });
}

/// Whoever connects to the one port of this machine gets to the other one.
fn pass_on(from: u16, to: u16) {
    let listener = std::net::TcpListener::bind(("127.0.0.1", from)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let listener = TcpListener::from_std(listener).unwrap();
    tokio::spawn(async move {
        loop {
            let (mut here, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                if let Ok(mut there) = TcpStream::connect(("127.0.0.1", to)).await {
                    let _ = copy_bidirectional(&mut here, &mut there).await;
                }
            });
        }
    });
}

/// The same, but nobody tells the cluster where the replica is.
#[test]
fn a_primary_that_does_not_find_its_replica_hears_from_it() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("not-found", [2, 1, 3], NEVER).await;
        cluster.nodes[1].stop();
        let before = cluster.nodes[1].port;
        cluster.moves(1);
        // The other nodes still find it at its old address, so they leave it at that. But the port for the data of its
        // primary does not work there.
        pass_on(bus_port(before), bus_port(cluster.nodes[1].port));
        cluster.nodes[1].start();
        cluster.until(&led_by(0)).await;
        cluster.nodes[2].stop();
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        cluster.nodes[0].kill();
        cluster.nodes[0].start();
        cluster.until_one_of(0..2, &[&led_by(1)]).await;
        let log = cluster.log(0);
        assert!(log.contains("CLUSTER MEET <host> <port>"), "{log}");

        cluster.nodes[2].start();
        let port = cluster.nodes[1].port;
        let meet = format!("CLUSTER MEET 127.0.0.1 {port}");
        change(&mut cluster.nodes[2].client().await, meet).await;
        until_all_know_it_at(&cluster.nodes, "127.0.0.1", port).await;
        check_all_nodes(&cluster, 1, 0).await;
    });
}

/// What it says is no sign of life of the primary.
#[test]
fn a_node_with_the_address_of_a_dead_primary_does_not_hold_up_its_replica() {
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(2, ALL), (1, &[]), (1, &[])];
        let mut cluster = Processes::new("same-place", "failover_timeout_secs = 4", &nodes);
        cluster.start().await;
        let replicate = format!("CLUSTER REPLICATE {}", id(0));
        change(&mut cluster.nodes[1].client().await, replicate).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");

        cluster.nodes[0].kill();
        cluster.nodes[2].stop();
        cluster.takes_the_address_of(2, 0);
        cluster.nodes[2].start();
        let taken_over = "0 copies 1, 1 has 0-16383, 2 has nothing";
        cluster.until_one_of(1..3, &[taken_over]).await;
        check_all(&mut cluster.nodes[1].client().await, 0).await;
    });
}

/// Nobody tells the cluster about it.
#[test]
fn the_others_notice_that_a_node_has_moved() {
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(2, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("moved", "", &nodes);
        cluster.start().await;
        for node in 0..3 {
            cluster.nodes[node].stop();
            cluster.moves(node);
            cluster.nodes[node].start();
            until_it_counts(&cluster, node, 3).await;
            let port = cluster.nodes[node].port;
            until_all_know_it_at(&cluster.nodes, "127.0.0.1", port).await;
        }
        let mut client = cluster.nodes[2].client().await;
        for (key, slot, node) in [("b", 3300, 0), ("a", 15495, 1)] {
            let port = cluster.nodes[node].port;
            let expected = format!("-MOVED {slot} 127.0.0.1:{port}");
            assert_eq!(client.ask(format!("GET {key}")).await, expected);
        }
    });
}

/// Wait until all these nodes tell their clients that a node is there.
async fn until_all_know_it_at(nodes: &[Node], host: &str, port: u16) {
    let place = format!(" {host}:{port}@");
    let all_know_it = async {
        for node in nodes {
            let mut client = node.client().await;
            while !client.ask("CLUSTER NODES").await.contains(&place) {
                sleep(Duration::from_millis(20)).await;
            }
        }
    };
    let in_time = timeout(AGREEMENT, all_know_it).await;
    in_time.unwrap_or_else(|_| panic!("they do not hear that it is at{place}"));
}

/// A node moves to another machine, with all its files. Then somebody switches on the old one again.
#[test]
fn a_node_does_not_start_while_another_server_has_its_id() {
    fn refuses(cluster: &mut Processes, node: usize, other: usize) {
        let why = cluster.refuses(node);
        let port = bus_port(cluster.nodes[other].port);
        let expected = format!(
            "another server runs with the id of this node, and listens for the others at 127.0.0.1:{port}."
        );
        assert!(why.contains(&expected), "{why}");
    }
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("two-machines", "", &nodes);
        cluster.start().await;
        let new = cluster.copy(2);
        refuses(&mut cluster, new, 2);
        cluster.nodes[2].stop();
        cluster.nodes[new].start();
        let port = cluster.nodes[new].port;
        until_all_know_it_at(&cluster.nodes[..2], "127.0.0.1", port).await;
        // In its own files, it is still at the old place.
        refuses(&mut cluster, 2, new);
        cluster.nodes[new].stop();
        cluster.nodes[2].start();
        let port = cluster.nodes[2].port;
        until_all_know_it_at(&cluster.nodes[..2], "127.0.0.1", port).await;
    });
}

/// Somebody copies the configuration of a node for a new one, and forgets to give that an id of its own.
#[test]
fn a_node_is_not_let_in_while_another_server_has_its_id() {
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("same-id", "", &nodes);
        cluster.start().await;
        let new = cluster.copy(2);
        cluster.begins_anew(new);
        cluster.nodes[new].start();
        drop(cluster.nodes[new].client().await);

        let meet = format!("CLUSTER MEET 127.0.0.1 {}", cluster.nodes[new].port);
        let mut client = cluster.nodes[0].client().await;
        let why = format!(
            "-ERR Nothing was changed. The cluster knows the node {} at 127.0.0.1:{}, and another server still runs there",
            id(2),
            cluster.nodes[2].port
        );
        let answer = client.ask(&meet).await;
        assert!(answer.starts_with(&why), "{answer}");
        // If it is meant to take the place of the first one, that one has to go.
        cluster.nodes[2].stop();
        change(&mut client, meet).await;
        until_all_know_it_at(&cluster.nodes[..2], "127.0.0.1", cluster.nodes[new].port).await;
        until_it_counts(&cluster, new, 3).await;
    });
}

/// When the second one was started, it did not see the first one.
#[test]
fn the_others_notice_that_a_node_runs_twice() {
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(1, LOW), (1, HIGH), (1, &[])];
        let mut cluster = Processes::new("twice", "", &nodes);
        cluster.start().await;
        cluster.nodes[2].freeze();
        let copy = cluster.copy(2);
        cluster.nodes[copy].start();
        let port = cluster.nodes[copy].port;
        until_all_know_it_at(&cluster.nodes[..2], "127.0.0.1", port).await;
        assert!((0..2).all(|node| !cluster.log(node).contains(TWICE)));

        cluster.nodes[2].thaw();
        let noticing = async {
            loop {
                let mut logs = (0..2).map(|node| cluster.log(node));
                if let Some(log) = logs.find(|log| log.contains(TWICE)) {
                    return log;
                }
                sleep(Duration::from_millis(20)).await;
            }
        };
        let log = timeout(AGREEMENT, noticing).await;
        let log = log.expect("nobody notices");
        for node in [2, copy] {
            let port = cluster.nodes[node].port;
            let place = format!("127.0.0.1:{port} (its messages come from 127.0.0.1)");
            assert!(log.contains(&place), "{log}");
        }
    });
}

/// Version 0.1.0 told the others the address on which it listened, so they may look for a node there after an upgrade.
#[test]
fn a_node_that_nobody_can_find_says_where_it_is() {
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(1, LOW), (2, HIGH), (1, &[])];
        let mut cluster = Processes::new("nowhere", "", &nodes);
        cluster.are_at("0.0.0.0");
        cluster.start().await;
        for node in &cluster.nodes {
            until_all_know_it_at(&cluster.nodes, "0.0.0.0", node.port).await;
        }
        for node in &mut cluster.nodes {
            node.stop();
        }
        cluster.are_at("127.0.0.1");
        for node in &mut cluster.nodes {
            node.start();
        }
        for node in &cluster.nodes {
            until_all_know_it_at(&cluster.nodes, "127.0.0.1", node.port).await;
        }
    });
}

/// Four clients that write all the time, to whatever node has the slots.
struct Writers {
    stop: Rc<Cell<bool>>,
    /// They say in the end how much they have written, and how long they had to wait at most.
    writing: [(char, JoinHandle<(usize, Duration)>); 4],
}

impl Writers {
    fn start(cluster: &Processes) -> Self {
        let ports: Rc<[u16]> = cluster.nodes.iter().map(|node| node.port).collect();
        let stop = Rc::new(Cell::new(false));
        let writing = ['a', 'b', 'c', 'd'].map(|writer| {
            let writing = write(writer, Rc::clone(&ports), Rc::clone(&stop));
            (writer, spawn_local(writing))
        });
        Writers { stop, writing }
    }

    /// They stop. Returns how much each of them has written, and how long one of them had to wait at most.
    async fn end(self) -> (Vec<(char, usize)>, Duration) {
        self.stop.set(true);
        let (mut done, mut longest) = (Vec::new(), Duration::ZERO);
        for (writer, writing) in self.writing {
            let (count, wait) = writing.await.unwrap();
            done.push((writer, count));
            longest = longest.max(wait);
        }
        (done, longest)
    }

    /// Everything that a node has confirmed is on the one that has the slot now. These are the nodes that have some.
    /// Returns how long one of the writers had to wait at most.
    async fn have_lost_nothing(
        self,
        cluster: &Processes,
        owners: &[(usize, &[[u16; 2]])],
    ) -> Duration {
        let (done, longest) = self.end().await;
        for &(node, slots) in owners {
            let mut client = cluster.nodes[node].client().await;
            for &(writer, done) in &done {
                check(writer, done, slots, &mut client).await;
            }
        }
        longest
    }
}

/// Longer than a client may have to wait while a node is stopped, or while slots move. That takes some milliseconds, but
/// the machine may be busy with other tests.
const LONG: Duration = Duration::from_secs(5);

#[test]
fn a_primary_that_gets_a_signal_to_stop_gives_its_place_away_first() {
    a_primary_gives_its_place_away_first("signal-primary", None);
}

#[test]
fn a_primary_that_is_shut_down_gives_its_place_away_first() {
    a_primary_gives_its_place_away_first("shutdown-primary", Some("SHUTDOWN"));
}

/// It is stopped by this command, or by a signal. Its replicas would not notice for a long time that it is gone.
fn a_primary_gives_its_place_away_first(name: &str, stop: Option<&'static str>) {
    run(async move {
        let mut cluster = a_primary_with_two_replicas(name, [2, 1, 3], NEVER).await;
        let writers = Writers::start(&cluster);
        sleep(Duration::from_millis(300)).await;
        let old = &mut cluster.nodes[0];
        match stop {
            Some(command) => old.client().await.send([command]).await,
            None => old.is_to_stop(),
        }
        old.until_stopped().await;
        let which = cluster.until_one_of(1..3, &[&led_by(1), &led_by(2)]).await;
        let primary = which + 1;
        sleep(Duration::from_millis(300)).await;

        // It is a replica when it is back.
        cluster.nodes[0].start();
        cluster.until(&led_by(primary)).await;
        let longest = writers.have_lost_nothing(&cluster, &[(primary, ALL)]).await;
        assert!(longest < LONG, "a client had to wait for {longest:?}");
        let mut client = cluster.nodes[primary].client().await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        let size = client.ask("DBSIZE").await;
        assert_eq!(cluster.nodes[0].client().await.ask("DBSIZE").await, size);
    });
}

#[test]
fn a_replica_is_not_ready_before_it_has_a_copy() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("ready", [2, 1, 3], NEVER).await;
        set_all(&mut cluster.nodes[0].client().await, 0).await;
        let [primary, replica, _] = &mut cluster.nodes[..] else {
            unreachable!()
        };
        replica.stop();
        primary.freeze();
        replica.start();
        let why = "this replica does not have everything from its primary yet";
        replica.until_readiness(why).await;
        let has_started = replica.page("readyz?exclude=copy").await;
        assert!(has_started.starts_with(READY), "{has_started}");

        primary.thaw();
        replica.until_readiness(READY).await;
        check_all_nodes(&cluster, 0, 0).await;
    });
}

/// This is what Kubernetes does with new settings, or with a new version. The nodes would not notice for a long time that
/// the primary is gone.
#[test]
fn nobody_waits_when_one_node_is_restarted_after_the_other() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("rolling", [2, 1, 3], NEVER).await;
        let writers = Writers::start(&cluster);
        for node in cluster.nodes.iter_mut().rev() {
            node.is_to_stop();
            node.until_stopped().await;
            node.start();
            node.until_readiness(READY).await;
        }
        let views = [led_by(1), led_by(2)];
        let views = views.each_ref().map(String::as_str);
        let primary = 1 + cluster.until_one_of(0..3, &views).await;
        let longest = writers.have_lost_nothing(&cluster, &[(primary, ALL)]).await;
        assert!(longest < LONG, "a client had to wait for {longest:?}");
    });
}

/// Its replica hangs. It stops all the same, and when it is back, everything is there.
#[test]
fn a_primary_stops_although_nobody_can_have_its_place() {
    run(async {
        let settings = "failover_timeout_secs = 60\nshutdown_failover_timeout_secs = 2";
        let mut cluster = Processes::new("nobody", settings, &[(2, ALL), (1, &[]), (1, &[])]);
        cluster.start().await;
        let copy = format!("CLUSTER REPLICATE {}", id(0));
        change(&mut cluster.nodes[1].client().await, copy).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        cluster.nodes[1].freeze();
        set_all(&mut client, 1_000_000).await;
        drop(client);

        cluster.nodes[0].is_to_stop();
        cluster.nodes[0].until_stopped().await;
        let log = cluster.log(0);
        let warning = "this node stops without knowing that one of its replicas has its place";
        assert!(log.contains(warning), "{log}");
        cluster.nodes[1].thaw();
        cluster.nodes[0].start();
        let mut client = cluster.nodes[0].client().await;
        until_it_serves(&mut client).await;
        check_all(&mut client, 1_000_000).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        cluster
            .until("0 has 0-16383, 1 copies 0, 2 has nothing")
            .await;
    });
}

/// With only two nodes, neither can take the place of the other one. So if the primary is gone, what its replica has gets
/// older and older. Whoever reads there has agreed to a little of that, but not to any age.
#[test]
fn a_replica_does_not_answer_from_a_copy_that_is_too_old() {
    run(async {
        let mut cluster = Processes::new(
            "too-old",
            "failover_timeout_secs = 4",
            &[(2, ALL), (3, &[])],
        );
        cluster.start().await;
        let mut reader = cluster.nodes[1].client().await;
        change(&mut reader, format!("CLUSTER REPLICATE {}", id(0))).await;
        let mut writer = cluster.nodes[0].client().await;
        writer.ask_well("SET a 1").await;
        assert_eq!(writer.ask("WAIT 1 15000").await, ":1");
        reader.ask_well("READONLY").await;
        assert_eq!(reader.ask("GET a").await, "$1");

        cluster.nodes[0].kill();
        let clock = SystemEnv::new();
        let killed = clock.now();
        let mut age = Duration::ZERO;
        while reader.ask("GET a").await == "$1" {
            assert!(age < Duration::from_secs(20), "it still answers");
            sleep(Duration::from_millis(50)).await;
            age = clock.now().saturating_duration_since(killed);
        }
        // The limit is twice the time after which it would want the place. What it has was a second old at most.
        assert!(age > Duration::from_secs(6), "only for {age:?}");
        let moved = format!("-MOVED 15495 127.0.0.1:{}", cluster.nodes[0].port);
        assert_eq!(reader.ask("GET a").await, moved);
    });
}

#[test]
fn a_cluster_whose_nodes_all_stop_at_once_loses_nothing() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("all", [2, 1, 3], NEVER).await;
        let writers = Writers::start(&cluster);
        sleep(Duration::from_millis(300)).await;
        for node in &cluster.nodes {
            node.is_to_stop();
        }
        let nodes = &mut cluster.nodes;
        let ending = async {
            for node in nodes.iter_mut() {
                node.until_stopped().await;
            }
        };
        // A primary would try for ten seconds to give its place to somebody.
        let in_time = timeout(Duration::from_secs(9), ending).await;
        in_time.expect("a primary waits for replicas that stop as well");

        for node in &mut cluster.nodes {
            node.start();
        }
        // If the signal has come to a replica a moment later, it may have got the place.
        let views = [0, 1, 2].map(led_by);
        let views = views.each_ref().map(String::as_str);
        let primary = cluster.until_one_of(0..3, &views).await;
        writers.have_lost_nothing(&cluster, &[(primary, ALL)]).await;
    });
}

/// Publish `message` again and again until `listener` has heard it.
async fn until_heard(publisher: &mut Client, listener: &mut Client, message: &str) {
    let command = format!("PUBLISH news {message}");
    let expected = format!("[$message $news ${message}]");
    let repeat = async {
        loop {
            publisher.ask(&command).await;
            let wait = async { while listener.reply().await != expected {} };
            if timeout(Duration::from_millis(20), wait).await.is_ok() {
                return;
            }
        }
    };
    let is_there = timeout(AGREEMENT, repeat).await;
    is_there.expect("it does not hear it");
}

/// Nobody waits until all nodes have got what is published. One that hangs misses something, and hears again what comes later.
#[test]
fn a_node_that_hangs_keeps_nobody_from_publishing() {
    const LOST: &str = "clients of another node do not hear what is published here";
    run(async {
        let nodes: [(usize, &[[u16; 2]]); 3] = [(2, ALL), (1, &[]), (2, &[])];
        let mut cluster = Processes::new("published", "", &nodes);
        cluster.start().await;
        let mut publisher = cluster.nodes[0].client().await;
        let mut listeners = Vec::new();
        for node in &cluster.nodes {
            let mut client = node.client().await;
            client.ask_well("SUBSCRIBE news").await;
            listeners.push(client);
        }
        for listener in &mut listeners {
            until_heard(&mut publisher, listener, "begin").await;
        }

        cluster.nodes[2].freeze();
        // This is more than the connection takes, together with what may wait here.
        publisher
            .ask_well("CONFIG SET pubsub-output-buffer-limit 1048576")
            .await;
        let long = "x".repeat(1_000_000);
        for number in 0..30 {
            let reply = publisher.ask(format!("PUBLISH news {number}-{long}"));
            let reply = timeout(Duration::from_secs(3), reply).await;
            assert_eq!(reply.expect("somebody waits for the node"), ":1");
            let expected = format!("[$message $news ${number}-{long}]");
            for listener in &mut listeners[..2] {
                let mut message = listener.reply().await;
                while message == "[$message $news $begin]" {
                    message = listener.reply().await;
                }
                assert!(message == expected, "{number}");
            }
        }
        assert!(cluster.log(0).contains(LOST));
        cluster.nodes[2].thaw();
        until_heard(&mut publisher, &mut listeners[2], "again").await;

        // Now it is somewhere else.
        cluster.nodes[2].stop();
        cluster.moves(2);
        cluster.nodes[2].start();
        let mut listener = cluster.nodes[2].client().await;
        listener.ask_well("SUBSCRIBE news").await;
        until_heard(&mut publisher, &mut listener, "here").await;
    });
}

#[test]
fn a_replica_that_stands_still_does_not_get_the_place_of_a_primary() {
    run(async {
        for (frozen, other) in [(1, 2), (2, 1)] {
            let name = format!("still-{frozen}");
            let mut cluster = a_primary_with_two_replicas(&name, [2, 1, 3], NEVER).await;
            let mut client = cluster.nodes[0].client().await;
            set_all(&mut client, 0).await;
            assert_eq!(client.ask("WAIT 2 15000").await, ":2");
            cluster.nodes[frozen].freeze();
            cluster.nodes[0].is_to_stop();
            cluster.nodes[0].until_stopped().await;
            let view = led_by(other);
            cluster.until_one_of(other..other + 1, &[&view]).await;
            cluster.nodes[frozen].thaw();
            cluster.nodes[0].start();
            check_all_nodes(&cluster, other, 0).await;
        }
    });
}

/// The primary is gone, and its replicas were started again since then. So none of them takes its place by itself, and one
/// of them has saved more than the other.
#[test]
fn a_replica_takes_over_by_force_with_what_it_has() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("force", [2, 1, 3], NEVER).await;
        let mut primary = cluster.nodes[0].client().await;
        for more in [0, 1_000_000] {
            set_all(&mut primary, more).await;
            assert_eq!(primary.ask("WAIT 2 15000").await, ":2");
            if more == 0 {
                let mut replica = cluster.nodes[2].client().await;
                assert_eq!(replica.ask("SAVE").await, "+OK");
            }
        }
        for node in &mut cluster.nodes {
            node.kill();
        }
        for node in &mut cluster.nodes[1..] {
            node.start();
        }
        cluster.until_one_of(1..3, &[&led_by(0)]).await;
        let mut replica = cluster.nodes[2].client().await;
        let refusal = replica.ask("CLUSTER FAILOVER").await;
        assert!(
            refusal.contains("only has what was here before"),
            "{refusal}"
        );
        change(&mut replica, "CLUSTER FAILOVER FORCE").await;
        assert!(
            cluster
                .log(2)
                .contains("somebody wants this replica to take the place")
        );
        cluster.until_one_of(1..3, &[&led_by(2)]).await;
        // Its leader is so new that this node may not have heard yet that it is in contact with the others.
        until_it_serves(&mut replica).await;
        check_all(&mut replica, 0).await;

        // It takes writes, and whoever comes back copies it.
        set_all(&mut replica, 2_000_000).await;
        cluster.nodes[0].start();
        check_all_nodes(&cluster, 2, 2_000_000).await;
    });
}

#[test]
fn a_replica_that_gets_a_signal_to_stop_has_saved_all_that_it_has_confirmed() {
    a_replica_has_saved_all_that_it_has_confirmed("signal", None);
}

#[test]
fn a_replica_that_is_shut_down_has_saved_all_that_it_has_confirmed() {
    a_replica_has_saved_all_that_it_has_confirmed("shutdown", Some("SHUTDOWN"));
}

/// Stop a replica with this command, or with a signal, while a client writes and waits for the replicas every time.
/// The primary never comes back, so what the replica has saved is all that is left.
fn a_replica_has_saved_all_that_it_has_confirmed(name: &str, stop: Option<&'static str>) {
    run(async move {
        let mut cluster = a_primary_with_two_replicas(name, [2, 1, 3], NEVER).await;
        let mut client = cluster.nodes[0].client().await;
        let writing = spawn_local(async move {
            let mut confirmed = 0;
            loop {
                let write = format!("SET {confirmed} {confirmed}");
                assert_eq!(client.ask(write).await, "+OK");
                if client.ask("WAIT 2 1000").await != ":2" {
                    return confirmed;
                }
                confirmed += 1;
            }
        });
        sleep(Duration::from_millis(300)).await;
        let replica = &mut cluster.nodes[2];
        match stop {
            Some(command) => replica.client().await.send([command]).await,
            None => replica.is_to_stop(),
        }
        replica.until_stopped().await;
        let confirmed = writing.await.unwrap();

        cluster.nodes[0].kill();
        cluster.nodes[2].start();
        cluster.until_one_of(1..3, &[&led_by(0)]).await;
        let mut replica = cluster.nodes[2].client().await;
        change(&mut replica, "CLUSTER FAILOVER FORCE").await;
        until_it_serves(&mut replica).await;
        assert!(confirmed > 0);
        for n in 0..confirmed {
            let value = replica.ask(format!("GET {n}")).await;
            assert_eq!(value, format!("${n}"), "{n} of {confirmed}");
        }
    });
}

#[test]
fn a_primary_does_not_wait_for_ever_for_a_replica_that_says_nothing() {
    run(async {
        let settings = "failover_timeout_secs = 4";
        let mut cluster = Processes::new("silent", settings, &[(2, ALL), (1, &[]), (2, &[])]);
        cluster.start().await;
        let replicate = format!("CLUSTER REPLICATE {}", id(0));
        change(&mut cluster.nodes[2].client().await, replicate).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("SAVE").await, "+OK");
        set_all(&mut client, 1_000_000).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");

        cluster.nodes[2].freeze();
        cluster.nodes[0].kill();
        cluster.nodes[0].start();
        let mut client = cluster.nodes[0].client().await;
        assert_eq!(client.ask("GET 0").await, NOT_SERVED);
        let reason = "not ready: replication: asking the replicas for newer data";
        cluster.nodes[0].until_readiness(reason).await;
        let view = "0 has 0-16383, 1 has nothing, 2 copies 0";
        cluster.until_one_of(0..2, &[view]).await;
        check_all(&mut client, 0).await;

        // What the replica has is of no use any more.
        cluster.nodes[2].thaw();
        cluster.until(view).await;
        assert_eq!(client.ask("WAIT 1 15000").await, ":1");
        let mut client = cluster.nodes[2].client().await;
        client.ask_well("READONLY").await;
        check_all(&mut client, 0).await;
    });
}

/// How many keys [`set_all`] writes.
const COUNT: usize = 1_000;

/// Write keys with the names 0, 1 and so on. The value of each is so much more than its name.
async fn set_all(client: &mut Client, more: usize) {
    let commands = (0..COUNT).map(|n| format!("SET {n} {}", n + more));
    client.send(commands).await;
    for _ in 0..COUNT {
        assert_eq!(client.reply().await, "+OK");
    }
}

/// Wait until this primary, which has replicas, is in contact with the others. If it was only just started, it has to hear
/// from them first that the slots are its own.
async fn until_it_serves(client: &mut Client) {
    let is_refused = async {
        while client.ask("GET 0").await.starts_with("-CLUSTERDOWN ") {
            sleep(Duration::from_millis(20)).await;
        }
    };
    let in_time = timeout(AGREEMENT, is_refused).await;
    in_time.expect("it does not serve anybody");
}

/// Check that this node has them, and nothing else.
async fn check_all(client: &mut Client, more: usize) {
    client.send((0..COUNT).map(|n| format!("GET {n}"))).await;
    for n in 0..COUNT {
        assert_eq!(client.reply().await, format!("${}", n + more));
    }
    assert_eq!(client.ask("DBSIZE").await, format!(":{COUNT}"));
}

#[test]
fn a_replica_takes_over_after_a_crash() {
    a_replica_takes_over("crash", Trouble::Crash);
}

#[test]
fn a_replica_takes_over_from_a_primary_that_stands_still() {
    a_replica_takes_over("frozen", Trouble::Frozen);
}

#[test]
fn a_replica_takes_over_from_a_primary_whose_shards_say_nothing() {
    a_replica_takes_over("busy", Trouble::Busy);
}

/// Write [`COUNT`] keys that are all in the slot of the key `tag`. They have the same value.
async fn fill(client: &mut Client, tag: &str, value: usize) {
    let commands = (0..COUNT).map(|n| format!("SET {{{tag}}}:{n} {value}"));
    client.send(commands).await;
    for _ in 0..COUNT {
        assert_eq!(client.reply().await, "+OK");
    }
}

/// Check that this node has them.
async fn check_filled(cluster: &Processes, node: usize, tag: &str, value: usize) {
    let mut client = cluster.nodes[node].client().await;
    let commands = (0..COUNT).map(|n| format!("GET {{{tag}}}:{n}"));
    client.send(commands).await;
    for _ in 0..COUNT {
        assert_eq!(client.reply().await, format!("${value}"));
    }
}

/// Wait until this node has so many keys.
async fn until_it_has(cluster: &Processes, node: usize, keys: usize) {
    let mut client = cluster.nodes[node].client().await;
    let expected = format!(":{keys}");
    let mut reply = String::new();
    let asking = async {
        while reply != expected {
            sleep(Duration::from_millis(20)).await;
            reply = client.ask("DBSIZE").await;
        }
    };
    let in_time = timeout(DEADLINE, asking).await.is_ok();
    assert!(in_time, "node {node} has {reply} keys, not {expected}");
}

/// Until the new node has all of a slot, the old one goes on with it, whatever happens to either of them.
#[test]
fn slots_arrive_although_a_node_was_gone_in_the_meantime() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[(2, ALL), (3, &[]), (1, &[])];
        let mut cluster = Processes::new("arrivals", "", nodes);
        cluster.start().await;
        let mut client = cluster.nodes[0].client().await;
        // Their slots are 15495, 3300 and 7365.
        for tag in ["a", "b", "c"] {
            fill(&mut client, tag, 1).await;
        }
        let moves = |slot: u16, to| format!("CLUSTER SETSLOT {slot} MIGRATING {}", id(to));

        // The new node says nothing at the moment. Nobody has to wait for it, and one slot stays after all.
        cluster.nodes[1].freeze();
        for slot in [3300, 15495] {
            change(&mut client, moves(slot, 1)).await;
        }
        let expected = "0 has 0-16383 [3300->-1] [15495->-1], 1 has nothing, 2 has nothing";
        assert_eq!(view(&mut client).await, expected);
        for tag in ["a", "b"] {
            fill(&mut client, tag, 2).await;
        }
        change(&mut client, "CLUSTER SETSLOT 3300 STABLE").await;
        cluster.nodes[1].kill();
        cluster.nodes[1].start();
        let expected = "0 has 0-15494 15496-16383, 1 has 15495, 2 has nothing";
        cluster.until(expected).await;
        check_filled(&cluster, 1, "a", 2).await;

        // The old node crashes, and comes back with what it has saved.
        assert_eq!(client.ask("SAVE").await, "+OK");
        cluster.nodes[1].freeze();
        change(&mut client, moves(7365, 1)).await;
        drop(client);
        cluster.nodes[0].kill();
        cluster.nodes[0].start();
        cluster.nodes[1].thaw();
        let expected = "0 has 0-7364 7366-15494 15496-16383, 1 has 7365 15495, 2 has nothing";
        cluster.until(expected).await;
        check_filled(&cluster, 1, "c", 1).await;
        check_filled(&cluster, 0, "b", 2).await;

        // Somebody stops them as usual, first the new node, and then the old one.
        for (slot, from, stops) in [(3300, 0, 2), (15495, 1, 1)] {
            change(&mut cluster.nodes[from].client().await, moves(slot, 2)).await;
            cluster.nodes[stops].stop();
            cluster.nodes[stops].start();
        }
        let expected =
            "0 has 0-3299 3301-7364 7366-15494 15496-16383, 1 has 7365, 2 has 3300 15495";
        cluster.until(expected).await;
        for tag in ["a", "b"] {
            check_filled(&cluster, 2, tag, 2).await;
        }

        // In its last snapshot the first node still has everything that has gone.
        cluster.nodes[0].kill();
        cluster.nodes[0].start();
        cluster.until(expected).await;
        for (node, slots) in [(0, 0), (1, 1), (2, 2)] {
            until_it_has(&cluster, node, slots * COUNT).await;
        }
    });
}

/// Whoever needs more room lets another node in, and has the slots divided evenly. If a node has to go, its slots go first. The
/// clients only notice that they are sent to another node now and then.
#[test]
fn a_cluster_grows_and_gets_smaller_again() {
    run(async {
        let nodes: &[(usize, &[[u16; 2]])] = &[
            (2, &[[0, 5460]]),
            (1, &[[5461, 10921]]),
            (3, &[[10922, 16383]]),
        ];
        let mut cluster = Processes::new("resized", "", nodes);
        cluster.start().await;
        cluster.add(2);
        let writers = Writers::start(&cluster);
        cluster.nodes[3].start();
        let_in(&cluster, 0, 3).await;
        let mut client = cluster.nodes[1].client().await;
        change(&mut client, "CLUSTER REBALANCE APPLY").await;
        cluster
            .until(
                "0 has 1365-5460, 1 has 6826-10921, 2 has 12288-16383, \
                 3 has 0-1364 5461-6825 10922-12287",
            )
            .await;

        let all_go = [(0, 1364), (5461, 6825), (10922, 12287)].into_iter();
        let all_go = all_go.enumerate().map(|(node, (first, last))| {
            let node = id(node);
            format!("SLOTSRANGE {first} {last} NODE {node}")
        });
        let all_go = all_go.collect::<Vec<_>>().join(" ");
        change(&mut client, format!("CLUSTER MIGRATESLOTS {all_go}")).await;
        cluster
            .until("0 has 0-5460, 1 has 5461-10921, 2 has 10922-16383, 3 has nothing")
            .await;
        until_it_has(&cluster, 3, 0).await;
        change(&mut client, format!("CLUSTER FORGET {}", id(3))).await;
        for node in 0..3 {
            until_it_counts(&cluster, node, 3).await;
        }
        cluster.nodes[3].stop();
        let owners = nodes.iter().enumerate();
        let owners: Vec<_> = owners.map(|(node, &(_, slots))| (node, slots)).collect();
        let longest = writers.have_lost_nothing(&cluster, &owners).await;
        assert!(longest < LONG, "a client had to wait for {longest:?}");
    });
}

/// The others may have replaced it, and it could not hear of that. In this test they have not, so it goes on later.
#[test]
fn a_primary_that_hears_nothing_from_the_others_stops_until_they_are_back() {
    run(async {
        let mut cluster = a_primary_with_two_replicas("cut-off", [2, 1, 3], 4).await;
        let mut client = cluster.nodes[0].client().await;
        set_all(&mut client, 0).await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        let mut popper = cluster.nodes[0].client().await;
        popper.send(["BLPOP list 0"]).await;
        client.until_waiting(1).await;
        let mut queueing = cluster.nodes[0].client().await;
        for command in ["MULTI", "SET 1 queued"] {
            queueing.ask_well(command).await;
        }

        for replica in &mut cluster.nodes[1..] {
            replica.freeze();
        }
        let (clock, mut last, mut unclear) = (SystemEnv::new(), 0, None);
        let began = clock.now();
        let writing = async {
            loop {
                let write = client.ask_if_open(format!("SET 0 {}", last + 1)).await;
                match write.as_deref() {
                    Some("+OK") => (last, unclear) = (last + 1, None),
                    Some(_) => return write.unwrap(),
                    // It has written that, and then it could not say any more whether it counts. As long as it has not, the
                    // client hears of an error instead.
                    None => {
                        unclear = Some(last + 1);
                        client = cluster.nodes[0].client().await;
                    }
                }
                sleep(Duration::from_millis(1)).await;
            }
        };
        let reply = timeout(AGREEMENT, writing).await;
        assert_eq!(reply.expect("it does not stop"), DOWN);
        let took = clock.now().saturating_duration_since(began);
        assert!(took >= Duration::from_secs(1), "stopped after {took:?}");

        for command in ["GET 0", "SET 0 x", "BLPOP list 0", "FLUSHALL"] {
            assert_eq!(client.ask(command).await, DOWN, "{command}");
        }
        assert_eq!(client.ask("DBSIZE").await, format!(":{COUNT}"));
        let info = client.ask("CLUSTER INFO").await;
        assert!(info.contains("cluster_state:fail"), "{info}");
        assert_eq!(queueing.ask("EXEC").await, DOWN);
        assert_eq!(popper.reply().await, DOWN);

        for replica in &mut cluster.nodes[1..] {
            replica.thaw();
        }
        until_it_serves(&mut client).await;
        cluster.until(&led_by(0)).await;
        assert_eq!(client.ask("WAIT 2 15000").await, ":2");
        for node in &cluster.nodes {
            let mut client = node.client().await;
            client.ask_well("READONLY").await;
            let its = client.ask("GET 0").await;
            assert_eq!(its, format!("${}", unclear.unwrap_or(last)));
        }
    });
}

#[test]
fn an_upgrade_of_a_cluster_loses_nothing() {
    run(async {
        // Two primaries, a replica of each, and a node that only votes. On a slow machine a primary may be busy for
        // some seconds, but in this test no replica takes over because of that.
        let settings = "failover_timeout_secs = 60";
        let nodes: [(usize, &[[u16; 2]]); 5] = [(2, LOW), (2, HIGH), (3, &[]), (3, &[]), (1, &[])];
        let mut cluster = Processes::new("upgrade", settings, &nodes);
        add_operator(&cluster);
        cluster.start().await;
        for (replica, primary) in [(2, 0), (3, 1)] {
            let replicate = format!("CLUSTER REPLICATE {}", id(primary));
            change(&mut cluster.nodes[replica].client().await, replicate).await;
            wait_for_the_replica(&cluster, primary).await;
        }
        let before = "0 has 0-8191, 1 has 8192-16383, 2 copies 0, 3 copies 1, 4 has nothing";
        cluster.until(before).await;

        // What the command would do.
        let inventory = cluster.dir.join("inventory.toml");
        write_inventory(&inventory, &cluster);
        let version = normalize_version(SERVER_VERSION);
        let expected = format!(
            "1. upgrade 4 (now {version})\n\
             2. upgrade 2 (now {version})\n\
             3. wait until 2 has everything from 0\n\
             4. upgrade 3 (now {version})\n\
             5. wait until 3 has everything from 1\n\
             6. let 2 take the place of 0\n\
             7. wait until 0 has everything from 2\n\
             8. upgrade 0 (now {version})\n\
             9. wait until 0 has everything from 2\n\
             10. let 3 take the place of 1\n\
             11. wait until 1 has everything from 3\n\
             12. upgrade 1 (now {version})\n\
             13. wait until 1 has everything from 3\n\
             Nothing was changed. After 13 steps all nodes would have v99.0.0.\n"
        );
        let dry_run = ["--to", "v99.0.0", "--dry-run"];
        assert_eq!(upgrade_cluster(&inventory, &dry_run), expected);

        // The same in earnest, while clients write all the time.
        let ports: Rc<[u16]> = cluster.nodes.iter().map(|node| node.port).collect();
        let stop = Rc::new(Cell::new(false));
        let writers = ['a', 'b', 'c', 'd'].map(|writer| {
            let writing = write(writer, Rc::clone(&ports), Rc::clone(&stop));
            (writer, spawn_local(writing))
        });
        let targets = inventory::load(&inventory).unwrap();
        let roll = spawn_blocking(move || restart_all(cluster, targets));
        let (cluster, mut steps) = roll.await.unwrap();
        steps.retain(|step| !step.starts_with("wait until "));
        assert_eq!(
            steps,
            [
                "upgrade 4 (now old)",
                "upgrade 2 (now old)",
                "upgrade 3 (now old)",
                "let 2 take the place of 0",
                "upgrade 0 (now old)",
                "let 3 take the place of 1",
                "upgrade 1 (now old)",
            ]
        );
        let after = "0 copies 2, 1 copies 3, 2 has 0-8191, 3 has 8192-16383, 4 has nothing";
        cluster.until(after).await;

        stop.set(true);
        for (writer, writing) in writers {
            let (done, _) = writing.await.unwrap();
            for (node, slots) in [(2, LOW), (3, HIGH)] {
                check(writer, done, slots, &mut cluster.nodes[node].client().await).await;
            }
        }
        for (primary, replica) in [(2, 0), (3, 1)] {
            wait_for_the_replica(&cluster, primary).await;
            let mut primary = cluster.nodes[primary].client().await;
            let mut replica = cluster.nodes[replica].client().await;
            assert_eq!(replica.ask("DBSIZE").await, primary.ask("DBSIZE").await);
        }

        // Nothing is left to do for the command.
        let said = upgrade_cluster(&inventory, &["--to", SERVER_VERSION]);
        let end =
            format!("All nodes have {SERVER_VERSION}, and all replicas have a complete copy.\n");
        assert!(said.ends_with(&end), "{said}");
    });
}

/// Wait until the replica of this primary has everything.
async fn wait_for_the_replica(cluster: &Processes, primary: usize) {
    let mut client = cluster.nodes[primary].client().await;
    assert_eq!(client.ask("WAIT 1 15000").await, ":1");
}

/// From its next start on, each node has a user who may only do what is necessary for `ironcache upgrade --cluster`.
fn add_operator(cluster: &Processes) {
    let users = cluster.dir.join("users.acl");
    let rights = "+info +cluster|nodes +cluster|failover";
    let lines = format!("user default on nopass ~* &* +@all\nuser operator on >secret {rights}\n");
    std::fs::write(&users, lines).unwrap();
    for node in 0..cluster.nodes.len() {
        let config = cluster.dir.join(format!("{node}.toml"));
        let lines = std::fs::read_to_string(&config).unwrap();
        let lines = format!("aclfile = '{}'\n{lines}", users.display());
        std::fs::write(config, lines).unwrap();
    }
}

/// The file with all of these nodes for `ironcache upgrade --cluster`.
fn write_inventory(path: &Path, cluster: &Processes) {
    let mut lines = String::new();
    for (node, port) in cluster.nodes.iter().map(|node| node.port).enumerate() {
        let id = id(node);
        write!(
            lines,
            "[[node]]\nid = {id:?}\nresp_addr = \"127.0.0.1:{port}\"\nuser = \"operator\"\nauth = \"secret\"\n\
             ssh_target = \"-\"\nupgrade_source = \"-\"\n"
        )
        .unwrap();
    }
    std::fs::write(path, lines).unwrap();
}

/// Run `ironcache upgrade --cluster`. Returns what it prints ([`short`]).
fn upgrade_cluster(inventory: &Path, more: &[&str]) -> String {
    let mut command = Command::new(PROGRAM);
    command
        .args(["upgrade", "--cluster", "--inventory"])
        .arg(inventory)
        .args(more);
    let output = command.output().unwrap();
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{errors}");
    short(&String::from_utf8(output.stdout).unwrap())
}

/// `text` with the numbers of the nodes instead of their ids.
fn short(text: &str) -> String {
    let nodes = 0..5;
    nodes.fold(text.to_owned(), |text, node| {
        text.replace(&id(node), &node.to_string())
    })
}

/// Upgrade all nodes, which only means that they are started again. Returns the steps as well ([`short`]).
fn restart_all(cluster: Processes, targets: Vec<Target>) -> (Processes, Vec<String>) {
    let patience = Duration::from_secs(30);
    let limits = Limits {
        most_missing: 0,
        looks: 240,
    };
    let mut restarts = Restarts {
        servers: Servers::new(patience, Installer::Ssh),
        cluster,
        is_new: [false; 5],
    };
    let mut steps = Vec::new();
    let mut roll = Roll::new(&mut restarts, targets, "new", limits);
    roll.run(&mut |step| steps.push(short(step))).unwrap();
    (restarts.cluster, steps)
}

/// The real nodes, but the version of each is "old" until it has been started again.
struct Restarts {
    servers: Servers,
    cluster: Processes,
    is_new: [bool; 5],
}

fn number(node: &Target) -> usize {
    usize::from_str_radix(&node.id[..1], 16).unwrap()
}

impl World for &mut Restarts {
    fn look(&mut self, node: &Target) -> Result<Seen, AskError> {
        let is_new = self.is_new[number(node)];
        let mut seen = self.servers.look(node)?;
        seen.version = String::from(if is_new { "new" } else { "old" });
        Ok(seen)
    }

    fn upgrade(&mut self, node: &Target) -> Result<(), String> {
        let number = number(node);
        self.cluster.nodes[number].stop();
        self.cluster.nodes[number].start();
        self.is_new[number] = true;
        Ok(())
    }

    fn take_over(&mut self, node: &Target) -> Result<(), AskError> {
        self.servers.take_over(node)
    }

    fn now(&self) -> Monotonic {
        self.servers.now()
    }

    fn sleep(&mut self, time: Duration) {
        self.servers.sleep(time);
    }
}

/// The command number `n` of a writer: it writes one key after the other, and removes some of them right away. Others
/// get a new value again and again.
fn command(writer: char, n: usize) -> String {
    match n % 4 {
        1 => format!("SET {writer}:again:{} {n}", n / 4 % 50),
        3 => format!("DEL {writer}:{}", n - 1),
        _ => format!("SET {writer}:{n} {n}"),
    }
}

/// The keys of this writer after so many commands, with their values. `$-1` is one that it has removed.
fn written(writer: char, done: usize) -> HashMap<String, String> {
    let mut keys = HashMap::new();
    for n in 0..done {
        let command = command(writer, n);
        let mut words = command.split(' ').skip(1);
        let key = words.next().unwrap().to_owned();
        keys.insert(key, format!("${}", words.next().unwrap_or("-1")));
    }
    keys
}

/// Send the commands of this writer to a cluster with these ports, until one is done after it is time to `stop`.
/// Returns how many are done, and how long it took at most from one to the next.
///
/// If there is no answer, or the cluster is changing, the same command is sent again, to a node that may know more.
async fn write(writer: char, ports: Rc<[u16]>, stop: Rc<Cell<bool>>) -> (usize, Duration) {
    let mut clients: Vec<Option<Client>> = ports.iter().map(|_| None).collect();
    let (mut node, mut done, mut tries) = (0, 0, 0);
    let clock = SystemEnv::new();
    let (mut last, mut longest) = (clock.now(), Duration::ZERO);
    loop {
        if clients[node].is_none() {
            clients[node] = Client::connect_if_open(ports[node]).await;
        }
        let reply = match &mut clients[node] {
            Some(client) => client.ask_if_open(command(writer, done)).await,
            None => None,
        };
        let reply = reply.as_deref().unwrap_or("nothing");
        if reply == "+OK" || reply.starts_with(':') {
            (done, tries) = (done + 1, 0);
            let now = clock.now();
            longest = longest.max(now.saturating_duration_since(last));
            last = now;
            if stop.get() {
                return (done, longest);
            }
        } else if let Some(place) = reply.strip_prefix("-MOVED ") {
            let mut others = ports.iter();
            let other = others.position(|port| place.ends_with(&format!(":{port}")));
            node = other.expect("a node of this cluster");
        } else {
            if reply == "nothing" {
                clients[node] = None;
            }
            let is_changing = ["nothing", "-CLUSTERDOWN ", "-LOADING ", "-READONLY "]
                .iter()
                .any(|error| reply.starts_with(error));
            assert!(is_changing, "{}: {reply}", command(writer, done));
            node = (node + 1) % ports.len();
        }
        // This is half a minute or more.
        tries += 1;
        assert!(tries < 30_000, "{}: {reply}", command(writer, done));
        sleep(Duration::from_millis(1)).await;
    }
}

/// Check that a node with these slots has what is left after so many commands of this writer.
async fn check(writer: char, done: usize, slots: &[[u16; 2]], client: &mut Client) {
    let [first, last] = slots[0];
    let written = written(writer, done);
    let is_here = |key: &&String| (first..=last).contains(&key_slot(key.as_bytes()));
    let keys: Vec<&String> = written.keys().filter(is_here).collect();
    for keys in keys.chunks(1_000) {
        client
            .send(keys.iter().map(|key| format!("GET {key}")))
            .await;
        for &key in keys {
            assert_eq!(client.reply().await, written[key], "{key} after {done}");
        }
    }
}

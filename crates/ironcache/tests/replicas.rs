// SPDX-License-Identifier: MIT OR Apache-2.0
//! Replicas in a cluster: who copies whom, and a replica that takes the place of its primary.

mod common;

use common::cluster::{Cluster, id, view};
use common::{DEADLINE, run};
use ironcache::raft_boot::bus_port;
use ironcache_config::{Config, TlsMode};
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

#[test]
fn who_may_become_a_replica_of_whom() {
    run(async {
        // The key `a` is in the slot 15495.
        let slots: [&[[u16; 2]]; 3] = [&[[0, 15494], [15496, 16383]], &[[15495, 15495]], &[]];
        let cluster = Cluster::start(&slots, |_| ()).await;
        let mut nodes = cluster.clients().await;
        let copy = |primary| format!("CLUSTER REPLICATE {}", id(primary));

        let not_empty = "-ERR To set a master the node must be empty and without assigned slots.";
        assert_eq!(nodes[0].ask(copy(1)).await, not_empty);
        assert_eq!(nodes[1].ask(copy(1)).await, "-ERR Can't replicate myself");
        let unknown = format!("-ERR Unknown node {}", id(15));
        assert_eq!(nodes[1].ask(copy(15)).await, unknown);

        // Without its slot, but with the key that it has in there.
        nodes[1].ask_well("SET a 1").await;
        nodes[1].ask_well("CLUSTER DELSLOTS 15495").await;
        assert_eq!(nodes[1].ask(copy(0)).await, not_empty);
        nodes[1].ask_well("FLUSHALL").await;
        nodes[1].ask_well(copy(0)).await;
        let expected = "0 has 0-15494 15496-16383, 1 copies 0, 2 has nothing";
        assert_eq!(view(&mut nodes[1]).await, expected, "it knows it at once");
        nodes[1].ask_well(copy(0)).await;

        cluster.until(expected).await;
        let no_primary = "-ERR I can only replicate a master, not a replica.";
        assert_eq!(nodes[2].ask(copy(1)).await, no_primary);

        // Slots are for primaries.
        let refused = "-ERR Please use ADDSLOTS only with masters.";
        assert_eq!(nodes[1].ask("CLUSTER ADDSLOTS 15495").await, refused);
        let give = format!("CLUSTER SETSLOT 5 NODE {}", id(1));
        let refused = "-ERR Target node is not a master";
        assert_eq!(nodes[0].ask(give).await, refused);

        // Any node may be asked for another one that is to copy whoever has these slots.
        let copy = |slots| format!("CLUSTER REPLICATE {} {slots}", id(2));
        let nobodys = "-ERR These slots belong to no node";
        assert_eq!(nodes[1].ask(copy("15495")).await, nobodys);
        let reply = nodes[1].ask(copy("5 15495")).await;
        assert!(reply.starts_with("-ERR These slots do not belong to one node"));
        nodes[1].ask_well(copy("5 16383")).await;
        nodes[0].ask_well("CLUSTER ADDSLOTS 15495").await;
        let all = "0 has 0-16383, 1 copies 0, 2 copies 0";
        cluster.until(all).await;

        drop(nodes);
        cluster.stop();
    });
}

/// Two replicas copy from a node, and one of them takes its place, in a cluster with this `setting`.
fn fail_over(setting: impl Fn(&mut Config)) {
    run(async {
        let cluster = Cluster::start(&[&[[0, 16383]], &[], &[]], setting).await;
        let mut nodes = cluster.clients().await;
        for replica in [1, 2] {
            let copy = format!("CLUSTER REPLICATE {}", id(0));
            nodes[replica].ask_well(copy).await;
        }
        let nobody = "-ERR You should send CLUSTER FAILOVER to a replica";
        assert_eq!(nodes[0].ask("CLUSTER FAILOVER").await, nobody);

        nodes[0].ask_well("SET a 1").await;
        nodes[1].ask_well("READONLY").await;
        let until = async |node: &mut common::Client, command: &str, expected: &str| {
            let asking = async {
                while node.ask(command).await != expected {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            let in_time = tokio::time::timeout(DEADLINE, asking).await.is_ok();
            assert!(in_time, "{command} is not {expected}");
        };
        until(&mut nodes[1], "GET a", "$1").await;
        until(&mut nodes[1], "CLUSTER FAILOVER", "+OK").await;
        let expected = "0 copies 1, 1 has 0-16383, 2 copies 1";
        assert_eq!(view(&mut nodes[1]).await, expected, "it knows it at once");
        assert_eq!(nodes[1].ask("GET a").await, "$1");
        nodes[1].ask_well("SET a 2").await;
        cluster.until(expected).await;
        let moved = format!("-MOVED 15495 127.0.0.1:{}", cluster.ports[1]);
        assert_eq!(nodes[0].ask("SET a 3").await, moved);

        drop(nodes);
        cluster.stop();
    });
}

#[test]
fn a_replica_takes_the_place_of_its_primary() {
    fail_over(|_| ());
}

/// All nodes know the same secret.
fn with_a_secret(config: &mut Config) {
    config.cluster_secret = Some("only the nodes know this".to_owned());
}

#[test]
fn nodes_with_a_secret_talk_to_each_other() {
    fail_over(with_a_secret);
}

#[test]
fn nodes_with_a_secret_and_tls_talk_to_each_other() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("../ironcache-raft-net/tests/tls");
    fail_over(|config| {
        with_a_secret(config);
        config.cluster_tls = TlsMode::On;
        config.cluster_tls_cert_path = Some(folder.join("cert.pem"));
        config.cluster_tls_key_path = Some(folder.join("key.pem"));
        config.cluster_ca_path = Some(folder.join("cert.pem"));
    });
}

#[test]
fn nodes_with_a_secret_do_not_talk_to_anybody_else() {
    run(async {
        let cluster = Cluster::start(&[&[[0, 16383]]], with_a_secret).await;
        let port = cluster.ports[0];
        // Where the replicas connect (`repl_port`).
        let for_replicas = port.checked_add(20_000).unwrap_or_else(|| port - 20_000);
        for port in [bus_port(port), for_replicas] {
            let mut stranger = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            stranger.write_all(b"let me in").await.unwrap();
            let mut heard = Vec::new();
            let listening = stranger.read_to_end(&mut heard);
            let read = tokio::time::timeout(DEADLINE, listening).await;
            // Nobody has read all of what was sent, so it may end like this.
            if let Err(e) = read.expect("the node has to close the connection") {
                assert_eq!(e.kind(), ErrorKind::ConnectionReset);
            }
            assert_eq!(heard, b"", "port {port}");
        }
        cluster.stop();
    });
}

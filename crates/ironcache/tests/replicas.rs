// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node of a cluster copies from another one: a replica everything that its primary has, and any node the slots
//! that are about to move to it.

mod common;

use common::cluster::{Cluster, change, id, view, with_slots};
use common::made_up::{Like, Script, everything};
use common::tracking::{told, tracked};
use common::{Client, DEADLINE, Reply, run};
use ironcache::raft_boot::bus_port;
use ironcache_config::{Config, TlsMode};
use ironcache_protocol::key_slot;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::iter::zip;
use std::ops::Range;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::task::{JoinHandle, spawn_local};
use tokio::time::{sleep, timeout};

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
        change(&mut nodes[1], "CLUSTER DELSLOTS 15495").await;
        assert_eq!(nodes[1].ask(copy(0)).await, not_empty);
        nodes[1].ask_well("FLUSHALL").await;
        change(&mut nodes[1], copy(0)).await;
        let expected = "0 has 0-15494 15496-16383, 1 copies 0, 2 has nothing";
        assert_eq!(view(&mut nodes[1]).await, expected, "it knows it at once");
        change(&mut nodes[1], copy(0)).await;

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
        change(&mut nodes[1], copy("5 16383")).await;
        change(&mut nodes[0], "CLUSTER ADDSLOTS 15495").await;
        let all = "0 has 0-16383, 1 copies 0, 2 copies 0";
        cluster.until(all).await;

        drop(nodes);
        cluster.stop();
    });
}

#[test]
fn nobody_gets_the_slots_of_another_node_by_adding_them() {
    run(async {
        let cluster = Cluster::start(&[&[[0, 16383]], &[]], |_| ()).await;
        let mut nodes = cluster.clients().await;
        change(&mut nodes[0], "CLUSTER DELSLOTSRANGE 100 16383").await;
        cluster.until("0 has 0-99, 1 has nothing").await;

        for (command, why) in [
            ("ADDSLOTS 200 5", "Slot 5 is already busy"),
            ("ADDSLOTSRANGE 99 110", "Slot 99 is already busy"),
            ("ADDSLOTS 200 200", "Slot 200 specified multiple times"),
        ] {
            let refusal = nodes[1].ask(format!("CLUSTER {command}")).await;
            assert_eq!(refusal, format!("-ERR {why}"));
        }
        // Somebody may send it twice.
        for _ in 0..2 {
            change(&mut nodes[1], "CLUSTER ADDSLOTSRANGE 100 110").await;
        }
        cluster.until("0 has 0-99, 1 has 100-110").await;

        // Both want the same one at the same time.
        let [first, second] = &mut nodes[..] else {
            unreachable!();
        };
        let mut has: [Vec<u16>; 2] = [(0..100).collect(), (100..111).collect()];
        for slot in 200..230 {
            let command = format!("CLUSTER ADDSLOTS {slot}");
            let replies = tokio::join!(first.ask(&command), second.ask(&command));
            let (winner, refusal) = match (&*replies.0, &*replies.1) {
                ("+OK", refusal) => (0, refusal),
                (refusal, "+OK") => (1, refusal),
                _ => panic!("{replies:?}"),
            };
            assert_eq!(refusal, format!("-ERR Slot {slot} is already busy"));
            has[winner].push(slot);
        }
        let [first, second] = has.map(|slots| {
            let mut runs: Vec<[u16; 2]> = Vec::new();
            for slot in slots {
                match runs.last_mut() {
                    Some([_, last]) if *last + 1 == slot => *last = slot,
                    _ => runs.push([slot, slot]),
                }
            }
            runs
        });
        let expected = [with_slots(0, &first), with_slots(1, &second)];
        cluster.until(&expected.join(", ")).await;

        // One of them gives a slot away, and the other one gets it at once.
        for _ in 0..20 {
            for (from, to) in [(0, 1), (1, 0)] {
                change(&mut nodes[from], "CLUSTER DELSLOTS 5").await;
                change(&mut nodes[to], "CLUSTER ADDSLOTS 5").await;
            }
        }

        for (node, how) in [
            (0, "NODE"),
            (0, "MIGRATING"),
            (1, "MIGRATING"),
            (1, "IMPORTING"),
        ] {
            let command = format!("CLUSTER SETSLOT 5 {how} {}", id(15));
            let unknown = format!("-ERR Unknown node {}", id(15));
            assert_eq!(nodes[node].ask(command).await, unknown);
        }
        drop(nodes);
        cluster.stop();
    });
}

#[test]
fn every_node_gives_clients_the_same_addresses() {
    run(async {
        // This is not the address on which the nodes listen.
        let by_name = |config: &mut Config| {
            for node in &mut config.cluster_topology.as_mut().unwrap().nodes {
                node.host = "localhost".to_owned();
            }
        };
        let cluster = Cluster::start(&[&[[0, 8191]], &[[8192, 16383]], &[]], by_name).await;
        let mut nodes = cluster.clients().await;
        change(&mut nodes[2], format!("CLUSTER REPLICATE {}", id(0))).await;
        cluster
            .until("0 has 0-8191, 1 has 8192-16383, 2 copies 0")
            .await;
        let [first, second, replica] =
            [0, 1, 2].map(|node| format!("[$localhost :{} ${}]", cluster.ports[node], id(node)));
        let expected = format!("[[:0 :8191 {first} {replica}] [:8192 :16383 {second}]]");
        for node in &mut nodes {
            assert_eq!(node.ask("CLUSTER SLOTS").await, expected);
        }

        drop(nodes);
        cluster.stop();
    });
}

/// With a router in between, the others reach a node at an address that its machine does not have itself.
#[test]
fn a_node_listens_on_its_own_machine_wherever_the_others_find_it() {
    const ELSEWHERE: &str = "192.0.2.1";
    run(async {
        let from_outside = |config: &mut Config| {
            let me = config.cluster_announce_id.clone().unwrap();
            let nodes = &mut config.cluster_topology.as_mut().unwrap().nodes;
            let me = nodes.iter_mut().find(|node| node.id == me).unwrap();
            me.host = ELSEWHERE.to_owned();
        };
        let cluster = Cluster::start(&[&[[0, 8191]], &[[8192, 16383]]], from_outside).await;
        let mut nodes = cluster.clients().await;
        for (node, client) in nodes.iter_mut().enumerate() {
            let slots = client.ask("CLUSTER SLOTS").await;
            let me = format!("[${ELSEWHERE} :{} ${}]", cluster.ports[node], id(node));
            assert!(slots.contains(&me), "{slots}");
        }

        drop(nodes);
        cluster.stop();
    });
}

/// Send this again and again until the reply is the right one.
async fn until(client: &mut Client, command: &str, expected: &str) {
    let mut reply = String::new();
    let asking = async {
        while reply != expected {
            sleep(Duration::from_millis(1)).await;
            reply = client.ask(command).await;
        }
    };
    let in_time = timeout(DEADLINE, asking).await.is_ok();
    assert!(in_time, "{command} is not {expected}, but {reply}");
}

/// Let this replica take the place of its primary as soon as it can.
async fn take_over(replica: &mut Client) {
    let mut reply = String::new();
    let mut is_uncertain = false;
    let asking = async {
        loop {
            reply = replica.ask("CLUSTER FAILOVER").await;
            // It may have worked although the cluster has lost its leader at that moment.
            let is_primary = is_uncertain && reply.ends_with("to a replica");
            if reply == "+OK" || is_primary {
                break;
            }
            is_uncertain |= reply.starts_with("-CLUSTERDOWN");
            sleep(Duration::from_millis(20)).await;
        }
    };
    let in_time = timeout(DEADLINE, asking).await.is_ok();
    assert!(in_time, "it cannot take over: {reply}");
}

/// Two replicas copy from a node, and one of them takes its place, in a cluster with this `setting`.
fn fail_over(setting: impl Fn(&mut Config)) {
    run(async {
        let cluster = Cluster::start(&[&[[0, 16383]], &[], &[]], setting).await;
        let mut nodes = cluster.clients().await;
        for replica in [1, 2] {
            let copy = format!("CLUSTER REPLICATE {}", id(0));
            change(&mut nodes[replica], copy).await;
        }
        let nobody = "-ERR You should send CLUSTER FAILOVER to a replica";
        assert_eq!(nodes[0].ask("CLUSTER FAILOVER").await, nobody);

        nodes[0].ask_well("SET a 1").await;
        nodes[1].ask_well("READONLY").await;
        until(&mut nodes[1], "GET a", "$1").await;

        // These clients are in the middle of something when node 0 becomes a replica.
        let mut waiting = Client::connect(cluster.ports[0]).await;
        waiting.send(["BLPOP b 0"]).await;
        nodes[0].until_waiting(1).await;
        let mut queueing = Client::connect(cluster.ports[0]).await;
        for command in ["MULTI", "SET a 3"] {
            queueing.ask_well(command).await;
        }
        let mut emptying = Client::connect(cluster.ports[0]).await;
        for command in ["MULTI", "FLUSHALL"] {
            emptying.ask_well(command).await;
        }
        let mut copying = tracked(cluster.ports[0], "").await;
        assert_eq!(told(&mut copying, "GET a").await, "");

        take_over(&mut nodes[1]).await;
        let expected = "0 copies 1, 1 has 0-16383, 2 copies 1";
        assert_eq!(view(&mut nodes[1]).await, expected, "it knows it at once");
        assert_eq!(nodes[1].ask("GET a").await, "$1");
        nodes[1].ask_well("SET a 2").await;
        let forgets = told(&mut copying, "").await;
        assert_eq!(forgets, "*", "it may have a copy of anything");
        cluster.until(expected).await;
        let moved = |slot| format!("-MOVED {slot} 127.0.0.1:{}", cluster.ports[1]);
        assert_eq!(nodes[0].ask("SET a 3").await, moved(15495));
        assert_eq!(waiting.reply().await, moved(3300));
        assert_eq!(queueing.ask("EXEC").await, moved(15495));
        let discarded = "-EXECABORT Transaction discarded because of: READONLY You can't write against a read only replica.";
        assert_eq!(emptying.ask("EXEC").await, discarded);

        // What clients publish goes from node to node in the same way.
        let mut listener = Client::connect(cluster.ports[2]).await;
        listener.ask_well("SUBSCRIBE news").await;
        assert_eq!(nodes[0].ask("PUBLISH news hello").await, ":0");
        assert_eq!(listener.reply().await, "[$message $news $hello]");

        drop((nodes, waiting, queueing, emptying, copying, listener));
        cluster.stop();
    });
}

#[test]
fn a_replica_takes_the_place_of_its_primary() {
    fail_over(|_| ());
}

/// Write numbers that go up to `key` until it is time to `stop`, so many at once, wherever the key is. `sure` is the last
/// one that somebody has confirmed.
async fn write_on(
    ports: Vec<u16>,
    key: String,
    depth: u64,
    sure: Rc<Cell<u64>>,
    stop: Rc<Cell<bool>>,
) {
    let (mut port, mut next) = (ports[0], 1);
    loop {
        // In the end it only looks once more.
        let is_over = stop.get();
        let mut client = Client::connect(port).await;
        let found = client.ask(format!("GET {key}")).await;
        let mut moved = found.starts_with("-MOVED ").then_some(found.clone());
        if moved.is_none() && found != "-CLUSTERDOWN The cluster is down" {
            // Whatever was confirmed is there, and nothing else.
            let expected = match sure.get() {
                0 => "$-1".to_owned(),
                sure => format!("${sure}"),
            };
            assert_eq!(found, expected, "{key} at {port}");
            if is_over {
                return;
            }
        }
        while moved.is_none() && !stop.get() {
            let numbers = next..next + depth;
            next = numbers.end;
            let writes = numbers.clone().map(|number| format!("SET {key} {number}"));
            client.send(writes).await;
            for number in numbers {
                match client.reply().await.as_str() {
                    "+OK" => sure.set(number),
                    // The nodes may need longer than usual until they agree.
                    "-CLUSTERDOWN The cluster is down" => sleep(Duration::from_millis(1)).await,
                    reply => {
                        assert!(reply.starts_with("-MOVED "), "{reply}");
                        moved = Some(reply.to_owned());
                    }
                }
            }
        }
        if let Some(moved) = moved {
            let (_, to) = moved.rsplit_once(':').unwrap();
            port = to.parse().unwrap();
            assert!(ports.contains(&port), "{moved}");
        }
    }
}

/// Clients that write all the time, each to a key of its own ([`write_on`]).
struct Writers {
    /// For each key the last number that somebody has confirmed.
    sure: Vec<Rc<Cell<u64>>>,
    stop: Rc<Cell<bool>>,
    writing: Vec<JoinHandle<()>>,
}

impl Writers {
    fn start(ports: &[u16], keys: impl IntoIterator<Item = String>) -> Self {
        let stop = Rc::new(Cell::new(false));
        let mut writers = Writers {
            sure: Vec::new(),
            stop: Rc::clone(&stop),
            writing: Vec::new(),
        };
        for (client, key) in keys.into_iter().enumerate() {
            let sure = Rc::new(Cell::new(0));
            writers.sure.push(Rc::clone(&sure));
            let (ports, depth) = (ports.to_vec(), [1, 10][client % 2]);
            let writing = write_on(ports, key, depth, sure, Rc::clone(&stop));
            writers.writing.push(spawn_local(writing));
        }
        writers
    }

    /// Wait until each of them has written something since this was called.
    async fn go_on(&self) {
        for sure in &self.sure {
            let before = sure.get();
            let goes_on = async {
                while sure.get() == before {
                    sleep(Duration::from_millis(1)).await;
                }
            };
            let in_time = timeout(DEADLINE, goes_on).await.is_ok();
            assert!(in_time, "somebody can not write any more");
        }
    }

    /// The last thing that each of them does is to see whether everything is there.
    async fn end(self) {
        self.go_on().await;
        self.stop.set(true);
        for writing in self.writing {
            writing.await.unwrap();
        }
    }
}

/// `CLUSTER FAILOVER` while clients write all the time. They have to wait for a moment, and then they go where the keys are.
/// Everything that they have written is there.
#[test]
fn nothing_is_lost_when_a_replica_takes_the_place_of_its_primary() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 3, 1])).await;
        let mut nodes = cluster.clients().await;
        for replica in [1, 2] {
            change(&mut nodes[replica], format!("CLUSTER REPLICATE {}", id(0))).await;
        }
        let keys = ["a", "b", "c", "d", "e", "f"].map(str::to_owned);
        let writers = Writers::start(&cluster.ports, keys);
        writers.go_on().await;
        for primary in [1, 0, 2, 1, 2, 0] {
            take_over(&mut nodes[primary]).await;
            writers.go_on().await;
        }
        writers.end().await;

        drop(nodes);
        cluster.stop();
    });
}

/// Once another node had the place of a primary, nobody can say any more whether replicas have what a client has written.
#[test]
fn nobody_waits_for_the_replicas_of_a_primary_that_is_none_any_more() {
    const OVER: &str = "-UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)";
    run(async {
        let cluster = Cluster::start(&[&[[0, 16383]], &[]], |_| ()).await;
        let mut nodes = cluster.clients().await;
        change(&mut nodes[1], format!("CLUSTER REPLICATE {}", id(0))).await;
        cluster.until("0 has 0-16383, 1 copies 0").await;
        let mut waiting = Client::connect(cluster.ports[0]).await;
        let mut other = Client::connect(cluster.ports[0]).await;
        waiting.ask_well("SET a 1").await;
        other.send(["CLIENT REPLY SKIP", "SET a 2"]).await;
        for client in [&mut waiting, &mut other] {
            assert_eq!(client.ask("WAIT 1 0").await, ":1");
        }

        // There are not so many, and it wants to wait for ever.
        waiting.send(["WAIT 2 0"]).await;
        nodes[0].until_waiting(1).await;
        take_over(&mut nodes[1]).await;
        assert_eq!(waiting.reply().await, OVER);
        cluster.until("0 copies 1, 1 has 0-16383").await;
        let nobody = "-ERR WAIT cannot be used with replica instances.";
        assert_eq!(waiting.ask("WAIT 1 0").await, nobody);

        take_over(&mut nodes[0]).await;
        cluster.until("0 has 0-16383, 1 copies 0").await;
        // This one has written nothing.
        assert_eq!(nodes[0].ask("WAIT 1 0").await, ":1");
        assert_eq!(other.ask("WAIT 1 0").await, OVER);
        other.ask_well("SET a 3").await;
        assert_eq!(other.ask("WAIT 1 0").await, ":1");

        drop((nodes, waiting, other));
        cluster.stop();
    });
}

/// Commands about one key each. In a cluster, several keys have to be in the same slot.
const FORMS: &[&str] = &[
    "RPUSH {list} {element} {element} {element}",
    "LPUSH {list} {element} {word}",
    "[LPOP|RPOP] {list}",
    "LTRIM {list} 0 20",
    "SADD {set} {element} {element} {element}",
    "[SPOP {set}|SREM {set} {element}]",
    "ZADD {zset} {score} {element} {score} {word}",
    "[ZPOPMIN {zset}|ZREM {zset} {element}]",
    "SET {string} [{element}|{word}][| EX 5000]",
    "APPEND {string} {word}",
    "INCRBY {string} {element}",
    "PFADD {hll} {element} {element} {word}",
    "HSET {hash} field {element} {word} {element}",
    "HDEL {hash} field",
    "[EXPIRE {any} 3000|PERSIST {any}|DEL {any}]",
    "SELECT [0|1]",
];

/// Write to the node at `port` until it is time to `stop`, and at least for so many `rounds`. Whatever is written, the
/// two keys `{pair}:1` and `{pair}:2` in the database 0 have the same value: a number, which goes up.
async fn write(port: u16, rounds: Range<usize>, stop: Rc<Cell<bool>>) {
    let mut client = Client::connect(port).await;
    let mut script = Script::new(rounds.start as u64, Like::OneShard);
    for n in rounds.start.. {
        if n >= rounds.end && stop.get() {
            return;
        }
        let mut commands: Vec<String> = (0..10).map(|_| script.command(FORMS)).collect();
        // These are on several shards.
        commands.push("MULTI".to_owned());
        commands.extend((0..4).map(|_| script.command(FORMS)));
        for command in ["EXEC", "SELECT 0", "MULTI"] {
            commands.push(command.to_owned());
        }
        if n == rounds.start + 100 {
            commands.push("FLUSHALL".to_owned());
        }
        commands.extend((1..3).map(|key| format!("SET {{pair}}:{key} {n}")));
        commands.push("EXEC".to_owned());
        client.send(&commands).await;
        for command in commands {
            let reply = client.reply().await;
            let is_elsewhere = ["-MOVED", "-CROSSSLOT", "-CLUSTERDOWN", "-EXECABORT"]
                .iter()
                .any(|error| reply.starts_with(error));
            assert!(!is_elsewhere, "{command}: {reply}");
        }
    }
}

/// Look at the pair of [`write`] in the node at `port` until it is time to `stop`. Returns its last value.
async fn read(port: u16, stop: Rc<Cell<bool>>) -> Option<usize> {
    let mut client = Client::connect(port).await;
    client.ask_well("READONLY").await;
    let mut latest = None;
    while !stop.get() {
        sleep(Duration::from_millis(1)).await;
        let reply = client.ask("MGET {pair}:1 {pair}:2").await;
        // A replica that does not have everything yet sends its clients to the primary. A primary that does not hear from
        // the others for a moment does not know whether it still is one.
        if reply.starts_with("-MOVED ") || reply == "-CLUSTERDOWN The cluster is down" {
            continue;
        }
        let values = reply.trim_matches(['[', ']']).split_once(' ');
        let (one, other) = values.expect("two values");
        assert_eq!(one, other, "half of a transaction");
        // What removes the pair writes it again, too. So when it is there, it stays.
        let value = one[1..].parse().ok();
        assert!(value >= latest, "{value:?} after {latest:?}");
        latest = value;
    }
    latest
}

/// For [`Cluster::start`]: so many shards has each node.
fn with_shards(shards: &[usize]) -> impl Fn(&mut Config) {
    move |config| {
        let id = config.cluster_announce_id.as_ref().unwrap();
        config.shards = shards[usize::from_str_radix(&id[..1], 16).unwrap()];
    }
}

#[test]
fn replicas_have_what_their_primary_has() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 3, 4])).await;
        let mut nodes = cluster.clients().await;
        for node in &mut nodes {
            node.ask_well("READONLY").await;
        }
        // More than fits into one message.
        for n in 5..12 {
            let large = "x".repeat(100_000);
            nodes[0].ask_well(format!("SET string:{n} {large}")).await;
        }

        let is_over = Rc::new(Cell::new(false));
        let ports = cluster.ports.iter();
        let readers = ports.map(|&port| spawn_local(read(port, Rc::clone(&is_over))));
        let readers: Vec<_> = readers.collect();
        // Every node is the primary once.
        for primary in 0..3 {
            if primary > 0 {
                take_over(&mut nodes[primary]).await;
                let view = [0, 1, 2].map(|node| {
                    if node == primary {
                        format!("{node} has 0-16383")
                    } else {
                        format!("{node} copies {primary}")
                    }
                });
                cluster.until(&view.join(", ")).await;
            }
            let stop = Rc::new(Cell::new(false));
            let first = primary * 1_000_000;
            let writing = write(cluster.ports[primary], first..first + 300, Rc::clone(&stop));
            let writing = spawn_local(writing);
            if primary == 0 {
                for replica in [1, 2] {
                    let copy = format!("CLUSTER REPLICATE {}", id(0));
                    change(&mut nodes[replica], copy).await;
                    let wait = format!("WAIT {replica} 15000");
                    assert_eq!(nodes[0].ask(wait).await, format!(":{replica}"));
                }
            }
            stop.set(true);
            writing.await.unwrap();

            assert_eq!(nodes[primary].ask("WAIT 2 15000").await, ":2");
            let expected = everything(&mut nodes[primary], Like::OneShard).await;
            assert!(expected.len() > 30, "{expected:?}");
            for node in &mut nodes {
                assert_eq!(everything(node, Like::OneShard).await, expected);
            }
            // A key whose time is up goes from all of them.
            let size = nodes[primary].ask("DBSIZE").await;
            nodes[primary].ask_well("SET soon 1 PX 100").await;
            assert_eq!(nodes[primary].ask("WAIT 2 15000").await, ":2");
            for node in &mut nodes {
                until(node, "DBSIZE", &size).await;
            }
        }
        is_over.set(true);
        for reader in readers {
            assert!(reader.await.unwrap().is_some());
        }

        drop(nodes);
        cluster.stop();
    });
}

/// Commands about collections of which only what has changed is passed on, because they are large. `{name}` is one of 144.
const FORMS_FOR_LARGE: &[&str] = &[
    "HSET hash:[0|1] {name} {word} {name} {word} {name} {word}",
    "HSET hash:[0|1] {name} {word}",
    "HINCRBY hash:[0|1] number-{element} {element}",
    "HDEL hash:[0|1] {name} {name}",
    "HPEXPIRE hash:[0|1] [1|20|1000000] FIELDS 1 {name}",
    "HPERSIST hash:[0|1] FIELDS 1 {name}",
    "HMGET hash:[0|1] {name} {name}",
    "SADD set:[0|1] {name} {name} {name} {name}",
    "SREM set:[0|1] {name}",
    "SPOP set:[0|1] [1|2]",
    "ZADD zset:[0|1] {score} {name} {score} {name} {score} {name}",
    "ZINCRBY zset:[0|1] {element} {name}",
    "ZREM zset:[0|1] {name}",
    "[ZPOPMIN|ZPOPMAX] zset:[0|1]",
    "ZREMRANGEBYRANK zset:[0|1] 5 6",
    "[LPUSH|RPUSH] list:[0|1] {name} {name} {name} {name} {name}",
    "[LPOP|RPOP] list:[0|1] [1|2|3]",
    "LMOVE list:0 list:0 [LEFT|RIGHT] [LEFT|RIGHT]",
    "BLMOVE list:1 list:1 [LEFT|RIGHT] [LEFT|RIGHT] 1",
    "RPOPLPUSH list:1 list:1",
    "LSET list:[0|1] [0|-1|7|-9] {name}",
    "LINSERT list:[0|1] [BEFORE|AFTER] {name} {word}",
    "LREM list:[0|1] [-1|0|2] {name}",
    "LTRIM list:[0|1] [0|1|2] [-1|-2|-3]",
    "EXPIRE [hash|set|zset|list]:[0|1] 3000",
    "PERSIST [hash|set|zset|list]:[0|1]",
];

/// What is at the keys of [`FORMS_FOR_LARGE`], with the form of each and all deadlines. Only the order of a list matters.
async fn large_collections(node: &mut Client) -> Vec<String> {
    let keys = ["hash", "set", "zset", "list"].map(|kind| [0, 1].map(|n| (kind, n)));
    let mut found = Vec::new();
    for (kind, n) in keys.into_iter().flatten() {
        let key = format!("{kind}:{n}");
        let (all, words) = match kind {
            "hash" => (format!("HGETALL {key}"), 2),
            "set" => (format!("SMEMBERS {key}"), 1),
            "zset" => (format!("ZRANGE {key} 0 -1 WITHSCORES"), 2),
            _ => (format!("LRANGE {key} 0 -1"), 1),
        };
        let all = list(node, all).await;
        let elements = all.chunks(words).map(|element| element.join(" "));
        let mut elements: Vec<String> = elements.collect();
        if kind == "hash" {
            let names: Vec<&str> = all.iter().step_by(2).map(|name| &name[1..]).collect();
            let deadlines = format!("{key} FIELDS {} {}", names.len(), names.join(" "));
            let deadlines = list(node, format!("HPEXPIRETIME {deadlines}")).await;
            for (element, deadline) in zip(&mut elements, deadlines) {
                element.push_str(&deadline);
            }
        }
        if kind != "list" {
            elements.sort_unstable();
        }
        for about in ["OBJECT ENCODING", "PEXPIRETIME"] {
            elements.push(node.ask(format!("{about} {key}")).await);
        }
        found.extend(elements.iter().map(|element| format!("{key} {element}")));
    }
    found
}

/// The reply to this, which has to be a list.
async fn list(node: &mut Client, command: String) -> Vec<String> {
    node.send([command]).await;
    match node.value().await {
        Reply::Array(items) => items.iter().map(Reply::to_string).collect(),
        one @ Reply::One(_) => panic!("{one} is no list"),
    }
}

/// Every node is the primary once.
#[test]
fn large_collections_are_the_same_at_all_nodes() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 2, 3])).await;
        let mut nodes = cluster.clients().await;
        for node in &mut nodes {
            node.ask_well("READONLY").await;
        }
        for replica in [1, 2] {
            let copy = format!("CLUSTER REPLICATE {}", id(0));
            change(&mut nodes[replica], copy).await;
        }
        let names = (0..144).map(|n| format!("one-of-the-names-{}-{}", n / 12, n % 12));
        for name in names {
            for key in [0, 1] {
                nodes[0].ask(format!("HSET hash:{key} {name} {key}")).await;
                nodes[0].ask(format!("SADD set:{key} {name}")).await;
                nodes[0].ask(format!("ZADD zset:{key} {key} {name}")).await;
                nodes[0].ask(format!("RPUSH list:{key} {name}")).await;
            }
        }
        let name = "one-of-the-names-{element}-{element}";
        let forms = FORMS_FOR_LARGE.iter();
        let forms: Vec<String> = forms.map(|form| form.replace("{name}", name)).collect();
        let forms: Vec<&str> = forms.iter().map(String::as_str).collect();
        let mut script = Script::new(1, Like::OneShard);
        for primary in 0..3 {
            if primary > 0 {
                take_over(&mut nodes[primary]).await;
            }
            for _ in 0..6 {
                for _ in 0..20 {
                    let commands = (0..20).map(|_| script.command(&forms));
                    let commands: Vec<String> = commands.collect();
                    nodes[primary].send(&commands).await;
                    for command in commands {
                        let reply = nodes[primary].reply().await;
                        assert!(!reply.starts_with('-'), "{command}: {reply}");
                    }
                }
                // By then, the fields that had only a moment are gone everywhere.
                sleep(Duration::from_millis(30)).await;
                assert_eq!(nodes[primary].ask("WAIT 2 15000").await, ":2");
                let expected = large_collections(&mut nodes[primary]).await;
                assert!(expected.len() > 300, "{expected:?}");
                for node in &mut nodes {
                    assert_eq!(large_collections(node).await, expected);
                }
            }
        }

        drop(nodes);
        cluster.stop();
    });
}

const LOADING: &str = "-LOADING server is loading the dataset in memory";

/// All keys that a client gets from this node, step by step. `None`: once the node has said that it does not have all.
async fn scan(client: &mut Client) -> Option<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    let mut cursor = "0".to_owned();
    loop {
        client.send([format!("SCAN {cursor} COUNT 100")]).await;
        let step = client.value().await;
        if step == Reply::One(LOADING.to_owned()) {
            return None;
        }
        let Reply::Array(parts) = &step else {
            panic!("{step}");
        };
        let [Reply::One(next), Reply::Array(keys)] = &parts[..] else {
            panic!("{step}");
        };
        found.extend(keys.iter().map(|key| key.to_string()[1..].to_owned()));
        next[1..].clone_into(&mut cursor);
        if cursor == "0" {
            return Some(found);
        }
    }
}

/// A replica gets another primary, so it removes all of its keys, and copies that one. Meanwhile, somebody asks it for its
/// keys again and again.
#[test]
fn nobody_takes_a_part_of_the_keys_for_all_of_them() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 8191]], &[[8192, 16383]], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 1, 2])).await;
        let mut nodes = cluster.clients().await;
        let mut parts = [BTreeSet::new(), BTreeSet::new()];
        for key in (0..10_000).map(|n| format!("key:{n}")) {
            let part = usize::from(key_slot(key.as_bytes()) / 8192);
            parts[part].insert(key);
        }
        assert_ne!(parts[0].len(), parts[1].len());
        let value = "x".repeat(200);
        for (node, keys) in zip(&mut nodes, &parts) {
            let writes = keys.iter().map(|key| format!("SET {key} {value}"));
            node.send(writes).await;
            for _ in keys {
                assert_eq!(node.reply().await, "+OK");
            }
        }
        change(&mut nodes[2], format!("CLUSTER REPLICATE {}", id(0))).await;
        assert_eq!(nodes[0].ask("WAIT 1 15000").await, ":1");
        change(&mut nodes[2], format!("CLUSTER REPLICATE {}", id(1))).await;

        let client = &mut nodes[2];
        // Whose keys it has. `None`: it says that it does not have all of them.
        let has = async |client: &mut Client| {
            let size = client.ask("DBSIZE").await;
            let part = parts
                .iter()
                .position(|keys| size == format!(":{}", keys.len()));
            assert!(part.is_some() || size == LOADING, "{size}");
            part
        };
        let (mut refused, mut part) = (0, None);
        let looking = async {
            while part != Some(1) {
                let before = has(client).await;
                let found = scan(client).await;
                refused += usize::from(found.is_none());
                // If it has changed in the meantime, these can be keys of both.
                let is_one = has(client).await == before;
                part = before.filter(|_| is_one && found.is_some());
                if let (Some(part), Some(found)) = (part, found) {
                    assert!(found == parts[part], "{} of the part {part}", found.len());
                }
            }
        };
        let in_time = timeout(DEADLINE, looking).await.is_ok();
        assert!(in_time && refused > 0, "refused {refused} times");

        drop(nodes);
        cluster.stop();
    });
}

/// Clients only read a hash, and its fields go one after the other. A replica always says the same as its primary, although
/// that one does not send anything because of that. Both remove the fields, and it goes on with the hash when it has the place
/// of the primary.
#[test]
fn the_fields_of_a_hash_go_at_a_replica_as_well() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 2, 1])).await;
        let mut nodes = cluster.clients().await;
        change(&mut nodes[1], format!("CLUSTER REPLICATE {}", id(0))).await;
        let [primary, replica, _] = &mut nodes[..] else {
            panic!("three nodes");
        };
        replica.ask_well("READONLY").await;
        assert_eq!(primary.ask("HSET h stays 1").await, ":1");
        for n in 1..=300 {
            assert_eq!(primary.ask(format!("HSET h f{n} {n}")).await, ":1");
        }
        for n in 1..=300 {
            let life = 1000 + 5 * n;
            let expires = primary
                .ask(format!("HPEXPIRE h {life} FIELDS 1 f{n}"))
                .await;
            assert_eq!(expires, "[:1]");
        }
        // Nobody asks for this one.
        assert_eq!(primary.ask("HSET other a 1 b 2").await, ":2");
        let expires = primary.ask("HPEXPIRE other 1500 FIELDS 2 a b").await;
        assert_eq!(expires, "[:1 :1]");
        assert_eq!(primary.ask("WAIT 1 15000").await, ":1");
        let changes = primary.figure("replication", "master_repl_offset").await;
        let number = |reply: String| reply[1..].parse::<usize>().unwrap();
        loop {
            let before = number(primary.ask("HLEN h").await);
            let here = number(replica.ask("HLEN h").await);
            let after = number(primary.ask("HLEN h").await);
            assert!(
                (after..=before).contains(&here),
                "{here}, not {after} to {before}"
            );
            if after == 1 {
                break;
            }
        }
        let changes_then = primary.figure("replication", "master_repl_offset").await;
        assert_eq!(changes_then, changes);
        for node in [&mut *primary, &mut *replica] {
            until(node, "DBSIZE", ":1").await;
            assert_eq!(node.ask("HGETALL h").await, "[$stays $1]");
        }
        // It does not only hide them: not a single field with a deadline is left.
        until(replica, "OBJECT ENCODING h", "$listpack").await;
        take_over(replica).await;
        assert_eq!(replica.ask("HINCRBY h f1 1").await, ":1");
        assert_eq!(replica.ask("HLEN h").await, ":2");

        drop(nodes);
        cluster.stop();
    });
}

/// These slots, and for each of them a tag that belongs to it.
fn with_tags(slots: Range<u16>) -> Vec<(u16, String)> {
    let with_tag = slots.map(|slot| {
        let mut tags = (0..).map(|n: u32| n.to_string());
        let tag = tags.find(|tag| key_slot(tag.as_bytes()) == slot);
        (slot, tag.unwrap())
    });
    with_tag.collect()
}

/// The commands that read these keys.
fn gets(keys: &[String]) -> String {
    let commands = keys.iter().map(|key| format!("GET {key}"));
    commands.collect::<Vec<_>>().join("; ")
}

/// The clients have to wait for a moment, and then they go where the keys are. Everything that they have written is there.
#[test]
fn slots_move_with_all_their_keys() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 3, 1])).await;
        let mut nodes = cluster.clients().await;
        // Ten keys in each of these slots. In the first two nodes they are on all shards.
        let slots = with_tags(100..112);
        for (_, tag) in &slots {
            for n in 0..10 {
                nodes[0].ask_well(format!("SET {{{tag}}}:{n} old")).await;
            }
        }
        let keys = slots.iter().map(|(_, tag)| format!("{{{tag}}}:new"));
        let writers = Writers::start(&cluster.ports, keys);
        writers.go_on().await;

        // These clients are in the middle of something when the slots go.
        let (first, tag) = &slots[0];
        let mut waiting = Client::connect(cluster.ports[0]).await;
        waiting.send([format!("BLPOP {{{tag}}}:list 0")]).await;
        nodes[0].until_waiting(1).await;
        let queue = format!("SET {{{tag}}}:1 new");
        let mut queueing = Client::connect(cluster.ports[0]).await;
        for command in ["MULTI", &queue] {
            queueing.ask_well(command).await;
        }
        // The key `a` has another slot, which stays.
        let watch = format!("WATCH {{{tag}}}:1");
        let mut watching = Client::connect(cluster.ports[0]).await;
        for command in [&watch, "MULTI", "SET a 1"] {
            watching.ask_well(command).await;
        }
        // And this one has a copy of something in each of them.
        let copied = slots.iter().map(|(_, tag)| format!("{{{tag}}}:2"));
        let copied: Vec<_> = copied.collect();
        let mut copying = tracked(cluster.ports[0], "").await;
        assert_eq!(told(&mut copying, &gets(&copied)).await, "");

        // Everybody may be told where a slot goes, and the node that gets it may be told where it comes from. Whoever
        // knows Redis tells both.
        let to = format!("MIGRATING {}", id(1));
        let from = format!("IMPORTING {}", id(0));
        for (slot, _) in &slots {
            let told: &[(usize, &String)] = match slot % 4 {
                0 => &[(0, &to)],
                1 => &[(2, &to)],
                2 => &[(1, &from)],
                _ => &[(1, &to), (2, &to)],
            };
            for (node, what) in told {
                change(&mut nodes[*node], format!("CLUSTER SETSLOT {slot} {what}")).await;
            }
        }
        let mut forgotten = String::new();
        for key in &copied {
            until(&mut nodes[1], &format!("SET {key} old"), "+OK").await;
            // As soon as anybody can change it there, it has been forgotten here.
            let forgets = told(&mut copying, "").await;
            forgotten = format!("{forgotten} {forgets}");
            let is_forgotten = forgotten.split(' ').any(|forgotten| forgotten == key);
            assert!(is_forgotten, "{key}: {forgotten}");
        }
        cluster
            .until("0 has 0-99 112-16383, 1 has 100-111, 2 has nothing")
            .await;
        let moved = |slot, node: usize| format!("-MOVED {slot} 127.0.0.1:{}", cluster.ports[node]);
        assert_eq!(waiting.reply().await, moved(first, 1));
        assert_eq!(queueing.ask("EXEC").await, moved(first, 1));
        // Nobody tells this node any more what happens to the key that the client watches.
        assert_eq!(watching.ask("EXEC").await, "*-1");
        assert_eq!(nodes[0].ask("GET a").await, "$-1");
        writers.go_on().await;
        // Whoever goes to another one is sent back, whatever they say.
        let get = format!("GET {{{tag}}}:1");
        for node in [0, 2] {
            nodes[node].ask_well("ASKING").await;
            assert_eq!(nodes[node].ask(&get).await, moved(first, 1));
        }

        // Whoever says at once whose they are only hears of it when they are there.
        let (some, rest) = slots.split_at(3);
        for (slot, tag) in some {
            let bring = format!("CLUSTER SETSLOT {slot} NODE {}", id(2));
            change(&mut nodes[0], bring).await;
            let get = format!("GET {{{tag}}}:9");
            assert_eq!(nodes[0].ask(get).await, moved(slot, 2));
        }
        for (slot, _) in rest {
            let back = format!("CLUSTER SETSLOT {slot} MIGRATING {}", id(0));
            change(&mut nodes[2], back).await;
        }
        cluster
            .until("0 has 0-99 103-16383, 1 has nothing, 2 has 100-102")
            .await;
        writers.end().await;
        for (node, slots) in [(2, some), (0, rest)] {
            for (_, tag) in slots {
                for n in 0..10 {
                    let get = format!("GET {{{tag}}}:{n}");
                    assert_eq!(nodes[node].ask(get).await, "$old");
                }
            }
        }
        // Nothing is left of them where they have been before.
        for (node, slots) in [(0, 9), (1, 0), (2, 3)] {
            until(&mut nodes[node], "DBSIZE", &format!(":{}", 11 * slots)).await;
        }

        drop((nodes, waiting, queueing, watching, copying));
        cluster.stop();
    });
}

/// Wherever the slots are at this moment, nothing is lost, and in the end they are where they were to go.
#[test]
fn slots_go_on_moving_after_a_failover() {
    run(async {
        let slots: [&[[u16; 2]]; 4] = [&[[0, 16383]], &[], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 3, 1, 2])).await;
        let mut nodes = cluster.clients().await;
        for (replica, primary) in [(2, 0), (3, 1)] {
            let copy = format!("CLUSTER REPLICATE {}", id(primary));
            change(&mut nodes[replica], copy).await;
        }
        let slots = with_tags(100..104);
        let keys = slots.iter().map(|(_, tag)| format!("{{{tag}}}:new"));
        let writers = Writers::start(&cluster.ports, keys.chain(["a".to_owned()]));
        writers.go_on().await;
        for (to, replica, expected) in [
            // First somebody takes the place of the node that has the slots, then of the one that gets them.
            (
                1,
                2,
                "0 copies 2, 1 has 100-103, 2 has 0-99 104-16383, 3 copies 1",
            ),
            (2, 0, "0 has 0-16383, 1 has nothing, 2 copies 0, 3 copies 1"),
            (
                1,
                3,
                "0 has 0-99 104-16383, 1 copies 3, 2 copies 0, 3 has 100-103",
            ),
        ] {
            for (slot, _) in &slots {
                let moves = format!("CLUSTER SETSLOT {slot} MIGRATING {}", id(to));
                change(&mut nodes[1], moves).await;
            }
            take_over(&mut nodes[replica]).await;
            writers.go_on().await;
            cluster.until(expected).await;
            writers.go_on().await;
        }
        writers.end().await;
        // The replicas have not kept anything either.
        for (node, keys) in [(0, 1), (2, 1), (1, 4), (3, 4)] {
            until(&mut nodes[node], "DBSIZE", &format!(":{keys}")).await;
        }

        drop(nodes);
        cluster.stop();
    });
}

/// Whoever listens to a sharded channel hears that it has gone, and finds the others where its slot is now.
#[test]
fn clients_follow_a_sharded_channel() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 3, 1])).await;
        let mut nodes = cluster.clients().await;
        change(&mut nodes[2], format!("CLUSTER REPLICATE {}", id(1))).await;
        let listen = async |node: usize| {
            let mut client = Client::connect(cluster.ports[node]).await;
            // The node may be the last one that hears of it.
            until(&mut client, "SSUBSCRIBE news", "[$ssubscribe $news :1]").await;
            client
        };
        let mut listeners = Vec::new();
        for _ in 0..8 {
            listeners.push(listen(0).await);
        }

        let slot = key_slot(b"news");
        for (from, to) in [(0, 1), (1, 2)] {
            assert_eq!(nodes[from].ask("SPUBLISH news before").await, ":8");
            if to == 1 {
                let gives = format!("CLUSTER SETSLOT {slot} NODE {}", id(to));
                change(&mut nodes[from], gives).await;
            } else {
                take_over(&mut nodes[to]).await;
            }
            let moved = format!("-MOVED {slot} 127.0.0.1:{}", cluster.ports[to]);
            for listener in &mut listeners {
                assert_eq!(listener.reply().await, "[$smessage $news $before]");
                assert_eq!(listener.reply().await, "[$sunsubscribe $news :0]");
                assert_eq!(listener.ask("SSUBSCRIBE news").await, moved);
                *listener = listen(to).await;
            }
            assert_eq!(nodes[from].ask("SPUBLISH news x").await, moved);
            assert_eq!(nodes[to].ask("SPUBLISH news after").await, ":8");
            for listener in &mut listeners {
                assert_eq!(listener.reply().await, "[$smessage $news $after]");
            }
        }

        drop((nodes, listeners));
        cluster.stop();
    });
}

/// Whoever listens hears what clients publish at any node, and in the same order. Nothing comes twice.
#[test]
fn what_is_published_reaches_the_clients_of_all_nodes() {
    run(async {
        let slots: [&[[u16; 2]]; 3] = [&[[0, 16383]], &[], &[]];
        let cluster = Cluster::start(&slots, with_shards(&[2, 3, 1])).await;
        let mut nodes = cluster.clients().await;
        // This one is a replica. The next one has no slots at all.
        change(&mut nodes[2], format!("CLUSTER REPLICATE {}", id(0))).await;
        let mut listeners = Vec::new();
        for port in cluster.ports.repeat(4) {
            let mut client = Client::connect(port).await;
            let reply = client.ask("SUBSCRIBE news").await;
            assert_eq!(reply, "[$subscribe $news :1]");
            listeners.push(client);
        }

        // All at the same time.
        for (node, publisher) in nodes.iter_mut().enumerate() {
            let commands = (0..100).map(|number| format!("PUBLISH news {node}-{number}"));
            publisher.send(commands).await;
        }
        for publisher in &mut nodes {
            for _ in 0..100 {
                // As in Redis, these are only the clients of the same node.
                assert_eq!(publisher.reply().await, ":4");
            }
        }
        for listener in &mut listeners {
            let mut next = [0; 3];
            while next != [100; 3] {
                let message = listener.reply().await;
                let is_from = |&node: &usize| {
                    let number = next[node];
                    message == format!("[$message $news ${node}-{number}]")
                };
                next[(0..3).find(is_from).expect(&message)] += 1;
            }
        }

        // One after the other. These clients are on different shards of their node.
        let mut publishers = Vec::new();
        for _ in 0..8 {
            publishers.push(Client::connect(cluster.ports[1]).await);
        }
        for number in 0..400 {
            let publisher = &mut publishers[number % 8];
            let publish = format!("PUBLISH news {number}");
            assert_eq!(publisher.ask(publish).await, ":4");
        }
        for listener in &mut listeners {
            for number in 0..400 {
                let expected = format!("[$message $news ${number}]");
                assert_eq!(listener.reply().await, expected);
            }
        }

        drop((nodes, listeners, publishers));
        cluster.stop();
    });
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

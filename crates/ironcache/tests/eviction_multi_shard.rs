// SPDX-License-Identifier: MIT OR Apache-2.0
//! Eviction on a node with several shards, over a real socket (EVICTION.md, ADR-0032). Every shard
//! has its own part of `maxmemory`, its own policy and its own search for keys to evict, so what
//! holds for one store has to hold for all of them at once.

use ironcache::test_support::{run_cluster_node_for_test_shards, run_server_for_test};
use ironcache_config::{ClusterNode, ClusterTopology};
use ironcache_protocol::key_slot;
use ironcache_runtime::bootstrap::ShardSet;
use ironcache_runtime::test_ports::free_port;
use std::fmt::Write as _;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

// jemalloc is not installed here on purpose. Without its figure the limit applies to what the shards
// count, and what this test allocates itself makes no difference. `memory_limit.rs` is about the
// memory that is really in use.

const SHARDS: usize = 4;

/// Room for some 4,850 of the keys below, spread over the shards. The rest goes to the tables they
/// are in. With the default index that is more, because each of them has room for 64 keys from the
/// start.
const MAXMEMORY: &str = if cfg!(feature = "hashbrown-index") {
    "4930kb"
} else {
    "5410kb"
};

struct Client(BufReader<TcpStream>);

impl Client {
    /// Send `commands` (words separated by spaces) and return the replies in order: `None` for a
    /// nil, otherwise the text of the reply.
    async fn pipe(&mut self, commands: &[String]) -> Vec<Option<String>> {
        let mut replies = Vec::with_capacity(commands.len());
        for batch in commands.chunks(200) {
            let mut out = String::new();
            for command in batch {
                let words: Vec<&str> = command.split(' ').collect();
                write!(out, "*{}\r\n", words.len()).unwrap();
                for word in words {
                    write!(out, "${}\r\n{word}\r\n", word.len()).unwrap();
                }
            }
            self.0.get_mut().write_all(out.as_bytes()).await.unwrap();
            for command in batch {
                let mut line = String::new();
                self.0.read_line(&mut line).await.unwrap();
                let text = line[1..].trim_end();
                replies.push(match &line[..1] {
                    "+" | ":" => Some(text.to_owned()),
                    "$" if text == "-1" => None,
                    "$" => {
                        let mut value = vec![0; text.parse::<usize>().unwrap() + 2];
                        self.0.read_exact(&mut value).await.unwrap();
                        value.truncate(value.len() - 2);
                        Some(String::from_utf8(value).unwrap())
                    }
                    _ => panic!("{command}: {line}"),
                });
            }
        }
        replies
    }

    async fn send(&mut self, command: &str) -> String {
        let reply = self.pipe(&[command.to_owned()]).await.remove(0);
        reply.unwrap_or_else(|| panic!("{command}: nil"))
    }

    async fn dbsize(&mut self) -> usize {
        self.send("DBSIZE").await.parse().unwrap()
    }

    /// A cache-aside client: read `keys` and store those that were not there. Returns the number
    /// of hits.
    async fn fetch(&mut self, keys: &[String]) -> usize {
        let mut hits = 0;
        for batch in keys.chunks(50) {
            let found = self.pipe(&each("GET", batch)).await;
            let missing: Vec<String> = batch
                .iter()
                .zip(&found)
                .filter(|(_, value)| value.is_none())
                .map(|(key, _)| set(key))
                .collect();
            hits += batch.len() - missing.len();
            self.pipe(&missing).await;
        }
        hits
    }
}

fn names(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:05}")).collect()
}

fn each(command: &str, keys: &[String]) -> Vec<String> {
    keys.iter().map(|key| format!("{command} {key}")).collect()
}

fn set(key: &str) -> String {
    format!("SET {key} {}", "v".repeat(1_000))
}

/// Fill a node with `old`, which is more than it has room for, and read each of these keys once.
async fn fill(port: u16, old: &[String]) -> Client {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await;
    for _ in 0..100 {
        if stream.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        stream = TcpStream::connect(("127.0.0.1", port)).await;
    }
    let stream = stream.expect("the server never came up");
    stream.set_nodelay(true).unwrap();
    let mut c = Client(BufReader::new(stream));
    c.send(&format!("CONFIG SET maxmemory {MAXMEMORY}")).await;
    let sets: Vec<String> = old.iter().map(|key| set(key)).collect();
    c.pipe(&sets).await;
    c.pipe(&each("GET", old)).await;
    let stored = c.dbsize().await;
    assert!((4_500..5_300).contains(&stored), "{stored} keys stored");
    c
}

async fn full_node() -> (ShardSet, Client) {
    let port = free_port();
    let node = run_server_for_test(port, SHARDS);
    (node, fill(port, &names("old", 6_000)).await)
}

/// A quarter of the slots is on all shards, so there is as much room for its keys as for any others.
#[tokio::test(flavor = "current_thread")]
async fn a_node_of_a_cluster_uses_all_its_shards() {
    let port = free_port();
    let node = |id: &str, port, slots| ClusterNode {
        id: id.repeat(40),
        host: "127.0.0.1".to_owned(),
        port,
        slots: vec![slots],
        replica_of: None,
    };
    let nodes = vec![
        node("1", port, [0, 4095]),
        node("2", free_port(), [4096, 16383]),
    ];
    let topology = ClusterTopology { nodes };
    let _node = run_cluster_node_for_test_shards(port, SHARDS, topology, &"1".repeat(40));
    let mut mine = names("old", 40_000);
    mine.retain(|key| key_slot(key.as_bytes()) < 4096);
    fill(port, &mine[..6_000]).await;
}

#[tokio::test(flavor = "current_thread")]
async fn new_keys_get_in_on_every_shard_of_a_full_node() {
    let (_node, mut c) = full_node().await;
    let new = names("new", 1_500);
    let mut hits = Vec::new();
    for _ in 0..4 {
        hits.push(c.fetch(&new).await);
    }
    assert!(
        hits[2] > 1_350 && hits[3] > 1_350,
        "hits per 1,500 requests, pass by pass: {hits:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_live_change_of_policy_reaches_every_shard_and_spares_the_keys_in_use() {
    let (_node, mut c) = full_node().await;
    let hot = names("hot", 200);
    // While there is room for more, the hand does not go round. So nobody forgets that they were read.
    c.send("CONFIG SET maxmemory 64mb").await;
    for _ in 0..4 {
        c.fetch(&hot).await;
    }
    for policy in [
        "allkeys-lfu",
        "allkeys-random",
        "volatile-ttl",
        "allkeys-lfu",
    ] {
        c.send(&format!("CONFIG SET maxmemory-policy {policy}"))
            .await;
        // A command for every shard, so that each of them has seen the change.
        c.pipe(&each("EXISTS", &hot)).await;
    }
    for (key, freq) in hot.iter().zip(c.pipe(&each("OBJECT FREQ", &hot)).await) {
        assert_eq!(freq.as_deref(), Some("3"), "{key} was in use under LRU");
    }
    // Three times as many new keys as there is room for, while the hot ones stay in use.
    c.send(&format!("CONFIG SET maxmemory {MAXMEMORY}")).await;
    for batch in names("one-off", 15_000).chunks(750) {
        assert_eq!(c.fetch(&hot).await, hot.len());
        c.fetch(batch).await;
    }
    for (key, freq) in hot.iter().zip(c.pipe(&each("OBJECT FREQ", &hot)).await) {
        let freq: u8 = freq.expect("still there").parse().unwrap();
        assert!(freq > 3, "{key} was read 20 times more, and has {freq}");
    }
}

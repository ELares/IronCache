// SPDX-License-Identifier: MIT OR Apache-2.0
//! Whatever clients send, the server goes on. Several of them at once send commands of every kind here, with arguments
//! that are good at finding mistakes, and they come and go in between. These commands wait, hold up others, send messages,
//! end connections, save, or change the cluster, so they only work in a whole server.
//!
//! `extreme_arguments_tests.rs` in the server crate has the commands that only need one shard, and tries them more often.

mod common;

use common::cluster::Cluster;
use common::others::lines;
use common::{Client, DEADLINE, free_port, run};
use ironcache::test_support::run_persist_server_for_test;
use ironcache_env::{Rng as _, SplitMix64};
use std::collections::BTreeSet;
use std::io::{ErrorKind, Read as _, Write as _};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Mutex, Once, PoisonError};
use std::time::Duration;
use tokio::time::timeout;

/// Commands that are right but for `#`, which is any of [`NUMBERS`], and `?`, which is any word. `K` is a key, and `N` the
/// id of a node. Those in one line come one after the other.
const FORMS: &str = "\
BLPOP K K ?
BLPOP none{x} l{x} ?
BRPOP l{x} none{x} ?
BLMOVE l{x} none{x} LEFT RIGHT ?
BRPOPLPUSH l{y} none{y} ?
BLMPOP ? 2 none{x} l{x} RIGHT
BLMPOP ? 2 none{y} l{y} LEFT COUNT #
BZPOPMIN z{x} none{x} ?
BZPOPMAX K ?
BZMPOP ? 1 z{y} MAX COUNT #
WAIT # #
RPUSH l{x} a b c
RPUSH l{y} ? ?
RPUSH none{x} a
ZADD z{x} ? a # b
ZADD z{y} 1 a 2 b
SET s{x} ? PX #
SET s{y} ?
HSET h{x} f ? g 1
HPEXPIRE h{x} # FIELDS 1 f
GET K
DEL K
EXPIRE K #
MGET K K K
MSET s{x} ? s{y} ?
MSET s{x} ? none{x} ?
COPY K K REPLACE
RENAME K K
RENAME s{x} none{x}
SORT K BY s* GET # LIMIT # #
SORT l{x} ALPHA LIMIT # #
SINTERSTORE none{x} K K
SINTERSTORE none{x} t{x} u{x}
SADD t{x} 1 2 #
SADD u{x} 2 #
MOVE K #
SWAPDB 0 1
SELECT #
SELECT 0
FLUSHALL
FLUSHDB
KEYS ?
SCAN # COUNT # MATCH ?
RANDOMKEY
DBSIZE
MULTI
MULTI
EXEC
EXEC
EXEC
DISCARD
WATCH K K
UNWATCH
SUBSCRIBE a b
UNSUBSCRIBE a
UNSUBSCRIBE
PSUBSCRIBE ? *
PUNSUBSCRIBE
SSUBSCRIBE a
SUNSUBSCRIBE
PUBLISH a ?
SPUBLISH a ?
PUBSUB CHANNELS ?
PUBSUB NUMSUB a b
PUBSUB SHARDNUMSUB a
CONFIG SET notify-keyspace-events KEA
CONFIG SET notify-keyspace-events ?
CONFIG SET save ?
CONFIG GET ?
HELLO 3
HELLO 2 SETNAME ?
HELLO #
RESET
QUIT
AUTH default ?
CLIENT TRACKING ON
CLIENT TRACKING ON BCAST PREFIX ?
CLIENT TRACKING ON REDIRECT #
CLIENT TRACKING ON OPTIN
CLIENT TRACKING OFF
CLIENT CACHING YES
HELLO 3; CLIENT TRACKING ON OPTIN; CLIENT CACHING YES
CLIENT TRACKINGINFO
CLIENT LIST ID # #
CLIENT LIST TYPE pubsub
CLIENT INFO
CLIENT KILL ID #
CLIENT KILL MAXAGE # SKIPME no
CLIENT KILL TYPE pubsub SKIPME ?
CLIENT UNBLOCK # ERROR
CLIENT PAUSE #
CLIENT PAUSE # WRITE
CLIENT PAUSE 1
CLIENT UNPAUSE
CLIENT REPLY OFF
CLIENT REPLY SKIP
CLIENT REPLY ON
CLIENT NO-EVICT on
CLIENT SETNAME ?
ACL SETUSER x ? ?
ACL SETUSER x on nopass ~* &* +@all
ACL GETUSER x
ACL DELUSER x ?
ACL GENPASS #
ACL CAT
ACL CAT ?
ACL LIST
AUTH x ?
SAVE
BGSAVE
LASTSAVE
INFO ?
INFO all
COMMAND INFO ? get
COMMAND GETKEYS ZUNIONSTORE a # b c
COMMAND LIST FILTERBY PATTERN ?
SLOWLOG GET #
LATENCY HISTORY ?
MEMORY STATS
MEMORY USAGE K SAMPLES #
OBJECT FREQ K
DEBUG OBJECT K
HOTKEYS START METRICS 1 CPU COUNT # DURATION #
HOTKEYS GET
HOTKEYS STOP
READONLY
READWRITE
ASKING
CLUSTER INFO
CLUSTER NODES
CLUSTER SHARDS
CLUSTER KEYSLOT ?
CLUSTER COUNTKEYSINSLOT #
CLUSTER GETKEYSINSLOT # #
CLUSTER ADDSLOTS # #
CLUSTER ADDSLOTSRANGE # #
CLUSTER DELSLOTS #
CLUSTER DELSLOTSRANGE # #
CLUSTER DELSLOTSRANGE 1 3; CLUSTER ADDSLOTS 1; CLUSTER ADDSLOTSRANGE 2 3
CLUSTER SETSLOT # NODE N
CLUSTER SETSLOT # MIGRATING N
CLUSTER SETSLOT # STABLE
CLUSTER MIGRATESLOTS SLOTSRANGE # # NODE N
CLUSTER MIGRATESLOTS SLOTSRANGE 0 100 NODE N
CLUSTER CANCELSLOTMIGRATIONS
CLUSTER MEET 127.0.0.1 # #
CLUSTER FORGET 2222222222222222222222222222222222222222
CLUSTER REPLICATE N
CLUSTER FAILOVER
CLUSTER RESET
CLUSTER SET-CONFIG-EPOCH #
CLUSTER RECOVER #
CLUSTER REBALANCE";

/// None of them is one of the last slots, so the keys stay where they are.
const NUMBERS: &str = "9223372036854775807 9223372036854775806 -9223372036854775808 18446744073709551615 9223372036854775 \
     -9223372036854775 4294967296 2147483647 65536 16384 4102444800000 -3 -1 0 1 1 2 2 3 100";

const OTHERS: &str = "a b x * [ [a (1 + - 1.5 0.01 0.001 inf -inf nan 1e308 1e-320 NX GET ID TYPE COUNT YES NO ON OFF normal pubsub \
     default +@all -@all ~* &* >secret %R~s* (+get KEA string keyspace commandstats %s é";

const KEYS: &str = "s{x} l{x} z{x} h{x} none{x} s{y} l{y} z{y} h{y} none{y}";

/// The nodes of the cluster.
const IDS: &str =
    "0000000000000000000000000000000000000000 1111111111111111111111111111111111111111";

/// Bytes that are no commands, or only parts of one.
const NO_COMMANDS: &[&[u8]] = &[
    b"*1\r\n$-5\r\n",
    b"*-1\r\n",
    b"*3\r\n$3\r\nSET\r\n:1\r\n",
    b"*99999999999\r\n",
    b"*2\r\n$3\r\nGET\r\n$99999999999999\r\n",
    b"SET a \"b\r\n",
    b"SET a \"\\xgg\\n\" b\r\n",
    b"\r\n\r\n",
    b"\x00\xff\xfe\r\n",
    b"*1\r\n$4\r\nPI",
    b"%1\r\n+a\r\n+b\r\n",
    b"*1048577\r\n",
];

/// How often one of the clients sends something, at least.
const STEPS: usize = 4_000;

/// What has gone wrong in a thread of the server. Its other clients may not even notice.
static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn hear_of_panics() {
    // The tests may share a process.
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let before = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            let panics = PANICS.lock();
            let mut panics = panics.unwrap_or_else(PoisonError::into_inner);
            panics.push(panic.to_string());
            drop(panics);
            before(panic);
        }));
    });
}

fn one_of(dice: &mut SplitMix64, words: &'static str) -> &'static str {
    let count = words.split_whitespace().count();
    let word = dice.gen_below(count as u64) as usize;
    words.split_whitespace().nth(word).unwrap()
}

fn write_commands(bytes: &mut Vec<u8>, dice: &mut SplitMix64) {
    if dice.gen_below(200) == 0 {
        bytes.extend(NO_COMMANDS[dice.gen_below(NO_COMMANDS.len() as u64) as usize]);
        return;
    }
    let form = dice.gen_below(FORMS.lines().count() as u64) as usize;
    for command in FORMS.lines().nth(form).unwrap().split("; ") {
        let words = command.split(' ').map(|word| match word {
            "#" => one_of(dice, NUMBERS),
            "?" if dice.gen_below(3) == 0 => one_of(dice, NUMBERS),
            "?" => one_of(dice, OTHERS),
            "K" => one_of(dice, KEYS),
            "N" => one_of(dice, IDS),
            word => word,
        });
        let words: Vec<&str> = words.collect();
        write!(bytes, "*{}\r\n", words.len()).unwrap();
        for word in words {
            write!(bytes, "${}\r\n{word}\r\n", word.len()).unwrap();
        }
    }
}

/// Take whatever there is for this client. Returns whether it is still connected.
fn listen(client: &mut TcpStream) -> bool {
    let mut bytes = [0; 4096];
    loop {
        match client.read(&mut bytes) {
            Ok(0) => return false,
            Ok(_) => {}
            Err(error) => return error.kind() == ErrorKind::WouldBlock,
        }
    }
}

/// Several clients send all kinds of commands to servers with these ports, which have to go on. That goes on until each kind
/// has worked, except for those that `may_fail`: whoever only hears of a mistake in the arguments does not get far.
async fn send_everything(ports: &[u16], seed: u64, may_fail: impl Fn(&str) -> bool) {
    let dice = &mut SplitMix64::new(seed);
    let mut clients: [Option<TcpStream>; 4] = Default::default();
    for step in 1.. {
        let client = &mut clients[dice.gen_below(4) as usize];
        // Some go away, whatever they wait for.
        client.take_if(|_| dice.gen_below(16) == 0);
        let client = client.get_or_insert_with(|| {
            let port = ports[dice.gen_below(ports.len() as u64) as usize];
            let client = TcpStream::connect(("127.0.0.1", port)).unwrap();
            client.set_nonblocking(true).unwrap();
            client
        });
        let mut bytes = Vec::new();
        for _ in 0..=dice.gen_below(8) {
            write_commands(&mut bytes, dice);
        }
        // Perhaps the server does not listen to it at the moment, or has closed the connection.
        let is_sent = client.write_all(&bytes).is_ok();
        std::thread::sleep(Duration::from_micros(dice.gen_below(500)));
        for client in &mut clients {
            client.take_if(|client| !listen(client));
        }
        if !is_sent || step % 50 == 0 {
            for &port in ports {
                assert_eq!(ask(port, "PING").await, "+PONG");
            }
        }
        if step >= STEPS && step % 500 == 0 {
            clients = Default::default();
            let mut worked = BTreeSet::new();
            for &port in ports {
                until_alone(port).await;
                worked.extend(have_worked(port).await);
            }
            let has_not = |name: &String| !worked.contains(name) && !may_fail(name);
            let only_failed: BTreeSet<String> = names().filter(has_not).collect();
            if only_failed.is_empty() {
                return;
            }
            assert!(step < 10 * STEPS, "only errors from {only_failed:?}");
        }
    }
}

/// The commands in [`FORMS`]. Those with subcommands are there like `CLIENT LIST`.
fn names() -> impl Iterator<Item = String> {
    let commands = FORMS.lines().flat_map(|form| form.split("; "));
    commands.map(|command| {
        let mut words = command.split(' ');
        let name = words.next().unwrap();
        let has_more = matches!(
            name,
            "ACL"
                | "CLIENT"
                | "CLUSTER"
                | "COMMAND"
                | "CONFIG"
                | "HOTKEYS"
                | "LATENCY"
                | "MEMORY"
                | "OBJECT"
                | "PUBSUB"
                | "SLOWLOG"
        );
        match words.next().filter(|_| has_more) {
            Some(subcommand) => format!("{name} {subcommand}"),
            None => name.to_owned(),
        }
    })
}

/// The commands that the server has carried out at least once without an error.
async fn have_worked(port: u16) -> BTreeSet<String> {
    let statistics = ask(port, "INFO commandstats").await;
    let lines = lines(&statistics).into_iter();
    // `cmdstat_client|list:calls=3,usec=90,usec_per_call=30.00,rejected_calls=0,failed_calls=1`
    let commands = lines.filter_map(|line| line.strip_prefix("cmdstat_")?.split_once(':'));
    let worked = commands.filter(|(_, figures)| {
        let figures: Vec<&str> = figures.split(['=', ',', '\\']).collect();
        figures[1] != figures[9]
    });
    worked
        .map(|(name, _)| name.replace('|', " ").to_uppercase())
        .collect()
}

/// What the server answers to a client that has just come. The others may have killed this one, or hold up everybody: then
/// the next one asks.
async fn ask(port: u16, command: &str) -> String {
    for _ in 0..100 {
        let mut client = Client::connect(port).await;
        let answer = async {
            client.ask_if_open("CLIENT UNPAUSE").await?;
            client.ask_if_open(command).await
        };
        if let Ok(Some(answer)) = timeout(Duration::from_millis(200), answer).await {
            return answer;
        }
    }
    panic!("no answer to {command}");
}

/// The others have gone, but the server may still have something to do that they have sent before.
async fn until_alone(port: u16) {
    let is_alone = async {
        while !ask(port, "INFO clients")
            .await
            .contains("connected_clients:1\\")
        {}
    };
    let is_alone = timeout(DEADLINE, is_alone).await.is_ok();
    assert!(is_alone, "somebody is still connected");
}

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("ic-made-up-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn no_client_brings_a_server_down() {
    hear_of_panics();
    let dir = data_dir("alone");
    let port = free_port();
    let server = run_persist_server_for_test(port, 3, dir.clone(), 0, 0);
    run(async {
        send_everything(&[port], 1, |name| name.starts_with("CLUSTER ")).await;
        assert_eq!(ask(port, "FLUSHALL").await, "+OK");
        assert_eq!(ask(port, "DBSIZE").await, ":0");
    });
    server.shutdown_and_join().expect("a shard has panicked");
    std::fs::remove_dir_all(dir).unwrap();
    let panics = PANICS.lock().unwrap();
    assert!(panics.is_empty(), "{}", panics.join("\n"));
}

#[test]
fn no_client_brings_a_node_of_a_cluster_down() {
    // These only work at the right moment, or not at all.
    const MAY_FAIL: [&str; 9] = [
        "CLUSTER CANCELSLOTMIGRATIONS",
        "CLUSTER FAILOVER",
        "CLUSTER FORGET",
        "CLUSTER MEET",
        "CLUSTER MIGRATESLOTS",
        "CLUSTER RECOVER",
        "CLUSTER REPLICATE",
        "CLUSTER RESET",
        "SWAPDB",
    ];
    hear_of_panics();
    let dir = data_dir("node");
    run(async {
        let cluster = Cluster::start(&[&[[0, 16383]], &[]], |config| {
            config.data_dir = Some(dir.join(config.port.to_string()));
            config.shards = 3;
        });
        let cluster = cluster.await;
        send_everything(&cluster.ports, 2, |name| MAY_FAIL.contains(&name)).await;
        cluster.until_they_agree().await;
        cluster.stop();
    });
    std::fs::remove_dir_all(dir).unwrap();
    let panics = PANICS.lock().unwrap();
    assert!(panics.is_empty(), "{}", panics.join("\n"));
}

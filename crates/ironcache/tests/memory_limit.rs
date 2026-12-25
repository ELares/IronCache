// SPDX-License-Identifier: MIT OR Apache-2.0
//! `maxmemory` is a limit on the memory that the process has really allocated (ADR-0034), on a node
//! with several shards and over a real socket. The allocator's own figure is the judge, so jemalloc
//! is installed as in the binary.

use ironcache::serve::run_server;
use ironcache::test_support::run_server_for_test;
use ironcache_config::Config;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const SHARDS: usize = 4;
const CLIENTS: usize = 4;
const MIB: u64 = 1024 * 1024;
const LIMIT: u64 = 16 * MIB;

struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(port: u16) -> Client {
        for _ in 0..250 {
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
                stream.set_nodelay(true).unwrap();
                return Client(BufReader::new(stream));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("the server never came up");
    }

    /// Send `n` commands and read their replies, of one line each. None of them may be an error.
    fn run(&mut self, n: usize, commands: &[u8]) {
        self.0.get_mut().write_all(commands).unwrap();
        let mut line = String::new();
        for _ in 0..n {
            line.clear();
            self.0.read_line(&mut line).unwrap();
            assert!(line.starts_with(['+', ':']), "{line}");
        }
    }

    fn set_limit(&mut self, bytes: u64) {
        let mut command = Vec::new();
        add(
            &mut command,
            &[
                b"CONFIG",
                b"SET",
                b"maxmemory",
                bytes.to_string().as_bytes(),
            ],
        );
        self.run(1, &command);
    }

    /// How many keys the node has.
    fn keys(&mut self) -> usize {
        self.0
            .get_mut()
            .write_all(b"*1\r\n$6\r\nDBSIZE\r\n")
            .unwrap();
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        line[1..].trim_end().parse().unwrap()
    }

    fn used_memory(&mut self) -> u64 {
        let mut command = Vec::new();
        add(&mut command, &[b"INFO", b"memory"]);
        self.0.get_mut().write_all(&command).unwrap();
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        let mut reply = vec![0; line[1..].trim_end().parse::<usize>().unwrap() + 2];
        self.0.read_exact(&mut reply).unwrap();
        let reply = String::from_utf8(reply).unwrap();
        let used = reply.lines().find_map(|l| l.strip_prefix("used_memory:"));
        used.unwrap().parse().unwrap()
    }
}

/// Append a command to a batch.
fn add(batch: &mut Vec<u8>, words: &[&[u8]]) {
    write!(batch, "*{}\r\n", words.len()).unwrap();
    for word in words {
        write!(batch, "${}\r\n", word.len()).unwrap();
        batch.extend_from_slice(word);
        batch.extend_from_slice(b"\r\n");
    }
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn connect(port: u16) -> Vec<Client> {
    (0..CLIENTS).map(|_| Client::connect(port)).collect()
}

fn node(limit: u64) -> (impl Sized, Vec<Client>) {
    let port = free_port();
    let node = run_server_for_test(port, SHARDS);
    let mut clients = connect(port);
    clients[0].set_limit(limit);
    (node, clients)
}

/// What a command of a test looks like: it adds the one with this number to a batch.
type Command = fn(&mut Vec<u8>, usize);

fn add_value_of_10_kb(batch: &mut Vec<u8>, i: usize) {
    let key = format!("l{i:06}");
    add(batch, &[b"SET", key.as_bytes(), &[b'v'; 10_000]]);
}

/// Let all clients at once send their part of `commands` commands. Returns the most memory that was
/// in use in the second half of that. The first half is for the allocator to settle on the new
/// sizes: it keeps some freed blocks of each at hand for every thread.
fn fill(clients: &mut [Client], commands: usize, per_batch: usize, command: Command) -> u64 {
    std::thread::scope(|scope| {
        let mut running = Vec::new();
        for (n, client) in clients.iter_mut().enumerate() {
            running.push(scope.spawn(move || {
                let mut most = 0;
                for first in (n * per_batch..commands).step_by(CLIENTS * per_batch) {
                    let mut batch = Vec::new();
                    for i in first..first + per_batch {
                        command(&mut batch, i);
                    }
                    client.run(per_batch, &batch);
                    drop(batch);
                    if first >= commands / 2 {
                        most = most.max(client.used_memory());
                    }
                }
                most
            }));
        }
        running
            .into_iter()
            .map(|r| r.join().unwrap())
            .max()
            .unwrap()
    })
}

#[test]
fn a_full_node_uses_what_it_may_and_no_more() {
    let (_node, mut clients) = node(LIMIT);
    // Every one of these takes far more than the limit when nothing is evicted. The batches are
    // small, for they are in the memory of this process as well.
    let kinds: [(&str, usize, usize, Command); 4] = [
        ("hashes of 100 fields", 6_000, 2, |batch, i| {
            let fields: Vec<String> = (0..100).map(|f| format!("field{f:03}")).collect();
            let key = format!("h{i:06}");
            let mut words: Vec<&[u8]> = vec![b"HSET", key.as_bytes()];
            for field in &fields {
                words.extend([field.as_bytes(), &[b'v'; 16]]);
            }
            add(batch, &words);
        }),
        ("small values", 240_000, 300, |batch, i| {
            let key = format!("s{i:06}");
            add(batch, &[b"SET", key.as_bytes(), &[b'v'; 16]]);
        }),
        // Each key is written three times. The timer of a TTL holds a copy of the key, and the old
        // ones would fill the node if they stayed.
        (
            "long keys with a new TTL each time",
            75_000,
            50,
            |batch, i| {
                let key = format!("t{:0200}", i % 25_000);
                let ttl = (1_000 + i).to_string();
                let words: [&[u8]; 5] = [b"SET", key.as_bytes(), b"v", b"EX", ttl.as_bytes()];
                add(batch, &words);
            },
        ),
        ("values of 10 KB", 3_000, 1, add_value_of_10_kb),
    ];
    for (what, commands, per_batch, command) in kinds {
        let most = fill(&mut clients, commands, per_batch, command);
        assert!(
            most <= LIMIT + LIMIT / 10,
            "{what}: {most} bytes used, the limit is {LIMIT}"
        );
        std::thread::sleep(Duration::from_millis(250));
        let used = clients[0].used_memory();
        assert!(
            used >= LIMIT * 85 / 100,
            "{what}: only {used} bytes used, the limit is {LIMIT}"
        );
    }
}

#[test]
fn a_node_without_traffic_shrinks_to_a_lower_limit() {
    let (_node, mut clients) = node(2 * LIMIT);
    fill(&mut clients, 90_000, 50, |batch, i| {
        let key = format!("key{i:06}");
        add(batch, &[b"SET", key.as_bytes(), &[b'v'; 400]]);
    });
    let c = &mut clients[0];
    assert!(c.used_memory() >= 2 * LIMIT * 85 / 100);

    c.set_limit(LIMIT);
    for _ in 0..500 {
        if c.used_memory() <= LIMIT + LIMIT / 10 {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // It has to stop there, too.
    std::thread::sleep(Duration::from_millis(500));
    let used = c.used_memory();
    assert!(
        (LIMIT * 85 / 100..=LIMIT + LIMIT / 10).contains(&used),
        "{used} bytes used, the limit is {LIMIT}"
    );
}

/// What a save or a start needs for itself is memory in use, too. If it were as much as the data, the node
/// would evict keys to make room for it.
#[test]
fn neither_a_save_nor_a_start_evicts_anything() {
    // About 24 MB in a node that may use 32 MB.
    const KEYS: usize = 2_400;
    let dir = std::env::temp_dir().join(format!("ic-memory-limit-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    let start = || {
        let port = free_port();
        let config = Config {
            port,
            shards: SHARDS,
            maxmemory: 2 * LIMIT,
            data_dir: Some(dir.clone()),
            ..Config::default()
        };
        (run_server(&config).unwrap(), connect(port))
    };

    let (server, mut clients) = start();
    fill(&mut clients, KEYS, 1, add_value_of_10_kb);
    assert_eq!(clients[0].keys(), KEYS, "after the writes");
    for _ in 0..10 {
        clients[0].run(1, b"*1\r\n$4\r\nSAVE\r\n");
    }
    // Every shard looks at the memory ten times a second.
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(clients[0].keys(), KEYS, "after the saves");
    drop(clients);
    server.shutdown_and_join().unwrap();

    let (server, mut clients) = start();
    assert_eq!(clients[0].keys(), KEYS, "after the start");
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(clients[0].keys(), KEYS, "a while after the start");
    drop(clients);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

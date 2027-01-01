// SPDX-License-Identifier: MIT OR Apache-2.0
//! `maxmemory` is a limit on the memory that the process has really allocated (ADR-0034), on a node
//! with several shards and over a real socket. The allocator's own figure is the judge, so jemalloc
//! is installed as in the binary.

use ironcache::serve::run_server;
use ironcache::test_support::run_server_for_test;
use ironcache_config::Config;
use ironcache_runtime::test_ports::free_port;
use ironcache_server::Layout;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Here the allocator keeps what is free for ever, unless the server asks it to give that back. With its own timer, what
/// these tests see would depend on how fast the machine is.
#[cfg(not(target_env = "msvc"))]
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static malloc_conf: Option<&'static libc::c_char> =
    Some(unsafe { &*c"dirty_decay_ms:-1".as_ptr().cast::<libc::c_char>() });

const SHARDS: usize = 4;
const CLIENTS: usize = 4;
const MIB: u64 = 1024 * 1024;
const LIMIT: u64 = 16 * MIB;

struct Client(BufReader<TcpStream>);

impl Client {
    /// Connect to a server and wait for its first reply. It listens before it has loaded its data, but it answers nobody
    /// until then.
    fn connect(port: u16) -> Client {
        for _ in 0..250 {
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
                stream.set_nodelay(true).unwrap();
                let mut client = Client(BufReader::new(stream));
                client.run(1, b"*1\r\n$4\r\nPING\r\n");
                return client;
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

    fn has(&mut self, key: &str) -> bool {
        let stream = self.0.get_mut();
        stream
            .write_all(format!("EXISTS {key}\r\n").as_bytes())
            .unwrap();
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        line == ":1\r\n"
    }

    fn used_memory(&mut self) -> u64 {
        self.info("used_memory:")
    }

    /// The figure in the line of INFO that begins like this.
    fn info(&mut self, name: &str) -> u64 {
        let mut command = Vec::new();
        add(&mut command, &[b"INFO"]);
        self.0.get_mut().write_all(&command).unwrap();
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        let mut reply = vec![0; line[1..].trim_end().parse::<usize>().unwrap() + 2];
        self.0.read_exact(&mut reply).unwrap();
        let reply = String::from_utf8(reply).unwrap();
        let figure = reply.lines().find_map(|line| line.strip_prefix(name));
        figure.unwrap().parse().unwrap()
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

/// All of these are over a moment after they were written, but they stay until somebody needs their room. Nobody counts them as
/// evicted then, and no write is refused.
#[test]
fn keys_whose_time_is_up_give_way_to_new_ones() {
    /// That is three times as much as there is room for.
    const KEYS: usize = 48_000;
    let (_node, mut clients) = node(LIMIT);
    let mut command = Vec::new();
    add(&mut command, &[b"DEBUG", b"SET-ACTIVE-EXPIRE", b"0"]);
    clients[0].run(1, &command);
    fill(&mut clients, KEYS, 50, |batch, i| {
        let key = format!("p{i:06}");
        add(
            batch,
            &[b"SET", key.as_bytes(), &[b'v'; 1_000], b"PX", b"1"],
        );
    });
    let expired = clients[0].info("expired_keys:");
    assert!(expired > KEYS as u64 / 2, "{expired}");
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

/// When the limit goes down, the shards do not begin to evict at the same moment. Still, the first ones must not do it for the
/// last.
#[test]
fn a_lower_limit_takes_the_same_from_each_shard() {
    const KEYS: usize = 6_000;
    let (_node, mut clients) = node(0);
    fill(&mut clients, KEYS, 50, add_value_of_10_kb);
    let client = &mut clients[0];
    let used = client.used_memory();
    client.set_limit(used / 4);
    let mut keys = client.keys();
    loop {
        std::thread::sleep(Duration::from_millis(300));
        let before = std::mem::replace(&mut keys, client.keys());
        if keys == before {
            break;
        }
    }
    let layout = Layout::ranges(SHARDS);
    let (mut had, mut has) = ([0; SHARDS], [0; SHARDS]);
    for i in 0..KEYS {
        let key = format!("l{i:06}");
        let shard = layout.shard_of(key.as_bytes());
        had[shard] += 1;
        has[shard] += usize::from(client.has(&key));
    }
    let share = keys / SHARDS;
    let is_fair = |has: &usize| has.abs_diff(share) < share / 5;
    assert!(has.iter().all(is_fair), "{has:?} of {had:?}");
}

/// One shard has more than its share, but only keys without a deadline, and the policy may not evict those. So the others
/// make up for it.
#[test]
fn the_others_give_way_for_a_shard_that_can_not() {
    const KEYS: usize = 6_000;
    fn is_kept(key: &str) -> bool {
        Layout::ranges(SHARDS).shard_of(key.as_bytes()) == 0
    }
    let (_node, mut clients) = node(0);
    fill(&mut clients, KEYS, 50, |batch, i| {
        let (key, value) = (format!("l{i:06}"), [b'v'; 10_000]);
        let words: [&[u8]; 5] = [b"SET", key.as_bytes(), &value, b"EX", b"10000"];
        add(batch, if is_kept(&key) { &words[..3] } else { &words });
    });
    let client = &mut clients[0];
    client.run(1, b"CONFIG SET maxmemory-policy volatile-lru\r\n");
    let all = client.used_memory();
    for part in [50, 45, 40, 35] {
        let limit = all * part / 100;
        client.set_limit(limit);
        let is_within = |used: u64| used <= limit + limit / 200;
        let mut used = client.used_memory();
        for _ in 0..500 {
            if is_within(used) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
            used = client.used_memory();
        }
        assert!(is_within(used), "{used} bytes, the limit is {limit}");
    }
    let mut keys = (0..KEYS).map(|i| format!("l{i:06}"));
    assert!(keys.all(|key| !is_kept(&key) || client.has(&key)));
}

/// So many values of 10,000 bytes are about 50 MB in each shard.
const MANY: usize = 20_000;

/// Let a server have that many, with these options of `SET`. Returns how much memory it has then.
fn add_many(client: &mut Client, options: &[&[u8]]) -> u64 {
    for first in (0..MANY).step_by(100) {
        let mut batch = Vec::new();
        for i in first..first + 100 {
            let key = format!("key:{i}");
            let command: [&[u8]; 3] = [b"SET", key.as_bytes(), &[b'v'; 10_000]];
            add(&mut batch, &[&command, options].concat());
        }
        client.run(100, &batch);
    }
    let most = client.info("used_memory_rss:");
    assert!(most > 190 * MIB, "{} MB", most / MIB);
    most
}

#[test]
fn what_is_removed_at_once_goes_back_to_the_system_soon() {
    let (_node, mut clients) = node(0);
    let client = &mut clients[0];
    for what in ["all keys expire at the same moment", "FLUSHALL"] {
        if what == "FLUSHALL" {
            add_many(client, &[]);
            client.run(1, b"FLUSHALL\r\n");
        } else {
            // However long it takes to add them, none of them goes before all are there.
            client.run(1, b"DEBUG SET-ACTIVE-EXPIRE 0\r\n");
            add_many(client, &[b"PX", b"1"]);
            client.run(1, b"DEBUG SET-ACTIVE-EXPIRE 1\r\n");
        }
        for look in 0.. {
            let left = client.info("used_memory_rss:");
            if left < 70 * MIB {
                break;
            }
            assert!(look < 800, "{what}: {} MB", left / MIB);
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// What a server removes little by little, it soon needs again for something else.
#[test]
fn what_is_removed_slowly_stays_for_what_comes_next() {
    let (_node, mut clients) = node(0);
    let client = &mut clients[0];
    let most = add_many(client, &[]);
    // That is 2.5 MB of each shard in each of its cycles.
    for first in (0..MANY).step_by(1_000) {
        let mut batch = Vec::new();
        for i in first..first + 1_000 {
            add(&mut batch, &[b"DEL", format!("key:{i}").as_bytes()]);
        }
        client.run(1_000, &batch);
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(client.keys(), 0);
    let left = client.info("used_memory_rss:");
    assert!(left > most * 9 / 10, "{} of {} MB", left / MIB, most / MIB);
}

/// The commands that make a sorted set of so many members, a thousand with each. About 60 bytes for each member.
fn add_sorted_set(client: &mut Client, key: &str, members: usize) {
    for first in (0..members).step_by(1_000) {
        let words: Vec<String> = (first..first + 1_000)
            .flat_map(|member| [member.to_string(), format!("member{member:07}")])
            .collect();
        let mut command: Vec<&[u8]> = vec![b"ZADD", key.as_bytes()];
        command.extend(words.iter().map(String::as_bytes));
        let mut batch = Vec::new();
        add(&mut batch, &command);
        client.run(1, &batch);
    }
}

/// For the other shards, a collection is something else than data until it is complete. Then it is data, and it must not be
/// both, not even for a moment. The shard that builds it does nothing else meanwhile, so with one shard nobody would see it.
#[test]
fn a_large_collection_drives_out_nothing_that_there_is_room_for() {
    const MEMBERS: usize = 200_000;
    let (_node, mut clients) = node(0);
    fill(&mut clients, 40_000, 100, |batch, i| {
        let key = format!("s{i:06}");
        add(batch, &[b"SET", key.as_bytes(), &[b'v'; 16]]);
    });
    let before = clients[0].used_memory();
    add_sorted_set(&mut clients[0], "{large}", MEMBERS);
    std::thread::sleep(Duration::from_millis(200));
    let with_one = clients[0].used_memory();
    let size = with_one - before;
    clients[0].set_limit(with_one + size + size / 4);
    for round in 0..3 {
        let mut command = Vec::new();
        add(
            &mut command,
            &[b"ZUNIONSTORE", b"{large}:copy", b"1", b"{large}"],
        );
        clients[0].run(1, &command);
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(clients[0].info("evicted_keys:"), 0, "round {round}");
        assert_eq!(clients[0].keys(), 40_002, "round {round}");
        command.clear();
        add(&mut command, &[b"DEL", b"{large}:copy"]);
        clients[0].run(1, &command);
    }
}

/// What a save or a start needs for itself is memory in use, too. If it were as much as the data, the node
/// would evict keys to make room for it. And one shard has far more than the others here, which is all right as
/// long as the node is within its limit.
#[test]
fn neither_a_save_nor_a_start_evicts_anything() {
    // About 24 MB in a node that may use 32 MB.
    const KEYS: usize = 2_400;
    let dir = std::env::temp_dir().join(format!("ic-memory-limit-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    let start = |maxmemory| {
        let port = free_port();
        let config = Config {
            port,
            shards: SHARDS,
            maxmemory,
            data_dir: Some(dir.clone()),
            ..Config::default()
        };
        (run_server(&config).unwrap(), connect(port))
    };

    let (server, mut clients) = start(2 * LIMIT);
    fill(&mut clients, KEYS, 1, |batch, i| {
        // Two of three keys are in the same slot.
        let key = match i % 3 {
            0 => format!("l{i:06}"),
            _ => format!("{{shop}}:{i:06}"),
        };
        add(batch, &[b"SET", key.as_bytes(), &[b'v'; 10_000]]);
    });
    assert_eq!(clients[0].keys(), KEYS, "after the writes");
    for _ in 0..10 {
        clients[0].run(1, b"*1\r\n$4\r\nSAVE\r\n");
    }
    // Every shard looks at the memory ten times a second.
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(clients[0].keys(), KEYS, "after the saves");
    drop(clients);
    server.shutdown_and_join().unwrap();

    let (server, mut clients) = start(2 * LIMIT);
    assert_eq!(clients[0].keys(), KEYS, "after the start");
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(clients[0].keys(), KEYS, "a while after the start");
    assert_eq!(clients[0].info("evicted_keys:"), 0);
    drop(clients);
    server.shutdown_and_join().unwrap();

    // With a lower limit it is too much. What goes is counted.
    let (server, mut clients) = start(LIMIT);
    std::thread::sleep(Duration::from_millis(500));
    let used = clients[0].used_memory();
    assert!(
        (LIMIT * 85 / 100..=LIMIT + LIMIT / 10).contains(&used),
        "{used} bytes used, the limit is {LIMIT}"
    );
    // It may still be at work.
    let (evicted, left) = loop {
        let evicted = clients[0].info("evicted_keys:");
        let left = clients[0].keys();
        if clients[0].info("evicted_keys:") == evicted {
            break (evicted as usize, left);
        }
    };
    assert!(evicted > 0);
    assert_eq!(left + evicted, KEYS);
    drop(clients);
    server.shutdown_and_join().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// Most of the data is one collection, and its shard needs much longer to load it than the others for the rest.
#[test]
fn a_start_with_a_large_collection_evicts_nothing() {
    const KEYS: usize = 20_000;
    let dir = std::env::temp_dir().join(format!("ic-memory-large-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    let start = |maxmemory| {
        let port = free_port();
        let config = Config {
            port,
            shards: SHARDS,
            maxmemory,
            data_dir: Some(dir.clone()),
            ..Config::default()
        };
        (run_server(&config).unwrap(), connect(port))
    };

    let (server, mut clients) = start(0);
    fill(&mut clients, KEYS, 100, |batch, i| {
        let key = format!("s{i:06}");
        add(batch, &[b"SET", key.as_bytes(), &[b'v'; 100]]);
    });
    add_sorted_set(&mut clients[0], "large", 400_000);
    clients[0].run(1, b"*1\r\n$4\r\nSAVE\r\n");
    std::thread::sleep(Duration::from_millis(200));
    let used = clients[0].used_memory();
    drop(clients);
    server.shutdown_and_join().unwrap();

    for start_number in 0..3 {
        let (server, mut clients) = start(used + used / 10);
        std::thread::sleep(Duration::from_millis(500));
        let evicted = clients[0].info("evicted_keys:");
        assert_eq!(evicted, 0, "start {start_number}");
        assert_eq!(clients[0].keys(), KEYS + 1, "start {start_number}");
        drop(clients);
        server.shutdown_and_join().unwrap();
    }
    std::fs::remove_dir_all(&dir).ok();
}

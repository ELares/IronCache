// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a transaction takes of the memory while it runs, and what is left of that afterwards, wherever its keys are. The
//! allocator is the judge: it counts what the process has allocated. That is the server, and a client that needs next to
//! nothing itself.

mod common;

use common::{free_port, keys_of_each_shard, run};
use ironcache::test_support::run_server_with_limits_for_test;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;

const SHARDS: usize = 3;
const MIB: usize = 1024 * 1024;
/// What the replies to one client may take (`output-buffer-limit`).
const LIMIT: usize = 8 * MIB;
/// The values have this length, and the commands about them move this many bytes.
const LENGTH: usize = 100_000;
const BYTES: usize = 40_000_000;
/// So much is taken for other things: the commands themselves, what is on its way from one shard to another, a buffer that
/// grows.
const OTHERS: usize = 2 * MIB;

/// How many bytes are allocated now.
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
/// The highest number since [`Since::now`].
static MOST: AtomicUsize = AtomicUsize::new(0);
/// Only one thing at a time can be measured.
static ALONE: Mutex<()> = Mutex::const_new(());

struct Counting;

#[global_allocator]
static GLOBAL: Counting = Counting;

// SAFETY: every call goes to the allocator of the system as it is.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let before = ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        MOST.fetch_max(before + layout.size(), Ordering::Relaxed);
        // SAFETY: the caller has to keep the rules of this function, and they are the same there.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: as above.
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// A moment, and what was allocated then.
struct Since(usize);

impl Since {
    fn now() -> Self {
        let now = ALLOCATED.load(Ordering::Relaxed);
        MOST.store(now, Ordering::Relaxed);
        Since(now)
    }

    /// How much more than that it has been at the peak.
    fn most(&self) -> usize {
        MOST.load(Ordering::Relaxed).saturating_sub(self.0)
    }

    /// How much more than that it is now.
    fn left(&self) -> usize {
        ALLOCATED.load(Ordering::Relaxed).saturating_sub(self.0)
    }
}

/// A client that keeps nothing of what it gets.
struct Client {
    stream: TcpStream,
    /// What it takes at a time.
    room: Vec<u8>,
}

impl Client {
    async fn connect(port: u16) -> Self {
        Client {
            stream: TcpStream::connect(("127.0.0.1", port)).await.unwrap(),
            room: vec![0; 16 * 1024],
        }
    }

    async fn send(&mut self, words: &[&[u8]]) {
        let mut command = format!("*{}\r\n", words.len()).into_bytes();
        for word in words {
            command.extend(format!("${}\r\n", word.len()).bytes());
            command.extend_from_slice(word);
            command.extend(b"\r\n");
        }
        self.stream.write_all(&command).await.unwrap();
    }

    /// It takes the next `count` bytes, or what there is until the connection is closed. Returns how many that were, and
    /// whether it is still open.
    async fn takes(&mut self, count: usize) -> (usize, bool) {
        let mut taken = 0;
        while taken < count {
            let wanted = self.room.len().min(count - taken);
            let next = self.stream.read(&mut self.room[..wanted]);
            let next = timeout(common::DEADLINE, next).await;
            match next.expect("nothing comes any more") {
                Ok(bytes) if bytes > 0 => taken += bytes,
                _ => return (taken, false),
            }
        }
        (taken, true)
    }

    /// It sends this, and gets exactly that reply, or one that is as long.
    async fn asks(&mut self, words: &[&[u8]], reply: &str) {
        self.send(words).await;
        assert_eq!(self.takes(reply.len()).await, (reply.len(), true));
    }

    /// It begins a transaction with these.
    async fn queues<'a>(&mut self, commands: impl Iterator<Item = &'a [&'a [u8]]>) {
        self.asks(&[b"MULTI"], "+OK\r\n").await;
        for command in commands {
            self.asks(command, "+QUEUED\r\n").await;
        }
    }
}

/// A server, and a key on each of its shards. A client is on one of them, so it does not matter which one that is if a test
/// takes them all in turn.
fn boot() -> (ironcache_runtime::bootstrap::ShardSet, u16, Vec<String>) {
    let port = free_port();
    let server = run_server_with_limits_for_test(port, SHARDS, 0, 0, LIMIT as u64);
    (server, port, keys_of_each_shard(SHARDS, 1))
}

/// Nobody gets a reply before all commands have run, and that can be any number of long ones. Once they are too much for the
/// client it does not get them, so nobody keeps the others, either.
#[test]
fn a_transaction_keeps_no_more_replies_than_a_client_may_have() {
    run(async {
        let _alone = ALONE.lock().await;
        let (server, port, keys) = boot();
        let keys = keys.iter().map(String::as_bytes).collect::<Vec<_>>();
        let value = vec![b'x'; LENGTH];
        let mut client = Client::connect(port).await;
        for key in &keys {
            client.asks(&[b"SET", key, &value], "+OK\r\n").await;
        }
        let gets = keys.iter().map(|key| vec![&b"GET"[..], *key]);
        let gets = gets.collect::<Vec<_>>();
        let one_for_all = [&[&b"MGET"[..]], &keys[..]].concat();
        let mut cases = gets.iter().map(std::slice::from_ref).collect::<Vec<_>>();
        cases.push(&gets);
        cases.push(std::slice::from_ref(&one_for_all));
        for (case, commands) in cases.into_iter().enumerate() {
            let values = commands[0].len() - 1;
            let commands = commands.iter().map(Vec::as_slice).cycle();
            let commands = commands.take(BYTES / LENGTH / values);
            let mut client = Client::connect(port).await;
            client.queues(commands).await;
            let since = Since::now();
            client.send(&[b"EXEC"]).await;
            assert_eq!(client.takes(1).await, (0, false));
            let most = since.most();
            let is_right = most > LIMIT / 2 && most < LIMIT + OTHERS;
            assert!(is_right, "case {case}: {most} of {LIMIT}");
        }
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// Each command is gone once it has run. So what it has written is in the store, and nowhere else.
#[test]
fn a_transaction_has_no_value_twice() {
    run(async {
        let _alone = ALONE.lock().await;
        let (server, port, keys) = boot();
        let value = vec![b'x'; LENGTH];
        let mut client = Client::connect(port).await;
        // All commands are about one shard, or each is about the next one, or about all of them.
        let each = keys.iter().map(|key| (std::slice::from_ref(key), 1));
        let all = [(&keys[..], 1), (&keys[..], SHARDS)];
        for (case, (tags, values)) in each.chain(all).enumerate() {
            let commands = BYTES / LENGTH / values;
            let mut tags = tags.iter().cycle();
            client.asks(&[b"MULTI"], "+OK\r\n").await;
            for n in 0..commands {
                let names = tags.by_ref().take(values);
                let names = names.map(|tag| format!("{{{tag}}}:{case}:{n}"));
                let names = names.collect::<Vec<_>>();
                let mut words = vec![&b"MSET"[..]];
                for name in &names {
                    words.extend([name.as_bytes(), &value]);
                }
                client.asks(&words, "+QUEUED\r\n").await;
            }
            // By now they are in memory once.
            let since = Since::now();
            let replies = format!("*{commands}\r\n{}", "+OK\r\n".repeat(commands));
            client.asks(&[b"EXEC"], &replies).await;
            let (most, left) = (since.most(), since.left());
            assert!(
                most < OTHERS && left < OTHERS,
                "case {case}: {most}, {left}"
            );
        }
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

/// Neither the commands nor the replies, however many there were.
#[test]
fn nothing_is_left_of_a_transaction_that_is_over() {
    const COMMANDS: usize = 100_000;
    run(async {
        let _alone = ALONE.lock().await;
        let (server, port, _) = boot();
        let mut client = Client::connect(port).await;
        client.asks(&[b"PING"], "+PONG\r\n").await;
        let since = Since::now();
        let commands = format!("MULTI\r\n{}EXEC\r\n", "PING\r\n".repeat(COMMANDS));
        client.stream.write_all(commands.as_bytes()).await.unwrap();
        drop(commands);
        let queued = "+OK\r\n".len() + COMMANDS * "+QUEUED\r\n".len();
        let replies = format!("*{COMMANDS}\r\n").len() + COMMANDS * "+PONG\r\n".len();
        assert_eq!(
            client.takes(queued + replies).await,
            (queued + replies, true)
        );
        assert!(since.most() > COMMANDS * 32, "{}", since.most());
        let is_over = async {
            while since.left() > MIB / 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let is_over = timeout(common::DEADLINE, is_over).await.is_ok();
        assert!(is_over, "{} bytes are left", since.left());
        drop(client);
        server.shutdown_and_join().unwrap();
    });
}

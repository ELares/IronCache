// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the tests with real servers and clients share.
//!
//! Each test file is a program of its own and uses some of this, hence the `allow`.
#![allow(dead_code)]

pub mod cluster;
pub mod figures;
pub mod made_up;
pub mod made_up_waits;
pub mod others;
pub mod processes;
pub mod tracking;

use ironcache::test_support::run_server_for_test;
use ironcache_runtime::bootstrap::ShardSet;
use ironcache_server::Layout;
use std::fmt::{self, Write as _};
use std::future::Future;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::task::LocalSet;

/// How long a reply may take. A transaction that waits for a lock it never gets would hang the test.
pub const DEADLINE: Duration = Duration::from_secs(20);

pub fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&runtime, test);
}

/// A port that nobody uses now.
pub fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Ports for so many nodes of a cluster. A node also uses the ports 10,000 and 20,000 above its own.
///
/// The system gives none of them to somebody who wants any port, so they are still free when a node that was stopped
/// starts again.
pub fn ports_for_nodes(count: usize) -> Vec<u16> {
    /// How many this process has looked at already.
    static LOOKED_AT: AtomicU16 = AtomicU16::new(0);
    // Linux gives out ports from 32,768 on, and all others begin further up.
    const FIRST: u16 = 10_000;
    const COUNT: u16 = 2_700;
    let is_free = |port: u16| std::net::TcpListener::bind(("127.0.0.1", port)).is_ok();
    // Tests that run at the same time begin at different places.
    let start = u16::try_from(std::process::id() % u32::from(COUNT / 20)).unwrap() * 20;
    let next = || FIRST + (start + LOOKED_AT.fetch_add(1, Ordering::Relaxed)) % COUNT;
    let ports = std::iter::repeat_with(next).take(usize::from(COUNT));
    let ports = ports.filter(|port| {
        [0_u16, 10_000, 20_000]
            .iter()
            .all(|more| is_free(port + more))
    });
    let ports: Vec<u16> = ports.take(count).collect();
    assert_eq!(ports.len(), count, "not enough free ports");
    ports
}

pub fn boot(shards: usize) -> (ShardSet, u16) {
    let port = free_port();
    (run_server_for_test(port, shards), port)
}

/// `count` keys on each shard, those of shard 0 first.
pub fn keys_of_each_shard(shards: usize, count: usize) -> Vec<String> {
    let of_shard = |shard| {
        let names = (0..u32::MAX).map(|n| format!("key:{n}"));
        names.filter(move |key| Layout::ranges(shards).shard_of(key.as_bytes()) == shard)
    };
    (0..shards)
        .flat_map(|shard| of_shard(shard).take(count))
        .collect()
}

pub struct Client {
    stream: TcpStream,
    unread: Vec<u8>,
}

impl Client {
    pub async fn connect(port: u16) -> Self {
        for _ in 0..50 {
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)).await {
                stream.set_nodelay(true).unwrap();
                let unread = Vec::new();
                return Client { stream, unread };
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the server never came up on port {port}");
    }

    /// The same, but the port has to be open already.
    pub async fn connect_at_once(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).await;
        let stream = stream.expect("the port is not open");
        // This fails if the server has closed the connection by now.
        let _ = stream.set_nodelay(true);
        let unread = Vec::new();
        Client { stream, unread }
    }

    /// The same. `None`: the port is not open.
    pub async fn connect_if_open(port: u16) -> Option<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
        let _ = stream.set_nodelay(true);
        let unread = Vec::new();
        Some(Client { stream, unread })
    }

    /// The same, but the system keeps very little for this one that it has not read yet.
    pub async fn connect_with_little_room(port: u16) -> Self {
        // Only a server that is there already can be reached in this way.
        drop(Client::connect(port).await);
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let unread = Vec::new();
        Client { stream, unread }
    }

    /// Where the server sees this connection come from.
    pub fn addr(&self) -> String {
        self.stream.local_addr().unwrap().to_string()
    }

    /// Send these bytes, whatever they are.
    pub async fn send_bytes(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }

    /// The same, unless the server has closed the connection.
    pub async fn try_send_bytes(&mut self, bytes: &[u8]) -> bool {
        let sent = tokio::time::timeout(DEADLINE, self.stream.write_all(bytes)).await;
        sent.expect("the server does not take it").is_ok()
    }

    /// Send commands all at once, each written like `SET key value`.
    pub async fn send(&mut self, commands: impl IntoIterator<Item = impl AsRef<str>>) {
        self.send_bytes(&written(commands)).await;
    }

    /// The next reply, the way it is written ([`Reply`]).
    pub async fn reply(&mut self) -> String {
        self.value().await.to_string()
    }

    /// The next reply.
    pub async fn value(&mut self) -> Reply {
        self.value_in_time().await.expect("no reply")
    }

    /// The next reply, or `None` if it does not come within the [`DEADLINE`].
    pub async fn value_in_time(&mut self) -> Option<Reply> {
        loop {
            if let Some((reply, length)) = parse(&self.unread) {
                self.unread.drain(..length);
                return Some(reply);
            }
            let read = self.stream.read_buf(&mut self.unread);
            let read = tokio::time::timeout(DEADLINE, read).await.ok()?;
            assert_ne!(read.unwrap(), 0, "connection closed");
        }
    }

    /// The next bytes, as they are.
    pub async fn bytes(&mut self, count: usize) -> Vec<u8> {
        let mut bytes = std::mem::take(&mut self.unread);
        let reading = async {
            while bytes.len() < count {
                let read = self.stream.read_buf(&mut bytes).await;
                assert_ne!(read.unwrap(), 0, "connection closed");
            }
        };
        let in_time = tokio::time::timeout(DEADLINE, reading).await.is_ok();
        assert!(in_time, "only {} of {count} bytes", bytes.len());
        self.unread = bytes.split_off(count);
        bytes
    }

    pub async fn ask(&mut self, command: impl AsRef<str>) -> String {
        self.send([command]).await;
        self.reply().await
    }

    /// Send a command. `None`: the server has closed the connection without a reply.
    pub async fn ask_if_open(&mut self, command: impl AsRef<str>) -> Option<String> {
        if !self.try_send_bytes(&written([command])).await {
            return None;
        }
        loop {
            if let Some((reply, length)) = parse(&self.unread) {
                self.unread.drain(..length);
                return Some(reply.to_string());
            }
            let read = self.stream.read_buf(&mut self.unread);
            let read = tokio::time::timeout(DEADLINE, read).await;
            if !matches!(read.expect("no reply"), Ok(1..)) {
                return None;
            }
        }
    }

    /// Send a command that must not be refused. Returns the reply.
    pub async fn ask_well(&mut self, command: impl AsRef<str>) -> String {
        let reply = self.ask(&command).await;
        assert!(!reply.starts_with('-'), "{}: {reply}", command.as_ref());
        reply
    }

    /// One of the figures in a section of `INFO`.
    pub async fn figure(&mut self, section: &str, name: &str) -> usize {
        let info = self.ask(format!("INFO {section}")).await;
        let (_, count) = info.split_once(&format!("{name}:")).expect("it is there");
        let digits = count.split(|c: char| !c.is_ascii_digit()).next();
        digits.unwrap().parse().unwrap()
    }

    /// One of the figures in `INFO clients`.
    pub async fn about_clients(&mut self, name: &str) -> usize {
        self.figure("clients", name).await
    }

    /// How many clients of the server are waiting in a blocking command. One that has got its reply does
    /// not count any more.
    pub async fn waiting(&mut self) -> usize {
        self.about_clients("blocked_clients").await
    }

    /// Return once `count` clients are waiting.
    pub async fn until_waiting(&mut self, count: usize) {
        let mut found = self.waiting().await;
        let looking = async {
            while found != count {
                tokio::time::sleep(Duration::from_millis(1)).await;
                found = self.waiting().await;
            }
        };
        let in_time = tokio::time::timeout(DEADLINE, looking).await.is_ok();
        assert!(in_time, "{found} clients are waiting, not {count}");
    }

    /// Whether the server closes this connection, without another reply.
    pub async fn is_closed(&mut self) -> bool {
        let read = self.stream.read_buf(&mut self.unread);
        let read = tokio::time::timeout(DEADLINE, read).await;
        self.unread.is_empty() && matches!(read, Ok(Ok(0) | Err(_)))
    }

    /// The bytes until the server closes this connection.
    pub async fn all_bytes(mut self) -> Vec<u8> {
        let reading =
            async { while matches!(self.stream.read_buf(&mut self.unread).await, Ok(1..)) {} };
        let in_time = tokio::time::timeout(DEADLINE, reading).await.is_ok();
        assert!(
            in_time,
            "it is still open after {} bytes",
            self.unread.len()
        );
        self.unread
    }

    /// How many bytes there are until the server closes this connection.
    pub async fn bytes_to_the_end(self) -> usize {
        self.all_bytes().await.len()
    }

    /// Run `commands` in a `MULTI`, and return the reply to the `EXEC`.
    pub async fn transaction(&mut self, commands: &[impl AsRef<str>]) -> String {
        let commands = commands.iter().map(AsRef::as_ref);
        let sent = commands.len();
        self.send(std::iter::once("MULTI").chain(commands).chain(["EXEC"]))
            .await;
        assert_eq!(self.reply().await, "+OK");
        for _ in 0..sent {
            assert_eq!(self.reply().await, "+QUEUED");
        }
        self.reply().await
    }
}

/// Commands as they go to the server, each written like `SET key value`.
fn written(commands: impl IntoIterator<Item = impl AsRef<str>>) -> Vec<u8> {
    let mut bytes = String::new();
    for command in commands {
        let args: Vec<&str> = command.as_ref().split(' ').collect();
        write!(bytes, "*{}\r\n", args.len()).unwrap();
        for arg in args {
            write!(bytes, "${}\r\n{arg}\r\n", arg.len()).unwrap();
        }
    }
    bytes.into_bytes()
}

/// A reply. It is written like in the protocol, `+OK`, `:1`, `$value`, `$-1`, but an array like `[+OK :1]`,
/// a set like `[~ $a $b]`, and a push like `[> $message $channel $text]`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reply {
    One(String),
    Array(Vec<Reply>),
}

impl fmt::Display for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Reply::One(line) => f.write_str(line),
            Reply::Array(items) => {
                let items: Vec<String> = items.iter().map(ToString::to_string).collect();
                write!(f, "[{}]", items.join(" "))
            }
        }
    }
}

/// Read one reply from the start of `bytes`. Returns it with its length, or `None` if it is not all there
/// yet.
fn parse(bytes: &[u8]) -> Option<(Reply, usize)> {
    let line_end = bytes.windows(2).position(|pair| pair == b"\r\n")?;
    let line = std::str::from_utf8(&bytes[..line_end]).unwrap();
    let mut length = line_end + 2;
    let reply = match line.split_at(1) {
        ("+" | "-" | ":" | "_" | "," | "#", _) | (_, "-1") => Reply::One(line.to_owned()),
        (kind @ ("$" | "="), size) => {
            let from = length;
            length = from + size.parse::<usize>().unwrap() + 2;
            let value = bytes.get(from..length)?;
            // Not every value is text.
            let value = value[..value.len() - 2].escape_ascii();
            Reply::One(format!("{kind}{value}"))
        }
        (kind @ ("*" | "%" | ">" | "~"), size) => {
            let mut items = Vec::new();
            if matches!(kind, ">" | "~") {
                items.push(Reply::One(kind.to_owned()));
            }
            for _ in 0..size.parse::<usize>().unwrap() * if kind == "%" { 2 } else { 1 } {
                let (item, item_length) = parse(&bytes[length..])?;
                items.push(item);
                length += item_length;
            }
            Reply::Array(items)
        }
        _ => panic!("what is {line:?}?"),
    };
    Some((reply, length))
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Live upgrades of the real program (docs/design/LIVE_UPGRADE.md): a new process takes over from the running one,
//! and the clients of the server go on.

mod common;

use common::{Client, DEADLINE, run};
use ironcache::test_support::runtime;
use ironcache_env::{Clock as _, SystemEnv};
use ironcache_runtime::folder_lock::FolderLock;
use ironcache_runtime::test_ports::free_port;
use std::cell::Cell;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::UnixDatagram;
use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::rc::Rc;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::task::spawn_local;
use tokio::time::{sleep, timeout};

ironcache::also_with_io_uring!(a_new_process_takes_over);

const PROGRAM: &str = env!("CARGO_BIN_EXE_ironcache");

/// While something is waited for.
const LOOK: Duration = Duration::from_millis(10);

/// A server that is not in this process, and everything that takes over from it.
struct Server {
    command: Command,
    /// The process that was started last by this one, and not by another server.
    process: Option<Child>,
    /// They and all that they start belong to these process groups.
    groups: Vec<u32>,
    port: u16,
    metrics_port: u16,
    dir: PathBuf,
    /// How much of the log is old news.
    read: usize,
}

impl Server {
    /// Prepare one with a data dir, metrics, and a socket for live upgrades.
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("ic-live-{name}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        let (port, metrics_port) = (free_port(), free_port());
        let mut command = Command::new(dir.join("ironcache"));
        let log = std::fs::File::create(dir.join("log")).unwrap();
        command
            .args(["server", "--shards", "4", "--port", &port.to_string()])
            .args(["--metrics-addr", &format!("127.0.0.1:{metrics_port}")])
            .arg("--config")
            .arg(dir.join("config.toml"))
            .env("IRONCACHE_RUNTIME", runtime().name())
            .env("IRONCACHE_DATA_DIR", dir.join("data"))
            .env("IRONCACHE_HANDOFF_SOCKET", dir.join("socket"))
            // Whoever runs this test may be a service of systemd.
            .env_remove("INVOCATION_ID")
            .env_remove("SYSTEMD_EXEC_PID")
            .env_remove("NOTIFY_SOCKET")
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .process_group(0);
        let server = Server {
            command,
            process: None,
            groups: Vec::new(),
            port,
            metrics_port,
            dir,
            read: 0,
        };
        server.configure("");
        server.install();
        server
    }

    /// Write this into the configuration file.
    fn configure(&self, lines: &str) {
        std::fs::write(self.dir.join("config.toml"), lines).unwrap();
    }

    /// Install the program that these tests are about.
    fn install(&self) {
        let new = self.dir.join("new");
        std::os::unix::fs::symlink(PROGRAM, &new).unwrap();
        std::fs::rename(new, self.dir.join("ironcache")).unwrap();
    }

    /// Put a shell script in its place.
    fn install_script(&self, script: &str) {
        let new = self.dir.join("new");
        std::fs::write(&new, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&new, Permissions::from_mode(0o755)).unwrap();
        std::fs::rename(new, self.dir.join("ironcache")).unwrap();
    }

    /// Start it, and wait until it serves.
    async fn start(&mut self) {
        let process = self.command.spawn().unwrap();
        self.groups.push(process.id());
        self.process = Some(process);
        let connecting = async {
            while TcpStream::connect(("127.0.0.1", self.port)).await.is_err() {
                sleep(LOOK).await;
            }
        };
        let in_time = timeout(DEADLINE, connecting).await.is_ok();
        assert!(in_time, "it does not start:\n{}", self.log());
        assert_eq!(self.connect().await.ask("PING").await, "+PONG");
    }

    async fn connect(&self) -> Client {
        Client::connect_at_once(self.port).await
    }

    fn pid(&self) -> u32 {
        self.process.as_ref().unwrap().id()
    }

    /// Wait until the process that this one has started has ended.
    async fn end(&mut self) -> ExitStatus {
        let process = self.process.as_mut().unwrap();
        let ending = async {
            loop {
                if let Some(status) = process.try_wait().unwrap() {
                    return status;
                }
                sleep(LOOK).await;
            }
        };
        let ended = timeout(DEADLINE * 3, ending).await;
        ended.unwrap_or_else(|_| panic!("it does not end:\n{}", self.log()))
    }

    /// Wait until another process serves than `pid`. Returns that one.
    async fn successor_of(&self, pid: u32) -> u32 {
        let looking = async {
            loop {
                let info = self.connect().await.ask_if_open("INFO server").await;
                let serves = info.and_then(|info| {
                    let (_, rest) = info.split_once("process_id:")?;
                    rest.split('\\').next()?.parse().ok()
                });
                match serves {
                    Some(other) if other != pid => return other,
                    _ => sleep(LOOK).await,
                }
            }
        };
        let found = timeout(DEADLINE * 3, looking).await;
        found.unwrap_or_else(|_| panic!("no other process serves:\n{}", self.log()))
    }

    /// Wait until these processes are all that is left of everything that was started.
    async fn until_only(&mut self, expected: &[u32]) {
        let groups: Vec<String> = self.groups.iter().map(ToString::to_string).collect();
        let mut look = Command::new("pgrep");
        look.args(["-g", &groups.join(",")]);
        let mut found: Vec<u32> = Vec::new();
        for _ in 0..500 {
            // It stays in the list until somebody has asked how it has ended.
            let _ = self.process.as_mut().map(Child::try_wait);
            let pids = String::from_utf8(look.output().unwrap().stdout).unwrap();
            found = pids.lines().map(|pid| pid.parse().unwrap()).collect();
            if found == expected {
                return;
            }
            sleep(LOOK).await;
        }
        panic!("{found:?} instead of {expected:?}:\n{}", self.log());
    }

    /// Whether nobody uses this folder as a data dir.
    fn is_free(&self, folder: &str) -> bool {
        let lock = FolderLock::take(&self.dir.join(folder));
        lock.unwrap().is_some()
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap()
    }

    /// Wait for a line with `text` in the log, after the last one that this has found. Returns it.
    async fn next_line(&mut self, text: &str) -> String {
        let looking = async {
            loop {
                let log = self.log();
                let mut end = self.read;
                for line in log[self.read..].split_inclusive('\n') {
                    end += line.len();
                    if line.contains(text) && line.ends_with('\n') {
                        return (end, line.to_owned());
                    }
                }
                sleep(LOOK).await;
            }
        };
        let found = timeout(DEADLINE * 3, looking).await;
        let (end, line) =
            found.unwrap_or_else(|_| panic!("it does not say {text:?}:\n{}", self.log()));
        self.read = end;
        line
    }

    /// Wait until the metrics endpoint says that the server is ready.
    async fn until_ready(&self) {
        let looking = async {
            loop {
                if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", self.metrics_port)).await {
                    let request = b"GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n";
                    let mut answer = Vec::new();
                    let is_sent = stream.write_all(request).await.is_ok();
                    if is_sent
                        && stream.read_to_end(&mut answer).await.is_ok()
                        && answer.starts_with(b"HTTP/1.1 200")
                    {
                        return;
                    }
                }
                sleep(LOOK).await;
            }
        };
        let in_time = timeout(DEADLINE, looking).await.is_ok();
        assert!(in_time, "it does not get ready:\n{}", self.log());
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        for group in &self.groups {
            send_signal(-i32::try_from(*group).unwrap(), libc::SIGKILL);
        }
        if let Some(process) = &mut self.process {
            let _ = process.wait();
        }
        if std::thread::panicking() {
            println!("the log of the server:\n{}", self.log());
        }
        std::fs::remove_dir_all(&self.dir).ok();
    }
}

/// Send a signal to a process, or to the group of processes with the negative number.
fn send_signal(to: i32, signal: i32) {
    // SAFETY: kill(2) only takes these two numbers.
    unsafe {
        libc::kill(to, signal);
    }
}

fn signal(pid: u32, signal: i32) {
    send_signal(i32::try_from(pid).unwrap(), signal);
}

/// Have the process `pid` start a live upgrade.
fn upgrade(pid: u32) {
    signal(pid, libc::SIGUSR1);
}

/// Linux ends the process with the highest sum of this and its size if the memory runs out. Other systems do not say it.
fn oom_score_adj(pid: u32) -> Option<String> {
    let number = std::fs::read_to_string(format!("/proc/{pid}/oom_score_adj"));
    number.ok().map(|number| number.trim_end().to_owned())
}

/// Count `key` up, one command at a time, until it is time to `stop`. The next number is the only right reply,
/// whichever process it comes from: nothing is lost, and nothing is done twice. Returns how far this has come, and
/// the longest time without another number.
async fn count(port: u16, key: String, stop: Rc<Cell<bool>>) -> (usize, Duration) {
    let clock = SystemEnv::new();
    let mut client = Client::connect_at_once(port).await;
    let (mut count, mut longest) = (0, Duration::ZERO);
    let mut last = clock.now();
    while !stop.get() {
        match client.ask_if_open(format!("INCR {key}")).await {
            Some(reply) if reply.starts_with("-LOADING ") => sleep(LOOK / 10).await,
            Some(reply) => {
                count += 1;
                assert_eq!(reply, format!(":{count}"), "{key}");
                let now = clock.now();
                longest = longest.max(now.saturating_duration_since(last));
                last = now;
            }
            None => client = Client::connect_at_once(port).await,
        }
    }
    (count, longest)
}

/// Come in again and again to read something, until it is time to `stop`. Nobody is ever turned away. All that can
/// happen is that the old process ends right then.
async fn visit(port: u16, stop: Rc<Cell<bool>>) {
    while !stop.get() {
        let mut client = Client::connect_at_once(port).await;
        if let Some(reply) = client.ask_if_open("GET string:7").await {
            assert_eq!(reply, "$7");
        }
        sleep(LOOK).await;
    }
}

const KEYS_OF_EACH_TYPE: usize = 500;

/// Write some data of every type.
async fn write_data(client: &mut Client) {
    let commands = (0..KEYS_OF_EACH_TYPE).flat_map(|n| {
        [
            format!("SET string:{n} {n}"),
            format!("SET soon:{n} {n} EX 1000"),
            format!("RPUSH list:{n} a {n}"),
            format!("SADD set:{n} {n} b"),
            format!("HSET hash:{n} field {n}"),
            format!("ZADD zset:{n} {n} member"),
        ]
    });
    let mut commands: Vec<String> = commands.collect();
    commands.extend(["SELECT 1", "SET other 1", "SELECT 0"].map(str::to_owned));
    client.send(&commands).await;
    for command in commands {
        let reply = client.reply().await;
        assert!(!reply.starts_with('-'), "{command}: {reply}");
    }
}

/// Check that all of it is there.
async fn check_data(client: &mut Client) {
    for n in 0..KEYS_OF_EACH_TYPE {
        for (command, expected) in [
            (format!("GET string:{n}"), format!("${n}")),
            (format!("LRANGE list:{n} 0 -1"), format!("[$a ${n}]")),
            (format!("SMISMEMBER set:{n} {n} b c"), "[:1 :1 :0]".into()),
            (format!("HGET hash:{n} field"), format!("${n}")),
            (format!("ZSCORE zset:{n} member"), format!("${n}")),
        ] {
            assert_eq!(client.ask(&command).await, expected, "{command}");
        }
        let left = client.ask(format!("TTL soon:{n}")).await;
        let seconds: i32 = left[1..].parse().unwrap();
        assert!((900..=1000).contains(&seconds), "{left}");
    }
    for (command, expected) in [
        ("SELECT 1", "+OK"),
        ("GET other", "$1"),
        ("SELECT 0", "+OK"),
    ] {
        assert_eq!(client.ask(command).await, expected);
    }
}

/// Upgrade `server`, which was not started yet, while clients use it. `saves` tells whether it has a data dir.
async fn check_upgrade(mut server: Server, saves: bool) {
    server.start().await;
    let old = server.pid();
    let port = server.port;
    let mut idle = server.connect().await;
    write_data(&mut idle).await;
    let stop = Rc::new(Cell::new(false));
    let counters = (0..8).map(|n| spawn_local(count(port, format!("count:{n}"), Rc::clone(&stop))));
    let counters: Vec<_> = counters.collect();
    let visitor = spawn_local(visit(port, Rc::clone(&stop)));
    sleep(LOOK * 10).await;

    // The file of the program is another one by now.
    server.install_script(&format!("echo another version; exec {PROGRAM} \"$@\""));
    upgrade(old);
    let ended = server.end().await;
    assert!(ended.success(), "{ended}:\n{}", server.log());
    assert!(server.log().contains("another version"));
    // The new process knows what the old one has told it.
    assert!(!server.log().contains("unknown"), "{}", server.log());
    sleep(LOOK * 10).await;
    stop.set(true);
    visitor.await.unwrap();
    assert!(idle.is_closed().await);

    let new = server.successor_of(old).await;
    let mut client = server.connect().await;
    check_data(&mut client).await;
    let mut longest = Duration::ZERO;
    for (n, counter) in counters.into_iter().enumerate() {
        let (count, pause) = counter.await.unwrap();
        let there = client.ask(format!("GET count:{n}")).await;
        assert_eq!(there, format!("${count}"));
        longest = longest.max(pause);
    }
    println!("the longest pause of a client: {longest:?}");
    assert!(longest < Duration::from_secs(5), "{longest:?}");
    let keys = KEYS_OF_EACH_TYPE * 6 + 8;
    assert_eq!(client.ask("DBSIZE").await, format!(":{keys}"));
    server.until_ready().await;
    // Both have said so.
    for _ in [old, new] {
        server.next_line("ironcache: ready").await;
    }
    if !saves {
        return;
    }

    // It has saved everything that it has got, and it goes on with that.
    assert_ne!(client.ask("LASTSAVE").await, ":0");
    assert!(!server.is_free("data"));
    signal(new, libc::SIGKILL);
    assert!(client.is_closed().await);
    server.until_only(&[]).await;
    server.install();
    server.start().await;
    let mut client = server.connect().await;
    check_data(&mut client).await;
    assert_eq!(client.ask("DBSIZE").await, format!(":{keys}"));
    client.ask_well("SAVE").await;
}

#[test]
fn a_new_process_takes_over() {
    run(check_upgrade(Server::new("simple"), true));
}

#[test]
fn a_new_process_takes_over_what_is_in_memory_only() {
    let mut server = Server::new("memory");
    server.command.env_remove("IRONCACHE_DATA_DIR");
    run(check_upgrade(server, false));
}

/// The shards of such a node have other keys than those of a server that is alone.
#[test]
fn a_new_process_takes_over_a_node_of_a_cluster() {
    let server = Server::new("cluster");
    let id = "1".repeat(40);
    let config = format!(
        "cluster_enabled = true\n\
         cluster_announce_id = \"{id}\"\n\
         [[cluster_topology.nodes]]\n\
         id = \"{id}\"\n\
         host = \"127.0.0.1\"\n\
         port = {}\n\
         slots = [[0, 16383]]\n",
        server.port
    );
    server.configure(&config);
    run(check_upgrade(server, true));
}

#[test]
fn one_live_upgrade_can_follow_another() {
    run(async {
        let mut server = Server::new("again");
        server.start().await;
        write_data(&mut server.connect().await).await;
        let stop = Rc::new(Cell::new(false));
        let counter = count(server.port, "count".into(), Rc::clone(&stop));
        let counter = spawn_local(counter);
        let mut pid = server.pid();
        for _ in 0..3 {
            upgrade(pid);
            pid = server.successor_of(pid).await;
        }
        stop.set(true);
        let (count, _) = counter.await.unwrap();
        let mut client = server.connect().await;
        assert_eq!(client.ask("GET count").await, format!("${count}"));
        check_data(&mut client).await;
        server.until_only(&[pid]).await;
        assert!(!server.is_free("data"));

        // It stops like any other server.
        signal(pid, libc::SIGTERM);
        assert!(client.is_closed().await);
        server.next_line("everything is saved").await;
        server.until_only(&[]).await;
        assert!(server.is_free("data"));
        server.start().await;
        let mut client = server.connect().await;
        assert_eq!(client.ask("GET count").await, format!("${count}"));
    });
}

/// `systemctl kill` sends the signal to every process of the service that it finds, and the new one may be among them.
#[test]
fn a_signal_for_all_processes_does_not_end_the_new_one() {
    run(async {
        let mut server = Server::new("all");
        server.start().await;
        server.connect().await.ask_well("SET key 1").await;
        server.install_script(&format!("kill -USR1 $$; exec {PROGRAM} \"$@\""));
        let mut pid = server.pid();
        // The new process hears the next signal like the first one.
        for expected in [":2", ":3"] {
            upgrade(pid);
            pid = server.successor_of(pid).await;
            assert_eq!(server.connect().await.ask("INCR key").await, expected);
            server.until_only(&[pid]).await;
        }
    });
}

/// If there is not enough memory for two processes, the one that serves has to stay.
#[test]
fn a_new_process_is_the_first_to_go_until_it_serves() {
    run(async {
        let mut server = Server::new("first");
        server.start().await;
        let old = server.pid();
        let before = oom_score_adj(old);
        // The old one stands still until this has looked at the new one.
        server.install_script(&format!("sleep 1; exec {PROGRAM} \"$@\""));
        upgrade(old);
        let line = server.next_line("started the new process").await;
        signal(old, libc::SIGSTOP);
        let pid = line.trim_end().rsplit(|c: char| !c.is_ascii_digit()).next();
        let new = pid.unwrap().parse().unwrap();
        let looking = async {
            while oom_score_adj(new).is_some_and(|number| number != "1000") {
                sleep(LOOK).await;
            }
        };
        let in_time = timeout(DEADLINE, looking).await.is_ok();
        assert!(in_time, "it is {:?}", oom_score_adj(new));
        assert_eq!(oom_score_adj(new).is_some(), cfg!(target_os = "linux"));
        assert_eq!(oom_score_adj(old), before);

        signal(old, libc::SIGCONT);
        assert!(server.end().await.success(), "{}", server.log());
        assert_eq!(server.successor_of(old).await, new);
        assert_eq!(oom_score_adj(new), before);
    });
}

/// Only the folder that it uses belongs to it.
#[test]
fn a_new_process_can_have_another_data_dir() {
    run(async {
        let mut server = Server::new("folder");
        server.command.env_remove("IRONCACHE_DATA_DIR");
        let use_folder = |server: &Server, name| {
            let folder = server.dir.join(name);
            server.configure(&format!("data_dir = '{}'", folder.display()));
        };
        use_folder(&server, "data");
        server.start().await;
        server.connect().await.ask_well("SET key 1").await;
        use_folder(&server, "other");
        upgrade(server.pid());
        assert!(server.end().await.success(), "{}", server.log());
        assert_eq!(server.connect().await.ask("GET key").await, "$1");
        assert!(server.is_free("data") && !server.is_free("other"));
    });
}

#[test]
fn a_new_process_that_does_not_work_changes_nothing() {
    run(async {
        let mut server = Server::new("broken");
        server.configure("databases = 16");
        server.start().await;
        let pid = server.pid();
        let mut client = server.connect().await;
        client.ask_well("SET key 1").await;

        server.install_script("exit 7");
        upgrade(pid);
        let failure = server.next_line("this process goes on as before").await;
        assert!(failure.contains("exit status: 7"), "{failure}");
        server.install();
        server.configure("databases = 8");
        upgrade(pid);
        let failure = server.next_line("this process goes on as before").await;
        let why = "\"databases\" is 16 in the old process and 8 in this one";
        assert!(failure.contains(why), "{failure}");

        // Nobody has noticed anything, and nothing is left of them.
        assert_eq!(client.ask("INCR key").await, ":2");
        client.ask_well("SAVE").await;
        server.until_only(&[pid]).await;
        assert!(!server.dir.join("socket").exists());
        assert!(!server.is_free("data"));

        server.configure("databases = 16");
        upgrade(pid);
        assert!(server.end().await.success(), "{}", server.log());
        assert_eq!(server.connect().await.ask("INCR key").await, ":3");
    });
}

/// Whoever wants to stop the server does not have to wait for the end of a live upgrade.
#[test]
fn a_stop_ends_a_live_upgrade() {
    run(async {
        for with_a_signal in [true, false] {
            let mut server = Server::new("stop");
            server.start().await;
            let mut client = server.connect().await;
            client.ask_well("SET key 1").await;
            server.install_script("exec sleep 100");
            upgrade(server.pid());
            server.next_line("started the new process").await;

            if with_a_signal {
                signal(server.pid(), libc::SIGTERM);
            } else {
                client.send(["SHUTDOWN"]).await;
            }
            let ended = server.end().await;
            assert!(ended.success(), "{ended}:\n{}", server.log());
            server.until_only(&[]).await;
            server.install();
            server.start().await;
            assert_eq!(server.connect().await.ask("GET key").await, "$1");
        }
    });
}

/// systemd ends everything that is left of a service when its main process has ended. So it has to hear which
/// one that is now.
#[test]
fn systemd_hears_of_the_new_process() {
    run(async {
        for can_hear in [false, true] {
            let mut server = Server::new("systemd");
            // This is what systemd does for the first process of a service. The next one inherits the number.
            let number = "export SYSTEMD_EXEC_PID=$$";
            server.install_script(&format!("{number}; exec {PROGRAM} \"$@\""));
            let path = server.dir.join("notify");
            let systemd = UnixDatagram::bind(&path).unwrap();
            if can_hear {
                server.command.env("NOTIFY_SOCKET", &path);
            }
            server.start().await;
            let pid = server.pid();
            upgrade(pid);
            if !can_hear {
                let failure = server.next_line("this process goes on as before").await;
                assert!(failure.contains("NotifyAccess=main"), "{failure}");
                server.until_only(&[pid]).await;
                continue;
            }
            assert!(server.end().await.success(), "{}", server.log());
            let successor = server.successor_of(pid).await;
            let mut said = Vec::new();
            systemd.set_nonblocking(true).unwrap();
            let mut bytes = [0; 100];
            while let Ok(count) = systemd.recv(&mut bytes) {
                said.push(String::from_utf8(bytes[..count].to_vec()).unwrap());
            }
            assert_eq!(said, ["STATUS=".to_owned(), format!("MAINPID={successor}")]);
        }
    });
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A cluster with Raft whose nodes are processes of their own, so that they can be stopped and started again.

use super::cluster::{AGREEMENT, id, view, with_slots};
use super::{Client, ports_for_nodes};
use std::fmt::Write as _;
use std::fs::File;
use std::ops::Range;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_ironcache");

/// While something is waited for.
const LOOK: Duration = Duration::from_millis(20);

pub struct Processes {
    pub nodes: Vec<Node>,
    /// The files of all of them.
    pub dir: PathBuf,
    /// How they see the cluster when they have agreed for the first time ([`view`]).
    first_view: String,
}

pub struct Node {
    pub port: u16,
    metrics_port: u16,
    command: Command,
    process: Option<Child>,
}

impl Processes {
    /// Prepare one for each element of `nodes`: how many shards it has, and what slots at first. The lines in
    /// `settings` are in the configuration of each.
    pub fn new(name: &str, settings: &str, nodes: &[(usize, &[[u16; 2]])]) -> Self {
        let dir = std::env::temp_dir().join(format!("ic-nodes-{name}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        let ports = ports_for_nodes(nodes.len());
        let metrics_ports = ports_for_nodes(nodes.len());

        let mut topology = String::new();
        let mut views = Vec::new();
        for (node, (&(_, slots), port)) in nodes.iter().zip(&ports).enumerate() {
            let id = id(node);
            write!(
                topology,
                "[[cluster_topology.nodes]]\nid = {id:?}\nhost = \"127.0.0.1\"\nport = {port}\nslots = {slots:?}\n"
            )
            .unwrap();
            views.push(with_slots(node, slots));
        }

        let ports = ports.into_iter().zip(metrics_ports);
        let all = nodes.iter().zip(ports).enumerate();
        let all = all.map(|(node, (&(shards, _), (port, metrics_port)))| {
            let config = dir.join(format!("{node}.toml"));
            let (id, data) = (id(node), dir.join(node.to_string()));
            let data = data.display();
            let lines = format!(
                "bind = \"127.0.0.1\"\nport = {port}\nshards = {shards}\ndata_dir = \"{data}\"\n\
                 cluster_enabled = true\ncluster_mode = \"raft\"\ncluster_announce_id = {id:?}\n\
                 {settings}\n{topology}"
            );
            std::fs::write(&config, lines).unwrap();
            let log = File::create(dir.join(format!("{node}.log"))).unwrap();
            let mut command = Command::new(PROGRAM);
            command
                .args(["server", "--metrics-addr"])
                .arg(format!("127.0.0.1:{metrics_port}"))
                .arg("--config")
                .arg(config)
                // Whoever runs this test may be a service of systemd.
                .env_remove("INVOCATION_ID")
                .env_remove("SYSTEMD_EXEC_PID")
                .env_remove("NOTIFY_SOCKET")
                .stdin(Stdio::null())
                .stdout(log.try_clone().unwrap())
                .stderr(log);
            Node {
                port,
                metrics_port,
                command,
                process: None,
            }
        });
        Processes {
            nodes: all.collect(),
            dir,
            first_view: views.join(", "),
        }
    }

    /// Start all of them for the first time, and wait until they agree.
    pub async fn start(&mut self) {
        for node in &mut self.nodes {
            node.start();
        }
        self.until(&self.first_view).await;
    }

    /// Wait until every node sees the cluster like this ([`view`]).
    pub async fn until(&self, expected: &str) {
        self.until_one_of(0..self.nodes.len(), &[expected]).await;
    }

    /// Wait until all of these nodes see the cluster in the same way, and in one of these ([`view`]). Returns which one
    /// that is.
    pub async fn until_one_of(&self, nodes: Range<usize>, expected: &[&str]) -> usize {
        let mut views = Vec::new();
        let looking = async {
            loop {
                views.clear();
                for node in &self.nodes[nodes.clone()] {
                    views.push(match Client::connect_if_open(node.port).await {
                        Some(mut client) => view(&mut client).await,
                        None => "no answer".to_owned(),
                    });
                }
                let is_it = |expected: &&str| views.iter().all(|view| view == expected);
                if let Some(which) = expected.iter().position(is_it) {
                    return which;
                }
                tokio::time::sleep(LOOK).await;
            }
        };
        let in_time = tokio::time::timeout(AGREEMENT, looking).await;
        in_time.unwrap_or_else(|_| panic!("not one of {expected:?}, but {views:#?}"))
    }
}

impl Drop for Processes {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            if let Some(process) = &mut node.process {
                let _ = process.kill();
                let _ = process.wait();
            }
        }
        if std::thread::panicking() {
            for node in 0..self.nodes.len() {
                let log = std::fs::read_to_string(self.dir.join(format!("{node}.log")));
                println!("the log of node {node}:\n{}", log.unwrap_or_default());
            }
        }
        std::fs::remove_dir_all(&self.dir).ok();
    }
}

impl Node {
    pub fn start(&mut self) {
        assert!(self.process.is_none(), "it runs already");
        self.process = Some(self.command.spawn().unwrap());
    }

    /// Stop it, as the system does. It saves everything it has, and ends without an error.
    pub fn stop(&mut self) {
        self.signal(libc::SIGTERM);
        let process = self.process.as_mut().expect("it does not run");
        let status = (0..3_000).find_map(|_| {
            std::thread::sleep(LOOK);
            process.try_wait().unwrap()
        });
        assert!(status.expect("it does not end").success(), "{status:?}");
        self.process = None;
    }

    /// End it at once, as in a crash.
    pub fn kill(&mut self) {
        let mut process = self.process.take().expect("it does not run");
        process.kill().unwrap();
        process.wait().unwrap();
    }

    /// From now on it does nothing at all, but it does not end either.
    pub fn freeze(&mut self) {
        self.signal(libc::SIGSTOP);
    }

    /// It goes on after a [`Node::freeze`].
    pub fn thaw(&mut self) {
        self.signal(libc::SIGCONT);
    }

    fn signal(&self, signal: libc::c_int) {
        let process = self.process.as_ref().expect("it does not run");
        let pid = i32::try_from(process.id()).unwrap();
        // SAFETY: kill(2) only takes these two numbers.
        let sent = unsafe { libc::kill(pid, signal) };
        assert_eq!(sent, 0, "it has ended");
    }

    /// Connect with it as soon as that is possible.
    pub async fn client(&self) -> Client {
        let connecting = async {
            loop {
                if let Some(client) = Client::connect_if_open(self.port).await {
                    return client;
                }
                tokio::time::sleep(LOOK).await;
            }
        };
        let client = tokio::time::timeout(AGREEMENT, connecting).await;
        client.expect("it does not start")
    }

    /// What its metrics endpoint says when it is asked whether it is ready.
    pub async fn readiness(&self) -> String {
        let connecting = async {
            loop {
                if let Ok(stream) = TcpStream::connect(("127.0.0.1", self.metrics_port)).await {
                    return stream;
                }
                tokio::time::sleep(LOOK).await;
            }
        };
        let stream = tokio::time::timeout(AGREEMENT, connecting).await;
        let mut stream = stream.expect("it has no metrics");
        let request = b"GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n";
        stream.write_all(request).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        answer
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A cluster with Raft whose nodes are processes of their own, so that they can be stopped and started again.

use super::cluster::{AGREEMENT, copies, id, view, with_slots};
use super::{Client, free_port, port_for_node};
use std::fs::File;
use std::io::Write as _;
use std::ops::Range;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_ironcache");

/// What a node answers that is ready begins with this ([`Node::readiness`]).
pub const READY: &str = "HTTP/1.1 200 ";

/// While something is waited for.
const LOOK: Duration = Duration::from_millis(20);

pub struct Processes {
    pub nodes: Vec<Node>,
    /// The files of all of them.
    pub dir: PathBuf,
    /// How they see the cluster when they have agreed for the first time ([`view`]).
    first_view: String,
    /// These lines are in the configuration of each.
    settings: String,
    /// The part of the configuration that names the nodes with which the cluster begins.
    topology: String,
    /// Whether two servers may have the same id ([`Processes::copy`]).
    has_copy: bool,
}

/// This is in the log of a node that hears from two servers with one id.
pub const TWICE: &str = "raft: two servers run with the id of this node";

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
        let ports: Vec<u16> = nodes.iter().map(|_| port_for_node()).collect();
        let mut topology = String::new();
        let mut views = Vec::new();
        for (node, (&(_, slots), port)) in nodes.iter().zip(&ports).enumerate() {
            topology += &in_topology(node, *port, slots);
            views.push(with_slots(node, slots));
        }
        let mut cluster = Processes {
            nodes: Vec::new(),
            dir,
            first_view: views.join(", "),
            settings: settings.to_owned(),
            topology,
            has_copy: false,
        };
        for (&(shards, _), port) in nodes.iter().zip(ports) {
            cluster.prepare(shards, port, "");
        }
        cluster
    }

    /// The cluster begins with `replica`, which has no slots, as a replica of `primary`: all configurations say so.
    pub fn begins_as_replica(&mut self, replica: usize, primary: usize) {
        let entry = in_topology(replica, self.nodes[replica].port, &[]);
        let as_replica = format!("{entry}replica_of = {:?}\n", id(primary));
        for node in 0..self.nodes.len() {
            let config = std::fs::read_to_string(self.config(node)).unwrap();
            assert_eq!(config.matches(&entry).count(), 1);
            std::fs::write(self.config(node), config.replace(&entry, &as_replica)).unwrap();
        }
        self.topology = self.topology.replace(&entry, &as_replica);
        let [before, now] = [with_slots(replica, &[]), copies(replica, primary)];
        self.first_view = self.first_view.replace(&before, &now);
    }

    /// Prepare one more, with so many shards. The others hear of it when somebody tells them (`CLUSTER MEET`).
    pub fn add(&mut self, shards: usize) {
        self.add_together(&[shards]);
    }

    /// Prepare more than one, with so many shards. The configuration of each names all of them, whether the cluster lets
    /// them in or not.
    pub fn add_together(&mut self, shards: &[usize]) {
        let ports: Vec<u16> = shards.iter().map(|_| port_for_node()).collect();
        let nodes = (self.nodes.len()..).zip(&ports);
        let all: String = nodes
            .map(|(node, port)| in_topology(node, *port, &[]))
            .collect();
        for (&shards, port) in shards.iter().zip(ports) {
            self.prepare(shards, port, &all);
        }
    }

    /// Copy `node` with all its files, and only give the copy another port. Nobody else hears of that. Returns the number
    /// of the copy.
    pub fn copy(&mut self, node: usize) -> usize {
        let (copy, port) = (self.nodes.len(), port_for_node());
        let [from, to] = [node, copy].map(|node| self.dir.join(node.to_string()));
        std::fs::create_dir(&to).unwrap();
        for file in std::fs::read_dir(&from).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), to.join(file.file_name())).unwrap();
        }
        let config = std::fs::read_to_string(self.config(node)).unwrap();
        let [before, now] = [self.nodes[node].port, port].map(|port| format!("port = {port}\n"));
        let [from, to] = [from, to].map(|dir| format!("data_dir = \"{}\"\n", dir.display()));
        let config = config.replace(&before, &now).replace(&from, &to);
        std::fs::write(self.config(copy), config).unwrap();
        self.has_config(port);
        self.has_copy = true;
        copy
    }

    /// From its next start on, `node` has no files any more, and its configuration names nobody else. So it waits until a
    /// cluster lets it in.
    pub fn begins_anew(&self, node: usize) {
        let config = std::fs::read_to_string(self.config(node)).unwrap();
        let mut parts = config.split("[[cluster_topology");
        let before = parts.next().unwrap();
        let before = before.replace("_joining = false", "_joining = true");
        let port = format!("port = {}\n", self.nodes[node].port);
        let own = parts.find(|part| part.contains(&port)).unwrap();
        std::fs::write(self.config(node), before + "[[cluster_topology" + own).unwrap();
        self.loses_its_log(node);
    }

    /// From its next start on, the configuration of `node` names these, too.
    pub fn also_name(&self, node: usize, others: Range<usize>) {
        let mut config = File::options()
            .append(true)
            .open(self.config(node))
            .unwrap();
        for other in others {
            let more = in_topology(other, self.nodes[other].port, &[]);
            config.write_all(more.as_bytes()).unwrap();
        }
    }

    /// From its next start on, the configuration of `node` names only these, and no slots.
    pub fn names_only(&self, node: usize, nodes: Range<usize>) {
        let config = std::fs::read_to_string(self.config(node)).unwrap();
        let (before, _) = config.split_once("[[cluster_topology").unwrap();
        let mut config = before.to_owned();
        for node in nodes {
            config += &in_topology(node, self.nodes[node].port, &[]);
        }
        std::fs::write(self.config(node), config).unwrap();
    }

    /// `node` is started as a cluster of its own, which has all slots, and stopped again.
    pub async fn try_alone(&mut self, node: usize) {
        let config = self.config(node);
        let right = std::fs::read_to_string(&config).unwrap();
        let (its_own, _) = right.split_once("[[cluster_topology").unwrap();
        let its_own = its_own.replace("_joining = true", "_joining = false");
        let has_all = in_topology(node, self.nodes[node].port, &[[0, 16383]]);
        std::fs::write(&config, its_own + &has_all).unwrap();
        self.nodes[node].start();
        let mut client = self.nodes[node].client().await;
        let begins = async {
            while client.ask("SET a 1").await != "+OK" {
                tokio::time::sleep(LOOK).await;
            }
        };
        let in_time = tokio::time::timeout(AGREEMENT, begins).await;
        in_time.expect("it does not begin a cluster");
        drop(client);
        self.nodes[node].stop();
        std::fs::write(config, right).unwrap();
    }

    /// What `node` has said so far.
    pub fn log(&self, node: usize) -> String {
        std::fs::read_to_string(self.dir.join(format!("{node}.log"))).unwrap_or_default()
    }

    /// Start `node`, which cannot go on with its files. Returns what it says before it ends.
    pub fn refuses(&mut self, node: usize) -> String {
        let before = self.log(node).len();
        self.nodes[node].start();
        assert!(!self.nodes[node].end().success());
        self.log(node).split_off(before)
    }

    /// From its next start on, `node` has nothing of its log of the cluster any more. Its configuration is the same as before.
    pub fn loses_its_log(&self, node: usize) {
        for file in std::fs::read_dir(self.dir.join(node.to_string())).unwrap() {
            let file = file.unwrap();
            if file.file_name().to_string_lossy().contains("raft") {
                std::fs::remove_file(file.path()).unwrap();
            }
        }
    }

    /// From its next start on, `node` has no keys any more.
    pub fn loses_its_keys(&self, node: usize) {
        for file in std::fs::read_dir(self.dir.join(node.to_string())).unwrap() {
            let file = file.unwrap();
            if file.file_name().to_string_lossy().starts_with("dump") {
                std::fs::remove_file(file.path()).unwrap();
            }
        }
    }

    /// From their next start on, `one` has the files of `other`, and the other way round.
    pub fn mix_up(&self, one: usize, other: usize) {
        let [one, other, between] = [one.to_string(), other.to_string(), "between".to_owned()]
            .map(|name| self.dir.join(name));
        for (from, to) in [(&one, &between), (&other, &one), (&between, &other)] {
            std::fs::rename(from, to).unwrap();
        }
    }

    /// From its next start on, `node` is somewhere else. Only its own configuration says so.
    pub fn moves(&mut self, node: usize) {
        let config = std::fs::read_to_string(self.config(node)).unwrap();
        let (before, now) = (self.nodes[node].port, port_for_node());
        let [before, line] = [before, now].map(|port| format!("port = {port}\n"));
        assert_eq!(config.matches(&before).count(), 2);
        std::fs::write(self.config(node), config.replace(&before, &line)).unwrap();
        self.nodes[node].port = now;
    }

    /// From their next start on, all nodes are somewhere else, and all configurations say so.
    pub fn all_move(&mut self) {
        let mut configs: Vec<_> = (0..self.nodes.len())
            .map(|node| std::fs::read_to_string(self.config(node)).unwrap())
            .collect();
        for node in &mut self.nodes {
            let before = std::mem::replace(&mut node.port, port_for_node());
            let [before, now] = [before, node.port].map(|port| format!("port = {port}\n"));
            for config in &mut configs {
                *config = config.replace(&before, &now);
            }
        }
        for (node, config) in configs.iter().enumerate() {
            std::fs::write(self.config(node), config).unwrap();
        }
    }

    /// From its next start on, `node` is where `other` has been, which does not run any more. Only its own configuration says
    /// so. In there, `other` is where `node` has been.
    pub fn takes_the_address_of(&mut self, node: usize, other: usize) {
        let config = std::fs::read_to_string(self.config(node)).unwrap();
        let (its, others) = (self.nodes[node].port, self.nodes[other].port);
        let [is_its, is_others] = [its, others].map(|port| format!("port = {port}"));
        let lines = config.lines().map(|line| {
            let line = match line {
                _ if line == is_its => &is_others,
                _ if line == is_others => &is_its,
                _ => line,
            };
            format!("{line}\n")
        });
        std::fs::write(self.config(node), lines.collect::<String>()).unwrap();
        self.nodes[node].port = others;
    }

    /// From their next start on, the configuration of each node says that all of them are at this host.
    pub fn are_at(&self, host: &str) {
        for node in 0..self.nodes.len() {
            let config = std::fs::read_to_string(self.config(node)).unwrap();
            let lines = config.lines().map(|line| match line.split_once(" = ") {
                Some(("host", _)) => format!("host = {host:?}\n"),
                _ => format!("{line}\n"),
            });
            std::fs::write(self.config(node), lines.collect::<String>()).unwrap();
        }
    }

    /// From its next start on, `node` does not have to wait for a cluster that it joins. It asks the nodes in its
    /// configuration, and maybe it begins one with them.
    pub fn founds(&self, node: usize) {
        let config = std::fs::read_to_string(self.config(node)).unwrap();
        let [joins, founds] = [true, false].map(|joins| format!("cluster_raft_joining = {joins}"));
        std::fs::write(self.config(node), config.replace(&joins, &founds)).unwrap();
    }

    pub fn config(&self, node: usize) -> PathBuf {
        self.dir.join(format!("{node}.toml"))
    }

    /// `joins` is empty for the nodes with which the cluster begins, since the topology names them already.
    fn prepare(&mut self, shards: usize, port: u16, joins: &str) {
        let node = self.nodes.len();
        let config = self.config(node);
        let (id, data) = (id(node), self.dir.join(node.to_string()));
        let (data, is_joining) = (data.display(), !joins.is_empty());
        let (settings, topology) = (&self.settings, &self.topology);
        let lines = format!(
            "bind = \"127.0.0.1\"\nport = {port}\nshards = {shards}\ndata_dir = \"{data}\"\n\
             cluster_enabled = true\ncluster_mode = \"raft\"\ncluster_announce_id = {id:?}\n\
             cluster_raft_joining = {is_joining}\n{settings}\n{topology}{joins}"
        );
        std::fs::write(&config, lines).unwrap();
        self.has_config(port);
    }

    /// The configuration of the next node is there. It names this port.
    fn has_config(&mut self, port: u16) {
        let node = self.nodes.len();
        let config = self.config(node);
        let log = File::create(self.dir.join(format!("{node}.log"))).unwrap();
        let metrics_port = free_port();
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
        self.nodes.push(Node {
            port,
            metrics_port,
            command,
            process: None,
        });
    }

    /// Start all of them for the first time, and wait until they agree and are ready. A primary with replicas can have its
    /// slots for a moment before it serves them: it has to hear from the leader first that they are still its own.
    pub async fn start(&mut self) {
        for node in &mut self.nodes {
            node.start();
        }
        self.until(&self.first_view).await;
        for node in &self.nodes {
            node.until_readiness(READY).await;
        }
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

/// How the configuration names a node.
fn in_topology(node: usize, port: u16, slots: &[[u16; 2]]) -> String {
    let id = id(node);
    format!(
        "[[cluster_topology.nodes]]\nid = {id:?}\nhost = \"127.0.0.1\"\nport = {port}\nslots = {slots:?}\n"
    )
}

impl Drop for Processes {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            if let Some(process) = &mut node.process {
                let _ = process.kill();
                let _ = process.wait();
            }
        }
        let logs: Vec<_> = (0..self.nodes.len()).map(|node| self.log(node)).collect();
        std::fs::remove_dir_all(&self.dir).ok();
        if std::thread::panicking() {
            for (node, log) in logs.iter().enumerate() {
                println!("the log of node {node}:\n{log}");
            }
        } else if !self.has_copy {
            // A node that is started again is not a second one.
            let is_wrong = |log: &String| log.contains(TWICE);
            let wrong: Vec<_> = logs.into_iter().filter(is_wrong).collect();
            assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        }
    }
}

impl Node {
    pub fn start(&mut self) {
        assert!(self.process.is_none(), "it runs already");
        self.process = Some(self.command.spawn().unwrap());
    }

    /// Stop it, as the system does. It saves everything it has, and ends without an error.
    pub fn stop(&mut self) {
        self.is_to_stop();
        let status = self.end();
        assert!(status.success(), "{status}");
    }

    /// Tell it to stop, as the system does.
    pub fn is_to_stop(&self) {
        self.signal(libc::SIGTERM);
    }

    /// Wait until it has ended without an error. Other tasks of the test go on meanwhile.
    pub async fn until_stopped(&mut self) {
        let process = self.process.as_mut().expect("it does not run");
        let ending = async {
            loop {
                if let Some(status) = process.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(LOOK).await;
            }
        };
        let status = tokio::time::timeout(AGREEMENT, ending).await;
        let status = status.expect("it does not end");
        assert!(status.success(), "{status}");
        self.process = None;
    }

    /// Wait until it has ended.
    fn end(&mut self) -> ExitStatus {
        let process = self.process.as_mut().expect("it does not run");
        let status = (0..3_000).find_map(|_| {
            std::thread::sleep(LOOK);
            process.try_wait().unwrap()
        });
        self.process.take_if(|_| status.is_some());
        status.expect("it does not end")
    }

    /// End it at once, as in a crash.
    pub fn kill(&mut self) {
        let mut process = self.process.take().expect("it does not run");
        process.kill().unwrap();
        process.wait().unwrap();
    }

    /// From now on it does nothing at all, but it does not end either.
    pub fn freeze(&mut self) {
        let pid = self.signal(libc::SIGSTOP);
        // Its threads go on until each of them has noticed. Then the system says that it stands still.
        let mut status = 0;
        // SAFETY: waitpid(2) only writes to this number. It does not take a process away that has not ended.
        let changed = unsafe { libc::waitpid(pid, &raw mut status, libc::WUNTRACED) };
        assert!(changed == pid && libc::WIFSTOPPED(status), "it has ended");
    }

    /// It goes on after a [`Node::freeze`].
    pub fn thaw(&mut self) {
        self.signal(libc::SIGCONT);
    }

    /// Returns the number of the process.
    fn signal(&self, signal: libc::c_int) -> libc::pid_t {
        let process = self.process.as_ref().expect("it does not run");
        let pid = i32::try_from(process.id()).unwrap();
        // SAFETY: kill(2) only takes these two numbers.
        let sent = unsafe { libc::kill(pid, signal) };
        assert_eq!(sent, 0, "it has ended");
        pid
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
        self.page("readyz").await
    }

    /// Wait until its answer to this question has `expected` in it.
    pub async fn until_readiness(&self, expected: &str) {
        let mut answer = String::new();
        let asking = async {
            while !answer.contains(expected) {
                tokio::time::sleep(LOOK).await;
                answer = self.readiness().await;
            }
        };
        let in_time = tokio::time::timeout(AGREEMENT, asking).await;
        assert!(in_time.is_ok(), "{answer}");
    }

    /// A page of its metrics endpoint.
    pub async fn page(&self, name: &str) -> String {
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
        let request = format!("GET /{name} HTTP/1.1\r\nHost: localhost\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        answer
    }
}

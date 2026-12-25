// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the nodes of a cluster say about it, and how they are told to do something.

use std::io::{self, ErrorKind};
use std::time::Duration;

use ironcache_env::{Clock as _, Monotonic, SystemEnv};
use tokio::runtime::{Builder, Runtime};

use super::inventory::Target;
use super::programs::Installer;
use crate::upgrade::resp::{AskError, Connection};

/// A node, as another one or itself sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// What the cluster calls it.
    pub id: String,
    /// Its host and port.
    pub address: String,
    /// The id of the node that it copies.
    pub primary: Option<String>,
    /// The slots that it has, such as `0-100 102`.
    pub slots: String,
}

/// What a node says about itself and the cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    /// What the cluster calls it.
    pub id: String,
    /// Its version, without what does not matter ([`normalize_version`]).
    pub version: String,
    /// The version of the protocol with which it copies others and is copied. Old nodes do not say that.
    pub protocol: Option<u16>,
    /// Whether it has a complete copy of its primary, and is connected with it.
    pub has_copy: bool,
    /// The addresses of the replicas that are connected with it, and how many changes each of them lacks. `None`:
    /// the copy is not complete.
    pub replicas: Vec<(String, Option<u64>)>,
    /// All nodes, in the order of their ids.
    pub members: Vec<Member>,
    /// Whether it knows a leader. There is one if most of the nodes are connected.
    pub has_leader: bool,
}

impl Seen {
    /// From the replies to `INFO` and `CLUSTER NODES`.
    #[must_use]
    pub fn new(info: &str, nodes: &str) -> Self {
        let field = |name: &str| {
            let mut lines = info.lines();
            lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        };
        let changes = field("master_repl_offset").and_then(|count| count.parse().ok());
        let replicas = info.lines();
        let replicas = replicas.filter_map(|line| replica(line, changes?));
        let mut members: Vec<Member> = nodes.lines().filter_map(member).collect();
        members.sort_unstable_by(|one, other| one.id.cmp(&other.id));
        let with_flag = |flag: &str| nodes.lines().find(|line| has_flag(line, flag));
        let id = with_flag("myself").and_then(|line| line.split(' ').next());
        Self {
            id: id.unwrap_or_default().to_owned(),
            version: normalize_version(field("ironcache_version").unwrap_or_default()),
            protocol: field("replication_protocol").and_then(|version| version.parse().ok()),
            has_copy: field("master_link_status") == Some("up"),
            replicas: replicas.collect(),
            members,
            has_leader: with_flag("leader").is_some(),
        }
    }

    /// The node with this id, as this one sees it.
    #[must_use]
    pub fn member(&self, id: &str) -> Option<&Member> {
        self.members.iter().find(|member| member.id == id)
    }

    /// Whether both nodes see the same cluster. (Each of them may know the others under other addresses.)
    #[must_use]
    pub fn agrees_with(&self, other: &Self) -> bool {
        fn facts(seen: &Seen) -> impl Iterator<Item = (&str, Option<&str>, &str)> {
            let members = seen.members.iter();
            members.map(|one| (one.id.as_str(), one.primary.as_deref(), one.slots.as_str()))
        }
        facts(self).eq(facts(other))
    }

    /// How many changes the replica with this id lacks. `None` if it has no complete copy of this node, or is not
    /// connected with it.
    #[must_use]
    pub fn missing(&self, id: &str) -> Option<u64> {
        let address = &self.member(id)?.address;
        let mut replicas = self.replicas.iter();
        replicas.find(|(replica, _)| replica == address)?.1
    }
}

/// From a line of `CLUSTER NODES`:
/// `<id> <host>:<port>@<bus port> <flags> <id of the primary, or -> 0 0 0 connected <slots>...`.
fn member(line: &str) -> Option<Member> {
    let words: Vec<&str> = line.split(' ').collect();
    let [id, address, _, primary, _, _, _, _, slots @ ..] = words.as_slice() else {
        return None;
    };
    Some(Member {
        id: (*id).to_owned(),
        address: address.split_once('@')?.0.to_owned(),
        primary: (*primary != "-").then(|| (*primary).to_owned()),
        slots: slots.join(" "),
    })
}

/// Whether a line of `CLUSTER NODES` has this flag.
fn has_flag(line: &str, flag: &str) -> bool {
    let flags = line.split(' ').nth(2).unwrap_or_default();
    flags.split(',').any(|word| word == flag)
}

/// From a line of `INFO` such as `slave0:ip=10.0.0.2,port=6379,state=online,offset=95,lag=1`: where the replica is,
/// and how many of so many `changes` it lacks. (Its copy may not be complete.) `None` for other lines.
fn replica(line: &str, changes: u64) -> Option<(String, Option<u64>)> {
    let (number, facts) = line.strip_prefix("slave")?.split_once(':')?;
    let _: u32 = number.parse().ok()?;
    let fact = |name: &str| {
        let mut facts = facts.split(',');
        facts.find_map(|fact| fact.strip_prefix(name)?.strip_prefix('='))
    };
    let offset: u64 = fact("offset")?.parse().ok()?;
    let is_complete = fact("state")? == "online";
    let missing = is_complete.then(|| changes.saturating_sub(offset));
    Some((format!("{}:{}", fact("ip")?, fact("port")?), missing))
}

/// `version` without the `v` in front of its number, and without what comes after a `+`, which says how it was built.
#[must_use]
pub fn normalize_version(version: &str) -> String {
    let version = version.trim();
    let number = version.strip_prefix(['v', 'V']);
    let number = number.filter(|rest| rest.starts_with(|first: char| first.is_ascii_digit()));
    let version = number.unwrap_or(version);
    let version = version
        .split_once('+')
        .map_or(version, |(version, _)| version);
    version.trim_end().to_owned()
}

/// What an upgrade does with the nodes of a cluster. (Its tests have a made-up one.)
pub trait World {
    /// Ask `node` how it sees the cluster.
    ///
    /// # Errors
    /// If it does not say that.
    fn look(&mut self, node: &Target) -> Result<Seen, AskError>;

    /// Give `node` the new version, and wait until it runs again.
    ///
    /// # Errors
    /// If that fails.
    fn upgrade(&mut self, node: &Target) -> Result<(), String>;

    /// Let the clients of `node` wait with whatever they want to write, for so long or until
    /// [`Self::release_writes`]. When this is back, all that they have written before is done.
    ///
    /// # Errors
    /// If it is not certain that they do.
    fn hold_writes(&mut self, node: &Target, time: Duration) -> Result<(), AskError>;

    /// Let the clients of `node` go on.
    ///
    /// # Errors
    /// If it is not certain that they do.
    fn release_writes(&mut self, node: &Target) -> Result<(), AskError>;

    /// Wait until so many replicas have everything that `node` has had until now, but no longer than for this time.
    /// Returns how many replicas have it then.
    ///
    /// # Errors
    /// If `node` does not say that.
    fn wait_for_replicas(
        &mut self,
        node: &Target,
        count: usize,
        time: Duration,
    ) -> Result<usize, AskError>;

    /// Let `node` take the place of its primary, and wait for that no longer than for this time.
    ///
    /// # Errors
    /// If it does not, or if that is not certain.
    fn take_over(&mut self, node: &Target, time: Duration) -> Result<(), AskError>;

    /// The time, from any moment on.
    fn now(&self) -> Monotonic;

    /// Do nothing for so long.
    fn sleep(&mut self, time: Duration);
}

/// The real nodes.
pub struct Servers {
    runtime: Runtime,
    /// So long one of them may take for an answer.
    patience: Duration,
    installer: Installer,
    clock: SystemEnv,
}

impl Servers {
    /// They get the new version from this `installer`, and may take so long for an answer.
    ///
    /// # Errors
    /// If this process cannot open connections.
    pub fn new(patience: Duration, installer: Installer) -> io::Result<Self> {
        Ok(Self {
            runtime: Builder::new_current_thread().enable_all().build()?,
            patience,
            installer,
            clock: SystemEnv::new(),
        })
    }

    /// Connect with `node` and send it these commands. Returns the replies.
    fn ask<const N: usize>(
        &self,
        node: &Target,
        patience: Duration,
        commands: [&[&str]; N],
    ) -> Result<[String; N], AskError> {
        let all = async {
            let mut connection = Connection::open(&node.resp_addr, node.auth.as_deref()).await?;
            let mut replies = [const { String::new() }; N];
            for (reply, command) in replies.iter_mut().zip(commands) {
                *reply = connection.ask(command).await?;
            }
            Ok(replies)
        };
        let limited = async { tokio::time::timeout(patience, all).await };
        let replies = self.runtime.block_on(limited);
        replies.unwrap_or_else(|_| Err(io::Error::from(ErrorKind::TimedOut).into()))
    }
}

/// As commands want it. 0 would mean "without a limit" for some.
fn millis(time: Duration) -> String {
    time.as_millis().max(1).to_string()
}

impl World for Servers {
    fn look(&mut self, node: &Target) -> Result<Seen, AskError> {
        let commands: [&[&str]; 2] = [&["INFO"], &["CLUSTER", "NODES"]];
        let [info, nodes] = self.ask(node, self.patience, commands)?;
        Ok(Seen::new(&info, &nodes))
    }

    fn upgrade(&mut self, node: &Target) -> Result<(), String> {
        self.installer.run(node)
    }

    fn hold_writes(&mut self, node: &Target, time: Duration) -> Result<(), AskError> {
        let pause = ["CLIENT", "PAUSE", &millis(time), "WRITE"];
        self.ask(node, self.patience, [&pause]).map(|_ok| ())
    }

    fn release_writes(&mut self, node: &Target) -> Result<(), AskError> {
        let unpause = ["CLIENT", "UNPAUSE"];
        self.ask(node, self.patience, [&unpause]).map(|_ok| ())
    }

    fn wait_for_replicas(
        &mut self,
        node: &Target,
        count: usize,
        time: Duration,
    ) -> Result<usize, AskError> {
        let wait = ["WAIT", &count.to_string(), &millis(time)];
        let patience = time.saturating_add(self.patience);
        let [count] = self.ask(node, patience, [&wait])?;
        count.parse().map_err(|why| io::Error::other(why).into())
    }

    fn take_over(&mut self, node: &Target, time: Duration) -> Result<(), AskError> {
        let failover = ["CLUSTER", "FAILOVER"];
        let patience = time.min(self.patience);
        self.ask(node, patience, [&failover]).map(|_ok| ())
    }

    fn now(&self) -> Monotonic {
        self.clock.now()
    }

    fn sleep(&mut self, time: Duration) {
        std::thread::sleep(time);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_says_how_the_cluster_is() {
        let nodes = "bb 10.0.0.2:6379@16379 slave,leader aa 0 0 0 connected\n\
                     cc ::1:6379@16379 master - 0 0 0 connected\n\
                     aa a.example:6379@16379 myself,master - 0 0 0 connected 0-100 102\n\
                     nonsense\n";
        let member = |id: &str, address: &str, primary: Option<&str>, slots: &str| Member {
            id: id.to_owned(),
            address: address.to_owned(),
            primary: primary.map(str::to_owned),
            slots: slots.to_owned(),
        };
        let members = vec![
            member("aa", "a.example:6379", None, "0-100 102"),
            member("bb", "10.0.0.2:6379", Some("aa"), ""),
            member("cc", "::1:6379", None, ""),
        ];
        let info = "# Server\r\nredis_version:7.4.0\r\nironcache_version:v2.0.0+build.5\r\n\
                    replication_protocol:1\r\n\r\n# Replication\r\nrole:master\r\nconnected_slaves:3\r\n\
                    slave0:ip=10.0.0.2,port=6379,state=online,offset=95,lag=1\r\n\
                    slave1:ip=::1,port=6379,state=send_bulk,offset=0,lag=0\r\n\
                    slave2:ip=,port=0,state=online,offset=102,lag=0\r\n\
                    master_repl_offset:100\r\n";
        let seen = Seen::new(info, nodes);
        let replica = |address: &str, missing| (address.to_owned(), missing);
        let expected = Seen {
            id: "aa".to_owned(),
            version: "2.0.0".to_owned(),
            protocol: Some(1),
            has_copy: false,
            replicas: vec![
                replica("10.0.0.2:6379", Some(5)),
                replica("::1:6379", None),
                replica(":0", Some(0)),
            ],
            members,
            has_leader: true,
        };
        assert_eq!(seen, expected);
        assert_eq!(seen.missing("bb"), Some(5));
        assert_eq!(seen.missing("cc"), None, "its copy is not complete");
        assert_eq!(seen.missing("aa"), None, "it is no replica");
        assert_eq!(seen.missing("dd"), None, "there is no such node");

        // A replica of an old version, alone.
        let info = "ironcache_version:1.0.0\r\nrole:replica\r\nmaster_link_status:up\r\n\
                    slave_repl_offset:7\r\nslave_read_only:1\r\nmaster_repl_offset:7\r\n";
        let nodes = "bb 10.0.0.2:6379@16379 myself,slave aa 0 0 0 connected\n";
        let seen = Seen::new(info, nodes);
        assert_eq!((seen.id.as_str(), seen.version.as_str()), ("bb", "1.0.0"));
        assert_eq!((seen.protocol, seen.has_copy), (None, true));
        assert_eq!((seen.has_leader, seen.replicas), (false, vec![]));
        assert_eq!(Seen::new("", ""), Seen::default());
    }

    #[test]
    fn nodes_agree_if_they_see_the_same_nodes_in_the_same_roles() {
        let first = "aa h:1@10001 master - 0 0 0 connected 0-100\n\
                     bb h:2@10002 slave aa 0 0 0 connected\n";
        let seen = Seen::new("", first);
        for (what, instead, agrees) in [
            ("master", "myself,master,leader", true),
            ("h:1@10001", "other:7@10007", true),
            ("0-100", "0-101", false),
            ("bb", "cc", false),
            ("slave aa", "master -", false),
            ("bb h:2@10002 slave aa 0 0 0 connected\n", "", false),
        ] {
            let other = Seen::new("", &first.replace(what, instead));
            assert_eq!(seen.agrees_with(&other), agrees, "{instead:?}");
            assert_eq!(other.agrees_with(&seen), agrees, "{instead:?}");
        }
    }

    #[test]
    fn the_same_version_can_be_written_in_several_ways() {
        for version in [
            "1.2.3",
            "v1.2.3",
            " V1.2.3\r",
            "1.2.3+build.5",
            "v1.2.3 +x+y",
        ] {
            assert_eq!(normalize_version(version), "1.2.3");
        }
        for version in ["2026.1224.1", "1.2.3-rc.1", "vault", "v", ""] {
            assert_eq!(normalize_version(version), version);
        }
    }
}

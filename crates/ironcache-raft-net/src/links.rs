// SPDX-License-Identifier: MIT OR Apache-2.0
//! The way to each of the other nodes.
//!
//! A node does one thing after the other, in one loop ([`crate::RaftClusterBusNode::run`]). If this loop waited for
//! the network, a single node that hangs would stop everything: a leader that waits for a machine that has lost its
//! power sends nothing to the others either, and does not hear them. In a cluster of three nobody could take its place,
//! since it is one of the two that are left. So the loop never waits. For each of the other nodes there is a task with
//! a connection of its own, which gets what the loop has to say to that node.
//!
//! Nothing is kept for a node that can't be reached. Whatever still matters, Raft says again: with the next heartbeat,
//! or in the next election.
//!
//! # Where the other nodes are
//!
//! A node knows some of the others from its configuration, but not those that have joined later (`CLUSTER MEET`). The log
//! has the address of each of them ([`RaftClusterBusNode::endpoint_of`]). Every node has to be able to find them there, and
//! not only the one that has let them in: any node may have to lead the cluster, or need just this vote.

use core::time::Duration;

use ironcache_clusterbus::{
    BusError, ClusterSecurity, PeerConn, PeerEndpoint, Reply, bus_port, encode_command,
};
use ironcache_raft::{
    ConfigCmd, EntryPayload, LogEntry, NodeId, RaftMsg, RaftStorage, StateMachine,
};
use ironcache_runtime::Runtime;
use tokio::sync::mpsc;

use crate::{RAFTMSG, RaftClusterBusNode, Times, encode_raft_msg, node_id_from_announce};

/// So many messages can wait for one node. They go together as soon as the ones before them are confirmed, so there are
/// never many, unless the node hangs. Then it has no use for them any more when it is back.
const WAITING: usize = 128;

/// So long a node may take to confirm what it was sent. After that the connection counts as broken. A node that is so
/// slow is of no use for a decision anyway.
const PATIENCE: Duration = Duration::from_secs(2);

/// So many bytes may take a second longer. Only a node that was gone for long gets so many at once.
const BYTES_PER_SECOND: usize = 1024 * 1024;

/// How long to wait after an attempt that has failed.
pub(crate) const PAUSE: Duration = Duration::from_millis(100);

/// What did not work the last time. The next attempts fail for the same reason, many of them in a second, and the log is
/// to say it once.
#[derive(Default)]
pub(crate) struct Trouble(Option<String>);

impl Trouble {
    /// It did not work, for this reason. Whether the log has to say so.
    pub(crate) fn note(&mut self, why: &str) -> bool {
        let is_known = self.0.as_deref() == Some(why);
        if !is_known {
            self.0 = Some(why.to_owned());
        }
        !is_known
    }

    /// It works. Whether it did not before.
    pub(crate) fn end(&mut self) -> bool {
        self.0.take().is_some()
    }
}

impl<R, S, M> RaftClusterBusNode<R, S, M>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
    S: RaftStorage,
    M: StateMachine,
{
    /// Whether `node` has its part in the decisions of the cluster, or is about to get one.
    pub(crate) fn is_member(&self, node: NodeId) -> bool {
        self.raft.voters().contains(&node) || self.raft.learners().contains(&node)
    }

    /// Where `node` listens: as the configuration says, or as the cluster has agreed on when the node has joined.
    pub(crate) fn endpoint_of(&self, node: NodeId) -> Option<PeerEndpoint> {
        if let Some(endpoint) = self.peers.get(&node) {
            return Some(endpoint.clone());
        }
        let raft = &self.raft;
        // After a start, a node only knows what of its log is committed when somebody leads the cluster. But that may
        // take the vote of just this other node.
        let not_applied = || {
            let entries = raft.storage().entries_from(raft.last_applied() + 1);
            entries
                .iter()
                .rev()
                .find_map(|entry| address_in(entry, node))
        };
        let address = raft.state_machine().address_of(node);
        let (host, port) = address.or_else(not_applied)?;
        Some(PeerEndpoint::new(host, bus_port(port)))
    }

    /// Whether there is a way to `node`.
    pub(crate) fn can_reach(&self, node: NodeId) -> bool {
        self.endpoint_of(node).is_some() || self.links.contains_key(&node)
    }

    /// Send `msg` to `to`. It goes its way in the background, and nobody hears whether it arrives:
    /// Raft says again whatever still matters.
    pub(crate) fn send_to_peer(&mut self, to: NodeId, msg: &RaftMsg) {
        let times = self.times_for(to, msg, self.contact.now());
        // A node that was removed can come back at another address. But as long as nobody knows a new one, the old one is
        // right: `CLUSTER FORGET` removes a node from the table first, and only then it loses its vote.
        if let Some(endpoint) = self.endpoint_of(to) {
            let link = self.links.get(&to);
            if link.is_none_or(|link| link.node != endpoint) {
                let link = Link::new(&self.rt, endpoint, self.security.clone());
                self.links.insert(to, link);
            }
        }
        let Some(link) = self.links.get(&to) else {
            return;
        };
        // The RAFTMSG command: verb, OUR id as decimal, the encoded message bytes, the times.
        let self_id = self.raft.id().0.to_string();
        let encoded = encode_raft_msg(msg);
        let times = times.map(Times::to_bytes);
        let mut words: Vec<&[u8]> = vec![RAFTMSG, self_id.as_bytes(), &encoded];
        words.extend(times.as_ref().map(<[u8; Times::LEN]>::as_slice));

        link.send(encode_command(&words));
    }
}

/// The host and the port of `node` for clients, if this entry says so.
fn address_in(entry: &LogEntry, node: NodeId) -> Option<(String, u16)> {
    let EntryPayload::Config(command) = &entry.payload else {
        return None;
    };
    let is_it = |id: &str| node_id_from_announce(id) == node;
    match command {
        ConfigCmd::AddNode { id, host, port } if is_it(id) => Some((host.clone(), *port)),
        ConfigCmd::Form { nodes } => {
            let node = nodes.iter().find(|node| is_it(&node.id))?;
            Some((node.host.clone(), node.port))
        }
        _ => None,
    }
}

/// The way to one other node.
pub(crate) struct Link {
    node: PeerEndpoint,
    messages: mpsc::Sender<Vec<u8>>,
}

impl Link {
    /// Nothing happens until there is something to send.
    pub(crate) fn new<R>(rt: &R, node: PeerEndpoint, security: Option<ClusterSecurity>) -> Self
    where
        R: Runtime + Clone + 'static,
        R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
        R::Stream: Into<tokio::net::TcpStream>,
        R::Error: std::fmt::Display,
    {
        let (messages, waiting) = mpsc::channel(WAITING);
        let way = Way {
            rt: rt.clone(),
            node: node.clone(),
            security,
            waiting,
            connection: None,
        };
        rt.spawn_on_shard(way.run());
        Link { node, messages }
    }

    /// Send this command, which [`ironcache_clusterbus::encode_command`] has written, as soon as possible. Nobody hears
    /// of it if that does not work.
    pub(crate) fn send(&self, message: Vec<u8>) {
        // If too many wait already, this one is lost like any other that does not arrive.
        let _ = self.messages.try_send(message);
    }
}

/// The task of a [`Link`]. It ends with it.
struct Way<R: Runtime> {
    rt: R,
    /// The host is looked up again for every new connection: a node can come back with another address.
    node: PeerEndpoint,
    security: Option<ClusterSecurity>,
    waiting: mpsc::Receiver<Vec<u8>>,
    connection: Option<PeerConn<R>>,
}

impl<R> Way<R>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    async fn run(mut self) {
        let node = format!("{}:{}", self.node.host, self.node.port);
        let mut trouble = Trouble::default();
        while let Some(mut messages) = self.waiting.recv().await {
            let mut count = 1;
            while let Ok(message) = self.waiting.try_recv() {
                messages.extend(message);
                count += 1;
            }
            match self.pass_on(messages, count).await {
                Ok(()) => {
                    if trouble.end() {
                        tracing::info!(node, "raft cluster-bus: another node can be reached again");
                    }
                }
                Err(why) => {
                    if trouble.note(&why) {
                        tracing::warn!(
                            node,
                            why,
                            "raft cluster-bus: another node can't be reached"
                        );
                    }
                    self.rt.timer(PAUSE).await;
                    while self.waiting.try_recv().is_ok() {}
                }
            }
        }
    }

    /// Send these messages, and wait until the other node has confirmed all of them.
    async fn pass_on(&mut self, messages: Vec<u8>, count: usize) -> Result<(), String> {
        if let Some(connection) = self.connection.take() {
            match self.send_on(connection, messages.clone(), count).await {
                Ok(()) => return Ok(()),
                // It hangs, or is gone. The next messages find that out with another connection.
                Err(why @ BusError::NotInTime(..)) => return Err(why.to_string()),
                // Maybe the other node was started again since the last message, and that shows only now. So this is
                // no reason to give up on the messages: a vote that nobody is asked for costs a whole election. If it
                // was something else, some of them may arrive twice. Raft does not mind, and a change of the cluster
                // that is in the log twice, one right after the other, has no effect the second time.
                Err(_) => {}
            }
        }
        let connecting =
            PeerConn::connect_endpoint_secure(&self.rt, &self.node, self.security.as_ref());
        let connection = connecting.await.map_err(|why| match why {
            BusError::Secure(why) => format!("the handshake has failed: {why}"),
            why => why.to_string(),
        })?;
        let sent = self.send_on(connection, messages, count).await;
        sent.map_err(|why| why.to_string())
    }

    /// If all goes well, the connection is kept for the next messages.
    async fn send_on(
        &mut self,
        mut connection: PeerConn<R>,
        messages: Vec<u8>,
        count: usize,
    ) -> Result<(), BusError<R::Error>> {
        let longer = Duration::from_secs((messages.len() / BYTES_PER_SECOND) as u64);
        let patience = PATIENCE + longer;
        let confirmed = async {
            connection.send(&self.rt, messages).await?;
            for _ in 0..count {
                if !matches!(connection.reply(&self.rt).await?, Reply::Simple(_)) {
                    return Err(BusError::Protocol("a confirmation should be here"));
                }
            }
            Ok::<(), BusError<R::Error>>(())
        };
        tokio::select! {
            result = confirmed => result?,
            () = self.rt.timer(patience) => {
                return Err(BusError::NotInTime("confirmed what it was sent", patience));
            }
        }
        self.connection = Some(connection);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConfigSm, Event};
    use ironcache_cluster::SlotMap;
    use ironcache_env::{Monotonic, SystemEnv};
    use ironcache_raft::{MemStorage, RaftConfig, RaftNode};
    use ironcache_runtime::TokioRuntime;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    /// Longer than anything here should take.
    const LONG: Duration = Duration::from_secs(30);

    /// Run this where a link can have its task.
    fn run(test: impl Future<Output = ()>) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&rt, test);
    }

    fn name(node: u64) -> String {
        node.to_string().repeat(40)
    }

    fn id(node: u64) -> NodeId {
        node_id_from_announce(&name(node))
    }

    /// Node 1 of a cluster of two nodes, with this log.
    fn node_with(log: MemStorage) -> RaftClusterBusNode<TokioRuntime, MemStorage, ConfigSm> {
        let map = Arc::new(SlotMap::empty_self(&name(1), "one", 7001));
        let voters = BTreeSet::from([id(1), id(2)]);
        let config = RaftConfig::default();
        let raft = RaftNode::with_state_machine(id(1), voters, log, config, ConfigSm::new(map));
        let peers = BTreeMap::from([(id(2), PeerEndpoint::new("two", 17_002))]);
        RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), peers).0
    }

    /// Node 2 leads the cluster. It has written this command to its log as the entry `index`, and so many entries are
    /// committed.
    fn hears(
        node: &mut RaftClusterBusNode<TokioRuntime, MemStorage, ConfigSm>,
        (index, command): (u64, ConfigCmd),
        committed: u64,
    ) {
        let entry = LogEntry {
            term: 1,
            index,
            payload: EntryPayload::Config(command),
        };
        let msg = RaftMsg::AppendEntries {
            term: 1,
            leader: id(2),
            prev_log_index: index - 1,
            prev_log_term: u64::from(index > 1),
            entries: vec![entry],
            leader_commit: committed,
        };
        let (from, times) = (id(2), None);
        let event = Event::Inbound { from, msg, times };
        node.take(event, Monotonic::ZERO).unwrap();
        assert_eq!(node.raft.commit_index(), committed);
    }

    /// Node 3 has joined, and clients reach it at this port of `host`.
    fn joined(host: &str, port: u16) -> ConfigCmd {
        ConfigCmd::AddNode {
            id: name(3),
            host: host.to_owned(),
            port,
        }
    }

    #[test]
    fn a_node_that_has_joined_can_be_found_by_everybody() {
        let mut node = node_with(MemStorage::new());
        let two = PeerEndpoint::new("two", 17_002);
        assert_eq!(node.endpoint_of(id(2)), Some(two.clone()));
        assert_eq!(node.endpoint_of(id(3)), None);

        // This is enough to answer it, whether it is committed or not.
        let three = Some(PeerEndpoint::new("three", 17_003));
        hears(&mut node, (1, joined("three", 7003)), 0);
        assert_eq!(node.endpoint_of(id(3)), three);
        assert_eq!(node.endpoint_of(id(4)), None);
        let mut again = node_with(node.raft.storage().clone());
        assert_eq!(again.endpoint_of(id(3)), three);
        for node in [&mut node, &mut again] {
            // Another address does not change anything as long as the node is known.
            hears(node, (2, joined("elsewhere", 9003)), 2);
            assert_eq!(node.endpoint_of(id(3)), three);
            hears(node, (3, ConfigCmd::RemoveNode { id: name(3) }), 3);
            assert_eq!(node.endpoint_of(id(3)), None);
            hears(node, (4, joined("elsewhere", 9003)), 4);
            let elsewhere = PeerEndpoint::new("elsewhere", 19_003);
            assert_eq!(node.endpoint_of(id(3)), Some(elsewhere));
            // The configuration comes first.
            assert_eq!(node.endpoint_of(id(2)), Some(two.clone()));
        }
    }

    #[test]
    fn a_node_that_was_removed_can_come_back_at_another_address() {
        run(async {
            let mut node = node_with(MemStorage::new());
            let msg = RaftMsg::PreVoteResp {
                term: 1,
                vote_granted: true,
            };
            let from = id(1).0.to_string();
            let expected = encode_command(&[RAFTMSG, from.as_bytes(), &encode_raft_msg(&msg)]);
            for index in [1, 3] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                // Its clients use another port than the other nodes.
                let port = listener.local_addr().unwrap().port() - 10_000;
                hears(&mut node, (index, joined("127.0.0.1", port)), index);
                node.send_to_peer(id(3), &msg);
                let mut stream = accept(&listener).await;
                // It may have a vote for a little longer than it is known.
                let removed = ConfigCmd::RemoveNode { id: name(3) };
                hears(&mut node, (index + 1, removed), index + 1);
                assert!(node.can_reach(id(3)));
                node.send_to_peer(id(3), &msg);
                for _ in 0..2 {
                    let mut received = vec![0; expected.len()];
                    timeout(LONG, stream.read_exact(&mut received))
                        .await
                        .expect("nothing comes")
                        .unwrap();
                    assert_eq!(received, expected);
                    confirm(&mut stream, 1).await;
                }
            }
            assert!(!node.can_reach(id(4)));
        });
    }

    /// Another node, and the way to it.
    async fn another_node() -> (TcpListener, Link) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let node = PeerEndpoint::new("127.0.0.1", port);
        let link = Link::new(&TokioRuntime::new(), node, None);
        (listener, link)
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        let (stream, _) = timeout(LONG, listener.accept())
            .await
            .expect("nobody connects")
            .unwrap();
        stream
    }

    fn message(number: usize) -> Vec<u8> {
        // All of them have the same length.
        encode_command(&[format!("{number:04}").as_bytes()])
    }

    /// The numbers of the next messages, so many of them.
    async fn numbers(stream: &mut TcpStream, count: usize) -> Vec<usize> {
        let mut numbers = Vec::new();
        for _ in 0..count {
            let mut one = message(0);
            timeout(LONG, stream.read_exact(&mut one))
                .await
                .expect("nothing comes")
                .unwrap();
            let text = String::from_utf8(one).unwrap();
            numbers.push(text.lines().last().unwrap().parse().unwrap());
        }
        numbers
    }

    async fn confirm(stream: &mut TcpStream, count: usize) {
        stream.write_all(&b"+OK\r\n".repeat(count)).await.unwrap();
    }

    #[test]
    fn the_log_says_once_what_is_wrong() {
        let mut trouble = Trouble::default();
        assert!(!trouble.end());
        assert!(trouble.note("a"));
        assert!(!trouble.note("a"));
        assert!(trouble.note("b"));
        assert!(trouble.end());
        assert!(!trouble.end());
        assert!(trouble.note("b"));
    }

    #[test]
    fn what_has_come_together_arrives_in_one_piece_and_in_order() {
        run(async {
            let (listener, link) = another_node().await;
            for number in 0..5 {
                link.send(message(number));
            }
            let mut stream = accept(&listener).await;
            assert_eq!(numbers(&mut stream, 5).await, [0, 1, 2, 3, 4]);
            // These wait until the first ones are confirmed.
            link.send(message(5));
            link.send(message(6));
            confirm(&mut stream, 5).await;
            assert_eq!(numbers(&mut stream, 2).await, [5, 6]);
        });
    }

    #[test]
    fn a_node_that_was_started_again_misses_nothing() {
        run(async {
            let (listener, link) = another_node().await;
            for number in 0..3 {
                link.send(message(number));
                let mut stream = accept(&listener).await;
                assert_eq!(numbers(&mut stream, 1).await, [number]);
                confirm(&mut stream, 1).await;
                // The next message is confirmed on this connection first, so this one was, too.
                link.send(message(100 + number));
                assert_eq!(numbers(&mut stream, 1).await, [100 + number]);
                confirm(&mut stream, 1).await;
            }
        });
    }

    #[test]
    fn a_node_that_hangs_gets_what_is_new_when_it_is_back() {
        run(async {
            let (listener, link) = another_node().await;
            link.send(message(0));
            // It takes the connection, and the message, and nothing more happens.
            let mut hanging = accept(&listener).await;
            assert_eq!(numbers(&mut hanging, 1).await, [0]);
            for number in 1..1_000 {
                link.send(message(number));
            }
            // The other end gives up.
            let mut rest = Vec::new();
            let end = timeout(LONG, hanging.read_to_end(&mut rest)).await;
            end.expect("the connection is still open").unwrap();
            assert!(rest.is_empty(), "{rest:?}");

            // What had to wait is old by then. From now on it gets everything again.
            let mut next = 1_000;
            let mut stream = loop {
                link.send(message(next));
                next += 1;
                if let Ok(accepted) = timeout(PAUSE, listener.accept()).await {
                    break accepted.unwrap().0;
                }
            };
            let first = numbers(&mut stream, 1).await;
            assert!((1_000..next).contains(&first[0]), "{first:?} of {next}");
        });
    }
}

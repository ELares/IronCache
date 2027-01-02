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
//! Every node has to find all the others: any of them may have to lead the cluster one day, or need just this vote. There are
//! three ways to know where a node is ([`RaftClusterBusNode::places_of`]):
//!
//! - It says so itself, with every message ([`Envelope`]). But until it does, after a start for example, nobody knows. If it
//!   has moved, that is also how the rest of the cluster hears of it ([`RaftHandle::addresses`](crate::RaftHandle::addresses)).
//! - The configuration has the nodes with which the cluster has begun. It is as old as the last start.
//! - The log has the address of each node that has joined later (`CLUSTER MEET`), once it has arrived here.
//!
//! None of them is always right, so they are tried one after the other, until there is an answer from the right node.

use core::time::Duration;
use std::cell::RefCell;
#[cfg(feature = "tls")]
use std::net::IpAddr;
use std::rc::Rc;

use ironcache_clusterbus::{
    BusError, ClusterSecurity, PeerConn, PeerEndpoint, Reply, bus_port, encode_command,
};
use ironcache_env::{Clock as _, Monotonic, SystemEnv};
use ironcache_raft::{
    ConfigCmd, EntryPayload, LogEntry, NodeId, RaftMsg, RaftStorage, StateMachine,
};
use ironcache_runtime::Runtime;
use tokio::sync::mpsc;

use crate::envelope::cluster_of;
use crate::{
    Address, Envelope, RAFTMSG, RaftClusterBusNode, encode_raft_msg, node_id_from_announce,
};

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

/// A node remembers of so many others what they have said about their address, or why they were refused. There are never so
/// many in a cluster, but anybody could say something, or come.
const MOST_TOLD: usize = 1_000;

/// What a node has said about its address is only looked at for so long, unless there is no other way to find it. The leader hears
/// from all others many times in that time, and they from the leader.
const LATELY: Duration = Duration::from_secs(5);

/// If a reason comes up again after so long, that is worth a line in the log: it was something else, or nothing, in between.
const A_WHILE: Duration = Duration::from_secs(60);

/// Something can go wrong for so many reasons in turn, and the log still names each of them only once.
const MOST_REASONS: usize = 10;

/// What a node has said last about where it is.
#[derive(Debug)]
pub(crate) struct Told {
    address: Address,
    at: Monotonic,
}

/// Where a node with this address listens for the others.
pub(crate) fn bus_of((host, port): &Address) -> PeerEndpoint {
    PeerEndpoint::new(host.clone(), bus_port(*port))
}

/// Why something has not worked lately, and when that was the reason for the last time. The next attempts fail as well, many
/// of them in a second, and the log is to name each reason once. They may take turns: if a machine is gone, there is no answer
/// at one time, and at the next the system says at once that there is no way to it.
#[derive(Default)]
pub struct Trouble(Vec<(String, Monotonic)>);

impl Trouble {
    /// It did not work now, for this reason. Whether the log has to say so.
    pub fn note(&mut self, why: &str, now: Monotonic) -> bool {
        let place = self.0.iter().position(|(reason, _)| reason == why);
        let last = place.map(|place| self.0.remove(place).1);
        if self.0.len() == MOST_REASONS {
            self.0.remove(0);
        }
        self.0.push((why.to_owned(), now));
        last.is_none_or(|last| now.saturating_duration_since(last) >= A_WHILE)
    }

    /// It works. Whether it did not before.
    pub fn end(&mut self) -> bool {
        !std::mem::take(&mut self.0).is_empty()
    }
}

/// The same for the connections of others, whoever they are, for each address.
#[cfg(feature = "tls")]
#[derive(Default)]
pub(crate) struct Refused(std::collections::BTreeMap<IpAddr, Trouble>);

#[cfg(feature = "tls")]
impl Refused {
    /// The connection from this address is of no use, for this reason. Whether the log has to say so.
    pub(crate) fn note(&mut self, from: IpAddr, why: &str, now: Monotonic) -> bool {
        if self.0.len() >= MOST_TOLD && !self.0.contains_key(&from) {
            self.0.clear();
        }
        self.0.entry(from).or_default().note(why, now)
    }

    /// A node at this address has come in.
    pub(crate) fn end(&mut self, from: IpAddr) {
        self.0.remove(&from);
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
        self.raft.members().has(node)
    }

    /// `node` has just said that this is its address.
    pub(crate) fn note_address(&mut self, node: NodeId, address: Address, at: Monotonic) {
        if self.told.len() >= MOST_TOLD && !self.told.contains_key(&node) {
            // The right ones are here again with their next message.
            self.told.clear();
            let mut links = core::mem::take(&mut self.links);
            links.retain(|&node, _| self.is_member(node));
            self.links = links;
        }
        self.told.insert(node, Told { address, at });
    }

    /// What the others have said about their addresses, all those from which this node has heard lately.
    pub(crate) fn addresses(&self, now: Monotonic) -> Vec<(NodeId, Address)> {
        let told = self.told.iter();
        let lately = told.filter(|(_, told)| now.saturating_duration_since(told.at) <= LATELY);
        let addresses = lately.map(|(&node, told)| (node, told.address.clone()));
        addresses.collect()
    }

    /// Where `node` can be, what is most likely first: where it says itself, where the configuration says, and what the
    /// cluster has agreed on when it has joined.
    pub(crate) fn places_of(&self, node: NodeId) -> Vec<PeerEndpoint> {
        let raft = &self.raft;
        // After a start, a node only knows what of its log is committed when somebody leads the cluster. But that may
        // take the vote of just this other node.
        let not_applied = raft.storage().entries_from(raft.last_applied() + 1);
        let joined = not_applied
            .iter()
            .rev()
            .map(|entry| address_in(entry, node));
        let joined = joined.chain([raft.state_machine().address_of(node)]);
        let joined = joined.flatten().map(|address| bus_of(&address));

        let mut places = Vec::new();
        let told = self.told.get(&node).map(|told| bus_of(&told.address));
        let known = told.into_iter().chain(self.peers.get(&node).cloned());
        for place in known.chain(joined) {
            if !places.contains(&place) {
                places.push(place);
            }
        }
        places
    }

    /// The same, and where the others say that it is, if this node has asked them.
    pub(crate) fn all_places_of(&self, node: NodeId) -> Vec<PeerEndpoint> {
        let mut places = self.places_of(node);
        for place in self.roll_call.iter().flat_map(|call| call.places_of(node)) {
            if !places.contains(place) {
                places.push(place.clone());
            }
        }
        places
    }

    /// Whether there is a way to `node`.
    pub(crate) fn can_reach(&self, node: NodeId) -> bool {
        self.links.contains_key(&node) || !self.places_of(node).is_empty()
    }

    /// What goes with `msg` to `to`.
    pub(crate) fn envelope_for(&self, to: NodeId, msg: &RaftMsg, now: Monotonic) -> Envelope {
        let times = self.times_for(to, msg, now);
        Envelope {
            to: Some(to),
            address: self.address.clone(),
            silent: self.silent_with(msg, &times, now),
            down: self.down_with(msg),
            times: Some(times),
            cluster: cluster_of(&self.raft, msg, self.asked),
            life: Some(self.life),
            postmark: None,
        }
    }

    /// This node has not taken what `node` has sent, because of the cluster that it is about. If `node` belongs to another
    /// one, the log says so, once for each cluster that `node` names. If not, it was only the late answer to an old question.
    pub(crate) fn note_stranger(&mut self, node: NodeId, envelope: &Envelope) {
        let own = self.raft.cluster();
        let Some((own, other)) = own.zip(envelope.other_cluster(own)) else {
            return;
        };
        if self.strangers.len() >= MOST_TOLD || !self.strangers.insert((node, other)) {
            return;
        }
        let address = envelope.address.as_ref();
        let address = address.map(|(host, port)| format!("{host}:{port}"));
        tracing::warn!(
            node = %format_args!("{:016x}", node.0),
            address,
            its_cluster = %format_args!("{other:016x}"),
            this_cluster = %format_args!("{own:016x}"),
            "raft cluster-bus: a node of another cluster sends messages to this one, which does not take them"
        );
    }

    /// Send `msg` to `to`. It goes its way in the background, and nobody hears whether it arrives:
    /// Raft says again whatever still matters.
    pub(crate) fn send_to_peer(&mut self, to: NodeId, msg: &RaftMsg) {
        let places = self.places_of(to);
        if let Some(link) = self.links.get(&to) {
            // `CLUSTER FORGET` removes a node from the table first, and only then it loses its vote. So as long as nobody
            // knows where it is now, the last thing that somebody knew is right.
            if !places.is_empty() {
                link.places.replace(places);
            }
        } else if !places.is_empty() {
            let link = Link::new(&self.rt, places, self.security.clone());
            self.links.insert(to, link);
        }
        let Some(link) = self.links.get(&to) else {
            return;
        };
        let self_id = self.raft.id().0.to_string();
        let encoded = encode_raft_msg(msg);
        let envelope = self.envelope_for(to, msg, self.contact.now()).to_bytes();
        link.send(encode_command(&[
            RAFTMSG,
            self_id.as_bytes(),
            &encoded,
            &envelope,
        ]));
    }
}

/// The address of `node`, if this entry says it.
fn address_in(entry: &LogEntry, node: NodeId) -> Option<Address> {
    let EntryPayload::Config(command) = &entry.payload else {
        return None;
    };
    let is_it = |id: &str| node_id_from_announce(id) == node;
    match command {
        ConfigCmd::AddNode { id, host, port } | ConfigCmd::SetAddress { id, host, port }
            if is_it(id) =>
        {
            Some((host.clone(), *port))
        }
        ConfigCmd::Form { nodes } => {
            let node = nodes.iter().find(|node| is_it(&node.id))?;
            Some((node.host.clone(), node.port))
        }
        _ => None,
    }
}

/// The way to one other node.
pub(crate) struct Link {
    /// Where the node can be. The task looks here whenever it needs a new connection.
    places: Rc<RefCell<Vec<PeerEndpoint>>>,
    messages: mpsc::Sender<Vec<u8>>,
}

impl Link {
    /// The way to a node that is at one of these places. Nothing happens until there is something to send.
    pub(crate) fn new<R>(
        rt: &R,
        places: Vec<PeerEndpoint>,
        security: Option<ClusterSecurity>,
    ) -> Self
    where
        R: Runtime + Clone + 'static,
        R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
        R::Stream: Into<tokio::net::TcpStream>,
        R::Error: std::fmt::Display,
    {
        let (messages, waiting) = mpsc::channel(WAITING);
        let places = Rc::new(RefCell::new(places));
        let way = Way {
            rt: rt.clone(),
            places: Rc::clone(&places),
            last: None,
            security,
            waiting,
            connection: None,
        };
        rt.spawn_on_shard(way.run());
        Link { places, messages }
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
    /// Where the node can be. A host is looked up again for every new connection: a node can come back with another
    /// address.
    places: Rc<RefCell<Vec<PeerEndpoint>>>,
    /// Where it was the last time.
    last: Option<PeerEndpoint>,
    security: Option<ClusterSecurity>,
    waiting: mpsc::Receiver<Vec<u8>>,
    /// To the node at that place.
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
        let clock = SystemEnv::new();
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
                        let node = self.name();
                        tracing::info!(node, "raft cluster-bus: another node can be reached again");
                    }
                }
                Err(why) => {
                    if trouble.note(&why, clock.now()) {
                        let node = self.name();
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
        // If the place is not among them any more, the node is somewhere else now.
        let is_there = |last| self.places.borrow().contains(last);
        let is_there = self.last.as_ref().is_some_and(is_there);
        let connection = self.connection.take().filter(|_| is_there);
        if let Some(connection) = connection {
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
        let places = self.places_in_order();
        let is_only = places.len() == 1;
        let mut failed = Vec::new();
        for place in places {
            match self.try_at(&place, messages.clone(), count).await {
                Ok(()) => {
                    self.last = Some(place);
                    return Ok(());
                }
                // The log names the node anyway.
                Err(why) if is_only => failed.push(why),
                Err(why) => failed.push(format!("{place}: {why}")),
            }
        }
        Err(failed.join("; "))
    }

    /// Where the node can be. Where it was the last time, it most likely is again.
    fn places_in_order(&self) -> Vec<PeerEndpoint> {
        let mut places = self.places.borrow().clone();
        places.sort_by_key(|place| Some(place) != self.last.as_ref());
        places
    }

    /// What the log calls the node.
    fn name(&self) -> String {
        let places = self.places_in_order();
        places.first().map_or_else(String::new, ToString::to_string)
    }

    /// Send these messages to the node if it is at this place.
    async fn try_at(
        &mut self,
        place: &PeerEndpoint,
        messages: Vec<u8>,
        count: usize,
    ) -> Result<(), String> {
        let connecting = PeerConn::connect_endpoint_secure(&self.rt, place, self.security.as_ref());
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
                match connection.reply(&self.rt).await? {
                    Reply::Simple(_) => {}
                    // It is another node, for example.
                    Reply::Error(why) => return Err(BusError::Remote(why)),
                    _ => return Err(BusError::Protocol("a confirmation should be here")),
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
    use crate::{ConfigSm, Event, parse_command_array, parse_raftmsg};
    use ironcache_cluster::SlotMap;
    use ironcache_raft::{MemStorage, RaftConfig, RaftNode};
    use ironcache_runtime::TokioRuntime;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    /// Longer than anything here should take.
    const LONG: Duration = Duration::from_secs(30);

    /// This confirms one message.
    const OK: &[u8] = b"+OK\r\n";

    /// Whoever comes ten times a second with the wrong settings must not fill the log.
    #[cfg(feature = "tls")]
    #[test]
    fn the_log_names_a_reason_once_for_each_address() {
        let [one, other] = [[127, 0, 0, 1], [10, 0, 0, 1]].map(IpAddr::from);
        let mut refused = Refused::default();
        assert!(refused.note(one, "another secret", at(0)));
        assert!(!refused.note(one, "another secret", at(1)));
        assert!(refused.note(other, "another secret", at(2)));
        assert!(refused.note(one, "no TLS", at(3)));
        assert!(!refused.note(other, "another secret", at(4)));
        // One of them has come in, and later it does not any more.
        refused.end(one);
        assert!(!refused.note(other, "another secret", at(5)));
        assert!(refused.note(one, "no TLS", at(6)));
        assert!(refused.note(one, "no TLS", at(66)), "that is a while ago");

        // Anybody may come, from more addresses than there are nodes.
        for i in 0..2 * MOST_TOLD as u32 {
            let from = std::net::Ipv4Addr::from(i).into();
            assert!(refused.note(from, "a stranger", at(70)));
            assert!(refused.0.len() <= MOST_TOLD);
        }
    }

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

    /// The number of the process of node 1.
    const LIFE: u64 = 5;

    /// Node 1 of a cluster of two nodes, with this log.
    fn node_with(log: MemStorage) -> RaftClusterBusNode<TokioRuntime, MemStorage, ConfigSm> {
        let map = Arc::new(SlotMap::empty_self(&name(1), "one", 7001));
        let voters = BTreeSet::from([id(1), id(2)]);
        let config = RaftConfig::default();
        let raft = RaftNode::with_state_machine(id(1), voters, log, config, ConfigSm::new(map));
        let peers = BTreeMap::from([(id(2), PeerEndpoint::new("two", 17_002))]);
        let mut node =
            RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), peers).0;
        node.set_address(("one".to_owned(), 7001));
        node.life = LIFE;
        node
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
        let event = Event::Inbound {
            from: id(2),
            msg,
            envelope: Envelope::default(),
        };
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
    fn everybody_knows_where_a_node_can_be() {
        let at = |host: &str, port| [PeerEndpoint::new(host, port)];
        let mut node = node_with(MemStorage::new());
        let two = at("two", 17_002);
        assert_eq!(node.places_of(id(2)), two);
        assert_eq!(node.places_of(id(3)), []);

        // The log is enough to answer a node that has joined, whether that is committed or not.
        let three = at("three", 17_003);
        hears(&mut node, (1, joined("three", 7003)), 0);
        assert_eq!(node.places_of(id(3)), three);
        assert_eq!(node.places_of(id(4)), []);
        let mut again = node_with(node.raft.storage().clone());
        assert_eq!(again.places_of(id(3)), three);
        for node in [&mut node, &mut again] {
            // Another address does not change anything as long as the node is known.
            hears(node, (2, joined("elsewhere", 9003)), 2);
            assert_eq!(node.places_of(id(3)), three);
            hears(node, (3, ConfigCmd::RemoveNode { id: name(3) }), 3);
            assert_eq!(node.places_of(id(3)), []);
            hears(node, (4, joined("elsewhere", 9003)), 4);
            let elsewhere = at("elsewhere", 19_003);
            assert_eq!(node.places_of(id(3)), elsewhere);
            // It moves away and comes back. As long as the nodes have not agreed on that, it can be in either place.
            let moves = |host: &str| ConfigCmd::SetAddress {
                id: name(3),
                host: host.to_owned(),
                port: 9003,
            };
            hears(node, (5, moves("away")), 4);
            let either = [at("away", 19_003), elsewhere.clone()].concat();
            assert_eq!(node.places_of(id(3)), either);
            hears(node, (6, moves("elsewhere")), 5);
            let either = [elsewhere.clone(), at("away", 19_003)].concat();
            assert_eq!(node.places_of(id(3)), either);
            hears(node, (7, joined("away", 9003)), 7);
            assert_eq!(node.places_of(id(3)), elsewhere);
            assert_eq!(node.places_of(id(2)), two);

            // What a node says itself comes first, and the last word counts.
            for (host, port) in [("moved", 7002), ("two", 7002), ("moved", 7003)] {
                for node_id in [id(2), id(3)] {
                    node.note_address(node_id, (host.to_owned(), port), Monotonic::ZERO);
                }
                let said = at(host, port + 10_000);
                let mut expected = [&said[..], &two].concat();
                expected.dedup();
                assert_eq!(node.places_of(id(2)), expected);
                assert_eq!(node.places_of(id(3)), [&said[..], &elsewhere].concat());
            }
        }
    }

    /// Something to say, and what goes with it if node 1 says it to `to`. What time it is goes with it as well.
    fn a_vote_for(to: NodeId) -> (RaftMsg, Envelope) {
        let msg = RaftMsg::PreVoteResp {
            term: 1,
            vote_granted: true,
        };
        let envelope = Envelope {
            to: Some(to),
            address: Some(("one".to_owned(), 7001)),
            life: Some(LIFE),
            ..Envelope::default()
        };
        (msg, envelope)
    }

    /// This vote comes next, and nothing else.
    async fn gets_the_vote_for(stream: &mut TcpStream, to: NodeId) {
        let mut received = Vec::new();
        let (command, length) = loop {
            if let Some(command) = parse_command_array(&received).unwrap() {
                break command;
            }
            let reading = timeout(LONG, stream.read_buf(&mut received));
            let more = reading.await.expect("nothing comes").unwrap();
            assert!(more > 0, "the connection is closed");
        };
        assert_eq!(length, received.len());
        let (from, msg, mut envelope) = parse_raftmsg(&command).unwrap();
        assert!(envelope.times.take().is_some());
        assert_eq!((from, (msg, envelope)), (id(1), a_vote_for(to)));
        stream.write_all(OK).await.unwrap();
    }

    /// Exactly this is what comes next. `answer` goes back.
    async fn gets(stream: &mut TcpStream, expected: &[u8], answer: &[u8]) {
        let mut received = vec![0; expected.len()];
        timeout(LONG, stream.read_exact(&mut received))
            .await
            .expect("nothing comes")
            .unwrap();
        assert_eq!(received, expected);
        stream.write_all(answer).await.unwrap();
    }

    #[test]
    fn a_node_that_was_removed_can_come_back_at_another_address() {
        run(async {
            let mut node = node_with(MemStorage::new());
            let (msg, _) = a_vote_for(id(3));
            let mut open = Vec::new();
            for index in [1, 3] {
                let (listener, _) = another_node().await;
                // Its clients use another port than the other nodes.
                let port = listener.local_addr().unwrap().port() - 10_000;
                hears(&mut node, (index, joined("127.0.0.1", port)), index);
                node.send_to_peer(id(3), &msg);
                let mut stream = accept(&listener).await;
                gets_the_vote_for(&mut stream, id(3)).await;
                // It may have a vote for a little longer than it is known.
                let removed = ConfigCmd::RemoveNode { id: name(3) };
                hears(&mut node, (index + 1, removed), index + 1);
                assert!(node.can_reach(id(3)));
                node.send_to_peer(id(3), &msg);
                gets_the_vote_for(&mut stream, id(3)).await;
                // At the old address somebody would still listen.
                open.push(stream);
            }
            assert!(!node.can_reach(id(4)));
        });
    }

    #[test]
    fn a_stranger_gets_an_answer_where_it_says_that_it_is() {
        run(async {
            let mut node = node_with(MemStorage::new());
            for stranger in [5, 6] {
                let (listener, _) = another_node().await;
                let port = listener.local_addr().unwrap().port() - 10_000;
                // This node does not know it, but it has joined while this one was away, and needs its vote now.
                let event = Event::Inbound {
                    from: id(stranger),
                    msg: RaftMsg::PreVote {
                        term: 1,
                        candidate: id(stranger),
                        last_log_index: 0,
                        last_log_term: 0,
                    },
                    envelope: Envelope {
                        to: Some(id(1)),
                        address: Some(("127.0.0.1".to_owned(), port)),
                        ..Envelope::default()
                    },
                };
                let effects = node.take(event, Monotonic::ZERO).unwrap();
                let (vote, _) = a_vote_for(id(stranger));
                assert_eq!(effects.sends, [(id(stranger), vote)]);
                node.tell(effects);
                gets_the_vote_for(&mut accept(&listener).await, id(stranger)).await;
            }
        });
    }

    /// It does not learn of a newer term either, or where the stranger is.
    #[test]
    fn a_node_does_not_hear_what_another_cluster_says() {
        run(async {
            let mut log = MemStorage::new();
            log.set_cluster(7);
            let mut node = node_with(log);
            // The log names each of the other clusters once.
            for (cluster, is_heard, named) in
                [(8, false, 1), (9, false, 2), (8, false, 2), (7, true, 2)]
            {
                let address = ("elsewhere".to_owned(), 1);
                let event = Event::Inbound {
                    from: id(5),
                    msg: RaftMsg::RequestVote {
                        term: 4,
                        candidate: id(5),
                        last_log_index: 0,
                        last_log_term: 0,
                    },
                    envelope: Envelope {
                        cluster: Some(cluster),
                        address: Some(address.clone()),
                        ..Envelope::default()
                    },
                };
                let effects = node.take(event, Monotonic::ZERO);
                assert_eq!(effects.is_some(), is_heard);
                let term = if is_heard { 4 } else { 0 };
                assert_eq!(node.raft.current_term(), term);
                let places = is_heard.then(|| bus_of(&address));
                assert_eq!(node.places_of(id(5)), Vec::from_iter(places));
                assert_eq!(node.strangers.len(), named);
                let Some(effects) = effects else { continue };
                let (to, answer) = &effects.sends[0];
                let envelope = node.envelope_for(*to, answer, Monotonic::ZERO);
                assert_eq!((*to, envelope.cluster), (id(5), Some(cluster)));
            }
        });
    }

    /// The leader hears from all others, and they from the leader.
    #[test]
    fn a_node_knows_what_the_others_have_said_lately() {
        let mut node = node_with(MemStorage::new());
        let at = |millis| Monotonic::from_since_origin(Duration::from_millis(millis));
        let says = |node: &mut RaftClusterBusNode<_, _, _>, from, port, now| {
            let event = Event::Inbound {
                from: id(from),
                msg: RaftMsg::AppendEntries {
                    term: 1,
                    leader: id(from),
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: Vec::new(),
                    leader_commit: 0,
                },
                envelope: Envelope {
                    address: Some(("moved".to_owned(), port)),
                    ..Envelope::default()
                },
            };
            node.take(event, now).unwrap();
        };
        let address = |port| ("moved".to_owned(), port);
        assert_eq!(node.addresses(at(0)), []);
        says(&mut node, 2, 7002, at(0));
        says(&mut node, 3, 7003, at(1000));
        let both = [(id(2), address(7002)), (id(3), address(7003))];
        assert_eq!(node.addresses(at(5000)), both);
        assert_eq!(node.addresses(at(5001)), both[1..]);
        // It may still be there.
        let place = |port| PeerEndpoint::new("moved", port);
        assert_eq!(
            node.places_of(id(2)),
            [place(17_002), PeerEndpoint::new("two", 17_002)]
        );
        says(&mut node, 2, 8002, at(6000));
        let now = [(id(2), address(8002)), (id(3), address(7003))];
        assert_eq!(node.addresses(at(6000)), now);
        assert_eq!(node.addresses(at(6001)), now[..1]);
    }

    #[test]
    fn strangers_can_not_fill_the_memory() {
        run(async {
            let mut node = node_with(MemStorage::new());
            let (msg, _) = a_vote_for(id(2));
            node.send_to_peer(id(2), &msg);
            for number in 0..3 * MOST_TOLD as u64 {
                let (stranger, address) = (NodeId(number), ("nowhere".to_owned(), 1));
                node.note_address(stranger, address.clone(), Monotonic::ZERO);
                node.send_to_peer(stranger, &msg);
                assert_eq!(node.places_of(stranger), [bus_of(&address)]);
                assert!(node.told.len() <= MOST_TOLD);
                assert!(node.links.len() <= MOST_TOLD + 1);
                // This one is a member.
                assert!(node.links.contains_key(&id(2)));
            }
        });
    }

    #[test]
    fn a_node_is_found_at_any_of_its_places() {
        run(async {
            // At the first place there is nobody, at the second somebody else.
            let (nobody, _) = another_node().await;
            let (other, _) = another_node().await;
            let (node, _) = another_node().await;
            let place = |listener: &TcpListener| {
                PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port())
            };
            let places = vec![place(&nobody), place(&other), place(&node)];
            drop(nobody);
            let wrong = b"-ERR this is another node\r\n";

            let link = Link::new(&TokioRuntime::new(), places.clone(), None);
            link.send(message(0));
            gets(&mut accept(&other).await, &message(0), wrong).await;
            let mut stream = accept(&node).await;
            gets(&mut stream, &message(0), OK).await;
            link.send(message(1));
            gets(&mut stream, &message(1), OK).await;

            // It has been started again. This time the others are not asked first.
            drop(stream);
            link.send(message(2));
            let mut stream = accept(&node).await;
            gets(&mut stream, &message(2), OK).await;
            assert!(timeout(PAUSE, other.accept()).await.is_err());

            // Now it is where the other one was. The connection to its old place would still work.
            link.places.replace(places[..2].to_vec());
            link.send(message(3));
            gets(&mut accept(&other).await, &message(3), OK).await;
        });
    }

    #[test]
    fn it_says_why_a_node_can_not_be_reached() {
        run(async {
            let (first, _) = another_node().await;
            let (second, _) = another_node().await;
            let place = |listener: &TcpListener| {
                PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port())
            };
            let both = [place(&first), place(&second)];
            let refuse = async |listener: &TcpListener, why: &str| {
                let answer = format!("-ERR {why}\r\n");
                gets(&mut accept(listener).await, &message(0), answer.as_bytes()).await;
            };
            for count in [1, 2] {
                let mut way = Way {
                    rt: TokioRuntime::new(),
                    places: Rc::new(RefCell::new(both[..count].to_vec())),
                    last: None,
                    security: None,
                    waiting: mpsc::channel(1).1,
                    connection: None,
                };
                let answers = async {
                    refuse(&first, "no").await;
                    if count == 2 {
                        refuse(&second, "not here").await;
                    }
                };
                let (passed_on, ()) = tokio::join!(way.pass_on(message(0), 1), answers);
                let [first, second] = &both;
                let expected = match count {
                    1 => "the other node says: ERR no".to_owned(),
                    _ => format!(
                        "{first}: the other node says: ERR no; \
                         {second}: the other node says: ERR not here"
                    ),
                };
                assert_eq!(passed_on, Err(expected));
                assert_eq!(way.name(), first.to_string());
            }
        });
    }

    /// Another node, and the way to it.
    async fn another_node() -> (TcpListener, Link) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let node = PeerEndpoint::new("127.0.0.1", port);
        let link = Link::new(&TokioRuntime::new(), vec![node], None);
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
        stream.write_all(&OK.repeat(count)).await.unwrap();
    }

    /// So many seconds after a beginning.
    fn at(seconds: u64) -> Monotonic {
        Monotonic::from_since_origin(Duration::from_secs(seconds))
    }

    #[test]
    fn the_log_says_once_what_is_wrong() {
        let mut trouble = Trouble::default();
        assert!(!trouble.end());
        assert!(trouble.note("no answer", at(0)));
        assert!(!trouble.note("no answer", at(1)));
        assert!(trouble.note("no way", at(2)));
        for i in 0..100 {
            assert!(!trouble.note("no answer", at(30 * i + 3)));
            assert!(!trouble.note("no way", at(30 * i + 4)));
        }
        // Now a minute goes by with only one of them.
        assert!(!trouble.note("no answer", at(3_032)));
        assert!(trouble.note("no way", at(3_034)));

        assert!(trouble.end());
        assert!(!trouble.end());
        assert!(trouble.note("no way", at(3_035)));
        assert!(trouble.end());
    }

    #[test]
    fn many_reasons_do_not_need_much_room() {
        let mut trouble = Trouble::default();
        let reasons: Vec<String> = (0..100).map(|i| i.to_string()).collect();
        for why in &reasons {
            assert!(trouble.note(why, at(1)));
            assert!(trouble.0.len() <= MOST_REASONS);
        }
        // Those that came last are the ones that come again.
        for why in &reasons[100 - MOST_REASONS..] {
            assert!(!trouble.note(why, at(2)), "{why}");
        }
        // The one that has not come up for the longest time has to go, not the one that came up first.
        assert!(!trouble.note("90", at(3)));
        assert!(trouble.note("something else", at(3)));
        assert!(!trouble.note("90", at(3)));
        assert!(trouble.note("91", at(3)));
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node makes of messages that no other node would send. They may cost it its place in the cluster, if they say so,
//! but it has to go on, also after another start.

use core::mem::discriminant;
use std::collections::BTreeMap;
use std::sync::Arc;

use ironcache_cluster::SlotMap;
use ironcache_clusterbus::PeerEndpoint;
use ironcache_env::{Monotonic, Rng, SplitMix64, SystemEnv};
use ironcache_raft::{
    Claim, ConfigCmd, ELECTION_TIMEOUT, Effects, FoundingNode, HEARTBEAT, MemStorage, Members,
    MembershipChange, NodeId, RaftConfig, RaftNode, RaftStorage, SlotMove, StateMachine, TimerOp,
};
use ironcache_runtime::TokioRuntime;

use super::*;
use crate::{
    ConfigSm, Envelope, Event, MOST_TERMS_AHEAD, RaftClusterBusNode, node_id_from_announce,
};

/// So many times a node is made up, and gets so many messages.
const NODES: u64 = 300;
const MESSAGES: u64 = 60;

fn name(node: u64) -> String {
    (node + 1).to_string().repeat(40)
}

fn id(node: u64) -> NodeId {
    node_id_from_announce(&name(node))
}

/// Node 0 of a cluster with three voters.
struct Node {
    raft: RaftClusterBusNode<TokioRuntime, MemStorage, ConfigSm>,
    timers: BTreeMap<u64, Duration>,
    now: Duration,
}

impl Node {
    fn new(storage: MemStorage) -> Self {
        let map = || Arc::new(SlotMap::empty_self(&name(0), "node", 7000));
        let voters = (0..3).map(id).collect();
        let raft = RaftNode::with_state_machine(
            id(0),
            voters,
            storage,
            RaftConfig::default(),
            ConfigSm::held_back(map(), map(), 1),
        );
        let peers = (1..3).map(|node| (id(node), PeerEndpoint::new("node", 17_000)));
        let peers = peers.collect();
        let (raft, _) = RaftClusterBusNode::new(raft, SystemEnv::new(), TokioRuntime::new(), peers);
        let mut node = Node {
            raft,
            timers: BTreeMap::new(),
            now: Duration::from_secs(100),
        };
        let effects = node.raft.start(Monotonic::from_since_origin(node.now));
        node.note(&effects);
        node
    }

    /// What it wants to send goes nowhere.
    fn note(&mut self, effects: &Effects) {
        for op in &effects.timer_ops {
            match *op {
                TimerOp::Set { token, after } => self.timers.insert(token, self.now + after),
                TimerOp::Cancel { token } => self.timers.remove(&token),
            };
        }
        self.raft.publish_status();
        self.raft.publish_config();
    }

    fn give(&mut self, event: Event) {
        let now = Monotonic::from_since_origin(self.now);
        if let Some(effects) = self.raft.take(event, now) {
            self.note(&effects);
        }
    }

    fn hears(&mut self, from: NodeId, msg: RaftMsg) {
        let envelope = Envelope::default();
        self.give(Event::Inbound {
            from,
            msg,
            envelope,
        });
    }

    /// This timer goes off, if it is set.
    fn fire(&mut self, token: u64) {
        if let Some(at) = self.timers.remove(&token) {
            self.now = self.now.max(at);
            let generation = 0;
            self.give(Event::Timer { token, generation });
        }
    }
}

/// Makes up messages. Most of what they say fits what the node knows, so that some of them have consequences.
struct Nonsense {
    random: SplitMix64,
    /// What the node has: its term, and the end of its log.
    term: u64,
    last: (u64, u64),
}

impl Nonsense {
    fn below(&mut self, count: u64) -> u64 {
        self.random.gen_below(count)
    }

    fn one_of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.below(all.len() as u64) as usize]
    }

    /// Most of the time a number near this one.
    fn near(&mut self, number: u64) -> u64 {
        let more = self.below(3);
        match self.below(24) {
            0 => u64::MAX - more,
            1 => (1 << 63) - 1 + more,
            2 => (1 << 62) - 1 + more,
            3 => self.random.next_u64(),
            4 => more,
            5 | 6 => number.saturating_sub(more),
            7..=9 => number.saturating_add(more),
            _ => number,
        }
    }

    fn node(&mut self) -> NodeId {
        let node = self.below(5);
        id(node)
    }

    fn name(&mut self) -> String {
        match self.below(12) {
            0 => String::new(),
            1 => "é".repeat(20),
            node => name(node % 5),
        }
    }

    fn slot(&mut self) -> u16 {
        self.one_of(&[0, 0, 1, 2, 16_383, 16_384, u16::MAX])
    }

    fn slots(&mut self) -> Vec<u16> {
        (0..self.below(4)).map(|_| self.slot()).collect()
    }

    fn slot_move(&mut self) -> SlotMove {
        SlotMove {
            slots: self.slots(),
            from: (self.below(2) == 0).then(|| self.name()),
            to: self.name(),
        }
    }

    fn founding_node(&mut self) -> FoundingNode {
        FoundingNode {
            id: self.name(),
            host: "node".to_owned(),
            port: self.one_of(&[0, 7000, 7001, u16::MAX]),
            slots: (0..self.below(3))
                .map(|_| [self.slot(), self.slot()])
                .collect(),
            replica_of: (self.below(3) == 0).then(|| self.name()),
        }
    }

    fn command(&mut self) -> ConfigCmd {
        match self.below(21) {
            0 => ConfigCmd::Form {
                nodes: (0..self.below(4)).map(|_| self.founding_node()).collect(),
            },
            1 | 2 => ConfigCmd::AddNode {
                id: self.name(),
                host: self.name(),
                port: self.one_of(&[0, 7000, 7001, u16::MAX]),
            },
            3 => ConfigCmd::RemoveNode { id: self.name() },
            4 => ConfigCmd::SetSlotOwner {
                slot: self.slot(),
                node: self.name(),
            },
            5 => ConfigCmd::AssignSlots {
                node: self.name(),
                slots: self.slots(),
            },
            6 => ConfigCmd::UnassignSlots {
                slots: self.slots(),
            },
            7 => ConfigCmd::SetPrimary {
                node: self.name(),
                primary: self.name(),
            },
            8 => ConfigCmd::FailOver {
                from: self.name(),
                to: self.name(),
                run: self.one_of(&[None, Some(0), Some(1), Some(u64::MAX)]),
                on_its_own: self
                    .one_of(&[None, Some(false), Some(true)])
                    .map(|others_first| Claim { others_first }),
            },
            9 => ConfigCmd::Serves {
                node: self.name(),
                run: self.near(1),
                patience: self.near(5000),
            },
            10 => ConfigCmd::AssignReplica {
                node: self.name(),
                slots: self.slots(),
            },
            11 => ConfigCmd::PromoteReplica {
                slots: self.slots(),
                new_primary: self.name(),
            },
            12 => ConfigCmd::SetSlotMigrating {
                slot: self.slot(),
                dest: self.name(),
            },
            13 => ConfigCmd::SetSlotImporting {
                slot: self.slot(),
                src: self.name(),
                dest: self.name(),
            },
            14 => ConfigCmd::SetSlotStable { slot: self.slot() },
            15 => ConfigCmd::AddSlots {
                node: self.name(),
                slots: self.slots(),
            },
            16 => ConfigCmd::MoveSlots {
                moves: (0..self.below(4)).map(|_| self.slot_move()).collect(),
            },
            17 => ConfigCmd::KeepSlots {
                slots: self.slots(),
            },
            18 => ConfigCmd::HandOverSlots {
                slots: self.slots(),
                from: self.name(),
                to: self.name(),
                run: self.near(1),
                as_of: self.near(1),
            },
            19 => ConfigCmd::ReleaseSlots {
                node: self.name(),
                slots: self.slots(),
            },
            _ => ConfigCmd::SetConfigEpoch(self.near(1)),
        }
    }

    fn members(&mut self) -> Members {
        Members {
            cluster: self.near(1),
            voters: (0..self.below(4)).map(id).collect(),
            learners: (3..3 + self.below(2)).map(id).collect(),
        }
    }

    fn payload(&mut self) -> EntryPayload {
        let node = self.node();
        match self.below(13) {
            0 => EntryPayload::Noop,
            1 => EntryPayload::Bytes(vec![1, 2, 3]),
            2 => EntryPayload::ConfigChange(self.one_of(&[
                MembershipChange::AddVoter(node),
                MembershipChange::RemoveVoter(node),
                MembershipChange::AddLearner(node),
                MembershipChange::PromoteLearner(node),
                MembershipChange::RemoveLearner(node),
            ])),
            3 => EntryPayload::Members(self.members()),
            _ => EntryPayload::Config(self.command()),
        }
    }

    fn snapshot(&mut self, node: &Node) -> Vec<u8> {
        let mut data = node.raft.raft.state_machine().snapshot();
        match self.below(4) {
            0 => return vec![9; 3],
            // How many commands it stands for.
            1 => data[..8].copy_from_slice(&self.near(9).to_le_bytes()),
            2 => {
                let place = self.below(data.len() as u64) as usize;
                data[place] = self.below(256) as u8;
            }
            _ => {}
        }
        data
    }

    fn message(&mut self, node: &Node) -> RaftMsg {
        let storage = node.raft.raft.storage();
        self.term = storage.current_term();
        let last = storage.last_log_index();
        let index = self.near(last);
        self.last = (index, self.near(storage.term_at(index)));
        let ((index, term_there), term) = (self.last, self.near(self.term));
        let peer = self.node();
        match self.below(16) {
            0 => RaftMsg::RequestVote {
                term,
                candidate: peer,
                last_log_index: index,
                last_log_term: term_there,
            },
            1 | 2 => RaftMsg::RequestVoteResp {
                term,
                vote_granted: self.below(4) > 0,
            },
            3 => RaftMsg::PreVote {
                term,
                candidate: peer,
                last_log_index: index,
                last_log_term: term_there,
            },
            4 | 5 => RaftMsg::PreVoteResp {
                term,
                vote_granted: self.below(4) > 0,
            },
            6 => RaftMsg::AppendEntriesResp {
                term,
                success: self.below(4) > 0,
                match_index: index,
            },
            7 => RaftMsg::ForwardPropose {
                corr: self.near(0),
                payload: self.payload(),
            },
            8 => RaftMsg::ForwardProposeResult {
                corr: self.near(0),
                outcome: ProposeOutcome::Committed(index),
            },
            9 => RaftMsg::Propose {
                payload: self.payload(),
            },
            10 => RaftMsg::InstallSnapshot {
                term,
                leader_id: peer,
                last_included_index: index,
                last_included_term: term_there,
                offset: self.one_of(&[0, 0, 0, 3, u64::MAX]),
                data: self.snapshot(node),
                done: self.below(4) > 0,
                members: self.members(),
            },
            11 => RaftMsg::InstallSnapshotResp {
                term,
                last_included_index: index,
                installed: self.below(2) == 0,
                next_offset: self.near(3),
            },
            _ => {
                let mut entries = Vec::new();
                for _ in 0..self.below(4) {
                    let next = index.wrapping_add(entries.len() as u64 + 1);
                    let fits = self.below(16) > 0;
                    entries.push(LogEntry {
                        term: if fits { term } else { self.near(term) },
                        index: if fits { next } else { self.near(next) },
                        payload: self.payload(),
                    });
                }
                RaftMsg::AppendEntries {
                    term,
                    leader: peer,
                    prev_log_index: index,
                    prev_log_term: term_there,
                    leader_commit: self.near(index.saturating_add(entries.len() as u64)),
                    entries,
                }
            }
        }
    }
}

/// The leader of term 5 has these entries after this place: each is an index and a term.
fn log(before: (u64, u64), entries: &[(u64, u64)], leader_commit: u64) -> RaftMsg {
    let entry = |&(index, term)| LogEntry {
        term,
        index,
        payload: EntryPayload::Noop,
    };
    RaftMsg::AppendEntries {
        term: 5,
        leader: id(1),
        prev_log_index: before.0,
        prev_log_term: before.1,
        entries: entries.iter().map(entry).collect(),
        leader_commit,
    }
}

#[test]
fn a_message_that_contradicts_itself_is_not_taken() {
    let is_taken = |msg: &RaftMsg| decode_raft_msg(&encode_raft_msg(msg)).is_some();
    let members = |cluster, voters: &[u64]| Members {
        cluster,
        voters: voters.iter().copied().map(id).collect(),
        learners: [id(4)].into(),
    };
    let snapshot_of = |index, term, members| RaftMsg::InstallSnapshot {
        term: 5,
        leader_id: id(1),
        last_included_index: index,
        last_included_term: term,
        offset: 0,
        data: Vec::new(),
        done: true,
        members,
    };
    let snapshot = |index, term| snapshot_of(index, term, members(9, &[2]));
    let first = |members| RaftMsg::AppendEntries {
        term: 1,
        leader: id(1),
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![LogEntry {
            term: 1,
            index: 1,
            payload: EntryPayload::Members(members),
        }],
        leader_commit: 0,
    };
    let vote = |term, last_log_index, last_log_term| RaftMsg::RequestVote {
        term,
        candidate: id(1),
        last_log_index,
        last_log_term,
    };
    let asks_for = |payload| RaftMsg::ForwardPropose { corr: 1, payload };
    let changes = |change: fn(NodeId) -> MembershipChange| EntryPayload::from(change(id(4)));
    for right in [
        log((0, 0), &[], 0),
        log((0, 0), &[(1, 1), (2, 1), (3, 5)], 9),
        log((7, 3), &[(8, 3), (9, 4)], 2),
        log((MOST, 5), &[], MOST),
        snapshot(3, 5),
        // An older version does not know that clusters have numbers.
        snapshot_of(3, 5, members(0, &[2])),
        first(members(9, &[1, 2])),
        vote(1, 0, 0),
        vote(5, 9, 4),
        // Any node can ask for this.
        asks_for(changes(MembershipChange::AddLearner)),
        asks_for(changes(MembershipChange::RemoveLearner)),
        asks_for(changes(MembershipChange::RemoveVoter)),
        asks_for(ConfigCmd::SetConfigEpoch(1).into()),
    ] {
        assert!(is_taken(&right), "{right:?}");
    }
    for wrong in [
        // Only the beginning of a log has the term 0.
        log((3, 0), &[], 0),
        log((0, 3), &[], 0),
        log((0, 0), &[(1, 0)], 0),
        snapshot(0, 0),
        snapshot(3, 0),
        vote(1, 1, 0),
        // Whoever leads has got votes.
        snapshot_of(3, 5, members(9, &[])),
        first(members(9, &[])),
        // Whoever writes down the members gives the cluster a number.
        first(members(0, &[1, 2])),
        // The entries do not belong where they are.
        log((3, 2), &[(5, 2)], 0),
        log((3, 2), &[(3, 2)], 0),
        log((3, 2), &[(4, 2), (6, 2)], 0),
        // A log gets newer from entry to entry, and none is from the future.
        log((3, 2), &[(4, 1)], 0),
        log((3, 2), &[(4, 3), (5, 2)], 0),
        log((3, 2), &[(4, 6)], 0),
        log((3, 6), &[], 0),
        snapshot(3, 6),
        vote(5, 9, 6),
        // Nobody can have counted that far.
        log((MOST + 1, 5), &[], 0),
        log((MOST, 5), &[(MOST + 1, 5), (MOST + 2, 5)], u64::MAX),
        log((3, 2), &[], MOST + 1),
        log((u64::MAX, 5), &[(0, 5)], 0),
        snapshot(u64::MAX, 5),
        vote(u64::MAX, 9, 4),
        // Nobody but the leader can say this.
        asks_for(changes(MembershipChange::AddVoter)),
        asks_for(changes(MembershipChange::PromoteLearner)),
        asks_for(EntryPayload::Members(members(9, &[1, 2]))),
        RaftMsg::Propose {
            payload: changes(MembershipChange::AddLearner),
        },
        RaftMsg::Propose {
            payload: EntryPayload::Members(members(9, &[1, 2])),
        },
    ] {
        assert!(!is_taken(&wrong), "{wrong:?}");
    }
}

/// When a node of 0.1.0 has passed something on to the leader, it takes every answer for a yes that does not begin with a 0.
#[test]
fn a_node_of_0_1_0_takes_no_refusal_for_a_yes() {
    for outcome in [
        ProposeOutcome::NotLeader,
        ProposeOutcome::TooFew,
        ProposeOutcome::TooEarly(Duration::ZERO),
        ProposeOutcome::TooEarly(Duration::from_millis(100)),
        ProposeOutcome::TooEarly(Duration::MAX),
    ] {
        let message = encode_raft_msg(&RaftMsg::ForwardProposeResult { corr: 7, outcome });
        // Before the answer, it says which kind of message it is, and which proposal it is about.
        assert_eq!((message.len(), message[1 + 8]), (1 + 8 + 1 + 8, 0));
        let Some(RaftMsg::ForwardProposeResult { outcome: read, .. }) = decode_raft_msg(&message)
        else {
            panic!("{outcome:?}");
        };
        // For the others, no reason becomes another one.
        assert_eq!(
            discriminant(&read),
            discriminant(&outcome),
            "{outcome:?}: {read:?}"
        );
    }
}

#[test]
fn no_other_node_is_so_many_terms_ahead() {
    let mut node = Node::new(MemStorage::new());
    for (term, expected) in [
        // It is new, and does not know yet how many there were before its time.
        (MOST, 0),
        (MOST / 2 + 1, 0),
        (MOST_TERMS_AHEAD + 7, MOST_TERMS_AHEAD + 7),
        // Now it does.
        (MOST / 2, MOST_TERMS_AHEAD + 7),
        (2 * MOST_TERMS_AHEAD + 8, MOST_TERMS_AHEAD + 7),
        (2 * MOST_TERMS_AHEAD + 7, 2 * MOST_TERMS_AHEAD + 7),
    ] {
        let msg = RaftMsg::RequestVoteResp {
            term,
            vote_granted: false,
        };
        node.hears(id(1), msg);
        assert_eq!(node.raft.raft.current_term(), expected);
    }
}

#[test]
fn a_node_goes_on_whatever_the_others_say() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut accepted = 0;
    let testing = async {
        for seed in 0..NODES {
            let mut node = Node::new(MemStorage::new());
            let mut nonsense = Nonsense {
                random: SplitMix64::new(seed),
                term: 0,
                last: (0, 0),
            };
            for _ in 0..MESSAGES {
                let msg = nonsense.message(&node);
                let bytes = encode_raft_msg(&msg);
                if let Some(msg) = decode_raft_msg(&bytes) {
                    accepted += 1;
                    node.now += Duration::from_millis(nonsense.below(100));
                    node.hears(nonsense.node(), msg);
                }
                match nonsense.below(10) {
                    0 => node.fire(ELECTION_TIMEOUT),
                    1 => node.fire(HEARTBEAT),
                    2 => node.give(Event::MembershipTick),
                    3 => node = Node::new(node.raft.raft.storage().clone()),
                    _ => {}
                }
            }
        }
    };
    tokio::task::LocalSet::new().block_on(&rt, testing);
    // Otherwise this has tested nothing.
    assert!(accepted > NODES * MESSAGES / 3, "{accepted}");
}

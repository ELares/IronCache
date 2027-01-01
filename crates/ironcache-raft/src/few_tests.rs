// SPDX-License-Identifier: MIT OR Apache-2.0
//! A few nodes that hear from each other at once. The other members of their cluster are gone.

use std::collections::VecDeque;

use ironcache_env::SplitMix64;

use super::*;

/// A follower waits at least so long for its leader, and a leader so long for the others.
const PATIENCE: Duration = Duration::from_millis(150);

/// The node `id` of a cluster of three, in this term. Its log has so many entries of each of these terms.
fn node(id: u64, term: u64, log: &[(u64, u64)]) -> RaftNode<MemStorage> {
    let terms = log
        .iter()
        .flat_map(|&(term, count)| (0..count).map(move |_| term));
    let entries: Vec<_> = terms.zip(1..).collect();
    follower_with_log(id, term, &entries)
}

/// The members of the cluster with this number.
fn members(cluster: u64, voters: &[u64], learners: &[u64]) -> Members {
    let set = |ids: &[u64]| ids.iter().copied().map(NodeId).collect();
    Members {
        cluster,
        voters: set(voters),
        learners: set(learners),
    }
}

/// A node with this storage that is just being started. The others are what its own configuration says.
fn started(id: u64, configuration: &[u64], storage: MemStorage) -> RaftNode<MemStorage> {
    let voters = configuration.iter().copied().map(NodeId).collect();
    RaftNode::new(NodeId(id), voters, storage, RaftConfig::default())
}

struct Few {
    nodes: BTreeMap<NodeId, RaftNode<MemStorage>>,
    now: Monotonic,
    /// What the first one sends to the second one is lost.
    cut: Option<(u64, u64)>,
    /// How long each of them goes on without a word from the leader before it wants to be elected itself.
    patience: BTreeMap<u64, Duration>,
}

impl Few {
    fn new(nodes: impl IntoIterator<Item = RaftNode<MemStorage>>) -> Self {
        Few {
            nodes: nodes.into_iter().map(|node| (node.id(), node)).collect(),
            now: Monotonic::ZERO,
            cut: None,
            patience: BTreeMap::new(),
        }
    }

    fn node(&mut self, id: u64) -> &mut RaftNode<MemStorage> {
        self.nodes.get_mut(&NodeId(id)).unwrap()
    }

    fn wait(&mut self, time: Duration) {
        self.now = self.now.saturating_add(time);
    }

    /// This node does something. Returns what it sends then.
    fn step(
        &mut self,
        id: u64,
        does: impl FnOnce(&mut RaftNode<MemStorage>, Monotonic, &mut Effects),
    ) -> Vec<(NodeId, RaftMsg)> {
        let (now, mut out) = (self.now, Effects::new());
        does(self.node(id), now, &mut out);
        for timer in out.timer_ops {
            if let TimerOp::Set {
                token: ELECTION_TIMEOUT,
                after,
            } = timer
            {
                self.patience.insert(id, after);
            }
        }
        out.sends
    }

    /// The first one says this to the second one. Returns what that one sends then.
    fn says(&mut self, from: u64, to: u64, msg: RaftMsg) -> Vec<(NodeId, RaftMsg)> {
        self.step(to, |node, now, out| {
            node.on_message(now, &mut ZeroRng, NodeId(from), msg, out);
        })
    }

    /// A timer of this node goes off, and all of them answer until nobody has anything left to say. Returns how
    /// many messages that takes.
    fn goes_off(&mut self, id: u64, timer: u64) -> usize {
        let sends = self.step(id, |node, now, out| {
            node.on_timer(now, &mut ZeroRng, timer, out);
        });
        let sent_by = |from: u64| move |(to, msg): (NodeId, RaftMsg)| (from, to.0, msg);
        let mut waiting: VecDeque<_> = sends.into_iter().map(sent_by(id)).collect();
        let mut count = 0;
        while let Some((from, to, msg)) = waiting.pop_front() {
            if self.cut != Some((from, to)) && self.nodes.contains_key(&NodeId(to)) {
                let sends = self.says(from, to, msg);
                waiting.extend(sends.into_iter().map(sent_by(to)));
                count += 1;
            }
        }
        count
    }

    /// This node gets a message. Returns what it answers, which nobody else hears.
    fn hears(&mut self, id: u64, from: u64, msg: RaftMsg) -> Option<RaftMsg> {
        let mut sends = self.says(from, id, msg);
        let (to, answer) = sends.pop()?;
        assert_eq!((to, sends.len()), (NodeId(from), 0));
        Some(answer)
    }

    /// Who leads, and in which term each of them is.
    fn view(&self) -> (Vec<u64>, Vec<u64>) {
        let leaders = self.nodes.values().filter(|node| node.is_leader());
        let terms = self.nodes.values().map(RaftNode::current_term);
        (leaders.map(|node| node.id().0).collect(), terms.collect())
    }
}

/// Each of them would refuse the other one for ever: the first one is behind with its term, the second one with
/// its log.
#[test]
fn without_a_leader_the_nodes_learn_of_the_newest_term() {
    let mut few = Few::new([node(1, 5, &[(5, 10)]), node(2, 8, &[(5, 4)])]);
    few.goes_off(1, ELECTION_TIMEOUT);
    assert_eq!(few.view(), (vec![], vec![8, 8]));
    few.goes_off(2, ELECTION_TIMEOUT);
    assert_eq!(few.view(), (vec![], vec![8, 8]));
    few.goes_off(1, ELECTION_TIMEOUT);
    assert_eq!(few.view(), (vec![1], vec![9, 9]));
}

/// It asks the others for votes again and again. If it got into newer terms that way, the leader would have to give
/// up as soon as they hear from each other again.
#[test]
fn a_node_that_does_not_hear_its_leader_does_no_harm() {
    let mut few = Few::new((1..=3).map(|id| node(id, 5, &[(5, 4)])));
    few.goes_off(1, ELECTION_TIMEOUT);
    let well = (vec![1], vec![6, 6, 6]);
    assert_eq!(few.view(), well);
    few.cut = Some((1, 3));
    for _ in 0..20 {
        for _ in 0..4 {
            few.wait(PATIENCE / 3);
            few.goes_off(1, HEARTBEAT);
        }
        few.goes_off(3, ELECTION_TIMEOUT);
        assert_eq!(few.view(), well);
    }
    few.cut = None;
    few.goes_off(1, HEARTBEAT);
    assert_eq!(few.view(), well);
}

/// Not even for somebody that got into newer terms, such as a node that does not belong to the cluster any more, but
/// has not heard of it.
#[test]
fn a_leader_that_the_others_follow_does_not_step_down_for_an_election() {
    let mut few = Few::new((1..=3).map(|id| node(id, 5, &[(5, 4)])));
    few.goes_off(1, ELECTION_TIMEOUT);
    let vote = RaftMsg::RequestVote {
        term: 100,
        candidate: NodeId(4),
        last_log_index: 1000,
        last_log_term: 99,
    };
    let answer = |term, vote_granted| Some(RaftMsg::RequestVoteResp { term, vote_granted });
    assert_eq!(few.hears(1, 4, vote.clone()), answer(6, false));
    assert_eq!(few.view(), (vec![1], vec![6, 6, 6]));
    // Now nobody has answered it for so long that somebody else may have taken over.
    few.wait(PATIENCE);
    assert_eq!(few.hears(1, 4, vote), answer(100, true));
    assert_eq!(few.view(), (vec![], vec![100, 6, 6]));
}

/// One of them was away for long, the other one has entries of terms in which nothing was decided.
#[test]
fn a_new_leader_soon_finds_out_what_the_others_lack() {
    let long = [(1, 500), (4, 500), (8, 200)];
    let mut few = Few::new([
        node(1, 9, &long),
        node(2, 9, &[(1, 3)]),
        node(3, 9, &[(1, 500), (2, 300), (3, 300), (5, 600)]),
    ]);
    let count = few.goes_off(1, ELECTION_TIMEOUT);
    // The election, and up to four questions until it is clear where the logs begin to differ.
    assert!(count <= 30, "{count} messages");
    few.goes_off(1, HEARTBEAT);
    assert_eq!(few.view(), (vec![1], vec![10; 3]));
    for id in 1..=3 {
        let has = few.node(id);
        assert_eq!(
            log_terms(has),
            log_terms(&node(id, 10, &[long[0], long[1], long[2], (10, 1)]))
        );
        assert_eq!(has.commit_index(), 1201);
    }
}

/// Somebody who says no because it has another log follows the leader all the same, and so does somebody who is
/// only getting its snapshot. So the leader has the time to bring them up to date.
#[test]
fn a_leader_goes_on_as_long_as_it_gets_answers() {
    let term = 6;
    let answers = [
        RaftMsg::AppendEntriesResp {
            term,
            success: false,
            match_index: 0,
        },
        RaftMsg::InstallSnapshotResp {
            term,
            last_included_index: 4,
            installed: false,
            next_offset: 0,
        },
    ];
    for answer in answers {
        let mut few = Few::new((1..=3).map(|id| node(id, 5, &[(5, 4)])));
        few.goes_off(1, ELECTION_TIMEOUT);
        few.nodes.retain(|id, _| *id == NodeId(1));
        for _ in 0..5 {
            few.wait(PATIENCE * 2 / 3);
            few.hears(1, 2, answer.clone());
            few.goes_off(1, HEARTBEAT);
            assert_eq!(few.view(), (vec![1], vec![term]));
        }
        few.wait(PATIENCE);
        few.goes_off(1, HEARTBEAT);
        assert_eq!(few.view(), (vec![], vec![term]));
    }
}

/// A message can be on its way for so long that what is in it is compacted away by now.
#[test]
fn what_is_committed_is_never_written_again() {
    let config = RaftConfig {
        snapshot_threshold: 3,
        ..RaftConfig::default()
    };
    let voters = (1..=3).map(NodeId).collect();
    let node = RaftNode::new(NodeId(2), voters, MemStorage::new(), config);
    let mut few = Few::new([node]);
    let entries = |after: u64, last, committed, term| RaftMsg::AppendEntries {
        term: 2,
        leader: NodeId(1),
        prev_log_index: after,
        prev_log_term: 2 * u64::from(after > 0),
        entries: (after + 1..=last).map(|index| noop(term, index)).collect(),
        leader_commit: committed,
    };
    let has = |match_index| {
        Some(RaftMsg::AppendEntriesResp {
            term: 2,
            success: true,
            match_index,
        })
    };
    let what_is_left = |few: &mut Few| {
        let left = few.node(2).storage().log().iter().map(|entry| entry.index);
        left.collect::<Vec<_>>()
    };
    assert_eq!(few.hears(2, 1, entries(0, 6, 5, 2)), has(6));
    assert_eq!(few.hears(2, 1, entries(6, 9, 7, 2)), has(9));
    // The first five are in the snapshot, the first seven are committed.
    assert_eq!(what_is_left(&mut few), [6, 7, 8, 9]);

    for (after, last) in [
        (0, 0),
        (0, 3),
        (0, 6),
        (0, 9),
        (2, 5),
        (4, 9),
        (5, 7),
        (7, 8),
    ] {
        assert_eq!(few.hears(2, 1, entries(after, last, 0, 2)), has(last));
        assert_eq!(what_is_left(&mut few), [6, 7, 8, 9]);
    }
    assert_eq!(few.hears(2, 1, entries(3, 11, 0, 2)), has(11));
    assert_eq!(what_is_left(&mut few), [6, 7, 8, 9, 10, 11]);

    // In no log of this cluster there can be anything else in these places.
    for other in [entries(5, 7, 7, 1), entries(3, 9, 9, 1)] {
        assert_eq!(few.hears(2, 1, other), None);
    }
    let other = RaftMsg::AppendEntries {
        term: 2,
        leader: NodeId(1),
        prev_log_index: 6,
        prev_log_term: 1,
        entries: vec![],
        leader_commit: 6,
    };
    assert_eq!(few.hears(2, 1, other), None);
    assert_eq!(what_is_left(&mut few), [6, 7, 8, 9, 10, 11]);
    let node = few.node(2);
    assert_eq!((node.commit_index(), node.applied_count()), (7, 7));
}

/// The rest of its log is right only if it has the same entry where the snapshot ends.
#[test]
fn a_snapshot_says_what_there_is_and_who_the_members_are() {
    let members = members(77, &[2, 3, 4], &[5]);
    let snapshot = RaftMsg::InstallSnapshot {
        term: 5,
        leader_id: NodeId(3),
        last_included_index: 4,
        last_included_term: 3,
        offset: 0,
        data: vec![],
        done: true,
        members: members.clone(),
    };
    let shorter = [(1, 2)];
    let same = [(1, 3), (3, 1), (4, 2)];
    let other = [(1, 3), (2, 3)];
    for (log, last) in [(&shorter[..], (4, 3)), (&same, (6, 4)), (&other, (4, 3))] {
        let mut few = Few::new([node(2, 5, log)]);
        let answer = RaftMsg::InstallSnapshotResp {
            term: 5,
            last_included_index: 4,
            installed: true,
            next_offset: 0,
        };
        assert_eq!(few.hears(2, 3, snapshot.clone()), Some(answer));
        let node = few.node(2);
        let has = node.storage();
        assert_eq!((has.last_log_index(), has.last_log_term()), last, "{log:?}");
        assert_eq!((has.log_start_index(), node.commit_index()), (5, 4));
        assert_eq!(node.members(), &members);
        assert_eq!(node.cluster(), Some(77));
    }
}

/// An older leader may have begun to change them as well, and this one would not know of it. Two such changes together
/// can make two majorities that have no member in common.
#[test]
fn a_new_leader_decides_something_before_it_changes_the_members() {
    let now = Monotonic::ZERO;
    let mut leader = leader_of_three(now);
    let change = MembershipChange::AddLearner(NodeId(4));
    assert!(!leader.has_membership_change_in_flight());
    assert_eq!(propose_member(&mut leader, change), None);
    follows(&mut leader, 2, 1, now);
    assert_eq!(propose_member(&mut leader, change), Some(2));
}

/// The vote that made it the leader took so long that it had asked already who would vote for it in the next term.
#[test]
fn a_leader_does_not_go_on_with_its_next_election() {
    let mut few = Few::new([node(1, 4, &[(4, 2)])]);
    let promise = |term| RaftMsg::PreVoteResp {
        term,
        vote_granted: true,
    };
    let vote = RaftMsg::RequestVoteResp {
        term: 5,
        vote_granted: true,
    };
    few.goes_off(1, ELECTION_TIMEOUT);
    few.says(2, 1, promise(5));
    assert_eq!(few.view(), (vec![], vec![5]));
    few.goes_off(1, ELECTION_TIMEOUT);
    few.says(2, 1, vote);
    let leads = (vec![1], vec![5]);
    assert_eq!(few.view(), leads);
    few.says(3, 1, promise(6));
    assert_eq!(few.view(), leads);
}

/// Nobody else can win: the other one does not know yet that it is alone, and its log is older.
#[test]
fn a_leader_that_goes_is_there_until_everybody_knows_it() {
    for is_restarted in [false, true] {
        // The second one has begun the cluster, and has let the first one in.
        let mut has = MemStorage::new();
        has.set_current_term(1);
        for (index, payload) in (1..).zip([
            EntryPayload::Noop,
            EntryPayload::ConfigChange(MembershipChange::AddVoter(NodeId(1))),
        ]) {
            has.append(LogEntry {
                term: 1,
                index,
                payload,
            });
        }
        let mut few = Few::new([started(1, &[2], has.clone()), started(2, &[2], has)]);
        few.goes_off(1, ELECTION_TIMEOUT);
        assert_eq!(few.view(), (vec![1], vec![2, 2]));
        few.cut = Some((1, 2));
        let goes = MembershipChange::RemoveVoter(NodeId(1));
        assert_eq!(propose_member(few.node(1), goes), Some(4));
        few.wait(PATIENCE);
        few.goes_off(1, HEARTBEAT);
        assert_eq!(few.view(), (vec![], vec![2, 2]));
        if is_restarted {
            // It does not know any more what is committed.
            let has = few.node(1).storage().clone();
            few.nodes.insert(NodeId(1), started(1, &[2], has));
        }

        few.cut = None;
        few.goes_off(2, ELECTION_TIMEOUT);
        assert_eq!(few.view(), (vec![], vec![2, 2]));
        few.goes_off(1, ELECTION_TIMEOUT);
        let alone = BTreeSet::from([NodeId(2)]);
        assert_eq!(few.node(2).voters(), &alone);
        few.goes_off(1, HEARTBEAT);
        // Now it is not needed any more.
        assert_eq!(few.view(), (vec![], vec![3, 3]));
        assert_eq!(few.goes_off(1, ELECTION_TIMEOUT), 0);
        few.goes_off(2, ELECTION_TIMEOUT);
        assert_eq!(few.view(), (vec![2], vec![3, 4]));
    }
}

/// It says so itself when that is decided. So the others don't have to wait as long as for one that has crashed.
#[test]
fn another_one_leads_soon_after_the_leader_has_left() {
    let mut few = Few::new((1..=4).map(|id| started(id, &[1, 2, 3, 4], MemStorage::new())));
    few.goes_off(1, ELECTION_TIMEOUT);
    few.goes_off(1, HEARTBEAT);
    for id in 1..=4 {
        // In the same moment, what is decided may be compacted away.
        few.node(id).config.snapshot_threshold = 1;
    }
    let leaves = MembershipChange::RemoveVoter(NodeId(1));
    assert!(propose_member(few.node(1), leaves).is_some());
    few.goes_off(1, HEARTBEAT);
    assert_eq!(few.view(), (vec![], vec![1; 4]));
    for id in 1..=4 {
        assert_eq!(few.node(id).leader_id(), None);
    }
    for id in 2..=4 {
        assert_eq!(few.patience[&id], Duration::ZERO);
    }
    // No time has gone by since they have heard from it.
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.view(), (vec![3], vec![1, 2, 2, 2]));
    for id in 2..=4 {
        assert_eq!(few.node(id).leader_id(), Some(NodeId(3)));
        assert_eq!(few.node(id).voters().len(), 3);
    }
}

/// The leader has left once and has come back. And now somebody else leaves. Only its own removal counts, in its own term, and
/// once it is decided.
#[test]
fn a_leader_that_has_been_away_before_still_leads() {
    let of_term = |term, index, payload| LogEntry {
        term,
        index,
        payload,
    };
    let change = EntryPayload::ConfigChange;
    let leaves = |id| change(MembershipChange::RemoveVoter(NodeId(id)));
    let log = [
        of_term(1, 1, EntryPayload::Members(members(1, &[1, 2, 3], &[]))),
        of_term(1, 2, leaves(1)),
        of_term(1, 3, change(MembershipChange::AddVoter(NodeId(1)))),
        of_term(2, 4, EntryPayload::Noop),
        of_term(2, 5, leaves(3)),
        of_term(2, 6, leaves(1)),
    ];
    let says = |from: usize, to: usize, decided| RaftMsg::AppendEntries {
        term: 2,
        leader: NodeId(1),
        prev_log_index: from as u64,
        prev_log_term: from.checked_sub(1).map_or(0, |last| log[last].term),
        entries: log[from..to].to_vec(),
        leader_commit: decided,
    };
    let mut few = Few::new([started(2, &[1, 2, 3], MemStorage::new())]);
    for (from, to, decided, is_there) in [(0, 2, 5, true), (2, 6, 5, true), (6, 6, 6, false)] {
        few.says(1, 2, says(from, to, decided));
        let leader = few.node(2).leader_id();
        let (then, soon) = (is_there.then_some(NodeId(1)), Duration::ZERO);
        assert_eq!(leader, then, "after the entries {from} to {to}");
        let patience = if is_there { PATIENCE } else { soon };
        assert_eq!(
            few.patience[&2], patience,
            "after the entries {from} to {to}"
        );
    }
}

/// All of them hear of it at the same time. If they also asked for the votes at the same time, nobody would win.
#[test]
fn chance_says_who_is_the_next_leader() {
    let config = RaftConfig::default();
    let mut node = started(2, &[1, 2, 3], MemStorage::new());
    let mut random = SplitMix64::new(1);
    let mut out = Effects::new();
    for _ in 0..1000 {
        node.elect_soon(&mut random, &mut out);
    }
    let after = |timer: &TimerOp| match timer {
        TimerOp::Set { token, after } if *token == ELECTION_TIMEOUT => Some(*after),
        _ => None,
    };
    let times: BTreeSet<Duration> = out.timer_ops.iter().filter_map(after).collect();
    let longest = *times.last().unwrap();
    assert!(longest < config.election_timeout_base / 4, "{longest:?}");
    assert!(times.len() > 30, "only {} different times", times.len());
}

/// The ones after it find that in their logs.
#[test]
fn the_first_leader_writes_down_who_the_members_are() {
    let mut few = Few::new((1..=3).map(|id| started(id, &[1, 2, 3], MemStorage::new())));
    few.goes_off(2, ELECTION_TIMEOUT);
    few.goes_off(2, HEARTBEAT);
    let ours = members(1, &[1, 2, 3], &[]);
    let first = LogEntry {
        term: 1,
        index: 1,
        payload: EntryPayload::Members(ours.clone()),
    };
    few.wait(PATIENCE);
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.view(), (vec![3], vec![2, 2, 2]));
    for id in 1..=3 {
        let node = few.node(id);
        assert_eq!(node.storage().log(), &[first.clone(), noop(2, 2)]);
        assert_eq!(node.members(), &ours);
    }
    let (leader, all) = (few.node(3), EntryPayload::Members(ours));
    let out = &mut Effects::new();
    let nobody_else = leader.propose(all, Monotonic::ZERO, &mut ZeroRng, out);
    assert_eq!(nobody_else, None);
}

/// Most of the others have got older logs, and have gone on from there.
#[test]
fn a_node_does_not_follow_a_leader_that_contradicts_it() {
    let other = |index| LogEntry {
        term: 5,
        index,
        payload: EntryPayload::Bytes(b"another one".to_vec()),
    };
    let said_by = |leader, prev: (u64, u64), entries, leader_commit| RaftMsg::AppendEntries {
        term: 7,
        leader: NodeId(leader),
        prev_log_index: prev.0,
        prev_log_term: prev.1,
        entries,
        leader_commit,
    };
    let snapshot = |leader, index, term| RaftMsg::InstallSnapshot {
        term: 7,
        leader_id: NodeId(leader),
        last_included_index: index,
        last_included_term: term,
        offset: 0,
        data: vec![],
        done: true,
        members: members(77, &[1, 2, 3], &[]),
    };
    // Node 3 knows that the first three entries are decided. It may have compacted them away.
    let nodes = |is_compacted| {
        let mut storage = node(3, 5, &[(5, 4)]).storage().clone();
        if is_compacted {
            let meta = SnapshotMeta {
                last_included_index: 3,
                last_included_term: 5,
            };
            storage.save_snapshot(meta, &members(77, &[1, 2, 3], &[]), b"");
            storage.compact_to(3);
        }
        let mut few = Few::new([node(2, 5, &[(5, 4)]), started(3, &[1, 2, 3], storage)]);
        few.hears(3, 1, said_by(1, (4, 5), vec![], 3)).unwrap();
        assert_eq!(few.node(3).commit_index(), 3);
        assert_eq!(few.node(3).contradicted_by(), None);
        few
    };

    for (is_compacted, wrong, at) in [
        (false, said_by(1, (3, 6), vec![noop(7, 4)], 0), 3),
        (
            false,
            said_by(1, (1, 5), vec![noop(5, 2), noop(6, 3), noop(7, 4)], 0),
            3,
        ),
        // The same term has had two leaders, because somebody has forgotten its vote.
        (false, said_by(1, (2, 5), vec![other(3), noop(7, 4)], 0), 3),
        (false, snapshot(1, 3, 6), 3),
        // What is missing there, nobody could compare any more.
        (true, said_by(1, (2, 7), vec![], 0), 2),
        (true, said_by(1, (0, 0), vec![noop(7, 1)], 0), 1),
        (true, said_by(1, (1, 5), vec![noop(6, 2), noop(7, 3)], 0), 3),
    ] {
        let mut few = nodes(is_compacted);
        let contradicted = Some((NodeId(1), at));
        assert_eq!(few.hears(3, 1, wrong), None);
        assert_eq!(few.node(3).contradicted_by(), contradicted);
        assert_eq!(few.node(3).storage().last_log_index(), 4);
        // This says nothing about its log.
        few.hears(3, 1, said_by(1, (0, 0), vec![], 0)).unwrap();
        assert_eq!(few.node(3).contradicted_by(), contradicted);

        // Another leader has all that was decided. The rest can still be replaced, also by an entry of the same term.
        few.hears(3, 2, said_by(2, (3, 5), vec![other(4), noop(7, 5)], 3))
            .unwrap();
        assert_eq!(few.node(3).contradicted_by(), None);
        assert_eq!(few.node(3).storage().entry_at(4), Some(other(4)));
    }

    // It is also over if this node has taken over a newer state, or if it leads itself.
    let wrong = || said_by(1, (2, 7), vec![], 0);
    let mut few = nodes(true);
    assert_eq!(few.hears(3, 1, wrong()), None);
    few.hears(3, 2, snapshot(2, 5, 6)).unwrap();
    assert_eq!(few.node(3).contradicted_by(), None);

    let mut few = nodes(true);
    assert_eq!(few.hears(3, 1, wrong()), None);
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.view().0, [3]);
    assert_eq!(few.node(3).contradicted_by(), None);
}

/// Two of them have led the new cluster, one after the other, and the second one has never heard what the first one has
/// written down.
#[test]
fn a_node_is_certain_of_its_cluster_once_nobody_can_replace_its_beginning() {
    let configuration = [1, 2, 3];
    let mut few = Few::new([started(3, &configuration, MemStorage::new())]);
    let mut hears = |leader, cluster, leader_commit| {
        let beginning = LogEntry {
            term: leader,
            index: 1,
            payload: EntryPayload::Members(members(cluster, &configuration, &[])),
        };
        let msg = RaftMsg::AppendEntries {
            term: leader,
            leader: NodeId(leader),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![beginning],
            leader_commit,
        };
        few.hears(3, leader, msg);
        let node = few.node(3);
        let again = started(3, &configuration, node.storage().clone());
        assert_eq!(again.cluster(), node.cluster());
        (node.members().cluster, node.cluster())
    };
    assert_eq!(hears(1, 77, 0), (77, None));
    assert_eq!(hears(2, 88, 0), (88, None));
    assert_eq!(hears(2, 88, 1), (88, Some(88)));
}

/// Somebody has put two more nodes into the configuration of one of them. It would need three votes from now on, and
/// the others go on with two.
#[test]
fn the_configuration_of_a_node_does_not_count_if_the_log_has_the_members() {
    let mut few = Few::new((1..=3).map(|id| started(id, &[1, 2, 3], MemStorage::new())));
    few.goes_off(1, ELECTION_TIMEOUT);
    let ours = members(1, &[1, 2, 3], &[]);
    let with_more = [1, 2, 3, 4, 5];
    let again = started(3, &with_more, few.node(3).storage().clone());
    assert_eq!(again.members(), &ours);

    // It lost its disk as well. Then it hears from the leader who the members are.
    few.nodes
        .insert(NodeId(3), started(3, &with_more, MemStorage::new()));
    assert_eq!(few.node(3).voters().len(), 5);
    few.goes_off(1, HEARTBEAT);
    assert_eq!(few.node(3).members(), &ours);
}

/// If it had a list of its own, a few such nodes could take themselves for the majority. And if it lost its disk, it may
/// have given its vote to somebody else already.
#[test]
fn a_node_that_joins_waits_until_it_hears_who_the_members_are() {
    let entry = |index, payload| LogEntry {
        term: 5,
        index,
        payload,
    };
    let entries = |after, entries| RaftMsg::AppendEntries {
        term: 5,
        leader: NodeId(1),
        prev_log_index: after,
        prev_log_term: if after == 0 { 0 } else { 5 },
        entries,
        leader_commit: 0,
    };
    let change = |index, change| entry(index, EntryPayload::ConfigChange(change));
    let joins = vec![
        change(1, MembershipChange::AddLearner(NodeId(4))),
        change(2, MembershipChange::PromoteLearner(NodeId(4))),
    ];
    let nobody = members(0, &[], &[]);
    for has_log in [false, true] {
        let mut few = Few::new([started(4, &[], MemStorage::new())]);
        if has_log {
            few.hears(4, 1, entries(0, joins.clone()));
            assert_eq!(few.node(4).storage().last_log_index(), 2);
        }
        few.wait(PATIENCE);
        assert_eq!(few.node(4).members(), &nobody);
        let term = few.node(4).current_term();
        assert_eq!(few.goes_off(4, ELECTION_TIMEOUT), 0);
        assert_eq!(few.view(), (vec![], vec![term]));
        let (candidate, last_log_index, last_log_term) = (NodeId(1), 9, 5);
        let asks = [
            RaftMsg::PreVote {
                term: 6,
                candidate,
                last_log_index,
                last_log_term,
            },
            RaftMsg::RequestVote {
                term: 6,
                candidate,
                last_log_index,
                last_log_term,
            },
        ];
        for ask in asks {
            let answer = few.hears(4, 1, ask);
            let is_no = matches!(
                answer,
                Some(
                    RaftMsg::PreVoteResp {
                        vote_granted: false,
                        ..
                    } | RaftMsg::RequestVoteResp {
                        vote_granted: false,
                        ..
                    }
                )
            );
            assert!(is_no, "{answer:?}");
        }
    }

    let mut few = Few::new([started(4, &[], MemStorage::new())]);
    let ours = members(9, &[1, 2, 3], &[]);
    let joins = vec![
        entry(1, EntryPayload::Members(ours)),
        change(2, MembershipChange::AddLearner(NodeId(4))),
    ];
    few.hears(4, 1, entries(0, joins));
    assert_eq!(few.node(4).members(), &members(9, &[1, 2, 3], &[4]));
    let gets_a_vote = change(3, MembershipChange::PromoteLearner(NodeId(4)));
    few.hears(4, 1, entries(2, vec![gets_a_vote]));
    assert_eq!(few.node(4).members(), &members(9, &[1, 2, 3, 4], &[]));
}

/// The others have lost their logs, or are gone altogether. Then nobody can say any more which of its last entries were
/// committed, so all of them are.
#[test]
fn a_node_can_go_on_alone() {
    let mut few = Few::new([node(1, 5, &[(5, 4)]), node(2, 5, &[])]);
    let goes_on = |few: &mut Few, id| {
        let (now, mut out) = (few.now, Effects::new());
        let goes_on = few.node(id).go_on_alone(now, &mut ZeroRng, &mut out);
        assert!(out.sends.is_empty(), "{:?}", out.sends);
        goes_on
    };
    let from_the_leader = RaftMsg::AppendEntries {
        term: 5,
        leader: NodeId(3),
        prev_log_index: 4,
        prev_log_term: 5,
        entries: vec![],
        leader_commit: 2,
    };
    few.hears(1, 3, from_the_leader);
    assert!(!goes_on(&mut few, 1), "it hears from a leader");
    few.wait(PATIENCE);
    assert!(!goes_on(&mut few, 2), "it knows nothing");
    assert_eq!(few.view(), (vec![], vec![5, 5]));
    assert!(goes_on(&mut few, 1));
    assert!(!goes_on(&mut few, 1), "it leads itself");

    // It is the only member of a new cluster, also after a restart.
    let alone = members(1, &[1], &[]);
    for term in [6, 7] {
        assert_eq!(few.view(), (vec![1], vec![term, 5]));
        let has = few.node(1);
        assert_eq!((has.members(), has.cluster()), (&alone, Some(1)));
        assert_eq!(has.commit_index(), term - 1);
        assert_eq!(has.storage().log().last(), Some(&noop(term, term - 1)));
        assert_eq!(has.storage().log_start_index(), 5);
        let again = started(1, &[1, 2, 3], has.storage().clone());
        few.nodes.insert(NodeId(1), again);
        few.goes_off(1, ELECTION_TIMEOUT);
    }

    // The others get everything from it.
    let joins = MembershipChange::AddLearner(NodeId(2));
    assert_eq!(propose_member(few.node(1), joins), Some(8));
    few.goes_off(1, HEARTBEAT);
    let node = few.node(2);
    assert_eq!(node.members(), &members(1, &[1], &[2]));
    assert_eq!(node.storage().last_log_index(), 8);
}

/// As long as it has not heard who the members are, its vote would be missing.
#[test]
fn a_learner_that_has_heard_nothing_yet_does_not_get_a_vote() {
    let now = Monotonic::ZERO;
    let mut leader = leader_of_three(now);
    follows(&mut leader, 2, 1, now);
    let change = MembershipChange::AddLearner(NodeId(4));
    assert_eq!(propose_member(&mut leader, change), Some(2));
    assert!(!leader.learner_caught_up(NodeId(4)));
    follows(&mut leader, 4, 1, now);
    assert!(leader.learner_caught_up(NodeId(4)));
}

/// Where a log ends.
fn end(term: u64, index: u64) -> LogEnd {
    LogEnd { term, index }
}

/// Whether the node 3 would vote for the node 1 in its next term, if the log of that one ended there.
fn votes(few: &mut Few, its: LogEnd) -> bool {
    let term = few.node(3).current_term() + 1;
    let (candidate, last_log_index, last_log_term) = (NodeId(1), its.index, its.term);
    let asks = [
        RaftMsg::PreVote {
            term,
            candidate,
            last_log_index,
            last_log_term,
        },
        RaftMsg::RequestVote {
            term,
            candidate,
            last_log_index,
            last_log_term,
        },
    ];
    let answers = asks.map(|ask| match few.hears(3, 1, ask) {
        Some(
            RaftMsg::PreVoteResp { vote_granted, .. }
            | RaftMsg::RequestVoteResp { vote_granted, .. },
        ) => vote_granted,
        other => panic!("{other:?}"),
    });
    assert_eq!(answers[0], answers[1]);
    answers[0]
}

/// The node 1 leads in the term 5, and sends the entries from one index to another.
fn tells(from: u64, to: u64) -> RaftMsg {
    let entry = |index| match index {
        1 => LogEntry {
            payload: EntryPayload::Members(members(9, &[1, 2, 3], &[])),
            ..noop(5, 1)
        },
        _ => noop(5, index),
    };
    RaftMsg::AppendEntries {
        term: 5,
        leader: NodeId(1),
        prev_log_index: from - 1,
        prev_log_term: if from == 1 { 0 } else { 5 },
        entries: (from..=to).map(entry).collect(),
        leader_commit: to,
    }
}

/// The first four entries, in one piece.
fn first_part() -> RaftMsg {
    RaftMsg::InstallSnapshot {
        term: 5,
        leader_id: NodeId(1),
        last_included_index: 4,
        last_included_term: 5,
        offset: 0,
        data: CountingSm::new().snapshot(),
        done: true,
        members: members(9, &[1, 2, 3], &[]),
    }
}

/// It may have lost its disk. If it has got back only a part of what it had confirmed, it could help somebody to lead who
/// lacks the rest, or lead the others itself.
#[test]
fn a_node_has_no_vote_before_it_has_everything() {
    let mut few = Few::new([started(3, &[], MemStorage::new())]);
    few.hears(3, 1, first_part()).unwrap();
    // This only says that the leader is still there.
    few.hears(3, 1, tells(1, 0)).unwrap();
    few.wait(PATIENCE);
    assert_eq!(few.node(3).reached().log, end(5, 4));
    assert_eq!(few.node(3).members(), &members(9, &[1, 2, 3], &[]));
    assert!(!few.node(3).is_whole());
    assert!(!votes(&mut few, end(9, 100)));
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.node(3).pre_votes, None);

    let mut few = Few::new([started(3, &[], MemStorage::new())]);
    few.hears(3, 1, first_part()).unwrap();
    few.hears(3, 1, tells(5, 7)).unwrap();
    few.wait(PATIENCE);
    assert!(few.node(3).is_whole());
    assert!(!votes(&mut few, end(5, 6)));
    assert!(votes(&mut few, end(5, 7)));
    few.goes_off(3, ELECTION_TIMEOUT);
    assert!(few.node(3).pre_votes.is_some());
}

/// What it has got so far looks like any other log.
#[test]
fn a_node_still_knows_after_a_restart_that_something_is_missing() {
    let again = |few: &mut Few| {
        let storage = few.node(3).storage().clone();
        // Now that its log says who the members are, its configuration does not matter.
        few.nodes.insert(NodeId(3), started(3, &[3, 7], storage));
        few.wait(PATIENCE);
        few.node(3).is_whole()
    };
    let mut few = Few::new([started(3, &[], MemStorage::new())]);
    few.hears(3, 1, first_part()).unwrap();
    assert!(!again(&mut few));
    assert_eq!(few.node(3).reached().log, end(5, 4));
    assert_eq!(few.node(3).members(), &members(9, &[1, 2, 3], &[]));
    assert!(!votes(&mut few, end(9, 100)));
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.node(3).pre_votes, None);

    // It has asked the others. That does not last any longer than the node.
    let others = Reached {
        term: 6,
        log: end(5, 9),
    };
    let node = few.node(3);
    assert!(node.begin_with([].into(), others, &mut ZeroRng, &mut Effects::new()));
    assert!(votes(&mut few, end(5, 9)));
    assert!(!again(&mut few));
    assert!(!votes(&mut few, end(5, 9)));

    // It has the vote that it has given somebody since then, so the leader has to come later.
    let term = few.node(3).current_term();
    let mut all = tells(5, 9);
    if let RaftMsg::AppendEntries { term: its, .. } = &mut all {
        *its = term;
    }
    few.hears(3, 1, all).unwrap();
    assert!(few.node(3).is_whole());
    assert!(again(&mut few));
    assert!(!votes(&mut few, end(5, 8)));
    assert!(votes(&mut few, end(5, 9)));
}

/// Before it asked the others, it may have helped to elect somebody whom the leader before has not heard of yet. And what
/// comes from a leader may have been on its way for so long that there is more by now.
#[test]
fn a_node_goes_by_what_the_others_have_reached() {
    let mut few = Few::new([started(3, &[], MemStorage::new())]);
    let hears_of = |few: &mut Few, term, log| {
        let other = Reached { term, log };
        few.node(3)
            .hears_of(other, &mut ZeroRng, &mut Effects::new());
    };
    hears_of(&mut few, 5, end(5, 7));
    hears_of(&mut few, 4, end(3, 90));
    few.hears(3, 1, tells(1, 6)).unwrap();
    assert!(!few.node(3).is_whole());
    few.hears(3, 1, tells(7, 7)).unwrap();
    assert!(few.node(3).is_whole());

    hears_of(&mut few, 6, end(6, 8));
    let refuses = RaftMsg::AppendEntriesResp {
        term: 6,
        success: false,
        match_index: 7,
    };
    assert_eq!(few.hears(3, 1, tells(8, 9)), Some(refuses));
    // It has forgotten nothing by now, so whatever the others have does not concern its vote.
    few.wait(PATIENCE);
    assert!(votes(&mut few, end(5, 7)));
}

/// Nobody leads the others, and maybe nobody can without this node.
#[test]
fn a_node_that_has_heard_from_all_others_votes_for_those_who_know_enough() {
    let begins = |few: &mut Few, term, log| {
        let voters = [1, 2, 3].map(NodeId).into();
        let others = Reached { term, log };
        let node = few.node(3);
        node.begin_with(voters, others, &mut ZeroRng, &mut Effects::new())
    };
    let new = || Few::new([started(3, &[], MemStorage::new())]);

    let mut few = new();
    assert!(begins(&mut few, 7, end(6, 20)));
    assert_eq!(few.node(3).members(), &members(0, &[1, 2, 3], &[]));
    // Somebody may have got its vote in this term already.
    let asks = RaftMsg::RequestVote {
        term: 7,
        candidate: NodeId(1),
        last_log_index: 99,
        last_log_term: 6,
    };
    let refuses = RaftMsg::RequestVoteResp {
        term: 7,
        vote_granted: false,
    };
    assert_eq!(few.hears(3, 1, asks), Some(refuses));
    assert!(!votes(&mut few, end(6, 19)));
    assert!(votes(&mut few, end(6, 20)));
    assert!(votes(&mut few, end(7, 1)));
    // It lacks what it wants to see with others.
    assert_eq!(few.goes_off(3, ELECTION_TIMEOUT), 0);
    assert_eq!(few.node(3).pre_votes, None);

    // The one who knows the most has lost its disk, too. But if somebody knows more now, that does not matter.
    assert!(!begins(&mut few, 12, end(9, 40)));
    let more = Reached {
        term: 9,
        log: end(9, 40),
    };
    few.node(3)
        .hears_of(more, &mut ZeroRng, &mut Effects::new());
    assert!(!votes(&mut few, end(6, 19)));
    assert!(votes(&mut few, end(6, 20)));
    assert!(begins(&mut few, 7, end(6, 10)));
    assert!(!votes(&mut few, end(6, 9)));
    assert!(votes(&mut few, end(6, 10)));
    assert!(!few.node(3).is_whole());

    // It has got a part of the log before the leader went down. Whoever has less than that does not get its vote.
    let mut few = new();
    few.hears(3, 1, first_part()).unwrap();
    few.wait(PATIENCE);
    assert!(begins(&mut few, 5, end(5, 2)));
    assert_eq!(few.node(3).members(), &members(9, &[1, 2, 3], &[]));
    assert!(!votes(&mut few, end(5, 3)));
    assert!(votes(&mut few, end(5, 4)));
    few.goes_off(3, ELECTION_TIMEOUT);
    assert!(few.node(3).pre_votes.is_some());

    // Nobody has anything, so there is nothing to forget.
    let mut few = new();
    assert!(begins(&mut few, 0, end(0, 0)));
    assert!(few.node(3).is_whole());
    assert!(!few.node(3).storage().is_partial());
    assert!(!begins(&mut few, 0, end(0, 0)));
    assert!(votes(&mut few, end(0, 0)));
}

/// What such a node has in its log is all that there is from now on.
#[test]
fn whoever_leads_has_everything() {
    let mut few = Few::new([started(3, &[], MemStorage::new())]);
    few.hears(3, 1, first_part()).unwrap();
    few.wait(PATIENCE);
    let (now, mut out) = (few.now, Effects::new());
    assert!(few.node(3).go_on_alone(now, &mut ZeroRng, &mut out));
    assert!(few.node(3).is_whole());
    assert!(!few.node(3).storage().is_partial());

    let mut few = Few::new([
        started(1, &[1, 2, 3], MemStorage::new()),
        started(3, &[], MemStorage::new()),
    ]);
    few.hears(3, 1, first_part()).unwrap();
    few.wait(PATIENCE);
    let (voters, others) = ([1, 2, 3].map(NodeId).into(), few.node(1).reached());
    let others = Reached {
        log: end(1, 1),
        ..others
    };
    let node = few.node(3);
    assert!(node.begin_with(voters, others, &mut ZeroRng, &mut Effects::new()));
    assert!(!few.node(3).is_whole());
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.view().0, [3]);
    assert!(few.node(3).is_whole());
    assert!(!few.node(3).storage().is_partial());
}

/// Its configuration named others, but they were never there. Then somebody has taken them out.
#[test]
fn a_node_can_begin_alone_after_it_has_waited_for_others() {
    let storage = started(3, &[], MemStorage::new()).storage().clone();
    assert!(storage.is_partial());
    let mut few = Few::new([started(3, &[3], storage)]);
    assert!(few.node(3).is_whole());
    few.goes_off(3, ELECTION_TIMEOUT);
    assert_eq!(few.view().0, [3]);
    let storage = few.node(3).storage().clone();
    assert!(started(3, &[], storage).is_whole());
}

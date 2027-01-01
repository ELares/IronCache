// SPDX-License-Identifier: MIT OR Apache-2.0
//! Whatever the nodes decide, and however a node gets to know it, all of them have the same state afterwards.
//!
//! Each node applies the log to a map of its own, which has the node itself in it from the beginning. So it is easy to do
//! something else there if a decision is about the node itself, and then the node has another idea of the cluster than the
//! others, for ever. Here random decisions are applied by nodes that are members, that were forgotten and come back, and that
//! nobody has ever let in. The state that each of them would store or send to others has to be the same, byte for byte. And a
//! node has to take itself for what it would be if it had begun with this state.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use ironcache_cluster::{SlotMap, SlotMutError, made_up_id};
use ironcache_env::{Rng, SplitMix64};
use ironcache_raft::{ConfigCmd, EntryPayload, LogEntry, SlotMove, StateMachine};

use crate::ConfigSm;

const HOST: &str = "127.0.0.1";

/// The nodes, each with its port. Nobody ever lets the last one in.
fn nodes() -> [(String, u16); 5] {
    [0, 1, 2, 3, 9].map(|number| (number.to_string().repeat(40), 7000 + number))
}

/// What a node takes itself for, and what it does with the first slots.
#[derive(Debug, PartialEq)]
struct Role {
    run: Option<u64>,
    patience: Duration,
    primary: Option<Box<str>>,
    has_replicas: bool,
    has: Vec<u16>,
    copies: Vec<u16>,
    gets: Vec<(u16, Option<u64>)>,
}

impl Role {
    fn of(node: &ConfigSm) -> Self {
        let map = node.map();
        let my_id = map.me().id;
        let slots = |is_it: &dyn Fn(u16) -> bool| (0..9).filter(|&slot| is_it(slot)).collect();
        Role {
            run: map.run_of(&my_id),
            patience: map.patience_of(&my_id),
            primary: map.my_primary().map(|its| its.id),
            has_replicas: map.is_copied(),
            has: slots(&|slot| map.owns(slot)),
            copies: slots(&|slot| map.copies(slot)),
            gets: (0..9)
                .map(|slot| (slot, map.arriving_since(slot)))
                .collect(),
        }
    }
}

/// Something that may be decided about these nodes. There are so few nodes, slots and runs that it is often about the same
/// ones.
fn a_decision(random: &mut SplitMix64, nodes: &[(String, u16)]) -> ConfigCmd {
    let mut below = |bound: usize| random.gen_below(bound as u64) as usize;
    let (one, other) = (below(nodes.len()), below(nodes.len()));
    let (kind, run) = (below(16), below(3) as u64);
    let (first, count) = (below(6), 1 + below(3));
    let as_of = below(40) as u64;
    let id = |node: usize| nodes[node].0.clone();
    let slots: Vec<u16> = (first..first + count).map(|slot| slot as u16).collect();
    match kind {
        0 | 1 => ConfigCmd::AddNode {
            id: id(one),
            host: HOST.to_owned(),
            port: nodes[if run == 0 { other } else { one }].1,
        },
        2 | 3 => ConfigCmd::RemoveNode { id: id(one) },
        4 => ConfigCmd::AssignSlots {
            node: id(one),
            slots,
        },
        5 => ConfigCmd::AddSlots {
            node: id(one),
            slots,
        },
        6 => ConfigCmd::ReleaseSlots {
            node: id(one),
            slots: (0..9).collect(),
        },
        7 | 8 => ConfigCmd::SetPrimary {
            node: id(one),
            primary: id(other),
        },
        9 => ConfigCmd::Serves {
            node: id(one),
            run,
            patience: 1000 * run,
        },
        10 => ConfigCmd::FailOver {
            from: id(one),
            to: id(other),
            run: Some(run),
            on_its_own: None,
        },
        11 | 12 => ConfigCmd::MoveSlots {
            moves: vec![SlotMove {
                slots,
                from: None,
                to: id(one),
            }],
        },
        13 => ConfigCmd::HandOverSlots {
            slots,
            from: id(one),
            to: id(other),
            run,
            as_of,
        },
        14 => ConfigCmd::SetAddress {
            id: id(one),
            host: HOST.to_owned(),
            port: nodes[other].1 + 100 * run as u16,
        },
        _ => ConfigCmd::SetSlotOwner {
            slot: slots[0],
            node: id(one),
        },
    }
}

/// How the nodes of a history are known to each other.
#[derive(Clone, Copy, PartialEq)]
enum Ids {
    /// Each by its own id.
    Own,
    /// The server of the first node is in the cluster under a second id as well, which was made up from its address. It also
    /// stands for another node if that one comes to this address.
    OneMadeUp,
    /// The same, and there may be two nodes at once at this address. Then nobody can know which of the two it is.
    OneForTwo,
}

/// Whether `cmd` lets in a node at an address for which there is a made-up id and another node, or an id for two nodes.
fn is_for_two(cmd: &ConfigCmd, map: &SlotMap) -> bool {
    let ConfigCmd::AddNode { id, host, port } = cmd else {
        return false;
    };
    let made_up = made_up_id(host, *port);
    let is_there = |its: &str| map.address_of(its) == Some((host.clone(), *port));
    let mut there: BTreeSet<String> = nodes().map(|(id, _)| id).into();
    there.retain(|its| is_there(its) || its == id);
    (is_there(&made_up) || *id == made_up) && there.len() > 1
}

/// Whether the node `id` can be what it is for the node with this map. If it is a replica, its primary is another node, and no
/// replica. And it has no slots then, and gets none.
fn can_be(map: &SlotMap, id: &str) -> bool {
    let names = map.names_of(id);
    let is_its = |node: Option<Box<str>>| node.is_some_and(|node| names.contains(&node));
    let has_or_gets = |slot| is_its(map.owner_id(slot)) || is_its(map.destination_of(slot));
    map.primary_of(id).is_none_or(|primary| {
        let is_another = !names.contains(&primary) && map.primary_of(&primary).is_none();
        is_another && !(0..9).any(has_or_gets)
    })
}

/// Whether `slot` is about to move to the node that has it, or to a replica, which never gets any.
fn goes_wrong(map: &SlotMap, slot: u16) -> bool {
    let (owner, to) = (map.owner_id(slot), map.destination_of(slot));
    to.is_some_and(|to| {
        let is_there = owner.is_some_and(|owner| map.names_of(&owner).contains(&to));
        is_there || map.primary_of(&to).is_some()
    })
}

/// Lets all nodes apply random decisions. Now and then one of them gets the state of another one instead.
fn decide(seed: u64, ids: Ids) {
    let nodes = nodes();
    // The configuration of a node may not say where it is. Then only the others know that.
    let host = ["", HOST][seed as usize % 2];
    let new = |(id, port): &(String, u16)| {
        // It has nothing but itself yet.
        ConfigSm::new(Arc::new(SlotMap::empty_self(id, host, *port)))
    };
    let mut members = nodes[..4].to_vec();
    if ids != Ids::Own {
        members.push((made_up_id(HOST, nodes[0].1), nodes[0].1));
    }
    let mut random = SplitMix64::new(seed);
    let mut machines = nodes.each_ref().map(new);
    let mut log = Vec::new();
    for index in 1..=300 {
        let cmd = a_decision(&mut random, &members);
        if ids == Ids::OneMadeUp && is_for_two(&cmd, machines[4].map()) {
            continue;
        }
        log.push(cmd.clone());
        let entry = LogEntry {
            term: 1,
            index,
            payload: EntryPayload::Config(cmd.clone()),
        };
        for machine in &mut machines {
            machine.apply(&entry);
        }

        let last = &log[log.len().saturating_sub(12)..];
        let outcomes = machines.each_ref().map(|its| its.outcomes().of(index));
        let state = machines[4].snapshot();
        for ((machine, (id, _)), outcome) in machines.iter().zip(&nodes).zip(&outcomes) {
            // A node that is to be forgotten stays in its own map, and says so.
            let is_about_itself = cmd == ConfigCmd::RemoveNode { id: id.clone() };
            let knows_itself = is_about_itself && *outcome == Some(Err(SlotMutError::ForgetSelf));
            assert!(
                knows_itself || *outcome == outcomes[4],
                "seed {seed}, change {index}: {outcome:?} at {id}, {:?} elsewhere, after {last:#?}",
                outcomes[4]
            );
            assert!(
                machine.snapshot() == state,
                "seed {seed}, change {index}: {id} has another state than the others after {last:#?}"
            );
            assert!(
                ids == Ids::OneForTwo || can_be(machine.map(), id),
                "seed {seed}, change {index}: {id} is {:?} after {last:#?}",
                Role::of(machine)
            );
        }
        let map = machines[4].map();
        for (id, _) in members.iter().filter(|_| ids != Ids::OneForTwo) {
            let primary = map.primary_of(id);
            assert!(
                can_be(map, id),
                "seed {seed}, change {index}: {id} copies {primary:?} after {last:#?}"
            );
        }
        for (id, _) in &members {
            let primary = map.primary_of(id);
            let second = primary.as_ref().and_then(|its| map.primary_of(its));
            assert!(
                second.is_none(),
                "seed {seed}, change {index}: {id} copies {primary:?}, which copies {second:?}, after {last:#?}"
            );
        }
        let wrong: Vec<u16> = (0..9).filter(|&slot| goes_wrong(map, slot)).collect();
        assert!(
            wrong.is_empty(),
            "seed {seed}, change {index}: {wrong:?} move to where they are, or to a replica, after {last:#?}"
        );
        if random.gen_below(10) == 0 {
            let starts = random.gen_below(5) as usize;
            for (number, node) in nodes.iter().enumerate() {
                let mut begins = new(node);
                begins.restore(&state);
                let why = format!("seed {seed}, change {index}: {number} after {last:#?}");
                assert!(begins.snapshot() == state, "{why}");
                if ids != Ids::OneForTwo {
                    is_like(&machines[number], &begins, &why);
                }
                if number == starts {
                    machines[number] = begins;
                }
            }
        }
    }
}

/// Whether `node` takes itself for what it would be if it had begun with this state. But one that was forgotten may still know
/// more about what it has to remove.
fn is_like(node: &ConfigSm, begins: &ConfigSm, why: &str) {
    assert_eq!(Role::of(node), Role::of(begins), "{why}");
    let [knows, has_to_know] = [node, begins].map(|its| {
        let slots = its.map().leftovers(0..9).into_iter();
        slots.map(|(slot, _)| slot).collect::<BTreeSet<u16>>()
    });
    let knows_it = knows.is_superset(&has_to_know);
    assert!(knows_it, "{knows:?} {has_to_know:?} {why}");
}

#[test]
fn all_nodes_have_the_same_state_after_any_decisions() {
    for seed in 0..200 {
        decide(seed, Ids::Own);
    }
}

/// The same if there is an id that was made up from an address.
#[test]
fn all_nodes_have_the_same_state_if_one_is_known_by_two_ids() {
    for seed in 0..200 {
        decide(seed, Ids::OneMadeUp);
    }
    for seed in 0..50 {
        decide(seed, Ids::OneForTwo);
    }
}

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
            port: nodes[one].1,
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
            port: nodes[one].1 + 100 * run as u16,
        },
        _ => ConfigCmd::SetSlotOwner {
            slot: slots[0],
            node: id(one),
        },
    }
}

/// Lets all nodes apply random decisions. Now and then one of them gets the state of another one instead.
///
/// With `has_twin`, the server of the first node is in the cluster under a second id as well, which was made up from its
/// address. The configuration of a node may not say where it is (`host`), so that only the others know that.
fn decide(seed: u64, has_twin: bool, host: &str) {
    let nodes = nodes();
    let new = |(id, port): &(String, u16)| {
        // It has nothing but itself yet.
        ConfigSm::new(Arc::new(SlotMap::empty_self(id, host, *port)))
    };
    let mut members = nodes[..4].to_vec();
    if has_twin {
        members.push((made_up_id(HOST, nodes[0].1), nodes[0].1));
    }
    let mut random = SplitMix64::new(seed);
    let mut machines = nodes.each_ref().map(new);
    let mut log = Vec::new();
    for index in 1..=300 {
        let cmd = a_decision(&mut random, &members);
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
        }
        if random.gen_below(10) == 0 {
            let goes_on = random.gen_below(5) as usize;
            for (number, node) in nodes.iter().enumerate() {
                let mut begins = new(node);
                begins.restore(&state);
                assert!(begins.snapshot() == state, "seed {seed}, {index}");
                let (is, would_be) = (Role::of(&machines[number]), Role::of(&begins));
                assert_eq!(is, would_be, "seed {seed}, {index}: {number}, {last:#?}");
                // One that was forgotten may still know more about what it has to remove.
                let [knows, has_to_know] = [&machines[number], &begins].map(|its| {
                    let slots = its.map().leftovers(0..9).into_iter();
                    slots.map(|(slot, _)| slot).collect::<BTreeSet<u16>>()
                });
                assert!(
                    knows.is_superset(&has_to_know),
                    "seed {seed}, {index}: {number}, {knows:?} {has_to_know:?} {last:#?}"
                );
                if number == goes_on {
                    machines[number] = begins;
                }
            }
        }
    }
}

#[test]
fn all_nodes_have_the_same_state_after_any_decisions() {
    for seed in 0..200 {
        decide(seed, false, ["", HOST][seed as usize % 2]);
    }
}

/// The same if the server of one node is in the cluster twice, once under an id that was made up from its address.
#[test]
fn all_nodes_have_the_same_state_if_one_is_known_by_two_ids() {
    for seed in 0..200 {
        decide(seed, true, ["", HOST][seed as usize % 2]);
    }
}

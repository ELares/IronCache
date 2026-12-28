// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLUSTER MEET`, `CLUSTER FORGET` and `CLUSTER RECOVER` in raft mode: who belongs to the cluster.
//!
//! Each of the first two changes two things, one after the other: the table of the nodes, where everybody finds the
//! address of a node and its slots, and the members of the Raft group, who hear of all changes and decide about them. The
//! table always comes first. The others can only reach a node that is let in if they know where it is. And whether a node
//! can go is decided with the table: as long as it has slots, it stays there, and then it has to stay a member, too, or it
//! would serve these slots without ever hearing that somebody else has got them.
//!
//! If only the first of the two comes about, no harm is done, and the same command does the rest when it is sent again.
//!
//! `CLUSTER MEET` is also what tells the cluster that a node has another address now.
//!
//! Every node can be asked for it. What this one knows of the others may be a moment old, so it only looks for reasons
//! against a change, and leaves it to the leader whether there is anything left to do.

use super::serve_cluster_cmd::{decide, has_own_copy, index_of, just_changed, refused, slot_map};
use crate::raft_boot::{build_cluster_security, is_always_here, node_id_from_announce};
use bytes::Bytes;
use ironcache_cluster::{CLUSTER_SLOTS, SlotMap, SlotMutError};
use ironcache_clusterbus::{PeerEndpoint, bus_port};
use ironcache_protocol::ErrorReply;
use ironcache_raft::{ConfigCmd, MembershipChange, NodeId};
use ironcache_raft_net::{Other, Who, WhyNot, who_is};
use ironcache_runtime::TokioRuntime;
use ironcache_server::cmd_cluster::parse_address;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ClusterConfig, ProposeOutcome, RaftHandle, View};
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// So long a command waits for the answer of another node, and so long until the others agree to a change of the members.
/// Many clients only wait for 5 seconds, and whoever has sent the command should hear what is wrong.
const PATIENCE: Duration = Duration::from_secs(4);

/// The pause before it tries again.
const PAUSE: Duration = Duration::from_millis(200);

/// `CLUSTER MEET <host> <port> [<bus-port>]`: the node there belongs to this cluster from now on.
///
/// It has no vote at first. The leader gives it one as soon as it has everything that has been decided so far.
///
/// Only the node itself knows its id, and whether it is free, so it is asked. If it doesn't answer, nothing is changed.
pub(super) async fn meet(
    ctx: &ServerContext,
    raft: &RaftHandle,
    host: &[u8],
    port: &[u8],
    named: Option<&Bytes>,
) -> Result<(), ErrorReply> {
    let (host, port) = parse_address(host, port, named)?;
    let place = PeerEndpoint::new(host.clone(), bus_port(port));
    if let Some(named) = named.filter(|named| **named != place.port.to_string()) {
        return Err(ErrorReply::err(format!(
            "Invalid bus port specified: {}. That of a node with the port {port} always is {}",
            String::from_utf8_lossy(named),
            place.port
        )));
    }
    let now = raft.until(|now| now.view == View::Shown && now.cluster.is_some());
    let now = now.await;
    let (View::Shown, Some(own)) = (now.view, now.cluster) else {
        return Err(knows_too_little());
    };
    let who = ask(ctx, &place).await?;
    let node = node_id_from_announce(&who.id);
    let is_member = has(&members(raft).await?, node);
    let map = slot_map(ctx)?;
    if let Some(why) = objection(&who, own, is_member, map) {
        return Err(ErrorReply::err(format!(
            "Nothing was changed. The node at {place} can not be let in: {why}"
        )));
    }
    if let Some(known) = map
        .address_of(&who.id)
        .filter(|its| is_worse(&host, &its.0))
    {
        return Err(ErrorReply::err(format!(
            "Nothing was changed. The cluster knows the node {} at {}:{}, and the nodes on other machines would not find \
             it at {host}",
            who.id, known.0, known.1
        )));
    }

    let_in(ctx, raft, &who.id, &host, port).await
}

/// Whether a node at `known` can't be found at `host` by all that find it there now.
fn is_worse(host: &str, known: &str) -> bool {
    is_always_here(host) && !known.is_empty() && !is_always_here(known)
}

/// The node `id`, whose clients find it at this address, belongs to the cluster from now on. If it does already, it may have
/// had another address so far.
async fn let_in(
    ctx: &ServerContext,
    raft: &RaftHandle,
    id: &str,
    host: &str,
    port: u16,
) -> Result<(), ErrorReply> {
    let node = node_id_from_announce(id);
    let map = slot_map(ctx)?;
    let now = (host.to_owned(), port);
    // If another node has been told to forget it a moment ago, this one may only know that after the first time.
    for _ in 0..2 {
        let was = map.address_of(id);
        if was.as_ref() != Some(&now) {
            let (id, (host, port)) = (id.to_owned(), now.clone());
            let cmd = if was.is_none() {
                ConfigCmd::AddNode { id, host, port }
            } else {
                ConfigCmd::SetAddress { id, host, port }
            };
            match decide(ctx, raft, cmd).await? {
                Ok(()) | Err(SlotMutError::UnknownNode(_)) => {}
                Err(why) => return Err(refused(&why)),
            }
        }
        let index = change_members(ctx, raft, MembershipChange::AddLearner(node)).await?;
        if !has_own_copy(raft, index).await || map.address_of(id).is_some() {
            return Ok(());
        }
    }
    Err(just_changed())
}

/// If the others look for this node where nobody can find it ([`SlotMap::me_if_nobody_finds_it`]), it tells them where it is.
pub(crate) async fn say_where_this_node_is(ctx: ServerContext) {
    let (Ok(map), Some(raft)) = (slot_map(&ctx), &ctx.raft) else {
        return;
    };
    // Before that it may have an old state.
    while raft.until(|now| now.view == View::Shown).await.view != View::Shown {
        sleep(PAUSE).await;
    }
    while let Some(me) = map.me_if_nobody_finds_it() {
        let (id, host, port) = (me.id.to_string(), me.host.to_string(), me.port);
        match decide(&ctx, raft, ConfigCmd::SetAddress { id, host, port }).await {
            Ok(Ok(())) => tracing::info!(
                "ironcache: an older version told the cluster that this node was at 0.0.0.0. Now clients are sent to {}:{port}",
                me.host
            ),
            Ok(Err(why)) => {
                tracing::warn!(
                    "ironcache: an older version told the cluster that this node was at 0.0.0.0, and clients may be sent there. \
                     That can't be changed now: {why}"
                );
                return;
            }
            // Nobody leads the cluster at the moment.
            Err(_) => sleep(PAUSE).await,
        }
    }
}

/// `CLUSTER FORGET <id>`: this node does not belong to the cluster any more.
pub(super) async fn forget(
    ctx: &ServerContext,
    raft: &RaftHandle,
    id: &[u8],
) -> Result<(), ErrorReply> {
    if raft.until(|now| now.view == View::Shown).await.view != View::Shown {
        return Err(knows_too_little());
    }
    let id = String::from_utf8_lossy(id).into_owned();
    let node = node_id_from_announce(&id);
    let members = members(raft).await?;
    let is_member = has(&members, node);
    let map = slot_map(ctx)?;
    let is_known = map
        .find_node(|id| node_id_from_announce(id) == node)
        .is_some();
    let has_slots = || (0..CLUSTER_SLOTS).any(|slot| map.owns(slot));
    match map.may_forget(&id) {
        Ok(()) => {}
        // A command before this one has not come to its end.
        Err(SlotMutError::UnknownNode(_)) if is_member && !is_known => {}
        // A node can't leave its own table. But if it leads the others, nobody else can let it go.
        Err(SlotMutError::ForgetSelf) if is_member && members.voters.len() > 1 => {
            if has_slots() {
                return Err(refused(&SlotMutError::NodeOwnsSlots(id)));
            }
        }
        Err(why) => return Err(refused(&why)),
    }

    let is_me = node == raft.node_id();
    if is_known {
        let outcome = decide(ctx, raft, ConfigCmd::RemoveNode { id: id.clone() }).await?;
        let why = match outcome {
            // Somebody else was faster.
            Ok(()) | Err(SlotMutError::UnknownNode(_)) => None,
            // This node stays in its own table, whatever the others do.
            Err(SlotMutError::ForgetSelf) => {
                has_slots().then(|| SlotMutError::NodeOwnsSlots(id.clone()))
            }
            // Somebody has given it slots at the last moment.
            Err(why) => Some(why),
        };
        if let Some(why) = why {
            return Err(refused(&why));
        }
    }
    let index = change_members(ctx, raft, MembershipChange::RemoveVoter(node)).await?;
    // The others do not tell this node anything any more if it is the one that has gone.
    if !is_me {
        has_own_copy(raft, index).await;
    }
    Ok(())
}

/// `CLUSTER RECOVER`: the others are gone for good, or so many of them that the rest can't decide anything any more. This
/// node goes on alone, as the first one of a new cluster.
///
/// The table of the nodes stays as it is, so all slots stay where they are. Whoever comes back is let in again ([`meet`]).
///
/// The node asks all others first. If this should better not happen, one of them mostly can tell.
pub(super) async fn recover(raft: &RaftHandle) -> Result<(), ErrorReply> {
    let Err(why) = raft.go_on_alone().await else {
        return Ok(());
    };
    let name =
        |Other { id, place }| format!("The node {id}, which listens for the others at {place},");
    let why = match why {
        WhyNot::HasLeader => {
            "The cluster has a leader, so there is nothing to recover from".to_owned()
        }
        WhyNot::KnowsNothing => {
            "This node does not know anything about the cluster, so it can not go on with it"
                .to_owned()
        }
        WhyNot::EnoughAreThere { count, of } => format!(
            "{count} of the {of} nodes with a vote are there. That is enough to elect a leader, so wait for that. If the \
             others are to be given up, stop them first"
        ),
        WhyNot::KnowsLess(who) => format!(
            "{} knows more about the cluster than this one. Send the command to that one",
            name(who)
        ),
        WhyNot::OtherCluster { who, its, own } => format!(
            "{} belongs to the cluster {its:016x}, and this one to {own:016x}. If that one was sent the command before, \
             this one has to join it (docs/RUNBOOK.md, \"Lost raft quorum\")",
            name(who)
        ),
    };
    Err(ErrorReply::err(format!("Nothing was changed. {why}")))
}

/// Who belongs to the cluster. While a change is on its way that could still be undone, nobody can say that, so this
/// waits for its end.
async fn members(raft: &RaftHandle) -> Result<ClusterConfig, ErrorReply> {
    let members = timeout(PATIENCE, raft.members()).await;
    members.ok().flatten().ok_or_else(not_agreed)
}

fn has(members: &ClusterConfig, node: NodeId) -> bool {
    members.voters.contains(&node) || members.learners.contains(&node)
}

fn knows_too_little() -> ErrorReply {
    ErrorReply::clusterdown(
        "This node does not know yet who belongs to its cluster. Send the command to another node, or again in a moment",
    )
}

fn not_agreed() -> ErrorReply {
    ErrorReply::clusterdown(
        "The others have not agreed to a change of the members yet. Send the command again",
    )
}

/// Asks the node that listens for the others at `place` who it is. It may only just be starting, so whatever goes
/// wrong is tried again. And if there is nothing in its log, it may still be about to find out from others that it has to
/// wait until a cluster lets it in.
async fn ask(ctx: &ServerContext, place: &PeerEndpoint) -> Result<Who, ErrorReply> {
    let security = build_cluster_security(&ctx.boot);
    let security = security.map_err(|why| ErrorReply::err(why.to_string()))?;
    let mut last = Err("it does not answer".to_owned());
    let answer = async {
        loop {
            let who = who_is(&TokioRuntime::new(), place, security.as_ref(), None).await;
            last = who.map_err(|why| why.to_string());
            if last.as_ref().is_ok_and(knows_what_it_is) {
                return;
            }
            sleep(PAUSE).await;
        }
    };
    let _ = timeout(PATIENCE, answer).await;
    last.map_err(|why| {
        ErrorReply::err(format!(
            "Nothing was changed. The node that should listen for the others at {place} can not be asked who it is: {why}"
        ))
    })
}

/// Whether there is no point in asking this node again in a moment.
fn knows_what_it_is(who: &Who) -> bool {
    who.is_waiting || who.cluster.is_some() || who.reached.log.index != 0
}

/// Why the cluster with the number `own` does not let in a node that says this of itself, if it doesn't.
fn objection(who: &Who, own: u64, is_member: bool, map: &SlotMap) -> Option<String> {
    let node = node_id_from_announce(&who.id);
    let namesake = map.find_node(|id| id != who.id && node_id_from_announce(id) == node);
    if let Some(other) = namesake {
        return Some(format!(
            "its id {} begins with the same 16 digits as that of the node {}, and the nodes tell each other apart by these",
            who.id, other.id
        ));
    }
    match who.cluster {
        Some(its) if its != own => Some(format!(
            "it belongs to the cluster {its:016x}, and this one is {own:016x} \
             (docs/RUNBOOK.md, \"A node of another cluster\")"
        )),
        // This node knows its cluster, so somebody else has answered.
        None if *who.id == *map.me().id => Some("it has the same id as this node".to_owned()),
        // Of the members, one or the other may only just have started. They do not wait to be let in either.
        None if !who.is_waiting && !is_member => Some(
            "it does not wait to be let in: it has a cluster already, or begins one of its own \
             (docs/RUNBOOK.md, \"A node of another cluster\")"
                .to_owned(),
        ),
        _ => None,
    }
}

/// Changes the members of the cluster, and returns the index of the entry after which it is so. There is only one change at a
/// time, so this may have to wait for the end of another one.
async fn change_members(
    ctx: &ServerContext,
    raft: &RaftHandle,
    change: MembershipChange,
) -> Result<u64, ErrorReply> {
    let work = async {
        loop {
            match raft.propose(change).await {
                ProposeOutcome::TooEarly(wait) => sleep(wait).await,
                outcome => return index_of(ctx, outcome),
            }
        }
    };
    let done = timeout(PATIENCE, work).await;
    done.unwrap_or_else(|_| Err(not_agreed()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::context_of;
    use ironcache_cluster::NodeEntry;
    use ironcache_config::Config;
    use ironcache_raft::{EntryPayload, Reached};
    use std::collections::BTreeMap;
    use std::sync::{Arc, mpsc};
    use tokio::net::TcpListener;

    fn run(test: impl Future<Output = ()>) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.enable_all().build().unwrap().block_on(test);
    }

    #[test]
    fn a_node_that_gives_no_answer_is_asked_again() {
        run(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let place = PeerEndpoint::new("127.0.0.1", listener.local_addr().unwrap().port());
            let ctx = context_of(Config::default());
            let hangs_up = async {
                for _ in 0..3 {
                    drop(listener.accept().await.unwrap());
                }
            };
            tokio::select! {
                () = hangs_up => {}
                answer = ask(&ctx, &place) => panic!("{answer:?}"),
            }
        });
    }

    #[test]
    fn a_node_is_let_in_right_after_it_was_forgotten() {
        let [me, id] = ["0", "a"].map(|digit| digit.repeat(40));
        let entry = NodeEntry {
            id: id.as_str().into(),
            host: "10.0.0.1".into(),
            port: 2,
        };
        let map = Arc::new(SlotMap::empty_self(&me, "", 1));
        map.meet(entry.clone());
        let mut ctx = context_of(Config::default());
        ctx.cluster = Some(Arc::clone(&map));

        // The node that was told to forget it leads the others. This one hears of that with the answer to its own proposal.
        let (tell, proposals) = mpsc::channel();
        let mut count = 0;
        let raft = RaftHandle::with_a_log(NodeId(1), Arc::clone(&map), move |log, what| {
            count += 1;
            match count {
                1 => return ProposeOutcome::TooEarly(Duration::from_millis(1)),
                2 => map.forget(&entry.id).unwrap(),
                _ => {}
            }
            tell.send(what.clone()).unwrap();
            log.append(what)
        });
        run(async { let_in(&ctx, &raft, &id, "10.0.0.1", 2).await.unwrap() });
        let lets_in = EntryPayload::from(MembershipChange::AddLearner(node_id_from_announce(&id)));
        let host = "10.0.0.1".to_owned();
        let is_there = ConfigCmd::AddNode { id, host, port: 2 }.into();
        let expected = [lets_in.clone(), is_there, lets_in];
        assert_eq!(proposals.try_iter().collect::<Vec<_>>(), expected);
    }

    /// What somebody proposes who lets the node "aaaa…" in at this address, and whether it is there in the end. It was at
    /// 10.0.0.1:2 before. `in_between` happens after the first proposal, before the others hear of that.
    fn moves(
        host: &str,
        port: u16,
        in_between: impl Fn(&SlotMap, &str) + Send + 'static,
    ) -> (Vec<EntryPayload>, bool) {
        let [me, id] = ["0", "a"].map(|digit| digit.repeat(40));
        let map = Arc::new(SlotMap::empty_self(&me, "", 1));
        map.meet(NodeEntry {
            id: id.as_str().into(),
            host: "10.0.0.1".into(),
            port: 2,
        });
        let mut ctx = context_of(Config::default());
        ctx.cluster = Some(Arc::clone(&map));
        let (tell, proposals) = mpsc::channel();
        let (its, node) = (id.clone(), Arc::clone(&map));
        let mut is_first = true;
        let raft = RaftHandle::with_a_log(NodeId(1), Arc::clone(&map), move |log, what| {
            tell.send(what.clone()).unwrap();
            if std::mem::take(&mut is_first) {
                in_between(&node, &its);
            }
            log.append(what)
        });
        run(async { let_in(&ctx, &raft, &id, host, port).await.unwrap() });
        let is_there = map.address_of(&id) == Some((host.to_owned(), port));
        (proposals.try_iter().collect(), is_there)
    }

    #[test]
    fn the_cluster_hears_that_a_node_has_another_address() {
        let id = "a".repeat(40);
        let lets_in = EntryPayload::from(MembershipChange::AddLearner(node_id_from_announce(&id)));
        for (host, port) in [("10.0.0.7", 2), ("10.0.0.1", 7)] {
            let (id, its_host) = (id.clone(), host.to_owned());
            let is_there = ConfigCmd::SetAddress {
                id: id.clone(),
                host: its_host.clone(),
                port,
            };
            let expected = vec![is_there.clone().into(), lets_in.clone()];
            assert_eq!(moves(host, port, |_, _| {}), (expected, true));

            // Somebody else has told the cluster to forget it.
            let forget = |map: &SlotMap, id: &str| map.forget(id).unwrap();
            let is_new = ConfigCmd::AddNode {
                id,
                host: its_host,
                port,
            };
            let expected = [
                is_there.into(),
                lets_in.clone(),
                is_new.into(),
                lets_in.clone(),
            ];
            assert_eq!(moves(host, port, forget), (expected.to_vec(), true));
        }
        // It is where it was.
        assert_eq!(moves("10.0.0.1", 2, |_, _| {}), (vec![lets_in], true));
    }

    /// The others have it from this node when it was one of version 0.1.0.
    #[test]
    fn a_node_that_nobody_finds_says_where_it_is() {
        let me = "0".repeat(40);
        let entry = |id: &str, host: &str| NodeEntry {
            id: id.into(),
            host: host.into(),
            port: 7000,
        };
        // Returns what it proposes, and where the others look for it in the end.
        let says = |known_at: Option<&str>, is_known_twice: bool| {
            let map = Arc::new(SlotMap::empty_self(&me, "node-1.example", 7000));
            if let Some(host) = known_at {
                map.meet(entry(&me, host));
                if is_known_twice {
                    map.meet(entry(&ironcache_cluster::made_up_id(host, 7000), host));
                }
            }
            let (tell, proposals) = mpsc::channel();
            let mut has_leader = false;
            let raft = RaftHandle::with_a_log(NodeId(1), Arc::clone(&map), move |log, what| {
                tell.send(what.clone()).unwrap();
                if std::mem::replace(&mut has_leader, true) {
                    log.append(what)
                } else {
                    ProposeOutcome::NotLeader
                }
            });
            let mut ctx = context_of(Config::default());
            ctx.cluster = Some(Arc::clone(&map));
            ctx.raft = Some(raft);
            run(say_where_this_node_is(ctx));
            let is_at = map.address_of(&me).map(|(host, _)| host);
            (proposals.try_iter().collect::<Vec<_>>(), is_at)
        };
        let (id, host) = (me.clone(), "node-1.example".to_owned());
        let is_here = EntryPayload::from(ConfigCmd::SetAddress {
            id,
            host: host.clone(),
            port: 7000,
        });
        // It tries again until somebody leads the cluster.
        let twice = vec![is_here.clone(), is_here];
        assert_eq!(says(Some("0.0.0.0"), false), (twice.clone(), Some(host)));
        // That can't be changed, so it does not go on for ever.
        assert_eq!(says(Some("0.0.0.0"), true), (twice, Some("0.0.0.0".into())));
        // Wherever they know it otherwise, that may be right for them.
        for known_at in ["10.0.0.1", "127.0.0.1", "another.example"] {
            let unchanged = Some(known_at.to_owned());
            assert_eq!(says(Some(known_at), false), (Vec::new(), unchanged));
        }
        assert_eq!(says(None, false), (Vec::new(), None));
    }

    /// Everybody would look for the node on their own machine.
    #[test]
    fn a_node_that_all_can_reach_does_not_get_an_address_that_is_always_here() {
        let here = [
            "127.0.0.1",
            "127.1.2.3",
            "::1",
            "localhost",
            "0.0.0.0",
            "::",
        ];
        let there = ["10.0.0.1", "node-1.example", "fd00::7", "128.0.0.1"];
        for host in here {
            assert!(there.iter().all(|known| is_worse(host, known)), "{host}");
            // It is no worse than it was.
            assert!(here.iter().all(|known| !is_worse(host, known)), "{host}");
            assert!(!is_worse(host, ""), "{host}");
        }
        for host in there {
            let mut known = here.iter().chain(&there).chain(&[""]);
            assert!(known.all(|known| !is_worse(host, known)), "{host}");
        }
    }

    /// Whether a node can go is certain when the nodes apply that. What the one that is asked knows may be a moment old.
    #[test]
    fn a_node_only_goes_if_it_has_no_slots_by_then() {
        #[derive(Clone, Copy, PartialEq)]
        enum Before {
            Nothing,
            GetsSlots,
            IsForgotten,
        }
        let [me, other] = ["0", "a"].map(|digit| digit.repeat(40));
        let goes = |id: &str, before: Before| {
            let id = id.to_owned();
            let map = Arc::new(SlotMap::empty_self(&me, "", 1));
            map.meet(NodeEntry {
                id: other.as_str().into(),
                host: "10.0.0.1".into(),
                port: 2,
            });
            let mut ctx = context_of(Config::default());
            ctx.cluster = Some(Arc::clone(&map));
            let voters = [&me, &other].map(|id| node_id_from_announce(id));
            let (tell, proposals) = mpsc::channel();
            let (its, node) = (id.clone(), Arc::clone(&map));
            let raft = RaftHandle::with_a_log(voters[0], map, move |log, what| {
                let is_first =
                    tell.send(what.clone()).is_ok() && matches!(what, EntryPayload::Config(_));
                match before {
                    Before::GetsSlots if is_first => node.give_slots(&[5], &its).unwrap(),
                    Before::IsForgotten if is_first => node.forget(&its).unwrap(),
                    _ => {}
                }
                log.append(what)
            });
            let raft = raft.with_voters(voters.into());
            let mut done = Ok(());
            run(async { done = forget(&ctx, &raft, id.as_bytes()).await });
            let its_vote = MembershipChange::RemoveVoter(node_id_from_announce(&id)).into();
            let has_lost_its_vote = proposals.try_iter().any(|what| what == its_vote);
            (done.map_err(|why| why.line()), has_lost_its_vote)
        };
        let gone = (Ok(()), true);
        for id in [&me, &other] {
            assert_eq!(goes(id, Before::Nothing), gone);
            let why = format!("-ERR Can't forget node {id} while it still serves slots");
            assert_eq!(goes(id, Before::GetsSlots), (Err(why), false));
        }
        assert_eq!(goes(&other, Before::IsForgotten), gone);
    }

    #[test]
    fn a_cluster_only_lets_in_a_node_that_is_free() {
        let [me, a, b] = ["0", "a", "b"].map(|digit| digit.repeat(40));
        let map = SlotMap::empty_self(&me, "", 1);
        map.meet(NodeEntry {
            id: a.as_str().into(),
            host: "".into(),
            port: 2,
        });
        let says = |id: &String, cluster, is_waiting| Who {
            id: id.clone(),
            cluster,
            is_waiting,
            life: 0,
            reached: Reached::default(),
            is_whole: false,
            members: BTreeMap::new(),
            heard_from: None,
        };
        let lets_in = |who: &Who, is_member| objection(who, 7, is_member, &map).is_none();
        for id in [&a, &b] {
            for is_member in [false, true] {
                // It waits, or it was here before.
                assert!(lets_in(&says(id, None, true), is_member));
                assert!(lets_in(&says(id, Some(7), false), is_member));
                // It belongs to another cluster.
                assert!(!lets_in(&says(id, Some(8), false), is_member));
            }
            // Those that begin a cluster do not wait for one.
            assert!(!lets_in(&says(id, None, false), false));
            assert!(lets_in(&says(id, None, false), true));
        }
        // To the others, it would be the node that they know already.
        let like_a = a[..16].to_owned() + &b[16..];
        let why = objection(&says(&like_a, None, true), 7, true, &map).unwrap();
        assert!(why.contains(&a), "{why}");

        // This node, and another one with its id.
        assert!(lets_in(&says(&me, Some(7), false), true));
        for is_waiting in [false, true] {
            assert!(!lets_in(&says(&me, None, is_waiting), true));
        }
    }
}

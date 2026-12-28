// SPDX-License-Identifier: MIT OR Apache-2.0
//! Nodes that move, in raft mode.
//!
//! The nodes have agreed on where each of them is. Clients are sent there, and replicas look for their primary there. But a
//! node can come back somewhere else: its machine has got another address, or somebody has given it another port. Then this is
//! in its own configuration, and it says so with every message to the others
//! ([`RaftHandle::addresses`](ironcache_server::RaftHandle::addresses)).
//!
//! So every node compares that with what all have agreed on, for those from which it hears. The leader hears from all others,
//! and they from the leader. If the two are not the same, it looks for the node at both addresses:
//!
//! - If the node is where all look for it, nothing changes. Somebody may have given it this address for its clients
//!   (`CLUSTER MEET`), and there is a router in between.
//! - If not, but it is where it says itself, then all look for it there from now on. So what a node says counts in the end, and
//!   nobody has to tell the cluster that it has moved.
//! - If it is at neither of them, nobody can do anything about that here, and the log says so.
//!
//! An address that only means the own machine never replaces one that is good for all ([`is_worse`]).

use super::serve_cluster_cmd::{decide, slot_map};
use super::serve_members::ask;
use crate::raft_boot::{is_always_here, node_id_from_announce};
use ironcache_clusterbus::{PeerEndpoint, bus_port};
use ironcache_env::{Clock, Monotonic};
use ironcache_raft::{ConfigCmd, NodeId};
use ironcache_raft_net::Address;
use ironcache_server::View;
use ironcache_server::dispatch::ServerContext;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

/// How often a node compares what the others say with what all have agreed on.
const LOOK: Duration = Duration::from_secs(1);

/// So long it looks for a node at an address, if there is no answer.
const PATIENCE: Duration = Duration::from_secs(2);

/// If that has not changed anything, it looks there again after this time.
const AGAIN: Duration = Duration::from_secs(10);

/// So long it waits for somebody to lead the cluster once it has found the node. All together, it takes less time than
/// [`AGAIN`].
const LEADER: Duration = Duration::from_secs(5);

/// The pause before it tries again to tell the cluster where a node is.
const PAUSE: Duration = Duration::from_millis(200);

/// Whether a node at `known` can't be found at `host` by all that find it there now.
pub(super) fn is_worse(host: &str, known: &str) -> bool {
    is_always_here(host) && !known.is_empty() && !is_always_here(known)
}

/// Two addresses of one node.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Moved {
    /// Where all look for it.
    known: Address,
    /// Where it says that it is.
    says: Address,
}

/// What this node has looked for, and when it has begun with that.
#[derive(Debug, Default)]
struct Looked(BTreeMap<NodeId, (Moved, Monotonic)>);

impl Looked {
    /// Whether it is time to look for `node`. If so, this says whether it has not looked for it at these addresses yet.
    fn is_time(&mut self, node: NodeId, moved: &Moved, now: Monotonic) -> Option<bool> {
        let last = self.0.get(&node).filter(|(before, _)| before == moved);
        if last.is_some_and(|(_, at)| now.saturating_duration_since(*at) < AGAIN) {
            return None;
        }
        let is_new = last.is_none();
        self.0.insert(node, (moved.clone(), now));
        Some(is_new)
    }

    /// It is where it should be.
    fn is_there(&mut self, node: NodeId) {
        self.0.remove(&node);
    }
}

/// See to it that all find those that have moved. One shard does this for the node.
pub(crate) async fn look_after_addresses(ctx: ServerContext) {
    let (Ok(map), Some(raft)) = (slot_map(&ctx), &ctx.raft) else {
        return;
    };
    let env = super::shard_env();
    let mut looked = Looked::default();
    // All of them may have moved at once, so none waits for the others.
    let mut looks = JoinSet::new();
    loop {
        sleep(LOOK).await;
        while looks.try_join_next().is_some() {}
        for (node, says) in raft.addresses().await {
            let entry = map.find_node(|id| node_id_from_announce(id) == node);
            // Before this node knows what the others have agreed on, it does not know them.
            let known = entry.and_then(|entry| Some((map.address_of(&entry.id)?, entry.id)));
            let Some((known, id)) = known else { continue };
            if known == says || is_worse(&says.0, &known.0) {
                looked.is_there(node);
                continue;
            }
            let (moved, now) = (Moved { known, says }, env.borrow().now());
            if let Some(is_new) = looked.is_time(node, &moved, now) {
                let ctx = ctx.clone();
                looks.spawn_local(async move { look_for(&ctx, &id, moved, is_new).await });
            }
        }
    }
}

/// Look for the node `id` at both addresses, and see to it that all look for it where it is. `is_new`: the log does not say yet
/// what is wrong, if that is not possible.
async fn look_for(ctx: &ServerContext, id: &str, Moved { known, says }: Moved, is_new: bool) {
    let (Ok(map), Some(raft)) = (slot_map(ctx), &ctx.raft) else {
        return;
    };
    let is_at = async |(host, port): &Address| {
        let place = PeerEndpoint::new(host.clone(), bus_port(*port));
        let who = ask(ctx, &place, PATIENCE).await;
        who.is_ok_and(|who| who.id == id)
    };
    // It may be there for this node, but not for those on other machines.
    if !is_worse(&known.0, &says.0) && is_at(&known).await {
        return;
    }
    let [known_at, says_at] = [&known, &says].map(|(host, port)| format!("{host}:{port}"));
    if !is_at(&says).await {
        if is_new {
            tracing::warn!(
                node = id,
                known_at,
                says_at,
                "ironcache: a node is not at the address that the cluster knows, and at the one that is in its own \
                 configuration, it does not answer either"
            );
        }
        return;
    }
    let (host, port) = says;
    let change = async {
        // Somebody else may be quicker.
        while map.address_of(id).as_ref() == Some(&known) {
            let (id, host) = (id.to_owned(), host.clone());
            match decide(ctx, raft, ConfigCmd::SetAddress { id, host, port }).await {
                Ok(outcome) => return Some(outcome),
                // Nobody leads the cluster at the moment.
                Err(_) => sleep(PAUSE).await,
            }
        }
        None
    };
    match timeout(LEADER, change).await {
        Ok(Some(Ok(()))) => tracing::info!(
            node = id,
            was_at = known_at,
            is_at = says_at,
            "ironcache: a node has another address now, and the whole cluster knows it"
        ),
        Ok(Some(Err(why))) if is_new => tracing::warn!(
            node = id,
            known_at,
            says_at,
            "ironcache: a node has another address now, but that can't be changed in the cluster: {why}"
        ),
        _ => {}
    }
}

/// If the others look for this node where nobody can find it ([`SlotMap::me_if_nobody_finds_it`]), it tells them where it is.
///
/// They do not have to have the same idea of that: up to version 0.1.0, each node had its own one. So nobody else may notice it.
///
/// [`SlotMap::me_if_nobody_finds_it`]: ironcache_cluster::SlotMap::me_if_nobody_finds_it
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

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::test_log::begin_log;
    use crate::test_shard::until;
    use crate::test_support::context_of;
    use ironcache_cluster::{NodeEntry, SlotMap};
    use ironcache_config::Config;
    use ironcache_env::SystemEnv;
    use ironcache_raft::{EntryPayload, MemStorage, RaftConfig, RaftNode};
    use ironcache_raft_net::{RaftClusterBusNode, run_listener};
    use ironcache_runtime::TokioRuntime;
    use ironcache_runtime::test_ports::port_for_node;
    use ironcache_server::{ProposeOutcome, RaftHandle};
    use std::collections::BTreeSet;
    use std::sync::{Arc, mpsc};
    use tokio::net::TcpListener;

    pub(crate) fn run(test: impl Future<Output = ()>) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        tokio::task::LocalSet::new().block_on(&runtime, test);
    }

    /// Somebody with this id is there, or nobody if there is none. Returns the address.
    pub(crate) fn somebody(id: Option<&str>) -> Address {
        let address = ("127.0.0.1".to_owned(), port_for_node());
        if let Some(id) = id {
            let place = ("127.0.0.1", bus_port(address.1));
            let listener = std::net::TcpListener::bind(place).unwrap();
            listener.set_nonblocking(true).unwrap();
            let listener = TcpListener::from_std(listener).unwrap();
            let (storage, config) = (MemStorage::new(), RaftConfig::default());
            let node = node_id_from_announce(id);
            let raft = RaftNode::new(node, BTreeSet::new(), storage, config);
            let (env, runtime) = (SystemEnv::new(), TokioRuntime::new());
            let (mut node, handle) = RaftClusterBusNode::new(raft, env, runtime, BTreeMap::new());
            node.set_name(id.to_owned());
            tokio::task::spawn_local(run_listener(runtime, listener, handle));
            tokio::task::spawn_local(node.run());
        }
        address
    }

    /// The context of a node that knows the node `id` at `known`, and what it proposes.
    pub(crate) fn knows(
        id: &str,
        known: &Address,
    ) -> (ServerContext, mpsc::Receiver<EntryPayload>) {
        let map = Arc::new(SlotMap::empty_self(&"0".repeat(40), "", 1));
        map.meet(NodeEntry {
            id: id.into(),
            host: known.0.as_str().into(),
            port: known.1,
        });
        let (tell, proposals) = mpsc::channel();
        let raft = RaftHandle::with_a_log(NodeId(1), Arc::clone(&map), move |log, what| {
            tell.send(what.clone()).unwrap();
            log.append(what)
        });
        let mut ctx = context_of(Config::default());
        (ctx.cluster, ctx.raft) = (Some(map), Some(raft));
        (ctx, proposals)
    }

    #[test]
    fn a_node_that_has_moved_is_where_it_says_unless_it_is_not() {
        const ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let is_it = Some(ID);
        let is_another = Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
        // Who is where all look for it, who is where it says that it is, and whether the others hear of that.
        let cases = [
            (None, is_it, true),
            (is_another, is_it, true),
            (is_it, is_it, false),
            (is_it, None, false),
            (None, None, false),
            (None, is_another, false),
            (is_another, is_another, false),
        ];
        run(async {
            let mut looks = JoinSet::new();
            for (known, says, is_told) in cases {
                looks.spawn_local(async move {
                    let [known, says] = [known, says].map(somebody);
                    let (ctx, proposals) = knows(ID, &known);
                    let expected = if is_told { &says } else { &known }.clone();
                    look_for(&ctx, ID, Moved { known, says }, true).await;
                    let map = ctx.cluster.as_ref().unwrap();
                    assert_eq!(map.address_of(ID), Some(expected));
                    assert_eq!(proposals.try_iter().count(), usize::from(is_told));
                });
            }
            // Somebody tells the cluster another address in the meantime.
            looks.spawn_local(async move {
                let [known, says] = [None, is_it].map(somebody);
                let (ctx, proposals) = knows(ID, &known);
                let map = Arc::clone(ctx.cluster.as_ref().unwrap());
                let given = ("a-router.example".to_owned(), 7000);
                let somebody_else = async {
                    sleep(PATIENCE / 2).await;
                    map.set_address(ID, &given.0, given.1).unwrap();
                };
                let look = look_for(&ctx, ID, Moved { known, says }, true);
                tokio::join!(look, somebody_else);
                assert_eq!(map.address_of(ID), Some(given));
                assert_eq!(proposals.try_iter().count(), 0);
            });
            while let Some(look) = looks.join_next().await {
                look.unwrap();
            }
        });
    }

    #[test]
    fn the_log_says_once_that_nobody_finds_a_node() {
        let id = "a".repeat(40);
        run(async {
            // The second one is found where all look for it, but only on this machine.
            let there = ("node.invalid".to_owned(), 7000);
            let nobody = (somebody(None), somebody(None));
            for (known, says) in [nobody, (somebody(Some(&id)), there)] {
                let (ctx, _proposals) = knows(&id, &known);
                let says_at = format!("says_at=\"{}:{}\"", says.0, says.1);
                let moved = Moved { known, says };
                for is_new in [true, false] {
                    let (_guard, log) = begin_log();
                    look_for(&ctx, &id, moved.clone(), is_new).await;
                    assert_eq!(log.text().contains(&says_at), is_new, "{}", log.text());
                }
            }
        });
    }

    #[test]
    fn a_node_does_not_look_for_the_same_all_the_time() {
        let at = |millis| Monotonic::from_since_origin(Duration::from_millis(millis));
        let moved = |known: &str, says: &str| {
            let [known, says] = [known, says].map(|host| (host.to_owned(), 7000));
            Moved { known, says }
        };
        let (one, two) = (NodeId(1), NodeId(2));
        let mut looked = Looked::default();
        for (node, moved, millis, expected) in [
            (one, moved("a", "b"), 0, Some(true)),
            (two, moved("a", "b"), 0, Some(true)),
            (one, moved("a", "b"), 9_999, None),
            (one, moved("a", "b"), 10_000, Some(false)),
            (one, moved("a", "b"), 19_999, None),
            // It has moved again, or somebody has told the cluster another address.
            (one, moved("a", "c"), 19_999, Some(true)),
            (one, moved("b", "c"), 19_999, Some(true)),
            (one, moved("b", "c"), 20_000, None),
            (two, moved("a", "b"), 20_000, Some(false)),
        ] {
            let is_time = looked.is_time(node, &moved, at(millis));
            assert_eq!(is_time, expected, "{node:?}, {moved:?} at {millis}");
        }
        // The first one has been where it should be in the meantime.
        looked.is_there(one);
        for (node, moved, expected) in [
            (one, moved("b", "c"), Some(true)),
            (two, moved("a", "b"), None),
        ] {
            assert_eq!(looked.is_time(node, &moved, at(20_001)), expected);
        }
    }

    #[test]
    fn a_node_looks_for_all_that_have_moved() {
        run(async {
            let id = |digit: char| String::from(digit).repeat(40);
            let node = |digit| node_id_from_announce(&id(digit));
            // Somebody else is where the first one was, and nobody is any more where the others were.
            let moved = ['a', 'b', 'c', 'd', 'e', 'f'];
            let before = moved.map(|digit| somebody((digit == 'a').then_some(&*id('9'))));
            let now = moved.map(|digit| somebody(Some(&id(digit))));
            // One is where it was, but does not answer. Another one says an address that only its own machine can use.
            let same = somebody(None);
            let there = ("node.invalid".to_owned(), 7000);
            let (ctx, _) = knows(&id('7'), &same);
            let known = moved.into_iter().zip(&before).chain([('8', &there)]);
            for (digit, (host, port)) in known {
                ctx.cluster.as_ref().unwrap().meet(NodeEntry {
                    id: id(digit).into(),
                    host: host.as_str().into(),
                    port: *port,
                });
            }
            let mut then: Vec<_> = moved.map(node).into_iter().zip(now.clone()).collect();
            then.push((node('7'), same));
            then.push((node('8'), somebody(Some(&id('8')))));
            then.push((NodeId(5), ("a stranger".to_owned(), 1)));
            // One has been somewhere else in between.
            let mut says = then.clone();
            says[1].1 = somebody(None);
            let mut asked = 0;
            let says = move || {
                asked += 1;
                if asked == 1 { &says } else { &then }.clone()
            };

            // Nobody leads the cluster when the first one is found.
            let (tell, proposals) = mpsc::channel();
            let mut has_leader = false;
            let map = Arc::clone(ctx.cluster.as_ref().unwrap());
            let raft = RaftHandle::with_a_log(NodeId(1), Arc::clone(&map), move |log, what| {
                tell.send(what.clone()).unwrap();
                if std::mem::replace(&mut has_leader, true) {
                    log.append(what)
                } else {
                    ProposeOutcome::NotLeader
                }
            });
            let raft = Some(raft.that_hears(says));
            let ctx = ServerContext { raft, ..ctx };
            let work = tokio::task::spawn_local(look_after_addresses(ctx));
            // If it looked for one after the other, or did not wait for a leader, that would take longer.
            let at = |digit| map.address_of(&id(digit)).unwrap();
            let all_know_it = timeout(4 * PATIENCE, until(|| moved.map(at) == now)).await;
            assert!(all_know_it.is_ok(), "{:?} is not {now:?}", moved.map(at));
            work.abort();
            // It has not proposed anything else.
            let all = moved.into_iter().zip(now.clone());
            let all = all.chain([('a', now[0].clone())]);
            let expected = all.map(|(digit, (host, port))| {
                let id = id(digit);
                EntryPayload::from(ConfigCmd::SetAddress { id, host, port })
            });
            let mut proposed: Vec<_> = proposals.try_iter().collect();
            for command in expected {
                let place = proposed.iter().position(|other| *other == command);
                proposed.remove(place.unwrap_or_else(|| panic!("{command:?}: {proposed:?}")));
            }
            assert_eq!(proposed, []);
        });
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
}

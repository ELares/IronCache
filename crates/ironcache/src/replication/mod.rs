// SPDX-License-Identifier: MIT OR Apache-2.0
//! Copies of the data of one node on another one (docs/design/REPLICATION.md).
//!
//! In a cluster with Raft a node can be a replica of another one, its primary (`CLUSTER REPLICATE`), and slots
//! can move from one node to another. In both cases, each shard of the node that wants the data connects to those
//! shards of the other node that have it ([`ironcache_repl::pairing`]). What they say to each other is in
//! [`ironcache_repl::wire`].
//!
//! - [`listener`] takes these connections, and gives each of them to the shard that it is for.
//! - [`source`] is what this shard does then: it sends everything, and after that what has changed, again and again.
//! - [`target`] is the other end. It applies what comes, so that its shard has what the source had at one moment.
//! - [`history`] is why the replicas of a primary that is gone can go on with the next one, and do not begin from scratch. A
//!   node that was started again can go on with what it had saved ([`what_a_shard_has`]).
//! - [`control`] finds out what this node has to copy, and from which one. That is what the slot map says, and so
//!   what the nodes have agreed on. It also notices that a primary is gone.
//! - [`import`] does the same for slots that are about to move to this node.
//! - [`leftovers`] removes the keys of slots that another node has.
//! - [`export`] is about slots of this node that are about to move to another one. It makes the switch when that one has
//!   everything.
//! - [`comeback`] is about a primary that was started again. It asks its replicas for newer data before it serves.
//! - [`asking`] is how nodes find out what others have of a primary.
//! - [`contact`] is about a primary that is cut off from the rest of the cluster. It gives up, so that one of its
//!   replicas can take its place.
//! - [`copies`] is about clients that keep copies of keys which another node gets.
//! - [`hand_over`] is what the two do if a replica takes the place of its primary because somebody wants that.
//! - [`leave`] is about a primary that is about to stop. It gives its place to a replica first.
//! - [`messages`] is about something else that the nodes tell each other: what clients publish.
//! - [`serving`] says what clients can do on a replica, and whether it has everything.

mod asking;
mod comeback;
mod contact;
mod control;
mod copies;
mod export;
mod hand_over;
mod history;
mod import;
mod leave;
mod leftovers;
pub mod listener;
#[cfg(test)]
mod made_up;
pub(crate) mod messages;
mod serving;
pub(crate) mod source;
mod target;

pub(crate) use hand_over::{AGREEMENT, take_over};
pub(crate) use leave::give_place_away;
pub use leave::leave_for_good;
pub(crate) use serving::{
    check, check_slots, copies_begun, is_current, is_incomplete, is_uncertain, may_read,
    point_of_a_save, what_it_has,
};

use std::cell::RefCell;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use ironcache_cluster::{NodeEntry, SlotMap};
use ironcache_clusterbus::{BusError, ClusterSecurity, PeerEndpoint};
use ironcache_config::Config;
use ironcache_env::{Clock as _, SystemEnv};
use ironcache_protocol::CLUSTER_SLOTS;
use ironcache_repl::status::Replication;
use ironcache_repl::wire::{Has, LONGEST_BLOCK, Past, Preamble};
use ironcache_runtime::tokio_rt::bind_exclusive_std;
use ironcache_runtime::{Runtime as _, SecureStream, TokioRuntime};
use ironcache_server::dispatch::ServerContext;
use ironcache_storage::{ScanCursor, UnixMillis};
use tokio::io::{AsyncReadExt, AsyncWriteExt as _};
use tokio::time::{sleep, timeout};

use crate::coordinator::{self, Inbox, this_shards_store};
use crate::locks::{self, Access, Held, LockSet};
use crate::persist::PersistState;
use crate::serve::ShardStoreImpl;
use crate::share::Share;

/// Each side says something at least once in this time, so that the other one knows that it is still there.
const SIGN_OF_LIFE: Duration = Duration::from_secs(1);

/// How long the other side may take for each answer while a connection begins.
const PATIENCE: Duration = Duration::from_secs(10);

/// About so many bytes of messages are made or applied at once. Then the clients of the shard get their turn. If that takes
/// long, it may be more the next time ([`Share`]).
const STEP: usize = 256 * 1024;

/// The same in time.
const TURN: Duration = Duration::from_millis(1);

/// How often a shard looks at the slot map.
const LOOK: Duration = Duration::from_millis(100);

/// No node has more shards than this.
const MOST_SHARDS: u32 = ScanCursor::MAX_SHARDS as u32;

/// What a node needs to exchange data with others. It is there before the shards start.
pub struct Setup {
    /// Where the others connect. The first shard takes it.
    listener: Mutex<Option<std::net::TcpListener>>,
    /// How the nodes of this cluster protect their connections, if they do.
    security: Option<ClusterSecurity>,
    /// What the nodes have agreed on, also before this node may act on it
    /// ([`ironcache_raft_net::ConfigSm::held_back`]).
    applied: Arc<SlotMap>,
}

impl Setup {
    /// Listen for other nodes. In `applied` this node finds what they have agreed on, at once.
    ///
    /// # Errors
    ///
    /// The port is in use, or something is wrong with the files for `cluster_tls`. A server that ran without this
    /// would look as if everything was fine, but nobody could have a copy of its data.
    pub fn new(config: &Config, applied: Arc<SlotMap>) -> anyhow::Result<Self> {
        if config.repl_backlog_disk_bytes > 0 {
            tracing::warn!(
                "`repl_backlog_disk_bytes` has no effect any more: replicas need no such file"
            );
        }
        let security = crate::raft_boot::build_cluster_security(config)?;
        let address = SocketAddr::new(config.bind, listener::port_for(config.port));
        let listener = bind_exclusive_std(address)
            .map_err(|e| anyhow::anyhow!("the port for the replicas of this node: {e}"))?;
        Ok(Setup {
            listener: Mutex::new(Some(listener)),
            security,
            applied,
        })
    }
}

/// A shard of this node, as other nodes know it.
#[derive(Clone, Copy)]
struct Own {
    /// That of this node.
    run: u64,
    index: u32,
}

impl Own {
    /// What the shard has, or had, after so many changes. Whoever has a copy of it has the same up to one of them.
    fn at(self, changes: u64) -> Past {
        Past::new(self.run, vec![(self.index, changes)])
    }

    /// What it has now. This is its `store`.
    fn now(self, store: &ShardStoreImpl) -> Past {
        self.at(store.changes().load(Ordering::Relaxed))
    }
}

/// What the shard with this `index` has, the one that runs this and has this `store`: exactly what some shards of a node had at
/// these changes. If other nodes have copies of this one, that is this node itself. `None`: nobody knows what it is, or nobody
/// has a copy of the same.
///
/// A snapshot says that. So the shard can go on with it when the node is started again ([`has_loaded`]).
pub(crate) fn what_a_shard_has(
    ctx: &ServerContext,
    index: usize,
    store: &ShardStoreImpl,
) -> Option<Past> {
    if source::has_copies() {
        let run = ctx.replication.as_ref()?.run();
        let index = index as u32;
        return Some(Own { run, index }.now(store));
    }
    history::with(|history| history.has_exactly(store))
}

/// This shard has loaded its data into its `store`, and this is what it has.
pub(crate) fn has_loaded(ctx: &ServerContext, store: &mut ShardStoreImpl, past: &Past) {
    if let Some(replication) = &ctx.replication {
        history::with(|history| history.complete(store, replication.now(), past));
    }
}

/// A shard of this node that may have to copy something from another one.
struct Shard {
    ctx: ServerContext,
    inbox: Inbox,
    index: u32,
    persist: Option<Arc<PersistState>>,
    map: Arc<SlotMap>,
    replication: Arc<Replication>,
    security: Option<ClusterSecurity>,
}

impl Shard {
    /// How many shards this node has.
    fn count(&self) -> u32 {
        self.inbox.len() as u32
    }

    fn store(&self) -> Rc<RefCell<ShardStoreImpl>> {
        this_shards_store(&self.ctx)
    }

    fn own(&self) -> Own {
        Own {
            run: self.replication.run(),
            index: self.index,
        }
    }

    /// Something has changed here under the lock `turn`. Tell those who have to know.
    fn follow_up(&self, turn: &Held) {
        coordinator::follow_up(&self.ctx, &self.inbox, self.index as usize, Some(turn));
    }

    /// The slots of this shard, in order.
    fn slots(&self) -> impl Iterator<Item = u16> {
        let slots = self.index..u32::from(CLUSTER_SLOTS);
        slots.step_by(self.count() as usize).map(|slot| slot as u16)
    }

    /// Remove all keys that `goes` is true for, and say how many those were. Clients get their turn in between, and `rest`
    /// times as long as each step has taken. (With 0, this gets its [`Share`] of the time.) So `is_right` has to say before
    /// every step whether that is still right. If not, the answer is `None`.
    async fn remove_keys(
        &self,
        is_right: impl Fn() -> bool,
        goes: impl Fn(&[u8]) -> bool,
        rest: u32,
    ) -> Option<u64> {
        let (store, share) = (self.store(), Share::new());
        let mut removed = 0;
        for db in 0..self.ctx.databases {
            let mut cursor = ScanCursor::START;
            loop {
                let turn = locks::take(LockSet::whole(Access::Write)).await;
                if !is_right() {
                    return None;
                }
                let began = self.replication.now();
                let (mut took, mut gone) = (Duration::ZERO, 0);
                while took < TURN || share.goes_on(0) {
                    let (next, its) = store.borrow_mut().remove_some(db, cursor, 256, &goes);
                    (cursor, gone) = (next, gone + its);
                    took = self.replication.now().saturating_duration_since(began);
                    if cursor == ScanCursor::START {
                        break;
                    }
                }
                self.follow_up(&turn);
                drop(turn);
                removed += gone;
                if let Some(persist) = self.persist.as_ref().filter(|_| gone > 0) {
                    persist.note_writes(gone);
                }
                match rest {
                    0 => share.rest().await,
                    _ => sleep(took * rest).await,
                }
                if cursor == ScanCursor::START {
                    break;
                }
            }
        }
        Some(removed)
    }
}

/// Begin with all of this on the shard number `index`, the one that this runs on. It has its own data already.
pub(crate) fn start(
    ctx: &ServerContext,
    inbox: &Inbox,
    index: usize,
    persist: Option<Arc<PersistState>>,
    setup: &Setup,
) {
    let (Some(map), Some(replication)) = (ctx.cluster.clone(), ctx.replication.clone()) else {
        // Without Raft nobody says who is a replica of whom.
        return;
    };
    replication.set_head(index, this_shards_store(ctx).borrow().changes());
    let runtime = TokioRuntime::new();
    if index == 0 {
        let mut listener = setup
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(listener) = listener.take() {
            let (security, inbox) = (setup.security.clone(), inbox.clone());
            runtime.spawn_on_shard(listener::run(listener, security, inbox));
        }
    }
    let shard = Rc::new(Shard {
        ctx: ctx.clone(),
        inbox: inbox.clone(),
        index: index as u32,
        persist,
        map,
        replication,
        security: setup.security.clone(),
    });
    if index == 0 {
        let applied = Arc::clone(&setup.applied);
        runtime.spawn_on_shard(comeback::run(Rc::clone(&shard), applied));
        runtime.spawn_on_shard(control::keep_watch(Rc::clone(&shard)));
        runtime.spawn_on_shard(export::run(Rc::clone(&shard)));
        runtime.spawn_on_shard(messages::run(Rc::clone(&shard)));
    }
    runtime.spawn_on_shard(contact::run(Rc::clone(&shard)));
    runtime.spawn_on_shard(leftovers::run(Rc::clone(&shard)));
    runtime.spawn_on_shard(control::run(shard));
}

/// How much this node has of `node`.
fn copy_of(map: &SlotMap, replication: &Replication, node: &str) -> Has {
    let role = map.role_number();
    let copy = replication.own(role).filter(|_| map.is_replica_of(node));
    Has {
        copy: copy.and_then(|copy| copy.point()),
        is_leaving: replication.is_leaving(),
    }
}

/// The time of day.
fn unix_now() -> UnixMillis {
    UnixMillis(SystemEnv::new().now_unix_millis())
}

/// Wait for something that depends on the other side, but not for ever.
async fn in_time<T>(limit: Duration, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    timeout(limit, work).await.unwrap_or_else(|_| {
        let why = format!("the other side has said nothing for {limit:?}");
        Err(io::Error::new(io::ErrorKind::TimedOut, why))
    })
}

/// Connect to `node`, to the port for other nodes. The connection begins with `preamble`.
async fn dial(
    node: &NodeEntry,
    preamble: Preamble,
    security: Option<&ClusterSecurity>,
) -> io::Result<SecureStream> {
    let endpoint = PeerEndpoint::new(node.host.clone(), listener::port_for(node.port));
    let connected = endpoint.connect(&TokioRuntime::new()).await;
    let mut tcp = connected.map_err(|why| not_reached(&why))?;
    tcp.write_all(&preamble.to_bytes()).await?;
    match security {
        Some(security) => security.dial(tcp).await,
        None => Ok(SecureStream::plain(tcp)),
    }
}

/// Why there is no connection to a node. If nobody listens at any of its addresses, this has the kind
/// [`ConnectionRefused`](io::ErrorKind::ConnectionRefused): then its server is not running.
fn not_reached(why: &BusError<io::Error>) -> io::Error {
    let refused = io::ErrorKind::ConnectionRefused;
    let is_refused =
        |why: &BusError<io::Error>| matches!(why, BusError::Io(e) if e.kind() == refused);
    let is_nobody_there = match why {
        BusError::Unreachable(failed) => failed.iter().all(|(_, why)| is_refused(why)),
        _ => false,
    };
    let kind = if is_nobody_there {
        refused
    } else {
        io::ErrorKind::Other
    };
    io::Error::new(kind, why.to_string())
}

/// Read something that begins with its length.
async fn read_block(stream: &mut SecureStream) -> io::Result<Vec<u8>> {
    let mut len = [0; 4];
    read(stream, &mut len).await?;
    let len = u32::from_le_bytes(len);
    if len > LONGEST_BLOCK {
        return Err(unknown());
    }
    let mut block = vec![0; len as usize];
    read(stream, &mut block).await?;
    Ok(block)
}

async fn read(stream: &mut SecureStream, bytes: &mut [u8]) -> io::Result<()> {
    match AsyncReadExt::read_exact(stream, bytes).await {
        Ok(_) => Ok(()),
        // The log should say it in words that people understand.
        Err(why) if why.kind() == io::ErrorKind::UnexpectedEof => Err(closed()),
        Err(why) => Err(why),
    }
}

fn unknown() -> io::Error {
    let why = "the other side has sent something that this version does not know";
    io::Error::new(io::ErrorKind::InvalidData, why)
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "the connection is closed")
}

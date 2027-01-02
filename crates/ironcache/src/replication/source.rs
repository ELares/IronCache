// SPDX-License-Identifier: MIT OR Apache-2.0
//! The end of a connection that has the data, and sends it.
//!
//! The first time, the other shard gets everything that this one has for it. After that it gets what has changed
//! since, again and again. The store knows what that is ([`ironcache_store::News`]): the names of keys, and what is
//! at a key is looked up when it is sent. So a key that is written to a thousand times meanwhile is sent once, and
//! somebody who is slow only makes the list of names longer.
//!
//! **Units.** Whatever is sent belongs to a unit, and at the end of a unit the other shard has what this one had at
//! one moment ([`ironcache_repl::wire`]). For that, the last keys are looked up in one go, while no transaction is
//! halfway. If there are too many for that, they are sent without holding anybody up, and then those that have changed
//! in the meantime, which are mostly fewer.
//!
//! **Large collections.** Of a large collection only those elements are sent that have changed
//! ([`ironcache_repl::part`]), as long as the other shard has all the others as they were here: it has got the key
//! in the same session. The keys of slots that move are always sent as a whole.
//!
//! **If the connection breaks,** this shard remembers for a while how far the other one is ([`Session`]). When it
//! comes back, it gets what it has missed, and not everything from scratch.
//!
//! **If this node has the place of its primary,** those who were replicas of the same one do not begin from scratch either
//! ([`super::history`]).
//!
//! The answers to the questions of other nodes ([`Question`]) come from here, too, but for what their clients publish see
//! [`messages`].

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::{pending, poll_fn};
use std::io::{self, Write};
use std::iter::Peekable;
use std::mem::take;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ironcache_cluster::SlotMap;
use ironcache_env::Monotonic;
use ironcache_protocol::key_slot;
use ironcache_repl::pairing::Pairing;
use ironcache_repl::status::{Link, Replication, SlotLink};
use ironcache_repl::wire::{
    self, Ack, Answer, Change, Decoder, Hello, Message, Past, Preamble, Question, Refusal, Sends,
    VERSION, Wants, Welcome,
};
use ironcache_runtime::{SecureStream, ShardId};
use ironcache_server::View;
use ironcache_server::dispatch::ServerContext;
use ironcache_store::{
    BeginsWith, ChangedKey, ChangedKeys, Elements, Entry, FollowerId, FrozenSlot, News, Wanted,
};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};
use tokio::task::yield_now;
use tokio::time::{sleep, timeout};

use super::hand_over::hand_over;
use super::history::Changed;
use super::listener::Connection;
use super::{
    MOST_SHARDS, Own, PATIENCE, SIGN_OF_LIFE, STEP, Shard, closed, copy_of, history, in_time,
    messages, read, read_block, unix_now, unknown,
};
use crate::coordinator::{Inbox, this_shards_store};
use crate::locks::{self, Access, Held, LockSet};
use crate::serve::ShardStoreImpl;
use crate::share::Share;

/// So many pieces can wait for the connection. Then there is always something to send, and not much in memory.
const PIECES: usize = 2;

/// The last keys of a unit are looked up in one go if that is not more than [`STEP`]. Every time that this was not enough, it
/// may be four times as much, but never more than this, because the clients of this shard have to wait for it. If this is not
/// enough either, clients may well change more than can be sent in the same time. Then the unit ends with frozen tables.
const MOST_AT_ONCE: usize = 16 * 1024 * 1024;

/// So many bytes of names may be on their way to be sent again if the connection breaks. And the other shard may name so
/// many keys that are different there.
pub(super) const MOST_NAMES: usize = 64 * 1024 * 1024;

/// If the other shard has not said anything for so long, it is not there any more.
const SILENCE: Duration = Duration::from_secs(30);

/// This shard remembers for so long how far somebody is who has no connection.
pub(super) const MEMORY: Duration = Duration::from_secs(300);

thread_local! {
    /// The sessions of this shard.
    static SESSIONS: RefCell<Vec<Rc<Session>>> = const { RefCell::new(Vec::new()) };
}

/// What this shard knows about a shard of another node that gets its data.
struct Session {
    number: u64,
    /// Who that is, and what it wants.
    hello: Hello,
    store: Rc<RefCell<ShardStoreImpl>>,
    /// How many changes there were in the store.
    changes: Arc<AtomicU64>,
    follower: FollowerId,
    /// The keys that it wants, if not all.
    wanted: Option<Wanted>,
    on_its_way: RefCell<OnItsWay>,
    /// It has everything up to this change, and at that time this was all there was.
    done: Cell<Option<(u64, Monotonic)>>,
    /// Everything that has changed since this change is on its way, or about to be. Before that, it had everything.
    since: Cell<Option<u64>>,
    /// The connection ends when this is gone.
    connection: RefCell<Option<oneshot::Sender<()>>>,
    /// Since when there is no connection.
    alone_since: Cell<Option<Monotonic>>,
}

/// What was sent, but the other shard has not said yet that it has got it.
#[derive(Default)]
struct OnItsWay {
    /// What was new each time that the store was asked: the databases that were emptied, and the changed keys.
    rounds: Vec<Changed>,
    /// How much memory these names take.
    names: usize,
    /// There was more to it than that, so it can't be sent again.
    is_lost: bool,
}

impl Session {
    /// The session for `hello`, which may be an earlier one, and what it sends first. If the same shard has another
    /// connection for the same, that one ends: when this is over, nothing is sent there any more. The new one ends with
    /// the receiver. `leaving`: the slots that are about to move to its node, and since which change.
    fn take_up(
        ctx: &ServerContext,
        own: Own,
        hello: &Hello,
        leaving: &BTreeMap<u16, u64>,
        wanted: impl FnOnce() -> Option<Wanted>,
    ) -> (Rc<Self>, Sends, oneshot::Receiver<()>) {
        let (connection, stopped) = oneshot::channel();
        let mut earlier: Vec<Rc<Session>> = Vec::new();
        SESSIONS.with_borrow_mut(|sessions| {
            let all = take(sessions).into_iter();
            (earlier, *sessions) = all.partition(|session| session.is_of(hello, leaving));
        });
        for session in &earlier {
            session.connection.take();
        }
        let goes_on = |session: &Rc<Session>| session.can_go_on(own.run, hello);
        let (session, sends) = match earlier.iter().position(goes_on) {
            Some(at) => (earlier.swap_remove(at), Sends::Rest),
            None => Session::begin(this_shards_store(ctx), own, hello, wanted(), &earlier),
        };
        session.send_again();
        if hello.wants == Wants::Everything {
            // From now on. If this is a new session, the keys that are new for it so far are sent as a whole. That is right
            // whatever the other shard has at them.
            let mut store = session.store.borrow_mut();
            store.follow_elements(session.follower);
        }
        session.connection.replace(Some(connection));
        session.alone_since.set(None);
        SESSIONS.with_borrow_mut(|sessions| sessions.push(Rc::clone(&session)));
        (session, sends, stopped)
    }

    /// A new session, and what it sends first. The other shard has had these `earlier` ones.
    fn begin(
        store: Rc<RefCell<ShardStoreImpl>>,
        own: Own,
        hello: &Hello,
        wanted: Option<Wanted>,
        earlier: &[Rc<Session>],
    ) -> (Rc<Self>, Sends) {
        let past = hello.past.as_ref();
        let past = past.filter(|_| hello.wants == Wants::Everything);
        let since = past.and_then(|past| {
            let store = &mut store.borrow_mut();
            // If it was started again with what it had saved, it still has everything that it has confirmed before that.
            let known = |session: &Rc<Session>| {
                let changed = session.changed_since(store, own, hello.preamble.targets, past)?;
                Some((changed, own.now(store), session.since.get()))
            };
            let noted = |(changed, has)| (changed, has, None);
            let known = earlier.iter().find_map(known);
            known.or_else(|| history::with(|history| history.since(store, past)).map(noted))
        });
        let Some((changed, has, since)) = since else {
            let session = Session::new(store, hello.clone(), wanted, BeginsWith::Nothing);
            return (Rc::new(session), Sends::Everything);
        };
        let session = Session::new(store, hello.clone(), wanted, BeginsWith::Everything);
        // All of this is new for the other shard ([`Self::send_again`]).
        session.on_its_way.borrow_mut().rounds = changed;
        session.since.set(since);
        (Rc::new(session), Sends::Difference(has))
    }

    fn new(
        store: Rc<RefCell<ShardStoreImpl>>,
        hello: Hello,
        wanted: Option<Wanted>,
        begins_with: BeginsWith,
    ) -> Self {
        static NUMBERS: AtomicU64 = AtomicU64::new(1);
        let changes = store.borrow().changes();
        let follower = match &wanted {
            Some(wanted) => {
                let mut store = store.borrow_mut();
                store.follow_some(begins_with, wanted.clone())
            }
            None => store.borrow_mut().follow(begins_with),
        };
        Session {
            number: NUMBERS.fetch_add(1, Ordering::Relaxed),
            hello,
            store,
            changes,
            follower,
            wanted,
            on_its_way: RefCell::default(),
            done: Cell::new(None),
            since: Cell::new(None),
            connection: RefCell::new(None),
            alone_since: Cell::new(None),
        }
    }

    /// Whether this is about the same shard, and a copy of the same. A shard can have several copies of slots at a time.
    /// So these are the same if there is a slot for which both are good.
    fn is_of(&self, hello: &Hello, leaving: &BTreeMap<u16, u64>) -> bool {
        let is_same = match (&self.hello.wants, &hello.wants) {
            (Wants::Everything, Wants::Everything) => true,
            (own @ Wants::Slots { .. }, Wants::Slots { slots, .. }) => {
                still_to_go(own, leaving).any(|slot| slots.has(slot))
            }
            _ => false,
        };
        is_same
            && self.hello.node == hello.node
            && self.hello.preamble.target == hello.preamble.target
    }

    /// Whether the other shard has asked for this one, and there is nothing that it can't get any more.
    fn can_go_on(&self, run: u64, hello: &Hello) -> bool {
        let asked = hello.session.as_ref();
        let has_enough = match (&self.hello.wants, &hello.wants) {
            (Wants::Everything, Wants::Everything) => true,
            // Some of them may have moved in the meantime.
            (
                Wants::Slots { slots, as_of },
                Wants::Slots {
                    slots: wanted,
                    as_of: same,
                },
            ) => as_of == same && wanted.iter().all(|slot| slots.has(slot)),
            _ => false,
        };
        asked.is_some_and(|asked| asked.run == run && asked.number == self.number)
            && self.hello.preamble.targets == hello.preamble.targets
            && has_enough
            && !self.on_its_way.borrow().is_lost
    }

    /// Whether the other shard is one of a replica. Then it gets whatever is here, also if its time is up.
    ///
    /// A replica only hides such a key, until it hears that it is gone. What it gets can be from a while ago
    /// ([`Values::Frozen`]), so a command may have given the key another deadline in time. If the key is a large collection,
    /// only that is news then, and the replica has to have the rest. Whoever gets some slots always gets whole keys, and has no
    /// use for one that is over.
    fn is_of_replica(&self) -> bool {
        self.hello.wants == Wants::Everything
    }

    /// `news` is on its way now, as far as it can be sent again.
    fn note_names(&self, emptied: Vec<u32>, changed: &Rc<ChangedKeys>) {
        let mut on_its_way = self.on_its_way.borrow_mut();
        on_its_way.names += changed.bytes();
        if on_its_way.names > MOST_NAMES {
            on_its_way.is_lost = true;
            on_its_way.rounds.clear();
        }
        if !on_its_way.is_lost {
            on_its_way.rounds.push((emptied, Rc::clone(changed)));
        }
    }

    /// There is something now that can't be sent again.
    fn note_loss(&self) {
        let mut on_its_way = self.on_its_way.borrow_mut();
        on_its_way.is_lost = true;
        on_its_way.rounds.clear();
    }

    /// Everything has arrived. That was all up to the change `position`, which was the last one at the time `at`.
    fn note_arrival(&self, position: u64, at: Monotonic) {
        self.on_its_way.take();
        self.done.set(Some((position, at)));
        self.since.set(Some(position));
    }

    /// Nobody knows whether what is on its way has arrived, so it is new again.
    fn send_again(&self) {
        let on_its_way = self.on_its_way.take();
        let mut store = self.store.borrow_mut();
        for (emptied, changed) in &on_its_way.rounds {
            store.put_back(self.follower, emptied, changed);
        }
    }

    /// The other shard, one of `targets`, has so much of this one (`its`). The answer is what has changed in this shard since
    /// then, or a bit more: since the other one has said for the last time how much it has. `None`: that was more, or there
    /// were too many names to remember them. This shard is `own`, and has this `store`.
    fn changed_since(
        &self,
        store: &mut ShardStoreImpl,
        own: Own,
        targets: u32,
        its: &Past,
    ) -> Option<Vec<Changed>> {
        let Hello {
            preamble, wants, ..
        } = &self.hello;
        let since = self.since.get()?;
        let is_it = preamble.targets == targets && *wants == Wants::Everything;
        if !is_it || !own.at(since).is_within(its) {
            return None;
        }
        let News {
            emptied,
            table,
            changed,
        } = store.take_news(self.follower)?;
        self.note_names(emptied, &Rc::new(changed));
        if table.is_some() {
            self.note_loss();
        }
        let on_its_way = self.on_its_way.borrow();
        (!on_its_way.is_lost).then(|| on_its_way.rounds.clone())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.store.borrow_mut().unfollow(self.follower);
    }
}

/// Nobody gets anything from this shard any more, at least for now. It still remembers how far the others are. Returns
/// whether that is about anybody who had, or wanted, a copy of all of it.
pub(super) fn end_all(now: Monotonic) -> bool {
    SESSIONS.with_borrow(|sessions| {
        for session in sessions {
            if session.connection.take().is_some() {
                session.alone_since.set(Some(now));
            }
        }
    });
    has_copies()
}

/// Whether this shard knows of anybody who has, or wants, a copy of all of it.
pub(super) fn has_copies() -> bool {
    SESSIONS.with_borrow(|sessions| {
        let mut sessions = sessions.iter();
        sessions.any(|session| session.hello.wants == Wants::Everything)
    })
}

/// This shard is a copy of another one by now, so it does not matter any more how far the others are.
pub(super) fn forget_all() {
    SESSIONS.take();
}

/// The node of `shard` was a primary until now, and is a replica of one of its own replicas. That one has `sources` shards, and
/// the shard number `source` of it had so much of this one (`its`). The answer is what has changed in this shard, and so in
/// its `store`, since then. `None`: nobody knows that.
pub(super) fn changed_since(
    shard: &Shard,
    store: &mut ShardStoreImpl,
    (source, sources): (u32, u32),
    its: &Past,
) -> Option<Vec<Changed>> {
    let is_it = |session: &&Rc<Session>| {
        let Hello { preamble, node, .. } = &session.hello;
        preamble.target == source && shard.map.is_replica_of(node)
    };
    let own = shard.own();
    SESSIONS.with_borrow(|sessions| {
        let mut sessions = sessions.iter().filter(is_it);
        sessions.find_map(|session| session.changed_since(store, own, sources, its))
    })
}

/// Forget those that have not come back for a long time.
pub(super) fn tidy(now: Monotonic) {
    let is_known = |session: &Rc<Session>| {
        let alone_since = session.alone_since.get();
        alone_since.is_none_or(|since| now.saturating_duration_since(since) < MEMORY)
    };
    SESSIONS.with_borrow_mut(|sessions| sessions.retain(is_known));
}

/// Give the shard at the other end of `connection` what it wants, as long as it is there. This runs on the shard
/// number `index` of this node, which is the one that the other one has asked for.
pub(crate) async fn serve(ctx: ServerContext, inbox: Inbox, index: usize, connection: Connection) {
    let (Some(map), Some(replication)) = (ctx.cluster.clone(), ctx.replication.clone()) else {
        return;
    };
    let source = Source {
        ctx,
        inbox,
        index: index as u32,
        map,
        replication,
    };
    let from = connection.from;
    if let Err(error) = source.serve(connection).await {
        tracing::warn!(%from, %error, "ironcache: the connection of another node is over before it has begun");
    }
}

/// A shard that has data for other nodes.
struct Source {
    ctx: ServerContext,
    inbox: Inbox,
    index: u32,
    map: Arc<SlotMap>,
    replication: Arc<Replication>,
}

impl Source {
    /// This is an error if the two have not come to an agreement.
    async fn serve(self, connection: Connection) -> io::Result<()> {
        let tcp = TcpStream::from_std(connection.tcp)?;
        tcp.set_nodelay(true)?;
        let mut stream = match &connection.security {
            Some(security) => security.accept(tcp).await?,
            None => SecureStream::plain(tcp),
        };
        let hello = in_time(PATIENCE, read_block(&mut stream)).await?;
        if connection.preamble.targets == 0 {
            let question = Question::from_bytes(&hello).ok_or_else(unknown)?;
            return self.reply(question, stream, connection.beginning).await;
        }
        let hello = Hello::from_bytes(&hello)
            .filter(|hello| hello.preamble == connection.preamble)
            .ok_or_else(unknown)?;
        let is_me = self.map.is_self(&hello.asked);
        if is_me && hello.wants == Wants::Everything && !self.is_up() {
            self.replication.note_hello(&hello.node, hello.has);
        }
        let pairing = match self.check(&hello) {
            Ok(pairing) => pairing,
            Err(why) => {
                // This is nothing special: the two nodes do not hear of a change at the same moment.
                tracing::debug!(from = %connection.from, why, "ironcache: this node can't be copied");
                let is_up = is_me && self.is_up() && !self.ctx.is_cut_off();
                let refusal = Err(Refusal { why, is_up });
                return in_time(PATIENCE, self.answer(&mut stream, &hello, refusal)).await;
            }
        };
        let run = self.replication.run();
        let leaving = self.map.departures_to(&hello.node);
        let wanted = || wanted_by(&hello, pairing);
        let own = Own {
            run,
            index: self.index,
        };
        let (session, sends, mut stopped) =
            Session::take_up(&self.ctx, own, &hello, &leaving, wanted);
        let progress = Progress::of(&self.replication, &hello, pairing, self.index);
        match session.done.get().filter(|_| sends == Sends::Rest) {
            Some((position, at)) => progress.complete(position, at),
            None => progress.begin(),
        }
        let welcome = Welcome {
            session: wire::Session {
                run,
                number: session.number,
            },
            sends: sends.clone(),
        };
        let service = Service {
            source: self,
            session,
            progress,
            work: Cell::default(),
            share: Share::new(),
        };
        // Everybody can see already that this connection is there, so the one who makes the switch does, too, unless it has
        // said before that it has begun with that.
        if sends != Sends::Rest && service.source.may_have_moved(&hello) {
            service.leave();
            let why = "this node is about to hand over some of these slots, and nobody gets them from scratch now";
            let refusal = Err(Refusal {
                why: why.to_owned(),
                is_up: true,
            });
            return in_time(
                PATIENCE,
                service.source.answer(&mut stream, &hello, refusal),
            )
            .await;
        }
        let agree = async {
            let answer = service.source.answer(&mut stream, &hello, Ok(welcome));
            in_time(PATIENCE, answer).await?;
            drop(connection.beginning);
            match sends {
                Sends::Difference(_) => service.read_names(&mut stream).await,
                Sends::Everything | Sends::Rest => Ok(()),
            }
        };
        let agreed = tokio::select! {
            biased;
            _ = &mut stopped => return Ok(()),
            agreed = agree => agreed,
        };
        if let Err(e) = agreed {
            service.leave();
            return Err(e);
        }
        service.run(stream, stopped).await;
        Ok(())
    }

    /// The other node does not want any data, but something else.
    async fn reply(
        &self,
        question: Question,
        mut stream: SecureStream,
        beginning: OwnedSemaphorePermit,
    ) -> io::Result<()> {
        match question {
            Question::CopyOf { asked, of } => {
                let has = copy_of(&self.map, &self.replication, &of).to_bytes();
                let is_me = self.map.is_self(&asked);
                let answer: &[u8] = if is_me { &has } else { &wire::NOT_ME };
                in_time(PATIENCE, say(&mut stream, answer)).await
            }
            Question::HandOver(replica) => {
                drop(beginning);
                let home = ShardId {
                    index: self.index as usize,
                    total: self.ctx.shards,
                };
                hand_over(&self.ctx, &self.inbox, home, &replica, stream).await
            }
            Question::Messages { asked, from } => {
                drop(beginning);
                let home = self.index as usize;
                let who = (&*asked, from);
                messages::receive(&self.map, &self.inbox, home, who, stream).await
            }
        }
    }

    fn shards(&self) -> u32 {
        self.ctx.shards as u32
    }

    /// How the shards of both nodes belong together, or why the other one does not get what it wants.
    fn check(&self, hello: &Hello) -> Result<Pairing, String> {
        let Preamble {
            version,
            target,
            targets,
            k,
        } = hello.preamble;
        if version == 0 || targets > MOST_SHARDS {
            return Err("this can't be a node of IronCache".to_owned());
        }
        if !self.map.is_self(&hello.asked) {
            let me = self.map.me().id;
            return Err(format!("this is another node, {me}"));
        }
        let databases = self.ctx.databases;
        if hello.databases != databases {
            return Err(format!("this node has {databases} databases"));
        }
        let shards = self.shards();
        let pairing = Pairing::new(shards, targets).ok_or("a node has at least one shard")?;
        // Without knowing the number of shards, the other node only asks for the first one that has its keys.
        let is_known = hello.sources == shards;
        if !is_known && (hello.sources != 0 || pairing.sources_of_each() > 1) {
            return Err(format!("this node has {shards} shards"));
        }
        if pairing.source(target, k) != Some(self.index) {
            return Err("no shard of this node has these keys".to_owned());
        }
        if let wants @ Wants::Slots { slots, .. } = &hello.wants {
            let leaving = self.map.departures_to(&hello.node);
            if !still_to_go(wants, &leaving).eq(slots.iter()) {
                let why =
                    "as far as this node knows, not all of these slots are about to move there";
                return Err(why.to_owned());
            }
        }
        if self.ctx.is_cut_off() {
            // Whoever has a connection already keeps it.
            return Err("this node has no contact with the majority of the cluster".to_owned());
        }
        self.check_again(hello)?;
        Ok(pairing)
    }

    /// Whether this node knows its place in the cluster. If it does, it has a reason of its own to refuse something.
    fn is_up(&self) -> bool {
        let raft = self.ctx.raft.as_ref();
        raft.is_none_or(|raft| raft.status().view == View::Shown)
    }

    /// Whether this is about slots that the other node may have by now, without this one knowing it
    /// ([`Replication::unsettle`]).
    fn may_have_moved(&self, hello: &Hello) -> bool {
        let Wants::Slots { slots, .. } = &hello.wants else {
            return false;
        };
        let unsettled = self.replication.unsettled();
        unsettled.is_some_and(|unsettled| unsettled.iter().any(|slot| slots.has(slot)))
    }

    /// Whether the other node still gets what it wants. This changes when the nodes agree on something else.
    fn check_again(&self, hello: &Hello) -> Result<(), String> {
        if !self.is_up() {
            return Err(
                "this node was started a moment ago, and does not serve anybody yet".to_owned(),
            );
        }
        if let Some(primary) = self.map.my_primary() {
            return Err(format!("this node is a replica of {} itself", primary.id));
        }
        match &hello.wants {
            Wants::Everything => {
                let primary = self.map.primary_of(&hello.node);
                let is_replica = primary.is_some_and(|primary| self.map.is_self(&primary));
                is_replica.then_some(()).ok_or_else(|| {
                    let me = self.map.me().id;
                    format!("as far as {me} knows, the other node is not its replica")
                })
            }
            wants @ Wants::Slots { .. } => {
                let leaving = self.map.departures_to(&hello.node);
                let is_any = still_to_go(wants, &leaving).next().is_some();
                let why = || "none of these slots is about to move there any more".to_owned();
                is_any.then_some(()).ok_or_else(why)
            }
        }
    }

    async fn answer(
        &self,
        stream: &mut SecureStream,
        hello: &Hello,
        outcome: Result<Welcome, Refusal>,
    ) -> io::Result<()> {
        let answer = Answer {
            version: hello.preamble.version.min(VERSION),
            sources: self.shards(),
            outcome,
        };
        say(stream, &answer.to_bytes()).await
    }
}

pub(super) async fn say(stream: &mut SecureStream, bytes: &[u8]) -> io::Result<()> {
    stream.write_all(bytes).await?;
    stream.flush().await
}

/// Which of these slots are still about to move to the other node, in the same move as when its copy of them began.
/// `leaving`: all slots that are about to move there, and since which change.
fn still_to_go<'a>(
    wants: &'a Wants,
    leaving: &'a BTreeMap<u16, u64>,
) -> impl Iterator<Item = u16> + 'a {
    let is_good_for = move |slot: u16, since: u64| match wants {
        Wants::Everything => false,
        Wants::Slots { slots, as_of } => slots.has(slot) && since <= *as_of,
    };
    let its = leaving.iter().map(|(&slot, &since)| (slot, since));
    its.filter(move |&(slot, since)| is_good_for(slot, since))
        .map(|(slot, _)| slot)
}

/// Which of the keys of this shard the other one wants, if that is not all of them.
fn wanted_by(hello: &Hello, pairing: Pairing) -> Option<Wanted> {
    let (target, targets) = (hello.preamble.target, hello.preamble.targets);
    let is_its_own = move |slot: u16| u32::from(slot) % targets == target;
    match &hello.wants {
        Wants::Everything if pairing.targets_of_each() == 1 => None,
        Wants::Everything => Some(Wanted::new(move |key| is_its_own(key_slot(key)))),
        Wants::Slots { slots, .. } => {
            let slots = slots.clone();
            Some(Wanted::new(move |key| {
                let slot = key_slot(key);
                slots.has(slot) && is_its_own(slot)
            }))
        }
    }
}

/// Here everybody on this node can see how far the other shard is.
enum Progress {
    Replica(Link),
    /// Its node is about to get some slots.
    Slots(SlotLink),
}

impl Progress {
    /// For the shard `index` of this node and the one that has said `hello`.
    fn of(replication: &Arc<Replication>, hello: &Hello, pairing: Pairing, index: u32) -> Self {
        let (node, shards) = (&hello.node, (index, hello.preamble.target));
        match &hello.wants {
            Wants::Everything => {
                Progress::Replica(replication.link_to_replica(node, pairing, shards))
            }
            Wants::Slots { slots, as_of } => {
                let its = (slots.clone(), *as_of);
                Progress::Slots(replication.link_to_destination(node, pairing, shards, its))
            }
        }
    }

    /// The other shard gets everything from scratch.
    fn begin(&self) {
        // The one for slots is always new.
        if let Progress::Replica(link) = self {
            link.begin();
        }
    }

    /// The other shard has everything up to the change `position`, which was the last one at the time `at`.
    fn complete(&self, position: u64, at: Monotonic) {
        match self {
            Progress::Replica(link) => link.complete(position, at),
            Progress::Slots(link) => link.complete(position, at),
        }
    }

    /// The other shard has said this now.
    fn heard(&self, ack: Ack, now: Monotonic) {
        match self {
            Progress::Replica(link) => {
                link.heard(now);
                link.set_in_contact(ack.is_in_contact);
            }
            Progress::Slots(link) => {
                link.set_left(ack.left);
                link.set_in_contact(ack.is_in_contact);
            }
        }
    }
}

/// A connection to a shard that gets the data of this one.
struct Service {
    source: Source,
    session: Rc<Session>,
    progress: Progress,
    /// How long the clients of this shard had to wait for the current unit.
    work: Cell<Duration>,
    share: Share,
}

/// Leads to the connection.
type Line = mpsc::Sender<Vec<u8>>;

impl Service {
    /// Do all of it, until something is wrong, or until the other shard has another connection (`stopped`).
    async fn run(self, stream: SecureStream, stopped: oneshot::Receiver<()>) {
        let (shard, node) = (self.source.index, &self.session.hello.node);
        tracing::info!(shard, node, "ironcache: another node copies from this one");
        let (reader, writer) = tokio::io::split(stream);
        let (line, pieces) = mpsc::channel(PIECES);
        let acks = watch::Sender::new(Ack::NONE);
        let Err(why) = tokio::select! {
            // If this shard is about to become a copy itself, nothing more may be sent.
            biased;
            _ = stopped => return,
            why = self.read_acks(reader, &acks) => why,
            why = self.share.on_the_side(write_pieces(writer, pieces)) => why,
            why = self.send_units(&line, acks.subscribe()) => why,
            why = self.look_after_it() => why,
        };
        self.leave();
        tracing::info!(shard, node, %why, "ironcache: another node does not copy from this one any more");
    }

    /// The other shard says which keys have changed there since it had a little less of the node that both were replicas of.
    /// So what is here at these keys is new for it.
    async fn read_names(&self, stream: &mut SecureStream) -> io::Result<()> {
        let mut len = [0; 8];
        in_time(PATIENCE, read(stream, &mut len)).await?;
        let len = u64::from_le_bytes(len);
        if len > MOST_NAMES as u64 {
            return Err(unknown());
        }
        let databases = self.source.ctx.databases;
        // What comes after that is something else.
        let (mut names, mut decoder) = (stream.take(len), Decoder::default());
        while decoder.taken() < len {
            match decoder.message()? {
                Some(Message::Change(Change::Gone(db, key))) if db < databases => {
                    let mut store = self.session.store.borrow_mut();
                    store.note_for(self.session.follower, db, &key);
                }
                Some(_) => return Err(unknown()),
                None => {
                    let read = in_time(PATIENCE, names.read_buf(decoder.room())).await?;
                    if read == 0 {
                        return Err(closed());
                    }
                }
            }
        }
        Ok(())
    }

    /// The connection is over, and there is no other one. If the other shard still gets this, it may come back.
    fn leave(&self) {
        // If this node is a replica itself since a moment ago, it may still need the names of the keys ([`changed_since`]).
        let is_replica = self.source.map.is_replica();
        if is_replica || self.source.check_again(&self.session.hello).is_ok() {
            let now = self.now();
            self.session.alone_since.set(Some(now));
            return;
        }
        let is_another = |session: &Rc<Session>| !Rc::ptr_eq(session, &self.session);
        SESSIONS.with_borrow_mut(|sessions| sessions.retain(is_another));
    }

    fn now(&self) -> Monotonic {
        self.source.replication.now()
    }

    /// How many changes there were in this shard.
    fn position(&self) -> u64 {
        self.session.changes.load(Ordering::Relaxed)
    }

    /// Clients had to wait since `began`.
    fn add_work(&self, began: Monotonic) {
        let work = self.now().saturating_duration_since(began);
        self.work.set(self.work.get() + work);
    }

    /// Hear how far the other shard is.
    async fn read_acks(
        &self,
        mut reader: impl AsyncRead + Unpin,
        acks: &watch::Sender<Ack>,
    ) -> io::Result<Infallible> {
        let mut bytes = [0; Ack::LEN];
        loop {
            in_time(SILENCE, reader.read_exact(&mut bytes)).await?;
            let mut ack = Ack::from_bytes(bytes).ok_or_else(unknown)?;
            self.progress.heard(ack, self.now());
            if self.source.ctx.is_cut_off() {
                // Somebody else may have changed something by now. So whatever the other shard gets from here, that is not
                // all there is at this time, and its copy gets older.
                ack.time = acks.borrow().time;
            }
            acks.send_replace(ack);
            // This counts even if the connection breaks now, so `send_units` hears of it before anything else is read.
            yield_now().await;
        }
    }

    /// See once in a while whether the other node still gets this.
    async fn look_after_it(&self) -> io::Result<Infallible> {
        loop {
            sleep(SIGN_OF_LIFE).await;
            if self.source.may_have_moved(&self.session.hello) {
                // This connection is still good for one thing: here that node says that it knows of it.
                continue;
            }
            let checked = self.source.check_again(&self.session.hello);
            checked.map_err(io::Error::other)?;
        }
    }

    /// Send one unit after the other.
    async fn send_units(
        &self,
        line: &Line,
        mut acks: watch::Receiver<Ack>,
    ) -> io::Result<Infallible> {
        loop {
            let (position, at) = self.send_unit(line, &mut acks).await?;
            // Until the other shard says that it has all of it. What it has said before that does not count, even
            // if the position is the same: it may be gone since.
            loop {
                acks.changed().await.map_err(|_| closed())?;
                if acks.borrow_and_update().position >= position {
                    break;
                }
            }
            self.session.note_arrival(position, at);
            self.progress.complete(position, at);
            self.source.replication.tell_waiting();
            self.wait_for_news(position, at).await;
        }
    }

    /// Send everything that the other shard does not have yet. That is everything up to a change, which was the last
    /// one at that time: both are the answer.
    async fn send_unit(
        &self,
        line: &Line,
        acks: &mut watch::Receiver<Ack>,
    ) -> io::Result<(u64, Monotonic)> {
        let mut out = Out {
            service: self,
            line,
            thread: None,
        };
        let mut at_once = STEP;
        loop {
            let mut turn = None;
            if self.has_only_names() {
                // This may be the end of the unit, so nobody can be halfway through something.
                out.settle().await?;
                turn = Some(self.turn(line).await);
            }
            let news = self
                .session
                .store
                .borrow_mut()
                .take_news(self.session.follower);
            let News {
                emptied,
                table,
                changed,
            } = news.ok_or_else(|| io::Error::other("the data of this shard was replaced"))?;
            let mut piece = Vec::new();
            if !emptied.is_empty() && self.has_given_some() {
                // The other shard might not know yet which ones, and would remove their keys, too.
                self.session.note_loss();
                return Err(io::Error::other(
                    "some of the slots have moved, and the copy of the others begins again",
                ));
            }
            for &db in &emptied {
                wire::emptied(&mut piece, db);
            }
            let changed = Rc::new(changed);
            let mut keys = changed.with_elements().peekable();
            if let Some(table) = table {
                drop(turn.take());
                self.session.note_loss();
                out.send(take(&mut piece)).await?;
                out.send_table(table).await?;
            } else {
                self.session.note_names(emptied, &changed);
            }
            if let Some(turn) = turn {
                let is_enough = |bytes| bytes >= at_once;
                let is_all = self.look_up(&mut piece, &mut keys, Values::Same, is_enough)?;
                if is_all || at_once >= MOST_AT_ONCE {
                    let (position, at) = (self.position(), self.now());
                    let gone_before = self.session.store.borrow().gone_before();
                    let asked_after = acks.borrow().time;
                    // If there is a rest, it is sent as it is now, whatever clients do to it meanwhile.
                    let names = keys.clone().map(|ChangedKey { db, key, .. }| (db, key));
                    let rest = self.session.store.borrow_mut().freeze_for(names);
                    drop(turn);
                    let values = Values::Frozen(&rest);
                    self.add_all(&mut piece, &mut keys, &mut out, values)
                        .await?;
                    wire::complete(&mut piece, position, asked_after, gone_before);
                    acks.mark_unchanged();
                    out.send(piece).await?;
                    return Ok((position, at));
                }
                at_once *= 4;
            }
            // Nobody has to wait for these, because there is more to come anyway.
            self.add_all(&mut piece, &mut keys, &mut out, Values::Unchanged)
                .await?;
            out.send(piece).await?;
        }
    }

    /// Add what is at all these `keys` to `piece`. Whenever it has [`STEP`] bytes, or as many as there is time for, it is
    /// sent, and the clients of this shard have their turn.
    async fn add_all<'a>(
        &self,
        piece: &mut Vec<u8>,
        keys: &mut Peekable<impl Iterator<Item = ChangedKey<'a>>>,
        out: &mut Out<'_>,
        values: Values<'_>,
    ) -> io::Result<()> {
        let is_enough = |bytes| bytes >= STEP && !self.share.goes_on(bytes);
        while !self.look_up(piece, keys, values, is_enough)? {
            out.send(take(piece)).await?;
            self.share.rest().await;
        }
        Ok(())
    }

    /// Whether the other node has got some of the slots that this copy was for, or they do not move there after all.
    fn has_given_some(&self) -> bool {
        let Hello { node, wants, .. } = &self.session.hello;
        match wants {
            Wants::Everything => false,
            Wants::Slots { slots, .. } => {
                let leaving = self.source.map.departures_to(node);
                !still_to_go(wants, &leaving).eq(slots.iter())
            }
        }
    }

    /// Whether the other shard has to hear what happens to `key`. If its slot has moved, this node still has the key for a
    /// while, but what it does with it is nothing to the new owner.
    fn is_to_be_told(&self, key: &[u8]) -> bool {
        match self.session.hello.wants {
            Wants::Everything => true,
            Wants::Slots { .. } => self.source.map.owns(key_slot(key)),
        }
    }

    /// Whether there is nothing new but the names of keys that have changed.
    fn has_only_names(&self) -> bool {
        let store = self.session.store.borrow();
        store.changed_keys(self.session.follower).is_some()
    }

    /// Wait until nobody is halfway through a transaction or a command on several shards. What is done then must not wait for
    /// anything, as if it was a command. So those who only wait for a lock themselves do not matter ([`locks::turn`]): they
    /// may have to wait until the other shard has everything ([`super::hand_over`]).
    async fn turn(&self, line: &Line) -> Option<Held> {
        let began = self.now();
        let mut turn = pin!(locks::turn(LockSet::whole(Access::Read)));
        loop {
            // This must not wait for anything else: when the turn has come, everybody waits for the end of it.
            if let Ok(turn) = timeout(SIGN_OF_LIFE, &mut turn).await {
                self.add_work(began);
                return turn;
            }
            let mut piece = Vec::new();
            wire::ping(&mut piece, self.position());
            // If there is no room for it, the other shard hears something anyway.
            let _ = line.try_send(piece);
        }
    }

    /// Add what is at the next of these `keys` to `piece`, until it has enough bytes. Whether those were all keys.
    ///
    /// The largest value does not count, because it can only be looked up in one go anyway. If it was always too much, one
    /// that changes all the time would be sent several times in each unit.
    fn look_up<'a>(
        &self,
        piece: &mut Vec<u8>,
        keys: &mut Peekable<impl Iterator<Item = ChangedKey<'a>>>,
        values: Values<'_>,
        is_enough: impl Fn(usize) -> bool,
    ) -> io::Result<bool> {
        let (began, now) = (self.now(), unix_now());
        let is_replica = self.session.is_of_replica();
        let mut store = self.session.store.borrow_mut();
        let mut largest = 0;
        let is_all = loop {
            let is_enough = is_enough(piece.len() - largest);
            let Some(changed) = keys.next_if(|_| !is_enough) else {
                break keys.peek().is_none();
            };
            let ChangedKey { db, key, elements } = changed;
            let entry = match values {
                _ if !self.is_to_be_told(key) => continue,
                Values::Frozen(tables) => FrozenSlot::find(tables, db, key),
                Values::Unchanged if store.is_new_again(self.session.follower, &changed) => {
                    continue;
                }
                Values::Same | Values::Unchanged => store.peek(db, key),
            };
            let before = piece.len();
            match (entry, elements) {
                // Only a replica gets parts.
                (Some(entry), Some(elements)) if elements.are_of(entry) => match elements {
                    Elements::Named(of) => wire::part(piece, db, entry, of.names(), now)?,
                    Elements::List(kept) => wire::part_of_list(piece, db, entry, kept)?,
                },
                (Some(entry), _) if is_replica || !entry.is_expired(now) => {
                    wire::put(piece, db, entry)?;
                }
                _ => wire::gone(piece, db, key),
            }
            largest = largest.max(piece.len() - before);
        };
        self.add_work(began);
        Ok(is_all)
    }

    /// Wait until the next unit makes sense. The other shard has everything up to the change `position`, which was the last
    /// one at the time `at`.
    async fn wait_for_news(&self, position: u64, at: Monotonic) {
        let shard = self.source.index as usize;
        let replication = &self.source.replication;
        // Clients get at least ten times as much time as this, unless one of them waits for just that.
        let pause = 10 * self.work.take();
        let pause = pause.clamp(Duration::from_millis(1), Duration::from_millis(100));
        let hurry = replication.hurry();
        if !replication.is_waited_for(shard, position, at) {
            tokio::select! {
                () = sleep(pause) => {}
                () = hurry => {}
            }
        }
        let mut next = pin!(sleep(SIGN_OF_LIFE));
        loop {
            let hurry = replication.hurry();
            if replication.is_waited_for(shard, position, at) {
                return;
            }
            let news = poll_fn(|context| {
                let mut store = self.session.store.borrow_mut();
                store.poll_news(self.session.follower, context)
            });
            tokio::select! {
                () = news => return,
                () = &mut next => return,
                () = hurry => {}
            }
        }
    }
}

/// What is sent of the keys that have changed.
#[derive(Clone, Copy)]
enum Values<'a> {
    /// What is there now. Nothing has happened since the store has said that these keys have changed.
    Same,
    /// The same, but a while later. These tables still have it.
    Frozen(&'a [FrozenSlot]),
    /// What is there now, unless more has happened since. Then it goes with the next news.
    Unchanged,
}

/// Takes the pieces of a unit to the connection. Whole tables are for a thread of their own, so that the clients of
/// this shard notice nothing of them.
struct Out<'a> {
    service: &'a Service,
    line: &'a Line,
    thread: Option<Thread>,
}

impl Out<'_> {
    /// Send this after everything else.
    async fn send(&mut self, piece: Vec<u8>) -> io::Result<()> {
        if piece.is_empty() {
            return Ok(());
        }
        match &mut self.thread {
            Some(thread) => thread.add(Job::Piece(piece)).await,
            None => self.line.send(piece).await.map_err(|_| closed()),
        }
    }

    /// Send all keys of this table that the other shard wants, after everything else.
    async fn send_table(&mut self, table: FrozenSlot) -> io::Result<()> {
        let thread = match &mut self.thread {
            Some(thread) => thread,
            None => self.thread.insert(self.service.start_thread(self.line)?),
        };
        thread.add(Job::Table(table)).await
    }

    /// Wait until the thread has done all that. Then it is gone.
    async fn settle(&mut self) -> io::Result<()> {
        let Some(Thread { jobs, end }) = self.thread.take() else {
            return Ok(());
        };
        drop(jobs);
        end.await.unwrap_or_else(|_| Err(closed()))
    }
}

/// What the thread for whole tables has to do.
enum Job {
    /// Send this.
    Piece(Vec<u8>),
    /// Send what is in this table.
    Table(FrozenSlot),
}

/// The thread for whole tables. It is there as long as there are any in a unit.
struct Thread {
    jobs: mpsc::Sender<Job>,
    /// Here it says that it is done, or why it can't be.
    end: oneshot::Receiver<io::Result<()>>,
}

impl Thread {
    async fn add(&mut self, job: Job) -> io::Result<()> {
        if self.jobs.send(job).await.is_ok() {
            return Ok(());
        }
        (&mut self.end).await.unwrap_or_else(|_| Err(closed()))
    }
}

impl Service {
    fn start_thread(&self, line: &Line) -> io::Result<Thread> {
        let (jobs, mut to_do) = mpsc::channel(1);
        let (tell, end) = oneshot::channel();
        let cpus = self.source.ctx.boot.persist_cpu.clone();
        let wanted = self.session.wanted.clone();
        let is_replica = self.session.is_of_replica();
        let mut pieces = Pieces {
            piece: Vec::new(),
            line: line.clone(),
        };
        std::thread::Builder::new()
            .name(format!("ic-replicate-{}", self.source.index))
            .spawn(move || {
                crate::affinity::apply_persist_pin(&cpus);
                let end = do_jobs(&mut to_do, wanted.as_ref(), is_replica, &mut pieces);
                let _ = tell.send(end);
            })?;
        Ok(Thread { jobs, end })
    }
}

fn do_jobs(
    jobs: &mut mpsc::Receiver<Job>,
    wanted: Option<&Wanted>,
    is_replica: bool,
    out: &mut Pieces,
) -> io::Result<()> {
    while let Some(job) = jobs.blocking_recv() {
        match job {
            Job::Piece(piece) => out.write_all(&piece)?,
            Job::Table(table) => {
                let now = unix_now();
                let is_sent = |entry: &&Entry| {
                    let is_wanted = wanted.is_none_or(|wanted| wanted.has(entry.key()));
                    is_wanted && (is_replica || !entry.is_expired(now))
                };
                for entry in table.entries().filter(is_sent) {
                    wire::put(out, table.db(), entry)?;
                }
            }
        }
    }
    out.flush()
}

/// Sends to the connection what is written to it, in pieces of [`STEP`].
struct Pieces {
    piece: Vec<u8>,
    line: Line,
}

impl Write for Pieces {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.piece.len() >= STEP {
            self.flush()?;
        }
        let count = bytes.len().min(STEP - self.piece.len());
        self.piece.reserve_exact(STEP - self.piece.len());
        self.piece.extend_from_slice(&bytes[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        let piece = take(&mut self.piece);
        if piece.is_empty() {
            return Ok(());
        }
        self.line.blocking_send(piece).map_err(|_| closed())
    }
}

/// Send all `pieces`.
async fn write_pieces(
    mut writer: impl AsyncWrite + Unpin,
    mut pieces: mpsc::Receiver<Vec<u8>>,
) -> io::Result<Infallible> {
    while let Some(piece) = pieces.recv().await {
        writer.write_all(&piece).await?;
        writer.flush().await?;
    }
    // Nobody makes any more. Whoever has done that says why.
    pending().await
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::made_up::{shard_of, write};
    use super::super::{Shard, contact};
    use super::*;
    use crate::coordinator::build_inboxes;
    use crate::serve::fresh_shard_store;
    use crate::test_log::begin_log;
    use crate::test_shard::{
        Clients, Contents, LONG, busy_clients, contents, differences, on_a_shard, run, until,
    };
    use crate::test_support::{
        PRIMARY, REPLICA, link_to_primary, one_of_two, one_of_two_with_raft,
    };
    use ironcache_protocol::CLUSTER_SLOTS;
    use ironcache_raft::NodeId;
    use ironcache_repl::status::Point;
    use ironcache_repl::wire::Has;
    use ironcache_server::RaftHandle;
    use ironcache_storage::{
        ActiveExpiry as _, ExpireWrite, HashValue as _, Keyspace as _, NewValue, RmwAction,
        RmwEntry, RmwStep, SetValue as _, Store as _, UnixMillis,
    };
    use ironcache_store::kvobj::CollVal;
    use std::sync::atomic::AtomicUsize;
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;
    use tokio::task::spawn_local;

    /// A shard of the replica, or of a node that gets some slots. It has everything as soon as it comes, and not only
    /// at the end of a unit.
    pub(crate) struct Target {
        ctx: ServerContext,
        hello: Hello,
        stream: Option<SecureStream>,
        decoder: Decoder,
        store: ShardStoreImpl,
        /// What has come since the last unit.
        news: Vec<String>,
        /// How often only a few elements of a collection have come.
        parts: usize,
        /// The last unit ended with this change.
        position: u64,
        /// There is no key with an earlier deadline at the shard, as it has said with the last unit.
        gone_before: Option<UnixMillis>,
        /// What time it is, as it has said on this connection.
        time: Monotonic,
        /// The last unit was all there was at this time, as the shard has said.
        as_of: Monotonic,
        /// The shard may not know whether that is still so at `time`, because its node is cut off.
        pub(crate) is_in_doubt: bool,
        /// How many slots are still about to move to its node, as far as that one knows.
        pub(crate) left: u32,
        /// Whether its node has contact with the majority of the cluster.
        pub(crate) is_in_contact: bool,
        /// This has changed there since it had a little less of the node that both were replicas of.
        changed: Vec<&'static str>,
    }

    /// Connect with the only shard of this node, and begin with these words.
    pub(crate) async fn open(
        ctx: &ServerContext,
        preamble: Preamble,
        words: &[u8],
    ) -> SecureStream {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stream, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let (tcp, from) = accepted.unwrap();
        let beginnings = Arc::new(Semaphore::new(1));
        let connection = Connection {
            tcp: tcp.into_std().unwrap(),
            from,
            preamble,
            security: None,
            beginning: beginnings.try_acquire_owned().unwrap(),
        };
        spawn_local(serve(ctx.clone(), build_inboxes(1).0, 0, connection));

        let tcp = stream.unwrap();
        // What is said twice should arrive twice, and not when the first word has been confirmed.
        tcp.set_nodelay(true).unwrap();
        let mut stream = SecureStream::plain(tcp);
        stream.write_all(words).await.unwrap();
        stream
    }

    /// The same, and the answer.
    async fn begin(
        ctx: &ServerContext,
        preamble: Preamble,
        words: &[u8],
    ) -> (SecureStream, Vec<u8>) {
        let mut stream = open(ctx, preamble, words).await;
        let answer = read_block(&mut stream).await.unwrap();
        (stream, answer)
    }

    impl Target {
        /// One of so many shards that copy from the one that `ctx` is about.
        pub(crate) fn new(ctx: &ServerContext, target: u32, targets: u32) -> Self {
            let preamble = Preamble {
                version: VERSION,
                target,
                targets,
                k: 0,
            };
            let hello = Hello {
                preamble,
                node: REPLICA.to_owned(),
                asked: ctx.info.cluster_node_id.to_owned(),
                databases: ctx.databases,
                sources: 1,
                wants: Wants::Everything,
                session: None,
                has: Has {
                    copy: None,
                    is_leaving: false,
                },
                past: None,
            };
            Target {
                ctx: ctx.clone(),
                hello,
                stream: None,
                decoder: Decoder::default(),
                store: fresh_shard_store(ctx.databases, "noeviction"),
                news: Vec::new(),
                parts: 0,
                position: 0,
                gone_before: None,
                time: Monotonic::ZERO,
                as_of: Monotonic::ZERO,
                is_in_doubt: false,
                left: 0,
                is_in_contact: true,
                changed: Vec::new(),
            }
        }

        /// It belongs to the node with this id.
        pub(crate) fn of_node(mut self, node: &str) -> Self {
            node.clone_into(&mut self.hello.node);
            self
        }

        /// It gets only these slots, which are about to move to its node, in moves with numbers up to `as_of`.
        pub(crate) fn wants(mut self, slots: &[u16], as_of: u64) -> Self {
            let slots = slots.iter().copied().collect();
            self.hello.wants = Wants::Slots { slots, as_of };
            self
        }

        /// Connect with the shard. It says whether it goes on with the session, or why there is nothing to get.
        pub(crate) async fn connect(&mut self) -> Result<bool, String> {
            Ok(self.agree().await? == Sends::Rest)
        }

        /// The same, but the answer is what it sends first.
        async fn agree(&mut self) -> Result<Sends, String> {
            let hello = self.hello.to_bytes();
            let (stream, answer) = begin(&self.ctx, self.hello.preamble, &hello).await;
            let answer = Answer::from_bytes(&answer).unwrap();
            assert_eq!((answer.version, answer.sources), (VERSION, 1));
            let Welcome { session, sends } = answer.outcome.map_err(|refusal| refusal.why)?;
            if sends == Sends::Everything {
                self.store.flush_all();
            }
            if sends != Sends::Rest {
                self.position = 0;
            }
            self.news.clear();
            self.time = Monotonic::ZERO;
            self.hello.session = Some(session);
            self.decoder = Decoder::default();
            let stream = self.stream.insert(stream);
            if matches!(sends, Sends::Difference(_)) {
                let mut names = Vec::new();
                for key in &self.changed {
                    wire::gone(&mut names, 0, key.as_bytes());
                }
                let len = (names.len() as u64).to_le_bytes();
                stream.write_all(&len).await.unwrap();
                stream.write_all(&names).await.unwrap();
            }
            Ok(sends)
        }

        /// What comes next. `None`: the connection is closed.
        async fn message(&mut self) -> Option<Message> {
            loop {
                if let Some(message) = self.decoder.message().unwrap() {
                    return Some(message);
                }
                let stream = self.stream.as_mut()?;
                let read = stream.read_buf(self.decoder.room());
                let read = timeout(LONG, read).await.expect("nothing has come");
                // It does not matter how it was closed.
                if read.unwrap_or(0) == 0 {
                    self.stream = None;
                }
            }
        }

        /// Take what comes next. Whether that was the end of a unit: nobody tells the shard that it has arrived.
        pub(crate) async fn take_next(&mut self) -> bool {
            let message = self.message().await;
            self.take(message.expect("the connection is closed"))
        }

        fn take(&mut self, message: Message) -> bool {
            match message {
                Message::Change(change) => {
                    self.change(change);
                    false
                }
                Message::Complete {
                    position,
                    after,
                    gone_before,
                } => {
                    assert!(after == self.time || self.is_in_doubt, "{after:?}");
                    (self.position, self.gone_before) = (position, gone_before);
                    self.as_of = after;
                    true
                }
                Message::Ping(_) => false,
            }
        }

        fn change(&mut self, change: Change) {
            let news = match change {
                Change::Put(db, object) => {
                    let news = format!("{db} {}", String::from_utf8_lossy(&object.key));
                    self.store.insert_object(db, object);
                    news
                }
                Change::Gone(db, key) => {
                    self.store.delete(db, &key, UnixMillis(0));
                    format!("{db} {} is gone", String::from_utf8_lossy(&key))
                }
                Change::Emptied(db) => {
                    self.store.flush_db(db);
                    format!("{db} is empty")
                }
                Change::Part(db, part) => {
                    let news = format!("{db} {} in part", String::from_utf8_lossy(part.key()));
                    assert!(part.apply(&mut self.store, db), "{news}");
                    self.parts += 1;
                    news
                }
            };
            self.news.push(news);
        }

        /// Take the rest of a unit, and tell the shard that it has arrived. What was in it?
        pub(crate) async fn unit(&mut self) -> Vec<String> {
            while !self.take_next().await {}
            self.confirm().await
        }

        /// Tell the shard that the last unit has arrived. What was in it?
        pub(crate) async fn confirm(&mut self) -> Vec<String> {
            let stream = self.stream.as_mut().unwrap();
            // Its clock has nothing to do with that of the shard.
            self.time = self.time.saturating_add(LONG);
            let ack = Ack {
                position: self.position,
                time: self.time,
                left: self.left,
                is_in_contact: self.is_in_contact,
            };
            // If the connection is closed, that is clear from what comes next.
            let _ = stream.write_all(&ack.to_bytes()).await;
            let mut news = take(&mut self.news);
            news.sort_unstable();
            news
        }

        /// Take units until there is something in one. (If nothing is new, there is an empty one every second.)
        pub(crate) async fn changes(&mut self) -> Vec<String> {
            loop {
                let news = self.unit().await;
                if !news.is_empty() {
                    return news;
                }
            }
        }

        /// Take one unit after the other until this is so. It does not matter if the shard closes the connection.
        pub(crate) async fn go_on_until(&mut self, is_so: impl Fn() -> bool) {
            let goes_on = async {
                while let Some(message) = self.message().await {
                    if self.take(message) {
                        self.confirm().await;
                    }
                }
                pending::<()>().await;
            };
            tokio::select! {
                biased;
                () = until(&is_so) => {}
                () = goes_on => {}
            }
        }

        /// The keys that are not the same here and in the shard.
        fn differences(&self) -> Vec<String> {
            let ours = contents(&this_shards_store(&self.ctx).borrow());
            differences(&ours, &self.contents()).into_iter().collect()
        }

        fn contents(&self) -> Contents {
            contents(&self.store)
        }
    }

    /// Run a command in the database 0.
    fn send(ctx: &ServerContext, command: &str) {
        assert_eq!(run(ctx, 0, command), Some(true), "{command}");
    }

    #[test]
    fn what_was_said_before_a_unit_does_not_confirm_it() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            send(&ctx, "SET a 1");
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            assert_eq!(target.unit().await, ["0 a"]);
            // It may say more than once where it is.
            target.confirm().await;
            assert!(target.take_next().await, "nothing is new");
            let next = timeout(2 * SIGN_OF_LIFE, target.message()).await;
            assert!(next.is_err(), "the shard goes on: {next:?}");
        });
    }

    #[test]
    fn a_shard_sends_everything_once_and_then_what_has_changed() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            for n in 0..3_000 {
                send(&ctx, &format!("SET {n} before"));
            }
            let mut target = Target::new(&ctx, 0, 1);
            assert_eq!(target.connect().await, Ok(false));
            assert_eq!(target.unit().await.len(), 3_000);

            for n in 0..100 {
                send(&ctx, &format!("SET 5 {n}"));
            }
            for command in ["DEL 6", "SET new 1", "DEL new"] {
                send(&ctx, command);
            }
            let changed = ["0 5", "0 6 is gone", "0 new is gone"];
            assert_eq!(target.changes().await, changed);
            assert_eq!(target.differences(), [""; 0]);

            // The connection breaks before the shard hears that something has arrived.
            send(&ctx, "SET 7 after");
            while !target.take_next().await {}
            target.stream = None;
            send(&ctx, "SET 8 after");
            assert_eq!(target.connect().await, Ok(true));
            assert_eq!(target.changes().await, ["0 7", "0 8"]);
            assert_eq!(target.differences(), [""; 0]);

            // Nobody knows anything of these.
            let session = target.hello.session.clone().unwrap();
            let run = session.run + 1;
            let number = session.number + 1;
            let others = [
                None,
                Some(wire::Session { run, ..session }),
                Some(wire::Session { number, ..session }),
            ];
            for session in others {
                target.hello.session = session;
                assert_eq!(target.connect().await, Ok(false));
                assert_eq!(target.unit().await.len(), 2_999);
            }
        });
    }

    /// A replica removes what it still has of these keys, so the shard must not say it too early.
    #[test]
    fn a_unit_says_which_keys_are_gone_because_their_time_was_up() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let store = this_shards_store(&ctx);
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let (began, now) = (target.gone_before.unwrap(), unix_now());
            assert!(began <= now && now.0 < began.0 + 10_000, "{began:?}");

            let deadline = UnixMillis(now.0 + 100);
            let expire = ExpireWrite::Set(deadline);
            let value = NewValue::Bytes(b"1");
            store.borrow_mut().upsert(0, b"a", value, expire, now);
            target.changes().await;
            sleep(Duration::from_millis(300)).await;
            target.unit().await;
            assert_eq!(target.gone_before, Some(began), "it is still there");
            store.borrow_mut().expire_due(unix_now(), 10);
            assert_eq!(target.changes().await, ["0 a is gone"]);
            let (gone_before, now) = (target.gone_before.unwrap(), unix_now());
            assert!(deadline < gone_before && gone_before <= now);

            // This one is late, so nobody can say that until it is gone.
            store.borrow_mut().upsert(0, b"b", value, expire, now);
            target.changes().await;
            assert_eq!(target.gone_before, None);
        });
    }

    /// This node was a replica of another one with one shard until now, and had so much of it.
    fn has(ctx: &ServerContext, position: u64) {
        let (store, has) = (this_shards_store(ctx), past(9, position));
        // The first time it begins to take notes, and after that it goes on with them.
        history::with(|history| {
            history.complete(&mut store.borrow_mut(), Monotonic::ZERO, &has);
        });
    }

    fn past(run: u64, position: u64) -> Past {
        Past::new(run, vec![(0, position)])
    }

    #[test]
    fn whoever_was_a_replica_of_the_same_node_only_gets_what_can_be_different() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            for command in ["SET a 1", "SET b 1", "SET c 1", "SET d 1"] {
                send(&ctx, command);
            }
            has(&ctx, 5);
            send(&ctx, "SET b 2");
            has(&ctx, 8);
            send(&ctx, "DEL c");

            let mut target = Target::new(&ctx, 0, 1);
            target.changed = vec!["a", "e"];
            // It had less than this one when that began to take notes, or it is from somewhere else.
            for past in [past(9, 4), past(8, 100)] {
                target.hello.session = None;
                target.hello.past = Some(past);
                assert_eq!(target.agree().await, Ok(Sends::Everything));
                assert_eq!(target.unit().await, ["0 a", "0 b", "0 d"]);
            }
            target.hello.session = None;
            target.hello.past = Some(past(9, 6));
            assert_eq!(target.agree().await, Ok(Sends::Difference(past(9, 8))));
            let different = ["0 a", "0 b", "0 c is gone", "0 e is gone"];
            assert_eq!(target.unit().await, different);
            assert_eq!(target.differences(), [""; 0]);

            // From now on this is like any other copy.
            send(&ctx, "SET f 1");
            assert_eq!(target.changes().await, ["0 f"]);
            assert_eq!(target.connect().await, Ok(true));

            // One of two shards only gets its own keys. The slots of `a` and `e` are odd.
            let mut target = Target::new(&ctx, 1, 2);
            target.changed = vec!["a", "b"];
            target.hello.past = Some(past(9, 6));
            assert_eq!(target.agree().await, Ok(Sends::Difference(past(9, 8))));
            assert_eq!(target.unit().await, ["0 a", "0 c is gone"]);

            // As long as it has not confirmed anything, nobody knows what it has of the new primary.
            let mut target = Target::new(&ctx, 0, 1);
            target.hello.past = Some(past(9, 6));
            assert_eq!(target.agree().await, Ok(Sends::Difference(past(9, 8))));
            let own = Own {
                run: ctx.replication.clone().unwrap().run(),
                index: 0,
            };
            target.hello.session = None;
            target.hello.past = Some(own.now(&this_shards_store(&ctx).borrow()));
            assert_eq!(target.agree().await, Ok(Sends::Everything));

            // Slots that move always come as a whole.
            let map = ctx.cluster.clone().unwrap();
            map.give_slots(&[0], REPLICA).unwrap();
            map.set_committed_epoch(5);
            map.move_slots(&[(&[15495], None, REPLICA)]).unwrap();
            let mut target = Target::new(&ctx, 0, 1).wants(&[15495], 5);
            target.hello.past = Some(past(9, 6));
            assert_eq!(target.agree().await, Ok(Sends::Everything));
            assert_eq!(target.unit().await, ["0 a"]);
        });
    }

    /// It has loaded what it had saved, and says how much that is. It knows nothing of the session.
    #[test]
    fn whoever_was_started_again_gets_what_is_new_since_its_last_word() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let shard = shard_of(ctx.clone());
            let run = shard.replication.run();
            let changes = || {
                this_shards_store(&ctx)
                    .borrow()
                    .changes()
                    .load(Ordering::Relaxed)
            };
            // One of so many shards had got something, and had confirmed that. Then came more, but nobody has heard of it.
            let has_ended = async |targets, position: fn(u64) -> u64| {
                for command in ["SET a 1", "SET b 1", "SET c 1"] {
                    send(&ctx, command);
                }
                let mut target = Target::new(&ctx, 0, 1);
                assert_eq!(target.connect().await, Ok(false));
                target.unit().await;
                let confirmed = changes();
                let is_known = |session: &Rc<Session>| {
                    session
                        .done
                        .get()
                        .is_some_and(|(position, _)| position == confirmed)
                };
                until(|| SESSIONS.with_borrow(|sessions| sessions.iter().any(is_known))).await;
                send(&ctx, "SET a 2");
                while !target.take_next().await {}
                send(&ctx, "DEL b");
                let past = past(run, position(confirmed));
                target.hello.preamble.targets = targets;
                (target.hello.session, target.hello.past) = (None, Some(past));
                target
            };
            let goes_on = || Ok(Sends::Difference(past(run, changes())));
            for position in [|its| its, |its| its + 1] {
                let mut target = has_ended(1, position).await;
                assert_eq!(target.agree().await, goes_on());
                assert_eq!(target.unit().await, ["0 a", "0 b is gone"]);
                assert_eq!(target.differences(), [""; 0]);
                send(&ctx, "SET d 1");
                assert_eq!(target.changes().await, ["0 d"]);
            }
            // It has said before that it had more.
            let mut target = has_ended(1, |its| its - 1).await;
            assert_eq!(target.agree().await, Ok(Sends::Everything));
            // It ends once more before it has got anything.
            for has_less in [false, true] {
                let mut target = has_ended(1, |its| its).await;
                let its = target.hello.past.clone();
                assert_eq!(target.agree().await, goes_on());
                send(&ctx, "DEL c");
                target.hello.session = None;
                if has_less {
                    // `c` was the last one that it had confirmed, and since then there were three changes.
                    target.hello.past = Some(past(run, changes() - 4));
                    assert_eq!(target.agree().await, Ok(Sends::Everything));
                    continue;
                }
                target.hello.past = its;
                assert_eq!(target.agree().await, goes_on());
                let news = target.unit().await;
                assert_eq!(news, ["0 a", "0 b is gone", "0 c is gone"]);
                assert_eq!(target.differences(), [""; 0]);
            }
            // There are more shards over there now.
            let mut target = has_ended(3, |its| its).await;
            assert_eq!(target.agree().await, Ok(Sends::Everything));
            // That was before this node was started again.
            let mut target = has_ended(1, |its| its).await;
            target.hello.past = Some(past(run + 1, changes()));
            assert_eq!(target.agree().await, Ok(Sends::Everything));
            // These are too many to remember their names.
            let mut target = has_ended(1, |its| its).await;
            for n in 0..15_000 {
                write(&shard, &format!("{n:0100}"));
            }
            assert_eq!(target.agree().await, Ok(Sends::Everything));
            // Nobody knows whether this one had anything at all.
            let mut target = Target::new(&ctx, 0, 1);
            target.hello.past = Some(past(run, changes()));
            assert_eq!(target.agree().await, Ok(Sends::Everything));
        });
    }

    /// One of its replicas has its place now. They can only differ in what that one has not confirmed.
    #[test]
    fn an_old_primary_remembers_what_its_replicas_may_lack() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let shard = shard_of(ctx.clone());
            let map = ctx.cluster.clone().unwrap();
            let lacks = |target: (u32, u32), its| {
                let its = Past::new(shard.replication.run(), vec![(0, its)]);
                let store = shard.store();
                let changed = changed_since(&shard, &mut store.borrow_mut(), target, &its)?;
                let keys = changed.iter().flat_map(|(_, keys)| keys.iter());
                let mut keys: Vec<Vec<u8>> = keys.map(|(_, key)| key.to_vec()).collect();
                keys.sort_unstable();
                Some(keys)
            };
            for command in ["SET a 1", "SET b 1", "SET c 1", "SET d 1"] {
                send(&ctx, command);
            }
            // The slots of `a` and `c` are odd.
            let [mut even, mut odd] = [0, 1].map(|target| Target::new(&ctx, target, 2));
            for target in [&mut even, &mut odd] {
                assert_eq!(target.connect().await, Ok(false));
                target.unit().await;
            }
            send(&ctx, "SET a 2");
            send(&ctx, "SET b 2");
            assert_eq!(even.changes().await, ["0 b"]);
            until(|| SESSIONS.with_borrow(|sessions| sessions[0].done.get().unwrap().0 == 6)).await;
            send(&ctx, "SET c 2");
            send(&ctx, "SET d 2");
            assert_eq!(lacks((0, 2), 8), None, "it is no replica of that one");

            map.fail_over(PRIMARY, REPLICA, None).unwrap();
            assert!(end_all(Monotonic::ZERO));
            for its in [6, 8] {
                assert_eq!(lacks((0, 2), its), Some(vec![b"d".to_vec()]));
            }
            for its in [4, 8] {
                let keys = Some(vec![b"a".to_vec(), b"c".to_vec()]);
                assert_eq!(lacks((1, 2), its), keys);
            }
            // It has said before that it had more.
            assert_eq!((lacks((0, 2), 5), lacks((1, 2), 3)), (None, None));
            // It has another number of shards now, so it was started again.
            assert_eq!((lacks((0, 1), 8), lacks((1, 3), 8)), (None, None));
            // These are too many to remember their names, but they are all for the first one.
            for n in 0..15_000 {
                write(&shard, &format!("{{b}}{n:0100}"));
            }
            assert_eq!(lacks((0, 2), 8), None);
            assert!(lacks((1, 2), 8).is_some());
            forget_all();
            assert_eq!(lacks((1, 2), 8), None);
        });
    }

    #[test]
    fn a_shard_takes_nothing_but_the_names_of_keys() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let (_guard, log) = begin_log();
            has(&ctx, 5);
            let mut target = Target::new(&ctx, 0, 1);
            target.hello.past = Some(past(9, 5));
            let name = |db| {
                let mut name = Vec::new();
                wire::gone(&mut name, db, b"a");
                name
            };
            let block = |len: usize, words: &[u8]| [&(len as u64).to_le_bytes(), words].concat();
            let mut emptied = Vec::new();
            wire::emptied(&mut emptied, 0);
            let wrong = [
                block(MOST_NAMES + 1, &name(0)),
                block(name(0).len(), &name(ctx.databases)),
                block(emptied.len(), &emptied),
                block(2, b"\x02\x00"),
            ];
            for (refused, words) in (1..).zip(wrong) {
                let (hello, preamble) = (target.hello.to_bytes(), target.hello.preamble);
                let (mut stream, _) = begin(&ctx, preamble, &hello).await;
                stream.write_all(&words).await.unwrap();
                // It does not wait for more of this.
                let read = timeout(PATIENCE / 2, stream.read(&mut [0; 1])).await;
                let read = read.expect("it goes on").unwrap_or(0);
                assert_eq!(read, 0, "{words:?}");
                let log = log.text();
                let warnings = log.matches("is over before it has begun").count();
                assert_eq!(warnings, refused, "{log}");
            }
        });
    }

    #[test]
    fn a_shard_remembers_for_a_while_how_far_somebody_is() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let replication = ctx.replication.clone().unwrap();
            send(&ctx, "SET a 1");
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let is_alone = || {
                SESSIONS.with_borrow(|sessions| {
                    let [session] = &sessions[..] else {
                        panic!("{} sessions", sessions.len());
                    };
                    session.alone_since.get().is_some()
                })
            };
            for goes_on in [true, false] {
                assert!(!is_alone());
                tidy(replication.now().saturating_add(2 * MEMORY));
                target.stream = None;
                until(is_alone).await;
                let since = replication.now();
                tidy(since.saturating_add(MEMORY / 2));
                assert!(is_alone());
                if !goes_on {
                    tidy(since.saturating_add(MEMORY));
                    assert!(SESSIONS.with_borrow(Vec::is_empty));
                    let store = this_shards_store(&ctx);
                    until(|| store.borrow().followers() == 0).await;
                }
                assert_eq!(target.connect().await, Ok(goes_on));
                send(&ctx, "SET b 1");
                target.unit().await;
            }

            // It is the same if this node has ended the connection itself.
            assert!(!is_alone());
            until(|| SESSIONS.with_borrow(|sessions| sessions[0].done.get().is_some())).await;
            assert!(end_all(replication.now()));
            assert!(is_alone());
            assert_eq!(target.connect().await, Ok(true));

            // It may not have everything yet when the connection breaks. Then a table can't be sent again.
            target.hello.session = None;
            target.connect().await.unwrap();
            while !target.take_next().await {}
            assert_eq!(target.connect().await, Ok(false));
        });
    }

    #[test]
    fn whatever_happens_a_replica_has_the_same_in_the_end() {
        static WENT_ON: AtomicUsize = AtomicUsize::new(0);
        static PARTS: AtomicUsize = AtomicUsize::new(0);
        for seed in 1..=4 {
            on_a_shard(one_of_two(PRIMARY), move |ctx| async move {
                let mut clients = Clients::new(&ctx, seed, seed % 2 == 0);
                for _ in 0..1_000 {
                    clients.write();
                }
                // Nobody changes these.
                for n in 0..2_000 {
                    assert_eq!(run(&ctx, n % 2, &format!("SET {n} {n}")), Some(true));
                }
                let clients = Rc::new(RefCell::new(clients));
                let writing = Rc::clone(&clients);
                let writing = spawn_local(async move {
                    loop {
                        writing.borrow_mut().write();
                        yield_now().await;
                    }
                });
                let below = |limit| clients.borrow_mut().below(limit);
                let mut target = Target::new(&ctx, 0, 1);
                for _ in 0..12 {
                    if target.connect().await.unwrap() {
                        WENT_ON.fetch_add(1, Ordering::Relaxed);
                    }
                    for _ in 0..below(5) {
                        target.unit().await;
                    }
                    // It breaks in the middle of a unit, or before the shard hears that this one has arrived.
                    for _ in 0..below(10) {
                        if target.take_next().await {
                            break;
                        }
                    }
                    // Sometimes the next one is there before the shard notices it.
                    if below(2) == 0 {
                        target.stream = None;
                    }
                }
                writing.abort();
                let _ = writing.await;
                assert_eq!(clients.borrow().refused, 0);
                target.connect().await.unwrap();
                let changes = this_shards_store(&ctx).borrow().changes();
                while target.position != changes.load(Ordering::Relaxed) {
                    target.unit().await;
                }
                assert_eq!(target.differences(), [""; 0], "seed {seed}");
                assert!(clients.borrow().may_flush || target.contents().len() >= 2_000);
                PARTS.fetch_add(target.parts, Ordering::Relaxed);
            });
        }
        assert!(WENT_ON.load(Ordering::Relaxed) > 0);
        let parts = PARTS.load(Ordering::Relaxed);
        assert!(parts > 20, "{parts}");
    }

    #[test]
    fn of_a_large_collection_only_what_has_changed_is_sent() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let elements =
                |form: fn(u32) -> String| (0..2_000).map(form).collect::<Vec<_>>().join(" ");
            for (command, form) in [
                (
                    "HSET a",
                    (|n| format!("field-{n} some-text")) as fn(u32) -> String,
                ),
                ("SADD b", |n| format!("member-{n}")),
                ("ZADD c", |n| format!("1.5 member-{n}")),
                ("RPUSH d", |n| format!("element-{n}")),
            ] {
                send(&ctx, &format!("{command} {}", elements(form)));
            }
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            assert_eq!(target.unit().await, ["0 a", "0 b", "0 c", "0 d"]);

            let before = target.decoder.taken();
            for command in [
                "HSET a field-5 other-text new 1",
                "HDEL a field-6",
                "SADD b new",
                "SREM b member-6",
                "ZADD c 2.5 member-5 3.5 new",
                "ZPOPMIN c",
                "LPOP d 3",
                "RPUSH d new",
            ] {
                send(&ctx, command);
            }
            let parts = ["a", "b", "c", "d"].map(|key| format!("0 {key} in part"));
            assert_eq!(target.changes().await, parts);
            let bytes = target.decoder.taken() - before;
            assert!(bytes < 500, "{bytes}");
            assert_eq!(target.differences(), [""; 0]);

            // This unit has arrived, but the connection breaks before the shard has heard of it. It sends the same again, and
            // nothing else. But it does not know which elements the list has there, so it sends all of them.
            send(&ctx, "HSET a field-7 other-text");
            send(&ctx, "RPOP d");
            while !target.take_next().await {}
            target.stream = None;
            send(&ctx, "HSET a field-8 other-text");
            send(&ctx, "LPUSH d new");
            assert_eq!(target.connect().await, Ok(true));
            target.news.clear();
            assert_eq!(target.changes().await, ["0 a in part", "0 d"]);
            assert_eq!(target.differences(), [""; 0]);
            send(&ctx, "LPUSH d new");
            assert_eq!(target.changes().await, ["0 d in part"]);
            assert_eq!(target.differences(), [""; 0]);

            // For a new session, it does not matter what the other shard has done with it meanwhile.
            send(&ctx, "HSET a field-9 other-text");
            let own = Own {
                run: ctx.replication.clone().unwrap().run(),
                index: 0,
            };
            target.hello.session = None;
            target.hello.past = Some(own.at(target.position));
            let has = own.now(&this_shards_store(&ctx).borrow());
            assert_eq!(target.agree().await, Ok(Sends::Difference(has)));
            assert_eq!(target.changes().await, ["0 a"]);
            send(&ctx, "HSET a field-10 other-text");
            assert_eq!(target.changes().await, ["0 a in part"]);
            assert_eq!(target.differences(), [""; 0]);

            // Its time is up, but it is there until the other shard hears that it is gone.
            send(&ctx, "PEXPIRE a 5");
            std::thread::sleep(Duration::from_millis(10));
            assert_eq!(target.changes().await, ["0 a in part"]);
            send(&ctx, "DEL a");
            assert_eq!(target.changes().await, ["0 a is gone"]);

            // The other shard can see that it has lost something.
            let lost = target
                .store
                .change_object(0, b"b", None, |value| match value {
                    CollVal::Set(set) => set.remove(b"member-11"),
                    _ => false,
                });
            assert!(lost);
            send(&ctx, "SADD b another");
            let part = loop {
                if let Some(Message::Change(Change::Part(_, part))) = target.message().await {
                    break part;
                }
            };
            assert!(!part.apply(&mut target.store, 0));
        });
    }

    /// What is sent of a key can be from a while ago. If its time is up by now, a command may have given it another deadline in
    /// time. Only that is news for a replica then, so it has to have the rest. (Here, these commands go by another clock, so
    /// that nobody has to wait.)
    #[test]
    fn a_replica_also_gets_what_is_about_to_go() {
        fn set_deadline(ctx: &ServerContext, now: u64, deadline: u64) {
            let store = this_shards_store(ctx);
            store.borrow_mut().rmw(0, b"a", UnixMillis(now), |entry| {
                assert!(matches!(entry, RmwEntry::Occupied(_)));
                RmwStep {
                    action: RmwAction::Keep,
                    expire: ExpireWrite::Set(UnixMillis(deadline)),
                    reply: (),
                }
            });
        }

        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let fields: Vec<String> = (0..200).map(|n| format!("field-{n} 1")).collect();
            let begin = || {
                send(&ctx, &format!("HSET a {}", fields.join(" ")));
                set_deadline(&ctx, 0, 1_000);
            };
            begin();
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            assert_eq!(target.unit().await, ["0 a"], "with its table");
            set_deadline(&ctx, 500, u64::MAX / 2);
            assert_eq!(target.changes().await, ["0 a in part"]);
            assert_eq!(target.differences(), [""; 0]);

            send(&ctx, "DEL a");
            begin();
            assert_eq!(target.changes().await, ["0 a"], "because it is new");
            set_deadline(&ctx, 500, u64::MAX / 2);
            assert_eq!(target.changes().await, ["0 a in part"]);
            assert_eq!(target.differences(), [""; 0]);

            // Whoever only gets some slots always gets whole keys, so this can wait until there is a new deadline.
            set_deadline(&ctx, 500, 1_000);
            let map = ctx.cluster.clone().unwrap();
            map.give_slots(&[0], REPLICA).unwrap();
            map.set_committed_epoch(5);
            map.move_slots(&[(&[15495], None, REPLICA)]).unwrap();
            let mut target = Target::new(&ctx, 0, 1).wants(&[15495], 5);
            target.connect().await.unwrap();
            assert_eq!(target.unit().await, [""; 0]);
            set_deadline(&ctx, 500, 2_000);
            assert_eq!(target.changes().await, ["0 a is gone"]);
            set_deadline(&ctx, 500, u64::MAX / 2);
            assert_eq!(target.changes().await, ["0 a"]);
            assert_eq!(target.differences(), [""; 0]);
        });
    }

    #[test]
    fn what_changes_while_much_is_on_its_way_is_sent_again() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            // Together, that is more than the connection can hold.
            let value = "x".repeat(100_000);
            for n in 0..300 {
                send(&ctx, &format!("SET {n} {value}"));
            }
            for _ in 0..5 {
                assert!(!target.take_next().await);
            }
            for command in ["SET 0 after", "DEL 1"] {
                send(&ctx, command);
            }
            let news = target.unit().await;
            assert_eq!((news.len(), &*news[1]), (302, "0 0"));
            assert_eq!(target.differences(), [""; 0]);
        });
    }

    #[test]
    fn a_large_value_that_changes_all_the_time_is_in_each_unit_once() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let its = ctx.clone();
            let writing = spawn_local(async move {
                loop {
                    // This is more than what may be looked up in one go.
                    send(&its, &format!("SETRANGE a {MOST_AT_ONCE} x"));
                    // And these are just enough for the first go.
                    for key in ["b", "c"] {
                        send(&its, &format!("SETRANGE {key} {} x", STEP / 2));
                    }
                    yield_now().await;
                }
            });
            for _ in 0..3 {
                let news = timeout(LONG, target.changes()).await;
                assert_eq!(news.expect("there is no end"), ["0 a", "0 b", "0 c"]);
            }
            writing.abort();
        });
    }

    #[test]
    fn a_unit_ends_although_more_changes_than_can_be_sent() {
        /// Together, that is more than what may be looked up in one go.
        const KEYS: usize = 40;
        const SIZE: usize = MOST_AT_ONCE / 32;
        /// So many keys change with each step.
        const CHANGES: u64 = KEYS as u64 + 2;
        const FIELDS: usize = 2_000;
        /// So many more the hash gets, which is less than a quarter of them.
        const NEW: u64 = 400;

        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let fields: Vec<_> = (0..FIELDS).map(|n| format!("{n} 0")).collect();
            send(&ctx, &format!("HSET hash {}", fields.join(" ")));
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let changes = this_shards_store(&ctx).borrow().changes();
            let before = changes.load(Ordering::Relaxed);
            let its = ctx.clone();
            let writing = spawn_local(async move {
                for step in 1_u64.. {
                    // After each step all of them end with its number, and the last key is there after every second one.
                    for key in 0..KEYS {
                        send(&its, &format!("SETRANGE {key} {SIZE} {step}"));
                    }
                    let last = if step % 2 == 1 {
                        "SET last 1"
                    } else {
                        "DEL last"
                    };
                    send(&its, last);
                    send(&its, &format!("HSET hash new-{} {step}", step % NEW));
                    yield_now().await;
                }
            });
            for _ in 0..2 {
                let (mut has_spoken, begun) = (false, target.time);
                while !target.take_next().await {
                    let rounds = target.news.iter().filter(|news| *news == "0 0").count();
                    assert!(rounds <= 4, "there is no end");
                    if rounds == 4 && !has_spoken {
                        // It says once in a while how far it is. That comes too late for this unit.
                        has_spoken = true;
                        let ack = Ack {
                            position: target.position,
                            time: begun.saturating_add(SIGN_OF_LIFE),
                            left: 0,
                            is_in_contact: true,
                        };
                        let stream = target.stream.as_mut().unwrap();
                        stream.write_all(&ack.to_bytes()).await.unwrap();
                    }
                }
                assert!(has_spoken, "less than four rounds were enough");
                // This is what there was after one of the steps.
                let changes = target.position - before;
                let step = changes / CHANGES;
                assert_eq!(changes % CHANGES, 0);
                // Its turn came four times. But until the last time, it had changed again by then.
                let of_hash = target.news.iter().filter(|news| news.contains("hash"));
                assert_eq!(of_hash.collect::<Vec<_>>(), ["0 hash in part"]);
                let hash = target.store.peek(0, b"hash").unwrap().as_coll_val();
                let Some(CollVal::Hash(hash)) = hash else {
                    panic!("{hash:?}");
                };
                let (number, last) = (step.to_string(), format!("new-{}", step % NEW));
                assert_eq!(hash.get(last.as_bytes()), Some(number.as_bytes()));
                assert_eq!(hash.len(), FIELDS + step.min(NEW) as usize);
                let contents = target.contents();
                for key in 0..KEYS {
                    let (_, value) = &contents[&(0, key.to_string().into_bytes())];
                    assert!(value.ends_with(format!("\0{step}").as_bytes()), "{key}");
                }
                let has_last = contents.contains_key(&(0, b"last".to_vec()));
                assert_eq!(has_last, step % 2 == 1);
                target.confirm().await;
            }
            writing.abort();
            let _ = writing.await;
            while target.position != changes.load(Ordering::Relaxed) {
                target.unit().await;
            }
            assert_eq!(target.differences(), [""; 0]);
        });
    }

    #[test]
    fn a_shard_whose_clients_are_busy_sends_more_at_once() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let value = "x".repeat(STEP);
            for n in 0..200 {
                send(&ctx, &format!("SET {n} {value}"));
            }
            let (turns, _clients) = busy_clients();
            assert_eq!(target.changes().await.len(), 200);
            // With two values in each step and two steps after each turn, it would be 50.
            assert!(turns.get() < 30, "{turns:?}");
        });
    }

    #[test]
    fn only_the_last_connection_of_a_shard_counts() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            send(&ctx, "SET a 1");
            let mut first = Target::new(&ctx, 0, 1);
            first.connect().await.unwrap();
            first.unit().await;
            let mut second = Target::new(&ctx, 0, 1);
            second.hello.session = first.hello.session.clone();
            send(&ctx, "SET b 1");
            assert_eq!(second.connect().await, Ok(true));
            assert_eq!(second.changes().await, ["0 b"]);
            while first.message().await.is_some() {}
            let replication = ctx.replication.as_ref().unwrap();
            assert_eq!(replication.replicas().len(), 1);
        });
    }

    #[test]
    fn everybody_can_see_how_far_a_replica_is() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let replication = ctx.replication.clone().unwrap();
            replication.set_head(0, this_shards_store(&ctx).borrow().changes());
            send(&ctx, "SET a 1");
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            assert_eq!(replication.replicas()[0].node(), REPLICA);
            assert_eq!(replication.count_up_to_date(), 0);
            let has_everything = || replication.count_up_to_date() == 1;
            target.go_on_until(has_everything).await;

            // A client waits until what it has written is on the replica.
            send(&ctx, "SET b 1");
            let waiter = replication.wait_for_acks();
            assert_eq!(waiter.count(), 0);
            target.go_on_until(|| waiter.count() == 1).await;

            target.stream = None;
            until(|| replication.replicas().is_empty()).await;
            assert_eq!(target.connect().await, Ok(true));
            assert_eq!(waiter.count(), 1, "it is known how far it was");
        });
    }

    #[test]
    fn no_unit_ends_in_the_middle_of_a_transaction() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let transaction = locks::take(LockSet::whole(Access::Write)).await;
            send(&ctx, "SET a 1");
            // Until it is over, the shard only says that it is still there.
            let message = target.message().await;
            assert!(matches!(message, Some(Message::Ping(1))), "{message:?}");
            send(&ctx, "SET b 1");
            drop(transaction);
            assert_eq!(target.changes().await, ["0 a", "0 b"]);
        });
    }

    /// This node is about to give its place away, so nobody may write any more, and somebody already waits until that is over.
    #[test]
    fn a_unit_does_not_wait_for_those_who_wait() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            send(&ctx, "SET a 1");
            let _nobody_writes = locks::take(LockSet::whole(Access::Read)).await;
            let _waits = locks::take(LockSet::whole(Access::Write));
            assert_eq!(target.changes().await, ["0 a"]);
        });
    }

    #[test]
    fn every_shard_gets_its_own_keys() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            for n in 0..1_000 {
                send(&ctx, &format!("SET {n} 1"));
            }
            let mut targets = [0, 1, 2].map(|target| Target::new(&ctx, target, 3));
            let mut keys = 0;
            for (i, target) in (0..).zip(&mut targets) {
                target.connect().await.unwrap();
                target.unit().await;
                let contents = target.contents();
                assert!(contents.keys().all(|(_, key)| key_slot(key) % 3 == i));
                keys += contents.len();
            }
            assert_eq!(keys, 1_000);
            // All of them are one replica.
            assert_eq!(ctx.replication.as_ref().unwrap().replicas().len(), 1);

            // This is in the slot 15495, and that in the slot 7365. Both belong to the first one.
            for command in ["SET a 1", "SET c 1"] {
                send(&ctx, command);
            }
            assert_eq!(targets[0].changes().await, ["0 a", "0 c"]);
            for target in &mut targets[1..] {
                assert_eq!(target.unit().await, [""; 0]);
            }
        });
    }

    #[test]
    fn slots_are_copied_until_they_have_moved() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            // These have the slots 15495, 3300, 7365 and 11298.
            for command in ["SET a 1", "SET b 1", "SET c 1", "SET d 1"] {
                send(&ctx, command);
            }
            let slots = |slots: &[u16], as_of| Wants::Slots {
                slots: slots.iter().copied().collect(),
                as_of,
            };
            let mut target = Target::new(&ctx, 0, 1);
            target.hello.wants = slots(&[3300, 15495], 7);
            // Nobody gets slots that are not about to move there.
            let map = ctx.cluster.clone().unwrap();
            let why = "as far as this node knows, not all of these slots are about to move there";
            assert_eq!(target.connect().await, Err(why.to_owned()));
            map.give_slots(&[0], REPLICA).unwrap();
            map.set_committed_epoch(5);
            map.move_slots(&[(&[3300], None, REPLICA)]).unwrap();
            assert_eq!(target.connect().await, Err(why.to_owned()));
            map.set_committed_epoch(7);
            map.move_slots(&[(&[15495], None, REPLICA)]).unwrap();
            assert_eq!(target.connect().await, Ok(false));
            assert_eq!(target.unit().await, ["0 a", "0 b"]);
            let replication = ctx.replication.as_ref().unwrap();
            assert!(replication.replicas().is_empty(), "it is no replica");

            // These always come as a whole.
            let fields: Vec<String> = (0..200).map(|n| format!("field-{n} 1")).collect();
            send(&ctx, &format!("HSET {{b}} {}", fields.join(" ")));
            assert_eq!(target.changes().await, ["0 {b}"]);
            send(&ctx, "HSET {b} field-0 2");
            assert_eq!(target.changes().await, ["0 {b}"]);

            // One of them has moved. What this node does with its keys from now on is nothing to the new owner.
            map.give_slots(&[15495], REPLICA).unwrap();
            for command in ["DEL a", "SET b 2", "SET c 2"] {
                send(&ctx, command);
            }
            assert_eq!(target.changes().await, ["0 b"]);
            assert_eq!(target.connect().await, Err(why.to_owned()));
            target.hello.wants = slots(&[3300], 7);
            assert_eq!(target.connect().await, Ok(true));

            // This was the last one, so nobody will come back. But at a switch the other node has to say that it knows it.
            replication.unsettle([3300].into_iter().collect());
            map.give_slots(&[3300], REPLICA).unwrap();
            // If nothing is new, there is a unit every second.
            for _ in 0..3 {
                target.unit().await;
            }
            replication.settle();
            while target.message().await.is_some() {}
            until(|| SESSIONS.with_borrow(Vec::is_empty)).await;
        });
    }

    /// A shard of the other node can have several copies here, each for the slots that began to move at about the same time.
    #[test]
    fn a_copy_of_slots_is_good_for_nothing_else() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            for command in ["SET a 1", "SET b 1", "SET c 1"] {
                send(&ctx, command);
            }
            let (a, b, c) = (15495, 3300, 7365);
            let map = ctx.cluster.clone().unwrap();
            map.give_slots(&[0], REPLICA).unwrap();
            let begin = |slots: &[u16], since| {
                map.set_committed_epoch(since);
                map.move_slots(&[(slots, None, REPLICA)]).unwrap();
            };
            begin(&[a], 5);
            let mut first = Target::new(&ctx, 0, 1).wants(&[a], 5);
            assert_eq!(first.connect().await, Ok(false));
            assert_eq!(first.unit().await, ["0 a"]);

            // The next one has nothing to do with it.
            begin(&[b, c], 6);
            let mut second = Target::new(&ctx, 0, 1).wants(&[b], 6);
            assert_eq!(second.connect().await, Ok(false));
            assert_eq!(second.unit().await, ["0 b"]);
            send(&ctx, "SET a 2");
            assert_eq!(first.changes().await, ["0 a"]);

            // Nobody has sent the keys of the other slot in this session.
            let mut second = second.wants(&[b, c], 6);
            assert_eq!(second.connect().await, Ok(false));
            assert_eq!(second.unit().await, ["0 b", "0 c"]);

            // Somebody calls one of them off and begins again. In between, the other node did not listen.
            map.keep_slots(&[c]);
            begin(&[c], 8);
            let mut second = second.wants(&[b, c], 6);
            let why = "as far as this node knows, not all of these slots are about to move there";
            assert_eq!(second.connect().await, Err(why.to_owned()));
            let mut second = second.wants(&[b, c], 8);
            assert_eq!(second.connect().await, Ok(false));
            assert_eq!(second.unit().await, ["0 b", "0 c"]);

            // If this node becomes a replica of that one, it does not know what the other one lacks of all the rest.
            let all: Vec<u16> = (0..CLUSTER_SLOTS).collect();
            map.give_slots(&all, REPLICA).unwrap();
            map.set_primary(PRIMARY, REPLICA).unwrap();
            assert!(!end_all(Monotonic::ZERO));
            let shard = shard_of(ctx.clone());
            let its = Past::new(shard.replication.run(), vec![(0, 100)]);
            let (store, target) = (shard.store(), (0, 1));
            assert!(changed_since(&shard, &mut store.borrow_mut(), target, &its).is_none());
        });
    }

    /// Until the other node has heard that a slot is there, it takes the word of this one for its keys.
    #[test]
    fn nobody_empties_a_slot_that_has_moved() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let map = ctx.cluster.clone().unwrap();
            map.give_slots(&[0], REPLICA).unwrap();
            map.set_committed_epoch(7);
            map.move_slots(&[(&[3300, 15495], None, REPLICA)]).unwrap();
            let empty = || this_shards_store(&ctx).borrow_mut().flush_db(0);
            for command in ["SET a 1", "SET b 1"] {
                send(&ctx, command);
            }
            let mut target = Target::new(&ctx, 0, 1).wants(&[3300, 15495], 7);
            assert_eq!(target.connect().await, Ok(false));
            assert_eq!(target.unit().await, ["0 a", "0 b"]);
            empty();
            send(&ctx, "SET a 2");
            assert_eq!(target.changes().await, ["0 a", "0 is empty"]);

            map.give_slots(&[15495], REPLICA).unwrap();
            empty();
            while target.message().await.is_some() {}
            // It still has to hear that nothing is left of the other one.
            let mut target = target.wants(&[3300], 7);
            assert_eq!(target.connect().await, Ok(false));
            assert!(target.unit().await.is_empty());
        });
    }

    #[test]
    fn nobody_gets_anything_from_a_replica() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.connect().await.unwrap();
            target.unit().await;
            let map = ctx.cluster.clone().unwrap();
            map.fail_over(PRIMARY, REPLICA, None).unwrap();
            end_all(Monotonic::ZERO);
            while target.message().await.is_some() {}
            let why = format!("this node is a replica of {REPLICA} itself");
            assert_eq!(target.connect().await, Err(why));
        });
    }

    /// How much this node says that it has of the one with the id `node`.
    async fn copy_of(node: &str, ctx: &ServerContext) -> Option<Point> {
        let of = node.to_owned();
        let question = Question::CopyOf {
            asked: REPLICA.to_owned(),
            of,
        };
        let question = question.to_bytes();
        let (_, answer) = begin(ctx, Preamble::QUESTION, &question).await;
        let has = Has::from_bytes(&answer).unwrap();
        assert_eq!(
            has.is_leaving,
            ctx.replication.as_ref().unwrap().is_leaving()
        );
        has.copy
    }

    #[test]
    fn a_replica_says_how_much_it_has_of_its_primary() {
        on_a_shard(one_of_two(REPLICA), |ctx| async move {
            assert_eq!(copy_of(PRIMARY, &ctx).await, None);
            let link = link_to_primary(&ctx);
            link.begin();
            link.set_run(5);
            assert_eq!(copy_of(PRIMARY, &ctx).await, None, "not everything yet");
            link.complete(7, ctx.replication.as_ref().unwrap().now());
            let point = Some(Point {
                run: 5,
                position: 7,
            });
            assert_eq!(copy_of(PRIMARY, &ctx).await, point);
            assert_eq!(copy_of(REPLICA, &ctx).await, None);
            drop(link);
            assert_eq!(copy_of(PRIMARY, &ctx).await, point, "it keeps that");
            let _leaving = ctx.replication.as_ref().unwrap().leave();
            assert_eq!(copy_of(PRIMARY, &ctx).await, point, "and says so");

            // Now it has data of its own.
            let map = ctx.cluster.clone().unwrap();
            map.fail_over(PRIMARY, REPLICA, None).unwrap();
            assert_eq!(copy_of(PRIMARY, &ctx).await, None);
        });
    }

    /// Why it can't have a copy of the node.
    async fn refusal(Target { ctx, hello, .. }: &Target) -> Refusal {
        let (_, answer) = begin(ctx, hello.preamble, &hello.to_bytes()).await;
        let answer = Answer::from_bytes(&answer).unwrap();
        assert_eq!(answer.sources, 1);
        answer.outcome.unwrap_err()
    }

    #[test]
    fn a_node_that_does_not_know_its_place_yet_says_so() {
        let mut ctx = one_of_two(PRIMARY);
        ctx.raft = Some(RaftHandle::for_test(NodeId(1), None));
        on_a_shard(ctx, |ctx| async move {
            let replication = ctx.replication.clone().unwrap();
            let said = || replication.last_hello(REPLICA).map(|(_, has)| has);
            let target = || Target::new(&ctx, 0, 1);
            let of_slots = refusal(&target().wants(&[5], 1)).await;
            assert!(!of_slots.is_up, "{of_slots:?}");
            assert_eq!(said(), None);
            // Until then, it wants to know from its replicas how much they have.
            for position in [7, 8] {
                let mut target = target();
                target.hello.has.copy = Some(Point { run: 5, position });
                let refusal = refusal(&target).await;
                assert!(!refusal.is_up, "{refusal:?}");
                assert_eq!(said(), Some(target.hello.has));
            }
            // But this one means somebody else.
            let last = said();
            let mut target = target();
            target.hello.asked = REPLICA.to_owned();
            assert!(!self::refusal(&target).await.is_up);
            assert_eq!(said(), last);
        });
    }

    #[test]
    fn a_node_does_not_answer_for_another_one_that_had_its_address() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            target.hello.asked = "c".repeat(40);
            let refusal = refusal(&target).await;
            assert_eq!(refusal.why, format!("this is another node, {PRIMARY}"));
            // So nobody takes this for a sign of life of the right one.
            assert!(!refusal.is_up);

            let (asked, of) = (target.hello.asked.clone(), REPLICA.to_owned());
            let question = Question::CopyOf { asked, of }.to_bytes();
            let (_, answer) = begin(&ctx, Preamble::QUESTION, &question).await;
            assert_eq!(Has::from_bytes(&answer), None);
            assert!(answer.is_empty());

            target.hello.asked = PRIMARY.to_owned();
            assert_eq!(target.connect().await, Ok(false));
        });
    }

    #[test]
    fn a_primary_that_is_cut_off_still_gives_its_replicas_what_it_has() {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        on_a_shard(ctx, |ctx| async move {
            let mut target = Target::new(&ctx, 0, 1);
            assert_eq!(target.connect().await, Ok(false));
            target.unit().await;
            let replication = ctx.replication.as_ref().unwrap();
            let its = replication.replicas().pop().unwrap();
            until(|| its.age(replication.now()).is_some()).await;
            let last = target.time;

            send(&ctx, "SET a 1");
            raft.cut_off_for_test(true);
            target.is_in_doubt = true;
            let refusal = refusal(&Target::new(&ctx, 0, 1)).await;
            let why = "this node has no contact with the majority of the cluster";
            assert_eq!((refusal.why.as_str(), refusal.is_up), (why, false));
            assert!(replication.last_hello(REPLICA).is_none(), "it is up");
            // Nothing can change any more. Who has a connection already still gets what has changed until now.
            assert_eq!(run(&ctx, 0, "SET b 1"), None);
            assert_eq!(target.changes().await, ["0 a"]);

            // That also goes for somebody who is slow.
            let shard = Shard {
                inbox: build_inboxes(1).0,
                index: 0,
                persist: None,
                map: ctx.cluster.clone().unwrap(),
                replication: ctx.replication.clone().unwrap(),
                security: None,
                ctx: ctx.clone(),
            };
            spawn_local(contact::run(Rc::new(shard)));
            let end = replication.now().saturating_add(Duration::from_secs(3));
            while replication.now() < end {
                assert!(target.unit().await.is_empty());
                // But nobody knows whether that is all there is by now.
                assert_eq!(target.as_of, last);
            }

            // It has kept its place, and goes on.
            raft.cut_off_for_test(false);
            send(&ctx, "SET c 1");
            assert_eq!(target.changes().await, ["0 c"]);
            target.is_in_doubt = false;
            target.unit().await;
        });
    }

    #[test]
    fn a_shard_says_why_somebody_gets_nothing() {
        let ctx = one_of_two(PRIMARY);
        let hello = Target::new(&ctx, 0, 1).hello;
        let map = ctx.cluster.clone().unwrap();
        let source = Source {
            inbox: build_inboxes(1).0,
            index: 0,
            map: Arc::clone(&map),
            replication: ctx.replication.clone().unwrap(),
            ctx,
        };
        let says = |change: fn(&mut Hello)| {
            let mut hello = hello.clone();
            change(&mut hello);
            source.check(&hello).err().unwrap_or_default()
        };
        assert_eq!(says(|_| ()), "");
        assert_eq!(says(|hello| hello.sources = 0), "");
        assert_eq!(says(|hello| hello.sources = 2), "this node has 1 shards");
        let databases = "this node has 16 databases";
        assert_eq!(says(|hello| hello.databases = 1), databases);
        let stranger = "this can't be a node of IronCache";
        assert_eq!(says(|hello| hello.preamble.version = 0), stranger);
        let too_many = says(|hello| hello.preamble.targets = MOST_SHARDS + 1);
        assert_eq!(too_many, stranger);
        let no_shards = "a node has at least one shard";
        assert_eq!(says(|hello| hello.preamble.targets = 0), no_shards);
        let nothing = "no shard of this node has these keys";
        assert_eq!(says(|hello| hello.preamble.k = 1), nothing);
        assert_eq!(says(|hello| hello.preamble.target = 1), nothing);
        let another = says(|hello| hello.node = PRIMARY.to_owned());
        let expected = "as far as aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa knows, the other node is not its replica";
        assert_eq!(another, expected);

        let one_slot = |hello: &mut Hello| {
            let slots = [5].into_iter().collect();
            hello.wants = Wants::Slots { slots, as_of: 0 };
        };
        let expected = "as far as this node knows, not all of these slots are about to move there";
        assert_eq!(says(one_slot), expected);
        assert_eq!(says(|_| ()), "");
        map.fail_over(PRIMARY, REPLICA, None).unwrap();
        let expected = "this node is a replica of bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb itself";
        assert_eq!(says(|_| ()), expected);
    }
}

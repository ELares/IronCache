// SPDX-License-Identifier: MIT OR Apache-2.0
//! The end of a connection that makes the copy.
//!
//! A shard has a connection to each shard of the other node that has keys for it ([`ironcache_repl::pairing`]). What
//! comes belongs to units ([`ironcache_repl::wire`]), and a unit is applied as a whole, so that clients see what the
//! other shard had at one moment. There are two exceptions, in which it is applied piece by piece as it comes: the
//! unit with which a copy begins, and one that is too large to be kept in memory. Clients can't read from the copy
//! until it is over ([`ironcache_repl::status::Replication::may_read`]).
//!
//! A copy does not have to begin from scratch if this shard was a replica of the same node as the other one before
//! ([`super::history`]).
//!
//! Of a large collection, often only a few elements come ([`ironcache_repl::part`]). If it turns out that the others are not
//! the same here as there, this shard connects again, and asks for all of it.
//!
//! What a node has to copy can change at any moment, for example if it is a primary now. So whatever changes the data
//! of the shard first looks at the slot map. That happens under a lock on the whole shard, which no client gets past.

use std::convert::Infallible;
use std::io;
use std::mem::take;
use std::rc::Rc;
use std::time::Duration;

use ironcache_cluster::SlotMap;
use ironcache_env::Monotonic;
use ironcache_protocol::key_slot;
use ironcache_raft_net::Trouble;
use ironcache_repl::pairing::Pairing;
use ironcache_repl::status::Link;
use ironcache_repl::wire::{
    self, Ack, Answer, Change, Decoder, Hello, Message, Past, Preamble, Refusal, Sends, Session,
    SlotSet, VERSION, Wants, Welcome,
};
use ironcache_runtime::SecureStream;
use ironcache_server::RaftHandle;
use ironcache_storage::{Keyspace as _, UnixMillis};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, ReadHalf, WriteHalf};
use tokio::sync::watch;
use tokio::task::{JoinSet, yield_now};
use tokio::time::sleep;

use super::history::{self, History, Mark, Marks};
use super::source::{self, MOST_NAMES};
use super::{
    MOST_SHARDS, PATIENCE, SIGN_OF_LIFE, STEP, Shard, TURN, closed, copy_of, dial, in_time,
    read_block, unix_now, unknown,
};
use crate::coordinator;
use crate::locks::{self, Access, Held, LockSet};
use crate::serve::ShardStoreImpl;
use crate::share::Share;

/// A unit of up to so many bytes is kept in memory until it is complete.
const MOST_KEPT: u64 = 8 * 1024 * 1024;

/// After so many signs of life that did not come, the other node is gone.
const SILENT: u32 = 10;

/// How long to wait before trying to connect again: this at first, and every time twice as long.
const SHORTEST_PAUSE: Duration = Duration::from_millis(100);
pub(super) const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// As long as this the log does not say that there is no connection. At first that is normal: if slots are about to move here,
/// the other node may hear of it a moment later than this one, and of nodes that start at the same time one is the first.
const QUIET: Duration = Duration::from_secs(1);

/// The same if this node had no room for what it wants to copy. Most likely it has none the next time either, and both nodes
/// go through all of that again.
const SHORTEST_PAUSE_WHEN_FULL: Duration = Duration::from_secs(1);
const LONGEST_PAUSE_WHEN_FULL: Duration = Duration::from_secs(300);

/// What this node copies.
#[derive(Debug, Clone)]
pub(super) enum What {
    /// Everything that its primary has.
    Everything {
        /// The id of that node.
        primary: Box<str>,
        /// The number of the role of this node (`SlotMap::role`). If that is another one, this is over.
        role: u64,
    },
    /// Slots that are about to move to this node, as long as they are.
    Slots {
        /// The id of the node that has them.
        owner: Box<str>,
        slots: SlotSet,
        /// The greatest number that a move of one of them had when this copy began. It is no good for a later move: there
        /// was a time in between in which this node did not listen.
        as_of: u64,
    },
}

impl What {
    /// The id of the node that has it.
    fn node(&self) -> &str {
        match self {
            What::Everything { primary, .. } => primary,
            What::Slots { owner, .. } => owner,
        }
    }

    /// Whether this node still has to copy it.
    fn is_wanted(&self, map: &SlotMap) -> bool {
        match self {
            What::Everything { role, .. } => map.role_number() == *role,
            What::Slots { slots, as_of, .. } => {
                slots.iter().any(|slot| is_arriving(map, slot, *as_of))
            }
        }
    }

    /// What to ask for.
    fn wants(&self, map: &SlotMap) -> Wants {
        match self {
            What::Everything { .. } => Wants::Everything,
            What::Slots { slots, as_of, .. } => {
                let as_of = *as_of;
                let left = slots.iter().filter(|&slot| is_arriving(map, slot, as_of));
                Wants::Slots {
                    slots: left.collect(),
                    as_of,
                }
            }
        }
    }

    /// How many slots are still about to move to this node ([`Ack::left`]).
    fn left(&self, map: &SlotMap) -> u32 {
        match self {
            What::Everything { .. } => 0,
            What::Slots { slots, as_of, .. } => {
                let left = slots.iter().filter(|&slot| is_arriving(map, slot, *as_of));
                left.count() as u32
            }
        }
    }

    /// Whether what happens to a key in `slot` is part of it.
    fn has(&self, map: &SlotMap, slot: u16) -> bool {
        match self {
            What::Everything { .. } => true,
            What::Slots { slots, as_of, .. } => slots.has(slot) && is_arriving(map, slot, *as_of),
        }
    }
}

/// Whether `slot` is about to move to this node, and a copy with this number is good for it.
pub(super) fn is_arriving(map: &SlotMap, slot: u16, as_of: u64) -> bool {
    map.arriving_since(slot).is_some_and(|since| since <= as_of)
}

/// Copy the part of `what` that belongs to this shard, until `stop` says that this is over, or the slot map. When this
/// returns, nothing of it is going on any more.
pub(super) async fn copy(shard: Rc<Shard>, what: What, mut stop: watch::Receiver<bool>) {
    // The other node says how many shards it has when somebody asks for the first of them.
    let mut sources = 0;
    loop {
        let pairing = Pairing::new(sources, shard.count());
        let streams = pairing.map_or(1, Pairing::sources_of_each);
        let stop_these = watch::Sender::new(false);
        let marks = Marks::new(streams);
        let mut running = JoinSet::new();
        for k in 0..streams {
            let stream = Stream {
                shard: Rc::clone(&shard),
                what: what.clone(),
                k,
                sources,
                stop: stop_these.subscribe(),
                session: None,
                marks: marks.clone(),
                has_begun: false,
                is_full: false,
                pause_when_full: SHORTEST_PAUSE_WHEN_FULL,
            };
            running.spawn_local(stream.run());
        }
        let mut other_count = None;
        let mut is_over = false;
        loop {
            tokio::select! {
                () = until(&mut stop), if !is_over => {
                    is_over = true;
                    stop_these.send_replace(true);
                }
                ended = running.join_next() => match ended {
                    None => break,
                    Some(Ok(Some(count))) => {
                        other_count = Some(count);
                        stop_these.send_replace(true);
                    }
                    Some(_) => {}
                }
            }
        }
        match other_count {
            Some(count) if !is_over => sources = count,
            _ => return,
        }
    }
}

/// Wait until this says that it is over.
async fn until(stop: &mut watch::Receiver<bool>) {
    // If there is nobody any more who could say so, it is over, too.
    let _ = stop.wait_for(|stop| *stop).await;
}

/// What one shard of the other node has for this one.
struct Stream {
    shard: Rc<Shard>,
    what: What,
    /// Which one of those shards of the other node that have keys for this one ([`Pairing::source`]).
    k: u32,
    /// How many shards the other node has. 0: this node does not know it yet.
    sources: u32,
    stop: watch::Receiver<bool>,
    /// This is what the other shard has sent with this session, up to that change.
    session: Option<(Session, u64)>,
    /// If this shard has all of it, others can go on with that later ([`history`]).
    marks: Marks,
    /// Whether anything of this copy may be here.
    has_begun: bool,
    /// This node has no room for all of it. A part of it is good for nothing, and as long as it is here, the clients of this
    /// node can't write anything, so it has to go. But the other node may be about to hand over the slots, because this one
    /// has said that it has everything. So nothing goes before that one has agreed to begin from scratch.
    is_full: bool,
    /// How long to wait after that, before this node tries it again.
    pause_when_full: Duration,
}

/// Why a connection is over.
enum End {
    /// Nobody needs it any more.
    Stopped,
    /// The other node has so many shards, and not as many as this one thought.
    OtherCount(u32),
    /// Something is wrong with it. The next one may be better.
    Broken(io::Error),
    /// This node has no room for all of it.
    Full,
    /// So it has removed what it had.
    GaveUp,
    /// The other shard was a copy of the same node, but nobody knows any more what this one has done since.
    Forgotten,
}

impl From<io::Error> for End {
    fn from(error: io::Error) -> Self {
        End::Broken(error)
    }
}

/// The other shard has agreed to send what this one wants.
struct Agreement {
    stream: SecureStream,
    /// This shard has asked for it after this time.
    asked_after: Monotonic,
    welcome: Welcome,
    pairing: Pairing,
    /// The number of the other shard.
    source: u32,
    /// Others can see here how far this copy is, if it is one of the primary.
    link: Option<Link>,
}

impl Stream {
    /// Connect again and again, until this is over. If the answer is a number, the other node has so many shards, and
    /// there have to be other streams.
    async fn run(mut self) -> Option<u32> {
        let mut pause = SHORTEST_PAUSE;
        let mut trouble = Trouble::default();
        // When it began to try this in vain.
        let mut in_vain_since = None;
        loop {
            let mut stop = self.stop.clone();
            let agreement = tokio::select! {
                biased;
                () = until(&mut stop) => return None,
                agreement = self.connect() => agreement,
            };
            let end = match agreement {
                Ok(agreement) => {
                    pause = SHORTEST_PAUSE;
                    trouble.end();
                    in_vain_since = None;
                    self.copy_from(agreement).await
                }
                Err(end) => {
                    let _ = in_vain_since.get_or_insert(self.shard.replication.now());
                    end
                }
            };
            let (shard, node) = (self.shard.index, self.what.node());
            let how_long = match end {
                End::Stopped => return None,
                End::OtherCount(count) => return Some(count),
                End::Broken(why) => {
                    let why = why.to_string();
                    let now = self.shard.replication.now();
                    let is_early = in_vain_since
                        .is_some_and(|since| now.saturating_duration_since(since) < QUIET);
                    if !is_early && trouble.note(&why, now) {
                        tracing::warn!(shard, node, %why, "ironcache: this shard can't copy from the other node now, and tries again");
                    }
                    let twice = LONGEST_PAUSE.min(2 * pause);
                    std::mem::replace(&mut pause, twice)
                }
                End::Full => {
                    self.is_full = true;
                    self.session = None;
                    continue;
                }
                End::Forgotten => {
                    // So it does not ask for that again, and gets everything from scratch.
                    let store = self.shard.store();
                    history::with(|history| history.forget(&mut store.borrow_mut()));
                    continue;
                }
                End::GaveUp => {
                    let pause = self.pause_when_full;
                    tracing::warn!(
                        shard,
                        node,
                        ?pause,
                        "ironcache: this node has no room for the slots that are about to move here: it is over maxmemory, and \
                         may not evict anything. It has removed what it had of them so far, and tries it again after a pause. \
                         The other node goes on with them"
                    );
                    self.pause_when_full = LONGEST_PAUSE_WHEN_FULL.min(2 * pause);
                    pause
                }
            };
            tokio::select! {
                () = until(&mut stop) => return None,
                () = sleep(how_long) => {}
            }
        }
    }

    /// Ask the other node for the data. Nothing has changed if this is not over yet.
    async fn connect(&self) -> Result<Agreement, End> {
        let map = &self.shard.map;
        if !self.what.is_wanted(map) {
            return Err(End::Stopped);
        }
        let mut nodes = map.nodes().into_iter();
        let node = nodes.find(|node| *node.id == *self.what.node());
        let node = node.ok_or_else(|| io::Error::other("no node has this id"))?;
        let preamble = Preamble {
            version: VERSION,
            target: self.shard.index,
            targets: self.shard.count(),
            k: self.k,
        };
        let mut stream = dial(&node, preamble, self.shard.security.as_ref()).await?;
        let hello = Hello {
            preamble,
            node: map.me().id.into(),
            asked: node.id.into(),
            databases: self.shard.ctx.databases,
            sources: self.sources,
            wants: self.what.wants(map),
            session: self.session.as_ref().map(|(session, _)| session.clone()),
            has: copy_of(map, &self.shard.replication, self.what.node()),
            past: match self.what {
                What::Everything { .. } => history::with(|history| history.has()),
                What::Slots { .. } => None,
            },
        };
        let asked_after = self.shard.replication.now();
        stream.write_all(&hello.to_bytes()).await?;
        stream.flush().await?;
        let answer = in_time(PATIENCE, read_block(&mut stream)).await?;
        self.agree(stream, asked_after, Answer::from_bytes(&answer))
    }

    fn agree(
        &self,
        stream: SecureStream,
        asked_after: Monotonic,
        answer: Option<Answer>,
    ) -> Result<Agreement, End> {
        let Answer {
            version,
            sources,
            outcome,
        } = answer.ok_or_else(unknown)?;
        let pairing = Pairing::new(sources, self.shard.count());
        let pairing = pairing.filter(|_| version > 0 && version <= VERSION);
        let pairing = pairing.filter(|_| sources <= MOST_SHARDS);
        let pairing = pairing.ok_or_else(unknown)?;
        let is_up = |refusal: &Refusal| refusal.is_up;
        let is_there = outcome.as_ref().err().is_none_or(is_up);
        if let (What::Everything { role, .. }, true) = (&self.what, is_there) {
            // Even if it refuses: the primary is still there.
            let replication = &self.shard.replication;
            if let Some(copy) = replication.own(*role) {
                copy.heard(replication.now());
            }
        }
        // One stream is enough for the first question, but maybe not for the answer.
        let is_enough = self.sources == 0 && pairing.sources_of_each() == 1;
        let welcome = match outcome {
            Ok(welcome) => welcome,
            Err(_) if sources != self.sources && !is_enough => {
                return Err(End::OtherCount(sources));
            }
            Err(refusal) => return Err(io::Error::other(refusal.why).into()),
        };
        let target = self.shard.index;
        let source = pairing.source(target, self.k).ok_or_else(unknown)?;
        let link = match &self.what {
            What::Everything { primary, role } => {
                let replication = &self.shard.replication;
                let shards = (source, target);
                let link = replication.link_to_primary(*role, primary, pairing, shards);
                Some(link.ok_or(End::Stopped)?)
            }
            What::Slots { .. } => None,
        };
        Ok(Agreement {
            stream,
            asked_after,
            welcome,
            pairing,
            source,
            link,
        })
    }
}

impl Stream {
    /// Copy what the other shard sends, until the connection is over.
    async fn copy_from(&mut self, agreement: Agreement) -> End {
        let Agreement {
            stream,
            asked_after,
            welcome,
            pairing,
            source,
            link,
        } = agreement;
        self.sources = pairing.sources();
        if welcome.sends != Sends::Rest {
            self.session = None;
        }
        let (reader, writer) = tokio::io::split(stream);
        let copying = Copying {
            said_at: self.shard.replication.now(),
            stream: self,
            link,
            pairing,
            source,
            writer,
            session: welcome.session,
            asked_after,
            unit: Vec::new(),
            applied: 0,
            share: Share::new(),
        };
        let Err(end) = copying.run(reader, welcome.sends).await;
        end
    }
}

/// What this shard does with a connection.
struct Copying<'a> {
    stream: &'a mut Stream,
    link: Option<Link>,
    pairing: Pairing,
    /// The number of the other shard.
    source: u32,
    writer: WriteHalf<SecureStream>,
    session: Session,
    /// The other shard has sent nothing before this time.
    asked_after: Monotonic,
    /// This has come of the current unit, but it is not applied yet.
    unit: Vec<Change>,
    /// So many bytes had come up to there.
    applied: u64,
    /// When this shard has said for the last time where it is.
    said_at: Monotonic,
    share: Share,
}

impl Copying<'_> {
    async fn run(
        mut self,
        mut reader: ReadHalf<SecureStream>,
        sends: Sends,
    ) -> Result<Infallible, End> {
        match sends {
            Sends::Everything => self.begin().await?,
            Sends::Rest => {}
            Sends::Difference(its) => self.go_on(&its).await?,
        }
        if take(&mut self.stream.is_full) {
            return Err(End::GaveUp);
        }
        let mut decoder = Decoder::default();
        let mut silent = 0;
        // Clients had their turn after so many bytes.
        let mut rested = 0;
        loop {
            let read = tokio::select! {
                biased;
                () = until(&mut self.stream.stop) => return Err(End::Stopped),
                read = reader.read_buf(decoder.room()) => Some(read?),
                () = sleep(SIGN_OF_LIFE) => None,
            };
            let now = self.now();
            match read {
                Some(0) => return Err(closed().into()),
                Some(_) => {
                    silent = 0;
                    if let Some(link) = &self.link {
                        link.heard(now);
                    }
                    self.take_in(&mut decoder, now).await?;
                }
                None => {
                    silent += 1;
                    if silent == SILENT {
                        let why = "nothing has come from the other node for a while";
                        return Err(io::Error::new(io::ErrorKind::TimedOut, why).into());
                    }
                }
            }
            if self.now().saturating_duration_since(self.said_at) >= SIGN_OF_LIFE {
                self.say_position().await?;
            }
            let bytes = (decoder.taken() - rested) as usize;
            if bytes >= STEP && !self.share.goes_on(bytes) {
                rested = decoder.taken();
                self.share.rest().await;
            }
        }
    }

    fn now(&self) -> Monotonic {
        self.stream.shard.replication.now()
    }

    /// Wait until nobody else does anything with the shard, and see whether this copy is still wanted. As long as the
    /// answer is there, nobody comes in between.
    async fn turn(&self) -> Result<Held, End> {
        let turn = locks::take(LockSet::whole(Access::Write)).await;
        let is_wanted = self.stream.what.is_wanted(&self.stream.shard.map);
        is_wanted.then_some(turn).ok_or(End::Stopped)
    }

    /// The copy begins from scratch.
    async fn begin(&mut self) -> Result<(), End> {
        let has_begun = std::mem::replace(&mut self.stream.has_begun, true);
        let shard = &self.stream.shard;
        let (index, node) = (shard.index, self.stream.what.node());
        tracing::info!(
            shard = index,
            node,
            "ironcache: this shard begins to copy from another node"
        );
        // Whatever is here is worth nothing from now on, so nobody reads it or saves it any more. There can also be
        // something of a slot that is about to move here: from an earlier copy, or because this node has had it before.
        if let Some(link) = &self.link {
            let turn = self.turn().await?;
            link.begin();
            link.set_run(self.session.run);
            self.unmark();
            history::with(|history| history.forget(&mut shard.store().borrow_mut()));
            source::forget_all();
            drop(turn);
        }
        if !self.is_alone() {
            let is_wanted = || self.stream.what.is_wanted(&shard.map);
            let removed = shard.remove_keys(is_wanted, |key| self.has(key), 0).await;
            let keys = removed.ok_or(End::Stopped)?;
            // Mostly the other node has all of them, but it may be that nobody has. ([`crate::foreign_keys`])
            if keys > 0 && !has_begun && self.link.is_none() {
                tracing::warn!(
                    shard = index,
                    node,
                    keys,
                    "ironcache: there were keys here in slots that are about to move here from another node. They are gone \
                     now, because what that node has takes their place"
                );
            }
            return Ok(());
        }
        for db in 0..shard.ctx.databases {
            let turn = self.turn().await?;
            shard.store().borrow_mut().flush_db(db);
            shard.follow_up(&turn);
            drop(turn);
            yield_now().await;
        }
        Ok(())
    }

    /// The other shard was a copy of the same node, and has had so much of it (`its`), or it is a shard of that node itself. So
    /// this one keeps what it has, and only gets what can be different. That is what has changed there, and what has changed
    /// here. So this has to say which keys that are.
    async fn go_on(&mut self, its: &Past) -> Result<(), End> {
        let turn = self.turn().await?;
        // For slots that move, nobody asks for this.
        let link = self.link.as_ref().ok_or_else(unknown)?;
        let (shard, other) = (&self.stream.shard, (self.source, self.pairing.sources()));
        // This node may have been the primary itself until now, and the other one lacks something of it.
        let known = |store: &mut ShardStoreImpl| source::changed_since(shard, store, other, its);
        let is_same = its.run() == self.session.run;
        let store = shard.store();
        let changed =
            history::with(|history| history.go_on(&mut store.borrow_mut(), its, is_same, known));
        let changed = changed.ok_or(End::Forgotten)?;
        let names = || changed.iter().flat_map(|keys| keys.iter());
        let its_names = names().filter(|(_, key)| self.has(key));
        let (count, len) = its_names.fold((0_u64, 0), |(count, len), (_, key)| {
            (count + 1, len + wire::gone_len(key))
        });
        if len > MOST_NAMES {
            return Err(End::Forgotten);
        }
        // Until the first unit is there, this is no copy of the other shard.
        link.begin();
        link.set_run(self.session.run);
        self.unmark();
        drop(turn);
        let (shard, node) = (self.stream.shard.index, self.stream.what.node());
        tracing::info!(
            shard,
            node,
            keys = count,
            "ironcache: this shard goes on with the copy that it has, and only gets what is different at the other node"
        );
        let mut piece = (len as u64).to_le_bytes().to_vec();
        for (db, key) in names() {
            if self.has(key) {
                wire::gone(&mut piece, db, key);
            }
            if piece.len() >= STEP {
                self.say(&piece).await?;
                piece.clear();
            }
        }
        self.say(&piece).await
    }

    /// Send this, unless the other shard is gone, or this is over.
    async fn say(&mut self, bytes: &[u8]) -> Result<(), End> {
        let writer = &mut self.writer;
        let work = async {
            writer.write_all(bytes).await?;
            writer.flush().await
        };
        tokio::select! {
            biased;
            () = until(&mut self.stream.stop) => Err(End::Stopped),
            said = in_time(PATIENCE, work) => Ok(said?),
        }
    }

    /// What this shard has got from the other one is not from one moment, until that has sent the rest.
    fn unmark(&self) {
        self.mark(None);
    }

    fn mark(&self, mark: Option<Mark>) {
        let Stream {
            shard, marks, k, ..
        } = &*self.stream;
        marks.set(*k, mark);
        let store = shard.store();
        store.borrow_mut().set_gone_there(marks.gone_before());
    }

    /// Make room for so many bytes, as before a command of a client. A replica needs none of this: it has what its primary
    /// has. Returns whether they may be added.
    fn make_room(&self, bytes: u64) -> bool {
        match self.stream.what {
            What::Everything { .. } => true,
            What::Slots { .. } => coordinator::make_room(&self.stream.shard.ctx, bytes),
        }
    }

    /// Whether all keys of this shard come from the other one.
    fn is_alone(&self) -> bool {
        let is_replica = matches!(self.stream.what, What::Everything { .. });
        is_replica && self.pairing.sources_of_each() == 1
    }

    /// Whether what is at `key` is what the other shard says.
    fn has(&self, key: &[u8]) -> bool {
        if self.is_alone() {
            return true;
        }
        let slot = key_slot(key);
        let is_its_own = u32::from(slot) % self.pairing.sources() == self.source;
        is_its_own && self.stream.what.has(&self.stream.shard.map, slot)
    }

    /// Take all messages that are there. They have come at the time `now`.
    async fn take_in(&mut self, decoder: &mut Decoder, now: Monotonic) -> Result<(), End> {
        while let Some(message) = decoder.message()? {
            match message {
                Message::Change(change) if change.db() >= self.stream.shard.ctx.databases => {
                    return Err(unknown().into());
                }
                Message::Change(change) => self.unit.push(change),
                Message::Complete {
                    position,
                    after,
                    gone_before,
                } => {
                    self.apply(true, decoder.taken()).await?;
                    // If this node stood still, that may be long ago.
                    self.complete(position, after.clamp(self.asked_after, now), gone_before);
                    self.say_position().await?;
                }
                Message::Ping(position) => {
                    if let Some(link) = &self.link {
                        link.set_head(position);
                    }
                    self.say_position().await?;
                }
            }
        }
        // As long as nobody reads from the copy, there is no reason to wait for the end of the unit.
        let most = match self.stream.session {
            Some(_) => MOST_KEPT,
            None => STEP as u64,
        };
        if decoder.taken() - self.applied >= most {
            self.apply(false, decoder.taken()).await?;
        }
        Ok(())
    }

    /// Apply what has come of the unit, up to so many bytes. Clients see the shard as it was before that, or as it is
    /// afterwards. `is_all`: the unit is complete with this.
    async fn apply(&mut self, is_all: bool, up_to: u64) -> Result<(), End> {
        let unit = take(&mut self.unit);
        let bytes = up_to.saturating_sub(std::mem::replace(&mut self.applied, up_to));
        if unit.is_empty() {
            return Ok(());
        }
        let turn = self.turn().await?;
        if !self.make_room(bytes) {
            self.stream.shard.follow_up(&turn);
            return Err(End::Full);
        }
        // This may rest in between, and then another stream may be done with a unit.
        self.unmark();
        if let Some(link) = self.link.as_ref().filter(|_| !is_all) {
            // From now on until the end of the unit, this is not what the other shard had at any moment.
            if unit
                .iter()
                .any(|change| matches!(change, Change::Emptied(_)))
            {
                link.begin();
            } else {
                link.is_getting_mixed();
            }
        }
        let shard = &self.stream.shard;
        let (store, now) = (shard.store(), unix_now());
        let (mut began, count) = (self.now(), unit.len() as u64);
        let mut is_same = true;
        for (i, change) in unit.into_iter().enumerate() {
            is_same &= self.apply_one(&mut store.borrow_mut(), change, now);
            let is_over = || self.now().saturating_duration_since(began) >= TURN;
            if i % 16 == 15 && is_over() && !self.share.goes_on(0) {
                self.share.rest().await;
                began = self.now();
            }
        }
        shard.follow_up(&turn);
        if let Some(persist) = &shard.persist {
            persist.note_writes(count);
        }
        if !is_same {
            // There are rare reasons for that, such as a key that one of the two has left out because its time was up. In a new
            // session, the other shard sends all of it: its name is noted.
            if let Some(link) = &self.link {
                link.is_getting_mixed();
            }
            self.stream.session = None;
            let why = "something here was not the same as there, and this shard gets it again";
            return Err(io::Error::other(why).into());
        }
        Ok(())
    }

    /// `false`: see [`History::apply`].
    fn apply_one(&self, store: &mut ShardStoreImpl, change: Change, now: UnixMillis) -> bool {
        let (its, is_alone) = (|key: &[u8]| self.has(key), self.is_alone());
        match self.stream.what {
            What::Everything { .. } => {
                history::with(|history| history.apply(store, change, now, its, is_alone))
            }
            // Nobody goes on with these later, so there is nothing to note.
            What::Slots { .. } => History::default().apply(store, change, now, its, is_alone),
        }
    }

    /// The copy has everything up to the change `position`, which was the last one at the time `at` or later. The other shard had
    /// no key with an earlier deadline than `gone_before` then.
    fn complete(&mut self, position: u64, at: Monotonic, gone_before: Option<UnixMillis>) {
        if let Some(link) = &self.link {
            link.complete(position, at);
        }
        let Stream {
            shard, what, marks, ..
        } = &*self.stream;
        // If this node is a primary itself by now, clients may have changed something here already.
        if matches!(what, What::Everything { .. }) && what.is_wanted(&shard.map) {
            let mark = Mark {
                run: self.session.run,
                source: self.source,
                position,
                gone_before,
            };
            self.mark(Some(mark));
            if let Some(has) = marks.all() {
                let (store, now) = (shard.store(), self.now());
                history::with(|history| history.complete(&mut store.borrow_mut(), now, &has));
                source::forget_all();
            } else {
                history::with(|history| history.reach(mark));
            }
        }
        if let Some((_, its)) = &mut self.stream.session {
            *its = position;
            return;
        }
        self.stream.session = Some((self.session.clone(), position));
        self.stream.pause_when_full = SHORTEST_PAUSE_WHEN_FULL;
        let (shard, node) = (self.stream.shard.index, self.stream.what.node());
        tracing::info!(shard, node, "ironcache: this shard has a complete copy now");
    }

    /// Tell the other shard how far the copy is. It may count on that, so this is the end if it may not be in the last
    /// snapshot of this node.
    async fn say_position(&mut self) -> Result<(), End> {
        if self.stream.shard.replication.is_leaving() {
            return Err(End::Stopped);
        }
        let session = self.stream.session.as_ref();
        let raft = self.stream.shard.ctx.raft.as_ref();
        let ack = Ack {
            position: session.map_or(0, |&(_, position)| position),
            time: self.now(),
            left: self.stream.what.left(&self.stream.shard.map),
            is_in_contact: raft.is_none_or(RaftHandle::is_in_contact),
        };
        self.writer.write_all(&ack.to_bytes()).await?;
        self.writer.flush().await?;
        self.said_at = self.now();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::made_up::{
        RUN, Source, complete, complete_after, complete_without, emptied, gone, hash, held, list,
        part, part_of_list, ping, put, put_until, session, with_a_primary, write,
    };
    use super::super::{has_loaded, is_current, is_incomplete, may_read};
    use super::*;
    use crate::test_log::begin_log;
    use crate::test_shard::{Client, LONG, busy_clients, until};
    use crate::test_support::{PRIMARY, REPLICA};
    use ironcache_protocol::ErrorReply;
    use ironcache_raft::NodeId;
    use ironcache_repl::status::{NodeCopy, Point};
    use ironcache_storage::{ActiveExpiry as _, HashValue as _, ListValue as _};
    use ironcache_store::Kept;
    use ironcache_store::kvobj::CollVal;
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use tokio::task::{JoinHandle, spawn_local};
    use tokio::time::timeout;

    /// Begin to copy the primary. That goes on as long as the sender is there.
    fn begin(shard: &Rc<Shard>) -> (watch::Sender<bool>, JoinHandle<()>) {
        let what = What::Everything {
            primary: PRIMARY.into(),
            role: shard.map.role_number(),
        };
        let stop = watch::Sender::new(false);
        let copying = copy(Rc::clone(shard), what, stop.subscribe());
        (stop, spawn_local(copying))
    }

    /// The copy that the shard is part of.
    fn own(shard: &Shard) -> Arc<NodeCopy> {
        shard.replication.own(shard.map.role_number()).unwrap()
    }

    #[test]
    fn a_unit_is_there_as_a_whole_or_not_at_all() {
        with_a_primary(|shard, primary| async move {
            write(&shard, "old");
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            let hello = &source.hello;
            assert_eq!((&*hello.node, hello.databases), (REPLICA, 16));
            assert_eq!((hello.sources, hello.preamble.k), (0, 0));
            assert_eq!((&hello.wants, &hello.session), (&Wants::Everything, &None));
            assert_eq!(held(&shard), ["old=0"], "nobody has agreed yet");

            source.welcome(1, 7, false).await;
            until(|| held(&shard).is_empty()).await;
            assert!(is_incomplete(&shard.ctx));
            let unit = [put("a", "1"), put("b", "1"), complete(5)];
            source.send(&unit).await;
            source.arrives(5).await;
            assert_eq!(held(&shard), ["a=1", "b=1"]);
            assert!(!is_incomplete(&shard.ctx));
            assert!(is_current(&shard.ctx, shard.map.role_number()));

            let half = [gone("a"), put("b", "2"), put("c", "1"), ping(9)];
            source.send(&half).await;
            let own = own(&shard);
            until(|| own.lag() == 4).await;
            assert_eq!(held(&shard), ["a=1", "b=1"]);
            source.send(&[complete(9)]).await;
            source.arrives(9).await;
            assert_eq!(held(&shard), ["b=2", "c=1"]);
            assert_eq!((own.position(), own.lag()), (9, 0));

            let unit = [emptied(0), put("d", "1"), complete(12)];
            source.send(&unit).await;
            source.arrives(12).await;
            assert_eq!(held(&shard), ["d=1"]);
        });
    }

    #[test]
    fn a_copy_is_as_old_as_the_answer_that_its_primary_has_had() {
        with_a_primary(|shard, primary| async move {
            let now = || shard.replication.now();
            let a_moment = || sleep(Duration::from_millis(20));
            a_moment().await;
            let before = now();
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            let asked = now();
            a_moment().await;
            source.welcome(1, 7, false).await;
            // So far the shard has only said that it wants a copy.
            source.send(&[put("a", "1"), complete(5)]).await;
            let said = source.arrives(5).await;
            let own = own(&shard);
            // A minute after `at`.
            let age = |at: Monotonic| own.age(at.saturating_add(LONG)).unwrap();
            assert!(age(before) <= LONG && LONG <= age(asked));

            // The next one is on its way for a while.
            a_moment().await;
            source.send(&[complete_after(6, said)]).await;
            let next = source.arrives(6).await;
            assert_eq!(age(said), LONG);

            // Nothing can come from the future.
            let wrong = next.saturating_add(LONG);
            source.send(&[complete_after(7, wrong)]).await;
            source.arrives(7).await;
            assert!(age(next) <= LONG && LONG <= age(now()));
        });
    }

    /// The other node wants to know that before it leaves anything to this one.
    #[test]
    fn a_node_says_whether_it_has_contact_with_the_others() {
        with_a_primary(|mut shard, primary| async move {
            let raft = RaftHandle::for_test(NodeId(2), Some(NodeId(1)));
            Rc::get_mut(&mut shard).unwrap().ctx.raft = Some(raft.clone());
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            for (position, is_cut_off) in (1..).zip([false, true, false]) {
                raft.cut_off_for_test(is_cut_off);
                source.send(&[complete(position)]).await;
                source.arrives(position).await;
                assert_eq!(source.is_in_contact, !is_cut_off);
            }
        });
    }

    /// If nothing is new, a copy is up to two seconds old, and a bit more if the primary has other things to do.
    #[test]
    fn a_copy_is_current_for_three_seconds() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&[complete(5)]).await;
            source.arrives(5).await;
            let own = own(&shard);
            let age = || own.age(shard.replication.now()).unwrap();
            let limit = Duration::from_secs(3);
            loop {
                let before = age();
                let is_current = is_current(&shard.ctx, shard.map.role_number());
                assert!(is_current || age() > limit, "not after {before:?}");
                assert!(!is_current || before <= limit, "still after {before:?}");
                if !is_current {
                    return;
                }
                sleep(Duration::from_millis(100)).await;
            }
        });
    }

    #[test]
    fn a_node_that_is_about_to_stop_confirms_nothing_any_more() {
        with_a_primary(|shard, primary| async move {
            let (_stop, copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&[put("a", "1"), complete(5)]).await;
            source.arrives(5).await;
            let _leaving = shard.replication.leave();
            source.send(&[put("a", "2"), complete(6)]).await;
            assert!(source.until_closed().await.is_none_or(|said| said == 5));
            copying.await.unwrap();
        });
    }

    #[test]
    fn a_copy_goes_on_after_the_connection_was_broken() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            assert_eq!(source.hello.has.copy, None);
            source.welcome(1, 7, false).await;
            source.send(&[put("a", "1"), complete(5)]).await;
            source.arrives(5).await;
            source.send(&[gone("a"), put("b", "1")]).await;
            let copy = Point {
                run: RUN,
                position: 5,
            };
            assert_eq!(own(&shard).point(), Some(copy));
            drop(source);

            // The primary was only just started, or it does not want to. Only the second one is a sign of life.
            let mut source = primary.accept().await;
            assert_eq!(source.hello.session, Some(session(7)));
            assert_eq!(source.hello.has.copy, Some(copy));
            let later = shard.replication.now().saturating_add(LONG);
            let silence = own(&shard).silence(later);
            source.is_not_up_yet(1).await;
            let mut source = primary.accept().await;
            assert_eq!(own(&shard).silence(later), silence);
            source.refuse(1, "not now").await;
            let mut source = primary.accept().await;
            assert!(own(&shard).silence(later) < silence);
            assert_eq!(source.hello.session, Some(session(7)));
            assert_eq!(own(&shard).point(), Some(copy));
            source.welcome(1, 7, true).await;
            source.send(&[put("c", "1"), complete(8)]).await;
            source.arrives(8).await;
            assert_eq!(held(&shard), ["a=1", "c=1"], "half a unit is nothing");

            // It was started again, and knows nothing of this session.
            drop(source);
            let mut source = primary.accept().await;
            source.welcome(1, 1, false).await;
            until(|| held(&shard).is_empty()).await;
            assert!(is_incomplete(&shard.ctx));
            assert_eq!(own(&shard).point(), None);
            source.send(&[put("d", "1"), complete(2)]).await;
            source.arrives(2).await;
            assert_eq!(held(&shard), ["d=1"]);
            assert_eq!(own(&shard).position(), 2);
            drop(source);
            let source = primary.accept().await;
            assert_eq!(source.hello.session, Some(session(1)));
        });
    }

    /// So much of a primary with one shard.
    fn past(run: u64, position: u64) -> Past {
        Past::new(run, vec![(0, position)])
    }

    /// Another shard has so much of the same primary, and would like to go on with `shard`. The answer is the names of the
    /// keys that may be different there, and how much this one has had.
    fn since(shard: &Shard, other: &Past) -> Option<(Vec<String>, Past)> {
        let store = shard.store();
        let since = |history: &mut History| history.since(&mut store.borrow_mut(), other);
        let (changed, has) = history::with(since)?;
        let keys = changed.iter().flat_map(|(_, keys)| keys.iter());
        let name = |(db, key)| format!("{db} {}", String::from_utf8_lossy(key));
        let names: BTreeSet<String> = keys.map(name).collect();
        Some((names.into_iter().collect(), has))
    }

    #[test]
    fn a_shard_keeps_what_it_has_if_the_next_primary_was_a_replica_of_the_same_one() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            assert_eq!(source.hello.past, None);
            source.welcome(1, 7, false).await;
            let unit = [put("a", "1"), put("b", "1"), put("c", "1"), complete(5)];
            source.send(&unit).await;
            source.arrives(5).await;
            // `d` was there for a moment.
            let unit = [gone("b"), gone("d"), put("c", "2"), complete(9)];
            source.send(&unit).await;
            source.arrives(9).await;
            source.send(&[put("e", "1")]).await;
            drop(source);

            let mut source = primary.accept().await;
            assert_eq!(source.hello.past, Some(past(RUN, 9)));
            let session = Session {
                run: 2 * RUN,
                number: 1,
            };
            let names = source.has_had(1, past(RUN, 7), session.clone()).await;
            assert_eq!(names.unwrap(), ["0 b", "0 c", "0 d"]);
            assert_eq!(held(&shard), ["a=1", "c=2"]);
            assert!(is_incomplete(&shard.ctx));
            // The numbers have nothing to do with those of the one before.
            let unit = [put("b", "1"), put("c", "1"), gone("d"), complete(3)];
            source.send(&unit).await;
            source.arrives(3).await;
            assert_eq!(held(&shard), ["a=1", "b=1", "c=1"]);
            assert!(!is_incomplete(&shard.ctx));
            let point = Point {
                run: session.run,
                position: 3,
            };
            assert_eq!(own(&shard).point(), Some(point));

            // It still knows how much it has had of the old one. Others may ask for that.
            let names = ["0 b", "0 c", "0 d"].map(str::to_owned).to_vec();
            let has_had = since(&shard, &past(RUN, 8));
            assert_eq!(has_had, Some((names, past(RUN, 9))));

            // The connection breaks. Then it has two ways to say what it has.
            drop(source);
            let source = primary.accept().await;
            assert_eq!(source.hello.past, Some(past(session.run, 3)));
            assert_eq!(source.hello.session, Some(session));
        });
    }

    /// All fields of the hash at `key`.
    fn fields(shard: &Shard, key: &str) -> Vec<String> {
        let store = shard.store();
        let store = store.borrow();
        let hash = store
            .peek(0, key.as_bytes())
            .unwrap()
            .as_coll_val()
            .unwrap();
        let CollVal::Hash(hash) = hash else {
            panic!("{hash:?}");
        };
        let text = |(name, value): (Vec<u8>, Vec<u8>)| {
            let [name, value] = [name, value].map(|text| String::from_utf8(text).unwrap());
            format!("{name}={value}")
        };
        let mut fields: Vec<String> = hash.pairs().into_iter().map(text).collect();
        fields.sort_unstable();
        fields
    }

    /// All elements of the list at `key`.
    fn elements(shard: &Shard, key: &str) -> Vec<String> {
        let store = shard.store();
        let store = store.borrow();
        let list = store.peek(0, key.as_bytes()).unwrap().as_coll_val();
        let Some(CollVal::List(list)) = list else {
            panic!("{list:?}");
        };
        let all = list.elements(0..list.len());
        all.map(|element| element.escape_ascii().to_string())
            .collect()
    }

    /// One of the two may have left out a key because its time was up, although the other one still has it.
    #[test]
    fn a_collection_that_is_not_the_same_comes_again_as_a_whole() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            let all = hash("a", &[("f", "1"), ("g", "1"), ("h", "1")]);
            source.send(&[all, put("b", "1"), complete(5)]).await;
            source.arrives(5).await;
            let now = [("f", "2"), ("h", "1")];
            let changed = part("a", &now, &["f", "g"]);
            source.send(&[changed, complete(6)]).await;
            source.arrives(6).await;
            assert_eq!(fields(&shard, "a"), ["f=2", "h=1"]);

            // Here it lacks a field, and there everything.
            let now = [("f", "3"), ("h", "1"), ("i", "1")];
            for (key, at) in [("a", 10), ("c", 20)] {
                let had = own(&shard).position();
                let unit = [part(key, &now, &["f"]), put("b", "2"), complete(at)];
                source.send(&unit).await;
                source.until_closed().await;
                assert_eq!(own(&shard).position(), had);
                assert!(!may_read(&shard.ctx, 15495), "it has a part of the unit");
                source = primary.accept().await;
                assert_eq!(source.hello.session, None);
                assert_eq!(source.hello.past, Some(past(RUN, had)));
                let names = source.has_had(1, past(RUN, at), session(at)).await;
                let names = names.unwrap();
                assert!(names.contains(&format!("0 {key}")), "{names:?}");
                let unit = [hash(key, &now), put("b", "2"), complete(at)];
                source.send(&unit).await;
                source.arrives(at).await;
                assert_eq!(fields(&shard, key), ["f=3", "h=1", "i=1"]);
                assert!(may_read(&shard.ctx, 15495));
            }

            // A list that is longer there.
            let kept = |count| Kept {
                count,
                gone: [1, 0],
                new: [0, 1],
            };
            let before = [list("a", &["x", "1", "2"]), complete(30)];
            source.send(&before).await;
            source.arrives(30).await;
            let now = ["1", "2", "new"];
            let unit = [part_of_list("a", &now, kept(2)), complete(31)];
            source.send(&unit).await;
            source.arrives(31).await;
            assert_eq!(elements(&shard, "a"), now);
            let now = ["1", "2", "3", "new"];
            let unit = [part_of_list("a", &now, kept(3)), complete(32)];
            source.send(&unit).await;
            source.until_closed().await;
            source = primary.accept().await;
            let names = source.has_had(1, past(RUN, 32), session(32)).await;
            assert!(names.unwrap().contains(&"0 a".to_owned()));
            source.send(&[list("a", &now), complete(32)]).await;
            source.arrives(32).await;
            assert_eq!(elements(&shard, "a"), now);
        });
    }

    #[test]
    fn a_shard_goes_on_with_what_it_has_loaded() {
        with_a_primary(|shard, primary| async move {
            for key in ["a", "b", "c"] {
                write(&shard, key);
            }
            has_loaded(&shard.ctx, &mut shard.store().borrow_mut(), &past(RUN, 7));
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            assert_eq!(source.hello.past, Some(past(RUN, 7)));
            assert_eq!(source.hello.session, None);
            // It is still the same primary, and this shard has nothing that this one does not know.
            let names = source.has_had(1, past(RUN, 9), session(3)).await;
            assert_eq!(names.unwrap(), [""; 0]);
            assert!(is_incomplete(&shard.ctx));
            source.send(&[put("b", "1"), gone("c"), complete(9)]).await;
            source.arrives(9).await;
            assert_eq!(held(&shard), ["a=0", "b=1"]);

            // For others, it is as if it had been there all the time.
            let names = ["0 b", "0 c"].map(str::to_owned).to_vec();
            let has_had = since(&shard, &past(RUN, 8));
            assert_eq!(has_had, Some((names, past(RUN, 9))));
        });
    }

    #[test]
    fn a_shard_of_the_next_primary_only_hears_of_its_own_keys() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source
                .send(&[put("a", "1"), put("b", "1"), complete(5)])
                .await;
            source.arrives(5).await;
            source.send(&[gone("a"), gone("b"), complete(9)]).await;
            source.arrives(9).await;
            drop(source);

            let mut source = primary.accept().await;
            source.refuse(2, "this node has 2 shards").await;
            for _ in 0..2 {
                let mut source = primary.accept().await;
                let names = source.has_had(2, past(RUN, 7), session(8)).await;
                // The slot of `a` is odd.
                let own = ["0 b", "0 a"][source.hello.preamble.k as usize];
                assert_eq!(names.unwrap(), [own]);
            }
        });
    }

    #[test]
    fn a_shard_begins_from_scratch_if_nobody_knows_what_has_changed_here() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            let has_had = [
                // It has less than this one had when it began to take notes.
                past(RUN, 4),
                // That was another node.
                past(RUN + 1, 9),
                // It has enough, but here a database was emptied since.
                past(RUN, 9),
            ];
            for has_had in has_had {
                source.welcome(1, 7, false).await;
                until(|| held(&shard).is_empty()).await;
                source.send(&[put("a", "1"), complete(5)]).await;
                source.arrives(5).await;
                source.send(&[emptied(0), put("b", "1"), complete(9)]).await;
                source.arrives(9).await;
                drop(source);

                let mut other = primary.accept().await;
                assert_eq!(other.hello.past, Some(past(RUN, 9)));
                assert_eq!(other.has_had(1, has_had, session(8)).await, None);
                assert_eq!(held(&shard), ["b=1"], "nobody has agreed yet");
                source = primary.accept().await;
                assert_eq!((&source.hello.past, &source.hello.session), (&None, &None));
            }
        });
    }

    #[test]
    fn no_round_begins_in_the_middle_of_a_unit() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.refuse(2, "this node has 2 shards").await;
            let mut sources = [primary.accept().await, primary.accept().await];
            sources.sort_unstable_by_key(|source| source.hello.preamble.k);
            let [first, second] = &mut sources;
            let has = || history::with(|history| history.has());
            let past = |first, second| Some(Past::new(RUN, vec![(0, first), (1, second)]));
            // What another replica may have in another version, if it has so much.
            let differs = |other: Option<Past>| {
                let store = shard.store();
                let mut store = store.borrow_mut();
                let since = |history: &mut History| history.since(&mut store, &other.unwrap());
                let (changed, _) = history::with(since).unwrap();
                let keys = changed.iter().flat_map(|(_, keys)| keys.iter());
                let mut keys: Vec<Vec<u8>> = keys.map(|(_, key)| key.to_vec()).collect();
                keys.sort_unstable();
                keys
            };
            first.welcome(2, 7, false).await;
            second.welcome(2, 7, false).await;
            first.send(&[complete(5)]).await;
            first.arrives(5).await;
            assert_eq!(has(), None);
            second.send(&[complete(7)]).await;
            second.arrives(7).await;
            assert_eq!(has(), past(5, 7));

            // Together, these are too large to wait for the end of the unit.
            let large = "x".repeat(3_000_000);
            for key in ["b", "d", "f"] {
                first.send(&[put(key, &large)]).await;
            }
            until(|| held(&shard).len() == 3).await;
            // It would be time for the next round.
            sleep(Duration::from_millis(300)).await;
            second.send(&[complete(8)]).await;
            second.arrives(8).await;
            assert_eq!(has(), past(5, 8));
            assert_eq!(differs(past(5, 8)), [b"b", b"d", b"f"]);
            first.send(&[complete(9)]).await;
            first.arrives(9).await;
            assert_eq!(has(), past(9, 8));
            assert_eq!(differs(past(9, 8)), [b""; 0]);

            // From now on, clients may write here.
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
            second.send(&[complete(10)]).await;
            second.arrives(10).await;
            assert_eq!(has(), past(9, 8));
        });
    }

    /// A primary that was started again does not know which keys it has left out because their time was up.
    #[test]
    fn what_is_over_at_the_primary_goes_here_as_well() {
        with_a_primary(|shard, primary| async move {
            shard.store().borrow_mut().set_passive(true);
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.refuse(2, "this node has 2 shards").await;
            let mut sources = [primary.accept().await, primary.accept().await];
            sources.sort_unstable_by_key(|source| source.hello.preamble.k);
            let [first, second] = &mut sources;
            first.welcome(2, 7, false).await;
            second.welcome(2, 7, false).await;
            // The clock of this node does not matter: all of that is still to come here.
            let now = unix_now();
            let after = |seconds: u64| UnixMillis(now.0 + 1000 * seconds);
            let left = || {
                assert_eq!(shard.store().borrow_mut().expire_due(now, 10), 0);
                held(&shard)
            };

            first
                .send(&[
                    put_until("b", "1", Some(after(10))),
                    complete_without(1, after(20)),
                ])
                .await;
            first.arrives(1).await;
            assert_eq!(left(), ["b=1"], "the other shard has not said anything");
            second
                .send(&[
                    put_until("a", "1", Some(after(10))),
                    put_until("c", "1", Some(after(30))),
                    complete_without(1, after(5)),
                ])
                .await;
            second.arrives(1).await;
            assert_eq!(left(), ["a=1", "b=1", "c=1"]);
            second.send(&[complete_without(2, after(20))]).await;
            second.arrives(2).await;
            assert_eq!(left(), ["c=1"]);

            // The clock of the primary is set back after that. So in the middle of a unit, nobody knows what is over there.
            for source in [&mut *first, &mut *second] {
                source.send(&[complete_without(3, after(25))]).await;
                source.arrives(3).await;
            }
            let large = "x".repeat(MOST_KEPT as usize);
            second
                .send(&[put_until("e", "1", Some(after(22))), put("a", &large)])
                .await;
            until(|| held(&shard).len() == 3).await;
            let all = ["a=xxxxx", "c=1", "e=1"];
            assert_eq!(left(), all);
            second.send(&[complete_without(4, after(21))]).await;
            second.arrives(4).await;
            assert_eq!(left(), all);

            // From now on, this node decides itself.
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
            for source in [first, second] {
                source.send(&[complete_without(5, after(40))]).await;
                source.arrives(5).await;
            }
            assert_eq!(left(), all);
        });
    }

    #[test]
    fn nobody_reads_while_half_of_a_large_unit_is_there() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&[put("a", "1"), complete(1)]).await;
            source.arrives(1).await;
            let own = own(&shard);
            // The slot of `a`.
            let may_read = || may_read(&shard.ctx, 15495);
            assert!(may_read());

            // This fits into memory.
            let large = "x".repeat(3_000_000);
            source.send(&[put("b", &large), put("c", &large)]).await;
            source.send(&[ping(4)]).await;
            until(|| own.lag() == 3).await;
            assert!(may_read());
            assert_eq!(held(&shard), ["a=1"]);
            source.send(&[put("d", &large)]).await;
            until(|| held(&shard).len() == 4).await;
            assert!(!may_read());
            assert!(!is_incomplete(&shard.ctx), "every key is as it was once");
            source.send(&[gone("a"), complete(4)]).await;
            source.arrives(4).await;
            assert!(may_read());
            assert_eq!(held(&shard), ["b=xxxxx", "c=xxxxx", "d=xxxxx"]);

            // Here, most of the data is missing for a while.
            source.send(&[emptied(0)]).await;
            for key in ["e", "f", "g"] {
                source.send(&[put(key, &large)]).await;
            }
            until(|| is_incomplete(&shard.ctx)).await;
            assert!(!may_read());
            source.send(&[complete(8)]).await;
            source.arrives(8).await;
            assert!(may_read() && !is_incomplete(&shard.ctx));
            assert_eq!(held(&shard), ["e=xxxxx", "f=xxxxx", "g=xxxxx"]);
        });
    }

    /// One step through the keys: where it goes on, and which keys the client has got.
    async fn scan(client: &mut Client, cursor: &str) -> (String, Vec<String>) {
        assert_eq!(client.ask(&format!("SCAN {cursor}")).await, "*2");
        // Each of them has its length in front.
        client.reply().await;
        let next = client.reply().await;
        let count = client.reply().await.replace('*', "").parse().unwrap();
        let mut keys = Vec::new();
        for _ in 0..count {
            client.reply().await;
            keys.push(client.reply().await);
        }
        (next, keys)
    }

    /// This node was the primary until now. A client is going through all of its keys, and goes on with that.
    #[test]
    fn nobody_takes_a_part_of_the_keys_for_all_of_them() {
        with_a_primary(|shard, primary| async move {
            let keys: BTreeSet<String> = (0..200).map(|n| format!("key:{n}")).collect();
            for key in &keys {
                write(&shard, key);
            }
            let mut client = Client::connect(&shard.ctx, &shard.inbox).await;
            assert_eq!(client.ask("DBSIZE").await, ":200");
            let (mut cursor, mut seen) = scan(&mut client, "0").await;

            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            // Less than that would not be there before the end of the unit.
            source.send(&[put("key:0", &"x".repeat(STEP))]).await;
            until(|| held(&shard) == ["key:0=xxxxx"]).await;
            let loading = ErrorReply::loading().line();
            let goes_on = format!("SCAN {cursor}");
            for command in [
                "DBSIZE",
                "KEYS *",
                "RANDOMKEY",
                "SCAN 0",
                &goes_on,
                "CLUSTER COUNTKEYSINSLOT 15495",
                "CLUSTER GETKEYSINSLOT 15495 10",
            ] {
                assert_eq!(client.ask(command).await, loading, "{command}");
            }
            for (command, expected) in [("MULTI", "+OK"), ("DBSIZE", "+QUEUED")] {
                assert_eq!(client.ask(command).await, expected);
            }
            let discarded =
                loading.replacen('-', "-EXECABORT Transaction discarded because of: ", 1);
            assert_eq!(client.ask("EXEC").await, discarded);

            let all: Vec<_> = keys.iter().map(|key| put(key, "new")).collect();
            source.send(&[all.concat(), complete(8)]).await;
            source.arrives(8).await;
            assert_eq!(client.ask("DBSIZE").await, ":200");
            assert_eq!(client.ask("CLUSTER COUNTKEYSINSLOT 15495").await, ":0");
            while cursor != "0" {
                let (next, more) = scan(&mut client, &cursor).await;
                cursor = next;
                seen.extend(more);
            }
            let seen: BTreeSet<String> = seen.into_iter().collect();
            assert_eq!(seen, keys);
        });
    }

    #[test]
    fn a_shard_whose_clients_are_busy_takes_more_at_once() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            until(|| is_incomplete(&shard.ctx)).await;
            let (turns, clients) = busy_clients();
            let value = "x".repeat(STEP);
            for n in 0..100 {
                source.send(&[put(&n.to_string(), &value)]).await;
            }
            source.send(&[complete(1)]).await;
            source.arrives(1).await;
            drop(clients);
            assert_eq!(held(&shard).len(), 100);
            assert!(turns.get() < 50, "each value is a step: {turns:?}");

            // This is kept until it is complete, and then applied as a whole.
            let small: Vec<Vec<u8>> = (0..50_000).map(|n| put(&n.to_string(), "1")).collect();
            source.send(&[small.concat(), ping(2)]).await;
            until(|| own(&shard).lag() == 1).await;
            let (turns, clients) = busy_clients();
            source.send(&[complete(2)]).await;
            source.arrives(2).await;
            drop(clients);
            assert!(turns.get() < 30, "a step takes 1 ms: {turns:?}");

            // Before the next copy, all of this has to go.
            let (turns, _clients) = busy_clients();
            let removed = shard.remove_keys(|| true, |_| true, 0).await;
            assert_eq!(removed, Some(50_000));
            assert!(turns.get() < 25, "a step takes 1 ms: {turns:?}");
        });
    }

    #[test]
    fn a_shard_copies_from_all_shards_that_have_its_keys() {
        with_a_primary(|shard, primary| async move {
            // One key of each shard of the primary, if it has three.
            let keys = [0, 1, 2].map(|source| {
                let mut keys = (0..).map(|n: u32| n.to_string());
                let is_its_own = |key: &String| key_slot(key.as_bytes()) % 3 == source;
                keys.find(is_its_own).unwrap()
            });
            let all = |values: [u32; 3]| {
                let keys = keys.iter().zip(values);
                let mut all: Vec<String> = keys.map(|(key, n)| format!("{key}={n}")).collect();
                all.sort_unstable();
                all
            };
            write(&shard, "old");
            let (_guard, log) = begin_log();
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.refuse(3, "this node has 3 shards").await;
            let mut sources: Vec<Source> = Vec::new();
            for _ in 0..3 {
                sources.push(primary.accept().await);
            }
            sources.sort_unstable_by_key(|source| source.hello.preamble.k);
            for ((i, source), key) in (0..).zip(&mut sources).zip(&keys) {
                assert_eq!((source.hello.sources, source.hello.preamble.k), (3, i));
                source.welcome(3, 7, false).await;
                assert!(i == 0 || is_incomplete(&shard.ctx));
                let position = 10 + u64::from(i);
                source.send(&[put(key, "1"), complete(position)]).await;
                source.arrives(position).await;
            }
            assert_eq!(held(&shard), all([1, 1, 1]));
            // What a replica has had before does not matter to anybody.
            assert!(!log.text().contains("WARN"), "{}", log.text());
            assert!(!is_incomplete(&shard.ctx));
            assert_eq!(own(&shard).position(), 10 + 11 + 12);

            // Each of them only has a say in its own keys.
            let [first, second, third] = &keys;
            let unit = [
                emptied(0),
                put(first, "2"),
                put(second, "2"),
                part(second, &[("f", "1")], &["f"]),
                gone(third),
                complete(20),
            ];
            sources[0].send(&unit).await;
            sources[0].arrives(20).await;
            assert_eq!(held(&shard), all([2, 1, 1]));

            // It was started again with one shard.
            drop(sources);
            let mut source = loop {
                let mut source = primary.accept().await;
                if source.hello.sources == 1 {
                    break source;
                }
                source.refuse(1, "this node has 1 shards").await;
            };
            assert_eq!(source.hello.session, None);
            source.welcome(1, 1, false).await;
            source.send(&[put("a", "1"), complete(1)]).await;
            source.arrives(1).await;
            assert_eq!(held(&shard), ["a=1"]);
        });
    }

    #[test]
    fn nothing_is_applied_any_more_when_the_role_is_over() {
        with_a_primary(|shard, primary| async move {
            let (_stop, copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&[put("a", "1"), complete(5)]).await;
            source.arrives(5).await;
            shard.map.fail_over(PRIMARY, REPLICA, None).unwrap();
            source.send(&[gone("a"), complete(9)]).await;
            source.until_closed().await;
            timeout(LONG, copying).await.unwrap().unwrap();
            assert_eq!(held(&shard), ["a=1"]);
        });
        with_a_primary(|shard, primary| async move {
            let (stop, copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&[put("a", "1"), complete(5)]).await;
            source.arrives(5).await;
            stop.send_replace(true);
            timeout(LONG, copying).await.unwrap().unwrap();
            source.until_closed().await;
        });
    }

    #[test]
    fn slots_that_move_here_are_added_to_what_is_here() {
        with_a_primary(|shard, primary| async move {
            // With a slot of its own it is no replica any more. The others are those of `a`, `b`, `c` and `d`.
            shard.map.give_slots(&[0, 11298], REPLICA).unwrap();
            let (a, b, c) = (15495, 3300, 7365);
            shard.map.set_committed_epoch(6);
            shard.map.move_slots(&[(&[a, b], None, REPLICA)]).unwrap();
            // This is another move than the one that the copy is for.
            shard.map.set_committed_epoch(8);
            shard.map.move_slots(&[(&[c], None, REPLICA)]).unwrap();
            // What was here of the slots that come is worth nothing.
            for key in ["b", "c", "d"] {
                write(&shard, key);
            }
            let what = What::Slots {
                owner: PRIMARY.into(),
                slots: [a, b, c].into_iter().collect(),
                as_of: 7,
            };
            let stop = watch::Sender::new(false);
            let copying = copy(Rc::clone(&shard), what, stop.subscribe());
            let copying = spawn_local(copying);
            let mut source = primary.accept().await;
            let slots = [a, b].into_iter().collect();
            assert_eq!(source.hello.wants, Wants::Slots { slots, as_of: 7 });
            assert_eq!(held(&shard), ["b=0", "c=0", "d=0"]);
            source.welcome(1, 7, false).await;
            until(|| held(&shard) == ["c=0", "d=0"]).await;
            let unit = [put("a", "1"), put("c", "1"), put("d", "1"), complete(3)];
            source.send(&unit).await;
            source.arrives(3).await;
            assert_eq!(held(&shard), ["a=1", "c=0", "d=0"]);

            // This slot is here now, so the other node has no say in it any more.
            shard.map.give_slots(&[a], REPLICA).unwrap();
            source.send(&[gone("a"), put("b", "2"), complete(4)]).await;
            source.arrives(4).await;
            assert_eq!(held(&shard), ["a=1", "b=2", "c=0", "d=0"]);
            // Somebody has called this one off, and has begun again at once.
            shard.map.keep_slots(&[b]);
            shard.map.move_slots(&[(&[b], None, REPLICA)]).unwrap();
            source.send(&[gone("b"), complete(5)]).await;
            source.until_closed().await;
            timeout(LONG, copying).await.unwrap().unwrap();
            assert_eq!(held(&shard), ["a=1", "b=2", "c=0", "d=0"]);
        });
    }

    /// This node has the slot of `d`, and that of `a` is about to move here.
    fn copies_a(shard: &Rc<Shard>, stop: &watch::Sender<bool>) -> JoinHandle<()> {
        shard.map.give_slots(&[11298], REPLICA).unwrap();
        shard.map.set_committed_epoch(6);
        shard.map.move_slots(&[(&[15495], None, REPLICA)]).unwrap();
        let what = What::Slots {
            owner: PRIMARY.into(),
            slots: [15495].into_iter().collect(),
            as_of: 6,
        };
        spawn_local(copy(Rc::clone(shard), what, stop.subscribe()))
    }

    #[test]
    fn a_node_without_room_for_the_slots_gives_them_up_for_a_while() {
        with_a_primary(|shard, primary| async move {
            let stop = watch::Sender::new(false);
            let _copying = copies_a(&shard, &stop);
            let mut client = Client::connect(&shard.ctx, &shard.inbox).await;
            let value = "v".repeat(300_000);
            let parts = ["a", "{a}1", "{a}2", "{a}3", "{a}4"].map(|key| put(key, &value));

            // It makes room for them if it may, like for everything else.
            assert_eq!(client.ask("SET d 1").await, "+OK");
            assert_eq!(client.ask("CONFIG SET maxmemory 1mb").await, "+OK");
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&parts).await;
            source.send(&[complete(5)]).await;
            source.arrives(5).await;
            let left = client.ask("DBSIZE").await;
            assert!([":3", ":4", ":5"].contains(&&*left), "{left}");

            // Every time it waits for twice as long. If all of it was here once, that begins again.
            assert_eq!(client.ask("SET d 1").await, "+OK");
            let noeviction = "CONFIG SET maxmemory-policy noeviction";
            assert_eq!(client.ask(noeviction).await, "+OK");
            let now = || shard.replication.now();
            // The first one may still fit in as a whole.
            let two = [&parts[..], &[complete(20)], &parts, &[complete(21)]].concat();
            for (seconds, goes_well) in [(1, false), (2, true), (1, true)] {
                source.send(&two).await;
                source.until_closed().await;
                // The owner has to agree first that this node begins from scratch.
                source = primary.accept().await;
                assert_eq!(source.hello.session, None);
                source.welcome(1, 8, false).await;
                source.until_closed().await;
                let closed = now();
                assert_eq!(client.ask("DBSIZE").await, ":1");
                assert_eq!(client.ask("SET d 1").await, "+OK");

                source = primary.accept().await;
                let pause = now().saturating_duration_since(closed).as_secs_f64();
                assert!((f64::from(seconds) - 0.1..3.5).contains(&pause), "{pause}");
                assert_eq!(source.hello.session, None);
                source.welcome(1, 8, false).await;
                if goes_well {
                    assert_eq!(client.ask("CONFIG SET maxmemory 0").await, "+OK");
                    source.send(&parts).await;
                    source.send(&[complete(9)]).await;
                    source.arrives(9).await;
                    assert_eq!(client.ask("DBSIZE").await, ":6");
                    assert_eq!(client.ask("CONFIG SET maxmemory 1mb").await, "+OK");
                }
            }
        });
    }

    /// This one has said that it has everything, so the owner may just have begun to hand over the slot.
    #[test]
    fn a_node_without_room_removes_nothing_on_its_own() {
        with_a_primary(|shard, primary| async move {
            let stop = watch::Sender::new(false);
            let copying = copies_a(&shard, &stop);
            let mut client = Client::connect(&shard.ctx, &shard.inbox).await;
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            let value = "v".repeat(300_000);
            source
                .send(&[put("a", &value), put("{a}1", "1"), complete(5)])
                .await;
            source.arrives(5).await;
            let commands = [
                "CONFIG SET maxmemory-policy noeviction",
                "CONFIG SET maxmemory 100kb",
            ];
            for command in commands {
                assert_eq!(client.ask(command).await, "+OK");
            }
            source.send(&[gone("{a}1"), complete(6)]).await;
            source.until_closed().await;
            for _ in 0..3 {
                source = primary.accept().await;
                assert_eq!(source.hello.session, None);
                source.refuse(1, "it is about to go").await;
                assert_eq!(held(&shard), ["a=vvvvv", "{a}1=1"]);
            }
            shard.map.give_slots(&[15495], REPLICA).unwrap();
            until(|| copying.is_finished()).await;
            assert_eq!(client.ask("EXISTS a").await, ":1");
        });
    }

    #[test]
    fn the_log_names_each_reason_once_and_none_at_first() {
        with_a_primary(|shard, primary| async move {
            let (_guard, log) = begin_log();
            let (_stop, _copying) = begin(&shard);
            let count = |what: &str| log.text().matches(what).count();
            primary.accept().await.refuse(1, "too early").await;
            let reasons = ["not now", "not here"];
            while reasons.iter().any(|why| count(why) == 0) {
                for why in reasons {
                    primary.accept().await.refuse(1, why).await;
                }
            }
            primary.accept().await.refuse(1, "not now").await;
            let mut source = primary.accept().await;
            assert_eq!(["too early", "not now", "not here"].map(count), [0, 1, 1]);

            // If a copy comes to an end that had begun, the log says so at once.
            source.welcome(1, 7, false).await;
            source.send(&[complete(5)]).await;
            source.arrives(5).await;
            drop(source);
            let _next = primary.accept().await;
            assert_eq!(
                count("can't copy from the other node now"),
                3,
                "{}",
                log.text()
            );
        });
    }

    #[test]
    fn a_shard_connects_again_if_something_is_wrong_with_the_other_one() {
        with_a_primary(|shard, primary| async move {
            let (_stop, _copying) = begin(&shard);
            let mut source = primary.accept().await;
            source.welcome(1, 7, false).await;
            source.send(&[put("a", "1"), complete(5)]).await;
            source.arrives(5).await;
            // There is no such database, and no such message.
            for nonsense in [emptied(16), b"HTTP/1.1".to_vec()] {
                source.send(&[gone("a"), nonsense, complete(6)]).await;
                source.until_closed().await;
                source = primary.accept().await;
                assert_eq!(source.hello.session, Some(session(7)));
                source.welcome(1, 7, true).await;
            }
            // Now it says nothing at all.
            let began = shard.replication.now();
            source.until_closed().await;
            let lasted = shard.replication.now().saturating_duration_since(began);
            assert!(lasted >= Duration::from_secs(9), "{lasted:?}");
            assert_eq!(held(&shard), ["a=1"]);
            primary.accept().await;
        });
    }
}

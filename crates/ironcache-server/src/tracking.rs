// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLIENT TRACKING` (CLIENT_TRACKING.md): a client keeps copies of what it has read, and is told when one
//! of them may be out of date.
//!
//! Each shard remembers which clients have read which of its own keys, and which clients listen for keys
//! with a certain beginning (`BCAST`). Its store says what changes ([`changes`]), and the shard puts the
//! news into the mailboxes of these clients ([`ClientHandle::tell`]) at once, in the middle of the write.
//! So when the reply to a write goes out, everybody who has to know has been told.
//!
//! A shard learns from the connection how its client is tracked ([`set`]): the connection's own one at
//! once, so that it counts for the rest of a transaction, and the others before the client gets a reply.
//! Whatever a shard does for that client then, it does [`on_behalf`] of it.

use crate::command_spec::{CommandClass, spec_of};
use crate::dispatch::ServerContext;
use crate::route::{KeySpec, command_keys};
use bytes::Bytes;
use ironcache_observe::ClientHandle;
use ironcache_observe::clients::Notice;
use ironcache_protocol::{Request, key_slot};
use ironcache_storage::changes::{self, Changed};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// How a client has its keys tracked (`CLIENT TRACKING ON`).
// Each of these is a switch of its own in the protocol.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default)]
pub struct Tracking {
    /// `NOLOOP`: it does not want to hear of what it changes itself.
    pub noloop: bool,
    /// `BCAST`: it hears of all keys that begin with one of its `prefixes`, and not of what it has read.
    pub bcast: bool,
    /// `OPTIN`: only what it reads after a `CLIENT CACHING YES` counts.
    pub optin: bool,
    /// `OPTOUT`: what it reads after a `CLIENT CACHING NO` does not count.
    pub optout: bool,
    /// There was a `CLIENT CACHING`, and the command that it is meant for has not run yet.
    pub caching: bool,
    /// `REDIRECT`: the client that hears of the changes instead.
    pub redirect: Option<Arc<ClientHandle>>,
    /// That client is gone.
    pub redirect_is_gone: bool,
    /// No key begins with two of them, unless one is empty. That one stands for all keys.
    pub prefixes: BTreeSet<Bytes>,
}

impl Tracking {
    /// For whom a shard works that runs the next command of this client, which has the number `id`.
    #[must_use]
    pub(crate) fn on_behalf(&self, id: u64) -> OnBehalf {
        let remember = if self.optin {
            self.caching
        } else if self.optout {
            !self.caching
        } else {
            !self.bcast
        };
        if remember || self.noloop {
            OnBehalf { id, remember }
        } else {
            OnBehalf::NOBODY
        }
    }
}

/// For whom a shard is working, as far as that matters for tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OnBehalf {
    /// The number of the client, which no client has if it is 0.
    id: u64,
    /// Whether the client wants to hear of changes to what it reads now.
    remember: bool,
}

impl OnBehalf {
    /// For itself, or for a client for whom nothing of this matters.
    pub const NOBODY: Self = Self {
        id: 0,
        remember: false,
    };

    /// Whether the client wants to hear of changes to what it reads now.
    #[must_use]
    pub fn remembers(self) -> bool {
        self.remember
    }

    /// For the same client, but for something that reads what it has not asked for.
    #[must_use]
    pub fn not_reading(self) -> Self {
        Self {
            remember: false,
            ..self
        }
    }
}

thread_local! {
    /// For whom this shard is working right now.
    static CLIENT: Cell<OnBehalf> = const { Cell::new(OnBehalf::NOBODY) };
    /// What this shard knows. There is none while nobody has any keys tracked.
    static TABLE: RefCell<Option<Box<Table>>> = const { RefCell::new(None) };
}

/// Do some work of this shard for this client. It is what the client reads and changes.
pub fn on_behalf<T>(client: OnBehalf, work: impl FnOnce() -> T) -> T {
    let before = CLIENT.replace(client);
    let result = work();
    CLIENT.set(before);
    result
}

/// From now on this shard tracks the keys of `client` like this, or not at all.
pub fn set(client: &Arc<ClientHandle>, tracking: Option<&Tracking>) {
    TABLE.with_borrow_mut(|table| {
        if let Some(table) = table {
            table.leave(client.id);
        }
        if let Some(tracking) = tracking {
            let table = table.get_or_insert_with(|| {
                changes::listen(Some(hear));
                Box::default()
            });
            table.join(client, tracking);
        }
    });
}

/// A command has run here. If it was one that reads, and the client keeps copies, remember its keys.
pub(crate) fn remember_reads(ctx: &ServerContext, cmd_upper: &[u8], request: &Request) {
    if CLIENT.get().remember && reads_its_keys(cmd_upper, request) {
        match command_keys(cmd_upper, request) {
            KeySpec::None => {}
            KeySpec::One(key) => remember(ctx, [key]),
            KeySpec::Many(keys) => remember(ctx, keys),
        }
    }
}

/// Whether the keys that a command names are read, and nothing else. This is what Redis goes by, too,
/// so `EXISTS`, `TTL` or `OBJECT ENCODING` count, and `GETEX` and `DEBUG OBJECT` do not. Nor does a command
/// with a wrong number of arguments, since it does not run at all.
fn reads_its_keys(cmd_upper: &[u8], request: &Request) -> bool {
    spec_of(cmd_upper).is_some_and(|spec| {
        let has_keys = matches!(
            spec.class,
            CommandClass::KeyedSingle | CommandClass::KeyedMulti
        );
        let reads = !spec.is_write && cmd_upper != b"DEBUG";
        has_keys && reads && spec.arity.accepts(request.args.len())
    })
}

/// These keys of this shard have been read. Remember that if the client keeps copies.
pub fn remember<'a>(ctx: &ServerContext, keys: impl IntoIterator<Item = &'a [u8]>) {
    let client = CLIENT.get();
    if !client.remember {
        return;
    }
    TABLE.with_borrow_mut(|table| {
        // Without a table, the client has gone since it has sent the command.
        if let Some(table) = table {
            let limit = most_keys(ctx);
            for key in keys {
                table.remember(client.id, key, limit);
            }
        }
    });
}

/// The number of keys that this shard may remember: its part of `tracking-table-max-keys`.
fn most_keys(ctx: &ServerContext) -> usize {
    match ctx.runtime.tracking_table_max_keys() {
        0 => usize::MAX,
        keys => (keys as usize).div_ceil(ctx.shards.max(1)),
    }
}

/// How many keys a shard forgets at most in one go when it has nothing better to do.
const FORGET_PER_CYCLE: usize = 2_000;

/// For the background cycle of a shard: forget keys if there are too many of them since a `CONFIG SET`, or
/// if nobody has any keys tracked any more.
pub fn tidy_up(ctx: &ServerContext) {
    TABLE.with_borrow_mut(|slot| {
        let Some(table) = slot else { return };
        let is_in_use = !table.clients.is_empty();
        let limit = if is_in_use { most_keys(ctx) } else { 0 };
        table.shrink_to(limit, FORGET_PER_CYCLE);
        if !is_in_use && table.keys.is_empty() {
            changes::listen(None);
            *slot = None;
        }
    });
}

/// How much a shard has to remember.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// The clients that have their keys tracked. All shards know all of them.
    pub clients: u64,
    /// What `BCAST` clients listen for. All shards know this, too.
    pub prefixes: u64,
    /// The keys of this shard that a client has read.
    pub keys: u64,
    /// The same, but a key counts once for each client.
    pub items: u64,
}

/// How much this shard has to remember.
#[must_use]
pub fn counts() -> Counts {
    TABLE.with_borrow(|table| {
        table.as_ref().map_or_else(Counts::default, |table| Counts {
            clients: table.clients.len() as u64,
            prefixes: table.listeners.values().map(HashMap::len).sum::<usize>() as u64,
            keys: table.keys.len() as u64,
            items: table.items as u64,
        })
    })
}

/// The store has changed something.
fn hear(changed: Changed<'_>) {
    TABLE.with_borrow_mut(|table| {
        if let Some(table) = table {
            table.has_changed(changed, CLIENT.get().id);
        }
    });
}

/// A shard goes through so many keys at most to find those of some slots. All clients of the node have to wait meanwhile, and
/// this takes about 15 milliseconds.
const MOST_SEARCHED: usize = 100_000;

/// The keys of some slots are going to change at another node, and this shard does not hear of that. So whoever keeps copies
/// of them is told now that they have changed.
pub fn slots_go(is_one: impl Fn(u16) -> bool) {
    TABLE.with_borrow_mut(|table| {
        if let Some(table) = table {
            table.slots_go(is_one);
        }
    });
}

/// The same for all keys.
pub fn everything_goes() {
    hear(Changed::Everything);
}

/// Who wants to hear of what on this shard.
#[derive(Debug, Default)]
struct Table {
    clients: BTreeMap<u64, Tracked>,
    /// The keys that a client has read since they last changed.
    readers: HashMap<Bytes, KeyReaders>,
    /// The same keys, each at the place that [`KeyReaders::place`] says.
    keys: Vec<Bytes>,
    /// The place of the key that has to go next if there are too many.
    hand: usize,
    /// How many readers all keys have together.
    items: usize,
    /// Who listens for the keys that begin with something: by how long that is, and then by what it is.
    listeners: BTreeMap<usize, HashMap<Bytes, BTreeSet<u64>>>,
}

/// A client that has its keys tracked.
#[derive(Debug)]
struct Tracked {
    client: Arc<ClientHandle>,
    tracking: Tracking,
}

impl Tracked {
    fn tell(&self, notice: Notice) {
        let Some(target) = &self.tracking.redirect else {
            self.client.tell(notice, false);
            return;
        };
        if !target.tell(notice, true) {
            self.client.tell(Notice::RedirectIsGone(target.id), false);
        }
    }

    /// Whether this client does not want to hear of a change, because it has made it itself.
    fn knows(&self, by: u64) -> bool {
        self.tracking.noloop && self.client.id == by
    }
}

#[derive(Debug)]
struct KeyReaders {
    readers: Readers,
    /// Where the key is in [`Table::keys`].
    place: usize,
}

/// The clients that have read a key. Most often it is only one.
#[derive(Debug)]
enum Readers {
    One(u64),
    Many(BTreeSet<u64>),
}

impl Readers {
    /// Returns whether the client is a new one.
    fn add(&mut self, id: u64) -> bool {
        match self {
            Readers::One(only) if *only == id => false,
            Readers::One(only) => {
                let both = BTreeSet::from([*only, id]);
                *self = Readers::Many(both);
                true
            }
            Readers::Many(all) => all.insert(id),
        }
    }

    fn len(&self) -> usize {
        match self {
            Readers::One(_) => 1,
            Readers::Many(all) => all.len(),
        }
    }

    fn for_each(self, each: impl FnMut(u64)) {
        match self {
            Readers::One(only) => std::iter::once(only).for_each(each),
            Readers::Many(all) => all.into_iter().for_each(each),
        }
    }
}

impl Table {
    fn join(&mut self, client: &Arc<ClientHandle>, tracking: &Tracking) {
        for prefix in &tracking.prefixes {
            let same_length = self.listeners.entry(prefix.len()).or_default();
            let listeners = same_length.entry(prefix.clone()).or_default();
            listeners.insert(client.id);
        }
        let tracked = Tracked {
            client: Arc::clone(client),
            tracking: tracking.clone(),
        };
        self.clients.insert(client.id, tracked);
    }

    /// The client does not hear of anything any more. What it has read is forgotten when it changes.
    fn leave(&mut self, id: u64) {
        let Some(tracked) = self.clients.remove(&id) else {
            return;
        };
        for prefix in &tracked.tracking.prefixes {
            let Some(same_length) = self.listeners.get_mut(&prefix.len()) else {
                continue;
            };
            let is_last = same_length.get_mut(prefix).is_some_and(|listeners| {
                listeners.remove(&id);
                listeners.is_empty()
            });
            if is_last {
                same_length.remove(prefix);
            }
            if same_length.is_empty() {
                self.listeners.remove(&prefix.len());
            }
        }
    }

    /// The client has read this key. If there are more than `limit` keys then, another one has to go.
    fn remember(&mut self, id: u64, key: &[u8], limit: usize) {
        if !self.clients.contains_key(&id) {
            return; // It has gone since it has sent the command.
        }
        if let Some(known) = self.readers.get_mut(key) {
            self.items += usize::from(known.readers.add(id));
            return;
        }
        // What came with the request would keep all the input around it in memory.
        let key = Bytes::copy_from_slice(key);
        let readers = KeyReaders {
            readers: Readers::One(id),
            place: self.keys.len(),
        };
        self.readers.insert(key.clone(), readers);
        self.keys.push(key);
        self.items += 1;
        self.shrink_to(limit, 1);
    }

    /// Forget keys until there are only `limit` left, but no more than `at_most` of them now. Nobody will
    /// know who has read them, so their readers hear of a change already.
    fn shrink_to(&mut self, limit: usize, at_most: usize) {
        let too_many = self.keys.len().saturating_sub(limit);
        for _ in 0..too_many.min(at_most) {
            // The last one has only just come.
            if self.hand + 1 >= self.keys.len() {
                self.hand = 0;
            }
            let key = self.keys[self.hand].clone();
            self.tell_readers(&key, OnBehalf::NOBODY.id);
            self.hand += 1;
        }
    }

    fn has_changed(&mut self, changed: Changed<'_>, by: u64) {
        match changed {
            Changed::Key(key) => {
                self.tell_readers(key, by);
                self.tell_listeners(key, by);
            }
            // A command may have come across the key, but its client did not mean to change it.
            Changed::Dropped(key) => {
                self.tell_readers(key, OnBehalf::NOBODY.id);
                self.tell_listeners(key, OnBehalf::NOBODY.id);
            }
            Changed::Everything => {
                self.readers.clear();
                self.keys.clear();
                self.items = 0;
                for tracked in self.clients.values() {
                    tracked.tell(Notice::All);
                }
            }
        }
    }

    /// Tell those who have read something that is in one of these slots. Those who listen for keys may have a copy of
    /// anything, so they have to forget everything. And if there are very many keys, so does everybody.
    fn slots_go(&mut self, is_one: impl Fn(u16) -> bool) {
        if self.keys.len() > MOST_SEARCHED {
            self.has_changed(Changed::Everything, OnBehalf::NOBODY.id);
            return;
        }
        let keys = self.keys.iter().filter(|key| is_one(key_slot(key)));
        for key in keys.cloned().collect::<Vec<_>>() {
            self.tell_readers(&key, OnBehalf::NOBODY.id);
        }
        for tracked in self.clients.values() {
            if tracked.tracking.bcast {
                tracked.tell(Notice::All);
            }
        }
    }

    /// Tell those who have read this key, and forget that they have.
    fn tell_readers(&mut self, key: &[u8], by: u64) {
        let Some((key, known)) = self.readers.remove_entry(key) else {
            return;
        };
        self.keys.swap_remove(known.place);
        if let Some(moved) = self.keys.get(known.place) {
            if let Some(moved) = self.readers.get_mut(moved) {
                moved.place = known.place;
            }
        }
        self.items -= known.readers.len();
        known.readers.for_each(|id| {
            // Some may have gone, or listen for prefixes by now.
            if let Some(tracked) = self.clients.get(&id) {
                if !tracked.tracking.bcast && !tracked.knows(by) {
                    tracked.tell(Notice::Key(key.clone()));
                }
            }
        });
    }

    /// Tell those who listen for what this key begins with.
    fn tell_listeners(&self, key: &[u8], by: u64) {
        let mut copy = None;
        for (length, same_length) in &self.listeners {
            let Some(beginning) = key.get(..*length) else {
                return; // This one and all after it are longer than the key.
            };
            for id in same_length.get(beginning).into_iter().flatten() {
                if let Some(tracked) = self.clients.get(id) {
                    if !tracked.knows(by) {
                        let key = copy.get_or_insert_with(|| Bytes::copy_from_slice(key));
                        tracked.tell(Notice::Broadcast(key.clone()));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "tracking_tests.rs"]
mod tests;

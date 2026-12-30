// SPDX-License-Identifier: MIT OR Apache-2.0
//! The key locks of one shard (TRANSACTIONS.md, "Transactions across shards").
//!
//! A shard runs one command at a time, start to finish, so a command that stays on one shard needs no
//! lock. A transaction whose keys are on several shards does: it sends its commands to those shards
//! and waits for the replies, and while it waits the shards go on serving other clients. The locks
//! here keep those clients off the transaction's keys until the transaction is done.
//!
//! ## Who takes locks
//!
//! Only a transaction session ([`crate::session`]) HOLDS locks for a while ([`try_take`], [`take`]).
//! An ordinary command runs in one go, so it only has to find its keys free ([`turn`]). If they are
//! not, it queues like everybody else, so a stream of transactions on one key cannot shut it out.
//!
//! With no transaction on this shard, the whole check is one thread-local read ([`in_use`]).
//!
//! ## What can be locked
//!
//! A key, for reading or writing, or the whole shard, for commands that touch keys they do not name
//! (`FLUSHALL`, `KEYS`). A key lock also announces itself on the shard's own queue (the two "intent"
//! modes), which is how a whole-shard lock finds out about the key locks under it.
//!
//! A key is locked by its bytes alone, whatever database it is in. That is a little stricter than it
//! has to be, and it means `SELECT`, `MOVE` and `SWAPDB` do not change what a transaction has to lock.
//!
//! ## Why this cannot deadlock on one shard
//!
//! A request joins the queues of ALL its locks in one step, and in every queue it only ever waits for
//! requests that came before it, so no circle can form. Across shards the sessions take care of it,
//! by waiting in ascending shard order.

use bytes::Bytes;
use ironcache_server::cmd_util::ascii_upper;
use ironcache_server::{CommandClass, KeySpec, Request, classify, command_keys, is_write};
use ironcache_storage::WatchEntry;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use tokio::sync::oneshot;

/// What a request wants to do with a key, or with the whole shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Access {
    /// Only find out whether somebody has changed it (`WATCH`). Others may read it.
    Watch,
    /// Others may read too.
    Read,
    /// Nobody else may touch it.
    Write,
}

impl Access {
    fn to_write(writes: bool) -> Self {
        if writes { Access::Write } else { Access::Read }
    }

    /// What the command `cmd_upper` does with the key that comes `at` among those it names, counted from
    /// 0. Most commands do the same with all of them. The others write to one and only read the rest.
    fn to_key(cmd_upper: &[u8], at: usize) -> Self {
        Access::to_write(match cmd_upper {
            b"SINTERSTORE" | b"SUNIONSTORE" | b"SDIFFSTORE" | b"ZINTERSTORE" | b"ZUNIONSTORE"
            | b"ZDIFFSTORE" | b"ZRANGESTORE" | b"BITOP" | b"PFMERGE" => at == 0,
            // SORT only names a second key when it stores its result there.
            b"COPY" | b"SORT" => at == 1,
            _ => is_write(cmd_upper),
        })
    }
}

/// Everything one request wants to lock on one shard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LockSet {
    /// A lock on the whole shard.
    whole: Option<Access>,
    /// The named keys. Once the set is in use ([`LockSet::settle`]) each key is listed once.
    keys: Vec<(Bytes, Access)>,
}

impl LockSet {
    /// A lock on the whole shard.
    pub(crate) fn whole(access: Access) -> Self {
        LockSet {
            whole: Some(access),
            keys: Vec::new(),
        }
    }

    /// Locks on `keys`, all of them for the same use.
    pub(crate) fn of_keys<'a>(keys: impl IntoIterator<Item = &'a Bytes>, access: Access) -> Self {
        LockSet {
            whole: None,
            keys: keys.into_iter().map(|key| (key.clone(), access)).collect(),
        }
    }

    /// Everything that `requests` touch on a shard that owns all their keys.
    pub(crate) fn of_all<'a>(requests: impl IntoIterator<Item = &'a Request>) -> Self {
        let mut set = LockSet::default();
        for request in requests {
            let cmd_upper = ascii_upper(request.command());
            for (key, access) in keys_of(&cmd_upper, request) {
                set.add_key(key.clone(), access);
            }
            if let Some(access) = whole_shard(&cmd_upper, request) {
                set.add_whole(access);
            }
        }
        set
    }

    /// Add one key.
    pub(crate) fn add_key(&mut self, key: Bytes, access: Access) {
        self.keys.push((key, access));
    }

    /// Add the keys a client watches: until its transaction is done nobody may change them.
    pub(crate) fn add_watched(&mut self, watched: &[WatchEntry]) {
        for entry in watched {
            self.add_key(Bytes::copy_from_slice(&entry.key), Access::Watch);
        }
    }

    /// Add the whole shard.
    pub(crate) fn add_whole(&mut self, access: Access) {
        self.whole = self.whole.max(Some(access));
    }

    /// The keys in it. Under a whole-shard lock these are not all that are locked.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.keys.iter().map(|(key, _)| key.as_ref())
    }

    /// The same, each with what happens to it.
    pub(crate) fn uses(&self) -> impl Iterator<Item = (&[u8], Access)> {
        self.keys
            .iter()
            .map(|(key, access)| (key.as_ref(), *access))
    }

    /// Whether the whole shard is locked for writing.
    pub(crate) fn changes_everything(&self) -> bool {
        self.whole == Some(Access::Write)
    }

    /// Whether the whole shard is locked for reading.
    pub(crate) fn reads_everything(&self) -> bool {
        self.whole == Some(Access::Read)
    }

    /// Whether there is nothing to lock.
    pub(crate) fn is_empty(&self) -> bool {
        self.whole.is_none() && self.keys.is_empty()
    }

    /// Whether anything in the set is locked for writing.
    pub(crate) fn writes(&self) -> bool {
        self.changes_everything() || self.writes_a_key()
    }

    fn writes_a_key(&self) -> bool {
        self.keys.iter().any(|&(_, access)| access == Access::Write)
    }

    /// Bring the set into the form the queues need: each key once, with the stronger of its uses,
    /// and no key at all under a whole-shard lock. Reading the whole shard AND writing some of its
    /// keys takes the whole shard for writing.
    fn settle(mut self) -> Self {
        if self.whole.is_some() {
            if self.writes_a_key() {
                self.whole = Some(Access::Write);
            }
            self.keys.clear();
        } else if self.keys.len() > 1 {
            // The strongest use first: `dedup` keeps the first of each run.
            self.keys
                .sort_unstable_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
            self.keys.dedup_by(|later, first| later.0 == first.0);
        }
        self
    }

    /// The mode this set needs on the shard's own queue.
    fn shard_mode(&self) -> Mode {
        match self.whole {
            Some(Access::Write) => Mode::Exclusive,
            Some(Access::Watch | Access::Read) => Mode::Shared,
            None if self.writes_a_key() => Mode::IntentExclusive,
            None => Mode::IntentShared,
        }
    }
}

/// The keys `request` names, wherever they are, and what it does with them.
pub(crate) fn keys_of<'a>(
    cmd_upper: &[u8],
    request: &'a Request,
) -> impl Iterator<Item = (&'a Bytes, Access)> {
    let keys = match command_keys(cmd_upper, request) {
        KeySpec::None => Vec::new(),
        KeySpec::One(key) => vec![key],
        KeySpec::Many(keys) => keys,
    };
    // The key extraction hands out the bytes of an argument. Find the argument again, to share it
    // instead of copying it. The keys come in the order of the arguments, so this is one pass.
    let args = &request.args;
    let mut from = 0;
    keys.into_iter()
        .enumerate()
        .filter_map(move |(place, key)| {
            let at = (from..args.len()).chain(0..from).find(|&at| {
                std::ptr::eq(args[at].as_ptr(), key.as_ptr()) && args[at].len() == key.len()
            })?;
            from = at + 1;
            Some((&args[at], Access::to_key(cmd_upper, place)))
        })
}

/// How a command that touches keys it does not name uses the shard, or `None` for any other command.
pub(crate) fn whole_shard(cmd_upper: &[u8], request: &Request) -> Option<Access> {
    if classify(cmd_upper) == CommandClass::WholeKeyspace || cmd_upper == b"SWAPDB" {
        Some(Access::to_write(is_write(cmd_upper)))
    } else if matches!(cmd_upper, b"SORT" | b"SORT_RO")
        && ironcache_server::sort_reads_unnamed_keys(request)
    {
        Some(Access::Read)
    } else {
        None
    }
}

/// The mode of one place in a queue. On a key's queue it is `Shared` or `Exclusive`; on the shard's own
/// queue the intent modes stand for "holds locks on some of the keys".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    IntentShared,
    IntentExclusive,
    Shared,
    Exclusive,
}

impl Mode {
    const ALL: [Mode; 4] = [
        Mode::IntentShared,
        Mode::IntentExclusive,
        Mode::Shared,
        Mode::Exclusive,
    ];

    /// Whether the two cannot be held at the same time.
    fn excludes(self, other: Mode) -> bool {
        matches!(
            (self, other),
            (Mode::Exclusive, _)
                | (_, Mode::Exclusive)
                | (Mode::Shared, Mode::IntentExclusive)
                | (Mode::IntentExclusive, Mode::Shared)
        )
    }
}

impl From<Access> for Mode {
    fn from(access: Access) -> Self {
        match access {
            Access::Watch | Access::Read => Mode::Shared,
            Access::Write => Mode::Exclusive,
        }
    }
}

/// How many places there are of each [`Mode`].
#[derive(Debug, Clone, Copy, Default)]
struct Tally([u32; Mode::ALL.len()]);

impl Tally {
    fn add(&mut self, mode: Mode) {
        self.0[mode as usize] += 1;
    }

    fn remove(&mut self, mode: Mode) {
        self.0[mode as usize] -= 1;
    }

    /// Whether any place counted here excludes `mode`.
    fn excludes(&self, mode: Mode) -> bool {
        Mode::ALL
            .into_iter()
            .any(|other| self.0[other as usize] > 0 && other.excludes(mode))
    }
}

/// One request's place in a queue.
#[derive(Debug)]
struct Place {
    request: u64,
    mode: Mode,
    granted: bool,
}

/// The requests for one key, or for the shard as a whole, in the order they came. A place is granted
/// once nothing AHEAD of it excludes it, so nobody is overtaken by a request they have to wait for.
#[derive(Debug, Default)]
struct Queue {
    places: Vec<Place>,
    /// All of them, by mode.
    all: Tally,
    /// The granted ones, by mode.
    granted: Tally,
}

impl Queue {
    /// Take a place at the end. Returns whether it is granted at once.
    fn join(&mut self, request: u64, mode: Mode) -> bool {
        let granted = !self.all.excludes(mode);
        self.places.push(Place {
            request,
            mode,
            granted,
        });
        self.all.add(mode);
        if granted {
            self.granted.add(mode);
        }
        granted
    }

    /// Give up the place of `request`, and call `granted` for every request whose turn that makes it.
    fn leave(&mut self, request: u64, mut granted: impl FnMut(u64)) {
        // Numbers are handed out in ascending order, so the places are sorted by them.
        let Ok(at) = self.places.binary_search_by_key(&request, |p| p.request) else {
            return;
        };
        let left = self.places.remove(at);
        self.all.remove(left.mode);
        if left.granted {
            self.granted.remove(left.mode);
        }
        if self.all.0 == self.granted.0 {
            return; // Nobody is waiting.
        }
        let mut ahead = Tally::default();
        for place in &mut self.places {
            if !place.granted && !ahead.excludes(place.mode) {
                place.granted = true;
                self.granted.add(place.mode);
                granted(place.request);
            }
            ahead.add(place.mode);
        }
    }

    /// The granted places, except that of `request`.
    fn granted_to_others(&self, request: Option<u64>) -> Tally {
        let mut granted = self.granted;
        let own = request.and_then(|request| {
            let at = self.places.binary_search_by_key(&request, |p| p.request);
            at.ok().map(|at| &self.places[at])
        });
        if let Some(own) = own.filter(|own| own.granted) {
            granted.remove(own.mode);
        }
        granted
    }
}

/// A request that does not have all its locks yet.
#[derive(Debug)]
struct Waiting {
    /// How many of its places are not granted.
    places: usize,
    /// Tells it that they all are.
    all_granted: oneshot::Sender<()>,
}

/// All the locks of one shard.
#[derive(Debug, Default)]
struct Table {
    /// The number of the latest request.
    latest: u64,
    shard: Queue,
    keys: HashMap<Bytes, Queue>,
    waiting: HashMap<u64, Waiting>,
}

impl Table {
    /// Whether a place asked for by `set` is excluded by one of `places`: all of them, or the granted.
    fn excludes(&self, set: &LockSet, places: impl Fn(&Queue) -> Tally) -> bool {
        places(&self.shard).excludes(set.shard_mode())
            || set.keys.iter().any(|(key, access)| {
                self.keys
                    .get(key)
                    .is_some_and(|queue| places(queue).excludes((*access).into()))
            })
    }

    /// Join every queue `set` asks for. Returns the number of the request, and how it will hear that
    /// it has all its locks if it does not have them already.
    fn join(&mut self, set: &LockSet) -> (u64, Option<oneshot::Receiver<()>>) {
        self.latest += 1;
        let request = self.latest;
        let mut places = usize::from(!self.shard.join(request, set.shard_mode()));
        for (key, access) in &set.keys {
            let queue = self.keys.entry(key.clone()).or_default();
            places += usize::from(!queue.join(request, (*access).into()));
        }
        if places == 0 {
            return (request, None);
        }
        let (all_granted, turn) = oneshot::channel();
        self.waiting.insert(
            request,
            Waiting {
                places,
                all_granted,
            },
        );
        (request, Some(turn))
    }

    /// Leave every queue `request` joined for `set`, whether it got its locks or not.
    fn leave(&mut self, request: u64, set: &LockSet) {
        let Table {
            shard,
            keys,
            waiting,
            ..
        } = self;
        waiting.remove(&request);
        let mut granted = |request| {
            if let Entry::Occupied(mut entry) = waiting.entry(request) {
                entry.get_mut().places -= 1;
                if entry.get().places == 0 {
                    // It may have stopped waiting; then its own `leave` is on its way.
                    let _ = entry.remove().all_granted.send(());
                }
            }
        };
        shard.leave(request, &mut granted);
        for (key, _) in &set.keys {
            if let Entry::Occupied(mut queue) = keys.entry(key.clone()) {
                queue.get_mut().leave(request, &mut granted);
                if queue.get().places.is_empty() {
                    queue.remove();
                }
            }
        }
    }
}

thread_local! {
    /// How many requests hold or wait for locks on this shard.
    static REQUESTS: Cell<usize> = const { Cell::new(0) };
    static TABLE: RefCell<Table> = RefCell::default();
}

/// The locks of one request. They are given back when this is dropped.
#[derive(Debug)]
#[must_use = "dropping this gives the locks back"]
pub(crate) struct Held {
    request: u64,
    set: LockSet,
}

impl Drop for Held {
    fn drop(&mut self) {
        // The shard's thread may already be on its way out, and its table gone.
        let _ = TABLE.try_with(|table| table.borrow_mut().leave(self.request, &self.set));
        let _ = REQUESTS.try_with(|requests| requests.set(requests.get() - 1));
    }
}

/// Whether anyone holds or waits for a lock on this shard. While nobody does, no command has to look
/// at its keys.
#[inline]
pub(crate) fn in_use() -> bool {
    REQUESTS.get() > 0
}

/// Whether a command that touches `set` has to wait: somebody HOLDS a lock that excludes it. Those who
/// are still waiting do not count. The command is over before they could notice.
pub(crate) fn blocked(set: &LockSet) -> bool {
    blocked_by_others(set, None)
}

/// The same for something that happens under the locks `held`: those are not in its way.
pub(crate) fn blocked_by_others(set: &LockSet, held: Option<&Held>) -> bool {
    in_use() && !set.is_empty() && {
        let request = held.map(|held| held.request);
        // Under a whole-shard lock the keys do not matter, and a key named twice does no harm here.
        TABLE.with_borrow(|table| table.excludes(set, |queue| queue.granted_to_others(request)))
    }
}

/// Take every lock in `set`, or none if anyone else has one of them or is waiting for it.
pub(crate) fn try_take(set: LockSet) -> Option<Held> {
    let set = set.settle();
    TABLE.with_borrow_mut(|table| {
        if table.excludes(&set, |queue| queue.all) {
            return None;
        }
        let (request, _) = table.join(&set);
        REQUESTS.set(REQUESTS.get() + 1);
        Some(Held { request, set })
    })
}

/// Take every lock in `set`, waiting in line for them. The place in the line is there when this returns, before anybody
/// waits for the future. Giving up on that gives up the place.
pub(crate) fn take(set: LockSet) -> impl Future<Output = Held> {
    let set = set.settle();
    let (request, turn) = TABLE.with_borrow_mut(|table| table.join(&set));
    REQUESTS.set(REQUESTS.get() + 1);
    let held = Held { request, set };
    async move {
        if let Some(turn) = turn {
            // The other end stays in the table until every place is granted, so this cannot fail.
            let _ = turn.await;
        }
        held
    }
}

/// Wait until a command that touches `set` may run. Keep the answer until it HAS run: a command that
/// had to wait holds its locks for that long.
pub(crate) async fn turn(set: LockSet) -> Option<Held> {
    if blocked(&set) {
        Some(take(set).await)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "locks_tests.rs"]
mod tests;

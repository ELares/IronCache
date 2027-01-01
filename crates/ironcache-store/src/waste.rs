// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a shard has thrown away and not freed yet.
//!
//! To free all keys of a shard, or a list with a million elements, takes many milliseconds, because each of them has an
//! allocation of its own. Nobody else would have a turn meanwhile. So the store only puts such things here, whatever has
//! removed them, and the shard frees them little by little, between its commands ([`ShardStore::free_some`]).
//!
//! **They are off the count of the shard** ([`ShardStore::used`]), because to evict keys for something that is about to go
//! would be wrong. The accounting hook hears of them, as of the tables that are lent ([`crate::freeze`]).
//!
//! **The shard does not need more memory because of this.** New data could come quicker than the old data goes: when a
//! cache is filled again after a `FLUSHALL`, or when a replica begins from scratch. So old and new together may only take
//! what the shard had before, and a little more. Who wants to add something beyond that first has to free as much
//! ([`ShardStore::keep_up`]).

use crate::kvobj::{CollVal, Entry, ListVal};
use crate::{HashTable, ShardStore};
#[cfg(not(feature = "hashbrown-index"))]
use ironcache_dashtable::index::Segment;
use ironcache_storage::{AccountingHook, EvictionHook};
use std::collections::VecDeque;
use std::{fmt, iter, mem};

/// Something that takes long to free. Each step frees a piece of it, which takes some microseconds, and says about how
/// many bytes that were.
pub(crate) type Pieces = Box<dyn Iterator<Item = usize>>;

/// A collection with no more elements than this is freed at once, and so are no more keys than this. That takes 10 to 100
/// microseconds.
const FEW: usize = 1_000;

/// So many elements, or keys, are one piece.
const PIECE: usize = 64;

/// In a table that goes, each collection with more elements than this is a piece of its own.
const SOME: usize = 16;

/// While something is waiting here, a shard may take an eighth more than it had before, but no more than so many bytes.
const MORE: usize = 4 << 20;

/// Free all of these, piece by piece. `cost` is what one of them has allocated for itself.
pub(crate) fn in_pieces<T>(
    all: impl IntoIterator<Item = T>,
    cost: impl Fn(&T) -> usize,
) -> impl Iterator<Item = usize> {
    let mut all = all.into_iter();
    iter::from_fn(move || {
        let mut bytes = None;
        for one in all.by_ref().take(PIECE) {
            *bytes.get_or_insert(0) += cost(&one);
        }
        bytes
    })
}

/// These pieces come to `bytes` in the end. What they were in goes last.
fn counted(pieces: impl Iterator<Item = usize> + 'static, bytes: usize) -> Pieces {
    let (mut pieces, mut left) = (Some(pieces), bytes);
    Box::new(iter::from_fn(move || {
        let freed = pieces.as_mut()?.next();
        if freed.is_none() {
            pieces = None;
        }
        let freed = freed.map_or(left, |freed| freed.min(left));
        left -= freed;
        Some(freed)
    }))
}

/// If this is a collection with more than `few` elements, take it out of its entry, to free it piece by piece. Returns
/// what the whole entry costs as well.
fn take_apart(entry: &mut Entry, few: usize) -> Option<(Pieces, usize)> {
    if entry.collection_len()? <= few {
        return None;
    }
    let bytes = entry.accounted_bytes();
    let value = mem::replace(entry.as_coll_val_mut()?, CollVal::List(ListVal::new()));
    Some((counted(value.into_pieces(), bytes), bytes))
}

/// Free these tables and everything in them, piece by piece.
fn tables_in_pieces(tables: Vec<HashTable<Entry>>) -> impl Iterator<Item = usize> {
    let mut groups = tables.into_iter().flat_map(into_groups);
    let mut collections: Vec<Pieces> = Vec::new();
    iter::from_fn(move || {
        while let Some(collection) = collections.last_mut() {
            if let Some(bytes) = collection.next() {
                return Some(bytes);
            }
            collections.pop();
        }
        let (mut group, mut bytes) = (groups.next()?, 0);
        group.for_each_mut(|entry| match take_apart(entry, SOME) {
            Some((collection, _)) => collections.push(collection),
            None => bytes += entry.accounted_bytes(),
        });
        Some(bytes)
    })
}

/// The entries of this table, about [`PIECE`] at a time.
#[cfg(not(feature = "hashbrown-index"))]
fn into_groups(table: HashTable<Entry>) -> impl Iterator<Item = Segment<Entry>> {
    table.into_segments().flatten()
}

#[cfg(feature = "hashbrown-index")]
fn into_groups(table: HashTable<Entry>) -> impl Iterator<Item = Group> {
    let mut entries = table.into_iter();
    iter::from_fn(move || {
        let group: Vec<Entry> = entries.by_ref().take(PIECE).collect();
        (!group.is_empty()).then_some(Group(group))
    })
}

/// In place of a segment of the other kind of table.
#[cfg(feature = "hashbrown-index")]
struct Group(Vec<Entry>);

#[cfg(feature = "hashbrown-index")]
impl Group {
    fn for_each_mut(&mut self, visit: impl FnMut(&mut Entry)) {
        self.0.iter_mut().for_each(visit);
    }
}

/// See the module documentation.
#[derive(Default)]
pub(crate) struct Waste {
    /// The oldest comes first.
    all: VecDeque<Pieces>,
    /// What all of it costs.
    bytes: usize,
    /// So much the shard may have, together with this.
    limit: usize,
}

impl fmt::Debug for Waste {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Waste")
            .field("len", &self.all.len())
            .field("bytes", &self.bytes)
            .field("limit", &self.limit)
            .finish()
    }
}

impl Waste {
    /// What all of it costs.
    #[inline]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Free a piece. Returns whether there was one.
    fn free(&mut self) -> bool {
        while let Some(oldest) = self.all.front_mut() {
            if let Some(bytes) = oldest.next() {
                self.bytes -= bytes;
                return true;
            }
            self.all.pop_front();
        }
        *self = Waste::default();
        false
    }
}

impl<E: EvictionHook, A: AccountingHook> ShardStore<E, A> {
    /// Whether this shard has thrown something away that is not freed yet.
    #[must_use]
    pub fn has_waste(&self) -> bool {
        !self.waste.all.is_empty()
    }

    /// How many bytes of it are still there.
    #[must_use]
    pub fn waste_bytes(&self) -> usize {
        self.waste.bytes
    }

    /// So many bytes are in use for this shard: its data, and what it has removed and is still there.
    #[must_use]
    pub fn bytes_in_use(&self) -> usize {
        self.used as usize + self.lent.bytes() + self.waste.bytes
    }

    /// Free a piece of what this shard has thrown away, which takes some microseconds. Returns whether there was one.
    ///
    /// Somebody has to do this again and again between the commands.
    pub fn free_some(&mut self) -> bool {
        let before = self.waste.bytes;
        let was_there = self.waste.free();
        if self.waste.bytes != before {
            self.tell_what_is_held();
        }
        was_there
    }

    /// The shard has no more use for `entry`, which is off its count already. It counts `instead` bytes that have come for
    /// it.
    #[inline]
    pub(crate) fn throw_away(&mut self, mut entry: Entry, instead: usize) {
        if entry.collection_len().is_some_and(|len| len > FEW) {
            self.throw_away_large(&mut entry, instead);
        }
    }

    #[cold]
    fn throw_away_large(&mut self, entry: &mut Entry, instead: usize) {
        let now = self.used as usize + entry.accounted_bytes();
        self.add_large(entry, now.saturating_sub(instead));
    }

    /// The same for these tables with everything in them. They have cost `bytes`.
    pub(crate) fn throw_away_tables(&mut self, tables: Vec<HashTable<Entry>>, bytes: usize) {
        let before = self.used as usize + bytes;
        let keys = tables.iter().map(HashTable::len).sum::<usize>();
        if keys > FEW {
            self.add_waste(counted(tables_in_pieces(tables), bytes), bytes, before);
            return;
        }
        for mut group in tables.into_iter().flat_map(into_groups) {
            group.for_each_mut(|entry| self.add_large(entry, before));
        }
    }

    /// Keep what is in `entry` for later if it is a large collection.
    fn add_large(&mut self, entry: &mut Entry, before: usize) {
        if let Some((pieces, bytes)) = take_apart(entry, FEW) {
            self.add_waste(pieces, bytes, before);
        }
    }

    /// These `bytes` have to go. They are a part of what the shard had `before` the command that has removed them.
    fn add_waste(&mut self, pieces: Pieces, bytes: usize, before: usize) {
        self.waste.all.push_back(pieces);
        self.waste.bytes += bytes;
        self.waste.limit = self.waste.limit.max(before + (before / 8).min(MORE));
        self.tell_what_is_held();
        self.keep_up();
    }

    /// Free as much as it takes for the shard not to go beyond the limit. It has just come to have more.
    #[cold]
    pub(crate) fn keep_up(&mut self) {
        while self.used as usize + self.waste.bytes > self.waste.limit && self.free_some() {}
    }

    /// Tell the accounting hook how much of what is off the count is still there.
    pub(crate) fn tell_what_is_held(&mut self) {
        let bytes = self.lent.bytes() + self.waste.bytes;
        self.accounting.set_held(bytes);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! [`DashIndex`]: the KEY-IN-OBJECT, EXPLICIT-HASH Dash index (#285). The store has its keys in such tables.
//!
//! A table has ONLY the entry objects (the key lives INSIDE one), and every operation takes the 64-bit hash plus an
//! `eq` closure from the caller (the store hashes with its own hasher and compares against
//! the embedded key). That is how `hashbrown::HashTable` has it as well, and the SHAPE of the API is the same: the store
//! can be built on either of the two (its feature `hashbrown-index`), and only its imports differ.
//!
//! ## Shape (extendible hashing)
//!
//! A DIRECTORY of `2^global_depth` entries maps the TOP `global_depth` bits of the caller's
//! hash to a SEGMENT; a full segment SPLITS (one new segment, records repartitioned by one
//! more top hash bit) and the directory DOUBLES (a pointer-array copy, never a record
//! rehash) only when a split would exceed the global depth. Growth is therefore incremental
//! with no power-of-two doubling trough, which is the #285 memory thesis. The 1-byte
//! FINGERPRINT (the hash's low byte, disjoint from the top routing bits) gates every probe
//! so non-matching slots are skipped without running the caller's `eq`.
//!
//! Removal runs the same steps backwards: two buddy segments that have become sparse MERGE, and
//! the directory HALVES once no segment needs its full depth. A table that has lost its records,
//! to eviction for example, does not keep their space.
//!
//! Because the table does NOT store hashes (1 fingerprint byte per record, matching
//! hashbrown's 1 control byte per bucket), every operation that can MOVE records (a split
//! during `entry`, a pre-size in `reserve`) takes a `hasher` closure to recompute a
//! record's hash from the object, exactly as `hashbrown::HashTable`'s `entry`/`reserve` do.
//!
//! ## The DENSE segment layout
//!
//! A segment is ONE inline block: a packed fingerprint array `[u8; SEGMENT_CAP]`, then the
//! record slots `[MaybeUninit<T>; SEGMENT_CAP]`, with `len` marking the initialized prefix
//! of both. Records are PACKED (`0..len`; removal back-swaps), so no occupancy bitmap is
//! needed. Segments live by value in one array, so the whole table is the
//! directory + ONE segment array allocation: a probe is directory load -> segment load ->
//! a fingerprint scan over contiguous bytes -> the matching slot, with no per-segment heap
//! indirection. (Two `Vec` indirections per probe made a hit about ten times as slow as in
//! hashbrown, `crates/ironcache-bench/benches/dashindex.rs`.) The
//! fingerprint prescan is a plain byte loop over `[u8; 64]`, which LLVM vectorizes.
//!
//! That is how it is for a table with up to 512 segments, which is enough for about 23,000 records. An
//! array has to move when it grows, and that takes longer and longer. So a larger table has its other
//! segments in parts that stay where they are (`parts.rs`).
//!
//! The pathological FORCE-PLACE path (see the guards in [`DashIndex::entry`]) spills past
//! the inline capacity into `overflow: Option<Box<Vec<(u8, T)>>>` -- one pointer-width in
//! the common segment (`None`), a rarely-taken branch on probes, and linear growth for the
//! inseparable-records regime.
//!
//! ### The `unsafe` inventory and its invariant
//!
//! This module's ONLY `unsafe` is `MaybeUninit` slot management inside [`Segment`], all of
//! it downstream of ONE invariant: `items[0..len]` are initialized and everything at
//! `len..` is logically uninitialized (moved-out or never written). Every `unsafe` block
//! states which side of that invariant it relies on. Structural moves of whole segments
//! (their array growing on a split) are plain bitwise moves: a segment holds no
//! self-referential pointers. Drop/Clone are manual: `Drop` drops exactly the initialized
//! prefix; `Clone` clones it behind a panic guard (a mid-clone panic drops the cloned
//! prefix rather than leaking). The gate for all of this is `miri` over the crate's test
//! suite (the oracle parity tests hammer these paths with drop-observing payloads) plus
//! the store's full suite, which runs on this index by default.
//!
//! ## The zero-allocation empty table (a store constraint)
//!
//! The store keeps `slots_per_db` (default 256) index tables PER TOUCHED DB and relies on
//! an EMPTY table allocating nothing ("256 empty tables cost a few KB"). [`DashIndex::new`]
//! therefore allocates NOTHING (empty directory, no segments); the first insert or
//! `reserve` lazily creates the depth-0 single-segment shape. `hashbrown::HashTable::new`
//! makes the same promise (no bucket array until first insert).
//!
//! ## Determinism (ADR-0003)
//!
//! The table stores no hasher and draws no randomness: routing, splits, and iteration
//! order are pure functions of the op history and the CALLER-supplied hashes. (The store
//! feeds its per-run table hash here, exactly as it does hashbrown's explicit-hash API. The
//! order in which `KEYS` and `SCAN` give the keys follows from that hash.)

use core::mem::MaybeUninit;

pub use crate::parts::Allocations;
use crate::parts::Parts;

/// The inline record capacity of a segment; an insert into a full segment forces a SPLIT.
/// 64 keeps the fingerprint prescan at one `[u8; 64]` sweep (~a cache line of work, and a
/// shape LLVM vectorizes) while amortizing the per-segment fixed costs across enough
/// records. Geometry stays tunable against the microbench (DASHTABLE.md "Parameter
/// tuning") -- but the REAL bound is 64, enforced below: [`Segment::match_mask`] packs one
/// match bit per inline slot into a `u64` (and `len` is a `u8`, the looser bound).
const SEGMENT_CAP: usize = 64;
const _: () = assert!(
    SEGMENT_CAP <= 64,
    "match_mask packs one match bit per slot into a u64"
);

/// The hard cap on the directory depth: splitting a segment already at this global depth is refused
/// and the record FORCE-PLACED past the segment cap instead (the segment grows linearly -- correct,
/// just slower to probe). At depth 20 the directory has 2^20 entries, and the table holds more than 40
/// million records, so with a well-mixed 64-bit hash only one that is larger than that gets there. The
/// cap exists so hash-crafted (or astronomically unlucky) shared top-bit prefixes cannot drive
/// unbounded directory doubling.
const MAX_GLOBAL_DEPTH: u8 = 20;

/// How many of the first bits of a hash make a place ([`DashIndex::visit_from`]). The hashes in two
/// different segments never differ in later bits only.
pub const PLACE_BITS: u32 = MAX_GLOBAL_DEPTH as u32;

/// Two buddy segments merge when they hold no more than this many records together. A segment
/// splits when it is full, at [`SEGMENT_CAP`]; the gap between the two keeps a table that gains and
/// loses records in turn from merging and splitting the same segment again and again.
const MERGE_AT: usize = SEGMENT_CAP * 5 / 8;

/// The split-retry bound per insert: a backstop on loop iterations. The REAL guards against
/// pathological collisions are [`MAX_GLOBAL_DEPTH`] and the futility fast-path in
/// [`DashIndex::entry`] (see there); this bound only caps the loop count.
const MAX_SPLITS: u32 = 64;

/// The 1-byte fingerprint of a hash: the low byte, disjoint from the TOP bits the directory indexes,
/// so it carries independent entropy.
#[allow(clippy::cast_possible_truncation)] // masked to one byte, so the cast is exact.
fn fingerprint(h: u64) -> u8 {
    (h & 0xFF) as u8
}

/// Whether the `n`-th bit from the TOP of `h` (1-indexed) is set. `n` is in `1..=64`.
fn bit_from_top(h: u64, n: u8) -> bool {
    (h >> (64 - u32::from(n))) & 1 == 1
}

/// Where a probe found a record: in the segment's inline slots or its overflow spill.
#[derive(Clone, Copy, Debug)]
enum Loc {
    /// Index into the initialized inline prefix (`< len`).
    Inline(usize),
    /// Index into the overflow `Vec` (present only after a force-place).
    Overflow(usize),
}

/// Where a record is in its table ([`DashIndex::find_bucket_index`]). This is good until something is
/// put into the table or taken out of it, and the same record of a clone is at the same place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bucket {
    segment: u32,
    /// An inline slot, or from [`SEGMENT_CAP`] on a place in the overflow spill.
    slot: u32,
}

/// One segment: the extendible-hashing LOCAL depth, the initialized-prefix length, the
/// packed fingerprints, the inline record slots, and the pathological overflow spill. See
/// the module doc ("The DENSE segment layout") for the layout rationale and the `unsafe`
/// invariant (`items[0..len]` initialized; `len..` logically uninitialized).
/// LAYOUT (`repr(C, align(64))`, the probe-locality fix): `fps` is the FIRST field
/// and the segment is cache-line aligned, so the fingerprint prescan -- the one memory
/// touch every probe makes before the matched item -- reads EXACTLY ONE cache line. The
/// prior layout put `fps` at offset 2 of a 592-byte (non-64-multiple) stride: the scan
/// straddled two lines at a drifting alignment, and the differential profile localized the
/// dash arm's entire deficit to exactly this read path (`expire_if_due` +1.9pp). The
/// alignment pads the segment 592 -> 640 bytes (+48 per segment, ~+1 byte/key at organic
/// load), a deliberate probe-latency-for-memory trade the organic sweep still clears.
#[repr(C, align(64))]
pub struct Segment<T> {
    /// `fps[i]` is the fingerprint of `items[i]` for `i < len`; bytes at `len..` are
    /// stale/meaningless (the branchless [`Self::match_mask`] scans them, then provably
    /// masks their bits off). FIRST field, line-0-aligned: see the layout note above.
    fps: [u8; SEGMENT_CAP],
    /// How many of the first bits all hashes of its records have in common.
    local_depth: u8,
    /// The number of initialized inline records: `items[0..len]` are initialized,
    /// `fps[0..len]` are their fingerprints. Always `<= SEGMENT_CAP`.
    len: u8,
    /// These bits, as a number. With them a segment knows its part of the directory
    /// ([`DashIndex::point_to`]). This takes no space, the slots begin at a multiple of 8 anyway.
    prefix: u32,
    items: [MaybeUninit<T>; SEGMENT_CAP],
    /// The FORCE-PLACE spill (see [`DashIndex::entry`]'s guards): `None` in every
    /// non-pathological segment (one pointer-width), a boxed `(fingerprint, record)` list
    /// otherwise. Probes and iteration consult it whenever present. The `Box` around the
    /// `Vec` is DELIBERATE (clippy's advice to drop it is wrong here): a bare
    /// `Option<Vec<..>>` is 24 inline bytes in EVERY segment of every table, paid for a
    /// spill that pathological collisions alone create; boxing keeps the common segment at
    /// one pointer-width and pushes the 24-byte Vec header behind it only when the spill
    /// actually exists.
    #[allow(clippy::box_collection)]
    overflow: Option<Box<Vec<(u8, T)>>>,
}

impl<T> Segment<T> {
    fn new(local_depth: u8, prefix: u32) -> Self {
        Segment {
            local_depth,
            len: 0,
            prefix,
            fps: [0; SEGMENT_CAP],
            items: [const { MaybeUninit::uninit() }; SEGMENT_CAP],
            overflow: None,
        }
    }

    /// The total live records (inline + overflow).
    fn count(&self) -> usize {
        usize::from(self.len) + self.overflow.as_ref().map_or(0, |ov| ov.len())
    }

    /// The branchless fingerprint pre-scan: one match bit per inline slot. This two-phase
    /// probe (mask, THEN `eq` on set bits) is what closes the gap on hashbrown's SIMD group
    /// probe -- a fused scan with the `eq` call inside the loop defeats vectorization and
    /// measured ~6x slower.
    ///
    /// The scan goes over the WHOLE fixed `[u8; 64]` with no early exit, and in two steps: a
    /// byte per slot that is 1 or 0, which are four vector comparisons, and then eight bits out
    /// of each eight bytes with one multiplication. That is 66 instructions on x86-64 and 48 on
    /// aarch64. (With one step, `mask |= u64::from(f == fp) << i`, the compiler widens every
    /// byte to 64 bits before it shifts it, which took about 600 and 196.)
    fn match_mask(&self, fp: u8) -> u64 {
        // It moves the lowest bit of byte `i` to bit 56 + `i`. No two bits get to the same place.
        const GATHER: u64 = 0x0102_0408_1020_4080;
        let mut matches = [[0; 8]; SEGMENT_CAP / 8];
        for (matches, f) in matches.as_flattened_mut().iter_mut().zip(&self.fps) {
            *matches = u8::from(*f == fp);
        }
        let mut mask = 0;
        for (i, eight) in matches.into_iter().enumerate() {
            mask |= (u64::from_le_bytes(eight).wrapping_mul(GATHER) >> 56) << (8 * i);
        }
        let len = usize::from(self.len);
        if len < SEGMENT_CAP {
            mask &= (1u64 << len) - 1;
        }
        mask
    }

    /// The probe: the location of the record whose fingerprint matches AND whose object
    /// satisfies `eq`. The fingerprint gate ([`Self::match_mask`]) means `eq` runs only on
    /// the ~1/256 of records whose hash low byte collides.
    fn locate(&self, fp: u8, mut eq: impl FnMut(&T) -> bool) -> Option<Loc> {
        let mut mask = self.match_mask(fp);
        while mask != 0 {
            #[allow(clippy::cast_possible_truncation)] // trailing_zeros of a u64 is <= 64.
            let i = mask.trailing_zeros() as usize;
            mask &= mask - 1; // clear the lowest set bit
            // SAFETY: `match_mask` trimmed the mask to `0..len`, so `items[i]` is
            // initialized (the segment invariant).
            if eq(unsafe { self.items[i].assume_init_ref() }) {
                return Some(Loc::Inline(i));
            }
        }
        if let Some(ov) = &self.overflow {
            for (i, (f, item)) in ov.iter().enumerate() {
                if *f == fp && eq(item) {
                    return Some(Loc::Overflow(i));
                }
            }
        }
        None
    }

    /// A shared borrow of the record at `loc`. `loc` must have come from THIS segment's
    /// [`Self::locate`]/[`Self::push`]/[`Self::numbered`] with no intervening mutation (the
    /// callers hold the table's borrow, so the type system enforces that).
    fn get(&self, loc: Loc) -> &T {
        match loc {
            // SAFETY: a `Loc::Inline` is only ever constructed with `i < len` (locate /
            // push / numbered), and no mutation intervened, so the slot is initialized.
            Loc::Inline(i) => unsafe { self.items[i].assume_init_ref() },
            Loc::Overflow(i) => &self.overflow.as_ref().expect("overflow loc implies spill")[i].1,
        }
    }

    /// A mutable borrow of the record at `loc` (same contract as [`Self::get`]).
    fn get_mut(&mut self, loc: Loc) -> &mut T {
        match loc {
            // SAFETY: as in `get`: the loc came from this segment with `i < len`.
            Loc::Inline(i) => unsafe { self.items[i].assume_init_mut() },
            Loc::Overflow(i) => {
                &mut self.overflow.as_mut().expect("overflow loc implies spill")[i].1
            }
        }
    }

    /// The location with this number ([`Bucket::slot`]), if there is a record at it.
    fn numbered(&self, slot: usize) -> Option<Loc> {
        if slot < usize::from(self.len) {
            return Some(Loc::Inline(slot));
        }
        let spill = self.overflow.as_ref()?;
        let place = slot.checked_sub(SEGMENT_CAP)?;
        (place < spill.len()).then_some(Loc::Overflow(place))
    }

    /// Place a record, returning where it landed: the next inline slot, or the overflow
    /// spill when the inline block is full (the force-place path).
    fn push(&mut self, fp: u8, item: T) -> Loc {
        let len = usize::from(self.len);
        if len < SEGMENT_CAP {
            self.fps[len] = fp;
            self.items[len].write(item);
            self.len += 1;
            Loc::Inline(len)
        } else {
            let ov = self.overflow.get_or_insert_with(Box::default);
            ov.push((fp, item));
            Loc::Overflow(ov.len() - 1)
        }
    }

    /// Remove and return the record at `loc` (same loc contract as [`Self::get`]).
    /// Inline removal back-swaps the last record into the hole so the prefix stays packed.
    fn remove_at(&mut self, loc: Loc) -> T {
        match loc {
            Loc::Inline(i) => {
                let last = usize::from(self.len) - 1;
                // SAFETY: `i <= last < len` and `items[0..len]` are initialized. The read
                // moves the record OUT of slot `i`; the swap below then bitwise-moves the
                // last record into the hole (swapping the moved-out residue to `last`),
                // and `len -= 1` marks slot `last` logically uninitialized -- so every
                // record is owned exactly once and `Drop` never sees the residue.
                let item = unsafe { self.items[i].assume_init_read() };
                if i != last {
                    self.fps[i] = self.fps[last];
                    self.items.swap(i, last);
                }
                self.len -= 1;
                item
            }
            Loc::Overflow(i) => {
                let ov = self.overflow.as_mut().expect("overflow loc implies spill");
                let (_, item) = ov.swap_remove(i);
                if ov.is_empty() {
                    // Drop the spill so the common no-overflow probe fast path returns.
                    self.overflow = None;
                }
                item
            }
        }
    }

    /// Move EVERY record out (inline + overflow), leaving the segment empty. Used by the
    /// split to repartition. The output `Vec` is pre-sized, so the per-record pushes below
    /// cannot allocate (an allocation failure before any record is read leaves the
    /// segment untouched).
    fn drain_all(&mut self) -> Vec<(u8, T)> {
        let n = usize::from(self.len);
        let mut out = Vec::with_capacity(self.count());
        // Zero `len` BEFORE the reads: from here on `Drop` owns nothing in the inline
        // block, so even if a caller-visible panic interrupted the loop (it cannot --
        // nothing below panics -- but belt-and-suspenders), no slot is double-dropped.
        self.len = 0;
        for i in 0..n {
            // SAFETY: `items[0..n]` were initialized (the invariant before `len` was
            // zeroed); each slot is read out exactly once and never touched again.
            let item = unsafe { self.items[i].assume_init_read() };
            out.push((self.fps[i], item));
        }
        if let Some(ov) = self.overflow.take() {
            out.extend(*ov);
        }
        out
    }

    /// Call `visit` with each of its records.
    pub fn for_each_mut(&mut self, mut visit: impl FnMut(&mut T)) {
        let spilled = self.overflow.as_ref().map_or(0, |ov| ov.len());
        let inline = (0..usize::from(self.len)).map(Loc::Inline);
        for loc in inline.chain((0..spilled).map(Loc::Overflow)) {
            visit(self.get_mut(loc));
        }
    }

    /// Iterate every live record (inline prefix, then the overflow spill).
    fn iter(&self) -> impl Iterator<Item = &T> {
        self.items[..usize::from(self.len)]
            .iter()
            // SAFETY: `items[0..len]` are initialized (the segment invariant), and the
            // shared borrow of `self` pins `len` for the iterator's lifetime.
            .map(|slot| unsafe { slot.assume_init_ref() })
            .chain(
                self.overflow
                    .iter()
                    .flat_map(|ov| ov.iter().map(|(_, item)| item)),
            )
    }

    /// Whether EVERY live record's fingerprint equals `fp` (the cheap futility prefilter;
    /// see [`DashIndex::entry`]).
    fn all_fps_equal(&self, fp: u8) -> bool {
        self.fps[..usize::from(self.len)].iter().all(|&f| f == fp)
            && self
                .overflow
                .as_ref()
                .is_none_or(|ov| ov.iter().all(|(f, _)| *f == fp))
    }
}

impl<T> Drop for Segment<T> {
    fn drop(&mut self) {
        for slot in &mut self.items[..usize::from(self.len)] {
            // SAFETY: `items[0..len]` are initialized (the segment invariant); each is
            // dropped exactly once here, and the segment is never used again. The
            // overflow `Vec` drops itself after this body.
            unsafe { slot.assume_init_drop() };
        }
    }
}

/// The panic guard for [`Segment`]'s manual `Clone`: `T::clone` is user code and may panic
/// mid-prefix; the guard drops the records cloned so far so nothing leaks (the source
/// segment is untouched). On success the clone loop forgets the guard and ownership passes
/// to the new segment.
struct PrefixGuard<'a, T> {
    items: &'a mut [MaybeUninit<T>; SEGMENT_CAP],
    done: usize,
}

impl<T> Drop for PrefixGuard<'_, T> {
    fn drop(&mut self) {
        for slot in &mut self.items[..self.done] {
            // SAFETY: slots `0..done` were initialized by the clone loop that owns the
            // guard (see `Segment::clone`).
            unsafe { slot.assume_init_drop() };
        }
    }
}

impl<T: Clone> Clone for Segment<T> {
    fn clone(&self) -> Self {
        let mut items: [MaybeUninit<T>; SEGMENT_CAP] =
            [const { MaybeUninit::uninit() }; SEGMENT_CAP];
        let mut guard = PrefixGuard {
            items: &mut items,
            done: 0,
        };
        for i in 0..usize::from(self.len) {
            // SAFETY: source `items[0..len]` are initialized (the segment invariant).
            let src = unsafe { self.items[i].assume_init_ref() };
            guard.items[i].write(src.clone());
            guard.done = i + 1;
        }
        // Clone the overflow BEFORE forgetting the guard: `T::clone` in the spill is user
        // code too, and with the guard already forgotten a panic there would leak every
        // freshly cloned inline record (the bare `MaybeUninit` array drops nothing) --
        // proven by an adversarial probe under miri. With this ordering the unwind runs
        // through the still-armed guard, which drops the cloned prefix.
        let overflow = self.overflow.clone();
        core::mem::forget(guard);
        Segment {
            local_depth: self.local_depth,
            len: self.len,
            prefix: self.prefix,
            fps: self.fps,
            items,
            overflow,
        }
    }
}

impl<T> core::fmt::Debug for Segment<T> {
    /// Structural debug only (depths + counts): the record slots are `MaybeUninit`, so a
    /// derived impl is impossible, and the store's `Debug` (a derive over the shard store)
    /// only needs the shape to render.
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Segment")
            .field("local_depth", &self.local_depth)
            .field("len", &self.len)
            .field("overflow", &self.overflow.as_ref().map_or(0, |ov| ov.len()))
            .finish_non_exhaustive()
    }
}

/// A Dash-style extendible-hashing index over key-in-object records `T`, with the same
/// explicit-hash API shape as `hashbrown::HashTable<T>`. See the module doc.
///
/// `Debug` because the store derives `Debug` on the shard store that embeds its tables
/// (hashbrown's table is `Debug` too, so the derive must hold under either backend).
#[derive(Debug)]
pub struct DashIndex<T> {
    global_depth: u8,
    /// How many segments have a local depth equal to the global one. Without any, the directory is
    /// twice as long as it has to be.
    deepest: u32,
    /// `2^global_depth` entries (or EMPTY before the first insert -- the zero-allocation
    /// empty state), each an index into [`Self::segments`]. `u32`: the directory is the one
    /// structure aliasing multiplies, so halving its entry width vs `usize` matters at high
    /// depths, and 4 billion segments is far beyond any per-slot table's reach.
    directory: Box<[u32]>,
    segments: Parts<Segment<T>>,
    len: usize,
}

impl<T> Clone for DashIndex<T>
where
    T: Clone,
{
    /// A DEEP clone (directory + every segment + every record). The store's #576 per-slot
    /// Arc copy-on-write depends on exactly this: `Arc::make_mut` on a frozen slot deep-
    /// clones the table so the save keeps the frozen records while writes proceed.
    fn clone(&self) -> Self {
        DashIndex {
            global_depth: self.global_depth,
            deepest: self.deepest,
            directory: self.directory.clone(),
            segments: self.segments.clone(),
            len: self.len,
        }
    }
}

impl<T> Default for DashIndex<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> DashIndex<T> {
    /// An empty index that allocates NOTHING (see the module doc: the store keeps hundreds
    /// of empty per-slot tables, so the empty state must be free, like
    /// `hashbrown::HashTable::new`). The depth-0 single-segment shape is created lazily by
    /// the first insert or `reserve`.
    #[must_use]
    pub fn new() -> Self {
        DashIndex {
            global_depth: 0,
            deepest: 0,
            directory: Box::default(),
            segments: Parts::new(),
            len: 0,
        }
    }

    /// The number of live records. O(1) (DBSIZE sums this per slot table).
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the index holds no records.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The current global depth (the directory holds `2^global_depth` entries once
    /// initialized). Introspection for tests + tuning.
    #[must_use]
    pub fn global_depth(&self) -> u8 {
        self.global_depth
    }

    /// The number of live segments (0 for an empty table; one more per split, one less per merge).
    /// Introspection for tests + tuning.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// What the table has allocated: the directory and the segments. The overflow spills of colliding
    /// records are not included.
    #[must_use]
    #[inline]
    pub fn allocations(&self) -> Allocations {
        self.segments.allocations(self.directory.len())
    }

    /// What these `allocations` of such a table cost, if one of `n` bytes costs `cost(n)`.
    #[must_use]
    pub fn cost(allocations: Allocations, cost: impl Fn(usize) -> usize) -> usize {
        let directory = cost(allocations.directory * size_of::<u32>());
        directory + Parts::<Segment<T>>::cost(allocations, cost)
    }

    /// The directory index for a hash: the top `global_depth` bits (0 at depth 0, where a
    /// 64-bit shift would be undefined). The caller must ensure the directory is non-empty.
    #[allow(clippy::cast_possible_truncation)] // < 2^global_depth <= directory.len(), always in range.
    fn dir_index(&self, h: u64) -> usize {
        if self.global_depth == 0 {
            0
        } else {
            (h >> (64 - u32::from(self.global_depth))) as usize
        }
    }

    /// The segment index routed to by `h`, or `None` while the table is still the
    /// zero-allocation empty shape.
    fn route(&self, h: u64) -> Option<usize> {
        if self.directory.is_empty() {
            None
        } else {
            Some(self.directory[self.dir_index(h)] as usize)
        }
    }

    /// Create the depth-0 single-segment shape on the first mutation. Until then the table takes no memory.
    fn ensure_init(&mut self) {
        if self.directory.is_empty() {
            self.directory = Box::new([0]);
            self.segments.push(Segment::new(0, 0));
            self.deepest = 1;
        }
    }

    /// Look up the record for `hash` whose object satisfies `eq` (shared).
    ///
    /// Mirrors `hashbrown::HashTable::find`: the caller supplies the full 64-bit hash (the
    /// store's table hash of the key) and an `eq` that compares the EMBEDDED key.
    #[must_use]
    pub fn find(&self, hash: u64, eq: impl FnMut(&T) -> bool) -> Option<&T> {
        let seg = &self.segments[self.route(hash)?];
        let loc = seg.locate(fingerprint(hash), eq)?;
        Some(seg.get(loc))
    }

    /// Look up the record for `hash` whose object satisfies `eq` (mutable).
    ///
    /// Mirrors `hashbrown::HashTable::find_mut`. The caller must not mutate the embedded
    /// key in a way that changes its hash (the same contract hashbrown documents).
    #[must_use]
    pub fn find_mut(&mut self, hash: u64, eq: impl FnMut(&T) -> bool) -> Option<&mut T> {
        let si = self.route(hash)?;
        let seg = &mut self.segments[si];
        let loc = seg.locate(fingerprint(hash), eq)?;
        Some(seg.get_mut(loc))
    }

    /// Where the record for `hash` is whose object satisfies `eq`: for whoever wants to come back to it
    /// ([`Self::get_bucket`]) without another search.
    ///
    /// Mirrors `hashbrown::HashTable::find_bucket_index`.
    #[must_use]
    pub fn find_bucket_index(&self, hash: u64, eq: impl FnMut(&T) -> bool) -> Option<Bucket> {
        let segment = self.route(hash)?;
        let slot = match self.segments[segment].locate(fingerprint(hash), eq)? {
            Loc::Inline(slot) => slot,
            Loc::Overflow(place) => SEGMENT_CAP + place,
        };
        Some(Bucket {
            segment: u32::try_from(segment).ok()?,
            slot: u32::try_from(slot).ok()?,
        })
    }

    /// The record at this place, or `None` if there is none. If the table has changed since, it can be
    /// another one.
    #[must_use]
    pub fn get_bucket(&self, at: Bucket) -> Option<&T> {
        let segment = self.segments.get(at.segment as usize)?;
        let loc = segment.numbered(at.slot as usize)?;
        Some(segment.get(loc))
    }

    /// [`Self::get_bucket`] for changing the record, but not its hash.
    #[must_use]
    pub fn get_bucket_mut(&mut self, at: Bucket) -> Option<&mut T> {
        let segment = self.segments.get_mut(at.segment as usize)?;
        let loc = segment.numbered(at.slot as usize)?;
        Some(segment.get_mut(loc))
    }

    /// The upsert funnel, mirroring `hashbrown::HashTable::entry`: returns
    /// [`Entry::Occupied`] when a record matches (`get`/`get_mut` it), else
    /// [`Entry::Vacant`] (call `insert`). `hasher` recomputes an EXISTING record's hash
    /// from its object; it is needed because making room for a new record may SPLIT the
    /// routed segment (repartitioning records by one more hash bit), exactly as
    /// hashbrown's `entry` may need it to grow the table. A `hasher` panic mid-split can
    /// lose that segment's records (they were mid-move) but never breaks memory safety --
    /// the same class of contract hashbrown documents for a panicking hasher.
    ///
    /// Room for the vacant insert is made HERE (the split loop), not in `Vacant::insert`,
    /// so the returned placement is stable: the `&mut` borrow the entry holds prevents any
    /// interleaved mutation between `entry` and `insert`.
    pub fn entry(
        &mut self,
        hash: u64,
        eq: impl FnMut(&T) -> bool,
        hasher: impl Fn(&T) -> u64,
    ) -> Entry<'_, T> {
        self.ensure_init();
        let fp = fingerprint(hash);
        let dir = self.dir_index(hash);
        let si = self.directory[dir] as usize;
        if let Some(loc) = self.segments[si].locate(fp, eq) {
            return Entry::Occupied(OccupiedEntry {
                table: self,
                dir,
                seg: si,
                loc,
            });
        }
        // Absent: make room in the routed segment BEFORE handing out the vacant placement
        // (a split re-routes; the loop re-reads the directory until the routed segment has
        // room, or a guard trips and the record is FORCE-PLACED into the overflow spill --
        // the segment then grows linearly, which stays correct, just slower to probe).
        // Guards, in order:
        //   1. FUTILITY: every record in the full segment hashes IDENTICALLY to the
        //      incoming record -- no split at any depth can separate them, so splitting
        //      would only double the directory forever. Gated by the cheap all-fps-equal
        //      prefilter so the hasher sweep runs only when full collision is plausible.
        //   2. MAX_GLOBAL_DEPTH: records sharing a long-but-not-total top-bit prefix DO
        //      separate eventually, but each intervening split doubles the directory; the
        //      depth cap bounds that at 2^MAX_GLOBAL_DEPTH entries (see the const).
        //   3. MAX_SPLITS: a plain iteration backstop.
        let mut splits = 0;
        loop {
            let si = self.directory[self.dir_index(hash)] as usize;
            let seg = &self.segments[si];
            if seg.count() < SEGMENT_CAP || splits >= MAX_SPLITS {
                break;
            }
            if seg.all_fps_equal(fp) && seg.iter().all(|it| hasher(it) == hash) {
                break; // fully collided with the incoming record: no depth separates them
            }
            if seg.local_depth == self.global_depth && self.global_depth >= MAX_GLOBAL_DEPTH {
                break; // splitting would double the directory past the hard cap
            }
            self.split(self.dir_index(hash), &hasher);
            splits += 1;
        }
        let dir = self.dir_index(hash);
        let si = self.directory[dir] as usize;
        Entry::Vacant(VacantEntry {
            table: self,
            dir,
            seg: si,
            fp,
        })
    }

    /// The remove funnel, mirroring `hashbrown::HashTable::find_entry`: `Ok` holds an
    /// occupied entry whose [`OccupiedEntry::remove`] extracts the record; `Err(Absent)`
    /// means no record matched. (hashbrown's `AbsentEntry` carries the table borrow for
    /// re-insertion chaining; the store never uses that, so `Absent` is a unit.)
    ///
    /// # Errors
    ///
    /// `Err(Absent)` when no record with a matching fingerprint satisfies `eq`.
    pub fn find_entry(
        &mut self,
        hash: u64,
        eq: impl FnMut(&T) -> bool,
    ) -> Result<OccupiedEntry<'_, T>, Absent> {
        let Some(si) = self.route(hash) else {
            return Err(Absent);
        };
        match self.segments[si].locate(fingerprint(hash), eq) {
            Some(loc) => Ok(OccupiedEntry {
                dir: self.dir_index(hash),
                table: self,
                seg: si,
                loc,
            }),
            None => Err(Absent),
        }
    }

    /// Pre-size for `additional` more records, mirroring `hashbrown::HashTable::reserve`'s
    /// role as the bulk-load seam (the store's `reserve` spreads a keyspace across its slot
    /// tables before a fill; consumer: the memmodel bench).
    ///
    /// On an EMPTY table this builds a directory of enough DISTINCT segments that a
    /// uniform fill of `additional` records lands at ~7/8 mean segment load (the
    /// power-of-two round-up spreads actual loads over (7/16, 7/8]). Segment slot storage
    /// is INLINE (the dense layout), so a well-mixed fill after a reserve performs no
    /// PER-RECORD allocation -- but note the contract is STATISTICAL, not absolute: at
    /// mean loads near the 7/8 boundary, binomial spread overflows a fraction of segments
    /// (measured ~12% at exactly-boundary sizes), each a local split, and the FIRST such
    /// split doubles the directory (reserve leaves every local depth == global depth).
    /// The memmodel bench's table-vs-object decomposition should treat those allocations
    /// as noise at its measurement sizes (~0.2 B/key) rather than assume literal zero.
    /// On a non-empty table it only
    /// pre-DOUBLES the directory to the target depth (pointer copies; no records move) --
    /// segments still split organically on overflow, which is dash's incremental growth
    /// working as designed. NOTE the contract is deliberately WEAKER than hashbrown's
    /// "no resize during the fill": an extendible-hashing fill can always locally split a
    /// hash-SKEWED segment; what reserve removes is the directory-wide work. The target
    /// depth is clamped to [`MAX_GLOBAL_DEPTH`], the same hard directory bound the split
    /// path enforces. `hasher` is accepted for shape-parity with the hashbrown API (a
    /// future eager pre-split would repartition with it) but the current pre-sizing moves
    /// no records.
    pub fn reserve(&mut self, additional: usize, hasher: impl Fn(&T) -> u64) {
        let _ = &hasher; // shape-parity; see the doc comment.
        let needed = self.len + additional;
        if needed == 0 {
            return;
        }
        // Target ~7/8 of SEGMENT_CAP per segment: a UNIFORM fill then still fits without
        // splitting, while occupancy stays high -- this is the memory-decisive constant.
        // (A fatter margin measured ~2x hashbrown's reserved table bytes/key: 5/8 target
        // times the power-of-two round-up drove occupancy to ~38% at 9.25 B/slot. At 7/8
        // the reserved shape lands near hashbrown's own 7/8 reserve load, and a REAL
        // hash-skewed fill that overflows a segment just splits it locally -- dash's cheap
        // incremental growth -- rather than paying reserved slack everywhere.) The segment
        // count rounds up to a power of two (the directory is one), then CLAMPS to the
        // hard directory bound -- reserve must not build what the split path refuses to
        // grow to (and the clamp is what makes the u32 directory-entry cast below exact by
        // construction: 2^20 < u32::MAX).
        #[allow(clippy::cast_possible_truncation)] // 64-bit usize: log2 < 64 always fits u8.
        let target_depth = (needed
            .div_ceil(SEGMENT_CAP * 7 / 8)
            .next_power_of_two()
            .max(1)
            .trailing_zeros() as u8)
            .min(MAX_GLOBAL_DEPTH);
        let target_segments = 1usize << target_depth;
        if self.directory.is_empty() {
            // The empty fast path: build the pre-sized shape directly, every directory
            // entry owning its own segment at local depth == global depth (no aliasing).
            self.global_depth = target_depth;
            #[allow(clippy::cast_possible_truncation)]
            // target_segments = 2^target_depth <= 2^MAX_GLOBAL_DEPTH < u32::MAX.
            let segments = 0..target_segments as u32;
            self.deepest = segments.end;
            self.directory = segments.clone().collect();
            self.segments.reserve(target_segments);
            for prefix in segments {
                self.segments.push(Segment::new(target_depth, prefix));
            }
            return;
        }
        while self.global_depth < target_depth {
            self.double_directory();
        }
    }

    /// Take the table apart, for whoever frees a very large one little by little. These are all of its segments, in
    /// arrays with at most 512 of them.
    pub fn into_segments(self) -> impl Iterator<Item = Vec<Segment<T>>> {
        self.segments.into_arrays()
    }

    /// Iterate every live record. Walks [`Self::segments`] directly (each owned once), so
    /// an aliased segment is visited exactly once. Order is UNSPECIFIED, matching
    /// hashbrown.
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.segments.iter().flat_map(Segment::iter)
    }

    /// Visit the records of one segment, and say where the next one begins (`None`: there is none).
    /// This is for going through a table step by step while it changes.
    ///
    /// A place is what a hash begins with, its first [`PLACE_BITS`] bits. A segment has all the
    /// records from one place up to another, and this visits the one that `place` is in. Splits and
    /// merges change where segments begin and end, but the hash of a record stays the same. So a
    /// walk that begins at 0 and goes on where each step says comes across every record that is
    /// there from its beginning to its end.
    ///
    /// It never meets a record twice. After a merge the segment can begin before `place`, and the
    /// records there are left out. Only then their hashes are worked out with `hasher`.
    pub fn visit_from(
        &self,
        place: u32,
        hasher: impl Fn(&T) -> u64,
        visit: impl FnMut(&T),
    ) -> Option<u32> {
        let entry = place >> (PLACE_BITS - u32::from(self.global_depth));
        let segment = &self.segments[*self.directory.get(entry as usize)? as usize];
        let places = 1 << (PLACE_BITS - u32::from(segment.local_depth));
        let first = place & !(places - 1);
        let is_its_turn = |record: &&T| {
            first == place || hasher(record) >> (u64::BITS - PLACE_BITS) >= u64::from(place)
        };
        segment.iter().filter(is_its_turn).for_each(visit);
        let next = first + places;
        (next < 1 << PLACE_BITS).then_some(next)
    }

    /// Double the directory: every entry is duplicated (`new[i] = old[i >> 1]`), so each
    /// old prefix `k` becomes the two prefixes `2k`/`2k+1`, both still pointing at the same
    /// segment until a split separates them. Moves no records; bumps the global depth.
    fn double_directory(&mut self) {
        let old_len = self.directory.len();
        let mut next = Vec::with_capacity(old_len * 2);
        for i in 0..old_len * 2 {
            next.push(self.directory[i >> 1]);
        }
        self.directory = next.into_boxed_slice();
        self.global_depth += 1;
        self.deepest = 0;
    }

    /// Point the directory entries that belong to a segment to it: those whose number begins with
    /// its prefix. They are next to each other, and there are only a few, however large the table is.
    fn point_to(&mut self, segment: usize) {
        let Segment {
            local_depth,
            prefix,
            ..
        } = self.segments[segment];
        let shift = self.global_depth - local_depth;
        let first = (prefix as usize) << shift;
        #[allow(clippy::cast_possible_truncation)] // < u32::MAX (directory entry width).
        self.directory[first..first + (1 << shift)].fill(segment as u32);
    }

    /// Split the segment routed to by directory entry `dir_idx`: allocate a buddy at
    /// `local_depth + 1`, repartition the records between the two by the
    /// `(local_depth + 1)`-th top hash bit (hashes recomputed via `hasher` -- the table
    /// stores only fingerprints), and point the second half of the directory entries that led to
    /// the segment at the buddy. Doubles the directory first if the segment is already at the
    /// global depth. The records move through [`Segment::drain_all`] + [`Segment::push`] (which
    /// re-fills inline slots first, so a split of a force-placed segment shrinks its overflow back
    /// inline).
    fn split(&mut self, dir_idx: usize, hasher: &impl Fn(&T) -> u64) {
        let seg_idx = self.directory[dir_idx] as usize;
        let local = self.segments[seg_idx].local_depth;
        if local == self.global_depth {
            self.double_directory();
        }
        let new_local = local + 1;
        let buddy_idx = self.segments.len();
        let segment = &mut self.segments[seg_idx];
        segment.local_depth = new_local;
        segment.prefix *= 2;
        let buddy = Segment::new(new_local, segment.prefix + 1);
        self.segments.push(buddy);
        if new_local == self.global_depth {
            self.deepest += 2;
        }
        self.point_to(buddy_idx);
        // Repartition: records whose new-local-th top hash bit is 1 move to the buddy.
        // SELF-ACCOUNTING len across the move: debit the drained records up front and
        // credit each one back as it is re-placed, so a `hasher` panic mid-loop (which
        // drops the not-yet-placed records; memory-safe, records lost per the entry()
        // contract) leaves `len()` equal to the TRUE live count instead of overcounting
        // forever (DBSIZE reads it).
        let drained = self.segments[seg_idx].drain_all();
        self.len -= drained.len();
        for (fp, item) in drained {
            let h = hasher(&item);
            let target = if bit_from_top(h, new_local) {
                buddy_idx
            } else {
                seg_idx
            };
            self.segments[target].push(fp, item);
            self.len += 1;
        }
    }

    /// Give space back after a removal from the segment that directory entry `dir_idx` leads to:
    /// the undoing of [`Self::split`]. If that segment and its buddy (the one that differs only in
    /// the last hash bit the two look at) have become sparse, the records of the buddy move in and
    /// its slot is freed. No record is hashed again.
    fn merge(&mut self, dir_idx: usize) {
        if self.len == 0 {
            // Back to the empty table that allocates nothing.
            *self = Self::new();
            return;
        }
        let seg_idx = self.directory[dir_idx] as usize;
        let local = self.segments[seg_idx].local_depth;
        if local == 0 {
            return;
        }
        let buddy_dir = dir_idx ^ (1 << (self.global_depth - local));
        let buddy_idx = self.directory[buddy_dir] as usize;
        let buddy = &self.segments[buddy_idx];
        // A deeper buddy has been split again since, and has to merge within itself first.
        if buddy.local_depth != local || self.segments[seg_idx].count() + buddy.count() > MERGE_AT {
            return;
        }
        for (fp, item) in self.segments[buddy_idx].drain_all() {
            self.segments[seg_idx].push(fp, item);
        }
        let segment = &mut self.segments[seg_idx];
        segment.local_depth = local - 1;
        segment.prefix /= 2;
        if local == self.global_depth {
            self.deepest -= 2;
        }
        // The last segment fills the hole. That can be the one that was just added to.
        self.segments.swap_remove(buddy_idx);
        let merged_idx = if seg_idx == self.segments.len() {
            buddy_idx
        } else {
            seg_idx
        };
        self.point_to(merged_idx);
        if buddy_idx < self.segments.len() {
            self.point_to(buddy_idx);
        }
        while self.deepest == 0 && self.global_depth > 0 {
            // Every two neighbours in the directory are equal.
            self.directory = self.directory.iter().step_by(2).copied().collect();
            self.global_depth -= 1;
            let at_full_depth = |segment: &&Segment<T>| segment.local_depth == self.global_depth;
            #[allow(clippy::cast_possible_truncation)] // < u32::MAX (directory entry width).
            {
                self.deepest = self.segments.iter().filter(at_full_depth).count() as u32;
            }
        }
    }
}

/// The result of [`DashIndex::entry`], mirroring `hashbrown::hash_table::Entry` so the
/// store's upsert `match` is byte-identical under either backend.
pub enum Entry<'a, T> {
    /// A record matched: read or replace it in place.
    Occupied(OccupiedEntry<'a, T>),
    /// No record matched: room is already made; `insert` places the new record.
    Vacant(VacantEntry<'a, T>),
}

/// A matched record, mirroring `hashbrown::hash_table::OccupiedEntry`.
pub struct OccupiedEntry<'a, T> {
    table: &'a mut DashIndex<T>,
    /// The directory entry that led to [`Self::seg`].
    dir: usize,
    seg: usize,
    loc: Loc,
}

impl<'a, T> OccupiedEntry<'a, T> {
    /// The matched record (shared).
    #[must_use]
    pub fn get(&self) -> &T {
        self.table.segments[self.seg].get(self.loc)
    }

    /// The matched record (mutable, borrow bound to `&mut self`). The caller must not
    /// change the embedded key's hash (the hashbrown contract).
    #[must_use]
    pub fn get_mut(&mut self) -> &mut T {
        self.table.segments[self.seg].get_mut(self.loc)
    }

    /// The matched record (mutable, consuming the entry: the borrow lives as long as the
    /// original `&'a mut` table borrow). Mirrors hashbrown's `into_mut`.
    #[must_use]
    pub fn into_mut(self) -> &'a mut T {
        self.table.segments[self.seg].get_mut(self.loc)
    }

    /// Remove the matched record, returning it. The second tuple element mirrors the
    /// SHAPE of hashbrown's `(T, VacantEntry)` return so store call sites destructure
    /// identically (`let (obj, _) = occ.remove();`). It is the [`RemovedVacancy`] ZST --
    /// not a re-insertable vacancy, because a hash-less dash slot cannot be re-targeted
    /// without the original full hash (the store never re-inserts through it) -- and not a
    /// bare `()`, because pedantic clippy's `ignored_unit_patterns` would reject the
    /// store's `_` binding against a unit while the same binding must also compile against
    /// hashbrown's `VacantEntry` arm. NOT `#[must_use]`: hashbrown's `remove` is not, and
    /// the store discards the whole return on one path.
    ///
    /// If that leaves the segment sparse, it is merged with its buddy, and a table that has lost
    /// its last record is as good as new.
    pub fn remove(self) -> (T, RemovedVacancy) {
        let segment = &mut self.table.segments[self.seg];
        let item = segment.remove_at(self.loc);
        // Of two buddies that can merge, one holds no more than half.
        let sparse = segment.count() <= MERGE_AT / 2;
        self.table.len -= 1;
        if sparse {
            self.table.merge(self.dir);
        }
        (item, RemovedVacancy)
    }
}

/// The placeholder second element of [`OccupiedEntry::remove`]'s return (see there): shape
/// parity with hashbrown's `(T, VacantEntry)` without claiming to be a usable vacancy.
#[derive(Debug)]
pub struct RemovedVacancy;

/// A vacancy for a new record, mirroring `hashbrown::hash_table::VacantEntry`. Room in the
/// target segment was already made by [`DashIndex::entry`] (see there), so `insert` is a
/// plain placement (into the inline block, or the overflow spill on the force-place path).
pub struct VacantEntry<'a, T> {
    table: &'a mut DashIndex<T>,
    /// The directory entry that led to [`Self::seg`].
    dir: usize,
    seg: usize,
    fp: u8,
}

impl<'a, T> VacantEntry<'a, T> {
    /// Place `value`, returning the occupied entry for it (mirrors hashbrown).
    pub fn insert(self, value: T) -> OccupiedEntry<'a, T> {
        let loc = self.table.segments[self.seg].push(self.fp, value);
        self.table.len += 1;
        OccupiedEntry {
            table: self.table,
            dir: self.dir,
            seg: self.seg,
            loc,
        }
    }
}

/// The `Err` of [`DashIndex::find_entry`]: no record matched. A unit (see `find_entry`).
#[derive(Debug)]
pub struct Absent;

#[cfg(test)]
mod tests {
    use super::{Bucket, DashIndex, Entry, PLACE_BITS, SEGMENT_CAP, Segment};
    use std::rc::Rc;

    /// The test record: key-in-object, like the store's `Entry` (key + payload in one
    /// object; the table stores only the object).
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Rec {
        key: u64,
        val: u64,
    }

    /// The test hash: SplitMix64's finalizer over the embedded key -- a fixed, well-mixed
    /// stand-in for the store's table hash (deterministic here so tests can reason about
    /// routing; the REAL table hash may vary per run, which the table never observes
    /// beyond routing).
    fn hash_of(key: u64) -> u64 {
        let mut z = key.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn insert(t: &mut DashIndex<Rec>, key: u64, val: u64) -> Option<u64> {
        match t.entry(hash_of(key), |r| r.key == key, |r| hash_of(r.key)) {
            Entry::Occupied(mut e) => Some(std::mem::replace(&mut e.get_mut().val, val)),
            Entry::Vacant(e) => {
                e.insert(Rec { key, val });
                None
            }
        }
    }

    fn get(t: &DashIndex<Rec>, key: u64) -> Option<u64> {
        t.find(hash_of(key), |r| r.key == key).map(|r| r.val)
    }

    fn remove(t: &mut DashIndex<Rec>, key: u64) -> Option<u64> {
        match t.find_entry(hash_of(key), |r| r.key == key) {
            Ok(occ) => Some(occ.remove().0.val),
            Err(_) => None,
        }
    }

    /// Every directory entry leads to the segment for its hashes, and the directory is as short as it
    /// can be.
    fn check(t: &DashIndex<Rec>) {
        check_with(t, hash_of);
    }

    fn check_with(t: &DashIndex<Rec>, hash: fn(u64) -> u64) {
        let depth = u32::from(t.global_depth);
        assert_eq!(t.directory.len(), 1 << depth);
        let mut entries = 0;
        for (number, segment) in t.segments.iter().enumerate() {
            let local = u32::from(segment.local_depth);
            let first_bits = |hash: u64| hash.checked_shr(64 - local).unwrap_or(0);
            for record in segment.iter() {
                assert_eq!(first_bits(hash(record.key)), u64::from(segment.prefix));
                let at = t.find_bucket_index(hash(record.key), |other| other.key == record.key);
                let there = t.get_bucket(at.expect("it is there"));
                assert!(there.is_some_and(|there| std::ptr::eq(there, record)));
            }
            let first = (segment.prefix as usize) << (depth - local);
            let own = &t.directory[first..first + (1 << (depth - local))];
            assert!(own.iter().all(|&entry| entry as usize == number));
            entries += own.len();
        }
        assert_eq!(entries, t.directory.len());
        let deepest = t
            .segments
            .iter()
            .filter(|s| s.local_depth == t.global_depth);
        assert_eq!(deepest.count(), t.deepest as usize);
        assert!(t.deepest > 0);
        assert_eq!(
            t.segments.iter().map(super::Segment::count).sum::<usize>(),
            t.len
        );
    }

    #[test]
    fn empty_table_allocates_nothing_and_answers_lookups() {
        let t: DashIndex<Rec> = DashIndex::new();
        // The zero-allocation empty state the store's 256-empty-tables constraint needs:
        // no directory, no segments (capacity 0 means no heap allocation was made).
        assert_eq!(t.segment_count(), 0);
        assert_eq!(t.len(), 0);
        assert!(t.is_empty());
        assert_eq!(get(&t, 42), None);
        assert_eq!(t.iter().count(), 0);
    }

    #[test]
    fn insert_find_overwrite_remove_roundtrip() {
        let mut t = DashIndex::new();
        assert_eq!(insert(&mut t, 1, 10), None);
        assert_eq!(insert(&mut t, 2, 20), None);
        assert_eq!(t.len(), 2);
        assert_eq!(get(&t, 1), Some(10));
        assert_eq!(get(&t, 2), Some(20));
        assert_eq!(get(&t, 3), None);
        // Overwrite through the Occupied arm returns the previous value, len unchanged.
        assert_eq!(insert(&mut t, 1, 11), Some(10));
        assert_eq!(t.len(), 2);
        assert_eq!(get(&t, 1), Some(11));
        // find_mut edits in place.
        t.find_mut(hash_of(2), |r| r.key == 2).unwrap().val = 21;
        assert_eq!(get(&t, 2), Some(21));
        // Remove through find_entry; a second remove misses.
        assert_eq!(remove(&mut t, 1), Some(11));
        assert_eq!(remove(&mut t, 1), None);
        assert_eq!(t.len(), 1);
        assert_eq!(get(&t, 1), None);
        assert_eq!(get(&t, 2), Some(21));
    }

    #[test]
    fn a_record_can_be_reached_again_without_a_search() {
        // The second kind of hash is the same for all of them: most of the records are in the spill then.
        for hash in [hash_of, |_| 0xDEAD_BEEF] {
            let mut t: DashIndex<Rec> = DashIndex::new();
            let place_of = |t: &DashIndex<Rec>, key: u64| {
                t.find_bucket_index(hash(key), |record| record.key == key)
            };
            assert_eq!(place_of(&t, 0), None);
            let keys = 0..3 * SEGMENT_CAP as u64;
            for key in keys.clone() {
                if let Entry::Vacant(e) = t.entry(hash(key), |_| false, |r| hash(r.key)) {
                    e.insert(Rec { key, val: 0 });
                }
            }
            let places: Vec<Bucket> = keys.clone().filter_map(|key| place_of(&t, key)).collect();
            assert_eq!(place_of(&t, keys.end), None);

            // In a clone, everything is at the same place.
            let copy = t.clone();
            for (key, &place) in keys.clone().zip(&places) {
                t.get_bucket_mut(place).expect("it is there").val = key + 1;
                let value = |t: &DashIndex<Rec>| t.get_bucket(place).map(|r| (r.key, r.val));
                assert_eq!(
                    (value(&t), value(&copy)),
                    (Some((key, key + 1)), Some((key, 0)))
                );
            }

            // Whatever becomes of the table, at a place there is one of its records or nothing.
            for key in keys.rev() {
                let removed = t
                    .find_entry(hash(key), |r| r.key == key)
                    .map(|e| e.remove().0);
                assert!(removed.is_ok_and(|record| record.val == key + 1));
                for &place in &places {
                    assert!(t.get_bucket(place).is_none_or(|record| record.key < key));
                    assert!(
                        t.get_bucket_mut(place)
                            .is_none_or(|record| record.key < key)
                    );
                }
            }
            assert!(places.iter().all(|&place| t.get_bucket(place).is_none()));
        }
    }

    #[test]
    fn growth_splits_segments_and_every_record_stays_findable() {
        let mut t = DashIndex::new();
        // Miri runs ~two orders slower; 4 segments' worth still forces splits + a doubling.
        let scale: usize = if cfg!(miri) { 4 } else { 40 };
        let n = (SEGMENT_CAP * scale) as u64; // forces many splits + directory doublings
        for k in 0..n {
            assert_eq!(insert(&mut t, k, k * 2), None);
            check(&t);
        }
        assert_eq!(t.len(), n as usize);
        assert!(t.segment_count() > 1, "growth must have split segments");
        assert!(
            t.global_depth() > 0,
            "growth must have doubled the directory"
        );
        for k in 0..n {
            assert_eq!(get(&t, k), Some(k * 2), "key {k} lost after growth");
        }
        // Iteration visits every record exactly once (aliased segments not double-walked).
        let mut seen: Vec<u64> = t.iter().map(|r| r.key).collect();
        seen.sort_unstable();
        assert_eq!(seen, (0..n).collect::<Vec<_>>());
    }

    /// The fingerprint comes from bits in which the records of a segment differ. Otherwise a lookup would have to look at the
    /// keys of all of them.
    #[test]
    fn a_lookup_seldom_looks_at_another_key() {
        let mut t = DashIndex::new();
        let n = (SEGMENT_CAP * 200) as u64;
        for k in 0..n {
            insert(&mut t, k, k);
        }
        let mut looks = 0;
        for k in 0..n {
            let found = t.find(hash_of(k), |r| {
                looks += 1;
                r.key == k
            });
            assert!(found.is_some(), "key {k}");
        }
        // At most one in four meets another record with the same fingerprint: it is one of 256, and there are up to 64 records.
        assert!((n..n * 5 / 4).contains(&looks), "{looks} for {n} keys");
    }

    #[test]
    fn remove_across_segments_keeps_the_rest_intact() {
        let mut t = DashIndex::new();
        let n = (SEGMENT_CAP * if cfg!(miri) { 2 } else { 8 }) as u64;
        for k in 0..n {
            insert(&mut t, k, k);
        }
        for k in (0..n).step_by(2) {
            assert_eq!(remove(&mut t, k), Some(k));
        }
        assert_eq!(t.len(), (n / 2) as usize);
        for k in 0..n {
            let expect = if k % 2 == 0 { None } else { Some(k) };
            assert_eq!(
                get(&t, k),
                expect,
                "key {k} wrong after interleaved removes"
            );
        }
    }

    #[test]
    fn a_table_gives_its_space_back_as_it_empties() {
        let mut t = DashIndex::new();
        let n = (SEGMENT_CAP * if cfg!(miri) { 4 } else { 100 }) as u64;
        for k in 0..n {
            insert(&mut t, k, k);
            if k % 7 == 0 {
                check(&t);
            }
        }
        let size = |t: &DashIndex<Rec>| DashIndex::<Rec>::cost(t.allocations(), |size| size);
        let (full, depth) = (size(&t), t.global_depth());
        // `hash_of` scatters the keys, so going through them in order empties the segments evenly.
        for k in 0..n {
            assert_eq!(remove(&mut t, k), Some(k));
            if k % 7 == 0 && !t.is_empty() {
                check(&t);
            }
            if k % 97 == 0 {
                for left in (k + 1)..n {
                    assert_eq!(get(&t, left), Some(left), "key {left} lost at {k}");
                }
            }
            // Two buddies hold more than 40 records, or they would be one segment. Some segments
            // have a buddy that is split further, so allow for a little less than 20 on average.
            assert!(
                t.segment_count() <= 4 + t.len() / 16,
                "{} segments for {} records",
                t.segment_count(),
                t.len()
            );
            if t.len() == n as usize / 8 {
                assert!(t.global_depth() < depth, "the directory has halved");
                assert!(size(&t) * 3 <= full, "{} bytes of {full}", size(&t));
            }
        }
        assert_eq!(size(&t), 0, "an empty table has nothing");
        // And it goes on as a new one.
        assert_eq!(insert(&mut t, 1, 10), None);
        assert_eq!(get(&t, 1), Some(10));
    }

    #[test]
    fn the_comparison_finds_exactly_the_slots_with_the_fingerprint() {
        let mut random = 0;
        for round in 0..2_000 {
            let mut segment: Segment<u8> = Segment::new(0, 0);
            // From a few different ones up to all, so that there are many matches and none at all.
            let kinds = 1 + round % 256;
            for f in &mut segment.fps {
                random += 1;
                *f = (hash_of(random) % kinds) as u8;
            }
            segment.len = (round % (SEGMENT_CAP as u64 + 1)) as u8;
            for fp in [0, 1, (kinds - 1) as u8, 0x7F, 0x80, 0xFF] {
                let slots = (0..segment.len).filter(|&i| segment.fps[usize::from(i)] == fp);
                let expected = slots.fold(0, |mask, i| mask | 1 << i);
                assert_eq!(segment.match_mask(fp), expected, "{:?}", segment.fps);
            }
            // There is no record in the slots.
            segment.len = 0;
        }
    }

    #[test]
    fn segments_of_very_different_depths_split_and_merge() {
        // Each of these is its own hash. The first ones are all at the beginning, so that the table is
        // deep there while it has a single segment for the whole second half.
        let first = (0..100).map(|k| k << 52);
        let others = (0..1_000).map(|k| k * (u64::MAX / 1_000) + 1);
        let keys: Vec<u64> = first.chain(others).collect();
        let itself = |k| k;
        let mut t: DashIndex<Rec> = DashIndex::new();
        for (i, &key) in keys.iter().enumerate() {
            match t.entry(key, |r| r.key == key, |r| r.key) {
                Entry::Occupied(_) => panic!("{key} is there already"),
                Entry::Vacant(e) => drop(e.insert(Rec { key, val: 0 })),
            }
            check_with(&t, itself);
            if i + 1 == 100 {
                assert_eq!((t.global_depth(), t.segment_count()), (6, 7));
            }
        }
        // They go in the same order: first everything where it is deep.
        for (i, &key) in keys.iter().enumerate() {
            assert!(
                t.find_entry(key, |r| r.key == key)
                    .is_ok_and(|e| e.remove().0.key == key)
            );
            if i + 1 < keys.len() {
                check_with(&t, itself);
            }
        }
        assert_eq!(DashIndex::<Rec>::cost(t.allocations(), |size| size), 0);
    }

    #[test]
    fn a_full_table_does_not_split_and_merge_all_the_time() {
        // Records come and go one for one, as in a cache at its limit.
        let mut t = DashIndex::new();
        let n = (SEGMENT_CAP * if cfg!(miri) { 4 } else { 50 }) as u64;
        for k in 0..n {
            insert(&mut t, k, k);
        }
        let mut changes = 0;
        for k in n..n * 4 {
            let before = t.segment_count();
            remove(&mut t, k - n);
            changes += u64::from(t.segment_count() != before);
            let before = t.segment_count();
            insert(&mut t, k, k);
            changes += u64::from(t.segment_count() != before);
            if k % 16 == 0 {
                check(&t);
            }
        }
        // Each one moves some tens of records, so one in 40 replacements costs next to nothing.
        assert!(changes * 40 < n * 3, "{changes} in {} replacements", n * 3);
        assert_eq!(t.len(), n as usize);
    }

    /// Go through `t` with [`DashIndex::visit_from`], and do `between` after every step.
    fn walk(t: &mut DashIndex<Rec>, mut between: impl FnMut(&mut DashIndex<Rec>)) -> Vec<Vec<u64>> {
        let mut steps = Vec::new();
        let mut place = Some(0);
        while let Some(at) = place {
            let mut keys = Vec::new();
            place = t.visit_from(at, |r| hash_of(r.key), |r| keys.push(r.key));
            assert!(place.is_none_or(|next| next > at), "it goes on");
            steps.push(keys);
            between(t);
        }
        steps
    }

    #[test]
    fn a_walk_visits_each_segment_once_and_in_the_order_of_the_hashes() {
        let many = SEGMENT_CAP * if cfg!(miri) { 4 } else { 40 };
        for n in [0, 1, SEGMENT_CAP, many] {
            let mut t = DashIndex::new();
            for k in 0..n as u64 {
                insert(&mut t, k, k);
            }
            let steps = walk(&mut t, |_| ());
            assert_eq!(steps.len(), t.segment_count().max(1));
            let mut last = 0;
            for keys in &steps {
                assert!(keys.len() <= SEGMENT_CAP);
                assert!(keys.iter().all(|&k| hash_of(k) > last));
                last = keys.iter().map(|&k| hash_of(k)).max().unwrap_or(last);
            }
            let mut seen = steps.concat();
            seen.sort_unstable();
            assert_eq!(seen, (0..n as u64).collect::<Vec<_>>());
            // There is nothing behind the last place.
            for beyond in [1 << PLACE_BITS, u32::MAX] {
                let nothing = |_: &Rec| panic!("a record");
                assert_eq!(t.visit_from(beyond, |r| hash_of(r.key), nothing), None);
            }
        }
    }

    /// After a merge, a walk can go on in the middle of a segment.
    #[test]
    fn a_step_begins_exactly_at_its_place() {
        // The hash of a record is its key here, so there is one at the beginning of each segment, and one at each place that
        // this asks for.
        let count = SEGMENT_CAP as u64 * 8;
        let key_of = |number: u64| number << (64 - count.ilog2());
        let mut t: DashIndex<Rec> = DashIndex::new();
        for key in (0..count).map(key_of) {
            match t.entry(key, |r| r.key == key, |r| r.key) {
                Entry::Occupied(_) => panic!("they are all different"),
                Entry::Vacant(e) => e.insert(Rec { key, val: 0 }),
            };
        }
        let place_of = |number: u64| (key_of(number) >> (64 - PLACE_BITS)) as u32;
        for from in 0..count {
            let mut seen = Vec::new();
            let next = t.visit_from(place_of(from), |r| r.key, |r| seen.push(r.key));
            let up_to =
                (from..=count).find(|&number| number == count || next == Some(place_of(number)));
            seen.sort_unstable();
            assert_eq!(seen, (from..up_to.unwrap()).map(key_of).collect::<Vec<_>>());
            assert!(!seen.is_empty() && seen.len() <= SEGMENT_CAP);
        }
    }

    #[test]
    fn a_walk_meets_every_record_once_while_segments_split_and_merge() {
        let stay = SEGMENT_CAP as u64 * if cfg!(miri) { 2 } else { 10 };
        let mut t = DashIndex::new();
        for k in 0..stay {
            insert(&mut t, k, k);
        }
        // Many others come during one walk, and go during the next one.
        for come in [true, false, true, false] {
            let before = t.segment_count();
            let mut others = stay..stay * 5;
            let steps = walk(&mut t, |t| {
                for k in others.by_ref().take(stay as usize / 4) {
                    if come {
                        insert(t, k, k);
                    } else {
                        remove(t, k);
                    }
                }
            });
            assert!(others.is_empty());
            let after = t.segment_count();
            assert_eq!(after > 2 * before, come, "{before} segments, then {after}");
            let mut seen = steps.concat();
            seen.sort_unstable();
            assert!(seen.is_sorted_by(|a, b| a < b), "one has come twice");
            seen.retain(|&k| k < stay);
            assert_eq!(seen, (0..stay).collect::<Vec<_>>());
        }
    }

    #[test]
    fn pathological_full_hash_collision_terminates_and_stays_correct() {
        // Every key hashes IDENTICALLY: splits cannot separate them, so the futility guard
        // must trip and FORCE-PLACE into the overflow spill rather than loop forever.
        let mut t: DashIndex<Rec> = DashIndex::new();
        let n = (SEGMENT_CAP * 2) as u64;
        for k in 0..n {
            match t.entry(0xDEAD_BEEF, |r| r.key == k, |_| 0xDEAD_BEEF) {
                Entry::Occupied(_) => panic!("distinct keys must not match"),
                Entry::Vacant(e) => {
                    e.insert(Rec { key: k, val: k });
                }
            }
        }
        assert_eq!(t.len(), n as usize);
        for k in 0..n {
            let got = t.find(0xDEAD_BEEF, |r| r.key == k).map(|r| r.val);
            assert_eq!(got, Some(k), "collided key {k} lost");
        }
        assert_eq!(walk(&mut t, |_| ()), [(0..n).collect::<Vec<_>>()]);
        // And removal still works through the same collided hash. (`_` binding, the exact
        // shape the store uses -- it must bind RemovedVacancy here and hashbrown's
        // VacantEntry there.)
        let (rec, _) = t
            .find_entry(0xDEAD_BEEF, |r| r.key == 3)
            .expect("key 3 present")
            .remove();
        assert_eq!(rec.key, 3);
        assert_eq!(t.len(), n as usize - 1);
    }

    #[test]
    fn a_table_that_is_taken_apart_has_each_record_once() {
        let counter = Rc::new(());
        let mut table: DashIndex<(u64, Rc<()>)> = DashIndex::new();
        // Many of them have the same hash, more than a segment can take.
        let hash = |key: u64| if key < 100 { 7 } else { hash_of(key) };
        let total = if cfg!(miri) { 400 } else { 20_000 };
        for key in 0..total {
            let entry = table.entry(hash(key), |r| r.0 == key, |r| hash(r.0));
            let Entry::Vacant(entry) = entry else {
                panic!("{key} is there")
            };
            entry.insert((key, Rc::clone(&counter)));
        }
        let copy = table.clone();
        assert_eq!(Rc::strong_count(&counter), 1 + 2 * total as usize);

        let mut seen = vec![0; total as usize];
        for mut segment in table.into_segments().flatten() {
            segment.for_each_mut(|record| {
                seen[record.0 as usize] += 1;
                record.0 = u64::MAX;
            });
            segment.for_each_mut(|record| assert_eq!(record.0, u64::MAX));
        }
        assert!(seen.iter().all(|&times| times == 1));
        // Whoever stops half way drops the rest as well.
        assert_eq!(Rc::strong_count(&counter), 1 + total as usize);
        let mut arrays = copy.into_segments();
        assert!(arrays.next().is_some_and(|array| !array.is_empty()));
        drop(arrays);
        assert_eq!(Rc::strong_count(&counter), 1);
    }

    #[test]
    fn overflow_spill_roundtrip_with_drop_heavy_payload() {
        // The force-place path with a HEAP-owning payload (String), so miri verifies no
        // leak and no double-drop across: spill creation, inline+overflow interleaved
        // removal, spill drain-back on removal-to-empty, clone divergence, and table drop.
        let mut t: DashIndex<(u64, String)> = DashIndex::new();
        let n = (SEGMENT_CAP + 16) as u64;
        for k in 0..n {
            match t.entry(7, |r| r.0 == k, |_| 7) {
                Entry::Occupied(_) => panic!("distinct keys"),
                Entry::Vacant(e) => {
                    e.insert((k, format!("value-{k}")));
                }
            }
        }
        assert_eq!(t.len(), n as usize);
        assert_eq!(t.iter().count(), n as usize);
        // Clone while the spill is live; diverge both sides.
        let mut c = t.clone();
        // Remove EVERY record from the clone (drains the spill back to None and empties
        // the inline block); the original must be untouched.
        for k in 0..n {
            let got = c
                .find_entry(7, |r| r.0 == k)
                .ok()
                .map(|occ| occ.remove().0.1);
            assert_eq!(got.as_deref(), Some(format!("value-{k}").as_str()));
        }
        assert!(c.is_empty());
        assert_eq!(t.len(), n as usize, "original untouched by clone drain");
        // Interleaved removal from the ORIGINAL: alternate keys, spanning inline+overflow.
        for k in (0..n).step_by(2) {
            assert!(t.find_entry(7, |r| r.0 == k).is_ok(), "key {k} present");
            let (rec, _) = t.find_entry(7, |r| r.0 == k).unwrap().remove();
            assert_eq!(rec.0, k);
        }
        for k in 0..n {
            let expect = k % 2 != 0;
            assert_eq!(
                t.find(7, |r| r.0 == k).is_some(),
                expect,
                "key {k} wrong after interleaved spill removes"
            );
        }
        // The survivors drop with the table here; miri asserts nothing leaks.
    }

    #[test]
    fn split_of_a_force_placed_segment_reflows_overflow_inline() {
        // Records collide on the TOP bits up to the depth cap boundary is expensive to
        // stage; instead: fill one segment past CAP with two SEPARABLE hash groups that
        // share the top bit pattern only at depth 0 (hash 0 vs 1 << 62), then insert a
        // record that forces a split. The split's drain+push must reflow overflow records
        // back into inline slots of the two halves.
        let mut t: DashIndex<Rec> = DashIndex::new();
        let h_a = 0u64; // top bits 00...
        let h_b = 1u64 << 62; // top bits 01... (separates at depth 2)
        let n = SEGMENT_CAP as u64 + 8; // forces force-place at depth 0 before the split
        // Alternate the two groups so both sides hold records; the segment overflows
        // because at depth 0 everything routes to the one segment, and the split loop
        // (futility fails: hashes differ) splits until they separate -- but we insert with
        // entry(), so splits happen on the way. To FORCE the spill first, use a constant
        // hash for the first CAP+8 inserts (futility trips), then switch to separable
        // hashes for the next inserts, which split the segment and must reflow.
        for k in 0..n {
            match t.entry(h_a, |r| r.key == k, |r| if r.key < n { h_a } else { h_b }) {
                Entry::Occupied(_) => panic!("distinct keys"),
                Entry::Vacant(e) => {
                    e.insert(Rec { key: k, val: k });
                }
            }
        }
        assert_eq!(t.len(), n as usize, "spill populated");
        // Now insert records whose hash differs (h_b): the split loop can separate the
        // groups (futility no longer holds), reflowing the h_a spill inline.
        for k in n..(n + 8) {
            match t.entry(h_b, |r| r.key == k, |r| if r.key < n { h_a } else { h_b }) {
                Entry::Occupied(_) => panic!("distinct keys"),
                Entry::Vacant(e) => {
                    e.insert(Rec { key: k, val: k });
                }
            }
        }
        // Everything stays findable through its own hash.
        for k in 0..n {
            assert_eq!(
                t.find(h_a, |r| r.key == k).map(|r| r.val),
                Some(k),
                "group-a key {k} lost across the reflow split"
            );
        }
        for k in n..(n + 8) {
            assert_eq!(
                t.find(h_b, |r| r.key == k).map(|r| r.val),
                Some(k),
                "group-b key {k} lost"
            );
        }
    }

    #[test]
    // Not under miri: reaching the depth cap builds a 2^20-entry directory (plus every
    // intermediate doubling), which miri's memory tracking amplifies into a resource
    // blowup. The UNSAFE paths this test drives (force-place, overflow probes/removal)
    // are miri-covered at low depth by the overflow + pathological-collision tests; the
    // depth-cap arithmetic itself has no unsafe and is exercised natively.
    #[cfg_attr(miri, ignore)]
    fn deep_shared_prefix_hits_the_depth_cap_and_force_places() {
        use super::MAX_GLOBAL_DEPTH;
        // Two hash values differing ONLY in the LAST bit: splits cannot separate them
        // until depth 64, so the MAX_GLOBAL_DEPTH cap must trip (bounding the directory)
        // and the records force-place past SEGMENT_CAP, staying fully correct.
        let mut t: DashIndex<Rec> = DashIndex::new();
        let n = (SEGMENT_CAP + 8) as u64;
        for k in 0..n {
            let h = k & 1; // hash 0 or 1: top 63 bits shared
            match t.entry(h, |r| r.key == k, |r| r.key & 1) {
                Entry::Occupied(_) => panic!("distinct keys must not match"),
                Entry::Vacant(e) => {
                    e.insert(Rec { key: k, val: k });
                }
            }
        }
        assert_eq!(t.len(), n as usize);
        assert!(
            t.global_depth() <= MAX_GLOBAL_DEPTH,
            "directory depth must be capped, got {}",
            t.global_depth()
        );
        for k in 0..n {
            let got = t.find(k & 1, |r| r.key == k).map(|r| r.val);
            assert_eq!(got, Some(k), "deep-prefix key {k} lost");
        }
    }

    #[test]
    fn clone_panic_in_overflow_drops_the_cloned_inline_prefix() {
        // REGRESSION (adversarial review): `Segment::clone` used to forget its panic
        // guard BEFORE cloning the overflow spill, so a panicking `T::clone` in the
        // spill leaked every freshly cloned inline record (proven with a miri probe).
        // This test re-creates that exact shape -- a full inline block + a spill whose
        // first record's clone panics -- and asserts, via a drop-counting payload, that
        // every clone made before the panic is dropped during the unwind. Runs under
        // miri (the leak checker is the authoritative judge).
        use std::sync::atomic::{AtomicI64, Ordering};
        static LIVE: AtomicI64 = AtomicI64::new(0);

        #[derive(Debug)]
        struct Bomb {
            key: u64,
            armed: bool,
        }
        impl Clone for Bomb {
            fn clone(&self) -> Self {
                assert!(!self.armed, "spill clone bomb");
                LIVE.fetch_add(1, Ordering::SeqCst);
                Bomb {
                    key: self.key,
                    armed: false,
                }
            }
        }
        impl Drop for Bomb {
            fn drop(&mut self) {
                LIVE.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let mut t: DashIndex<Bomb> = DashIndex::new();
        let n = (SEGMENT_CAP + 4) as u64; // fills inline, spills 4 (constant hash)
        for k in 0..n {
            LIVE.fetch_add(1, Ordering::SeqCst); // the original insert
            let armed = k == u64::try_from(SEGMENT_CAP).unwrap(); // the FIRST spill record
            match t.entry(9, |r| r.key == k, |_| 9) {
                Entry::Occupied(_) => panic!("distinct keys"),
                Entry::Vacant(e) => {
                    e.insert(Bomb { key: k, armed });
                }
            }
        }
        let before = LIVE.load(Ordering::SeqCst);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| t.clone()));
        assert!(panicked.is_err(), "the spill bomb must have gone off");
        assert_eq!(
            LIVE.load(Ordering::SeqCst),
            before,
            "every record cloned before the panic must have been dropped (no leak)"
        );
        drop(t);
        assert_eq!(LIVE.load(Ordering::SeqCst), 0, "originals all dropped");
    }

    #[test]
    fn clone_is_deep_and_diverges() {
        let mut a = DashIndex::new();
        for k in 0..(SEGMENT_CAP as u64 * if cfg!(miri) { 2 } else { 4 }) {
            insert(&mut a, k, k);
        }
        let mut b = a.clone();
        check(&b);
        // Mutations on each side are invisible to the other (the #576 COW requirement).
        insert(&mut a, 9999, 1);
        remove(&mut b, 0);
        assert_eq!(get(&a, 9999), Some(1));
        assert_eq!(get(&b, 9999), None);
        assert_eq!(get(&a, 0), Some(0));
        assert_eq!(get(&b, 0), None);
    }

    #[test]
    fn reserve_on_empty_presizes_so_a_uniform_fill_never_doubles() {
        let mut t: DashIndex<Rec> = DashIndex::new();
        let n = if cfg!(miri) { 512 } else { 4096 };
        t.reserve(n, |r| hash_of(r.key));
        let depth_after_reserve = t.global_depth();
        let segs_after_reserve = t.segment_count();
        assert!(segs_after_reserve.is_power_of_two());
        check(&t);
        // A PERFECTLY uniform fill: keys whose hashes are evenly spread over the top bits
        // (crafted, not hashed), so segment occupancy is exactly balanced and NO split or
        // doubling can occur -- proving the pre-size actually pre-sized.
        let step = u64::MAX / n as u64;
        for i in 0..n {
            let h = i as u64 * step;
            match t.entry(h, |_| false, |_| unreachable!("balanced fill never splits")) {
                Entry::Occupied(_) => unreachable!("eq is false"),
                Entry::Vacant(e) => {
                    e.insert(Rec {
                        key: i as u64,
                        val: 0,
                    });
                }
            }
        }
        assert_eq!(t.len(), n);
        assert_eq!(
            t.global_depth(),
            depth_after_reserve,
            "no directory doubling"
        );
        assert_eq!(t.segment_count(), segs_after_reserve, "no splits");
    }

    #[test]
    // Not under miri: the clamped reserve still doubles the directory to 2^20 entries
    // (see the deep-prefix test's note); no unsafe is exercised beyond what the other
    // tests cover.
    #[cfg_attr(miri, ignore)]
    fn reserve_clamps_the_directory_depth_to_the_hard_cap() {
        use super::MAX_GLOBAL_DEPTH;
        // A reservation large enough to want depth > MAX_GLOBAL_DEPTH must be CLAMPED:
        // reserve shares the split path's hard directory bound (an unclamped depth would
        // also break the u32 directory-entry cast at astronomical sizes). Exercised via
        // the NON-empty path (directory doubling only, ~4 MiB) -- the empty fast path
        // shares the same clamped target_depth, and building 2^20 dense segments in a
        // unit test would be needlessly heavy.
        let mut t = DashIndex::new();
        insert(&mut t, 1, 1);
        let want_more_than_cap = SEGMENT_CAP * (1 << (MAX_GLOBAL_DEPTH + 2));
        t.reserve(want_more_than_cap, |r| hash_of(r.key));
        assert_eq!(
            t.global_depth(),
            MAX_GLOBAL_DEPTH,
            "depth must clamp at the cap"
        );
        // The table stays fully functional at the cap.
        insert(&mut t, 2, 20);
        assert_eq!(get(&t, 1), Some(1));
        assert_eq!(get(&t, 2), Some(20));
    }

    #[test]
    fn into_mut_extends_the_borrow() {
        let mut t = DashIndex::new();
        insert(&mut t, 7, 70);
        let r: &mut Rec = match t.entry(hash_of(7), |r| r.key == 7, |r| hash_of(r.key)) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(_) => panic!("key 7 present"),
        };
        r.val = 71;
        assert_eq!(get(&t, 7), Some(71));
    }
}

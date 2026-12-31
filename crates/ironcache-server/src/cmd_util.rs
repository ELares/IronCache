// SPDX-License-Identifier: MIT OR Apache-2.0
//! Small shared argument-parsing helpers for the command handlers (the dispatch
//! tier and the new string/keyspace modules). Kept in one place so the command
//! modules do not each re-roll case-folding and integer parsing.

use crate::replies::Allowance;
use bytes::Bytes;
use ironcache_config::notify::{EventClass, record};
pub use ironcache_protocol::parse_i64;
use ironcache_protocol::{ErrorReply, Value};
use ironcache_storage::{
    ExpireWrite, NewValueOwned, RmwAction, RmwEntry, RmwStep, Store, StringValue, UnixMillis,
    ValueRef,
};
use std::collections::{HashMap, HashSet};

/// Each of `keys` once, in the order in which they come up first. No key is copied.
#[must_use]
pub fn each_once(keys: &[Bytes]) -> Vec<Bytes> {
    each_new(keys, std::iter::empty())
}

/// [`each_once`] of those `keys` that are not `known` yet.
#[must_use]
pub fn each_new<'a>(
    keys: &'a [Bytes],
    known: impl Iterator<Item = &'a [u8]> + Clone,
) -> Vec<Bytes> {
    // A few are quicker to compare than to hash.
    if keys.len() <= 8 {
        let is_new = |&(place, key): &(usize, &Bytes)| {
            !keys[..place].contains(key) && known.clone().all(|known| known != key)
        };
        let new = keys.iter().enumerate().filter(is_new);
        return new.map(|(_, key)| key.clone()).collect();
    }
    let mut known: HashSet<&[u8]> = known.collect();
    keys.iter()
        .filter(|key| known.insert(key))
        .cloned()
        .collect()
}

/// The first and the last one that `start` and `end` mean of the `len` bytes or bits of a string, if any. A
/// negative number counts from the end.
///
/// This is how `GETRANGE`, `BITCOUNT` and `BITPOS` read them. What is before the beginning of the string means
/// the first one here, also for `end`: `GETRANGE key 0 -100` is the first byte of a short string. For the
/// elements of a list (`LRANGE`) that is nothing.
pub(crate) fn clamp_range(start: i64, end: i64, len: usize) -> Option<(usize, usize)> {
    let len = i64::try_from(len).ok()?;
    let place = |number: i64| {
        if number < 0 {
            (number + len).max(0)
        } else {
            number
        }
    };
    let (first, last) = (place(start), place(end).min(len - 1));
    (first <= last).then_some((first as usize, last as usize))
}

/// Whether both count from the end, in the wrong order. `GETRANGE` and `BITCOUNT` find nothing then, also in a
/// string that is so short that both would mean its first byte.
pub(crate) fn is_backwards(start: i64, end: i64) -> bool {
    end < start && start < 0
}

/// A number from `least` to `most`. The texts are those of Redis (src/object.c,
/// `getRangeLongFromObjectOrReply`).
pub(crate) fn parse_between(word: &[u8], least: i64, most: i64) -> Result<i64, ErrorReply> {
    let number = parse_i64(word).ok_or_else(ErrorReply::not_an_integer)?;
    if (least..=most).contains(&number) {
        return Ok(number);
    }
    Err(ErrorReply::err(format!(
        "value is out of range, value must between {least} and {most}"
    )))
}

/// A count whose sign says something: from which end `LREM` begins, say, or that `SRANDMEMBER` may pick the
/// same member again. The least number of all is none, because there is no positive one for it.
pub(crate) fn parse_signed_count(word: &[u8]) -> Result<i64, ErrorReply> {
    parse_between(word, -i64::MAX, i64::MAX)
}

/// How many elements to pop. Redis has the same error for a negative number and for what is none.
pub(crate) fn parse_pop_count(word: &[u8]) -> Result<usize, ErrorReply> {
    parse_i64(word)
        .and_then(|count| usize::try_from(count).ok())
        .ok_or_else(ErrorReply::value_out_of_range_must_be_positive)
}

/// The number of one of the `databases`, for `SELECT`, `MOVE` and `COPY`.
pub(crate) fn parse_database(word: &[u8], databases: u32) -> Result<u32, ErrorReply> {
    let number = parse_between(word, i64::from(i32::MIN), i64::from(i32::MAX))?;
    u32::try_from(number)
        .ok()
        .filter(|number| *number < databases)
        .ok_or_else(ErrorReply::select_out_of_range)
}

/// Parse what comes after the key of `HRANDFIELD` and `ZRANDMEMBER`: `[count [option]]`, where `option` is
/// `WITHVALUES` or `WITHSCORES`. Returns the count, if there is one, and whether the option is there.
pub(crate) fn parse_picks(
    words: &[Bytes],
    option: &str,
) -> Result<(Option<i64>, bool), ErrorReply> {
    let [count, rest @ ..] = words else {
        return Ok((None, false));
    };
    let count = parse_signed_count(count)?;
    match rest {
        [] => Ok((Some(count), false)),
        [word] if word.eq_ignore_ascii_case(option.as_bytes()) => {
            // With the option there are twice as many elements in the reply.
            if count.unsigned_abs() > i64::MAX.unsigned_abs() / 2 {
                return Err(ErrorReply::value_out_of_range());
            }
            Ok((Some(count), true))
        }
        _ => Err(ErrorReply::syntax_error()),
    }
}

/// What is at `key`, for a command that changes nothing. `kind` says what it has to be:
/// [`ValueRef::as_set`], for example. This is `None` if there is nothing, and WRONGTYPE if it is
/// something else.
pub fn look_at<'s, S: Store, T>(
    store: &'s mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    kind: impl FnOnce(ValueRef<'s>) -> Option<T>,
) -> Result<Option<T>, ErrorReply> {
    let Some(value) = store.read(db, key, now) else {
        return Ok(None);
    };
    kind(value).map(Some).ok_or_else(ErrorReply::wrong_type)
}

/// Whether there is something at `key`, for a client that has asked for that.
pub(crate) fn exists<S: Store>(store: &mut S, db: u32, now: UnixMillis, key: &[u8]) -> bool {
    let is_there = store.contains(db, key, now);
    store.lookups().count(is_there);
    is_there
}

/// [`Store::rmw`], for a command that changes the key, but also gives the client what was there (`GETDEL`).
/// So this is a lookup as well ([`Store::lookups`]).
pub(crate) fn read_and_change<S: Store, R>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    change: impl FnOnce(RmwEntry<'_>) -> RmwStep<R>,
) -> R {
    let mut is_there = false;
    let reply = store.rmw(db, key, now, |entry| {
        is_there = !matches!(entry, RmwEntry::Vacant);
        change(entry)
    });
    store.lookups().count(is_there);
    reply
}

/// Change the string at `key` where it is, for a command like `SETBIT`.
///
/// `change` gets the string, or an empty one if nothing is there. It says what to reply, and whether the string
/// is another one now. If not, nothing has happened: no key is made, and nobody hears of an `event`. An error
/// has to come before the first change.
///
/// A string that `change` could write to is `raw` from then on, however short it is and whatever it holds, also
/// if nothing in it has changed. It keeps its deadline. Both are as in Redis.
pub(crate) fn change_string<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    event: &'static str,
    change: impl FnOnce(&mut dyn StringValue) -> Result<(Value, bool), ErrorReply>,
) -> Value {
    store.rmw_mut(db, key, now, |entry| {
        let mut new = Vec::new();
        let is_new = matches!(entry, RmwEntry::Vacant);
        let result = match entry {
            RmwEntry::Vacant => change(&mut new),
            RmwEntry::OccupiedMut(mut entry) => match entry.as_string_mut() {
                Some(string) => change(string),
                None => Err(ErrorReply::wrong_type()),
            },
            RmwEntry::Occupied(_) => unreachable!("rmw_mut never yields Occupied"),
        };
        let (reply, has_changed) = result.unwrap_or_else(|error| (Value::error(error), false));
        if has_changed {
            record(EventClass::String, event, key, db);
        }
        RmwStep {
            action: match (has_changed, is_new) {
                (false, _) => RmwAction::Keep,
                (true, true) => RmwAction::Insert(NewValueOwned::Raw(new.into())),
                (true, false) => RmwAction::Mutated,
            },
            expire: ExpireWrite::Unchanged,
            reply,
        }
    })
}

/// Do `work`, where each lookup counts `times` times ([`Store::lookups`]). That is as often as the client has
/// named the key. It is 0 if nobody wants to know what is there: the command only looks because it is going to
/// change something, or this is another look at the same key.
pub fn count_lookups<S: Store, T>(store: &mut S, times: u64, work: impl FnOnce(&mut S) -> T) -> T {
    let before = std::mem::take(store.lookups());
    let done = work(store);
    let lookups = store.lookups();
    lookups.hits = before.hits + times * lookups.hits;
    lookups.misses = before.misses + times * lookups.misses;
    done
}

/// The most memory a reply may take in which elements of a collection come up more than once
/// (`SRANDMEMBER key -100`), even if `output-buffer-limit` allows more. How many the client gets has nothing
/// to do with how much data there is, so without a limit one short command could use up all the memory.
const MAX_REPEATED: u64 = 512 * 1024 * 1024;

/// About what an element of such a reply takes besides its own bytes.
const PER_ELEMENT: u64 = 128;

/// Pick `count` of `len` elements at random, by their numbers. The same one can come up again.
///
/// `random` gives the random numbers, and `size` how many bytes an element is in the reply. If that would get
/// too large ([`MAX_REPEATED`]: four million small elements), or longer than the `allowance`, there is none.
pub(crate) fn pick_with_repeats(
    count: u64,
    len: usize,
    mut random: impl FnMut() -> u64,
    size: impl Fn(usize) -> u64,
    allowance: &Allowance,
) -> Result<Vec<usize>, ErrorReply> {
    if len == 0 {
        return Ok(Vec::new());
    }
    // Too many, however short they are.
    if count > MAX_REPEATED / PER_ELEMENT {
        return Err(ErrorReply::value_out_of_range());
    }
    let mut taken = 0;
    let picks = (0..count).map(|_| {
        let pick = (random() % len as u64) as usize;
        let size = size(pick);
        taken += PER_ELEMENT + size;
        if taken > MAX_REPEATED {
            return Err(ErrorReply::value_out_of_range());
        }
        if !allowance.count(size) {
            return Err(allowance.exceeded());
        }
        Ok(pick)
    });
    picks.collect()
}

/// Pick `count` different ones of `len` elements at random, by their numbers. If there are not more
/// than that, these are all of them.
///
/// `random` gives the random numbers. This takes time and memory for what is picked, not for what is
/// there.
pub(crate) fn pick_distinct(
    count: usize,
    len: usize,
    mut random: impl FnMut() -> u64,
) -> Vec<usize> {
    // The first ones after all numbers have been shuffled. Only those that are not where they were at
    // the start have to be written down.
    let mut moved = HashMap::new();
    let picks = (0..count.min(len)).map(|at| {
        let other = at + (random() % (len - at) as u64) as usize;
        let here = moved.remove(&at).unwrap_or(at);
        if other == at {
            return here;
        }
        moved.insert(other, here).unwrap_or(other)
    });
    picks.collect()
}

/// Random numbers that all depend on `seed` (splitmix64). The seed comes from `Env` (ADR-0003), so with
/// the same one a command picks the same elements again.
pub(crate) fn random_numbers(mut seed: u64) -> impl FnMut() -> u64 {
    move || {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (seed ^ (seed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// What `SRANDMEMBER`, `HRANDFIELD` and `ZRANDMEMBER` pick of `len` elements, by their numbers: one if
/// there is no `count`, else so many different ones, and with a negative `count` so many that can be the
/// same ones ([`pick_with_repeats`], which needs the `size` and the `allowance`).
pub(crate) fn pick_random(
    count: Option<i64>,
    len: usize,
    seed: u64,
    size: impl Fn(usize) -> u64,
    allowance: &Allowance,
) -> Result<Vec<usize>, ErrorReply> {
    let random = random_numbers(seed);
    match count {
        Some(count) if count < 0 => {
            pick_with_repeats(count.unsigned_abs(), len, random, size, allowance)
        }
        Some(count) => Ok(pick_distinct(count as usize, len, random)),
        None => Ok(pick_distinct(1, len, random)),
    }
}

/// How many different ones there are among `names`.
///
/// One command can bring hundreds of thousands, so this must not compare each with every other.
pub(crate) fn count_distinct<'a>(names: impl Iterator<Item = &'a [u8]>) -> i64 {
    let mut names: Vec<&[u8]> = names.collect();
    names.sort_unstable();
    names.dedup();
    names.len() as i64
}

/// Inline capacity of [`UpperToken`]'s stack buffer. Every real RESP command verb,
/// subcommand, and option token is shorter than this (the longest one, `CANCELSLOTMIGRATIONS`,
/// has 20 bytes), so the inline path covers every hot-path uppercase; only a pathologically long
/// token (never a real command) spills to the heap.
const UPPER_INLINE_CAP: usize = 32;

/// A stack-backed ASCII-uppercased token, the return of [`ascii_upper`].
///
/// The uppercased bytes live INLINE in a fixed `[u8; 32]` for the common short-token case
/// (every real command / subcommand / option token), so uppercasing the per-command token
/// on the dispatch hot path does ZERO heap allocation. A token longer than
/// [`UPPER_INLINE_CAP`] (never a real command) spills to a heap `Vec` fallback.
///
/// Derefs to `&[u8]` and offers [`as_slice`](UpperToken::as_slice), so callers `match` /
/// compare exactly as they did against the previous owned-`Vec<u8>` return.
pub enum UpperToken {
    /// The uppercased bytes held inline on the stack (`buf[..len]`).
    Inline {
        /// Backing storage; only the first `len` bytes are meaningful.
        buf: [u8; UPPER_INLINE_CAP],
        /// Number of valid bytes in `buf`.
        len: usize,
    },
    /// Heap fallback for a token longer than [`UPPER_INLINE_CAP`].
    Heap(Vec<u8>),
}

impl UpperToken {
    /// The uppercased bytes. Use `tok.as_slice()` to `match` against byte-string literals
    /// exactly as against the old `Vec<u8>` return.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            UpperToken::Inline { buf, len } => &buf[..*len],
            UpperToken::Heap(v) => v.as_slice(),
        }
    }
}

impl core::ops::Deref for UpperToken {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq<&[u8]> for UpperToken {
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for UpperToken {
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

/// ASCII-uppercase a byte slice for case-insensitive command/option matching (command and
/// option tokens are ASCII per RESP), WITHOUT a per-command heap allocation.
///
/// The result is a stack-backed [`UpperToken`]: for the common short token (`len <= 32`,
/// i.e. every real command) the uppercased bytes are written into an inline `[u8; 32]` with
/// no allocation; a longer token (never a real command) spills to a heap `Vec`. Uppercasing
/// is byte-identical to `[u8]::to_ascii_uppercase` (ASCII `a..=z` -> `A..=Z`, bytes `>= 0x80`
/// untouched); this is a pure function (ADR-0003: no clock, no entropy).
#[must_use]
pub fn ascii_upper(b: &[u8]) -> UpperToken {
    if b.len() <= UPPER_INLINE_CAP {
        let mut buf = [0u8; UPPER_INLINE_CAP];
        for (dst, &src) in buf.iter_mut().zip(b) {
            *dst = src.to_ascii_uppercase();
        }
        UpperToken::Inline { buf, len: b.len() }
    } else {
        // Pathologically long token (never a real command): fall back to the heap.
        UpperToken::Heap(b.iter().map(u8::to_ascii_uppercase).collect())
    }
}

/// ASCII-lowercase a byte slice into an owned `Vec<u8>` for case-insensitive matching
/// (e.g. the SCAN `TYPE` name, which Redis lowercases against the type vocabulary).
#[must_use]
pub fn ascii_lower(b: &[u8]) -> Vec<u8> {
    b.iter().map(u8::to_ascii_lowercase).collect()
}

/// Parse a float argument the way Redis `string2ld` (src/util.c) does for
/// INCRBYFLOAT, returning `None` on any input Redis rejects as not-a-valid-float.
///
/// Redis has a long double here, so for the sum itself an `f64` is not enough (`decimal.rs`). The validation
/// rules match `string2ld` as closely as `f64::from_str` allows:
///
/// - empty string -> `None` (Redis `slen == 0`).
/// - any leading OR trailing ASCII whitespace -> `None` (Redis rejects
///   `isspace(buf[0])` and requires `eptr` to consume the whole string).
/// - a parsed NaN -> `None` (Redis rejects `isnan(value)` at parse time, so a
///   `nan` increment is not-a-valid-float, NOT the result NaN/Inf error).
/// - a parsed Infinity is ALLOWED through here (Redis `strtold` parses the literal
///   `inf`/`-inf`/`infinity` tokens without ERANGE); the INCRBYFLOAT result check
///   then rejects an infinite RESULT with the NaN-or-Infinity error, matching the
///   literal-`inf` argument path.
///
/// A magnitude that is too large for an `f64` (`1e4000`) becomes Infinity here. Redis's long double takes a
/// little more, and then it is the same error or the one for the result. For the scores of a sorted set, see
/// [`parse_score`].
#[must_use]
pub fn parse_f64(arg: &[u8]) -> Option<f64> {
    if arg.is_empty() {
        return None;
    }
    // Reject surrounding whitespace WITHOUT trimming (Redis does not trim): a
    // leading or trailing ASCII space/tab/newline is a parse failure. `f64::from_str`
    // would itself reject most of these, but it accepts a leading space on some
    // platforms historically; be explicit to match Redis byte for byte.
    if arg[0].is_ascii_whitespace() || arg[arg.len() - 1].is_ascii_whitespace() {
        return None;
    }
    let s = core::str::from_utf8(arg).ok()?;
    // DIVERGENCE (acknowledged extreme edge): Rust `f64::from_str` rejects C99
    // hex-float literals like "0x1p4" that Redis's strtold/string2ld accept; this is
    // practically irrelevant for a counter command and unchanged here by design.
    let v: f64 = s.parse().ok()?;
    // Redis rejects a NaN at parse time (it is not-a-valid-float, distinct from the
    // result NaN/Inf error). Infinity is allowed through (handled by the result
    // check), matching Redis's literal-`inf` argument path.
    if v.is_nan() {
        return None;
    }
    Some(v)
}

/// Parse a number that is kept as an `f64`: the score of a member, a weight, or what SORT compares. As in Redis
/// (`string2d`), it is a [`parse_f64`] that also refuses what is too large (`1e400`) or so small that it would
/// become 0 (`1e-400`). The bounds of a range may be such numbers.
#[must_use]
pub fn parse_score(arg: &[u8]) -> Option<f64> {
    let score = parse_f64(arg)?;
    let digits = arg.split(|byte| matches!(byte, b'e' | b'E')).next()?;
    let has_digit_from = |least| digits.iter().any(|byte| (least..=b'9').contains(byte));
    let is_too_large = score.is_infinite() && has_digit_from(b'0');
    let is_too_small = score == 0.0 && has_digit_from(b'1');
    (!is_too_large && !is_too_small).then_some(score)
}

/// Parse one end of a ZSET SCORE range (ZRANGEBYSCORE / ZCOUNT / ZRANGE BYSCORE):
/// a leading `(` marks an EXCLUSIVE bound, otherwise the bound is INCLUSIVE; the rest is
/// a [`parse_f64`] (so `+inf`/`-inf`/`5`/`(5` all parse). Returns `None` on a malformed
/// bound (the caller maps it to `min or max is not a float`).
#[must_use]
pub fn parse_score_bound(arg: &[u8]) -> Option<ironcache_storage::ScoreBound> {
    use ironcache_storage::ScoreBound;
    if let Some(rest) = arg.strip_prefix(b"(") {
        parse_f64(rest).map(ScoreBound::exclusive)
    } else {
        parse_f64(arg).map(ScoreBound::inclusive)
    }
}

/// Parse one end of a ZSET LEX range (ZRANGEBYLEX / ZLEXCOUNT / ZRANGE BYLEX): `-` is the
/// minimum (before all members), `+` is the maximum (after all members), `[m` is an
/// inclusive bound at the member bytes `m`, `(m` an exclusive bound. Any other form
/// (including a bare member with no `[`/`(`) is invalid. Returns `None` on a malformed
/// bound (the caller maps it to `min or max not valid string range item`).
#[must_use]
pub fn parse_lex_bound(arg: &[u8]) -> Option<ironcache_storage::LexBound> {
    use ironcache_storage::LexBound;
    match arg.first()? {
        b'-' if arg.len() == 1 => Some(LexBound::NegInf),
        b'+' if arg.len() == 1 => Some(LexBound::PosInf),
        b'[' => Some(LexBound::Inclusive(arg[1..].to_vec())),
        b'(' => Some(LexBound::Exclusive(arg[1..].to_vec())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_comes_up_again_counts_once() {
        let names: [&[u8]; 5] = [b"b", b"a", b"", b"b", b"a"];
        assert_eq!(count_distinct(names.into_iter()), 3);
        assert_eq!(count_distinct(std::iter::empty()), 0);
    }

    #[test]
    fn a_key_that_comes_again_is_there_once() {
        let words = |words: &[&'static str]| -> Vec<Bytes> {
            words.iter().map(|&word| Bytes::from(word)).collect()
        };
        for (keys, different) in [
            (&[] as &[_], &[] as &[_]),
            (&["b"], &["b"]),
            (&["b", "b"], &["b"]),
            (&["b", "a", "", "b", "aa", "a", ""], &["b", "a", "", "aa"]),
        ] {
            let (keys, different) = (words(keys), words(different));
            assert_eq!(each_once(&keys), different);
            // The same with many.
            assert_eq!(each_once(&vec![keys; 9].concat()), different);
        }
    }

    #[test]
    fn what_is_known_is_not_new() {
        let keys = [b"b", b"a", b"b", b"c"].map(|key| Bytes::from_static(key));
        for (known, new) in [
            ([].as_slice(), ["b", "a", "c"].as_slice()),
            (&[b"a", b"x", b"a"], &["b", "c"]),
            (&[b"c", b"a", b"b"], &[]),
        ] {
            let known = known.iter().map(|key: &&[u8; 1]| key.as_slice());
            assert_eq!(each_new(&keys, known.clone()), new);
            assert_eq!(each_new(&vec![keys.clone(); 3].concat(), known), new);
        }
    }

    #[test]
    fn picks_repeat_until_the_reply_gets_too_large() {
        let mut next = 0;
        let mut count_up = || {
            next += 1;
            next
        };
        let any = &Allowance::new(0);
        let picks = pick_with_repeats(5, 3, &mut count_up, |_| 1, any);
        assert_eq!(picks.unwrap(), [1, 2, 0, 1, 2]);
        // As many small ones as fit, and one more.
        let most = MAX_REPEATED / PER_ELEMENT;
        let small = |count| pick_with_repeats(count, 3, || 0, |_| 0, any);
        assert_eq!(small(most).unwrap().len() as u64, most);
        let too_large = ErrorReply::value_out_of_range();
        assert_eq!(small(most + 1), Err(too_large.clone()));
        assert_eq!(small(u64::MAX), Err(too_large.clone()));
        // Four of 128 MB would do, if there were nothing but their bytes.
        let long = |count, len| pick_with_repeats(count, len, || 0, |_| MAX_REPEATED / 4, any);
        assert_eq!(long(3, 1).unwrap(), [0, 0, 0]);
        assert!(long(3, 0).unwrap().is_empty());
        assert_eq!(long(4, 1), Err(too_large));
    }

    /// Different ones are never more than there is, so they do not count.
    #[test]
    fn picks_repeat_until_the_reply_is_longer_than_it_may_be() {
        let of_ten = |count| pick_random(Some(count), 10, 1, |_| 7, &Allowance::new(21));
        assert_eq!(of_ten(-3).unwrap().len(), 3);
        assert_eq!(of_ten(-4), Err(ErrorReply::reply_too_long(21)));
        assert_eq!(of_ten(10).unwrap().len(), 10);
    }

    #[test]
    fn every_element_comes_up_at_random() {
        let any = &Allowance::new(0);
        let pick = |count, seed| pick_random(count, 5, seed, |_| 1, any).unwrap();
        // One command picks others from one pick to the next, and so do two commands.
        let mut picks = [
            pick(Some(-1_000), 1),
            (0..1_000).flat_map(|seed| pick(None, seed)).collect(),
        ];
        for picks in &mut picks {
            picks.sort_unstable();
            let times: Vec<usize> = picks.chunk_by(|a, b| a == b).map(<[_]>::len).collect();
            assert_eq!(times.len(), 5, "{times:?}");
            assert!(
                times.iter().all(|times| (150..250).contains(times)),
                "{times:?}"
            );
        }
        // The same seed gives the same.
        for count in [None, Some(3), Some(-3)] {
            assert_eq!(pick(count, 7), pick(count, 7));
        }
    }

    #[test]
    fn distinct_picks_are_the_first_ones_of_a_shuffled_deck() {
        let mut seed = 1u64;
        let mut random = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            seed >> 7
        };
        for len in [0, 1, 2, 3, 10, 500] {
            for count in [0, 1, 2, 9, 10, 11, 499, 500, usize::MAX] {
                let numbers: Vec<u64> = (0..len).map(|_| random()).collect();
                let picks = pick_distinct(count, len, {
                    let mut numbers = numbers.iter();
                    move || *numbers.next().expect("one random number for each pick")
                });
                let mut deck: Vec<usize> = (0..len).collect();
                for (at, number) in numbers.iter().enumerate().take(count) {
                    deck.swap(at, at + (number % (len - at) as u64) as usize);
                }
                assert_eq!(picks, deck[..count.min(len)], "{count} of {len}");
            }
        }
        // Each of three comes first about as often as the others.
        let mut first = [0; 3];
        for _ in 0..3_000 {
            first[pick_distinct(2, 3, &mut random)[0]] += 1;
        }
        assert!(
            first.iter().all(|times| (900..1_100).contains(times)),
            "{first:?}"
        );
    }

    #[test]
    fn ascii_upper_inline_is_byte_identical_to_std() {
        // The common short-token path (inline stack buffer, zero heap alloc) must match
        // `[u8]::to_ascii_uppercase` byte for byte: ASCII a-z -> A-Z, everything else
        // (digits, punctuation, bytes >= 0x80) untouched.
        for token in [
            &b""[..],
            b"GET",
            b"set",
            b"HsEt",
            b"WITHSCORES",
            b"CANCELSLOTMIGRATIONS",
            b"Key-With_Digits123",
            b"\x00\x80\xffAbZ",
        ] {
            let up = ascii_upper(token);
            assert!(matches!(up, UpperToken::Inline { .. }));
            assert_eq!(up.as_slice(), token.to_ascii_uppercase().as_slice());
        }
        // A 32-byte token is the largest that still stays inline (boundary).
        let at_cap = vec![b'a'; UPPER_INLINE_CAP];
        let up = ascii_upper(&at_cap);
        assert!(matches!(up, UpperToken::Inline { .. }));
        assert_eq!(up.as_slice(), at_cap.to_ascii_uppercase().as_slice());
    }

    #[test]
    fn ascii_upper_long_token_uses_heap_fallback() {
        // A token longer than the inline capacity (never a real command) spills to the heap
        // and still uppercases byte-identically.
        let long = vec![b'z'; UPPER_INLINE_CAP + 1];
        let up = ascii_upper(&long);
        assert!(matches!(up, UpperToken::Heap(_)));
        assert_eq!(up.as_slice(), vec![b'Z'; UPPER_INLINE_CAP + 1].as_slice());

        // A much longer mixed token also matches std uppercasing exactly.
        let mixed: Vec<u8> = (0u16..300).map(|n| (n % 256) as u8).collect();
        let up = ascii_upper(&mixed);
        assert!(matches!(up, UpperToken::Heap(_)));
        assert_eq!(up.as_slice(), mixed.to_ascii_uppercase().as_slice());
    }

    #[test]
    fn upper_token_compares_like_the_old_vec() {
        // Deref + the PartialEq impls keep the call sites' `match`/`==` working unchanged.
        let tok = ascii_upper(b"count");
        assert_eq!(tok.as_slice(), b"COUNT");
        assert!(tok == b"COUNT"); // PartialEq<&[u8; N]>
        let as_bytes: &[u8] = b"COUNT";
        assert!(tok == as_bytes); // PartialEq<&[u8]>
        assert!(tok.eq_ignore_ascii_case(b"count")); // via Deref to [u8]
        assert_eq!(tok.len(), 5); // via Deref
    }

    #[test]
    fn parse_f64_accepts_valid_floats() {
        assert_eq!(parse_f64(b"10.5"), Some(10.5));
        assert_eq!(parse_f64(b"0"), Some(0.0));
        assert_eq!(parse_f64(b"-2.5"), Some(-2.5));
        assert_eq!(parse_f64(b"5"), Some(5.0));
        assert_eq!(parse_f64(b"3.0e3"), Some(3000.0));
        assert_eq!(parse_f64(b"+1.5"), Some(1.5));
        // Infinity literals parse (the result check rejects an infinite result).
        assert!(parse_f64(b"inf").unwrap().is_infinite());
        assert!(parse_f64(b"-inf").unwrap().is_sign_negative());
    }

    #[test]
    fn parse_f64_rejects_redis_invalid_floats() {
        // Empty, surrounding whitespace, NaN, and non-numeric are rejected.
        assert_eq!(parse_f64(b""), None);
        assert_eq!(parse_f64(b" 1.5"), None);
        assert_eq!(parse_f64(b"1.5 "), None);
        assert_eq!(parse_f64(b"\t1"), None);
        assert_eq!(parse_f64(b"abc"), None);
        assert_eq!(parse_f64(b"nan"), None);
        assert_eq!(parse_f64(b"NaN"), None);
    }

    #[test]
    fn a_score_has_to_fit() {
        for (text, score) in [
            (&b"1e308"[..], 1e308),
            (b"1e-320", 1e-320),
            (b"0e5", 0.0),
            (b"-0.0E-999", -0.0),
            (b"inf", f64::INFINITY),
            (b"-Infinity", f64::NEG_INFINITY),
        ] {
            assert_eq!(parse_score(text), Some(score));
        }
        for text in [
            &b"1e309"[..],
            b"-1e400",
            b"1e-400",
            b"-0.01e-400",
            b"nan",
            b"",
        ] {
            assert_eq!(parse_score(text), None, "{}", String::from_utf8_lossy(text));
        }
        // The bound of a range does not have to fit.
        assert!(parse_score_bound(b"(1e400").is_some());
    }

    #[test]
    fn what_is_wrong_with_a_number_is_said_as_in_redis() {
        const NO_NUMBER: &str = "-ERR value is not an integer or out of range";
        const NOT_POSITIVE: &str = "-ERR value is out of range, must be positive";
        const NO_DATABASE: &str = "-ERR DB index is out of range";
        const TOO_LOW: &str = "-ERR value is out of range, value must between -9223372036854775807 and \
                               9223372036854775807";
        fn why<T: std::fmt::Debug>(parsed: Result<T, ErrorReply>) -> String {
            parsed.unwrap_err().line()
        }

        assert_eq!(parse_between(b"1", 1, 5), Ok(1));
        assert_eq!(parse_between(b"5", 1, 5), Ok(5));
        let refused = why(parse_between(b"6", 1, 5));
        assert_eq!(
            refused,
            "-ERR value is out of range, value must between 1 and 5"
        );
        assert_eq!(why(parse_between(b"a", 1, 5)), NO_NUMBER);

        assert_eq!(parse_signed_count(b"9223372036854775807"), Ok(i64::MAX));
        assert_eq!(parse_signed_count(b"-9223372036854775807"), Ok(-i64::MAX));
        assert_eq!(why(parse_signed_count(b"-9223372036854775808")), TOO_LOW);

        assert_eq!(parse_pop_count(b"0"), Ok(0));
        for word in ["-1", "a", ""] {
            assert_eq!(why(parse_pop_count(word.as_bytes())), NOT_POSITIVE);
        }

        assert_eq!(parse_database(b"15", 16), Ok(15));
        for word in ["16", "-1", "2147483647"] {
            assert_eq!(why(parse_database(word.as_bytes(), 16)), NO_DATABASE);
        }
        let refused = why(parse_database(b"2147483648", 16));
        assert!(
            refused.ends_with("between -2147483648 and 2147483647"),
            "{refused}"
        );

        let picks = |words: &[&'static str]| {
            let words: Vec<Bytes> = words.iter().map(|word| Bytes::from(*word)).collect();
            parse_picks(&words, "WITHSCORES")
        };
        assert_eq!(picks(&[]), Ok((None, false)));
        assert_eq!(picks(&["-3"]), Ok((Some(-3), false)));
        assert_eq!(picks(&["3", "withScores"]), Ok((Some(3), true)));
        // The reply would have twice as many elements.
        assert_eq!(
            picks(&["4611686018427387903", "WITHSCORES"]).unwrap().0,
            Some(i64::MAX / 2)
        );
        let refused = why(picks(&["4611686018427387904", "WITHSCORES"]));
        assert_eq!(refused, "-ERR value is out of range");
        for words in [&["3", "WITHVALUES"][..], &["3", "WITHSCORES", "3"]] {
            assert_eq!(why(picks(words)), "-ERR syntax error");
        }
        // The number is looked at first.
        assert_eq!(why(picks(&["a", "WITHVALUES", "3"])), NO_NUMBER);
    }
}

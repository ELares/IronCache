// SPDX-License-Identifier: MIT OR Apache-2.0
//! `SORT` and `SORT_RO` (COMMANDS.md generic, Redis `sortCommand`): sort the elements of a list, a set or
//! a sorted set, and reply them or store them as a list.
//!
//! `SORT key [BY pattern] [LIMIT offset count] [GET pattern [GET pattern ...]] [ASC|DESC] [ALPHA]
//! [STORE destination]`. `SORT_RO` is the same without `STORE`, so a replica and a user who may only read
//! can run it.
//!
//! ## In steps
//!
//! A `BY` or `GET` pattern leads from an element to a key that the command does not name, and that key can
//! be on any shard. So the work is split where it needs the data of another key:
//!
//! 1. Parse the options ([`Sort::parse`]).
//! 2. Read the elements ([`read_elements`]), where the source is.
//! 3. Look up what they are to be sorted by ([`Sort::weighed_by`], [`look_up`]), wherever that is.
//! 4. Sort them and apply the `LIMIT` ([`Sort::order`]).
//! 5. Look up what the `GET`s lead to ([`Sort::looks_up`], [`look_up`]).
//! 6. Put the result together ([`Sort::result`]), and reply it ([`reply_sorted`]) or store it
//!    ([`store_sorted`]), where the destination is.
//!
//! With everything on one shard, [`cmd_sort`] goes through them there. Otherwise the coordinator does, and
//! has the steps 2, 3, 5 and 6 done by the shards that have the keys.
//!
//! ## What Redis leaves open
//!
//! - The order of a set with `BY nosort`. Here it is the order in which the set has its members.
//! - The order of elements that have the same weight with `ALPHA`. Here they are sorted themselves, as
//!   they are in both when the weights are numbers.
//!
//! Text is compared byte by byte, which is what Redis does in the C locale.
//!
//! ## What it may take
//!
//! The elements of one key are not many times more than what is stored. What the patterns find can be: an element can
//! be in a list a million times and lead to the same large value each time, and there can be a million `GET`s. So there
//! is a limit for that ([`Room`]), and beyond it the command is refused. Redis has none.

use crate::cmd_hash::look_at_field;
use crate::cmd_keyspace::remove_key;
use crate::cmd_util::{ascii_upper, parse_i64, parse_score};
use bytes::Bytes;
use ironcache_config::notify::{EventClass, record};
use ironcache_protocol::{ErrorReply, Request, Value, key_slot};
use ironcache_storage::{
    DataType, ExpireWrite, NewValueOwned, RmwAction, RmwStep, Store, UnixMillis,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The most memory that a `SORT` may take for what its `BY` finds, and after that for what its `GET`s find.
const MOST_FOUND: usize = 512 * 1024 * 1024;

/// About what one thing that is found takes besides its own bytes, until it has been sent.
const PER_THING: usize = 128;

/// How much more a `SORT` may find. All shards that look something up for it at the same time share this.
#[derive(Debug, Clone)]
pub struct Room(Arc<AtomicUsize>);

/// It has found more than it may.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooMuch;

impl From<TooMuch> for ErrorReply {
    fn from(_: TooMuch) -> Self {
        ErrorReply::sort_finds_too_much(MOST_FOUND / 1024 / 1024)
    }
}

impl Room {
    fn new(bytes: usize) -> Self {
        Room(Arc::new(AtomicUsize::new(bytes)))
    }

    /// Take so many bytes of it, before they are used.
    fn take(&self, bytes: usize) -> Result<(), TooMuch> {
        let take = |left: usize| left.checked_sub(bytes);
        let taken = (self.0).fetch_update(Ordering::Relaxed, Ordering::Relaxed, take);
        taken.map(|_| ()).map_err(|_| TooMuch)
    }
}

/// A `BY` or `GET` pattern that leads from an element to a key: the element takes the place of the first
/// `*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern {
    before: Bytes,
    after: Bytes,
    /// With `->` after the `*` the pattern is about a field of a hash, not about a string.
    field: Option<Bytes>,
}

impl Pattern {
    /// `None` if there is no `*` in it.
    fn parse(pattern: &Bytes) -> Option<Self> {
        let star = pattern.iter().position(|&byte| byte == b'*')?;
        let rest = star + 1;
        let arrow = pattern[rest..].windows(2).position(|two| two == b"->");
        // Without a name behind it the arrow is part of the key.
        let arrow = arrow
            .map(|at| rest + at)
            .filter(|at| at + 2 < pattern.len());
        Some(Pattern {
            before: pattern.slice(..star),
            after: pattern.slice(rest..arrow.unwrap_or(pattern.len())),
            field: arrow.map(|at| pattern.slice(at + 2..)),
        })
    }

    /// The key it leads to from `element`.
    #[must_use]
    pub fn key_for(&self, element: &[u8]) -> Vec<u8> {
        [&self.before, element, &self.after].concat()
    }

    /// The field of a hash it is about, if it is not about a string.
    #[must_use]
    pub fn field(&self) -> Option<&Bytes> {
        self.field.as_ref()
    }

    /// The hash slot of every key it leads to, or `None` if that depends on the element. It does not when
    /// there is a hash tag in front of the `*`.
    fn slot(&self) -> Option<u16> {
        let open = self.before.iter().position(|&byte| byte == b'{')?;
        let tag = &self.before[open + 1..];
        let close = tag.iter().position(|&byte| byte == b'}')?;
        (close > 0).then(|| key_slot(&self.before))
    }

    fn look_up<S: Store>(
        &self,
        store: &mut S,
        db: u32,
        now: UnixMillis,
        elements: &[Vec<u8>],
        room: &Room,
    ) -> Result<Vec<Option<Vec<u8>>>, TooMuch> {
        let field = self.field.as_deref();
        elements
            .iter()
            .map(|element| look_up(store, db, now, &self.key_for(element), field, room))
            .collect()
    }
}

/// What a `BY` or a `GET` is about.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    /// The element itself: without a `BY`, and with `GET #`.
    Element,
    /// A pattern without a `*` leads nowhere. As a `BY` it switches sorting off, and a `GET` finds nothing.
    Nothing,
    /// What is stored under the keys that the pattern leads to.
    Keys(Pattern),
}

impl Target {
    fn parse(pattern: &Bytes) -> Self {
        Pattern::parse(pattern).map_or(Target::Nothing, Target::Keys)
    }

    fn pattern(&self) -> Option<&Pattern> {
        match self {
            Target::Keys(pattern) => Some(pattern),
            Target::Element | Target::Nothing => None,
        }
    }
}

/// A parsed `SORT` or `SORT_RO`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sort {
    /// The key that has the elements.
    pub source: Bytes,
    /// Where to store the result, instead of sending it to the client.
    pub destination: Option<Bytes>,
    by: Target,
    gets: Vec<Target>,
    /// Offset and count. A negative count means "all the rest".
    limit: (i64, i64),
    descending: bool,
    alpha: bool,
    /// [`MOST_FOUND`]
    most_found: usize,
}

/// The elements to sort, in the order in which their key has them.
#[derive(Debug, Default)]
pub struct Elements {
    pub all: Vec<Vec<u8>>,
    /// They are the members of a set, so that order means nothing.
    of_a_set: bool,
}

impl Sort {
    /// Parse a `SORT`, or a `SORT_RO` if it `may_store` nothing.
    ///
    /// In cluster mode the patterns have to stay in the slot of the source, like the keys of any other
    /// command.
    pub fn parse(request: &Request, may_store: bool, in_cluster: bool) -> Result<Self, ErrorReply> {
        let Some(source) = request.args.get(1) else {
            let name = if may_store { "sort" } else { "sort_ro" };
            return Err(ErrorReply::wrong_arity(name));
        };
        let mut sort = Sort {
            source: source.clone(),
            destination: None,
            by: Target::Element,
            gets: Vec::new(),
            limit: (0, -1),
            descending: false,
            alpha: false,
            most_found: MOST_FOUND,
        };
        let stays_in_slot = |option, target: &Target| match target.pattern() {
            Some(pattern) if in_cluster && pattern.slot() != Some(key_slot(source)) => {
                Err(ErrorReply::sort_pattern_leaves_slot(option))
            }
            _ => Ok(()),
        };
        let mut args = request.args[2..].iter();
        while let Some(option) = args.next() {
            let mut value = || args.next().ok_or_else(ErrorReply::syntax_error);
            match ascii_upper(option).as_slice() {
                b"ASC" => sort.descending = false,
                b"DESC" => sort.descending = true,
                b"ALPHA" => sort.alpha = true,
                b"LIMIT" => {
                    let (offset, count) = (value()?, value()?);
                    let number = |arg| parse_i64(arg).ok_or_else(ErrorReply::not_an_integer);
                    sort.limit = (number(offset)?, number(count)?);
                }
                b"BY" => {
                    sort.by = Target::parse(value()?);
                    stays_in_slot("BY", &sort.by)?;
                }
                b"GET" => {
                    let pattern = value()?;
                    let get = match pattern.as_ref() {
                        b"#" => Target::Element,
                        _ => Target::parse(pattern),
                    };
                    stays_in_slot("GET", &get)?;
                    sort.gets.push(get);
                }
                b"STORE" if may_store => sort.destination = Some(value()?.clone()),
                _ => return Err(ErrorReply::syntax_error()),
            }
        }
        Ok(sort)
    }

    /// The pattern that leads to what the elements are sorted by, if it is not the elements themselves.
    #[must_use]
    pub fn weighed_by(&self) -> Option<&Pattern> {
        self.by.pattern()
    }

    /// The patterns of all `GET`s that lead somewhere, in their order.
    pub fn looks_up(&self) -> impl Iterator<Item = &Pattern> {
        self.gets.iter().filter_map(Target::pattern)
    }

    /// The room for what [`Self::weighed_by`] finds for `elements`.
    pub fn room_for_weights(&self, elements: &[Vec<u8>]) -> Result<Room, TooMuch> {
        let by = self.weighed_by().map(|_| &self.by);
        self.room_for(by, elements)
    }

    /// The room for what the `GET`s find for `elements`.
    pub fn room_for_gets(&self, elements: &[Vec<u8>]) -> Result<Room, TooMuch> {
        self.room_for(&self.gets, elements)
    }

    /// The room for what `targets` find for each of `elements`. What does not depend on the values is taken already.
    fn room_for<'a>(
        &self,
        targets: impl IntoIterator<Item = &'a Target>,
        elements: &[Vec<u8>],
    ) -> Result<Room, TooMuch> {
        let room = Room::new(self.most_found);
        let bytes: usize = elements.iter().map(Vec::len).sum();
        for target in targets {
            // The element is in the name of a key, or in the result.
            let around = (target.pattern()).map_or(0, |its| its.before.len() + its.after.len());
            let without = elements.len().saturating_mul(PER_THING + around);
            room.take(without.saturating_add(bytes))?;
        }
        Ok(room)
    }

    /// Sort the elements and apply the `LIMIT`. `weights` is what [`look_up`] found for
    /// [`Self::weighed_by`], one for each element.
    pub fn order(
        &self,
        elements: Elements,
        weights: Option<Vec<Option<Vec<u8>>>>,
    ) -> Result<Vec<Vec<u8>>, ErrorReply> {
        let Elements { mut all, of_a_set } = elements;
        let stores = self.destination.is_some();
        if self.by == Target::Nothing && !(of_a_set && stores) {
            // `DESC` turns the order around that a list or a sorted set has. A set has none.
            if self.descending && !of_a_set {
                all.reverse();
            }
        } else {
            // A set that is to be stored without sorting is sorted as text after all: what is stored must
            // not depend on the order in which the set happens to have its members.
            let as_text = self.alpha || self.by == Target::Nothing;
            // Whatever has the same weight is sorted by itself, so the result is always the same.
            match weights {
                Some(weights) if as_text => {
                    // An element without a weight comes before all that have one.
                    let mut weighed: Vec<_> = weights.into_iter().zip(all).collect();
                    weighed.sort_unstable();
                    all = weighed.into_iter().map(|(_, element)| element).collect();
                }
                None if as_text => all.sort_unstable(),
                weights => {
                    let mut weighed = Vec::with_capacity(all.len());
                    let mut weights = weights.map(Vec::into_iter);
                    for element in all {
                        let number = match &mut weights {
                            Some(weights) => to_number(weights.next().flatten().as_deref()),
                            None => to_number(Some(&element)),
                        };
                        weighed.push((number?, element));
                    }
                    weighed.sort_unstable_by(|a, b| {
                        // They always compare: none of them is a NaN.
                        let by_number = a.0.partial_cmp(&b.0);
                        by_number
                            .unwrap_or(std::cmp::Ordering::Equal)
                            .then_with(|| a.1.cmp(&b.1))
                    });
                    all = weighed.into_iter().map(|(_, element)| element).collect();
                }
            }
            if self.descending {
                all.reverse();
            }
        }
        let (offset, count) = self.limit;
        let to_index = |number: i64| usize::try_from(number).unwrap_or(0).min(all.len());
        let from = to_index(offset);
        let to = if count < 0 {
            all.len()
        } else {
            (from + to_index(count)).min(all.len())
        };
        all.truncate(to);
        all.drain(..from);
        Ok(all)
    }

    /// Put the result together: what each `GET` finds for each element, or without any the elements.
    /// `found` is what [`look_up`] found for each pattern of [`Self::looks_up`], within [`Self::room_for_gets`].
    #[must_use]
    pub fn result(
        &self,
        elements: Vec<Vec<u8>>,
        found: Vec<Vec<Option<Vec<u8>>>>,
    ) -> Vec<Option<Vec<u8>>> {
        if self.gets.is_empty() {
            return elements.into_iter().map(Some).collect();
        }
        let mut found: Vec<_> = found.into_iter().map(Vec::into_iter).collect();
        let mut result = Vec::with_capacity(elements.len() * self.gets.len());
        for element in elements {
            let mut found = found.iter_mut();
            for get in &self.gets {
                result.push(match get {
                    Target::Element => Some(element.clone()),
                    Target::Nothing => None,
                    Target::Keys(_) => found.next().and_then(Iterator::next).flatten(),
                });
            }
        }
        result
    }
}

/// The number to sort by. A weight that does not exist counts as 0, and so does an empty one.
fn to_number(weight: Option<&[u8]>) -> Result<f64, ErrorReply> {
    match weight {
        None | Some(b"") => Ok(0.0),
        Some(text) => parse_score(text).ok_or_else(ErrorReply::sort_not_numbers),
    }
}

/// Read the elements of `key`. A key that does not exist has none.
pub fn read_elements<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
) -> Result<Elements, ErrorReply> {
    let Some(value) = store.read(db, key, now) else {
        return Ok(Elements::default());
    };
    let all = if let Some(list) = value.as_list() {
        list.range(0, -1)
    } else if let Some(set) = value.as_set() {
        set.members()
    } else if let Some(zset) = value.as_zset() {
        let members = zset.members_with_scores().into_iter();
        members.map(|(member, _)| member).collect()
    } else {
        return Err(ErrorReply::wrong_type());
    };
    Ok(Elements {
        all,
        of_a_set: value.data_type() == DataType::Set,
    })
}

/// Find the value of `key`: that of a string, or with a `field` that of the field of a hash. A key that
/// does not exist has none, and neither has one that holds something else. It is only copied if there is `room`.
pub fn look_up<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    field: Option<&[u8]>,
    room: &Room,
) -> Result<Option<Vec<u8>>, TooMuch> {
    let copy = |value: &[u8]| room.take(value.len()).map(|()| value.to_vec());
    let found = match field {
        None => {
            let value = store.read(db, key, now);
            let value = value.filter(|value| value.data_type() == DataType::String);
            value.map(|value| copy(value.as_bytes()))
        }
        Some(field) => look_at_field(store, db, now, key, field, copy),
    };
    found.transpose()
}

/// The reply of a `SORT` without `STORE`.
#[must_use]
pub fn reply_sorted(result: Vec<Option<Vec<u8>>>) -> Value {
    let values = result.into_iter();
    Value::Array(Some(
        values
            .map(|value| value.map_or(Value::Null, |value| Value::bulk(Bytes::from(value))))
            .collect(),
    ))
}

/// Store the result of a `SORT` as a list at `destination`, whatever is there now, and reply its length.
/// Without a result nothing is there afterwards.
pub fn store_sorted<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    destination: &[u8],
    result: Vec<Option<Vec<u8>>>,
) -> Value {
    let length = result.len() as i64;
    if result.is_empty() {
        remove_key(store, db, now, destination);
    } else {
        // What a `GET` did not find is an empty element.
        let elements = result.into_iter().map(Option::unwrap_or_default).collect();
        store.rmw(db, destination, now, move |_| {
            record(EventClass::List, "sortstore", destination, db);
            RmwStep {
                action: RmwAction::Replace(NewValueOwned::list(elements)),
                expire: ExpireWrite::Clear,
                reply: (),
            }
        });
    }
    Value::Integer(length)
}

/// `SORT` and `SORT_RO` with everything on this shard.
fn sort_here<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    sort: &Sort,
) -> Result<Value, ErrorReply> {
    let elements = read_elements(store, db, now, &sort.source)?;
    let mut look_up_all =
        |patterns: &mut dyn Iterator<Item = &Pattern>, elements: &[_], room: &_| {
            patterns
                .map(|pattern| pattern.look_up(store, db, now, elements, room))
                .collect::<Result<Vec<_>, _>>()
        };
    let room = sort.room_for_weights(&elements.all)?;
    let weights = look_up_all(&mut sort.weighed_by().into_iter(), &elements.all, &room)?;
    let elements = sort.order(elements, weights.into_iter().next())?;
    let room = sort.room_for_gets(&elements)?;
    let found = look_up_all(&mut sort.looks_up(), &elements, &room)?;
    let result = sort.result(elements, found);
    Ok(match &sort.destination {
        Some(destination) => store_sorted(store, db, now, destination, result),
        None => reply_sorted(result),
    })
}

/// `SORT key [BY ...] [LIMIT ...] [GET ...] [ASC|DESC] [ALPHA] [STORE destination]`, with every key on this
/// shard.
pub fn cmd_sort<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    request: &Request,
    in_cluster: bool,
) -> Value {
    Sort::parse(request, true, in_cluster)
        .and_then(|sort| sort_here(store, db, now, &sort))
        .unwrap_or_else(Value::error)
}

/// `SORT_RO key [BY ...] [LIMIT ...] [GET ...] [ASC|DESC] [ALPHA]`, with every key on this shard.
pub fn cmd_sort_ro<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    request: &Request,
    in_cluster: bool,
) -> Value {
    Sort::parse(request, false, in_cluster)
        .and_then(|sort| sort_here(store, db, now, &sort))
        .unwrap_or_else(Value::error)
}

/// What the options of a `SORT` say about keys other than the source.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct NamedByOptions<'a> {
    /// The key the result is written to. With several `STORE`s the last one counts.
    pub(crate) store: Option<&'a [u8]>,
    /// The `BY` and `GET` patterns that lead to keys. The command does not name those keys.
    pub(crate) patterns: Vec<&'a Bytes>,
}

/// Find the keys in the options (the args after the source key). It steps over the options just like
/// [`Sort::parse`] does, so nobody can hide the real destination behind an option's value or a second
/// `STORE`. It does not judge the options: if they do not parse, the `SORT` itself fails.
pub(crate) fn named_by_options(args: &[Bytes]) -> NamedByOptions<'_> {
    let mut named = NamedByOptions::default();
    let mut i = 0;
    while let Some(option) = args.get(i) {
        let value = args.get(i + 1);
        i += match ascii_upper(option).as_slice() {
            b"BY" | b"GET" => {
                named
                    .patterns
                    .extend(value.filter(|pattern| pattern.contains(&b'*')));
                2
            }
            b"STORE" => {
                named.store = value.map(Bytes::as_ref).or(named.store);
                2
            }
            b"LIMIT" => 3,
            _ => 1,
        };
    }
    named
}

/// The patterns of a `SORT` or `SORT_RO`, whether it parses or not.
fn patterns(request: &Request) -> Vec<&Bytes> {
    named_by_options(request.args.get(2..).unwrap_or_default()).patterns
}

/// Whether this `SORT` or `SORT_RO` reads keys that it does not name, because of a `BY` or `GET` pattern.
#[must_use]
pub fn sort_reads_unnamed_keys(request: &Request) -> bool {
    !patterns(request).is_empty()
}

/// Whether every key that the patterns of this `SORT` or `SORT_RO` can lead to is in a slot for which
/// `is_there` says so.
pub fn sort_patterns_stay(request: &Request, is_there: impl Fn(u16) -> bool) -> bool {
    patterns(request)
        .into_iter()
        .filter_map(Pattern::parse)
        .all(|pattern| pattern.slot().is_some_and(&is_there))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(command: &str) -> Request {
        Request {
            args: command
                .split(' ')
                .map(|word| Bytes::copy_from_slice(word.as_bytes()))
                .collect(),
        }
    }

    #[test]
    fn the_options_name_the_last_store_and_the_patterns() {
        for (options, store, patterns) in [
            ("", None, ""),
            ("ALPHA DESC LIMIT 0 5", None, ""),
            ("STORE a", Some("a"), ""),
            ("store a ASC Store b", Some("b"), ""),
            // An option's value is not an option, whatever it looks like.
            ("BY STORE a STORE b", Some("b"), ""),
            ("LIMIT STORE a STORE b", Some("b"), ""),
            ("GET # STORE get", Some("get"), ""),
            // Without a `*` they lead nowhere.
            ("BY nosort GET w GET w->f", None, ""),
            ("BY w_*", None, "w_*"),
            ("GET # GET w_* STORE a BY *->f", Some("a"), "w_* *->f"),
            // Cut short; SORT refuses it.
            ("STORE a STORE", Some("a"), ""),
            ("GET", None, ""),
        ] {
            let args: Vec<Bytes> = options
                .split_whitespace()
                .map(|word| Bytes::copy_from_slice(word.as_bytes()))
                .collect();
            let named = named_by_options(&args);
            assert_eq!(named.store, store.map(str::as_bytes), "{options}");
            let found: Vec<&[u8]> = named.patterns.iter().map(|pattern| &pattern[..]).collect();
            let expected: Vec<&[u8]> = patterns.split_whitespace().map(str::as_bytes).collect();
            assert_eq!(found, expected, "{options}");
        }
    }

    #[test]
    fn a_pattern_leads_to_a_key_or_to_a_field() {
        for (pattern, key, field) in [
            ("w_*", "w_7", None),
            ("*", "7", None),
            ("a*b*c", "a7b*c", None),
            ("h_*->f", "h_7", Some("f")),
            ("h_*:x->f->g", "h_7:x", Some("f->g")),
            // Only behind the `*` an arrow is about a field, and only with a name.
            ("a->b_*", "a->b_7", None),
            ("h_*->", "h_7->", None),
        ] {
            let pattern = Pattern::parse(&Bytes::from_static(pattern.as_bytes())).unwrap();
            assert_eq!(pattern.key_for(b"7"), key.as_bytes());
            assert_eq!(
                pattern.field().map(|field| &field[..]),
                field.map(str::as_bytes)
            );
        }
        assert_eq!(Pattern::parse(&Bytes::from_static(b"w_7->f")), None);
    }

    #[test]
    fn a_hash_tag_in_front_of_the_star_fixes_the_slot() {
        for (pattern, tag) in [
            ("{t}:*", Some("t")),
            ("w:{t}*->f", Some("t")),
            ("{a{b}*", Some("a{b")),
            ("w_*", None),
            // The element is part of the tag, or could be.
            ("{*}", None),
            ("{t*}", None),
            ("*{t}", None),
            // An empty tag is none, and the first one counts.
            ("{}{t}*", None),
        ] {
            let parsed = Pattern::parse(&Bytes::from_static(pattern.as_bytes())).unwrap();
            assert_eq!(
                parsed.slot(),
                tag.map(|tag| key_slot(tag.as_bytes())),
                "{pattern}"
            );
            for element in ["", "7", "}", "{x}", "a}b{"] {
                let slot = key_slot(&parsed.key_for(element.as_bytes()));
                assert!(parsed.slot().is_none_or(|fixed| fixed == slot), "{pattern}");
            }
        }
        let there = |slot| slot == key_slot(b"t");
        assert!(sort_patterns_stay(&request("SORT k"), there));
        assert!(sort_patterns_stay(
            &request("SORT k BY nosort GET #"),
            there
        ));
        assert!(sort_patterns_stay(
            &request("SORT k BY {t}* GET a{t}*->f"),
            there
        ));
        assert!(!sort_patterns_stay(
            &request("SORT k BY {t}* GET {u}*"),
            there
        ));
        assert!(!sort_patterns_stay(&request("SORT k BY {t}* GET *"), there));
    }

    #[test]
    fn in_a_cluster_a_pattern_has_to_stay_in_the_slot_of_the_source() {
        let parse = |command: &str, in_cluster| Sort::parse(&request(command), true, in_cluster);
        for command in [
            "SORT k",
            "SORT k BY nosort GET # GET other",
            "SORT {k}x BY {k}w_* GET {k}*->f",
        ] {
            assert!(parse(command, true).is_ok(), "{command}");
        }
        for (command, option) in [("SORT k BY w_*", "BY"), ("SORT k GET {t}*", "GET")] {
            assert!(parse(command, false).is_ok(), "{command}");
            let error = parse(command, true).unwrap_err();
            assert_eq!(error, ErrorReply::sort_pattern_leaves_slot(option));
        }
    }

    /// Sort `elements` with the options of `command`. `weights` are what its `BY` finds.
    fn order(
        command: &str,
        elements: &str,
        of_a_set: bool,
        weights: Option<&[Option<&str>]>,
    ) -> String {
        let bytes = |text: &str| text.as_bytes().to_vec();
        let sort = Sort::parse(&request(command), true, false).unwrap();
        let elements = Elements {
            all: elements.split_whitespace().map(bytes).collect(),
            of_a_set,
        };
        let weights = weights.map(|weights| {
            let weights = weights.iter();
            weights.map(|weight| weight.map(bytes)).collect()
        });
        match sort.order(elements, weights) {
            Ok(ordered) => String::from_utf8(ordered.join(&b' ')).unwrap(),
            Err(error) => error.message().to_owned(),
        }
    }

    #[test]
    fn elements_are_ordered_the_way_redis_does_it() {
        let not_numbers = ErrorReply::sort_not_numbers();
        for (command, elements, expected) in [
            ("SORT k", "3 10 -1 2.5 -inf", "-inf -1 2.5 3 10"),
            ("SORT k DESC", "3 10 -1", "10 3 -1"),
            ("SORT k DESC ASC", "3 10 -1", "-1 3 10"),
            ("SORT k ALPHA", "3 10 b a", "10 3 a b"),
            ("SORT k ALPHA DESC", "3 10 b a", "b a 3 10"),
            // The same number, spelled in different ways: as text.
            ("SORT k", "1.0 1 01", "01 1 1.0"),
            ("SORT k DESC", "1.0 1 01", "1.0 1 01"),
            ("SORT k", "1 x", not_numbers.message()),
            ("SORT k LIMIT 1 2", "4 3 2 1", "2 3"),
            ("SORT k LIMIT -5 2", "4 3 2 1", "1 2"),
            ("SORT k LIMIT 2 -1", "4 3 2 1", "3 4"),
            ("SORT k LIMIT 9 1", "4 3 2 1", ""),
            ("SORT k LIMIT 1 0", "4 3 2 1", ""),
            ("SORT k LIMIT 1 9223372036854775807", "4 3 2 1", "2 3 4"),
            ("SORT k BY nosort", "c a b", "c a b"),
            ("SORT k BY nosort DESC LIMIT 0 2", "c a b", "b a"),
            ("SORT k BY nosort DESC STORE d", "c a b", "b a c"),
        ] {
            assert_eq!(order(command, elements, false, None), expected, "{command}");
        }
        // A set has no order to keep, or to turn around.
        assert_eq!(order("SORT k BY nosort DESC", "c a b", true, None), "c a b");
        assert_eq!(
            order("SORT k BY nosort STORE d", "c a b", true, None),
            "a b c"
        );
        let descending = "SORT k BY nosort DESC STORE d LIMIT 0 1";
        assert_eq!(order(descending, "c a b", true, None), "c");
    }

    #[test]
    fn weights_come_from_the_keys_of_the_pattern() {
        let weights = [Some("20"), None, Some("3"), Some(""), Some("20")];
        for (command, expected) in [
            // No weight and an empty one are 0.
            ("SORT k BY w_*", "b d c a e"),
            ("SORT k BY w_* DESC", "e a c d b"),
            // As text no weight comes before an empty one, and that before all others.
            ("SORT k BY w_* ALPHA", "b d a e c"),
            ("SORT k BY w_* ALPHA DESC LIMIT 0 2", "c e"),
        ] {
            assert_eq!(order(command, "a b c d e", false, Some(&weights)), expected);
        }
        let not_numbers = ErrorReply::sort_not_numbers();
        let error = order("SORT k BY w_*", "a", false, Some(&[Some("x")]));
        assert_eq!(error, not_numbers.message());
    }

    #[test]
    fn the_result_has_what_every_get_finds() {
        let sort =
            Sort::parse(&request("SORT k GET a_* GET # GET x GET b_*"), true, false).unwrap();
        assert_eq!(sort.looks_up().count(), 2);
        let some = |text: &str| Some(text.as_bytes().to_vec());
        let elements = vec![b"1".to_vec(), b"2".to_vec()];
        let found = vec![vec![some("a1"), None], vec![some("b1"), some("b2")]];
        let result = sort.result(elements, found);
        let expected = [
            [some("a1"), some("1"), None, some("b1")],
            [None, some("2"), None, some("b2")],
        ];
        assert_eq!(result, expected.concat());
    }

    #[test]
    fn all_shards_take_from_the_same_room() {
        let room = Room::new(10);
        let of_another_shard = room.clone();
        assert_eq!(of_another_shard.take(6), Ok(()));
        assert_eq!(room.take(5), Err(TooMuch));
        assert_eq!(room.take(4), Ok(()));
        assert_eq!(of_another_shard.take(1), Err(TooMuch));
    }

    /// One element that is in a list a hundred times, and leads to a thousand bytes each time.
    #[test]
    fn what_the_patterns_find_has_a_limit() {
        let (mut store, now) = (ironcache_store::ShardStore::new(1), UnixMillis(0));
        for (key, value) in [
            ("l", NewValueOwned::list(vec![b"1".to_vec(); 100])),
            (
                "h_1",
                NewValueOwned::hash(vec![(b"f".to_vec(), vec![b'v'; 1000])]),
            ),
            ("big_1", NewValueOwned::bytes(vec![b'v'; 1000])),
        ] {
            store.rmw(0, key.as_bytes(), now, |_| RmwStep {
                action: RmwAction::Replace(value),
                expire: ExpireWrite::Clear,
                reply: (),
            });
        }

        // For each of a hundred: the room for a thing, the element, what is around it in the name of the key, and the
        // value that is found.
        let hundred = |around: usize, value: usize| 100 * (PER_THING + 1 + around + value);
        for (command, needs) in [
            ("SORT l GET big_*", hundred(4, 1000)),
            ("SORT l GET h_*->f", hundred(2, 1000)),
            ("SORT l GET none_*", hundred(5, 0)),
            ("SORT l BY big_* ALPHA", hundred(4, 1000)),
            ("SORT l BY big_* ALPHA GET #", hundred(4, 1000)),
            ("SORT l GET # GET #", 2 * hundred(0, 0)),
            ("SORT l GET big_* GET x", hundred(4, 1000) + hundred(0, 0)),
            ("SORT l LIMIT 5 10 GET big_*", hundred(4, 1000) / 10),
            // This is no more than what there is anyway.
            ("SORT l", 0),
            ("SORT l BY x STORE d", 0),
        ] {
            let mut sort = Sort::parse(&request(command), true, false).unwrap();
            sort.most_found = needs;
            assert!(sort_here(&mut store, 0, now, &sort).is_ok(), "{command}");
            if needs > 0 {
                sort.most_found -= 1;
                let refused = sort_here(&mut store, 0, now, &sort).unwrap_err();
                assert_eq!(refused, TooMuch.into(), "{command}");
            }
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The union, the intersection and the difference of sorted sets: `ZUNION`, `ZINTER` and `ZDIFF`, what
//! stores their results, and `ZINTERCARD`.
//!
//! An intersection goes through the smallest source, and a difference through the first one. They look its
//! members up in the others, so it makes no difference how large those are. All sources are borrowed at
//! the same time ([`Store::read_all`]), and the names stay where they are until the result is put
//! together. So nothing is copied that does not get into it.
//!
//! A set can be a source, too. Its members all have the score 1.
//!
//! When the sources are on several shards, the one that has the client puts the result together, with the
//! same code. The others send it what matters of their sources ([`Elsewhere`], COORDINATOR.md #107).
//!
//! ## The scores
//!
//! They are those of Redis, to the last bit. For that they have to be put together in the same order, as
//! `(a + b) + c` is not always `a + (b + c)`: the smallest source comes first, and the first one of
//! several that have the same size.
//!
//! Infinity times 0 is not a number, and neither is infinity minus infinity. No member can have such a
//! score. Where Redis makes a 0 of it, the code here says so.

use crate::cmd_set::{is_quicker_together, parse_limit};
use crate::cmd_util::{ascii_upper, parse_i64, parse_score};
use crate::cmd_zset::store_zset;
use crate::names::{Names, Scored};
use crate::parts::{Members, Most, Part};
use bytes::Bytes;
use ironcache_protocol::{ErrorReply, Request, Value};
use ironcache_storage::{SetValue, Store, UnixMillis, ValueRef, ZSetValue};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// What a command does with its sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggOp {
    /// ZUNION and ZUNIONSTORE: the members of all sources.
    Union,
    /// ZINTER, ZINTERSTORE and ZINTERCARD: the members that every source has.
    Inter,
    /// ZDIFF and ZDIFFSTORE: the members of the first source that no other one has, with their scores
    /// there.
    Diff,
}

impl AggOp {
    /// The command that stores the result. Its event has the same name.
    #[must_use]
    pub fn store_command(self) -> &'static str {
        match self {
            AggOp::Union => "zunionstore",
            AggOp::Inter => "zinterstore",
            AggOp::Diff => "zdiffstore",
        }
    }
}

/// How the scores that a member has in several sources become one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Aggregate {
    Sum,
    Min,
    Max,
}

impl Aggregate {
    /// Add the score of one more source to what those before it have given.
    fn add(self, all: f64, score: f64) -> f64 {
        match self {
            Aggregate::Sum => or_zero(all + score),
            // A score that is not a number is neither below nor above another one.
            Aggregate::Min if score < all => score,
            Aggregate::Max if score > all => score,
            Aggregate::Min | Aggregate::Max => all,
        }
    }
}

/// This score, or 0 if it is not a number.
fn or_zero(score: f64) -> f64 {
    if score.is_nan() { 0.0 } else { score }
}

/// A member with its score.
type Member<'a> = (Cow<'a, [u8]>, f64);

/// What a command puts its result together from.
pub enum Source<'a> {
    /// There is nothing at the key.
    Nothing,
    SortedSet(&'a dyn ZSetValue),
    Set(&'a dyn SetValue),
    Elsewhere(&'a Elsewhere),
}

/// What another shard has told about a source.
#[derive(Debug)]
pub struct Elsewhere {
    /// How many members it has.
    pub count: usize,
    pub known: Known,
}

/// What is known about the members of a source on another shard.
#[derive(Debug)]
pub enum Known {
    /// All of them.
    All(Scored),
    /// For an intersection: the scores that the members of its smallest source have in this one, in the
    /// order of those members. `None`: it is not there.
    Scores(Vec<Option<f64>>),
}

/// A source of which all members have been sent.
impl From<Part<Scored>> for Elsewhere {
    fn from(part: Part<Scored>) -> Self {
        Elsewhere {
            count: part.count,
            known: Known::All(part.members.unwrap_or_default()),
        }
    }
}

impl<'a> Source<'a> {
    fn new(value: Option<ValueRef<'a>>) -> Result<Self, ErrorReply> {
        let Some(value) = value else {
            return Ok(Source::Nothing);
        };
        let sorted_set = value.as_zset().map(Source::SortedSet);
        let source = sorted_set.or_else(|| value.as_set().map(Source::Set));
        source.ok_or_else(ErrorReply::wrong_type)
    }

    /// How many members it has.
    fn len(&self) -> usize {
        match self {
            Source::Nothing => 0,
            Source::SortedSet(set) => set.len(),
            Source::Set(set) => set.len(),
            Source::Elsewhere(source) => source.count,
        }
    }

    /// The members, in no particular order.
    fn members(&self) -> impl Iterator<Item = Member<'a>> {
        (0..).map_while(|place| self.member_at(place))
    }

    fn member_at(&self, place: usize) -> Option<Member<'a>> {
        let (name, score) = match self {
            Source::Nothing => return None,
            Source::SortedSet(set) => set.member_at(place)?,
            Source::Set(set) => return Some((set.member_at(place)?, 1.0)),
            Source::Elsewhere(source) => match &source.known {
                Known::All(members) => members.get(place)?,
                Known::Scores(_) => return None,
            },
        };
        Some((Cow::Borrowed(name), score))
    }

    /// The score of a member of the source that the command goes through. `place` is its place there.
    fn score(&self, place: usize, name: &[u8]) -> Option<f64> {
        match self {
            Source::Nothing => None,
            Source::SortedSet(set) => set.score(name),
            Source::Set(set) => set.contains(name).then_some(1.0),
            Source::Elsewhere(source) => match &source.known {
                Known::Scores(scores) => *scores.get(place)?,
                // This is the source that the command goes through. The client has named it more than once.
                Known::All(members) => {
                    let (same, score) = members.get(place)?;
                    debug_assert_eq!(same, name);
                    Some(score)
                }
            },
        }
    }
}

/// How a command puts its result together.
#[derive(Debug, Clone)]
pub struct Aggregation {
    op: AggOp,
    /// One for each source.
    weights: Vec<f64>,
    aggregate: Aggregate,
    /// Whether the client wants to have the scores too.
    pub with_scores: bool,
}

impl Aggregation {
    /// Parse `[WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`, which come behind the keys. A
    /// difference takes no WEIGHTS and no AGGREGATE, and what stores its result no WITHSCORES.
    pub fn parse(
        op: AggOp,
        sources: usize,
        mut options: &[Bytes],
        stores: bool,
    ) -> Result<Self, ErrorReply> {
        let mut parsed = Aggregation {
            op,
            weights: vec![1.0; sources],
            aggregate: Aggregate::Sum,
            with_scores: false,
        };
        while let [option, rest @ ..] = options {
            options = match ascii_upper(option).as_slice() {
                b"WEIGHTS" if op != AggOp::Diff => {
                    let (weights, rest) = rest
                        .split_at_checked(sources)
                        .ok_or_else(ErrorReply::syntax_error)?;
                    for (weight, arg) in parsed.weights.iter_mut().zip(weights) {
                        *weight = parse_score(arg).ok_or_else(ErrorReply::weight_not_a_float)?;
                    }
                    rest
                }
                b"AGGREGATE" if op != AggOp::Diff => {
                    let (function, rest) =
                        rest.split_first().ok_or_else(ErrorReply::syntax_error)?;
                    parsed.aggregate = match ascii_upper(function).as_slice() {
                        b"SUM" => Aggregate::Sum,
                        b"MIN" => Aggregate::Min,
                        b"MAX" => Aggregate::Max,
                        _ => return Err(ErrorReply::syntax_error()),
                    };
                    rest
                }
                b"WITHSCORES" if !stores => {
                    parsed.with_scores = true;
                    rest
                }
                _ => return Err(ErrorReply::syntax_error()),
            };
        }
        Ok(parsed)
    }

    /// The result, in the order of a sorted set.
    #[must_use]
    pub fn combine(&self, sources: &[Source<'_>]) -> Scored {
        let mut members: Vec<Member<'_>> = match self.op {
            AggOp::Union => self.all(sources).into_iter().collect(),
            AggOp::Inter => self.common(sources).collect(),
            AggOp::Diff => only_in_first(sources),
        };
        // -0 and 0 are the same score. (-0 + 0 is 0.)
        members.sort_unstable_by(|(name, score), (other, others)| {
            (score + 0.0)
                .total_cmp(&(others + 0.0))
                .then_with(|| name.cmp(other))
        });
        members.into_iter().collect()
    }

    /// The members that at least one source has.
    fn all<'a>(&self, sources: &[Source<'a>]) -> HashMap<Cow<'a, [u8]>, f64> {
        let sources = self.smallest_first(sources);
        let largest = sources.last().map_or(0, |(source, _)| source.len());
        let mut all = HashMap::with_capacity(largest);
        for (source, weight) in sources {
            for (name, score) in source.members() {
                let score = or_zero(score * weight);
                all.entry(name)
                    .and_modify(|all| *all = self.aggregate.add(*all, score))
                    .or_insert(score);
            }
        }
        all
    }

    /// The members that every source has.
    fn common<'a>(&self, sources: &[Source<'a>]) -> impl Iterator<Item = Member<'a>> {
        let sources = self.smallest_first(sources);
        let first = sources.first().map(|&(source, _)| source);
        let members = first.into_iter().flat_map(Source::members).enumerate();
        members.filter_map(move |(place, (name, score))| {
            let mut all = or_zero(score * sources[0].1);
            for (source, weight) in &sources[1..] {
                // This can be something that is not a number. Redis only looks at the sum.
                all = self
                    .aggregate
                    .add(all, source.score(place, &name)? * weight);
            }
            Some((name, all))
        })
    }

    /// The sources with their weights.
    fn smallest_first<'s, 'a>(&self, sources: &'s [Source<'a>]) -> Vec<(&'s Source<'a>, f64)> {
        let mut sources: Vec<_> = sources.iter().zip(self.weights.iter().copied()).collect();
        sources.sort_by_key(|(source, _)| source.len());
        sources
    }
}

/// The members of the first source that no other one has.
fn only_in_first<'a>(sources: &[Source<'a>]) -> Vec<Member<'a>> {
    let Some((first, others)) = sources.split_first() else {
        return Vec::new();
    };
    let mut others: Vec<&Source<'_>> = others.iter().filter(|other| other.len() > 0).collect();
    // The largest one is the most likely to have a member.
    others.sort_by_key(|other| std::cmp::Reverse(other.len()));
    if is_quicker_together(first.len(), others.iter().map(|other| other.len())) {
        let others = others.iter().flat_map(|other| other.members());
        let others: HashSet<Cow<'_, [u8]>> = others.map(|(name, _)| name).collect();
        let members = first.members();
        return members.filter(|(name, _)| !others.contains(name)).collect();
    }
    let members = first.members().enumerate();
    let left = members.filter(|(place, (name, _))| {
        let mut others = others.iter();
        others.all(|other| other.score(*place, name).is_none())
    });
    left.map(|(_, member)| member).collect()
}

/// The reply to ZINTERCARD: how many members every source has, up to `limit`.
fn count_common(sources: &[Source<'_>], limit: usize) -> Value {
    let any_scores = Aggregation {
        op: AggOp::Inter,
        weights: vec![1.0; sources.len()],
        aggregate: Aggregate::Sum,
        with_scores: false,
    };
    Value::Integer(any_scores.common(sources).take(limit).count() as i64)
}

/// The keys that follow a `numkeys`, which is argument number `at` of `req`, and what comes after them.
pub fn split_keys(req: &Request, at: usize) -> Result<(&[Bytes], &[Bytes]), ErrorReply> {
    let name = || String::from_utf8_lossy(req.command()).to_lowercase();
    // At least one key.
    if req.args.len() < at + 2 {
        return Err(ErrorReply::wrong_arity(&name()));
    }
    let numkeys = parse_i64(&req.args[at]).ok_or_else(ErrorReply::not_an_integer)?;
    if numkeys < 1 {
        return Err(ErrorReply::no_input_keys(&name()));
    }
    usize::try_from(numkeys)
        .ok()
        .and_then(|numkeys| req.args[at + 1..].split_at_checked(numkeys))
        .ok_or_else(ErrorReply::syntax_error)
}

/// The sources at `keys`. Anything but a set or a sorted set is an error, also if the result does not
/// depend on it.
fn read_sources<'a, S: Store>(
    store: &'a mut S,
    db: u32,
    now: UnixMillis,
    keys: &[Bytes],
) -> Result<Vec<Source<'a>>, ErrorReply> {
    let values = store.read_all(db, keys, now).into_iter();
    values.map(Source::new).collect()
}

/// The members of a sorted set, or of a set.
impl Members for Scored {
    fn names(&self) -> &Names {
        self.names()
    }

    fn retain(&mut self, mut stays: impl FnMut(&[u8]) -> bool) {
        let left: Scored = self.iter().filter(|(name, _)| stays(name)).collect();
        if left.len() < self.len() {
            *self = left;
        }
    }

    fn read<S: Store>(
        store: &mut S,
        db: u32,
        now: UnixMillis,
        key: &[u8],
        most: Most,
    ) -> Result<Part<Self>, ErrorReply> {
        let source = Source::new(store.read(db, key, now))?;
        let count = source.len();
        let mut members = None;
        if count <= most.members {
            let mut bytes = 0;
            let some = source.members().take_while(|(name, _)| {
                bytes += name.len();
                bytes <= most.bytes
            });
            let some: Scored = some.collect();
            members = (some.len() == count).then_some(some);
        }
        Ok(Part { count, members })
    }

    fn which_are_in<S: Store>(
        store: &mut S,
        db: u32,
        now: UnixMillis,
        key: &[u8],
        names: &Names,
    ) -> Result<Vec<bool>, ErrorReply> {
        let scores = scores_of(store, db, now, key, names)?;
        Ok(scores.iter().map(Option::is_some).collect())
    }
}

/// The scores that `names` have in the source at `key`. `None`: it is not there.
pub fn scores_of<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    key: &[u8],
    names: &Names,
) -> Result<Vec<Option<f64>>, ErrorReply> {
    let source = Source::new(store.read(db, key, now))?;
    let names = names.iter().enumerate();
    Ok(names
        .map(|(place, name)| source.score(place, name))
        .collect())
}

/// ZUNION, ZINTER or ZDIFF: `numkeys key [key ...]` and the options of [`Aggregation::parse`].
fn combine_and_reply<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    req: &Request,
    op: AggOp,
) -> Value {
    let reply = split_keys(req, 1).and_then(|(keys, options)| {
        // As in Redis, a key with something else counts more than an option that makes no sense.
        let sources = read_sources(store, db, now, keys)?;
        let how = Aggregation::parse(op, keys.len(), options, false)?;
        Ok(how.combine(&sources).into_reply(how.with_scores))
    });
    reply.unwrap_or_else(Value::error)
}

/// The same with a destination in front of `numkeys`, where the result is stored.
fn combine_and_store<S: Store>(
    store: &mut S,
    db: u32,
    now: UnixMillis,
    req: &Request,
    op: AggOp,
) -> Value {
    let result = split_keys(req, 2).and_then(|(keys, options)| {
        let sources = read_sources(store, db, now, keys)?;
        let how = Aggregation::parse(op, keys.len(), options, true)?;
        Ok(how.combine(&sources))
    });
    match result {
        Ok(result) => store_zset(store, db, now, &req.args[1], op.store_command(), &result),
        Err(error) => Value::error(error),
    }
}

/// `ZUNION numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`.
pub fn cmd_zunion<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    combine_and_reply(store, db, now, req, AggOp::Union)
}

/// `ZINTER numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`.
pub fn cmd_zinter<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    combine_and_reply(store, db, now, req, AggOp::Inter)
}

/// `ZDIFF numkeys key [key ...] [WITHSCORES]`.
pub fn cmd_zdiff<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    combine_and_reply(store, db, now, req, AggOp::Diff)
}

/// `ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]`: how many
/// members the result has. Without any, there is nothing at the destination afterwards.
pub fn cmd_zunionstore<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    combine_and_store(store, db, now, req, AggOp::Union)
}

/// `ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]`.
pub fn cmd_zinterstore<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    combine_and_store(store, db, now, req, AggOp::Inter)
}

/// `ZDIFFSTORE destination numkeys key [key ...]`.
pub fn cmd_zdiffstore<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    combine_and_store(store, db, now, req, AggOp::Diff)
}

/// `ZINTERCARD numkeys key [key ...] [LIMIT limit]`.
pub fn cmd_zintercard<S: Store>(store: &mut S, db: u32, now: UnixMillis, req: &Request) -> Value {
    let count = split_keys(req, 1).and_then(|(keys, options)| {
        let sources = read_sources(store, db, now, keys)?;
        Ok(count_common(&sources, parse_limit(options)?))
    });
    count.unwrap_or_else(Value::error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd_set::cmd_sadd;
    use crate::cmd_string::cmd_set;
    use crate::cmd_util::random_numbers;
    use crate::cmd_zset::{cmd_zadd, cmd_zrange};
    use crate::parts::Members as _;
    use std::collections::BTreeSet;

    type TestStore = ironcache_store::ShardStore;

    const NOW: UnixMillis = UnixMillis(0);

    fn run(store: &mut TestStore, command: &str) -> Value {
        let words = command.split(' ').map(|word| Bytes::from(word.to_owned()));
        let request = Request {
            args: words.collect(),
        };
        let run: fn(&mut TestStore, u32, UnixMillis, &Request) -> Value = match &request.args[0][..]
        {
            b"SET" => cmd_set,
            b"SADD" => cmd_sadd,
            b"ZADD" => cmd_zadd,
            b"ZRANGE" => cmd_zrange,
            b"ZUNION" => cmd_zunion,
            b"ZINTER" => cmd_zinter,
            b"ZDIFF" => cmd_zdiff,
            b"ZUNIONSTORE" => cmd_zunionstore,
            b"ZINTERSTORE" => cmd_zinterstore,
            b"ZDIFFSTORE" => cmd_zdiffstore,
            b"ZINTERCARD" => cmd_zintercard,
            _ => panic!("{command}"),
        };
        run(store, 0, NOW, &request)
    }

    /// A reply as text: `name name`, and with the scores `name:score name:score`.
    fn shown(reply: &Value) -> String {
        let all = |parts: Vec<String>| parts.join(" ");
        match reply {
            Value::Pairs(pairs) => all(pairs
                .iter()
                .map(|(name, score)| format!("{}:{}", shown(name), shown(score)))
                .collect()),
            Value::Array(Some(names)) => all(names.iter().map(shown).collect()),
            Value::BulkString(Some(name)) => String::from_utf8_lossy(name).into_owned(),
            Value::Double(score) => score.to_string(),
            Value::Integer(number) => number.to_string(),
            Value::Error(error) => error.line(),
            other => panic!("{other:?}"),
        }
    }

    /// A store with these keys.
    fn with_some() -> TestStore {
        let mut store = TestStore::new(1);
        for command in [
            "ZADD a 1 x 2 y 3 z",
            "ZADD b 10 y 20 z 30 w",
            "SADD set x v",
            "ZADD five 5 m",
            "ZADD inf inf m 1 x",
            "ZADD minus -inf m 7 y 8 z",
            "ZADD zeros -0 d 0 a 1 b",
            "ZADD more -0 c -inf f -1 b",
            "SET text t",
        ] {
            assert!(!matches!(run(&mut store, command), Value::Error(_)));
        }
        store
    }

    #[test]
    fn the_scores_go_by_the_options() {
        let mut store = with_some();
        for (command, reply) in [
            ("ZUNION 2 a b", "x y z w"),
            ("ZUNION 2 a b WITHSCORES", "x:1 y:12 z:23 w:30"),
            ("ZUNION 2 a b WEIGHTS 2 3 WITHSCORES", "x:2 y:34 z:66 w:90"),
            (
                "ZUNION 2 a b AGGREGATE SUM WITHSCORES",
                "x:1 y:12 z:23 w:30",
            ),
            ("ZUNION 2 a b AGGREGATE MIN WITHSCORES", "x:1 y:2 z:3 w:30"),
            (
                "ZUNION 2 a b AGGREGATE MAX WITHSCORES",
                "x:1 y:10 z:20 w:30",
            ),
            (
                "ZUNION 2 a b withscores aggregate max weights 9 -1",
                "w:-30 x:9 y:18 z:27",
            ),
            ("ZUNION 2 a a WITHSCORES", "x:2 y:4 z:6"),
            ("ZUNION 3 none a none WITHSCORES", "x:1 y:2 z:3"),
            ("ZUNION 1 none WITHSCORES", ""),
            ("ZINTER 2 a b", "y z"),
            ("ZINTER 2 a b WITHSCORES", "y:12 z:23"),
            ("ZINTER 2 b a WEIGHTS 1 -1 WITHSCORES", "y:8 z:17"),
            ("ZINTER 2 a b AGGREGATE MIN WITHSCORES", "y:2 z:3"),
            ("ZINTER 1 a WEIGHTS 2 WITHSCORES", "x:2 y:4 z:6"),
            ("ZINTER 2 a none", ""),
            ("ZDIFF 2 a b", "x"),
            ("ZDIFF 2 a b WITHSCORES", "x:1"),
            ("ZDIFF 1 a WITHSCORES", "x:1 y:2 z:3"),
            ("ZDIFF 3 a none b", "x"),
            ("ZDIFF 2 a a", ""),
            ("ZDIFF 2 none a", ""),
            // The members of a set count as 1.
            ("ZUNION 2 a set WITHSCORES", "v:1 x:2 y:2 z:3"),
            ("ZINTER 2 a set WEIGHTS 1 5 WITHSCORES", "x:6"),
            ("ZDIFF 2 set a WITHSCORES", "v:1"),
            // Infinity minus infinity, and infinity times 0, are 0 in a union.
            ("ZUNION 2 five inf WITHSCORES", "x:1 m:inf"),
            ("ZUNION 2 inf minus WITHSCORES", "m:0 x:1 y:7 z:8"),
            ("ZUNION 2 five inf WEIGHTS 1 0 WITHSCORES", "x:0 m:5"),
            // In an intersection, only the first product is. The sum becomes 0 as a whole, and MIN and MAX
            // leave out what is not a number.
            ("ZINTER 1 inf WEIGHTS 0 WITHSCORES", "m:0 x:0"),
            ("ZINTER 2 five inf WEIGHTS 1 0 WITHSCORES", "m:0"),
            (
                "ZINTER 2 inf five WEIGHTS 0 1 AGGREGATE MIN WITHSCORES",
                "m:5",
            ),
            (
                "ZINTER 2 five inf WEIGHTS 1 0 AGGREGATE MAX WITHSCORES",
                "m:5",
            ),
            // 0 and -0 are the same score, so the names say who is first.
            ("ZUNION 2 zeros more", "f a b c d"),
            ("ZDIFF 2 zeros more", "a d"),
            ("ZINTERCARD 2 a b", "2"),
            ("ZINTERCARD 2 a b LIMIT 1", "1"),
            ("ZINTERCARD 2 a b LIMIT 0", "2"),
            ("ZINTERCARD 2 a none", "0"),
            ("ZINTERCARD 2 set a limit 5", "1"),
        ] {
            assert_eq!(shown(&run(&mut store, command)), reply, "{command}");
        }
    }

    #[test]
    fn a_result_takes_the_place_of_what_was_there() {
        let mut store = with_some();
        for (command, count, stored) in [
            (
                "ZUNIONSTORE to 2 a b WEIGHTS 1 2",
                "4",
                "x:1 y:22 z:43 w:60",
            ),
            ("ZINTERSTORE to 2 a b", "2", "y:12 z:23"),
            ("ZDIFFSTORE to 2 a b", "1", "x:1"),
            ("ZDIFFSTORE to 2 a a", "0", ""),
            // The destination can be a source, and it can be anything.
            ("ZUNIONSTORE text 1 set", "2", "v:1 x:1"),
            ("ZUNIONSTORE a 2 a b", "4", "x:1 y:12 z:23 w:30"),
            ("ZINTERSTORE a 2 a none", "0", ""),
        ] {
            assert_eq!(shown(&run(&mut store, command)), count, "{command}");
            let to = command.split(' ').nth(1).unwrap();
            let found = run(&mut store, &format!("ZRANGE {to} 0 -1 WITHSCORES"));
            assert_eq!(shown(&found), stored, "{command}");
            assert_eq!(store.contains(0, to.as_bytes(), NOW), count != "0");
        }
    }

    #[test]
    fn what_makes_no_sense_is_an_error() {
        const SYNTAX: &str = "-ERR syntax error";
        const NO_WEIGHT: &str = "-ERR weight value is not a float";
        const WRONG_TYPE: &str =
            "-WRONGTYPE Operation against a key holding the wrong kind of value";
        let mut store = with_some();
        for (command, error) in [
            (
                "ZUNION 1",
                "-ERR wrong number of arguments for 'zunion' command",
            ),
            ("ZUNION x a", "-ERR value is not an integer or out of range"),
            (
                "ZUNION 0 a",
                "-ERR at least 1 input key is needed for 'zunion' command",
            ),
            (
                "ZUNIONSTORE to -1 a",
                "-ERR at least 1 input key is needed for 'zunionstore' command",
            ),
            ("ZUNION 3 a b", SYNTAX),
            ("ZUNION 1 a b", SYNTAX),
            ("ZUNION 2 a b WEIGHTS 1", SYNTAX),
            ("ZUNION 1 a WEIGHTS 1 2", SYNTAX),
            ("ZUNION 1 a WEIGHTS x", NO_WEIGHT),
            ("ZINTER 2 a b WEIGHTS 1 nan", NO_WEIGHT),
            ("ZUNION 1 a WEIGHTS 1e400", NO_WEIGHT),
            ("ZUNION 1 a AGGREGATE", SYNTAX),
            ("ZUNION 1 a AGGREGATE AVG", SYNTAX),
            ("ZUNION 1 a LIMIT 1", SYNTAX),
            ("ZDIFF 1 a WEIGHTS 1", SYNTAX),
            ("ZDIFF 1 a AGGREGATE SUM", SYNTAX),
            ("ZUNIONSTORE a 1 a WITHSCORES", SYNTAX),
            ("ZINTERSTORE a 1 a WITHSCORES", SYNTAX),
            ("ZDIFFSTORE a 1 a WITHSCORES", SYNTAX),
            ("ZINTERCARD 1 a WITHSCORES", SYNTAX),
            ("ZINTERCARD 1 a LIMIT", SYNTAX),
            ("ZINTERCARD 1 a LIMIT -1", "-ERR LIMIT can't be negative"),
            ("ZINTERCARD 1 a LIMIT x", "-ERR LIMIT can't be negative"),
            // Every key has to be right, also if the result is known without it. That comes before the
            // options.
            ("ZUNION 2 a text", WRONG_TYPE),
            ("ZINTER 2 none text", WRONG_TYPE),
            ("ZDIFF 2 none text", WRONG_TYPE),
            ("ZDIFFSTORE a 2 text a", WRONG_TYPE),
            ("ZUNION 2 a text WEIGHTS x", WRONG_TYPE),
            ("ZINTERCARD 2 text a LIMIT -1", WRONG_TYPE),
        ] {
            assert_eq!(shown(&run(&mut store, command)), error, "{command}");
        }
        let all = shown(&run(&mut store, "ZRANGE a 0 -1"));
        assert_eq!(all, "x y z", "nobody has written to it");
    }

    /// The members of a source with their scores.
    type Members = Vec<(Vec<u8>, f64)>;

    fn members(store: &mut TestStore, command: &str) -> Members {
        let bytes = |name: &Value| match name {
            Value::BulkString(Some(name)) => name.to_vec(),
            other => panic!("{other:?}"),
        };
        match run(store, command) {
            Value::Pairs(pairs) => pairs
                .iter()
                .map(|(name, its_score)| match its_score {
                    Value::Double(its_score) => (bytes(name), *its_score),
                    other => panic!("{other:?}"),
                })
                .collect(),
            other => panic!("{command}: {other:?}"),
        }
    }

    /// What Redis does, for one name after the other and without a short cut. `aggregate` is `SUM`, `MIN`
    /// or `MAX`.
    fn by_hand(op: AggOp, aggregate: &str, sources: &[(&Members, f64)]) -> Members {
        let mut sources = sources.to_vec();
        if op != AggOp::Diff {
            sources.sort_by_key(|(members, _)| members.len());
        }
        let names: BTreeSet<&Vec<u8>> = sources
            .iter()
            .flat_map(|(members, _)| members.iter().map(|(name, _)| name))
            .collect();
        let mut result = Members::new();
        for name in names {
            let products = sources.iter().map(|(members, weight)| {
                let known = members.iter().find(|(other, _)| other == name);
                known.map(|(_, score)| score * weight)
            });
            let products: Vec<Option<f64>> = products.collect();
            let is_in_result = match op {
                AggOp::Union => true,
                AggOp::Inter => products.iter().all(Option::is_some),
                AggOp::Diff => products
                    .iter()
                    .map(Option::is_some)
                    .eq((0..).map(|n| n == 0).take(products.len())),
            };
            if !is_in_result {
                continue;
            }
            let mut all: Option<f64> = None;
            for mut score in products.into_iter().flatten() {
                if score.is_nan() && (all.is_none() || op == AggOp::Union) {
                    score = 0.0;
                }
                all = Some(match (all, aggregate) {
                    (None, _) => score,
                    (Some(all), "SUM") if (all + score).is_nan() => 0.0,
                    (Some(all), "SUM") => all + score,
                    (Some(all), "MIN") => {
                        if score < all {
                            score
                        } else {
                            all
                        }
                    }
                    (Some(all), _) => {
                        if score > all {
                            score
                        } else {
                            all
                        }
                    }
                });
            }
            result.push((name.clone(), all.unwrap()));
        }
        // They are in the order of their names already.
        result.sort_by(|(_, one), (_, other)| one.partial_cmp(other).unwrap());
        result
    }

    /// The same members, and the same scores to the last bit.
    fn is_same(one: &Members, other: &Members) -> bool {
        let bits = |members: &Members| -> Vec<(Vec<u8>, u64)> {
            let bits = |(name, score): &(Vec<u8>, f64)| (name.clone(), score.to_bits());
            members.iter().map(bits).collect()
        };
        bits(one) == bits(other)
    }

    /// How many keys the made-up stores have.
    const KEYS: usize = 5;

    /// A random number below another one.
    type Below<'a> = &'a mut dyn FnMut(usize) -> usize;

    /// A store with sorted sets and sets of all sizes at `k0`, `k1`, and so on. Some are not there. If it
    /// `is_uneven`, the first one is larger than all the others.
    fn made_up_store(below: Below<'_>, is_uneven: bool) -> TestStore {
        const SCORES: [&str; 8] = ["0", "-0", "inf", "-inf", "1", "0.1", "0.7", "-3.3"];
        let mut store = TestStore::new(1);
        let names = [6, 50, 400][below(3)];
        // Sets of numbers are something else than sets of names.
        let is_named = below(2) == 0;
        for key in 0..KEYS {
            let most = match key {
                0 if is_uneven => 2 * names,
                _ if is_uneven => 5,
                _ => [1, 5, names, 2 * names][below(4)],
            };
            let is_set = below(3) == 0;
            let mut words = vec![if is_set { "SADD" } else { "ZADD" }.to_owned()];
            words.push(format!("k{key}"));
            for _ in 0..below(most) {
                if !is_set {
                    words.push(SCORES[below(8)].to_owned());
                }
                let name = below(names);
                words.push(if is_named && name % 9 == 0 {
                    format!("m{name}")
                } else {
                    name.to_string()
                });
            }
            if words.len() > 2 {
                run(&mut store, &words.join(" "));
            }
        }
        store
    }

    /// Made-up options of a command: the weights, the function, and the words for both.
    fn made_up_options(
        below: Below<'_>,
        op: AggOp,
        sources: usize,
    ) -> (Vec<f64>, &'static str, Vec<&'static str>) {
        const WEIGHTS: [&str; 7] = ["0", "1", "-1", "0.1", "3", "inf", "-inf"];
        let (mut weights, mut aggregate) = (vec![1.0; sources], "SUM");
        let mut words = Vec::new();
        if op != AggOp::Diff && below(3) > 0 {
            words.push("WEIGHTS");
            for weight in &mut weights {
                let word = WEIGHTS[below(7)];
                *weight = word.parse().unwrap();
                words.push(word);
            }
        }
        if op != AggOp::Diff && below(4) > 0 {
            aggregate = ["SUM", "MIN", "MAX"][below(3)];
            words.extend(["AGGREGATE", aggregate]);
        }
        (weights, aggregate, words)
    }

    /// What there is to know about these sources to work out the result if each of them is on another shard.
    /// `first` is the place of the smallest one.
    fn elsewhere(
        store: &mut TestStore,
        below: Below<'_>,
        op: AggOp,
        keys: &[String],
        first: usize,
    ) -> Vec<Elsewhere> {
        let whole = |store: &mut TestStore, key: &str| {
            Scored::read(store, 0, NOW, key.as_bytes(), Most::ALL).unwrap()
        };
        if op == AggOp::Union {
            let all = keys.iter().map(|key| whole(store, key).into());
            return all.collect();
        }
        let smallest = whole(store, &keys[first]).members.unwrap();
        let parts = keys.iter().map(|key| {
            let part = whole(store, key);
            if *key == keys[first] {
                return part.into();
            }
            let scores = if below(2) == 0 {
                part.members.unwrap().scores_of(smallest.names())
            } else {
                scores_of(store, 0, NOW, key.as_bytes(), smallest.names()).unwrap()
            };
            Elsewhere {
                count: part.count,
                known: Known::Scores(scores),
            }
        });
        parts.collect()
    }

    /// The members of the first source that are left when each of the other ones was asked which of them it
    /// has.
    fn left_of_first(store: &mut TestStore, keys: &[String]) -> Elsewhere {
        let first = Scored::read(store, 0, NOW, keys[0].as_bytes(), Most::ALL);
        let mut left = first.unwrap().members.unwrap();
        for key in &keys[1..] {
            let which = Scored::which_are_in(store, 0, NOW, key.as_bytes(), left.names());
            let mut which = which.unwrap().into_iter();
            left.retain(|_| !which.next().unwrap());
            assert_eq!(which.next(), None);
        }
        Elsewhere {
            count: left.len(),
            known: Known::All(left),
        }
    }

    /// The commands, and the parts of them for several shards, have to find what is found by hand.
    #[test]
    fn combined_sets_are_those_of_redis() {
        const OPS: [(AggOp, &str); 3] = [
            (AggOp::Union, "ZUNION"),
            (AggOp::Inter, "ZINTER"),
            (AggOp::Diff, "ZDIFF"),
        ];
        let mut random = random_numbers(11);
        let mut below = move |n: usize| (random() % n as u64) as usize;
        let (mut together, mut large) = (0, [0; 3]);
        for round in 0..500 {
            let is_uneven = round % 2 == 0;
            let mut store = made_up_store(&mut below, is_uneven);
            let all: Vec<Members> = (0..KEYS)
                .map(|key| members(&mut store, &format!("ZUNION 1 k{key} WITHSCORES")))
                .collect();
            let mut choice: Vec<usize> = (0..=below(8)).map(|_| below(KEYS)).collect();
            if is_uneven {
                for key in &mut choice {
                    *key = 1 + *key % (KEYS - 1);
                }
                choice[0] = 0;
            }
            let sizes: Vec<usize> = choice.iter().map(|&key| all[key].len()).collect();
            let keys: Vec<String> = choice.iter().map(|key| format!("k{key}")).collect();
            let words = format!("{} {}", keys.len(), keys.join(" "));
            let others = sizes[1..].iter().copied().filter(|size| *size > 0);
            together += u32::from(is_quicker_together(sizes[0], others));

            for (place, (op, command)) in OPS.into_iter().enumerate() {
                let (weights, aggregate, options) = made_up_options(&mut below, op, keys.len());
                let line = [&[&words[..]], &options[..]].concat().join(" ");
                let at = format!("{command} {line}, round {round}");
                let sources = choice.iter().map(|&key| &all[key]).zip(weights);
                let expected = by_hand(op, aggregate, &sources.collect::<Vec<_>>());
                large[place] += u32::from(expected.len() > 3);

                let found = members(&mut store, &format!("{command} {line} WITHSCORES"));
                assert!(is_same(&found, &expected), "{at}: {found:?} {expected:?}");
                let count = run(&mut store, &format!("{command}STORE to {line}"));
                assert_eq!(count, Value::Integer(expected.len() as i64), "{at}");
                let stored = members(&mut store, "ZUNION 1 to WITHSCORES");
                assert!(is_same(&stored, &expected), "{at}: {stored:?} {expected:?}");
                assert_eq!(store.contains(0, b"to", NOW), !expected.is_empty(), "{at}");

                let parts = if op == AggOp::Diff {
                    vec![left_of_first(&mut store, &keys)]
                } else {
                    let first = (0..sizes.len()).min_by_key(|&place| sizes[place]).unwrap();
                    elsewhere(&mut store, &mut below, op, &keys, first)
                };
                let sources: Vec<Source<'_>> = parts.iter().map(Source::Elsewhere).collect();
                let options: Vec<Bytes> = options.into_iter().map(Bytes::from).collect();
                let how = Aggregation::parse(op, keys.len(), &options, true).unwrap();
                let combined = how.combine(&sources);
                let combined = combined.iter().map(|(name, score)| (name.to_vec(), score));
                assert!(is_same(&combined.collect(), &expected), "{at}, in parts");

                for limit in [0, 1, 7, expected.len(), expected.len() + 1] {
                    if op == AggOp::Inter {
                        let most = if limit == 0 { usize::MAX } else { limit };
                        let expected = Value::Integer(expected.len().min(most) as i64);
                        let count = run(&mut store, &format!("ZINTERCARD {words} LIMIT {limit}"));
                        assert_eq!(count, expected, "{at} LIMIT {limit}");
                    }
                }
            }
        }
        // Many results have members, and both ways to work out a difference were taken.
        assert!(large.iter().all(|count| *count > 40), "{large:?}");
        assert!((100..400).contains(&together), "{together}");
    }

    /// Another shard is sent a source as a whole if it is not too large, and otherwise what it asks for.
    #[test]
    fn a_part_has_what_another_shard_needs() {
        let mut store = with_some();
        let sorted = |members: &[(&str, f64)]| Some(members.iter().copied().collect::<Scored>());
        for (key, members, bytes, count, sent) in [
            ("a", 3, 3, 3, sorted(&[("x", 1.0), ("y", 2.0), ("z", 3.0)])),
            ("a", 2, 3, 3, None),
            ("a", 3, 2, 3, None),
            ("none", 0, 0, 0, sorted(&[])),
            ("five", 1, 1, 1, sorted(&[("m", 5.0)])),
        ] {
            let most = Most { members, bytes };
            let part = Scored::read(&mut store, 0, NOW, key.as_bytes(), most);
            let members = sent;
            assert_eq!(part, Ok(Part { count, members }), "{key} {most:?}");
        }
        let part = Scored::read(&mut store, 0, NOW, b"set", Most::FEW).unwrap();
        let mut members: Vec<_> = part.members.iter().flat_map(Scored::iter).collect();
        members.sort_by_key(|(name, _)| *name);
        assert_eq!(
            (part.count, members),
            (2, vec![(&b"v"[..], 1.0), (b"x", 1.0)])
        );
        let part = Scored::read(&mut store, 0, NOW, b"text", Most::NOTHING);
        assert_eq!(part, Err(ErrorReply::wrong_type()));

        let names: Names = [&b"z"[..], b"none", b"x", b""].into_iter().collect();
        for (key, expected) in [
            ("a", [Some(3.0), None, Some(1.0), None]),
            ("set", [None, None, Some(1.0), None]),
            ("none", [None; 4]),
        ] {
            let scores = scores_of(&mut store, 0, NOW, key.as_bytes(), &names);
            assert_eq!(scores, Ok(expected.to_vec()), "{key}");
            let which = Scored::which_are_in(&mut store, 0, NOW, key.as_bytes(), &names);
            let expected = expected.iter().map(Option::is_some);
            assert_eq!(which, Ok(expected.collect()), "{key}");
        }
        let which = Scored::which_are_in(&mut store, 0, NOW, b"text", &names);
        assert_eq!(which, Err(ErrorReply::wrong_type()));
    }
}

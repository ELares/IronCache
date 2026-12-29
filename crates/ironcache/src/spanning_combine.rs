// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that read several keys, combine what they find, and reply the result or store it at one
//! more key (COORDINATOR.md #107): the algebra of sets and of sorted sets, `ZRANGESTORE`, `BITOP`,
//! `PFCOUNT` and `PFMERGE`.
//!
//! The shards that have the sources read them, all at the same time. The result is put together here, and
//! stored by the shard that has the destination. All of that is done with the functions that the commands
//! themselves use when everything is on one shard, so it cannot make a difference where the keys are.
//!
//! The sources are all read before anything is written. If one of them holds the wrong kind of value, the
//! command ends there, and the destination is what it was.
//!
//! What stores a result runs in a session ([`crate::session`]), so the sources and the destination cannot
//! change on the way. What only reads does not: somebody else can change them between one look at a shard
//! and the next.
//!
//! ## What the shards send
//!
//! - A client can name a key any number of times, but it is only read and sent once ([`Keys`]).
//! - Everything in an intersection is in its smallest source, and everything in a difference in the first
//!   one. That one comes here as a whole. Of the others, only the small ones do. The shard of a large one
//!   says how many members it has, and is then asked which ones it has of those that are still in question.
//!
//! So nobody copies a set of millions to find out which of a few members it has, and nothing that is sent
//! takes more memory than the source that it is about.

use crate::serve::ShardStoreImpl;
use crate::shards::{Here, Shards};
use bytes::Bytes;
use ironcache_protocol::ErrorReply;
use ironcache_server::cmd_bitmap::{bitop_compute, parse_bitop, store_bits};
use ironcache_server::cmd_hll::{count_union, merge_objects, read_hll, store_merged};
use ironcache_server::cmd_set::{SetOp, parse_limit, parse_sintercard, reply_parts, store_parts};
use ironcache_server::cmd_string::read_string;
use ironcache_server::cmd_zset::{RangeToStore, store_zset};
use ironcache_server::cmd_zset_combine::{
    AggOp, Aggregation, Elsewhere, Known, Source, scores_of, split_keys,
};
use ironcache_server::names::{Names, Scored};
use ironcache_server::parts::{Members, Most, Part};
use ironcache_server::{Request, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The keys that a command names.
struct Keys {
    /// Each of them once, in the order in which they come up first.
    different: Vec<Bytes>,
    /// For each time that the command names a key, where that is in `different`.
    mentions: Vec<usize>,
}

impl Keys {
    fn of(keys: &[Bytes]) -> Self {
        let mut different = Vec::new();
        let mut places = HashMap::new();
        let mentions = keys.iter().map(|key| {
            *places.entry(key).or_insert_with(|| {
                different.push(key.clone());
                different.len() - 1
            })
        });
        let mentions = mentions.collect();
        Keys {
            different,
            mentions,
        }
    }

    /// `known` is what there is about each of the different keys. This is the same for each mention.
    fn for_each_mention<'a, T>(&self, known: &'a [T]) -> impl Iterator<Item = &'a T> {
        self.mentions.iter().map(|&place| &known[place])
    }
}

pub(crate) async fn combine(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let args = &request.args;
    match cmd_upper {
        b"SINTER" => reply_sets(shards, SetOp::Inter, &args[1..]).await,
        b"SUNION" => reply_sets(shards, SetOp::Union, &args[1..]).await,
        b"SDIFF" => reply_sets(shards, SetOp::Diff, &args[1..]).await,
        b"SINTERCARD" => {
            let (keys, limit) = parse_sintercard(request)?;
            let members: Names = in_all(shards, &Keys::of(keys)).await?;
            Ok(count_up_to(limit, &members))
        }
        b"SINTERSTORE" => store_sets(shards, SetOp::Inter, args).await,
        b"SUNIONSTORE" => store_sets(shards, SetOp::Union, args).await,
        b"SDIFFSTORE" => store_sets(shards, SetOp::Diff, args).await,
        b"ZINTER" => reply_sorted(shards, AggOp::Inter, request).await,
        b"ZUNION" => reply_sorted(shards, AggOp::Union, request).await,
        b"ZDIFF" => reply_sorted(shards, AggOp::Diff, request).await,
        b"ZINTERCARD" => {
            let (keys, options) = split_keys(request, 1)?;
            let members: Scored = in_all(shards, &Keys::of(keys)).await?;
            Ok(count_up_to(parse_limit(options)?, &members))
        }
        b"ZINTERSTORE" => aggregate_and_store(shards, AggOp::Inter, request).await,
        b"ZUNIONSTORE" => aggregate_and_store(shards, AggOp::Union, request).await,
        b"ZDIFFSTORE" => aggregate_and_store(shards, AggOp::Diff, request).await,
        b"ZRANGESTORE" => {
            let range = RangeToStore::parse(request)?;
            let pairs = shards.read(&args[2], move |here, key| {
                range.read(here.store, here.db, here.now, key)
            });
            let pairs = pairs.await??;
            store_sorted(shards, &args[1], "zrangestore", pairs).await
        }
        b"BITOP" => {
            let op = parse_bitop(request)?;
            let keys = Keys::of(&args[3..]);
            let strings = read_sources(shards, &keys.different, |here, key| {
                read_string(here.store, here.db, here.now, key).map(Option::unwrap_or_default)
            });
            let strings = strings.await?;
            let sources = keys.for_each_mention(&strings).map(Vec::as_slice);
            let result = bitop_compute(op.as_slice(), &sources.collect::<Vec<_>>());
            let store = shards.write(&args[2], move |here, key| {
                store_bits(here.store, here.db, here.now, key, result)
            });
            store.await
        }
        b"PFCOUNT" => Ok(count_union(&read_hlls(shards, &args[1..]).await?)),
        b"PFMERGE" => {
            // The destination is a source too.
            let merged = merge_objects(&read_hlls(shards, &args[1..]).await?);
            let store = shards.write(&args[1], move |here, key| {
                store_merged(here.store, here.db, here.now, key, merged)
            });
            store.await
        }
        _ => Err(ErrorReply::syntax_error()),
    }
}

/// Have each of `keys` read by its shard. The first of them that is not what it should be is the error.
async fn read_sources<T: Send + 'static>(
    shards: Shards<'_>,
    keys: &[Bytes],
    read: impl Fn(&mut Here<'_>, &Bytes) -> Result<T, ErrorReply> + Clone + Send + 'static,
) -> Result<Vec<T>, ErrorReply> {
    let keys = keys.iter().map(|key| (key.clone(), ())).collect();
    let sources = shards.read_each(keys, move |here, key, ()| read(here, key));
    sources.await?.into_iter().collect()
}

/// Look at each of the sources at `keys`. `most` says how much of it may be sent, by its place in `keys`.
async fn read_parts<M: Members>(
    shards: Shards<'_>,
    keys: &[Bytes],
    most: impl Fn(usize) -> Most,
) -> Result<Vec<Part<M>>, ErrorReply> {
    let keys = keys.iter().cloned().enumerate();
    let keys = keys.map(|(place, key)| (key, most(place))).collect();
    let parts = shards.read_each(keys, |here, key, most| {
        M::read(here.store, here.db, here.now, key, *most)
    });
    parts.await?.into_iter().collect()
}

/// Find the smallest one of the sources at `keys`. Returns its place, its members, and what else the shards
/// have said about each of the sources on the way.
async fn find_smallest<M: Members>(
    shards: Shards<'_>,
    keys: &[Bytes],
) -> Result<(usize, M, Vec<Part<M>>), ErrorReply> {
    let mut parts = read_parts::<M>(shards, keys, |_| Most::FEW).await?;
    let smallest = (0..parts.len()).min_by_key(|&place| parts[place].count);
    let smallest = smallest.unwrap_or(0);
    let mut members = parts[smallest].members.take();
    if members.is_none() {
        let whole = read_parts(shards, &keys[smallest..=smallest], |_| Most::ALL);
        members = whole.await?.pop().and_then(|part| part.members);
    }
    Ok((smallest, members.unwrap_or_default(), parts))
}

/// The members that all sources have.
async fn in_all<M: Members>(shards: Shards<'_>, keys: &Keys) -> Result<M, ErrorReply> {
    let keys = &keys.different;
    let (smallest, mut members, parts) = find_smallest::<M>(shards, keys).await?;
    let mut large = Vec::new();
    for (place, (key, part)) in keys.iter().zip(parts).enumerate() {
        match part.members {
            _ if place == smallest => {}
            Some(others) => {
                let others: HashSet<&[u8]> = others.names().iter().collect();
                members.retain(|name| others.contains(name));
            }
            None => large.push(key.clone()),
        }
    }
    ask_about(shards, members, large, true).await
}

/// The members of the first source that no other one has.
async fn only_in_first<M: Members>(shards: Shards<'_>, keys: &Keys) -> Result<M, ErrorReply> {
    // If the first one is one of the others as well, nothing is left. They all have to be what they should
    // be nevertheless.
    let is_nothing_left = keys.mentions.iter().skip(1).any(|place| *place == 0);
    let keys = &keys.different;
    let parts = read_parts::<M>(shards, keys, |place| match place {
        _ if is_nothing_left => Most::NOTHING,
        0 => Most::ALL,
        _ => Most::FEW,
    });
    let mut parts = keys.iter().zip(parts.await?);
    let first = parts.next().and_then(|(_, part)| part.members);
    let Some(mut members) = first.filter(|_| !is_nothing_left) else {
        return Ok(M::default());
    };

    let (mut small, mut large) = (Vec::new(), Vec::new());
    for (key, part) in parts {
        match part.members {
            Some(others) => small.push(others),
            None => large.push((key.clone(), part.count)),
        }
    }
    take_out(&mut members, &small);
    // An answer about a large source has a byte for each member in question. If the source has far fewer
    // members than that, it is less to have all of them sent, and to compare here.
    let far_fewer = members.names().len() / 4;
    let (sent, asked): (Vec<_>, Vec<_>) =
        large.into_iter().partition(|(_, count)| *count < far_fewer);
    let sent: Vec<Bytes> = sent.into_iter().map(|(key, _)| key).collect();
    let sent = read_parts::<M>(shards, &sent, |_| Most::ALL).await?;
    let sent: Vec<M> = sent.into_iter().filter_map(|part| part.members).collect();
    take_out(&mut members, &sent);
    let asked = asked.into_iter().map(|(key, _)| key).collect();
    ask_about(shards, members, asked, false).await
}

/// Keep only those of `members` that are not among `others`.
fn take_out<M: Members>(members: &mut M, others: &[M]) {
    let others = others.iter().flat_map(|others| others.names().iter());
    let others: HashSet<&[u8]> = others.collect();
    if !others.is_empty() {
        members.retain(|name| !others.contains(name));
    }
}

/// Keep only those of `members` that all the sources at `keys` have, or, if `is_there` is false, those that
/// none of them has.
async fn ask_about<M: Members>(
    shards: Shards<'_>,
    members: M,
    keys: Vec<Bytes>,
    is_there: bool,
) -> Result<M, ErrorReply> {
    if keys.is_empty() || members.names().is_empty() {
        return Ok(members);
    }
    let members = Arc::new(members);
    let asked = Arc::clone(&members);
    let answers = read_sources(shards, &keys, move |here, key| {
        M::which_are_in(here.store, here.db, here.now, key, asked.names())
    });
    let answers = answers.await?;
    let mut members = Arc::unwrap_or_clone(members);
    let mut places = 0..;
    members.retain(|_| {
        let place = places.next().unwrap_or_default();
        let mut answers = answers.iter().map(|answer| answer.get(place));
        answers.all(|answer| answer == Some(&is_there))
    });
    Ok(members)
}

fn count_up_to(limit: usize, members: &impl Members) -> Value {
    Value::Integer(members.names().len().min(limit) as i64)
}

/// The members that `op` finds in the sets at `keys`. Those of a union come in several parts, and can be
/// there several times.
async fn combine_sets(
    shards: Shards<'_>,
    op: SetOp,
    keys: &[Bytes],
) -> Result<Vec<Names>, ErrorReply> {
    let keys = Keys::of(keys);
    Ok(match op {
        SetOp::Inter => vec![in_all(shards, &keys).await?],
        SetOp::Diff => vec![only_in_first(shards, &keys).await?],
        SetOp::Union => {
            let sets = read_parts(shards, &keys.different, |_| Most::ALL).await?;
            sets.into_iter().filter_map(|set| set.members).collect()
        }
    })
}

async fn reply_sets(shards: Shards<'_>, op: SetOp, keys: &[Bytes]) -> Result<Value, ErrorReply> {
    let parts = combine_sets(shards, op, keys).await?;
    Ok(reply_parts::<ShardStoreImpl>(op, parts))
}

/// `args` are those of a command like `SINTERSTORE destination key [key ...]`, with its name.
async fn store_sets(shards: Shards<'_>, op: SetOp, args: &[Bytes]) -> Result<Value, ErrorReply> {
    let parts = combine_sets(shards, op, &args[2..]).await?;
    let store = shards.write(&args[1], move |here, key| {
        store_parts(here.store, here.db, here.now, key, op, &parts)
    });
    store.await
}

/// The sources at `keys` for a `ZINTER`: the smallest one with all of its members, and the others with the
/// scores that those members have there.
async fn read_scores(shards: Shards<'_>, keys: &[Bytes]) -> Result<Vec<Elsewhere>, ErrorReply> {
    let (smallest, members, parts) = find_smallest::<Scored>(shards, keys).await?;
    let is_large = |&place: &usize| place != smallest && parts[place].members.is_none();
    let large: Vec<Bytes> = if members.is_empty() {
        Vec::new()
    } else {
        let large = (0..parts.len()).filter(is_large);
        large.map(|place| keys[place].clone()).collect()
    };
    let members = Arc::new(members);
    let asked = Arc::clone(&members);
    let answers = read_sources(shards, &large, move |here, key| {
        scores_of(here.store, here.db, here.now, key, asked.names())
    });
    let mut answers = answers.await?.into_iter();
    // All of them count as they did at the beginning, when the smallest one was found. Without a session,
    // they can have changed since then.
    let sources = parts.into_iter().enumerate().map(|(place, part)| {
        let scores = match part.members {
            _ if place == smallest => Vec::new(),
            Some(here) => here.scores_of(members.names()),
            None => answers.next().unwrap_or_default(),
        };
        Elsewhere {
            count: part.count,
            known: Known::Scores(scores),
        }
    });
    let mut sources: Vec<Elsewhere> = sources.collect();
    sources[smallest].known = Known::All(Arc::unwrap_or_clone(members));
    Ok(sources)
}

/// The result of a `ZINTER`, `ZUNION` or `ZDIFF`, or of the command that stores it, and how it was to be put
/// together. In `request`, argument number `at` is `numkeys`.
async fn aggregate(
    shards: Shards<'_>,
    op: AggOp,
    request: &Request,
    at: usize,
) -> Result<(Scored, Aggregation), ErrorReply> {
    let (names, options) = split_keys(request, at)?;
    let keys = Keys::of(names);
    let sources: Vec<Elsewhere> = match op {
        AggOp::Union => {
            let parts = read_parts::<Scored>(shards, &keys.different, |_| Most::ALL).await?;
            parts.into_iter().map(Elsewhere::from).collect()
        }
        AggOp::Inter => read_scores(shards, &keys.different).await?,
        AggOp::Diff => {
            let left: Scored = only_in_first(shards, &keys).await?;
            vec![Elsewhere {
                count: left.len(),
                known: Known::All(left),
            }]
        }
    };
    // As in Redis, a key with something else counts more than an option that makes no sense.
    let how = Aggregation::parse(op, names.len(), options, at == 2)?;
    let sources: Vec<Source<'_>> = if op == AggOp::Diff {
        sources.iter().map(Source::Elsewhere).collect()
    } else {
        let sources = keys.for_each_mention(&sources);
        sources.map(Source::Elsewhere).collect()
    };
    Ok((how.combine(&sources), how))
}

async fn reply_sorted(
    shards: Shards<'_>,
    op: AggOp,
    request: &Request,
) -> Result<Value, ErrorReply> {
    let (members, how) = aggregate(shards, op, request, 1).await?;
    Ok(members.into_reply(how.with_scores))
}

async fn aggregate_and_store(
    shards: Shards<'_>,
    op: AggOp,
    request: &Request,
) -> Result<Value, ErrorReply> {
    let (members, _) = aggregate(shards, op, request, 2).await?;
    store_sorted(shards, &request.args[1], op.store_command(), members).await
}

async fn store_sorted(
    shards: Shards<'_>,
    destination: &Bytes,
    command: &'static str,
    members: Scored,
) -> Result<Value, ErrorReply> {
    let store = shards.write(destination, move |here, key| {
        store_zset(here.store, here.db, here.now, key, command, &members)
    });
    store.await
}

/// A key that does not exist is not among them, and each of the others is once.
async fn read_hlls(shards: Shards<'_>, keys: &[Bytes]) -> Result<Vec<Vec<u8>>, ErrorReply> {
    let keys = Keys::of(keys).different;
    let read = |here: &mut Here<'_>, key: &Bytes| read_hll(here.store, here.db, here.now, key);
    let objects = read_sources(shards, &keys, read).await?;
    Ok(objects.into_iter().flatten().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{ShardWork, build_inboxes, process_shard_work, run_transaction};
    use crate::test_shard::on_a_shard;
    use crate::test_support::context_of;
    use ironcache_config::Config;
    use ironcache_runtime::bootstrap::ShardId;
    use ironcache_server::dispatch::ServerContext;
    use std::cell::RefCell;
    use std::rc::Rc;
    use tokio::task::spawn_local;

    #[test]
    fn a_key_is_there_once_however_often_it_is_named() {
        let of = |names: &[&'static str]| names.iter().map(|name| Bytes::from(*name)).collect();
        let named: Vec<Bytes> = of(&["b", "a", "b", "", "a", "b"]);
        let keys = Keys::of(&named);
        assert_eq!(keys.different, <Vec<Bytes>>::from_iter(of(&["b", "a", ""])));
        let known: Vec<&i32> = keys.for_each_mention(&[1, 2, 3]).collect();
        assert_eq!(known, [&1, &2, &1, &3, &2, &1]);
    }

    fn two_shards() -> ServerContext {
        context_of(Config {
            shards: 2,
            ..Config::default()
        })
    }

    fn request(command: &str) -> Request {
        let words = command.split(' ');
        Request {
            args: words.map(|word| Bytes::from(word.to_owned())).collect(),
        }
    }

    /// The reply to a command if all its keys are on the shard of the client.
    fn on_one_shard(ctx: &ServerContext, command: &str) -> Value {
        let replies = run_transaction(ctx, &[], 0, &[request(command)], None, false);
        replies.unwrap().pop().unwrap()
    }

    /// The reply to a command if the client is on the first shard. All keys are on the second one, except
    /// for `b`. (In truth both shards are this thread, and have the same data.) With the reply comes what
    /// the second shard was asked: for each message, the keys that it was about.
    ///
    /// Before it gets message number `at` (they count from 0), somebody sends it the command `change`.
    async fn on_two_shards(
        ctx: &ServerContext,
        command: &str,
        (at, change): (usize, &str),
    ) -> (Result<Value, ErrorReply>, Vec<String>) {
        let (inbox, mut inboxes) = build_inboxes(2);
        let asked = Rc::new(RefCell::new(Vec::new()));
        let second_shard = {
            let (ctx, inbox, asked) = (ctx.clone(), inbox.clone(), Rc::clone(&asked));
            let (mut messages, change) = (inboxes.remove(1), change.to_owned());
            spawn_local(async move {
                while let Some(work) = messages.recv().await {
                    if asked.borrow().len() == at {
                        let reply = on_one_shard(&ctx, &change);
                        assert!(!matches!(reply, Value::Error(_)), "{change}: {reply:?}");
                    }
                    let ShardWork::Step(step) = &work else {
                        panic!("{work:?}");
                    };
                    let keys = step.touches.keys().map(String::from_utf8_lossy);
                    asked.borrow_mut().push(keys.collect::<Vec<_>>().join(" "));
                    process_shard_work(&ctx, &inbox, 1, work);
                }
            })
        };
        let shards = Shards {
            ctx,
            home: ShardId { index: 0, total: 2 },
            inbox: &inbox,
            db: 0,
        };
        let request = request(command);
        let reply = combine(shards, &request.args[0], &request).await;
        second_shard.abort();
        (reply, asked.take())
    }

    const NO_CHANGE: (usize, &str) = (usize::MAX, "");

    /// `command` and then the numbers in this range, all with the score 1 if it is a `ZADD`.
    fn add(command: &str, numbers: std::ops::Range<usize>) -> String {
        let score = if command.starts_with('Z') { " 1" } else { "" };
        let numbers: Vec<String> = numbers.map(|n| format!("{score} {n}")).collect();
        format!("{command}{}", numbers.concat())
    }

    /// The members of a set have no order.
    fn sorted(reply: Value) -> Value {
        let (Value::Array(Some(mut items)) | Value::Set(mut items)) = reply else {
            return reply;
        };
        items.sort_by_key(|item| format!("{item:?}"));
        Value::Array(Some(items))
    }

    /// However often a command names a key, its shard is only asked about it once, or once more for the
    /// members after it has said how many there are.
    #[test]
    fn nothing_is_asked_twice() {
        on_a_shard(two_shards(), |ctx| async move {
            for command in [
                "SET text{a} abc",
                "SET word{a} hello",
                "PFADD hll{a} 1 2 3",
                "PFADD more{a} 3 4 5",
                "PFADD b 6",
                &add("SADD few{a}", 0..3),
                &add("SADD some{a}", 1..5),
                &add("SADD less{a}", 100..700),
                &add("SADD much{a}", 200..2_200),
                &add("SADD most{a}", 0..5_000),
                &format!("SADD long{{a}} {}", "x".repeat(70_000)),
                &add("ZADD zfew{a}", 0..3),
                &add("ZADD zless{a}", 100..700),
                &add("ZADD zmuch{a}", 200..2_200),
            ] {
                let reply = on_one_shard(&ctx, command);
                assert!(!matches!(reply, Value::Error(_)), "{command}: {reply:?}");
            }
            for (command, expected) in [
                ("PFCOUNT hll{a} more{a} hll{a}", "hll{a} more{a}"),
                ("PFMERGE b hll{a} more{a} hll{a}", "hll{a} more{a}"),
                ("BITOP XOR b text{a} word{a} text{a}", "text{a} word{a}"),
                ("SUNION few{a} most{a} few{a}", "few{a} most{a}"),
                ("SINTER few{a} some{a} few{a}", "few{a} some{a}"),
                // One member can be too much to send it without having been asked for it.
                ("SINTER long{a} few{a}", "long{a} few{a}, long{a}"),
                // The sizes, then the smallest one as a whole, then who of those is in the others.
                (
                    "SINTER most{a} less{a} few{a} less{a}",
                    "most{a} less{a} few{a}, most{a} less{a}",
                ),
                (
                    "SINTERCARD 4 most{a} less{a} much{a} less{a}",
                    "most{a} less{a} much{a}, less{a}, most{a} much{a}",
                ),
                ("SDIFFSTORE b some{a} few{a} few{a}", "some{a} few{a}"),
                // Nobody has to send anything for this.
                ("SDIFF most{a} few{a} most{a}", "most{a} few{a}"),
                // This one is sent as a whole, because it has far fewer members than are in question. The
                // other one is asked who of those that are left it has.
                (
                    "SDIFF most{a} much{a} less{a} few{a} less{a}",
                    "most{a} much{a} less{a} few{a}, less{a}, much{a}",
                ),
                (
                    "ZUNION 3 zfew{a} zless{a} zfew{a} WITHSCORES",
                    "zfew{a} zless{a}",
                ),
                (
                    "ZINTER 3 zmuch{a} zless{a} zmuch{a} WITHSCORES",
                    "zmuch{a} zless{a}, zless{a}, zmuch{a}",
                ),
                (
                    "ZINTERSTORE b 4 zless{a} most{a} zless{a} zless{a} WEIGHTS 1 2 3 4",
                    "zless{a} most{a}, zless{a}, most{a}",
                ),
                (
                    "ZINTERCARD 3 zless{a} zmuch{a} zless{a} LIMIT 9",
                    "zless{a} zmuch{a}, zless{a}, zmuch{a}",
                ),
                (
                    "ZDIFF 3 zmuch{a} zless{a} zless{a}",
                    "zmuch{a} zless{a}, zless{a}",
                ),
                // There is nothing to ask for.
                ("SINTER most{a} less{a} none{a}", "most{a} less{a} none{a}"),
                ("ZINTER 2 zless{a} none{a}", "zless{a} none{a}"),
            ] {
                // Here is what the command has stored, whatever kind that is.
                let stored = || {
                    let looks = ["GET b", "SORT b ALPHA", "ZRANGE b 0 -1 WITHSCORES"];
                    looks.map(|look| on_one_shard(&ctx, look))
                };
                let (reply, asked) = on_two_shards(&ctx, command, NO_CHANGE).await;
                assert_eq!(asked.join(", "), expected, "{command}");
                let result = (reply.map(sorted), stored());
                let on_one_shard = sorted(on_one_shard(&ctx, command));
                assert!(result == (Ok(on_one_shard), stored()), "{command}");
            }
        });
    }

    /// What only reads has no locks, so others can change a source between two messages about it.
    #[test]
    fn a_source_may_change_on_the_way() {
        on_a_shard(two_shards(), |ctx| async move {
            // With these, it has more members than the other one.
            let more = add("ZADD x{a}", 1_000..1_200);
            let more_names = add("SADD x{a}", 1_000..1_200);
            let wrong_type = Err(ErrorReply::wrong_type());
            for (command, change, expected) in [
                // It was the smaller one when both have said how many members they have. So its members
                // are here, and the other one has said what it has of them.
                ("ZINTERSTORE b 2 x{a} y{a}", (1, &more[..]), Ok(600)),
                ("ZINTERSTORE b 2 x{a} y{a}", (1, "DEL x{a}"), Ok(0)),
                ("ZINTERSTORE b 2 x{a} y{a}", (2, "DEL y{a}"), Ok(0)),
                ("ZINTERSTORE b 2 x{a} y{a}", (2, "ZREM y{a} 0"), Ok(599)),
                (
                    "ZINTERSTORE b 2 x{a} y{a}",
                    (2, "SET y{a} text"),
                    wrong_type.clone(),
                ),
                ("SINTERCARD 2 x{a} y{a}", (1, &more_names), Ok(600)),
                ("SINTERCARD 2 x{a} y{a}", (1, "DEL x{a}"), Ok(0)),
                ("SINTERCARD 2 x{a} y{a}", (2, "SREM y{a} 0"), Ok(599)),
                (
                    "SINTERCARD 2 x{a} y{a}",
                    (2, "SET y{a} text"),
                    wrong_type.clone(),
                ),
                ("SDIFFSTORE b y{a} x{a}", (1, "SREM x{a} 0 1"), Ok(103)),
                ("SDIFFSTORE b y{a} x{a}", (1, "DEL x{a}"), Ok(701)),
                ("SDIFFSTORE b y{a} x{a}", (1, "DEL y{a}"), Ok(101)),
            ] {
                let kind = if command.starts_with('Z') {
                    "ZADD"
                } else {
                    "SADD"
                };
                for prepare in [
                    "DEL x{a} y{a}",
                    &add(&format!("{kind} x{{a}}"), 0..600),
                    &add(&format!("{kind} y{{a}}"), 0..701),
                ] {
                    on_one_shard(&ctx, prepare);
                }
                let (reply, _) = on_two_shards(&ctx, command, change).await;
                assert_eq!(reply, expected.map(Value::Integer), "{command}, {change:?}");
            }
        });
    }
}

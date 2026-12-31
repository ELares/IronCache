// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that bring something from one shard to another (COORDINATOR.md #107): an element (`SMOVE`,
//! `LMOVE`, `RPOPLPUSH`), or a whole value (`RENAME`, `RENAMENX`, `COPY`). And `SWAPDB`, which has every
//! shard exchange its part of two databases.
//!
//! They run in a session ([`crate::session`]), so nobody else sees or changes the keys before they are
//! done. Whatever can stand in the way is looked at before anything is written. And what is moved arrives
//! in its new place before it leaves the old one: if it cannot get there, it is not lost.
//!
//! A key can still expire on the way. Then what was found there has been moved, and that is the answer.
//!
//! What subscribers are told about a key (keyspace events) comes from the shard that has it. Since the
//! element arrives before it leaves, an `SMOVE` is told as `sadd` and then `srem`, which on one shard, as
//! in Redis, is the other way round. The two events of a `RENAME` belong together, so they both come from
//! the shard that runs it.

use crate::locks::{Access, LockSet};
use crate::shards::{Here, Shards, command};
use bytes::Bytes;
use ironcache_config::notify::{EventClass, record, set_command_flags};
use ironcache_protocol::ErrorReply;
use ironcache_server::cmd_keyspace::{parse_copy, parse_swapdb, record_rename};
use ironcache_server::cmd_list::parse_move;
use ironcache_server::cmd_util::look_at;
use ironcache_server::{BlockOp, Request, Value, is_blocking_pop, parse_block};
use ironcache_storage::{Keyspace, Store, ValueRef};

/// `SMOVE source destination member`.
pub(crate) async fn move_member(
    shards: Shards<'_>,
    request: &Request,
) -> Result<Value, ErrorReply> {
    let [_, source, destination, member] = request.args.as_slice() else {
        return Err(ErrorReply::wrong_arity("smove"));
    };
    let wanted = member.clone();
    let is_member = look_at_both(shards, source, destination, move |here, key, _| {
        let set = look_at(here.store, here.db, here.now, key, ValueRef::as_set)?;
        Ok(set.map(|set| set.contains(&wanted)))
    });
    if is_member.await? != Some(true) {
        return Ok(Value::Integer(0));
    }
    let add = command("SADD", [destination, member]);
    shards.run(destination, &add).await?;
    let remove = command("SREM", [source, member]);
    shards.run(source, &remove).await?;
    Ok(Value::Integer(1))
}

/// `LMOVE source destination LEFT|RIGHT LEFT|RIGHT` and `RPOPLPUSH source destination`. In a transaction
/// their blocking forms too, which do not block there.
pub(crate) async fn move_element(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let (from_left, to_left) = if is_blocking_pop(cmd_upper) {
        match parse_block(cmd_upper, request)?.op {
            BlockOp::Move {
                from_left, to_left, ..
            } => (from_left, to_left),
            _ => return Err(ErrorReply::syntax_error()),
        }
    } else {
        parse_move(request)?
    };
    let (source, destination) = (&request.args[1], &request.args[2]);
    let element = look_at_both(shards, source, destination, move |here, key, is_source| {
        let list = look_at(here.store, here.db, here.now, key, ValueRef::as_list)?;
        // Of the destination, it only matters that it is a list.
        let end = if from_left { 0 } else { -1 };
        Ok(list.map(|list| is_source.then(|| list.get(end)).flatten()))
    });
    let Some(Some(element)) = element.await? else {
        return Ok(Value::Null);
    };
    let element = Bytes::from(element);
    let push = if to_left { "LPUSH" } else { "RPUSH" };
    let push = command(push, [destination, &element]);
    shards.run(destination, &push).await?;
    let pop = if from_left { "LPOP" } else { "RPOP" };
    shards.run(source, &command(pop, [source])).await?;
    Ok(Value::BulkString(Some(element)))
}

/// Look at both keys of a command that is going to move an element. The result is what `look` finds out about
/// the source. It is `None` if there is no source, and then it does not matter what the destination is.
/// `look` hears whether it is the source that it looks at.
///
/// The client has not asked for what is there, so these are no lookups that count.
async fn look_at_both<T: Send + 'static>(
    shards: Shards<'_>,
    source: &Bytes,
    destination: &Bytes,
    look: impl Fn(&mut Here<'_>, &Bytes, bool) -> Result<Option<T>, ErrorReply> + Clone + Send + 'static,
) -> Result<Option<T>, ErrorReply> {
    let keys = vec![(source.clone(), true), (destination.clone(), false)];
    let looks = shards.read_each(keys, move |here, key, &is_source| {
        here.counting(0, |here| look(here, key, is_source))
    });
    let mut looks = looks.await?.into_iter();
    let found = looks.next().transpose()?.flatten();
    if found.is_some() {
        looks.next().transpose()?;
    }
    Ok(found)
}

/// `RENAME`, `RENAMENX` and `COPY`: hand the value of a key to the shard of another one, with its deadline
/// and all.
///
/// All of them copy it. A `RENAME` deletes the source only after that: a save, or a copy for a replica,
/// takes from each shard what it has at another moment. One that comes in between has the value twice, and
/// if it was moved, it would not have it at all.
pub(crate) async fn hand_over(
    shards: Shards<'_>,
    cmd_upper: &[u8],
    request: &Request,
) -> Result<Value, ErrorReply> {
    let copies = cmd_upper == b"COPY";
    let (to_db, overwrites) = match cmd_upper {
        b"COPY" => parse_copy(shards.ctx, shards.db, request)?,
        b"RENAME" if request.args.len() == 3 => (shards.db, true),
        b"RENAMENX" if request.args.len() == 3 => (shards.db, false),
        b"RENAME" => return Err(ErrorReply::wrong_arity("rename")),
        _ => return Err(ErrorReply::wrong_arity("renamenx")),
    };
    let (source, destination) = (&request.args[1], &request.args[2]);
    if !overwrites {
        // A client that copies something gets to know whether there is a source. That is a lookup.
        let source = (source.clone(), (shards.db, copies));
        let both = vec![source, (destination.clone(), (to_db, false))];
        let exists = |here: &mut Here<'_>, key: &Bytes, &(db, counts): &(u32, bool)| {
            let is_there = here.store.contains(db, key, here.now);
            if counts {
                here.store.lookups().count(is_there);
            }
            is_there
        };
        if shards.read_each(both, exists).await? == [true, true] {
            return Ok(Value::Integer(0));
        }
    }
    let counts = copies && overwrites;
    let value = shards.read(source, move |here, key| {
        let value = here.store.copy_object(here.db, key, here.now);
        if counts {
            here.store.lookups().count(value.is_some());
        }
        value
    });
    let Some(mut value) = value.await? else {
        return if copies {
            Ok(Value::Integer(0))
        } else {
            Err(ErrorReply::no_such_key())
        };
    };
    value.key = destination.as_ref().into();
    let there = Shards {
        db: to_db,
        ..shards
    };
    let put = there.write(destination, move |here, key| {
        // If there is something whose time is up, it goes for that reason, and not because it is
        // overwritten.
        here.store.contains(here.db, key, here.now);
        here.store.insert_object(here.db, value);
        if copies {
            record(EventClass::Generic, "copy_to", key, here.db);
        }
    });
    put.await?;
    if !copies {
        let delete = shards.write(source, |here, key| {
            here.store.delete(here.db, key, here.now);
        });
        delete.await?;
        set_command_flags(shards.ctx.runtime.notify_flags());
        record_rename(source, destination, shards.db);
    }
    Ok(match cmd_upper {
        b"RENAME" => Value::ok(),
        _ => Value::Integer(1),
    })
}

/// `SWAPDB first second`: every shard has a part of the two databases, and swaps it.
pub(crate) async fn swap_databases(
    shards: Shards<'_>,
    request: &Request,
) -> Result<Value, ErrorReply> {
    let (first, second) = parse_swapdb(shards.ctx, request)?;
    let swaps = (0..shards.home.total).map(|shard| {
        let swap = move |here: &mut Here<'_>| here.store.swap_db(first, second);
        (shard, LockSet::whole(Access::Write), swap)
    });
    shards.on_each(swaps).await?;
    Ok(Value::ok())
}

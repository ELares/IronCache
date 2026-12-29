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
use ironcache_server::{BlockOp, Request, Value, is_blocking_pop, parse_block};
use ironcache_storage::{Keyspace, Store};

/// `SMOVE source destination member`.
pub(crate) async fn move_member(
    shards: Shards<'_>,
    request: &Request,
) -> Result<Value, ErrorReply> {
    let [_, source, destination, member] = request.args.as_slice() else {
        return Err(ErrorReply::wrong_arity("smove"));
    };
    let looks = [
        (source, command("SISMEMBER", [source, member])),
        (source, command("TYPE", [source])),
        (destination, command("TYPE", [destination])),
    ];
    let [is_member, from, to] = shards.run_few(looks).await?;
    // Without a source it does not matter what the destination is.
    if is_type(&from, "none") {
        return Ok(Value::Integer(0));
    }
    if !is_type(&to, "set") && !is_type(&to, "none") {
        return Err(ErrorReply::wrong_type());
    }
    if is_member == Value::Integer(0) {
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
    let end = Bytes::from_static(if from_left { b"0" } else { b"-1" });
    let looks = [
        (source, command("LINDEX", [source, &end])),
        (destination, command("TYPE", [destination])),
    ];
    let [element, to] = shards.run_few(looks).await?;
    let Value::BulkString(Some(element)) = element else {
        // There is no source. Then it does not matter what the destination is.
        return Ok(Value::Null);
    };
    if !is_type(&to, "list") && !is_type(&to, "none") {
        return Err(ErrorReply::wrong_type());
    }
    let push = if to_left { "LPUSH" } else { "RPUSH" };
    let push = command(push, [destination, &element]);
    shards.run(destination, &push).await?;
    let pop = if from_left { "LPOP" } else { "RPOP" };
    shards.run(source, &command(pop, [source])).await?;
    Ok(Value::BulkString(Some(element)))
}

/// Whether the reply of a `TYPE` is `name`.
fn is_type(reply: &Value, name: &str) -> bool {
    matches!(reply, Value::SimpleString(kind) if kind == name)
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
        let both = vec![(source.clone(), shards.db), (destination.clone(), to_db)];
        let exists =
            |here: &mut Here<'_>, key: &Bytes, db: &u32| here.store.contains(*db, key, here.now);
        if shards.read_each(both, exists).await? == [true, true] {
            return Ok(Value::Integer(0));
        }
    }
    let value = shards.read(source, |here, key| {
        here.store.copy_object(here.db, key, here.now)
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

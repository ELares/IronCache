// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a command gets at keys that are on several shards (COORDINATOR.md #107).
//!
//! Such a command is run from the shard of the client's connection. It is taken apart into commands that
//! are about one shard each ([`Shards::run_all`]) and, where no command does what is needed, into other
//! work on the data of a shard ([`Shards::on_each`]). Either kind runs on the shard that has the keys:
//! right here if that is the client's own, else by way of its inbox. What goes to the same shard at the
//! same time runs there in one go, with nothing in between.
//!
//! Between two of these rounds the shards serve other clients. A command that must not be disturbed holds
//! locks ([`crate::session`]) and uses the inbox of its session, which leads past them. Nothing here has
//! to know about that.

use crate::coordinator::{self, Inbox, ShardWork, Transacted, shard_unavailable_error};
use crate::locks::{Access, LockSet};
use crate::serve::{ShardStoreImpl, shard_env, shard_state};
use crate::session::Refusal;
use bytes::Bytes;
use ironcache_env::Clock;
use ironcache_protocol::ErrorReply;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::cmd_util::count_lookups;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{
    Allowance, CounterDeltas, ProtoVersion, Ran, Request, UnixMillis, Value, tracking,
};
use ironcache_storage::{Lookups, Store};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use tokio::sync::oneshot;

/// The shards of this server, the way a command of one client gets at them.
#[derive(Clone, Copy)]
pub(crate) struct Shards<'a> {
    pub(crate) ctx: &'a ServerContext,
    /// The shard of the client's connection. The command is run from here.
    pub(crate) home: ShardId,
    /// Leads to the other shards.
    pub(crate) inbox: &'a Inbox,
    /// The database the client has selected.
    pub(crate) db: u32,
}

/// The keys that a command names, or the channels. A client can name the same one any number of times, but nothing has to
/// be done more than once for it.
pub(crate) struct Keys {
    /// Each of them once, in the order in which they come up first.
    pub(crate) different: Vec<Bytes>,
    /// For each time that the command names one, where that is in `different`.
    pub(crate) mentions: Vec<usize>,
}

impl Keys {
    pub(crate) fn of(keys: &[Bytes]) -> Self {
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

    /// `known` is what there is about each of the different ones. This is the same for each mention.
    pub(crate) fn for_each_mention<'a, T>(&self, known: &'a [T]) -> impl Iterator<Item = &'a T> {
        self.mentions.iter().map(|&place| &known[place])
    }

    /// Each of the different ones, and how often the command names it.
    pub(crate) fn counted(&self) -> Vec<(Bytes, u64)> {
        let mut times = vec![0; self.different.len()];
        for &place in &self.mentions {
            times[place] += 1;
        }
        self.different.iter().cloned().zip(times).collect()
    }
}

/// What a shard has to work with.
pub(crate) struct Here<'a> {
    pub(crate) store: &'a mut ShardStoreImpl,
    /// The database the client has selected.
    pub(crate) db: u32,
    pub(crate) now: UnixMillis,
}

impl Here<'_> {
    /// Do `work`, where each lookup counts `times` times ([`count_lookups`]).
    pub(crate) fn counting<T>(&mut self, times: u64, work: impl FnOnce(&mut Here<'_>) -> T) -> T {
        let (db, now) = (self.db, self.now);
        count_lookups(self.store, times, |store| {
            work(&mut Here { store, db, now })
        })
    }
}

/// Work for a shard that is not a command: part of a command that needs several shards.
pub struct Step {
    /// What it touches there.
    pub(crate) touches: LockSet,
    db: u32,
    work: Box<dyn FnOnce(&mut Here<'_>) -> Reply + Send>,
}

/// Sends the result of a [`Step`].
type Reply = Box<dyn FnOnce()>;

impl Step {
    /// Do the work on this shard. What expires on the way is counted and told like everywhere else. The
    /// client has read the keys if that is what it has asked for ([`tracking::remember`]).
    /// Publishing the keyspace events is up to the caller, and after that the reply.
    #[must_use]
    pub(crate) fn run(self, ctx: &ServerContext) -> Reply {
        ironcache_config::notify::set_command_flags(ctx.runtime.notify_flags());
        let now = UnixMillis(shard_env().borrow().now_unix_millis());
        let store = coordinator::this_shards_store(ctx);
        let mut store = store.borrow_mut();
        let reply = (self.work)(&mut Here {
            store: &mut store,
            db: self.db,
            now,
        });
        apply_counts(&mut store);
        tracking::remember(ctx, self.touches.keys());
        reply
    }
}

/// Take what `store` has counted on the way since the last time: the lookups, and the keys that have turned
/// out to be expired.
pub(crate) fn take_counts(store: &mut ShardStoreImpl, deltas: &mut CounterDeltas) {
    deltas.expired += store.take_lazy_expired();
    let Lookups { hits, misses } = std::mem::take(store.lookups());
    deltas.keyspace_hits += hits;
    deltas.keyspace_misses += misses;
}

/// Take that from the store of this shard, and add it to what the shard has counted.
pub(crate) fn apply_counts(store: &mut ShardStoreImpl) {
    let mut deltas = CounterDeltas::default();
    take_counts(store, &mut deltas);
    if deltas != CounterDeltas::default() {
        shard_state().borrow_mut().counters.apply(deltas);
    }
}

impl fmt::Debug for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Step")
            .field("touches", &self.touches)
            .finish_non_exhaustive()
    }
}

/// The commands for one shard, and their places in the whole.
#[derive(Default)]
struct Batch {
    commands: Vec<Request>,
    places: Vec<usize>,
}

impl Shards<'_> {
    /// The shard that has `key`.
    pub(crate) fn owner(self, key: &[u8]) -> usize {
        self.ctx.layout().shard_of(key)
    }

    /// Run `request` on the shard that has `key`, and with it every other key the request names.
    pub(crate) async fn run(self, key: &[u8], request: &Request) -> Result<Value, ErrorReply> {
        let owner = self.owner(key);
        let reply =
            coordinator::run_on_owner(self.inbox, self.ctx, self.home, owner, request, self.db);
        no_error(reply.await)
    }

    /// Run each command on the shard given with it. The shards work at the same time, and each runs its
    /// commands in the order they have here. What comes of them is in that order too: the reply, and what there is to
    /// count, unless the shard is gone. For `kept` see [`ShardWork::Transaction`].
    ///
    /// What the commands for this shard have to tell others (keyspace events) is left to be published.
    pub(crate) async fn run_all(
        self,
        commands: Vec<(usize, Request)>,
        kept: &(Arc<Allowance>, ProtoVersion),
    ) -> Vec<(Value, Option<Ran>)> {
        let mut all = vec![(Value::Null, None); commands.len()];
        let mut batches: BTreeMap<usize, Batch> = BTreeMap::new();
        for (place, (shard, command)) in commands.into_iter().enumerate() {
            let batch = batches.entry(shard).or_default();
            batch.commands.push(command);
            batch.places.push(place);
        }
        let mut take_in = |places: Vec<usize>, done: Result<Transacted, ErrorReply>| match done {
            Ok(Transacted { replies, ran }) => {
                let done = replies.into_iter().zip(ran);
                for (place, (reply, ran)) in places.into_iter().zip(done) {
                    all[place] = (reply, Some(ran));
                }
            }
            Err(error) => {
                for place in places {
                    all[place] = (Value::error(error.clone()), None);
                }
            }
        };
        let here = batches.remove(&self.home.index);
        let mut asked = Vec::with_capacity(batches.len());
        for (shard, Batch { commands, places }) in batches {
            let (reply, done) = oneshot::channel();
            let work = ShardWork::Transaction {
                watched: Vec::new(),
                db: self.db,
                commands,
                kept: Some(kept.clone()),
                reply,
            };
            // If the shard is gone, so is the sending end of the reply.
            let _ = self.inbox.send(shard, work).await;
            asked.push((places, done));
        }
        if let Some(Batch { commands, places }) = here {
            let touches = || LockSet::of_all(&commands);
            let done = match self.inbox.turn_for(self.ctx, touches).await {
                Ok(_turn) => {
                    let (ctx, db, let_in) = (self.ctx, self.db, self.inbox.in_session());
                    let run =
                        || coordinator::run_transaction(ctx, &[], db, commands, Some(kept), let_in);
                    self.inbox.on_behalf(run).map_err(Refusal::into_error)
                }
                Err(error) => Err(error),
            };
            take_in(places, done);
        }
        for (places, done) in asked {
            let done = done.await.unwrap_or(Err(Refusal::Unavailable));
            take_in(places, done.map_err(Refusal::into_error));
        }
        all
    }

    /// Read `key` on the shard that has it.
    pub(crate) async fn read<T: Send + 'static>(
        self,
        key: &Bytes,
        read: impl FnOnce(&mut Here<'_>, &Bytes) -> T + Send + 'static,
    ) -> Result<T, ErrorReply> {
        self.on_key(key, Access::Read, read).await
    }

    /// Read each of `keys` on the shard that has it. All shards do that at the same time, and each of
    /// them at one moment. With a key comes what else there is to know about it. The results have the
    /// order of the keys.
    pub(crate) async fn read_each<K: Send + 'static, T: Send + 'static>(
        self,
        keys: Vec<(Bytes, K)>,
        read: impl Fn(&mut Here<'_>, &Bytes, &K) -> T + Clone + Send + 'static,
    ) -> Result<Vec<T>, ErrorReply> {
        let mut results: Vec<Option<T>> = keys.iter().map(|_| None).collect();
        let mut by_shard: BTreeMap<usize, Vec<(usize, Bytes, K)>> = BTreeMap::new();
        for (place, (key, known)) in keys.into_iter().enumerate() {
            let shard = self.owner(&key);
            by_shard.entry(shard).or_default().push((place, key, known));
        }
        let work = by_shard.into_iter().map(|(shard, keys)| {
            let touches = LockSet::of_keys(keys.iter().map(|(_, key, _)| key), Access::Read);
            let read = read.clone();
            let work = move |here: &mut Here<'_>| {
                keys.iter()
                    .map(|(place, key, known)| (*place, read(here, key, known)))
                    .collect::<Vec<_>>()
            };
            (shard, touches, work)
        });
        for (place, result) in self.on_each(work).await?.into_iter().flatten() {
            results[place] = Some(result);
        }
        results
            .into_iter()
            .map(|result| result.ok_or_else(shard_unavailable_error))
            .collect()
    }

    /// Ask for each of `keys` whether it exists.
    pub(crate) async fn exist(
        self,
        keys: impl Iterator<Item = &Bytes>,
    ) -> Result<Vec<bool>, ErrorReply> {
        let keys = keys.map(|key| (key.clone(), ())).collect();
        self.read_each(keys, |here, key, ()| {
            here.store.contains(here.db, key, here.now)
        })
        .await
    }

    /// Write to `key` on the shard that has it.
    pub(crate) async fn write<T: Send + 'static>(
        self,
        key: &Bytes,
        write: impl FnOnce(&mut Here<'_>, &Bytes) -> T + Send + 'static,
    ) -> Result<T, ErrorReply> {
        self.on_key(key, Access::Write, write).await
    }

    async fn on_key<T: Send + 'static>(
        self,
        key: &Bytes,
        access: Access,
        work: impl FnOnce(&mut Here<'_>, &Bytes) -> T + Send + 'static,
    ) -> Result<T, ErrorReply> {
        let (owner, touches) = (self.owner(key), LockSet::of_keys([key], access));
        let key = key.clone();
        let work = move |here: &mut Here<'_>| work(here, &key);
        let mut done = self.on_each([(owner, touches, work)]).await?;
        done.pop().ok_or_else(shard_unavailable_error)
    }

    /// Have several shards do something, all at the same time. For each of them there is what the work
    /// touches there, and the work. The results have the order of `work`.
    pub(crate) async fn on_each<T: Send + 'static>(
        self,
        work: impl IntoIterator<
            Item = (
                usize,
                LockSet,
                impl FnOnce(&mut Here<'_>) -> T + Send + 'static,
            ),
        >,
    ) -> Result<Vec<T>, ErrorReply> {
        let mut here = Vec::new();
        let mut results = Vec::new();
        for (shard, touches, work) in work {
            let (reply, result) = oneshot::channel();
            results.push(result);
            let step = Step {
                touches,
                db: self.db,
                work: Box::new(move |here| {
                    let result = work(here);
                    // Nobody waits for it if the client is gone.
                    Box::new(move || drop(reply.send(result)))
                }),
            };
            if shard == self.home.index {
                here.push(step);
            } else {
                // If the shard is gone, so is the sending end of the reply.
                let _ = self.inbox.send(shard, ShardWork::Step(step)).await;
            }
        }
        for step in here {
            let touches = || step.touches.clone();
            let turn = self.inbox.turn_for(self.ctx, touches).await?;
            self.inbox.on_behalf(|| step.run(self.ctx))();
            drop(turn);
        }
        let mut done = Vec::with_capacity(results.len());
        for result in results {
            done.push(result.await.map_err(|_| shard_unavailable_error())?);
        }
        Ok(done)
    }
}

fn no_error(reply: Value) -> Result<Value, ErrorReply> {
    match reply {
        Value::Error(error) => Err(error),
        reply => Ok(reply),
    }
}

/// The command `name` with `args`.
pub(crate) fn command<'a>(
    name: impl Into<Bytes>,
    args: impl IntoIterator<Item = &'a Bytes>,
) -> Request {
    Request {
        args: std::iter::once(name.into())
            .chain(args.into_iter().cloned())
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_there_once_however_often_it_is_named() {
        let of = |names: &[&'static str]| names.iter().map(|name| Bytes::from(*name)).collect();
        let named: Vec<Bytes> = of(&["b", "a", "b", "", "a", "b"]);
        let keys = Keys::of(&named);
        assert_eq!(keys.different, <Vec<Bytes>>::from_iter(of(&["b", "a", ""])));
        let known: Vec<&i32> = keys.for_each_mention(&[1, 2, 3]).collect();
        assert_eq!(known, [&1, &2, &1, &3, &2, &1]);
        let times: Vec<u64> = keys.counted().into_iter().map(|(_, times)| times).collect();
        assert_eq!(times, [3, 2, 1]);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! A session: what a transaction runs in when it needs more than one shard (TRANSACTIONS.md,
//! "Transactions across shards").
//!
//! A session holds locks ([`crate::locks`]) for everything the transaction touches, on every shard it
//! touches, from before its first command until after its last. Nobody else can see or change those
//! keys in the meantime, so it does not matter that the commands run at slightly different moments on
//! different shards. This is strict two-phase locking.
//!
//! ## How it runs
//!
//! On each of the other shards a task holds the locks and runs what the transaction sends it, over a
//! queue that only the two of them share ([`join`]). The transaction itself runs in the task of the
//! client's connection. When that is done, or goes away for any reason, the queues close and the
//! tasks give the locks back.
//!
//! ## Why sessions cannot block each other forever
//!
//! [`Session::open`] first asks all the shards at once, and a shard where anything is taken says so
//! right away, so nobody waits while holding locks. If that fails, it lets go of everything and asks
//! again, one shard after the other in ascending order, and waits at each one. Then a session that
//! waits for shard 5 holds locks only on shards below 5. Follow any chain of "waits for": the shard
//! numbers never go down, and on one shard everybody waits for somebody who came earlier
//! ([`crate::locks`]), so the chain never gets back to where it started.

use crate::coordinator::{self, Inbox, ShardWork, shard_unavailable_error};
use crate::final_save::Steps;
use crate::locks::{self, Access, Held, LockSet};
use ironcache_protocol::ErrorReply;
use ironcache_runtime::Runtime;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_storage::WatchEntry;
use std::collections::BTreeMap;
use tokio::sync::{mpsc, oneshot};

/// How many pieces of work a session can have on its way to one shard. It waits for the replies before
/// it goes on, so there is hardly ever more than one.
const QUEUE_DEPTH: usize = 16;

/// What a transaction needs from one shard.
#[derive(Debug, Clone, Default)]
pub(crate) struct Part {
    /// Everything it touches there, the watched keys included.
    pub(crate) locks: LockSet,
    /// The keys the client watches there.
    pub(crate) watched: Vec<WatchEntry>,
    /// About how many bytes of data it adds there, at most ([`ironcache_server::room_needed`]).
    pub(crate) room: u64,
}

/// Asks a shard to take part in a session.
#[derive(Debug)]
pub struct Join {
    part: Part,
    /// Whether to wait in line for the locks, or to give up at once if one is taken.
    wait: bool,
    /// The work of the session for this shard. The session is over when the other end is gone.
    work: mpsc::Receiver<ShardWork>,
    answer: oneshot::Sender<Answer>,
}

/// What a shard says to that.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    /// The locks are taken, and no watched key has changed.
    Ready,
    /// Somebody else has one of the locks, or is waiting for it.
    Busy,
    /// The session cannot go ahead.
    Refused(Refusal),
}

/// Why a transaction cannot run, or a command that needs several shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// A key the client watches has changed.
    Changed,
    /// A shard takes no writes at the moment. Or this is about all keys, and this replica has got only some of them yet.
    Loading,
    /// Another node has one of the keys now. This is what sends the client there.
    Elsewhere(ErrorReply),
    /// Another node may have one of the keys by now, or all of them. This one is going to hear of that, mostly in a moment.
    Uncertain,
    /// It would change all the data of a replica.
    ReadOnly,
    /// The server is over its memory limit, and a shard that the transaction adds data to can evict
    /// nothing.
    OutOfMemory,
    /// A shard is gone: the server is shutting down.
    Unavailable,
}

impl Refusal {
    /// What to tell a client that watches nothing.
    pub(crate) fn into_error(self) -> ErrorReply {
        match self {
            Refusal::Loading => ErrorReply::loading(),
            Refusal::Elsewhere(error) => error,
            Refusal::Uncertain => ErrorReply::clusterdown("The cluster is down"),
            Refusal::ReadOnly => ErrorReply::read_only(),
            Refusal::OutOfMemory => ErrorReply::oom(),
            // Without watched keys, nothing has changed.
            Refusal::Unavailable | Refusal::Changed => shard_unavailable_error(),
        }
    }
}

/// Locks on several shards.
#[derive(Debug)]
pub(crate) struct Session {
    /// Leads to all the shards of the session, past its own locks. Shards that are not part of it
    /// answer as if they were shut down.
    pub(crate) inbox: Inbox,
    /// The locks on the client's own shard.
    here: Option<Held>,
    /// The save at the end of the process waits for a session that writes.
    _steps: Option<Steps>,
}

impl Session {
    /// Take the locks for `parts`, and check the watched keys once they are taken.
    pub(crate) async fn open(
        ctx: &ServerContext,
        home: ShardId,
        inbox: &Inbox,
        parts: BTreeMap<usize, Part>,
    ) -> Result<Session, Refusal> {
        let session = Self::try_open(ctx, Some(home.index), inbox, parts).await;
        if session.is_err() {
            // There is something to tell if keys were evicted to make room for it.
            coordinator::follow_up(ctx, inbox, home.index, None);
        }
        session
    }

    /// The same without what may follow from it. This takes the locks on the shard `here` itself, and asks all others for
    /// theirs, through their queues.
    async fn try_open(
        ctx: &ServerContext,
        here: Option<usize>,
        inbox: &Inbox,
        parts: BTreeMap<usize, Part>,
    ) -> Result<Session, Refusal> {
        let steps = if parts.values().any(|part| part.locks.writes()) {
            crate::serve::begin_steps().map_err(|()| Refusal::Loading)?
        } else {
            None
        };
        // Hardly ever is anyone in the way, so ask all the shards at once.
        let mut session = Seats::new(inbox.len());
        let mut asked = Vec::with_capacity(parts.len());
        let mut answers = Vec::with_capacity(parts.len());
        for (&shard, part) in &parts {
            if Some(shard) == here {
                answers.push(session.sit_down_here(ctx, part, locks::try_take(part.locks.clone())));
            } else {
                asked.push(session.ask(inbox, shard, part.clone(), false).await);
            }
        }
        for answer in asked {
            answers.push(answer_of(answer).await);
        }
        if let Some(refusal) = answers.iter().find_map(|answer| match answer {
            Answer::Refused(refusal) => Some(refusal.clone()),
            Answer::Ready | Answer::Busy => None,
        }) {
            return Err(refusal);
        }
        if !answers.contains(&Answer::Busy) {
            return Ok(session.into_session(inbox, steps));
        }

        // Let go of what there is, and wait in line, in the order that everybody keeps to.
        drop(session);
        let mut session = Seats::new(inbox.len());
        for (shard, part) in parts {
            let answer = if Some(shard) == here {
                let held = locks::take(part.locks.clone()).await;
                session.sit_down_here(ctx, &part, Some(held))
            } else {
                let answer = session.ask(inbox, shard, part, true).await;
                answer_of(answer).await
            };
            if let Answer::Refused(refusal) = answer {
                return Err(refusal);
            }
        }
        Ok(session.into_session(inbox, steps))
    }

    /// The session has done its work. Before anybody else gets at the keys, that work is followed up
    /// ([`coordinator::follow_up`]): here, and by [`join`] on the other shards.
    ///
    /// `inbox` is the ordinary one, not that of the session.
    pub(crate) fn end(self, ctx: &ServerContext, inbox: &Inbox, home: ShardId) {
        coordinator::follow_up(ctx, inbox, home.index, self.here.as_ref());
    }
}

/// Wait until every command that has begun on any shard is done, also if it still waits for locks. As long as the result
/// is there, nobody can write anything. That is refused only if a shard is gone, or by a replica that has just a part of
/// its keys yet: nobody can write there either.
///
/// A command may have to go from one shard to another first. When all shards have answered, it is in the queue there, so
/// this goes round twice. That goes for the shard `home` as well, unless there is no other one that could send it anything.
pub(crate) async fn wait_for_all(
    ctx: &ServerContext,
    home: ShardId,
    inbox: &Inbox,
) -> Result<Session, Refusal> {
    let part = Part {
        locks: LockSet::whole(Access::Read),
        ..Part::default()
    };
    let here = (home.total == 1).then_some(home.index);
    let everywhere = async || {
        let parts = (0..home.total).map(|shard| (shard, part.clone()));
        Session::try_open(ctx, here, inbox, parts.collect()).await
    };
    drop(everywhere().await);
    everywhere().await
}

/// A session that is being opened.
struct Seats {
    /// The queues to the shards that were asked, by shard.
    queues: Vec<Option<mpsc::Sender<ShardWork>>>,
    here: Option<Held>,
}

impl Seats {
    fn new(shards: usize) -> Self {
        Seats {
            queues: vec![None; shards],
            here: None,
        }
    }

    /// Take part with the locks `held` on the client's own shard, if it got them.
    fn sit_down_here(&mut self, ctx: &ServerContext, part: &Part, held: Option<Held>) -> Answer {
        if held.is_none() {
            return Answer::Busy;
        }
        self.here = held;
        check(ctx, part)
    }

    /// Ask another shard to take part. Returns where its answer will arrive.
    async fn ask(
        &mut self,
        inbox: &Inbox,
        shard: usize,
        part: Part,
        wait: bool,
    ) -> oneshot::Receiver<Answer> {
        let (queue, work) = mpsc::channel(QUEUE_DEPTH);
        let (answer, answered) = oneshot::channel();
        self.queues[shard] = Some(queue);
        let join = Join {
            part,
            wait,
            work,
            answer,
        };
        // If the shard is gone, so is the sending end of the answer, and `answer_of` says so.
        let _ = inbox[shard].send(ShardWork::Session(Box::new(join))).await;
        answered
    }

    fn into_session(self, inbox: &Inbox, steps: Option<Steps>) -> Session {
        // Nobody listens at the other end of this one.
        let (closed, _) = mpsc::channel(1);
        let queues = self.queues.into_iter();
        let queues = queues.map(|queue| queue.unwrap_or_else(|| closed.clone()));
        Session {
            inbox: inbox.of_session(queues.collect()),
            here: self.here,
            _steps: steps,
        }
    }
}

async fn answer_of(answered: oneshot::Receiver<Answer>) -> Answer {
    answered
        .await
        .unwrap_or(Answer::Refused(Refusal::Unavailable))
}

/// Whether a transaction that has the locks for its `part` on this shard can go ahead.
fn check(ctx: &ServerContext, part: &Part) -> Answer {
    match coordinator::let_in(ctx, || part.locks.clone(), || part.room, &part.watched) {
        Ok(()) => Answer::Ready,
        Err(refusal) => Answer::Refused(refusal),
    }
}

/// Take part in a session of another shard's client. This does not wait: what may take longer runs in a
/// task of its own.
pub(crate) fn join(ctx: &ServerContext, inbox: &Inbox, shard_index: usize, join: Join) {
    let held = if join.wait {
        None
    } else if let Some(held) = locks::try_take(join.part.locks.clone()) {
        Some(held)
    } else {
        let _ = join.answer.send(Answer::Busy);
        return;
    };
    let (ctx, inbox) = (ctx.clone(), inbox.clone());
    ironcache_runtime::TokioRuntime::new().spawn_on_shard(async move {
        let Join {
            part,
            mut work,
            answer,
            ..
        } = join;
        let held = match held {
            Some(held) => held,
            None => locks::take(part.locks.clone()).await,
        };
        let ready = check(&ctx, &part);
        let goes_ahead = ready == Answer::Ready;
        if answer.send(ready).is_ok() && goes_ahead {
            while let Some(work) = work.recv().await {
                coordinator::run_shard_work(&ctx, &inbox, shard_index, work, None, true);
            }
        }
        coordinator::follow_up(&ctx, &inbox, shard_index, Some(&held));
        drop(held);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{ShardReply, build_inboxes, process_shard_work, this_shards_store};
    use crate::test_shard::{on_a_shard, request};
    use crate::test_support::{PRIMARY, REPLICA, context_of, one_of_two_with_raft};
    use ironcache_config::Config;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tokio::task::spawn_local;
    use tokio::time::timeout;

    /// A shard that the test plays.
    struct Other(mpsc::Receiver<ShardWork>);

    impl Other {
        /// Somebody asks it to take part in a session.
        async fn is_asked(&mut self) -> Join {
            match self.0.recv().await {
                Some(ShardWork::Session(join)) => *join,
                other => panic!("{other:?}"),
            }
        }

        /// It takes part in all sessions. Nothing else is going on there.
        fn agrees(mut self) {
            spawn_local(async move {
                loop {
                    let answered = self.is_asked().await.answer.send(Answer::Ready);
                    answered.unwrap();
                }
            });
        }
    }

    /// The first shard of three. The test plays the others.
    fn with_two_others<F: Future<Output = ()>>(
        test: impl FnOnce(ServerContext, Inbox, [Other; 2]) -> F + Send + 'static,
    ) {
        let config = Config {
            shards: 3,
            ..Config::default()
        };
        on_a_shard(context_of(config), |ctx| async move {
            let (inbox, queues) = build_inboxes(3);
            let mut queues = queues.into_iter();
            let mut own = queues.next().unwrap();
            let others = [Other(queues.next().unwrap()), Other(queues.next().unwrap())];
            let its = (ctx.clone(), inbox.clone());
            spawn_local(async move {
                while let Some(work) = own.recv().await {
                    process_shard_work(&its.0, &its.1, 0, work);
                }
            });
            test(ctx, inbox, others).await;
        });
    }

    const HOME: ShardId = ShardId { index: 0, total: 3 };

    fn write() -> (ShardWork, oneshot::Receiver<ShardReply>) {
        let (reply, replied) = oneshot::channel();
        let work = ShardWork::Single {
            request: request("SET a 1"),
            db: 0,
            reply,
        };
        (work, replied)
    }

    fn changes(ctx: &ServerContext) -> u64 {
        let changes = this_shards_store(ctx).borrow().changes();
        changes.load(Ordering::Relaxed)
    }

    /// A client of the last shard was a moment faster. What it sends here arrives just before that shard says that nothing
    /// is going on there, and the other one has said so already.
    #[test]
    fn what_is_on_its_way_to_this_shard_is_done_as_well() {
        with_two_others(|ctx, inbox, [mut second, mut third]| async move {
            let its = (ctx.clone(), inbox.clone());
            let waits = spawn_local(async move {
                let _nobody_writes = wait_for_all(&its.0, HOME, &its.1).await;
                changes(&its.0)
            });
            let (a, b) = (second.is_asked().await, third.is_asked().await);
            a.answer.send(Answer::Ready).unwrap();
            inbox[0].try_send(write().0).unwrap();
            b.answer.send(Answer::Ready).unwrap();
            second.agrees();
            third.agrees();
            assert_eq!(waits.await.unwrap(), 1);
        });
    }

    #[test]
    fn nobody_can_write_until_the_result_is_gone() {
        with_two_others(|ctx, inbox, others| async move {
            for other in others {
                other.agrees();
            }
            let nobody_writes = wait_for_all(&ctx, HOME, &inbox).await.unwrap();
            let (write, mut replied) = write();
            inbox[0].try_send(write).unwrap();
            let while_ = Duration::from_millis(50);
            assert!(timeout(while_, &mut replied).await.is_err());
            assert_eq!(changes(&ctx), 0);
            drop(nobody_writes);
            replied.await.unwrap();
            assert_eq!(changes(&ctx), 1);
        });
    }

    /// The router has let it in, but it had to begin from scratch before it got its locks, and the slot has moved since.
    #[test]
    fn a_session_looks_for_its_slots_again() {
        on_a_shard(one_of_two_with_raft(PRIMARY).0, |ctx| async move {
            let home = ShardId { index: 0, total: 1 };
            let inbox = build_inboxes(1).0;
            let opens = async || {
                let part = Part {
                    locks: LockSet::of_all([&request("SET a 1")]),
                    ..Part::default()
                };
                let session = Session::open(&ctx, home, &inbox, BTreeMap::from([(0, part)]));
                session.await.err().map(Refusal::into_error)
            };
            assert_eq!(opens().await, None);
            let map = ctx.cluster.as_ref().unwrap();
            map.give_slots(&[15495], REPLICA).unwrap();
            let moved = ErrorReply::moved(15495, "10.0.0.5:7005");
            assert_eq!(opens().await, Some(moved));
        });
    }

    /// If that shard still did something, nobody would know.
    #[test]
    fn whoever_waits_hears_if_a_shard_is_gone() {
        with_two_others(|ctx, inbox, [second, third]| async move {
            second.agrees();
            drop(third);
            let waited = wait_for_all(&ctx, HOME, &inbox).await;
            assert_eq!(waited.err(), Some(Refusal::Unavailable));
        });
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands of a client that run on other shards, because those have their keys ([`Hops`]).
//!
//! The connection does not wait for each of them. It parks them, and sends them together: before the next command that does
//! not run on another shard, and at the end of a batch. So a whole pipeline only takes one round trip, and several shards
//! work on it at the same time (#8, #674).
//!
//! But a pipeline can be long, and so can each reply. So a shard does not have to get through with everything that it is
//! sent ([`ShardWork::Batch`](crate::coordinator::ShardWork::Batch)). The client gets the replies that are there by then.
//! What has not run is the next command again, as if it had never been sent. Nothing that was asked about it before counts
//! any more: there may be a `CLIENT PAUSE` now, its slot may belong to another node, or the user may have lost a right.
//!
//! Another shard may have been quicker, and has run commands that come later in the pipeline. Their replies wait here for
//! those before them. If they get too many, their shards have a break.
//!
//! The first command of a line always runs when it is sent. That is why an `ASKING` or a `CLIENT REPLY SKIP` before it
//! cannot be lost: such a command never waits here itself, so what comes right after it is the first one.

use super::serve_input::SMALL;
use super::{HomeShard, PORTION, ascii_upper, note_write, record_command};
use crate::coordinator::{
    BatchReceiver, HopReceiver, Inbox, Replies, dispatch_batch_send, dispatch_via_send_owned,
    encode_hop_reply,
};
use ironcache_env::{Clock, Monotonic};
use ironcache_server::{ConnState, Outcome, ProtoVersion, Request, Value, is_write};
use std::collections::VecDeque;

/// The most hops to park before they are sent. What a client sends while it waits in a `BLPOP` or `WAIT`
/// is decoded in one go afterwards. That can be a lot, and a parked hop takes far more memory than the
/// bytes it came from.
const MOST: usize = 1024;

/// So many may always be parked, however long the last replies were. The next ones may be short again. And if they are not,
/// it costs next to nothing that some are sent in vain.
const LEAST: usize = 32;

/// A command that runs on another shard, and what has to be known about it once it has run.
pub(crate) struct Hop {
    /// This shard has its keys.
    pub(crate) shard: usize,
    pub(crate) request: Request,
    /// When it was its turn.
    pub(crate) begin: Monotonic,
    /// The limit of the slow log when it began ([`record_command`]).
    pub(crate) slow_threshold: i64,
    /// Whether the client does not want the reply (`CLIENT REPLY`).
    pub(crate) silent: bool,
    /// See [`super::RoutePlan::writes_as`].
    pub(crate) wrote_as: Option<u64>,
}

impl Hop {
    /// It has run, and this is the reply. Returns the number of the command, for [`ConnState::last_command`].
    fn has_run(
        &self,
        here: HomeShard<'_>,
        conn: &mut ConnState,
        reply: &[u8],
        now: Monotonic,
    ) -> usize {
        // The shard that has run it counts what it has done to the data.
        here.state_rc.borrow_mut().counters.on_hop_sent();
        if let Some(persist) = here.persist {
            if is_write(&ascii_upper(self.request.command())) {
                persist.note_write();
            }
        }
        let elapsed = now.saturating_duration_since(self.begin).as_micros();
        let elapsed_us = u64::try_from(elapsed).unwrap_or(u64::MAX);
        let outcome = Outcome::of(&self.request, reply);
        conn.end_caching(self.request.command());
        record_command(
            here,
            conn,
            &self.request,
            outcome,
            elapsed_us,
            reply.len() as u64,
            self.slow_threshold,
        )
    }
}

/// A reply that waits for those before it.
struct Answer {
    /// This shard has run the command. `None`: it was refused before.
    shard: Option<usize>,
    reply: Vec<u8>,
    /// See [`ConnState::last_command`].
    number: usize,
    /// See [`Hop::wrote_as`].
    wrote_as: Option<u64>,
}

impl Answer {
    /// So much memory it takes.
    fn size(&self) -> usize {
        self.reply.capacity() + size_of::<Entry>()
    }
}

enum State {
    /// It can be sent.
    Parked(Hop),
    /// It was sent before, but its shard did not get to it.
    Left,
    Answered(Answer),
}

/// A command in the line.
struct Entry {
    /// So long it is in the input.
    length: usize,
    state: State,
}

/// The commands that wait for other shards, in the order in which the client has sent them.
pub(crate) struct Hops {
    /// All that have no reply yet, and those behind them that have one.
    line: VecDeque<Entry>,
    /// So many of the line are before the next command. Each of them is parked, or has its reply.
    before: usize,
    /// So many of these are parked.
    parked: usize,
    /// So many may be parked. That is about as many as the shards get through with in one go, and as make a portion.
    most: usize,
    /// So much memory the replies take that wait here.
    waiting: usize,
}

impl Default for Hops {
    fn default() -> Self {
        Hops {
            line: VecDeque::new(),
            before: 0,
            parked: 0,
            most: MOST,
            waiting: 0,
        }
    }
}

impl Hops {
    /// Whether nobody waits for another shard.
    pub(crate) fn is_empty(&self) -> bool {
        self.line.is_empty()
    }

    /// So much memory the replies take that wait here.
    ///
    /// As long as there are any, the client must not get anything else first. If it was told that a key has changed, and
    /// got a reply after that with the value from before, it would keep that for ever.
    pub(crate) fn waiting(&self) -> usize {
        self.waiting
    }

    /// Whether there are so many replies already that the client gets them before anything else runs.
    pub(crate) fn have_a_portion(&self) -> bool {
        let is_answered = |entry: &Entry| matches!(entry.state, State::Answered(_));
        self.waiting >= PORTION && self.line.front().is_some_and(is_answered)
    }

    /// Skip the next commands that have their reply already. Returns how long they are.
    pub(crate) fn skip_answered(&mut self) -> usize {
        let mut skipped = 0;
        while let Some(entry) = self.line.get(self.before) {
            if !matches!(entry.state, State::Answered(_)) {
                break;
            }
            skipped += entry.length;
            self.before += 1;
        }
        skipped
    }

    /// Whether there is one before the next command.
    pub(crate) fn is_one_before(&self) -> bool {
        self.before > 0
    }

    /// Whether they have to be sent before another one can be parked.
    pub(crate) fn are_enough(&self) -> bool {
        self.parked >= self.most
    }

    /// Park the next command, which is so long.
    pub(crate) fn park(&mut self, length: usize, hop: Hop) {
        self.parked += 1;
        self.put(length, State::Parked(hop));
    }

    /// The next command, which is so long, does not run. `number` is what [`ConnState::last_command`] says about it.
    pub(crate) fn refuse(&mut self, length: usize, reply: Vec<u8>, number: usize) {
        let answer = Answer {
            shard: None,
            reply,
            number,
            wrote_as: None,
        };
        self.waiting += answer.size();
        self.put(length, State::Answered(answer));
    }

    fn put(&mut self, length: usize, state: State) {
        let entry = Entry { length, state };
        match self.line.get_mut(self.before) {
            Some(place) => *place = entry,
            None => self.line.push_back(entry),
        }
        self.before += 1;
    }

    /// Send what is parked, wait until it has run, and put the replies into `out`, in the order of the commands. If `out`
    /// has a [`PORTION`] then, the others wait here. Returns how long the commands are that are answered now. The one behind
    /// them is the next one again.
    pub(crate) async fn drain(
        &mut self,
        here: HomeShard<'_>,
        conn: &mut ConnState,
        out: &mut Vec<u8>,
    ) -> usize {
        let mut round = self.run(here.inbox, conn).await;
        let now = here.env.borrow().now();
        let (mut have_run, mut bytes, mut is_one_left) = (0, 0, false);
        let mut answered = 0;
        // Whether everything before this one is in `out`.
        let mut is_next = true;
        (self.before, self.parked) = (0, 0);
        for _ in 0..self.line.len() {
            let Some(Entry { length, state }) = self.line.pop_front() else {
                break;
            };
            is_next = is_next && out.len() < PORTION;
            let state = match state {
                State::Parked(hop) => {
                    let mut own = Vec::new();
                    let place = if is_next { &mut *out } else { &mut own };
                    let begin = place.len();
                    if round.of(hop.shard).put_next(place, conn.proto) {
                        have_run += 1;
                        bytes += place.len() - begin;
                        let number = hop.has_run(here, conn, &place[begin..], now);
                        if hop.silent {
                            place.truncate(begin);
                        }
                        if is_next {
                            conn.last_command = number;
                            note_write(conn, hop.wrote_as, &out[begin..]);
                            answered += length;
                            continue;
                        }
                        let answer = Answer {
                            shard: Some(hop.shard),
                            reply: own,
                            number,
                            wrote_as: hop.wrote_as,
                        };
                        self.waiting += answer.size();
                        State::Answered(answer)
                    } else {
                        is_one_left = true;
                        State::Left
                    }
                }
                State::Answered(answer) if is_next => {
                    self.waiting -= answer.size();
                    out.extend_from_slice(&answer.reply);
                    conn.last_command = answer.number;
                    note_write(conn, answer.wrote_as, &answer.reply);
                    answered += length;
                    continue;
                }
                state => state,
            };
            is_next = false;
            self.line.push_back(Entry { length, state });
        }
        if have_run > 0 {
            let most = if is_one_left { have_run } else { 2 * self.most };
            let portion = have_run * PORTION / bytes.max(1);
            self.most = most.min(portion).clamp(LEAST, MOST);
        }
        answered
    }

    /// Have the shards run what is parked, as far as they get.
    async fn run(&self, inbox: &Inbox, conn: &ConnState) -> Round {
        // Whatever changes these is no hop, so it only runs when nobody is in the line.
        let (db, proto) = (conn.db, conn.proto);
        let parked = self.line.iter().filter_map(|entry| match &entry.state {
            State::Parked(hop) => Some(hop),
            State::Left | State::Answered(_) => None,
        });
        let one = |hop: &Hop| dispatch_via_send_owned(inbox, hop.shard, hop.request.clone(), db);
        let is_too_much = self.waiting >= PORTION;
        if self.parked <= 1 && !is_too_much {
            // Most clients wait for a reply before they send the next command.
            let mut sent = Sent::Nothing;
            for hop in parked {
                sent = Sent::One(one(hop).await);
            }
            return Round::OfOne(sent.answers().await);
        }

        let mut shares = Vec::new();
        shares.resize_with(inbox.len(), Share::default);
        for entry in &self.line {
            match &entry.state {
                State::Parked(hop) => shares[hop.shard].count += 1,
                State::Answered(answer) => {
                    if let Some(shard) = answer.shard {
                        shares[shard].is_ahead = true;
                    }
                }
                State::Left => {}
            }
        }
        for hop in parked {
            let share = &mut shares[hop.shard];
            if share.is_ahead && is_too_much {
                continue;
            }
            if share.count == 1 {
                share.sent = Sent::One(one(hop).await);
                continue;
            }
            if share.requests.is_empty() {
                share.requests.reserve_exact(share.count);
            }
            share.requests.push(hop.request.clone());
        }
        for (shard, share) in shares.iter_mut().enumerate() {
            if !share.requests.is_empty() {
                let requests = std::mem::take(&mut share.requests);
                let sent = dispatch_batch_send(inbox, shard, requests, db, proto).await;
                share.sent = Sent::Several(sent);
            }
        }
        // All of them are at work now.
        let mut answers = Vec::with_capacity(shares.len());
        for share in shares {
            answers.push(share.sent.answers().await);
        }
        Round::OfEach(answers)
    }

    /// Something may take long now. Do not keep the room for a long line until then.
    pub(crate) fn shrink(&mut self) {
        if self.line.is_empty() && self.line.capacity() * size_of::<Entry>() > SMALL {
            self.line = VecDeque::new();
        }
    }
}

/// What a shard has to do in one go.
#[derive(Default)]
struct Share {
    /// So many commands are for it.
    count: usize,
    /// Replies of it wait in the line.
    is_ahead: bool,
    requests: Vec<Request>,
    sent: Sent,
}

/// What a shard was sent, and where its answer comes. If there is no such place, the shard is gone.
#[derive(Default)]
enum Sent {
    #[default]
    Nothing,
    One(Option<HopReceiver>),
    Several(Option<BatchReceiver>),
}

impl Sent {
    /// Wait for the shard.
    async fn answers(self) -> Answers {
        match self {
            Sent::Nothing => Answers::Nothing,
            Sent::One(Some(receiver)) => match receiver.await {
                Ok(reply) => Answers::One(Some(reply.value)),
                Err(_) => Answers::Gone,
            },
            Sent::Several(Some(receiver)) => match receiver.await {
                Ok(replies) => Answers::Several { replies, next: 0 },
                Err(_) => Answers::Gone,
            },
            Sent::One(None) | Sent::Several(None) => Answers::Gone,
        }
    }
}

/// What a shard has answered.
enum Answers {
    /// It was not asked.
    Nothing,
    /// `None` once it was taken.
    One(Option<Value>),
    /// `next` is the first one that was not taken yet.
    Several { replies: Replies, next: usize },
    /// Nobody knows what it has run.
    Gone,
}

impl Answers {
    /// Put its next reply into `out`. `false`: the command has not run.
    fn put_next(&mut self, out: &mut Vec<u8>, proto: ProtoVersion) -> bool {
        match self {
            Answers::Nothing => return false,
            Answers::One(reply) => {
                let Some(reply) = reply.take() else {
                    return false;
                };
                encode_hop_reply(Some(reply), out, proto);
            }
            Answers::Several { replies, next } => {
                let Some(reply) = replies.get(*next) else {
                    return false;
                };
                out.extend_from_slice(reply);
                *next += 1;
            }
            Answers::Gone => encode_hop_reply(None, out, proto),
        }
        true
    }
}

/// What the shards have answered in one go.
enum Round {
    /// Only one of them was asked.
    OfOne(Answers),
    /// Each shard is at its place.
    OfEach(Vec<Answers>),
}

impl Round {
    fn of(&mut self, shard: usize) -> &mut Answers {
        match self {
            Round::OfOne(answers) => answers,
            Round::OfEach(answers) => &mut answers[shard],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{ShardReply, ShardWork, build_inboxes};
    use crate::serve::{ENDLESS, shard_env, shard_state};
    use crate::test_shard::{LONG, connect_to, on_a_shard};
    use crate::test_support::{PRIMARY, REPLICA, context_of, one_of_two_with_raft};
    use bytes::Bytes;
    use ironcache_config::Config;
    use ironcache_env::{Rng as _, SplitMix64};
    use ironcache_runtime::bootstrap::ShardId;
    use ironcache_server::CounterDeltas;
    use ironcache_server::dispatch::ServerContext;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpStream;
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::spawn_local;
    use tokio::time::timeout;

    fn of_shards(shards: usize) -> ServerContext {
        context_of(Config {
            shards,
            ..Config::default()
        })
    }

    /// The first `count` numbers that are keys of this shard.
    fn keys_of(ctx: &ServerContext, shard: usize, count: usize) -> Vec<String> {
        let numbers = (0..).map(|n: u32| n.to_string());
        let is_there = |key: &String| ctx.layout().shard_of(key.as_bytes()) == shard;
        numbers.filter(is_there).take(count).collect()
    }

    /// What a shard is sent in one go. The test is that shard.
    struct Asked {
        commands: Vec<String>,
        proto: ProtoVersion,
        reply: ReplyTo,
    }

    enum ReplyTo {
        One(oneshot::Sender<ShardReply>),
        Several(oneshot::Sender<Replies>),
    }

    impl Asked {
        async fn next(shard: &mut mpsc::Receiver<ShardWork>) -> Option<Self> {
            let (requests, proto, reply) = match shard.recv().await? {
                ShardWork::Single { request, reply, .. } => {
                    (vec![request], ProtoVersion::Resp2, ReplyTo::One(reply))
                }
                ShardWork::Batch {
                    requests,
                    proto,
                    reply,
                    ..
                } => (requests, proto, ReplyTo::Several(reply)),
                other => panic!("this is no command: {other:?}"),
            };
            let words = |request: &Request| String::from_utf8(request.args.join(&b' ')).unwrap();
            Some(Asked {
                commands: requests.iter().map(words).collect(),
                proto,
                reply,
            })
        }

        /// So many of them have run, and these are the replies.
        fn answer(self, values: impl IntoIterator<Item = Value>) {
            let mut values = values.into_iter();
            match self.reply {
                ReplyTo::One(reply) => {
                    let (value, deltas) = (values.next().unwrap(), CounterDeltas::default());
                    reply.send(ShardReply { value, deltas }).unwrap();
                }
                ReplyTo::Several(reply) => {
                    let mut replies = Replies::default();
                    values.for_each(|value| replies.add(&value, self.proto));
                    assert!(replies.get(0).is_some(), "the first one always runs");
                    reply.send(replies).unwrap();
                }
            }
        }
    }

    /// The client of a server. The test is all of its shards but the one that has the connection.
    struct Served {
        ctx: ServerContext,
        inbox: Inbox,
        others: Vec<mpsc::Receiver<ShardWork>>,
        client: TcpStream,
    }

    impl Served {
        /// What the client sends is one batch, and nothing but the other shards ends it.
        async fn begin(ctx: ServerContext) -> Self {
            ENDLESS.set(true);
            let (inbox, mut others) = build_inboxes(ctx.shards);
            others.remove(0);
            let client = Self::connect(&ctx, &inbox).await;
            Served {
                ctx,
                inbox,
                others,
                client,
            }
        }

        async fn connect(ctx: &ServerContext, inbox: &Inbox) -> TcpStream {
            let total = ctx.shards;
            connect_to(ctx, inbox, ShardId { index: 0, total }).await.0
        }

        async fn sends(&mut self, commands: &[&str]) {
            let lines = commands.join("\r\n") + "\r\n";
            self.client.write_all(lines.as_bytes()).await.unwrap();
        }

        /// The other shard with this number is sent these commands.
        async fn asks(&mut self, shard: usize, commands: &[&str]) -> Asked {
            let next = timeout(LONG, Asked::next(&mut self.others[shard - 1])).await;
            let asked = next.expect("nobody asks").unwrap();
            assert_eq!(asked.commands, commands);
            asked
        }

        async fn hears(&mut self, expected: &str) {
            let mut sent = vec![0; expected.len()];
            let all = timeout(LONG, self.client.read_exact(&mut sent)).await;
            let what = || format!("this is all: {}", String::from_utf8_lossy(&sent));
            all.unwrap_or_else(|_| panic!("{}", what())).unwrap();
            assert_eq!(String::from_utf8(sent).unwrap(), expected);
        }

        async fn hears_nothing(&self) {
            let while_ = Duration::from_millis(50);
            let next = timeout(while_, self.client.peek(&mut [0])).await;
            assert!(next.is_err(), "there is something");
        }

        /// Another client of the same shard does this.
        async fn another_one(&self, command: &str, expected: &str) {
            let mut other = Self::connect(&self.ctx, &self.inbox).await;
            other.write_all(command.as_bytes()).await.unwrap();
            let mut sent = vec![0; expected.len()];
            other.read_exact(&mut sent).await.unwrap();
            assert_eq!(String::from_utf8(sent).unwrap(), expected);
        }
    }

    fn numbers(values: impl IntoIterator<Item = i64>) -> impl Iterator<Item = Value> {
        values.into_iter().map(Value::Integer)
    }

    /// The value of a key that is a number. Some are long.
    fn value_of(key: &str) -> String {
        match key.parse::<usize>().unwrap() {
            n if n % 97 == 0 => key.repeat(30_000),
            n if n % 10 == 0 => key.repeat(1000),
            _ => key.to_owned(),
        }
    }

    fn bulk(value: &str) -> String {
        format!("${}\r\n{value}\r\n", value.len())
    }

    /// However far the shards get each time, every command runs once, a shard runs its commands in their order, and the
    /// client gets the replies in the order of the commands.
    #[test]
    fn every_command_runs_once_and_the_replies_are_in_order() {
        const COMMANDS: usize = 2000;
        for (seed, at_once) in [(1, 1), (2, 2), (3, 20), (4, 200), (5, 1024)] {
            on_a_shard(of_shards(4), move |ctx| async move {
                let mut served = Served::begin(ctx).await;
                ENDLESS.set(false);
                let mut logs = Vec::new();
                for (i, mut shard) in std::mem::take(&mut served.others).into_iter().enumerate() {
                    let log = Rc::new(RefCell::new(Vec::new()));
                    logs.push(Rc::clone(&log));
                    let mut random = SplitMix64::new(seed * 10 + i as u64);
                    spawn_local(async move {
                        while let Some(asked) = Asked::next(&mut shard).await {
                            let most = asked.commands.len().min(at_once);
                            let count = 1 + random.gen_below(most as u64) as usize;
                            let keys = asked.commands[..count].iter();
                            let keys = keys.map(|command| command.replace("GET ", ""));
                            let keys: Vec<String> = keys.collect();
                            let values = keys.iter().map(|key| Value::bulk_str(&value_of(key)));
                            let values: Vec<Value> = values.collect();
                            log.borrow_mut().extend(keys);
                            asked.answer(values);
                        }
                    });
                }

                let (mut commands, mut expected) = (Vec::new(), String::new());
                let mut run_there = vec![Vec::new(); 3];
                for n in 0..COMMANDS {
                    let key = n.to_string();
                    let shard = served.ctx.layout().shard_of(key.as_bytes());
                    // Some do not run on another shard. They must not overtake those before them, nor be overtaken.
                    if n % 50 == 49 {
                        commands.push(format!("ECHO {key}"));
                        expected += &bulk(&key);
                    } else {
                        commands.push(format!("GET {key}"));
                        if shard == 0 {
                            expected += "$-1\r\n";
                        } else {
                            expected += &bulk(&value_of(&key));
                            run_there[shard - 1].push(key);
                        }
                    }
                }
                let commands: Vec<&str> = commands.iter().map(String::as_str).collect();
                served.sends(&commands).await;
                let mut sent = vec![0; expected.len()];
                let all = timeout(LONG, served.client.read_exact(&mut sent)).await;
                all.expect("it does not get any further").unwrap();
                assert!(sent == expected.as_bytes(), "seed {seed}");
                served.hears_nothing().await;
                for (log, run_there) in logs.iter().zip(run_there) {
                    assert!(*log.borrow() == run_there, "seed {seed}");
                }
            });
        }
    }

    /// The client gets what has run, and the rest runs as if it came only now.
    #[test]
    fn what_has_not_run_is_asked_again() {
        on_a_shard(of_shards(2), |ctx| async move {
            let mut served = Served::begin(ctx).await;
            let counters = || shard_state().borrow().counters.snapshot();
            let before = counters();
            served.sends(&["INCR a"; 5]).await;
            let asked = served.asks(1, &["INCR a"; 5]).await;
            asked.answer(numbers([1, 2]));
            let asked = served.asks(1, &["INCR a"; 3]).await;
            asked.answer(numbers([3]));
            let asked = served.asks(1, &["INCR a"; 2]).await;

            // A pause begins. Those that have begun are answered.
            let now = shard_env().borrow().now().as_millis();
            served.ctx.clients.pause(now, 60_000, false);
            asked.answer(numbers([4]));
            served.hears(":1\r\n:2\r\n:3\r\n:4\r\n").await;
            served.hears_nothing().await;
            served.ctx.clients.unpause();
            let asked = served.asks(1, &["INCR a"]).await;
            asked.answer(numbers([5]));
            served.hears(":5\r\n").await;

            // Each of them counts once.
            let after = counters();
            assert_eq!(after.commands_processed - before.commands_processed, 5);
            assert_eq!(after.hops_sent - before.hops_sent, 5);
        });
    }

    /// Its slot may belong to another node by then.
    #[test]
    fn what_has_not_run_goes_where_its_slot_is_now() {
        let (mut ctx, raft) = one_of_two_with_raft(PRIMARY);
        ctx.shards = 2;
        raft.cut_off_for_test(false);
        on_a_shard(ctx, |ctx| async move {
            let mut served = Served::begin(ctx).await;
            served.sends(&["GET a"; 3]).await;
            let asked = served.asks(1, &["GET a"; 3]).await;
            let map = served.ctx.cluster.as_ref().unwrap();
            map.fail_over(PRIMARY, REPLICA, None).unwrap();
            asked.answer(numbers([1]));
            let moved = "-MOVED 15495 10.0.0.5:7005\r\n";
            served.hears(&format!(":1\r\n{moved}{moved}")).await;
        });
    }

    /// Nor does the client get anything that its user may not see any more. That does not concern what has run by then,
    /// also if its reply has to wait for one that comes before it.
    #[test]
    fn what_has_not_run_needs_the_rights_of_now() {
        on_a_shard(of_shards(3), |ctx| async move {
            let (one, two) = (keys_of(&ctx, 1, 1).remove(0), keys_of(&ctx, 2, 1).remove(0));
            let (one, two) = (format!("GET {one}"), format!("GET {two}"));
            let mut served = Served::begin(ctx).await;
            served.sends(&[&one, &two, &one, &two, "ECHO x"]).await;
            let asked_one = served.asks(1, &[&one, &one]).await;
            let asked_two = served.asks(2, &[&two, &two]).await;
            served
                .another_one("ACL SETUSER default -get\r\n", "+OK\r\n")
                .await;
            asked_one.answer(numbers([1]));
            asked_two.answer(numbers([2, 4]));
            let refused = "-NOPERM User default has no permissions to run the 'get' command\r\n";
            let all = format!(":1\r\n:2\r\n{refused}:4\r\n$1\r\nx\r\n");
            served.hears(&all).await;
        });
    }

    /// If it has been told that a key has changed, it must not get the value from before after that.
    #[test]
    fn nothing_overtakes_a_reply_that_waits() {
        on_a_shard(of_shards(3), |ctx| async move {
            let (one, two) = (keys_of(&ctx, 1, 1).remove(0), keys_of(&ctx, 2, 1).remove(0));
            let (one, two) = (format!("GET {one}"), format!("GET {two}"));
            let mut served = Served::begin(ctx).await;
            served.sends(&["HELLO 3", "SUBSCRIBE news"]).await;
            let confirmed = b">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n";
            let mut sent = Vec::new();
            while !sent.ends_with(confirmed) {
                served.client.read_buf(&mut sent).await.unwrap();
            }
            served.sends(&[&one, &two, &one, &two]).await;
            let asked_one = served.asks(1, &[&one, &one]).await;
            let asked_two = served.asks(2, &[&two, &two]).await;
            served.another_one("PUBLISH news x\r\n", ":1\r\n").await;
            asked_one.answer(numbers([1]));
            asked_two.answer(numbers([2, 4]));
            served.asks(1, &[&one]).await.answer(numbers([3]));
            let news = ">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$1\r\nx\r\n";
            served
                .hears(&format!(":1\r\n:2\r\n:3\r\n:4\r\n{news}"))
                .await;
        });
    }

    /// These are about the next command. That one always runs when it is sent.
    #[test]
    fn a_reply_that_nobody_wants_is_the_right_one() {
        on_a_shard(of_shards(2), |ctx| async move {
            let mut served = Served::begin(ctx).await;
            let commands = ["CLIENT REPLY SKIP", "GET a", "GET a", "GET a"];
            served.sends(&commands).await;
            let asked = served.asks(1, &["GET a"; 3]).await;
            asked.answer(numbers([1]));
            let asked = served.asks(1, &["GET a"; 2]).await;
            asked.answer(numbers([2]));
            served.asks(1, &["GET a"]).await.answer(numbers([3]));
            served.hears(":2\r\n:3\r\n").await;

            let commands = ["CLIENT REPLY OFF", "GET a", "GET a", "CLIENT REPLY ON"];
            served.sends(&commands).await;
            let asked = served.asks(1, &["GET a"; 2]).await;
            asked.answer(numbers([4]));
            served.asks(1, &["GET a"]).await.answer(numbers([5]));
            served.hears("+OK\r\n").await;
        });
    }

    /// It may have run any of them, so nobody asks again.
    #[test]
    fn a_shard_that_is_gone_is_not_asked_again() {
        on_a_shard(of_shards(2), |ctx| async move {
            let mut served = Served::begin(ctx).await;
            let mut gone = Vec::new();
            encode_hop_reply(None, &mut gone, ProtoVersion::Resp2);
            let gone = String::from_utf8(gone).unwrap();
            for commands in [&["INCR a"; 3][..], &["INCR a"]] {
                served.sends(commands).await;
                let asked = served.asks(1, commands).await;
                drop(asked);
                served.hears(&gone.repeat(commands.len())).await;
            }
            served.others.clear();
            served.sends(&["INCR a", "INCR a", "ECHO x"]).await;
            served.hears(&(gone.repeat(2) + "$1\r\nx\r\n")).await;
        });
    }

    /// The replies of a quick shard have to wait for those of a slow one. They must not become more and more, whether they are
    /// long or there are many of them.
    #[test]
    fn a_quick_shard_has_a_break_if_a_slow_one_does_not_keep_up() {
        // So many commands for the slow shard, then so many for the quick one, and all of that so many times.
        for (slow, quick, times, length) in
            [(1, 1, 500, 10_000), (4, 1, 50, 1_000_000), (1, 100, 200, 1)]
        {
            on_a_shard(of_shards(3), move |ctx| async move {
                let key = |shard| keys_of(&ctx, shard, 1).remove(0);
                let (get_slow, get_quick) = (format!("GET {}", key(1)), format!("GET {}", key(2)));
                let mut served = Served::begin(ctx).await;
                let mut quick_shard = served.others.pop().unwrap();
                let mut slow_shard = served.others.pop().unwrap();
                let slow_ones = Rc::new(Cell::new(0));
                let have_run = Rc::clone(&slow_ones);
                spawn_local(async move {
                    while let Some(asked) = Asked::next(&mut slow_shard).await {
                        have_run.set(have_run.get() + 1);
                        asked.answer(numbers([1]));
                    }
                });
                // So much memory the replies take that have to wait.
                let most_waiting = Rc::new(Cell::new(0));
                let most = Rc::clone(&most_waiting);
                spawn_local(async move {
                    let mut quick_ones = 0;
                    while let Some(asked) = Asked::next(&mut quick_shard).await {
                        // It stops at a portion.
                        let count = asked.commands.len().min(PORTION / length + 1);
                        quick_ones += count;
                        let value = Value::bulk_str(&"x".repeat(length));
                        asked.answer(std::iter::repeat_n(value, count));
                        // The slow one has had its turn as well by now, or is about to.
                        let gone_out = (slow_ones.get() + 1) / slow * quick;
                        let waiting = usize::saturating_sub(quick_ones, gone_out);
                        let memory = waiting * (length + size_of::<Entry>());
                        most.set(most.get().max(memory));
                    }
                });
                let mut commands = vec![get_slow.as_str(); slow];
                commands.extend(vec![get_quick.as_str(); quick]);
                served.sends(&commands.repeat(times)).await;
                let mut expected = ":1\r\n".repeat(slow);
                expected += &bulk(&"x".repeat(length)).repeat(quick);
                let expected = expected.repeat(times);
                let mut sent = vec![0; expected.len()];
                let all = timeout(LONG, served.client.read_exact(&mut sent)).await;
                all.expect("it does not get any further").unwrap();
                assert!(sent == expected.as_bytes());
                // One portion waits, and then there is another one before anybody notices.
                let most = most_waiting.get();
                let limit = 9 * PORTION / 4 + length;
                assert!(most > PORTION / 2 && most < limit, "{length}: {most}");
            });
        }
    }

    /// As long as that is not too much, nobody has to wait for a slow shard.
    #[test]
    fn a_quick_shard_goes_on_before_a_slow_one_is_done() {
        on_a_shard(of_shards(3), |ctx| async move {
            let (one, two) = (keys_of(&ctx, 1, 1).remove(0), keys_of(&ctx, 2, 1).remove(0));
            let (one, two) = (format!("GET {one}"), format!("GET {two}"));
            let mut served = Served::begin(ctx).await;
            served.sends(&[&one, &one, &one, &two, &two]).await;
            let asked_one = served.asks(1, &[&one, &one, &one]).await;
            let asked_two = served.asks(2, &[&two, &two]).await;
            asked_one.answer(numbers([1]));
            asked_two.answer(numbers([4]));
            // One of its replies waits.
            let asked_one = served.asks(1, &[&one, &one]).await;
            let asked_two = served.asks(2, &[&two]).await;
            asked_one.answer(numbers([2]));
            asked_two.answer(numbers([5]));
            served.asks(1, &[&one]).await.answer(numbers([3]));
            served.hears(":1\r\n:2\r\n:3\r\n:4\r\n:5\r\n").await;
        });
    }

    /// If that makes a portion.
    #[test]
    fn the_client_gets_what_is_there_before_anything_else_runs() {
        on_a_shard(of_shards(3), |ctx| async move {
            let (one, two) = (keys_of(&ctx, 1, 1).remove(0), keys_of(&ctx, 2, 1).remove(0));
            let (one, two) = (format!("GET {one}"), format!("GET {two}"));
            let half = "x".repeat(PORTION / 2);
            let two_halves = || [Value::bulk_str(&half), Value::bulk_str(&half)];
            let mut served = Served::begin(ctx).await;
            served.sends(&[&one, &one, &two, &two, &two, &one]).await;
            let asked_one = served.asks(1, &[&one, &one, &one]).await;
            let asked_two = served.asks(2, &[&two, &two, &two]).await;
            asked_one.answer(two_halves());
            asked_two.answer(two_halves());
            // The second portion had to wait for the first one, but for nothing else.
            served.hears(&bulk(&half).repeat(4)).await;
            served.asks(1, &[&one]).await.answer(numbers([6]));
            served.asks(2, &[&two]).await.answer(numbers([5]));
            served.hears(":5\r\n:6\r\n").await;
        });
    }

    /// A pipeline of as many commands as there are `lengths`, for as many shards as there may be `others`, in turn. The replies
    /// have these lengths. A shard that is sent some commands runs `at_once` of them, or fewer if that makes a portion.
    /// Returns how many the shards were sent each time.
    fn sent_each_time(others: usize, lengths: Vec<usize>, at_once: usize) -> Vec<Vec<usize>> {
        let (tell, told) = std::sync::mpsc::channel();
        on_a_shard(of_shards(others + 1), move |ctx| async move {
            // All of these together do not count for the limit, for they go out in portions.
            ctx.runtime.set_output_buffer_limit(1 << 20);
            let key = |shard| keys_of(&ctx, shard, 1).remove(0);
            let gets = (1..=others).map(|shard| format!("GET {}", key(shard)));
            let gets: Vec<String> = gets.collect();
            let mut served = Served::begin(ctx).await;
            let mut logs = Vec::new();
            for (shard, mut inbox) in std::mem::take(&mut served.others).into_iter().enumerate() {
                let log = Rc::new(RefCell::new(Vec::new()));
                logs.push(Rc::clone(&log));
                let lengths = lengths.iter().copied().skip(shard).step_by(others);
                let mut lengths = lengths.collect::<VecDeque<_>>();
                spawn_local(async move {
                    while let Some(asked) = Asked::next(&mut inbox).await {
                        log.borrow_mut().push(asked.commands.len());
                        let (mut values, mut bytes) = (Vec::new(), 0);
                        for _ in 0..asked.commands.len().min(at_once) {
                            let length = lengths.pop_front().unwrap();
                            values.push(Value::bulk_str(&"x".repeat(length)));
                            bytes += length;
                            if bytes >= PORTION {
                                break;
                            }
                        }
                        asked.answer(values);
                    }
                });
            }
            let commands = (0..lengths.len()).map(|n| gets[n % others].as_str());
            served.sends(&commands.collect::<Vec<_>>()).await;
            let expected = lengths.iter().map(|length| bulk(&"x".repeat(*length)));
            let expected = expected.collect::<String>();
            let mut sent = vec![0; expected.len()];
            let all = timeout(LONG, served.client.read_exact(&mut sent)).await;
            all.expect("it does not get any further").unwrap();
            assert!(sent == expected.as_bytes());
            let logs = logs.iter().map(|log| log.take());
            tell.send(logs.collect()).unwrap();
        });
        told.recv().unwrap()
    }

    /// Each time it is sent about as much as it gets through with. The rest would be for nothing.
    #[test]
    fn a_shard_is_not_sent_everything_again_and_again() {
        const COMMANDS: usize = 3000;
        for (length, at_once) in [(1, 100), (1, 5), (5000, usize::MAX)] {
            let all = sent_each_time(1, vec![length; COMMANDS], at_once);
            let sent = all[0].iter().sum::<usize>();
            // The first time nobody knows how much that is. And a few more are always sent.
            let rounds = COMMANDS / at_once.min(PORTION / length + 1);
            let most = MOST + 2 * COMMANDS + LEAST * rounds;
            assert!(sent < most, "{length}, {at_once}: {sent} of {most}");
        }
    }

    /// But if it gets through with more, it is also sent more. That takes few rounds, although there were long replies before.
    /// There is a limit, because a command that waits takes far more memory than it takes room in the input.
    #[test]
    fn a_shard_is_sent_more_again_if_it_gets_through_with_that() {
        let lengths = [vec![5000; 100], vec![1; 4000]].concat();
        let all = sent_each_time(1, lengths, usize::MAX);
        assert!(all[0].len() < 20, "{all:?}");
        assert_eq!(all[0].iter().max(), Some(&MOST), "{all:?}");
    }

    /// Together they get what makes one portion, and not each of them. The client cannot have more than one at a time, and the
    /// others would only be in memory.
    #[test]
    fn several_shards_are_not_sent_several_portions() {
        const SHARDS: usize = 4;
        const LENGTH: usize = PORTION / LEAST;
        let all = sent_each_time(SHARDS, vec![LENGTH; 1000], usize::MAX);
        for sent in all {
            // The first time nobody knows how long the replies are.
            assert_eq!(sent[0], 1000 / SHARDS);
            assert!(sent[1..].iter().all(|n| *n <= LEAST / SHARDS), "{sent:?}");
        }
    }

    /// It has run on a quick shard long ago, but the client only hears of it now. By now another node may have the place of
    /// this one, without that write.
    #[test]
    fn nobody_hears_of_a_lost_write_whose_reply_had_to_wait() {
        for is_cut_off in [false, true] {
            let (mut ctx, raft) = one_of_two_with_raft(PRIMARY);
            ctx.shards = 3;
            raft.cut_off_for_test(false);
            on_a_shard(ctx, move |ctx| async move {
                let (one, two) = (keys_of(&ctx, 1, 1).remove(0), keys_of(&ctx, 2, 1).remove(0));
                let (get, set) = (format!("GET {one}"), format!("SET {two} 1"));
                let mut served = Served::begin(ctx).await;
                served.sends(&[&get, &get, &set]).await;
                let asked_one = served.asks(1, &[&get, &get]).await;
                let asked_two = served.asks(2, &[&set]).await;
                asked_one.answer(numbers([1]));
                asked_two.answer([Value::ok()]);
                let asked_one = served.asks(1, &[&get]).await;
                raft.cut_off_for_test(is_cut_off);
                asked_one.answer(numbers([2]));
                if is_cut_off {
                    let end = timeout(LONG, served.client.read_u8()).await;
                    assert!(end.expect("it stays open").is_err());
                } else {
                    served.hears(":1\r\n:2\r\n+OK\r\n").await;
                }
            });
        }
    }

    /// `CLIENT LIST` says what a client has done last, also if that was on another shard, or if its reply had to wait.
    #[test]
    fn others_see_the_last_command_wherever_it_has_run() {
        on_a_shard(of_shards(3), |ctx| async move {
            let (one, two) = (keys_of(&ctx, 1, 1).remove(0), keys_of(&ctx, 2, 1).remove(0));
            let (get, set) = (format!("GET {one}"), format!("SET {two} 1"));
            let mut served = Served::begin(ctx).await;
            let clients = Arc::clone(&served.ctx.clients);
            let last = || clients.snapshot()[0].activity().cmd;
            let number = |name: &[u8], line: &str| {
                let words = line
                    .split(' ')
                    .map(|word| Bytes::copy_from_slice(word.as_bytes()));
                let request = Request {
                    args: words.collect(),
                };
                ironcache_server::command_number(name, &request) as u64
            };
            let (is_get, is_set) = (number(b"GET", &get), number(b"SET", &set));
            served.sends(&[&get]).await;
            served.asks(1, &[&get]).await.answer(numbers([1]));
            served.hears(":1\r\n").await;
            assert_eq!(last(), is_get);

            served.sends(&[&get, &get, &set]).await;
            let asked_one = served.asks(1, &[&get, &get]).await;
            let asked_two = served.asks(2, &[&set]).await;
            asked_one.answer(numbers([1]));
            asked_two.answer([Value::ok()]);
            served.asks(1, &[&get]).await.answer(numbers([2]));
            served.hears(":1\r\n:2\r\n+OK\r\n").await;
            assert_eq!(last(), is_set);
        });
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Made-up commands of clients that wait for something, and of others that bring it, to compare two servers.
//! As in `made_up.rs`, whatever is sent to one goes to the other too. Both have to serve the same clients
//! with the same things.

use super::made_up::{Like, Script, Side, by_key, everything, leave_out_what_may_differ, replies};
use super::{Client, DEADLINE, Reply};
use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

/// How many steps a [`Part`] takes.
const STEPS: usize = 60;

/// Have `count` clients of the server at `port` wait and bring things, and the same number of clients of
/// the server at `other_port`, which it is compared with. After each of `rounds` steps this looks who has
/// been served, and with what.
pub async fn compare(
    like: Like,
    other_port: u16,
    port: u16,
    count: usize,
    seed: u64,
    rounds: usize,
) {
    let mut script = Script::new(seed, like);
    let mut both = Both {
        like,
        other: Side::connect(other_port, count).await,
        other_port,
        ours: Side::connect(port, count).await,
        port,
        waiting: Waiting::new(),
    };
    for client in 0..count {
        choose_database(&mut both.other, client).await;
        choose_database(&mut both.ours, client).await;
    }
    for part in Part::ALL.into_iter().cycle().take(rounds.div_ceil(STEPS)) {
        script.mixes_kinds = part == Part::OneKey;
        let mut latest = VecDeque::new();
        for _ in 0..STEPS {
            let step = part.step(&mut script, like, &both.waiting, count);
            latest.push_back(format!("{step:?}"));
            if latest.len() > 30 {
                latest.pop_front();
            }
            let context = format!("seed {seed}, {part:?}, after\n{latest:#?}");
            both.take(step, &context).await;
            both.look(&context).await;
        }
        both.finish(&format!("seed {seed}, {part:?}")).await;
    }
    let too_many = both.ours.events().await;
    assert!(too_many.is_empty(), "seed {seed}: {too_many:?}");
}

/// The clients that wait, each with its command.
type Waiting = BTreeMap<usize, String>;

/// The two servers. Each has the same clients, and they do the same.
struct Both {
    like: Like,
    other: Side,
    other_port: u16,
    ours: Side,
    port: u16,
    waiting: Waiting,
}

impl Both {
    async fn take(&mut self, step: Step, context: &str) {
        let (like, waiting) = (self.like, self.waiting.len());
        match step {
            Step::Leave(client) => self.leave(client).await,
            Step::Wait(client, command) => {
                let expected = begin(&mut self.other, client, &command, like, waiting).await;
                let found = begin(&mut self.ours, client, &command, like, waiting).await;
                assert_eq!(found, expected, "{context}");
                if expected.is_none() {
                    self.waiting.insert(client, command);
                }
            }
            Step::Send(client, commands) => {
                let mut said = Vec::new();
                for side in [&mut self.other, &mut self.ours] {
                    let client = &mut side.clients[client];
                    client.send(&commands).await;
                    said.push(replies(client, &commands, like).await);
                }
                assert_eq!(said[1], said[0], "{context}");
            }
        }
    }

    /// See what has come of the last step.
    async fn look(&mut self, context: &str) {
        for (client, mut expected) in served(&mut self.other, &self.waiting).await {
            let command = self.waiting.remove(&client).expect("it was waiting");
            let found = self.ours.clients[client].value_in_time().await;
            let mut found = found.unwrap_or_else(|| Reply::One("nothing".to_owned()));
            for reply in [&mut expected, &mut found] {
                leave_out_what_may_differ(&command, reply, self.like);
            }
            assert_eq!(found, expected, "client {client} with {command}, {context}");
        }
        // And nobody else.
        self.ours.watcher.until_waiting(self.waiting.len()).await;
        let expected = self.other.events().await;
        let found = self.ours.next_events(expected.len()).await;
        assert_eq!(by_key(found), by_key(expected), "{context}");
    }

    async fn leave(&mut self, client: usize) {
        self.waiting.remove(&client);
        let left = self.waiting.len();
        replace(&mut self.other, client, self.other_port, left).await;
        replace(&mut self.ours, client, self.port, left).await;
    }

    /// The end of a part: nobody waits any longer, and nothing is left.
    async fn finish(&mut self, context: &str) {
        while let Some((&client, _)) = self.waiting.first_key_value() {
            self.leave(client).await;
        }
        let expected = everything(&mut self.other.watcher, self.like).await;
        let found = everything(&mut self.ours.watcher, self.like).await;
        assert_eq!(found, expected, "{context}");
        self.other.watcher.ask_well("FLUSHALL").await;
        self.ours.watcher.ask_well("FLUSHALL").await;
    }
}

#[derive(Debug)]
enum Step {
    /// This client sends a blocking command.
    Wait(usize, String),
    /// This client sends something else: a command, or a transaction.
    Send(usize, Vec<String>),
    /// This client is tired of waiting, and closes its connection. Another one comes in its place.
    Leave(usize),
}

/// The comparison has several parts. What a client gets must be settled, but if a step brings several
/// elements, it can depend on which shard is faster. For example, if a client waits for two keys on
/// different shards, and both get an element, it may be served from either. So there is no part that has
/// everything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    /// Each client waits for one key, and moves nothing. The keys can get anything.
    OneKey,
    /// Clients also wait for several keys. A step brings something to one key only.
    SeveralKeys,
    /// One of the clients moves its element to another key.
    OneMove,
    /// Clients wait for anything. A step brings only one element. It can go a long way.
    OneElement,
}

/// They bring one element to one key, or take something away.
const FORMS: &[&str] = &[
    "[RPUSH|LPUSH] {list} {element}",
    "[RPUSH|LPUSH] {list} {element}",
    "[RPUSH|LPUSH] {list} {element}",
    "ZADD {zset} {score} {element}",
    "ZADD {zset} {score} {element}",
    "LMOVE {list} {list} [LEFT|RIGHT] [LEFT|RIGHT]",
    "RPOPLPUSH {list} {list}",
    "[LPOP|RPOP] {list}",
    "ZPOPMIN {zset}",
    "LMPOP 2 {list} {list} LEFT",
    "ZMPOP 2 {zset} {zset} MAX",
    "DEL [{list}|{zset}]",
];

/// They can bring more, but still to one key.
const FORMS_WITH_MORE: &[&str] = &[
    "[RPUSH|LPUSH] {list} {element} {element}[| {element}]",
    "ZADD {zset} 1 {element} 2 {element}[| 3 {element}]",
    "RENAME[|NX] [{list} {list}|{zset} {zset}]",
    "COPY [{list} {list}|{zset} {zset}][| DB 1| DB 0][| REPLACE]",
    "MOVE [{list}|{zset}] [0|1]",
    "SORT {list} STORE {list}",
    "ZRANGESTORE {zset} {zset} 0 -1",
    "ZUNIONSTORE {zset} 2 {zset} {zset}",
];

/// They can bring something to all keys, or something else.
const FORMS_FOR_ANY_KEY: &[&str] = &[
    "SWAPDB 0 1",
    "SWAPDB 0 1",
    "SET {any} {word}",
    "SADD {any} {word}",
    "RPUSH {any} {element}",
    "ZADD {any} 1 {element}",
    "RENAME {any} {any}",
    "COPY {any} {any} REPLACE",
    "SORT {list} STORE {any}",
    "DEL {any}",
];

const WAIT_FOR_ONE_KEY: &[&str] = &[
    "[BLPOP|BRPOP] {list} 0",
    "[BZPOPMIN|BZPOPMAX] {zset} 0",
    "BLMPOP 0 1 {list} [LEFT|RIGHT][| COUNT 3]",
    "BZMPOP 0 1 {zset} [MIN|MAX][| COUNT 3]",
];

const WAIT_FOR_SEVERAL_KEYS: &[&str] = &[
    "[BLPOP|BRPOP] {list} {list}[| {list}] 0",
    "[BZPOPMIN|BZPOPMAX] {zset} {zset}[| {zset}] 0",
    "BLMPOP 0 2 {list} {list} [LEFT|RIGHT][| COUNT 3]",
    "BZMPOP 0 2 {zset} {zset} [MIN|MAX][| COUNT 3]",
];

const WAIT_TO_MOVE: &[&str] = &[
    "BLMOVE {list} {list} [LEFT|RIGHT] [LEFT|RIGHT] 0",
    "BRPOPLPUSH {list} {list} 0",
];

impl Part {
    const ALL: [Part; 4] = [
        Part::OneKey,
        Part::SeveralKeys,
        Part::OneMove,
        Part::OneElement,
    ];

    /// The next step, when these clients of `count` are `waiting`.
    fn step(self, script: &mut Script, like: Like, waiting: &Waiting, count: usize) -> Step {
        if !waiting.is_empty() && script.below(15) == 0 {
            let clients: Vec<usize> = waiting.keys().copied().collect();
            return Step::Leave(script.one_of(&clients));
        }
        let idle: Vec<usize> = (0..count).filter(|n| !waiting.contains_key(n)).collect();
        let client = script.one_of(&idle);
        // Somebody has to be left to bring something.
        if idle.len() > 1 && script.below(2) == 0 {
            return Step::Wait(client, script.command(&self.waits(waiting)));
        }
        let mut commands = vec![self.command(script, like, waiting)];
        if script.below(4) == 0 {
            if self == Part::OneKey {
                for _ in 0..script.below(4) {
                    commands.push(if script.below(4) > 0 {
                        self.command(script, like, waiting)
                    } else {
                        // It does not wait here.
                        script.command(WAIT_FOR_ONE_KEY)
                    });
                }
            }
            commands.insert(0, "MULTI".to_owned());
            commands.push("EXEC".to_owned());
        }
        Step::Send(client, commands)
    }

    /// A command that brings something, or takes it away.
    fn command(self, script: &mut Script, like: Like, waiting: &Waiting) -> String {
        let forms = self.forms();
        loop {
            let command = script.command(&forms);
            if like == Like::OneShard || !stores_over_what_somebody_waits_for(&command, waiting) {
                return command;
            }
        }
    }

    /// The forms of what is brought and taken away.
    fn forms(self) -> Vec<&'static str> {
        match self {
            Part::OneKey => [FORMS, FORMS_WITH_MORE, FORMS_FOR_ANY_KEY].concat(),
            Part::SeveralKeys => [FORMS, FORMS_WITH_MORE].concat(),
            // Then the element cannot be moved there.
            Part::OneMove => [FORMS, FORMS_WITH_MORE, &["SET {list} {word}"]].concat(),
            Part::OneElement => FORMS.to_vec(),
        }
    }

    /// The forms of the blocking commands.
    fn waits(self, waiting: &Waiting) -> Vec<&'static str> {
        let mut commands = waiting.values();
        let somebody_moves =
            commands.any(|command| command.starts_with("BLMOVE") || command.contains("PUSH"));
        match self {
            Part::OneMove if !somebody_moves => WAIT_TO_MOVE.to_vec(),
            Part::OneKey | Part::OneMove => WAIT_FOR_ONE_KEY.to_vec(),
            Part::SeveralKeys => [WAIT_FOR_ONE_KEY, WAIT_FOR_SEVERAL_KEYS].concat(),
            Part::OneElement => [
                WAIT_FOR_ONE_KEY,
                WAIT_FOR_SEVERAL_KEYS,
                WAIT_TO_MOVE,
                WAIT_TO_MOVE,
            ]
            .concat(),
        }
    }
}

/// Whether `command` stores its result at a key that somebody waits for. If there is something else at that
/// key, a list or a sorted set takes its place, and Redis does not notice that.
fn stores_over_what_somebody_waits_for(command: &str, waiting: &Waiting) -> bool {
    let words: Vec<&str> = command.split(' ').collect();
    let destination = match words[0] {
        "SORT" => words[words.len() - 1],
        name if name.ends_with("STORE") => words[1],
        _ => return false,
    };
    let mut waited_for = waiting.values().flat_map(|command| command.split(' '));
    waited_for.any(|word| word == destination)
}

/// One client in four works in the second database.
async fn choose_database(side: &mut Side, client: usize) {
    if client % 4 == 3 {
        side.clients[client].ask_well("SELECT 1").await;
    }
}

/// Close the connection of a client that waits, and have another one in its place. After that `left` of
/// them are waiting.
async fn replace(side: &mut Side, client: usize, port: u16, left: usize) {
    side.clients[client] = Client::connect(port).await;
    choose_database(side, client).await;
    side.watcher.until_waiting(left).await;
}

/// Send a blocking command, while `waiting` clients wait already. Returns the reply, or `None` if this one
/// has to wait too.
async fn begin(
    side: &mut Side,
    client: usize,
    command: &str,
    like: Like,
    waiting: usize,
) -> Option<Reply> {
    side.clients[client].send([command]).await;
    let looking = async {
        loop {
            if side.watcher.waiting().await == waiting + 1 {
                return None;
            }
            let reply = side.clients[client].value();
            if let Ok(reply) = tokio::time::timeout(Duration::from_millis(1), reply).await {
                return Some(reply);
            }
        }
    };
    let reply = tokio::time::timeout(DEADLINE, looking).await;
    let mut reply = reply.expect("a reply, or one more client that waits");
    if let Some(reply) = &mut reply {
        leave_out_what_may_differ(command, reply, like);
    }
    reply
}

/// Those of the `waiting` clients that do not wait any longer, and their replies. This is for the server
/// that others are compared with. It has only one thread for the data, so by the time it has replied to a
/// command, everybody who is served because of that has been served.
async fn served(side: &mut Side, waiting: &Waiting) -> BTreeMap<usize, Reply> {
    let left = side.watcher.waiting().await;
    let mut served = BTreeMap::new();
    for _ in left..waiting.len() {
        let mut replies = Vec::new();
        for (n, client) in side.clients.iter_mut().enumerate() {
            if waiting.contains_key(&n) && !served.contains_key(&n) {
                replies.push((n, Box::pin(client.value())));
            }
        }
        let first = poll_fn(|context| {
            for (n, reply) in &mut replies {
                if let Poll::Ready(reply) = reply.as_mut().poll(context) {
                    return Poll::Ready((*n, reply));
                }
            }
            Poll::Pending
        });
        let (client, reply) = first.await;
        served.insert(client, reply);
    }
    served
}

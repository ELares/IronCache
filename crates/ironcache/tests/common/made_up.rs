// SPDX-License-Identifier: MIT OR Apache-2.0
//! Made-up commands with several keys, to compare two servers. Whatever is sent to one goes to the other
//! too, and has to do the same there.

use super::{Client, Reply};
use std::collections::VecDeque;

/// What a server is compared with.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Like {
    /// IronCache with a single shard. There all the keys are together, and a command runs in one piece.
    OneShard,
    /// A real Redis 7.4.
    Redis,
}

/// Send `rounds` commands and transactions to the server at `port`, and the same ones to `other`, which it
/// is compared with. They have to give the same replies, and to have the same data all along.
///
/// The server gets them over `connections` different ones, so that they do not all come in at the same
/// shard.
pub async fn compare(
    like: Like,
    other: &mut Client,
    port: u16,
    connections: usize,
    seed: u64,
    rounds: usize,
) {
    let mut script = Script { state: seed, like };
    let mut clients = Vec::new();
    for _ in 0..connections {
        clients.push(Client::connect(port).await);
    }
    let mut latest = VecDeque::new();
    for round in 1..=rounds {
        let commands = script.next();
        let client = script.below(clients.len());
        let client = &mut clients[client];
        other.send(&commands).await;
        client.send(&commands).await;
        latest.push_back(commands.join("; "));
        if latest.len() > 25 {
            latest.pop_front();
        }
        let expected = replies(other, &commands, like).await;
        let found = replies(client, &commands, like).await;
        assert_eq!(found, expected, "seed {seed}, after\n{latest:#?}");
        if round % 25 == 0 {
            let expected = everything(other, like).await;
            let found = everything(client, like).await;
            let pairs = expected.iter().zip(&found);
            let different: Vec<_> = pairs
                .filter(|(expected, found)| expected != found)
                .collect();
            assert!(
                different.is_empty() && expected.len() == found.len(),
                "seed {seed}: {different:#?} after\n{latest:#?}"
            );
        }
    }
}

/// The replies to `commands`, each with its command. Those of a transaction follow its `+QUEUED`s.
async fn replies(client: &mut Client, commands: &[String], like: Like) -> Vec<(String, Reply)> {
    let mut replies = Vec::new();
    for command in commands {
        match client.value().await {
            Reply::Array(items) if command == "EXEC" => {
                assert_eq!(items.len(), commands.len() - 2, "{items:?}");
                replies.extend(commands[1..].iter().cloned().zip(items));
            }
            reply => replies.push((command.clone(), reply)),
        }
    }
    for (command, reply) in &mut replies {
        leave_out_what_may_differ(command, reply, like);
    }
    replies
}

fn leave_out_what_may_differ(command: &str, reply: &mut Reply, like: Like) {
    let is_one_of = |names: &[&str]| names.contains(&command.split(' ').next().unwrap());
    match reply {
        // After the error code come words for people. Not all of ours are those of Redis.
        Reply::One(text) if text.starts_with('-') && like == Like::Redis => {
            text.truncate(text.find(' ').unwrap_or(text.len()));
        }
        Reply::Array(items) if is_one_of(&["SMEMBERS", "SINTER", "SUNION", "SDIFF"]) => {
            items.sort_unstable();
        }
        // What is sorted here can be a set, and then it is up to the server what comes first.
        Reply::Array(items) if command.contains("BY nosort") && like == Like::Redis => {
            if command.contains("LIMIT") {
                let count = items.len();
                *reply = Reply::One(format!("{count} items"));
            } else {
                items.sort_unstable();
            }
        }
        // The clock may have moved on between the two servers.
        Reply::One(text) if is_one_of(&["TTL"]) => {
            let left: i64 = text[1..].parse().unwrap();
            *text = format!(":{}", (left + 100) / 200 * 200);
        }
        _ => {}
    }
}

/// Whether it is settled what `command` does in Redis 7.4, so that ours can be compared with it.
fn is_settled_in_redis(command: &str) -> bool {
    // With ALPHA it does not matter to Redis which of two elements with the same weight comes first.
    let any_order = command.starts_with("SORT")
        && command.contains(" ALPHA")
        && [" BY weight:*", " BY hash:*"]
            .iter()
            .any(|by| command.contains(by));
    // This leaves a HyperLogLog that is none any more. Ours says so right away, Redis when it notices.
    let breaks_it = command.starts_with("APPEND hll:");
    // If one of the keys holds the wrong type too, Redis says that, and ours says what else is wrong.
    let wrong_twice = command.starts_with("ZINTERSTORE")
        && ["WEIGHTS 1", " x", "AVG", "WITHSCORES"]
            .iter()
            .any(|end| command.ends_with(end));
    let is_newer = command.starts_with("MSETEX");
    !any_order && !breaks_it && !wrong_twice && !is_newer
}

/// The forms that a made-up command can have. `{...}` stands for a key or a value ([`Script::word`]), and
/// of `[a|b]` one is taken.
const FORMS: &[&str] = &[
    // They put something there, and take some of it away.
    "RPUSH {list} {element} {element} {element}",
    "LPUSH {list} {element} {word}",
    "RPUSH {list} {element} {element} {element} {element} {element} {element}",
    "SADD {set} {element} {element} {element} {element}",
    "SADD {set} {element} {word}",
    "ZADD {zset} {score} {element} {score} {element} {score} {element}",
    "ZADD {zset} {score} {word} {score} {element}",
    "SET {string} [{element}|{word}][| EX 5000]",
    "APPEND {string} {word}",
    "SETBIT {string} {element} 1",
    "PFADD {hll} {element} {element} {word}",
    "HSET {hash} field {element}",
    "MSET weight:1 {element} weight:2 {element} weight:3 {element} weight:4 {element} weight:5 {element}",
    "EXPIRE {any} 3000",
    "PERSIST {any}",
    "DEL {any}",
    // The same for each key.
    "[DEL|UNLINK|EXISTS|TOUCH] {any} {any}",
    "[EXISTS|TOUCH] {any} {any} {any} {any}",
    "MGET {string} {any} {string} {string}",
    "MSET {string} {element} {string} {word}",
    // All or none.
    "MSETNX {string} {element} {string} {word}",
    "MSETNX {any} {element} {any} {word} {any} {word}",
    "MSETEX 2 {string} {element} {string} {word}[| NX| XX][| EX 4000| PX 4000000| KEEPTTL| EXAT 1]",
    // From one to another.
    "RENAME[|NX] [{list} {list}|{set} {set}|{zset} {zset}|{string} {string}|{hll} {hll}|{any} {any}]",
    "COPY [{list} {list}|{set} {set}|{zset} {zset}|{any} {any}][| DB 1| DB 0][| REPLACE]",
    "SMOVE {set} {set} {element}",
    "SMOVE {set} {set} {element}",
    "LMOVE {list} {list} [LEFT|RIGHT] [LEFT|RIGHT]",
    "RPOPLPUSH {list} {list}",
    // The first that is there.
    "LMPOP 3 {list} {list} {list} [LEFT|RIGHT][| COUNT 2| COUNT 9]",
    "ZMPOP 3 {zset} {zset} {zset} [MIN|MAX][| COUNT 2| COUNT 9]",
    // All of them together.
    "[SINTER|SUNION|SDIFF] {set} {set}[| {set}]",
    "SINTERCARD 2 {set} {set}[| LIMIT 0| LIMIT 1]",
    "[SINTERSTORE|SUNIONSTORE|SDIFFSTORE] {set} {set} {set}[| {set}]",
    "[ZINTER|ZUNION] 2 {zset} [{zset}|{set}][| WEIGHTS 2 -1][| AGGREGATE MIN| AGGREGATE MAX][| WITHSCORES]",
    "ZDIFF 3 {zset} {zset} {set}[| WITHSCORES]",
    "ZINTERCARD 2 {zset} {zset}[| LIMIT 1]",
    "[ZINTERSTORE|ZUNIONSTORE] {zset} 2 {zset} {zset}[| WEIGHTS 0.5 3][| AGGREGATE MAX]",
    "ZDIFFSTORE {zset} 2 {zset} {zset}",
    "ZRANGESTORE {zset} {zset} [0 -1|1 3|-2 -1|5 2][| REV]",
    "ZRANGESTORE {zset} {zset} [-inf 3|(1 +inf] BYSCORE[| LIMIT 1 2]",
    "BITOP [AND|OR|XOR] {string} {string} {string}",
    "BITOP NOT {string} {string}",
    "PFCOUNT {hll} {hll} {hll}",
    "PFMERGE {hll} {hll} {hll}",
    // The keys that the patterns lead to can be anywhere.
    "SORT[|_RO] [{list}|{set}|{zset}] BY weight:*[| LIMIT 1 3][| DESC][| ALPHA][| GET # GET weight:*]",
    "SORT[|_RO] [{list}|{zset}] BY nosort[| LIMIT 0 2][| DESC] GET hash:*->field GET none",
    "SORT [{list}|{set}|{zset}][| ALPHA][| BY hash:*->field| BY nosort| BY weight:*][| GET weight:*] STORE {list}",
    "SORT [{list}|{set}|{zset}] ALPHA[| DESC] STORE {any}",
    "SWAPDB 0 1",
    // These make no sense.
    "RENAME {any}",
    "COPY {any} {any} DB 99",
    "COPY {any} {any} REPLACE NOW",
    "SMOVE {set} {set}",
    "LMOVE {list} {list} LEFT UP",
    "RPOPLPUSH {list} {list} LEFT",
    "LMPOP [0|x|3] {list} {list} LEFT",
    "LMPOP 2 {list} {list} [MIN|LEFT COUNT 0|LEFT COUNT]",
    "ZMPOP 2 {zset} {zset} [LEFT|MIN COUNT -1|MIN MAX]",
    "MSETNX {string} {word} {string}",
    "MSETEX [0|3|x] {string} {word} {string} {word}",
    "MSETEX 2 {string} {word} {string} {word} [NX XX|EX 0|EX x|EX 1 PX 1|EX|GET]",
    "SINTERCARD [0|3|x] {set} {set}",
    "SINTERCARD 2 {set} {set} LIMIT -1",
    "ZUNION [0|3|x] {zset} {zset}",
    "ZINTERSTORE {zset} 2 {zset} {zset} [WEIGHTS 1|WEIGHTS 1 x|AGGREGATE AVG|WITHSCORES]",
    "ZRANGESTORE {zset} {zset} [a b|0 -1 LIMIT 0 1|0 -1 BYSCORE BYLEX]",
    "BITOP [NOP {string} {string} {string}|NOT {string} {string} {string}]",
    "SORT[|_RO] {list} BY weight:*[ LIMIT 1| STORE| GET]",
    "SORT_RO {list} STORE {list}",
    "SWAPDB [0 99|x 1|0]",
];

/// These wait for something to arrive, but not in a transaction.
const FORMS_IN_MULTI: &[&str] = &[
    "[BLPOP|BRPOP] {list} {list} {list} 0",
    "[BZPOPMIN|BZPOPMAX] {zset} {zset} 0",
    "BLMPOP 0 2 {list} {list} [LEFT|RIGHT][| COUNT 3]",
    "BZMPOP 0 2 {zset} {zset} [MIN|MAX][| COUNT 3]",
    "BLMOVE {list} {list} [LEFT|RIGHT] [LEFT|RIGHT] 0",
    "BRPOPLPUSH {list} {list} 0",
    "SELECT [0|1]",
];

/// Keys are called `list:0`, `list:1` and so on. Most of them hold what their name says.
const KINDS: [&str; 6] = ["list", "set", "zset", "string", "hll", "hash"];

/// Makes up commands. With the same seed it makes up the same ones.
struct Script {
    state: u64,
    like: Like,
}

impl Script {
    /// The next number, below `limit`.
    fn below(&mut self, limit: usize) -> usize {
        // SplitMix64.
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        usize::try_from((mixed ^ (mixed >> 31)) % limit as u64).unwrap()
    }

    fn one_of<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }

    /// A key or a value of the kind that `name` says.
    fn word(&mut self, name: &str) -> String {
        match name {
            // Many are the same, so sets overlap. They are numbers, so they can be sorted and added up.
            "element" => self.below(12).to_string(),
            "word" => self.one_of(&["a", "b", "long-word", "-7", "2.5"]).into(),
            "score" => self.one_of(&["1", "2", "3", "-1.5", "+inf"]).into(),
            "any" => {
                let kind = self.one_of(&KINDS);
                self.word(kind)
            }
            // Now and then it is a key of another kind.
            kind if self.below(40) > 0 => format!("{kind}:{}", self.below(5)),
            _ => self.word("any"),
        }
    }

    /// Fill in `form`.
    fn fill(&mut self, mut form: &str) -> String {
        let mut command = String::new();
        while let Some(at) = form.find(['[', '{']) {
            command.push_str(&form[..at]);
            let close = if form[at..].starts_with('[') {
                ']'
            } else {
                '}'
            };
            let end = at + form[at..].find(close).expect("it is closed");
            let inner = &form[at + 1..end];
            if close == ']' {
                let choices: Vec<&str> = inner.split('|').collect();
                let choice = self.one_of(&choices);
                command.push_str(&self.fill(choice));
            } else {
                command.push_str(&self.word(inner));
            }
            form = &form[end + 1..];
        }
        command + form
    }

    /// A command that has one of `forms`.
    fn command(&mut self, forms: &[&str]) -> String {
        loop {
            let form = self.one_of(forms);
            let command = self.fill(form);
            if self.like == Like::OneShard || is_settled_in_redis(&command) {
                return command;
            }
        }
    }

    /// The next thing to send: a command, or a few of them in a transaction.
    fn next(&mut self) -> Vec<String> {
        if self.below(6) > 0 {
            return vec![self.command(FORMS)];
        }
        let mut commands = vec!["MULTI".to_owned()];
        for _ in 0..=self.below(5) {
            let forms = if self.below(3) > 0 {
                FORMS
            } else {
                FORMS_IN_MULTI
            };
            commands.push(self.command(forms));
        }
        commands.push("SELECT 0".to_owned());
        commands.push("EXEC".to_owned());
        commands
    }
}

/// Everything that is in the two databases: what is at each key, how it is stored, and until when.
async fn everything(client: &mut Client, like: Like) -> Vec<(String, Reply)> {
    let keys = KINDS
        .iter()
        .flat_map(|kind| (0..12).map(move |n| format!("{kind}:{n}")));
    let keys: Vec<String> = keys.collect();
    let mut found = Vec::new();
    for db in ["1", "0"] {
        client.ask(format!("SELECT {db}")).await;
        let types = keys.iter().map(|key| format!("TYPE {key}"));
        client.send(types).await;
        let mut commands = vec!["DBSIZE".to_owned()];
        for key in &keys {
            let kind = client.reply().await;
            commands.push(match kind.as_str() {
                "+none" => continue,
                "+string" => format!("GET {key}"),
                "+list" => format!("LRANGE {key} 0 -1"),
                "+set" => format!("SMEMBERS {key}"),
                "+zset" => format!("ZRANGE {key} 0 -1 WITHSCORES"),
                "+hash" => format!("HGET {key} field"),
                other => panic!("{key} is a {other}"),
            });
            // Ours need not store everything the way Redis does.
            if like == Like::OneShard {
                commands.push(format!("OBJECT ENCODING {key}"));
            }
            commands.push(format!("TTL {key}"));
        }
        client.send(&commands).await;
        found.extend(replies(client, &commands, like).await);
    }
    found
}

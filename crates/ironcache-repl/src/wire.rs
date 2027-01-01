// SPDX-License-Identifier: MIT OR Apache-2.0
//! What two nodes say to each other if the one copies the data of the other.
//!
//! Every [pair of shards](crate::pairing) has a connection of its own. The *target* opens it, the shard that
//! wants to have a copy. The *source* is the one that has the data.
//!
//! | from | what |
//! |---|---|
//! | target | a [`Preamble`]. It says which shard of the source has to take the connection |
//! | both | with `cluster_tls` the TLS handshake, and with a `cluster_secret` the proofs that both know it |
//! | target | a [`Hello`]: who it is, from whom it wants what, and what it has already |
//! | source | an [`Answer`] |
//! | target | only after [`Sends::Difference`]: `[length u64]`, and so many bytes of `[2]` `[db u32]` `[key]`: a changed key |
//! | source | `[1]` `[db u32]` `[length u64]` `[record]`: a key with its value |
//! | source | `[2]` `[db u32]` `[key]`: a key that is gone |
//! | source | `[3]` `[db u32]`: all keys of this database are gone |
//! | source | `[4]` `[position u64]` `[time u64]` `[deadline u64]`: with this the target has everything up to that change |
//! | source | `[5]` `[position u64]`: there is more to come, and the source is at that change |
//! | source | `[6]` `[db u32]` `[length u64]` `[part]`: a few elements of a collection. The others are as they were ([`crate::part`]) |
//! | target | `[1]` `[position u64]` `[time u64]` `[left u32]` `[contact u8]`: it has everything up to that change |
//!
//! The source sends a *unit*: some keys, and then the `[4]`, which completes it. The next unit does not begin
//! before the target has answered that. A target that applies a unit as a whole always has what was in the
//! shard at one moment. If there is nothing new, there is an empty unit every second, so that both know that
//! the other one is alive. During a long unit the target says once in a while where it is.
//!
//! **How old a copy is.** A target that stood still for a while finds what the source had sent before that, and nothing
//! tells it how long that was on its way. So it says with every `[1]` what time it is, by its own clock, and the source
//! sends the last such time back with `[4]` (0: there was none on this connection). The change was the last one at some later
//! time than that.
//!
//! **Keys whose time is up.** A target that wants everything also gets those, and hides them: what is sent can be from a while
//! ago, and if the key has got another deadline since, maybe only that is sent next. When the source removes one, it says
//! so, like with any other key. But when it was started again, it does not know which ones it has left out of what it has
//! loaded. So with every `[4]` it also says up to which deadline (in milliseconds since 1970) it has no key any more, and the
//! target removes those that it still has. 0: it does not know that at the moment.
//!
//! **Slots that move.** A node that copies slots because they are about to move to it also says with every `[1]` how many of
//! them still are. So the source knows whether the other node has heard of it when some have moved, and serves them. And it
//! says whether it has contact with the majority of the cluster.
//!
//! **Who is meant.** Nodes can move, and then another one may have the address. So a [`Hello`] and a question about what somebody
//! has also say for whom they are, and nobody else takes them for its own.
//!
//! **Questions.** A node may also want no copy, but something else. Then it sends [`Preamble::QUESTION`],
//! which is for no shard, and a [`Question`] in place of the [`Hello`]. The connection is over with the answer
//! ([`Has`], [`Objection`]).
//!
//! **What clients publish** is for those who listen on the other nodes, too. For that, a node keeps the connection of a
//! [`Question::Messages`] after the answer, which is [`GO_ON`]:
//!
//! | from | what |
//! |---|---|
//! | who has asked | `[1]` `[channel]` `[message]`: somebody has published this |
//! | who has asked | `[2]`: nobody has published anything for a second |
//! | the other one | `[1]`: it is still there. It says that every second |
//!
//! Numbers are little-endian. A key is its length as a u32 and then its bytes. A record is what a snapshot has
//! for a key, too ([`crate::kvcodec`]).
//!
//! **Another version.** The preamble has the newest version that the target understands, the answer has the one
//! that the source goes on with, which is the older one of both. A [`Hello`], an [`Answer`], a [`Question`] and the
//! answers to one begin with their length, and a later version may add something at the end of them. Everything else in
//! this table can only change with [`VERSION`].

use std::io::{self, Write};
use std::time::Duration;

use ironcache_env::Monotonic;
use ironcache_storage::UnixMillis;
use ironcache_store::{Entry, Kept, KvObj};

use crate::kvcodec::{RecordSource, decode_kvobj, record_len, write_entry};
use crate::part::{self, Part};
use crate::status::Point;

/// The version of the messages after the [`Answer`].
pub const VERSION: u16 = 1;

/// What a [`Preamble`] begins with.
const GREETING: [u8; 4] = *b"ICRP";

/// No [`Hello`], [`Answer`] or [`Question`] is longer than this, and no answer to one.
pub const LONGEST_BLOCK: u32 = 64 * 1024;

/// The number of slots of a cluster.
const SLOTS: u16 = 16 * 1024;

/// How long the length of a record is, and that of a part.
const LENGTH: usize = size_of::<u64>();

// What the source sends.
const PUT: u8 = 1;
const GONE: u8 = 2;
const EMPTIED: u8 = 3;
const COMPLETE: u8 = 4;
const PING: u8 = 5;
const PART: u8 = 6;

// What the target sends.
const ACK: u8 = 1;

// What the source sends first (`Sends`).
const EVERYTHING: u8 = 0;
const REST: u8 = 1;
const DIFFERENCE: u8 = 2;

// The kinds of questions.
const COPY_OF: u8 = 1;
const HAND_OVER: u8 = 2;
const MESSAGES: u8 = 3;

// What comes after the answer to a `Question::Messages`.
const PUBLISHED: u8 = 1;
const NOTHING: u8 = 2;

/// No request is longer than this, so no name of a channel is, and no message.
const LONGEST_WORD: u32 = 1024 * 1024 * 1024;

/// How the target begins a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Preamble {
    /// The newest version that it understands.
    pub version: u16,
    /// Which one of its shards this is for.
    pub target: u32,
    /// How many shards it has. 0: it only has a [`Question`].
    pub targets: u32,
    /// Which shard of the source it wants: number `k` of those that have keys for it
    /// ([`crate::pairing::Pairing::source`]). The number 0 is always there, so this works without knowing how
    /// many shards the source has.
    pub k: u32,
}

impl Preamble {
    /// Its length.
    pub const LEN: usize = 18;

    /// After this comes a [`Question`].
    pub const QUESTION: Self = Preamble {
        version: VERSION,
        target: 0,
        targets: 0,
        k: 0,
    };

    /// What it looks like.
    #[must_use]
    pub fn to_bytes(self) -> [u8; Self::LEN] {
        let mut bytes = [0; Self::LEN];
        bytes[..4].copy_from_slice(&GREETING);
        bytes[4..6].copy_from_slice(&self.version.to_le_bytes());
        let numbers = [self.target, self.targets, self.k];
        for (to, number) in bytes[6..].chunks_exact_mut(4).zip(numbers) {
            to.copy_from_slice(&number.to_le_bytes());
        }
        bytes
    }

    /// `None`: this is something else.
    #[must_use]
    pub fn from_bytes(bytes: [u8; Self::LEN]) -> Option<Self> {
        let source = &mut &bytes[..];
        if source.take_bytes(GREETING.len())? != GREETING {
            return None;
        }
        Some(Preamble {
            version: take_u16(source)?,
            target: source.take_u32()?,
            targets: source.take_u32()?,
            k: source.take_u32()?,
        })
    }
}

/// A set of slots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotSet(Box<[u8]>);

impl SlotSet {
    /// The slots are bits, the first one is the lowest bit of the first byte.
    const LEN: usize = SLOTS as usize / 8;

    /// Whether `slot` is in it.
    #[must_use]
    pub fn has(&self, slot: u16) -> bool {
        let byte = self.0.get(usize::from(slot / 8));
        byte.is_some_and(|&byte| byte & (1 << (slot % 8)) != 0)
    }

    /// All slots that are in it, in order.
    pub fn iter(&self) -> impl Iterator<Item = u16> + '_ {
        let bytes = (0_u16..).step_by(8).zip(&self.0);
        let bytes = bytes.filter(|&(_, &byte)| byte != 0);
        bytes.flat_map(|(first, byte)| {
            let bits = (0..8).filter(move |bit| byte & (1 << bit) != 0);
            bits.map(move |bit| first + bit)
        })
    }

    /// Whether there is no slot in it.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|&byte| byte == 0)
    }
}

impl FromIterator<u16> for SlotSet {
    fn from_iter<I: IntoIterator<Item = u16>>(slots: I) -> Self {
        let mut bytes = vec![0; Self::LEN];
        for slot in slots {
            if let Some(byte) = bytes.get_mut(usize::from(slot / 8)) {
                *byte |= 1 << (slot % 8);
            }
        }
        SlotSet(bytes.into())
    }
}

/// What the target wants to have a copy of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wants {
    /// Everything. It is a replica of the source.
    Everything,
    /// Slots that are about to move to it.
    Slots {
        /// These.
        slots: SlotSet,
        /// The greatest number that a move of one of them had when the copy began (`SlotMap::arriving_since`). If a move
        /// has a greater one, then it is another move, and the copy is no good for it.
        as_of: u64,
    },
}

/// What a source remembers about a target, so that they can go on after the connection has broken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    /// The run of the source, which is another one after every start ([`crate::status::new_run`]).
    pub run: u64,
    /// The number of the session in this run.
    pub number: u64,
}

/// So much a shard has of the shards of another node: everything that had changed in each of them up to some change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Past {
    /// The run of that node.
    run: u64,
    /// The numbers of the shards in ascending order, each with that change.
    shards: Vec<(u32, u64)>,
}

impl Past {
    /// `shards` are the numbers of all shards of the other node that have keys for this one, each with that change.
    #[must_use]
    pub fn new(run: u64, mut shards: Vec<(u32, u64)>) -> Self {
        shards.sort_unstable();
        Past { run, shards }
    }

    /// The run of that node.
    #[must_use]
    pub fn run(&self) -> u64 {
        self.run
    }

    /// So much memory the shards take.
    #[must_use]
    pub fn bytes(&self) -> usize {
        size_of_val(&*self.shards)
    }

    /// Write this to the end of `out`.
    pub fn put(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.run.to_le_bytes());
        out.extend_from_slice(&(self.shards.len() as u32).to_le_bytes());
        for (shard, position) in &self.shards {
            out.extend_from_slice(&shard.to_le_bytes());
            out.extend_from_slice(&position.to_le_bytes());
        }
    }

    /// Take one from the beginning of `source`. `None`: there is something else.
    pub fn take(source: &mut &[u8]) -> Option<Self> {
        let run = source.take_u64()?;
        let count = source.take_u32()?;
        let shards = (0..count).map(|_| Some((source.take_u32()?, source.take_u64()?)));
        Some(Past::new(run, shards.collect::<Option<_>>()?))
    }

    /// By now, the shard also has everything up to the change `position` of this one, if it is one of them.
    pub fn reach(&mut self, run: u64, shard: u32, position: u64) {
        let at = self.shards.binary_search_by_key(&shard, |&(own, _)| own);
        if let Some(at) = at.ok().filter(|_| self.run == run) {
            let own = &mut self.shards[at].1;
            *own = position.max(*own);
        }
    }

    /// Whether `other` has everything that this one has. That is only about those shards that have keys for both.
    #[must_use]
    pub fn is_within(&self, other: &Self) -> bool {
        let its = |shard| {
            let at = other.shards.binary_search_by_key(&shard, |&(its, _)| its);
            at.ok().map(|at| other.shards[at].1)
        };
        let both = self.shards.iter();
        let mut both = both.filter_map(|&(shard, own)| Some((own, its(shard)?)));
        let mut is_any = false;
        self.run == other.run
            && both.all(|(own, its)| {
                is_any = true;
                own <= its
            })
            && is_any
    }
}

/// Who the target is, and what it wants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    /// The [`Preamble`] once more. Now it is known who has sent it.
    pub preamble: Preamble,
    /// The id of the node.
    pub node: String,
    /// The id of the node that this is for.
    pub asked: String,
    /// How many databases it has.
    pub databases: u32,
    /// How many shards the source has, as far as it knows. 0: it does not know that yet.
    pub sources: u32,
    /// What it wants.
    pub wants: Wants,
    /// It has everything that this session has completed, and wants to go on with it.
    pub session: Option<Session>,
    /// How much it has of the source. If that one was started again, it may have less itself.
    pub has: Has,
    /// How much it has of the node that it was a replica of before, or still is. The source may have been one of the same
    /// node ([`Sends::Difference`]).
    pub past: Option<Past>,
}

impl Hello {
    /// What it looks like, with its length in front of it.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        block(|out| {
            out.extend_from_slice(&self.preamble.to_bytes());
            put_string(out, self.node.as_bytes());
            put_string(out, self.asked.as_bytes());
            out.extend_from_slice(&self.databases.to_le_bytes());
            out.extend_from_slice(&self.sources.to_le_bytes());
            match &self.wants {
                Wants::Everything => put_string(out, &[]),
                Wants::Slots { slots, as_of } => {
                    put_string(out, &[&*slots.0, &as_of.to_le_bytes()].concat());
                }
            }
            out.push(u8::from(self.session.is_some()));
            if let Some(session) = &self.session {
                put_session(out, session);
            }
            put_has(out, self.has);
            out.push(u8::from(self.past.is_some()));
            if let Some(past) = &self.past {
                past.put(out);
            }
        })
    }

    /// The same without the length. `None`: this is something else.
    #[must_use]
    pub fn from_bytes(mut bytes: &[u8]) -> Option<Self> {
        let source = &mut bytes;
        Some(Hello {
            preamble: Preamble::from_bytes(source.take_bytes(Preamble::LEN)?.try_into().ok()?)?,
            node: take_text(source)?,
            asked: take_text(source)?,
            databases: source.take_u32()?,
            sources: source.take_u32()?,
            wants: match source.take_string()? {
                [] => Wants::Everything,
                slots => {
                    let (slots, as_of) = slots.split_at_checked(SlotSet::LEN)?;
                    Wants::Slots {
                        slots: SlotSet(slots.into()),
                        as_of: u64::from_le_bytes(as_of.try_into().ok()?),
                    }
                }
            },
            session: match source.take_u8()? {
                0 => None,
                _ => Some(take_session(source)?),
            },
            has: take_has(source)?,
            past: match source.take_u8()? {
                0 => None,
                _ => Some(Past::take(source)?),
            },
        })
    }
}

/// What the source says to a [`Hello`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// The version that it goes on with.
    pub version: u16,
    /// How many shards it has.
    pub sources: u32,
    /// What comes next, or why nothing does.
    pub outcome: Result<Welcome, Refusal>,
}

/// The source sends what the target wants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Welcome {
    /// The target can go on with this if the connection breaks.
    pub session: Session,
    /// What comes first. After that comes what is new, again and again.
    pub sends: Sends,
}

/// What the source sends first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sends {
    /// Everything. The target begins from scratch.
    Everything,
    /// What the target does not have yet. This goes on with the session that it has asked for.
    Rest,
    /// What the two may have in different versions. Both were replicas of the same node ([`Hello::past`]), and the source had
    /// so much of it. For this, the target first sends the names of the keys that have changed there since.
    Difference(Past),
}

/// The source sends nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// The reason, for people.
    pub why: String,
    /// It has a place in the cluster, and does what belongs to it. After a start it takes a moment until a node knows
    /// that. For its replicas it is not there until then.
    pub is_up: bool,
}

impl Answer {
    /// What it looks like, with its length in front of it.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        block(|out| {
            out.extend_from_slice(&self.version.to_le_bytes());
            out.extend_from_slice(&self.sources.to_le_bytes());
            out.push(u8::from(self.outcome.is_ok()));
            match &self.outcome {
                Ok(welcome) => {
                    put_session(out, &welcome.session);
                    match &welcome.sends {
                        Sends::Everything => out.push(EVERYTHING),
                        Sends::Rest => out.push(REST),
                        Sends::Difference(past) => {
                            out.push(DIFFERENCE);
                            past.put(out);
                        }
                    }
                }
                Err(refusal) => {
                    put_string(out, refusal.why.as_bytes());
                    out.push(u8::from(refusal.is_up));
                }
            }
        })
    }

    /// The same without the length. `None`: this is something else.
    #[must_use]
    pub fn from_bytes(mut bytes: &[u8]) -> Option<Self> {
        let source = &mut bytes;
        Some(Answer {
            version: take_u16(source)?,
            sources: source.take_u32()?,
            outcome: match source.take_u8()? {
                0 => Err(Refusal {
                    why: take_text(source)?,
                    is_up: source.take_u8()? != 0,
                }),
                _ => Ok(Welcome {
                    session: take_session(source)?,
                    sends: match source.take_u8()? {
                        EVERYTHING => Sends::Everything,
                        REST => Sends::Rest,
                        DIFFERENCE => Sends::Difference(Past::take(source)?),
                        _ => return None,
                    },
                }),
            },
        })
    }
}

/// What a node wants to know from another one, or wants it to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Question {
    /// How much does the node `asked` have of the node `of`? [`Has`] is the answer. If this is another node, it says
    /// [`NOT_ME`].
    CopyOf {
        /// The id of the one.
        asked: String,
        /// The id of the other.
        of: String,
    },
    /// Will it give its place to this replica of it, as soon as that one has everything? If not, [`Objection`] is the
    /// answer. If it does, the replica hears that from the cluster, and closes the connection when it serves clients. If
    /// it closes the connection earlier, it does not want that any more.
    HandOver(String),
    /// May the node `from` send the node `asked` what its clients publish? If so, the answer is [`GO_ON`], and it comes on
    /// this connection ([`Published`]). If this is another node, or if it does not know `from`, it says [`NOT_ME`].
    Messages {
        /// The id of the one.
        asked: String,
        /// The id of the other.
        from: String,
    },
}

/// What a node says to a [`Question::CopyOf`] or [`Question::Messages`] that is for another one: nothing, with the length in
/// front of it.
pub const NOT_ME: [u8; 4] = [0; 4];

/// What a node says to a [`Question::Messages`] if they may come, with the length in front of it.
pub const GO_ON: [u8; 5] = [1, 0, 0, 0, 1];

/// What it says after that every second, so that the other one knows that it is still there.
pub const STILL_HERE: [u8; 1] = [1];

impl Question {
    /// What it looks like, with its length in front of it.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        block(|out| match self {
            Question::CopyOf { asked, of } => {
                out.push(COPY_OF);
                put_string(out, asked.as_bytes());
                put_string(out, of.as_bytes());
            }
            Question::HandOver(replica) => {
                out.push(HAND_OVER);
                put_string(out, replica.as_bytes());
            }
            Question::Messages { asked, from } => {
                out.push(MESSAGES);
                put_string(out, asked.as_bytes());
                put_string(out, from.as_bytes());
            }
        })
    }

    /// The same without the length. `None`: this is something else.
    #[must_use]
    pub fn from_bytes(mut bytes: &[u8]) -> Option<Self> {
        let source = &mut bytes;
        match source.take_u8()? {
            COPY_OF => Some(Question::CopyOf {
                asked: take_text(source)?,
                of: take_text(source)?,
            }),
            HAND_OVER => Some(Question::HandOver(take_text(source)?)),
            MESSAGES => Some(Question::Messages {
                asked: take_text(source)?,
                from: take_text(source)?,
            }),
            _ => None,
        }
    }
}

/// What a node hears from one that has asked [`Question::Messages`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Published<'a> {
    /// Somebody has published something there.
    Message {
        /// The name of the channel.
        channel: &'a [u8],
        /// What it is.
        message: &'a [u8],
    },
    /// Nobody has for a while. This is only to say that the node is there.
    Nothing,
}

impl<'a> Published<'a> {
    /// What it looks like.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        let Published::Message { channel, message } = self else {
            return vec![NOTHING];
        };
        let mut out = Vec::with_capacity(1 + 4 + channel.len() + 4 + message.len());
        out.push(PUBLISHED);
        put_string(&mut out, channel);
        put_string(&mut out, message);
        out
    }

    /// The next one, or `None` if it is not all there yet. Then `rest` stays as it is.
    ///
    /// # Errors
    ///
    /// Nobody knows what this is. There is no way to go on after that.
    pub fn take(rest: &mut &'a [u8]) -> io::Result<Option<Self>> {
        let mut after = *rest;
        let published = match after.take_u8() {
            Some(PUBLISHED) => {
                let Some(channel) = take_word(&mut after)? else {
                    return Ok(None);
                };
                let Some(message) = take_word(&mut after)? else {
                    return Ok(None);
                };
                Published::Message { channel, message }
            }
            Some(NOTHING) => Published::Nothing,
            Some(_) => return Err(unknown()),
            None => return Ok(None),
        };
        *rest = after;
        Ok(Some(published))
    }
}

/// `None`: it is not all there yet. That it is too long is certain before that.
fn take_word<'a>(rest: &mut &'a [u8]) -> io::Result<Option<&'a [u8]>> {
    let Some(len) = rest.take_u32() else {
        return Ok(None);
    };
    if len > LONGEST_WORD {
        return Err(unknown());
    }
    let Some((word, after)) = rest.split_at_checked(len as usize) else {
        return Ok(None);
    };
    *rest = after;
    Ok(Some(word))
}

/// So much a node has of another one ([`Question::CopyOf`], [`Hello::has`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Has {
    /// `None`: nothing, or not a complete copy.
    pub copy: Option<Point>,
    /// It is about to stop itself.
    pub is_leaving: bool,
}

impl Has {
    /// What it looks like, with its length in front of it.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        block(|out| put_has(out, self))
    }

    /// The same without the length. `None`: this is something else.
    #[must_use]
    pub fn from_bytes(mut bytes: &[u8]) -> Option<Self> {
        take_has(&mut bytes)
    }
}

fn put_has(out: &mut Vec<u8>, has: Has) {
    out.extend([has.is_leaving, has.copy.is_some()].map(u8::from));
    if let Some(Point { run, position }) = has.copy {
        out.extend_from_slice(&run.to_le_bytes());
        out.extend_from_slice(&position.to_le_bytes());
    }
}

fn take_has(source: &mut &[u8]) -> Option<Has> {
    let is_leaving = source.take_u8()? != 0;
    let copy = if source.take_u8()? != 0 {
        let (run, position) = (source.take_u64()?, source.take_u64()?);
        Some(Point { run, position })
    } else {
        None
    };
    Some(Has { copy, is_leaving })
}

/// Why a node does not do what another one wants ([`Question::HandOver`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Objection(pub String);

impl Objection {
    /// What it looks like, with its length in front of it.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        block(|out| put_string(out, self.0.as_bytes()))
    }

    /// The same without the length. `None`: this is something else.
    #[must_use]
    pub fn from_bytes(mut bytes: &[u8]) -> Option<Self> {
        take_text(&mut bytes).map(Objection)
    }
}

/// What `write` writes, with its length in front of it.
fn block(write: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut out = vec![0; 4];
    write(&mut out);
    let len = (out.len() - 4) as u32;
    out[..4].copy_from_slice(&len.to_le_bytes());
    out
}

fn put_string(out: &mut Vec<u8>, bytes: &[u8]) {
    // Nothing here is as long as 4 GiB: a request, and so a key, is not longer than 1 GiB.
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn put_session(out: &mut Vec<u8>, session: &Session) {
    out.extend_from_slice(&session.run.to_le_bytes());
    out.extend_from_slice(&session.number.to_le_bytes());
}

fn take_u16(source: &mut &[u8]) -> Option<u16> {
    let bytes = source.take_bytes(2)?.try_into().ok()?;
    Some(u16::from_le_bytes(bytes))
}

fn take_text(source: &mut &[u8]) -> Option<String> {
    let bytes = source.take_string()?;
    Some(String::from_utf8_lossy(bytes).into_owned())
}

fn take_session(source: &mut &[u8]) -> Option<Session> {
    Some(Session {
        run: source.take_u64()?,
        number: source.take_u64()?,
    })
}

/// Write to `out` what is at a key of the database `db`, piece by piece.
///
/// # Errors
///
/// Those of `out`, and those of [`record_len`] before anything is written.
pub fn put(out: &mut impl Write, db: u32, entry: &Entry) -> io::Result<()> {
    let len = record_len(entry)?;
    out.write_all(&[PUT])?;
    out.write_all(&db.to_le_bytes())?;
    out.write_all(&len.to_le_bytes())?;
    write_entry(out, entry)
}

/// Add to `out` what the elements with these `names` are `now` in the collection `entry` of the database `db`, for a target that
/// has all the others as they are now.
///
/// # Errors
///
/// If this is no hash, no set and no sorted set, or if a string in it is longer than 4 GiB.
pub fn part<'n>(
    out: &mut Vec<u8>,
    db: u32,
    entry: &Entry,
    names: impl Iterator<Item = &'n [u8]>,
    now: UnixMillis,
) -> io::Result<()> {
    put_part(out, db, |out| part::write(out, entry, names, now))
}

/// Add to `out` what is new in the list `entry` of the database `db`, for a target that has it as it was before, when it had
/// these elements that are `kept`, and others.
///
/// # Errors
///
/// If this is no list, or not the one that they are of, or if an element of it is longer than 4 GiB.
pub fn part_of_list(out: &mut Vec<u8>, db: u32, entry: &Entry, kept: Kept) -> io::Result<()> {
    put_part(out, db, |out| part::write_list(out, entry, kept))
}

fn put_part(
    out: &mut Vec<u8>,
    db: u32,
    write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>,
) -> io::Result<()> {
    begin(out, PART, db);
    let at = out.len();
    out.extend_from_slice(&[0; LENGTH]);
    write(out)?;
    let len = (out.len() - at - LENGTH) as u64;
    out[at..at + LENGTH].copy_from_slice(&len.to_le_bytes());
    Ok(())
}

/// Add to `out` that there is nothing at `key` in the database `db`.
pub fn gone(out: &mut Vec<u8>, db: u32, key: &[u8]) {
    begin(out, GONE, db);
    put_string(out, key);
}

/// The length of what [`gone`] adds.
#[must_use]
pub fn gone_len(key: &[u8]) -> usize {
    size_of::<u8>() + 2 * size_of::<u32>() + key.len()
}

/// Add to `out` that there is nothing in the database `db`.
pub fn emptied(out: &mut Vec<u8>, db: u32) {
    begin(out, EMPTIED, db);
}

/// Add to `out` that the target has everything up to the change `position` with this. It has said last that it is `after`
/// ([`Ack::time`]). There is no key here with an earlier deadline than `gone_before`.
pub fn complete(
    out: &mut Vec<u8>,
    position: u64,
    after: Monotonic,
    gone_before: Option<UnixMillis>,
) {
    out.push(COMPLETE);
    out.extend_from_slice(&position.to_le_bytes());
    out.extend_from_slice(&nanos(after).to_le_bytes());
    let gone_before = gone_before.map_or(0, |UnixMillis(before)| before);
    out.extend_from_slice(&gone_before.to_le_bytes());
}

/// Add to `out` that there is more to come, and that the source is at the change `position`.
pub fn ping(out: &mut Vec<u8>, position: u64) {
    out.push(PING);
    out.extend_from_slice(&position.to_le_bytes());
}

fn begin(out: &mut Vec<u8>, tag: u8, db: u32) {
    out.push(tag);
    out.extend_from_slice(&db.to_le_bytes());
}

/// What the target says once in a while.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ack {
    /// It has everything up to this change.
    pub position: u64,
    /// The time by its own clock. The source does not know what that means, but it sends it back
    /// ([`Message::Complete`]).
    pub time: Monotonic,
    /// How many of the slots that it copies ([`Wants::Slots`]) are still about to move to its node, as far as that one
    /// knows. It serves the others itself by now, or they stay where they are.
    pub left: u32,
    /// Its node has just been in contact with the majority of the cluster. If not, nobody may give anything to it now: it
    /// might not hear of that.
    pub is_in_contact: bool,
}

impl Ack {
    /// Its length.
    pub const LEN: usize = 22;

    /// Nothing has come yet.
    pub const NONE: Self = Ack {
        position: 0,
        time: Monotonic::ZERO,
        left: u32::MAX,
        is_in_contact: false,
    };

    /// What it looks like.
    #[must_use]
    pub fn to_bytes(self) -> [u8; Self::LEN] {
        let mut bytes = [ACK; Self::LEN];
        bytes[1..9].copy_from_slice(&self.position.to_le_bytes());
        bytes[9..17].copy_from_slice(&nanos(self.time).to_le_bytes());
        bytes[17..21].copy_from_slice(&self.left.to_le_bytes());
        bytes[21] = self.is_in_contact.into();
        bytes
    }

    /// `None`: this is something else.
    #[must_use]
    pub fn from_bytes(bytes: [u8; Self::LEN]) -> Option<Self> {
        let mut rest = &bytes[..];
        rest.take_u8().filter(|&tag| tag == ACK)?;
        Some(Ack {
            position: rest.take_u64()?,
            time: time(rest.take_u64()?),
            left: rest.take_u32()?,
            is_in_contact: rest.take_u8()? == 1,
        })
    }
}

fn nanos(at: Monotonic) -> u64 {
    u64::try_from(at.since_origin().as_nanos()).unwrap_or(u64::MAX)
}

fn time(nanos: u64) -> Monotonic {
    Monotonic::from_since_origin(Duration::from_nanos(nanos))
}

/// What the source sends after its [`Answer`].
#[derive(Debug)]
pub enum Message {
    /// Something in its copy is not the same any more.
    Change(Change),
    /// The unit is over ([`complete`]).
    Complete {
        /// The target has everything up to this change.
        position: u64,
        /// That was the last change at some later time than this, by the clock of the target ([`Ack::time`]).
        after: Monotonic,
        /// There is no key with an earlier deadline at the source.
        gone_before: Option<UnixMillis>,
    },
    /// It is not over yet ([`ping`]).
    Ping(u64),
}

/// What is new in a copy.
#[derive(Debug)]
pub enum Change {
    /// This is at a key of this database now ([`put`]).
    Put(u32, KvObj),
    /// There is nothing at this key of this database now ([`gone`]).
    Gone(u32, Box<[u8]>),
    /// There is nothing in this database now ([`emptied`]).
    Emptied(u32),
    /// A few elements of a collection of this database are something else now ([`part`]).
    Part(u32, Part),
}

impl Change {
    /// The database.
    #[must_use]
    pub fn db(&self) -> u32 {
        match self {
            Change::Put(db, _)
            | Change::Gone(db, _)
            | Change::Emptied(db)
            | Change::Part(db, _) => *db,
        }
    }
}

/// Puts together the messages of the source, which come in pieces of any size.
#[derive(Debug, Default)]
pub struct Decoder {
    bytes: Vec<u8>,
    /// Those before this place are done with.
    at: usize,
    /// How long all messages were up to there.
    taken: u64,
}

impl Decoder {
    /// There is always room for so many bytes at once.
    const ROOM: usize = 64 * 1024;

    /// What comes next has to be added to this.
    pub fn room(&mut self) -> &mut Vec<u8> {
        // What is left is the beginning of one message.
        self.bytes.drain(..self.at);
        self.at = 0;
        if self.bytes.len() < Self::ROOM && self.bytes.capacity() > 16 * Self::ROOM {
            // There was a large one before it.
            self.bytes.shrink_to(2 * Self::ROOM);
        }
        self.bytes.reserve(Self::ROOM);
        &mut self.bytes
    }

    /// The next message, or `None` if it is not all there yet.
    ///
    /// # Errors
    ///
    /// Nobody knows what this is. There is no way to go on after that.
    pub fn message(&mut self) -> io::Result<Option<Message>> {
        let mut rest = &self.bytes[self.at..];
        let before = rest.len();
        let message = take_message(&mut rest)?;
        if message.is_some() {
            let len = before - rest.len();
            self.at += len;
            self.taken += len as u64;
        }
        Ok(message)
    }

    /// How many bytes all messages had so far.
    #[must_use]
    pub fn taken(&self) -> u64 {
        self.taken
    }
}

fn take_message(rest: &mut &[u8]) -> io::Result<Option<Message>> {
    let Some(tag) = rest.take_u8() else {
        return Ok(None);
    };
    Ok(match tag {
        PUT => {
            let Some((db, record)) = take_record(rest) else {
                return Ok(None);
            };
            let object = decode_kvobj(record).ok_or_else(unknown)?;
            Some(Message::Change(Change::Put(db, object)))
        }
        GONE => take_gone(rest).map(Message::Change),
        EMPTIED => {
            let db = rest.take_u32();
            db.map(|db| Message::Change(Change::Emptied(db)))
        }
        COMPLETE => take_complete(rest),
        PING => rest.take_u64().map(Message::Ping),
        PART => {
            let Some((db, part)) = take_record(rest) else {
                return Ok(None);
            };
            let part = Part::read(part).ok_or_else(unknown)?;
            Some(Message::Change(Change::Part(db, part)))
        }
        _ => return Err(unknown()),
    })
}

fn take_complete(rest: &mut &[u8]) -> Option<Message> {
    let (position, after) = (rest.take_u64()?, rest.take_u64()?);
    let gone_before = rest.take_u64()?;
    Some(Message::Complete {
        position,
        after: time(after),
        gone_before: (gone_before > 0).then_some(UnixMillis(gone_before)),
    })
}

fn take_record<'a>(rest: &mut &'a [u8]) -> Option<(u32, &'a [u8])> {
    let db = rest.take_u32()?;
    let len = usize::try_from(rest.take_u64()?).ok()?;
    let (record, after) = rest.split_at_checked(len)?;
    *rest = after;
    Some((db, record))
}

fn take_gone(rest: &mut &[u8]) -> Option<Change> {
    let db = rest.take_u32()?;
    Some(Change::Gone(db, rest.take_string()?.into()))
}

fn unknown() -> io::Error {
    let why = "the other node has sent something that this version does not know";
    io::Error::new(io::ErrorKind::InvalidData, why)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kvcodec::encode_kvobj;
    use ironcache_storage::{EncodingThresholds, NewValueOwned};
    use ironcache_store::ShardStore;

    fn hello(wants: Wants, session: Option<Session>) -> Hello {
        Hello {
            preamble: Preamble {
                version: VERSION,
                target: 3,
                targets: 8,
                k: 1,
            },
            node: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            asked: "the one with the data".to_owned(),
            databases: 16,
            sources: 4,
            wants,
            session,
            has: NOTHING,
            past: None,
        }
    }

    fn past(run: u64, shards: &[(u32, u64)]) -> Past {
        Past::new(run, shards.to_vec())
    }

    const NOTHING: Has = Has {
        copy: None,
        is_leaving: false,
    };

    fn session() -> Session {
        Session {
            run: 0xf00d,
            number: 1 << 40,
        }
    }

    #[test]
    fn a_connection_begins_as_it_always_has() {
        let preamble = Preamble {
            version: 0x0201,
            target: 3,
            targets: 0x0a0b,
            k: 5,
        };
        let bytes = *b"ICRP\x01\x02\x03\0\0\0\x0b\x0a\0\0\x05\0\0\0";
        assert_eq!(preamble.to_bytes(), bytes);
        assert_eq!(Preamble::from_bytes(bytes), Some(preamble));
        assert_eq!(Preamble::from_bytes(*b"PING\r\nPING\r\nPING\r\n"), None);
        let question = Preamble::QUESTION;
        assert_eq!(Preamble::from_bytes(question.to_bytes()), Some(question));
    }

    #[test]
    fn who_a_target_is_and_what_it_gets_come_through() {
        let slots = [0, 7, 8, 16_383].into_iter().collect();
        let as_of = 1 << 33;
        let copy = Point {
            run: 1 << 60,
            position: 5,
        };
        let has = Has {
            copy: Some(copy),
            is_leaving: true,
        };
        let hellos = [
            hello(Wants::Everything, None),
            Hello {
                has,
                ..hello(Wants::Everything, Some(session()))
            },
            Hello {
                past: Some(past(1 << 60, &[(3, 7), (1, u64::MAX)])),
                ..hello(Wants::Everything, None)
            },
            hello(Wants::Slots { slots, as_of }, Some(session())),
        ];
        for hello in hellos {
            let bytes = hello.to_bytes();
            let (len, block) = bytes.split_first_chunk().unwrap();
            assert_eq!(u32::from_le_bytes(*len) as usize, block.len());
            assert!(block.len() < LONGEST_BLOCK as usize);
            assert_eq!(Hello::from_bytes(block).as_ref(), Some(&hello));
            // A later version may say more.
            let more = [block, b"more"].concat();
            assert_eq!(Hello::from_bytes(&more).as_ref(), Some(&hello));
            for len in 0..block.len() {
                assert_eq!(Hello::from_bytes(&block[..len]), None, "{len}");
            }
        }
        let welcome = |sends| {
            let session = session();
            Ok(Welcome { session, sends })
        };
        let its = past(5, &[(0, 1 << 40)]);
        let welcomed = [Sends::Everything, Sends::Rest, Sends::Difference(its)].map(welcome);
        let refusal = |is_up| Refusal {
            why: "no".to_owned(),
            is_up,
        };
        let refused = [true, false].map(|is_up| Err(refusal(is_up)));
        for outcome in welcomed.into_iter().chain(refused) {
            let answer = Answer {
                version: VERSION,
                sources: 4,
                outcome,
            };
            let bytes = answer.to_bytes();
            let block = &bytes[4..];
            assert_eq!(Answer::from_bytes(block).as_ref(), Some(&answer));
            for len in 0..block.len() {
                assert_eq!(Answer::from_bytes(&block[..len]), None, "{len}");
            }
        }
        // The last byte says what comes first, and nobody knows this.
        let welcome = welcome(Sends::Rest);
        let (version, sources, outcome) = (VERSION, 4, welcome);
        let answer = Answer {
            version,
            sources,
            outcome,
        };
        let mut unknown = answer.to_bytes()[4..].to_vec();
        *unknown.last_mut().unwrap() = 9;
        assert_eq!(Answer::from_bytes(&unknown), None);
    }

    #[test]
    fn a_past_is_within_another_one_that_has_all_of_it() {
        let own = past(7, &[(2, 9), (0, 5)]);
        let is_within = |run, shards: &[(u32, u64)]| own.is_within(&past(run, shards));
        assert!(is_within(7, &[(0, 5), (2, 9)]));
        assert!(is_within(7, &[(2, 10), (0, 6)]));
        assert!(!is_within(7, &[(0, 4), (2, 10)]));
        assert!(!is_within(7, &[(0, 5), (2, 8)]));
        assert!(!is_within(8, &[(0, 5), (2, 9)]), "that is another node");
        // It does not matter what only one of them has keys of.
        assert!(is_within(7, &[(1, 0), (2, 9)]));
        assert!(!is_within(7, &[(1, 100), (3, 100)]));
        assert!(!is_within(7, &[]));
    }

    #[test]
    fn a_shard_can_get_more_of_one_shard_alone() {
        let mut own = past(7, &[(0, 5), (2, 9)]);
        own.reach(7, 2, 11);
        assert_eq!(own, past(7, &[(0, 5), (2, 11)]));
        own.reach(7, 0, 4);
        own.reach(7, 1, 20);
        own.reach(8, 2, 20);
        assert_eq!(own, past(7, &[(0, 5), (2, 11)]));
    }

    #[test]
    fn questions_and_their_answers_come_through() {
        let (id, other) = (|| "0123456789abcdef".to_owned(), || "abc".to_owned());
        let (of, from) = (other(), other());
        for question in [
            Question::CopyOf { asked: id(), of },
            Question::HandOver(id()),
            Question::Messages { asked: id(), from },
        ] {
            let bytes = question.to_bytes();
            let block = &bytes[4..];
            assert_eq!(Question::from_bytes(block), Some(question));
            for len in 0..block.len() {
                assert_eq!(Question::from_bytes(&block[..len]), None, "{len}");
            }
        }
        assert_eq!(Question::from_bytes(b"\x04what is this?"), None);

        for answer in [&NOT_ME[..], &GO_ON] {
            let (len, block) = answer.split_first_chunk().unwrap();
            assert_eq!(u32::from_le_bytes(*len) as usize, block.len());
            assert_eq!(Has::from_bytes(block), None);
        }
        assert_ne!(NOT_ME[..], GO_ON);
        let (run, position) = (1 << 60, 5);
        let copies = [(None, true), (Some(Point { run, position }), false)];
        for (copy, is_leaving) in copies {
            let has = Has { copy, is_leaving };
            let bytes = has.to_bytes();
            let block = &bytes[4..];
            assert_eq!(Has::from_bytes(block), Some(has));
            for len in 0..block.len() {
                assert_eq!(Has::from_bytes(&block[..len]), None, "{len}");
            }
        }

        let objection = Objection("it has changed its mind".to_owned());
        let bytes = objection.to_bytes();
        let block = &bytes[4..];
        assert_eq!(Objection::from_bytes(block), Some(objection));
        for len in 0..block.len() {
            assert_eq!(Objection::from_bytes(&block[..len]), None, "{len}");
        }
    }

    #[test]
    fn what_clients_publish_comes_through_in_pieces() {
        let message = |channel, message| Published::Message { channel, message };
        let long = vec![b'x'; 100_000];
        let all = [
            message(b"news", b"one"),
            Published::Nothing,
            message(b"", b""),
            message(b"news", &long),
        ];
        let bytes = all.map(Published::to_bytes).concat();

        let mut rest = &bytes[..];
        for published in all {
            let len = published.to_bytes().len();
            for len in [0, 1, 4, 5, len / 2, len - 1] {
                let mut part = &rest[..len.min(published.to_bytes().len() - 1)];
                let before = part;
                assert_eq!(Published::take(&mut part).unwrap(), None, "{len}");
                assert_eq!(part, before);
            }
            assert_eq!(Published::take(&mut rest).unwrap(), Some(published));
        }
        assert!(rest.is_empty());

        // Nobody waits for the rest of these.
        let too_long = [&[1][..], &(LONGEST_WORD + 1).to_le_bytes()].concat();
        for unknown in [&b"\x03"[..], b"\x00", &too_long] {
            assert!(Published::take(&mut &unknown[..]).is_err());
        }
        let longest = [&[1][..], &LONGEST_WORD.to_le_bytes()].concat();
        assert_eq!(Published::take(&mut &longest[..]).unwrap(), None);
    }

    #[test]
    fn a_set_has_the_slots_that_were_put_into_it() {
        let slots: SlotSet = [16_383, 5, 5, 8, 16_384].into_iter().collect();
        assert_eq!(slots.iter().collect::<Vec<_>>(), [5, 8, 16_383]);
        assert!(slots.has(8) && !slots.has(9) && !slots.has(16_384));
        assert!(!slots.is_empty());
        assert!(SlotSet::from_iter([]).is_empty());
    }

    /// One of each kind of message, and what they say.
    fn messages() -> (Vec<u8>, Vec<String>) {
        let mut store = ShardStore::new(1);
        let limits = EncodingThresholds::defaults();
        let bytes = |text: &str| text.as_bytes().to_vec();
        let elements = (0..200)
            .map(|i| format!("element {i}").into_bytes())
            .collect();
        let values = [
            NewValueOwned::Bytes(bytes("a value").into()),
            NewValueOwned::Bytes(vec![b'x'; 100_000].into()),
            NewValueOwned::Int(-5),
            NewValueOwned::list(elements),
            NewValueOwned::set(vec![bytes("one"), bytes("two")]),
        ];
        let (mut out, mut expected) = (Vec::new(), Vec::new());
        for (i, value) in (0_u64..).zip(values) {
            let key = format!("key {i}");
            let deadline = (i % 2 == 0).then_some(UnixMillis(1000 + i));
            let object = KvObj::from_new_owned(key.as_bytes(), value, deadline, &limits);
            expected.push(format!("put {i} {:?}", encode_kvobj(&object)));
            store.insert_object(0, object);
            put(&mut out, i as u32, store.peek(0, key.as_bytes()).unwrap()).unwrap();
        }
        // The last one of them is a set.
        let (set, mut bytes) = (store.peek(0, b"key 4").unwrap(), Vec::new());
        let names = || [&b"two"[..], b"three"].into_iter();
        let now = UnixMillis(5);
        part(&mut out, 6, set, names(), now).unwrap();
        part::write(&mut bytes, set, names(), now).unwrap();
        expected.push(format!("part 6 {:?}", Part::read(&bytes).unwrap()));
        let list = ["one", "two", "three"].map(Vec::from).into();
        let list = KvObj::from_new_owned(b"list", NewValueOwned::list(list), None, &limits);
        store.insert_object(0, list);
        let (list, mut bytes) = (store.peek(0, b"list").unwrap(), Vec::new());
        let kept = Kept {
            count: 1,
            gone: [4, 5],
            new: [1, 1],
        };
        part_of_list(&mut out, 6, list, kept).unwrap();
        part::write_list(&mut bytes, list, kept).unwrap();
        expected.push(format!("part 6 {:?}", Part::read(&bytes).unwrap()));
        gone(&mut out, 7, b"a key");
        gone(&mut out, 8, b"");
        emptied(&mut out, 9);
        ping(&mut out, 1 << 33);
        complete(&mut out, u64::MAX, time(12), Some(UnixMillis(34)));
        complete(&mut out, 1, time(2), None);
        let others = [
            "gone 7 a key",
            "gone 8 ",
            "emptied 9",
            "ping 8589934592",
            "complete 18446744073709551615 after 12, nothing before Some(UnixMillis(34))",
            "complete 1 after 2, nothing before None",
        ];
        expected.extend(others.map(str::to_owned));
        (out, expected)
    }

    fn text(message: &Message) -> String {
        match message {
            Message::Change(change) => {
                let db = change.db();
                match change {
                    Change::Put(_, object) => format!("put {db} {:?}", encode_kvobj(object)),
                    Change::Gone(_, key) => format!("gone {db} {}", String::from_utf8_lossy(key)),
                    Change::Emptied(_) => format!("emptied {db}"),
                    Change::Part(_, part) => format!("part {db} {part:?}"),
                }
            }
            Message::Complete {
                position,
                after,
                gone_before,
            } => {
                let after = nanos(*after);
                format!("complete {position} after {after}, nothing before {gone_before:?}")
            }
            Message::Ping(position) => format!("ping {position}"),
        }
    }

    #[test]
    fn messages_come_through_in_pieces_of_any_size() {
        let (bytes, expected) = messages();
        for size in [1, 7, 1000, 70_000, bytes.len()] {
            let mut decoder = Decoder::default();
            let mut found = Vec::new();
            for piece in bytes.chunks(size) {
                decoder.room().extend_from_slice(piece);
                while let Some(message) = decoder.message().unwrap() {
                    found.push(text(&message));
                }
            }
            assert!(found == expected, "in pieces of {size} bytes");
            assert_eq!(decoder.taken(), bytes.len() as u64);
            assert!(decoder.room().is_empty());
        }
    }

    #[test]
    fn what_nobody_knows_is_an_error() {
        // Another kind of message, a record that is none, and a part that is none.
        let [record, part] = [PUT, PART].map(|tag| {
            let mut wrong = vec![tag, 0, 0, 0, 0];
            wrong.extend_from_slice(&3_u64.to_le_bytes());
            wrong.extend_from_slice(b"???");
            wrong
        });
        for bytes in [&[7][..], &[0][..], &record, &part] {
            let mut decoder = Decoder::default();
            complete(decoder.room(), 1, time(2), Some(UnixMillis(3)));
            decoder.room().extend_from_slice(bytes);
            let first = decoder.message().unwrap().unwrap();
            let expected = "complete 1 after 2, nothing before Some(UnixMillis(3))";
            assert_eq!(text(&first), expected);
            let error = decoder.message().unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn the_target_says_where_it_is() {
        for (position, nanos) in [(0, 0), (1, 2), (u64::MAX, u64::MAX - 1)] {
            let time = time(nanos);
            let left = position as u32;
            let ack = Ack {
                position,
                time,
                left,
                is_in_contact: position == 1,
            };
            assert_eq!(Ack::from_bytes(ack.to_bytes()), Some(ack));
        }
        assert_eq!(Ack::from_bytes([0; Ack::LEN]), None);
    }
}

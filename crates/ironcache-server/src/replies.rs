// SPDX-License-Identifier: MIT OR Apache-2.0
//! The replies to the commands of a transaction, until the client has got them (TRANSACTIONS.md).
//!
//! Together they are the reply to its `EXEC`. So all commands have run before the client is sent the first one, and how
//! much memory the replies take until then is up to the client: a short command can have a very long reply.
//!
//! - While the commands run, their replies are counted ([`Allowance`]). If they are more than `output-buffer-limit`
//!   allows, no more of them is kept. All commands run nevertheless, because nothing of a transaction is taken back. Then
//!   the connection is closed, like that of any client that there is too much for.
//! - After that, the replies go out in portions ([`Rest`]). What is on its way to the client is not here any more, so that
//!   they are in memory only once.

use crate::ConnState;
use bytes::Bytes;
use ironcache_protocol::{
    ErrorCode, ProtoVersion, Value, encode, encode_bulk_len_prefix, encode_to_vec,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// How much memory the replies to the commands of one transaction may take. Every shard that runs a part of it has a clone
/// of this, and all of them count together.
#[derive(Debug, Clone)]
pub struct Allowance {
    limit: u64,
    taken: Arc<AtomicU64>,
}

impl Allowance {
    /// `limit` bytes, or as many as it takes if that is 0 (`output-buffer-limit`).
    #[must_use]
    pub fn new(limit: u64) -> Self {
        Allowance {
            limit: if limit == 0 { u64::MAX } else { limit },
            taken: Arc::default(),
        }
    }

    /// Returns what to keep of the reply to a command until the client gets it, which has the protocol `proto` now. If the
    /// next command changes that, it does not change the form of this reply any more.
    ///
    /// Once there is too much, that is nothing.
    #[must_use]
    pub fn keep(&self, reply: Value, proto: ProtoVersion) -> Value {
        let reply = match reply {
            // These have the same form under both protocols.
            Value::SimpleString(_)
            | Value::Error(_)
            | Value::Integer(_)
            | Value::BulkString(Some(_))
            | Value::Encoded(_) => reply,
            // A reply with many values in it takes much less memory like this.
            _ => Value::Encoded(encode_to_vec(&reply, proto).into_boxed_slice().into()),
        };
        let bytes = size(&reply) as u64;
        let before = self.taken.fetch_add(bytes, Ordering::Relaxed);
        if before.saturating_add(bytes) > self.limit {
            Value::Null
        } else {
            reply
        }
    }

    /// The reply to the `EXEC` of `conn`: all commands have run, and `replies` is what was kept of theirs.
    ///
    /// If that is not everything, there is no reply, and the connection has to be closed ([`Rest::is_too_much`]). An
    /// error would tell the client that nothing has happened.
    #[must_use]
    pub fn reply_to_exec(&self, conn: &mut ConnState, replies: Vec<Value>) -> Value {
        let taken = self.taken.load(Ordering::Relaxed);
        if taken <= self.limit {
            return Value::Array(Some(replies));
        }
        conn.rest = Rest {
            bytes: usize::try_from(taken).unwrap_or(usize::MAX),
            is_too_much: true,
            ..Rest::default()
        };
        Value::Encoded(Bytes::new())
    }
}

/// How many bytes of data this reply has, which was kept. Those that say nothing about it are short, and there is one of
/// them for each command at most, so that they never take more than the commands did.
fn size(reply: &Value) -> usize {
    match reply {
        Value::Encoded(data) | Value::BulkString(Some(data)) => data.len(),
        _ => 0,
    }
}

/// What a client has not been sent yet of the replies to its transaction.
#[derive(Debug, Clone, Default)]
pub struct Rest {
    replies: std::vec::IntoIter<Value>,
    /// What is left of the reply before those. It was too long for the last portion.
    cut: Bytes,
    /// What comes behind that.
    end: &'static [u8],
    /// How many bytes of data there are in all of this.
    bytes: usize,
    is_too_much: bool,
}

impl Rest {
    /// The replies to all commands of a transaction, which [`Allowance::keep`] has returned. The client gets them as one
    /// array, and that begins in `out`.
    #[must_use]
    pub fn begin(replies: Vec<Value>, out: &mut Vec<u8>) -> Self {
        out.extend_from_slice(format!("*{}\r\n", replies.len()).as_bytes());
        Rest {
            bytes: replies.iter().map(size).sum(),
            replies: replies.into_iter(),
            ..Rest::default()
        }
    }

    /// The errors among the replies, as long as the client has not been sent any of them.
    pub fn errors(&self) -> impl Iterator<Item = ErrorCode> {
        self.replies
            .as_slice()
            .iter()
            .filter_map(|reply| match reply {
                Value::Error(error) => Some(error.code()),
                Value::Encoded(reply) => ErrorCode::of(reply),
                _ => None,
            })
    }

    /// Put more of them behind what is in `out`, until that has a length of about `enough`.
    pub fn put_next(&mut self, out: &mut Vec<u8>, enough: usize) {
        while out.len() < enough {
            let room = enough - out.len();
            if !self.cut.is_empty() {
                let part = self.cut.split_to(room.min(self.cut.len()));
                self.bytes = self.bytes.saturating_sub(part.len());
                out.extend_from_slice(&part);
                if self.cut.is_empty() {
                    out.extend_from_slice(self.end);
                }
                continue;
            }
            match self.replies.next() {
                Some(Value::BulkString(Some(data))) if data.len() > room => {
                    encode_bulk_len_prefix(out, data.len());
                    self.cut = data;
                    self.end = b"\r\n";
                }
                Some(Value::Encoded(reply)) if reply.len() > room => {
                    self.cut = reply;
                    self.end = b"";
                }
                Some(reply) => {
                    self.bytes = self.bytes.saturating_sub(size(&reply));
                    // It has the same form under both of them.
                    encode(out, &reply, ProtoVersion::default());
                }
                None => break,
            }
        }
        if self.is_empty() {
            // This also gives back the memory of the list.
            *self = Rest::default();
        }
    }

    /// Whether the client has been sent everything, or is about to be.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cut.is_empty() && self.replies.as_slice().is_empty()
    }

    /// How many bytes of data the client has not been sent yet.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether there was too much to keep ([`Allowance`]). Then this is empty, and [`Self::bytes`] tells how much it would
    /// have been.
    #[must_use]
    pub fn is_too_much(&self) -> bool {
        self.is_too_much
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ProtoVersion::{Resp2, Resp3};
    use ironcache_protocol::ErrorReply;

    fn text(length: usize) -> Value {
        Value::bulk(vec![b'x'; length])
    }

    /// A reply of every kind. Some are long, and some have nothing in them.
    fn one_of_each() -> Vec<Value> {
        let some = || vec![text(3), Value::Null, Value::Integer(1)];
        let pairs = || vec![(text(1), Value::Double(1.5)), (text(2), Value::Null)];
        vec![
            Value::ok(),
            Value::error(ErrorReply::wrong_type()),
            Value::Integer(-1),
            text(5),
            text(0),
            text(1000),
            Value::BulkString(None),
            Value::Null,
            Value::Array(Some(some())),
            Value::Array(Some(Vec::new())),
            Value::Array(Some(vec![text(700), Value::Array(Some(some()))])),
            Value::Array(None),
            Value::Double(1.5),
            Value::Boolean(true),
            Value::BigNumber("123".to_owned()),
            Value::BulkError(ErrorReply::syntax_error()),
            Value::text("some"),
            Value::Map(pairs()),
            Value::Pairs(pairs()),
            Value::Set(some()),
            Value::Push(some()),
        ]
    }

    /// The client may have another protocol by the time that it gets them.
    #[test]
    fn a_reply_keeps_the_form_that_it_had_when_the_command_ran() {
        let allowance = Allowance::new(0);
        for proto in [Resp2, Resp3] {
            for reply in one_of_each() {
                let expected = encode_to_vec(&reply, proto);
                let kept = allowance.keep(reply, proto);
                for later in [Resp2, Resp3] {
                    assert_eq!(encode_to_vec(&kept, later), expected);
                }
            }
        }
    }

    #[test]
    fn what_several_shards_keep_counts_together() {
        let mut conn = ConnState::new(1, Resp2, false, String::new(), String::new());
        let here = Allowance::new(10);
        let there = here.clone();
        assert_eq!(here.keep(text(6), Resp2), text(6));
        // One of these takes no more memory than its command has.
        assert_eq!(there.keep(Value::ok(), Resp2), Value::ok());
        assert_eq!(there.keep(text(4), Resp2), text(4));
        let all = || vec![text(6), Value::ok(), text(4)];
        let reply = here.reply_to_exec(&mut conn, all());
        assert_eq!(reply, Value::Array(Some(all())));
        assert!(!conn.rest.is_too_much());

        // That was as much as there may be. Nobody will get what comes now.
        assert_eq!(there.keep(text(1), Resp2), Value::Null);
        assert_eq!(here.keep(text(1), Resp2), Value::Null);
        let reply = here.reply_to_exec(&mut conn, all());
        assert_eq!(reply, Value::Encoded(Bytes::new()));
        assert!(conn.rest.is_too_much() && conn.rest.is_empty());
        assert_eq!(conn.rest.bytes(), 12);
    }

    #[test]
    fn the_portions_make_up_the_whole_reply() {
        let allowance = Allowance::new(0);
        for proto in [Resp2, Resp3] {
            let whole = encode_to_vec(&Value::Array(Some(one_of_each())), proto);
            let kept = one_of_each().into_iter();
            let kept: Vec<Value> = kept.map(|reply| allowance.keep(reply, proto)).collect();
            for enough in [1, 2, 3, 7, 64, 500, 10_000] {
                let (mut portion, mut sent) = (Vec::new(), Vec::new());
                let mut rest = Rest::begin(kept.clone(), &mut portion);
                // The lengths, and the replies that are always short.
                let uncounted = whole.len() - rest.bytes();
                while !rest.is_empty() {
                    rest.put_next(&mut portion, enough);
                    assert!(portion.len() >= enough || rest.is_empty());
                    assert!(portion.len() < enough + 100, "{}", portion.len());
                    sent.append(&mut portion);
                    let left = whole.len() - sent.len();
                    let counted = rest.bytes();
                    assert!(
                        (counted..=counted + uncounted).contains(&left),
                        "{counted} of {left} bytes"
                    );
                }
                assert!(sent == whole, "{}", String::from_utf8_lossy(&sent));
            }
        }
    }

    /// Whatever is about to be sent is not here any more. So nothing is in memory twice.
    #[test]
    fn what_has_gone_out_takes_no_memory() {
        for is_encoded in [false, true] {
            let data = Bytes::from(vec![b'x'; 100]);
            let long = if is_encoded {
                Value::Encoded(data.clone())
            } else {
                Value::bulk(data.clone())
            };
            let mut portion = Vec::new();
            let mut rest = Rest::begin(vec![long, text(50)], &mut portion);
            rest.put_next(&mut portion, 60);
            assert!(!data.is_unique());
            portion.clear();
            rest.put_next(&mut portion, 60);
            assert!(data.is_unique() && !rest.is_empty());
        }
    }

    #[test]
    fn the_errors_among_the_replies_are_found() {
        let encoded = |reply: &Value| Value::Encoded(encode_to_vec(reply, Resp2).into());
        let replies = vec![
            Value::ok(),
            Value::error(ErrorReply::wrong_type()),
            Value::bulk_str("-ERR x"),
            // Some commands write their replies themselves.
            encoded(&Value::error(ErrorReply::syntax_error())),
            encoded(&Value::Array(Some(vec![Value::bulk_str("-ERR x")]))),
        ];
        let rest = Rest::begin(replies, &mut Vec::new());
        let errors: Vec<ErrorCode> = rest.errors().collect();
        assert_eq!(errors, [ErrorCode::WrongType, ErrorCode::Err]);
    }
}

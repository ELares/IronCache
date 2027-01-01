// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a client has sent and what has not run yet ([`Input`]).

use bytes::{Buf, Bytes};
use ironcache_server::{DecodeOutcome, Limits, Partial, Request, decode_shared};

/// A connection may keep a buffer of this size while it waits. There can be very many that do.
pub(crate) const SMALL: usize = 16 * 1024;

/// A command with more words than this is read again if it had to wait ([`Input::keep`]). Nobody counts the memory that they
/// need, and the client may take its time with the replies before it.
const MOST_WORDS_KEPT: usize = 16;

/// What a client has sent, beginning with the command that runs next.
///
/// The commands run in batches. Nothing of a batch is copied: a word of a command is a part of the buffer that
/// it came in (#510). So nothing can be added to that buffer any more, and what comes in the meantime is for
/// the next batch.
///
/// A command that runs on another shard stays here until it is answered ([`Self::take`]). It may not have run there
/// after all. Then it is the next one again.
pub(crate) struct Input {
    /// What is left of this batch, beginning with the first command that is not answered yet.
    batch: Bytes,
    /// The same, beginning with the next command.
    next: Bytes,
    /// How large the buffer is that `batch` is the end of.
    batch_room: usize,
    /// What comes behind it. The connection adds what it receives to this.
    pub(crate) more: Vec<u8>,
    /// How much of `more` has been looked at without finding anything to run.
    known: usize,
    /// How far that has got, if `more` begins with a command that is not complete yet.
    partial: Option<Partial>,
    limits: Limits,
    /// The command that had to wait for those before it, if it is short.
    kept: Option<Kept>,
}

/// A command that has been read already.
struct Kept {
    request: Request,
    consumed: usize,
    /// How much there was from this command on. So this says where in the batch it is.
    left: usize,
    is_logged_out: bool,
}

impl Input {
    pub(crate) fn new(limits: Limits) -> Self {
        Input {
            batch: Bytes::new(),
            next: Bytes::new(),
            batch_room: 0,
            more: Vec::new(),
            known: 0,
            partial: None,
            limits,
            kept: None,
        }
    }

    /// Whether there is anything for another batch: a complete command, or something that is wrong. This is
    /// for when the last batch is at its end.
    pub(crate) fn is_ready(&mut self) -> bool {
        if self.more.len() == self.known {
            return false;
        }
        let is_ready = match &mut self.partial {
            Some(partial) => partial.is_ready(&self.more, &self.limits),
            // Most commands arrive in one piece. So the quickest way to find out is to begin.
            None => true,
        };
        if !is_ready {
            self.known = self.more.len();
        }
        is_ready
    }

    /// Begin another batch, with everything that is there.
    pub(crate) fn begin(&mut self) {
        debug_assert!(self.batch.is_empty(), "there is still something to run");
        self.batch_room = self.more.capacity();
        self.batch = Bytes::from(std::mem::take(&mut self.more));
        self.next = self.batch.clone();
        self.known = 0;
        self.partial = None;
    }

    /// The next command of this batch. It is still the next one until [`Self::advance`] or [`Self::take`].
    ///
    /// A batch is at its end when there is no complete command left, and none that is not answered yet. What is left then
    /// belongs to the next one.
    pub(crate) fn next(&mut self, is_logged_out: bool) -> DecodeOutcome {
        if let Some(kept) = self.kept.take() {
            if kept.left == self.next.len() && kept.is_logged_out == is_logged_out {
                return DecodeOutcome::Complete {
                    request: kept.request,
                    consumed: kept.consumed,
                };
            }
        }
        self.limits.logged_out = is_logged_out;
        let outcome = decode_shared(&self.next, &self.limits);
        if let DecodeOutcome::Incomplete { skipped } = outcome {
            if self.taken() == 0 {
                self.batch.advance(skipped);
                self.end();
            }
        }
        outcome
    }

    /// The next command has to wait for those before it. If it is the next one then, too, nobody has to read it again.
    pub(crate) fn keep(&mut self, request: Request, consumed: usize) {
        if request.args.len() <= MOST_WORDS_KEPT {
            self.kept = Some(Kept {
                request,
                consumed,
                left: self.next.len(),
                is_logged_out: self.limits.logged_out,
            });
        }
    }

    fn end(&mut self) {
        // From here on nothing keeps the buffer of this batch.
        self.next = Bytes::new();
        let rest = std::mem::take(&mut self.batch);
        self.batch_room = 0;
        self.known = rest.len();
        if !rest.is_empty() {
            self.partial = Some(Partial::default());
            let mut joined = Vec::with_capacity(rest.len() + self.more.len());
            joined.extend_from_slice(&rest);
            joined.append(&mut self.more);
            self.more = joined;
        }
    }

    /// The next command has run, and those before it are answered. It was this long.
    pub(crate) fn advance(&mut self, consumed: usize) {
        debug_assert_eq!(self.taken(), 0, "there is one before it");
        self.batch.advance(consumed);
        self.next.advance(consumed);
    }

    /// The next command waits for its reply. It is this long.
    pub(crate) fn take(&mut self, consumed: usize) {
        self.next.advance(consumed);
    }

    /// The first commands that were not answered yet are answered now. Together they were this long. The one after them is
    /// the next one again.
    pub(crate) fn are_answered(&mut self, consumed: usize) {
        self.batch.advance(consumed);
        self.next = self.batch.clone();
    }

    /// How long the commands are that wait.
    fn taken(&self) -> usize {
        self.batch.len() - self.next.len()
    }

    /// Something may take long now. Do not keep a large buffer for that if only a little of it is left.
    pub(crate) fn shrink(&mut self) {
        debug_assert_eq!(self.taken(), 0, "their words are in the old buffer");
        // Every time half of it has gone at least, so all copies together are no longer than the batch.
        if self.batch_room > 2 * self.batch.len() + SMALL {
            // Its words are in the old buffer.
            self.kept = None;
            self.batch = Bytes::copy_from_slice(&self.batch);
            self.next = self.batch.clone();
            self.batch_room = self.batch.len();
        }
    }

    /// How many bytes there are.
    pub(crate) fn len(&self) -> usize {
        self.batch.len() + self.more.len()
    }

    /// How many bytes the buffers have room for beside that.
    pub(crate) fn spare(&self) -> usize {
        self.batch_room + self.more.capacity() - self.len()
    }

    /// How long `more` may get if there may be `limit` bytes altogether.
    pub(crate) fn limit_of_more(&self, limit: usize) -> usize {
        limit.saturating_sub(self.batch.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

    fn input() -> Input {
        Input::new(Limits::default())
    }

    /// Run what is there. Returns the words of each command.
    fn run(input: &mut Input) -> Vec<Vec<Bytes>> {
        let mut commands = Vec::new();
        while input.is_ready() {
            input.begin();
            loop {
                match input.next(false) {
                    DecodeOutcome::Complete { request, consumed } => {
                        commands.push(request.args);
                        input.advance(consumed);
                    }
                    DecodeOutcome::Incomplete { .. } => break,
                    DecodeOutcome::Error(error) => panic!("{}", error.line()),
                }
            }
        }
        commands
    }

    #[test]
    fn commands_run_as_soon_as_they_are_complete() {
        let message = [PING, b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n", b"PING\r\n", PING].concat();
        for size in 1..=message.len() {
            let mut input = input();
            let (mut sent, mut commands) = (0, 0);
            for piece in message.chunks(size) {
                sent += piece.len();
                input.more.extend_from_slice(piece);
                commands += run(&mut input).len();
                let complete = match sent {
                    0..14 => 0,
                    14..34 => 1,
                    34..40 => 2,
                    40..54 => 3,
                    _ => 4,
                };
                assert_eq!(commands, complete, "{sent} bytes, {size} at a time");
                // Nothing is kept of those that have run.
                let kept = sent - [0, 14, 34, 40, 54][complete];
                assert_eq!(input.len(), kept, "{sent} bytes, {size} at a time");
            }
            assert_eq!(input.more.capacity(), 0);
        }
    }

    #[test]
    fn what_comes_while_a_batch_runs_is_for_the_next_one() {
        let mut input = input();
        input.more.extend_from_slice(PING);
        input.more.extend_from_slice(PING);
        input.more.extend_from_slice(b"*2\r\n$4\r\nPI");
        for _ in 0..2 {
            assert!(input.is_ready());
        }
        input.begin();
        assert!(!input.is_ready());
        for left in [1, 0] {
            // It can be asked for again.
            for _ in 0..2 {
                let next = input.next(false);
                assert!(matches!(next, DecodeOutcome::Complete { consumed: 14, .. }));
            }
            input.advance(14);
            assert_eq!(input.len(), left * 14 + 10);
        }
        input.more.extend_from_slice(b"NG\r\n$2\r\nhi\r\n");
        assert_eq!(input.len(), 22);
        assert_eq!(input.limit_of_more(100), 90);
        assert_eq!(input.limit_of_more(5), 0);
        assert!(matches!(
            input.next(false),
            DecodeOutcome::Incomplete { .. }
        ));
        assert_eq!(run(&mut input), [["PING", "hi"]]);
        assert_eq!((input.len(), input.spare()), (0, 0));
    }

    #[test]
    fn a_command_that_was_not_answered_is_the_next_one_again() {
        let mut input = input();
        for name in ["a", "bb", "ccc"] {
            let command = format!("\r\n*1\r\n${}\r\n{name}\r\n", name.len());
            input.more.extend_from_slice(command.as_bytes());
        }
        input.more.extend_from_slice(b"*1\r\n$4\r\nPI");
        input.begin();
        // Take everything that is there. Returns how long each command is.
        let take_all = |input: &mut Input, names: &[&str]| {
            let mut lengths = Vec::new();
            for name in names {
                let DecodeOutcome::Complete { request, consumed } = input.next(false) else {
                    panic!("there is no {name}");
                };
                assert_eq!(request.args, [*name]);
                input.take(consumed);
                lengths.push(consumed);
            }
            lengths
        };
        let lengths = take_all(&mut input, &["a", "bb", "ccc"]);
        assert_eq!(lengths, [13, 14, 15]);
        // The batch is not over as long as they wait, and they count.
        for _ in 0..2 {
            let next = input.next(false);
            assert!(matches!(next, DecodeOutcome::Incomplete { .. }));
            assert_eq!((input.len(), input.taken()), (52, 42));
        }
        input.are_answered(13);
        assert_eq!((input.len(), input.taken()), (39, 0));
        input.shrink();
        assert_eq!(take_all(&mut input, &["bb"]), [14]);
        // It is not.
        input.are_answered(0);
        assert_eq!(take_all(&mut input, &["bb", "ccc"]), [14, 15]);
        input.are_answered(29);
        let next = input.next(false);
        assert!(matches!(next, DecodeOutcome::Incomplete { .. }));
        // What is left is for the next batch.
        assert_eq!((input.batch.len(), input.more.len()), (0, 10));
        input.more.extend_from_slice(b"NG\r\n");
        assert_eq!(run(&mut input), [["PING"]]);
    }

    #[test]
    fn a_command_that_had_to_wait_is_not_read_twice() {
        let long = format!("*17\r\n{}", "$1\r\nx\r\n".repeat(17));
        let mut input = input();
        for command in [
            "GET a\r\n",
            "\r\nGET b\r\n",
            "GET c\r\n",
            &long,
            "GET d\r\n",
        ] {
            input.more.extend_from_slice(command.as_bytes());
        }
        input.begin();
        // Look at the next command, and mark it. So if it comes again, this says whether it was read again. Returns how long it
        // is.
        let keep_marked = |input: &mut Input, is_logged_out: bool| {
            let DecodeOutcome::Complete {
                mut request,
                consumed,
            } = input.next(is_logged_out)
            else {
                panic!("there is no command");
            };
            request.args[0] = Bytes::from_static(b"kept");
            input.keep(request, consumed);
            consumed
        };
        let next = |input: &mut Input, is_logged_out: bool| {
            let DecodeOutcome::Complete { request, consumed } = input.next(is_logged_out) else {
                panic!("there is no command");
            };
            (request.args, consumed)
        };
        input.take(7);
        assert_eq!(keep_marked(&mut input, false), 9);
        input.are_answered(7);
        assert_eq!(
            next(&mut input, false),
            (vec!["kept".into(), "b".into()], 9)
        );
        // Only once.
        assert_eq!(next(&mut input, false).0, ["GET", "b"]);

        // It is not the next one if the one before it has to run again.
        input.take(9);
        assert_eq!(keep_marked(&mut input, false), 7);
        input.are_answered(0);
        assert_eq!(next(&mut input, false).0, ["GET", "b"]);
        input.advance(9);
        assert_eq!(next(&mut input, false).0, ["GET", "c"]);

        // A client that has to log in may not send as much as another one.
        keep_marked(&mut input, false);
        assert_eq!(next(&mut input, true).0, ["GET", "c"]);
        keep_marked(&mut input, true);
        assert_eq!(next(&mut input, true).0, ["kept", "c"]);
        input.advance(7);

        // A long one is not kept.
        let consumed = keep_marked(&mut input, false);
        assert_eq!(next(&mut input, false), (vec!["x".into(); 17], consumed));
        input.advance(consumed);

        // Neither is an old buffer.
        keep_marked(&mut input, false);
        input.shrink();
        assert!(input.kept.is_some());
        input.batch_room = 2 * SMALL;
        input.shrink();
        assert!(input.kept.is_none());
        assert_eq!(next(&mut input, false).0, ["GET", "d"]);
        input.advance(7);
        let next = input.next(false);
        assert!(matches!(next, DecodeOutcome::Incomplete { .. }));
    }

    #[test]
    fn what_says_nothing_is_not_kept() {
        let mut input = input();
        for nothing in [
            "\r\n",
            "\n\n\n",
            "*0\r\n*-1\r\n",
            "|1\r\n$1\r\na\r\n$1\r\nb\r\n",
        ] {
            input.more.extend_from_slice(nothing.as_bytes());
            assert!(run(&mut input).is_empty());
            assert_eq!((input.len(), input.spare()), (0, 0), "{nothing:?}");
        }
    }

    #[test]
    fn a_large_buffer_is_not_kept_for_little() {
        let commands = PING.repeat(10_000);
        let mut input = input();
        input.more.extend_from_slice(&commands);
        input.begin();
        let (mut times, mut copied) = (0, 0);
        for done in 1..=10_000 {
            let room = input.batch_room;
            input.shrink();
            if input.batch_room < room {
                times += 1;
                copied += input.len();
            }
            assert!(input.len() + input.spare() <= 2 * input.len() + SMALL);
            assert!(matches!(input.next(false), DecodeOutcome::Complete { .. }));
            input.advance(PING.len());
            assert_eq!(input.len(), commands.len() - done * PING.len());
        }
        assert!(times >= 2 && copied < commands.len());
    }

    #[test]
    fn a_client_that_has_to_log_in_may_not_send_much() {
        let word = "x".repeat(20_000);
        let long = format!("*2\r\n$4\r\nPING\r\n$20000\r\n{word}\r\n");
        let mut input = input();
        input.more.extend_from_slice(PING);
        input.more.extend_from_slice(long.as_bytes());
        input.begin();
        assert!(matches!(input.next(true), DecodeOutcome::Complete { .. }));
        input.advance(PING.len());
        assert!(matches!(input.next(true), DecodeOutcome::Error(_)));
        // Unless the command before it was the one that logs in.
        assert!(matches!(input.next(false), DecodeOutcome::Complete { .. }));
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Incremental RESP request decoder (PROTOCOL.md "wire parser").
//!
//! Clients send either a multibulk array of bulk strings (`*<n>\r\n$<len>\r\n
//! <bytes>\r\n...`) or an inline command (a bare line split on whitespace). The
//! decoder is incremental and non-blocking: it reads from a byte slice and
//! returns one of [`DecodeOutcome::Incomplete`] (need more bytes),
//! [`DecodeOutcome::Complete`] (a [`Request`] plus how many bytes it consumed),
//! or [`DecodeOutcome::Error`] (a protocol error, from the catalog). It never
//! blocks and never partially consumes a malformed frame.
//!
//! Whoever waits for the rest of a request asks [`Partial`] whether it is there, and not [`decode`] again and
//! again, which always begins at the first byte.
//!
//! Hardening caps (#138, PROTOCOL.md) are enforced here via [`Limits`]: the
//! multibulk element count, the per-bulk length (the `proto-max-bulk-len`
//! default), and the inline-line length. The RESP3 attribute marker (`|`) on
//! input is tolerated (parsed and skipped) per PROTOCOL.md.

use crate::error::ErrorReply;
use bytes::Bytes;

/// Parser hardening limits (#138). Defaults mirror Redis where a default exists.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Max elements in a multibulk request. Older versions of Redis cap at 1024 * 1024, too.
    pub max_multibulk: i64,
    /// Max bytes in a single bulk string (`proto-max-bulk-len`, default 512 MB).
    pub max_bulk_len: i64,
    /// Max bytes in an inline command line, and in a line that only holds a number.
    pub max_inline_len: usize,
    /// The client has to log in first. Until then it may only send small requests, as in Redis
    /// ([`LOGGED_OUT_WORDS`], [`LOGGED_OUT_WORD_LEN`]).
    pub logged_out: bool,
}

/// How many words a request may have as long as the client has to log in. `HELLO 3 AUTH user password SETNAME
/// name` has 7.
pub const LOGGED_OUT_WORDS: i64 = 10;

/// How long each of them may be.
pub const LOGGED_OUT_WORD_LEN: i64 = 16 * 1024;

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_multibulk: 1024 * 1024,
            max_bulk_len: 512 * 1024 * 1024,
            max_inline_len: 64 * 1024,
            logged_out: false,
        }
    }
}

/// A fully-parsed client request: a non-empty list of argument byte strings,
/// where `args[0]` is the command token (matched case-insensitively by dispatch).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// The command and its arguments, in order. Always at least one element.
    pub args: Vec<Bytes>,
}

impl Request {
    /// The command token (`args[0]`) as raw bytes.
    #[must_use]
    pub fn command(&self) -> &[u8] {
        &self.args[0]
    }
}

/// The result of one `decode` call.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodeOutcome {
    /// A complete request, plus the number of input bytes it consumed. The caller
    /// advances its read buffer by `consumed` and may call `decode` again for the
    /// next pipelined request.
    Complete { request: Request, consumed: usize },
    /// Not enough bytes yet; call again after reading more. The first `skipped` bytes say nothing (blank
    /// lines, for example), and the caller can drop them.
    Incomplete { skipped: usize },
    /// A protocol error (from the catalog). The connection should write this and
    /// close, per PROTOCOL.md/hardening.
    Error(ErrorReply),
}

/// Something that is looked for in the bytes that are there. `None` if the rest of it has not arrived yet.
type Arrived<T> = Result<Option<T>, ErrorReply>;

/// A frame, and how many bytes it consumes. Without a request it is a no-op (an empty/null multibulk, a blank
/// inline line, an attribute), which carries nothing to dispatch.
type Frame = (Option<Request>, usize);

/// Decode at most one request from `input` using `limits`.
///
/// `input` is the connection's read buffer (a borrow; nothing is mutated). On
/// [`DecodeOutcome::Complete`] the caller advances by `consumed`. Bulk payloads
/// are copied into owned [`Bytes`]; [`decode_shared`] does not copy them.
///
/// No-op frames (empty/null multibulk `*0`/`*-1`, blank inline lines, and
/// tolerated RESP3 attribute frames `|n...`) are skipped ITERATIVELY by advancing
/// a local cursor, not by recursing. This keeps stack usage O(1) regardless of how
/// many leading no-op frames a peer sends, so a flood of `*0\r\n` cannot overflow
/// the stack and abort the shard (hardening, #138).
#[must_use]
pub fn decode(input: &[u8], limits: &Limits) -> DecodeOutcome {
    // Owned args: each multibulk argument is COPIED out of `input` into its own `Bytes`,
    // so the returned `Request` is independent of the caller's buffer. This is the
    // simple, always-correct entry point used by tests and the non-hot decode sites.
    decode_core(input, limits, |start, end| {
        Bytes::copy_from_slice(&input[start..end])
    })
}

/// Zero-copy decode: like [`decode`], but each multibulk argument is a refcounted
/// SLICE of `base` ([`Bytes::slice`]) rather than a fresh copy, so a pipelined batch of
/// N arguments costs N refcount bumps instead of N heap allocations + memcpies (#510,
/// the deep-pipeline hot path). The returned `Request`'s args SHARE `base`'s allocation;
/// they stay valid as long as any is held -- refcounting keeps `base` alive across a
/// MULTI queue or a deferred cross-shard hop, a case a plain borrow could not express.
/// `base` is the connection read buffer as a shared [`Bytes`]; the caller advances it by
/// `consumed`. INLINE commands (rare, non-pipelined) still copy: they need per-byte quote
/// / escape processing that has no verbatim slice in the input.
#[must_use]
pub fn decode_shared(base: &Bytes, limits: &Limits) -> DecodeOutcome {
    decode_core(&base[..], limits, |start, end| base.slice(start..end))
}

/// The shared decode engine over a byte slice, parameterized by how each multibulk
/// argument is MATERIALIZED from an absolute `[start, end)` byte range of `input`:
/// [`decode`] copies the range, [`decode_shared`] slices a shared [`Bytes`]. The
/// iterative no-op-frame skip (empty/null multibulk, blank inline, RESP3 attribute) and
/// every hardening limit are identical for both entry points; ONLY argument construction
/// differs, so the two paths can never diverge on framing.
#[must_use]
fn decode_core<F: Fn(usize, usize) -> Bytes>(
    input: &[u8],
    limits: &Limits,
    make_arg: F,
) -> DecodeOutcome {
    let mut cursor = 0usize;
    loop {
        let rest = &input[cursor..];
        let frame = match rest.first() {
            None => Ok(None),
            // `decode_multibulk` reports arg ranges RELATIVE to `rest`; shift by `cursor`
            // so `make_arg` indexes `input`/`base` from its origin (absolute offsets).
            Some(b'*') => decode_multibulk(rest, limits, |s, e| make_arg(cursor + s, cursor + e)),
            // RESP3 attribute frames on input are tolerated: parse and skip.
            Some(b'|') => decode_attribute(rest, limits),
            // Anything else is an inline command line.
            Some(_) => decode_inline(rest, limits),
        };
        match frame {
            Ok(Some((Some(request), consumed))) => {
                return DecodeOutcome::Complete {
                    request,
                    consumed: cursor + consumed,
                };
            }
            Ok(Some((None, consumed))) => {
                // Advance past the no-op frame and parse the next one. The cursor
                // strictly advances (skipped frames consume at least their line break),
                // so this loop terminates.
                debug_assert!(consumed > 0, "a skipped frame must consume bytes");
                cursor += consumed;
            }
            Ok(None) => return DecodeOutcome::Incomplete { skipped: cursor },
            Err(error) => return DecodeOutcome::Error(error),
        }
    }
}

/// How far a request has been looked at that has not arrived completely.
///
/// Each look begins where the last one stopped. So a request with a million words, or a value of 500 MB, costs
/// the same in however many pieces it comes.
#[derive(Debug, Default)]
pub struct Partial(Option<Strings>);

impl Partial {
    /// Whether [`decode`] has something to say by now about `input`, which begins with this request: it is
    /// complete, or it is wrong, or it is one that says nothing and can be skipped.
    ///
    /// From one call to the next, `input` may only get longer.
    pub fn is_ready(&mut self, input: &[u8], limits: &Limits) -> bool {
        // An error is something to say, too.
        !matches!(self.look(input, limits), Ok(None))
    }

    fn look(&mut self, input: &[u8], limits: &Limits) -> Arrived<()> {
        match input.first() {
            None => return Ok(None),
            Some(b'*' | b'|') => {}
            // A line is short. It can always be looked at from its beginning.
            Some(_) => return Ok(line_of(input, limits)?.map(|_| ())),
        }
        if self.0.is_none() {
            self.0 = Strings::of(input, limits)?;
        }
        let Some(strings) = &mut self.0 else {
            return Ok(None);
        };
        while strings.left > 0 {
            if strings.next(input, limits)?.is_none() {
                return Ok(None);
            }
        }
        Ok(Some(()))
    }
}

/// The strings of a multibulk request (`*`) or of an attribute (`|`) that have not been looked at yet.
#[derive(Debug)]
struct Strings {
    /// Where the next one begins, and in the end, where the next frame does.
    at: usize,
    /// How many there are.
    left: usize,
}

impl Strings {
    /// All strings of the frame at the beginning of `input`.
    #[inline]
    fn of(input: &[u8], limits: &Limits) -> Arrived<Strings> {
        let Some((count, at)) = number_at(input, 1, limits, "mbulk")? else {
            return Ok(None);
        };
        let is_attribute = input[0] == b'|';
        // `*0` and `*-1` are empty/null multibulks. Redis treats these as a no-op request.
        let least = if is_attribute { 0 } else { i64::MIN };
        // The cap also keeps the doubling below from overflowing. Found by the parser fuzz gate (#534).
        let count = count
            .filter(|count| (least..=limits.max_multibulk).contains(count))
            .ok_or_else(|| {
                ErrorReply::protocol(if is_attribute {
                    "invalid attribute length"
                } else {
                    "invalid multibulk length"
                })
            })?;
        if limits.logged_out && count > LOGGED_OUT_WORDS {
            return Err(ErrorReply::protocol("unauthenticated multibulk length"));
        }
        let count = usize::try_from(count).unwrap_or(0);
        Ok(Some(Strings {
            at,
            // An attribute has pairs.
            left: if is_attribute { count * 2 } else { count },
        }))
    }

    /// Where the next string begins and ends. There has to be one.
    #[inline]
    fn next(&mut self, input: &[u8], limits: &Limits) -> Arrived<(usize, usize)> {
        match input.get(self.at) {
            None => return Ok(None),
            Some(b'$') => {}
            Some(&other) => return Err(no_string(input[0], other)),
        }
        let Some((len, start)) = number_at(input, self.at + 1, limits, "bulk")? else {
            return Ok(None);
        };
        let len = len
            .filter(|len| (0..=limits.max_bulk_len).contains(len))
            .ok_or_else(|| ErrorReply::protocol("invalid bulk length"))?;
        if limits.logged_out && len > LOGGED_OUT_WORD_LEN {
            return Err(ErrorReply::protocol("unauthenticated bulk length"));
        }
        let end = start + len as usize;
        // Need the payload plus its trailing CRLF.
        let Some(after) = input.get(end..end + 2) else {
            return Ok(None);
        };
        if after != b"\r\n" {
            return Err(ErrorReply::protocol("expected CRLF after bulk payload"));
        }
        self.at = end + 2;
        self.left -= 1;
        Ok(Some((start, end)))
    }
}

/// What is wrong with a frame of the kind `frame` if there is this byte where one of its strings has to begin.
#[cold]
fn no_string(frame: u8, found: u8) -> ErrorReply {
    if frame == b'|' {
        return ErrorReply::protocol("invalid attribute element");
    }
    ErrorReply::protocol(&format!("expected '$', got '{}'", found as char))
}

/// What the line that begins at `from` says, which has to be a number, and where the next line begins. If it is something
/// else, the number is `None`.
#[inline]
fn number_at(
    input: &[u8],
    from: usize,
    limits: &Limits,
    what: &str,
) -> Arrived<(Option<i64>, usize)> {
    if let Some((number, next)) = short_number_at(input, from) {
        return Ok(Some((Some(number), next)));
    }
    let end = line_end(input, from, limits, what)?;
    Ok(end.map(|end| (parse_i64(&input[from..end]), end + 2)))
}

/// The same for a number with up to seven digits, if its line is all there and as it should be. Every word of a command has
/// such a line, and mostly this is a digit or two. So the quickest way is to look at one byte after the other.
///
/// `None` only says that it is not that simple.
#[inline]
fn short_number_at(input: &[u8], from: usize) -> Option<(i64, usize)> {
    let line = input.get(from..)?;
    let mut number = 0;
    for (place, &byte) in line.iter().take(8).enumerate() {
        match byte {
            b'0'..=b'9' => number = number * 10 + i64::from(byte - b'0'),
            b'\r' if place > 0 && line.get(place + 1) == Some(&b'\n') => {
                // `0` is a number, but `07` is not.
                let is_number = place == 1 || line[0] != b'0';
                return is_number.then_some((number, from + place + 2));
            }
            _ => return None,
        }
    }
    None
}

/// Where the line that begins at `from` ends. The next one begins 2 bytes behind that.
///
/// All that such a line holds is a number. One without an end is an error, as in Redis.
#[inline]
fn line_end(input: &[u8], from: usize, limits: &Limits, what: &str) -> Arrived<usize> {
    let end = find_crlf(input, from);
    if end.is_none() && input.len() - from > limits.max_inline_len {
        return Err(ErrorReply::protocol(&format!(
            "too big {what} count string"
        )));
    }
    Ok(end)
}

/// Find a `\r\n` starting at `from`, returning the index of the `\r`.
fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    let mut start = from;
    while let Some(rel) = memchr::memchr(b'\r', &buf[start..]) {
        let idx = start + rel;
        if idx + 1 < buf.len() {
            if buf[idx + 1] == b'\n' {
                return Some(idx);
            }
            start = idx + 1;
        } else {
            // '\r' is the last byte: need one more byte to confirm.
            return None;
        }
    }
    None
}

/// The whole number that `text` says, or `None` if it is not written the way Redis wants it (`string2ll`):
/// digits with at most a `-` in front, but no `+`, no zeros, and no `-0`. This is the rule for the headers of
/// the protocol and for the arguments of commands, and for what `INCR` takes for a number.
#[must_use]
pub fn parse_i64(text: &[u8]) -> Option<i64> {
    let (is_negative, digits) = match text {
        [b'0'] => return Some(0),
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    // The largest numbers have 19 digits, and nothing with 19 digits is too large for a `u64`.
    if !matches!(digits, [b'1'..=b'9', ..]) || digits.len() > 19 {
        return None;
    }
    let mut number: u64 = 0;
    for &digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        number = number * 10 + u64::from(digit - b'0');
    }
    if is_negative {
        0i64.checked_sub_unsigned(number)
    } else {
        i64::try_from(number).ok()
    }
}

fn decode_multibulk(
    input: &[u8],
    limits: &Limits,
    make_arg: impl Fn(usize, usize) -> Bytes,
) -> Arrived<Frame> {
    let Some(mut strings) = Strings::of(input, limits)? else {
        return Ok(None);
    };
    let mut args: Vec<Bytes> = Vec::with_capacity(strings.left.min(64));
    while strings.left > 0 {
        let Some((start, end)) = strings.next(input, limits)? else {
            return Ok(None);
        };
        // Materialize this argument from its `[start, end)` range: a copy for
        // [`decode`], a zero-copy shared slice for [`decode_shared`] (#510).
        args.push(make_arg(start, end));
    }
    let request = (!args.is_empty()).then_some(Request { args });
    Ok(Some((request, strings.at)))
}

/// A single RESP3 attribute frame (`|<n>\r\n` followed by `n` key/value pairs).
/// IronCache tolerates but does not act on attributes in v1 (PROTOCOL.md): the frame
/// is a no-op, so the iterative `decode` loop advances past it and parses whatever
/// follows, without recursion.
fn decode_attribute(input: &[u8], limits: &Limits) -> Arrived<Frame> {
    let Some(mut strings) = Strings::of(input, limits)? else {
        return Ok(None);
    };
    while strings.left > 0 {
        if strings.next(input, limits)?.is_none() {
            return Ok(None);
        }
    }
    Ok(Some((None, strings.at)))
}

fn decode_inline(input: &[u8], limits: &Limits) -> Arrived<Frame> {
    let Some((line, consumed)) = line_of(input, limits)? else {
        return Ok(None);
    };
    let args = split_inline(line)?;
    // A blank line says nothing.
    let request = (!args.is_empty()).then_some(Request { args });
    Ok(Some((request, consumed)))
}

/// The first line of `input`, and how many bytes that takes with the line break. That may be a bare `\n`
/// (redis-cli and netcat ergonomics).
fn line_of<'a>(input: &'a [u8], limits: &Limits) -> Arrived<(&'a [u8], usize)> {
    let end = memchr::memchr(b'\n', input);
    let line = &input[..end.unwrap_or(input.len())];
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    // Without this cap a peer could make us buffer unboundedly waiting for a newline.
    if line.len() > limits.max_inline_len {
        return Err(ErrorReply::protocol("too big inline request"));
    }
    Ok(end.map(|end| (line, end + 1)))
}

/// Split an inline command line into words, with the quoting rules of Redis (`sdssplitargs`): blanks between
/// quotes belong to the word, a `"..."` may have escapes like `\n` and `\x0a` in it, and a `'...'` only `\'`.
/// Unbalanced quotes are a protocol error.
fn split_inline(line: &[u8]) -> Result<Vec<Bytes>, ErrorReply> {
    let unbalanced = || ErrorReply::protocol("unbalanced quotes in request");
    // `isspace` in C also knows the vertical tab.
    let is_blank = |byte: &u8| byte.is_ascii_whitespace() || *byte == 0x0b;
    let mut words = Vec::new();
    let mut rest = line;
    loop {
        let Some(start) = rest.iter().position(|byte| !is_blank(byte)) else {
            return Ok(words);
        };
        rest = &rest[start..];
        let mut word = Vec::new();
        let mut quote = None;
        loop {
            let (next, tail) = match (rest, quote) {
                ([] | [b' ' | b'\t' | b'\r' | b'\n', ..], None) => break,
                ([], Some(_)) => return Err(unbalanced()),
                ([open @ (b'"' | b'\''), tail @ ..], None) => {
                    quote = Some(*open);
                    rest = tail;
                    continue;
                }
                // The end of the quotes is the end of the word.
                ([close, tail @ ..], Some(open)) if *close == open => {
                    if tail.first().is_some_and(|byte| !is_blank(byte)) {
                        return Err(unbalanced());
                    }
                    rest = tail;
                    break;
                }
                ([b'\\', b'x', high, low, tail @ ..], Some(b'"'))
                    if high.is_ascii_hexdigit() && low.is_ascii_hexdigit() =>
                {
                    ((hex_value(*high) << 4) | hex_value(*low), tail)
                }
                ([b'\\', escaped, tail @ ..], Some(b'"')) => {
                    let byte = match escaped {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => *other,
                    };
                    (byte, tail)
                }
                ([b'\\', b'\'', tail @ ..], Some(b'\'')) => (b'\'', tail),
                ([byte, tail @ ..], _) => (*byte, tail),
            };
            word.push(next);
            rest = tail;
        }
        words.push(Bytes::from(word));
    }
}

/// What a hexadecimal digit stands for.
fn hex_value(digit: u8) -> u8 {
    match digit {
        b'0'..=b'9' => digit - b'0',
        _ => digit.to_ascii_lowercase() - b'a' + 10,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete(input: &[u8]) -> (Vec<Vec<u8>>, usize) {
        match decode(input, &Limits::default()) {
            DecodeOutcome::Complete { request, consumed } => {
                (request.args.iter().map(|b| b.to_vec()).collect(), consumed)
            }
            other => panic!("expected Complete, got {other:?}"),
        }
    }

    #[test]
    fn a_number_is_written_the_way_redis_wants_it() {
        for number in [
            0,
            1,
            -1,
            10,
            12_345,
            -7,
            i64::MAX,
            i64::MAX - 1,
            i64::MIN,
            i64::MIN + 1,
        ] {
            assert_eq!(parse_i64(number.to_string().as_bytes()), Some(number));
        }
        for text in [
            "",
            "-",
            "+5",
            "-0",
            "007",
            "-07",
            "00",
            " 5",
            "5 ",
            "5x",
            "x",
            "--5",
            "1.5",
            "1e3",
            "9223372036854775808",
            "-9223372036854775809",
            "9999999999999999999",
            "-9999999999999999999",
            "10000000000000000000",
            "18446744073709551617",
        ] {
            assert_eq!(parse_i64(text.as_bytes()), None, "{text:?}");
        }
    }

    /// The quick way never says anything else than the thorough one.
    #[test]
    fn a_short_number_is_read_like_any_other() {
        let limits = Limits::default();
        let letters = b"019-\r\nx";
        let mut simple = 0;
        for length in 0..=6 {
            for mut which in 0..letters.len().pow(length) {
                let mut line = Vec::new();
                for _ in 0..length {
                    line.push(letters[which % letters.len()]);
                    which /= letters.len();
                }
                let Some((number, next)) = short_number_at(&line, 0) else {
                    continue;
                };
                simple += 1;
                let end = line_end(&line, 0, &limits, "").unwrap().unwrap();
                assert_eq!(parse_i64(&line[..end]), Some(number), "{line:?}");
                assert_eq!(next, end + 2, "{line:?}");
            }
        }
        // `0`, `1` and `9` with up to 3 of any letters behind the line, `10` and so on with up to 2, ...
        assert_eq!(simple, 3 * 400 + 6 * 57 + 18 * 8 + 54);
        for number in [0, 9, 10, 99, 100, 9_999_999] {
            let line = format!("${number}\r\n");
            let found = short_number_at(line.as_bytes(), 1);
            assert_eq!(found, Some((number, line.len())));
        }
        for line in ["10000000\r\n", "", "\r\n", "1", "12\r"] {
            assert_eq!(short_number_at(line.as_bytes(), 0), None, "{line:?}");
        }
        assert_eq!(short_number_at(b"1\r\n", 4), None);
    }

    #[test]
    fn multibulk_ping() {
        let (args, consumed) = complete(b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, 14);
    }

    #[test]
    fn multibulk_set_with_value() {
        let (args, consumed) = complete(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
        assert_eq!(
            args,
            vec![b"SET".to_vec(), b"foo".to_vec(), b"bar".to_vec()]
        );
        assert_eq!(consumed, 31);
    }

    #[test]
    fn multibulk_binary_safe_value() {
        // A value containing CRLF must be length-respected, not line-split.
        let (args, _) = complete(b"*2\r\n$3\r\nSET\r\n$4\r\na\r\nb\r\n");
        assert_eq!(args[1], b"a\r\nb".to_vec());
    }

    #[test]
    fn incomplete_header() {
        assert_eq!(
            decode(b"*1\r\n$4\r\nPI", &Limits::default()),
            DecodeOutcome::Incomplete { skipped: 0 }
        );
        assert_eq!(
            decode(b"*1\r\n", &Limits::default()),
            DecodeOutcome::Incomplete { skipped: 0 }
        );
        assert_eq!(
            decode(b"*", &Limits::default()),
            DecodeOutcome::Incomplete { skipped: 0 }
        );
        assert_eq!(
            decode(b"", &Limits::default()),
            DecodeOutcome::Incomplete { skipped: 0 }
        );
    }

    #[test]
    fn incomplete_missing_trailing_crlf() {
        // Payload present but trailing CRLF not yet arrived.
        assert_eq!(
            decode(b"*1\r\n$4\r\nPING", &Limits::default()),
            DecodeOutcome::Incomplete { skipped: 0 }
        );
    }

    #[test]
    fn inline_command() {
        let (args, consumed) = complete(b"PING\r\n");
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, 6);
    }

    #[test]
    fn inline_bare_lf() {
        let (args, consumed) = complete(b"PING\n");
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, 5);
    }

    #[test]
    fn inline_multiple_args_and_quotes() {
        let (args, _) = complete(b"SET foo \"hello world\"\r\n");
        assert_eq!(
            args,
            vec![b"SET".to_vec(), b"foo".to_vec(), b"hello world".to_vec()]
        );
    }

    #[test]
    fn inline_single_quotes() {
        let (args, _) = complete(b"SET k 'a b c'\r\n");
        assert_eq!(
            args,
            vec![b"SET".to_vec(), b"k".to_vec(), b"a b c".to_vec()]
        );
    }

    #[test]
    fn inline_unbalanced_quotes_is_error() {
        match decode(b"SET k \"unterminated\r\n", &Limits::default()) {
            DecodeOutcome::Error(e) => {
                assert!(e.message().contains("unbalanced quotes"), "{}", e.line());
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn bad_multibulk_length_is_error() {
        match decode(b"*x\r\n", &Limits::default()) {
            DecodeOutcome::Error(e) => assert!(e.line().contains("invalid multibulk length")),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn lengths_are_written_in_one_way_only() {
        let limits = Limits::default();
        for length in ["", "-", "+1", "01", "00", "-0", " 1", "1 ", "1x", "0x1"] {
            let array = format!("*{length}\r\n$4\r\nPING\r\n");
            assert_eq!(
                error_for(array.as_bytes(), &limits),
                "Protocol error: invalid multibulk length",
                "{length:?}"
            );
            let string = format!("*1\r\n${length}\r\nx\r\n");
            assert_eq!(
                error_for(string.as_bytes(), &limits),
                "Protocol error: invalid bulk length",
                "{length:?}"
            );
        }
        // Nothing, in any number.
        let nothing = b"*0\r\n*-1\r\n*-12\r\n";
        assert_eq!(
            decode(nothing, &limits),
            DecodeOutcome::Incomplete {
                skipped: nothing.len()
            }
        );
    }

    #[test]
    fn expected_dollar_is_error() {
        match decode(b"*1\r\n+oops\r\n", &Limits::default()) {
            DecodeOutcome::Error(e) => assert!(e.line().contains("expected '$'")),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn bulk_len_over_cap_is_error() {
        let limits = Limits {
            max_bulk_len: 4,
            ..Limits::default()
        };
        match decode(b"*1\r\n$5\r\nhello\r\n", &limits) {
            DecodeOutcome::Error(e) => assert!(e.line().contains("invalid bulk length")),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn bulk_len_header_over_cap_rejected_before_payload_buffered() {
        // Reject-before-alloc (#527): a bulk-string length HEADER that declares more than
        // `max_bulk_len` is a hard protocol error decided FROM THE HEADER ALONE. The decoder never
        // waits for (so never buffers / allocates) the claimed payload. Here the header announces
        // 600 MB but NO payload byte follows; against the default 512 MB ceiling the decode must
        // return `Error` IMMEDIATELY, not `Incomplete` (which would signal the caller to keep
        // reading toward a 600 MB buffer). The whole input is ~16 bytes yet the outcome is a
        // protocol error: proof the huge declared size is rejected on the header, never allocated.
        const OVER_CAP: usize = 600 * 1024 * 1024; // > the default 512 MB max_bulk_len
        let header = format!("*1\r\n${OVER_CAP}\r\n");
        assert!(
            header.len() < 32,
            "the header alone is tiny (no payload present)"
        );
        match decode(header.as_bytes(), &Limits::default()) {
            DecodeOutcome::Error(e) => assert!(
                e.line().contains("invalid bulk length"),
                "expected an invalid-bulk-length protocol error, got {}",
                e.line()
            ),
            other => panic!(
                "an oversized bulk-length header must be an immediate Error (reject-before-alloc), \
                 got {other:?}"
            ),
        }
    }

    #[test]
    fn bulk_len_at_cap_with_no_payload_is_incomplete_not_error() {
        // The dual of the reject-before-alloc test: a header whose declared length is WITHIN the cap
        // is legitimate, so with no payload yet the decoder returns `Incomplete` (await the bytes),
        // NOT an error. This confirms the cap rejects only the OVER-limit header, and that an
        // under-limit large value is accepted once its bytes arrive (bounded separately by the total
        // query-buffer cap in the serve loop, #528).
        let limits = Limits {
            max_bulk_len: 1024,
            ..Limits::default()
        };
        assert_eq!(
            decode(b"*1\r\n$1024\r\n", &limits),
            DecodeOutcome::Incomplete { skipped: 0 }
        );
    }

    #[test]
    fn multibulk_count_over_cap_is_error() {
        let limits = Limits {
            max_multibulk: 2,
            ..Limits::default()
        };
        match decode(b"*3\r\n", &limits) {
            DecodeOutcome::Error(e) => assert!(e.line().contains("invalid multibulk length")),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn pipelined_requests_consume_one_at_a_time() {
        let buf = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let (args1, consumed1) = complete(buf);
        assert_eq!(args1, vec![b"PING".to_vec()]);
        let (args2, _) = complete(&buf[consumed1..]);
        assert_eq!(args2, vec![b"PING".to_vec()]);
    }

    #[test]
    fn empty_multibulk_skipped_then_next_parsed() {
        // *0 is a no-op; the following PING must be returned.
        let (args, _) = complete(b"*0\r\n*1\r\n$4\r\nPING\r\n");
        assert_eq!(args, vec![b"PING".to_vec()]);
    }

    #[test]
    fn attribute_frame_tolerated_and_skipped() {
        // |1\r\n$3\r\nfoo\r\n$3\r\nbar\r\n  then a real PING.
        let buf = b"|1\r\n$3\r\nfoo\r\n$3\r\nbar\r\n*1\r\n$4\r\nPING\r\n";
        let (args, _) = complete(buf);
        assert_eq!(args, vec![b"PING".to_vec()]);
    }

    #[test]
    fn huge_attribute_count_is_error_not_overflow_panic() {
        // Regression (#534, parser fuzz gate): an attribute header whose pair count is
        // near i64::MAX overflowed the `pairs * 2` element-count multiply, PANICKING the
        // decoder under overflow checks (a whole-process crash on the panic=abort
        // server). It must now be a bounded protocol error, never a panic. This exact
        // input is the crash the libFuzzer target `fuzz/fuzz_targets/decode.rs` found.
        match decode(b"|7177777777777777774\r\n$", &Limits::default()) {
            DecodeOutcome::Error(e) => assert!(e.line().contains("invalid attribute length")),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    // -- Regression: no-op-frame skipping is iterative (O(1) stack), not
    // recursive. A flood of leading no-op frames must NOT overflow the stack and
    // abort the process (uncatchable SIGABRT), which would kill the whole shard.
    // So `decode` must not call itself once per skipped frame.

    #[test]
    fn many_empty_multibulk_frames_do_not_overflow_stack() {
        // ~50k leading `*0\r\n` frames (each a 4-byte no-op), then a real PING.
        const N: usize = 50_000;
        let mut buf = Vec::with_capacity(N * 4 + 16);
        for _ in 0..N {
            buf.extend_from_slice(b"*0\r\n");
        }
        let ping = b"*1\r\n$4\r\nPING\r\n";
        buf.extend_from_slice(ping);
        let (args, consumed) = complete(&buf);
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, N * 4 + ping.len());
    }

    #[test]
    fn many_null_multibulk_frames_do_not_overflow_stack() {
        // `*-1\r\n` is also a no-op multibulk (5 bytes each).
        const N: usize = 50_000;
        let mut buf = Vec::with_capacity(N * 5 + 16);
        for _ in 0..N {
            buf.extend_from_slice(b"*-1\r\n");
        }
        let ping = b"*1\r\n$4\r\nPING\r\n";
        buf.extend_from_slice(ping);
        let (args, consumed) = complete(&buf);
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, N * 5 + ping.len());
    }

    #[test]
    fn many_blank_inline_lines_do_not_overflow_stack() {
        // ~50k blank `\r\n` lines (2 bytes each), then an inline PING.
        const N: usize = 50_000;
        let mut buf = Vec::with_capacity(N * 2 + 8);
        for _ in 0..N {
            buf.extend_from_slice(b"\r\n");
        }
        let ping = b"PING\r\n";
        buf.extend_from_slice(ping);
        let (args, consumed) = complete(&buf);
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, N * 2 + ping.len());
    }

    #[test]
    fn many_attribute_frames_do_not_overflow_stack() {
        // ~50k attribute frames `|1\r\n$1\r\na\r\n$1\r\nb\r\n` then a PING.
        const N: usize = 50_000;
        let attr = b"|1\r\n$1\r\na\r\n$1\r\nb\r\n";
        let ping = b"*1\r\n$4\r\nPING\r\n";
        let mut buf = Vec::with_capacity(N * attr.len() + ping.len());
        for _ in 0..N {
            buf.extend_from_slice(attr);
        }
        buf.extend_from_slice(ping);
        let (args, consumed) = complete(&buf);
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(consumed, N * attr.len() + ping.len());
    }

    #[test]
    fn all_noop_frames_with_no_real_frame_is_incomplete() {
        // A buffer of only no-op frames yields Incomplete (waiting for a real one),
        // and still must not recurse/overflow. None of them is needed any more.
        let mut buf = Vec::new();
        for _ in 0..10_000 {
            buf.extend_from_slice(b"*0\r\n");
        }
        buf.extend_from_slice(b"*1\r\n$4\r\nPI");
        assert_eq!(
            decode(&buf, &Limits::default()),
            DecodeOutcome::Incomplete { skipped: 40_000 }
        );
    }

    /// The text of the error for `input`.
    fn error_for(input: &[u8], limits: &Limits) -> String {
        match decode(input, limits) {
            DecodeOutcome::Error(error) => error.message().to_owned(),
            other => panic!("expected an error, got {other:?}"),
        }
    }

    #[test]
    fn a_client_that_has_to_log_in_may_not_send_much() {
        let limits = Limits {
            logged_out: true,
            ..Limits::default()
        };
        let request = |words: usize, len: usize| {
            let word = format!("${len}\r\n{}\r\n", "x".repeat(len));
            format!("*{words}\r\n{}", word.repeat(words)).into_bytes()
        };
        assert!(matches!(
            decode(&request(10, 16 * 1024), &limits),
            DecodeOutcome::Complete { .. }
        ));
        // Neither has to arrive for that.
        assert_eq!(
            error_for(b"*11\r\n", &limits),
            "Protocol error: unauthenticated multibulk length"
        );
        assert_eq!(
            error_for(b"*2\r\n$4\r\nAUTH\r\n$16385\r\n", &limits),
            "Protocol error: unauthenticated bulk length"
        );
        // What is too much for everybody gets the error that everybody gets.
        assert_eq!(
            error_for(b"*1048577\r\n", &limits),
            "Protocol error: invalid multibulk length"
        );
        assert!(matches!(
            decode(&request(11, 16 * 1024 + 1), &Limits::default()),
            DecodeOutcome::Complete { .. }
        ));
    }

    #[test]
    fn a_line_without_an_end_is_an_error() {
        let limits = Limits {
            max_inline_len: 100,
            ..Limits::default()
        };
        for (start, error) in [
            ("*", "Protocol error: too big mbulk count string"),
            ("|", "Protocol error: too big mbulk count string"),
            ("*1\r\n$", "Protocol error: too big bulk count string"),
            ("", "Protocol error: too big inline request"),
        ] {
            let input = |digits: usize| format!("{start}{}", "1".repeat(digits)).into_bytes();
            assert_eq!(
                decode(&input(100), &limits),
                DecodeOutcome::Incomplete { skipped: 0 },
                "{start}"
            );
            assert_eq!(error_for(&input(101), &limits), error, "{start}");
        }
    }

    #[test]
    fn inline_quotes_work_as_in_redis() {
        for (line, words) in [
            ("a  b\t c ", &["a", "b", "c"][..]),
            (r#""a b"  'c d'"#, &["a b", "c d"]),
            (r#"a"b c""#, &["ab c"]),
            (r#""" ''"#, &["", ""]),
            (
                r#""\n\r\t\b\a\x41\x0a\x4\q\"\\""#,
                &["\n\r\t\u{8}\u{7}A\nx4q\"\\"],
            ),
            (r"'\n\'b'", &[r"\n'b"]),
            // Without quotes a backslash is nothing special.
            (r"a\nb", &[r"a\nb"]),
        ] {
            let (args, _) = complete(format!("{line}\r\n").as_bytes());
            assert_eq!(args, words.iter().map(|w| w.as_bytes()).collect::<Vec<_>>());
        }
        for line in [r#""a"#, r#""a"b"#, "'a", "'a'b", r#""a\"#, r#"a "b' c"#] {
            assert_eq!(
                error_for(format!("{line}\r\n").as_bytes(), &Limits::default()),
                "Protocol error: unbalanced quotes in request",
                "{line}"
            );
        }
    }

    // `tests/proptest_codec.rs` has the general rule.
    #[test]
    fn a_request_in_pieces_is_looked_at_only_once() {
        // If it began again with each piece, this test would never end.
        const WORDS: usize = 1_000_000;
        let input = format!("*{WORDS}\r\n{}", "$1\r\nx\r\n".repeat(WORDS)).into_bytes();
        let mut partial = Partial::default();
        for end in (0..input.len()).step_by(100) {
            assert!(!partial.is_ready(&input[..end], &Limits::default()));
        }
        assert!(partial.is_ready(&input, &Limits::default()));
    }

    // -- #510 zero-copy `decode_shared` -------------------------------------------------

    /// `decode_shared` MUST agree with `decode` on the framing (the exact `Request` +
    /// `consumed`, or the same Incomplete / Error) for every input: the two paths share
    /// `decode_core` and differ only in how args are materialized, so they can never
    /// diverge. This exhaustive equivalence is the safety net that lets the hot serve
    /// loops switch to the zero-copy path.
    fn assert_shared_matches_owned(input: &[u8]) {
        let owned = decode(input, &Limits::default());
        let shared = decode_shared(&Bytes::copy_from_slice(input), &Limits::default());
        assert_eq!(shared, owned, "decode_shared diverged for {input:?}");
    }

    #[test]
    fn shared_matches_owned_across_frame_shapes() {
        let cases: &[&[u8]] = &[
            // Complete multibulk frames of varying arity + payloads.
            b"*1\r\n$4\r\nPING\r\n",
            b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
            b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n",
            // Binary-safe value containing CRLF (length-respected, not line-split).
            b"*2\r\n$3\r\nSET\r\n$4\r\na\r\nb\r\n",
            // Empty-string argument ($0).
            b"*2\r\n$3\r\nSET\r\n$0\r\n\r\n",
            // Leading no-op frames (empty/null multibulk) skipped before a real frame.
            b"*0\r\n*1\r\n$4\r\nPING\r\n",
            b"*-1\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
            // A tolerated RESP3 attribute frame skipped ahead of a real frame.
            b"|1\r\n$3\r\nfoo\r\n$3\r\nbar\r\n*1\r\n$4\r\nPING\r\n",
            // Inline command (still copies internally, but framing must match).
            b"PING\r\n",
            b"SET foo bar\r\n",
            // Incomplete inputs (need more bytes).
            b"*1\r\n$4\r\nPI",
            b"*3\r\n$3\r\nSET\r\n",
            b"",
            // Protocol errors.
            b"*1\r\n$3\r\nPING\r\n", // declared len 3, payload 4 -> CRLF mismatch
            b"*abc\r\n",
        ];
        for input in cases {
            assert_shared_matches_owned(input);
        }
    }

    #[test]
    fn shared_matches_owned_for_a_deep_pipeline() {
        // The #510 target: many pipelined frames in one buffer. `decode_shared` must
        // frame each identically to `decode`, decode after decode, across the batch.
        let mut buf = Vec::new();
        for i in 0..64 {
            let key = format!("k{i}");
            buf.extend_from_slice(
                format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", key.len(), key).as_bytes(),
            );
        }
        let limits = Limits::default();
        let mut off = 0usize;
        loop {
            let owned = decode(&buf[off..], &limits);
            let shared = decode_shared(&Bytes::copy_from_slice(&buf[off..]), &limits);
            assert_eq!(shared, owned);
            match owned {
                DecodeOutcome::Complete { consumed, .. } => off += consumed,
                _ => break,
            }
        }
        assert_eq!(off, buf.len(), "the whole pipeline framed identically");
    }

    #[test]
    fn shared_args_are_zero_copy_slices_of_the_base() {
        // The args returned by `decode_shared` must POINT INTO the base buffer, not be
        // fresh copies: verify each arg's byte range lies within the base allocation.
        let input: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        let base = Bytes::copy_from_slice(input);
        let base_start = base.as_ptr() as usize;
        let base_end = base_start + base.len();
        match decode_shared(&base, &Limits::default()) {
            DecodeOutcome::Complete { request, .. } => {
                for arg in &request.args {
                    let arg_start = arg.as_ptr() as usize;
                    assert!(
                        arg_start >= base_start && arg_start + arg.len() <= base_end,
                        "arg {arg:?} is not a slice of the base buffer (a copy leaked in)"
                    );
                }
            }
            other => panic!("expected Complete, got {other:?}"),
        }
    }
}

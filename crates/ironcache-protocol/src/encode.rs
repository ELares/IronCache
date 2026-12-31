// SPDX-License-Identifier: MIT OR Apache-2.0
//! RESP serializer, parameterized by the connection's negotiated protocol
//! (PROTOCOL.md "serializer and reply shaping", ADR-0019).
//!
//! [`encode`] writes a [`Value`] into a byte buffer. Under [`ProtoVersion::Resp3`]
//! it emits the native RESP3 aggregates and scalars (map `%`, set `~`, double `,`,
//! boolean `#`, big number `(`, verbatim `=`, push `>`, null `_`); under
//! [`ProtoVersion::Resp2`] each degrades to its RESP2 equivalent:
//!
//! - Null shaping by source type: a scalar `Value::Null` degrades to `$-1`
//!   (RESP2) and a `Value::Array(None)` degrades to `*-1` (RESP2); under RESP3
//!   both render as the single null marker `_`.
//! - `Double` -> bulk string of the formatted number.
//! - `Boolean` -> `:1` / `:0`.
//! - `BigNumber` -> bulk string.
//! - `VerbatimString` -> bulk string of the data (format prefix dropped).
//! - `Map` -> flat array of `[k0, v0, k1, v1, ...]`.
//! - `Pairs` -> RESP3 array of 2-element arrays (`*2` per pair, NESTED); RESP2 flat
//!   array of `2n` elements. An ORDERED array-of-pairs (not a `%` map): the RESP3
//!   WITHVALUES/WITHSCORES nesting (HRANDFIELD WITHVALUES, ZRANDMEMBER WITHSCORES).
//! - `Set` -> array.
//! - `Push` -> array.
//! - `BulkError` -> simple error line.
//! - `Encoded` -> as it is, under both.
//!
//! ## Freeze point
//!
//! `encode` and the degradation rules are a freeze point: the differential
//! harness pins these bytes against the Valkey oracle in both proto modes.

use crate::error::ErrorReply;
use crate::value::{ProtoVersion, Value};
use bytes::{Buf, BufMut};

/// Encode `value` into `out` for protocol version `proto`.
// One arm per RESP type, each with its RESP2/RESP3 degradation inline; splitting
// the match into per-type fns would scatter the one authoritative shaping table
// (ADR-0019) across the file and hurt reviewability, so the length is deliberate.
#[allow(clippy::too_many_lines)]
pub fn encode(out: &mut impl BufMut, value: &Value, proto: ProtoVersion) {
    match value {
        Value::SimpleString(s) => {
            out.put_u8(b'+');
            out.put_slice(sanitize_line(s).as_bytes());
            crlf(out);
        }
        Value::Error(e) => encode_error_line(out, e),
        Value::Integer(n) => {
            put_line(out, b':', *n);
        }
        Value::BulkString(opt) => match opt {
            Some(data) => encode_bulk_ref(out, data),
            None => null_bulk(out, proto),
        },
        Value::Array(opt) => match opt {
            Some(items) => {
                put_line(out, b'*', items.len() as i64);
                for item in items {
                    encode(out, item, proto);
                }
            }
            None => null_array(out, proto),
        },
        Value::Null => match proto {
            ProtoVersion::Resp3 => {
                out.put_slice(b"_\r\n");
            }
            ProtoVersion::Resp2 => null_bulk(out, proto),
        },
        Value::Double(d) => match proto {
            ProtoVersion::Resp3 => {
                out.put_u8(b',');
                put_double(out, *d);
                crlf(out);
            }
            ProtoVersion::Resp2 => encode_bulk_ref(out, format_double(*d).as_bytes()),
        },
        Value::Boolean(b) => match proto {
            ProtoVersion::Resp3 => {
                out.put_slice(if *b { b"#t\r\n" } else { b"#f\r\n" });
            }
            ProtoVersion::Resp2 => {
                encode(out, &Value::Integer(i64::from(*b)), proto);
            }
        },
        Value::BigNumber(s) => match proto {
            ProtoVersion::Resp3 => {
                out.put_u8(b'(');
                out.put_slice(sanitize_line(s).as_bytes());
                crlf(out);
            }
            ProtoVersion::Resp2 => {
                encode(out, &Value::bulk_str(s), proto);
            }
        },
        Value::BulkError(e) => match proto {
            ProtoVersion::Resp3 => {
                let line = e.line(); // "-TOKEN msg"
                let body = &line[1..]; // drop the leading '-'
                put_line(out, b'!', body.len() as i64);
                out.put_slice(body.as_bytes());
                crlf(out);
            }
            ProtoVersion::Resp2 => encode_error_line(out, e),
        },
        Value::VerbatimString { format, data } => match proto {
            ProtoVersion::Resp3 => {
                // =<len>\r\n<fmt>:<data>\r\n  where len counts "fmt:" + data.
                let total = 4 + data.len();
                put_line(out, b'=', total as i64);
                out.put_slice(format);
                out.put_u8(b':');
                out.put_slice(data);
                crlf(out);
            }
            ProtoVersion::Resp2 => {
                encode(out, &Value::BulkString(Some(data.clone())), proto);
            }
        },
        Value::Map(pairs) => match proto {
            ProtoVersion::Resp3 => {
                put_line(out, b'%', pairs.len() as i64);
                for (k, v) in pairs {
                    encode(out, k, proto);
                    encode(out, v, proto);
                }
            }
            ProtoVersion::Resp2 => {
                put_line(out, b'*', (pairs.len() * 2) as i64);
                for (k, v) in pairs {
                    encode(out, k, proto);
                    encode(out, v, proto);
                }
            }
        },
        Value::Pairs(pairs) => match proto {
            ProtoVersion::Resp3 => {
                // NESTED: an array of n 2-element arrays (one [first, second] sub-array
                // per pair). This is the RESP3 WITHVALUES/WITHSCORES nesting.
                put_line(out, b'*', pairs.len() as i64);
                for (a, b) in pairs {
                    out.put_slice(b"*2\r\n");
                    encode(out, a, proto);
                    encode(out, b, proto);
                }
            }
            ProtoVersion::Resp2 => {
                // FLAT: a single array of the 2n elements in order (first, second, ...).
                put_line(out, b'*', (pairs.len() * 2) as i64);
                for (a, b) in pairs {
                    encode(out, a, proto);
                    encode(out, b, proto);
                }
            }
        },
        Value::Set(items) => {
            let marker = if proto == ProtoVersion::Resp3 {
                b'~'
            } else {
                b'*'
            };
            put_line(out, marker, items.len() as i64);
            for item in items {
                encode(out, item, proto);
            }
        }
        Value::Push(items) => {
            push_prefix(out, items.len(), proto);
            for item in items {
                encode(out, item, proto);
            }
        }
        Value::Encoded(bytes) => out.put_slice(bytes),
    }
}

/// Frame a RESP bulk string DIRECTLY from a borrowed byte slice into `out`, with NO intermediate
/// [`Value`] / `Bytes` allocation. This is the by-REFERENCE GET fast path (#511, root cause #2):
/// the home GET path hands the STORED value bytes straight to this framer, so a present value is
/// written store->socket-buffer in ONE copy with ZERO heap allocation, replacing the
/// `Bytes::copy_from_slice` + `Value::BulkString` that `cmd_get` builds.
///
/// The emitted bytes are IDENTICAL to encoding a `Value::BulkString(Some(..))` of the SAME slice:
/// this is the exact `$<len>\r\n<bytes>\r\n` framing the [`encode`] `BulkString(Some)` arm writes
/// (asserted in the tests), so the differential reply bytes are unchanged. It is protocol-version
/// INDEPENDENT: a PRESENT bulk string is `$<len>\r\n<bytes>\r\n` in both RESP2 and RESP3 (only the
/// NULL bulk differs by proto, and a present value is never null), so it needs no `proto` argument.
pub fn encode_bulk_ref(out: &mut impl BufMut, data: &[u8]) {
    encode_bulk_len_prefix(out, data.len());
    if data.len() < LONG {
        out.put_slice(data);
        crlf(out);
    } else {
        // This makes room for both at once. If it made room for `data` alone, the end of the line would mostly not
        // fit any more. Then the buffer gets twice as large, and everything in it is copied once more.
        out.put(data.chain(&b"\r\n"[..]));
    }
}

/// How long a string is at least that is written together with the end of its line ([`encode_bulk_ref`]). For a
/// shorter one it is quicker to write them one after the other.
const LONG: usize = 1024;

/// Emit ONLY the RESP bulk-string HEADER `$<len>\r\n` for a present value of `len` bytes -- the
/// payload and its trailing CRLF are NOT written. This is the #515 ZERO-COPY GET framer: for a large
/// value whose bytes are spliced into the socket write DIRECTLY from the store (never copied into
/// `out`), the home GET path writes this header, records the splice offset, then writes the trailing
/// `\r\n`; the send interleaves the pinned value bytes between them. Header + payload + trailing CRLF
/// reproduce EXACTLY the [`encode_bulk_ref`] framing (which now shares this fn), so the wire reply is
/// byte-identical to the copy path -- only the value's copy into `out` is elided.
pub fn encode_bulk_len_prefix(out: &mut impl BufMut, len: usize) {
    put_line(out, b'$', len as i64);
}

/// Write a push of these words. That is what [`encode`] makes of a [`Value::Push`] of bulk strings.
pub fn encode_push_ref(out: &mut impl BufMut, words: &[&[u8]], proto: ProtoVersion) {
    push_prefix(out, words.len(), proto);
    for word in words {
        encode_bulk_ref(out, word);
    }
}

/// The byte that a push begins with. Without RESP3 it is an array, and nothing else about it is different.
#[must_use]
pub const fn push_marker(proto: ProtoVersion) -> u8 {
    match proto {
        ProtoVersion::Resp3 => b'>',
        ProtoVersion::Resp2 => b'*',
    }
}

fn push_prefix(out: &mut impl BufMut, len: usize, proto: ProtoVersion) {
    put_line(out, push_marker(proto), len as i64);
}

/// Convenience: encode into a fresh `Vec<u8>` and return it. `Vec<u8>` is a
/// [`BufMut`] sink, so `encode` writes into it directly (no `BytesMut` round-trip).
#[must_use]
pub fn encode_to_vec(value: &Value, proto: ProtoVersion) -> Vec<u8> {
    let mut out = Vec::new();
    encode(&mut out, value, proto);
    out
}

fn encode_error_line(out: &mut impl BufMut, e: &ErrorReply) {
    // line() is "-TOKEN message"; sanitize against embedded CR/LF which would
    // break framing (a simple error cannot contain a raw newline).
    let line = e.line();
    out.put_slice(sanitize_line(&line).as_bytes());
    crlf(out);
}

fn null_bulk(out: &mut impl BufMut, _proto: ProtoVersion) {
    out.put_slice(b"$-1\r\n");
}

fn null_array(out: &mut impl BufMut, proto: ProtoVersion) {
    match proto {
        ProtoVersion::Resp3 => out.put_slice(b"_\r\n"),
        ProtoVersion::Resp2 => out.put_slice(b"*-1\r\n"),
    }
}

fn crlf(out: &mut impl BufMut) {
    out.put_slice(b"\r\n");
}

/// Write a line that has a number after this byte. That is a whole integer, and the first line of whatever has a length.
fn put_line(out: &mut impl BufMut, marker: u8, n: i64) {
    // It is made from its end, and written in one go. The longest number is `i64::MIN`, with 20 characters.
    let mut line = [0; 1 + 20 + 2];
    let mut begin = line.len() - 2;
    line[begin..].copy_from_slice(b"\r\n");
    let mut rest = n.unsigned_abs();
    loop {
        begin -= 1;
        line[begin] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if n < 0 {
        begin -= 1;
        line[begin] = b'-';
    }
    begin -= 1;
    line[begin] = marker;
    out.put_slice(&line[begin..]);
}

/// Replace any CR or LF in a simple-string/error line with a space, so embedded
/// newlines cannot break RESP framing. Bulk strings are length-prefixed and are
/// never sanitized.
fn sanitize_line(s: &str) -> std::borrow::Cow<'_, str> {
    if s.bytes().any(|b| b == b'\r' || b == b'\n') {
        std::borrow::Cow::Owned(s.replace(['\r', '\n'], " "))
    } else {
        std::borrow::Cow::Borrowed(s)
    }
}

fn put_double(out: &mut impl BufMut, d: f64) {
    out.put_slice(format_double(d).as_bytes());
}

/// Format a double the way Redis does (`util.c` `d2string`): `inf`/`-inf`/`nan` specials, whole numbers up to
/// half the range of an `i64` as such (`3`, `100000000`), and the others with `fpconv_dtoa`: very large and
/// very small ones in `e+NN`/`e-N` exponent form (`1e+100`, `1e-7`), and everything else as the shortest
/// round-trip decimal (`3.5`, `0.1`, `3.141592653589793`).
///
/// We obtain the shortest significant digits from `ryu` and then re-emit them with
/// fpconv's exact `emit_digits` format-selection rule (the same thresholds Redis
/// vendors), so the listed handshake/score cases are byte-identical to Redis.
///
/// Note on `nan`: Redis rejects NaN scores before reaching the double encoder
/// (`ZADD`/`INCRBYFLOAT` validate first), so no command path actually emits
/// `,nan`. The arm exists for spec-completeness only; PR-2/PR-3 command authors
/// must NOT assume a NaN score round-trips through this encoder.
#[must_use]
pub fn format_double(d: f64) -> String {
    // Redis's `double2ll`.
    const MOST: f64 = (i64::MAX / 2) as f64;
    if d.is_nan() {
        return "nan".to_owned();
    }
    if d.is_infinite() {
        return if d > 0.0 {
            "inf".to_owned()
        } else {
            "-inf".to_owned()
        };
    }
    if d == 0.0 {
        // fpconv emits integral zero with no decimal point, sign preserved.
        return if d.is_sign_negative() {
            "-0".to_owned()
        } else {
            "0".to_owned()
        };
    }
    if d.fract() == 0.0 && d.abs() <= MOST {
        return (d as i64).to_string();
    }

    let mut buf = ryu::Buffer::new();
    let (neg, digits, k) = decompose_ryu(buf.format(d));
    let body = emit_digits(&digits, k, neg);
    if neg { format!("-{body}") } else { body }
}

/// Decompose a finite, non-zero `ryu`-formatted f64 string into `(neg, digits, k)`
/// where `value == (digits parsed as an integer) * 10^k`, `digits` carries no
/// leading or trailing zeros. This is exactly fpconv's `(digits, ndigits, K)`
/// contract, derived from ryu's shortest output.
fn decompose_ryu(s: &str) -> (bool, String, i32) {
    let neg = s.starts_with('-');
    let s = s.strip_prefix('-').unwrap_or(s);
    let (mantissa, exp): (&str, i32) = match s.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse().unwrap_or(0)),
        None => (s, 0),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let mut k = exp - i32::try_from(frac_part.len()).unwrap_or(0);
    // Strip leading zeros (keep at least one digit).
    let lead_trimmed = digits.trim_start_matches('0');
    digits = if lead_trimmed.is_empty() {
        "0".to_owned()
    } else {
        lead_trimmed.to_owned()
    };
    // Strip trailing zeros, moving the count into K.
    if digits != "0" {
        let before = digits.len();
        let t = digits.trim_end_matches('0');
        let removed = before - t.len();
        k += i32::try_from(removed).unwrap_or(0);
        digits = t.to_owned();
    }
    (neg, digits, k)
}

/// fpconv's `emit_digits`: render the significand `digits` (with base-10 exponent
/// `k`) into Redis's exact spelling. Ported byte-for-byte from the fpconv copy
/// Redis vendors (`fpconv_dtoa.c`), including the `max_trailing_zeros` and the
/// `K < 0 && (K > -7 || exp < 4)` decimal thresholds and the unpadded `e+N`/`e-N`
/// exponent form. The leading sign is applied by the caller.
fn emit_digits(digits: &str, k: i32, neg: bool) -> String {
    let db = digits.as_bytes();
    let ndigits = i32::try_from(db.len()).unwrap_or(0);
    let mut exp = (k + ndigits - 1).abs();
    let max_trailing_zeros = if neg { 6 } else { 7 };

    let mut out = String::new();

    // Plain integer (no decimal point): e.g. 3, 100, 1234567.
    if k >= 0 && exp < (ndigits + max_trailing_zeros) {
        out.push_str(digits);
        for _ in 0..k {
            out.push('0');
        }
        return out;
    }

    // Decimal without scientific notation: e.g. 3.5, 0.1, 0.0001.
    if k < 0 && (k > -7 || exp < 4) {
        let offset = ndigits - k.abs();
        if offset <= 0 {
            // value < 1.0 -> 0.00...digits
            let zeros = (-offset) as usize;
            out.push('0');
            out.push('.');
            for _ in 0..zeros {
                out.push('0');
            }
            out.push_str(digits);
        } else {
            // value > 1.0 with a fractional part.
            let o = offset as usize;
            out.push_str(&digits[..o]);
            out.push('.');
            out.push_str(&digits[o..]);
        }
        return out;
    }

    // Scientific notation: d[.ddd]e±NN, exponent unpadded (1e+100, 1e-7).
    let nd = (ndigits as usize).min(18 - usize::from(neg));
    out.push(db[0] as char);
    if nd > 1 {
        out.push('.');
        for &c in &db[1..nd] {
            out.push(c as char);
        }
    }
    out.push('e');
    out.push(if k + ndigits - 1 < 0 { '-' } else { '+' });
    let mut cent = 0;
    if exp > 99 {
        cent = exp / 100;
        out.push((b'0' + u8::try_from(cent).unwrap_or(0)) as char);
        exp -= cent * 100;
    }
    if exp > 9 {
        let dec = exp / 10;
        out.push((b'0' + u8::try_from(dec).unwrap_or(0)) as char);
        exp -= dec * 10;
    } else if cent != 0 {
        out.push('0');
    }
    out.push((b'0' + u8::try_from(exp % 10).unwrap_or(0)) as char);
    out
}

/// Format an f64 the way Redis's `ld2string(..., LD_STR_HUMAN)` (src/util.c) shapes
/// the INCRBYFLOAT reply: a plain decimal with NO trailing zeros, NO trailing
/// decimal point, NO scientific notation, and `-0` normalized to `0`.
///
/// This is DELIBERATELY NOT [`format_double`] (the RESP3 `,double` / fpconv
/// encoder). Redis's INCRBYFLOAT human format and its RESP3 double format are
/// different spellings: fpconv emits scientific notation for large/small magnitudes
/// (`1e+100`, `1e-7`) and is the shortest-round-trip score format, whereas
/// `ld2string` HUMAN uses `%.17Lf` (fixed-point) then strips trailing zeros and a
/// trailing dot, so it never goes scientific.
///
/// INCRBYFLOAT and HINCRBYFLOAT only need this for sums that are too large to be added
/// exactly (`decimal.rs` of the server crate). Redis has a long double there, which is
/// exact for some more digits than an f64. We obtain the
/// HUMAN spelling from Rust's `Display`, which is the shortest round-trip decimal
/// and (unlike `%g`) NEVER emits an exponent: it prints the full decimal expansion,
/// which is exactly the no-scientific-notation property `ld2string` HUMAN has. For
/// an integer-valued f64 it prints no decimal point (`5.0 -> "5"`), and it carries
/// no trailing zeros. The only normalization we add is the `-0 -> 0` special case
/// Redis applies explicitly.
///
/// NaN/Infinity never reach this function: the INCRBYFLOAT command path rejects a
/// NaN/Infinity result with `-ERR increment would produce NaN or Infinity` before
/// formatting (matching Redis), so a non-finite input is not a valid caller state.
/// For robustness it still returns Redis's `nan`/`inf`/`-inf` spelling rather than
/// Rust's `NaN`/`inf` if somehow called with one.
#[must_use]
pub fn format_human_double(d: f64) -> String {
    if d.is_nan() {
        return "nan".to_owned();
    }
    if d.is_infinite() {
        return if d > 0.0 {
            "inf".to_owned()
        } else {
            "-inf".to_owned()
        };
    }
    // Rust's Display is the shortest round-trip decimal with no exponent form; it
    // already strips trailing zeros and omits the dot for integer-valued floats.
    let s = format!("{d}");
    // Redis's ld2string HUMAN normalizes a formatted "-0" back to "0".
    if s == "-0" { "0".to_owned() } else { s }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn enc(v: &Value, p: ProtoVersion) -> Vec<u8> {
        encode_to_vec(v, p)
    }

    #[test]
    fn simple_and_integer() {
        assert_eq!(enc(&Value::ok(), ProtoVersion::Resp2), b"+OK\r\n");
        assert_eq!(enc(&Value::Integer(123), ProtoVersion::Resp2), b":123\r\n");
        assert_eq!(enc(&Value::Integer(-9), ProtoVersion::Resp2), b":-9\r\n");
        assert_eq!(enc(&Value::Integer(0), ProtoVersion::Resp2), b":0\r\n");
        assert_eq!(
            enc(&Value::Integer(i64::MIN), ProtoVersion::Resp2),
            format!(":{}\r\n", i64::MIN).as_bytes()
        );
    }

    #[test]
    fn bulk_and_null() {
        assert_eq!(
            enc(&Value::bulk_str("hello"), ProtoVersion::Resp2),
            b"$5\r\nhello\r\n"
        );
        assert_eq!(
            enc(&Value::BulkString(None), ProtoVersion::Resp2),
            b"$-1\r\n"
        );
        // RESP3 null is `_`.
        assert_eq!(enc(&Value::Null, ProtoVersion::Resp3), b"_\r\n");
        // RESP2 null degrades to the null bulk.
        assert_eq!(enc(&Value::Null, ProtoVersion::Resp2), b"$-1\r\n");
    }

    #[test]
    fn what_is_encoded_already_is_sent_as_it_is() {
        for proto in [ProtoVersion::Resp2, ProtoVersion::Resp3] {
            let map = Value::Map(vec![(Value::bulk_str("a"), Value::Double(1.5))]);
            let encoded = Value::Encoded(enc(&map, proto).into());
            assert_eq!(enc(&encoded, proto), enc(&map, proto));
            // The others around it are encoded as always.
            let both = |map| Value::Array(Some(vec![Value::Null, map, Value::ok()]));
            assert_eq!(enc(&both(encoded), proto), enc(&both(map), proto));
        }
    }

    /// The same bytes come out of a borrowed string and of a value, under both protocols, however long the string is.
    #[test]
    fn a_string_is_written_with_its_length() {
        let mut strings = vec![
            vec![],
            b"x".to_vec(),
            vec![0, 1, 2, 255, b'\r', b'\n', 0, b'a'],
        ];
        for length in [LONG - 1, LONG, LONG + 1, 100_000] {
            strings.push((0..length).map(|n| (n % 251) as u8).collect());
        }
        for string in strings {
            let line = format!("${}\r\n", string.len());
            let expected = [line.as_bytes(), &string, b"\r\n"].concat();
            let mut out = b"before".to_vec();
            encode_bulk_ref(&mut out, &string);
            assert!(out == [b"before", &expected[..]].concat(), "{line}");
            let value = Value::BulkString(Some(string.into()));
            for proto in [ProtoVersion::Resp2, ProtoVersion::Resp3] {
                assert!(enc(&value, proto) == expected, "{line}");
            }
        }
    }

    #[test]
    fn a_long_string_takes_its_room_once() {
        for length in [LONG, 4000, 65_536, 1 << 20] {
            let mut out = Vec::new();
            encode_bulk_ref(&mut out, &vec![b'x'; length]);
            assert!(
                out.capacity() < out.len() + LONG,
                "{} for {length}",
                out.capacity()
            );
        }
    }

    #[test]
    fn numbers_are_written_as_everybody_writes_them() {
        let mut numbers = vec![0, 7, i64::MAX, i64::MIN, i64::MIN + 1];
        for power in 0..19 {
            let one = 10_i64.pow(power);
            numbers.extend([one - 1, one, one + 1, 3 * one / 2]);
        }
        for n in numbers.iter().flat_map(|n| [*n, n.wrapping_neg()]) {
            let line = format!(":{n}\r\n");
            for proto in [ProtoVersion::Resp2, ProtoVersion::Resp3] {
                assert_eq!(enc(&Value::Integer(n), proto), line.as_bytes());
            }
        }
    }

    #[test]
    fn array_nested() {
        let v = Value::Array(Some(vec![
            Value::Integer(1),
            Value::bulk_str("two"),
            Value::Array(Some(vec![Value::ok()])),
        ]));
        assert_eq!(
            enc(&v, ProtoVersion::Resp2),
            b"*3\r\n:1\r\n$3\r\ntwo\r\n*1\r\n+OK\r\n"
        );
    }

    #[test]
    fn null_array_degrades() {
        assert_eq!(enc(&Value::Array(None), ProtoVersion::Resp2), b"*-1\r\n");
        assert_eq!(enc(&Value::Array(None), ProtoVersion::Resp3), b"_\r\n");
    }

    #[test]
    fn boolean_shaping() {
        assert_eq!(enc(&Value::Boolean(true), ProtoVersion::Resp3), b"#t\r\n");
        assert_eq!(enc(&Value::Boolean(false), ProtoVersion::Resp3), b"#f\r\n");
        assert_eq!(enc(&Value::Boolean(true), ProtoVersion::Resp2), b":1\r\n");
        assert_eq!(enc(&Value::Boolean(false), ProtoVersion::Resp2), b":0\r\n");
    }

    #[test]
    fn double_shaping() {
        assert_eq!(enc(&Value::Double(3.5), ProtoVersion::Resp3), b",3.5\r\n");
        assert_eq!(
            enc(&Value::Double(f64::INFINITY), ProtoVersion::Resp3),
            b",inf\r\n"
        );
        // RESP2 degrades to a bulk string.
        assert_eq!(
            enc(&Value::Double(3.5), ProtoVersion::Resp2),
            b"$3\r\n3.5\r\n"
        );
    }

    #[test]
    fn format_double_matches_redis() {
        // What Redis 7.4.9 answers to ZSCORE: whole numbers are written as such up to half the range of an
        // i64; larger and small magnitudes use the unpadded e+NN / e-N exponent form; otherwise it is the
        // shortest decimal.
        let cases: &[(f64, &str)] = &[
            (1e100, "1e+100"),
            (1e-7, "1e-7"),
            (3.0, "3"),
            (100.0, "100"),
            (3.5, "3.5"),
            (0.1, "0.1"),
            (core::f64::consts::PI, "3.141592653589793"),
            (0.0, "0"),
            (-0.0, "-0"),
            (-3.5, "-3.5"),
            (1e7, "10000000"),
            (1e8, "100000000"),
            (-1e8, "-100000000"),
            (1_735_300_000_000.0, "1735300000000"),
            (1e16, "10000000000000000"),
            (123_456_789_012_345_678.0, "123456789012345680"),
            (4e18, "4000000000000000000"),
            (-4_611_686_018_427_387_904.0, "-4611686018427387904"),
            (4_611_686_018_427_388_928.0, "4611686018427389000"),
            (5e18, "5e+18"),
            (-9_223_372_036_854_775_808.0, "-9223372036854776000"),
            (1.25e20, "1.25e+20"),
            (100_000_000.5, "100000000.5"),
            (0.000_01, "0.00001"),
            (0.000_001, "0.000001"),
            (-1e100, "-1e+100"),
        ];
        for &(d, want) in cases {
            assert_eq!(format_double(d), want, "format_double({d})");
        }
    }

    #[test]
    fn format_human_double_matches_ld2string_human() {
        // INCRBYFLOAT reply spelling (ld2string LD_STR_HUMAN): plain decimal, no
        // trailing zeros, no trailing dot, no scientific notation, -0 -> 0.
        let cases: &[(f64, &str)] = &[
            (10.5, "10.5"),    // INCRBYFLOAT k 10.5 on absent -> "10.5"
            (5.0, "5"),        // integer-valued result -> no dot
            (0.0, "0"),        // zero -> "0"
            (-0.0, "0"),       // negative zero normalized to "0"
            (3.25, "3.25"),    // shortest round-trip, not 3.25000000000000017
            (-2.5, "-2.5"),    // sign preserved
            (100.0, "100"),    // integer-valued, no dot
            (0.1, "0.1"),      // shortest, not 0.10000000000000001
            (-3.0, "-3"),      // negative integer-valued -> no dot
            (5_000.0, "5000"), // larger integer-valued
            // No scientific notation even at extreme magnitudes (the ld2string
            // HUMAN property; differs from the RESP3 fpconv ,double encoder).
            (1e-7, "0.0000001"),
        ];
        for &(d, want) in cases {
            assert_eq!(format_human_double(d), want, "format_human_double({d})");
        }
    }

    #[test]
    fn format_human_double_is_not_the_fpconv_double() {
        // Pin the deliberate divergence: at magnitudes where fpconv goes
        // scientific, the INCRBYFLOAT human format stays plain decimal. If these
        // ever converge, the INCRBYFLOAT reply spelling has regressed.
        assert_eq!(format_double(1e-7), "1e-7");
        assert_eq!(format_human_double(1e-7), "0.0000001");
    }

    #[test]
    fn double_differential_resp2_and_resp3_shapes() {
        // The same fpconv string must appear as a RESP3 `,double` and as the body
        // of a RESP2 bulk string.
        let cases: &[(f64, &str)] = &[
            (1e100, "1e+100"),
            (1e-7, "1e-7"),
            (3.0, "3"),
            (100.0, "100"),
            (3.5, "3.5"),
            (0.1, "0.1"),
            (core::f64::consts::PI, "3.141592653589793"),
        ];
        for &(d, s) in cases {
            // RESP3: ,<s>\r\n
            let mut want3 = Vec::new();
            want3.push(b',');
            want3.extend_from_slice(s.as_bytes());
            want3.extend_from_slice(b"\r\n");
            assert_eq!(
                enc(&Value::Double(d), ProtoVersion::Resp3),
                want3,
                "RESP3 {d}"
            );
            // RESP2: $<len>\r\n<s>\r\n
            let want2 = format!("${}\r\n{}\r\n", s.len(), s).into_bytes();
            assert_eq!(
                enc(&Value::Double(d), ProtoVersion::Resp2),
                want2,
                "RESP2 {d}"
            );
        }
    }

    #[test]
    fn double_round_trips_through_parse() {
        // Every formatted double must parse back to the original f64 (shortest
        // round-trip property), across a spread of magnitudes and signs.
        let samples: &[f64] = &[
            0.1,
            3.5,
            core::f64::consts::PI,
            2.5e-8,
            9.9e22,
            -1.234_567_89e-15,
            123_456_789.012_345,
            f64::MIN_POSITIVE,
            -f64::MAX,
            1.0 / 3.0,
        ];
        for &d in samples {
            let s = format_double(d);
            let back: f64 = s.parse().unwrap();
            assert_eq!(
                back.to_bits(),
                d.to_bits(),
                "round-trip failed for {d} -> {s}"
            );
        }
    }

    #[test]
    fn map_shaping() {
        let m = Value::Map(vec![(Value::bulk_str("k"), Value::Integer(1))]);
        assert_eq!(enc(&m, ProtoVersion::Resp3), b"%1\r\n$1\r\nk\r\n:1\r\n");
        // RESP2: flat array of length 2.
        assert_eq!(enc(&m, ProtoVersion::Resp2), b"*2\r\n$1\r\nk\r\n:1\r\n");
    }

    #[test]
    fn pairs_shaping_nested_resp3_flat_resp2() {
        // Two (field, value) pairs, in order.
        let p = Value::Pairs(vec![
            (Value::bulk_str("a"), Value::bulk_str("1")),
            (Value::bulk_str("b"), Value::bulk_str("2")),
        ]);
        // RESP3: NESTED -> outer *2, each pair a *2 sub-array.
        assert_eq!(
            enc(&p, ProtoVersion::Resp3),
            b"*2\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n"
        );
        // RESP2: FLAT -> a single *4 array of the 2n elements in order.
        assert_eq!(
            enc(&p, ProtoVersion::Resp2),
            b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
        );
    }

    #[test]
    fn pairs_preserves_order_and_allows_duplicate_first_elements() {
        // Unlike a Map, Pairs is NOT keyed: a repeated first element is preserved (it must
        // render as an array-of-pairs, not a deduplicated map). Order is preserved too.
        let p = Value::Pairs(vec![
            (Value::bulk_str("x"), Value::Integer(1)),
            (Value::bulk_str("x"), Value::Integer(2)),
        ]);
        // RESP3 nested: both x pairs present, in order.
        assert_eq!(
            enc(&p, ProtoVersion::Resp3),
            b"*2\r\n*2\r\n$1\r\nx\r\n:1\r\n*2\r\n$1\r\nx\r\n:2\r\n"
        );
        // RESP2 flat: x 1 x 2.
        assert_eq!(
            enc(&p, ProtoVersion::Resp2),
            b"*4\r\n$1\r\nx\r\n:1\r\n$1\r\nx\r\n:2\r\n"
        );
    }

    #[test]
    fn pairs_empty_is_an_empty_array_in_both_protos() {
        let p = Value::Pairs(Vec::new());
        assert_eq!(enc(&p, ProtoVersion::Resp3), b"*0\r\n");
        assert_eq!(enc(&p, ProtoVersion::Resp2), b"*0\r\n");
    }

    #[test]
    fn set_and_push_shaping() {
        let s = Value::Set(vec![Value::Integer(1)]);
        assert_eq!(enc(&s, ProtoVersion::Resp3), b"~1\r\n:1\r\n");
        assert_eq!(enc(&s, ProtoVersion::Resp2), b"*1\r\n:1\r\n");
        let p = Value::Push(vec![Value::bulk_str("message")]);
        assert_eq!(enc(&p, ProtoVersion::Resp3), b">1\r\n$7\r\nmessage\r\n");
        assert_eq!(enc(&p, ProtoVersion::Resp2), b"*1\r\n$7\r\nmessage\r\n");

        let words = ["message", "", "a\r\nb"];
        let p = Value::Push(words.map(Value::bulk_str).to_vec());
        for proto in [ProtoVersion::Resp2, ProtoVersion::Resp3] {
            let mut by_ref = Vec::new();
            encode_push_ref(&mut by_ref, &words.map(str::as_bytes), proto);
            assert_eq!(by_ref, enc(&p, proto));
        }
    }

    #[test]
    fn verbatim_shaping() {
        let v = Value::VerbatimString {
            format: *b"txt",
            data: Bytes::from_static(b"hi"),
        };
        assert_eq!(enc(&v, ProtoVersion::Resp3), b"=6\r\ntxt:hi\r\n");
        assert_eq!(enc(&v, ProtoVersion::Resp2), b"$2\r\nhi\r\n");
    }

    #[test]
    fn error_line_and_bulk_error() {
        let e = ErrorReply::wrong_type();
        assert_eq!(
            enc(&Value::Error(e.clone()), ProtoVersion::Resp2),
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        );
        // BulkError under RESP3 uses '!' with the length of "TOKEN msg".
        let be = Value::BulkError(e);
        let out = enc(&be, ProtoVersion::Resp3);
        assert!(out.starts_with(b"!"));
        assert!(out.ends_with(b"\r\n"));
    }

    #[test]
    fn simple_string_sanitizes_newlines() {
        let v = Value::SimpleString("a\r\nb".to_owned());
        assert_eq!(enc(&v, ProtoVersion::Resp2), b"+a  b\r\n");
    }
}

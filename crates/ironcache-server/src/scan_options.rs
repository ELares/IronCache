// SPDX-License-Identifier: MIT OR Apache-2.0
//! What `SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` have in common: their options, and what a reply looks like.
//!
//! The three about a collection look at the cursor first, then at the key, and only then at the options,
//! as Redis does. So a wrong option is no error if there is no such key.

use crate::cmd_util::{ascii_upper, parse_i64};
use crate::glob::glob_match;
use bytes::Bytes;
use ironcache_protocol::{ErrorReply, Value};
use ironcache_storage::ScanCursor;

/// What is scanned. Two of the options are not for everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scanned {
    /// The keys of a database. There is `TYPE`.
    Keys,
    /// The fields of a hash. There is `NOVALUES`.
    Fields,
    /// The members of a set or a sorted set.
    Members,
}

/// See the module documentation.
#[derive(Debug, Clone)]
pub(crate) struct ScanOptions {
    pattern: Option<Bytes>,
    /// How many elements a step looks at, more or less.
    pub(crate) count: usize,
    pub(crate) type_name: Option<Bytes>,
    pub(crate) no_values: bool,
}

impl ScanOptions {
    /// Read the words behind the cursor.
    pub(crate) fn parse(mut words: &[Bytes], scanned: Scanned) -> Result<Self, ErrorReply> {
        let mut options = ScanOptions {
            pattern: None,
            count: 10,
            type_name: None,
            no_values: false,
        };
        while let [name, rest @ ..] = words {
            words = rest;
            let name = ascii_upper(name);
            if name == b"NOVALUES" {
                if scanned != Scanned::Fields {
                    return Err(ErrorReply::err("NOVALUES option can only be used in HSCAN"));
                }
                options.no_values = true;
                continue;
            }
            let [value, rest @ ..] = words else {
                return Err(ErrorReply::syntax_error());
            };
            words = rest;
            match name.as_slice() {
                b"MATCH" => options.pattern = Some(value.clone()).filter(|p| p != "*"),
                b"COUNT" => {
                    let count = parse_i64(value).ok_or_else(ErrorReply::not_an_integer)?;
                    options.count = usize::try_from(count)
                        .ok()
                        .filter(|&count| count > 0)
                        .ok_or_else(ErrorReply::syntax_error)?;
                }
                b"TYPE" if scanned == Scanned::Keys => options.type_name = Some(value.clone()),
                _ => return Err(ErrorReply::syntax_error()),
            }
        }
        Ok(options)
    }

    /// Whether the client wants to have a key, a field or a member with this name.
    pub(crate) fn matches(&self, name: &[u8]) -> bool {
        let pattern = self.pattern.as_ref();
        pattern.is_none_or(|pattern| glob_match(pattern, name))
    }
}

/// Where the next step begins, and what this one has found.
pub(crate) fn scan_reply(next: ScanCursor, found: Vec<Value>) -> Value {
    Value::Array(Some(vec![
        Value::bulk(next.to_token().into_bytes()),
        Value::Array(Some(found)),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_looks_at_ten_unless_the_client_says_otherwise() {
        let count = |words: &str| {
            let words: Vec<Bytes> = words
                .split_whitespace()
                .map(|word| Bytes::copy_from_slice(word.as_bytes()))
                .collect();
            ScanOptions::parse(&words, Scanned::Members).map(|options| options.count)
        };
        assert_eq!(count(""), Ok(10));
        assert_eq!(count("MATCH a*"), Ok(10));
        assert_eq!(count("count 500 match a*"), Ok(500));
        // The last one counts.
        assert_eq!(count("COUNT 500 COUNT 7"), Ok(7));
        assert_eq!(count("COUNT 0"), Err(ErrorReply::syntax_error()));
        assert_eq!(count("COUNT ten"), Err(ErrorReply::not_an_integer()));
    }
}

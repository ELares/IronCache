// SPDX-License-Identifier: MIT OR Apache-2.0
//! The options of `SET`, `MSETEX` and `GETEX`.
//!
//! As in Redis (src/t_string.c, `parseExtendedStringArgumentsOrReply`), all three read them in the same way.
//! The words come first: an option that the command does not have, that does not go together with one before
//! it, or that lacks the word after it is a syntax error, whatever else is wrong. The number of a time to live
//! is looked at after that ([`ExpireKind::deadline`]). An option may come again; then the last number (or the
//! last value to compare with) counts.
//!
//! In one case this is stricter than Redis 8.4, which lets `NX` and `XX` pass after `IFEQ` and `IFNE`, although
//! it says that only one of the four can be given.

use crate::cmd_expire::ExpireKind;
use crate::cmd_util::ascii_upper;
use bytes::Bytes;
use ironcache_protocol::ErrorReply;
use ironcache_storage::{ExpireWrite, UnixMillis};
use std::mem::{discriminant, replace};

/// Whose options they are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Of {
    /// `[NX | XX | IFEQ value | IFNE value] [GET] [EX s | PX ms | EXAT s | PXAT ms | KEEPTTL]`
    Set,
    /// `[NX | XX] [EX s | PX ms | EXAT s | PXAT ms | KEEPTTL]`
    Msetex,
    /// `[EX s | PX ms | EXAT s | PXAT ms | PERSIST]`
    Getex,
}

/// What the options of a command say.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StringOptions<'a> {
    pub(crate) condition: Condition<'a>,
    /// `GET`: the reply is the value that was there before.
    pub(crate) get: bool,
    pub(crate) ttl: Ttl<'a>,
}

/// What has to be true of a key, or it is not set.
///
/// `IFEQ` and `IFNE` are those of Redis 8.4 (#412). Its `IFDEQ` and `IFDNE`, which compare a digest of the
/// value, are missing here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Condition<'a> {
    #[default]
    Anyway,
    /// `NX`: there is no such key.
    Missing,
    /// `XX`: there is one.
    Exists,
    /// `IFEQ`: this is its value. So a key that does not exist is not created.
    Equal(&'a [u8]),
    /// `IFNE`: this is not its value. So a key that does not exist is created.
    Different(&'a [u8]),
}

impl Condition<'_> {
    /// Whether it has to be compared with the value that is there.
    pub(crate) fn is_about_the_value(self) -> bool {
        matches!(self, Condition::Equal(_) | Condition::Different(_))
    }

    /// Whether the key may be set. `value` is the string that is there now, if anybody has looked at it.
    pub(crate) fn allows(self, is_there: bool, value: Option<&[u8]>) -> bool {
        match self {
            Condition::Anyway => true,
            Condition::Missing => !is_there,
            Condition::Exists => is_there,
            Condition::Equal(other) => value == Some(other),
            Condition::Different(other) => value != Some(other),
        }
    }
}

/// What becomes of the time to live of a key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Ttl<'a> {
    /// There is no option for it: `GETEX` leaves it as it is, and a key that is set has none any more.
    #[default]
    Unsaid,
    /// `KEEPTTL`: it stays as it is.
    Keep,
    /// `PERSIST`: the key has none any more.
    Remove,
    /// `EX`, `PX`, `EXAT` or `PXAT`, and the word after it. Nobody has looked at that one yet.
    Set(ExpireKind, &'a [u8]),
}

impl Ttl<'_> {
    /// What it means for a key that `command` sets.
    pub(crate) fn of_a_new_value(
        self,
        now: UnixMillis,
        command: &str,
    ) -> Result<ExpireWrite, ErrorReply> {
        Ok(match self {
            Ttl::Unsaid | Ttl::Remove => ExpireWrite::Clear,
            Ttl::Keep => ExpireWrite::Keep,
            Ttl::Set(kind, number) => ExpireWrite::Set(kind.deadline(number, now, command)?),
        })
    }
}

impl<'a> StringOptions<'a> {
    pub(crate) fn parse(of: Of, words: &'a [Bytes]) -> Result<Self, ErrorReply> {
        let mut options = Self::default();
        let mut words = words.iter().map(Bytes::as_ref);
        while let Some(word) = words.next() {
            let word = ascii_upper(word);
            let is_fine = match word.as_slice() {
                b"NX" if of != Of::Getex => options.only_if(Condition::Missing),
                b"XX" if of != Of::Getex => options.only_if(Condition::Exists),
                b"IFEQ" if of == Of::Set => words
                    .next()
                    .is_some_and(|value| options.only_if(Condition::Equal(value))),
                b"IFNE" if of == Of::Set => words
                    .next()
                    .is_some_and(|value| options.only_if(Condition::Different(value))),
                b"GET" if of == Of::Set => {
                    options.get = true;
                    true
                }
                b"KEEPTTL" if of != Of::Getex => options.lives(Ttl::Keep),
                b"PERSIST" if of == Of::Getex => options.lives(Ttl::Remove),
                option => ExpireKind::of_option(option)
                    .zip(words.next())
                    .is_some_and(|(kind, number)| options.lives(Ttl::Set(kind, number))),
            };
            if !is_fine {
                return Err(ErrorReply::syntax_error());
            }
        }
        Ok(options)
    }

    /// Note the condition. Returns whether there was none before, or the same option.
    fn only_if(&mut self, condition: Condition<'a>) -> bool {
        let before = replace(&mut self.condition, condition);
        before == Condition::Anyway || discriminant(&before) == discriminant(&condition)
    }

    /// Note what becomes of the time to live. Returns whether nothing was said about it before, or the same
    /// option.
    fn lives(&mut self, ttl: Ttl<'a>) -> bool {
        match (replace(&mut self.ttl, ttl), ttl) {
            (Ttl::Unsaid, _) => true,
            (Ttl::Set(before, _), Ttl::Set(kind, _)) => before == kind,
            (before, _) => before == ttl,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Read the options, and hand them to `look`.
    fn read<T>(of: Of, words: &str, look: impl FnOnce(Option<StringOptions<'_>>) -> T) -> T {
        let words: Vec<Bytes> = words
            .split_whitespace()
            .map(|word| Bytes::copy_from_slice(word.as_bytes()))
            .collect();
        match StringOptions::parse(of, &words) {
            Ok(options) => look(Some(options)),
            Err(error) => {
                assert_eq!(error, ErrorReply::syntax_error());
                look(None)
            }
        }
    }

    #[test]
    fn each_command_has_its_own_options() {
        let all = [Of::Set, Of::Msetex, Of::Getex];
        for (words, who) in [
            ("", &all[..]),
            ("NX", &all[..2]),
            ("xx", &all[..2]),
            ("IFEQ a", &all[..1]),
            ("ifne a", &all[..1]),
            ("GET", &all[..1]),
            ("KeepTTL", &all[..2]),
            ("PERSIST", &all[2..]),
            ("EX 1", &all[..]),
            ("px 1", &all[..]),
            ("ExAt 1", &all[..]),
            ("PXAT 1", &all[..]),
            ("NO", &[]),
            ("1", &[]),
            // The word after it is missing.
            ("IFEQ", &[]),
            ("IFNE", &[]),
            ("EX", &[]),
            ("PX", &[]),
            ("EXAT", &[]),
            ("PXAT", &[]),
        ] {
            for of in all {
                let is_known = read(of, words, |options| options.is_some());
                assert_eq!(is_known, who.contains(&of), "{of:?} {words}");
            }
        }
    }

    #[test]
    fn an_option_may_come_again_but_not_with_another_one_for_the_same_thing() {
        let conditions = ["NX", "XX", "IFEQ a", "IFNE a"];
        let ttls = ["KEEPTTL", "EX 1", "PX 1", "EXAT 1", "PXAT 1"];
        for options in [&conditions[..], &ttls] {
            for first in options {
                for second in options {
                    let words = format!("{first} GET {second} GET");
                    let is_known = read(Of::Set, &words, |options| options.is_some());
                    assert_eq!(is_known, first == second, "{words}");
                }
            }
        }
        for (words, is_fine) in [
            ("PERSIST PERSIST", true),
            ("PERSIST EX 1", false),
            ("EX 1 PERSIST", false),
            ("EX 1 EX 1", true),
            ("EX 1 PX 1", false),
        ] {
            let is_known = read(Of::Getex, words, |options| options.is_some());
            assert_eq!(is_known, is_fine, "{words}");
        }
    }

    #[test]
    fn the_last_number_counts_and_nobody_has_looked_at_it() {
        read(Of::Set, "EX 1 ifeq 1 EX no GET ifeq 2", |options| {
            let expected = StringOptions {
                condition: Condition::Equal(b"2"),
                get: true,
                ttl: Ttl::Set(ExpireKind::Seconds, b"no"),
            };
            assert_eq!(options, Some(expected));
        });
        // The word after such an option is always its number, and the one after IFEQ is always a value.
        read(Of::Set, "IFEQ NX PXAT KEEPTTL", |options| {
            let expected = StringOptions {
                condition: Condition::Equal(b"NX"),
                get: false,
                ttl: Ttl::Set(ExpireKind::MillisAt, b"KEEPTTL"),
            };
            assert_eq!(options, Some(expected));
        });
    }

    #[test]
    fn a_condition_is_about_the_key_or_about_its_value() {
        for (condition, missing, equal, different) in [
            (Condition::Anyway, true, true, true),
            (Condition::Missing, true, false, false),
            (Condition::Exists, false, true, true),
            (Condition::Equal(b"a"), false, true, false),
            (Condition::Different(b"a"), true, false, true),
        ] {
            assert_eq!(condition.allows(false, None), missing, "{condition:?}");
            assert_eq!(condition.allows(true, Some(b"a")), equal, "{condition:?}");
            assert_eq!(
                condition.allows(true, Some(b"b")),
                different,
                "{condition:?}"
            );
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! The sums of `INCRBYFLOAT` and `HINCRBYFLOAT`.
//!
//! An `f64` is not good enough for them. There 0.1 + 0.2 is 0.30000000000000004, and 100000000000000016 becomes another
//! number when 0 is added to it. Redis takes the largest floats of the machine (`long double`) and writes 17 places of
//! them. Here a number is a whole one, in units of the last of these places, so nothing gets lost.

use crate::cmd_util::parse_f64;
use ironcache_protocol::format_human_double;

/// How many places after the point are written, as in Redis (src/util.c, `ld2string`).
const PLACES: usize = 17;

/// 1, in units of the last place.
const ONE: u128 = 10_u128.pow(PLACES as u32);

/// The sum of two numbers as Redis writes it: without an exponent, and without zeros at the end. [`parse_f64`] has to
/// accept both of them. `None`: the sum is infinite, or it is none (infinity - infinity).
///
/// Above 10^21 it is only as exact as an `f64`.
pub(crate) fn sum(a: &[u8], b: &[u8]) -> Option<String> {
    let units = in_units(a).zip(in_units(b));
    if let Some(sum) = units.and_then(|(a, b)| a.checked_add(b)) {
        return Some(written(sum));
    }
    let sum = parse_f64(a)? + parse_f64(b)?;
    sum.is_finite().then(|| format_human_double(sum))
}

/// This number in units of the last place, rounded to a whole one. `None` if that is too large, or infinite.
fn in_units(number: &[u8]) -> Option<i128> {
    let number = std::str::from_utf8(number).ok()?;
    let (is_negative, number) = match number.strip_prefix('-') {
        Some(number) => (true, number),
        None => (false, number.strip_prefix('+').unwrap_or(number)),
    };
    let (number, exponent) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
    let (whole, places) = number.split_once('.').unwrap_or((number, ""));
    // So many digits are needed to get to the last place.
    let needed = i64::try_from(whole.len() + PLACES).ok()?;
    let mut needed = exponent.parse::<i64>().ok()?.checked_add(needed)?;
    let mut units: i128 = 0;
    for digit in whole.chars().chain(places.chars()) {
        let digit = i128::from(digit.to_digit(10)?);
        if needed <= 0 {
            // The first one after the last place says whether to round up.
            let is_more = needed == 0 && digit >= 5;
            units = units.checked_add(i128::from(is_more))?;
            break;
        }
        needed -= 1;
        units = units.checked_mul(10)?.checked_add(digit)?;
    }
    if needed > 0 && units > 0 {
        // The digits that are not there are zeros.
        let zeros = u32::try_from(needed).ok()?;
        units = units.checked_mul(10_i128.checked_pow(zeros)?)?;
    }
    Some(if is_negative { -units } else { units })
}

/// Write the number that is so many `units`.
fn written(units: i128) -> String {
    let sign = if units < 0 { "-" } else { "" };
    let units = units.unsigned_abs();
    let (whole, places) = (units / ONE, units % ONE);
    let number = format!("{sign}{whole}.{places:0PLACES$}");
    let number = number.trim_end_matches('0');
    number.strip_suffix('.').unwrap_or(number).to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_env::{Rng, SplitMix64};

    #[test]
    fn sums_are_exact() {
        for (a, b, expected) in [
            ("0", "10.5", "10.5"),
            ("10.5", "0.1", "10.6"),
            ("0.1", "0.2", "0.3"),
            ("-0.1", "-0.2", "-0.3"),
            ("3.0e3", "2e2", "3200"),
            ("1.5", "-1.5", "0"),
            ("-1", "0.75", "-0.25"),
            ("100", "00.0", "100"),
            // The same numbers in other words. The sum of two `f64` would be another one.
            ("+.1", "0.2", "0.3"),
            ("1E-1", "2e-1", "0.3"),
            ("1e+17", "16.", "100000000000000016"),
            // An `f64` does not have these.
            ("100000000000000016", "0", "100000000000000016"),
            ("9223372036854775807", "1", "9223372036854775808"),
            ("-9007199254740993", "0.5", "-9007199254740992.5"),
            (
                "123456789012345678901",
                "0.00000000000000001",
                "123456789012345678901.00000000000000001",
            ),
            // There are 17 places.
            (
                "0.00000000000000001",
                "0.00000000000000002",
                "0.00000000000000003",
            ),
            ("3.14159265358979323846", "0", "3.14159265358979324"),
            ("0.000000000000000004", "0", "0"),
            ("0.000000000000000005", "0", "0.00000000000000001"),
            ("-9.999999999999999995", "0", "-10"),
            ("5e-19", "1", "1"),
            ("1e-400", "2", "2"),
            ("0e999999999999", "100000000000000016", "100000000000000016"),
            ("0.0000000000000000000000000000000000001e40", "0", "1000"),
        ] {
            assert_eq!(
                sum(a.as_bytes(), b.as_bytes()).as_deref(),
                Some(expected),
                "{a} + {b}"
            );
        }
    }

    #[test]
    fn very_large_numbers_are_floats() {
        for (a, b, expected) in [
            ("1e21", "0.5", Some("1000000000000000000000.5")),
            ("1e22", "0.5", Some("10000000000000000000000")),
            ("1e22", "-1e22", Some("0")),
            ("-2e25", "1e25", Some("-10000000000000000000000000")),
            // The largest that there is room for, and a little more.
            (
                "1701411834604692317316.87303715884105727",
                "0",
                Some("1701411834604692317316.87303715884105727"),
            ),
            (
                "1701411834604692317316.87303715884105727",
                "0.00000000000000001",
                Some("1701411834604692400000"),
            ),
            (
                "1701411834604692317316.873037158841057275",
                "0",
                Some("1701411834604692400000"),
            ),
            ("1e308", "1e308", None),
            ("1e400", "1", None),
            ("inf", "1", None),
            ("inf", "-inf", None),
            ("1", "-infinity", None),
        ] {
            assert_eq!(
                sum(a.as_bytes(), b.as_bytes()).as_deref(),
                expected,
                "{a} + {b}"
            );
        }
    }

    #[test]
    fn a_number_is_the_same_however_it_is_written() {
        let mut dice = SplitMix64::new(7);
        for _ in 0..20_000 {
            let bits = dice.gen_below(127) as u32;
            let number = (u128::from(dice.next_u64()) << 64) | u128::from(dice.next_u64());
            let units = (number >> (128 - bits.max(1))) as i128;
            let units = if dice.gen_below(2) == 0 {
                units
            } else {
                -units
            };
            let plain = written(units);
            assert_eq!(in_units(plain.as_bytes()), Some(units), "{plain}");
            // The same with the point somewhere else.
            let sign = if units < 0 { "-" } else { "" };
            let digits = units.unsigned_abs().to_string();
            let at = dice.gen_below(digits.len() as u64 + 1) as usize;
            let (whole, places) = digits.split_at(at);
            let exponent = places.len() as i64 - PLACES as i64;
            let other = format!("{sign}00{whole}.{places}0e{exponent}");
            assert_eq!(
                in_units(other.as_bytes()),
                Some(units),
                "{other} is {plain}"
            );
        }
    }
}

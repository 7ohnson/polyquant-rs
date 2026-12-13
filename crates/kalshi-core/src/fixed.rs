//! Fixed-point numbers. Prices are integers of 1e-4 dollars (the finest tick is 0.1 cent), quantities are
//! integers of 0.01 contracts (`*_fp` fields carry two decimals), so applying thousands of deltas to a book
//! accumulates no floating-point error.

use serde::de::{self, Deserializer, Visitor};
use serde::Deserialize;
use std::borrow::Cow;
use std::fmt;

/// Price units per dollar.
pub const PX_SCALE: i64 = 10_000;
/// Quantity units per contract.
pub const QTY_SCALE: i64 = 100;

/// Decimal string times 10^digits, half away from zero beyond that precision. `None` when malformed.
pub fn parse_fixed(s: &str, digits: u32) -> Option<i64> {
    let s = s.trim();
    let (neg, body) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if body.is_empty() {
        return None;
    }
    let (int_part, frac_part) = match body.find('.') {
        Some(i) => (&body[..i], &body[i + 1..]),
        None => (body, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if body.contains(['e', 'E']) {
        // Scientific notation is rare enough to take the float path.
        let v: f64 = s.parse().ok()?;
        return Some(f64_to_fixed(v, digits));
    }
    let mut v: i64 = 0;
    for b in int_part.bytes() {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add((b - b'0') as i64)?;
    }
    let fb = frac_part.as_bytes();
    for i in 0..digits as usize {
        let d = match fb.get(i) {
            Some(b) if b.is_ascii_digit() => (b - b'0') as i64,
            Some(_) => return None,
            None => 0,
        };
        v = v.checked_mul(10)?.checked_add(d)?;
    }
    if let Some(&b) = fb.get(digits as usize) {
        if !b.is_ascii_digit() {
            return None;
        }
        if b >= b'5' {
            v += 1;
        }
    }
    if fb
        .iter()
        .skip(digits as usize + 1)
        .any(|b| !b.is_ascii_digit())
    {
        return None;
    }
    Some(if neg { -v } else { v })
}

pub fn f64_to_fixed(v: f64, digits: u32) -> i64 {
    (v * 10f64.powi(digits as i32)).round() as i64
}

/// A JSON field that may be a numeric string ("0.9600") or a number (96 / 0.96).
#[derive(Debug, Clone, PartialEq)]
pub enum Num<'a> {
    Str(Cow<'a, str>),
    F(f64),
    I(i64),
}

impl Num<'_> {
    /// Value times 10^digits. Strings are parsed exactly.
    pub fn fixed(&self, digits: u32) -> Option<i64> {
        match self {
            Num::Str(s) => parse_fixed(s, digits),
            Num::F(f) if f.is_finite() => Some(f64_to_fixed(*f, digits)),
            Num::F(_) => None,
            Num::I(i) => i.checked_mul(10i64.pow(digits)),
        }
    }
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Num::Str(s) => s.trim().parse::<f64>().ok(),
            Num::F(f) => Some(*f),
            Num::I(i) => Some(*i as f64),
        }
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for Num<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Num<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("number or numeric string")
            }
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(Num::Str(Cow::Borrowed(v)))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(Num::Str(Cow::Owned(v.to_owned())))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(Num::Str(Cow::Owned(v)))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(Num::I(v))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(i64::try_from(v).map(Num::I).unwrap_or(Num::F(v as f64)))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(Num::F(v))
            }
        }
        d.deserialize_any(V)
    }
}

/// Round to `n` decimals, exactly as the decimal expansion of the binary value rounds (ties to even).
pub fn round_dp(x: f64, n: usize) -> f64 {
    format!("{x:.n$}").parse().unwrap_or(x)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_parse() {
        assert_eq!(parse_fixed("0.9600", 4), Some(9600));
        assert_eq!(parse_fixed("0.955", 4), Some(9550));
        assert_eq!(parse_fixed("-54.00", 2), Some(-5400));
        assert_eq!(parse_fixed("12", 2), Some(1200));
        assert_eq!(parse_fixed(".5", 2), Some(50));
        assert_eq!(parse_fixed("0.12345", 4), Some(1235));
        assert_eq!(parse_fixed("abc", 2), None);
        assert_eq!(parse_fixed("", 2), None);
        assert_eq!(parse_fixed("-", 2), None);
        assert_eq!(parse_fixed("1e2", 2), Some(10000));
    }

    #[test]
    fn num_any() {
        let v: Vec<Num> = serde_json::from_str(r#"["0.96", 96, 0.5]"#).unwrap();
        assert_eq!(v[0].fixed(4), Some(9600));
        assert_eq!(v[1].fixed(2), Some(9600));
        assert_eq!(v[2].fixed(4), Some(5000));
    }

    #[test]
    fn round_dp_uses_the_binary_value() {
        assert_eq!(round_dp(1.0005, 3), 1.0); // the double is slightly below 1.0005
        assert_eq!(round_dp(0.125, 2), 0.12);
        assert_eq!(round_dp(60029.5, 4), 60029.5);
        assert!(round_dp(f64::NAN, 2).is_nan());
    }
}

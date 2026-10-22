use serde::de::{self, Deserializer, Visitor};
use serde::Deserialize;
use std::borrow::Cow;
use std::fmt;

pub const PX_SCALE: i64 = 10_000;
pub const QTY_SCALE: i64 = 100;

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

#[derive(Debug, Clone, PartialEq)]
pub enum Num<'a> {
    Str(Cow<'a, str>),
    F(f64),
    I(i64),
}

impl Num<'_> {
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
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(Num::I(v as i64))
            }
        }
        d.deserialize_any(V)
    }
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
        let v: Vec<Num> = serde_json::from_str(r#"["0.96", 96, 0.5, true]"#).unwrap();
        assert_eq!(v[0].fixed(4), Some(9600));
        assert_eq!(v[1].fixed(2), Some(9600));
        assert_eq!(v[2].fixed(4), Some(5000));
        assert_eq!(v[3].as_f64(), Some(1.0));
    }
}

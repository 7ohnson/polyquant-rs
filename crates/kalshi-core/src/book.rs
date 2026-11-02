use crate::fixed::{Num, PX_SCALE, QTY_SCALE};
use serde::Deserialize;
use serde_json::Value;
use std::borrow::Cow;

pub const NPX: usize = PX_SCALE as usize + 1;
const WORDS: usize = NPX.div_ceil(64);

#[derive(Clone)]
pub struct Side {
    qty: Box<[i64]>,
    occ: [u64; WORDS],
    levels: usize,
}

impl Default for Side {
    fn default() -> Self {
        Side {
            qty: vec![0; NPX].into_boxed_slice(),
            occ: [0; WORDS],
            levels: 0,
        }
    }
}

impl Side {
    pub fn clear(&mut self) {
        for w in 0..WORDS {
            let mut bits = self.occ[w];
            while bits != 0 {
                let b = bits.trailing_zeros() as usize;
                self.qty[w * 64 + b] = 0;
                bits &= bits - 1;
            }
            self.occ[w] = 0;
        }
        self.levels = 0;
    }

    pub fn set(&mut self, px: usize, q: i64) {
        let (w, b) = (px / 64, px % 64);
        let had = self.occ[w] >> b & 1 == 1;
        if q > 0 {
            self.qty[px] = q;
            if !had {
                self.occ[w] |= 1 << b;
                self.levels += 1;
            }
        } else if had {
            self.qty[px] = 0;
            self.occ[w] &= !(1 << b);
            self.levels -= 1;
        }
    }

    #[inline]
    pub fn add(&mut self, px: usize, dq: i64) {
        let nq = self.qty[px] + dq;
        self.set(px, nq);
    }

    pub fn get(&self, px: usize) -> i64 {
        self.qty[px]
    }

    pub fn len(&self) -> usize {
        self.levels
    }

    pub fn is_empty(&self) -> bool {
        self.levels == 0
    }

    pub fn iter_desc(&self) -> impl Iterator<Item = (usize, i64)> + '_ {
        (0..WORDS).rev().flat_map(move |w| {
            let mut bits = self.occ[w];
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let b = 63 - bits.leading_zeros() as usize;
                bits &= !(1u64 << b);
                let px = w * 64 + b;
                Some((px, self.qty[px]))
            })
        })
    }

    pub fn best(&self) -> Option<(usize, i64)> {
        self.iter_desc().next()
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct L1 {
    pub yes_bid: Option<f64>,
    pub yes_bid_sz: Option<f64>,
    pub yes_ask: Option<f64>,
    pub yes_ask_sz: Option<f64>,
    pub yes_bid_depth5: Option<f64>,
    pub yes_ask_depth5: Option<f64>,
}

#[derive(Clone, Default)]
pub struct Book {
    pub ticker: String,
    pub yes: Side,
    pub no: Side,
    pub valid: bool,
    pub seq: Option<i64>,
    pub last_recv_ns: Option<i64>,
    pub last_srv_ms: Option<i64>,
    pub last_clock: Option<i64>,
}

#[derive(Deserialize, Default)]
pub struct DeltaMsg<'a> {
    #[serde(borrow, default)]
    pub market_ticker: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    pub side: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    pub price_dollars: Option<Num<'a>>,
    #[serde(borrow, default)]
    pub price: Option<Num<'a>>,
    #[serde(borrow, default)]
    pub delta_fp: Option<Num<'a>>,
    #[serde(borrow, default)]
    pub delta: Option<Num<'a>>,
    #[serde(default, deserialize_with = "de_clock")]
    pub clock: Option<i64>,
}

#[derive(Deserialize, Default)]
pub struct TopClock {
    #[serde(default, deserialize_with = "de_clock")]
    pub clock: Option<i64>,
}

pub fn de_clock<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    struct V;
    impl<'de> serde::de::Visitor<'de> for V {
        type Value = Option<i64>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("clock")
        }
        fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
            Ok(i64::try_from(v).ok())
        }
        fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
            Ok(v.is_finite().then_some(v.trunc() as i64))
        }
        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D2: serde::Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            d.deserialize_any(self)
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut a: A,
        ) -> Result<Self::Value, A::Error> {
            while a.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut a: A,
        ) -> Result<Self::Value, A::Error> {
            while a
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }
    d.deserialize_any(V)
}

pub fn value_clock(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64().or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite())
                .map(|f| f.trunc() as i64)
        }),
        _ => None,
    }
}

impl DeltaMsg<'_> {
    pub fn px_qty(&self) -> Option<(usize, i64)> {
        let px = match &self.price_dollars {
            Some(p) => p.fixed(4),
            None => self.price.as_ref().and_then(|c| c.fixed(2)),
        }?;
        let q = match &self.delta_fp {
            Some(q) => q.fixed(2),
            None => self.delta.as_ref().and_then(|q| q.fixed(2)),
        }?;
        px_index(px).map(|p| (p, q))
    }
}

#[inline]
pub fn px_index(px: i64) -> Option<usize> {
    if (0..=PX_SCALE).contains(&px) {
        Some(px as usize)
    } else {
        None
    }
}

#[inline]
pub fn px_f64(px: usize) -> f64 {
    px as f64 / PX_SCALE as f64
}

#[inline]
pub fn qty_f64(q: i64) -> f64 {
    q as f64 / QTY_SCALE as f64
}

fn level_pair(lv: &Value, cents: bool) -> Option<(usize, i64)> {
    let a = lv.as_array()?;
    let p = value_num(a.first()?)?;
    let q = value_num(a.get(1)?)?;
    let px = if cents { p.fixed(2) } else { p.fixed(4) }?;
    Some((px_index(px)?, q.fixed(2)?))
}

fn value_num(v: &Value) -> Option<Num<'_>> {
    match v {
        Value::String(s) => Some(Num::Str(Cow::Borrowed(s))),
        Value::Number(n) => n.as_i64().map(Num::I).or_else(|| n.as_f64().map(Num::F)),
        _ => None,
    }
}

pub fn parse_levels(d: &Value, side: &str) -> Vec<(usize, i64)> {
    for (key, cents) in [
        (format!("{side}_dollars_fp"), false),
        (format!("{side}_dollars"), false),
        (side.to_string(), true),
    ] {
        match d.get(&key) {
            None | Some(Value::Null) => continue,
            Some(v) => {
                return v
                    .as_array()
                    .map(|a| a.iter().filter_map(|lv| level_pair(lv, cents)).collect())
                    .unwrap_or_default();
            }
        }
    }
    Vec::new()
}

impl Book {
    pub fn new(ticker: &str) -> Self {
        Book {
            ticker: ticker.to_string(),
            ..Default::default()
        }
    }

    pub fn apply_snapshot(
        &mut self,
        d: &Value,
        seq: Option<i64>,
        recv_ns: Option<i64>,
        clock: Option<i64>,
    ) {
        self.yes.clear();
        self.no.clear();
        for (p, q) in parse_levels(d, "yes") {
            if q > 0 {
                self.yes.set(p, q);
            }
        }
        for (p, q) in parse_levels(d, "no") {
            if q > 0 {
                self.no.set(p, q);
            }
        }
        self.valid = true;
        self.seq = seq;
        self.last_recv_ns = recv_ns;
        self.last_clock = clock;
    }

    #[inline]
    pub fn apply_delta(
        &mut self,
        d: &DeltaMsg,
        seq: Option<i64>,
        recv_ns: Option<i64>,
        clock: Option<i64>,
    ) -> bool {
        if !self.valid {
            return false;
        }
        let Some((p, q)) = d.px_qty() else {
            return false;
        };
        match d.side.as_deref() {
            Some("yes") => self.yes.add(p, q),
            Some("no") => self.no.add(p, q),
            _ => return false,
        }
        self.seq = seq;
        self.last_recv_ns = recv_ns;
        self.last_clock = clock;
        true
    }

    pub fn l1(&self) -> L1 {
        if !self.valid {
            return L1::default();
        }
        let top = |s: &Side| -> (Option<(usize, i64)>, i64) {
            let mut it = s.iter_desc().take(5);
            let first = it.next();
            let rest: i64 = it.map(|(_, q)| q).sum();
            (first, first.map(|(_, q)| q).unwrap_or(0) + rest)
        };
        let (yb, yd) = top(&self.yes);
        let (nb, nd) = top(&self.no);
        L1 {
            yes_bid: yb.map(|(p, _)| px_f64(p)),
            yes_bid_sz: yb.map(|(_, q)| qty_f64(q)),
            yes_ask: nb.map(|(p, _)| px_f64(NPX - 1 - p)),
            yes_ask_sz: nb.map(|(_, q)| qty_f64(q)),
            yes_bid_depth5: Some(qty_f64(yd)),
            yes_ask_depth5: Some(qty_f64(nd)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn snap(yes: &[(f64, f64)], no: &[(f64, f64)]) -> Value {
        let f = |v: &[(f64, f64)]| {
            v.iter()
                .map(|(p, q)| json!([format!("{p:.4}"), format!("{q:.2}")]))
                .collect::<Vec<_>>()
        };
        json!({"market_ticker": "T", "yes_dollars_fp": f(yes), "no_dollars_fp": f(no)})
    }

    fn delta(side: &str, p: f64, d: f64) -> String {
        format!(
            r#"{{"market_ticker":"T","price_dollars":"{p:.4}","delta_fp":"{d:.2}","side":"{side}"}}"#
        )
    }

    #[test]
    fn snapshot_delta_l1_matches_python() {
        let mut b = Book::new("T");
        b.apply_snapshot(
            &snap(
                &[(0.88, 500.0), (0.87, 10.0)],
                &[(0.10, 200.0), (0.09, 300.0)],
            ),
            Some(1),
            Some(1),
            None,
        );
        let l = b.l1();
        assert_eq!(
            (l.yes_bid, l.yes_bid_sz, l.yes_ask, l.yes_ask_sz),
            (Some(0.88), Some(500.0), Some(0.90), Some(200.0))
        );
        assert_eq!(l.yes_ask_depth5, Some(500.0));
        let s = delta("no", 0.10, -200.0);
        assert!(b.apply_delta(&serde_json::from_str(&s).unwrap(), Some(2), Some(2), None));
        assert_eq!(
            (b.l1().yes_ask, b.l1().yes_ask_sz),
            (Some(0.91), Some(300.0))
        );
        let s = delta("yes", 0.89, 7.0);
        b.apply_delta(&serde_json::from_str(&s).unwrap(), Some(3), Some(3), None);
        assert_eq!(b.l1().yes_bid, Some(0.89));
        assert_eq!(b.seq, Some(3));
        let mut b2 = Book::new("T");
        b2.apply_snapshot(
            &json!({"yes": [[88, 5]], "no": [[10, 2]]}),
            None,
            None,
            None,
        );
        assert_eq!((b2.l1().yes_bid, b2.l1().yes_ask), (Some(0.88), Some(0.90)));
    }

    #[test]
    fn deci_cent_and_fallback_fields() {
        let mut b = Book::new("T");
        b.apply_snapshot(
            &json!({"yes_dollars": [["0.955", "3"]], "no_dollars": []}),
            None,
            None,
            None,
        );
        assert_eq!(b.l1().yes_bid, Some(0.955));
        assert_eq!(b.l1().yes_ask, None);
        assert_eq!(b.l1().yes_ask_depth5, Some(0.0));
        let d: DeltaMsg = serde_json::from_str(r#"{"side":"no","price":3,"delta":12}"#).unwrap();
        assert!(b.apply_delta(&d, None, None, None));
        assert_eq!(
            (b.l1().yes_ask, b.l1().yes_ask_sz),
            (Some(0.97), Some(12.0))
        );
        let bad: DeltaMsg =
            serde_json::from_str(r#"{"side":"maybe","price":3,"delta":12}"#).unwrap();
        assert!(!b.apply_delta(&bad, None, None, None));
        assert!(!Book::new("X").apply_delta(&d, None, None, None));
        assert_eq!(Book::new("X").l1(), L1::default());
    }

    #[test]
    fn delta_clock_lenient() {
        let p = |c: &str| -> Option<i64> {
            let s = format!(
                r#"{{"side":"yes","price_dollars":"0.5000","delta_fp":"1.00","clock":{c}}}"#
            );
            let d: DeltaMsg = serde_json::from_str(&s).unwrap();
            assert_eq!(d.px_qty(), Some((5000, 100)));
            d.clock
        };
        assert_eq!(p("105"), Some(105));
        assert_eq!(p("1.9"), Some(1));
        assert_eq!(p("null"), None);
        assert_eq!(p("true"), None);
        assert_eq!(p(r#""7""#), None);
        assert_eq!(p(r#"{"a":[1,2]}"#), None);
        let d: DeltaMsg = serde_json::from_str(r#"{"side":"yes"}"#).unwrap();
        assert_eq!(d.clock, None);
        let t: TopClock = serde_json::from_str(
            r#"{"type":"orderbook_delta","sid":1,"seq":2,"msg":{"clock":3},"clock":9}"#,
        )
        .unwrap();
        assert_eq!(t.clock, Some(9));
        let t: TopClock =
            serde_json::from_str(r#"{"type":"orderbook_delta","msg":{"clock":3}}"#).unwrap();
        assert_eq!(t.clock, None);
        assert_eq!(value_clock(Some(&json!(12))), Some(12));
        assert_eq!(value_clock(Some(&json!("12"))), None);
        assert_eq!(value_clock(None), None);
    }

    #[test]
    fn depth5_and_removal() {
        let mut s = Side::default();
        for (i, p) in [100usize, 200, 300, 400, 500, 600, 9999, 10000, 0]
            .iter()
            .enumerate()
        {
            s.set(*p, (i as i64 + 1) * 100);
        }
        let v: Vec<_> = s.iter_desc().map(|x| x.0).collect();
        assert_eq!(v, vec![10000, 9999, 600, 500, 400, 300, 200, 100, 0]);
        s.add(10000, -800);
        assert_eq!(s.best(), Some((9999, 700)));
        assert_eq!(s.len(), 8);
        s.clear();
        assert!(s.is_empty() && s.best().is_none() && s.get(9999) == 0);
    }
}

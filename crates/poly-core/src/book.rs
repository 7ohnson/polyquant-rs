//! Local order book of one token, kept in sync with the market channel.
//!
//! Only the Up token is followed. The exchange keeps one book per market and shows every order on both
//! tokens, mirrored at `1 - price`, so the Up token's asks are the Down token's bids. One token means both
//! sides always change together.

use crate::num;
use market::Level;
use serde_json::Value;
use std::collections::BTreeMap;

/// Levels per side handed to the strategy. The far end of a book is mostly resting one-cent orders, and
/// recording all of it would make tapes many times larger.
pub const DEPTH: usize = 12;

/// What to do after a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    Ok,
    /// Nothing for this token, a duplicate, or an update older than the snapshot.
    Ignored,
    /// An update was missed. The book is void until a new snapshot arrives.
    Resync,
}

/// Prices in ten-thousandths of a dollar, sizes as sent.
#[derive(Debug, Default)]
pub struct TokenBook {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
    valid: bool,
    /// Publisher instance and number of the last applied change. `None` while the feed is unsequenced.
    cursor: Option<(String, u64)>,
    /// Exchange time of the last applied message, milliseconds.
    pub exch_ms: i64,
}

fn price_key(v: &Value) -> Option<u64> {
    let p = num(v)?;
    (0.0..=1.0)
        .contains(&p)
        .then(|| (p * 10_000.0).round() as u64)
}

fn level(v: &Value) -> Option<(u64, f64)> {
    Some((
        price_key(&v["price"])?,
        num(&v["size"]).filter(|s| *s >= 0.0)?,
    ))
}

fn cursor_of(v: &Value) -> Option<(String, u64)> {
    let epoch = v["epoch"].as_str().filter(|e| !e.is_empty())?;
    Some((epoch.into(), v["seq"].as_u64()?))
}

impl TokenBook {
    pub fn invalidate(&mut self) {
        self.valid = false;
    }

    /// Usable: in sync and not crossed. A crossed book means one half of a change has arrived and the
    /// other half has not, so its prices cannot be traded.
    pub fn usable(&self) -> bool {
        self.valid && !self.crossed()
    }

    pub fn crossed(&self) -> bool {
        match (self.bids.last_key_value(), self.asks.first_key_value()) {
            (Some((b, _)), Some((a, _))) => b >= a,
            _ => false,
        }
    }

    /// A full `book` message.
    pub fn snapshot(&mut self, msg: &Value) -> Applied {
        let cursor = cursor_of(msg);
        let ts = num(&msg["timestamp"]).unwrap_or(0.0) as i64;
        if self.valid {
            // Snapshots come from a cache and can arrive behind the updates already applied.
            let older = match (&cursor, &self.cursor) {
                (Some(new), Some(old)) => new.0 == old.0 && new.1 < old.1,
                _ => ts < self.exch_ms,
            };
            if older {
                return Applied::Ignored;
            }
        }
        let side = |v: &Value| -> Option<BTreeMap<u64, f64>> {
            let levels = v.as_array()?.iter().map(level);
            Some(
                levels
                    .collect::<Option<Vec<_>>>()?
                    .into_iter()
                    .filter(|l| l.1 > 0.0)
                    .collect(),
            )
        };
        let (Some(bids), Some(asks)) = (side(&msg["bids"]), side(&msg["asks"])) else {
            return self.lost();
        };
        (self.bids, self.asks) = (bids, asks);
        self.cursor = cursor;
        self.exch_ms = ts;
        self.valid = true;
        Applied::Ok
    }

    fn lost(&mut self) -> Applied {
        self.valid = false;
        Applied::Resync
    }

    /// The entries of one `price_change` message that belong to `token`.
    pub fn changes(&mut self, token: &str, msg: &Value) -> Applied {
        if !self.valid {
            return Applied::Ignored;
        }
        let ts = num(&msg["timestamp"]).unwrap_or(0.0) as i64;
        let Some(entries) = msg["price_changes"].as_array() else {
            return self.lost();
        };
        let mut out = Applied::Ignored;
        for e in entries.iter().filter(|e| e["asset_id"] == token) {
            match (&self.cursor, cursor_of(e)) {
                // Sizes are absolute, so replaying a change from before the snapshot would undo newer ones.
                (None, _) if ts < self.exch_ms => continue,
                (None, new) => self.cursor = new,
                (Some(_), None) => return self.lost(),
                (Some(old), Some(new)) => {
                    if new.0 != old.0 || new.1 > old.1 + 1 {
                        return self.lost();
                    }
                    if new.1 <= old.1 {
                        continue;
                    }
                    self.cursor = Some(new);
                }
            }
            let side = match e["side"].as_str() {
                Some("BUY") => &mut self.bids,
                Some("SELL") => &mut self.asks,
                _ => return self.lost(),
            };
            match level(e) {
                Some((p, sz)) if sz > 0.0 => {
                    side.insert(p, sz);
                }
                Some((p, _)) => {
                    side.remove(&p);
                }
                None => return self.lost(),
            }
            self.exch_ms = self.exch_ms.max(ts);
            out = Applied::Ok;
        }
        out
    }

    /// Top of the book in the venue-neutral form. Empty while the book is not usable: without prices
    /// nothing can be traded, which is exactly what a broken book should lead to.
    pub fn view(&self) -> market::Book {
        if !self.usable() {
            return market::Book::default();
        }
        let level = |p: u64, sz: f64| Level {
            px: p as f64 / 10_000.0,
            sz,
        };
        market::Book {
            up_bids: self
                .bids
                .iter()
                .rev()
                .take(DEPTH)
                .map(|(p, s)| level(*p, *s))
                .collect(),
            down_bids: self
                .asks
                .iter()
                .take(DEPTH)
                .map(|(p, s)| level(10_000 - p, *s))
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use market::Side;
    use serde_json::json;

    fn snap(ts: i64) -> Value {
        json!({
            "event_type": "book", "asset_id": "1", "timestamp": ts.to_string(),
            "bids": [{"price": "0.01", "size": "5"}, {"price": "0.4", "size": "10"}],
            "asks": [{"price": "0.99", "size": "7"}, {"price": "0.42", "size": "3.5"}],
        })
    }

    fn change(ts: i64, price: &str, size: &str, side: &str, seq: Option<(&str, u64)>) -> Value {
        let mut e = json!({"asset_id": "1", "price": price, "size": size, "side": side});
        if let Some((epoch, n)) = seq {
            e["epoch"] = epoch.into();
            e["seq"] = n.into();
        }
        // The mirrored entry of the other token must not touch this book.
        let other = json!({"asset_id": "2", "price": "0.5", "size": "999", "side": "BUY"});
        json!({"timestamp": ts.to_string(), "price_changes": [other, e]})
    }

    #[test]
    fn asks_become_bids_of_the_other_side() {
        let mut b = TokenBook::default();
        assert_eq!(b.view(), market::Book::default());
        assert_eq!(b.snapshot(&snap(10)), Applied::Ok);
        let v = b.view();
        assert_eq!(v.best_bid(Side::Up), Some(Level { px: 0.4, sz: 10.0 }));
        assert_eq!(v.best_ask(Side::Up), Some(Level { px: 0.42, sz: 3.5 }));
        assert_eq!(v.best_bid(Side::Down), Some(Level { px: 0.58, sz: 3.5 }));
        assert_eq!(v.best_ask(Side::Down), Some(Level { px: 0.6, sz: 10.0 }));
    }

    #[test]
    fn unsequenced_changes() {
        let mut b = TokenBook::default();
        assert_eq!(
            b.changes("1", &change(5, "0.41", "1", "BUY", None)),
            Applied::Ignored
        );
        b.snapshot(&snap(10));
        assert_eq!(
            b.changes("1", &change(9, "0.4", "0", "BUY", None)),
            Applied::Ignored
        );
        assert_eq!(
            b.changes("1", &change(11, "0.4", "0", "BUY", None)),
            Applied::Ok
        );
        assert_eq!(b.view().best_bid(Side::Up).unwrap().px, 0.01);
        // A late snapshot does not roll the book back.
        assert_eq!(b.snapshot(&snap(10)), Applied::Ignored);
        assert_eq!(b.view().best_bid(Side::Up).unwrap().px, 0.01);
    }

    #[test]
    fn crossed_book_is_hidden_until_it_clears() {
        let mut b = TokenBook::default();
        b.snapshot(&snap(10));
        b.changes("1", &change(11, "0.43", "1", "BUY", None));
        assert!(b.crossed() && !b.usable());
        assert_eq!(b.view(), market::Book::default());
        b.changes("1", &change(12, "0.42", "0", "SELL", None));
        assert!(b.usable());
        assert_eq!(b.view().best_ask(Side::Up).unwrap().px, 0.99);
    }

    #[test]
    fn sequenced_changes_detect_a_gap() {
        let mut b = TokenBook::default();
        b.snapshot(&snap(10));
        // The first number after an unsequenced snapshot is adopted.
        assert_eq!(
            b.changes("1", &change(11, "0.41", "2", "BUY", Some(("a", 41)))),
            Applied::Ok
        );
        assert_eq!(
            b.changes("1", &change(11, "0.41", "9", "BUY", Some(("a", 41)))),
            Applied::Ignored
        );
        assert_eq!(b.view().best_bid(Side::Up).unwrap().sz, 2.0);
        assert_eq!(
            b.changes("1", &change(12, "0.41", "3", "BUY", Some(("a", 42)))),
            Applied::Ok
        );
        assert_eq!(
            b.changes("1", &change(13, "0.41", "4", "BUY", Some(("a", 44)))),
            Applied::Resync
        );
        assert_eq!(b.view(), market::Book::default());
        assert_eq!(
            b.changes("1", &change(14, "0.41", "4", "BUY", Some(("a", 45)))),
            Applied::Ignored
        );
        let mut s = snap(15);
        s["epoch"] = "a".into();
        s["seq"] = 50.into();
        assert_eq!(b.snapshot(&s), Applied::Ok);
        assert_eq!(
            b.changes("1", &change(16, "0.41", "4", "BUY", Some(("b", 51)))),
            Applied::Resync,
            "a new publisher instance starts a new numbering"
        );
    }
}

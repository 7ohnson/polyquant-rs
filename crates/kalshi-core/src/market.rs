use crate::parse::{num, parse_iso};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq)]
pub struct Market {
    pub ticker: String,
    pub coin: String,
    pub strike: Option<f64>,
    pub open_ts: f64,
    pub close_ts: f64,
}

pub fn market_from_rest(row: &Value, coin: &str) -> Option<Market> {
    let close_ts = parse_iso(row.get("close_time"))?;
    let ticker = row.get("ticker")?.as_str()?.to_string();
    Some(Market {
        ticker,
        coin: coin.to_string(),
        strike: num(row.get("floor_strike")),
        open_ts: parse_iso(row.get("open_time")).unwrap_or(close_ts - 900.0),
        close_ts,
    })
}

#[derive(Debug, Clone)]
pub struct SubscriptionSet {
    pub linger_s: f64,
    pub max_markets: usize,
    pub markets: BTreeMap<String, Market>,
    pub subscribed: BTreeSet<String>,
}

impl SubscriptionSet {
    pub fn new(linger_s: f64, max_markets: usize) -> Self {
        SubscriptionSet {
            linger_s,
            max_markets,
            markets: BTreeMap::new(),
            subscribed: BTreeSet::new(),
        }
    }

    pub fn update_from_rest(&mut self, rows: Vec<Market>, now: f64) {
        for m in rows {
            self.markets.insert(m.ticker.clone(), m);
        }
        let linger = self.linger_s;
        self.markets.retain(|_, m| now <= m.close_ts + linger);
    }

    pub fn desired(&self, now: f64) -> BTreeSet<String> {
        let mut live: Vec<&Market> = self
            .markets
            .values()
            .filter(|m| now <= m.close_ts + self.linger_s)
            .collect();
        live.sort_by(|a, b| a.close_ts.total_cmp(&b.close_ts));
        live.into_iter()
            .take(self.max_markets)
            .map(|m| m.ticker.clone())
            .collect()
    }

    pub fn plan(&self, now: f64) -> (Vec<String>, Vec<String>) {
        let want = self.desired(now);
        (
            want.difference(&self.subscribed).cloned().collect(),
            self.subscribed.difference(&want).cloned().collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn m(t: &str, close: f64) -> Market {
        Market {
            ticker: t.into(),
            coin: "BTC".into(),
            strike: Some(1.0),
            open_ts: close - 900.0,
            close_ts: close,
        }
    }

    #[test]
    fn add_and_remove_after_linger() {
        let mut s = SubscriptionSet::new(30.0, 8);
        s.update_from_rest(vec![m("A", 1000.0), m("B", 1900.0)], 900.0);
        assert_eq!(
            s.plan(900.0),
            (vec!["A".to_string(), "B".to_string()], vec![])
        );
        s.subscribed = s.desired(900.0);
        s.update_from_rest(vec![m("B", 1900.0)], 1020.0);
        assert!(s.desired(1020.0).contains("A"));
        s.update_from_rest(vec![], 1031.0);
        assert_eq!(s.plan(1031.0), (vec![], vec!["A".to_string()]));
        let mut s2 = SubscriptionSet::new(30.0, 1);
        s2.update_from_rest(vec![m("B", 1900.0), m("A", 1000.0)], 0.0);
        assert_eq!(s2.desired(0.0).into_iter().collect::<Vec<_>>(), vec!["A"]);
    }

    #[test]
    fn from_rest_row() {
        let r = json!({"ticker": "KXBTC15M-X", "floor_strike": 60000.5, "close_time": "2026-10-21T21:45:00Z"});
        let mk = market_from_rest(&r, "BTC").unwrap();
        assert_eq!(
            (mk.strike, mk.close_ts, mk.open_ts),
            (Some(60000.5), 1792619100.0, 1792618200.0)
        );
        assert!(market_from_rest(&json!({"ticker": "X"}), "BTC").is_none());
    }
}

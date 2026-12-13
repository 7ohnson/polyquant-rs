//! Market catalogue: REST rows, ticker construction and the set of markets that should be subscribed.

use crate::parse::{num, parse_iso, utc};
use chrono::{Datelike, NaiveDate, Timelike};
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

const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
/// `initialized` is the next market, worth subscribing before it opens.
pub const DISCOVER_STATUSES: [&str; 3] = ["active", "open", "initialized"];

fn nth_sunday_utc(year: i32, month: u32, n: u32, hour: u32) -> i64 {
    let d = NaiveDate::from_ymd_opt(year, month, 1).expect("valid date");
    let first = (7 - d.weekday().num_days_from_sunday()) % 7;
    let day = d + chrono::Duration::days((first + 7 * (n - 1)) as i64);
    day.and_hms_opt(hour, 0, 0)
        .expect("valid time")
        .and_utc()
        .timestamp()
}

/// UTC offset of US Eastern time in seconds: -4 h from 07:00 UTC on the second Sunday of March until
/// 06:00 UTC on the first Sunday of November, else -5 h.
pub fn eastern_offset_s(ts: i64) -> i64 {
    let y = utc(ts as f64).year();
    let (start, end) = (nth_sunday_utc(y, 3, 2, 7), nth_sunday_utc(y, 11, 1, 6));
    if start <= ts && ts < end {
        -4 * 3600
    } else {
        -5 * 3600
    }
}

/// Ticker of the market closing at `close_ts`. `KXBTC15M-26OCT241315-15` closes 2026-10-24 13:15 Eastern;
/// the last part repeats the closing minute.
pub fn market_ticker(series: &str, close_ts: f64) -> String {
    let c = close_ts as i64;
    let t = utc((c + eastern_offset_s(c)) as f64);
    format!(
        "{series}-{:02}{}{:02}{:02}{:02}-{:02}",
        t.year() % 100,
        MONTHS[t.month0() as usize],
        t.day(),
        t.hour(),
        t.minute(),
        t.minute()
    )
}

/// A row without a status is accepted; one with a status must be open or upcoming.
pub fn discoverable(row: &Value) -> bool {
    match row.get("status").and_then(Value::as_str) {
        None => row.get("status").is_none_or(Value::is_null),
        Some(s) => DISCOVER_STATUSES.contains(&s.to_ascii_lowercase().as_str()),
    }
}

/// Markets that should be subscribed: everything REST reported until `linger_s` after its close, earliest
/// close first, at most `max_markets`.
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

    /// (to add, to remove)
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
        s.update_from_rest(vec![m("B", 1900.0)], 1020.0); // A left the REST list but is still within linger
        assert!(s.desired(1020.0).contains("A"));
        s.update_from_rest(vec![], 1031.0);
        assert_eq!(s.plan(1031.0), (vec![], vec!["A".to_string()]));
        let mut s2 = SubscriptionSet::new(30.0, 1);
        s2.update_from_rest(vec![m("B", 1900.0), m("A", 1000.0)], 0.0);
        assert_eq!(s2.desired(0.0).into_iter().collect::<Vec<_>>(), vec!["A"]);
    }

    fn ts(s: &str) -> f64 {
        crate::parse::parse_iso_str(s).unwrap()
    }

    #[test]
    fn ticker_live_sample_all_coins() {
        for s in ["KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXDOGE15M"] {
            assert_eq!(
                market_ticker(s, ts("2026-10-24T17:15:00Z")),
                format!("{s}-26OCT241315-15")
            );
        }
        assert_eq!(
            market_ticker("KXBTC15M", ts("2026-10-24T17:30:00Z")),
            "KXBTC15M-26OCT241330-30"
        );
    }

    /// Day, month and year rollovers in Eastern time, and both daylight saving switches.
    #[test]
    fn ticker_boundaries() {
        for (t, want) in [
            ("2026-10-25T03:45:00Z", "26OCT242345-45"),
            ("2026-10-25T04:00:00Z", "26OCT250000-00"),
            ("2026-11-01T03:45:00Z", "26OCT312345-45"),
            ("2026-11-01T04:00:00Z", "26NOV010000-00"),
            ("2026-11-01T05:45:00Z", "26NOV010145-45"),
            ("2026-11-01T06:15:00Z", "26NOV010115-15"),
            ("2027-01-01T04:45:00Z", "26DEC312345-45"),
            ("2027-01-01T05:00:00Z", "27JAN010000-00"),
            ("2027-03-14T06:45:00Z", "27MAR140145-45"),
            ("2027-03-14T07:00:00Z", "27MAR140300-00"),
        ] {
            assert_eq!(
                market_ticker("KXETH15M", ts(t)),
                format!("KXETH15M-{want}"),
                "{t}"
            );
        }
    }

    #[test]
    fn status_filter() {
        assert!(discoverable(&json!({"status": "active"})));
        assert!(discoverable(&json!({"status": "initialized"})));
        assert!(discoverable(&json!({"status": "Open"})));
        assert!(discoverable(&json!({"ticker": "X"})));
        for s in ["closed", "settled", "determined", "finalized"] {
            assert!(!discoverable(&json!({ "status": s })), "{s}");
        }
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

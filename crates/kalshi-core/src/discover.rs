//! Market discovery. The `status=open` listing has been seen empty while markets were trading, so it is only
//! the last resort:
//! 1. build the tickers of the current and next market and GET them directly;
//! 2. list by close-time window, without a status filter;
//! 3. list `status=open`.
//!
//! A round makes at most two requests per series. Every series is guaranteed its two; the third step runs
//! only on requests that earlier series left unused. A 429 ends the round.

use crate::coin_of_series;
use crate::market::{discoverable, market_from_rest, market_ticker, Market};
use crate::rest::Rest;
use anyhow::Result;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The three lookups, so tests can script them.
#[allow(async_fn_in_trait)]
pub trait DiscoRest {
    async fn market(&self, ticker: &str) -> Result<Option<Value>>;
    async fn window_markets(&self, series: &str, lo: i64, hi: i64) -> Result<Vec<Value>>;
    async fn open_markets(&self, series: &str) -> Result<Vec<Value>>;
}

impl DiscoRest for Rest {
    async fn market(&self, ticker: &str) -> Result<Option<Value>> {
        Rest::market(self, ticker).await
    }
    async fn window_markets(&self, series: &str, lo: i64, hi: i64) -> Result<Vec<Value>> {
        Rest::window_markets(self, series, lo, hi).await
    }
    async fn open_markets(&self, series: &str) -> Result<Vec<Value>> {
        Rest::open_markets(self, series).await
    }
}

#[derive(Debug, Default)]
pub struct Discovery {
    pub linger_s: f64,
    /// ticker to (close_ts, has a strike)
    pub known: BTreeMap<String, (f64, bool)>,
    /// Rows found by each step ("ticker", "window", "open") since start.
    pub paths: BTreeMap<String, u64>,
    pub calls_last: usize,
    pub errors_last: u64,
}

fn slot(close_ts: f64) -> i64 {
    ((close_ts / 900.0).ceil() * 900.0) as i64
}

fn is_429(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("429")
}

impl Discovery {
    pub fn new(linger_s: f64) -> Self {
        Discovery {
            linger_s,
            ..Default::default()
        }
    }

    /// One round. Returns the markets it saw; those already known with a strike are not fetched again.
    pub async fn round<R: DiscoRest>(
        &mut self,
        rest: &R,
        series: &[String],
        now: f64,
    ) -> Vec<Market> {
        let linger = self.linger_s;
        self.known.retain(|_, (c, _)| now <= *c + linger);
        let mut budget = 2 * series.len();
        let (mut rows, mut errors) = (Vec::new(), 0u64);
        let mut calls_total = 0;
        for (i, s) in series.iter().enumerate() {
            let allow = budget.saturating_sub(2 * (series.len() - i - 1));
            let (r, n, err, stop) = self.series(rest, s, now, allow).await;
            budget = budget.saturating_sub(n);
            calls_total += n;
            errors += err;
            rows.extend(r);
            if stop {
                break;
            }
        }
        self.calls_last = calls_total;
        self.errors_last = errors;
        rows
    }

    /// (rows, calls, errors, rate limited)
    async fn series<R: DiscoRest>(
        &mut self,
        rest: &R,
        s: &str,
        now: f64,
        budget: usize,
    ) -> (Vec<Market>, usize, u64, bool) {
        let coin = coin_of_series(s);
        let cur = ((now / 900.0).floor() as i64 + 1) * 900;
        let want: [(i64, String); 2] = [
            (cur, market_ticker(s, cur as f64)),
            (cur + 900, market_ticker(s, (cur + 900) as f64)),
        ];
        let mut got: BTreeSet<i64> = want
            .iter()
            .filter(|(_, t)| self.known.get(t).is_some_and(|(_, k)| *k))
            .map(|(c, _)| *c)
            .collect();
        let (mut rows, mut calls, mut errors) = (Vec::new(), 0usize, 0u64);
        let lo = now - self.linger_s;
        let hi = (cur + 900) as f64;
        let mut take = |r: &Value,
                        path: &str,
                        window: bool,
                        rows: &mut Vec<Market>,
                        got: &mut BTreeSet<i64>| {
            if !discoverable(r) {
                return false;
            }
            let Some(m) = market_from_rest(r, coin) else {
                return false;
            };
            if window && !(lo <= m.close_ts && m.close_ts <= hi) {
                return false;
            }
            *self.paths.entry(path.to_string()).or_default() += 1;
            self.known
                .insert(m.ticker.clone(), (m.close_ts, m.strike.is_some()));
            let sl = slot(m.close_ts);
            let hit = want.iter().any(|(c, _)| *c == sl);
            if hit {
                got.insert(sl);
            }
            rows.push(m);
            hit
        };
        // 1. constructed tickers
        for (c, t) in &want {
            if got.contains(c) {
                continue;
            }
            if calls >= budget {
                break;
            }
            calls += 1;
            match rest.market(t).await {
                Ok(Some(r)) => {
                    take(&r, "ticker", false, &mut rows, &mut got);
                }
                Ok(None) => {}
                Err(e) => {
                    errors += 1;
                    if is_429(&e) {
                        return (rows, calls, errors, true);
                    }
                    tracing::warn!("market lookup {t} failed: {e:#}");
                    break;
                }
            }
            if !got.contains(c) {
                break;
            }
        }
        // 2. close-time window
        if got.len() < want.len() && calls < budget {
            calls += 1;
            match rest.window_markets(s, lo as i64, hi as i64).await {
                Ok(v) => {
                    for r in &v {
                        take(r, "window", true, &mut rows, &mut got);
                    }
                }
                Err(e) => {
                    errors += 1;
                    if is_429(&e) {
                        return (rows, calls, errors, true);
                    }
                    tracing::warn!("window listing {s} failed: {e:#}");
                }
            }
        }
        // 3. open listing
        if got.len() < want.len() && calls < budget {
            calls += 1;
            match rest.open_markets(s).await {
                Ok(v) => {
                    for r in &v {
                        take(r, "open", false, &mut rows, &mut got);
                    }
                }
                Err(e) => {
                    errors += 1;
                    if is_429(&e) {
                        return (rows, calls, errors, true);
                    }
                    tracing::warn!("open listing {s} failed: {e:#}");
                }
            }
        }
        (rows, calls, errors, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::parse_iso_str;
    use anyhow::anyhow;
    use serde_json::json;
    use std::cell::RefCell;
    use std::collections::HashMap;

    #[derive(Default)]
    struct Fake {
        by_ticker: HashMap<String, Result<Value, String>>,
        window: HashMap<String, Vec<Value>>,
        open: HashMap<String, Vec<Value>>,
        calls: RefCell<Vec<(String, String)>>,
    }

    impl DiscoRest for Fake {
        async fn market(&self, t: &str) -> Result<Option<Value>> {
            self.calls.borrow_mut().push(("ticker".into(), t.into()));
            match self.by_ticker.get(t) {
                Some(Ok(v)) => Ok(Some(v.clone())),
                Some(Err(e)) => Err(anyhow!(e.clone())),
                None => Ok(None),
            }
        }
        async fn window_markets(&self, s: &str, _lo: i64, _hi: i64) -> Result<Vec<Value>> {
            self.calls.borrow_mut().push(("window".into(), s.into()));
            Ok(self.window.get(s).cloned().unwrap_or_default())
        }
        async fn open_markets(&self, s: &str) -> Result<Vec<Value>> {
            self.calls.borrow_mut().push(("open".into(), s.into()));
            Ok(self.open.get(s).cloned().unwrap_or_default())
        }
    }

    impl Fake {
        fn kinds(&self, s: &str) -> Vec<String> {
            self.calls
                .borrow()
                .iter()
                .filter(|(_, x)| x.contains(s))
                .map(|(k, _)| k.clone())
                .collect()
        }
    }

    fn iso(t: f64) -> String {
        crate::parse::utc(t)
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    }

    fn row(s: &str, close: f64, status: &str) -> Value {
        json!({"ticker": market_ticker(s, close), "status": status,
               "floor_strike": if status == "initialized" { Value::Null } else { json!(80000.0) },
               "open_time": iso(close - 900.0), "close_time": iso(close)})
    }

    fn series(xs: &[&str]) -> Vec<String> {
        xs.iter().map(|s| s.to_string()).collect()
    }

    fn rt<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    const CUR: f64 = 1792862100.0; // 2026-10-24T17:15:00Z
    fn now() -> f64 {
        assert_eq!(parse_iso_str("2026-10-24T17:15:00Z"), Some(CUR));
        CUR - 900.0 + 572.0
    }

    #[test]
    fn ticker_first_open_empty_still_found() {
        let mut f = Fake::default();
        for s in ["KXBTC15M", "KXETH15M"] {
            f.by_ticker
                .insert(market_ticker(s, CUR), Ok(row(s, CUR, "active")));
            f.by_ticker.insert(
                market_ticker(s, CUR + 900.0),
                Ok(row(s, CUR + 900.0, "initialized")),
            );
        }
        let mut d = Discovery::new(30.0);
        let rows = rt(d.round(&f, &series(&["KXBTC15M", "KXETH15M"]), now()));
        assert_eq!(rows.len(), 4);
        assert_eq!(
            f.calls
                .borrow()
                .iter()
                .filter(|(k, _)| k == "ticker")
                .count(),
            4
        );
        assert_eq!(d.calls_last, 4);
        // Steady state: the current market is known and the next has no strike yet, so one call per series.
        f.calls.borrow_mut().clear();
        rt(d.round(&f, &series(&["KXBTC15M", "KXETH15M"]), now() + 60.0));
        assert_eq!(d.calls_last, 2);
        assert_eq!(f.kinds("BTC"), vec!["ticker"]);
    }

    #[test]
    fn fallback_window_then_open() {
        let mut f = Fake::default();
        f.window.insert(
            "KXBTC15M".into(),
            vec![
                row("KXBTC15M", CUR, "active"),
                row("KXBTC15M", CUR + 900.0, "initialized"),
            ],
        );
        let mut d = Discovery::new(30.0);
        let rows = rt(d.round(&f, &series(&["KXBTC15M"]), now()));
        assert_eq!(f.kinds("BTC"), vec!["ticker", "window"]);
        assert_eq!(rows.len(), 2);
        assert_eq!(d.paths.get("window"), Some(&2));

        let legacy = json!({"ticker": "KXBTC15M-LEGACY", "floor_strike": 1.0,
                            "open_time": iso(CUR - 900.0), "close_time": iso(CUR)});
        let mut f = Fake::default();
        f.open.insert("KXBTC15M".into(), vec![legacy]);
        // Both series miss: each uses its guaranteed two calls and never reaches the third step.
        let mut d = Discovery::new(30.0);
        rt(d.round(&f, &series(&["KXBTC15M", "KXETH15M"]), now()));
        assert_eq!(f.kinds("BTC"), vec!["ticker", "window"]);
        assert_eq!(f.kinds("ETH"), vec!["ticker", "window"]);
        // ETH needs no call, so BTC may spend the spare ones on the third step.
        f.calls.borrow_mut().clear();
        let mut d = Discovery::new(30.0);
        for c in [CUR, CUR + 900.0] {
            d.known.insert(market_ticker("KXETH15M", c), (c, true));
        }
        let rows = rt(d.round(&f, &series(&["KXETH15M", "KXBTC15M"]), now()));
        assert_eq!(f.kinds("BTC"), vec!["ticker", "window", "open"]);
        assert!(f.kinds("ETH").is_empty());
        assert!(rows.iter().any(|m| m.ticker == "KXBTC15M-LEGACY"));
        assert_eq!(d.calls_last, 3);
    }

    #[test]
    fn status_filter_budget_and_429() {
        let mut f = Fake::default();
        f.by_ticker.insert(
            market_ticker("KXBTC15M", CUR),
            Ok(row("KXBTC15M", CUR, "closed")),
        );
        f.window
            .insert("KXBTC15M".into(), vec![row("KXBTC15M", CUR, "determined")]);
        let all = series(&["KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXDOGE15M"]);
        let mut d = Discovery::new(30.0);
        let rows = rt(d.round(&f, &all, now()));
        assert!(rows.is_empty());
        assert!(f.calls.borrow().len() <= 10);
        for s in &all {
            assert!(!f.kinds(s).is_empty(), "{s}");
        }

        let mut f = Fake::default();
        f.by_ticker.insert(
            market_ticker("KXBTC15M", CUR),
            Err("HTTP 429 rate limited".into()),
        );
        let mut d = Discovery::new(30.0);
        rt(d.round(&f, &series(&["KXBTC15M", "KXETH15M"]), now()));
        assert_eq!(f.calls.borrow().len(), 1);
        assert_eq!(d.errors_last, 1);
    }
}

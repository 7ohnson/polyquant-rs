//! One row per market and second: top of book, index, last trade.

use kalshi_core::book::L1;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct SnapRow {
    pub ts: f64,
    pub ticker: String,
    pub coin: String,
    pub close_ts: f64,
    /// Seconds to the close.
    pub trem: f64,
    pub strike: Option<f64>,
    pub index_px: Option<f64>,
    pub index_age_ms: Option<i64>,
    pub index_avg60: Option<f64>,
    /// "server" or "local_<channel>", see `IndexTracker::avg60`.
    pub index_avg60_src: Option<String>,
    pub yes_bid: Option<f64>,
    pub yes_bid_sz: Option<f64>,
    pub yes_ask: Option<f64>,
    pub yes_ask_sz: Option<f64>,
    pub yes_bid_depth5: Option<f64>,
    pub yes_ask_depth5: Option<f64>,
    pub book_valid: bool,
    pub book_age_ms: Option<i64>,
    pub seq: Option<i64>,
    pub last_trade_px: Option<f64>,
    pub last_trade_side: Option<String>,
    pub last_trade_age_ms: Option<i64>,
}

impl SnapRow {
    pub fn set_l1(&mut self, l: L1) {
        self.yes_bid = l.yes_bid;
        self.yes_bid_sz = l.yes_bid_sz;
        self.yes_ask = l.yes_ask;
        self.yes_ask_sz = l.yes_ask_sz;
        self.yes_bid_depth5 = l.yes_bid_depth5;
        self.yes_ask_depth5 = l.yes_ask_depth5;
    }
}

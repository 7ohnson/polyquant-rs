use crate::book::L1;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct SnapRow {
    pub ts: f64,
    pub venue: &'static str,
    pub ticker: String,
    pub coin: String,
    pub market_end: f64,
    pub trem: f64,
    pub strike: Option<f64>,
    pub index_px: Option<f64>,
    pub index_age_ms: Option<i64>,
    pub index_avg60: Option<f64>,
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

pub const SNAP_FIELDS: [&str; 23] = [
    "ts",
    "venue",
    "ticker",
    "coin",
    "market_end",
    "trem",
    "strike",
    "index_px",
    "index_age_ms",
    "index_avg60",
    "index_avg60_src",
    "yes_bid",
    "yes_bid_sz",
    "yes_ask",
    "yes_ask_sz",
    "yes_bid_depth5",
    "yes_ask_depth5",
    "book_valid",
    "book_age_ms",
    "seq",
    "last_trade_px",
    "last_trade_side",
    "last_trade_age_ms",
];

impl SnapRow {
    pub fn set_l1(&mut self, l: L1) {
        self.yes_bid = l.yes_bid;
        self.yes_bid_sz = l.yes_bid_sz;
        self.yes_ask = l.yes_ask;
        self.yes_ask_sz = l.yes_ask_sz;
        self.yes_bid_depth5 = l.yes_bid_depth5;
        self.yes_ask_depth5 = l.yes_ask_depth5;
    }

    pub fn to_line(&self) -> String {
        let mut s = serde_json::to_string(self).unwrap_or_default();
        s.push('\n');
        s
    }
}

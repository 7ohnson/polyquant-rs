//! Types shared by every layer. Nothing in here knows about a specific exchange.
//!
//! A market is a binary "will the index finish above the strike" contract. `Up` is Kalshi YES and the
//! Polymarket "Up" token; `Down` is the other side. Prices are dollars in (0, 1), sizes are contracts.

use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Venue {
    Kalshi,
    Polymarket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Up,
    Down,
}

impl Side {
    pub fn opposite(self) -> Side {
        match self {
            Side::Up => Side::Down,
            Side::Down => Side::Up,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Up => "up",
            Side::Down => "down",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Buy,
    Sell,
}

/// Static facts about one contract, as discovered over REST.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarketMeta {
    pub venue: Venue,
    /// Kalshi ticker, or Polymarket slug.
    pub id: String,
    /// "BTC", "ETH", ...
    pub asset: String,
    /// Unix seconds.
    pub open_ts: i64,
    pub close_ts: i64,
    /// Settlement strike when the venue publishes it. `None` means the strategy derives it from the
    /// index average over the window before the open.
    pub strike: Option<f64>,
    /// Polymarket CLOB token ids. Empty on Kalshi.
    #[serde(default)]
    pub up_token: String,
    #[serde(default)]
    pub down_token: String,
    /// Polymarket condition id. Empty on Kalshi.
    #[serde(default)]
    pub condition_id: String,
    #[serde(default)]
    pub neg_risk: bool,
    /// Price increment in dollars.
    pub tick: f64,
    /// Smallest order in contracts.
    pub min_shares: f64,
    /// Taker fee rate r in `r * shares * p * (1 - p)`.
    pub fee_rate: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Level {
    pub px: f64,
    pub sz: f64,
}

/// Bids of both sides, best first. The asks of one side are the other side's bids at `1 - px`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Book {
    pub up_bids: Vec<Level>,
    pub down_bids: Vec<Level>,
}

impl Book {
    pub fn bids(&self, side: Side) -> &[Level] {
        match side {
            Side::Up => &self.up_bids,
            Side::Down => &self.down_bids,
        }
    }
    /// Asks of `side`, cheapest first.
    pub fn asks(&self, side: Side) -> impl Iterator<Item = Level> + '_ {
        self.bids(side.opposite()).iter().map(|l| Level {
            px: round_px(1.0 - l.px),
            sz: l.sz,
        })
    }
    pub fn best_bid(&self, side: Side) -> Option<Level> {
        self.bids(side).first().copied()
    }
    pub fn best_ask(&self, side: Side) -> Option<Level> {
        self.asks(side).next()
    }
    /// Midpoint of the Up side.
    pub fn mid_up(&self) -> Option<f64> {
        Some((self.best_bid(Side::Up)?.px + self.best_ask(Side::Up)?.px) / 2.0)
    }
}

/// Snap to the 0.0001 dollar grid both venues fit on.
pub fn round_px(p: f64) -> f64 {
    (p * 10_000.0).round() / 10_000.0
}

/// Everything a strategy can see, in receive order. A recorded tape is one JSON `Event` per line, so the
/// live loop and the replay feed the engine with exactly the same values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    Market {
        recv_ns: i64,
        meta: MarketMeta,
    },
    /// Full replacement of one market's book.
    Book {
        recv_ns: i64,
        /// Exchange timestamp in milliseconds, when the frame carries one.
        exch_ms: Option<i64>,
        market: String,
        book: Book,
    },
    /// Settlement index tick.
    Index {
        recv_ns: i64,
        asset: String,
        px: f64,
        /// Unix seconds at the index source.
        src_ts: f64,
    },
    Settled {
        recv_ns: i64,
        market: String,
        result: Side,
    },
    /// Feed health. After `connected: false` every book is stale until it is replaced.
    Feed {
        recv_ns: i64,
        connected: bool,
        detail: String,
    },
}

impl Event {
    pub fn recv_ns(&self) -> i64 {
        match self {
            Event::Market { recv_ns, .. }
            | Event::Book { recv_ns, .. }
            | Event::Index { recv_ns, .. }
            | Event::Settled { recv_ns, .. }
            | Event::Feed { recv_ns, .. } => *recv_ns,
        }
    }
    pub fn recv_ns_mut(&mut self) -> &mut i64 {
        match self {
            Event::Market { recv_ns, .. }
            | Event::Book { recv_ns, .. }
            | Event::Index { recv_ns, .. }
            | Event::Settled { recv_ns, .. }
            | Event::Feed { recv_ns, .. } => recv_ns,
        }
    }
}

/// What the strategy wants. `id` is deterministic, so the same decision can never be sent twice.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderIntent {
    pub id: String,
    pub market: String,
    pub asset: String,
    pub close_ts: i64,
    pub side: Side,
    pub action: Action,
    /// Whole contracts.
    pub shares: u32,
    /// Worst acceptable price for `side`, in dollars. Orders are immediate-or-cancel.
    pub limit: f64,
    /// Decision time, Unix seconds.
    pub ts: f64,
    /// Rule that produced it, e.g. "flip_follow".
    pub rule: String,
    /// Fair value of `side` at decision time.
    pub fair: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    /// Terminal answer from the exchange. `shares == 0` means nothing matched.
    Done { shares: f64, avg_px: f64, fee: f64 },
    /// Definitely not accepted.
    Rejected { reason: String },
    /// Timeout or unreadable answer. The gateway keeps chasing it from `tick`.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Settlement {
    pub market: String,
    pub result: Side,
    pub pnl: f64,
}

/// Ledger-derived numbers the risk layer needs. Rebuilt from the ledger, never kept only in memory.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Account {
    /// Cost of unsettled fills plus the cap of every order still in flight.
    pub exposure_usd: f64,
    /// Settled profit of the current UTC day.
    pub day_pnl: f64,
    pub total_pnl: f64,
    /// Orders created in the current UTC day.
    pub day_orders: u32,
    /// Orders whose fate is not known yet.
    pub unknown: u32,
    /// Latched stop reason. Only an operator clears it.
    pub halted: Option<String>,
}

/// What the ledger says about one market. The strategy reads this instead of tracking fills itself, so a
/// restart or a late fill can never leave it with a wrong position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// Contracts held per side, buys minus sells.
    pub up: f64,
    pub down: f64,
    /// Dollars paid for buys including fees, plus the cap of buys still in flight.
    pub spent_usd: f64,
    /// Orders in flight or unknown.
    pub open_orders: u32,
    /// Decision time of the latest order, 0 if none.
    pub last_order_ts: f64,
}

impl Position {
    pub fn held(&self, side: Side) -> f64 {
        match side {
            Side::Up => self.up,
            Side::Down => self.down,
        }
    }
}

#[derive(Debug)]
pub struct GatewayError(pub String);

impl fmt::Display for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for GatewayError {}

/// The only way orders leave the process. Paper, Kalshi and Polymarket each implement it.
///
/// Contract:
/// 1. the intent is durable in the ledger before any byte is sent;
/// 2. an intent id that is already in the ledger is never sent again;
/// 3. an order whose fate is unclear stays `Unknown` and is chased, it is never assumed dead.
#[allow(async_fn_in_trait)]
pub trait Gateway {
    /// Resolve whatever a previous process left behind. Call once, before the first `submit`.
    async fn recover(&mut self) -> Result<(), GatewayError>;
    async fn submit(&mut self, intent: &OrderIntent) -> Result<Outcome, GatewayError>;
    /// Housekeeping: chase unknown orders, poll settlements. Call about once a second.
    async fn tick(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError>;
    fn account(&self, now: f64) -> Result<Account, GatewayError>;
    /// Orders of `market` whose rule name starts with `rule_prefix`. An empty prefix means all of them.
    fn position(&self, market: &str, rule_prefix: &str) -> Result<Position, GatewayError>;
    /// Spendable balance in dollars.
    async fn balance(&mut self) -> Result<f64, GatewayError>;
    fn halt(&mut self, reason: &str) -> Result<(), GatewayError>;
    async fn shutdown(&mut self) -> Result<(), GatewayError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asks_mirror_the_other_side() {
        let b = Book {
            up_bids: vec![Level { px: 0.6, sz: 5.0 }],
            down_bids: vec![Level { px: 0.37, sz: 7.0 }, Level { px: 0.3, sz: 1.0 }],
        };
        assert_eq!(b.best_ask(Side::Up), Some(Level { px: 0.63, sz: 7.0 }));
        assert_eq!(b.best_ask(Side::Down), Some(Level { px: 0.4, sz: 5.0 }));
        assert_eq!(b.asks(Side::Up).nth(1).unwrap().px, 0.7);
        assert!((b.mid_up().unwrap() - 0.615).abs() < 1e-12);
    }
}

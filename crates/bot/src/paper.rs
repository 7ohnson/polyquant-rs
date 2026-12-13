//! Simulated exchange behind the real [`Gateway`] contract, with the real ledger. Orders fill against the
//! recorded or live book as it stands `latency` after the decision, level by level, up to the limit.
//!
//! What it does not model: our own order removing liquidity that a second order would want, and other
//! takers being faster than the latency says. Treat paper results as optimistic.

use journal::{Fill, JournalError, Ledger, OrderStatus, Resolution, Settle};
use market::{
    Account, Action, Book, Event, Gateway, GatewayError, Level, MarketMeta, OrderIntent, Outcome,
    Position, Settlement, Venue,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const EPS: f64 = 1e-9;

pub struct PaperGateway {
    ledger: Ledger,
    latency_s: f64,
    start_usd: f64,
    /// Event time, shared with the ledger clock so that a replay books everything on tape time.
    now: Arc<AtomicU64>,
    metas: HashMap<String, MarketMeta>,
    books: HashMap<String, Book>,
    in_flight: Vec<OrderIntent>,
    settled: Vec<Settlement>,
}

fn err(e: JournalError) -> GatewayError {
    GatewayError(e.to_string())
}

/// Taker fee in dollars. Kalshi rounds each order up to the next cent.
pub fn taker_fee(venue: Venue, rate: f64, shares: f64, px: f64) -> f64 {
    let raw = rate * shares * px * (1.0 - px);
    match venue {
        Venue::Kalshi => (raw * 100.0 - 1e-7).ceil().max(0.0) / 100.0,
        Venue::Polymarket => (raw * 1e5).round() / 1e5,
    }
}

/// Walk the book. Returns contracts matched and their average price.
pub fn walk(book: &Book, it: &OrderIntent) -> (f64, f64) {
    let levels: Vec<Level> = match it.action {
        Action::Buy => book
            .asks(it.side)
            .take_while(|l| l.px <= it.limit + EPS)
            .collect(),
        Action::Sell => book
            .bids(it.side)
            .iter()
            .copied()
            .take_while(|l| l.px >= it.limit - EPS)
            .collect(),
    };
    let (mut got, mut cash) = (0.0, 0.0);
    for l in levels {
        let n = l.sz.min(it.shares as f64 - got);
        if n <= 0.0 {
            break;
        }
        got += n;
        cash += n * l.px;
    }
    (got, if got > 0.0 { cash / got } else { 0.0 })
}

impl PaperGateway {
    pub fn open(
        path: &Path,
        fingerprint: &str,
        latency_ms: u32,
        start_usd: f64,
    ) -> anyhow::Result<Self> {
        let mut ledger = Ledger::open(path, fingerprint)?;
        let now = Arc::new(AtomicU64::new(0f64.to_bits()));
        let clock = now.clone();
        ledger.set_clock(move || f64::from_bits(clock.load(Ordering::Relaxed)));
        Ok(PaperGateway {
            ledger,
            latency_s: latency_ms as f64 / 1000.0,
            start_usd,
            now,
            metas: HashMap::new(),
            books: HashMap::new(),
            in_flight: Vec::new(),
            settled: Vec::new(),
        })
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    fn set_now(&self, t: f64) {
        self.now.store(t.to_bits(), Ordering::Relaxed);
    }

    fn fill_due(&mut self, t: f64) -> Result<(), GatewayError> {
        let latency = self.latency_s;
        let (due, later) = std::mem::take(&mut self.in_flight)
            .into_iter()
            .partition::<Vec<_>, _>(|i| i.ts + latency <= t);
        self.in_flight = later;
        for it in due {
            let (venue, rate) = self
                .metas
                .get(&it.market)
                .map_or((Venue::Kalshi, 0.0), |m| (m.venue, m.fee_rate));
            let (shares, px) = self
                .books
                .get(&it.market)
                .map_or((0.0, 0.0), |b| walk(b, &it));
            let fill = Fill {
                shares,
                avg_px: px,
                fee: taker_fee(venue, rate, shares, px),
            };
            let status = if shares + EPS >= it.shares as f64 {
                OrderStatus::Filled
            } else {
                OrderStatus::Cancelled
            };
            self.ledger
                .update_order(&it.id, status, None, Some(fill), "paper_fill", &json!({}))
                .map_err(err)?;
        }
        Ok(())
    }

    /// Feed every event here before the engine sees it.
    pub fn observe(&mut self, ev: &Event) -> Result<(), GatewayError> {
        let t = ev.recv_ns() as f64 / 1e9;
        // Orders due by now fill against the book as it was before this event.
        self.fill_due(t)?;
        self.set_now(t);
        match ev {
            Event::Market { meta, .. } => {
                self.metas.insert(meta.id.clone(), meta.clone());
            }
            Event::Book { market, book, .. } => {
                self.books.insert(market.clone(), book.clone());
            }
            Event::Feed {
                connected: false, ..
            } => self.books.clear(),
            Event::Settled { market, result, .. } => {
                self.books.remove(market);
                if let Settle::Settled { pnl } = self
                    .ledger
                    .settle_market(market, Resolution::Win(*result))
                    .map_err(err)?
                {
                    self.settled.push(Settlement {
                        market: market.clone(),
                        result: *result,
                        pnl,
                    });
                }
            }
            _ => {}
        }
        Ok(())
    }
}

impl Gateway for PaperGateway {
    async fn recover(&mut self) -> Result<(), GatewayError> {
        for row in self.ledger.active_orders().map_err(err)? {
            self.ledger
                .update_order(
                    &row.intent,
                    OrderStatus::Rejected,
                    None,
                    None,
                    "paper_restart",
                    &json!({}),
                )
                .map_err(err)?;
        }
        Ok(())
    }

    async fn submit(&mut self, it: &OrderIntent) -> Result<Outcome, GatewayError> {
        let rate = self.metas.get(&it.market).map_or(0.0, |m| m.fee_rate);
        let cap = match it.action {
            Action::Buy => risk::cap_usd(it.shares as f64, it.limit, rate),
            Action::Sell => 0.0,
        };
        self.ledger.insert_order(it, cap).map_err(err)?;
        self.in_flight.push(it.clone());
        Ok(Outcome::Unknown)
    }

    async fn tick(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError> {
        self.fill_due(now)?;
        self.set_now(now);
        Ok(std::mem::take(&mut self.settled))
    }

    fn account(&self, now: f64) -> Result<Account, GatewayError> {
        self.ledger.account(now).map_err(err)
    }

    fn position(&self, market: &str, rule_prefix: &str) -> Result<Position, GatewayError> {
        self.ledger.position(market, rule_prefix).map_err(err)
    }

    async fn balance(&mut self) -> Result<f64, GatewayError> {
        let a = self.account(f64::from_bits(self.now.load(Ordering::Relaxed)))?;
        Ok(self.start_usd + a.total_pnl - a.exposure_usd)
    }

    fn halt(&mut self, reason: &str) -> Result<(), GatewayError> {
        self.ledger
            .latch_halt(reason, json!({}))
            .map(|_| ())
            .map_err(err)
    }

    async fn shutdown(&mut self) -> Result<(), GatewayError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use market::Side;

    #[test]
    fn walks_levels_up_to_the_limit() {
        let book = Book {
            up_bids: vec![Level { px: 0.5, sz: 3.0 }, Level { px: 0.4, sz: 9.0 }],
            down_bids: vec![
                Level { px: 0.4, sz: 5.0 },
                Level {
                    px: 0.38,
                    sz: 100.0,
                },
            ],
        };
        let mut it = OrderIntent {
            id: "a".into(),
            market: "M".into(),
            asset: "BTC".into(),
            close_ts: 0,
            side: Side::Up,
            action: Action::Buy,
            shares: 10,
            limit: 0.61,
            ts: 0.0,
            rule: "r".into(),
            fair: 0.7,
        };
        assert_eq!(walk(&book, &it), (5.0, 0.6));
        it.limit = 0.62;
        let (n, px) = walk(&book, &it);
        assert_eq!(n, 10.0);
        assert!((px - 0.61).abs() < 1e-9);
        it.action = Action::Sell;
        it.limit = 0.45;
        assert_eq!(walk(&book, &it), (3.0, 0.5));
    }

    #[test]
    fn kalshi_fee_rounds_up_to_the_cent() {
        assert_eq!(taker_fee(Venue::Kalshi, 0.07, 96.0, 0.87), 0.77);
        assert_eq!(taker_fee(Venue::Kalshi, 0.07, 100.0, 0.5), 1.75);
        assert_eq!(taker_fee(Venue::Kalshi, 0.07, 0.0, 0.5), 0.0);
    }
}

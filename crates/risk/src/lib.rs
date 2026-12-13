//! Pre-trade checks. Pure: the caller passes in what the ledger, the feed and the clock say, and gets one
//! verdict back. Every order of every rule on every venue goes through [`check`].

use market::{Account, Action, OrderIntent};
use serde::{Deserialize, Serialize};

const EPS: f64 = 1e-9;

/// There are no defaults in code. A missing or misspelled field refuses to start.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// Worst-case cost of one order, fees included.
    pub max_order_usd: f64,
    /// Unsettled cost plus in-flight caps plus this order.
    pub max_exposure_usd: f64,
    pub max_orders_per_day: u32,
    /// Negative. Settled profit of the UTC day at or below it: no new buys until the next day.
    pub day_loss_stop_usd: f64,
    /// Negative. Total settled profit at or below it: latch a halt that an operator has to clear.
    pub total_loss_halt_usd: f64,
    /// No new buys while this many orders have an unknown fate.
    pub max_unknown_orders: u32,
    /// Seconds since the last market data event.
    pub max_feed_silence_s: f64,
    /// No new buys when this market's order book is older than this. Selling stays allowed, because its
    /// limit price protects it and not selling does not.
    pub max_book_age_s: f64,
    /// Seconds between the decision and the send.
    pub max_decision_age_s: f64,
    /// No orders this close to the close: the exchange may reject or fill them after the fact.
    pub min_left_s: f64,
}

impl Limits {
    pub fn validate(&self) -> anyhow::Result<()> {
        let pos = [
            self.max_order_usd,
            self.max_exposure_usd,
            self.max_feed_silence_s,
            self.max_book_age_s,
            self.max_decision_age_s,
        ];
        anyhow::ensure!(
            pos.iter().all(|x| x.is_finite() && *x > 0.0),
            "risk: amounts and ages must be positive"
        );
        anyhow::ensure!(
            self.day_loss_stop_usd.is_finite()
                && self.day_loss_stop_usd < 0.0
                && self.total_loss_halt_usd.is_finite()
                && self.total_loss_halt_usd < 0.0,
            "risk: loss limits must be negative"
        );
        anyhow::ensure!(
            self.max_orders_per_day >= 1 && self.max_unknown_orders >= 1,
            "risk: counts must be at least 1"
        );
        anyhow::ensure!(
            self.min_left_s.is_finite() && self.min_left_s >= 0.0,
            "risk: min_left_s must not be negative"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct View<'a> {
    pub account: &'a Account,
    /// `None` when the balance could not be read. That blocks buys.
    pub balance_usd: Option<f64>,
    /// Receive time of the newest market data event, Unix seconds.
    pub last_event_ts: f64,
    /// Time of the newest order book of this market.
    pub book_ts: f64,
    pub now: f64,
    pub fee_rate: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    Block(&'static str),
    /// Block and latch the halt in the ledger.
    Halt(&'static str),
}

/// Most an order can cost, fees included.
pub fn cap_usd(shares: f64, limit: f64, fee_rate: f64) -> f64 {
    shares * (limit + fee_rate * limit * (1.0 - limit))
}

pub fn check(l: &Limits, v: &View, it: &OrderIntent) -> Verdict {
    use Verdict::*;
    let a = v.account;
    if a.halted.is_some() {
        return Block("halted");
    }
    if it.shares == 0 || !it.limit.is_finite() || it.limit <= 0.0 || it.limit >= 1.0 {
        return Block("bad_order");
    }
    if v.now - it.ts > l.max_decision_age_s || it.ts - v.now > 1.0 {
        return Block("decision_age");
    }
    if v.now - v.last_event_ts > l.max_feed_silence_s {
        return Block("feed_silent");
    }
    if it.close_ts as f64 - v.now < l.min_left_s {
        return Block("too_close");
    }
    // Selling a holding only reduces risk, so money limits do not apply to it.
    if it.action == Action::Sell {
        return Pass;
    }
    if v.now - v.book_ts > l.max_book_age_s {
        return Block("book_stale");
    }
    if a.total_pnl <= l.total_loss_halt_usd {
        return Halt("total_loss");
    }
    if a.day_pnl <= l.day_loss_stop_usd {
        return Block("day_loss");
    }
    if a.unknown >= l.max_unknown_orders {
        return Block("unknown_orders");
    }
    if a.day_orders >= l.max_orders_per_day {
        return Block("day_orders");
    }
    let cap = cap_usd(it.shares as f64, it.limit, v.fee_rate);
    if cap > l.max_order_usd + EPS {
        return Block("order_size");
    }
    if a.exposure_usd + cap > l.max_exposure_usd + EPS {
        return Block("exposure");
    }
    match v.balance_usd {
        None => Block("balance_unknown"),
        Some(b) if cap > b + EPS => Block("balance"),
        _ => Pass,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use market::Side;

    fn limits() -> Limits {
        Limits {
            max_order_usd: 10.0,
            max_exposure_usd: 25.0,
            max_orders_per_day: 5,
            day_loss_stop_usd: -20.0,
            total_loss_halt_usd: -50.0,
            max_unknown_orders: 2,
            max_feed_silence_s: 2.0,
            max_book_age_s: 5.0,
            max_decision_age_s: 2.0,
            min_left_s: 5.0,
        }
    }

    fn intent(action: Action) -> OrderIntent {
        OrderIntent {
            id: "x".into(),
            market: "M".into(),
            asset: "BTC".into(),
            close_ts: 1030,
            side: Side::Up,
            action,
            shares: 10,
            limit: 0.6,
            ts: 1000.0,
            rule: "r".into(),
            fair: 0.7,
        }
    }

    #[test]
    fn every_limit_blocks_on_its_own() {
        type Tweak = fn(&mut Account, &mut Option<f64>, &mut f64, &mut f64, &mut OrderIntent);
        let cases: [(Tweak, Verdict); 14] = [
            (|_, _, _, _, _| {}, Verdict::Pass),
            (
                |a, _, _, _, _| a.halted = Some("h".into()),
                Verdict::Block("halted"),
            ),
            (|_, _, _, _, i| i.limit = 1.0, Verdict::Block("bad_order")),
            (|_, _, _, n, _| *n = 1003.0, Verdict::Block("decision_age")),
            (|_, _, e, _, _| *e = 990.0, Verdict::Block("feed_silent")),
            (
                |_, _, _, _, i| i.close_ts = 1004,
                Verdict::Block("too_close"),
            ),
            (
                |a, _, _, _, _| a.total_pnl = -50.0,
                Verdict::Halt("total_loss"),
            ),
            (
                |a, _, _, _, _| a.day_pnl = -20.0,
                Verdict::Block("day_loss"),
            ),
            (
                |a, _, _, _, _| a.unknown = 2,
                Verdict::Block("unknown_orders"),
            ),
            (
                |a, _, _, _, _| a.day_orders = 5,
                Verdict::Block("day_orders"),
            ),
            (|_, _, _, _, i| i.shares = 20, Verdict::Block("order_size")),
            (
                |a, _, _, _, _| a.exposure_usd = 20.0,
                Verdict::Block("exposure"),
            ),
            (|_, b, _, _, _| *b = None, Verdict::Block("balance_unknown")),
            // The book in this test is from second 999.
            (
                |_, _, e, n, i| {
                    (*e, *n, i.ts, i.close_ts) = (1005.0, 1005.0, 1005.0, 1030);
                },
                Verdict::Block("book_stale"),
            ),
        ];
        for (tweak, want) in cases {
            let (mut a, mut b, mut e, mut n, mut i) = (
                Account::default(),
                Some(100.0),
                1000.0,
                1000.0,
                intent(Action::Buy),
            );
            tweak(&mut a, &mut b, &mut e, &mut n, &mut i);
            let v = View {
                account: &a,
                balance_usd: b,
                last_event_ts: e,
                book_ts: 999.0,
                now: n,
                fee_rate: 0.07,
            };
            assert_eq!(check(&limits(), &v, &i), want);
        }
    }

    #[test]
    fn a_stop_exit_passes_the_money_limits_but_not_the_halt() {
        let mut a = Account {
            day_pnl: -100.0,
            total_pnl: -100.0,
            exposure_usd: 100.0,
            day_orders: 99,
            ..Default::default()
        };
        let i = intent(Action::Sell);
        let run = |a: &Account| {
            let v = View {
                account: a,
                balance_usd: None,
                last_event_ts: 1000.0,
                // An old book must not keep a stop from selling.
                book_ts: 0.0,
                now: 1000.0,
                fee_rate: 0.07,
            };
            check(&limits(), &v, &i)
        };
        assert_eq!(run(&a), Verdict::Pass);
        a.halted = Some("operator".into());
        assert_eq!(run(&a), Verdict::Block("halted"));
    }
}

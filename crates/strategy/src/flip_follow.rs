//! Flip-follow: when the market's midpoint crosses 0.50 near the close, buy the new favourite for a few
//! seconds, but only while the settlement-average model says it is still cheap after fees.

use crate::{fee_per_share, Why, EPS};
use market::{round_px, Book, Side};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlipFollow {
    /// Both sides of the crossing must be seen within this many seconds of each other.
    pub flip_gap_s: i64,
    /// Seconds to the close in which orders are allowed, inclusive.
    pub min_left_s: i64,
    pub max_left_s: i64,
    /// Seconds after the flip in which orders are allowed, inclusive.
    pub max_after_flip_s: i64,
    pub ask_min: f64,
    pub ask_max: f64,
    /// Required edge per contract: fair - ask - fee.
    pub min_edge: f64,
    pub order_usd: f64,
    pub max_orders_per_market: u32,
    pub spacing_s: i64,
    /// Limit = ask + walk, capped. Only depth inside the walk counts towards size.
    pub walk: f64,
    pub limit_cap: f64,
}

#[derive(Debug, Clone, Default)]
pub struct FlipState {
    prev: Option<(i64, Side)>,
    flip: Option<(i64, Side)>,
    sent: u32,
    last_sent: Option<i64>,
}

pub struct Ticket {
    pub side: Side,
    pub shares: u32,
    pub limit: f64,
    pub fair: f64,
}

/// Contracts offered to a buyer of `side` at or below `limit`.
pub fn depth(book: &Book, side: Side, limit: f64) -> f64 {
    book.asks(side)
        .take_while(|l| l.px <= limit + EPS)
        .map(|l| l.sz)
        .sum()
}

/// `ask + walk` capped, floored to the tick.
pub fn buy_limit(ask: f64, walk: f64, cap: f64, tick: f64) -> f64 {
    floor_tick((ask + walk).min(cap), tick)
}

pub fn floor_tick(p: f64, tick: f64) -> f64 {
    round_px((p / tick + 1e-6).floor() * tick)
}

impl FlipState {
    /// Must see every second, also those in which no order is possible: the flip is defined on
    /// consecutive observations.
    pub fn observe(&mut self, cfg: &FlipFollow, t: i64, book: Option<&Book>) -> Option<Side> {
        let mid = book.and_then(Book::mid_up)?;
        let side = if mid > 0.5 + EPS {
            Side::Up
        } else if mid < 0.5 - EPS {
            Side::Down
        } else {
            return None;
        };
        if let Some((pt, ps)) = self.prev {
            if ps != side && t - pt <= cfg.flip_gap_s {
                self.flip = Some((t, side));
            }
        }
        self.prev = Some((t, side));
        Some(side)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn evaluate(
        &self,
        cfg: &FlipFollow,
        t: i64,
        left: i64,
        now_side: Option<Side>,
        book: Option<&Book>,
        q_up: Option<f64>,
        fee_rate: f64,
        tick: f64,
    ) -> Result<Ticket, Why> {
        let book = book.ok_or(Why("no_book"))?;
        if left < cfg.min_left_s || left > cfg.max_left_s {
            return Err(Why("time"));
        }
        let (ft, side) = self.flip.ok_or(Why("no_flip"))?;
        if t - ft > cfg.max_after_flip_s {
            return Err(Why("flip_old"));
        }
        if now_side != Some(side) {
            return Err(Why("flipped_back"));
        }
        let q = q_up.ok_or(Why("no_fair"))?;
        let fair = if side == Side::Up { q } else { 1.0 - q };
        let ask = book.best_ask(side).ok_or(Why("no_ask"))?.px;
        if ask < cfg.ask_min - EPS || ask > cfg.ask_max + EPS {
            return Err(Why("ask_band"));
        }
        if fair - ask - fee_per_share(fee_rate, ask) < cfg.min_edge - EPS {
            return Err(Why("edge"));
        }
        if self.sent >= cfg.max_orders_per_market {
            return Err(Why("max_orders"));
        }
        if self.last_sent.is_some_and(|l| t - l < cfg.spacing_s) {
            return Err(Why("spacing"));
        }
        let limit = buy_limit(ask, cfg.walk, cfg.limit_cap, tick);
        if limit < ask - EPS {
            return Err(Why("limit_below_ask"));
        }
        let shares = (cfg.order_usd / limit + EPS)
            .floor()
            .min((depth(book, side, limit) + EPS).floor()) as u32;
        Ok(Ticket {
            side,
            shares,
            limit,
            fair,
        })
    }

    pub fn sent(&mut self, t: i64) {
        self.sent += 1;
        self.last_sent = Some(t);
    }
}

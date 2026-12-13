//! Midband: late in the window, buy the side the model already favours while the market still prices it
//! below the cap. One add-on if the position keeps working, one confirmed stop if it does not.

use crate::flip_follow::{buy_limit, depth, floor_tick};
use crate::{fee_per_share, Why, EPS};
use market::{Action, Book, Position, Side};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Midband {
    pub min_left_s: i64,
    pub max_left_s: i64,
    pub min_fair: f64,
    pub ask_min: f64,
    pub ask_max: f64,
    pub walk: f64,
    pub limit_cap: f64,
    pub first_usd: f64,
    /// Tries for the first leg while nothing has filled.
    pub first_tries: u32,
    pub second_usd: f64,
    pub second_min_left_s: i64,
    pub second_max_left_s: i64,
    pub second_min_fair: f64,
    pub second_gap_s: f64,
    /// Most dollars in one market, fees included.
    pub market_cap_usd: f64,
    /// Sell everything after fair value stays below this for `stop_confirm_s`.
    pub stop_fair: f64,
    pub stop_confirm_s: i64,
    pub stop_walk: f64,
    pub stop_min_left_s: i64,
}

#[derive(Debug, Clone, Default)]
pub struct MidbandState {
    first_sent: u32,
    second_sent: bool,
    low_since: Option<i64>,
    stopped: bool,
}

pub struct Ticket {
    pub rule: &'static str,
    pub action: Action,
    pub side: Side,
    pub shares: u32,
    pub limit: f64,
    pub fair: f64,
}

pub struct Ctx<'a> {
    pub t: i64,
    pub left: i64,
    pub book: Option<&'a Book>,
    pub q_up: Option<f64>,
    pub index_px: Option<f64>,
    pub strike: Option<f64>,
    /// This rule's own holdings, not those of other rules in the same market.
    pub pos: Position,
    pub fee_rate: f64,
    pub tick: f64,
}

fn of(q_up: f64, side: Side) -> f64 {
    if side == Side::Up {
        q_up
    } else {
        1.0 - q_up
    }
}

impl MidbandState {
    pub fn evaluate(&mut self, cfg: &Midband, c: &Ctx) -> Result<Ticket, Why> {
        if c.pos.open_orders > 0 {
            return Err(Why("order_open"));
        }
        let side = if c.pos.up >= 1.0 {
            Some(Side::Up)
        } else if c.pos.down >= 1.0 {
            Some(Side::Down)
        } else {
            None
        };
        if let Some(side) = side {
            if let Some(t) = self.stop(cfg, c, side)? {
                return Ok(t);
            }
        }
        let book = c.book.ok_or(Why("no_book"))?;
        let q = c.q_up.ok_or(Why("no_fair"))?;
        let (rule, side, usd) = match side {
            // Sold out by the stop: this market is finished.
            _ if self.stopped => return Err(Why("stopped")),
            None => {
                if self.first_sent >= cfg.first_tries {
                    return Err(Why("tries"));
                }
                if c.left < cfg.min_left_s || c.left > cfg.max_left_s {
                    return Err(Why("time"));
                }
                let side = if q >= 0.5 { Side::Up } else { Side::Down };
                if of(q, side) < cfg.min_fair - EPS {
                    return Err(Why("fair_low"));
                }
                ("midband_first", side, cfg.first_usd)
            }
            Some(side) => {
                if self.second_sent {
                    return Err(Why("done"));
                }
                if c.left < cfg.second_min_left_s || c.left > cfg.second_max_left_s {
                    return Err(Why("time"));
                }
                if c.t as f64 - c.pos.last_order_ts < cfg.second_gap_s - EPS {
                    return Err(Why("gap"));
                }
                // The raw index has to agree too, so the add-on never rests on the locked average alone.
                let spot_ok = match (c.index_px, c.strike) {
                    (Some(p), Some(k)) => {
                        (p > k && side == Side::Up) || (p < k && side == Side::Down)
                    }
                    _ => false,
                };
                if !spot_ok {
                    return Err(Why("spot_against"));
                }
                if of(q, side) < cfg.second_min_fair - EPS {
                    return Err(Why("fair_low"));
                }
                ("midband_second", side, cfg.second_usd)
            }
        };
        let ask = book.best_ask(side).ok_or(Why("no_ask"))?.px;
        if ask < cfg.ask_min - EPS || ask > cfg.ask_max + EPS {
            return Err(Why("ask_band"));
        }
        let limit = buy_limit(ask, cfg.walk, cfg.limit_cap, c.tick);
        if limit < ask - EPS {
            return Err(Why("limit_below_ask"));
        }
        let room = (cfg.market_cap_usd - c.pos.spent_usd).max(0.0);
        let shares = (usd / limit + EPS)
            .floor()
            .min((room / (limit + fee_per_share(c.fee_rate, limit)) + EPS).floor())
            .min((depth(book, side, limit) + EPS).floor()) as u32;
        Ok(Ticket {
            rule,
            action: Action::Buy,
            side,
            shares,
            limit,
            fair: of(q, side),
        })
    }

    fn stop(&mut self, cfg: &Midband, c: &Ctx, side: Side) -> Result<Option<Ticket>, Why> {
        let fair = c.q_up.map(|q| of(q, side));
        if !self.stopped {
            match fair {
                Some(f) if f < cfg.stop_fair && c.left >= cfg.stop_min_left_s => {
                    let since = *self.low_since.get_or_insert(c.t);
                    // One bad tick must not sell the position.
                    if c.t - since < cfg.stop_confirm_s {
                        return Err(Why("stop_confirming"));
                    }
                    self.stopped = true;
                }
                _ => {
                    self.low_since = None;
                    return Ok(None);
                }
            }
        }
        if c.left < cfg.stop_min_left_s {
            return Err(Why("stop_too_late"));
        }
        let bid = c
            .book
            .and_then(|b| b.best_bid(side))
            .ok_or(Why("no_bid"))?
            .px;
        Ok(Some(Ticket {
            rule: "midband_stop",
            action: Action::Sell,
            side,
            shares: c.pos.held(side) as u32,
            limit: floor_tick(bid - cfg.stop_walk, c.tick).max(0.01),
            fair: fair.unwrap_or(0.0),
        }))
    }

    pub fn sent(&mut self, rule: &str) {
        match rule {
            "midband_first" => self.first_sent += 1,
            "midband_second" => self.second_sent = true,
            _ => {}
        }
    }
}

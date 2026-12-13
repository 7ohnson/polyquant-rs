//! Pure decision logic. No I/O, no clock, no randomness: the same events always give the same orders,
//! which is what makes a recorded tape a regression test.
//!
//! The engine runs once per whole second per market. [`Engine::apply`] folds events into state and
//! [`Engine::step`] turns state into decisions.

pub mod flip_follow;
pub mod index;
pub mod midband;

use flip_follow::{FlipFollow, FlipState};
use index::{FairConfig, IndexSeries};
use market::{Action, Book, Event, MarketMeta, OrderIntent, Position, Side};
use midband::{Midband, MidbandState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

pub const EPS: f64 = 1e-9;

/// Why a rule did not trade this second.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Why(pub &'static str);

pub fn fee_per_share(rate: f64, px: f64) -> f64 {
    rate * px * (1.0 - px)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub fair: FairConfig,
    /// Leave a rule out to switch it off.
    #[serde(default)]
    pub flip_follow: Option<FlipFollow>,
    #[serde(default)]
    pub midband: Option<Midband>,
}

impl Config {
    pub fn validate(&self) -> anyhow::Result<()> {
        let f = &self.fair;
        anyhow::ensure!(
            f.window_s >= 1 && f.sigma_min_s >= 2,
            "fair: windows too short"
        );
        anyhow::ensure!(
            f.sigma_min_s <= f.sigma_max_s,
            "fair: sigma_min_s > sigma_max_s"
        );
        anyhow::ensure!(
            0.0 < f.q_min && f.q_min < f.q_max && f.q_max < 1.0,
            "fair: need 0 < q_min < q_max < 1"
        );
        let band = |name: &str, lo: f64, hi: f64, cap: f64| {
            anyhow::ensure!(
                0.0 < lo && lo <= hi && hi < 1.0 && 0.0 < cap && cap < 1.0,
                "{name}: prices must satisfy 0 < ask_min <= ask_max < 1 and 0 < limit_cap < 1"
            );
            Ok(())
        };
        if let Some(r) = &self.flip_follow {
            band("flip_follow", r.ask_min, r.ask_max, r.limit_cap)?;
            anyhow::ensure!(
                r.order_usd > 0.0 && r.walk >= 0.0 && r.max_orders_per_market >= 1,
                "flip_follow: size, walk or order count out of range"
            );
            anyhow::ensure!(
                r.min_left_s >= 1,
                "flip_follow: min_left_s must be at least 1"
            );
        }
        if let Some(r) = &self.midband {
            band("midband", r.ask_min, r.ask_max, r.limit_cap)?;
            anyhow::ensure!(
                r.first_usd > 0.0 && r.second_usd >= 0.0 && r.first_usd <= r.market_cap_usd,
                "midband: size out of range"
            );
            anyhow::ensure!(
                r.min_left_s >= 1 && r.walk >= 0.0 && r.stop_walk >= 0.0,
                "midband: times or walks out of range"
            );
        }
        Ok(())
    }
}

struct MarketState {
    meta: MarketMeta,
    book: Option<Book>,
    settled: bool,
    flip: FlipState,
    midband: MidbandState,
    /// Side of the last buy handed to the gateway.
    sent_side: Option<Side>,
}

/// One line of the decision log.
#[derive(Debug, Clone, Serialize)]
pub struct Decision {
    pub t: i64,
    pub market: String,
    pub rule: &'static str,
    pub left_s: i64,
    pub mid_up: Option<f64>,
    pub fair_up: Option<f64>,
    pub strike: Option<f64>,
    /// "order", or the first gate that said no.
    pub why: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intent: Option<OrderIntent>,
}

pub struct Engine {
    cfg: Config,
    /// Markets that opened before this are watched but not traded. Flip history and earlier fills of a
    /// market in progress are not known to a fresh process.
    start: i64,
    index: HashMap<String, IndexSeries>,
    markets: BTreeMap<String, MarketState>,
}

impl Engine {
    pub fn new(cfg: Config, start: i64) -> anyhow::Result<Self> {
        cfg.validate()?;
        Ok(Engine {
            cfg,
            start,
            index: HashMap::new(),
            markets: BTreeMap::new(),
        })
    }

    pub fn book(&self, market: &str) -> Option<&Book> {
        self.markets.get(market)?.book.as_ref()
    }

    pub fn meta(&self, market: &str) -> Option<&MarketMeta> {
        self.markets.get(market).map(|m| &m.meta)
    }

    pub fn apply(&mut self, ev: &Event) {
        match ev {
            Event::Market { meta, .. } => match self.markets.get_mut(&meta.id) {
                Some(m) => m.meta = meta.clone(),
                None => {
                    self.markets.insert(
                        meta.id.clone(),
                        MarketState {
                            meta: meta.clone(),
                            book: None,
                            settled: false,
                            flip: FlipState::default(),
                            midband: MidbandState::default(),
                            sent_side: None,
                        },
                    );
                }
            },
            Event::Book { market, book, .. } => {
                if let Some(m) = self.markets.get_mut(market) {
                    m.book = Some(book.clone());
                }
            }
            Event::Index {
                recv_ns,
                asset,
                px,
                src_ts,
            } => {
                let recv = *recv_ns as f64 / 1e9;
                // A source stamp from the future would overwrite seconds that have not happened yet.
                self.index
                    .entry(asset.clone())
                    .or_default()
                    .push(recv, src_ts.min(recv), *px);
            }
            Event::Settled { market, .. } => {
                if let Some(m) = self.markets.get_mut(market) {
                    m.settled = true;
                }
            }
            Event::Feed { connected, .. } => {
                if !connected {
                    for m in self.markets.values_mut() {
                        m.book = None;
                    }
                }
            }
        }
    }

    /// Evaluate every open market at whole second `t`. `position(market, rule_prefix)` reads the ledger.
    pub fn step(
        &mut self,
        t: i64,
        mut position: impl FnMut(&str, &str) -> Position,
    ) -> Vec<Decision> {
        let mut out = Vec::new();
        self.markets.retain(|_, m| t < m.meta.close_ts + 3600);
        let Config {
            fair: fc,
            flip_follow,
            midband,
        } = &self.cfg;
        for (id, m) in self.markets.iter_mut() {
            if t < m.meta.open_ts || t >= m.meta.close_ts || m.settled {
                continue;
            }
            let left = m.meta.close_ts - t;
            let ix = self.index.get(&m.meta.asset);
            // Without a published strike, use the mean of the window just before the open.
            if m.meta.strike.is_none() {
                m.meta.strike = ix.and_then(|s| {
                    s.mean(m.meta.open_ts - fc.window_s, m.meta.open_ts - 1, fc.hold_s)
                });
            }
            let strike = m.meta.strike;
            let fair = match (ix, strike) {
                (Some(ix), Some(k)) => index::fair(fc, ix, t, m.meta.close_ts, k).ok(),
                _ => None,
            };
            let q_up = fair.map(|f| f.q_up);
            let book = m.book.as_ref();
            let late = m.meta.open_ts < self.start;
            let sent_side = m.sent_side;
            let mut picked: Option<Side> = None;
            let mut log =
                |rule: &'static str,
                 r: Result<(Action, Side, u32, f64, f64), Why>,
                 position: &mut dyn FnMut(&str, &str) -> Position| {
                    let r = r.and_then(|x| {
                        // Kalshi nets Up against Down, so a second rule buying the other side would close the
                        // first rule's position behind its back. One market, one side, whatever the rule.
                        let mut against = |x: &(Action, Side, u32, f64, f64)| {
                            let p = position(id, "");
                            p.held(x.1.opposite()) > 0.0
                                || (p.open_orders > 0 && sent_side == Some(x.1.opposite()))
                                || picked == Some(x.1.opposite())
                        };
                        // Selling what a previous process bought is always allowed.
                        if late && x.0 == Action::Buy {
                            Err(Why("joined_late"))
                        } else if (x.2 as f64) < m.meta.min_shares || x.2 == 0 {
                            Err(Why("size"))
                        } else if x.0 == Action::Buy && against(&x) {
                            Err(Why("other_side"))
                        } else {
                            if x.0 == Action::Buy {
                                picked = Some(x.1);
                            }
                            Ok(x)
                        }
                    });
                    let intent = r
                        .ok()
                        .map(|(action, side, shares, limit, fair)| OrderIntent {
                            id: format!("{rule}|{id}|{t}|{}", side.as_str()),
                            market: id.clone(),
                            asset: m.meta.asset.clone(),
                            close_ts: m.meta.close_ts,
                            side,
                            action,
                            shares,
                            limit,
                            ts: t as f64,
                            rule: rule.into(),
                            fair,
                        });
                    out.push(Decision {
                        t,
                        market: id.clone(),
                        rule,
                        left_s: left,
                        mid_up: book.and_then(Book::mid_up),
                        fair_up: q_up,
                        strike,
                        why: r.map_or_else(|w| w.0, |_| "order"),
                        intent,
                    });
                };
            if let Some(c) = flip_follow {
                let side = m.flip.observe(c, t, book);
                let r = m
                    .flip
                    .evaluate(c, t, left, side, book, q_up, m.meta.fee_rate, m.meta.tick);
                log(
                    "flip_follow",
                    r.map(|x| (Action::Buy, x.side, x.shares, x.limit, x.fair)),
                    &mut position,
                );
            }
            if let Some(c) = midband {
                // The ledger is only read when a decision is possible.
                if left <= c.max_left_s.max(c.second_max_left_s) {
                    let r = m.midband.evaluate(
                        c,
                        &midband::Ctx {
                            t,
                            left,
                            book,
                            q_up,
                            index_px: ix.and_then(|s| s.last()).map(|x| x.1),
                            strike,
                            pos: position(id, "midband"),
                            fee_rate: m.meta.fee_rate,
                            tick: m.meta.tick,
                        },
                    );
                    match r {
                        Ok(x) => log(
                            x.rule,
                            Ok((x.action, x.side, x.shares, x.limit, x.fair)),
                            &mut position,
                        ),
                        Err(w) => log("midband", Err(w), &mut position),
                    }
                }
            }
        }
        out
    }

    /// Call after the order passed risk and was handed to the gateway. A blocked order does not use up
    /// the rule's tries.
    pub fn sent(&mut self, it: &OrderIntent) {
        if let Some(m) = self.markets.get_mut(&it.market) {
            if it.action == Action::Buy {
                m.sent_side = Some(it.side);
            }
            if it.rule == "flip_follow" {
                m.flip.sent(it.ts as i64);
            } else {
                m.midband.sent(&it.rule);
            }
        }
    }
}

#[cfg(test)]
mod tests;

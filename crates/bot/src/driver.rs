//! One loop for replay, paper and live.
//!
//! Time moves in whole seconds. Before an event with receive time `r` is applied, every second up to `r`
//! is evaluated, so a decision at second `t` can only see events received before `t`. A live run and the
//! replay of its tape therefore take the same decisions.

use crate::paper::PaperGateway;
use crate::tape::TapeWriter;
use anyhow::Result;
use kalshi_exec::KalshiGateway;
use market::{Account, Event, Gateway, GatewayError, OrderIntent, Outcome, Position, Settlement};
use poly_exec::PolyGateway;
use risk::{Limits, Verdict, View};
use serde::Serialize;
use std::collections::HashMap;
use std::io::Write;
use strategy::{Decision, Engine};

/// Levels kept per side. Plenty for every rule, and it bounds the tape size.
const DEPTH: usize = 20;
/// Balance is re-read this often, and right after a settlement.
const BALANCE_EVERY_S: i64 = 30;
const BALANCE_MAX_AGE_S: i64 = 60;
/// Longer holes in a tape are skipped instead of stepped through.
const MAX_GAP_S: i64 = 3600;

#[allow(clippy::large_enum_variant)] // one instance per process
pub enum Gw {
    Paper(PaperGateway),
    Kalshi(KalshiGateway),
    Polymarket(PolyGateway),
}

macro_rules! each {
    ($s:expr, $g:ident => $e:expr) => {
        match $s {
            Gw::Paper($g) => $e,
            Gw::Kalshi($g) => $e,
            Gw::Polymarket($g) => $e,
        }
    };
}

impl Gateway for Gw {
    async fn recover(&mut self) -> Result<(), GatewayError> {
        each!(self, g => g.recover().await)
    }
    async fn submit(&mut self, it: &OrderIntent) -> Result<Outcome, GatewayError> {
        each!(self, g => g.submit(it).await)
    }
    async fn tick(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError> {
        each!(self, g => g.tick(now).await)
    }
    fn account(&self, now: f64) -> Result<Account, GatewayError> {
        each!(self, g => g.account(now))
    }
    fn position(&self, market: &str, rule_prefix: &str) -> Result<Position, GatewayError> {
        each!(self, g => g.position(market, rule_prefix))
    }
    async fn balance(&mut self) -> Result<f64, GatewayError> {
        each!(self, g => g.balance().await)
    }
    fn halt(&mut self, reason: &str) -> Result<(), GatewayError> {
        each!(self, g => g.halt(reason))
    }
    async fn shutdown(&mut self) -> Result<(), GatewayError> {
        each!(self, g => g.shutdown().await)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    Wall,
    /// Replay: "now" is the second being evaluated.
    Tape,
}

pub fn wall_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

#[derive(Serialize)]
struct LogLine<'a> {
    #[serde(flatten)]
    decision: &'a Decision,
    #[serde(skip_serializing_if = "Option::is_none")]
    risk: Option<Verdict>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome: Option<&'a Outcome>,
}

pub struct Driver {
    engine: Engine,
    limits: Limits,
    pub gw: Gw,
    clock: Clock,
    /// Last second evaluated.
    sec: Option<i64>,
    last_event_ts: f64,
    /// Time of the newest order book per market.
    book_ts: HashMap<String, f64>,
    balance: Option<f64>,
    balance_at: i64,
    tape: Option<TapeWriter>,
    log: Option<Box<dyn Write>>,
    pub stats: crate::report::Stats,
}

impl Driver {
    pub fn new(engine: Engine, limits: Limits, gw: Gw, clock: Clock) -> Self {
        Driver {
            engine,
            limits,
            gw,
            clock,
            sec: None,
            last_event_ts: 0.0,
            book_ts: HashMap::new(),
            balance: None,
            balance_at: i64::MIN / 2,
            tape: None,
            log: None,
            stats: Default::default(),
        }
    }

    /// Record every event exactly as the engine sees it.
    pub fn with_tape(mut self, t: Option<TapeWriter>) -> Self {
        self.tape = t;
        self
    }

    /// Append one JSON line per decision that got past the time gate.
    pub fn with_log(mut self, w: Option<Box<dyn Write>>) -> Self {
        self.log = w;
        self
    }

    pub fn finish_tape(&mut self) -> Result<()> {
        self.tape.take().map_or(Ok(()), TapeWriter::finish)
    }

    pub async fn on_event(&mut self, mut ev: Event) -> Result<()> {
        if let Event::Book { book, .. } = &mut ev {
            book.up_bids.truncate(DEPTH);
            book.down_bids.truncate(DEPTH);
        }
        // An event that was still queued when its second was decided belongs to the next one. Restamping it
        // keeps the tape in the order the engine saw.
        if let Some(sec) = self.sec {
            let r = ev.recv_ns_mut();
            *r = (*r).max(sec * 1_000_000_000);
        }
        let recv = ev.recv_ns();
        // Second t is decided once something received at or after t shows up.
        self.advance(recv.div_euclid(1_000_000_000)).await?;
        if let Some(t) = &mut self.tape {
            t.write(&ev)?;
        }
        if let Gw::Paper(p) = &mut self.gw {
            p.observe(&ev)?;
        }
        self.engine.apply(&ev);
        self.last_event_ts = recv as f64 / 1e9;
        match &ev {
            Event::Book {
                market, exch_ms, ..
            } => {
                // A book that was already old when it arrived counts from the exchange's own time.
                let at = exch_ms.map_or(f64::INFINITY, |ms| ms as f64 / 1e3);
                self.book_ts
                    .insert(market.clone(), at.min(self.last_event_ts));
            }
            Event::Settled { market, .. } => {
                self.book_ts.remove(market);
            }
            Event::Feed {
                connected, detail, ..
            } => {
                tracing::info!(connected, detail, "feed");
                self.stats.feed_note(*connected, detail);
            }
            Event::Market { meta, .. } => {
                if let Gw::Polymarket(g) = &mut self.gw {
                    g.learn(meta);
                }
                if self.stats.market(&meta.id) {
                    tracing::info!(market = meta.id, strike = ?meta.strike, "market");
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Evaluate every second up to and including `to`. Live code calls this from a timer as well, after
    /// draining the queue, so quiet markets still get decided on time.
    pub async fn advance(&mut self, to: i64) -> Result<()> {
        let mut s = match self.sec {
            None => {
                self.sec = Some(to);
                return Ok(());
            }
            Some(s) if to - s > MAX_GAP_S => to - 1,
            Some(s) => s,
        };
        while s < to {
            s += 1;
            self.sec = Some(s);
            self.second(s).await?;
        }
        Ok(())
    }

    async fn second(&mut self, t: i64) -> Result<()> {
        let now = |clock| match clock {
            Clock::Wall => wall_now(),
            Clock::Tape => t as f64,
        };
        let mut failed = None;
        let gw = &self.gw;
        let decisions = self.engine.step(t, |m, rule| {
            gw.position(m, rule).unwrap_or_else(|e| {
                failed = Some(e);
                Position::default()
            })
        });
        // An unreadable ledger must not look like an empty position.
        if let Some(e) = failed {
            return Err(e.into());
        }
        for d in decisions {
            let (mut verdict, mut outcome) = (None, None);
            if let Some(it) = &d.intent {
                let now = now(self.clock);
                let account = self.gw.account(now)?;
                let v = risk::check(
                    &self.limits,
                    &View {
                        account: &account,
                        balance_usd: self.balance,
                        last_event_ts: self.last_event_ts,
                        book_ts: self.book_ts.get(&it.market).copied().unwrap_or(0.0),
                        now,
                        fee_rate: self.engine.meta(&it.market).map_or(0.0, |m| m.fee_rate),
                    },
                    it,
                );
                match v {
                    Verdict::Pass => {
                        // Counted as sent even if the gateway fails: the attempt may have left the machine.
                        self.engine.sent(it);
                        let o = self.gw.submit(it).await?;
                        tracing::info!(
                            id = it.id,
                            shares = it.shares,
                            limit = it.limit,
                            ?o,
                            "order"
                        );
                        outcome = Some(o);
                    }
                    Verdict::Block(why) => tracing::info!(id = it.id, why, "blocked"),
                    Verdict::Halt(why) => {
                        tracing::error!(id = it.id, why, "halt");
                        self.gw.halt(why)?;
                    }
                }
                verdict = Some(v);
            }
            self.stats.decision(&d, verdict);
            if let (Some(w), true) = (&mut self.log, d.why != "time" || d.intent.is_some()) {
                serde_json::to_writer(
                    &mut *w,
                    &LogLine {
                        decision: &d,
                        risk: verdict,
                        outcome: outcome.as_ref(),
                    },
                )?;
                w.write_all(b"\n")?;
            }
        }
        // Housekeeping talks to the exchange, so it comes after the decision and never delays it.
        let settled = self.gw.tick(now(self.clock)).await?;
        for s in &settled {
            tracing::info!(
                market = s.market,
                result = s.result.as_str(),
                pnl = s.pnl,
                "settled"
            );
            self.stats.settled(s);
        }
        if !settled.is_empty() || t - self.balance_at >= BALANCE_EVERY_S {
            self.balance = match self.gw.balance().await {
                Ok(b) => {
                    self.balance_at = t;
                    Some(b)
                }
                // One failed read keeps the last value. An old value blocks buying.
                Err(e) => {
                    tracing::warn!("balance: {e}");
                    self.balance
                        .filter(|_| t - self.balance_at <= BALANCE_MAX_AGE_S)
                }
            };
        }
        Ok(())
    }
}

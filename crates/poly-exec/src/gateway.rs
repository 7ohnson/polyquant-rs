//! The gateway itself: construction, submit, recovery.

use crate::answer::{read, Answer};
use crate::chase::Track;
use journal::{Fill, JournalError, Ledger, OrderStatus};
use market::{
    Account as Numbers, Action, Gateway, GatewayError, MarketMeta, OrderIntent, Outcome, Position,
    Settlement, Side,
};
use poly_core::amounts::for_order;
use poly_core::now_ns;
use poly_core::rest::{Account, Balance, Gamma, RestError};
use poly_core::sign::{exchange_for, Order};
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct Config {
    /// An intent older than this is not sent: the book it was decided on is gone.
    pub decision_max_age_s: f64,
    /// Failed orders in a row that halt trading.
    pub error_halt_n: u32,
    /// Age at which balance, approval and account status are read again.
    pub funds_max_age_s: f64,
    /// Pause between lookups of one unknown order.
    pub unknown_poll_s: f64,
    /// How long an order may stay unknown before trading halts.
    pub unknown_halt_s: f64,
    /// How long the trade list may lag behind a finished order before its fill is booked at the limit price.
    pub trades_grace_s: f64,
    /// Results are never out earlier than this after the close.
    pub settle_delay_s: f64,
    /// Pause between lookups of one market's result.
    pub settle_poll_s: f64,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            decision_max_age_s: 5.0,
            error_halt_n: 5,
            funds_max_age_s: 10.0,
            unknown_poll_s: 2.0,
            unknown_halt_s: 60.0,
            trades_grace_s: 30.0,
            settle_delay_s: 15.0,
            settle_poll_s: 5.0,
        }
    }
}

struct Funds {
    at: f64,
    closed_only: bool,
    collateral: Balance,
}

pub struct PolyGateway {
    pub(crate) account: Account,
    pub(crate) gamma: Gamma,
    pub(crate) ledger: Ledger,
    pub(crate) cfg: Config,
    markets: HashMap<String, MarketMeta>,
    funds: Option<Funds>,
    /// Lookup progress of every order in flight. The ledger decides which orders those are.
    pub(crate) tracked: HashMap<String, Track>,
    /// Market to the time its result was last asked for.
    pub(crate) polled: HashMap<String, f64>,
    recovered: bool,
}

pub(crate) fn err(e: impl std::fmt::Display) -> GatewayError {
    GatewayError(e.to_string())
}

pub(crate) fn wall() -> f64 {
    now_ns() as f64 / 1e9
}

/// Taker fee in dollars.
pub(crate) fn fee(rate: f64, shares: f64, px: f64) -> f64 {
    rate * shares * px * (1.0 - px)
}

impl PolyGateway {
    /// `ledger` must have been opened with [`Ledger::open`], which makes this the only process that trades on
    /// it. Put the funder address into its fingerprint, so that two accounts never share a file.
    pub fn new(account: Account, gamma: Gamma, ledger: Ledger, cfg: Config) -> Self {
        PolyGateway {
            account,
            gamma,
            ledger,
            cfg,
            markets: HashMap::new(),
            funds: None,
            tracked: HashMap::new(),
            polled: HashMap::new(),
            recovered: false,
        }
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// Pass on every `Event::Market`. It saves two requests before the first order of a market and keeps the
    /// tick size current. Without it the gateway looks markets up itself.
    pub fn learn(&mut self, meta: &MarketMeta) {
        let now = wall();
        // Long enough to settle from memory, short enough not to grow for ever.
        self.markets.retain(|_, m| m.close_ts as f64 + 3600.0 > now);
        self.markets.insert(meta.id.clone(), meta.clone());
    }

    pub(crate) async fn lookup_meta(&self, market: &str) -> Result<MarketMeta, RestError> {
        if let Some(m) = self.markets.get(market) {
            return Ok(m.clone());
        }
        let found = self.gamma.market(market).await?;
        let mut meta = found
            .ok_or_else(|| RestError::NoAnswer(format!("no market {market}")))?
            .meta;
        // The tick size changes near the extremes, and only the CLOB has the current one.
        meta.tick = self.account.clob.tick_size(&meta.up_token).await?;
        Ok(meta)
    }

    /// A failed ledger write means the ledger may no longer match the exchange. Stop, if that can still be
    /// written; if not, the next order fails on its own insert.
    pub(crate) fn guard<T>(&self, r: journal::Result<T>) -> Result<T, GatewayError> {
        r.map_err(|e| {
            tracing::error!("ledger: {e}");
            let _ = self.ledger.latch_halt("ledger_error", json!(e.to_string()));
            err(e)
        })
    }

    async fn refresh_funds(&mut self) -> Result<(), RestError> {
        let (closed_only, collateral) =
            tokio::join!(self.account.closed_only(), self.account.collateral());
        self.funds = Some(Funds {
            at: wall(),
            closed_only: closed_only?,
            collateral: collateral?,
        });
        Ok(())
    }

    fn funds_stale(&self) -> bool {
        !matches!(&self.funds, Some(f) if wall() - f.at < self.cfg.funds_max_age_s)
    }

    /// Reasons not to send that need no request.
    fn refusal(&self, it: &OrderIntent) -> Result<Option<String>, GatewayError> {
        if let Some(why) = self.ledger.halt().map_err(err)? {
            return Ok(Some(format!("halted: {why}")));
        }
        let now = wall();
        let age = now - it.ts;
        Ok(if now >= it.close_ts as f64 {
            Some("market is closed".into())
        } else if age > self.cfg.decision_max_age_s {
            Some(format!("decision is {age:.1} s old"))
        } else if age < -1.0 {
            // Either the caller's clock or ours was moved, so no age can be trusted.
            Some(format!("decision is {:.1} s in the future", -age))
        } else {
            None
        })
    }

    /// Why this buy cannot be paid for, if so. Selling needs no money and stays allowed in closed-only mode.
    async fn buy_refusal(&mut self, cost: f64, exchange: &str) -> Option<String> {
        if self.funds_stale() {
            if let Err(e) = self.refresh_funds().await {
                return Some(format!("cannot read the account: {e}"));
            }
        }
        let f = self.funds.as_ref()?;
        let allowed = f.collateral.allowances.get(&exchange.to_lowercase());
        if f.closed_only {
            Some("the account is in closed-only mode".into())
        } else if f.collateral.amount < cost {
            Some(format!(
                "not enough balance: {:.2} for {cost:.2}",
                f.collateral.amount
            ))
        } else if allowed.copied().unwrap_or(0.0) < cost {
            Some(format!("exchange {exchange} is not approved to spend pUSD"))
        } else {
            None
        }
    }

    /// Write the answer to the ledger.
    fn record(
        &self,
        it: &OrderIntent,
        fee_rate: f64,
        answer: Answer,
        raw: &Value,
    ) -> journal::Result<Outcome> {
        let l = &self.ledger;
        let data = |why: &str| json!({"error": why, "answer": raw});
        let (status, fill, kind, data, ok, outcome) = match answer {
            Answer::Matched { shares, avg_px } => {
                let fee = fee(fee_rate, shares, avg_px);
                let status = if shares >= f64::from(it.shares) - 0.02 {
                    OrderStatus::Filled
                } else {
                    OrderStatus::Cancelled
                };
                let fill = Fill {
                    shares,
                    avg_px,
                    fee,
                };
                let done = Outcome::Done {
                    shares,
                    avg_px,
                    fee,
                };
                (status, Some(fill), "ack", data(""), Some(true), done)
            }
            Answer::Rejected { reason, systematic } => {
                let data = data(&reason);
                let ok = systematic.then_some(false);
                let out = Outcome::Rejected { reason };
                (OrderStatus::Rejected, None, "rejected", data, ok, out)
            }
            Answer::Unknown(why) => {
                tracing::warn!("order {} is unknown: {why}", it.id);
                let data = data(&why);
                let out = Outcome::Unknown;
                (
                    OrderStatus::Unknown,
                    None,
                    "unknown",
                    data,
                    Some(false),
                    out,
                )
            }
        };
        l.atomic(|| {
            l.update_order(&it.id, status, None, fill, kind, &data)?;
            if let Some(ok) = ok {
                l.note_order_result(ok, self.cfg.error_halt_n)?;
            }
            Ok(())
        })?;
        Ok(outcome)
    }
}

impl Gateway for PolyGateway {
    async fn recover(&mut self) -> Result<(), GatewayError> {
        self.recovered = true;
        self.chase().await
    }

    async fn submit(&mut self, it: &OrderIntent) -> Result<Outcome, GatewayError> {
        if !self.recovered {
            return Err(err("recover() must run before the first order"));
        }
        // Before any refusal: "rejected" would claim that an order which may well exist does not.
        if self.ledger.order(&it.id).map_err(err)?.is_some() {
            return Err(err(JournalError::Duplicate(it.id.clone())));
        }
        let no = |reason: String| Ok(Outcome::Rejected { reason });
        if let Some(reason) = self.refusal(it)? {
            return no(reason);
        }
        let meta = match self.lookup_meta(&it.market).await {
            Ok(m) => m,
            Err(e) => return no(format!("cannot read the market: {e}")),
        };
        self.learn(&meta);
        let buy = it.action == Action::Buy;
        let (amounts, limit) = match for_order(buy, it.shares, it.limit, meta.tick, meta.min_shares)
        {
            Ok(a) => a,
            Err(e) => return no(e.into()),
        };
        let token = match it.side {
            Side::Up => &meta.up_token,
            Side::Down => &meta.down_token,
        };
        let budget = amounts.maker as f64 / 1e6;
        // The fee per dollar spent is rate * (1 - price), so the rate alone bounds it at any price.
        let cap = if buy {
            budget * (1.0 + meta.fee_rate)
        } else {
            0.0
        };
        if buy {
            let Some(exchange) = exchange_for(token, meta.neg_risk) else {
                return no("unreadable token id".into());
            };
            if let Some(reason) = self.buy_refusal(cap, exchange).await {
                return no(reason);
            }
        }
        let creds = self.account.creds();
        let order = Order {
            // The exchange reads it as a JSON number, which is exact up to 53 bits only.
            salt: rand::random::<u64>() >> 11,
            maker: creds.funder,
            token_id: token.clone(),
            maker_amount: amounts.maker,
            taker_amount: amounts.taker,
            side: it.action,
            wallet: creds.wallet,
            timestamp_ms: (now_ns() / 1_000_000) as u64,
            neg_risk: meta.neg_risk,
        };
        let Some(signed) = order.sign(&creds.signer) else {
            return no("unreadable token id".into());
        };
        let body = self.account.order_body(&order, &signed);
        // The requests above take time, and so does an operator's halt.
        if let Some(reason) = self.refusal(it)? {
            return no(reason);
        }
        let l = &self.ledger;
        let stored = l.atomic(|| {
            l.insert_order(it, cap)?;
            l.update_order(
                &it.id,
                OrderStatus::Submitting,
                Some(&signed.id),
                None,
                "signed",
                &json!({"maker": amounts.maker, "taker": amounts.taker, "limit": limit}),
            )
        });
        match stored {
            Ok(_) => {}
            Err(JournalError::Refused(reason)) => return no(reason),
            Err(e) => return Err(err(e)),
        }
        // From here on the order may exist at the exchange. If this future is dropped the row stays
        // SUBMITTING, and the next tick looks the order up.
        let answer = self.account.post_order(body).await;
        self.funds = None;
        let verdict = read(&answer, it.action, budget, limit);
        if matches!(verdict, Answer::Rejected { .. }) {
            // Perhaps because of an outdated tick size. Read it again next time.
            self.markets.remove(&it.market);
        }
        let raw = answer.unwrap_or(Value::Null);
        let recorded = self.record(it, meta.fee_rate, verdict, &raw);
        self.guard(recorded)
    }

    async fn tick(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError> {
        self.chase().await?;
        if self.funds_stale() {
            if let Err(e) = self.refresh_funds().await {
                tracing::warn!("cannot read the account: {e}");
            }
        }
        self.settle(now).await
    }

    fn account(&self, now: f64) -> Result<Numbers, GatewayError> {
        self.ledger.account(now).map_err(err)
    }

    fn position(&self, market: &str, rule_prefix: &str) -> Result<Position, GatewayError> {
        self.ledger.position(market, rule_prefix).map_err(err)
    }

    /// Spendable pUSD. Winnings that were not redeemed yet are not part of it.
    async fn balance(&mut self) -> Result<f64, GatewayError> {
        self.refresh_funds().await.map_err(err)?;
        Ok(self.funds.as_ref().map_or(0.0, |f| f.collateral.amount))
    }

    fn halt(&mut self, reason: &str) -> Result<(), GatewayError> {
        self.ledger
            .latch_halt(reason, Value::Null)
            .map(drop)
            .map_err(err)
    }

    /// Nothing to undo: orders never rest, and whatever is unknown is in the ledger.
    async fn shutdown(&mut self) -> Result<(), GatewayError> {
        Ok(())
    }
}

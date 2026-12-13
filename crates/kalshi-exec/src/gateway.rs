//! The gateway itself: construction, submit, recovery.

use crate::api::{trunc, Api, CallError};
use crate::chase::{Check, Track};
use crate::clock::{Clock, SystemClock};
use crate::parse::parse_ack;
use crate::reject::{classify, Reject};
use crate::req::{order_body, problem, worst_cost};
use journal::{JournalError, Ledger, OrderStatus};
use kalshi_core::rest::Rest;
use market::{Account, Gateway, GatewayError, OrderIntent, Outcome, Position, Settlement};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ExecConfig {
    /// For every request. A create request that runs into it leaves the order unknown.
    pub timeout: Duration,
    /// An intent older than this is not sent: the book it was decided on is gone.
    pub decision_max_age_s: f64,
    /// Taker fee rate, for the worst-case cost of an order.
    pub fee_rate: f64,
    /// Failed orders in a row that halt trading.
    pub error_halt_n: u32,
    /// When to read an order back after its answer.
    pub reconcile_delay_s: f64,
    /// Pauses before each further attempt to read it back.
    pub reconcile_retry_s: Vec<f64>,
    /// Pause between lookups of one unknown order.
    pub unknown_poll_s: f64,
    /// How long an order may stay unknown before trading halts.
    pub unknown_halt_s: f64,
    /// Pages of a list to read before giving up on it.
    pub list_max_pages: u32,
    /// Results are never out earlier than this after the close.
    pub settle_delay_s: f64,
    /// Pause between lookups of one market's result.
    pub settle_poll_s: f64,
    /// Exchange shard whose balance pays for the orders; `None` uses the account total.
    pub shard_index: Option<i64>,
}

impl Default for ExecConfig {
    fn default() -> Self {
        ExecConfig {
            timeout: Duration::from_secs(5),
            decision_max_age_s: 5.0,
            fee_rate: 0.07,
            error_halt_n: 5,
            reconcile_delay_s: 1.0,
            reconcile_retry_s: vec![2.0, 5.0, 15.0],
            unknown_poll_s: 2.0,
            unknown_halt_s: 60.0,
            list_max_pages: 5,
            settle_delay_s: 3.0,
            settle_poll_s: 2.0,
            shard_index: None,
        }
    }
}

pub struct KalshiGateway {
    pub(crate) ledger: Ledger,
    pub(crate) api: Api,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) cfg: ExecConfig,
    /// Lookup progress of every order in flight. The ledger decides which orders those are.
    pub(crate) tracked: BTreeMap<String, Track>,
    /// Finished orders still to be read back.
    pub(crate) checks: Vec<Check>,
    /// Market to the time its result was last asked for.
    pub(crate) polled: HashMap<String, f64>,
    recovered: bool,
}

pub(crate) fn err(e: impl std::fmt::Display) -> GatewayError {
    GatewayError(e.to_string())
}

impl KalshiGateway {
    /// `rest` carries the API key: `Rest::new(base, Some((key_id, signer)))`. `ledger` must have been opened
    /// with [`Ledger::open`], which makes this the only process that trades on it.
    pub fn new(rest: Rest, ledger: Ledger, cfg: ExecConfig) -> Result<Self, GatewayError> {
        Self::with_clock(rest, ledger, cfg, Arc::new(SystemClock::default()))
    }

    pub fn with_clock(
        rest: Rest,
        mut ledger: Ledger,
        cfg: ExecConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, GatewayError> {
        let api = Api::new(rest, clock.clone(), cfg.timeout).map_err(err)?;
        let c = clock.clone();
        ledger.set_clock(move || c.wall());
        Ok(KalshiGateway {
            ledger,
            api,
            clock,
            cfg,
            tracked: BTreeMap::new(),
            checks: Vec::new(),
            polled: HashMap::new(),
            recovered: false,
        })
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// Tokens other requests must leave in the bucket: lookups of unknown orders go first, because they
    /// decide whether trading can go on.
    pub(crate) fn keep(&self) -> u32 {
        u32::from(!self.tracked.is_empty())
    }

    /// A failed ledger write means the ledger may no longer match the exchange. Stop, if that can still be
    /// written; if not, the next order fails on its own insert.
    pub(crate) fn guard<T>(&self, r: journal::Result<T>) -> Result<T, GatewayError> {
        r.map_err(|e| {
            tracing::error!("ledger: {e}");
            let _ = self
                .ledger
                .latch_halt("ledger_error", json!(trunc(&e.to_string())));
            err(e)
        })
    }

    /// Reasons not to send that involve no request and leave no trace in the ledger.
    fn refusal(&self, it: &OrderIntent) -> Result<Option<String>, GatewayError> {
        if let Some(p) = problem(it) {
            return Ok(Some(p));
        }
        if let Some(why) = self.ledger.halt().map_err(err)? {
            return Ok(Some(format!("halted: {why}")));
        }
        let now = self.clock.wall();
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

    /// Write the answer to the ledger. The second value is an order that has to be cancelled.
    fn record(
        &mut self,
        it: &OrderIntent,
        r: Result<Value, CallError>,
    ) -> journal::Result<(Outcome, Option<String>)> {
        let halt_n = self.cfg.error_halt_n;
        let l = &self.ledger;
        let rejected = |status: OrderStatus, kind: &str, why: String, broken: bool| {
            l.atomic(|| {
                l.update_order(
                    &it.id,
                    status,
                    None,
                    None,
                    kind,
                    &json!({"error": trunc(&why)}),
                )?;
                if broken {
                    l.note_order_result(false, halt_n)?;
                }
                Ok((
                    Outcome::Rejected {
                        reason: trunc(&why),
                    },
                    None,
                ))
            })
        };
        let unknown = |why: String, answer: Option<Value>| {
            tracing::warn!("order {} is unknown: {}", it.id, trunc(&why));
            l.atomic(|| {
                l.update_order(
                    &it.id,
                    OrderStatus::Unknown,
                    None,
                    None,
                    "unknown",
                    &json!({"error": trunc(&why), "answer": answer}),
                )?;
                l.note_order_result(false, halt_n)?;
                Ok((Outcome::Unknown, None))
            })
        };
        let answer = match r {
            Ok(v) => v,
            Err(e) if e.not_sent() => {
                return rejected(OrderStatus::Cancelled, "not_sent", e.to_string(), true)
            }
            Err(CallError::Http { status, body }) => {
                let why = format!("HTTP {status}: {body}");
                return match classify(status, &body) {
                    Reject::Certain => rejected(OrderStatus::Rejected, "rejected", why, true),
                    Reject::Funds => rejected(OrderStatus::Rejected, "rejected", why, false),
                    Reject::Uncertain => unknown(why, None),
                };
            }
            Err(e) => return unknown(e.to_string(), None),
        };
        let shares = f64::from(it.shares);
        let ack = match parse_ack(it.side, shares, &answer) {
            Ok(a) => a,
            Err(e) => return unknown(format!("unreadable answer: {e}"), Some(answer)),
        };
        let status = if ack.fill.shares >= shares - 1e-9 {
            OrderStatus::Filled
        } else if ack.remaining > 0.0 {
            OrderStatus::Open
        } else {
            OrderStatus::Cancelled
        };
        l.atomic(|| {
            l.update_order(
                &it.id,
                status,
                Some(&ack.order_id),
                Some(ack.fill),
                "ack",
                &json!({"answer": answer}),
            )?;
            l.note_order_result(true, halt_n)
        })?;
        if status == OrderStatus::Open {
            // Not supposed to happen with immediate-or-cancel. The rest must go, and may fill before it does.
            return Ok((Outcome::Unknown, Some(ack.order_id)));
        }
        self.schedule_check(&it.id, &ack.order_id, self.cfg.reconcile_delay_s);
        Ok((
            Outcome::Done {
                shares: ack.fill.shares,
                avg_px: ack.fill.avg_px,
                fee: ack.fill.fee,
            },
            None,
        ))
    }
}

impl Gateway for KalshiGateway {
    async fn recover(&mut self) -> Result<(), GatewayError> {
        // The check after an answer is planned in memory. Whatever a crash cut off is planned again.
        for r in self.ledger.orders().map_err(err)? {
            let Some(id) = r.order_id.filter(|_| !r.status.is_active()) else {
                continue;
            };
            let mut done = false;
            for kind in ["reconcile", "fill_mismatch", "operator_resolve"] {
                done |= self.ledger.has_event(&r.intent, kind).map_err(err)?;
            }
            if !done {
                self.schedule_check(&r.intent, &id, 0.0);
            }
        }
        self.recovered = true;
        self.cancel_open().await?;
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
        if let Some(reason) = self.refusal(it)? {
            return Ok(Outcome::Rejected { reason });
        }
        match self
            .ledger
            .insert_order(it, worst_cost(it, self.cfg.fee_rate))
        {
            Ok(()) => {}
            Err(JournalError::Refused(reason)) => return Ok(Outcome::Rejected { reason }),
            Err(e) => return Err(err(e)),
        }
        // From here on the order may exist at the exchange. If this future is dropped the row stays
        // SUBMITTING, and the next tick looks the order up.
        let answer = self.api.create(&order_body(it)).await;
        let recorded = self.record(it, answer);
        let (outcome, working) = self.guard(recorded)?;
        if let Some(id) = working {
            self.cancel(&it.id, &it.market, &id).await?;
        }
        Ok(outcome)
    }

    async fn tick(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError> {
        self.chase().await?;
        self.reconcile().await?;
        self.settle(now).await
    }

    fn account(&self, now: f64) -> Result<Account, GatewayError> {
        self.ledger.account(now).map_err(err)
    }

    fn position(&self, market: &str, rule_prefix: &str) -> Result<Position, GatewayError> {
        self.ledger.position(market, rule_prefix).map_err(err)
    }

    async fn balance(&mut self) -> Result<f64, GatewayError> {
        self.api
            .balance(self.cfg.shard_index, self.keep())
            .await
            .map_err(err)
    }

    fn halt(&mut self, reason: &str) -> Result<(), GatewayError> {
        self.ledger
            .latch_halt(reason, Value::Null)
            .map(drop)
            .map_err(err)
    }

    async fn shutdown(&mut self) -> Result<(), GatewayError> {
        self.cancel_open().await
    }
}

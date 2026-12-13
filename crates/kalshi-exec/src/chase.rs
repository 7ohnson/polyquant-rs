//! Finding out what happened to orders: lookups of unknown ones, and the read-back of finished ones.

use crate::api::{trunc, CallError};
use crate::gateway::{err, KalshiGateway};
use crate::parse::{num, parse_order, Asked};
use crate::req::client_order_id;
use journal::{Fill, OrderRow, OrderStatus};
use market::GatewayError;
use serde_json::{json, Value};
use std::collections::VecDeque;

/// Lookup progress of one order in flight.
pub(crate) struct Track {
    /// When it was sent, on the monotonic clock.
    since: f64,
    last_check: f64,
    /// Where a list lookup continues. Pages are read over several ticks when tokens run out.
    cursor: Option<String>,
    pages: u32,
    /// A failed lookup was logged; later ones would only repeat it.
    noted: bool,
    cancel_noted: bool,
}

/// A finished order to read back at `due`.
pub(crate) struct Check {
    due: f64,
    intent: String,
    order_id: String,
    tried: usize,
}

/// Read once more after a lookup settled an order: the first answer may have been slightly out of date.
const RECHECK_S: f64 = 5.0;

impl KalshiGateway {
    pub(crate) fn schedule_check(&mut self, intent: &str, order_id: &str, delay_s: f64) {
        self.checks.push(Check {
            due: self.clock.mono() + delay_s,
            intent: intent.into(),
            order_id: order_id.into(),
            tried: 0,
        });
    }

    /// Look up every order in flight that is due, and halt if one stays unresolved too long.
    pub(crate) async fn chase(&mut self) -> Result<(), GatewayError> {
        let rows = self.ledger.active_orders().map_err(err)?;
        self.tracked
            .retain(|k, _| rows.iter().any(|r| r.intent == *k));
        for r in &rows {
            if !self.tracked.contains_key(&r.intent) {
                let t = self.track(r);
                self.tracked.insert(r.intent.clone(), t);
            }
            if r.status == OrderStatus::Submitting {
                let done = self.ledger.update_order(
                    &r.intent,
                    OrderStatus::Unknown,
                    None,
                    None,
                    "unknown",
                    &json!({"error": "interrupted while sending"}),
                );
                self.guard(done)?;
            }
        }
        for r in &rows {
            let now = self.clock.mono();
            if now - self.tracked[&r.intent].last_check < self.cfg.unknown_poll_s {
                continue;
            }
            match self.look_up(r).await {
                Err(CallError::Later) => break,
                Err(e) => self.lookup_failed(r, &e)?,
                // Not listed is not proof: the list may lag behind. Keep looking until the halt.
                Ok(None) => {}
                Ok(Some(o)) => self.found(r, &o).await?,
            }
            if let Some(t) = self.tracked.get_mut(&r.intent) {
                t.last_check = now;
            }
        }
        let now = self.clock.mono();
        let late: Vec<&String> = self
            .tracked
            .iter()
            .filter(|(_, t)| now - t.since > self.cfg.unknown_halt_s)
            .map(|(k, _)| k)
            .collect();
        if !late.is_empty()
            && self
                .ledger
                .latch_halt("unknown_order", json!({"orders": late}))
                .map_err(err)?
        {
            tracing::error!("halted: the fate of {late:?} is still unknown");
        }
        Ok(())
    }

    /// The waiting time counts from the decision, so restarting does not extend it. If the wall clock was
    /// set back the age is meaningless; treat the order as overdue.
    fn track(&self, r: &OrderRow) -> Track {
        let waited = self.clock.wall() - r.created;
        let waited = if waited >= -1.0 {
            waited.max(0.0)
        } else {
            f64::INFINITY
        };
        Track {
            since: self.clock.mono() - waited,
            last_check: f64::NEG_INFINITY,
            cursor: None,
            pages: 0,
            noted: false,
            cancel_noted: false,
        }
    }

    async fn look_up(&mut self, r: &OrderRow) -> Result<Option<Value>, CallError> {
        if let Some(id) = &r.order_id {
            return self.api.order(id, 0).await.map(Some);
        }
        let cid = client_order_id(&r.intent);
        let max = self.cfg.list_max_pages;
        let Some(t) = self.tracked.get_mut(&r.intent) else {
            return Ok(None);
        };
        loop {
            let page = self
                .api
                .list("orders", &r.market, t.cursor.as_deref(), 0)
                .await;
            if page == Err(CallError::Later) {
                return Err(CallError::Later);
            }
            let cursor = t.cursor.take();
            t.pages += 1;
            let (items, next) = match page {
                Ok(p) => p,
                Err(e) => {
                    t.pages = 0;
                    return Err(e);
                }
            };
            let hit = items.into_iter().find(|o| o["client_order_id"] == cid);
            if hit.is_some() || next.is_none() {
                t.pages = 0;
                return Ok(hit);
            }
            if t.pages >= max || next == cursor {
                t.pages = 0;
                return Err(CallError::BadAnswer(format!(
                    "order list did not end within {max} pages"
                )));
            }
            t.cursor = next;
        }
    }

    fn lookup_failed(&mut self, r: &OrderRow, e: &CallError) -> Result<(), GatewayError> {
        if r.status == OrderStatus::Open && matches!(e, CallError::Http { status: 404, .. }) {
            // It was there. What already matched stays in the ledger; only the certainty is gone.
            let done = self.ledger.update_order(
                &r.intent,
                OrderStatus::Unknown,
                None,
                None,
                "unknown",
                &json!({"error": "the exchange no longer finds the order"}),
            );
            self.guard(done)?;
        }
        let first = self
            .tracked
            .get_mut(&r.intent)
            .is_some_and(|t| !std::mem::replace(&mut t.noted, true));
        if first {
            let note = self.ledger.event(
                Some(&r.intent),
                "lookup_failed",
                &json!({"error": trunc(&e.to_string())}),
            );
            self.guard(note)?;
        }
        Ok(())
    }

    /// The exchange showed us an order in flight.
    async fn found(&mut self, r: &OrderRow, o: &Value) -> Result<(), GatewayError> {
        let view = match parse_order(o, asked(r)) {
            Ok(v) => v,
            Err(e) => return self.lookup_failed(r, &CallError::BadAnswer(e)),
        };
        let order_id = view.order_id.or_else(|| r.order_id.clone());
        // A size once confirmed is never reduced automatically.
        let less = view.fill.shares + 1e-9 < r.matched;
        let fill = (!less).then_some(view.fill);
        if view.resting {
            if r.status != OrderStatus::Open || (view.fill.shares - r.matched).abs() > 1e-9 {
                let done = self.ledger.update_order(
                    &r.intent,
                    OrderStatus::Open,
                    order_id.as_deref(),
                    fill,
                    "still_open",
                    &json!({"order": o}),
                );
                self.guard(done)?;
            }
            if let Some(id) = order_id {
                self.cancel(&r.intent, &r.market, &id).await?;
            }
            return Ok(());
        }
        let status = if view.fill.shares.max(r.matched) >= r.shares - 1e-9 {
            OrderStatus::Filled
        } else {
            OrderStatus::Cancelled
        };
        let done = self.ledger.atomic(|| {
            let wrote = self.ledger.update_order(
                &r.intent,
                status,
                order_id.as_deref(),
                fill,
                "found",
                &json!({"order": o}),
            )?;
            if wrote && less {
                self.ledger
                    .flag_mismatch(&r.intent, view.fill.shares, json!({"order": o}))?;
            }
            Ok(wrote)
        });
        self.guard(done)?;
        tracing::info!("order {} is {}", r.intent, status.as_str());
        self.tracked.remove(&r.intent);
        if let Some(id) = order_id.filter(|_| !less) {
            self.schedule_check(&r.intent, &id, RECHECK_S);
        }
        Ok(())
    }

    /// Cancel everything that is known to be working.
    pub(crate) async fn cancel_open(&mut self) -> Result<(), GatewayError> {
        for r in self.ledger.active_orders().map_err(err)? {
            match &r.order_id {
                Some(id) => self.cancel(&r.intent, &r.market, id).await?,
                None => tracing::warn!("order {} is {}", r.intent, r.status.as_str()),
            }
        }
        Ok(())
    }

    /// Ask for a cancel. Its answer does not decide anything: the order is looked up until it is closed.
    pub(crate) async fn cancel(
        &mut self,
        intent: &str,
        ticker: &str,
        order_id: &str,
    ) -> Result<(), GatewayError> {
        let data = match self.api.cancel(order_id, ticker).await {
            Ok(()) => json!({"order_id": order_id}),
            Err(e) => json!({"order_id": order_id, "error": trunc(&e.to_string())}),
        };
        // A stubborn order is cancelled on every lookup; one line in the log is enough.
        if let Some(t) = self.tracked.get_mut(intent) {
            if std::mem::replace(&mut t.cancel_noted, true) {
                return Ok(());
            }
        }
        let r = self.ledger.event(Some(intent), "cancel", &data);
        self.guard(r)
    }

    // ---------------------------------------------------------------- finished orders

    /// Read back finished orders that are due: the size must agree, and the fee becomes exact.
    pub(crate) async fn reconcile(&mut self) -> Result<(), GatewayError> {
        let now = self.clock.mono();
        let (due, later): (Vec<_>, _) = std::mem::take(&mut self.checks)
            .into_iter()
            .partition(|c| c.due <= now);
        self.checks = later;
        let mut due = VecDeque::from(due);
        while let Some(c) = due.pop_front() {
            let r = match self.ledger.order(&c.intent) {
                Ok(Some(r)) if !r.is_active() && r.mismatch.is_none() => r,
                Ok(_) => continue,
                Err(e) => {
                    due.push_front(c);
                    self.checks.extend(due);
                    return Err(err(e));
                }
            };
            let last = c.tried > self.cfg.reconcile_retry_s.len();
            let done = if last {
                self.fee_from_fills(&r, &c.order_id).await
            } else {
                self.read_back(&r, &c.order_id).await
            };
            match done {
                Ok(written) => {
                    if let Err(e) = self.guard(written) {
                        due.push_front(c);
                        self.checks.extend(due);
                        return Err(e);
                    }
                }
                // No token, or a 429: not the order's fault, so it does not count as a try.
                Err(CallError::Later) => {
                    due.push_front(c);
                    break;
                }
                Err(e) => {
                    let note = self.ledger.event(
                        Some(&c.intent),
                        if last {
                            "reconcile_gave_up"
                        } else {
                            "reconcile_failed"
                        },
                        &json!({"error": trunc(&e.to_string()), "try": c.tried + 1}),
                    );
                    self.guard(note)?;
                    if !last {
                        // The last entry of the schedule is followed directly by the trade list.
                        let wait = self.cfg.reconcile_retry_s.get(c.tried).copied();
                        self.checks.push(Check {
                            due: self.clock.mono() + wait.unwrap_or(0.0),
                            tried: c.tried + 1,
                            ..c
                        });
                    }
                }
            }
        }
        self.checks.extend(due);
        Ok(())
    }

    /// The outer error is the exchange's, the inner one the ledger's.
    async fn read_back(
        &mut self,
        r: &OrderRow,
        order_id: &str,
    ) -> Result<journal::Result<()>, CallError> {
        let o = self.api.order(order_id, self.keep()).await?;
        let view = parse_order(&o, asked(r)).map_err(CallError::BadAnswer)?;
        if view.resting {
            // The answer said it was over. Make that true, then read again.
            if let Err(e) = self.cancel(&r.intent, &r.market, order_id).await {
                return Err(CallError::NotSent(e.to_string()));
            }
            return Err(CallError::BadAnswer("order is still working".into()));
        }
        let data = json!({"order": o});
        if (view.fill.shares - r.matched).abs() > 1e-6 {
            tracing::error!(
                "halted: order {} matched {} at the exchange, {} in the ledger",
                r.intent,
                view.fill.shares,
                r.matched
            );
            return Ok(self.ledger.flag_mismatch(&r.intent, view.fill.shares, data));
        }
        if r.matched <= 0.0 {
            return Ok(self.ledger.event(Some(&r.intent), "reconcile", &data));
        }
        // The price in the answer is truncated to four decimals, the cost here is not. A larger difference
        // means the cost is not what we take it for, so the answer's price stays.
        let old = r.fill();
        let close = (view.fill.avg_px - old.avg_px).abs() <= 2e-4;
        let fill = Fill {
            shares: r.matched,
            avg_px: if close { view.fill.avg_px } else { old.avg_px },
            fee: view.fill.fee,
        };
        Ok(self.ledger.amend_fill(&r.intent, fill, "reconcile", &data))
    }

    /// The order cannot be read back. Its trades carry the exact fee too.
    async fn fee_from_fills(
        &mut self,
        r: &OrderRow,
        order_id: &str,
    ) -> Result<journal::Result<()>, CallError> {
        if r.matched <= 0.0 {
            return Err(CallError::BadAnswer("order could not be read back".into()));
        }
        let (mut shares, mut fee) = (0.0, 0.0);
        let mut cursor: Option<String> = None;
        for _ in 0..self.cfg.list_max_pages {
            let (items, next) = self
                .api
                .list("fills", &r.market, cursor.as_deref(), self.keep())
                .await?;
            for f in items.iter().filter(|f| f["order_id"] == order_id) {
                shares += num(f, "count_fp").map_err(CallError::BadAnswer)?;
                fee += num(f, "fee_cost").map_err(CallError::BadAnswer)?;
            }
            cursor = next;
            if cursor.is_none() {
                break;
            }
        }
        if cursor.is_some() {
            return Err(CallError::BadAnswer("the trade list is too long".into()));
        }
        if shares <= 0.0 {
            return Err(CallError::BadAnswer(
                "no trade of this order is listed".into(),
            ));
        }
        if (shares - r.matched).abs() > 1e-6 {
            tracing::error!(
                "halted: trades of order {} add up to {shares}, the ledger has {}",
                r.intent,
                r.matched
            );
            let data = json!({"order_id": order_id, "source": "fills"});
            return Ok(self.ledger.flag_mismatch(&r.intent, shares, data));
        }
        let fill = Fill { fee, ..r.fill() };
        Ok(self.ledger.amend_fill(
            &r.intent,
            fill,
            "fee_from_fills",
            &json!({"order_id": order_id, "fee": fee}),
        ))
    }
}

fn asked(r: &OrderRow) -> Asked {
    Asked {
        side: r.side,
        action: r.action,
        shares: r.shares,
        limit: r.limit,
    }
}

use crate::api::{trunc, Api, CallError};
use crate::clock::Clock;
use crate::limiter::RateLimiter;
use crate::parse::{order_view, parse_create, py_float, py_float_or0, Balance};
use crate::req::{book_side, client_order_id, Action, InvalidReq, OrderReq, Side};
use kalshi_core::pyfmt::py_round_n;
use kalshi_core::rest::Rest;
use kalshi_journal::{py_str, JournalError, Ledger, OrderRow, OrderSet, OrderStatus, PyNum};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

pub const EPS: f64 = 1e-9;

#[derive(Debug, Clone)]
pub struct ExecConfig {
    pub mode: String,
    pub post_timeout: Duration,
    pub get_timeout: Duration,
    pub reconcile_delay_s: f64,
    pub unknown_halt_s: f64,
    pub unknown_poll_s: f64,
    pub unknown_absent_confirm_s: f64,
    pub unknown_absent_min_checks: u32,
    pub list_max_pages: usize,
    pub error_halt_n: u32,
    pub settle_delay_s: f64,
    pub settle_max_per_poll: usize,
    pub shard_index: Option<i64>,
}

impl Default for ExecConfig {
    fn default() -> Self {
        ExecConfig {
            mode: "live".into(),
            post_timeout: Duration::from_secs(5),
            get_timeout: Duration::from_secs(5),
            reconcile_delay_s: 1.0,
            unknown_halt_s: 60.0,
            unknown_poll_s: 2.0,
            unknown_absent_confirm_s: 30.0,
            unknown_absent_min_checks: 2,
            list_max_pages: 5,
            error_halt_n: 5,
            settle_delay_s: 3.0,
            settle_max_per_poll: 6,
            shard_index: None,
        }
    }
}

pub trait ExecHooks: Send {
    fn balance_zero(&mut self, _ticker: &str) {}
    fn settled_extra(&mut self, _market: &str, _result: &str, _pnl: f64) -> Map<String, Value> {
        Map::new()
    }
}

pub struct NoHooks;
impl ExecHooks for NoHooks {}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Counters {
    pub err_streak: u32,
    pub unknown_streak: u32,
    pub order_errors: u64,
    pub unknown_total: u64,
    pub reconcile_mismatch: u64,
    pub balance_insufficient: u64,
    pub duplicate_rejects: u64,
    pub settle_errors: u64,
    pub settle_429: u64,
    pub balance_errors: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectClass {
    Funds,
    ShardFunds,
    Other,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SubmitOutcome {
    Acked {
        status: OrderStatus,
        matched: f64,
        price: Option<f64>,
        fee: f64,
        order_id: Option<String>,
    },
    Rejected { class: RejectClass, code: u16 },
    Unknown,
    Duplicate,
}

#[derive(Debug)]
pub enum ExecError {
    Invalid(InvalidReq),
    Halted(String),
    AlreadySent(String),
    Journal(JournalError),
    Config(String),
}

impl std::fmt::Display for ExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecError::Invalid(e) => write!(f, "{e}"),
            ExecError::Halted(r) => write!(f, "账本已停机({r}),不下单"),
            ExecError::AlreadySent(i) => write!(f, "意图号 {i} 本进程已发过,不再发"),
            ExecError::Journal(e) => write!(f, "账本: {e}"),
            ExecError::Config(m) => write!(f, "配置: {m}"),
        }
    }
}

impl std::error::Error for ExecError {}

impl From<JournalError> for ExecError {
    fn from(e: JournalError) -> Self {
        ExecError::Journal(e)
    }
}

impl From<InvalidReq> for ExecError {
    fn from(e: InvalidReq) -> Self {
        ExecError::Invalid(e)
    }
}

pub type Result<T> = std::result::Result<T, ExecError>;

#[derive(Debug, Clone)]
struct Unknown {
    ticker: String,
    cid: String,
    order_id: Option<String>,
    since: f64,
    last_check: Option<f64>,
    absent_checks: u32,
    failed_once: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Settled {
    pub market: String,
    pub result: String,
    pub pnl: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TickReport {
    pub reconciled: usize,
    pub resolved: usize,
    pub unknown_halt: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RecoverReport {
    pub unsent_cancelled: usize,
    pub unknown: usize,
    pub open: usize,
}

struct Prepared {
    cid: String,
    body: Vec<u8>,
}

pub struct Executor {
    ledger: Ledger,
    api: Api,
    clock: Arc<dyn Clock>,
    cfg: ExecConfig,
    hooks: Box<dyn ExecHooks>,
    reconciles: Vec<(f64, String, String)>,
    unknowns: BTreeMap<String, Unknown>,
    markets: BTreeMap<String, f64>,
    settled_local: HashSet<String>,
    sent: HashSet<String>,
    counters: Counters,
}

impl Executor {
    pub fn new(
        mut ledger: Ledger,
        rest: Rest,
        clock: Arc<dyn Clock>,
        cfg: ExecConfig,
    ) -> Result<Self> {
        let mut api =
            Api::new(rest, clock.clone(), RateLimiter::default()).map_err(ExecError::Config)?;
        api.post_timeout = cfg.post_timeout;
        api.get_timeout = cfg.get_timeout;
        let c2 = clock.clone();
        ledger.set_clock(move || c2.wall());
        Ok(Executor {
            ledger,
            api,
            clock,
            cfg,
            hooks: Box::new(NoHooks),
            reconciles: Vec::new(),
            unknowns: BTreeMap::new(),
            markets: BTreeMap::new(),
            settled_local: HashSet::new(),
            sent: HashSet::new(),
            counters: Counters::default(),
        })
    }

    pub fn set_hooks(&mut self, hooks: Box<dyn ExecHooks>) {
        self.hooks = hooks;
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn into_ledger(self) -> Ledger {
        self.ledger
    }

    pub fn api(&self) -> &Api {
        &self.api
    }

    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    pub fn err_streak(&self) -> u32 {
        self.counters.err_streak
    }

    pub fn unknown_streak(&self) -> u32 {
        self.counters.unknown_streak
    }

    pub fn unresolved_unknown(&self) -> usize {
        self.unknowns.len()
    }

    pub fn pending_reconciles(&self) -> usize {
        self.reconciles.len()
    }

    pub fn track_market(&mut self, ticker: &str, close_ts: f64) {
        if close_ts.is_finite() {
            self.markets.insert(ticker.to_string(), close_ts);
        }
    }

    fn event(&self, intent: Option<&str>, kind: &str, data: Value) -> Result<()> {
        self.ledger.event(intent, kind, &data, None)?;
        Ok(())
    }

    fn apply_result(
        &self,
        intent: &str,
        status: OrderStatus,
        order_id: Option<String>,
        matched: f64,
        price: Option<f64>,
        fee: f64,
    ) -> Result<()> {
        let charge = py_round_n(matched * price.unwrap_or(0.0) + fee, 6);
        self.ledger.update_order(
            intent,
            status,
            &[
                OrderSet::OrderId(order_id),
                OrderSet::Matched(PyNum::Float(matched)),
                OrderSet::AvgPrice(price.map(PyNum::Float)),
                OrderSet::Fee(Some(PyNum::Float(fee))),
                OrderSet::Charge(PyNum::Float(charge)),
            ],
        )?;
        Ok(())
    }

    fn note_error(&mut self, ok: bool) -> Result<()> {
        if ok {
            self.counters.err_streak = 0;
            return Ok(());
        }
        self.counters.err_streak += 1;
        self.counters.order_errors += 1;
        let n = self.counters.err_streak;
        if n >= self.cfg.error_halt_n && self.ledger.latch_halt(&format!("order_errors:{n}"))? {
            self.event(None, "halt", json!({"code": "order_errors", "n": n}))?;
        }
        Ok(())
    }

    fn row(&self, intent: &str) -> Result<Option<OrderRow>> {
        Ok(self
            .ledger
            .rows_where("intent=?", [intent])?
            .into_iter()
            .next())
    }

    fn track_unknown(&mut self, intent: &str, ticker: &str, order_id: Option<String>) {
        let since = self.clock.mono();
        self.unknowns.insert(
            intent.to_string(),
            Unknown {
                ticker: ticker.to_string(),
                cid: client_order_id(intent),
                order_id: order_id.filter(|s| !s.is_empty()),
                since,
                last_check: None,
                absent_checks: 0,
                failed_once: false,
            },
        );
    }

    pub async fn submit(&mut self, req: OrderReq) -> Result<SubmitOutcome> {
        self.submit_many(vec![req])
            .await
            .pop()
            .unwrap_or_else(|| Err(ExecError::Config("内部错误:没有结果".into())))
    }

    pub async fn submit_many(&mut self, reqs: Vec<OrderReq>) -> Vec<Result<SubmitOutcome>> {
        let n = reqs.len();
        let mut results: Vec<Option<Result<SubmitOutcome>>> = (0..n).map(|_| None).collect();
        let mut prepared = Vec::new();
        for (i, req) in reqs.into_iter().enumerate() {
            match self.prepare(&req) {
                Ok(p) => prepared.push((i, req, p)),
                Err(e) => results[i] = Some(Err(e)),
            }
        }
        let outs = {
            let api = &self.api;
            let clock = &self.clock;
            let futs = prepared.iter().map(|(_, _, p)| async move {
                let t0 = clock.mono();
                let r = api.create(&p.body).await;
                (r, (clock.mono() - t0) * 1000.0)
            });
            futures_util::future::join_all(futs).await
        };
        for ((i, req, p), (r, ms)) in prepared.into_iter().zip(outs) {
            results[i] = Some(self.finish(&req, &p.cid, r, ms));
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(ExecError::Config("内部错误:缺结果".into()))))
            .collect()
    }

    fn prepare(&mut self, req: &OrderReq) -> Result<Prepared> {
        req.validate()?;
        if let Some(h) = self.ledger.halt()?.filter(|h| !h.is_empty()) {
            return Err(ExecError::Halted(h));
        }
        if self.sent.contains(&req.intent) {
            return Err(ExecError::AlreadySent(req.intent.clone()));
        }
        self.ledger
            .insert_order(&req.intent_json(), &self.cfg.mode)?;
        self.sent.insert(req.intent.clone());
        self.ledger
            .update_order(&req.intent, OrderStatus::Submitting, &[])?;
        self.track_market(&req.ticker, req.close_ts);
        Ok(Prepared {
            cid: req.client_order_id(),
            body: req.body(),
        })
    }

    fn finish(
        &mut self,
        req: &OrderReq,
        cid: &str,
        r: std::result::Result<Value, CallError>,
        ack_ms: f64,
    ) -> Result<SubmitOutcome> {
        match r {
            Ok(resp) => self.on_ack(req, cid, resp, ack_ms),
            Err(CallError::Http { code, text }) => self.on_http_error(req, cid, code, &text),
            Err(e) if e.not_sent() => {
                self.event(
                    Some(&req.intent),
                    "not_sent",
                    json!({"error": trunc(&e.to_string(), 200)}),
                )?;
                self.apply_result(&req.intent, OrderStatus::Cancelled, None, 0.0, None, 0.0)?;
                Ok(SubmitOutcome::Rejected {
                    class: RejectClass::Other,
                    code: 0,
                })
            }
            Err(e) => self.on_unknown(req, cid, &e.to_string(), None),
        }
    }

    fn on_unknown(
        &mut self,
        req: &OrderReq,
        cid: &str,
        error: &str,
        resp: Option<&Value>,
    ) -> Result<SubmitOutcome> {
        let mut data = json!({"error": trunc(error, 200), "client_id": cid});
        if let (Some(r), Some(m)) = (resp, data.as_object_mut()) {
            m.insert("resp".into(), r.clone());
        }
        self.event(Some(&req.intent), "unknown", data)?;
        self.apply_result(&req.intent, OrderStatus::Unknown, None, 0.0, None, 0.0)?;
        self.track_unknown(&req.intent, &req.ticker, None);
        self.counters.unknown_total += 1;
        self.counters.unknown_streak += 1;
        self.note_error(false)?;
        Ok(SubmitOutcome::Unknown)
    }

    fn on_ack(
        &mut self,
        req: &OrderReq,
        cid: &str,
        resp: Value,
        ack_ms: f64,
    ) -> Result<SubmitOutcome> {
        if !resp.is_object() {
            return self.on_unknown(req, cid, "BadResponse: 回执不是 JSON 对象", Some(&resp));
        }
        let a = match parse_create(req.side, &resp) {
            Ok(a) => a,
            Err(e) => {
                return self.on_unknown(req, cid, &format!("BadResponse: {e}"), Some(&resp));
            }
        };
        let mut data = Map::new();
        data.insert("resp".into(), resp.clone());
        data.insert("ack_ms".into(), Value::from(py_round_n(ack_ms, 2)));
        if let Some(t) = req.decision.get("trigger") {
            data.insert("trigger".into(), t.clone());
        }
        self.event(Some(&req.intent), "ack", Value::Object(data))?;
        let shares = req.shares.as_f64();
        let status = if a.matched >= shares - EPS {
            OrderStatus::Filled
        } else if a.remaining > 0.0 && resp.get("status").and_then(Value::as_str) == Some("resting")
        {
            OrderStatus::Open
        } else {
            OrderStatus::Cancelled
        };
        self.apply_result(
            &req.intent,
            status,
            a.order_id.clone(),
            a.matched,
            a.price,
            a.fee,
        )?;
        self.note_error(true)?;
        self.counters.unknown_streak = 0;
        if let Some(oid) = a.order_id.as_deref().filter(|s| !s.is_empty()) {
            let due = self.clock.mono() + self.cfg.reconcile_delay_s;
            self.reconciles
                .push((due, req.intent.clone(), oid.to_string()));
        }
        Ok(SubmitOutcome::Acked {
            status,
            matched: a.matched,
            price: a.price,
            fee: a.fee,
            order_id: a.order_id,
        })
    }

    fn on_http_error(
        &mut self,
        req: &OrderReq,
        cid: &str,
        code: u16,
        text: &str,
    ) -> Result<SubmitOutcome> {
        let err = trunc(&format!("HTTP {code}: {text}"), 300);
        if is_duplicate_reject(code, text) {
            self.counters.duplicate_rejects += 1;
            self.counters.unknown_total += 1;
            self.counters.unknown_streak += 1;
            self.event(
                Some(&req.intent),
                "duplicate_client_order_id",
                json!({"error": err, "client_id": cid}),
            )?;
            self.apply_result(&req.intent, OrderStatus::Unknown, None, 0.0, None, 0.0)?;
            self.track_unknown(&req.intent, &req.ticker, None);
            return Ok(SubmitOutcome::Duplicate);
        }
        self.event(Some(&req.intent), "rejected", json!({"error": err}))?;
        self.apply_result(&req.intent, OrderStatus::Rejected, None, 0.0, None, 0.0)?;
        self.counters.unknown_streak = 0;
        let full = format!("HTTP {code}: {text}");
        if req.action == Action::Buy && full.to_lowercase().contains("insufficient") {
            self.counters.balance_insufficient += 1;
            let class = if full.contains("insufficient_shard_balance") {
                self.event(
                    Some(&req.intent),
                    "shard_balance_missing",
                    json!({"ticker": req.ticker, "shard": self.cfg.shard_index}),
                )?;
                RejectClass::ShardFunds
            } else {
                self.event(
                    Some(&req.intent),
                    "balance_insufficient",
                    json!({"ticker": req.ticker, "error": trunc(&full, 200)}),
                )?;
                RejectClass::Funds
            };
            self.hooks.balance_zero(&req.ticker);
            return Ok(SubmitOutcome::Rejected { class, code });
        }
        self.note_error(false)?;
        Ok(SubmitOutcome::Rejected {
            class: RejectClass::Other,
            code,
        })
    }

    pub async fn tick(&mut self) -> Result<TickReport> {
        let mut rep = TickReport::default();
        let now = self.clock.mono();
        let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.reconciles)
            .into_iter()
            .partition(|(t, _, _)| *t <= now);
        self.reconciles = rest;
        for (_, intent, oid) in due {
            self.reconcile(&intent, &oid).await?;
            rep.reconciled += 1;
        }
        let intents: Vec<String> = self.unknowns.keys().cloned().collect();
        for intent in intents {
            let now = self.clock.mono();
            let Some(u) = self.unknowns.get(&intent) else {
                continue;
            };
            if u.last_check
                .is_some_and(|t| now - t < self.cfg.unknown_poll_s)
            {
                continue;
            }
            if self.resolve(&intent).await? {
                rep.resolved += 1;
            }
        }
        let now = self.clock.mono();
        if self
            .unknowns
            .values()
            .any(|u| now - u.since > self.cfg.unknown_halt_s)
            && self.ledger.latch_halt("unknown_order")?
        {
            self.event(None, "halt", json!({"code": "unknown_order"}))?;
            rep.unknown_halt = true;
        }
        Ok(rep)
    }

    async fn reconcile(&mut self, intent: &str, oid: &str) -> Result<()> {
        match self.api.get_order(oid).await {
            Err(e) => self.event(
                Some(intent),
                "reconcile_failed",
                json!({"error": trunc(&e.to_string(), 200)}),
            ),
            Ok(o) => {
                let o = match o.get("order") {
                    Some(x) => x.clone(),
                    None => o,
                };
                self.apply_reconcile(intent, &o)
            }
        }
    }

    fn apply_reconcile(&mut self, intent: &str, o: &Value) -> Result<()> {
        if !o.is_object() {
            return self.event(
                Some(intent),
                "reconcile_failed",
                json!({"error": "订单响应不是 JSON 对象"}),
            );
        }
        let row = self.row(intent)?;
        let fill = o.get("fill_count_fp").filter(|v| !v.is_null());
        if let (Some(fill), Some(row)) = (fill, row.as_ref()) {
            let parsed = py_float(fill).and_then(|f| {
                py_float_or0(
                    row.matched
                        .as_ref()
                        .map(|s| Value::String(s.clone()))
                        .as_ref(),
                )
                .map(|m| (f, m))
            });
            match parsed {
                Ok((f, m)) => {
                    if (f - m).abs() > 1e-6 {
                        self.counters.reconcile_mismatch += 1;
                        self.event(
                            Some(intent),
                            "reconcile_mismatch",
                            json!({"ledger": row.matched, "exchange": fill}),
                        )?;
                    }
                }
                Err(e) => {
                    return self.event(
                        Some(intent),
                        "reconcile_failed",
                        json!({"error": trunc(&format!("ValueError: {e}"), 200)}),
                    );
                }
            }
        }
        let g = |k: &str| o.get(k).cloned().unwrap_or(Value::Null);
        self.event(
            Some(intent),
            "reconcile",
            json!({"status": g("status"), "fill": g("fill_count_fp"), "fees": g("taker_fees_dollars"),
                   "cost": g("taker_fill_cost_dollars")}),
        )?;
        if let Some(fees) = o.get("taker_fees_dollars").filter(|v| !v.is_null()) {
            match py_float(fees) {
                Ok(f) => {
                    self.ledger.correct_fee(intent, &py_str(fees), f)?;
                }
                Err(e) => {
                    return self.event(
                        Some(intent),
                        "reconcile_failed",
                        json!({"error": trunc(&format!("ValueError: {e}"), 200)}),
                    );
                }
            }
        }
        Ok(())
    }

    async fn resolve(&mut self, intent: &str) -> Result<bool> {
        let Some(u) = self.unknowns.get(intent).cloned() else {
            return Ok(false);
        };
        let now = self.clock.mono();
        if let Some(e) = self.unknowns.get_mut(intent) {
            e.last_check = Some(now);
        }
        let found: std::result::Result<Option<Value>, CallError> = match u.order_id.as_deref() {
            Some(oid) => match self.api.get_order(oid).await {
                Ok(v) => Ok(Some(v.get("order").cloned().unwrap_or(v))),
                Err(CallError::Http { code: 404, .. }) => Ok(None),
                Err(e) => Err(e),
            },
            None => self.find_by_client_id(&u.ticker, &u.cid).await,
        };
        match found {
            Err(e) => {
                if !u.failed_once {
                    if let Some(x) = self.unknowns.get_mut(intent) {
                        x.failed_once = true;
                    }
                    self.event(
                        Some(intent),
                        "unknown_lookup_failed",
                        json!({"error": trunc(&e.to_string(), 200), "client_id": u.cid}),
                    )?;
                }
                Ok(false)
            }
            Ok(Some(o)) => {
                self.resolve_with_order(intent, &u, &o)?;
                Ok(true)
            }
            Ok(None) => {
                let checks = u.absent_checks + 1;
                if let Some(x) = self.unknowns.get_mut(intent) {
                    x.absent_checks = checks;
                }
                let waited = self.clock.mono() - u.since;
                if checks >= self.cfg.unknown_absent_min_checks
                    && waited >= self.cfg.unknown_absent_confirm_s
                {
                    self.event(
                        Some(intent),
                        "unknown_not_found",
                        json!({"client_id": u.cid, "checks": checks, "waited_s": py_round_n(waited, 3)}),
                    )?;
                    self.apply_result(intent, OrderStatus::Cancelled, None, 0.0, None, 0.0)?;
                    self.unknowns.remove(intent);
                    return Ok(true);
                }
                Ok(false)
            }
        }
    }

    async fn find_by_client_id(
        &self,
        ticker: &str,
        cid: &str,
    ) -> std::result::Result<Option<Value>, CallError> {
        let mut cursor: Option<String> = None;
        for _ in 0..self.cfg.list_max_pages.max(1) {
            let (orders, next) = self.api.list_orders(ticker, cursor.as_deref()).await?;
            if let Some(o) = orders
                .into_iter()
                .find(|o| o.get("client_order_id").and_then(Value::as_str) == Some(cid))
            {
                return Ok(Some(o));
            }
            match next {
                Some(c) => cursor = Some(c),
                None => return Ok(None),
            }
        }
        Ok(None)
    }

    fn resolve_with_order(&mut self, intent: &str, u: &Unknown, o: &Value) -> Result<()> {
        let view = match order_view(o) {
            Ok(v) => v,
            Err(e) => {
                self.event(
                    Some(intent),
                    "unknown_lookup_failed",
                    json!({"error": trunc(&format!("BadResponse: {e}"), 200), "client_id": u.cid}),
                )?;
                return Ok(());
            }
        };
        let Some(row) = self.row(intent)? else {
            self.unknowns.remove(intent);
            return Ok(());
        };
        let shares = py_float_or0(Some(&Value::String(row.quantity.clone()))).unwrap_or(0.0);
        let side = row.outcome.as_deref().and_then(side_of).unwrap_or(Side::Up);
        let action = if row.action.as_deref() == Some("sell") {
            Action::Sell
        } else {
            Action::Buy
        };
        let px = if view.fill > 0.0 {
            let per = view.cost / view.fill;
            let yes = if book_side(side, action) == "bid" {
                py_round_n(per, 4)
            } else {
                py_round_n(1.0 - per, 4)
            };
            Some(match side {
                Side::Up => yes,
                Side::Down => py_round_n(1.0 - yes, 4),
            })
        } else {
            None
        };
        let fee = py_round_n(view.taker_fees, 4);
        let status = if view.status.as_deref() == Some("resting") && view.remaining > 0.0 {
            OrderStatus::Open
        } else if view.fill >= shares - EPS {
            OrderStatus::Filled
        } else {
            OrderStatus::Cancelled
        };
        self.event(
            Some(intent),
            "unknown_resolved",
            json!({"client_id": u.cid, "order": o}),
        )?;
        let oid = view.order_id.clone().or_else(|| u.order_id.clone());
        self.apply_result(intent, status, oid, view.fill, px, fee)?;
        self.unknowns.remove(intent);
        self.apply_reconcile(intent, o)
    }

    pub async fn recover(&mut self) -> Result<RecoverReport> {
        let mut rep = RecoverReport::default();
        for r in self.ledger.rows()? {
            self.sent.insert(r.intent.clone());
        }
        if let Ok(v) = self.ledger.restore_view() {
            for r in &v.unsettled {
                if let Some(c) = r
                    .decision_json()
                    .ok()
                    .and_then(|d| d.get("close_ts").and_then(Value::as_f64))
                {
                    self.track_market(&r.market, c);
                }
            }
        }
        for r in self.ledger.active_rows()? {
            if let Some(c) = r
                .decision_json()
                .ok()
                .and_then(|d| d.get("close_ts").and_then(Value::as_f64))
            {
                self.track_market(&r.market, c);
            }
            let cid = client_order_id(&r.intent);
            match r.status_enum() {
                Some(OrderStatus::Preparing) => {
                    self.event(
                        Some(&r.intent),
                        "recover_unsent",
                        json!({"status": r.status}),
                    )?;
                    self.apply_result(&r.intent, OrderStatus::Cancelled, None, 0.0, None, 0.0)?;
                    rep.unsent_cancelled += 1;
                }
                Some(OrderStatus::Submitting) => {
                    self.event(
                        Some(&r.intent),
                        "recover_unknown",
                        json!({"status": r.status, "client_id": cid}),
                    )?;
                    self.apply_result(&r.intent, OrderStatus::Unknown, None, 0.0, None, 0.0)?;
                    self.track_unknown(&r.intent, &r.market, None);
                    rep.unknown += 1;
                }
                Some(OrderStatus::Unknown) => {
                    self.event(
                        Some(&r.intent),
                        "recover_unknown",
                        json!({"status": r.status, "client_id": cid}),
                    )?;
                    self.track_unknown(&r.intent, &r.market, r.order_id.clone());
                    rep.unknown += 1;
                }
                Some(OrderStatus::Open) => {
                    if let Some(oid) = r.order_id.clone().filter(|s| !s.is_empty()) {
                        match self.api.cancel(&oid, &r.market).await {
                            Ok(_) => self.event(
                                Some(&r.intent),
                                "cancel_on_recover",
                                json!({"order_id": oid}),
                            )?,
                            Err(e) => self.event(
                                Some(&r.intent),
                                "cancel_on_recover_failed",
                                json!({"error": trunc(&e.to_string(), 200)}),
                            )?,
                        }
                    }
                    self.track_unknown(&r.intent, &r.market, r.order_id.clone());
                    rep.open += 1;
                }
                _ => {}
            }
        }
        Ok(rep)
    }

    pub async fn poll_settlements(&mut self) -> Result<Vec<Settled>> {
        let now = self.clock.wall();
        let mut due: Vec<(String, f64)> = self
            .markets
            .iter()
            .filter(|(m, c)| {
                !self.settled_local.contains(*m) && now >= **c + self.cfg.settle_delay_s
            })
            .map(|(m, c)| (m.clone(), *c))
            .collect();
        due.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mut out = Vec::new();
        for (m, close_ts) in due.into_iter().take(self.cfg.settle_max_per_poll) {
            if self.ledger.settlement(&m)?.is_some() {
                self.settled_local.insert(m);
                continue;
            }
            let r = match self.api.market(&m).await {
                Ok(r) => r,
                Err(CallError::RateLimited(_)) => {
                    self.counters.settle_429 += 1;
                    break;
                }
                Err(_) => {
                    self.counters.settle_errors += 1;
                    continue;
                }
            };
            let result = r.get("result").and_then(Value::as_str).unwrap_or("");
            if result == "yes" || result == "no" {
                let ev = r.get("expiration_value").cloned().unwrap_or(Value::Null);
                if let Some(s) = self.settle_market(&m, close_ts, result, &ev)? {
                    out.push(s);
                }
            }
        }
        Ok(out)
    }

    fn settle_market(
        &mut self,
        market: &str,
        close_ts: f64,
        result: &str,
        ev: &Value,
    ) -> Result<Option<Settled>> {
        let rows = self.ledger.rows_where("market=?", [market])?;
        if rows.iter().any(OrderRow::is_active) {
            return Ok(None);
        }
        let win = if result == "yes" { "Up" } else { "Down" };
        let mut pnl = 0.0f64;
        let mut held = 0.0f64;
        let mut legs = 0usize;
        for r in &rows {
            let m = r.matched_f64()?;
            if m <= 0.0 {
                continue;
            }
            let price = match r.avg_price.as_deref().map(|s| s.trim().parse::<f64>()) {
                Some(Ok(p)) if p.is_finite() => p,
                _ => {
                    self.event(
                        Some(&r.intent),
                        "settle_failed",
                        json!({"market": market, "error": "成交张数 > 0 但没有均价"}),
                    )?;
                    return Ok(None);
                }
            };
            let fee = match r.fee.as_deref() {
                None | Some("") => 0.0,
                Some(s) => s.trim().parse::<f64>().unwrap_or(f64::NAN),
            };
            if !fee.is_finite() {
                self.event(
                    Some(&r.intent),
                    "settle_failed",
                    json!({"market": market, "error": "手续费文本解析不了"}),
                )?;
                return Ok(None);
            }
            legs += 1;
            if r.action.as_deref() == Some("buy") {
                pnl -= m * price + fee;
            } else {
                pnl += m * price - fee;
            }
            if r.outcome.as_deref() == Some(win) {
                held += if r.action.as_deref() == Some("buy") {
                    m
                } else {
                    -m
                };
            }
        }
        pnl += 0.0f64.max(py_round_n(held, 6));
        self.settled_local.insert(market.to_string());
        if legs == 0 {
            return Ok(Some(Settled {
                market: market.to_string(),
                result: result.to_string(),
                pnl: None,
            }));
        }
        self.ledger
            .settle(market, close_ts, result, ev, pnl, "rest")?;
        let mut data = Map::new();
        data.insert("market".into(), Value::String(market.into()));
        data.insert("result".into(), Value::String(result.into()));
        data.insert("expiration_value".into(), ev.clone());
        data.insert("pnl".into(), Value::from(py_round_n(pnl, 6)));
        data.insert("source".into(), Value::String("rest".into()));
        for (k, v) in self.hooks.settled_extra(market, result, pnl) {
            if !data.contains_key(&k) {
                data.insert(k, v);
            }
        }
        self.event(None, "settled", Value::Object(data))?;
        Ok(Some(Settled {
            market: market.to_string(),
            result: result.to_string(),
            pnl: Some(pnl),
        }))
    }

    pub async fn balance(&mut self) -> std::result::Result<Balance, CallError> {
        let r = self.api.balance(self.cfg.shard_index).await;
        if r.is_err() {
            self.counters.balance_errors += 1;
        }
        r
    }

    pub async fn cancel_on_exit(&mut self) -> Result<usize> {
        let mut n = 0;
        for r in self.ledger.active_rows()? {
            match r.order_id.clone().filter(|s| !s.is_empty()) {
                Some(oid) => match self.api.cancel(&oid, &r.market).await {
                    Ok(_) => {
                        self.event(Some(&r.intent), "cancel_on_exit", json!({"order_id": oid}))?;
                        n += 1;
                    }
                    Err(e) => self.event(
                        Some(&r.intent),
                        "cancel_on_exit_failed",
                        json!({"error": trunc(&e.to_string(), 200)}),
                    )?,
                },
                None => self.event(
                    Some(&r.intent),
                    "exit_with_unsent_or_unknown",
                    json!({"status": r.status}),
                )?,
            }
        }
        Ok(n)
    }
}

pub fn is_duplicate_reject(code: u16, text: &str) -> bool {
    let _ = code;
    text.contains("order_already_exists") || text.to_lowercase().contains("duplicate")
}

pub fn side_of(s: &str) -> Option<Side> {
    match s {
        "Up" => Some(Side::Up),
        "Down" => Some(Side::Down),
        _ => None,
    }
}

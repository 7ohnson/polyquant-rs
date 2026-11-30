use crate::api::{id_ok, trunc, Api, CallError, Pace};
use crate::clock::Clock;
use crate::limiter::RateLimiter;
use crate::parse::{
    num_strict, order_view, parse_create, py_float_or0, side_price, yes_avg_from_cost, Balance,
    ExOrderStatus,
};
use crate::req::{book_side, client_order_id, Action, InvalidReq, OrderReq, Side};
use kalshi_core::pyfmt::py_round_n;
use kalshi_core::rest::Rest;
use kalshi_journal::{py_str, JournalError, Ledger, OrderRow, OrderSet, OrderStatus, PyNum};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

pub const EPS: f64 = 1e-9;

const TRACK: Pace = Pace::Now { keep: 0 };

#[derive(Debug, Clone)]
pub struct ExecConfig {
    pub mode: String,
    pub post_timeout: Duration,
    pub get_timeout: Duration,
    pub reconcile_delay_s: f64,
    pub unknown_halt_s: f64,
    pub unknown_poll_s: f64,
    pub unknown_auto_absent: bool,
    pub unknown_absent_confirm_s: f64,
    pub unknown_absent_min_checks: u32,
    pub list_max_pages: usize,
    pub error_halt_n: u32,
    pub settle_delay_s: f64,
    pub settle_max_per_poll: usize,
    pub shard_index: Option<i64>,
    pub reconcile_retry_s: Vec<f64>,
    pub decision_max_age_s: f64,
    pub post_resolve_reconcile_s: f64,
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
            unknown_auto_absent: false,
            unknown_absent_confirm_s: 30.0,
            unknown_absent_min_checks: 2,
            list_max_pages: 5,
            error_halt_n: 5,
            settle_delay_s: 3.0,
            settle_max_per_poll: 6,
            shard_index: None,
            reconcile_retry_s: vec![2.0, 5.0, 15.0],
            decision_max_age_s: 5.0,
            post_resolve_reconcile_s: 5.0,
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
    Uncertain { code: u16 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectKind {
    Duplicate,
    Certain,
    Uncertain,
}

pub const META_FILL_MISMATCH: &str = "exec_fill_mismatch";
const ZERO_RECHECK_S: f64 = 5.0;
pub const ZERO_RECHECK_MAX: usize = 32;

pub const META_ERR_STREAK: &str = "exec_err_streak";
pub const FILL_PENDING_HALT: &str = "reconcile_fill_pending";
pub const SETTLE_CONFLICT_HALT: &str = "settle_conflict";

#[derive(Debug, Clone, PartialEq)]
pub enum SettleCheck {
    Verify { result: String, since: f64 },
    Conflict {
        ledger_result: String,
        exchange_result: String,
        at: f64,
    },
}

pub const SETTLE_CHECK_EVENTS: [&str; 5] = [
    "operator_settle",
    "operator_resettle",
    "settle_conflict",
    "settle_verified",
    "operator_confirm_settle",
];

pub fn settle_checks(ledger: &Ledger) -> Result<BTreeMap<String, SettleCheck>> {
    let q = format!(
        "SELECT seq, kind, data, at FROM events WHERE kind IN ({}) ORDER BY seq",
        SETTLE_CHECK_EVENTS
            .iter()
            .map(|k| format!("'{k}'"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let rows: Vec<(i64, String, String, f64)> = {
        let mut st = ledger.conn().prepare(&q).map_err(JournalError::from)?;
        let it = st
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .map_err(JournalError::from)?;
        it.collect::<std::result::Result<_, _>>()
            .map_err(JournalError::from)?
    };
    let mut out: BTreeMap<String, SettleCheck> = BTreeMap::new();
    for (seq, kind, data, at) in rows {
        let d = match kalshi_journal::py_json_loads(&data) {
            Ok(d @ Value::Object(_)) => d,
            _ => Value::Null,
        };
        let s = |k: &str| d.get(k).and_then(Value::as_str).map(String::from);
        let Some(m) = s("market") else {
            out.insert(
                format!("#{seq}"),
                SettleCheck::Conflict {
                    ledger_result: format!("<{kind} 事件 #{seq} 读不懂>"),
                    exchange_result: trunc(&data, 200),
                    at,
                },
            );
            continue;
        };
        match kind.as_str() {
            "operator_settle" => {
                out.insert(
                    m,
                    SettleCheck::Verify {
                        result: s("result").unwrap_or_default(),
                        since: at,
                    },
                );
            }
            "operator_resettle" => {
                if s("via").as_deref() != Some("correct_fill") {
                    out.insert(
                        m,
                        SettleCheck::Verify {
                            result: s("new_result").unwrap_or_default(),
                            since: at,
                        },
                    );
                }
            }
            "settle_conflict" => {
                out.insert(
                    m,
                    SettleCheck::Conflict {
                        ledger_result: s("ledger_result").unwrap_or_default(),
                        exchange_result: s("exchange_result").unwrap_or_default(),
                        at,
                    },
                );
            }
            _ => {
                out.remove(&m);
            }
        }
    }
    Ok(out)
}

pub fn settle_conflicts(ledger: &Ledger) -> Result<BTreeMap<String, (String, String)>> {
    Ok(settle_checks(ledger)?
        .into_iter()
        .filter_map(|(m, c)| match c {
            SettleCheck::Conflict {
                ledger_result,
                exchange_result,
                ..
            } => Some((m, (ledger_result, exchange_result))),
            _ => None,
        })
        .collect())
}

pub fn settle_unverified(ledger: &Ledger) -> Result<BTreeMap<String, String>> {
    Ok(settle_checks(ledger)?
        .into_iter()
        .filter_map(|(m, c)| match c {
            SettleCheck::Verify { result, .. } => Some((m, result)),
            _ => None,
        })
        .collect())
}

pub const SETTLE_VERIFY_MAX_S: f64 = 1800.0;
pub const SETTLE_UNVERIFIED_HALT: &str = "settle_unverified";

pub fn settle_unverified_overdue(ledger: &Ledger, now: f64) -> Result<BTreeMap<String, f64>> {
    Ok(settle_checks(ledger)?
        .into_iter()
        .filter_map(|(m, c)| match c {
            SettleCheck::Verify { since, .. } if now - since > SETTLE_VERIFY_MAX_S => {
                Some((m, since))
            }
            _ => None,
        })
        .collect())
}

pub fn settle_verify_tried(ledger: &Ledger, market: &str) -> Result<bool> {
    let mut st = ledger
        .conn()
        .prepare(
            "SELECT kind, data FROM events WHERE kind IN ('operator_settle','operator_resettle','settle_verify_tried') ORDER BY seq",
        )
        .map_err(JournalError::from)?;
    let rows: Vec<(String, String)> = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(JournalError::from)?
        .collect::<std::result::Result<_, _>>()
        .map_err(JournalError::from)?;
    let mut tried = false;
    for (kind, data) in rows {
        let d = kalshi_journal::py_json_loads(&data).unwrap_or(Value::Null);
        if d.get("market").and_then(Value::as_str) != Some(market) {
            continue;
        }
        match kind.as_str() {
            "settle_verify_tried" => tried = true,
            "operator_resettle" if d.get("via").and_then(Value::as_str) == Some("correct_fill") => {
            }
            _ => tried = false,
        }
    }
    Ok(tried)
}

pub fn settle_verified_at(ledger: &Ledger) -> Result<BTreeMap<String, f64>> {
    let mut st = ledger
        .conn()
        .prepare(
            "SELECT data, at FROM events WHERE kind IN ('settle_verified','operator_confirm_settle') ORDER BY seq",
        )
        .map_err(JournalError::from)?;
    let rows: Vec<(String, f64)> = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(JournalError::from)?
        .collect::<std::result::Result<_, _>>()
        .map_err(JournalError::from)?;
    let mut out = BTreeMap::new();
    for (data, at) in rows {
        if let Some(m) = kalshi_journal::py_json_loads(&data)
            .ok()
            .and_then(|d| d.get("market").and_then(Value::as_str).map(String::from))
        {
            out.insert(m, at);
        }
    }
    Ok(out)
}

pub fn rebuild_fill_mismatches(ledger: &Ledger) -> Result<BTreeMap<String, Value>> {
    let mut last_reg: HashMap<String, (i64, Value, f64)> = HashMap::new();
    let mut last_done: HashMap<String, i64> = HashMap::new();
    for ev in ledger.events()? {
        let Some(i) = ev.intent.clone() else {
            continue;
        };
        match ev.kind.as_str() {
            "operator_resolve" => {
                let Ok(d) = kalshi_journal::py_json_loads(&ev.data) else {
                    continue;
                };
                let from = d.get("from_status").and_then(Value::as_str).unwrap_or("");
                if d.get("offline").is_some_and(Value::is_object)
                    && matches!(from, "SUBMITTING" | "OPEN")
                {
                    let m = match d.get("resolution").and_then(|r| r.get("matched")) {
                        Some(x) => x.clone(),
                        None => json!(0.0),
                    };
                    last_reg.insert(
                        i,
                        (
                            ev.seq,
                            json!({"code": OFFLINE_UNVERIFIED, "ledger": m, "ledger_fill": m,
                                   "exchange": Value::Null, "exchange_fill": Value::Null,
                                   "from_status": from}),
                            ev.at,
                        ),
                    );
                }
            }
            "offline_resolve_verified" => {
                last_done.insert(i, ev.seq);
            }
            "halt" | "fill_mismatch_pending" => {
                let Ok(d) = kalshi_journal::py_json_loads(&ev.data) else {
                    continue;
                };
                let code = d.get("code").and_then(Value::as_str).unwrap_or("");
                if matches!(
                    code,
                    "reconcile_fill_above_ledger" | "reconcile_fill_below_ledger"
                ) {
                    last_reg.insert(i, (ev.seq, d, ev.at));
                }
            }
            "operator_correct_fill" | "operator_confirm_fill" => {
                last_done.insert(i, ev.seq);
            }
            _ => {}
        }
    }
    let mut out = BTreeMap::new();
    for (i, (seq, d, at)) in last_reg {
        if last_done.get(&i).is_some_and(|x| *x > seq) {
            continue;
        }
        let g = |k: &str| d.get(k).cloned().unwrap_or(Value::Null);
        let mut v = json!({"ledger": g("ledger"), "exchange": g("exchange"), "ledger_fill": g("ledger_fill"),
                   "exchange_fill": g("exchange_fill"), "code": g("code"), "at": at, "rebuilt": true});
        if d.get("from_status").is_some() {
            v["from_status"] = g("from_status");
        }
        out.insert(i, v);
    }
    Ok(out)
}

pub const OFFLINE_UNVERIFIED: &str = "offline_resolve_unverified";

pub fn fill_mismatch_meta_unreadable(ledger: &Ledger) -> Result<Option<String>> {
    let Some(s) = ledger.meta(META_FILL_MISMATCH)? else {
        return Ok(None);
    };
    let Ok(Value::Object(m)) = serde_json::from_str::<Value>(&s) else {
        return Ok(Some(s));
    };
    for (k, v) in &m {
        if !v.is_object() || ledger.rows_where("intent=?", [k])?.is_empty() {
            return Ok(Some(s));
        }
    }
    Ok(None)
}

pub fn fill_mismatches(ledger: &Ledger) -> Result<BTreeMap<String, Value>> {
    Ok(parse_mismatches(ledger.meta(META_FILL_MISMATCH)?))
}

fn parse_mismatches(raw: Option<String>) -> BTreeMap<String, Value> {
    match raw {
        None => BTreeMap::new(),
        Some(s) => match serde_json::from_str::<Value>(&s) {
            Ok(Value::Object(m)) => m.into_iter().collect(),
            _ => BTreeMap::from([("<meta 读不懂>".to_string(), Value::String(s))]),
        },
    }
}

fn dump_mismatches(m: &BTreeMap<String, Value>) -> Option<String> {
    if m.is_empty() {
        None
    } else {
        Some(Value::Object(m.clone().into_iter().collect()).to_string())
    }
}

pub const CERTAIN_FUNDS_CODES: [&str; 2] = ["insufficient_balance", "insufficient_shard_balance"];

pub fn reject_error_code(text: &str) -> Option<String> {
    let v: Value = serde_json::from_str(text.trim()).ok()?;
    if !v.is_object() {
        return None;
    }
    let code_of = |o: &Value| {
        o.get("code")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .map(String::from)
    };
    code_of(&v).or_else(|| v.get("error").and_then(code_of))
}

pub fn classify_reject(code: u16, text: &str) -> RejectKind {
    if is_duplicate_reject(code, text) {
        return RejectKind::Duplicate;
    }
    match code {
        409 => RejectKind::Uncertain,
        429 | 401 => RejectKind::Certain,
        400 | 403 | 404 | 422 => match reject_error_code(text) {
            Some(_) => RejectKind::Certain,
            None => RejectKind::Uncertain,
        },
        400..=499 => match reject_error_code(text) {
            Some(c) if CERTAIN_FUNDS_CODES.contains(&c.as_str()) => RejectKind::Certain,
            _ => RejectKind::Uncertain,
        },
        _ => RejectKind::Uncertain,
    }
}

#[derive(Debug)]
pub enum ExecError {
    Invalid(InvalidReq),
    Halted(String),
    AlreadySent(String),
    Journal(JournalError),
    Config(String),
    NotRecovered,
    Stale(String),
    Operator(String),
}

impl std::fmt::Display for ExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecError::Invalid(e) => write!(f, "{e}"),
            ExecError::Halted(r) => write!(f, "账本已停机({r}),不下单"),
            ExecError::AlreadySent(i) => write!(f, "意图号 {i} 本进程已发过,不再发"),
            ExecError::Journal(e) => write!(f, "账本: {e}"),
            ExecError::Config(m) => write!(f, "配置: {m}"),
            ExecError::NotRecovered => write!(f, "还没调 recover(),不下单"),
            ExecError::Stale(m) => write!(f, "过期,不下单: {m}"),
            ExecError::Operator(m) => write!(f, "操作员入口: {m}"),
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
    open: bool,
    cancel_failed_once: bool,
    absent_unconfirmed_once: bool,
    orders_pager: Pager,
    fills_pager: Pager,
}

#[derive(Debug, Clone, Default)]
struct Pager {
    cursor: Option<String>,
    pages: usize,
}

#[derive(Debug, Clone)]
struct Rec {
    due: f64,
    intent: String,
    oid: String,
    tried: usize,
}

#[derive(Debug, Clone)]
struct OfflineChk {
    ticker: String,
    cid: String,
    order_id: Option<String>,
    due: f64,
    pager: Pager,
    fills_pager: Pager,
    noted: bool,
}

const OFFLINE_RECHECK_S: f64 = 15.0;

enum Step {
    Done,
    Pending,
    Deferred,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ManualResolution {
    NotPlaced,
    Executed {
        matched: f64,
        avg_price: f64,
        fee: f64,
        order_id: Option<String>,
    },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct CashFlow {
    pub trades: f64,
    pub payouts: f64,
    pub total: f64,
    pub estimated: Vec<String>,
    pub operator: Vec<String>,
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
    pub reconcile_failed: usize,
    pub deferred: usize,
    pub resolved: usize,
    pub dropped: usize,
    pub unknown_halt: bool,
    pub open_halt: bool,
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
    prep_ms: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SubmitTiming {
    pub prep_ms: f64,
    pub http_ms: f64,
    pub finish_ms: f64,
    pub wal_sync_ms: f64,
}

pub struct Executor {
    ledger: Ledger,
    api: Api,
    clock: Arc<dyn Clock>,
    cfg: ExecConfig,
    hooks: Box<dyn ExecHooks>,
    reconciles: Vec<Rec>,
    unknowns: BTreeMap<String, Unknown>,
    markets: BTreeMap<String, f64>,
    settled_local: HashSet<String>,
    settled_zero: HashMap<String, f64>,
    settle_polled: HashMap<String, f64>,
    sent: HashSet<String>,
    counters: Counters,
    recovered: bool,
    offline: BTreeMap<String, OfflineChk>,
    verify_tried: HashSet<(String, u64)>,
    timing: HashMap<String, SubmitTiming>,
    wal_broken: Option<String>,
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
            settled_zero: HashMap::new(),
            settle_polled: HashMap::new(),
            sent: HashSet::new(),
            counters: Counters::default(),
            recovered: false,
            offline: BTreeMap::new(),
            verify_tried: HashSet::new(),
            timing: HashMap::new(),
            wal_broken: None,
        })
    }

    pub fn submit_timing(&self, intent: &str) -> Option<SubmitTiming> {
        self.timing.get(intent).copied()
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

    pub fn limiter(&self) -> RateLimiter {
        self.api.limiter()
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
        self.unknowns.values().filter(|u| !u.open).count()
    }

    pub fn unresolved_open(&self) -> usize {
        self.unknowns.values().filter(|u| u.open).count()
    }

    pub fn pending_reconciles(&self) -> usize {
        self.reconciles.len()
    }

    pub fn track_market(&mut self, ticker: &str, close_ts: f64) {
        if close_ts.is_finite() {
            self.markets.insert(ticker.to_string(), close_ts);
        }
    }

    fn bg_pace(&self) -> Pace {
        Pace::Now {
            keep: u32::from(!self.unknowns.is_empty()),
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
        apply_result_on(&self.ledger, intent, status, order_id, matched, price, fee)
    }

    fn stored_err_streak(&self) -> Result<u32> {
        Ok(self
            .ledger
            .meta(META_ERR_STREAK)?
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(0))
    }

    fn note_error(&mut self, ok: bool) -> Result<()> {
        if ok {
            self.counters.err_streak = 0;
            if self.ledger.meta(META_ERR_STREAK)?.is_some() {
                self.ledger.del_meta(META_ERR_STREAK)?;
            }
            return Ok(());
        }
        self.counters.err_streak = self.stored_err_streak()? + 1;
        self.ledger.set_meta(
            META_ERR_STREAK,
            &self.counters.err_streak.to_string(),
            false,
        )?;
        self.counters.order_errors += 1;
        let n = self.counters.err_streak;
        if n >= self.cfg.error_halt_n && self.ledger.latch_halt(&format!("order_errors:{n}"))? {
            self.event(None, "halt", json!({"code": "order_errors", "n": n}))?;
        }
        Ok(())
    }

    fn latch_if_fill_pending(&mut self) -> Result<Option<&'static str>> {
        let pend = fill_mismatches(&self.ledger)?;
        if !pend.is_empty() {
            if self.ledger.latch_halt(FILL_PENDING_HALT)? {
                self.event(
                    None,
                    "halt",
                    json!({"code": FILL_PENDING_HALT, "intents": pend.keys().collect::<Vec<_>>()}),
                )?;
            }
            return Ok(Some(FILL_PENDING_HALT));
        }
        let conf = settle_conflicts(&self.ledger)?;
        if !conf.is_empty() {
            if self.ledger.latch_halt(SETTLE_CONFLICT_HALT)? {
                self.event(
                    None,
                    "halt",
                    json!({"code": SETTLE_CONFLICT_HALT, "markets": conf.keys().collect::<Vec<_>>(), "pending": true}),
                )?;
            }
            return Ok(Some(SETTLE_CONFLICT_HALT));
        }
        let late = settle_unverified_overdue(&self.ledger, self.clock.wall())?;
        if !late.is_empty() {
            if self.ledger.latch_halt(SETTLE_UNVERIFIED_HALT)? {
                self.event(
                    None,
                    "halt",
                    json!({"code": SETTLE_UNVERIFIED_HALT, "markets": late, "limit_s": SETTLE_VERIFY_MAX_S}),
                )?;
            }
            return Ok(Some(SETTLE_UNVERIFIED_HALT));
        }
        Ok(None)
    }

    fn row(&self, intent: &str) -> Result<Option<OrderRow>> {
        Ok(self
            .ledger
            .rows_where("intent=?", [intent])?
            .into_iter()
            .next())
    }

    fn track_unknown(&mut self, intent: &str, ticker: &str, order_id: Option<String>) {
        self.track(intent, ticker, order_id, false);
    }

    fn track(&mut self, intent: &str, ticker: &str, order_id: Option<String>, open: bool) {
        let since = self.clock.mono();
        self.track_since(intent, ticker, order_id, open, since);
    }

    fn track_recovered(
        &mut self,
        intent: &str,
        ticker: &str,
        order_id: Option<String>,
        open: bool,
        created: f64,
    ) {
        let now_wall = self.clock.wall();
        let now_mono = self.clock.mono();
        let waited = now_wall - created;
        let since = if created.is_finite() && waited >= -1.0 {
            now_mono - waited.max(0.0)
        } else {
            now_mono - self.cfg.unknown_halt_s - 1.0
        };
        self.track_since(intent, ticker, order_id, open, since);
    }

    fn track_since(
        &mut self,
        intent: &str,
        ticker: &str,
        order_id: Option<String>,
        open: bool,
        since: f64,
    ) {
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
                open,
                cancel_failed_once: false,
                absent_unconfirmed_once: false,
                orders_pager: Pager::default(),
                fills_pager: Pager::default(),
            },
        );
    }

    fn after_journal_error(&mut self, req: &OrderReq, cid: &str, err: &str) {
        if !self.unknowns.contains_key(&req.intent) {
            self.track_unknown(&req.intent, &req.ticker, None);
        }
        let _ = self
            .ledger
            .update_order(&req.intent, OrderStatus::Unknown, &[]);
        let _ = self.event(
            Some(&req.intent),
            "journal_error_after_send",
            json!({"error": trunc(err, 200), "client_id": cid}),
        );
        if let Ok(true) = self.ledger.latch_halt("journal_error") {
            let _ = self.event(None, "halt", json!({"code": "journal_error"}));
        }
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
        self.timing.clear();
        for (i, req) in reqs.into_iter().enumerate() {
            match self.prepare(&req) {
                Ok(p) => prepared.push((i, req, p)),
                Err(e) => results[i] = Some(Err(e)),
            }
        }
        let wal = (!prepared.is_empty()).then(|| self.ledger.wal_path());
        let (outs, wal_sync) = {
            let api = &self.api;
            let clock = &self.clock;
            let futs = prepared.iter().map(|(_, _, p)| async move {
                let t0 = clock.mono();
                let r = api.create(&p.body).await;
                (r, (clock.mono() - t0) * 1000.0)
            });
            let sync = async move {
                let wal = wal?;
                let t0 = std::time::Instant::now();
                let r = match tokio::task::spawn_blocking(move || kalshi_journal::sync_wal(&wal)).await {
                    Ok(r) => r.map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                };
                Some((r, t0.elapsed().as_secs_f64() * 1000.0))
            };
            futures_util::future::join(futures_util::future::join_all(futs), sync).await
        };
        let wal_sync_ms = match wal_sync {
            Some((Err(err), _)) => {
                self.wal_broken = Some(trunc(&err, 200));
                let _ = self.event(None, "wal_sync_error", json!({"error": trunc(&err, 200)}));
                if let Ok(true) = self.ledger.latch_halt("journal_error") {
                    let _ = self.event(None, "halt", json!({"code": "journal_error"}));
                }
                f64::NAN
            }
            Some((Ok(()), ms)) => ms,
            None => f64::NAN,
        };
        for ((i, req, p), (r, ms)) in prepared.into_iter().zip(outs) {
            let t0 = std::time::Instant::now();
            let out = self.finish(&req, &p.cid, r, ms).await;
            let finish_ms = t0.elapsed().as_secs_f64() * 1000.0;
            self.timing.insert(
                req.intent.clone(),
                SubmitTiming {
                    prep_ms: p.prep_ms,
                    http_ms: ms,
                    finish_ms,
                    wal_sync_ms,
                },
            );
            if let Err(ExecError::Journal(e)) = &out {
                let msg = e.to_string();
                self.after_journal_error(&req, &p.cid, &msg);
            }
            results[i] = Some(out);
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(ExecError::Config("内部错误:缺结果".into()))))
            .collect()
    }

    fn prepare(&mut self, req: &OrderReq) -> Result<Prepared> {
        let t0 = std::time::Instant::now();
        if !self.recovered {
            return Err(ExecError::NotRecovered);
        }
        if let Some(why) = &self.wal_broken {
            return Err(ExecError::Journal(JournalError::BadInput(format!("WAL 落盘报过错,不再发单:{why}"))));
        }
        req.validate()?;
        if let Some(h) = self.ledger.halt()?.filter(|h| !h.is_empty()) {
            return Err(ExecError::Halted(h));
        }
        if let Some(why) = self.latch_if_fill_pending()? {
            return Err(ExecError::Halted(why.into()));
        }
        let now = self.clock.wall();
        let stale = if now >= req.close_ts {
            Some(("market_closed", now - req.close_ts))
        } else if req.ts > now + 1.0 {
            Some(("decision_in_future", now - req.ts))
        } else if now - req.ts > self.cfg.decision_max_age_s {
            Some(("decision_stale", now - req.ts))
        } else {
            None
        };
        if let Some((reason, by)) = stale {
            self.event(
                Some(&req.intent),
                "submit_refused",
                json!({"reason": reason, "ticker": req.ticker, "late_s": py_round_n(by, 3)}),
            )?;
            return Err(ExecError::Stale(format!(
                "{reason}(墙钟 − 决策时刻 = {by:.3} s)"
            )));
        }
        if self.sent.contains(&req.intent) {
            return Err(ExecError::AlreadySent(req.intent.clone()));
        }
        self.ledger.with_nosync(|| {
            let tx = self.ledger.begin_immediate()?;
            self.ledger
                .insert_order(&req.intent_json(), &self.cfg.mode)?;
            self.sent.insert(req.intent.clone());
            self.ledger
                .update_order(&req.intent, OrderStatus::Submitting, &[])?;
            tx.commit().map_err(JournalError::from)
        })?;
        self.track_market(&req.ticker, req.close_ts);
        Ok(Prepared {
            cid: req.client_order_id(),
            body: req.body(),
            prep_ms: t0.elapsed().as_secs_f64() * 1000.0,
        })
    }

    async fn finish(
        &mut self,
        req: &OrderReq,
        cid: &str,
        r: std::result::Result<Value, CallError>,
        ack_ms: f64,
    ) -> Result<SubmitOutcome> {
        match r {
            Ok(resp) => self.on_ack(req, cid, resp, ack_ms).await,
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

    async fn on_ack(
        &mut self,
        req: &OrderReq,
        cid: &str,
        resp: Value,
        ack_ms: f64,
    ) -> Result<SubmitOutcome> {
        if !resp.is_object() {
            return self.on_unknown(req, cid, "BadResponse: 回执不是 JSON 对象", Some(&resp));
        }
        if let Some(problem) = ack_problem(&resp, req.shares.as_f64()) {
            return self.on_unknown(req, cid, &format!("BadResponse: {problem}"), Some(&resp));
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
        let data = Value::Object(data);
        self.ledger
            .with_nosync(|| self.ledger.event(Some(&req.intent), "ack", &data, None))?;
        let shares = req.shares.as_f64();
        let status = if a.matched >= shares - EPS {
            OrderStatus::Filled
        } else if a.remaining > 0.0 {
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
            self.reconciles.push(Rec {
                due,
                intent: req.intent.clone(),
                oid: oid.to_string(),
                tried: 0,
            });
            if status == OrderStatus::Open {
                self.track(&req.intent, &req.ticker, Some(oid.to_string()), true);
                self.cancel_open(&req.intent, &req.ticker, oid).await?;
            }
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
        if code == 408 || code >= 500 {
            return self.on_unknown(req, cid, &err, None);
        }
        match classify_reject(code, text) {
            RejectKind::Duplicate => {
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
            RejectKind::Uncertain => {
                self.counters.unknown_total += 1;
                self.counters.unknown_streak += 1;
                self.event(
                    Some(&req.intent),
                    "reject_uncertain",
                    json!({"error": err, "client_id": cid, "code": code}),
                )?;
                self.apply_result(&req.intent, OrderStatus::Unknown, None, 0.0, None, 0.0)?;
                self.track_unknown(&req.intent, &req.ticker, None);
                return Ok(SubmitOutcome::Uncertain { code });
            }
            RejectKind::Certain => {}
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
        let mut rep = TickReport {
            dropped: self.drop_inactive_tracking()?,
            ..TickReport::default()
        };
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
            match self.resolve(&intent).await? {
                Step::Done => rep.resolved += 1,
                Step::Pending => {}
                Step::Deferred => break,
            }
        }
        let now = self.clock.mono();
        let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.reconciles)
            .into_iter()
            .partition(|r| r.due <= now);
        self.reconciles = rest;
        let mut due = due.into_iter();
        let mut deferred = false;
        while let Some(rc) = due.next() {
            if deferred {
                rep.deferred += 1;
                self.reconciles.push(rc);
                continue;
            }
            match self.reconcile(&rc).await {
                Ok(Step::Deferred) => {
                    deferred = true;
                    rep.deferred += 1;
                    self.reconciles.push(rc);
                }
                Ok(Step::Done) => rep.reconciled += 1,
                Ok(Step::Pending) => rep.reconcile_failed += 1,
                Err(e) => {
                    self.reconciles.push(rc);
                    self.reconciles.extend(due);
                    return Err(e);
                }
            }
        }
        self.offline_checks().await?;
        let now = self.clock.mono();
        let halt_s = self.cfg.unknown_halt_s;
        let late = |open: bool| {
            self.unknowns
                .values()
                .any(|u| u.open == open && now - u.since > halt_s)
        };
        let (late_unknown, late_open) = (late(false), late(true));
        if late_unknown && self.ledger.latch_halt("unknown_order")? {
            self.event(None, "halt", json!({"code": "unknown_order"}))?;
            rep.unknown_halt = true;
        }
        if late_open && self.ledger.latch_halt("open_order_unresolved")? {
            self.event(None, "halt", json!({"code": "open_order_unresolved"}))?;
            rep.open_halt = true;
        }
        self.latch_if_fill_pending()?;
        Ok(rep)
    }

    async fn offline_checks(&mut self) -> Result<()> {
        if fill_mismatch_meta_unreadable(&self.ledger)?.is_some() {
            return Ok(());
        }
        let want: Vec<String> = fill_mismatches(&self.ledger)?
            .into_iter()
            .filter(|(_, v)| v.get("code").and_then(Value::as_str) == Some(OFFLINE_UNVERIFIED))
            .map(|(k, _)| k)
            .collect();
        self.offline.retain(|k, _| want.contains(k));
        let now = self.clock.mono();
        for i in &want {
            if self.offline.contains_key(i) {
                continue;
            }
            let Some(r) = self.row(i)? else {
                continue;
            };
            let oid = r.order_id.clone().filter(|s| !s.is_empty() && id_ok(s));
            self.event(
                Some(i),
                "offline_resolve_check",
                json!({"client_id": client_order_id(i), "order_id": oid, "status": r.status}),
            )?;
            self.offline.insert(
                i.clone(),
                OfflineChk {
                    ticker: r.market.clone(),
                    cid: client_order_id(i),
                    order_id: oid,
                    due: now,
                    pager: Pager::default(),
                    fills_pager: Pager::default(),
                    noted: false,
                },
            );
        }
        let ids: Vec<String> = self
            .offline
            .iter()
            .filter(|(_, c)| c.due <= now)
            .map(|(k, _)| k.clone())
            .collect();
        for i in ids {
            if let Step::Deferred = self.offline_check(&i).await? {
                break;
            }
        }
        Ok(())
    }

    fn offline_retry(&mut self, intent: &str, kind: &str, data: Value) -> Result<Step> {
        let now = self.clock.mono();
        let first = match self.offline.get_mut(intent) {
            Some(c) => {
                c.due = now + OFFLINE_RECHECK_S;
                !std::mem::replace(&mut c.noted, true)
            }
            None => false,
        };
        if first {
            self.event(Some(intent), kind, data)?;
        }
        Ok(Step::Pending)
    }

    fn offline_done(&mut self, intent: &str, detail: Value) -> Result<()> {
        let tx = self.ledger.begin_immediate_nested()?;
        if fill_mismatch_meta_unreadable(&self.ledger)?.is_none() {
            let mut pend = fill_mismatches(&self.ledger)?;
            let still = pend
                .get(intent)
                .and_then(|v| v.get("code"))
                .and_then(Value::as_str)
                == Some(OFFLINE_UNVERIFIED);
            if still {
                let entry = pend.remove(intent);
                match dump_mismatches(&pend) {
                    Some(v) => self.ledger.set_meta(META_FILL_MISMATCH, &v, false)?,
                    None => self.ledger.del_meta(META_FILL_MISMATCH)?,
                }
                self.event(
                    Some(intent),
                    "offline_resolve_verified",
                    json!({"client_id": client_order_id(intent), "registry": entry, "exchange": detail}),
                )?;
            }
        }
        if let Some(tx) = tx {
            tx.commit().map_err(JournalError::from)?;
        }
        self.offline.remove(intent);
        Ok(())
    }

    async fn offline_check(&mut self, intent: &str) -> Result<Step> {
        let Some(c) = self.offline.get(intent).cloned() else {
            return Ok(Step::Done);
        };
        let Some(row) = self.row(intent)? else {
            self.offline.remove(intent);
            return Ok(Step::Done);
        };
        let pace = self.bg_pace();
        let found: std::result::Result<Option<Value>, CallError> = match c.order_id.as_deref() {
            Some(oid) => match self.api.get_order_w(oid, pace).await {
                Ok(v) => match v.get("order") {
                    Some(o) if o.is_object() => Ok(Some(o.clone())),
                    _ => Err(CallError::BadJson("查单响应不是 {\"order\": {…}}".into())),
                },
                Err(e) => Err(e),
            },
            None => {
                let mut pg = c.pager.clone();
                let r = self.find_by_client_id(&c.ticker, &c.cid, &mut pg).await;
                if let Some(x) = self.offline.get_mut(intent) {
                    x.pager = pg;
                }
                r
            }
        };
        let o = match found {
            Err(CallError::Deferred(_)) | Err(CallError::RateLimited(_)) => {
                return Ok(Step::Deferred)
            }
            Err(e) => {
                return self.offline_retry(
                    intent,
                    "offline_resolve_check_failed",
                    json!({"error": trunc(&e.to_string(), 200), "client_id": c.cid}),
                )
            }
            Ok(Some(o)) => o,
            Ok(None) => {
                let mut pg = c.fills_pager.clone();
                let r = self.fills_clear(&c.ticker, &mut pg).await;
                if let Some(x) = self.offline.get_mut(intent) {
                    x.fills_pager = pg;
                }
                return match r {
                    Err(CallError::Deferred(_)) | Err(CallError::RateLimited(_)) => {
                        Ok(Step::Deferred)
                    }
                    Err(e) => self.offline_retry(
                        intent,
                        "offline_resolve_check_failed",
                        json!({"error": trunc(&e.to_string(), 200), "client_id": c.cid}),
                    ),
                    Ok(Some(foreign)) => self.offline_retry(
                        intent,
                        "offline_resolve_unconfirmed",
                        json!({"client_id": c.cid, "foreign_fill_order_id": foreign,
                               "note": "列单里没有这张单,但该市场有账本以外单号的成交:登记留着,继续查;操作员在交易所核过后 correct-fill / confirm-fill"}),
                    ),
                    Ok(None) => {
                        self.offline_done(
                            intent,
                            json!({"found": false, "fills_checked": true}),
                        )?;
                        Ok(Step::Done)
                    }
                };
            }
        };
        let view =
            match order_view(&o, row_shares(&row)) {
                Ok(v) => v,
                Err(e) => return self.offline_retry(
                    intent,
                    "offline_resolve_check_failed",
                    json!({"error": trunc(&format!("BadResponse: {e}"), 200), "client_id": c.cid}),
                ),
            };
        if view.status == ExOrderStatus::Resting {
            let oid = view.order_id.clone().or(c.order_id.clone());
            if let Some(x) = self.offline.get_mut(intent) {
                x.order_id = oid.clone();
                x.due = self.clock.mono() + OFFLINE_RECHECK_S;
            }
            if let Some(id) = oid {
                self.cancel_open(intent, &c.ticker, &id).await?;
            }
            return Ok(Step::Pending);
        }
        match self.apply_reconcile(intent, &o)? {
            Err(m) => self.offline_retry(
                intent,
                "offline_resolve_check_failed",
                json!({"error": trunc(&m, 200), "client_id": c.cid}),
            ),
            Ok(()) => {
                self.offline_done(intent, json!({"found": true, "order": o}))?;
                Ok(Step::Done)
            }
        }
    }

    fn drop_inactive_tracking(&mut self) -> Result<usize> {
        let intents: Vec<String> = self.unknowns.keys().cloned().collect();
        let mut n = 0;
        for intent in intents {
            let row = self.row(&intent)?;
            if row.as_ref().is_some_and(OrderRow::is_active) {
                continue;
            }
            self.unknowns.remove(&intent);
            self.event(
                Some(&intent),
                "tracking_dropped",
                json!({"status": row.map(|r| r.status)}),
            )?;
            n += 1;
        }
        Ok(n)
    }

    async fn reconcile(&mut self, rc: &Rec) -> Result<Step> {
        let pace = self.bg_pace();
        match self.api.get_order_w(&rc.oid, pace).await {
            Err(CallError::Deferred(_)) | Err(CallError::RateLimited(_)) => Ok(Step::Deferred),
            Err(e) => self.reconcile_err(rc, &e.to_string()).await,
            Ok(v) => {
                let o = match v.get("order") {
                    Some(o) if o.is_object() => o.clone(),
                    _ => {
                        return self
                            .reconcile_err(rc, "BadResponse: 查单响应不是 {\"order\": {…}}")
                            .await;
                    }
                };
                match self.apply_reconcile(&rc.intent, &o)? {
                    Ok(()) => Ok(Step::Done),
                    Err(m) => self.reconcile_err(rc, &format!("BadResponse: {m}")).await,
                }
            }
        }
    }

    async fn reconcile_err(&mut self, rc: &Rec, error: &str) -> Result<Step> {
        let attempt = rc.tried + 1;
        self.event(
            Some(&rc.intent),
            "reconcile_failed",
            json!({"error": trunc(error, 200), "attempt": attempt}),
        )?;
        match self.cfg.reconcile_retry_s.get(rc.tried).copied() {
            Some(gap) if gap.is_finite() && gap >= 0.0 => {
                self.reconciles.push(Rec {
                    due: self.clock.mono() + gap,
                    intent: rc.intent.clone(),
                    oid: rc.oid.clone(),
                    tried: attempt,
                });
            }
            _ => {
                self.event(
                    Some(&rc.intent),
                    "reconcile_gave_up",
                    json!({"order_id": rc.oid, "attempts": attempt}),
                )?;
                self.fee_from_fills(&rc.intent, &rc.oid).await?;
            }
        }
        Ok(Step::Pending)
    }

    async fn fee_from_fills(&mut self, intent: &str, oid: &str) -> Result<()> {
        let Some(row) = self.row(intent)? else { return Ok(()) };
        let m = row.matched_f64().unwrap_or(f64::NAN);
        if m.is_nan() || m <= 0.0 {
            return Ok(());
        }
        let ticker = row.market.clone();
        let max = self.cfg.list_max_pages.max(1);
        let (mut cnt, mut fee, mut n) = (0.0f64, 0.0f64, 0usize);
        let mut cursor: Option<String> = None;
        let mut err: Option<String> = None;
        for page in 0.. {
            if page >= max {
                err = Some(format!("逐笔成交翻了 {max} 页仍未翻完"));
                break;
            }
            match self.api.list_fills(&ticker, cursor.as_deref()).await {
                Err(e) => {
                    err = Some(e.to_string());
                    break;
                }
                Ok((items, next)) => {
                    for f in items.iter().filter(|f| match f.get("order_id") {
                        Some(Value::String(x)) => x == oid,
                        Some(Value::Number(x)) => x.to_string() == oid,
                        _ => false,
                    }) {
                        let c = num_strict(f, "count_fp").or_else(|_| num_strict(f, "count"));
                        let fc = num_strict(f, "fee_cost");
                        match (c, fc) {
                            (Ok(c), Ok(fc)) if c >= 0.0 && fc >= 0.0 => {
                                cnt += c;
                                fee += fc;
                                n += 1;
                            }
                            (c, fc) => {
                                err = Some(format!("逐笔成交缺张数或实收费:{:?} / {:?}", c.err(), fc.err()));
                            }
                        }
                    }
                    if err.is_some() {
                        break;
                    }
                    match next {
                        Some(c) => cursor = Some(c),
                        None => break,
                    }
                }
            }
        }
        if let Some(e) = err {
            return self.event(
                Some(intent),
                "fee_fills_failed",
                json!({"order_id": oid, "error": trunc(&e, 200), "fee_kept": row.fee, "fee_source": "ack_average"}),
            );
        }
        if (cnt - m).abs() > 1e-6 {
            return self.event(
                Some(intent),
                "fee_fills_mismatch",
                json!({"order_id": oid, "fills": n, "fills_count": cnt, "ledger_matched": m, "fee_kept": row.fee}),
            );
        }
        let text = format!("{:.6}", py_round_n(fee, 6));
        let v: f64 = text.parse().unwrap_or(f64::NAN);
        match self.ledger.correct_fee(intent, &text, v) {
            Ok(_) => self.event(
                Some(intent),
                "fee_from_fills",
                json!({"order_id": oid, "fills": n, "fee": text, "prev_fee": row.fee}),
            ),
            Err(JournalError::BadInput(e)) => self.event(
                Some(intent),
                "fee_fills_failed",
                json!({"order_id": oid, "error": trunc(&e, 200), "fee_kept": row.fee, "fee_source": "ack_average"}),
            ),
            Err(e) => Err(e.into()),
        }
    }

    fn apply_reconcile(
        &mut self,
        intent: &str,
        o: &Value,
    ) -> Result<std::result::Result<(), String>> {
        let Some(row) = self.row(intent)? else {
            return Ok(Err(format!("账本里没有意图号 {intent}")));
        };
        let view = match order_view(o, row_shares(&row)) {
            Ok(v) => v,
            Err(e) => return Ok(Err(e)),
        };
        let m = match row.matched_f64() {
            Ok(m) => m,
            Err(e) => return Ok(Err(format!("账本 matched 解析不了: {e}"))),
        };
        let differs = (view.fill - m).abs() > 1e-6;
        let mismatch = differs && !row.is_active();
        if differs && !mismatch {
            self.event(
                Some(intent),
                "reconcile_mismatch_inflight",
                json!({"ledger": row.matched, "exchange": o.get("fill_count_fp").cloned().unwrap_or(Value::Null),
                       "status": row.status}),
            )?;
        }
        if mismatch {
            self.counters.reconcile_mismatch += 1;
            self.event(
                Some(intent),
                "reconcile_mismatch",
                json!({"ledger": row.matched, "exchange": o.get("fill_count_fp").cloned().unwrap_or(Value::Null)}),
            )?;
            let code = if view.fill > m {
                "reconcile_fill_above_ledger"
            } else {
                "reconcile_fill_below_ledger"
            };
            let exch = o.get("fill_count_fp").cloned().unwrap_or(Value::Null);
            let entry = json!({"ledger": row.matched, "exchange": exch, "ledger_fill": m, "exchange_fill": view.fill,
                               "code": code, "at": self.ledger.now()});
            let tx = self.ledger.begin_immediate_nested()?;
            if fill_mismatch_meta_unreadable(&self.ledger)?.is_none() {
                let mut pend = fill_mismatches(&self.ledger)?;
                pend.insert(intent.to_string(), entry);
                if let Some(v) = dump_mismatches(&pend) {
                    self.ledger.set_meta(META_FILL_MISMATCH, &v, false)?;
                }
            }
            let prev = self.ledger.halt()?.filter(|h| !h.is_empty());
            if self.ledger.latch_halt(code)? {
                self.event(
                    Some(intent),
                    "halt",
                    json!({"code": code, "ledger": row.matched, "exchange": exch,
                           "exchange_fill": view.fill, "ledger_fill": m}),
                )?;
            } else {
                self.event(
                    Some(intent),
                    "fill_mismatch_pending",
                    json!({"code": code, "ledger": row.matched, "exchange": exch,
                           "exchange_fill": view.fill, "ledger_fill": m, "halt": prev}),
                )?;
            }
            if let Some(tx) = tx {
                tx.commit().map_err(JournalError::from)?;
            }
        }
        let g = |k: &str| o.get(k).cloned().unwrap_or(Value::Null);
        self.event(
            Some(intent),
            "reconcile",
            json!({"status": g("status"), "fill": g("fill_count_fp"), "fees": g("taker_fees_dollars"),
                   "cost": g("taker_fill_cost_dollars")}),
        )?;
        if differs || view.fill + 1e-9 < m {
            return Ok(Ok(()));
        }
        if let (Some(f), Some(text)) = (view.taker_fees, o.get("taker_fees_dollars")) {
            match self.ledger.correct_fee(intent, &py_str(text), f) {
                Ok(_) => {}
                Err(JournalError::BadInput(e)) => return Ok(Err(format!("BadInput: {e}"))),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(Ok(()))
    }

    async fn cancel_open(&mut self, intent: &str, ticker: &str, oid: &str) -> Result<()> {
        match self.api.cancel(oid, ticker).await {
            Ok(_) => self.event(Some(intent), "cancel_open", json!({"order_id": oid})),
            Err(e) => {
                let first = match self.unknowns.get_mut(intent) {
                    Some(u) => !std::mem::replace(&mut u.cancel_failed_once, true),
                    None => true,
                };
                if first {
                    self.event(
                        Some(intent),
                        "cancel_open_failed",
                        json!({"order_id": oid, "error": trunc(&e.to_string(), 200)}),
                    )?;
                }
                Ok(())
            }
        }
    }

    fn lookup_failed(&mut self, intent: &str, cid: &str, e: &str) -> Result<()> {
        let first = match self.unknowns.get_mut(intent) {
            Some(u) => !std::mem::replace(&mut u.failed_once, true),
            None => false,
        };
        if first {
            self.event(
                Some(intent),
                "unknown_lookup_failed",
                json!({"error": trunc(e, 200), "client_id": cid}),
            )?;
        }
        Ok(())
    }

    async fn resolve(&mut self, intent: &str) -> Result<Step> {
        let Some(u) = self.unknowns.get(intent).cloned() else {
            return Ok(Step::Pending);
        };
        let now = self.clock.mono();
        if let Some(e) = self.unknowns.get_mut(intent) {
            e.last_check = Some(now);
        }
        let found: std::result::Result<Option<Value>, CallError> = match u.order_id.as_deref() {
            Some(oid) => match self.api.get_order_w(oid, TRACK).await {
                Ok(v) => match v.get("order") {
                    Some(o) if o.is_object() => Ok(Some(o.clone())),
                    _ => Err(CallError::BadJson("查单响应不是 {\"order\": {…}}".into())),
                },
                Err(e) => Err(e),
            },
            None => {
                let mut pg = u.orders_pager.clone();
                let r = self.find_by_client_id(&u.ticker, &u.cid, &mut pg).await;
                if let Some(x) = self.unknowns.get_mut(intent) {
                    x.orders_pager = pg;
                }
                r
            }
        };
        match found {
            Err(CallError::Deferred(_)) => {
                if let Some(e) = self.unknowns.get_mut(intent) {
                    e.last_check = u.last_check;
                }
                Ok(Step::Deferred)
            }
            Err(e) => {
                if matches!(e, CallError::Http { code: 404, .. }) {
                    if let Some(r) = self.row(intent)? {
                        if r.status_enum() == Some(OrderStatus::Open) {
                            self.ledger
                                .update_order(intent, OrderStatus::Unknown, &[])?;
                            if let Some(x) = self.unknowns.get_mut(intent) {
                                x.open = false;
                            }
                        }
                    }
                }
                self.lookup_failed(intent, &u.cid, &e.to_string())?;
                Ok(Step::Pending)
            }
            Ok(Some(o)) => self.resolve_with_order(intent, &u, &o).await,
            Ok(None) => self.on_absent(intent, &u).await,
        }
    }

    async fn on_absent(&mut self, intent: &str, u: &Unknown) -> Result<Step> {
        let checks = u.absent_checks + 1;
        if let Some(x) = self.unknowns.get_mut(intent) {
            x.absent_checks = checks;
        }
        let waited = self.clock.mono() - u.since;
        if !(self.cfg.unknown_auto_absent
            && checks >= self.cfg.unknown_absent_min_checks
            && waited >= self.cfg.unknown_absent_confirm_s)
        {
            return Ok(Step::Pending);
        }
        let mut pg = u.fills_pager.clone();
        let r = self.fills_clear(&u.ticker, &mut pg).await;
        if let Some(x) = self.unknowns.get_mut(intent) {
            x.fills_pager = pg;
        }
        match r {
            Err(CallError::Deferred(_)) => Ok(Step::Deferred),
            Err(e) => {
                self.lookup_failed(intent, &u.cid, &e.to_string())?;
                Ok(Step::Pending)
            }
            Ok(Some(foreign)) => {
                let first = match self.unknowns.get_mut(intent) {
                    Some(x) => !std::mem::replace(&mut x.absent_unconfirmed_once, true),
                    None => false,
                };
                if first {
                    self.event(
                        Some(intent),
                        "unknown_absent_unconfirmed",
                        json!({"client_id": u.cid, "foreign_fill_order_id": foreign}),
                    )?;
                }
                Ok(Step::Pending)
            }
            Ok(None) => {
                self.event(
                    Some(intent),
                    "unknown_not_found",
                    json!({"client_id": u.cid, "checks": checks, "waited_s": py_round_n(waited, 3),
                           "fills_checked": true}),
                )?;
                self.ledger
                    .update_order(intent, OrderStatus::Cancelled, &[])?;
                self.unknowns.remove(intent);
                Ok(Step::Done)
            }
        }
    }

    async fn fills_clear(
        &self,
        ticker: &str,
        pg: &mut Pager,
    ) -> std::result::Result<Option<String>, CallError> {
        let known: HashSet<String> = self
            .ledger
            .rows_where("market=?", [ticker])
            .map_err(|e| CallError::NotSent(e.to_string()))?
            .into_iter()
            .filter_map(|r| r.order_id)
            .collect();
        self.page_through(ticker, "/portfolio/fills", "fills", pg, |f| {
            match f.get("order_id").and_then(Value::as_str) {
                Some(o) if known.contains(o) => None,
                Some(o) => Some(o.to_string()),
                None => Some(String::new()),
            }
        })
        .await
    }

    async fn find_by_client_id(
        &self,
        ticker: &str,
        cid: &str,
        pg: &mut Pager,
    ) -> std::result::Result<Option<Value>, CallError> {
        self.page_through(ticker, "/portfolio/orders", "orders", pg, |o| {
            (o.get("client_order_id").and_then(Value::as_str) == Some(cid)).then(|| o.clone())
        })
        .await
    }

    async fn page_through<T>(
        &self,
        ticker: &str,
        path: &str,
        key: &str,
        pg: &mut Pager,
        mut pick: impl FnMut(&Value) -> Option<T>,
    ) -> std::result::Result<Option<T>, CallError> {
        let max = self.cfg.list_max_pages.max(1);
        loop {
            if pg.pages >= max {
                *pg = Pager::default();
                return Err(CallError::BadJson(format!("列表翻了 {max} 页仍未翻完")));
            }
            let (items, next) = match self
                .api
                .list_w(path, key, ticker, pg.cursor.as_deref(), TRACK)
                .await
            {
                Ok(x) => x,
                Err(e @ CallError::Deferred(_)) => return Err(e),
                Err(e) => {
                    *pg = Pager::default();
                    return Err(e);
                }
            };
            pg.pages += 1;
            if let Some(x) = items.iter().find_map(&mut pick) {
                *pg = Pager::default();
                return Ok(Some(x));
            }
            match next {
                Some(c) => pg.cursor = Some(c),
                None => {
                    *pg = Pager::default();
                    return Ok(None);
                }
            }
        }
    }

    async fn resolve_with_order(&mut self, intent: &str, u: &Unknown, o: &Value) -> Result<Step> {
        let Some(row) = self.row(intent)? else {
            self.unknowns.remove(intent);
            return Ok(Step::Done);
        };
        let shares = row_shares(&row);
        let view = match order_view(o, shares) {
            Ok(v) => v,
            Err(e) => {
                self.lookup_failed(intent, &u.cid, &format!("BadResponse: {e}"))?;
                return Ok(Step::Pending);
            }
        };
        let m0 = row.matched_f64().unwrap_or(0.0);
        let side = row.outcome.as_deref().and_then(side_of).unwrap_or(Side::Up);
        let action = if row.action.as_deref() == Some("sell") {
            Action::Sell
        } else {
            Action::Buy
        };
        let px = view
            .cost
            .and_then(|c| yes_avg_from_cost(book_side(side, action), c, view.fill))
            .map(|y| side_price(side, y));
        let fee = py_round_n(view.taker_fees.unwrap_or(0.0), 4);
        let oid = view.order_id.clone().or_else(|| u.order_id.clone());
        let below = view.fill + 1e-9 < m0;
        if below {
            self.counters.reconcile_mismatch += 1;
            self.event(
                Some(intent),
                "resolve_fill_below_ledger",
                json!({"ledger": row.matched, "exchange": o.get("fill_count_fp").cloned().unwrap_or(Value::Null)}),
            )?;
        }
        let kind = if u.open {
            "open_resolved"
        } else {
            "unknown_resolved"
        };
        if view.status == ExOrderStatus::Resting {
            if row.status_enum() != Some(OrderStatus::Open) || (view.fill - m0).abs() > 1e-9 {
                self.event(Some(intent), kind, json!({"client_id": u.cid, "order": o}))?;
                if below {
                    self.ledger.update_order(intent, OrderStatus::Open, &[])?;
                } else {
                    self.apply_result(intent, OrderStatus::Open, oid.clone(), view.fill, px, fee)?;
                }
            }
            if let Some(x) = self.unknowns.get_mut(intent) {
                x.open = true;
                x.order_id = oid.clone();
            }
            if let Some(id) = oid {
                let ticker = u.ticker.clone();
                self.cancel_open(intent, &ticker, &id).await?;
            }
            return Ok(Step::Pending);
        }
        let status = if view.fill.max(m0) >= shares - EPS {
            OrderStatus::Filled
        } else {
            OrderStatus::Cancelled
        };
        self.event(Some(intent), kind, json!({"client_id": u.cid, "order": o}))?;
        if below {
            self.ledger.update_order(intent, status, &[])?;
        } else {
            self.apply_result(intent, status, oid.clone(), view.fill, px, fee)?;
        }
        self.unknowns.remove(intent);
        if let Err(m) = self.apply_reconcile(intent, o)? {
            self.event(
                Some(intent),
                "reconcile_failed",
                json!({"error": trunc(&m, 200)}),
            )?;
        }
        if let Some(id) = oid.filter(|s| !s.is_empty()) {
            self.reconciles.push(Rec {
                due: self.clock.mono() + self.cfg.post_resolve_reconcile_s,
                intent: intent.to_string(),
                oid: id,
                tried: 0,
            });
        }
        Ok(Step::Done)
    }

    pub fn operator_resolve(
        &mut self,
        intent: &str,
        res: ManualResolution,
        operator: &str,
        note: &str,
    ) -> Result<OrderStatus> {
        let st = operator_resolve_on(&self.ledger, intent, res, operator, note, None)?;
        self.unknowns.remove(intent);
        Ok(st)
    }

    pub async fn recover(&mut self) -> Result<RecoverReport> {
        let mut rep = RecoverReport::default();
        let all_rows = self.ledger.rows()?;
        for r in &all_rows {
            self.sent.insert(r.intent.clone());
        }
        self.counters.err_streak = self.stored_err_streak()?;
        let mut checked: HashSet<String> = HashSet::new();
        for ev in self.ledger.events()? {
            if ev.kind == "reconcile" || OPERATOR_FILL_EVENTS.contains(&ev.kind.as_str()) {
                if let Some(i) = ev.intent {
                    checked.insert(i);
                }
            }
        }
        let now_mono = self.clock.mono();
        for r in &all_rows {
            let terminal = matches!(
                r.status_enum(),
                Some(OrderStatus::Filled | OrderStatus::Cancelled)
            );
            let oid = r.order_id.clone().filter(|s| !s.is_empty() && id_ok(s));
            if !terminal || checked.contains(&r.intent) || r.mode.as_deref() != Some(&self.cfg.mode)
            {
                continue;
            }
            if let Some(oid) = oid {
                self.event(
                    Some(&r.intent),
                    "recover_reconcile",
                    json!({"order_id": oid, "status": r.status}),
                )?;
                self.reconciles.push(Rec {
                    due: now_mono,
                    intent: r.intent.clone(),
                    oid,
                    tried: 0,
                });
            }
        }
        let v = self.ledger.restore_view()?;
        let mut has_leg: HashSet<String> = HashSet::new();
        for r in &v.unsettled {
            if r.is_active() || r.matched_f64().unwrap_or(1.0) > 0.0 {
                has_leg.insert(r.market.clone());
            }
            if let Some(c) = r
                .decision_json()
                .ok()
                .and_then(|d| d.get("close_ts").and_then(Value::as_f64))
            {
                self.track_market(&r.market, c);
            }
        }
        let wall = self.clock.wall();
        let mono = self.clock.mono();
        for (m, c) in self.markets.clone() {
            if !has_leg.contains(&m) && c <= wall {
                self.settled_zero.insert(m, mono);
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
                    self.track_recovered(&r.intent, &r.market, None, false, r.created);
                    rep.unknown += 1;
                }
                Some(OrderStatus::Unknown) => {
                    self.event(
                        Some(&r.intent),
                        "recover_unknown",
                        json!({"status": r.status, "client_id": cid}),
                    )?;
                    self.track_recovered(
                        &r.intent,
                        &r.market,
                        r.order_id.clone(),
                        false,
                        r.created,
                    );
                    rep.unknown += 1;
                }
                Some(OrderStatus::Open) => {
                    let oid = r.order_id.clone().filter(|s| !s.is_empty());
                    self.track_recovered(
                        &r.intent,
                        &r.market,
                        oid.clone(),
                        oid.is_some(),
                        r.created,
                    );
                    if let Some(oid) = oid {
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
                    rep.open += 1;
                }
                _ => {}
            }
        }
        self.recovered = true;
        Ok(rep)
    }

    pub async fn poll_settlements(&mut self) -> Result<Vec<Settled>> {
        let now = self.clock.wall();
        let checks = settle_checks(&self.ledger)?;
        let mut verify: HashSet<String> = HashSet::new();
        let mut verify_since: HashMap<String, f64> = HashMap::new();
        for (m, c) in &checks {
            if let SettleCheck::Verify { since, .. } = c {
                verify.insert(m.clone());
                verify_since.insert(m.clone(), *since);
                self.settled_local.remove(m);
                self.settled_zero.remove(m);
                if !self.markets.contains_key(m) {
                    if let Some(c) = self.ledger.settlement(m)?.and_then(|s| s.close_ts) {
                        self.track_market(m, c);
                    }
                }
            }
        }
        let mut due: Vec<(String, f64)> = self
            .markets
            .iter()
            .filter(|(m, c)| {
                !self.settled_local.contains(*m)
                    && !self.settled_zero.contains_key(*m)
                    && now >= **c + self.cfg.settle_delay_s
            })
            .map(|(m, c)| (m.clone(), *c))
            .collect();
        let last = |m: &str| {
            self.settle_polled
                .get(m)
                .copied()
                .unwrap_or(f64::NEG_INFINITY)
        };
        due.sort_by(|a, b| last(&a.0).total_cmp(&last(&b.0)).then(b.1.total_cmp(&a.1)));
        let mono = self.clock.mono();
        let mut recheck: Vec<(f64, String)> = self
            .settled_zero
            .iter()
            .filter(|(_, t)| mono - **t >= ZERO_RECHECK_S)
            .map(|(m, t)| (*t, m.clone()))
            .collect();
        recheck.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let recheck: Vec<String> = recheck
            .into_iter()
            .take(ZERO_RECHECK_MAX)
            .map(|(_, m)| m)
            .collect();
        for m in recheck {
            let rows = self.ledger.rows_where("market=?", [&m])?;
            let mut filled = false;
            for r in &rows {
                if r.matched_f64()? > 0.0 {
                    filled = true;
                }
            }
            if filled {
                self.settled_zero.remove(&m);
                self.event(
                    None,
                    "settle_recheck",
                    json!({"market": m, "why": "账本里出现了成交 > 0 的单"}),
                )?;
            } else {
                self.settled_zero.insert(m, mono);
            }
        }
        let mut picked = Vec::new();
        for (m, close_ts) in due {
            if picked.len() >= self.cfg.settle_max_per_poll {
                break;
            }
            if self.ledger.settlement(&m)?.is_some() && !verify.contains(&m) {
                self.settled_local.insert(m);
                continue;
            }
            picked.push((m, close_ts));
        }
        let mut out = Vec::new();
        for (m, close_ts) in picked {
            let pace = self.bg_pace();
            let r = self.api.market_w(&m, pace).await;
            if !matches!(r, Err(CallError::Deferred(_))) {
                self.settle_polled.insert(m.clone(), self.clock.mono());
            }
            let r = match r {
                Ok(r) => r,
                Err(CallError::RateLimited(_)) => {
                    self.counters.settle_429 += 1;
                    break;
                }
                Err(CallError::Deferred(_)) => break,
                Err(err) => {
                    self.counters.settle_errors += 1;
                    if let Some(since) = verify_since.get(&m).copied() {
                        self.note_verify_tried(
                            &m,
                            since,
                            json!({"error": trunc(&err.to_string(), 200)}),
                        )?;
                    }
                    continue;
                }
            };
            let result = r.get("result").and_then(Value::as_str).unwrap_or("");
            let ev = r.get("expiration_value").cloned().unwrap_or(Value::Null);
            if result.trim().is_empty() {
                if let Some(since) = verify_since.get(&m).copied() {
                    self.note_verify_tried(&m, since, json!({"result": result}))?;
                }
            }
            if result == "yes" || result == "no" {
                if let Some(s) = self.settle_market(&m, close_ts, result, &ev)? {
                    out.push(s);
                }
            } else if !result.trim().is_empty() && verify.contains(&m) {
                let ex = result.trim().to_ascii_lowercase();
                let tx = self.ledger.begin_immediate()?;
                if let Some(have) = self.ledger.settlement(&m)? {
                    self.check_existing_settlement(&m, &ex, &ev, &have)?;
                }
                tx.commit().map_err(JournalError::from)?;
                self.settled_local.insert(m.clone());
            }
        }
        Ok(out)
    }

    fn note_verify_tried(&mut self, market: &str, since: f64, detail: Value) -> Result<()> {
        let key = (market.to_string(), since.to_bits());
        if self.verify_tried.contains(&key) {
            return Ok(());
        }
        if !settle_verify_tried(&self.ledger, market)? {
            let mut d = json!({"market": market, "since": since,
                               "note": "kplive 向交易所核了人工结算的结果,交易所还没给出结论;之后照样接着核"});
            if let (Some(o), Some(x)) = (d.as_object_mut(), detail.as_object()) {
                for (k, v) in x {
                    o.insert(k.clone(), v.clone());
                }
            }
            self.event(None, "settle_verify_tried", d)?;
        }
        self.verify_tried.insert(key);
        Ok(())
    }

    fn check_existing_settlement(
        &self,
        market: &str,
        result: &str,
        ev: &Value,
        have: &kalshi_journal::SettlementRow,
    ) -> Result<()> {
        let theirs = have.result.clone().unwrap_or_default();
        let unverified = matches!(
            settle_checks(&self.ledger)?.get(market),
            Some(SettleCheck::Verify { .. })
        );
        if theirs == result && unverified {
            self.event(
                None,
                "settle_verified",
                json!({"market": market, "result": result, "ledger_source": have.source,
                       "via": "exchange", "expiration_value": ev}),
            )?;
        }
        if theirs != result {
            let prev = self.ledger.halt()?.filter(|h| !h.is_empty());
            if prev.as_deref() != Some("settle_conflict") {
                self.ledger.set_halt("settle_conflict")?;
                self.event(
                    None,
                    "halt",
                    json!({"code": "settle_conflict", "market": market, "previous_halt": prev}),
                )?;
            }
            self.event(
                None,
                "settle_conflict",
                json!({"market": market, "ledger_result": theirs, "ledger_source": have.source,
                       "exchange_result": result, "expiration_value": ev,
                       "found_by": if unverified { "verify" } else { "race" }}),
            )?;
        }
        Ok(())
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
        let tx = self.ledger.begin_immediate()?;
        if let Some(have) = self.ledger.settlement(market)? {
            self.check_existing_settlement(market, result, ev, &have)?;
            tx.commit().map_err(JournalError::from)?;
            self.settled_local.insert(market.to_string());
            return Ok(None);
        }
        if legs == 0 {
            drop(tx);
            self.settled_zero
                .insert(market.to_string(), self.clock.mono());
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
        tx.commit().map_err(JournalError::from)?;
        self.settled_local.insert(market.to_string());
        Ok(Some(Settled {
            market: market.to_string(),
            result: result.to_string(),
            pnl: Some(pnl),
        }))
    }

    pub async fn balance(&mut self) -> std::result::Result<Balance, CallError> {
        let pace = self.bg_pace();
        let r = self.api.balance_w(self.cfg.shard_index, pace).await;
        if matches!(&r, Err(e) if !matches!(e, CallError::Deferred(_))) {
            self.counters.balance_errors += 1;
        }
        r
    }

    pub async fn positions(
        &mut self,
    ) -> std::result::Result<std::collections::HashMap<String, f64>, CallError> {
        let pace = self.bg_pace();
        self.api.positions_w(pace).await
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

pub fn exchange_cash_flow(ledger: &Ledger) -> Result<CashFlow> {
    let mut cf = CashFlow::default();
    let results: HashMap<String, String> = ledger
        .settled()?
        .into_iter()
        .filter_map(|s| s.result.map(|r| (s.market, r)))
        .collect();
    let mut held: HashMap<(String, String), f64> = HashMap::new();
    for t in trade_cash(ledger)? {
        cf.trades += t.trade;
        match t.source {
            TradeSource::Exchange => {}
            TradeSource::Estimated => cf.estimated.push(t.intent.clone()),
            TradeSource::Operator => cf.operator.push(t.intent.clone()),
        }
        if let Some(o) = t.outcome {
            *held.entry((t.market, o)).or_insert(0.0) += if t.buy { t.fill } else { -t.fill };
        }
    }
    for ((market, outcome), n) in held {
        let win = match results.get(&market).map(String::as_str) {
            Some("yes") => "Up",
            Some("no") => "Down",
            _ => continue,
        };
        if outcome == win {
            cf.payouts += 0.0f64.max(py_round_n(n, 6));
        }
    }
    cf.total = cf.trades + cf.payouts;
    Ok(cf)
}

pub fn payouts_by_market(ledger: &Ledger) -> Result<BTreeMap<String, f64>> {
    let results: HashMap<String, String> = ledger
        .settled()?
        .into_iter()
        .filter_map(|s| s.result.map(|r| (s.market, r)))
        .collect();
    let mut held: HashMap<(String, String), f64> = HashMap::new();
    for t in trade_cash(ledger)? {
        if let Some(o) = t.outcome {
            *held.entry((t.market, o)).or_insert(0.0) += if t.buy { t.fill } else { -t.fill };
        }
    }
    let mut out = BTreeMap::new();
    for ((market, outcome), n) in held {
        let win = match results.get(&market).map(String::as_str) {
            Some("yes") => "Up",
            Some("no") => "Down",
            _ => continue,
        };
        let p = 0.0f64.max(py_round_n(n, 6));
        if outcome == win && p > 0.0 {
            *out.entry(market).or_insert(0.0) += p;
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TradeSource {
    Exchange,
    Estimated,
    Operator,
}

struct TradeCash {
    intent: String,
    market: String,
    outcome: Option<String>,
    buy: bool,
    fill: f64,
    trade: f64,
    source: TradeSource,
}

fn trade_cash(ledger: &Ledger) -> Result<Vec<TradeCash>> {
    let mut last_rec: HashMap<String, Value> = HashMap::new();
    let mut rec_seq: HashMap<String, i64> = HashMap::new();
    let mut op_seq: HashMap<String, i64> = HashMap::new();
    for ev in ledger.events()? {
        let Some(i) = ev.intent.clone() else {
            continue;
        };
        if ev.kind == "reconcile" {
            let e = rec_seq.entry(i.clone()).or_insert(ev.seq);
            *e = (*e).max(ev.seq);
            if let Ok(d) = kalshi_journal::py_json_loads(&ev.data) {
                let f_new = num_strict(&d, "fill").unwrap_or(f64::NEG_INFINITY);
                let keep_old = last_rec.get(&i).is_some_and(|old| {
                    num_strict(old, "fill").unwrap_or(f64::NEG_INFINITY) > f_new
                });
                if !keep_old {
                    last_rec.insert(i, d);
                }
            }
        } else if OPERATOR_FILL_EVENTS.contains(&ev.kind.as_str()) {
            let e = op_seq.entry(i).or_insert(ev.seq);
            *e = (*e).max(ev.seq);
        }
    }
    let num = |d: &Value, k: &str| num_strict(d, k).ok();
    let mut out = Vec::new();
    for r in ledger.rows()? {
        let buy = r.action.as_deref() != Some("sell");
        let operator_last = op_seq
            .get(&r.intent)
            .is_some_and(|o| rec_seq.get(&r.intent).is_none_or(|x| o > x));
        let rec = if operator_last {
            None
        } else {
            last_rec.get(&r.intent)
        };
        let ex = rec.and_then(|d| Some((num(d, "fill")?, num(d, "cost")?, num(d, "fees")?)));
        let (fill, trade, source) = match ex {
            Some((fill, cost, fees)) => (
                fill,
                if buy {
                    -(cost + fees)
                } else {
                    fill - cost - fees
                },
                TradeSource::Exchange,
            ),
            None => {
                let m = r.matched_f64()?;
                if m <= 0.0 && !operator_last {
                    continue;
                }
                let p = r
                    .avg_price
                    .as_deref()
                    .and_then(|s| s.trim().parse::<f64>().ok())
                    .unwrap_or(0.0);
                let f = r
                    .fee
                    .as_deref()
                    .and_then(|s| s.trim().parse::<f64>().ok())
                    .unwrap_or(0.0);
                let src = if operator_last {
                    TradeSource::Operator
                } else {
                    TradeSource::Estimated
                };
                if m <= 0.0 {
                    (0.0, 0.0, src)
                } else {
                    (m, if buy { -(m * p + f) } else { m * p - f }, src)
                }
            }
        };
        out.push(TradeCash {
            intent: r.intent,
            market: r.market,
            outcome: r.outcome,
            buy,
            fill,
            trade,
            source,
        });
    }
    Ok(out)
}

pub const OPERATOR_FILL_EVENTS: [&str; 3] = [
    "operator_resolve",
    "operator_correct_fill",
    "operator_confirm_fill",
];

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

fn ack_problem(resp: &Value, shares: f64) -> Option<String> {
    let oid_ok = matches!(resp.get("order_id"), Some(Value::String(s)) if !s.is_empty())
        || matches!(resp.get("order_id"), Some(Value::Number(_)));
    if !oid_ok {
        return Some("回执缺 order_id".into());
    }
    let fill = match num_strict(resp, "fill_count") {
        Ok(f) => f,
        Err(e) => return Some(e),
    };
    if let Err(e) = num_strict(resp, "remaining_count") {
        return Some(e);
    }
    if fill < 0.0 || fill > shares + EPS {
        return Some(format!("成交 {fill} 不在 [0, 下单张数 {shares}] 内"));
    }
    if fill > 0.0 {
        for k in ["average_fill_price", "average_fee_paid"] {
            if let Err(e) = num_strict(resp, k) {
                return Some(e);
            }
        }
    }
    None
}

fn row_shares(row: &OrderRow) -> f64 {
    py_float_or0(Some(&Value::String(row.quantity.clone()))).unwrap_or(0.0)
}

fn apply_result_on(
    ledger: &Ledger,
    intent: &str,
    status: OrderStatus,
    order_id: Option<String>,
    matched: f64,
    price: Option<f64>,
    fee: f64,
) -> Result<()> {
    let charge = py_round_n(matched * price.unwrap_or(0.0) + fee, 6);
    ledger.update_order(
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

pub const MAX_FEE_PER_SHARE: f64 = 0.0175;
pub const FEE_SLACK: f64 = 0.01;

pub const OPERATOR_QTY_TOL: f64 = 1e-6;

pub const OFFLINE_EDIT_HALT: &str = "operator_offline_edit";

pub fn latch_offline_edit(ledger: &Ledger, command: &str, lock: &str) -> Result<bool> {
    if ledger.halt()?.filter(|h| !h.is_empty()).is_some() {
        return Ok(false);
    }
    ledger.set_halt(OFFLINE_EDIT_HALT)?;
    ledger.event(
        None,
        "halt",
        &json!({"code": OFFLINE_EDIT_HALT, "command": command, "ledger_lock": lock,
                "note": "kplive 没在跑时用 kplive-op 改了账本;下次 kplive 起来不下单,先查事件、clear-halt"}),
        None,
    )?;
    Ok(true)
}

fn operator_gate(
    ledger: &Ledger,
    offline: Option<&str>,
    what: &str,
    command: &str,
) -> Result<(Option<String>, Value)> {
    let halt = ledger.halt()?.filter(|h| !h.is_empty());
    if halt.is_none() && offline.is_none() {
        return Err(ExecError::Operator(format!(
            "账本没有停机闩锁、kplive 又在跑:{what}只在停机状态下、或 kplive 没在跑(kplive-op 拿得到账本锁)时可用"
        )));
    }
    let mut off = offline.map_or(
        Value::Null,
        |p| json!({"kplive_running": false, "ledger_lock": p}),
    );
    if let Some(p) = offline {
        if latch_offline_edit(ledger, command, p)? {
            off["latched_halt"] = json!(OFFLINE_EDIT_HALT);
        }
    }
    Ok((halt, off))
}

fn offline_verify_tried(ledger: &Ledger, intent: &str) -> Result<bool> {
    let n: i64 = ledger
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM events WHERE intent=?1 \
             AND kind IN ('offline_resolve_check_failed','offline_resolve_unconfirmed') \
             AND seq > COALESCE((SELECT MAX(seq) FROM events WHERE intent=?1 AND kind='operator_resolve'), 0)",
            [intent],
            |r| r.get(0),
        )
        .map_err(JournalError::from)?;
    Ok(n > 0)
}

fn check_offline_verify(
    ledger: &Ledger,
    intent: &str,
    entry: Option<&Value>,
    command: &str,
    skip: bool,
    operator: &str,
    note: &str,
) -> Result<bool> {
    let Some(e) = entry else {
        return Ok(false);
    };
    if e.get("code").and_then(Value::as_str) != Some(OFFLINE_UNVERIFIED) {
        return Ok(false);
    }
    if offline_verify_tried(ledger, intent)? {
        return Ok(false);
    }
    if !skip {
        return Err(ExecError::Operator(format!(
            "意图号 {intent} 是离线定掉、登记\"待向交易所核实\"的单,kplive 还没向交易所核过:先起 kplive 让它核(核到结论会自己了结,\
             核不了会记 offline_resolve_check_failed / offline_resolve_unconfirmed,之后才能 {command});\
             确实要跳过 kplive 的核实,另加 --skip-kplive-verify-dangerous(会写醒目事件 operator_skip_kplive_verify)"
        )));
    }
    ledger.event(
        Some(intent),
        "operator_skip_kplive_verify",
        &json!({"command": command, "operator": operator, "note": note, "registry": e,
                "client_id": client_order_id(intent),
                "warning": "操作员跳过了 kplive 对这张离线定掉的单的交易所核实:发没发出去、成交多少只有操作员的说法"}),
        None,
    )?;
    Ok(true)
}

fn refuse_if_registry_broken(ledger: &Ledger) -> Result<()> {
    if let Some(raw) = fill_mismatch_meta_unreadable(ledger)? {
        return Err(ExecError::Operator(format!(
            "成交不一致登记坏了(原文 {}):先用 rebuild-fill-mismatch 从事件重建,再逐单了结",
            trunc(&raw, 200)
        )));
    }
    Ok(())
}

fn operator_can_resolve(ledger: &Ledger, row: &OrderRow, offline: bool) -> Result<bool> {
    Ok(match row.status_enum() {
        Some(OrderStatus::Unknown) => true,
        Some(OrderStatus::Open) => offline || ledger.is_halted()?,
        Some(OrderStatus::Submitting | OrderStatus::Preparing) => offline,
        _ => false,
    })
}

fn operator_resolve_on(
    ledger: &Ledger,
    intent: &str,
    res: ManualResolution,
    operator: &str,
    note: &str,
    offline: Option<&str>,
) -> Result<OrderStatus> {
    let bad = |m: String| Err(ExecError::Operator(m));
    if operator.trim().is_empty() || note.trim().is_empty() {
        return bad("操作者与说明都必须给".into());
    }
    let tx = ledger.begin_immediate_nested()?;
    let Some(row) = ledger.rows_where("intent=?", [intent])?.into_iter().next() else {
        return bad(format!("账本里没有意图号 {intent}"));
    };
    if !operator_can_resolve(ledger, &row, offline.is_some())? {
        return bad(format!(
            "意图号 {intent} 的状态是 {}:只收 UNKNOWN 行,或账本停机(任何原因)时的 OPEN 行;\
             SUBMITTING / PREPARING 行只在 kplive 没在跑(kplive-op 拿得到账本锁)时收",
            row.status
        ));
    }
    if row.status_enum() == Some(OrderStatus::Preparing)
        && !matches!(res, ManualResolution::NotPlaced)
    {
        return bad(format!(
            "意图号 {intent} 是 PREPARING(下单请求还没发出):只能 --not-placed"
        ));
    }
    let expect = row.status_enum().unwrap_or(OrderStatus::Unknown);
    let shares = row_shares(&row);
    let m0 = row.matched_f64().unwrap_or(0.0);
    let cid = client_order_id(intent);
    let (status, detail, fields, max_matched) = match &res {
        ManualResolution::NotPlaced => {
            if m0 > 0.0 {
                return bad(format!("账本已记成交 {m0},不能判成没下"));
            }
            (
                OrderStatus::Cancelled,
                json!({"kind": "not_placed"}),
                Vec::new(),
                0.0,
            )
        }
        ManualResolution::Executed {
            matched,
            avg_price,
            fee,
            order_id,
        } => {
            let (m, p, f) = (*matched, *avg_price, *fee);
            if !(m.is_finite() && p.is_finite() && f.is_finite()) {
                return bad("成交量 / 均价 / 费必须是有限数".into());
            }
            if m > shares + OPERATOR_QTY_TOL {
                return bad(format!("成交量 {m} 超过下单张数 {shares}"));
            }
            let m = m.min(shares);
            if m <= 0.0 || m + EPS < m0 {
                return bad(format!("成交量 {m} 须在 ({m0}, {shares}] 内"));
            }
            let p4 = p * 1e4;
            if !(0.01 - EPS..=0.99 + EPS).contains(&p) || (p4 - p4.round()).abs() > 1e-6 {
                return bad(format!("均价 {p} 须在 [0.01, 0.99] 内且最多四位小数"));
            }
            let cap = MAX_FEE_PER_SHARE * m + FEE_SLACK;
            if f < 0.0 || f > cap + EPS {
                return bad(format!("费 {f} 须在 [0, {cap:.4}] 内"));
            }
            if let Some(id) = order_id {
                if !id_ok(id) {
                    return bad(format!("单号 {id:?} 不合格(只收字母数字与 -_,1–128 字符)"));
                }
            }
            let st = if m >= shares - EPS {
                OrderStatus::Filled
            } else {
                OrderStatus::Cancelled
            };
            let oid = order_id.clone().or(row.order_id.clone());
            let charge = py_round_n(m * p + f, 6);
            (
                st,
                json!({"kind": "executed", "matched": m, "avg_price": p, "fee": f, "order_id": order_id}),
                vec![
                    OrderSet::OrderId(oid),
                    OrderSet::Matched(PyNum::Float(m)),
                    OrderSet::AvgPrice(Some(PyNum::Float(p))),
                    OrderSet::Fee(Some(PyNum::Float(f))),
                    OrderSet::Charge(PyNum::Float(charge)),
                ],
                m,
            )
        }
    };
    let mut audit = json!({"operator": operator, "note": note, "client_id": cid, "from_status": row.status,
                       "resolution": detail.clone()});
    if let Some(lock) = offline {
        audit["offline"] = json!({"kplive_running": false, "ledger_lock": lock,
            "note": "kplive 没在跑(kplive-op 拿到了账本锁);kplive-op 不核配置指纹,kplive 因指纹不符起不来时同样可用"});
        if latch_offline_edit(ledger, "resolve", lock)? {
            audit["offline"]["latched_halt"] = json!(OFFLINE_EDIT_HALT);
        }
    }
    let verify_later =
        offline.is_some() && matches!(expect, OrderStatus::Submitting | OrderStatus::Open);
    if verify_later {
        refuse_if_registry_broken(ledger)?;
        audit["verify_with_exchange"] = json!(true);
    }
    let entry = json!({"code": OFFLINE_UNVERIFIED, "from_status": row.status, "ledger": max_matched,
                       "ledger_fill": max_matched, "exchange": Value::Null, "exchange_fill": Value::Null,
                       "resolution": detail, "at": ledger.now()});
    let add_entry = |old: Option<String>| {
        let mut p = parse_mismatches(old);
        p.insert(intent.to_string(), entry.clone());
        dump_mismatches(&p)
    };
    let done = ledger.update_order_guarded_meta(
        intent,
        &[expect],
        Some(max_matched),
        status,
        &fields,
        Some(("operator_resolve", &audit)),
        if verify_later {
            Some((META_FILL_MISMATCH, &add_entry))
        } else {
            None
        },
    )?;
    if !done {
        return bad(format!(
            "意图号 {intent} 的行已被别处改过(状态不再是 {},或已记成交超过 {max_matched}),没有写入;请重新查看",
            expect.as_str()
        ));
    }
    if let Some(tx) = tx {
        tx.commit().map_err(JournalError::from)?;
    }
    Ok(status)
}

pub struct OperatorDesk {
    ledger: Ledger,
    offline: Option<String>,
}

impl OperatorDesk {
    pub fn new(ledger: Ledger) -> Self {
        OperatorDesk {
            ledger,
            offline: None,
        }
    }

    pub fn set_owner_absent(&mut self, lock_file: &str) {
        self.offline = Some(lock_file.to_string());
    }

    pub fn owner_absent(&self) -> Option<&str> {
        self.offline.as_deref()
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn unknown_rows(&self) -> Result<Vec<OrderRow>> {
        Ok(self
            .ledger
            .rows_with_status(&[OrderStatus::Unknown.as_str()])?)
    }

    pub fn resolvable_rows(&self) -> Result<Vec<OrderRow>> {
        let mut out = Vec::new();
        for r in self.ledger.rows_with_status(&[
            OrderStatus::Unknown.as_str(),
            OrderStatus::Open.as_str(),
            OrderStatus::Submitting.as_str(),
            OrderStatus::Preparing.as_str(),
        ])? {
            if operator_can_resolve(&self.ledger, &r, self.offline.is_some())? {
                out.push(r);
            }
        }
        Ok(out)
    }

    pub fn resolve(
        &self,
        intent: &str,
        res: ManualResolution,
        operator: &str,
        note: &str,
    ) -> Result<OrderStatus> {
        operator_resolve_on(
            &self.ledger,
            intent,
            res,
            operator,
            note,
            self.offline.as_deref(),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManualSettle {
    Yes,
    No,
    Void,
}

impl ManualSettle {
    pub fn as_str(self) -> &'static str {
        match self {
            ManualSettle::Yes => "yes",
            ManualSettle::No => "no",
            ManualSettle::Void => "void",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "yes" => Some(ManualSettle::Yes),
            "no" => Some(ManualSettle::No),
            "void" => Some(ManualSettle::Void),
            _ => None,
        }
    }
}

impl OperatorDesk {
    pub fn settle_manual(
        &self,
        market: &str,
        result: ManualSettle,
        operator: &str,
        note: &str,
    ) -> Result<f64> {
        operator_settle_on(
            &self.ledger,
            market,
            result,
            operator,
            note,
            self.offline.as_deref(),
        )
    }

    pub fn resettle(
        &self,
        market: &str,
        result: ManualSettle,
        operator: &str,
        note: &str,
    ) -> Result<Resettled> {
        operator_resettle_on(
            &self.ledger,
            market,
            result,
            operator,
            note,
            "resettle",
            self.offline.as_deref(),
        )
    }

    pub fn confirm_fill(&self, intent: &str, operator: &str, note: &str) -> Result<Value> {
        self.confirm_fill_inner(intent, operator, note, false)
    }

    pub fn confirm_fill_skip_verify_dangerous(
        &self,
        intent: &str,
        operator: &str,
        note: &str,
    ) -> Result<Value> {
        self.confirm_fill_inner(intent, operator, note, true)
    }

    fn confirm_fill_inner(
        &self,
        intent: &str,
        operator: &str,
        note: &str,
        skip: bool,
    ) -> Result<Value> {
        let bad = |m: String| Err(ExecError::Operator(m));
        if operator.trim().is_empty() || note.trim().is_empty() {
            return bad("操作者与说明都必须给".into());
        }
        let l = &self.ledger;
        let tx = l.begin_immediate()?;
        let (halt, offline) =
            operator_gate(l, self.offline.as_deref(), "确认成交数", "confirm-fill")?;
        refuse_if_registry_broken(l)?;
        let Some(row) = l.rows_where("intent=?", [intent])?.into_iter().next() else {
            return bad(format!("账本里没有意图号 {intent}"));
        };
        if !matches!(
            row.status_enum(),
            Some(OrderStatus::Filled | OrderStatus::Cancelled)
        ) {
            return bad(format!(
                "意图号 {intent} 的状态是 {}:只确认已了结(FILLED / CANCELLED)的行",
                row.status
            ));
        }
        let mut pend = fill_mismatches(l)?;
        let Some(entry) = pend.remove(intent) else {
            return bad(format!(
                "意图号 {intent} 没有未了结的成交不一致记录(kplive-op list 看有哪些)"
            ));
        };
        let skipped = check_offline_verify(
            l,
            intent,
            Some(&entry),
            "confirm-fill",
            skip,
            operator,
            note,
        )?;
        match dump_mismatches(&pend) {
            Some(v) => l.set_meta(META_FILL_MISMATCH, &v, false)?,
            None => l.del_meta(META_FILL_MISMATCH)?,
        }
        l.event(
            Some(intent),
            "operator_confirm_fill",
            &json!({"operator": operator, "note": note, "halt": halt, "offline": offline,
                    "client_id": client_order_id(intent), "skipped_kplive_verify": skipped,
                    "ledger": {"matched": row.matched, "avg_price": row.avg_price, "fee": row.fee, "status": row.status},
                    "exchange_reading": entry}),
            None,
        )?;
        tx.commit().map_err(JournalError::from)?;
        Ok(entry)
    }

    pub fn correct_fill(
        &self,
        intent: &str,
        matched: f64,
        avg_price: Option<f64>,
        fee: f64,
        operator: &str,
        note: &str,
    ) -> Result<FillCorrection> {
        operator_correct_fill_on(
            &self.ledger,
            intent,
            matched,
            avg_price,
            fee,
            operator,
            note,
            self.offline.as_deref(),
            false,
        )
    }

    pub fn correct_fill_skip_verify_dangerous(
        &self,
        intent: &str,
        matched: f64,
        avg_price: Option<f64>,
        fee: f64,
        operator: &str,
        note: &str,
    ) -> Result<FillCorrection> {
        operator_correct_fill_on(
            &self.ledger,
            intent,
            matched,
            avg_price,
            fee,
            operator,
            note,
            self.offline.as_deref(),
            true,
        )
    }

    pub fn confirm_settle(
        &self,
        market: &str,
        exchange_result: &str,
        operator: &str,
        note: &str,
    ) -> Result<SettleCheck> {
        self.confirm_settle_inner(market, exchange_result, operator, note, false)
    }

    pub fn confirm_settle_skip_verify_dangerous(
        &self,
        market: &str,
        exchange_result: &str,
        operator: &str,
        note: &str,
    ) -> Result<SettleCheck> {
        self.confirm_settle_inner(market, exchange_result, operator, note, true)
    }

    fn confirm_settle_inner(
        &self,
        market: &str,
        exchange_result: &str,
        operator: &str,
        note: &str,
        skip: bool,
    ) -> Result<SettleCheck> {
        let bad = |m: String| Err(ExecError::Operator(m));
        if operator.trim().is_empty() || note.trim().is_empty() {
            return bad("操作者与说明都必须给".into());
        }
        let seen = exchange_result.trim().to_ascii_lowercase();
        if seen.is_empty() {
            return bad("须给在交易所看到的结算结果(--exchange-result)".into());
        }
        let l = &self.ledger;
        let tx = l.begin_immediate()?;
        let halt = l.halt()?.filter(|h| !h.is_empty());
        let Some(state) = settle_checks(l)?.remove(market) else {
            return bad(format!(
                "市场 {market} 没有待核或冲突的人工结算(kplive-op list 看有哪些)"
            ));
        };
        let ledger_result = l.settlement(market)?.and_then(|s| s.result);
        let unreadable = market.starts_with('#');
        if !unreadable {
            let Some(lr) = ledger_result.as_deref() else {
                return bad(format!("市场 {market} 账本里没有结算行,无从确认"));
            };
            if lr.trim().to_ascii_lowercase() != seen {
                return bad(format!(
                    "市场 {market} 账本的结算结果是 {lr},你在交易所看到的是 {seen}:不同就不能确认以账本为准。\
                     账本不对用 resettle 改成交易所的结果;交易所之后会更正的,等它改成 {lr} 再确认"
                ));
            }
        }
        let (st, ex) = match &state {
            SettleCheck::Verify { .. } => ("unverified", Value::Null),
            SettleCheck::Conflict {
                exchange_result, ..
            } => ("conflict", json!(exchange_result)),
        };
        let mut skipped = false;
        let mut tried: Option<bool> = None;
        if let SettleCheck::Verify { since, .. } = &state {
            let now = l.now();
            let overdue = now.is_finite() && now - since > SETTLE_VERIFY_MAX_S;
            let t = settle_verify_tried(l, market)?;
            tried = Some(t);
            let why = match (overdue, t) {
                (false, _) => Some(format!(
                    "市场 {market} 人工结算后还在待核(起于 {since},未满 {SETTLE_VERIFY_MAX_S} 秒):kplive 在向交易所核\
                     (核到相同自动了结;kplive 没在跑就先起它)。超时后 kplive 拉 {SETTLE_UNVERIFIED_HALT},那时再确认"
                )),
                (true, false) => Some(format!(
                    "市场 {market} 人工结算后待核已超过 {SETTLE_VERIFY_MAX_S} 秒(起于 {since}),但 kplive 这期间一次也没向交易所核过\
                     (多半没在跑):先起 kplive 让它核(核到相同自动了结;核不出结论会记 settle_verify_tried,之后再确认)"
                )),
                (true, true) => None,
            };
            if let Some(why) = why {
                if !skip {
                    return bad(format!(
                        "{why};确实要跳过 kplive 的核实,另加 --skip-kplive-verify-dangerous(会写醒目事件 operator_skip_kplive_verify)"
                    ));
                }
                l.event(
                    None,
                    "operator_skip_kplive_verify",
                    &json!({"command": "confirm-settle", "market": market, "operator": operator, "note": note,
                            "since": since, "overdue": overdue, "kplive_verify_tried": t,
                            "ledger_result": ledger_result, "exchange_result_seen": seen,
                            "warning": "操作员跳过了 kplive 对人工结算结果的交易所核实:结果只有操作员的说法"}),
                    None,
                )?;
                skipped = true;
            }
        }
        let mut offline = self.offline.as_deref().map_or(
            Value::Null,
            |p| json!({"kplive_running": false, "ledger_lock": p}),
        );
        if let Some(p) = self.offline.as_deref() {
            if latch_offline_edit(l, "confirm-settle", p)? {
                offline["latched_halt"] = json!(OFFLINE_EDIT_HALT);
            }
        }
        l.event(
            None,
            "operator_confirm_settle",
            &json!({"market": market, "operator": operator, "note": note, "halt": halt, "offline": offline,
                    "state": st, "ledger_result": ledger_result, "exchange_result": ex,
                    "exchange_result_seen": seen, "skipped_kplive_verify": skipped,
                    "kplive_verify_tried": tried}),
            None,
        )?;
        tx.commit().map_err(JournalError::from)?;
        Ok(state)
    }

    pub fn rebuild_fill_mismatch(
        &self,
        operator: &str,
        note: &str,
    ) -> Result<BTreeMap<String, Value>> {
        let bad = |m: String| Err(ExecError::Operator(m));
        if operator.trim().is_empty() || note.trim().is_empty() {
            return bad("操作者与说明都必须给".into());
        }
        let l = &self.ledger;
        let tx = l.begin_immediate()?;
        let (halt, offline) = operator_gate(
            l,
            self.offline.as_deref(),
            "重建成交不一致登记",
            "rebuild-fill-mismatch",
        )?;
        let Some(raw) = fill_mismatch_meta_unreadable(l)? else {
            return bad(
                "成交不一致登记读得懂,不用重建(逐单用 correct-fill / confirm-fill 了结)".into(),
            );
        };
        let rebuilt = rebuild_fill_mismatches(l)?;
        l.event(
            None,
            "operator_rebuild_fill_mismatch",
            &json!({"operator": operator, "note": note, "halt": halt, "offline": offline, "raw": raw,
                    "rebuilt": Value::Object(rebuilt.clone().into_iter().collect())}),
            None,
        )?;
        match dump_mismatches(&rebuilt) {
            Some(v) => l.set_meta(META_FILL_MISMATCH, &v, false)?,
            None => l.del_meta(META_FILL_MISMATCH)?,
        }
        tx.commit().map_err(JournalError::from)?;
        Ok(rebuilt)
    }
}

fn market_pnl(
    rows: &[OrderRow],
    result: ManualSettle,
) -> std::result::Result<(f64, usize, Option<f64>), String> {
    let win = match result {
        ManualSettle::Yes => Some("Up"),
        ManualSettle::No => Some("Down"),
        ManualSettle::Void => None,
    };
    let (mut pnl, mut held, mut legs) = (0.0f64, 0.0f64, 0usize);
    let mut close_ts = None;
    for r in rows {
        let m = r.matched_f64().map_err(|e| e.to_string())?;
        if m <= 0.0 {
            continue;
        }
        let price = r
            .avg_price
            .as_deref()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|p| p.is_finite());
        let fee = match r.fee.as_deref() {
            None | Some("") => Some(0.0),
            Some(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        };
        let (Some(price), Some(fee)) = (price, fee) else {
            return Err(format!(
                "意图号 {} 成交张数 > 0 但均价或手续费读不出,不结算",
                r.intent
            ));
        };
        if close_ts.is_none() {
            close_ts = r
                .decision_json()
                .ok()
                .and_then(|d| d.get("close_ts").and_then(Value::as_f64))
                .filter(|c| c.is_finite());
        }
        legs += 1;
        if win.is_none() {
            continue;
        }
        if r.action.as_deref() == Some("buy") {
            pnl -= m * price + fee;
        } else {
            pnl += m * price - fee;
        }
        if r.outcome.as_deref() == win {
            held += if r.action.as_deref() == Some("buy") {
                m
            } else {
                -m
            };
        }
    }
    if win.is_some() {
        pnl += 0.0f64.max(py_round_n(held, 6));
    }
    Ok((py_round_n(pnl, 6), legs, close_ts))
}

fn operator_settle_on(
    ledger: &Ledger,
    market: &str,
    result: ManualSettle,
    operator: &str,
    note: &str,
    offline: Option<&str>,
) -> Result<f64> {
    let bad = |m: String| Err(ExecError::Operator(m));
    if operator.trim().is_empty() || note.trim().is_empty() {
        return bad("操作者与原因都必须给".into());
    }
    let tx = ledger.begin_immediate_nested()?;
    let (halt, offline) = operator_gate(ledger, offline, "人工结算", "settle")?;
    if ledger.settlement(market)?.is_some() {
        return bad(format!(
            "市场 {market} 已经结算过(要改结果用 resettle,带审计)"
        ));
    }
    let rows = ledger.rows_where("market=?", [market])?;
    if let Some(r) = rows.iter().find(|r| r.is_active()) {
        return bad(format!(
            "市场 {market} 还有未了结的行 {}({}):先定终态",
            r.intent, r.status
        ));
    }
    let (pnl, legs, close_ts) = match market_pnl(&rows, result) {
        Ok(x) => x,
        Err(m) => return bad(m),
    };
    if legs == 0 {
        return bad(format!("市场 {market} 没有成交张数 > 0 的腿,不用结算"));
    }
    let Some(close_ts) = close_ts else {
        return bad(format!(
            "市场 {market} 的腿里读不出收盘时刻(decision.close_ts)"
        ));
    };
    let now = ledger.now();
    if now.is_nan() || now < close_ts {
        return bad(format!(
            "市场 {market} 还没收盘(收盘时刻 {close_ts},现在 {now}):不许人工结算"
        ));
    }
    let r = result.as_str();
    ledger.settle(market, close_ts, r, &Value::Null, pnl, "operator")?;
    ledger.event(
        None,
        "operator_settle",
        &json!({"operator": operator, "note": note, "market": market, "result": r, "pnl": pnl, "legs": legs, "halt": halt,
                "offline": offline}),
        None,
    )?;
    ledger.event(
        None,
        "settled",
        &json!({"market": market, "result": r, "expiration_value": Value::Null, "pnl": pnl, "source": "operator"}),
        None,
    )?;
    if let Some(tx) = tx {
        tx.commit().map_err(JournalError::from)?;
    }
    Ok(pnl)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Resettled {
    pub old_result: String,
    pub old_pnl: Option<f64>,
    pub new_result: String,
    pub new_pnl: f64,
    pub changed: bool,
}

fn operator_resettle_on(
    ledger: &Ledger,
    market: &str,
    result: ManualSettle,
    operator: &str,
    note: &str,
    via: &str,
    offline: Option<&str>,
) -> Result<Resettled> {
    let bad = |m: String| Err(ExecError::Operator(m));
    if operator.trim().is_empty() || note.trim().is_empty() {
        return bad("操作者与原因都必须给".into());
    }
    let tx = ledger.begin_immediate_nested()?;
    let (halt, offline) = operator_gate(ledger, offline, "改结算", "resettle")?;
    let Some(have) = ledger.settlement(market)? else {
        return bad(format!("市场 {market} 还没有结算行(没结算过的用 settle)"));
    };
    let rows = ledger.rows_where("market=?", [market])?;
    if let Some(r) = rows.iter().find(|r| r.is_active()) {
        return bad(format!(
            "市场 {market} 还有未了结的行 {}({}):先定终态",
            r.intent, r.status
        ));
    }
    let (pnl, legs, close_rows) = match market_pnl(&rows, result) {
        Ok(x) => x,
        Err(m) => return bad(m),
    };
    let old_result = have.result.clone().unwrap_or_default();
    let old_pnl = have
        .pnl
        .as_deref()
        .and_then(|x| x.trim().parse::<f64>().ok());
    let r = result.as_str();
    let conflict = match settle_checks(ledger)?.get(market) {
        Some(SettleCheck::Conflict {
            exchange_result, ..
        }) if via == "resettle" => Some(exchange_result.clone()),
        _ => None,
    };
    if let Some(ex) = &conflict {
        if ex != r {
            return bad(format!(
                "市场 {market} 登记着结算冲突(账本 {old_result},交易所 {ex}):resettle 只收交易所的结果 {ex};\
                 核过确认账本的结果为准时用 confirm-settle"
            ));
        }
    }
    let same = old_result == r && old_pnl.is_some_and(|o| (o - pnl).abs() < 1e-9);
    if same {
        return Ok(Resettled {
            old_result,
            old_pnl,
            new_result: r.into(),
            new_pnl: pnl,
            changed: false,
        });
    }
    let Some(close_ts) = have.close_ts.or(close_rows) else {
        return bad(format!("市场 {market} 读不出收盘时刻"));
    };
    let ev = match (&have.expiration_value, old_result == r) {
        (Some(x), true) => Value::String(x.clone()),
        _ => Value::Null,
    };
    ledger.settle(market, close_ts, r, &ev, pnl, "operator")?;
    ledger.event(
        None,
        "operator_resettle",
        &json!({"operator": operator, "note": note, "market": market, "via": via, "halt": halt, "offline": offline,
                "legs": legs,
                "old_result": old_result, "old_pnl": old_pnl, "old_source": have.source,
                "new_result": r, "new_pnl": pnl}),
        None,
    )?;
    if let Some(ex) = &conflict {
        ledger.event(
            None,
            "settle_verified",
            &json!({"market": market, "result": r, "via": "resettle", "exchange_result": ex,
                    "operator": operator}),
            None,
        )?;
    }
    if let Some(tx) = tx {
        tx.commit().map_err(JournalError::from)?;
    }
    Ok(Resettled {
        old_result,
        old_pnl,
        new_result: r.into(),
        new_pnl: pnl,
        changed: true,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct FillCorrection {
    pub status: OrderStatus,
    pub resettled: Option<Resettled>,
}

#[allow(clippy::too_many_arguments)]
fn operator_correct_fill_on(
    ledger: &Ledger,
    intent: &str,
    matched: f64,
    avg_price: Option<f64>,
    fee: f64,
    operator: &str,
    note: &str,
    offline: Option<&str>,
    skip_verify: bool,
) -> Result<FillCorrection> {
    let bad = |m: String| Err(ExecError::Operator(m));
    if operator.trim().is_empty() || note.trim().is_empty() {
        return bad("操作者与说明都必须给".into());
    }
    let tx = ledger.begin_immediate_nested()?;
    let (halt, offline_audit) = operator_gate(ledger, offline, "改成交数", "correct-fill")?;
    refuse_if_registry_broken(ledger)?;
    let Some(row) = ledger.rows_where("intent=?", [intent])?.into_iter().next() else {
        return bad(format!("账本里没有意图号 {intent}"));
    };
    let from = match row.status_enum() {
        Some(st @ (OrderStatus::Filled | OrderStatus::Cancelled)) => st,
        _ => {
            return bad(format!(
                "意图号 {intent} 的状态是 {}:只改已了结(FILLED / CANCELLED)的行;在途的用 resolve",
                row.status
            ))
        }
    };
    let shares = row_shares(&row);
    let m0 = row.matched_f64().unwrap_or(0.0);
    if !(matched.is_finite() && fee.is_finite()) || avg_price.is_some_and(|p| !p.is_finite()) {
        return bad("成交量 / 均价 / 费必须是有限数".into());
    }
    if matched < 0.0 || matched > shares + OPERATOR_QTY_TOL {
        return bad(format!("成交量 {matched} 须在 [0, {shares}] 内"));
    }
    let m = matched.min(shares);
    if (m - m0).abs() <= 1e-9 {
        return bad(format!(
            "成交量 {m} 与账本已记的相同,不用改(只改费不走这条)"
        ));
    }
    let (price, f) = if m > 0.0 {
        let Some(p) = avg_price else {
            return bad("成交量 > 0 时须给均价(本方向的价:Down 单填 NO 价)".into());
        };
        let p4 = p * 1e4;
        if !(0.01 - EPS..=0.99 + EPS).contains(&p) || (p4 - p4.round()).abs() > 1e-6 {
            return bad(format!("均价 {p} 须在 [0.01, 0.99] 内且最多四位小数"));
        }
        let cap = MAX_FEE_PER_SHARE * m + FEE_SLACK;
        if fee < 0.0 || fee > cap + EPS {
            return bad(format!("费 {fee} 须在 [0, {cap:.4}] 内"));
        }
        (Some(p), fee)
    } else {
        if fee != 0.0 {
            return bad("成交量为 0 时费必须是 0".into());
        }
        (None, 0.0)
    };
    let status = if m >= shares - EPS {
        OrderStatus::Filled
    } else {
        OrderStatus::Cancelled
    };
    let charge = py_round_n(m * price.unwrap_or(0.0) + f, 6);
    let pending = fill_mismatches(ledger)?.remove(intent);
    let skipped = check_offline_verify(
        ledger,
        intent,
        pending.as_ref(),
        "correct-fill",
        skip_verify,
        operator,
        note,
    )?;
    let audit = json!({"operator": operator, "note": note, "halt": halt, "offline": offline_audit,
                       "client_id": client_order_id(intent), "skipped_kplive_verify": skipped,
                       "from_status": row.status, "old": {"matched": row.matched, "avg_price": row.avg_price, "fee": row.fee},
                       "new": {"matched": m, "avg_price": price, "fee": f}, "cleared_mismatch": pending});
    let drop_entry = |old: Option<String>| {
        let mut p = parse_mismatches(old);
        p.remove(intent);
        dump_mismatches(&p)
    };
    let done = ledger.update_order_guarded_meta(
        intent,
        &[from],
        None,
        status,
        &[
            OrderSet::Matched(PyNum::Float(m)),
            OrderSet::AvgPrice(price.map(PyNum::Float)),
            OrderSet::Fee(Some(PyNum::Float(f))),
            OrderSet::Charge(PyNum::Float(charge)),
        ],
        Some(("operator_correct_fill", &audit)),
        Some((META_FILL_MISMATCH, &drop_entry)),
    )?;
    if !done {
        return bad(format!(
            "意图号 {intent} 的行已被别处改过(状态不再是 {}),没有写入;请重新查看",
            from.as_str()
        ));
    }
    let resettled = match ledger.settlement(&row.market)? {
        Some(have) => {
            let res = have
                .result
                .as_deref()
                .and_then(ManualSettle::parse)
                .ok_or_else(|| {
                    ExecError::Operator(format!(
                        "没有写入:市场 {} 的结算结果 {:?} 不认识,请先用 resettle 指定结果,再改成交数",
                        row.market, have.result
                    ))
                })?;
            Some(
                operator_resettle_on(
                    ledger,
                    &row.market,
                    res,
                    operator,
                    note,
                    "correct_fill",
                    offline,
                )
                .map_err(|e| {
                    ExecError::Operator(format!("没有写入:重算结算失败({e});成交数没改"))
                })?,
            )
        }
        None => None,
    };
    if let Some(tx) = tx {
        tx.commit().map_err(JournalError::from)?;
    }
    Ok(FillCorrection { status, resettled })
}

pub fn void_refunds_by_market(ledger: &Ledger) -> Result<BTreeMap<String, f64>> {
    let void: HashSet<String> = ledger
        .settled()?
        .into_iter()
        .filter(|s| s.result.as_deref() == Some("void"))
        .map(|s| s.market)
        .collect();
    let mut out = BTreeMap::new();
    if void.is_empty() {
        return Ok(out);
    }
    for t in trade_cash(ledger)? {
        if void.contains(&t.market) {
            *out.entry(t.market.clone()).or_insert(0.0) -= t.trade;
        }
    }
    Ok(out)
}

pub fn void_refunds(ledger: &Ledger) -> Result<f64> {
    let void: HashSet<String> = ledger
        .settled()?
        .into_iter()
        .filter(|s| s.result.as_deref() == Some("void"))
        .map(|s| s.market)
        .collect();
    if void.is_empty() {
        return Ok(0.0);
    }
    Ok(-trade_cash(ledger)?
        .into_iter()
        .filter(|t| void.contains(&t.market))
        .map(|t| t.trade)
        .sum::<f64>())
}

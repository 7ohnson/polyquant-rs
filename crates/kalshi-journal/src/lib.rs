pub mod pyjson;

use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};

use kalshi_core::pyfmt::{py_float_repr, py_round_n};
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OptionalExtension, Params, Row};
use serde_json::{Map, Value};

pub use pyjson::{py_json_dumps, py_json_loads};

pub const ACTIVE: [&str; 4] = ["PREPARING", "SUBMITTING", "UNKNOWN", "OPEN"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderStatus {
    Preparing,
    Submitting,
    Open,
    Unknown,
    Filled,
    Cancelled,
    Rejected,
}

impl OrderStatus {
    pub const ALL: [OrderStatus; 7] = [
        OrderStatus::Preparing,
        OrderStatus::Submitting,
        OrderStatus::Open,
        OrderStatus::Unknown,
        OrderStatus::Filled,
        OrderStatus::Cancelled,
        OrderStatus::Rejected,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            OrderStatus::Preparing => "PREPARING",
            OrderStatus::Submitting => "SUBMITTING",
            OrderStatus::Open => "OPEN",
            OrderStatus::Unknown => "UNKNOWN",
            OrderStatus::Filled => "FILLED",
            OrderStatus::Cancelled => "CANCELLED",
            OrderStatus::Rejected => "REJECTED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|x| x.as_str() == s)
    }

    pub fn is_active(self) -> bool {
        ACTIVE.contains(&self.as_str())
    }
}

pub const TABLE_COLUMNS: [(&str, &[&str]); 6] = [
    ("meta", &["k", "v"]),
    (
        "orders",
        &[
            "intent",
            "market",
            "token",
            "created",
            "day",
            "status",
            "order_id",
            "quantity",
            "price",
            "cap",
            "matched",
            "charge",
            "decision",
            "tier",
            "outcome",
            "action",
            "avg_price",
            "fee",
            "mode",
        ],
    ),
    ("events", &["seq", "at", "intent", "kind", "data"]),
    ("fills", &["trade_id", "order_id", "payload"]),
    (
        "shadow_legs",
        &[
            "market", "tier", "side", "at", "shares", "matched", "price", "fee", "facts", "result",
            "pnl",
        ],
    ),
    (
        "settlements",
        &[
            "market",
            "close_ts",
            "day",
            "result",
            "expiration_value",
            "pnl",
            "source",
            "at",
        ],
    ),
];

pub const CORRECT_FEE_SQL: &str = "UPDATE orders SET fee=?, charge=CAST(CAST(matched AS REAL) * CAST(COALESCE(avg_price, '0') AS REAL) + ? AS TEXT) WHERE intent=?";

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PyNum {
    Int(i64),
    Float(f64),
}

impl PyNum {
    pub fn py_str(self) -> String {
        match self {
            PyNum::Int(i) => i.to_string(),
            PyNum::Float(x) => py_float_repr(x),
        }
    }

    pub fn as_f64(self) -> f64 {
        match self {
            PyNum::Int(i) => i as f64,
            PyNum::Float(x) => x,
        }
    }

    fn check(self, what: &str) -> Result<()> {
        finite(what, self.as_f64()).map(|_| ())
    }

    fn to_value(self) -> Value {
        match self {
            PyNum::Int(i) => Value::from(i),
            PyNum::Float(x) => Value::from(x),
        }
    }
}

impl From<f64> for PyNum {
    fn from(x: f64) -> Self {
        PyNum::Float(x)
    }
}

impl From<i64> for PyNum {
    fn from(i: i64) -> Self {
        PyNum::Int(i)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum OrderSet {
    OrderId(Option<String>),
    Matched(PyNum),
    AvgPrice(Option<PyNum>),
    Fee(Option<PyNum>),
    Charge(PyNum),
}

impl OrderSet {
    pub fn field(&self) -> OrderField {
        match self {
            OrderSet::OrderId(_) => OrderField::OrderId,
            OrderSet::Matched(_) => OrderField::Matched,
            OrderSet::AvgPrice(_) => OrderField::AvgPrice,
            OrderSet::Fee(_) => OrderField::Fee,
            OrderSet::Charge(_) => OrderField::Charge,
        }
    }

    fn num(&self) -> Option<PyNum> {
        match self {
            OrderSet::Matched(n) | OrderSet::Charge(n) => Some(*n),
            OrderSet::AvgPrice(n) | OrderSet::Fee(n) => *n,
            OrderSet::OrderId(_) => None,
        }
    }

    fn check(&self) -> Result<()> {
        match self.num() {
            Some(n) => n.check(&format!("update_order {}", self.field().column())),
            None => Ok(()),
        }
    }

    fn column_text(&self) -> Option<String> {
        match self {
            OrderSet::OrderId(s) => s.clone(),
            _ => self.num().map(PyNum::py_str),
        }
    }

    fn event_text(&self) -> String {
        self.column_text().unwrap_or_else(|| "None".into())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ShadowLeg {
    pub side: Option<String>,
    pub at: Option<f64>,
    pub shares: PyNum,
    pub matched: PyNum,
    pub price: Option<PyNum>,
    pub fee: PyNum,
    pub extra: Map<String, Value>,
}

pub const META_HALT: &str = "halt";
pub const META_MODE: &str = "mode";
pub const META_FINGERPRINT: &str = "fingerprint";

const BEIJING: i64 = 8 * 3600;

pub const SCHEMA: &str = r#"
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS orders(intent TEXT PRIMARY KEY, market TEXT NOT NULL, token TEXT NOT NULL,
          created REAL NOT NULL, day TEXT NOT NULL, status TEXT NOT NULL, order_id TEXT UNIQUE,
          quantity TEXT NOT NULL, price TEXT NOT NULL, cap TEXT NOT NULL, matched TEXT NOT NULL DEFAULT '0',
          charge TEXT NOT NULL, decision TEXT NOT NULL,
          tier TEXT, outcome TEXT, action TEXT, avg_price TEXT, fee TEXT DEFAULT '0', mode TEXT);
        CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, at REAL NOT NULL, intent TEXT, kind TEXT NOT NULL, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS fills(trade_id TEXT PRIMARY KEY, order_id TEXT, payload TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS shadow_legs(market TEXT NOT NULL, tier TEXT NOT NULL, side TEXT, at REAL,
          shares TEXT, matched TEXT, price TEXT, fee TEXT, facts TEXT, result TEXT, pnl TEXT, PRIMARY KEY(market, tier));
        CREATE TABLE IF NOT EXISTS settlements(market TEXT PRIMARY KEY, close_ts REAL, day TEXT, result TEXT,
          expiration_value TEXT, pnl TEXT, source TEXT, at REAL);
        "#;

#[derive(Debug)]
pub enum JournalError {
    FingerprintMismatch {
        path: PathBuf,
        stored: String,
        current: String,
    },
    SchemaMismatch(String),
    BadInput(String),
    Sqlite(rusqlite::Error),
    Io(std::io::Error),
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JournalError::FingerprintMismatch {
                path,
                stored,
                current,
            } => write!(
                f,
                "[拒跑] 账本 {} 的配置指纹 {stored} != 当前 {current},换新账本",
                path.display()
            ),
            JournalError::SchemaMismatch(m) => write!(f, "[拒跑] 账本表结构不符: {m}"),
            JournalError::BadInput(m) => write!(f, "账本输入不合法: {m}"),
            JournalError::Sqlite(e) => write!(f, "sqlite: {e}"),
            JournalError::Io(e) => write!(f, "io: {e}"),
        }
    }
}

impl std::error::Error for JournalError {}

impl From<rusqlite::Error> for JournalError {
    fn from(e: rusqlite::Error) -> Self {
        JournalError::Sqlite(e)
    }
}

impl From<std::io::Error> for JournalError {
    fn from(e: std::io::Error) -> Self {
        JournalError::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, JournalError>;

pub fn py_str(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(n) => {
            if n.is_f64() {
                py_float_repr(n.as_f64().unwrap_or(0.0))
            } else {
                n.to_string()
            }
        }
        Value::String(s) => s.clone(),
        other => py_json_dumps(other),
    }
}

pub fn beijing_day(ts: f64) -> String {
    let secs = ts.floor() as i64 + BEIJING;
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

pub fn fee_per_share(price: f64) -> f64 {
    0.07 * price * (1.0 - price)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderField {
    OrderId,
    Matched,
    AvgPrice,
    Fee,
    Charge,
}

impl OrderField {
    pub fn column(self) -> &'static str {
        match self {
            OrderField::OrderId => "order_id",
            OrderField::Matched => "matched",
            OrderField::AvgPrice => "avg_price",
            OrderField::Fee => "fee",
            OrderField::Charge => "charge",
        }
    }

    pub fn from_column(s: &str) -> Option<Self> {
        Some(match s {
            "order_id" => OrderField::OrderId,
            "matched" => OrderField::Matched,
            "avg_price" => OrderField::AvgPrice,
            "fee" => OrderField::Fee,
            "charge" => OrderField::Charge,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderRow {
    pub intent: String,
    pub market: String,
    pub token: String,
    pub created: f64,
    pub day: String,
    pub status: String,
    pub order_id: Option<String>,
    pub quantity: String,
    pub price: String,
    pub cap: String,
    pub matched: Option<String>,
    pub charge: Option<String>,
    pub decision: String,
    pub tier: Option<String>,
    pub outcome: Option<String>,
    pub action: Option<String>,
    pub avg_price: Option<String>,
    pub fee: Option<String>,
    pub mode: Option<String>,
}

impl OrderRow {
    pub fn is_active(&self) -> bool {
        ACTIVE.contains(&self.status.as_str())
    }

    pub fn matched_f64(&self) -> Result<f64> {
        match self.matched.as_deref() {
            None | Some("") => Ok(0.0),
            Some(s) => match py_float_parse(s) {
                Some(x) if x.is_finite() => Ok(x),
                _ => Err(JournalError::BadInput(format!(
                    "订单 {} 的 matched 文本 {s:?} 解析不了",
                    self.intent
                ))),
            },
        }
    }

    pub fn status_enum(&self) -> Option<OrderStatus> {
        OrderStatus::parse(&self.status)
    }

    pub fn decision_json(&self) -> Result<Value> {
        py_json_loads(&self.decision).map_err(|e| {
            JournalError::BadInput(format!("订单 {} 的 decision 不是 JSON: {e}", self.intent))
        })
    }

    fn from_row(r: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(OrderRow {
            intent: text(r, "intent")?.unwrap_or_default(),
            market: text(r, "market")?.unwrap_or_default(),
            token: text(r, "token")?.unwrap_or_default(),
            created: real(r, "created")?.unwrap_or(0.0),
            day: text(r, "day")?.unwrap_or_default(),
            status: text(r, "status")?.unwrap_or_default(),
            order_id: text(r, "order_id")?,
            quantity: text(r, "quantity")?.unwrap_or_default(),
            price: text(r, "price")?.unwrap_or_default(),
            cap: text(r, "cap")?.unwrap_or_default(),
            matched: text(r, "matched")?,
            charge: text(r, "charge")?,
            decision: text(r, "decision")?.unwrap_or_default(),
            tier: text(r, "tier")?,
            outcome: text(r, "outcome")?,
            action: text(r, "action")?,
            avg_price: text(r, "avg_price")?,
            fee: text(r, "fee")?,
            mode: text(r, "mode")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SettlementRow {
    pub market: String,
    pub close_ts: Option<f64>,
    pub day: Option<String>,
    pub result: Option<String>,
    pub expiration_value: Option<String>,
    pub pnl: Option<String>,
    pub source: Option<String>,
    pub at: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventRow {
    pub seq: i64,
    pub at: f64,
    pub intent: Option<String>,
    pub kind: String,
    pub data: String,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RestoreView {
    pub unsettled: Vec<OrderRow>,
    pub active: Vec<OrderRow>,
    pub filled: Vec<OrderRow>,
}

type Clock = Box<dyn Fn() -> f64 + Send>;

pub fn sync_wal(wal: &Path) -> std::io::Result<()> {
    std::fs::OpenOptions::new().write(true).open(wal)?.sync_data()
}

fn wall_clock() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub struct Ledger {
    db: Connection,
    path: PathBuf,
    clock: Clock,
}

impl Ledger {
    pub fn open(path: impl AsRef<Path>, fingerprint: &str, mode: &str) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let db = Connection::open(&path)?;
        let _: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        db.execute_batch(SCHEMA)?;
        check_columns(&db)?;
        let me = Ledger {
            db,
            path,
            clock: Box::new(wall_clock),
        };
        if let Some(old) = me.meta(META_FINGERPRINT)? {
            if !old.is_empty() && old != fingerprint {
                let path = me.path.clone();
                drop(me);
                return Err(JournalError::FingerprintMismatch {
                    path,
                    stored: old,
                    current: fingerprint.to_string(),
                });
            }
        }
        me.set_meta(META_FINGERPRINT, fingerprint, true)?;
        me.set_meta(META_MODE, mode, true)?;
        Ok(me)
    }

    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if !path.is_file() {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("账本 {} 不存在", path.display())),
            )
            .into());
        }
        let mut wal = path.as_os_str().to_owned();
        wal.push("-wal");
        let flags =
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let db = if Path::new(&wal).exists() {
            Connection::open_with_flags(&path, flags)?
        } else {
            let abs = std::path::absolute(&path).map_err(|e| {
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                    Some(e.to_string()),
                )
            })?;
            let mut uri = String::from("file:");
            for ch in abs.to_string_lossy().chars() {
                match ch {
                    '%' => uri.push_str("%25"),
                    '?' => uri.push_str("%3f"),
                    '#' => uri.push_str("%23"),
                    c => uri.push(c),
                }
            }
            uri.push_str("?immutable=1");
            Connection::open_with_flags(uri, flags | rusqlite::OpenFlags::SQLITE_OPEN_URI)?
        };
        check_columns(&db)?;
        Ok(Ledger {
            db,
            path,
            clock: Box::new(wall_clock),
        })
    }

    pub fn set_clock(&mut self, clock: impl Fn() -> f64 + Send + 'static) {
        self.clock = Box::new(clock);
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn conn(&self) -> &Connection {
        &self.db
    }

    pub fn now(&self) -> f64 {
        (self.clock)()
    }

    pub fn begin_immediate(&self) -> Result<rusqlite::Transaction<'_>> {
        Ok(rusqlite::Transaction::new_unchecked(
            &self.db,
            rusqlite::TransactionBehavior::Immediate,
        )?)
    }

    pub fn begin_immediate_nested(&self) -> Result<Option<rusqlite::Transaction<'_>>> {
        if self.db.is_autocommit() {
            Ok(Some(self.begin_immediate()?))
        } else {
            Ok(None)
        }
    }

    pub fn with_nosync<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        self.db.execute_batch("PRAGMA synchronous=NORMAL")?;
        let r = f();
        self.db.execute_batch("PRAGMA synchronous=FULL")?;
        r
    }

    pub fn wal_path(&self) -> PathBuf {
        let base = self.db.path().filter(|p| !p.is_empty()).map(PathBuf::from).unwrap_or_else(|| self.path.clone());
        let mut p = base.into_os_string();
        p.push("-wal");
        PathBuf::from(p)
    }

    pub fn in_transaction(&self) -> bool {
        !self.db.is_autocommit()
    }

    // ---------------- meta

    pub fn meta(&self, k: &str) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row("SELECT v FROM meta WHERE k=?", [k], |r| text_at(r, 0))
            .optional()?
            .flatten())
    }

    pub fn set_meta(&self, k: &str, v: &str, only_new: bool) -> Result<()> {
        let verb = if only_new {
            "INSERT OR IGNORE"
        } else {
            "INSERT OR REPLACE"
        };
        self.db
            .execute(&format!("{verb} INTO meta VALUES(?,?)"), params![k, v])?;
        Ok(())
    }

    pub fn del_meta(&self, k: &str) -> Result<()> {
        self.db.execute("DELETE FROM meta WHERE k=?", [k])?;
        Ok(())
    }

    pub fn halt(&self) -> Result<Option<String>> {
        self.meta(META_HALT)
    }

    pub fn is_halted(&self) -> Result<bool> {
        Ok(self.halt()?.is_some_and(|s| !s.is_empty()))
    }

    pub fn set_halt(&self, reason: &str) -> Result<()> {
        self.set_meta(META_HALT, reason, false)
    }

    pub fn latch_halt(&self, reason: &str) -> Result<bool> {
        if self.is_halted()? {
            return Ok(false);
        }
        self.set_halt(reason)?;
        Ok(true)
    }

    pub fn clear_halt(&self) -> Result<()> {
        self.del_meta(META_HALT)
    }

    pub fn mode(&self) -> Result<Option<String>> {
        self.meta(META_MODE)
    }

    pub fn fingerprint(&self) -> Result<Option<String>> {
        self.meta(META_FINGERPRINT)
    }

    // ---------------- events

    pub fn event(
        &self,
        intent: Option<&str>,
        kind: &str,
        data: &Value,
        at: Option<f64>,
    ) -> Result<()> {
        let at = finite("event at", at.unwrap_or_else(|| self.now()))?;
        self.db.execute(
            "INSERT INTO events(at,intent,kind,data) VALUES(?,?,?,?)",
            params![at, intent, kind, py_json_dumps(data)],
        )?;
        Ok(())
    }

    // ---------------- orders

    pub fn insert_order(&self, it: &Map<String, Value>, mode: &str) -> Result<()> {
        let intent = req_str(it, "intent")?;
        let ticker = req_str(it, "ticker")?;
        let side = req_str(it, "side")?;
        let tier = req_str(it, "tier")?;
        let action = req_str(it, "action")?;
        let ts = req_num(it, "ts")?;
        let shares = req_num(it, "shares")?;
        let limit = req_num(it, "limit")?;
        let cap = finite("cap", shares * (limit + fee_per_share(limit)))?;
        let cap_s = py_float_repr(py_round_n(cap, 4));
        let token = format!("{ticker}{}", if side == "Up" { ":yes" } else { ":no" });
        self.db.execute(
            "INSERT INTO orders(intent,market,token,created,day,status,quantity,price,cap,matched,charge,\
             decision,tier,outcome,action,mode) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            params![
                intent,
                ticker,
                token,
                ts,
                beijing_day(ts),
                "PREPARING",
                py_str(&it["shares"]),
                py_str(&it["limit"]),
                cap_s,
                "0",
                cap_s,
                py_json_dumps(&Value::Object(it.clone())),
                tier,
                side,
                action,
                mode,
            ],
        )?;
        Ok(())
    }

    pub fn update_order(
        &self,
        intent: &str,
        status: OrderStatus,
        fields: &[OrderSet],
    ) -> Result<()> {
        let status = status.as_str();
        for (i, f) in fields.iter().enumerate() {
            let col = f.field();
            if fields[..i].iter().any(|g| g.field() == col) {
                return Err(JournalError::BadInput(format!(
                    "update_order 字段重复: {}",
                    col.column()
                )));
            }
            f.check()?;
        }
        let sets: String = fields
            .iter()
            .map(|f| format!(",{}=?", f.field().column()))
            .collect();
        let mut vals: Vec<Option<String>> = Vec::with_capacity(fields.len() + 2);
        vals.push(Some(status.to_string()));
        for f in fields {
            vals.push(f.column_text());
        }
        vals.push(Some(intent.to_string()));
        let mut data = Map::new();
        for f in fields {
            data.insert(
                f.field().column().to_string(),
                Value::String(f.event_text()),
            );
        }
        let at = self.now();
        let tx = if self.db.is_autocommit() {
            Some(self.db.unchecked_transaction()?)
        } else {
            None
        };
        self.db.execute(
            &format!("UPDATE orders SET status=?{sets} WHERE intent=?"),
            rusqlite::params_from_iter(vals.iter()),
        )?;
        self.db.execute(
            "INSERT INTO events(at,intent,kind,data) VALUES(?,?,?,?)",
            params![at, intent, status, py_json_dumps(&Value::Object(data))],
        )?;
        if let Some(tx) = tx {
            tx.commit()?;
        }
        Ok(())
    }

    pub fn update_order_guarded(
        &self,
        intent: &str,
        expect_status: &[OrderStatus],
        max_matched: Option<f64>,
        status: OrderStatus,
        fields: &[OrderSet],
        audit: Option<(&str, &Value)>,
    ) -> Result<bool> {
        self.update_order_guarded_meta(
            intent,
            expect_status,
            max_matched,
            status,
            fields,
            audit,
            None,
        )
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub fn update_order_guarded_meta(
        &self,
        intent: &str,
        expect_status: &[OrderStatus],
        max_matched: Option<f64>,
        status: OrderStatus,
        fields: &[OrderSet],
        audit: Option<(&str, &Value)>,
        meta_edit: Option<(&str, &dyn Fn(Option<String>) -> Option<String>)>,
    ) -> Result<bool> {
        if expect_status.is_empty() {
            return Err(JournalError::BadInput(
                "update_order_guarded 没给期望状态".into(),
            ));
        }
        if let Some(m) = max_matched {
            finite("update_order_guarded max_matched", m)?;
        }
        let status = status.as_str();
        for (i, f) in fields.iter().enumerate() {
            let col = f.field();
            if fields[..i].iter().any(|g| g.field() == col) {
                return Err(JournalError::BadInput(format!(
                    "update_order 字段重复: {}",
                    col.column()
                )));
            }
            f.check()?;
        }
        let sets: String = fields
            .iter()
            .map(|f| format!(",{}=?", f.field().column()))
            .collect();
        let mut vals: Vec<Option<String>> =
            Vec::with_capacity(fields.len() + 2 + expect_status.len());
        vals.push(Some(status.to_string()));
        for f in fields {
            vals.push(f.column_text());
        }
        vals.push(Some(intent.to_string()));
        for st in expect_status {
            vals.push(Some(st.as_str().to_string()));
        }
        let qs = vec!["?"; expect_status.len()].join(",");
        let mut guard = format!(" AND status IN ({qs})");
        if let Some(m) = max_matched {
            guard.push_str(" AND CAST(COALESCE(matched, '0') AS REAL) <= ?");
            vals.push(Some(format!("{}", m + 1e-9)));
        }
        let mut data = Map::new();
        for f in fields {
            data.insert(
                f.field().column().to_string(),
                Value::String(f.event_text()),
            );
        }
        let at = self.now();
        let own = if !self.db.is_autocommit() {
            None
        } else if meta_edit.is_some() {
            Some(rusqlite::Transaction::new_unchecked(
                &self.db,
                rusqlite::TransactionBehavior::Immediate,
            )?)
        } else {
            Some(self.db.unchecked_transaction()?)
        };
        let tx = &self.db;
        let n = tx.execute(
            &format!("UPDATE orders SET status=?{sets} WHERE intent=?{guard}"),
            rusqlite::params_from_iter(vals.iter()),
        )?;
        if n == 0 {
            drop(own);
            return Ok(false);
        }
        if let Some((k, f)) = meta_edit {
            let old: Option<String> = tx
                .query_row("SELECT v FROM meta WHERE k=?", [k], |r| text_at(r, 0))
                .optional()?
                .flatten();
            match f(old) {
                Some(v) => {
                    tx.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", params![k, v])?;
                }
                None => {
                    tx.execute("DELETE FROM meta WHERE k=?", [k])?;
                }
            }
        }
        if let Some((kind, d)) = audit {
            tx.execute(
                "INSERT INTO events(at,intent,kind,data) VALUES(?,?,?,?)",
                params![at, intent, kind, py_json_dumps(d)],
            )?;
        }
        tx.execute(
            "INSERT INTO events(at,intent,kind,data) VALUES(?,?,?,?)",
            params![at, intent, status, py_json_dumps(&Value::Object(data))],
        )?;
        if let Some(own) = own {
            own.commit()?;
        }
        Ok(true)
    }

    pub fn correct_fee(&self, intent: &str, fee_text: &str, fee: f64) -> Result<usize> {
        let fee = finite("correct_fee fee", fee)?;
        match py_float_parse(fee_text) {
            Some(x) if x == fee => {}
            _ => {
                return Err(JournalError::BadInput(format!(
                    "correct_fee 费原文 {fee_text:?} 与数值 {fee} 不符"
                )))
            }
        }
        let n = self
            .db
            .execute(CORRECT_FEE_SQL, params![fee_text, fee, intent])?;
        Ok(n)
    }

    pub fn rows(&self) -> Result<Vec<OrderRow>> {
        self.rows_where("1=1", [])
    }

    pub fn rows_where<P: Params>(&self, where_sql: &str, args: P) -> Result<Vec<OrderRow>> {
        let mut st = self.db.prepare(&format!(
            "SELECT * FROM orders WHERE {where_sql} ORDER BY created,intent"
        ))?;
        let rows = st
            .query_map(args, OrderRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn rows_with_status(&self, statuses: &[&str]) -> Result<Vec<OrderRow>> {
        if statuses.is_empty() {
            return Ok(Vec::new());
        }
        let qs = vec!["?"; statuses.len()].join(",");
        self.rows_where(
            &format!("status IN ({qs})"),
            rusqlite::params_from_iter(statuses.iter()),
        )
    }

    pub fn active_rows(&self) -> Result<Vec<OrderRow>> {
        self.rows_with_status(&ACTIVE)
    }

    pub fn restore_view(&self) -> Result<RestoreView> {
        let settled: HashSet<String> = self.settled()?.into_iter().map(|s| s.market).collect();
        let mut v = RestoreView::default();
        for r in self.rows()? {
            if settled.contains(&r.market) {
                continue;
            }
            if r.is_active() {
                v.active.push(r.clone());
            }
            if r.matched_f64()? > 0.0 {
                v.filled.push(r.clone());
            }
            v.unsettled.push(r);
        }
        Ok(v)
    }

    // ---------------- fills

    pub fn add_fill(&self, trade_id: &str, order_id: Option<&str>, payload: &Value) -> Result<()> {
        self.db.execute(
            "INSERT OR IGNORE INTO fills VALUES(?,?,?)",
            params![trade_id, order_id, py_json_dumps(payload)],
        )?;
        Ok(())
    }

    // ---------------- settlements

    pub fn settle(
        &self,
        market: &str,
        close_ts: f64,
        result: &str,
        ev: &Value,
        pnl: f64,
        source: &str,
    ) -> Result<()> {
        let close_ts = finite("settle close_ts", close_ts)?;
        let pnl = finite("settle pnl", pnl)?;
        let ev_s = if ev.is_null() { None } else { Some(py_str(ev)) };
        self.db.execute(
            "INSERT OR REPLACE INTO settlements VALUES(?,?,?,?,?,?,?,?)",
            params![
                market,
                close_ts,
                beijing_day(close_ts),
                result,
                ev_s,
                py_float_repr(py_round_n(pnl, 6)),
                source,
                self.now(),
            ],
        )?;
        Ok(())
    }

    pub fn settled(&self) -> Result<Vec<SettlementRow>> {
        let mut st = self.db.prepare("SELECT * FROM settlements")?;
        let rows = st
            .query_map([], settlement_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn settlement(&self, market: &str) -> Result<Option<SettlementRow>> {
        Ok(self
            .db
            .query_row(
                "SELECT * FROM settlements WHERE market=?",
                [market],
                settlement_row,
            )
            .optional()?)
    }

    // ---------------- shadow legs

    pub fn add_shadow_leg(&self, market: &str, tier: &str, leg: &ShadowLeg) -> Result<()> {
        if let Some(at) = leg.at {
            finite("shadow leg at", at)?;
        }
        leg.shares.check("shadow leg shares")?;
        leg.matched.check("shadow leg matched")?;
        if let Some(p) = leg.price {
            p.check("shadow leg price")?;
        }
        leg.fee.check("shadow leg fee")?;
        let mut facts = Map::new();
        facts.insert(
            "side".into(),
            leg.side.clone().map(Value::String).unwrap_or(Value::Null),
        );
        facts.insert("at".into(), leg.at.map(Value::from).unwrap_or(Value::Null));
        facts.insert("shares".into(), leg.shares.to_value());
        facts.insert("matched".into(), leg.matched.to_value());
        facts.insert(
            "price".into(),
            leg.price.map(PyNum::to_value).unwrap_or(Value::Null),
        );
        facts.insert("fee".into(), leg.fee.to_value());
        for (k, v) in &leg.extra {
            if facts.contains_key(k) {
                return Err(JournalError::BadInput(format!(
                    "shadow leg extra 与固定键重名: {k}"
                )));
            }
            facts.insert(k.clone(), v.clone());
        }
        self.db.execute(
            "INSERT OR IGNORE INTO shadow_legs(market,tier,side,at,shares,matched,price,fee,facts) \
             VALUES(?,?,?,?,?,?,?,?,?)",
            params![
                market,
                tier,
                leg.side,
                leg.at,
                leg.shares.py_str(),
                leg.matched.py_str(),
                leg.price.map(PyNum::py_str),
                leg.fee.py_str(),
                py_json_dumps(&Value::Object(facts)),
            ],
        )?;
        Ok(())
    }

    pub fn settle_shadow_leg(
        &self,
        market: &str,
        tier: &str,
        result: &str,
        pnl: f64,
    ) -> Result<()> {
        let pnl = finite("settle_shadow_leg pnl", pnl)?;
        self.db.execute(
            "UPDATE shadow_legs SET result=?, pnl=? WHERE market=? AND tier=?",
            params![result, py_float_repr(py_round_n(pnl, 6)), market, tier],
        )?;
        Ok(())
    }

    // ---------------- reads used by tests / reconcile

    pub fn events(&self) -> Result<Vec<EventRow>> {
        let mut st = self
            .db
            .prepare("SELECT seq,at,intent,kind,data FROM events ORDER BY seq")?;
        let rows = st
            .query_map([], |r| {
                Ok(EventRow {
                    seq: r.get(0)?,
                    at: real_at(r, 1)?.unwrap_or(0.0),
                    intent: text_at(r, 2)?,
                    kind: text_at(r, 3)?.unwrap_or_default(),
                    data: text_at(r, 4)?.unwrap_or_default(),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn close(self) -> Result<()> {
        self.db.close().map_err(|(_, e)| JournalError::Sqlite(e))
    }
}

fn req_str<'a>(it: &'a Map<String, Value>, k: &str) -> Result<&'a str> {
    it.get(k)
        .and_then(Value::as_str)
        .ok_or_else(|| JournalError::BadInput(format!("下单意图缺字符串字段 {k}")))
}

fn req_num(it: &Map<String, Value>, k: &str) -> Result<f64> {
    let x = it
        .get(k)
        .and_then(Value::as_f64)
        .ok_or_else(|| JournalError::BadInput(format!("下单意图缺数值字段 {k}")))?;
    finite(k, x)
}

fn finite(what: &str, x: f64) -> Result<f64> {
    if x.is_finite() {
        Ok(x)
    } else {
        Err(JournalError::BadInput(format!("{what} 不是有限数: {x}")))
    }
}

fn py_float_parse(s: &str) -> Option<f64> {
    s.trim().parse().ok()
}

fn settlement_row(r: &Row<'_>) -> rusqlite::Result<SettlementRow> {
    Ok(SettlementRow {
        market: text(r, "market")?.unwrap_or_default(),
        close_ts: real(r, "close_ts")?,
        day: text(r, "day")?,
        result: text(r, "result")?,
        expiration_value: text(r, "expiration_value")?,
        pnl: text(r, "pnl")?,
        source: text(r, "source")?,
        at: real(r, "at")?,
    })
}

fn check_columns(db: &Connection) -> Result<()> {
    for (table, cols) in TABLE_COLUMNS {
        let mut st = db.prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))?;
        let have: HashSet<String> = st
            .query_map([], |r| {
                r.get::<_, String>(0).map(|s| s.to_ascii_lowercase())
            })?
            .collect::<rusqlite::Result<_>>()?;
        let missing: Vec<&str> = cols
            .iter()
            .copied()
            .filter(|c| !have.contains(*c))
            .collect();
        if !missing.is_empty() {
            return Err(JournalError::SchemaMismatch(format!(
                "{table} 缺列 {}",
                missing.join(",")
            )));
        }
    }
    Ok(())
}

fn text_at(r: &Row<'_>, i: usize) -> rusqlite::Result<Option<String>> {
    Ok(match r.get_ref(i)? {
        ValueRef::Null => None,
        ValueRef::Text(t) => Some(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Integer(n) => Some(n.to_string()),
        ValueRef::Real(x) => Some(py_float_repr(x)),
        ValueRef::Blob(b) => Some(String::from_utf8_lossy(b).into_owned()),
    })
}

fn text(r: &Row<'_>, col: &str) -> rusqlite::Result<Option<String>> {
    text_at(r, r.as_ref().column_index(col)?)
}

fn real_at(r: &Row<'_>, i: usize) -> rusqlite::Result<Option<f64>> {
    Ok(match r.get_ref(i)? {
        ValueRef::Null => None,
        ValueRef::Integer(n) => Some(n as f64),
        ValueRef::Real(x) => Some(x),
        ValueRef::Text(t) => std::str::from_utf8(t).ok().and_then(|s| s.parse().ok()),
        ValueRef::Blob(_) => None,
    })
}

fn real(r: &Row<'_>, col: &str) -> rusqlite::Result<Option<f64>> {
    real_at(r, r.as_ref().column_index(col)?)
}

#[cfg(test)]
mod tests;

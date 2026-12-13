//! The order ledger: one sqlite file (WAL) per account and mode.
//!
//! Everything the bot must not forget lives here: orders, fills, settlements, an append-only event log and
//! the halt latch. Both venues write through this crate, so the rules below hold for both:
//!
//! - an order row is committed and fsynced by [`Ledger::insert_order`] before the caller may send it, and an
//!   intent id can be inserted only once;
//! - a finished order never goes back in flight, and a late answer cannot overwrite a finished one
//!   ([`Ledger::update_order`] returns `false`);
//! - every change to an order is committed together with the event that explains it;
//! - the halt latch survives restarts and cannot be cleared while an order is unresolved.
//!
//! Days are UTC days. Money is dollars, sizes are contracts.

mod model;
mod operator;
mod settle;

pub use model::{
    EventRow, Fill, JournalError, OpenMarket, OrderRow, OrderStatus, Resolution, Result, Settle,
    SettlementRow,
};
pub use operator::Manual;

use market::{Account, Action, OrderIntent, Position, Side};
use model::{event_row, finite};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Params};
use serde_json::{json, Value};
use std::fs::File;
use std::path::{Path, PathBuf};

const SCHEMA_VERSION: i64 = 1;

const SCHEMA: &str = "
CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
CREATE TABLE orders(
  intent TEXT PRIMARY KEY, market TEXT NOT NULL, asset TEXT NOT NULL, side TEXT NOT NULL, action TEXT NOT NULL,
  rule TEXT NOT NULL, created REAL NOT NULL, close_ts INTEGER NOT NULL, status TEXT NOT NULL,
  order_id TEXT UNIQUE, shares REAL NOT NULL, limit_px REAL NOT NULL, cap REAL NOT NULL,
  matched REAL NOT NULL DEFAULT 0, avg_px REAL, fee REAL NOT NULL DEFAULT 0,
  mismatch TEXT, decision TEXT NOT NULL);
CREATE INDEX orders_market ON orders(market);
CREATE INDEX orders_status ON orders(status);
CREATE INDEX orders_created ON orders(created);
CREATE TABLE events(seq INTEGER PRIMARY KEY, at REAL NOT NULL, intent TEXT, kind TEXT NOT NULL, data TEXT NOT NULL);
CREATE INDEX events_intent ON events(intent);
CREATE TABLE fills(trade_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, payload TEXT NOT NULL);
CREATE INDEX fills_order ON fills(order_id);
CREATE TABLE settlements(market TEXT PRIMARY KEY, close_ts INTEGER NOT NULL, result TEXT NOT NULL, up_payout REAL,
  pnl REAL NOT NULL, at REAL NOT NULL);
";

/// SQL list of the states in which an order can still change at the exchange.
const ACTIVE_SQL: &str = "('SUBMITTING','UNKNOWN','OPEN')";

const META_HALT: &str = "halt";
const META_FINGERPRINT: &str = "fingerprint";
const META_ERR_STREAK: &str = "order_error_streak";

type Clock = Box<dyn Fn() -> f64 + Send>;

pub struct Ledger {
    db: Connection,
    path: PathBuf,
    clock: Clock,
    /// Held for the life of the handle; the lock goes away with the file descriptor.
    _owner: Option<File>,
}

impl Ledger {
    /// Open (or create) the ledger as the process that trades on it. Only one such process may exist: a
    /// second one would mistake the first one's in-flight orders for leftovers of a crash.
    ///
    /// `fingerprint` names what the ledger belongs to (venue, mode, account, whatever the caller wants to
    /// keep apart). It is stored on first use; opening with a different one fails, so paper and live, or two
    /// accounts, cannot end up in one file.
    pub fn open(path: impl AsRef<Path>, fingerprint: &str) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let owner = lock_owner(&path)?;
        let db = Connection::open(&path)?;
        let _: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        let me = Self::with_connection(db, path, Some(owner))?;
        me.atomic(|| {
            if me.schema_version()? == 0 {
                me.db
                    .execute_batch(&format!("{SCHEMA} PRAGMA user_version={SCHEMA_VERSION};"))?;
            }
            me.check_schema()?;
            match me.meta(META_FINGERPRINT)? {
                None => me.set_meta(META_FINGERPRINT, fingerprint),
                Some(stored) if stored == fingerprint => Ok(()),
                Some(stored) => Err(JournalError::FingerprintMismatch {
                    path: me.path.clone(),
                    stored,
                    current: fingerprint.to_string(),
                }),
            }
        })?;
        Ok(me)
    }

    /// Open an existing ledger next to a possibly running bot, for operator commands: no owner lock, nothing
    /// is created. Do not trade through a handle opened this way.
    pub fn attach(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let me = Self::with_connection(Connection::open_with_flags(&path, flags)?, path, None)?;
        me.check_schema()?;
        Ok(me)
    }

    fn with_connection(db: Connection, path: PathBuf, owner: Option<File>) -> Result<Self> {
        // FULL makes every commit wait for the disk, which is what "durable before send" means.
        db.execute_batch("PRAGMA synchronous=FULL")?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(Ledger {
            db,
            path,
            clock: Box::new(wall_clock),
            _owner: owner,
        })
    }

    fn schema_version(&self) -> Result<i64> {
        Ok(self.db.query_row("PRAGMA user_version", [], |r| r.get(0))?)
    }

    fn check_schema(&self) -> Result<()> {
        match self.schema_version()? {
            SCHEMA_VERSION => Ok(()),
            v => Err(JournalError::Schema(format!(
                "{} has schema version {v}, this build needs {SCHEMA_VERSION}",
                self.path.display()
            ))),
        }
    }

    /// Replace the clock that stamps events. Tests use it.
    pub fn set_clock(&mut self, clock: impl Fn() -> f64 + Send + 'static) {
        self.clock = Box::new(clock);
    }

    pub fn now(&self) -> f64 {
        (self.clock)()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Run several writes as one commit. The write lock is taken first, so whatever `f` reads cannot change
    /// under it. An error rolls everything back. Every write method can be called inside; a nested call
    /// joins the outer transaction, so an error from it must be passed on, not swallowed.
    pub fn atomic<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        if !self.db.is_autocommit() {
            return f();
        }
        let tx = rusqlite::Transaction::new_unchecked(
            &self.db,
            rusqlite::TransactionBehavior::Immediate,
        )?;
        let out = f()?;
        tx.commit()?;
        Ok(out)
    }

    // ---------------------------------------------------------------- meta and events

    pub fn meta(&self, k: &str) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row("SELECT v FROM meta WHERE k=?", [k], |r| r.get(0))
            .optional()?)
    }

    pub fn set_meta(&self, k: &str, v: &str) -> Result<()> {
        self.db
            .execute("INSERT OR REPLACE INTO meta VALUES(?,?)", [k, v])?;
        Ok(())
    }

    pub fn del_meta(&self, k: &str) -> Result<()> {
        self.db.execute("DELETE FROM meta WHERE k=?", [k])?;
        Ok(())
    }

    pub fn event(&self, intent: Option<&str>, kind: &str, data: &Value) -> Result<()> {
        self.db.execute(
            "INSERT INTO events(at,intent,kind,data) VALUES(?,?,?,?)",
            params![self.now(), intent, kind, data.to_string()],
        )?;
        Ok(())
    }

    /// The whole event log, oldest first.
    pub fn events(&self) -> Result<Vec<EventRow>> {
        self.events_where("1=1", [])
    }

    /// The last `n` events, oldest first.
    pub fn recent_events(&self, n: u32) -> Result<Vec<EventRow>> {
        self.events_where("seq > (SELECT COALESCE(MAX(seq),0) FROM events) - ?", [n])
    }

    pub fn has_event(&self, intent: &str, kind: &str) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE intent=? AND kind=?)",
            [intent, kind],
            |r| r.get(0),
        )?)
    }

    fn events_where<P: Params>(&self, cond: &str, args: P) -> Result<Vec<EventRow>> {
        let mut st = self.db.prepare(&format!(
            "SELECT seq,at,intent,kind,data FROM events WHERE {cond} ORDER BY seq"
        ))?;
        let rows = st.query_map(args, event_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    // ---------------------------------------------------------------- halt latch

    /// The stop reason, if trading is halted.
    pub fn halt(&self) -> Result<Option<String>> {
        self.meta(META_HALT)
    }

    /// Halt trading. The first reason is kept; returns whether this call set it. `data` goes into the event.
    pub fn latch_halt(&self, reason: &str, data: Value) -> Result<bool> {
        self.atomic(|| {
            if self.halt()?.is_some() {
                return Ok(false);
            }
            let reason = if reason.is_empty() {
                "unspecified"
            } else {
                reason
            };
            self.set_meta(META_HALT, reason)?;
            self.event(None, "halt", &json!({"reason": reason, "detail": data}))?;
            Ok(true)
        })
    }

    /// Count consecutive failed orders and halt at `halt_after`. A good order resets the count. The count is
    /// stored, so restarting does not hide a failing account. Returns the streak.
    pub fn note_order_result(&self, ok: bool, halt_after: u32) -> Result<u32> {
        self.atomic(|| {
            if ok {
                self.del_meta(META_ERR_STREAK)?;
                return Ok(0);
            }
            let n = 1 + self
                .meta(META_ERR_STREAK)?
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(0);
            self.set_meta(META_ERR_STREAK, &n.to_string())?;
            if n >= halt_after {
                self.latch_halt("order_errors", json!({"in_a_row": n}))?;
            }
            Ok(n)
        })
    }

    // ---------------------------------------------------------------- orders

    /// Record an order as `SUBMITTING` and wait for the disk. Only after this returns `Ok` may the order be
    /// sent. An id that is already in the ledger gives [`JournalError::Duplicate`]: it must not be sent again.
    ///
    /// `cap` is the most the order can cost including fees; it counts as exposure until the order is final. A
    /// sell only brings money in, so its cap is 0.
    ///
    /// A sell larger than the contracts held (less what other sells in flight may take) is
    /// [`JournalError::Refused`]: it would open a short position, whose loss nothing here accounts for.
    pub fn insert_order(&self, it: &OrderIntent, cap: f64) -> Result<()> {
        finite("ts", it.ts)?;
        finite("limit", it.limit)?;
        if finite("cap", cap)? < 0.0 {
            return Err(JournalError::BadInput(format!("cap {cap} is negative")));
        }
        if it.id.is_empty() || it.market.is_empty() || it.shares == 0 {
            return Err(JournalError::BadInput(
                "an order needs an id, a market and at least one contract".into(),
            ));
        }
        let decision = serde_json::to_string(it)
            .map_err(|e| JournalError::BadInput(format!("intent is not serializable: {e}")))?;
        self.atomic(|| {
            let n = self.db.execute(
                "INSERT INTO orders(intent,market,asset,side,action,rule,created,close_ts,status,shares,limit_px,cap,decision) \
                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(intent) DO NOTHING",
                params![
                    it.id,
                    it.market,
                    it.asset,
                    it.side.as_str(),
                    model::action_str(it.action),
                    it.rule,
                    it.ts,
                    it.close_ts,
                    OrderStatus::Submitting.as_str(),
                    it.shares,
                    it.limit,
                    cap,
                    decision,
                ],
            )?;
            if n == 0 {
                return Err(JournalError::Duplicate(it.id.clone()));
            }
            if it.action == Action::Sell {
                // This order is already in the table, so its own size is part of what is being sold.
                let left = self.sellable(&it.market, it.side)?;
                if left < -1e-9 {
                    return Err(JournalError::Refused(format!(
                        "selling {} {} but only {} can be sold",
                        it.shares,
                        it.side.as_str(),
                        left + f64::from(it.shares)
                    )));
                }
            }
            self.event(Some(&it.id), "submitting", &json!({"cap": cap}))
        })
    }

    /// Move an in-flight order on, and log `kind` / `data` in the same commit. `None` leaves the stored
    /// order id or fill as it is.
    ///
    /// Returns `false` and writes nothing when the order is already final (for example an operator resolved
    /// it while a request was on the wire).
    pub fn update_order(
        &self,
        intent: &str,
        status: OrderStatus,
        order_id: Option<&str>,
        fill: Option<Fill>,
        kind: &str,
        data: &Value,
    ) -> Result<bool> {
        if let Some(f) = &fill {
            f.check()?;
        }
        self.atomic(|| {
            let n = self.db.execute(
                &format!(
                    "UPDATE orders SET status=?2, order_id=COALESCE(?3,order_id), matched=COALESCE(?4,matched), \
                     avg_px=COALESCE(?5,avg_px), fee=COALESCE(?6,fee) WHERE intent=?1 AND status IN {ACTIVE_SQL}"
                ),
                params![
                    intent,
                    status.as_str(),
                    order_id,
                    fill.map(|f| f.shares),
                    fill.and_then(|f| f.price()),
                    fill.map(|f| f.fee),
                ],
            )?;
            if n == 0 {
                return match self.order(intent)? {
                    Some(_) => Ok(false),
                    None => Err(JournalError::BadInput(format!("no order {intent}"))),
                };
            }
            self.event(Some(intent), kind, data)?;
            Ok(true)
        })
    }

    /// Replace the fill of an order with better numbers from the exchange (the exact fee, usually) without
    /// touching its status. If the market is already settled its profit is recomputed in the same commit.
    pub fn amend_fill(&self, intent: &str, fill: Fill, kind: &str, data: &Value) -> Result<()> {
        fill.check()?;
        self.atomic(|| {
            let Some(row) = self.order(intent)? else {
                return Err(JournalError::BadInput(format!("no order {intent}")));
            };
            self.db.execute(
                "UPDATE orders SET matched=?, avg_px=?, fee=? WHERE intent=?",
                params![fill.shares, fill.price(), fill.fee, intent],
            )?;
            self.event(Some(intent), kind, data)?;
            self.recompute_settlement(&row.market)
        })
    }

    /// The exchange reports a different filled size than the ledger for a finished order. Remember it on the
    /// order and halt: exposure and profit are computed from the ledger, so trading on is not safe until an
    /// operator states the right numbers with [`Ledger::resolve_order`].
    pub fn flag_mismatch(&self, intent: &str, exchange_shares: f64, data: Value) -> Result<()> {
        self.atomic(|| {
            let text = json!({"exchange_shares": exchange_shares, "detail": data}).to_string();
            let n = self.db.execute(
                "UPDATE orders SET mismatch=? WHERE intent=?",
                [text.as_str(), intent],
            )?;
            if n == 0 {
                return Err(JournalError::BadInput(format!("no order {intent}")));
            }
            self.event(
                Some(intent),
                "fill_mismatch",
                &json!({"exchange_shares": exchange_shares, "detail": data}),
            )?;
            self.latch_halt("fill_mismatch", json!({"intent": intent}))?;
            Ok(())
        })
    }

    pub fn order(&self, intent: &str) -> Result<Option<OrderRow>> {
        Ok(self.orders_where("intent=?", [intent])?.pop())
    }

    /// Every order, oldest first.
    pub fn orders(&self) -> Result<Vec<OrderRow>> {
        self.orders_where("1=1", [])
    }

    /// Orders that can still change at the exchange. After a restart these are what `recover` must chase.
    pub fn active_orders(&self) -> Result<Vec<OrderRow>> {
        self.orders_where(&format!("status IN {ACTIVE_SQL}"), [])
    }

    /// Finished orders whose size the exchange disputes.
    pub fn mismatched_orders(&self) -> Result<Vec<OrderRow>> {
        self.orders_where("mismatch IS NOT NULL", [])
    }

    pub fn orders_of_market(&self, market: &str) -> Result<Vec<OrderRow>> {
        self.orders_where("market=?", [market])
    }

    fn orders_where<P: Params>(&self, cond: &str, args: P) -> Result<Vec<OrderRow>> {
        let mut st = self.db.prepare(&format!(
            "SELECT * FROM orders WHERE {cond} ORDER BY created,intent"
        ))?;
        let rows = st.query_map(args, OrderRow::from_row)?;
        rows.map(|r| r?).collect()
    }

    // ---------------------------------------------------------------- fills

    /// Keep one raw trade report. Returns `false` if this trade id was already stored.
    pub fn add_fill(&self, trade_id: &str, order_id: &str, payload: &Value) -> Result<bool> {
        let n = self.db.execute(
            "INSERT OR IGNORE INTO fills VALUES(?,?,?)",
            [trade_id, order_id, payload.to_string().as_str()],
        )?;
        Ok(n == 1)
    }

    /// Raw trade reports of one exchange order, in insertion order.
    pub fn fills(&self, order_id: &str) -> Result<Vec<Value>> {
        let mut st = self
            .db
            .prepare("SELECT payload FROM fills WHERE order_id=? ORDER BY rowid")?;
        let rows = st.query_map([order_id], |r| r.get::<_, String>(0))?;
        rows.map(|r| {
            serde_json::from_str(&r?)
                .map_err(|e| JournalError::BadInput(format!("stored fill is not JSON: {e}")))
        })
        .collect()
    }

    // ---------------------------------------------------------------- what the risk layer reads

    /// Contracts and money of one market, over the orders whose rule starts with `rule_prefix` (empty: all).
    pub fn position(&self, market: &str, rule_prefix: &str) -> Result<Position> {
        let held = "COALESCE(SUM(CASE WHEN side=?3 THEN CASE action WHEN 'buy' THEN matched ELSE -matched END END),0.0)";
        Ok(self.db.query_row(
            &format!(
                "SELECT {held}, {}, COALESCE(SUM(CASE WHEN action<>'buy' THEN 0.0 WHEN status IN {ACTIVE_SQL} \
                 THEN cap ELSE matched*COALESCE(avg_px,limit_px)+fee END),0.0), \
                 COALESCE(SUM(status IN {ACTIVE_SQL}),0), COALESCE(MAX(created),0.0) \
                 FROM orders WHERE market=?1 AND substr(rule,1,length(?2))=?2",
                held.replace("?3", "?4")
            ),
            [market, rule_prefix, Side::Up.as_str(), Side::Down.as_str()],
            |r| {
                Ok(Position {
                    up: r.get(0)?,
                    down: r.get(1)?,
                    spent_usd: r.get(2)?,
                    open_orders: r.get(3)?,
                    last_order_ts: r.get(4)?,
                })
            },
        )?)
    }

    /// Contracts confirmed bought, minus those sold and those that sells in flight may still take.
    fn sellable(&self, market: &str, side: Side) -> Result<f64> {
        Ok(self.db.query_row(
            &format!(
                "SELECT COALESCE(SUM(CASE WHEN action='buy' THEN matched WHEN status IN {ACTIVE_SQL} THEN -shares \
                 ELSE -matched END),0.0) FROM orders WHERE market=? AND side=?"
            ),
            [market, side.as_str()],
            |r| r.get(0),
        )?)
    }

    /// Money and order counts at `now` (Unix seconds), straight from the tables.
    ///
    /// Exposure per unsettled market is the cash paid minus the cash received from sells, never below zero:
    /// that is the most the market can still lose. An order in flight counts with its full cap instead.
    pub fn account(&self, now: f64) -> Result<Account> {
        let day = (finite("now", now)? / 86_400.0).floor() * 86_400.0;
        let one = |sql: &str| -> Result<f64> { Ok(self.db.query_row(sql, [], |r| r.get(0))?) };
        let held = one(&format!(
            "SELECT COALESCE(SUM(MAX(net,0.0)),0.0) FROM (SELECT SUM(CASE action WHEN 'buy' THEN 1 ELSE -1 END \
             * matched * COALESCE(avg_px,limit_px) + fee) AS net FROM orders WHERE matched>0 \
             AND status NOT IN {ACTIVE_SQL} AND market NOT IN (SELECT market FROM settlements) GROUP BY market)"
        ))?;
        let flying = one(&format!(
            "SELECT COALESCE(SUM(cap),0.0) FROM orders WHERE status IN {ACTIVE_SQL}"
        ))?;
        let (day_pnl, total_pnl) = self.db.query_row(
            "SELECT COALESCE(SUM(CASE WHEN close_ts>=?1 AND close_ts<?1+86400 THEN pnl ELSE 0.0 END),0.0), \
             COALESCE(SUM(pnl),0.0) FROM settlements",
            [day],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let (day_orders, unknown) = self.db.query_row(
            &format!(
                "SELECT (SELECT COUNT(*) FROM orders WHERE created>=?1 AND created<?1+86400), \
                 (SELECT COUNT(*) FROM orders WHERE status IN {ACTIVE_SQL})"
            ),
            [day],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(Account {
            exposure_usd: held + flying,
            day_pnl,
            total_pnl,
            day_orders,
            unknown,
            halted: self.halt()?,
        })
    }
}

fn wall_clock() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Take the "one trading process per ledger" lock on `<ledger>.lock`. The kernel drops it when the process
/// dies, so a crash leaves nothing to clean up.
fn lock_owner(ledger: &Path) -> Result<File> {
    let mut p = ledger.as_os_str().to_owned();
    p.push(".lock");
    let f = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&p)?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor belongs to `f`, which outlives the call.
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(JournalError::Locked(ledger.to_path_buf()));
        }
    }
    Ok(f)
}

#[cfg(test)]
mod tests;

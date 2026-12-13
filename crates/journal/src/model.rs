//! Row types and errors.

use market::{Action, Side};
use rusqlite::Row;
use std::fmt;
use std::path::PathBuf;

#[derive(Debug)]
pub enum JournalError {
    /// The ledger belongs to another configuration. Use a separate file per venue, mode and account.
    FingerprintMismatch {
        path: PathBuf,
        stored: String,
        current: String,
    },
    /// Another process is trading on this ledger.
    Locked(PathBuf),
    Schema(String),
    /// This intent id is already recorded, so it may already have been sent.
    Duplicate(String),
    /// An operator command that is not allowed in the current state.
    Refused(String),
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
                "ledger {} belongs to configuration {stored:?}, not {current:?}; use another ledger file",
                path.display()
            ),
            JournalError::Locked(p) => {
                write!(f, "ledger {} is in use by another process", p.display())
            }
            JournalError::Schema(m) => write!(f, "ledger schema: {m}"),
            JournalError::Duplicate(i) => write!(f, "order {i} is already in the ledger"),
            JournalError::Refused(m) => write!(f, "refused: {m}"),
            JournalError::BadInput(m) => write!(f, "bad ledger input: {m}"),
            JournalError::Sqlite(e) => write!(f, "sqlite: {e}"),
            JournalError::Io(e) => write!(f, "ledger file: {e}"),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderStatus {
    /// Recorded; the request may or may not have left the machine.
    Submitting,
    /// The exchange may or may not have it.
    Unknown,
    /// The exchange has it and part of it is still working.
    Open,
    /// Final, fully matched.
    Filled,
    /// Final, matched less than asked (possibly nothing).
    Cancelled,
    /// Final, never accepted.
    Rejected,
}

impl OrderStatus {
    pub const ALL: [OrderStatus; 6] = [
        OrderStatus::Submitting,
        OrderStatus::Unknown,
        OrderStatus::Open,
        OrderStatus::Filled,
        OrderStatus::Cancelled,
        OrderStatus::Rejected,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            OrderStatus::Submitting => "SUBMITTING",
            OrderStatus::Unknown => "UNKNOWN",
            OrderStatus::Open => "OPEN",
            OrderStatus::Filled => "FILLED",
            OrderStatus::Cancelled => "CANCELLED",
            OrderStatus::Rejected => "REJECTED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|x| x.as_str() == s)
    }

    /// Can still change at the exchange.
    pub fn is_active(self) -> bool {
        matches!(
            self,
            OrderStatus::Submitting | OrderStatus::Unknown | OrderStatus::Open
        )
    }
}

/// What an order matched: size, average price of the order's own side, total fee.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Fill {
    pub shares: f64,
    pub avg_px: f64,
    pub fee: f64,
}

impl Fill {
    /// An order that matched nothing has no price.
    pub(crate) fn price(&self) -> Option<f64> {
        (self.shares > 0.0).then_some(self.avg_px)
    }

    pub(crate) fn check(&self) -> Result<()> {
        finite("matched size", self.shares)?;
        finite("average price", self.avg_px)?;
        finite("fee", self.fee)?;
        if self.shares < 0.0 || !(0.0..=1.0).contains(&self.avg_px) {
            return Err(JournalError::BadInput(format!("impossible fill {self:?}")));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderRow {
    pub intent: String,
    pub market: String,
    pub asset: String,
    pub side: Side,
    pub action: Action,
    pub rule: String,
    /// Decision time, Unix seconds.
    pub created: f64,
    pub close_ts: i64,
    pub status: OrderStatus,
    /// The exchange's id, once known.
    pub order_id: Option<String>,
    pub shares: f64,
    pub limit: f64,
    /// Most the order can cost, fees included.
    pub cap: f64,
    pub matched: f64,
    pub avg_px: Option<f64>,
    pub fee: f64,
    /// Set while the exchange disputes `matched`.
    pub mismatch: Option<String>,
    /// The original intent as JSON.
    pub decision: String,
}

impl OrderRow {
    pub fn is_active(&self) -> bool {
        self.status.is_active()
    }

    pub fn fill(&self) -> Fill {
        Fill {
            shares: self.matched,
            avg_px: self.avg_px.unwrap_or(0.0),
            fee: self.fee,
        }
    }

    /// The outer error is sqlite's, the inner one is a value this build cannot read.
    pub(crate) fn from_row(r: &Row<'_>) -> rusqlite::Result<Result<Self>> {
        let intent: String = r.get("intent")?;
        let unreadable = |what: &str, v: &str| {
            Err(JournalError::BadInput(format!(
                "order {intent}: unreadable {what} {v:?}"
            )))
        };
        let side: String = r.get("side")?;
        let action: String = r.get("action")?;
        let status: String = r.get("status")?;
        let Some(side) = [Side::Up, Side::Down]
            .into_iter()
            .find(|s| s.as_str() == side)
        else {
            return Ok(unreadable("side", &side));
        };
        let Some(action) = [Action::Buy, Action::Sell]
            .into_iter()
            .find(|a| action_str(*a) == action)
        else {
            return Ok(unreadable("action", &action));
        };
        let Some(status) = OrderStatus::parse(&status) else {
            return Ok(unreadable("status", &status));
        };
        Ok(Ok(OrderRow {
            market: r.get("market")?,
            asset: r.get("asset")?,
            side,
            action,
            rule: r.get("rule")?,
            created: r.get("created")?,
            close_ts: r.get("close_ts")?,
            status,
            order_id: r.get("order_id")?,
            shares: r.get("shares")?,
            limit: r.get("limit_px")?,
            cap: r.get("cap")?,
            matched: r.get("matched")?,
            avg_px: r.get("avg_px")?,
            fee: r.get("fee")?,
            mismatch: r.get("mismatch")?,
            decision: r.get("decision")?,
            intent,
        }))
    }
}

pub(crate) fn action_str(a: Action) -> &'static str {
    match a {
        Action::Buy => "buy",
        Action::Sell => "sell",
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventRow {
    pub seq: i64,
    pub at: f64,
    pub intent: Option<String>,
    pub kind: String,
    /// JSON text.
    pub data: String,
}

pub(crate) fn event_row(r: &Row<'_>) -> rusqlite::Result<EventRow> {
    Ok(EventRow {
        seq: r.get(0)?,
        at: r.get(1)?,
        intent: r.get(2)?,
        kind: r.get(3)?,
        data: r.get(4)?,
    })
}

/// How a market ended.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Resolution {
    /// The winning side pays $1 per contract.
    Win(Side),
    /// `Up` pays this many dollars per contract and `Down` the rest (0.5 for a tie split evenly).
    Split(f64),
    /// Cancelled market: every trade is refunded, fees included, so the profit is zero.
    Void,
}

impl Resolution {
    pub fn as_str(self) -> &'static str {
        match self {
            Resolution::Win(s) => s.as_str(),
            Resolution::Split(_) => "split",
            Resolution::Void => "void",
        }
    }

    /// Payout of one `Up` contract; `None` means refund.
    pub(crate) fn up_payout(self) -> Option<f64> {
        match self {
            Resolution::Win(Side::Up) => Some(1.0),
            Resolution::Win(Side::Down) => Some(0.0),
            Resolution::Split(p) => Some(p),
            Resolution::Void => None,
        }
    }
}

/// What [`crate::Ledger::settle_market`] did.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Settle {
    Settled {
        pnl: f64,
    },
    /// An order of this market is still in flight; ask again once it is final.
    OrdersInFlight,
    /// Nothing was ever matched here, so there is nothing to record.
    NoPosition,
    /// Recorded earlier; nothing was changed.
    AlreadySettled,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SettlementRow {
    pub market: String,
    pub close_ts: i64,
    /// `up`, `down`, `split` or `void`.
    pub result: String,
    pub pnl: f64,
    pub at: f64,
}

/// A market that still holds contracts or orders.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenMarket {
    pub market: String,
    pub close_ts: i64,
}

pub(crate) fn finite(what: &str, x: f64) -> Result<f64> {
    if x.is_finite() {
        Ok(x)
    } else {
        Err(JournalError::BadInput(format!("{what} is not finite: {x}")))
    }
}

//! Turning a market result into profit.

use crate::model::{finite, OpenMarket, OrderRow, Resolution, Result, Settle, SettlementRow};
use crate::{JournalError, Ledger, ACTIVE_SQL};
use market::{Action, Side};
use rusqlite::{params, OptionalExtension};
use serde_json::json;

impl Ledger {
    /// Markets that are not settled and still hold contracts or orders in flight, oldest close first. This
    /// is the settlement work list; it needs no memory, so it is right after a restart too.
    pub fn open_markets(&self) -> Result<Vec<OpenMarket>> {
        let mut st = self.db.prepare(&format!(
            "SELECT market, MAX(close_ts) FROM orders WHERE (matched>0 OR status IN {ACTIVE_SQL}) \
             AND market NOT IN (SELECT market FROM settlements) GROUP BY market ORDER BY 2,1"
        ))?;
        let rows = st.query_map([], |r| {
            Ok(OpenMarket {
                market: r.get(0)?,
                close_ts: r.get(1)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Book the result of one market. Profit = payout of the contracts held − cash paid + cash received −
    /// fees, over every matched order of the market. A market is settled at most once.
    pub fn settle_market(&self, market: &str, res: Resolution) -> Result<Settle> {
        if let Some(p) = res.up_payout() {
            if !(0.0..=1.0).contains(&finite("payout", p)?) {
                return Err(JournalError::BadInput(format!(
                    "payout {p} is outside [0, 1]"
                )));
            }
        }
        self.atomic(|| {
            if self.settlement(market)?.is_some() {
                return Ok(Settle::AlreadySettled);
            }
            let rows = self.orders_of_market(market)?;
            if rows.iter().any(OrderRow::is_active) {
                return Ok(Settle::OrdersInFlight);
            }
            let Some(last) = rows.iter().rev().find(|r| r.matched > 0.0) else {
                return Ok(Settle::NoPosition);
            };
            let pnl = market_pnl(&rows, res.up_payout())?;
            self.db.execute(
                "INSERT INTO settlements(market,close_ts,result,up_payout,pnl,at) VALUES(?,?,?,?,?,?)",
                params![
                    market,
                    last.close_ts,
                    res.as_str(),
                    res.up_payout(),
                    pnl,
                    self.now()
                ],
            )?;
            self.event(
                None,
                "settled",
                &json!({"market": market, "result": res.as_str(), "up_payout": res.up_payout(), "pnl": pnl}),
            )?;
            Ok(Settle::Settled { pnl })
        })
    }

    /// Called after a fill changed: keep the booked profit of an already settled market in line with it.
    pub(crate) fn recompute_settlement(&self, market: &str) -> Result<()> {
        let payout: Option<Option<f64>> = self
            .db
            .query_row(
                "SELECT up_payout FROM settlements WHERE market=?",
                [market],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(payout) = payout {
            let pnl = market_pnl(&self.orders_of_market(market)?, payout)?;
            self.db.execute(
                "UPDATE settlements SET pnl=? WHERE market=?",
                params![pnl, market],
            )?;
        }
        Ok(())
    }

    pub fn settlement(&self, market: &str) -> Result<Option<SettlementRow>> {
        Ok(self
            .db
            .query_row(
                "SELECT market,close_ts,result,pnl,at FROM settlements WHERE market=?",
                [market],
                settlement_row,
            )
            .optional()?)
    }

    /// Every settled market, oldest close first.
    pub fn settlements(&self) -> Result<Vec<SettlementRow>> {
        let mut st = self.db.prepare(
            "SELECT market,close_ts,result,pnl,at FROM settlements ORDER BY close_ts,market",
        )?;
        let rows = st.query_map([], settlement_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

fn settlement_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<SettlementRow> {
    Ok(SettlementRow {
        market: r.get(0)?,
        close_ts: r.get(1)?,
        result: r.get(2)?,
        pnl: r.get(3)?,
        at: r.get(4)?,
    })
}

fn market_pnl(rows: &[OrderRow], up_payout: Option<f64>) -> Result<f64> {
    let Some(up_payout) = up_payout else {
        return Ok(0.0);
    };
    let (mut cash, mut up, mut down) = (0.0, 0.0, 0.0);
    for r in rows.iter().filter(|r| r.matched > 0.0) {
        let Some(px) = r.avg_px else {
            return Err(JournalError::BadInput(format!(
                "order {} matched {} contracts but has no price",
                r.intent, r.matched
            )));
        };
        let sign = if r.action == Action::Buy { 1.0 } else { -1.0 };
        cash -= sign * r.matched * px + r.fee;
        match r.side {
            Side::Up => up += sign * r.matched,
            Side::Down => down += sign * r.matched,
        }
    }
    // Both venues forbid selling more than is held, so a negative holding can only be rounding.
    let pnl = cash + f64::max(up, 0.0) * up_payout + f64::max(down, 0.0) * (1.0 - up_payout);
    Ok((pnl * 1e6).round() / 1e6)
}

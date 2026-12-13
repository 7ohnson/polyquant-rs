//! The three things only a person may do: look, state the fate of an order, clear the halt.

use crate::model::{Fill, OrderStatus, Result};
use crate::{JournalError, Ledger, META_ERR_STREAK, META_HALT};
use market::Action;
use rusqlite::params;
use serde_json::json;

/// What the operator found on the exchange's own order page.
#[derive(Debug, Clone, PartialEq)]
pub enum Manual {
    /// The exchange has no such order, or it closed without matching anything.
    NotFilled,
    /// It matched this much and is closed.
    Filled {
        fill: Fill,
        order_id: Option<String>,
    },
}

impl Ledger {
    /// Why the halt cannot be cleared yet: one line per unresolved order. Empty means it can.
    pub fn unresolved(&self) -> Result<Vec<String>> {
        let mut out: Vec<String> = self
            .active_orders()?
            .iter()
            .map(|r| format!("order {} is {}", r.intent, r.status.as_str()))
            .collect();
        out.extend(self.mismatched_orders()?.iter().map(|r| {
            format!(
                "order {}: ledger says {} matched, exchange disagrees: {}",
                r.intent,
                r.matched,
                r.mismatch.as_deref().unwrap_or("")
            )
        }));
        Ok(out)
    }

    /// Let trading resume. Refused while [`Ledger::unresolved`] is not empty, because the halt is then the
    /// only thing protecting the account. Returns the reason that was cleared, `None` if there was no halt.
    pub fn clear_halt(&self, note: &str) -> Result<Option<String>> {
        need_note(note)?;
        self.atomic(|| {
            let Some(reason) = self.halt()? else {
                return Ok(None);
            };
            let open = self.unresolved()?;
            if !open.is_empty() {
                return Err(JournalError::Refused(open.join("; ")));
            }
            self.del_meta(META_HALT)?;
            self.del_meta(META_ERR_STREAK)?;
            self.event(
                None,
                "operator_clear_halt",
                &json!({"reason": reason, "note": note}),
            )?;
            Ok(Some(reason))
        })
    }

    /// Record the fate of an order the bot could not settle by itself, after checking it at the exchange.
    ///
    /// Accepted: an `UNKNOWN` order; an `OPEN` one while trading is halted; a finished one the exchange
    /// disputes. A `SUBMITTING` row is refused: start the bot and let its recovery look first. The halt stays
    /// until [`Ledger::clear_halt`]. A running bot drops the order on its next tick, and no longer cancels
    /// it, so make sure it is closed at the exchange.
    pub fn resolve_order(&self, intent: &str, res: &Manual, note: &str) -> Result<OrderStatus> {
        need_note(note)?;
        let refuse = |m: String| Err(JournalError::Refused(m));
        self.atomic(|| {
            let Some(row) = self.order(intent)? else {
                return refuse(format!("no order {intent}"));
            };
            let disputed = row.mismatch.is_some();
            let allowed = match row.status {
                OrderStatus::Unknown => true,
                OrderStatus::Open => self.halt()?.is_some(),
                OrderStatus::Submitting => false,
                _ => disputed,
            };
            if !allowed {
                return refuse(format!("order {intent} is {}", row.status.as_str()));
            }
            let (fill, order_id) = match res {
                Manual::NotFilled => (Fill::default(), None),
                Manual::Filled { fill, order_id } => (*fill, order_id.as_deref()),
            };
            fill.check()?;
            if matches!(res, Manual::Filled { .. }) && fill.shares <= 0.0 {
                return refuse("a filled order needs a size above zero".into());
            }
            // A Polymarket buy is a dollar budget and returns more shares at a better price, so for buys the
            // money below is the bound.
            if row.action == Action::Sell && fill.shares > row.shares + 1e-9 {
                return refuse(format!(
                    "{} contracts matched, only {} were ordered",
                    fill.shares, row.shares
                ));
            }
            if !disputed && fill.shares + 1e-9 < row.matched {
                return refuse(format!("the exchange already confirmed {} matched", row.matched));
            }
            if fill.shares > 0.0 {
                let worse = match row.action {
                    Action::Buy => fill.avg_px > row.limit + 1e-9,
                    Action::Sell => fill.avg_px < row.limit - 1e-9,
                };
                if worse || fill.avg_px <= 0.0 {
                    return refuse(format!(
                        "price {} is worse than the limit {}",
                        fill.avg_px, row.limit
                    ));
                }
                // One cent of slack: exchanges may round the fee up.
                let most = if row.action == Action::Buy {
                    row.cap - fill.shares * fill.avg_px
                } else {
                    fill.shares * fill.avg_px
                } + 0.01;
                if !(0.0..=most).contains(&fill.fee) {
                    return refuse(format!("fee {} is outside [0, {most:.4}]", fill.fee));
                }
            }
            let status = if fill.shares >= row.shares - 1e-9 {
                OrderStatus::Filled
            } else {
                OrderStatus::Cancelled
            };
            self.db.execute(
                "UPDATE orders SET status=?, order_id=COALESCE(?,order_id), matched=?, avg_px=?, fee=?, mismatch=NULL \
                 WHERE intent=?",
                params![
                    status.as_str(),
                    order_id,
                    fill.shares,
                    fill.price(),
                    fill.fee,
                    intent
                ],
            )?;
            self.event(
                Some(intent),
                "operator_resolve",
                &json!({"note": note, "from": row.status.as_str(), "from_matched": row.matched,
                        "matched": fill.shares, "avg_px": fill.avg_px, "fee": fill.fee, "order_id": order_id}),
            )?;
            self.recompute_settlement(&row.market)?;
            Ok(status)
        })
    }
}

fn need_note(note: &str) -> Result<()> {
    if note.trim().is_empty() {
        return Err(JournalError::Refused(
            "a note saying what was checked is required".into(),
        ));
    }
    Ok(())
}

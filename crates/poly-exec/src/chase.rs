//! Finding out what became of orders, and booking results.

use crate::answer::traded;
use crate::gateway::{err, fee, wall, PolyGateway};
use journal::{Fill, OrderRow, OrderStatus, Resolution, Settle};
use market::{GatewayError, Settlement};
use poly_core::rest::RestError;
use serde_json::json;

/// The exchange rounds sizes to a hundredth in some answers and not in others.
const SIZE_TOLERANCE: f64 = 0.02;

/// Lookup progress of one unfinished order.
pub(crate) struct Track {
    since: f64,
    looked: f64,
    /// When the exchange first called the order finished.
    finished: Option<f64>,
    /// Size in the trade list at the previous lookup.
    traded: f64,
}

impl PolyGateway {
    /// Look up every order in flight that is due.
    pub(crate) async fn chase(&mut self) -> Result<(), GatewayError> {
        let rows = self.ledger.active_orders().map_err(err)?;
        // The operator may have resolved some.
        self.tracked
            .retain(|k, _| rows.iter().any(|r| r.intent == *k));
        for row in rows {
            let now = wall();
            let t = self.tracked.entry(row.intent.clone()).or_insert(Track {
                since: now,
                looked: 0.0,
                finished: None,
                traded: 0.0,
            });
            if now - t.looked < self.cfg.unknown_poll_s {
                continue;
            }
            t.looked = now;
            let late = now - t.since > self.cfg.unknown_halt_s;
            match self.look_up(&row).await? {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) => tracing::warn!("looking up order {}: {e}", row.intent),
            }
            if late {
                let halted = self
                    .ledger
                    .latch_halt("unknown_order", json!({"order": row.intent}));
                if self.guard(halted)? {
                    tracing::error!("halted: the fate of {} is still unknown", row.intent);
                }
            }
        }
        Ok(())
    }

    /// One lookup. `Ok(Ok(true))` once the order is final.
    async fn look_up(&mut self, row: &OrderRow) -> Result<Result<bool, RestError>, GatewayError> {
        let Some(id) = row.order_id.as_deref() else {
            return Ok(Ok(false));
        };
        let (meta, order) = tokio::join!(self.lookup_meta(&row.market), self.account.order(id));
        let (meta, order) = match (meta, order) {
            (Ok(m), Ok(o)) => (m, o),
            (Err(e), _) | (_, Err(e)) => return Ok(Err(e)),
        };
        if order.as_ref().is_some_and(|o| o.status == "LIVE") {
            // Not supposed to happen with fill-and-kill. The rest must go, and may fill before it does.
            let open = self.ledger.update_order(
                &row.intent,
                OrderStatus::Open,
                None,
                None,
                "resting",
                &json!({}),
            );
            self.guard(open)?;
            return Ok(self.account.cancel(id).await.map(|_| false));
        }
        let (sum, avg_px) = match self.account.trades(&meta.condition_id).await {
            Ok(t) => traded(&t, id),
            Err(e) => return Ok(Err(e)),
        };
        let now = wall();
        let t = self.tracked.get_mut(&row.intent).expect("inserted above");
        let stable = sum > 0.0 && (sum - t.traded).abs() < 1e-9;
        t.traded = sum;
        let found = match order {
            // Unknown id, but it traded: that is proof too, once the list stops growing.
            None if stable => Some((sum, avg_px)),
            None => None,
            // Finished without a fill needs a status that says so. Anything else, known or new, may still fill.
            Some(o)
                if o.matched.max(sum) <= 0.0
                    && !matches!(
                        o.status.as_str(),
                        "CANCELED"
                            | "CANCELLED"
                            | "CANCELED_MARKET_RESOLVED"
                            | "INVALID"
                            | "UNMATCHED"
                    ) =>
            {
                None
            }
            Some(o) if (o.matched - sum).abs() <= SIZE_TOLERANCE => Some((sum, avg_px)),
            Some(o) => {
                // The trade list lags behind the order. If it never catches up, book the worst price.
                let since = *t.finished.get_or_insert(now);
                (now - since > self.cfg.trades_grace_s).then_some((o.matched.max(sum), row.limit))
            }
        };
        let Some((shares, avg_px)) = found else {
            return Ok(Ok(false));
        };
        let fill = Fill {
            shares,
            avg_px,
            fee: fee(meta.fee_rate, shares, avg_px),
        };
        let status = if shares >= row.shares - SIZE_TOLERANCE {
            OrderStatus::Filled
        } else {
            OrderStatus::Cancelled
        };
        let done = self.ledger.update_order(
            &row.intent,
            status,
            None,
            Some(fill),
            "found",
            &json!({"shares": shares, "avg_px": avg_px}),
        );
        self.guard(done)?;
        tracing::info!("order {} found: {shares} at {avg_px:.4}", row.intent);
        Ok(Ok(true))
    }

    /// Book the official result of closed markets we hold something in.
    ///
    /// Only markets won by a side are returned: [`Settlement`] cannot express a split. A split is booked all
    /// the same and shows up in [`market::Gateway::account`].
    pub(crate) async fn settle(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError> {
        let open = self.ledger.open_markets().map_err(err)?;
        self.polled
            .retain(|k, _| open.iter().any(|m| m.market == *k));
        let mut out = Vec::new();
        for m in open {
            let last = self.polled.get(&m.market).copied().unwrap_or(0.0);
            if now < m.close_ts as f64 + self.cfg.settle_delay_s
                || wall() - last < self.cfg.settle_poll_s
            {
                continue;
            }
            self.polled.insert(m.market.clone(), wall());
            let (res, trades) = match self.gamma.market(&m.market).await {
                Ok(Some(g)) => {
                    let res = match (g.result(), g.up_payout) {
                        (Some(side), _) => Resolution::Win(side),
                        (None, Some(p)) => Resolution::Split(p),
                        (None, None) => continue,
                    };
                    match self.account.trades(&g.meta.condition_id).await {
                        Ok(t) => (res, t),
                        Err(e) => {
                            tracing::warn!("trades of {}: {e}", m.market);
                            continue;
                        }
                    }
                }
                Ok(None) => {
                    tracing::warn!("{} is not listed any more", m.market);
                    continue;
                }
                Err(e) => {
                    tracing::warn!("result of {}: {e}", m.market);
                    continue;
                }
            };
            // A matched trade can still fail on-chain. This is the last moment to notice.
            for row in self.ledger.orders_of_market(&m.market).map_err(err)? {
                let Some(id) = row.order_id.as_deref().filter(|_| !row.is_active()) else {
                    continue;
                };
                let (shares, _) = traded(&trades, id);
                if row.mismatch.is_none() && (shares - row.matched).abs() > SIZE_TOLERANCE {
                    tracing::error!(
                        "order {}: ledger has {} shares, the exchange {shares}",
                        row.intent,
                        row.matched
                    );
                    let flagged = self.ledger.flag_mismatch(&row.intent, shares, json!({}));
                    self.guard(flagged)?;
                }
            }
            let booked = self.ledger.settle_market(&m.market, res);
            if let Settle::Settled { pnl } = self.guard(booked)? {
                tracing::info!(
                    "{} settled {}: {pnl:+.2}. Winning shares have to be redeemed by hand.",
                    m.market,
                    res.as_str()
                );
                if let Resolution::Win(result) = res {
                    out.push(Settlement {
                        market: m.market,
                        result,
                        pnl,
                    });
                }
            }
        }
        Ok(out)
    }
}

//! Asking for market results and booking them.

use crate::api::CallError;
use crate::gateway::{err, KalshiGateway};
use crate::parse::num;
use journal::{Resolution, Settle};
use market::{GatewayError, Settlement, Side};
use serde_json::Value;

impl KalshiGateway {
    /// Poll closed markets that still hold something, the one not asked for longest first.
    ///
    /// Only markets won by a side are returned: [`Settlement`] cannot express a refund or a split. Those are
    /// booked all the same and show up in [`market::Gateway::account`].
    pub(crate) async fn settle(&mut self, now: f64) -> Result<Vec<Settlement>, GatewayError> {
        let mono = self.clock.mono();
        let mut due = self.ledger.open_markets().map_err(err)?;
        self.polled
            .retain(|k, _| due.iter().any(|m| m.market == *k));
        let last = |m: &str| self.polled.get(m).copied().unwrap_or(f64::NEG_INFINITY);
        due.retain(|m| {
            now >= m.close_ts as f64 + self.cfg.settle_delay_s
                && mono - last(&m.market) >= self.cfg.settle_poll_s
        });
        due.sort_by(|a, b| last(&a.market).total_cmp(&last(&b.market)));
        let mut out = Vec::new();
        for m in due {
            // Always leave a token: a market can take minutes to settle, and must not crowd out the rest.
            let answer = match self.api.market(&m.market, 1).await {
                Err(CallError::Later) => break,
                a => a,
            };
            self.polled.insert(m.market.clone(), mono);
            let res = match answer.map(|a| resolution(&a)) {
                Ok(Ok(Some(r))) => r,
                Ok(Ok(None)) => continue,
                Ok(Err(e)) => {
                    tracing::warn!("result of {}: {e}", m.market);
                    continue;
                }
                Err(e) => {
                    tracing::warn!("result of {}: {e}", m.market);
                    continue;
                }
            };
            let booked = self.ledger.settle_market(&m.market, res);
            if let Settle::Settled { pnl } = self.guard(booked)? {
                tracing::info!("{} settled {}: {pnl:+.2}", m.market, res.as_str());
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

/// `None` while the exchange has not decided.
fn resolution(m: &Value) -> Result<Option<Resolution>, String> {
    Ok(Some(match m.get("result").and_then(Value::as_str) {
        None | Some("") => return Ok(None),
        Some("yes") => Resolution::Win(Side::Up),
        Some("no") => Resolution::Win(Side::Down),
        Some("void") => Resolution::Void,
        // Anything else is paid out at a fraction of a dollar.
        Some(other) => match num(m, "settlement_value_dollars") {
            Ok(v) if (0.0..=1.0).contains(&v) => Resolution::Split(v),
            _ => return Err(format!("unknown result {other:?} without a payout")),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn results() {
        let r = |v: Value| resolution(&v);
        assert_eq!(r(json!({})), Ok(None));
        assert_eq!(r(json!({"result": ""})), Ok(None));
        assert_eq!(
            r(json!({"result": "yes"})),
            Ok(Some(Resolution::Win(Side::Up)))
        );
        assert_eq!(
            r(json!({"result": "no"})),
            Ok(Some(Resolution::Win(Side::Down)))
        );
        assert_eq!(r(json!({"result": "void"})), Ok(Some(Resolution::Void)));
        assert_eq!(
            r(json!({"result": "scalar", "settlement_value_dollars": "0.4000"})),
            Ok(Some(Resolution::Split(0.4)))
        );
        assert!(r(json!({"result": "scalar"})).is_err());
        assert!(r(json!({"result": "scalar", "settlement_value_dollars": "4"})).is_err());
    }
}

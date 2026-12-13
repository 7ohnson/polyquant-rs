//! Reading the exchange's answers.
//!
//! Every field that ends up in the ledger must be present and make sense. A missing number is an error and
//! never a zero: "0 filled" read out of an incomplete answer would make a real position invisible.

use crate::req::flip_price;
use journal::Fill;
use market::{Action, Side};
use serde_json::Value;

/// A JSON number or a decimal string.
pub fn num(o: &Value, k: &str) -> Result<f64, String> {
    num_opt(o, k)?.ok_or_else(|| format!("field {k} is missing"))
}

/// Same, with a missing or null field as `None`.
pub fn num_opt(o: &Value, k: &str) -> Result<Option<f64>, String> {
    let x = match o.get(k) {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        Some(_) => None,
    };
    match x {
        Some(x) if x.is_finite() => Ok(Some(x)),
        _ => Err(format!("field {k} is not a number: {}", o[k])),
    }
}

/// Answer to a create request.
#[derive(Debug, Clone, PartialEq)]
pub struct Ack {
    pub order_id: String,
    pub fill: Fill,
    /// Contracts still working. Should be zero for an immediate-or-cancel order.
    pub remaining: f64,
}

pub fn parse_ack(side: Side, shares: f64, r: &Value) -> Result<Ack, String> {
    let order_id = match r.get("order_id") {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        _ => return Err("field order_id is missing".into()),
    };
    let matched = num(r, "fill_count")?;
    let remaining = num(r, "remaining_count")?;
    if !(0.0..=shares + 1e-9).contains(&matched) || remaining < 0.0 {
        return Err(format!(
            "{matched} filled and {remaining} remaining of {shares} ordered"
        ));
    }
    let mut fill = Fill::default();
    if matched > 0.0 {
        let yes = num(r, "average_fill_price")?;
        let fee_each = num(r, "average_fee_paid")?;
        if !(yes > 0.0 && yes < 1.0) || fee_each < 0.0 {
            return Err(format!("price {yes} and fee {fee_each} are impossible"));
        }
        fill = Fill {
            shares: matched,
            avg_px: flip_price(side, yes),
            // Average per contract, truncated to four decimals. Reading the order back gives the exact fee.
            fee: kalshi_core::fixed::round_dp(fee_each * matched, 4),
        };
    }
    Ok(Ack {
        order_id,
        fill,
        remaining,
    })
}

/// An order object as returned by the lookup and list endpoints.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderView {
    pub order_id: Option<String>,
    pub resting: bool,
    pub fill: Fill,
}

/// What we sent, to check the answer against.
#[derive(Debug, Clone, Copy)]
pub struct Asked {
    pub side: Side,
    pub action: Action,
    pub shares: f64,
    pub limit: f64,
}

/// Fails on anything incomplete or contradictory; the caller then keeps the order open and asks again.
pub fn parse_order(o: &Value, ask: Asked) -> Result<OrderView, String> {
    let resting = match o.get("status").and_then(Value::as_str) {
        Some("resting") => true,
        Some("canceled" | "executed") => false,
        s => return Err(format!("order status is {s:?}")),
    };
    let matched = num(o, "fill_count_fp")?;
    if !(0.0..=ask.shares + 1e-9).contains(&matched) {
        return Err(format!("{matched} filled of {} ordered", ask.shares));
    }
    if o["status"] == "executed" && matched <= 1e-9 {
        return Err("executed, but nothing filled".into());
    }
    if resting && !num_opt(o, "remaining_count_fp")?.is_some_and(|r| r > 0.0) {
        return Err("resting, but nothing remains".into());
    }
    let mut fill = Fill::default();
    if matched > 0.0 {
        let cost = match (
            num_opt(o, "taker_fill_cost_dollars")?,
            num_opt(o, "maker_fill_cost_dollars")?,
        ) {
            (None, None) => return Err("filled, but no cost".into()),
            (a, b) => a.unwrap_or(0.0) + b.unwrap_or(0.0),
        };
        let fee = num(o, "taker_fees_dollars")? + num_opt(o, "maker_fees_dollars")?.unwrap_or(0.0);
        // The cost is what the filled contracts cost on their side of the book. A sell sits on the other
        // side, so its own price is the complement.
        let per = cost / matched;
        let avg_px = match ask.action {
            Action::Buy => per,
            Action::Sell => 1.0 - per,
        };
        let worse = match ask.action {
            Action::Buy => avg_px - ask.limit,
            Action::Sell => ask.limit - avg_px,
        };
        if fee < 0.0 || !(avg_px > 0.0 && avg_px < 1.0) || worse > 1e-4 {
            return Err(format!(
                "cost {cost} and fee {fee} for {matched} filled do not fit a limit of {}",
                ask.limit
            ));
        }
        fill = Fill {
            shares: matched,
            avg_px: kalshi_core::fixed::round_dp(avg_px, 8),
            fee,
        };
    }
    Ok(OrderView {
        order_id: o
            .get("order_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(String::from),
        resting,
        fill,
    })
}

/// Spendable dollars. Kalshi splits its exchange into shards with separate balances; with `shard` set and a
/// breakdown in the answer, only that shard's money counts, because orders on it cannot use the rest.
pub fn parse_balance(r: &Value, shard: Option<i64>) -> Result<f64, String> {
    if let (Some(want), Some(Value::Array(parts))) = (shard, r.get("balance_breakdown")) {
        for p in parts {
            if num(p, "exchange_index")? == want as f64 {
                return num(p, "balance");
            }
        }
    }
    match num_opt(r, "balance_dollars")? {
        Some(x) => Ok(x),
        None => Ok(num(r, "balance")? / 100.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// `o` with one field replaced, or removed when the value is `None`.
    fn with(o: &Value, k: &str, v: Option<Value>) -> Value {
        let mut o = o.clone();
        match v {
            Some(v) => o[k] = v,
            None => drop(o.as_object_mut().unwrap().remove(k)),
        }
        o
    }

    #[test]
    fn ack_is_converted_to_the_orders_own_side() {
        let r = json!({"order_id": "x1", "fill_count": "50.00", "remaining_count": "0.00",
                       "average_fill_price": "0.2400", "average_fee_paid": "0.0107"});
        let a = parse_ack(Side::Down, 50.0, &r).unwrap();
        assert_eq!(
            (a.fill.shares, a.fill.avg_px, a.fill.fee),
            (50.0, 0.76, 0.535)
        );
        assert_eq!(parse_ack(Side::Up, 50.0, &r).unwrap().fill.avg_px, 0.24);
        let none = json!({"order_id": "x2", "fill_count": "0.00", "remaining_count": "0.00"});
        assert_eq!(
            parse_ack(Side::Up, 5.0, &none).unwrap().fill,
            Fill::default()
        );
        for bad in [
            with(&r, "order_id", None),
            with(&r, "order_id", Some(json!(""))),
            with(&r, "fill_count", None),
            with(&r, "fill_count", Some(json!(true))),
            with(&r, "fill_count", Some(json!("nan"))),
            with(&r, "fill_count", Some(json!("51"))),
            with(&r, "remaining_count", None),
            with(&r, "average_fill_price", None),
            with(&r, "average_fill_price", Some(json!("1.2"))),
            with(&r, "average_fee_paid", Some(Value::Null)),
            json!({}),
            json!([]),
            json!(null),
        ] {
            assert!(parse_ack(Side::Down, 50.0, &bad).is_err(), "{bad}");
        }
    }

    fn asked(action: Action, limit: f64) -> Asked {
        Asked {
            side: Side::Up,
            action,
            shares: 5.0,
            limit,
        }
    }

    #[test]
    fn incomplete_orders_are_never_read_as_closed() {
        let ok = json!({"order_id": "x", "status": "executed", "fill_count_fp": "5.00", "remaining_count_fp": "0.00",
                        "taker_fill_cost_dollars": "2.500000", "taker_fees_dollars": "0.087500"});
        let ask = asked(Action::Buy, 0.5);
        let v = parse_order(&ok, ask).unwrap();
        assert!(!v.resting);
        assert_eq!(
            (v.fill.shares, v.fill.avg_px, v.fill.fee),
            (5.0, 0.5, 0.0875)
        );
        for bad in [
            with(&ok, "status", None),
            with(&ok, "status", Some(json!("pending"))),
            with(&ok, "status", Some(json!("resting"))),
            with(&ok, "fill_count_fp", None),
            with(&ok, "fill_count_fp", Some(json!(""))),
            with(&ok, "fill_count_fp", Some(json!("-1"))),
            with(&ok, "fill_count_fp", Some(json!("6.00"))),
            with(&ok, "fill_count_fp", Some(json!("0.00"))),
            with(&ok, "taker_fees_dollars", None),
            with(&ok, "taker_fees_dollars", Some(json!("-0.01"))),
            with(&ok, "taker_fill_cost_dollars", None),
            with(&ok, "taker_fill_cost_dollars", Some(json!("2.6"))),
            json!(null),
            json!([]),
            json!({}),
        ] {
            assert!(parse_order(&bad, ask).is_err(), "{bad}");
        }
        let open =
            json!({"status": "resting", "fill_count_fp": "0.00", "remaining_count_fp": "5.00"});
        assert!(parse_order(&open, ask).unwrap().resting);
        let dead = json!({"status": "canceled", "fill_count_fp": 0});
        assert_eq!(parse_order(&dead, ask).unwrap().fill, Fill::default());
    }

    #[test]
    fn a_sell_is_priced_from_the_other_side() {
        let o = json!({"status": "executed", "fill_count_fp": "5.00", "taker_fill_cost_dollars": "1.5",
                       "taker_fees_dollars": "0.07"});
        assert_eq!(
            parse_order(&o, asked(Action::Sell, 0.7))
                .unwrap()
                .fill
                .avg_px,
            0.7
        );
        assert!(parse_order(&o, asked(Action::Sell, 0.75)).is_err());
    }

    #[test]
    fn balance_prefers_the_shard() {
        let r = json!({"balance": 12345, "balance_dollars": "123.4500",
                       "balance_breakdown": [{"exchange_index": 0, "balance": "100.00"},
                                             {"exchange_index": 2, "balance": "23.45"}]});
        assert_eq!(parse_balance(&r, Some(2)), Ok(23.45));
        assert_eq!(parse_balance(&r, Some(7)), Ok(123.45));
        assert_eq!(parse_balance(&r, None), Ok(123.45));
        assert_eq!(
            parse_balance(&json!({"balance": 12345}), Some(2)),
            Ok(123.45)
        );
        assert!(parse_balance(&json!({}), None).is_err());
        let broken = json!({"balance": 1, "balance_breakdown": [{"exchange_index": 2}]});
        assert!(parse_balance(&broken, Some(2)).is_err(), "not zero");
    }
}

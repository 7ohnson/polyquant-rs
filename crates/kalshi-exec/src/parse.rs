use crate::req::Side;
use kalshi_core::pyfmt::py_round_n;
use serde_json::Value;
use std::collections::BTreeMap;

pub fn py_float_or0(v: Option<&Value>) -> Result<f64, String> {
    let x = match v {
        None | Some(Value::Null) | Some(Value::Bool(false)) => return Ok(0.0),
        Some(Value::Bool(true)) => 1.0,
        Some(Value::Number(n)) => n.as_f64().ok_or_else(|| format!("数 {n} 无法转浮点"))?,
        Some(Value::String(s)) if s.is_empty() => return Ok(0.0),
        Some(Value::String(s)) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("could not convert string to float: {s:?}"))?,
        Some(other) => return Err(format!("不是数: {other}")),
    };
    if x.is_finite() {
        Ok(x)
    } else {
        Err(format!("非有限数: {x}"))
    }
}

pub fn py_float(v: &Value) -> Result<f64, String> {
    if v.is_null() {
        return Err("float() argument must be a number, not 'NoneType'".into());
    }
    py_float_or0(Some(v))
}

#[derive(Debug, Clone, PartialEq)]
pub struct Ack {
    pub matched: f64,
    pub price: Option<f64>,
    pub fee: f64,
    pub remaining: f64,
    pub order_id: Option<String>,
}

pub fn parse_create(side: Side, resp: &Value) -> Result<Ack, String> {
    let m = py_float_or0(resp.get("fill_count"))?;
    let rem = py_float_or0(resp.get("remaining_count"))?;
    let mut px = None;
    if m > 0.0 {
        if let Some(avg) = resp.get("average_fill_price").filter(|v| !v.is_null()) {
            let y = py_float(avg)?;
            px = Some(match side {
                Side::Up => y,
                Side::Down => py_round_n(1.0 - y, 4),
            });
        }
    }
    let fee = py_float_or0(resp.get("average_fee_paid"))? * m;
    let order_id = match resp.get("order_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(v) => Some(kalshi_journal::py_str(v)),
    };
    Ok(Ack {
        matched: m,
        price: px,
        fee: py_round_n(fee, 4),
        remaining: rem,
        order_id,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct Balance {
    pub cash: f64,
    pub breakdown: Option<BTreeMap<i64, f64>>,
}

pub fn parse_balance(r: &Value, shard_index: Option<i64>) -> Result<Balance, String> {
    let mut breakdown = None;
    if let Some(Value::Array(bd)) = r.get("balance_breakdown") {
        if !bd.is_empty() {
            let mut m = BTreeMap::new();
            for x in bd {
                let idx = match x.get("exchange_index") {
                    None => -1,
                    Some(v) => {
                        let f = py_float(v)?;
                        if f.fract() != 0.0 {
                            return Err(format!("exchange_index 不是整数: {v}"));
                        }
                        f as i64
                    }
                };
                m.insert(idx, num_strict(x, "balance")?);
            }
            if let Some(s) = shard_index {
                if let Some(c) = m.get(&s) {
                    return Ok(Balance {
                        cash: *c,
                        breakdown: Some(m),
                    });
                }
            }
            breakdown = Some(m);
        }
    }
    let cash = match num_opt(r, "balance_dollars")? {
        Some(x) => x,
        None => match num_opt(r, "balance")? {
            Some(c) => c / 100.0,
            None => return Err("余额响应里没有 balance / balance_dollars".into()),
        },
    };
    Ok(Balance { cash, breakdown })
}

pub fn num_strict(o: &Value, k: &str) -> Result<f64, String> {
    let x = match o.get(k) {
        None => return Err(format!("缺字段 {k}")),
        Some(Value::Null) => return Err(format!("字段 {k} 为 null")),
        Some(Value::Number(n)) => n
            .as_f64()
            .ok_or_else(|| format!("{k}: 数 {n} 无法转浮点"))?,
        Some(Value::String(s)) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("{k}: 不是数 {s:?}"))?,
        Some(other) => return Err(format!("{k}: 类型不对 {other}")),
    };
    if x.is_finite() {
        Ok(x)
    } else {
        Err(format!("{k}: 非有限数 {x}"))
    }
}

pub fn num_opt(o: &Value, k: &str) -> Result<Option<f64>, String> {
    match o.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => num_strict(o, k).map(Some),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExOrderStatus {
    Resting,
    Canceled,
    Executed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderView {
    pub status: ExOrderStatus,
    pub fill: f64,
    pub remaining: Option<f64>,
    pub cost: Option<f64>,
    pub taker_fees: Option<f64>,
    pub order_id: Option<String>,
    pub client_order_id: Option<String>,
}

pub fn order_view(o: &Value, shares: f64) -> Result<OrderView, String> {
    if !o.is_object() {
        return Err("订单不是 JSON 对象".into());
    }
    let status = match o.get("status").and_then(Value::as_str) {
        Some("resting") => ExOrderStatus::Resting,
        Some("canceled") => ExOrderStatus::Canceled,
        Some("executed") => ExOrderStatus::Executed,
        Some(x) => return Err(format!("未知订单状态 {x:?}")),
        None => return Err("订单缺 status".into()),
    };
    let fill = num_strict(o, "fill_count_fp")?;
    if fill < 0.0 {
        return Err(format!("fill_count_fp 为负: {fill}"));
    }
    if fill > shares + 1e-9 {
        return Err(format!("成交 {fill} 超过下单张数 {shares}"));
    }
    let remaining = num_opt(o, "remaining_count_fp")?;
    match status {
        ExOrderStatus::Executed if fill <= 1e-9 => {
            return Err("status=executed 却成交 0".into());
        }
        ExOrderStatus::Resting if !remaining.is_some_and(|r| r > 0.0) => {
            return Err("status=resting 却没有剩余张数".into());
        }
        _ => {}
    }
    let taker = num_opt(o, "taker_fill_cost_dollars")?;
    let maker = num_opt(o, "maker_fill_cost_dollars")?;
    let cost = match (taker, maker) {
        (None, None) => None,
        (a, b) => Some(a.unwrap_or(0.0) + b.unwrap_or(0.0)),
    };
    let taker_fees = num_opt(o, "taker_fees_dollars")?;
    if fill > 0.0 {
        if cost.is_none() {
            return Err(
                "有成交却缺成交额(taker_fill_cost_dollars / maker_fill_cost_dollars)".into(),
            );
        }
        if taker_fees.is_none() {
            return Err("有成交却缺 taker_fees_dollars".into());
        }
    }
    if let Some(c) = cost {
        if c < 0.0 || c > fill + 1e-6 {
            return Err(format!("成交额 {c} 不在 [0, 张数 {fill}] 内"));
        }
    }
    if taker_fees.is_some_and(|f| f < 0.0) {
        return Err("taker_fees_dollars 为负".into());
    }
    let s = |k: &str| o.get(k).and_then(Value::as_str).map(str::to_string);
    Ok(OrderView {
        status,
        fill,
        remaining,
        cost,
        taker_fees,
        order_id: s("order_id"),
        client_order_id: s("client_order_id"),
    })
}

pub fn trunc4(x: f64) -> f64 {
    ((x + 1e-9) * 1e4).floor() / 1e4
}

pub fn yes_avg_from_cost(book_side: &str, cost: f64, fill: f64) -> Option<f64> {
    if fill.is_nan() || fill <= 0.0 || !cost.is_finite() {
        return None;
    }
    let per = cost / fill;
    let yes = if book_side == "bid" { per } else { 1.0 - per };
    Some(trunc4(yes))
}

pub fn side_price(side: Side, yes: f64) -> f64 {
    match side {
        Side::Up => yes,
        Side::Down => py_round_n(1.0 - yes, 4),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_create_like_python() {
        let r = json!({"average_fee_paid": "0.0107", "average_fill_price": "0.2400", "fill_count": "50.00",
                       "order_id": "o1", "remaining_count": "0.00", "ts_ms": 1});
        let a = parse_create(Side::Down, &r).unwrap();
        assert_eq!(a.matched, 50.0);
        assert_eq!(a.price, Some(0.76));
        assert_eq!(a.fee, 0.535);
        assert_eq!(a.order_id.as_deref(), Some("o1"));
        let r = json!({"fill_count": "0.00", "remaining_count": "0.00", "order_id": "o2"});
        let a = parse_create(Side::Up, &r).unwrap();
        assert_eq!((a.matched, a.price, a.fee), (0.0, None, 0.0));
        assert!(parse_create(Side::Up, &json!({"fill_count": "x"})).is_err());
        assert!(parse_create(Side::Up, &json!({"fill_count": "nan"})).is_err());
    }

    #[test]
    fn resolved_avg_matches_ack_path() {
        let y = yes_avg_from_cost("ask", 38.0, 50.0).unwrap();
        assert_eq!(y, 0.24);
        assert_eq!(side_price(Side::Down, y), 0.76);
        assert_eq!(yes_avg_from_cost("bid", 0.8099, 2.0), Some(0.4049));
        assert_eq!(yes_avg_from_cost("bid", 0.86, 2.0), Some(0.43));
        assert_eq!(yes_avg_from_cost("bid", 1.0, 0.0), None);
    }

    #[test]
    fn balance_shapes() {
        let r = json!({"balance": 12345, "balance_dollars": "123.4500", "portfolio_value": 0,
                       "balance_breakdown": [{"exchange_index": 0, "balance": "100.00"}, {"exchange_index": 2, "balance": "23.45"}]});
        assert_eq!(parse_balance(&r, Some(2)).unwrap().cash, 23.45);
        assert_eq!(parse_balance(&r, Some(7)).unwrap().cash, 123.45);
        assert_eq!(parse_balance(&r, None).unwrap().cash, 123.45);
        assert_eq!(
            parse_balance(&json!({"balance": 12345}), Some(2))
                .unwrap()
                .cash,
            123.45
        );
        assert!(parse_balance(&json!({}), None).is_err());
    }

    #[test]
    fn order_view_strict() {
        let ok = json!({"status": "executed", "fill_count_fp": "5.00", "remaining_count_fp": "0.00",
                        "taker_fill_cost_dollars": "2.500000", "taker_fees_dollars": "0.087500", "order_id": "o"});
        let v = order_view(&ok, 5.0).unwrap();
        assert_eq!(
            (v.status, v.fill, v.cost, v.taker_fees),
            (ExOrderStatus::Executed, 5.0, Some(2.5), Some(0.0875))
        );
        let with = |k: &str, x: Value| {
            let mut o = ok.clone();
            o[k] = x;
            o
        };
        let without = |k: &str| {
            let mut o = ok.clone();
            o.as_object_mut().unwrap().remove(k);
            o
        };
        for bad in [
            without("status"),
            with("status", json!("pending")),
            with("status", json!(null)),
            without("fill_count_fp"),
            with("fill_count_fp", Value::Null),
            with("fill_count_fp", json!(true)),
            with("fill_count_fp", json!("")),
            with("fill_count_fp", json!("-1")),
            with("fill_count_fp", json!("6.00")),
            with("fill_count_fp", json!("0.00")),
            without("taker_fees_dollars"),
            with("taker_fees_dollars", json!(true)),
            with("taker_fees_dollars", json!("-0.01")),
            without("taker_fill_cost_dollars"),
            with("taker_fill_cost_dollars", json!("5.01")),
            with("status", json!("resting")),
            json!(null),
            json!([]),
        ] {
            assert!(order_view(&bad, 5.0).is_err(), "{bad}");
        }
        let r = json!({"status": "resting", "fill_count_fp": "0.00", "remaining_count_fp": "5.00"});
        assert_eq!(order_view(&r, 5.0).unwrap().remaining, Some(5.0));
        let c = json!({"status": "canceled", "fill_count_fp": 0});
        assert_eq!(order_view(&c, 5.0).unwrap().fill, 0.0);
    }
}

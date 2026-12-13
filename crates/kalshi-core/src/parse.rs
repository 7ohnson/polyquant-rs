//! Lenient field parsing for everything outside the order book hot path. Field names and units differ
//! between channels and have changed over time, so each getter accepts every shape seen on the wire.

use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::Value;

/// Number or numeric string.
pub fn num(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// ISO 8601 to Unix seconds. A missing zone means UTC.
pub fn parse_iso_str(s: &str) -> Option<f64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let z = s.replace('Z', "+00:00");
    if let Ok(t) = DateTime::parse_from_rfc3339(&z) {
        return Some(t.timestamp_micros() as f64 / 1e6);
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f%:z", "%Y-%m-%d %H:%M:%S%.f%:z"] {
        if let Ok(t) = DateTime::parse_from_str(&z, fmt) {
            return Some(t.timestamp_micros() as f64 / 1e6);
        }
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
    ] {
        if let Ok(t) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(t.and_utc().timestamp_micros() as f64 / 1e6);
        }
    }
    None
}

pub fn parse_iso(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::String(s) => parse_iso_str(s),
        _ => None,
    }
}

/// Unix seconds to UTC time.
pub fn utc(ts: f64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros((ts * 1e6) as i64).unwrap_or_default()
}

/// Server timestamp of a message body as (ms, precision "ms" | "s").
pub fn server_ts_ms(d: &Value) -> (Option<i64>, Option<&'static str>) {
    if !d.is_object() {
        return (None, None);
    }
    // source_ts_ms is the index source time on the 5 Hz channel, aligned to a 200 ms grid.
    for k in [
        "ts_ms",
        "timestamp_ms",
        "time_ms",
        "source_ts_ms",
        "sending_ts_ms",
    ] {
        if let Some(v) = num(d.get(k)) {
            return (Some(v.trunc() as i64), Some("ms"));
        }
    }
    for k in [
        "ts",
        "time",
        "timestamp",
        "created_time",
        "last_update_time",
    ] {
        let Some(v) = d.get(k) else { continue };
        if v.is_null() {
            continue;
        }
        if let Some(n) = num(Some(v)) {
            if n > 1e14 {
                return (Some((n / 1000.0).trunc() as i64), Some("ms"));
            }
            if n > 1e11 {
                return (Some(n.trunc() as i64), Some("ms"));
            }
            if n > 1e8 {
                let prec = if n == n.trunc() { "s" } else { "ms" };
                return (Some((n * 1000.0).trunc() as i64), Some(prec));
            }
            continue;
        }
        if let Value::String(s) = v {
            if let Some(t) = parse_iso_str(s) {
                let prec = if s.contains('.') { "ms" } else { "s" };
                return (Some((t * 1000.0).trunc() as i64), Some(prec));
            }
        }
    }
    (None, None)
}

/// Trade body to (yes price in dollars, contracts, taker side).
pub fn parse_trade(d: &Value) -> (Option<f64>, Option<f64>, Option<String>) {
    let p = num(d.get("yes_price_dollars")).or_else(|| num(d.get("yes_price")).map(|c| c / 100.0));
    let q = num(d.get("count_fp")).or_else(|| num(d.get("count")));
    let side = d
        .get("taker_side")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    (p, q, side)
}

fn truthy_str(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Index body to (index id, value, server 60-second average).
pub fn parse_index(d: &Value) -> (Option<String>, Option<f64>, Option<f64>) {
    let iid = ["index_id", "index", "id", "symbol", "ticker"]
        .iter()
        .find_map(|k| truthy_str(d.get(*k)));
    // The 5 Hz channel carries value_usd. The 1 Hz channel has the value only inside `data`, a JSON string,
    // and adds the two 60-second average objects.
    let val = ["value_usd", "value", "index_value", "price", "last", "v"]
        .iter()
        .find_map(|k| num(d.get(*k)))
        .or_else(|| {
            let s = d.get("data")?.as_str()?;
            let inner: Value = serde_json::from_str(s).ok()?;
            num(inner.get("value"))
        });
    let mut avg = None;
    for k in [
        "last_60s_windowed_average_15min",
        "avg_60s",
        "avg_60s_value",
        "avg60",
        "avg_60s_data",
    ] {
        let mut v = d.get(k);
        if let Some(Value::Object(m)) = v {
            v = m
                .get("value")
                .or_else(|| m.get("avg"))
                .or_else(|| m.get("average"));
        }
        avg = num(v);
        if avg.is_some() {
            break;
        }
    }
    (iid, val, avg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn server_ts_variants() {
        assert_eq!(
            server_ts_ms(&json!({"ts_ms": 1700000000123i64})),
            (Some(1700000000123), Some("ms"))
        );
        assert_eq!(
            server_ts_ms(&json!({"ts": 1700000000})),
            (Some(1700000000000), Some("s"))
        );
        assert_eq!(
            server_ts_ms(&json!({"ts": 1700000000.5})),
            (Some(1700000000500), Some("ms"))
        );
        assert_eq!(
            server_ts_ms(&json!({"ts": 1700000000123i64})),
            (Some(1700000000123), Some("ms"))
        );
        assert_eq!(
            server_ts_ms(&json!({"ts": 1700000000123456i64})),
            (Some(1700000000123), Some("ms"))
        );
        assert_eq!(
            server_ts_ms(&json!({"ts": "2023-11-14T22:13:20Z"})),
            (Some(1700000000000), Some("s"))
        );
        assert_eq!(
            server_ts_ms(&json!({"created_time": "2023-11-14T22:13:20.250Z"})),
            (Some(1700000000250), Some("ms"))
        );
        assert_eq!(server_ts_ms(&json!({"ts": 5})), (None, None));
        assert_eq!(server_ts_ms(&json!([1])), (None, None));
    }

    #[test]
    fn iso_and_index() {
        assert_eq!(parse_iso_str("2026-10-21T21:45:00Z"), Some(1792619100.0));
        assert_eq!(parse_iso_str("2026-10-21T21:45:00"), Some(1792619100.0));
        assert_eq!(parse_iso_str("nope"), None);
        let (i, v, a) = parse_index(
            &json!({"index_id": "BRTI", "value": "60100.5", "avg_60s_data": {"value": 60001.0}}),
        );
        assert_eq!(
            (i.as_deref(), v, a),
            (Some("BRTI"), Some(60100.5), Some(60001.0))
        );
        // Shapes as sent by the exchange.
        let m5 = json!({"index_id": "BRTI", "value_usd": "82848.07000000", "source_ts_ms": 1792641600000i64,
            "received_at": 1792641600049i64, "data": "{\"type\":\"value\",\"time\":1792641600000,\"id\":\"BRTI\",\"value\":\"82848.07\"}"});
        assert_eq!(
            parse_index(&m5),
            (Some("BRTI".into()), Some(82848.07), None)
        );
        assert_eq!(server_ts_ms(&m5), (Some(1792641600000), Some("ms")));
        let m1 = json!({"index_id": "BRTI", "received_at": 1792641600054i64,
            "data": "{\"type\":\"value\",\"time\":1792641600000,\"id\":\"BRTI\",\"value\":\"82848.07\"}",
            "avg_60s_data": {"value": "82849.82600000", "window_size": 60},
            "last_60s_windowed_average_15min": {"value": "82849.90550000", "window_size": 60}});
        assert_eq!(
            parse_index(&m1),
            (Some("BRTI".into()), Some(82848.07), Some(82849.9055))
        );
        assert_eq!(server_ts_ms(&m1), (None, None));
        let bad = json!({"index_id": "BRTI", "data": "not json"});
        assert_eq!(parse_index(&bad).1, None);
        let (p, q, s) = parse_trade(&json!({"yes_price": 93, "count": 5, "taker_side": "yes"}));
        assert_eq!((p, q, s.as_deref()), (Some(0.93), Some(5.0), Some("yes")));
    }
}

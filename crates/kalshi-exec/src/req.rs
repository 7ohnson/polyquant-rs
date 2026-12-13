//! Turning an intent into a request: checks, client order id, body.

use market::{Action, OrderIntent, Side};
use serde_json::{json, Value};
use sha1::{Digest, Sha1};

/// The ticker and order id become part of a URL path.
pub(crate) fn path_safe(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && s != "."
        && s != ".."
}

/// Why this intent must not be sent at all; `None` if it is fine.
pub fn problem(it: &OrderIntent) -> Option<String> {
    if it.id.is_empty() {
        return Some("empty order id".into());
    }
    if !path_safe(&it.market) {
        return Some(format!("bad ticker {:?}", it.market));
    }
    if it.shares == 0 {
        return Some("zero contracts".into());
    }
    if !(0.01..=0.99).contains(&it.limit) {
        return Some(format!("limit {} is outside [0.01, 0.99]", it.limit));
    }
    // The body carries four decimals. Rounding a finer limit would change what was asked for.
    if ((it.limit * 1e4).round() - it.limit * 1e4).abs() > 1e-6 {
        return Some(format!("limit {} has more than four decimals", it.limit));
    }
    if !it.ts.is_finite() {
        return Some("decision time is not a number".into());
    }
    None
}

/// Most a fill can cost, fee included. Cost plus fee grows with the price, so the limit is the worst case;
/// the cent covers fee rounding. A sell costs nothing.
pub fn worst_cost(it: &OrderIntent, fee_rate: f64) -> f64 {
    match it.action {
        Action::Buy => {
            f64::from(it.shares) * (it.limit + fee_rate * it.limit * (1.0 - it.limit)) + 0.01
        }
        Action::Sell => 0.0,
    }
}

/// RFC 4122 namespace for URLs.
const NAMESPACE: [u8; 16] = [
    0x6b, 0xa7, 0xb8, 0x11, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
];

/// Version 5 UUID of the intent id. Deterministic, so an order can be found at the exchange after a crash
/// and the exchange itself refuses a second order with the same id.
pub fn client_order_id(intent: &str) -> String {
    let mut h = Sha1::new();
    h.update(NAMESPACE);
    h.update(intent.as_bytes());
    let mut b = h.finalize();
    b[6] = (b[6] & 0x0f) | 0x50;
    b[8] = (b[8] & 0x3f) | 0x80;
    let x: String = b[..16].iter().map(|v| format!("{v:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &x[..8],
        &x[8..12],
        &x[12..16],
        &x[16..20],
        &x[20..]
    )
}

/// The book is quoted in YES prices: buying NO is an ask, selling NO is a bid.
pub fn book_side(side: Side, action: Action) -> &'static str {
    match (action, side) {
        (Action::Buy, Side::Up) | (Action::Sell, Side::Down) => "bid",
        (Action::Buy, Side::Down) | (Action::Sell, Side::Up) => "ask",
    }
}

/// Convert between a side's own price and the YES price (the same operation both ways).
pub fn flip_price(side: Side, px: f64) -> f64 {
    match side {
        Side::Up => px,
        Side::Down => market::round_px(1.0 - px),
    }
}

pub fn order_body(it: &OrderIntent) -> Value {
    let mut b = json!({
        "ticker": it.market,
        "client_order_id": client_order_id(&it.id),
        "side": book_side(it.side, it.action),
        "count": format!("{}.00", it.shares),
        "price": format!("{:.4}", flip_price(it.side, it.limit)),
        "time_in_force": "immediate_or_cancel",
        "self_trade_prevention_type": "taker_at_cross",
        "cancel_order_on_pause": true,
    });
    if it.action == Action::Sell {
        b["reduce_only"] = json!(true);
    }
    b
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent(side: Side, action: Action, limit: f64) -> OrderIntent {
        OrderIntent {
            id: "a".into(),
            market: "KXBTC15M-TEST-15".into(),
            asset: "BTC".into(),
            close_ts: 900,
            side,
            action,
            shares: 50,
            limit,
            ts: 0.0,
            rule: "r".into(),
            fair: 0.5,
        }
    }

    #[test]
    fn client_id_is_a_standard_uuid5() {
        assert_eq!(
            client_order_id("https://example.com/"),
            "dd2c1780-811a-5296-81c5-178a0ef488bc"
        );
        assert_ne!(client_order_id("a"), client_order_id("b"));
    }

    #[test]
    fn body_prices_are_yes_prices() {
        for (side, action, limit, book, price) in [
            (Side::Up, Action::Buy, 0.81, "bid", "0.8100"),
            (Side::Down, Action::Buy, 0.76, "ask", "0.2400"),
            (Side::Up, Action::Sell, 0.4325, "ask", "0.4325"),
            (Side::Down, Action::Sell, 0.1, "bid", "0.9000"),
        ] {
            let b = order_body(&intent(side, action, limit));
            assert_eq!(
                (b["side"].as_str(), b["price"].as_str()),
                (Some(book), Some(price))
            );
            assert_eq!(b["count"], "50.00");
            assert_eq!(b["time_in_force"], "immediate_or_cancel");
            // A sell may only close what is held.
            assert_eq!(b.get("reduce_only").is_some(), action == Action::Sell);
        }
    }

    #[test]
    fn bad_intents_are_named() {
        let ok = intent(Side::Up, Action::Buy, 0.5);
        assert_eq!(problem(&ok), None);
        let bad = [
            OrderIntent {
                id: String::new(),
                ..ok.clone()
            },
            OrderIntent {
                market: "../x".into(),
                ..ok.clone()
            },
            OrderIntent {
                market: "..".into(),
                ..ok.clone()
            },
            OrderIntent {
                shares: 0,
                ..ok.clone()
            },
            OrderIntent {
                limit: 0.0,
                ..ok.clone()
            },
            OrderIntent {
                limit: 1.0,
                ..ok.clone()
            },
            OrderIntent {
                limit: f64::NAN,
                ..ok.clone()
            },
            OrderIntent {
                limit: 0.50001,
                ..ok.clone()
            },
            OrderIntent {
                ts: f64::INFINITY,
                ..ok
            },
        ];
        for it in bad {
            assert!(problem(&it).is_some(), "{it:?}");
        }
    }

    #[test]
    fn the_cap_covers_any_fill_up_to_the_limit() {
        let it = intent(Side::Up, Action::Buy, 0.8);
        let cap = worst_cost(&it, 0.07);
        for c in 1..=80 {
            let p = f64::from(c) / 100.0;
            let fee = (0.07 * 50.0 * p * (1.0 - p) * 100.0).ceil() / 100.0;
            assert!(50.0 * p + fee <= cap, "{p}");
        }
        assert_eq!(worst_cost(&intent(Side::Up, Action::Sell, 0.8), 0.07), 0.0);
    }
}

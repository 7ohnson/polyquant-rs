//! What an answer to POST /order proves.

use market::Action;
use poly_core::num;
use poly_core::rest::{RestError, Trade};
use serde_json::Value;

#[derive(Debug, PartialEq)]
pub(crate) enum Answer {
    /// Final. `shares == 0` when nothing matched.
    Matched { shares: f64, avg_px: f64 },
    /// Certainly not accepted. `systematic` is true when the next order would fail the same way.
    Rejected { reason: String, systematic: bool },
    /// Anything may have happened.
    Unknown(String),
}

/// Refusals that prove the order did not enter the book. Anything else stays unknown: calling a live order
/// dead is the expensive mistake, looking up a dead one costs a request.
const REFUSALS: [&str; 17] = [
    "breaks minimum tick size",
    "lower than the minimum",
    "invalid order payload",
    "invalid amount",
    "invalid expiration",
    "invalid signature",
    "invalid nonce",
    "min size",
    "address banned",
    "closed only mode",
    "has to be the owner",
    "has to be the address of the api key",
    "not yet ready",
    "trading is currently disabled",
    "trading is currently cancel-only",
    "post-only mode",
    "does not exist",
];

pub(crate) fn refusal(code: u16, message: &str) -> Answer {
    let text = message.to_lowercase();
    if text.contains("no orders found to match") {
        return Answer::Matched {
            shares: 0.0,
            avg_px: 0.0,
        };
    }
    let reason = format!("HTTP {code}: {message}");
    if text.contains("not enough balance") {
        return Answer::Rejected {
            reason,
            systematic: false,
        };
    }
    // Refused before the order was looked at: bad credentials, blocked region, rate limit.
    let at_the_door = matches!(code, 401 | 403 | 429);
    if at_the_door || REFUSALS.iter().any(|r| text.contains(r)) {
        return Answer::Rejected {
            reason,
            systematic: true,
        };
    }
    Answer::Unknown(reason)
}

/// `budget` is what the signed order gives at most: dollars for a buy, shares for a sell. `limit` is the
/// signed price.
pub(crate) fn read(
    answer: &Result<Value, RestError>,
    action: Action,
    budget: f64,
    limit: f64,
) -> Answer {
    let v = match answer {
        Ok(v) => v,
        Err(RestError::Status { code, message }) => return refusal(*code, message),
        Err(RestError::NotSent(e)) => {
            return Answer::Rejected {
                reason: format!("not sent: {e}"),
                systematic: true,
            }
        }
        Err(RestError::NoAnswer(e)) => return Answer::Unknown(e.clone()),
    };
    if v["success"] == false {
        return refusal(200, v["errorMsg"].as_str().unwrap_or(""));
    }
    if v["status"] != "matched" {
        return Answer::Unknown(format!("status {}", v["status"]));
    }
    let (Some(gave), Some(got)) = (num(&v["makingAmount"]), num(&v["takingAmount"])) else {
        return Answer::Unknown("matched without amounts".into());
    };
    // The documentation says millionths, real answers carry plain decimals. An order never gives more than
    // its budget, and a budget in millionths is always far above the same budget in units.
    let unit = if gave <= budget * 1.000_001 { 1.0 } else { 1e6 };
    let (gave, got) = (gave / unit, got / unit);
    let (shares, dollars) = match action {
        Action::Buy => (got, gave),
        Action::Sell => (gave, got),
    };
    let avg_px = dollars / shares;
    let fair = match action {
        Action::Buy => avg_px <= limit + 1e-3,
        Action::Sell => avg_px >= limit - 1e-3,
    };
    if !(gave > 0.0 && got > 0.0 && gave <= budget * 1.000_001 && avg_px <= 1.0 && fair) {
        return Answer::Unknown(format!("implausible amounts {gave} for {got}"));
    }
    Answer::Matched { shares, avg_px }
}

/// Shares and average price of one taker order in the exchange's trade list. Trades that failed on-chain do
/// not count.
pub(crate) fn traded(trades: &[Trade], order_id: &str) -> (f64, f64) {
    let (mut shares, mut dollars) = (0.0, 0.0);
    for t in trades {
        if !t.taker_order_id.eq_ignore_ascii_case(order_id) || t.status == "FAILED" {
            continue;
        }
        let makers: f64 = t.makers.iter().map(|m| m.shares).sum();
        shares += t.shares;
        dollars += if (makers - t.shares).abs() < 0.01 {
            // A maker on the other token buys against us at the complement of its price.
            let px = |token: &str, p: f64| if token == t.token { p } else { 1.0 - p };
            t.makers
                .iter()
                .map(|m| m.shares * px(&m.token, m.price))
                .sum()
        } else {
            t.shares * t.price
        };
    }
    (shares, if shares > 0.0 { dollars / shares } else { 0.0 })
}

#[cfg(test)]
mod tests {
    use super::*;
    use poly_core::rest::MakerFill;
    use serde_json::json;

    #[test]
    fn amounts_in_either_unit() {
        let ok = |v: Value, action, budget, limit| read(&Ok(v), action, budget, limit);
        let hit = Answer::Matched {
            shares: 10.0,
            avg_px: 0.5,
        };
        let v = json!({"success": true, "status": "matched", "makingAmount": "5", "takingAmount": "10"});
        assert_eq!(ok(v, Action::Buy, 5.2, 0.52), hit);
        let v = json!({"status": "matched", "makingAmount": "5000000", "takingAmount": "10000000"});
        assert_eq!(ok(v, Action::Buy, 5.2, 0.52), hit);
        let v = json!({"status": "matched", "makingAmount": "10", "takingAmount": "5"});
        assert_eq!(ok(v, Action::Sell, 10.0, 0.45), hit);
    }

    #[test]
    fn anything_doubtful_is_unknown() {
        let unknown = |v: Value| {
            let a = read(&Ok(v), Action::Buy, 5.2, 0.52);
            assert!(matches!(a, Answer::Unknown(_)), "{a:?}");
        };
        unknown(json!({"status": "delayed"}));
        unknown(json!({"status": "live"}));
        unknown(json!({}));
        unknown(json!({"status": "matched"}));
        unknown(json!({"status": "matched", "makingAmount": "0", "takingAmount": "0"}));
        // Far above the limit.
        unknown(json!({"status": "matched", "makingAmount": "5", "takingAmount": "6"}));
        for (code, text) in [
            (500, "could not process order"),
            (400, "order 0x1 is invalid. Duplicated."),
            (400, "order match delayed due to market conditions"),
            (425, "Too Early"),
        ] {
            assert!(matches!(refusal(code, text), Answer::Unknown(_)), "{text}");
        }
    }

    #[test]
    fn certain_refusals() {
        for (code, text, want) in [
            (400, "not enough balance / allowance", false),
            (
                400,
                "order is invalid. Price (0.5) breaks minimum tick size rule: 0.1",
                true,
            ),
            (401, "Unauthorized/Invalid api key", true),
            (
                503,
                "Trading is currently disabled. Check polymarket.com",
                true,
            ),
        ] {
            let Answer::Rejected { systematic, .. } = refusal(code, text) else {
                panic!("{text}");
            };
            assert_eq!(systematic, want, "{text}");
        }
    }

    #[test]
    fn trade_list_prices() {
        let t = |id: &str, status: &str, shares, makers: &[(&str, f64, f64)]| Trade {
            taker_order_id: id.into(),
            token: "up".into(),
            status: status.into(),
            price: 0.5,
            shares,
            makers: makers
                .iter()
                .map(|(token, price, shares)| MakerFill {
                    token: token.to_string(),
                    price: *price,
                    shares: *shares,
                })
                .collect(),
        };
        let list = [
            t(
                "0xA",
                "CONFIRMED",
                10.0,
                &[("up", 0.4, 5.0), ("down", 0.4, 5.0)],
            ),
            t("0xa", "FAILED", 7.0, &[]),
            t("0xb", "MINED", 3.0, &[]),
        ];
        assert_eq!(traded(&list, "0xa"), (10.0, 0.5));
        assert_eq!(traded(&list, "0xb"), (3.0, 0.5));
        assert_eq!(traded(&list, "0xc"), (0.0, 0.0));
    }
}

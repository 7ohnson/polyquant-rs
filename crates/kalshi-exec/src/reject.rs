//! What an HTTP error on a create request proves.

use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    /// The exchange refused it, so no order exists.
    Certain,
    /// Refused for lack of money. Also certain, but not a sign that something is broken.
    Funds,
    /// The order may exist: a timeout or server error, a client order id that is already taken, or an error
    /// we cannot read. It has to be looked up.
    Uncertain,
}

/// `body` must be complete: an error code cannot be read out of a truncated JSON text.
pub fn classify(status: u16, body: &str) -> Reject {
    if body.contains("order_already_exists") || body.to_lowercase().contains("duplicate") {
        return Reject::Uncertain;
    }
    let code = error_code(body);
    let funds = matches!(
        code.as_deref(),
        Some("insufficient_balance" | "insufficient_shard_balance")
    );
    match status {
        408 | 409 | 500.. => Reject::Uncertain,
        400..=499 if funds => Reject::Funds,
        401 | 429 => Reject::Certain,
        400 | 403 | 404 | 422 if code.is_some() => Reject::Certain,
        _ => Reject::Uncertain,
    }
}

/// The `code` of an error body, at the top level or under `error`.
fn error_code(body: &str) -> Option<String> {
    let v: Value = serde_json::from_str(body).ok()?;
    let code = |v: &Value| Some(v.get("code")?.as_str()?.to_string());
    code(&v)
        .or_else(|| code(v.get("error")?))
        .filter(|c| !c.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_readable_refusal_is_certain() {
        use Reject::*;
        let market = r#"{"error":{"code":"market_closed","message":"m"}}"#;
        for (status, body, want) in [
            (400, market, Certain),
            (404, r#"{"code":"market_not_found"}"#, Certain),
            (400, r#"{"code":"insufficient_balance"}"#, Funds),
            (
                404,
                r#"{"error":{"code":"insufficient_shard_balance"}}"#,
                Funds,
            ),
            (401, "", Certain),
            (429, "slow down", Certain),
            (400, "", Uncertain),
            (400, "<html>", Uncertain),
            (400, r#"{"error":{"code":""}}"#, Uncertain),
            (400, r#"{"error":{"code":"market_clo"#, Uncertain),
            (418, market, Uncertain),
            (409, market, Uncertain),
            (409, r#"{"code":"order_already_exists"}"#, Uncertain),
            (400, r#"{"code":"duplicate_order"}"#, Uncertain),
            (409, r#"{"code":"insufficient_balance"}"#, Uncertain),
            (408, market, Uncertain),
            (500, market, Uncertain),
            (503, r#"{"code":"insufficient_balance"}"#, Uncertain),
        ] {
            assert_eq!(classify(status, body), want, "{status} {body}");
        }
    }
}

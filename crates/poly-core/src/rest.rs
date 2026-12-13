//! CLOB and Gamma REST clients. Base URLs are injectable so tests run against a local server.

use crate::creds::{ApiCreds, Creds};
use crate::sign::{checksum, hex0x, l1_signature, l2_signature, Order, SignedOrder};
use crate::{now_ns, num, Interval};
use market::{Action, MarketMeta, Side, Venue};
use reqwest::Method;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

pub const CLOB_URL: &str = "https://clob.polymarket.com";
pub const GAMMA_URL: &str = "https://gamma-api.polymarket.com";

#[derive(Debug, Clone, PartialEq)]
pub enum RestError {
    /// The server answered with an error status. `message` is its `error` field, or the start of the body.
    Status { code: u16, message: String },
    /// No connection, so the request never left this machine.
    NotSent(String),
    /// No usable answer: timeout, broken connection, or a body we cannot read. For a write this means the
    /// request may or may not have been processed.
    NoAnswer(String),
}

impl fmt::Display for RestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Status { code, message } => write!(f, "HTTP {code}: {message}"),
            Self::NotSent(e) => write!(f, "not sent: {e}"),
            Self::NoAnswer(e) => write!(f, "no answer: {e}"),
        }
    }
}
impl std::error::Error for RestError {}

type Res<T> = Result<T, RestError>;

fn unreadable(what: &str) -> RestError {
    RestError::NoAnswer(format!("unexpected {what} response"))
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("polyquant")
        .build()
        .expect("static client configuration")
}

async fn send(req: reqwest::RequestBuilder) -> Res<Value> {
    let lost = |e: reqwest::Error| {
        let before_sending = e.is_connect();
        // The plain text only says "error sending request"; the reason is in the sources.
        let mut text = String::new();
        let e = e.without_url();
        let mut cause: Option<&dyn std::error::Error> = Some(&e);
        while let Some(c) = cause {
            text += &format!("{}{c}", if text.is_empty() { "" } else { ": " });
            cause = c.source();
        }
        if before_sending {
            RestError::NotSent(text)
        } else {
            RestError::NoAnswer(text)
        }
    };
    let resp = req.send().await.map_err(lost)?;
    let code = resp.status().as_u16();
    let body = resp.text().await.map_err(lost)?;
    let json = serde_json::from_str::<Value>(&body);
    if !(200..300).contains(&code) {
        let message = json
            .ok()
            .and_then(|v| Some(v.get("error").or(v.get("errorMsg"))?.as_str()?.to_string()))
            .unwrap_or_else(|| body.chars().take(200).collect());
        return Err(RestError::Status { code, message });
    }
    json.map_err(|_| unreadable("non-JSON"))
}

/// Public CLOB endpoints.
#[derive(Debug, Clone)]
pub struct Clob {
    http: reqwest::Client,
    base: String,
}

/// Trading parameters of one market, straight from the matching engine.
#[derive(Debug, Clone, PartialEq)]
pub struct MarketInfo {
    pub tick: f64,
    pub min_shares: f64,
    pub fee_rate: f64,
    pub neg_risk: bool,
    pub accepting_orders: bool,
}

impl Clob {
    pub fn new(base: &str) -> Self {
        Clob {
            http: http_client(),
            base: base.trim_end_matches('/').into(),
        }
    }

    async fn get(&self, path: &str) -> Res<Value> {
        send(self.http.get(format!("{}{path}", self.base))).await
    }

    /// Server clock, Unix seconds.
    pub async fn time(&self) -> Res<i64> {
        self.get("/time")
            .await?
            .as_i64()
            .ok_or_else(|| unreadable("time"))
    }

    /// Raw order book of one token: the same object as a WebSocket `book` message.
    pub async fn book(&self, token: &str) -> Res<Value> {
        self.get(&format!("/book?token_id={token}")).await
    }

    pub async fn tick_size(&self, token: &str) -> Res<f64> {
        num(&self.get(&format!("/tick-size?token_id={token}")).await?["minimum_tick_size"])
            .ok_or_else(|| unreadable("tick-size"))
    }

    pub async fn market_info(&self, condition_id: &str) -> Res<MarketInfo> {
        let v = self.get(&format!("/clob-markets/{condition_id}")).await?;
        let fee_rate = match &v["fd"] {
            Value::Null => 0.0,
            fd => fee_rate(&fd["r"], &fd["e"]).map_err(RestError::NoAnswer)?,
        };
        Ok(MarketInfo {
            tick: num(&v["mts"]).ok_or_else(|| unreadable("market"))?,
            min_shares: num(&v["mos"]).ok_or_else(|| unreadable("market"))?,
            fee_rate,
            neg_risk: v["nr"].as_bool().unwrap_or(false),
            accepting_orders: v["ao"].as_bool().unwrap_or(false),
        })
    }

    /// API credentials of this key: the existing ones, or new ones for a key that never had any.
    pub async fn derive_api_creds(&self, creds: &Creds) -> Res<ApiCreds> {
        let timestamp = self.time().await?;
        let call = |method: Method, path: &str| {
            let req = self
                .http
                .request(method, format!("{}{path}", self.base))
                .header("POLY_ADDRESS", checksum(&creds.signer.address()))
                .header("POLY_SIGNATURE", l1_signature(&creds.signer, timestamp, 0))
                .header("POLY_TIMESTAMP", timestamp)
                .header("POLY_NONCE", "0");
            send(req)
        };
        let v = match call(Method::GET, "/auth/derive-api-key").await {
            Err(RestError::Status {
                code: 400 | 404, ..
            }) => call(Method::POST, "/auth/api-key").await?,
            other => other?,
        };
        let field = |k: &str| v[k].as_str().filter(|s| !s.is_empty()).map(str::to_string);
        match (field("apiKey"), field("secret"), field("passphrase")) {
            (Some(key), Some(secret), Some(passphrase)) => Ok(ApiCreds {
                key,
                secret,
                passphrase,
            }),
            _ => Err(unreadable("api-key")),
        }
    }
}

/// `fee = rate * shares * p * (1 - p)`. The exchange can publish another exponent; computing fees with the
/// wrong formula would be worse than not trading the market.
fn fee_rate(rate: &Value, exponent: &Value) -> Result<f64, String> {
    match (num(rate), num(exponent)) {
        (Some(r), Some(e)) if r == 0.0 || e == 1.0 => Ok(r),
        other => Err(format!("unsupported fee schedule {other:?}")),
    }
}

/// Body of POST /order for a fill-and-kill order. The request signature covers this exact text.
pub fn order_body(order: &Order, signed: &SignedOrder, api_key: &str) -> String {
    let zero = hex0x(&[0; 32]);
    json!({
        "deferExec": false,
        "order": {
            "builder": zero,
            "expiration": "0",
            "maker": checksum(&order.maker),
            "makerAmount": order.maker_amount.to_string(),
            "metadata": zero,
            "salt": order.salt,
            "side": match order.side { Action::Buy => "BUY", Action::Sell => "SELL" },
            "signature": signed.signature,
            "signatureType": order.wallet.signature_type(),
            "signer": checksum(&signed.signer),
            "takerAmount": order.taker_amount.to_string(),
            "timestamp": order.timestamp_ms.to_string(),
            "tokenId": order.token_id,
        },
        "orderType": "FAK",
        "owner": api_key,
    })
    .to_string()
}

/// Dollars or shares, plus the spending approval of each exchange contract (lower-case address).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Balance {
    pub amount: f64,
    pub allowances: HashMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderState {
    /// `LIVE`, `MATCHED`, `CANCELED`, `CANCELED_MARKET_RESOLVED` or `INVALID`.
    pub status: String,
    pub matched: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MakerFill {
    pub token: String,
    pub price: f64,
    pub shares: f64,
}

/// One trade group of ours.
#[derive(Debug, Clone, PartialEq)]
pub struct Trade {
    pub taker_order_id: String,
    pub token: String,
    pub status: String,
    pub price: f64,
    pub shares: f64,
    pub makers: Vec<MakerFill>,
}

/// Authenticated CLOB endpoints of one account.
#[derive(Debug, Clone)]
pub struct Account {
    pub clob: Clob,
    creds: Creds,
    api: ApiCreds,
}

impl Account {
    /// Uses the stored API credentials, or derives them from the key. Refuses to start when the local clock
    /// is far off, because every request and order carries a timestamp.
    pub async fn connect(clob: Clob, creds: Creds) -> Res<Self> {
        // Never send credentials in clear text.
        kalshi_core::rest::check_url(&clob.base, "")
            .map_err(|e| RestError::NoAnswer(format!("{e:#}")))?;
        let skew = now_ns() / 1_000_000_000 - clob.time().await?;
        if skew.abs() > 10 {
            return Err(RestError::NoAnswer(format!(
                "local clock is {skew} s away from the exchange clock"
            )));
        }
        let api = match &creds.api {
            Some(a) => a.clone(),
            None => clob.derive_api_creds(&creds).await?,
        };
        Ok(Account { clob, creds, api })
    }

    pub fn creds(&self) -> &Creds {
        &self.creds
    }

    pub fn api(&self) -> &ApiCreds {
        &self.api
    }

    /// `query` starts with `?` or is empty. It is not part of the signed path.
    async fn call(&self, method: Method, path: &str, query: &str, body: String) -> Res<Value> {
        let ts = now_ns() / 1_000_000_000;
        let sig = l2_signature(&self.api.secret, ts, method.as_str(), path, &body)
            .ok_or_else(|| RestError::NoAnswer("the API secret is not valid base64".into()))?;
        let mut req = self
            .clob
            .http
            .request(method, format!("{}{path}{query}", self.clob.base))
            .header("POLY_ADDRESS", checksum(&self.creds.signer.address()))
            .header("POLY_API_KEY", &self.api.key)
            .header("POLY_PASSPHRASE", &self.api.passphrase)
            .header("POLY_TIMESTAMP", ts)
            .header("POLY_SIGNATURE", sig);
        if !body.is_empty() {
            req = req.header("Content-Type", "application/json").body(body);
        }
        send(req).await
    }

    async fn read(&self, path: &str, query: &str) -> Res<Value> {
        self.call(Method::GET, path, query, String::new()).await
    }

    /// True when the venue only lets this account reduce positions.
    pub async fn closed_only(&self) -> Res<bool> {
        self.read("/auth/ban-status/closed-only", "").await?["closed_only"]
            .as_bool()
            .ok_or_else(|| unreadable("closed-only"))
    }

    /// Collateral (pUSD) balance and approvals.
    pub async fn collateral(&self) -> Res<Balance> {
        let query = format!(
            "?asset_type=COLLATERAL&signature_type={}",
            self.creds.wallet.signature_type()
        );
        let v = self.read("/balance-allowance", &query).await?;
        let dollars = |v: &Value| num(v).map(|n| n / 1e6);
        Ok(Balance {
            amount: dollars(&v["balance"]).ok_or_else(|| unreadable("balance"))?,
            allowances: v["allowances"]
                .as_object()
                .into_iter()
                .flatten()
                .filter_map(|(k, v)| Some((k.to_lowercase(), dollars(v)?)))
                .collect(),
        })
    }

    /// Text to pass to [`Account::post_order`].
    pub fn order_body(&self, order: &Order, signed: &SignedOrder) -> String {
        order_body(order, signed, &self.api.key)
    }

    pub async fn post_order(&self, body: String) -> Res<Value> {
        self.call(Method::POST, "/order", "", body).await
    }

    /// `None` when the exchange does not know the id.
    pub async fn order(&self, id: &str) -> Res<Option<OrderState>> {
        let v = match self.read(&format!("/data/order/{id}"), "").await {
            Ok(Value::Null) | Err(RestError::Status { code: 404, .. }) => return Ok(None),
            other => other?,
        };
        if v["id"].as_str().map(str::to_lowercase) != Some(id.to_lowercase()) {
            return Err(unreadable("order"));
        }
        Ok(Some(OrderState {
            status: v["status"]
                .as_str()
                .ok_or_else(|| unreadable("order"))?
                .trim_start_matches("ORDER_STATUS_")
                .to_uppercase(),
            matched: num(&v["size_matched"]).ok_or_else(|| unreadable("order"))?,
        }))
    }

    /// Whether the exchange confirmed the cancel.
    pub async fn cancel(&self, id: &str) -> Res<bool> {
        let body = json!({ "orderID": id }).to_string();
        let v = self.call(Method::DELETE, "/order", "", body).await?;
        Ok(v["canceled"]
            .as_array()
            .is_some_and(|a| a.iter().any(|x| x == id)))
    }

    /// All our trades in one market, every page.
    pub async fn trades(&self, condition_id: &str) -> Res<Vec<Trade>> {
        let mut out = Vec::new();
        let mut cursor = "MA==".to_string();
        for _ in 0..100 {
            let query = format!("?market={condition_id}&next_cursor={cursor}");
            let v = self.read("/data/trades", &query).await?;
            for t in v["data"].as_array().ok_or_else(|| unreadable("trades"))? {
                out.push(parse_trade(t).ok_or_else(|| unreadable("trades"))?);
            }
            match v["next_cursor"].as_str() {
                None | Some("" | "LTE=") => return Ok(out),
                Some(next) if next == cursor => break,
                Some(next) => cursor = next.into(),
            }
        }
        Err(unreadable("trades pagination"))
    }
}

fn parse_trade(t: &Value) -> Option<Trade> {
    let text = |v: &Value| v.as_str().map(str::to_string);
    let makers = t["maker_orders"].as_array().map(Vec::as_slice);
    Some(Trade {
        taker_order_id: text(&t["taker_order_id"])?,
        token: text(&t["asset_id"])?,
        status: text(&t["status"])?
            .trim_start_matches("TRADE_STATUS_")
            .into(),
        price: num(&t["price"])?,
        shares: num(&t["size"])?,
        makers: makers
            .unwrap_or_default()
            .iter()
            .map(|m| {
                Some(MakerFill {
                    token: text(&m["asset_id"])?,
                    price: num(&m["price"])?,
                    shares: num(&m["matched_amount"])?,
                })
            })
            .collect::<Option<_>>()?,
    })
}

/// Market metadata and official results.
#[derive(Debug, Clone)]
pub struct Gamma {
    http: reqwest::Client,
    base: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GammaMarket {
    pub meta: MarketMeta,
    /// Dollars one Up share pays, once the market has resolved officially. A Down share pays the rest.
    pub up_payout: Option<f64>,
}

impl GammaMarket {
    /// The winner. `None` while unresolved, and for the rare market that pays both sides a part.
    pub fn result(&self) -> Option<Side> {
        match self.up_payout {
            Some(1.0) => Some(Side::Up),
            Some(0.0) => Some(Side::Down),
            _ => None,
        }
    }
}

/// Slug of the market of `asset` that opens at `open_ts`.
pub fn slug(asset: &str, interval: Interval, open_ts: i64) -> String {
    format!(
        "{}-updown-{}-{open_ts}",
        asset.to_lowercase(),
        interval.as_str()
    )
}

impl Gamma {
    pub fn new(base: &str) -> Self {
        Gamma {
            http: http_client(),
            base: base.trim_end_matches('/').into(),
        }
    }

    /// `Ok(None)` when the market does not exist (yet).
    pub async fn market(&self, slug: &str) -> Res<Option<GammaMarket>> {
        // A CDN in front of this API keeps answers for five minutes, which would delay strikes and results by
        // as much. The changing parameter makes every request a new one.
        let url = format!("{}/markets/slug/{slug}?t={}", self.base, now_ns());
        match send(self.http.get(url)).await {
            Err(RestError::Status { code: 404, .. }) => Ok(None),
            Err(e) => Err(e),
            Ok(v) => parse_market(&v, slug)
                .map(Some)
                .map_err(|e| RestError::NoAnswer(format!("{slug}: {e}"))),
        }
    }
}

/// Some list fields are JSON arrays, others are JSON arrays inside a string.
fn list(v: &Value) -> Vec<String> {
    let inner = v.as_str().and_then(|s| serde_json::from_str(s).ok());
    inner
        .as_ref()
        .unwrap_or(v)
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str().map(str::to_string))
        .collect()
}

/// Checks everything an order depends on. A market we cannot fully read is an error, never a guess.
pub fn parse_market(v: &Value, slug: &str) -> Result<GammaMarket, String> {
    if v["slug"].as_str() != Some(slug) {
        return Err("slug mismatch".into());
    }
    let parts: Vec<&str> = slug.split('-').collect();
    let (asset, interval, open_ts) = match parts[..] {
        [asset, "updown", interval, open] => (
            asset.to_uppercase(),
            Interval::parse(interval).ok_or("unknown interval")?,
            open.parse::<i64>().map_err(|_| "bad open time")?,
        ),
        _ => return Err("not an up/down market".into()),
    };
    let close_ts = open_ts + interval.secs();
    let end = v["endDate"]
        .as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .ok_or("missing end date")?;
    if (end.timestamp() - close_ts).abs() > 1 {
        return Err("end date disagrees with the slug".into());
    }
    let version = v["version"].as_str().unwrap_or("v1");
    let (tokens, resolved) = match version {
        "v2" => (list(&v["positionIds"]), v["resolutionStatus"] == "resolved"),
        "v1" => (
            list(&v["clobTokenIds"]),
            v["umaResolutionStatus"] == "resolved",
        ),
        other => return Err(format!("unsupported protocol version {other}")),
    };
    let outcomes = list(&v["outcomes"]);
    let at = |name: &str| outcomes.iter().position(|o| o == name);
    let (Some(up), Some(down), 2, 2) = (at("Up"), at("Down"), outcomes.len(), tokens.len()) else {
        return Err("expected exactly the outcomes Up and Down with one token each".into());
    };
    if tokens[0] == tokens[1] || tokens.iter().any(|t| crate::sign::parse_u256(t).is_none()) {
        return Err("bad token ids".into());
    }
    let prices = list(&v["outcomePrices"]);
    let price = |i: usize| prices.get(i).and_then(|p| p.parse::<f64>().ok());
    let up_payout = match (price(up), price(down)) {
        (Some(u), Some(d)) if resolved && u >= 0.0 && d >= 0.0 && (u + d - 1.0).abs() < 1e-9 => {
            Some(u)
        }
        _ => None,
    };
    let fee = match v["feesEnabled"].as_bool() {
        Some(false) => 0.0,
        _ => fee_rate(&v["feeSchedule"]["rate"], &v["feeSchedule"]["exponent"])?,
    };
    Ok(GammaMarket {
        meta: MarketMeta {
            venue: Venue::Polymarket,
            id: slug.into(),
            asset,
            open_ts,
            close_ts,
            strike: num(&v["events"][0]["eventMetadata"]["priceToBeat"]),
            up_token: tokens[up].clone(),
            down_token: tokens[down].clone(),
            condition_id: v["conditionId"]
                .as_str()
                .ok_or("missing condition id")?
                .into(),
            neg_risk: v["negRisk"].as_bool().ok_or("missing negRisk")?,
            tick: num(&v["orderPriceMinTickSize"])
                .filter(|t| *t > 0.0)
                .ok_or("missing tick size")?,
            min_shares: num(&v["orderMinSize"]).ok_or("missing minimum size")?,
            fee_rate: fee,
        },
        up_payout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gamma_row() -> Value {
        json!({
            "slug": "btc-updown-15m-1700001000",
            "version": "v2",
            "conditionId": "0x01",
            "endDate": "2023-11-14T22:45:00Z",
            "outcomes": "[\"Up\", \"Down\"]",
            "outcomePrices": "[\"0.585\", \"0.415\"]",
            "clobTokenIds": "[\"11\", \"12\"]",
            "positionIds": ["21", "22"],
            "orderPriceMinTickSize": 0.01,
            "orderMinSize": 5,
            "negRisk": false,
            "feesEnabled": true,
            "feeSchedule": {"exponent": 1, "rate": 0.05, "takerOnly": true},
            "resolutionStatus": "active",
            "events": [{"eventMetadata": {"priceToBeat": 36000.5}}],
        })
    }

    const SLUG: &str = "btc-updown-15m-1700001000";

    #[test]
    fn reads_a_market() {
        let m = parse_market(&gamma_row(), SLUG).unwrap();
        assert_eq!(m.result(), None);
        assert_eq!(m.meta.asset, "BTC");
        assert_eq!((m.meta.open_ts, m.meta.close_ts), (1700001000, 1700001900));
        assert_eq!((&*m.meta.up_token, &*m.meta.down_token), ("21", "22"));
        assert_eq!(m.meta.strike, Some(36000.5));
        assert_eq!(m.meta.fee_rate, 0.05);
        let mut v1 = gamma_row();
        v1["version"] = "v1".into();
        assert_eq!(parse_market(&v1, SLUG).unwrap().meta.up_token, "11");
    }

    #[test]
    fn token_order_follows_the_outcome_names() {
        let mut v = gamma_row();
        v["outcomes"] = "[\"Down\", \"Up\"]".into();
        assert_eq!(parse_market(&v, SLUG).unwrap().meta.up_token, "22");
    }

    #[test]
    fn a_price_of_one_is_a_result_only_after_resolution() {
        let mut v = gamma_row();
        v["outcomePrices"] = "[\"0\", \"1\"]".into();
        assert_eq!(parse_market(&v, SLUG).unwrap().result(), None);
        v["resolutionStatus"] = "resolved".into();
        assert_eq!(parse_market(&v, SLUG).unwrap().result(), Some(Side::Down));
        v["outcomePrices"] = "[\"0.5\", \"0.5\"]".into();
        let m = parse_market(&v, SLUG).unwrap();
        assert_eq!((m.result(), m.up_payout), (None, Some(0.5)));
        v["outcomePrices"] = "[\"1\", \"1\"]".into();
        assert_eq!(parse_market(&v, SLUG).unwrap().up_payout, None);
    }

    #[test]
    fn refuses_what_it_cannot_read() {
        for (field, value) in [
            ("slug", json!("eth-updown-15m-1700001000")),
            ("endDate", json!("2023-11-14T23:45:00Z")),
            ("outcomes", json!("[\"Yes\", \"No\"]")),
            ("positionIds", json!(["21"])),
            ("positionIds", json!(["21", "x"])),
            ("version", json!("v9")),
            ("feeSchedule", json!({"exponent": 2, "rate": 0.05})),
            ("feeSchedule", Value::Null),
            ("orderPriceMinTickSize", Value::Null),
        ] {
            let mut v = gamma_row();
            v[field] = value;
            assert!(parse_market(&v, SLUG).is_err(), "{field}");
        }
    }
}

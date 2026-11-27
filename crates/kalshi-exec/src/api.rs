use crate::clock::Clock;
use crate::limiter::{endpoint_class, parse_retry_after, RateLimiter};
use crate::parse::{parse_balance, Balance};
use kalshi_core::pyfmt::py_float_repr;
use kalshi_core::rest::{Rest, SendError, SendErrorKind};
use kalshi_journal::py_json_loads;
use serde_json::{Map, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pace {
    Wait,
    Now { keep: u32 },
}

#[derive(Debug, Clone, PartialEq)]
pub enum CallError {
    Http { code: u16, text: String },
    RateLimited(Option<f64>),
    Transport(SendError),
    BadJson(String),
    NotSent(String),
    Deferred(f64),
}

impl CallError {
    pub fn not_sent(&self) -> bool {
        matches!(self, CallError::NotSent(_) | CallError::Deferred(_))
            || matches!(self, CallError::Transport(e) if e.kind == SendErrorKind::NotSent)
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Http { code, text } => write!(f, "HTTP {code}: {}", trunc(text, 300)),
            CallError::RateLimited(ra) => write!(
                f,
                "REST 429 限速(Retry-After={})",
                ra.map(py_float_repr).unwrap_or_else(|| "None".into())
            ),
            CallError::Transport(e) => write!(f, "{e}"),
            CallError::BadJson(m) => write!(f, "JSONDecodeError: {m}"),
            CallError::NotSent(m) => write!(f, "NotSent: {m}"),
            CallError::Deferred(s) => write!(f, "Deferred: 限流,还要等 {s:.1} s"),
        }
    }
}

impl std::error::Error for CallError {}

pub const HTTP_ERR_TEXT_MAX: usize = 4096;

pub fn trunc(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

pub(crate) fn id_ok(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn ticker_ok(t: &str) -> bool {
    !t.is_empty()
        && t.len() <= 128
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

pub struct Api {
    rest: Rest,
    clock: Arc<dyn Clock>,
    limiter: Mutex<RateLimiter>,
    pub post_timeout: Duration,
    pub get_timeout: Duration,
}

impl Api {
    pub fn new(rest: Rest, clock: Arc<dyn Clock>, limiter: RateLimiter) -> Result<Self, String> {
        if !rest.has_auth() {
            return Err("下单接口需要签名 key".into());
        }
        Ok(Api {
            rest,
            clock,
            limiter: Mutex::new(limiter),
            post_timeout: Duration::from_secs(5),
            get_timeout: Duration::from_secs(5),
        })
    }

    pub fn rest(&self) -> &Rest {
        &self.rest
    }

    pub fn limiter(&self) -> RateLimiter {
        self.limiter.lock().map(|g| g.clone()).unwrap_or_default()
    }

    fn with_limiter<T>(&self, f: impl FnOnce(&mut RateLimiter) -> T) -> Option<T> {
        self.limiter.lock().ok().map(|mut g| f(&mut g))
    }

    pub(crate) async fn call(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<Value, CallError> {
        self.call_w(method, path, query, body, Pace::Wait).await
    }

    pub(crate) async fn call_w(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
        pace: Pace,
    ) -> Result<Value, CallError> {
        let is_get = method == "GET";
        if is_get {
            let now = self.clock.mono();
            if let Pace::Now { keep } = pace {
                match self.with_limiter(|l| l.try_reserve_keep(now, keep)) {
                    Some(Ok(())) => {}
                    Some(Err(left)) => return Err(CallError::Deferred(left)),
                    None => return Err(CallError::NotSent("限流器锁坏了".into())),
                }
            } else {
                let w = self.with_limiter(|l| l.reserve(now)).unwrap_or(0.0);
                if w > 0.0 {
                    self.clock.sleep(w).await;
                }
            }
        }
        let timeout = if is_get {
            self.get_timeout
        } else {
            self.post_timeout
        };
        let r = self
            .rest
            .send_signed(method, path, query, body, timeout)
            .await
            .map_err(CallError::Transport)?;
        if r.status == 429 {
            let ra = parse_retry_after(r.retry_after.as_deref(), self.clock.wall());
            let now = self.clock.mono();
            let ep = endpoint_class(method, path, query);
            self.with_limiter(|l| l.on_429(now, ra, Some(ep)));
            if is_get {
                return Err(CallError::RateLimited(ra));
            }
        }
        if r.status >= 400 {
            return Err(CallError::Http {
                code: r.status,
                text: trunc(&r.text, HTTP_ERR_TEXT_MAX),
            });
        }
        if is_get {
            self.with_limiter(|l| l.on_success());
        }
        if r.text.is_empty() {
            return Ok(Value::Object(Map::new()));
        }
        py_json_loads(&r.text).map_err(|e| CallError::BadJson(trunc(&e.to_string(), 200)))
    }

    pub(crate) async fn create(&self, body: &[u8]) -> Result<Value, CallError> {
        self.call("POST", "/portfolio/events/orders", &[], Some(body))
            .await
    }

    pub async fn get_order(&self, order_id: &str) -> Result<Value, CallError> {
        self.get_order_w(order_id, Pace::Wait).await
    }

    pub(crate) async fn get_order_w(&self, order_id: &str, pace: Pace) -> Result<Value, CallError> {
        if !id_ok(order_id) {
            return Err(CallError::NotSent(format!("单号不合格: {order_id:?}")));
        }
        self.call_w(
            "GET",
            &format!("/portfolio/orders/{order_id}"),
            &[],
            None,
            pace,
        )
        .await
    }

    pub async fn list_orders(
        &self,
        ticker: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>), CallError> {
        self.list_w("/portfolio/orders", "orders", ticker, cursor, Pace::Wait)
            .await
    }

    pub async fn list_fills(
        &self,
        ticker: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>), CallError> {
        self.list_w("/portfolio/fills", "fills", ticker, cursor, Pace::Wait)
            .await
    }

    pub(crate) async fn list_w(
        &self,
        path: &str,
        key: &str,
        ticker: &str,
        cursor: Option<&str>,
        pace: Pace,
    ) -> Result<(Vec<Value>, Option<String>), CallError> {
        if !ticker_ok(ticker) {
            return Err(CallError::NotSent(format!("ticker 不合格: {ticker:?}")));
        }
        let mut q = vec![("ticker", ticker), ("limit", "1000")];
        if let Some(c) = cursor.filter(|c| !c.is_empty()) {
            q.push(("cursor", c));
        }
        let v = self.call_w("GET", path, &q, None, pace).await?;
        let items = match v.get(key) {
            Some(Value::Array(a)) => a.clone(),
            _ => {
                return Err(CallError::BadJson(trunc(
                    &format!("列表响应没有 {key} 数组: {v}"),
                    200,
                )))
            }
        };
        let next = match v.get("cursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(c)) if c.is_empty() => None,
            Some(Value::String(c)) => Some(c.clone()),
            Some(other) => {
                return Err(CallError::BadJson(trunc(
                    &format!("列表响应的 cursor 不是字符串: {other}"),
                    200,
                )))
            }
        };
        Ok((items, next))
    }

    pub async fn cancel(&self, order_id: &str, ticker: &str) -> Result<Value, CallError> {
        if !id_ok(order_id) || !ticker_ok(ticker) {
            return Err(CallError::NotSent(format!(
                "单号或 ticker 不合格: {order_id:?} {ticker:?}"
            )));
        }
        self.call(
            "DELETE",
            &format!("/portfolio/events/orders/{order_id}"),
            &[("market_ticker", ticker)],
            None,
        )
        .await
    }

    pub async fn balance(&self, shard_index: Option<i64>) -> Result<Balance, CallError> {
        self.balance_w(shard_index, Pace::Wait).await
    }

    pub(crate) async fn balance_w(
        &self,
        shard_index: Option<i64>,
        pace: Pace,
    ) -> Result<Balance, CallError> {
        let v = self
            .call_w("GET", "/portfolio/balance", &[], None, pace)
            .await?;
        parse_balance(&v, shard_index).map_err(CallError::BadJson)
    }

    pub(crate) async fn positions_w(
        &self,
        pace: Pace,
    ) -> Result<std::collections::HashMap<String, f64>, CallError> {
        let mut out = std::collections::HashMap::new();
        let mut cursor = String::new();
        for _ in 0..20 {
            let mut q: Vec<(&str, &str)> = vec![("limit", "1000")];
            if !cursor.is_empty() {
                q.push(("cursor", cursor.as_str()));
            }
            let v = self
                .call_w("GET", "/portfolio/positions", &q, None, pace)
                .await?;
            let list = v
                .get("market_positions")
                .and_then(Value::as_array)
                .ok_or_else(|| CallError::BadJson("持仓响应没有 market_positions".into()))?;
            for p in list {
                let t = p
                    .get("ticker")
                    .and_then(Value::as_str)
                    .ok_or_else(|| CallError::BadJson("持仓行没有 ticker".into()))?;
                let num = |k: &str| -> Option<f64> {
                    match p.get(k)? {
                        Value::String(x) => x.trim().parse::<f64>().ok(),
                        Value::Number(n) => n.as_f64(),
                        _ => None,
                    }
                };
                let n = num("position_fp")
                    .or_else(|| num("position"))
                    .filter(|x| x.is_finite())
                    .ok_or_else(|| CallError::BadJson(format!("持仓行 {t} 没有可读的 position_fp / position")))?;
                *out.entry(t.to_string()).or_insert(0.0) += n;
            }
            cursor = v
                .get("cursor")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if cursor.is_empty() {
                return Ok(out);
            }
        }
        Err(CallError::BadJson("持仓翻页超过 20 页".into()))
    }

    pub async fn market(&self, ticker: &str) -> Result<Value, CallError> {
        self.market_w(ticker, Pace::Wait).await
    }

    pub(crate) async fn market_w(&self, ticker: &str, pace: Pace) -> Result<Value, CallError> {
        if !ticker_ok(ticker) {
            return Err(CallError::NotSent(format!("ticker 不合格: {ticker:?}")));
        }
        let v = self
            .call_w("GET", &format!("/markets/{ticker}"), &[], None, pace)
            .await?;
        Ok(v.get("market")
            .cloned()
            .unwrap_or_else(|| Value::Object(Map::new())))
    }
}

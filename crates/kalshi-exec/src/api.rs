use crate::clock::Clock;
use crate::limiter::{endpoint_class, parse_retry_after, RateLimiter};
use crate::parse::{parse_balance, Balance};
use kalshi_core::pyfmt::py_float_repr;
use kalshi_core::rest::{Rest, SendError, SendErrorKind};
use kalshi_journal::py_json_loads;
use serde_json::{Map, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub enum CallError {
    Http { code: u16, text: String },
    RateLimited(Option<f64>),
    Transport(SendError),
    BadJson(String),
    NotSent(String),
}

impl CallError {
    pub fn not_sent(&self) -> bool {
        matches!(self, CallError::NotSent(_))
            || matches!(self, CallError::Transport(e) if e.kind == SendErrorKind::NotSent)
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Http { code, text } => write!(f, "HTTP {code}: {text}"),
            CallError::RateLimited(ra) => write!(
                f,
                "REST 429 限速(Retry-After={})",
                ra.map(py_float_repr).unwrap_or_else(|| "None".into())
            ),
            CallError::Transport(e) => write!(f, "{e}"),
            CallError::BadJson(m) => write!(f, "JSONDecodeError: {m}"),
            CallError::NotSent(m) => write!(f, "NotSent: {m}"),
        }
    }
}

impl std::error::Error for CallError {}

pub fn trunc(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

fn id_ok(id: &str) -> bool {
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

    pub async fn call(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<Value, CallError> {
        let is_get = method == "GET";
        if is_get {
            let now = self.clock.mono();
            let wait = self.with_limiter(|l| l.reserve(now)).unwrap_or(0.0);
            if wait > 0.0 {
                self.clock.sleep(wait).await;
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
                text: trunc(&r.text, 300),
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

    pub async fn create(&self, body: &[u8]) -> Result<Value, CallError> {
        self.call("POST", "/portfolio/events/orders", &[], Some(body))
            .await
    }

    pub async fn get_order(&self, order_id: &str) -> Result<Value, CallError> {
        if !id_ok(order_id) {
            return Err(CallError::NotSent(format!("单号不合格: {order_id:?}")));
        }
        self.call("GET", &format!("/portfolio/orders/{order_id}"), &[], None)
            .await
    }

    pub async fn list_orders(
        &self,
        ticker: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>), CallError> {
        if !ticker_ok(ticker) {
            return Err(CallError::NotSent(format!("ticker 不合格: {ticker:?}")));
        }
        let mut q = vec![("ticker", ticker), ("limit", "1000")];
        if let Some(c) = cursor.filter(|c| !c.is_empty()) {
            q.push(("cursor", c));
        }
        let v = self.call("GET", "/portfolio/orders", &q, None).await?;
        let orders = match v.get("orders") {
            Some(Value::Array(a)) => a.clone(),
            _ => Vec::new(),
        };
        let next = v
            .get("cursor")
            .and_then(Value::as_str)
            .filter(|c| !c.is_empty())
            .map(str::to_string);
        Ok((orders, next))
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
        let v = self.call("GET", "/portfolio/balance", &[], None).await?;
        parse_balance(&v, shard_index).map_err(CallError::BadJson)
    }

    pub async fn market(&self, ticker: &str) -> Result<Value, CallError> {
        if !ticker_ok(ticker) {
            return Err(CallError::NotSent(format!("ticker 不合格: {ticker:?}")));
        }
        let v = self
            .call("GET", &format!("/markets/{ticker}"), &[], None)
            .await?;
        Ok(v.get("market")
            .cloned()
            .unwrap_or_else(|| Value::Object(Map::new())))
    }
}

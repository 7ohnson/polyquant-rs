//! The portfolio endpoints.

use crate::clock::Clock;
use crate::limiter::{parse_retry_after, RateLimiter};
use crate::req::path_safe;
use kalshi_core::rest::{Rest, SendError, SendErrorKind};
use serde_json::Value;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub enum CallError {
    /// Status 400 or above, with the whole body.
    Http { status: u16, body: String },
    /// No connection, no answer in time, or a broken answer. The request may have been processed.
    Transport(SendError),
    /// Success status, unreadable content.
    BadAnswer(String),
    /// Nothing was sent.
    NotSent(String),
    /// Rate limited, by our own bucket or by a 429. Try again later; says nothing about the order.
    Later,
}

impl CallError {
    pub fn not_sent(&self) -> bool {
        match self {
            CallError::NotSent(_) | CallError::Later => true,
            CallError::Transport(e) => e.kind == SendErrorKind::NotSent,
            _ => false,
        }
    }
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallError::Http { status, body } => write!(f, "HTTP {status}: {}", trunc(body)),
            CallError::Transport(e) => write!(f, "{e}"),
            CallError::BadAnswer(m) => write!(f, "unreadable answer: {}", trunc(m)),
            CallError::NotSent(m) => write!(f, "not sent: {m}"),
            CallError::Later => write!(f, "rate limited, try again in a moment"),
        }
    }
}

impl std::error::Error for CallError {}

/// Enough of a text for the event log.
pub(crate) fn trunc(s: &str) -> String {
    s.chars().take(300).collect()
}

pub struct Api {
    rest: Rest,
    clock: Arc<dyn Clock>,
    limiter: Mutex<RateLimiter>,
    timeout: Duration,
}

/// One page of a list: the items and the cursor of the next page.
pub type Page = (Vec<Value>, Option<String>);

impl Api {
    /// `rest` must have been built with an API key.
    pub fn new(rest: Rest, clock: Arc<dyn Clock>, timeout: Duration) -> Result<Self, String> {
        if !rest.has_auth() {
            return Err("placing orders needs an API key".into());
        }
        Ok(Api {
            rest,
            clock,
            // Well below the basic tier's read limit, which market data polling shares.
            limiter: Mutex::new(RateLimiter::new(2.0, 2)),
            timeout,
        })
    }

    fn limiter<T>(&self, f: impl FnOnce(&mut RateLimiter) -> T) -> T {
        f(&mut self.limiter.lock().unwrap_or_else(PoisonError::into_inner))
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<Value, CallError> {
        let r = self
            .rest
            .send_signed(method, path, query, body, self.timeout)
            .await
            .map_err(CallError::Transport)?;
        if r.status == 429 {
            let after = parse_retry_after(r.retry_after.as_deref(), self.clock.wall());
            self.limiter(|l| l.on_429(self.clock.mono(), after));
        }
        if r.status >= 400 {
            return Err(CallError::Http {
                status: r.status,
                body: r.text,
            });
        }
        serde_json::from_str(&r.text).map_err(|e| CallError::BadAnswer(e.to_string()))
    }

    /// A GET takes a token and leaves `keep` for more urgent ones, or gives [`CallError::Later`].
    async fn get(&self, path: &str, query: &[(&str, &str)], keep: u32) -> Result<Value, CallError> {
        let now = self.clock.mono();
        if self.limiter(|l| l.take(now, keep)).is_err() {
            return Err(CallError::Later);
        }
        match self.call("GET", path, query, None).await {
            Err(CallError::Http { status: 429, .. }) => Err(CallError::Later),
            Ok(v) => {
                self.limiter(RateLimiter::on_success);
                Ok(v)
            }
            e => e,
        }
    }

    pub(crate) async fn create(&self, body: &Value) -> Result<Value, CallError> {
        let body = body.to_string();
        self.call(
            "POST",
            "/portfolio/events/orders",
            &[],
            Some(body.as_bytes()),
        )
        .await
    }

    pub(crate) async fn cancel(&self, order_id: &str, ticker: &str) -> Result<(), CallError> {
        check_path(order_id)?;
        self.call(
            "DELETE",
            &format!("/portfolio/events/orders/{order_id}"),
            &[("market_ticker", ticker)],
            None,
        )
        .await
        .map(drop)
    }

    pub(crate) async fn order(&self, order_id: &str, keep: u32) -> Result<Value, CallError> {
        check_path(order_id)?;
        let mut v = self
            .get(&format!("/portfolio/orders/{order_id}"), &[], keep)
            .await?;
        object(&mut v, "order")
    }

    /// One page of `orders` or `fills` of a market. The API cannot filter by client order id.
    pub(crate) async fn list(
        &self,
        what: &str,
        ticker: &str,
        cursor: Option<&str>,
        keep: u32,
    ) -> Result<Page, CallError> {
        let mut q = vec![("ticker", ticker), ("limit", "1000")];
        q.extend(cursor.map(|c| ("cursor", c)));
        let mut v = self.get(&format!("/portfolio/{what}"), &q, keep).await?;
        let Some(Value::Array(items)) = v.get_mut(what).map(Value::take) else {
            return Err(CallError::BadAnswer(format!("no '{what}' array")));
        };
        let next = match v.get("cursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(c)) if c.is_empty() => None,
            Some(Value::String(c)) => Some(c.clone()),
            Some(_) => return Err(CallError::BadAnswer("cursor is not a string".into())),
        };
        Ok((items, next))
    }

    pub(crate) async fn balance(&self, shard: Option<i64>, keep: u32) -> Result<f64, CallError> {
        let v = self.get("/portfolio/balance", &[], keep).await?;
        crate::parse::parse_balance(&v, shard).map_err(CallError::BadAnswer)
    }

    pub(crate) async fn market(&self, ticker: &str, keep: u32) -> Result<Value, CallError> {
        check_path(ticker)?;
        let mut v = self.get(&format!("/markets/{ticker}"), &[], keep).await?;
        object(&mut v, "market")
    }
}

fn check_path(s: &str) -> Result<(), CallError> {
    if path_safe(s) {
        Ok(())
    } else {
        Err(CallError::NotSent(format!("{s:?} cannot go into a URL")))
    }
}

fn object(v: &mut Value, k: &str) -> Result<Value, CallError> {
    match v.get_mut(k).map(Value::take) {
        Some(o @ Value::Object(_)) => Ok(o),
        _ => Err(CallError::BadAnswer(format!("no '{k}' object"))),
    }
}

use crate::sign::Signer;
use crate::API;
use anyhow::{bail, Context, Result};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

#[derive(Clone)]
pub struct Rest {
    http: reqwest::Client,
    base: String,
    auth: Option<(String, Arc<Signer>)>,
    min_interval: Duration,
    last: Arc<Mutex<Option<Instant>>>,
}

impl Rest {
    pub fn new(base: &str, auth: Option<(String, Arc<Signer>)>) -> Result<Self> {
        let mut b = reqwest::Client::builder();
        if base.contains("://127.0.0.1") || base.contains("://localhost") {
            b = b.no_proxy();
        }
        let http = b
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30))
            .tcp_nodelay(true)
            .user_agent("polyquant-kalshi-rs/0.1")
            .build()?;
        Ok(Rest {
            http,
            base: base.trim_end_matches('/').to_string(),
            auth,
            min_interval: Duration::from_millis(250),
            last: Arc::new(Mutex::new(None)),
        })
    }

    pub fn with_min_interval(mut self, d: Duration) -> Self {
        self.min_interval = d;
        self
    }

    async fn pace(&self) {
        let mut last = self.last.lock().await;
        if let Some(t) = *last {
            let at = t + self.min_interval;
            if at > Instant::now() {
                tokio::time::sleep_until(at).await;
            }
        }
        *last = Some(Instant::now());
    }

    pub async fn get(&self, path: &str, query: &[(&str, &str)], signed: bool) -> Result<Value> {
        self.get_opt(path, query, signed, false)
            .await?
            .context("unexpected 404")
    }

    pub async fn get_opt(
        &self,
        path: &str,
        query: &[(&str, &str)],
        signed: bool,
        missing_ok: bool,
    ) -> Result<Option<Value>> {
        self.pace().await;
        let full = format!("{API}{path}");
        let mut req = self.http.get(format!("{}{}", self.base, full)).query(query);
        if signed {
            let Some((kid, signer)) = &self.auth else {
                bail!("该接口需要鉴权,但未配置 key");
            };
            for (k, v) in signer.auth_headers(kid, "GET", &full) {
                req = req.header(k, v);
            }
        }
        let r = req.send().await.with_context(|| format!("GET {path}"))?;
        let st = r.status();
        if st.as_u16() == 429 {
            bail!("REST 429 限速");
        }
        if missing_ok && st.as_u16() == 404 {
            return Ok(None);
        }
        if !st.is_success() {
            let body = r.text().await.unwrap_or_default();
            let hint = if st.as_u16() == 401 {
                "(签名/key id/环境不匹配或时钟偏差)"
            } else {
                ""
            };
            bail!(
                "GET {path} HTTP {}{hint}: {}",
                st.as_u16(),
                body.chars().take(160).collect::<String>()
            );
        }
        Ok(Some(r.json().await?))
    }

    fn markets_of(v: Value) -> Vec<Value> {
        match v.get("markets") {
            Some(Value::Array(a)) => a.clone(),
            _ => Vec::new(),
        }
    }

    pub async fn market(&self, ticker: &str) -> Result<Option<Value>> {
        Ok(self
            .get_opt(&format!("/markets/{ticker}"), &[], false, true)
            .await?
            .and_then(|v| v.get("market").cloned()))
    }

    pub async fn window_markets(
        &self,
        series: &str,
        min_close_ts: i64,
        max_close_ts: i64,
    ) -> Result<Vec<Value>> {
        let (lo, hi) = (min_close_ts.to_string(), max_close_ts.to_string());
        let q = [
            ("series_ticker", series),
            ("min_close_ts", lo.as_str()),
            ("max_close_ts", hi.as_str()),
            ("limit", "20"),
        ];
        Ok(Self::markets_of(self.get("/markets", &q, false).await?))
    }

    pub async fn open_markets(&self, series: &str) -> Result<Vec<Value>> {
        let q = [
            ("series_ticker", series),
            ("status", "open"),
            ("limit", "20"),
        ];
        Ok(Self::markets_of(self.get("/markets", &q, false).await?))
    }

    pub async fn settled_markets(&self, series: &str) -> Result<Vec<Value>> {
        let q = [
            ("series_ticker", series),
            ("status", "settled"),
            ("limit", "20"),
        ];
        Ok(Self::markets_of(self.get("/markets", &q, false).await?))
    }

    pub async fn exchange_status(&self) -> Result<Value> {
        self.get("/exchange/status", &[], false).await
    }

    pub async fn balance(&self) -> Result<Value> {
        self.get("/portfolio/balance", &[], true).await
    }

    pub fn has_auth(&self) -> bool {
        self.auth.is_some()
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub async fn send_signed(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
    ) -> std::result::Result<RawResponse, SendError> {
        let Some((kid, signer)) = &self.auth else {
            return Err(SendError {
                kind: SendErrorKind::NotSent,
                msg: "未配置 key,请求没有发出".into(),
            });
        };
        let m = reqwest::Method::from_bytes(method.as_bytes()).map_err(|_| SendError {
            kind: SendErrorKind::NotSent,
            msg: format!("非法方法 {method},请求没有发出"),
        })?;
        let full = format!("{API}{path}");
        let mut req = self
            .http
            .request(m, format!("{}{}", self.base, full))
            .timeout(timeout);
        if !query.is_empty() {
            req = req.query(query);
        }
        for (k, v) in signer.auth_headers(kid, method, &full) {
            req = req.header(k, v);
        }
        req = req.header("Content-Type", "application/json");
        if let Some(b) = body {
            req = req.body(b.to_vec());
        }
        let r = req
            .send()
            .await
            .map_err(|e| SendError::from_reqwest(method, path, &e))?;
        let status = r.status().as_u16();
        let retry_after = r
            .headers()
            .get("Retry-After")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = r
            .bytes()
            .await
            .map_err(|e| SendError::from_reqwest(method, path, &e))?;
        Ok(RawResponse {
            status,
            retry_after,
            text: String::from_utf8_lossy(&bytes).into_owned(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawResponse {
    pub status: u16,
    pub retry_after: Option<String>,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendErrorKind {
    NotSent,
    Timeout,
    Connect,
    Body,
    Other,
}

impl SendErrorKind {
    pub fn label(self) -> &'static str {
        match self {
            SendErrorKind::NotSent => "NotSent",
            SendErrorKind::Timeout => "Timeout",
            SendErrorKind::Connect => "ConnectionError",
            SendErrorKind::Body => "ResponseBodyError",
            SendErrorKind::Other => "RequestError",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendError {
    pub kind: SendErrorKind,
    pub msg: String,
}

impl SendError {
    fn from_reqwest(method: &str, path: &str, e: &reqwest::Error) -> Self {
        let kind = if e.is_timeout() {
            SendErrorKind::Timeout
        } else if e.is_connect() {
            SendErrorKind::Connect
        } else if e.is_body() || e.is_decode() {
            SendErrorKind::Body
        } else {
            SendErrorKind::Other
        };
        let mut msg = format!("{method} {path}: {e}");
        if let Some(src) = std::error::Error::source(e) {
            msg.push_str(&format!(" ({src})"));
        }
        SendError { kind, msg }
    }
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind.label(), self.msg)
    }
}

impl std::error::Error for SendError {}

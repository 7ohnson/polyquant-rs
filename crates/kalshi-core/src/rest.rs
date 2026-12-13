//! REST client. Market data needs no signature; portfolio endpoints do.
//!
//! The same client sends orders, so it is strict about where a request goes: https unless the host is a
//! loopback IP, no redirects, and with a key no proxy from the environment either. Without a key the usual
//! `HTTPS_PROXY` applies.

use crate::sign::Signer;
use crate::API;
use anyhow::{bail, ensure, Context, Result};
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

/// Check a configured URL: exactly `scheme://host[:port]` plus `path`, encrypted unless the host is a
/// loopback IP literal. `localhost` does not count as loopback because the resolver decides where it points.
pub fn check_url(raw: &str, path: &str) -> Result<reqwest::Url> {
    // The URL parser turns `\` into `/`, which lets a string look like a different host than it is.
    ensure!(!raw.contains('\\'), "URL must not contain a backslash");
    let u = reqwest::Url::parse(raw).context("bad URL")?;
    let host = u.host_str().context("URL has no host")?;
    ensure!(
        u.username().is_empty() && u.password().is_none(),
        "URL must not contain credentials (host {host})"
    );
    ensure!(
        u.path().trim_end_matches('/') == path && u.query().is_none() && u.fragment().is_none(),
        "URL for host {host} must have the path '{path}' and nothing after it"
    );
    let loopback = host
        .trim_matches(['[', ']'])
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback());
    match u.scheme() {
        "https" | "wss" => {}
        "http" | "ws" if loopback => {}
        s => bail!("{s}:// is not allowed for host {host}, use https:// or wss://"),
    }
    Ok(u)
}

impl Rest {
    /// `base` is `https://host[:port]` without `/trade-api/v2`. `auth` is (key id, signer).
    pub fn new(base: &str, auth: Option<(String, Arc<Signer>)>) -> Result<Self> {
        let url = check_url(base, "")?;
        ensure!(
            url.scheme().starts_with("http"),
            "REST base must be https://"
        );
        let mut http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        if auth.is_some() || url.scheme() == "http" {
            http = http.no_proxy();
        }
        let http = http
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30))
            .tcp_nodelay(true)
            .user_agent(concat!("polyquant/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Rest {
            http,
            base: url.as_str().trim_end_matches('/').to_string(),
            auth,
            min_interval: Duration::from_millis(250),
            last: Arc::new(Mutex::new(None)),
        })
    }

    /// Minimum spacing of the `get*` calls of this client and its clones. Default 250 ms.
    pub fn with_min_interval(mut self, d: Duration) -> Self {
        self.min_interval = d;
        self
    }

    pub fn has_auth(&self) -> bool {
        self.auth.is_some()
    }

    /// Base URL without `/trade-api/v2`.
    pub fn base(&self) -> &str {
        &self.base
    }

    async fn pace(&self) {
        let mut last = self.last.lock().await;
        if let Some(t) = *last {
            tokio::time::sleep_until(t + self.min_interval).await;
        }
        *last = Some(Instant::now());
    }

    /// Paced GET of `API + path`, with auth headers when `signed`.
    pub async fn get(&self, path: &str, query: &[(&str, &str)], signed: bool) -> Result<Value> {
        self.get_opt(path, query, signed, false)
            .await?
            .context("unexpected 404")
    }

    /// Like [`Rest::get`]; with `missing_ok` a 404 is `None`.
    pub async fn get_opt(
        &self,
        path: &str,
        query: &[(&str, &str)],
        signed: bool,
        missing_ok: bool,
    ) -> Result<Option<Value>> {
        self.pace().await;
        let full = format!("{API}{path}");
        let mut req = self.http.get(format!("{}{full}", self.base)).query(query);
        if signed {
            let Some((kid, signer)) = &self.auth else {
                bail!("GET {path} needs an API key and none is configured");
            };
            for (k, v) in signer.auth_headers(kid, "GET", &full) {
                req = req.header(k, v);
            }
        }
        let r = req.send().await.with_context(|| format!("GET {path}"))?;
        let st = r.status();
        if st.as_u16() == 429 {
            bail!("GET {path}: HTTP 429 rate limited");
        }
        if missing_ok && st.as_u16() == 404 {
            return Ok(None);
        }
        if !st.is_success() {
            let body = r.text().await.unwrap_or_default();
            let hint = if st.as_u16() == 401 {
                " (signature, key id or environment mismatch, or clock skew)"
            } else {
                ""
            };
            bail!(
                "GET {path}: HTTP {}{hint}: {}",
                st.as_u16(),
                body.chars().take(160).collect::<String>()
            );
        }
        Ok(Some(r.json().await?))
    }

    fn markets_of(mut v: Value) -> Vec<Value> {
        match v.get_mut("markets").map(Value::take) {
            Some(Value::Array(a)) => a,
            _ => Vec::new(),
        }
    }

    /// One market, or `None` while it does not exist yet.
    pub async fn market(&self, ticker: &str) -> Result<Option<Value>> {
        Ok(self
            .get_opt(&format!("/markets/{ticker}"), &[], false, true)
            .await?
            .and_then(|v| v.get("market").cloned()))
    }

    /// Markets closing within [min, max] in any status; the caller filters.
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

    async fn by_status(&self, series: &str, status: &str) -> Result<Vec<Value>> {
        let q = [
            ("series_ticker", series),
            ("status", status),
            ("limit", "20"),
        ];
        Ok(Self::markets_of(self.get("/markets", &q, false).await?))
    }

    pub async fn open_markets(&self, series: &str) -> Result<Vec<Value>> {
        self.by_status(series, "open").await
    }

    pub async fn settled_markets(&self, series: &str) -> Result<Vec<Value>> {
        self.by_status(series, "settled").await
    }

    /// Full books of several markets as (ticker, `orderbook_fp` object).
    pub async fn orderbooks(&self, tickers: &[String]) -> Result<Vec<(String, Value)>> {
        let q: Vec<(&str, &str)> = tickers.iter().map(|t| ("tickers", t.as_str())).collect();
        let mut v = self.get("/markets/orderbooks", &q, false).await?;
        let Some(Value::Array(rows)) = v.get_mut("orderbooks").map(Value::take) else {
            bail!("GET /markets/orderbooks: no 'orderbooks' array in the answer");
        };
        Ok(rows
            .into_iter()
            .filter_map(|mut r| {
                let t = r.get("ticker")?.as_str()?.to_string();
                Some((t, r.get_mut("orderbook_fp")?.take()))
            })
            .collect())
    }

    pub async fn exchange_status(&self) -> Result<Value> {
        self.get("/exchange/status", &[], false).await
    }

    pub async fn balance(&self) -> Result<Value> {
        self.get("/portfolio/balance", &[], true).await
    }

    /// Signed request for the order layer.
    ///
    /// - Not paced: the caller owns rate limiting, and waiting here would age the signature.
    /// - Any HTTP status comes back as `Ok`, including 429 and 5xx; the caller classifies it. `Err` means the
    ///   transport failed, and only [`SendErrorKind::NotSent`] proves that nothing reached the exchange.
    /// - A 3xx is an `Err`: the first host has already seen the request, so its fate is unknown.
    /// - `timeout` covers everything from connect to the last body byte.
    ///
    /// Error text never contains request headers.
    pub async fn send_signed(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
    ) -> std::result::Result<RawResponse, SendError> {
        let not_sent = |msg: String| SendError {
            kind: SendErrorKind::NotSent,
            msg,
        };
        let Some((kid, signer)) = &self.auth else {
            return Err(not_sent("no API key configured, request not sent".into()));
        };
        let m = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|_| not_sent(format!("bad method {method}, request not sent")))?;
        let full = format!("{API}{path}");
        let mut req = self
            .http
            .request(m, format!("{}{full}", self.base))
            .timeout(timeout)
            .header("Content-Type", "application/json");
        if !query.is_empty() {
            req = req.query(query);
        }
        for (k, v) in signer.auth_headers(kid, method, &full) {
            req = req.header(k, v);
        }
        if let Some(b) = body {
            req = req.body(b.to_vec());
        }
        let r = req
            .send()
            .await
            .map_err(|e| SendError::from_reqwest(method, path, &e))?;
        let status = r.status().as_u16();
        if (300..400).contains(&status) {
            return Err(SendError {
                kind: SendErrorKind::Other,
                msg: format!("{method} {path}: HTTP {status} redirect not followed"),
            });
        }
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

/// Answer to [`Rest::send_signed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawResponse {
    pub status: u16,
    pub retry_after: Option<String>,
    pub text: String,
}

/// `NotSent` proves the request never left. After any other kind the exchange may have processed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendErrorKind {
    NotSent,
    Timeout,
    Connect,
    /// Headers arrived but the body did not complete.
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
        // reqwest prints only the URL; its source names the actual cause.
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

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
    pin: Option<(String, u16)>,
    tap: Option<Tap>,
}

#[derive(Debug, Clone)]
pub struct TapRecord {
    pub method: String,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub req_body: Option<String>,
    pub status: Option<u16>,
    pub body: String,
    pub error: Option<String>,
    pub t_send: f64,
    pub t_recv: f64,
}

pub type Tap = Arc<dyn Fn(&TapRecord) + Send + Sync>;

fn wall_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub const REST_PATHS: &[&str] = &[""];
pub const WS_PATHS: &[&str] = &["/trade-api/ws/v2"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrictUrl {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub loopback: bool,
}

pub fn strict_url(raw: &str, paths: &[&str]) -> std::result::Result<StrictUrl, String> {
    if raw.is_empty() {
        return Err("地址为空".into());
    }
    if let Some(c) = raw.chars().find(|c| {
        !c.is_ascii()
            || c.is_ascii_whitespace()
            || c.is_ascii_control()
            || matches!(c, '\\' | '@' | '%' | '?' | '#')
    }) {
        return Err(format!("地址含不许的字符 {c:?}"));
    }
    if raw.contains("..") {
        return Err("地址含 ..".into());
    }
    let Some((scheme, rest)) = raw.split_once("://") else {
        return Err("地址缺协议(scheme://)".into());
    };
    let scheme = scheme.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "https" | "ws" | "wss") {
        return Err(format!("协议 {scheme} 不许(只许 http / https / ws / wss)"));
    }
    let (auth, raw_path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let url = reqwest::Url::parse(raw).map_err(|e| format!("地址解析失败:{e}"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("地址不许带用户信息".into());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("地址不许带 query / fragment".into());
    }
    let host_raw = url.host_str().ok_or("地址没有主机")?.to_string();
    let (raw_host, raw_port) = if auth.starts_with('[') {
        let end = auth.find(']').ok_or("IPv6 主机缺 ]")?;
        let tail = &auth[end + 1..];
        let port = match tail.strip_prefix(':') {
            Some(p) => Some(p),
            None if tail.is_empty() => None,
            None => return Err(format!("主机 {host_raw} 之后有多余字符")),
        };
        (&auth[..=end], port)
    } else {
        match auth.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (auth, None),
        }
    };
    if raw_host.to_ascii_lowercase() != host_raw {
        return Err(format!(
            "主机写法与解析结果({host_raw})不一致(十进制 / 八进制 / 短写 IP 等一律拒)"
        ));
    }
    if host_raw.is_empty() || host_raw.ends_with('.') || host_raw.contains("..") {
        return Err(format!("主机 {host_raw} 不许(空、末尾点)"));
    }
    if host_raw.split('.').any(|l| l.starts_with("xn--")) {
        return Err(format!("主机 {host_raw} 不许(国际化域名)"));
    }
    let port = url
        .port_or_known_default()
        .ok_or_else(|| format!("主机 {host_raw} 没有端口"))?;
    if let Some(p) = raw_port {
        if p != port.to_string() {
            return Err(format!("主机 {host_raw} 的端口写法不规范"));
        }
    }
    let path = url.path().trim_end_matches('/');
    if raw_path.trim_end_matches('/') != path || !paths.contains(&path) {
        return Err(format!("主机 {host_raw} 之后的路径不许(只许 {paths:?})"));
    }
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let loopback = host
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback());
    Ok(StrictUrl {
        scheme,
        host,
        port,
        loopback,
    })
}

impl Rest {
    pub fn new_strict(base: &str, auth: Option<(String, Arc<Signer>)>) -> Result<Self> {
        let s = strict_url(base, REST_PATHS).map_err(|e| anyhow::anyhow!("REST 基址:{e}"))?;
        anyhow::ensure!(
            matches!(s.scheme.as_str(), "http" | "https"),
            "REST 基址只许 http / https"
        );
        anyhow::ensure!(
            s.loopback || s.scheme == "https",
            "REST 基址:非回环地址只许 https(主机 {})",
            s.host
        );
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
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
            pin: Some((s.host, s.port)),
            tap: None,
        })
    }

    pub fn pinned(&self) -> Option<(&str, u16)> {
        self.pin.as_ref().map(|(h, p)| (h.as_str(), *p))
    }

    fn check_pin(&self, url: &str) -> std::result::Result<(), String> {
        let Some((h, p)) = &self.pin else {
            return Ok(());
        };
        if url.contains("..")
            || url.chars().any(|c| {
                !c.is_ascii()
                    || c.is_ascii_whitespace()
                    || c.is_ascii_control()
                    || matches!(c, '\\' | '@' | '#')
            })
        {
            return Err("请求路径含不许的字符,请求没有发出".into());
        }
        let u = reqwest::Url::parse(url).map_err(|e| format!("请求地址解析失败:{e}"))?;
        let host = u
            .host_str()
            .unwrap_or("")
            .trim_start_matches('[')
            .trim_end_matches(']');
        if host != h || u.port_or_known_default() != Some(*p) || !u.username().is_empty() {
            return Err(format!(
                "请求主机 {host} 与钉住的 {h}:{p} 不符,请求没有发出"
            ));
        }
        Ok(())
    }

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
            pin: None,
            tap: None,
        })
    }

    pub fn with_tap(mut self, tap: Tap) -> Self {
        self.tap = Some(tap);
        self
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
        let url = format!("{}{}", self.base, full);
        if let Err(e) = self.check_pin(&url) {
            bail!("GET {}: {e}", path.chars().take(80).collect::<String>());
        }
        let mut req = self.http.get(url).query(query);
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
        if self.auth.is_none() {
            return Err(SendError {
                kind: SendErrorKind::NotSent,
                msg: "未配置 key,请求没有发出".into(),
            });
        }
        self.send_tapped(method, path, query, body, timeout, true)
            .await
    }

    pub async fn send_public(
        &self,
        path: &str,
        query: &[(&str, &str)],
        timeout: Duration,
    ) -> std::result::Result<RawResponse, SendError> {
        self.send_tapped("GET", path, query, None, timeout, false)
            .await
    }

    async fn send_tapped(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
        signed: bool,
    ) -> std::result::Result<RawResponse, SendError> {
        let t_send = wall_now();
        let r = self
            .send_inner(method, path, query, body, timeout, signed)
            .await;
        if let Some(tap) = &self.tap {
            let rec = TapRecord {
                method: method.to_string(),
                path: format!("{API}{path}"),
                query: query
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                req_body: body.map(|b| String::from_utf8_lossy(b).into_owned()),
                status: r.as_ref().ok().map(|x| x.status),
                body: r.as_ref().map(|x| x.text.clone()).unwrap_or_default(),
                error: r.as_ref().err().map(|e| e.to_string()),
                t_send,
                t_recv: wall_now(),
            };
            tap(&rec);
        }
        r
    }

    async fn send_inner(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
        signed: bool,
    ) -> std::result::Result<RawResponse, SendError> {
        let m = reqwest::Method::from_bytes(method.as_bytes()).map_err(|_| SendError {
            kind: SendErrorKind::NotSent,
            msg: format!("非法方法 {method},请求没有发出"),
        })?;
        let full = format!("{API}{path}");
        let url = format!("{}{}", self.base, full);
        if let Err(e) = self.check_pin(&url) {
            return Err(SendError {
                kind: SendErrorKind::NotSent,
                msg: format!("{method}: {e}"),
            });
        }
        let mut req = self.http.request(m, url).timeout(timeout);
        if !query.is_empty() {
            req = req.query(query);
        }
        if signed {
            let Some((kid, signer)) = &self.auth else {
                return Err(SendError {
                    kind: SendErrorKind::NotSent,
                    msg: "未配置 key,请求没有发出".into(),
                });
            };
            for (k, v) in signer.auth_headers(kid, method, &full) {
                req = req.header(k, v);
            }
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
        if self.pin.is_some() && (300..400).contains(&status) {
            return Err(SendError {
                kind: SendErrorKind::Other,
                msg: format!("{method} {path}: HTTP {status} 重定向,不跟随"),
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

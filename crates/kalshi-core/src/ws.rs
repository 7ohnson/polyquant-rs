//! WebSocket building blocks: signed handshake, command frames, zero-copy frame header, sequence-gap test.
//! Reconnect, backoff and stale detection belong to the caller's event loop.

use crate::sign::Signer;
use crate::WS_PATH;
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Connect with auth headers signed for this attempt. Plain `ws://` is accepted only for a loopback IP, so a
/// mistyped URL cannot send the key id in clear text.
pub async fn connect(
    url: &str,
    key_id: &str,
    signer: &Signer,
    timeout: Duration,
) -> Result<WsStream> {
    crate::rest::check_url(url, WS_PATH)?;
    let mut req = url.into_client_request().context("bad WebSocket URL")?;
    for (k, v) in signer.auth_headers(key_id, "GET", WS_PATH) {
        req.headers_mut().insert(k, HeaderValue::from_str(&v)?);
    }
    open(req, timeout).await
}

fn limits() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(1 << 22))
        .max_frame_size(Some(1 << 22))
}

/// Connect to a public feed. Honours `HTTPS_PROXY` for `wss://`, which a signed connection never does.
pub async fn connect_public(url: &str, timeout: Duration) -> Result<WsStream> {
    let req = url.into_client_request().context("bad WebSocket URL")?;
    let proxy = ["HTTPS_PROXY", "https_proxy"]
        .iter()
        .find_map(|k| std::env::var(k).ok().filter(|v| !v.is_empty()));
    let Some(proxy) = proxy.filter(|_| url.starts_with("wss://")) else {
        return open(req, timeout).await;
    };
    let fut = async {
        let host = req.uri().host().context("URL has no host")?;
        let target = format!("{host}:{}", req.uri().port_u16().unwrap_or(443));
        let tcp = tunnel(&proxy, &target).await.context("HTTPS_PROXY")?;
        let (ws, _) =
            tokio_tungstenite::client_async_tls_with_config(req, tcp, Some(limits()), None).await?;
        Ok(ws)
    };
    tokio::time::timeout(timeout, fut)
        .await
        .context("WebSocket handshake timed out")?
}

/// HTTP CONNECT through `proxy` to `host:port`.
async fn tunnel(proxy: &str, target: &str) -> Result<TcpStream> {
    let p = reqwest::Url::parse(proxy).context("bad proxy URL")?;
    anyhow::ensure!(
        p.scheme() == "http" && p.username().is_empty(),
        "only http:// proxies without a password are supported"
    );
    let addr = (
        p.host_str().context("proxy URL has no host")?,
        p.port_or_known_default().unwrap_or(80),
    );
    let mut tcp = TcpStream::connect(addr).await?;
    let req = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
    tcp.write_all(req.as_bytes()).await?;
    // Byte by byte, so that nothing after the header is swallowed.
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        anyhow::ensure!(head.len() < 8192, "proxy answer too long");
        head.push(tcp.read_u8().await?);
    }
    let head = String::from_utf8_lossy(&head);
    let status = head.lines().next().unwrap_or("");
    anyhow::ensure!(
        status.split(' ').nth(1) == Some("200"),
        "proxy refused the tunnel: {status}"
    );
    Ok(tcp)
}

async fn open(req: Request, timeout: Duration) -> Result<WsStream> {
    let fut = tokio_tungstenite::connect_async_with_config(req, Some(limits()), true);
    let (ws, _resp) = tokio::time::timeout(timeout, fut)
        .await
        .context("WebSocket handshake timed out")?
        .context("WebSocket handshake failed")?;
    Ok(ws)
}

/// Command frame text.
pub fn cmd_text(id: i64, cmd: &str, params: Value) -> String {
    json!({"id": id, "cmd": cmd, "params": params}).to_string()
}

pub fn subscribe_markets_params(channel: &str, tickers: &[String]) -> Value {
    json!({"channels": [channel], "market_tickers": tickers})
}

pub fn subscribe_index_params(channel: &str, index_ids: &[String]) -> Value {
    json!({"channels": [channel], "index_ids": index_ids})
}

pub fn unsubscribe_params(sid: i64) -> Value {
    json!({"sids": [sid]})
}

/// action = "add_markets" | "delete_markets"
pub fn update_params(sid: i64, tickers: &[String], action: &str) -> Value {
    json!({"sids": [sid], "market_tickers": tickers, "action": action})
}

/// Frame header. `msg` stays raw text so that the hot path parses only what it needs.
#[derive(Deserialize)]
pub struct FrameHead<'a> {
    #[serde(rename = "type", borrow, default)]
    pub typ: Cow<'a, str>,
    #[serde(default)]
    pub id: Option<i64>,
    #[serde(default)]
    pub sid: Option<i64>,
    #[serde(default)]
    pub seq: Option<i64>,
    #[serde(borrow, default)]
    pub msg: Option<&'a RawValue>,
    /// Exchange send time.
    #[serde(default)]
    pub sending_ts_ms: Option<i64>,
}

/// True when both numbers are known and frames are missing between them.
#[inline]
pub fn seq_gap(last: Option<i64>, seq: Option<i64>) -> bool {
    matches!((last, seq), (Some(l), Some(s)) if s != l + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tunnel_through_a_proxy() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            for answer in ["200 OK\r\n\r\nhi", "403 Forbidden\r\n\r\n"] {
                let (mut s, _) = l.accept().await.unwrap();
                let mut buf = [0u8; 512];
                let n = s.read(&mut buf).await.unwrap();
                assert!(buf[..n].starts_with(b"CONNECT example.com:443 HTTP/1.1\r\n"));
                let answer = format!("HTTP/1.1 {answer}");
                s.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        let mut s = tunnel(&proxy, "example.com:443").await.unwrap();
        let mut rest = [0u8; 2];
        s.read_exact(&mut rest).await.unwrap();
        assert_eq!(&rest, b"hi");
        assert!(tunnel(&proxy, "example.com:443").await.is_err());
        assert!(tunnel("socks5://127.0.0.1:1", "x:1").await.is_err());
    }

    #[test]
    fn head_and_gap() {
        let t = r#"{"type":"orderbook_delta","sid":3,"seq":9,"msg":{"market_ticker":"T","price_dollars":"0.5"}}"#;
        let h: FrameHead = serde_json::from_str(t).unwrap();
        assert_eq!(
            (h.typ.as_ref(), h.sid, h.seq),
            ("orderbook_delta", Some(3), Some(9))
        );
        assert!(h.msg.unwrap().get().starts_with("{\"market_ticker\""));
        assert!(seq_gap(Some(1), Some(3)));
        assert!(!seq_gap(Some(1), Some(2)) && !seq_gap(None, Some(5)) && !seq_gap(Some(1), None));
        let c: Value = serde_json::from_str(&cmd_text(
            2,
            "update_subscription",
            update_params(7, &["A".into()], "add_markets"),
        ))
        .unwrap();
        assert_eq!(
            c["params"],
            json!({"sids": [7], "market_tickers": ["A"], "action": "add_markets"})
        );
    }
}

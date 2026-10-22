use crate::sign::Signer;
use crate::WS_PATH;
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub async fn connect(
    url: &str,
    key_id: &str,
    signer: &Signer,
    timeout: Duration,
) -> Result<WsStream> {
    let mut req = url.into_client_request().context("WS URL 非法")?;
    for (k, v) in signer.auth_headers(key_id, "GET", WS_PATH) {
        req.headers_mut().insert(k, HeaderValue::from_str(&v)?);
    }
    let cfg = WebSocketConfig::default()
        .max_message_size(Some(1 << 22))
        .max_frame_size(Some(1 << 22));
    let fut = tokio_tungstenite::connect_async_with_config(req, Some(cfg), true);
    let (ws, _resp) = tokio::time::timeout(timeout, fut)
        .await
        .context("WS 握手超时")?
        .context("WS 握手失败")?;
    Ok(ws)
}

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
    #[serde(default)]
    pub sending_ts_ms: Option<i64>,
}

#[inline]
pub fn seq_gap(last: Option<i64>, seq: Option<i64>) -> bool {
    matches!((last, seq), (Some(l), Some(s)) if s != l + 1)
}

#[cfg(test)]
mod tests {
    use super::*;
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

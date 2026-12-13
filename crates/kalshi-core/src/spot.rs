//! Public Coinbase Exchange prices, emitted as `Event::Index`. No key needed.
//!
//! This is one exchange's last trade, not the CF Benchmarks index that Kalshi settles on. It is close enough
//! for paper trading next to [`crate::feed::run_keyless`], and not a substitute for the real index with money.

use crate::backoff::Backoff;
use crate::parse::{num, parse_iso};
use crate::{wall_ns, ws};
use ::market::Event;
use anyhow::{bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

pub const COINBASE_WS: &str = "wss://ws-feed.exchange.coinbase.com";
/// Heartbeats arrive every second, so this much silence means a dead connection.
const STALE: Duration = Duration::from_secs(10);

/// Stream `<asset>-USD` for each asset until the receiver is dropped, reconnecting as needed.
///
/// An outage produces no event, because `Event::Feed` speaks for the order books. It shows as an index that
/// stops ticking, which the consumer has to treat as stale anyway.
pub async fn run<S: AsRef<str>>(assets: &[S], url: &str, tx: mpsc::Sender<Event>) -> Result<()> {
    if assets.is_empty() {
        bail!("no assets given");
    }
    let products: Vec<String> = assets
        .iter()
        .map(|a| format!("{}-USD", a.as_ref().to_ascii_uppercase()))
        .collect();
    let reconnect = async {
        let mut backoff = Backoff::new(1.0, 30.0, 60.0);
        loop {
            let started = tokio::time::Instant::now();
            let why = match session(&products, url, &tx).await {
                Ok(()) => "connection closed".to_string(),
                Err(e) => format!("{e:#}"),
            };
            let wait = backoff.next(started.elapsed().as_secs_f64());
            tracing::warn!("spot feed down, retrying in {wait:.1} s: {why}");
            tokio::time::sleep(Duration::from_secs_f64(wait)).await;
        }
    };
    tokio::select! {
        _ = tx.closed() => Ok(()),
        r = reconnect => r,
    }
}

async fn session(products: &[String], url: &str, tx: &mpsc::Sender<Event>) -> Result<()> {
    let mut sock = ws::connect_public(url, Duration::from_secs(10)).await?;
    let sub =
        json!({"type": "subscribe", "product_ids": products, "channels": ["ticker", "heartbeat"]});
    sock.send(Message::Text(sub.to_string().into())).await?;
    let mut last = HashMap::new();
    loop {
        let m = tokio::time::timeout(STALE, sock.next())
            .await
            .context("no data")?;
        match m {
            Some(Ok(Message::Text(t))) => {
                if let Some(e) = on_text(t.as_str(), wall_ns(), &mut last)? {
                    let _ = tx.send(e).await;
                }
            }
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(e.into()),
            None => return Ok(()),
        }
    }
}

/// A heartbeat repeats the last price at its own time: no trade happened, so the price still stands. Without
/// it a quiet coin would look like a dead feed.
fn on_text(text: &str, recv_ns: i64, last: &mut HashMap<String, f64>) -> Result<Option<Event>> {
    let v: Value = serde_json::from_str(text).context("unreadable frame")?;
    let product = v["product_id"].as_str().unwrap_or("");
    let px = match v["type"].as_str().unwrap_or("") {
        "ticker" => num(v.get("price")).filter(|p| *p > 0.0),
        "heartbeat" => last.get(product).copied(),
        "error" => bail!("subscription rejected: {v}"),
        _ => None,
    };
    let (Some(px), Some(src_ts)) = (px, parse_iso(v.get("time"))) else {
        return Ok(None);
    };
    last.insert(product.to_string(), px);
    Ok(Some(Event::Index {
        recv_ns,
        asset: product.trim_end_matches("-USD").to_string(),
        px,
        src_ts,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticker_then_heartbeat() {
        let mut last = HashMap::new();
        let hb = r#"{"type":"heartbeat","product_id":"BTC-USD","time":"2023-11-14T22:13:21.5Z"}"#;
        assert_eq!(on_text(hb, 1, &mut last).unwrap(), None, "no price yet");
        let t = r#"{"type":"ticker","product_id":"BTC-USD","price":"100.5","time":"2023-11-14T22:13:20.250000Z"}"#;
        let want = |recv_ns, src_ts| Event::Index {
            recv_ns,
            asset: "BTC".into(),
            px: 100.5,
            src_ts,
        };
        assert_eq!(
            on_text(t, 2, &mut last).unwrap(),
            Some(want(2, 1_700_000_000.25))
        );
        assert_eq!(
            on_text(hb, 3, &mut last).unwrap(),
            Some(want(3, 1_700_000_001.5))
        );
        assert_eq!(
            on_text(r#"{"type":"subscriptions"}"#, 4, &mut last).unwrap(),
            None
        );
        assert!(on_text(r#"{"type":"error","message":"x"}"#, 5, &mut last).is_err());
    }
}

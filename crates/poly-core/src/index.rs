//! The settlement reference stream.
//!
//! Up/down markets settle on a 60-second average of the Chainlink price. Polymarket relays the underlying
//! one-second prices over a WebSocket that needs two things: CLOB API credentials and a Chainlink Data
//! Streams API key of your own (the "Username" shown at <https://app.chain.link>). There is no keyless version
//! any more, which is why [`crate::feed::IndexSource`] also offers a public substitute.

use crate::creds::ApiCreds;
use crate::{now_ns, num};
use futures_util::{SinkExt, StreamExt};
use kalshi_core::backoff::Backoff;
use kalshi_core::ws;
use market::Event;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

pub const INDEX_WS: &str = "wss://ws-live-v2.polymarket.com/ws";

/// Prices come once a second.
const STALE: Duration = Duration::from_secs(15);

enum Stop {
    /// Worth another attempt.
    Retry(String),
    /// The credentials or the request are wrong. Retrying cannot help, and the server bans hammering.
    Fatal(String),
}

/// Streams the settlement index of `assets` until the receiver is dropped. Returns an error only when the
/// server refuses the credentials or the subscription.
pub async fn run(
    assets: &[String],
    url: &str,
    api: &ApiCreds,
    chainlink_key: &str,
    tx: mpsc::Sender<Event>,
) -> Result<(), String> {
    let mut backoff = Backoff::new(1.0, 30.0, 60.0);
    loop {
        let started = tokio::time::Instant::now();
        let why = tokio::select! {
            _ = tx.closed() => return Ok(()),
            stop = session(assets, url, api, chainlink_key, &tx) => match stop {
                Stop::Retry(why) => why,
                Stop::Fatal(why) => return Err(format!("settlement index: {why}")),
            },
        };
        let wait = backoff.next(started.elapsed().as_secs_f64());
        tracing::warn!("settlement index down, retrying in {wait:.1} s: {why}");
        tokio::time::sleep(Duration::from_secs_f64(wait)).await;
    }
}

async fn session(
    assets: &[String],
    url: &str,
    api: &ApiCreds,
    chainlink_key: &str,
    tx: &mpsc::Sender<Event>,
) -> Stop {
    if let Err(e) = kalshi_core::rest::check_url(url, "/ws") {
        return Stop::Fatal(format!("{e:#}"));
    }
    let mut sock = match ws::connect_public(url, Duration::from_secs(10)).await {
        Ok(s) => s,
        Err(e) => return Stop::Retry(format!("{e:#}")),
    };
    let auth = json!({
        "op": "auth",
        "rid": "auth",
        "auth": {"apiKey": api.key, "secret": api.secret, "passphrase": api.passphrase},
        "chainlink_api_key": chainlink_key,
    });
    if let Err(e) = sock.send(Message::Text(auth.to_string().into())).await {
        return Stop::Retry(e.to_string());
    }
    loop {
        let text = match tokio::time::timeout(STALE, sock.next()).await {
            Err(_) => return Stop::Retry("no data".into()),
            Ok(None) => return Stop::Retry("connection closed".into()),
            Ok(Some(Err(e))) => return Stop::Retry(e.to_string()),
            Ok(Some(Ok(Message::Text(t)))) => t,
            Ok(Some(Ok(Message::Close(frame)))) => {
                let code = frame.map_or(1006, |f| u16::from(f.code));
                return match code {
                    4001 | 4008 => Stop::Fatal(format!("server closed the connection: {code}")),
                    _ => Stop::Retry(format!("server closed the connection: {code}")),
                };
            }
            Ok(Some(Ok(_))) => continue,
        };
        let Ok(v) = serde_json::from_str::<Value>(text.as_str()) else {
            continue;
        };
        match v["op"].as_str() {
            Some("authed") => {
                let subs: Vec<Value> = assets
                    .iter()
                    .map(|a| {
                        let symbol = format!("{}usd", a.to_lowercase());
                        json!({"channel": "price.crypto",
                               "filter": {"symbol": symbol, "provider": "chainlink"}})
                    })
                    .collect();
                let sub = json!({"op": "subscribe", "rid": "sub", "subscriptions": subs});
                if let Err(e) = sock.send(Message::Text(sub.to_string().into())).await {
                    return Stop::Retry(e.to_string());
                }
            }
            Some("error") => {
                let code = v["code"].as_str().unwrap_or("unknown");
                return match code {
                    "auth_unavailable" | "rate_limited" => Stop::Retry(code.into()),
                    _ => Stop::Fatal(format!("request refused: {code}")),
                };
            }
            Some(_) => {}
            None => {
                for e in index_events(&v, now_ns()) {
                    let _ = tx.send(e).await;
                }
            }
        }
    }
}

/// Prices of one data frame. The snapshot after a subscription carries two minutes of history, which lets the
/// strategy price the current market without a warm-up.
fn index_events(v: &Value, recv_ns: i64) -> Vec<Event> {
    let p = &v["payload"];
    // Another vendor's price is not what the market settles on.
    if v["channel"] != "price.crypto" || p["source"] != "chainlink" {
        return Vec::new();
    }
    let Some(asset) = p["symbol"].as_str().and_then(|s| s.strip_suffix("usd")) else {
        return Vec::new();
    };
    let points = match p["data"].as_array() {
        Some(history) => history.as_slice(),
        None => std::slice::from_ref(p),
    };
    points
        .iter()
        .filter_map(|pt| {
            Some(Event::Index {
                recv_ns,
                asset: asset.to_uppercase(),
                px: num(&pt["full_accuracy_value"]).filter(|x| *x > 0.0)?,
                src_ts: num(&pt["timestamp"])? / 1000.0,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_updates_and_history() {
        let update = json!({"v": 1, "channel": "price.crypto", "seq": 2, "ts": 1700000001000i64, "payload": {
            "symbol": "btcusd", "value": 64126.0, "full_accuracy_value": "64126.00000001",
            "timestamp": 1700000001000i64, "source": "chainlink"}});
        let want = |px, src_ts| Event::Index {
            recv_ns: 7,
            asset: "BTC".into(),
            px,
            src_ts,
        };
        assert_eq!(
            index_events(&update, 7),
            vec![want(64126.00000001, 1_700_000_001.0)]
        );
        let history = json!({"channel": "price.crypto", "snapshot": true, "payload": {
            "symbol": "btcusd", "source": "chainlink", "data": [
                {"timestamp": 1700000000000i64, "value": 1.0, "full_accuracy_value": "1.5"},
                {"timestamp": 1700000001000i64, "value": 1.0, "full_accuracy_value": "bad"}]}});
        assert_eq!(index_events(&history, 7), vec![want(1.5, 1_700_000_000.0)]);
        let mut other = update.clone();
        other["payload"]["source"] = "pyth".into();
        assert!(index_events(&other, 7).is_empty());
    }

    fn api() -> ApiCreds {
        ApiCreds {
            key: "k".into(),
            secret: "s".into(),
            passphrase: "p".into(),
        }
    }

    /// Accepts connections one after the other and answers the first frames of each with `answers`.
    async fn server(answers: Vec<Vec<Value>>) -> (String, mpsc::Receiver<Value>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            for script in answers {
                let (sock, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
                for answer in script {
                    let got = ws.next().await.unwrap().unwrap().into_text().unwrap();
                    tx.send(serde_json::from_str(got.as_str()).unwrap())
                        .await
                        .unwrap();
                    ws.send(Message::Text(answer.to_string().into()))
                        .await
                        .unwrap();
                }
            }
        });
        (url, rx)
    }

    #[tokio::test]
    async fn authenticates_subscribes_and_reconnects() {
        let price = json!({"channel": "price.crypto", "payload": {"symbol": "ethusd",
            "full_accuracy_value": "3000.5", "timestamp": 1700000000000i64, "source": "chainlink"}});
        let authed = json!({"op": "authed", "rid": "auth"});
        let (url, mut heard) = server(vec![
            vec![authed.clone(), price.clone()],
            vec![authed, price],
        ])
        .await;
        let (tx, mut rx) = mpsc::channel(16);
        let assets = ["ETH".to_string()];
        let api = api();
        tokio::select! {
            r = run(&assets, &url, &api, "chainlink", tx) => panic!("{r:?}"),
            _ = async {
                for _ in 0..2 {
                    let e = rx.recv().await.unwrap();
                    assert!(matches!(e, Event::Index { asset, px: 3000.5, .. } if asset == "ETH"));
                }
            } => {}
        }
        let auth = heard.recv().await.unwrap();
        assert_eq!(auth["auth"]["apiKey"], "k");
        assert_eq!(auth["chainlink_api_key"], "chainlink");
        let sub = heard.recv().await.unwrap();
        assert_eq!(
            sub["subscriptions"][0],
            json!({"channel": "price.crypto", "filter": {"symbol": "ethusd", "provider": "chainlink"}})
        );
    }

    #[tokio::test]
    async fn refused_credentials_end_the_stream() {
        let refusal = json!({"op": "error", "code": "auth_invalid"});
        let (url, _heard) = server(vec![vec![refusal]]).await;
        let (tx, _rx) = mpsc::channel(16);
        let err = run(&["BTC".into()], &url, &api(), "x", tx.clone())
            .await
            .unwrap_err();
        assert!(err.contains("auth_invalid"), "{err}");
        let err = run(&["BTC".into()], "ws://example.com/ws", &api(), "x", tx)
            .await
            .unwrap_err();
        assert!(err.contains("not allowed"), "{err}");
    }
}

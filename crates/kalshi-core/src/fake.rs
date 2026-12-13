//! Local stand-in for the exchange (WebSocket and REST), used by the tests of every Kalshi crate and by the
//! `kalshi-fakeserver` binary. It needs no network and no real key.
//!
//! The handshake checks the auth headers, and their signature when `verify` is set. Frames have the shapes the
//! exchange sends. One sequence gap and one dropped connection can be injected.

use crate::parse::utc;
use crate::sign::{Signer, H_KEY, H_SIG, H_TS};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone)]
pub struct FakeCfg {
    /// (series, ticker)
    pub markets: Vec<(String, String)>,
    pub close_ts: f64,
    pub strike: f64,
    /// Deltas per second over all subscribed books.
    pub delta_rate: f64,
    pub trade_rate: f64,
    pub index: bool,
    /// Skip one sequence number at the N-th delta, once.
    pub gap_after: Option<u64>,
    /// Drop the connection after the N-th delta, once.
    pub drop_after: Option<u64>,
    pub verify: Option<Arc<Signer>>,
}

impl Default for FakeCfg {
    fn default() -> Self {
        FakeCfg {
            markets: vec![
                ("KXBTC15M".into(), "KXBTC15M-FAKE-B".into()),
                ("KXETH15M".into(), "KXETH15M-FAKE-E".into()),
            ],
            close_ts: crate::wall_s() + 240.0,
            strike: 60000.0,
            delta_rate: 200.0,
            trade_rate: 20.0,
            index: true,
            gap_after: None,
            drop_after: None,
            verify: None,
        }
    }
}

#[derive(Default)]
pub struct FakeStats {
    pub ws_conns: AtomicU64,
    pub auth_fail: AtomicU64,
    pub subscribes: AtomicU64,
    pub ob_subscribes: AtomicU64,
    pub unsubscribes: AtomicU64,
    pub updates: AtomicU64,
    pub deltas: AtomicU64,
    pub frames: AtomicU64,
    pub rest_reqs: AtomicU64,
    gap_done: AtomicBool,
    drop_done: AtomicBool,
}

pub struct FakeServer {
    pub ws_addr: SocketAddr,
    pub rest_addr: SocketAddr,
    pub stats: Arc<FakeStats>,
}

impl FakeServer {
    pub fn ws_url(&self) -> String {
        format!("ws://{}/trade-api/ws/v2", self.ws_addr)
    }
    pub fn rest_base(&self) -> String {
        format!("http://{}", self.rest_addr)
    }
}

pub async fn start(cfg: FakeCfg, ws_port: u16, rest_port: u16) -> std::io::Result<FakeServer> {
    let wl = TcpListener::bind(("127.0.0.1", ws_port)).await?;
    let rl = TcpListener::bind(("127.0.0.1", rest_port)).await?;
    let stats = Arc::new(FakeStats::default());
    let srv = FakeServer {
        ws_addr: wl.local_addr()?,
        rest_addr: rl.local_addr()?,
        stats: stats.clone(),
    };
    let cfg = Arc::new(cfg);
    {
        let (cfg, stats) = (cfg.clone(), stats.clone());
        tokio::spawn(async move {
            while let Ok((s, _)) = wl.accept().await {
                let (cfg, stats) = (cfg.clone(), stats.clone());
                tokio::spawn(async move {
                    let _ = ws_conn(s, cfg, stats).await;
                });
            }
        });
    }
    tokio::spawn(async move {
        while let Ok((s, _)) = rl.accept().await {
            let (cfg, stats) = (cfg.clone(), stats.clone());
            tokio::spawn(async move {
                let _ = rest_conn(s, cfg, stats).await;
            });
        }
    });
    Ok(srv)
}

fn iso(ts: f64) -> String {
    utc(ts).format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn iso_ms(ts: f64) -> String {
    utc(ts).format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// Deterministic xorshift, so every connection sees the same sequence.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// The server keeps its own book so that a delta never drives a level negative.
struct SrvBook {
    yes: BTreeMap<i64, i64>, // price (1e-4 dollars) to quantity (0.01 contracts)
    no: BTreeMap<i64, i64>,
}

impl SrvBook {
    fn new() -> Self {
        let mut b = SrvBook {
            yes: BTreeMap::new(),
            no: BTreeMap::new(),
        };
        for i in 0..10 {
            b.yes.insert(4000 + i * 100, 50_000 + i * 1000);
            b.no.insert(4000 + i * 100, 40_000 + i * 1000);
        }
        b
    }
    fn levels(m: &BTreeMap<i64, i64>) -> Value {
        Value::Array(
            m.iter()
                .map(|(p, q)| {
                    json!([
                        format!("{:.4}", *p as f64 / 1e4),
                        format!("{:.2}", *q as f64 / 100.0)
                    ])
                })
                .collect(),
        )
    }
}

async fn ws_conn(s: TcpStream, cfg: Arc<FakeCfg>, stats: Arc<FakeStats>) -> anyhow::Result<()> {
    let _ = s.set_nodelay(true);
    let verify = cfg.verify.clone();
    let st2 = stats.clone();
    let cb = move |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
        let h = |k: &str| {
            req.headers()
                .get(k)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let ok = match (h(H_KEY), h(H_TS), h(H_SIG)) {
            (Some(_), Some(ts), Some(sig)) => verify
                .as_ref()
                .is_none_or(|v| v.verify(&ts, "GET", req.uri().path(), &sig)),
            _ => false,
        };
        if ok {
            Ok(resp)
        } else {
            st2.auth_fail.fetch_add(1, Ordering::Relaxed);
            let mut r = ErrorResponse::new(Some("unauthorized".into()));
            *r.status_mut() = StatusCode::UNAUTHORIZED;
            Err(r)
        }
    };
    let mut ws = tokio_tungstenite::accept_hdr_async(s, cb).await?;
    stats.ws_conns.fetch_add(1, Ordering::Relaxed);
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut books: BTreeMap<String, SrvBook> = BTreeMap::new();
    let mut next_sid = 0i64;
    let mut ob: Option<(i64, i64)> = None; // (sid, seq)
    let mut ob_tickers: Vec<String> = Vec::new();
    let mut trade_sid: Option<(i64, Vec<String>)> = None;
    let mut ticker_sid: Option<(i64, Vec<String>)> = None;
    let mut idx_sids: Vec<(i64, String, Vec<String>)> = Vec::new();
    let tick = Duration::from_millis(10);
    let mut iv = tokio::time::interval(tick);
    iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let mut owed = 0.0f64;
    let mut owed_tr = 0.0f64;
    let mut n_tick = 0u64;
    let mut px = 60000.0f64;
    let mut out: Vec<String> = Vec::new();
    let mut sid_seq: BTreeMap<i64, i64> = BTreeMap::new();
    let mut hist_1hz: std::collections::VecDeque<f64> = std::collections::VecDeque::new();
    let now_ms = || (crate::wall_s() * 1000.0) as i64;
    loop {
        tokio::select! {
            m = ws.next() => {
                let Some(Ok(m)) = m else { return Ok(()) };
                let Message::Text(t) = m else { continue };
                let Ok(c) = serde_json::from_str::<Value>(t.as_str()) else { continue };
                let id = c["id"].clone();
                let p = &c["params"];
                match c["cmd"].as_str().unwrap_or("") {
                    "subscribe" => {
                        stats.subscribes.fetch_add(1, Ordering::Relaxed);
                        next_sid += 1;
                        let ch = p["channels"][0].as_str().unwrap_or("").to_string();
                        out.push(json!({"type": "subscribed", "id": id, "msg": {"channel": ch, "sid": next_sid}, "sending_ts_ms": now_ms()}).to_string());
                        let tk: Vec<String> = p["market_tickers"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
                        match ch.as_str() {
                            "orderbook_delta" => {
                                stats.ob_subscribes.fetch_add(1, Ordering::Relaxed);
                                let mut seq = 0;
                                for t in &tk {
                                    let b = books.entry(t.clone()).or_insert_with(SrvBook::new);
                                    seq += 1;
                                    out.push(json!({"type": "orderbook_snapshot", "sid": next_sid, "seq": seq, "msg": {
                                        "market_ticker": t, "market_id": "00000000-0000-0000-0000-000000000000",
                                        "yes_dollars_fp": SrvBook::levels(&b.yes), "no_dollars_fp": SrvBook::levels(&b.no)},
                                        "sending_ts_ms": now_ms()}).to_string());
                                }
                                ob = Some((next_sid, seq));
                                ob_tickers = tk;
                            }
                            "trade" => trade_sid = Some((next_sid, tk)),
                            "ticker" => ticker_sid = Some((next_sid, tk)),
                            _ => {
                                let ids: Vec<String> = p["index_ids"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
                                idx_sids.push((next_sid, ch, ids));
                            }
                        }
                    }
                    "unsubscribe" => {
                        stats.unsubscribes.fetch_add(1, Ordering::Relaxed);
                        for sid in p["sids"].as_array().cloned().unwrap_or_default() {
                            let sid = sid.as_i64().unwrap_or(-1);
                            if ob.map(|o| o.0) == Some(sid) { ob = None; ob_tickers.clear(); }
                            if trade_sid.as_ref().map(|o| o.0) == Some(sid) { trade_sid = None; }
                            if ticker_sid.as_ref().map(|o| o.0) == Some(sid) { ticker_sid = None; }
                            idx_sids.retain(|x| x.0 != sid);
                            let sq = if ob.map(|o| o.0) == Some(sid) { ob.map(|o| o.1 + 1) } else { sid_seq.get(&sid).map(|x| x + 1) };
                            out.push(json!({"type": "unsubscribed", "id": id, "sid": sid, "seq": sq, "sending_ts_ms": now_ms()}).to_string());
                        }
                    }
                    "update_subscription" => {
                        stats.updates.fetch_add(1, Ordering::Relaxed);
                        let sid = p["sids"][0].as_i64().unwrap_or(-1);
                        let tk: Vec<String> = p["market_tickers"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
                        let add = p["action"] == "add_markets";
                        out.push(json!({"type": "ok", "id": id, "sid": sid, "msg": {"market_tickers": tk}, "sending_ts_ms": now_ms()}).to_string());
                        let lists: Vec<&mut Vec<String>> = [
                            if ob.map(|o| o.0) == Some(sid) { Some(&mut ob_tickers) } else { None },
                            trade_sid.as_mut().filter(|o| o.0 == sid).map(|o| &mut o.1),
                            ticker_sid.as_mut().filter(|o| o.0 == sid).map(|o| &mut o.1),
                        ].into_iter().flatten().collect();
                        for l in lists {
                            if add { l.extend(tk.iter().cloned()); } else { l.retain(|x| !tk.contains(x)); }
                        }
                        if add {
                            if let Some((osid, seq)) = ob.as_mut().filter(|o| o.0 == sid) {
                                for t in &tk {
                                    let b = books.entry(t.clone()).or_insert_with(SrvBook::new);
                                    *seq += 1;
                                    out.push(json!({"type": "orderbook_snapshot", "sid": *osid, "seq": *seq, "msg": {
                                        "market_ticker": t, "market_id": "00000000-0000-0000-0000-000000000000",
                                        "yes_dollars_fp": SrvBook::levels(&b.yes), "no_dollars_fp": SrvBook::levels(&b.no)},
                                        "sending_ts_ms": now_ms()}).to_string());
                                }
                            }
                        }
                    }
                    _ => out.push(json!({"id": id, "type": "error", "msg": {"code": 8, "msg": "Unknown command"}}).to_string()),
                }
            }
            _ = iv.tick() => {
                n_tick += 1;
                let now = crate::wall_s();
                if let Some((sid, seq)) = ob.as_mut() {
                    if !ob_tickers.is_empty() {
                        owed += cfg.delta_rate * tick.as_secs_f64();
                        while owed >= 1.0 {
                            owed -= 1.0;
                            let t = &ob_tickers[rng.below(ob_tickers.len() as u64) as usize];
                            let b = books.entry(t.clone()).or_insert_with(SrvBook::new);
                            let yes = rng.below(2) == 0;
                            let side = if yes { &mut b.yes } else { &mut b.no };
                            let p = 4000 + rng.below(12) as i64 * 100;
                            let cur = side.get(&p).copied().unwrap_or(0);
                            let d = if cur > 0 && rng.below(2) == 0 { -(rng.below(cur as u64) as i64 + 1).min(cur) } else { (rng.below(500) as i64 + 1) * 100 };
                            let nq = cur + d;
                            if nq > 0 { side.insert(p, nq); } else { side.remove(&p); }
                            let n = stats.deltas.fetch_add(1, Ordering::Relaxed) + 1;
                            *seq += 1;
                            if cfg.gap_after == Some(n) && !stats.gap_done.swap(true, Ordering::Relaxed) {
                                *seq += 1;
                            }
                            out.push(format!(
                                r#"{{"type":"orderbook_delta","sid":{sid},"seq":{seq},"msg":{{"market_ticker":"{t}","market_id":"00000000-0000-0000-0000-000000000000","price_dollars":"{pd:.4}","delta_fp":"{df:.2}","side":"{sd}","ts":"{ts}","ts_ms":{tm}}},"sending_ts_ms":{sm}}}"#,
                                pd = p as f64 / 1e4, df = d as f64 / 100.0,
                                sd = if yes { "yes" } else { "no" }, ts = iso_ms(now), tm = (now * 1000.0) as i64, sm = now_ms()));
                            if cfg.drop_after == Some(n) && !stats.drop_done.swap(true, Ordering::Relaxed) {
                                for f in out.drain(..) { let _ = ws.feed(Message::Text(f.into())).await; }
                                let _ = ws.flush().await;
                                return Ok(()); // drops the TCP connection
                            }
                        }
                    }
                }
                if let Some((sid, tk)) = trade_sid.as_ref() {
                    owed_tr += cfg.trade_rate * tick.as_secs_f64();
                    while owed_tr >= 1.0 && !tk.is_empty() {
                        owed_tr -= 1.0;
                        let t = &tk[rng.below(tk.len() as u64) as usize];
                        let sq = sid_seq.entry(*sid).or_insert(0);
                        *sq += 1;
                        let side = if rng.below(2) == 0 { "yes" } else { "no" };
                        out.push(json!({"type": "trade", "sid": sid, "seq": *sq, "msg": {"trade_id": format!("{:x}", rng.next()), "market_ticker": t,
                            "yes_price_dollars": "0.5500", "no_price_dollars": "0.4500", "count_fp": "10.00",
                            "taker_side": side, "taker_outcome_side": side, "taker_book_side": "bid", "is_block_trade": false,
                            "ts": now.floor() as i64, "ts_ms": (now * 1000.0) as i64}, "sending_ts_ms": now_ms()}).to_string());
                    }
                }
                if cfg.index && n_tick % 20 == 0 {
                    px += (rng.below(201) as f64 - 100.0) / 10.0;
                    let src = ((now * 1000.0) as i64) / 200 * 200; // 5 Hz grid
                    let sec = src / 1000 * 1000;
                    if n_tick % 100 == 0 {
                        if hist_1hz.len() >= 60 { hist_1hz.pop_front(); }
                        hist_1hz.push_back(px);
                    }
                    let avg = hist_1hz.iter().sum::<f64>() / hist_1hz.len().max(1) as f64;
                    for (sid, ch, ids) in &idx_sids {
                        if ch == "cfbenchmarks_value" && n_tick % 100 != 0 { continue; }
                        for id in ids {
                            let k = if id == "BRTI" { 1.0 } else { 1.0 / 20.0 };
                            let v = px * k;
                            let data = json!({"type": "value", "time": if ch == "cfbenchmarks_value" { sec } else { src }, "id": id, "value": format!("{v:.2}")}).to_string();
                            let sq = sid_seq.entry(*sid).or_insert(0);
                            *sq += 1;
                            let msg = if ch == "cfbenchmarks_value" {
                                let w = json!({"value": format!("{:.8}", avg * k), "window_size": 60, "window_start_ts_ms": sec - 60000, "window_end_ts_exclusive": sec});
                                json!({"index_id": id, "received_at": now_ms(), "data": data, "avg_60s_data": w.clone(), "last_60s_windowed_average_15min": w})
                            } else {
                                json!({"index_id": id, "value_usd": format!("{v:.8}"), "source_ts_ms": src, "received_at": now_ms(), "data": data})
                            };
                            out.push(json!({"type": ch, "sid": sid, "seq": *sq, "msg": msg, "sending_ts_ms": now_ms()}).to_string());
                        }
                    }
                }
                if n_tick % 100 == 0 {
                    if let Some((sid, tk)) = ticker_sid.as_ref() {
                        for t in tk {
                            out.push(json!({"type": "ticker", "sid": sid, "msg": {"market_id": "00000000-0000-0000-0000-000000000000",
                                "market_ticker": t, "price_dollars": "0.5000", "yes_bid_dollars": "0.4900", "yes_ask_dollars": "0.5100",
                                "volume_fp": "1000.00", "open_interest_fp": "500.00", "yes_bid_size_fp": "100.00", "yes_ask_size_fp": "100.00",
                                "last_trade_size_fp": "1.00", "ts": now.floor() as i64, "ts_ms": (now.floor() * 1000.0) as i64,
                                "time": iso_ms(now)}, "sending_ts_ms": now_ms()}).to_string());
                        }
                    }
                }
            }
        }
        if !out.is_empty() {
            stats.frames.fetch_add(out.len() as u64, Ordering::Relaxed);
            for f in out.drain(..) {
                ws.feed(Message::Text(f.into())).await?;
            }
            ws.flush().await?;
        }
    }
}

/// Active until `close_ts`, settled "yes" from then on.
fn market_row(cfg: &FakeCfg, ticker: &str) -> Value {
    let closed = crate::wall_s() >= cfg.close_ts;
    json!({
        "ticker": ticker, "floor_strike": cfg.strike,
        "open_time": iso(cfg.close_ts - 900.0), "close_time": iso(cfg.close_ts),
        "status": if closed { "finalized" } else { "active" },
        "result": if closed { "yes" } else { "" },
        "yes_bid_dollars": "0.4900", "yes_ask_dollars": "0.5100"})
}

async fn rest_conn(
    mut s: TcpStream,
    cfg: Arc<FakeCfg>,
    stats: Arc<FakeStats>,
) -> anyhow::Result<()> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        let end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let n = s.read(&mut tmp).await?;
            if n == 0 {
                return Ok(());
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..end]).to_string();
        buf.drain(..end);
        stats.rest_reqs.fetch_add(1, Ordering::Relaxed);
        let mut lines = head.split("\r\n");
        let first = lines.next().unwrap_or("");
        let target = first.split(' ').nth(1).unwrap_or("/").to_string();
        let hdr = |k: &str| {
            head.split("\r\n").find_map(|l| {
                l.split_once(':')
                    .filter(|(n, _)| n.trim().eq_ignore_ascii_case(k))
                    .map(|(_, v)| v.trim().to_string())
            })
        };
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let q = |key: &str| -> Vec<&str> {
            query
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .filter(|(k, _)| *k == key)
                .map(|(_, v)| v)
                .collect()
        };
        let (code, body) = match path {
            "/trade-api/v2/markets" => {
                let series = q("series_ticker").first().copied().unwrap_or("");
                let ms: Vec<Value> = if q("status").contains(&"settled") {
                    vec![
                        json!({"ticker": format!("{series}-SETTLED1"), "result": "yes", "expiration_value": "60001.23",
                        "floor_strike": cfg.strike, "close_time": iso(cfg.close_ts - 900.0), "settlement_ts": iso(cfg.close_ts - 897.0)}),
                    ]
                } else {
                    cfg.markets
                        .iter()
                        .filter(|(s, _)| s == series)
                        .map(|(_, t)| market_row(&cfg, t))
                        .collect()
                };
                (200, json!({"markets": ms, "cursor": ""}))
            }
            "/trade-api/v2/markets/orderbooks" => {
                let b = SrvBook::new();
                let rows: Vec<Value> = q("tickers")
                    .iter()
                    .filter(|t| cfg.markets.iter().any(|(_, m)| m == *t))
                    .map(|t| json!({"ticker": t, "orderbook_fp": {
                        "yes_dollars": SrvBook::levels(&b.yes), "no_dollars": SrvBook::levels(&b.no)}}))
                    .collect();
                (200, json!({ "orderbooks": rows }))
            }
            "/trade-api/v2/exchange/status" => (
                200,
                json!({"exchange_active": true, "trading_active": true}),
            ),
            "/trade-api/v2/portfolio/balance" => {
                let ok = match (hdr(H_KEY), hdr(H_TS), hdr(H_SIG)) {
                    (Some(_), Some(ts), Some(sig)) => cfg
                        .verify
                        .as_ref()
                        .is_none_or(|v| v.verify(&ts, "GET", path, &sig)),
                    _ => false,
                };
                if ok {
                    (200, json!({"balance": 12345, "portfolio_value": 0}))
                } else {
                    (401, json!({"error": {"code": "authentication_error"}}))
                }
            }
            _ => match path.strip_prefix("/trade-api/v2/markets/") {
                Some(t) if cfg.markets.iter().any(|(_, m)| m == t) => {
                    (200, json!({"market": market_row(&cfg, t)}))
                }
                _ => (404, json!({"error": "not found"})),
            },
        };
        let b = body.to_string();
        let resp = format!(
            "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{b}",
            if code == 200 { "OK" } else { "ERR" },
            b.len()
        );
        s.write_all(resp.as_bytes()).await?;
    }
}

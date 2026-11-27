use futures_util::{SinkExt, StreamExt};
use kalshi_core::parse::utc;
use kalshi_core::sign::{Signer, H_KEY, H_SIG, H_TS};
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
    pub delta_rate: f64,
    pub trade_rate: f64,
    pub index: bool,
    pub gap_after: Option<u64>,
    pub drop_after: Option<u64>,
    pub silent_after: Option<u64>,
    pub verify: Option<Arc<Signer>>,
    pub exchange: Option<Arc<FakeExchange>>,
    pub rest_rows: Vec<Value>,
}

impl Default for FakeCfg {
    fn default() -> Self {
        FakeCfg {
            markets: vec![
                ("KXBTC15M".into(), "KXBTC15M-FAKE-B".into()),
                ("KXETH15M".into(), "KXETH15M-FAKE-E".into()),
            ],
            close_ts: crate::clock::wall_s() + 240.0,
            strike: 60000.0,
            delta_rate: 200.0,
            trade_rate: 20.0,
            index: true,
            gap_after: None,
            drop_after: None,
            silent_after: None,
            verify: None,
            exchange: None,
            rest_rows: Vec::new(),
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
    silent_done: AtomicBool,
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

struct SrvBook {
    yes: BTreeMap<i64, i64>,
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
    let now_ms = || (crate::clock::wall_s() * 1000.0) as i64;
    let mut silent = false;
    loop {
        if silent {
            match ws.next().await {
                Some(Ok(_)) => continue,
                _ => return Ok(()),
            }
        }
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
                let now = crate::clock::wall_s();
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
                            if cfg.silent_after == Some(n) && !stats.silent_done.swap(true, Ordering::Relaxed) {
                                silent = true;
                                break;
                            }
                            if cfg.drop_after == Some(n) && !stats.drop_done.swap(true, Ordering::Relaxed) {
                                for f in out.drain(..) { let _ = ws.feed(Message::Text(f.into())).await; }
                                let _ = ws.flush().await;
                                return Ok(());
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
                    let src = ((now * 1000.0) as i64) / 200 * 200;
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
        let method = first.split(' ').next().unwrap_or("GET").to_string();
        let target = first.split(' ').nth(1).unwrap_or("/").to_string();
        let hdr = |k: &str| {
            head.split("\r\n").find_map(|l| {
                l.split_once(':')
                    .filter(|(n, _)| n.trim().eq_ignore_ascii_case(k))
                    .map(|(_, v)| v.trim().to_string())
            })
        };
        let clen: usize = hdr("Content-Length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        while buf.len() < clen {
            let n = s.read(&mut tmp).await?;
            if n == 0 {
                return Ok(());
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let req_body: Vec<u8> = buf.drain(..clen).collect();
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let q: BTreeMap<&str, &str> = query
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .collect();
        if let Some(ex) = cfg.exchange.as_ref() {
            let auth = (hdr(H_KEY), hdr(H_TS), hdr(H_SIG));
            match ex.handle(&method, path, &q, auth, &req_body, cfg.verify.as_deref()) {
                ExReply::NotMine => {}
                ExReply::Full {
                    code,
                    retry_after,
                    body,
                } => {
                    if method == "GET" && path.starts_with("/trade-api/v2/markets/") {
                        let d = ex.with(|st| st.market_get_delay);
                        if !d.is_zero() {
                            tokio::time::sleep(d).await;
                        }
                    }
                    if method == "GET" && (path == "/trade-api/v2/portfolio/balance" || path == "/trade-api/v2/portfolio/positions") {
                        let d = ex.with(|st| st.account_get_delay);
                        if !d.is_zero() {
                            tokio::time::sleep(d).await;
                        }
                    }
                    write_reply(&mut s, code, retry_after.as_deref(), &body).await?;
                    continue;
                }
                ExReply::Silent { hold } => {
                    tokio::time::sleep(hold).await;
                    return Ok(());
                }
                ExReply::Half { code, body } => {
                    let head = format!(
                        "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                        body.len()
                    );
                    s.write_all(head.as_bytes()).await?;
                    s.write_all(&body.as_bytes()[..body.len() / 2]).await?;
                    s.flush().await?;
                    return Ok(());
                }
            }
        }
        let (code, body) = match path {
            "/trade-api/v2/markets" => {
                let series = q.get("series_ticker").copied().unwrap_or("");
                let ms: Vec<Value> = if q.get("status") == Some(&"settled") {
                    vec![
                        json!({"ticker": format!("{series}-SETTLED1"), "result": "yes", "expiration_value": "60001.23",
                        "floor_strike": cfg.strike, "close_time": iso(cfg.close_ts - 900.0), "settlement_ts": iso(cfg.close_ts - 897.0)}),
                    ]
                } else {
                    let mut v: Vec<Value> = cfg.markets.iter().filter(|(s, _)| s == series).map(|(_, t)| json!({
                        "ticker": t, "floor_strike": cfg.strike, "open_time": iso(cfg.close_ts - 900.0), "close_time": iso(cfg.close_ts),
                        "status": "active", "yes_bid_dollars": "0.4900", "yes_ask_dollars": "0.5100"})).collect();
                    let ev = q.get("event_ticker").copied();
                    v.extend(
                        cfg.rest_rows
                            .iter()
                            .filter(|r| match ev {
                                Some(e) => r["event_ticker"] == e,
                                None => {
                                    !series.is_empty()
                                        && r["ticker"]
                                            .as_str()
                                            .is_some_and(|t| t.starts_with(&format!("{series}-")))
                                }
                            })
                            .cloned(),
                    );
                    v
                };
                (200, json!({"markets": ms, "cursor": ""}))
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
            _ => (404, json!({"error": "not found"})),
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

async fn write_reply(
    s: &mut TcpStream,
    code: u16,
    retry_after: Option<&str>,
    body: &str,
) -> std::io::Result<()> {
    let ra = retry_after
        .map(|v| format!("Retry-After: {v}\r\n"))
        .unwrap_or_default();
    let resp = format!(
        "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\n{ra}Content-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
        if code < 400 { "OK" } else { "ERR" },
        body.len()
    );
    s.write_all(resp.as_bytes()).await
}

#[derive(Debug, Clone, PartialEq)]
pub enum OrderScript {
    Fill,
    FillAt { yes_price: f64 },
    Partial { filled: f64 },
    NoFill,
    /// 400 `insufficient_balance`
    RejectFunds,
    RejectShard,
    RejectDuplicate,
    /// 400 `invalid_order`
    RejectOther,
    RateLimit { retry_after: Option<String> },
    Timeout { executed: bool, hold: Duration },
    HalfResponse { executed: bool },
    AckMismatch { ack_fill: f64 },
    Resting,
    FillThen { code: u16, body: String },
    Raw { code: u16, body: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct FakeOrder {
    pub order_id: String,
    pub client_order_id: String,
    pub ticker: String,
    /// "bid" / "ask"
    pub book_side: String,
    pub reduce_only: bool,
    pub yes_bp: i64,
    pub initial_c: i64,
    pub fill_c: i64,
    pub remaining_c: i64,
    /// "resting" / "canceled" / "executed"
    pub status: String,
    pub fee_u: i64,
    pub cost_u: i64,
    pub hidden_reads: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FakeMarket {
    /// "yes" / "no"
    pub result: String,
    pub reveal_after_polls: u32,
    pub polls: u32,
    pub expiration_value: String,
    pub paid: bool,
    pub close_ts: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct ExState {
    pub shard: Option<i64>,
    pub cash_u: i64,
    pub other_shard_u: i64,
    pub orders: Vec<FakeOrder>,
    pub creates: u64,
    pub cid_arrivals: BTreeMap<String, u32>,
    pub duplicate_arrivals: u64,
    pub scripts: std::collections::VecDeque<OrderScript>,
    pub default_script: Option<OrderScript>,
    pub get_429: std::collections::VecDeque<Option<String>>,
    pub read_delay: u32,
    pub markets: BTreeMap<String, FakeMarket>,
    pub positions: BTreeMap<(String, bool), i64>,
    pub auth_fail: u64,
    pub sigs: Vec<String>,
    pub requests: Vec<(String, String)>,
    pub bodies: Vec<Vec<u8>>,
    pub next_id: u64,
    pub report_fill_override: BTreeMap<String, i64>,
    pub raw_order_get: BTreeMap<String, String>,
    pub raw_list_orders: BTreeMap<String, String>,
    pub raw_market: BTreeMap<String, std::collections::VecDeque<String>>,
    pub delete_5xx: u32,
    pub get_hold: u32,
    pub get_hold_for: Duration,
    pub dup_reject_only_open: bool,
    pub extra_fills: Vec<Value>,
    pub orders_page_size: usize,
    pub market_get_delay: Duration,
    pub account_get_delay: Duration,
    pub check_balance: bool,
    pub books: BTreeMap<String, (i64, i64)>,
    pub payout_hold: bool,
    pub pending_payout_u: i64,
    pub strict_markets: bool,
    pub now_s: Option<f64>,
    pub list_markets: bool,
    pub net_positions: bool,
    pub reject_fractional: bool,
    pub list_from: BTreeMap<String, f64>,
}

#[derive(Default)]
pub struct FakeExchange {
    st: std::sync::Mutex<ExState>,
}

pub enum ExReply {
    NotMine,
    Full {
        code: u16,
        retry_after: Option<String>,
        body: String,
    },
    Silent { hold: Duration },
    Half { code: u16, body: String },
}

fn usd(u: i64) -> String {
    let sign = if u < 0 { "-" } else { "" };
    let a = u.unsigned_abs();
    format!("{sign}{}.{:06}", a / 1_000_000, a % 1_000_000)
}

fn cnt(c: i64) -> String {
    format!("{}.{:02}", c / 100, c % 100)
}

fn cnt_signed(c: i64) -> String {
    let sign = if c < 0 { "-" } else { "" };
    let a = c.unsigned_abs() as i64;
    format!("{sign}{}", cnt(a))
}

fn px4(bp: i64) -> String {
    format!("0.{bp:04}")
}

fn fixed(s: &str, scale: i64) -> Option<i64> {
    let x: f64 = s.trim().parse().ok()?;
    if !x.is_finite() || x < 0.0 {
        return None;
    }
    let v = (x * scale as f64).round();
    if (v - x * scale as f64).abs() > 1e-6 {
        return None;
    }
    Some(v as i64)
}

fn taker_fee_u(c: i64, bp: i64) -> i64 {
    let num = 7i128 * c as i128 * bp as i128 * (10_000 - bp) as i128;
    let step = 1_000_000_000_000i128 / 10_000;
    let q = (num + step - 1) / step;
    (q * 100) as i64
}

pub const DEMO_SHARD_REJECT_BODY: &str = r#"{"error":{"code":"insufficient_shard_balance","message":"insufficient shard balance","details":"This account has no balance on the exchange index (shard) this market trades on. API orders are not funded automatically: transfer funds to that exchange index with POST /portfolio/intra_exchange_instance_transfer, then retry. To trade from a subaccount, fund the exchange index first, then move funds to the subaccount with POST /portfolio/subaccounts/transfer and exchange_index. See https://docs.kalshi.com/getting_started/exchange_sharding#balance-management"}}"#;

fn err_body(code: &str, msg: &str) -> String {
    json!({"error": {"code": code, "message": msg}}).to_string()
}

fn auth_ok(
    method: &str,
    path: &str,
    auth: &(Option<String>, Option<String>, Option<String>),
    verify: Option<&Signer>,
) -> bool {
    let (Some(k), Some(ts), Some(sig)) = auth else {
        return false;
    };
    if k.is_empty() || ts.len() != 13 || !ts.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if sig.is_empty()
        || sig.len() % 4 != 0
        || !sig
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/' || b == b'=')
    {
        return false;
    }
    verify.is_none_or(|v| v.verify(ts, method, path, sig))
}

impl FakeExchange {
    pub fn new(cash_usd: f64) -> Arc<Self> {
        let ex = FakeExchange::default();
        ex.with(|s| {
            s.cash_u = (cash_usd * 1e6).round() as i64;
            s.check_balance = true;
        });
        Arc::new(ex)
    }

    pub fn pay_pending(&self) -> f64 {
        self.with(|s| {
            let p = std::mem::take(&mut s.pending_payout_u);
            s.cash_u += p;
            p as f64 / 1e6
        })
    }

    pub fn with<T>(&self, f: impl FnOnce(&mut ExState) -> T) -> T {
        let mut g = self.st.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut g)
    }

    pub fn push_script(&self, s: OrderScript) {
        self.with(|st| st.scripts.push_back(s));
    }

    pub fn add_market(&self, ticker: &str, result: &str, reveal_after_polls: u32) {
        self.with(|st| {
            st.markets.insert(
                ticker.to_string(),
                FakeMarket {
                    result: result.into(),
                    reveal_after_polls,
                    polls: 0,
                    expiration_value: "60000.00".into(),
                    paid: false,
                    close_ts: None,
                },
            )
        });
    }

    pub fn state(&self) -> ExState {
        self.with(|s| s.clone())
    }

    pub fn cash(&self) -> f64 {
        self.with(|s| s.cash_u) as f64 / 1e6
    }

    pub fn creates(&self) -> u64 {
        self.with(|s| s.creates)
    }

    fn order_json(o: &FakeOrder, fill_c: i64) -> Value {
        json!({
            "order_id": o.order_id, "user_id": "fake-user", "client_order_id": o.client_order_id, "ticker": o.ticker,
            "outcome_side": if o.book_side == "bid" { "yes" } else { "no" }, "book_side": o.book_side, "type": "limit",
            "status": o.status, "yes_price_dollars": px4(o.yes_bp), "no_price_dollars": px4(10_000 - o.yes_bp),
            "fill_count_fp": cnt(fill_c), "remaining_count_fp": cnt(o.remaining_c), "initial_count_fp": cnt(o.initial_c),
            "taker_fees_dollars": usd(o.fee_u), "maker_fees_dollars": usd(0),
            "taker_fill_cost_dollars": usd(o.cost_u), "maker_fill_cost_dollars": usd(0),
            "created_time": "2026-11-24T00:00:00Z", "last_update_time": "2026-11-24T00:00:00Z",
            "self_trade_prevention_type": "taker_at_cross", "cancel_order_on_pause": true, "exchange_index": 0
        })
    }

    fn execute(
        st: &mut ExState,
        ticker: &str,
        bid: bool,
        reduce_only: bool,
        bp: i64,
        c: i64,
    ) -> (i64, i64, i64) {
        let held_key = (ticker.to_string(), !bid);
        let c = if reduce_only {
            c.min(*st.positions.get(&held_key).unwrap_or(&0))
        } else {
            c
        };
        if c <= 0 {
            return (0, 0, 0);
        }
        let fee = taker_fee_u(c, bp);
        let cost = if bid { c * bp } else { c * (10_000 - bp) };
        if reduce_only {
            let got = if bid { c * (10_000 - bp) } else { c * bp };
            st.cash_u += got - fee;
            *st.positions.entry(held_key).or_insert(0) -= c;
        } else {
            st.cash_u -= cost + fee;
            *st.positions.entry((ticker.to_string(), bid)).or_insert(0) += c;
            if st.net_positions {
                let y = *st.positions.get(&(ticker.to_string(), true)).unwrap_or(&0);
                let n = *st.positions.get(&(ticker.to_string(), false)).unwrap_or(&0);
                let pair = y.min(n);
                if pair > 0 {
                    *st.positions.entry((ticker.to_string(), true)).or_insert(0) -= pair;
                    *st.positions.entry((ticker.to_string(), false)).or_insert(0) -= pair;
                    st.cash_u += pair * 10_000;
                }
            }
        }
        (c, fee, cost)
    }

    pub fn handle(
        &self,
        method: &str,
        path: &str,
        q: &BTreeMap<&str, &str>,
        auth: (Option<String>, Option<String>, Option<String>),
        body: &[u8],
        verify: Option<&Signer>,
    ) -> ExReply {
        let Some(sub) = path.strip_prefix("/trade-api/v2") else {
            return ExReply::NotMine;
        };
        let full = |code: u16, body: String| ExReply::Full {
            code,
            retry_after: None,
            body,
        };
        let mine = sub == "/portfolio/events/orders"
            || sub.starts_with("/portfolio/events/orders/")
            || sub == "/portfolio/orders"
            || sub.starts_with("/portfolio/orders/")
            || sub == "/portfolio/balance"
            || sub == "/portfolio/fills"
            || sub == "/portfolio/positions"
            || (sub == "/markets" && self.with(|s| s.list_markets))
            || (sub.starts_with("/markets/")
                && self.with(|s| {
                    let t = &sub["/markets/".len()..];
                    s.markets.contains_key(t) || s.raw_market.contains_key(t)
                }));
        if !mine {
            return ExReply::NotMine;
        }
        self.with(|st| {
            st.requests.push((method.to_string(), sub.to_string()));
            if let Some(sig) = auth.2.clone() {
                st.sigs.push(sig);
            }
        });
        let is_market = sub.starts_with("/markets/");
        if !is_market && sub != "/markets" && !auth_ok(method, path, &auth, verify) {
            self.with(|s| s.auth_fail += 1);
            return full(401, err_body("authentication_error", "bad auth headers"));
        }
        if method == "GET" {
            let hold = self.with(|s| {
                if s.get_hold > 0 {
                    s.get_hold -= 1;
                    Some(s.get_hold_for)
                } else {
                    None
                }
            });
            if let Some(hold) = hold {
                return ExReply::Silent { hold };
            }
            if let Some(ra) = self.with(|s| s.get_429.pop_front()) {
                return ExReply::Full {
                    code: 429,
                    retry_after: ra,
                    body: err_body("too_many_requests", "rate limited"),
                };
            }
        }
        match (method, sub) {
            ("POST", "/portfolio/events/orders") => self.create(body),
            ("GET", "/portfolio/balance") => {
                let (cash, shard, other) = self.with(|s| (s.cash_u, s.shard, s.other_shard_u));
                let total = cash + if shard.is_some() { other } else { 0 };
                let mut v = json!({"balance": total.div_euclid(10_000), "balance_dollars": usd(total),
                                   "portfolio_value": 0, "updated_ts": 0});
                if let (Some(sh), Some(m)) = (shard, v.as_object_mut()) {
                    m.insert(
                        "balance_breakdown".into(),
                        json!([{"exchange_index": 0, "balance": usd(other)}, {"exchange_index": sh, "balance": usd(cash)}]),
                    );
                }
                full(200, v.to_string())
            }
            ("GET", "/portfolio/orders") => {
                let ticker = q.get("ticker").copied().unwrap_or("");
                if let Some(raw) = self.with(|st| st.raw_list_orders.get(ticker).cloned()) {
                    return full(200, raw);
                }
                let start: usize = q.get("cursor").and_then(|c| c.parse().ok()).unwrap_or(0);
                let (list, next) = self.with(|st| {
                    let mut out = Vec::new();
                    for o in st.orders.iter_mut().filter(|o| o.ticker == ticker) {
                        if o.hidden_reads > 0 {
                            o.hidden_reads -= 1;
                            continue;
                        }
                        out.push(Self::order_json(o, o.fill_c));
                    }
                    let n = st.orders_page_size;
                    if n == 0 {
                        return (out, String::new());
                    }
                    let page: Vec<Value> = out.iter().skip(start).take(n).cloned().collect();
                    let next = if start + n < out.len() {
                        (start + n).to_string()
                    } else {
                        String::new()
                    };
                    (page, next)
                });
                full(200, json!({"orders": list, "cursor": next}).to_string())
            }
            ("GET", "/markets") => {
                let series = q.get("series_ticker").copied().unwrap_or("");
                let list: Vec<Value> = self.with(|st| {
                    let now = st.now_s.unwrap_or(f64::NEG_INFINITY);
                    st.markets
                        .iter()
                        .filter(|(t, m)| {
                            t.starts_with(&format!("{series}-"))
                                && m.close_ts.is_some_and(|c| c > now)
                                && st.list_from.get(*t).is_none_or(|f| now >= *f)
                        })
                        .map(|(t, m)| {
                            let (yb, ya) = st.books.get(t).copied().unwrap_or((0, 10_000));
                            let px = |bp: i64| format!("{}.{:04}", bp / 10_000, bp % 10_000);
                            json!({"ticker": t, "status": "active",
                                   "close_time": iso(m.close_ts.unwrap_or(0.0)),
                                   "yes_bid_dollars": px(yb), "yes_ask_dollars": px(ya)})
                        })
                        .collect()
                });
                full(200, json!({"markets": list, "cursor": ""}).to_string())
            }
            ("GET", "/portfolio/positions") => {
                let ticker = q.get("ticker").copied();
                let list: Vec<Value> = self.with(|st| {
                    let mut ts: Vec<String> = st.positions.keys().map(|k| k.0.clone()).collect();
                    ts.dedup();
                    ts.into_iter()
                        .filter(|t| ticker.is_none_or(|x| x == t))
                        .map(|t| {
                            let y = *st.positions.get(&(t.clone(), true)).unwrap_or(&0);
                            let n = *st.positions.get(&(t.clone(), false)).unwrap_or(&0);
                            json!({"ticker": t, "position_fp": cnt_signed(y - n),
                                   "yes_count_fp": cnt(y), "no_count_fp": cnt(n)})
                        })
                        .collect()
                });
                full(
                    200,
                    json!({"market_positions": list, "event_positions": [], "cursor": ""})
                        .to_string(),
                )
            }
            ("GET", "/portfolio/fills") => {
                let ticker = q.get("ticker").copied().unwrap_or("");
                let list: Vec<Value> = self.with(|st| {
                    let mut out: Vec<Value> = st
                        .orders
                        .iter()
                        .filter(|o| o.ticker == ticker && o.fill_c > 0)
                        .map(|o| {
                            json!({"fill_id": format!("fill-{}", o.order_id), "trade_id": format!("tr-{}", o.order_id),
                                   "order_id": o.order_id, "ticker": o.ticker, "market_ticker": o.ticker,
                                   "outcome_side": if o.book_side == "bid" { "yes" } else { "no" },
                                   "book_side": o.book_side, "count_fp": cnt(o.fill_c),
                                   "yes_price_dollars": px4(o.yes_bp), "no_price_dollars": px4(10_000 - o.yes_bp),
                                   "is_taker": true, "fee_cost": usd(o.fee_u), "exchange_index": 0})
                        })
                        .collect();
                    out.extend(st.extra_fills.iter().filter(|f| f["ticker"] == ticker).cloned());
                    out
                });
                full(200, json!({"fills": list, "cursor": ""}).to_string())
            }
            ("GET", _) if sub.starts_with("/portfolio/orders/") => {
                let id = &sub["/portfolio/orders/".len()..];
                if let Some(raw) = self.with(|st| st.raw_order_get.get(id).cloned()) {
                    return full(200, raw);
                }
                let found = self.with(|st| {
                    let ov = st.report_fill_override.get(id).copied();
                    st.orders
                        .iter_mut()
                        .find(|o| o.order_id == id)
                        .and_then(|o| {
                            if o.hidden_reads > 0 {
                                o.hidden_reads -= 1;
                                return None;
                            }
                            Some(Self::order_json(o, ov.unwrap_or(o.fill_c)))
                        })
                });
                match found {
                    Some(o) => full(200, json!({"order": o}).to_string()),
                    None => full(404, err_body("not_found", "order not found")),
                }
            }
            ("DELETE", _) if sub.starts_with("/portfolio/events/orders/") => {
                let id = &sub["/portfolio/events/orders/".len()..];
                let tk = q.get("market_ticker").copied().unwrap_or("");
                if self.with(|st| {
                    if st.delete_5xx > 0 {
                        st.delete_5xx -= 1;
                        true
                    } else {
                        false
                    }
                }) {
                    return full(500, err_body("internal_server_error", "cancel failed"));
                }
                let r = self.with(|st| {
                    let o = st
                        .orders
                        .iter_mut()
                        .find(|o| o.order_id == id && o.ticker == tk && o.status == "resting")?;
                    let reduced = o.remaining_c;
                    o.remaining_c = 0;
                    o.status = "canceled".into();
                    Some(json!({"order_id": o.order_id, "reduced_by": cnt(reduced), "ts_ms": 0}))
                });
                match r {
                    Some(v) => full(200, v.to_string()),
                    None => full(404, err_body("not_found", "order not found")),
                }
            }
            ("GET", _) if is_market => {
                let tk = &sub["/markets/".len()..];
                if let Some(raw) =
                    self.with(|st| st.raw_market.get_mut(tk).and_then(|q| q.pop_front()))
                {
                    return full(200, raw);
                }
                let v = self.with(|st| {
                    let m = st.markets.get_mut(tk)?;
                    m.polls += 1;
                    let reveal = m.polls > m.reveal_after_polls;
                    let (result, ev) = if reveal {
                        (m.result.clone(), m.expiration_value.clone())
                    } else {
                        (String::new(), String::new())
                    };
                    let pay = reveal && !m.paid;
                    if pay {
                        m.paid = true;
                    }
                    let win_yes = m.result == "yes";
                    if pay {
                        let held = st.positions.remove(&(tk.to_string(), win_yes)).unwrap_or(0);
                        st.positions.remove(&(tk.to_string(), !win_yes));
                        if st.payout_hold {
                            st.pending_payout_u += held * 10_000;
                        } else {
                            st.cash_u += held * 10_000;
                        }
                    }
                    Some(json!({"market": {"ticker": tk, "status": if reveal { "determined" } else { "closed" },
                                           "result": result, "expiration_value": ev,
                                           "close_time": "2026-11-24T00:00:00Z"}}))
                });
                match v {
                    Some(v) => full(200, v.to_string()),
                    None => full(404, err_body("market_not_found", "no such market")),
                }
            }
            _ => full(404, err_body("not_found", "no such route")),
        }
    }

    fn create(&self, body: &[u8]) -> ExReply {
        let full = |code: u16, body: String| ExReply::Full {
            code,
            retry_after: None,
            body,
        };
        let Ok(req) = serde_json::from_slice::<Value>(body) else {
            self.with(|st| st.creates += 1);
            return full(400, err_body("bad_request", "body is not json"));
        };
        let g = |k: &str| req.get(k).and_then(Value::as_str).unwrap_or("").to_string();
        let (ticker, cid, side) = (g("ticker"), g("client_order_id"), g("side"));
        let reduce_only = req.get("reduce_only").and_then(Value::as_bool) == Some(true);
        let gtc = g("time_in_force") == "good_till_canceled";
        let (Some(c), Some(bp)) = (fixed(&g("count"), 100), fixed(&g("price"), 10_000)) else {
            self.with(|st| st.creates += 1);
            return full(400, err_body("invalid_parameters", "count/price"));
        };
        if c % 100 != 0 && self.with(|st| st.reject_fractional) {
            self.with(|st| st.creates += 1);
            return full(
                400,
                err_body("invalid_parameters", "count must be a whole number"),
            );
        }
        let gate = self.with(|st| {
            if !st.strict_markets {
                return None;
            }
            match st.markets.get(&ticker) {
                None => Some((404, "market_not_found", "no such market")),
                Some(m) if m.close_ts.zip(st.now_s).is_some_and(|(c, n)| n >= c) => {
                    Some((409, "market_closed", "market is closed"))
                }
                _ => None,
            }
        });
        if let Some((code, c, msg)) = gate {
            self.with(|st| {
                st.creates += 1;
                st.bodies.push(body.to_vec());
            });
            return full(code, err_body(c, msg));
        }
        let script = self.with(|st| {
            st.creates += 1;
            st.bodies.push(body.to_vec());
            let n = st.cid_arrivals.entry(cid.clone()).or_insert(0);
            *n += 1;
            if *n > 1 {
                st.duplicate_arrivals += 1;
                let open = st
                    .orders
                    .iter()
                    .any(|o| o.client_order_id == cid && o.status == "resting");
                if !st.dup_reject_only_open || open {
                    return Some(OrderScript::RejectDuplicate);
                }
            }
            st.scripts
                .pop_front()
                .or_else(|| st.default_script.clone())
                .or(Some(OrderScript::Fill))
        });
        let script = script.unwrap_or(OrderScript::Fill);
        if !(side == "bid" || side == "ask")
            || ticker.is_empty()
            || c <= 0
            || !(1..10_000).contains(&bp)
        {
            return full(400, err_body("invalid_order", "bad order"));
        }
        let bid = side == "bid";
        let plan = match &script {
            OrderScript::Fill
            | OrderScript::FillThen { .. }
            | OrderScript::Timeout { executed: true, .. }
            | OrderScript::HalfResponse { executed: true } => Some((c, bp, None, false)),
            OrderScript::FillAt { yes_price } => {
                Some((c, (yes_price * 10_000.0).round() as i64, None, false))
            }
            OrderScript::Partial { filled } => {
                Some((((filled * 100.0).round() as i64).min(c), bp, None, false))
            }
            OrderScript::NoFill => Some((0, bp, None, false)),
            OrderScript::AckMismatch { ack_fill } => {
                Some((c, bp, Some((ack_fill * 100.0).round() as i64), false))
            }
            OrderScript::Resting => Some((0, bp, None, true)),
            _ => None,
        };
        match &script {
            OrderScript::Timeout {
                executed: false,
                hold,
            } => return ExReply::Silent { hold: *hold },
            OrderScript::HalfResponse { executed: false } => {
                return ExReply::Half {
                    code: 500,
                    body: err_body("internal_server_error", "connection reset while processing"),
                }
            }
            _ => {}
        }
        let reply = match &script {
            OrderScript::RejectFunds => {
                return full(
                    400,
                    err_body("insufficient_balance", "insufficient balance"),
                )
            }
            OrderScript::RejectShard => return full(404, DEMO_SHARD_REJECT_BODY.to_string()),
            OrderScript::RejectDuplicate => {
                return full(
                    409,
                    err_body("order_already_exists", "order already exists"),
                )
            }
            OrderScript::RejectOther => {
                return full(400, err_body("invalid_order", "invalid order"))
            }
            OrderScript::Raw { code, body } => return full(*code, body.clone()),
            OrderScript::RateLimit { retry_after } => {
                return ExReply::Full {
                    code: 429,
                    retry_after: retry_after.clone(),
                    body: err_body("too_many_requests", "rate limited"),
                }
            }
            _ => plan,
        };
        let Some((mut want, mut fill_bp, ack_override, mut rest)) = reply else {
            return full(500, err_body("internal_server_error", "unreachable"));
        };
        if matches!(script, OrderScript::Fill) {
            if let Some((yb, ya)) = self.with(|st| st.books.get(&ticker).copied()) {
                let hit = if bid { bp >= ya } else { bp <= yb };
                fill_bp = if bid { ya } else { yb };
                if !hit {
                    want = 0;
                    if gtc {
                        rest = true;
                        fill_bp = bp;
                    }
                }
            }
        }
        let short = self.with(|st| {
            if !st.check_balance || reduce_only || want <= 0 {
                return false;
            }
            let cost = if bid {
                want * fill_bp
            } else {
                want * (10_000 - fill_bp)
            };
            cost + taker_fee_u(want, fill_bp) > st.cash_u
        });
        if short {
            return full(
                400,
                err_body("insufficient_balance", "insufficient balance"),
            );
        }
        let ack = self.with(|st| {
            st.next_id += 1;
            let order_id = format!("fake-{:06}", st.next_id);
            let (got, fee, cost) = Self::execute(st, &ticker, bid, reduce_only, fill_bp, want);
            let remaining = if rest { c - got } else { 0 };
            let o = FakeOrder {
                order_id: order_id.clone(),
                client_order_id: cid.clone(),
                ticker: ticker.clone(),
                book_side: side.clone(),
                reduce_only,
                yes_bp: fill_bp,
                initial_c: c,
                fill_c: got,
                remaining_c: remaining,
                status: if rest {
                    "resting".into()
                } else if got > 0 {
                    "executed".into()
                } else {
                    "canceled".into()
                },
                fee_u: fee,
                cost_u: cost,
                hidden_reads: st.read_delay,
            };
            st.orders.push(o);
            let shown = ack_override.unwrap_or(got);
            let v = if got > 0 {
                let per_bp = fee / got;
                json!({"average_fee_paid": px4(per_bp), "average_fill_price": px4(fill_bp),
                       "client_order_id": cid, "fill_count": cnt(shown), "order_id": order_id,
                       "remaining_count": cnt(remaining), "ts_ms": 1_795_155_251_021i64})
            } else {
                json!({"client_order_id": cid, "fill_count": cnt(shown), "order_id": order_id,
                       "remaining_count": cnt(remaining), "ts_ms": 1_795_155_251_021i64})
            };
            v.to_string()
        });
        match script {
            OrderScript::FillThen { code, body } => full(code, body),
            OrderScript::Timeout { hold, .. } => ExReply::Silent { hold },
            OrderScript::HalfResponse { .. } => ExReply::Half {
                code: 201,
                body: ack,
            },
            _ => full(201, ack),
        }
    }
}

#[cfg(test)]
mod exchange_tests {
    use super::*;

    #[test]
    fn taker_fee_matches_real_reconcile_fees() {
        assert_eq!(usd(taker_fee_u(5000, 8098)), "0.539100");
        assert_eq!(usd(taker_fee_u(5000, 7700)), "0.619900");
        assert_eq!(usd(taker_fee_u(5000, 2400)), "0.638400");
        assert_eq!(cnt(237), "2.37");
        assert_eq!(px4(taker_fee_u(5000, 2400) / 5000), "0.0127");
        assert_eq!(fixed("0.4300", 10_000), Some(4300));
        assert_eq!(fixed("0.43001", 10_000), None);
    }

    #[test]
    fn strict_markets_reject_unknown_and_closed() {
        let ex = FakeExchange::new(100.0);
        let body = |t: &str| {
            json!({"ticker": t, "client_order_id": format!("c-{t}"), "side": "bid", "action": "buy",
                   "count": "1.00", "price": "0.5000", "time_in_force": "immediate_or_cancel"})
            .to_string()
            .into_bytes()
        };
        let code = |r: ExReply| match r {
            ExReply::Full { code, body, .. } => (code, body),
            _ => panic!("应当是完整响应"),
        };
        assert_eq!(code(ex.create(&body("KX-ANY"))).0, 201);
        ex.with(|s| s.strict_markets = true);
        ex.add_market("KX-OPEN", "yes", 0);
        ex.add_market("KX-SHUT", "yes", 0);
        ex.with(|s| {
            s.markets.get_mut("KX-SHUT").unwrap().close_ts = Some(1000.0);
            s.markets.get_mut("KX-OPEN").unwrap().close_ts = Some(2000.0);
            s.now_s = Some(1500.0);
        });
        let cash0 = ex.cash();
        let n0 = ex.state().orders.len();
        let (c, b) = code(ex.create(&body("KX-NONE")));
        assert_eq!(c, 404);
        assert!(b.contains("market_not_found"), "{b}");
        let (c, b) = code(ex.create(&body("KX-SHUT")));
        assert_eq!(c, 409);
        assert!(b.contains("market_closed"), "{b}");
        assert_eq!(ex.state().orders.len(), n0, "拒了不建单");
        assert_eq!(ex.cash(), cash0, "拒了不扣钱");
        assert_eq!(code(ex.create(&body("KX-OPEN"))).0, 201);
        ex.with(|s| s.now_s = Some(2000.0));
        assert_eq!(code(ex.create(&body("KX-OPEN"))).0, 409);
    }

    #[test]
    fn not_mine_without_exchange_routes() {
        let ex = FakeExchange::new(10.0);
        let q = BTreeMap::new();
        for p in [
            "/trade-api/v2/markets",
            "/trade-api/v2/exchange/status",
            "/trade-api/v2/markets/KX-UNKNOWN",
        ] {
            assert!(matches!(
                ex.handle("GET", p, &q, (None, None, None), b"", None),
                ExReply::NotMine
            ));
        }
    }
}

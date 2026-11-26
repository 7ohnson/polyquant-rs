use crate::clock::{mono_ns, mono_s, wall_ns, wall_s};
use crate::collector::Collector;
use crate::discover::Discovery;
use crate::throttle::Throttle;
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use kalshi_core::backoff::Backoff;
use kalshi_core::coin_of_series;
use kalshi_core::market::Market;
use kalshi_core::parse::{num, parse_iso, utc};
use kalshi_core::pyfmt::py_round_n;
use kalshi_core::rest::Rest;
use kalshi_core::sign::Signer;
use kalshi_core::ws::{self as kws, WsStream};
use serde_json::{json, Value};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;
use tracing::Level;

pub struct RunCfg {
    pub ws_url: String,
    pub key_id: String,
    pub signer: Arc<Signer>,
    pub rest: Option<Rest>,
    pub connect_timeout: Duration,
    pub backoff: Backoff,
    pub ping_every: Duration,
}

fn until_next_second() -> Duration {
    let now = wall_s();
    Duration::from_secs_f64((1.0 - now.rem_euclid(1.0)).max(0.001))
}

async fn ws_next(
    ws: &mut Option<WsStream>,
) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
    match ws {
        Some(w) => w.next().await,
        None => std::future::pending().await,
    }
}

async fn opt_join<T>(h: &mut Option<JoinHandle<T>>) -> Result<T, tokio::task::JoinError> {
    match h {
        Some(h) => h.await,
        None => std::future::pending().await,
    }
}

async fn close_ws(ws: &mut Option<WsStream>) {
    if let Some(mut w) = ws.take() {
        let _ = tokio::time::timeout(Duration::from_secs(3), w.close(None)).await;
    }
}

pub async fn run(mut c: Collector, cfg: RunCfg, stop: impl Future<Output = ()>) -> Result<()> {
    tokio::pin!(stop);
    let (tx, mut rx) = mpsc::channel::<RestUpdate>(4);
    let mut rest_alive = cfg.rest.is_some();
    let ladder = c.o.ladder.clone().zip(c.ladder_status.clone());
    let rest_task = cfg.rest.clone().map(|r| match ladder {
        Some((lc, st)) => tokio::spawn(crate::ladder::ladder_loop(
            r,
            lc,
            c.dir().to_path_buf(),
            tx.clone(),
            c.rest_errors.clone(),
            st,
        )),
        None => tokio::spawn(rest_loop(
            r,
            c.o.series.clone(),
            c.dir().to_path_buf(),
            tx.clone(),
            c.rest_errors.clone(),
            c.o.rest_interval_s,
            c.o.linger_s,
        )),
    });
    drop(tx);
    let mut backoff = cfg.backoff.clone();
    let mut ws: Option<WsStream> = None;
    let mut connecting: Option<JoinHandle<Result<WsStream>>> = None;
    let gap = Duration::from_secs_f64(c.o.cmd_min_gap_s.max(0.0));
    let stale = c.o.stale_s;

    let retry = sleep_until(Instant::now());
    let snap_t = sleep_until(Instant::now() + until_next_second());
    let health_t =
        sleep_until(Instant::now() + Duration::from_secs_f64(c.o.health_interval_s.min(5.0)));
    let cmd_t = sleep_until(Instant::now());
    let ping_t = sleep_until(Instant::now() + cfg.ping_every);
    let mut watchdog =
        tokio::time::interval(Duration::from_secs_f64((stale / 3.0).clamp(0.01, 1.0)));
    watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(retry, snap_t, health_t, cmd_t, ping_t);
    let mut retry_armed = true;

    macro_rules! disconnect {
        ($ty:expr, $err:expr) => {{
            close_ws(&mut ws).await;
            let e: String = $err.into();
            let lived = c.on_disconnect(wall_s(), $ty, &e);
            let d = backoff.next(lived);
            retry
                .as_mut()
                .reset(Instant::now() + Duration::from_secs_f64(d));
            retry_armed = true;
        }};
    }

    loop {
        tokio::select! {
            biased;
            _ = &mut stop => break,
            r = opt_join(&mut connecting) => {
                connecting = None;
                match r {
                    Ok(Ok(s)) => {
                        ws = Some(s);
                        c.on_connected(wall_s());
                        ping_t.as_mut().reset(Instant::now() + cfg.ping_every);
                    }
                    Ok(Err(e)) => disconnect!("ConnectError", format!("{e:#}")),
                    Err(e) => disconnect!("JoinError", e.to_string()),
                }
            }
            m = ws_next(&mut ws) => match m {
                Some(Ok(Message::Text(t))) => c.handle_text(t.as_str(), wall_ns(), mono_ns()),
                Some(Ok(Message::Binary(b))) => match std::str::from_utf8(&b) {
                    Ok(s) => c.handle_text(s, wall_ns(), mono_ns()),
                    Err(_) => { c.thr.log("binary", Level::WARN, || "非 UTF-8 二进制帧".into()); }
                },
                Some(Ok(Message::Close(f))) => disconnect!("ConnectionClosed", format!("{f:?}")),
                Some(Ok(_)) => {}
                Some(Err(e)) => disconnect!("WsError", e.to_string()),
                None => disconnect!("ConnectionError", "WS 读循环结束"),
            },
            _ = &mut cmd_t, if ws.is_some() && !c.outbox.is_empty() => {
                if let (Some(w), Some(text)) = (ws.as_mut(), c.outbox.pop_front()) {
                    let r = w.send(Message::Text(text.into())).await;
                    cmd_t.as_mut().reset(Instant::now() + gap);
                    if let Err(e) = r {
                        disconnect!("WsSendError", e.to_string());
                    }
                }
            }
            _ = &mut snap_t => {
                c.tick(wall_s());
                snap_t.as_mut().reset(Instant::now() + until_next_second());
            }
            _ = &mut health_t => {
                let ok = match c.write_health(wall_s()) {
                    Ok(_) => true,
                    Err(e) => {
                        c.thr.log("health", Level::ERROR, || format!("写 health 失败: {e}"));
                        false
                    }
                };
                c.alarm_tick(wall_s(), ok);
                health_t.as_mut().reset(Instant::now() + Duration::from_secs_f64(c.o.health_interval_s));
            }
            _ = watchdog.tick(), if ws.is_some() => {
                if mono_s() - c.last_msg_mono.unwrap_or_else(mono_s) > stale {
                    disconnect!("StaleConnection", format!("{stale}s 无消息"));
                }
            }
            _ = &mut ping_t, if ws.is_some() => {
                if let Some(w) = ws.as_mut() {
                    if let Err(e) = w.send(Message::Ping(Default::default())).await {
                        disconnect!("WsSendError", e.to_string());
                    }
                }
                ping_t.as_mut().reset(Instant::now() + cfg.ping_every);
            }
            r = rx.recv(), if rest_alive => match r {
                Some(u) => {
                    c.exchange_active = u.exchange_active.or(c.exchange_active);
                    c.discovery_paths = u.paths;
                    c.update_markets(u.rows, u.now);
                }
                None => rest_alive = false,
            },
            _ = &mut retry, if retry_armed && ws.is_none() && connecting.is_none() => {
                retry_armed = false;
                let (url, kid, signer, to) = (cfg.ws_url.clone(), cfg.key_id.clone(), cfg.signer.clone(), cfg.connect_timeout);
                connecting = Some(tokio::spawn(async move { kws::connect(&url, &kid, &signer, to).await }));
            }
        }
    }
    if let Some(h) = connecting.take() {
        h.abort();
    }
    if let Some(h) = rest_task {
        h.abort();
    }
    close_ws(&mut ws).await;
    c.connected = false;
    c.shutdown(wall_s());
    tracing::info!("已停止,文件已 flush");
    Ok(())
}

// ---------------------------------------------------------------- REST

fn settled_path(dir: &Path, ts: f64) -> PathBuf {
    dir.join(utc(ts).format("settled_%Y-%m-%d.jsonl").to_string())
}

struct Seen {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl Seen {
    fn insert(&mut self, t: String) {
        if self.set.insert(t.clone()) {
            self.order.push_back(t);
        }
        while self.order.len() > 2000 {
            if let Some(o) = self.order.pop_front() {
                self.set.remove(&o);
            }
        }
    }
}

fn load_settled_seen(dir: &Path, now: f64) -> Seen {
    let mut s = Seen {
        order: VecDeque::new(),
        set: HashSet::new(),
    };
    for d in [now - 86400.0, now] {
        if let Ok(text) = std::fs::read_to_string(settled_path(dir, d)) {
            for line in text.lines() {
                if let Some(t) = serde_json::from_str::<Value>(line)
                    .ok()
                    .and_then(|v| v["ticker"].as_str().map(str::to_string))
                {
                    s.insert(t);
                }
            }
        }
    }
    s
}

pub struct RestUpdate {
    pub rows: Vec<Market>,
    pub now: f64,
    pub exchange_active: Option<bool>,
    pub paths: std::collections::BTreeMap<String, u64>,
}

pub async fn rest_loop(
    rest: Rest,
    series: Vec<String>,
    dir: PathBuf,
    tx: mpsc::Sender<RestUpdate>,
    errors: Arc<AtomicU64>,
    interval_s: f64,
    linger_s: f64,
) {
    let mut thr = Throttle::new(60.0);
    let mut seen = load_settled_seen(&dir, wall_s());
    let mut disco = Discovery::new(linger_s);
    loop {
        let exchange_active = match rest.exchange_status().await {
            Ok(v) => v.get("exchange_active").and_then(Value::as_bool),
            Err(e) => {
                thr.log("rest_status", Level::WARN, || {
                    format!(
                        "REST exchange/status 失败: {}",
                        trunc(&format!("{e:#}"), 160)
                    )
                });
                None
            }
        };
        let now = wall_s();
        let rows = disco.round(&rest, &series, now).await;
        if disco.errors_last > 0 {
            errors.fetch_add(disco.errors_last, Ordering::Relaxed);
        }
        let u = RestUpdate {
            rows,
            now,
            exchange_active,
            paths: disco.paths.clone(),
        };
        if tx.send(u).await.is_err() {
            return;
        }
        for s in &series {
            let settled = match rest.settled_markets(s).await {
                Ok(v) => v,
                Err(e) => {
                    errors.fetch_add(1, Ordering::Relaxed);
                    thr.log("rest_settled", Level::WARN, || {
                        format!("REST settled {s} 失败: {}", trunc(&format!("{e:#}"), 160))
                    });
                    continue;
                }
            };
            for r in settled {
                let Some(t) = r
                    .get("ticker")
                    .and_then(Value::as_str)
                    .filter(|t| !t.is_empty())
                else {
                    continue;
                };
                if seen.set.contains(t) {
                    continue;
                }
                let close_ts = parse_iso(r.get("close_time")).unwrap_or(now);
                let rec = json!({
                    "ticker": t, "coin": coin_of_series(s), "result": r.get("result"),
                    "expiration_value": r.get("expiration_value"), "strike": num(r.get("floor_strike")),
                    "close_ts": close_ts, "settlement_ts": r.get("settlement_ts"), "fetched_ts": py_round_n(now, 3),
                });
                if let Err(e) = append_line(&settled_path(&dir, close_ts), &py_json(&rec)) {
                    thr.log("settled_write", Level::ERROR, || {
                        format!("写 settled 失败: {e}")
                    });
                    continue;
                }
                seen.insert(t.to_string());
            }
        }
        let now = wall_s();
        let boundary = (now / 900.0).floor() * 900.0 + 900.0 + 2.0;
        tokio::time::sleep(Duration::from_secs_f64(
            interval_s.min(boundary - now).max(0.05),
        ))
        .await;
    }
}

fn trunc(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

fn append_line(p: &Path, line: &str) -> std::io::Result<()> {
    if let Some(d) = p.parent() {
        std::fs::create_dir_all(d)?;
    }
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(p)?;
    writeln!(f, "{line}")
}

pub fn py_json(v: &Value) -> String {
    struct PyFmt;
    impl serde_json::ser::Formatter for PyFmt {
        fn begin_array_value<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if first {
                Ok(())
            } else {
                w.write_all(b", ")
            }
        }
        fn begin_object_key<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if first {
                Ok(())
            } else {
                w.write_all(b", ")
            }
        }
        fn begin_object_value<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
        ) -> std::io::Result<()> {
            w.write_all(b": ")
        }
    }
    let mut out = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut out, PyFmt);
    let _ = serde::Serialize::serialize(v, &mut ser);
    String::from_utf8(out).unwrap_or_default()
}

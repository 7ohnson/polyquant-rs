//! Event loop: one task drives the socket, the command queue, the per-second snapshot, health, the watchdog
//! and reconnects. A second task does the REST polling, so a slow request never delays a frame.

use crate::collector::Collector;
use crate::mono_s;
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use kalshi_core::backoff::Backoff;
use kalshi_core::coin_of_series;
use kalshi_core::creds::Credentials;
use kalshi_core::discover::Discovery;
use kalshi_core::market::Market;
use kalshi_core::parse::{num, parse_iso, utc};
use kalshi_core::rest::Rest;
use kalshi_core::ws::{self as kws, WsStream};
use kalshi_core::{wall_ns, wall_s};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;
use tracing::Level;

pub struct RunCfg {
    pub ws_url: String,
    pub creds: Credentials,
    /// `None` turns discovery and settlements off.
    pub rest: Option<Rest>,
    pub connect_timeout: Duration,
    pub backoff: Backoff,
    pub ping_every: Duration,
}

fn until_next_second() -> Duration {
    Duration::from_secs_f64((1.0 - wall_s().rem_euclid(1.0)).max(0.001))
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

/// Record until `stop` resolves, then finish the files.
pub async fn run(mut c: Collector, cfg: RunCfg, stop: impl Future<Output = ()>) -> Result<()> {
    kalshi_core::rest::check_url(&cfg.ws_url, kalshi_core::WS_PATH)?;
    tokio::pin!(stop);
    let (tx, mut rx) = mpsc::channel::<RestUpdate>(4);
    let mut rest_alive = cfg.rest.is_some();
    let rest_task = cfg.rest.clone().map(|r| {
        tokio::spawn(rest_loop(
            r,
            c.o.series.clone(),
            c.o.data_dir.clone(),
            tx,
            c.o.rest_interval_s,
            c.o.linger_s,
        ))
    });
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
        ($why:expr) => {{
            let why: String = $why.into();
            close_ws(&mut ws).await;
            let lived = c.on_disconnect(wall_s(), &why);
            let d = Duration::from_secs_f64(backoff.next(lived));
            retry.as_mut().reset(Instant::now() + d);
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
                    Ok(Err(e)) => disconnect!(format!("{e:#}")),
                    Err(e) => disconnect!(e.to_string()),
                }
            }
            // Timers go before the socket: a burst of frames must not starve the snapshot.
            _ = &mut snap_t => {
                c.tick(wall_s());
                snap_t.as_mut().reset(Instant::now() + until_next_second());
            }
            _ = &mut health_t => {
                if let Err(e) = c.write_health(wall_s()) {
                    c.thr.log("health", Level::ERROR, || format!("cannot write health: {e}"));
                }
                health_t.as_mut().reset(Instant::now() + Duration::from_secs_f64(c.o.health_interval_s));
            }
            _ = &mut cmd_t, if ws.is_some() && !c.outbox.is_empty() => {
                if let (Some(w), Some(text)) = (ws.as_mut(), c.outbox.pop_front()) {
                    let r = w.send(Message::Text(text.into())).await;
                    cmd_t.as_mut().reset(Instant::now() + gap);
                    if let Err(e) = r {
                        disconnect!(format!("send: {e}"));
                    }
                }
            }
            _ = watchdog.tick(), if ws.is_some() => {
                if c.last_msg_mono.is_some_and(|t| mono_s() - t > stale) {
                    disconnect!(format!("no data for {stale} s"));
                }
            }
            _ = &mut ping_t, if ws.is_some() => {
                if let Some(w) = ws.as_mut() {
                    if let Err(e) = w.send(Message::Ping(Default::default())).await {
                        disconnect!(format!("send: {e}"));
                    }
                }
                ping_t.as_mut().reset(Instant::now() + cfg.ping_every);
            }
            r = rx.recv(), if rest_alive => match r {
                Some(u) => {
                    c.exchange_active = u.exchange_active.or(c.exchange_active);
                    c.discovery_paths = u.paths;
                    c.rest_errors += u.errors;
                    c.update_markets(u.rows, u.now);
                }
                None => rest_alive = false,
            },
            m = ws_next(&mut ws) => match m {
                Some(Ok(Message::Text(t))) => c.handle_text(t.as_str(), wall_ns()),
                Some(Ok(Message::Close(f))) => disconnect!(format!("closed by the exchange: {f:?}")),
                Some(Ok(_)) => {}
                Some(Err(e)) => disconnect!(e.to_string()),
                None => disconnect!("connection closed"),
            },
            _ = &mut retry, if retry_armed && ws.is_none() && connecting.is_none() => {
                retry_armed = false;
                let (url, creds, to) = (cfg.ws_url.clone(), cfg.creds.clone(), cfg.connect_timeout);
                connecting = Some(tokio::spawn(async move {
                    kws::connect(&url, &creds.key_id, &creds.signer, to).await
                }));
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
    c.shutdown(wall_s());
    tracing::info!("stopped, files are complete");
    Ok(())
}

// ---------------------------------------------------------------- REST

fn settled_path(dir: &Path, ts: f64) -> PathBuf {
    dir.join(utc(ts).format("settled_%Y-%m-%d.jsonl").to_string())
}

/// Tickers already on disk for the day of `now` and the day before, so a restart writes no result twice.
fn load_settled(dir: &Path, now: f64) -> HashSet<String> {
    [now - 86400.0, now]
        .iter()
        .filter_map(|t| std::fs::read_to_string(settled_path(dir, *t)).ok())
        .flat_map(|text| {
            text.lines()
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                .filter_map(|v| v["ticker"].as_str().map(str::to_string))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// What one REST round found.
struct RestUpdate {
    rows: Vec<Market>,
    now: f64,
    /// `None` when the status endpoint did not answer.
    exchange_active: Option<bool>,
    paths: BTreeMap<String, u64>,
    errors: u64,
}

async fn rest_loop(
    rest: Rest,
    series: Vec<String>,
    dir: PathBuf,
    tx: mpsc::Sender<RestUpdate>,
    interval_s: f64,
    linger_s: f64,
) {
    let mut seen = load_settled(&dir, wall_s());
    let mut disco = Discovery::new(linger_s);
    let mut errors = 0;
    loop {
        let exchange_active = match rest.exchange_status().await {
            Ok(v) => v["exchange_active"].as_bool(),
            Err(e) => {
                tracing::warn!("{e:#}");
                errors += 1;
                None
            }
        };
        let now = wall_s();
        let rows = disco.round(&rest, &series, now).await;
        let u = RestUpdate {
            rows,
            now,
            exchange_active,
            paths: disco.paths.clone(),
            errors: std::mem::take(&mut errors) + disco.errors_last,
        };
        if tx.send(u).await.is_err() {
            return;
        }
        for s in &series {
            match rest.settled_markets(s).await {
                Ok(rows) => {
                    if let Err(e) = write_settled(&dir, coin_of_series(s), &rows, &mut seen) {
                        tracing::error!("cannot write settlements: {e}");
                    }
                }
                Err(e) => {
                    tracing::warn!("{e:#}");
                    errors += 1;
                }
            }
        }
        // The next market is worth finding right after the quarter hour.
        let now = wall_s();
        let boundary = (now / 900.0).floor() * 900.0 + 902.0;
        let wait = interval_s.min(boundary - now).max(0.05);
        tokio::time::sleep(Duration::from_secs_f64(wait)).await;
    }
}

fn write_settled(
    dir: &Path,
    coin: &str,
    rows: &[Value],
    seen: &mut HashSet<String>,
) -> std::io::Result<()> {
    for r in rows {
        let (Some(t), Some(close_ts)) = (r["ticker"].as_str(), parse_iso(r.get("close_time")))
        else {
            continue;
        };
        if seen.contains(t) {
            continue;
        }
        let rec = json!({
            "ticker": t, "coin": coin, "result": r["result"], "expiration_value": r["expiration_value"],
            "strike": num(r.get("floor_strike")), "close_ts": close_ts, "settlement_ts": r["settlement_ts"],
        });
        std::fs::create_dir_all(dir)?;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(settled_path(dir, close_ts))?
            .write_all(format!("{rec}\n").as_bytes())?;
        seen.insert(t.to_string());
    }
    Ok(())
}

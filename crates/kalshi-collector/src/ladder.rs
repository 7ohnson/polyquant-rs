use crate::run::{py_json, RestUpdate};
use crate::throttle::Throttle;
use anyhow::{anyhow, bail, Result};
use chrono::NaiveDate;
use kalshi_core::market::{discoverable, Market};
use kalshi_core::parse::{num, parse_iso, utc};
use kalshi_core::pyfmt::py_round_n;
use kalshi_core::rest::Rest;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::Level;

pub const HORIZON_S: f64 = 3900.0;
pub const BACK_S: f64 = 30.0;
pub const MAX_PAGES: usize = 3;
pub const PAGE_LIMIT: usize = 1000;
pub const SEEN_CAP: usize = 2000;
pub const MARKER: &str = ".ladder_mode";
pub const MAIN_DIRS: [&str; 2] = ["/opt/polyquant/data/kalshi", "data/kalshi"];
pub const SETTLE_AFTER_S: [f64; 3] = [180.0, 600.0, 1800.0];

#[derive(Debug, Clone, PartialEq)]
pub struct LadderCfg {
    pub series: Vec<(String, String)>,
    pub poll_s: f64,
    pub lo: f64,
    pub hi: f64,
    pub pad: usize,
    pub max_per_event: usize,
    pub max_total: usize,
    pub linger_s: f64,
    pub self_prune_days: u32,
}

impl Default for LadderCfg {
    fn default() -> Self {
        LadderCfg {
            series: vec![
                ("KXBTCD".into(), "BTC".into()),
                ("KXETHD".into(), "ETH".into()),
            ],
            poll_s: 30.0,
            lo: 0.02,
            hi: 0.98,
            pad: 3,
            max_per_event: 40,
            max_total: 96,
            linger_s: 30.0,
            self_prune_days: 0,
        }
    }
}

impl LadderCfg {
    pub fn coin_of(&self, series: &str) -> Option<&str> {
        self.series
            .iter()
            .find(|(s, _)| s == series)
            .map(|(_, c)| c.as_str())
    }
}

pub fn parse_ladder_series(s: &str) -> Result<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = Vec::new();
    for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let Some((se, co)) = part.split_once(':') else {
            bail!("[配置错] --ladder-series 每项要写成 系列:币(如 KXBTCD:BTC),收到 {part:?}");
        };
        let (se, co) = (se.trim().to_uppercase(), co.trim().to_uppercase());
        if se.is_empty() || !se.chars().all(|c| c.is_ascii_alphanumeric()) {
            bail!("[配置错] --ladder-series 系列名不合法:{se:?}");
        }
        if kalshi_core::index_of_coin(&co).is_none() {
            bail!("[配置错] --ladder-series 的币只支持 BTC / ETH / SOL / XRP / DOGE,收到 {co:?}");
        }
        if out.iter().any(|(x, _)| *x == se) {
            bail!("[配置错] --ladder-series 系列重复:{se}");
        }
        out.push((se, co));
    }
    if out.is_empty() {
        bail!("[配置错] --ladder-series 为空");
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct CliIn<'a> {
    pub ladder_series: Option<&'a str>,
    pub coins_explicit: bool,
    pub data_dir: Option<&'a Path>,
    pub self_prune_days: Option<u32>,
    pub max_markets: Option<usize>,
    pub poll_s: f64,
    pub lo: f64,
    pub hi: f64,
    pub pad: usize,
    pub max_per_event: usize,
}

fn norm_path(p: &Path) -> PathBuf {
    if let Ok(c) = std::fs::canonicalize(p) {
        return c;
    }
    let abs = std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
    let mut out = PathBuf::new();
    for c in abs.components() {
        match c {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub fn check_ladder_dir(dir: &Path) -> Result<()> {
    let d = norm_path(dir);
    for m in MAIN_DIRS {
        let m = norm_path(Path::new(m));
        if d.starts_with(&m) || m.starts_with(&d) {
            bail!(
                "[配置错] 阶梯模式的 --data-dir {} 与主采集目录 {} 重叠,拒绝启动",
                d.display(),
                m.display()
            );
        }
    }
    Ok(())
}

pub fn check_cli(i: &CliIn) -> Result<Option<Vec<(String, String)>>> {
    let Some(ls) = i.ladder_series else {
        if i.self_prune_days.is_some() {
            bail!("[配置错] --self-prune-days 只能和 --ladder-series 一起用(主采集目录的清理归数据机 kalshi_prune.sh)");
        }
        if i.max_markets.is_some() {
            bail!("[配置错] --max-markets 只能和 --ladder-series 一起用");
        }
        return Ok(None);
    };
    if i.coins_explicit {
        bail!("[配置错] --ladder-series 与 --coins 不能同时给(阶梯模式不采 15 分钟系列)");
    }
    let Some(dir) = i.data_dir else {
        bail!("[配置错] 阶梯模式必须显式给 --data-dir(不能用默认目录)");
    };
    check_ladder_dir(dir)?;
    if let Some(n) = i.self_prune_days {
        if n > 365 {
            bail!("[配置错] --self-prune-days 只能是 0(关)或 1–365,收到 {n}");
        }
    }
    if let Some(m) = i.max_markets {
        if !(1..=400).contains(&m) {
            bail!("[配置错] --max-markets 只能是 1–400,收到 {m}");
        }
    }
    if i.pad > 50 {
        bail!("[配置错] --ladder-pad 只能是 0–50,收到 {}", i.pad);
    }
    if !(1..=200).contains(&i.max_per_event) {
        bail!(
            "[配置错] --ladder-max-per-event 只能是 1–200,收到 {}",
            i.max_per_event
        );
    }
    if !(i.poll_s >= 10.0 && i.poll_s <= 600.0) {
        bail!(
            "[配置错] --ladder-poll-secs 只能是 10–600,收到 {}",
            i.poll_s
        );
    }
    let in01 = |x: f64| x > 0.0 && x < 1.0;
    if !(in01(i.lo) && in01(i.hi) && i.lo < i.hi) {
        bail!(
            "[配置错] --ladder-lo / --ladder-hi 要在 (0,1) 内且 lo < hi,收到 {} / {}",
            i.lo,
            i.hi
        );
    }
    parse_ladder_series(ls).map(Some)
}

pub fn prepare_dir(dir: &Path, series: &[(String, String)], now: f64) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let mk = dir.join(MARKER);
    if let Ok(md) = std::fs::symlink_metadata(&mk) {
        if md.file_type().is_file() {
            return Ok(());
        }
        bail!("[配置错] {} 不是普通文件,拒绝启动", mk.display());
    }
    for e in std::fs::read_dir(dir)?.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if name == "health.json" || prune_target(&name).is_some() {
            bail!(
                "[配置错] {} 里已有采集数据({name})但没有 {MARKER} 标记:不是阶梯模式的目录,拒绝启动",
                dir.display()
            );
        }
    }
    let body = json!({"mode": "ladder", "series": series.iter().map(|(s, c)| format!("{s}:{c}")).collect::<Vec<_>>(),
                      "created_utc": utc(now).format("%Y-%m-%dT%H:%M:%SZ").to_string()});
    let tmp = dir.join(format!("{MARKER}.tmp"));
    std::fs::write(&tmp, format!("{body}\n"))?;
    std::fs::rename(&tmp, &mk)?;
    tracing::info!("写阶梯目录标记 {}", mk.display());
    Ok(())
}

fn has_marker(dir: &Path) -> bool {
    std::fs::symlink_metadata(dir.join(MARKER)).is_ok_and(|m| m.file_type().is_file())
}

pub fn price(row: &Value, cents_key: &str, dollars_key: &str) -> Option<f64> {
    if let Some(v) = num(row.get(dollars_key)) {
        return Some(v);
    }
    num(row.get(cents_key)).map(|c| c / 100.0)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Quote {
    pub ticker: String,
    pub event: String,
    pub series: String,
    pub strike: f64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub open_ts: f64,
    pub close_ts: f64,
}

impl Quote {
    pub fn mid(&self) -> Option<f64> {
        match (self.bid, self.ask) {
            (Some(b), Some(a)) => Some((a + b) / 2.0),
            (Some(b), None) => Some(b),
            (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }
}

pub fn quote_from_rest(row: &Value, series: &str) -> Option<Quote> {
    if row.get("strike_type").and_then(Value::as_str) != Some("greater") {
        return None;
    }
    if !discoverable(row) {
        return None;
    }
    let ticker = row.get("ticker")?.as_str()?.to_string();
    let strike = num(row.get("floor_strike"))?;
    let close_ts = parse_iso(row.get("close_time"))?;
    let open_ts = parse_iso(row.get("open_time")).unwrap_or(close_ts - 3600.0);
    let event = row
        .get("event_ticker")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| ticker.rsplit_once('-').map(|(e, _)| e.to_string()))?;
    let bid = price(row, "yes_bid", "yes_bid_dollars").filter(|b| *b > 0.0);
    let ask = price(row, "yes_ask", "yes_ask_dollars").filter(|a| *a > 0.0 && *a < 1.0);
    Some(Quote {
        ticker,
        event,
        series: series.to_string(),
        strike,
        bid,
        ask,
        open_ts,
        close_ts,
    })
}

pub fn pick_event(q: &[Quote], lo: f64, hi: f64, pad: usize) -> (Vec<usize>, Option<f64>) {
    let n = q.len();
    let center = center_strike(q);
    let active: Vec<usize> = (0..n)
        .filter(|&i| {
            let (b, a) = (q[i].bid, q[i].ask);
            (b.is_some() || a.is_some()) && a.is_none_or(|a| a >= lo) && b.is_none_or(|b| b <= hi)
        })
        .collect();
    let (first, last) = if let (Some(&f), Some(&l)) = (active.first(), active.last()) {
        (f, l)
    } else if let Some(i) = cross_half(q) {
        (i, i + 1)
    } else {
        return (Vec::new(), center);
    };
    let a = first.saturating_sub(pad);
    let b = last.saturating_add(pad).min(n - 1);
    ((a..=b).collect(), center)
}

fn cross_half(q: &[Quote]) -> Option<usize> {
    let m: Vec<(usize, f64)> = q
        .iter()
        .enumerate()
        .filter_map(|(i, x)| x.mid().map(|v| (i, v)))
        .collect();
    m.windows(2)
        .find(|w| w[0].1 >= 0.5 && w[1].1 < 0.5)
        .map(|w| w[0].0)
}

fn center_strike(q: &[Quote]) -> Option<f64> {
    let m: Vec<(f64, f64)> = q
        .iter()
        .filter_map(|x| x.mid().map(|v| (x.strike, v)))
        .collect();
    for w in m.windows(2) {
        let ((s0, v0), (s1, v1)) = (w[0], w[1]);
        if v0 >= 0.5 && v1 < 0.5 {
            let f = if v0 > v1 { (v0 - 0.5) / (v0 - v1) } else { 0.5 };
            return Some(s0 + f * (s1 - s0));
        }
    }
    m.iter()
        .min_by(|a, b| (a.1 - 0.5).abs().total_cmp(&(b.1 - 0.5).abs()))
        .map(|x| x.0)
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventSel {
    pub series: String,
    pub close_ts: f64,
    pub picked: BTreeMap<String, Market>,
    pub center: Option<f64>,
}

#[derive(Debug, Default, Clone)]
pub struct Selector {
    pub events: BTreeMap<String, EventSel>,
}

impl Selector {
    pub fn update(&mut self, quotes: &[Quote], cfg: &LadderCfg, now: f64) -> Vec<Market> {
        let linger = cfg.linger_s;
        self.events.retain(|_, e| now <= e.close_ts + linger);
        let mut by_ev: BTreeMap<String, Vec<Quote>> = BTreeMap::new();
        for q in quotes {
            if q.close_ts > now && q.close_ts - now <= HORIZON_S {
                by_ev.entry(q.event.clone()).or_default().push(q.clone());
            }
        }
        let mut order: Vec<(f64, String)> = by_ev
            .iter()
            .map(|(e, v)| {
                (
                    v.iter().map(|q| q.close_ts).fold(f64::MAX, f64::min),
                    e.clone(),
                )
            })
            .collect();
        order.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut total: usize = self
            .events
            .values()
            .filter(|e| e.close_ts > now)
            .map(|e| e.picked.len())
            .sum();
        for (_, ev) in order {
            let mut qs = by_ev.remove(&ev).unwrap_or_default();
            qs.sort_by(|a, b| a.strike.total_cmp(&b.strike));
            qs.dedup_by(|a, b| a.ticker == b.ticker);
            let (idx, center) = pick_event(&qs, cfg.lo, cfg.hi, cfg.pad);
            let first = &qs[0];
            let es = self.events.entry(ev.clone()).or_insert_with(|| EventSel {
                series: first.series.clone(),
                close_ts: first.close_ts,
                picked: BTreeMap::new(),
                center: None,
            });
            if center.is_some() {
                es.center = center;
            }
            let mut new: Vec<&Quote> = idx
                .iter()
                .map(|&i| &qs[i])
                .filter(|q| !es.picked.contains_key(&q.ticker))
                .collect();
            if let Some(c) = es.center {
                new.sort_by(|a, b| (a.strike - c).abs().total_cmp(&(b.strike - c).abs()));
            }
            let room_ev = cfg.max_per_event.saturating_sub(es.picked.len());
            let room_tot = cfg.max_total.saturating_sub(total);
            for q in new.into_iter().take(room_ev.min(room_tot)) {
                let coin = cfg.coin_of(&q.series).unwrap_or(&q.series).to_string();
                es.picked.insert(
                    q.ticker.clone(),
                    Market {
                        ticker: q.ticker.clone(),
                        coin,
                        strike: Some(q.strike),
                        open_ts: q.open_ts,
                        close_ts: q.close_ts,
                    },
                );
                total += 1;
            }
        }
        self.events.retain(|_, e| !e.picked.is_empty());
        self.markets()
    }

    pub fn markets(&self) -> Vec<Market> {
        self.events
            .values()
            .flat_map(|e| e.picked.values().cloned())
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SettleJob {
    pub series: String,
    pub coin: String,
    pub close_ts: f64,
    pub tickers: BTreeSet<String>,
    pub done: BTreeSet<String>,
    pub tries: usize,
}

#[derive(Debug, Default, Clone)]
pub struct Settler {
    pub jobs: BTreeMap<String, SettleJob>,
    pub seen: HashSet<String>,
    pub seen_order: VecDeque<String>,
    pub written: u64,
    pub gave_up: u64,
}

impl Settler {
    pub fn remember(&mut self, t: &str) {
        if self.seen.insert(t.to_string()) {
            self.seen_order.push_back(t.to_string());
        }
        while self.seen_order.len() > SEEN_CAP {
            if let Some(o) = self.seen_order.pop_front() {
                self.seen.remove(&o);
            }
        }
    }

    pub fn track(&mut self, sel: &Selector, cfg: &LadderCfg) {
        for (ev, e) in &sel.events {
            let j = self.jobs.entry(ev.clone()).or_insert_with(|| SettleJob {
                series: e.series.clone(),
                coin: cfg.coin_of(&e.series).unwrap_or(&e.series).to_string(),
                close_ts: e.close_ts,
                tickers: BTreeSet::new(),
                done: BTreeSet::new(),
                tries: 0,
            });
            for t in e.picked.keys() {
                if !self.seen.contains(t) {
                    j.tickers.insert(t.clone());
                } else {
                    j.done.insert(t.clone());
                    j.tickers.insert(t.clone());
                }
            }
        }
    }

    pub fn due(&self, now: f64) -> Vec<String> {
        self.jobs
            .iter()
            .filter(|(_, j)| {
                SETTLE_AFTER_S
                    .get(j.tries)
                    .is_some_and(|d| now >= j.close_ts + d)
            })
            .map(|(e, _)| e.clone())
            .collect()
    }

    pub fn next_due(&self) -> Option<f64> {
        self.jobs
            .values()
            .filter_map(|j| SETTLE_AFTER_S.get(j.tries).map(|d| j.close_ts + d))
            .min_by(f64::total_cmp)
    }

    pub fn apply(&mut self, ev: &str, rows: Option<&[Value]>, now: f64) -> Vec<Value> {
        let Some(j) = self.jobs.get_mut(ev) else {
            return Vec::new();
        };
        j.tries += 1;
        let mut out = Vec::new();
        for r in rows.unwrap_or_default() {
            let Some(t) = r.get("ticker").and_then(Value::as_str) else {
                continue;
            };
            if !j.tickers.contains(t) || j.done.contains(t) {
                continue;
            }
            let res = r.get("result").and_then(Value::as_str).unwrap_or("");
            if res.is_empty() {
                continue;
            }
            let close_ts = parse_iso(r.get("close_time")).unwrap_or(j.close_ts);
            out.push(json!({
                "ticker": t, "coin": j.coin, "result": r.get("result"),
                "expiration_value": r.get("expiration_value"), "strike": num(r.get("floor_strike")),
                "close_ts": close_ts, "settlement_ts": r.get("settlement_ts"), "fetched_ts": py_round_n(now, 3),
            }));
            j.done.insert(t.to_string());
        }
        self.written += out.len() as u64;
        let finished = j.done.len() >= j.tickers.len();
        if finished || j.tries >= SETTLE_AFTER_S.len() {
            if !finished {
                let miss = j.tickers.len().saturating_sub(j.done.len());
                self.gave_up += miss as u64;
                tracing::warn!("阶梯结算 {ev}:查了 {} 次仍有 {miss} 个没结果,放弃", j.tries);
            }
            self.jobs.remove(ev);
        }
        for r in &out {
            if let Some(t) = r["ticker"].as_str() {
                let t = t.to_string();
                self.remember(&t);
            }
        }
        out
    }
}

fn settled_path(dir: &Path, ts: f64) -> PathBuf {
    dir.join(utc(ts).format("settled_%Y-%m-%d.jsonl").to_string())
}

fn load_seen(dir: &Path, now: f64) -> Vec<String> {
    let mut s = Vec::new();
    for d in [now - 86400.0, now] {
        if let Ok(text) = std::fs::read_to_string(settled_path(dir, d)) {
            for line in text.lines() {
                if let Some(t) = serde_json::from_str::<Value>(line)
                    .ok()
                    .and_then(|v| v["ticker"].as_str().map(str::to_string))
                {
                    s.push(t);
                }
            }
        }
    }
    s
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

fn day_of(s: &str) -> Option<NaiveDate> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    if !b
        .iter()
        .enumerate()
        .all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit())
    {
        return None;
    }
    NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()
}

pub fn prune_target(name: &str) -> Option<(NaiveDate, bool)> {
    if let Some(d) = day_of(name) {
        return Some((d, true));
    }
    for (pre, suf) in [
        ("snap_", ".jsonl.gz"),
        ("settled_", ".jsonl"),
        ("health_", ".jsonl"),
    ] {
        if let Some(mid) = name.strip_prefix(pre).and_then(|r| r.strip_suffix(suf)) {
            if let Some(d) = day_of(mid) {
                return Some((d, false));
            }
        }
    }
    None
}

pub fn self_prune(dir: &Path, today: NaiveDate, keep_days: u32) -> Vec<String> {
    let mut gone = Vec::new();
    if keep_days == 0 {
        return gone;
    }
    if !has_marker(dir) {
        tracing::warn!("自清理跳过:{} 没有 {MARKER} 标记", dir.display());
        return gone;
    }
    let Some(cutoff) = today.checked_sub_days(chrono::Days::new(keep_days as u64)) else {
        tracing::warn!("自清理跳过:{today} 减 {keep_days} 天越界");
        return gone;
    };
    let Ok(rd) = std::fs::read_dir(dir) else {
        return gone;
    };
    let mut items: Vec<(String, PathBuf, bool)> = Vec::new();
    for e in rd.flatten() {
        let Ok(name) = e.file_name().into_string() else {
            continue;
        };
        let Some((d, want_dir)) = prune_target(&name) else {
            continue;
        };
        if d >= cutoff {
            continue;
        }
        let Ok(md) = std::fs::symlink_metadata(e.path()) else {
            continue;
        };
        let ft = md.file_type();
        if ft.is_symlink() || (want_dir && !ft.is_dir()) || (!want_dir && !ft.is_file()) {
            continue;
        }
        items.push((name, e.path(), want_dir));
    }
    items.sort();
    for (name, p, is_dir) in items {
        let r = if is_dir {
            std::fs::remove_dir_all(&p)
        } else {
            std::fs::remove_file(&p)
        };
        match r {
            Ok(()) => gone.push(name),
            Err(e) => tracing::warn!("自清理删 {} 失败: {e}", p.display()),
        }
    }
    if !gone.is_empty() {
        tracing::info!("自清理(保留 {keep_days} 天,早于 {cutoff}):删了 {gone:?}");
    }
    gone
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SeriesStatus {
    pub coin: String,
    pub event: Option<String>,
    pub n_selected: usize,
    pub strike_lo: Option<f64>,
    pub strike_hi: Option<f64>,
    #[serde(skip)]
    pub last_ok_ts: Option<f64>,
    pub poll_age_s: Option<f64>,
    pub n_rows: usize,
    pub empty_polls: u64,
    pub fail_polls: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct LadderStatus {
    pub poll_s: f64,
    pub rounds: u64,
    pub series: BTreeMap<String, SeriesStatus>,
    pub settle_pending: usize,
    pub settled_written: u64,
    pub settle_gave_up: u64,
    pub self_prune_days: u32,
    pub pruned_total: u64,
    pub pruned_last: Vec<String>,
    pub pruned_at: Option<String>,
}

impl LadderStatus {
    pub fn new(cfg: &LadderCfg) -> Self {
        LadderStatus {
            poll_s: cfg.poll_s,
            self_prune_days: cfg.self_prune_days,
            series: cfg
                .series
                .iter()
                .map(|(s, c)| {
                    (
                        s.clone(),
                        SeriesStatus {
                            coin: c.clone(),
                            ..Default::default()
                        },
                    )
                })
                .collect(),
            ..Default::default()
        }
    }

    pub fn to_value(&self, now: f64) -> Value {
        let mut s = self.clone();
        for v in s.series.values_mut() {
            v.poll_age_s = v.last_ok_ts.map(|t| py_round_n(now - t, 1));
        }
        serde_json::to_value(&s).unwrap_or(Value::Null)
    }

    fn fill_selection(&mut self, sel: &Selector) {
        for (s, st) in self.series.iter_mut() {
            let ev = sel
                .events
                .iter()
                .filter(|(_, e)| e.series == *s)
                .min_by(|a, b| a.1.close_ts.total_cmp(&b.1.close_ts));
            st.event = ev.map(|(k, _)| k.clone());
            st.n_selected = sel
                .events
                .values()
                .filter(|e| e.series == *s)
                .map(|e| e.picked.len())
                .sum();
            let ks: Vec<f64> = ev
                .map(|(_, e)| e.picked.values().filter_map(|m| m.strike).collect())
                .unwrap_or_default();
            st.strike_lo = ks.iter().copied().min_by(f64::total_cmp);
            st.strike_hi = ks.iter().copied().max_by(f64::total_cmp);
        }
    }
}

#[allow(async_fn_in_trait)]
pub trait LadderRest {
    async fn window_page(
        &self,
        series: &str,
        lo: i64,
        hi: i64,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>)>;
    async fn event_markets(&self, event: &str) -> Result<Vec<Value>>;
}

fn markets_and_cursor(v: Value) -> Result<(Vec<Value>, Option<String>)> {
    let ms = match v.get("markets") {
        Some(Value::Array(a)) => a.clone(),
        Some(Value::Null) => Vec::new(),
        _ => return Err(anyhow!("返回里没有 markets 数组")),
    };
    let cur = v
        .get("cursor")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok((ms, cur))
}

impl LadderRest for Rest {
    async fn window_page(
        &self,
        series: &str,
        lo: i64,
        hi: i64,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let (lo, hi, lim) = (lo.to_string(), hi.to_string(), limit.to_string());
        let mut q = vec![
            ("series_ticker", series),
            ("min_close_ts", lo.as_str()),
            ("max_close_ts", hi.as_str()),
            ("limit", lim.as_str()),
        ];
        if let Some(c) = cursor {
            q.push(("cursor", c));
        }
        markets_and_cursor(self.get("/markets", &q, false).await?)
    }

    async fn event_markets(&self, event: &str) -> Result<Vec<Value>> {
        let q = [("event_ticker", event), ("limit", "1000")];
        Ok(markets_and_cursor(self.get("/markets", &q, false).await?)?.0)
    }
}

pub struct Ladder {
    pub cfg: LadderCfg,
    pub dir: PathBuf,
    pub sel: Selector,
    pub settler: Settler,
    pub status: Arc<Mutex<LadderStatus>>,
    pub errors: Arc<AtomicU64>,
    pub rows_total: u64,
    pub page_limit: usize,
    prune_day: Option<NaiveDate>,
    thr: Throttle,
}

impl Ladder {
    pub fn new(
        cfg: LadderCfg,
        dir: PathBuf,
        status: Arc<Mutex<LadderStatus>>,
        errors: Arc<AtomicU64>,
        now: f64,
    ) -> Self {
        let mut settler = Settler::default();
        for t in load_seen(&dir, now) {
            settler.remember(&t);
        }
        Ladder {
            cfg,
            dir,
            sel: Selector::default(),
            settler,
            status,
            errors,
            rows_total: 0,
            page_limit: PAGE_LIMIT,
            prune_day: None,
            thr: Throttle::new(60.0),
        }
    }

    fn err(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn maybe_prune(&mut self, now: f64) {
        let today = utc(now).date_naive();
        if self.prune_day == Some(today) {
            return;
        }
        self.prune_day = Some(today);
        if self.cfg.self_prune_days == 0 {
            return;
        }
        let gone = self_prune(&self.dir, today, self.cfg.self_prune_days);
        if let Ok(mut st) = self.status.lock() {
            st.pruned_total += gone.len() as u64;
            st.pruned_at = Some(utc(now).format("%Y-%m-%dT%H:%M:%SZ").to_string());
            st.pruned_last = gone;
        }
    }

    async fn list<R: LadderRest>(&self, rest: &R, series: &str, now: f64) -> Result<Vec<Value>> {
        let (lo, hi) = ((now - BACK_S) as i64, (now + HORIZON_S).ceil() as i64);
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let (rows, next) = rest
                .window_page(series, lo, hi, self.page_limit, cursor.as_deref())
                .await?;
            let n = rows.len();
            all.extend(rows);
            match next {
                Some(c) if n >= self.page_limit && !c.is_empty() => cursor = Some(c),
                _ => break,
            }
        }
        Ok(all)
    }

    pub async fn discover<R: LadderRest>(&mut self, rest: &R, now: f64) -> Vec<Market> {
        let mut quotes = Vec::new();
        let series: Vec<String> = self.cfg.series.iter().map(|(s, _)| s.clone()).collect();
        let mut stat: Vec<(String, Result<usize, bool>)> = Vec::new();
        for s in &series {
            match self.list(rest, s, now).await {
                Ok(rows) if rows.is_empty() => {
                    self.err();
                    self.thr.log(&format!("ladder_empty_{s}"), Level::WARN, || {
                        format!("阶梯 {s}:列表为空,保持上一轮订阅")
                    });
                    stat.push((s.clone(), Err(true)));
                }
                Ok(rows) => {
                    let n = rows.len();
                    self.rows_total += n as u64;
                    quotes.extend(rows.iter().filter_map(|r| quote_from_rest(r, s)));
                    stat.push((s.clone(), Ok(n)));
                }
                Err(e) => {
                    self.err();
                    self.thr.log(&format!("ladder_rest_{s}"), Level::WARN, || {
                        let m: String = format!("{e:#}").chars().take(160).collect();
                        format!("阶梯 {s}:REST 列表失败,保持上一轮订阅:{m}")
                    });
                    stat.push((s.clone(), Err(false)));
                }
            }
        }
        let ms = self.sel.update(&quotes, &self.cfg, now);
        self.settler.track(&self.sel, &self.cfg);
        if let Ok(mut st) = self.status.lock() {
            st.rounds += 1;
            for (s, r) in stat {
                let e = st.series.entry(s).or_default();
                match r {
                    Ok(n) => {
                        e.n_rows = n;
                        e.last_ok_ts = Some(now);
                    }
                    Err(true) => e.empty_polls += 1,
                    Err(false) => e.fail_polls += 1,
                }
            }
            st.fill_selection(&self.sel);
            st.settle_pending = self.settler.jobs.len();
        }
        ms
    }

    pub async fn settle<R: LadderRest>(&mut self, rest: &R, now: f64) {
        for ev in self.settler.due(now) {
            let rows = match rest.event_markets(&ev).await {
                Ok(v) => Some(v),
                Err(e) => {
                    self.err();
                    self.thr.log("ladder_settle", Level::WARN, || {
                        let m: String = format!("{e:#}").chars().take(160).collect();
                        format!("阶梯结算 {ev} 查询失败:{m}")
                    });
                    None
                }
            };
            for rec in self.settler.apply(&ev, rows.as_deref(), now) {
                let ts = rec["close_ts"].as_f64().unwrap_or(now);
                if let Err(e) = append_line(&settled_path(&self.dir, ts), &py_json(&rec)) {
                    self.thr.log("ladder_settled_write", Level::ERROR, || {
                        format!("写 settled 失败: {e}")
                    });
                }
            }
        }
        if let Ok(mut st) = self.status.lock() {
            st.settle_pending = self.settler.jobs.len();
            st.settled_written = self.settler.written;
            st.settle_gave_up = self.settler.gave_up;
        }
    }

    pub fn sleep_s(&self, now: f64) -> f64 {
        let boundary = (now / 3600.0).floor() * 3600.0 + 3600.0 + 2.0;
        let mut t = (now + self.cfg.poll_s.clamp(1.0, 600.0)).min(boundary);
        if let Some(d) = self.settler.next_due() {
            t = t.min(d.max(now));
        }
        let s = t - now;
        if s.is_finite() {
            s.clamp(0.05, 600.0)
        } else {
            1.0
        }
    }
}

pub async fn ladder_loop(
    rest: Rest,
    cfg: LadderCfg,
    dir: PathBuf,
    tx: mpsc::Sender<RestUpdate>,
    errors: Arc<AtomicU64>,
    status: Arc<Mutex<LadderStatus>>,
) {
    let mut l = Ladder::new(cfg, dir, status, errors, crate::clock::wall_s());
    loop {
        let now = crate::clock::wall_s();
        l.maybe_prune(now);
        let rows = l.discover(&rest, now).await;
        let mut paths = BTreeMap::new();
        paths.insert("ladder".to_string(), l.rows_total);
        let u = RestUpdate {
            rows,
            now,
            exchange_active: None,
            paths,
        };
        if tx.send(u).await.is_err() {
            return;
        }
        l.settle(&rest, crate::clock::wall_s()).await;
        let now = crate::clock::wall_s();
        tokio::time::sleep(Duration::from_secs_f64(l.sleep_s(now))).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::HashMap;

    fn iso(t: f64) -> String {
        utc(t).format("%Y-%m-%dT%H:%M:%SZ").to_string()
    }

    fn rows(ev: &str, close: f64, open: f64, ks: &[(f64, f64, f64)]) -> Vec<Value> {
        ks.iter()
            .map(|(k, b, a)| {
                json!({"ticker": format!("{ev}-T{k:.2}"), "event_ticker": ev, "status": "active",
                       "strike_type": "greater", "floor_strike": k, "open_time": iso(open), "close_time": iso(close),
                       "yes_bid_dollars": format!("{b:.4}"), "yes_ask_dollars": format!("{a:.4}")})
            })
            .collect()
    }

    fn ladder(ev: &str, close: f64, mids: &[f64]) -> Vec<Value> {
        let ks: Vec<(f64, f64, f64)> = mids
            .iter()
            .enumerate()
            .map(|(i, m)| {
                let k = 100.0 * (i + 1) as f64 - 0.01;
                if *m >= 0.995 {
                    (k, 0.99, 1.0)
                } else if *m <= 0.005 {
                    (k, 0.0, 0.01)
                } else {
                    (k, m - 0.005, m + 0.005)
                }
            })
            .collect();
        rows(ev, close, close - 3600.0, &ks)
    }

    fn qs(v: &[Value], s: &str) -> Vec<Quote> {
        v.iter().filter_map(|r| quote_from_rest(r, s)).collect()
    }

    const NOW: f64 = 1795669200.0 - 1200.0;

    fn cfg() -> LadderCfg {
        LadderCfg::default()
    }

    #[test]
    fn price_fields_both_forms() {
        let r = json!({"yes_bid": null, "yes_bid_dollars": "0.6400", "yes_ask": 66});
        assert_eq!(price(&r, "yes_bid", "yes_bid_dollars"), Some(0.64));
        assert_eq!(price(&r, "yes_ask", "yes_ask_dollars"), Some(0.66));
        let r = json!({"yes_bid": 12, "yes_ask_dollars": 0.13});
        assert_eq!(price(&r, "yes_bid", "yes_bid_dollars"), Some(0.12));
        assert_eq!(price(&r, "yes_ask", "yes_ask_dollars"), Some(0.13));
        assert_eq!(price(&json!({}), "yes_bid", "yes_bid_dollars"), None);
        assert_eq!(
            price(
                &json!({"yes_bid_dollars": "abc"}),
                "yes_bid",
                "yes_bid_dollars"
            ),
            None
        );
        let real = json!({"close_time": "2026-11-26T05:00:00Z", "event_ticker": "KXBTCD-26NOV2600", "floor_strike": 68799.99,
            "open_time": "2026-11-26T04:00:00Z", "status": "active", "strike_type": "greater",
            "ticker": "KXBTCD-26NOV2600-T68799.99", "yes_ask_dollars": "0.0100", "yes_bid_dollars": "0.0000"});
        let q = quote_from_rest(&real, "KXBTCD").unwrap();
        assert_eq!((q.bid, q.ask, q.strike), (None, Some(0.01), 68799.99));
        assert_eq!(q.event, "KXBTCD-26NOV2600");
        assert_eq!(q.close_ts - q.open_ts, 3600.0);
        let mut no = real.clone();
        no["strike_type"] = json!("between");
        assert!(quote_from_rest(&no, "KXBTCD").is_none());
        no["strike_type"] = json!("greater");
        no["status"] = json!("finalized");
        assert!(quote_from_rest(&no, "KXBTCD").is_none());
        let mut leg = real.clone();
        leg.as_object_mut().unwrap().remove("yes_ask_dollars");
        leg.as_object_mut().unwrap().remove("yes_bid_dollars");
        leg["yes_ask"] = json!(100);
        leg["yes_bid"] = json!(99);
        let q = quote_from_rest(&leg, "KXBTCD").unwrap();
        assert_eq!((q.bid, q.ask), (Some(0.99), None));
    }

    #[test]
    fn pick_active_plus_pad_and_fallback() {
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let q = qs(&ladder("E", NOW + 1200.0, &mids), "KXBTCD");
        let (idx, c) = pick_event(&q, 0.02, 0.98, 3);
        assert_eq!(idx, (5..=14).collect::<Vec<_>>());
        assert!((c.unwrap() - (999.99 + 100.0 / 3.0)).abs() < 1e-6, "{c:?}");
        let mut m2 = vec![0.5, 0.2];
        m2.extend(vec![0.0; 18]);
        let (idx, _) = pick_event(&qs(&ladder("E", NOW + 1200.0, &m2), "S"), 0.02, 0.98, 3);
        assert_eq!(idx, (0..=4).collect::<Vec<_>>());
        let (idx, _) = pick_event(&q, 0.5, 0.5, 2);
        assert_eq!(idx, (7..=12).collect::<Vec<_>>());
        let empty: Vec<Quote> = qs(
            &rows("E", NOW + 1200.0, NOW, &[(1.0, 0.0, 1.0), (2.0, 0.0, 1.0)]),
            "S",
        );
        assert_eq!(empty.iter().filter(|x| x.mid().is_some()).count(), 0);
        assert!(pick_event(&empty, 0.02, 0.98, 3).0.is_empty());
    }

    #[test]
    fn sticky_per_event_cap_total_cap() {
        let c = cfg();
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let r1 = ladder("KXBTCD-E1", NOW + 1200.0, &mids);
        let mut s = Selector::default();
        let ms = s.update(&qs(&r1, "KXBTCD"), &c, NOW);
        assert_eq!(ms.len(), 10);
        assert!(ms
            .iter()
            .all(|m| m.coin == "BTC" && m.close_ts == NOW + 1200.0));
        let mut m2 = vec![1.0; 12];
        m2.extend([0.9, 0.6, 0.3, 0.05]);
        m2.extend(vec![0.0; 4]);
        let ms = s.update(
            &qs(&ladder("KXBTCD-E1", NOW + 1200.0, &m2), "KXBTCD"),
            &c,
            NOW + 30.0,
        );
        assert_eq!(ms.len(), 14); // 5..=18
        assert_eq!(s.update(&[], &c, NOW + 60.0).len(), 14);
        let c12 = LadderCfg {
            max_per_event: 12,
            ..cfg()
        };
        let all: Vec<f64> = (0..20).map(|i| 0.97 - i as f64 * 0.05).collect();
        let q = qs(&ladder("KXBTCD-E2", NOW + 1200.0, &all), "KXBTCD");
        let mut s2 = Selector::default();
        let ms = s2.update(&q, &c12, NOW);
        assert_eq!(ms.len(), 12);
        let center = s2.events["KXBTCD-E2"].center.unwrap();
        let maxd = ms
            .iter()
            .map(|m| (m.strike.unwrap() - center).abs())
            .fold(0.0, f64::max);
        let left: Vec<f64> = q
            .iter()
            .filter(|x| !ms.iter().any(|m| m.ticker == x.ticker))
            .map(|x| (x.strike - center).abs())
            .collect();
        assert!(left.iter().all(|d| *d >= maxd - 1e-9), "{maxd} {left:?}");
        assert_eq!(s2.update(&q, &c12, NOW + 30.0).len(), 12);
        let ct = LadderCfg {
            max_total: 15,
            ..cfg()
        };
        let mut both = qs(&ladder("KXETHD-E9", NOW + 1300.0, &mids), "KXETHD");
        both.extend(qs(&ladder("KXBTCD-E1", NOW + 1200.0, &mids), "KXBTCD"));
        let mut s3 = Selector::default();
        let ms = s3.update(&both, &ct, NOW);
        assert_eq!(ms.len(), 15);
        assert_eq!(ms.iter().filter(|m| m.coin == "BTC").count(), 10);
        assert_eq!(ms.iter().filter(|m| m.coin == "ETH").count(), 5);
        assert_eq!(s3.update(&[], &ct, NOW + 1200.0 + 29.0).len(), 15);
        let left = s3.update(&[], &ct, NOW + 1200.0 + 31.0);
        assert!(left.iter().all(|m| m.coin == "ETH"));
    }

    #[test]
    fn daily_event_only_in_last_65_minutes() {
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let daily = |close: f64| -> Vec<Quote> {
            let ks: Vec<(f64, f64, f64)> = mids
                .iter()
                .enumerate()
                .map(|(i, m)| {
                    (
                        100.0 * (i + 1) as f64,
                        (m - 0.005f64).max(0.0),
                        (m + 0.005f64).min(1.0),
                    )
                })
                .collect();
            qs(
                &rows("KXBTCD-26NOV2617", close, close - 7.0 * 86400.0, &ks),
                "KXBTCD",
            )
        };
        let mut s = Selector::default();
        assert!(s.update(&daily(NOW + 66.0 * 60.0), &cfg(), NOW).is_empty());
        let ms = s.update(&daily(NOW + 64.0 * 60.0), &cfg(), NOW);
        assert_eq!(ms.len(), 10);
        assert!(ms[0].open_ts < NOW - 86400.0);
    }

    type Page = Result<(Vec<Value>, Option<String>), String>;
    type Queue<T> = RefCell<HashMap<String, Vec<T>>>;

    #[derive(Default)]
    struct Fake {
        pages: Queue<Page>,
        events: Queue<Result<Vec<Value>, String>>,
        calls: RefCell<Vec<String>>,
    }

    impl LadderRest for Fake {
        async fn window_page(
            &self,
            s: &str,
            _lo: i64,
            _hi: i64,
            _limit: usize,
            cursor: Option<&str>,
        ) -> Result<(Vec<Value>, Option<String>)> {
            self.calls
                .borrow_mut()
                .push(format!("list {s} {}", cursor.unwrap_or("-")));
            let mut p = self.pages.borrow_mut();
            let q = p.entry(s.to_string()).or_default();
            if q.is_empty() {
                return Ok((Vec::new(), None));
            }
            q.remove(0).map_err(|e| anyhow!(e))
        }
        async fn event_markets(&self, ev: &str) -> Result<Vec<Value>> {
            self.calls.borrow_mut().push(format!("event {ev}"));
            let mut p = self.events.borrow_mut();
            let q = p.entry(ev.to_string()).or_default();
            if q.is_empty() {
                return Ok(Vec::new());
            }
            q.remove(0).map_err(|e| anyhow!(e))
        }
    }

    fn rt<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    struct Tmp(PathBuf);
    impl Tmp {
        fn new(tag: &str) -> Self {
            let p = std::env::temp_dir().join(format!(
                "ladder-{tag}-{}-{}",
                std::process::id(),
                crate::clock::wall_ns()
            ));
            std::fs::create_dir_all(&p).unwrap();
            Tmp(p)
        }
    }
    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn mk_ladder(d: &Path) -> Ladder {
        let c = cfg();
        Ladder::new(
            c.clone(),
            d.to_path_buf(),
            Arc::new(Mutex::new(LadderStatus::new(&c))),
            Arc::new(AtomicU64::new(0)),
            NOW,
        )
    }

    #[test]
    fn discover_pages_errors_keep_previous() {
        let d = Tmp::new("disc");
        let mut l = mk_ladder(&d.0);
        l.page_limit = 10;
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let r = ladder("KXBTCD-E1", NOW + 1200.0, &mids);
        let f = Fake::default();
        f.pages.borrow_mut().insert(
            "KXBTCD".into(),
            vec![
                Ok((r[..10].to_vec(), Some("c1".into()))),
                Ok((r[10..].to_vec(), Some(String::new()))),
            ],
        );
        f.pages
            .borrow_mut()
            .insert("KXETHD".into(), vec![Err("GET /markets HTTP 500".into())]);
        let ms = rt(l.discover(&f, NOW));
        assert_eq!(ms.len(), 10);
        assert_eq!(
            *f.calls.borrow(),
            vec!["list KXBTCD -", "list KXBTCD c1", "list KXETHD -"]
        );
        assert_eq!(l.errors.load(Ordering::Relaxed), 1);
        f.pages.borrow_mut().insert(
            "KXETHD".into(),
            vec![Ok((vec![json!({"ticker": 1})], None))],
        );
        let ms = rt(l.discover(&f, NOW + 30.0));
        assert_eq!(ms.len(), 10);
        assert_eq!(l.errors.load(Ordering::Relaxed), 2);
        let st = l.status.lock().unwrap().to_value(NOW + 40.0);
        assert_eq!(st["series"]["KXBTCD"]["n_selected"], 10);
        assert_eq!(st["series"]["KXBTCD"]["event"], "KXBTCD-E1");
        assert_eq!(st["series"]["KXBTCD"]["empty_polls"], 1);
        assert_eq!(st["series"]["KXBTCD"]["poll_age_s"], 40.0);
        assert_eq!(st["series"]["KXETHD"]["fail_polls"], 1);
        assert_eq!(st["series"]["KXETHD"]["n_rows"], 1);
        assert_eq!(st["settle_pending"], 1);
        let boundary = (NOW / 3600.0).floor() * 3600.0 + 3600.0 + 2.0;
        assert!((l.sleep_s(boundary - 10.0) - 10.0).abs() < 1e-9);
        assert!((l.sleep_s(NOW) - 30.0).abs() < 1e-9);
    }

    #[test]
    fn settle_after_close_only_subscribed_and_stop_when_done() {
        let d = Tmp::new("settle");
        let mut l = mk_ladder(&d.0);
        let close = NOW + 1200.0;
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let r = ladder("KXBTCD-E1", close, &mids);
        let f = Fake::default();
        f.pages
            .borrow_mut()
            .insert("KXBTCD".into(), vec![Ok((r.clone(), None))]);
        let picked: BTreeSet<String> = rt(l.discover(&f, NOW))
            .into_iter()
            .map(|m| m.ticker)
            .collect();
        assert_eq!(picked.len(), 10);
        assert!(l.settler.due(close + 179.0).is_empty());
        assert_eq!(l.settler.next_due(), Some(close + 180.0));
        let fin = |rows: &[Value], upto: usize| -> Vec<Value> {
            rows.iter()
                .enumerate()
                .map(|(i, x)| {
                    let mut x = x.clone();
                    x["status"] = json!("finalized");
                    if i < upto {
                        x["result"] = json!(if i < 10 { "yes" } else { "no" });
                        x["expiration_value"] = json!("1000.12");
                        x["settlement_ts"] = json!("2026-11-26T05:02:09.15Z");
                    } else {
                        x["result"] = json!("");
                    }
                    x
                })
                .collect()
        };
        f.events.borrow_mut().insert(
            "KXBTCD-E1".into(),
            vec![Ok(fin(&r, 10)), Err("HTTP 502".into()), Ok(fin(&r, 20))],
        );
        rt(l.settle(&f, close + 181.0));
        let p = settled_path(&d.0, close);
        let lines: Vec<Value> = std::fs::read_to_string(&p)
            .unwrap()
            .lines()
            .map(|x| serde_json::from_str(x).unwrap())
            .collect();
        assert_eq!(lines.len(), 5);
        assert!(lines
            .iter()
            .all(|x| picked.contains(x["ticker"].as_str().unwrap())));
        let first = std::fs::read_to_string(&p)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .to_string();
        assert!(first.starts_with("{\"ticker\": \"KXBTCD-E1-T"), "{first}");
        assert!(first.contains("\"coin\": \"BTC\", \"result\": \"yes\", \"expiration_value\": \"1000.12\", \"strike\": "));
        assert_eq!(lines[0]["close_ts"], close);
        rt(l.settle(&f, close + 601.0));
        assert_eq!(l.settler.jobs["KXBTCD-E1"].tries, 2);
        rt(l.settle(&f, close + 1801.0));
        assert!(l.settler.jobs.is_empty());
        let n = std::fs::read_to_string(&p).unwrap().lines().count();
        assert_eq!(n, 10);
        let calls = f
            .calls
            .borrow()
            .iter()
            .filter(|c| c.starts_with("event"))
            .count();
        assert_eq!(calls, 3);
        rt(l.settle(&f, close + 4000.0));
        assert_eq!(
            f.calls
                .borrow()
                .iter()
                .filter(|c| c.starts_with("event"))
                .count(),
            3
        );
        let l2 = mk_ladder(&d.0);
        assert!(picked.iter().all(|t| l2.settler.seen.contains(t)));
        assert_eq!(l.errors.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn settle_all_done_first_try_stops() {
        let mut s = Settler::default();
        let mut sel = Selector::default();
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let r = ladder("KXETHD-E1", NOW + 100.0, &mids);
        sel.update(&qs(&r, "KXETHD"), &cfg(), NOW);
        s.track(&sel, &cfg());
        let done: Vec<Value> = r
            .iter()
            .map(|x| {
                let mut x = x.clone();
                x["result"] = json!("no");
                x
            })
            .collect();
        let out = s.apply("KXETHD-E1", Some(&done), NOW + 300.0);
        assert_eq!(out.len(), 10);
        assert!(out.iter().all(|x| x["coin"] == "ETH"));
        assert!(s.jobs.is_empty());
        assert!(s.due(NOW + 2000.0).is_empty());
    }

    #[test]
    fn prune_only_matching_and_expired() {
        let d = Tmp::new("prune");
        let p = &d.0;
        let today = NaiveDate::from_ymd_opt(2026, 11, 26).unwrap();
        for day in ["2026-11-20", "2026-11-22", "2026-11-23", "2026-11-26"] {
            std::fs::create_dir_all(p.join(day)).unwrap();
            std::fs::write(p.join(day).join("05.jsonl.gz"), b"x").unwrap();
            for f in [
                format!("snap_{day}.jsonl.gz"),
                format!("settled_{day}.jsonl"),
                format!("health_{day}.jsonl"),
            ] {
                std::fs::write(p.join(f), b"x").unwrap();
            }
        }
        for f in [
            "health.json",
            "snap_2026-11-20.jsonl",
            "snap_2026-11-20.jsonl.gz.bak",
            "2026-11-2",
            "notes_2026-11-20.txt",
            "settled_2026-13-01.jsonl",
        ] {
            std::fs::write(p.join(f), b"x").unwrap();
        }
        std::fs::write(p.join("2026-11-19"), b"file named like a day").unwrap();
        std::fs::create_dir_all(p.join("health_2026-11-19.jsonl")).unwrap();
        let outside = Tmp::new("prune-outside");
        std::fs::create_dir_all(outside.0.join("keep")).unwrap();
        std::fs::write(outside.0.join("keep").join("a"), b"x").unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.0.join("keep"), p.join("2026-11-01")).unwrap();
            std::os::unix::fs::symlink(
                outside.0.join("keep").join("a"),
                p.join("snap_2026-11-01.jsonl.gz"),
            )
            .unwrap();
        }
        let listing = |p: &Path| -> Vec<String> {
            let mut v: Vec<String> = std::fs::read_dir(p)
                .unwrap()
                .flatten()
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect();
            v.sort();
            v
        };
        let before = listing(p);
        let series = vec![("KXBTCD".to_string(), "BTC".to_string())];
        let e = prepare_dir(p, &series, NOW).unwrap_err().to_string();
        assert!(e.contains(MARKER), "{e}");
        assert!(self_prune(p, today, 3).is_empty());
        assert_eq!(listing(p), before);
        std::fs::write(p.join(MARKER), b"{}").unwrap();
        prepare_dir(p, &series, NOW).unwrap();
        assert!(self_prune(p, today, 0).is_empty());
        assert!(p.join("2026-11-20").exists());
        let gone = self_prune(p, today, 3);
        assert_eq!(
            gone,
            vec![
                "2026-11-20",
                "2026-11-22",
                "health_2026-11-20.jsonl",
                "health_2026-11-22.jsonl",
                "settled_2026-11-20.jsonl",
                "settled_2026-11-22.jsonl",
                "snap_2026-11-20.jsonl.gz",
                "snap_2026-11-22.jsonl.gz",
            ]
        );
        for keep in [
            "2026-11-23",
            "2026-11-26",
            "snap_2026-11-23.jsonl.gz",
            "health_2026-11-26.jsonl",
            "health.json",
            "snap_2026-11-20.jsonl",
            "snap_2026-11-20.jsonl.gz.bak",
            "2026-11-2",
            "notes_2026-11-20.txt",
            "settled_2026-13-01.jsonl",
            "2026-11-19",
            "health_2026-11-19.jsonl",
        ] {
            assert!(p.join(keep).exists(), "{keep}");
        }
        #[cfg(unix)]
        {
            assert!(std::fs::symlink_metadata(p.join("2026-11-01")).is_ok());
            assert!(std::fs::symlink_metadata(p.join("snap_2026-11-01.jsonl.gz")).is_ok());
            assert!(outside.0.join("keep").join("a").exists());
        }
        let mut l = mk_ladder(p);
        l.cfg.self_prune_days = 1;
        let t = utc(NOW).date_naive();
        assert_eq!(t, today);
        l.maybe_prune(NOW);
        assert!(!p.join("2026-11-23").exists());
        assert!(p.join("2026-11-26").exists());
        let st = l.status.lock().unwrap().to_value(NOW);
        assert!(st["pruned_total"].as_u64().unwrap() >= 4);
        std::fs::create_dir_all(p.join("2026-11-24")).unwrap();
        l.maybe_prune(NOW + 60.0);
        assert!(p.join("2026-11-24").exists(), "同一天不重复清理");
        l.maybe_prune(NOW + 86400.0);
        assert!(!p.join("2026-11-24").exists());
    }

    #[test]
    fn marker_on_empty_dir_and_main_dir_rejected() {
        let d = Tmp::new("marker");
        let dir = d.0.join("kalshi-hourly");
        let series = vec![("KXBTCD".to_string(), "BTC".to_string())];
        prepare_dir(&dir, &series, NOW).unwrap();
        let rd = |p: &Path| -> Value {
            serde_json::from_str(&std::fs::read_to_string(p.join(MARKER)).unwrap()).unwrap()
        };
        assert_eq!(rd(&dir)["series"], json!(["KXBTCD:BTC"]));
        assert_eq!(rd(&dir)["created_utc"], "2026-11-26T04:40:00Z");
        std::fs::write(dir.join("health.json"), b"{}").unwrap();
        prepare_dir(&dir, &series, NOW + 99.0).unwrap();
        assert_eq!(rd(&dir)["created_utc"], "2026-11-26T04:40:00Z");
        let d2 = d.0.join("other");
        std::fs::create_dir_all(&d2).unwrap();
        std::fs::write(d2.join("health.json"), b"{}").unwrap();
        assert!(prepare_dir(&d2, &series, NOW).is_err());
        assert!(!d2.join(MARKER).exists());
        for bad in [
            "/opt/polyquant/data/kalshi",
            "/opt/polyquant/data/kalshi/",
            "/opt/polyquant/data/./kalshi",
            "/opt/polyquant/data/x/../kalshi",
            "/opt/polyquant/data",
            "/opt/polyquant/data/kalshi/sub",
            "data/kalshi",
            "./data/kalshi",
        ] {
            assert!(check_ladder_dir(Path::new(bad)).is_err(), "{bad}");
        }
        assert!(check_ladder_dir(Path::new("/opt/polyquant/data/kalshi-hourly")).is_ok());
        assert!(check_ladder_dir(Path::new("/opt/polyquant/data/kalshi_hourly")).is_ok());
    }

    #[test]
    fn closed_events_do_not_count_toward_total_and_paging_stops_short() {
        let mut mids = vec![1.0; 8];
        mids.extend([0.9, 0.6, 0.3, 0.05]);
        mids.extend(vec![0.0; 8]);
        let c = LadderCfg {
            max_total: 10,
            ..cfg()
        };
        let mut s = Selector::default();
        let close = NOW + 100.0;
        let a = qs(&ladder("KXBTCD-A", close, &mids), "KXBTCD");
        assert_eq!(s.update(&a, &c, NOW).len(), 10);
        let b = qs(&ladder("KXBTCD-B", close + 3600.0, &mids), "KXBTCD");
        let ms = s.update(&b, &c, close + 10.0);
        assert_eq!(ms.len(), 20);
        let nb = ms
            .iter()
            .filter(|m| m.ticker.starts_with("KXBTCD-B"))
            .count();
        assert_eq!(nb, 10);
        let d = Tmp::new("page");
        let mut l = mk_ladder(&d.0);
        l.page_limit = 30;
        let f = Fake::default();
        f.pages.borrow_mut().insert(
            "KXBTCD".into(),
            vec![Ok((ladder("KXBTCD-A", close, &mids), Some("more".into())))],
        );
        rt(l.discover(&f, NOW));
        let n = f
            .calls
            .borrow()
            .iter()
            .filter(|x| x.contains("KXBTCD"))
            .count();
        assert_eq!(n, 1);
    }

    #[test]
    fn seen_is_capped() {
        let mut s = Settler::default();
        for i in 0..(SEEN_CAP + 50) {
            s.remember(&format!("T{i}"));
        }
        s.remember("T2049");
        assert_eq!(s.seen.len(), SEEN_CAP);
        assert_eq!(s.seen_order.len(), SEEN_CAP);
        assert!(!s.seen.contains("T0") && s.seen.contains("T2049") && s.seen.contains("T50"));
    }

    fn cli<'a>(ls: Option<&'a str>, dir: Option<&'a Path>) -> CliIn<'a> {
        CliIn {
            ladder_series: ls,
            coins_explicit: false,
            data_dir: dir,
            self_prune_days: None,
            max_markets: None,
            poll_s: 30.0,
            lo: 0.02,
            hi: 0.98,
            pad: 3,
            max_per_event: 40,
        }
    }

    #[test]
    fn cli_rules() {
        let hd = Some(Path::new("/opt/polyquant/data/kalshi-hourly"));
        let ck = |i: CliIn| check_cli(&i);
        let n = cli(None, None);
        assert_eq!(ck(n.clone()).unwrap(), None);
        let i = CliIn {
            coins_explicit: true,
            ..n.clone()
        };
        assert_eq!(ck(i).unwrap(), None);
        let i = CliIn {
            self_prune_days: Some(3),
            ..n.clone()
        };
        assert!(ck(i).unwrap_err().to_string().contains("--self-prune-days"));
        let i = CliIn {
            self_prune_days: Some(0),
            ..n.clone()
        };
        assert!(ck(i).is_err());
        let i = CliIn {
            max_markets: Some(64),
            ..n.clone()
        };
        assert!(ck(i).is_err());
        let l = Some("KXBTCD:BTC");
        let i = CliIn {
            coins_explicit: true,
            ..cli(l, hd)
        };
        assert!(ck(i).unwrap_err().to_string().contains("--coins"));
        assert!(ck(cli(l, None))
            .unwrap_err()
            .to_string()
            .contains("--data-dir"));
        assert!(ck(cli(l, Some(Path::new("/opt/polyquant/data/kalshi")))).is_err());
        let i = CliIn {
            self_prune_days: Some(3),
            max_markets: Some(96),
            ..cli(Some("KXBTCD:BTC, kxethd:eth"), hd)
        };
        assert_eq!(
            ck(i).unwrap(),
            Some(vec![
                ("KXBTCD".into(), "BTC".into()),
                ("KXETHD".into(), "ETH".into())
            ])
        );
        for bad in [
            "",
            "KXBTCD",
            "KXBTCD:FOO",
            "KXBTCD:BTC,KXBTCD:ETH",
            "KX-BTCD:BTC",
        ] {
            assert!(ck(cli(Some(bad), hd)).is_err(), "{bad}");
        }
        let b = cli(l, hd);
        let good = [
            CliIn {
                self_prune_days: Some(0),
                ..b.clone()
            },
            CliIn {
                self_prune_days: Some(365),
                ..b.clone()
            },
            CliIn {
                max_markets: Some(1),
                ..b.clone()
            },
            CliIn {
                max_markets: Some(400),
                ..b.clone()
            },
            CliIn {
                pad: 50,
                ..b.clone()
            },
            CliIn {
                max_per_event: 200,
                ..b.clone()
            },
            CliIn {
                poll_s: 10.0,
                ..b.clone()
            },
            CliIn {
                poll_s: 600.0,
                ..b.clone()
            },
        ];
        for g in good {
            assert!(ck(g.clone()).is_ok(), "{g:?}");
        }
        let bad = [
            CliIn {
                self_prune_days: Some(366),
                ..b.clone()
            },
            CliIn {
                max_markets: Some(0),
                ..b.clone()
            },
            CliIn {
                max_markets: Some(401),
                ..b.clone()
            },
            CliIn {
                pad: 51,
                ..b.clone()
            },
            CliIn {
                max_per_event: 0,
                ..b.clone()
            },
            CliIn {
                max_per_event: 201,
                ..b.clone()
            },
            CliIn {
                poll_s: 9.9,
                ..b.clone()
            },
            CliIn {
                poll_s: 601.0,
                ..b.clone()
            },
            CliIn {
                poll_s: f64::NAN,
                ..b.clone()
            },
            CliIn {
                lo: 0.0,
                ..b.clone()
            },
            CliIn {
                hi: 1.0,
                ..b.clone()
            },
            CliIn {
                lo: 0.6,
                hi: 0.5,
                ..b.clone()
            },
            CliIn {
                lo: f64::NAN,
                ..b.clone()
            },
        ];
        for x in bad {
            assert!(ck(x.clone()).is_err(), "{x:?}");
        }
    }

    #[test]
    fn pad_and_date_math_do_not_panic() {
        let mut mids = vec![0.5; 3];
        mids.extend(vec![0.0; 2]);
        let q = qs(&ladder("E", NOW + 100.0, &mids), "S");
        let (idx, _) = pick_event(&q, 0.02, 0.98, usize::MAX);
        assert_eq!(idx, (0..5).collect::<Vec<_>>());
        let d = Tmp::new("datemath");
        std::fs::write(d.0.join(MARKER), b"{}").unwrap();
        assert!(self_prune(&d.0, NaiveDate::MIN, 365).is_empty());
        assert!(self_prune(&d.0, NaiveDate::MIN, u32::MAX).is_empty());
        let l = mk_ladder(&d.0);
        for now in [f64::NAN, f64::INFINITY, -1e300, 1e300] {
            let s = l.sleep_s(now);
            assert!(s.is_finite() && (0.05..=600.0).contains(&s), "{now} {s}");
        }
    }
}

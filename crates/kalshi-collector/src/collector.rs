use crate::clock::mono_s;
use crate::sysinfo;
use crate::throttle::Throttle;
use crate::writer::{GzWriter, WriterThread};
use kalshi_core::book::{value_clock, Book, DeltaMsg, TopClock};
pub use kalshi_core::index::IndexState;
use kalshi_core::index::IndexTracker;
use kalshi_core::market::{Market, SubscriptionSet};
use kalshi_core::parse::{parse_index, parse_trade, server_ts_ms, utc};
use kalshi_core::pyfmt::{py_round, py_round_n};
use kalshi_core::snapshot::SnapRow;
use kalshi_core::ws::{self as kws, FrameHead};
use kalshi_core::{index_of_coin, INDEX_CHANNELS, MARKET_CHANNELS};
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};
use tracing::Level;

pub const JSON_LIB: &str = "serde_json";

#[derive(Debug, Clone)]
pub struct Opts {
    pub data_dir: PathBuf,
    pub series: Vec<String>,
    pub rest_interval_s: f64,
    pub stale_s: f64,
    pub raw_trem_max_s: f64,
    pub orderbook_trem_max_s: Option<f64>,
    pub orderbook_linger_s: f64,
    pub raw_day_budget_mb: f64,
    pub raw_budget_major_mb: Option<f64>,
    pub raw_budget_alt_mb: Option<f64>,
    pub health_interval_s: f64,
    pub flush_s: f64,
    pub resync_min_gap_s: f64,
    pub cmd_min_gap_s: f64,
    pub linger_s: f64,
    pub max_markets: usize,
    pub index_channels: Vec<String>,
    pub index_ids: Vec<String>,
    pub gzip_level: u32,
    pub ladder: Option<crate::ladder::LadderCfg>,
}

impl Default for Opts {
    fn default() -> Self {
        Opts {
            data_dir: PathBuf::from("data/kalshi"),
            series: kalshi_core::DEFAULT_SERIES
                .iter()
                .map(|s| s.to_string())
                .collect(),
            rest_interval_s: 60.0,
            stale_s: 30.0,
            raw_trem_max_s: 0.0,
            orderbook_trem_max_s: None,
            orderbook_linger_s: 5.0,
            raw_day_budget_mb: 280.0,
            raw_budget_major_mb: None,
            raw_budget_alt_mb: None,
            health_interval_s: 60.0,
            flush_s: 5.0,
            resync_min_gap_s: 5.0,
            cmd_min_gap_s: 0.1,
            linger_s: 30.0,
            max_markets: 8,
            index_channels: INDEX_CHANNELS.iter().map(|s| s.to_string()).collect(),
            index_ids: vec!["BRTI".into(), "ETHUSD_RTI".into()],
            gzip_level: 6,
            ladder: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    Index(String),
    Market(String),
    Unsub(String),
    Update(String),
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (k, c) = match self {
            Kind::Index(c) => ("index", c),
            Kind::Market(c) => ("market", c),
            Kind::Unsub(c) => ("unsub", c),
            Kind::Update(c) => ("update", c),
        };
        write!(f, "('{k}', '{c}')")
    }
}

#[derive(Debug, Clone)]
pub struct LastTrade {
    pub px: Option<f64>,
    pub qty: Option<f64>,
    pub side: Option<String>,
    pub recv_ns: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RawGroupHealth {
    pub est_mb: f64,
    pub budget_mb: f64,
    pub suppressed: bool,
    pub dropped: u64,
}

pub fn raw_group(ticker: &str) -> &'static str {
    let series = ticker.split('-').next().unwrap_or("");
    match kalshi_core::coin_of_series(series) {
        "BTC" => "BTC",
        "ETH" => "ETH",
        _ => "ALT",
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Health {
    pub ts: f64,
    pub utc: String,
    pub pid: u32,
    pub env: String,
    pub connected: bool,
    pub conn_uptime_s: Option<i64>,
    pub subscribed: Vec<String>,
    pub n_subscribed: usize,
    pub books_valid: usize,
    pub orderbook_subscribed: Vec<String>,
    pub ob_subscribes: u64,
    pub json_lib: &'static str,
    pub index_ids: Vec<String>,
    pub msgs: BTreeMap<String, u64>,
    pub msg_rate: f64,
    pub lat_ms_p50: Option<f64>,
    pub lat_ms_p90: Option<f64>,
    pub lat_ms_n: usize,
    pub lat_src_ms_p50: Option<f64>,
    pub lat_src_ms_p90: Option<f64>,
    pub lat_src_ms_n: usize,
    pub lat_s_prec_p50: Option<f64>,
    pub lat_s_prec_n: usize,
    pub last_msg_age_s: Option<f64>,
    pub reconnects: u64,
    pub seq_gaps: u64,
    pub resyncs: u64,
    pub rest_errors: u64,
    pub clock_gap_n: u64,
    pub clock_gap_sum: u64,
    pub clock_gap_max: u64,
    pub clock_gap_unknown: u64,
    pub clock_regress: u64,
    pub clock_missing: u64,
    pub clock_gap_pending: usize,
    pub raw_dropped_trem: u64,
    pub raw_dropped_budget: u64,
    pub raw_suppressed: bool,
    pub disk_day_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_groups: Option<BTreeMap<String, RawGroupHealth>>,
    pub disk_free_bytes: Option<u64>,
    pub cpu_pct: Option<f64>,
    pub rss_mb: f64,
    pub errors: Vec<String>,
    pub exchange_active: Option<bool>,
    pub discovery_stalled: bool,
    pub discovery_empty_s: Option<f64>,
    pub discovery_events: u64,
    pub discovery_paths: BTreeMap<String, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ladder: Option<Value>,
}

pub const DISCOVERY_STALL_S: f64 = 120.0;
pub const GAP_PENDING_MAX_AGE_S: f64 = 60.0;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct GapRound {
    pub reason: String,
    pub n: u64,
    pub sum: u64,
    pub max: u64,
    pub unknown: u64,
    pub regress: u64,
    pub expired: u64,
}

impl GapRound {
    fn new(reason: &str) -> Self {
        GapRound {
            reason: reason.chars().take(40).collect(),
            ..Default::default()
        }
    }

    pub fn line(&self) -> String {
        format!(
            "clock 断号量化[{}]:市场 {} skip 和 {} 最大 {} 未知 {} 回退 {} 过期 {}",
            self.reason, self.n, self.sum, self.max, self.unknown, self.regress, self.expired
        )
    }
}
pub const DISCOVERY_EVENT_GAP_S: f64 = 300.0;

pub fn pctl(xs: &VecDeque<f64>, q: f64) -> Option<f64> {
    if xs.is_empty() {
        return None;
    }
    let mut s: Vec<f64> = xs.iter().copied().collect();
    s.sort_by(f64::total_cmp);
    let i = ((q * (s.len() - 1) as f64) + 0.5) as usize;
    Some(s[i.min(s.len() - 1)])
}

const LAT_CAP: usize = 20000;
const SENT_CAP: usize = LAT_CAP;

fn push_cap<T>(d: &mut VecDeque<T>, v: T, cap: usize) {
    if d.len() >= cap {
        d.pop_front();
    }
    d.push_back(v);
}

pub struct Collector {
    pub o: Opts,
    pub env: String,
    pub subs: SubscriptionSet,
    pub books: HashMap<String, Book>,
    dir: PathBuf,
    writer: WriterThread,
    pub raw: GzWriter,
    pub snap: GzWriter,
    pub n_delta: u64,
    pub ob_subscribes: u64,
    pub cmd_id: i64,
    pub pending: HashMap<i64, Kind>,
    pub sid_channel: HashMap<i64, String>,
    pub channel_sid: HashMap<String, i64>,
    pub ob_seq: HashMap<Option<i64>, Option<i64>>,
    pub chan_tickers: HashMap<String, BTreeSet<String>>,
    pub sub_retry_at: HashMap<String, f64>,
    pub last_resync: f64,
    pub resync_pending: bool,
    pub outbox: VecDeque<String>,
    pub index: IndexTracker,
    pub last_trade: HashMap<String, LastTrade>,
    pub connected: bool,
    pub conn_started: Option<f64>,
    pub reconnects: u64,
    pub seq_gaps: u64,
    pub resyncs: u64,
    pub gap_pending: HashMap<String, (Option<i64>, f64)>,
    pub clock_gap_n: u64,
    pub clock_gap_sum: u64,
    pub clock_gap_max: u64,
    pub clock_gap_unknown: u64,
    pub clock_regress: u64,
    pub clock_missing: u64,
    pub gap_round: Option<GapRound>,
    pub last_gap_round: Option<GapRound>,
    pub rest_errors: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub ws_errors: VecDeque<String>,
    pub msg_counts: BTreeMap<String, u64>,
    n_delta_window: u64,
    pub lat_ms: VecDeque<f64>,
    pub lat_src_ms: VecDeque<f64>,
    pub lat_ms_s: VecDeque<f64>,
    pub raw_dropped_trem: u64,
    pub raw_dropped_budget: u64,
    pub raw_suppressed: bool,
    pub raw_group_bytes: BTreeMap<String, u64>,
    pub raw_group_dropped: BTreeMap<String, u64>,
    pub raw_group_suppressed: std::collections::BTreeSet<String>,
    raw_group_day: String,
    pub last_msg_mono: Option<f64>,
    cpu_prev: Option<(f64, f64)>,
    pub thr: Throttle,
    pub alarm: Option<crate::alarm::Alarm>,
    pub exchange_active: Option<bool>,
    pub discovery_paths: BTreeMap<String, u64>,
    pub discovery_empty_since: Option<f64>,
    pub discovery_stalled: bool,
    pub discovery_event_at: f64,
    pub discovery_events: u64,
    pub ladder_groups: BTreeMap<String, String>,
    pub ladder_status: Option<std::sync::Arc<std::sync::Mutex<crate::ladder::LadderStatus>>>,
}

impl Collector {
    pub fn new(mut o: Opts, env: &str) -> Self {
        if o.orderbook_trem_max_s.is_none() {
            o.orderbook_trem_max_s = Some(o.raw_trem_max_s);
        }
        let dir = o.data_dir.clone();
        let writer = WriterThread::spawn(o.flush_s, o.gzip_level);
        let (d1, d2) = (dir.clone(), dir.clone());
        let raw = writer.writer(
            0,
            3600.0,
            Box::new(move |t| {
                let u = utc(t);
                d1.join(u.format("%Y-%m-%d").to_string())
                    .join(u.format("%H.jsonl.gz").to_string())
            }),
        );
        let snap = writer.writer(
            1,
            86400.0,
            Box::new(move |t| d2.join(utc(t).format("snap_%Y-%m-%d.jsonl.gz").to_string())),
        );
        let ladder_groups: BTreeMap<String, String> = o
            .ladder
            .as_ref()
            .map(|l| l.series.iter().cloned().collect())
            .unwrap_or_default();
        let ladder_status = o.ladder.as_ref().map(|l| {
            std::sync::Arc::new(std::sync::Mutex::new(crate::ladder::LadderStatus::new(l)))
        });
        Collector {
            ladder_groups,
            ladder_status,
            subs: SubscriptionSet::new(o.linger_s, o.max_markets),
            o,
            env: env.to_string(),
            books: HashMap::new(),
            dir,
            writer,
            raw,
            snap,
            n_delta: 0,
            ob_subscribes: 0,
            cmd_id: 0,
            pending: HashMap::new(),
            sid_channel: HashMap::new(),
            channel_sid: HashMap::new(),
            ob_seq: HashMap::new(),
            chan_tickers: HashMap::new(),
            sub_retry_at: HashMap::new(),
            last_resync: -1e9,
            resync_pending: false,
            outbox: VecDeque::new(),
            index: IndexTracker::default(),
            last_trade: HashMap::new(),
            connected: false,
            conn_started: None,
            reconnects: 0,
            seq_gaps: 0,
            resyncs: 0,
            gap_pending: HashMap::new(),
            clock_gap_n: 0,
            clock_gap_sum: 0,
            clock_gap_max: 0,
            clock_gap_unknown: 0,
            clock_regress: 0,
            clock_missing: 0,
            gap_round: None,
            last_gap_round: None,
            rest_errors: Default::default(),
            ws_errors: VecDeque::new(),
            msg_counts: BTreeMap::new(),
            n_delta_window: 0,
            lat_ms: VecDeque::new(),
            lat_src_ms: VecDeque::new(),
            lat_ms_s: VecDeque::new(),
            raw_dropped_trem: 0,
            raw_dropped_budget: 0,
            raw_suppressed: false,
            raw_group_bytes: BTreeMap::new(),
            raw_group_dropped: BTreeMap::new(),
            raw_group_suppressed: Default::default(),
            raw_group_day: String::new(),
            last_msg_mono: None,
            cpu_prev: None,
            thr: Throttle::new(60.0),
            alarm: None,
            exchange_active: None,
            discovery_paths: BTreeMap::new(),
            discovery_empty_since: None,
            discovery_stalled: false,
            discovery_event_at: -1e18,
            discovery_events: 0,
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    // ---------------- connection lifecycle

    pub fn on_connected(&mut self, now: f64) {
        self.connected = true;
        let m = mono_s();
        self.conn_started = Some(m);
        self.last_msg_mono = Some(m);
        self.reset_conn_state();
        tracing::info!("WS 已连接 env={}", self.env);
        for ch in self.o.index_channels.clone() {
            let p = kws::subscribe_index_params(&ch, &self.o.index_ids);
            self.send_cmd("subscribe", p, Kind::Index(ch));
        }
        self.sync_subscriptions(now);
    }

    pub fn on_disconnect(&mut self, now: f64, err_type: &str, err: &str) -> f64 {
        let e: String = err.chars().take(120).collect();
        push_cap(
            &mut self.ws_errors,
            format!("{} {err_type}: {e}", utc(now).format("%H:%M:%S")),
            5,
        );
        let long: String = err.chars().take(200).collect();
        self.thr.log("ws", Level::WARN, || {
            format!("WS 断开/失败:{err_type}: {long}")
        });
        let lived = self.conn_started.map(|t| mono_s() - t).unwrap_or(0.0);
        self.connected = false;
        self.conn_started = None;
        self.stash_gap_clocks("reconnect");
        self.books.clear();
        self.subs.subscribed.clear();
        self.outbox.clear();
        self.reconnects += 1;
        lived
    }

    fn reset_conn_state(&mut self) {
        self.pending.clear();
        self.sid_channel.clear();
        self.channel_sid.clear();
        self.ob_seq.clear();
        self.chan_tickers.clear();
        self.stash_gap_clocks("reconnect");
        self.books.clear();
        self.subs.subscribed.clear();
        self.outbox.clear();
    }

    pub fn send_cmd(&mut self, cmd: &str, params: Value, kind: Kind) -> Option<i64> {
        if !self.connected {
            return None;
        }
        self.cmd_id += 1;
        let cid = self.cmd_id;
        self.pending.insert(cid, kind);
        self.outbox.push_back(kws::cmd_text(cid, cmd, params));
        Some(cid)
    }

    fn subscribe_markets(&mut self, channel: &str, tickers: &BTreeSet<String>) {
        let t: Vec<String> = tickers.iter().cloned().collect();
        self.send_cmd(
            "subscribe",
            kws::subscribe_markets_params(channel, &t),
            Kind::Market(channel.into()),
        );
    }

    // ---------------- subscriptions

    pub fn want_orderbook(&self, want: &BTreeSet<String>, now: f64) -> BTreeSet<String> {
        let mx = self.o.orderbook_trem_max_s.unwrap_or(0.0);
        let lg = self.o.orderbook_linger_s;
        want.iter()
            .filter(|t| {
                self.subs.markets.get(*t).is_some_and(|m| {
                    let trem = m.close_ts - now;
                    trem >= -lg && (mx <= 0.0 || trem <= mx)
                })
            })
            .cloned()
            .collect()
    }

    pub fn sync_subscriptions(&mut self, now: f64) {
        if !self.connected {
            return;
        }
        let all_want = self.subs.desired(now);
        let want_ob = self.want_orderbook(&all_want, now);
        let mut changed = false;
        for ch in MARKET_CHANNELS {
            let want = if ch == "orderbook_delta" {
                &want_ob
            } else {
                &all_want
            };
            let have = self.chan_tickers.entry(ch.to_string()).or_default().clone();
            let Some(&sid) = self.channel_sid.get(ch) else {
                let inflight = self.pending.values().any(|k| *k == Kind::Market(ch.into()));
                let retry_ok = mono_s() >= self.sub_retry_at.get(ch).copied().unwrap_or(0.0);
                if !want.is_empty() && !inflight && retry_ok {
                    if ch == "orderbook_delta" {
                        self.ob_subscribes += 1;
                    }
                    self.subscribe_markets(ch, want);
                    self.chan_tickers.insert(ch.into(), want.clone());
                    changed = true;
                }
                continue;
            };
            if want.is_empty() {
                self.send_cmd(
                    "unsubscribe",
                    kws::unsubscribe_params(sid),
                    Kind::Unsub(ch.into()),
                );
                self.channel_sid.remove(ch);
                self.sid_channel.remove(&sid);
                self.chan_tickers.insert(ch.into(), BTreeSet::new());
                changed = true;
                continue;
            }
            let add: Vec<String> = want.difference(&have).cloned().collect();
            let remove: Vec<String> = have.difference(want).cloned().collect();
            if !add.is_empty() {
                self.send_cmd(
                    "update_subscription",
                    kws::update_params(sid, &add, "add_markets"),
                    Kind::Update(ch.into()),
                );
            }
            if !remove.is_empty() {
                self.send_cmd(
                    "update_subscription",
                    kws::update_params(sid, &remove, "delete_markets"),
                    Kind::Update(ch.into()),
                );
            }
            if !add.is_empty() || !remove.is_empty() {
                self.chan_tickers.insert(ch.into(), want.clone());
                changed = true;
            }
        }
        let gone: Vec<String> = self
            .subs
            .subscribed
            .difference(&all_want)
            .cloned()
            .collect();
        self.subs.subscribed = all_want.clone();
        for t in &gone {
            self.last_trade.remove(t);
        }
        self.books.retain(|t, _| want_ob.contains(t));
        if changed {
            tracing::info!(
                "订阅对齐 市场={:?} 盘口={:?} 退订={:?}",
                all_want,
                want_ob,
                gone
            );
        }
    }

    pub fn resync_orderbook(&mut self, reason: &str, now: f64) {
        let m = mono_s();
        if m - self.last_resync < self.o.resync_min_gap_s {
            self.resync_pending = true;
            return;
        }
        self.last_resync = m;
        self.resync_pending = false;
        self.resyncs += 1;
        self.thr.log("resync", Level::WARN, || {
            format!("orderbook 重新订阅:{reason}")
        });
        if let Some(sid) = self.channel_sid.remove("orderbook_delta") {
            self.sid_channel.remove(&sid);
            self.ob_seq.remove(&Some(sid));
            self.send_cmd(
                "unsubscribe",
                kws::unsubscribe_params(sid),
                Kind::Unsub("orderbook_delta".into()),
            );
        }
        self.stash_gap_clocks(reason);
        for b in self.books.values_mut() {
            b.valid = false;
        }
        self.chan_tickers
            .insert("orderbook_delta".into(), BTreeSet::new());
        let subscribed = self.subs.subscribed.clone();
        let want_ob = self.want_orderbook(&subscribed, now);
        if !want_ob.is_empty() {
            self.ob_subscribes += 1;
            self.subscribe_markets("orderbook_delta", &want_ob);
            self.chan_tickers.insert("orderbook_delta".into(), want_ob);
        }
    }

    pub fn stash_gap_clocks(&mut self, reason: &str) {
        self.expire_gap_pending();
        let now = mono_s();
        let mut added = 0usize;
        for (t, b) in &self.books {
            if b.valid && !self.gap_pending.contains_key(t) {
                self.gap_pending.insert(t.clone(), (b.last_clock, now));
                added += 1;
            }
        }
        if added > 0 && self.gap_round.is_none() {
            self.gap_round = Some(GapRound::new(reason));
        }
    }

    fn settle_gap_clock(&mut self, ticker: &str, snap_clock: Option<i64>) {
        let Some((old, _)) = self.gap_pending.remove(ticker) else {
            return;
        };
        let r = self.gap_round.get_or_insert_with(|| GapRound::new("?"));
        r.n += 1;
        match (old, snap_clock) {
            (Some(o), Some(s)) => {
                let skip = s.saturating_sub(o);
                if skip >= 1 {
                    let k = skip as u64;
                    self.clock_gap_n += 1;
                    self.clock_gap_sum = self.clock_gap_sum.saturating_add(k);
                    self.clock_gap_max = self.clock_gap_max.max(k);
                    r.sum = r.sum.saturating_add(k);
                    r.max = r.max.max(k);
                } else if skip < 0 {
                    self.clock_regress += 1;
                    r.regress += 1;
                }
            }
            _ => {
                self.clock_gap_unknown += 1;
                r.unknown += 1;
            }
        }
        if self.gap_pending.is_empty() {
            self.log_gap_round();
        }
    }

    pub fn expire_gap_pending(&mut self) {
        let Some(cs) = self.conn_started else {
            return;
        };
        if self.gap_pending.is_empty() {
            return;
        }
        let cutoff = mono_s() - GAP_PENDING_MAX_AGE_S;
        let before = self.gap_pending.len();
        self.gap_pending.retain(|_, (_, ts)| ts.max(cs) >= cutoff);
        let gone = (before - self.gap_pending.len()) as u64;
        if gone > 0 {
            if let Some(r) = self.gap_round.as_mut() {
                r.expired += gone;
            }
            if self.gap_pending.is_empty() {
                self.log_gap_round();
            }
        }
    }

    fn log_gap_round(&mut self) {
        let Some(r) = self.gap_round.take() else {
            return;
        };
        self.thr.log("clockgap", Level::INFO, || r.line());
        self.last_gap_round = Some(r);
    }

    pub fn update_markets(&mut self, rows: Vec<Market>, now: f64) {
        self.subs.update_from_rest(rows, now);
        self.sync_subscriptions(now);
        self.check_discovery(now);
    }

    pub fn check_discovery(&mut self, now: f64) -> bool {
        if self.exchange_active == Some(true) && self.subs.subscribed.is_empty() {
            let since = *self.discovery_empty_since.get_or_insert(now);
            if now - since > DISCOVERY_STALL_S {
                self.discovery_stalled = true;
                if now - self.discovery_event_at >= DISCOVERY_EVENT_GAP_S {
                    self.discovery_event_at = now;
                    self.discovery_events += 1;
                    tracing::warn!(
                        "discovery_stalled:交易所开市但订阅为空 {:.0} s(series={:?},paths={:?})",
                        now - since,
                        self.o.series,
                        self.discovery_paths
                    );
                }
            }
        } else {
            self.discovery_empty_since = None;
            self.discovery_stalled = false;
        }
        self.discovery_stalled
    }

    // ---------------- message handling

    fn group_budgets(&self) -> bool {
        self.o.raw_budget_major_mb.is_some() || self.o.raw_budget_alt_mb.is_some()
    }

    fn group_of(&self, ticker: Option<&str>) -> &'static str {
        let Some(t) = ticker else { return "ALT" };
        if !self.ladder_groups.is_empty() {
            let series = t.split('-').next().unwrap_or("");
            if let Some(c) = self.ladder_groups.get(series) {
                return match c.as_str() {
                    "BTC" => "BTC",
                    "ETH" => "ETH",
                    _ => "ALT",
                };
            }
        }
        raw_group(t)
    }

    fn budget_drop(&mut self, ticker: Option<&str>) -> bool {
        let g = self.group_of(ticker);
        if self.raw_suppressed || self.raw_group_suppressed.contains(g) {
            self.raw_dropped_budget += 1;
            if self.group_budgets() {
                *self.raw_group_dropped.entry(g.to_string()).or_default() += 1;
            }
            return true;
        }
        false
    }

    fn account_raw(&mut self, ticker: Option<&str>, n: usize) {
        if self.group_budgets() {
            let g = self.group_of(ticker);
            *self.raw_group_bytes.entry(g.to_string()).or_default() += n as u64;
        }
    }

    fn trem(&self, ticker: &str, now: f64) -> Option<f64> {
        self.subs.markets.get(ticker).map(|m| m.close_ts - now)
    }

    fn push_lat(&mut self, prec: Option<&str>, v: f64) {
        if prec == Some("ms") {
            push_cap(&mut self.lat_src_ms, v, LAT_CAP);
        } else {
            push_cap(&mut self.lat_ms_s, v, LAT_CAP);
        }
    }

    pub fn handle_text(&mut self, text: &str, recv_wall_ns: i64, recv_mono_ns: i64) {
        self.last_msg_mono = Some(mono_s());
        match serde_json::from_str::<FrameHead>(text) {
            Ok(h) if h.typ == "orderbook_delta" => {
                self.on_delta(&h, text, recv_wall_ns, recv_mono_ns)
            }
            _ => match serde_json::from_str::<Value>(text) {
                Ok(frame) => self.handle_generic(&frame, text, recv_wall_ns, recv_mono_ns),
                Err(_) => {
                    let head: String = text.chars().take(120).collect();
                    self.thr
                        .log("badjson", Level::WARN, || format!("非 JSON 帧: {head}"));
                }
            },
        }
    }

    fn on_delta(&mut self, h: &FrameHead, text: &str, wns: i64, mns: i64) {
        let dm: DeltaMsg = h
            .msg
            .and_then(|r| serde_json::from_str(r.get()).ok())
            .unwrap_or_default();
        let ticker = dm.market_ticker.as_deref();
        self.n_delta_window += 1;
        self.n_delta += 1;
        let (mut srv_ms, mut prec) = (None, None);
        if self.n_delta & 15 == 0 {
            if let Some(v) = h
                .msg
                .and_then(|r| serde_json::from_str::<Value>(r.get()).ok())
            {
                (srv_ms, prec) = server_ts_ms(&v);
                if let Some(s) = srv_ms {
                    self.push_lat(prec, wns as f64 / 1e6 - s as f64);
                }
            }
        }
        let sent = h.sending_ts_ms;
        if self.n_delta & 15 == 0 {
            if let Some(s) = sent {
                push_cap(&mut self.lat_ms, wns as f64 / 1e6 - s as f64, SENT_CAP);
            }
        }
        let (sid, seq) = (h.sid, h.seq);
        let last = self.ob_seq.get(&sid).copied().flatten();
        if kws::seq_gap(last, seq) {
            self.seq_gaps += 1;
            self.ob_seq.insert(sid, seq);
            self.raw_line(
                text,
                wns,
                mns,
                srv_ms,
                prec,
                sent,
                "orderbook_delta",
                ticker,
            );
            let reason = format!(
                "sid={} seq {}->{}",
                fmt_opt(sid),
                fmt_opt(last),
                fmt_opt(seq)
            );
            self.stash_gap_clocks("seq_gap");
            self.resync_orderbook(&reason, wns as f64 / 1e9);
            return;
        }
        self.ob_seq.insert(sid, seq);
        let mut ck = dm.clock;
        if ck.is_none() {
            ck = serde_json::from_str::<TopClock>(text)
                .ok()
                .and_then(|t| t.clock);
            if ck.is_none() {
                self.clock_missing += 1;
            }
        }
        if let Some(b) = ticker.and_then(|t| self.books.get_mut(t)) {
            if b.apply_delta(&dm, seq, Some(wns), ck) && srv_ms.is_some() {
                b.last_srv_ms = srv_ms;
            }
        }
        if self.budget_drop(ticker) {
            return;
        }
        if self.o.raw_trem_max_s > 0.0 {
            if let Some(m) = ticker.and_then(|t| self.subs.markets.get(t)) {
                if m.close_ts - wns as f64 / 1e9 > self.o.raw_trem_max_s {
                    self.raw_dropped_trem += 1;
                    return;
                }
            }
        }
        self.account_raw(ticker, text.len());
        self.raw_line(
            text,
            wns,
            mns,
            srv_ms,
            prec,
            sent,
            "orderbook_delta",
            ticker,
        );
    }

    fn handle_generic(&mut self, frame: &Value, text: &str, wns: i64, mns: i64) {
        let empty = Value::Object(Map::new());
        let typ = frame.get("type").and_then(Value::as_str).unwrap_or("");
        let msg = frame.get("msg").filter(|v| v.is_object()).unwrap_or(&empty);
        let sid_v = frame.get("sid").filter(|v| !v.is_null());
        let sid = sid_v.and_then(Value::as_i64);
        let channel = sid
            .and_then(|s| self.sid_channel.get(&s).cloned())
            .unwrap_or_else(|| {
                if typ.starts_with("orderbook") {
                    "orderbook_delta".into()
                } else {
                    typ.into()
                }
            });
        let mut ticker = msg
            .get("market_ticker")
            .and_then(Value::as_str)
            .map(str::to_string);
        let (srv_ms, prec) = server_ts_ms(msg);
        let now = wns as f64 / 1e9;
        *self.msg_counts.entry(channel.clone()).or_default() += 1;
        if let Some(s) = srv_ms {
            self.push_lat(prec, now * 1000.0 - s as f64);
        }
        let sent = frame
            .get("sending_ts_ms")
            .and_then(Value::as_f64)
            .map(|x| x.trunc() as i64);
        if let Some(s) = sent {
            push_cap(&mut self.lat_ms, wns as f64 / 1e6 - s as f64, SENT_CAP);
        }
        let is_index_ch = INDEX_CHANNELS.contains(&channel.as_str());
        if matches!(typ, "subscribed" | "ok" | "unsubscribed" | "error") {
            if matches!(typ, "ok" | "unsubscribed") && sid.is_some() {
                let seq = frame.get("seq").and_then(Value::as_i64);
                if let (Some(Some(last)), Some(q)) = (self.ob_seq.get(&sid).copied(), seq) {
                    if q == last + 1 {
                        self.ob_seq.insert(sid, Some(q));
                    }
                }
            }
            self.on_control(frame, typ, msg);
        } else if typ == "orderbook_snapshot" && ticker.is_some() {
            let seq = frame.get("seq").and_then(Value::as_i64);
            if sid_v.is_some() {
                self.ob_seq.insert(sid, seq);
            }
            let ck = value_clock(msg.get("clock")).or_else(|| value_clock(frame.get("clock")));
            let t = ticker.clone().unwrap_or_default();
            let b = self.books.entry(t.clone()).or_insert_with(|| Book::new(&t));
            b.apply_snapshot(msg, seq, Some(wns), ck);
            b.last_srv_ms = srv_ms;
            if self.gap_pending.contains_key(&t) {
                self.settle_gap_clock(&t, ck);
            }
        } else if typ == "trade" && ticker.is_some() {
            let (px, qty, side) = parse_trade(msg);
            self.last_trade.insert(
                ticker.clone().unwrap_or_default(),
                LastTrade {
                    px,
                    qty,
                    side,
                    recv_ns: wns,
                },
            );
        } else if typ.starts_with("cfbenchmarks") || is_index_ch {
            let (iid, val, avg) = parse_index(msg);
            if let (Some(id), Some(v)) = (&iid, val) {
                let ch = if is_index_ch {
                    channel.clone()
                } else {
                    typ.to_string()
                };
                self.index.update(&ch, id, v, avg, srv_ms, now);
            }
            ticker = iid;
        }
        let is_market = MARKET_CHANNELS.contains(&channel.as_str())
            && !matches!(typ, "subscribed" | "ok" | "unsubscribed" | "error");
        if is_market && typ != "orderbook_snapshot" {
            if self.budget_drop(ticker.as_deref()) {
                return;
            }
            if self.o.raw_trem_max_s > 0.0 {
                if let Some(trem) = ticker.as_deref().and_then(|t| self.trem(t, now)) {
                    if trem > self.o.raw_trem_max_s {
                        self.raw_dropped_trem += 1;
                        return;
                    }
                }
            }
        }
        if is_market {
            self.account_raw(ticker.as_deref(), text.len());
        }
        self.raw_line(
            text,
            wns,
            mns,
            srv_ms,
            prec,
            sent,
            &channel,
            ticker.as_deref(),
        );
    }

    fn on_control(&mut self, frame: &Value, typ: &str, msg: &Value) {
        let kind = frame
            .get("id")
            .and_then(Value::as_i64)
            .and_then(|c| self.pending.remove(&c));
        match typ {
            "subscribed" => {
                let sid = msg.get("sid").and_then(Value::as_i64);
                let ch = msg
                    .get("channel")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                if let (Some(sid), Some(ch)) = (sid, ch) {
                    self.sid_channel.insert(sid, ch.to_string());
                    if MARKET_CHANNELS.contains(&ch) {
                        self.channel_sid.insert(ch.to_string(), sid);
                    }
                }
            }
            "error" => {
                let code = msg.get("code").map(py_str).unwrap_or_else(|| "None".into());
                let m: String = msg
                    .get("msg")
                    .map(py_str)
                    .unwrap_or_else(|| "None".into())
                    .chars()
                    .take(80)
                    .collect();
                let ks = kind
                    .as_ref()
                    .map(|k| k.to_string())
                    .unwrap_or_else(|| "None".into());
                push_cap(&mut self.ws_errors, format!("cmd={ks} code={code} {m}"), 5);
                let full = msg.to_string();
                self.thr.log(&format!("err{code}"), Level::WARN, || {
                    format!("WS error 帧 cmd={ks} {full}")
                });
                match kind {
                    Some(Kind::Market(ch)) => {
                        self.sub_retry_at.insert(ch.clone(), mono_s() + 30.0);
                        self.chan_tickers.insert(ch, BTreeSet::new());
                    }
                    Some(Kind::Update(ch)) => {
                        if let Some(sid) = self.channel_sid.remove(&ch) {
                            self.sid_channel.remove(&sid);
                            self.send_cmd(
                                "unsubscribe",
                                kws::unsubscribe_params(sid),
                                Kind::Unsub(ch.clone()),
                            );
                        }
                        self.chan_tickers.insert(ch, BTreeSet::new());
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn raw_line(
        &mut self,
        text: &str,
        wns: i64,
        mns: i64,
        srv_ms: Option<i64>,
        prec: Option<&str>,
        sent: Option<i64>,
        channel: &str,
        ticker: Option<&str>,
    ) {
        let text = if text.ends_with('\n') {
            text.trim_end()
        } else {
            text
        };
        let buf = self.raw.begin(wns as f64 / 1e9);
        let _ = write!(
            buf,
            "{{\"recv_wall_ns\":{wns},\"recv_mono_ns\":{mns},\"sending_ts_ms\":"
        );
        match srv_ms {
            Some(s) => {
                let _ = write!(buf, "{s}");
            }
            None => buf.extend_from_slice(b"null"),
        }
        buf.extend_from_slice(b",\"ts_prec\":");
        match prec {
            Some(p) => {
                let _ = write!(buf, "\"{p}\"");
            }
            None => buf.extend_from_slice(b"null"),
        }
        buf.extend_from_slice(b",\"sent_ts_ms\":");
        match sent {
            Some(s) => {
                let _ = write!(buf, "{s}");
            }
            None => buf.extend_from_slice(b"null"),
        }
        buf.extend_from_slice(b",\"channel\":");
        let _ = serde_json::to_writer(&mut *buf, channel);
        buf.extend_from_slice(b",\"ticker\":");
        match ticker {
            Some(t) => {
                let _ = serde_json::to_writer(&mut *buf, t);
            }
            None => buf.extend_from_slice(b"null"),
        }
        buf.extend_from_slice(b",\"msg\":");
        buf.extend_from_slice(text.as_bytes());
        buf.extend_from_slice(b"}\n");
        self.raw.end();
    }

    // ---------------- snapshots

    pub fn index_avg60(&self, iid: &str, now: f64) -> (Option<f64>, Option<String>) {
        self.index.avg60(iid, now)
    }

    pub fn snapshot_rows(&self, now: f64) -> Vec<SnapRow> {
        let mut rows = Vec::new();
        for t in &self.subs.subscribed {
            let Some(m) = self.subs.markets.get(t) else {
                continue;
            };
            let b = self.books.get(t);
            let iid = index_of_coin(&m.coin).unwrap_or("");
            let ix = self.index.get(iid);
            let (avg, avg_src) = self.index_avg60(iid, now);
            let lt = self.last_trade.get(t);
            let mut row = SnapRow {
                ts: py_round_n(now, 3),
                venue: "kalshi",
                ticker: t.clone(),
                coin: m.coin.clone(),
                market_end: m.close_ts,
                trem: py_round_n(m.close_ts - now, 3),
                strike: m.strike,
                index_px: ix.and_then(|i| i.px),
                index_age_ms: ix
                    .and_then(|i| i.recv)
                    .map(|r| py_round((now - r) * 1000.0)),
                index_avg60: avg,
                index_avg60_src: avg_src,
                yes_bid: None,
                yes_bid_sz: None,
                yes_ask: None,
                yes_ask_sz: None,
                yes_bid_depth5: None,
                yes_ask_depth5: None,
                book_valid: b.is_some_and(|b| b.valid),
                book_age_ms: b
                    .and_then(|b| b.last_recv_ns.filter(|n| *n != 0))
                    .map(|n| py_round(now * 1000.0 - n as f64 / 1e6)),
                seq: b.and_then(|b| b.seq),
                last_trade_px: lt.and_then(|l| l.px),
                last_trade_side: lt.and_then(|l| l.side.clone()),
                last_trade_age_ms: lt.map(|l| py_round(now * 1000.0 - l.recv_ns as f64 / 1e6)),
            };
            if let Some(b) = b {
                row.set_l1(b.l1());
            }
            rows.push(row);
        }
        rows
    }

    pub fn tick(&mut self, now: f64) {
        for r in self.snapshot_rows(now) {
            let line = r.to_line();
            self.snap.write(line.as_bytes(), now);
        }
        self.raw.drain();
        self.snap.drain();
        if self.connected {
            if self.resync_pending {
                self.resync_orderbook("pending", now);
            }
            self.sync_subscriptions(now);
        }
    }

    // ---------------- health

    pub fn health(&mut self, now: f64) -> Health {
        self.expire_gap_pending();
        let cpu = sysinfo::cpu_seconds();
        let mono = mono_s();
        let cpu_pct = self.cpu_prev.and_then(|(c0, m0)| {
            let (dc, dw) = (cpu - c0, mono - m0);
            (dw > 0.0).then(|| py_round_n(100.0 * dc / dw, 2))
        });
        self.cpu_prev = Some((cpu, mono));
        let u = utc(now);
        let day = self.dir.join(u.format("%Y-%m-%d").to_string());
        let snap_p = self
            .dir
            .join(u.format("snap_%Y-%m-%d.jsonl.gz").to_string());
        let raw_b = sysinfo::dir_bytes(&day);
        let snap_b = std::fs::metadata(&snap_p).map(|m| m.len()).unwrap_or(0);
        self.raw_suppressed = (raw_b + snap_b) as f64 > self.o.raw_day_budget_mb * 1048576.0;
        let raw_groups = self.update_group_budgets(&u.format("%Y-%m-%d").to_string(), raw_b);
        let mut msgs = std::mem::take(&mut self.msg_counts);
        if self.n_delta_window > 0 {
            *msgs.entry("orderbook_delta".into()).or_default() += self.n_delta_window;
        }
        self.n_delta_window = 0;
        let total: u64 = msgs.values().sum();
        let index_ids = self.index.ids_sorted();
        let h = Health {
            ts: py_round_n(now, 3),
            utc: u.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            pid: std::process::id(),
            env: self.env.clone(),
            connected: self.connected,
            conn_uptime_s: self.conn_started.map(|t| py_round(mono - t)),
            subscribed: self.subs.subscribed.iter().cloned().collect(),
            n_subscribed: self.subs.subscribed.len(),
            books_valid: self.books.values().filter(|b| b.valid).count(),
            orderbook_subscribed: self
                .chan_tickers
                .get("orderbook_delta")
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default(),
            ob_subscribes: self.ob_subscribes,
            json_lib: JSON_LIB,
            index_ids,
            msg_rate: py_round_n(total as f64 / self.o.health_interval_s, 2),
            msgs,
            lat_ms_p50: pctl(&self.lat_ms, 0.5),
            lat_ms_p90: pctl(&self.lat_ms, 0.9),
            lat_ms_n: self.lat_ms.len(),
            lat_src_ms_p50: pctl(&self.lat_src_ms, 0.5),
            lat_src_ms_p90: pctl(&self.lat_src_ms, 0.9),
            lat_src_ms_n: self.lat_src_ms.len(),
            lat_s_prec_p50: pctl(&self.lat_ms_s, 0.5),
            lat_s_prec_n: self.lat_ms_s.len(),
            last_msg_age_s: self.last_msg_mono.map(|t| py_round_n(mono - t, 1)),
            reconnects: self.reconnects,
            seq_gaps: self.seq_gaps,
            resyncs: self.resyncs,
            rest_errors: self.rest_errors.load(std::sync::atomic::Ordering::Relaxed),
            clock_gap_n: self.clock_gap_n,
            clock_gap_sum: self.clock_gap_sum,
            clock_gap_max: self.clock_gap_max,
            clock_gap_unknown: self.clock_gap_unknown,
            clock_regress: self.clock_regress,
            clock_missing: self.clock_missing,
            clock_gap_pending: self.gap_pending.len(),
            raw_dropped_trem: self.raw_dropped_trem,
            raw_dropped_budget: self.raw_dropped_budget,
            raw_suppressed: self.raw_suppressed,
            disk_day_bytes: raw_b + snap_b,
            raw_groups,
            disk_free_bytes: if self.dir.exists() {
                sysinfo::disk_free(&self.dir)
            } else {
                None
            },
            cpu_pct,
            rss_mb: sysinfo::rss_mb(),
            errors: self.ws_errors.iter().cloned().collect(),
            exchange_active: self.exchange_active,
            discovery_stalled: self.check_discovery(now),
            discovery_empty_s: self.discovery_empty_since.map(|t| py_round_n(now - t, 1)),
            discovery_events: self.discovery_events,
            discovery_paths: self.discovery_paths.clone(),
            mode: self.ladder_status.as_ref().map(|_| "ladder"),
            ladder: self
                .ladder_status
                .as_ref()
                .and_then(|s| s.lock().ok().map(|s| s.to_value(now))),
        };
        self.lat_ms.clear();
        self.lat_src_ms.clear();
        self.lat_ms_s.clear();
        h
    }

    fn update_group_budgets(
        &mut self,
        day: &str,
        raw_b: u64,
    ) -> Option<BTreeMap<String, RawGroupHealth>> {
        if !self.group_budgets() {
            return None;
        }
        if self.raw_group_day != day {
            let first = self.raw_group_day.is_empty();
            self.raw_group_day = day.to_string();
            if !first {
                self.raw_group_bytes.clear();
                self.raw_group_dropped.clear();
                self.raw_group_suppressed.clear();
            }
        }
        let tot: u64 = self.raw_group_bytes.values().sum();
        let mut out = BTreeMap::new();
        for g in ["BTC", "ETH", "ALT"] {
            let budget = if g == "ALT" {
                self.o.raw_budget_alt_mb
            } else {
                self.o.raw_budget_major_mb
            };
            let Some(budget) = budget else { continue };
            let ub = self.raw_group_bytes.get(g).copied().unwrap_or(0);
            let est = if tot > 0 {
                raw_b as f64 * ub as f64 / tot as f64
            } else {
                0.0
            };
            let sup = est > budget * 1048576.0;
            if sup {
                self.raw_group_suppressed.insert(g.to_string());
            } else {
                self.raw_group_suppressed.remove(g);
            }
            out.insert(
                g.to_string(),
                RawGroupHealth {
                    est_mb: py_round_n(est / 1048576.0, 1),
                    budget_mb: budget,
                    suppressed: sup,
                    dropped: self.raw_group_dropped.get(g).copied().unwrap_or(0),
                },
            );
        }
        Some(out)
    }

    pub fn write_health(&mut self, now: f64) -> std::io::Result<Health> {
        std::fs::create_dir_all(&self.dir)?;
        let h = self.health(now);
        let line = serde_json::to_string(&h).unwrap_or_default();
        let tmp = self.dir.join(".health.json.tmp");
        std::fs::write(&tmp, format!("{line}\n"))?;
        std::fs::rename(&tmp, self.dir.join("health.json"))?;
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(
            self.dir
                .join(utc(h.ts).format("health_%Y-%m-%d.jsonl").to_string()),
        )?;
        writeln!(f, "{line}")?;
        self.flush();
        Ok(h)
    }

    pub fn alarm_tick(&mut self, now: f64, health_ok: bool) {
        if self.alarm.is_none() {
            return;
        }
        let mut dropped = std::collections::BTreeMap::new();
        if self.group_budgets() {
            for g in ["BTC", "ETH", "ALT"] {
                dropped.insert(
                    g.to_string(),
                    self.raw_group_dropped.get(g).copied().unwrap_or(0),
                );
            }
        } else {
            dropped.insert("ALL".to_string(), self.raw_dropped_budget);
        }
        let inp = crate::alarm::Input {
            now,
            open_markets: self
                .subs
                .markets
                .values()
                .filter(|m| m.close_ts > now)
                .count(),
            last_msg_age_s: self.last_msg_mono.map(|t| mono_s() - t),
            seq_gaps: self.seq_gaps,
            reconnects: self.reconnects,
            dropped,
            health_ok,
        };
        if let Some(a) = self.alarm.as_mut() {
            a.observe(inp);
        }
    }

    pub fn flush(&mut self) {
        self.raw.drain();
        self.snap.drain();
        self.writer.flush_all();
    }

    pub fn shutdown(&mut self, now: f64) {
        if let Err(e) = self.write_health(now) {
            tracing::error!("退出时写 health 失败: {e}");
        }
        self.raw.close();
        self.snap.close();
        self.writer.join();
    }
}

fn fmt_opt(v: Option<i64>) -> String {
    v.map(|x| x.to_string()).unwrap_or_else(|| "None".into())
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "None".into(),
        other => other.to_string(),
    }
}

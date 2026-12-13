//! Recorder state machine, free of network I/O: frames go in, files and commands come out. `run` drives it.
//!
//! Commands wait in `outbox` and are sent with a minimum spacing, because the exchange rejects bursts.

use crate::mono_s;
use crate::snapshot::SnapRow;
use crate::throttle::Throttle;
use crate::writer::{GzWriter, WriterThread};
use kalshi_core::book::{Book, DeltaMsg};
use kalshi_core::fixed::round_dp;
use kalshi_core::index::IndexTracker;
use kalshi_core::market::{Market, SubscriptionSet};
use kalshi_core::parse::{parse_index, parse_trade, server_ts_ms, utc};
use kalshi_core::ws::{self as kws, FrameHead};
use kalshi_core::{index_of_coin, INDEX_CHANNELS, MARKET_CHANNELS};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::Write;
use std::path::PathBuf;
use tracing::Level;

const BOOK: &str = "orderbook_delta";

#[derive(Debug, Clone)]
pub struct Opts {
    pub data_dir: PathBuf,
    pub series: Vec<String>,
    /// Subscribe to books and record market frames only in the last N seconds before a close. 0 records
    /// everything. Index frames and snapshots are always recorded.
    pub last_seconds: f64,
    /// Stop recording market frames when the raw and snapshot files of a UTC day exceed this.
    pub day_budget_mb: f64,
    pub rest_interval_s: f64,
    /// Reconnect when no frame arrived for this long.
    pub stale_s: f64,
    pub health_interval_s: f64,
    pub flush_s: f64,
    /// Minimum time between two resyncs. A gap in between is remembered and handled when it has passed.
    pub resync_min_gap_s: f64,
    pub cmd_min_gap_s: f64,
    /// Keep trades, ticker and snapshots this long after the close, and the book for `book_linger_s`.
    pub linger_s: f64,
    pub book_linger_s: f64,
    pub index_channels: Vec<String>,
    pub gzip_level: u32,
}

impl Default for Opts {
    fn default() -> Self {
        Opts {
            data_dir: PathBuf::from("data/kalshi"),
            series: vec!["KXBTC15M".into(), "KXETH15M".into()],
            last_seconds: 0.0,
            day_budget_mb: 2048.0,
            rest_interval_s: 60.0,
            stale_s: 30.0,
            health_interval_s: 60.0,
            flush_s: 5.0,
            resync_min_gap_s: 5.0,
            cmd_min_gap_s: 0.1,
            linger_s: 30.0,
            book_linger_s: 5.0,
            index_channels: INDEX_CHANNELS.iter().map(|s| s.to_string()).collect(),
            gzip_level: 6,
        }
    }
}

/// What a command in flight was for, with its channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    Index(String),
    Market(String),
    Unsub(String),
    Update(String),
}

#[derive(Debug, Clone)]
pub struct LastTrade {
    pub px: Option<f64>,
    pub side: Option<String>,
    pub recv_ns: i64,
}

/// Contents of health.json. Counters without another note run since process start.
#[derive(Debug, Clone, Serialize)]
pub struct Health {
    pub ts: f64,
    pub utc: String,
    pub pid: u32,
    pub env: String,
    pub connected: bool,
    pub conn_uptime_s: Option<f64>,
    pub subscribed: Vec<String>,
    pub orderbook_subscribed: Vec<String>,
    pub books_valid: usize,
    pub index_ids: Vec<String>,
    /// Frames per channel since the previous health line, and their rate.
    pub msgs: BTreeMap<String, u64>,
    pub msg_rate: f64,
    /// Receive time minus exchange send time, since the previous health line.
    pub lat_ms_p50: Option<f64>,
    pub lat_ms_p90: Option<f64>,
    pub last_msg_age_s: Option<f64>,
    pub reconnects: u64,
    pub seq_gaps: u64,
    pub resyncs: u64,
    pub rest_errors: u64,
    pub write_errors: u64,
    pub raw_dropped_window: u64,
    pub raw_dropped_budget: u64,
    /// The day budget is used up and market frames are being dropped.
    pub raw_suppressed: bool,
    pub disk_day_bytes: u64,
    pub disk_free_bytes: Option<u64>,
    /// The last few connection and command errors.
    pub errors: Vec<String>,
    /// From the exchange status endpoint, `None` until it has answered.
    pub exchange_active: Option<bool>,
    /// The exchange is open but no market has been found for two minutes.
    pub discovery_stalled: bool,
    pub discovery_empty_s: Option<f64>,
    pub discovery_paths: BTreeMap<String, u64>,
}

pub const DISCOVERY_STALL_S: f64 = 120.0;

pub fn pctl(xs: &VecDeque<f64>, q: f64) -> Option<f64> {
    let mut s: Vec<f64> = xs.iter().copied().collect();
    s.sort_by(f64::total_cmp);
    let i = (q * s.len().saturating_sub(1) as f64).round() as usize;
    s.get(i).copied()
}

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
    writer: WriterThread,
    pub raw: GzWriter,
    pub snap: GzWriter,
    pub outbox: VecDeque<String>,
    pub index: IndexTracker,
    pub last_trade: HashMap<String, LastTrade>,
    // Subscription state, reset for every connection.
    cmd_id: i64,
    pending: HashMap<i64, Kind>,
    sid_channel: HashMap<i64, String>,
    pub channel_sid: HashMap<String, i64>,
    book_seq: HashMap<i64, Option<i64>>,
    chan_tickers: HashMap<String, BTreeSet<String>>,
    retry_at: HashMap<String, f64>,
    last_resync: Option<f64>,
    pub resync_pending: bool,
    // Telemetry.
    pub connected: bool,
    conn_started: Option<f64>,
    pub last_msg_mono: Option<f64>,
    pub reconnects: u64,
    pub seq_gaps: u64,
    pub resyncs: u64,
    pub rest_errors: u64,
    pub errors: VecDeque<String>,
    msg_counts: BTreeMap<String, u64>,
    lat_ms: VecDeque<f64>,
    pub raw_dropped_window: u64,
    pub raw_dropped_budget: u64,
    pub raw_suppressed: bool,
    pub thr: Throttle,
    pub exchange_active: Option<bool>,
    pub discovery_paths: BTreeMap<String, u64>,
    discovery_empty_since: Option<f64>,
}

impl Collector {
    pub fn new(o: Opts, env: &str) -> Self {
        let writer = WriterThread::spawn(o.flush_s, o.gzip_level);
        let (d1, d2) = (o.data_dir.clone(), o.data_dir.clone());
        let raw = writer.writer(
            0,
            3600.0,
            Box::new(move |t| d1.join(utc(t).format("%Y-%m-%d/%H.jsonl.gz").to_string())),
        );
        let snap = writer.writer(
            1,
            86400.0,
            Box::new(move |t| d2.join(utc(t).format("snap_%Y-%m-%d.jsonl.gz").to_string())),
        );
        Collector {
            // Per series: the market in its linger, the current one and the next, plus one spare.
            subs: SubscriptionSet::new(o.linger_s, 4 * o.series.len()),
            o,
            env: env.to_string(),
            books: HashMap::new(),
            writer,
            raw,
            snap,
            outbox: VecDeque::new(),
            index: IndexTracker::default(),
            last_trade: HashMap::new(),
            cmd_id: 0,
            pending: HashMap::new(),
            sid_channel: HashMap::new(),
            channel_sid: HashMap::new(),
            book_seq: HashMap::new(),
            chan_tickers: HashMap::new(),
            retry_at: HashMap::new(),
            last_resync: None,
            resync_pending: false,
            connected: false,
            conn_started: None,
            last_msg_mono: None,
            reconnects: 0,
            seq_gaps: 0,
            resyncs: 0,
            rest_errors: 0,
            errors: VecDeque::new(),
            msg_counts: BTreeMap::new(),
            lat_ms: VecDeque::new(),
            raw_dropped_window: 0,
            raw_dropped_budget: 0,
            raw_suppressed: false,
            thr: Throttle::new(60.0),
            exchange_active: None,
            discovery_paths: BTreeMap::new(),
            discovery_empty_since: None,
        }
    }

    // ---------------- connection

    pub fn on_connected(&mut self, now: f64) {
        self.reset_connection();
        self.connected = true;
        let m = mono_s();
        self.conn_started = Some(m);
        self.last_msg_mono = Some(m);
        tracing::info!("connected, environment {}", self.env);
        let ids: Vec<String> = self
            .o
            .series
            .iter()
            .filter_map(|s| index_of_coin(kalshi_core::coin_of_series(s)))
            .map(str::to_string)
            .collect();
        for ch in self.o.index_channels.clone() {
            let p = kws::subscribe_index_params(&ch, &ids);
            self.send_cmd("subscribe", p, Kind::Index(ch));
        }
        self.sync_subscriptions(now);
    }

    /// Returns how long the connection lived, for the backoff.
    pub fn on_disconnect(&mut self, now: f64, why: &str) -> f64 {
        let short: String = why.chars().take(200).collect();
        self.thr
            .log("ws", Level::WARN, || format!("disconnected: {short}"));
        push_cap(
            &mut self.errors,
            format!("{} {short}", utc(now).format("%H:%M:%S")),
            5,
        );
        let lived = self.conn_started.map_or(0.0, |t| mono_s() - t);
        self.connected = false;
        self.conn_started = None;
        self.reset_connection();
        self.reconnects += 1;
        lived
    }

    fn reset_connection(&mut self) {
        self.pending.clear();
        self.sid_channel.clear();
        self.channel_sid.clear();
        self.book_seq.clear();
        self.chan_tickers.clear();
        self.books.clear();
        self.subs.subscribed.clear();
        self.outbox.clear();
    }

    fn send_cmd(&mut self, cmd: &str, params: Value, kind: Kind) {
        self.cmd_id += 1;
        self.pending.insert(self.cmd_id, kind);
        self.outbox
            .push_back(kws::cmd_text(self.cmd_id, cmd, params));
    }

    fn subscribe_markets(&mut self, channel: &str, tickers: &BTreeSet<String>) {
        let t: Vec<String> = tickers.iter().cloned().collect();
        self.send_cmd(
            "subscribe",
            kws::subscribe_markets_params(channel, &t),
            Kind::Market(channel.into()),
        );
        self.chan_tickers.insert(channel.into(), tickers.clone());
    }

    /// Forget a channel's subscription and tell the exchange, if there is one.
    fn unsubscribe(&mut self, channel: &str) {
        self.chan_tickers.insert(channel.into(), BTreeSet::new());
        if let Some(sid) = self.channel_sid.remove(channel) {
            self.sid_channel.remove(&sid);
            self.book_seq.remove(&sid);
            self.send_cmd(
                "unsubscribe",
                kws::unsubscribe_params(sid),
                Kind::Unsub(channel.into()),
            );
        }
    }

    // ---------------- subscriptions

    /// Markets whose book is wanted at `now`.
    fn want_books(&self, want: &BTreeSet<String>, now: f64) -> BTreeSet<String> {
        let (max, linger) = (self.o.last_seconds, self.o.book_linger_s);
        want.iter()
            .filter(|t| {
                self.trem(t, now)
                    .is_some_and(|trem| trem >= -linger && (max <= 0.0 || trem <= max))
            })
            .cloned()
            .collect()
    }

    /// Bring every channel in line with the wanted markets: subscribe, add or remove markets, unsubscribe.
    pub fn sync_subscriptions(&mut self, now: f64) {
        if !self.connected {
            return;
        }
        let all = self.subs.desired(now);
        let books = self.want_books(&all, now);
        for ch in MARKET_CHANNELS {
            let want = if ch == BOOK { &books } else { &all };
            let Some(&sid) = self.channel_sid.get(ch) else {
                let inflight = self.pending.values().any(|k| *k == Kind::Market(ch.into()));
                let retry_ok = self.retry_at.get(ch).is_none_or(|t| mono_s() >= *t);
                if !want.is_empty() && !inflight && retry_ok {
                    self.subscribe_markets(ch, want);
                }
                continue;
            };
            if want.is_empty() {
                self.unsubscribe(ch);
                continue;
            }
            let have = self.chan_tickers.get(ch).cloned().unwrap_or_default();
            let add: Vec<String> = want.difference(&have).cloned().collect();
            let remove: Vec<String> = have.difference(want).cloned().collect();
            for (t, action) in [(add, "add_markets"), (remove, "delete_markets")] {
                if !t.is_empty() {
                    self.send_cmd(
                        "update_subscription",
                        kws::update_params(sid, &t, action),
                        Kind::Update(ch.into()),
                    );
                }
            }
            self.chan_tickers.insert(ch.into(), want.clone());
        }
        if self.subs.subscribed != all {
            tracing::info!("markets {all:?}");
            self.last_trade.retain(|t, _| all.contains(t));
            self.subs.subscribed = all;
        }
        self.books.retain(|t, _| books.contains(t));
    }

    /// A lost delta leaves the book wrong for good, so drop the subscription and take a new snapshot.
    pub fn resync_books(&mut self, reason: &str, now: f64) {
        for b in self.books.values_mut() {
            b.valid = false;
        }
        let m = mono_s();
        if self
            .last_resync
            .is_some_and(|t| m - t < self.o.resync_min_gap_s)
        {
            self.resync_pending = true;
            return;
        }
        self.last_resync = Some(m);
        self.resync_pending = false;
        self.resyncs += 1;
        self.thr.log("resync", Level::WARN, || {
            format!("resubscribing to books: {reason}")
        });
        self.unsubscribe(BOOK);
        let want = self.want_books(&self.subs.subscribed, now);
        if !want.is_empty() {
            self.subscribe_markets(BOOK, &want);
        }
    }

    pub fn update_markets(&mut self, rows: Vec<Market>, now: f64) {
        self.subs.update_from_rest(rows, now);
        self.sync_subscriptions(now);
        self.discovery_stalled(now);
    }

    /// True when the exchange is open but there has been nothing to subscribe to for a while.
    pub fn discovery_stalled(&mut self, now: f64) -> bool {
        if self.exchange_active != Some(true) || !self.subs.desired(now).is_empty() {
            self.discovery_empty_since = None;
            return false;
        }
        let empty = now - *self.discovery_empty_since.get_or_insert(now);
        let stalled = empty > DISCOVERY_STALL_S;
        if stalled {
            self.thr.log("discovery", Level::WARN, || {
                format!("the exchange is open but no market was found for {empty:.0} s")
            });
        }
        stalled
    }

    // ---------------- frames

    /// Seconds to the close.
    fn trem(&self, ticker: &str, now: f64) -> Option<f64> {
        self.subs.markets.get(ticker).map(|m| m.close_ts - now)
    }

    pub fn handle_text(&mut self, text: &str, recv_ns: i64) {
        self.last_msg_mono = Some(mono_s());
        let Ok(h) = serde_json::from_str::<FrameHead>(text) else {
            let head: String = text.chars().take(120).collect();
            self.thr
                .log("badjson", Level::WARN, || format!("not a frame: {head}"));
            return;
        };
        if let Some(s) = h.sending_ts_ms {
            push_cap(&mut self.lat_ms, recv_ns as f64 / 1e6 - s as f64, 20_000);
        }
        if h.typ == BOOK {
            self.on_delta(&h, text, recv_ns);
        } else {
            self.on_other(&h, text, recv_ns);
        }
    }

    /// The hot path: most frames are deltas, so only the fields the book needs are parsed.
    fn on_delta(&mut self, h: &FrameHead, text: &str, recv_ns: i64) {
        let d: DeltaMsg = h
            .msg
            .and_then(|m| serde_json::from_str(m.get()).ok())
            .unwrap_or_default();
        let ticker = d.market_ticker.as_deref();
        self.count(BOOK);
        if let Some(sid) = h.sid {
            let last = self.book_seq.insert(sid, h.seq).flatten();
            if kws::seq_gap(last, h.seq) {
                self.seq_gaps += 1;
                // Recorded regardless of window and budget: it marks where the recording has a hole.
                self.raw_line(text, recv_ns, BOOK, ticker);
                let reason = format!("sequence {last:?} then {:?}", h.seq);
                self.resync_books(&reason, recv_ns as f64 / 1e9);
                return;
            }
        }
        if let Some(b) = ticker.and_then(|t| self.books.get_mut(t)) {
            b.apply_delta(&d, h.seq, Some(recv_ns));
        }
        self.record_market_frame(text, recv_ns, BOOK, ticker);
    }

    fn on_other(&mut self, h: &FrameHead, text: &str, recv_ns: i64) {
        let msg: Value = h
            .msg
            .and_then(|m| serde_json::from_str(m.get()).ok())
            .unwrap_or_default();
        let typ = h.typ.as_ref();
        let channel = match h.sid.and_then(|s| self.sid_channel.get(&s)) {
            Some(c) => c.clone(),
            None if typ == "orderbook_snapshot" => BOOK.into(),
            None => typ.to_string(),
        };
        self.count(&channel);
        let ticker = msg["market_ticker"].as_str();
        match typ {
            "subscribed" | "ok" | "unsubscribed" | "error" => {
                // Our own update and unsubscribe commands are acknowledged with a sequence number of the book
                // subscription. Only the exact successor is accepted: a larger jump means a lost frame, which
                // the next delta must still report.
                if let (Some(sid), Some(seq)) = (h.sid, h.seq) {
                    if let Some(Some(last)) = self.book_seq.get_mut(&sid) {
                        if seq == *last + 1 {
                            *last = seq;
                        }
                    }
                }
                self.on_control(h.id, typ, &msg);
                self.raw_line(text, recv_ns, &channel, ticker);
            }
            // A snapshot is recorded whatever the budget says: later deltas are useless without it.
            "orderbook_snapshot" => {
                if let Some(sid) = h.sid {
                    self.book_seq.insert(sid, h.seq);
                }
                if let Some(t) = ticker {
                    self.books
                        .entry(t.to_string())
                        .or_insert_with(|| Book::new(t))
                        .apply_snapshot(&msg, h.seq, Some(recv_ns));
                }
                self.raw_line(text, recv_ns, &channel, ticker);
            }
            t if t.starts_with("cfbenchmarks") => {
                let (id, val, avg) = parse_index(&msg);
                if let (Some(id), Some(v)) = (&id, val) {
                    let now = recv_ns as f64 / 1e9;
                    self.index.update(t, id, v, avg, server_ts_ms(&msg).0, now);
                }
                self.raw_line(text, recv_ns, &channel, id.as_deref());
            }
            _ => {
                if let ("trade", Some(t)) = (typ, ticker) {
                    let (px, _, side) = parse_trade(&msg);
                    self.last_trade
                        .insert(t.to_string(), LastTrade { px, side, recv_ns });
                }
                self.record_market_frame(text, recv_ns, &channel, ticker);
            }
        }
    }

    fn on_control(&mut self, id: Option<i64>, typ: &str, msg: &Value) {
        let kind = id.and_then(|id| self.pending.remove(&id));
        if typ == "subscribed" {
            if let (Some(sid), Some(ch)) = (msg["sid"].as_i64(), msg["channel"].as_str()) {
                self.sid_channel.insert(sid, ch.to_string());
                if MARKET_CHANNELS.contains(&ch) {
                    self.channel_sid.insert(ch.to_string(), sid);
                }
            }
        }
        if typ != "error" {
            return;
        }
        let e: String = format!("{kind:?} rejected: {msg}")
            .chars()
            .take(200)
            .collect();
        self.thr.log("rejected", Level::WARN, || e.clone());
        push_cap(&mut self.errors, e, 5);
        match kind {
            Some(Kind::Market(ch)) => {
                self.retry_at.insert(ch.clone(), mono_s() + 30.0);
                self.chan_tickers.remove(&ch);
            }
            // What the exchange streams is now unknown, so start the channel over on the next tick.
            Some(Kind::Update(ch)) => self.unsubscribe(&ch),
            _ => {}
        }
    }

    fn count(&mut self, channel: &str) {
        match self.msg_counts.get_mut(channel) {
            Some(n) => *n += 1,
            None => {
                self.msg_counts.insert(channel.to_string(), 1);
            }
        }
    }

    fn record_market_frame(
        &mut self,
        text: &str,
        recv_ns: i64,
        channel: &str,
        ticker: Option<&str>,
    ) {
        let now = recv_ns as f64 / 1e9;
        let outside = self.o.last_seconds > 0.0
            && ticker
                .and_then(|t| self.trem(t, now))
                .is_some_and(|trem| trem > self.o.last_seconds);
        if outside {
            self.raw_dropped_window += 1;
        } else if self.raw_suppressed {
            self.raw_dropped_budget += 1;
        } else {
            self.raw_line(text, recv_ns, channel, ticker);
        }
    }

    /// `{"recv_ns":..,"channel":..,"ticker":..,"msg":<frame as received>}`
    fn raw_line(&mut self, text: &str, recv_ns: i64, channel: &str, ticker: Option<&str>) {
        let buf = self.raw.begin(recv_ns as f64 / 1e9);
        let _ = write!(buf, "{{\"recv_ns\":{recv_ns},\"channel\":");
        let _ = serde_json::to_writer(&mut *buf, channel);
        buf.extend_from_slice(b",\"ticker\":");
        let _ = serde_json::to_writer(&mut *buf, &ticker);
        buf.extend_from_slice(b",\"msg\":");
        buf.extend_from_slice(text.trim_end().as_bytes());
        buf.extend_from_slice(b"}\n");
        self.raw.end();
    }

    // ---------------- once a second

    pub fn snapshot_rows(&self, now: f64) -> Vec<SnapRow> {
        let age_ms = |recv_s: f64| ((now - recv_s) * 1000.0).round() as i64;
        let mut rows = Vec::new();
        for t in &self.subs.subscribed {
            let Some(m) = self.subs.markets.get(t) else {
                continue;
            };
            let b = self.books.get(t);
            let iid = index_of_coin(&m.coin).unwrap_or("");
            let ix = self.index.get(iid);
            let (index_avg60, index_avg60_src) = self.index.avg60(iid, now);
            let lt = self.last_trade.get(t);
            let mut row = SnapRow {
                ts: round_dp(now, 3),
                ticker: t.clone(),
                coin: m.coin.clone(),
                close_ts: m.close_ts,
                trem: round_dp(m.close_ts - now, 3),
                strike: m.strike,
                index_px: ix.and_then(|i| i.px),
                index_age_ms: ix.and_then(|i| i.recv).map(age_ms),
                index_avg60,
                index_avg60_src,
                yes_bid: None,
                yes_bid_sz: None,
                yes_ask: None,
                yes_ask_sz: None,
                yes_bid_depth5: None,
                yes_ask_depth5: None,
                book_valid: b.is_some_and(|b| b.valid),
                book_age_ms: b
                    .and_then(|b| b.last_recv_ns)
                    .map(|n| age_ms(n as f64 / 1e9)),
                seq: b.and_then(|b| b.seq),
                last_trade_px: lt.and_then(|l| l.px),
                last_trade_side: lt.and_then(|l| l.side.clone()),
                last_trade_age_ms: lt.map(|l| age_ms(l.recv_ns as f64 / 1e9)),
            };
            if let Some(b) = b {
                row.set_l1(b.l1());
            }
            rows.push(row);
        }
        rows
    }

    /// Write the snapshots, hand both buffers to the writer, catch up on subscriptions.
    pub fn tick(&mut self, now: f64) {
        for r in self.snapshot_rows(now) {
            let buf = self.snap.begin(now);
            let _ = serde_json::to_writer(&mut *buf, &r);
            buf.push(b'\n');
            self.snap.end();
        }
        self.raw.drain();
        self.snap.drain();
        if self.connected {
            if self.resync_pending {
                self.resync_books("delayed by the minimum interval", now);
            }
            self.sync_subscriptions(now);
        }
    }

    // ---------------- health

    pub fn health(&mut self, now: f64) -> Health {
        let (u, mono) = (utc(now), mono_s());
        let dir = &self.o.data_dir;
        let raw_bytes: u64 = std::fs::read_dir(dir.join(u.format("%Y-%m-%d").to_string()))
            .into_iter()
            .flatten()
            .filter_map(|e| Some(e.ok()?.metadata().ok()?.len()))
            .sum();
        let snap = dir.join(u.format("snap_%Y-%m-%d.jsonl.gz").to_string());
        let disk_day_bytes = raw_bytes + std::fs::metadata(&snap).map_or(0, |m| m.len());
        self.raw_suppressed = disk_day_bytes as f64 > self.o.day_budget_mb * 1048576.0;
        if self.raw_suppressed {
            self.thr.log("budget", Level::WARN, || {
                "day budget used up, dropping market frames until 00:00 UTC".into()
            });
        }
        let disk_free_bytes = disk_free(dir);
        let discovery_stalled = self.discovery_stalled(now);
        let msgs = std::mem::take(&mut self.msg_counts);
        let lat = std::mem::take(&mut self.lat_ms);
        Health {
            ts: round_dp(now, 3),
            utc: u.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            pid: std::process::id(),
            env: self.env.clone(),
            connected: self.connected,
            conn_uptime_s: self.conn_started.map(|t| round_dp(mono - t, 1)),
            subscribed: self.subs.subscribed.iter().cloned().collect(),
            orderbook_subscribed: self
                .chan_tickers
                .get(BOOK)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default(),
            books_valid: self.books.values().filter(|b| b.valid).count(),
            index_ids: self.index.ids_sorted(),
            msg_rate: round_dp(
                msgs.values().sum::<u64>() as f64 / self.o.health_interval_s,
                2,
            ),
            msgs,
            lat_ms_p50: pctl(&lat, 0.5),
            lat_ms_p90: pctl(&lat, 0.9),
            last_msg_age_s: self.last_msg_mono.map(|t| round_dp(mono - t, 1)),
            reconnects: self.reconnects,
            seq_gaps: self.seq_gaps,
            resyncs: self.resyncs,
            rest_errors: self.rest_errors,
            write_errors: self.writer.errors(),
            raw_dropped_window: self.raw_dropped_window,
            raw_dropped_budget: self.raw_dropped_budget,
            raw_suppressed: self.raw_suppressed,
            disk_day_bytes,
            disk_free_bytes,
            errors: self.errors.iter().cloned().collect(),
            exchange_active: self.exchange_active,
            discovery_stalled,
            discovery_empty_s: self.discovery_empty_since.map(|t| round_dp(now - t, 1)),
            discovery_paths: self.discovery_paths.clone(),
        }
    }

    /// Replace health.json atomically, append to the daily history and flush the recordings.
    pub fn write_health(&mut self, now: f64) -> std::io::Result<Health> {
        std::fs::create_dir_all(&self.o.data_dir)?;
        let h = self.health(now);
        let line = serde_json::to_string(&h)? + "\n";
        let dir = &self.o.data_dir;
        let tmp = dir.join(".health.json.tmp");
        std::fs::write(&tmp, &line)?;
        std::fs::rename(&tmp, dir.join("health.json"))?;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(utc(now).format("health_%Y-%m-%d.jsonl").to_string()))?
            .write_all(line.as_bytes())?;
        self.flush();
        Ok(h)
    }

    pub fn flush(&mut self) {
        self.raw.drain();
        self.snap.drain();
        self.writer.flush_all();
    }

    /// Last health line, gzip trailers, then wait for the writer.
    pub fn shutdown(&mut self, now: f64) {
        self.connected = false;
        if let Err(e) = self.write_health(now) {
            tracing::error!("cannot write health: {e}");
        }
        self.raw.close();
        self.snap.close();
        self.writer.join();
    }
}

fn disk_free(p: &std::path::Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(p.as_os_str().as_bytes()).ok()?;
    // SAFETY: `c` is a valid C string and statvfs only writes into `st`.
    unsafe {
        let mut st: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c.as_ptr(), &mut st) != 0 {
            return None;
        }
        // The field types differ between platforms.
        #[allow(clippy::unnecessary_cast)]
        Some(st.f_bavail as u64 * st.f_frsize as u64)
    }
}

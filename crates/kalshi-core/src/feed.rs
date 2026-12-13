//! Live market data as `market::Event`s.
//!
//! [`run`] needs an API key: books and the settlement index come over the WebSocket. [`run_keyless`] needs
//! nothing: it polls public REST books and carries no index. Both own discovery, reconnects and settlement
//! lookup, and both return only when the receiver is dropped.
//!
//! Order within the channel: a market's `Market` event comes before its first `Book`, and is sent again when
//! the strike is published, usually within ten seconds of the open. After `Feed { connected: false }`
//! every book is stale; each one is valid again as soon as it is replaced, without waiting for other markets.

use crate::backoff::Backoff;
use crate::book::{Book, DeltaMsg};
use crate::creds::Credentials;
use crate::discover::Discovery;
use crate::market::Market;
use crate::parse::{parse_index, server_ts_ms};
use crate::rest::Rest;
use crate::ws::{self, FrameHead};
use crate::{index_of_coin, series_of_coin, wall_ns, wall_s, SERIES};
use ::market::{Event, MarketMeta, Side, Venue};
use anyhow::{bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;

/// Taker fee is `0.07 * contracts * p * (1 - p)`.
pub const TAKER_FEE_RATE: f64 = 0.07;
/// The 5 Hz index channel contains every value of the 1 Hz one, so one subscription is enough.
const INDEX_CHANNEL: &str = "cfbenchmarks_value_5hz";
/// Keep a book this long after the close; late frames still describe the final seconds.
const LINGER_S: f64 = 5.0;
/// Stop asking for a settlement that has not come after a day.
const SETTLE_GIVE_UP_S: f64 = 86_400.0;

/// After this many sequence gaps the connection itself is suspect, and reconnecting brings the backoff in.
const MAX_GAPS: u32 = 5;

#[derive(Debug, Clone)]
pub struct FeedCfg {
    /// "prod" or "demo".
    pub env: String,
    pub assets: Vec<String>,
    /// `https://host[:port]`, without `/trade-api/v2`.
    pub rest_base: String,
    pub ws_url: String,
    /// Levels per side in a `Book` event. A book is sent only when one of these changes.
    pub depth: usize,
    pub discovery_every: Duration,
    /// Book polling interval of the keyless feed.
    pub poll_every: Duration,
    /// Reconnect when no frame arrived for this long. The index ticks five times a second.
    pub stale_after: Duration,
    pub min_request_gap: Duration,
    pub backoff: Backoff,
}

impl FeedCfg {
    pub fn new<S: AsRef<str>>(assets: &[S], env: &str) -> Result<FeedCfg> {
        let (rest, ws) = crate::hosts(env)
            .with_context(|| format!("environment must be prod or demo, not {env}"))?;
        let assets: Vec<String> = assets
            .iter()
            .map(|a| a.as_ref().to_ascii_uppercase())
            .collect();
        if assets.is_empty() {
            bail!("no assets given");
        }
        if let Some(a) = assets.iter().find(|a| series_of_coin(a).is_none()) {
            let known: Vec<&str> = SERIES.iter().map(|s| s.1).collect();
            bail!("no 15-minute Kalshi market for {a}, supported: {known:?}");
        }
        Ok(FeedCfg {
            env: env.to_string(),
            assets,
            rest_base: rest.to_string(),
            ws_url: ws.to_string(),
            depth: 20,
            discovery_every: Duration::from_secs(20),
            poll_every: Duration::from_secs(1),
            stale_after: Duration::from_secs(15),
            min_request_gap: Duration::from_millis(250),
            backoff: Backoff::new(1.0, 30.0, 60.0),
        })
    }
}

/// Full feed over the signed WebSocket.
pub async fn run(cfg: FeedCfg, creds: Credentials, tx: mpsc::Sender<Event>) -> Result<()> {
    creds.check_env(&cfg.env)?;
    crate::rest::check_url(&cfg.ws_url, crate::WS_PATH)?;
    let rest = Rest::new(&cfg.rest_base, None)?.with_min_interval(cfg.min_request_gap);
    let (live_tx, live_rx) = watch::channel(BTreeSet::new());
    tokio::select! {
        _ = tx.closed() => {}
        _ = catalogue(&cfg, &rest, &tx, live_tx) => {}
        _ = stream(&cfg, &creds, &tx, live_rx) => {}
    }
    Ok(())
}

/// Public REST books for paper trading without an account.
pub async fn run_keyless(cfg: FeedCfg, tx: mpsc::Sender<Event>) -> Result<()> {
    let rest = Rest::new(&cfg.rest_base, None)?.with_min_interval(cfg.min_request_gap);
    let (live_tx, live_rx) = watch::channel(BTreeSet::new());
    tokio::select! {
        _ = tx.closed() => {}
        _ = catalogue(&cfg, &rest, &tx, live_tx) => {}
        _ = poll_books(&cfg, &rest, &tx, live_rx) => {}
    }
    Ok(())
}

/// Result of a closed market, `None` while the exchange has not determined it (about five seconds).
pub async fn settlement(rest: &Rest, ticker: &str) -> Result<Option<Side>> {
    let row = rest.market(ticker).await?.context("market not found")?;
    match row.get("result").and_then(Value::as_str).unwrap_or("") {
        "yes" => Ok(Some(Side::Up)),
        "no" => Ok(Some(Side::Down)),
        "" => Ok(None),
        other => bail!("{ticker} settled as '{other}', neither yes nor no"),
    }
}

/// Sends fail only once the receiver is gone, and then `run` is already returning.
async fn emit(tx: &mpsc::Sender<Event>, e: Event) {
    let _ = tx.send(e).await;
}

fn feed_event(connected: bool, detail: impl Into<String>) -> Event {
    Event::Feed {
        recv_ns: wall_ns(),
        connected,
        detail: detail.into(),
    }
}

fn meta_of(m: &Market) -> MarketMeta {
    MarketMeta {
        venue: Venue::Kalshi,
        id: m.ticker.clone(),
        asset: m.coin.clone(),
        open_ts: m.open_ts as i64,
        close_ts: m.close_ts as i64,
        strike: m.strike,
        up_token: String::new(),
        down_token: String::new(),
        condition_id: String::new(),
        neg_risk: false,
        // The grid is 0.001 below 0.10 and above 0.90. One cent is valid everywhere.
        tick: 0.01,
        min_shares: 1.0,
        fee_rate: TAKER_FEE_RATE,
    }
}

// ---------------------------------------------------------------- discovery and settlement

/// Announces markets, publishes the set to stream, and reports results.
async fn catalogue(
    cfg: &FeedCfg,
    rest: &Rest,
    tx: &mpsc::Sender<Event>,
    live: watch::Sender<BTreeSet<String>>,
) {
    let series: Vec<String> = cfg
        .assets
        .iter()
        .filter_map(|a| series_of_coin(a))
        .map(str::to_string)
        .collect();
    let mut disco = Discovery::new(LINGER_S);
    let mut known: BTreeMap<String, MarketMeta> = BTreeMap::new();
    loop {
        for m in disco.round(rest, &series, wall_s()).await {
            let meta = meta_of(&m);
            let old = known.get(&meta.id);
            let lost_strike = old.is_some_and(|o| o.strike.is_some()) && meta.strike.is_none();
            if old == Some(&meta) || lost_strike {
                continue;
            }
            known.insert(meta.id.clone(), meta.clone());
            let recv_ns = wall_ns();
            emit(tx, Event::Market { recv_ns, meta }).await;
        }
        let now = wall_s();
        live.send_if_modified(|cur| {
            let want: BTreeSet<String> = known
                .values()
                .filter(|m| now < m.close_ts as f64 + LINGER_S)
                .map(|m| m.id.clone())
                .collect();
            let changed = *cur != want;
            *cur = want;
            changed
        });
        let closed: Vec<(String, i64)> = known
            .values()
            .filter(|m| m.close_ts as f64 <= now)
            .map(|m| (m.id.clone(), m.close_ts))
            .collect();
        for (market, close_ts) in closed {
            match settlement(rest, &market).await {
                Ok(Some(result)) => {
                    known.remove(&market);
                    let recv_ns = wall_ns();
                    let e = Event::Settled {
                        recv_ns,
                        market,
                        result,
                    };
                    emit(tx, e).await;
                }
                r => {
                    if let Err(e) = r {
                        tracing::warn!("settlement of {market}: {e:#}");
                    }
                    if wall_s() - close_ts as f64 > SETTLE_GIVE_UP_S {
                        tracing::error!("no settlement for {market} after a day, giving up");
                        known.remove(&market);
                    }
                }
            }
        }
        sleep(next_round(&known, wall_s(), cfg.discovery_every)).await;
    }
}

/// Normally `every`, but early when something is about to appear: the next market right after a close, the
/// strike in the first minute after an open, the result in the first minute after a close.
fn next_round(known: &BTreeMap<String, MarketMeta>, now: f64, every: Duration) -> Duration {
    let mut wait = every.as_secs_f64();
    for m in known.values() {
        let (open, close) = (m.open_ts as f64, m.close_ts as f64);
        if now < close {
            wait = wait.min(close + 0.5 - now);
            if m.strike.is_none() && (0.0..60.0).contains(&(now - open)) {
                wait = wait.min(1.0);
            }
        } else if now - close < 60.0 {
            wait = wait.min(2.0);
        }
    }
    Duration::from_secs_f64(wait)
}

// ---------------------------------------------------------------- keyless books

async fn poll_books(
    cfg: &FeedCfg,
    rest: &Rest,
    tx: &mpsc::Sender<Event>,
    live: watch::Receiver<BTreeSet<String>>,
) {
    let mut connected = None;
    let mut sent: HashMap<String, ::market::Book> = HashMap::new();
    loop {
        let started = Instant::now();
        let want: Vec<String> = live.borrow().iter().cloned().collect();
        if !want.is_empty() {
            match rest.orderbooks(&want).await {
                Ok(books) => {
                    if connected != Some(true) {
                        connected = Some(true);
                        sent.clear();
                        let detail = format!(
                            "keyless: polling public REST books every {:?}; this feed has no index, combine it with a spot price feed",
                            cfg.poll_every
                        );
                        emit(tx, feed_event(true, detail)).await;
                    }
                    sent.retain(|t, _| want.contains(t));
                    for (market, v) in books {
                        let mut b = Book::new(&market);
                        b.apply_snapshot(&v, None, None);
                        let book = b.top(cfg.depth);
                        if sent.get(&market) == Some(&book) {
                            continue;
                        }
                        sent.insert(market.clone(), book.clone());
                        let e = Event::Book {
                            recv_ns: wall_ns(),
                            exch_ms: None,
                            market,
                            book,
                        };
                        emit(tx, e).await;
                    }
                }
                Err(e) => {
                    tracing::warn!("book poll failed: {e:#}");
                    if connected != Some(false) {
                        connected = Some(false);
                        emit(tx, feed_event(false, format!("keyless: {e:#}"))).await;
                    }
                }
            }
        }
        sleep_until(started + cfg.poll_every.max(Duration::from_millis(50))).await;
    }
}

// ---------------------------------------------------------------- WebSocket

async fn stream(
    cfg: &FeedCfg,
    creds: &Credentials,
    tx: &mpsc::Sender<Event>,
    mut live: watch::Receiver<BTreeSet<String>>,
) {
    let mut backoff = cfg.backoff.clone();
    loop {
        let started = Instant::now();
        let why = match session(cfg, creds, tx, &mut live).await {
            Ok(()) => "connection closed".to_string(),
            Err(e) => format!("{e:#}"),
        };
        let wait = backoff.next(started.elapsed().as_secs_f64());
        tracing::warn!("feed down, retrying in {wait:.1} s: {why}");
        emit(tx, feed_event(false, why)).await;
        sleep(Duration::from_secs_f64(wait)).await;
    }
}

/// One connection, from handshake to the first reason to give it up.
async fn session(
    cfg: &FeedCfg,
    creds: &Credentials,
    tx: &mpsc::Sender<Event>,
    live: &mut watch::Receiver<BTreeSet<String>>,
) -> Result<()> {
    let timeout = Duration::from_secs(10);
    let mut sock = ws::connect(&cfg.ws_url, &creds.key_id, &creds.signer, timeout).await?;
    emit(tx, feed_event(true, "connected")).await;
    let mut s = Session::new(&cfg.assets, cfg.depth);
    let want = live.borrow_and_update().clone();
    s.sync(&want);
    let mut ping = tokio::time::interval(Duration::from_secs(10));
    let mut last_frame = Instant::now();
    loop {
        for c in s.commands.drain(..) {
            sock.send(Message::Text(c.into())).await?;
        }
        for e in s.events.drain(..) {
            emit(tx, e).await;
        }
        tokio::select! {
            m = sock.next() => match m {
                Some(Ok(Message::Text(t))) => {
                    last_frame = Instant::now();
                    s.on_text(t.as_str(), wall_ns())?;
                }
                Some(Ok(Message::Close(f))) => bail!("closed by the exchange: {f:?}"),
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.into()),
                None => return Ok(()),
            },
            r = live.changed() => {
                r?;
                let want = live.borrow_and_update().clone();
                s.sync(&want);
            }
            _ = ping.tick() => sock.send(Message::Ping(Default::default())).await?,
            _ = sleep_until(last_frame + cfg.stale_after) => {
                bail!("no data for {:?}", cfg.stale_after)
            }
        }
    }
}

/// Protocol state of one connection, free of I/O: frames go in, events and commands come out.
struct Session {
    assets: HashMap<String, String>,
    depth: usize,
    events: Vec<Event>,
    commands: Vec<String>,
    cmd_id: i64,
    want: BTreeSet<String>,
    /// Markets the exchange has been asked to stream.
    subscribed: BTreeSet<String>,
    sid: Option<i64>,
    subscribing: bool,
    seq: Option<i64>,
    gaps: u32,
    /// Subscriptions given up after a gap. Their frames keep arriving until the unsubscribe is processed.
    dead: HashSet<i64>,
    /// Removing a market that the exchange already dropped is an error that needs no action.
    removals: HashSet<i64>,
    books: HashMap<String, (Book, ::market::Book)>,
}

impl Session {
    fn new(assets: &[String], depth: usize) -> Self {
        let assets: HashMap<String, String> = assets
            .iter()
            .filter_map(|a| Some((index_of_coin(a)?.to_string(), a.clone())))
            .collect();
        let ids: Vec<String> = assets.keys().cloned().collect();
        let mut s = Session {
            assets,
            depth,
            events: Vec::new(),
            commands: Vec::new(),
            cmd_id: 0,
            want: BTreeSet::new(),
            subscribed: BTreeSet::new(),
            sid: None,
            subscribing: false,
            seq: None,
            gaps: 0,
            dead: HashSet::new(),
            removals: HashSet::new(),
            books: HashMap::new(),
        };
        s.command("subscribe", ws::subscribe_index_params(INDEX_CHANNEL, &ids));
        s
    }

    fn command(&mut self, cmd: &str, params: Value) -> i64 {
        self.cmd_id += 1;
        self.commands.push(ws::cmd_text(self.cmd_id, cmd, params));
        self.cmd_id
    }

    /// Bring the book subscription in line with `want`.
    fn sync(&mut self, want: &BTreeSet<String>) {
        self.want = want.clone();
        // Changes need the subscription id, so they wait for the pending acknowledgement.
        if self.subscribing || self.want == self.subscribed {
            return;
        }
        let Some(sid) = self.sid else {
            let t: Vec<String> = self.want.iter().cloned().collect();
            self.command(
                "subscribe",
                ws::subscribe_markets_params("orderbook_delta", &t),
            );
            self.subscribed = self.want.clone();
            self.subscribing = true;
            return;
        };
        if self.want.is_empty() {
            self.drop_subscription(sid);
            return;
        }
        let add: Vec<String> = self.want.difference(&self.subscribed).cloned().collect();
        let remove: Vec<String> = self.subscribed.difference(&self.want).cloned().collect();
        if !add.is_empty() {
            self.command(
                "update_subscription",
                ws::update_params(sid, &add, "add_markets"),
            );
        }
        if !remove.is_empty() {
            let id = self.command(
                "update_subscription",
                ws::update_params(sid, &remove, "delete_markets"),
            );
            self.removals.insert(id);
            for t in &remove {
                self.books.remove(t);
            }
        }
        self.subscribed = self.want.clone();
    }

    fn drop_subscription(&mut self, sid: i64) {
        self.command("unsubscribe", ws::unsubscribe_params(sid));
        self.dead.insert(sid);
        self.sid = None;
        self.seq = None;
        self.books.clear();
        self.subscribed.clear();
    }

    /// `Err` means the connection is no longer usable.
    fn on_text(&mut self, text: &str, recv_ns: i64) -> Result<()> {
        let h: FrameHead = serde_json::from_str(text).context("unreadable frame")?;
        if h.sid.is_some_and(|s| self.dead.contains(&s)) {
            return Ok(());
        }
        let msg = || -> Value {
            h.msg
                .and_then(|m| serde_json::from_str(m.get()).ok())
                .unwrap_or(Value::Null)
        };
        match h.typ.as_ref() {
            "orderbook_delta" => {
                let Some(sid) = h.sid else { return Ok(()) };
                if ws::seq_gap(self.seq, h.seq) {
                    let why = format!(
                        "order book sequence gap: {:?} then {:?}, resubscribing",
                        self.seq, h.seq
                    );
                    self.gaps += 1;
                    if self.gaps > MAX_GAPS {
                        bail!("{why} failed too often");
                    }
                    tracing::warn!("{why}");
                    self.events.push(feed_event(false, why));
                    self.events
                        .push(feed_event(true, "resubscribed after a gap"));
                    self.drop_subscription(sid);
                    let want = self.want.clone();
                    self.sync(&want);
                    return Ok(());
                }
                self.seq = h.seq;
                let d: DeltaMsg = h
                    .msg
                    .and_then(|m| serde_json::from_str(m.get()).ok())
                    .unwrap_or_default();
                let Some(market) = d.market_ticker.as_deref() else {
                    return Ok(());
                };
                let Some((book, sent)) = self.books.get_mut(market) else {
                    return Ok(());
                };
                if !book.apply_delta(&d, h.seq, Some(recv_ns)) {
                    bail!("unreadable order book delta for {market}");
                }
                let top = book.top(self.depth);
                if top != *sent {
                    sent.clone_from(&top);
                    self.events.push(Event::Book {
                        recv_ns,
                        exch_ms: d.ts_ms.or(h.sending_ts_ms),
                        market: market.to_string(),
                        book: top,
                    });
                }
            }
            "orderbook_snapshot" => {
                let m = msg();
                let market = m["market_ticker"].as_str().unwrap_or("").to_string();
                self.seq = h.seq;
                if !self.subscribed.contains(&market) {
                    return Ok(());
                }
                let mut book = Book::new(&market);
                book.apply_snapshot(&m, h.seq, Some(recv_ns));
                let top = book.top(self.depth);
                self.books.insert(market.clone(), (book, top.clone()));
                self.events.push(Event::Book {
                    recv_ns,
                    exch_ms: server_ts_ms(&m).0.or(h.sending_ts_ms),
                    market,
                    book: top,
                });
            }
            "subscribed" => {
                let m = msg();
                if m["channel"] == "orderbook_delta" {
                    self.sid = m["sid"].as_i64();
                    self.subscribing = false;
                    let want = self.want.clone();
                    self.sync(&want);
                }
            }
            // An acknowledgement takes a sequence number on the book subscription. Only the exact successor
            // is accepted: a larger jump means a lost frame, which the next delta must still report.
            "ok" | "unsubscribed" => {
                if h.sid == self.sid && h.seq.is_some() && h.seq == self.seq.map(|s| s + 1) {
                    self.seq = h.seq;
                }
            }
            "error" => {
                if h.id.is_some_and(|id| self.removals.remove(&id)) {
                    tracing::debug!("removing a market failed: {}", msg());
                } else {
                    bail!("command rejected: {}", msg());
                }
            }
            t if t.starts_with("cfbenchmarks") => {
                let m = msg();
                if let (Some(id), Some(px), _) = parse_index(&m) {
                    if let Some(asset) = self.assets.get(&id) {
                        self.events.push(Event::Index {
                            recv_ns,
                            asset: asset.clone(),
                            px,
                            src_ts: server_ts_ms(&m)
                                .0
                                .map_or(recv_ns as f64 / 1e9, |ms| ms as f64 / 1e3),
                        });
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn set(xs: &[&str]) -> BTreeSet<String> {
        xs.iter().map(|s| s.to_string()).collect()
    }

    /// Connected, with markets A and B subscribed as sid 2 and snapshots 1 and 2 received.
    fn session() -> Session {
        let mut s = Session::new(&["BTC".to_string()], 5);
        s.sync(&set(&["A", "B"]));
        assert_eq!(s.commands.len(), 2, "index and book subscription");
        s.commands.clear();
        subscribed(&mut s, 2);
        snapshot(&mut s, 2, 1, "A");
        snapshot(&mut s, 2, 2, "B");
        assert_eq!(s.events.len(), 2);
        s.events.clear();
        s
    }

    fn subscribed(s: &mut Session, sid: i64) {
        let f = json!({"type": "subscribed", "id": 2, "msg": {"channel": "orderbook_delta", "sid": sid}});
        s.on_text(&f.to_string(), 1).unwrap();
    }

    fn snapshot(s: &mut Session, sid: i64, seq: i64, t: &str) {
        let f = json!({"type": "orderbook_snapshot", "sid": sid, "seq": seq, "msg": {"market_ticker": t,
            "yes_dollars_fp": [["0.4000", "10.00"]], "no_dollars_fp": [["0.5000", "20.00"]]}});
        s.on_text(&f.to_string(), 1).unwrap();
    }

    fn delta(s: &mut Session, sid: i64, seq: i64, t: &str, px: &str) -> Result<()> {
        let f = json!({"type": "orderbook_delta", "sid": sid, "seq": seq, "msg": {"market_ticker": t,
            "price_dollars": px, "delta_fp": "1.00", "side": "yes", "ts_ms": 77}});
        s.on_text(&f.to_string(), 5)
    }

    fn cmds(s: &mut Session) -> Vec<(String, Value)> {
        s.commands
            .drain(..)
            .map(|c| {
                let v: Value = serde_json::from_str(&c).unwrap();
                (v["cmd"].as_str().unwrap().to_string(), v["params"].clone())
            })
            .collect()
    }

    #[test]
    fn deltas_become_books_only_when_the_visible_part_changes() {
        let mut s = session();
        s.depth = 1;
        delta(&mut s, 2, 3, "A", "0.4100").unwrap();
        delta(&mut s, 2, 4, "A", "0.1000").unwrap();
        assert_eq!(s.events.len(), 1);
        let Event::Book {
            exch_ms,
            market,
            book,
            ..
        } = &s.events[0]
        else {
            panic!()
        };
        assert_eq!((*exch_ms, market.as_str()), (Some(77), "A"));
        assert_eq!(book.best_bid(Side::Up).unwrap().px, 0.41);
        assert_eq!(book.best_ask(Side::Up).unwrap().px, 0.5);
    }

    #[test]
    fn gap_reports_down_drops_the_old_subscription_and_resubscribes() {
        let mut s = session();
        delta(&mut s, 2, 5, "A", "0.4100").unwrap();
        let flags: Vec<bool> = s
            .events
            .drain(..)
            .map(|e| match e {
                Event::Feed { connected, .. } => connected,
                e => panic!("{e:?}"),
            })
            .collect();
        assert_eq!(flags, [false, true]);
        let c = cmds(&mut s);
        assert_eq!(c[0], ("unsubscribe".into(), json!({"sids": [2]})));
        assert_eq!(c[1].1["market_tickers"], json!(["A", "B"]));
        // Late frames of the old subscription are not applied.
        delta(&mut s, 2, 6, "A", "0.4200").unwrap();
        snapshot(&mut s, 2, 7, "A");
        assert!(s.events.is_empty());
        subscribed(&mut s, 3);
        snapshot(&mut s, 3, 1, "A");
        delta(&mut s, 3, 2, "A", "0.4200").unwrap();
        assert_eq!(s.events.len(), 2);
    }

    #[test]
    fn an_acknowledgement_takes_a_sequence_number() {
        let mut s = session();
        s.sync(&set(&["B", "C"]));
        let c = cmds(&mut s);
        assert_eq!(c[0].1["action"], "add_markets");
        assert_eq!(c[1].1["action"], "delete_markets");
        let ok = |seq: i64| json!({"type": "ok", "id": 9, "sid": 2, "seq": seq}).to_string();
        s.on_text(&ok(3), 1).unwrap();
        delta(&mut s, 2, 4, "B", "0.4100").unwrap();
        assert!(matches!(s.events[..], [Event::Book { .. }]));
        s.events.clear();
        // An acknowledgement that jumps does not hide the lost frames.
        s.on_text(&ok(7), 1).unwrap();
        delta(&mut s, 2, 8, "B", "0.4200").unwrap();
        assert!(matches!(
            s.events[0],
            Event::Feed {
                connected: false,
                ..
            }
        ));
    }

    #[test]
    fn changes_wait_for_the_subscription_id() {
        let mut s = Session::new(&["BTC".to_string()], 5);
        s.sync(&set(&["A"]));
        s.commands.clear();
        s.sync(&set(&["A", "B"]));
        assert!(s.commands.is_empty());
        subscribed(&mut s, 2);
        assert_eq!(cmds(&mut s)[0].1["market_tickers"], json!(["B"]));
    }

    #[test]
    fn only_a_failed_removal_is_harmless() {
        let mut s = session();
        s.sync(&set(&["A"]));
        let id = s.cmd_id;
        let err = |id: i64| {
            json!({"type": "error", "id": id, "msg": {"code": 1, "msg": "x"}}).to_string()
        };
        assert!(s.on_text(&err(id), 1).is_ok());
        assert!(s.on_text(&err(1), 1).is_err());
        assert!(delta(&mut s, 2, 3, "A", "not a price").is_err());
    }

    #[test]
    fn index_ticks_carry_the_source_time() {
        let mut s = session();
        let f = json!({"type": "cfbenchmarks_value_5hz", "sid": 1, "seq": 4, "msg": {"index_id": "BRTI",
            "value_usd": "82848.07000000", "source_ts_ms": 1792641600200i64}});
        s.on_text(&f.to_string(), 9).unwrap();
        assert_eq!(
            s.events,
            [Event::Index {
                recv_ns: 9,
                asset: "BTC".into(),
                px: 82848.07,
                src_ts: 1792641600.2
            }]
        );
    }

    #[test]
    fn discovery_speeds_up_around_open_and_close() {
        let every = Duration::from_secs(20);
        let m = |strike: Option<f64>| {
            let mk = Market {
                ticker: "A".into(),
                coin: "BTC".into(),
                strike,
                open_ts: 900.0,
                close_ts: 1800.0,
            };
            BTreeMap::from([("A".to_string(), meta_of(&mk))])
        };
        let s =
            |k: &BTreeMap<String, MarketMeta>, now: f64| next_round(k, now, every).as_secs_f64();
        assert_eq!(s(&BTreeMap::new(), 0.0), 20.0);
        assert_eq!(s(&m(Some(1.0)), 1000.0), 20.0);
        assert_eq!(s(&m(None), 901.0), 1.0, "strike pending");
        assert_eq!(s(&m(Some(1.0)), 1790.0), 10.5, "just after the close");
        assert_eq!(s(&m(Some(1.0)), 1801.0), 2.0, "result pending");
        assert_eq!(s(&m(Some(1.0)), 1900.0), 20.0);
    }
}

//! Public market data as a stream of `market::Event`.
//!
//! [`run`] keeps the current and the next market of every asset subscribed, follows them through the
//! rollover, and reports the official result of each one after its close. No key is needed, except for the
//! settlement index (see [`IndexSource`]).

use crate::book::{Applied, TokenBook};
use crate::creds::ApiCreds;
use crate::rest::{slug, Gamma, GAMMA_URL};
use crate::{index, now_ns, num, Interval};
use futures_util::{SinkExt, StreamExt};
use kalshi_core::backoff::Backoff;
use kalshi_core::{spot, ws};
use market::{Event, MarketMeta};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

pub const BOOK_WS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

/// The server answers every ping, so silence longer than this means a dead connection.
const PING_EVERY: Duration = Duration::from_secs(5);
const STALE: Duration = Duration::from_secs(15);
/// A book crosses for a moment when the two halves of a change arrive separately. If it stays crossed,
/// something was lost.
const CROSSED_MAX: Duration = Duration::from_secs(2);
/// A busy book changes hundreds of times a second. Decisions are made once a second, so changes closer
/// together than this are merged into one event.
const FLUSH: Duration = Duration::from_millis(50);
/// Under load the server, or a slow line, delivers changes seconds late. Such a book shows prices that are
/// gone, so it is hidden until the stream has caught up.
const LATE_MAX_MS: i64 = 2000;
/// Stop asking for a result that has not come this long after the close.
const RESULT_MAX_S: i64 = 6 * 3600;

/// Where `Event::Index` comes from.
#[derive(Debug, Clone)]
pub enum IndexSource {
    /// The stream the markets settle on.
    Settlement {
        url: String,
        api: ApiCreds,
        chainlink_key: String,
    },
    /// Last trade on a public spot exchange, no key needed. Good for paper trading, not for money: it can
    /// differ from the settlement index by more than the distance to the strike. Published strikes are
    /// withheld in this mode, so that the strategy derives them from the same source and a constant
    /// difference cancels out.
    Spot { url: String },
}

#[derive(Debug, Clone)]
pub struct Config {
    pub gamma_url: String,
    pub book_ws: String,
    pub index: IndexSource,
    /// Pause between two discovery rounds.
    pub poll: Duration,
}

impl Config {
    pub fn new(index: IndexSource) -> Self {
        Config {
            gamma_url: GAMMA_URL.into(),
            book_ws: BOOK_WS.into(),
            index,
            poll: Duration::from_secs(2),
        }
    }
    /// Everything keyless.
    pub fn public() -> Self {
        Self::new(IndexSource::Spot {
            url: spot::COINBASE_WS.into(),
        })
    }
}

/// Markets to follow. Discovery adds and removes them; the book task keeps their tick size current.
type Markets = watch::Sender<BTreeMap<String, MarketMeta>>;

/// Runs until the receiver is dropped. Network trouble is retried forever; an error means a refused
/// credential or a setting that cannot work.
pub async fn run(
    cfg: Config,
    assets: Vec<String>,
    interval: Interval,
    tx: mpsc::Sender<Event>,
) -> Result<(), String> {
    if assets.is_empty() {
        return Err("no assets given".into());
    }
    let assets: Vec<String> = assets.iter().map(|a| a.to_uppercase()).collect();
    let markets: Markets = watch::channel(BTreeMap::new()).0;
    let index = async {
        match &cfg.index {
            IndexSource::Settlement {
                url,
                api,
                chainlink_key,
            } => index::run(&assets, url, api, chainlink_key, tx.clone()).await,
            IndexSource::Spot { url } => spot::run(&assets, url, tx.clone())
                .await
                .map_err(|e| format!("{e:#}")),
        }
    };
    tokio::select! {
        _ = tx.closed() => Ok(()),
        r = index => r,
        _ = discovery(&cfg, &assets, interval, &markets, &tx, wall_s) => Ok(()),
        _ = books(&cfg, &markets, &tx) => Ok(()),
    }
}

fn wall_s() -> i64 {
    now_ns() / 1_000_000_000
}

async fn discovery(
    cfg: &Config,
    assets: &[String],
    interval: Interval,
    markets: &Markets,
    tx: &mpsc::Sender<Event>,
    clock: impl Fn() -> i64,
) {
    let gamma = Gamma::new(&cfg.gamma_url);
    let publish_strike = matches!(cfg.index, IndexSource::Settlement { .. });
    // Closed markets that still lack an official result, by close time.
    let mut unsettled: BTreeMap<String, i64> = BTreeMap::new();
    loop {
        let now = clock();
        if markets.borrow().values().any(|m| m.close_ts <= now) {
            markets.send_modify(|all| all.retain(|_, m| m.close_ts > now));
        }
        let open = now.div_euclid(interval.secs()) * interval.secs();
        for asset in assets {
            for open_ts in [open, open + interval.secs()] {
                let id = slug(asset, interval, open_ts);
                // The strike is published some twenty seconds after the open.
                let complete = match markets.borrow().get(&id) {
                    Some(m) => m.strike.is_some() || !publish_strike || now < m.open_ts,
                    None => false,
                };
                if complete {
                    continue;
                }
                match gamma.market(&id).await {
                    Ok(Some(found)) => {
                        let mut changed = None;
                        markets.send_modify(|all| {
                            let known = all.contains_key(&id);
                            let m = all.entry(id.clone()).or_insert(found.meta.clone());
                            m.strike = found.meta.strike.filter(|_| publish_strike);
                            if !known || m.strike.is_some() {
                                changed = Some(m.clone());
                            }
                        });
                        unsettled.insert(id, open_ts + interval.secs());
                        if let Some(meta) = changed {
                            let recv_ns = now_ns();
                            let _ = tx.send(Event::Market { recv_ns, meta }).await;
                        }
                    }
                    Ok(None) => {}
                    Err(e) => tracing::warn!("market lookup failed: {e}"),
                }
            }
        }
        let closed: Vec<String> = unsettled
            .iter()
            .filter(|(_, close)| **close < now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in closed {
            match gamma.market(&id).await {
                Ok(Some(m)) if m.up_payout.is_some() => {
                    unsettled.remove(&id);
                    match m.result() {
                        Some(result) => {
                            let _ = tx
                                .send(Event::Settled {
                                    recv_ns: now_ns(),
                                    market: id,
                                    result,
                                })
                                .await;
                        }
                        None => tracing::warn!("{id} resolved without a winner"),
                    }
                }
                Ok(_) if now - unsettled[&id] > RESULT_MAX_S => {
                    tracing::warn!("no official result for {id}, giving up");
                    unsettled.remove(&id);
                }
                Ok(_) => {}
                Err(e) => tracing::warn!("result lookup failed: {e}"),
            }
        }
        tokio::time::sleep(cfg.poll).await;
    }
}

async fn books(cfg: &Config, markets: &Markets, tx: &mpsc::Sender<Event>) {
    let mut backoff = Backoff::new(0.5, 15.0, 30.0);
    let mut rx = markets.subscribe();
    loop {
        // The server drops a connection that subscribes to nothing.
        let _ = rx.wait_for(|all| !all.is_empty()).await;
        let started = Instant::now();
        let why = book_session(cfg, markets, tx).await;
        let _ = tx
            .send(Event::Feed {
                recv_ns: now_ns(),
                connected: false,
                detail: why.clone(),
            })
            .await;
        let wait = backoff.next(started.elapsed().as_secs_f64());
        tracing::warn!("order books down, retrying in {wait:.1} s: {why}");
        tokio::time::sleep(Duration::from_secs_f64(wait)).await;
    }
}

struct Followed {
    market: String,
    book: TokenBook,
    /// What the consumer last saw. Empty at the start of a connection, like the consumer's own state.
    sent: market::Book,
    dirty: bool,
    crossed_since: Option<Instant>,
    late: bool,
}

/// One connection. Returns why it ended.
async fn book_session(cfg: &Config, markets: &Markets, tx: &mpsc::Sender<Event>) -> String {
    let mut sock = match ws::connect_public(&cfg.book_ws, Duration::from_secs(10)).await {
        Ok(s) => s,
        Err(e) => return format!("{e:#}"),
    };
    let mut rx = markets.subscribe();
    rx.mark_changed();
    // By Up token.
    let mut books: HashMap<String, Followed> = HashMap::new();
    let mut first = true;
    let mut ping = tokio::time::interval(PING_EVERY);
    let mut flush = tokio::time::interval(FLUSH);
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut heard = Instant::now();
    loop {
        let mut send = Vec::new();
        tokio::select! {
            _ = rx.changed() => {
                let want: HashMap<String, String> = rx
                    .borrow_and_update()
                    .values()
                    .map(|m| (m.up_token.clone(), m.id.clone()))
                    .collect();
                let gone: Vec<String> =
                    books.keys().filter(|t| !want.contains_key(*t)).cloned().collect();
                let new: Vec<String> =
                    want.keys().filter(|t| !books.contains_key(*t)).cloned().collect();
                books.retain(|t, _| want.contains_key(t));
                for (token, market) in want {
                    books.entry(token).or_insert(Followed {
                        market,
                        book: TokenBook::default(),
                        sent: market::Book::default(),
                        dirty: false,
                        crossed_since: None,
                        late: false,
                    });
                }
                if !new.is_empty() {
                    send.push(if first {
                        json!({"type": "market", "assets_ids": new})
                    } else {
                        json!({"operation": "subscribe", "assets_ids": new})
                    });
                    if first {
                        let _ = tx.send(Event::Feed {
                            recv_ns: now_ns(),
                            connected: true,
                            detail: "order books".into(),
                        }).await;
                    }
                    first = false;
                }
                if !gone.is_empty() {
                    send.push(json!({"operation": "unsubscribe", "assets_ids": gone}));
                }
            }
            _ = ping.tick() => {
                if heard.elapsed() > STALE {
                    return "no data".into();
                }
                if let Err(e) = sock.send(Message::Text("PING".into())).await {
                    return e.to_string();
                }
            }
            _ = flush.tick() => {
                for f in books.values_mut().filter(|f| f.dirty) {
                    f.dirty = false;
                    // Most changes are far from the top.
                    let view = if f.late { market::Book::default() } else { f.book.view() };
                    if f.sent != view {
                        f.sent = view.clone();
                        let _ = tx.send(Event::Book {
                            recv_ns: now_ns(),
                            exch_ms: Some(f.book.exch_ms),
                            market: f.market.clone(),
                            book: view,
                        }).await;
                    }
                }
            }
            frame = sock.next() => {
                let text = match frame {
                    None => return "connection closed".into(),
                    Some(Err(e)) => return e.to_string(),
                    Some(Ok(Message::Text(t))) => t,
                    Some(Ok(Message::Close(f))) => {
                        return format!("server closed the connection: {f:?}");
                    }
                    Some(Ok(_)) => continue,
                };
                // PONG and other plain-text notices.
                let Ok(v) = serde_json::from_str::<Value>(text.as_str()) else { continue };
                // Only book messages count: a server that still answers pings can have stopped sending data.
                heard = Instant::now();
                // The first answer is a list of snapshots, everything after it single messages.
                let one = std::slice::from_ref(&v);
                for msg in v.as_array().map_or(one, Vec::as_slice) {
                    for token in on_message(msg, &mut books, markets, tx).await {
                        tracing::warn!("order book of {} lost sync, resubscribing", books[&token].market);
                        send.push(json!({"operation": "unsubscribe", "assets_ids": [&token]}));
                        send.push(json!({"operation": "subscribe", "assets_ids": [&token]}));
                    }
                }
            }
        }
        for frame in send {
            if let Err(e) = sock.send(Message::Text(frame.to_string().into())).await {
                return e.to_string();
            }
        }
    }
}

/// Applies one message. Returns the tokens whose book needs a new snapshot.
async fn on_message(
    msg: &Value,
    books: &mut HashMap<String, Followed>,
    markets: &Markets,
    tx: &mpsc::Sender<Event>,
) -> Vec<String> {
    let kind = msg["event_type"].as_str().unwrap_or("");
    let tokens: Vec<String> = if kind == "price_change" {
        let entries = msg["price_changes"].as_array().into_iter().flatten();
        let mut t: Vec<String> = entries
            .filter_map(|e| e["asset_id"].as_str().map(str::to_string))
            .collect();
        t.sort_unstable();
        t.dedup();
        t
    } else {
        msg["asset_id"]
            .as_str()
            .into_iter()
            .map(str::to_string)
            .collect()
    };
    let mut resync = Vec::new();
    for token in tokens {
        let Some(f) = books.get_mut(&token) else {
            continue;
        };
        let mut applied = Applied::Ignored;
        let mut tick = None;
        match kind {
            "book" => {
                applied = f.book.snapshot(msg);
                tick = num(&msg["tick_size"]);
            }
            "price_change" => {
                applied = f.book.changes(&token, msg);
                // Only changes are stamped when they are sent. A snapshot carries the time of its last change.
                let sent_ms = num(&msg["timestamp"]).unwrap_or(0.0) as i64;
                let delay = now_ns() / 1_000_000 - sent_ms;
                let late = delay > LATE_MAX_MS;
                if late && !f.late {
                    tracing::warn!(
                        "order book of {} is {delay} ms late, hiding it (is the local clock right?)",
                        f.market
                    );
                }
                f.late = late;
            }
            "tick_size_change" => tick = num(&msg["new_tick_size"]),
            _ => {}
        }
        if let Some(meta) = tick.and_then(|t| set_tick(markets, &f.market, t)) {
            let recv_ns = now_ns();
            let _ = tx.send(Event::Market { recv_ns, meta }).await;
        }
        if f.book.crossed() {
            let since = *f.crossed_since.get_or_insert_with(Instant::now);
            if since.elapsed() > CROSSED_MAX && applied == Applied::Ok {
                f.book.invalidate();
                applied = Applied::Resync;
            }
        } else {
            f.crossed_since = None;
        }
        f.dirty |= applied != Applied::Ignored;
        if applied == Applied::Resync {
            f.crossed_since = None;
            resync.push(token);
        }
    }
    resync
}

/// The updated market if the tick really changed.
fn set_tick(markets: &Markets, id: &str, tick: f64) -> Option<MarketMeta> {
    let mut changed = None;
    markets.send_if_modified(|all| {
        if let Some(m) = all.get_mut(id).filter(|m| tick > 0.0 && m.tick != tick) {
            m.tick = tick;
            changed = Some(m.clone());
        }
        // Nobody has to resubscribe for this.
        false
    });
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake;
    use market::Side;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    const OPEN: i64 = 1_700_001_000;

    /// Serves any up/down slug. Strike from the open on, result `Up` from 30 s after the close on.
    async fn fake_gamma(clock: Arc<AtomicI64>) -> String {
        fake::serve(move |r| {
            let now = clock.load(Ordering::SeqCst);
            async move {
                let slug = r.path.rsplit('/').next()?.split('?').next()?.to_string();
                let open: i64 = slug.rsplit('-').next()?.parse().ok()?;
                let close = open + 900;
                let end = chrono::DateTime::from_timestamp(close, 0)?.to_rfc3339();
                let done = now >= close + 30;
                let mut v = json!({
                    "slug": slug, "version": "v2", "conditionId": format!("0x{open}"), "endDate": end,
                    "outcomes": ["Up", "Down"], "outcomePrices": ["0.5", "0.5"],
                    "positionIds": [format!("{open}0"), format!("{open}1")],
                    "orderPriceMinTickSize": 0.01, "orderMinSize": 5, "negRisk": false,
                    "feeSchedule": {"rate": 0.05, "exponent": 1}, "resolutionStatus": "active",
                });
                if now >= open {
                    v["events"] = json!([{"eventMetadata": {"priceToBeat": 100.5}}]);
                }
                if done {
                    v["resolutionStatus"] = "resolved".into();
                    v["outcomePrices"] = json!(["1", "0"]);
                }
                Some((200, v.to_string()))
            }
        })
        .await
    }

    fn config(gamma_url: String, book_ws: String, settlement: bool) -> Config {
        let index = if settlement {
            IndexSource::Settlement {
                url: String::new(),
                api: ApiCreds {
                    key: String::new(),
                    secret: String::new(),
                    passphrase: String::new(),
                },
                chainlink_key: String::new(),
            }
        } else {
            IndexSource::Spot { url: String::new() }
        };
        Config {
            gamma_url,
            book_ws,
            poll: Duration::from_millis(5),
            ..Config::new(index)
        }
    }

    async fn next(rx: &mut mpsc::Receiver<Event>) -> Event {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("no event")
            .unwrap()
    }

    #[tokio::test]
    async fn discovery_follows_a_market_from_listing_to_result() {
        let clock = Arc::new(AtomicI64::new(OPEN - 10));
        let cfg = config(fake_gamma(clock.clone()).await, String::new(), true);
        let markets: Markets = watch::channel(BTreeMap::new()).0;
        let (tx, mut rx) = mpsc::channel(64);
        let assets = ["BTC".to_string()];
        let c = clock.clone();
        let script = async {
            let id = format!("btc-updown-15m-{OPEN}");
            let strike_of = |e: Event, want: i64| match e {
                Event::Market { meta, .. } => {
                    assert_eq!(meta.open_ts, want);
                    meta.strike
                }
                e => panic!("{e:?}"),
            };
            assert!(strike_of(next(&mut rx).await, OPEN - 900).is_some());
            assert_eq!(strike_of(next(&mut rx).await, OPEN), None);
            clock.store(OPEN + 1, Ordering::SeqCst);
            assert_eq!(strike_of(next(&mut rx).await, OPEN), Some(100.5));
            assert_eq!(strike_of(next(&mut rx).await, OPEN + 900), None);
            clock.store(OPEN + 931, Ordering::SeqCst);
            loop {
                match next(&mut rx).await {
                    Event::Settled { market, result, .. } if market == id => {
                        assert_eq!(result, Side::Up);
                        assert!(
                            !markets.borrow().contains_key(&id),
                            "closed, so no longer followed"
                        );
                        break;
                    }
                    _ => {}
                }
            }
        };
        tokio::select! {
            _ = discovery(&cfg, &assets, Interval::M15, &markets, &tx, move || c.load(Ordering::SeqCst)) => {}
            _ = script => {}
        }
    }

    #[tokio::test]
    async fn spot_index_hides_the_published_strike() {
        let clock = Arc::new(AtomicI64::new(OPEN + 5));
        let cfg = config(fake_gamma(clock).await, String::new(), false);
        let markets: Markets = watch::channel(BTreeMap::new()).0;
        let (tx, mut rx) = mpsc::channel(64);
        let assets = ["BTC".to_string()];
        tokio::select! {
            _ = discovery(&cfg, &assets, Interval::M15, &markets, &tx, || OPEN + 5) => {}
            e = next(&mut rx) => match e {
                Event::Market { meta, .. } => assert_eq!(meta.strike, None),
                e => panic!("{e:?}"),
            }
        }
    }

    #[tokio::test]
    async fn books_survive_a_gap_a_tick_change_and_a_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let cfg = config(String::new(), url, false);
        let markets: Markets = watch::channel(BTreeMap::new()).0;
        let meta = |open: i64| {
            let slug = format!("btc-updown-15m-{open}");
            MarketMeta {
                venue: market::Venue::Polymarket,
                id: slug,
                asset: "BTC".into(),
                open_ts: open,
                close_ts: open + 900,
                strike: None,
                up_token: format!("{open}0"),
                down_token: format!("{open}1"),
                condition_id: "0x1".into(),
                neg_risk: false,
                tick: 0.01,
                min_shares: 5.0,
                fee_rate: 0.05,
            }
        };
        let (a, b) = (meta(OPEN), meta(OPEN + 900));
        let (id, token, token_b) = (a.id.clone(), a.up_token.clone(), b.up_token.clone());
        markets.send_modify(|m| {
            m.insert(a.id.clone(), a);
        });
        let (tx, mut rx) = mpsc::channel(64);

        let snap = move |token: &str, bid: &str| {
            json!({"event_type": "book", "asset_id": token, "timestamp": "10", "tick_size": "0.01",
                   "bids": [{"price": bid, "size": "5"}], "asks": [{"price": "0.6", "size": "5"}]})
        };
        let bid_of = |e: Event, want: &str| match e {
            Event::Book { market, book, .. } => {
                assert_eq!(market, want);
                book.best_bid(Side::Up).map(|l| l.px)
            }
            e => panic!("{e:?}"),
        };
        let script = async {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            // Frames the client sends, without its pings.
            macro_rules! heard {
                () => {
                    loop {
                        let m = ws.next().await.unwrap().unwrap().into_text().unwrap();
                        if m.as_str() != "PING" {
                            break serde_json::from_str::<Value>(m.as_str()).unwrap();
                        }
                    }
                };
            }
            macro_rules! say {
                ($v:expr) => {
                    ws.send(Message::Text($v.to_string().into())).await.unwrap()
                };
            }
            assert_eq!(heard!(), json!({"type": "market", "assets_ids": [token]}));
            assert!(matches!(
                next(&mut rx).await,
                Event::Feed {
                    connected: true,
                    ..
                }
            ));
            say!(json!([snap(&token, "0.5")]));
            say!("PONG");
            assert_eq!(bid_of(next(&mut rx).await, &id), Some(0.5));

            let now_ms = now_ns() / 1_000_000;
            let change_at = |sent_ms: i64, seq: u64, px: &str| {
                json!({"event_type": "price_change", "timestamp": sent_ms, "price_changes": [
                    {"asset_id": token, "price": px, "size": "1", "side": "BUY", "epoch": "e", "seq": seq}]})
            };
            let change = |seq: u64, px: &str| change_at(now_ms, seq, px);
            say!(change(6, "0.505"));
            assert_eq!(bid_of(next(&mut rx).await, &id), Some(0.505));
            say!(change_at(now_ms - 5000, 7, "0.51"));
            assert_eq!(
                bid_of(next(&mut rx).await, &id),
                None,
                "a late book is hidden"
            );
            say!(change(8, "0.51"));
            assert_eq!(bid_of(next(&mut rx).await, &id), Some(0.51));
            say!(
                json!({"event_type": "tick_size_change", "asset_id": token, "new_tick_size": "0.001"})
            );
            match next(&mut rx).await {
                Event::Market { meta, .. } => assert_eq!(meta.tick, 0.001),
                e => panic!("{e:?}"),
            }

            say!(change(10, "0.52"));
            assert_eq!(
                bid_of(next(&mut rx).await, &id),
                None,
                "a book with a gap is hidden"
            );
            assert_eq!(heard!()["operation"], "unsubscribe");
            assert_eq!(heard!()["operation"], "subscribe");
            say!(snap(&token, "0.53"));
            match next(&mut rx).await {
                // The snapshot repeats the old tick size.
                Event::Market { .. } => {}
                e => panic!("{e:?}"),
            }
            assert_eq!(bid_of(next(&mut rx).await, &id), Some(0.53));

            // Rollover.
            markets.send_modify(|m| {
                m.clear();
                m.insert(b.id.clone(), b.clone());
            });
            let new = heard!();
            assert_eq!(
                (&new["operation"], &new["assets_ids"][0]),
                (&json!("subscribe"), &json!(token_b))
            );
            let old = heard!();
            assert_eq!(
                (&old["operation"], &old["assets_ids"][0]),
                (&json!("unsubscribe"), &json!(token))
            );

            drop(ws);
            assert!(matches!(
                next(&mut rx).await,
                Event::Feed {
                    connected: false,
                    ..
                }
            ));
            let (sock, _) = listener.accept().await.unwrap();
            ws = accept_async(sock).await.unwrap();
            let m = ws.next().await.unwrap().unwrap();
            assert!(m.into_text().unwrap().contains(token_b.as_str()));
            assert!(matches!(
                next(&mut rx).await,
                Event::Feed {
                    connected: true,
                    ..
                }
            ));
            say!(json!([snap(&token_b, "0.4")]));
            assert_eq!(bid_of(next(&mut rx).await, &b.id), Some(0.4));
        };
        tokio::select! {
            _ = books(&cfg, &markets, &tx) => {}
            r = tokio::time::timeout(Duration::from_secs(20), script) => r.expect("script stalled"),
        }
    }
}

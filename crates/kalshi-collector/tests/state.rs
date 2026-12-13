//! Recorder state machine with injected frames, no network.

use flate2::read::MultiGzDecoder;
use kalshi_collector::collector::{Collector, LastTrade, Opts};
use kalshi_core::market::Market;
use kalshi_core::{wall_ns, wall_s};
use serde_json::{json, Value};
use std::io::Read;
use std::path::{Path, PathBuf};

struct Tmp(PathBuf);
impl Tmp {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("kalshi-state-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Tmp(p)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make(d: &Tmp, f: impl FnOnce(&mut Opts)) -> Collector {
    let mut o = Opts {
        data_dir: d.0.clone(),
        flush_s: 0.0,
        index_channels: vec![],
        ..Opts::default()
    };
    f(&mut o);
    Collector::new(o, "demo")
}

fn mk(t: &str, coin: &str, close: f64) -> Market {
    Market {
        ticker: t.into(),
        coin: coin.into(),
        strike: Some(60000.0),
        open_ts: close - 900.0,
        close_ts: close,
    }
}

/// Take the queued commands and acknowledge every subscribe with the next sid, as the exchange does.
fn pump(c: &mut Collector, next_sid: &mut i64) -> Vec<Value> {
    let mut sent = Vec::new();
    while let Some(s) = c.outbox.pop_front() {
        let m: Value = serde_json::from_str(&s).unwrap();
        if m["cmd"] == "subscribe" {
            *next_sid += 1;
            let r = json!({"id": m["id"], "type": "subscribed", "msg": {"channel": m["params"]["channels"][0], "sid": *next_sid}});
            c.handle_text(&r.to_string(), wall_ns());
        }
        sent.push(m);
    }
    sent
}

fn names(sent: &[Value]) -> Vec<&str> {
    sent.iter().map(|m| m["cmd"].as_str().unwrap()).collect()
}

/// Connected, market T (BTC) closing in `close_in` seconds, subscriptions acknowledged.
fn connected(d: &Tmp, close_in: f64, f: impl FnOnce(&mut Opts)) -> (Collector, i64) {
    let mut c = make(d, f);
    let now = wall_s();
    c.on_connected(now);
    c.update_markets(vec![mk("T", "BTC", now + close_in)], now);
    let mut sid = 0;
    pump(&mut c, &mut sid);
    (c, sid)
}

fn snapshot(sid: i64, seq: i64, t: &str, yes: (f64, f64), no: (f64, f64)) -> String {
    let f = |(p, q): (f64, f64)| json!([[format!("{p:.4}"), format!("{q:.2}")]]);
    json!({"type": "orderbook_snapshot", "sid": sid, "seq": seq, "msg": {"market_ticker": t, "yes_dollars_fp": f(yes), "no_dollars_fp": f(no)}})
        .to_string()
}

fn delta(sid: i64, seq: i64, t: &str, p: f64, d: f64) -> String {
    json!({"type": "orderbook_delta", "sid": sid, "seq": seq,
           "msg": {"market_ticker": t, "price_dollars": format!("{p:.4}"), "delta_fp": format!("{d:.2}"), "side": "yes"}})
    .to_string()
}

fn trade(t: &str) -> String {
    json!({"type": "trade", "sid": 77, "msg": {"market_ticker": t, "yes_price_dollars": "0.9300", "count_fp": "5.00", "taker_side": "yes"}})
        .to_string()
}

fn read_gz(p: &Path) -> Vec<Value> {
    let mut s = String::new();
    MultiGzDecoder::new(std::fs::File::open(p).unwrap())
        .read_to_string(&mut s)
        .unwrap();
    s.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Every recorded raw frame, with the file it is in.
fn raw(d: &Tmp) -> Vec<(PathBuf, Value)> {
    let mut out = Vec::new();
    for day in std::fs::read_dir(&d.0).unwrap().flatten() {
        if day.path().is_dir() {
            for f in std::fs::read_dir(day.path()).unwrap().flatten() {
                out.extend(read_gz(&f.path()).into_iter().map(|v| (f.path(), v)));
            }
        }
    }
    out
}

#[test]
fn new_markets_join_existing_subscriptions() {
    let d = Tmp::new("sync");
    let mut c = make(&d, |_| {});
    let now = wall_s();
    c.on_connected(now);
    let mut sid = 0;
    c.update_markets(vec![mk("A", "BTC", now + 600.0)], now);
    let sent = pump(&mut c, &mut sid);
    let mut chans: Vec<&str> = sent
        .iter()
        .map(|m| m["params"]["channels"][0].as_str().unwrap())
        .collect();
    chans.sort();
    assert_eq!(chans, ["orderbook_delta", "ticker", "trade"]);
    assert!(sent
        .iter()
        .all(|m| m["params"]["market_tickers"] == json!(["A"])));
    c.update_markets(vec![mk("B", "ETH", now + 600.0)], now);
    let sent = pump(&mut c, &mut sid);
    assert_eq!(names(&sent), ["update_subscription"; 3]);
    assert!(sent
        .iter()
        .all(|m| m["params"]["action"] == "add_markets"
            && m["params"]["market_tickers"] == json!(["B"])));
    // After close plus linger nothing is wanted any more.
    c.update_markets(vec![], now + 700.0);
    let sent = pump(&mut c, &mut sid);
    assert_eq!(names(&sent), ["unsubscribe"; 3]);
    assert!(c.subs.subscribed.is_empty());
}

#[test]
fn last_seconds_limits_books_and_market_frames() {
    let d = Tmp::new("window");
    let mut c = make(&d, |o| o.last_seconds = 300.0);
    let now = wall_s();
    c.on_connected(now);
    let mut sid = 0;
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    let sent = pump(&mut c, &mut sid);
    assert!(sent
        .iter()
        .all(|m| m["params"]["channels"][0] != "orderbook_delta"));
    c.handle_text(&trade("T"), wall_ns());
    assert_eq!(c.raw_dropped_window, 1);
    assert_eq!(c.last_trade["T"].px, Some(0.93), "still tracked");
    c.tick(now + 301.0);
    let sent = pump(&mut c, &mut sid);
    assert_eq!(
        sent[0]["params"],
        json!({"channels": ["orderbook_delta"], "market_tickers": ["T"]})
    );
    c.handle_text(&trade("T"), ((now + 301.0) * 1e9) as i64);
    assert_eq!(c.raw_dropped_window, 1);
    // The book goes five seconds after the close, trades stay for thirty.
    c.tick(now + 606.0);
    let sent = pump(&mut c, &mut sid);
    assert_eq!(names(&sent), ["unsubscribe"]);
    assert!(c.subs.subscribed.contains("T"));
    c.shutdown(now);
}

#[test]
fn a_gap_invalidates_the_book_and_resubscribes() {
    let d = Tmp::new("gap");
    let (mut c, mut next) = connected(&d, 600.0, |_| {});
    let sid = c.channel_sid["orderbook_delta"];
    c.handle_text(&snapshot(sid, 1, "T", (0.5, 10.0), (0.4, 10.0)), wall_ns());
    c.handle_text(&delta(sid, 2, "T", 0.51, 3.0), wall_ns());
    assert_eq!(c.books["T"].l1().yes_bid, Some(0.51));
    c.handle_text(&delta(sid, 4, "T", 0.52, 3.0), wall_ns());
    assert_eq!(c.seq_gaps, 1);
    assert!(!c.books["T"].valid);
    let sent = pump(&mut c, &mut next);
    assert_eq!(names(&sent), ["unsubscribe", "subscribe"]);
    assert_eq!(sent[0]["params"]["sids"], json!([sid]));
    let new = c.channel_sid["orderbook_delta"];
    assert_ne!(new, sid);
    c.handle_text(&snapshot(new, 1, "T", (0.6, 1.0), (0.3, 1.0)), wall_ns());
    assert!(c.books["T"].valid);
    // A second gap right away: the book is invalid at once, but the resync waits for the minimum interval.
    c.handle_text(&delta(new, 5, "T", 0.6, 1.0), wall_ns());
    assert_eq!((c.seq_gaps, c.resyncs, c.resync_pending), (2, 1, true));
    assert!(!c.books["T"].valid);
    assert!(pump(&mut c, &mut next).is_empty());
    c.shutdown(wall_s());
    assert!(
        raw(&d).iter().any(|(_, r)| r["msg"]["seq"] == 4),
        "the frame that revealed the gap is recorded"
    );
}

#[test]
fn an_acknowledgement_takes_a_sequence_number() {
    let d = Tmp::new("ack");
    let (mut c, _) = connected(&d, 600.0, |_| {});
    let sid = c.channel_sid["orderbook_delta"];
    c.handle_text(&snapshot(sid, 1, "T", (0.5, 10.0), (0.4, 10.0)), wall_ns());
    let ok = |seq: i64| json!({"type": "ok", "id": 999, "sid": sid, "seq": seq}).to_string();
    c.handle_text(&ok(2), wall_ns());
    c.handle_text(&delta(sid, 3, "T", 0.52, 3.0), wall_ns());
    assert_eq!(c.seq_gaps, 0);
    // An acknowledgement that jumps does not hide the frames lost before it.
    c.handle_text(&ok(7), wall_ns());
    c.handle_text(&delta(sid, 8, "T", 0.53, 3.0), wall_ns());
    assert_eq!(c.seq_gaps, 1);
}

#[test]
fn rejected_commands_back_off_or_start_over() {
    let d = Tmp::new("reject");
    let mut c = make(&d, |_| {});
    let now = wall_s();
    c.on_connected(now);
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    let reject = |c: &mut Collector, id: &Value| {
        let e = json!({"id": id, "type": "error", "msg": {"code": 26, "msg": "too many markets"}});
        c.handle_text(&e.to_string(), wall_ns());
    };
    let first: Vec<Value> = c
        .outbox
        .drain(..)
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    for m in &first {
        reject(&mut c, &m["id"]);
    }
    assert!(c.errors.back().unwrap().contains("too many markets"));
    c.tick(now);
    assert!(c.outbox.is_empty(), "no retry within 30 seconds");

    let (mut c, mut next) = connected(&d, 600.0, |_| {});
    c.update_markets(vec![mk("U", "ETH", now + 600.0)], now);
    let sent = pump(&mut c, &mut next);
    let book_update = sent
        .iter()
        .find(|m| m["params"]["sids"][0] == c.channel_sid["orderbook_delta"])
        .unwrap();
    reject(&mut c, &book_update["id"]);
    c.tick(now);
    let sent = pump(&mut c, &mut next);
    assert_eq!(names(&sent), ["unsubscribe", "subscribe"]);
    assert_eq!(sent[1]["params"]["market_tickers"], json!(["T", "U"]));
}

#[test]
fn snapshot_row() {
    let d = Tmp::new("row");
    let mut c = make(&d, |_| {});
    let now = 1_800_000_000.0;
    c.subs
        .update_from_rest(vec![mk("T", "BTC", now + 60.0)], now);
    c.subs.subscribed.insert("T".into());
    let mut b = kalshi_core::book::Book::new("T");
    let s: Value = serde_json::from_str(&snapshot(1, 7, "T", (0.93, 50.0), (0.05, 40.0))).unwrap();
    b.apply_snapshot(&s["msg"], Some(7), Some(((now - 0.25) * 1e9) as i64));
    c.books.insert("T".into(), b);
    for i in 0..60 {
        let (t, v) = (now - 59.5 + i as f64, 60000.0 + i as f64);
        let ms = Some((t * 1000.0) as i64);
        c.index
            .update("cfbenchmarks_value", "BRTI", v, None, ms, now - 0.1);
    }
    c.last_trade.insert(
        "T".into(),
        LastTrade {
            px: Some(0.9),
            side: Some("no".into()),
            recv_ns: ((now - 2.0) * 1e9) as i64,
        },
    );
    let r = serde_json::to_value(&c.snapshot_rows(now)[0]).unwrap();
    let want = json!({"ts": now, "ticker": "T", "coin": "BTC", "close_ts": now + 60.0, "trem": 60.0,
        "strike": 60000.0, "index_px": 60059.0, "index_age_ms": 100, "index_avg60": 60029.5,
        "index_avg60_src": "local_cfbenchmarks_value", "yes_bid": 0.93, "yes_bid_sz": 50.0,
        "yes_ask": 0.95, "yes_ask_sz": 40.0, "yes_bid_depth5": 50.0, "yes_ask_depth5": 40.0,
        "book_valid": true, "book_age_ms": 250, "seq": 7, "last_trade_px": 0.9,
        "last_trade_side": "no", "last_trade_age_ms": 2000});
    assert_eq!(r, want);
    c.books.clear();
    let r = &c.snapshot_rows(now)[0];
    assert!(!r.book_valid && r.yes_bid.is_none() && r.yes_bid_depth5.is_none());
}

#[test]
fn raw_frames_are_kept_unchanged_in_hourly_files() {
    let d = Tmp::new("raw");
    let (mut c, _) = connected(&d, 100.0, |_| {});
    let index = r#"{"type":"cfbenchmarks_value_5hz","sid":99,"msg":{"index_id":"BRTI", "value":"60100.5","ts_ms":1700000000500}}"#;
    c.handle_text(&format!("{index}\n"), 1_700_000_000_123_456_789);
    c.handle_text("not json", wall_ns());
    assert_eq!(c.index.get("BRTI").unwrap().px, Some(60100.5));
    c.raw.close();
    let rows = raw(&d);
    let (file, row) = rows.iter().find(|(_, r)| r["ticker"] == "BRTI").unwrap();
    assert!(file.ends_with("2023-11-14/22.jsonl.gz"), "{file:?}");
    assert_eq!(
        row,
        &json!({"recv_ns": 1_700_000_000_123_456_789i64, "channel": "cfbenchmarks_value_5hz", "ticker": "BRTI",
                "msg": serde_json::from_str::<Value>(index).unwrap()})
    );
    let mut text = String::new();
    MultiGzDecoder::new(std::fs::File::open(file).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    assert!(text.contains(index), "not even whitespace is touched");
    assert!(!rows.iter().any(|(_, r)| r["msg"] == "not json"));
}

/// Public market data frames as the exchange sends them, ids blanked.
#[test]
fn exchange_frames() {
    const T: &str = "KXBTC15M-26OCT220015-15";
    let d = Tmp::new("frames");
    let mut c = make(&d, |_| {});
    let close = 1792642500.0;
    c.subs
        .update_from_rest(vec![mk(T, "BTC", close)], close - 300.0);
    c.subs.subscribed.insert(T.into());
    let mut texts = Vec::new();
    for line in include_str!("fixtures/frames.jsonl").lines() {
        let r: Value = serde_json::from_str(line).unwrap();
        let t = r["text"].as_str().unwrap().to_string();
        c.handle_text(&t, r["recv_ns"].as_i64().unwrap());
        texts.push(t);
    }
    let ix = c.index.get("BRTI").unwrap();
    assert_eq!((ix.px, ix.avg_srv), (Some(82848.07), Some(82849.9055)));
    let l = c.books[T].l1();
    assert_eq!((l.yes_bid, l.yes_bid_sz), (Some(0.41), Some(1373.74)));
    assert_eq!((l.yes_ask, l.yes_ask_sz), (Some(0.42), Some(8760.11)));
    assert_eq!(
        (l.yes_bid_depth5, l.yes_ask_depth5),
        (Some(12727.77), Some(24693.91))
    );
    let lt = &c.last_trade[T];
    assert_eq!((lt.px, lt.side.as_deref()), (Some(0.42), Some("yes")));
    assert_eq!(c.seq_gaps, 0);
    assert_eq!(
        c.snapshot_rows(1792641601.0)[0].index_avg60_src.as_deref(),
        Some("server")
    );
    c.raw.close();
    let rows = raw(&d);
    assert_eq!(rows.len(), texts.len());
    let p90 = c.health(1792642201.0).lat_ms_p90.unwrap();
    assert!((5.0..20.0).contains(&p90), "{p90}");
}

#[test]
fn budget_stops_market_frames_but_not_the_index() {
    let d = Tmp::new("budget");
    let (mut c, _) = connected(&d, 600.0, |o| o.day_budget_mb = 1e-6);
    c.handle_text(&trade("T"), wall_ns());
    c.flush();
    let now = wall_s();
    let h = c.write_health(now).unwrap();
    assert!(h.raw_suppressed && h.disk_day_bytes > 0);
    assert_eq!(h.msgs["trade"], 1);
    c.handle_text(&trade("T"), wall_ns());
    c.handle_text(
        r#"{"type":"cfbenchmarks_value","sid":9,"msg":{"index_id":"BRTI","value":"1"}}"#,
        wall_ns(),
    );
    assert_eq!(c.raw_dropped_budget, 1);
    let h2 = c.write_health(now).unwrap();
    assert_eq!(h2.msgs.get("trade"), Some(&1), "per interval, not a total");
    assert_eq!(h2.raw_dropped_budget, 1);
    c.shutdown(now);
    let file: Value =
        serde_json::from_str(&std::fs::read_to_string(d.0.join("health.json")).unwrap()).unwrap();
    assert_eq!(file["connected"], false);
    assert_eq!(file["write_errors"], 0);
    assert!(file["disk_free_bytes"].as_u64().unwrap() > 0);
    let history = std::fs::read_dir(&d.0)
        .unwrap()
        .flatten()
        .find(|e| e.file_name().to_string_lossy().starts_with("health_"))
        .unwrap();
    let lines = std::fs::read_to_string(history.path()).unwrap();
    assert_eq!(lines.lines().count(), 3);
    let rows = raw(&d);
    let n = |ch: &str| rows.iter().filter(|(_, r)| r["channel"] == ch).count();
    assert_eq!((n("trade"), n("cfbenchmarks_value")), (1, 1));
}

#[test]
fn failed_writes_show_in_health() {
    let d = Tmp::new("werr");
    let (mut c, _) = connected(&d, 600.0, |_| {});
    let now = wall_s();
    // A file where the day directory should be.
    let day = kalshi_core::parse::utc(now).format("%Y-%m-%d").to_string();
    std::fs::write(d.0.join(day), "").unwrap();
    c.handle_text(&trade("T"), (now * 1e9) as i64);
    c.flush();
    assert!(c.health(now).write_errors > 0);
}

#[test]
fn discovery_stall_needs_an_open_exchange() {
    let d = Tmp::new("stall");
    let mut c = make(&d, |_| {});
    c.exchange_active = Some(true);
    assert!(!c.discovery_stalled(1000.0));
    assert!(!c.discovery_stalled(1120.0));
    assert!(c.discovery_stalled(1121.0));
    assert_eq!(c.health(1430.0).discovery_empty_s, Some(430.0));
    c.subs
        .update_from_rest(vec![mk("T", "BTC", 2000.0)], 1431.0);
    assert!(!c.discovery_stalled(1431.0));
    c.subs.markets.clear();
    for closed in [Some(false), None] {
        c.exchange_active = closed;
        assert!(!c.discovery_stalled(5000.0));
        assert!(!c.discovery_stalled(6000.0));
    }
}

#[test]
fn reconnect_starts_from_scratch() {
    let d = Tmp::new("reconnect");
    let (mut c, _) = connected(&d, 600.0, |_| {});
    let sid = c.channel_sid["orderbook_delta"];
    c.handle_text(&snapshot(sid, 5, "T", (0.5, 10.0), (0.4, 10.0)), wall_ns());
    c.on_disconnect(wall_s(), "reason");
    assert!(c.books.is_empty() && c.channel_sid.is_empty());
    assert_eq!(c.reconnects, 1);
    c.on_connected(wall_s());
    let mut next = 0;
    let sent = pump(&mut c, &mut next);
    assert_eq!(names(&sent), ["subscribe"; 3]);
    // The exchange counts sequences and sids afresh.
    let sid = c.channel_sid["orderbook_delta"];
    c.handle_text(&snapshot(sid, 1, "T", (0.5, 10.0), (0.4, 10.0)), wall_ns());
    c.handle_text(&delta(sid, 2, "T", 0.51, 3.0), wall_ns());
    assert_eq!(c.seq_gaps, 0);
}

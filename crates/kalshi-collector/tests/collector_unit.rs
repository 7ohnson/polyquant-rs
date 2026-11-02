use flate2::read::MultiGzDecoder;
use kalshi_collector::clock::{mono_ns, mono_s, wall_ns, wall_s};
use kalshi_collector::collector::{Collector, GapRound, IndexState, Opts};
use kalshi_core::market::Market;
use kalshi_core::snapshot::SNAP_FIELDS;
use serde_json::{json, Value};
use std::io::Read;
use std::path::{Path, PathBuf};

struct Tmp(PathBuf);
impl Tmp {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "kalshi-unit-{tag}-{}-{}",
            std::process::id(),
            wall_ns()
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

fn make(d: &Path, f: impl FnOnce(&mut Opts)) -> Collector {
    let mut o = Opts {
        data_dir: d.to_path_buf(),
        cmd_min_gap_s: 0.0,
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

fn pump(c: &mut Collector, next_sid: &mut i64) -> Vec<Value> {
    let mut sent = Vec::new();
    while let Some(s) = c.outbox.pop_front() {
        let m: Value = serde_json::from_str(&s).unwrap();
        if m["cmd"] == "subscribe" {
            *next_sid += 1;
            let r = json!({"id": m["id"], "type": "subscribed", "msg": {"channel": m["params"]["channels"][0], "sid": *next_sid}});
            c.handle_text(&r.to_string(), wall_ns(), mono_ns());
        }
        sent.push(m);
    }
    sent
}

fn snapshot(sid: i64, seq: i64, t: &str, yes: &[(f64, f64)], no: &[(f64, f64)]) -> String {
    let f = |v: &[(f64, f64)]| {
        v.iter()
            .map(|(p, q)| json!([format!("{p:.4}"), format!("{q:.2}")]))
            .collect::<Vec<_>>()
    };
    json!({"type": "orderbook_snapshot", "sid": sid, "seq": seq, "msg": {"market_ticker": t, "yes_dollars_fp": f(yes), "no_dollars_fp": f(no)}})
        .to_string()
}

fn delta(sid: i64, seq: i64, t: &str, side: &str, p: f64, d: f64) -> String {
    json!({"type": "orderbook_delta", "sid": sid, "seq": seq,
           "msg": {"market_ticker": t, "price_dollars": format!("{p:.4}"), "delta_fp": format!("{d:.2}"), "side": side}})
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

fn glob(d: &Path, pred: impl Fn(&Path) -> bool) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![d.to_path_buf()];
    while let Some(p) = stack.pop() {
        for e in std::fs::read_dir(&p).unwrap().flatten() {
            let q = e.path();
            if q.is_dir() {
                stack.push(q);
            } else if pred(&q) {
                out.push(q);
            }
        }
    }
    out.sort();
    out
}

#[test]
fn uses_update_subscription_for_new_market() {
    let d = Tmp::new("upd");
    let mut c = make(&d.0, |_| {});
    let now = wall_s();
    c.on_connected(now);
    let mut sid = 0;
    c.update_markets(vec![mk("BTC-A", "BTC", now + 600.0)], now);
    let sent = pump(&mut c, &mut sid);
    let mut chans: Vec<&str> = sent
        .iter()
        .filter(|m| m["cmd"] == "subscribe")
        .map(|m| m["params"]["channels"][0].as_str().unwrap())
        .collect();
    chans.sort();
    assert_eq!(chans, vec!["orderbook_delta", "ticker", "trade"]);
    assert!(sent
        .iter()
        .all(|m| m["params"]["market_tickers"] == json!(["BTC-A"])));
    c.update_markets(
        vec![
            mk("BTC-A", "BTC", now + 600.0),
            mk("ETH-B", "ETH", now + 600.0),
        ],
        now,
    );
    let ups: Vec<Value> = pump(&mut c, &mut sid)
        .into_iter()
        .filter(|m| m["cmd"] == "update_subscription")
        .collect();
    assert_eq!(ups.len(), 3);
    assert!(ups.iter().all(|m| m["params"]["action"] == "add_markets"
        && m["params"]["market_tickers"] == json!(["ETH-B"])));
    assert_eq!(
        c.subs.subscribed.iter().cloned().collect::<Vec<_>>(),
        vec!["BTC-A", "ETH-B"]
    );
    c.update_markets(vec![], now + 700.0);
    let un: Vec<Value> = pump(&mut c, &mut sid)
        .into_iter()
        .filter(|m| m["cmd"] == "unsubscribe")
        .collect();
    assert_eq!(un.len(), 3);
    assert!(c.subs.subscribed.is_empty());
}

#[test]
fn orderbook_only_inside_trem_window() {
    let d = Tmp::new("trem");
    let mut c = make(&d.0, |o| o.raw_trem_max_s = 300.0);
    let now = wall_s();
    c.on_connected(now);
    let mut sid = 0;
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    let sent = pump(&mut c, &mut sid);
    assert!(sent
        .iter()
        .all(|m| m["params"]["channels"][0] != "orderbook_delta"));
    c.tick(now + 301.0);
    let sent = pump(&mut c, &mut sid);
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0]["params"],
        json!({"channels": ["orderbook_delta"], "market_tickers": ["T"]})
    );
    assert_eq!(c.ob_subscribes, 1);
    c.tick(now + 606.0);
    let sent = pump(&mut c, &mut sid);
    assert_eq!(
        sent.iter()
            .map(|m| m["cmd"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["unsubscribe"]
    );
    assert!(c.subs.subscribed.contains("T"));
    c.raw.close();
}

#[test]
fn update_subscription_ack_seq_is_not_a_gap() {
    let d = Tmp::new("ackseq");
    let mut c = make(&d.0, |_| {});
    let now = wall_s();
    c.on_connected(now);
    let mut next = 0;
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    pump(&mut c, &mut next);
    let sid = c.channel_sid["orderbook_delta"];
    c.handle_text(&snapshot(sid, 1, "T", &[(0.5, 10.0)], &[(0.4, 10.0)]), wall_ns(), mono_ns());
    c.handle_text(&delta(sid, 2, "T", "yes", 0.51, 3.0), wall_ns(), mono_ns());
    let ok = json!({"type": "ok", "id": 999, "sid": sid, "seq": 3, "msg": {"market_tickers": ["OLD"]}}).to_string();
    c.handle_text(&ok, wall_ns(), mono_ns());
    c.handle_text(&delta(sid, 4, "T", "yes", 0.52, 3.0), wall_ns(), mono_ns());
    assert_eq!(c.seq_gaps, 0);
    assert!(c.books["T"].valid);
    let ok = json!({"type": "unsubscribed", "id": 1000, "sid": sid, "seq": 7}).to_string();
    c.handle_text(&ok, wall_ns(), mono_ns());
    c.handle_text(&delta(sid, 8, "T", "yes", 0.53, 3.0), wall_ns(), mono_ns());
    assert_eq!(c.seq_gaps, 1);
    c.raw.close();
}

#[test]
fn seq_gap_triggers_resubscribe() {
    let d = Tmp::new("gap");
    let mut c = make(&d.0, |_| {});
    let now = wall_s();
    c.on_connected(now);
    let mut next = 0;
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    pump(&mut c, &mut next);
    let sid = c.channel_sid["orderbook_delta"];
    c.handle_text(
        &snapshot(sid, 1, "T", &[(0.5, 10.0)], &[(0.4, 10.0)]),
        wall_ns(),
        mono_ns(),
    );
    c.handle_text(&delta(sid, 2, "T", "yes", 0.51, 3.0), wall_ns(), mono_ns());
    assert_eq!(c.books["T"].l1().yes_bid, Some(0.51));
    c.handle_text(&delta(sid, 4, "T", "yes", 0.52, 3.0), wall_ns(), mono_ns());
    assert_eq!(c.seq_gaps, 1);
    assert!(!c.books["T"].valid);
    let new = pump(&mut c, &mut next);
    assert_eq!(
        new.iter()
            .map(|m| m["cmd"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["unsubscribe", "subscribe"]
    );
    assert_eq!(new[0]["params"]["sids"], json!([sid]));
    assert_eq!(
        new[1]["params"],
        json!({"channels": ["orderbook_delta"], "market_tickers": ["T"]})
    );
    let nsid = c.channel_sid["orderbook_delta"];
    assert_ne!(nsid, sid);
    c.handle_text(
        &snapshot(nsid, 1, "T", &[(0.6, 1.0)], &[(0.3, 1.0)]),
        wall_ns(),
        mono_ns(),
    );
    assert!(c.books["T"].valid);
    c.handle_text(&delta(nsid, 5, "T", "yes", 0.6, 1.0), wall_ns(), mono_ns());
    assert_eq!((c.seq_gaps, c.resyncs, c.resync_pending), (2, 1, true));
    assert!(pump(&mut c, &mut next).is_empty());
    c.raw.close();
    let rows: Vec<Value> = glob(&d.0, |p| {
        p.to_string_lossy().ends_with(".jsonl.gz") && !p.to_string_lossy().contains("snap_")
    })
    .iter()
    .flat_map(|p| read_gz(p))
    .collect();
    assert!(rows.iter().any(|r| r["msg"]["seq"] == 4));
}

#[test]
fn subscribe_error_backs_off_and_update_error_resets() {
    let d = Tmp::new("err");
    let mut c = make(&d.0, |_| {});
    let now = wall_s();
    c.on_connected(now);
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    let first: Vec<Value> = c
        .outbox
        .drain(..)
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    let ob = first
        .iter()
        .find(|m| m["params"]["channels"][0] == "orderbook_delta")
        .unwrap();
    c.handle_text(
        &json!({"id": ob["id"], "type": "error", "msg": {"code": 26, "msg": "too many markets"}})
            .to_string(),
        wall_ns(),
        mono_ns(),
    );
    assert!(c
        .ws_errors
        .back()
        .unwrap()
        .starts_with("cmd=('market', 'orderbook_delta') code=26"));
    c.tick(now);
    let again: Vec<Value> = c
        .outbox
        .drain(..)
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(
        again
            .iter()
            .all(|m| m["params"]["channels"][0] != "orderbook_delta"),
        "30 s 内不重试"
    );
}

#[test]
fn per_second_row_fields() {
    let d = Tmp::new("snap");
    let mut c = make(&d.0, |_| {});
    let now = 1_800_000_000.0;
    c.subs.update_from_rest(
        vec![Market {
            ticker: "T".into(),
            coin: "BTC".into(),
            strike: Some(60000.0),
            open_ts: now - 840.0,
            close_ts: now + 60.0,
        }],
        now,
    );
    c.subs.subscribed.insert("T".into());
    let mut b = kalshi_core::book::Book::new("T");
    let s: Value =
        serde_json::from_str(&snapshot(1, 7, "T", &[(0.93, 50.0)], &[(0.05, 40.0)])).unwrap();
    b.apply_snapshot(&s["msg"], Some(7), Some(((now - 0.25) * 1e9) as i64), None);
    c.books.insert("T".into(), b);
    c.index.state.insert(
        "BRTI".into(),
        IndexState {
            px: Some(60100.0),
            srv_ms: Some((now * 1000.0) as i64),
            recv: Some(now - 0.1),
            ch: "cfbenchmarks_value_5hz".into(),
            ..Default::default()
        },
    );
    let h = c
        .index
        .hist
        .entry(("cfbenchmarks_value".into(), "BRTI".into()))
        .or_default();
    for i in 0..60 {
        h.push_back(((now - 59.5 + i as f64) * 1000.0, 60000.0 + i as f64));
    }
    let rows = c.snapshot_rows(now);
    let r = serde_json::to_value(&rows[0]).unwrap();
    let keys: Vec<&str> = r.as_object().unwrap().keys().map(|s| s.as_str()).collect();
    assert_eq!(keys, SNAP_FIELDS.to_vec(), "字段与顺序与 Python 版一致");
    assert_eq!(
        (
            r["coin"].clone(),
            r["trem"].clone(),
            r["strike"].clone(),
            r["seq"].clone()
        ),
        (json!("BTC"), json!(60.0), json!(60000.0), json!(7))
    );
    assert_eq!(
        (
            r["yes_bid"].clone(),
            r["yes_ask"].clone(),
            r["yes_ask_sz"].clone()
        ),
        (json!(0.93), json!(0.95), json!(40.0))
    );
    assert_eq!(r["book_age_ms"], json!(250));
    assert_eq!(r["index_px"], json!(60100.0));
    assert_eq!(r["index_age_ms"], json!(100));
    assert_eq!(
        (r["index_avg60"].clone(), r["index_avg60_src"].clone()),
        (json!(60029.5), json!("local_cfbenchmarks_value"))
    );
    assert_eq!(
        (
            r["venue"].clone(),
            r["book_valid"].clone(),
            r["last_trade_px"].clone()
        ),
        (json!("kalshi"), json!(true), Value::Null)
    );
    c.index.state.get_mut("BRTI").unwrap().avg_srv = Some(60001.0);
    c.index.state.get_mut("BRTI").unwrap().avg_srv_recv = Some(now);
    assert_eq!(
        c.snapshot_rows(now)[0].index_avg60_src.as_deref(),
        Some("server")
    );
    c.books.clear();
    let r = serde_json::to_value(&c.snapshot_rows(now)[0]).unwrap();
    assert!(
        r["yes_bid"].is_null()
            && r["yes_bid_depth5"].is_null()
            && r["book_age_ms"].is_null()
            && r["seq"].is_null()
    );
    assert_eq!(r["book_valid"], json!(false));
}

#[test]
fn trade_index_and_raw_line_format() {
    let d = Tmp::new("raw");
    let mut c = make(&d.0, |o| o.raw_trem_max_s = 300.0);
    let now = wall_s();
    c.on_connected(now);
    let mut next = 0;
    c.update_markets(
        vec![mk("T", "BTC", now + 100.0), mk("FAR", "ETH", now + 1000.0)],
        now,
    );
    pump(&mut c, &mut next);
    let tsid = c.channel_sid["trade"];
    let tr = json!({"type": "trade", "sid": tsid, "msg": {"market_ticker": "T", "yes_price_dollars": "0.9300", "count_fp": "5.00", "taker_side": "yes", "ts": 1700000000}});
    let tr_ns = wall_ns();
    c.handle_text(&format!("{}\n", tr), tr_ns, 42);
    let far = json!({"type": "trade", "sid": tsid, "msg": {"market_ticker": "FAR", "yes_price_dollars": "0.5", "count_fp": "1", "taker_side": "no"}});
    c.handle_text(&far.to_string(), wall_ns(), mono_ns());
    let ix = json!({"type": "cfbenchmarks_value_5hz", "sid": 99, "msg": {"index_id": "BRTI", "value": "60100.5", "ts_ms": 1700000000500i64}});
    c.handle_text(&ix.to_string(), 1_700_000_000_123_456_789, 43);
    c.handle_text("not json", wall_ns(), mono_ns());
    assert_eq!(c.last_trade["T"].px, Some(0.93));
    assert_eq!(c.index.state["BRTI"].px, Some(60100.5));
    assert_eq!(c.index.state["BRTI"].ch, "cfbenchmarks_value_5hz");
    assert_eq!(c.raw_dropped_trem, 1);
    c.raw.close();
    let raw: Vec<Value> = glob(&d.0, |p| p.extension().is_some_and(|e| e == "gz"))
        .iter()
        .flat_map(|p| read_gz(p))
        .collect();
    let t = raw.iter().find(|r| r["channel"] == "trade").unwrap();
    let keys: Vec<&str> = t.as_object().unwrap().keys().map(|s| s.as_str()).collect();
    assert_eq!(
        keys,
        vec![
            "recv_wall_ns",
            "recv_mono_ns",
            "sending_ts_ms",
            "ts_prec",
            "sent_ts_ms",
            "channel",
            "ticker",
            "msg"
        ]
    );
    assert_eq!(
        (t["recv_wall_ns"].as_i64(), t["recv_mono_ns"].as_i64()),
        (Some(tr_ns), Some(42))
    );
    assert_eq!(
        (
            t["sending_ts_ms"].clone(),
            t["ts_prec"].clone(),
            t["ticker"].clone()
        ),
        (json!(1700000000000i64), json!("s"), json!("T"))
    );
    assert_eq!(t["msg"], tr);
    let i = raw
        .iter()
        .find(|r| r["channel"] == "cfbenchmarks_value_5hz")
        .unwrap();
    assert_eq!(
        (
            i["ticker"].clone(),
            i["ts_prec"].clone(),
            i["recv_wall_ns"].as_i64()
        ),
        (json!("BRTI"), json!("ms"), Some(1_700_000_000_123_456_789))
    );
    assert!(raw.iter().all(|r| r["ticker"] != "FAR"));
    let p = glob(&d.0, |p| p.to_string_lossy().contains("2023-11-14"));
    assert!(
        p.iter().any(|p| p.ends_with("2023-11-14/22.jsonl.gz")),
        "{p:?}"
    );
}

#[test]
fn health_json_fields_and_budget() {
    let d = Tmp::new("health");
    let mut c = make(&d.0, |o| o.raw_day_budget_mb = 0.0001);
    c.subs.subscribed.insert("T".into());
    c.msg_counts.insert("orderbook_delta".into(), 120);
    c.msg_counts.insert("trade".into(), 30);
    c.lat_ms.extend([10.0, 20.0, 30.0, 40.0, 100.0]);
    let now = wall_s();
    let junk: String = (0..2000)
        .map(|i| format!("{:02x}", (i * 7919 % 251) as u8))
        .collect();
    c.raw.write(format!("{junk}\n").as_bytes(), now);
    c.flush();
    let h = c.write_health(now).unwrap();
    let got: Value =
        serde_json::from_str(&std::fs::read_to_string(d.0.join("health.json")).unwrap()).unwrap();
    assert_eq!(got["ts"].as_f64(), Some(h.ts));
    let keys: Vec<&str> = got
        .as_object()
        .unwrap()
        .keys()
        .map(|s| s.as_str())
        .collect();
    let python_keys = [
        "ts",
        "utc",
        "pid",
        "env",
        "connected",
        "conn_uptime_s",
        "subscribed",
        "n_subscribed",
        "books_valid",
        "orderbook_subscribed",
        "ob_subscribes",
        "json_lib",
        "index_ids",
        "msgs",
        "msg_rate",
        "lat_ms_p50",
        "lat_ms_p90",
        "lat_ms_n",
        "lat_src_ms_p50",
        "lat_src_ms_p90",
        "lat_src_ms_n",
        "lat_s_prec_p50",
        "lat_s_prec_n",
        "last_msg_age_s",
        "reconnects",
        "seq_gaps",
        "resyncs",
        "rest_errors",
        "clock_gap_n",
        "clock_gap_sum",
        "clock_gap_max",
        "clock_gap_unknown",
        "clock_regress",
        "clock_missing",
        "clock_gap_pending",
        "raw_dropped_trem",
        "raw_dropped_budget",
        "raw_suppressed",
        "disk_day_bytes",
        "disk_free_bytes",
        "cpu_pct",
        "rss_mb",
        "errors",
        "exchange_active",
        "discovery_stalled",
        "discovery_empty_s",
        "discovery_events",
        "discovery_paths",
    ];
    assert_eq!(keys, python_keys.to_vec());
    assert_eq!(
        (
            got["msg_rate"].as_f64(),
            got["lat_ms_p50"].as_f64(),
            got["lat_ms_p90"].as_f64()
        ),
        (Some(2.5), Some(30.0), Some(100.0))
    );
    assert_eq!(got["raw_suppressed"], json!(true));
    assert!(got["disk_free_bytes"].as_u64().unwrap() > 0 && got["rss_mb"].as_f64().unwrap() > 0.0);
    assert_eq!(
        glob(&d.0, |p| p
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("health_"))
        .len(),
        1
    );
    let h2 = c.write_health(now + 1.0).unwrap();
    assert!(h2.cpu_pct.is_some() && h2.msgs.is_empty() && h2.lat_ms_n == 0);
    c.connected = true;
    c.handle_text(&delta(1, 1, "T", "yes", 0.5, 1.0), wall_ns(), mono_ns());
    assert_eq!(c.raw_dropped_budget, 1);
    c.shutdown(now + 2.0);
}

#[test]
fn real_frames_20261022() {
    let d = Tmp::new("real");
    let mut c = make(&d.0, |_| {});
    let close = 1792642500.0;
    c.subs.update_from_rest(
        vec![mk("KXBTC15M-26OCT220015-15", "BTC", close)],
        close - 300.0,
    );
    c.subs.subscribed.insert("KXBTC15M-26OCT220015-15".into());
    let mut texts = Vec::new();
    for line in include_str!("fixtures/real_frames_20261022.jsonl").lines() {
        let r: Value = serde_json::from_str(line).unwrap();
        let ns = r["recv_wall_ns"].as_i64().unwrap();
        let t = r["text"].as_str().unwrap().to_string();
        c.handle_text(&t, ns, 7);
        texts.push(t);
    }
    let ix = &c.index.state["BRTI"];
    assert_eq!(
        (ix.px, ix.ch.as_str()),
        (Some(82848.07), "cfbenchmarks_value")
    );
    assert_eq!(ix.avg_srv, Some(82849.9055));
    let h5 = &c.index.hist[&("cfbenchmarks_value_5hz".to_string(), "BRTI".to_string())];
    assert_eq!(h5.back(), Some(&(1792641600000.0, 82848.07)));
    let l = c.books["KXBTC15M-26OCT220015-15"].l1();
    assert_eq!(
        (
            l.yes_bid,
            l.yes_bid_sz,
            l.yes_ask,
            l.yes_ask_sz,
            l.yes_bid_depth5,
            l.yes_ask_depth5
        ),
        (
            Some(0.41),
            Some(1373.74),
            Some(0.42),
            Some(8760.11),
            Some(12727.77),
            Some(24693.91)
        )
    );
    assert_eq!(c.books["KXBTC15M-26OCT220015-15"].seq, Some(1));
    let lt = &c.last_trade["KXBTC15M-26OCT220015-15"];
    assert_eq!(
        (lt.px, lt.qty, lt.side.as_deref()),
        (Some(0.42), Some(572.01), Some("yes"))
    );
    assert_eq!(c.seq_gaps, 0);
    let row = serde_json::to_value(&c.snapshot_rows(1792641601.0)[0]).unwrap();
    assert_eq!(
        (row["index_px"].clone(), row["index_avg60_src"].clone()),
        (json!(82848.07), json!("server"))
    );
    c.raw.close();
    let raw: Vec<Value> = glob(&d.0, |p| p.extension().is_some_and(|e| e == "gz"))
        .iter()
        .flat_map(|p| read_gz(p))
        .collect();
    assert_eq!(raw.len(), texts.len());
    for (r, t) in raw.iter().zip(&texts) {
        assert_eq!(&r["msg"], &serde_json::from_str::<Value>(t).unwrap());
    }
    let i5 = raw
        .iter()
        .find(|r| r["channel"] == "cfbenchmarks_value_5hz")
        .unwrap();
    assert_eq!(
        (
            i5["sending_ts_ms"].as_i64(),
            i5["ts_prec"].as_str(),
            i5["ticker"].as_str()
        ),
        (Some(1792641600000), Some("ms"), Some("BRTI"))
    );
    let tr = raw.iter().find(|r| r["channel"] == "trade").unwrap();
    assert_eq!(tr["sending_ts_ms"].as_i64(), Some(1792642200042));
    assert_eq!(
        (tr["sent_ts_ms"].as_i64(), i5["sent_ts_ms"].as_i64()),
        (Some(1792642200048), Some(1792641600057))
    );
    assert!(raw.iter().all(|r| r["sent_ts_ms"].as_i64().is_some()));
    let h = c.health(1792642201.0);
    assert_eq!(h.lat_ms_n, texts.len() - 3);
    let t0 = raw.iter().find(|r| r["channel"] == "trade").unwrap();
    let want = t0["recv_wall_ns"].as_i64().unwrap() as f64 / 1e6 - 1792642200048.0;
    assert!(
        (want - 11.951354).abs() < 1e-3 && h.lat_ms_p90.unwrap() >= want,
        "{want}"
    );
    assert!(h.lat_src_ms_n >= 3);
}

#[test]
fn raw_budget_per_group_alt_dropped_first_btc_kept() {
    use kalshi_collector::collector::raw_group;
    assert_eq!(
        (
            raw_group("KXBTC15M-26OCT241200-00"),
            raw_group("KXETH15M-X"),
            raw_group("KXSOL15M-X"),
            raw_group("KXDOGE15M-X")
        ),
        ("BTC", "ETH", "ALT", "ALT")
    );
    let d = Tmp::new("grp");
    let mut c = make(&d.0, |o| {
        o.raw_day_budget_mb = 1e6;
        o.raw_budget_major_mb = Some(1e6);
        o.raw_budget_alt_mb = Some(0.00001);
    });
    let now = wall_s();
    let junk: String = (0..4000)
        .map(|i| format!("{:02x}", (i * 7919 % 251) as u8))
        .collect();
    c.raw.write(format!("{junk}\n").as_bytes(), now);
    c.flush();
    c.raw_group_bytes.insert("ALT".into(), 900);
    c.raw_group_bytes.insert("BTC".into(), 100);
    let h = c.write_health(now).unwrap();
    let g = h.raw_groups.clone().unwrap();
    assert!(
        g["ALT"].suppressed && !g["BTC"].suppressed && !g["ETH"].suppressed,
        "{g:?}"
    );
    assert!(!h.raw_suppressed);
    let before = c.raw_dropped_budget;
    let tr = |t: &str| {
        json!({"type": "trade", "sid": 9, "msg": {"market_ticker": t, "yes_price_dollars": "0.5", "count_fp": "1.00", "taker_side": "yes"}}).to_string()
    };
    c.handle_text(&tr("KXSOL15M-26OCT241200-00"), wall_ns(), mono_ns());
    assert_eq!(c.raw_dropped_budget, before + 1);
    c.handle_text(&tr("KXBTC15M-26OCT241200-00"), wall_ns(), mono_ns());
    assert_eq!(c.raw_dropped_budget, before + 1);
    assert_eq!(c.raw_group_dropped.get("ALT"), Some(&1));
    let d2 = Tmp::new("grp2");
    let mut c2 = make(&d2.0, |_| {});
    assert!(c2.write_health(now).unwrap().raw_groups.is_none());
}

#[test]
fn discovery_stalled_flag_and_reset() {
    let t = Tmp::new("stall");
    let mut c = make(&t.0, |_| {});
    c.exchange_active = Some(true);
    assert!(!c.check_discovery(1000.0));
    assert!(!c.check_discovery(1120.0));
    assert!(c.check_discovery(1121.0));
    assert_eq!(c.discovery_events, 1);
    c.check_discovery(1300.0);
    assert_eq!(c.discovery_events, 1);
    c.check_discovery(1421.0);
    assert_eq!(c.discovery_events, 2);
    let h = serde_json::to_value(c.health(1430.0)).unwrap();
    assert_eq!(h["discovery_stalled"], json!(true));
    assert_eq!(h["discovery_empty_s"], json!(430.0));
    c.subs.subscribed.insert("X".into());
    assert!(!c.check_discovery(1431.0));
    c.subs.subscribed.clear();
    c.exchange_active = Some(false);
    assert!(!c.check_discovery(5000.0));
    assert!(!c.check_discovery(6000.0));
    c.exchange_active = None;
    assert!(!c.check_discovery(7000.0));
}

fn with_clock(f: String, clock: Option<i64>, top: bool) -> String {
    let Some(ck) = clock else { return f };
    let mut v: Value = serde_json::from_str(&f).unwrap();
    if top {
        v["clock"] = json!(ck);
    } else {
        v["msg"]["clock"] = json!(ck);
    }
    v.to_string()
}

#[test]
fn book_last_clock_snapshot_delta() {
    let mut b = kalshi_core::book::Book::new("T");
    assert_eq!(b.last_clock, None);
    let s: Value =
        serde_json::from_str(&snapshot(1, 1, "T", &[(0.5, 10.0)], &[(0.4, 10.0)])).unwrap();
    b.apply_snapshot(&s["msg"], Some(1), Some(1), Some(100));
    assert_eq!(b.last_clock, Some(100));
    let dv: Value = serde_json::from_str(&delta(1, 2, "T", "yes", 0.51, 3.0)).unwrap();
    let dt = dv["msg"].to_string();
    let dm: kalshi_core::book::DeltaMsg = serde_json::from_str(&dt).unwrap();
    assert!(b.apply_delta(&dm, Some(2), Some(2), Some(103)));
    assert_eq!(b.last_clock, Some(103));
    let dv: Value = serde_json::from_str(&delta(1, 3, "T", "yes", 0.52, 3.0)).unwrap();
    let dt = dv["msg"].to_string();
    let dm: kalshi_core::book::DeltaMsg = serde_json::from_str(&dt).unwrap();
    assert!(b.apply_delta(&dm, Some(3), Some(3), dm.clock));
    assert_eq!(b.last_clock, None);
}

fn gap_scenario(
    d: &Path,
    snap_c: Option<i64>,
    delta_c: Option<i64>,
    gap_c: Option<i64>,
    new_c: Option<i64>,
    top: bool,
) -> Collector {
    let mut c = make(d, |_| {});
    let now = wall_s();
    c.on_connected(now);
    let mut next = 0;
    c.update_markets(vec![mk("T", "BTC", now + 600.0)], now);
    pump(&mut c, &mut next);
    let sid = c.channel_sid["orderbook_delta"];
    for f in [
        with_clock(
            snapshot(sid, 1, "T", &[(0.5, 10.0)], &[(0.4, 10.0)]),
            snap_c,
            top,
        ),
        with_clock(delta(sid, 2, "T", "yes", 0.51, 3.0), delta_c, top),
    ] {
        c.handle_text(&f, wall_ns(), mono_ns());
    }
    assert_eq!(c.books["T"].last_clock, delta_c);
    c.handle_text(
        &with_clock(delta(sid, 4, "T", "yes", 0.52, 3.0), gap_c, top),
        wall_ns(),
        mono_ns(),
    );
    assert_eq!(c.seq_gaps, 1);
    assert_eq!(c.gap_pending["T"].0, delta_c);
    pump(&mut c, &mut next);
    let nsid = c.channel_sid["orderbook_delta"];
    assert_ne!(nsid, sid);
    c.handle_text(
        &with_clock(
            snapshot(nsid, 1, "T", &[(0.6, 1.0)], &[(0.3, 1.0)]),
            new_c,
            top,
        ),
        wall_ns(),
        mono_ns(),
    );
    assert!(c.books["T"].valid);
    assert_eq!(c.books["T"].last_clock, new_c);
    assert!(c.gap_pending.is_empty());
    assert!(c.gap_round.is_none());
    let line = c.last_gap_round.as_ref().expect("汇总已出").line();
    assert!(line.starts_with("clock 断号量化[seq_gap]"));
    assert!(line.chars().count() <= 200);
    c
}

#[test]
fn seq_gap_then_snapshot_skip_7() {
    let d = Tmp::new("ck7");
    let c = gap_scenario(&d.0, Some(100), Some(103), Some(104), Some(110), false);
    assert_eq!((c.clock_gap_n, c.clock_gap_sum, c.clock_gap_max), (1, 7, 7));
    assert_eq!(
        (c.clock_gap_unknown, c.clock_regress, c.clock_missing),
        (0, 0, 0)
    );
    assert!(c
        .last_gap_round
        .as_ref()
        .unwrap()
        .line()
        .contains("市场 1 skip 和 7 最大 7"));
}

#[test]
fn clock_at_frame_top_level_fallback() {
    let d = Tmp::new("cktop");
    let c = gap_scenario(&d.0, Some(100), Some(103), Some(104), Some(110), true);
    assert_eq!((c.clock_gap_n, c.clock_gap_sum, c.clock_missing), (1, 7, 0));
}

#[test]
fn snapshot_clock_regress() {
    let d = Tmp::new("ckreg");
    let c = gap_scenario(&d.0, Some(100), Some(103), Some(104), Some(50), false);
    assert_eq!(c.clock_regress, 1);
    assert_eq!(
        (
            c.clock_gap_n,
            c.clock_gap_sum,
            c.clock_gap_max,
            c.clock_gap_unknown
        ),
        (0, 0, 0, 0)
    );
}

#[test]
fn no_clock_frames_stay_none_and_count_unknown() {
    let d = Tmp::new("cknone");
    let c = gap_scenario(&d.0, None, None, None, None, false);
    assert_eq!(c.books["T"].last_clock, None);
    assert_eq!(c.clock_gap_unknown, 1);
    assert_eq!(c.clock_missing, 1);
    assert_eq!((c.clock_gap_n, c.clock_gap_sum, c.clock_regress), (0, 0, 0));
    assert!(c.last_gap_round.as_ref().unwrap().line().contains("未知 1"));
}

#[test]
fn reconnect_compares_old_last_clock_with_new_snapshot() {
    let d = Tmp::new("ckrec");
    let mut c = make(&d.0, |_| {});
    let now = wall_s();
    let mut b = kalshi_core::book::Book::new("T");
    let s: Value =
        serde_json::from_str(&snapshot(1, 1, "T", &[(0.5, 10.0)], &[(0.4, 10.0)])).unwrap();
    b.apply_snapshot(&s["msg"], Some(1), Some(1), Some(200));
    c.books.insert("T".into(), b);
    c.books
        .insert("U".into(), kalshi_core::book::Book::new("U"));
    c.on_disconnect(now, "ConnectionClosed", "x");
    assert!(c.books.is_empty());
    c.on_connected(now);
    assert_eq!(c.gap_pending.keys().collect::<Vec<_>>(), vec!["T"]);
    c.handle_text(
        &with_clock(
            snapshot(9, 1, "T", &[(0.6, 1.0)], &[(0.3, 1.0)]),
            Some(212),
            false,
        ),
        wall_ns(),
        mono_ns(),
    );
    assert_eq!(
        (c.clock_gap_n, c.clock_gap_sum, c.clock_gap_max),
        (1, 12, 12)
    );
    assert!(c.gap_pending.is_empty());
    assert_eq!(c.last_gap_round.as_ref().unwrap().reason, "reconnect");
}

#[test]
fn pending_expires_only_while_connected() {
    let d = Tmp::new("ckexp");
    let mut c = make(&d.0, |_| {});
    c.gap_pending
        .insert("T".into(), (Some(5), mono_s() - 999.0));
    c.gap_round = Some(GapRound {
        reason: "seq_gap".into(),
        ..Default::default()
    });
    c.expire_gap_pending();
    assert!(c.gap_pending.contains_key("T"));
    c.conn_started = Some(mono_s() - 999.0);
    c.expire_gap_pending();
    assert!(c.gap_pending.is_empty());
    assert!(c.gap_round.is_none());
    assert_eq!(c.last_gap_round.as_ref().unwrap().expired, 1);
    assert_eq!((c.clock_gap_n, c.clock_gap_unknown), (0, 0));
}

#[test]
fn health_clock_fields() {
    let d = Tmp::new("ckhealth");
    let mut c = make(&d.0, |_| {});
    (
        c.clock_gap_n,
        c.clock_gap_sum,
        c.clock_gap_max,
        c.clock_missing,
    ) = (2, 9, 7, 3);
    let now = wall_s();
    let h = c.write_health(now).unwrap();
    let got: Value =
        serde_json::from_str(&std::fs::read_to_string(d.0.join("health.json")).unwrap()).unwrap();
    let keys: Vec<&str> = got
        .as_object()
        .unwrap()
        .keys()
        .map(|s| s.as_str())
        .collect();
    let ck = [
        "clock_gap_n",
        "clock_gap_sum",
        "clock_gap_max",
        "clock_gap_unknown",
        "clock_regress",
        "clock_missing",
        "clock_gap_pending",
    ];
    let i = keys.iter().position(|k| *k == "rest_errors").unwrap();
    assert_eq!(&keys[i + 1..i + 8], &ck[..]);
    assert_eq!(
        (
            got["clock_gap_n"].as_u64(),
            got["clock_gap_sum"].as_u64(),
            got["clock_gap_max"].as_u64(),
            got["clock_missing"].as_u64()
        ),
        (Some(2), Some(9), Some(7), Some(3))
    );
    c.write_health(now + 1.0).unwrap();
    assert_eq!(c.clock_gap_sum, 9);
    assert_eq!(h.seq_gaps, 0);
    c.shutdown(now + 2.0);
}

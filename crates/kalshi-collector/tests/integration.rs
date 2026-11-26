use flate2::read::MultiGzDecoder;
use kalshi_collector::collector::{Collector, Opts};
use kalshi_collector::fake::{start, FakeCfg};
use kalshi_collector::run::{run, RunCfg};
use kalshi_core::backoff::Backoff;
use kalshi_core::rest::Rest;
use kalshi_core::sign::Signer;
use serde_json::Value;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

fn fixture_signer(rsa: bool) -> Signer {
    let fx: Value = serde_json::from_str(include_str!(
        "../../kalshi-core/tests/fixtures/sign_vectors.json"
    ))
    .unwrap();
    Signer::from_pem(
        fx[if rsa { "rsa_pkcs1_pem" } else { "ed25519_pem" }]
            .as_str()
            .unwrap(),
    )
    .unwrap()
}

fn tmpdir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "kalshi-it-{tag}-{}-{}",
        std::process::id(),
        kalshi_collector::clock::wall_ns()
    ));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn files(d: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut st = vec![d.to_path_buf()];
    while let Some(p) = st.pop() {
        for e in std::fs::read_dir(&p).unwrap().flatten() {
            if e.path().is_dir() {
                st.push(e.path());
            } else {
                out.push(e.path());
            }
        }
    }
    out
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

fn opts(d: &Path, stale_s: f64) -> Opts {
    Opts {
        data_dir: d.to_path_buf(),
        raw_trem_max_s: 300.0,
        health_interval_s: 1.0,
        flush_s: 0.5,
        stale_s,
        resync_min_gap_s: 0.5,
        cmd_min_gap_s: 0.01,
        ..Opts::default()
    }
}

fn cfg(url: String, signer: Signer, rest: Option<Rest>) -> RunCfg {
    RunCfg {
        ws_url: url,
        key_id: "test-key-0000".into(),
        signer: Arc::new(signer),
        rest,
        connect_timeout: Duration::from_secs(2),
        backoff: Backoff::new(0.05, 0.2, 60.0),
        ping_every: Duration::from_millis(500),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_to_end_gap_reconnect_and_outputs() {
    let fake = start(
        FakeCfg {
            delta_rate: 400.0,
            gap_after: Some(300),
            drop_after: Some(900),
            verify: Some(Arc::new(fixture_signer(false))),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let d = tmpdir("e2e");
    let rest = Rest::new(
        &fake.rest_base(),
        Some(("test-key-0000".into(), Arc::new(fixture_signer(false)))),
    )
    .unwrap()
    .with_min_interval(Duration::from_millis(5));
    assert_eq!(rest.balance().await.unwrap()["balance"], 12345);
    assert!(rest.exchange_status().await.unwrap()["exchange_active"]
        .as_bool()
        .unwrap());
    let c = Collector::new(opts(&d, 30.0), "demo");
    run(
        c,
        cfg(fake.ws_url(), fixture_signer(false), Some(rest)),
        tokio::time::sleep(Duration::from_millis(4500)),
    )
    .await
    .unwrap();

    let st = &fake.stats;
    assert_eq!(st.auth_fail.load(Ordering::Relaxed), 0);
    assert!(st.ws_conns.load(Ordering::Relaxed) >= 2, "断线后重连");
    assert!(
        st.ob_subscribes.load(Ordering::Relaxed) >= 3,
        "初订 + 断号重订 + 重连后再订"
    );
    assert!(st.unsubscribes.load(Ordering::Relaxed) >= 1);

    let all = files(&d);
    let health: Value =
        serde_json::from_str(&std::fs::read_to_string(d.join("health.json")).unwrap()).unwrap();
    assert!(health["reconnects"].as_u64().unwrap() >= 1, "{health}");
    let hist: Vec<Value> = all
        .iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("health_")
        })
        .flat_map(|p| {
            std::fs::read_to_string(p)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str::<Value>(l).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(hist.len() >= 3);
    assert_eq!(
        hist.iter().map(|h| h["seq_gaps"].as_u64().unwrap()).max(),
        Some(1)
    );
    assert!(hist.iter().any(|h| h["resyncs"].as_u64().unwrap() >= 1));
    assert!(hist
        .iter()
        .any(|h| h["errors"].as_array().unwrap().iter().any(|e| e
            .as_str()
            .unwrap()
            .contains("ConnectionError")
            || e.as_str().unwrap().contains("WsError"))));

    let raw: Vec<Value> = all
        .iter()
        .filter(|p| {
            p.to_string_lossy().ends_with(".jsonl.gz")
                && !p
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("snap_")
        })
        .flat_map(|p| read_gz(p))
        .collect();
    let n_delta = raw
        .iter()
        .filter(|r| r["msg"]["type"] == "orderbook_delta")
        .count();
    assert!(n_delta > 1000, "{n_delta}");
    assert!(raw
        .iter()
        .any(|r| r["channel"] == "cfbenchmarks_value_5hz" && r["ticker"] == "BRTI"));
    assert!(raw.iter().any(|r| r["channel"] == "trade"));
    assert!(raw.iter().any(|r| r["msg"]["type"] == "orderbook_snapshot"));

    let snaps: Vec<Value> = all
        .iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("snap_")
        })
        .flat_map(|p| read_gz(p))
        .collect();
    assert!(snaps.iter().any(|r| r["ticker"] == "KXBTC15M-FAKE-B"
        && r["book_valid"] == true
        && r["yes_bid"].is_f64()));
    assert!(snaps
        .iter()
        .any(|r| r["ticker"] == "KXETH15M-FAKE-E" && r["index_px"].is_f64()));
    let settled: Vec<String> = all
        .iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("settled_")
        })
        .flat_map(|p| {
            std::fs::read_to_string(p)
                .unwrap()
                .lines()
                .map(String::from)
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(settled.len(), 2, "两个系列各一条,且不重复写");
    assert!(
        settled[0].starts_with("{\"ticker\": \"KX")
            && settled[0].contains("\"result\": \"yes\", \"expiration_value\": \"60001.23\""),
        "{}",
        settled[0]
    );
    std::fs::remove_dir_all(&d).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_signature_is_rejected_and_retried() {
    let fake = start(
        FakeCfg {
            verify: Some(Arc::new(fixture_signer(false))),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let d = tmpdir("auth");
    let wrong = Rest::new(
        &fake.rest_base(),
        Some(("k".into(), Arc::new(fixture_signer(true)))),
    )
    .unwrap();
    let e = wrong.balance().await.unwrap_err().to_string();
    assert!(e.contains("401"), "{e}");
    let c = Collector::new(opts(&d, 30.0), "demo");
    run(
        c,
        cfg(fake.ws_url(), fixture_signer(true), None),
        tokio::time::sleep(Duration::from_millis(1200)),
    )
    .await
    .unwrap();
    assert!(fake.stats.auth_fail.load(Ordering::Relaxed) >= 3);
    assert_eq!(fake.stats.ws_conns.load(Ordering::Relaxed), 0);
    let h: Value =
        serde_json::from_str(&std::fs::read_to_string(d.join("health.json")).unwrap()).unwrap();
    assert_eq!(h["connected"], false);
    assert!(h["reconnects"].as_u64().unwrap() >= 3);
    assert!(h["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e.as_str().unwrap().contains("ConnectError")));
    std::fs::remove_dir_all(&d).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_connection_reconnects() {
    let fake = start(
        FakeCfg {
            delta_rate: 0.0,
            trade_rate: 0.0,
            index: false,
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let d = tmpdir("stale");
    let c = Collector::new(opts(&d, 0.3), "demo");
    run(
        c,
        cfg(fake.ws_url(), fixture_signer(false), None),
        tokio::time::sleep(Duration::from_millis(1800)),
    )
    .await
    .unwrap();
    assert!(fake.stats.ws_conns.load(Ordering::Relaxed) >= 2);
    let h: Value =
        serde_json::from_str(&std::fs::read_to_string(d.join("health.json")).unwrap()).unwrap();
    assert!(
        h["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().unwrap().contains("StaleConnection")),
        "{h}"
    );
    std::fs::remove_dir_all(&d).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ladder_mode_end_to_end() {
    use kalshi_collector::ladder::LadderCfg;
    use serde_json::json;
    let now = kalshi_collector::clock::wall_s();
    let close = (now + 240.0).floor();
    let iso = |t: f64| {
        kalshi_core::parse::utc(t)
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    };
    let ev = "KXBTCD-26NOV2600";
    let mut mids = vec![1.0; 8];
    mids.extend([0.9, 0.6, 0.3, 0.05]);
    mids.extend(vec![0.0; 8]);
    let mut rows: Vec<Value> = mids
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let (b, a) = if *m >= 0.995 {
                ("0.9900", "1.0000")
            } else if *m <= 0.005 {
                ("0.0000", "0.0100")
            } else {
                ("", "")
            };
            let (b, a) = if b.is_empty() {
                (format!("{:.4}", m - 0.01), format!("{:.4}", m + 0.01))
            } else {
                (b.to_string(), a.to_string())
            };
            json!({"ticker": format!("{ev}-T{}.99", 60000 + 100 * i), "event_ticker": ev, "status": "active",
                   "strike_type": "greater", "floor_strike": 60000.99 + 100.0 * i as f64 - 1.0,
                   "open_time": iso(close - 3600.0), "close_time": iso(close),
                   "yes_bid": null, "yes_ask": null, "yes_bid_dollars": b, "yes_ask_dollars": a})
        })
        .collect();
    rows.push(json!({"ticker": "KXBTCD-26NOV2600-B60450", "event_ticker": ev, "status": "active", "strike_type": "between",
        "floor_strike": 60400.0, "open_time": iso(close - 3600.0), "close_time": iso(close),
        "yes_bid_dollars": "0.4000", "yes_ask_dollars": "0.4200"}));
    rows.push(json!({"ticker": "KXBTCD-26NOV2717-T60999.99", "event_ticker": "KXBTCD-26NOV2717", "status": "active",
        "strike_type": "greater", "floor_strike": 60999.99, "open_time": iso(now - 6.0 * 86400.0),
        "close_time": iso(now + 2.0 * 86400.0), "yes_bid_dollars": "0.4000", "yes_ask_dollars": "0.4200"}));
    let fake = start(
        FakeCfg {
            markets: vec![],
            close_ts: close,
            delta_rate: 300.0,
            rest_rows: rows,
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let root = tmpdir("ladder");
    let d = root.join("kalshi-hourly");
    let rest = Rest::new(&fake.rest_base(), None)
        .unwrap()
        .with_min_interval(Duration::from_millis(5));
    let lc = LadderCfg {
        series: vec![("KXBTCD".into(), "BTC".into())],
        self_prune_days: 3,
        ..LadderCfg::default()
    };
    kalshi_collector::ladder::prepare_dir(&d, &lc.series, now).unwrap();
    assert!(d.join(kalshi_collector::ladder::MARKER).is_file());
    let old = d.join("2020-01-01");
    std::fs::create_dir_all(&old).unwrap();
    let o = Opts {
        series: vec!["KXBTCD".into()],
        max_markets: 64,
        index_ids: vec!["BRTI".into()],
        orderbook_trem_max_s: Some(900.0),
        raw_trem_max_s: 900.0,
        ladder: Some(lc),
        ..opts(&d, 30.0)
    };
    let c = Collector::new(o, "demo");
    run(
        c,
        cfg(fake.ws_url(), fixture_signer(false), Some(rest)),
        tokio::time::sleep(Duration::from_millis(3500)),
    )
    .await
    .unwrap();

    let want: Vec<String> = (5..=14)
        .map(|i| format!("{ev}-T{}.99", 60000 + 100 * i))
        .collect();
    let health: Value =
        serde_json::from_str(&std::fs::read_to_string(d.join("health.json")).unwrap()).unwrap();
    assert_eq!(health["mode"], "ladder", "{health}");
    let subscribed: Vec<String> = health["subscribed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect();
    assert_eq!(subscribed, want, "{health}");
    assert_eq!(health["orderbook_subscribed"].as_array().unwrap().len(), 10);
    let lad = &health["ladder"]["series"]["KXBTCD"];
    assert_eq!(lad["event"], ev);
    assert_eq!(lad["n_selected"], 10);
    assert_eq!(lad["n_rows"], 22);
    assert_eq!(lad["strike_lo"], 60499.99);
    assert_eq!(lad["strike_hi"], 61399.99);
    assert!(lad["poll_age_s"].as_f64().unwrap() < 10.0);
    assert!(health["ladder"]["pruned_last"]
        .as_array()
        .unwrap()
        .iter()
        .any(|x| x == "2020-01-01"));
    assert!(!old.exists());
    assert_eq!(health["index_ids"], json!(["BRTI"]));
    assert!(fake.stats.ob_subscribes.load(Ordering::Relaxed) >= 1);

    let all = files(&d);
    assert!(all.iter().all(|p| p.starts_with(&d)));
    let raw: Vec<Value> = all
        .iter()
        .filter(|p| {
            p.to_string_lossy().ends_with(".jsonl.gz")
                && !p
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("snap_")
        })
        .flat_map(|p| read_gz(p))
        .collect();
    let tick: std::collections::BTreeSet<String> = raw
        .iter()
        .filter(|r| r["channel"] == "orderbook_delta")
        .filter_map(|r| r["ticker"].as_str().map(String::from))
        .collect();
    assert!(
        !tick.is_empty() && tick.iter().all(|t| want.contains(t)),
        "{tick:?}"
    );
    assert!(raw
        .iter()
        .any(|r| r["channel"] == "cfbenchmarks_value_5hz" && r["ticker"] == "BRTI"));
    let snaps: Vec<Value> = all
        .iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("snap_")
        })
        .flat_map(|p| read_gz(p))
        .collect();
    assert!(!snaps.is_empty());
    assert!(snaps
        .iter()
        .all(|r| want.contains(&r["ticker"].as_str().unwrap().to_string()) && r["coin"] == "BTC"));
    assert!(snaps
        .iter()
        .any(|r| r["book_valid"] == true && r["index_px"].is_f64() && r["strike"] == 60499.99));
    assert!(!all.iter().any(|p| p
        .file_name()
        .unwrap()
        .to_string_lossy()
        .starts_with("settled_")));
    std::fs::remove_dir_all(&root).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alarm_with_hanging_feishu_does_not_affect_recording() {
    use kalshi_collector::alarm::{Alarm, AlarmCfg, FeishuNotifier, Notify};
    use std::sync::Mutex;
    struct Tap(FeishuNotifier, Arc<Mutex<Vec<String>>>);
    impl Notify for Tap {
        fn notify(&self, t: &str) -> bool {
            self.1.lock().unwrap().push(t.to_string());
            self.0.notify(t)
        }
    }
    let hang = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", hang.local_addr().unwrap());
    tokio::spawn(async move {
        let mut keep = Vec::new();
        while let Ok((s, _)) = hang.accept().await {
            keep.push(s);
        }
    });
    std::env::set_var("PQ_FEISHU_BASE", &base);
    let d = tmpdir("alarm");
    let conf = d.join("notify");
    std::fs::create_dir_all(&conf).unwrap();
    std::fs::write(conf.join("sec"), "x").unwrap();
    std::fs::write(
        conf.join("n.env"),
        "FEISHU_APP_ID=a\nFEISHU_APP_SECRET_FILE=sec\nFEISHU_RECEIVE_ID_TYPE=open_id\nFEISHU_RECEIVE_ID=r\n",
    )
    .unwrap();

    let fake = start(
        FakeCfg {
            delta_rate: 400.0,
            gap_after: Some(300),
            drop_after: Some(900),
            verify: Some(Arc::new(fixture_signer(false))),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let rest = Rest::new(
        &fake.rest_base(),
        Some(("test-key-0000".into(), Arc::new(fixture_signer(false)))),
    )
    .unwrap()
    .with_min_interval(Duration::from_millis(5));
    let data = d.join("data");
    let mut c = Collector::new(opts(&data, 30.0), "demo");
    let sent = Arc::new(Mutex::new(Vec::new()));
    let tap = Tap(FeishuNotifier::spawn(conf.join("n.env")), sent.clone());
    c.alarm = Some(Alarm::new(
        AlarmCfg {
            window_s: 60.0,
            loss_ratio: 0.01,
            min_samples: 1,
            ..AlarmCfg::default()
        },
        Box::new(tap),
        kalshi_collector::clock::wall_s(),
    ));
    run(
        c,
        cfg(fake.ws_url(), fixture_signer(false), Some(rest)),
        tokio::time::sleep(Duration::from_millis(4500)),
    )
    .await
    .unwrap();
    let got = sent.lock().unwrap().clone();
    assert!(got.iter().any(|t| t.contains("断了号")), "{got:?}");
    let all = files(&data);
    let n_delta: usize = all
        .iter()
        .filter(|p| {
            p.to_string_lossy().ends_with(".jsonl.gz")
                && !p
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("snap_")
        })
        .flat_map(|p| read_gz(p))
        .filter(|r| r["msg"]["type"] == "orderbook_delta")
        .count();
    assert!(n_delta > 1000, "{n_delta}");
    assert!(all.iter().any(|p| p
        .file_name()
        .unwrap()
        .to_string_lossy()
        .starts_with("snap_")));
    std::fs::remove_dir_all(&d).ok();
}

#[test]
fn default_collector_has_no_alarm_and_tick_is_noop() {
    let d = tmpdir("noalarm");
    let mut c = Collector::new(opts(&d, 30.0), "demo");
    assert!(c.alarm.is_none());
    let before = (c.seq_gaps, c.reconnects, c.raw_dropped_budget, c.resyncs);
    c.alarm_tick(kalshi_collector::clock::wall_s(), false);
    assert!(c.alarm.is_none());
    assert_eq!(
        before,
        (c.seq_gaps, c.reconnects, c.raw_dropped_budget, c.resyncs)
    );
    std::fs::remove_dir_all(&d).ok();
}

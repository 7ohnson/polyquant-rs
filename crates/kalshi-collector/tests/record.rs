//! The whole recorder against the fake exchange: real handshake, real event loop, real files.

use flate2::read::MultiGzDecoder;
use kalshi_collector::collector::{Collector, Opts};
use kalshi_collector::run::{run, RunCfg};
use kalshi_core::backoff::Backoff;
use kalshi_core::creds::Credentials;
use kalshi_core::fake::{start, FakeCfg, FakeServer};
use kalshi_core::rest::Rest;
use kalshi_core::sign::Signer;
use serde_json::Value;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

fn signer(seed: u8) -> Arc<Signer> {
    let k = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
    Arc::new(Signer::Ed25519(Box::new(k)))
}

fn tmpdir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("kalshi-record-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

/// JSON lines of every file whose path relative to `d` satisfies `pred`.
fn lines(d: &Path, pred: impl Fn(&str) -> bool) -> Vec<Value> {
    let mut dirs = vec![d.to_path_buf()];
    let mut out = Vec::new();
    while let Some(p) = dirs.pop() {
        for e in std::fs::read_dir(&p).unwrap().flatten() {
            let f = e.path();
            if f.is_dir() {
                dirs.push(f);
                continue;
            }
            if !pred(f.strip_prefix(d).unwrap().to_str().unwrap()) {
                continue;
            }
            let mut s = String::new();
            let file = std::fs::File::open(&f).unwrap();
            if f.extension().is_some_and(|x| x == "gz") {
                MultiGzDecoder::new(file).read_to_string(&mut s).unwrap();
            } else {
                std::io::BufReader::new(file)
                    .read_to_string(&mut s)
                    .unwrap();
            }
            out.extend(
                s.lines()
                    .map(|l| serde_json::from_str::<Value>(l).expect("complete line")),
            );
        }
    }
    out
}

async fn record(fake: &FakeServer, d: &Path, key: u8, stale_s: f64, ms: u64) {
    let c = Collector::new(
        Opts {
            data_dir: d.to_path_buf(),
            health_interval_s: 1.0,
            flush_s: 0.5,
            stale_s,
            resync_min_gap_s: 0.5,
            cmd_min_gap_s: 0.01,
            ..Opts::default()
        },
        "demo",
    );
    let cfg = RunCfg {
        ws_url: fake.ws_url(),
        creds: Credentials {
            key_id: "test-key".into(),
            signer: signer(key),
            env: None,
        },
        rest: Some(
            Rest::new(&fake.rest_base(), None)
                .unwrap()
                .with_min_interval(Duration::from_millis(5)),
        ),
        connect_timeout: Duration::from_secs(2),
        backoff: Backoff::new(0.05, 0.2, 60.0),
        ping_every: Duration::from_millis(500),
    };
    run(c, cfg, tokio::time::sleep(Duration::from_millis(ms)))
        .await
        .unwrap();
}

fn health(d: &Path) -> Value {
    serde_json::from_str(&std::fs::read_to_string(d.join("health.json")).unwrap()).unwrap()
}

fn errors_contain(h: &Value, text: &str) -> bool {
    let e = h["errors"].as_array().unwrap();
    e.iter().any(|e| e.as_str().unwrap().contains(text))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_through_a_gap_and_a_reconnect() {
    let fake = start(
        FakeCfg {
            delta_rate: 400.0,
            gap_after: Some(300),
            drop_after: Some(900),
            verify: Some(signer(7)),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let d = tmpdir("e2e");
    record(&fake, &d, 7, 30.0, 4500).await;

    let st = &fake.stats;
    assert_eq!(st.auth_fail.load(Ordering::Relaxed), 0);
    assert_eq!(st.ws_conns.load(Ordering::Relaxed), 2);
    assert_eq!(
        st.ob_subscribes.load(Ordering::Relaxed),
        3,
        "first, after the gap, after the reconnect"
    );
    let h = health(&d);
    assert_eq!(h["reconnects"], 1, "{h}");
    assert_eq!((&h["seq_gaps"], &h["resyncs"]), (&1.into(), &1.into()));
    assert_eq!(h["exchange_active"], true);
    assert!(lines(&d, |p| p.starts_with("health_")).len() >= 4);

    let raw = lines(&d, |p| p.contains('/'));
    let n = |ch: &str| raw.iter().filter(|r| r["channel"] == ch).count();
    assert!(n("orderbook_delta") > 1000, "{}", n("orderbook_delta"));
    assert!(n("trade") > 0 && n("ticker") > 0 && n("cfbenchmarks_value") > 0);
    assert!(raw
        .iter()
        .any(|r| r["channel"] == "cfbenchmarks_value_5hz" && r["ticker"] == "BRTI"));
    assert!(raw.iter().any(|r| r["msg"]["type"] == "orderbook_snapshot"));

    let snaps = lines(&d, |p| p.starts_with("snap_"));
    assert!(snaps.iter().any(|r| r["ticker"] == "KXBTC15M-FAKE-B"
        && r["book_valid"] == true
        && r["yes_bid"].is_f64()));
    assert!(snaps
        .iter()
        .any(|r| r["ticker"] == "KXETH15M-FAKE-E" && r["index_px"].is_f64()));
    let settled = lines(&d, |p| p.starts_with("settled_"));
    assert_eq!(settled.len(), 2);
    assert_eq!(settled[0]["result"], "yes");
    assert_eq!(settled[0]["expiration_value"], "60001.23");

    // A restart appends to the same files and repeats no settlement.
    record(&fake, &d, 7, 30.0, 1200).await;
    assert_eq!(lines(&d, |p| p.starts_with("settled_")).len(), 2);
    assert!(lines(&d, |p| p.contains('/')).len() > raw.len());
    std::fs::remove_dir_all(&d).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_key_is_retried_and_reported() {
    let fake = start(
        FakeCfg {
            verify: Some(signer(7)),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let d = tmpdir("auth");
    record(&fake, &d, 8, 30.0, 1200).await;
    assert!(fake.stats.auth_fail.load(Ordering::Relaxed) >= 3);
    assert_eq!(fake.stats.ws_conns.load(Ordering::Relaxed), 0);
    let h = health(&d);
    assert_eq!(h["connected"], false);
    assert!(h["reconnects"].as_u64().unwrap() >= 3);
    assert!(errors_contain(&h, "401"), "{h}");
    std::fs::remove_dir_all(&d).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silent_connection_is_replaced() {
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
    record(&fake, &d, 7, 0.3, 1800).await;
    assert!(fake.stats.ws_conns.load(Ordering::Relaxed) >= 2);
    let h = health(&d);
    assert!(errors_contain(&h, "no data for 0.3 s"), "{h}");
    std::fs::remove_dir_all(&d).ok();
}

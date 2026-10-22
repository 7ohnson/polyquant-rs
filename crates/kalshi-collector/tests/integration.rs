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

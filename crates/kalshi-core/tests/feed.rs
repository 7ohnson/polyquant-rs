//! Both live feeds and the spot feed against local servers.

use futures_util::{SinkExt, StreamExt};
use kalshi_core::backoff::Backoff;
use kalshi_core::creds::Credentials;
use kalshi_core::fake::{start, FakeCfg, FakeServer};
use kalshi_core::feed::{run, run_keyless, FeedCfg};
use kalshi_core::sign::Signer;
use kalshi_core::{spot, wall_s};
use market::{Event, Side};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const BTC: &str = "KXBTC15M-FAKE-B";

fn signer(seed: u8) -> Arc<Signer> {
    let k = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
    Arc::new(Signer::Ed25519(Box::new(k)))
}

fn creds(seed: u8) -> Credentials {
    Credentials {
        key_id: "test-key".into(),
        signer: signer(seed),
        env: Some("demo".into()),
    }
}

fn cfg(fake: &FakeServer) -> FeedCfg {
    FeedCfg {
        rest_base: fake.rest_base(),
        ws_url: fake.ws_url(),
        min_request_gap: Duration::from_millis(5),
        poll_every: Duration::from_millis(100),
        backoff: Backoff::new(0.05, 0.1, 60.0),
        ..FeedCfg::new(&["btc", "ETH"], "demo").unwrap()
    }
}

/// Collect until `done` says so; panics after ten seconds.
async fn collect(rx: &mut mpsc::Receiver<Event>, done: impl Fn(&[Event]) -> bool) -> Vec<Event> {
    let mut v = Vec::new();
    let r = tokio::time::timeout(Duration::from_secs(10), async {
        while !done(&v) {
            v.push(rx.recv().await.expect("feed ended"));
        }
    })
    .await;
    assert!(r.is_ok(), "timed out after {} events", v.len());
    v
}

fn settled(v: &[Event]) -> bool {
    let n = |e: &&Event| matches!(e, Event::Settled { .. });
    v.iter().filter(n).count() == 2
}

fn is_book(e: &Event, id: &str) -> bool {
    matches!(e, Event::Book { market, .. } if market == id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_feed_survives_a_gap_and_a_drop_and_settles() {
    let fake = start(
        FakeCfg {
            close_ts: (wall_s() + 4.0).ceil(),
            delta_rate: 400.0,
            gap_after: Some(200),
            drop_after: Some(600),
            verify: Some(signer(7)),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let (tx, mut rx) = mpsc::channel(1000);
    let h = tokio::spawn(run(cfg(&fake), creds(7), tx));
    let v = collect(&mut rx, settled).await;

    let at = |f: &dyn Fn(&Event) -> bool| v.iter().position(f).expect("event missing");
    let meta = v
        .iter()
        .find_map(|e| match e {
            Event::Market { meta, .. } if meta.id == BTC => Some(meta.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!((meta.asset.as_str(), meta.strike), ("BTC", Some(60000.0)));
    assert_eq!(meta.close_ts - meta.open_ts, 900);
    let market = at(&|e| matches!(e, Event::Market { meta, .. } if meta.id == BTC));
    assert!(market < at(&|e| is_book(e, BTC)), "Market precedes Book");
    for asset in ["BTC", "ETH"] {
        at(&|e| matches!(e, Event::Index { asset: a, px, .. } if a == asset && *px > 0.0));
    }
    // The gap and the drop are both reported, and books come back after each.
    let downs: Vec<(usize, &str)> = v
        .iter()
        .enumerate()
        .filter_map(|(i, e)| match e {
            Event::Feed {
                connected: false,
                detail,
                ..
            } => Some((i, detail.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(downs.len(), 2, "{downs:?}");
    assert!(downs[0].1.contains("sequence gap"));
    for (i, _) in &downs {
        assert!(v[*i..].iter().any(|e| is_book(e, BTC)));
    }
    assert!(v
        .windows(2)
        .all(|w| w[0].recv_ns() <= w[1].recv_ns() + 50_000_000));
    assert!(v
        .iter()
        .any(|e| matches!(e, Event::Settled { market, result: Side::Up, .. } if market == BTC)));
    assert_eq!(fake.stats.auth_fail.load(Ordering::Relaxed), 0);
    assert_eq!(fake.stats.ws_conns.load(Ordering::Relaxed), 2);
    // Dropping the receiver ends the feed.
    drop(rx);
    tokio::time::timeout(Duration::from_secs(2), h)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_key_and_silence_are_reported() {
    let quiet = FakeCfg {
        delta_rate: 0.0,
        trade_rate: 0.0,
        index: false,
        verify: Some(signer(7)),
        ..FakeCfg::default()
    };
    let fake = start(quiet, 0, 0).await.unwrap();
    let down = |v: &[Event], text: &str| {
        v.iter().any(
            |e| matches!(e, Event::Feed { connected: false, detail, .. } if detail.contains(text)),
        )
    };
    let (tx, mut rx) = mpsc::channel(1000);
    tokio::spawn(run(cfg(&fake), creds(8), tx));
    collect(&mut rx, |v| down(v, "401")).await;

    let mut c = cfg(&fake);
    c.stale_after = Duration::from_millis(300);
    let (tx, mut rx) = mpsc::channel(1000);
    tokio::spawn(run(c, creds(7), tx));
    collect(&mut rx, |v| down(v, "no data for")).await;

    // A demo key never reaches the production host.
    let (tx, _rx) = mpsc::channel(1);
    let c = FeedCfg::new(&["BTC"], "prod").unwrap();
    assert!(run(c, creds(7), tx).await.is_err());
    assert!(FeedCfg::new(&["PEPE"], "prod").is_err());
    assert!(FeedCfg::new(&["BTC"], "staging").is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyless_feed_polls_books_and_settles() {
    let fake = start(
        FakeCfg {
            close_ts: (wall_s() + 1.0).ceil(),
            ..FakeCfg::default()
        },
        0,
        0,
    )
    .await
    .unwrap();
    let (tx, mut rx) = mpsc::channel(1000);
    tokio::spawn(run_keyless(cfg(&fake), tx));
    let v = collect(&mut rx, settled).await;
    let feed: Vec<&Event> = v
        .iter()
        .filter(|e| matches!(e, Event::Feed { .. }))
        .collect();
    assert!(
        matches!(feed[..], [Event::Feed { connected: true, detail, .. }] if detail.contains("no index"))
    );
    assert!(!v.iter().any(|e| matches!(e, Event::Index { .. })));
    let books: Vec<&Event> = v.iter().filter(|e| is_book(e, BTC)).collect();
    assert_eq!(books.len(), 1, "an unchanged book is not repeated");
    let Event::Book { book, .. } = books[0] else {
        unreachable!()
    };
    assert_eq!(book.best_bid(Side::Up).unwrap().px, 0.49);
    assert_eq!(book.best_ask(Side::Up).unwrap().px, 0.51);
    assert_eq!(fake.stats.ws_conns.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn spot_feed_subscribes_and_reconnects() {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", l.local_addr().unwrap());
    tokio::spawn(async move {
        // Every connection gets one price and is then dropped.
        for px in 100..=u32::MAX {
            let (s, _) = l.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(s).await.unwrap();
            let sub = ws.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(sub.contains("BTC-USD") && sub.contains("ticker"), "{sub}");
            let t = format!(
                r#"{{"type":"ticker","product_id":"BTC-USD","price":"{px}","time":"2023-11-14T22:13:20Z"}}"#
            );
            ws.send(Message::Text(t.into())).await.unwrap();
        }
    });
    let (tx, mut rx) = mpsc::channel(10);
    tokio::spawn(async move { spot::run(&["BTC"], &url, tx).await });
    let v = collect(&mut rx, |v| v.len() == 2).await;
    let px: Vec<f64> = v
        .iter()
        .map(|e| match e {
            Event::Index { px, .. } => *px,
            e => panic!("{e:?}"),
        })
        .collect();
    assert_eq!(px, [100.0, 101.0]);
}

//! End to end without a network: synthetic tape -> engine -> risk -> paper gateway -> ledger.

use bot::config::Config;
use bot::driver::{Clock, Driver, Gw};
use bot::paper::PaperGateway;
use bot::{synth, tape};
use market::{Event, Gateway};
use std::path::PathBuf;
use strategy::Engine;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("polyquant-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn config() -> Config {
    Config::load(&PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/kalshi.json"))
        .unwrap()
}

async fn run(cfg: &Config, db: PathBuf, events: Vec<Event>) -> Driver {
    let start = events[0].recv_ns().div_euclid(1_000_000_000);
    let gw = PaperGateway::open(
        &db,
        "paper/kalshi",
        cfg.paper.latency_ms,
        cfg.paper.balance_usd,
    )
    .unwrap();
    let mut d = Driver::new(
        Engine::new(cfg.strategy.clone(), start).unwrap(),
        cfg.risk.clone(),
        Gw::Paper(gw),
        Clock::Tape,
    );
    d.gw.recover().await.unwrap();
    for e in events {
        d.on_event(e).await.unwrap();
    }
    d
}

#[tokio::test]
async fn a_tape_file_replays_to_the_same_result() {
    let dir = dir("replay");
    let cfg = config();
    let events = synth::tape(12, 7);
    let path = dir.join("t.jsonl.gz");
    let mut w = tape::TapeWriter::create(&path).unwrap();
    for e in &events {
        w.write(e).unwrap();
    }
    drop(w);
    assert!(
        tape::TapeWriter::create(&path).is_err(),
        "must not overwrite"
    );

    let a = run(&cfg, dir.join("a.sqlite"), events).await;
    let back: Vec<Event> = tape::read(&path).unwrap().map(Result::unwrap).collect();
    let b = run(&cfg, dir.join("b.sqlite"), back).await;
    assert!(a.stats.orders > 0, "the demo tape must trade");
    assert_eq!(a.stats, b.stats);

    // Ledger and report agree, and nothing is left in flight.
    let acc = a.gw.account(0.0).unwrap();
    let sum: f64 = a.stats.pnl.iter().sum();
    assert!((acc.total_pnl - sum).abs() < 1e-6);
    assert_eq!((acc.unknown, acc.exposure_usd), (0, 0.0));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn the_total_loss_limit_latches_a_halt_that_survives_a_restart() {
    let dir = dir("halt");
    let mut cfg = config();
    // Any settled loss is too much.
    cfg.risk.total_loss_halt_usd = -0.01;
    let db = dir.join("a.sqlite");
    let mut events = synth::tape(12, 7);
    // Settle every market the wrong way round so that the rules lose.
    for e in &mut events {
        if let Event::Settled { result, .. } = e {
            *result = result.opposite();
        }
    }
    let d = run(&cfg, db.clone(), events.clone()).await;
    let first = d.gw.account(0.0).unwrap();
    assert_eq!(first.halted.as_deref(), Some("total_loss"));
    drop(d);

    // Same ledger, looser limit, later markets: the halt still stands.
    cfg.risk.total_loss_halt_usd = -1e6;
    for e in &mut events {
        shift(e, 900 * 100);
    }
    let d = run(&cfg, db, events).await;
    assert_eq!(d.stats.orders, 0);
    assert!(d.stats.blocked > 0);
    assert_eq!(d.gw.account(0.0).unwrap().total_pnl, first.total_pnl);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn quotes_that_stopped_moving_are_not_traded() {
    let dir = dir("frozen");
    let cfg = config();
    // Books stop 60 s before every close. Index prices keep coming, so the feed as a whole looks alive.
    let events = synth::tape(40, 3).into_iter().filter(
        |e| !matches!(e, Event::Book { recv_ns, .. } if recv_ns / 1_000_000_000 % 900 >= 840),
    );
    let db = dir.join("a.sqlite");
    let d = run(&cfg, db.clone(), events.collect()).await;
    for o in journal::Ledger::attach(&db).unwrap().orders().unwrap() {
        let age = o.created - (o.close_ts - 60) as f64;
        assert!(
            age <= cfg.risk.max_book_age_s,
            "{} on a {age} s old book",
            o.intent
        );
    }
    assert!(d.stats.blocked > 0);
    std::fs::remove_dir_all(dir).unwrap();
}

fn shift(e: &mut Event, s: i64) {
    let ns = s * 1_000_000_000;
    match e {
        Event::Market { recv_ns, meta } => {
            *recv_ns += ns;
            meta.open_ts += s;
            meta.close_ts += s;
            meta.id.push('b');
        }
        Event::Book {
            recv_ns, market, ..
        }
        | Event::Settled {
            recv_ns, market, ..
        } => {
            *recv_ns += ns;
            market.push('b');
        }
        Event::Index {
            recv_ns, src_ts, ..
        } => {
            *recv_ns += ns;
            *src_ts += s as f64;
        }
        Event::Feed { recv_ns, .. } => *recv_ns += ns,
    }
}

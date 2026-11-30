mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{Action, ExecError, RecoverReport, Side};
use kalshi_journal::PyNum;
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV271215-15";

fn wal_commits(path: &std::path::Path) -> usize {
    let wal = path.with_extension("sqlite-wal");
    let b = std::fs::read(&wal).unwrap_or_default();
    if b.len() < 32 {
        return 0;
    }
    let be = |o: usize| u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]);
    let page = be(8) as usize;
    let (s1, s2) = (be(16), be(20));
    let mut n = 0;
    let mut o = 32;
    while o + 24 + page <= b.len() {
        if be(o + 8) != s1 || be(o + 12) != s2 {
            break;
        }
        if be(o + 4) != 0 {
            n += 1;
        }
        o += 24 + page;
    }
    n
}

#[tokio::test]
async fn prepare_is_one_commit_before_post() {
    let h = H::new(1000.0, "prep-one").await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(10),
    });
    let mut a = h.exec_with(kalshi_exec::ExecConfig {
        post_timeout: Duration::from_secs(5),
        ..cfg()
    });
    a.recover().await.unwrap();
    let c0 = wal_commits(&h.path);
    let r = tokio::time::timeout(
        Duration::from_millis(400),
        a.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45)),
    )
    .await;
    assert!(r.is_err(), "POST 在等回执时被打断");
    assert_eq!(h.ex.creates(), 1, "请求已到交易所");
    let c1 = wal_commits(&h.path);
    assert_eq!(c1 - c0, 1, "发单前只提交一次(WAL 提交帧 {c0} → {c1})");
    assert_eq!(row(&a, "o1").status, "SUBMITTING");
    assert_eq!(kinds(&a, "o1"), ["SUBMITTING"]);
}

#[tokio::test]
async fn prepare_commit_is_in_wal_before_post_and_sync_restored() {
    let h = H::new(1000.0, "prep-nosync").await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(10),
    });
    let mut a = h.exec_with(kalshi_exec::ExecConfig {
        post_timeout: Duration::from_secs(5),
        ..cfg()
    });
    a.recover().await.unwrap();
    let r = tokio::time::timeout(
        Duration::from_millis(400),
        a.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45)),
    )
    .await;
    assert!(r.is_err(), "POST 在等回执时被打断");
    assert_eq!(h.ex.creates(), 1, "请求已到交易所");
    let other = kalshi_journal::Ledger::open_read_only(&h.path).unwrap();
    let st = other.rows().unwrap().into_iter().find(|r| r.intent == "o1").expect("另一个连接读得到发单前的记录").status;
    assert_eq!(st, "SUBMITTING");
    let sync: i64 = a.ledger().conn().query_row("PRAGMA synchronous", [], |r| r.get(0)).unwrap();
    assert_eq!(sync, 2, "提交后恢复 FULL");

    let h = H::new(1000.0, "prep-nosync-ack").await;
    let mut a = h.ready().await;
    a.submit(req("o2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45)).await.unwrap();
    let t = a.submit_timing("o2").expect("过了 prepare");
    assert!(t.wal_sync_ms.is_finite() && t.wal_sync_ms >= 0.0, "WAL 落盘用时 {}", t.wal_sync_ms);
    assert_eq!(row(&a, "o2").status, "FILLED");
    assert!(kinds(&a, "o2").contains(&"ack".to_string()), "{:?}", kinds(&a, "o2"));
    let sync: i64 = a.ledger().conn().query_row("PRAGMA synchronous", [], |r| r.get(0)).unwrap();
    assert_eq!(sync, 2, "回执落账后仍是 FULL");
}

#[tokio::test]
async fn prepare_failure_rolls_back_row_and_sends_nothing() {
    let h = H::new(1000.0, "prep-fail").await;
    let mut a = h.ready().await;
    a.ledger()
        .conn()
        .execute_batch(
            "CREATE TRIGGER inj BEFORE UPDATE OF status ON orders WHEN NEW.status='SUBMITTING' \
             BEGIN SELECT RAISE(ABORT, 'inject'); END;",
        )
        .unwrap();
    let r = a
        .submit(req("f1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45))
        .await;
    assert!(matches!(r, Err(ExecError::Journal(_))), "{r:?}");
    assert_eq!(h.ex.creates(), 0, "没发");
    assert!(a.ledger().rows().unwrap().is_empty(), "整行回滚,不留 PREPARING");
    assert!(kinds(&a, "f1").is_empty(), "也没有 SUBMITTING 事件");
    assert!(!a.ledger().in_transaction(), "事务已收掉");
    a.ledger()
        .conn()
        .execute_batch("DROP TRIGGER inj;")
        .unwrap();
    let r = a
        .submit(req("f1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45))
        .await;
    assert!(matches!(r, Err(ExecError::AlreadySent(_))), "{r:?}");
    assert_eq!(h.ex.creates(), 0);
    a.submit(req("f2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45))
        .await
        .unwrap();
    assert_eq!(h.ex.creates(), 1);
    drop(a);
    let mut b = h.exec();
    let rep = b.recover().await.unwrap();
    assert_eq!(
        rep,
        RecoverReport {
            unsent_cancelled: 0,
            unknown: 0,
            open: 0
        }
    );
    assert!(b.ledger().rows().unwrap().iter().all(|r| r.intent != "f1"));
}

#[tokio::test]
async fn prepare_refuses_inside_outer_transaction() {
    let h = H::new(1000.0, "prep-nested").await;
    let mut a = h.ready().await;
    a.ledger().conn().execute_batch("BEGIN").unwrap();
    let r = a
        .submit(req("n1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45))
        .await;
    assert!(matches!(r, Err(ExecError::Journal(_))), "{r:?}");
    assert_eq!(h.ex.creates(), 0);
    a.ledger().conn().execute_batch("ROLLBACK").unwrap();
    assert!(a.ledger().rows().unwrap().is_empty());
}

#[tokio::test]
async fn wal_sync_error_latches_and_refuses_next_submit() {
    let h = H::new(1000.0, "wal-err").await;
    let mut a = h.ready().await;
    std::fs::remove_file(a.ledger().wal_path()).unwrap();
    let _ = a.submit(req("w1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45)).await;
    assert!(a.submit_timing("w1").expect("过了 prepare").wal_sync_ms.is_nan());
    let evs: Vec<String> = a.ledger().events().unwrap().into_iter().map(|x| x.kind).collect();
    assert!(evs.iter().any(|k| k == "wal_sync_error"), "{evs:?}");
    assert_eq!(a.ledger().halt().unwrap().as_deref(), Some("journal_error"));
    let r = a.submit(req("w2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45)).await;
    assert!(matches!(r, Err(ExecError::Journal(_))), "{r:?}");
    assert_eq!(h.ex.creates(), 1, "第二单没发");
}

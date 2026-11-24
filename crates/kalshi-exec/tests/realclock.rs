mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{Action, Clock, ExecConfig, Executor, Side, SystemClock};
use kalshi_journal::PyNum;
use std::sync::Arc;
use std::time::{Duration, Instant};

const MK: &str = "KXSOL15M-26NOV240200-00";

fn real(h: &H, c: ExecConfig) -> (Executor, Arc<SystemClock>) {
    let clock = Arc::new(SystemClock::new());
    let e = Executor::new(h.ledger(), h.rest(), clock.clone(), c).unwrap();
    (e, clock)
}

fn fresh(intent: &str, now: f64) -> kalshi_exec::OrderReq {
    let mut r = req(intent, MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5);
    r.ts = now;
    r.close_ts = now + 600.0;
    r
}

#[tokio::test]
async fn tick_and_poll_do_not_sleep_in_backoff() {
    let h = H::new(1000.0, "real-backoff").await;
    let (mut e, clock) = real(
        &h,
        ExecConfig {
            reconcile_delay_s: 0.0,
            ..cfg()
        },
    );
    e.recover().await.unwrap();
    let now = clock.wall();
    for i in ["a", "b"] {
        e.submit(fresh(i, now)).await.unwrap();
    }
    h.ex.with(|s| s.get_429.push_back(Some("6".into())));
    let t = Instant::now();
    let rep = tokio::time::timeout(Duration::from_secs(3), e.tick())
        .await
        .expect("tick 在退避里睡了")
        .unwrap();
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert_eq!(
        (rep.reconciled, rep.reconcile_failed, rep.deferred),
        (0, 0, 2),
        "第一个查单遇 429 不算失败、原样留到下一轮,第二个也延到下一轮"
    );
    assert_eq!(e.pending_reconciles(), 2, "两笔都留着");
    assert!(events_of(&e, "reconcile_failed").is_empty(), "429 不计尝试");
    e.track_market("KXSOL15M-PAST", clock.wall() - 10.0);
    let t = Instant::now();
    let s = tokio::time::timeout(Duration::from_secs(3), e.poll_settlements())
        .await
        .expect("结算轮询在退避里睡了")
        .unwrap();
    assert!(s.is_empty());
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert!(e.limiter().backoff_left(clock.mono()) > 4.0);
}

#[tokio::test]
async fn real_get_timeout_path() {
    let h = H::new(1000.0, "real-timeout").await;
    let (mut e, clock) = real(
        &h,
        ExecConfig {
            reconcile_delay_s: 0.0,
            get_timeout: Duration::from_millis(300),
            reconcile_retry_s: vec![0.0],
            ..cfg()
        },
    );
    e.recover().await.unwrap();
    h.ex.push_script(OrderScript::Fill);
    e.submit(fresh("t1", clock.wall())).await.unwrap();
    h.ex.with(|s| {
        s.get_hold = 1;
        s.get_hold_for = Duration::from_secs(3);
    });
    let t = Instant::now();
    e.tick().await.unwrap();
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    let ev = events_of(&e, "reconcile_failed");
    assert_eq!(ev.len(), 1);
    assert!(ev[0].data.contains("Timeout"), "{}", ev[0].data);
    e.tick().await.unwrap();
    assert_eq!(events_of(&e, "reconcile").len(), 1);
}

#[tokio::test]
async fn six_due_reconciles_tick_is_fast() {
    let h = H::new(1000.0, "real-six").await;
    let (mut e, clock) = real(
        &h,
        ExecConfig {
            reconcile_delay_s: 0.0,
            ..cfg()
        },
    );
    e.recover().await.unwrap();
    let now = clock.wall();
    for i in 0..6 {
        e.submit(fresh(&format!("s{i}"), now)).await.unwrap();
    }
    let mut done = 0;
    let mut rounds = 0;
    let mut worst = Duration::ZERO;
    while e.pending_reconciles() > 0 {
        rounds += 1;
        assert!(rounds <= 6, "6 轮内应做完");
        let t = Instant::now();
        let rep = e.tick().await.unwrap();
        worst = worst.max(t.elapsed());
        assert_eq!(rep.reconcile_failed, 0);
        done += rep.reconciled;
        let t = Instant::now();
        let _ = e.balance().await;
        worst = worst.max(t.elapsed());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(done, 6);
    assert!(worst < Duration::from_millis(50), "最慢一轮 {worst:?}");
    assert!(rounds >= 3, "令牌桶 2 次/秒:6 笔至少 3 轮,实际 {rounds}");
}

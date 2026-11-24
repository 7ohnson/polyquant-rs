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
        rep.reconciled, 1,
        "第一个查单遇 429 记失败,第二个延到下一轮"
    );
    assert_eq!(e.pending_reconciles(), 2, "失败的排了重试,延后的留着");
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

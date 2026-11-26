mod common;

use common::*;
use kalshi_exec::{
    settle_checks, settle_verify_tried, Action, Executor, ManualSettle, OperatorDesk, SettleCheck,
    Side, SETTLE_VERIFY_MAX_S,
};
use kalshi_journal::PyNum;
use serde_json::{json, Value};

const MK: &str = "KXBTC15M-26NOV250145-45";

fn desk(h: &H) -> OperatorDesk {
    let mut l = h.ledger();
    let c = h.clock.clone();
    l.set_clock(move || kalshi_exec::Clock::wall(&*c));
    OperatorDesk::new(l)
}

fn data(e: &kalshi_journal::EventRow) -> Value {
    serde_json::from_str(&e.data).unwrap()
}

async fn manual_pending(h: &H, intent: &str) -> Executor {
    let mut e = h.ready().await;
    e.submit(req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(row(&e, intent).status, "FILLED");
    ticks(&mut e, h, 3).await;
    h.ex.add_market(MK, "yes", 1_000_000);
    h.clock.set_wall(T0 + 610.0);
    e.ledger().set_halt("test").unwrap();
    desk(h)
        .settle_manual(MK, ManualSettle::Yes, "op", "交易所迟迟不结")
        .unwrap();
    e.ledger().clear_halt().unwrap();
    e
}

async fn polls(e: &mut Executor, h: &H, n: usize) {
    for _ in 0..n {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
        e.poll_settlements().await.unwrap();
    }
}

#[tokio::test]
async fn r6_m2_confirm_settle_overdue_but_never_tried() {
    let h = H::new(1000.0, "ov6-m2a").await;
    let e = manual_pending(&h, "m2a").await;
    h.clock.advance(SETTLE_VERIFY_MAX_S + 5.0);
    assert!(!settle_verify_tried(e.ledger(), MK).unwrap());
    let err = desk(&h)
        .confirm_settle(MK, "yes", "op", "交易所页面核到 yes")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("一次也没向交易所核过") && err.contains("--skip-kplive-verify-dangerous"),
        "{err}"
    );
    assert!(events_of(&e, "operator_confirm_settle").is_empty());
    let st = desk(&h)
        .confirm_settle_skip_verify_dangerous(MK, "yes", "op", "交易所页面核到 yes")
        .unwrap();
    assert!(matches!(st, SettleCheck::Verify { .. }));
    let sk = data(&events_of(&e, "operator_skip_kplive_verify")[0]);
    assert_eq!(
        (sk["overdue"].as_bool(), sk["kplive_verify_tried"].as_bool()),
        (Some(true), Some(false)),
        "{sk}"
    );
    let cs = data(&events_of(&e, "operator_confirm_settle")[0]);
    assert_eq!(
        (
            cs["skipped_kplive_verify"].as_bool(),
            cs["kplive_verify_tried"].as_bool()
        ),
        (Some(true), Some(false)),
        "{cs}"
    );
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r6_m2_confirm_settle_after_kplive_tried() {
    let h = H::new(1000.0, "ov6-m2b").await;
    let mut e = manual_pending(&h, "m2b").await;
    polls(&mut e, &h, 5).await;
    let tried = events_of(&e, "settle_verify_tried");
    assert_eq!(tried.len(), 1, "每轮待核只写一次");
    assert_eq!(data(&tried[0])["market"], MK);
    assert!(settle_verify_tried(e.ledger(), MK).unwrap());
    e.ledger()
        .event(
            None,
            "operator_resettle",
            &json!({"market": MK, "new_result": "yes", "note": "测试:重新进待核"}),
            None,
        )
        .unwrap();
    assert!(!settle_verify_tried(e.ledger(), MK).unwrap());
    h.clock.advance(SETTLE_VERIFY_MAX_S + 5.0);
    let err = desk(&h)
        .confirm_settle(MK, "yes", "op", "x")
        .unwrap_err()
        .to_string();
    assert!(err.contains("一次也没向交易所核过"), "{err}");
    polls(&mut e, &h, 2).await;
    assert_eq!(events_of(&e, "settle_verify_tried").len(), 2);
    desk(&h)
        .confirm_settle(MK, "yes", "op", "交易所页面核到 yes")
        .unwrap();
    assert!(events_of(&e, "operator_skip_kplive_verify").is_empty());
    let cs = data(&events_of(&e, "operator_confirm_settle")[0]);
    assert_eq!(
        (
            cs["skipped_kplive_verify"].as_bool(),
            cs["kplive_verify_tried"].as_bool()
        ),
        (Some(false), Some(true)),
        "{cs}"
    );
}

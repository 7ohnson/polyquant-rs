mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{
    fill_mismatches, settle_checks, Action, ManualResolution, ManualSettle, OperatorDesk,
    SettleCheck, Side, OFFLINE_EDIT_HALT, OFFLINE_UNVERIFIED,
};
use kalshi_journal::PyNum;
use serde_json::Value;
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV250115-15";

fn desk(h: &H) -> OperatorDesk {
    let mut l = h.ledger();
    let c = h.clock.clone();
    l.set_clock(move || kalshi_exec::Clock::wall(&*c));
    OperatorDesk::new(l)
}

fn offline_desk(h: &H) -> OperatorDesk {
    let mut d = desk(h);
    d.set_owner_absent("test.lock");
    d
}

fn set_status(h: &H, intent: &str, st: &str) {
    h.ledger()
        .conn()
        .execute("UPDATE orders SET status=? WHERE intent=?", [st, intent])
        .unwrap();
}

fn data(e: &kalshi_journal::EventRow) -> Value {
    serde_json::from_str(&e.data).unwrap()
}

fn evs(h: &H, kind: &str) -> Vec<kalshi_journal::EventRow> {
    h.ledger()
        .events()
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == kind)
        .collect()
}

async fn offline_not_placed(h: &H, intent: &str) {
    {
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Timeout {
            executed: false,
            hold: Duration::from_millis(600),
        });
        e.submit(req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
    }
    set_status(h, intent, "SUBMITTING");
    offline_desk(h)
        .resolve(intent, ManualResolution::NotPlaced, "op", "以为没下")
        .unwrap();
    assert_eq!(
        fill_mismatches(&h.ledger()).unwrap()[intent]["code"].as_str(),
        Some(OFFLINE_UNVERIFIED)
    );
}

#[tokio::test]
async fn r5_s5_confirm_fill_refused_before_kplive_tried() {
    let h = H::new(1000.0, "ov5-s5-refuse").await;
    offline_not_placed(&h, "f1").await;
    let d = desk(&h);
    let e1 = d
        .confirm_fill("f1", "op", "交易所核过")
        .unwrap_err()
        .to_string();
    assert!(
        e1.contains("kplive 还没向交易所核过") && e1.contains("--skip-kplive-verify-dangerous"),
        "{e1}"
    );
    let e2 = d
        .correct_fill("f1", 1.0, Some(0.5), 0.02, "op", "交易所核过")
        .unwrap_err()
        .to_string();
    assert!(e2.contains("--skip-kplive-verify-dangerous"), "{e2}");
    assert!(evs(&h, "operator_confirm_fill").is_empty());
    assert!(evs(&h, "operator_skip_kplive_verify").is_empty());
    assert_eq!(
        fill_mismatches(&h.ledger()).unwrap()["f1"]["code"].as_str(),
        Some(OFFLINE_UNVERIFIED),
        "拒了就不动登记"
    );
    d.confirm_fill_skip_verify_dangerous("f1", "op", "交易所页面核过没有这张")
        .unwrap();
    let sk = evs(&h, "operator_skip_kplive_verify");
    assert_eq!(sk.len(), 1);
    assert_eq!(data(&sk[0])["command"], "confirm-fill");
    assert_eq!(sk[0].intent.as_deref(), Some("f1"));
    let cf = evs(&h, "operator_confirm_fill");
    assert_eq!(data(&cf[0])["skipped_kplive_verify"], true);
    assert!(fill_mismatches(&h.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r5_s5_correct_fill_skip_flag_audited() {
    let h = H::new(1000.0, "ov5-s5-correct").await;
    offline_not_placed(&h, "f2").await;
    desk(&h)
        .correct_fill_skip_verify_dangerous(
            "f2",
            1.0,
            Some(0.5),
            0.02,
            "op",
            "交易所页面核到成了 1 张",
        )
        .unwrap();
    let sk = evs(&h, "operator_skip_kplive_verify");
    assert_eq!(data(&sk[0])["command"], "correct-fill");
    assert!(fill_mismatches(&h.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r5_s5_confirm_fill_ok_after_kplive_check_failed() {
    let h = H::new(1000.0, "ov5-s5-tried").await;
    offline_not_placed(&h, "f3").await;
    h.ex.with(|s| s.raw_list_orders.insert(MK.into(), "不是 JSON".into()));
    let mut e = h.ready().await;
    ticks(&mut e, &h, 3).await;
    assert!(!events_of(&e, "offline_resolve_check_failed").is_empty());
    assert!(events_of(&e, "offline_resolve_verified").is_empty());
    desk(&h)
        .confirm_fill("f3", "op", "交易所页面核过没有这张")
        .unwrap();
    assert!(evs(&h, "operator_skip_kplive_verify").is_empty());
    let cf = evs(&h, "operator_confirm_fill");
    assert_eq!(data(&cf[0])["skipped_kplive_verify"], false);
    assert!(fill_mismatches(&h.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r5_s6_offline_settle_latches_in_same_tx() {
    let h = H::new(1000.0, "ov5-s6-settle").await;
    {
        let mut e = h.ready().await;
        e.submit(req("s1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
        assert_eq!(row(&e, "s1").status, "FILLED");
    }
    h.clock.set_wall(T0 + 3600.0);
    let d = offline_desk(&h);
    assert!(d
        .settle_manual("KXBTC15M-NONE", ManualSettle::Yes, "op", "x")
        .is_err());
    assert!(h.ledger().halt().unwrap().is_none(), "被拒的命令不拉闩锁");
    d.settle_manual(MK, ManualSettle::Yes, "op", "交易所迟迟不结")
        .unwrap();
    assert_eq!(
        h.ledger().halt().unwrap().as_deref(),
        Some(OFFLINE_EDIT_HALT)
    );
    let hv = evs(&h, "halt");
    assert_eq!(hv.len(), 1);
    let hd = data(&hv[0]);
    assert_eq!(
        (hd["code"].as_str(), hd["command"].as_str()),
        (Some(OFFLINE_EDIT_HALT), Some("settle")),
        "{hd}"
    );
    let ms = evs(&h, "operator_settle");
    assert_eq!(
        data(&ms[0])["offline"]["latched_halt"].as_str(),
        Some(OFFLINE_EDIT_HALT)
    );
    d.resettle(MK, ManualSettle::No, "op", "看错了").unwrap();
    assert_eq!(evs(&h, "halt").len(), 1);
    assert_eq!(
        h.ledger().halt().unwrap().as_deref(),
        Some(OFFLINE_EDIT_HALT)
    );
}

#[tokio::test]
async fn r5_s6_offline_correct_fill_latches() {
    let h = H::new(1000.0, "ov5-s6-correct").await;
    {
        let mut e = h.ready().await;
        e.submit(req("c1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
    }
    offline_desk(&h)
        .correct_fill("c1", 4.0, Some(0.5), 0.07, "op", "交易所 4 张")
        .unwrap();
    assert_eq!(
        h.ledger().halt().unwrap().as_deref(),
        Some(OFFLINE_EDIT_HALT)
    );
    let hd = data(&evs(&h, "halt")[0]);
    assert_eq!(hd["command"].as_str(), Some("correct-fill"), "{hd}");
    desk(&h)
        .correct_fill("c1", 5.0, Some(0.5), 0.09, "op", "交易所 5 张")
        .unwrap();
    assert_eq!(evs(&h, "halt").len(), 1);
}

async fn manual_settled(h: &H, intent: &str, ledger_result: ManualSettle) {
    let mut e = h.ready().await;
    e.submit(req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(row(&e, intent).status, "FILLED");
    ticks(&mut e, h, 3).await;
    h.clock.set_wall(T0 + 3600.0);
    e.ledger().set_halt("test").unwrap();
    desk(h)
        .settle_manual(MK, ledger_result, "op", "交易所迟迟不结")
        .unwrap();
    e.ledger().clear_halt().unwrap();
}

#[tokio::test]
async fn r5_s7_confirm_settle_needs_exchange_result() {
    let h = H::new(1000.0, "ov5-s7").await;
    manual_settled(&h, "k1", ManualSettle::Yes).await;
    let d = desk(&h);
    let e = d.confirm_settle(MK, "", "op", "x").unwrap_err().to_string();
    assert!(e.contains("--exchange-result"), "{e}");
    for res in ["no", "void"] {
        let e = d
            .confirm_settle_skip_verify_dangerous(MK, res, "op", "x")
            .unwrap_err()
            .to_string();
        assert!(e.contains("resettle") && e.contains(res), "{e}");
    }
    let e = d
        .confirm_settle(MK, "yes", "op", "x")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("待核") && e.contains("--skip-kplive-verify-dangerous"),
        "{e}"
    );
    assert!(evs(&h, "operator_confirm_settle").is_empty());
    assert!(evs(&h, "operator_skip_kplive_verify").is_empty());
    let st = d
        .confirm_settle_skip_verify_dangerous(MK, " YES ", "op", "交易所页面核到 yes")
        .unwrap();
    assert!(matches!(st, SettleCheck::Verify { .. }));
    let sk = evs(&h, "operator_skip_kplive_verify");
    assert_eq!(data(&sk[0])["command"], "confirm-settle");
    assert_eq!(data(&sk[0])["exchange_result_seen"], "yes");
    let cs = data(&evs(&h, "operator_confirm_settle")[0]);
    assert_eq!(
        (
            cs["exchange_result_seen"].as_str(),
            cs["skipped_kplive_verify"].as_bool()
        ),
        (Some("yes"), Some(true)),
        "{cs}"
    );
    assert!(settle_checks(&h.ledger()).unwrap().is_empty());
}

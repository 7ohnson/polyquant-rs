mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{
    fill_mismatch_meta_unreadable, fill_mismatches, rebuild_fill_mismatches, settle_checks,
    settle_conflicts, settle_unverified_overdue, Action, Executor, ManualResolution, ManualSettle,
    OperatorDesk, SettleCheck, Side, META_FILL_MISMATCH, OFFLINE_EDIT_HALT, OFFLINE_UNVERIFIED,
    SETTLE_CONFLICT_HALT, SETTLE_UNVERIFIED_HALT, SETTLE_VERIFY_MAX_S,
};
use kalshi_journal::{Ledger, OrderStatus, PyNum};
use serde_json::json;
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV250100-00";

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

async fn bought_and_closed(h: &H, intent: &str, price: f64, result: &str, reveal: u32) -> Executor {
    let mut e = h.ready().await;
    e.submit(req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), price))
        .await
        .unwrap();
    assert_eq!(row(&e, intent).status, "FILLED");
    ticks(&mut e, h, 3).await;
    h.ex.add_market(MK, result, reveal);
    h.clock.set_wall(T0 + 610.0);
    e
}

async fn polls(e: &mut Executor, h: &H, n: usize) {
    for _ in 0..n {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
        e.poll_settlements().await.unwrap();
    }
}

// ------------------------------------------------------------------ B1

#[tokio::test]
async fn r4_b1_void_manual_verified_by_exchange_void() {
    let h = H::new(1000.0, "ov4-b1-void").await;
    let mut e = bought_and_closed(&h, "v1", 0.5, "void", 2).await;
    e.ledger().set_halt("test").unwrap();
    desk(&h)
        .settle_manual(MK, ManualSettle::Void, "op", "市场作废")
        .unwrap();
    assert!(matches!(
        settle_checks(e.ledger()).unwrap().get(MK),
        Some(SettleCheck::Verify { .. })
    ));
    polls(&mut e, &h, 20).await;
    let v = events_of(&e, "settle_verified");
    assert_eq!(v.len(), 1, "交易所给 void 算核到");
    let vd: serde_json::Value = serde_json::from_str(&v[0].data).unwrap();
    assert_eq!(vd["result"].as_str(), Some("void"));
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
    assert!(events_of(&e, "settle_conflict").is_empty());
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("test"));
}

#[tokio::test]
async fn r4_b1_exchange_void_differs_is_conflict() {
    let h = H::new(1000.0, "ov4-b1-void-diff").await;
    let mut e = bought_and_closed(&h, "v2", 0.5, "void", 2).await;
    e.ledger().set_halt("test").unwrap();
    desk(&h)
        .settle_manual(MK, ManualSettle::Yes, "op", "以为是 yes")
        .unwrap();
    polls(&mut e, &h, 20).await;
    assert_eq!(
        settle_conflicts(e.ledger()).unwrap().get(MK).cloned(),
        Some(("yes".to_string(), "void".to_string()))
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some(SETTLE_CONFLICT_HALT)
    );
    let d = desk(&h);
    d.resettle(MK, ManualSettle::Void, "op", "交易所是 void")
        .unwrap();
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r4_b1_confirm_settle_without_halt() {
    let h = H::new(1000.0, "ov4-b1-nohalt").await;
    let mut e = bought_and_closed(&h, "c1", 0.5, "yes", 1_000_000).await;
    e.ledger().set_halt("test").unwrap();
    desk(&h)
        .settle_manual(MK, ManualSettle::Yes, "op", "交易所迟迟不结")
        .unwrap();
    e.ledger().clear_halt().unwrap();
    let err = desk(&h)
        .confirm_settle(MK, "yes", "op", "交易所页面核到 yes")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("待核") && err.contains("--skip-kplive-verify-dangerous"),
        "{err}"
    );
    h.clock.advance(SETTLE_VERIFY_MAX_S + 1.0);
    polls(&mut e, &h, 1).await;
    e.ledger().clear_halt().unwrap();
    let st = desk(&h)
        .confirm_settle(MK, "yes", "op", "交易所页面核到 yes")
        .unwrap();
    assert!(matches!(st, SettleCheck::Verify { .. }));
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
    let ev = events_of(&e, "operator_confirm_settle");
    let d: serde_json::Value = serde_json::from_str(&ev[0].data).unwrap();
    assert!(d["halt"].is_null(), "{d}");
}

// ------------------------------------------------------------------ S3

#[tokio::test]
async fn r4_s3_unverified_cap_halts_then_confirm() {
    let h = H::new(1000.0, "ov4-s3").await;
    let mut e = bought_and_closed(&h, "s3", 0.5, "yes", 1_000_000).await;
    e.ledger().set_halt("test").unwrap();
    desk(&h)
        .settle_manual(MK, ManualSettle::Yes, "op", "交易所迟迟不结")
        .unwrap();
    e.ledger().clear_halt().unwrap();
    polls(&mut e, &h, 5).await;
    assert_eq!(e.ledger().halt().unwrap(), None, "上限之内不停");
    h.clock.advance(SETTLE_VERIFY_MAX_S);
    polls(&mut e, &h, 2).await;
    let now = kalshi_exec::Clock::wall(&*h.clock);
    assert_eq!(
        settle_unverified_overdue(e.ledger(), now)
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec![MK.to_string()]
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some(SETTLE_UNVERIFIED_HALT)
    );
    let hv = events_of(&e, "halt");
    let last: serde_json::Value = serde_json::from_str(&hv.last().unwrap().data).unwrap();
    assert_eq!(last["code"].as_str(), Some(SETTLE_UNVERIFIED_HALT));
    desk(&h)
        .confirm_settle(MK, "yes", "op", "交易所页面核到 yes")
        .unwrap();
    assert!(settle_unverified_overdue(e.ledger(), now)
        .unwrap()
        .is_empty());
    e.ledger().clear_halt().unwrap();
    polls(&mut e, &h, 3).await;
    assert_eq!(e.ledger().halt().unwrap(), None, "了结后不再停");
}

#[tokio::test]
async fn r4_s5_unreadable_settle_event_is_conflict() {
    let h = H::new(1000.0, "ov4-s5-ev").await;
    let mut e = h.ready().await;
    e.ledger()
        .event(None, "operator_settle", &json!("不是对象"), None)
        .unwrap();
    e.ledger()
        .event(None, "settle_conflict", &json!({"no_market": 1}), None)
        .unwrap();
    let sc = settle_conflicts(e.ledger()).unwrap();
    assert_eq!(sc.len(), 2, "{sc:?}");
    let keys: Vec<String> = sc.keys().cloned().collect();
    assert!(keys.iter().all(|k| k.starts_with('#')), "{keys:?}");
    polls(&mut e, &h, 2).await;
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some(SETTLE_CONFLICT_HALT)
    );
    for k in &keys {
        desk(&h)
            .confirm_settle(k, "n/a", "op", "坏事件,核过无影响")
            .unwrap();
    }
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r4_minor7_zero_leg_manual_settle_still_verified() {
    let h = H::new(1000.0, "ov4-m7").await;
    let mut e = bought_and_closed(&h, "z1", 0.5, "no", 3).await;
    e.ledger().set_halt("test").unwrap();
    let d = desk(&h);
    d.settle_manual(MK, ManualSettle::Yes, "op", "交易所迟迟不结")
        .unwrap();
    d.correct_fill("z1", 0.0, None, 0.0, "op", "交易所其实没成")
        .unwrap();
    assert_eq!(row(&e, "z1").matched_f64().unwrap_or(0.0), 0.0);
    polls(&mut e, &h, 10).await;
    assert_eq!(
        settle_conflicts(e.ledger()).unwrap().get(MK).cloned(),
        Some(("yes".to_string(), "no".to_string()))
    );
}

// ------------------------------------------------------------------ S1

fn probe_ledger(name: &str) -> (std::path::PathBuf, Ledger) {
    let p = tmp_ledger(name);
    let l = Ledger::open(&p, "kplive:x", "live").unwrap();
    let it = json!({"intent": "x1", "ticker": "KX-M", "side": "Up", "ts": 1000.0,
                    "shares": 5, "limit": 0.6, "tier": "kplive", "action": "buy"});
    l.insert_order(it.as_object().unwrap(), "live").unwrap();
    l.update_order("x1", OrderStatus::Cancelled, &[]).unwrap();
    l.set_halt("some_halt").unwrap();
    (p, l)
}

#[test]
fn r4_s1_sentinel_no_deadlock() {
    for bad in [
        "{坏了".to_string(),
        json!({"<meta 读不懂>": "{坏了"}).to_string(),
        json!({"x1": 5}).to_string(),
    ] {
        let (p, l) = probe_ledger("ov4-s1-probe");
        l.set_meta(META_FILL_MISMATCH, &bad, false).unwrap();
        let d = OperatorDesk::new(Ledger::open(&p, "kplive:x", "live").unwrap());
        assert!(
            fill_mismatch_meta_unreadable(d.ledger()).unwrap().is_some(),
            "{bad}"
        );
        let e = d
            .correct_fill("x1", 5.0, Some(0.5), 0.05, "op", "交易所 5 张")
            .unwrap_err();
        assert!(e.to_string().contains("rebuild-fill-mismatch"), "{e}");
        assert!(d.confirm_fill("x1", "op", "x").is_err());
        assert_eq!(
            d.ledger().meta(META_FILL_MISMATCH).unwrap().as_deref(),
            Some(bad.as_str()),
            "坏的登记原文不被改写"
        );
        let m = d.rebuild_fill_mismatch("op", "重建").unwrap();
        assert!(m.is_empty(), "没有登记事件 → 空:{m:?}");
        assert!(fill_mismatch_meta_unreadable(d.ledger()).unwrap().is_none());
        assert!(
            fill_mismatches(d.ledger()).unwrap().is_empty(),
            "可以清闩锁了"
        );
        d.correct_fill("x1", 5.0, Some(0.5), 0.05, "op", "交易所 5 张")
            .unwrap();
    }
}

#[test]
fn r4_s1_rebuild_from_events_then_per_order() {
    let (p, l) = probe_ledger("ov4-s1-ev");
    l.event(
        Some("x1"),
        "fill_mismatch_pending",
        &json!({"code": "reconcile_fill_above_ledger", "ledger": 0.0, "exchange": 5.0,
                "ledger_fill": 0.0, "exchange_fill": 5.0}),
        None,
    )
    .unwrap();
    l.set_meta(
        META_FILL_MISMATCH,
        &json!({"<meta 读不懂>": "x"}).to_string(),
        false,
    )
    .unwrap();
    let d = OperatorDesk::new(Ledger::open(&p, "kplive:x", "live").unwrap());
    let m = d.rebuild_fill_mismatch("op", "重建").unwrap();
    assert_eq!(
        m.keys().cloned().collect::<Vec<_>>(),
        vec!["x1".to_string()]
    );
    d.confirm_fill("x1", "op", "核过账本对").unwrap();
    assert!(fill_mismatches(d.ledger()).unwrap().is_empty());
    assert!(rebuild_fill_mismatches(d.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r4_s1_executor_leaves_broken_registry_alone() {
    let h = H::new(1000.0, "ov4-s1-exec").await;
    let mut e = h.ready().await;
    let bad = "{坏了";
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    e.submit(req("a1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    e.ledger().set_meta(META_FILL_MISMATCH, bad, false).unwrap();
    ticks(&mut e, &h, 5).await;
    assert_eq!(
        e.ledger().meta(META_FILL_MISMATCH).unwrap().as_deref(),
        Some(bad),
        "执行器不往坏登记上写"
    );
    assert!(e.ledger().halt().unwrap().is_some());
    assert!(
        !events_of(&e, "fill_mismatch_pending").is_empty() || !events_of(&e, "halt").is_empty()
    );
    let d = desk(&h);
    let m = d.rebuild_fill_mismatch("op", "重建").unwrap();
    assert!(m.contains_key("a1"), "{m:?}");
    d.correct_fill("a1", 5.0, Some(0.5), row_fee(&e, "a1"), "op", "交易所 5 张")
        .unwrap();
    assert!(fill_mismatches(e.ledger()).unwrap().is_empty());
}

fn row_fee(e: &Executor, intent: &str) -> f64 {
    row(e, intent)
        .fee
        .unwrap_or_default()
        .parse()
        .unwrap_or(0.0)
}

// ------------------------------------------------------------------ S2

fn set_status(h: &H, intent: &str, st: &str) {
    h.ledger()
        .conn()
        .execute("UPDATE orders SET status=? WHERE intent=?", [st, intent])
        .unwrap();
}

#[tokio::test]
async fn r4_s2_offline_not_placed_but_exchange_filled() {
    let h = H::new(1000.0, "ov4-s2-filled").await;
    {
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Timeout {
            executed: true,
            hold: Duration::from_millis(600),
        });
        e.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
    }
    set_status(&h, "o1", "SUBMITTING");
    let d = offline_desk(&h);
    d.resolve("o1", ManualResolution::NotPlaced, "op", "以为没下")
        .unwrap();
    let reg = fill_mismatches(d.ledger()).unwrap();
    assert_eq!(reg["o1"]["code"].as_str(), Some(OFFLINE_UNVERIFIED));
    let ev = d.ledger().events().unwrap();
    let r = ev
        .iter()
        .rev()
        .find(|e| e.kind == "operator_resolve")
        .unwrap();
    let rd: serde_json::Value = serde_json::from_str(&r.data).unwrap();
    assert_eq!(rd["verify_with_exchange"], json!(true));
    let mut e = h.ready().await;
    ticks(&mut e, &h, 3).await;
    assert!(!events_of(&e, "offline_resolve_check").is_empty());
    let reg = fill_mismatches(e.ledger()).unwrap();
    assert_ne!(
        reg["o1"]["code"].as_str(),
        Some(OFFLINE_UNVERIFIED),
        "换成真的成交不一致:{reg:?}"
    );
    assert!(e.ledger().halt().unwrap().is_some());
    assert!(events_of(&e, "offline_resolve_verified").is_empty());
    desk(&h)
        .correct_fill("o1", 5.0, Some(0.5), 0.09, "op", "交易所 5 张")
        .unwrap();
    assert!(fill_mismatches(e.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r4_s2_offline_not_placed_confirmed_absent() {
    let h = H::new(1000.0, "ov4-s2-absent").await;
    {
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Timeout {
            executed: false,
            hold: Duration::from_millis(600),
        });
        e.submit(req("o2", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
    }
    set_status(&h, "o2", "SUBMITTING");
    offline_desk(&h)
        .resolve("o2", ManualResolution::NotPlaced, "op", "交易所没有")
        .unwrap();
    let mut e = h.ready().await;
    assert!(e
        .submit(req("o2b", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .is_err());
    ticks(&mut e, &h, 3).await;
    let v = events_of(&e, "offline_resolve_verified");
    assert_eq!(v.len(), 1);
    let vd: serde_json::Value = serde_json::from_str(&v[0].data).unwrap();
    assert_eq!(vd["exchange"]["found"], json!(false));
    assert!(fill_mismatches(e.ledger()).unwrap().is_empty());
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some(OFFLINE_EDIT_HALT),
        "离线改账本拉的闩锁;了结后照规矩由操作员清"
    );
    let hv = events_of(&e, "halt");
    let hd: serde_json::Value = serde_json::from_str(&hv[0].data).unwrap();
    assert_eq!(
        (hd["code"].as_str(), hd["command"].as_str()),
        (Some(OFFLINE_EDIT_HALT), Some("resolve")),
        "{hd}"
    );
    assert!(rebuild_fill_mismatches(e.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r4_s2_offline_open_still_resting_is_cancelled() {
    let h = H::new(1000.0, "ov4-s2-open").await;
    {
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Resting);
        e.submit(req("o3", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
        assert_eq!(row(&e, "o3").status, "OPEN");
    }
    offline_desk(&h)
        .resolve("o3", ManualResolution::NotPlaced, "op", "以为撤了")
        .unwrap();
    assert_eq!(
        fill_mismatches(&h.ledger()).unwrap()["o3"]["from_status"].as_str(),
        Some("OPEN")
    );
    let mut e = h.ready().await;
    for _ in 0..40 {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
    let st = h.ex.state();
    assert!(
        st.orders.iter().all(|o| o.status != "resting"),
        "交易所那边的挂单被撤掉"
    );
    assert_eq!(events_of(&e, "offline_resolve_verified").len(), 1);
    assert!(fill_mismatches(e.ledger()).unwrap().is_empty());
}

#[tokio::test]
async fn r4_s2_rebuild_includes_offline_unverified() {
    let h = H::new(1000.0, "ov4-s2-rebuild").await;
    {
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Timeout {
            executed: false,
            hold: Duration::from_millis(600),
        });
        e.submit(req("o4", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
    }
    set_status(&h, "o4", "SUBMITTING");
    offline_desk(&h)
        .resolve("o4", ManualResolution::NotPlaced, "op", "交易所没有")
        .unwrap();
    h.ledger()
        .set_meta(META_FILL_MISMATCH, "{坏了", false)
        .unwrap();
    let r = rebuild_fill_mismatches(&h.ledger()).unwrap();
    assert_eq!(r["o4"]["code"].as_str(), Some(OFFLINE_UNVERIFIED));
    let mut e = h.ready().await;
    ticks(&mut e, &h, 3).await;
    assert!(
        events_of(&e, "offline_resolve_check").is_empty(),
        "坏登记时不查"
    );
    let d = desk(&h);
    d.rebuild_fill_mismatch("op", "重建").unwrap();
    ticks(&mut e, &h, 3).await;
    assert_eq!(events_of(&e, "offline_resolve_verified").len(), 1);
}
